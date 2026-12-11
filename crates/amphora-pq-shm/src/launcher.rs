//! Pure CLI parser, PostgreSQL port/TLS argument inference, library locator, environment merger,
//! and Win32 command-line quoter for the unified cross-OS `amphora-pq-shm-run` launcher.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::{Path, PathBuf};

use crate::discovery::{parse_port_str, sslmode_requires_tls};

/// Parsed launcher command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LauncherAction {
    Help,
    Run(LauncherConfig),
}

/// Validated invocation options for `amphora-pq-shm-run`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LauncherConfig {
    pub shm_path: Option<OsString>,
    pub shm_dir: Option<OsString>,
    pub pg_port: Option<u16>,
    pub lib_override: Option<PathBuf>,
    pub log: bool,
    pub command: OsString,
    pub args: Vec<OsString>,
}

/// PostgreSQL connection port and TLS requirements inferred from wrapped client CLI arguments.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InferredPgArgs {
    pub port: Option<u16>,
    pub require_tls: bool,
}

/// Typed errors returned by launcher argument parsing and library resolution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LaunchError {
    MissingValue { flag: String },
    UnknownFlag { flag: String },
    InvalidPort { value: String },
    MissingCommand,
    LibraryNotFound { searched: Vec<PathBuf> },
}

impl fmt::Display for LaunchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingValue { flag } => write!(f, "option `{flag}` requires a value"),
            Self::UnknownFlag { flag } => {
                write!(f, "unknown option `{flag}` (use `--` before command flags)")
            }
            Self::InvalidPort { value } => {
                write!(f, "invalid PostgreSQL port `{value}` (expected 1..=65535)")
            }
            Self::MissingCommand => write!(f, "missing command to execute (run with `--help`)"),
            Self::LibraryNotFound { searched } => {
                write!(
                    f,
                    "could not locate amphora_pq_shm interposer library; searched:"
                )?;
                for p in searched {
                    write!(f, " {}", p.display())?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for LaunchError {}

/// Usage summary printed for `-h` / `--help`.
pub const USAGE: &str = "\
usage: amphora-pq-shm-run [--shm <path>] [--shm-dir <dir>] [--pg-port <port>] [--lib <path>] [--log] -- <command> [args...]\n\
\n\
Runs unmodified PostgreSQL clients (psql, pgbench, psycopg, node-pg, ...) with transparent\n\
Amphora --pg-shm shared-memory auto-upgrade across macOS, Linux (glibc & musl), and Windows.\n\
\n\
Options:\n\
  --shm <path>      Explicit --pg-shm rendezvous socket path (sets AMPHORA_PG_SHM)\n\
  --shm-dir <dir>   Directory searched for .s.PGSQL.<port>.shm (sets AMPHORA_PG_SHM_DIR)\n\
  --pg-port <port>  Scope loopback TCP upgrade to this PostgreSQL port (sets AMPHORA_PG_PORT)\n\
  --lib <path>      Override interposer shared library path (.dylib / .so / .dll)\n\
  --log             Log SHM upgrades and fallbacks to stderr (sets AMPHORA_PG_SHM_LOG=1)\n\
  -h, --help        Show this help message\n";

/// Parses launcher CLI arguments (`argv[1..]`, excluding `argv[0]`).
pub fn parse_launcher_args(args: &[OsString]) -> Result<LauncherAction, LaunchError> {
    let mut shm_path: Option<OsString> = None;
    let mut shm_dir: Option<OsString> = None;
    let mut pg_port: Option<u16> = None;
    let mut lib_override: Option<PathBuf> = None;
    let mut log = false;

    let mut idx = 0usize;
    while let Some(arg) = args.get(idx) {
        if arg == "--" {
            idx = idx.saturating_add(1);
            break;
        }
        if arg == "-h" || arg == "--help" {
            return Ok(LauncherAction::Help);
        }
        if arg == "--log" {
            log = true;
            idx = idx.saturating_add(1);
            continue;
        }
        if arg == "--shm"
            || arg == "--shm-dir"
            || arg == "--pg-port"
            || arg == "--port"
            || arg == "--lib"
        {
            let flag = arg.to_string_lossy().into_owned();
            let next_idx = idx.saturating_add(1);
            let Some(val) = args.get(next_idx) else {
                return Err(LaunchError::MissingValue { flag });
            };
            if arg == "--shm" {
                shm_path = Some(val.clone());
            } else if arg == "--shm-dir" {
                shm_dir = Some(val.clone());
            } else if arg == "--pg-port" || arg == "--port" {
                let raw = val.to_string_lossy();
                let Some(parsed) = parse_port_str(&raw) else {
                    return Err(LaunchError::InvalidPort {
                        value: raw.into_owned(),
                    });
                };
                pg_port = Some(parsed);
            } else {
                lib_override = Some(PathBuf::from(val));
            }
            idx = next_idx.saturating_add(1);
            continue;
        }
        let lossy = arg.to_string_lossy();
        if lossy.starts_with('-') {
            return Err(LaunchError::UnknownFlag {
                flag: lossy.into_owned(),
            });
        }
        break;
    }

    let Some(command) = args.get(idx).cloned() else {
        return Err(LaunchError::MissingCommand);
    };
    let tail = args
        .get(idx.saturating_add(1)..)
        .map(<[OsString]>::to_vec)
        .unwrap_or_default();

    Ok(LauncherAction::Run(LauncherConfig {
        shm_path,
        shm_dir,
        pg_port,
        lib_override,
        log,
        command,
        args: tail,
    }))
}

fn is_known_pg_cli(command: &OsStr) -> bool {
    let Some(name) = Path::new(command).file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    let lower = name.to_ascii_lowercase();
    let stem = lower.strip_suffix(".exe").unwrap_or(&lower);
    matches!(
        stem,
        "psql"
            | "pgbench"
            | "pg_dump"
            | "pg_dumpall"
            | "pg_restore"
            | "pg_isready"
            | "createdb"
            | "dropdb"
            | "clusterdb"
            | "reindexdb"
            | "vacuumdb"
    )
}

fn parse_pg_uri(raw: &str, out: &mut InferredPgArgs) {
    let rest = raw
        .strip_prefix("postgresql://")
        .or_else(|| raw.strip_prefix("postgres://"));
    let Some(after_scheme) = rest else {
        return;
    };
    let (authority_and_path, query_opt) = match after_scheme.split_once('?') {
        Some((a, q)) => (a, Some(q)),
        None => (after_scheme, None),
    };
    let authority = authority_and_path
        .split_once('/')
        .map_or(authority_and_path, |(a, _)| a);
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    // Use the first hostspec if comma-separated multi-host URI.
    let first_hp = host_port.split_once(',').map_or(host_port, |(f, _)| f);
    let port_part = if let Some(after_bracket) = first_hp.strip_prefix('[') {
        after_bracket.split_once("]:").map(|(_, p)| p)
    } else {
        first_hp.rsplit_once(':').map(|(_, p)| p)
    };
    if let Some(p) = port_part.and_then(parse_port_str) {
        out.port = Some(p);
    }
    if let Some(query) = query_opt {
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k.eq_ignore_ascii_case("port")
                    && let Some(p) = parse_port_str(v)
                {
                    out.port = Some(p);
                } else if k.eq_ignore_ascii_case("sslmode")
                    && sslmode_requires_tls(Some(OsStr::new(v)))
                {
                    out.require_tls = true;
                }
            }
        }
    }
}

fn parse_pg_conninfo(raw: &str, out: &mut InferredPgArgs) {
    // Only parse keyword=value strings that clearly carry libpq connection parameters.
    let mut has_pg_key = false;
    let mut found_port: Option<u16> = None;
    let mut found_tls = false;
    for token in raw.split_ascii_whitespace() {
        let Some((k, v_raw)) = token.split_once('=') else {
            continue;
        };
        let v = v_raw.trim_matches('\'').trim_matches('"');
        match k {
            "host" | "hostaddr" | "dbname" | "user" | "connect_timeout" => {
                has_pg_key = true;
            }
            "port" => {
                if let Some(p) = parse_port_str(v) {
                    found_port = Some(p);
                }
            }
            "sslmode" => {
                has_pg_key = true;
                if sslmode_requires_tls(Some(OsStr::new(v))) {
                    found_tls = true;
                }
            }
            _ => {}
        }
    }
    if has_pg_key {
        if let Some(p) = found_port {
            out.port = Some(p);
        }
        if found_tls {
            out.require_tls = true;
        }
    }
}

/// Infers target PostgreSQL port and TLS requirement from wrapped client arguments (`-p` /
/// `--port` on PostgreSQL CLI tools, `postgres(ql)://` URIs, or libpq keyword conninfo strings)
/// without misinterpreting unrelated commands such as `python3 -c ...`.
#[must_use]
pub fn infer_pg_args(command: &OsStr, args: &[OsString]) -> InferredPgArgs {
    let mut out = InferredPgArgs::default();
    let is_pg_cli = is_known_pg_cli(command);

    let mut idx = 0usize;
    while let Some(arg) = args.get(idx) {
        let s = arg.to_string_lossy();
        if is_pg_cli {
            if s == "-c" || s == "--command" || s == "-f" || s == "--file" || s == "-v" {
                idx = idx.saturating_add(2);
                continue;
            }
            if s == "-p" || s == "--port" {
                if let Some(next) = args.get(idx.saturating_add(1))
                    && let Some(p) = parse_port_str(&next.to_string_lossy())
                {
                    out.port = Some(p);
                }
                idx = idx.saturating_add(2);
                continue;
            }
            if let Some(rest) = s.strip_prefix("--port=") {
                if let Some(p) = parse_port_str(rest) {
                    out.port = Some(p);
                }
                idx = idx.saturating_add(1);
                continue;
            }
            if let Some(rest) = s.strip_prefix("-p")
                && !rest.is_empty()
                && let Some(p) = parse_port_str(rest)
            {
                out.port = Some(p);
                idx = idx.saturating_add(1);
                continue;
            }
        }
        if s.starts_with("postgresql://") || s.starts_with("postgres://") {
            parse_pg_uri(&s, &mut out);
        } else if s.contains('=') {
            parse_pg_conninfo(&s, &mut out);
        }
        idx = idx.saturating_add(1);
    }
    out
}

/// Platform-native interposer shared library filename.
#[must_use]
pub const fn platform_lib_filename() -> &'static str {
    #[cfg(target_os = "macos")]
    {
        "libamphora_pq_shm.dylib"
    }
    #[cfg(target_os = "windows")]
    {
        "amphora_pq_shm.dll"
    }
    #[cfg(not(any(target_os = "macos", target_os = "windows")))]
    {
        "libamphora_pq_shm.so"
    }
}

/// Resolves the interposer shared library path in priority order:
/// `--lib` -> `AMPHORA_PG_SHM_LIB` -> `<exe_dir>/<lib>` -> `<exe_dir>/../lib/<lib>`.
pub fn resolve_shim_library(
    exe_path: Option<&Path>,
    lib_override: Option<&Path>,
    env_override: Option<&OsStr>,
    lib_filename: &str,
    mut exists: impl FnMut(&Path) -> bool,
) -> Result<PathBuf, LaunchError> {
    let mut searched = Vec::new();
    let mut candidates = Vec::new();

    if let Some(p) = lib_override {
        candidates.push(p.to_path_buf());
    } else if let Some(env_p) = env_override
        && !env_p.is_empty()
    {
        candidates.push(PathBuf::from(env_p));
    } else if let Some(exe) = exe_path
        && let Some(dir) = exe.parent()
    {
        candidates.push(dir.join(lib_filename));
        if let Some(parent) = dir.parent() {
            candidates.push(parent.join("lib").join(lib_filename));
        }
    }

    for cand in candidates {
        if exists(&cand) {
            return Ok(cand);
        }
        searched.push(cand);
    }
    Err(LaunchError::LibraryNotFound { searched })
}

/// Prepends `entry` onto a colon-separated preload variable (`DYLD_INSERT_LIBRARIES` / `LD_PRELOAD`)
/// without duplicating `entry` when already present.
#[must_use]
pub fn prepend_colon_list(existing: Option<&OsStr>, entry: &OsStr) -> OsString {
    let Some(cur) = existing else {
        return entry.to_os_string();
    };
    if cur.is_empty() {
        return entry.to_os_string();
    }
    if cur == entry {
        return cur.to_os_string();
    }
    let cur_str = cur.to_string_lossy();
    let entry_str = entry.to_string_lossy();
    if cur_str.split(':').any(|part| part == entry_str) {
        return cur.to_os_string();
    }
    let mut out = OsString::with_capacity(entry.len().saturating_add(1).saturating_add(cur.len()));
    out.push(entry);
    out.push(":");
    out.push(cur);
    out
}

/// Quotes one argument according to Microsoft's `CommandLineToArgvW` / MSVCRT rules.
#[must_use]
pub fn quote_win32_arg(arg: &str) -> String {
    if !arg.is_empty()
        && !arg
            .chars()
            .any(|c| matches!(c, ' ' | '\t' | '\n' | '\r' | '"'))
    {
        return arg.to_owned();
    }
    let mut out = String::with_capacity(arg.len().saturating_add(2));
    out.push('"');
    let mut backslashes = 0usize;
    for ch in arg.chars() {
        if ch == '\\' {
            backslashes = backslashes.saturating_add(1);
        } else if ch == '"' {
            for _ in 0..backslashes.saturating_mul(2).saturating_add(1) {
                out.push('\\');
            }
            backslashes = 0;
            out.push('"');
        } else {
            for _ in 0..backslashes {
                out.push('\\');
            }
            backslashes = 0;
            out.push(ch);
        }
    }
    for _ in 0..backslashes.saturating_mul(2) {
        out.push('\\');
    }
    out.push('"');
    out
}

/// Builds a full Win32 command line for `CreateProcessW` from `command` and `args`.
#[must_use]
pub fn build_win32_cmdline(command: &OsStr, args: &[OsString]) -> String {
    let mut out = quote_win32_arg(&command.to_string_lossy());
    for arg in args {
        out.push(' ');
        out.push_str(&quote_win32_arg(&arg.to_string_lossy()));
    }
    out
}
