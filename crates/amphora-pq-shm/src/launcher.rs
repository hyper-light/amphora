//! Pure CLI parser, library locator, environment merger, and Win32 command-line quoter for the
//! unified cross-OS `amphora-pq-shm-run` launcher.

use std::ffi::{OsStr, OsString};
use std::fmt;
use std::path::{Path, PathBuf};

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
    pub lib_override: Option<PathBuf>,
    pub log: bool,
    pub command: OsString,
    pub args: Vec<OsString>,
}

/// Typed errors returned by launcher argument parsing and library resolution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LaunchError {
    MissingValue { flag: String },
    UnknownFlag { flag: String },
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
usage: amphora-pq-shm-run [--shm <path>] [--shm-dir <dir>] [--lib <path>] [--log] -- <command> [args...]\n\
\n\
Runs unmodified PostgreSQL clients (psql, pgbench, psycopg, node-pg, ...) with transparent\n\
Amphora --pg-shm shared-memory auto-upgrade across macOS, Linux (glibc & musl), and Windows.\n\
\n\
Options:\n\
  --shm <path>      Explicit --pg-shm rendezvous socket path (sets AMPHORA_PG_SHM)\n\
  --shm-dir <dir>   Directory searched for .s.PGSQL.<port>.shm (sets AMPHORA_PG_SHM_DIR)\n\
  --lib <path>      Override interposer shared library path (.dylib / .so / .dll)\n\
  --log             Log SHM upgrades and fallbacks to stderr (sets AMPHORA_PG_SHM_LOG=1)\n\
  -h, --help        Show this help message\n";

/// Parses launcher CLI arguments (`argv[1..]`, excluding `argv[0]`).
pub fn parse_launcher_args(args: &[OsString]) -> Result<LauncherAction, LaunchError> {
    let mut shm_path: Option<OsString> = None;
    let mut shm_dir: Option<OsString> = None;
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
        if arg == "--shm" || arg == "--shm-dir" || arg == "--lib" {
            let flag = arg.to_string_lossy().into_owned();
            let next_idx = idx.saturating_add(1);
            let Some(val) = args.get(next_idx) else {
                return Err(LaunchError::MissingValue { flag });
            };
            if arg == "--shm" {
                shm_path = Some(val.clone());
            } else if arg == "--shm-dir" {
                shm_dir = Some(val.clone());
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
        lib_override,
        log,
        command,
        args: tail,
    }))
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
