//! Pure cross-OS rendezvous discovery (`AF_UNIX` & TCP loopback `127.0.0.1`/`::1`), PostgreSQL
//! port/TLS scoping, Linux `/proc/net/tcp` listener matching, and glibc `_FORTIFY_SOURCE`
//! buffer-length validation.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

/// IANA / PostgreSQL default TCP port (`DEF_PGPORT`).
pub const DEFAULT_PG_PORT: u16 = 5432;

/// PostgreSQL v3 protocol `SSLRequest` startup packet (length = 8, code = `80877103`).
pub const PG_SSL_REQUEST: [u8; 8] = [0x00, 0x00, 0x00, 0x08, 0x04, 0xD2, 0x16, 0x2F];

/// Parsed connect destination eligible for transparent `--pg-shm` auto-upgrade.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectTarget {
    /// Local filesystem Unix domain socket path (e.g. `/run/postgresql/.s.PGSQL.5432`).
    UnixSocket(PathBuf),
    /// Local IPv4 (`127.0.0.1`) or IPv6 (`::1`) loopback TCP endpoint.
    LoopbackTcp { port: u16 },
}

/// Trust provenance of a resolved `--pg-shm` candidate socket path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CandidateTrust {
    /// Path explicitly named by the caller via `AMPHORA_PG_SHM` / `--shm`.
    ExplicitPath,
    /// Directory explicitly named via `AMPHORA_PG_SHM_DIR` / `--shm-dir`, or direct `<uds>.shm`
    /// sibling of an explicit `AF_UNIX` `.s.PGSQL.<port>` connect path.
    ExplicitDir,
    /// Automatically discovered in a shared platform directory (`/tmp`, `/run/postgresql`, ...).
    /// Requires both same-UID socket ownership and verified peer TCP-listener identity.
    AmbientDefaultDir,
}

/// One candidate `--pg-shm` rendezvous socket path paired with its verification requirements.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShmCandidate {
    pub path: PathBuf,
    pub trust: CandidateTrust,
}

/// Environment-driven `--pg-shm` discovery policy parsed once at the boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShmEnvConfig {
    /// Explicit opt-out (`AMPHORA_PG_SHM=off|none|0`).
    Disabled,
    /// Explicit rendezvous path override (`AMPHORA_PG_SHM=<path>`), scoped to a single PG port
    /// for loopback TCP so unrelated `127.0.0.1` / `::1` services are never hijacked.
    ExplicitPath {
        path: PathBuf,
        explicit_port: Option<u16>,
        env_pg_port: Option<u16>,
        require_tls: bool,
    },
    /// Automatic discovery via sibling `<uds>.shm`, `AMPHORA_PG_SHM_DIR`, and standard PG dirs.
    Auto {
        shm_dir: Option<PathBuf>,
        default_dirs: Vec<PathBuf>,
        explicit_port: Option<u16>,
        require_tls: bool,
    },
}

/// Parses a non-zero TCP/Unix port string from an environment variable or CLI value.
#[must_use]
pub fn parse_port_str(raw: &str) -> Option<u16> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let port = trimmed.parse::<u16>().ok()?;
    if port == 0 { None } else { Some(port) }
}

/// Returns true when a `PGSSLMODE` / `sslmode` value requires TLS (`require`, `verify-ca`,
/// `verify-full`), meaning loopback TCP connections must stay on TCP for TLS negotiation.
#[must_use]
pub fn sslmode_requires_tls(raw: Option<&OsStr>) -> bool {
    let Some(val) = raw else {
        return false;
    };
    let s = val.to_string_lossy();
    let trimmed = s.trim();
    trimmed.eq_ignore_ascii_case("require")
        || trimmed.eq_ignore_ascii_case("verify-ca")
        || trimmed.eq_ignore_ascii_case("verify-full")
}

impl ShmEnvConfig {
    /// Parses environment strings into a validated discovery configuration using default PG port
    /// scoping (`5432` unless overridden via `.s.PGSQL.<port>.shm` or [`Self::from_values_scoped`]).
    #[must_use]
    pub fn from_values(
        pg_shm: Option<&OsStr>,
        pg_shm_dir: Option<&OsStr>,
        default_dirs: Vec<PathBuf>,
    ) -> Self {
        Self::from_values_scoped(pg_shm, pg_shm_dir, None, None, None, false, default_dirs)
    }

    /// Parses full environment values including explicit `AMPHORA_PG_PORT`, ambient `PGPORT`, and
    /// TLS requirement flags (`PGSSLMODE` / `AMPHORA_PG_SHM_TLS_REQUIRED`).
    #[must_use]
    pub fn from_values_scoped(
        pg_shm: Option<&OsStr>,
        pg_shm_dir: Option<&OsStr>,
        explicit_port_raw: Option<&OsStr>,
        env_pg_port_raw: Option<&OsStr>,
        pg_sslmode: Option<&OsStr>,
        tls_flag_set: bool,
        default_dirs: Vec<PathBuf>,
    ) -> Self {
        let explicit_port = explicit_port_raw.and_then(|v| parse_port_str(&v.to_string_lossy()));
        let env_pg_port = env_pg_port_raw.and_then(|v| parse_port_str(&v.to_string_lossy()));
        let require_tls = tls_flag_set || sslmode_requires_tls(pg_sslmode);

        if let Some(val) = pg_shm {
            let trimmed = val.to_string_lossy();
            let s = trimmed.trim();
            if s.eq_ignore_ascii_case("off") || s.eq_ignore_ascii_case("none") || s == "0" {
                return Self::Disabled;
            }
            if !s.is_empty() {
                return Self::ExplicitPath {
                    path: PathBuf::from(val),
                    explicit_port,
                    env_pg_port,
                    require_tls,
                };
            }
        }
        let shm_dir = pg_shm_dir.and_then(|d| {
            if d.is_empty() {
                None
            } else {
                Some(PathBuf::from(d))
            }
        });
        Self::Auto {
            shm_dir,
            default_dirs,
            explicit_port,
            require_tls,
        }
    }

    /// Reads `AMPHORA_PG_SHM`, `AMPHORA_PG_SHM_DIR`, `AMPHORA_PG_PORT`, `PGPORT`, `PGSSLMODE`,
    /// `AMPHORA_PG_SHM_TLS_REQUIRED`, and platform-standard PostgreSQL socket directories from the
    /// current process environment.
    #[must_use]
    pub fn from_env() -> Self {
        let pg_shm = std::env::var_os("AMPHORA_PG_SHM");
        let pg_shm_dir = std::env::var_os("AMPHORA_PG_SHM_DIR");
        let explicit_port = std::env::var_os("AMPHORA_PG_PORT");
        let env_pg_port = std::env::var_os("PGPORT");
        let pg_sslmode = std::env::var_os("PGSSLMODE");
        let tls_flag = std::env::var_os("AMPHORA_PG_SHM_TLS_REQUIRED")
            .is_some_and(|v| v != "0" && !v.is_empty());
        Self::from_values_scoped(
            pg_shm.as_deref(),
            pg_shm_dir.as_deref(),
            explicit_port.as_deref(),
            env_pg_port.as_deref(),
            pg_sslmode.as_deref(),
            tls_flag,
            platform_default_pg_dirs(),
        )
    }
}

/// Platform-standard PostgreSQL local socket directories (Debian/Ubuntu/Fedora/RHEL/Arch/openSUSE/
/// Alpine/macOS on Unix; `%TEMP%`/`%TMP%` on Windows).
#[must_use]
pub fn platform_default_pg_dirs() -> Vec<PathBuf> {
    #[cfg(unix)]
    {
        vec![
            PathBuf::from("/run/postgresql"),
            PathBuf::from("/var/run/postgresql"),
            PathBuf::from("/tmp"),
        ]
    }
    #[cfg(windows)]
    {
        let mut dirs = Vec::new();
        for key in ["TEMP", "TMP"] {
            if let Some(val) = std::env::var_os(key)
                && !val.is_empty()
            {
                let path = PathBuf::from(val);
                if !dirs.contains(&path) {
                    dirs.push(path);
                }
            }
        }
        dirs
    }
    #[cfg(not(any(unix, windows)))]
    {
        Vec::new()
    }
}

/// Returns `Some(port)` when `(port_be, addr)` targets IPv4 loopback `127.0.0.1` with a non-zero
/// port (RFC 1122 §3.2.1.3).
#[must_use]
pub const fn parse_ipv4_loopback(port_be: [u8; 2], addr: [u8; 4]) -> Option<u16> {
    if addr[0] != 127 || addr[1] != 0 || addr[2] != 0 || addr[3] != 1 {
        return None;
    }
    let port = u16::from_be_bytes(port_be);
    if port == 0 { None } else { Some(port) }
}

/// Returns `Some(port)` when `(port_be, addr)` targets IPv6 loopback `::1` (RFC 4291 §2.5.3) or
/// IPv4-mapped loopback `::ffff:127.0.0.1` with a non-zero port.
#[must_use]
pub const fn parse_ipv6_loopback(port_be: [u8; 2], addr: [u8; 16]) -> Option<u16> {
    let is_v6_loopback = matches!(addr, [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let is_v4_mapped_loopback = matches!(
        addr,
        [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF, 127, 0, 0, 1]
    );
    if !is_v6_loopback && !is_v4_mapped_loopback {
        return None;
    }
    let port = u16::from_be_bytes(port_be);
    if port == 0 { None } else { Some(port) }
}

/// Extracts `<port>` from `.s.PGSQL.<port>` or `.s.PGSQL.<port>.shm` socket filenames.
#[must_use]
pub fn parse_pg_port_from_socket_name(path: &Path) -> Option<u16> {
    let name = path.file_name()?.to_str()?;
    let rest = name.strip_prefix(".s.PGSQL.")?;
    let port_part = rest.strip_suffix(".shm").unwrap_or(rest);
    parse_port_str(port_part)
}

/// Returns true when `path`'s final filename is a PostgreSQL Unix socket `.s.PGSQL.<port>` (and
/// not already a `.shm` rendezvous socket).
#[must_use]
pub fn is_pg_unix_socket_path(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    let Some(rest) = name.strip_prefix(".s.PGSQL.") else {
        return false;
    };
    !rest.ends_with(".shm") && parse_port_str(rest).is_some()
}

fn push_unique_candidate(out: &mut Vec<ShmCandidate>, path: PathBuf, trust: CandidateTrust) {
    if !out.iter().any(|c| c.path == path) {
        out.push(ShmCandidate { path, trust });
    }
}

/// Resolves ordered `--pg-shm` rendezvous candidates with explicit trust provenance for `target`
/// under `config`.
///
/// An empty vector means this connect target must bypass SHM and proceed directly to the OS socket.
#[must_use]
pub fn resolve_typed_candidates(
    target: &ConnectTarget,
    config: &ShmEnvConfig,
) -> Vec<ShmCandidate> {
    let mut out = Vec::new();
    match (target, config) {
        (_, ShmEnvConfig::Disabled) => out,
        (
            ConnectTarget::UnixSocket(unix_path),
            ShmEnvConfig::ExplicitPath {
                path: explicit,
                explicit_port,
                env_pg_port: _,
                require_tls: _,
            },
        ) => {
            if !is_pg_unix_socket_path(unix_path) {
                return out;
            }
            if let Some(bound_port) = explicit_port
                && let Some(uds_port) = parse_pg_port_from_socket_name(unix_path)
                && uds_port != *bound_port
            {
                return out;
            }
            out.push(ShmCandidate {
                path: explicit.clone(),
                trust: CandidateTrust::ExplicitPath,
            });
            out
        }
        (
            ConnectTarget::UnixSocket(unix_path),
            ShmEnvConfig::Auto {
                shm_dir,
                default_dirs: _,
                explicit_port,
                require_tls: _,
            },
        ) => {
            if !is_pg_unix_socket_path(unix_path) {
                return out;
            }
            if let Some(bound_port) = explicit_port
                && let Some(uds_port) = parse_pg_port_from_socket_name(unix_path)
                && uds_port != *bound_port
            {
                return out;
            }
            let mut sibling = unix_path.as_os_str().to_os_string();
            sibling.push(".shm");
            push_unique_candidate(
                &mut out,
                PathBuf::from(sibling),
                CandidateTrust::ExplicitDir,
            );
            if let Some(dir) = shm_dir
                && let Some(file_name) = unix_path.file_name()
            {
                let mut name = file_name.to_os_string();
                name.push(".shm");
                push_unique_candidate(&mut out, dir.join(name), CandidateTrust::ExplicitDir);
            }
            out
        }
        (
            ConnectTarget::LoopbackTcp { port },
            ShmEnvConfig::ExplicitPath {
                path: explicit,
                explicit_port,
                env_pg_port,
                require_tls,
            },
        ) => {
            if *port == 0 || *require_tls {
                return out;
            }
            // Precedence: explicit `AMPHORA_PG_PORT` / `--pg-port` -> port in `.s.PGSQL.<P>.shm`
            // filename -> `PGPORT` -> PostgreSQL default port 5432.
            let target_port = explicit_port
                .or_else(|| parse_pg_port_from_socket_name(explicit))
                .or(*env_pg_port)
                .unwrap_or(DEFAULT_PG_PORT);
            if *port == target_port {
                out.push(ShmCandidate {
                    path: explicit.clone(),
                    trust: CandidateTrust::ExplicitPath,
                });
            }
            out
        }
        (
            ConnectTarget::LoopbackTcp { port },
            ShmEnvConfig::Auto {
                shm_dir,
                default_dirs,
                explicit_port,
                require_tls,
            },
        ) => {
            if *port == 0 || *require_tls {
                return out;
            }
            if let Some(bound_port) = explicit_port
                && *port != *bound_port
            {
                return out;
            }
            let file_name = format!(".s.PGSQL.{port}.shm");
            if let Some(dir) = shm_dir {
                push_unique_candidate(&mut out, dir.join(&file_name), CandidateTrust::ExplicitDir);
            }
            for dir in default_dirs {
                push_unique_candidate(
                    &mut out,
                    dir.join(&file_name),
                    CandidateTrust::AmbientDefaultDir,
                );
            }
            out
        }
    }
}

/// Resolves ordered `--pg-shm` rendezvous path candidates for `target` under `config`.
///
/// An empty vector means this connect target must bypass SHM and proceed directly to the OS socket.
#[must_use]
pub fn resolve_candidates(target: &ConnectTarget, config: &ShmEnvConfig) -> Vec<PathBuf> {
    resolve_typed_candidates(target, config)
        .into_iter()
        .map(|c| c.path)
        .collect()
}

/// Parses one Linux `/proc/net/tcp` or `/proc/net/tcp6` table line and returns `Some(inode)` when
/// the socket is in `TCP_LISTEN` (`0A`) state on `expected_port` bound to loopback (`127.0.0.1` /
/// `::1` / `::ffff:127.0.0.1`) or wildcard (`0.0.0.0` / `::` / `::ffff:0.0.0.0`).
#[must_use]
pub fn parse_proc_net_tcp_listen_inode(
    line: &str,
    expected_port: u16,
    is_ipv6: bool,
) -> Option<u64> {
    let mut fields = line.split_ascii_whitespace();
    let _slot = fields.next()?;
    let local_addr = fields.next()?;
    let _rem_addr = fields.next()?;
    let state = fields.next()?;
    if state != "0A" {
        return None;
    }
    let (ip_hex, port_hex) = local_addr.split_once(':')?;
    let port = u16::from_str_radix(port_hex, 16).ok()?;
    if port != expected_port {
        return None;
    }
    let addr_matches = if !is_ipv6 {
        if ip_hex.len() != 8 {
            return None;
        }
        let word = u32::from_str_radix(ip_hex, 16).ok()?;
        let loopback = u32::from_ne_bytes([127, 0, 0, 1]);
        word == 0 || word == loopback
    } else {
        if ip_hex.len() != 32 {
            return None;
        }
        let w0 = u32::from_str_radix(ip_hex.get(0..8)?, 16).ok()?;
        let w1 = u32::from_str_radix(ip_hex.get(8..16)?, 16).ok()?;
        let w2 = u32::from_str_radix(ip_hex.get(16..24)?, 16).ok()?;
        let w3 = u32::from_str_radix(ip_hex.get(24..32)?, 16).ok()?;
        let v6_lo = u32::from_ne_bytes([0, 0, 0, 1]);
        let v4_mapped_prefix = u32::from_ne_bytes([0, 0, 0xFF, 0xFF]);
        let v4_lo = u32::from_ne_bytes([127, 0, 0, 1]);
        (w0 == 0 && w1 == 0 && w2 == 0 && (w3 == 0 || w3 == v6_lo))
            || (w0 == 0 && w1 == 0 && w2 == v4_mapped_prefix && (w3 == 0 || w3 == v4_lo))
    };
    if !addr_matches {
        return None;
    }
    // Columns 4..=8: tx/rx, tr/tm, retrnsmt, uid, timeout; column 9 is inode.
    for _ in 0..5 {
        let _ = fields.next()?;
    }
    let inode_str = fields.next()?;
    let inode = inode_str.parse::<u64>().ok()?;
    if inode == 0 { None } else { Some(inode) }
}

/// Extracts `<inode>` from a Linux `/proc/<pid>/fd/<n>` symlink target `"socket:[<inode>]"`.
#[must_use]
pub fn parse_proc_socket_link_inode(target: &str) -> Option<u64> {
    let inner = target.strip_prefix("socket:[")?.strip_suffix(']')?;
    let inode = inner.parse::<u64>().ok()?;
    if inode == 0 { None } else { Some(inode) }
}

/// Failure reported by `_FORTIFY_SOURCE` length validation (`buflen < requested`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FortifyError {
    /// Requested byte count exceeds the compiler-known destination buffer size.
    BufferOverflow { requested: usize, buflen: usize },
    /// Element count multiplied by element size overflowed `usize`.
    SizeOverflow { count: usize, elem_size: usize },
}

/// Validates glibc `_FORTIFY_SOURCE` byte-count bounds (`__read_chk`, `__recv_chk`,
/// `__recvfrom_chk`).
pub const fn validate_fortify_bytes(requested: usize, buflen: usize) -> Result<(), FortifyError> {
    if requested > buflen {
        return Err(FortifyError::BufferOverflow { requested, buflen });
    }
    Ok(())
}

/// Validates glibc `_FORTIFY_SOURCE` array bounds (`__poll_chk`, `__ppoll_chk`).
pub const fn validate_fortify_array(
    count: usize,
    elem_size: usize,
    buflen: usize,
) -> Result<(), FortifyError> {
    match count.checked_mul(elem_size) {
        Some(requested) => validate_fortify_bytes(requested, buflen),
        None => Err(FortifyError::SizeOverflow { count, elem_size }),
    }
}
