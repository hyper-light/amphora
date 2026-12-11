//! Pure cross-OS rendezvous discovery (`AF_UNIX` & TCP loopback `127.0.0.1`/`::1`) and
//! glibc `_FORTIFY_SOURCE` buffer-length validation.

use std::ffi::OsStr;
use std::path::{Path, PathBuf};

/// Parsed connect destination eligible for transparent `--pg-shm` auto-upgrade.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectTarget {
    /// Local filesystem Unix domain socket path (e.g. `/run/postgresql/.s.PGSQL.5432`).
    UnixSocket(PathBuf),
    /// Local IPv4 (`127.0.0.1`) or IPv6 (`::1`) loopback TCP endpoint.
    LoopbackTcp { port: u16 },
}

/// Environment-driven `--pg-shm` discovery policy parsed once at the boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShmEnvConfig {
    /// Explicit opt-out (`AMPHORA_PG_SHM=off|none|0`).
    Disabled,
    /// Explicit rendezvous path override (`AMPHORA_PG_SHM=<path>`).
    ExplicitPath(PathBuf),
    /// Automatic discovery via sibling `<uds>.shm`, `AMPHORA_PG_SHM_DIR`, and standard PG dirs.
    Auto {
        shm_dir: Option<PathBuf>,
        default_dirs: Vec<PathBuf>,
    },
}

impl ShmEnvConfig {
    /// Parses environment strings into a validated discovery configuration.
    #[must_use]
    pub fn from_values(
        pg_shm: Option<&OsStr>,
        pg_shm_dir: Option<&OsStr>,
        default_dirs: Vec<PathBuf>,
    ) -> Self {
        if let Some(val) = pg_shm {
            let trimmed = val.to_string_lossy();
            let s = trimmed.trim();
            if s.eq_ignore_ascii_case("off") || s.eq_ignore_ascii_case("none") || s == "0" {
                return Self::Disabled;
            }
            if !s.is_empty() {
                return Self::ExplicitPath(PathBuf::from(val));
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
        }
    }

    /// Reads `AMPHORA_PG_SHM`, `AMPHORA_PG_SHM_DIR`, and platform-standard PostgreSQL socket
    /// directories from the current process environment.
    #[must_use]
    pub fn from_env() -> Self {
        let pg_shm = std::env::var_os("AMPHORA_PG_SHM");
        let pg_shm_dir = std::env::var_os("AMPHORA_PG_SHM_DIR");
        Self::from_values(
            pg_shm.as_deref(),
            pg_shm_dir.as_deref(),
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

/// Returns true when `path`'s final filename is a PostgreSQL Unix socket `.s.PGSQL.<port>` (and
/// not already a `.shm` rendezvous socket).
#[must_use]
pub fn is_pg_unix_socket_path(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    name.starts_with(".s.PGSQL.") && !name.ends_with(".shm")
}

fn push_unique(out: &mut Vec<PathBuf>, candidate: PathBuf) {
    if !out.contains(&candidate) {
        out.push(candidate);
    }
}

/// Resolves ordered `--pg-shm` rendezvous path candidates for `target` under `config`.
///
/// An empty vector means this connect target must bypass SHM and proceed directly to the OS socket.
#[must_use]
pub fn resolve_candidates(target: &ConnectTarget, config: &ShmEnvConfig) -> Vec<PathBuf> {
    let mut out = Vec::new();
    match (target, config) {
        (_, ShmEnvConfig::Disabled) => out,
        (ConnectTarget::UnixSocket(unix_path), ShmEnvConfig::ExplicitPath(explicit)) => {
            if is_pg_unix_socket_path(unix_path) {
                out.push(explicit.clone());
            }
            out
        }
        (
            ConnectTarget::UnixSocket(unix_path),
            ShmEnvConfig::Auto {
                shm_dir,
                default_dirs: _,
            },
        ) => {
            if !is_pg_unix_socket_path(unix_path) {
                return out;
            }
            let mut sibling = unix_path.as_os_str().to_os_string();
            sibling.push(".shm");
            push_unique(&mut out, PathBuf::from(sibling));
            if let Some(dir) = shm_dir
                && let Some(file_name) = unix_path.file_name()
            {
                let mut name = file_name.to_os_string();
                name.push(".shm");
                push_unique(&mut out, dir.join(name));
            }
            out
        }
        (ConnectTarget::LoopbackTcp { port }, ShmEnvConfig::ExplicitPath(explicit)) => {
            if *port != 0 {
                out.push(explicit.clone());
            }
            out
        }
        (
            ConnectTarget::LoopbackTcp { port },
            ShmEnvConfig::Auto {
                shm_dir,
                default_dirs,
            },
        ) => {
            if *port == 0 {
                return out;
            }
            let file_name = format!(".s.PGSQL.{port}.shm");
            if let Some(dir) = shm_dir {
                push_unique(&mut out, dir.join(&file_name));
            }
            for dir in default_dirs {
                push_unique(&mut out, dir.join(&file_name));
            }
            out
        }
    }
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
