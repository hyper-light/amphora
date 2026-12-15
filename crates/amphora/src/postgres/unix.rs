//! First-class PostgreSQL 19 Unix domain socket listener (`.s.PGSQL.<port>`,
//! `src/include/libpq/pqcomm.h` `UNIXSOCK_PATH`).
//!
//! Integrated directly into `hyper-rt` via [`hyper_rt::local::serve`] so accepted Unix connections
//! are placed on the runtime's shards as TCP's are and execute on the single unified
//! [`super::listener::serve_pg_session`] path (zero `unsafe`, clean non-Unix stub for
//! Windows amd64/arm64 parity). [`SocketFile`] is the path a local listener binds: this one's, the
//! shared-memory one's ([`super::shm`]) and the daemon's owner's ([`crate::daemon`]).

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use hyper_rt::RtError;
use hyper_rt::local::LocalStream;
use hyper_rt::runtime::LocalRuntime;

use imp::Identity;

/// PostgreSQL default port (`DEF_PGPORT`, `src/include/pg_config_manual.h`).
pub const DEFAULT_PG_PORT: u16 = 5432;

/// Standard PostgreSQL Unix domain socket filename `<dir>/.s.PGSQL.<port>`
/// (`src/include/libpq/pqcomm.h` `UNIXSOCK_PATH`).
#[must_use]
pub fn pg_unix_socket_path(dir: &Path, port: u16) -> PathBuf {
    dir.join(format!(".s.PGSQL.{port}"))
}

/// What a path a local listener is to bind holds. A live listener's socket, and anything that isn't
/// a socket, is neither: [`look`] refuses it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holds {
    Nothing,
    /// This very socket, which no listener answers on.
    DeadSocket(Identity),
}

/// What `path` holds, changing nothing. Refused for a file that isn't a socket, followed through no
/// link, and for a socket a listener answers on.
fn look(path: &Path) -> Result<Holds> {
    let Some(found) = imp::socket_at(path)? else {
        return Ok(Holds::Nothing);
    };
    if answers(path)? {
        bail!("another listener is already active at {}", path.display());
    }
    // It is the socket found that refused the connection, not one that took its name meanwhile.
    match imp::socket_at(path)? {
        None => Ok(Holds::Nothing),
        Some(now) if now == found => Ok(Holds::DeadSocket(found)),
        Some(_) => bail!(
            "the socket at {} was replaced as it was read",
            path.display()
        ),
    }
}

/// Whether a listener answers at `path`, asked without waiting for it. Only a refused connection
/// says none does.
fn answers(path: &Path) -> Result<bool> {
    let mut runtime = LocalRuntime::new(&crate::daemon::runtime_config(1, 16)?)
        .map_err(|e| anyhow!("starting the runtime that probes a socket: {e}"))?;
    let target = path.to_path_buf();
    let reached = runtime
        .block_on(async move { LocalStream::connect(&target).await.map(drop) })
        .map_err(|e| anyhow!("probing the socket at {}: {e}", path.display()))?;
    match reached {
        // No room in the accept queue of a listener that is there (Linux's `EAGAIN`, unix(7)).
        Ok(()) | Err(RtError::WouldBlock { .. }) => Ok(true),
        Err(RtError::DriverRefused {
            code: Some(code), ..
        }) if imp::no_listener(code) => Ok(false),
        Err(e) => bail!("probing the socket at {}: {e}", path.display()),
    }
}

/// Unlinks the socket `dead` that [`look`] found at `path`, and nothing else: one listener starting
/// in its folder at a time ([`imp::lock_folder`]) looks again and unlinks only what it found before.
/// Refused, leaving the path as it is, when a listener answers there by now, or it holds another
/// object; and while another start holds the folder.
fn reclaim(path: &Path, dead: Identity) -> Result<()> {
    let folder = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let _alone = imp::lock_folder(folder)?;
    match look(path)? {
        Holds::Nothing => Ok(()),
        Holds::DeadSocket(now) if now == dead => std::fs::remove_file(path)
            .with_context(|| format!("removing the dead socket {}", path.display())),
        Holds::DeadSocket(_) => bail!(
            "the socket at {} was replaced before it was cleared",
            path.display()
        ),
    }
}

/// Read-only check that a listener may bind `path`: it holds nothing, or a socket no listener
/// answers on.
pub(crate) fn check_socket_path_available(path: &Path) -> Result<()> {
    look(path).map(|_| ())
}

/// The path a local listener binds. Claimed before the bind, it holds nothing; bound, it is unlinked
/// when dropped if it still holds the socket bound.
pub struct SocketFile {
    path: PathBuf,
    bound: Option<Identity>,
}

impl SocketFile {
    /// Claims `path`, clearing a socket no one listens on. Refused when it holds anything else.
    pub(crate) fn claim(path: &Path) -> Result<Self> {
        if let Holds::DeadSocket(dead) = look(path)? {
            reclaim(path, dead)?;
        }
        Ok(Self {
            path: path.to_path_buf(),
            bound: None,
        })
    }

    /// The path once a listener bound it.
    pub(crate) fn bound(mut self) -> Self {
        self.bound = imp::socket_at(&self.path).ok().flatten();
        self
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        if self.bound.is_some() && imp::socket_at(&self.path).ok().flatten() == self.bound {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[cfg(unix)]
mod imp {
    use std::fs::{File, TryLockError};
    use std::future::Future;
    use std::io::ErrorKind;
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    use std::os::unix::net::{SocketAddr as StdUnixSocketAddr, UnixListener as StdUnixListener};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU32, Ordering};

    use anyhow::{Context, Result, bail};
    use hyper_rt::local::LocalStream;
    use hyper_rt::runtime::Runtime;
    use hyper_rt::tcp::{ConnectionBudget, Serving};

    use super::{SocketFile, check_socket_path_available, pg_unix_socket_path};

    static PROBE_SEQ: AtomicU32 = AtomicU32::new(0);

    /// Active PostgreSQL Unix domain socket listener handle. Dropping this handle stops the
    /// shard accept loop first and unlinks `.s.PGSQL.<port>` only if it is still the socket inode
    /// this handle bound.
    pub struct PgUnixServing {
        // Dropped in this order: the accept loop, then the path.
        serving: Serving<PathBuf>,
        file: SocketFile,
    }

    impl PgUnixServing {
        /// Filesystem path of the bound `.s.PGSQL.<port>` socket.
        #[must_use]
        pub fn socket_path(&self) -> &Path {
            self.file.path()
        }

        /// The connections open on each shard now, and how many shards serve sockets.
        #[must_use]
        pub fn serving(&self) -> &Serving<PathBuf> {
            &self.serving
        }
    }

    /// Which file a path names, as its file system does.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) struct Identity {
        device: u64,
        inode: u64,
    }

    /// The socket `path` names, if it names anything. Refused when it names any other file.
    pub(super) fn socket_at(path: &Path) -> Result<Option<Identity>> {
        let found = match std::fs::symlink_metadata(path) {
            Ok(found) => found,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("inspecting socket path {}", path.display()));
            }
        };
        if !found.file_type().is_socket() {
            bail!(
                "refusing to overwrite non-socket file at {}",
                path.display()
            );
        }
        Ok(Some(Identity {
            device: found.dev(),
            inode: found.ino(),
        }))
    }

    /// Holds `folder` against every other start that clears a socket in it, until it is dropped, as
    /// PostgreSQL's postmaster holds an interlock file beside its socket (`CreateSocketLockFile`,
    /// REL_19_0 src/backend/utils/init/miscinit.c); the folder's own lock leaves no file behind.
    /// Refused while another holds it.
    pub(super) fn lock_folder(folder: &Path) -> Result<File> {
        let lock = File::open(folder)
            .with_context(|| format!("opening the socket's folder {}", folder.display()))?;
        match lock.try_lock() {
            Ok(()) => Ok(lock),
            Err(TryLockError::WouldBlock) => bail!(
                "another start is clearing a socket in {}; start again once it is done",
                folder.display()
            ),
            Err(TryLockError::Error(err)) => Err(err)
                .with_context(|| format!("locking the socket's folder {}", folder.display())),
        }
    }

    /// Whether a connection refused with `code` found no listener.
    pub(super) fn no_listener(code: i32) -> bool {
        use rustix::io::Errno;
        [Errno::CONNREFUSED, Errno::NOENT]
            .map(Errno::raw_os_error)
            .contains(&code)
    }

    /// [`claim_pg_unix_socket`]'s path.
    pub fn prepare_pg_unix_socket_path(dir: &Path, port: u16) -> Result<PathBuf> {
        Ok(claim_pg_unix_socket(dir, port)?.path().to_path_buf())
    }

    /// Makes `dir` if it is missing and claims `<dir>/.s.PGSQL.<port>` in it ([`SocketFile::claim`]).
    fn claim_pg_unix_socket(dir: &Path, port: u16) -> Result<SocketFile> {
        if let Ok(meta) = std::fs::symlink_metadata(dir)
            && !meta.file_type().is_dir()
        {
            bail!(
                "PostgreSQL Unix socket directory {} is not a directory",
                dir.display()
            );
        }
        std::fs::create_dir_all(dir).with_context(|| {
            format!(
                "creating PostgreSQL Unix socket directory {}",
                dir.display()
            )
        })?;
        SocketFile::claim(&pg_unix_socket_path(dir, port))
    }

    /// Probes `dir` by binding and immediately removing a short temporary Unix socket whose name
    /// (`.p<7-hex>`, <= 9 bytes) is strictly shorter than `.s.PGSQL.1` (10 bytes), verifying
    /// directory permissions and filesystem socket support before storage opens.
    fn probe_unix_socket_dir_bindable(dir: &Path) -> Result<()> {
        // 7 hex digits (`0..=0x0fff_ffff`) keeps `.p<hex>` <= 9 bytes, strictly shorter than
        // PostgreSQL's shortest valid socket name `.s.PGSQL.1` (10 bytes).
        const SEVEN_HEX_DIGIT_MASK: u32 = 0x0FFF_FFFF;
        let pid = std::process::id();
        let max_attempts = std::thread::available_parallelism()
            .map_or(1, std::num::NonZero::get)
            .saturating_add(1);
        for _ in 0..max_attempts {
            let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
            let tag = (pid ^ seq) & SEVEN_HEX_DIGIT_MASK;
            let probe = dir.join(format!(".p{tag:x}"));
            match StdUnixListener::bind(&probe) {
                Ok(listener) => {
                    drop(listener);
                    let _ = std::fs::remove_file(&probe);
                    return Ok(());
                }
                Err(err) if err.kind() == ErrorKind::AddrInUse => continue,
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!(
                            "binding PostgreSQL Unix socket in directory {}",
                            dir.display()
                        )
                    });
                }
            }
        }
        bail!(
            "probing PostgreSQL Unix socket directory {}: probe socket names in use",
            dir.display()
        )
    }

    /// Validates `dir` (directory type, ancestor directories, OS `sockaddr_un::sun_path` length,
    /// fixed-port target availability, and live socket bindability) before daemon storage opens.
    /// Any missing directory components created are passed outermost-first to `on_created_dir`.
    pub(crate) fn preflight_pg_unix_dir(
        dir: &Path,
        fixed_port: Option<u16>,
        on_created_dir: &mut impl FnMut(PathBuf),
    ) -> Result<()> {
        let dir_exists = match std::fs::symlink_metadata(dir) {
            Ok(meta) if !meta.file_type().is_dir() => {
                bail!(
                    "PostgreSQL Unix socket directory {} is not a directory",
                    dir.display()
                );
            }
            Ok(_) => true,
            Err(err) if err.kind() == ErrorKind::NotFound => false,
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "inspecting PostgreSQL Unix socket directory {}",
                        dir.display()
                    )
                });
            }
        };

        // Validate exact OS `sockaddr_un::sun_path` length before creating any directory.
        let worst_port = fixed_port.unwrap_or(u16::MAX);
        let checked_sock = pg_unix_socket_path(dir, worst_port);
        StdUnixSocketAddr::from_pathname(&checked_sock).with_context(|| {
            format!(
                "invalid PostgreSQL Unix socket path {}",
                checked_sock.display()
            )
        })?;

        if !dir_exists {
            let mut missing = Vec::new();
            let mut cur = dir;
            loop {
                match std::fs::symlink_metadata(cur) {
                    Ok(meta) if meta.file_type().is_dir() => break,
                    Ok(meta)
                        if meta.file_type().is_symlink()
                            && std::fs::metadata(cur).is_ok_and(|m| m.is_dir()) =>
                    {
                        break;
                    }
                    Ok(_) => {
                        bail!(
                            "PostgreSQL Unix socket directory {}: {} is not a directory",
                            dir.display(),
                            cur.display()
                        );
                    }
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        missing.push(cur.to_path_buf());
                        match cur.parent() {
                            Some(parent) if !parent.as_os_str().is_empty() && parent != cur => {
                                cur = parent;
                            }
                            _ => break,
                        }
                    }
                    Err(e) => {
                        return Err(e).with_context(|| {
                            format!(
                                "inspecting PostgreSQL Unix socket directory {}",
                                dir.display()
                            )
                        });
                    }
                }
            }
            missing.reverse();
            for to_create in missing {
                match std::fs::create_dir(&to_create) {
                    Ok(()) => on_created_dir(to_create),
                    Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                        if !std::fs::metadata(&to_create).is_ok_and(|m| m.is_dir()) {
                            bail!(
                                "PostgreSQL Unix socket directory {}: {} is not a directory",
                                dir.display(),
                                to_create.display()
                            );
                        }
                    }
                    Err(e) => {
                        return Err(e).with_context(|| {
                            format!(
                                "creating PostgreSQL Unix socket directory {}",
                                dir.display()
                            )
                        });
                    }
                }
            }
        }

        if let Some(port) = fixed_port {
            let sock_path = pg_unix_socket_path(dir, port);
            check_socket_path_available(&sock_path)?;
        }
        probe_unix_socket_dir_bindable(dir)
    }

    /// Binds `<dir>/.s.PGSQL.<port>` and serves accepted connections on the shards of `runtime`
    /// via [`hyper_rt::local::serve`].
    pub fn serve_pg_unix<H, F>(
        runtime: &Runtime,
        dir: &Path,
        port: u16,
        backlog: u32,
        budget: ConnectionBudget,
        handler: H,
    ) -> Result<PgUnixServing>
    where
        H: Fn(LocalStream) -> F + Clone + Send + 'static,
        F: Future<Output = ()> + 'static,
    {
        let file = claim_pg_unix_socket(dir, port)?;
        let serving = hyper_rt::local::serve(runtime, file.path(), backlog, budget, handler)
            .map_err(|e| {
                anyhow::anyhow!(
                    "binding PostgreSQL Unix socket {}: {e}",
                    file.path().display()
                )
            })?;
        Ok(PgUnixServing {
            serving,
            file: file.bound(),
        })
    }
}

#[cfg(not(unix))]
mod imp {
    use std::future::Future;
    use std::io::ErrorKind;
    use std::os::windows::fs::MetadataExt;
    use std::path::{Path, PathBuf};

    use anyhow::{Context, Result, bail};
    use hyper_rt::local::LocalStream;
    use hyper_rt::runtime::Runtime;
    use hyper_rt::tcp::ConnectionBudget;

    /// Non-Unix placeholder handle so Windows amd64/arm64 compiles cleanly without Unix socket
    /// APIs.
    pub struct PgUnixServing {
        path: PathBuf,
    }

    impl PgUnixServing {
        #[must_use]
        pub fn socket_path(&self) -> &Path {
            &self.path
        }
    }

    /// Which file a path names: when it was made and last written. A file that takes its name within
    /// NTFS's tunnelling time is given the first, never the second.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) struct Identity {
        made: u64,
        written: u64,
    }

    /// `FILE_ATTRIBUTE_REPARSE_POINT` (Microsoft, File Attribute Constants).
    const REPARSE_POINT: u32 = 0x400;

    /// The socket `path` names, if it names anything: a reparse point of no bytes that is no link
    /// (`IO_REPARSE_TAG_AF_UNIX`, [MS-FSCC] section 2.1.2.1). Refused when it names any other file.
    pub(super) fn socket_at(path: &Path) -> Result<Option<Identity>> {
        let found = match std::fs::symlink_metadata(path) {
            Ok(found) => found,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("inspecting socket path {}", path.display()));
            }
        };
        let kind = found.file_type();
        let socket = found.file_attributes() & REPARSE_POINT != 0
            && !kind.is_symlink()
            && !kind.is_dir()
            && found.len() == 0;
        if !socket {
            bail!(
                "refusing to overwrite non-socket file at {}",
                path.display()
            );
        }
        Ok(Some(Identity {
            made: found.creation_time(),
            written: found.last_write_time(),
        }))
    }

    /// What [`lock_folder`] holds here: nothing. Windows locks no folder (`LockFileEx` takes files),
    /// so two starts that clear one socket are kept apart only by each looking again just before it
    /// unlinks.
    pub(super) struct Unlocked;

    pub(super) fn lock_folder(_folder: &Path) -> Result<Unlocked> {
        Ok(Unlocked)
    }

    /// Whether a connection refused with `code` found no listener: `WSAECONNREFUSED` (Microsoft,
    /// Windows Sockets Error Codes).
    pub(super) fn no_listener(code: i32) -> bool {
        code == 10_061
    }

    pub(crate) fn preflight_pg_unix_dir(
        dir: &Path,
        _fixed_port: Option<u16>,
        _on_created_dir: &mut impl FnMut(PathBuf),
    ) -> Result<()> {
        let _ = prepare_pg_unix_socket_path(dir, 0)?;
        Ok(())
    }

    pub fn prepare_pg_unix_socket_path(dir: &Path, _port: u16) -> Result<PathBuf> {
        bail!(
            "PostgreSQL Unix domain socket listeners are only supported on Unix platforms (requested {})",
            dir.display()
        );
    }

    pub fn serve_pg_unix<H, F>(
        _runtime: &Runtime,
        dir: &Path,
        _port: u16,
        _backlog: u32,
        _budget: ConnectionBudget,
        _handler: H,
    ) -> Result<PgUnixServing>
    where
        H: Fn(LocalStream) -> F + Clone + Send + 'static,
        F: Future<Output = ()> + 'static,
    {
        let _ = prepare_pg_unix_socket_path(dir, 0)?;
        unreachable_platform(dir)
    }

    fn unreachable_platform(dir: &Path) -> Result<PgUnixServing> {
        bail!(
            "PostgreSQL Unix domain socket listeners are only supported on Unix platforms (requested {})",
            dir.display()
        )
    }
}

pub(crate) use imp::preflight_pg_unix_dir;
pub use imp::{PgUnixServing, prepare_pg_unix_socket_path, serve_pg_unix};

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::net::{UnixListener, UnixStream};

    use super::*;

    /// A socket at `path` whose listener is gone.
    fn dead_socket(path: &Path) -> Identity {
        drop(UnixListener::bind(path).unwrap());
        match look(path).unwrap() {
            Holds::DeadSocket(dead) => dead,
            Holds::Nothing => panic!("no socket was left at {}", path.display()),
        }
    }

    /// REV-MAIN-L134-L136 P2 (a listener's path, CLAUDE.md section 3). Do: claim a path that holds
    /// nothing, then have another listener take it before ours binds. Expect: the claim made and
    /// unlinked nothing, and the listener that came first keeps its path and answers.
    #[test]
    fn a_claim_of_an_absent_path_unlinks_nothing_a_listener_put_there_since() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s");
        assert_eq!(look(&path).unwrap(), Holds::Nothing);
        let claimed = SocketFile::claim(&path).unwrap();
        assert!(!path.exists());
        let first = UnixListener::bind(&path).unwrap();
        assert!(UnixListener::bind(&path).is_err(), "bound over a listener");
        drop(claimed);
        UnixStream::connect(&path).unwrap();
        first.accept().unwrap();
    }

    /// REV-MAIN-L134-L136 P2. Do: find a dead socket, then have a live listener, a regular file, and
    /// another dead socket in turn take its name before it is cleared. Expect: each clearing is
    /// refused, the listener still answering, the file's bytes and the other socket left as they
    /// were; and with nothing in its place, the dead socket itself cleared.
    #[test]
    fn a_dead_socket_is_cleared_only_while_it_is_the_one_found() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s");
        // The found socket's inode is held by a second name, so that none after takes its number.
        let found = |path: &Path, kept: &str| {
            let dead = dead_socket(path);
            std::fs::rename(path, dir.path().join(kept)).unwrap();
            dead
        };

        let dead = found(&path, "first");
        let live = UnixListener::bind(&path).unwrap();
        reclaim(&path, dead).unwrap_err();
        UnixStream::connect(&path).unwrap();
        live.accept().unwrap();
        drop(live);
        std::fs::remove_file(&path).unwrap();

        let dead = found(&path, "second");
        std::fs::write(&path, b"a file of the operator's").unwrap();
        reclaim(&path, dead).unwrap_err();
        assert_eq!(std::fs::read(&path).unwrap(), b"a file of the operator's");
        std::fs::remove_file(&path).unwrap();

        let dead = found(&path, "third");
        let other = dead_socket(&path);
        assert_ne!(other, dead);
        reclaim(&path, dead).unwrap_err();
        assert_eq!(look(&path).unwrap(), Holds::DeadSocket(other));

        reclaim(&path, other).unwrap();
        assert_eq!(look(&path).unwrap(), Holds::Nothing);
    }

    /// Do: look at and claim a regular file, a folder, a link to a dead socket and a live listener's
    /// socket. Expect: each refused and left as it was, the dead socket behind the link with it.
    #[test]
    fn a_path_that_holds_anything_but_a_dead_socket_is_refused_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        std::fs::write(at("file"), b"kept").unwrap();
        std::fs::create_dir(at("folder")).unwrap();
        let dead = dead_socket(&at("dead"));
        std::os::unix::fs::symlink(at("dead"), at("link")).unwrap();
        let live = UnixListener::bind(at("live")).unwrap();
        for name in ["file", "folder", "link", "live"] {
            assert!(check_socket_path_available(&at(name)).is_err(), "{name}");
            assert!(SocketFile::claim(&at(name)).is_err(), "{name}");
        }
        assert_eq!(std::fs::read(at("file")).unwrap(), b"kept");
        assert!(at("folder").is_dir());
        assert_eq!(std::fs::read_link(at("link")).unwrap(), at("dead"));
        assert_eq!(look(&at("dead")).unwrap(), Holds::DeadSocket(dead));
        UnixStream::connect(at("live")).unwrap();
        drop(live);
    }
}
