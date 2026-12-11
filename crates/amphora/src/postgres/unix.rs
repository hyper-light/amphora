//! First-class PostgreSQL 19 Unix domain socket listener (`.s.PGSQL.<port>`,
//! `src/include/libpq/pqcomm.h` `UNIXSOCK_PATH`).
//!
//! Integrated directly into `hyper-rt` via [`hyper_rt::local::serve`] so accepted Unix connections
//! are placed on the runtime's shards as TCP's are and execute on the single unified
//! [`super::listener::serve_pg_session`] path (zero `unsafe`, clean non-Unix stub for
//! Windows amd64/arm64 parity). [`SocketFile`] is the path a local listener binds, this one's and the
//! shared-memory one's ([`super::shm`]).

use std::path::{Path, PathBuf};

/// PostgreSQL default port (`DEF_PGPORT`, `src/include/pg_config_manual.h`).
pub const DEFAULT_PG_PORT: u16 = 5432;

/// Standard PostgreSQL Unix domain socket filename `<dir>/.s.PGSQL.<port>`
/// (`src/include/libpq/pqcomm.h` `UNIXSOCK_PATH`).
#[must_use]
pub fn pg_unix_socket_path(dir: &Path, port: u16) -> PathBuf {
    dir.join(format!(".s.PGSQL.{port}"))
}

#[cfg(unix)]
mod imp {
    use std::future::Future;
    use std::io::ErrorKind;
    use std::os::unix::fs::{FileTypeExt, MetadataExt};
    use std::os::unix::net::UnixStream as StdUnixStream;
    use std::path::{Path, PathBuf};

    use anyhow::{Context, Result, bail};
    use hyper_rt::local::LocalStream;
    use hyper_rt::runtime::Runtime;
    use hyper_rt::tcp::{ConnectionBudget, Serving};

    use super::pg_unix_socket_path;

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

    /// The path a local listener binds. Claimed before the bind, it names nothing or a dead listener's
    /// socket no longer there; bound, it is unlinked when dropped if it is still the inode bound.
    pub struct SocketFile {
        path: PathBuf,
        identity: Option<(u64, u64)>,
    }

    impl SocketFile {
        /// Claims `path`, removing a socket no one listens on. Refused when it holds anything else.
        pub(crate) fn claim(path: &Path) -> Result<Self> {
            clear_dead_socket(path)?;
            Ok(Self {
                path: path.to_path_buf(),
                identity: None,
            })
        }

        /// The path once a listener bound it.
        pub(crate) fn bound(mut self) -> Self {
            self.identity = std::fs::symlink_metadata(&self.path)
                .ok()
                .filter(|meta| meta.file_type().is_socket())
                .map(|meta| (meta.dev(), meta.ino()));
            self
        }

        pub(crate) fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for SocketFile {
        fn drop(&mut self) {
            let Some(bound) = self.identity else {
                return;
            };
            let Ok(meta) = std::fs::symlink_metadata(&self.path) else {
                return;
            };
            if meta.file_type().is_socket() && (meta.dev(), meta.ino()) == bound {
                let _ = std::fs::remove_file(&self.path);
            }
        }
    }

    /// Validates `dir`, refuses to overwrite any existing non-socket file or live socket, removes
    /// verified stale sockets, and returns `<dir>/.s.PGSQL.<port>`.
    pub fn prepare_pg_unix_socket_path(dir: &Path, port: u16) -> Result<PathBuf> {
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
        let sock_path = pg_unix_socket_path(dir, port);
        clear_dead_socket(&sock_path)?;
        Ok(sock_path)
    }

    /// Leaves nothing at `path`: a socket no one listens on is removed. Refuses any other file, and a
    /// socket a listener answers on.
    fn clear_dead_socket(path: &Path) -> Result<()> {
        match std::fs::symlink_metadata(path) {
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err)
                .with_context(|| format!("inspecting PostgreSQL socket path {}", path.display())),
            Ok(meta) => {
                if !meta.file_type().is_socket() {
                    bail!(
                        "refusing to overwrite non-socket file at {}",
                        path.display()
                    );
                }
                match StdUnixStream::connect(path) {
                    Ok(_) => bail!(
                        "another PostgreSQL listener is already active at {}",
                        path.display()
                    ),
                    Err(err)
                        if matches!(
                            err.kind(),
                            ErrorKind::ConnectionRefused | ErrorKind::NotFound
                        ) =>
                    {
                        std::fs::remove_file(path).with_context(|| {
                            format!("removing stale PostgreSQL socket {}", path.display())
                        })
                    }
                    Err(err) => Err(err).with_context(|| {
                        format!("probing existing PostgreSQL socket {}", path.display())
                    }),
                }
            }
        }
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
        let file = SocketFile {
            path: prepare_pg_unix_socket_path(dir, port)?,
            identity: None,
        };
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

    /// The path a local listener binds, unlinked when dropped once bound.
    pub struct SocketFile {
        path: PathBuf,
        bound: bool,
    }

    impl SocketFile {
        /// Claims `path`. Refused when it holds anything: Windows tells a dead listener's socket from no
        /// other file here.
        pub(crate) fn claim(path: &Path) -> Result<Self> {
            if path
                .try_exists()
                .with_context(|| format!("inspecting PostgreSQL socket path {}", path.display()))?
            {
                bail!("refusing to overwrite the file at {}", path.display());
            }
            Ok(Self {
                path: path.to_path_buf(),
                bound: false,
            })
        }

        /// The path once a listener bound it.
        pub(crate) fn bound(mut self) -> Self {
            self.bound = true;
            self
        }

        pub(crate) fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for SocketFile {
        fn drop(&mut self) {
            if self.bound {
                let _ = std::fs::remove_file(&self.path);
            }
        }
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

pub use imp::{PgUnixServing, SocketFile, prepare_pg_unix_socket_path, serve_pg_unix};
