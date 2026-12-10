//! First-class PostgreSQL 19 Unix domain socket listener (`.s.PGSQL.<port>`,
//! `src/include/libpq/pqcomm.h` `UNIXSOCK_PATH`).
//!
//! Integrated directly into `hyper-rt` via [`hyper_rt::local::serve`] so accepted Unix connections
//! distribute across every shard of the runtime identically to TCP and execute on the single
//! unified [`super::listener::drive_pg_session`] path (zero `unsafe`, clean non-Unix stub for
//! Windows amd64/arm64 parity).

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
        serving: Option<Serving<PathBuf>>,
        path: PathBuf,
        identity: Option<(u64, u64)>,
    }

    impl PgUnixServing {
        /// Filesystem path of the bound `.s.PGSQL.<port>` socket.
        #[must_use]
        pub fn socket_path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for PgUnixServing {
        fn drop(&mut self) {
            self.serving.take();
            let Ok(meta) = std::fs::symlink_metadata(&self.path) else {
                return;
            };
            if !meta.file_type().is_socket() {
                return;
            }
            if let Some((dev, ino)) = self.identity
                && (meta.dev(), meta.ino()) != (dev, ino)
            {
                return;
            }
            let _ = std::fs::remove_file(&self.path);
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
        match std::fs::symlink_metadata(&sock_path) {
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(sock_path),
            Err(err) => Err(err).with_context(|| {
                format!(
                    "inspecting PostgreSQL Unix socket path {}",
                    sock_path.display()
                )
            }),
            Ok(meta) => {
                if !meta.file_type().is_socket() {
                    bail!(
                        "refusing to overwrite non-socket file at {}",
                        sock_path.display()
                    );
                }
                match StdUnixStream::connect(&sock_path) {
                    Ok(_) => bail!(
                        "another PostgreSQL listener is already active at {}",
                        sock_path.display()
                    ),
                    Err(err)
                        if matches!(
                            err.kind(),
                            ErrorKind::ConnectionRefused | ErrorKind::NotFound
                        ) =>
                    {
                        std::fs::remove_file(&sock_path).with_context(|| {
                            format!(
                                "removing stale PostgreSQL Unix socket {}",
                                sock_path.display()
                            )
                        })?;
                        Ok(sock_path)
                    }
                    Err(err) => Err(err).with_context(|| {
                        format!(
                            "probing existing PostgreSQL Unix socket {}",
                            sock_path.display()
                        )
                    }),
                }
            }
        }
    }

    /// Binds `<dir>/.s.PGSQL.<port>` and serves accepted connections across every shard of
    /// `runtime` via [`hyper_rt::local::serve`].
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
        let sock_path = prepare_pg_unix_socket_path(dir, port)?;
        let serving = hyper_rt::local::serve(runtime, &sock_path, backlog, budget, handler)
            .map_err(|e| {
                anyhow::anyhow!(
                    "binding PostgreSQL Unix socket {}: {e}",
                    sock_path.display()
                )
            })?;
        let identity = std::fs::symlink_metadata(&sock_path)
            .ok()
            .filter(|m| m.file_type().is_socket())
            .map(|m| (m.dev(), m.ino()));
        Ok(PgUnixServing {
            serving: Some(serving),
            path: sock_path,
            identity,
        })
    }
}

#[cfg(not(unix))]
mod imp {
    use std::future::Future;
    use std::path::{Path, PathBuf};

    use anyhow::{Result, bail};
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

pub use imp::{PgUnixServing, prepare_pg_unix_socket_path, serve_pg_unix};
