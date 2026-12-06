//! The PostgreSQL listener: the shell that drives [`Session`]s over hyper-rt's sockets
//! (docs/design/postgres.md, decision 2; unit 2 of its section 11). Each connection is a task on the
//! event loop that wakes only when its socket is readable or writable. Each session's state and
//! the frame it holds are charged to the process's memory budget ([`Use::Sessions`]). A session
//! the server has no room for is refused `53300` after its startup packet, as PostgreSQL refuses
//! one. A frame the budget can't hold is refused `53200`. A session's statements run on a connection of
//! its own to the listener's database ([`Database`]), opened once its role is authenticated.
//!
//! Supports both `SSLRequest` TLS upgrade (`Next::StartTls` + `SCRAM-SHA-256-PLUS` channel binding)
//! and PostgreSQL 19 direct TLS (`Next::StartDirectTls` with ALPN `postgresql`), plus zero-downtime
//! live certificate reload via [`PgTls::reload`].

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io::{Cursor, Read, Write};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, RwLock};
use std::task::Poll;
use std::time::Duration;

use anyhow::{Context, anyhow, ensure};
use hyper_rt::RtError;
use hyper_rt::futures::sleep;
use hyper_rt::tcp::{TcpListener, TcpStream};
use hyper_tls::pki_types::pem::PemObject;
use hyper_tls::pki_types::{CertificateDer, PrivateKeyDer};
use hyper_tls::{ServerConfig, ServerConnection};
use sha2::{Digest, Sha256};

#[cfg(feature = "cli")]
use std::net::SocketAddr;

#[cfg(feature = "cli")]
use hyper_rt::machine::calibration::{Calibration, Policy};
#[cfg(feature = "cli")]
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};

use super::coalesce::{Coalescer, has_non_default_startup_gucs};
use super::execute::{Committer, Database, Executor, SessionRole};
use super::scram::{self, Binding, ScramSecret};
use super::session::{Config, Next, Role, Roles, Seed, Session, direct_tls_alpn};
use super::wire::{self, PgError, SqlState};
#[cfg(feature = "cli")]
use crate::memory::StorageMemory;
use crate::memory::{Budget, Charge, Use};

const TARGET: &str = "amphora.postgres.listener";

/// PostgreSQL's `max_connections` before it is set (`src/backend/utils/misc/guc_parameters.dat:1978-1981`).
pub const MAX_CONNECTIONS_DEFAULT: usize = 100;

/// RFC 8446 §5.1 maximum TLS plaintext record payload (16 KiB) plus record overhead staging.
const TLS_READ_CHUNK: usize = 16_384;

/// PostgreSQL direct-TLS ALPN protocol token (`src/include/libpq/pqcomm.h:189`).
const PG_ALPN: &[u8] = b"postgresql";

/// Default AWS-LC crypto provider shared across PostgreSQL TLS connections.
static PG_TLS_PROVIDER: LazyLock<hyper_tls::crypto::CryptoProvider> =
    LazyLock::new(hyper_tls::crypto::aws_lc_rs::default_provider);

/// The runtime's probes' budget, the one hyper-rt's own callers give
/// (`vendor/hyper-raft/crates/hyper-rt/benches/calibration_drift.rs:7`).
#[cfg(feature = "cli")]
const PROBE_BUDGET: Duration = Duration::from_millis(40);

#[cfg(feature = "cli")]
pub const USAGE: &str = "usage: amphora postgres --listen <addr> --roles <file> --database <file> [--cert <pem> --key <pem>] [--max-connections <n>]\n";

/// Immutable snapshot of validated PostgreSQL server TLS credentials and its RFC 5929 §4.1
/// `tls-server-end-point` channel-binding digest.
pub(crate) struct PgTlsMaterial {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    binding: Binding,
}

impl PgTlsMaterial {
    fn from_pem_files(cert_path: &Path, key_path: &Path) -> anyhow::Result<Self> {
        let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
            .with_context(|| format!("reading PG TLS certificate {}", cert_path.display()))?
            .collect::<Result<Vec<_>, _>>()
            .with_context(|| format!("parsing PG TLS certificate {}", cert_path.display()))?;
        let leaf = chain.first().ok_or_else(|| {
            anyhow!(
                "PG TLS certificate {} contains no certificates",
                cert_path.display()
            )
        })?;
        let key = PrivateKeyDer::from_pem_file(key_path)
            .with_context(|| format!("reading PG TLS private key {}", key_path.display()))?;
        // RFC 5929 §4.1 `tls-server-end-point`: SHA-256 digest of the leaf certificate DER.
        let digest: [u8; 32] = Sha256::digest(leaf.as_ref()).into();
        let material = Self {
            chain,
            key,
            binding: Binding::TlsServerEndPoint(digest.to_vec()),
        };
        // Validate key/certificate compatibility eagerly at construction or reload time.
        let _ = material.server_config()?;
        Ok(material)
    }

    pub(crate) fn binding(&self) -> Binding {
        self.binding.clone()
    }

    fn server_config(&self) -> anyhow::Result<ServerConfig> {
        let mut config = ServerConfig::builder_with_provider(&PG_TLS_PROVIDER)
            .with_protocol_versions(hyper_tls::ALL_VERSIONS)
            .map_err(|e| anyhow!("PG TLS protocol versions: {e}"))?
            .with_no_client_auth()
            .with_single_cert(self.chain.clone(), self.key.clone_key())
            .map_err(|e| anyhow!("PG TLS cert/key mismatch: {e}"))?;
        config.alpn_protocols = vec![PG_ALPN.to_vec()];
        Ok(config)
    }
}

struct PgTlsInner {
    cert_path: PathBuf,
    key_path: PathBuf,
    generation: AtomicU64,
    current: RwLock<Arc<PgTlsMaterial>>,
}

/// Reloadable PostgreSQL server TLS credentials.
///
/// Active TLS sessions own their handshake's [`ServerConnection`] + [`ServerConfig`] and never
/// touch [`PgTls`] again; new handshakes check [`PgTls::generation`] with a single atomic load
/// before refreshing a shard-local cache on cert rotation.
#[derive(Clone)]
pub struct PgTls {
    inner: Arc<PgTlsInner>,
}

impl std::fmt::Debug for PgTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgTls")
            .field("cert_path", &self.inner.cert_path)
            .field("generation", &self.generation())
            .finish_non_exhaustive()
    }
}

impl PgTls {
    /// Loads and validates a PEM server certificate chain and private key for PostgreSQL wire TLS.
    pub fn from_pem_files(cert_path: &Path, key_path: &Path) -> anyhow::Result<Self> {
        let material = Arc::new(PgTlsMaterial::from_pem_files(cert_path, key_path)?);
        Ok(Self {
            inner: Arc::new(PgTlsInner {
                cert_path: cert_path.to_path_buf(),
                key_path: key_path.to_path_buf(),
                generation: AtomicU64::new(0),
                current: RwLock::new(material),
            }),
        })
    }

    /// Re-reads and validates the configured PEM files, atomically publishing the new credentials
    /// for subsequent TLS handshakes while leaving active sessions uninterrupted. Invalid files
    /// fail closed without replacing the active credentials.
    pub fn reload(&self) -> anyhow::Result<()> {
        let fresh = Arc::new(PgTlsMaterial::from_pem_files(
            &self.inner.cert_path,
            &self.inner.key_path,
        )?);
        *self
            .inner
            .current
            .write()
            .map_err(|_| anyhow!("PG TLS credentials lock poisoned"))? = fresh;
        self.inner.generation.fetch_add(1, Ordering::Release);
        Ok(())
    }

    /// Monotonic reload generation counter (starts at 0, incremented on each successful reload).
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.inner.generation.load(Ordering::Acquire)
    }

    pub(crate) fn snapshot(&self) -> anyhow::Result<(u64, Arc<PgTlsMaterial>)> {
        let generation = self.generation();
        let material = Arc::clone(
            &*self
                .inner
                .current
                .read()
                .map_err(|_| anyhow!("PG TLS credentials lock poisoned"))?,
        );
        Ok((generation, material))
    }

    /// Fast shard-local lookup: performs one lock-free atomic generation load on steady-state
    /// handshakes and only reads the `RwLock` after a rotation bumps [`Self::generation`].
    pub(crate) fn snapshot_cached(
        &self,
        cache: &RefCell<Option<(u64, Arc<PgTlsMaterial>)>>,
    ) -> anyhow::Result<Arc<PgTlsMaterial>> {
        let current_gen = self.generation();
        if let Some((cached_gen, material)) = cache.borrow().as_ref()
            && *cached_gen == current_gen
        {
            return Ok(Arc::clone(material));
        }
        let (loaded_gen, fresh) = self.snapshot()?;
        *cache.borrow_mut() = Some((loaded_gen, Arc::clone(&fresh)));
        Ok(fresh)
    }
}

/// Errors raised while upgrading or driving an asynchronous PostgreSQL TLS stream.
#[derive(Debug)]
pub(crate) enum TlsIoError {
    Socket(RtError),
    Tls(String),
    Alpn(PgError),
    PeerClosed,
}

/// Non-blocking `hyper_tls` server stream driven directly over a `hyper_rt::tcp::TcpStream`
/// without spawning threads or blocking the shard reactor.
pub(crate) struct AsyncTlsStream {
    stream: TcpStream,
    conn: ServerConnection,
    config: ServerConfig,
    write_buf: Vec<u8>,
}

impl AsyncTlsStream {
    async fn flush_tls(&mut self) -> Result<(), TlsIoError> {
        while self.conn.wants_write() {
            self.write_buf.clear();
            self.conn
                .write_tls(&mut self.write_buf)
                .map_err(|e| TlsIoError::Tls(e.to_string()))?;
            if !self.write_buf.is_empty() {
                self.stream
                    .write_all(&self.write_buf)
                    .await
                    .map_err(TlsIoError::Socket)?;
            }
        }
        Ok(())
    }

    fn feed_ciphertext(&mut self, data: &[u8]) -> Result<(), TlsIoError> {
        let mut offset = 0usize;
        while offset < data.len() {
            let slice = data.get(offset..).unwrap_or_default();
            let mut cursor = Cursor::new(slice);
            let read = self
                .conn
                .read_tls(&mut cursor)
                .map_err(|e| TlsIoError::Tls(e.to_string()))?;
            offset = offset.saturating_add(read);
            self.conn
                .process_new_packets(&mut self.config)
                .map_err(|e| TlsIoError::Tls(e.to_string()))?;
            if read == 0 {
                break;
            }
        }
        Ok(())
    }

    pub(crate) async fn accept(
        stream: TcpStream,
        material: &PgTlsMaterial,
        initial_encrypted: &[u8],
        direct: bool,
    ) -> Result<(Self, Vec<u8>), TlsIoError> {
        let config = material
            .server_config()
            .map_err(|e| TlsIoError::Tls(format!("{e:#}")))?;
        let conn = ServerConnection::new(&config).map_err(|e| TlsIoError::Tls(e.to_string()))?;
        let mut tls = Self {
            stream,
            conn,
            config,
            write_buf: Vec::new(),
        };
        if !initial_encrypted.is_empty()
            && let Err(err) = tls.feed_ciphertext(initial_encrypted)
        {
            let _ = tls.flush_tls().await;
            return Err(err);
        }
        let mut scratch = [0u8; TLS_READ_CHUNK];
        while tls.conn.is_handshaking() {
            tls.flush_tls().await?;
            if tls.conn.wants_read() {
                let n = tls
                    .stream
                    .read(&mut scratch)
                    .await
                    .map_err(TlsIoError::Socket)?;
                if n == 0 {
                    return Err(TlsIoError::PeerClosed);
                }
                if let Err(err) = tls.feed_ciphertext(scratch.get(..n).unwrap_or_default()) {
                    let _ = tls.flush_tls().await;
                    return Err(err);
                }
            }
        }
        tls.flush_tls().await?;
        if direct && let Err(pg_err) = direct_tls_alpn(tls.conn.alpn_protocol()) {
            return Err(TlsIoError::Alpn(pg_err));
        }
        // Drain any plaintext application bytes piggybacked in the final handshake record.
        let mut trailing = Vec::new();
        loop {
            match tls.conn.reader().read(&mut scratch) {
                Ok(0) => break,
                Ok(n) => trailing.extend_from_slice(scratch.get(..n).unwrap_or_default()),
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(err) => return Err(TlsIoError::Tls(err.to_string())),
            }
        }
        Ok((tls, trailing))
    }

    pub(crate) async fn write_all(&mut self, plaintext: &[u8]) -> Result<(), TlsIoError> {
        if plaintext.is_empty() {
            return Ok(());
        }
        self.conn
            .writer()
            .write_all(plaintext)
            .map_err(|e| TlsIoError::Tls(e.to_string()))?;
        self.flush_tls().await
    }

    /// Sends an RFC 8446 §6.1 TLS `close_notify` alert and flushes the encrypted record so peer
    /// TLS clients observe a clean shutdown instead of `UnexpectedEof`, then takes what the client
    /// sent unread ([`take_unread`]) and shuts the write side, as a plain socket's close does.
    pub(crate) async fn shutdown(&mut self, unread: usize) -> Result<(), TlsIoError> {
        self.conn.send_close_notify();
        self.flush_tls().await?;
        take_unread(&self.stream, unread).map_err(TlsIoError::Socket)?;
        let _ = self.stream.shutdown(hyper_rt::tcp::Shutdown::Write);
        Ok(())
    }

    pub(crate) async fn read(&mut self, dst: &mut [u8]) -> Result<usize, TlsIoError> {
        let mut scratch = [0u8; TLS_READ_CHUNK];
        loop {
            match self.conn.reader().read(dst) {
                Ok(n) => return Ok(n),
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    self.flush_tls().await?;
                    let n = self
                        .stream
                        .read(&mut scratch)
                        .await
                        .map_err(TlsIoError::Socket)?;
                    if n == 0 {
                        return Ok(0);
                    }
                    if let Err(err) = self.feed_ciphertext(scratch.get(..n).unwrap_or_default()) {
                        let _ = self.flush_tls().await;
                        return Err(err);
                    }
                    self.flush_tls().await?;
                }
                Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(0),
                Err(err) => return Err(TlsIoError::Tls(err.to_string())),
            }
        }
    }
}

/// Active transport under one PostgreSQL wire session: plaintext TCP before upgrade or TLS after.
pub(crate) enum PgTransport {
    Plain(TcpStream),
    Tls(Box<AsyncTlsStream>),
}

impl PgTransport {
    pub(crate) async fn flush(&mut self, out: &mut Vec<u8>) -> Result<(), TlsIoError> {
        if out.is_empty() {
            return Ok(());
        }
        self.write(out).await?;
        out.clear();
        Ok(())
    }

    async fn write(&mut self, bytes: &[u8]) -> Result<(), TlsIoError> {
        match self {
            Self::Plain(stream) => stream.write_all(bytes).await.map_err(TlsIoError::Socket),
            Self::Tls(tls) => tls.write_all(bytes).await,
        }
    }

    /// Ends the session's side: TLS's close_notify first on a TLS socket, then up to `unread` bytes
    /// the client sent that were never read taken ([`take_unread`]) and the write side shut, so
    /// what was answered last is not lost to a reset.
    pub(crate) async fn shutdown(&mut self, unread: usize) -> Result<(), TlsIoError> {
        match self {
            Self::Plain(stream) => {
                take_unread(stream, unread).map_err(TlsIoError::Socket)?;
                let _ = stream.shutdown(hyper_rt::tcp::Shutdown::Write);
                Ok(())
            }
            Self::Tls(tls) => tls.shutdown(unread).await,
        }
    }

    /// Reads until `input` holds `total` bytes, each read taking whatever the socket has until
    /// `input` holds `window` bytes (at least `total`), so frames a client sent together arrive in
    /// one read: `false` when the peer closed first.
    pub(crate) async fn fill(
        &mut self,
        input: &mut Vec<u8>,
        total: usize,
        window: usize,
    ) -> Result<bool, TlsIoError> {
        let window = window.max(total);
        while input.len() < total {
            let filled = input.len();
            input.reserve_exact(window.saturating_sub(filled));
            input.resize(window, 0);
            let slice = input.get_mut(filled..).unwrap_or_default();
            let read = match self {
                Self::Plain(stream) => stream.read(slice).await.map_err(TlsIoError::Socket),
                Self::Tls(tls) => tls.read(slice).await,
            };
            let n = match read {
                Ok(n) => n,
                Err(error) => {
                    input.truncate(filled);
                    return Err(error);
                }
            };
            input.truncate(filled.saturating_add(n));
            if n == 0 {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// The roles that may log in, given when the listener starts until the catalog keeps them: one a
/// line, its name, its verifier in PostgreSQL's stored form (`pg_authid.rolpassword`,
/// `SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>`), and `superuser` for one that is.
#[derive(Debug, Default, Clone)]
pub struct StoredRoles(BTreeMap<String, Role>);

impl StoredRoles {
    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let mut roles = BTreeMap::new();
        for (at, line) in text.lines().enumerate() {
            let line_no = at.saturating_add(1);
            let mut fields = line.split_whitespace();
            let Some(name) = fields.next() else {
                continue;
            };
            let secret = fields
                .next()
                .and_then(ScramSecret::parse)
                .ok_or_else(|| {
                    anyhow!("line {line_no}: {name}'s verifier is not PostgreSQL's SCRAM-SHA-256 stored form")
                })?;
            let superuser = match fields.next() {
                None => false,
                Some("superuser") => true,
                Some(other) => return Err(anyhow!("line {line_no}: unknown attribute {other}")),
            };
            if let Some(extra) = fields.next() {
                return Err(anyhow!("line {line_no}: unexpected {extra}"));
            }
            roles.insert(name.to_owned(), Role { secret, superuser });
        }
        Ok(Self(roles))
    }

    /// Constructs a single-role table deriving a fresh SCRAM-SHA-256 verifier from `password`.
    pub fn single_user(name: &str, password: &str, superuser: bool) -> anyhow::Result<Self> {
        ensure!(!name.is_empty(), "PostgreSQL role name must not be empty");
        let mut salt = [0u8; 16];
        getrandom::fill(&mut salt).map_err(|e| anyhow!("no randomness for SCRAM salt: {e}"))?;
        let secret = ScramSecret::derive(password.as_bytes(), &salt, scram::DEFAULT_ITERATIONS)?;
        let mut roles = BTreeMap::new();
        roles.insert(name.to_owned(), Role { secret, superuser });
        Ok(Self(roles))
    }
}

impl Roles for StoredRoles {
    fn role(&self, user: &str) -> Option<Role> {
        self.0.get(user).cloned()
    }
}

/// What the listener's sessions share: their configuration, the roles, the database, the budget
/// they're charged to, and how many of them may live at once.
pub struct Listener {
    config: Config,
    roles: Rc<StoredRoles>,
    database: Rc<Database>,
    budget: Arc<Budget>,
    commits: Committer,
    coalescer: Coalescer,
    max_connections: usize,
    live: Cell<usize>,
    tls: Option<PgTls>,
    tls_cache: RefCell<Option<(u64, Arc<PgTlsMaterial>)>>,
}

/// Why a session ended, for its log line.
pub(crate) enum Ended {
    Closed,
    PeerClosed { partial: bool },
    Logged(PgError),
    Refused(amphora_api::Refusal),
    Cancel { process_id: i32 },
    Tls(String),
    AuthTimeout,
    Unwritable(PgError),
    Socket(RtError),
    NoRandomness(getrandom::Error),
}

/// Per-session transport and authentication policy enforced by [`drive_pg_session`].
pub(crate) struct PgSessionPolicy {
    pub(crate) charge_frames: bool,
    pub(crate) require_tls: bool,
    pub(crate) auth_deadline: Option<Duration>,
    pub(crate) auth_done: Option<Rc<Cell<bool>>>,
}

/// Shared backend resources used to open a PostgreSQL 19 [`Executor`] for an authenticated session.
pub(crate) struct PgExecutorContext<'a> {
    pub(crate) database: &'a Database,
    pub(crate) roles: &'a StoredRoles,
    pub(crate) time_zone: &'a str,
    pub(crate) budget: Arc<Budget>,
    pub(crate) commits: Committer,
    pub(crate) coalescer: Coalescer,
}

/// Single shared constructor wiring a PostgreSQL 19 [`Executor`] onto [`Database`], [`Committer`],
/// and [`Coalescer`] (shared by both `amphora postgres` and `amphora start`).
pub(crate) fn open_pg_executor(
    ctx: PgExecutorContext<'_>,
    startup: &super::session::Startup,
    process_id: i32,
) -> Result<Executor, PgError> {
    let role = SessionRole {
        name: &startup.user,
        superuser: ctx
            .roles
            .role(&startup.user)
            .is_some_and(|role| role.superuser),
    };
    let mut executor = ctx
        .database
        .session(role, ctx.time_zone, process_id)?
        .charged_to(ctx.budget)
        .with_committer(ctx.commits)
        .with_coalescer(ctx.coalescer);
    if has_non_default_startup_gucs(startup.client_encoding, &startup.options) {
        executor = executor.with_non_default_gucs();
    }
    Ok(executor)
}

/// A live session's place among `max_connections`, given back when the session ends.
struct Live<'a>(&'a Cell<usize>);

impl Drop for Live<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get().saturating_sub(1));
    }
}

impl Listener {
    /// A listener for `roles` on `database`, its sessions charged to `budget`, at most
    /// `max_connections` of them live. Call [`Self::with_tls`] to enable PostgreSQL TLS.
    pub fn new(
        roles: StoredRoles,
        database: Database,
        budget: Arc<Budget>,
        max_connections: usize,
    ) -> Result<Self, getrandom::Error> {
        let mut mock_nonce = [0; 32];
        getrandom::fill(&mut mock_nonce)?;
        let commits = Committer::new(max_connections);
        let coalescer = Coalescer::new(
            &database,
            commits.clone(),
            Arc::clone(&budget),
            max_connections,
        );
        Ok(Self {
            config: Config {
                tls: None,
                time_zone: std::env::var("TZ").unwrap_or_else(|_| "UTC".to_owned()),
                mock_nonce,
            },
            roles: Rc::new(roles),
            database: Rc::new(database),
            budget,
            commits,
            coalescer,
            max_connections,
            live: Cell::new(0),
            tls: None,
            tls_cache: RefCell::new(None),
        })
    }

    /// Enables PostgreSQL wire TLS (`SSLRequest` + direct TLS with ALPN `postgresql`) backed by
    /// reloadable credentials [`PgTls`].
    #[must_use]
    pub fn with_tls(mut self, tls: PgTls) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Returns the reloadable TLS handle if TLS is enabled on this listener.
    #[must_use]
    pub fn tls(&self) -> Option<&PgTls> {
        self.tls.as_ref()
    }

    /// Replaces the commit pool used to execute blocking commits off the event loop and rebinds
    /// the shared autocommit `INSERT` coalescer onto it.
    #[must_use]
    pub fn with_committer(mut self, commits: Committer) -> Self {
        self.coalescer = Coalescer::new(
            &self.database,
            commits.clone(),
            Arc::clone(&self.budget),
            self.max_connections,
        );
        self.commits = commits;
        self
    }

    /// Returns the shared event-driven autocommit `INSERT` coalescer for diagnostics and tests.
    #[must_use]
    pub fn coalescer(&self) -> &Coalescer {
        &self.coalescer
    }

    /// Accepts connections until accepting fails, each session a task of its own.
    pub async fn serve(self: Rc<Self>, tcp: TcpListener) -> Result<(), RtError> {
        loop {
            let stream = tcp.accept().await?;
            let listener = Rc::clone(&self);
            if let Err(error) = hyper_rt::futures::spawn_detached(listener.run(stream)) {
                tracing::warn!(target: TARGET, event = "unaccepted", %error, "a connection past the runtime's task room closed unanswered");
            }
        }
    }

    async fn run(self: Rc<Self>, stream: TcpStream) {
        let peer = stream.peer_addr().ok();
        log_ended(peer, self.session(stream).await);
    }

    async fn session(&self, stream: TcpStream) -> Ended {
        let seed = match pg_seed() {
            Ok(seed) => seed,
            Err(error) => return Ended::NoRandomness(error),
        };
        let tls_material = match &self.tls {
            Some(tls) => match tls.snapshot_cached(&self.tls_cache) {
                Ok(material) => Some(material),
                Err(error) => return Ended::Tls(format!("{error:#}")),
            },
            None => None,
        };
        let mut config = self.config.clone();
        config.tls = tls_material.as_ref().map(|m| m.binding());

        let (database, time_zone) = (Rc::clone(&self.database), config.time_zone.clone());
        let process_id = seed.process_id;
        let superusers = Rc::clone(&self.roles);
        let budget = Arc::clone(&self.budget);
        let commits = self.commits.clone();
        let coalescer = self.coalescer.clone();
        let mut session = Session::new(config, seed).with_database(Box::new(move |startup| {
            let executor = open_pg_executor(
                PgExecutorContext {
                    database: &database,
                    roles: &superusers,
                    time_zone: &time_zone,
                    budget,
                    commits,
                    coalescer,
                },
                startup,
                process_id,
            )?;
            Ok(Box::new(executor))
        }));
        let live = self.live.get();
        let admitted = if live < self.max_connections {
            self.budget.take(Use::Sessions, session_bytes()).ok()
        } else {
            None
        };
        let _live = admitted.as_ref().map(|_| {
            self.live.set(live.saturating_add(1));
            Live(&self.live)
        });
        if admitted.is_none() {
            // Until it is answered, a refused session holds only its startup packet, which the
            // core bounds at `MAX_STARTUP_PACKET_LENGTH` before asking for it.
            session.refuse(PgError::fatal(
                SqlState::TOO_MANY_CONNECTIONS,
                "sorry, too many clients already",
            ));
        }
        let require_tls = tls_material.is_some();
        drive_pg_session(
            stream,
            session,
            &*self.roles,
            &self.budget,
            PgSessionPolicy {
                charge_frames: admitted.is_some(),
                require_tls,
                auth_deadline: None,
                auth_done: None,
            },
            tls_material,
        )
        .await
    }
}

pub(crate) fn log_ended(peer: Option<std::net::SocketAddr>, ended: Ended) {
    match ended {
        Ended::Closed | Ended::PeerClosed { partial: false } => {}
        Ended::PeerClosed { partial: true } => {
            tracing::info!(target: TARGET, event = "incomplete", ?peer, "the client closed mid-message");
        }
        Ended::Logged(error) => {
            tracing::info!(target: TARGET, event = "violation", ?peer, code = error.code.code(), message = %error.message);
        }
        Ended::Refused(refusal) => {
            tracing::warn!(target: TARGET, event = "out_of_memory", ?peer, %refusal);
        }
        Ended::Cancel { process_id } => {
            tracing::info!(target: TARGET, event = "cancel_unserved", ?peer, process_id, "CancelRequest is a later unit");
        }
        Ended::Tls(reason) => {
            tracing::warn!(target: TARGET, event = "tls_error", ?peer, %reason);
        }
        Ended::AuthTimeout => {
            tracing::info!(target: TARGET, event = "auth_timeout", ?peer, "pre-authentication deadline exceeded");
        }
        Ended::Unwritable(error) => {
            tracing::warn!(target: TARGET, event = "unwritable", ?peer, message = %error.message);
        }
        Ended::Socket(error) => {
            tracing::info!(target: TARGET, event = "socket", ?peer, %error);
        }
        Ended::NoRandomness(error) => {
            tracing::warn!(target: TARGET, event = "no_randomness", ?peer, %error);
        }
    }
}

fn map_tls_err(err: TlsIoError) -> Ended {
    match err {
        TlsIoError::Socket(socket) => Ended::Socket(socket),
        TlsIoError::Tls(reason) => Ended::Tls(reason),
        TlsIoError::Alpn(pg) => Ended::Logged(pg),
        TlsIoError::PeerClosed => Ended::PeerClosed { partial: true },
    }
}

async fn race_auth_deadline<F, T>(
    fut: F,
    timer: &mut Option<std::pin::Pin<Box<hyper_rt::futures::Sleep>>>,
) -> Option<T>
where
    F: Future<Output = T>,
{
    let Some(auth_timer) = timer.as_mut() else {
        return Some(fut.await);
    };
    let mut fut = std::pin::pin!(fut);
    std::future::poll_fn(|cx| {
        if let Poll::Ready(value) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(value));
        }
        if auth_timer.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

/// Shared PostgreSQL 19 event-loop session driver supporting plaintext TCP, `SSLRequest` TLS
/// upgrade, and direct TLS with ALPN `postgresql`.
pub(crate) async fn drive_pg_session<R: Roles>(
    stream: TcpStream,
    mut session: Session,
    roles: &R,
    budget: &Arc<Budget>,
    policy: PgSessionPolicy,
    tls_material: Option<Arc<PgTlsMaterial>>,
) -> Ended {
    let mut transport = Some(PgTransport::Plain(stream));
    let mut input = Vec::new();
    // Where the frames not yet stepped start in `input`: the frames read ahead are stepped in
    // place and the rest moved to the front once, before the next read.
    let mut start = 0usize;
    let mut out = Vec::new();
    let mut fences = Fences::default();
    let mut held: Option<Charge> = None;
    let mut room = Room::Startup;
    let mut drive = Drive::Step;
    let mut auth_timer = policy.auth_deadline.map(|d| Box::pin(sleep(nanos(d))));
    loop {
        let (at, mark) = (out.len(), session.mark());
        let step = match drive {
            Drive::Step => session.step(input.get(start..).unwrap_or_default(), roles, &mut out),
            Drive::ResumeWait => session.resume(&mut out),
            Drive::FinishCommit => session.finish_commit(&mut out),
        };
        drive = Drive::Step;
        let step = match step {
            Ok(step) => step,
            Err(error) => return Ended::Unwritable(error),
        };
        if let Some(ts) = session.fence(mark) {
            fences.wait(at, ts);
        }
        fences.answered(&out, at);
        start = start.saturating_add(step.consumed).min(input.len());
        if policy.auth_done.as_ref().is_some_and(|done| done.get()) {
            auth_timer = None;
        }
        if policy.require_tls
            && matches!(transport, Some(PgTransport::Plain(_)))
            && session.startup().is_some()
        {
            out.clear();
            let err = PgError::fatal(
                SqlState::INVALID_AUTHORIZATION_SPECIFICATION,
                "TLS is required for PostgreSQL connections",
            );
            if let Err(unwritable) = wire::error_response(&mut out, &err) {
                return Ended::Unwritable(unwritable);
            }
            if let Some(conn) = transport.as_mut() {
                let _ = conn.flush(&mut out).await;
            }
            return Ended::Logged(err);
        }
        match step.next {
            Next::Continue => {}
            Next::Flush => {
                if let Some(conn) = transport.as_mut()
                    && let Err(ended) = send(conn, &mut out, &mut fences, &mut session).await
                {
                    return ended;
                }
            }
            // The end of the transaction it waits for wakes this task (docs/design/postgres.md
            // section 8); nothing it held is another's, so its other sessions go on meanwhile.
            Next::Wait => {
                if let Err(error) = waited_out(&mut session).await {
                    return Ended::Socket(error);
                }
                drive = Drive::ResumeWait;
            }
            // An in-flight durable commit runs off `LocalRuntime` and wakes this task via its
            // `Waker`; `lock_timeout` and `deadlock_timeout` never apply here.
            Next::WaitCommit => {
                commit_done(&mut session).await;
                drive = Drive::FinishCommit;
            }
            Next::Need(total) => {
                let Some(conn) = transport.as_mut() else {
                    return Ended::Tls("missing transport".to_owned());
                };
                if let Err(ended) = send(conn, &mut out, &mut fences, &mut session).await {
                    return ended;
                }
                input.drain(..start.min(input.len()));
                start = 0;
                // While the connection opens, a read takes what PostgreSQL's one read of a startup
                // packet takes (`PQ_RECV_BUFFER_SIZE`), so bytes a client sent together with an
                // encryption request are read with it and refused FATAL 08P01 whatever the answer
                // (`ProcessStartupPacket`, src/backend/tcop/backend_startup.c).
                let wanted = match room {
                    Room::Startup if session.startup().is_none() => total.max(PQ_RECV_BUFFER_SIZE),
                    Room::Startup => {
                        room = Room::Frames(total);
                        total
                    }
                    Room::Frames(_) => total,
                };
                if let Room::Frames(kept) = room {
                    // A room grown past the kept one for a frame now read and stepped is given back,
                    // so a session waiting for its next frame holds only the room it keeps.
                    input.shrink_to(kept.max(input.len()));
                    if wanted > kept {
                        room = Room::Frames(kept.saturating_mul(2));
                    }
                }
                // What the input holds while it reads toward the frame (`read_window`, never less
                // than its room) is charged before it is held; a charge already that size (the
                // room, query after query) is kept rather than taken again.
                let window = read_window(wanted, input.capacity());
                let charge = u64::try_from(window).unwrap_or(u64::MAX);
                if policy.charge_frames && held.as_ref().is_none_or(|c| c.bytes() != charge) {
                    drop(held.take());
                    match budget.take(Use::Sessions, charge) {
                        Ok(charge) => held = Some(charge),
                        Err(refusal) => {
                            // What the client sent of the refused frame is taken before the
                            // close ([`take_unread`], bounded there), so the refusal is read
                            // rather than lost to a reset; the input it was read into is given
                            // back before the session waits on its socket.
                            let unread = total.saturating_sub(input.len());
                            drop(std::mem::take(&mut input));
                            let error = PgError::fatal(SqlState::OUT_OF_MEMORY, "out of memory")
                                .with_detail(format!("Failed on request of size {charge}."));
                            if let Err(error) = wire::error_response(&mut out, &error) {
                                return Ended::Unwritable(error);
                            }
                            if let Err(error) = conn.flush(&mut out).await {
                                return map_tls_err(error);
                            }
                            let _ = conn.shutdown(unread.max(PQ_RECV_BUFFER_SIZE)).await;
                            return Ended::Refused(refusal);
                        }
                    }
                }
                match race_auth_deadline(conn.fill(&mut input, total, window), &mut auth_timer)
                    .await
                {
                    Some(Ok(true)) => {}
                    Some(Ok(false)) => {
                        return Ended::PeerClosed {
                            partial: !input.is_empty(),
                        };
                    }
                    Some(Err(error)) => return map_tls_err(error),
                    None => return Ended::AuthTimeout,
                }
            }
            Next::StartTls | Next::StartDirectTls => {
                let direct = matches!(step.next, Next::StartDirectTls);
                let Some(material) = tls_material.as_ref() else {
                    return Ended::Tls("TLS requested without server credentials".to_owned());
                };
                let Some(PgTransport::Plain(plain)) = transport.take() else {
                    return Ended::Tls(
                        "TLS upgrade requested on an already-encrypted stream".to_owned(),
                    );
                };
                input.drain(..start.min(input.len()));
                start = 0;
                if !direct {
                    // Bytes sent with an `SSLRequest` came before the handshake, unencrypted, and
                    // may be a man-in-the-middle's: PostgreSQL ends the connection FATAL 08P01
                    // (`src/backend/tcop/backend_startup.c`, `ProcessStartupPacket`). They are
                    // refused before the answer, so nothing is ever handshaken over them.
                    match sent_with_ssl_request(&plain, &input) {
                        Ok(false) => {}
                        Ok(true) => {
                            out.clear();
                            let error = PgError::fatal(
                                SqlState::PROTOCOL_VIOLATION,
                                "received unencrypted data after SSL request",
                            )
                            .with_detail(
                                "This could be either a client-software bug or evidence of an \
                                 attempted man-in-the-middle attack.",
                            );
                            if let Err(unwritable) = wire::error_response(&mut out, &error) {
                                return Ended::Unwritable(unwritable);
                            }
                            let _ = plain.write_all(&out).await;
                            let _ = plain.shutdown(hyper_rt::tcp::Shutdown::Write);
                            return Ended::Logged(error);
                        }
                        Err(error) => return Ended::Socket(error),
                    }
                    if !out.is_empty() {
                        if let Err(error) = plain.write_all(&out).await {
                            return Ended::Socket(error);
                        }
                        out.clear();
                    }
                }
                let initial = if direct {
                    std::mem::take(&mut input)
                } else {
                    Vec::new()
                };
                match race_auth_deadline(
                    AsyncTlsStream::accept(plain, material, &initial, direct),
                    &mut auth_timer,
                )
                .await
                {
                    Some(Ok((tls_stream, trailing))) => {
                        input.extend_from_slice(&trailing);
                        transport = Some(PgTransport::Tls(Box::new(tls_stream)));
                    }
                    Some(Err(error)) => return map_tls_err(error),
                    None => return Ended::AuthTimeout,
                }
            }
            Next::Cancel { process_id, .. } => return Ended::Cancel { process_id },
            Next::Close => {
                return match transport.as_mut() {
                    Some(conn) => match send(conn, &mut out, &mut fences, &mut session).await {
                        Ok(()) => {
                            let _ = conn.shutdown(PQ_RECV_BUFFER_SIZE).await;
                            Ended::Closed
                        }
                        Err(ended) => ended,
                    },
                    None => Ended::Closed,
                };
            }
            Next::CloseLogged(error) => {
                if let Some(conn) = transport.as_mut() {
                    let _ = send(conn, &mut out, &mut fences, &mut session).await;
                    let _ = conn.shutdown(PQ_RECV_BUFFER_SIZE).await;
                }
                return Ended::Logged(error);
            }
        }
    }
}

/// Which entry point drives the session on the next iteration of its event loop.
enum Drive {
    Step,
    ResumeWait,
    FinishCommit,
}

/// What sizes a session's input room (REV-PG-W1B-R2 #6); whatever it holds is charged.
#[derive(Clone, Copy)]
enum Room {
    /// PostgreSQL's one read of a startup packet (`PQ_RECV_BUFFER_SIZE`), until the startup packet
    /// is in; the first read after it gives that room back.
    Startup,
    /// The room kept between frames: doubled each time a frame outgrows it (CLRS §17.4, so a
    /// steady session reallocates O(log) times), and given back to when a frame's larger room
    /// ([`read_window`]) has been read and stepped.
    Frames(usize),
}

/// The bytes a PostgreSQL backend takes from its socket in one read (`PQ_RECV_BUFFER_SIZE`,
/// REL_19_0 src/backend/libpq/pqcomm.c): all it holds of what came with an `SSLRequest`.
const PQ_RECV_BUFFER_SIZE: usize = 8192;

/// Whether the client sent bytes along with its `SSLRequest`: read ahead into `input`, or already
/// waiting in the socket. A client sends nothing more until it reads the request's answer, so a
/// byte there now came with the request; those waiting are taken ([`take_unread`]) up to what
/// PostgreSQL's one read takes (`PQ_RECV_BUFFER_SIZE`).
fn sent_with_ssl_request(plain: &TcpStream, input: &[u8]) -> Result<bool, hyper_rt::RtError> {
    let taken = take_unread(plain, PQ_RECV_BUFFER_SIZE)?;
    Ok(!input.is_empty() || taken > 0)
}

/// The most a session takes of what a client sent unread before it closes: the largest window a
/// TCP peer may have in flight without window scaling (RFC 9293 §3.1, the 16-bit Window field).
/// Taken on the shard's reactor without yielding, so a length the client declared (up to a frame's
/// 1 GiB) never sets it (REV-PG-W1B-R3 P2).
const UNREAD_TAKEN_AT_CLOSE: usize = 65_535;

/// Takes up to `limit` bytes (never past [`UNREAD_TAKEN_AT_CLOSE`]) waiting in `plain`'s socket
/// without waiting for more: a socket closed with bytes unread sends a reset, not a close (RFC 1122
/// 4.2.2.13), and a client may drop the answer before it reads it. How many it took.
fn take_unread(plain: &TcpStream, limit: usize) -> Result<usize, hyper_rt::RtError> {
    let limit = limit.min(UNREAD_TAKEN_AT_CLOSE);
    let mut sent = [0u8; PQ_RECV_BUFFER_SIZE];
    let mut taken = 0usize;
    while taken < limit {
        let room = sent
            .get_mut(..limit.saturating_sub(taken).min(PQ_RECV_BUFFER_SIZE))
            .unwrap_or_default();
        match plain.try_read(room)? {
            Some(read) if read > 0 => taken = taken.saturating_add(read),
            _ => break,
        }
    }
    Ok(taken)
}

/// Waits until the off-thread commit that returned [`Next::WaitCommit`] finishes. Never arms
/// `lock_timeout` or `deadlock_timeout`.
async fn commit_done(session: &mut Session) {
    std::future::poll_fn(|cx| session.poll_commit(cx)).await;
}

/// The answers in a session's output that wait on a commit's durability, in wire order
/// (docs/design/postgres.md section 12): a fence holds back the bytes from `at` on, its answer and
/// every answer after it, so none leaves before one asked earlier, until commit `ts` is durable.
/// A fence starts where the answers of its cycle start (`cycle`: past the last ReadyForQuery), so
/// the BindComplete, rows and CommandComplete an Execute wrote before the Sync that commits them
/// wait with that Sync's ReadyForQuery. `at` and `ts` both rise strictly from fence to fence, so
/// there is at most one fence more than the bytes held back.
#[derive(Default)]
struct Fences {
    waits: VecDeque<Fence>,
    cycle: usize,
}

struct Fence {
    at: usize,
    ts: u64,
}

impl Fences {
    /// The answers of the cycle written up to byte `at` wait on commit `ts`; any fence from the
    /// cycle's start on is merged into it, waiting on the later of their commits.
    fn wait(&mut self, at: usize, ts: u64) {
        let at = self.cycle.min(at);
        let mut ts = ts;
        while let Some(last) = self.waits.back().filter(|last| last.at >= at) {
            ts = ts.max(last.ts);
            let _ = self.waits.pop_back();
        }
        match self.waits.back() {
            Some(last) if last.ts >= ts => {}
            _ => self.waits.push_back(Fence { at, ts }),
        }
    }

    /// The answers from byte `from` of `out` on are written: a cycle ends with each
    /// ReadyForQuery, so the next starts past the last of them.
    fn answered(&mut self, out: &[u8], from: usize) {
        let mut at = from;
        while let Some(len) = frame_len(out, at) {
            let end = at.saturating_add(1).saturating_add(len);
            if end > out.len() {
                break;
            }
            if out.get(at) == Some(&b'Z') {
                self.cycle = end;
            }
            at = end;
        }
    }

    /// The bytes of an output `len` long that may leave before the first fence.
    fn ready(&self, len: usize) -> usize {
        self.waits.front().map_or(len, |fence| fence.at.min(len))
    }

    /// Commit `ts` is durable: the fences waiting on it or on one before it are lifted.
    fn durable(&mut self, ts: u64) {
        while self.waits.front().is_some_and(|fence| fence.ts <= ts) {
            let _ = self.waits.pop_front();
        }
    }

    /// The commit the first answer held back waits on.
    fn waiting_on(&self) -> Option<u64> {
        self.waits.front().map(|fence| fence.ts)
    }

    /// The output's first `sent` bytes have left.
    fn sent(&mut self, sent: usize) {
        for fence in &mut self.waits {
            fence.at = fence.at.saturating_sub(sent);
        }
        self.cycle = self.cycle.saturating_sub(sent);
    }
}

/// The length field of the backend message at `at` of `out` (its tag's 1 byte excluded).
fn frame_len(out: &[u8], at: usize) -> Option<usize> {
    out.get(at.saturating_add(1)..at.saturating_add(5))
        .and_then(|len| <[u8; 4]>::try_from(len).ok())
        .and_then(|len| usize::try_from(u32::from_be_bytes(len)).ok())
}

/// Writes all of `out`, each answer once the commit it waits on is durable ([`Fences`]): what
/// may leave goes at once, then the rest after the group-commit flush it waits for, which the
/// wait wakes. Durability is learned only from [`Session::poll_durable`], so whatever holds a
/// place until a commit is durable (the daemon's drain) is told at once. What waited on a flush
/// that failed is never acknowledged ([`Session::refuse_held`]).
async fn send(
    conn: &mut PgTransport,
    out: &mut Vec<u8>,
    fences: &mut Fences,
    session: &mut Session,
) -> Result<(), Ended> {
    loop {
        let ready = fences.ready(out.len());
        if ready > 0 {
            conn.write(out.get(..ready).unwrap_or_default())
                .await
                .map_err(map_tls_err)?;
            out.drain(..ready);
            fences.sent(ready);
        }
        // A fence left with nothing after it yet holds back the answers still to come.
        let Some(ts) = fences.waiting_on().filter(|_| !out.is_empty()) else {
            return Ok(());
        };
        match std::future::poll_fn(|cx| session.poll_durable(ts, cx)).await {
            Ok(()) => fences.durable(ts),
            Err(error) => {
                *fences = Fences::default();
                session
                    .refuse_held(out, &error)
                    .map_err(Ended::Unwritable)?;
            }
        }
    }
}

/// Waits until the statement `session` stopped at can go on: its holder's end, or the first of 19's two
/// deadlines that refuses it. The deadlock check comes before the lock timeout, as in `ProcSleep`.
async fn waited_out(session: &mut Session) -> Result<(), RtError> {
    let Some(limits) = session.wait_limits() else {
        return Ok(());
    };
    let mut deadlock = std::pin::pin!(sleep(nanos(limits.deadlock)));
    let mut checked = false;
    let mut lock = std::pin::pin!(sleep(limits.lock.map_or(u64::MAX, nanos)));
    std::future::poll_fn(|cx| {
        if session.poll_wait(cx).is_ready() {
            return Poll::Ready(Ok(()));
        }
        if !checked && let Poll::Ready(woken) = deadlock.as_mut().poll(cx) {
            woken?;
            checked = true;
            if session.check_deadlock() {
                return Poll::Ready(Ok(()));
            }
        }
        if limits.lock.is_some()
            && let Poll::Ready(woken) = lock.as_mut().poll(cx)
        {
            woken?;
            session.lock_timed_out();
            return Poll::Ready(Ok(()));
        }
        Poll::Pending
    })
    .await
}

fn nanos(span: Duration) -> u64 {
    u64::try_from(span.as_nanos()).unwrap_or(u64::MAX)
}

/// The room a session's input holds while it reads toward a frame `total` bytes long: the room it
/// holds already, doubled when the frame needs more (CLRS §17.4, the growth a `Vec` makes), so a
/// session keeps about twice its largest frame and each read takes whatever of the frames a client
/// sent together fits that room.
fn read_window(total: usize, room: usize) -> usize {
    if total <= room {
        room
    } else {
        total.max(room.saturating_mul(2))
    }
}

/// What a session holds before it reads: its state machine, its executor and its socket.
pub(crate) fn session_bytes() -> u64 {
    let bytes = std::mem::size_of::<Session>()
        .saturating_add(std::mem::size_of::<Executor>())
        .saturating_add(std::mem::size_of::<TcpStream>());
    u64::try_from(bytes).unwrap_or(u64::MAX)
}

pub(crate) fn pg_seed() -> Result<Seed, getrandom::Error> {
    let mut process_id = [0; 4];
    let mut seed = Seed {
        process_id: 0,
        cancel_key: [0; 32],
        scram_nonce: [0; scram::RAW_NONCE_LEN],
    };
    getrandom::fill(&mut process_id)?;
    getrandom::fill(&mut seed.cancel_key)?;
    getrandom::fill(&mut seed.scram_nonce)?;
    // A process id is positive, as a PostgreSQL backend's pid is.
    seed.process_id = i32::from_be_bytes(process_id) & i32::MAX;
    Ok(seed)
}

/// `amphora postgres`: the listener on one shard until it fails. `None` for any other command.
#[cfg(feature = "cli")]
pub fn command(args: &[String], ready: impl FnOnce(SocketAddr) + 'static) -> Option<crate::Reply> {
    let (first, rest) = args.split_first()?;
    if first != "postgres" {
        return None;
    }
    Some(match listen(rest, ready) {
        Ok(()) => crate::Reply {
            text: String::new(),
            to_stderr: false,
            status: 0,
        },
        Err(error) => crate::Reply {
            text: format!("amphora: {error:#}\n"),
            to_stderr: true,
            status: 2,
        },
    })
}

#[cfg(feature = "cli")]
fn listen(rest: &[String], ready: impl FnOnce(SocketAddr) + 'static) -> anyhow::Result<()> {
    let flag = |name: &str| {
        rest.iter()
            .position(|a| a == name)
            .and_then(|at| rest.get(at.saturating_add(1)))
    };
    let addr: SocketAddr = flag("--listen")
        .ok_or_else(|| anyhow!("--listen is required\n{USAGE}"))?
        .parse()?;
    let roles_file = flag("--roles").ok_or_else(|| anyhow!("--roles is required\n{USAGE}"))?;
    let path = flag("--database").ok_or_else(|| anyhow!("--database is required\n{USAGE}"))?;
    let roles = StoredRoles::parse(
        &std::fs::read_to_string(roles_file).with_context(|| format!("reading {roles_file}"))?,
    )?;
    let max_connections = match flag("--max-connections") {
        Some(value) => value.parse()?,
        None => MAX_CONNECTIONS_DEFAULT,
    };
    let tls = match (flag("--cert"), flag("--key")) {
        (Some(cert), Some(key)) => Some(PgTls::from_pem_files(Path::new(cert), Path::new(key))?),
        (None, None) => None,
        _ => {
            return Err(anyhow!(
                "--cert and --key must be provided together\n{USAGE}"
            ));
        }
    };
    // PostgreSQL's backlog is twice its connections (`src/backend/libpq/pqcomm.c:644`). The task
    // room is the live sessions, as many refused ones answering 53300 as they finish, and the
    // accept loop.
    let backlog = u32::try_from(max_connections.saturating_mul(2)).unwrap_or(u32::MAX);
    let tasks = max_connections.saturating_mul(2).saturating_add(1);
    let budget = crate::memory::process();
    let database = Database::open(path, Arc::new(StorageMemory(Arc::clone(&budget))))
        .with_context(|| format!("opening {path}"))?;
    let mut listener = Listener::new(roles, database, budget, max_connections)?;
    if let Some(pg_tls) = tls {
        listener = listener.with_tls(pg_tls);
    }
    let listener = Rc::new(listener);
    let calibration = Calibration::measure(PROBE_BUDGET, 0)?;
    let constants = calibration
        .constants(&Policy {
            reserved_cores: 0,
            lateness_tolerance_ns: None,
            latency_objective_ns: None,
        })
        .map_err(|unmet| anyhow!("the machine can't keep the runtime's timers: {unmet:?}"))?;
    let mut config = RuntimeConfig::from_calibration(&calibration, &constants, tasks, tasks);
    config.shards = 1;
    config.pin = false;
    config.cores.clear();
    let mut runtime = LocalRuntime::new(&config)?;
    runtime.block_on(async move {
        let tcp = TcpListener::bind(addr, backlog)?;
        ready(tcp.local_addr()?);
        listener.serve(tcp).await
    })??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Backend message `tag` with `body` (protocol-message-formats.html).
    fn message(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut m = vec![tag];
        m.extend_from_slice(&u32::try_from(body.len() + 4).unwrap().to_be_bytes());
        m.extend_from_slice(body);
        m
    }

    /// AC-T1.1.1 (nothing acknowledged before its commit is durable; docs/design/postgres.md
    /// section 12). Do: three cycles, each a ReadyForQuery, the second fenced on commit 7, the
    /// third on 9, then a read of commit 8. Expect: only the first may leave below 7, the first two
    /// at 7, all at 9; once the first has left, the fences move with the bytes; a fence a message
    /// wrote nothing after still holds back what comes next.
    #[test]
    fn a_fenced_answer_holds_back_every_answer_after_it() {
        let ready = message(b'Z', b"I");
        let mut fences = Fences::default();
        let mut out = ready.clone();
        fences.answered(&out, 0);
        for ts in [7, 9] {
            let at = out.len();
            out.extend(ready.iter().copied());
            fences.wait(at, ts);
            fences.answered(&out, at);
        }
        fences.wait(out.len(), 8);
        let cycle = ready.len();
        assert_eq!(fences.ready(out.len()), cycle);
        assert_eq!(fences.waiting_on(), Some(7));
        fences.durable(7);
        assert_eq!(fences.ready(out.len()), 2 * cycle);
        fences.durable(9);
        assert_eq!(fences.ready(out.len()), out.len());
        assert_eq!(fences.waiting_on(), None);

        let mut fences = Fences::default();
        fences.answered(&ready, 0);
        fences.wait(cycle, 7);
        assert_eq!(fences.ready(cycle), cycle, "nothing after the fence yet");
        fences.sent(cycle);
        assert_eq!(fences.ready(4), 0, "what came after it waits");
        fences.durable(7);
        assert_eq!(fences.ready(4), 4);
    }

    /// AC-T1.1.1 (an Execute's answers are not acknowledged before the Sync that commits them is
    /// durable; REV-W2-4C-GEMINI P0). Do: a ReadyForQuery ends one cycle, then BindComplete and
    /// CommandComplete of an Execute, then its Sync's ReadyForQuery is fenced on commit 7. Expect:
    /// only the first cycle may leave before 7; the Execute's BindComplete and CommandComplete wait
    /// with the ReadyForQuery, and the next cycle starts past it.
    #[test]
    fn a_commit_at_sync_holds_back_the_answers_of_its_whole_cycle() {
        let mut out = message(b'Z', b"I");
        let first = out.len();
        let mut fences = Fences::default();
        fences.answered(&out, 0);
        let at = out.len();
        out.extend(message(b'2', b""));
        out.extend(message(b'C', b"UPDATE 1\0"));
        fences.answered(&out, at);
        let sync = out.len();
        out.extend(message(b'Z', b"I"));
        fences.wait(sync, 7);
        fences.answered(&out, sync);
        assert_eq!(fences.ready(out.len()), first);
        fences.durable(7);
        assert_eq!(fences.ready(out.len()), out.len());
        fences.sent(out.len());
        fences.wait(0, 9);
        assert_eq!(
            fences.ready(4),
            0,
            "the next cycle starts past the last ReadyForQuery"
        );
    }
}
