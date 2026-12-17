//! The PostgreSQL listener: the shell that drives [`Session`]s over hyper-rt's sockets
//! (docs/design/postgres.md, decision 2; unit 2 of its section 11). Each connection is a task on the
//! event loop that wakes only when its socket is readable or writable. `amphora postgres` serves
//! on the shards of one runtime ([`Listener::serve_all`], docs/design/daemon.md section 1), its
//! `max_connections` counted once for the process; a session that waits for its client moves to
//! the shards that answer soonest ([`serve_pg_session`]). Each session's state and the frame it holds
//! are charged to the process's memory budget ([`Use::Sessions`]). A session the server has no
//! room for is refused `53300` after its startup packet, as PostgreSQL refuses one. A frame the
//! budget can't hold is refused `53200`. A session's statements run on a connection of its own to
//! the listener's database ([`Database`]), opened once its role is authenticated.
//!
//! Supports both `SSLRequest` TLS upgrade (`Next::StartTls` + `SCRAM-SHA-256-PLUS` channel binding)
//! and PostgreSQL 19 direct TLS (`Next::StartDirectTls` with ALPN `postgresql`), plus zero-downtime
//! live certificate reload via [`PgTls::reload`].

use amphora_engine::storage::versioned::switch::DurableFence;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io::{Cursor, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, OnceLock, RwLock, Weak};
use std::task::Poll;
use std::time::Duration;

use anyhow::{Context, anyhow, ensure};
use hyper_rt::RtError;
use hyper_rt::futures::{now_ns, sleep};
#[cfg(unix)]
use hyper_rt::local::LocalStream;
use hyper_rt::runtime::Runtime;
use hyper_rt::shard::ShardId;
use hyper_rt::shm::ShmError;
use hyper_rt::tcp::{ConnectionBudget, Serving, SocketPlacement, TcpListener, TcpStream};
use hyper_tls::pki_types::pem::PemObject;
use hyper_tls::pki_types::{CertificateDer, PrivateKeyDer};
use hyper_tls::{ServerConfig, ServerConnection};
use sha2::{Digest, Sha256};

use super::catalog::CONTROL_GROUP_ID;
use super::coalesce::{Coalescer, has_non_default_startup_gucs};
use super::databases::{EvictionFuture, PgDatabase, PgDatabases};
use super::execute::{Committer, Database, Executor, SessionRole};
use super::runtime::PgRuntime;
use super::scram::{self, Binding, ScramSecret};
use super::session::{Config, Next, Role, Roles, Seed, Session, direct_tls_alpn};
use super::shm::{PgShmServing, ShmStream, serve_pg_shm};
use super::unix::{PgUnixServing, serve_pg_unix};
use super::wire::{self, PgError, SqlState};
#[cfg(feature = "cli")]
use crate::memory::StorageMemory;
use crate::memory::{Budget, Charge, ShardCharge, Use};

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

#[cfg(feature = "cli")]
pub const USAGE: &str = "usage: amphora postgres --listen <addr> --roles <file> --database <file> [--pg-unix-dir <dir>] [--pg-shm <path>] [--cert <pem> --key <pem>] [--max-connections <n>]\n";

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
    Ring(ShmError),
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

/// An [`AsyncTlsStream`] without its socket: rustls's state, with all it has read and not yet given or written.
struct Sealed {
    conn: ServerConnection,
    config: ServerConfig,
    write_buf: Vec<u8>,
}

impl Sealed {
    fn over(self, stream: TcpStream) -> AsyncTlsStream {
        AsyncTlsStream {
            stream,
            conn: self.conn,
            config: self.config,
            write_buf: self.write_buf,
        }
    }
}

impl AsyncTlsStream {
    fn parted(self) -> (TcpStream, Sealed) {
        let sealed = Sealed {
            conn: self.conn,
            config: self.config,
            write_buf: self.write_buf,
        };
        (self.stream, sealed)
    }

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

    /// Plaintext into `dst` from what the socket holds now, without waiting: `None` when the
    /// socket would block, `Some(0)` at the peer's end. Records the read asks rustls to answer
    /// (a key update, an alert) go out with the next write or before the next wait ([`Self::readable`]).
    pub(crate) fn try_read(&mut self, dst: &mut [u8]) -> Result<Option<usize>, TlsIoError> {
        let mut scratch = [0u8; TLS_READ_CHUNK];
        loop {
            match self.conn.reader().read(dst) {
                Ok(n) => return Ok(Some(n)),
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    match self
                        .stream
                        .try_read(&mut scratch)
                        .map_err(TlsIoError::Socket)?
                    {
                        None => return Ok(None),
                        Some(0) => return Ok(Some(0)),
                        Some(n) => self.feed_ciphertext(scratch.get(..n).unwrap_or_default())?,
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(Some(0)),
                Err(err) => return Err(TlsIoError::Tls(err.to_string())),
            }
        }
    }

    /// Sends what rustls holds to send, then waits until the socket is readable.
    async fn readable(&mut self) -> Result<(), TlsIoError> {
        self.flush_tls().await?;
        self.stream.readable().await.map_err(TlsIoError::Socket)
    }
}

/// One Apple Silicon L1/L2 cache line (two 64-byte x86/ARM lines): the inline buffer a parked session's
/// next bytes are read into, so a single-query `Bind + Execute + Sync` arrives in one read and takes no
/// heap buffer and no charge for one, and an idle session holds neither (`AC-MB.1.2`).
const WAKE_PEEK_BYTES: usize = 128;

/// What a session asks of a stream socket, a TCP one and a Unix domain one alike.
trait Socket {
    /// Waits until the socket is readable, or for a spurious wake.
    async fn readable(&self) -> Result<(), RtError>;

    /// Reads into `dst` what the socket holds now: `None` when it is empty, `Some(0)` at the peer's end.
    fn try_read(&self, dst: &mut [u8]) -> Result<Option<usize>, RtError>;

    /// Looks for the client's next bytes with `take` for as long as looking pays, before the session waits:
    /// `None` where it found none.
    async fn look<T>(
        &self,
        take: impl FnMut() -> Result<Option<T>, RtError>,
    ) -> Result<Option<T>, RtError>;
}

impl Socket for TcpStream {
    async fn readable(&self) -> Result<(), RtError> {
        TcpStream::readable(self).await
    }

    fn try_read(&self, dst: &mut [u8]) -> Result<Option<usize>, RtError> {
        TcpStream::try_read(self, dst)
    }

    async fn look<T>(
        &self,
        take: impl FnMut() -> Result<Option<T>, RtError>,
    ) -> Result<Option<T>, RtError> {
        TcpStream::look(self, take).await
    }
}

#[cfg(unix)]
impl Socket for LocalStream {
    async fn readable(&self) -> Result<(), RtError> {
        LocalStream::readable(self).await
    }

    fn try_read(&self, dst: &mut [u8]) -> Result<Option<usize>, RtError> {
        LocalStream::try_read(self, dst)
    }

    async fn look<T>(
        &self,
        take: impl FnMut() -> Result<Option<T>, RtError>,
    ) -> Result<Option<T>, RtError> {
        LocalStream::look(self, take).await
    }
}

/// Takes what `socket` holds in one read of `PQ_RECV_BUFFER_SIZE` using the shard's pooled buffer
/// in place: small reads (`< WAKE_PEEK_BYTES`) copy directly into `peek` without moving the
/// pooled `Vec` out of TLS; larger bursts hand ownership of the buffer with zero extra copies.
fn take_ready(socket: &impl Socket, peek: &mut [u8]) -> Result<Option<WakeRead>, RtError> {
    SHARD_IO_BUFS.with(|slot| {
        if let Ok(mut bufs) = slot.try_borrow_mut() {
            if bufs.recv.len() != PQ_RECV_BUFFER_SIZE {
                bufs.recv.clear();
                bufs.recv.reserve_exact(PQ_RECV_BUFFER_SIZE);
                bufs.recv.resize(PQ_RECV_BUFFER_SIZE, 0);
            }
            return match socket.try_read(&mut bufs.recv) {
                Ok(Some(0)) => Ok(Some(WakeRead::Eof)),
                Ok(Some(n)) if n < peek.len() => {
                    if let (Some(dst), Some(src)) = (peek.get_mut(..n), bufs.recv.get(..n)) {
                        dst.copy_from_slice(src);
                    }
                    Ok(Some(WakeRead::Peek(n)))
                }
                Ok(Some(n)) => {
                    let buf = std::mem::take(&mut bufs.recv);
                    Ok(Some(WakeRead::Buf(buf, n)))
                }
                Ok(None) => Ok(None),
                Err(err) => Err(err),
            };
        }
        let mut buf = take_shard_recv_buf();
        let read = match socket.try_read(&mut buf) {
            Ok(Some(n)) if n > 0 => return Ok(Some(WakeRead::Buf(buf, n))),
            read => read,
        };
        return_shard_recv_buf(buf);
        Ok(read?.map(|_| WakeRead::Eof))
    })
}

/// What `socket`'s client sends next: looked for while looking pays ([`TcpStream::look`]),
/// borrowing the shard receive buffer and clock lazily only when looking actually runs, and
/// keeping parked sockets at zero heap bytes (`AC-MB.1.2`).
async fn read_when_ready(
    socket: &impl Socket,
    peek: &mut [u8],
    request: &mut Request,
) -> Result<WakeRead, TlsIoError> {
    let mut look_began: Option<u64> = None;
    let mut look_polls = 0u32;
    let looked = socket
        .look(|| {
            // Re-stamp on every poll of `look` so sibling session work between yields is never
            // charged to this turn's active CPU time.
            look_polls = look_polls.saturating_add(1);
            look_began = Some(now_ns());
            take_ready(socket, peek)
        })
        .await;
    if let Some(read) = looked.map_err(TlsIoError::Socket)? {
        if look_polls > 1 {
            request.found_after_yield(look_began.unwrap_or_else(now_ns));
        } else {
            request.found_since(look_began.unwrap_or_else(now_ns));
        }
        return Ok(read);
    }
    loop {
        socket.readable().await.map_err(TlsIoError::Socket)?;
        request.came();
        if let Some(read) = take_ready(socket, peek).map_err(TlsIoError::Socket)? {
            return Ok(read);
        }
    }
}

/// Decides turn completion once for [`Request::over`]: a turn is whole iff every received
/// frontend byte was consumed (`inbox_empty`) and at least one reply byte was buffered or flushed
/// during the turn (`out_non_empty || had_sent`).
#[inline]
const fn turn_completed(inbox_empty: bool, out_non_empty: bool, had_sent: bool) -> bool {
    inbox_empty && (out_non_empty || had_sent)
}

/// The request a session is answering, timed for what decides on which shards its listener's
/// sockets are served ([`SocketPlacement`]): accumulates exact per-poll active CPU nanoseconds
/// (pausing across every `.await` suspension so blocked writes, durability waits, lock waits, and
/// sibling session polls are excluded) alongside in-shard wake-to-first-poll queue wait.
struct Request {
    /// None where nothing moves the session: shared memory, or a socket its caller accepted.
    placement: Option<SocketPlacement>,
    /// True while a turn is open on a placed socket.
    active: bool,
    /// Start timestamp of the current synchronous non-yielding execution stretch (`None` while
    /// suspended at an `.await` or between turns).
    poll_start_ns: Option<u64>,
    /// Active CPU nanoseconds accumulated across completed polls of the current turn.
    work_ns: u64,
    /// In-shard queue wait from reactor wake readiness to the turn's first poll.
    queue_ns: u64,
    /// True once any reply bytes of this turn have already been flushed mid-pipeline (e.g. when
    /// `out` exceeded `PQ_SEND_BUFFER_SIZE`), so [`turn_completed`] still knows output was
    /// produced even if `out` was already drained before parking.
    sent: bool,
}

impl Request {
    fn new(placement: Option<SocketPlacement>) -> Self {
        Self {
            placement,
            active: false,
            poll_start_ns: None,
            work_ns: 0,
            queue_ns: 0,
            sent: false,
        }
    }

    /// The socket is ready with a request: record both the shard's wait-wake queue delay
    /// (`queue_ns`, capturing sibling queueing on this shard) and start the first active CPU
    /// stretch in one clock read.
    fn came(&mut self) {
        self.sent = false;
        self.work_ns = 0;
        self.queue_ns = 0;
        self.poll_start_ns = None;
        self.active = false;
        if let Some(placement) = self.placement {
            let (ready, start) = placement.ready_and_now_ns();
            self.active = true;
            self.queue_ns = start.saturating_sub(ready);
            self.poll_start_ns = Some(start);
        }
    }

    /// The session found the request itself while looking since `began`, starting its active CPU
    /// stretch with zero sibling queueing.
    fn found_since(&mut self, began: u64) {
        self.sent = false;
        self.work_ns = 0;
        self.queue_ns = 0;
        self.poll_start_ns = None;
        self.active = false;
        if self.placement.is_some() {
            self.active = true;
            self.poll_start_ns = Some(began);
        }
    }

    /// The session found the request after yielding at least once inside `socket.look`, capturing
    /// the shard's ready-queue delay behind earlier sibling sessions woken in the same wait.
    fn found_after_yield(&mut self, began: u64) {
        self.sent = false;
        self.work_ns = 0;
        self.queue_ns = 0;
        self.poll_start_ns = None;
        self.active = false;
        if let Some(placement) = self.placement {
            let (ready, _) = placement.ready_and_now_ns();
            self.active = true;
            self.queue_ns = began.saturating_sub(ready);
            self.poll_start_ns = Some(began);
        }
    }

    /// Records that reply bytes for the current turn were flushed before parking.
    fn note_sent(&mut self) {
        self.sent = true;
    }

    /// Whether any reply bytes of the current turn were already flushed before parking.
    fn has_sent(&self) -> bool {
        self.sent
    }

    /// Banks the active CPU elapsed since `poll_start_ns` using `now` and suspends accounting
    /// until the next poll resumes.
    #[inline]
    fn pause_at(&mut self, now: u64) {
        if let Some(start) = self.poll_start_ns.take() {
            self.work_ns = self.work_ns.saturating_add(now.saturating_sub(start));
        }
    }

    /// Awaits `fut` while charging ONLY synchronous execution stretches on this shard to
    /// `work_ns`: immediate synchronous completions pay zero extra clock reads, whereas any
    /// `Poll::Pending` suspension pauses accounting until this task is polled again (excluding
    /// socket backpressure, durability/lock waits, and sibling session execution).
    async fn run_await<F: Future>(&mut self, fut: F) -> F::Output {
        self.run_await_with_clock(fut, now_ns).await
    }

    async fn run_await_with_clock<F: Future>(
        &mut self,
        fut: F,
        mut clock: impl FnMut() -> u64,
    ) -> F::Output {
        if !self.active {
            return fut.await;
        }
        let mut fut = std::pin::pin!(fut);
        let mut yielded = false;
        std::future::poll_fn(|cx| {
            if self.poll_start_ns.is_none() {
                if yielded && let Some(placement) = self.placement {
                    let (ready, start) = placement.ready_and_now_ns();
                    self.queue_ns = self.queue_ns.saturating_add(start.saturating_sub(ready));
                    self.poll_start_ns = Some(start);
                } else {
                    self.poll_start_ns = Some(clock());
                }
            }
            match fut.as_mut().poll(cx) {
                Poll::Ready(out) => Poll::Ready(out),
                Poll::Pending => {
                    yielded = true;
                    self.pause_at(clock());
                    Poll::Pending
                }
            }
        })
        .await
    }

    /// Finishes the current turn at `now`, returning `(work, queue)` iff the turn was active AND
    /// `completed` (decided once by the caller via [`turn_completed`]).
    fn finish_at(&mut self, completed: bool, now: u64) -> Option<(Duration, Duration)> {
        self.sent = false;
        let was_active = std::mem::replace(&mut self.active, false);
        self.pause_at(now);
        let work_ns = std::mem::take(&mut self.work_ns);
        let queue_ns = std::mem::take(&mut self.queue_ns);
        if was_active && completed {
            Some((
                Duration::from_nanos(work_ns),
                Duration::from_nanos(queue_ns),
            ))
        } else {
            None
        }
    }

    /// The session waits for its client. Where the caller decided the turn `completed` whole,
    /// reports its exact per-poll active shard work and in-shard queue wait to
    /// [`SocketPlacement::record_served`].
    fn over(&mut self, completed: bool) {
        if let Some((work, queue)) = self.finish_at(completed, now_ns())
            && let Some(placement) = self.placement
        {
            placement.record_served(work, queue);
        }
    }
}

/// What [`PgTransport::wait_readable`] obtained after parking.
enum WakeRead {
    /// Transport is readable (TLS decrypts into its own record buffer).
    Ready,
    /// Peer closed its write side cleanly.
    Eof,
    /// `n` bytes of a ring were read into the caller's inline peek buffer.
    Peek(usize),
    /// `n` bytes were read in a single call into a shard-pooled `PQ_RECV_BUFFER_SIZE` buffer.
    Buf(Vec<u8>, usize),
}

struct ShardIoBufs {
    recv: Vec<u8>,
    send: Vec<u8>,
}

impl ShardIoBufs {
    const fn new() -> Self {
        Self {
            recv: Vec::new(),
            send: Vec::new(),
        }
    }
}

thread_local! {
    /// One reusable `PQ_RECV_BUFFER_SIZE` / `PQ_SEND_BUFFER_SIZE` pair per shard thread so active
    /// sessions avoid per-query `malloc`/`realloc`/`free` in one TLS lookup while parked sessions
    /// hold zero heap bytes (`AC-MB.1.2`).
    static SHARD_IO_BUFS: RefCell<ShardIoBufs> = const { RefCell::new(ShardIoBufs::new()) };
}

fn take_shard_recv_buf() -> Vec<u8> {
    let pooled = SHARD_IO_BUFS.with(|slot| match slot.try_borrow_mut() {
        Ok(mut bufs) if bufs.recv.len() == PQ_RECV_BUFFER_SIZE => std::mem::take(&mut bufs.recv),
        _ => Vec::new(),
    });
    if pooled.len() == PQ_RECV_BUFFER_SIZE {
        return pooled;
    }
    let mut buf = Vec::new();
    buf.reserve_exact(PQ_RECV_BUFFER_SIZE);
    buf.resize(PQ_RECV_BUFFER_SIZE, 0);
    buf
}

fn return_shard_recv_buf(buf: Vec<u8>) {
    if buf.len() != PQ_RECV_BUFFER_SIZE || buf.capacity() != PQ_RECV_BUFFER_SIZE {
        return;
    }
    SHARD_IO_BUFS.with(|slot| {
        if let Ok(mut bufs) = slot.try_borrow_mut()
            && bufs.recv.is_empty()
        {
            bufs.recv = buf;
        }
    });
}

fn take_shard_send_buf() -> Vec<u8> {
    let pooled = SHARD_IO_BUFS.with(|slot| match slot.try_borrow_mut() {
        Ok(mut bufs) if bufs.send.capacity() == PQ_SEND_BUFFER_SIZE => {
            std::mem::take(&mut bufs.send)
        }
        _ => Vec::new(),
    });
    if pooled.capacity() == PQ_SEND_BUFFER_SIZE {
        return pooled;
    }
    let mut buf = Vec::new();
    buf.reserve_exact(PQ_SEND_BUFFER_SIZE);
    buf
}

fn return_shard_send_buf(mut buf: Vec<u8>) {
    buf.clear();
    if buf.capacity() != PQ_SEND_BUFFER_SIZE {
        return;
    }
    SHARD_IO_BUFS.with(|slot| {
        if let Ok(mut bufs) = slot.try_borrow_mut()
            && bufs.send.capacity() == 0
        {
            bufs.send = buf;
        }
    });
}

/// Active transport under one PostgreSQL wire session: plaintext TCP before upgrade, TLS after,
/// a local Unix domain socket stream, or a local client's shared-memory rings.
pub(crate) enum PgTransport {
    Plain(TcpStream),
    Tls(Box<AsyncTlsStream>),
    #[cfg(unix)]
    Unix(LocalStream),
    Shm(Box<ShmStream>),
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
            // Linux TCP routes directly through `write_all` so `UringDriver` batches `IORING_OP_SEND`.
            #[cfg(target_os = "linux")]
            Self::Plain(stream) => stream.write_all(bytes).await.map_err(TlsIoError::Socket),
            // macOS & Windows TCP try a direct non-blocking send first to skip nested `write_all`
            // future polling on small replies, falling back to `write_all` on partial/WouldBlock.
            #[cfg(not(target_os = "linux"))]
            Self::Plain(stream) => {
                if !bytes.is_empty() {
                    match stream.try_write(bytes).map_err(TlsIoError::Socket)? {
                        Some(n) if n == bytes.len() => return Ok(()),
                        Some(n) => {
                            let rest = bytes.get(n..).unwrap_or_default();
                            if !rest.is_empty() {
                                return stream.write_all(rest).await.map_err(TlsIoError::Socket);
                            }
                            return Ok(());
                        }
                        None => {}
                    }
                }
                stream.write_all(bytes).await.map_err(TlsIoError::Socket)
            }
            Self::Tls(tls) => tls.write_all(bytes).await,
            #[cfg(unix)]
            Self::Unix(local) => local.write_all(bytes).await.map_err(TlsIoError::Socket),
            Self::Shm(shm) => shm.write_all(bytes).await.map_err(TlsIoError::Ring),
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
            #[cfg(unix)]
            Self::Unix(local) => {
                take_unread(local, unread).map_err(TlsIoError::Socket)?;
                let _ = local.shutdown(hyper_rt::tcp::Shutdown::Write);
                Ok(())
            }
            // A ring's close loses nothing sent before it, read or not.
            Self::Shm(shm) => {
                shm.close();
                Ok(())
            }
        }
    }

    /// Reads into `dst` what the socket holds now, without waiting: `None` when it would block,
    /// `Some(0)` at the peer's end.
    fn try_read(&mut self, dst: &mut [u8]) -> Result<Option<usize>, TlsIoError> {
        match self {
            Self::Plain(stream) => stream.try_read(dst).map_err(TlsIoError::Socket),
            Self::Tls(tls) => tls.try_read(dst),
            #[cfg(unix)]
            Self::Unix(local) => local.try_read(dst).map_err(TlsIoError::Socket),
            Self::Shm(shm) => shm.try_read(dst).map_err(TlsIoError::Ring),
        }
    }

    /// Waits for the client's next bytes while the parked session holds zero heap buffer: on Linux,
    /// plaintext TCP completes an `IORING_OP_RECV` of at most `WAKE_PEEK_BYTES` (128 B) into inline
    /// `peek` (falling back to `EpollDriver` when `io_uring` is unavailable; when `peek` fills, the
    /// session drains further bytes with `try_read(inbox.spare())`); non-Linux plaintext TCP and Unix
    /// domain sockets await readiness and complete one read into `peek` or a shard-pooled
    /// `PQ_RECV_BUFFER_SIZE` buffer ([`read_when_ready`]); shared-memory rings read into `peek`;
    /// TLS awaits readiness.
    async fn wait_readable(
        &mut self,
        peek: &mut [u8],
        request: &mut Request,
    ) -> Result<WakeRead, TlsIoError> {
        match self {
            // Linux TCP routes through `TcpStream::read` into inline `peek` (0 heap bytes parked)
            // so `UringDriver` uses completion-based `IORING_OP_RECV` (`IOSQE_BUFFER_SELECT`) and
            // falls back automatically to `look()` + `EpollDriver` when `io_uring` is unavailable.
            #[cfg(target_os = "linux")]
            Self::Plain(stream) => match stream.read(peek).await.map_err(TlsIoError::Socket)? {
                0 => Ok(WakeRead::Eof),
                n => {
                    request.came();
                    Ok(WakeRead::Peek(n))
                }
            },
            #[cfg(not(target_os = "linux"))]
            Self::Plain(stream) => read_when_ready(stream, peek, request).await,
            Self::Tls(tls) => {
                tls.readable().await?;
                request.came();
                Ok(WakeRead::Ready)
            }
            #[cfg(unix)]
            Self::Unix(local) => read_when_ready(local, peek, request).await,
            Self::Shm(shm) => match shm.read(peek).await.map_err(TlsIoError::Ring)? {
                0 => Ok(WakeRead::Eof),
                n => Ok(WakeRead::Peek(n)),
            },
        }
    }

    /// Where the sockets of the listener that accepted this one are served. A shared-memory client's rings are
    /// served on every shard, and a socket its caller accepted stays where it is.
    fn placement(&self) -> Option<SocketPlacement> {
        match self {
            Self::Plain(stream) => stream.placement(),
            Self::Tls(tls) => tls.stream.placement(),
            #[cfg(unix)]
            Self::Unix(local) => local.placement(),
            Self::Shm(_) => None,
        }
    }

    /// Gives back the room TLS records are written from: nothing is in it between writes.
    fn release(&mut self) {
        if let Self::Tls(tls) = self {
            tls.write_buf = Vec::new();
        }
    }
}

/// A session's receive buffer (docs/design/daemon.md section 3): small single-query wake
/// chunks (`< WAKE_PEEK_BYTES`) stay in `inline` with zero heap allocation and zero budget
/// syscalls; larger frames or bursts promote to `buf`, charged to the memory budget before growth.
/// When `buf` is empty, unread bytes live in `inline[head..tail]`; otherwise in `buf[head..tail]`.
/// Empty, it holds no heap buffer at all ([`Self::release`]).
struct Inbox {
    inline: [u8; WAKE_PEEK_BYTES],
    buf: Vec<u8>,
    head: usize,
    tail: usize,
}

impl Default for Inbox {
    fn default() -> Self {
        Self {
            inline: [0u8; WAKE_PEEK_BYTES],
            buf: Vec::new(),
            head: 0,
            tail: 0,
        }
    }
}

impl Inbox {
    fn unread(&self) -> &[u8] {
        if self.buf.is_empty() {
            self.inline.get(self.head..self.tail).unwrap_or_default()
        } else {
            self.buf.get(self.head..self.tail).unwrap_or_default()
        }
    }

    fn len(&self) -> usize {
        self.tail.saturating_sub(self.head)
    }

    fn is_empty(&self) -> bool {
        self.head == self.tail
    }

    /// `n` bytes were stepped.
    fn consume(&mut self, n: usize) {
        self.head = self.head.saturating_add(n).min(self.tail);
        if self.head == self.tail {
            self.head = 0;
            self.tail = 0;
        }
    }

    /// Inline buffer passed to [`PgTransport::wait_readable`].
    fn peek_buf(&mut self) -> &mut [u8] {
        &mut self.inline
    }

    /// Records `n` bytes read directly into [`Self::peek_buf`] while `self` holds no heap buffer
    /// and no prior unread bytes.
    fn filled_inline(&mut self, n: usize) {
        self.head = 0;
        self.tail = n.min(self.inline.len());
    }

    /// Copies `src` (`<= WAKE_PEEK_BYTES`) into `inline` while `self` holds no heap buffer and no
    /// prior unread bytes.
    fn fill_inline_from(&mut self, src: &[u8]) {
        let n = src.len().min(self.inline.len());
        if let (Some(dst), Some(bytes)) = (self.inline.get_mut(..n), src.get(..n)) {
            dst.copy_from_slice(bytes);
            self.head = 0;
            self.tail = n;
        }
    }

    /// Adopts a shard-pooled `buf` already holding `n` unread bytes at `0..n` when `self` is empty
    /// and has no heap buffer, avoiding any copy or allocation.
    fn adopt_buf(&mut self, buf: Vec<u8>, n: usize) {
        self.buf = buf;
        self.head = 0;
        self.tail = n.min(self.buf.len());
    }

    /// Copies `bytes` onto the end of the heap buffer after [`Self::make_room`].
    fn append_bytes(&mut self, bytes: &[u8]) {
        let end = self.tail.saturating_add(bytes.len());
        if let Some(dst) = self.buf.get_mut(self.tail..end) {
            dst.copy_from_slice(bytes);
            self.tail = end;
        }
    }

    /// Copies `n` bytes read into [`Self::peek_buf`] onto the end of the heap buffer after
    /// [`Self::make_room`].
    fn append_peek(&mut self, n: usize) {
        let end = self.tail.saturating_add(n);
        if let (Some(dst), Some(src)) = (self.buf.get_mut(self.tail..end), self.inline.get(..n)) {
            dst.copy_from_slice(src);
            self.tail = end;
        }
    }

    /// The length the buffer needs for a read toward `total` unread bytes: the whole frame, and
    /// never less than one `chunk`, PostgreSQL's one read (`PQ_RECV_BUFFER_SIZE - PqRecvLength`,
    /// REL_19_0 src/backend/libpq/pqcomm.c `pq_recvbuf`). A buffer already that long keeps its
    /// length, so a frame split across reads never asks for more than itself.
    fn wanted(&self, total: usize, chunk: usize) -> usize {
        total.max(chunk).max(self.buf.len())
    }

    /// Makes the heap buffer `len` long ([`Self::wanted`]) with room past the unread bytes for the
    /// read PostgreSQL makes toward `total`: the rest of the frame, or up to one `chunk` in all.
    /// Any unread bytes in `inline` are copied to the front of the newly allocated heap buffer.
    fn make_room(&mut self, len: usize, total: usize, chunk: usize) {
        let unread = self.len();
        if self.buf.is_empty() {
            if len == 0 {
                return;
            }
            if len == PQ_RECV_BUFFER_SIZE {
                self.buf = take_shard_recv_buf();
            } else {
                self.buf.reserve_exact(len);
                self.buf.resize(len, 0);
            }
            if unread > 0
                && let (Some(dst), Some(src)) = (
                    self.buf.get_mut(..unread),
                    self.inline.get(self.head..self.tail),
                )
            {
                dst.copy_from_slice(src);
            }
            self.head = 0;
            self.tail = unread.min(self.buf.len());
            return;
        }
        let missing = total.max(chunk).saturating_sub(unread);
        if self.buf.len().saturating_sub(self.tail) >= missing && len <= self.buf.len() {
            return;
        }
        if self.head > 0 {
            self.buf.copy_within(self.head..self.tail, 0);
            self.head = 0;
            self.tail = unread;
        }
        if len > self.buf.len() {
            self.buf.reserve_exact(len.saturating_sub(self.buf.len()));
            self.buf.resize(len, 0);
        }
    }

    /// The room past the unread bytes, for a read.
    fn spare(&mut self) -> &mut [u8] {
        self.buf.get_mut(self.tail..).unwrap_or_default()
    }

    /// A read put `n` bytes into [`Self::spare`].
    fn filled(&mut self, n: usize) {
        self.tail = self.tail.saturating_add(n).min(self.buf.len());
    }

    /// Appends `bytes` (the plaintext a TLS handshake's last record carried), growing the buffer
    /// to [`Self::wanted`]`(len + bytes, 0)`, the length charged for it first.
    fn push(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        let total = self.len().saturating_add(bytes.len());
        self.make_room(self.wanted(total, 0), total, 0);
        if let Some(spare) = self.spare().get_mut(..bytes.len()) {
            spare.copy_from_slice(bytes);
            self.filled(bytes.len());
        }
    }

    /// Takes the unread bytes out, leaving the inbox empty and holding nothing.
    fn take(&mut self) -> Vec<u8> {
        if self.buf.is_empty() {
            let out = self.unread().to_vec();
            self.head = 0;
            self.tail = 0;
            return out;
        }
        let mut buf = std::mem::take(&mut self.buf);
        buf.truncate(self.tail);
        buf.drain(..self.head.min(buf.len()));
        self.head = 0;
        self.tail = 0;
        buf
    }

    /// Gives the heap buffer back: an idle session holds no receive room (AC-MB.1.2).
    fn release(&mut self) {
        let buf = std::mem::take(&mut self.buf);
        return_shard_recv_buf(buf);
        self.head = 0;
        self.tail = 0;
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

/// What the listener's sessions share, on every shard they run on: their configuration, the
/// roles, the database, the budget they're charged to, and how many of them may live at once,
/// counted once for the process.
pub struct Listener {
    config: Config,
    roles: Arc<StoredRoles>,
    databases: Arc<PgDatabases>,
    budget: Arc<Budget>,
    coalescer: Coalescer,
    max_connections: usize,
    live: Arc<AtomicUsize>,
    tls: Option<PgTls>,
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
    Ring(ShmError),
    NoRandomness(getrandom::Error),
}

/// Per-session transport and authentication policy enforced by [`serve_pg_session`].
pub(crate) struct PgSessionPolicy {
    pub(crate) charge_frames: bool,
    pub(crate) require_tls: bool,
    pub(crate) auth_deadline: Option<Duration>,
}

/// Lock-free post-auth slot populated once a session binds to a non-control database (`GroupId(2+)`)
/// so `serve_pg_session` wakes idle sockets immediately on `PgDatabase::evict()`.
pub(crate) type EvictionSlot = Arc<OnceLock<(Weak<PgDatabase>, u64)>>;

/// Shared backend resources used to open a PostgreSQL 19 [`Executor`] for an authenticated session.
pub(crate) struct PgExecutorContext<'a> {
    pub(crate) databases: &'a Arc<PgDatabases>,
    pub(crate) roles: &'a StoredRoles,
    pub(crate) time_zone: &'a str,
    pub(crate) budget: Arc<Budget>,
    pub(crate) evict_slot: Option<&'a OnceLock<(Weak<PgDatabase>, u64)>>,
}

/// Single shared constructor wiring a PostgreSQL 19 [`Executor`] onto the session's bound
/// [`DatabaseTarget`] from [`PgDatabases`] (shared by `amphora postgres` and `amphora start`,
/// across standalone and replicated modes, and across TCP, UDS, and `--pg-shm`).
///
/// Resolves `startup.database` once after authentication (`InitPostgres`,
/// `src/backend/utils/init/postinit.c`) so unauthenticated clients never learn database names and
/// bound sessions incur zero per-statement database lookups (`R48 §4.2`).
pub(crate) fn open_pg_executor(
    ctx: PgExecutorContext<'_>,
    startup: &super::session::Startup,
    process_id: i32,
) -> Result<Executor, PgError> {
    let target = ctx.databases.bind_login(&startup.database, &startup.user)?;
    if target.row().home != CONTROL_GROUP_ID
        && let Some(slot) = ctx.evict_slot
    {
        let _ = slot.set((Arc::downgrade(target.database()), target.bound_gen()));
    }
    let role = SessionRole {
        name: &startup.user,
        superuser: ctx
            .roles
            .role(&startup.user)
            .is_some_and(|role| role.superuser),
    };
    let commits = target.home().commits.clone();
    let coalescer = target.home().coalescer.clone();
    let mut executor = target
        .home()
        .db
        .session(role, ctx.time_zone, process_id)?
        .charged_to(ctx.budget)
        .with_database(target, Arc::clone(ctx.databases));
    if let Some(commits) = commits {
        executor = executor.with_committer(commits);
    }
    if let Some(coalescer) = coalescer {
        executor = executor.with_coalescer(coalescer);
    }
    if has_non_default_startup_gucs(startup.client_encoding, &startup.options) {
        executor = executor.with_non_default_gucs();
    }
    executor.with_startup_settings(&startup.options)
}

/// A live session's place among `max_connections`, given back when the session ends.
struct Live(Arc<AtomicUsize>);

impl Drop for Live {
    fn drop(&mut self) {
        let _ = self
            .0
            .try_update(Ordering::AcqRel, Ordering::Acquire, |live| {
                Some(live.saturating_sub(1))
            });
    }
}

/// A session's place among `max_connections` and the charge for its own bytes.
pub(crate) struct Admitted {
    _live: Live,
    _bytes: Charge,
}

/// A session and all it runs on but its transport. It owns them, so a session that waits for its client can go
/// on on another shard ([`serve_pg_session`]).
pub(crate) struct PgConnection {
    pub(crate) session: Session,
    pub(crate) roles: Arc<StoredRoles>,
    pub(crate) budget: Arc<Budget>,
    pub(crate) policy: PgSessionPolicy,
    pub(crate) tls_material: Option<Arc<PgTlsMaterial>>,
    /// Named in its log lines.
    pub(crate) peer: Option<SocketAddr>,
    /// Populated once authenticated onto a non-control database so `DROP DATABASE ... WITH (FORCE)`
    /// or isolated group failure wakes idle sockets immediately (`57P01`).
    pub(crate) evict_slot: Option<EvictionSlot>,
    /// None where what opens its executor admits it, as the daemon's gate does.
    pub(crate) _admitted: Option<Admitted>,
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
        let db = Arc::new(database);
        let commits = Committer::new(max_connections);
        let coalescer = Coalescer::new(&db, commits.clone(), Arc::clone(&budget), max_connections);
        let databases = PgDatabases::standalone(
            PgRuntime {
                db,
                commits: Some(commits),
                coalescer: Some(coalescer.clone()),
                replica: None,
                require_tls: false,
                _descriptor: None,
            },
            Duration::from_secs(10),
        );
        Ok(Self {
            config: Config {
                tls: None,
                time_zone: std::env::var("TZ").unwrap_or_else(|_| "UTC".to_owned()),
                mock_nonce,
            },
            roles: Arc::new(roles),
            databases,
            budget,
            coalescer,
            max_connections,
            live: Arc::default(),
            tls: None,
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
        let db = Arc::clone(&self.databases.control().home().db);
        let coalescer = Coalescer::new(
            &db,
            commits.clone(),
            Arc::clone(&self.budget),
            self.max_connections,
        );
        self.coalescer = coalescer.clone();
        let deadline = self.databases.deadline();
        self.databases = PgDatabases::standalone(
            PgRuntime {
                db,
                commits: Some(commits),
                coalescer: Some(coalescer),
                replica: None,
                require_tls: false,
                _descriptor: None,
            },
            deadline,
        );
        self
    }

    /// Returns the hosted database registry for diagnostics and tests.
    #[must_use]
    pub fn databases(&self) -> &Arc<PgDatabases> {
        &self.databases
    }

    /// Returns the shared event-driven autocommit `INSERT` coalescer for diagnostics and tests.
    #[must_use]
    pub fn coalescer(&self) -> &Coalescer {
        &self.coalescer
    }

    /// Serves `addr` on the shards of `runtime` (`hyper_rt::tcp::serve`), each session starting on
    /// the shard its connection was handed to; `max_connections` holds for all of them together. At
    /// most twice `max_connections` connections are open at once, the live sessions and as many
    /// refused ones answering `53300`; one past that is closed unanswered when it is accepted.
    pub fn serve_all(
        self: Arc<Self>,
        runtime: &Runtime,
        addr: SocketAddr,
        backlog: u32,
    ) -> Result<Serving, RtError> {
        let open = u64::try_from(self.max_connections.saturating_mul(2))
            .unwrap_or(u64::MAX)
            .max(1);
        hyper_rt::tcp::serve(
            runtime,
            addr,
            backlog,
            ConnectionBudget::new(open)?,
            move |stream| {
                let listener = Arc::clone(&self);
                async move { listener.run(stream).await }
            },
        )
    }

    /// Serves `<dir>/.s.PGSQL.<port>` on the shards of `runtime` through the same unified
    /// [`serve_pg_session`] path and process-wide `max_connections` limit as [`Self::serve_all`].
    pub fn serve_unix(
        self: Arc<Self>,
        runtime: &Runtime,
        dir: &Path,
        port: u16,
        backlog: u32,
    ) -> anyhow::Result<PgUnixServing> {
        let open = u64::try_from(self.max_connections.saturating_mul(2))
            .unwrap_or(u64::MAX)
            .max(1);
        let budget =
            ConnectionBudget::new(open).map_err(|e| anyhow!("PG Unix connection budget: {e}"))?;
        serve_pg_unix(runtime, dir, port, backlog, budget, move |stream| {
            let listener = Arc::clone(&self);
            async move {
                #[cfg(unix)]
                {
                    let transport = PgTransport::Unix(stream);
                    listener.session(transport, None, false).await;
                }
                #[cfg(not(unix))]
                {
                    let _ = (listener, stream);
                }
            }
        })
    }

    /// Serves the clients that connect to `path` over shared-memory rings ([`super::shm`]) through the
    /// same [`serve_pg_session`] path and process-wide `max_connections` limit as [`Self::serve_all`].
    pub fn serve_shm(
        self: Arc<Self>,
        runtime: &Runtime,
        path: &Path,
    ) -> anyhow::Result<PgShmServing> {
        let open = u64::try_from(self.max_connections.saturating_mul(2))
            .unwrap_or(u64::MAX)
            .max(1);
        let connections = ConnectionBudget::new(open)
            .map_err(|e| anyhow!("PG shared-memory connection budget: {e}"))?;
        let budget = Arc::clone(&self.budget);
        serve_pg_shm(runtime, path, budget, connections, move |stream| {
            let listener = Arc::clone(&self);
            async move {
                let transport = PgTransport::Shm(Box::new(stream));
                listener.session(transport, None, false).await;
            }
        })
    }

    /// Accepts `tcp`'s connections on the caller's shard until accepting fails, each session a
    /// task of its own there.
    pub async fn serve(self: Rc<Self>, tcp: TcpListener) -> Result<(), RtError> {
        loop {
            let stream = tcp.accept().await?;
            let listener = Rc::clone(&self);
            if let Err(error) =
                hyper_rt::futures::spawn_detached(async move { listener.run(stream).await })
            {
                tracing::warn!(target: TARGET, event = "unaccepted", %error, "a connection past the runtime's task room closed unanswered");
            }
        }
    }

    async fn run(&self, stream: TcpStream) {
        let peer = stream.peer_addr().ok();
        self.session(PgTransport::Plain(stream), peer, true).await;
    }

    async fn session(&self, transport: PgTransport, peer: Option<SocketAddr>, allow_tls: bool) {
        match self.connection(peer, allow_tls) {
            Ok(connection) => serve_pg_session(transport, connection).await,
            Err(ended) => log_ended(peer, ended),
        }
    }

    /// A place among `max_connections` and the session's own bytes, or `None` when either is out.
    fn admit(&self) -> Option<Admitted> {
        self.live
            .try_update(Ordering::AcqRel, Ordering::Acquire, |live| {
                (live < self.max_connections).then(|| live.saturating_add(1))
            })
            .ok()?;
        let live = Live(Arc::clone(&self.live));
        let bytes = self.budget.take(Use::Sessions, session_bytes()).ok()?;
        Some(Admitted {
            _live: live,
            _bytes: bytes,
        })
    }

    /// A session for a client just accepted, refused `53300` once it is asked for anything where no place is
    /// left for it.
    fn connection(&self, peer: Option<SocketAddr>, allow_tls: bool) -> Result<PgConnection, Ended> {
        let seed = pg_seed().map_err(Ended::NoRandomness)?;
        let tls_material = match &self.tls {
            Some(tls) if allow_tls => {
                let (_, material) = tls
                    .snapshot()
                    .map_err(|error| Ended::Tls(format!("{error:#}")))?;
                Some(material)
            }
            _ => None,
        };
        let mut config = self.config.clone();
        config.tls = tls_material.as_ref().map(|m| m.binding());

        let (databases, time_zone) = (Arc::clone(&self.databases), config.time_zone.clone());
        let process_id = seed.process_id;
        let superusers = Arc::clone(&self.roles);
        let budget = Arc::clone(&self.budget);
        let evict_slot: EvictionSlot = Arc::new(OnceLock::new());
        let open_evict_slot = Arc::clone(&evict_slot);
        let mut session = Session::new(config, seed).with_database(Box::new(move |startup| {
            let executor = open_pg_executor(
                PgExecutorContext {
                    databases: &databases,
                    roles: &superusers,
                    time_zone: &time_zone,
                    budget,
                    evict_slot: Some(&open_evict_slot),
                },
                startup,
                process_id,
            )?;
            Ok(Box::new(executor))
        }));
        let admitted = self.admit();
        if admitted.is_none() {
            // Until it is answered, a refused session holds only its startup packet, which the
            // core bounds at `MAX_STARTUP_PACKET_LENGTH` before asking for it.
            session.refuse(PgError::fatal(
                SqlState::TOO_MANY_CONNECTIONS,
                "sorry, too many clients already",
            ));
        }
        Ok(PgConnection {
            session,
            roles: Arc::clone(&self.roles),
            budget: Arc::clone(&self.budget),
            policy: PgSessionPolicy {
                charge_frames: admitted.is_some(),
                require_tls: tls_material.is_some(),
                auth_deadline: None,
            },
            tls_material,
            peer,
            evict_slot: Some(evict_slot),
            _admitted: admitted,
        })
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
        Ended::Ring(error) => {
            tracing::info!(target: TARGET, event = "ring", ?peer, %error);
        }
        Ended::NoRandomness(error) => {
            tracing::warn!(target: TARGET, event = "no_randomness", ?peer, %error);
        }
    }
}

fn map_tls_err(err: TlsIoError) -> Ended {
    match err {
        TlsIoError::Socket(socket) => Ended::Socket(socket),
        TlsIoError::Ring(ring) => Ended::Ring(ring),
        TlsIoError::Tls(reason) => Ended::Tls(reason),
        TlsIoError::Alpn(pg) => Ended::Logged(pg),
        TlsIoError::PeerClosed => Ended::PeerClosed { partial: true },
    }
}

enum AwaitRead<T> {
    Io(T),
    AuthTimeout,
    Evicted,
}

async fn race_await_read<F, T>(
    fut: F,
    timer: &mut Option<std::pin::Pin<Box<hyper_rt::futures::Sleep>>>,
    evict_slot: Option<&EvictionSlot>,
) -> AwaitRead<T>
where
    F: Future<Output = T>,
{
    let evict_db = evict_slot.and_then(|slot| slot.get().cloned());
    if timer.is_none() && evict_db.is_none() {
        return AwaitRead::Io(fut.await);
    }
    let mut fut = std::pin::pin!(fut);
    let mut evict_fut = evict_db.map(|(db, bound_gen)| EvictionFuture::new(db, bound_gen));
    std::future::poll_fn(|cx| {
        if let Some(ev) = evict_fut.as_mut()
            && std::pin::Pin::new(ev).poll(cx).is_ready()
        {
            return Poll::Ready(AwaitRead::Evicted);
        }
        if let Poll::Ready(value) = fut.as_mut().poll(cx) {
            return Poll::Ready(AwaitRead::Io(value));
        }
        if let Some(auth_timer) = timer.as_mut()
            && auth_timer.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(AwaitRead::AuthTimeout);
        }
        Poll::Pending
    })
    .await
}

async fn race_wait_or_evict<F, T>(fut: F, evict_slot: Option<&EvictionSlot>) -> Option<T>
where
    F: Future<Output = T>,
{
    let Some((evict_db, bound_gen)) = evict_slot.and_then(|slot| slot.get().cloned()) else {
        return Some(fut.await);
    };
    let mut fut = std::pin::pin!(fut);
    let mut evict_fut = EvictionFuture::new(evict_db, bound_gen);
    std::future::poll_fn(|cx| {
        if std::pin::Pin::new(&mut evict_fut).poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        if let Poll::Ready(value) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(value));
        }
        Poll::Pending
    })
    .await
}

#[inline]
fn slot_is_evicted(evict_slot: Option<&EvictionSlot>) -> bool {
    let Some((weak, bound_gen)) = evict_slot.and_then(|slot| slot.get()) else {
        return false;
    };
    weak.upgrade()
        .is_none_or(|db| db.is_evicted_for_gen(*bound_gen))
}

async fn terminate_evicted(conn: &mut PgTransport, out: &mut Vec<u8>) -> Ended {
    out.clear();
    let err = PgError::fatal(
        super::catalog::ADMIN_SHUTDOWN,
        "terminating connection due to administrator command",
    );
    if let Err(unwritable) = wire::error_response(out, &err) {
        return Ended::Unwritable(unwritable);
    }
    let _ = conn.write(out).await;
    let _ = conn.shutdown(0).await;
    Ended::Logged(err)
}

/// Serves `connection` over `transport` to its end, and logs why it ended. Each time the session waits for its
/// client it goes where its listener's sockets are served now ([`SocketPlacement`]): it ends on this shard and
/// goes on on that one with its socket and all that `connection` owns, or stays, whole, where the move is refused.
pub(crate) async fn serve_pg_session(transport: PgTransport, connection: PgConnection) {
    go_on(transport, connection, Drive::Step).await;
}

async fn go_on(mut transport: PgTransport, mut connection: PgConnection, mut drive: Drive) {
    loop {
        let Leaving {
            transport: leaves,
            placement,
            target,
            total,
        } = match drive_pg_session(transport, &mut connection, drive).await {
            Ok(leaving) => leaving,
            Err(ended) => return log_ended(connection.peer, ended),
        };
        let Some(stayed) = leaves.migrate(connection, placement, target, total) else {
            return;
        };
        (transport, connection) = stayed;
        drive = Drive::Await(total);
    }
}

/// A session that waits for its client, to go on on another shard.
struct Leaving {
    transport: PgTransport,
    placement: SocketPlacement,
    target: ShardId,
    /// What [`Next::Need`] asked for.
    total: usize,
}

impl PgTransport {
    /// Moves the session to the shard `target`, where it waits for its client, and answers `None`; or both as
    /// they were, where the move is refused. Nothing of either stays behind: the caller saw that no byte read
    /// or written is under way ([`drive_pg_session`]), and what rustls holds goes with its stream.
    fn migrate(
        self,
        connection: PgConnection,
        placement: SocketPlacement,
        target: ShardId,
        total: usize,
    ) -> Option<(Self, PgConnection)> {
        let wait = Drive::Await(total);
        match self {
            Self::Plain(stream) => placement
                .migrate(stream, connection, target, move |stream, connection| {
                    go_on(Self::Plain(stream), connection, wait)
                })
                .err()
                .map(|(stream, connection, _)| (Self::Plain(stream), connection)),
            #[cfg(unix)]
            Self::Unix(local) => placement
                .migrate(local, connection, target, move |local, connection| {
                    go_on(Self::Unix(local), connection, wait)
                })
                .err()
                .map(|(local, connection, _)| (Self::Unix(local), connection)),
            Self::Tls(tls) => {
                let (stream, sealed) = tls.parted();
                placement
                    .migrate(
                        stream,
                        (sealed, connection),
                        target,
                        move |stream, (sealed, connection)| {
                            go_on(Self::Tls(Box::new(sealed.over(stream))), connection, wait)
                        },
                    )
                    .err()
                    .map(|(stream, (sealed, connection), _)| {
                        (Self::Tls(Box::new(sealed.over(stream))), connection)
                    })
            }
            Self::Shm(shm) => Some((Self::Shm(shm), connection)),
        }
    }
}

/// Drives a session on this shard, over plaintext TCP, `SSLRequest` TLS upgrade, direct TLS with ALPN
/// `postgresql`, local Unix domain sockets and shared-memory rings through one unified state machine, until it
/// ends or leaves for another shard.
async fn drive_pg_session(
    transport_init: PgTransport,
    connection: &mut PgConnection,
    mut drive: Drive,
) -> Result<Leaving, Ended> {
    let PgConnection {
        session,
        roles,
        budget,
        policy,
        tls_material,
        evict_slot,
        ..
    } = connection;
    let (roles, budget, tls_material, evict_slot) =
        (&**roles, &*budget, &*tls_material, evict_slot.as_ref());
    let mut request = Request::new(transport_init.placement());
    let mut transport = Some(transport_init);
    let mut inbox = Inbox::default();
    let mut out = Vec::new();
    let mut fences = Fences::default();
    // The charge for what `inbox` holds: exactly its length, taken from the shard's lockless
    // credit before it grows (zero `Arc` refcount churn and zero OS calls in steady state).
    let mut held: Option<ShardCharge<'_>> = None;
    // Charge for fenced pipeline replies buffered past the shard-pooled `PQ_SEND_BUFFER_SIZE`
    // (`AC-MB.1.1`); dropped as soon as `out` drains (`AC-MB.1.2`).
    let mut out_held: Option<ShardCharge<'_>> = None;
    let mut auth_timer = policy
        .auth_deadline
        .filter(|_| !session.is_ready())
        .map(|d| Box::pin(sleep(nanos(d))));
    let mut last_read_short = false;
    'session: loop {
        if let Drive::Await(total) = drive {
            let Some(conn) = transport.as_mut() else {
                return Err(Ended::Tls("missing transport".to_owned()));
            };
            match race_await_read(
                conn.wait_readable(inbox.peek_buf(), &mut request),
                &mut auth_timer,
                evict_slot,
            )
            .await
            {
                AwaitRead::Io(Ok(WakeRead::Ready)) => {}
                AwaitRead::Io(Ok(WakeRead::Eof)) => {
                    return Err(Ended::PeerClosed {
                        partial: !inbox.is_empty(),
                    });
                }
                AwaitRead::Io(Ok(WakeRead::Buf(buf, n))) => {
                    if inbox.is_empty() && n < WAKE_PEEK_BYTES {
                        inbox.fill_inline_from(buf.get(..n).unwrap_or_default());
                        return_shard_recv_buf(buf);
                        last_read_short = true;
                    } else {
                        let target = total.max(inbox.len().saturating_add(n));
                        let len = inbox.wanted(target, PQ_RECV_BUFFER_SIZE);
                        if policy.charge_frames
                            && let Err((charge, refusal)) = charge_inbox(budget, &mut held, len)
                        {
                            return_shard_recv_buf(buf);
                            let unread = total.saturating_sub(inbox.len().saturating_add(n));
                            inbox.release();
                            let refused = Refused {
                                charge,
                                unread,
                                refusal,
                            };
                            return Err(refuse_frame(
                                conn,
                                &mut out,
                                &mut fences,
                                session,
                                refused,
                            )
                            .await);
                        }
                        last_read_short = n < buf.len();
                        if inbox.is_empty() && inbox.buf.is_empty() && len == PQ_RECV_BUFFER_SIZE {
                            inbox.adopt_buf(buf, n);
                        } else {
                            inbox.make_room(len, target, PQ_RECV_BUFFER_SIZE);
                            inbox.append_bytes(buf.get(..n).unwrap_or_default());
                            return_shard_recv_buf(buf);
                        }
                    }
                }
                AwaitRead::Io(Ok(WakeRead::Peek(n))) => {
                    if inbox.is_empty() && n < WAKE_PEEK_BYTES {
                        inbox.filled_inline(n);
                        last_read_short = true;
                    } else {
                        let len = inbox.wanted(
                            total.max(inbox.len().saturating_add(n)),
                            PQ_RECV_BUFFER_SIZE,
                        );
                        if policy.charge_frames
                            && let Err((charge, refusal)) = charge_inbox(budget, &mut held, len)
                        {
                            let unread = total.saturating_sub(inbox.len().saturating_add(n));
                            inbox.release();
                            let refused = Refused {
                                charge,
                                unread,
                                refusal,
                            };
                            return Err(refuse_frame(
                                conn,
                                &mut out,
                                &mut fences,
                                session,
                                refused,
                            )
                            .await);
                        }
                        inbox.make_room(
                            len,
                            total.max(inbox.len().saturating_add(n)),
                            PQ_RECV_BUFFER_SIZE,
                        );
                        inbox.append_peek(n);
                        if n == WAKE_PEEK_BYTES {
                            let spare_len = inbox.spare().len();
                            match conn.try_read(inbox.spare()) {
                                Ok(Some(more)) if more > 0 => {
                                    last_read_short = more < spare_len;
                                    inbox.filled(more);
                                }
                                Ok(_) => last_read_short = true,
                                Err(error) => return Err(map_tls_err(error)),
                            }
                        } else {
                            last_read_short = true;
                        }
                    }
                }
                AwaitRead::Io(Err(error)) => return Err(map_tls_err(error)),
                AwaitRead::AuthTimeout => return Err(Ended::AuthTimeout),
                AwaitRead::Evicted => return Err(terminate_evicted(conn, &mut out).await),
            }
        }
        if out.capacity() == 0 && !inbox.is_empty() {
            out = take_shard_send_buf();
        }
        let (at, mark) = (out.len(), session.mark());
        let step = match drive {
            Drive::Step | Drive::Await(_) => session.step(inbox.unread(), roles, &mut out),
            Drive::ResumeWait => session.resume(&mut out),
            Drive::FinishCommit => session.finish_commit(&mut out),
        };
        drive = Drive::Step;
        let step = step.map_err(Ended::Unwritable)?;
        if let Some(ts) = session.fence(mark) {
            fences.wait(at, ts);
        }
        inbox.consume(step.consumed);
        let ready = session.is_ready();
        // When `inbox` is empty after a `Continue` in `Phase::Ready`, the next frame header is
        // always 5 bytes (1-byte type + 4-byte length, PG v3 `pqcomm.c:1218`), so enter the
        // flush-and-await arm directly without an extra dummy `Session::step(&[])` round-trip.
        let effective_next = match step.next {
            Next::Continue if inbox.is_empty() && ready => Next::Need(5),
            other => other,
        };
        let immediate_clean_flush = fences.waits.is_empty()
            && inbox.is_empty()
            && last_read_short
            && !out.is_empty()
            && ready
            && auth_timer.is_none()
            && matches!(effective_next, Next::Need(_))
            && out.len() < PQ_SEND_BUFFER_SIZE
            && !(policy.require_tls && matches!(transport, Some(PgTransport::Plain(_))));
        if immediate_clean_flush {
            let total = match effective_next {
                Next::Need(total) => total,
                _ => 5,
            };
            let Some(conn) = transport.as_mut() else {
                return Err(Ended::Tls("missing transport".to_owned()));
            };
            request
                .run_await(conn.write(&out))
                .await
                .map_err(map_tls_err)?;
            out.clear();
            fences.cycle = 0;
            if let Some(leaving) = finish_turn_and_maybe_migrate(
                true,
                total,
                true,
                &mut request,
                TurnBuffers {
                    inbox: &mut inbox,
                    held: &mut held,
                    out: &mut out,
                    out_held: &mut out_held,
                    fences: &mut fences,
                },
                &mut transport,
                session,
            ) {
                return Ok(leaving);
            }
            drive = Drive::Await(total);
            continue 'session;
        }
        fences.answered(&out, at);
        // PostgreSQL sends when its send buffer fills (`PQ_SEND_BUFFER_SIZE`, REL_19_0
        // src/backend/libpq/pqcomm.c). Flush any unfenced or already-durable prefix immediately;
        // when remaining bytes wait on an in-flight durability flush, keep reading the pipeline
        // under the process memory budget (`AC-MB.1.1`) instead of stalling on disk, waiting on
        // the flush only if the budget refuses further growth.
        if out.len() >= PQ_SEND_BUFFER_SIZE
            && let Some(conn) = transport.as_mut()
        {
            if send_ready(conn, &mut out, &mut fences, session, Some(&mut request)).await? {
                request.note_sent();
            }
            if out.is_empty() {
                release_oversized_out(&mut out, &mut out_held, &mut fences);
            } else if out.len() >= PQ_SEND_BUFFER_SIZE {
                let needed = out_budget_bytes(&out, &fences);
                let room = !policy.charge_frames || charge_out(budget, &mut out_held, needed);
                if !room {
                    if send(conn, &mut out, &mut fences, session, Some(&mut request)).await? {
                        request.note_sent();
                    }
                    release_oversized_out(&mut out, &mut out_held, &mut fences);
                }
            }
        }
        if auth_timer.is_some() && ready {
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
                return Err(Ended::Unwritable(unwritable));
            }
            if let Some(conn) = transport.as_mut() {
                let _ = conn.flush(&mut out).await;
            }
            return Err(Ended::Logged(err));
        }
        match effective_next {
            Next::Continue => {}
            Next::Flush => {
                if let Some(conn) = transport.as_mut() {
                    if send(conn, &mut out, &mut fences, session, Some(&mut request)).await? {
                        request.note_sent();
                    }
                    release_oversized_out(&mut out, &mut out_held, &mut fences);
                }
            }
            // The end of the transaction it waits for wakes this task (docs/design/postgres.md
            // section 8); nothing it held is another's, so its other sessions go on meanwhile.
            // What was answered before the statement that waits leaves first, each answer once the
            // commit it waits on is durable ([`send`]): a lock is held for as long as its holder
            // likes, a flush already asked for ends on its own.
            Next::Wait => {
                if let Some(conn) = transport.as_mut() {
                    if send(conn, &mut out, &mut fences, session, Some(&mut request)).await? {
                        request.note_sent();
                    }
                    park(
                        &mut inbox,
                        &mut held,
                        &mut out,
                        &mut out_held,
                        &mut fences,
                        conn,
                        session,
                    );
                }
                match request
                    .run_await(race_wait_or_evict(waited_out(session), evict_slot))
                    .await
                {
                    Some(res) => res.map_err(Ended::Socket)?,
                    None => {
                        if let Some(conn) = transport.as_mut() {
                            return Err(terminate_evicted(conn, &mut out).await);
                        }
                        return Err(Ended::Logged(PgError::fatal(
                            super::catalog::ADMIN_SHUTDOWN,
                            "terminating connection due to administrator command",
                        )));
                    }
                }
                drive = Drive::ResumeWait;
            }
            // An in-flight durable commit runs off `LocalRuntime` and wakes this task via its
            // `Waker`; `lock_timeout` and `deadlock_timeout` never apply here. It ends without the
            // client, so what was answered before it waits for the burst's one write.
            Next::WaitCommit => {
                if let Some(conn) = transport.as_mut() {
                    park(
                        &mut inbox,
                        &mut held,
                        &mut out,
                        &mut out_held,
                        &mut fences,
                        conn,
                        session,
                    );
                }
                if request
                    .run_await(race_wait_or_evict(commit_done(session), evict_slot))
                    .await
                    .is_none()
                {
                    if let Some(conn) = transport.as_mut() {
                        return Err(terminate_evicted(conn, &mut out).await);
                    }
                    return Err(Ended::Logged(PgError::fatal(
                        super::catalog::ADMIN_SHUTDOWN,
                        "terminating connection due to administrator command",
                    )));
                }
                drive = Drive::FinishCommit;
            }
            Next::Need(total) => {
                let Some(conn) = transport.as_mut() else {
                    return Err(Ended::Tls("missing transport".to_owned()));
                };
                if slot_is_evicted(evict_slot) {
                    return Err(terminate_evicted(conn, &mut out).await);
                }
                // A read shorter than the room it had took all the client had sent: once that is
                // answered on a plaintext/Unix/SHM transport, skip a redundant `EAGAIN` `try_read`
                // and go straight to sending or racing durability against OS readability. TLS keeps
                // draining because rustls may still hold buffered plaintext past a short read.
                let answered = inbox.is_empty()
                    && !out.is_empty()
                    && last_read_short
                    && (fences.waits.is_empty() || !matches!(conn, PgTransport::Tls(_)));
                if !answered {
                    // Each read takes at least what PostgreSQL's one read takes
                    // (`PQ_RECV_BUFFER_SIZE`), so the frames a client sent together are stepped from
                    // one read, and bytes sent with an encryption request are read with it and refused
                    // FATAL 08P01 whatever the answer (`ProcessStartupPacket`,
                    // src/backend/tcop/backend_startup.c).
                    let len = inbox.wanted(total, PQ_RECV_BUFFER_SIZE);
                    if policy.charge_frames
                        && let Err((charge, refusal)) = charge_inbox(budget, &mut held, len)
                    {
                        let unread = total.saturating_sub(inbox.len());
                        inbox.release();
                        let refused = Refused {
                            charge,
                            unread,
                            refusal,
                        };
                        return Err(
                            refuse_frame(conn, &mut out, &mut fences, session, refused).await
                        );
                    }
                    inbox.make_room(len, total, PQ_RECV_BUFFER_SIZE);
                    let spare_len = inbox.spare().len();
                    match conn.try_read(inbox.spare()) {
                        // The client closed its side: what was answered still leaves, each answer once
                        // the commit it waits on is durable, before this side closes.
                        Ok(Some(0)) => {
                            let partial = !inbox.is_empty();
                            if send(conn, &mut out, &mut fences, session, None)
                                .await
                                .is_ok()
                            {
                                let _ = conn.shutdown(0).await;
                            }
                            return Err(Ended::PeerClosed { partial });
                        }
                        Ok(Some(n)) => {
                            last_read_short = n < spare_len;
                            inbox.filled(n);
                            continue 'session;
                        }
                        Ok(None) => {}
                        Err(error) => {
                            // The alert rustls queued for what it refused goes out before the close.
                            if let PgTransport::Tls(tls) = conn {
                                let _ = tls.flush_tls().await;
                            }
                            return Err(map_tls_err(error));
                        }
                    }
                }
                // What was answered goes out in one write before the session waits, and a session
                // that waits holds no buffer it is not using. When replies are fenced on an
                // in-flight durability flush, race OS socket readiness against earliest fence
                // durability (pure event-driven, zero polling) so incoming pipeline bytes join
                // the same flush wave.
                let mut had_output = !out.is_empty() || request.has_sent();
                if fences.waits.is_empty() {
                    if !out.is_empty() {
                        request
                            .run_await(conn.write(&out))
                            .await
                            .map_err(map_tls_err)?;
                        out.clear();
                        fences.cycle = 0;
                        release_oversized_out(&mut out, &mut out_held, &mut fences);
                    }
                } else {
                    let mut read_more = false;
                    loop {
                        if send_ready(conn, &mut out, &mut fences, session, Some(&mut request))
                            .await?
                        {
                            request.note_sent();
                            had_output = true;
                        }
                        if out.is_empty() {
                            release_oversized_out(&mut out, &mut out_held, &mut fences);
                            break;
                        }
                        let Some(ts) = fences.holding(out.len()) else {
                            break;
                        };
                        let room = if out.len() >= PQ_SEND_BUFFER_SIZE {
                            !policy.charge_frames
                                || charge_out(
                                    budget,
                                    &mut out_held,
                                    out_budget_bytes(&out, &fences),
                                )
                        } else {
                            true
                        };
                        if !room {
                            if send(conn, &mut out, &mut fences, session, Some(&mut request))
                                .await?
                            {
                                request.note_sent();
                                had_output = true;
                            }
                            release_oversized_out(&mut out, &mut out_held, &mut fences);
                            break;
                        }
                        if inbox.is_empty() {
                            inbox.release();
                            drop(held.take());
                        }
                        let mut shm_peek = [0u8; WAKE_PEEK_BYTES];
                        match request
                            .run_await(wait_readable_or_durable(conn, &mut shm_peek, session, ts))
                            .await?
                        {
                            FenceWait::Durable(Ok(())) => {
                                fences.durable(ts);
                            }
                            FenceWait::Durable(Err(error)) => {
                                fences = Fences::default();
                                session
                                    .refuse_held(&mut out, &error)
                                    .map_err(Ended::Unwritable)?;
                            }
                            FenceWait::Eof => {
                                let partial = !inbox.is_empty();
                                if send(conn, &mut out, &mut fences, session, None)
                                    .await
                                    .is_ok()
                                {
                                    let _ = conn.shutdown(0).await;
                                }
                                return Err(Ended::PeerClosed { partial });
                            }
                            FenceWait::Peek(n) => {
                                if inbox.is_empty() && n < WAKE_PEEK_BYTES {
                                    inbox.fill_inline_from(shm_peek.get(..n).unwrap_or_default());
                                    last_read_short = true;
                                } else {
                                    let target = total.max(inbox.len().saturating_add(n));
                                    let len = inbox.wanted(target, PQ_RECV_BUFFER_SIZE);
                                    if policy.charge_frames
                                        && let Err((charge, refusal)) =
                                            charge_inbox(budget, &mut held, len)
                                    {
                                        let unread =
                                            total.saturating_sub(inbox.len().saturating_add(n));
                                        inbox.release();
                                        let refused = Refused {
                                            charge,
                                            unread,
                                            refusal,
                                        };
                                        return Err(refuse_frame(
                                            conn,
                                            &mut out,
                                            &mut fences,
                                            session,
                                            refused,
                                        )
                                        .await);
                                    }
                                    inbox.make_room(len, target, PQ_RECV_BUFFER_SIZE);
                                    inbox.append_bytes(shm_peek.get(..n).unwrap_or_default());
                                    last_read_short = n < WAKE_PEEK_BYTES;
                                }
                                read_more = true;
                                break;
                            }
                            FenceWait::Readable => {
                                let len = inbox.wanted(total, PQ_RECV_BUFFER_SIZE);
                                if policy.charge_frames
                                    && let Err((charge, refusal)) =
                                        charge_inbox(budget, &mut held, len)
                                {
                                    let unread = total.saturating_sub(inbox.len());
                                    inbox.release();
                                    let refused = Refused {
                                        charge,
                                        unread,
                                        refusal,
                                    };
                                    return Err(refuse_frame(
                                        conn,
                                        &mut out,
                                        &mut fences,
                                        session,
                                        refused,
                                    )
                                    .await);
                                }
                                inbox.make_room(len, total, PQ_RECV_BUFFER_SIZE);
                                let spare_len = inbox.spare().len();
                                match conn.try_read(inbox.spare()) {
                                    Ok(Some(0)) => {
                                        let partial = !inbox.is_empty();
                                        if send(conn, &mut out, &mut fences, session, None)
                                            .await
                                            .is_ok()
                                        {
                                            let _ = conn.shutdown(0).await;
                                        }
                                        return Err(Ended::PeerClosed { partial });
                                    }
                                    Ok(Some(n)) => {
                                        last_read_short = n < spare_len;
                                        inbox.filled(n);
                                        read_more = true;
                                        break;
                                    }
                                    Ok(None) => {}
                                    Err(error) => {
                                        if let PgTransport::Tls(tls) = conn {
                                            let _ = tls.flush_tls().await;
                                        }
                                        return Err(map_tls_err(error));
                                    }
                                }
                            }
                        }
                    }
                    if read_more {
                        continue 'session;
                    }
                }
                let whole = turn_completed(inbox.is_empty(), had_output, request.has_sent());
                let can_migrate =
                    inbox.is_empty() && fences.waits.is_empty() && auth_timer.is_none();
                if let Some(leaving) = finish_turn_and_maybe_migrate(
                    whole,
                    total,
                    can_migrate,
                    &mut request,
                    TurnBuffers {
                        inbox: &mut inbox,
                        held: &mut held,
                        out: &mut out,
                        out_held: &mut out_held,
                        fences: &mut fences,
                    },
                    &mut transport,
                    session,
                ) {
                    return Ok(leaving);
                }
                drive = Drive::Await(total);
            }
            Next::StartTls | Next::StartDirectTls => {
                let direct = matches!(effective_next, Next::StartDirectTls);
                let Some(material) = tls_material.as_ref() else {
                    return Err(Ended::Tls(
                        "TLS requested without server credentials".to_owned(),
                    ));
                };
                let Some(PgTransport::Plain(plain)) = transport.take() else {
                    return Err(Ended::Tls(
                        "TLS upgrade requested on an already-encrypted stream".to_owned(),
                    ));
                };
                if !direct {
                    // Bytes sent with an `SSLRequest` came before the handshake, unencrypted, and
                    // may be a man-in-the-middle's: PostgreSQL ends the connection FATAL 08P01
                    // (`src/backend/tcop/backend_startup.c`, `ProcessStartupPacket`). They are
                    // refused before the answer, so nothing is ever handshaken over them.
                    match sent_with_ssl_request(&plain, inbox.unread()) {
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
                                return Err(Ended::Unwritable(unwritable));
                            }
                            let _ = plain.write_all(&out).await;
                            let _ = plain.shutdown(hyper_rt::tcp::Shutdown::Write);
                            return Err(Ended::Logged(error));
                        }
                        Err(error) => return Err(Ended::Socket(error)),
                    }
                    if !out.is_empty() {
                        plain.write_all(&out).await.map_err(Ended::Socket)?;
                        out.clear();
                    }
                }
                let initial = if direct { inbox.take() } else { Vec::new() };
                match race_await_read(
                    AsyncTlsStream::accept(plain, material, &initial, direct),
                    &mut auth_timer,
                    None,
                )
                .await
                {
                    AwaitRead::Io(Ok((tls_stream, trailing))) => {
                        let conn = transport.insert(PgTransport::Tls(Box::new(tls_stream)));
                        let len = inbox.wanted(inbox.len().saturating_add(trailing.len()), 0);
                        if policy.charge_frames
                            && !trailing.is_empty()
                            && let Err((charge, refusal)) = charge_inbox(budget, &mut held, len)
                        {
                            inbox.release();
                            let refused = Refused {
                                charge,
                                unread: 0,
                                refusal,
                            };
                            return Err(refuse_frame(
                                conn,
                                &mut out,
                                &mut fences,
                                session,
                                refused,
                            )
                            .await);
                        }
                        inbox.push(&trailing);
                    }
                    AwaitRead::Io(Err(error)) => return Err(map_tls_err(error)),
                    AwaitRead::AuthTimeout | AwaitRead::Evicted => return Err(Ended::AuthTimeout),
                }
            }
            Next::Cancel { process_id, .. } => return Err(Ended::Cancel { process_id }),
            Next::Close => {
                return Err(match transport.as_mut() {
                    Some(conn) => match send(conn, &mut out, &mut fences, session, None).await {
                        Ok(_) => {
                            let _ = conn.shutdown(PQ_RECV_BUFFER_SIZE).await;
                            Ended::Closed
                        }
                        Err(ended) => ended,
                    },
                    None => Ended::Closed,
                });
            }
            Next::CloseLogged(error) => {
                if let Some(conn) = transport.as_mut() {
                    let _ = send(conn, &mut out, &mut fences, session, None).await;
                    let _ = conn.shutdown(PQ_RECV_BUFFER_SIZE).await;
                }
                return Err(Ended::Logged(error));
            }
        }
    }
}

/// Which entry point drives the session on the next iteration of its event loop.
enum Drive {
    Step,
    /// Waits for the client first, which [`Next::Need`] asked for this many bytes in all.
    Await(usize),
    ResumeWait,
    FinishCommit,
}

/// The bytes a PostgreSQL backend takes from its socket in one read (`PQ_RECV_BUFFER_SIZE`,
/// REL_19_0 src/backend/libpq/pqcomm.c): all it holds of what came with an `SSLRequest`, and the
/// least a session's read here asks for.
const PQ_RECV_BUFFER_SIZE: usize = 8192;

/// The answers a PostgreSQL backend holds before it sends them unasked (`PQ_SEND_BUFFER_SIZE`,
/// REL_19_0 src/backend/libpq/pqcomm.c).
pub(super) const PQ_SEND_BUFFER_SIZE: usize = 8192;

/// Whether the client sent bytes along with its `SSLRequest`: read ahead into `input`, or already
/// waiting in the socket. A client sends nothing more until it reads the request's answer, so a
/// byte there now came with the request; those waiting are taken ([`take_unread`]) up to what
/// PostgreSQL's one read takes (`PQ_RECV_BUFFER_SIZE`).
fn sent_with_ssl_request(plain: &TcpStream, input: &[u8]) -> Result<bool, RtError> {
    let taken = take_unread(plain, PQ_RECV_BUFFER_SIZE)?;
    Ok(!input.is_empty() || taken > 0)
}

/// The most a session takes of what a client sent unread before it closes: the largest window a
/// TCP peer may have in flight without window scaling (RFC 9293 §3.1, the 16-bit Window field).
/// Taken on the shard's reactor without yielding, so a length the client declared (up to a frame's
/// 1 GiB) never sets it (REV-PG-W1B-R3 P2).
const UNREAD_TAKEN_AT_CLOSE: usize = 65_535;

/// Takes up to `limit` bytes (never past [`UNREAD_TAKEN_AT_CLOSE`]) waiting in `socket`
/// without waiting for more: a socket closed with bytes unread sends a reset, not a close (RFC 1122
/// 4.2.2.13), and a client may drop the answer before it reads it. How many it took.
fn take_unread(socket: &impl Socket, limit: usize) -> Result<usize, RtError> {
    let limit = limit.min(UNREAD_TAKEN_AT_CLOSE);
    let mut sent = [0u8; PQ_RECV_BUFFER_SIZE];
    let mut taken = 0usize;
    while taken < limit {
        let room = sent
            .get_mut(..limit.saturating_sub(taken).min(PQ_RECV_BUFFER_SIZE))
            .unwrap_or_default();
        match socket.try_read(room)? {
            Some(read) if read > 0 => taken = taken.saturating_add(read),
            _ => break,
        }
    }
    Ok(taken)
}

/// Charges the `len` bytes `inbox` is about to hold ([`Inbox::wanted`]) before it grows: a charge
/// already that size is kept. `Err` names the charge the budget refused.
fn charge_inbox<'a>(
    budget: &'a Budget,
    held: &mut Option<ShardCharge<'a>>,
    len: usize,
) -> Result<(), (u64, amphora_api::Refusal)> {
    let charge = u64::try_from(len).unwrap_or(u64::MAX);
    if held.as_ref().is_some_and(|c| c.bytes() == charge) {
        return Ok(());
    }
    drop(held.take());
    let taken = budget
        .take_sharded_borrowed(Use::Sessions, charge)
        .map_err(|refusal| (charge, refusal))?;
    *held = Some(taken);
    Ok(())
}

/// A frame the budget refused room for ([`charge_inbox`]): the charge refused, and what the
/// client sent of the frame that was never read.
struct Refused {
    charge: u64,
    unread: usize,
    refusal: amphora_api::Refusal,
}

/// Ends the session on a frame the budget refused room for, FATAL 53200 as PostgreSQL's failed
/// `palloc` is. The answers written before it leave first, each once the commit it waits on is
/// durable ([`send`]), so a refusal never acknowledges a commit early (AC-T1.1.1). What the client
/// sent of the frame is taken before the close ([`take_unread`], bounded there), so the refusal is
/// read rather than lost to a reset.
async fn refuse_frame(
    conn: &mut PgTransport,
    out: &mut Vec<u8>,
    fences: &mut Fences,
    session: &mut Session,
    refused: Refused,
) -> Ended {
    if let Err(ended) = send(conn, out, fences, session, None).await {
        return ended;
    }
    let error = PgError::fatal(SqlState::OUT_OF_MEMORY, "out of memory")
        .with_detail(format!("Failed on request of size {}.", refused.charge));
    if let Err(error) = wire::error_response(out, &error) {
        return Ended::Unwritable(error);
    }
    if let Err(error) = conn.flush(out).await {
        return map_tls_err(error);
    }
    let _ = conn.shutdown(refused.unread.max(PQ_RECV_BUFFER_SIZE)).await;
    Ended::Refused(refused.refusal)
}

/// Charges `bytes` for fenced pipeline replies buffered past `PQ_SEND_BUFFER_SIZE` (`AC-MB.1.1`).
/// Preserves the prior charge if expansion is refused so the caller can drain `out` cleanly.
fn charge_out<'a>(budget: &'a Budget, held: &mut Option<ShardCharge<'a>>, bytes: usize) -> bool {
    if bytes == 0 {
        drop(held.take());
        return true;
    }
    let charge = u64::try_from(bytes).unwrap_or(u64::MAX);
    if held.as_ref().is_some_and(|c| c.bytes() >= charge) {
        return true;
    }
    let prev = held.take();
    let prev_bytes = prev.as_ref().map_or(0, ShardCharge::bytes);
    drop(prev);
    match budget.take_sharded_borrowed(Use::Sessions, charge) {
        Ok(taken) => {
            *held = Some(taken);
            true
        }
        Err(_) => {
            if prev_bytes > 0 {
                *held = budget.take_sharded_borrowed(Use::Sessions, prev_bytes).ok();
            }
            false
        }
    }
}

/// Heap bytes to reserve in `Use::Sessions` for `out` (covering both current allocation and the
/// next doubling step) plus `fences.waits`.
fn out_budget_bytes(out: &Vec<u8>, fences: &Fences) -> usize {
    out.capacity()
        .max(out.len().saturating_mul(2))
        .saturating_add(fences.heap_bytes())
}

/// Releases any oversized output buffer and its `Use::Sessions` charge once `out` drains
/// (`AC-MB.1.2`), keeping parked sessions at zero heap bytes.
fn release_oversized_out(
    out: &mut Vec<u8>,
    out_held: &mut Option<ShardCharge<'_>>,
    fences: &mut Fences,
) {
    if out.is_empty() {
        if out.capacity() > PQ_SEND_BUFFER_SIZE {
            *out = Vec::new();
        }
        if fences.waits.is_empty() && out_held.is_some() {
            fences.waits = VecDeque::new();
        }
        drop(out_held.take());
    }
}

/// Outcome of racing incoming client readability against earliest durability fence completion.
enum FenceWait {
    Durable(Result<(), PgError>),
    Readable,
    Peek(usize),
    Eof,
}

/// Pure event-driven select waking on whichever finishes first: durability of `ts` (via
/// [`Session::poll_durable`]) or incoming bytes on `conn` (via OS readiness / SHM wakeup).
/// Zero timers and zero polling loops.
async fn wait_readable_or_durable(
    conn: &mut PgTransport,
    shm_peek: &mut [u8],
    session: &mut Session,
    ts: DurableFence,
) -> Result<FenceWait, Ended> {
    if let PgTransport::Tls(tls) = conn {
        tls.flush_tls().await.map_err(map_tls_err)?;
    }
    match conn {
        PgTransport::Plain(stream) => {
            let mut ready = std::pin::pin!(stream.readable());
            std::future::poll_fn(|cx| {
                if let Poll::Ready(res) = session.poll_durable(ts, cx) {
                    return Poll::Ready(Ok(FenceWait::Durable(res)));
                }
                match ready.as_mut().poll(cx) {
                    Poll::Ready(Ok(())) => Poll::Ready(Ok(FenceWait::Readable)),
                    Poll::Ready(Err(err)) => Poll::Ready(Err(Ended::Socket(err))),
                    Poll::Pending => Poll::Pending,
                }
            })
            .await
        }
        #[cfg(unix)]
        PgTransport::Unix(local) => {
            let mut ready = std::pin::pin!(local.readable());
            std::future::poll_fn(|cx| {
                if let Poll::Ready(res) = session.poll_durable(ts, cx) {
                    return Poll::Ready(Ok(FenceWait::Durable(res)));
                }
                match ready.as_mut().poll(cx) {
                    Poll::Ready(Ok(())) => Poll::Ready(Ok(FenceWait::Readable)),
                    Poll::Ready(Err(err)) => Poll::Ready(Err(Ended::Socket(err))),
                    Poll::Pending => Poll::Pending,
                }
            })
            .await
        }
        PgTransport::Tls(tls) => {
            let mut ready = std::pin::pin!(tls.stream.readable());
            std::future::poll_fn(|cx| {
                if let Poll::Ready(res) = session.poll_durable(ts, cx) {
                    return Poll::Ready(Ok(FenceWait::Durable(res)));
                }
                match ready.as_mut().poll(cx) {
                    Poll::Ready(Ok(())) => Poll::Ready(Ok(FenceWait::Readable)),
                    Poll::Ready(Err(err)) => Poll::Ready(Err(Ended::Socket(err))),
                    Poll::Pending => Poll::Pending,
                }
            })
            .await
        }
        PgTransport::Shm(shm) => {
            let mut read = std::pin::pin!(shm.read(shm_peek));
            std::future::poll_fn(|cx| {
                if let Poll::Ready(res) = session.poll_durable(ts, cx) {
                    return Poll::Ready(Ok(FenceWait::Durable(res)));
                }
                match read.as_mut().poll(cx) {
                    Poll::Ready(Ok(0)) => Poll::Ready(Ok(FenceWait::Eof)),
                    Poll::Ready(Ok(n)) => Poll::Ready(Ok(FenceWait::Peek(n))),
                    Poll::Ready(Err(err)) => Poll::Ready(Err(Ended::Ring(err))),
                    Poll::Pending => Poll::Pending,
                }
            })
            .await
        }
    }
}

struct TurnBuffers<'a, 'b> {
    inbox: &'a mut Inbox,
    held: &'a mut Option<ShardCharge<'b>>,
    out: &'a mut Vec<u8>,
    out_held: &'a mut Option<ShardCharge<'b>>,
    fences: &'a mut Fences,
}

/// Closes one answered request turn, parks idle session buffers, and returns a [`Leaving`] handoff
/// when the shard's [`SocketPlacement`] wants to migrate this session to a target shard.
fn finish_turn_and_maybe_migrate(
    whole: bool,
    total: usize,
    can_migrate: bool,
    request: &mut Request,
    bufs: TurnBuffers<'_, '_>,
    transport: &mut Option<PgTransport>,
    session: &mut Session,
) -> Option<Leaving> {
    request.over(whole);
    if let Some(conn) = transport.as_mut() {
        park(
            bufs.inbox,
            bufs.held,
            bufs.out,
            bufs.out_held,
            bufs.fences,
            conn,
            session,
        );
    }
    if can_migrate
        && let Some(placement) = request.placement
        && let Some(target) = placement.shed_target()
        && session.can_migrate()
        && let Some(transport) = transport.take()
    {
        return Some(Leaving {
            transport,
            placement,
            target,
            total,
        });
    }
    None
}

/// A session about to wait holds no buffer it is not using (AC-MB.1.2): the receive buffer and
/// its charge go back when no frame is begun, the send buffers when every answer has left, and any
/// spare leased session bytes return to the shared budget.
fn park(
    inbox: &mut Inbox,
    held: &mut Option<ShardCharge<'_>>,
    out: &mut Vec<u8>,
    out_held: &mut Option<ShardCharge<'_>>,
    fences: &mut Fences,
    conn: &mut PgTransport,
    session: &mut Session,
) {
    if inbox.is_empty() {
        inbox.release();
        drop(held.take());
    }
    if out.is_empty() {
        release_oversized_out(out, out_held, fences);
        return_shard_send_buf(std::mem::take(out));
    }
    conn.release();
    session.park();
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
    fence: DurableFence,
}

impl Fences {
    /// The answers of the cycle written up to byte `at` wait on `fence`; any fence from the
    /// cycle's start on is merged into it, waiting on the later of their fences.
    fn wait(&mut self, at: usize, fence: DurableFence) {
        let at = self.cycle.min(at);
        let mut fence = fence;
        while let Some(last) = self.waits.back().filter(|last| last.at >= at) {
            fence = fence.max(last.fence);
            let _ = self.waits.pop_back();
        }
        match self.waits.back() {
            Some(last) if last.fence >= fence => {}
            _ => self.waits.push_back(Fence { at, fence }),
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
        self.waits.front().map_or(len, |entry| entry.at.min(len))
    }

    /// `fence` is durable: the fences waiting on it or on one before it are lifted.
    fn durable(&mut self, fence: DurableFence) {
        while self.waits.front().is_some_and(|entry| entry.fence <= fence) {
            let _ = self.waits.pop_front();
        }
    }

    /// The commit fence the first answer held back waits on.
    fn waiting_on(&self) -> Option<DurableFence> {
        self.waits.front().map(|entry| entry.fence)
    }

    /// The commit fence the first fence waits on, when it holds back any of an output `len` long.
    fn holding(&self, len: usize) -> Option<DurableFence> {
        self.waits
            .front()
            .filter(|entry| entry.at < len)
            .map(|entry| entry.fence)
    }

    /// The output's first `sent` bytes have left.
    fn sent(&mut self, sent: usize) {
        for fence in &mut self.waits {
            fence.at = fence.at.saturating_sub(sent);
        }
        self.cycle = self.cycle.saturating_sub(sent);
    }

    fn heap_bytes(&self) -> usize {
        self.waits
            .capacity()
            .saturating_mul(std::mem::size_of::<Fence>())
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
    mut request: Option<&mut Request>,
) -> Result<bool, Ended> {
    let mut wrote = false;
    loop {
        if send_ready(conn, out, fences, session, request.as_deref_mut()).await? {
            wrote = true;
        }
        // A fence left with nothing after it yet holds back the answers still to come.
        let Some(ts) = fences.waiting_on().filter(|_| !out.is_empty()) else {
            return Ok(wrote);
        };
        let durable = std::future::poll_fn(|cx| session.poll_durable(ts, cx));
        let outcome = match request.as_deref_mut() {
            Some(req) => req.run_await(durable).await,
            None => durable.await,
        };
        match outcome {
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

/// Writes what of `out` may leave now, without waiting on a commit: the fences whose commits are
/// durable already are lifted first, so it goes in one write rather than one a fence. Whether a
/// commit is durable is read first ([`Session::durable`], one atomic load), so the flusher is never
/// asked to wake anyone here, and [`Session::poll_durable`] only confirms it; a commit still in
/// flight, or one whose flush failed, keeps its fence for [`send`], after what may leave has left.
async fn send_ready(
    conn: &mut PgTransport,
    out: &mut Vec<u8>,
    fences: &mut Fences,
    session: &mut Session,
    request: Option<&mut Request>,
) -> Result<bool, Ended> {
    while let Some(ts) = fences
        .holding(out.len())
        .filter(|&ts| session.durable() >= ts)
    {
        let mut now = std::task::Context::from_waker(std::task::Waker::noop());
        match session.poll_durable(ts, &mut now) {
            Poll::Ready(Ok(())) => fences.durable(ts),
            Poll::Ready(Err(_)) | Poll::Pending => break,
        }
    }
    let ready = fences.ready(out.len());
    if ready > 0 {
        let slice = out.get(..ready).unwrap_or_default();
        match request {
            Some(req) => req.run_await(conn.write(slice)).await,
            None => conn.write(slice).await,
        }
        .map_err(map_tls_err)?;
        if ready == out.len() {
            out.clear();
            fences.sent(ready);
            if fences.waits.is_empty() {
                fences.cycle = 0;
            }
        } else {
            out.drain(..ready);
            fences.sent(ready);
        }
        return Ok(true);
    }
    Ok(false)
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

/// `amphora postgres`: the listener on every core until a stop signal. `None` for any other
/// command.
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
    // PostgreSQL's backlog is twice its connections (`src/backend/libpq/pqcomm.c:644`). A shard's
    // task room is every connection the listener keeps open (the live sessions and as many
    // refused ones answering 53300, [`Listener::serve_all`]), since any one shard may be handed
    // all of them, with the accept loop and the signal loop beside them.
    let backlog = u32::try_from(max_connections.saturating_mul(2)).unwrap_or(u32::MAX);
    let tasks = max_connections.saturating_mul(2).saturating_add(2);
    let budget = crate::memory::process();
    let database = Database::open(path, Arc::new(StorageMemory(Arc::clone(&budget))))
        .with_context(|| format!("opening {path}"))?;
    let mut listener = Listener::new(roles, database, budget, max_connections)?;
    if let Some(pg_tls) = tls {
        listener = listener.with_tls(pg_tls);
    }
    let listener = Arc::new(listener);
    let shards = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
    let runtime = Runtime::start(&crate::daemon::runtime_config(shards, tasks)?)?;
    let serving = Arc::clone(&listener).serve_all(&runtime, addr, backlog)?;
    let pg_unix = match flag("--pg-unix-dir") {
        Some(dir) if dir != "off" && dir != "none" => Some(Arc::clone(&listener).serve_unix(
            &runtime,
            Path::new(dir),
            serving.local_addr().port(),
            backlog,
        )?),
        _ => None,
    };
    let pg_shm = match flag("--pg-shm") {
        Some(path) if path != "off" && path != "none" => {
            Some(Arc::clone(&listener).serve_shm(&runtime, Path::new(path))?)
        }
        _ => None,
    };
    // Signals are taken before the listener reports ready, so a supervisor's SIGTERM or SIGHUP
    // sent on the ready line stops or reloads it rather than killing it.
    let lifecycle = Arc::new(crate::lifecycle::Lifecycle::new());
    let signals = crate::lifecycle::subscribe_signals()?;
    let first = *runtime
        .shard_ids()
        .first()
        .ok_or_else(|| anyhow!("the runtime has no shards"))?;
    let stopping = Arc::clone(&lifecycle);
    let reloadable = listener.tls().cloned();
    runtime.spawn_on(first, async move {
        crate::lifecycle::run_signal_loop(signals, stopping, move || match &reloadable {
            Some(tls) => tls.reload(),
            None => Err(anyhow!("amphora postgres has no TLS files to reload")),
        })
        .await;
    })?;
    ready(serving.local_addr());
    lifecycle.wait_for_shutdown();
    drop(pg_shm);
    drop(pg_unix);
    drop(serving);
    runtime.shutdown()?;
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
            fences.wait(at, DurableFence::new(0, ts));
            fences.answered(&out, at);
        }
        fences.wait(out.len(), DurableFence::new(0, 8));
        let cycle = ready.len();
        assert_eq!(fences.ready(out.len()), cycle);
        assert_eq!(fences.waiting_on(), Some(DurableFence::new(0, 7)));
        fences.durable(DurableFence::new(0, 7));
        assert_eq!(fences.ready(out.len()), 2 * cycle);
        fences.durable(DurableFence::new(0, 9));
        assert_eq!(fences.ready(out.len()), out.len());
        assert_eq!(fences.waiting_on(), None);

        let mut fences = Fences::default();
        fences.answered(&ready, 0);
        fences.wait(cycle, DurableFence::new(0, 7));
        assert_eq!(fences.ready(cycle), cycle, "nothing after the fence yet");
        fences.sent(cycle);
        assert_eq!(fences.ready(4), 0, "what came after it waits");
        fences.durable(DurableFence::new(0, 7));
        assert_eq!(fences.ready(4), 4);
    }

    /// T-PG.2.3, AC-MB.1.2 (REV-W4-A1-GEMINI P1 #4: a frame split across reads asked for twice
    /// its room). Do: read 5 bytes of a 14-byte Query into an empty inbox, then ask for the room
    /// toward all 14; read 28 KiB of a 32 KiB frame, then ask toward the rest of it. Expect: one
    /// PostgreSQL read (8192) for the Query, before and after its first bytes; the 32 KiB frame's
    /// own length, before and after its first 28 KiB, never more.
    #[test]
    fn a_frame_split_across_reads_asks_for_no_more_room_than_itself() {
        let mut inbox = Inbox::default();
        let len = inbox.wanted(5, PQ_RECV_BUFFER_SIZE);
        assert_eq!(len, 8192);
        inbox.make_room(len, 5, PQ_RECV_BUFFER_SIZE);
        inbox.spare()[..5].copy_from_slice(&[b'Q', 0, 0, 0, 13]);
        inbox.filled(5);
        assert_eq!(inbox.wanted(14, PQ_RECV_BUFFER_SIZE), 8192);
        inbox.make_room(8192, 14, PQ_RECV_BUFFER_SIZE);
        assert!(inbox.spare().len() >= 9, "room for the rest of the Query");
        assert_eq!(inbox.unread(), &[b'Q', 0, 0, 0, 13]);

        let frame = 32 * 1024 + 5;
        let mut inbox = Inbox::default();
        let len = inbox.wanted(frame, PQ_RECV_BUFFER_SIZE);
        assert_eq!(len, frame);
        inbox.make_room(len, frame, PQ_RECV_BUFFER_SIZE);
        inbox.filled(28 * 1024);
        assert_eq!(inbox.wanted(frame, PQ_RECV_BUFFER_SIZE), frame);
        inbox.make_room(frame, frame, PQ_RECV_BUFFER_SIZE);
        assert_eq!(inbox.spare().len(), frame - 28 * 1024);
    }

    /// T-PG.2.3 (REV-W4-A1-GEMINI P1 #4): an inbox whose unread bytes sit near its end moves them
    /// to the front before the next read, as `pq_recvbuf` does, rather than growing. Do: an 8 KiB
    /// inbox with 100 bytes unread at its last 100, then ask for room toward a 150-byte frame.
    /// Expect: the buffer keeps its 8192 bytes, the 100 unread bytes lead it, and the read has the
    /// rest of the buffer.
    #[test]
    fn unread_bytes_at_the_end_move_to_the_front_rather_than_grow_the_inbox() {
        let mut inbox = Inbox::default();
        inbox.make_room(8192, 8192, PQ_RECV_BUFFER_SIZE);
        for (at, byte) in inbox.spare().iter_mut().enumerate() {
            *byte = u8::try_from(at % 251).unwrap();
        }
        inbox.filled(8192);
        inbox.consume(8092);
        let unread = inbox.unread().to_vec();
        let len = inbox.wanted(150, PQ_RECV_BUFFER_SIZE);
        assert_eq!(len, 8192);
        inbox.make_room(len, 150, PQ_RECV_BUFFER_SIZE);
        assert_eq!(inbox.unread(), &unread[..]);
        assert_eq!(inbox.spare().len(), 8192 - 100);
    }

    /// AC-T1.1.1 (REV-W4-A1-GEMINI P1 #2): a fence holds back nothing until an answer follows it,
    /// so the answers before it leave before its commit is asked about. Do: a cycle, then a fence
    /// on commit 7 at the end of the output; then a held answer after it. Expect: nothing held at
    /// first; commit 7 held once an answer follows it.
    #[test]
    fn a_fence_with_nothing_after_it_holds_nothing_back() {
        let ready = message(b'Z', b"I");
        let mut fences = Fences::default();
        fences.answered(&ready, 0);
        fences.wait(ready.len(), DurableFence::new(0, 7));
        assert_eq!(fences.holding(ready.len()), None);
        assert_eq!(fences.ready(ready.len()), ready.len());
        assert_eq!(
            fences.holding(2 * ready.len()),
            Some(DurableFence::new(0, 7))
        );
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
        fences.wait(sync, DurableFence::new(0, 7));
        fences.answered(&out, sync);
        assert_eq!(fences.ready(out.len()), first);
        fences.durable(DurableFence::new(0, 7));
        assert_eq!(fences.ready(out.len()), out.len());
        fences.sent(out.len());
        fences.wait(0, DurableFence::new(0, 9));
        assert_eq!(
            fences.ready(4),
            0,
            "the next cycle starts past the last ReadyForQuery"
        );
    }

    /// V2-#11 regression: real `postgres/listener.rs::Fences` paired with versioned `Executor`
    /// holds pending wire reply bytes on gen-1 and releases 100% of them cleanly across
    /// `Storage::install_snapshot()` with equal `schema_cookie` and strictly lower clock.
    #[test]
    fn fences_and_executor_release_held_reply_across_equal_cookie_lower_clock_snapshot_swap() {
        use crate::postgres::session::Statements;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::{Context, Poll, Wake, Waker};

        struct WakeFlag(AtomicBool);
        impl Wake for WakeFlag {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let make_pg_snap = |name: &str, val: &str| -> (Vec<u8>, u32) {
            let io: Arc<dyn amphora_engine::IO> =
                Arc::new(amphora_engine::PlatformIO::new().unwrap());
            let opts =
                amphora_engine::OpenOptions::new(Arc::new(amphora_engine::PostgresDialect::new()))
                    .db_opts(amphora_engine::DatabaseOpts::new())
                    .with_versioned_storage();
            let db =
                amphora_engine::Database::open(io, dir.path().join(name).to_str().unwrap(), opts)
                    .unwrap();
            let c = db.connect(amphora_engine::ConnectOpts::new()).unwrap();
            c.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            c.execute(format!("INSERT INTO kv VALUES (1, '{val}')"))
                .unwrap();
            let st = c.versioned_storage().unwrap();
            let cookie = st.schema_cookie();
            let mut out = Vec::new();
            st.write_snapshot(&mut out).unwrap();
            (out, cookie)
        };
        let (snap1, c1) = make_pg_snap("pg1.db", "gen1-fences");
        let (snap2, c2) = make_pg_snap("pg2.db", "gen2-fences");
        assert_eq!(c1, c2);

        let io: Arc<dyn amphora_engine::IO> = Arc::new(amphora_engine::PlatformIO::new().unwrap());
        let opts =
            amphora_engine::OpenOptions::new(Arc::new(amphora_engine::PostgresDialect::new()))
                .db_opts(amphora_engine::DatabaseOpts::new())
                .with_versioned_storage();
        let db = amphora_engine::Database::open(
            io,
            dir.path().join("live_pg.db").to_str().unwrap(),
            opts,
        )
        .unwrap();
        let conn = db.connect(amphora_engine::ConnectOpts::new()).unwrap();
        let storage = conn.versioned_storage().unwrap();
        storage.install_snapshot(&snap1[..], None, None).unwrap();

        let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let mut exec = Executor::new(
            Arc::clone(&conn),
            "ada",
            zone,
            Box::new(crate::postgres::execute::system_clock),
        );

        let writer = db.connect(amphora_engine::ConnectOpts::new()).unwrap();
        writer.set_versioned_deferred_sync(true);
        for i in 2..=60 {
            writer
                .execute(format!("INSERT INTO kv VALUES ({i}, 'p-{i}')"))
                .unwrap();
        }
        let high_fence = writer.last_versioned_commit_fence();
        assert_eq!(high_fence.gen_id, 1);
        assert!(high_fence.ts >= 50);

        let mut out = Vec::new();
        let mut fences = Fences::default();
        conn.set_versioned_deferred_sync(true);
        let mark = exec.mark();
        let at = out.len();
        exec.simple_query("INSERT INTO kv VALUES (61, 'held-pg')", &mut out)
            .unwrap();
        let held = exec
            .fence(mark)
            .expect("deferred PG write on gen-1 must fence PG reply");
        assert!(held > high_fence);
        fences.wait(at, held);
        fences.answered(&out, at);
        assert_eq!(
            fences.ready(out.len()),
            0,
            "Fences must hold back PG wire reply bytes until durable"
        );
        assert_eq!(fences.waiting_on(), Some(held));

        let flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&flag));
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(exec.poll_durable(held, &mut cx), Poll::Pending));

        let (gen2, _) = storage.install_snapshot(&snap2[..], None, None).unwrap();
        assert_eq!(gen2, 2);
        assert!(storage.durable_fence().ts < high_fence.ts);
        assert!(flag.0.load(Ordering::SeqCst));
        assert!(matches!(
            exec.poll_durable(held, &mut cx),
            Poll::Ready(Ok(()))
        ));

        fences.durable(exec.durable());
        assert_eq!(
            fences.ready(out.len()),
            out.len(),
            "Fences must release 100% of held PG wire bytes after gen-2 swap"
        );
        assert_eq!(fences.waiting_on(), None);

        out.clear();
        exec.simple_query("SELECT v FROM kv WHERE k = 1", &mut out)
            .unwrap();
        assert!(
            out.windows(b"gen2-fences".len())
                .any(|w| w == b"gen2-fences"),
            "next PG query after equal-cookie swap must return gen2-fences"
        );
    }

    mod card1_pipeline_tests {
        use super::*;
        use crate::memory::{Budget, Reading, Readings};
        use crate::postgres::extended::{Message as ExtMessage, Paired};
        use crate::postgres::session::{Copy, Flow, Role, Statements, TxStatus, WaitLimits};
        use hyper_rt::RuntimeConfig;
        use std::io::ErrorKind;
        use std::net::TcpStream as StdTcpStream;
        use std::sync::{Condvar, Mutex};
        use std::task::{Context, Poll, Waker};
        use std::time::Instant;

        fn push_cmd_complete(out: &mut Vec<u8>, tag: &str) {
            let mut body = tag.as_bytes().to_vec();
            body.push(0);
            out.extend_from_slice(&message(b'C', &body));
        }

        fn b64_encode(input: &[u8]) -> String {
            const TABLE: &[u8; 64] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            let mut out = String::new();
            for chunk in input.chunks(3) {
                let b0 = u32::from(chunk[0]);
                let b1 = if chunk.len() > 1 {
                    u32::from(chunk[1])
                } else {
                    0
                };
                let b2 = if chunk.len() > 2 {
                    u32::from(chunk[2])
                } else {
                    0
                };
                let n = (b0 << 16) | (b1 << 8) | b2;
                out.push(char::from(TABLE[((n >> 18) & 63) as usize]));
                out.push(char::from(TABLE[((n >> 12) & 63) as usize]));
                if chunk.len() > 1 {
                    out.push(char::from(TABLE[((n >> 6) & 63) as usize]));
                } else {
                    out.push('=');
                }
                if chunk.len() > 2 {
                    out.push(char::from(TABLE[(n & 63) as usize]));
                } else {
                    out.push('=');
                }
            }
            out
        }

        fn b64_decode(input: &str) -> Vec<u8> {
            fn val(b: u8) -> u8 {
                match b {
                    b'A'..=b'Z' => b - b'A',
                    b'a'..=b'z' => b - b'a' + 26,
                    b'0'..=b'9' => b - b'0' + 52,
                    b'+' => 62,
                    b'/' => 63,
                    _ => 0,
                }
            }
            let mut out = Vec::new();
            for chunk in input.as_bytes().chunks(4) {
                let n = (u32::from(val(chunk[0])) << 18)
                    | (u32::from(val(chunk[1])) << 12)
                    | (u32::from(val(chunk[2])) << 6)
                    | u32::from(val(chunk[3]));
                out.push(((n >> 16) & 0xff) as u8);
                if chunk[2] != b'=' {
                    out.push(((n >> 8) & 0xff) as u8);
                }
                if chunk[3] != b'=' {
                    out.push((n & 0xff) as u8);
                }
            }
            out
        }

        fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
            let mut block = salt.to_vec();
            block.extend_from_slice(&1u32.to_be_bytes());
            let mut u = hmac_sha256(password, &block);
            let mut out = u;
            for _ in 1..iterations {
                u = hmac_sha256(password, &u);
                for (o, x) in out.iter_mut().zip(u) {
                    *o ^= x;
                }
            }
            out
        }

        struct FixedLimit(u64);
        impl Readings for FixedLimit {
            fn read(&self) -> Reading {
                Reading {
                    limit: Some(self.0),
                    resident: None,
                }
            }
        }

        fn test_runtime_config() -> RuntimeConfig {
            RuntimeConfig {
                shards: 1,
                tasks_per_shard: 64,
                timers_per_shard: 64,
                interests_per_shard: 64,
                ring_entries: 64,
                step_budget_ns: 1_000_000_000,
                timer_tick_ns: 100_000,
                batch: 64,
                pin: false,
                cores: Vec::new(),
                page_bytes: 4096,
                spin_ns: 0,
                wake_tracking: None,
                latency_objective_ns: None,
            }
        }

        struct StubControl {
            executed: AtomicU64,
            durable: AtomicU64,
            failed: std::sync::atomic::AtomicBool,
            wakers: Mutex<Vec<Waker>>,
            exec_mu: Mutex<u64>,
            exec_cv: Condvar,
        }

        impl StubControl {
            fn new() -> Arc<Self> {
                Arc::new(Self {
                    executed: AtomicU64::new(0),
                    durable: AtomicU64::new(0),
                    failed: std::sync::atomic::AtomicBool::new(false),
                    wakers: Mutex::new(Vec::new()),
                    exec_mu: Mutex::new(0),
                    exec_cv: Condvar::new(),
                })
            }

            fn record_executed(&self) -> u64 {
                let n = self.executed.fetch_add(1, Ordering::SeqCst) + 1;
                let mut g = self.exec_mu.lock().unwrap();
                *g = n;
                self.exec_cv.notify_all();
                n
            }

            fn wait_executed(&self, target: u64, timeout: Duration) -> u64 {
                let deadline = Instant::now() + timeout;
                let mut g = self.exec_mu.lock().unwrap();
                while *g < target {
                    let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                        break;
                    };
                    let (next, res) = self.exec_cv.wait_timeout(g, rem).unwrap();
                    g = next;
                    if res.timed_out() {
                        break;
                    }
                }
                *g
            }

            fn release_durable(&self, up_to: u64) {
                self.durable.fetch_max(up_to, Ordering::SeqCst);
                let wakers = std::mem::take(&mut *self.wakers.lock().unwrap());
                for w in wakers {
                    w.wake();
                }
            }

            fn fail_flush(&self) {
                self.failed.store(true, Ordering::SeqCst);
                let wakers = std::mem::take(&mut *self.wakers.lock().unwrap());
                for w in wakers {
                    w.wake();
                }
            }
        }

        struct FencedStub {
            ctrl: Arc<StubControl>,
            last_fence: u64,
        }

        impl Statements for FencedStub {
            fn simple_query(&mut self, sql: &str, out: &mut Vec<u8>) -> Result<Flow, PgError> {
                if sql.starts_with("READ") {
                    push_cmd_complete(out, "READ 1");
                    return Ok(Flow::Done);
                }
                let seq = self.ctrl.record_executed();
                self.last_fence = seq;
                // ~160-byte reply matching pgbench -N transaction reply size so 52+ writes > 8 KiB.
                let tag = format!("WRITE {seq:04} {:0>135}", 0);
                push_cmd_complete(out, &tag);
                Ok(Flow::Done)
            }

            fn extended(
                &mut self,
                _msg: ExtMessage<'_>,
                _out: &mut Vec<u8>,
            ) -> Result<Flow, PgError> {
                Ok(Flow::Done)
            }

            fn bind_execute(
                &mut self,
                _paired: Paired<'_>,
                _out: &mut Vec<u8>,
            ) -> Result<Option<Flow>, PgError> {
                Ok(None)
            }

            fn copy(&mut self, _copy: Copy<'_>, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
                Ok(Flow::Done)
            }

            fn flush(&mut self, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
                Ok(Flow::Done)
            }

            fn sync(&mut self, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
                Ok(Flow::Done)
            }

            fn status(&self) -> TxStatus {
                TxStatus::Idle
            }

            fn wait_limits(&self) -> WaitLimits {
                WaitLimits {
                    deadlock: Duration::from_secs(1),
                    lock: None,
                }
            }

            fn poll_wait(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
                Poll::Ready(())
            }

            fn check_deadlock(&mut self) -> bool {
                false
            }

            fn lock_timed_out(&mut self) {}

            fn resume(&mut self, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
                Ok(Flow::Done)
            }

            fn poll_commit(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
                Poll::Ready(())
            }

            fn finish_commit(&mut self, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
                Ok(Flow::Done)
            }

            fn refuse(&mut self, error: &PgError, out: &mut Vec<u8>) -> Result<(), PgError> {
                wire::error_response(out, error)
            }

            fn mark(&self) -> DurableFence {
                DurableFence::new(0, self.last_fence)
            }

            fn fence(&self, mark: DurableFence) -> Option<DurableFence> {
                (self.last_fence > mark.ts).then(|| DurableFence::new(0, self.last_fence))
            }

            fn durable(&self) -> DurableFence {
                DurableFence::new(0, self.ctrl.durable.load(Ordering::SeqCst))
            }

            fn poll_durable(
                &mut self,
                fence: DurableFence,
                cx: &mut Context<'_>,
            ) -> Poll<Result<(), PgError>> {
                if self.ctrl.failed.load(Ordering::SeqCst) {
                    return Poll::Ready(Err(PgError::error(
                        SqlState::IO_ERROR,
                        "injected durability flush failure",
                    )));
                }
                if self.ctrl.durable.load(Ordering::SeqCst) >= fence.ts {
                    return Poll::Ready(Ok(()));
                }
                self.ctrl.wakers.lock().unwrap().push(cx.waker().clone());
                if self.ctrl.failed.load(Ordering::SeqCst) {
                    return Poll::Ready(Err(PgError::error(
                        SqlState::IO_ERROR,
                        "injected durability flush failure",
                    )));
                }
                if self.ctrl.durable.load(Ordering::SeqCst) >= fence.ts {
                    return Poll::Ready(Ok(()));
                }
                Poll::Pending
            }
        }

        fn scram_roles_and_secret() -> Arc<StoredRoles> {
            let salt = [0x42u8; 16];
            let secret = ScramSecret::derive(b"secret", &salt, 4096).unwrap();
            let mut map = BTreeMap::new();
            map.insert(
                "ada".to_owned(),
                Role {
                    secret,
                    superuser: true,
                },
            );
            Arc::new(StoredRoles(map))
        }

        fn auth_client(addr: SocketAddr) -> StdTcpStream {
            let mut stream = StdTcpStream::connect(addr).unwrap();
            stream.set_nodelay(true).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(5)))
                .unwrap();

            let mut body = Vec::new();
            body.extend_from_slice(&196_608u32.to_be_bytes());
            body.extend_from_slice(b"user\0ada\0database\0ada\0\0");
            let mut startup = Vec::new();
            startup.extend_from_slice(&u32::try_from(body.len() + 4).unwrap().to_be_bytes());
            startup.extend_from_slice(&body);
            stream.write_all(&startup).unwrap();

            let (tag, payload) = recv_msg(&mut stream);
            assert_eq!(tag, b'R');
            assert_eq!(&payload[..4], &10u32.to_be_bytes());

            let nonce = "card1clientnonce";
            let bare = format!("n=ada,r={nonce}");
            let first_msg = format!("n,,{bare}");
            let mut init = Vec::new();
            init.extend_from_slice(b"SCRAM-SHA-256\0");
            init.extend_from_slice(&i32::try_from(first_msg.len()).unwrap().to_be_bytes());
            init.extend_from_slice(first_msg.as_bytes());
            stream.write_all(&message(b'p', &init)).unwrap();

            let (tag, payload) = recv_msg(&mut stream);
            assert_eq!(tag, b'R');
            assert_eq!(&payload[..4], &11u32.to_be_bytes());
            let server_first = std::str::from_utf8(&payload[4..]).unwrap();
            let server_nonce = server_first
                .split(',')
                .find_map(|p| p.strip_prefix("r="))
                .unwrap();
            let salt_b64 = server_first
                .split(',')
                .find_map(|p| p.strip_prefix("s="))
                .unwrap();
            let iters: u32 = server_first
                .split(',')
                .find_map(|p| p.strip_prefix("i="))
                .unwrap()
                .parse()
                .unwrap();
            let salted = pbkdf2_sha256(b"secret", &b64_decode(salt_b64), iters);
            let without_proof = format!("c=biws,r={server_nonce}");
            let auth_msg = format!("{bare},{server_first},{without_proof}");
            let client_key = hmac_sha256(&salted, b"Client Key");
            let stored_key: [u8; 32] = Sha256::digest(client_key).into();
            let client_sig = hmac_sha256(&stored_key, auth_msg.as_bytes());
            let mut proof = [0u8; 32];
            for i in 0..32 {
                proof[i] = client_key[i] ^ client_sig[i];
            }
            let proof_b64 = b64_encode(&proof);
            let final_msg = format!("{without_proof},p={proof_b64}");
            stream
                .write_all(&message(b'p', final_msg.as_bytes()))
                .unwrap();

            loop {
                let (tag, _) = recv_msg(&mut stream);
                if tag == b'Z' {
                    break;
                }
            }
            stream
        }

        fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
            let mut block = [0u8; 64];
            if key.len() > 64 {
                let hashed: [u8; 32] = Sha256::digest(key).into();
                block[..32].copy_from_slice(&hashed);
            } else {
                block[..key.len()].copy_from_slice(key);
            }
            let mut ipad = [0x36u8; 64];
            let mut opad = [0x5cu8; 64];
            for i in 0..64 {
                ipad[i] ^= block[i];
                opad[i] ^= block[i];
            }
            let mut inner = Sha256::new();
            inner.update(ipad);
            inner.update(data);
            let inner_hash: [u8; 32] = inner.finalize().into();
            let mut outer = Sha256::new();
            outer.update(opad);
            outer.update(inner_hash);
            outer.finalize().into()
        }

        fn recv_msg(stream: &mut StdTcpStream) -> (u8, Vec<u8>) {
            let mut hdr = [0u8; 5];
            stream.read_exact(&mut hdr).unwrap();
            let len =
                usize::try_from(u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]])).unwrap() - 4;
            let mut body = vec![0u8; len];
            stream.read_exact(&mut body).unwrap();
            (hdr[0], body)
        }

        fn query_msg(sql: &str) -> Vec<u8> {
            let mut body = sql.as_bytes().to_vec();
            body.push(0);
            message(b'Q', &body)
        }

        fn spawn_stub_server(ctrl: Arc<StubControl>, budget: Arc<Budget>) -> (Runtime, SocketAddr) {
            let roles = scram_roles_and_secret();
            let runtime = Runtime::start(&test_runtime_config()).unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            let shard = runtime.shard_ids()[0];
            runtime
                .spawn_on(shard, async move {
                    let bind_addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
                    let tcp = TcpListener::bind(bind_addr, 16).unwrap();
                    let addr = tcp.local_addr().unwrap();
                    tx.send(addr).unwrap();
                    let stream = tcp.accept().await.unwrap();
                    let ctrl_open = Arc::clone(&ctrl);
                    let session = Session::new(
                        Config {
                            tls: None,
                            time_zone: "UTC".to_owned(),
                            mock_nonce: [7u8; 32],
                        },
                        Seed {
                            process_id: 42,
                            cancel_key: [3u8; 32],
                            scram_nonce: [5u8; scram::RAW_NONCE_LEN],
                        },
                    )
                    .with_database(Box::new(move |_| {
                        Ok(Box::new(FencedStub {
                            ctrl: ctrl_open,
                            last_fence: 0,
                        }))
                    }));
                    let conn = PgConnection {
                        session,
                        roles,
                        budget,
                        policy: PgSessionPolicy {
                            charge_frames: true,
                            require_tls: false,
                            auth_deadline: None,
                        },
                        tls_material: None,
                        peer: None,
                        evict_slot: None,
                        _admitted: None,
                    };
                    hyper_rt::futures::spawn_detached(async move {
                        serve_pg_session(PgTransport::Plain(stream), conn).await;
                    })
                    .unwrap();
                })
                .unwrap();
            let addr = rx.recv_timeout(Duration::from_secs(5)).unwrap();
            (runtime, addr)
        }

        /// Card 1 red-first: pipelining > PQ_SEND_BUFFER_SIZE (8 KiB) of fenced writes while
        /// durability flush is held MUST keep reading and staging subsequent pipelined commits
        /// without blocking, emit ZERO bytes before durability, charge buffered output to
        /// `Use::Sessions`, and deliver every reply in exact wire order once durable.
        #[test]
        fn fenced_pipeline_past_send_buffer_keeps_reading_and_emits_zero_bytes_until_durable() {
            let ctrl = StubControl::new();
            let budget = Budget::new(Box::new(FixedLimit(64 * 1024 * 1024)));
            let (runtime, addr) = spawn_stub_server(Arc::clone(&ctrl), Arc::clone(&budget));
            let mut client = auth_client(addr);

            // Batch 1: 70 writes (~11.6 KiB replies > 8 KiB PQ_SEND_BUFFER_SIZE).
            let mut batch1 = Vec::new();
            for i in 1..=70 {
                batch1.extend_from_slice(&query_msg(&format!("WRITE {i}")));
            }
            client.write_all(&batch1).unwrap();
            assert_eq!(
                ctrl.wait_executed(70, Duration::from_secs(2)),
                70,
                "server must execute all 70 writes past 8 KiB without blocking on flush"
            );

            // Batch 2 arrives separately while the flush is still in flight (pure event-driven race).
            let mut batch2 = Vec::new();
            for i in 71..=100 {
                batch2.extend_from_slice(&query_msg(&format!("WRITE {i}")));
            }
            client.write_all(&batch2).unwrap();
            assert_eq!(
                ctrl.wait_executed(100, Duration::from_secs(2)),
                100,
                "server must wake on incoming pipeline bytes while awaiting durability flush"
            );

            // Critical durability invariant: ZERO bytes emitted before durability!
            client.set_nonblocking(true).unwrap();
            let mut probe = [0u8; 16];
            let err = client
                .read(&mut probe)
                .expect_err("zero bytes may leave before durability flush completes");
            assert_eq!(err.kind(), ErrorKind::WouldBlock);
            client.set_nonblocking(false).unwrap();

            // AC-MB.1.1: buffered fenced replies past 8 KiB must be charged to Use::Sessions.
            assert!(
                budget.held(Use::Sessions) >= 16_000,
                "expected fenced pipeline output charged to Use::Sessions, got {}",
                budget.held(Use::Sessions)
            );

            // Release durability and verify all 100 replies arrive in exact wire order.
            ctrl.release_durable(100);
            for seq in 1..=100u64 {
                let (tag, body) = recv_msg(&mut client);
                assert_eq!(tag, b'C');
                let text = std::str::from_utf8(&body[..body.len() - 1]).unwrap();
                assert!(
                    text.starts_with(&format!("WRITE {seq:04} ")),
                    "out-of-order reply at {seq}: {text}"
                );
                let (rfq, rfq_body) = recv_msg(&mut client);
                assert_eq!(rfq, b'Z');
                assert_eq!(rfq_body, b"I");
            }

            // AC-MB.1.2: once drained and parked, session releases oversized output buffer & charge.
            let deadline = Instant::now() + Duration::from_secs(2);
            while budget.held(Use::Sessions) != 0 && Instant::now() < deadline {
                std::thread::yield_now();
            }
            assert_eq!(
                budget.held(Use::Sessions),
                0,
                "parked session must release pipeline output charge"
            );

            drop(client);
            runtime.shutdown().unwrap();
        }

        /// Card 1 backpressure: under a tight memory budget, buffered fenced replies wait on the
        /// in-flight flush instead of fatally killing the session with 53200 OOM.
        #[test]
        fn fenced_pipeline_under_tight_budget_waits_for_flush_instead_of_oom() {
            let ctrl = StubControl::new();
            // Room for 8 KiB inbox + ~24 KiB output, far smaller than 300 writes (~50 KiB).
            let budget = Budget::new(Box::new(FixedLimit(36 * 1024)));
            let (runtime, addr) = spawn_stub_server(Arc::clone(&ctrl), Arc::clone(&budget));
            let mut client = auth_client(addr);

            let mut all = Vec::new();
            for i in 1..=300 {
                all.extend_from_slice(&query_msg(&format!("WRITE {i}")));
            }
            let writer_stream = client.try_clone().unwrap();
            let writer = std::thread::spawn(move || {
                let mut s = writer_stream;
                s.write_all(&all).unwrap();
            });

            // Wait until at least one wave (> 49 writes) is staged, then release durability in waves.
            assert!(
                ctrl.wait_executed(50, Duration::from_secs(2)) >= 50,
                "tight budget should still stage a wave before backpressure"
            );
            ctrl.release_durable(300);
            writer.join().unwrap();

            for seq in 1..=300u64 {
                let (tag, body) = recv_msg(&mut client);
                assert_eq!(tag, b'C', "must not OOM-abort under tight budget at {seq}");
                let text = std::str::from_utf8(&body[..body.len() - 1]).unwrap();
                assert!(text.starts_with(&format!("WRITE {seq:04} ")));
                let (rfq, rfq_body) = recv_msg(&mut client);
                assert_eq!(rfq, b'Z');
                assert_eq!(rfq_body, b"I");
            }
            drop(client);
            runtime.shutdown().unwrap();
        }

        /// Card 1 durability + failure: an unfenced read before > 8 KiB of fenced writes flushes
        /// immediately, zero fenced bytes leave before durability, and a flush error refuses all
        /// held writes with 58030 without acknowledging any.
        #[test]
        fn fenced_pipeline_past_send_buffer_flushes_unfenced_prefix_and_refuses_on_flush_error() {
            let ctrl = StubControl::new();
            let budget = Budget::new(Box::new(FixedLimit(64 * 1024 * 1024)));
            let (runtime, addr) = spawn_stub_server(Arc::clone(&ctrl), Arc::clone(&budget));
            let mut client = auth_client(addr);

            let mut wire_bytes = query_msg("READ");
            for i in 1..=80 {
                wire_bytes.extend_from_slice(&query_msg(&format!("WRITE {i}")));
            }
            client.write_all(&wire_bytes).unwrap();

            // The unfenced READ prefix leaves immediately even while all 80 writes wait on flush.
            let (tag, body) = recv_msg(&mut client);
            assert_eq!(tag, b'C');
            assert_eq!(&body, b"READ 1\0");
            let (rfq, rfq_body) = recv_msg(&mut client);
            assert_eq!(rfq, b'Z');
            assert_eq!(rfq_body, b"I");

            // All 80 writes execute without blocking on the 8 KiB boundary.
            assert_eq!(ctrl.wait_executed(80, Duration::from_secs(2)), 80);

            // Zero bytes of the 80 fenced writes have left.
            client.set_nonblocking(true).unwrap();
            let mut probe = [0u8; 16];
            let err = client
                .read(&mut probe)
                .expect_err("zero fenced bytes may leave before flush");
            assert_eq!(err.kind(), ErrorKind::WouldBlock);
            client.set_nonblocking(false).unwrap();

            // Inject flush failure -> ErrorResponse 58030 and zero acknowledged WRITE CommandCompletes.
            ctrl.fail_flush();
            let mut saw_error = false;
            let mut rfq_count = 0usize;
            while rfq_count < 80 {
                let (tag, body) = recv_msg(&mut client);
                assert_ne!(
                    tag, b'C',
                    "failed flush must never emit CommandComplete for a fenced write"
                );
                if tag == b'E' {
                    assert!(
                        body.windows(b"58030".len()).any(|w| w == b"58030"),
                        "expected SQLSTATE 58030 in ErrorResponse"
                    );
                    saw_error = true;
                } else if tag == b'Z' {
                    rfq_count += 1;
                }
            }
            assert!(saw_error, "expected 58030 ErrorResponse on flush failure");

            drop(client);
            runtime.shutdown().unwrap();
        }

        /// REV-L121-L124 P4: turn completion is decided once without `had_sent` override
        /// divergence between buffered vs already-flushed partial-input turns, and `Request`
        /// pauses active `work_ns` accounting across `Poll::Pending` await suspensions (blocked
        /// writes and sibling session execution).
        #[test]
        fn request_turn_completion_and_per_poll_work_ns_accounting() {
            // 1. Partial input (`inbox_empty == false`) must classify identically as incomplete
            // regardless of whether output is still buffered or was already flushed mid-turn.
            assert!(!turn_completed(false, true, false));
            assert!(!turn_completed(false, false, true));
            assert!(!turn_completed(false, true, true));
            assert!(!turn_completed(false, false, false));

            // Complete input (`inbox_empty == true`) with buffered or already-flushed output.
            assert!(!turn_completed(true, false, false));
            assert!(turn_completed(true, true, false));
            assert!(turn_completed(true, false, true));
            assert!(turn_completed(true, true, true));

            // `Request::finish_at` must honor the caller's `completed == false` even when
            // `note_sent()` fired mid-turn (no hidden `had_sent` override).
            let mut req = Request::new(None);
            req.active = true;
            req.poll_start_ns = Some(1_000);
            req.queue_ns = 250;
            req.note_sent();
            assert_eq!(req.finish_at(false, 2_500), None);
            assert!(!req.has_sent(), "finish_at must clear sent flag");
            assert!(!req.active, "finish_at must close active turn");

            // Exact per-poll accumulation across suspension gaps: work_ns sums only the active
            // stretches `[1_000..1_400]` + `[50_000..50_300]` = `700 ns`, excluding the 48_600 ns
            // suspended gap (e.g. blocked `conn.write` await or sibling session execution).
            let mut req = Request::new(None);
            req.active = true;
            req.queue_ns = 120;
            req.poll_start_ns = Some(1_000);
            req.pause_at(1_400);
            assert_eq!(req.poll_start_ns, None);
            req.poll_start_ns = Some(50_000);
            req.note_sent();
            let sample = req.finish_at(turn_completed(true, false, req.has_sent()), 50_300);
            assert_eq!(
                sample,
                Some((Duration::from_nanos(700), Duration::from_nanos(120)))
            );

            // `Request::run_await_with_clock` pauses on `Poll::Pending` and resumes on re-poll
            // without counting time elapsed while suspended (deterministic fake clock).
            struct YieldOnce {
                yielded: bool,
                clock: std::rc::Rc<std::cell::Cell<u64>>,
            }
            impl Future for YieldOnce {
                type Output = usize;
                fn poll(
                    mut self: std::pin::Pin<&mut Self>,
                    _cx: &mut std::task::Context<'_>,
                ) -> Poll<Self::Output> {
                    if !self.yielded {
                        self.yielded = true;
                        // Active work before yielding: 300 ns.
                        self.clock.set(self.clock.get() + 300);
                        Poll::Pending
                    } else {
                        // Active work on resume: 500 ns.
                        self.clock.set(self.clock.get() + 500);
                        Poll::Ready(42)
                    }
                }
            }
            let fake_ns = std::rc::Rc::new(std::cell::Cell::new(10_000u64));
            let mut req = Request::new(None);
            req.active = true;
            req.queue_ns = 90;
            req.poll_start_ns = Some(fake_ns.get());
            let clock_for_poll = std::rc::Rc::clone(&fake_ns);
            {
                let mut fut = std::pin::pin!(req.run_await_with_clock(
                    YieldOnce {
                        yielded: false,
                        clock: std::rc::Rc::clone(&fake_ns),
                    },
                    move || clock_for_poll.get(),
                ));
                let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                assert_eq!(fut.as_mut().poll(&mut cx), Poll::Pending);
                // Simulate 50 ms of blocked socket write / sibling session execution while suspended.
                fake_ns.set(fake_ns.get() + 50_000_000);
                assert_eq!(fut.as_mut().poll(&mut cx), Poll::Ready(42));
            }
            let sample = req.finish_at(true, fake_ns.get());
            assert_eq!(
                sample,
                Some((Duration::from_nanos(800), Duration::from_nanos(90))),
                "work_ns must equal exact active stretches (300 + 500 ns), excluding 50 ms suspension"
            );
        }

        /// REV-L121-L124 P4 integration: partial trailing frontend message after both a small
        /// buffered reply and a >8 KiB mid-turn flushed reply delivers complete responses cleanly
        /// once the trailing message finishes.
        #[test]
        fn partial_trailing_input_matches_for_buffered_and_mid_turn_flushed_replies() {
            let ctrl = StubControl::new();
            let budget = Budget::new(Box::new(FixedLimit(64 * 1024 * 1024)));
            let (runtime, addr) = spawn_stub_server(Arc::clone(&ctrl), Arc::clone(&budget));
            let mut client = auth_client(addr);

            // Case 1: small buffered reply + partial next Query frame (3 bytes of header).
            let mut batch1 = query_msg("READ");
            let next1 = query_msg("READ");
            batch1.extend_from_slice(&next1[..3]);
            client.write_all(&batch1).unwrap();
            let (tag, body) = recv_msg(&mut client);
            assert_eq!(tag, b'C');
            assert_eq!(&body, b"READ 1\0");
            assert_eq!(recv_msg(&mut client).0, b'Z');
            client.write_all(&next1[3..]).unwrap();
            let (tag, body) = recv_msg(&mut client);
            assert_eq!(tag, b'C');
            assert_eq!(&body, b"READ 1\0");
            assert_eq!(recv_msg(&mut client).0, b'Z');

            // Case 2: >PQ_SEND_BUFFER_SIZE (8 KiB) unfenced replies that trigger mid-turn flush
            // (`request.note_sent()`) + partial next Query frame (3 bytes of header).
            let mut batch2 = Vec::new();
            for _ in 0..700 {
                batch2.extend_from_slice(&query_msg("READ"));
            }
            let next2 = query_msg("READ");
            batch2.extend_from_slice(&next2[..3]);
            let writer_stream = client.try_clone().unwrap();
            let writer = std::thread::spawn(move || {
                let mut s = writer_stream;
                s.write_all(&batch2).unwrap();
            });
            for _ in 0..700 {
                let (tag, body) = recv_msg(&mut client);
                assert_eq!(tag, b'C');
                assert_eq!(&body, b"READ 1\0");
                assert_eq!(recv_msg(&mut client).0, b'Z');
            }
            writer.join().unwrap();
            client.write_all(&next2[3..]).unwrap();
            let (tag, body) = recv_msg(&mut client);
            assert_eq!(tag, b'C');
            assert_eq!(&body, b"READ 1\0");
            assert_eq!(recv_msg(&mut client).0, b'Z');

            drop(client);
            runtime.shutdown().unwrap();
        }
    }
}
