//! Unified thread-per-core `hyper-rt` multi-protocol daemon and operator CLI surface
//! (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 11, Items 11.1 & 11.2).
//!
//! Hosts PostgreSQL 19 wire (plaintext, `SSLRequest` TLS + `SCRAM-SHA-256-PLUS`, direct TLS with
//! ALPN `postgresql`), native Amphora `Q`/`C`/`R`/`H` (optional mutual TLS 1.3), authenticated
//! `AF_UNIX` local owner handoff (`hyper_rt::local`), and lock-free `/metrics` + `/healthz` +
//! `/readyz` simultaneously over one canonical [`Database`] and one shared process memory budget.

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io::{Cursor, Read, Write};
use std::net::SocketAddr;
#[cfg(feature = "cli")]
use std::net::ToSocketAddrs;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, LazyLock, Mutex, OnceLock, PoisonError, RwLock};
use std::task::{Context, Poll};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use amphora_api::replication::{Durability, MemberChange, QuorumPolicy, ReplicaConfig, Route};
use amphora_api::{Refusal, Statement, Value};
use anyhow::{Context as _, anyhow, bail, ensure};
use hmac::{Hmac, Mac};
use hyper_rt::local::{LocalListener, LocalStream};
use hyper_rt::machine::calibration::{Calibration, Policy};
use hyper_rt::runtime::{LocalRuntime, Runtime, RuntimeConfig};
use hyper_rt::sync::{OneshotReceiver, OneshotSender, oneshot};
use hyper_rt::tcp::{ConnectionBudget, Serving, TcpStream};
use hyper_tls::pki_types::pem::PemObject;
use hyper_tls::pki_types::{CertificateDer, PrivateKeyDer};
use hyper_tls::server::WebPkiClientVerifier;
use hyper_tls::{RootCertStore, ServerConfig, ServerConnection};
use sha2::Sha256;

use crate::database::{AnswerBytes, AnswerMax, Database};
use crate::descriptors::Held as HeldDescriptor;
use crate::lifecycle::{
    Lifecycle, Refused, ShutdownReport, graceful_shutdown, race_shutdown, run_signal_loop,
    subscribe_signals,
};
use crate::memory::{Budget, Charge, Use};
use crate::metrics_http::{
    DaemonMetrics, MetricsContext, Protocol, RefusalReason, serve_http_connection,
};
use crate::postgres::extended::{Message as ExtMessage, Object as ExtObject};
use crate::postgres::listener::{
    PgTls, PgTlsMaterial, StoredRoles, drive_pg_session, log_ended, pg_seed, session_bytes,
};
use crate::postgres::session::{
    Config as PgSessionConfig, Flow, Session as PgSession, Statements, TxStatus, WaitLimits,
};
use crate::postgres::wire::{self, PgError, SqlState};
use crate::replication::ReplicaHandle;
#[cfg(feature = "cli")]
use crate::serve;
use crate::serve::{
    ALPN as SERVE_ALPN, CLIENT, CONTROL, Keys, LINE_MAX, Member, NONCE, PeerQueue, RECORDS,
    SECRET_MIN, SQL, SQL_VERSION, SQL_VERSION_MIN, SQL_VERSION_SERIALIZATION, SqlAnswer,
    SqlRequest, TAG, Table, TlsFiles, per_peer_bound, to_peer,
};

const TARGET: &str = "amphora.daemon";

/// Hardware probe budget matching `hyper-rt`'s documented calibration window
/// (`vendor/hyper-raft/crates/hyper-rt/benches/calibration_drift.rs:7`).
const PROBE_BUDGET: Duration = Duration::from_millis(40);

/// RFC 8446 §5.1 maximum TLS plaintext record payload (16 KiB).
const TLS_RECORD_CHUNK: usize = 16_384;

/// PostgreSQL 19 built-in type OIDs (`amphora-pg-catalog`, `src/include/catalog/pg_type.dat`).
const PG_OID_BYTEA: u32 = 17;
const PG_OID_INT8: u32 = 20;
const PG_OID_TEXT: u32 = 25;
const PG_OID_FLOAT8: u32 = 701;

/// Default PG role name for zero-config `amphora start`.
pub const DEFAULT_PG_USER: &str = "amphora";
/// Default PG password for zero-config `amphora start` when no `--roles` file is passed.
pub const DEFAULT_PG_PASSWORD: &str = "amphora";

/// Hybrid post-quantum mTLS provider matching `crate::transport::network` for native `Q`/`C`/`R`/`H`
/// mutual TLS 1.3 links.
static MTLS_KX_GROUPS: [&dyn hyper_tls::crypto::SupportedKxGroup; 3] = [
    hyper_tls::crypto::aws_lc_rs::kx_group::SECP384R1MLKEM1024,
    hyper_tls::crypto::aws_lc_rs::kx_group::X25519MLKEM768,
    hyper_tls::crypto::aws_lc_rs::kx_group::SECP256R1MLKEM768,
];

static MTLS_CIPHER_SUITES: [hyper_tls::SupportedCipherSuite; 2] = [
    hyper_tls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384,
    hyper_tls::crypto::aws_lc_rs::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
];

static MTLS_PROVIDER: LazyLock<hyper_tls::crypto::CryptoProvider> =
    LazyLock::new(|| hyper_tls::crypto::CryptoProvider {
        cipher_suites: MTLS_CIPHER_SUITES.to_vec(),
        kx_groups: MTLS_KX_GROUPS.to_vec(),
        ..hyper_tls::crypto::aws_lc_rs::default_provider()
    });

/// Process-wide cached hardware calibration so multiple daemon/client starts pay the 40 ms probe
/// at most once per process while remaining 100% hardware-derived (zero picked runtime constants).
static CALIBRATION: OnceLock<Result<Calibration, String>> = OnceLock::new();

fn process_calibration() -> anyhow::Result<&'static Calibration> {
    let cal = CALIBRATION
        .get_or_init(|| Calibration::measure(PROBE_BUDGET, 0).map_err(|e| format!("{e:?}")));
    match cal {
        Ok(c) => Ok(c),
        Err(msg) => bail!("hardware calibration failed: {msg}"),
    }
}

fn build_runtime_config(shards: usize, tasks_per_shard: usize) -> anyhow::Result<RuntimeConfig> {
    let calibration = process_calibration()?;
    let constants = calibration
        .constants(&Policy {
            reserved_cores: 0,
            lateness_tolerance_ns: None,
            latency_objective_ns: None,
        })
        .map_err(|unmet| anyhow!("machine cannot keep runtime timers: {unmet:?}"))?;
    let max_shards = hyper_rt::registry::MAX_SHARDS.max(1);
    let clamped_shards = shards.clamp(1, max_shards);
    let tasks = tasks_per_shard.max(16);
    let mut cfg = RuntimeConfig::from_calibration(calibration, &constants, tasks, tasks);
    cfg.shards = u16::try_from(clamped_shards).unwrap_or(1);
    cfg.pin = false;
    cfg.cores.clear();
    Ok(cfg)
}

/// Authenticated local owner socket endpoint (`AF_UNIX` via [`hyper_rt::local`] across Linux,
/// macOS `arm64`, and Windows `amd64`/`arm64`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalEndpoint {
    pub path: PathBuf,
}

/// PEM certificate paths for PG wire TLS and optional mutual TLS on native/peer links.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsPaths {
    pub cert: PathBuf,
    pub key: PathBuf,
    /// Optional CA roots PEM for mutual TLS 1.3 on native/peer links (`serve::ALPN`).
    pub roots: Option<PathBuf>,
}

/// Single-node laptop default vs multi-node Raft-replicated cluster topology.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterMode {
    /// Zero-config 1-voter local node interoperating directly with embedded [`Database::open`].
    SingleVoterLocal,
    /// Raft-replicated cluster member.
    Replicated {
        node_id: u64,
        voters: Vec<u64>,
        peers: Vec<Member>,
        region: Option<String>,
        durability: Durability,
        quorum_guard: bool,
    },
}

/// Unified single-binary runtime topology (`docs/CONCURRENCY_DESIGN_PT2.md` §11.1).
#[derive(Debug, Clone)]
pub struct ServerSpec {
    pub data_dir: PathBuf,
    pub pg_listen: Option<SocketAddr>,
    pub native_listen: Option<SocketAddr>,
    pub local_owner: Option<LocalEndpoint>,
    pub metrics_listen: Option<SocketAddr>,
    pub cluster: ClusterMode,
    pub tls: Option<TlsPaths>,
    /// Optional PG role table; defaults to a local SCRAM-SHA-256 superuser when `None`.
    pub pg_roles: Option<StoredRoles>,
    /// Optional explicit session budget cap; when `None`, learned dynamically from descriptor and
    /// memory budgets with zero picked connection constants.
    pub session_budget_override: Option<u32>,
    /// Optional cluster secret for native `Q`/`C`/`R`/`H` HMAC authentication; auto-created in
    /// `data_dir/secret` when `None`.
    pub cluster_secret: Option<Vec<u8>>,
    /// Per-request and drain deadline.
    pub deadline: Duration,
    /// Optional explicit shard count; defaults to `std::thread::available_parallelism()`.
    pub cores: Option<usize>,
    /// Whether to install OS signal handlers (`SIGTERM`/`SIGINT`/`SIGHUP` on Unix; Ctrl-C/Close/
    /// Shutdown on Windows) inside the event loop.
    pub install_signals: bool,
}

impl ServerSpec {
    /// Zero-config single-node laptop defaults serving PG wire, native `Q`/`C`, and local owner
    /// socket over `data_dir`.
    #[must_use]
    pub fn local(data_dir: PathBuf) -> Self {
        let local_sock = data_dir.join("amphora.sock");
        Self {
            data_dir,
            pg_listen: Some(SocketAddr::from(([127, 0, 0, 1], 5432))),
            native_listen: Some(SocketAddr::from(([127, 0, 0, 1], 7401))),
            local_owner: Some(LocalEndpoint { path: local_sock }),
            metrics_listen: None,
            cluster: ClusterMode::SingleVoterLocal,
            tls: None,
            pg_roles: None,
            session_budget_override: None,
            cluster_secret: None,
            deadline: Duration::from_secs(10),
            cores: None,
            install_signals: true,
        }
    }
}

/// Core-pinned listener admission accounting (`docs/CONCURRENCY_DESIGN_PT2.md` §11.1):
/// tracks active sessions against a descriptor- and memory-learned session ceiling (zero picked
/// connection constants).
#[derive(Debug)]
pub struct CoreIngress {
    pub core_id: usize,
    active_sessions: AtomicU32,
    max_sessions: AtomicU32,
}

impl CoreIngress {
    /// Derives the per-core session ceiling from the live process descriptor budget and shared
    /// memory budget (`Use::Sessions`), with zero picked connection constants.
    pub fn learned(core_id: usize, total_cores: usize, budget: &Budget) -> Result<Self, Refusal> {
        let max = learn_core_session_bound(total_cores, budget)?;
        Ok(Self {
            core_id,
            active_sessions: AtomicU32::new(0),
            max_sessions: AtomicU32::new(max),
        })
    }

    #[must_use]
    pub fn with_override(core_id: usize, max_sessions: u32) -> Self {
        Self {
            core_id,
            active_sessions: AtomicU32::new(0),
            max_sessions: AtomicU32::new(max_sessions.max(1)),
        }
    }

    #[must_use]
    pub fn active_sessions(&self) -> u32 {
        self.active_sessions.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn max_sessions(&self) -> u32 {
        self.max_sessions.load(Ordering::Acquire)
    }

    fn set_max_sessions(&self, limit: u32) {
        self.max_sessions.store(limit.max(1), Ordering::Release);
    }
}

fn learn_total_session_bound(budget: &Budget) -> Result<u32, Refusal> {
    let fd_room = crate::descriptors::process()?.bound();
    let mem_room = budget.room(Use::Sessions)?;
    let per_session = session_bytes().max(1);
    let by_mem =
        usize::try_from(mem_room.checked_div(per_session).unwrap_or(0)).unwrap_or(usize::MAX);
    // Reserve half of open descriptor headroom for storage/log/temporary descriptors.
    let by_fd = fd_room.checked_div(2).unwrap_or(0).max(1);
    let bound = by_fd.min(by_mem).max(1);
    Ok(u32::try_from(bound).unwrap_or(u32::MAX))
}

fn learn_core_session_bound(total_cores: usize, budget: &Budget) -> Result<u32, Refusal> {
    let total = learn_total_session_bound(budget)?;
    let cores = u32::try_from(total_cores.max(1)).unwrap_or(1);
    Ok(total.checked_div(cores).unwrap_or(1).max(1))
}

/// Shared session admission gate across all daemon shards and protocols.
struct SessionGate {
    cores: Vec<Arc<CoreIngress>>,
    total_active: AtomicU32,
    override_limit: Option<u32>,
    budget: Arc<Budget>,
    lifecycle: Arc<Lifecycle>,
    metrics: Arc<DaemonMetrics>,
}

struct SessionPermit {
    gate: Arc<SessionGate>,
    core_idx: usize,
    protocol: Protocol,
    _mem_charge: Charge,
    _fd_charge: HeldDescriptor,
}

impl Drop for SessionPermit {
    fn drop(&mut self) {
        let _ = self
            .gate
            .total_active
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(1))
            });
        if let Some(core) = self.gate.cores.get(self.core_idx) {
            let _ = core
                .active_sessions
                .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    Some(cur.saturating_sub(1))
                });
        }
        self.gate.metrics.session_closed(self.protocol);
    }
}

impl SessionGate {
    fn new(
        shard_count: usize,
        override_limit: Option<u32>,
        budget: Arc<Budget>,
        lifecycle: Arc<Lifecycle>,
        metrics: Arc<DaemonMetrics>,
    ) -> anyhow::Result<Arc<Self>> {
        let count = shard_count.max(1);
        let total_limit = match override_limit {
            Some(limit) => limit.max(1),
            None => learn_total_session_bound(&budget)
                .map_err(|e| anyhow!("learning session budget: {e}"))?,
        };
        metrics.set_sessions_limit(u64::from(total_limit));
        let per_core = total_limit
            .checked_div(u32::try_from(count).unwrap_or(1))
            .unwrap_or(1)
            .max(1);
        let mut cores = Vec::with_capacity(count);
        for core_id in 0..count {
            cores.push(Arc::new(CoreIngress::with_override(core_id, per_core)));
        }
        Ok(Arc::new(Self {
            cores,
            total_active: AtomicU32::new(0),
            override_limit,
            budget,
            lifecycle,
            metrics,
        }))
    }

    fn current_limit(&self) -> u32 {
        let limit = match self.override_limit {
            Some(cap) => cap.max(1),
            None => learn_total_session_bound(&self.budget).unwrap_or(1),
        };
        self.metrics.set_sessions_limit(u64::from(limit));
        let per_core = limit
            .checked_div(u32::try_from(self.cores.len().max(1)).unwrap_or(1))
            .unwrap_or(1)
            .max(1);
        for core in &self.cores {
            core.set_max_sessions(per_core);
        }
        limit
    }

    fn try_admit(
        self: &Arc<Self>,
        core_idx: usize,
        protocol: Protocol,
    ) -> Result<SessionPermit, Refused> {
        if let Err(refused) = self.lifecycle.check_admission() {
            self.metrics
                .connection_refused(RefusalReason::from_refused(&refused));
            return Err(refused);
        }
        let limit = self.current_limit();
        let claimed = self
            .total_active
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if cur < limit {
                    cur.checked_add(1)
                } else {
                    None
                }
            })
            .is_ok();
        if !claimed {
            let refused = Refused::Full { limit };
            self.metrics.connection_refused(RefusalReason::Full);
            return Err(refused);
        }
        let mem_charge = match self.budget.take(Use::Sessions, session_bytes()) {
            Ok(charge) => charge,
            Err(_) => {
                let _ = self
                    .total_active
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        Some(cur.saturating_sub(1))
                    });
                let refused = Refused::MemoryBudget { what: "session" };
                self.metrics.connection_refused(RefusalReason::Memory);
                return Err(refused);
            }
        };
        let fd_charge =
            match crate::descriptors::process().and_then(|d| d.take("daemon session", 1)) {
                Ok(fd) => fd,
                Err(_) => {
                    drop(mem_charge);
                    let _ =
                        self.total_active
                            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                                Some(cur.saturating_sub(1))
                            });
                    let refused = Refused::Full { limit };
                    self.metrics.connection_refused(RefusalReason::Full);
                    return Err(refused);
                }
            };
        let idx = core_idx.checked_rem(self.cores.len().max(1)).unwrap_or(0);
        if let Some(core) = self.cores.get(idx) {
            core.active_sessions.fetch_add(1, Ordering::AcqRel);
        }
        self.metrics.session_opened(protocol);
        Ok(SessionPermit {
            gate: Arc::clone(self),
            core_idx: idx,
            protocol,
            _mem_charge: mem_charge,
            _fd_charge: fd_charge,
        })
    }
}

// -----------------------------------------------------------------------------
// Bounded O(cores) off-loop database worker pool (zero thread-per-connection)
// -----------------------------------------------------------------------------

type DbJob = Box<dyn FnOnce() + Send>;

struct DbPoolQueue {
    jobs: VecDeque<DbJob>,
    closed: bool,
    capacity: usize,
}

struct DbExecutorPool {
    queue: Arc<(Mutex<DbPoolQueue>, Condvar)>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl DbExecutorPool {
    fn start(workers: usize, queue_capacity: usize) -> anyhow::Result<Arc<Self>> {
        let count = workers.max(1);
        let queue = Arc::new((
            Mutex::new(DbPoolQueue {
                jobs: VecDeque::new(),
                closed: false,
                capacity: queue_capacity.max(count),
            }),
            Condvar::new(),
        ));
        let mut handles = Vec::with_capacity(count);
        for idx in 0..count {
            let shared = Arc::clone(&queue);
            let handle = std::thread::Builder::new()
                .name(format!("amphora-db-worker-{idx}"))
                .spawn(move || db_worker_loop(&shared))
                .with_context(|| format!("spawning amphora-db-worker-{idx}"))?;
            handles.push(handle);
        }
        Ok(Arc::new(Self {
            queue,
            workers: Mutex::new(handles),
        }))
    }

    fn run_async<T, F>(&self, work: F) -> Result<OneshotReceiver<T>, Refused>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let (tx, rx) = oneshot::<T>().map_err(|_| Refused::Full { limit: 0 })?;
        let job: DbJob = Box::new(move || {
            let result = work();
            let _ = tx.send(result);
        });
        let (lock, cv) = &*self.queue;
        let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.closed {
            return Err(Refused::ShuttingDown);
        }
        if guard.jobs.len() >= guard.capacity {
            return Err(Refused::Full {
                limit: u32::try_from(guard.capacity).unwrap_or(u32::MAX),
            });
        }
        guard.jobs.push_back(job);
        cv.notify_one();
        Ok(rx)
    }

    fn stop_and_join(&self) {
        {
            let (lock, cv) = &*self.queue;
            let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
            guard.closed = true;
            cv.notify_all();
        }
        let handles: Vec<JoinHandle<()>> = {
            let mut list = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *list)
        };
        for handle in handles {
            let _ = handle.join();
        }
    }
}

impl Drop for DbExecutorPool {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

fn db_worker_loop(shared: &(Mutex<DbPoolQueue>, Condvar)) {
    let (lock, cv) = shared;
    loop {
        let job = {
            let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(job) = guard.jobs.pop_front() {
                    break Some(job);
                }
                if guard.closed {
                    break None;
                }
                guard = cv.wait(guard).unwrap_or_else(PoisonError::into_inner);
            }
        };
        match job {
            Some(run) => run(),
            None => return,
        }
    }
}

// -----------------------------------------------------------------------------
// Async mutual TLS 1.3 acceptor for native `Q`/`C`/`R`/`H` links (live-reloadable)
// -----------------------------------------------------------------------------

struct NativeMtlsMaterial {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    roots: Vec<CertificateDer<'static>>,
}

impl NativeMtlsMaterial {
    fn from_files(files: &TlsFiles) -> anyhow::Result<Self> {
        let read_certs = |path: &Path| -> anyhow::Result<Vec<CertificateDer<'static>>> {
            CertificateDer::pem_file_iter(path)
                .with_context(|| format!("reading {}", path.display()))?
                .collect::<Result<Vec<_>, _>>()
                .with_context(|| format!("parsing {}", path.display()))
        };
        let material = Self {
            chain: read_certs(&files.cert)?,
            key: PrivateKeyDer::from_pem_file(&files.key)
                .with_context(|| format!("reading {}", files.key.display()))?,
            roots: read_certs(&files.roots)?,
        };
        let _ = material.server_config()?;
        Ok(material)
    }

    fn server_config(&self) -> anyhow::Result<ServerConfig> {
        let mut store = RootCertStore::empty();
        for cert in &self.roots {
            store
                .add(cert.clone())
                .map_err(|e| anyhow!("invalid root cert: {e}"))?;
        }
        ensure!(!store.is_empty(), "mTLS roots file contains no roots");
        let verifier = WebPkiClientVerifier::builder_with_provider(store, &MTLS_PROVIDER)
            .build()
            .map_err(|e| anyhow!("mTLS client verifier: {e}"))?;
        let mut config = ServerConfig::builder_with_provider(&MTLS_PROVIDER)
            .with_protocol_versions(&[&hyper_tls::version::TLS13])
            .map_err(|e| anyhow!("mTLS protocol version: {e}"))?
            .with_client_cert_verifier(verifier)
            .with_single_cert(self.chain.clone(), self.key.clone_key())
            .map_err(|e| anyhow!("mTLS cert/key mismatch: {e}"))?;
        config.alpn_protocols = vec![SERVE_ALPN.to_vec()];
        config.max_early_data_size = 0;
        Ok(config)
    }
}

struct NativeMtls {
    files: TlsFiles,
    generation: AtomicU64,
    current: RwLock<Arc<NativeMtlsMaterial>>,
}

impl NativeMtls {
    fn from_files(files: &TlsFiles) -> anyhow::Result<Arc<Self>> {
        let material = Arc::new(NativeMtlsMaterial::from_files(files)?);
        Ok(Arc::new(Self {
            files: files.clone(),
            generation: AtomicU64::new(0),
            current: RwLock::new(material),
        }))
    }

    fn reload(&self) -> anyhow::Result<()> {
        let fresh = Arc::new(NativeMtlsMaterial::from_files(&self.files)?);
        *self
            .current
            .write()
            .map_err(|_| anyhow!("native mTLS lock poisoned"))? = fresh;
        self.generation.fetch_add(1, Ordering::Release);
        Ok(())
    }

    fn snapshot(&self) -> anyhow::Result<Arc<NativeMtlsMaterial>> {
        Ok(Arc::clone(
            &*self
                .current
                .read()
                .map_err(|_| anyhow!("native mTLS lock poisoned"))?,
        ))
    }
}

struct AsyncMtlsStream {
    stream: TcpStream,
    conn: ServerConnection,
    config: ServerConfig,
    write_buf: Vec<u8>,
}

impl AsyncMtlsStream {
    async fn flush_tls(&mut self) -> anyhow::Result<()> {
        while self.conn.wants_write() {
            self.write_buf.clear();
            self.conn.write_tls(&mut self.write_buf)?;
            if !self.write_buf.is_empty() {
                self.stream
                    .write_all(&self.write_buf)
                    .await
                    .map_err(|e| anyhow!("mTLS write: {e}"))?;
            }
        }
        Ok(())
    }

    fn feed(&mut self, data: &[u8]) -> anyhow::Result<()> {
        let mut offset = 0usize;
        while offset < data.len() {
            let mut cursor = Cursor::new(data.get(offset..).unwrap_or_default());
            let n = self.conn.read_tls(&mut cursor)?;
            offset = offset.saturating_add(n);
            self.conn
                .process_new_packets(&mut self.config)
                .map_err(|e| anyhow!("mTLS packet error: {e}"))?;
            if n == 0 {
                break;
            }
        }
        Ok(())
    }

    async fn accept(stream: TcpStream, material: &NativeMtlsMaterial) -> anyhow::Result<Self> {
        let config = material.server_config()?;
        let conn = ServerConnection::new(&config).map_err(|e| anyhow!("mTLS init: {e}"))?;
        let mut tls = Self {
            stream,
            conn,
            config,
            write_buf: Vec::new(),
        };
        let mut scratch = [0u8; TLS_RECORD_CHUNK];
        while tls.conn.is_handshaking() {
            tls.flush_tls().await?;
            if tls.conn.wants_read() {
                let n = tls
                    .stream
                    .read(&mut scratch)
                    .await
                    .map_err(|e| anyhow!("mTLS handshake read: {e}"))?;
                ensure!(n > 0, "peer closed during mTLS handshake");
                if let Err(err) = tls.feed(scratch.get(..n).unwrap_or_default()) {
                    let _ = tls.flush_tls().await;
                    return Err(err);
                }
            }
        }
        tls.flush_tls().await?;
        ensure!(
            tls.conn.alpn_protocol() == Some(SERVE_ALPN),
            "peer did not negotiate ALPN amphora-serve"
        );
        Ok(tls)
    }

    async fn write_all(&mut self, data: &[u8]) -> anyhow::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.conn.writer().write_all(data)?;
        self.flush_tls().await
    }

    async fn read(&mut self, dst: &mut [u8]) -> anyhow::Result<usize> {
        let mut scratch = [0u8; TLS_RECORD_CHUNK];
        loop {
            match self.conn.reader().read(dst) {
                Ok(n) => return Ok(n),
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    self.flush_tls().await?;
                    let n = self
                        .stream
                        .read(&mut scratch)
                        .await
                        .map_err(|e| anyhow!("mTLS read: {e}"))?;
                    if n == 0 {
                        return Ok(0);
                    }
                    if let Err(err) = self.feed(scratch.get(..n).unwrap_or_default()) {
                        let _ = self.flush_tls().await;
                        return Err(err);
                    }
                    self.flush_tls().await?;
                }
                Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(0),
                Err(err) => return Err(err.into()),
            }
        }
    }
}

enum AsyncStream {
    Tcp(TcpStream),
    Mtls(Box<AsyncMtlsStream>),
    Local(LocalStream),
}

impl AsyncStream {
    async fn read(&mut self, dst: &mut [u8]) -> anyhow::Result<usize> {
        match self {
            Self::Tcp(s) => s.read(dst).await.map_err(|e| anyhow!("tcp read: {e}")),
            Self::Mtls(s) => s.read(dst).await,
            Self::Local(s) => s.read(dst).await.map_err(|e| anyhow!("local read: {e}")),
        }
    }

    async fn read_exact(&mut self, dst: &mut [u8]) -> anyhow::Result<bool> {
        let mut filled = 0usize;
        while filled < dst.len() {
            let n = self.read(dst.get_mut(filled..).unwrap_or_default()).await?;
            if n == 0 {
                return Ok(false);
            }
            filled = filled.saturating_add(n);
        }
        Ok(true)
    }

    async fn write_all(&mut self, data: &[u8]) -> anyhow::Result<()> {
        match self {
            Self::Tcp(s) => s
                .write_all(data)
                .await
                .map_err(|e| anyhow!("tcp write: {e}")),
            Self::Mtls(s) => s.write_all(data).await,
            Self::Local(s) => s
                .write_all(data)
                .await
                .map_err(|e| anyhow!("local write: {e}")),
        }
    }
}

// -----------------------------------------------------------------------------
// Unified PG 19 `Statements` backend directly over `amphora::database::Database`
// -----------------------------------------------------------------------------

#[derive(Clone)]
struct PreparedStmt {
    sql: String,
}

#[derive(Clone)]
struct BoundPortal {
    sql: String,
    params: Vec<Value>,
}

enum PgExecOutcome {
    Done { tables: Vec<PgTableResult> },
    Error { error: PgError, fatal: bool },
}

struct PgTableResult {
    tag: String,
    columns: Vec<(String, u32)>,
    rows: Vec<Vec<Value>>,
    has_rows_desc: bool,
}

fn pg_value_answer_bytes(v: &Value) -> usize {
    let heap = match v {
        Value::Null | Value::Integer(_) | Value::Real(_) => 0,
        Value::Text(s) => s.capacity(),
        Value::Blob(b) => b.capacity(),
    };
    std::mem::size_of::<Value>().saturating_add(heap)
}

impl AnswerBytes for PgTableResult {
    fn answer_bytes(&self) -> usize {
        let cols = self.columns.iter().fold(
            std::mem::size_of::<Vec<(String, u32)>>().saturating_add(
                self.columns
                    .capacity()
                    .saturating_mul(std::mem::size_of::<(String, u32)>()),
            ),
            |acc, (name, _)| acc.saturating_add(name.answer_bytes()),
        );
        let rows = self.rows.iter().fold(
            std::mem::size_of::<Vec<Vec<Value>>>().saturating_add(
                self.rows
                    .capacity()
                    .saturating_mul(std::mem::size_of::<Vec<Value>>()),
            ),
            |acc, row| {
                let row_bytes = row.iter().fold(
                    row.capacity().saturating_mul(std::mem::size_of::<Value>()),
                    |r, v| r.saturating_add(pg_value_answer_bytes(v)),
                );
                acc.saturating_add(row_bytes)
            },
        );
        std::mem::size_of::<Self>()
            .saturating_add(self.tag.answer_bytes())
            .saturating_add(cols)
            .saturating_add(rows)
    }
}

struct PendingPgOp {
    rx: OneshotReceiver<PgExecOutcome>,
    ready: Option<PgExecOutcome>,
    started: Instant,
    extended: bool,
    /// When set, `finish_commit` updates `tx_status` on success.
    next_tx_status: Option<TxStatus>,
}

struct DatabaseStatements {
    db: Arc<Database>,
    pool: Arc<DbExecutorPool>,
    lifecycle: Arc<Lifecycle>,
    metrics: Arc<DaemonMetrics>,
    deadline: Duration,
    tx_status: TxStatus,
    tx_buffer: Vec<Statement>,
    prepared: BTreeMap<String, PreparedStmt>,
    portals: BTreeMap<String, BoundPortal>,
    pending: Option<PendingPgOp>,
}

impl DatabaseStatements {
    fn new(
        db: Arc<Database>,
        pool: Arc<DbExecutorPool>,
        lifecycle: Arc<Lifecycle>,
        metrics: Arc<DaemonMetrics>,
        deadline: Duration,
    ) -> Self {
        Self {
            db,
            pool,
            lifecycle,
            metrics,
            deadline,
            tx_status: TxStatus::Idle,
            tx_buffer: Vec::new(),
            prepared: BTreeMap::new(),
            portals: BTreeMap::new(),
            pending: None,
        }
    }

    fn enqueue_batch(
        &mut self,
        statements: Vec<Statement>,
        extended: bool,
        next_tx_status: Option<TxStatus>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let guard = match self.lifecycle.enter_in_flight() {
            Ok(g) => g,
            Err(refused) => {
                let err = refused.to_pg_error();
                wire::error_response(out, &err)?;
                return Ok(Flow::Fatal);
            }
        };
        let db = Arc::clone(&self.db);
        let deadline = self.deadline;
        let started = Instant::now();
        let rx = match self.pool.run_async(move || {
            let _guard = guard;
            execute_pg_statements(&db, statements, deadline)
        }) {
            Ok(rx) => rx,
            Err(refused) => {
                let err = refused.to_pg_error();
                wire::error_response(out, &err)?;
                return Ok(Flow::Fatal);
            }
        };
        self.pending = Some(PendingPgOp {
            rx,
            ready: None,
            started,
            extended,
            next_tx_status,
        });
        Ok(Flow::Committing)
    }
}

/// Splits top-level SQL statements on `;` outside single/double quotes and SQL comments.
fn split_sql_statements(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    while let Some(&b) = bytes.get(i) {
        if in_single {
            if b == b'\'' {
                if bytes.get(i.saturating_add(1)) == Some(&b'\'') {
                    i = i.saturating_add(2);
                    continue;
                }
                in_single = false;
            }
            i = i.saturating_add(1);
            continue;
        }
        if in_double {
            if b == b'"' {
                if bytes.get(i.saturating_add(1)) == Some(&b'"') {
                    i = i.saturating_add(2);
                    continue;
                }
                in_double = false;
            }
            i = i.saturating_add(1);
            continue;
        }
        match b {
            b'\'' => {
                in_single = true;
                i = i.saturating_add(1);
            }
            b'"' => {
                in_double = true;
                i = i.saturating_add(1);
            }
            b'-' if bytes.get(i.saturating_add(1)) == Some(&b'-') => {
                i = i.saturating_add(2);
                while let Some(&c) = bytes.get(i) {
                    i = i.saturating_add(1);
                    if c == b'\n' {
                        break;
                    }
                }
            }
            b'/' if bytes.get(i.saturating_add(1)) == Some(&b'*') => {
                let mut depth = 1usize;
                i = i.saturating_add(2);
                while depth > 0 {
                    match (bytes.get(i), bytes.get(i.saturating_add(1))) {
                        (Some(b'/'), Some(b'*')) => {
                            depth = depth.saturating_add(1);
                            i = i.saturating_add(2);
                        }
                        (Some(b'*'), Some(b'/')) => {
                            depth = depth.saturating_sub(1);
                            i = i.saturating_add(2);
                        }
                        (Some(_), _) => i = i.saturating_add(1),
                        (None, _) => break,
                    }
                }
            }
            b';' => {
                if let Some(chunk) = sql.get(start..i) {
                    let trimmed = chunk.trim();
                    if !trimmed.is_empty() {
                        out.push(trimmed.to_owned());
                    }
                }
                i = i.saturating_add(1);
                start = i;
            }
            _ => i = i.saturating_add(1),
        }
    }
    if let Some(chunk) = sql.get(start..) {
        let trimmed = chunk.trim();
        if !trimmed.is_empty() {
            out.push(trimmed.to_owned());
        }
    }
    out
}

/// Rewrites PostgreSQL `$N` positional parameters outside quotes and comments to `?N`.
fn rewrite_pg_placeholders(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    while i < bytes.len() {
        let Some(&b) = bytes.get(i) else { break };
        if in_single {
            if let Some(ch) = sql.get(i..).and_then(|s| s.chars().next()) {
                out.push(ch);
                i = i.saturating_add(ch.len_utf8());
                if ch == '\'' {
                    if bytes.get(i) == Some(&b'\'') {
                        out.push('\'');
                        i = i.saturating_add(1);
                    } else {
                        in_single = false;
                    }
                }
            } else {
                break;
            }
            continue;
        }
        if in_double {
            if let Some(ch) = sql.get(i..).and_then(|s| s.chars().next()) {
                out.push(ch);
                i = i.saturating_add(ch.len_utf8());
                if ch == '"' {
                    if bytes.get(i) == Some(&b'"') {
                        out.push('"');
                        i = i.saturating_add(1);
                    } else {
                        in_double = false;
                    }
                }
            } else {
                break;
            }
            continue;
        }
        if b == b'\'' {
            in_single = true;
            out.push('\'');
            i = i.saturating_add(1);
            continue;
        }
        if b == b'"' {
            in_double = true;
            out.push('"');
            i = i.saturating_add(1);
            continue;
        }
        if b == b'$' {
            let next_pos = i.saturating_add(1);
            if bytes.get(next_pos).is_some_and(u8::is_ascii_digit) {
                out.push('?');
                i = next_pos;
                while let Some(&d) = bytes.get(i) {
                    if d.is_ascii_digit() {
                        out.push(char::from(d));
                        i = i.saturating_add(1);
                    } else {
                        break;
                    }
                }
                continue;
            }
        }
        if let Some(ch) = sql.get(i..).and_then(|s| s.chars().next()) {
            out.push(ch);
            i = i.saturating_add(ch.len_utf8());
        } else {
            break;
        }
    }
    out
}

fn first_keyword_upper(sql: &str) -> String {
    sql.trim_start()
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .next()
        .unwrap_or("")
        .to_ascii_uppercase()
}

fn is_read_only_sql(sql: &str) -> bool {
    matches!(
        first_keyword_upper(sql).as_str(),
        "SELECT" | "VALUES" | "EXPLAIN" | "SHOW"
    )
}

fn pg_command_tag(sql: &str, row_count: usize, affected: u64) -> String {
    match first_keyword_upper(sql).as_str() {
        "SELECT" | "VALUES" | "EXPLAIN" => format!("SELECT {row_count}"),
        "INSERT" => format!("INSERT 0 {affected}"),
        "UPDATE" => format!("UPDATE {affected}"),
        "DELETE" => format!("DELETE {affected}"),
        "CREATE" => "CREATE TABLE".to_owned(),
        "DROP" => "DROP TABLE".to_owned(),
        "ALTER" => "ALTER TABLE".to_owned(),
        "BEGIN" | "START" => "BEGIN".to_owned(),
        "COMMIT" | "END" => "COMMIT".to_owned(),
        "ROLLBACK" | "ABORT" => "ROLLBACK".to_owned(),
        "SET" => "SET".to_owned(),
        other if !other.is_empty() => other.to_owned(),
        _ => "OK".to_owned(),
    }
}

fn pg_oid_for_value(value: &Value) -> Option<u32> {
    match value {
        Value::Integer(_) => Some(PG_OID_INT8),
        Value::Real(_) => Some(PG_OID_FLOAT8),
        Value::Text(_) => Some(PG_OID_TEXT),
        Value::Blob(_) => Some(PG_OID_BYTEA),
        Value::Null => None,
    }
}

fn pg_type_size(oid: u32) -> i16 {
    match oid {
        PG_OID_INT8 | PG_OID_FLOAT8 => 8,
        _ => -1,
    }
}

fn format_pg_text_value(value: &Value) -> Option<Vec<u8>> {
    match value {
        Value::Null => None,
        Value::Integer(n) => Some(n.to_string().into_bytes()),
        Value::Real(r) => Some(r.to_string().into_bytes()),
        Value::Text(s) => Some(s.as_bytes().to_vec()),
        Value::Blob(bytes) => {
            let mut hex = String::with_capacity(bytes.len().saturating_mul(2).saturating_add(2));
            hex.push_str("\\x");
            for b in bytes {
                use std::fmt::Write as _;
                let _ = write!(hex, "{b:02x}");
            }
            Some(hex.into_bytes())
        }
    }
}

fn parse_pg_param_value(raw: Option<&[u8]>) -> Value {
    let Some(bytes) = raw else {
        return Value::Null;
    };
    let Ok(text) = std::str::from_utf8(bytes) else {
        return Value::Blob(bytes.to_vec());
    };
    if let Ok(i) = text.parse::<i64>() {
        return Value::Integer(i);
    }
    if let Ok(f) = text.parse::<f64>()
        && f.is_finite()
    {
        return Value::Real(f);
    }
    Value::Text(text.to_owned())
}

fn refusal_to_pg(refusal: &Refusal) -> (PgError, bool) {
    match refusal {
        Refusal::Serialization { why, .. } => {
            (PgError::error(SqlState::new("40001"), why.clone()), false)
        }
        Refusal::Fenced(why) => (
            PgError::fatal(crate::lifecycle::PG_ADMIN_SHUTDOWN, why.clone()),
            true,
        ),
        Refusal::Full { .. } => (
            PgError::fatal(
                SqlState::TOO_MANY_CONNECTIONS,
                "sorry, too many clients already",
            ),
            true,
        ),
        Refusal::TooLarge { what, .. } => (
            PgError::error(SqlState::OUT_OF_MEMORY, format!("{what} exceeds budget")),
            false,
        ),
        Refusal::Invalid { what, why } => (
            PgError::error(SqlState::SYNTAX_ERROR, format!("{what}: {why}")),
            false,
        ),
        other => (
            PgError::error(SqlState::INTERNAL_ERROR, other.to_string()),
            false,
        ),
    }
}

fn run_pg_statements_on_conn(
    conn: &crate::sql::Connection<'_>,
    statements: Vec<Statement>,
) -> anyhow::Result<Vec<PgTableResult>> {
    let mut results = Vec::with_capacity(statements.len());
    for stmt in statements {
        let rewritten = rewrite_pg_placeholders(&stmt.sql);
        let col_names = conn.column_names(&rewritten)?;
        let has_rows_desc = !col_names.is_empty();
        let mut rows: Vec<Vec<Value>> = Vec::new();
        let mut prepared = conn.prepare(&rewritten)?;
        prepared.each(stmt.params, |vals| {
            rows.push(vals);
            Ok(true)
        })?;
        drop(prepared);
        let affected = conn.changes();
        let mut columns = Vec::with_capacity(col_names.len());
        for (col_idx, name) in col_names.into_iter().enumerate() {
            let inferred_oid = rows
                .iter()
                .find_map(|r| r.get(col_idx).and_then(pg_oid_for_value))
                .unwrap_or(PG_OID_TEXT);
            columns.push((name, inferred_oid));
        }
        let tag = pg_command_tag(&rewritten, rows.len(), affected);
        results.push(PgTableResult {
            tag,
            columns,
            rows,
            has_rows_desc,
        });
    }
    Ok(results)
}

fn execute_pg_statements(
    db: &Database,
    statements: Vec<Statement>,
    deadline: Duration,
) -> PgExecOutcome {
    let until = Instant::now()
        .checked_add(deadline)
        .unwrap_or_else(Instant::now);
    let all_read = !statements.is_empty() && statements.iter().all(|s| is_read_only_sql(&s.sql));
    let res = if all_read {
        db.query(until, AnswerMax::bytes(amphora_api::RESULT_MAX), move |c| {
            run_pg_statements_on_conn(c, statements)
        })
    } else {
        db.call(until, AnswerMax::bytes(amphora_api::RESULT_MAX), move |c| {
            run_pg_statements_on_conn(c, statements)
        })
    };
    match res {
        Ok(tables) => PgExecOutcome::Done { tables },
        Err(refusal) => {
            let (error, fatal) = refusal_to_pg(&refusal);
            PgExecOutcome::Error { error, fatal }
        }
    }
}

fn write_pg_table_result(
    result: &PgTableResult,
    include_row_desc: bool,
    out: &mut Vec<u8>,
) -> Result<(), PgError> {
    if include_row_desc && result.has_rows_desc {
        let count = i16::try_from(result.columns.len())
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "too many columns"))?;
        wire::message(out, b'T', |out| {
            out.extend_from_slice(&count.to_be_bytes());
            for (name, oid) in &result.columns {
                wire::put_cstr(out, name.as_bytes());
                out.extend_from_slice(&0i32.to_be_bytes()); // table OID
                out.extend_from_slice(&0i16.to_be_bytes()); // attr num
                out.extend_from_slice(&oid.to_be_bytes()); // type OID
                out.extend_from_slice(&pg_type_size(*oid).to_be_bytes());
                out.extend_from_slice(&(-1i32).to_be_bytes()); // typmod
                out.extend_from_slice(&0i16.to_be_bytes()); // text format
            }
        })?;
    }
    for row in &result.rows {
        let count = i16::try_from(row.len())
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "too many row fields"))?;
        wire::message(out, b'D', |out| {
            out.extend_from_slice(&count.to_be_bytes());
            for val in row {
                match format_pg_text_value(val) {
                    None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(bytes) => {
                        let len = i32::try_from(bytes.len()).unwrap_or(i32::MAX);
                        out.extend_from_slice(&len.to_be_bytes());
                        out.extend_from_slice(&bytes);
                    }
                }
            }
        })?;
    }
    wire::message(out, b'C', |out| {
        wire::put_cstr(out, result.tag.as_bytes());
    })?;
    Ok(())
}

impl Statements for DatabaseStatements {
    fn status(&self) -> TxStatus {
        self.tx_status
    }

    fn simple_query(&mut self, sql: &str, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        let parts = split_sql_statements(sql);
        if parts.is_empty() {
            wire::message(out, b'I', |_| {})?;
            return Ok(Flow::Done);
        }
        if parts.len() == 1
            && let Some(single) = parts.first()
        {
            match first_keyword_upper(single).as_str() {
                "BEGIN" | "START" => {
                    if self.tx_status == TxStatus::Idle {
                        self.tx_status = TxStatus::InTransaction;
                        self.tx_buffer.clear();
                    }
                    wire::message(out, b'C', |out| wire::put_cstr(out, b"BEGIN"))?;
                    return Ok(Flow::Done);
                }
                "ROLLBACK" | "ABORT" => {
                    self.tx_status = TxStatus::Idle;
                    self.tx_buffer.clear();
                    wire::message(out, b'C', |out| wire::put_cstr(out, b"ROLLBACK"))?;
                    return Ok(Flow::Done);
                }
                "COMMIT" | "END" => {
                    if self.tx_status == TxStatus::Failed {
                        self.tx_status = TxStatus::Idle;
                        self.tx_buffer.clear();
                        wire::message(out, b'C', |out| wire::put_cstr(out, b"ROLLBACK"))?;
                        return Ok(Flow::Done);
                    }
                    let buffered = std::mem::take(&mut self.tx_buffer);
                    if buffered.is_empty() {
                        self.tx_status = TxStatus::Idle;
                        wire::message(out, b'C', |out| wire::put_cstr(out, b"COMMIT"))?;
                        return Ok(Flow::Done);
                    }
                    return self.enqueue_batch(buffered, false, Some(TxStatus::Idle), out);
                }
                "SET" => {
                    wire::message(out, b'C', |out| wire::put_cstr(out, b"SET"))?;
                    return Ok(Flow::Done);
                }
                _ => {}
            }
        }
        if self.tx_status == TxStatus::Failed {
            wire::error_response(
                out,
                &PgError::error(
                    SqlState::new("25P02"),
                    "current transaction is aborted, commands ignored until end of transaction block",
                ),
            )?;
            return Ok(Flow::Done);
        }
        // Filter explicit BEGIN/COMMIT wrappers inside a multi-statement simple query string.
        let mut stmts = Vec::new();
        for part in parts {
            let kw = first_keyword_upper(&part);
            if matches!(kw.as_str(), "BEGIN" | "START" | "COMMIT" | "END") {
                continue;
            }
            stmts.push(Statement {
                sql: part,
                params: Vec::new(),
            });
        }
        if stmts.is_empty() {
            wire::message(out, b'C', |out| wire::put_cstr(out, b"OK"))?;
            return Ok(Flow::Done);
        }
        if self.tx_status == TxStatus::InTransaction
            && stmts.iter().all(|s| !is_read_only_sql(&s.sql))
        {
            if self.tx_buffer.len().saturating_add(stmts.len()) > amphora_api::TX_MAX {
                self.tx_status = TxStatus::Failed;
                wire::error_response(
                    out,
                    &PgError::error(
                        SqlState::OUT_OF_MEMORY,
                        "transaction statement limit reached",
                    ),
                )?;
                return Ok(Flow::Done);
            }
            for s in stmts {
                let tag = pg_command_tag(&s.sql, 0, 1);
                self.tx_buffer.push(s);
                wire::message(out, b'C', |out| wire::put_cstr(out, tag.as_bytes()))?;
            }
            return Ok(Flow::Done);
        }
        self.enqueue_batch(stmts, false, None, out)
    }

    fn poll_wait(&mut self, _cx: &mut Context<'_>) -> Poll<()> {
        Poll::Ready(())
    }

    fn wait_limits(&self) -> WaitLimits {
        WaitLimits {
            deadlock: self.deadline,
            lock: None,
        }
    }

    fn check_deadlock(&mut self) -> bool {
        false
    }

    fn lock_timed_out(&mut self) {}

    fn resume(&mut self, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
        Ok(Flow::Done)
    }

    fn poll_commit(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(pending) = self.pending.as_mut() else {
            return Poll::Ready(());
        };
        if pending.ready.is_some() {
            return Poll::Ready(());
        }
        match Pin::new(&mut pending.rx).poll(cx) {
            Poll::Ready(Ok(outcome)) => {
                pending.ready = Some(outcome);
                Poll::Ready(())
            }
            Poll::Ready(Err(_)) => {
                pending.ready = Some(PgExecOutcome::Error {
                    error: PgError::fatal(
                        crate::lifecycle::PG_ADMIN_SHUTDOWN,
                        "database worker terminated",
                    ),
                    fatal: true,
                });
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn finish_commit(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        let Some(mut pending) = self.pending.take() else {
            return Ok(Flow::Done);
        };
        let outcome = if let Some(ready) = pending.ready.take() {
            ready
        } else {
            match pending.rx.try_recv() {
                Ok(Some(res)) => res,
                Ok(None) => {
                    self.pending = Some(pending);
                    return Ok(Flow::Committing);
                }
                Err(_) => PgExecOutcome::Error {
                    error: PgError::fatal(
                        crate::lifecycle::PG_ADMIN_SHUTDOWN,
                        "database worker terminated",
                    ),
                    fatal: true,
                },
            }
        };
        let elapsed = pending.started.elapsed();
        match outcome {
            PgExecOutcome::Done { tables } => {
                self.metrics.query_finished(Protocol::Pg, true, elapsed);
                if let Some(next_status) = pending.next_tx_status {
                    self.tx_status = next_status;
                    wire::message(out, b'C', |out| wire::put_cstr(out, b"COMMIT"))?;
                } else {
                    for table in &tables {
                        write_pg_table_result(table, !pending.extended, out)?;
                    }
                }
                Ok(Flow::Done)
            }
            PgExecOutcome::Error { error, fatal } => {
                self.metrics.query_finished(Protocol::Pg, false, elapsed);
                if self.tx_status == TxStatus::InTransaction {
                    self.tx_status = TxStatus::Failed;
                }
                wire::error_response(out, &error)?;
                if fatal {
                    Ok(Flow::Fatal)
                } else if pending.extended {
                    Ok(Flow::Refused)
                } else {
                    Ok(Flow::Done)
                }
            }
        }
    }

    fn extended(&mut self, message: ExtMessage<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        match message {
            ExtMessage::Parse { statement, sql, .. } => {
                if !self.prepared.contains_key(statement)
                    && self.prepared.len() >= amphora_api::TX_MAX
                {
                    let err =
                        PgError::error(SqlState::OUT_OF_MEMORY, "prepared statement limit reached");
                    wire::error_response(out, &err)?;
                    return Ok(Flow::Refused);
                }
                self.prepared.insert(
                    statement.to_owned(),
                    PreparedStmt {
                        sql: sql.to_owned(),
                    },
                );
                wire::message(out, b'1', |_| {})?;
                Ok(Flow::Done)
            }
            ExtMessage::Bind {
                portal,
                statement,
                mut values,
            } => {
                let Some(prep) = self.prepared.get(statement).cloned() else {
                    let err = PgError::error(
                        SqlState::UNDEFINED_PREPARED_STATEMENT,
                        format!("prepared statement \"{statement}\" does not exist"),
                    );
                    wire::error_response(out, &err)?;
                    return Ok(Flow::Refused);
                };
                if !self.portals.contains_key(portal) && self.portals.len() >= amphora_api::TX_MAX {
                    let err = PgError::error(SqlState::OUT_OF_MEMORY, "portal limit reached");
                    wire::error_response(out, &err)?;
                    return Ok(Flow::Refused);
                }
                let _param_formats = values.formats()?;
                let count = values.count()?;
                let mut params = Vec::with_capacity(count);
                for _ in 0..count {
                    let item = values.value()?;
                    params.push(parse_pg_param_value(item));
                }
                let _result_formats = values.formats()?;
                values.end()?;
                self.portals.insert(
                    portal.to_owned(),
                    BoundPortal {
                        sql: prep.sql,
                        params,
                    },
                );
                wire::message(out, b'2', |_| {})?;
                Ok(Flow::Done)
            }
            ExtMessage::Describe(ExtObject::Statement(name)) => {
                if !self.prepared.contains_key(name) {
                    let err = PgError::error(
                        SqlState::UNDEFINED_PREPARED_STATEMENT,
                        format!("prepared statement \"{name}\" does not exist"),
                    );
                    wire::error_response(out, &err)?;
                    return Ok(Flow::Refused);
                }
                wire::message(out, b't', |out| out.extend_from_slice(&0i16.to_be_bytes()))?;
                wire::message(out, b'n', |_| {})?;
                Ok(Flow::Done)
            }
            ExtMessage::Describe(ExtObject::Portal(name)) => {
                if !self.portals.contains_key(name) {
                    let err = PgError::error(
                        SqlState::UNDEFINED_CURSOR,
                        format!("portal \"{name}\" does not exist"),
                    );
                    wire::error_response(out, &err)?;
                    return Ok(Flow::Refused);
                }
                wire::message(out, b'n', |_| {})?;
                Ok(Flow::Done)
            }
            ExtMessage::Execute { portal, .. } => {
                let Some(bound) = self.portals.get(portal).cloned() else {
                    let err = PgError::error(
                        SqlState::UNDEFINED_CURSOR,
                        format!("portal \"{portal}\" does not exist"),
                    );
                    wire::error_response(out, &err)?;
                    return Ok(Flow::Refused);
                };
                self.enqueue_batch(
                    vec![Statement {
                        sql: bound.sql,
                        params: bound.params,
                    }],
                    true,
                    None,
                    out,
                )
            }
            ExtMessage::Close(object) => {
                match object {
                    ExtObject::Statement(name) => {
                        self.prepared.remove(name);
                    }
                    ExtObject::Portal(name) => {
                        self.portals.remove(name);
                    }
                }
                wire::message(out, b'3', |_| {})?;
                Ok(Flow::Done)
            }
        }
    }

    fn flush(&mut self, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
        Ok(Flow::Done)
    }

    fn sync(&mut self, _out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if self.tx_status == TxStatus::Failed {
            self.tx_status = TxStatus::Idle;
            self.tx_buffer.clear();
        }
        Ok(Flow::Done)
    }

    fn refuse(&mut self, error: &PgError, out: &mut Vec<u8>) -> Result<(), PgError> {
        if self.tx_status == TxStatus::InTransaction {
            self.tx_status = TxStatus::Failed;
        }
        wire::error_response(out, error)
    }
}

// -----------------------------------------------------------------------------
// Unified native `Q`/`C`/`R`/`H` + local owner async handlers
// -----------------------------------------------------------------------------

struct DaemonContext {
    db: Arc<Database>,
    pool: Arc<DbExecutorPool>,
    gate: Arc<SessionGate>,
    lifecycle: Arc<Lifecycle>,
    metrics: Arc<DaemonMetrics>,
    budget: Arc<Budget>,
    pg_roles: Arc<StoredRoles>,
    pg_tls: Option<PgTls>,
    native_mtls: Option<Arc<NativeMtls>>,
    peer_keys: Keys,
    node_id: u64,
    peer_ids: Vec<u64>,
    peer_addrs: BTreeMap<u64, String>,
    deadline: Duration,
    mock_nonce: [u8; 32],
    time_zone: String,
    cut: AtomicBool,
}

impl DaemonContext {
    fn reload_tls(&self) -> anyhow::Result<()> {
        let mut reloaded_any = false;
        if let Some(pg_tls) = &self.pg_tls {
            pg_tls.reload()?;
            reloaded_any = true;
        }
        if let Some(native_mtls) = &self.native_mtls {
            native_mtls.reload()?;
            reloaded_any = true;
        }
        if self.peer_keys.tls_files().is_some() {
            self.peer_keys.reload()?;
            reloaded_any = true;
        }
        ensure!(
            reloaded_any,
            "this daemon has no TLS files configured to reload"
        );
        Ok(())
    }
}

fn current_core_idx() -> usize {
    hyper_rt::registry::current_shard().map_or(0, usize::from)
}

async fn handle_pg_connection(stream: TcpStream, ctx: Arc<DaemonContext>) {
    let peer = stream.peer_addr().ok();
    let seed = match pg_seed() {
        Ok(s) => s,
        Err(e) => {
            log_ended(peer, crate::postgres::listener::Ended::NoRandomness(e));
            return;
        }
    };
    let tls_material: Option<Arc<PgTlsMaterial>> = match &ctx.pg_tls {
        Some(pg_tls) => {
            thread_local! {
                static SHARD_PG_TLS: RefCell<Option<(u64, Arc<PgTlsMaterial>)>> = const { RefCell::new(None) };
            }
            match SHARD_PG_TLS.with(|cache| pg_tls.snapshot_cached(cache)) {
                Ok(m) => Some(m),
                Err(e) => {
                    log_ended(
                        peer,
                        crate::postgres::listener::Ended::Tls(format!("{e:#}")),
                    );
                    return;
                }
            }
        }
        None => None,
    };
    let config = PgSessionConfig {
        tls: tls_material.as_ref().map(|m| m.binding()),
        time_zone: ctx.time_zone.clone(),
        mock_nonce: ctx.mock_nonce,
    };
    let permit = ctx.gate.try_admit(current_core_idx(), Protocol::Pg);
    let db = Arc::clone(&ctx.db);
    let pool = Arc::clone(&ctx.pool);
    let lifecycle = Arc::clone(&ctx.lifecycle);
    let metrics = Arc::clone(&ctx.metrics);
    let deadline = ctx.deadline;
    let mut session = PgSession::new(config, seed).with_database(Box::new(move |_startup| {
        Ok(Box::new(DatabaseStatements::new(
            db, pool, lifecycle, metrics, deadline,
        )))
    }));
    let admitted = match &permit {
        Ok(_) => true,
        Err(refused) => {
            session.refuse(refused.to_pg_error());
            false
        }
    };
    let ended = drive_pg_session(
        stream,
        session,
        &*ctx.pg_roles,
        &ctx.budget,
        admitted,
        tls_material,
    )
    .await;
    drop(permit);
    log_ended(peer, ended);
}

fn keyed_hmac(secret: &[u8]) -> anyhow::Result<Hmac<Sha256>> {
    <Hmac<Sha256> as Mac>::new_from_slice(secret).map_err(|e| anyhow!("HMAC key: {e}"))
}

async fn read_u32_frame(stream: &mut AsyncStream, max: usize) -> anyhow::Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    if !stream.read_exact(&mut len_buf).await? {
        return Ok(None);
    }
    let len = usize::try_from(u32::from_le_bytes(len_buf))?;
    amphora_api::bound("native frame", len, max)?;
    let mut payload = vec![0u8; len];
    if !stream.read_exact(&mut payload).await? {
        bail!("connection ended inside frame");
    }
    Ok(Some(payload))
}

async fn write_u32_frame(stream: &mut AsyncStream, bytes: &[u8]) -> anyhow::Result<()> {
    let len = u32::try_from(bytes.len())?;
    let mut framed = Vec::with_capacity(bytes.len().saturating_add(4));
    framed.extend_from_slice(&len.to_le_bytes());
    framed.extend_from_slice(bytes);
    stream.write_all(&framed).await
}

async fn read_crlf_line(
    stream: &mut AsyncStream,
    buf: &mut Vec<u8>,
) -> anyhow::Result<Option<String>> {
    let mut chunk = [0u8; 512];
    loop {
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let line_bytes: Vec<u8> = buf.drain(..=pos).collect();
            let trimmed = line_bytes
                .strip_suffix(b"\n")
                .unwrap_or(&line_bytes)
                .strip_suffix(b"\r")
                .unwrap_or_else(|| line_bytes.strip_suffix(b"\n").unwrap_or(&line_bytes));
            let text = std::str::from_utf8(trimmed)
                .map_err(|_| anyhow!("control request is not UTF-8"))?;
            return Ok(Some(text.to_owned()));
        }
        ensure!(buf.len() <= LINE_MAX, "line exceeds {LINE_MAX} bytes");
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            let text = std::str::from_utf8(buf)
                .map_err(|_| anyhow!("control request is not UTF-8"))?
                .trim_end_matches(['\r', '\n'])
                .to_owned();
            buf.clear();
            return Ok(Some(text));
        }
        buf.extend_from_slice(chunk.get(..n).unwrap_or_default());
    }
}

fn run_native_sql_tables(
    conn: &crate::sql::Connection<'_>,
    statements: Vec<Statement>,
) -> anyhow::Result<Vec<Table>> {
    let mut out = Vec::with_capacity(statements.len());
    for (idx, stmt) in statements.into_iter().enumerate() {
        let map_err = |e: crate::sql::Error| -> anyhow::Error {
            match e {
                crate::sql::Error::Refusal(r) => r.into(),
                other => {
                    amphora_api::invalid(&format!("statement {idx}"), &other.to_string()).into()
                }
            }
        };
        let columns = conn.column_names(&stmt.sql).map_err(map_err)?;
        let mut rows = Vec::new();
        let mut prepared = conn.prepare(&stmt.sql).map_err(map_err)?;
        prepared
            .each(stmt.params, |vals| {
                rows.push(vals);
                Ok(true)
            })
            .map_err(map_err)?;
        drop(prepared);
        out.push(Table {
            columns,
            rows,
            affected: conn.changes(),
            last_insert_rowid: conn.last_insert_rowid(),
        });
    }
    Ok(out)
}

async fn run_native_q_loop(
    stream: &mut AsyncStream,
    ctx: &Arc<DaemonContext>,
    protocol: Protocol,
    refused_admission: Option<Refused>,
) -> anyhow::Result<()> {
    let mut agreed: Option<u32> = None;
    while let Some(bytes) = read_u32_frame(stream, amphora_api::REQUEST_MAX).await? {
        if let Some(refused) = &refused_admission {
            let answer =
                postcard::to_allocvec(&SqlAnswer::Refused(Refusal::from(refused.clone())))?;
            write_u32_frame(stream, &answer).await?;
            return Ok(());
        }
        let request = match postcard::from_bytes::<SqlRequest>(&bytes) {
            Ok(req) => req,
            Err(err) => {
                let refusal = amphora_api::invalid("SQL request", &err.to_string());
                let frame = postcard::to_allocvec(&SqlAnswer::Refused(refusal))?;
                write_u32_frame(stream, &frame).await?;
                continue;
            }
        };
        let answer_frames: Vec<Vec<u8>> = match request {
            SqlRequest::Hello { oldest, newest } => {
                let both = newest.min(SQL_VERSION);
                if both < oldest.max(SQL_VERSION_MIN) {
                    let refusal = amphora_api::invalid(
                        "SQL versions",
                        &format!(
                            "client speaks {oldest}..={newest}, server speaks {SQL_VERSION_MIN}..={SQL_VERSION}"
                        ),
                    );
                    vec![postcard::to_allocvec(&SqlAnswer::Refused(refusal))?]
                } else {
                    agreed = Some(both);
                    vec![postcard::to_allocvec(&SqlAnswer::Agreed(both))?]
                }
            }
            _ if agreed.is_none() => {
                let refusal = amphora_api::invalid("SQL request", "asked before Hello");
                vec![postcard::to_allocvec(&SqlAnswer::Refused(refusal))?]
            }
            SqlRequest::Write(statements) => {
                let started = Instant::now();
                let res = execute_native_async(ctx, true, statements).await;
                ctx.metrics
                    .query_finished(protocol, res.is_ok(), started.elapsed());
                encode_sql_answer(res, agreed.unwrap_or(SQL_VERSION))?
            }
            SqlRequest::Read(statement) => {
                let started = Instant::now();
                let res = execute_native_async(ctx, false, vec![statement]).await;
                ctx.metrics
                    .query_finished(protocol, res.is_ok(), started.elapsed());
                encode_sql_answer(res, agreed.unwrap_or(SQL_VERSION))?
            }
        };
        for frame in answer_frames {
            write_u32_frame(stream, &frame).await?;
        }
    }
    Ok(())
}

async fn execute_native_async(
    ctx: &Arc<DaemonContext>,
    is_write: bool,
    statements: Vec<Statement>,
) -> Result<Vec<Table>, Refusal> {
    let guard = ctx.lifecycle.enter_in_flight().map_err(Refusal::from)?;
    let db = Arc::clone(&ctx.db);
    let deadline = ctx.deadline;
    let rx = ctx
        .pool
        .run_async(move || {
            let _guard = guard;
            let until = Instant::now()
                .checked_add(deadline)
                .unwrap_or_else(Instant::now);
            if is_write {
                db.call(until, AnswerMax::bytes(amphora_api::RESULT_MAX), move |c| {
                    run_native_sql_tables(c, statements)
                })
            } else {
                db.query(until, AnswerMax::bytes(amphora_api::RESULT_MAX), move |c| {
                    run_native_sql_tables(c, statements)
                })
            }
        })
        .map_err(Refusal::from)?;
    match rx.await {
        Ok(res) => res,
        Err(_) => Err(Refusal::Unavailable("database worker closed".to_owned())),
    }
}

fn encode_sql_answer(
    res: Result<Vec<Table>, Refusal>,
    version: u32,
) -> anyhow::Result<Vec<Vec<u8>>> {
    match res {
        Ok(mut tables) => {
            let whole = postcard::to_allocvec(&SqlAnswer::Tables(tables.clone()))?;
            if whole.len() <= amphora_api::RESULT_MAX || version < 2 {
                if whole.len() > amphora_api::RESULT_MAX {
                    let refusal = Refusal::TooLarge {
                        what: "a SQL answer".to_owned(),
                        size: whole.len(),
                        limit: amphora_api::RESULT_MAX,
                    };
                    return Ok(vec![postcard::to_allocvec(&SqlAnswer::Refused(refusal))?]);
                }
                return Ok(vec![whole]);
            }
            // Stream oversized answers in bounded `SqlAnswer::Rows` chunks for protocol >= 2.
            let mut frames = Vec::new();
            for (stmt_idx, table) in tables.iter_mut().enumerate() {
                let all_rows = std::mem::take(&mut table.rows);
                let mut batch = Vec::new();
                for row in all_rows {
                    batch.push(row);
                    let probe = postcard::to_allocvec(&SqlAnswer::Rows {
                        statement: u32::try_from(stmt_idx).unwrap_or(u32::MAX),
                        rows: batch.clone(),
                    })?;
                    if probe.len() >= amphora_api::RESULT_MAX.checked_div(2).unwrap_or(1) {
                        frames.push(probe);
                        batch.clear();
                    }
                }
                if !batch.is_empty() {
                    frames.push(postcard::to_allocvec(&SqlAnswer::Rows {
                        statement: u32::try_from(stmt_idx).unwrap_or(u32::MAX),
                        rows: batch,
                    })?);
                }
            }
            frames.push(postcard::to_allocvec(&SqlAnswer::Tables(tables))?);
            Ok(frames)
        }
        Err(refusal) => {
            let adapted = if version >= SQL_VERSION_SERIALIZATION {
                refusal
            } else {
                refusal.without_serialization()
            };
            Ok(vec![postcard::to_allocvec(&SqlAnswer::Refused(adapted))?])
        }
    }
}

fn run_control_command(ctx: &Arc<DaemonContext>, line: &str) -> anyhow::Result<String> {
    let (op, rest) = line.split_once(' ').unwrap_or((line, ""));
    let until = Instant::now()
        .checked_add(ctx.deadline)
        .unwrap_or_else(Instant::now);
    match op {
        "status" => {
            let ready = ctx.lifecycle.is_ready();
            let state = ctx.lifecycle.state().as_str();
            if let Some(replica) = ctx.db.replica() {
                let s = replica.status().map_err(|e| anyhow!("{e:?}"))?;
                let voters = s
                    .voters
                    .iter()
                    .map(u64::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                let learners = if s.learners.is_empty() {
                    "-".to_owned()
                } else {
                    s.learners
                        .iter()
                        .map(u64::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                };
                let fenced = s
                    .fenced
                    .as_deref()
                    .map_or_else(|| "-".to_owned(), |f| f.replace(' ', "_"));
                Ok(format!(
                    "node={} leader={} term={} applied={} durable={} voters={voters} fenced={fenced} learners={learners} ready={ready} state={state}",
                    s.node_id, s.leader, s.term, s.applied, s.durable_commit
                ))
            } else {
                Ok(format!(
                    "node={} leader={} term=1 applied=0 durable=0 voters={} fenced=- learners=- ready={ready} state={state}",
                    ctx.node_id, ctx.node_id, ctx.node_id
                ))
            }
        }
        "exec" => {
            let _guard = ctx.lifecycle.enter_in_flight()?;
            let sql = rest.to_owned();
            ctx.db
                .call(until, AnswerMax::fixed(), move |c| {
                    c.execute_batch(&sql)?;
                    Ok(())
                })
                .map_err(|e| anyhow!("refused write: {e:?}"))?;
            Ok(String::new())
        }
        "count" => {
            let _guard = ctx.lifecycle.enter_in_flight()?;
            let sql = rest.to_owned();
            let n = ctx
                .db
                .query(until, AnswerMax::fixed(), move |c| {
                    Ok(c.query_row(&sql, [], |r| r.get::<_, i64>(0usize))?)
                })
                .map_err(|e| anyhow!("refused read: {e:?}"))?;
            Ok(n.to_string())
        }
        "reload" => match ctx.reload_tls() {
            Ok(()) => {
                ctx.lifecycle.record_reload(true);
                Ok(String::new())
            }
            Err(err) => {
                ctx.lifecycle.record_reload(false);
                Err(err)
            }
        },
        "leader" => {
            let wait_ms: u64 = rest.trim().parse().context("leader WAIT_MS")?;
            if let Some(replica) = ctx.db.replica() {
                let wait_until = Instant::now()
                    .checked_add(Duration::from_millis(wait_ms))
                    .unwrap_or_else(Instant::now);
                let s = replica
                    .wait_leader(0, wait_until)
                    .map_err(|e| anyhow!("no leader within {wait_ms} ms: {e:?}"))?;
                let addr = ctx.peer_addrs.get(&s.leader).map_or("-", String::as_str);
                Ok(format!("leader={} addr={addr} term={}", s.leader, s.term))
            } else {
                Ok(format!("leader={} addr=- term=1", ctx.node_id))
            }
        }
        "member" => {
            let replica = ctx
                .db
                .replica()
                .ok_or_else(|| anyhow!("member changes require replicated mode"))?;
            let tokens: Vec<&str> = rest.split_whitespace().collect();
            let change = match tokens.as_slice() {
                ["replace", add_s, rem_s] => MemberChange::Replace {
                    add: add_s.parse()?,
                    remove: rem_s.parse()?,
                },
                ["add", n] => MemberChange::AddLearner(n.parse()?),
                ["promote", n] => MemberChange::Promote(n.parse()?),
                ["demote", n] => MemberChange::Demote(n.parse()?),
                ["remove", n] => MemberChange::Remove(n.parse()?),
                _ => bail!("member add|promote|demote|remove NODE | member replace ADD REMOVE"),
            };
            let s = replica
                .change(change, until)
                .map_err(|e| anyhow!("membership change refused: {e:?}"))?;
            let list = |v: &[u64]| v.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
            Ok(format!(
                "voters={} learners={}",
                list(&s.voters),
                list(&s.learners)
            ))
        }
        other => bail!("unknown request {other:?} (status, exec, count, reload, leader, member)"),
    }
}

async fn run_control_loop(
    stream: &mut AsyncStream,
    ctx: &Arc<DaemonContext>,
    protocol: Protocol,
    refused_admission: Option<Refused>,
) -> anyhow::Result<()> {
    let mut buf = Vec::new();
    while let Some(line) = read_crlf_line(stream, &mut buf).await? {
        if let Some(refused) = &refused_admission {
            let reply = format!("err {refused}\n");
            stream.write_all(reply.as_bytes()).await?;
            return Ok(());
        }
        let started = Instant::now();
        let ctx_clone = Arc::clone(ctx);
        let line_owned = line;
        let rx = match ctx
            .pool
            .run_async(move || run_control_command(&ctx_clone, &line_owned))
        {
            Ok(rx) => rx,
            Err(refused) => {
                let reply = format!("err {refused}\n");
                stream.write_all(reply.as_bytes()).await?;
                return Ok(());
            }
        };
        let outcome = match rx.await {
            Ok(res) => res,
            Err(_) => Err(anyhow!("database worker closed")),
        };
        ctx.metrics
            .query_finished(protocol, outcome.is_ok(), started.elapsed());
        let reply = match outcome {
            Ok(val) if val.is_empty() => "ok\n".to_owned(),
            Ok(val) => format!("ok {val}\n"),
            Err(err) => format!("err {}\n", format!("{err:#}").replace(['\n', '\r'], " ")),
        };
        stream.write_all(reply.as_bytes()).await?;
    }
    Ok(())
}

async fn run_peer_records_loop(
    stream: &mut AsyncStream,
    ctx: &Arc<DaemonContext>,
) -> anyhow::Result<()> {
    let mut from_buf = [0u8; 8];
    if !stream.read_exact(&mut from_buf).await? {
        return Ok(());
    }
    let from = u64::from_le_bytes(from_buf);
    ensure!(
        from != ctx.node_id && ctx.peer_ids.contains(&from),
        "records from {from}, not a configured peer"
    );
    let replica = ctx
        .db
        .replica()
        .ok_or_else(|| anyhow!("no replica configured"))?;
    loop {
        let wire_max = replica.wire_bytes();
        let Some(bytes) = read_u32_frame(stream, wire_max).await? else {
            return Ok(());
        };
        if ctx.cut.load(Ordering::Relaxed) {
            continue;
        }
        let replica_clone = replica.clone();
        let deadline = ctx.deadline;
        let Ok(rx) = ctx.pool.run_async(move || {
            let until = Instant::now()
                .checked_add(deadline)
                .unwrap_or_else(Instant::now);
            let _ = replica_clone.receive(from, bytes, until);
        }) else {
            continue;
        };
        let _ = rx.await;
    }
}

async fn handle_native_connection(tcp: TcpStream, ctx: Arc<DaemonContext>) {
    let mut stream = match &ctx.native_mtls {
        Some(mtls) => {
            let Ok(material) = mtls.snapshot() else {
                return;
            };
            match AsyncMtlsStream::accept(tcp, &material).await {
                Ok(tls) => AsyncStream::Mtls(Box::new(tls)),
                Err(error) => {
                    tracing::info!(target: TARGET, event = "native_mtls_failed", error = %format!("{error:#}"));
                    return;
                }
            }
        }
        None => AsyncStream::Tcp(tcp),
    };
    let mut kind = [0u8; 1];
    match stream.read_exact(&mut kind).await {
        Ok(true) => {}
        _ => return,
    }
    // Challenge-response HMAC-SHA256 authentication matching `crate::serve`.
    let mut nonce = [0u8; NONCE];
    if getrandom::fill(&mut nonce).is_err() {
        return;
    }
    if stream.write_all(&nonce).await.is_err() {
        return;
    }
    let mut tag = [0u8; TAG];
    match stream.read_exact(&mut tag).await {
        Ok(true) => {}
        _ => return,
    }
    let Ok(mut check) = keyed_hmac(ctx.peer_keys.secret_bytes()) else {
        return;
    };
    check.update(&nonce);
    check.update(&kind);
    if check.verify_slice(&tag).is_err() {
        return;
    }
    match kind {
        [RECORDS] | [CONTROL] => {
            let _ = run_peer_records_loop(&mut stream, &ctx).await;
        }
        [SQL] => {
            let permit = ctx.gate.try_admit(current_core_idx(), Protocol::Native);
            let refused = permit.as_ref().err().cloned();
            let _ = run_native_q_loop(&mut stream, &ctx, Protocol::Native, refused).await;
            drop(permit);
        }
        [CLIENT] => {
            let permit = ctx.gate.try_admit(current_core_idx(), Protocol::Native);
            let refused = permit.as_ref().err().cloned();
            let _ = run_control_loop(&mut stream, &ctx, Protocol::Native, refused).await;
            drop(permit);
        }
        _ => {}
    }
}

async fn handle_local_connection(local: LocalStream, ctx: Arc<DaemonContext>) {
    // Kernel peer authentication: require same OS user as the daemon process.
    let Ok(expected_user) = hyper_rt::local::current_user() else {
        return;
    };
    let Ok(peer) = local.peer() else {
        return;
    };
    if peer.user != expected_user {
        tracing::warn!(target: TARGET, event = "local_peer_rejected", "local peer user mismatch");
        return;
    }
    let mut stream = AsyncStream::Local(local);
    let mut kind = [0u8; 1];
    match stream.read_exact(&mut kind).await {
        Ok(true) => {}
        _ => return,
    }
    let permit = ctx.gate.try_admit(current_core_idx(), Protocol::Local);
    let refused = permit.as_ref().err().cloned();
    match kind {
        [SQL] => {
            let _ = run_native_q_loop(&mut stream, &ctx, Protocol::Local, refused).await;
        }
        [CLIENT] => {
            let _ = run_control_loop(&mut stream, &ctx, Protocol::Local, refused).await;
        }
        _ => {}
    }
    drop(permit);
}

// -----------------------------------------------------------------------------
// Daemon handle & startup / graceful shutdown
// -----------------------------------------------------------------------------

fn load_or_create_secret(data_dir: &Path) -> anyhow::Result<Vec<u8>> {
    let path = data_dir.join("secret");
    if path.exists() {
        let mut bytes = std::fs::read(&path)
            .with_context(|| format!("reading cluster secret {}", path.display()))?;
        while bytes.last().is_some_and(u8::is_ascii_whitespace) {
            bytes.pop();
        }
        ensure!(
            bytes.len() >= SECRET_MIN,
            "{} must hold at least {SECRET_MIN} bytes",
            path.display()
        );
        return Ok(bytes);
    }
    let mut raw = [0u8; SECRET_MIN];
    getrandom::fill(&mut raw).map_err(|e| anyhow!("generating secret: {e}"))?;
    let mut hex = String::with_capacity(SECRET_MIN.saturating_mul(2));
    for b in raw {
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    std::fs::write(&path, hex.as_bytes())
        .with_context(|| format!("writing cluster secret {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(hex.into_bytes())
}

fn prepare_local_socket_path(path: &Path, deadline: Duration) -> anyhow::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating socket directory {}", parent.display()))?;
    }
    if path.exists() {
        // Probe whether a live owner is already listening before removing a stale socket file.
        if LocalOwnerClient::connect(path, deadline).is_ok() {
            bail!(
                "another amphora owner is already listening on {}",
                path.display()
            );
        }
        std::fs::remove_file(path)
            .with_context(|| format!("removing stale local socket {}", path.display()))?;
    }
    Ok(())
}

/// Event-driven future that resolves when a replica's outgoing queue has records ready, the
/// replica ends/fences, or the daemon signals relay teardown — zero polling, zero sleep.
struct ReplicaDrainReady<'a> {
    replica: &'a ReplicaHandle,
    limit: usize,
    stop: &'a mut OneshotReceiver<()>,
}

impl Future for ReplicaDrainReady<'_> {
    type Output = Option<Result<Vec<amphora_api::replication::Outbound>, Refusal>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if Pin::new(&mut *self.stop).poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        match self.replica.drain(self.limit) {
            Ok(records) if !records.is_empty() => return Poll::Ready(Some(Ok(records))),
            Err(err) => return Poll::Ready(Some(Err(err))),
            Ok(_) => {}
        }
        if let Err(err) = self.replica.listen(cx.waker().clone()) {
            return Poll::Ready(Some(Err(err)));
        }
        match self.replica.drain(self.limit) {
            Ok(records) if !records.is_empty() => Poll::Ready(Some(Ok(records))),
            Err(err) => Poll::Ready(Some(Err(err))),
            Ok(_) => Poll::Pending,
        }
    }
}

/// Running unified thread-per-core Amphora daemon hosting PG wire, native `Q`/`C`/`R`/`H`,
/// local `AF_UNIX` owner socket, and `/metrics` over one canonical [`Database`].
pub struct Daemon {
    ctx: Arc<DaemonContext>,
    pg_serving: Option<Serving>,
    native_serving: Option<Serving>,
    metrics_serving: Option<Serving>,
    local_path: Option<PathBuf>,
    runtime: Option<Runtime>,
    peer_queues: Vec<Arc<PeerQueue>>,
    peer_threads: Vec<JoinHandle<()>>,
    relay_stop: Option<OneshotSender<()>>,
}

impl Daemon {
    /// Starts all enabled protocol listeners over one shared `hyper-rt` multi-shard runtime and
    /// one canonical [`Database`].
    pub fn start(spec: ServerSpec) -> anyhow::Result<Self> {
        std::fs::create_dir_all(&spec.data_dir)
            .with_context(|| format!("creating data directory {}", spec.data_dir.display()))?;
        let until = Instant::now()
            .checked_add(spec.deadline)
            .unwrap_or_else(Instant::now);
        let state_db = spec.data_dir.join("state.db");
        let raft_log = spec.data_dir.join("raft.log");

        let (db, node_id, peer_ids, peer_addrs, peer_members) = match &spec.cluster {
            ClusterMode::SingleVoterLocal => {
                let db = if raft_log.exists() {
                    let replica_cfg = ReplicaConfig {
                        node_id: 1,
                        voters: vec![1],
                        learners: Vec::new(),
                        bootstrap: None,
                    };
                    let opened = Database::open_replicated_with_policy(
                        &state_db,
                        &raft_log,
                        replica_cfg,
                        Durability::Persisted,
                        QuorumPolicy::default(),
                        until,
                    )
                    .map_err(|e| anyhow!("opening local replica: {e:?}"))?;
                    if let Some(handle) = opened.replica() {
                        let _ = handle.wait_leader(0, until);
                    }
                    opened
                } else {
                    Database::open(&state_db, until)
                        .map_err(|e| anyhow!("opening database {}: {e:?}", state_db.display()))?
                };
                (db, 1u64, vec![1u64], BTreeMap::new(), Vec::new())
            }
            ClusterMode::Replicated {
                node_id,
                voters,
                peers,
                durability,
                quorum_guard,
                ..
            } => {
                let learners = if voters.contains(node_id) {
                    Vec::new()
                } else {
                    vec![*node_id]
                };
                let replica_cfg = ReplicaConfig {
                    node_id: *node_id,
                    voters: voters.clone(),
                    learners,
                    bootstrap: None,
                };
                let policy = if *quorum_guard {
                    QuorumPolicy::strict()
                } else {
                    QuorumPolicy::default()
                };
                let db = Database::open_replicated_with_policy(
                    &state_db,
                    &raft_log,
                    replica_cfg,
                    durability.clone(),
                    policy,
                    until,
                )
                .map_err(|e| anyhow!("opening replicated node {node_id}: {e:?}"))?;
                let peer_ids: Vec<u64> = peers.iter().map(|m| m.node).collect();
                let peer_addrs: BTreeMap<u64, String> =
                    peers.iter().map(|m| (m.node, m.addr.clone())).collect();
                (db, *node_id, peer_ids, peer_addrs, peers.clone())
            }
        };

        let secret = match spec.cluster_secret {
            Some(s) => {
                ensure!(
                    s.len() >= SECRET_MIN,
                    "cluster secret must be at least {SECRET_MIN} bytes"
                );
                s
            }
            None => load_or_create_secret(&spec.data_dir)?,
        };

        let (pg_tls, native_mtls, peer_keys) = match &spec.tls {
            Some(paths) => {
                let pg_tls = PgTls::from_pem_files(&paths.cert, &paths.key)?;
                let (native_mtls, peer_keys) = match &paths.roots {
                    Some(roots) => {
                        let files = TlsFiles {
                            cert: paths.cert.clone(),
                            key: paths.key.clone(),
                            roots: roots.clone(),
                        };
                        let mtls = NativeMtls::from_files(&files)?;
                        let keys = Keys::from_tls_files(secret, &files)?;
                        (Some(mtls), keys)
                    }
                    None => (None, Keys::plain(secret)),
                };
                (Some(pg_tls), native_mtls, peer_keys)
            }
            None => (None, None, Keys::plain(secret)),
        };

        let pg_roles = match spec.pg_roles {
            Some(roles) => Arc::new(roles),
            None => Arc::new(StoredRoles::single_user(
                DEFAULT_PG_USER,
                DEFAULT_PG_PASSWORD,
                true,
            )?),
        };

        let shard_count = spec.cores.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1)
        });
        let shard_count = shard_count.clamp(1, hyper_rt::registry::MAX_SHARDS.max(1));

        let budget = crate::memory::process();
        let lifecycle = Arc::new(Lifecycle::new());
        let metrics = Arc::new(DaemonMetrics::new());
        let gate = SessionGate::new(
            shard_count,
            spec.session_budget_override,
            Arc::clone(&budget),
            Arc::clone(&lifecycle),
            Arc::clone(&metrics),
        )?;
        let session_limit = usize::try_from(gate.current_limit()).unwrap_or(128);
        let tasks_per_shard = session_limit.saturating_mul(2).saturating_add(16);
        let rt_config = build_runtime_config(shard_count, tasks_per_shard)?;
        let runtime = Runtime::start(&rt_config)
            .map_err(|e| anyhow!("starting hyper-rt daemon runtime: {e}"))?;

        let pool = DbExecutorPool::start(shard_count, session_limit.saturating_mul(4))?;
        let mut mock_nonce = [0u8; 32];
        getrandom::fill(&mut mock_nonce).map_err(|e| anyhow!("mock nonce: {e}"))?;
        let ctx = Arc::new(DaemonContext {
            db: Arc::new(db),
            pool,
            gate,
            lifecycle: Arc::clone(&lifecycle),
            metrics: Arc::clone(&metrics),
            budget: Arc::clone(&budget),
            pg_roles,
            pg_tls,
            native_mtls,
            peer_keys,
            node_id,
            peer_ids,
            peer_addrs,
            deadline: spec.deadline,
            mock_nonce,
            time_zone: std::env::var("TZ").unwrap_or_else(|_| "UTC".to_owned()),
            cut: AtomicBool::new(false),
        });

        let conn_budget_cap = u64::from(ctx.gate.current_limit())
            .saturating_mul(2)
            .saturating_add(16);
        let backlog = u32::try_from(conn_budget_cap).unwrap_or(u32::MAX).max(16);

        let pg_serving = match spec.pg_listen {
            Some(addr) => {
                let conn_budget = ConnectionBudget::new(conn_budget_cap)
                    .map_err(|e| anyhow!("PG connection budget: {e}"))?;
                let handler_ctx = Arc::clone(&ctx);
                let serving =
                    hyper_rt::tcp::serve(&runtime, addr, backlog, conn_budget, move |stream| {
                        handle_pg_connection(stream, Arc::clone(&handler_ctx))
                    })
                    .map_err(|e| anyhow!("binding PG listener on {addr}: {e}"))?;
                Some(serving)
            }
            None => None,
        };

        let native_serving = match spec.native_listen {
            Some(addr) => {
                let conn_budget = ConnectionBudget::new(conn_budget_cap)
                    .map_err(|e| anyhow!("native connection budget: {e}"))?;
                let handler_ctx = Arc::clone(&ctx);
                let serving =
                    hyper_rt::tcp::serve(&runtime, addr, backlog, conn_budget, move |stream| {
                        handle_native_connection(stream, Arc::clone(&handler_ctx))
                    })
                    .map_err(|e| anyhow!("binding native listener on {addr}: {e}"))?;
                Some(serving)
            }
            None => None,
        };

        let metrics_serving = match spec.metrics_listen {
            Some(addr) => {
                let conn_budget = ConnectionBudget::new(conn_budget_cap)
                    .map_err(|e| anyhow!("metrics connection budget: {e}"))?;
                let metrics_ctx = Arc::new(MetricsContext {
                    lifecycle: Arc::clone(&ctx.lifecycle),
                    metrics: Arc::clone(&ctx.metrics),
                    budget: Arc::clone(&ctx.budget),
                    replica: ctx.db.replica(),
                });
                let serving =
                    hyper_rt::tcp::serve(&runtime, addr, backlog, conn_budget, move |stream| {
                        serve_http_connection(stream, Arc::clone(&metrics_ctx))
                    })
                    .map_err(|e| anyhow!("binding metrics listener on {addr}: {e}"))?;
                Some(serving)
            }
            None => None,
        };

        let local_path = match spec.local_owner {
            Some(endpoint) => {
                prepare_local_socket_path(&endpoint.path, spec.deadline)?;
                let shard0 = *runtime
                    .shard_ids()
                    .first()
                    .ok_or_else(|| anyhow!("runtime has no shards"))?;
                let sock_path = endpoint.path.clone();
                let local_ctx = Arc::clone(&ctx);
                let (bound_tx, bound_rx) = std::sync::mpsc::sync_channel::<Result<(), String>>(1);
                runtime
                    .spawn_on(shard0, async move {
                        let listener = match LocalListener::bind(&sock_path, backlog) {
                            Ok(l) => {
                                let _ = bound_tx.send(Ok(()));
                                l
                            }
                            Err(err) => {
                                let _ = bound_tx.send(Err(format!("{err}")));
                                return;
                            }
                        };
                        while let Some(accepted) =
                            race_shutdown(&local_ctx.lifecycle, listener.accept()).await
                        {
                            match accepted {
                                Ok(stream) => {
                                    let conn_ctx = Arc::clone(&local_ctx);
                                    let _ = hyper_rt::futures::spawn_detached(async move {
                                        handle_local_connection(stream, conn_ctx).await;
                                    });
                                }
                                Err(err) => {
                                    tracing::warn!(target: TARGET, event = "local_accept_err", %err);
                                    break;
                                }
                            }
                        }
                    })
                    .map_err(|e| anyhow!("spawning local listener: {e}"))?;
                match bound_rx.recv() {
                    Ok(Ok(())) => Some(endpoint.path),
                    Ok(Err(err)) => bail!(
                        "binding local owner socket {}: {err}",
                        endpoint.path.display()
                    ),
                    Err(_) => bail!("local owner listener exited before binding"),
                }
            }
            None => None,
        };

        // Start event-driven peer outbound relay for replicated clusters using learned
        // `OutgoingBound` (zero picked `OUTGOING_MESSAGES = 4096`) and `ReplicaHandle::listen`.
        let mut peer_queues = Vec::new();
        let mut peer_threads = Vec::new();
        let relay_stop = if let Some(replica) = ctx.db.replica()
            && peer_members.iter().any(|m| m.node != node_id)
        {
            let mut routes: BTreeMap<(u64, Route), Arc<PeerQueue>> = BTreeMap::new();
            for m in peer_members.iter().filter(|m| m.node != node_id) {
                for (route, kind, label) in [
                    (Route::Log, RECORDS, "peer"),
                    (Route::Control, CONTROL, "peer-control"),
                ] {
                    let q = PeerQueue::new();
                    let rx = Arc::clone(&q);
                    let (addr, keys, deadline) =
                        (m.addr.clone(), ctx.peer_keys.clone(), ctx.deadline);
                    let th = std::thread::Builder::new()
                        .name(format!("amphora-daemon-{label}-{}", m.node))
                        .spawn(move || to_peer(node_id, &addr, &keys, deadline, kind, &rx))?;
                    peer_queues.push(Arc::clone(&q));
                    peer_threads.push(th);
                    routes.insert((m.node, route), q);
                }
            }
            let route_count = routes.len().max(1);
            let relay_ctx = Arc::clone(&ctx);
            let (stop_tx, mut stop_rx) =
                oneshot::<()>().map_err(|e| anyhow!("creating relay stop channel: {e}"))?;
            let shard0 = *runtime
                .shard_ids()
                .first()
                .ok_or_else(|| anyhow!("runtime has no shards"))?;
            runtime
                .spawn_on(shard0, async move {
                    loop {
                        let Ok(learned) = replica.outgoing_limits() else {
                            relay_ctx.lifecycle.mark_fenced();
                            break;
                        };
                        let Some(drained) = ReplicaDrainReady {
                            replica: &replica,
                            limit: learned.messages,
                            stop: &mut stop_rx,
                        }
                        .await
                        else {
                            break;
                        };
                        let out = match drained {
                            Ok(records) => records,
                            Err(_) => {
                                relay_ctx.lifecycle.mark_fenced();
                                break;
                            }
                        };
                        let peer_limit = per_peer_bound(learned, route_count);
                        for record in out {
                            if relay_ctx.cut.load(Ordering::Relaxed) {
                                continue;
                            }
                            if let Some(q) = routes.get(&(record.to, record.route)) {
                                let _ = q.try_push(record.bytes, peer_limit);
                            }
                        }
                    }
                    for q in routes.values() {
                        q.close();
                    }
                })
                .map_err(|e| anyhow!("spawning peer relay task: {e}"))?;
            Some(stop_tx)
        } else {
            None
        };

        if spec.install_signals {
            let shard0 = *runtime
                .shard_ids()
                .first()
                .ok_or_else(|| anyhow!("runtime has no shards"))?;
            let sig_stream =
                subscribe_signals().map_err(|e| anyhow!("subscribing to OS signals: {e}"))?;
            let sig_ctx = Arc::clone(&ctx);
            runtime
                .spawn_on(shard0, async move {
                    let lc = Arc::clone(&sig_ctx.lifecycle);
                    run_signal_loop(sig_stream, lc, move || sig_ctx.reload_tls()).await;
                })
                .map_err(|e| anyhow!("spawning signal loop: {e}"))?;
        }

        ctx.lifecycle.mark_ready();

        Ok(Self {
            ctx,
            pg_serving,
            native_serving,
            metrics_serving,
            local_path,
            runtime: Some(runtime),
            peer_queues,
            peer_threads,
            relay_stop,
        })
    }

    #[must_use]
    pub fn pg_addr(&self) -> Option<SocketAddr> {
        self.pg_serving.as_ref().map(Serving::local_addr)
    }

    #[must_use]
    pub fn native_addr(&self) -> Option<SocketAddr> {
        self.native_serving.as_ref().map(Serving::local_addr)
    }

    #[must_use]
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_serving.as_ref().map(Serving::local_addr)
    }

    #[must_use]
    pub fn local_path(&self) -> Option<&Path> {
        self.local_path.as_deref()
    }

    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.ctx.gate.cores.len()
    }

    #[must_use]
    pub fn ingress(&self) -> &[Arc<CoreIngress>] {
        &self.ctx.gate.cores
    }

    #[must_use]
    pub fn database(&self) -> &Arc<Database> {
        &self.ctx.db
    }

    #[must_use]
    pub fn lifecycle(&self) -> &Arc<Lifecycle> {
        &self.ctx.lifecycle
    }

    #[must_use]
    pub fn metrics(&self) -> &Arc<DaemonMetrics> {
        &self.ctx.metrics
    }

    /// Atomically reloads PG TLS and native/peer mTLS certificates from disk without dropping
    /// active connections.
    pub fn reload_tls(&self) -> anyhow::Result<()> {
        match self.ctx.reload_tls() {
            Ok(()) => {
                self.ctx.lifecycle.record_reload(true);
                Ok(())
            }
            Err(err) => {
                self.ctx.lifecycle.record_reload(false);
                Err(err)
            }
        }
    }

    /// Blocks event-driven until an OS stop signal, fencing, or programmatic shutdown begins.
    pub fn wait_until_stopping(&self) {
        self.ctx.lifecycle.wait_for_shutdown();
    }

    /// Runs the full graceful shutdown sequence: refuses new admissions (`57P01`/`ShuttingDown`),
    /// drains in-flight operations, transfers Raft leadership cleanly while peer links are still
    /// live, tears down the `hyper-rt` runtime and worker pool, removes the local owner socket,
    /// and flushes storage cleanly.
    pub fn shutdown(mut self) -> anyhow::Result<ShutdownReport> {
        let drain_until = Instant::now()
            .checked_add(self.ctx.deadline)
            .unwrap_or_else(Instant::now);
        let replica = self.ctx.db.replica();
        let report = graceful_shutdown(&self.ctx.lifecycle, replica.as_ref(), drain_until);
        self.teardown();
        Ok(report)
    }

    fn teardown(&mut self) {
        self.ctx.lifecycle.begin_shutdown();
        if let Some(tx) = self.relay_stop.take() {
            let _ = tx.send(());
        }
        for q in &self.peer_queues {
            q.close();
        }
        for th in std::mem::take(&mut self.peer_threads) {
            let _ = th.join();
        }
        self.pg_serving.take();
        self.native_serving.take();
        self.metrics_serving.take();
        if let Some(rt) = self.runtime.take() {
            let _ = rt.shutdown();
        }
        self.ctx.pool.stop_and_join();
        if let Some(path) = self.local_path.take() {
            let _ = std::fs::remove_file(path);
        }
        self.ctx.lifecycle.mark_stopped();
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.teardown();
    }
}

// -----------------------------------------------------------------------------
// Cross-platform authenticated `hyper_rt::local` client (`S11.1.4`)
// -----------------------------------------------------------------------------

/// Client attached to a running Amphora owner over [`hyper_rt::local`] (`AF_UNIX` across Linux,
/// macOS `arm64`, and Windows `amd64`/`arm64`) without opening a second conflicting storage engine.
pub struct LocalOwnerClient {
    // Dropped before `runtime` so the local socket closes while its shard is still live.
    stream: Option<LocalStream>,
    runtime: LocalRuntime,
    path: PathBuf,
    deadline: Duration,
}

impl LocalOwnerClient {
    /// Connects to the local owner socket at `path` and negotiates the `Q` protocol version.
    pub fn connect(path: &Path, deadline: Duration) -> anyhow::Result<Self> {
        let cfg = build_runtime_config(1, 16)?;
        let mut runtime =
            LocalRuntime::new(&cfg).map_err(|e| anyhow!("starting local client runtime: {e}"))?;
        let target = path.to_path_buf();
        let stream = runtime
            .block_on(async move {
                let stream = LocalStream::connect(&target)
                    .await
                    .map_err(|e| anyhow!("connecting to local owner {}: {e}", target.display()))?;
                stream
                    .write_all(&[SQL])
                    .await
                    .map_err(|e| anyhow!("writing local protocol tag: {e}"))?;
                let mut wrapped = AsyncStream::Local(stream);
                let hello = postcard::to_allocvec(&SqlRequest::Hello {
                    oldest: SQL_VERSION_MIN,
                    newest: SQL_VERSION,
                })?;
                write_u32_frame(&mut wrapped, &hello).await?;
                let Some(reply) = read_u32_frame(&mut wrapped, amphora_api::RESULT_MAX).await?
                else {
                    bail!("local owner closed during handshake");
                };
                match postcard::from_bytes::<SqlAnswer>(&reply)? {
                    SqlAnswer::Agreed(_) => {}
                    SqlAnswer::Refused(refusal) => return Err(refusal.into()),
                    _ => bail!("unexpected local handshake reply"),
                }
                let AsyncStream::Local(stream) = wrapped else {
                    bail!("unexpected stream variant");
                };
                Ok::<LocalStream, anyhow::Error>(stream)
            })
            .map_err(|e| anyhow!("local runtime error: {e}"))??;
        Ok(Self {
            stream: Some(stream),
            runtime,
            path: path.to_path_buf(),
            deadline,
        })
    }

    /// Executes `statements` atomically as one write transaction on the canonical owner.
    pub fn write(&mut self, statements: Vec<Statement>) -> anyhow::Result<Vec<Table>> {
        self.request(&SqlRequest::Write(statements))
    }

    /// Executes one read `statement` on the canonical owner.
    pub fn read(&mut self, statement: Statement) -> anyhow::Result<Table> {
        self.request(&SqlRequest::Read(statement))?
            .pop()
            .ok_or_else(|| anyhow!("local owner returned no table"))
    }

    /// Sends a one-line control command (`status`, `reload`, `exec ...`, `count ...`) over a
    /// dedicated `C` local connection.
    pub fn ask_control(path: &Path, command_line: &str) -> anyhow::Result<String> {
        ensure!(
            !command_line.contains(['\n', '\r']),
            "control request is one line"
        );
        let cfg = build_runtime_config(1, 16)?;
        let mut runtime =
            LocalRuntime::new(&cfg).map_err(|e| anyhow!("starting local control runtime: {e}"))?;
        let target = path.to_path_buf();
        let mut line = command_line.to_owned();
        line.push('\n');
        runtime
            .block_on(async move {
                let stream = LocalStream::connect(&target)
                    .await
                    .map_err(|e| anyhow!("connecting to local owner {}: {e}", target.display()))?;
                stream
                    .write_all(&[CLIENT])
                    .await
                    .map_err(|e| anyhow!("writing control tag: {e}"))?;
                let mut wrapped = AsyncStream::Local(stream);
                wrapped.write_all(line.as_bytes()).await?;
                let mut buf = Vec::new();
                let back = read_crlf_line(&mut wrapped, &mut buf)
                    .await?
                    .ok_or_else(|| anyhow!("local owner closed connection"))?;
                if let Some(err) = back.strip_prefix("err ") {
                    bail!("{err}");
                }
                Ok::<String, anyhow::Error>(
                    back.strip_prefix("ok")
                        .unwrap_or(&back)
                        .trim_start()
                        .to_owned(),
                )
            })
            .map_err(|e| anyhow!("local control runtime error: {e}"))?
    }

    fn request(&mut self, req: &SqlRequest) -> anyhow::Result<Vec<Table>> {
        let Some(stream) = self.stream.take() else {
            bail!("local owner connection {} is closed", self.path.display());
        };
        let encoded = postcard::to_allocvec(req)?;
        amphora_api::bound("SQL request", encoded.len(), amphora_api::REQUEST_MAX)?;
        let expected_stmts = match req {
            SqlRequest::Hello { .. } => 0,
            SqlRequest::Write(s) => s.len(),
            SqlRequest::Read(_) => 1,
        };
        let _ = self.deadline;
        let (returned_stream, outcome) = self
            .runtime
            .block_on(async move {
                let mut wrapped = AsyncStream::Local(stream);
                let result = async {
                    write_u32_frame(&mut wrapped, &encoded).await?;
                    let mut early: Vec<Vec<Vec<Value>>> = Vec::new();
                    loop {
                        let Some(bytes) =
                            read_u32_frame(&mut wrapped, amphora_api::RESULT_MAX).await?
                        else {
                            bail!("local owner closed connection");
                        };
                        match postcard::from_bytes::<SqlAnswer>(&bytes)? {
                            SqlAnswer::Rows {
                                statement,
                                mut rows,
                            } => {
                                let idx = usize::try_from(statement)?;
                                ensure!(
                                    idx < expected_stmts,
                                    "rows for statement {idx} out of range {expected_stmts}"
                                );
                                if early.len() <= idx {
                                    early.resize_with(idx.saturating_add(1), Vec::new);
                                }
                                if let Some(slot) = early.get_mut(idx) {
                                    slot.append(&mut rows);
                                }
                            }
                            SqlAnswer::Tables(mut tables) => {
                                for (table, mut ahead) in tables.iter_mut().zip(early) {
                                    ahead.append(&mut table.rows);
                                    table.rows = ahead;
                                }
                                return Ok::<Vec<Table>, anyhow::Error>(tables);
                            }
                            SqlAnswer::Refused(refusal) => return Err(refusal.into()),
                            SqlAnswer::Agreed(_) => bail!("unexpected Agreed mid-session"),
                        }
                    }
                }
                .await;
                let AsyncStream::Local(stream) = wrapped else {
                    return (None, Err(anyhow!("unexpected stream state")));
                };
                (Some(stream), result)
            })
            .map_err(|e| anyhow!("local client runtime error: {e}"))?;
        self.stream = returned_stream;
        outcome
    }
}

// -----------------------------------------------------------------------------
// Zero-Config Single-Binary CLI (`start`, `sql`, `bench`, `backup`, `restore`, `status`)
// -----------------------------------------------------------------------------

#[cfg(feature = "cli")]
pub fn command(args: &[String], ready: impl FnOnce(&str)) -> Option<crate::Reply> {
    let (first, rest) = args.split_first()?;
    let run = match first.as_str() {
        "start" => cli_start(rest, ready),
        "sql" => cli_sql(rest),
        "bench" => cli_bench(rest),
        "backup" => cli_backup(rest),
        "restore" => cli_restore(rest),
        "status" => cli_status(rest),
        _ => return None,
    };
    Some(match run {
        Ok(text) => crate::Reply {
            text,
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
fn flag_value<'a>(args: &'a [String], name: &str) -> anyhow::Result<Option<&'a str>> {
    let Some(pos) = args.iter().position(|a| a == name) else {
        return Ok(None);
    };
    let val = args
        .get(pos.saturating_add(1))
        .ok_or_else(|| anyhow!("{name} requires a value"))?;
    Ok(Some(val.as_str()))
}

#[cfg(feature = "cli")]
fn parse_opt_addr(
    val: Option<&str>,
    default: Option<SocketAddr>,
) -> anyhow::Result<Option<SocketAddr>> {
    match val {
        None => Ok(default),
        Some("off" | "none") => Ok(None),
        Some(text) => {
            let addr = text
                .to_socket_addrs()
                .with_context(|| format!("resolving {text}"))?
                .next()
                .ok_or_else(|| anyhow!("{text} resolved to no address"))?;
            Ok(Some(addr))
        }
    }
}

#[cfg(feature = "cli")]
fn parse_peers(spec: &str) -> anyhow::Result<Vec<Member>> {
    let mut members = Vec::new();
    for item in spec.split(',') {
        let item = item.trim();
        if item.is_empty() {
            continue;
        }
        let (id_str, addr) = item
            .split_once('@')
            .ok_or_else(|| anyhow!("peer {item:?}: expected ID@HOST:PORT"))?;
        let node: u64 = id_str
            .parse()
            .with_context(|| format!("peer ID {id_str}"))?;
        ensure!(node > 0, "peer IDs start at 1");
        members.push(Member {
            node,
            addr: addr.to_owned(),
        });
    }
    ensure!(!members.is_empty(), "--peers must name at least one member");
    Ok(members)
}

#[cfg(feature = "cli")]
fn cli_start(rest: &[String], ready: impl FnOnce(&str)) -> anyhow::Result<String> {
    let data_dir = PathBuf::from(flag_value(rest, "--data")?.unwrap_or("./amphora-data"));
    let mut spec = ServerSpec::local(data_dir.clone());
    spec.pg_listen = parse_opt_addr(flag_value(rest, "--pg")?, spec.pg_listen)?;
    spec.native_listen = parse_opt_addr(flag_value(rest, "--listen")?, spec.native_listen)?;
    spec.metrics_listen = parse_opt_addr(flag_value(rest, "--metrics")?, None)?;
    if let Some(local) = flag_value(rest, "--local")? {
        spec.local_owner = if local == "off" || local == "none" {
            None
        } else {
            Some(LocalEndpoint {
                path: PathBuf::from(local),
            })
        };
    }
    if let Some(peers_str) = flag_value(rest, "--peers")? {
        let peers = parse_peers(peers_str)?;
        let node_id: u64 = flag_value(rest, "--node")?
            .map(str::parse)
            .transpose()
            .context("--node")?
            .unwrap_or(1);
        let voters: Vec<u64> = peers.iter().map(|m| m.node).collect();
        spec.cluster = ClusterMode::Replicated {
            node_id,
            voters,
            peers,
            region: flag_value(rest, "--region")?.map(str::to_owned),
            durability: Durability::Persisted,
            quorum_guard: false,
        };
    }
    if let Some(roles_path) = flag_value(rest, "--roles")? {
        let text = std::fs::read_to_string(roles_path)
            .with_context(|| format!("reading roles {roles_path}"))?;
        spec.pg_roles = Some(StoredRoles::parse(&text)?);
    }
    if let Some(max_conn) = flag_value(rest, "--max-connections")? {
        spec.session_budget_override = Some(max_conn.parse().context("--max-connections")?);
    }
    if let Some(ms) = flag_value(rest, "--deadline-ms")? {
        spec.deadline = Duration::from_millis(ms.parse().context("--deadline-ms")?);
    }
    match (flag_value(rest, "--cert")?, flag_value(rest, "--key")?) {
        (Some(cert), Some(key)) => {
            spec.tls = Some(TlsPaths {
                cert: PathBuf::from(cert),
                key: PathBuf::from(key),
                roots: flag_value(rest, "--roots")?.map(PathBuf::from),
            });
        }
        (None, None) => {}
        _ => bail!("--cert and --key must be given together"),
    }

    let daemon = Daemon::start(spec)?;
    let mut parts = Vec::new();
    if let Some(pg) = daemon.pg_addr() {
        parts.push(format!("pg={pg}"));
    }
    if let Some(native) = daemon.native_addr() {
        parts.push(format!("native={native}"));
    }
    if let Some(local) = daemon.local_path() {
        parts.push(format!("local={}", local.display()));
    }
    if let Some(metrics) = daemon.metrics_addr() {
        parts.push(format!("metrics={metrics}"));
    }
    let summary = parts.join(" ");
    ready(&summary);
    daemon.wait_until_stopping();
    let _ = daemon.shutdown()?;
    Ok(String::new())
}

#[cfg(feature = "cli")]
#[derive(Clone, Copy, PartialEq, Eq)]
enum SqlDialect {
    Sqlite,
    Postgres,
}

#[cfg(feature = "cli")]
fn format_table_text(table: &Table) -> String {
    let mut out = String::new();
    if !table.columns.is_empty() {
        out.push_str(&table.columns.join("\t"));
        out.push('\n');
    }
    for row in &table.rows {
        let cells: Vec<String> = row
            .iter()
            .map(|v| match v {
                Value::Null => "NULL".to_owned(),
                Value::Integer(i) => i.to_string(),
                Value::Real(r) => r.to_string(),
                Value::Text(s) => s.clone(),
                Value::Blob(b) => {
                    let mut hex =
                        String::with_capacity(b.len().saturating_mul(2).saturating_add(2));
                    hex.push_str("\\x");
                    for byte in b {
                        use std::fmt::Write as _;
                        let _ = write!(hex, "{byte:02x}");
                    }
                    hex
                }
            })
            .collect();
        out.push_str(&cells.join("\t"));
        out.push('\n');
    }
    out
}

#[cfg(feature = "cli")]
fn run_embedded_postgres_sql(
    target: &str,
    path: &Path,
    sql: &str,
    deadline: Duration,
) -> anyhow::Result<String> {
    let until = Instant::now()
        .checked_add(deadline)
        .unwrap_or_else(Instant::now);
    let db = if target == ":memory:" {
        Database::in_memory(until).map_err(|e| anyhow!("{e:?}"))?
    } else {
        Database::open(path, until).map_err(|e| anyhow!("opening {}: {e:?}", path.display()))?
    };
    let stmts: Vec<Statement> = split_sql_statements(sql)
        .into_iter()
        .map(|s| Statement {
            sql: s,
            params: Vec::new(),
        })
        .collect();
    match execute_pg_statements(&db, stmts, deadline) {
        PgExecOutcome::Done { tables } => {
            let mut out = String::new();
            for table in &tables {
                if !table.columns.is_empty() {
                    let names: Vec<&str> = table.columns.iter().map(|(n, _)| n.as_str()).collect();
                    out.push_str(&names.join("\t"));
                    out.push('\n');
                }
                for row in &table.rows {
                    let cells: Vec<String> = row
                        .iter()
                        .map(|v| {
                            format_pg_text_value(v)
                                .map(|b| String::from_utf8_lossy(&b).into_owned())
                                .unwrap_or_else(|| "NULL".to_owned())
                        })
                        .collect();
                    out.push_str(&cells.join("\t"));
                    out.push('\n');
                }
                if table.columns.is_empty() && !table.tag.is_empty() {
                    out.push_str(&table.tag);
                    out.push('\n');
                }
            }
            Ok(out)
        }
        PgExecOutcome::Error { error, .. } => bail!("{}", error.message),
    }
}

#[cfg(feature = "cli")]
fn cli_sql(rest: &[String]) -> anyhow::Result<String> {
    let mut dialect = SqlDialect::Sqlite;
    let mut explicit_query: Option<String> = None;
    let mut secret_file: Option<PathBuf> = None;
    let mut positional: Vec<&str> = Vec::new();
    let mut i = 0usize;
    while let Some(arg) = rest.get(i) {
        match arg.as_str() {
            "--dialect" => {
                let val = rest
                    .get(i.saturating_add(1))
                    .ok_or_else(|| anyhow!("--dialect requires sqlite or postgres"))?;
                dialect = match val.as_str() {
                    "sqlite" => SqlDialect::Sqlite,
                    "postgres" | "pg" => SqlDialect::Postgres,
                    other => bail!("unknown --dialect {other:?}: expected sqlite or postgres"),
                };
                i = i.saturating_add(2);
            }
            "-c" | "--command" => {
                let val = rest
                    .get(i.saturating_add(1))
                    .ok_or_else(|| anyhow!("{arg} requires a SQL query"))?;
                explicit_query = Some(val.clone());
                i = i.saturating_add(2);
            }
            "--secret-file" => {
                let val = rest
                    .get(i.saturating_add(1))
                    .ok_or_else(|| anyhow!("--secret-file requires a path"))?;
                secret_file = Some(PathBuf::from(val));
                i = i.saturating_add(2);
            }
            other => {
                positional.push(other);
                i = i.saturating_add(1);
            }
        }
    }

    let (target, query) = match (positional.as_slice(), explicit_query) {
        ([], q) => ("./amphora-data/state.db", q),
        ([t], q) => (*t, q),
        ([t, q], None) => (*t, Some((*q).to_owned())),
        _ => bail!("usage: amphora sql [TARGET] [--dialect sqlite|postgres] [QUERY]"),
    };

    let deadline = Duration::from_secs(30);
    let until = Instant::now()
        .checked_add(deadline)
        .unwrap_or_else(Instant::now);

    let run_one = |sql: &str| -> anyhow::Result<String> {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            return Ok(String::new());
        }
        // 1. Remote TCP host:port target (`serve::SqlClient`).
        if let Ok(addr) = target.parse::<SocketAddr>() {
            let secret = match &secret_file {
                Some(path) => {
                    let mut bytes = std::fs::read(path)
                        .with_context(|| format!("reading secret {}", path.display()))?;
                    while bytes.last().is_some_and(u8::is_ascii_whitespace) {
                        bytes.pop();
                    }
                    bytes
                }
                None => bail!("remote target {addr} requires --secret-file"),
            };
            let mut client =
                serve::SqlClient::connect(&addr.to_string(), &Keys::plain(secret), deadline)?;
            let stmts: Vec<Statement> = split_sql_statements(trimmed)
                .into_iter()
                .map(|s| Statement {
                    sql: s,
                    params: Vec::new(),
                })
                .collect();
            let tables =
                if stmts.len() == 1 && stmts.first().is_some_and(|s| is_read_only_sql(&s.sql)) {
                    match stmts.into_iter().next() {
                        Some(s) => vec![client.read(s)?],
                        None => Vec::new(),
                    }
                } else {
                    client.write(stmts)?
                };
            let mut text = String::new();
            for t in &tables {
                text.push_str(&format_table_text(t));
            }
            return Ok(text);
        }

        // 2. Local owner AF_UNIX socket (direct `.sock` path or `<dir>/amphora.sock` handoff).
        let target_path = Path::new(target);
        let candidate_sock = if target.ends_with(".sock") {
            Some(target_path.to_path_buf())
        } else if target_path.is_dir() && target_path.join("amphora.sock").exists() {
            Some(target_path.join("amphora.sock"))
        } else {
            None
        };
        if let Some(sock) = candidate_sock
            && let Ok(mut client) = LocalOwnerClient::connect(&sock, deadline)
        {
            let stmts: Vec<Statement> = split_sql_statements(trimmed)
                .into_iter()
                .map(|s| Statement {
                    sql: s,
                    params: Vec::new(),
                })
                .collect();
            let tables =
                if stmts.len() == 1 && stmts.first().is_some_and(|s| is_read_only_sql(&s.sql)) {
                    match stmts.into_iter().next() {
                        Some(s) => vec![client.read(s)?],
                        None => Vec::new(),
                    }
                } else {
                    client.write(stmts)?
                };
            let mut text = String::new();
            for t in &tables {
                text.push_str(&format_table_text(t));
            }
            return Ok(text);
        }

        // 3. Embedded library mode (0 daemon threads!).
        let db_path = if target_path.is_dir() {
            target_path.join("state.db")
        } else {
            target_path.to_path_buf()
        };
        match dialect {
            SqlDialect::Postgres => run_embedded_postgres_sql(target, &db_path, trimmed, deadline),
            SqlDialect::Sqlite => {
                let db = if target == ":memory:" {
                    Database::in_memory(until).map_err(|e| anyhow!("{e:?}"))?
                } else {
                    Database::open(&db_path, until)
                        .map_err(|e| anyhow!("opening {}: {e:?}", db_path.display()))?
                };
                let stmts: Vec<Statement> = split_sql_statements(trimmed)
                    .into_iter()
                    .map(|s| Statement {
                        sql: s,
                        params: Vec::new(),
                    })
                    .collect();
                let all_read = !stmts.is_empty() && stmts.iter().all(|s| is_read_only_sql(&s.sql));
                let tables = if all_read {
                    db.query_local(until, move |c| run_native_sql_tables(c, stmts))
                        .map_err(|e| anyhow!("{e:?}"))?
                } else {
                    db.call(until, AnswerMax::bytes(amphora_api::RESULT_MAX), move |c| {
                        run_native_sql_tables(c, stmts)
                    })
                    .map_err(|e| anyhow!("{e:?}"))?
                };
                let mut text = String::new();
                for t in &tables {
                    text.push_str(&format_table_text(t));
                }
                Ok(text)
            }
        }
    };

    if let Some(q) = query {
        return run_one(&q);
    }

    // Interactive REPL reading stdin line-by-line until EOF or `.quit`/`.exit`/`\q`.
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout().lock();
    let mut buffer = String::new();
    for line in std::io::BufRead::lines(stdin.lock()) {
        let line = line?;
        let trimmed = line.trim();
        if buffer.is_empty() && matches!(trimmed, ".quit" | ".exit" | "\\q") {
            break;
        }
        if trimmed.is_empty() {
            continue;
        }
        buffer.push_str(trimmed);
        buffer.push(' ');
        if trimmed.ends_with(';') || !trimmed.contains(' ') {
            let reply = run_one(&buffer)?;
            buffer.clear();
            stdout.write_all(reply.as_bytes())?;
            stdout.flush()?;
        }
    }
    if !buffer.trim().is_empty() {
        let reply = run_one(&buffer)?;
        stdout.write_all(reply.as_bytes())?;
        stdout.flush()?;
    }
    Ok(String::new())
}

#[cfg(feature = "cli")]
fn cli_bench(rest: &[String]) -> anyhow::Result<String> {
    let rows: u64 = flag_value(rest, "--rows")?
        .map(str::parse)
        .transpose()
        .context("--rows")?
        .unwrap_or(256);
    ensure!(rows > 0, "--rows must be at least 1");
    let until = Instant::now()
        .checked_add(Duration::from_secs(60))
        .unwrap_or_else(Instant::now);
    let db = match flag_value(rest, "--data")? {
        Some(dir) => {
            let dir_path = Path::new(dir);
            std::fs::create_dir_all(dir_path)?;
            Database::open(&dir_path.join("bench.db"), until).map_err(|e| anyhow!("{e:?}"))?
        }
        None => Database::in_memory(until).map_err(|e| anyhow!("{e:?}"))?,
    };
    let started = Instant::now();
    db.call(until, AnswerMax::fixed(), |c| {
        c.execute_batch(
            "CREATE TABLE IF NOT EXISTS bench_check (id INTEGER PRIMARY KEY, val INTEGER NOT NULL);
             DELETE FROM bench_check;",
        )?;
        Ok(())
    })
    .map_err(|e| anyhow!("{e:?}"))?;
    let mut expected_sum: i64 = 0;
    for i in 1..=rows {
        let id = i64::try_from(i).unwrap_or(i64::MAX);
        let val = id.saturating_mul(7);
        expected_sum = expected_sum.saturating_add(val);
        db.call(until, AnswerMax::fixed(), move |c| {
            c.execute(
                "INSERT INTO bench_check (id, val) VALUES (?1, ?2)",
                [Value::Integer(id), Value::Integer(val)],
            )?;
            Ok(())
        })
        .map_err(|e| anyhow!("{e:?}"))?;
    }
    let write_elapsed = started.elapsed();

    let read_started = Instant::now();
    let mut observed_sum: i64 = 0;
    let mut verified_rows: u64 = 0;
    for i in 1..=rows {
        let id = i64::try_from(i).unwrap_or(i64::MAX);
        let v: i64 = db
            .query_local(until, move |c| {
                Ok(c.query_row(
                    "SELECT val FROM bench_check WHERE id = ?1",
                    [Value::Integer(id)],
                    |r| r.get(0usize),
                )?)
            })
            .map_err(|e| anyhow!("{e:?}"))?;
        if v == id.saturating_mul(7) {
            verified_rows = verified_rows.saturating_add(1);
        }
        observed_sum = observed_sum.saturating_add(v);
    }
    let read_elapsed = read_started.elapsed();
    ensure!(
        verified_rows == rows && observed_sum == expected_sum,
        "bench verification mismatch: {verified_rows}/{rows}, sum {observed_sum} != {expected_sum}"
    );
    let write_s = write_elapsed.as_secs_f64().max(1e-9);
    let read_s = read_elapsed.as_secs_f64().max(1e-9);
    Ok(format!(
        "amphora bench: verified: {verified_rows}/{rows} rows ok | writes {:.0}/s ({:.1} ms) | point-reads {:.0}/s ({:.1} ms)\n",
        rows as f64 / write_s,
        write_s * 1000.0,
        rows as f64 / read_s,
        read_s * 1000.0,
    ))
}

#[cfg(feature = "cli")]
fn cli_backup(rest: &[String]) -> anyhow::Result<String> {
    let [db_arg, archive_arg] = rest else {
        bail!("usage: amphora backup DB ARCHIVE_DIR");
    };
    let db_path = Path::new(db_arg);
    let archive_path = Path::new(archive_arg);
    let until = Instant::now()
        .checked_add(Duration::from_secs(60))
        .unwrap_or_else(Instant::now);
    let object_max = amphora_api::RESULT_MAX;
    let blobs = crate::backup::FolderBlobs::open(archive_path, object_max)
        .map_err(|e| anyhow!("opening backup archive {}: {e}", archive_path.display()))?;
    let hooks = crate::backup::Hooks::new(
        crate::backup::system_clock(),
        u64::try_from(amphora_api::TX_MAX).unwrap_or(u64::MAX),
    );
    let mut db = crate::db::Db::open(db_path)?;
    db.back_up(Arc::clone(&hooks));
    let mut shipper =
        crate::backup::Shipper::open("amphora", Arc::clone(&hooks), &blobs, &db, until)?;
    shipper.ship(&db, &blobs, until)?;
    let budget = crate::memory::process();
    let mut copy = shipper.begin_base(&db, &blobs, &budget, object_max)?;
    while shipper.copy_base(&db, &blobs, &mut copy, until)? {}
    shipper.end_base(&db, &blobs, copy, until)?;
    let second = crate::backup::newest_second(&blobs, "amphora", until)?
        .ok_or_else(|| anyhow!("backup archive produced no restorable second"))?;
    Ok(format!(
        "backup complete: archive={} through_second={second}\n",
        archive_path.display()
    ))
}

#[cfg(feature = "cli")]
fn cli_restore(rest: &[String]) -> anyhow::Result<String> {
    let (Some(archive_arg), Some(dest_arg)) = (rest.first(), rest.get(1)) else {
        bail!("usage: amphora restore ARCHIVE_DIR DEST_DB [--at-second S]");
    };
    let extra = rest.get(2..).unwrap_or_default();
    let at_second: Option<u64> = flag_value(extra, "--at-second")?
        .map(str::parse)
        .transpose()
        .context("--at-second")?;
    let archive_path = Path::new(archive_arg);
    let dest_path = Path::new(dest_arg);
    let until = Instant::now()
        .checked_add(Duration::from_secs(60))
        .unwrap_or_else(Instant::now);
    let blobs = crate::backup::FolderBlobs::open(archive_path, amphora_api::RESULT_MAX)
        .map_err(|e| anyhow!("opening backup archive {}: {e}", archive_path.display()))?;
    let second = match at_second {
        Some(s) => s,
        None => crate::backup::newest_second(&blobs, "amphora", until)?
            .ok_or_else(|| anyhow!("no restorable snapshot found in {}", archive_path.display()))?,
    };
    let restored = crate::backup::restore(&blobs, "amphora", second, dest_path, until)?;
    Ok(format!(
        "restore complete: dest={} second={} bytes={} log_bytes={}\n",
        dest_path.display(),
        second,
        restored.bytes,
        restored.log_bytes
    ))
}

#[cfg(feature = "cli")]
fn cli_status(rest: &[String]) -> anyhow::Result<String> {
    let target = rest
        .first()
        .map(String::as_str)
        .unwrap_or("./amphora-data/amphora.sock");
    let target_path = Path::new(target);
    let sock = if target.ends_with(".sock") {
        Some(target_path.to_path_buf())
    } else if target_path.is_dir() && target_path.join("amphora.sock").exists() {
        Some(target_path.join("amphora.sock"))
    } else {
        None
    };
    if let Some(sock_path) = sock {
        let answer = LocalOwnerClient::ask_control(&sock_path, "status")?;
        return Ok(format!("{answer}\n"));
    }
    if target_path.is_file() {
        let cfg = serve::Config::load(target_path)?;
        let (text, _healthy) = serve::health(&cfg)?;
        return Ok(text);
    }
    bail!("status target {target:?} is neither a live local socket nor a config file");
}
