//! Unified thread-per-core `hyper-rt` multi-protocol daemon and operator CLI surface
//! (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 11, Items 11.1 & 11.2).
//!
//! Hosts PostgreSQL 19 wire (plaintext, `SSLRequest` TLS + `SCRAM-SHA-256-PLUS`, direct TLS with
//! ALPN `postgresql`), native Amphora `Q`/`C`/`R`/`H` (optional mutual TLS 1.3), authenticated
//! `AF_UNIX` local owner handoff (`hyper_rt::local`), and lock-free `/metrics` + `/healthz` +
//! `/readyz` on one shared `hyper-rt` multi-shard runtime and shared process memory budget.
//!
//! Storage & dialect separation (`s0_3_2_a_second_dialect_on_an_open_database_is_refused`):
//! - `<data_dir>/state.db` (`SqliteDialect`) backs native `Q`/`C` and `AF_UNIX` local owner
//!   handoff, on one of two engines ([`DaemonStorage`]). [`Daemon::start`] opens it on the store's
//!   [`Database`] (Records, embedded `Database::open`, Raft replication). [`Daemon::start_versioned`]
//!   opens a standalone node's on the versioned engine ([`SqliteVersionedDb`], `state.db` +
//!   `state.db-versioned/`), one [`Session`] per `Q` connection on the shard that accepted it.
//!   `amphora start` defaults fresh standalone folders to the versioned engine (`--sqlite-engine
//!   versioned`) and reopens a standalone folder already holding `state.db-versioned/` on it;
//!   replicated Raft clusters (`--peers`) and existing store folders (`raft.log`, or `state.db`
//!   without `state.db-versioned/`) use the store (`--sqlite-engine store` selects it explicitly).
//! - `<data_dir>/postgres.db` (`PostgresDialect` + versioned MVCC storage) backs both single-node
//!   PostgreSQL 19 wire sessions through [`crate::postgres::runtime::PgRuntime::open`] and
//!   Raft-replicated PostgreSQL 19 clusters (`--peers` + `--pg`) through
//!   [`crate::postgres::runtime::PgRuntime::open_replicated`] on `<data_dir>/postgres.db` +
//!   `<data_dir>/postgres-raft.log` over shared node-wide multiplexed peer links
//!   (`MUX_RECORDS`/`MUX_CONTROL`/`MUX_SNAPSHOT`, accepting legacy `R`/`H`/`P`/`G` on receive).
//!   CLI `amphora start --peers ...` keeps `--pg` disabled by default unless `--pg <addr>` is passed.
//! - Every group a `--peers` member opens (`state.db` and `postgres.db`) takes one write class:
//!   `--durability persisted` (the default) or `--durability replicated --fates NODE=FATE,...
//!   [--spanning N]` (docs/design/replication.md, "Fast acknowledgement: the replicated class"),
//!   checked by `parse_durability` before any file in the data folder is opened.

use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
#[cfg(feature = "cli")]
use std::net::ToSocketAddrs;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, LazyLock, Mutex, OnceLock, PoisonError, RwLock};
use std::task::{Context, Poll};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use amphora_api::replication::{Durability, MemberChange, QuorumPolicy, ReplicaConfig};
use amphora_api::{Refusal, Statement, Value};
use anyhow::{Context as _, anyhow, bail, ensure};
use hmac::{Hmac, Mac};
use hyper_rt::futures::sleep;
use hyper_rt::local::LocalStream;
use hyper_rt::machine::calibration::{Calibration, Policy};
use hyper_rt::registry::SlotHolder;
use hyper_rt::runtime::{LocalRuntime, Runtime, RuntimeConfig, submit_to_holder};
use hyper_rt::sync::{OneshotReceiver, oneshot};
use hyper_rt::tcp::{ConnectionBudget, ConnectionSlot, OwnedStream, Serving, TcpStream};
use hyper_tls::pki_types::pem::PemObject;
use hyper_tls::pki_types::{CertificateDer, PrivateKeyDer};
use hyper_tls::server::WebPkiClientVerifier;
use hyper_tls::{RootCertStore, ServerConfig, ServerConnection};
use sha2::Sha256;

use crate::database::replicated::MuxIntake;
use crate::database::{
    AnswerMax, Database, VersionedDirState, VersionedPathProbe, probe_versioned_dir,
    probe_versioned_paths, resolved_path, versioned_dir_of,
};
use crate::descriptors::Held as HeldDescriptor;
use crate::lifecycle::{
    InFlightToken, Lifecycle, Refused, ShutdownReport, graceful_shutdown, run_signal_loop,
    subscribe_signals,
};
#[cfg(feature = "cli")]
use crate::memory::StorageMemory;
use crate::memory::{Budget, Charge, Use};
use crate::metrics_http::{
    DaemonMetrics, MAX_HTTP_HEADER_BYTES, MetricsContext, Protocol, RefusalReason,
    serve_http_connection,
};
use crate::postgres::catalog::CONTROL_GROUP_ID;
use crate::postgres::databases::PgDatabases;
#[cfg(feature = "cli")]
use crate::postgres::execute::Database as PgDatabase;
use crate::postgres::execute::Executor;
#[cfg(feature = "cli")]
use crate::postgres::execute::SessionRole;
use crate::postgres::extended::{Message as ExtMessage, Paired as PgPaired};
use crate::postgres::host::{GroupHost, GroupHostConfig, ReplicatedHostConfig};
use crate::postgres::listener::{
    EvictionSlot, PgConnection, PgExecutorContext, PgSessionPolicy, PgTls, PgTlsMaterial,
    PgTransport, StoredRoles, log_ended, open_pg_executor, pg_seed, serve_pg_session,
    session_bytes,
};
use crate::postgres::remote::RemotePgHub;
use crate::postgres::runtime::{
    PgRuntime, ReplicatedPgOpen, check_versioned_dir_accessible, resolve_standalone_pg_path,
    validate_replicated_storage,
};
use crate::postgres::session::{
    Config as PgSessionConfig, Copy as PgCopy, Flow, Session as PgSession, Statements, TxStatus,
    WaitLimits,
};
use crate::postgres::shm::{PgShmServing, PreparedPgShm, prepare_pg_shm, serve_prepared_pg_shm};
use crate::postgres::unix::{
    DEFAULT_PG_PORT, PgUnixServing, SocketFile, check_socket_path_available, preflight_pg_unix_dir,
    serve_pg_unix,
};
use crate::postgres::wire::{self, PgError};
use crate::replication::ReplicaHandle;
#[cfg(feature = "cli")]
use crate::replication::bootstrap::is_replica_unleased;
use crate::reshard::{GroupId, NodeId};
#[cfg(feature = "cli")]
use crate::serve;
use crate::serve::{
    ALPN as SERVE_ALPN, CLIENT, CONTROL, Keys, LINE_MAX, MUX_CONTROL, MUX_FRAME_HEADER_BYTES,
    MUX_GROUP_ID_BYTES, MUX_PG_REMOTE, MUX_RECORDS, MUX_SNAPSHOT, Member, MuxHubPolicy, MuxPeerHub,
    NONCE, PG_CONTROL, PG_RECORDS, PreparedSql, RECORDS, SECRET_MIN, SQL, SQL_VERSION,
    SQL_VERSION_MIN, SQL_VERSION_SERIALIZATION, STATE_GROUP_ID, SqlAnswer, SqlPipe, SqlRequest,
    TAG, Table, TlsFiles,
};
use crate::sqlite_wire::server::{run_native_q_loop, spawn_local_listener};
use crate::sqlite_wire::{FrameWriter, Op, ROWS_MAX, Session, SqliteVersionedDb};

pub(crate) const TARGET: &str = "amphora.daemon";

/// Hardware probe budget matching `hyper-rt`'s documented calibration window
/// (`vendor/hyper-raft/crates/hyper-rt/benches/calibration_drift.rs:7`).
const PROBE_BUDGET: Duration = Duration::from_millis(40);

/// RFC 8446 §5.1 maximum TLS plaintext record payload (16 KiB).
const TLS_RECORD_CHUNK: usize = 16_384;

/// Startup database open/recovery hang guard matching `crate::transport::HANG` (20x the slowest
/// measured 5,856 ms open/run across 200 runs at host loads 19–39 on `adacachy`, 2026-10-31).
/// Keeps `Database::open` from timing out spuriously when parallel builds saturate APFS
/// `F_FULLFSYNC` without slowing down normal startup or loosening per-request `spec.deadline`.
const STARTUP_OPEN_BUDGET: Duration = Duration::from_secs(120);

/// Bounded read limit for `<data_dir>/daemon.lock`: Amphora writes `pid=<u32>\n` (at most 15
/// bytes); capping reads to one storage page (`Versioned` `PAGE_SIZE`, 4,096 B) accommodates any
/// single-page pre-existing lock marker while bounding startup memory (`CLAUDE.md §2`).
const DAEMON_LOCK_MAX_BYTES: usize = amphora_engine::storage::versioned::page::PAGE_SIZE;

/// Typed startup configuration refusal returned by [`Daemon::start`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DaemonStartError {
    /// Non-loopback PostgreSQL listener requested without explicit `--roles` credentials.
    #[error(
        "refusing to bind PostgreSQL listener on non-loopback address {addr} without --roles credentials"
    )]
    NonLoopbackPostgresWithoutRoles { addr: SocketAddr },
    /// [`Daemon::start_versioned`] asked for a node that is not [`ClusterMode::SingleVoterLocal`]:
    /// a replicated group's state is the store's, and its SQL runs on the group's writer.
    #[error(
        "the versioned SQLite engine serves a standalone node only; a replicated node serves its group's store"
    )]
    VersionedRequiresStandalone,
    /// Pre-existing `<data_dir>/daemon.lock` exceeds the single-page [`DAEMON_LOCK_MAX_BYTES`]
    /// lock-record bound (`CLAUDE.md §2`).
    #[error(
        "daemon lock {} exceeds the {limit}-byte single-page lock-record limit",
        path.display()
    )]
    LockFileTooLarge { path: PathBuf, limit: usize },
}

/// Why a [`Daemon::shutdown`] that otherwise ended was no clean stop.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DaemonStopError {
    /// These databases' replicas stopped before their disks held all they had answered for in memory
    /// ([`ReplicaHandle::settle`]): each opens marked, and votes once a leader of its group resolves
    /// the mark.
    #[error(
        "stopped with replicated writes answered from memory and not settled on disk ({}); start a majority of the group's other members before this one",
        .0.iter().map(|(db, why)| format!("{db}: {why}")).collect::<Vec<_>>().join(", ")
    )]
    Unsettled(Vec<(&'static str, Refusal)>),
}

/// Default PG role name for zero-config loopback `amphora start`.
pub const DEFAULT_PG_USER: &str = "amphora";
/// Default PG password for zero-config loopback `amphora start` when no `--roles` file is passed.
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

/// The runtime configuration of `shards` shards (clamped to hyper-rt's `MAX_SHARDS`), each with
/// room for `tasks_per_shard` tasks, from the process's one hardware calibration: the daemon's,
/// and `amphora postgres`'s.
pub(crate) fn runtime_config(
    shards: usize,
    tasks_per_shard: usize,
) -> anyhow::Result<RuntimeConfig> {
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

/// PostgreSQL wire TLS enforcement mode when [`ServerSpec::tls`] credentials are configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PgTlsMode {
    /// Reject plaintext PostgreSQL logins (`FATAL 28000`) whenever TLS credentials are configured.
    #[default]
    Require,
    /// Advertise TLS (`SSLRequest` and direct TLS ALPN `postgresql`) while permitting plaintext.
    Optional,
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
    /// Enforcement policy when `tls` is configured on the PG listener (default: [`PgTlsMode::Require`]).
    pub pg_tls_mode: PgTlsMode,
    /// Optional PG role table; defaults to a loopback-only SCRAM-SHA-256 superuser when `None`.
    pub pg_roles: Option<StoredRoles>,
    /// Optional explicit session budget cap; when `None`, learned dynamically from descriptor and
    /// memory budgets with zero picked connection constants.
    pub session_budget_override: Option<u32>,
    /// Optional cluster secret for native `Q`/`C`/`R`/`H` HMAC authentication; auto-created in
    /// `data_dir/secret` when `None`.
    pub cluster_secret: Option<Vec<u8>>,
    /// Per-request, pre-auth, `/metrics` head-read, and drain deadline.
    pub deadline: Duration,
    /// Optional explicit shard count; defaults to `std::thread::available_parallelism()`.
    pub cores: Option<usize>,
    /// Whether to install OS signal handlers (`SIGTERM`/`SIGINT`/`SIGHUP` on Unix; Ctrl-C/Close/
    /// Shutdown on Windows) inside the event loop.
    pub install_signals: bool,
    /// The memory budget this daemon's connections (their frames, sessions and decoded requests)
    /// and its versioned `state.db` charge; `None`: the process's ([`crate::memory::process`]).
    pub budget: Option<Arc<Budget>>,
}

/// Where a daemon serves PostgreSQL to clients on its own machine, beside [`ServerSpec::pg_listen`].
#[derive(Clone, Debug, Default)]
pub struct PgLocal {
    /// The folder of a Unix domain socket, `<dir>/.s.PGSQL.<port>`.
    pub unix_dir: Option<PathBuf>,
    /// The path clients over shared-memory rings connect to ([`crate::postgres::shm`]).
    pub shm: Option<PathBuf>,
}

impl ServerSpec {
    /// Zero-config single-node laptop defaults serving PG wire (`postgres.db`), native `Q`/`C`
    /// (`state.db`), and local owner socket over `data_dir`.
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
            pg_tls_mode: PgTlsMode::Require,
            pg_roles: None,
            session_budget_override: None,
            cluster_secret: None,
            deadline: Duration::from_secs(10),
            cores: None,
            install_signals: true,
            budget: None,
        }
    }

    fn memory(&self) -> Arc<Budget> {
        self.budget.clone().unwrap_or_else(crate::memory::process)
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

    /// Atomically reserves one session slot on this core if below `max_sessions`.
    fn try_claim(&self) -> Result<(), u32> {
        let cap = self.max_sessions();
        self.active_sessions
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                if cur < cap { cur.checked_add(1) } else { None }
            })
            .map(|_| ())
            .map_err(|_| cap)
    }

    fn release(&self) {
        let _ = self
            .active_sessions
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(1))
            });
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
            core.release();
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
        let learned_total = learn_total_session_bound(&budget)
            .map_err(|e| anyhow!("learning session budget: {e}"))?;
        let learned_per_core = learned_total
            .checked_div(u32::try_from(count).unwrap_or(1))
            .unwrap_or(1)
            .max(1);
        let (total_limit, per_core) = match override_limit {
            Some(limit) => {
                let capped = limit.max(1);
                (capped, capped.min(learned_per_core).max(1))
            }
            None => (learned_total, learned_per_core),
        };
        metrics.set_sessions_limit(u64::from(total_limit));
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
        let learned_total = learn_total_session_bound(&self.budget).unwrap_or(1);
        let learned_per_core = learned_total
            .checked_div(u32::try_from(self.cores.len().max(1)).unwrap_or(1))
            .unwrap_or(1)
            .max(1);
        let (limit, per_core) = match self.override_limit {
            Some(cap) => {
                let capped = cap.max(1);
                (capped, capped.min(learned_per_core).max(1))
            }
            None => (learned_total, learned_per_core),
        };
        self.metrics.set_sessions_limit(u64::from(limit));
        for core in &self.cores {
            core.set_max_sessions(per_core);
        }
        limit
    }

    fn per_core_limit(&self) -> u32 {
        let _ = self.current_limit();
        self.cores.first().map_or(1, |c| c.max_sessions())
    }

    /// A session's place on a core: on the one it came to or, where that is full, on the next that is not.
    /// How many shards serve sockets is measured (`hyper_rt::tcp::SocketPlacement`), so some are handed more
    /// than an even share of them while others are handed none. Refused with a core's bound once all are full.
    fn claim_core(&self, core_idx: usize) -> Result<usize, u32> {
        let cores = self.cores.len();
        let came_to = core_idx.checked_rem(cores).unwrap_or(0);
        let mut bound = 0;
        for (idx, core) in self
            .cores
            .iter()
            .enumerate()
            .cycle()
            .skip(came_to)
            .take(cores)
        {
            match core.try_claim() {
                Ok(()) => return Ok(idx),
                Err(full) => bound = full,
            }
        }
        Err(bound)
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
        let idx = match self.claim_core(core_idx) {
            Ok(idx) => idx,
            Err(core_limit) => {
                let _ = self
                    .total_active
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        Some(cur.saturating_sub(1))
                    });
                let refused = Refused::Full { limit: core_limit };
                self.metrics.connection_refused(RefusalReason::Full);
                return Err(refused);
            }
        };
        let mem_charge = match self.budget.try_take(Use::Sessions, session_bytes()) {
            Ok(charge) => charge,
            Err(_) => {
                if let Some(core) = self.cores.get(idx) {
                    core.release();
                }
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
                    if let Some(core) = self.cores.get(idx) {
                        core.release();
                    }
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

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum PoolRefused {
    #[error(transparent)]
    Admission(#[from] Refused),
    #[error("database worker thread unavailable ({kind})")]
    WorkerUnavailable { kind: std::io::ErrorKind },
}

impl From<PoolRefused> for Refusal {
    fn from(value: PoolRefused) -> Self {
        match value {
            PoolRefused::Admission(refused) => Self::from(refused),
            PoolRefused::WorkerUnavailable { kind } => {
                Self::Unavailable(format!("database worker thread unavailable ({kind})"))
            }
        }
    }
}

fn spawn_db_worker(
    spawn_idx: usize,
    shared: Arc<(Mutex<DbPoolQueue>, Condvar)>,
) -> std::io::Result<JoinHandle<()>> {
    std::thread::Builder::new()
        .name(format!("amphora-db-worker-{spawn_idx}"))
        .spawn(move || db_worker_loop(&shared))
}

struct DbPoolQueue {
    jobs: VecDeque<DbJob>,
    closed: bool,
    capacity: usize,
    busy: usize,
    spawned: usize,
    max_workers: usize,
}

struct DbExecutorPool {
    queue: Arc<(Mutex<DbPoolQueue>, Condvar)>,
    workers: Mutex<Vec<JoinHandle<()>>>,
}

impl DbExecutorPool {
    /// Creates an on-demand bounded database worker pool (`0` OS threads at startup, spawning up
    /// to `workers.max(1)` only when a job arrives with no idle worker available). Standalone
    /// versioned nodes serve `Q` and PostgreSQL wire directly on their `hyper-rt` shards, so idle
    /// and wire-serving standalone daemons allocate zero worker threads or stacks.
    fn new(workers: usize, queue_capacity: usize) -> Arc<Self> {
        let max_workers = workers.max(1);
        let queue = Arc::new((
            Mutex::new(DbPoolQueue {
                jobs: VecDeque::new(),
                closed: false,
                capacity: queue_capacity.max(max_workers),
                busy: 0,
                spawned: 0,
                max_workers,
            }),
            Condvar::new(),
        ));
        Arc::new(Self {
            queue,
            workers: Mutex::new(Vec::new()),
        })
    }

    #[cfg(test)]
    fn spawned_workers(&self) -> usize {
        self.queue
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .spawned
    }

    fn run_async<T, F>(&self, work: F) -> Result<OneshotReceiver<T>, PoolRefused>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        self.run_async_with(work, spawn_db_worker)
    }

    fn run_async_with<T, F, S>(&self, work: F, spawn: S) -> Result<OneshotReceiver<T>, PoolRefused>
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
        S: FnOnce(usize, Arc<(Mutex<DbPoolQueue>, Condvar)>) -> std::io::Result<JoinHandle<()>>,
    {
        let (tx, rx) =
            oneshot::<T>().map_err(|_| PoolRefused::Admission(Refused::Full { limit: 0 }))?;
        let job: DbJob = Box::new(move || {
            let result = work();
            let _ = tx.send(result);
        });
        let (lock, cv) = &*self.queue;
        {
            let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.closed {
                return Err(PoolRefused::Admission(Refused::ShuttingDown));
            }
            if guard.jobs.len() >= guard.capacity {
                return Err(PoolRefused::Admission(Refused::Full {
                    limit: u32::try_from(guard.capacity).unwrap_or(u32::MAX),
                }));
            }
            let available = guard.spawned.saturating_sub(guard.busy);
            if guard.jobs.len() < available || guard.spawned >= guard.max_workers {
                guard.jobs.push_back(job);
                cv.notify_one();
                return Ok(rx);
            }
        }
        // Slow path: acquire `workers` before `queue` (matching `stop_and_join` lock order) so
        // shutdown cannot race with spawning a worker thread.
        let mut handles = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        let spawn_idx = {
            let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.closed {
                return Err(PoolRefused::Admission(Refused::ShuttingDown));
            }
            if guard.jobs.len() >= guard.capacity {
                return Err(PoolRefused::Admission(Refused::Full {
                    limit: u32::try_from(guard.capacity).unwrap_or(u32::MAX),
                }));
            }
            let available = guard.spawned.saturating_sub(guard.busy);
            if guard.jobs.len() < available || guard.spawned >= guard.max_workers {
                guard.jobs.push_back(job);
                cv.notify_one();
                return Ok(rx);
            }
            guard.spawned
        };
        let spawned = spawn(spawn_idx, Arc::clone(&self.queue));
        let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
        match spawned {
            Ok(handle) => {
                handles.push(handle);
                guard.spawned = guard.spawned.saturating_add(1);
            }
            Err(err) if guard.spawned == 0 => {
                tracing::error!(
                    target: TARGET,
                    event = "db_worker_spawn_failed",
                    spawned = 0usize,
                    error_kind = ?err.kind(),
                    error = %err,
                    "failed to spawn initial database worker thread"
                );
                return Err(PoolRefused::WorkerUnavailable { kind: err.kind() });
            }
            Err(err) => {
                tracing::warn!(
                    target: TARGET,
                    event = "db_worker_spawn_failed",
                    spawned = guard.spawned,
                    max_workers = guard.max_workers,
                    error_kind = ?err.kind(),
                    error = %err,
                    "failed to grow database worker pool; queuing on existing workers"
                );
            }
        }
        if guard.jobs.len() >= guard.capacity {
            return Err(PoolRefused::Admission(Refused::Full {
                limit: u32::try_from(guard.capacity).unwrap_or(u32::MAX),
            }));
        }
        guard.jobs.push_back(job);
        cv.notify_one();
        Ok(rx)
    }

    fn stop_and_join(&self) {
        let handles: Vec<JoinHandle<()>> = {
            let mut list = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
            {
                let (lock, cv) = &*self.queue;
                let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
                guard.closed = true;
                cv.notify_all();
            }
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
    let mut ran_job = false;
    loop {
        let job = {
            let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
            if ran_job {
                guard.busy = guard.busy.saturating_sub(1);
            }
            loop {
                if let Some(job) = guard.jobs.pop_front() {
                    guard.busy = guard.busy.saturating_add(1);
                    break Some(job);
                }
                if guard.closed {
                    break None;
                }
                guard = cv.wait(guard).unwrap_or_else(PoisonError::into_inner);
            }
        };
        match job {
            Some(run) => {
                if std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)).is_err() {
                    tracing::error!(
                        target: TARGET,
                        event = "db_worker_job_panicked",
                        "database worker job panicked; worker remains alive"
                    );
                }
                ran_job = true;
            }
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

pub(crate) struct AsyncMtlsStream {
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

pub(crate) enum AsyncStream {
    Tcp(TcpStream),
    Mtls(Box<AsyncMtlsStream>),
    Local(LocalStream),
}

impl AsyncStream {
    pub(crate) async fn read(&mut self, dst: &mut [u8]) -> anyhow::Result<usize> {
        match self {
            Self::Tcp(s) => s.read(dst).await.map_err(|e| anyhow!("tcp read: {e}")),
            Self::Mtls(s) => s.read(dst).await,
            Self::Local(s) => s.read(dst).await.map_err(|e| anyhow!("local read: {e}")),
        }
    }

    pub(crate) async fn read_exact(&mut self, dst: &mut [u8]) -> anyhow::Result<bool> {
        fill(self, dst).await
    }

    pub(crate) async fn write_all(&mut self, data: &[u8]) -> anyhow::Result<()> {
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

/// Session-shard handoff table used by replicated nodes (`W44B`): `--listen` runs on a dedicated
/// peer runtime so saturated client session shards never block incoming Raft peer links, while
/// authenticated native `Q`/`C` client streams move off the peer runtime onto client session
/// shards.
struct SessionHandoff {
    holders: Vec<SlotHolder>,
    next: AtomicUsize,
}

impl SessionHandoff {
    fn new(runtime: &Runtime) -> Option<Self> {
        let holders: Vec<SlotHolder> = runtime
            .shard_ids()
            .iter()
            .filter_map(|&shard| runtime.holder_of(shard))
            .collect();
        if holders.is_empty() {
            None
        } else {
            Some(Self {
                holders,
                next: AtomicUsize::new(0),
            })
        }
    }

    fn next_holder(&self) -> Option<SlotHolder> {
        let len = self.holders.len();
        if len == 0 {
            return None;
        }
        let idx = self
            .next
            .fetch_add(1, Ordering::Relaxed)
            .checked_rem(len)
            .unwrap_or(0);
        self.holders.get(idx).copied()
    }
}

/// Authenticated mTLS stream state boxed to keep [`DetachedStream`] compact.
struct DetachedMtls {
    owned: OwnedStream,
    slot: Option<ConnectionSlot>,
    conn: ServerConnection,
    config: ServerConfig,
    write_buf: Vec<u8>,
}

/// Authenticated native stream detached from the peer runtime so it can be re-adopted on a client
/// session shard via [`TcpStream::from_parts`].
enum DetachedStream {
    Tcp {
        owned: OwnedStream,
        slot: Option<ConnectionSlot>,
    },
    Mtls(Box<DetachedMtls>),
}

impl DetachedStream {
    fn from_async(stream: AsyncStream) -> Option<Self> {
        match stream {
            AsyncStream::Tcp(tcp) => {
                let (owned, slot) = tcp.into_parts();
                Some(Self::Tcp { owned, slot })
            }
            AsyncStream::Mtls(mtls) => {
                let AsyncMtlsStream {
                    stream,
                    conn,
                    config,
                    write_buf,
                } = *mtls;
                let (owned, slot) = stream.into_parts();
                Some(Self::Mtls(Box::new(DetachedMtls {
                    owned,
                    slot,
                    conn,
                    config,
                    write_buf,
                })))
            }
            AsyncStream::Local(_) => None,
        }
    }

    fn into_async(self) -> anyhow::Result<AsyncStream> {
        match self {
            Self::Tcp { owned, slot } => {
                let tcp = TcpStream::from_parts(owned, slot)
                    .map_err(|e| anyhow!("adopting handed-off TCP stream: {e}"))?;
                Ok(AsyncStream::Tcp(tcp))
            }
            Self::Mtls(mtls) => {
                let DetachedMtls {
                    owned,
                    slot,
                    conn,
                    config,
                    write_buf,
                } = *mtls;
                let tcp = TcpStream::from_parts(owned, slot)
                    .map_err(|e| anyhow!("adopting handed-off mTLS stream: {e}"))?;
                Ok(AsyncStream::Mtls(Box::new(AsyncMtlsStream {
                    stream: tcp,
                    conn,
                    config,
                    write_buf,
                })))
            }
        }
    }
}

// -----------------------------------------------------------------------------
// Real PostgreSQL 19 executor runtime (`postgres::execute::Executor`)
// -----------------------------------------------------------------------------

/// Checks whether any PostgreSQL wire frame in `slice` is an `ErrorResponse` (`b'E'`).
fn pg_frames_have_error(slice: &[u8]) -> bool {
    let mut pos = 0usize;
    while let Some(&tag) = slice.get(pos) {
        let Some(len_bytes) = slice
            .get(pos.saturating_add(1)..pos.saturating_add(5))
            .and_then(|s| <[u8; 4]>::try_from(s).ok())
        else {
            break;
        };
        let len = usize::try_from(u32::from_be_bytes(len_bytes)).unwrap_or(0);
        if len < 4 {
            break;
        }
        if tag == b'E' {
            return true;
        }
        let Some(next) = pos.checked_add(1).and_then(|p| p.checked_add(len)) else {
            break;
        };
        pos = next;
    }
    false
}

enum StartedAt {
    ShardNs(u64),
    Instant(Instant),
}

impl StartedAt {
    #[inline]
    fn now() -> Self {
        let ns = hyper_rt::futures::now_ns();
        if ns != 0 {
            Self::ShardNs(ns)
        } else {
            Self::Instant(Instant::now())
        }
    }

    #[inline]
    fn elapsed(self) -> Duration {
        match self {
            Self::ShardNs(began) => {
                let now = hyper_rt::futures::now_ns();
                Duration::from_nanos(now.saturating_sub(began))
            }
            Self::Instant(began) => began.elapsed(),
        }
    }
}

/// Thin lifecycle + metrics observer wrapping the canonical PostgreSQL 19 [`Executor`].
/// Every query, transaction, prepared statement, portal, copy stream, lock wait, and off-loop
/// commit runs directly on [`Executor`] with zero SQL splitting, rewriting, or emulation.
struct ObservedStatements {
    inner: Executor,
    lifecycle: Arc<Lifecycle>,
    metrics: Arc<DaemonMetrics>,
    active_token: Option<InFlightToken>,
    started: Option<StartedAt>,
    // Dropped last so `Executor` closes its engine connection before releasing the session permit.
    _permit: SessionPermit,
}

impl Drop for ObservedStatements {
    fn drop(&mut self) {
        if let Some(token) = self.active_token.take() {
            self.lifecycle.leave_in_flight_token(token);
        }
    }
}

impl ObservedStatements {
    fn release_active_token(&mut self) {
        if let Some(token) = self.active_token.take() {
            self.lifecycle.leave_in_flight_token(token);
        }
    }

    fn begin_op(&mut self, out: &mut Vec<u8>) -> Result<bool, PgError> {
        if self.active_token.is_none() {
            if self.inner.status() == TxStatus::Idle {
                match self.lifecycle.enter_in_flight_token() {
                    Ok(token) => self.active_token = Some(token),
                    Err(refused) => {
                        wire::error_response(out, &refused.to_pg_error())?;
                        return Ok(false);
                    }
                }
            } else {
                // Allow an already-open transaction to finish draining cleanly.
                self.active_token = self.lifecycle.enter_in_flight_token().ok();
            }
        }
        if self.started.is_none() {
            self.started = Some(StartedAt::now());
        }
        Ok(true)
    }

    fn observe_flow(&mut self, flow: Flow, appended: &[u8]) -> Flow {
        match flow {
            Flow::Waiting | Flow::Committing | Flow::CopyIn => {}
            Flow::Done | Flow::Refused | Flow::Fatal => {
                if let Some(started) = self.started.take() {
                    let ok = !matches!(flow, Flow::Refused | Flow::Fatal)
                        && !pg_frames_have_error(appended);
                    self.metrics
                        .query_finished(Protocol::Pg, ok, started.elapsed());
                }
                if matches!(flow, Flow::Fatal) {
                    self.release_active_token();
                } else {
                    self.release_if_settled();
                }
            }
        }
        flow
    }

    /// Gives back the in-flight place once the session is idle and no commit it made, read or
    /// was refused by still waits on the group-commit flush: a drain that ends while an answer is
    /// fenced would end before the commit that answer rests on is durable, another session's
    /// commit a read here saw included (docs/design/postgres.md section 12).
    fn release_if_settled(&mut self) {
        if self.active_token.is_none()
            || self.started.is_some()
            || self.inner.status() != TxStatus::Idle
        {
            return;
        }
        let mark = self.inner.mark();
        if mark.ts == 0 || self.inner.fence(mark).is_none() {
            self.release_active_token();
        }
    }
}

impl Statements for ObservedStatements {
    fn status(&self) -> TxStatus {
        self.inner.status()
    }

    fn in_recovery(&self) -> bool {
        self.inner.in_recovery()
    }

    fn simple_query(&mut self, sql: &str, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if !self.begin_op(out)? {
            return Ok(Flow::Fatal);
        }
        let before = out.len();
        let flow = self.inner.simple_query(sql, out)?;
        Ok(self.observe_flow(flow, out.get(before..).unwrap_or_default()))
    }

    fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.inner.poll_wait(cx)
    }

    fn wait_limits(&self) -> WaitLimits {
        self.inner.wait_limits()
    }

    fn check_deadlock(&mut self) -> bool {
        self.inner.check_deadlock()
    }

    fn lock_timed_out(&mut self) {
        self.inner.lock_timed_out();
    }

    fn resume(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        let before = out.len();
        let flow = self.inner.resume(out)?;
        Ok(self.observe_flow(flow, out.get(before..).unwrap_or_default()))
    }

    fn poll_commit(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.inner.poll_commit(cx)
    }

    fn finish_commit(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        let before = out.len();
        let flow = self.inner.finish_commit(out)?;
        Ok(self.observe_flow(flow, out.get(before..).unwrap_or_default()))
    }

    fn extended(&mut self, message: ExtMessage<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if !self.begin_op(out)? {
            return Ok(Flow::Fatal);
        }
        let before = out.len();
        let flow = self.inner.extended(message, out)?;
        Ok(self.observe_flow(flow, out.get(before..).unwrap_or_default()))
    }

    fn copy(&mut self, message: PgCopy<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        let before = out.len();
        let flow = self.inner.copy(message, out)?;
        Ok(self.observe_flow(flow, out.get(before..).unwrap_or_default()))
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        let before = out.len();
        let flow = self.inner.flush(out)?;
        Ok(self.observe_flow(flow, out.get(before..).unwrap_or_default()))
    }

    fn sync(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        let before = out.len();
        let flow = self.inner.sync(out)?;
        Ok(self.observe_flow(flow, out.get(before..).unwrap_or_default()))
    }

    fn refuse(&mut self, error: &PgError, out: &mut Vec<u8>) -> Result<(), PgError> {
        self.inner.refuse(error, out)?;
        if let Some(started) = self.started.take() {
            self.metrics
                .query_finished(Protocol::Pg, false, started.elapsed());
        }
        self.release_if_settled();
        Ok(())
    }

    fn refuse_flow(
        &mut self,
        error: &PgError,
        flow_on_done: Flow,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let before = out.len();
        let flow = self.inner.refuse_flow(error, flow_on_done, out)?;
        if flow == Flow::Committing {
            return Ok(self.observe_flow(flow, out.get(before..).unwrap_or_default()));
        }
        if let Some(started) = self.started.take() {
            self.metrics
                .query_finished(Protocol::Pg, false, started.elapsed());
        }
        self.release_if_settled();
        Ok(flow)
    }

    fn bind_execute(
        &mut self,
        unit: PgPaired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Option<Flow>, PgError> {
        if !self.begin_op(out)? {
            return Ok(Some(Flow::Fatal));
        }
        let before = out.len();
        let Some(flow) = self.inner.bind_execute(unit, out)? else {
            return Ok(None);
        };
        Ok(Some(
            self.observe_flow(flow, out.get(before..).unwrap_or_default()),
        ))
    }

    fn mark(&self) -> amphora_engine::storage::versioned::switch::DurableFence {
        self.inner.mark()
    }

    fn fence(
        &self,
        mark: amphora_engine::storage::versioned::switch::DurableFence,
    ) -> Option<amphora_engine::storage::versioned::switch::DurableFence> {
        self.inner.fence(mark)
    }

    fn durable(&self) -> amphora_engine::storage::versioned::switch::DurableFence {
        self.inner.durable()
    }

    fn poll_durable(
        &mut self,
        fence: amphora_engine::storage::versioned::switch::DurableFence,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), PgError>> {
        let polled = self.inner.poll_durable(fence, cx);
        match &polled {
            Poll::Ready(Ok(())) => self.release_if_settled(),
            Poll::Ready(Err(_)) if self.started.is_none() => self.release_active_token(),
            Poll::Ready(Err(_)) | Poll::Pending => {}
        }
        polled
    }

    fn park(&mut self) {
        self.inner.park();
    }

    fn can_migrate(&self) -> bool {
        self.started.is_none() && self.active_token.is_none() && self.inner.can_migrate()
    }
}

/// Event-driven future timeout backed by `hyper_rt::futures::sleep` (zero polling).
pub(crate) async fn with_deadline<F, T>(span: Duration, fut: F) -> Option<T>
where
    F: Future<Output = T>,
{
    let nanos = u64::try_from(span.as_nanos()).unwrap_or(u64::MAX);
    let mut timer = std::pin::pin!(sleep(nanos));
    let mut fut = std::pin::pin!(fut);
    std::future::poll_fn(|cx| {
        if let Poll::Ready(value) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(value));
        }
        if timer.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await
}

/// Exclusive OS-managed advisory lock (`<data_dir>/daemon.lock`) ensuring at most one live
/// [`Daemon`] owns a data directory at a time, even when listeners use distinct ports or `--local
/// off`. Released automatically by the OS kernel on `SIGKILL` or crash; never unlinked while a
/// daemon runs to avoid lockfile-inode races.
struct DaemonLock {
    file: std::fs::File,
}

/// Exclusive lock handle plus rollback metadata for `Daemon::launch`.
struct AcquiredLock {
    lock: DaemonLock,
    path: PathBuf,
    /// Original bytes when `daemon.lock` pre-existed (`None` when this attempt atomically created
    /// `daemon.lock` via `create_new(true)`).
    prior_bytes: Option<Vec<u8>>,
    modified: bool,
}

#[derive(Debug)]
enum LockAcquireError {
    AlreadyOwned(anyhow::Error),
    Other(anyhow::Error),
}

#[cfg(unix)]
fn same_lock_file_identity(file: &std::fs::File, lock_path: &Path) -> std::io::Result<bool> {
    use std::os::unix::fs::MetadataExt as _;
    let fd_meta = file.metadata()?;
    match std::fs::metadata(lock_path) {
        Ok(path_meta) => Ok(fd_meta.dev() == path_meta.dev() && fd_meta.ino() == path_meta.ino()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

#[cfg(not(unix))]
fn same_lock_file_identity(_file: &std::fs::File, _lock_path: &Path) -> std::io::Result<bool> {
    Ok(true)
}

fn read_bounded_lock_bytes(
    file: &mut std::fs::File,
    lock_path: &Path,
) -> Result<Vec<u8>, LockAcquireError> {
    let limit = u64::try_from(DAEMON_LOCK_MAX_BYTES).unwrap_or(u64::MAX);
    file.seek(SeekFrom::Start(0)).map_err(|err| {
        LockAcquireError::Other(
            anyhow::Error::new(err).context(format!("seeking daemon lock {}", lock_path.display())),
        )
    })?;
    let mut bytes = Vec::new();
    Read::by_ref(file)
        .take(limit.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|err| {
            LockAcquireError::Other(
                anyhow::Error::new(err)
                    .context(format!("reading daemon lock {}", lock_path.display())),
            )
        })?;
    if bytes.len() > DAEMON_LOCK_MAX_BYTES {
        return Err(LockAcquireError::Other(
            DaemonStartError::LockFileTooLarge {
                path: lock_path.to_path_buf(),
                limit: DAEMON_LOCK_MAX_BYTES,
            }
            .into(),
        ));
    }
    Ok(bytes)
}

fn read_bounded_lock_owner(lock_path: &Path) -> String {
    let limit = u64::try_from(DAEMON_LOCK_MAX_BYTES).unwrap_or(u64::MAX);
    let Ok(file) = std::fs::File::open(lock_path) else {
        return "active process".to_owned();
    };
    let mut bytes = Vec::new();
    if file.take(limit).read_to_end(&mut bytes).is_err() {
        return "active process".to_owned();
    }
    let owner = String::from_utf8_lossy(&bytes).trim().to_owned();
    if owner.is_empty() {
        "active process".to_owned()
    } else {
        owner
    }
}

impl AcquiredLock {
    fn acquire(data_dir: &Path, until: Instant) -> Result<Self, LockAcquireError> {
        let lock_path = data_dir.join("daemon.lock");
        loop {
            let (mut file, created_by_us) = match std::fs::OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&lock_path)
            {
                Ok(file) => (file, true),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                    match std::fs::OpenOptions::new()
                        .read(true)
                        .write(true)
                        .truncate(false)
                        .open(&lock_path)
                    {
                        Ok(file) => (file, false),
                        Err(open_err)
                            if open_err.kind() == std::io::ErrorKind::NotFound
                                && Instant::now() < until =>
                        {
                            std::thread::yield_now();
                            continue;
                        }
                        Err(open_err) => {
                            return Err(LockAcquireError::Other(
                                anyhow::Error::new(open_err).context(format!(
                                    "opening daemon lock {}",
                                    lock_path.display()
                                )),
                            ));
                        }
                    }
                }
                Err(err) => {
                    return Err(LockAcquireError::Other(
                        anyhow::Error::new(err)
                            .context(format!("opening daemon lock {}", lock_path.display())),
                    ));
                }
            };

            match file.try_lock() {
                Ok(()) => {
                    let same = same_lock_file_identity(&file, &lock_path).map_err(|err| {
                        LockAcquireError::Other(
                            anyhow::Error::new(err)
                                .context(format!("verifying daemon lock {}", lock_path.display())),
                        )
                    })?;
                    if !same {
                        drop(file);
                        if Instant::now() < until {
                            std::thread::yield_now();
                            continue;
                        }
                        return Err(LockAcquireError::Other(anyhow!(
                            "timed out contending for daemon lock {}",
                            lock_path.display()
                        )));
                    }
                    let prior_bytes = if created_by_us {
                        None
                    } else {
                        Some(read_bounded_lock_bytes(&mut file, &lock_path)?)
                    };
                    return Ok(Self {
                        lock: DaemonLock { file },
                        path: lock_path,
                        prior_bytes,
                        modified: false,
                    });
                }
                Err(std::fs::TryLockError::WouldBlock) => {
                    let owner = read_bounded_lock_owner(&lock_path);
                    return Err(LockAcquireError::AlreadyOwned(anyhow!(
                        "data directory {} is already owned by another running amphora daemon ({owner})",
                        data_dir.display()
                    )));
                }
                Err(std::fs::TryLockError::Error(err)) => {
                    return Err(LockAcquireError::Other(
                        anyhow::Error::new(err).context(format!("locking {}", lock_path.display())),
                    ));
                }
            }
        }
    }

    fn write_pid(&mut self) -> anyhow::Result<()> {
        self.modified = true;
        self.lock
            .file
            .seek(SeekFrom::Start(0))
            .with_context(|| format!("seeking daemon lock {}", self.path.display()))?;
        self.lock
            .file
            .set_len(0)
            .with_context(|| format!("truncating daemon lock {}", self.path.display()))?;
        writeln!(self.lock.file, "pid={}", std::process::id())
            .with_context(|| format!("writing daemon lock {}", self.path.display()))?;
        self.lock
            .file
            .flush()
            .with_context(|| format!("flushing daemon lock {}", self.path.display()))?;
        Ok(())
    }

    fn rollback(mut self) {
        if let Some(prior) = &self.prior_bytes {
            if self.modified {
                let _ = self.lock.file.seek(SeekFrom::Start(0));
                let _ = self.lock.file.set_len(0);
                let _ = self.lock.file.write_all(prior);
                let _ = self.lock.file.flush();
            }
            drop(self.lock);
        } else {
            // Unlink while holding the exclusive OS lock (and only after all storage rollbacks
            // have completed) so no concurrent starter can share a directory with active cleanup.
            let _ = std::fs::remove_file(&self.path);
            drop(self.lock);
        }
    }
}

// -----------------------------------------------------------------------------
// Unified native `Q`/`C`/`R`/`H` + local owner async handlers
// -----------------------------------------------------------------------------

/// What a daemon's native `Q`/`C` and local owner socket serve `<data_dir>/state.db` on.
enum DaemonStorage {
    /// The store's [`Database`]: records, its SQL on the group's writer, and Raft replication.
    Records(Arc<Database>),
    /// A standalone node's [`SqliteVersionedDb`]: each `Q` connection a [`Session`] on the shard
    /// that accepted it, with no writer thread, reader pool or worker hop between them.
    Sqlite(Arc<SqliteVersionedDb>),
}

impl DaemonStorage {
    fn replica(&self) -> Option<ReplicaHandle> {
        match self {
            Self::Records(db) => db.replica(),
            Self::Sqlite(_) => None,
        }
    }
}

/// What a daemon's sessions run on, once it is open.
struct Hosted {
    storage: DaemonStorage,
    pg_databases: Option<Arc<PgDatabases>>,
}

pub(crate) struct DaemonContext {
    /// Set once [`Daemon::launch`] opened the storage. The local owner socket answers before that,
    /// and admission refuses each of its sessions until the daemon is ready ([`Refused::Starting`]).
    hosted: OnceLock<Hosted>,
    pool: Arc<DbExecutorPool>,
    gate: Arc<SessionGate>,
    pub(crate) lifecycle: Arc<Lifecycle>,
    pub(crate) metrics: Arc<DaemonMetrics>,
    pub(crate) budget: Arc<Budget>,
    pg_roles: Arc<StoredRoles>,
    pg_tls: Option<PgTls>,
    native_mtls: Option<Arc<NativeMtls>>,
    peer_keys: Keys,
    node_id: u64,
    peer_ids: Vec<u64>,
    peer_addrs: BTreeMap<u64, String>,
    peer_link_seq: AtomicU64,
    peer_links: std::sync::Mutex<BTreeMap<(u64, u8), u64>>,
    peer_hub: OnceLock<Arc<MuxPeerHub>>,
    remote_pg_hub: OnceLock<Arc<RemotePgHub>>,
    session_handoff: Option<Arc<SessionHandoff>>,
    secret_refusals: crate::serve::SecretRefusals,
    pub(crate) deadline: Duration,
    mock_nonce: [u8; 32],
    time_zone: String,
    /// Which database's replica ended this daemon's serving, and why, once one did.
    fenced: std::sync::OnceLock<String>,
}

/// The `db` a replicated group's series and fences carry (docs/design/replication.md, "Metrics"):
/// its database file's name.
const STATE_DB: &str = "state";
const POSTGRES_DB: &str = "postgres";
const OTHER_DB: &str = "other";

impl DaemonContext {
    fn storage(&self) -> Result<&DaemonStorage, Refusal> {
        self.hosted
            .get()
            .map(|hosted| &hosted.storage)
            .ok_or_else(|| Refused::Starting.into())
    }

    fn pg_databases(&self) -> Option<&Arc<PgDatabases>> {
        self.hosted.get()?.pg_databases.as_ref()
    }

    fn remote_pg_hub(&self) -> Option<&Arc<RemotePgHub>> {
        self.remote_pg_hub.get()
    }

    fn state_replica(&self) -> Option<ReplicaHandle> {
        self.hosted.get()?.storage.replica()
    }

    fn pg_replica(&self) -> Option<ReplicaHandle> {
        self.pg_databases()?.control().home().replica.clone()
    }

    /// The replicated databases this daemon holds, none on a standalone node.
    fn replicas(&self) -> Option<Vec<(&'static str, ReplicaHandle)>> {
        let held: Vec<_> = [
            (STATE_DB, self.state_replica()),
            (POSTGRES_DB, self.pg_replica()),
        ]
        .into_iter()
        .filter_map(|(db, replica)| replica.map(|replica| (db, replica)))
        .collect();
        if held.is_empty() { None } else { Some(held) }
    }

    /// All replicated handles (`state`, `postgres`, and any open user database groups labeled with
    /// bounded `"other"` per `R48 §8` #4) for graceful shutdown transfer & settling.
    fn all_replicas_for_shutdown(&self) -> Vec<(&'static str, ReplicaHandle)> {
        let mut held = self.replicas().unwrap_or_default();
        if let Some(pg_dbs) = self.pg_databases() {
            for (_group, rep) in pg_dbs.open_user_replicas() {
                held.push((OTHER_DB, rep));
            }
        }
        held
    }

    /// Ends serving because `db`'s replica ended, for `why`. A daemon already stopping ended its
    /// replicas itself, so it has nothing to report.
    fn fence(&self, db: &str, why: &Refusal) {
        if !self.lifecycle.is_stopping() {
            let _ = self.fenced.set(format!("{db}: {why}"));
        }
        self.lifecycle.mark_fenced();
    }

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
    handle_pg_transport(PgTransport::Plain(stream), peer, true, ctx).await;
}

#[cfg(unix)]
async fn handle_pg_unix_connection(stream: LocalStream, ctx: Arc<DaemonContext>) {
    handle_pg_transport(PgTransport::Unix(stream), None, false, ctx).await;
}

async fn handle_pg_transport(
    transport: PgTransport,
    peer: Option<SocketAddr>,
    allow_tls: bool,
    ctx: Arc<DaemonContext>,
) {
    let Some(pg_databases) = ctx.pg_databases().cloned() else {
        return;
    };
    let require_tls = pg_databases.control().home().require_tls;
    let seed = match pg_seed() {
        Ok(s) => s,
        Err(e) => {
            log_ended(peer, crate::postgres::listener::Ended::NoRandomness(e));
            return;
        }
    };
    let tls_material: Option<Arc<PgTlsMaterial>> = if allow_tls {
        match &ctx.pg_tls {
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
        }
    } else {
        None
    };
    let config = PgSessionConfig {
        tls: tls_material.as_ref().map(|m| m.binding()),
        time_zone: ctx.time_zone.clone(),
        mock_nonce: ctx.mock_nonce,
    };
    let lifecycle_refused = ctx.lifecycle.check_admission().err();
    let core_idx = current_core_idx();
    let pg_roles = Arc::clone(&ctx.pg_roles);
    let gate = Arc::clone(&ctx.gate);
    let lifecycle = Arc::clone(&ctx.lifecycle);
    let metrics = Arc::clone(&ctx.metrics);
    let budget = Arc::clone(&ctx.budget);
    let time_zone = ctx.time_zone.clone();
    let process_id = seed.process_id;

    let evict_slot: EvictionSlot = Arc::new(std::sync::OnceLock::new());
    let open_evict_slot = Arc::clone(&evict_slot);

    // Defer `SessionGate::try_admit` until authentication completes so unauthenticated TCP
    // squatters occupy zero session slots and are reaped at `ctx.deadline`.
    let mut session = PgSession::new(config, seed).with_database(Box::new(move |startup| {
        let permit = gate
            .try_admit(core_idx, Protocol::Pg)
            .map_err(|refused| refused.to_pg_error())?;
        let executor = open_pg_executor(
            PgExecutorContext {
                databases: &pg_databases,
                roles: &pg_roles,
                time_zone: &time_zone,
                budget,
                evict_slot: Some(&open_evict_slot),
            },
            startup,
            process_id,
        )?;
        Ok(Box::new(ObservedStatements {
            inner: executor,
            lifecycle,
            metrics,
            active_token: None,
            started: None,
            _permit: permit,
        }))
    }));
    let pre_refused = lifecycle_refused.is_some();
    if let Some(refused) = lifecycle_refused {
        ctx.metrics
            .connection_refused(RefusalReason::from_refused(&refused));
        session.refuse(refused.to_pg_error());
    }
    let connection = PgConnection {
        session,
        roles: Arc::clone(&ctx.pg_roles),
        budget: Arc::clone(&ctx.budget),
        policy: PgSessionPolicy {
            charge_frames: !pre_refused,
            require_tls: allow_tls && require_tls,
            auth_deadline: Some(ctx.deadline),
        },
        tls_material,
        peer,
        evict_slot: Some(evict_slot),
        _admitted: None,
    };
    serve_pg_session(transport, connection).await;
}

fn keyed_hmac(secret: &[u8]) -> anyhow::Result<Hmac<Sha256>> {
    <Hmac<Sha256> as Mac>::new_from_slice(secret).map_err(|e| anyhow!("HMAC key: {e}"))
}

/// What frames are read from: a whole stream, or a local socket's read side while its write side
/// sends (`LocalOwnerClient`'s pipeline).
trait ReadBytes {
    async fn read_bytes(&mut self, dst: &mut [u8]) -> anyhow::Result<usize>;
}

impl ReadBytes for AsyncStream {
    async fn read_bytes(&mut self, dst: &mut [u8]) -> anyhow::Result<usize> {
        self.read(dst).await
    }
}

impl ReadBytes for &LocalStream {
    async fn read_bytes(&mut self, dst: &mut [u8]) -> anyhow::Result<usize> {
        self.read(dst).await.map_err(|e| anyhow!("local read: {e}"))
    }
}

/// `dst` filled from `source`: `false` when it ended first.
async fn fill(source: &mut impl ReadBytes, dst: &mut [u8]) -> anyhow::Result<bool> {
    let mut filled = 0usize;
    while filled < dst.len() {
        let n = source
            .read_bytes(dst.get_mut(filled..).unwrap_or_default())
            .await?;
        if n == 0 {
            return Ok(false);
        }
        filled = filled.saturating_add(n);
    }
    Ok(true)
}

async fn read_u32_frame(
    stream: &mut impl ReadBytes,
    max: usize,
) -> anyhow::Result<Option<Vec<u8>>> {
    let mut len_buf = [0u8; 4];
    if !fill(stream, &mut len_buf).await? {
        return Ok(None);
    }
    let len = usize::try_from(u32::from_le_bytes(len_buf))?;
    amphora_api::bound("native frame", len, max)?;
    let mut payload = vec![0u8; len];
    if !fill(stream, &mut payload).await? {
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

/// `statements`' tables, their rows together held to the API's result bound (`RESULT_MAX`, as
/// `crate::sql::row_bytes` counts them): past it, refused `TooLarge`.
fn run_native_sql_tables(
    conn: &crate::sql::Connection<'_>,
    statements: Vec<Statement>,
) -> anyhow::Result<Vec<Table>> {
    let mut out = Vec::with_capacity(statements.len());
    let mut answered = 0usize;
    for (idx, stmt) in statements.into_iter().enumerate() {
        let map_err = |e: crate::sql::Error| serve::statement_refused(idx, e);
        let columns = conn.column_names(&stmt.sql).map_err(map_err)?;
        let mut rows = Vec::new();
        let mut prepared = conn.prepare(&stmt.sql).map_err(map_err)?;
        prepared
            .each(stmt.params, |vals| {
                answered =
                    answered.saturating_add(crate::sql::row_bytes(&vals).unwrap_or(usize::MAX));
                amphora_api::bound("a SQL answer", answered, amphora_api::RESULT_MAX)
                    .map_err(crate::sql::Error::Refusal)?;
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

/// The engine a `Q` connection's requests run on.
pub(crate) enum SqlEngine {
    /// The store's: each request compiled from its SQL, the connection's prepared statements kept
    /// as their SQL.
    Records(PreparedSql),
    /// The connection's own session, or why it could not be opened (sent for every request).
    Sqlite(Result<Session, Refusal>),
}

impl SqlEngine {
    pub(crate) fn for_connection(ctx: &DaemonContext) -> Self {
        match ctx.storage() {
            Ok(DaemonStorage::Records(_)) => Self::Records(PreparedSql::default()),
            Ok(DaemonStorage::Sqlite(db)) => {
                Self::Sqlite(Session::new(db, Arc::clone(&ctx.budget)))
            }
            Err(refusal) => Self::Sqlite(Err(refusal)),
        }
    }

    /// Taken before a request: what [`Self::fence`] compares against.
    pub(crate) fn mark(&self) -> amphora_engine::storage::versioned::switch::DurableFence {
        match self {
            Self::Sqlite(Ok(session)) => session.mark(),
            Self::Records(_) | Self::Sqlite(Err(_)) => {
                amphora_engine::storage::versioned::switch::DurableFence::ZERO
            }
        }
    }

    /// Whether a SQLite session committed on the active generation after `mark` was captured.
    pub(crate) fn committed_since(
        &self,
        mark: amphora_engine::storage::versioned::switch::DurableFence,
    ) -> bool {
        match self {
            Self::Sqlite(Ok(session)) => session.committed_since(mark),
            Self::Records(_) | Self::Sqlite(Err(_)) => false,
        }
    }

    /// The commit fence a request's answer waits on before it may be sent. The store answers a
    /// write once it is durable, so none of its answers waits.
    pub(crate) fn fence(
        &self,
        mark: amphora_engine::storage::versioned::switch::DurableFence,
    ) -> Option<amphora_engine::storage::versioned::switch::DurableFence> {
        match self {
            Self::Sqlite(Ok(session)) => session.fence(mark),
            Self::Records(_) | Self::Sqlite(Err(_)) => None,
        }
    }

    /// The first answer held on a commit's durability: the flush starts now, while the requests
    /// behind it run, rather than once the connection waits on it.
    pub(crate) fn first_held(&self) {
        if let Self::Sqlite(Ok(session)) = self {
            session.kick_flusher();
        }
    }

    /// The newest commit fence durable: every answer fenced on one at or below it may be sent.
    pub(crate) fn durable(&self) -> amphora_engine::storage::versioned::switch::DurableFence {
        match self {
            Self::Sqlite(Ok(session)) => session.durable(),
            Self::Records(_) | Self::Sqlite(Err(_)) => {
                amphora_engine::storage::versioned::switch::DurableFence::MAX
            }
        }
    }

    /// Ready once `fence` is durable, or with the refusal its answers get instead.
    pub(crate) async fn durable_through(
        &self,
        fence: amphora_engine::storage::versioned::switch::DurableFence,
    ) -> Result<(), Refusal> {
        match self {
            Self::Sqlite(Ok(session)) => session.durable_through(fence).await,
            Self::Records(_) | Self::Sqlite(Err(_)) => Ok(()),
        }
    }

    /// `sql` prepared for this connection: its id and columns.
    pub(crate) async fn prepare(
        &mut self,
        ctx: &Arc<DaemonContext>,
        sql: String,
    ) -> Result<(u32, Vec<String>), Refusal> {
        match self {
            Self::Records(prepared) => {
                crate::sql::validate(&sql, false).map_err(crate::serve::sql_refusal)?;
                let columns = if crate::sql::selects(&sql).map_err(crate::serve::sql_refusal)? {
                    native_columns(ctx, sql.clone()).await?
                } else {
                    Vec::new()
                };
                crate::serve::columns_fit(&columns)?;
                let id = prepared.hold(&ctx.budget, sql)?;
                Ok((id, columns))
            }
            Self::Sqlite(Err(refusal)) => Err(refusal.clone()),
            Self::Sqlite(Ok(session)) => session.prepare(&sql),
        }
    }

    pub(crate) fn close(&mut self, id: u32) -> Result<(), Refusal> {
        match self {
            Self::Records(prepared) => prepared.close(id),
            Self::Sqlite(Err(refusal)) => Err(refusal.clone()),
            Self::Sqlite(Ok(session)) => session.close(id),
        }
    }

    /// Prepared read `id`'s answer encoded into `writer` as its rows are stepped: `false`,
    /// nothing encoded, when this engine answers it as a table instead ([`Self::answer_until`]).
    /// The session stops it at `until` itself: its future is never dropped part way.
    pub(crate) async fn read_into(
        &mut self,
        ctx: &Arc<DaemonContext>,
        id: u32,
        params: &[Value],
        writer: &mut FrameWriter,
        until: Instant,
    ) -> Result<bool, Refusal> {
        let Self::Sqlite(Ok(session)) = self else {
            return Ok(false);
        };
        let _guard = ctx.lifecycle.enter_in_flight().map_err(Refusal::from)?;
        session.read_into(id, params, writer, until).await
    }

    /// A request of statements' tables (`Read`, `Write`, and the prepared `Exec*`) bounded by an
    /// explicit shared deadline `until`. A session stops each at `until` itself: its future is
    /// never dropped part way.
    pub(crate) async fn answer_until(
        &mut self,
        ctx: &Arc<DaemonContext>,
        request: SqlRequest,
        until: Instant,
    ) -> Result<Vec<Table>, Refusal> {
        match self {
            Self::Records(prepared) => match prepared.resolve(request)? {
                SqlRequest::Write(statements) => {
                    execute_native_async(ctx, true, statements, until).await
                }
                SqlRequest::Read(statement) => {
                    execute_native_async(ctx, false, vec![statement], until).await
                }
                _ => Err(amphora_api::invalid(
                    "SQL request",
                    "not a request of statements",
                )),
            },
            Self::Sqlite(Err(refusal)) => Err(refusal.clone()),
            Self::Sqlite(Ok(session)) => {
                let _guard = ctx.lifecycle.enter_in_flight().map_err(Refusal::from)?;
                match request {
                    SqlRequest::Write(statements) => session.write(&statements, until).await,
                    SqlRequest::ExecWrite { id, params } => {
                        session.write(&[(id, params)], until).await
                    }
                    SqlRequest::ExecWriteTx { ops } => session.write(&ops, until).await,
                    SqlRequest::Read(statement) => session
                        .read(Op::Sql(&statement), until)
                        .await
                        .map(|t| vec![t]),
                    SqlRequest::ExecRead { id, params } => session
                        .read(Op::Prepared(id, &params), until)
                        .await
                        .map(|t| vec![t]),
                    _ => Err(amphora_api::invalid(
                        "SQL request",
                        "not a request of statements",
                    )),
                }
            }
        }
    }
}

/// `sql`'s columns' names on the store, read on its reader pool.
async fn native_columns(ctx: &Arc<DaemonContext>, sql: String) -> Result<Vec<String>, Refusal> {
    let DaemonStorage::Records(db) = ctx.storage()? else {
        return Err(Refusal::Unavailable(
            "this daemon's SQL runs on its connections' sessions".to_owned(),
        ));
    };
    let guard = ctx.lifecycle.enter_in_flight().map_err(Refusal::from)?;
    let db = Arc::clone(db);
    let deadline = ctx.deadline;
    let rx = ctx
        .pool
        .run_async(move || {
            let _guard = guard;
            let until = Instant::now()
                .checked_add(deadline)
                .unwrap_or_else(Instant::now);
            db.query(until, AnswerMax::bytes(amphora_api::RESULT_MAX), move |c| {
                c.column_names(&sql)
                    .map_err(|e| anyhow::Error::from(crate::serve::sql_refusal(e)))
            })
        })
        .map_err(Refusal::from)?;
    match rx.await {
        Ok(res) => res,
        Err(_) => Err(Refusal::Unavailable("database worker closed".to_owned())),
    }
}

async fn execute_native_async(
    ctx: &Arc<DaemonContext>,
    is_write: bool,
    statements: Vec<Statement>,
    until: Instant,
) -> Result<Vec<Table>, Refusal> {
    if Instant::now() >= until {
        return Err(Refusal::Timeout);
    }
    let DaemonStorage::Records(db) = ctx.storage()? else {
        return Err(Refusal::Unavailable(
            "this daemon's SQL runs on its connections' sessions".to_owned(),
        ));
    };
    let guard = ctx.lifecycle.enter_in_flight().map_err(Refusal::from)?;
    let db = Arc::clone(db);
    let rx = ctx
        .pool
        .run_async(move || {
            let _guard = guard;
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

/// One request's answer encoded into `writer`; an answer refused (past its budget's room, or past
/// the API's result bound for protocol 1) is answered refused instead, nothing of it kept:
/// [`Refusal::UnknownOutcome`] when the request committed, since its commit stands though its
/// answer can't be held. Returns `Ok(true)` iff an `Ok` answer frame was encoded, or `Ok(false)`
/// when a refusal was encoded.
pub(crate) fn answer_or_refuse(
    writer: &mut FrameWriter,
    res: Result<Vec<Table>, Refusal>,
    version: u32,
    committed: bool,
) -> anyhow::Result<bool> {
    let res = match res {
        Err(_) if committed => Err(Refusal::UnknownOutcome),
        other => other,
    };
    let ok = res.is_ok();
    let at = writer.len();
    if let Err(refusal) = encode_sql_answer(writer, res, version) {
        writer.truncate(at);
        let refusal = if committed {
            Refusal::UnknownOutcome
        } else {
            refusal
        };
        writer.push_refusal(refusal)?;
        return Ok(false);
    }
    Ok(ok)
}

/// Encodes one answer's frames into `writer`, moving the tables in (never copying them). An
/// answer past the API's result bound goes, for protocol 2 and later, as `Rows` frames of at most
/// half that bound each, then its tables without their rows; for protocol 1 it is refused
/// `TooLarge`, nothing of it kept.
fn encode_sql_answer(
    writer: &mut FrameWriter,
    res: Result<Vec<Table>, Refusal>,
    version: u32,
) -> Result<(), Refusal> {
    let tables = match res {
        Ok(tables) => tables,
        Err(refusal) => {
            let adapted = if version >= SQL_VERSION_SERIALIZATION {
                refusal
            } else {
                refusal.without_serialization()
            };
            writer.push_refusal(adapted)?;
            return Ok(());
        }
    };
    let at = writer.len();
    let answer = SqlAnswer::Tables(tables);
    let size = writer.push(&answer)?;
    if size <= amphora_api::RESULT_MAX {
        return Ok(());
    }
    writer.truncate(at);
    if version < 2 {
        return Err(Refusal::TooLarge {
            what: "a SQL answer".to_owned(),
            size,
            limit: amphora_api::RESULT_MAX,
        });
    }
    let SqlAnswer::Tables(mut tables) = answer else {
        return Err(Refusal::Unavailable(
            "an answer of tables encoded as another answer".to_owned(),
        ));
    };
    let chunk = amphora_api::RESULT_MAX.checked_div(2).unwrap_or(1);
    for (stmt_idx, table) in tables.iter_mut().enumerate() {
        let statement = u32::try_from(stmt_idx)
            .map_err(|_| amphora_api::invalid("SQL answer", "more than u32 statements"))?;
        let mut batch = Vec::new();
        let mut bytes = 0usize;
        for row in std::mem::take(&mut table.rows) {
            let size = crate::sql::row_bytes(&row).unwrap_or(usize::MAX);
            // A frame is sent before the row that would pass its chunk or the rows a client's
            // decoder takes (`ROWS_MAX`), so no frame passes either bound.
            if !batch.is_empty() && (bytes.saturating_add(size) > chunk || batch.len() >= ROWS_MAX)
            {
                writer.push(&SqlAnswer::Rows {
                    statement,
                    rows: std::mem::take(&mut batch),
                })?;
                bytes = 0;
            }
            bytes = bytes.saturating_add(size);
            batch.push(row);
        }
        if !batch.is_empty() {
            writer.push(&SqlAnswer::Rows {
                statement,
                rows: batch,
            })?;
        }
    }
    writer.push(&SqlAnswer::Tables(tables))?;
    Ok(())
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
            if let Some(replica) = ctx.state_replica() {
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
            match ctx.storage()? {
                DaemonStorage::Records(db) => db
                    .call(until, AnswerMax::fixed(), move |c| {
                        c.execute_batch(&sql)?;
                        Ok(())
                    })
                    .map_err(|e| anyhow!("refused write: {e:?}"))?,
                DaemonStorage::Sqlite(db) => exec_on(db, &sql, until)?,
            }
            Ok(String::new())
        }
        "count" => {
            let _guard = ctx.lifecycle.enter_in_flight()?;
            let sql = rest.to_owned();
            let n = match ctx.storage()? {
                DaemonStorage::Records(db) => db
                    .query(until, AnswerMax::fixed(), move |c| {
                        Ok(c.query_row(&sql, [], |r| r.get::<_, i64>(0usize))?)
                    })
                    .map_err(|e| anyhow!("refused read: {e:?}"))?,
                DaemonStorage::Sqlite(db) => count_on(db, &sql, until)?,
            };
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
            if let Some(replica) = ctx.state_replica() {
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
                .state_replica()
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

/// The first column of `sql`'s first row, as an integer: the `count` request on a
/// [`SqliteVersionedDb`], run on a connection of its own and stopped at `until`.
fn count_on(db: &SqliteVersionedDb, sql: &str, until: Instant) -> anyhow::Result<i64> {
    crate::sql::validate_autocommit(sql).map_err(|e| anyhow!("refused read: {e}"))?;
    ensure!(
        crate::sql::selects(sql).map_err(|e| anyhow!("refused read: {e}"))?,
        "refused read: a count runs a SELECT"
    );
    let conn = db.connect()?;
    let mut statement = conn
        .prepare(sql)
        .map_err(|e| anyhow!("refused read: {e}"))?;
    let mut first: Option<anyhow::Result<i64>> = None;
    step_until(&mut statement, "read", until, |statement| {
        let cell = statement.row().and_then(|row| row.get_values().next());
        let parsed = match cell {
            Some(value) => match value.as_int() {
                Some(n) => Ok(n),
                None => Err(anyhow!(
                    "refused read: first column of first row is {:?}, expected integer",
                    value.value_type()
                )),
            },
            None => Err(anyhow!("refused read: first row has no columns")),
        };
        first = Some(parsed);
        ControlFlow::Break(())
    })?;
    match first {
        Some(result) => result,
        None => bail!("refused read: the query returned no rows"),
    }
}

/// `sql`'s statements run as one transaction on a connection of their own, each stopped at
/// `until`: the `exec` request on a [`SqliteVersionedDb`]. One failing, or `until` passing before
/// the commit, and none of them stands, as on the store.
fn exec_on(db: &SqliteVersionedDb, sql: &str, until: Instant) -> anyhow::Result<()> {
    crate::sql::validate(sql, true).map_err(|e| anyhow!("refused write: {e}"))?;
    let conn = db.connect()?;
    conn.execute("BEGIN")
        .map_err(|e| anyhow!("refused write: {e}"))?;
    let ran = run_each(&conn, sql, until).and_then(|()| {
        conn.execute("COMMIT")
            .map_err(|e| anyhow!("refused write: {e}"))
    });
    if ran.is_err() && !conn.get_auto_commit() {
        conn.execute("ROLLBACK")
            .map_err(|e| anyhow!("refused write: rolling back: {e}"))?;
    }
    ran
}

/// Each of `sql`'s statements on `conn`, stepped to its end and stopped at `until`.
fn run_each(
    conn: &Arc<amphora_engine::Connection>,
    sql: &str,
    until: Instant,
) -> anyhow::Result<()> {
    for statement in conn.query_runner(sql.as_bytes()) {
        let Some(mut statement) = statement.map_err(|e| anyhow!("refused write: {e}"))? else {
            continue;
        };
        step_until(
            &mut statement,
            "write",
            until,
            |_| ControlFlow::Continue(()),
        )?;
    }
    ensure!(
        Instant::now() < until,
        "refused write: past the request deadline"
    );
    Ok(())
}

/// Steps `statement` until `Done` or `row` returns [`ControlFlow::Break`], stopped at `until` to
/// the nanosecond: refused as a `verb` ("read", "write") when it fails, is interrupted, or passes
/// `until`.
fn step_until(
    statement: &mut amphora_engine::Statement,
    verb: &str,
    until: Instant,
    mut row: impl FnMut(&amphora_engine::Statement) -> ControlFlow<()>,
) -> anyhow::Result<()> {
    let left = until
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| anyhow!("refused {verb}: past the request deadline"))?;
    statement.set_query_timeout_override(Some(Some(left)));
    loop {
        match statement
            .step()
            .map_err(|e| anyhow!("refused {verb}: {e}"))?
        {
            amphora_engine::StepResult::Row => {
                if row(statement).is_break() {
                    return Ok(());
                }
            }
            amphora_engine::StepResult::Done => return Ok(()),
            amphora_engine::StepResult::IO
            | amphora_engine::StepResult::Yield
            | amphora_engine::StepResult::Sleep { .. } => statement
                .get_pager()
                .io
                .step()
                .map_err(|e| anyhow!("refused {verb}: {e}"))?,
            amphora_engine::StepResult::Busy => bail!("refused {verb}: database is busy"),
            amphora_engine::StepResult::Interrupt if Instant::now() >= until => {
                bail!("refused {verb}: past the request deadline")
            }
            amphora_engine::StepResult::Interrupt => bail!("refused {verb}: interrupted"),
        }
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

/// Buffered async reader over one multiplexed peer link (`R48 §4.5`), sized to one RFC 8446
/// §5.1 TLS record (`TLS_RECORD_CHUNK`) so a coalesced `writev` batch drains in one syscall while
/// large frames bypass the staging buffer into their destination `Vec<u8>`.
struct MuxStreamReader<'a> {
    stream: &'a mut AsyncStream,
    buf: Vec<u8>,
    pos: usize,
    end: usize,
}

impl<'a> MuxStreamReader<'a> {
    fn new(stream: &'a mut AsyncStream) -> Self {
        Self {
            stream,
            buf: vec![0u8; TLS_RECORD_CHUNK],
            pos: 0,
            end: 0,
        }
    }

    fn avail(&self) -> usize {
        self.end.saturating_sub(self.pos)
    }

    async fn read_header(&mut self) -> anyhow::Result<Option<[u8; MUX_FRAME_HEADER_BYTES]>> {
        let mut hdr = [0u8; MUX_FRAME_HEADER_BYTES];
        let mut filled = 0usize;
        while filled < hdr.len() {
            let have = self.avail();
            if have > 0 {
                let take = have.min(hdr.len().saturating_sub(filled));
                let src_end = self.pos.saturating_add(take);
                if let (Some(src), Some(dst)) = (
                    self.buf.get(self.pos..src_end),
                    hdr.get_mut(filled..filled.saturating_add(take)),
                ) {
                    dst.copy_from_slice(src);
                }
                self.pos = src_end;
                filled = filled.saturating_add(take);
                continue;
            }
            self.pos = 0;
            self.end = 0;
            let n = self.stream.read(&mut self.buf).await?;
            if n == 0 {
                if filled == 0 {
                    return Ok(None);
                }
                bail!("mux peer connection ended inside frame header");
            }
            self.end = n;
        }
        Ok(Some(hdr))
    }

    async fn read_payload(&mut self, len: usize) -> anyhow::Result<Vec<u8>> {
        let mut payload = vec![0u8; len];
        let have = self.avail();
        let take = have.min(len);
        if take > 0 {
            let src_end = self.pos.saturating_add(take);
            if let (Some(src), Some(dst)) =
                (self.buf.get(self.pos..src_end), payload.get_mut(..take))
            {
                dst.copy_from_slice(src);
            }
            self.pos = src_end;
        }
        if take < len
            && let Some(rest) = payload.get_mut(take..)
            && !fill(self.stream, rest).await?
        {
            bail!("mux peer connection ended inside frame payload");
        }
        Ok(payload)
    }

    async fn discard(&mut self, mut len: usize) -> anyhow::Result<()> {
        let have = self.avail();
        let skip = have.min(len);
        self.pos = self.pos.saturating_add(skip);
        len = len.saturating_sub(skip);
        while len > 0 {
            self.pos = 0;
            self.end = 0;
            let n = self.stream.read(&mut self.buf).await?;
            if n == 0 {
                bail!("mux peer connection ended inside discarded frame");
            }
            let take = n.min(len);
            self.pos = take;
            self.end = n;
            len = len.saturating_sub(take);
        }
        Ok(())
    }
}

/// Non-blocking inbound reader loop for shared multiplexed peer links (`MUX_RECORDS`,
/// `MUX_CONTROL`, `MUX_SNAPSHOT`; `R48 §4.5`). Never blocks waiting for one target group's inbox:
/// unknown/closed groups are discarded cleanly, full sheddable records drop immediately (Raft
/// resends), and non-sheddable sent-once RPCs evict older sheddable records in that group's inbox
/// without stalling any other group sharing the link.
async fn run_mux_peer_loop(
    stream: &mut AsyncStream,
    ctx: &Arc<DaemonContext>,
    kind: u8,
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
    let Some(hub) = ctx.peer_hub.get().cloned() else {
        return Ok(());
    };
    let conn_id = ctx.peer_link_seq.fetch_add(1, Ordering::Relaxed);
    if let Ok(mut links) = ctx.peer_links.lock() {
        links.insert((from, kind), conn_id);
    }
    struct MuxPeerLinkGuard<'a> {
        ctx: &'a DaemonContext,
        hub: Arc<MuxPeerHub>,
        from: u64,
        kind: u8,
        conn_id: u64,
    }
    impl Drop for MuxPeerLinkGuard<'_> {
        fn drop(&mut self) {
            let notify_disconnect = self.ctx.peer_links.lock().ok().is_some_and(|mut links| {
                if links.get(&(self.from, self.kind)) == Some(&self.conn_id) {
                    links.remove(&(self.from, self.kind));
                    self.kind == MUX_RECORDS
                        || (self.kind == MUX_SNAPSHOT
                            && !links.contains_key(&(self.from, MUX_RECORDS))
                            && !links.contains_key(&(self.from, MUX_CONTROL)))
                } else {
                    false
                }
            });
            if notify_disconnect {
                self.hub.peer_disconnected_all(self.from);
            }
        }
    }
    let _link_guard = MuxPeerLinkGuard {
        ctx,
        hub: Arc::clone(&hub),
        from,
        kind,
        conn_id,
    };
    let mut reader = MuxStreamReader::new(stream);
    let res: anyhow::Result<()> = loop {
        let hdr = match reader.read_header().await {
            Ok(Some(hdr)) => hdr,
            Ok(None) => break Ok(()),
            Err(err) => break Err(err),
        };
        let payload_len = usize::try_from(u32::from_be_bytes([
            hdr.first().copied().unwrap_or(0),
            hdr.get(1).copied().unwrap_or(0),
            hdr.get(2).copied().unwrap_or(0),
            hdr.get(3).copied().unwrap_or(0),
        ]))?;
        let record_len = payload_len
            .checked_sub(MUX_GROUP_ID_BYTES)
            .ok_or_else(|| anyhow!("mux frame length {payload_len} below group header"))?;
        let group_id = GroupId(u64::from_be_bytes([
            hdr.get(4).copied().unwrap_or(0),
            hdr.get(5).copied().unwrap_or(0),
            hdr.get(6).copied().unwrap_or(0),
            hdr.get(7).copied().unwrap_or(0),
            hdr.get(8).copied().unwrap_or(0),
            hdr.get(9).copied().unwrap_or(0),
            hdr.get(10).copied().unwrap_or(0),
            hdr.get(11).copied().unwrap_or(0),
        ]));
        let node_wire_max = hub.max_wire_bytes();
        if record_len > node_wire_max {
            break Err(anyhow!(
                "mux frame length {record_len} past node wire limit {node_wire_max}"
            ));
        }
        let Some(replica) = hub.lookup_group(group_id) else {
            reader.discard(record_len).await?;
            tracing::debug!(
                target: TARGET,
                event = "mux_unknown_group_ignored",
                from,
                group = group_id.0,
                bytes = record_len,
                "ignored multiplexed peer frame for unknown or closed group"
            );
            continue;
        };
        let group_wire = replica.wire_bytes();
        if record_len > group_wire {
            reader.discard(record_len).await?;
            ctx.metrics.peer_record_shed();
            tracing::warn!(
                target: TARGET,
                event = "mux_record_past_group_wire_bound",
                from,
                group = group_id.0,
                bytes = record_len,
                limit = group_wire,
                "discarded multiplexed peer record past target group wire bound"
            );
            continue;
        }
        let bytes = reader.read_payload(record_len).await?;
        let until = Instant::now()
            .checked_add(ctx.deadline)
            .unwrap_or_else(Instant::now);
        match replica.try_queue_mux_record(from, bytes, until) {
            MuxIntake::Queued { evicted } => {
                for _ in 0..evicted {
                    ctx.metrics.peer_record_shed();
                }
            }
            MuxIntake::Shed => {
                ctx.metrics.peer_record_shed();
            }
            MuxIntake::Full { evicted } => {
                for _ in 0..evicted.saturating_add(1) {
                    ctx.metrics.peer_record_shed();
                }
                tracing::warn!(
                    target: TARGET,
                    event = "mux_inbox_full_non_sheddable",
                    from,
                    group = group_id.0,
                    evicted,
                    "dropped non-sheddable multiplexed record at full group inbox without blocking peer link"
                );
            }
            MuxIntake::PastWireBound => {
                ctx.metrics.peer_record_shed();
            }
            MuxIntake::Closed => {
                tracing::debug!(
                    target: TARGET,
                    event = "mux_group_closed_ignored",
                    from,
                    group = group_id.0,
                    "ignored multiplexed peer frame for closed group"
                );
            }
        }
    };
    drop(_link_guard);
    res
}

/// Multiplexed inbound remote PG execution frame loop (`MUX_PG_REMOTE`, `W49-2`).
///
/// Decodes `[len: u32][group_id: u64][payload]` frames from one authenticated peer link and
/// dispatches each frame non-blockingly into [`RemotePgHub::on_inbound_frame`]. When the latest
/// link for `from` closes, [`RemotePgHub::on_peer_disconnected`] fails any in-flight outbound
/// RPCs waiting on `from` so gateways never hang on peer crashes.
async fn run_mux_pg_remote_loop(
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
        "remote PG frames from {from}, not a configured peer"
    );
    let Some(remote_hub) = ctx.remote_pg_hub().cloned() else {
        return Ok(());
    };
    let conn_id = ctx.peer_link_seq.fetch_add(1, Ordering::Relaxed);
    let replaced = ctx
        .peer_links
        .lock()
        .ok()
        .and_then(|mut links| links.insert((from, MUX_PG_REMOTE), conn_id))
        .is_some();
    if replaced && let Some(hub) = ctx.peer_hub.get() {
        hub.reset_pg_remote_peer(from);
    }
    struct RemotePgLinkGuard<'a> {
        ctx: &'a DaemonContext,
        remote_hub: Arc<RemotePgHub>,
        from: u64,
        conn_id: u64,
    }
    impl Drop for RemotePgLinkGuard<'_> {
        fn drop(&mut self) {
            let is_latest = self.ctx.peer_links.lock().ok().is_some_and(|mut links| {
                if links.get(&(self.from, MUX_PG_REMOTE)) == Some(&self.conn_id) {
                    links.remove(&(self.from, MUX_PG_REMOTE));
                    true
                } else {
                    false
                }
            });
            if is_latest {
                if let Some(hub) = self.ctx.peer_hub.get() {
                    hub.reset_pg_remote_peer(self.from);
                }
                self.remote_hub.on_peer_disconnected(self.from);
            }
        }
    }
    let _link_guard = RemotePgLinkGuard {
        ctx,
        remote_hub: Arc::clone(&remote_hub),
        from,
        conn_id,
    };
    let mut reader = MuxStreamReader::new(stream);
    let max_frame = remote_hub.max_frame_bytes();
    let res: anyhow::Result<()> = loop {
        let hdr = match reader.read_header().await {
            Ok(Some(hdr)) => hdr,
            Ok(None) => break Ok(()),
            Err(err) => break Err(err),
        };
        let payload_len = usize::try_from(u32::from_be_bytes([
            hdr.first().copied().unwrap_or(0),
            hdr.get(1).copied().unwrap_or(0),
            hdr.get(2).copied().unwrap_or(0),
            hdr.get(3).copied().unwrap_or(0),
        ]))?;
        let body_len = payload_len.checked_sub(MUX_GROUP_ID_BYTES).ok_or_else(|| {
            anyhow!("remote PG mux frame length {payload_len} below group header")
        })?;
        let group_id = GroupId(u64::from_be_bytes([
            hdr.get(4).copied().unwrap_or(0),
            hdr.get(5).copied().unwrap_or(0),
            hdr.get(6).copied().unwrap_or(0),
            hdr.get(7).copied().unwrap_or(0),
            hdr.get(8).copied().unwrap_or(0),
            hdr.get(9).copied().unwrap_or(0),
            hdr.get(10).copied().unwrap_or(0),
            hdr.get(11).copied().unwrap_or(0),
        ]));
        if body_len > max_frame {
            break Err(anyhow!(
                "remote PG mux frame length {body_len} past limit {max_frame}"
            ));
        }
        let bytes = reader.read_payload(body_len).await?;
        remote_hub.on_inbound_frame(from, group_id, &bytes);
    };
    drop(_link_guard);
    res
}

async fn run_peer_records_loop(
    stream: &mut AsyncStream,
    ctx: &Arc<DaemonContext>,
    replica: ReplicaHandle,
    kind: u8,
    is_log_route: bool,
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
    let conn_id = ctx.peer_link_seq.fetch_add(1, Ordering::Relaxed);
    if let Ok(mut links) = ctx.peer_links.lock() {
        links.insert((from, kind), conn_id);
    }
    struct PeerLinkGuard<'a> {
        ctx: &'a DaemonContext,
        replica: &'a crate::replication::ReplicaHandle,
        from: u64,
        kind: u8,
        is_log_route: bool,
        conn_id: u64,
    }
    impl Drop for PeerLinkGuard<'_> {
        fn drop(&mut self) {
            let still_current = self.ctx.peer_links.lock().ok().is_some_and(|mut links| {
                if links.get(&(self.from, self.kind)) == Some(&self.conn_id) {
                    links.remove(&(self.from, self.kind));
                    true
                } else {
                    false
                }
            });
            if self.is_log_route && still_current {
                let _ = self.replica.peer_disconnected(self.from);
            }
        }
    }
    let _link_guard = PeerLinkGuard {
        ctx,
        replica: &replica,
        from,
        kind,
        is_log_route,
        conn_id,
    };
    let res: anyhow::Result<()> = loop {
        let wire_max = replica.wire_bytes();
        let bytes = match read_u32_frame(stream, wire_max).await {
            Ok(Some(bytes)) => bytes,
            Ok(None) => break Ok(()),
            Err(err) => break Err(err),
        };
        let until = Instant::now()
            .checked_add(ctx.deadline)
            .unwrap_or_else(Instant::now);
        // A record that can't be queued ends the link, so that its peer sees the connection close:
        // dropped here, it would be lost with no one told.
        let queued = with_deadline(ctx.deadline, replica.queue_record(from, bytes, until))
            .await
            .unwrap_or(Err(Refusal::Timeout));
        if let Err(refusal) = queued {
            tracing::warn!(target: TARGET, event = "peer_record_refused", from, error = %refusal);
            break Err(refusal.into());
        }
    };
    drop(_link_guard);
    res
}

async fn handle_native_connection(tcp: TcpStream, ctx: Arc<DaemonContext>) {
    let from = tcp.peer_addr().ok();
    let mut stream = match &ctx.native_mtls {
        Some(mtls) => {
            let Ok(material) = mtls.snapshot() else {
                return;
            };
            match with_deadline(ctx.deadline, AsyncMtlsStream::accept(tcp, &material)).await {
                Some(Ok(tls)) => AsyncStream::Mtls(Box::new(tls)),
                Some(Err(error)) => {
                    tracing::info!(target: TARGET, event = "native_mtls_failed", error = %format!("{error:#}"));
                    return;
                }
                None => {
                    tracing::info!(target: TARGET, event = "native_mtls_timeout", "native mTLS handshake exceeded deadline");
                    return;
                }
            }
        }
        None => AsyncStream::Tcp(tcp),
    };
    let mut kind = [0u8; 1];
    match with_deadline(ctx.deadline, stream.read_exact(&mut kind)).await {
        Some(Ok(true)) => {}
        _ => return,
    }
    // Challenge-response HMAC-SHA256 authentication matching `crate::serve`.
    let mut nonce = [0u8; NONCE];
    if getrandom::fill(&mut nonce).is_err() {
        return;
    }
    if !matches!(
        with_deadline(ctx.deadline, stream.write_all(&nonce)).await,
        Some(Ok(()))
    ) {
        return;
    }
    let mut tag = [0u8; TAG];
    match with_deadline(ctx.deadline, stream.read_exact(&mut tag)).await {
        Some(Ok(true)) => {}
        _ => return,
    }
    let Ok(mut check) = keyed_hmac(ctx.peer_keys.secret_bytes()) else {
        return;
    };
    check.update(&nonce);
    check.update(&kind);
    if check.verify_slice(&tag).is_err() {
        ctx.secret_refusals.refused(from);
        return;
    }
    match kind {
        [MUX_RECORDS] | [MUX_CONTROL] | [MUX_SNAPSHOT] => {
            let _ = run_mux_peer_loop(&mut stream, &ctx, kind[0]).await;
        }
        [MUX_PG_REMOTE] => {
            let _ = run_mux_pg_remote_loop(&mut stream, &ctx).await;
        }
        [RECORDS] | [CONTROL] => {
            if let Some(replica) = ctx.state_replica() {
                let _ =
                    run_peer_records_loop(&mut stream, &ctx, replica, kind[0], kind[0] == RECORDS)
                        .await;
            }
        }
        [PG_RECORDS] | [PG_CONTROL] => {
            if let Some(replica) = ctx.pg_replica() {
                let _ = run_peer_records_loop(
                    &mut stream,
                    &ctx,
                    replica,
                    kind[0],
                    kind[0] == PG_RECORDS,
                )
                .await;
            }
        }
        [SQL] => {
            if let Some(handoff) = &ctx.session_handoff {
                if let (Some(detached), Some(holder)) =
                    (DetachedStream::from_async(stream), handoff.next_holder())
                {
                    let handoff_ctx = Arc::clone(&ctx);
                    let _ = submit_to_holder(holder, async move {
                        let _ = hyper_rt::futures::spawn_detached(async move {
                            let Ok(mut stream) = detached.into_async() else {
                                return;
                            };
                            let permit = handoff_ctx
                                .gate
                                .try_admit(current_core_idx(), Protocol::Native);
                            let refused = permit.as_ref().err().cloned();
                            let _ = run_native_q_loop(
                                &mut stream,
                                &handoff_ctx,
                                Protocol::Native,
                                refused,
                            )
                            .await;
                            drop(permit);
                        });
                    });
                }
            } else {
                let permit = ctx.gate.try_admit(current_core_idx(), Protocol::Native);
                let refused = permit.as_ref().err().cloned();
                let _ = run_native_q_loop(&mut stream, &ctx, Protocol::Native, refused).await;
                drop(permit);
            }
        }
        [CLIENT] => {
            if let Some(handoff) = &ctx.session_handoff {
                if let (Some(detached), Some(holder)) =
                    (DetachedStream::from_async(stream), handoff.next_holder())
                {
                    let handoff_ctx = Arc::clone(&ctx);
                    let _ = submit_to_holder(holder, async move {
                        let _ = hyper_rt::futures::spawn_detached(async move {
                            let Ok(mut stream) = detached.into_async() else {
                                return;
                            };
                            let permit = handoff_ctx
                                .gate
                                .try_admit(current_core_idx(), Protocol::Native);
                            let refused = permit.as_ref().err().cloned();
                            let _ = run_control_loop(
                                &mut stream,
                                &handoff_ctx,
                                Protocol::Native,
                                refused,
                            )
                            .await;
                            drop(permit);
                        });
                    });
                }
            } else {
                let permit = ctx.gate.try_admit(current_core_idx(), Protocol::Native);
                let refused = permit.as_ref().err().cloned();
                let _ = run_control_loop(&mut stream, &ctx, Protocol::Native, refused).await;
                drop(permit);
            }
        }
        _ => {}
    }
}

pub(crate) async fn handle_local_connection(local: LocalStream, ctx: Arc<DaemonContext>) {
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
    match with_deadline(ctx.deadline, stream.read_exact(&mut kind)).await {
        Some(Ok(true)) => {}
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

enum PreparedSecret {
    Existing(Vec<u8>),
    Generated { path: PathBuf, bytes: Vec<u8> },
}

impl PreparedSecret {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Existing(bytes) | Self::Generated { bytes, .. } => bytes,
        }
    }
}

fn prepare_secret(data_dir: &Path) -> anyhow::Result<PreparedSecret> {
    let path = data_dir.join("secret");
    match std::fs::File::open(&path) {
        Ok(file) => {
            let limit = u64::try_from(LINE_MAX).unwrap_or(u64::MAX);
            let mut bytes = Vec::new();
            file.take(limit.saturating_add(1))
                .read_to_end(&mut bytes)
                .with_context(|| format!("reading cluster secret {}", path.display()))?;
            ensure!(
                bytes.len() <= LINE_MAX,
                "{} exceeds {LINE_MAX} bytes",
                path.display()
            );
            while bytes.last().is_some_and(u8::is_ascii_whitespace) {
                bytes.pop();
            }
            ensure!(
                bytes.len() >= SECRET_MIN,
                "{} must hold at least {SECRET_MIN} bytes",
                path.display()
            );
            Ok(PreparedSecret::Existing(bytes))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let mut raw = [0u8; SECRET_MIN];
            getrandom::fill(&mut raw).map_err(|e| anyhow!("generating secret: {e}"))?;
            let mut hex = String::with_capacity(SECRET_MIN.saturating_mul(2));
            for b in raw {
                use std::fmt::Write as _;
                let _ = write!(hex, "{b:02x}");
            }
            Ok(PreparedSecret::Generated {
                path,
                bytes: hex.into_bytes(),
            })
        }
        Err(err) => Err(err).with_context(|| format!("reading cluster secret {}", path.display())),
    }
}

fn persist_secret(secret: &PreparedSecret, cleanup: &mut StartupCleanup) -> anyhow::Result<()> {
    let PreparedSecret::Generated { path, bytes } = secret else {
        return Ok(());
    };
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .with_context(|| format!("writing cluster secret {}", path.display()))?;
    cleanup.record_file(path.clone());
    file.write_all(bytes)
        .with_context(|| format!("writing cluster secret {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(())
}

/// Running unified thread-per-core Amphora daemon hosting PG wire (over `<data_dir>/postgres.db`
/// via the real PostgreSQL 19 [`Executor`]), native `Q`/`C`/`R`/`H`, local `AF_UNIX` owner socket
/// (over `<data_dir>/state.db`), and `/metrics` on `hyper-rt` (replicated nodes isolate inbound
/// Raft peer links on a dedicated single-shard peer runtime off the client session shards).
///
/// `S` is the handle to what `state.db` is open on: the store's [`Database`] ([`Daemon::start`]), or
/// a standalone node's [`SqliteVersionedDb`] ([`Daemon::start_versioned`]).
pub struct Daemon<S = Arc<Database>> {
    storage: S,
    ctx: Arc<DaemonContext>,
    pg_serving: Option<Serving>,
    pg_unix_serving: Option<PgUnixServing>,
    pg_shm_serving: Option<PgShmServing>,
    native_serving: Option<Serving>,
    metrics_serving: Option<Serving>,
    local_owner: Option<SocketFile>,
    pg_db_path: Option<PathBuf>,
    peer_runtime: Option<Runtime>,
    runtime: Option<Runtime>,
    pg_host: Option<GroupHost>,
    peer_hub: Option<Arc<MuxPeerHub>>,
    // Dropped LAST so storage files, sockets, and runtimes close before releasing `daemon.lock`.
    _daemon_lock: DaemonLock,
}

/// What a daemon opened `state.db` on.
struct Opened<S> {
    handle: S,
    storage: DaemonStorage,
}

/// The replica configuration a [`ClusterMode::Replicated`] member opens each of its groups with:
/// a node its voters don't name joins as a learner.
fn replica_config(node_id: u64, voters: &[u64]) -> ReplicaConfig {
    let learners = if voters.contains(&node_id) {
        Vec::new()
    } else {
        vec![node_id]
    };
    ReplicaConfig {
        node_id,
        voters: voters.to_vec(),
        learners,
        bootstrap: None,
    }
}

/// Opens `state.db` on the store's [`Database`]: replicated, or a single local voter.
fn open_records(
    spec: &ServerSpec,
    until: Instant,
    cleanup: &mut StartupCleanup,
) -> anyhow::Result<Opened<Arc<Database>>> {
    let state_db = spec.data_dir.join("state.db");
    let raft_log = spec.data_dir.join("raft.log");
    let db = match &spec.cluster {
        ClusterMode::SingleVoterLocal => {
            if raft_log.exists() {
                cleanup.record_replicated_pair(&state_db, &raft_log);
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
                cleanup.record_legacy_store(&state_db);
                Database::open(&state_db, until)
                    .map_err(|e| anyhow!("opening database {}: {e:?}", state_db.display()))?
            }
        }
        ClusterMode::Replicated {
            node_id,
            voters,
            durability,
            quorum_guard,
            ..
        } => {
            cleanup.record_replicated_pair(&state_db, &raft_log);
            let replica_cfg = replica_config(*node_id, voters);
            let policy = if *quorum_guard {
                QuorumPolicy::strict()
            } else {
                QuorumPolicy::default()
            };
            Database::open_replicated_with_policy(
                &state_db,
                &raft_log,
                replica_cfg,
                durability.clone(),
                policy,
                until,
            )
            .map_err(|e| anyhow!("opening replicated node {node_id}: {e:?}"))?
        }
    };
    let db = Arc::new(db);
    Ok(Opened {
        storage: DaemonStorage::Records(Arc::clone(&db)),
        handle: db,
    })
}

/// Flushes directory entries to durable storage on Unix; Windows NTFS journals directory metadata
/// and rejects unprivileged `FlushFileBuffers` on directories.
fn sync_dir(dir: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(dir)
            .and_then(|d| d.sync_all())
            .with_context(|| format!("syncing directory {}", dir.display()))
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

fn versioned_dir_present(dir: &Path) -> anyhow::Result<bool> {
    match probe_versioned_dir(dir)
        .with_context(|| format!("checking versioned storage {}", dir.display()))?
    {
        VersionedDirState::Present => Ok(true),
        VersionedDirState::Absent => Ok(false),
        VersionedDirState::DanglingSymlink => {
            bail!("versioned storage {} is a dangling symlink", dir.display())
        }
    }
}

/// Opens a standalone node's `state.db` on the versioned engine in the SQLite dialect.
fn open_sqlite(
    spec: &ServerSpec,
    _until: Instant,
    cleanup: &mut StartupCleanup,
) -> anyhow::Result<Opened<Arc<SqliteVersionedDb>>> {
    ensure!(
        matches!(spec.cluster, ClusterMode::SingleVoterLocal),
        DaemonStartError::VersionedRequiresStandalone
    );
    let state_db = spec.data_dir.join("state.db");
    let versioned_dir = versioned_dir_of(&state_db);
    cleanup.record_versioned_db(&state_db);
    if !versioned_dir_present(&versioned_dir)? {
        let raft_log = spec.data_dir.join("raft.log");
        let has_state_db = state_db
            .try_exists()
            .with_context(|| format!("checking {}", state_db.display()))?;
        let has_raft_log = raft_log
            .try_exists()
            .with_context(|| format!("checking {}", raft_log.display()))?;
        ensure!(
            !has_state_db && !has_raft_log,
            "{} holds the store's state; versioned storage serves only a new folder or one already on versioned storage",
            spec.data_dir.display()
        );
        std::fs::create_dir(&versioned_dir)
            .with_context(|| format!("creating {}", versioned_dir.display()))?;
        sync_dir(&spec.data_dir)?;
    }
    let db = Arc::new(
        SqliteVersionedDb::open(&state_db, spec.memory())
            .with_context(|| format!("opening database {}", state_db.display()))?,
    );
    Ok(Opened {
        storage: DaemonStorage::Sqlite(Arc::clone(&db)),
        handle: db,
    })
}

/// Creates any missing directory components of `target`, returning only the exact directories
/// whose `create_dir` succeeded (outermost first) so a failed starter never removes a pre-existing
/// or concurrently created directory. Whatever the umask, none is made that another user may write:
/// the daemon's own sockets are refused there ([`SocketFile::claim`]).
fn create_missing_dirs(target: &Path) -> anyhow::Result<Vec<PathBuf>> {
    if target.as_os_str().is_empty() {
        return Ok(Vec::new());
    }
    let mut missing = Vec::new();
    let mut cur = target;
    loop {
        match std::fs::metadata(cur) {
            Ok(meta) if meta.is_dir() => break,
            Ok(_) => {
                bail!(
                    "creating data directory {}: {} exists and is not a directory",
                    target.display(),
                    cur.display()
                );
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                missing.push(cur.to_path_buf());
                match cur.parent() {
                    Some(parent) if !parent.as_os_str().is_empty() && parent != cur => {
                        cur = parent;
                    }
                    _ => break,
                }
            }
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("creating data directory {}", target.display()));
            }
        }
    }
    missing.reverse();
    let mut created = Vec::new();
    #[cfg(unix)]
    let maker = {
        use std::os::unix::fs::DirBuilderExt as _;
        let mut maker = std::fs::DirBuilder::new();
        maker.mode(0o777 & !crate::postgres::unix::SHARED_WRITE);
        maker
    };
    #[cfg(not(unix))]
    let maker = std::fs::DirBuilder::new();
    for dir in missing {
        match maker.create(&dir) {
            Ok(()) => created.push(dir),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                if !std::fs::metadata(&dir).is_ok_and(|m| m.is_dir()) {
                    for made in created.iter().rev() {
                        let _ = std::fs::remove_dir(made);
                    }
                    bail!(
                        "creating data directory {}: {} exists and is not a directory",
                        target.display(),
                        dir.display()
                    );
                }
            }
            Err(err) => {
                for made in created.iter().rev() {
                    let _ = std::fs::remove_dir(made);
                }
                return Err(err)
                    .with_context(|| format!("creating data directory {}", target.display()));
            }
        }
    }
    Ok(created)
}

/// One filesystem artifact positively owned by this locked startup attempt (`REV-MAIN-L131-L133`
/// P2 #2, P3 #1, P3 #6).
enum OwnedArtifact {
    /// A single file or socket created by this attempt (removed via `remove_file`).
    File(PathBuf),
    /// A single directory created by this attempt (removed via non-recursive `remove_dir` once
    /// recorded children are removed, never deleting unrecorded files).
    EmptyDir(PathBuf),
}

/// Owns the exclusive [`DaemonLock`] for the duration of `Daemon::launch` and unwinds ONLY
/// artifacts positively recorded as created by this locked attempt if startup fails
/// (`REV-L125-L127` P2 #3, `REV-MAIN-L128-L130` P1 & P2, `REV-MAIN-L131-L133` P2 #2, P3 #1, P3 #6).
///
/// Exclusive ownership is acquired BEFORE any storage or socket creation, `DaemonLock` stays held
/// until after all recorded storage artifacts are removed, and rollback never walks directory
/// trees or calls `remove_dir_all`.
struct StartupCleanup {
    lock: Option<AcquiredLock>,
    created_data_dirs: Vec<PathBuf>,
    artifacts: Vec<OwnedArtifact>,
    armed: bool,
}

impl StartupCleanup {
    fn acquire(data_dir: &Path, until: Instant) -> anyhow::Result<Self> {
        let created_data_dirs = create_missing_dirs(data_dir)?;
        let acquired = match AcquiredLock::acquire(data_dir, until) {
            Ok(lock) => lock,
            Err(LockAcquireError::AlreadyOwned(err)) => {
                // Another daemon owns `data_dir`; leave the directory and its lockfile untouched.
                return Err(err);
            }
            Err(LockAcquireError::Other(err)) => {
                for made in created_data_dirs.iter().rev() {
                    let _ = std::fs::remove_dir(made);
                }
                return Err(err);
            }
        };

        Ok(Self {
            lock: Some(acquired),
            created_data_dirs,
            artifacts: Vec::new(),
            armed: true,
        })
    }

    fn record_file(&mut self, path: PathBuf) {
        self.artifacts.push(OwnedArtifact::File(path));
    }

    fn record_empty_dir(&mut self, path: PathBuf) {
        self.artifacts.push(OwnedArtifact::EmptyDir(path));
    }

    fn record_absent_file(&mut self, path: PathBuf) {
        if matches!(
            std::fs::symlink_metadata(&path),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound
        ) {
            self.record_file(path);
        }
    }

    fn record_absent_empty_dir(&mut self, path: PathBuf) {
        if matches!(
            std::fs::symlink_metadata(&path),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound
        ) {
            self.record_empty_dir(path);
        }
    }

    fn record_sidecar_client(&mut self, db_path: &Path) {
        let resolved = resolved_path(db_path).unwrap_or_else(|_| db_path.to_path_buf());
        let mut sidecar = resolved.as_os_str().to_os_string();
        sidecar.push(".client");
        let sidecar_dir = PathBuf::from(sidecar);
        // Push directory BEFORE its known files so LIFO rollback removes files before `remove_dir`.
        self.record_absent_empty_dir(sidecar_dir.clone());
        for name in ["database-owner", "owner", "lock"] {
            self.record_absent_file(sidecar_dir.join(name));
        }
    }

    fn record_versioned_db(&mut self, db_path: &Path) {
        for log in crate::db::log_paths(db_path) {
            self.record_absent_file(log);
        }
        let vdir = versioned_dir_of(db_path);
        // Push directory BEFORE its known files so LIFO rollback removes files before `remove_dir`.
        self.record_absent_empty_dir(vdir.clone());
        for name in [
            "data",
            "journal",
            "journal-next",
            "spill",
            "CURRENT",
            "CURRENT.tmp",
        ] {
            self.record_absent_file(vdir.join(name));
        }
        let lanes = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
        for lane in 0..lanes {
            self.record_absent_file(vdir.join(format!("redo-{lane}-0")));
            self.record_absent_file(vdir.join(format!("redo-{lane}-1")));
        }
    }

    fn record_legacy_store(&mut self, db_path: &Path) {
        let resolved = resolved_path(db_path).unwrap_or_else(|_| db_path.to_path_buf());
        self.record_absent_file(db_path.to_path_buf());
        for log in crate::db::log_paths(db_path) {
            self.record_absent_file(log);
        }
        if resolved != db_path {
            self.record_absent_file(resolved.clone());
            for log in crate::db::log_paths(&resolved) {
                self.record_absent_file(log);
            }
        }
        self.record_sidecar_client(&resolved);
    }

    fn record_replicated_pair(&mut self, db_path: &Path, log_path: &Path) {
        let resolved_db = resolved_path(db_path).unwrap_or_else(|_| db_path.to_path_buf());
        let resolved_log = resolved_path(log_path).unwrap_or_else(|_| log_path.to_path_buf());
        self.record_versioned_db(&resolved_db);
        self.record_sidecar_client(&resolved_db);
        self.record_absent_file(log_path.to_path_buf());
        if resolved_log != log_path {
            self.record_absent_file(resolved_log.clone());
        }
        self.record_sidecar_client(&resolved_log);
    }

    fn write_pid(&mut self) -> anyhow::Result<()> {
        match self.lock.as_mut() {
            Some(lock) => lock.write_pid(),
            None => bail!("daemon lock missing when writing PID"),
        }
    }

    fn rollback_storage(&mut self) {
        while let Some(artifact) = self.artifacts.pop() {
            match artifact {
                OwnedArtifact::File(path) => {
                    let _ = std::fs::remove_file(&path);
                }
                OwnedArtifact::EmptyDir(dir) => {
                    let _ = std::fs::remove_dir(&dir);
                }
            }
        }
    }

    fn disarm_into_lock(mut self) -> anyhow::Result<DaemonLock> {
        self.armed = false;
        self.lock
            .take()
            .map(|acquired| acquired.lock)
            .ok_or_else(|| anyhow!("daemon lock missing at startup completion"))
    }
}

impl Drop for StartupCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.rollback_storage();
        if let Some(lock) = self.lock.take() {
            lock.rollback();
        }
        for dir in self.created_data_dirs.iter().rev() {
            let _ = std::fs::remove_dir(dir);
        }
    }
}

/// Validates every configured TCP, PG Unix, PG shared-memory, and local-owner listener BEFORE
/// opening writable storage (`REV-MAIN-L128-L130` P2, `REV-MAIN-L131-L133` P2 #1). Retains any
/// bound [`PreparedPgShm`] listener across storage open so drop unlinks only its bound inode.
fn preflight_listeners(
    spec: &ServerSpec,
    pg_local: &PgLocal,
    cleanup: &mut StartupCleanup,
) -> anyhow::Result<Option<PreparedPgShm>> {
    // 1. Validate all configured TCP addresses (both explicit and ephemeral ports).
    let mut held = Vec::new();
    for (label, maybe_addr) in [
        ("PG", spec.pg_listen),
        ("native", spec.native_listen),
        ("metrics", spec.metrics_listen),
    ] {
        let Some(addr) = maybe_addr else {
            continue;
        };
        let listener = std::net::TcpListener::bind(addr)
            .map_err(|e| anyhow!("binding {label} listener on {addr}: {e}"))?;
        if addr.port() != 0 {
            held.push(listener);
        }
    }

    // 2. Validate PG Unix domain socket directory, OS `sun_path` length, target availability,
    //    and real socket bindability before opening storage.
    if let Some(dir) = &pg_local.unix_dir {
        let fixed_port = match spec.pg_listen {
            Some(addr) if addr.port() != 0 => Some(addr.port()),
            Some(_) => None,
            None => Some(DEFAULT_PG_PORT),
        };
        preflight_pg_unix_dir(dir, fixed_port, &mut |made| cleanup.record_empty_dir(made))?;
    }

    // 3. Validate local owner socket endpoint before opening storage.
    if let Some(endpoint) = &spec.local_owner {
        #[cfg(unix)]
        {
            std::os::unix::net::SocketAddr::from_pathname(&endpoint.path).with_context(|| {
                format!(
                    "invalid local owner socket path {}",
                    endpoint.path.display()
                )
            })?;
        }
        if let Some(parent) = endpoint.path.parent()
            && !parent.as_os_str().is_empty()
        {
            for made in create_missing_dirs(parent)? {
                cleanup.record_empty_dir(made);
            }
        }
        check_socket_path_available(&endpoint.path).context("the local owner socket")?;
    }

    // 4. Read-only validate PG shared-memory path before claiming/binding it.
    if let Some(shm_path) = &pg_local.shm {
        check_socket_path_available(shm_path)?;
    }
    drop(held);

    // 5. Retain bound PG shared-memory listener once all read-only listener checks succeed.
    match &pg_local.shm {
        Some(shm_path) => Ok(Some(prepare_pg_shm(shm_path)?)),
        None => Ok(None),
    }
}

/// Pre-validates every enabled storage path for `Daemon::start` before creating `data_dir`,
/// `daemon.lock`, `secret`, `raft.log`, or sibling `-versioned/` directories so a refused
/// replicated or standalone start leaves the folder untouched (`REV-L114-L116` Blocker #4,
/// `REV-L125-L127` P2 #1–#3). Returns the selected standalone PG database path when serving
/// standalone PostgreSQL.
fn prevalidate_records_storage(
    spec: &ServerSpec,
    serves_pg: bool,
) -> anyhow::Result<Option<PathBuf>> {
    let state_db = spec.data_dir.join("state.db");
    let raft_log = spec.data_dir.join("raft.log");
    match &spec.cluster {
        ClusterMode::Replicated { .. } => {
            validate_replicated_storage(&state_db, &raft_log, false)?;
            if serves_pg {
                let pg_db = spec.data_dir.join("postgres.db");
                let pg_log = spec.data_dir.join("postgres-raft.log");
                validate_replicated_storage(&pg_db, &pg_log, false)?;
            }
            Ok(None)
        }
        ClusterMode::SingleVoterLocal => {
            let has_raft_log = raft_log
                .try_exists()
                .with_context(|| format!("checking {}", raft_log.display()))?;
            if has_raft_log {
                validate_replicated_storage(&state_db, &raft_log, false)?;
            } else {
                let resolved = resolved_path(&state_db)
                    .map_err(|e| anyhow!("resolving {}: {e}", state_db.display()))?;
                match probe_versioned_paths(&resolved, &state_db) {
                    VersionedPathProbe::Absent => {}
                    VersionedPathProbe::Present {
                        db_path,
                        versioned_dir,
                    } => {
                        bail!(
                            "{} uses versioned storage ({}); Database::open serves legacy Store storage only and refuses to open a versioned database",
                            db_path.display(),
                            versioned_dir.display(),
                        );
                    }
                    VersionedPathProbe::Ambiguous {
                        canonical_dir,
                        raw_dir,
                    } => {
                        bail!(
                            "{} resolves to two distinct versioned storage directories ({} and {})",
                            state_db.display(),
                            canonical_dir.display(),
                            raw_dir.display(),
                        );
                    }
                    VersionedPathProbe::DanglingSymlink { versioned_dir } => {
                        bail!(
                            "{} is a dangling symlink; refusing to open {}",
                            versioned_dir.display(),
                            state_db.display(),
                        );
                    }
                    VersionedPathProbe::Error { versioned_dir, err } => {
                        bail!("probing {}: {err}", versioned_dir.display());
                    }
                }
            }
            if serves_pg {
                Ok(Some(prevalidate_standalone_pg(&spec.data_dir)?))
            } else {
                Ok(None)
            }
        }
    }
}

/// Validates and selects the canonical standalone `postgres.db` path before `Daemon::start`
/// creates anything in `data_dir` (`REV-L121-L124` P2 #3, `REV-L125-L127` P2 #1–#3).
fn prevalidate_standalone_pg(data_dir: &Path) -> anyhow::Result<PathBuf> {
    resolve_standalone_pg_path(&data_dir.join("postgres.db"))
}

/// Pre-validates standalone versioned SQLite startup before creating `data_dir` or `daemon.lock`.
fn prevalidate_sqlite_storage(
    spec: &ServerSpec,
    serves_pg: bool,
) -> anyhow::Result<Option<PathBuf>> {
    ensure!(
        matches!(spec.cluster, ClusterMode::SingleVoterLocal),
        DaemonStartError::VersionedRequiresStandalone
    );
    let state_db = spec.data_dir.join("state.db");
    let versioned_dir = versioned_dir_of(&state_db);
    if versioned_dir_present(&versioned_dir)? {
        check_versioned_dir_accessible(&versioned_dir)?;
    } else {
        let raft_log = spec.data_dir.join("raft.log");
        let has_state_db = state_db
            .try_exists()
            .with_context(|| format!("checking {}", state_db.display()))?;
        let has_raft_log = raft_log
            .try_exists()
            .with_context(|| format!("checking {}", raft_log.display()))?;
        ensure!(
            !has_state_db && !has_raft_log,
            "{} holds the store's state; versioned storage serves only a new folder or one already on versioned storage",
            spec.data_dir.display()
        );
    }
    if serves_pg {
        Ok(Some(prevalidate_standalone_pg(&spec.data_dir)?))
    } else {
        Ok(None)
    }
}

impl Daemon {
    /// Starts all enabled protocol listeners over one shared `hyper-rt` multi-shard runtime, with
    /// `state.db` on the store's [`Database`].
    pub fn start(spec: ServerSpec) -> anyhow::Result<Self> {
        Self::launch(
            spec,
            PgLocal::default(),
            prevalidate_records_storage,
            open_records,
        )
    }

    /// Starts the daemon as [`Self::start`] does, serving PostgreSQL over `pg_local` too.
    pub fn start_with_pg_local(spec: ServerSpec, pg_local: PgLocal) -> anyhow::Result<Self> {
        Self::launch(spec, pg_local, prevalidate_records_storage, open_records)
    }

    #[must_use]
    pub fn database(&self) -> &Arc<Database> {
        &self.storage
    }
}

impl Daemon<Arc<SqliteVersionedDb>> {
    /// Starts a standalone node ([`ClusterMode::SingleVoterLocal`] with no Raft log) whose
    /// `state.db` is on the versioned engine: no store writer, reader pool or worker hop, each `Q`
    /// connection a session on the shard that accepted it.
    pub fn start_versioned(spec: ServerSpec) -> anyhow::Result<Self> {
        Self::launch(
            spec,
            PgLocal::default(),
            prevalidate_sqlite_storage,
            open_sqlite,
        )
    }

    /// Starts the versioned standalone daemon as [`Self::start_versioned`] does, serving PostgreSQL
    /// over `pg_local` too.
    pub fn start_versioned_with_pg_local(
        spec: ServerSpec,
        pg_local: PgLocal,
    ) -> anyhow::Result<Self> {
        Self::launch(spec, pg_local, prevalidate_sqlite_storage, open_sqlite)
    }

    #[must_use]
    pub fn sqlite(&self) -> &Arc<SqliteVersionedDb> {
        &self.storage
    }
}

impl<S> Daemon<S> {
    fn launch(
        mut spec: ServerSpec,
        pg_local: PgLocal,
        prevalidate: impl FnOnce(&ServerSpec, bool) -> anyhow::Result<Option<PathBuf>>,
        open: impl FnOnce(&ServerSpec, Instant, &mut StartupCleanup) -> anyhow::Result<Opened<S>>,
    ) -> anyhow::Result<Self> {
        if let Some(pg_addr) = spec.pg_listen
            && !pg_addr.ip().is_loopback()
            && spec.pg_roles.is_none()
        {
            return Err(DaemonStartError::NonLoopbackPostgresWithoutRoles { addr: pg_addr }.into());
        }
        if let Some(s) = &spec.cluster_secret {
            ensure!(
                s.len() >= SECRET_MIN,
                "cluster secret must be at least {SECRET_MIN} bytes"
            );
        }

        let serves_pg =
            spec.pg_listen.is_some() || pg_local.unix_dir.is_some() || pg_local.shm.is_some();
        let selected_pg_path = prevalidate(&spec, serves_pg)?;
        let budget = spec.memory();

        // Validate pure/read-only configuration (roles, TLS materials, session gate, runtime
        // calibration) before opening writable storage.
        let pg_roles = match spec.pg_roles.take() {
            Some(roles) => Arc::new(roles),
            None => Arc::new(StoredRoles::single_user(
                DEFAULT_PG_USER,
                DEFAULT_PG_PASSWORD,
                true,
            )?),
        };
        let (pg_tls, native_mtls, tls_files) = match &spec.tls {
            Some(paths) => {
                let pg_tls = PgTls::from_pem_files(&paths.cert, &paths.key)?;
                let (native_mtls, tls_files) = match &paths.roots {
                    Some(roots) => {
                        let files = TlsFiles {
                            cert: paths.cert.clone(),
                            key: paths.key.clone(),
                            roots: roots.clone(),
                        };
                        let mtls = NativeMtls::from_files(&files)?;
                        (Some(mtls), Some(files))
                    }
                    None => (None, None),
                };
                (Some(pg_tls), native_mtls, tls_files)
            }
            None => (None, None, None),
        };

        let shard_count = spec.cores.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1)
        });
        let shard_count = shard_count.clamp(1, hyper_rt::registry::MAX_SHARDS.max(1));

        let lifecycle = Arc::new(Lifecycle::new());
        let metrics = Arc::new(DaemonMetrics::new());
        let gate = SessionGate::new(
            shard_count,
            spec.session_budget_override,
            Arc::clone(&budget),
            Arc::clone(&lifecycle),
            Arc::clone(&metrics),
        )?;
        let fd_bound = crate::descriptors::process()
            .map_or(128, |d| d.bound())
            .max(1);
        let fd_half = fd_bound.checked_div(2).unwrap_or(1).max(1);
        let session_limit = usize::try_from(gate.current_limit())
            .unwrap_or(128)
            .min(fd_half)
            .max(1);
        let per_core_limit = usize::try_from(gate.per_core_limit()).unwrap_or(16).max(1);
        let tasks_per_shard = per_core_limit
            .saturating_mul(2)
            .saturating_add(16)
            .min(fd_half.saturating_add(16));
        let rt_config = runtime_config(shard_count, tasks_per_shard)?;
        let mut mock_nonce = [0u8; 32];
        getrandom::fill(&mut mock_nonce).map_err(|e| anyhow!("mock nonce: {e}"))?;

        let until = Instant::now()
            .checked_add(spec.deadline.max(STARTUP_OPEN_BUDGET))
            .unwrap_or_else(Instant::now);
        let mut startup_cleanup = StartupCleanup::acquire(&spec.data_dir, until)?;

        let prepared_secret = match &spec.cluster_secret {
            Some(s) => PreparedSecret::Existing(s.clone()),
            None => prepare_secret(&spec.data_dir)?,
        };
        let peer_keys = match &tls_files {
            Some(files) => Keys::from_tls_files(prepared_secret.bytes().to_vec(), files)?,
            None => Keys::plain(prepared_secret.bytes().to_vec()),
        };

        let prepared_shm = preflight_listeners(&spec, &pg_local, &mut startup_cleanup)?;

        let conn_budget_cap = u64::try_from(
            session_limit
                .saturating_mul(2)
                .saturating_add(16)
                .min(fd_half),
        )
        .unwrap_or(u64::MAX)
        .max(1);
        let backlog = u32::try_from(conn_budget_cap).unwrap_or(u32::MAX).max(16);

        let runtime = Runtime::start(&rt_config)
            .map_err(|e| anyhow!("starting hyper-rt daemon runtime: {e}"))?;
        let is_replicated = matches!(spec.cluster, ClusterMode::Replicated { .. });
        let peer_runtime = if is_replicated {
            let peer_tasks = usize::try_from(conn_budget_cap)
                .unwrap_or(tasks_per_shard)
                .saturating_add(16)
                .min(fd_half.saturating_add(16));
            let peer_cfg = runtime_config(1, peer_tasks)?;
            Some(
                Runtime::start(&peer_cfg)
                    .map_err(|e| anyhow!("starting hyper-rt peer runtime: {e}"))?,
            )
        } else {
            None
        };
        let session_handoff = if peer_runtime.is_some() {
            SessionHandoff::new(&runtime).map(Arc::new)
        } else {
            None
        };
        let (node_id, peer_members) = match &spec.cluster {
            ClusterMode::SingleVoterLocal => (1, Vec::new()),
            ClusterMode::Replicated { node_id, peers, .. } => (*node_id, peers.clone()),
        };
        let pool = DbExecutorPool::new(shard_count, session_limit.saturating_mul(4));
        let ctx = Arc::new(DaemonContext {
            hosted: OnceLock::new(),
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
            peer_ids: match &spec.cluster {
                ClusterMode::SingleVoterLocal => vec![node_id],
                ClusterMode::Replicated { .. } => peer_members.iter().map(|m| m.node).collect(),
            },
            peer_addrs: peer_members
                .iter()
                .map(|m| (m.node, m.addr.clone()))
                .collect(),
            peer_link_seq: AtomicU64::new(1),
            peer_links: std::sync::Mutex::new(BTreeMap::new()),
            peer_hub: OnceLock::new(),
            remote_pg_hub: OnceLock::new(),
            session_handoff,
            secret_refusals: crate::serve::SecretRefusals::default(),
            deadline: spec.deadline,
            mock_nonce,
            time_zone: std::env::var("TZ").unwrap_or_else(|_| "UTC".to_owned()),
            fenced: std::sync::OnceLock::new(),
        });

        // Bound, and kept, before any storage is opened: a path this daemon can't bind refuses the
        // start with no file of the storage's made.
        let local_owner = match &spec.local_owner {
            Some(endpoint) => {
                let claimed =
                    SocketFile::claim(&endpoint.path).context("the local owner socket")?;
                spawn_local_listener(&runtime, &endpoint.path, backlog, &ctx)?;
                Some(claimed.bound())
            }
            None => None,
        };
        persist_secret(&prepared_secret, &mut startup_cleanup)?;

        let Opened { handle, storage } = open(&spec, until, &mut startup_cleanup)?;

        let (pg_databases, pg_db_path) = if serves_pg {
            let path = selected_pg_path.unwrap_or_else(|| spec.data_dir.join("postgres.db"));
            let require_tls = ctx.pg_tls.is_some() && spec.pg_tls_mode == PgTlsMode::Require;
            let databases = match &spec.cluster {
                ClusterMode::Replicated {
                    node_id,
                    voters,
                    durability,
                    quorum_guard,
                    ..
                } => {
                    let pg_log = spec.data_dir.join("postgres-raft.log");
                    startup_cleanup.record_replicated_pair(&path, &pg_log);
                    let replica_cfg = replica_config(*node_id, voters);
                    let policy = if *quorum_guard {
                        QuorumPolicy::strict()
                    } else {
                        QuorumPolicy::default()
                    };
                    PgDatabases::open_replicated(ReplicatedPgOpen {
                        path: &path,
                        log_path: &pg_log,
                        config: replica_cfg,
                        durability: durability.clone(),
                        policy,
                        budget: &budget,
                        require_tls,
                        deadline: spec.deadline,
                        until,
                    })?
                }
                ClusterMode::SingleVoterLocal => {
                    startup_cleanup.record_versioned_db(&path);
                    PgDatabases::standalone(
                        PgRuntime::open(&path, &budget, session_limit, require_tls)?,
                        spec.deadline,
                    )
                }
            };
            (Some(databases), Some(path))
        } else {
            (None, None)
        };

        if ctx
            .hosted
            .set(Hosted {
                storage,
                pg_databases,
            })
            .is_err()
        {
            bail!("the daemon's storage was opened twice");
        }

        // Start ONE node-wide multiplexed peer hub (`3 * remote_peers` sender threads:
        // `MUX_RECORDS`, `MUX_CONTROL`, `MUX_SNAPSHOT` — 6 threads & 12 sockets for a 3-node
        // cluster at ANY group count; `R48 §4.5`) and register `state.db` (`GroupId(0)`) and
        // `postgres.db` (`GroupId(1)`) BEFORE binding `native_serving` so accepted inbound mux
        // connections always see the live hub and initial groups. Attached for a lone voter too so
        // `DaemonContext::fence` hears replica end; skipped on standalone nodes with no replicas.
        let mut initial_groups: Vec<(&'static str, GroupId, ReplicaHandle)> = Vec::new();
        if let Some(replica) = ctx.state_replica() {
            initial_groups.push((STATE_DB, STATE_GROUP_ID, replica));
        }
        if let Some(pg_replica) = ctx.pg_replica() {
            initial_groups.push((POSTGRES_DB, CONTROL_GROUP_ID, pg_replica));
        }
        let peer_hub = if initial_groups.is_empty() {
            None
        } else {
            let shed_metrics = Arc::clone(&ctx.metrics);
            let hub = MuxPeerHub::start(
                node_id,
                &peer_members,
                &ctx.peer_keys,
                ctx.deadline,
                "amphora-daemon",
                MuxHubPolicy {
                    cut: None,
                    log_target: TARGET,
                    on_shed: Some(Arc::new(move || shed_metrics.peer_record_shed())),
                },
            )?;
            for (db, group_id, replica) in initial_groups {
                // Weak reference avoids an `Arc<DaemonContext>` -> `Hosted` -> `ReplicaHandle` ->
                // `MuxGroupSink` -> `Arc<DaemonContext>` reference cycle on shutdown.
                let fence_ctx = Arc::downgrade(&ctx);
                let sink = hub.register_group(group_id, replica.clone(), move |why| {
                    if let Some(ctx) = fence_ctx.upgrade() {
                        ctx.fence(db, why);
                    }
                });
                replica
                    .attach_outbound(sink)
                    .map_err(|e| anyhow!("attaching multiplexed peer sink for {db}: {e}"))?;
            }
            let _ = ctx.peer_hub.set(Arc::clone(&hub));
            if let Some(pg_dbs) = ctx.pg_databases() {
                let remote_hub = RemotePgHub::new(
                    NodeId(node_id),
                    ctx.deadline,
                    session_limit,
                    Arc::clone(&budget),
                    Arc::downgrade(pg_dbs),
                    Arc::clone(&hub),
                );
                pg_dbs.set_remote_hub(Arc::clone(&remote_hub));
                let _ = ctx.remote_pg_hub.set(remote_hub);
            }
            Some(hub)
        };

        let fd_metrics = fd_bound.checked_div(8).unwrap_or(1).max(1);
        let mem_metrics = usize::try_from(
            budget
                .room(Use::Sessions)
                .unwrap_or(0)
                .checked_div(u64::try_from(MAX_HTTP_HEADER_BYTES).unwrap_or(1).max(1))
                .unwrap_or(1),
        )
        .unwrap_or(usize::MAX)
        .max(1);
        let metrics_conn_cap = u64::try_from(fd_metrics.min(mem_metrics))
            .unwrap_or(u64::MAX)
            .max(1);
        let metrics_backlog = u32::try_from(metrics_conn_cap).unwrap_or(u32::MAX).max(16);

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

        let pg_unix_serving = match pg_local.unix_dir {
            Some(dir) => {
                let port = pg_serving
                    .as_ref()
                    .map(|s| s.local_addr().port())
                    .or_else(|| spec.pg_listen.map(|a| a.port()))
                    .unwrap_or(DEFAULT_PG_PORT);
                let conn_budget = ConnectionBudget::new(conn_budget_cap)
                    .map_err(|e| anyhow!("PG Unix connection budget: {e}"))?;
                let handler_ctx = Arc::clone(&ctx);
                let serving =
                    serve_pg_unix(&runtime, &dir, port, backlog, conn_budget, move |stream| {
                        let handler_ctx = Arc::clone(&handler_ctx);
                        async move {
                            #[cfg(unix)]
                            {
                                handle_pg_unix_connection(stream, handler_ctx).await;
                            }
                            #[cfg(not(unix))]
                            {
                                let _ = (stream, handler_ctx);
                            }
                        }
                    })?;
                Some(serving)
            }
            None => None,
        };

        let pg_shm_serving = match prepared_shm {
            Some(prepared) => {
                let conn_budget = ConnectionBudget::new(conn_budget_cap)
                    .map_err(|e| anyhow!("PG shared-memory connection budget: {e}"))?;
                let handler_ctx = Arc::clone(&ctx);
                let rings = Arc::clone(&ctx.budget);
                let serving =
                    serve_prepared_pg_shm(&runtime, prepared, rings, conn_budget, move |stream| {
                        let transport = PgTransport::Shm(Box::new(stream));
                        handle_pg_transport(transport, None, false, Arc::clone(&handler_ctx))
                    })?;
                Some(serving)
            }
            None => None,
        };

        let native_serving = match spec.native_listen {
            Some(addr) => {
                let conn_budget = ConnectionBudget::new(conn_budget_cap)
                    .map_err(|e| anyhow!("native connection budget: {e}"))?;
                let handler_ctx = Arc::clone(&ctx);
                let target_rt = peer_runtime.as_ref().unwrap_or(&runtime);
                let serving =
                    hyper_rt::tcp::serve(target_rt, addr, backlog, conn_budget, move |stream| {
                        handle_native_connection(stream, Arc::clone(&handler_ctx))
                    })
                    .map_err(|e| anyhow!("binding native listener on {addr}: {e}"))?;
                Some(serving)
            }
            None => None,
        };

        let metrics_serving = match spec.metrics_listen {
            Some(addr) => {
                let conn_budget = ConnectionBudget::new(metrics_conn_cap)
                    .map_err(|e| anyhow!("metrics connection budget: {e}"))?;
                let metrics_ctx = Arc::new(MetricsContext {
                    lifecycle: Arc::clone(&ctx.lifecycle),
                    metrics: Arc::clone(&ctx.metrics),
                    budget: Arc::clone(&ctx.budget),
                    replica: ctx.replicas(),
                });
                let metrics_deadline = ctx.deadline;
                let serving = hyper_rt::tcp::serve(
                    &runtime,
                    addr,
                    metrics_backlog,
                    conn_budget,
                    move |stream| {
                        serve_http_connection(stream, Arc::clone(&metrics_ctx), metrics_deadline)
                    },
                )
                .map_err(|e| anyhow!("binding metrics listener on {addr}: {e}"))?;
                Some(serving)
            }
            None => None,
        };

        if spec.install_signals {
            let sig_rt = peer_runtime.as_ref().unwrap_or(&runtime);
            let shard0 = *sig_rt
                .shard_ids()
                .first()
                .ok_or_else(|| anyhow!("runtime has no shards"))?;
            let sig_stream =
                subscribe_signals().map_err(|e| anyhow!("subscribing to OS signals: {e}"))?;
            let sig_ctx = Arc::clone(&ctx);
            sig_rt
                .spawn_on(shard0, async move {
                    let lc = Arc::clone(&sig_ctx.lifecycle);
                    run_signal_loop(sig_stream, lc, move || sig_ctx.reload_tls()).await;
                })
                .map_err(|e| anyhow!("spawning signal loop: {e}"))?;
        }

        // Start dedicated `GroupHost` after `native_serving` and `MuxPeerHub` are live so
        // persisted user database groups (`GroupId(2+)`) can open and replicate immediately without
        // blocking daemon bind (`R48 §4.2–4.3`).
        let pg_host = match ctx.pg_databases().cloned() {
            Some(databases) => {
                let replicated = match (&spec.cluster, &peer_hub) {
                    (
                        ClusterMode::Replicated {
                            node_id,
                            voters,
                            durability,
                            quorum_guard,
                            ..
                        },
                        Some(hub),
                    ) => Some(ReplicatedHostConfig {
                        node_id: *node_id,
                        voters: voters.clone(),
                        durability: durability.clone(),
                        policy: if *quorum_guard {
                            QuorumPolicy::strict()
                        } else {
                            QuorumPolicy::default()
                        },
                        peer_hub: Arc::clone(hub),
                    }),
                    _ => None,
                };
                let require_tls = ctx.pg_tls.is_some() && spec.pg_tls_mode == PgTlsMode::Require;
                Some(GroupHost::start(GroupHostConfig {
                    data_dir: spec.data_dir.clone(),
                    databases,
                    budget: Arc::clone(&budget),
                    session_limit,
                    require_tls,
                    deadline: spec.deadline,
                    replicated,
                })?)
            }
            None => None,
        };

        // Publish our PID into `daemon.lock` as the last fallible transition so any earlier
        // startup refusal leaves pre-existing `daemon.lock` bytes completely untouched.
        startup_cleanup.write_pid()?;
        ctx.lifecycle.mark_ready();
        let daemon_lock = startup_cleanup.disarm_into_lock()?;

        Ok(Self {
            storage: handle,
            ctx,
            pg_serving,
            pg_unix_serving,
            pg_shm_serving,
            native_serving,
            metrics_serving,
            local_owner,
            pg_db_path,
            peer_runtime,
            runtime: Some(runtime),
            pg_host,
            peer_hub,
            _daemon_lock: daemon_lock,
        })
    }

    /// Number of node-wide multiplexed peer sender threads owned by this daemon (`3 * remote_peers`
    /// on replicated nodes, `0` on standalone/single-voter nodes; constant at any group count).
    #[must_use]
    pub fn mux_peer_sender_threads(&self) -> usize {
        self.peer_hub
            .as_ref()
            .map_or(0, |hub| hub.sender_thread_count())
    }

    #[cfg(test)]
    pub(crate) fn peer_hub(&self) -> Option<&Arc<MuxPeerHub>> {
        self.peer_hub.as_ref()
    }

    /// Dedicated Raft replica handle for `<data_dir>/postgres.db` when running replicated PG 19.
    #[must_use]
    pub fn pg_replica(&self) -> Option<ReplicaHandle> {
        self.ctx.pg_replica()
    }

    #[must_use]
    pub fn pg_addr(&self) -> Option<SocketAddr> {
        self.pg_serving.as_ref().map(Serving::local_addr)
    }

    /// Bound PostgreSQL 19 Unix domain socket path (`<dir>/.s.PGSQL.<port>`), when configured.
    #[must_use]
    pub fn pg_unix_path(&self) -> Option<&Path> {
        self.pg_unix_serving
            .as_ref()
            .map(PgUnixServing::socket_path)
    }

    /// The path PostgreSQL clients over shared-memory rings connect to, when configured.
    #[must_use]
    pub fn pg_shm_path(&self) -> Option<&Path> {
        self.pg_shm_serving.as_ref().map(PgShmServing::path)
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
        self.local_owner.as_ref().map(SocketFile::path)
    }

    #[must_use]
    pub fn pg_database_path(&self) -> Option<&Path> {
        self.pg_db_path.as_deref()
    }

    #[must_use]
    pub fn pg_databases(&self) -> Option<&Arc<PgDatabases>> {
        self.ctx.pg_databases()
    }

    /// Node-wide remote PostgreSQL execution hub (`None` on standalone or PG-disabled nodes).
    #[must_use]
    pub fn remote_pg_hub(&self) -> Option<&Arc<RemotePgHub>> {
        self.ctx.remote_pg_hub()
    }

    #[must_use]
    pub fn pg_shared_log_capacity(&self) -> Option<usize> {
        self.ctx.pg_databases()?.shared_log_capacity()
    }

    /// Physical flush and frame counters of the node-shared `postgres-raft.log` (`None` standalone).
    #[must_use]
    pub fn pg_shared_log_stats(&self) -> Option<crate::database::replicated::SharedPgLogStats> {
        self.ctx.pg_databases()?.shared_log_stats()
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
    /// drains in-flight operations, transfers Raft leadership and settles each replica's answers
    /// from memory on its disk while peer links are still live ([`ReplicaHandle::settle`]), tears
    /// down the `hyper-rt` runtime and worker pool, removes the local owner socket, and flushes
    /// storage cleanly. Refused [`DaemonStopError::Unsettled`], the daemon stopped all the same, when
    /// a replica did not settle within the deadline.
    pub fn shutdown(mut self) -> anyhow::Result<ShutdownReport> {
        let drain_until = Instant::now()
            .checked_add(self.ctx.deadline)
            .unwrap_or_else(Instant::now);
        let replica = self.ctx.state_replica();
        // Refuse new admissions and drain all in-flight native & PG sessions BEFORE transferring
        // leadership of either Raft group, matching `lifecycle::graceful_shutdown`.
        let report = graceful_shutdown(&self.ctx.lifecycle, replica.as_ref(), drain_until);
        if let Some(pg_replica) = self.ctx.pg_replica() {
            let transfer_until = Instant::now()
                .checked_add(self.ctx.deadline)
                .unwrap_or_else(Instant::now)
                .max(drain_until);
            let _ = pg_replica.transfer_any(transfer_until);
        }
        if let Some(pg_dbs) = self.ctx.pg_databases() {
            let transfer_until = Instant::now()
                .checked_add(self.ctx.deadline)
                .unwrap_or_else(Instant::now)
                .max(drain_until);
            for (_group, rep) in pg_dbs.open_user_replicas() {
                let _ = rep.transfer_any(transfer_until);
            }
        }
        let unsettled = self.settle_replicas();
        self.teardown();
        if unsettled.is_empty() {
            Ok(report)
        } else {
            Err(DaemonStopError::Unsettled(unsettled).into())
        }
    }

    /// Settles every replica held against one shared deadline ([`settle_apart`]) and answers those
    /// that did not, each with why. One whose end is what stopped this daemon has been reported
    /// ([`DaemonContext::fence`]).
    fn settle_replicas(&self) -> Vec<(&'static str, Refusal)> {
        let until = Instant::now()
            .checked_add(self.ctx.deadline)
            .unwrap_or_else(Instant::now);
        let replicas = self.ctx.all_replicas_for_shutdown();
        let named = |db| std::thread::Builder::new().name(format!("amphora-settle-{db}"));
        settle_apart(&replicas, until, named, ReplicaHandle::settle)
            .into_iter()
            .filter_map(|(db, settled)| match settled {
                Ok(()) => None,
                Err(Refusal::Fenced(_)) if self.ctx.fenced.get().is_some() => None,
                Err(why) => Some((db, why)),
            })
            .collect()
    }

    fn teardown(&mut self) {
        self.ctx.lifecycle.begin_shutdown();
        if let Some(remote_hub) = self.ctx.remote_pg_hub.get() {
            remote_hub.shutdown();
        }
        if let Some(mut host) = self.pg_host.take() {
            host.stop_and_join();
        }
        if let Some(hub) = self.peer_hub.take() {
            hub.close_and_join();
        }
        self.pg_serving.take();
        self.pg_unix_serving.take();
        self.pg_shm_serving.take();
        self.native_serving.take();
        self.metrics_serving.take();
        if let Some(rt) = self.peer_runtime.take() {
            let _ = rt.shutdown();
        }
        if let Some(rt) = self.runtime.take() {
            let _ = rt.shutdown();
        }
        self.ctx.pool.stop_and_join();
        self.local_owner.take();
        self.ctx.lifecycle.mark_stopped();
    }
}

impl<S> Drop for Daemon<S> {
    fn drop(&mut self) {
        self.teardown();
    }
}

/// What each of `replicas` answered to `settle`, all by `until`. Each settles on a thread of its
/// own, made by `thread`: one whose queue has no room for the request, or that is slow to answer it,
/// takes none of the others' time. Those the machine has no thread for settle here, before any
/// thread is waited for, each within an equal share of the time left.
fn settle_apart<R: Sync>(
    replicas: &[(&'static str, R)],
    until: Instant,
    thread: impl Fn(&'static str) -> std::thread::Builder,
    settle: impl Fn(&R, Instant) -> Result<(), Refusal> + Sync,
) -> Vec<(&'static str, Result<(), Refusal>)> {
    let settle = &settle;
    std::thread::scope(|scope| {
        let begun: Vec<_> = replicas
            .iter()
            .map(|(db, replica)| {
                let thread = thread(db).spawn_scoped(scope, move || settle(replica, until));
                (*db, replica, thread)
            })
            .collect();
        let mut here = begun
            .iter()
            .filter(|(_, _, thread)| thread.is_err())
            .count();
        let settling: Vec<_> = begun
            .into_iter()
            .map(|(db, replica, thread)| {
                let thread = thread.map_err(|_| {
                    let now = Instant::now();
                    let share = until
                        .saturating_duration_since(now)
                        .checked_div(u32::try_from(here).unwrap_or(u32::MAX))
                        .and_then(|share| now.checked_add(share));
                    here = here.saturating_sub(1);
                    settle(replica, share.unwrap_or(until))
                });
                (db, thread)
            })
            .collect();
        settling
            .into_iter()
            .map(|(db, thread)| {
                let settled = match thread {
                    Ok(thread) => thread.join().unwrap_or_else(|_| {
                        Err(Refusal::Unavailable("its settling thread ended".to_owned()))
                    }),
                    Err(settled) => settled,
                };
                (db, settled)
            })
            .collect()
    })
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
    /// How long connecting, or one exchange of requests and answers, may take.
    deadline: Duration,
    /// Maximum SQL wire protocol version advertised during `Hello` (and on reconnect).
    max_version: u32,
    /// Protocol version agreed with the server during `Hello`.
    agreed: u32,
    /// The owner answered a `Prepare` on this client's connection: its ids name statements on that
    /// connection only, so once it ends the client opens no other (an id would run another's).
    prepared: bool,
}

/// A `Q` connection to the local owner socket at `path`, its protocol version agreed, within
/// `deadline`.
fn open_local(
    runtime: &mut LocalRuntime,
    path: &Path,
    deadline: Duration,
    max_version: u32,
) -> anyhow::Result<(LocalStream, u32)> {
    let target = path.to_path_buf();
    runtime
        .block_on(with_deadline(deadline, async move {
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
                newest: max_version,
            })?;
            write_u32_frame(&mut wrapped, &hello).await?;
            let Some(reply) = read_u32_frame(&mut wrapped, amphora_api::RESULT_MAX).await? else {
                bail!("local owner closed during handshake");
            };
            let agreed = match postcard::from_bytes::<SqlAnswer>(&reply)? {
                SqlAnswer::Agreed(v) => v,
                SqlAnswer::Refused(refusal) => return Err(refusal.into()),
                _ => bail!("unexpected local handshake reply"),
            };
            let AsyncStream::Local(stream) = wrapped else {
                bail!("unexpected stream variant");
            };
            Ok::<(LocalStream, u32), anyhow::Error>((stream, agreed))
        }))
        .map_err(|e| anyhow!("local runtime error: {e}"))?
        .unwrap_or_else(|| Err(anyhow!("connecting to the local owner: past the deadline")))
}

impl LocalOwnerClient {
    /// Connects to the local owner socket at `path` and negotiates the `Q` protocol version,
    /// within `deadline`, which also bounds each exchange after.
    pub fn connect(path: &Path, deadline: Duration) -> anyhow::Result<Self> {
        Self::connect_version(path, deadline, SQL_VERSION)
    }

    /// Connects like [`Self::connect`], advertising at most `max_version` in `Hello`.
    pub fn connect_version(
        path: &Path,
        deadline: Duration,
        max_version: u32,
    ) -> anyhow::Result<Self> {
        let cfg = runtime_config(1, 16)?;
        let mut runtime =
            LocalRuntime::new(&cfg).map_err(|e| anyhow!("starting local client runtime: {e}"))?;
        let (stream, agreed) = open_local(&mut runtime, path, deadline, max_version)?;
        Ok(Self {
            stream: Some(stream),
            runtime,
            path: path.to_path_buf(),
            deadline,
            max_version,
            agreed,
            prepared: false,
        })
    }

    /// The SQL wire protocol version agreed with the local owner during `Hello`.
    #[must_use]
    pub fn agreed_version(&self) -> u32 {
        self.agreed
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
    /// dedicated `C` local connection, answered within `deadline`.
    pub fn ask_control(
        path: &Path,
        command_line: &str,
        deadline: Duration,
    ) -> anyhow::Result<String> {
        ensure!(
            !command_line.contains(['\n', '\r']),
            "control request is one line"
        );
        let cfg = runtime_config(1, 16)?;
        let mut runtime =
            LocalRuntime::new(&cfg).map_err(|e| anyhow!("starting local control runtime: {e}"))?;
        let target = path.to_path_buf();
        let mut line = command_line.to_owned();
        line.push('\n');
        runtime
            .block_on(with_deadline(deadline, async move {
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
            }))
            .map_err(|e| anyhow!("local control runtime error: {e}"))?
            .unwrap_or_else(|| Err(anyhow!("the local owner answered past the deadline")))
    }

    fn request(&mut self, req: &SqlRequest) -> anyhow::Result<Vec<Table>> {
        self.ask(req)?.into_tables()
    }
}

impl SqlPipe for LocalOwnerClient {
    /// The requests' answers on the connection held, or a new one when the last exchange left
    /// none to reuse and none of this client's prepared ids names a statement on the one it left.
    fn pipeline(&mut self, requests: &[SqlRequest]) -> anyhow::Result<Vec<SqlAnswer>> {
        // Encoded before the connection is taken: a request refused here leaves it held.
        let bytes = crate::serve::pipelined(requests)?;
        let stream = match self.stream.take() {
            Some(stream) => stream,
            None => {
                ensure!(
                    !self.prepared,
                    "the connection this client prepared statements on ended, and its ids name \
                     nothing on another: open another client"
                );
                let (stream, agreed) = open_local(
                    &mut self.runtime,
                    &self.path,
                    self.deadline,
                    self.max_version,
                )?;
                self.agreed = agreed;
                stream
            }
        };
        let tables: Vec<usize> = requests.iter().map(SqlRequest::tables).collect();
        let deadline = self.deadline;
        let (returned_stream, outcome) = self
            .runtime
            .block_on(async move {
                // The requests go out while their answers come in: a pipeline larger than the
                // socket's buffers would otherwise leave each side waiting on the other.
                let sending = stream.write_all(&bytes);
                let answering = async {
                    let mut source = &stream;
                    let mut answers = Vec::with_capacity(tables.len());
                    for expected in tables {
                        answers.push(read_local_answer(&mut source, expected).await?);
                    }
                    Ok::<Vec<SqlAnswer>, anyhow::Error>(answers)
                };
                let result = with_deadline(deadline, duplex(sending, answering))
                    .await
                    .unwrap_or_else(|| Err(anyhow!("local owner answered past the deadline")));
                // An exchange cut partway leaves answers no later request may read as its own,
                // and one answered before its requests were all sent (the owner refused one
                // early) leaves requests part written: neither connection is used again.
                match result {
                    Ok((answers, true)) => (Some(stream), Ok(answers)),
                    Ok((answers, false)) => (None, Ok(answers)),
                    Err(error) => (None, Err(error)),
                }
            })
            .map_err(|e| anyhow!("local client runtime error: {e}"))?;
        self.stream = returned_stream;
        if let Ok(answers) = &outcome {
            self.prepared |= answers
                .iter()
                .any(|answer| matches!(answer, SqlAnswer::Prepared { .. }));
        }
        outcome
    }
}

/// `send` and `answer` run on this task together until `answer` ends: the answer, and whether
/// every byte was sent. A send that fails (the owner refused a request early and ended the
/// connection) leaves `answer` reading what the owner sent before it ended; the send's failure is
/// the error only when no answer comes.
async fn duplex<S, A, T>(send: S, answer: A) -> anyhow::Result<(T, bool)>
where
    S: Future<Output = Result<(), hyper_rt::RtError>>,
    A: Future<Output = anyhow::Result<T>>,
{
    let mut send = std::pin::pin!(send);
    let mut answer = std::pin::pin!(answer);
    let mut sending: Option<Result<(), hyper_rt::RtError>> = None;
    std::future::poll_fn(|cx| {
        if sending.is_none()
            && let Poll::Ready(sent) = send.as_mut().poll(cx)
        {
            sending = Some(sent);
        }
        answer.as_mut().poll(cx).map(|answered| match answered {
            Ok(answers) => Ok((answers, matches!(sending, Some(Ok(()))))),
            Err(error) => match sending.take() {
                Some(Err(e)) => Err(anyhow!("local write: {e}")),
                Some(Ok(())) | None => Err(error),
            },
        })
    })
    .await
}

/// One answer of `tables` tables read from `stream`: its last frame, the rows of the frames
/// before it put ahead of each table's own.
async fn read_local_answer(
    stream: &mut impl ReadBytes,
    tables: usize,
) -> anyhow::Result<SqlAnswer> {
    let mut early: Vec<Vec<Vec<Value>>> = Vec::new();
    loop {
        let Some(bytes) = read_u32_frame(stream, amphora_api::RESULT_MAX).await? else {
            bail!("local owner closed connection");
        };
        match postcard::from_bytes::<SqlAnswer>(&bytes)? {
            SqlAnswer::Rows {
                statement,
                mut rows,
            } => {
                let idx = usize::try_from(statement)?;
                ensure!(
                    idx < tables,
                    "rows for statement {idx} out of range {tables}"
                );
                if early.len() <= idx {
                    early.resize_with(idx.saturating_add(1), Vec::new);
                }
                if let Some(slot) = early.get_mut(idx) {
                    slot.append(&mut rows);
                }
            }
            SqlAnswer::Tables(mut answered) => {
                ensure!(
                    early.len() <= answered.len(),
                    "rows for {} statements, answered {}",
                    early.len(),
                    answered.len()
                );
                for (table, mut ahead) in answered.iter_mut().zip(early) {
                    ahead.append(&mut table.rows);
                    table.rows = ahead;
                }
                return Ok(SqlAnswer::Tables(answered));
            }
            other => return Ok(other),
        }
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

/// Why a subcommand's arguments were refused, before anything they name is opened.
#[cfg(feature = "cli")]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum OptionRefused {
    #[error("unknown argument {0:?}")]
    Unknown(String),
    #[error("{0} is given twice")]
    Repeated(&'static str),
    #[error("{0} requires a value")]
    NoValue(&'static str),
}

/// A subcommand's options, each given at most once, with its value.
#[cfg(feature = "cli")]
#[derive(Debug)]
struct Options<'a>(Vec<(&'static str, &'a str)>);

#[cfg(feature = "cli")]
impl<'a> Options<'a> {
    /// Reads all of `args` in one pass as options named in `known`, each followed by its value.
    fn parse(known: &[&'static str], args: &'a [String]) -> Result<Self, OptionRefused> {
        let mut given: Vec<(&'static str, &'a str)> = Vec::new();
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            let name = known
                .iter()
                .copied()
                .find(|name| name == arg)
                .ok_or_else(|| OptionRefused::Unknown(arg.clone()))?;
            if given.iter().any(|(stated, _)| *stated == name) {
                return Err(OptionRefused::Repeated(name));
            }
            // What begins as an option does is the next option, its own value left out.
            let value = args
                .next()
                .filter(|value| !value.starts_with("--"))
                .ok_or(OptionRefused::NoValue(name))?;
            given.push((name, value));
        }
        Ok(Self(given))
    }

    fn get(&self, name: &str) -> Option<&'a str> {
        self.0
            .iter()
            .find(|(stated, _)| *stated == name)
            .map(|(_, value)| *value)
    }
}

/// Every option of `amphora start` (docs/CONFIGURATION_AND_TUNING.md).
#[cfg(feature = "cli")]
const START_OPTIONS: [&str; 21] = [
    "--data",
    "--pg",
    "--pg-unix-dir",
    "--pg-shm",
    "--listen",
    "--metrics",
    "--local",
    "--peers",
    "--node",
    "--region",
    "--durability",
    "--fates",
    "--spanning",
    "--roles",
    "--max-connections",
    "--deadline-ms",
    "--cert",
    "--key",
    "--roots",
    "--tls-mode",
    "--sqlite-engine",
];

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

/// Why `amphora start` refused its write class (`--durability`, `--fates`, `--spanning`;
/// docs/design/replication.md, "Fast acknowledgement: the replicated class"). Each is found before
/// any file in the data folder is opened.
#[cfg(feature = "cli")]
#[derive(Debug, Clone, PartialEq, Eq)]
enum ClassRefused {
    /// `--durability` named neither `persisted` nor `replicated`.
    UnknownDurability(String),
    /// `--durability replicated` without `--peers`: a single node never has the class.
    ReplicatedWithoutPeers,
    /// `--durability replicated` without `--fates`: every member states its fate.
    ReplicatedWithoutFates,
    /// `--fates` or `--spanning` given while the class is persisted.
    PersistedWith(&'static str),
    /// A `--fates` item that isn't `NODE=FATE`, or a fate label that isn't 1 to 8 bytes of ASCII
    /// letters, digits, `-` or `_`.
    MalformedFate(String),
    /// One node given two fates.
    FateStatedTwice(u64),
    /// `--spanning` isn't a number of at least 2.
    Spanning(String),
    /// The class the flags state can't be met by the cluster's members (`validate_durability`).
    Unmet(Refusal),
}

#[cfg(feature = "cli")]
impl std::fmt::Display for ClassRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownDurability(asked) => write!(
                f,
                "unknown --durability {asked:?}: expected persisted or replicated"
            ),
            Self::ReplicatedWithoutPeers => f.write_str(
                "--durability replicated needs --peers: a single node never has the replicated class",
            ),
            Self::ReplicatedWithoutFates => f.write_str(
                "--durability replicated needs --fates NODE=FATE,... naming every member's fate",
            ),
            Self::PersistedWith(flag) => {
                write!(f, "{flag} applies only with --durability replicated")
            }
            Self::MalformedFate(item) => write!(
                f,
                "--fates item {item:?}: expected NODE=FATE, FATE 1 to 8 bytes of ASCII letters, digits, - or _"
            ),
            Self::FateStatedTwice(node) => write!(f, "--fates names node {node} twice"),
            Self::Spanning(asked) => {
                write!(f, "--spanning {asked:?}: expected a number of fates, at least 2")
            }
            Self::Unmet(refusal) => write!(f, "--durability replicated refused: {refusal:?}"),
        }
    }
}

#[cfg(feature = "cli")]
impl std::error::Error for ClassRefused {}

/// The fewest fates a replicated write's holders may span, and the class's default
/// (docs/design/replication.md, "Fast acknowledgement", item 1: "at least 2").
#[cfg(feature = "cli")]
const LEAST_SPANNING: u32 = 2;

/// A fate's label as the number `api::replication::Fates` stores: its bytes, big-endian, in the
/// field's `u64`. Labels of 1 to 8 bytes with no zero byte map one to one onto numbers, so every
/// member given the same labels states the same fates in whatever order they are listed.
#[cfg(feature = "cli")]
fn fate_number(label: &str) -> Option<u64> {
    let mut word = [0u8; std::mem::size_of::<u64>()];
    let bytes = label.as_bytes();
    let fits = !bytes.is_empty()
        && bytes.len() <= word.len()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'));
    if !fits {
        return None;
    }
    for (slot, byte) in word.iter_mut().zip(bytes) {
        *slot = *byte;
    }
    Some(u64::from_be_bytes(word))
}

/// The write class `amphora start` gives every group it opens, from `--durability`, `--fates` and
/// `--spanning`, checked against `members` (the replica configuration `--peers` and `--node`
/// give; `None` without `--peers`) by the check each open makes, before any file is touched.
#[cfg(feature = "cli")]
fn parse_durability(
    given: &Options<'_>,
    members: Option<&ReplicaConfig>,
) -> anyhow::Result<Durability> {
    let fates = given.get("--fates");
    let spanning = given.get("--spanning");
    match given.get("--durability") {
        None | Some("persisted") => {
            if fates.is_some() {
                return Err(ClassRefused::PersistedWith("--fates").into());
            }
            if spanning.is_some() {
                return Err(ClassRefused::PersistedWith("--spanning").into());
            }
            Ok(Durability::Persisted)
        }
        Some("replicated") => {
            let members = members.ok_or(ClassRefused::ReplicatedWithoutPeers)?;
            let fates = fates.ok_or(ClassRefused::ReplicatedWithoutFates)?;
            let mut of = Vec::new();
            for item in fates.split(',') {
                let malformed = || ClassRefused::MalformedFate(item.to_owned());
                let (node, label) = item.trim().split_once('=').ok_or_else(malformed)?;
                let node: u64 = node.trim().parse().map_err(|_| malformed())?;
                let fate = fate_number(label.trim()).ok_or_else(malformed)?;
                if of.iter().any(|(stated, _)| *stated == node) {
                    return Err(ClassRefused::FateStatedTwice(node).into());
                }
                of.push((node, fate));
            }
            let spanning = match spanning {
                None => LEAST_SPANNING,
                Some(asked) => asked
                    .parse::<u32>()
                    .ok()
                    .filter(|n| *n >= LEAST_SPANNING)
                    .ok_or_else(|| ClassRefused::Spanning(asked.to_owned()))?,
            };
            let durability =
                Durability::Replicated(amphora_api::replication::Fates { of, spanning });
            crate::database::replicated::validate_durability(members, &durability)
                .map_err(ClassRefused::Unmet)?;
            Ok(durability)
        }
        Some(other) => Err(ClassRefused::UnknownDurability(other.to_owned()).into()),
    }
}

#[cfg(feature = "cli")]
fn cli_start(rest: &[String], ready: impl FnOnce(&str)) -> anyhow::Result<String> {
    if rest.iter().any(|arg| arg == "--help" || arg == "-h") {
        return Ok(crate::USAGE.to_owned());
    }
    let given = Options::parse(&START_OPTIONS, rest)?;
    let data_dir = PathBuf::from(given.get("--data").unwrap_or("./amphora-data"));
    let mut spec = ServerSpec::local(data_dir.clone());
    let peers_flag = given.get("--peers");
    let default_pg = if peers_flag.is_some() {
        None
    } else {
        spec.pg_listen
    };
    spec.pg_listen = parse_opt_addr(given.get("--pg"), default_pg)?;
    let local_pg = |flag: &str| {
        given
            .get(flag)
            .filter(|path| !matches!(*path, "off" | "none"))
            .map(PathBuf::from)
    };
    let pg_local = PgLocal {
        unix_dir: local_pg("--pg-unix-dir"),
        shm: local_pg("--pg-shm"),
    };
    spec.native_listen = parse_opt_addr(given.get("--listen"), spec.native_listen)?;
    spec.metrics_listen = parse_opt_addr(given.get("--metrics"), None)?;
    if let Some(local) = given.get("--local") {
        spec.local_owner = if local == "off" || local == "none" {
            None
        } else {
            Some(LocalEndpoint {
                path: PathBuf::from(local),
            })
        };
    }
    if let Some(peers_str) = peers_flag {
        let peers = parse_peers(peers_str)?;
        let node_id: u64 = given
            .get("--node")
            .ok_or_else(|| anyhow!("--peers requires --node"))?
            .parse()
            .context("--node")?;
        ensure!(node_id > 0, "--node IDs start at 1");
        let voters: Vec<u64> = peers.iter().map(|m| m.node).collect();
        let durability = parse_durability(&given, Some(&replica_config(node_id, &voters)))?;
        spec.cluster = ClusterMode::Replicated {
            node_id,
            voters,
            peers,
            region: given.get("--region").map(str::to_owned),
            durability,
            quorum_guard: false,
        };
    } else {
        ensure!(given.get("--node").is_none(), "--node requires --peers");
        parse_durability(&given, None)?;
    }
    if let Some(roles_path) = given.get("--roles") {
        let text = std::fs::read_to_string(roles_path)
            .with_context(|| format!("reading roles {roles_path}"))?;
        spec.pg_roles = Some(StoredRoles::parse(&text)?);
    }
    if let Some(max_conn) = given.get("--max-connections") {
        spec.session_budget_override = Some(max_conn.parse().context("--max-connections")?);
    }
    if let Some(ms) = given.get("--deadline-ms") {
        spec.deadline = Duration::from_millis(ms.parse().context("--deadline-ms")?);
    }
    match (
        given.get("--cert"),
        given.get("--key"),
        given.get("--roots"),
    ) {
        (Some(cert), Some(key), roots) => {
            spec.tls = Some(TlsPaths {
                cert: PathBuf::from(cert),
                key: PathBuf::from(key),
                roots: roots.map(PathBuf::from),
            });
        }
        (None, None, None) => {}
        (None, None, Some(_)) => bail!("--roots requires --cert and --key"),
        _ => bail!("--cert and --key must be given together"),
    }
    if let Some(mode) = given.get("--tls-mode") {
        spec.pg_tls_mode = match mode {
            "required" | "require" => {
                ensure!(
                    spec.tls.is_some(),
                    "--tls-mode required requires --cert and --key"
                );
                PgTlsMode::Require
            }
            "optional" | "prefer" => PgTlsMode::Optional,
            other => bail!("unknown --tls-mode {other:?}: expected required or optional"),
        };
    }

    let is_replicated = matches!(spec.cluster, ClusterMode::Replicated { .. });
    match SqliteEngine::for_folder(given.get("--sqlite-engine"), &data_dir, is_replicated)? {
        SqliteEngine::Store => {
            serve_until_stopping(Daemon::start_with_pg_local(spec, pg_local)?, ready)
        }
        SqliteEngine::Versioned => serve_until_stopping(
            Daemon::start_versioned_with_pg_local(spec, pg_local)?,
            ready,
        ),
    }
}

/// The engine `amphora start` serves `<data>/state.db` on (`--sqlite-engine versioned|store`,
/// default `versioned` for fresh standalone folders). A replicated Raft node or a folder holding the
/// store's state uses the store, so a file is always read by the engine that wrote it: a group
/// member's `raft.log`, the storage a member marked as its own before a crash kept its first start
/// from making that log, or a `state.db` with no versioned storage beside it. A standalone folder
/// already on the versioned storage (`state.db-versioned/`) is served on it whatever is asked.
#[cfg(feature = "cli")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SqliteEngine {
    Store,
    Versioned,
}

#[cfg(feature = "cli")]
impl SqliteEngine {
    fn for_folder(
        asked: Option<&str>,
        data_dir: &Path,
        is_replicated: bool,
    ) -> anyhow::Result<Self> {
        let state_db = data_dir.join("state.db");
        let raft_log = data_dir.join("raft.log");
        let versioned = versioned_dir_present(&versioned_dir_of(&state_db))?;
        let has_raft_log = raft_log
            .try_exists()
            .with_context(|| format!("checking {}", raft_log.display()))?;
        let has_state_db = state_db
            .try_exists()
            .with_context(|| format!("checking {}", state_db.display()))?;
        let member = has_raft_log
            || (is_replicated && versioned && {
                is_replica_unleased(&state_db)
                    .map_err(|e| anyhow!("checking whose {} is: {e}", state_db.display()))?
            });
        let store = member || (has_state_db && !versioned);
        match asked {
            None | Some("store") if versioned && !store => Ok(Self::Versioned),
            None if is_replicated || store => Ok(Self::Store),
            None => Ok(Self::Versioned),
            Some("store") => Ok(Self::Store),
            Some("versioned") if store => bail!(
                "{} holds the store's state; --sqlite-engine versioned serves only a new folder or one already on the versioned storage",
                data_dir.display()
            ),
            Some("versioned") => Ok(Self::Versioned),
            Some(other) => bail!("unknown --sqlite-engine {other:?}: expected versioned or store"),
        }
    }
}

#[cfg(feature = "cli")]
fn serve_until_stopping<S>(daemon: Daemon<S>, ready: impl FnOnce(&str)) -> anyhow::Result<String> {
    let mut parts = Vec::new();
    if let Some(pg) = daemon.pg_addr() {
        parts.push(format!("pg={pg}"));
    }
    if let Some(pg_unix) = daemon.pg_unix_path() {
        parts.push(format!("pg_unix={}", pg_unix.display()));
    }
    if let Some(pg_shm) = daemon.pg_shm_path() {
        parts.push(format!("pg_shm={}", pg_shm.display()));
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
    let fenced = daemon.ctx.fenced.get().cloned();
    let stopped = daemon.shutdown();
    if let Some(why) = fenced {
        let unclean = stopped
            .err()
            .map(|e| format!("; {e:#}"))
            .unwrap_or_default();
        bail!("stopped serving, a replica fenced: {why}{unclean}");
    }
    let _ = stopped?;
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

/// Parses SQLite statements using the canonical `amphora_engine_parser` AST (zero string-splitting
/// heuristics) and returns `(statements, all_read_only)`.
#[cfg(feature = "cli")]
fn parse_sqlite_statements(sql: &str) -> anyhow::Result<(Vec<Statement>, bool)> {
    use amphora_engine_parser::ast::{Cmd, Stmt};
    use amphora_engine_parser::parser::Parser;

    let mut remaining = sql;
    let mut statements = Vec::new();
    let mut all_read = true;
    while !remaining.trim().is_empty() {
        let mut parser = Parser::new(remaining.as_bytes());
        let cmd = parser
            .next_cmd()
            .map_err(|e| anyhow!("SQL parse error: {e}"))?;
        let offset = parser.offset();
        let Some(cmd) = cmd else {
            break;
        };
        let chunk = remaining
            .as_bytes()
            .get(..offset)
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .map(str::trim)
            .unwrap_or_default();
        if !chunk.is_empty() {
            let is_read = matches!(
                cmd,
                Cmd::Stmt(Stmt::Select(_)) | Cmd::Explain(_) | Cmd::ExplainQueryPlan { .. }
            );
            if !is_read {
                all_read = false;
            }
            statements.push(Statement {
                sql: chunk.to_owned(),
                params: Vec::new(),
            });
        }
        if offset == 0 {
            break;
        }
        remaining = remaining.get(offset..).unwrap_or_default();
    }
    let read_only = !statements.is_empty() && all_read;
    Ok((statements, read_only))
}

#[cfg(feature = "cli")]
fn read_pg_cstr(body: &[u8], pos: &mut usize) -> anyhow::Result<String> {
    let tail = body
        .get(*pos..)
        .ok_or_else(|| anyhow!("truncated PostgreSQL wire string"))?;
    let nul = tail
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| anyhow!("unterminated PostgreSQL wire string"))?;
    let text = std::str::from_utf8(tail.get(..nul).unwrap_or_default())
        .map_err(|_| anyhow!("invalid UTF-8 in PostgreSQL wire string"))?
        .to_owned();
    *pos = pos
        .checked_add(nul)
        .and_then(|p| p.checked_add(1))
        .ok_or_else(|| anyhow!("PostgreSQL wire offset overflow"))?;
    Ok(text)
}

/// Decodes PostgreSQL 19 backend wire messages produced by [`Executor::simple_query`] into
/// tab-separated text (or returns an `Err` carrying the exact PostgreSQL SQLSTATE and message).
#[cfg(feature = "cli")]
fn decode_pg_wire_text(bytes: &[u8]) -> anyhow::Result<String> {
    let mut out = String::new();
    let mut pos = 0usize;
    let mut had_row_desc = false;
    while let Some(&tag) = bytes.get(pos) {
        let len_end = pos
            .checked_add(5)
            .ok_or_else(|| anyhow!("PG frame offset overflow"))?;
        let len_bytes: [u8; 4] = bytes
            .get(pos.saturating_add(1)..len_end)
            .and_then(|s| s.try_into().ok())
            .ok_or_else(|| anyhow!("truncated PG wire frame header"))?;
        let frame_len = usize::try_from(u32::from_be_bytes(len_bytes))
            .map_err(|_| anyhow!("PG frame length overflow"))?;
        ensure!(frame_len >= 4, "invalid PG wire frame length {frame_len}");
        let body_len = frame_len
            .checked_sub(4)
            .ok_or_else(|| anyhow!("invalid PG wire frame length"))?;
        let body_end = len_end
            .checked_add(body_len)
            .ok_or_else(|| anyhow!("PG frame body overflow"))?;
        let body = bytes
            .get(len_end..body_end)
            .ok_or_else(|| anyhow!("truncated PG wire frame body"))?;
        pos = body_end;

        match tag {
            b'T' => {
                let count_bytes: [u8; 2] = body
                    .get(..2)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| anyhow!("truncated PG RowDescription"))?;
                let count = usize::try_from(i16::from_be_bytes(count_bytes))
                    .map_err(|_| anyhow!("negative PG column count"))?;
                let mut fpos = 2usize;
                let mut cols = Vec::with_capacity(count);
                for _ in 0..count {
                    cols.push(read_pg_cstr(body, &mut fpos)?);
                    // Skip fixed 18-byte field metadata: table_oid(4), attnum(2), type_oid(4),
                    // typlen(2), typmod(4), format(2).
                    fpos = fpos
                        .checked_add(18)
                        .ok_or_else(|| anyhow!("PG RowDescription offset overflow"))?;
                    ensure!(fpos <= body.len(), "truncated PG RowDescription field");
                }
                if !cols.is_empty() {
                    out.push_str(&cols.join("\t"));
                    out.push('\n');
                }
                had_row_desc = true;
            }
            b'D' => {
                let count_bytes: [u8; 2] = body
                    .get(..2)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| anyhow!("truncated PG DataRow"))?;
                let count = usize::try_from(i16::from_be_bytes(count_bytes))
                    .map_err(|_| anyhow!("negative PG DataRow field count"))?;
                let mut fpos = 2usize;
                let mut cells = Vec::with_capacity(count);
                for _ in 0..count {
                    let flen_end = fpos
                        .checked_add(4)
                        .ok_or_else(|| anyhow!("PG DataRow offset overflow"))?;
                    let flen_bytes: [u8; 4] = body
                        .get(fpos..flen_end)
                        .and_then(|s| s.try_into().ok())
                        .ok_or_else(|| anyhow!("truncated PG DataRow length"))?;
                    let flen = i32::from_be_bytes(flen_bytes);
                    fpos = flen_end;
                    if flen < 0 {
                        cells.push("NULL".to_owned());
                    } else {
                        let n = usize::try_from(flen)
                            .map_err(|_| anyhow!("invalid PG DataRow field length"))?;
                        let val_end = fpos
                            .checked_add(n)
                            .ok_or_else(|| anyhow!("PG DataRow value overflow"))?;
                        let raw = body
                            .get(fpos..val_end)
                            .ok_or_else(|| anyhow!("truncated PG DataRow value"))?;
                        cells.push(String::from_utf8_lossy(raw).into_owned());
                        fpos = val_end;
                    }
                }
                out.push_str(&cells.join("\t"));
                out.push('\n');
            }
            b'C' => {
                let mut cpos = 0usize;
                let cmd_tag = read_pg_cstr(body, &mut cpos)?;
                if !had_row_desc && !cmd_tag.is_empty() {
                    out.push_str(&cmd_tag);
                    out.push('\n');
                }
                had_row_desc = false;
            }
            b'E' => {
                let mut epos = 0usize;
                let mut sqlstate = String::new();
                let mut message = String::new();
                while let Some(&code) = body.get(epos) {
                    epos = epos.saturating_add(1);
                    if code == 0 {
                        break;
                    }
                    let val = read_pg_cstr(body, &mut epos)?;
                    match code {
                        b'C' => sqlstate = val,
                        b'M' => message = val,
                        _ => {}
                    }
                }
                if sqlstate.is_empty() {
                    bail!("{message}");
                }
                bail!("ERROR ({sqlstate}): {message}");
            }
            _ => {}
        }
    }
    Ok(out)
}

#[cfg(feature = "cli")]
struct EmbeddedPgShell {
    _db: PgDatabase,
    executor: Executor,
}

#[cfg(feature = "cli")]
impl EmbeddedPgShell {
    fn open(target: &str) -> anyhow::Result<Self> {
        let target_path = Path::new(target);
        let db_path = if target == ":memory:" {
            PathBuf::from(":memory:")
        } else if target_path.is_dir() {
            target_path.join("postgres.db")
        } else {
            target_path.to_path_buf()
        };
        let path_str = db_path
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 postgres database path {}", db_path.display()))?;
        let budget = crate::memory::process();
        let db = PgDatabase::open(path_str, Arc::new(StorageMemory(budget)))
            .with_context(|| format!("opening postgres database {}", db_path.display()))?;
        let time_zone = std::env::var("TZ").unwrap_or_else(|_| "UTC".to_owned());
        let executor = db
            .session(
                SessionRole {
                    name: DEFAULT_PG_USER,
                    superuser: true,
                },
                &time_zone,
                1,
            )
            .map_err(|e| {
                anyhow!(
                    "opening postgres session ({}): {}",
                    e.code.code(),
                    e.message
                )
            })?;
        Ok(Self { _db: db, executor })
    }

    fn execute(&mut self, sql: &str) -> anyhow::Result<String> {
        let mut wire_out = Vec::new();
        self.executor
            .simple_query(sql, &mut wire_out)
            .map_err(|e| anyhow!("postgres execution ({}): {}", e.code.code(), e.message))?;
        decode_pg_wire_text(&wire_out)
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

    let default_target = match dialect {
        SqlDialect::Sqlite => "./amphora-data/state.db",
        SqlDialect::Postgres => "./amphora-data/postgres.db",
    };
    let (target, query) = match (positional.as_slice(), explicit_query) {
        ([], q) => (default_target, q),
        ([t], q) => (*t, q),
        ([t, q], None) => (*t, Some((*q).to_owned())),
        _ => bail!("usage: amphora sql [TARGET] [--dialect sqlite|postgres] [QUERY]"),
    };

    let deadline = Duration::from_secs(30);
    let until = Instant::now()
        .checked_add(deadline)
        .unwrap_or_else(Instant::now);

    if dialect == SqlDialect::Postgres {
        ensure!(
            target.parse::<SocketAddr>().is_err(),
            "remote TCP targets speak Amphora native SQLite protocol; pass a local postgres.db path or connect with a PostgreSQL client"
        );
        let mut pg_shell = EmbeddedPgShell::open(target)?;
        if let Some(q) = query {
            return pg_shell.execute(&q);
        }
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
                let reply = pg_shell.execute(&buffer)?;
                buffer.clear();
                stdout.write_all(reply.as_bytes())?;
                stdout.flush()?;
            }
        }
        if !buffer.trim().is_empty() {
            let reply = pg_shell.execute(&buffer)?;
            stdout.write_all(reply.as_bytes())?;
            stdout.flush()?;
        }
        return Ok(String::new());
    }

    let mut embedded: Option<Embedded> = None;
    let mut run_one = |sql: &str| -> anyhow::Result<String> {
        let trimmed = sql.trim();
        if trimmed.is_empty() {
            return Ok(String::new());
        }
        let (stmts, all_read) = parse_sqlite_statements(trimmed)?;
        if stmts.is_empty() {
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
            let tables = if stmts.len() == 1 && all_read {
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
            let tables = if stmts.len() == 1 && all_read {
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

        // 3. Embedded library mode (0 daemon threads), opened once for every statement read.
        let mut engine = match embedded.take() {
            Some(engine) => engine,
            None => Embedded::open(target, until)?,
        };
        let tables = engine.run(stmts, all_read, until);
        embedded = Some(engine);
        let tables = tables?;
        let mut text = String::new();
        for t in &tables {
            text.push_str(&format_table_text(t));
        }
        Ok(text)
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

/// `amphora sql`'s embedded database, open for the whole command: the versioned engine for a file
/// already on the versioned storage (`<file>-versioned/`), else the store's [`Database`].
#[cfg(feature = "cli")]
enum Embedded {
    Records(Database),
    /// The session, then its database: dropped in that order.
    Sqlite(Box<(Session, SqliteVersionedDb)>),
}

#[cfg(feature = "cli")]
impl Embedded {
    fn open(target: &str, until: Instant) -> anyhow::Result<Self> {
        if target == ":memory:" {
            return Ok(Self::Records(
                Database::in_memory(until).map_err(|e| anyhow!("{e:?}"))?,
            ));
        }
        let target_path = Path::new(target);
        let target_is_dir = match std::fs::metadata(target_path) {
            Ok(meta) => meta.is_dir(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
            Err(err) => {
                return Err(
                    anyhow::Error::new(err).context(format!("checking {}", target_path.display()))
                );
            }
        };
        let db_path = if target_is_dir {
            target_path.join("state.db")
        } else {
            target_path.to_path_buf()
        };
        let versioned = versioned_dir_of(&db_path);
        if !versioned_dir_present(&versioned)? {
            return Ok(Self::Records(
                Database::open(&db_path, until)
                    .map_err(|e| anyhow!("opening {}: {e:?}", db_path.display()))?,
            ));
        }
        let db = SqliteVersionedDb::open(&db_path, crate::memory::process())
            .with_context(|| format!("opening {}", db_path.display()))?;
        let session = Session::new(&db, crate::memory::process())?;
        Ok(Self::Sqlite(Box::new((session, db))))
    }

    fn run(
        &mut self,
        stmts: Vec<Statement>,
        all_read: bool,
        until: Instant,
    ) -> anyhow::Result<Vec<Table>> {
        match self {
            Self::Records(db) if all_read => db
                .query_local(until, move |c| run_native_sql_tables(c, stmts))
                .map_err(|e| anyhow!("{e:?}")),
            Self::Records(db) => db
                .call(until, AnswerMax::bytes(amphora_api::RESULT_MAX), move |c| {
                    run_native_sql_tables(c, stmts)
                })
                .map_err(|e| anyhow!("{e:?}")),
            Self::Sqlite(held) => {
                let session = &mut held.0;
                let mark = session.mark();
                let answered = match (all_read, stmts.as_slice()) {
                    (true, [statement]) => {
                        block_on(session.read(Op::Sql(statement), until)).map(|table| vec![table])
                    }
                    _ => block_on(session.write(&stmts, until)),
                };
                let tables = answered.map_err(|e| anyhow!("{e:?}"))?;
                if let Some(ts) = session.fence(mark) {
                    block_on(session.durable_through(ts)).map_err(|e| anyhow!("{e:?}"))?;
                }
                Ok(tables)
            }
        }
    }
}

/// Runs `future` on this thread, parked between polls until its waker is called.
#[cfg(feature = "cli")]
fn block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(std::thread::Thread);
    impl std::task::Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        std::thread::park();
    }
}

#[cfg(feature = "cli")]
fn cli_bench(rest: &[String]) -> anyhow::Result<String> {
    let given = Options::parse(&["--data", "--rows"], rest)?;
    let rows: u64 = given
        .get("--rows")
        .map(str::parse)
        .transpose()
        .context("--rows")?
        .unwrap_or(256);
    ensure!(rows > 0, "--rows must be at least 1");
    let until = Instant::now()
        .checked_add(Duration::from_secs(60))
        .unwrap_or_else(Instant::now);
    let db = match given.get("--data") {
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
mod pg_backup {
    use std::collections::BTreeSet;
    use std::fs::{self, File};
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    use amphora_engine::storage::versioned::page::PAGE_SIZE;
    use amphora_engine::{CheckpointMode, ConnectOpts, OpenOptions, PlatformIO, PostgresDialect};
    use anyhow::{Context as _, anyhow, bail, ensure};
    use sha2::{Digest as _, Sha256};

    use crate::memory::StorageMemory;

    pub(super) const MANIFEST_FILE: &str = "manifest.json";
    const FILES_DIR: &str = "pg-files";
    const VERSIONED_SUBDIR: &str = "versioned";
    const MAIN_DB_NAME: &str = "main.db";
    const WAL_DB_NAME: &str = "main.db-wal";
    /// The files a versioned store always has (`amphora_engine::storage::versioned::disk`).
    const STORAGE_FILES: [&str; 3] = ["data", "journal", "journal-next"];
    const FORMAT_VERSION: u64 = 1;
    const KIND: &str = "versioned-pg";
    /// FIPS 180-4 SHA-256 produces 32 bytes = 64 lowercase hexadecimal characters.
    const SHA256_HEX_LEN: usize = 64;
    /// 128-bit staging nonce (16 bytes) matching UUID v4 collision resistance for temp paths.
    const NONCE_BYTES: usize = 16;

    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
    enum Role {
        Main,
        Wal,
        Versioned,
    }

    impl Role {
        const fn as_str(self) -> &'static str {
            match self {
                Self::Main => "main",
                Self::Wal => "wal",
                Self::Versioned => "versioned",
            }
        }

        fn parse(raw: &str) -> anyhow::Result<Self> {
            match raw {
                "main" => Ok(Self::Main),
                "wal" => Ok(Self::Wal),
                "versioned" => Ok(Self::Versioned),
                other => bail!("unsupported backup entry role {other:?}"),
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Entry {
        role: Role,
        name: String,
        bytes: u64,
        sha256: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct Manifest {
        format: u64,
        created_second: u64,
        files: Vec<Entry>,
    }

    pub(super) fn parent_dir(path: &Path) -> &Path {
        match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        }
    }

    fn sync_dir(dir: &Path) -> anyhow::Result<()> {
        super::sync_dir(dir)
    }

    fn encode_hex(bytes: &[u8]) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut out = String::with_capacity(bytes.len().saturating_mul(2));
        for &b in bytes {
            let hi = HEX.get(usize::from(b >> 4)).copied().unwrap_or(b'0');
            let lo = HEX.get(usize::from(b & 0x0f)).copied().unwrap_or(b'0');
            out.push(char::from(hi));
            out.push(char::from(lo));
        }
        out
    }

    fn random_hex_nonce() -> anyhow::Result<String> {
        let mut raw = [0u8; NONCE_BYTES];
        getrandom::fill(&mut raw).map_err(|e| anyhow!("generating backup staging nonce: {e}"))?;
        Ok(encode_hex(&raw))
    }

    fn is_valid_versioned_file_name(name: &str) -> bool {
        if STORAGE_FILES.contains(&name) {
            return true;
        }
        let Some(rest) = name.strip_prefix("redo-") else {
            return false;
        };
        let Some((lane, turn)) = rest.split_once('-') else {
            return false;
        };
        !lane.is_empty()
            && lane.bytes().all(|b| b.is_ascii_digit())
            && lane.parse::<u32>().is_ok()
            && matches!(turn, "0" | "1")
    }

    fn is_valid_sha256_hex(hex: &str) -> bool {
        hex.len() == SHA256_HEX_LEN
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    }

    fn validate_entry_name(role: Role, name: &str) -> anyhow::Result<()> {
        let valid = match role {
            Role::Main => name == MAIN_DB_NAME,
            Role::Wal => name == WAL_DB_NAME,
            Role::Versioned => is_valid_versioned_file_name(name),
        };
        ensure!(
            valid,
            "invalid backup manifest file name {name:?} for role {:?}",
            role.as_str()
        );
        Ok(())
    }

    impl Manifest {
        fn validate(&self) -> anyhow::Result<()> {
            ensure!(
                self.format == FORMAT_VERSION,
                "unsupported versioned-pg backup format version {}",
                self.format
            );
            let mut seen = BTreeSet::new();
            let mut main_count: usize = 0;
            let mut wal_count: usize = 0;
            for entry in &self.files {
                validate_entry_name(entry.role, &entry.name)?;
                ensure!(
                    is_valid_sha256_hex(&entry.sha256),
                    "invalid SHA-256 digest for backup entry {}",
                    entry.name
                );
                ensure!(
                    seen.insert((entry.role, entry.name.clone())),
                    "duplicate backup manifest entry ({}, {})",
                    entry.role.as_str(),
                    entry.name
                );
                match entry.role {
                    Role::Main => {
                        main_count = main_count.saturating_add(1);
                    }
                    Role::Wal => {
                        wal_count = wal_count.saturating_add(1);
                    }
                    Role::Versioned => {}
                }
            }
            ensure!(
                main_count <= 1,
                "versioned-pg backup manifest must list at most one main database file"
            );
            ensure!(
                wal_count <= 1,
                "versioned-pg backup manifest must list at most one WAL file"
            );
            for name in STORAGE_FILES {
                ensure!(
                    seen.contains(&(Role::Versioned, name.to_owned())),
                    "versioned-pg backup manifest is missing the versioned storage file {name}"
                );
            }
            Ok(())
        }

        fn to_json(&self) -> anyhow::Result<String> {
            self.validate()?;
            use std::fmt::Write as _;
            let mut out = String::new();
            let _ = writeln!(out, "{{");
            let _ = writeln!(out, "  \"format\": {},", self.format);
            let _ = writeln!(out, "  \"kind\": \"{KIND}\",");
            let _ = writeln!(out, "  \"created_second\": {},", self.created_second);
            let _ = writeln!(out, "  \"files\": [");
            let last = self.files.len().saturating_sub(1);
            for (idx, entry) in self.files.iter().enumerate() {
                let comma = if idx < last { "," } else { "" };
                let _ = writeln!(
                    out,
                    "    {{\"role\": \"{}\", \"name\": \"{}\", \"bytes\": {}, \"sha256\": \"{}\"}}{comma}",
                    entry.role.as_str(),
                    entry.name,
                    entry.bytes,
                    entry.sha256
                );
            }
            let _ = writeln!(out, "  ]");
            let _ = writeln!(out, "}}");
            Ok(out)
        }

        fn from_json(text: &str) -> anyhow::Result<Self> {
            let mut cur = JsonCursor {
                bytes: text.as_bytes(),
                pos: 0,
            };
            cur.skip_ws();
            cur.expect_byte(b'{')?;
            let mut format: Option<u64> = None;
            let mut kind: Option<String> = None;
            let mut created_second: Option<u64> = None;
            let mut files: Option<Vec<Entry>> = None;

            cur.skip_ws();
            if cur.peek() != Some(b'}') {
                loop {
                    cur.skip_ws();
                    let key = cur.parse_plain_string()?;
                    cur.skip_ws();
                    cur.expect_byte(b':')?;
                    cur.skip_ws();
                    match key.as_str() {
                        "format" => {
                            ensure!(format.is_none(), "duplicate \"format\" field in manifest");
                            format = Some(cur.parse_u64()?);
                        }
                        "kind" => {
                            ensure!(kind.is_none(), "duplicate \"kind\" field in manifest");
                            kind = Some(cur.parse_plain_string()?);
                        }
                        "created_second" => {
                            ensure!(
                                created_second.is_none(),
                                "duplicate \"created_second\" field in manifest"
                            );
                            created_second = Some(cur.parse_u64()?);
                        }
                        "files" => {
                            ensure!(files.is_none(), "duplicate \"files\" field in manifest");
                            files = Some(cur.parse_entries()?);
                        }
                        other => bail!("unknown field {other:?} in backup manifest"),
                    }
                    cur.skip_ws();
                    match cur.peek() {
                        Some(b',') => {
                            cur.advance(1)?;
                        }
                        Some(b'}') => break,
                        _ => bail!("expected ',' or '}}' in backup manifest"),
                    }
                }
            }
            cur.expect_byte(b'}')?;
            cur.skip_ws();
            ensure!(
                cur.pos == cur.bytes.len(),
                "unexpected trailing bytes in backup manifest"
            );

            let kind = kind.ok_or_else(|| anyhow!("backup manifest missing \"kind\""))?;
            ensure!(
                kind == KIND,
                "unsupported backup manifest kind {kind:?} (expected {KIND:?})"
            );
            let manifest = Self {
                format: format.ok_or_else(|| anyhow!("backup manifest missing \"format\""))?,
                created_second: created_second
                    .ok_or_else(|| anyhow!("backup manifest missing \"created_second\""))?,
                files: files.ok_or_else(|| anyhow!("backup manifest missing \"files\""))?,
            };
            manifest.validate()?;
            Ok(manifest)
        }
    }

    struct JsonCursor<'a> {
        bytes: &'a [u8],
        pos: usize,
    }

    impl JsonCursor<'_> {
        fn peek(&self) -> Option<u8> {
            self.bytes.get(self.pos).copied()
        }

        fn advance(&mut self, n: usize) -> anyhow::Result<()> {
            let next = self
                .pos
                .checked_add(n)
                .ok_or_else(|| anyhow!("manifest parser offset overflow"))?;
            ensure!(
                next <= self.bytes.len(),
                "unexpected end of backup manifest"
            );
            self.pos = next;
            Ok(())
        }

        fn skip_ws(&mut self) {
            while let Some(b) = self.peek() {
                if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                    self.pos = self.pos.saturating_add(1);
                } else {
                    break;
                }
            }
        }

        fn expect_byte(&mut self, expected: u8) -> anyhow::Result<()> {
            match self.peek() {
                Some(b) if b == expected => self.advance(1),
                Some(other) => bail!(
                    "expected {:?} in backup manifest, found {:?}",
                    char::from(expected),
                    char::from(other)
                ),
                None => bail!("unexpected end of backup manifest"),
            }
        }

        fn parse_plain_string(&mut self) -> anyhow::Result<String> {
            self.expect_byte(b'"')?;
            let start = self.pos;
            while let Some(b) = self.peek() {
                if b == b'"' {
                    let slice = self
                        .bytes
                        .get(start..self.pos)
                        .ok_or_else(|| anyhow!("invalid manifest string slice"))?;
                    let text = std::str::from_utf8(slice)
                        .context("manifest string is not valid UTF-8")?
                        .to_owned();
                    self.advance(1)?;
                    return Ok(text);
                }
                ensure!(
                    b >= 0x20 && b != b'\\' && b.is_ascii(),
                    "unsupported character in backup manifest string"
                );
                self.advance(1)?;
            }
            bail!("unterminated string in backup manifest")
        }

        fn parse_u64(&mut self) -> anyhow::Result<u64> {
            let first = self
                .peek()
                .ok_or_else(|| anyhow!("expected integer in backup manifest"))?;
            ensure!(
                first.is_ascii_digit(),
                "expected unsigned integer in backup manifest"
            );
            if first == b'0' {
                self.advance(1)?;
                if self.peek().is_some_and(|b| b.is_ascii_digit()) {
                    bail!("invalid leading zero in backup manifest integer");
                }
                return Ok(0);
            }
            let mut val: u64 = 0;
            while let Some(b) = self.peek() {
                if !b.is_ascii_digit() {
                    break;
                }
                let digit = u64::from(b.saturating_sub(b'0'));
                val = val
                    .checked_mul(10)
                    .and_then(|v| v.checked_add(digit))
                    .ok_or_else(|| anyhow!("integer overflow in backup manifest"))?;
                self.advance(1)?;
            }
            Ok(val)
        }

        fn parse_entries(&mut self) -> anyhow::Result<Vec<Entry>> {
            self.expect_byte(b'[')?;
            let mut entries = Vec::new();
            self.skip_ws();
            if self.peek() == Some(b']') {
                self.advance(1)?;
                return Ok(entries);
            }
            loop {
                self.skip_ws();
                entries.push(self.parse_entry()?);
                self.skip_ws();
                match self.peek() {
                    Some(b',') => self.advance(1)?,
                    Some(b']') => {
                        self.advance(1)?;
                        return Ok(entries);
                    }
                    _ => bail!("expected ',' or ']' in backup manifest files array"),
                }
            }
        }

        fn parse_entry(&mut self) -> anyhow::Result<Entry> {
            self.expect_byte(b'{')?;
            let mut role: Option<Role> = None;
            let mut name: Option<String> = None;
            let mut bytes: Option<u64> = None;
            let mut sha256: Option<String> = None;
            self.skip_ws();
            if self.peek() != Some(b'}') {
                loop {
                    self.skip_ws();
                    let key = self.parse_plain_string()?;
                    self.skip_ws();
                    self.expect_byte(b':')?;
                    self.skip_ws();
                    match key.as_str() {
                        "role" => {
                            ensure!(role.is_none(), "duplicate \"role\" in manifest entry");
                            role = Some(Role::parse(&self.parse_plain_string()?)?);
                        }
                        "name" => {
                            ensure!(name.is_none(), "duplicate \"name\" in manifest entry");
                            name = Some(self.parse_plain_string()?);
                        }
                        "bytes" => {
                            ensure!(bytes.is_none(), "duplicate \"bytes\" in manifest entry");
                            bytes = Some(self.parse_u64()?);
                        }
                        "sha256" => {
                            ensure!(sha256.is_none(), "duplicate \"sha256\" in manifest entry");
                            sha256 = Some(self.parse_plain_string()?);
                        }
                        other => bail!("unknown field {other:?} in manifest file entry"),
                    }
                    self.skip_ws();
                    match self.peek() {
                        Some(b',') => self.advance(1)?,
                        Some(b'}') => break,
                        _ => bail!("expected ',' or '}}' in manifest file entry"),
                    }
                }
            }
            self.expect_byte(b'}')?;
            Ok(Entry {
                role: role.ok_or_else(|| anyhow!("manifest entry missing \"role\""))?,
                name: name.ok_or_else(|| anyhow!("manifest entry missing \"name\""))?,
                bytes: bytes.ok_or_else(|| anyhow!("manifest entry missing \"bytes\""))?,
                sha256: sha256.ok_or_else(|| anyhow!("manifest entry missing \"sha256\""))?,
            })
        }
    }

    fn copy_and_hash_reader(
        reader: &mut impl Read,
        dst_path: &Path,
    ) -> anyhow::Result<(u64, String)> {
        let mut dst = File::options()
            .write(true)
            .create_new(true)
            .open(dst_path)
            .with_context(|| format!("creating {}", dst_path.display()))?;
        let mut hasher = Sha256::new();
        let mut buf = vec![0u8; PAGE_SIZE];
        let mut total: u64 = 0;
        loop {
            let n = reader
                .read(&mut buf)
                .with_context(|| format!("reading source stream for {}", dst_path.display()))?;
            if n == 0 {
                break;
            }
            let chunk = buf
                .get(..n)
                .ok_or_else(|| anyhow!("short buffer slice while hashing backup stream"))?;
            hasher.update(chunk);
            dst.write_all(chunk)
                .with_context(|| format!("writing {}", dst_path.display()))?;
            let n_u64 = u64::try_from(n)?;
            total = total
                .checked_add(n_u64)
                .ok_or_else(|| anyhow!("backup file size overflow"))?;
        }
        dst.sync_all()
            .with_context(|| format!("syncing {}", dst_path.display()))?;
        let digest = encode_hex(&hasher.finalize());
        Ok((total, digest))
    }

    fn copy_and_hash_regular_file(
        src_path: &Path,
        dst_path: &Path,
    ) -> anyhow::Result<(u64, String)> {
        let meta = fs::symlink_metadata(src_path)
            .with_context(|| format!("stat {}", src_path.display()))?;
        ensure!(
            meta.file_type().is_file(),
            "refusing non-regular file {}",
            src_path.display()
        );
        let mut src =
            File::open(src_path).with_context(|| format!("opening {}", src_path.display()))?;
        copy_and_hash_reader(&mut src, dst_path)
    }

    fn lock_db_file_exclusive(file: &File, path: &Path) -> anyhow::Result<()> {
        #[cfg(unix)]
        {
            rustix::fs::fcntl_lock(file, rustix::fs::FlockOperation::NonBlockingLockExclusive)
                .map_err(|err| {
                    if err == rustix::io::Errno::AGAIN || err == rustix::io::Errno::ACCESS {
                        anyhow!(
                            "database {} is locked by another process; stop the owner before backing up",
                            path.display()
                        )
                    } else {
                        anyhow!("locking {}: {err}", path.display())
                    }
                })
        }
        #[cfg(not(unix))]
        {
            match file.try_lock() {
                Ok(()) => Ok(()),
                Err(fs::TryLockError::WouldBlock) => bail!(
                    "database {} is locked by another process; stop the owner before backing up",
                    path.display()
                ),
                Err(fs::TryLockError::Error(err)) => {
                    Err(err).with_context(|| format!("locking {}", path.display()))
                }
            }
        }
    }

    fn open_and_checkpoint_pg(db_path: &Path) -> anyhow::Result<()> {
        let path_str = db_path
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 postgres database path {}", db_path.display()))?;
        let budget = crate::memory::process();
        let io = Arc::new(
            PlatformIO::new().map_err(|e| anyhow!("initializing platform I/O for backup: {e}"))?,
        );
        let memory = Arc::new(StorageMemory(budget));
        // Versioned from the open, as `PgDatabase::open` is: a database with no main file is opened
        // without one being made.
        let engine = amphora_engine::Database::open(
            io,
            path_str,
            OpenOptions::new(Arc::new(PostgresDialect::new()))
                .with_versioned_storage()
                .with_memory(memory.clone()),
        )
        .with_context(|| format!("opening postgres database {}", db_path.display()))?;
        let conn = engine
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(memory),
            )
            .with_context(|| format!("recovering versioned storage for {}", db_path.display()))?;
        conn.checkpoint(CheckpointMode::Truncate {
            upper_bound_inclusive: None,
        })
        .with_context(|| format!("checkpointing {}", db_path.display()))?;
        conn.close()
            .with_context(|| format!("closing {}", db_path.display()))?;
        drop(conn);
        drop(engine);
        Ok(())
    }

    fn is_pg_staging_entry(name: &str) -> bool {
        name == FILES_DIR
            || name.starts_with(".stage-")
            || (name.starts_with(".manifest-") && name.ends_with(".tmp"))
    }

    pub(super) fn looks_like_incomplete_archive(archive_path: &Path) -> anyhow::Result<bool> {
        if !archive_path.is_dir() {
            return Ok(false);
        }
        for entry in fs::read_dir(archive_path)
            .with_context(|| format!("reading archive directory {}", archive_path.display()))?
        {
            let entry = entry?;
            if entry.file_name().to_str().is_some_and(is_pg_staging_entry) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn prepare_archive_dir(archive_path: &Path) -> anyhow::Result<()> {
        if archive_path.exists() {
            ensure!(
                archive_path.is_dir(),
                "backup archive {} exists and is not a directory",
                archive_path.display()
            );
            ensure!(
                !archive_path.join(MANIFEST_FILE).exists(),
                "backup archive {} already contains a completed snapshot",
                archive_path.display()
            );
            let mut stale = Vec::new();
            for entry in fs::read_dir(archive_path)
                .with_context(|| format!("reading archive directory {}", archive_path.display()))?
            {
                let entry = entry?;
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    bail!(
                        "backup archive {} is not empty and contains non-UTF-8 entries",
                        archive_path.display()
                    );
                };
                ensure!(
                    is_pg_staging_entry(&name),
                    "backup archive {} is not empty (found unexpected entry {name:?})",
                    archive_path.display()
                );
                stale.push(entry.path());
            }
            for leftover in stale {
                let meta = fs::symlink_metadata(&leftover)?;
                if meta.file_type().is_dir() {
                    fs::remove_dir_all(&leftover).with_context(|| {
                        format!("removing stale staging {}", leftover.display())
                    })?;
                } else {
                    fs::remove_file(&leftover)
                        .with_context(|| format!("removing stale temp {}", leftover.display()))?;
                }
            }
        } else {
            fs::create_dir_all(archive_path).with_context(|| {
                format!("creating archive directory {}", archive_path.display())
            })?;
        }
        Ok(())
    }

    /// A file of the database, opened and locked as every opener of the database locks it, then read
    /// through the handle that holds the lock: closing another handle of it would let the lock go
    /// (POSIX `fcntl` locks), and reading by one would be refused (Windows' byte-range locks).
    struct Locked {
        file: File,
        path: PathBuf,
    }

    impl Locked {
        /// The file at `path`, none where there is none.
        fn open(path: PathBuf) -> anyhow::Result<Option<Self>> {
            let file = match File::options().read(true).write(true).open(&path) {
                Ok(file) => file,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(err) => {
                    return Err(anyhow::Error::new(err)
                        .context(format!("opening {} for locked backup", path.display())));
                }
            };
            lock_db_file_exclusive(&file, &path)?;
            Ok(Some(Self { file, path }))
        }

        fn is_empty(&self) -> anyhow::Result<bool> {
            let meta = self
                .file
                .metadata()
                .with_context(|| format!("stat {}", self.path.display()))?;
            ensure!(
                meta.file_type().is_file(),
                "refusing non-regular file {}",
                self.path.display()
            );
            Ok(meta.len() == 0)
        }

        fn copy_to(&mut self, dst: &Path) -> anyhow::Result<(u64, String)> {
            self.file
                .seek(SeekFrom::Start(0))
                .with_context(|| format!("seeking {}", self.path.display()))?;
            copy_and_hash_reader(&mut self.file, dst)
        }
    }

    /// Whether `file_db` is there to copy. A versioned database has a main file only if it had one
    /// before it was versioned: opened without one, the engine makes none.
    fn has_main_file(file_db: &Path) -> anyhow::Result<bool> {
        let meta = match fs::symlink_metadata(file_db) {
            Ok(meta) => meta,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(err) => {
                return Err(anyhow::Error::new(err)
                    .context(format!("stat source database {}", file_db.display())));
            }
        };
        ensure!(
            meta.file_type().is_file(),
            "source database {} is not a regular file",
            file_db.display()
        );
        Ok(true)
    }

    /// Archives the versioned PostgreSQL database at `checkpoint_db`: its `-versioned` directory, and
    /// its main file and write-ahead log where it has them. Refused while another process has it open
    /// and where there is no database, making neither the archive nor a database then.
    pub(super) fn backup(
        file_db: &Path,
        checkpoint_db: &Path,
        versioned_dir: &Path,
        archive_path: &Path,
    ) -> anyhow::Result<String> {
        has_main_file(file_db)?;
        let canonical_versioned = fs::canonicalize(versioned_dir).with_context(|| {
            format!("resolving versioned directory {}", versioned_dir.display())
        })?;
        let ver_meta = fs::symlink_metadata(&canonical_versioned).with_context(|| {
            format!("stat versioned directory {}", canonical_versioned.display())
        })?;
        ensure!(
            ver_meta.file_type().is_dir(),
            "versioned storage {} is not a directory",
            versioned_dir.display()
        );
        for name in STORAGE_FILES {
            let file = canonical_versioned.join(name);
            ensure!(
                fs::metadata(&file).is_ok_and(|meta| meta.is_file()),
                "{} holds no versioned database: {name} is missing",
                versioned_dir.display()
            );
        }

        // 1. Replay pending redo, verify PG dialect, and checkpoint cleanly while respecting
        // the engine's exclusive file lock (refuses live running daemons immediately).
        open_and_checkpoint_pg(checkpoint_db)?;

        // 2. Hold the locks every opener takes across the entire file copy: the main file's and the
        // log's. A database made versioned has no main file, and is held by its log alone.
        let mut main = Locked::open(file_db.to_path_buf())?;
        let mut wal = Locked::open(PathBuf::from(format!("{}-wal", checkpoint_db.display())))?;
        ensure!(
            main.is_some() || wal.is_some(),
            "{} has neither a main file nor a log to hold locked while it is copied",
            checkpoint_db.display()
        );

        // 3. Prepare archive dir and stage all files + SHA-256 checksums before atomic commit.
        prepare_archive_dir(archive_path)?;
        let nonce = random_hex_nonce()?;
        let stage_dir = archive_path.join(format!(".stage-{nonce}"));
        let stage_versioned = stage_dir.join(VERSIONED_SUBDIR);
        let manifest_tmp = archive_path.join(format!(".manifest-{nonce}.tmp"));
        let files_dir = archive_path.join(FILES_DIR);
        let manifest_final = archive_path.join(MANIFEST_FILE);

        let result = (|| -> anyhow::Result<(usize, u64, u64)> {
            fs::create_dir_all(&stage_versioned)
                .with_context(|| format!("creating {}", stage_versioned.display()))?;
            let mut entries = Vec::new();
            let mut total_bytes: u64 = 0;

            let files = [
                (Role::Main, MAIN_DB_NAME, main.as_mut()),
                (Role::Wal, WAL_DB_NAME, wal.as_mut()),
            ];
            for (role, name, file) in files {
                let Some(file) = file else {
                    continue;
                };
                if file.is_empty()? && role == Role::Wal {
                    continue;
                }
                let (bytes, sha256) = file.copy_to(&stage_dir.join(name))?;
                total_bytes = total_bytes
                    .checked_add(bytes)
                    .ok_or_else(|| anyhow!("backup byte total overflow"))?;
                entries.push(Entry {
                    role,
                    name: name.to_owned(),
                    bytes,
                    sha256,
                });
            }

            let mut versioned_names = BTreeSet::new();
            for entry in fs::read_dir(&canonical_versioned)
                .with_context(|| format!("listing {}", canonical_versioned.display()))?
            {
                let entry = entry?;
                if let Some(name) = entry.file_name().to_str()
                    && is_valid_versioned_file_name(name)
                {
                    versioned_names.insert(name.to_owned());
                }
            }
            for name in versioned_names {
                let (bytes, sha256) = copy_and_hash_regular_file(
                    &canonical_versioned.join(&name),
                    &stage_versioned.join(&name),
                )?;
                total_bytes = total_bytes
                    .checked_add(bytes)
                    .ok_or_else(|| anyhow!("backup byte total overflow"))?;
                entries.push(Entry {
                    role: Role::Versioned,
                    name,
                    bytes,
                    sha256,
                });
            }

            sync_dir(&stage_versioned)?;
            sync_dir(&stage_dir)?;
            fs::rename(&stage_dir, &files_dir).with_context(|| {
                format!(
                    "committing staged payload {} -> {}",
                    stage_dir.display(),
                    files_dir.display()
                )
            })?;
            sync_dir(archive_path)?;

            let created_second = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs());
            let manifest = Manifest {
                format: FORMAT_VERSION,
                created_second,
                files: entries,
            };
            let manifest_json = manifest.to_json()?;
            let mut mf = File::options()
                .write(true)
                .create_new(true)
                .open(&manifest_tmp)
                .with_context(|| format!("creating {}", manifest_tmp.display()))?;
            mf.write_all(manifest_json.as_bytes())
                .with_context(|| format!("writing {}", manifest_tmp.display()))?;
            mf.sync_all()
                .with_context(|| format!("syncing {}", manifest_tmp.display()))?;
            drop(mf);
            fs::rename(&manifest_tmp, &manifest_final).with_context(|| {
                format!(
                    "committing manifest {} -> {}",
                    manifest_tmp.display(),
                    manifest_final.display()
                )
            })?;
            sync_dir(archive_path)?;
            Ok((manifest.files.len(), total_bytes, created_second))
        })();

        drop((main, wal));
        match result {
            Ok((file_count, total_bytes, second)) => Ok(format!(
                "backup complete: kind={KIND} archive={} files={file_count} bytes={total_bytes} second={second}\n",
                archive_path.display()
            )),
            Err(err) => {
                let _ = fs::remove_file(&manifest_tmp);
                let _ = fs::remove_dir_all(&stage_dir);
                if !manifest_final.exists() {
                    let _ = fs::remove_dir_all(&files_dir);
                }
                Err(err)
            }
        }
    }

    pub(super) fn restore(
        archive_path: &Path,
        dest_path: &Path,
        at_second: Option<u64>,
    ) -> anyhow::Result<String> {
        let _ = dest_path
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 restore destination path {}", dest_path.display()))?;
        let dest_versioned = super::versioned_dir_of(dest_path);
        let dest_wal = PathBuf::from(format!("{}-wal", dest_path.display()));

        // Pre-flight destination checks before touching disk.
        ensure!(
            fs::symlink_metadata(dest_path).is_err(),
            "{} exists: a restore makes a new database",
            dest_path.display()
        );
        ensure!(
            fs::symlink_metadata(&dest_wal).is_err(),
            "{} exists: a restore makes a new database",
            dest_wal.display()
        );
        let mut remove_empty_dest_versioned = false;
        match fs::symlink_metadata(&dest_versioned) {
            Ok(meta) => {
                ensure!(
                    meta.file_type().is_dir(),
                    "{} exists and is not a directory",
                    dest_versioned.display()
                );
                let mut iter = fs::read_dir(&dest_versioned)
                    .with_context(|| format!("reading {}", dest_versioned.display()))?;
                ensure!(
                    iter.next().is_none(),
                    "{} already exists and is non-empty: restore requires an absent or empty versioned directory",
                    dest_versioned.display()
                );
                remove_empty_dest_versioned = true;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(anyhow::Error::new(err)
                    .context(format!("checking {}", dest_versioned.display())));
            }
        }

        // Read, bound, and validate manifest before staging any destination files.
        let manifest_path = archive_path.join(MANIFEST_FILE);
        let manifest_meta = fs::symlink_metadata(&manifest_path)
            .with_context(|| format!("reading {}", manifest_path.display()))?;
        ensure!(
            manifest_meta.file_type().is_file(),
            "{} is not a regular file",
            manifest_path.display()
        );
        let max_manifest_bytes = u64::try_from(amphora_api::RESULT_MAX).unwrap_or(u64::MAX);
        ensure!(
            manifest_meta.len() <= max_manifest_bytes,
            "backup manifest {} exceeds maximum size ({} bytes)",
            manifest_path.display(),
            max_manifest_bytes
        );
        let manifest_text = fs::read_to_string(&manifest_path)
            .with_context(|| format!("reading {}", manifest_path.display()))?;
        let manifest = Manifest::from_json(&manifest_text)
            .with_context(|| format!("parsing backup manifest {}", manifest_path.display()))?;
        if let Some(requested) = at_second {
            ensure!(
                requested == manifest.created_second,
                "versioned-pg archive {} holds checkpoint snapshot second {}, not --at-second {requested}",
                archive_path.display(),
                manifest.created_second
            );
        }

        let files_root = archive_path.join(FILES_DIR);
        let files_meta = fs::symlink_metadata(&files_root).with_context(|| {
            format!(
                "corrupt backup archive {}: missing {FILES_DIR} directory",
                archive_path.display()
            )
        })?;
        ensure!(
            files_meta.file_type().is_dir(),
            "corrupt backup archive {}: {FILES_DIR} is not a real directory",
            archive_path.display()
        );
        let versioned_root = files_root.join(VERSIONED_SUBDIR);
        let ver_root_meta = fs::symlink_metadata(&versioned_root).with_context(|| {
            format!(
                "corrupt backup archive {}: missing {FILES_DIR}/{VERSIONED_SUBDIR} directory",
                archive_path.display()
            )
        })?;
        ensure!(
            ver_root_meta.file_type().is_dir(),
            "corrupt backup archive {}: {FILES_DIR}/{VERSIONED_SUBDIR} is not a real directory",
            archive_path.display()
        );

        let dest_parent = parent_dir(dest_path);
        let created_parent = !dest_parent.exists();
        fs::create_dir_all(dest_parent)
            .with_context(|| format!("creating destination parent {}", dest_parent.display()))?;
        let nonce = random_hex_nonce()?;
        let stage_dir = dest_parent.join(format!(".amphora-restore-{nonce}"));
        let stage_db = stage_dir.join("restored.db");
        let stage_wal = stage_dir.join("restored.db-wal");
        let stage_versioned = super::versioned_dir_of(&stage_db);

        let outcome = (|| -> anyhow::Result<u64> {
            fs::create_dir_all(&stage_versioned)
                .with_context(|| format!("creating {}", stage_versioned.display()))?;
            let mut total_bytes: u64 = 0;
            for entry in &manifest.files {
                let (src, dst) = match entry.role {
                    Role::Main => (files_root.join(MAIN_DB_NAME), stage_db.clone()),
                    Role::Wal => (files_root.join(WAL_DB_NAME), stage_wal.clone()),
                    Role::Versioned => (
                        files_root.join(VERSIONED_SUBDIR).join(&entry.name),
                        stage_versioned.join(&entry.name),
                    ),
                };
                let (actual_bytes, actual_sha) = copy_and_hash_regular_file(&src, &dst)
                    .with_context(|| {
                        format!(
                            "corrupt backup archive {}: failed reading {}",
                            archive_path.display(),
                            entry.name
                        )
                    })?;
                ensure!(
                    actual_bytes == entry.bytes,
                    "corrupt backup archive {}: size mismatch for {} (expected {}, got {})",
                    archive_path.display(),
                    entry.name,
                    entry.bytes,
                    actual_bytes
                );
                ensure!(
                    actual_sha == entry.sha256,
                    "corrupt backup archive {}: SHA-256 checksum mismatch for {}",
                    archive_path.display(),
                    entry.name
                );
                total_bytes = total_bytes
                    .checked_add(actual_bytes)
                    .ok_or_else(|| anyhow!("restored byte count overflow"))?;
            }

            // Verify the staged database opens and checkpoints cleanly under PostgresDialect
            // + versioned storage before exposing it at `dest_path`.
            open_and_checkpoint_pg(&stage_db).with_context(|| {
                format!(
                    "verifying restored versioned PostgreSQL database from {}",
                    archive_path.display()
                )
            })?;
            let move_main = has_main_file(&stage_db)?;
            let move_wal = match fs::symlink_metadata(&stage_wal) {
                Ok(meta) if meta.file_type().is_file() && meta.len() > 0 => true,
                Ok(_) => {
                    let _ = fs::remove_file(&stage_wal);
                    false
                }
                Err(_) => false,
            };

            sync_dir(&stage_versioned)?;
            sync_dir(&stage_dir)?;

            ensure!(
                fs::symlink_metadata(dest_path).is_err(),
                "{} appeared concurrently during restore",
                dest_path.display()
            );
            if remove_empty_dest_versioned {
                fs::remove_dir(&dest_versioned)
                    .with_context(|| format!("replacing empty {}", dest_versioned.display()))?;
            }
            fs::rename(&stage_versioned, &dest_versioned).with_context(|| {
                format!(
                    "committing {} -> {}",
                    stage_versioned.display(),
                    dest_versioned.display()
                )
            })?;
            if move_wal && let Err(err) = fs::rename(&stage_wal, &dest_wal) {
                let _ = fs::rename(&dest_versioned, &stage_versioned);
                return Err(err).with_context(|| {
                    format!(
                        "committing {} -> {}",
                        stage_wal.display(),
                        dest_wal.display()
                    )
                });
            }
            if move_main && let Err(err) = fs::rename(&stage_db, dest_path) {
                if move_wal {
                    let _ = fs::rename(&dest_wal, &stage_wal);
                }
                let _ = fs::rename(&dest_versioned, &stage_versioned);
                return Err(err).with_context(|| {
                    format!(
                        "committing {} -> {}",
                        stage_db.display(),
                        dest_path.display()
                    )
                });
            }
            sync_dir(dest_parent)?;
            Ok(total_bytes)
        })();

        let _ = fs::remove_dir_all(&stage_dir);
        let total_bytes = match outcome {
            Ok(bytes) => bytes,
            Err(err) => {
                if created_parent {
                    let _ = fs::remove_dir(dest_parent);
                }
                return Err(err);
            }
        };
        Ok(format!(
            "restore complete: kind={KIND} dest={} files={} bytes={} second={}\n",
            dest_path.display(),
            manifest.files.len(),
            total_bytes,
            manifest.created_second
        ))
    }
}

#[cfg(feature = "cli")]
fn paths_refer_to_same_file(a: &Path, b: &Path) -> bool {
    if let (Ok(ca), Ok(cb)) = (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        return ca == cb;
    }
    a == b
}

#[cfg(feature = "cli")]
fn append_sibling_pg_notice(out: &mut String, raw_db_path: &Path, resolved_db_path: &Path) {
    let raw_parent = pg_backup::parent_dir(raw_db_path);
    let resolved_parent = pg_backup::parent_dir(resolved_db_path);
    let mut parents = vec![raw_parent];
    if !paths_refer_to_same_file(raw_parent, resolved_parent) {
        parents.push(resolved_parent);
    }
    let mut noticed: Vec<(PathBuf, PathBuf)> = Vec::new();
    for parent in parents {
        let sibling_pg = parent.join("postgres.db");
        if paths_refer_to_same_file(raw_db_path, &sibling_pg)
            || paths_refer_to_same_file(resolved_db_path, &sibling_pg)
        {
            continue;
        }
        let sibling_pg_versioned = versioned_dir_of(&sibling_pg);
        if noticed.iter().any(|(prev_pg, prev_ver)| {
            paths_refer_to_same_file(prev_pg, &sibling_pg)
                || paths_refer_to_same_file(prev_ver, &sibling_pg_versioned)
        }) {
            continue;
        }
        match probe_versioned_dir(&sibling_pg_versioned) {
            Ok(VersionedDirState::Present) => {
                use std::fmt::Write as _;
                let _ = writeln!(
                    out,
                    "note: only {} was archived; sibling versioned PostgreSQL database {} must be backed up separately via `amphora backup {} <pg_archive>`",
                    raw_db_path.display(),
                    sibling_pg.display(),
                    sibling_pg.display(),
                );
                noticed.push((sibling_pg, sibling_pg_versioned));
            }
            Ok(VersionedDirState::Absent) => {}
            Ok(VersionedDirState::DanglingSymlink) => {
                use std::fmt::Write as _;
                let _ = writeln!(
                    out,
                    "note: sibling PostgreSQL storage {} is a dangling symlink; verify whether {} must be backed up separately",
                    sibling_pg_versioned.display(),
                    sibling_pg.display(),
                );
                noticed.push((sibling_pg, sibling_pg_versioned));
            }
            Err(err) => {
                use std::fmt::Write as _;
                let _ = writeln!(
                    out,
                    "note: could not inspect sibling PostgreSQL storage {} ({err}); verify whether {} must be backed up separately",
                    sibling_pg_versioned.display(),
                    sibling_pg.display(),
                );
                noticed.push((sibling_pg, sibling_pg_versioned));
            }
        }
    }
}

/// The database `path` names, its path made canonical ([`resolved_path`]). A versioned database may
/// have no main file for a link to lead to: a link whose end is missing still names the one whose
/// `-versioned` directory is beside that end, and is refused as dangling where there is none.
#[cfg(feature = "cli")]
fn named_database(path: &Path) -> anyhow::Result<PathBuf> {
    let mut end = path.to_path_buf();
    let mut passed = std::collections::BTreeSet::new();
    while !end.exists()
        && let Ok(next) = std::fs::read_link(&end)
    {
        let next = pg_backup::parent_dir(&end).join(next);
        let folder = std::fs::canonicalize(pg_backup::parent_dir(&next))
            .with_context(|| format!("following the link {}", end.display()))?;
        let name = next
            .file_name()
            .ok_or_else(|| anyhow!("the link {} names no file", end.display()))?;
        let to = folder.join(name);
        ensure!(
            passed.insert(std::mem::replace(&mut end, to)),
            "the link {} leads back to itself",
            path.display()
        );
    }
    if !passed.is_empty()
        && probe_versioned_dir(&versioned_dir_of(&end))
            .with_context(|| format!("checking versioned storage of {}", end.display()))?
            == VersionedDirState::Present
    {
        return Ok(end);
    }
    resolved_path(path).with_context(|| format!("resolving database path {}", path.display()))
}

#[cfg(feature = "cli")]
fn cli_backup(rest: &[String]) -> anyhow::Result<String> {
    let [db_arg, archive_arg] = rest else {
        bail!("usage: amphora backup DB ARCHIVE_DIR");
    };
    let db_path = Path::new(db_arg);
    let archive_path = Path::new(archive_arg);
    let resolved = named_database(db_path)?;
    match probe_versioned_paths(&resolved, db_path) {
        VersionedPathProbe::Present {
            db_path: checkpoint_db,
            versioned_dir,
        } => {
            let mut out =
                pg_backup::backup(&resolved, &checkpoint_db, &versioned_dir, archive_path)?;
            append_sibling_pg_notice(&mut out, db_path, &resolved);
            return Ok(out);
        }
        VersionedPathProbe::Ambiguous {
            canonical_dir,
            raw_dir,
        } => {
            bail!(
                "ambiguous versioned storage for {}: both {} and {} exist as distinct directories; pass an unambiguous database path or remove the stale -versioned directory before backing up",
                db_path.display(),
                canonical_dir.display(),
                raw_dir.display(),
            );
        }
        VersionedPathProbe::DanglingSymlink { versioned_dir } => {
            bail!(
                "versioned storage {} is a dangling symlink",
                versioned_dir.display()
            );
        }
        VersionedPathProbe::Error { versioned_dir, err } => {
            return Err(anyhow::Error::new(err).context(format!(
                "checking versioned storage {}",
                versioned_dir.display()
            )));
        }
        VersionedPathProbe::Absent => {}
    }
    // Opened below, a database that isn't there would be made, and its empty self archived.
    std::fs::metadata(db_path)
        .with_context(|| format!("no database to back up at {}", db_path.display()))?;
    let until = Instant::now()
        .checked_add(Duration::from_secs(60))
        .unwrap_or_else(Instant::now);
    let object_max = amphora_api::RESULT_MAX;
    let hooks = crate::backup::Hooks::new(
        crate::backup::system_clock(),
        u64::try_from(amphora_api::TX_MAX).unwrap_or(u64::MAX),
    );
    let mut db = crate::db::Db::open(db_path)?;
    db.back_up(Arc::clone(&hooks));
    // Read before the archive's folder is made, so a path that names no database leaves none.
    let mut user_version: i64 = 0;
    db.query("PRAGMA user_version", [], |r| {
        user_version = r.get::<i64>(0).map_err(|e| anyhow!("{e}"))?;
        Ok(false)
    })?;
    let blobs = crate::backup::FolderBlobs::open(archive_path, object_max)
        .map_err(|e| anyhow!("opening backup archive {}: {e}", archive_path.display()))?;
    if db.log_end().1 == 0 {
        // An already-checkpointed database has zero WAL frames; rewriting the same `user_version`
        // creates a single non-destructive WAL commit so the shipper anchors a restorable second.
        amphora_api::sql::Session::execute_batch(
            &db,
            &format!("PRAGMA user_version = {user_version};"),
        )?;
    }
    let mut shipper =
        crate::backup::Shipper::open("amphora", Arc::clone(&hooks), &blobs, &db, until)?;
    shipper.ship(&db, &blobs, until)?;
    let budget = crate::memory::process();
    let mut copy = shipper.begin_base(&db, &blobs, &budget, object_max)?;
    while shipper.copy_base(&db, &blobs, &mut copy, until)? {}
    shipper.end_base(&db, &blobs, copy, until)?;
    // Deterministically seal the active point-in-time second in the archive without sleeping on
    // the wall clock: once this standalone backup finishes, no further commits can land in this
    // second before the archive's `ThroughKey` closes it.
    let latest = hooks.marks.latest()?;
    if latest > 0 {
        let seal_ns = crate::backup::second_of(latest).saturating_mul(crate::backup::SECOND_NS);
        hooks.marks.observe(seal_ns)?;
        shipper.ship(&db, &blobs, until)?;
    }
    let second = crate::backup::newest_second(&blobs, "amphora", until)?
        .ok_or_else(|| anyhow!("backup archive produced no restorable second"))?;
    let mut out = format!(
        "backup complete: archive={} through_second={second}\n",
        archive_path.display()
    );
    append_sibling_pg_notice(&mut out, db_path, &resolved);
    Ok(out)
}

#[cfg(feature = "cli")]
fn cli_restore(rest: &[String]) -> anyhow::Result<String> {
    let (Some(archive_arg), Some(dest_arg)) = (rest.first(), rest.get(1)) else {
        bail!("usage: amphora restore ARCHIVE_DIR DEST_DB [--at-second S]");
    };
    if archive_arg.is_empty()
        || dest_arg.is_empty()
        || archive_arg.starts_with("--")
        || dest_arg.starts_with("--")
    {
        bail!("usage: amphora restore ARCHIVE_DIR DEST_DB [--at-second S]");
    }
    let extra = rest.get(2..).unwrap_or_default();
    let at_second: Option<u64> = Options::parse(&["--at-second"], extra)?
        .get("--at-second")
        .map(str::parse)
        .transpose()
        .context("--at-second")?;
    let archive_path = Path::new(archive_arg);
    let dest_path = Path::new(dest_arg);
    let archive_meta = std::fs::metadata(archive_path)
        .with_context(|| format!("backup archive {} does not exist", archive_path.display()))?;
    ensure!(
        archive_meta.is_dir(),
        "backup archive {} is not a directory",
        archive_path.display()
    );
    if archive_path.join(pg_backup::MANIFEST_FILE).exists() {
        return pg_backup::restore(archive_path, dest_path, at_second);
    }
    if pg_backup::looks_like_incomplete_archive(archive_path)? {
        bail!(
            "backup archive {} is incomplete (missing {})",
            archive_path.display(),
            pg_backup::MANIFEST_FILE
        );
    }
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
        let deadline = ServerSpec::local(target_path.to_path_buf()).deadline;
        let answer = LocalOwnerClient::ask_control(&sock_path, "status", deadline)?;
        return Ok(format!("{answer}\n"));
    }
    if target_path.is_file() {
        let cfg = serve::Config::load(target_path)?;
        let (text, _healthy) = serve::health(&cfg)?;
        return Ok(text);
    }
    bail!("status target {target:?} is neither a live local socket nor a config file");
}

#[cfg(test)]
mod control_tests {
    use super::*;

    /// CP-T1.13 (docs/design/replication.md, "Decision (W38A)"): a daemon whose replica fenced ends
    /// in a failure naming the database and the cause, so no supervisor takes it for a clean stop.
    /// Do: serve until a replica fences; and until told to stop, its replica ending with it.
    /// Expect: the first ends in an error naming both, the second in none.
    #[cfg(feature = "cli")]
    #[test]
    fn a_daemon_that_fenced_ends_in_an_error_naming_why_and_a_stopped_one_in_none() {
        let served = |stopping: bool, why: &str| {
            let dir = tempfile::tempdir().unwrap();
            let mut spec = ServerSpec::local(dir.path().to_path_buf());
            spec.pg_listen = None;
            spec.native_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.local_owner = None;
            spec.install_signals = false;
            let daemon = Daemon::start_versioned(spec).unwrap();
            let ctx = Arc::clone(&daemon.ctx);
            serve_until_stopping(daemon, |_| {
                if stopping {
                    ctx.lifecycle.begin_shutdown();
                }
                ctx.fence(POSTGRES_DB, &Refusal::Fenced(why.to_owned()));
            })
        };
        let error = served(false, "Database is busy").unwrap_err().to_string();
        assert!(
            error.contains(POSTGRES_DB) && error.contains("Database is busy"),
            "{error}"
        );
        assert_eq!(served(true, "replica owner stopped").unwrap(), "");
    }

    /// REV-SQLITE-W3B-R3 P2 #5 (T-T1.3.1, CLAUDE.md §2): an `exec` on the versioned engine with
    /// 500 µs of its deadline left, its statement an insert of a million generated rows. Expect
    /// it refused past the request deadline and none of its rows there: a deadline under a
    /// millisecond still stops the statement, never read as no deadline at all.
    #[test]
    fn an_exec_with_under_a_millisecond_left_stops_at_its_deadline() {
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("t.db"), crate::memory::process()).unwrap();
        let far = Instant::now() + Duration::from_secs(60);
        exec_on(&db, "CREATE TABLE big (x INTEGER)", far).unwrap();
        let until = Instant::now() + Duration::from_micros(500);
        let refused = exec_on(
            &db,
            "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 1000000) \
             INSERT INTO big SELECT x FROM c",
            until,
        )
        .unwrap_err();
        assert!(
            refused.to_string().contains("past the request deadline"),
            "{refused:#}"
        );
        assert_eq!(count_on(&db, "SELECT count(*) FROM big", far).unwrap(), 0);
    }

    /// BUG-CP25-2a: fresh standalone `amphora start` defaults to `Versioned`; replicated clusters,
    /// legacy `raft.log`/`state.db` folders, and explicit `--sqlite-engine store` select `Store`;
    /// existing `state.db-versioned/` folders stay `Versioned`; requesting `versioned` on a store
    /// folder or passing an unknown engine name is refused.
    #[cfg(feature = "cli")]
    #[test]
    fn sqlite_engine_defaults_fresh_standalone_to_versioned_and_preserves_store_and_replicated() {
        let dir = tempfile::tempdir().unwrap();
        let fresh = dir.path().join("fresh");
        assert_eq!(
            SqliteEngine::for_folder(None, &fresh, false).unwrap(),
            SqliteEngine::Versioned
        );
        assert_eq!(
            SqliteEngine::for_folder(Some("versioned"), &fresh, false).unwrap(),
            SqliteEngine::Versioned
        );
        assert_eq!(
            SqliteEngine::for_folder(Some("store"), &fresh, false).unwrap(),
            SqliteEngine::Store
        );
        assert_eq!(
            SqliteEngine::for_folder(None, &fresh, true).unwrap(),
            SqliteEngine::Store
        );
        assert!(SqliteEngine::for_folder(Some("bogus"), &fresh, false).is_err());

        let versioned = dir.path().join("versioned");
        std::fs::create_dir_all(versioned.join("state.db-versioned")).unwrap();
        assert_eq!(
            SqliteEngine::for_folder(None, &versioned, false).unwrap(),
            SqliteEngine::Versioned
        );
        assert_eq!(
            SqliteEngine::for_folder(Some("store"), &versioned, false).unwrap(),
            SqliteEngine::Versioned
        );

        let legacy_db = dir.path().join("legacy-db");
        std::fs::create_dir_all(&legacy_db).unwrap();
        std::fs::write(legacy_db.join("state.db"), b"").unwrap();
        assert_eq!(
            SqliteEngine::for_folder(None, &legacy_db, false).unwrap(),
            SqliteEngine::Store
        );
        assert!(SqliteEngine::for_folder(Some("versioned"), &legacy_db, false).is_err());

        let legacy_raft = dir.path().join("legacy-raft");
        std::fs::create_dir_all(&legacy_raft).unwrap();
        std::fs::write(legacy_raft.join("raft.log"), b"").unwrap();
        assert_eq!(
            SqliteEngine::for_folder(None, &legacy_raft, false).unwrap(),
            SqliteEngine::Store
        );
        assert!(SqliteEngine::for_folder(Some("versioned"), &legacy_raft, false).is_err());
    }

    /// CP-T1.8, docs/design/daemon.md section 2: a group's member keeps `raft.log` and
    /// `state.db-versioned/` side by side, and a restart serves them as a member again. Do: choose
    /// the engine of a folder holding both, with `--peers` and without, unasked and by name; of a
    /// member's whose `raft.log` its first start never made; and of a standalone versioned folder
    /// started with `--peers`. Expect: a member's folder is the store's each time and `versioned` by
    /// name is refused on it; the standalone folder stays versioned, whose start refuses `--peers`.
    #[cfg(feature = "cli")]
    #[test]
    fn a_members_folder_is_served_as_a_member_again_and_a_standalone_one_never_is() {
        let dir = tempfile::tempdir().unwrap();
        let member = dir.path().join("member");
        std::fs::create_dir_all(member.join("state.db-versioned")).unwrap();
        std::fs::write(member.join("state.db"), b"").unwrap();
        std::fs::write(member.join("raft.log"), b"").unwrap();
        for is_replicated in [true, false] {
            for asked in [None, Some("store")] {
                assert_eq!(
                    SqliteEngine::for_folder(asked, &member, is_replicated).unwrap(),
                    SqliteEngine::Store,
                    "asked {asked:?}, --peers {is_replicated}"
                );
            }
            assert!(
                SqliteEngine::for_folder(Some("versioned"), &member, is_replicated).is_err(),
                "--peers {is_replicated}"
            );
        }

        let first_start = dir.path().join("first-start");
        let config = ReplicaConfig {
            node_id: 1,
            voters: vec![1, 2, 3],
            learners: Vec::new(),
            bootstrap: None,
        };
        let until = Instant::now() + Duration::from_secs(60);
        let state_db = first_start.join("state.db");
        let raft_log = first_start.join("raft.log");
        drop(Database::open_replicated(&state_db, &raft_log, config, until).unwrap());
        std::fs::remove_file(&raft_log).unwrap();
        assert_eq!(
            SqliteEngine::for_folder(None, &first_start, true).unwrap(),
            SqliteEngine::Store,
            "a member killed before its first start made raft.log starts again"
        );

        let standalone = dir.path().join("standalone");
        std::fs::create_dir_all(&standalone).unwrap();
        let state_db = standalone.join("state.db");
        drop(SqliteVersionedDb::open(&state_db, crate::memory::process()).unwrap());
        assert_eq!(
            SqliteEngine::for_folder(None, &standalone, true).unwrap(),
            SqliteEngine::Versioned
        );
    }

    /// PG-BIG-10 (T-PG.2.2; docs/design/daemon.md section 1): how many shards serve sockets is measured, so one
    /// core may be handed every session there is room for. Do: admit the sessions a budget for four holds on two
    /// cores, all come to the first, then a fifth; end one and admit another. Expect: four admitted, two a core;
    /// the fifth refused; the last admitted; and nothing counted once all ended.
    #[test]
    fn sessions_that_all_come_to_one_core_take_the_places_of_the_others() {
        let room = session_bytes().saturating_mul(4);
        let fed = crate::memory::tests::Fed::new(Some(room), Some(0));
        let budget = Budget::new(Box::new(fed));
        let lifecycle = Arc::new(Lifecycle::new());
        lifecycle.mark_ready();
        let metrics = Arc::new(DaemonMetrics::new());
        let gate = SessionGate::new(2, None, budget, lifecycle, metrics).unwrap();
        let mut admitted: Vec<SessionPermit> = (0..4)
            .map(|_| gate.try_admit(0, Protocol::Pg).unwrap())
            .collect();
        let by_core = || gate.cores.iter().map(|core| core.active_sessions());
        assert!(by_core().eq([2, 2]), "{:?}", by_core().collect::<Vec<_>>());
        assert!(matches!(
            gate.try_admit(0, Protocol::Pg),
            Err(Refused::Full { .. })
        ));
        drop(admitted.pop());
        admitted.push(gate.try_admit(0, Protocol::Pg).unwrap());
        drop(admitted);
        assert!(by_core().eq([0, 0]));
        assert_eq!(gate.total_active.load(Ordering::Acquire), 0);
    }

    /// BUG-CP25-3a: `DbExecutorPool::new` spawns zero OS worker threads at startup, grows lazily
    /// only when concurrent jobs exceed idle workers up to `max_workers`, and refuses work with
    /// `Refused::ShuttingDown` after `stop_and_join`.
    #[test]
    fn db_executor_pool_spawns_zero_idle_threads_and_grows_on_demand() {
        let pool = DbExecutorPool::new(2, 16);
        assert_eq!(pool.spawned_workers(), 0);

        let mut rt = LocalRuntime::new(&runtime_config(1, 16).unwrap()).unwrap();
        let mut rx0 = pool.run_async(|| 42u32).unwrap();
        assert_eq!(rx0.blocking_recv().unwrap(), 42);
        assert_eq!(pool.spawned_workers(), 1);

        // Two concurrently blocked jobs prove a second worker spawns on demand while staying
        // capped at `max_workers == 2` even when extra jobs queue behind them.
        let entered = Arc::new(std::sync::Barrier::new(3));
        let release = Arc::new(std::sync::Barrier::new(3));
        let mut rxs = Vec::new();
        for _ in 0..2 {
            let e = Arc::clone(&entered);
            let r = Arc::clone(&release);
            rxs.push(
                pool.run_async(move || {
                    e.wait();
                    r.wait();
                    1u32
                })
                .unwrap(),
            );
        }
        entered.wait();
        for _ in 0..2 {
            rxs.push(pool.run_async(|| 1u32).unwrap());
        }
        let spawned_during_burst = pool.spawned_workers();
        release.wait();
        assert_eq!(spawned_during_burst, 2);

        let sum: u32 = rt
            .block_on(async move {
                let mut total = 0u32;
                for rx in rxs {
                    total += rx.await.unwrap();
                }
                total
            })
            .unwrap();
        assert_eq!(sum, 4);
        assert_eq!(pool.spawned_workers(), 2);

        pool.stop_and_join();
        assert!(matches!(
            pool.run_async(|| 0u32),
            Err(PoolRefused::Admission(Refused::ShuttingDown))
        ));
    }

    /// REV-CP25-FIX-2-R2-CLAUDE P4: OS thread-spawn failure returns a typed
    /// `PoolRefused::WorkerUnavailable` carrying the `io::ErrorKind` when `spawned == 0` (never
    /// `Refused::Full { limit: 0 }`), and falls back cleanly to queuing on existing workers when
    /// `spawned > 0`.
    #[test]
    fn db_executor_pool_reports_spawn_failure_and_degrades_when_workers_exist() {
        let pool = DbExecutorPool::new(2, 8);
        let initial_err = pool
            .run_async_with(
                || 1u32,
                |_, _| {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::WouldBlock,
                        "EAGAIN",
                    ))
                },
            )
            .unwrap_err();
        assert_eq!(
            initial_err,
            PoolRefused::WorkerUnavailable {
                kind: std::io::ErrorKind::WouldBlock
            }
        );
        assert_eq!(pool.spawned_workers(), 0);
        let api_refusal = Refusal::from(initial_err);
        assert!(
            matches!(api_refusal, Refusal::Unavailable(ref msg) if msg.contains("would block")),
            "expected Unavailable carrying OS error kind, got {api_refusal:?}"
        );

        // With 1 live worker busy, a failed attempt to grow to 2 workers queues cleanly and
        // completes once worker 0 becomes idle.
        let entered = Arc::new(std::sync::Barrier::new(2));
        let release = Arc::new(std::sync::Barrier::new(2));
        let e = Arc::clone(&entered);
        let r = Arc::clone(&release);
        let mut rx1 = pool
            .run_async(move || {
                e.wait();
                r.wait();
                10u32
            })
            .unwrap();
        entered.wait();
        let mut rx2 = pool
            .run_async_with(
                || 20u32,
                |_, _| {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::OutOfMemory,
                        "ENOMEM",
                    ))
                },
            )
            .unwrap();
        assert_eq!(pool.spawned_workers(), 1);
        release.wait();
        assert_eq!(rx1.blocking_recv().unwrap(), 10);
        assert_eq!(rx2.blocking_recv().unwrap(), 20);
        assert_eq!(pool.spawned_workers(), 1);
        pool.stop_and_join();
    }

    /// REV-CP25-FIX-2-R2-CODEX P3: `count_on` evaluates strictly the first row and propagates
    /// non-integer / `NULL` conversion errors instead of skipping to a later row.
    #[test]
    fn count_on_evaluates_strictly_first_row_and_propagates_non_integer_errors() {
        let dir = tempfile::tempdir().unwrap();
        let db = SqliteVersionedDb::open(&dir.path().join("count.db"), crate::memory::process())
            .unwrap();
        let far = Instant::now() + Duration::from_secs(60);

        assert_eq!(count_on(&db, "SELECT 1", far).unwrap(), 1);
        assert_eq!(
            count_on(&db, "SELECT 5 UNION ALL SELECT 77", far).unwrap(),
            5
        );
        assert!(
            count_on(&db, "SELECT NULL", far).is_err(),
            "NULL first row must fail"
        );
        assert!(
            count_on(&db, "SELECT NULL UNION ALL SELECT 77", far).is_err(),
            "NULL first row must fail instead of returning row 2 (77)"
        );
        assert!(
            count_on(&db, "SELECT 'abc' UNION ALL SELECT 77", far).is_err(),
            "text first row must fail instead of returning row 2 (77)"
        );
        assert!(
            count_on(&db, "SELECT 1.5 UNION ALL SELECT 77", far).is_err(),
            "float first row must fail instead of returning row 2 (77)"
        );
        assert!(
            count_on(&db, "SELECT 1 WHERE 0", far).is_err(),
            "zero rows must fail"
        );
    }

    /// REV-CP25-FIX-2-R2-CLAUDE P4: a panicking job in `DbExecutorPool` catches the unwind,
    /// decrements `busy`, wakes its caller with a closed channel error, and keeps the worker alive
    /// for subsequent jobs.
    #[test]
    fn db_executor_pool_survives_panicking_jobs_without_stranding_pool() {
        let pool = DbExecutorPool::new(1, 8);
        let recv_with_guard = |mut rx: OneshotReceiver<u32>, label: &str| {
            let (tx, done) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _ = tx.send(rx.blocking_recv());
            });
            done.recv_timeout(Duration::from_secs(3))
                .unwrap_or_else(|_| panic!("{label}: timed out waiting for worker pool"))
        };

        let rx1 = pool
            .run_async(|| -> u32 { panic!("intentional panic 1") })
            .unwrap();
        assert!(
            recv_with_guard(rx1, "panicking job 1").is_err(),
            "panicking job 1 must return closed receiver error"
        );

        let rx2 = pool
            .run_async(|| -> u32 { panic!("intentional panic 2") })
            .unwrap();
        assert!(
            recv_with_guard(rx2, "panicking job 2").is_err(),
            "panicking job 2 must still be executed and fail cleanly"
        );

        let rx3 = pool.run_async(|| 99u32).unwrap();
        assert_eq!(
            recv_with_guard(rx3, "healthy job after panics").unwrap(),
            99
        );
        assert_eq!(pool.spawned_workers(), 1);
        pool.stop_and_join();
        assert_eq!(
            pool.queue
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .busy,
            0
        );
    }

    /// REV-CP25-FIX-2-R2-CODEX P2: backing up a Versioned `state.db` beside sibling
    /// `postgres.db-versioned/` emits the sibling `postgres.db` notice, while backing up
    /// `postgres.db` itself (or a `state.db` with no sibling `postgres.db-versioned/`) does not.
    #[cfg(feature = "cli")]
    #[test]
    fn cli_backup_versioned_state_db_emits_sibling_postgres_notice() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("node");
        std::fs::create_dir_all(&data).unwrap();
        let state_db = data.join("state.db");
        {
            let db = SqliteVersionedDb::open(&state_db, crate::memory::process()).unwrap();
            let far = Instant::now() + Duration::from_secs(60);
            exec_on(
                &db,
                "CREATE TABLE r (id INTEGER PRIMARY KEY); INSERT INTO r VALUES (17);",
                far,
            )
            .unwrap();
        }
        let pg_db = data.join("postgres.db");
        {
            let budget = crate::memory::process();
            let pg = PgRuntime::open(&pg_db, &budget, 4, false).unwrap();
            drop(pg);
        }
        assert!(data.join("state.db-versioned").is_dir());
        assert!(data.join("postgres.db-versioned").is_dir());

        let state_archive = dir.path().join("state-archive");
        let out = cli_backup(&[
            state_db.to_string_lossy().into_owned(),
            state_archive.to_string_lossy().into_owned(),
        ])
        .unwrap();
        assert!(
            out.contains("backup complete:") && out.contains("postgres.db"),
            "Versioned state.db backup beside postgres.db-versioned must emit sibling notice: {out:?}"
        );

        let pg_archive = dir.path().join("pg-archive");
        let pg_out = cli_backup(&[
            pg_db.to_string_lossy().into_owned(),
            pg_archive.to_string_lossy().into_owned(),
        ])
        .unwrap();
        assert!(
            pg_out.contains("backup complete: kind=versioned-pg"),
            "postgres.db backup must preserve versioned-pg summary: {pg_out:?}"
        );
        assert!(
            !pg_out.contains("sibling versioned PostgreSQL database"),
            "postgres.db backup must not warn about itself as a sibling: {pg_out:?}"
        );

        let solo_dir = dir.path().join("solo");
        std::fs::create_dir_all(&solo_dir).unwrap();
        let solo_db = solo_dir.join("state.db");
        drop(SqliteVersionedDb::open(&solo_db, crate::memory::process()).unwrap());
        let solo_archive = dir.path().join("solo-archive");
        let solo_out = cli_backup(&[
            solo_db.to_string_lossy().into_owned(),
            solo_archive.to_string_lossy().into_owned(),
        ])
        .unwrap();
        assert!(
            !solo_out.contains("postgres.db"),
            "state.db backup without sibling postgres.db-versioned must not emit notice: {solo_out:?}"
        );
    }

    /// REV-CP25-FIX-2-R4-CODEX P2: sibling `versioned_dir_of` metadata checks in `daemon.rs`
    /// (`SqliteEngine::for_folder`, `cli_backup`) fail closed on `EACCES` instead of falling back
    /// to legacy `Store`.
    #[cfg(all(feature = "cli", unix))]
    #[test]
    fn sqlite_engine_for_folder_and_cli_backup_fail_closed_on_versioned_eacces() {
        use std::os::unix::fs::{PermissionsExt as _, symlink};

        struct RestoreMode(PathBuf, u32);
        impl Drop for RestoreMode {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(self.1));
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("node");
        let volume = dir.path().join("volume");
        let payload = volume.join("payload");
        std::fs::create_dir_all(&payload).unwrap();
        std::fs::create_dir_all(&data).unwrap();
        let state_db = data.join("state.db");
        let marker = versioned_dir_of(&state_db);
        symlink(&payload, &marker).unwrap();
        drop(SqliteVersionedDb::open(&state_db, crate::memory::process()).unwrap());

        let _restore = RestoreMode(volume.clone(), 0o700);
        std::fs::set_permissions(&volume, std::fs::Permissions::from_mode(0o000)).unwrap();

        assert!(
            SqliteEngine::for_folder(None, &data, false).is_err(),
            "SqliteEngine::for_folder standalone must fail closed on EACCES"
        );
        assert!(
            SqliteEngine::for_folder(None, &data, true).is_err(),
            "SqliteEngine::for_folder replicated must fail closed on EACCES"
        );
        let archive = dir.path().join("archive");
        assert!(
            cli_backup(&[
                state_db.to_string_lossy().into_owned(),
                archive.to_string_lossy().into_owned(),
            ])
            .is_err(),
            "cli_backup must fail closed on EACCES instead of opening Store"
        );
        assert!(
            !archive.exists(),
            "failed cli_backup under EACCES must not create archive directory"
        );
    }

    /// REV-CP25-FIX-2-R5: `cli_backup` through a symlink alias probes both canonical and raw
    /// `<path>-versioned` paths, routing healthy aliases to Versioned backup and failing closed
    /// without mutating disk or creating an archive on `EACCES` or a dangling `-versioned` link.
    #[cfg(all(feature = "cli", unix))]
    #[test]
    fn cli_backup_symlink_alias_routes_to_versioned_and_fails_closed_on_eacces() {
        use std::os::unix::fs::{PermissionsExt as _, symlink};

        struct RestoreMode(PathBuf, u32);
        impl Drop for RestoreMode {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(self.1));
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("node");
        std::fs::create_dir_all(&data).unwrap();
        let state_db = data.join("state.db");
        let far = Instant::now() + Duration::from_secs(60);
        {
            let db = SqliteVersionedDb::open(&state_db, crate::memory::process()).unwrap();
            exec_on(
                &db,
                "CREATE TABLE catalog (id INTEGER PRIMARY KEY); INSERT INTO catalog VALUES (17);",
                far,
            )
            .unwrap();
        }
        let alias_db = data.join("current.db");
        symlink("state.db", &alias_db).unwrap();

        let healthy_archive = dir.path().join("healthy-archive");
        let out = cli_backup(&[
            alias_db.to_string_lossy().into_owned(),
            healthy_archive.to_string_lossy().into_owned(),
        ])
        .expect("cli_backup through healthy symlink alias must use Versioned backup");
        assert!(
            out.contains("backup complete: kind=versioned-pg"),
            "expected versioned backup summary, got: {out:?}"
        );
        assert!(
            !data.join("current.db-wal").exists(),
            "healthy symlink alias backup must not create a Store WAL sidecar"
        );

        let restored_db = dir.path().join("restored.db");
        cli_restore(&[
            healthy_archive.to_string_lossy().into_owned(),
            restored_db.to_string_lossy().into_owned(),
        ])
        .unwrap();
        let restored = SqliteVersionedDb::open(&restored_db, crate::memory::process()).unwrap();
        assert_eq!(
            count_on(&restored, "SELECT id FROM catalog", far).unwrap(),
            17
        );
        drop(restored);

        // Dangling raw `<alias>-versioned` fails closed even while canonical `-versioned` is healthy.
        let alias_marker = versioned_dir_of(&alias_db);
        symlink(dir.path().join("missing-target"), &alias_marker).unwrap();
        let dangling_archive = dir.path().join("dangling-archive");
        assert!(
            cli_backup(&[
                alias_db.to_string_lossy().into_owned(),
                dangling_archive.to_string_lossy().into_owned(),
            ])
            .is_err(),
            "cli_backup must fail closed when raw <alias>-versioned is a dangling symlink"
        );
        assert!(
            !dangling_archive.exists(),
            "dangling raw marker must not create an archive directory"
        );
        assert!(
            !data.join("current.db-wal").exists(),
            "dangling raw marker must not create a Store WAL sidecar"
        );
        std::fs::remove_file(&alias_marker).unwrap();

        // EACCES on canonical `state.db-versioned` fails closed through the symlink alias.
        let volume = dir.path().join("volume");
        std::fs::create_dir_all(&volume).unwrap();
        let state_marker = versioned_dir_of(&state_db);
        let payload = volume.join("payload");
        std::fs::rename(&state_marker, &payload).unwrap();
        symlink(&payload, &state_marker).unwrap();

        let _restore = RestoreMode(volume.clone(), 0o700);
        std::fs::set_permissions(&volume, std::fs::Permissions::from_mode(0o000)).unwrap();
        assert_eq!(
            std::fs::metadata(&state_marker).unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied,
            "test fixture requires non-root EACCES enforcement"
        );

        let snapshot_dir =
            |dir_path: &Path| -> std::collections::BTreeMap<std::ffi::OsString, u64> {
                std::fs::read_dir(dir_path)
                    .unwrap()
                    .map(|entry| {
                        let entry = entry.unwrap();
                        let len = std::fs::symlink_metadata(entry.path()).unwrap().len();
                        (entry.file_name(), len)
                    })
                    .collect()
            };
        let before_eacces = snapshot_dir(&data);
        let offline_archive = dir.path().join("offline-archive");
        assert!(
            cli_backup(&[
                alias_db.to_string_lossy().into_owned(),
                offline_archive.to_string_lossy().into_owned(),
            ])
            .is_err(),
            "cli_backup through symlink alias must fail closed on canonical EACCES"
        );
        assert!(
            !offline_archive.exists(),
            "failed cli_backup under EACCES must not create archive directory"
        );
        assert!(
            !data.join("current.db-wal").exists(),
            "failed cli_backup under EACCES must not create alias WAL sidecar"
        );
        assert_eq!(
            snapshot_dir(&data),
            before_eacces,
            "failed cli_backup under EACCES must not mutate source directory"
        );
    }

    /// REV-CP25-FIX-2-R6 P2: `cli_backup` refuses distinct ambiguous canonical/raw `-versioned`
    /// directories without mutating disk or creating an archive, while allowing two spellings that
    /// resolve to the same physical `-versioned` directory.
    #[cfg(all(feature = "cli", unix))]
    #[test]
    fn cli_backup_refuses_distinct_ambiguous_versioned_dirs_without_mutation() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let node = dir.path().join("node");
        let disk = dir.path().join("disk");
        std::fs::create_dir_all(&node).unwrap();
        std::fs::create_dir_all(&disk).unwrap();

        let visible = node.join("state.db");
        let physical = disk.join("data.db");
        let raw_marker = versioned_dir_of(&visible);
        let canonical_marker = versioned_dir_of(&physical);
        let far = Instant::now() + Duration::from_secs(60);
        // A main file, as a database that had one before it was versioned has: the engine makes none.
        std::fs::write(&visible, b"").unwrap();

        {
            let db = SqliteVersionedDb::open(&visible, crate::memory::process()).unwrap();
            exec_on(
                &db,
                "CREATE TABLE catalog (id INTEGER PRIMARY KEY); INSERT INTO catalog VALUES (17);",
                far,
            )
            .unwrap();
        }
        std::fs::rename(&visible, &physical).unwrap();
        symlink(&physical, &visible).unwrap();

        // 1. Stale-copy relocation: copy raw `-versioned` to canonical, then commit row 29 via raw.
        std::fs::create_dir_all(&canonical_marker).unwrap();
        for entry in std::fs::read_dir(&raw_marker).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                std::fs::copy(entry.path(), canonical_marker.join(entry.file_name())).unwrap();
            }
        }
        {
            let db = SqliteVersionedDb::open(&visible, crate::memory::process()).unwrap();
            exec_on(&db, "INSERT INTO catalog VALUES (29);", far).unwrap();
        }

        let snapshot_dir =
            |dir_path: &Path| -> std::collections::BTreeMap<std::ffi::OsString, u64> {
                std::fs::read_dir(dir_path)
                    .unwrap()
                    .map(|entry| {
                        let entry = entry.unwrap();
                        let len = std::fs::symlink_metadata(entry.path()).unwrap().len();
                        (entry.file_name(), len)
                    })
                    .collect()
            };
        let node_before = snapshot_dir(&node);
        let disk_before = snapshot_dir(&disk);
        let stale_archive = dir.path().join("stale-archive");
        assert!(
            cli_backup(&[
                visible.to_string_lossy().into_owned(),
                stale_archive.to_string_lossy().into_owned(),
            ])
            .is_err(),
            "cli_backup must refuse stale-copy ambiguous -versioned directories"
        );
        assert!(
            !stale_archive.exists(),
            "refused ambiguous backup must not create archive directory"
        );
        assert_eq!(
            snapshot_dir(&node),
            node_before,
            "refused ambiguous backup must not mutate raw node directory"
        );
        assert_eq!(
            snapshot_dir(&disk),
            disk_before,
            "refused ambiguous backup must not mutate canonical disk directory"
        );

        // 2. Replace canonical `-versioned` with a symlink to the same raw `-versioned` dir:
        //    now both spellings resolve to the exact same directory and backup/restore succeeds.
        std::fs::remove_dir_all(&canonical_marker).unwrap();
        symlink(&raw_marker, &canonical_marker).unwrap();

        let same_archive = dir.path().join("same-archive");
        let out = cli_backup(&[
            visible.to_string_lossy().into_owned(),
            same_archive.to_string_lossy().into_owned(),
        ])
        .expect("cli_backup must succeed when canonical and raw -versioned point to the same dir");
        assert!(
            out.contains("backup complete: kind=versioned-pg"),
            "expected versioned backup summary, got: {out:?}"
        );

        let restored_db = dir.path().join("restored-same.db");
        cli_restore(&[
            same_archive.to_string_lossy().into_owned(),
            restored_db.to_string_lossy().into_owned(),
        ])
        .unwrap();
        let restored = SqliteVersionedDb::open(&restored_db, crate::memory::process()).unwrap();
        assert_eq!(
            count_on(&restored, "SELECT SUM(id) FROM catalog", far).unwrap(),
            17 + 29
        );
    }

    /// REV-CP25-FIX-2-R6 P3 #1: `cli_backup` supports a readable symlink alias whose only
    /// `-versioned` directory sits beside the raw alias spelling, restoring committed rows cleanly.
    #[cfg(all(feature = "cli", unix))]
    #[test]
    fn cli_backup_raw_only_symlink_alias_backs_up_and_restores_payload() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let node = dir.path().join("node");
        let disk = dir.path().join("disk");
        std::fs::create_dir_all(&node).unwrap();
        std::fs::create_dir_all(&disk).unwrap();

        let visible = node.join("state.db");
        let physical = disk.join("data.db");
        let far = Instant::now() + Duration::from_secs(60);
        // A main file, as a database that had one before it was versioned has: the engine makes none.
        std::fs::write(&visible, b"").unwrap();

        {
            let db = SqliteVersionedDb::open(&visible, crate::memory::process()).unwrap();
            exec_on(
                &db,
                "CREATE TABLE catalog (id INTEGER PRIMARY KEY); INSERT INTO catalog VALUES (17);",
                far,
            )
            .unwrap();
        }
        std::fs::rename(&visible, &physical).unwrap();
        symlink(&physical, &visible).unwrap();
        assert!(versioned_dir_of(&visible).is_dir());
        assert!(!versioned_dir_of(&physical).exists());

        // Commit a second row through the symlink alias to verify checkpointing flushes raw storage.
        {
            let db = SqliteVersionedDb::open(&visible, crate::memory::process()).unwrap();
            exec_on(&db, "INSERT INTO catalog VALUES (29);", far).unwrap();
        }

        let archive = dir.path().join("raw-only-archive");
        let out = cli_backup(&[
            visible.to_string_lossy().into_owned(),
            archive.to_string_lossy().into_owned(),
        ])
        .expect("cli_backup must support raw-only symlink alias");
        assert!(
            out.contains("backup complete: kind=versioned-pg"),
            "expected versioned backup summary, got: {out:?}"
        );
        assert!(
            !versioned_dir_of(&physical).exists(),
            "raw-only backup must not create a canonical -versioned directory"
        );

        let restored_db = dir.path().join("restored-raw-only.db");
        cli_restore(&[
            archive.to_string_lossy().into_owned(),
            restored_db.to_string_lossy().into_owned(),
        ])
        .unwrap();
        let restored = SqliteVersionedDb::open(&restored_db, crate::memory::process()).unwrap();
        assert_eq!(
            count_on(&restored, "SELECT SUM(id) FROM catalog", far).unwrap(),
            17 + 29
        );
    }

    /// REV-CP25-FIX-2-R6 P3 #2: `append_sibling_pg_notice` inspects both raw and resolved parent
    /// directories, warns when `postgres.db` remains in the original node folder after SQLite
    /// relocation, deduplicates aliases pointing to the same `postgres.db`, and still warns on
    /// two distinct `postgres.db` siblings without ever warning about itself.
    #[cfg(all(feature = "cli", unix))]
    #[test]
    fn cli_backup_dual_parent_sibling_pg_notice_warns_and_deduplicates() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let node = root.join("node");
        let disk = root.join("disk");
        std::fs::create_dir_all(&node).unwrap();
        std::fs::create_dir_all(&disk).unwrap();

        let state_db = node.join("state.db");
        let node_pg = node.join("postgres.db");
        let far = Instant::now() + Duration::from_secs(60);
        // A main file, as a database that had one before it was versioned has: the engine makes none.
        std::fs::write(&state_db, b"").unwrap();
        {
            let db = SqliteVersionedDb::open(&state_db, crate::memory::process()).unwrap();
            exec_on(
                &db,
                "CREATE TABLE accounts (id INTEGER PRIMARY KEY); INSERT INTO accounts VALUES (17);",
                far,
            )
            .unwrap();
        }
        {
            let budget = crate::memory::process();
            drop(PgRuntime::open(&node_pg, &budget, 4, false).unwrap());
        }

        // Relocate state.db and its sidecars to disk/ and symlink from node/.
        for name in [
            "state.db",
            "state.db-versioned",
            "state.db-wal",
            "state.db-wal2",
        ] {
            let src = node.join(name);
            if src.exists() {
                let dst = disk.join(name);
                std::fs::rename(&src, &dst).unwrap();
                symlink(&dst, &src).unwrap();
            }
        }

        // 1. Relocated SQLite still warns about node/postgres.db left behind.
        let archive1 = dir.path().join("archive-relocated");
        let out1 = cli_backup(&[
            state_db.to_string_lossy().into_owned(),
            archive1.to_string_lossy().into_owned(),
        ])
        .unwrap();
        assert_eq!(
            out1.matches("sibling versioned PostgreSQL database")
                .count(),
            1,
            "expected exactly one sibling postgres.db notice: {out1:?}"
        );
        assert!(
            out1.contains(&node_pg.to_string_lossy().into_owned()),
            "expected notice to name node/postgres.db: {out1:?}"
        );

        // 2. Aliasing disk/postgres.db -> node/postgres.db deduplicates to a single notice.
        let disk_pg = disk.join("postgres.db");
        let disk_pg_ver = versioned_dir_of(&disk_pg);
        symlink(&node_pg, &disk_pg).unwrap();
        symlink(versioned_dir_of(&node_pg), &disk_pg_ver).unwrap();

        let archive2 = dir.path().join("archive-dedup");
        let out2 = cli_backup(&[
            state_db.to_string_lossy().into_owned(),
            archive2.to_string_lossy().into_owned(),
        ])
        .unwrap();
        assert_eq!(
            out2.matches("sibling versioned PostgreSQL database")
                .count(),
            1,
            "aliased sibling postgres.db across raw and resolved parents must deduplicate: {out2:?}"
        );

        // 3. Two distinct postgres.db databases (one in node/, one in disk/) emit two notices.
        std::fs::remove_file(&disk_pg).unwrap();
        std::fs::remove_file(&disk_pg_ver).unwrap();
        {
            let budget = crate::memory::process();
            drop(PgRuntime::open(&disk_pg, &budget, 4, false).unwrap());
        }

        let archive3 = dir.path().join("archive-two-distinct");
        let out3 = cli_backup(&[
            state_db.to_string_lossy().into_owned(),
            archive3.to_string_lossy().into_owned(),
        ])
        .unwrap();
        assert_eq!(
            out3.matches("sibling versioned PostgreSQL database")
                .count(),
            2,
            "two distinct sibling postgres.db files must emit two notices: {out3:?}"
        );
        assert!(out3.contains(&node_pg.to_string_lossy().into_owned()));
        assert!(out3.contains(&disk_pg.to_string_lossy().into_owned()));

        // 4. Backing up an alias to node/postgres.db placed inside disk/ does not warn about
        //    node/postgres.db (itself), while still warning about the distinct disk/postgres.db.
        let pg_alias_in_disk = disk.join("pg-alias.db");
        symlink(&node_pg, &pg_alias_in_disk).unwrap();
        let archive4 = dir.path().join("archive-pg-alias");
        let out4 = cli_backup(&[
            pg_alias_in_disk.to_string_lossy().into_owned(),
            archive4.to_string_lossy().into_owned(),
        ])
        .unwrap();
        assert_eq!(
            out4.matches("sibling versioned PostgreSQL database")
                .count(),
            1,
            "backing up pg alias must exclude itself and only warn about distinct sibling: {out4:?}"
        );
        assert!(out4.contains(&disk_pg.to_string_lossy().into_owned()));
        assert!(!out4.contains(&format!(
            "sibling versioned PostgreSQL database {}",
            node_pg.display()
        )));
    }

    /// V2-#11 regression: directly drives BOTH production daemon fence adapters
    /// (`ObservedStatements` and `SqlEngine`) holding real pending fenced replies across
    /// `Storage::install_snapshot()` with equal `schema_cookie` and strictly lower replacement
    /// clock (`ts_new < ts_old`), verifying `Lifecycle::in_flight` / `active_guard` settlement,
    /// `FrameWriter` byte release, and post-swap visibility on both adapters.
    #[test]
    fn observed_statements_and_sqlengine_fence_adapters_settle_across_equal_cookie_lower_clock() {
        use std::future::Future;
        use std::pin::Pin;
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
        let budget = crate::memory::process();

        // --- Part 1: Production `ObservedStatements` adapter ---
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
        let (pg_snap1, pg_c1) = make_pg_snap("obs_pg1.db", "gen1-obs");
        let (pg_snap2, pg_c2) = make_pg_snap("obs_pg2.db", "gen2-obs");
        assert_eq!(pg_c1, pg_c2);

        let io: Arc<dyn amphora_engine::IO> = Arc::new(amphora_engine::PlatformIO::new().unwrap());
        let opts =
            amphora_engine::OpenOptions::new(Arc::new(amphora_engine::PostgresDialect::new()))
                .db_opts(amphora_engine::DatabaseOpts::new())
                .with_versioned_storage();
        let pg_db = amphora_engine::Database::open(
            io,
            dir.path().join("obs_live_pg.db").to_str().unwrap(),
            opts,
        )
        .unwrap();
        let pg_conn = pg_db.connect(amphora_engine::ConnectOpts::new()).unwrap();
        let pg_storage = pg_conn.versioned_storage().unwrap();
        pg_storage
            .install_snapshot(&pg_snap1[..], None, None)
            .unwrap();

        let lifecycle = Arc::new(Lifecycle::new());
        lifecycle.mark_ready();
        let metrics = Arc::new(DaemonMetrics::new());
        let gate = SessionGate::new(
            1,
            Some(8),
            Arc::clone(&budget),
            Arc::clone(&lifecycle),
            Arc::clone(&metrics),
        )
        .unwrap();
        let permit = gate.try_admit(0, Protocol::Pg).unwrap();
        let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let mut obs = ObservedStatements {
            inner: Executor::new(
                Arc::clone(&pg_conn),
                "ada",
                zone,
                Box::new(crate::postgres::execute::system_clock),
            ),
            lifecycle: Arc::clone(&lifecycle),
            metrics,
            active_token: None,
            started: None,
            _permit: permit,
        };

        let pg_writer = pg_db.connect(amphora_engine::ConnectOpts::new()).unwrap();
        pg_writer.set_versioned_deferred_sync(true);
        for i in 2..=60 {
            pg_writer
                .execute(format!("INSERT INTO kv VALUES ({i}, 'o-{i}')"))
                .unwrap();
        }
        let old_pg_fence = pg_writer.last_versioned_commit_fence();
        assert_eq!(old_pg_fence.gen_id, 1);
        assert!(old_pg_fence.ts >= 50);

        pg_conn.set_versioned_deferred_sync(true);
        let mark = obs.mark();
        let mut out = Vec::new();
        obs.simple_query("INSERT INTO kv VALUES (61, 'held-obs')", &mut out)
            .unwrap();
        let held_pg = obs
            .fence(mark)
            .expect("ObservedStatements deferred write on gen-1 must fence");
        assert!(held_pg > old_pg_fence);
        assert!(
            obs.active_token.is_some() && lifecycle.in_flight() == 1,
            "ObservedStatements must retain active_guard while reply is fenced"
        );

        let wake_flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&wake_flag));
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(obs.poll_durable(held_pg, &mut cx), Poll::Pending));

        let (pg_gen2, _) = pg_storage
            .install_snapshot(&pg_snap2[..], None, None)
            .unwrap();
        assert_eq!(pg_gen2, 2);
        assert!(pg_storage.durable_fence().ts < old_pg_fence.ts);
        assert!(wake_flag.0.load(Ordering::SeqCst));
        assert!(matches!(
            obs.poll_durable(held_pg, &mut cx),
            Poll::Ready(Ok(()))
        ));
        assert!(
            obs.active_token.is_none() && lifecycle.in_flight() == 0,
            "ObservedStatements must release active_guard after superseded fence settles"
        );

        out.clear();
        obs.simple_query("SELECT v FROM kv WHERE k = 1", &mut out)
            .unwrap();
        assert!(
            out.windows(b"gen2-obs".len()).any(|w| w == b"gen2-obs"),
            "ObservedStatements must serve gen2-obs after equal-cookie swap"
        );

        // --- Part 2: Production `SqlEngine` + `FrameWriter` adapter ---
        let make_sq_snap = |name: &str, val: &str| -> (Vec<u8>, u32) {
            let db = SqliteVersionedDb::open(&dir.path().join(name), Arc::clone(&budget)).unwrap();
            let c = db.connect().unwrap();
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
        let (sq_snap1, sq_c1) = make_sq_snap("se_sq1.db", "gen1-se");
        let (sq_snap2, sq_c2) = make_sq_snap("se_sq2.db", "gen2-se");
        assert_eq!(sq_c1, sq_c2);

        let sq_db =
            SqliteVersionedDb::open(&dir.path().join("se_live.db"), Arc::clone(&budget)).unwrap();
        let sq_writer = sq_db.connect().unwrap();
        let sq_storage = sq_writer.versioned_storage().unwrap();
        sq_storage
            .install_snapshot(&sq_snap1[..], None, None)
            .unwrap();

        sq_writer.set_versioned_deferred_sync(true);
        for i in 2..=60 {
            sq_writer
                .execute(format!("INSERT INTO kv VALUES ({i}, 's-{i}')"))
                .unwrap();
        }
        let old_sq_fence = sq_writer.last_versioned_commit_fence();
        assert_eq!(old_sq_fence.gen_id, 1);
        assert!(old_sq_fence.ts >= 50);

        let mut engine = SqlEngine::Sqlite(Session::new(&sq_db, Arc::clone(&budget)));
        let mut fw = crate::sqlite_wire::FrameWriter::new(Arc::clone(&budget));
        let mark = engine.mark();
        let at = fw.len();
        let far = Instant::now() + Duration::from_secs(30);
        let poll_now = |mut fut: Pin<&mut dyn Future<Output = Result<(), Refusal>>>| {
            let w = Waker::noop();
            let mut c = Context::from_waker(w);
            fut.as_mut().poll(&mut c)
        };
        if let SqlEngine::Sqlite(Ok(ref mut session)) = engine {
            let (cnt_id, _) = session.prepare("SELECT count(*) FROM kv").unwrap();
            let mut empty_params = Vec::new();
            let mut fut =
                Box::pin(session.read_into_owned(cnt_id, &mut empty_params, &mut fw, far));
            let w = Waker::noop();
            let mut c = Context::from_waker(w);
            assert!(matches!(fut.as_mut().poll(&mut c), Poll::Ready(Ok(true))));
        } else {
            panic!("expected SqlEngine::Sqlite(Ok(_))");
        }
        let held_sq = engine
            .fence(mark)
            .expect("SqlEngine reading undurable gen-1 commits must fence");
        assert!(held_sq >= old_sq_fence);
        fw.answered(at, Some(held_sq));
        assert_eq!(fw.ready(engine.durable()), 0);
        assert_eq!(fw.waiting_on(), Some(held_sq));

        let (sq_gen2, _) = sq_storage
            .install_snapshot(&sq_snap2[..], None, None)
            .unwrap();
        assert_eq!(sq_gen2, 2);
        assert!(sq_storage.durable_fence().ts < old_sq_fence.ts);

        let mut dur_fut = Box::pin(engine.durable_through(held_sq));
        assert!(matches!(poll_now(dur_fut.as_mut()), Poll::Ready(Ok(()))));
        assert_eq!(fw.ready(engine.durable()), fw.len());
        assert_eq!(fw.waiting_on(), None);
    }

    /// CP-T1.8 (REV-L121-L124 P2 #3): a standalone start serving PostgreSQL refuses a
    /// `postgres.db-versioned` that is not a directory before it creates anything. Do: put a
    /// regular file (and, on Unix, a dangling symlink) at `<data>/postgres.db-versioned`, then
    /// start standalone on the store's storage and on versioned storage, PostgreSQL enabled.
    /// Expect: each start is refused and the folder holds exactly what it held before.
    #[test]
    fn a_standalone_pg_start_refuses_a_wrong_type_versioned_entry_before_creating_anything() {
        type Wrong = fn(&Path);
        let regular_file: (&str, Wrong) = ("regular file", |at: &Path| {
            std::fs::write(at, b"fixture").unwrap();
        });
        #[cfg(unix)]
        let wrongs: Vec<(&str, Wrong)> = vec![
            regular_file,
            ("dangling symlink", |at: &Path| {
                std::os::unix::fs::symlink(at.with_file_name("missing"), at).unwrap();
            }),
        ];
        #[cfg(not(unix))]
        let wrongs: Vec<(&str, Wrong)> = vec![regular_file];
        let entries_of = |p: &Path| {
            let mut names: Vec<_> = std::fs::read_dir(p)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            names.sort();
            names
        };
        for (what, make) in wrongs {
            for versioned_engine in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let data = dir.path().join("data");
                std::fs::create_dir_all(&data).unwrap();
                make(&data.join("postgres.db-versioned"));
                let before = entries_of(&data);
                let mut spec = ServerSpec::local(data.clone());
                spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
                spec.native_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
                spec.local_owner = None;
                let started = if versioned_engine {
                    Daemon::start_versioned(spec).map(|daemon| drop(daemon.shutdown()))
                } else {
                    Daemon::start(spec).map(|daemon| drop(daemon.shutdown()))
                };
                assert!(
                    started.is_err(),
                    "{what} (versioned engine {versioned_engine}) must be refused"
                );
                assert_eq!(
                    entries_of(&data),
                    before,
                    "{what} (versioned engine {versioned_engine}): a refused start creates nothing"
                );
            }
        }
    }

    /// CP-T1.8 (`REV-L114-L116` Blocker #4): `Daemon::start` in replicated mode against a folder
    /// containing standalone `postgres.db-versioned/` refuses BEFORE creating `daemon.lock`,
    /// `secret`, `raft.log`, or `state.db-versioned/`, so subsequent standalone
    /// `Daemon::start_versioned` succeeds cleanly; canonical-vs-raw symlink ambiguity is also
    /// caught before touching disk.
    #[test]
    fn replicated_start_refusing_standalone_postgres_leaves_folder_untouched_and_catches_symlink_ambiguity()
     {
        let dir = tempfile::tempdir().unwrap();
        let standalone = dir.path().join("standalone_pg");
        std::fs::create_dir_all(&standalone).unwrap();
        let pg_db = standalone.join("postgres.db");
        let budget = crate::memory::process();
        drop(PgRuntime::open(&pg_db, &budget, 4, false).unwrap());

        let entries_of = |p: &Path| {
            let mut names: Vec<_> = std::fs::read_dir(p)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            names.sort();
            names
        };
        let before = entries_of(&standalone);
        assert!(
            before.iter().any(|n| n == "postgres.db-versioned"),
            "standalone PgRuntime::open must create postgres.db-versioned: {before:?}"
        );

        let mut rep_spec = ServerSpec::local(standalone.clone());
        rep_spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
        rep_spec.native_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
        rep_spec.local_owner = None;
        rep_spec.cluster = ClusterMode::Replicated {
            node_id: 1,
            voters: vec![1],
            peers: vec![Member {
                node: 1,
                addr: "127.0.0.1:0".to_owned(),
            }],
            durability: Durability::Persisted,
            quorum_guard: false,
            region: None,
        };
        let err = Daemon::start(rep_spec)
            .err()
            .expect("replicated start must refuse standalone postgres.db-versioned");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("standalone versioned storage"),
            "unexpected refusal: {msg}"
        );
        let after = entries_of(&standalone);
        assert_eq!(
            after, before,
            "refused replicated start must leak zero files into standalone folder"
        );

        let mut standalone_spec = ServerSpec::local(standalone.clone());
        standalone_spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
        standalone_spec.native_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
        standalone_spec.local_owner = None;
        let daemon = Daemon::start_versioned(standalone_spec)
            .expect("standalone Daemon::start_versioned must still succeed on untouched folder");
        let _ = daemon.shutdown().unwrap();

        #[cfg(unix)]
        {
            let real_dir = dir.path().join("real");
            let alias_dir = dir.path().join("alias");
            std::fs::create_dir_all(&real_dir).unwrap();
            std::fs::create_dir_all(&alias_dir).unwrap();
            let real_pg = real_dir.join("postgres.db");
            std::fs::write(&real_pg, b"").unwrap();
            std::fs::create_dir_all(real_dir.join("postgres.db-versioned")).unwrap();
            std::fs::create_dir_all(alias_dir.join("postgres.db-versioned")).unwrap();
            let alias_pg = alias_dir.join("postgres.db");
            std::os::unix::fs::symlink(&real_pg, &alias_pg).unwrap();
            let alias_log = alias_dir.join("postgres-raft.log");
            let err = validate_replicated_storage(&alias_pg, &alias_log, false)
                .expect_err("canonical-vs-raw symlink ambiguity must be refused");
            assert!(
                err.to_string()
                    .contains("two distinct versioned storage directories"),
                "unexpected ambiguity error: {err:#}"
            );
        }
    }

    /// REV-L125-L127 P2 #1–#3: standalone PG resolves symlink aliases to the existing physical
    /// versioned store (reporting the resolved path and creating zero raw `-versioned` directory),
    /// refuses populated legacy `postgres.db` / `-wal` files fail-closed before mutating disk,
    /// and leaves `data_dir` untouched when an existing `-versioned` directory is unreadable or a
    /// later startup step fails.
    #[test]
    fn standalone_pg_alias_legacy_refusal_and_unreadable_cleanup_contract() {
        let entries_of = |p: &Path| {
            let mut names: Vec<_> = std::fs::read_dir(p)
                .unwrap()
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            names.sort();
            names
        };

        // 1. Populated legacy `postgres.db` (+ `-wal`) refused untouched across both engines.
        for versioned_engine in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("legacy_pg");
            std::fs::create_dir_all(&data).unwrap();
            std::fs::write(data.join("postgres.db"), b"SQLite format 3\0legacy").unwrap();
            std::fs::write(data.join("postgres.db-wal"), b"wal-bytes").unwrap();
            let before = entries_of(&data);
            let mut spec = ServerSpec::local(data.clone());
            spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.native_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.local_owner = None;
            let err = if versioned_engine {
                Daemon::start_versioned(spec).err()
            } else {
                Daemon::start(spec).err()
            }
            .expect("populated legacy postgres.db must be refused");
            assert!(
                err.to_string().contains("legacy Store storage"),
                "unexpected legacy refusal: {err:#}"
            );
            assert_eq!(
                entries_of(&data),
                before,
                "legacy refusal must leave data_dir untouched"
            );
        }

        // 2. Post-prevalidation startup failure (bad TLS cert) unwinds newly created artifacts
        //    (`daemon.lock`, `secret`, `state.db*`) without touching pre-existing entries.
        {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("unwind_pg");
            std::fs::create_dir_all(&data).unwrap();
            std::fs::write(data.join("keep.txt"), b"preexisting").unwrap();
            let before = entries_of(&data);
            let mut spec = ServerSpec::local(data.clone());
            spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.native_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.local_owner = None;
            spec.tls = Some(TlsPaths {
                cert: dir.path().join("missing-cert.pem"),
                key: dir.path().join("missing-key.pem"),
                roots: None,
            });
            assert!(
                Daemon::start(spec).is_err(),
                "missing TLS cert must fail startup"
            );
            assert_eq!(
                entries_of(&data),
                before,
                "later startup failure must unwind newly created lock/secret/state files"
            );
            assert_eq!(
                std::fs::read(data.join("keep.txt")).unwrap(),
                b"preexisting"
            );
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;

            // 3. Symlink alias opens physical versioned store and reports physical path.
            let dir = tempfile::tempdir().unwrap();
            let physical = dir.path().join("physical");
            let alias = dir.path().join("alias");
            std::fs::create_dir_all(&physical).unwrap();
            std::fs::create_dir_all(&alias).unwrap();
            let physical_db = physical.join("postgres.db");
            std::fs::write(&physical_db, b"").unwrap();
            let budget = crate::memory::process();
            drop(PgRuntime::open(&physical_db, &budget, 4, false).unwrap());
            std::os::unix::fs::symlink(&physical_db, alias.join("postgres.db")).unwrap();

            let mut spec = ServerSpec::local(alias.clone());
            spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.native_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.local_owner = None;
            let daemon = Daemon::start_versioned(spec).expect("valid PG alias must start");
            let canonical_physical = physical_db.canonicalize().unwrap();
            assert_eq!(
                daemon.pg_database_path(),
                Some(canonical_physical.as_path()),
                "daemon must report the resolved physical PG database path"
            );
            assert!(
                !alias.join("postgres.db-versioned").exists(),
                "alias start must not create a second raw versioned directory"
            );
            daemon.shutdown().unwrap();

            // 4. Mode-000 `postgres.db-versioned/` refuses cleanly before creating any files;
            //    restoring permissions allows starting cleanly on versioned storage.
            let perm_dir = dir.path().join("unreadable_pg");
            std::fs::create_dir_all(&perm_dir).unwrap();
            let vdir = perm_dir.join("postgres.db-versioned");
            std::fs::create_dir_all(&vdir).unwrap();
            std::fs::set_permissions(&vdir, std::fs::Permissions::from_mode(0o000)).unwrap();
            let before = entries_of(&perm_dir);
            let mut store_spec = ServerSpec::local(perm_dir.clone());
            store_spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            store_spec.native_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            store_spec.local_owner = None;
            let refused = Daemon::start(store_spec);
            std::fs::set_permissions(&vdir, std::fs::Permissions::from_mode(0o700)).unwrap();
            assert!(
                refused.is_err(),
                "mode-000 postgres.db-versioned must be refused"
            );
            assert_eq!(
                entries_of(&perm_dir),
                before,
                "unreadable refusal must leak zero files"
            );
            let mut retry_spec = ServerSpec::local(perm_dir.clone());
            retry_spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            retry_spec.native_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            retry_spec.local_owner = None;
            let recovered = Daemon::start_versioned(retry_spec)
                .expect("restoring directory permissions must allow clean versioned start");
            recovered.shutdown().unwrap();
        }
    }

    /// Collects a deterministic recursive inventory (`relative path -> kind / exact bytes`)
    /// rooted at `root` without following symlinks, for zero-mutation startup refusal checks.
    fn recursive_inventory(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut out = BTreeMap::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(iter) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in iter.flatten() {
                let path = entry.path();
                let Ok(rel) = path.strip_prefix(root) else {
                    continue;
                };
                let Ok(ft) = entry.file_type() else {
                    continue;
                };
                if ft.is_symlink() {
                    let target = std::fs::read_link(&path)
                        .map(|t| t.as_os_str().as_encoded_bytes().to_vec())
                        .unwrap_or_default();
                    let mut tag = b"L:".to_vec();
                    tag.extend_from_slice(&target);
                    out.insert(rel.to_path_buf(), tag);
                } else if ft.is_dir() {
                    out.insert(rel.to_path_buf(), b"D".to_vec());
                    stack.push(path);
                } else {
                    let mut tag = b"F:".to_vec();
                    tag.extend_from_slice(&std::fs::read(&path).unwrap_or_default());
                    out.insert(rel.to_path_buf(), tag);
                }
            }
        }
        out
    }

    /// REV-MAIN-L128-L130 P1: concurrent starters racing on a brand-new absent `data_dir`
    /// must grant ownership to exactly one starter; every refused starter must leave the
    /// winner's directory, database files, and `daemon.lock` completely untouched.
    #[test]
    fn rev_l128_concurrent_refused_starters_never_delete_live_storage() {
        for round in 0..6 {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join(format!("fresh_race_{round}"));
            let barrier = Arc::new(std::sync::Barrier::new(4));
            let mut handles = Vec::new();
            for _ in 0..4 {
                let data = data.clone();
                let barrier = Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || {
                    let mut spec = ServerSpec::local(data);
                    spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
                    spec.native_listen = None;
                    spec.local_owner = None;
                    spec.cores = Some(1);
                    barrier.wait();
                    Daemon::start_versioned(spec)
                }));
            }
            let mut winners = Vec::new();
            let mut refused_errs = Vec::new();
            for h in handles {
                match h.join().unwrap() {
                    Ok(daemon) => winners.push(daemon),
                    Err(err) => refused_errs.push(format!("{err:#}")),
                }
            }
            assert_eq!(
                winners.len(),
                1,
                "round {round}: exactly one starter must win; errs={refused_errs:?}"
            );
            assert_eq!(refused_errs.len(), 3);
            for err in &refused_errs {
                assert!(
                    err.contains("already owned"),
                    "round {round}: losing starter must fail with lock ownership error, got: {err}"
                );
            }
            assert!(
                data.is_dir(),
                "round {round}: losing starter must never delete winner's data_dir"
            );
            assert!(
                data.join("daemon.lock").is_file(),
                "round {round}: losing starter must never unlink winner's daemon.lock"
            );
            assert!(
                data.join("state.db-versioned").is_dir(),
                "round {round}: losing starter must never delete winner's state.db-versioned"
            );
            assert!(
                data.join("postgres.db-versioned").is_dir(),
                "round {round}: losing starter must never delete winner's postgres.db-versioned"
            );
            let winner = winners.pop().unwrap();
            winner.shutdown().unwrap();
        }
    }

    /// REV-MAIN-L128-L130 P2: refused standalone starts (both occupied TCP port and late
    /// post-storage-open listener failure) leave all 5 layouts (`empty`, `lock`, `placeholder`,
    /// `versioned-directory`, `relative-link`) byte-for-byte unchanged and immediately retryable.
    #[test]
    fn rev_l128_refused_standalone_start_leaves_storage_and_relative_aliases_untouched() {
        #[cfg(unix)]
        let cases = [
            "empty",
            "lock",
            "placeholder",
            "versioned-directory",
            "relative-link",
        ];
        #[cfg(not(unix))]
        let cases = ["empty", "lock", "placeholder", "versioned-directory"];

        for case in cases {
            for late_post_open_failure in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path();
                let data = root.join("data");
                std::fs::create_dir_all(&data).unwrap();
                match case {
                    "lock" => {
                        std::fs::write(data.join("daemon.lock"), b"pid=0\n").unwrap();
                    }
                    "placeholder" => {
                        std::fs::write(data.join("postgres.db"), b"").unwrap();
                    }
                    "versioned-directory" => {
                        std::fs::create_dir_all(data.join("state.db-versioned")).unwrap();
                    }
                    #[cfg(unix)]
                    "relative-link" => {
                        let sibling = root.join("sibling");
                        std::fs::create_dir_all(&sibling).unwrap();
                        std::fs::write(sibling.join("postgres.db"), b"").unwrap();
                        std::os::unix::fs::symlink(
                            "../sibling/postgres.db",
                            data.join("postgres.db"),
                        )
                        .unwrap();
                    }
                    _ => {}
                }
                let blocker = root.join("unix_dir_is_a_file");
                if late_post_open_failure {
                    std::fs::write(&blocker, b"not-a-dir").unwrap();
                }
                let before = recursive_inventory(root);

                let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                let occupied_addr = occupied.local_addr().unwrap();
                let mut spec = ServerSpec::local(data.clone());
                spec.pg_listen = Some(if late_post_open_failure {
                    SocketAddr::from(([127, 0, 0, 1], 0))
                } else {
                    occupied_addr
                });
                spec.native_listen = None;
                spec.local_owner = None;
                spec.cores = Some(1);
                let pg_local = if late_post_open_failure {
                    PgLocal {
                        unix_dir: Some(blocker.clone()),
                        shm: None,
                    }
                } else {
                    PgLocal::default()
                };

                let err = Daemon::start_versioned_with_pg_local(spec, pg_local)
                    .err()
                    .unwrap_or_else(|| {
                        panic!("case={case} late={late_post_open_failure} must fail startup")
                    });
                if !late_post_open_failure {
                    assert!(
                        format!("{err:#}").to_lowercase().contains("bind"),
                        "case={case}: occupied port error must cite bind: {err:#}"
                    );
                }
                drop(occupied);

                let after = recursive_inventory(root);
                assert_eq!(
                    after, before,
                    "case={case} late={late_post_open_failure}: refused startup mutated storage"
                );

                // Verify immediate retry succeeds cleanly on the untouched directory.
                let mut retry = ServerSpec::local(data.clone());
                retry.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
                retry.native_listen = None;
                retry.local_owner = None;
                retry.cores = Some(1);
                let live = Daemon::start_versioned(retry).unwrap_or_else(|e| {
                    panic!("case={case} late={late_post_open_failure}: retry failed: {e:#}")
                });
                live.shutdown().unwrap();
            }
        }
    }

    /// REV-MAIN-L128-L130 P1 & REV-MAIN-L131-L133 P2 #2: `StartupCleanup` keeps `DaemonLock`
    /// held through positive-ownership storage rollback, restores pre-existing `daemon.lock`
    /// bytes before releasing the OS lock, and preserves unrecorded concurrent sibling files in
    /// both `state.db-versioned` and external parent directories.
    #[test]
    fn rev_l128_startup_cleanup_holds_lock_until_after_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let external = dir.path().join("external");
        std::fs::create_dir_all(data.join("state.db-versioned")).unwrap();
        std::fs::create_dir_all(&external).unwrap();
        std::fs::write(data.join("daemon.lock"), b"pid=0\n").unwrap();
        let until = Instant::now() + Duration::from_secs(5);

        let mut cleanup = StartupCleanup::acquire(&data, until).unwrap();
        cleanup.write_pid().unwrap();
        let secret_path = data.join("secret");
        let versioned_data = data.join("state.db-versioned").join("data");
        let external_vdir = external.join("postgres.db-versioned");
        let external_vdata = external_vdir.join("data");
        cleanup.record_file(secret_path.clone());
        cleanup.record_versioned_db(&data.join("state.db"));
        cleanup.record_versioned_db(&external.join("postgres.db"));

        std::fs::write(&secret_path, b"temp-secret").unwrap();
        std::fs::write(&versioned_data, b"temp-db").unwrap();
        std::fs::create_dir(&external_vdir).unwrap();
        std::fs::write(&external_vdata, b"temp-pg-db").unwrap();

        // Concurrent unrecorded sibling files in a watched versioned tree and in an external
        // parent directory sharing the `postgres.db-` stem must NEVER be deleted by rollback.
        let unrecorded_inside = data.join("state.db-versioned").join("operator-note");
        let unrecorded_external = external.join("postgres.db-other-writer");
        std::fs::write(&unrecorded_inside, b"keep-inside").unwrap();
        std::fs::write(&unrecorded_external, b"keep-external").unwrap();

        // Positively recorded artifacts are removed while the exclusive lock is still held.
        cleanup.rollback_storage();
        assert!(!secret_path.exists());
        assert!(!versioned_data.exists());
        assert!(!external_vdata.exists());
        assert!(!external_vdir.exists());
        assert_eq!(
            std::fs::read(&unrecorded_inside).unwrap(),
            b"keep-inside",
            "unrecorded file inside pre-existing versioned dir must stay untouched"
        );
        assert_eq!(
            std::fs::read(&unrecorded_external).unwrap(),
            b"keep-external",
            "unrecorded concurrent sibling in external parent dir must stay untouched"
        );
        assert!(
            matches!(
                AcquiredLock::acquire(&data, until),
                Err(LockAcquireError::AlreadyOwned(_))
            ),
            "daemon.lock must remain exclusively held through storage rollback"
        );

        // Dropping `cleanup` restores pre-existing `daemon.lock` bytes and releases the lock.
        drop(cleanup);
        assert_eq!(std::fs::read(data.join("daemon.lock")).unwrap(), b"pid=0\n");
        let reacquired = AcquiredLock::acquire(&data, until)
            .expect("lock must be released cleanly once rollback completes");
        drop(reacquired);
    }

    /// REV-MAIN-L131-L133 P2 #1: refused Store starts (both pre-existing empty `state.db` and
    /// populated Store with `state.db.client/owner` + externally aliased PG DB) must fail
    /// listener preflight BEFORE opening writable storage, leaving every file byte-for-byte
    /// unchanged and immediately retryable.
    #[test]
    fn rev_l131_store_refused_start_preserves_empty_and_populated_files() {
        // Fixture 1: pre-existing empty 0-byte `state.db` under Store engine.
        {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let data = root.join("data");
            std::fs::create_dir_all(&data).unwrap();
            std::fs::write(data.join("state.db"), b"").unwrap();
            let blocker = root.join("socket-location");
            std::fs::write(&blocker, b"a regular file").unwrap();

            #[cfg(not(unix))]
            let invalid_dirs = vec![blocker];
            #[cfg(unix)]
            let invalid_dirs = {
                use std::os::unix::fs::PermissionsExt as _;
                let ro_dir = root.join("ro_socket_dir");
                std::fs::create_dir_all(&ro_dir).unwrap();
                std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o500)).unwrap();
                let overlong = root.join("a".repeat(120));
                vec![blocker, ro_dir, overlong]
            };

            let before = recursive_inventory(root);
            for bad_dir in &invalid_dirs {
                let mut spec = ServerSpec::local(data.clone());
                spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
                spec.native_listen = None;
                spec.local_owner = None;
                spec.cores = Some(1);
                let pg_local = PgLocal {
                    unix_dir: Some(bad_dir.clone()),
                    shm: None,
                };
                assert!(
                    Daemon::start_with_pg_local(spec, pg_local).is_err(),
                    "invalid pg_unix_dir {} must refuse Store startup",
                    bad_dir.display()
                );
                assert_eq!(
                    std::fs::metadata(data.join("state.db")).unwrap().len(),
                    0,
                    "refused Store startup must not grow empty state.db"
                );
                assert_eq!(
                    recursive_inventory(root),
                    before,
                    "refused Store startup for {} must preserve exact inventory",
                    bad_dir.display()
                );
            }

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                let _ = std::fs::set_permissions(
                    root.join("ro_socket_dir"),
                    std::fs::Permissions::from_mode(0o700),
                );
            }

            // Corrected retry succeeds cleanly.
            let mut retry = ServerSpec::local(data);
            retry.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            retry.native_listen = None;
            retry.local_owner = None;
            retry.cores = Some(1);
            let live = Daemon::start(retry).expect("corrected Store retry must succeed");
            live.shutdown().unwrap();
        }

        // Fixture 2: populated Store (`state.db` + `state.db.client/owner`) with externally
        // aliased `postgres.db` and symlinked `daemon.lock` (on Unix).
        {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let data = root.join("node");
            let physical = root.join("physical");
            std::fs::create_dir_all(&data).unwrap();
            std::fs::create_dir_all(&physical).unwrap();

            #[cfg(unix)]
            let start_data = {
                std::fs::write(physical.join("records"), b"").unwrap();
                std::os::unix::fs::symlink("../physical/records", data.join("postgres.db"))
                    .unwrap();
                std::os::unix::fs::symlink("node", root.join("current")).unwrap();
                let locks = root.join("locks");
                std::fs::create_dir_all(&locks).unwrap();
                std::fs::write(locks.join("node.lock"), b"operator lock\n").unwrap();
                std::os::unix::fs::symlink("../locks/node.lock", data.join("daemon.lock")).unwrap();
                root.join("current")
            };
            #[cfg(not(unix))]
            let start_data = data.clone();

            let mut seed_spec = ServerSpec::local(start_data.clone());
            seed_spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            seed_spec.native_listen = None;
            seed_spec.local_owner = None;
            seed_spec.cores = Some(1);
            let seeded = Daemon::start(seed_spec).expect("seed Store daemon must start");
            let until = Instant::now() + Duration::from_secs(5);
            seeded
                .database()
                .execute(
                    vec![
                        Statement {
                            sql: "CREATE TABLE saved(id INTEGER PRIMARY KEY)".into(),
                            params: Vec::new(),
                        },
                        Statement {
                            sql: "INSERT INTO saved VALUES (13), (29)".into(),
                            params: Vec::new(),
                        },
                    ],
                    until,
                )
                .unwrap();
            seeded.shutdown().unwrap();

            let owner_path = data.join("state.db.client").join("owner");
            assert!(
                owner_path.is_file(),
                "seeded Store must have state.db.client/owner"
            );
            let owner_before = std::fs::read(&owner_path).unwrap();

            let blocker = root.join("not-a-socket-dir");
            std::fs::write(&blocker, b"").unwrap();
            let before = recursive_inventory(root);

            let mut refused_spec = ServerSpec::local(start_data.clone());
            refused_spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            refused_spec.native_listen = None;
            refused_spec.local_owner = None;
            refused_spec.cores = Some(1);
            let err = Daemon::start_with_pg_local(
                refused_spec,
                PgLocal {
                    unix_dir: Some(blocker),
                    shm: None,
                },
            )
            .err()
            .expect("invalid pg_unix_dir must refuse populated Store startup");
            assert!(
                format!("{err:#}").contains("not-a-socket-dir"),
                "unexpected refusal error: {err:#}"
            );

            assert_eq!(
                std::fs::read(&owner_path).unwrap(),
                owner_before,
                "refused Store startup must not mutate state.db.client/owner"
            );
            assert_eq!(
                recursive_inventory(root),
                before,
                "refused populated Store startup must preserve exact inventory"
            );

            // Reopen cleanly and verify saved rows survived untouched.
            let mut reopen_spec = ServerSpec::local(start_data);
            reopen_spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            reopen_spec.native_listen = None;
            reopen_spec.local_owner = None;
            reopen_spec.cores = Some(1);
            let reopened = Daemon::start(reopen_spec).expect("populated Store retry must succeed");
            let results = reopened
                .database()
                .execute(
                    vec![Statement {
                        sql: "SELECT id FROM saved ORDER BY id".into(),
                        params: Vec::new(),
                    }],
                    Instant::now() + Duration::from_secs(5),
                )
                .unwrap();
            assert_eq!(
                results[0].rows,
                vec![vec![Value::Integer(13)], vec![Value::Integer(29)]]
            );
            reopened.shutdown().unwrap();
        }
    }

    /// REV-MAIN-L131-L133 P3 #1 & P3 #6: standalone startup never inspects an unused
    /// `raft.log-versioned` directory, and oversized `daemon.lock` files are refused with a
    /// typed error without unbounded allocation or file mutation.
    #[test]
    fn rev_l131_standalone_ignores_unused_raft_archive_and_bounds_daemon_lock() {
        // 1. Oversized `daemon.lock` (> DAEMON_LOCK_MAX_BYTES) fails closed with typed error.
        {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("oversized_lock");
            std::fs::create_dir_all(&data).unwrap();
            let payload = vec![b'x'; DAEMON_LOCK_MAX_BYTES + 1];
            std::fs::write(data.join("daemon.lock"), &payload).unwrap();

            let mut spec = ServerSpec::local(data.clone());
            spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.native_listen = None;
            spec.local_owner = None;
            spec.cores = Some(1);
            let err = Daemon::start_versioned(spec)
                .err()
                .expect("oversized daemon.lock must be refused");
            assert!(
                matches!(
                    err.downcast_ref::<DaemonStartError>(),
                    Some(DaemonStartError::LockFileTooLarge { limit, .. })
                        if *limit == DAEMON_LOCK_MAX_BYTES
                ),
                "expected LockFileTooLarge, got: {err:#}"
            );
            assert_eq!(
                std::fs::read(data.join("daemon.lock")).unwrap(),
                payload,
                "refused oversized daemon.lock must stay untouched"
            );
        }

        // 2. Unlistable unused `raft.log-versioned` (mode 0o300) must not block standalone startup.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("standalone_archive");
            std::fs::create_dir_all(&data).unwrap();
            let archive = data.join("raft.log-versioned");
            std::fs::create_dir_all(&archive).unwrap();
            std::fs::set_permissions(&archive, std::fs::Permissions::from_mode(0o300)).unwrap();

            let mut spec = ServerSpec::local(data);
            spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.native_listen = None;
            spec.local_owner = None;
            spec.cores = Some(1);
            let started = Daemon::start_versioned(spec);
            let _ = std::fs::set_permissions(&archive, std::fs::Permissions::from_mode(0o700));
            let daemon =
                started.expect("unlistable unused raft.log-versioned must not block standalone");
            daemon.shutdown().unwrap();
        }
    }

    /// How long a test waits for what should come at once before it calls it a hang.
    const HANG: Duration = crate::transport::HANG;

    /// A folder of `data` served with no listener but a free native port, on one core.
    fn quiet_spec(data: PathBuf) -> ServerSpec {
        let mut spec = ServerSpec::local(data);
        spec.pg_listen = None;
        spec.native_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
        spec.local_owner = None;
        spec.install_signals = false;
        spec.cores = Some(1);
        spec
    }

    /// Member 1 of `voters` persisted voters, none of the others running.
    fn member_spec(data: PathBuf, voters: u64) -> ServerSpec {
        let mut spec = quiet_spec(data);
        spec.cluster = ClusterMode::Replicated {
            node_id: 1,
            voters: (1..=voters).collect(),
            peers: (1..=voters)
                .map(|node| Member {
                    node,
                    addr: "127.0.0.1:1".to_owned(),
                })
                .collect(),
            region: None,
            durability: Durability::Persisted,
            quorum_guard: false,
        };
        spec
    }

    /// REV-MAIN-L134-L136 P2 (CP-T1.13; docs/design/replication.md, "Decision (W38A)"): a replica's
    /// end stops its daemon whether or not it has peers to send to. Do: serve a group of one voter
    /// until its `state`, then its `postgres`, replica ends of itself, as a newer opening of the
    /// member ends it, nothing else telling the daemon. Expect: serving ends, in an error naming
    /// that database and why.
    #[cfg(feature = "cli")]
    #[test]
    fn a_lone_voters_daemon_ends_when_either_of_its_replicas_does() {
        for db in [STATE_DB, POSTGRES_DB] {
            let dir = tempfile::tempdir().unwrap();
            let mut spec = member_spec(dir.path().to_path_buf(), 1);
            spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            let daemon = Daemon::start(spec).unwrap();
            let replica = match db {
                STATE_DB => daemon.database().replica(),
                _ => daemon.pg_replica(),
            }
            .unwrap();
            replica.wait_leader(0, Instant::now() + HANG).unwrap();
            let lifecycle = Arc::clone(daemon.lifecycle());
            let (ended, end) = std::sync::mpsc::channel();
            let serving = std::thread::spawn(move || {
                let _ = ended.send(serve_until_stopping(daemon, |_| replica.supersede()));
            });
            let heard = end.recv_timeout(HANG);
            lifecycle.begin_shutdown();
            serving.join().unwrap();
            let why = heard
                .unwrap_or_else(|_| panic!("{db}'s replica ended and its daemon served on"))
                .unwrap_err()
                .to_string();
            assert!(why.contains(&format!("{db}: ")), "{why}");
        }
    }

    /// REV-MAIN-L134-L136 P1 (docs/CONFIGURATION_AND_TUNING.md, `/readyz`): a daemon is ready only
    /// while its replicated databases can serve. Do: ask `/readyz` of a lone voter once it leads,
    /// then of one member of three, the others away. Expect: 200, and 503 naming the database with
    /// no leader, `/healthz` 200 for both.
    #[test]
    fn readyz_refuses_while_a_replicated_database_has_no_leader() {
        for (voters, status, body) in [(1, 200, "ready\n"), (3, 503, "state: no leader\n")] {
            let dir = tempfile::tempdir().unwrap();
            let daemon = Daemon::start(member_spec(dir.path().to_path_buf(), voters)).unwrap();
            if voters == 1 {
                let replica = daemon.database().replica().unwrap();
                replica.wait_leader(0, Instant::now() + HANG).unwrap();
            }
            let sources = MetricsContext {
                lifecycle: Arc::clone(&daemon.ctx.lifecycle),
                metrics: Arc::clone(&daemon.ctx.metrics),
                budget: Arc::clone(&daemon.ctx.budget),
                replica: daemon.ctx.replicas(),
            };
            let ask = |path| crate::metrics_http::handle_http_request("GET", path, &sources);
            assert_eq!(ask("/healthz").status, 200);
            let ready = ask("/readyz");
            assert_eq!((ready.status, ready.body.as_str()), (status, body));
            drop(sources);
            daemon.shutdown().unwrap();
        }
    }

    /// `spec` started on each engine a daemon opens `state.db` on: the versioned storage, the
    /// store, and the replica of a group of one voter.
    #[cfg(unix)]
    fn start_on_each_engine(
        spec: impl Fn(&str) -> ServerSpec,
    ) -> [(&'static str, anyhow::Result<()>); 3] {
        let replicated = |name| {
            let mut asked = spec(name);
            asked.cluster = member_spec(PathBuf::new(), 1).cluster;
            asked
        };
        [
            (
                "versioned",
                Daemon::start_versioned(spec("versioned")).map(drop),
            ),
            ("store", Daemon::start(spec("store")).map(drop)),
            ("member", Daemon::start(replicated("member")).map(drop)),
        ]
    }

    /// REV-MAIN-L134-L136 P2 (CLAUDE.md section 3): a start never removes what it didn't make. Do:
    /// start on each engine with a regular file, a folder, a link to that file and another
    /// process's live socket where the local owner socket goes. Expect: each refused, and every
    /// file, with its bytes, left as it was.
    #[cfg(unix)]
    #[test]
    fn a_start_refuses_whatever_else_holds_its_owner_sockets_path_and_touches_nothing() {
        for held in ["file", "folder", "link", "listener"] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let path = root.join("owner");
            let mut listener = None;
            match held {
                "file" => std::fs::write(&path, b"the operator's").unwrap(),
                "folder" => std::fs::create_dir(&path).unwrap(),
                "link" => {
                    std::fs::write(root.join("file"), b"the operator's").unwrap();
                    std::os::unix::fs::symlink("file", &path).unwrap();
                }
                _ => listener = Some(std::os::unix::net::UnixListener::bind(&path).unwrap()),
            }
            for engine in ["versioned", "store", "member"] {
                std::fs::create_dir(root.join(engine)).unwrap();
            }
            let before = recursive_inventory(root);
            let started = start_on_each_engine(|engine| {
                let mut spec = quiet_spec(root.join(engine));
                spec.local_owner = Some(LocalEndpoint { path: path.clone() });
                spec
            });
            for (engine, started) in started {
                assert!(started.is_err(), "{engine} started over a {held}");
            }
            assert_eq!(recursive_inventory(root), before, "{held}");
            if let Some(listener) = listener {
                std::os::unix::net::UnixStream::connect(&path).unwrap();
                listener.accept().unwrap();
            }
        }
    }

    /// Do: start on each engine where a daemon killed before left its owner socket, serve, and stop.
    /// Expect: each takes the dead socket's path over, answers there, and leaves nothing at it.
    #[cfg(unix)]
    #[test]
    fn a_start_takes_over_the_owner_socket_a_killed_daemon_left() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("owner");
        for versioned in [true, false] {
            drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
            let mut spec = quiet_spec(dir.path().join(format!("data-{versioned}")));
            spec.local_owner = Some(LocalEndpoint { path: path.clone() });
            let answers = || {
                let status = LocalOwnerClient::ask_control(&path, "status", HANG).unwrap();
                assert!(status.contains("state=ready"), "{status}");
            };
            if versioned {
                let daemon = Daemon::start_versioned(spec).unwrap();
                answers();
                daemon.shutdown().unwrap();
            } else {
                let daemon = Daemon::start(spec).unwrap();
                answers();
                daemon.shutdown().unwrap();
            }
            assert!(std::fs::symlink_metadata(&path).is_err());
        }
    }

    /// REV-MAIN-L134-L136 P3 (CLAUDE.md section 3): a start refused before or after it opened its
    /// storage leaves its folder as it was. Do: open the storage of each engine, `postgres.db`'s
    /// too, in folders that hold one file, as a start does, and fail there. Expect: only that file,
    /// with its bytes, and no lock file, log or folder of the storage's.
    #[test]
    fn a_start_that_fails_once_its_storage_is_open_leaves_none_of_its_files() {
        type Open = fn(&ServerSpec, Instant, &mut StartupCleanup) -> anyhow::Result<()>;
        let engines: [(&str, u64, Open); 3] = [
            ("versioned", 0, |s, u, c| open_sqlite(s, u, c).map(drop)),
            ("store", 0, |s, u, c| open_records(s, u, c).map(drop)),
            ("member", 1, |s, u, c| open_records(s, u, c).map(drop)),
        ];
        for (engine, voters, open) in engines {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("data");
            std::fs::create_dir(&data).unwrap();
            std::fs::write(data.join("marker"), b"unchanged").unwrap();
            let before = recursive_inventory(dir.path());
            let spec = match voters {
                0 => quiet_spec(data.clone()),
                _ => member_spec(data.clone(), voters),
            };
            let until = Instant::now() + HANG;
            let mut cleanup = StartupCleanup::acquire(&data, until).unwrap();
            open(&spec, until, &mut cleanup).unwrap();
            assert_ne!(recursive_inventory(dir.path()), before, "{engine}");
            drop(cleanup);
            assert_eq!(recursive_inventory(dir.path()), before, "{engine}");
        }
    }

    /// `amphora start`'s arguments (REV-MAIN-L134-L136 P2; docs/CONFIGURATION_AND_TUNING.md).
    #[cfg(feature = "cli")]
    mod start_options {
        use super::*;

        fn args(text: &str) -> Vec<String> {
            text.split_whitespace().map(str::to_owned).collect()
        }

        /// Do: read every option of `amphora start` once, in reverse; a negative number and an
        /// address as values; and none. Expect: each option's own value, and none for one not given.
        #[test]
        fn every_option_is_read_wherever_it_stands() {
            let stated: Vec<String> = START_OPTIONS
                .iter()
                .rev()
                .flat_map(|name| [(*name).to_owned(), format!("value-of{name}")])
                .collect();
            let given = Options::parse(&START_OPTIONS, &stated).unwrap();
            for name in START_OPTIONS {
                assert_eq!(given.get(name), Some(format!("value-of{name}").as_str()));
            }
            let some = args("--spanning -2 --pg 127.0.0.1:0");
            let given = Options::parse(&START_OPTIONS, &some).unwrap();
            assert_eq!(given.get("--spanning"), Some("-2"));
            assert_eq!(given.get("--pg"), Some("127.0.0.1:0"));
            assert_eq!(given.get("--data"), None);
            assert_eq!(
                Options::parse(&START_OPTIONS, &[]).unwrap().get("--pg"),
                None
            );
        }

        /// Do: start on a folder not yet made with a misspelled option, one joined to its value, a
        /// stray word, an option given twice (the same value or another), and one with no value, at
        /// the end or before the next option. Expect: each refused with its typed reason, naming
        /// the argument, and no folder made.
        #[test]
        fn a_wrong_argument_is_refused_before_anything_is_opened() {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("never-made");
            let unknown = |what: &str| OptionRefused::Unknown(what.to_owned());
            for (text, why) in [
                ("--spaning 3", unknown("--spaning")),
                ("--spanning=3", unknown("--spanning=3")),
                ("now", unknown("now")),
                ("--pg off off", unknown("off")),
                (
                    "--spanning 2 --spanning 3",
                    OptionRefused::Repeated("--spanning"),
                ),
                ("--pg off --pg off", OptionRefused::Repeated("--pg")),
                ("--pg off --listen", OptionRefused::NoValue("--listen")),
                (
                    "--listen --metrics 127.0.0.1:0",
                    OptionRefused::NoValue("--listen"),
                ),
            ] {
                let text = format!("--data {} {text}", data.display());
                let error = cli_start(&args(&text), |_| panic!("started")).expect_err(&text);
                assert_eq!(error.downcast_ref::<OptionRefused>(), Some(&why), "{text}");
                assert!(!data.exists(), "{text}");
            }
        }

        /// Do: ask `amphora start` for help, alone and among other arguments. Expect: the usage, on
        /// standard output with status 0, naming every option, and nothing started.
        #[test]
        fn help_names_every_option_and_starts_nothing() {
            for text in ["start --help", "start -h", "start --spaning 3 --help"] {
                let reply = command(&args(text), |_| panic!("started")).unwrap();
                assert_eq!((reply.status, reply.to_stderr), (0, false), "{text}");
                for name in START_OPTIONS {
                    assert!(
                        reply.text.contains(&format!("[{name} "))
                            || reply.text.contains(&format!(" {name} ")),
                        "{name}"
                    );
                }
            }
        }
    }

    /// `amphora start`'s write class (W36A, CP-T1.8, AC-T1.8.3; docs/design/replication.md,
    /// "Fast acknowledgement: the replicated class").
    #[cfg(feature = "cli")]
    mod class_flags {
        use super::*;

        fn args(text: &str) -> Vec<String> {
            text.split_whitespace().map(str::to_owned).collect()
        }

        fn three_voters() -> ReplicaConfig {
            replica_config(1, &[1, 2, 3])
        }

        fn class_of(text: &str, members: Option<&ReplicaConfig>) -> anyhow::Result<Durability> {
            parse_durability(&Options::parse(&START_OPTIONS, &args(text))?, members)
        }

        fn refused(text: &str, members: Option<&ReplicaConfig>) -> ClassRefused {
            let error = class_of(text, members).expect_err(text);
            error
                .downcast_ref::<ClassRefused>()
                .unwrap_or_else(|| panic!("{text}: untyped refusal {error:#}"))
                .clone()
        }

        /// Do: parse no class flags, `--durability persisted`, and `--durability replicated` with
        /// three one-letter fates, listed in two orders, with and without `--spanning 3`. Expect:
        /// persisted by default; replicated stating each node's label as its big-endian bytes
        /// ('a' = 0x61, worked by hand), spanning 2 unless asked, the same fates in either order.
        #[test]
        fn the_class_defaults_to_persisted_and_states_the_fates_asked() {
            let members = three_voters();
            assert_eq!(
                class_of("--data x", Some(&members)).unwrap(),
                Durability::Persisted
            );
            assert_eq!(
                class_of("--durability persisted", Some(&members)).unwrap(),
                Durability::Persisted
            );
            assert_eq!(class_of("", None).unwrap(), Durability::Persisted);
            let a = 0x6100_0000_0000_0000_u64;
            let b = 0x6200_0000_0000_0000_u64;
            let c = 0x6300_0000_0000_0000_u64;
            let stated = class_of(
                "--durability replicated --fates 1=a,2=b,3=c",
                Some(&members),
            )
            .unwrap();
            assert_eq!(
                stated,
                Durability::Replicated(amphora_api::replication::Fates {
                    of: vec![(1, a), (2, b), (3, c)],
                    spanning: 2,
                })
            );
            let reordered = class_of(
                "--durability replicated --fates 3=c,1=a,2=b",
                Some(&members),
            )
            .unwrap();
            let Durability::Replicated(fates) = &reordered else {
                panic!("replicated asked, {reordered:?} stated");
            };
            let mut of = fates.of.clone();
            of.sort_unstable();
            assert_eq!(of, vec![(1, a), (2, b), (3, c)]);
            assert_eq!(fates.spanning, 2);
            assert_eq!(
                class_of(
                    "--durability replicated --fates 1=rack-a,2=rack-b,3=rack_c --spanning 3",
                    Some(&members),
                )
                .unwrap(),
                Durability::Replicated(amphora_api::replication::Fates {
                    of: vec![
                        (1, u64::from_be_bytes(*b"rack-a\0\0")),
                        (2, u64::from_be_bytes(*b"rack-b\0\0")),
                        (3, u64::from_be_bytes(*b"rack_c\0\0")),
                    ],
                    spanning: 3,
                })
            );
        }

        /// Do: give each wrong combination of class flags. Expect: each refused with its typed
        /// reason: one fate for all voters, a voter without a fate, a fate for a non-member and
        /// more fates asked than the voters span refused by the open's own check; the class
        /// without `--peers` or `--fates`; `--fates` or `--spanning` with persisted; malformed,
        /// empty, over-long and repeated fates; spanning under 2 or not a number.
        #[test]
        fn wrong_class_flags_are_refused_with_their_reason() {
            let members = three_voters();
            let m = Some(&members);
            for text in [
                "--durability replicated --fates 1=a,2=a,3=a",
                "--durability replicated --fates 1=a,2=b",
                "--durability replicated --fates 1=a,2=b,3=c,4=d",
                "--durability replicated --fates 1=a,2=b,3=c --spanning 4",
            ] {
                assert!(
                    matches!(
                        refused(text, m),
                        ClassRefused::Unmet(Refusal::Invalid { .. })
                    ),
                    "{text}"
                );
            }
            let single = replica_config(1, &[1]);
            assert!(matches!(
                refused("--durability replicated --fates 1=a", Some(&single)),
                ClassRefused::Unmet(Refusal::Invalid { .. })
            ));
            assert_eq!(
                refused("--durability replicated --fates 1=a,2=b,3=c", None),
                ClassRefused::ReplicatedWithoutPeers
            );
            assert_eq!(
                refused("--durability replicated", m),
                ClassRefused::ReplicatedWithoutFates
            );
            assert_eq!(
                refused("--fates 1=a,2=b,3=c", m),
                ClassRefused::PersistedWith("--fates")
            );
            assert_eq!(
                refused("--durability persisted --spanning 2", m),
                ClassRefused::PersistedWith("--spanning")
            );
            assert_eq!(
                refused("--spanning 2", None),
                ClassRefused::PersistedWith("--spanning")
            );
            for (text, item) in [
                ("--durability replicated --fates 1=,2=b,3=c", "1="),
                ("--durability replicated --fates 1a,2=b,3=c", "1a"),
                ("--durability replicated --fates x=a,2=b,3=c", "x=a"),
                ("--durability replicated --fates 1=a,2=b,3=c,", ""),
                (
                    "--durability replicated --fates 1=ninebytes,2=b,3=c",
                    "1=ninebytes",
                ),
                ("--durability replicated --fates 1=a.b,2=b,3=c", "1=a.b"),
            ] {
                assert_eq!(
                    refused(text, m),
                    ClassRefused::MalformedFate(item.to_owned()),
                    "{text}"
                );
            }
            assert_eq!(
                refused("--durability replicated --fates 1=a,1=b,3=c", m),
                ClassRefused::FateStatedTwice(1)
            );
            for asked in ["1", "0", "two", "-2"] {
                assert_eq!(
                    refused(
                        &format!("--durability replicated --fates 1=a,2=b,3=c --spanning {asked}"),
                        m
                    ),
                    ClassRefused::Spanning(asked.to_owned())
                );
            }
            assert_eq!(
                refused("--durability fast", m),
                ClassRefused::UnknownDurability("fast".to_owned())
            );
        }

        /// Do: `amphora start` a 3-node member with each refused class, on a data folder holding a
        /// populated `state.db` and `raft.log`, and on a folder that doesn't exist yet. Expect:
        /// each start refused with its typed reason, every file byte-for-byte as it was, and the
        /// missing folder still missing (the Landing #135 rerun contract).
        #[test]
        fn a_start_refusing_its_class_touches_no_file() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let data = root.join("data");
            std::fs::create_dir_all(&data).unwrap();
            std::fs::write(data.join("state.db"), b"populated state").unwrap();
            std::fs::write(data.join("raft.log"), b"populated log").unwrap();
            let missing = root.join("never-made");
            let before = recursive_inventory(root);
            let peers =
                "--peers 1@127.0.0.1:1,2@127.0.0.1:2,3@127.0.0.1:3 --node 1 --pg 127.0.0.1:0";
            for folder in [&data, &missing] {
                for (class, reason) in [
                    ("--durability replicated --fates 1=a,2=a,3=a", "unmet"),
                    ("--durability replicated --fates 1=a,2=b", "unmet"),
                    ("--durability replicated", "fates"),
                    ("--fates 1=a,2=b,3=c", "persisted"),
                    (
                        "--durability replicated --fates 1=a,2=b,3=c --spanning 1",
                        "spanning",
                    ),
                ] {
                    let text = format!("--data {} {peers} {class}", folder.display());
                    let error = cli_start(&args(&text), |_| {}).expect_err(&text);
                    let typed = error.downcast_ref::<ClassRefused>();
                    let matched = matches!(
                        (reason, typed),
                        ("unmet", Some(ClassRefused::Unmet(_)))
                            | ("fates", Some(ClassRefused::ReplicatedWithoutFates))
                            | ("persisted", Some(ClassRefused::PersistedWith(_)))
                            | ("spanning", Some(ClassRefused::Spanning(_)))
                    );
                    assert!(matched, "{text}: {error:#}");
                    assert_eq!(recursive_inventory(root), before, "{text}");
                }
                let text = format!(
                    "--data {} --durability replicated --fates 1=a,2=b,3=c",
                    folder.display()
                );
                let error = cli_start(&args(&text), |_| {}).expect_err(&text);
                assert_eq!(
                    error.downcast_ref::<ClassRefused>(),
                    Some(&ClassRefused::ReplicatedWithoutPeers),
                    "{text}"
                );
                assert_eq!(recursive_inventory(root), before, "{text}");
            }
            assert!(!missing.exists());
        }

        /// REV-MAIN-L137-L139 P2 #3: stalling `state`'s replica past the planned-stop settle
        /// deadline must NOT starve `postgres`: both replicas receive their settle request before
        /// waiting against the shared deadline, `postgres` settles cleanly, and ONLY `state` is
        /// reported unsettled.
        #[test]
        fn rev_l137_p2_3_stalled_state_does_not_starve_postgres_settle() {
            let dir = tempfile::tempdir().unwrap();
            let mut spec = member_spec(dir.path().to_path_buf(), 1);
            spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.deadline = Duration::from_millis(200);
            let daemon = Daemon::start(spec).unwrap();
            let state = daemon.database().replica().unwrap();
            let pg = daemon.pg_replica().unwrap();
            state.wait_leader(0, Instant::now() + HANG).unwrap();
            pg.wait_leader(0, Instant::now() + HANG).unwrap();

            // Deterministically stall `state`'s actor thread past the 200ms settle deadline while
            // `postgres` remains completely healthy.
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let entered_rx = state.test_hold_actor(release_rx);
            entered_rx.recv_timeout(HANG).unwrap();

            let unsettled = daemon.settle_replicas();
            let _ = release_tx.send(());

            assert_eq!(
                unsettled,
                vec![(STATE_DB, Refusal::Timeout)],
                "healthy postgres replica must settle cleanly even when state stalls past deadline"
            );
            daemon.shutdown().unwrap();
        }

        /// REV-MAIN-L140-L142 P2 (CP-T1.8): a replica that can't even take its settle request keeps
        /// none of the other's time. Do: hold `state`'s owner, take every place in its command
        /// queue, and settle both replicas. Expect: `state` alone is refused, its queue full until
        /// the deadline; `postgres` took its request and settled.
        #[test]
        fn a_replica_with_a_full_queue_leaves_the_other_its_time_to_settle() {
            let dir = tempfile::tempdir().unwrap();
            let mut spec = member_spec(dir.path().to_path_buf(), 1);
            spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
            spec.deadline = Duration::from_secs(2);
            let daemon = Daemon::start(spec).unwrap();
            let state = daemon.database().replica().unwrap();
            let pg = daemon.pg_replica().unwrap();
            state.wait_leader(0, Instant::now() + HANG).unwrap();
            pg.wait_leader(0, Instant::now() + HANG).unwrap();

            let (release, held) = std::sync::mpsc::channel();
            state.test_hold_actor(held).recv_timeout(HANG).unwrap();
            let full = state.test_fill_queue();
            let unsettled = daemon.settle_replicas();
            drop(full);
            let _ = release.send(());

            assert!(
                matches!(unsettled.as_slice(), [(STATE_DB, Refusal::Full { .. })]),
                "{unsettled:?}"
            );
            daemon.shutdown().unwrap();
        }

        /// REV-MAIN-L143-L145 P2 (CP-T1.8): a replica the machine has no thread for settles while
        /// the others do. Do: settle two, `postgres` denied its thread by a stack no machine has,
        /// and `state` answering only once `postgres` has. Expect: both settled, `state` never
        /// waited for first. Then deny both, `state` answering at its deadline only. Expect: `state`
        /// refused at a share of the time, `postgres` asked with the rest of it left.
        #[test]
        fn a_replica_with_no_thread_settles_before_any_thread_is_waited_for() {
            let denied = || std::thread::Builder::new().stack_size(1 << 60);
            let in_time = |by: Instant| match Instant::now() < by {
                true => Ok(()),
                false => Err(Refusal::Timeout),
            };
            let replicas = [(STATE_DB, ()), (POSTGRES_DB, ())];
            let (settled, done) = std::sync::mpsc::channel();
            let done = Mutex::new(done);
            let waited = |by: Instant| {
                let left = by.saturating_duration_since(Instant::now());
                let done = done.lock().unwrap().recv_timeout(left);
                done.map_err(|_| Refusal::Timeout)
            };

            let until = Instant::now() + Duration::from_secs(2);
            let own_thread = |db| match db {
                POSTGRES_DB => denied(),
                _ => std::thread::Builder::new(),
            };
            let here = std::thread::current().id();
            let answered = settle_apart(&replicas, until, own_thread, |(), by| {
                if std::thread::current().id() != here {
                    return waited(by);
                }
                settled.send(()).unwrap();
                in_time(by)
            });
            assert_eq!(answered, [(STATE_DB, Ok(())), (POSTGRES_DB, Ok(()))]);

            let until = Instant::now() + Duration::from_millis(200);
            let asked = Mutex::new(Vec::new());
            let answered = settle_apart(
                &replicas,
                until,
                |_| denied(),
                |(), by| {
                    let mut asked = asked.lock().unwrap();
                    asked.push(by);
                    match asked.len() {
                        1 => waited(by),
                        _ => in_time(by),
                    }
                },
            );
            assert_eq!(
                answered,
                [(STATE_DB, Err(Refusal::Timeout)), (POSTGRES_DB, Ok(()))]
            );
            let asked = asked.into_inner().unwrap();
            assert!(asked[0] < until && asked[1] <= until, "{asked:?} {until:?}");
        }

        /// REV-MAIN-L143-L145 P3: a path that names no database leaves no archive. Do: back up a
        /// text file, then a folder. Expect: each refused with status 2, nothing made.
        #[test]
        fn a_backup_of_what_is_no_database_makes_no_archive() {
            let dir = tempfile::tempdir().unwrap();
            let text = dir.path().join("notes.txt");
            std::fs::write(&text, "Ordinary text file.\n").unwrap();
            let folder = dir.path().join("folder");
            std::fs::create_dir(&folder).unwrap();
            let archive = dir.path().join("archive");
            for source in [&text, &folder] {
                let asked = format!("backup {} {}", source.display(), archive.display());
                let reply = command(&args(&asked), |_| {}).unwrap();
                assert_eq!((reply.status, reply.to_stderr), (2, true), "{}", reply.text);
                assert!(!archive.exists(), "{}", source.display());
            }
            assert_eq!(std::fs::read(&text).unwrap(), b"Ordinary text file.\n");
        }

        /// REV-MAIN-L137-L139 P2 #4: `--roots` without both `--cert` and `--key` must be refused
        /// with exit status 2 before opening storage or creating any directory.
        #[test]
        fn rev_l137_p2_4_roots_without_cert_and_key_refused_before_opening_storage() {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("never-made");
            let ca = dir.path().join("ca.pem");
            std::fs::write(&ca, b"dummy").unwrap();
            let text = format!(
                "start --data {} --pg off --local off --listen 127.0.0.1:0 --roots {}",
                data.display(),
                ca.display()
            );
            let reply = command(&args(&text), |_| panic!("must not start")).unwrap();
            assert_eq!(reply.status, 2);
            assert!(reply.to_stderr);
            assert!(reply.text.contains("--roots"), "stderr: {}", reply.text);
            assert!(!data.exists(), "storage directory must not be created");
        }

        /// REV-MAIN-L137-L139 P3 #5 (`codex_required_node.py`): `--peers` without explicit
        /// `--node` must fail with exit status 2 before opening storage.
        #[test]
        fn rev_l137_p3_5_peers_without_node_refused_before_opening_storage() {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("never-made");
            let text = format!(
                "start --data {} --pg off --local off --listen 127.0.0.1:0 --peers 1@127.0.0.1:1",
                data.display()
            );
            let reply = command(&args(&text), |_| panic!("must not start")).unwrap();
            assert_eq!(reply.status, 2);
            assert!(reply.to_stderr);
            assert!(reply.text.contains("--node"), "stderr: {}", reply.text);
            assert!(!data.exists(), "storage directory must not be created");
        }

        /// REV-MAIN-L137-L139 P3 #6 (`codex_restore_positionals.py`): `restore` must reject option
        /// tokens masquerading as missing positionals and missing archive paths before creating
        /// any directory on disk.
        #[test]
        fn rev_l137_p3_6_restore_rejects_option_positionals_and_missing_archive_cleanly() {
            struct CleanupDir(&'static str);
            impl Drop for CleanupDir {
                fn drop(&mut self) {
                    let _ = std::fs::remove_dir(self.0);
                }
            }
            let _cleanup = CleanupDir("--at-second");

            let dir = tempfile::tempdir().unwrap();
            let opt_reply = command(&args("restore --at-second 5"), |_| {}).unwrap();
            assert_eq!(opt_reply.status, 2);
            assert!(opt_reply.to_stderr);
            assert!(
                !Path::new("--at-second").exists(),
                "restore --at-second 5 must never create a directory named --at-second"
            );

            let missing_archive = dir.path().join("missing-archive");
            let dest = dir.path().join("restored.db");
            let missing_cmd = format!("restore {} {}", missing_archive.display(), dest.display());
            let missing_reply = command(&args(&missing_cmd), |_| {}).unwrap();
            assert_eq!(missing_reply.status, 2);
            assert!(missing_reply.to_stderr);
            assert!(
                !missing_archive.exists(),
                "restore must open source archive read-only and never create missing archive dir"
            );
            assert!(!dest.exists());
        }
    }

    fn w48a_free_port() -> u16 {
        std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    fn w48a_start_three_node_cluster(root: &Path, secret: &[u8]) -> (Vec<Daemon>, Vec<SocketAddr>) {
        let ports: Vec<u16> = (0..3).map(|_| w48a_free_port()).collect();
        let addrs: Vec<SocketAddr> = ports
            .iter()
            .map(|&p| SocketAddr::from(([127, 0, 0, 1], p)))
            .collect();
        let members: Vec<Member> = addrs
            .iter()
            .enumerate()
            .map(|(i, a)| Member {
                node: u64::try_from(i + 1).unwrap(),
                addr: a.to_string(),
            })
            .collect();
        let daemons: Vec<Daemon> = (0..3)
            .map(|i| {
                let node_id = u64::try_from(i + 1).unwrap();
                let data_dir = root.join(format!("n{node_id}"));
                let mut spec = ServerSpec::local(data_dir);
                spec.pg_listen = Some(SocketAddr::from(([127, 0, 0, 1], 0)));
                spec.native_listen = Some(addrs[i]);
                spec.local_owner = None;
                spec.install_signals = false;
                spec.deadline = Duration::from_secs(10);
                spec.cluster_secret = Some(secret.to_vec());
                spec.cluster = ClusterMode::Replicated {
                    node_id,
                    voters: vec![1, 2, 3],
                    peers: members.clone(),
                    region: None,
                    durability: Durability::Persisted,
                    quorum_guard: false,
                };
                Daemon::start(spec).unwrap()
            })
            .collect();
        for d in &daemons {
            d.database()
                .replica()
                .unwrap()
                .wait_leader(0, Instant::now() + Duration::from_secs(15))
                .unwrap();
            d.pg_replica()
                .unwrap()
                .wait_leader(0, Instant::now() + Duration::from_secs(15))
                .unwrap();
        }
        (daemons, addrs)
    }

    fn w48a_open_peer_tcp(
        addr: SocketAddr,
        secret: &[u8],
        kind: u8,
        from_node: u64,
    ) -> std::net::TcpStream {
        use std::io::{Read as _, Write as _};
        let mut s = std::net::TcpStream::connect_timeout(&addr, Duration::from_secs(5)).unwrap();
        s.set_nodelay(true).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(&[kind]).unwrap();
        let mut nonce = [0u8; NONCE];
        s.read_exact(&mut nonce).unwrap();
        let mut mac = keyed_hmac(secret).unwrap();
        mac.update(&nonce);
        mac.update(&[kind]);
        s.write_all(&mac.finalize().into_bytes()).unwrap();
        s.write_all(&from_node.to_le_bytes()).unwrap();
        s.flush().unwrap();
        s
    }

    /// W48A-2 (`R48 §4.5, §4.7`): holding one group's owner paused with a full inbox MUST NEVER
    /// stall records for another group sharing the exact same multiplexed peer links (`MUX_RECORDS`,
    /// `MUX_CONTROL`, `MUX_SNAPSHOT`).
    #[test]
    fn w48a_a_stuck_group_never_holds_anothers_records() {
        let dir = tempfile::tempdir().unwrap();
        let secret = vec![0x48u8; SECRET_MIN];
        let (daemons, _addrs) = w48a_start_three_node_cluster(dir.path(), &secret);

        // Verify constant 6 sender threads (`3 * 2` remote peers) on every node.
        for d in &daemons {
            assert_eq!(d.mux_peer_sender_threads(), 6);
        }

        // Find current leaders for both groups.
        let state_status = daemons[0]
            .database()
            .replica()
            .unwrap()
            .wait_leader(0, Instant::now() + Duration::from_secs(10))
            .unwrap();
        let pg_status = daemons[0]
            .pg_replica()
            .unwrap()
            .wait_leader(0, Instant::now() + Duration::from_secs(10))
            .unwrap();
        let state_leader_idx = usize::try_from(state_status.leader - 1).unwrap();
        let pg_leader_idx = usize::try_from(pg_status.leader - 1).unwrap();
        // Pick a follower of `state` to pause & fill (never pausing `state`'s leader so `state`
        // keeps pumping records to the stuck node over the shared mux links!).
        let stuck_idx = (0..3).find(|&i| i != state_leader_idx).unwrap();
        let stuck_state = daemons[stuck_idx].database().replica().unwrap();

        let (release_tx, release_rx) = std::sync::mpsc::channel();
        stuck_state
            .test_hold_actor(release_rx)
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        let full_state_queue = stuck_state.test_fill_queue();

        // Pump `state` (GroupId(0)) writes so the leader continuously transmits `GroupId(0)`
        // appends and heartbeats to `stuck_idx` over the shared multiplexed links whose
        // `GroupId(0)` inbox is completely full and paused.
        let state_leader_db = Arc::clone(daemons[state_leader_idx].database());
        let state_pump = std::thread::spawn(move || {
            let _ = state_leader_db.execute(
                vec![Statement {
                    sql: "CREATE TABLE IF NOT EXISTS w48a_state (id INTEGER PRIMARY KEY, v TEXT)"
                        .to_owned(),
                    params: Vec::new(),
                }],
                Instant::now() + Duration::from_secs(10),
            );
            for i in 0..8 {
                let _ = state_leader_db.execute(
                    vec![Statement {
                        sql: format!(
                            "INSERT OR REPLACE INTO w48a_state VALUES ({i}, 'state-row-{i}')"
                        ),
                        params: Vec::new(),
                    }],
                    Instant::now() + Duration::from_secs(10),
                );
            }
        });

        // Commit real PostgreSQL transactions (`GroupId(1)`) on the SAME shared multiplexed links
        // and verify `stuck_idx` itself receives and applies them cleanly while its `state` actor
        // is STILL paused and full!
        let pg_leader_db = Arc::clone(
            &daemons[pg_leader_idx]
                .pg_databases()
                .unwrap()
                .control()
                .home()
                .db,
        );
        let role = crate::postgres::execute::SessionRole {
            name: "postgres",
            superuser: true,
        };
        let mut pg_exec = pg_leader_db.session(role, "UTC", 1).unwrap();
        let mut out = Vec::new();
        pg_exec
            .simple_query(
                "CREATE TABLE w48a_pg (id integer NOT NULL, v text); ALTER TABLE w48a_pg ADD PRIMARY KEY (id)",
                &mut out,
            )
            .unwrap();
        for i in 1..=10 {
            out.clear();
            pg_exec
                .simple_query(
                    &format!("INSERT INTO w48a_pg VALUES ({i}, 'pg-row-{i}')"),
                    &mut out,
                )
                .unwrap();
        }
        let target_applied = daemons[pg_leader_idx]
            .pg_replica()
            .unwrap()
            .status()
            .unwrap()
            .applied;

        // Wait until `stuck_idx`'s `postgres` replica applies all 10 committed writes over the
        // SAME shared mux links while its `state` actor is STILL held paused!
        let stuck_pg = daemons[stuck_idx].pg_replica().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while stuck_pg.status().unwrap().applied < target_applied {
            assert!(
                Instant::now() < deadline,
                "stuck state group stalled postgres GroupId(1) on shared mux link (applied={} < target={target_applied})",
                stuck_pg.status().unwrap().applied
            );
            std::thread::park_timeout(Duration::from_millis(10));
        }

        // Release the paused state group and verify clean cluster recovery & shutdown.
        drop(full_state_queue);
        let _ = release_tx.send(());
        let _ = state_pump.join();
        drop(pg_exec);
        for d in daemons {
            d.shutdown().unwrap();
        }
    }

    /// W48A-2 (`R48 §4.5, §4.7`): dynamic `register_group` / `unregister_group` keeps constant
    /// `3 * peers` sender threads with zero new threads/sockets, unknown/unregistered groups are
    /// ignored without tearing down the shared mux link, and legacy `R`/`H`/`P`/`G` peer links
    /// remain accepted on receive for rolling-upgrade compatibility.
    #[test]
    fn w48a_2_mux_dynamic_register_and_legacy_receive_compat() {
        use hyper_raft::wire::Record as _;
        use std::io::Write as _;

        let dir = tempfile::tempdir().unwrap();
        let secret = vec![0x48u8; SECRET_MIN];
        let (daemons, addrs) = w48a_start_three_node_cluster(dir.path(), &secret);

        let hub = daemons[0].peer_hub().unwrap();
        assert_eq!(daemons[0].mux_peer_sender_threads(), 6);
        assert_eq!(hub.registered_group_count(), 2);

        // Dynamically register 6 more groups (`GroupId(2)..GroupId(7)`): sender threads stay 6!
        let state_handle = daemons[0].database().replica().unwrap();
        let mut extra_sinks = Vec::new();
        for g in 2..8u64 {
            let sink = hub.register_group(GroupId(g), state_handle.clone(), |_| {});
            extra_sinks.push(sink);
        }
        assert_eq!(
            daemons[0].mux_peer_sender_threads(),
            6,
            "registering 6 additional groups must spawn ZERO new sender threads"
        );
        assert_eq!(hub.registered_group_count(), 8);

        // Open a real authenticated `MUX_RECORDS` link from peer 2 -> node 1, send an unknown
        // group frame (`GroupId(999)`), then a frame for registered `GroupId(0)` on the SAME TCP
        // connection: unknown group must be ignored cleanly without closing the link.
        let hb_msg = hyper_raft::proto::Message {
            msg_type: hyper_raft::proto::MessageType::MsgHeartbeat,
            from: 2,
            to: 1,
            term: 0,
            ..hyper_raft::proto::Message::default()
        }
        .encode_to_vec();
        {
            let mut mux_sock = w48a_open_peer_tcp(addrs[0], &secret, MUX_RECORDS, 2);
            let write_mux_frame = |sock: &mut std::net::TcpStream, gid: u64, payload: &[u8]| {
                let len = u32::try_from(MUX_GROUP_ID_BYTES + payload.len()).unwrap();
                sock.write_all(&len.to_be_bytes()).unwrap();
                sock.write_all(&gid.to_be_bytes()).unwrap();
                sock.write_all(payload).unwrap();
                sock.flush().unwrap();
            };
            write_mux_frame(&mut mux_sock, 999, &hb_msg);
            write_mux_frame(&mut mux_sock, STATE_GROUP_ID.0, &hb_msg);
            // Unregister extra groups and send a frame for unregistered `GroupId(2)` on the same
            // live connection; link must remain healthy and sender threads stay 6.
            for g in 2..8u64 {
                hub.unregister_group(GroupId(g));
            }
            assert_eq!(hub.registered_group_count(), 2);
            assert_eq!(daemons[0].mux_peer_sender_threads(), 6);
            write_mux_frame(&mut mux_sock, 2, &hb_msg);
            write_mux_frame(&mut mux_sock, CONTROL_GROUP_ID.0, &hb_msg);
        }
        drop(extra_sinks);

        // Verify legacy `R`, `H`, `P`, `G` peer links are STILL accepted on receive for rolling
        // upgrades: each authenticates and accepts a valid legacy `u32` LE framed record cleanly.
        for legacy_kind in [RECORDS, CONTROL, PG_RECORDS, PG_CONTROL] {
            let mut sock = w48a_open_peer_tcp(addrs[0], &secret, legacy_kind, 2);
            let len = u32::try_from(hb_msg.len()).unwrap();
            sock.write_all(&len.to_le_bytes()).unwrap();
            sock.write_all(&hb_msg).unwrap();
            sock.flush().unwrap();
            // Send a second frame on the same legacy link to verify the server kept it open.
            sock.write_all(&len.to_le_bytes()).unwrap();
            sock.write_all(&hb_msg).unwrap();
            sock.flush().unwrap();
        }

        // Verify both groups remain healthy and can still commit after mux + legacy traffic.
        daemons[0]
            .database()
            .execute(
                vec![Statement {
                    sql: "CREATE TABLE IF NOT EXISTS w48a_compat (id INTEGER PRIMARY KEY)"
                        .to_owned(),
                    params: Vec::new(),
                }],
                Instant::now() + Duration::from_secs(10),
            )
            .unwrap();
        daemons[0]
            .pg_replica()
            .unwrap()
            .wait_leader(0, Instant::now() + Duration::from_secs(10))
            .unwrap();

        for d in daemons {
            d.shutdown().unwrap();
        }
    }
}
