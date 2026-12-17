//! Stateful single-group remote PostgreSQL execution over multiplexed peer links
//! (`MUX_PG_REMOTE`, `R48 §5.4–5.5`, `AC-T1.14.3`).
//!
//! Keeps single-group transactions (`BEGIN; UPDATE ...; SELECT ...; INSERT history; END;`) pinned
//! to one target range leader through `COMMIT` or `ROLLBACK` with zero xgroup coordinator and zero
//! 2PC holds. Carries `(txn_id, req_id)` for idempotent commit-reply handling across transient link
//! drops, bounds all queues and tables by session/budget limits (`CLAUDE.md §2`,
//! `no-picked-constants`), spawns zero idle threads until the first remote hop arrives, and wakes
//! client sessions event-driven (`Waker`, zero polling).

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, Weak};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::memory::Budget;
use crate::postgres::catalog::{ADMIN_SHUTDOWN, CONFIGURATION_LIMIT_EXCEEDED};
use crate::postgres::databases::PgDatabases;
use crate::postgres::execute::{Executor, SessionRole};
use crate::postgres::extended::Message;
use crate::postgres::runtime::PgRuntime;
use crate::postgres::session::{Flow, Statements};
use crate::postgres::wire::{self, PgError, Severity, SqlState};
use crate::replication::{RouteFence, SNAPSHOT_CHUNK_TARGET_BYTES, is_stale_range_refusal};
use crate::reshard::{GroupId, NodeId};
use crate::serve::MuxPeerHub;

const TARGET: &str = "amphora.postgres.remote";

/// Globally unique identity for one stateful single-group remote transaction (`safe-to-rerun`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RemoteTxnId {
    pub origin: u64,
    pub seq: u64,
}

/// Transaction isolation level forwarded to a remote single-group executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemoteIsolation {
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

/// One PostgreSQL statement payload routed to a target group's executor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemoteStmt {
    Simple {
        sql: String,
    },
    Extended {
        sql: String,
        param_oids: Vec<u32>,
        raw_bind_bytes: Vec<u8>,
        max_rows: i32,
    },
}

/// Operation kind carried inside [`RemotePgRequest`] (`no-implicit-states`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemoteReqKind {
    /// Single-statement autocommit execution and Raft commit in one round-trip.
    Autocommit { stmt: RemoteStmt },
    /// Begin a stateful single-group explicit transaction and run its first statement in one hop.
    BeginAndExec {
        stmt: RemoteStmt,
        isolation: RemoteIsolation,
        read_only: bool,
    },
    /// Execute a subsequent statement inside an open stateful remote transaction.
    Exec { stmt: RemoteStmt },
    /// Commit the open stateful remote transaction in one single-group Raft proposal (zero 2PC).
    Commit,
    /// Roll back and clean up the open stateful remote transaction (idempotent).
    Rollback,
    /// Execute a read-only query against a target group for multi-group scatter-gather reads.
    ReadQuery { stmt: RemoteStmt },
}

/// Correlated request sent from a client-facing gateway node to a target range group's leader.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemotePgRequest {
    pub txn_id: RemoteTxnId,
    pub req_id: u64,
    pub database: String,
    pub group: GroupId,
    pub role: String,
    pub superuser: bool,
    pub time_zone: String,
    pub route_fences: Vec<RouteFence>,
    pub kind: RemoteReqKind,
}

/// Wire-serializable PostgreSQL error preserving SQLSTATE, severity, detail, and hint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WirePgError {
    pub code: String,
    pub message: String,
    pub detail: Option<String>,
    pub hint: Option<String>,
    pub fatal: bool,
}

impl WirePgError {
    #[must_use]
    pub fn from_pg(err: &PgError) -> Self {
        Self {
            code: err.code.code().to_owned(),
            message: err.message.clone(),
            detail: err.detail.clone(),
            hint: err.hint.as_deref().map(str::to_owned),
            fatal: err.severity == Severity::Fatal,
        }
    }

    #[must_use]
    pub fn into_pg(self) -> PgError {
        let code = sqlstate_from_str(&self.code);
        let mut err = if self.fatal {
            PgError::fatal(code, self.message)
        } else {
            PgError::error(code, self.message)
        };
        if let Some(detail) = self.detail {
            err = err.with_detail(detail);
        }
        if let Some(hint) = self.hint {
            err = err.with_hint(hint);
        }
        err
    }
}

fn sqlstate_from_str(code: &str) -> SqlState {
    match code {
        "0A000" => SqlState::FEATURE_NOT_SUPPORTED,
        "22003" => SqlState::new("22003"),
        "23502" => SqlState::new("23502"),
        "23503" => SqlState::new("23503"),
        "23505" => SqlState::new("23505"),
        "23514" => SqlState::new("23514"),
        "25000" => SqlState::new("25000"),
        "25P02" => SqlState::new("25P02"),
        "3D000" => SqlState::INVALID_CATALOG_NAME,
        "40001" => SqlState::new("40001"),
        "42601" => SqlState::SYNTAX_ERROR,
        "42P01" => SqlState::new("42P01"),
        "53200" => SqlState::OUT_OF_MEMORY,
        "53300" => SqlState::TOO_MANY_CONNECTIONS,
        "53400" => CONFIGURATION_LIMIT_EXCEEDED,
        "54000" => SqlState::new("54000"),
        "57P01" => ADMIN_SHUTDOWN,
        "57P03" => crate::postgres::catalog::CANNOT_CONNECT_NOW,
        "57014" => SqlState::new("57014"),
        "08006" => SqlState::new("08006"),
        "XX000" => SqlState::INTERNAL_ERROR,
        _ => SqlState::INTERNAL_ERROR,
    }
}

/// Correlated reply returned from the range leader back to the client-facing gateway.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemotePgReply {
    /// Exact PostgreSQL v3 backend wire messages produced by the remote group executor.
    Wire {
        bytes: Vec<u8>,
        leader_work_ns: u64,
        queue_wait_ns: u64,
    },
    /// Clean completion carrying no wire payload (idempotent rollback / cleanup).
    Ok {
        leader_work_ns: u64,
        queue_wait_ns: u64,
    },
    /// Target node is not currently the Raft leader for `group`.
    NotLeader { leader: Option<u64> },
    /// Raft-apply range fence rejected the proposal (`StaleRange`).
    StaleRange { message: String },
    /// Execution or admission error on the remote leader.
    PgError(WirePgError),
}

/// Top-level frame carried over `MUX_PG_REMOTE` (`b'X'`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RemotePgFrame {
    Request {
        wire_id: u64,
        request: RemotePgRequest,
    },
    Reply {
        wire_id: u64,
        reply: RemotePgReply,
    },
}

/// One measured remote hop sample for per-hop CPU / latency auditing (`relentless-ceiling`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HopSample {
    pub rtt_ns: u64,
    pub gateway_work_ns: u64,
    pub leader_work_ns: u64,
    pub queue_wait_ns: u64,
}

/// Aggregated snapshot of remote execution telemetry (`relentless-ceiling`, `benchmarking`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RemoteHopTelemetrySnapshot {
    pub hops_sent: u64,
    pub hops_handled: u64,
    pub gateway_work_total_ns: u64,
    pub leader_work_total_ns: u64,
    pub queue_wait_total_ns: u64,
    pub rtt_total_ns: u64,
    pub sample_count: usize,
    pub rtt_p50_ns: u64,
    pub rtt_p99_ns: u64,
    pub gateway_p50_ns: u64,
    pub gateway_p99_ns: u64,
    pub leader_p50_ns: u64,
    pub leader_p99_ns: u64,
    pub queue_wait_p50_ns: u64,
    pub queue_wait_p99_ns: u64,
}

struct HopMetrics {
    hops_sent: AtomicU64,
    hops_handled: AtomicU64,
    gateway_work_total_ns: AtomicU64,
    leader_work_total_ns: AtomicU64,
    queue_wait_total_ns: AtomicU64,
    rtt_total_ns: AtomicU64,
    samples: Mutex<VecDeque<HopSample>>,
    max_samples: usize,
}

impl HopMetrics {
    fn new() -> Self {
        // Bounded sample ring derived from `SNAPSHOT_CHUNK_TARGET_BYTES` (64 KiB LZ4 window) /
        // `size_of::<HopSample>()` (= 2,048 samples, satisfying >= 10/q for p99 without picked
        // constants).
        let sample_size = std::mem::size_of::<HopSample>().max(1);
        let max_samples = SNAPSHOT_CHUNK_TARGET_BYTES
            .checked_div(sample_size)
            .unwrap_or(1)
            .max(1);
        Self {
            hops_sent: AtomicU64::new(0),
            hops_handled: AtomicU64::new(0),
            gateway_work_total_ns: AtomicU64::new(0),
            leader_work_total_ns: AtomicU64::new(0),
            queue_wait_total_ns: AtomicU64::new(0),
            rtt_total_ns: AtomicU64::new(0),
            samples: Mutex::new(VecDeque::new()),
            max_samples,
        }
    }

    fn record_client_hop(&self, sample: HopSample) {
        self.hops_sent.fetch_add(1, Ordering::Relaxed);
        self.gateway_work_total_ns
            .fetch_add(sample.gateway_work_ns, Ordering::Relaxed);
        self.leader_work_total_ns
            .fetch_add(sample.leader_work_ns, Ordering::Relaxed);
        self.queue_wait_total_ns
            .fetch_add(sample.queue_wait_ns, Ordering::Relaxed);
        self.rtt_total_ns
            .fetch_add(sample.rtt_ns, Ordering::Relaxed);
        let mut guard = self.samples.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.len() >= self.max_samples {
            let _ = guard.pop_front();
        }
        guard.push_back(sample);
    }

    fn record_server_hop(&self) {
        self.hops_handled.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> RemoteHopTelemetrySnapshot {
        let samples: Vec<HopSample> = {
            let guard = self.samples.lock().unwrap_or_else(PoisonError::into_inner);
            guard.iter().copied().collect()
        };
        let mut rtt: Vec<u64> = samples.iter().map(|s| s.rtt_ns).collect();
        let mut gw: Vec<u64> = samples.iter().map(|s| s.gateway_work_ns).collect();
        let mut ld: Vec<u64> = samples.iter().map(|s| s.leader_work_ns).collect();
        let mut qw: Vec<u64> = samples.iter().map(|s| s.queue_wait_ns).collect();
        rtt.sort_unstable();
        gw.sort_unstable();
        ld.sort_unstable();
        qw.sort_unstable();
        RemoteHopTelemetrySnapshot {
            hops_sent: self.hops_sent.load(Ordering::Relaxed),
            hops_handled: self.hops_handled.load(Ordering::Relaxed),
            gateway_work_total_ns: self.gateway_work_total_ns.load(Ordering::Relaxed),
            leader_work_total_ns: self.leader_work_total_ns.load(Ordering::Relaxed),
            queue_wait_total_ns: self.queue_wait_total_ns.load(Ordering::Relaxed),
            rtt_total_ns: self.rtt_total_ns.load(Ordering::Relaxed),
            sample_count: samples.len(),
            rtt_p50_ns: percentile(&rtt, 50),
            rtt_p99_ns: percentile(&rtt, 99),
            gateway_p50_ns: percentile(&gw, 50),
            gateway_p99_ns: percentile(&gw, 99),
            leader_p50_ns: percentile(&ld, 50),
            leader_p99_ns: percentile(&ld, 99),
            queue_wait_p50_ns: percentile(&qw, 50),
            queue_wait_p99_ns: percentile(&qw, 99),
        }
    }
}

fn percentile(sorted: &[u64], pct: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let last = sorted.len().saturating_sub(1);
    let idx = last.saturating_mul(pct).checked_div(100).unwrap_or(0);
    sorted.get(idx).copied().unwrap_or(0)
}

fn duration_ns(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// Condvar-backed `Waker` so remote worker threads park event-driven on Raft `ReadIndex` /
/// `RaftCommit` waiters without spinning or sleeping (`event-driven`).
struct CondWake {
    ready: Mutex<bool>,
    cv: Condvar,
}

impl CondWake {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            ready: Mutex::new(false),
            cv: Condvar::new(),
        })
    }

    fn wait_until(&self, until: Instant) -> bool {
        let mut guard = self.ready.lock().unwrap_or_else(PoisonError::into_inner);
        while !*guard {
            let Some(remaining) = until.checked_duration_since(Instant::now()) else {
                return false;
            };
            if remaining.is_zero() {
                return false;
            }
            let (next, _) = self
                .cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            guard = next;
        }
        *guard = false;
        true
    }
}

impl Wake for CondWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut guard = self.ready.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = true;
        self.cv.notify_one();
    }
}

/// Drives an [`Executor`] step through any async Raft `ReadIndex` / `RaftCommit` / OID-floor wait
/// event-driven until it reaches a terminal [`Flow`] (`Done` / `Refused` / `Fatal`) or `until`.
/// Returns `(flow, active_work_ns)` where `active_work_ns` counts on-thread execution time
/// excluding parked Raft consensus waits.
fn drive_executor_flow(
    exec: &mut Executor,
    initial: Flow,
    out: &mut Vec<u8>,
    until: Instant,
) -> Result<(Flow, u64), PgError> {
    let mut flow = initial;
    let mut active_ns: u64 = 0;
    let wake = CondWake::new();
    let waker = Waker::from(Arc::clone(&wake));
    while flow == Flow::Committing {
        let mut cx = Context::from_waker(&waker);
        loop {
            if exec.poll_commit(&mut cx).is_ready() {
                break;
            }
            if !wake.wait_until(until) {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    "remote single-group transaction timed out waiting for Raft consensus",
                ));
            }
        }
        let step_start = Instant::now();
        flow = exec.finish_commit(out)?;
        active_ns = active_ns.saturating_add(duration_ns(step_start.elapsed()));
    }
    Ok((flow, active_ns))
}

/// Stateful local single-group transaction handle executed directly against one group's
/// [`PgRuntime`] (used BOTH in-process for locally led non-home groups AND inside remote workers
/// on remote leaders — one unified code path, `no-bolt-ons`).
pub(crate) struct LocalGroupTxn {
    group: GroupId,
    exec: Executor,
    active_fences: Vec<RouteFence>,
    in_explicit_block: bool,
}

impl LocalGroupTxn {
    /// Opens an [`Executor`] directly on `runtime` for `group` with session metadata and fences.
    pub(crate) fn open(
        group: GroupId,
        runtime: &PgRuntime,
        budget: &Arc<Budget>,
        role: &str,
        superuser: bool,
        time_zone: &str,
        route_fences: Vec<RouteFence>,
    ) -> Result<Self, PgError> {
        let mut exec = runtime
            .db
            .session(
                SessionRole {
                    name: role,
                    superuser,
                },
                time_zone,
                0,
            )?
            .charged_to(Arc::clone(budget));
        if let Some(commits) = runtime.commits.clone() {
            exec = exec.with_committer(commits);
        }
        if let Some(coalescer) = runtime.coalescer.clone() {
            exec = exec.with_coalescer(coalescer);
        }
        exec.set_route_fences(route_fences.clone());
        Ok(Self {
            group,
            exec,
            active_fences: route_fences,
            in_explicit_block: false,
        })
    }

    pub(crate) fn merge_fences(&mut self, fences: &[RouteFence]) {
        for fence in fences {
            if let Some(existing) = self
                .active_fences
                .iter_mut()
                .find(|f| f.table_id == fence.table_id)
            {
                *existing = fence.clone();
            } else {
                self.active_fences.push(fence.clone());
            }
        }
        self.exec.set_route_fences(self.active_fences.clone());
    }

    /// Starts an explicit transaction block on this group with `isolation` / `read_only`.
    pub(crate) fn begin_explicit(
        &mut self,
        isolation: RemoteIsolation,
        read_only: bool,
        until: Instant,
    ) -> Result<u64, PgError> {
        if self.in_explicit_block {
            return Ok(0);
        }
        let sql = match (isolation, read_only) {
            (RemoteIsolation::ReadCommitted, false) => "BEGIN ISOLATION LEVEL READ COMMITTED",
            (RemoteIsolation::ReadCommitted, true) => {
                "BEGIN ISOLATION LEVEL READ COMMITTED READ ONLY"
            }
            (RemoteIsolation::RepeatableRead, false) => "BEGIN ISOLATION LEVEL REPEATABLE READ",
            (RemoteIsolation::RepeatableRead, true) => {
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
            }
            (RemoteIsolation::Serializable, false) => "BEGIN ISOLATION LEVEL SERIALIZABLE",
            (RemoteIsolation::Serializable, true) => "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY",
        };
        let mut scratch = Vec::new();
        let t0 = Instant::now();
        let flow = self.exec.simple_query(sql, &mut scratch)?;
        let mut work_ns = duration_ns(t0.elapsed());
        let (_, wait_work) = drive_executor_flow(&mut self.exec, flow, &mut scratch, until)?;
        work_ns = work_ns.saturating_add(wait_work);
        if let Some(err) = extract_wire_error(&scratch) {
            return Err(err);
        }
        self.in_explicit_block = true;
        Ok(work_ns)
    }

    /// Runs one [`RemoteStmt`] on this group's executor, returning exact PostgreSQL wire bytes
    /// and on-thread active work nanoseconds.
    pub(crate) fn exec_stmt(
        &mut self,
        stmt: &RemoteStmt,
        until: Instant,
    ) -> Result<(Vec<u8>, u64), PgError> {
        let mut out = Vec::new();
        match stmt {
            RemoteStmt::Simple { sql } => {
                let t0 = Instant::now();
                let flow = self.exec.simple_query(sql, &mut out)?;
                let mut work_ns = duration_ns(t0.elapsed());
                let (_, wait_work) = drive_executor_flow(&mut self.exec, flow, &mut out, until)?;
                work_ns = work_ns.saturating_add(wait_work);
                Ok((out, work_ns))
            }
            RemoteStmt::Extended {
                sql,
                param_oids,
                raw_bind_bytes,
                max_rows,
            } => {
                let mut total_work = 0u64;
                // Parse into unnamed statement `""`, bind into unnamed portal `""`, execute, and
                // filter `ParseComplete`/`BindComplete` so caller receives only the Execute output.
                let parse_body = encode_parse_body("", sql, param_oids);
                let parse_msg = Message::read(b'P', &parse_body).map_err(|e| {
                    PgError::error(SqlState::INTERNAL_ERROR, format!("remote parse frame: {e}"))
                })?;
                let mut parse_out = Vec::new();
                let t0 = Instant::now();
                let flow = self.exec.extended(parse_msg, &mut parse_out)?;
                total_work = total_work.saturating_add(duration_ns(t0.elapsed()));
                let (flow, w) = drive_executor_flow(&mut self.exec, flow, &mut parse_out, until)?;
                total_work = total_work.saturating_add(w);
                if flow == Flow::Refused || flow == Flow::Fatal {
                    return Ok((filter_error_frames(&parse_out), total_work));
                }

                let bind_body = encode_bind_body("", "", raw_bind_bytes);
                let bind_msg = Message::read(b'B', &bind_body).map_err(|e| {
                    PgError::error(SqlState::INTERNAL_ERROR, format!("remote bind frame: {e}"))
                })?;
                let mut bind_out = Vec::new();
                let t1 = Instant::now();
                let flow = self.exec.extended(bind_msg, &mut bind_out)?;
                total_work = total_work.saturating_add(duration_ns(t1.elapsed()));
                let (flow, w) = drive_executor_flow(&mut self.exec, flow, &mut bind_out, until)?;
                total_work = total_work.saturating_add(w);
                if flow == Flow::Refused || flow == Flow::Fatal {
                    return Ok((filter_error_frames(&bind_out), total_work));
                }

                let exec_body = encode_execute_body("", *max_rows);
                let exec_msg = Message::read(b'E', &exec_body).map_err(|e| {
                    PgError::error(
                        SqlState::INTERNAL_ERROR,
                        format!("remote execute frame: {e}"),
                    )
                })?;
                let t2 = Instant::now();
                let flow = self.exec.extended(exec_msg, &mut out)?;
                total_work = total_work.saturating_add(duration_ns(t2.elapsed()));
                let (flow, w) = drive_executor_flow(&mut self.exec, flow, &mut out, until)?;
                total_work = total_work.saturating_add(w);

                // In autocommit (`!self.in_explicit_block`), run `Sync` so the implicit
                // replicated transaction commits through Raft quorum before returning.
                if !self.in_explicit_block && flow != Flow::Refused && flow != Flow::Fatal {
                    let t3 = Instant::now();
                    let flow = self.exec.sync(&mut out)?;
                    total_work = total_work.saturating_add(duration_ns(t3.elapsed()));
                    let (_, w) = drive_executor_flow(&mut self.exec, flow, &mut out, until)?;
                    total_work = total_work.saturating_add(w);
                }
                Ok((out, total_work))
            }
        }
    }

    /// Commits the open explicit transaction via one single-group Raft proposal (`zero 2PC`).
    pub(crate) fn commit(mut self, until: Instant) -> Result<(Vec<u8>, u64), PgError> {
        let mut out = Vec::new();
        let t0 = Instant::now();
        let flow = self.exec.simple_query("COMMIT", &mut out)?;
        let mut work_ns = duration_ns(t0.elapsed());
        let (_, wait_work) = drive_executor_flow(&mut self.exec, flow, &mut out, until)?;
        work_ns = work_ns.saturating_add(wait_work);
        self.in_explicit_block = false;
        Ok((out, work_ns))
    }

    /// Rolls back the open explicit transaction cleanly.
    pub(crate) fn rollback(mut self, until: Instant) -> Result<(Vec<u8>, u64), PgError> {
        let mut out = Vec::new();
        let t0 = Instant::now();
        let flow = self.exec.simple_query("ROLLBACK", &mut out)?;
        let mut work_ns = duration_ns(t0.elapsed());
        let (_, wait_work) = drive_executor_flow(&mut self.exec, flow, &mut out, until)?;
        work_ns = work_ns.saturating_add(wait_work);
        self.in_explicit_block = false;
        Ok((out, work_ns))
    }
}

fn encode_parse_body(stmt_name: &str, sql: &str, param_oids: &[u32]) -> Vec<u8> {
    let cap = stmt_name
        .len()
        .saturating_add(sql.len())
        .saturating_add(param_oids.len().saturating_mul(4))
        .saturating_add(4);
    let mut out = Vec::with_capacity(cap);
    out.extend_from_slice(stmt_name.as_bytes());
    out.push(0);
    out.extend_from_slice(sql.as_bytes());
    out.push(0);
    let count = i16::try_from(param_oids.len()).unwrap_or(i16::MAX);
    out.extend_from_slice(&count.to_be_bytes());
    for &oid in param_oids.iter().take(usize::try_from(count).unwrap_or(0)) {
        out.extend_from_slice(&oid.to_be_bytes());
    }
    out
}

fn encode_bind_body(portal: &str, statement: &str, raw_bind_bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        portal
            .len()
            .saturating_add(statement.len())
            .saturating_add(raw_bind_bytes.len())
            .saturating_add(2),
    );
    out.extend_from_slice(portal.as_bytes());
    out.push(0);
    out.extend_from_slice(statement.as_bytes());
    out.push(0);
    out.extend_from_slice(raw_bind_bytes);
    out
}

fn encode_execute_body(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut out = Vec::with_capacity(portal.len().saturating_add(5));
    out.extend_from_slice(portal.as_bytes());
    out.push(0);
    out.extend_from_slice(&max_rows.to_be_bytes());
    out
}

/// Scans a backend PG wire buffer for an `ErrorResponse` (`b'E'`) and converts it to [`PgError`].
pub(crate) fn extract_wire_error(wire_bytes: &[u8]) -> Option<PgError> {
    let mut off = 0usize;
    while let Some(&tag) = wire_bytes.get(off) {
        let len_end = off.checked_add(5)?;
        let len_bytes: [u8; 4] = wire_bytes
            .get(off.checked_add(1)?..len_end)?
            .try_into()
            .ok()?;
        let frame_len = usize::try_from(u32::from_be_bytes(len_bytes)).ok()?;
        let body_len = frame_len.checked_sub(4)?;
        let frame_end = len_end.checked_add(body_len)?;
        let body = wire_bytes.get(len_end..frame_end)?;
        if tag == b'E' {
            let mut code = "XX000".to_owned();
            let mut message = String::new();
            let mut detail = None;
            let mut hint = None;
            let mut fatal = false;
            for field in body.split(|&b| b == 0) {
                let Some((&kind, val)) = field.split_first() else {
                    continue;
                };
                let text = String::from_utf8_lossy(val).into_owned();
                match kind {
                    b'V' | b'S' => {
                        if text == "FATAL" {
                            fatal = true;
                        }
                    }
                    b'C' => code = text,
                    b'M' => message = text,
                    b'D' => detail = Some(text),
                    b'H' => hint = Some(text),
                    _ => {}
                }
            }
            return Some(
                WirePgError {
                    code,
                    message,
                    detail,
                    hint,
                    fatal,
                }
                .into_pg(),
            );
        }
        off = frame_end;
    }
    None
}

fn filter_error_frames(wire_bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut off = 0usize;
    while let Some(&tag) = wire_bytes.get(off) {
        let Some(len_start) = off.checked_add(1) else {
            break;
        };
        let Some(len_end) = off.checked_add(5) else {
            break;
        };
        let Some(len_slice) = wire_bytes.get(len_start..len_end) else {
            break;
        };
        let Ok(len_bytes) = <[u8; 4]>::try_from(len_slice) else {
            break;
        };
        let Ok(frame_len) = usize::try_from(u32::from_be_bytes(len_bytes)) else {
            break;
        };
        let Some(body_len) = frame_len.checked_sub(4) else {
            break;
        };
        let Some(frame_end) = len_end.checked_add(body_len) else {
            break;
        };
        let Some(frame) = wire_bytes.get(off..frame_end) else {
            break;
        };
        if tag == b'E' || tag == b'N' {
            out.extend_from_slice(frame);
        }
        off = frame_end;
    }
    out
}

/// Event-driven waiter for an in-flight outbound remote PG RPC (`event-driven`).
///
/// Automatically removes its pending correlation slot on [`Drop`] so cancelled or disconnected
/// sessions leak zero pending entries (`fail-safely`).
pub struct RemoteRpcWaiter {
    wire_id: u64,
    started: Instant,
    gateway_encode_ns: u64,
    slot: Arc<Mutex<RpcSlot>>,
    hub: Weak<RemotePgHub>,
    completed: bool,
}

struct RpcSlot {
    reply: Option<Result<RemotePgReply, PgError>>,
    waker: Option<Waker>,
}

impl RemoteRpcWaiter {
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<RemotePgReply, PgError>> {
        let mut guard = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(res) = guard.reply.take() {
            drop(guard);
            self.completed = true;
            if let Some(hub) = self.hub.upgrade() {
                let rtt_ns = duration_ns(self.started.elapsed());
                let (leader_work_ns, queue_wait_ns) = match &res {
                    Ok(
                        RemotePgReply::Wire {
                            leader_work_ns,
                            queue_wait_ns,
                            ..
                        }
                        | RemotePgReply::Ok {
                            leader_work_ns,
                            queue_wait_ns,
                        },
                    ) => (*leader_work_ns, *queue_wait_ns),
                    _ => (0, 0),
                };
                hub.metrics.record_client_hop(HopSample {
                    rtt_ns,
                    gateway_work_ns: self.gateway_encode_ns,
                    leader_work_ns,
                    queue_wait_ns,
                });
            }
            return Poll::Ready(res);
        }
        guard.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    /// Event-driven blocking wait used by synchronous helpers (multi-group reads / tests).
    pub fn wait_until(mut self, until: Instant) -> Result<RemotePgReply, PgError> {
        let wake = CondWake::new();
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        loop {
            match self.poll(&mut cx) {
                Poll::Ready(res) => return res,
                Poll::Pending => {
                    if !wake.wait_until(until) {
                        return Err(PgError::error(
                            SqlState::new("57014"),
                            "remote PG RPC timed out waiting for peer reply",
                        ));
                    }
                }
            }
        }
    }
}

impl Drop for RemoteRpcWaiter {
    fn drop(&mut self) {
        if !self.completed
            && let Some(hub) = self.hub.upgrade()
        {
            hub.cancel_pending(self.wire_id);
        }
    }
}

struct PendingEntry {
    peer: u64,
    slot: Arc<Mutex<RpcSlot>>,
}

struct ActiveRemoteSession {
    txn: Option<LocalGroupTxn>,
    expires_at: Instant,
}

/// Bounded FIFO idempotency cache mapping `(txn_id, req_id)` -> committed [`RemotePgReply`] so
/// retried `Commit` requests after transient link drops return the exact committed reply without
/// re-executing (`safe-to-rerun`, `CLAUDE.md §2`).
struct CompletedCache {
    entries: BTreeMap<(RemoteTxnId, u64), RemotePgReply>,
    order: VecDeque<(RemoteTxnId, u64)>,
    max_entries: usize,
}

impl CompletedCache {
    fn new(max_entries: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            order: VecDeque::new(),
            max_entries: max_entries.max(1),
        }
    }

    fn get(&self, txn_id: RemoteTxnId, req_id: u64) -> Option<RemotePgReply> {
        self.entries.get(&(txn_id, req_id)).cloned()
    }

    fn insert(&mut self, txn_id: RemoteTxnId, req_id: u64, reply: RemotePgReply) {
        let key = (txn_id, req_id);
        if let std::collections::btree_map::Entry::Occupied(mut entry) = self.entries.entry(key) {
            entry.insert(reply);
            return;
        }
        while self.entries.len() >= self.max_entries {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            } else {
                break;
            }
        }
        self.order.push_back(key);
        self.entries.insert(key, reply);
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

struct InboundJob {
    from: u64,
    wire_id: u64,
    request: RemotePgRequest,
    enqueued_at: Instant,
}

struct WorkerPoolState {
    queue: VecDeque<InboundJob>,
    stopped: bool,
    spawned: usize,
    max_workers: usize,
    max_queue: usize,
    threads: Vec<std::thread::JoinHandle<()>>,
}

/// Node-wide remote PostgreSQL execution hub bound to [`MuxPeerHub`] and [`PgDatabases`].
///
/// - **Zero idle overhead**: spawns `0` worker threads and `0` sockets at startup until the first
///   remote hop actually executes.
/// - **Bounded everywhere**: in-flight RPCs, active remote sessions, idempotency cache, and worker
///   queue are all bounded by `session_limit` (`CLAUDE.md §2`, `no-picked-constants`).
pub struct RemotePgHub {
    node_id: NodeId,
    deadline: Duration,
    max_sessions: usize,
    budget: Arc<Budget>,
    databases: Weak<PgDatabases>,
    peer_hub: Arc<MuxPeerHub>,
    next_txn_seq: AtomicU64,
    next_wire_id: AtomicU64,
    pending: Mutex<BTreeMap<u64, PendingEntry>>,
    active: Mutex<BTreeMap<RemoteTxnId, Arc<Mutex<ActiveRemoteSession>>>>,
    completed: Mutex<CompletedCache>,
    workers: Mutex<WorkerPoolState>,
    worker_cv: Condvar,
    stopped: AtomicBool,
    metrics: HopMetrics,
}

impl RemotePgHub {
    /// Creates a new idle [`RemotePgHub`] (spawning 0 background threads at startup).
    #[must_use]
    pub(crate) fn new(
        node_id: NodeId,
        deadline: Duration,
        session_limit: usize,
        budget: Arc<Budget>,
        databases: Weak<PgDatabases>,
        peer_hub: Arc<MuxPeerHub>,
    ) -> Arc<Self> {
        let max_sessions = session_limit.max(1);
        let hw_cores = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        let max_workers = hw_cores.min(max_sessions).max(1);
        Arc::new(Self {
            node_id,
            deadline,
            max_sessions,
            budget,
            databases,
            peer_hub,
            next_txn_seq: AtomicU64::new(1),
            next_wire_id: AtomicU64::new(1),
            pending: Mutex::new(BTreeMap::new()),
            active: Mutex::new(BTreeMap::new()),
            completed: Mutex::new(CompletedCache::new(max_sessions)),
            workers: Mutex::new(WorkerPoolState {
                queue: VecDeque::new(),
                stopped: false,
                spawned: 0,
                max_workers,
                max_queue: max_sessions,
                threads: Vec::new(),
            }),
            worker_cv: Condvar::new(),
            stopped: AtomicBool::new(false),
            metrics: HopMetrics::new(),
        })
    }

    /// Local node ID owning this hub.
    #[must_use]
    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Configured remote peer node IDs reachable over `MUX_PG_REMOTE`.
    #[must_use]
    pub fn peer_ids(&self) -> Vec<NodeId> {
        self.peer_hub.peer_ids().into_iter().map(NodeId).collect()
    }

    /// Allocates a cluster-unique [`RemoteTxnId`] originating from this node.
    #[must_use]
    pub fn next_txn_id(&self) -> RemoteTxnId {
        let seq = self.next_txn_seq.fetch_add(1, Ordering::Relaxed);
        RemoteTxnId {
            origin: self.node_id.0,
            seq,
        }
    }

    /// Exact count of currently open stateful remote transactions hosted by this node.
    #[must_use]
    pub fn active_remote_txns(&self) -> usize {
        self.reap_expired_sessions();
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Exact count of in-flight outbound remote RPCs waiting on replies from peers.
    #[must_use]
    pub fn pending_client_rpcs(&self) -> usize {
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Exact count of entries in the bounded commit idempotency cache.
    #[must_use]
    pub fn completed_cache_len(&self) -> usize {
        self.completed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Snapshot of per-hop remote CPU / latency telemetry (`relentless-ceiling`).
    #[must_use]
    pub fn telemetry(&self) -> RemoteHopTelemetrySnapshot {
        self.metrics.snapshot()
    }

    /// Maximum legal encoded frame byte length for `MUX_PG_REMOTE` (`check-your-boundaries`).
    #[must_use]
    pub(crate) fn max_frame_bytes(&self) -> usize {
        self.peer_hub.max_wire_bytes().max(amphora_api::REQUEST_MAX)
    }

    /// Sends one correlated [`RemotePgRequest`] to `peer` over `MUX_PG_REMOTE`, returning an
    /// event-driven [`RemoteRpcWaiter`] without blocking the caller's shard.
    pub fn send_request(
        self: &Arc<Self>,
        peer: NodeId,
        request: RemotePgRequest,
    ) -> Result<RemoteRpcWaiter, PgError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(PgError::error(
                ADMIN_SHUTDOWN,
                "remote PG execution hub is shutting down",
            ));
        }
        let started = Instant::now();
        let wire_id = self.next_wire_id.fetch_add(1, Ordering::Relaxed);
        let group = request.group;
        let frame = RemotePgFrame::Request { wire_id, request };
        let payload = postcard::to_allocvec(&frame).map_err(|err| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                format!("encoding remote PG request: {err}"),
            )
        })?;
        let max_bytes = self.max_frame_bytes();
        if payload.len() > max_bytes {
            return Err(PgError::error(
                SqlState::new("54000"),
                format!(
                    "remote PG request ({} bytes) exceeds frame limit ({max_bytes} bytes)",
                    payload.len()
                ),
            ));
        }
        let slot = Arc::new(Mutex::new(RpcSlot {
            reply: None,
            waker: None,
        }));
        {
            let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            if pending.len() >= self.max_sessions {
                return Err(PgError::error(
                    CONFIGURATION_LIMIT_EXCEEDED,
                    format!(
                        "too many in-flight remote PG requests (limit {})",
                        self.max_sessions
                    ),
                ));
            }
            pending.insert(
                wire_id,
                PendingEntry {
                    peer: peer.0,
                    slot: Arc::clone(&slot),
                },
            );
        }
        if let Err(err) = self.peer_hub.send_pg_remote(peer.0, group, payload) {
            self.cancel_pending(wire_id);
            return Err(PgError::error(
                SqlState::new("08006"),
                format!("sending remote PG request to node {}: {err}", peer.0),
            ));
        }
        let gateway_encode_ns = duration_ns(started.elapsed());
        Ok(RemoteRpcWaiter {
            wire_id,
            started,
            gateway_encode_ns,
            slot,
            hub: Arc::downgrade(self),
            completed: false,
        })
    }

    /// Sends a non-blocking fire-and-forget rollback for `txn_id` on client disconnect / `Drop`
    /// so the remote range leader releases its session, connection, and overlay immediately.
    pub fn send_abort_best_effort(
        &self,
        peer: NodeId,
        database: String,
        group: GroupId,
        txn_id: RemoteTxnId,
        req_id: u64,
    ) {
        if self.stopped.load(Ordering::Acquire) {
            return;
        }
        let wire_id = self.next_wire_id.fetch_add(1, Ordering::Relaxed);
        let frame = RemotePgFrame::Request {
            wire_id,
            request: RemotePgRequest {
                txn_id,
                req_id,
                database,
                group,
                role: String::new(),
                superuser: false,
                time_zone: "UTC".to_owned(),
                route_fences: Vec::new(),
                kind: RemoteReqKind::Rollback,
            },
        };
        if let Ok(payload) = postcard::to_allocvec(&frame) {
            let _ = self.peer_hub.send_pg_remote(peer.0, group, payload);
        }
    }

    /// Retries an idempotent [`RemotePgRequest`] (such as `Commit` or `Rollback`) across a
    /// transient peer link drop up to a bounded retry count derived from `deadline` (`safe-to-rerun`).
    pub fn send_idempotent_sync(
        self: &Arc<Self>,
        peer: NodeId,
        request: RemotePgRequest,
        until: Instant,
    ) -> Result<RemotePgReply, PgError> {
        let mut last_err: Option<PgError> = None;
        let max_tries = self.peer_hub.peer_ids().len().saturating_add(1);
        for _ in 0..max_tries {
            if Instant::now() >= until {
                break;
            }
            match self.send_request(peer, request.clone()) {
                Ok(waiter) => match waiter.wait_until(until) {
                    Ok(reply) => return Ok(reply),
                    Err(err) if err.code.code() == "08006" => {
                        last_err = Some(err);
                    }
                    Err(err) => return Err(err),
                },
                Err(err) if err.code.code() == "08006" => {
                    last_err = Some(err);
                }
                Err(err) => return Err(err),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            PgError::error(
                SqlState::new("08006"),
                format!("remote peer {} unavailable before deadline", peer.0),
            )
        }))
    }

    fn cancel_pending(&self, wire_id: u64) {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        pending.remove(&wire_id);
    }

    /// Fails every pending outbound RPC targeting disconnected `peer` so callers wake immediately
    /// instead of waiting for timeout (`event-driven`, `fail-safely`).
    pub(crate) fn on_peer_disconnected(&self, peer: u64) {
        let failed: Vec<Arc<Mutex<RpcSlot>>> = {
            let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            let ids: Vec<u64> = pending
                .iter()
                .filter_map(|(&id, entry)| if entry.peer == peer { Some(id) } else { None })
                .collect();
            let mut slots = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(entry) = pending.remove(&id) {
                    slots.push(entry.slot);
                }
            }
            slots
        };
        for slot in failed {
            let waker = {
                let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                guard.reply = Some(Err(PgError::error(
                    SqlState::new("08006"),
                    format!("remote PG peer {peer} link disconnected"),
                )));
                guard.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    /// Non-blocking inbound frame dispatch invoked by `daemon.rs::run_mux_pg_remote_loop`.
    /// Never blocks the `hyper-rt` shard waiting on SQL execution or Raft consensus!
    pub(crate) fn on_inbound_frame(self: &Arc<Self>, from: u64, group: GroupId, payload: &[u8]) {
        let frame: RemotePgFrame = match postcard::from_bytes(payload) {
            Ok(frame) => frame,
            Err(err) => {
                tracing::warn!(
                    target: TARGET,
                    event = "remote_frame_decode_failed",
                    from,
                    group = group.0,
                    error = %err,
                    "discarded malformed MUX_PG_REMOTE frame"
                );
                return;
            }
        };
        match frame {
            RemotePgFrame::Reply { wire_id, reply } => {
                let slot = self
                    .pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&wire_id)
                    .map(|e| e.slot);
                if let Some(slot) = slot {
                    let waker = {
                        let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                        guard.reply = Some(Ok(reply));
                        guard.waker.take()
                    };
                    if let Some(waker) = waker {
                        waker.wake();
                    }
                }
            }
            RemotePgFrame::Request { wire_id, request } => {
                self.dispatch_inbound_request(from, wire_id, request);
            }
        }
    }

    fn dispatch_inbound_request(
        self: &Arc<Self>,
        from: u64,
        wire_id: u64,
        request: RemotePgRequest,
    ) {
        if self.stopped.load(Ordering::Acquire) {
            self.send_reply(
                from,
                request.group,
                wire_id,
                RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                    ADMIN_SHUTDOWN,
                    "remote node is shutting down",
                ))),
            );
            return;
        }
        // Fast-path idempotency hit on `Commit` without taking a worker slot (`safe-to-rerun`).
        if matches!(request.kind, RemoteReqKind::Commit)
            && let Some(cached) = self
                .completed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(request.txn_id, request.req_id)
        {
            self.send_reply(from, request.group, wire_id, cached);
            return;
        }
        let job = InboundJob {
            from,
            wire_id,
            request,
            enqueued_at: Instant::now(),
        };
        let mut guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.stopped {
            let group = job.request.group;
            drop(guard);
            self.send_reply(
                from,
                group,
                wire_id,
                RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                    ADMIN_SHUTDOWN,
                    "remote node is shutting down",
                ))),
            );
            return;
        }
        if guard.queue.len() >= guard.max_queue {
            let group = job.request.group;
            let limit = guard.max_queue;
            drop(guard);
            self.send_reply(
                from,
                group,
                wire_id,
                RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                    SqlState::TOO_MANY_CONNECTIONS,
                    format!("remote PG worker queue full (limit {limit})"),
                ))),
            );
            return;
        }
        guard.queue.push_back(job);
        if guard.spawned < guard.max_workers && guard.queue.len() > guard.spawned {
            let hub = Arc::clone(self);
            let idx = guard.spawned;
            match std::thread::Builder::new()
                .name(format!("amphora.pg-remote-{idx}"))
                .spawn(move || hub.worker_loop())
            {
                Ok(handle) => {
                    guard.spawned = guard.spawned.saturating_add(1);
                    guard.threads.push(handle);
                }
                Err(err) => {
                    tracing::warn!(
                        target: TARGET,
                        event = "remote_worker_spawn_failed",
                        error = %err,
                        "failed spawning bounded remote PG worker"
                    );
                }
            }
        } else if guard.spawned == 0 {
            let hub = Arc::clone(self);
            match std::thread::Builder::new()
                .name("amphora.pg-remote-0".into())
                .spawn(move || hub.worker_loop())
            {
                Ok(handle) => {
                    guard.spawned = 1;
                    guard.threads.push(handle);
                }
                Err(err) => {
                    let dropped = guard.queue.pop_back();
                    drop(guard);
                    if let Some(job) = dropped {
                        self.send_reply(
                            job.from,
                            job.request.group,
                            job.wire_id,
                            RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                                SqlState::INTERNAL_ERROR,
                                format!("spawning remote PG worker: {err}"),
                            ))),
                        );
                    }
                    return;
                }
            }
        }
        self.worker_cv.notify_one();
    }

    fn worker_loop(self: Arc<Self>) {
        loop {
            let job = {
                let mut guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
                while guard.queue.is_empty() && !guard.stopped {
                    guard = self
                        .worker_cv
                        .wait(guard)
                        .unwrap_or_else(PoisonError::into_inner);
                }
                if guard.stopped && guard.queue.is_empty() {
                    return;
                }
                guard.queue.pop_front()
            };
            let Some(job) = job else {
                continue;
            };
            let queue_wait_ns = duration_ns(job.enqueued_at.elapsed());
            let group = job.request.group;
            let reply = self.handle_request(job.request, queue_wait_ns);
            self.metrics.record_server_hop();
            self.send_reply(job.from, group, job.wire_id, reply);
        }
    }

    fn send_reply(&self, to: u64, group: GroupId, wire_id: u64, reply: RemotePgReply) {
        let frame = RemotePgFrame::Reply { wire_id, reply };
        let Ok(payload) = postcard::to_allocvec(&frame) else {
            return;
        };
        let _ = self.peer_hub.send_pg_remote(to, group, payload);
    }

    fn reap_expired_sessions(&self) {
        let now = Instant::now();
        let expired: Vec<Arc<Mutex<ActiveRemoteSession>>> = {
            let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            let mut dead_keys = Vec::new();
            for (&id, slot) in active.iter() {
                if let Ok(guard) = slot.try_lock()
                    && guard.expires_at <= now
                {
                    dead_keys.push(id);
                }
            }
            let mut removed = Vec::with_capacity(dead_keys.len());
            for id in dead_keys {
                if let Some(slot) = active.remove(&id) {
                    removed.push(slot);
                }
            }
            removed
        };
        for slot in expired {
            let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
            let _ = guard.txn.take();
        }
    }

    fn handle_request(&self, req: RemotePgRequest, queue_wait_ns: u64) -> RemotePgReply {
        let work_start = Instant::now();
        self.reap_expired_sessions();
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);

        match req.kind {
            RemoteReqKind::Rollback => {
                let removed = self
                    .active
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&req.txn_id);
                if let Some(slot) = removed {
                    let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                    if let Some(txn) = guard.txn.take() {
                        let _ = txn.rollback(until);
                    }
                }
                RemotePgReply::Ok {
                    leader_work_ns: duration_ns(work_start.elapsed()),
                    queue_wait_ns,
                }
            }
            RemoteReqKind::Commit => {
                if let Some(cached) = self
                    .completed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(req.txn_id, req.req_id)
                {
                    return cached;
                }
                let removed = self
                    .active
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&req.txn_id);
                let Some(slot) = removed else {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("25000"),
                        "remote transaction no longer exists (expired or already ended)",
                    )));
                };
                let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                let Some(mut txn) = guard.txn.take() else {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("25000"),
                        "remote transaction already ended",
                    )));
                };
                drop(guard);
                txn.merge_fences(&req.route_fences);
                let reply = match txn.commit(until) {
                    Ok((bytes, exec_work_ns)) => {
                        if let Some(err) = extract_wire_error(&bytes) {
                            if is_stale_range_pg_error(&err) {
                                RemotePgReply::StaleRange {
                                    message: err.message,
                                }
                            } else {
                                RemotePgReply::Wire {
                                    bytes,
                                    leader_work_ns: exec_work_ns,
                                    queue_wait_ns,
                                }
                            }
                        } else {
                            RemotePgReply::Wire {
                                bytes,
                                leader_work_ns: exec_work_ns,
                                queue_wait_ns,
                            }
                        }
                    }
                    Err(err) => {
                        if is_stale_range_pg_error(&err) {
                            RemotePgReply::StaleRange {
                                message: err.message,
                            }
                        } else {
                            RemotePgReply::PgError(WirePgError::from_pg(&err))
                        }
                    }
                };
                self.completed
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(req.txn_id, req.req_id, reply.clone());
                reply
            }
            RemoteReqKind::Exec { stmt } => {
                let slot = self
                    .active
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(&req.txn_id)
                    .cloned();
                let Some(slot) = slot else {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("25000"),
                        "remote transaction no longer exists (expired or already ended)",
                    )));
                };
                let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                guard.expires_at = until;
                let Some(txn) = guard.txn.as_mut() else {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::new("25000"),
                        "remote transaction already ended",
                    )));
                };
                if txn.group != req.group {
                    return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!(
                            "cross-group transaction ({} -> {}) requires Parallel Commits",
                            txn.group.0, req.group.0
                        ),
                    )));
                }
                txn.merge_fences(&req.route_fences);
                match txn.exec_stmt(&stmt, until) {
                    Ok((bytes, exec_work_ns)) => RemotePgReply::Wire {
                        bytes,
                        leader_work_ns: exec_work_ns,
                        queue_wait_ns,
                    },
                    Err(err) => RemotePgReply::PgError(WirePgError::from_pg(&err)),
                }
            }
            RemoteReqKind::Autocommit { stmt } => {
                let runtime = match self.resolve_local_leader_runtime(req.group, true) {
                    Ok(rt) => rt,
                    Err(reply) => return reply,
                };
                let mut txn = match LocalGroupTxn::open(
                    req.group,
                    &runtime,
                    &self.budget,
                    &req.role,
                    req.superuser,
                    &req.time_zone,
                    req.route_fences,
                ) {
                    Ok(txn) => txn,
                    Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
                };
                match txn.exec_stmt(&stmt, until) {
                    Ok((bytes, exec_work_ns)) => {
                        if let Some(err) = extract_wire_error(&bytes) {
                            if is_stale_range_pg_error(&err) {
                                RemotePgReply::StaleRange {
                                    message: err.message,
                                }
                            } else if is_not_leader_pg_error(&err) {
                                RemotePgReply::NotLeader {
                                    leader: self.current_leader_hint(req.group),
                                }
                            } else {
                                RemotePgReply::Wire {
                                    bytes,
                                    leader_work_ns: exec_work_ns,
                                    queue_wait_ns,
                                }
                            }
                        } else {
                            RemotePgReply::Wire {
                                bytes,
                                leader_work_ns: exec_work_ns,
                                queue_wait_ns,
                            }
                        }
                    }
                    Err(err) => {
                        if is_stale_range_pg_error(&err) {
                            RemotePgReply::StaleRange {
                                message: err.message,
                            }
                        } else if is_not_leader_pg_error(&err) {
                            RemotePgReply::NotLeader {
                                leader: self.current_leader_hint(req.group),
                            }
                        } else {
                            RemotePgReply::PgError(WirePgError::from_pg(&err))
                        }
                    }
                }
            }
            RemoteReqKind::ReadQuery { stmt } => {
                let runtime = match self.resolve_local_leader_runtime(req.group, true) {
                    Ok(rt) => rt,
                    Err(reply) => return reply,
                };
                let mut txn = match LocalGroupTxn::open(
                    req.group,
                    &runtime,
                    &self.budget,
                    &req.role,
                    req.superuser,
                    &req.time_zone,
                    Vec::new(),
                ) {
                    Ok(txn) => txn,
                    Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
                };
                match txn.exec_stmt(&stmt, until) {
                    Ok((bytes, exec_work_ns)) => {
                        if let Some(err) = extract_wire_error(&bytes)
                            && is_not_leader_pg_error(&err)
                        {
                            RemotePgReply::NotLeader {
                                leader: self.current_leader_hint(req.group),
                            }
                        } else {
                            RemotePgReply::Wire {
                                bytes,
                                leader_work_ns: exec_work_ns,
                                queue_wait_ns,
                            }
                        }
                    }
                    Err(err) => {
                        if is_not_leader_pg_error(&err) {
                            RemotePgReply::NotLeader {
                                leader: self.current_leader_hint(req.group),
                            }
                        } else {
                            RemotePgReply::PgError(WirePgError::from_pg(&err))
                        }
                    }
                }
            }
            RemoteReqKind::BeginAndExec {
                stmt,
                isolation,
                read_only,
            } => {
                let runtime = match self.resolve_local_leader_runtime(req.group, !read_only) {
                    Ok(rt) => rt,
                    Err(reply) => return reply,
                };
                let mut txn = match LocalGroupTxn::open(
                    req.group,
                    &runtime,
                    &self.budget,
                    &req.role,
                    req.superuser,
                    &req.time_zone,
                    req.route_fences,
                ) {
                    Ok(txn) => txn,
                    Err(err) => return RemotePgReply::PgError(WirePgError::from_pg(&err)),
                };
                let begin_work = match txn.begin_explicit(isolation, read_only, until) {
                    Ok(w) => w,
                    Err(err) => {
                        if is_not_leader_pg_error(&err) {
                            return RemotePgReply::NotLeader {
                                leader: self.current_leader_hint(req.group),
                            };
                        }
                        return RemotePgReply::PgError(WirePgError::from_pg(&err));
                    }
                };
                let (bytes, exec_work) = match txn.exec_stmt(&stmt, until) {
                    Ok(pair) => pair,
                    Err(err) => {
                        let _ = txn.rollback(until);
                        if is_stale_range_pg_error(&err) {
                            return RemotePgReply::StaleRange {
                                message: err.message,
                            };
                        }
                        if is_not_leader_pg_error(&err) {
                            return RemotePgReply::NotLeader {
                                leader: self.current_leader_hint(req.group),
                            };
                        }
                        return RemotePgReply::PgError(WirePgError::from_pg(&err));
                    }
                };
                if let Some(err) = extract_wire_error(&bytes) {
                    if is_stale_range_pg_error(&err) {
                        let _ = txn.rollback(until);
                        return RemotePgReply::StaleRange {
                            message: err.message,
                        };
                    }
                    if is_not_leader_pg_error(&err) {
                        let _ = txn.rollback(until);
                        return RemotePgReply::NotLeader {
                            leader: self.current_leader_hint(req.group),
                        };
                    }
                }
                let slot = Arc::new(Mutex::new(ActiveRemoteSession {
                    txn: Some(txn),
                    expires_at: until,
                }));
                {
                    let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
                    if active.len() >= self.max_sessions && !active.contains_key(&req.txn_id) {
                        drop(active);
                        if let Some(txn) = slot
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .txn
                            .take()
                        {
                            let _ = txn.rollback(until);
                        }
                        return RemotePgReply::PgError(WirePgError::from_pg(&PgError::error(
                            SqlState::TOO_MANY_CONNECTIONS,
                            format!(
                                "too many active remote PG transactions on node {} (limit {})",
                                self.node_id.0, self.max_sessions
                            ),
                        )));
                    }
                    active.insert(req.txn_id, slot);
                }
                RemotePgReply::Wire {
                    bytes,
                    leader_work_ns: begin_work.saturating_add(exec_work),
                    queue_wait_ns,
                }
            }
        }
    }

    fn current_leader_hint(&self, group: GroupId) -> Option<u64> {
        let dbs = self.databases.upgrade()?;
        let rt = dbs.group_runtime(group)?;
        let st = rt.replica.as_ref()?.status().ok()?;
        if st.leader != 0 && st.leader != self.node_id.0 {
            Some(st.leader)
        } else {
            None
        }
    }

    fn resolve_local_leader_runtime(
        &self,
        group: GroupId,
        require_leader: bool,
    ) -> Result<Arc<PgRuntime>, RemotePgReply> {
        let Some(dbs) = self.databases.upgrade() else {
            return Err(RemotePgReply::PgError(WirePgError::from_pg(
                &PgError::error(ADMIN_SHUTDOWN, "database registry closed"),
            )));
        };
        let Some(rt) = dbs.group_runtime(group) else {
            return Err(RemotePgReply::NotLeader { leader: None });
        };
        if require_leader && let Some(replica) = &rt.replica {
            match replica.status() {
                Ok(st) if st.fenced.is_none() && st.leader == self.node_id.0 => {}
                Ok(st) => {
                    return Err(RemotePgReply::NotLeader {
                        leader: if st.leader != 0 {
                            Some(st.leader)
                        } else {
                            None
                        },
                    });
                }
                Err(_) => return Err(RemotePgReply::NotLeader { leader: None }),
            }
        }
        Ok(rt)
    }

    /// Stops all remote workers cleanly, wakes every pending RPC with `57P01`, and drops all
    /// active remote transaction handles (`cleanup`, `fail-safely`).
    pub(crate) fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        let threads = {
            let mut guard = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
            guard.stopped = true;
            guard.queue.clear();
            self.worker_cv.notify_all();
            std::mem::take(&mut guard.threads)
        };
        for handle in threads {
            let _ = handle.join();
        }
        let pending_slots: Vec<Arc<Mutex<RpcSlot>>> = {
            let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *pending)
                .into_values()
                .map(|e| e.slot)
                .collect()
        };
        for slot in pending_slots {
            let waker = {
                let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
                guard.reply = Some(Err(PgError::error(
                    ADMIN_SHUTDOWN,
                    "remote PG execution hub stopped",
                )));
                guard.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
        let active_slots: Vec<Arc<Mutex<ActiveRemoteSession>>> = {
            let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *active).into_values().collect()
        };
        for slot in active_slots {
            let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
            let _ = guard.txn.take();
        }
    }
}

impl Drop for RemotePgHub {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Returns `true` when a [`PgError`] represents a Raft `NotLeader` refusal.
#[must_use]
pub(crate) fn is_not_leader_pg_error(err: &PgError) -> bool {
    err.code.code() == "25006" && err.message == "replica is not leader"
}

/// Returns `true` when a [`PgError`] represents a Raft-apply `StaleRange` fence refusal.
#[must_use]
pub(crate) fn is_stale_range_pg_error(err: &PgError) -> bool {
    err.code.code() == "40001"
        && (err.message.contains("stale_range")
            || err
                .detail
                .as_deref()
                .is_some_and(|d| d.contains("stale_range")))
}

/// Helper checking a [`amphora_api::Refusal`] directly via `replication::is_stale_range_refusal`.
#[must_use]
pub fn refusal_is_stale_range(refusal: &amphora_api::Refusal) -> bool {
    is_stale_range_refusal(refusal)
}

/// Decodes a PostgreSQL `RowDescription` + `DataRow` wire reply from one shard into column
/// metadata + text cell values for clean read-only multi-group scatter-gather (`Local` scans and
/// ungrouped `SUM`/`COUNT`/`MIN`/`MAX`).
#[derive(Debug, Clone)]
pub struct WireColumnDesc {
    pub name: String,
    pub table_oid: u32,
    pub attnum: i16,
    pub type_oid: u32,
    pub type_len: i16,
    pub type_mod: i32,
    pub format: i16,
}

#[derive(Debug, Clone)]
pub struct DecodedWireResult {
    pub columns: Vec<WireColumnDesc>,
    pub rows: Vec<Vec<Option<String>>>,
}

pub fn decode_wire_select_result(wire_bytes: &[u8]) -> Result<DecodedWireResult, PgError> {
    if let Some(err) = extract_wire_error(wire_bytes) {
        return Err(err);
    }
    let mut columns = Vec::new();
    let mut rows = Vec::new();
    let mut off = 0usize;
    while let Some(&tag) = wire_bytes.get(off) {
        let len_start = off
            .checked_add(1)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "wire offset overflow"))?;
        let len_end = off
            .checked_add(5)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "wire offset overflow"))?;
        let len_slice = wire_bytes
            .get(len_start..len_end)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated wire header"))?;
        let len_bytes: [u8; 4] = len_slice
            .try_into()
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "invalid wire length"))?;
        let frame_len = usize::try_from(u32::from_be_bytes(len_bytes))
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "wire length overflow"))?;
        let body_len = frame_len
            .checked_sub(4)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "wire frame below 4 bytes"))?;
        let frame_end = len_end
            .checked_add(body_len)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "wire frame end overflow"))?;
        let body = wire_bytes
            .get(len_end..frame_end)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated wire body"))?;
        match tag {
            b'T' => {
                columns = parse_row_description(body)?;
            }
            b'D' => {
                rows.push(parse_data_row(body)?);
            }
            _ => {}
        }
        off = frame_end;
    }
    Ok(DecodedWireResult { columns, rows })
}

fn parse_row_description(body: &[u8]) -> Result<Vec<WireColumnDesc>, PgError> {
    let count_slice = body
        .get(0..2)
        .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated RowDescription"))?;
    let count_bytes: [u8; 2] = count_slice
        .try_into()
        .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "invalid RowDescription count"))?;
    let count = usize::from(u16::from_be_bytes(count_bytes));
    let mut pos = 2usize;
    let mut cols = Vec::with_capacity(count);
    for _ in 0..count {
        let rest = body
            .get(pos..)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated column name"))?;
        let nul = rest
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "unterminated column name"))?;
        let name = String::from_utf8_lossy(rest.get(..nul).unwrap_or_default()).into_owned();
        pos = pos
            .checked_add(nul)
            .and_then(|p| p.checked_add(1))
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "RowDescription overflow"))?;
        let meta_end = pos
            .checked_add(18)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "RowDescription overflow"))?;
        let meta = body
            .get(pos..meta_end)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated column meta"))?;
        let u32_at = |o: usize| -> Result<u32, PgError> {
            let end = o
                .checked_add(4)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "meta offset overflow"))?;
            let slice = meta
                .get(o..end)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated u32"))?;
            let bytes: [u8; 4] = slice
                .try_into()
                .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "bad u32"))?;
            Ok(u32::from_be_bytes(bytes))
        };
        let i16_at = |o: usize| -> Result<i16, PgError> {
            let end = o
                .checked_add(2)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "meta offset overflow"))?;
            let slice = meta
                .get(o..end)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated i16"))?;
            let bytes: [u8; 2] = slice
                .try_into()
                .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "bad i16"))?;
            Ok(i16::from_be_bytes(bytes))
        };
        let i32_at = |o: usize| -> Result<i32, PgError> {
            let end = o
                .checked_add(4)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "meta offset overflow"))?;
            let slice = meta
                .get(o..end)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated i32"))?;
            let bytes: [u8; 4] = slice
                .try_into()
                .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "bad i32"))?;
            Ok(i32::from_be_bytes(bytes))
        };
        cols.push(WireColumnDesc {
            name,
            table_oid: u32_at(0)?,
            attnum: i16_at(4)?,
            type_oid: u32_at(6)?,
            type_len: i16_at(10)?,
            type_mod: i32_at(12)?,
            format: i16_at(16)?,
        });
        pos = meta_end;
    }
    Ok(cols)
}

fn parse_data_row(body: &[u8]) -> Result<Vec<Option<String>>, PgError> {
    let count_slice = body
        .get(0..2)
        .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated DataRow"))?;
    let count_bytes: [u8; 2] = count_slice
        .try_into()
        .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "invalid DataRow count"))?;
    let count = usize::from(u16::from_be_bytes(count_bytes));
    let mut pos = 2usize;
    let mut row = Vec::with_capacity(count);
    for _ in 0..count {
        let len_end = pos
            .checked_add(4)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "DataRow offset overflow"))?;
        let len_slice = body
            .get(pos..len_end)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated DataRow len"))?;
        let len_bytes: [u8; 4] = len_slice
            .try_into()
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "invalid DataRow len"))?;
        let len = i32::from_be_bytes(len_bytes);
        pos = len_end;
        if len < 0 {
            row.push(None);
        } else {
            let n = usize::try_from(len)
                .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "negative DataRow len"))?;
            let val_end = pos
                .checked_add(n)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "DataRow end overflow"))?;
            let bytes = body
                .get(pos..val_end)
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "truncated DataRow val"))?;
            row.push(Some(String::from_utf8_lossy(bytes).into_owned()));
            pos = val_end;
        }
    }
    Ok(row)
}

/// Encodes `RowDescription`, `DataRow`s, and `CommandComplete("SELECT N")` onto `out`.
pub fn encode_wire_select_result(
    columns: &[WireColumnDesc],
    rows: &[Vec<Option<String>>],
    include_row_description: bool,
    out: &mut Vec<u8>,
) -> Result<(), PgError> {
    if include_row_description && !columns.is_empty() {
        wire::message(out, b'T', |buf| {
            let count = i16::try_from(columns.len()).unwrap_or(i16::MAX);
            buf.extend_from_slice(&count.to_be_bytes());
            for col in columns.iter().take(usize::try_from(count).unwrap_or(0)) {
                buf.extend_from_slice(col.name.as_bytes());
                buf.push(0);
                buf.extend_from_slice(&col.table_oid.to_be_bytes());
                buf.extend_from_slice(&col.attnum.to_be_bytes());
                buf.extend_from_slice(&col.type_oid.to_be_bytes());
                buf.extend_from_slice(&col.type_len.to_be_bytes());
                buf.extend_from_slice(&col.type_mod.to_be_bytes());
                buf.extend_from_slice(&col.format.to_be_bytes());
            }
        })?;
    }
    for row in rows {
        wire::message(out, b'D', |buf| {
            let count = i16::try_from(row.len()).unwrap_or(i16::MAX);
            buf.extend_from_slice(&count.to_be_bytes());
            for cell in row.iter().take(usize::try_from(count).unwrap_or(0)) {
                match cell {
                    None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(text) => {
                        let n = i32::try_from(text.len()).unwrap_or(i32::MAX);
                        buf.extend_from_slice(&n.to_be_bytes());
                        let take = usize::try_from(n).unwrap_or(0);
                        buf.extend_from_slice(text.as_bytes().get(..take).unwrap_or_default());
                    }
                }
            }
        })?;
    }
    let tag = format!("SELECT {}", rows.len());
    wire::message(out, b'C', |buf| {
        buf.extend_from_slice(tag.as_bytes());
        buf.push(0);
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::catalog::TableRangeEpoch;
    use crate::reshard::Span;

    #[test]
    fn w49_2_completed_cache_deduplicates_and_evicts_bounded_fifo() {
        let mut cache = CompletedCache::new(2);
        let t1 = RemoteTxnId { origin: 1, seq: 1 };
        let t2 = RemoteTxnId { origin: 1, seq: 2 };
        let t3 = RemoteTxnId { origin: 1, seq: 3 };
        let r1 = RemotePgReply::Ok {
            leader_work_ns: 10,
            queue_wait_ns: 2,
        };
        let r2 = RemotePgReply::Ok {
            leader_work_ns: 20,
            queue_wait_ns: 3,
        };
        let r3 = RemotePgReply::Ok {
            leader_work_ns: 30,
            queue_wait_ns: 4,
        };
        cache.insert(t1, 7, r1.clone());
        cache.insert(t2, 8, r2.clone());
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.get(t1, 7), Some(r1));
        cache.insert(t3, 9, r3.clone());
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.get(t1, 7), None);
        assert_eq!(cache.get(t2, 8), Some(r2));
        assert_eq!(cache.get(t3, 9), Some(r3));
    }

    #[test]
    fn w49_2_remote_frame_roundtrips_with_route_fences() {
        let req = RemotePgRequest {
            txn_id: RemoteTxnId { origin: 2, seq: 42 },
            req_id: 9,
            database: "app".to_owned(),
            group: GroupId(3),
            role: "amphora".to_owned(),
            superuser: true,
            time_zone: "UTC".to_owned(),
            route_fences: vec![RouteFence {
                table_id: 16384,
                span: Span::new(100, 200).unwrap(),
                epoch: TableRangeEpoch {
                    version: 3,
                    conf_version: 1,
                },
            }],
            kind: RemoteReqKind::BeginAndExec {
                stmt: RemoteStmt::Simple {
                    sql: "UPDATE pgbench_accounts SET abalance = abalance + 1 WHERE aid = 150"
                        .to_owned(),
                },
                isolation: RemoteIsolation::ReadCommitted,
                read_only: false,
            },
        };
        let frame = RemotePgFrame::Request {
            wire_id: 77,
            request: req.clone(),
        };
        let encoded = postcard::to_allocvec(&frame).unwrap();
        let decoded: RemotePgFrame = postcard::from_bytes(&encoded).unwrap();
        assert_eq!(decoded, frame);
    }

    #[test]
    fn w49_2_wire_select_result_roundtrips_rows_and_nulls() {
        let cols = vec![
            WireColumnDesc {
                name: "aid".to_owned(),
                table_oid: 16384,
                attnum: 1,
                type_oid: 23,
                type_len: 4,
                type_mod: -1,
                format: 0,
            },
            WireColumnDesc {
                name: "abalance".to_owned(),
                table_oid: 16384,
                attnum: 2,
                type_oid: 23,
                type_len: 4,
                type_mod: -1,
                format: 0,
            },
        ];
        let rows = vec![
            vec![Some("10".to_owned()), Some("500".to_owned())],
            vec![Some("75000".to_owned()), None],
        ];
        let mut wire = Vec::new();
        encode_wire_select_result(&cols, &rows, true, &mut wire).unwrap();
        let decoded = decode_wire_select_result(&wire).unwrap();
        assert_eq!(decoded.columns.len(), 2);
        assert_eq!(decoded.columns[0].name, "aid");
        assert_eq!(decoded.columns[1].name, "abalance");
        assert_eq!(decoded.rows, rows);
    }
}
