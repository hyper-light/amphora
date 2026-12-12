//! Strict-eligibility, event-driven PostgreSQL 19 autocommit `INSERT` coalescer (W4-D3b).
//!
//! When no durable commit is in flight, an eligible autocommit `INSERT` dispatches immediately
//! with zero timer wait. Concurrent eligible autocommit `INSERT`s arriving while a prior commit
//! (`F_FULLFSYNC` / `fdatasync`) is in flight accumulate in a `Budget`-bounded (`Use::Queues`)
//! wave keyed by resolved `(database_id, namespace_oid, relation_oid, target_columns,
//! conflict_mode, effective_role, search_path, schema_version)`.
//!
//! When the worker takes its fair FIFO turn from [`super::execute::Committer`], it drains all
//! queued entries for the front wave key into one `Connection::bulk_insert_rows` call and one
//! commit. On versioned storage that commit is made at deferred sync and the worker goes on to the
//! next wave; each client's answer waits for the flush in its session, as any commit's does
//! (docs/design/postgres.md, section 12). If a batch hits a row/constraint error, an iterative (non-recursive)
//! arrival-order savepoint binary split isolates offending clients with their exact PostgreSQL 19
//! SQLSTATEs while committing every valid client in strict arrival order.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

use amphora_engine::schema::{IndexState, Schema};
use amphora_engine::storage::versioned::switch::DurableFence;
use amphora_engine::{BulkInsertOpts, Connection, FkCheckMode, LimboError, MAIN_DB_ID, Value};
use amphora_engine_parser::ast::{
    self as engine_ast, Expr as EngineExpr, Literal as EngineLiteral, ResolveType, UnaryOperator,
};
use amphora_pg_analysis::Query as AnalyzedQuery;
use amphora_pg_analysis::expr::{ExprId, ExprKind, Exprs};
use amphora_pg_analysis::stmt::Command;
use amphora_pg_catalog::data::type_oid;
use amphora_pg_parser::tree::{Node, NodeId, SelectStmt, Tree};

use super::execute::{CommitRunner, Committer, Database, DbOpener, PoolShared, engine};
use super::portal::stored_row_bytes;
use super::wire::{PgError, SqlState};
use crate::memory::{Budget, Charge, Use};

const TARGET: &str = "amphora.postgres.coalesce";

/// Conflict handling mode included in [`WaveKey`].
/// V1 coalesces plain `INSERT` only; `ON CONFLICT DO UPDATE` and `ON CONFLICT DO NOTHING` fail
/// closed at the eligibility boundary so inter-client SQLSTATE `21000` leakage is impossible.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum ConflictMode {
    Plain,
}

/// Canonical wave key: concurrent autocommit inserts coalesce only when every field matches.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct WaveKey {
    pub(super) database_id: usize,
    pub(super) namespace_oid: u32,
    pub(super) relation_oid: u32,
    pub(super) table_name: String,
    pub(super) columns: Vec<String>,
    pub(super) conflict_mode: ConflictMode,
    pub(super) effective_role: String,
    pub(super) search_path: Vec<u32>,
    pub(super) schema_version: u32,
    pub(super) foreign_keys_enabled: bool,
}

impl WaveKey {
    fn heap_bytes(&self) -> usize {
        let cols_bytes = self
            .columns
            .iter()
            .map(|c| std::mem::size_of::<String>().saturating_add(c.len()))
            .fold(0usize, usize::saturating_add);
        std::mem::size_of::<Self>()
            .saturating_add(self.table_name.len())
            .saturating_add(cols_bytes)
            .saturating_add(self.effective_role.len())
            .saturating_add(std::mem::size_of_val(self.search_path.as_slice()))
    }
}

/// Precomputed per-row transient staging costs inside `Connection::bulk_insert_rows` for exact
/// `Budget` (`Use::Queues`) accounting without re-inspecting the schema on submission.
#[derive(Debug, Clone, Copy)]
pub(super) struct TableStaging {
    pub(super) schema_version: u32,
    pub(super) table_col_count: usize,
    pub(super) index_count: usize,
    pub(super) tracks_raw_rowids: bool,
    pub(super) omitted_default_bytes: usize,
}

impl TableStaging {
    pub(super) fn row_charge_bytes(&self, values: &[Value]) -> usize {
        let stored = stored_row_bytes(values);
        let materialized = self
            .table_col_count
            .saturating_mul(std::mem::size_of::<Value>())
            .saturating_add(self.omitted_default_bytes);
        let raw_rowid =
            usize::from(self.tracks_raw_rowids).saturating_mul(std::mem::size_of::<Value>());
        let sort_orders = 1usize
            .saturating_add(self.index_count)
            .saturating_mul(std::mem::size_of::<usize>());
        std::mem::size_of::<RequestSlot>()
            .saturating_add(std::mem::size_of::<WaveEntry>())
            .saturating_add(stored.saturating_mul(2))
            .saturating_add(materialized)
            .saturating_add(raw_rowid)
            .saturating_add(std::mem::size_of::<i64>())
            .saturating_add(sort_orders)
    }
}

/// Observable coalescer counters for non-vacuous tests and diagnostics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CoalescerStats {
    pub waves_committed: u64,
    pub rows_committed: u64,
    pub binary_splits: u64,
    pub fallbacks: u64,
    pub budget_refusals: u64,
}

#[derive(Default)]
struct AtomicStats {
    waves_committed: AtomicU64,
    rows_committed: AtomicU64,
    binary_splits: AtomicU64,
    fallbacks: AtomicU64,
    budget_refusals: AtomicU64,
}

impl AtomicStats {
    fn snapshot(&self) -> CoalescerStats {
        CoalescerStats {
            waves_committed: self.waves_committed.load(Ordering::Acquire),
            rows_committed: self.rows_committed.load(Ordering::Acquire),
            binary_splits: self.binary_splits.load(Ordering::Acquire),
            fallbacks: self.fallbacks.load(Ordering::Acquire),
            budget_refusals: self.budget_refusals.load(Ordering::Acquire),
        }
    }
}

/// Copyable handle to a slot in the coalescer's flat slab (zero `Arc` or heap allocation per
/// request).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CoalesceTicket {
    slot_id: usize,
    generation: u64,
}

/// Terminal outcome of one coalesced autocommit `INSERT`.
pub(super) enum CoalesceOutcome {
    /// Committed with exact rows affected; its answer leaves once `fence` is durable.
    Committed { rows: u64, fence: DurableFence },
    /// Deterministic row/constraint error isolated to this client by binary split.
    RowError(PgError),
    /// Wave rows executed cleanly, then durable `COMMIT` failed; nothing in the wave committed.
    CommitError(PgError),
    /// Retryable / non-coalesceable condition (`RowTaken` lock wait, concurrent DDL
    /// `schema_version` drift, transient MVCC conflict): returns owned row values so the caller
    /// runs cleanly on its own session connection.
    Fallback(Vec<Value>),
    /// Commit worker unwound mid-wave; connection must be retired with FATAL `XX000`.
    WorkerUnwound,
    /// Pool is shutting down or could not spawn a worker.
    NoWorker(String),
}

/// Explicit per-slot lifecycle state machine (`no-implicit-states`).
/// `_charge` fields are declared LAST so owned buffers drop before refunding `Budget`.
enum SlotPhase {
    Free {
        next_free: Option<usize>,
    },
    Queued {
        values: Vec<Value>,
        waker: Option<Waker>,
        _charge: Option<Charge>,
    },
    InFlight {
        waker: Option<Waker>,
    },
    Abandoned,
    Ready {
        outcome: CoalesceOutcome,
        _charge: Option<Charge>,
    },
}

struct RequestSlot {
    generation: u64,
    phase: SlotPhase,
}

/// Queued requests sharing one [`WaveKey`].
/// `_key_charge` is declared LAST so `entries` drop before refunding the bucket key's charge.
struct PendingBucket {
    entries: VecDeque<(usize, u64)>,
    _key_charge: Option<Charge>,
}

struct CoalescerState {
    slots: Vec<RequestSlot>,
    free_head: Option<usize>,
    in_use: usize,
    pending: BTreeMap<Arc<WaveKey>, PendingBucket>,
    fifo_order: VecDeque<Arc<WaveKey>>,
    wave_scheduled: bool,
    closed: bool,
}

/// One client's row drained into the active wave on the worker thread.
/// `_charge` is declared LAST so `values` frees before refunding `Budget`.
struct WaveEntry {
    slot_id: usize,
    generation: u64,
    values: Vec<Value>,
    _charge: Option<Charge>,
}

impl AsRef<[Value]> for WaveEntry {
    fn as_ref(&self) -> &[Value] {
        &self.values
    }
}

/// Per-entry execution result prior to durable `COMMIT`.
enum EntryResult {
    Pending,
    Inserted(u64),
    RowError(PgError),
    Fallback,
}

/// Reusable staging buffers owned by the single active wave worker to eliminate per-wave
/// connection setup and `Vec` reallocations across bursts while shrinking cleanly when idle.
struct WaveScratch {
    conn: Option<Arc<Connection>>,
    last_schema_version: Option<u32>,
    entries: Vec<WaveEntry>,
    outcomes: Vec<EntryResult>,
    split_stack: Vec<(usize, usize)>,
    wakers: Vec<Waker>,
    to_drop: Vec<(Vec<Value>, Option<Charge>)>,
}

impl WaveScratch {
    fn new() -> Self {
        Self {
            conn: None,
            last_schema_version: None,
            entries: Vec::new(),
            outcomes: Vec::new(),
            split_stack: Vec::new(),
            wakers: Vec::new(),
            to_drop: Vec::new(),
        }
    }

    fn shrink_on_idle(&mut self) {
        self.entries.clear();
        self.entries.shrink_to_fit();
        self.outcomes.clear();
        self.outcomes.shrink_to_fit();
        self.split_stack.clear();
        self.split_stack.shrink_to_fit();
        self.wakers.clear();
        self.wakers.shrink_to_fit();
        self.to_drop.clear();
        self.to_drop.shrink_to_fit();
    }
}

pub(super) struct CoalescerInner {
    opener: DbOpener,
    /// Whether waves commit at deferred sync, their answers waiting on the flush: the engine's own
    /// `COMMIT` does, a test's stand-in commits as it likes.
    deferred: bool,
    pool: Arc<PoolShared>,
    budget: Arc<Budget>,
    max_slots: usize,
    state: Mutex<CoalescerState>,
    scratch: Mutex<WaveScratch>,
    stats: AtomicStats,
}

/// Shared handle to the event-driven PostgreSQL autocommit `INSERT` coalescer.
/// Holds a clone of [`Committer`] so callers keep the commit pool alive without creating an
/// `Arc` cycle or letting worker threads run `Committer`'s join-on-drop.
#[derive(Clone)]
pub struct Coalescer {
    inner: Arc<CoalescerInner>,
    _committer: Committer,
}

impl Coalescer {
    /// Creates a coalescer backed by `database`, sharing `committer`'s fair FIFO worker queue
    /// and bounded by `budget` (`Use::Queues`) and `max_connections`.
    #[must_use]
    pub fn new(
        database: &Database,
        committer: Committer,
        budget: Arc<Budget>,
        max_connections: usize,
    ) -> Self {
        let pool = committer.pool_shared();
        let inner = Arc::new(CoalescerInner {
            opener: database.clone_opener(),
            deferred: committer.runs_engine_commit(),
            pool,
            budget,
            max_slots: max_connections.max(1),
            state: Mutex::new(CoalescerState {
                slots: Vec::new(),
                free_head: None,
                in_use: 0,
                pending: BTreeMap::new(),
                fifo_order: VecDeque::new(),
                wave_scheduled: false,
                closed: false,
            }),
            scratch: Mutex::new(WaveScratch::new()),
            stats: AtomicStats::default(),
        });
        Self {
            inner,
            _committer: committer,
        }
    }

    /// Snapshot of observable coalescing counters.
    #[must_use]
    pub fn stats(&self) -> CoalescerStats {
        self.inner.stats.snapshot()
    }

    /// Submits one eligible autocommit `INSERT` row into the wave for `key`.
    /// Charges `Use::Queues` on `Budget` before queueing and returns typed `53200` / `53300`
    /// refusals with zero leaked charges on exhaustion. Borrows `key` so clients joining an
    /// existing pending wave incur zero `WaveKey` heap allocations.
    pub(super) fn submit(
        &self,
        key: &WaveKey,
        values: Vec<Value>,
        staging: TableStaging,
    ) -> Result<CoalesceTicket, PgError> {
        self.inner.submit(key, values, staging)
    }

    /// Polls readiness of `ticket`, registering `cx.waker()` without timers or polling.
    pub(super) fn poll(&self, ticket: CoalesceTicket, cx: &mut Context<'_>) -> Poll<()> {
        self.inner.poll(ticket, cx)
    }

    /// Takes the terminal outcome of `ticket` if ready, recycling its slot immediately.
    /// Returns `Poll::Pending` when the wave is still queued or committing so premature
    /// `finish_commit` preserves the in-flight request.
    pub(super) fn try_take(
        &self,
        ticket: CoalesceTicket,
    ) -> Poll<Result<(CoalesceOutcome, Option<Charge>), PgError>> {
        self.inner.try_take(ticket)
    }

    /// Abandons `ticket` when a client disconnects mid-wave, immediately freeing payload and
    /// `Budget` charge if still queued or ready, or letting the worker discard the outcome cleanly
    /// if already in flight.
    pub(super) fn abandon(&self, ticket: CoalesceTicket) {
        self.inner.abandon(ticket);
    }
}

impl CoalescerInner {
    fn charge_queue(&self, bytes: usize) -> Result<Charge, PgError> {
        let asked = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.budget.take(Use::Queues, asked).map_err(|_| {
            self.stats.budget_refusals.fetch_add(1, Ordering::Relaxed);
            PgError::error(SqlState::OUT_OF_MEMORY, "out of memory")
                .with_detail(format!("Failed on request of size {bytes}."))
        })
    }

    fn submit(
        self: &Arc<Self>,
        key: &WaveKey,
        mut values: Vec<Value>,
        staging: TableStaging,
    ) -> Result<CoalesceTicket, PgError> {
        let row_bytes = staging.row_charge_bytes(&values);
        let mut row_charge = match self.charge_queue(row_bytes) {
            Ok(charge) => Some(charge),
            Err(error) => {
                drop(values);
                return Err(error);
            }
        };

        // Fast single-lock path when joining an already-open wave bucket (zero `WaveKey` clone and
        // single mutex acquisition); only acquires a bucket-key charge if opening a new bucket.
        let mut key_charge: Option<Charge> = None;
        let (ticket, should_schedule, unused_key_charge) = loop {
            let attempt = {
                let mut guard = self
                    .state
                    .lock()
                    .map_err(|_| internal_error("coalescer state lock was poisoned"))?;
                if guard.closed {
                    drop(guard);
                    drop(values);
                    drop(row_charge);
                    drop(key_charge);
                    return Err(PgError::error(
                        SqlState::new("57P01"),
                        "commit pool is shutting down",
                    ));
                }
                if guard.in_use >= self.max_slots {
                    drop(guard);
                    self.stats.budget_refusals.fetch_add(1, Ordering::Relaxed);
                    drop(values);
                    drop(row_charge);
                    drop(key_charge);
                    return Err(PgError::error(
                        SqlState::TOO_MANY_CONNECTIONS,
                        "coalescer queue is full",
                    ));
                }
                if guard.pending.contains_key(key) {
                    let vals = std::mem::take(&mut values);
                    let charge = row_charge.take();
                    let (slot_id, generation) = allocate_slot(&mut guard, vals, charge)?;
                    if let Some(bucket) = guard.pending.get_mut(key) {
                        bucket.entries.push_back((slot_id, generation));
                    }
                    let schedule = if !guard.wave_scheduled {
                        guard.wave_scheduled = true;
                        true
                    } else {
                        false
                    };
                    Some((
                        CoalesceTicket {
                            slot_id,
                            generation,
                        },
                        schedule,
                        key_charge.take(),
                    ))
                } else if key_charge.is_some() {
                    let vals = std::mem::take(&mut values);
                    let charge = row_charge.take();
                    let (slot_id, generation) = allocate_slot(&mut guard, vals, charge)?;
                    let mut entries = VecDeque::new();
                    entries.push_back((slot_id, generation));
                    let shared_key = Arc::new(key.clone());
                    guard.fifo_order.push_back(Arc::clone(&shared_key));
                    guard.pending.insert(
                        shared_key,
                        PendingBucket {
                            entries,
                            _key_charge: key_charge.take(),
                        },
                    );
                    let schedule = if !guard.wave_scheduled {
                        guard.wave_scheduled = true;
                        true
                    } else {
                        false
                    };
                    Some((
                        CoalesceTicket {
                            slot_id,
                            generation,
                        },
                        schedule,
                        None,
                    ))
                } else {
                    None
                }
            };
            if let Some(done) = attempt {
                break done;
            }
            // Charge the new `WaveKey` strictly outside `self.state`.
            key_charge = match self.charge_queue(key.heap_bytes()) {
                Ok(charge) => Some(charge),
                Err(error) => {
                    drop(values);
                    drop(row_charge);
                    return Err(error);
                }
            };
        };
        drop(unused_key_charge);

        if should_schedule
            && let Err(error) = self.pool.submit_coalesce_wave(Arc::downgrade(self), true)
        {
            // Release our own slot first and fail any peer slots that queued behind us while
            // `wave_scheduled` was true so no peer can hang.
            self.abandon(ticket);
            self.fail_all_no_worker(&error.message);
            return Err(error);
        }

        Ok(ticket)
    }

    fn poll(&self, ticket: CoalesceTicket, cx: &mut Context<'_>) -> Poll<()> {
        let Ok(mut guard) = self.state.lock() else {
            return Poll::Ready(());
        };
        let Some(slot) = guard.slots.get_mut(ticket.slot_id) else {
            return Poll::Ready(());
        };
        if slot.generation != ticket.generation {
            return Poll::Ready(());
        }
        match &mut slot.phase {
            SlotPhase::Queued { waker, .. } | SlotPhase::InFlight { waker } => {
                match waker {
                    Some(existing) if existing.will_wake(cx.waker()) => {}
                    target => *target = Some(cx.waker().clone()),
                }
                Poll::Pending
            }
            SlotPhase::Ready { .. } | SlotPhase::Abandoned | SlotPhase::Free { .. } => {
                Poll::Ready(())
            }
        }
    }

    fn try_take(
        &self,
        ticket: CoalesceTicket,
    ) -> Poll<Result<(CoalesceOutcome, Option<Charge>), PgError>> {
        let Ok(mut guard) = self.state.lock() else {
            return Poll::Ready(Err(internal_error("coalescer state lock was poisoned")));
        };
        let next_free = guard.free_head;
        let Some(slot) = guard.slots.get_mut(ticket.slot_id) else {
            return Poll::Ready(Err(internal_error("coalescer slot missing")));
        };
        if slot.generation != ticket.generation {
            return Poll::Ready(Err(internal_error("coalescer slot generation mismatch")));
        }
        match &slot.phase {
            SlotPhase::Queued { .. } | SlotPhase::InFlight { .. } => Poll::Pending,
            SlotPhase::Ready { .. } => {
                let prev = std::mem::replace(&mut slot.phase, SlotPhase::Free { next_free });
                slot.generation = slot.generation.wrapping_add(1);
                guard.free_head = Some(ticket.slot_id);
                guard.in_use = guard.in_use.saturating_sub(1);
                match prev {
                    SlotPhase::Ready { outcome, _charge } => Poll::Ready(Ok((outcome, _charge))),
                    _ => Poll::Ready(Err(internal_error("coalescer slot state changed"))),
                }
            }
            SlotPhase::Abandoned | SlotPhase::Free { .. } => Poll::Ready(Err(internal_error(
                "coalescer request finished without a result",
            ))),
        }
    }

    fn abandon(&self, ticket: CoalesceTicket) {
        let dropped = {
            let Ok(mut guard) = self.state.lock() else {
                return;
            };
            let next_free = guard.free_head;
            let Some(slot) = guard.slots.get_mut(ticket.slot_id) else {
                return;
            };
            if slot.generation != ticket.generation {
                return;
            }
            match slot.phase {
                SlotPhase::Queued { .. } => {
                    let prev = std::mem::replace(&mut slot.phase, SlotPhase::Free { next_free });
                    slot.generation = slot.generation.wrapping_add(1);
                    guard.free_head = Some(ticket.slot_id);
                    guard.in_use = guard.in_use.saturating_sub(1);
                    Some(prev)
                }
                SlotPhase::Ready { .. } => {
                    let prev = std::mem::replace(&mut slot.phase, SlotPhase::Free { next_free });
                    slot.generation = slot.generation.wrapping_add(1);
                    guard.free_head = Some(ticket.slot_id);
                    guard.in_use = guard.in_use.saturating_sub(1);
                    Some(prev)
                }
                SlotPhase::InFlight { .. } => {
                    let prev = std::mem::replace(&mut slot.phase, SlotPhase::Abandoned);
                    Some(prev)
                }
                SlotPhase::Abandoned | SlotPhase::Free { .. } => None,
            }
        };
        // Drop owned buffers BEFORE refunding `Charge`, strictly outside the mutex.
        if let Some(prev) = dropped {
            drop_slot_phase_free_first(prev);
        }
    }

    /// Fails every currently queued slot with [`CoalesceOutcome::NoWorker`] when the commit pool
    /// shuts down or cannot spawn a worker.
    pub(super) fn fail_all_no_worker(&self, reason: &str) {
        let mut wakers = Vec::new();
        let mut to_drop = Vec::new();
        let mut dropped_buckets = Vec::new();
        {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            guard.wave_scheduled = false;
            guard.fifo_order.clear();
            let pending = std::mem::take(&mut guard.pending);
            for (key, bucket) in pending {
                for (slot_id, generation) in bucket.entries {
                    if let Some(slot) = guard.slots.get_mut(slot_id)
                        && slot.generation == generation
                        && matches!(slot.phase, SlotPhase::Queued { .. })
                    {
                        let prev = std::mem::replace(
                            &mut slot.phase,
                            SlotPhase::Ready {
                                outcome: CoalesceOutcome::NoWorker(reason.to_owned()),
                                _charge: None,
                            },
                        );
                        if let SlotPhase::Queued {
                            values,
                            waker,
                            _charge,
                        } = prev
                        {
                            if let Some(w) = waker {
                                wakers.push(w);
                            }
                            to_drop.push((values, _charge));
                        }
                    }
                }
                dropped_buckets.push((key, bucket._key_charge));
            }
        }
        for (values, charge) in to_drop {
            drop(values);
            drop(charge);
        }
        for (key, charge) in dropped_buckets {
            drop(key);
            drop(charge);
        }
        for waker in wakers {
            waker.wake();
        }
    }

    /// Executes ONE drained wave for the front FIFO [`WaveKey`] on a `Committer` worker thread,
    /// publishes exact per-client outcomes, wakes live clients outside every lock, and re-enqueues
    /// one new wave token at the back of `Committer`'s FIFO queue if more pending waves exist.
    pub(super) fn run_wave(self: &Arc<Self>, runner: &CommitRunner) {
        let mut scratch = self.scratch.lock().unwrap_or_else(PoisonError::into_inner);
        scratch.entries.clear();
        scratch.outcomes.clear();
        scratch.wakers.clear();

        let drained = self.drain_next_wave(&mut scratch);
        let Some((key, key_charge)) = drained else {
            return;
        };

        let mut active = ActiveWaveGuard {
            inner: Some(Arc::clone(self)),
            scratch: Some(&mut *scratch),
            key: Some(key),
            key_charge,
        };

        let Some(ref key_ref) = active.key else {
            return;
        };
        let Some(ref mut scratch_ref) = active.scratch else {
            return;
        };

        let committed = execute_wave_on_scratch(self, runner, key_ref, scratch_ref);

        // Disarm the unwind guard before publishing clean outcomes.
        let key_owned = active.key.take();
        let key_charge_owned = active.key_charge.take();
        let scratch_ref = active.scratch.take();
        active.inner = None;
        drop(active);

        let Some(scratch_ref) = scratch_ref else {
            drop(key_owned);
            drop(key_charge_owned);
            return;
        };

        let reschedule = self.publish_wave_outcomes(scratch_ref, &committed);
        drop(key_owned);
        drop(key_charge_owned);

        // Wake every client strictly outside all locks, then shrink idle staging buffers.
        for waker in scratch_ref.wakers.drain(..) {
            waker.wake();
        }
        if !reschedule {
            scratch_ref.shrink_on_idle();
        }
        drop(scratch);

        if reschedule
            && let Err(error) = self.pool.submit_coalesce_wave(Arc::downgrade(self), false)
        {
            self.fail_all_no_worker(&error.message);
        }
    }

    fn drain_next_wave(&self, scratch: &mut WaveScratch) -> Option<(Arc<WaveKey>, Option<Charge>)> {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        while let Some(key) = guard.fifo_order.pop_front() {
            let Some(bucket) = guard.pending.remove(key.as_ref()) else {
                continue;
            };
            let PendingBucket {
                entries,
                _key_charge,
            } = bucket;
            for (slot_id, generation) in entries {
                if let Some(slot) = guard.slots.get_mut(slot_id)
                    && slot.generation == generation
                    && matches!(slot.phase, SlotPhase::Queued { .. })
                {
                    let prev =
                        std::mem::replace(&mut slot.phase, SlotPhase::InFlight { waker: None });
                    if let SlotPhase::Queued {
                        values,
                        waker,
                        _charge,
                    } = prev
                    {
                        slot.phase = SlotPhase::InFlight { waker };
                        scratch.entries.push(WaveEntry {
                            slot_id,
                            generation,
                            values,
                            _charge,
                        });
                    }
                }
            }
            if !scratch.entries.is_empty() {
                return Some((key, _key_charge));
            }
            drop(key);
            drop(_key_charge);
        }
        guard.wave_scheduled = false;
        scratch.shrink_on_idle();
        None
    }

    fn publish_wave_outcomes(
        &self,
        scratch: &mut WaveScratch,
        committed: &Result<DurableFence, PgError>,
    ) -> bool {
        scratch.to_drop.clear();
        let reschedule = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            for (entry, result) in scratch.entries.drain(..).zip(scratch.outcomes.drain(..)) {
                let WaveEntry {
                    slot_id,
                    generation,
                    values,
                    _charge,
                } = entry;
                let (outcome, keep_charge) = match result {
                    EntryResult::Inserted(rows) => {
                        scratch.to_drop.push((values, _charge));
                        match committed {
                            Ok(fence) => {
                                let fence = *fence;
                                (CoalesceOutcome::Committed { rows, fence }, None)
                            }
                            Err(err) => (CoalesceOutcome::CommitError(err.clone()), None),
                        }
                    }
                    EntryResult::RowError(err) => {
                        scratch.to_drop.push((values, _charge));
                        (CoalesceOutcome::RowError(err), None)
                    }
                    EntryResult::Fallback | EntryResult::Pending => {
                        self.stats.fallbacks.fetch_add(1, Ordering::Relaxed);
                        (CoalesceOutcome::Fallback(values), _charge)
                    }
                };
                publish_slot_outcome(
                    &mut guard,
                    slot_id,
                    generation,
                    outcome,
                    keep_charge,
                    &mut scratch.wakers,
                );
            }
            if !guard.closed && !guard.pending.is_empty() {
                guard.wave_scheduled = true;
                true
            } else {
                guard.wave_scheduled = false;
                false
            }
        };
        for (values, charge) in scratch.to_drop.drain(..) {
            drop(values);
            drop(charge);
        }
        reschedule
    }
}

/// RAII unwind guard for an in-flight coalesced wave: discards any torn connection, publishes
/// [`CoalesceOutcome::WorkerUnwound`] to all in-flight wave clients, wakes them outside locks,
/// and reschedules remaining pending waves if any.
struct ActiveWaveGuard<'a> {
    inner: Option<Arc<CoalescerInner>>,
    scratch: Option<&'a mut WaveScratch>,
    key: Option<Arc<WaveKey>>,
    key_charge: Option<Charge>,
}

impl Drop for ActiveWaveGuard<'_> {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else {
            return;
        };
        tracing::error!(
            target: TARGET,
            event = "coalesce_worker_unwound",
            "coalescer worker unwound; retiring wave connections with unknown commit outcome"
        );
        let mut to_drop: Vec<(Vec<Value>, Option<Charge>)> = Vec::new();
        let mut wakers = Vec::new();
        let reschedule = if let Some(scratch) = self.scratch.take() {
            // Discard potentially torn connection so subsequent waves open a fresh one.
            scratch.conn = None;
            scratch.last_schema_version = None;
            let mut guard = inner.state.lock().unwrap_or_else(PoisonError::into_inner);
            for entry in scratch.entries.drain(..) {
                let WaveEntry {
                    slot_id,
                    generation,
                    values,
                    _charge,
                } = entry;
                to_drop.push((values, _charge));
                publish_slot_outcome(
                    &mut guard,
                    slot_id,
                    generation,
                    CoalesceOutcome::WorkerUnwound,
                    None,
                    &mut wakers,
                );
            }
            scratch.outcomes.clear();
            if !guard.closed && !guard.pending.is_empty() {
                guard.wave_scheduled = true;
                true
            } else {
                guard.wave_scheduled = false;
                false
            }
        } else {
            false
        };
        drop(self.key.take());
        drop(self.key_charge.take());
        for (values, charge) in to_drop {
            drop(values);
            drop(charge);
        }
        for waker in wakers {
            waker.wake();
        }
        if reschedule
            && let Err(error) = inner
                .pool
                .submit_coalesce_wave(Arc::downgrade(&inner), false)
        {
            inner.fail_all_no_worker(&error.message);
        }
    }
}

fn allocate_slot(
    state: &mut CoalescerState,
    values: Vec<Value>,
    charge: Option<Charge>,
) -> Result<(usize, u64), PgError> {
    if let Some(slot_id) = state.free_head {
        let Some(slot) = state.slots.get_mut(slot_id) else {
            drop(values);
            drop(charge);
            return Err(internal_error("coalescer free list index out of bounds"));
        };
        let next_free = match slot.phase {
            SlotPhase::Free { next_free } => next_free,
            _ => {
                drop(values);
                drop(charge);
                return Err(internal_error("coalescer free list pointed to live slot"));
            }
        };
        state.free_head = next_free;
        slot.generation = slot.generation.wrapping_add(1);
        slot.phase = SlotPhase::Queued {
            values,
            waker: None,
            _charge: charge,
        };
        state.in_use = state.in_use.saturating_add(1);
        return Ok((slot_id, slot.generation));
    }
    let slot_id = state.slots.len();
    state.slots.push(RequestSlot {
        generation: 1,
        phase: SlotPhase::Queued {
            values,
            waker: None,
            _charge: charge,
        },
    });
    state.in_use = state.in_use.saturating_add(1);
    Ok((slot_id, 1))
}

fn publish_slot_outcome(
    state: &mut CoalescerState,
    slot_id: usize,
    generation: u64,
    outcome: CoalesceOutcome,
    charge: Option<Charge>,
    wakers: &mut Vec<Waker>,
) {
    let next_free = state.free_head;
    let Some(slot) = state.slots.get_mut(slot_id) else {
        drop(outcome);
        drop(charge);
        return;
    };
    if slot.generation != generation {
        drop(outcome);
        drop(charge);
        return;
    }
    match std::mem::replace(&mut slot.phase, SlotPhase::Abandoned) {
        SlotPhase::InFlight { waker } => {
            slot.phase = SlotPhase::Ready {
                outcome,
                _charge: charge,
            };
            if let Some(w) = waker {
                wakers.push(w);
            }
        }
        SlotPhase::Abandoned => {
            drop(outcome);
            drop(charge);
            slot.generation = slot.generation.wrapping_add(1);
            slot.phase = SlotPhase::Free { next_free };
            state.free_head = Some(slot_id);
            state.in_use = state.in_use.saturating_sub(1);
        }
        other => {
            slot.phase = other;
            drop(outcome);
            drop(charge);
        }
    }
}

fn drop_slot_phase_free_first(phase: SlotPhase) {
    match phase {
        SlotPhase::Queued {
            values,
            waker,
            _charge,
        } => {
            drop(values);
            drop(waker);
            drop(_charge);
        }
        SlotPhase::Ready { outcome, _charge } => {
            drop(outcome);
            drop(_charge);
        }
        SlotPhase::InFlight { waker } => drop(waker),
        SlotPhase::Free { .. } | SlotPhase::Abandoned => {}
    }
}

/// Runs one coalesced wave on the reusable worker connection: the commit its inserted rows' answers
/// wait on (none where no row was inserted), or the refusal of the final `COMMIT` after rows had
/// executed cleanly.
fn execute_wave_on_scratch(
    inner: &CoalescerInner,
    runner: &CommitRunner,
    key: &WaveKey,
    scratch: &mut WaveScratch,
) -> Result<DurableFence, PgError> {
    let stats = &inner.stats;
    let n = scratch.entries.len();
    scratch.outcomes.clear();
    scratch.outcomes.reserve(n);
    for _ in 0..n {
        scratch.outcomes.push(EntryResult::Pending);
    }

    if scratch.conn.is_none() {
        match inner.opener.connect() {
            Ok(conn) => {
                conn.set_versioned_deferred_sync(inner.deferred);
                conn.set_isolation(
                    amphora_engine::storage::versioned::switch::Level::ReadCommitted,
                );
                scratch.conn = Some(conn);
                scratch.last_schema_version = None;
            }
            Err(err) => {
                mark_all_row_error(&mut scratch.outcomes, &engine(err));
                return Ok(DurableFence::ZERO);
            }
        }
    }

    let Some(conn) = scratch.conn.as_ref().map(Arc::clone) else {
        mark_all_row_error(
            &mut scratch.outcomes,
            &internal_error("coalescer worker connection missing"),
        );
        return Ok(DurableFence::ZERO);
    };

    // Refresh schema & pager header_at only when schema_version changed since the previous wave.
    conn.maybe_update_schema();
    let observed = conn.current_schema().schema_version;
    if scratch.last_schema_version != Some(observed) || observed != key.schema_version {
        if let Ok(mut refresh) = conn.prepare("SELECT 1 FROM sqlite_schema LIMIT 1") {
            let _ = refresh.run_ignore_rows();
        }
        conn.maybe_update_schema();
        scratch.last_schema_version = Some(conn.current_schema().schema_version);
    }
    if conn.current_schema().schema_version != key.schema_version {
        mark_all_fallback(&mut scratch.outcomes);
        return Ok(DurableFence::ZERO);
    }

    conn.set_foreign_keys_enabled(key.foreign_keys_enabled);

    if let Err(err) = conn.begin_deferred_txn() {
        mark_all_row_error(&mut scratch.outcomes, &engine(err));
        return Ok(DurableFence::ZERO);
    }

    if let Err(err) = conn.renew_snapshot() {
        rollback_quietly(&conn);
        if is_fallback_error(&err) {
            mark_all_fallback(&mut scratch.outcomes);
            return Ok(DurableFence::ZERO);
        }
        mark_all_row_error(&mut scratch.outcomes, &engine(err));
        return Ok(DurableFence::ZERO);
    }

    conn.maybe_update_schema();
    if conn.current_schema().schema_version != key.schema_version {
        rollback_quietly(&conn);
        mark_all_fallback(&mut scratch.outcomes);
        return Ok(DurableFence::ZERO);
    }

    let col_refs: Vec<&str> = key.columns.iter().map(String::as_str).collect();
    match try_insert_range(&conn, &key.table_name, &col_refs, &scratch.entries) {
        Ok(()) => {
            for slot in &mut scratch.outcomes {
                *slot = EntryResult::Inserted(1);
            }
        }
        Err(err) if n == 1 => {
            if let Some(slot) = scratch.outcomes.first_mut() {
                *slot = if is_fallback_error(&err) {
                    EntryResult::Fallback
                } else {
                    EntryResult::RowError(engine(err))
                };
            }
        }
        Err(_) => {
            stats.binary_splits.fetch_add(1, Ordering::Relaxed);
            binary_split_wave(&conn, &key.table_name, &col_refs, scratch);
        }
    }

    let inserted_count: u64 = scratch
        .outcomes
        .iter()
        .filter(|r| matches!(r, EntryResult::Inserted(_)))
        .count()
        .try_into()
        .unwrap_or(u64::MAX);

    if inserted_count == 0 {
        rollback_quietly(&conn);
        return Ok(DurableFence::ZERO);
    }

    match runner(&conn) {
        Ok(()) => {
            stats.waves_committed.fetch_add(1, Ordering::Release);
            stats
                .rows_committed
                .fetch_add(inserted_count, Ordering::Release);
            Ok(conn.last_versioned_commit_fence())
        }
        Err(err) => {
            rollback_quietly(&conn);
            Err(engine(err))
        }
    }
}

/// Executes `slice` atomically inside a lightweight statement savepoint on `conn`.
fn try_insert_range(
    conn: &Arc<Connection>,
    table_name: &str,
    col_refs: &[&str],
    slice: &[WaveEntry],
) -> amphora_engine::Result<()> {
    conn.open_statement()?;
    match conn.bulk_insert_rows(
        table_name,
        Some(col_refs),
        slice,
        BulkInsertOpts {
            fk_check_mode: FkCheckMode::PerRow,
        },
    ) {
        Ok(_) => conn.close_statement(false),
        Err(err) => {
            let _ = conn.close_statement(true);
            Err(err)
        }
    }
}

/// Iterative (non-recursive) arrival-order savepoint binary split (`CLAUDE.md §11`).
/// Pushes right half before left half so LIFO pops visit strictly left-to-right, ensuring earlier
/// valid clients commit before later clients are checked (e.g., intra-wave duplicate PKs).
fn binary_split_wave(
    conn: &Arc<Connection>,
    table_name: &str,
    col_refs: &[&str],
    scratch: &mut WaveScratch,
) {
    let n = scratch.entries.len();
    scratch.split_stack.clear();
    let mid = n.checked_div(2).unwrap_or(0);
    scratch.split_stack.push((mid, n));
    scratch.split_stack.push((0, mid));

    while let Some((lo, hi)) = scratch.split_stack.pop() {
        if lo >= hi {
            continue;
        }
        let Some(slice) = scratch.entries.get(lo..hi) else {
            break;
        };
        match try_insert_range(conn, table_name, col_refs, slice) {
            Ok(()) => {
                if let Some(out_slice) = scratch.outcomes.get_mut(lo..hi) {
                    for slot in out_slice {
                        *slot = EntryResult::Inserted(1);
                    }
                }
            }
            Err(err) => {
                let len = hi.saturating_sub(lo);
                if len == 1 {
                    if let Some(slot) = scratch.outcomes.get_mut(lo) {
                        *slot = if is_fallback_error(&err) {
                            EntryResult::Fallback
                        } else {
                            EntryResult::RowError(engine(err))
                        };
                    }
                } else {
                    let half = lo.saturating_add(len.checked_div(2).unwrap_or(1));
                    scratch.split_stack.push((half, hi));
                    scratch.split_stack.push((lo, half));
                }
            }
        }
    }
}

fn mark_all_fallback(outcomes: &mut [EntryResult]) {
    for slot in outcomes {
        *slot = EntryResult::Fallback;
    }
}

fn mark_all_row_error(outcomes: &mut [EntryResult], err: &PgError) {
    for slot in outcomes {
        *slot = EntryResult::RowError(err.clone());
    }
}

fn rollback_quietly(conn: &Arc<Connection>) {
    if !conn.get_auto_commit()
        && let Err(error) = conn.rollback_txn()
    {
        tracing::warn!(target: TARGET, event = "rollback_failed", %error);
    }
}

fn is_fallback_error(err: &LimboError) -> bool {
    matches!(
        err,
        LimboError::RowTaken(_)
            | LimboError::WriteWriteConflict
            | LimboError::Busy
            | LimboError::BusySnapshot
            | LimboError::SerializationFailure
            | LimboError::SchemaUpdated
    )
}

fn internal_error(message: &str) -> PgError {
    PgError::error(SqlState::INTERNAL_ERROR, message)
}

// --- Strict Fail-Closed Eligibility Gate (`check-your-boundaries`) ---

/// Returns `true` when startup options contain any GUC-sensitive override that could alter
/// casting, formatting, schema resolution, or write admissibility relative to PG 19 defaults.
pub(super) fn has_non_default_startup_gucs(
    client_encoding: &str,
    options: &[(String, String)],
) -> bool {
    if !client_encoding.eq_ignore_ascii_case("UTF8") {
        return true;
    }
    options.iter().any(|(name, _)| {
        name.eq_ignore_ascii_case("DateStyle")
            || name.eq_ignore_ascii_case("IntervalStyle")
            || name.eq_ignore_ascii_case("standard_conforming_strings")
            || name.eq_ignore_ascii_case("default_transaction_read_only")
            || name.eq_ignore_ascii_case("TimeZone")
            || name.eq_ignore_ascii_case("search_path")
            || name.eq_ignore_ascii_case("extra_float_digits")
            || name.eq_ignore_ascii_case("bytea_output")
    })
}

/// Strict AST check for single-statement plain `INSERT INTO ... VALUES (...)` without `ON CONFLICT`,
/// `RETURNING`, `WITH`, `OVERRIDING`, or `INSERT ... SELECT`.
pub(super) fn is_plain_single_row_insert_ast(tree: &Tree, id: NodeId) -> bool {
    let Ok(Node::RawStmt {
        stmt: Some(stmt), ..
    }) = tree.get(id)
    else {
        return false;
    };
    let Ok(Node::InsertStmt {
        select_stmt: Some(select_id),
        on_conflict_clause: None,
        returning_clause: None,
        with_clause: None,
        override_kind: 0,
        ..
    }) = tree.get(*stmt)
    else {
        return false;
    };
    let Ok(Node::SelectStmt(select)) = tree.get(*select_id) else {
        return false;
    };
    if select.values_lists.len() != 1 {
        return false;
    }
    let plain = SelectStmt {
        values_lists: select.values_lists.clone(),
        limit_option: select.limit_option,
        ..SelectStmt::default()
    };
    plain == **select
}

/// Iterative (non-recursive) check that a Simple Query target expression contains ONLY pure
/// constants and immutable built-in operators/functions with zero volatile calls, zero `ViaIo`
/// GUC-sensitive casts, and zero `CURRENT_TIMESTAMP` / `Var` / `Param` references.
pub(super) fn is_pure_coalesce_expr(exprs: &Exprs, root: ExprId) -> bool {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let Ok(expr) = exprs.get(id) else {
            return false;
        };
        if is_guc_sensitive_type(expr.type_oid) && !matches!(expr.kind, ExprKind::Const(None)) {
            return false;
        }
        match &expr.kind {
            ExprKind::Const(_) => {}
            ExprKind::Relabel { arg, .. } => stack.push(*arg),
            ExprKind::Op { function, args, .. } | ExprKind::Func { function, args, .. } => {
                if function.volatile != b'i' || function.retset {
                    return false;
                }
                stack.extend(args.iter().copied());
            }
            ExprKind::Bool { args, .. } | ExprKind::Array { elements: args } => {
                stack.extend(args.iter().copied());
            }
            ExprKind::NullTest { arg, .. } => stack.push(*arg),
            ExprKind::ScalarArrayOp { .. }
            | ExprKind::Param(_)
            | ExprKind::Var { .. }
            | ExprKind::Agg { .. }
            | ExprKind::ViaIo { .. }
            | ExprKind::CurrentTimestamp => return false,
        }
    }
    true
}

pub(super) fn is_guc_sensitive_type(oid: u32) -> bool {
    matches!(
        oid,
        type_oid::DATE
            | type_oid::TIME
            | type_oid::TIMETZ
            | type_oid::TIMESTAMP
            | type_oid::TIMESTAMPTZ
            | type_oid::INTERVAL
            | type_oid::REGCLASS
    )
}

/// Iterative (non-recursive) check that an omitted column's `DEFAULT` expression is strictly a
/// pure constant literal (excluding `nextval(...)`, `SERIAL`, `IDENTITY`, `random()`,
/// `CURRENT_TIMESTAMP`, subqueries, or any function call).
pub(super) fn is_pure_constant_default(expr: &EngineExpr) -> bool {
    let mut cur = expr;
    loop {
        match cur {
            EngineExpr::Parenthesized(items) => {
                let [only] = items.as_slice() else {
                    return false;
                };
                cur = only;
            }
            EngineExpr::Unary(UnaryOperator::Positive | UnaryOperator::Negative, inner) => {
                return matches!(
                    inner.as_ref(),
                    EngineExpr::Literal(EngineLiteral::Numeric(_))
                );
            }
            EngineExpr::Literal(
                EngineLiteral::Numeric(_)
                | EngineLiteral::String(_)
                | EngineLiteral::Blob(_)
                | EngineLiteral::Null
                | EngineLiteral::True
                | EngineLiteral::False,
            ) => return true,
            _ => return false,
        }
    }
}

fn default_payload_bytes(mut expr: &EngineExpr) -> usize {
    while let EngineExpr::Parenthesized(items) = expr {
        let [only] = items.as_slice() else {
            return 0;
        };
        expr = only;
    }
    match expr {
        EngineExpr::Literal(EngineLiteral::String(raw)) => raw
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .map_or(raw.len(), str::len),
        EngineExpr::Literal(EngineLiteral::Blob(raw)) => {
            engine_ast::blob_literal_bytes(raw).count()
        }
        _ => 0,
    }
}

fn conflict_is_default_abort(conflict: Option<ResolveType>) -> bool {
    matches!(conflict, None | Some(ResolveType::Abort))
}

fn contains_ascii_case_insensitive(haystack: &str, needle: &str) -> bool {
    let h = haystack.as_bytes();
    let n = needle.as_bytes();
    if n.is_empty() || n.len() > h.len() {
        return false;
    }
    h.windows(n.len())
        .any(|window| window.eq_ignore_ascii_case(n))
}

/// Strict fail-closed table/schema/omitted-default eligibility check shared by both Simple Query
/// and Extended Query autocommit `INSERT` paths.
pub(super) fn check_table_eligibility(
    conn: &Arc<Connection>,
    table_name: &str,
    target_columns: &[String],
) -> Option<TableStaging> {
    if target_columns.is_empty() || conn.get_capture_data_changes_info().is_some() {
        return None;
    }
    conn.maybe_update_schema();
    let schema: Arc<Schema> = conn.current_schema();
    let btree = schema.get_btree_table(table_name)?;

    if !btree.has_rowid
        || btree.has_autoincrement
        || btree.is_strict
        || btree.has_virtual_columns
        || !conflict_is_default_abort(btree.rowid_alias_conflict_clause)
    {
        return None;
    }
    if btree
        .unique_sets
        .iter()
        .any(|u| !conflict_is_default_abort(u.conflict_clause))
    {
        return None;
    }
    // Excludes row AND statement triggers (including transition tables) and dependent matviews.
    if schema.get_triggers_for_table(table_name).next().is_some() {
        return None;
    }
    if !schema
        .get_dependent_materialized_views(table_name)
        .is_empty()
    {
        return None;
    }

    // Validate no duplicate target columns and every target column exists on `btree`.
    for (i, col_name) in target_columns.iter().enumerate() {
        if target_columns
            .get(i.saturating_add(1)..)
            .is_some_and(|rest| {
                rest.iter()
                    .any(|other| other.eq_ignore_ascii_case(col_name))
            })
        {
            return None;
        }
        btree.get_column(col_name)?;
    }

    // Validate every column on the table and every omitted column's DEFAULT expression.
    let mut omitted_default_bytes = 0usize;
    for col in btree.columns() {
        if col.is_generated()
            || col.dropped()
            || col.hidden()
            || col.is_array()
            || !conflict_is_default_abort(col.notnull_conflict_clause)
        {
            return None;
        }
        if schema.get_type_def(&col.ty_str, false).is_some()
            || schema
                .resolve_type(&col.ty_str, false)
                .ok()
                .flatten()
                .is_some()
        {
            return None;
        }
        let is_assigned = col
            .name
            .as_deref()
            .is_some_and(|name| target_columns.iter().any(|c| c.eq_ignore_ascii_case(name)));
        if !is_assigned {
            // Omitted SERIAL / IDENTITY / rowid-alias / volatile DEFAULT fails closed so per-client
            // `currval()` / `lastval()` and volatile defaults stay isolated per session.
            if col.is_rowid_alias() || contains_ascii_case_insensitive(&col.ty_str, "serial") {
                return None;
            }
            if let Some(default_expr) = col.default.as_deref() {
                if !is_pure_constant_default(default_expr) {
                    return None;
                }
                omitted_default_bytes =
                    omitted_default_bytes.saturating_add(default_payload_bytes(default_expr));
            }
        }
    }

    // Validate indexes: no partial, expression, non-public, non-abort, or custom-method indexes.
    let mut index_count = 0usize;
    for idx in schema.get_indices(table_name) {
        if idx.where_clause.is_some()
            || idx.index_method.is_some()
            || idx.state != IndexState::Public
            || !idx.has_rowid
            || !conflict_is_default_abort(idx.on_conflict)
            || idx.columns.is_empty()
            || idx.columns.iter().any(|ic| ic.expr.is_some())
        {
            return None;
        }
        index_count = index_count.saturating_add(1);
    }

    // Exclude self-referencing and deferred foreign keys so cross-client ordering stays exact.
    if conn.foreign_keys_enabled() {
        let child_fks = schema.resolved_fks_for_child(table_name).ok()?;
        for fk in child_fks {
            if fk.fk.parent_table.eq_ignore_ascii_case(table_name) || fk.fk.deferred {
                return None;
            }
        }
    }

    let tracks_raw_rowids = btree.get_rowid_alias_column().is_some()
        || target_columns.iter().any(|c| {
            c.eq_ignore_ascii_case("rowid")
                || c.eq_ignore_ascii_case("_rowid_")
                || c.eq_ignore_ascii_case("oid")
        });

    Some(TableStaging {
        schema_version: schema.schema_version,
        table_col_count: btree.columns().len(),
        index_count,
        tracks_raw_rowids,
        omitted_default_bytes,
    })
}

/// Validates the analyzed query shape for Simple Query autocommit coalescing and extracts
/// `(relation_oid, target_columns)` if eligible.
pub(super) fn eligible_simple_insert_target(query: &AnalyzedQuery) -> Option<(u32, Vec<String>)> {
    if query.command != Command::Insert
        || !query.params.is_empty()
        || query.from.is_some()
        || !query.joins.is_empty()
        || query.filter.is_some()
        || query.targets.is_empty()
    {
        return None;
    }
    let [table] = query.tables.as_slice() else {
        return None;
    };
    if table.oid == 0 || table.series.is_some() || table.outputs.is_some() {
        return None;
    }
    let mut columns = Vec::with_capacity(query.targets.len());
    for target in &query.targets {
        if target.junk || !is_pure_coalesce_expr(&query.exprs, target.expr) {
            return None;
        }
        let col = target
            .attnum
            .checked_sub(1)
            .and_then(|i| table.columns.get(i))?;
        if is_guc_sensitive_type(col.type_oid) {
            return None;
        }
        columns.push(col.name.clone());
    }
    Some((table.oid, columns))
}

/// Session-scoped attributes hashed into [`WaveKey`].
pub(super) struct WaveSession<'a> {
    pub(super) effective_role: &'a str,
    pub(super) search_path: &'a [u32],
    pub(super) foreign_keys_enabled: bool,
}

/// Helper building a [`WaveKey`] for `MAIN_DB_ID`.
pub(super) fn build_wave_key(
    namespace_oid: u32,
    relation_oid: u32,
    table_name: String,
    columns: Vec<String>,
    schema_version: u32,
    session: WaveSession<'_>,
) -> WaveKey {
    WaveKey {
        database_id: MAIN_DB_ID,
        namespace_oid,
        relation_oid,
        table_name,
        columns,
        conflict_mode: ConflictMode::Plain,
        effective_role: session.effective_role.to_owned(),
        search_path: session.search_path.to_vec(),
        schema_version,
        foreign_keys_enabled: session.foreign_keys_enabled,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::{Reading, Readings};
    use amphora_engine::Numeric;
    use std::sync::mpsc;
    use std::task::Wake;
    use std::time::Duration;

    struct FixedLimit(u64);

    impl Readings for FixedLimit {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0),
                resident: None,
            }
        }
    }

    struct NotifyWaker(mpsc::Sender<()>);

    impl Wake for NotifyWaker {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }

    fn test_db_and_table() -> (tempfile::TempDir, Database, WaveKey, TableStaging) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("coalesce_unit.db");
        let db = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let conn = db.connect().unwrap();
        conn.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL)")
            .unwrap();
        let cols = vec!["id".to_owned(), "v".to_owned()];
        let staging = check_table_eligibility(&conn, "t", &cols).unwrap();
        let key = build_wave_key(
            2200,
            16384,
            "t".to_owned(),
            cols,
            staging.schema_version,
            WaveSession {
                effective_role: "ada",
                search_path: &[11, 2200],
                foreign_keys_enabled: false,
            },
        );
        (dir, db, key, staging)
    }

    #[test]
    fn slot_slab_recycles_on_abandon_and_enforces_budget_53200_and_53300_with_zero_leak() {
        let (_dir, db, key, staging) = test_db_and_table();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let entered = Mutex::new(Some(entered_tx));
        let release = Mutex::new(Some(release_rx));
        let committer = Committer::with_runner(2, move |conn| {
            if let Some(tx) = entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(5));
            }
            conn.execute("COMMIT")
        });
        let budget = Budget::new(Box::new(FixedLimit(1 << 20)));
        // max_connections = 2 -> max_slots = 2.
        let coalescer = Coalescer::new(&db, committer, Arc::clone(&budget), 2);

        let row = |id: i64| {
            vec![
                Value::Numeric(Numeric::Integer(id)),
                Value::Numeric(Numeric::Integer(id * 10)),
            ]
        };

        // Ticket 1 enters the worker and blocks inside the commit gate.
        let t1 = coalescer.submit(&key, row(1), staging).unwrap();
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Ticket 2 occupies the second slot while Ticket 1 is in flight.
        let t2 = coalescer.submit(&key, row(2), staging).unwrap();

        // Ticket 3 exceeds max_slots = 2 -> typed 53300 refusal.
        let full = coalescer.submit(&key, row(3), staging).unwrap_err();
        assert_eq!(full.code, SqlState::TOO_MANY_CONNECTIONS);

        // Abandoning Ticket 2 while Queued immediately recycles its slot & frees its budget charge.
        coalescer.abandon(t2);
        let t3 = coalescer.submit(&key, row(3), staging).unwrap();

        // Abandoning Ticket 1 while InFlight lets the worker finish cleanly without panicking.
        coalescer.abandon(t1);

        let (wake_tx, wake_rx) = mpsc::channel();
        let waker: Waker = Arc::new(NotifyWaker(wake_tx)).into();
        let mut cx = Context::from_waker(&waker);
        assert_eq!(coalescer.poll(t3, &mut cx), Poll::Pending);

        release_tx.send(()).unwrap();
        while coalescer.poll(t3, &mut cx).is_pending() {
            wake_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        match coalescer.try_take(t3) {
            Poll::Ready(Ok((CoalesceOutcome::Committed { rows: 1, .. }, charge))) => drop(charge),
            other => panic!(
                "expected Committed(1), got {}",
                matches!(other, Poll::Pending)
            ),
        }
        drop(coalescer);
        assert_eq!(budget.held(Use::Queues), 0, "zero leaked Use::Queues bytes");

        // Tight budget (1 byte) refuses with typed 53200 and zero leak.
        let tight = Budget::new(Box::new(FixedLimit(1)));
        let tight_coalescer = Coalescer::new(&db, Committer::new(2), Arc::clone(&tight), 2);
        let oom = tight_coalescer.submit(&key, row(4), staging).unwrap_err();
        assert_eq!(oom.code, SqlState::OUT_OF_MEMORY);
        assert_eq!(tight_coalescer.stats().budget_refusals, 1);
        assert_eq!(tight.held(Use::Queues), 0);
    }

    #[test]
    fn pure_constant_default_rejects_volatile_and_nextval_expressions() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(
            dir.path().join("defaults.db").to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let conn = db.connect().unwrap();
        conn.execute("CREATE TABLE ok_def (a INT, b INT DEFAULT 42, c TEXT DEFAULT 'x')")
            .unwrap();
        conn.execute("CREATE TABLE vol_def (a INT, b INT DEFAULT (random()))")
            .unwrap();
        conn.execute("CREATE TABLE seq_def (a INT, b INT DEFAULT (nextval('s')))")
            .unwrap();
        conn.execute("CREATE TABLE ts_def (a INT, b TEXT DEFAULT CURRENT_TIMESTAMP)")
            .unwrap();

        let only_a = vec!["a".to_owned()];
        assert!(check_table_eligibility(&conn, "ok_def", &only_a).is_some());
        assert!(check_table_eligibility(&conn, "vol_def", &only_a).is_none());
        assert!(check_table_eligibility(&conn, "seq_def", &only_a).is_none());
        assert!(check_table_eligibility(&conn, "ts_def", &only_a).is_none());

        // When the volatile column IS explicitly supplied, no default is evaluated -> eligible.
        let both = vec!["a".to_owned(), "b".to_owned()];
        assert!(check_table_eligibility(&conn, "vol_def", &both).is_some());
    }
}
