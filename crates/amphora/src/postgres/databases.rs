//! Node-side PostgreSQL database registry and RAII session binding (`R48 §4.2`).
//!
//! [`PgDatabases`] replaces a single node-wide [`PgRuntime`] with a unified registry for both
//! standalone and replicated modes: `control` (`postgres`, `GroupId(1)`) is held directly without
//! map indirection, `catalog` holds the latest committed [`PgCatalog`] snapshot read once at login
//! and on `pg_database` queries, `open` tracks hosted database groups on this node, and
//! `shared_log` owns the node-shared multi-group `postgres-raft.log` (dropped last, after all
//! open replicas release their group handles).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, RwLock, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::database::replicated::{SharedPgLog, SharedPgLogStats};
use crate::postgres::catalog::{
    ADMIN_SHUTDOWN, CANNOT_CONNECT_NOW, CONFIGURATION_LIMIT_EXCEEDED, DatabaseRow, DatabaseState,
    EscrowGrant, EscrowGrantState, EscrowKey, PgCatalog, RangeMap, SchemaF1State, SqlReshardJob,
};
use crate::postgres::host::{
    DatabaseOpDone, ReshardDriverClaim, TriggerRangeSplitArgs, drive_sql_reshard_job,
    ensure_local_holder_durable, run_create_database, run_drain_local_holder_to_home,
    run_drop_database, run_trigger_range_merge, run_trigger_range_move, run_trigger_range_split,
};
use crate::postgres::remote::RemotePgHub;
use crate::postgres::runtime::{PgRuntime, ReplicatedPgOpen};
use crate::postgres::wire::{PgError, SqlState};
use crate::replication::{ReplicaHandle, SNAPSHOT_CHUNK_TARGET_BYTES, advance_hlc_ns};
use crate::reshard::directory::Kind;
use crate::reshard::plan::{
    Cut, Weights, auto_split_admission_headroom, auto_split_range_bytes, weight_reservoir_bound,
};
use crate::reshard::{GroupId, NodeId, OpId, Pos};
use crate::schema_f1::{LeaseInstall, SchemaLease, SchemaLeaseCache, SchemaRefusal};

#[derive(Default)]
struct EvictWaiters {
    next_id: u64,
    wakers: BTreeMap<u64, Waker>,
}

/// Event-driven future resolving as soon as its target [`PgDatabase`] is evicted or its bound
/// session generation is terminated (`DROP DATABASE ... WITH (FORCE)` or isolated group failure)
/// so idle or parked sessions close immediately without polling.
pub(crate) struct EvictionFuture {
    db: Weak<PgDatabase>,
    bound_gen: u64,
    slot: Option<u64>,
}

impl EvictionFuture {
    pub(crate) fn new(db: Weak<PgDatabase>, bound_gen: u64) -> Self {
        Self {
            db,
            bound_gen,
            slot: None,
        }
    }
}

impl Future for EvictionFuture {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let Some(db) = self.db.upgrade() else {
            return Poll::Ready(());
        };
        if db.is_evicted_for_gen(self.bound_gen) {
            return Poll::Ready(());
        }
        let mut guard = db
            .evict_waiters
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if db.is_evicted_for_gen(self.bound_gen) {
            return Poll::Ready(());
        }
        let id = match self.slot {
            Some(id) => id,
            None => {
                guard.next_id = guard.next_id.wrapping_add(1);
                let id = guard.next_id;
                self.slot = Some(id);
                id
            }
        };
        guard.wakers.insert(id, cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for EvictionFuture {
    fn drop(&mut self) {
        if let Some(id) = self.slot.take()
            && let Some(db) = self.db.upgrade()
        {
            let mut guard = db
                .evict_waiters
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.wakers.remove(&id);
        }
    }
}

/// Authoritative live range/holder routing snapshot for one open [`PgDatabase`] (`AC-T1.14.2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveRanges {
    pub epoch: u64,
    pub ranges: RangeMap,
    pub local_holders: BTreeSet<GroupId>,
}

/// Authoritative live F1 online schema snapshot for one open [`PgDatabase`] (`AC-T1.14.5`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiveSchema {
    pub version: u64,
    pub state: SchemaF1State,
    /// Node-local F1 schema lease expiry HLC (`0` when `version == 0`).
    pub lease_expiry_hlc: u64,
}

/// Cached sequence-backed default descriptor for one column of a table (`W49-5b`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TableSeqDefault {
    pub column_name: String,
    pub seq_name: String,
    /// `true` for `GENERATED ALWAYS AS IDENTITY` (rejects explicit non-`OVERRIDING` inserts).
    pub always_identity: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SequenceBlock {
    next: i64,
    end: i64,
    increment: i64,
    epoch: u64,
}

impl SequenceBlock {
    fn has_remaining(&self) -> bool {
        if self.increment > 0 {
            self.next <= self.end
        } else {
            self.next >= self.end
        }
    }

    fn take_one(&mut self) -> Option<i64> {
        if !self.has_remaining() {
            return None;
        }
        let val = self.next;
        if val == self.end {
            if self.increment > 0 {
                self.end = val.saturating_sub(1);
            } else {
                self.end = val.saturating_add(1);
            }
            if !self.has_remaining() {
                return Some(val);
            }
            self.next = if self.increment > 0 {
                i64::MAX
            } else {
                i64::MIN
            };
            return Some(val);
        }
        if let Some(after) = val.checked_add(self.increment) {
            self.next = after;
        } else if self.increment > 0 {
            self.end = val.saturating_sub(1);
        } else {
            self.end = val.saturating_add(1);
        }
        Some(val)
    }
}

#[derive(Default)]
struct SequenceBlockCacheInner {
    global_min_epoch: u64,
    seq_min_epoch: BTreeMap<String, u64>,
    blocks: BTreeMap<String, SequenceBlock>,
}

impl SequenceBlockCacheInner {
    fn floor_for(&self, seq_name: &str) -> u64 {
        self.seq_min_epoch
            .get(seq_name)
            .copied()
            .unwrap_or(0)
            .max(self.global_min_epoch)
    }
}

/// Lazily initialized node-local sequence block cache (`OnceLock` on [`PgDatabase`] / [`Database`],
/// `0` heap bytes when unused; `W49-5b`, `safe-to-rerun`).
#[derive(Default)]
pub(crate) struct SequenceBlockCache {
    inner: Mutex<SequenceBlockCacheInner>,
}

impl SequenceBlockCache {
    pub(crate) fn take_cached(&self, seq_name: &str) -> Option<i64> {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let floor = guard.floor_for(seq_name);
        let block = guard.blocks.get_mut(seq_name)?;
        if block.epoch < floor {
            guard.blocks.remove(seq_name);
            return None;
        }
        let val = block.take_one();
        if !block.has_remaining() {
            guard.blocks.remove(seq_name);
        }
        val
    }

    pub(crate) fn install_and_take_first(
        &self,
        seq_name: &str,
        first: i64,
        end: i64,
        increment: i64,
        epoch: u64,
    ) -> i64 {
        let mut block = SequenceBlock {
            next: first,
            end,
            increment,
            epoch,
        };
        let out = block.take_one().unwrap_or(first);
        if block.has_remaining() {
            let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
            let floor = guard.floor_for(seq_name);
            if epoch >= floor {
                guard.blocks.insert(seq_name.to_owned(), block);
            }
        }
        out
    }

    pub(crate) fn invalidate(&self, seq_name: Option<&str>, new_epoch: u64) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match seq_name {
            Some(name) => {
                let entry = guard.seq_min_epoch.entry(name.to_owned()).or_insert(0);
                if new_epoch > *entry {
                    *entry = new_epoch;
                }
                guard.blocks.remove(name);
            }
            None => {
                if new_epoch > guard.global_min_epoch {
                    guard.global_min_epoch = new_epoch;
                }
                guard.blocks.clear();
            }
        }
    }

    /// Drops any locally cached block tail for `seq_name` without advancing the invalidation floor.
    pub(crate) fn drop_block(&self, seq_name: &str) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.blocks.remove(seq_name);
    }
}

/// Phase boundary event emitted by the online SQL reshard driver (`AC-T1.14.6`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReshardPhaseEvent {
    Preparing {
        database: String,
        table_oid: u32,
        op_id: OpId,
        kind: Kind,
        from: GroupId,
        to: GroupId,
    },
    CopyChunk {
        database: String,
        table_oid: u32,
        op_id: OpId,
        kind: Kind,
        chunk_index: u64,
        rows_copied: u64,
    },
    CatchUp {
        database: String,
        table_oid: u32,
        op_id: OpId,
        kind: Kind,
        round: u64,
    },
    PostFencePreFlip {
        database: String,
        table_oid: u32,
        op_id: OpId,
        kind: Kind,
        fence_seq: u64,
    },
    PostInstallToPreFlip {
        database: String,
        table_oid: u32,
        op_id: OpId,
        kind: Kind,
    },
    PostInstallFromPreFlip {
        database: String,
        table_oid: u32,
        op_id: OpId,
        kind: Kind,
    },
    PostFlipPreRetire {
        database: String,
        table_oid: u32,
        op_id: OpId,
        kind: Kind,
        from: GroupId,
        to: GroupId,
    },
}

/// Deterministic action returned by a registered [`ReshardPhaseHook`] (`tests-assert-behaviour`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReshardHookAction {
    Continue,
    /// Exits the current driver loop cleanly without committing the next phase (simulating a
    /// coordinator crash at this exact phase boundary so failover/restart drives recovery).
    StopDriver,
    /// Injects a pre-flip failure to exercise `Abort -> Unfence -> Discard -> End`.
    Fail(String),
}

/// Callback invoked at every durable SQL reshard phase boundary for deterministic crash & fault
/// testing (`AC-T1.14.6`).
pub type ReshardPhaseHook = Arc<dyn Fn(ReshardPhaseEvent) -> ReshardHookAction + Send + Sync>;

/// Per-range live write/byte/row weight telemetry backed by [`Weights`] (`AC-T1.14.6`,
/// `no-picked-constants`).
#[derive(Debug, Clone, Default)]
pub struct RangeWeightEntry {
    pub weights: Weights,
    pub approx_bytes: u64,
    pub write_ops: u64,
}

/// Bounded per-database table-range weight tracker allocated lazily on first tracked write
/// (`0` heap bytes when idle/unsplit; `CLAUDE.md §2`, `no-picked-constants`).
#[derive(Default)]
struct RangeWeightTracker {
    entries: BTreeMap<(u32, GroupId), RangeWeightEntry>,
}

impl RangeWeightTracker {
    fn max_entries() -> usize {
        let entry_bytes = amphora_engine::storage::versioned::page::PAGE_SIZE.max(1);
        SNAPSHOT_CHUNK_TARGET_BYTES
            .checked_div(entry_bytes)
            .unwrap_or(1)
            .max(1)
    }

    fn record(&mut self, table_oid: u32, group: GroupId, pos: Pos, bytes: u64) {
        let key = (table_oid, group);
        if !self.entries.contains_key(&key) && self.entries.len() >= Self::max_entries() {
            // Evict the lowest-byte tracked range to stay strictly within budget.
            if let Some(evict_key) = self
                .entries
                .iter()
                .min_by_key(|(_, e)| (e.approx_bytes, e.write_ops))
                .map(|(k, _)| *k)
            {
                self.entries.remove(&evict_key);
            }
        }
        let most = weight_reservoir_bound(amphora_engine::storage::versioned::page::PAGE_SIZE);
        let entry = self.entries.entry(key).or_default();
        let w = bytes.max(1);
        entry.weights.add(pos, w, most);
        entry.approx_bytes = entry.approx_bytes.saturating_add(w);
        entry.write_ops = entry.write_ops.saturating_add(1);
    }

    fn clear_table_group(&mut self, table_oid: u32, group: GroupId) {
        self.entries.remove(&(table_oid, group));
    }
}

#[derive(Default)]
struct ReshardDriverRegistry {
    active: BTreeSet<(String, u32)>,
    paused: BTreeMap<(String, u32), OpId>,
}

/// RAII deduplication guard ensuring at most one background driver executes a given
/// `(database, table_oid)` reshard job on this node and waking waiting resumers via `Condvar`
/// upon drop (`no-shared-writes`, `event-driven`).
pub(crate) struct ReshardDriverGuard {
    key: (String, u32),
    registry: Arc<(Mutex<ReshardDriverRegistry>, Condvar)>,
}

impl ReshardDriverGuard {
    /// Marks `op_id` as intentionally paused on this node (e.g. `ReshardHookAction::StopDriver`)
    /// BEFORE releasing active driver ownership so local `HostRunner` wakeups do not spuriously
    /// auto-resume past an explicit test pause while failover to another node recovers immediately.
    pub(crate) fn mark_paused(&self, op_id: OpId) {
        let mut guard = self
            .registry
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.paused.insert(self.key.clone(), op_id);
    }
}

impl Drop for ReshardDriverGuard {
    fn drop(&mut self) {
        {
            let mut guard = self
                .registry
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.active.remove(&self.key);
        }
        self.registry.1.notify_all();
    }
}

/// Bounded lease cache slot count derived from `SNAPSHOT_CHUNK_TARGET_BYTES` (`no-picked-constants`).
fn schema_lease_cache_capacity() -> NonZeroUsize {
    let slot_bytes = std::mem::size_of::<SchemaLease>().max(1);
    let cap = SNAPSHOT_CHUNK_TARGET_BYTES
        .checked_div(slot_bytes)
        .unwrap_or(1)
        .max(1);
    NonZeroUsize::new(cap).unwrap_or(NonZeroUsize::MIN)
}

/// Live Doppel local escrow grant snapshot synced under `PgDatabases::catalog` (`AC-T1.14.7`).
#[derive(Debug, Clone, Default)]
pub struct LiveEscrowGrants {
    pub epoch: u64,
    pub grants: BTreeMap<EscrowKey, EscrowGrant>,
}

impl LiveEscrowGrants {
    /// Returns the matching [`EscrowGrant`] if currently `Active`.
    #[must_use]
    pub fn active_grant(&self, key: &EscrowKey) -> Option<&EscrowGrant> {
        self.grants
            .get(key)
            .filter(|g| g.state == EscrowGrantState::Active)
    }

    /// Returns any grant (either `Active` or `Revoking`) matching `key`.
    #[must_use]
    pub fn grant(&self, key: &EscrowKey) -> Option<&EscrowGrant> {
        self.grants.get(key)
    }

    /// Returns whether `table_oid` has at least one active or revoking escrow grant.
    #[must_use]
    pub fn has_table_grants(&self, table_oid: u32) -> bool {
        self.grants.keys().any(|k| k.table_oid == table_oid)
    }

    /// Returns all active or revoking escrow grants targeting `table_oid`.
    #[must_use]
    pub fn table_grants(&self, table_oid: u32) -> Vec<EscrowGrant> {
        self.grants
            .values()
            .filter(|g| g.key.table_oid == table_oid)
            .cloned()
            .collect()
    }
}

#[derive(Debug, Default)]
struct EscrowTrafficEntry {
    cross_group_adds: u64,
    reads: u64,
    holder_groups: BTreeSet<GroupId>,
    last_tick: u64,
}

/// Bounded per-database hot-row traffic tracker deciding workload-driven Doppel local escrow
/// activation (`R48 §5.6`, `no-picked-constants`: entry bound derived from
/// `SNAPSHOT_CHUNK_TARGET_BYTES`).
#[derive(Debug)]
struct EscrowTrafficTracker {
    entries: BTreeMap<EscrowKey, EscrowTrafficEntry>,
    table_reads: BTreeMap<u32, u64>,
    tick: u64,
    max_entries: usize,
}

impl Default for EscrowTrafficTracker {
    fn default() -> Self {
        let entry_bytes = std::mem::size_of::<(EscrowKey, EscrowTrafficEntry)>().max(1);
        let max_entries = SNAPSHOT_CHUNK_TARGET_BYTES
            .checked_div(entry_bytes)
            .unwrap_or(1)
            .max(1);
        Self {
            entries: BTreeMap::new(),
            table_reads: BTreeMap::new(),
            tick: 0,
            max_entries,
        }
    }
}

impl EscrowTrafficTracker {
    fn evict_coldest_if_full(&mut self) {
        if self.entries.len() < self.max_entries {
            return;
        }
        let victim = self
            .entries
            .iter()
            .min_by_key(|(_, e)| (e.cross_group_adds.saturating_add(e.reads), e.last_tick))
            .map(|(k, _)| k.clone());
        if let Some(k) = victim {
            self.entries.remove(&k);
        }
    }

    /// Records one cross-group additive update from `holder_group != owner_group` and returns
    /// `true` once `cross_group_adds > effective_reads + participant_count` (exact 2-competitive
    /// ski-rental amortization over the `K` participant installs; zero picked constants).
    fn record_cross_group_add(
        &mut self,
        key: EscrowKey,
        holder_group: GroupId,
        participant_count: usize,
    ) -> bool {
        self.tick = self.tick.saturating_add(1);
        let tick = self.tick;
        let tbl_reads = self.table_reads.get(&key.table_oid).copied().unwrap_or(0);
        if !self.entries.contains_key(&key) {
            self.evict_coldest_if_full();
        }
        let entry = self.entries.entry(key).or_default();
        entry.cross_group_adds = entry.cross_group_adds.saturating_add(1);
        entry.holder_groups.insert(holder_group);
        entry.last_tick = tick;
        let effective_reads = entry.reads.saturating_add(tbl_reads);
        let setup_cost = u64::try_from(participant_count).unwrap_or(u64::MAX);
        entry.cross_group_adds > effective_reads.saturating_add(setup_cost)
            && !entry.holder_groups.is_empty()
    }

    /// Records a read targeting `(table_oid, pk_key)` (`None` for a table-wide scan) and returns
    /// any tracked [`EscrowKey`]s on `table_oid` where reads now strictly outnumber adds.
    fn record_read(&mut self, table_oid: u32, pk_key: Option<&str>) -> Vec<EscrowKey> {
        self.tick = self.tick.saturating_add(1);
        let tick = self.tick;
        match pk_key {
            Some(pk) => {
                let tbl_reads = self.table_reads.get(&table_oid).copied().unwrap_or(0);
                let mut dominated = Vec::new();
                for (k, entry) in &mut self.entries {
                    if k.table_oid == table_oid && k.pk_key == pk {
                        entry.reads = entry.reads.saturating_add(1);
                        entry.last_tick = tick;
                        if entry.reads.saturating_add(tbl_reads) > entry.cross_group_adds {
                            dominated.push(k.clone());
                        }
                    }
                }
                dominated
            }
            None => {
                if self.table_reads.len() >= self.max_entries
                    && !self.table_reads.contains_key(&table_oid)
                    && let Some(first_k) = self.table_reads.keys().next().copied()
                {
                    self.table_reads.remove(&first_k);
                }
                let tbl_reads = {
                    let count = self.table_reads.entry(table_oid).or_insert(0);
                    *count = count.saturating_add(1);
                    *count
                };
                let mut dominated = Vec::new();
                for (k, entry) in &mut self.entries {
                    if k.table_oid == table_oid {
                        entry.last_tick = tick;
                        if entry.reads.saturating_add(tbl_reads) > entry.cross_group_adds {
                            dominated.push(k.clone());
                        }
                    }
                }
                dominated
            }
        }
    }

    fn reset_key(&mut self, key: &EscrowKey) {
        self.entries.remove(key);
    }

    fn reset_table(&mut self, table_oid: u32) {
        self.entries.retain(|k, _| k.table_oid != table_oid);
        self.table_reads.remove(&table_oid);
    }
}

/// One hosted PostgreSQL database on this node: its catalog row, its home [`PgRuntime`], live
/// routing snapshot (`range_epoch` / `live_ranges`), live F1 schema snapshot (`schema_version` /
/// `live_schema` / lazy `schema_leases`), and an exact atomic count of live client sessions bound
/// to it (`R48 §4.2`, `AC-T1.14.2`, `AC-T1.14.5`).
pub struct PgDatabase {
    pub row: Arc<DatabaseRow>,
    pub home: Arc<PgRuntime>,
    sessions: AtomicUsize,
    /// Lock-free monotonic routing epoch: `0` ONLY when both `ranges` and `local_holders` are
    /// empty; strictly incremented on every change to `ranges` OR `local_holders`.
    range_epoch: AtomicU64,
    /// Live `(epoch, RangeMap, local_holders)` synced atomically under `PgDatabases::catalog`.
    live_ranges: RwLock<Arc<LiveRanges>>,
    /// Lock-free monotonic F1 schema version (`0` on unsplit / no-F1-DDL databases: `0` locks and
    /// `0` heap allocations on the unsplit fast path, `AC-T1.14.5`).
    schema_version: AtomicU64,
    /// Live F1 schema state and lease expiry synced atomically under `PgDatabases::catalog`.
    live_schema: RwLock<Arc<LiveSchema>>,
    /// Lazily allocated lock-free per-table F1 lease table (`None` / `0` bytes on unsplit DBs).
    schema_leases: OnceLock<SchemaLeaseCache>,
    /// Lazily allocated node-local sequence block cache (`0` bytes until first sequence use).
    sequence_cache: OnceLock<SequenceBlockCache>,
    /// Lazily allocated table sequence-default metadata cache (`0` bytes until first use).
    table_seq_defaults: OnceLock<RwLock<BTreeMap<String, Vec<TableSeqDefault>>>>,
    /// Lazily allocated set of range groups on which `__amphora_pg_unique_keys` was ensured
    /// (`0` bytes until a split table with non-PK `UNIQUE` indexes writes).
    ensured_unique_groups: OnceLock<RwLock<BTreeSet<GroupId>>>,
    /// Inline lock-free written-bytes counter for unsplit replicated tables (`0` heap allocs).
    unsplit_written_bytes: AtomicU64,
    /// Lazily allocated bounded per-`(table_oid, GroupId)` [`Weights`] reservoir (`0` heap bytes
    /// until first recorded write; `AC-T1.14.6`).
    range_weights: OnceLock<Mutex<RangeWeightTracker>>,
    /// Lock-free count of active/revoking Doppel local escrow grants (`0` on unsplit or
    /// non-escrow DBs -> ONE atomic load, `0` locks, `0` heap allocs; `AC-T1.14.7`).
    escrow_active_count: AtomicU64,
    /// Lock-free monotonic escrow catalog change counter (`0` until first escrow grant activates).
    escrow_epoch: AtomicU64,
    /// Exact authoritative Group 1 `row.ranges.escrow_next_epoch` (`0` until first grant activates;
    /// compared against `owner_group`'s `max_active_owner_escrow_epoch` for linearizable reads/writes).
    catalog_escrow_epoch: AtomicU64,
    /// Live Doppel local escrow grant snapshot synced under `PgDatabases::catalog`.
    live_escrow: RwLock<Arc<LiveEscrowGrants>>,
    /// Lazily allocated bounded hot-row cross-group add vs read counter (`0` heap bytes until
    /// first cross-group additive update or escrowed read; `AC-T1.14.7`).
    escrow_traffic: OnceLock<Mutex<EscrowTrafficTracker>>,
    /// Set when `DROP DATABASE ... WITH (FORCE)` or isolated group failure retires this runtime so
    /// already-bound sessions immediately terminate cleanly (`57P01` / `57P03`).
    evicted: AtomicBool,
    /// Monotonic session-termination epoch (`TerminateOtherDBBackends`, PG 19 `dbcommands.c`):
    /// incremented immediately when `DROP DATABASE ... WITH (FORCE)` starts so already-bound
    /// sessions terminate with `57P01` before catalog fsync without permanently poisoning the DB
    /// if the subsequent Raft commit is aborted.
    terminate_gen: AtomicU64,
    /// Event-driven wakers for idle client sessions waiting on this database (`0` heap bytes when
    /// empty, never populated for the built-in `postgres` control database).
    evict_waiters: Mutex<EvictWaiters>,
}

impl PgDatabase {
    /// Wraps a database row and its opened home [`PgRuntime`] with zero live sessions.
    #[must_use]
    pub fn new(row: Arc<DatabaseRow>, home: PgRuntime) -> Arc<Self> {
        let initial_epoch = u64::from(!row.is_home_only());
        let initial_schema_v = row.schema_version();
        let initial_horizon = row.schema_f1().lease_horizon_hlc;
        let live = Arc::new(LiveRanges {
            epoch: initial_epoch,
            ranges: row.ranges.clone(),
            local_holders: row.local_holders.clone(),
        });
        let live_schema = Arc::new(LiveSchema {
            version: initial_schema_v,
            state: row.schema_f1().clone(),
            lease_expiry_hlc: initial_horizon,
        });
        let initial_escrow_count =
            u64::try_from(row.ranges.escrow_grants.len()).unwrap_or(u64::MAX);
        let initial_escrow_epoch = row.ranges.escrow_next_epoch;
        let live_escrow = Arc::new(LiveEscrowGrants {
            epoch: initial_escrow_epoch,
            grants: row.ranges.escrow_grants.clone(),
        });
        Arc::new(Self {
            row,
            home: Arc::new(home),
            sessions: AtomicUsize::new(0),
            range_epoch: AtomicU64::new(initial_epoch),
            live_ranges: RwLock::new(live),
            schema_version: AtomicU64::new(initial_schema_v),
            live_schema: RwLock::new(live_schema),
            schema_leases: OnceLock::new(),
            sequence_cache: OnceLock::new(),
            table_seq_defaults: OnceLock::new(),
            ensured_unique_groups: OnceLock::new(),
            unsplit_written_bytes: AtomicU64::new(0),
            range_weights: OnceLock::new(),
            escrow_active_count: AtomicU64::new(initial_escrow_count),
            escrow_epoch: AtomicU64::new(initial_escrow_epoch),
            catalog_escrow_epoch: AtomicU64::new(initial_escrow_epoch),
            live_escrow: RwLock::new(live_escrow),
            escrow_traffic: OnceLock::new(),
            evicted: AtomicBool::new(false),
            terminate_gen: AtomicU64::new(0),
            evict_waiters: Mutex::new(EvictWaiters::default()),
        })
    }

    /// Lock-free monotonic routing epoch (`0` only when both `ranges` and `local_holders` are
    /// empty; `0` locks, `0` heap allocations on the unsplit fast path).
    #[must_use]
    pub fn range_epoch(&self) -> u64 {
        self.range_epoch.load(Ordering::Acquire)
    }

    /// Lock-free monotonic F1 online schema version (`0` on unsplit / no-F1-DDL DBs; `0` locks,
    /// `0` heap allocations).
    #[must_use]
    pub fn schema_version(&self) -> u64 {
        self.schema_version.load(Ordering::Acquire)
    }

    /// Lock-free count of active/revoking Doppel local escrow grants (`0` on unsplit/non-escrow
    /// DBs; ONE atomic load, `0` locks, `0` heap allocations; `AC-T1.14.7`).
    #[must_use]
    pub fn escrow_active_count(&self) -> u64 {
        self.escrow_active_count.load(Ordering::Acquire)
    }

    /// Lock-free monotonic Doppel escrow change counter (`0` when no grant has ever activated).
    #[must_use]
    pub fn escrow_epoch(&self) -> u64 {
        self.escrow_epoch.load(Ordering::Acquire)
    }

    /// Authoritative Group 1 `escrow_next_epoch` observed by this node (`0` locks, `0` allocs).
    #[must_use]
    pub fn catalog_escrow_epoch(&self) -> u64 {
        self.catalog_escrow_epoch.load(Ordering::Acquire)
    }

    /// Current live Doppel local escrow grant snapshot for this database (`AC-T1.14.7`).
    #[must_use]
    pub fn live_escrow(&self) -> Arc<LiveEscrowGrants> {
        Arc::clone(
            &self
                .live_escrow
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Records one cross-group additive update from `holder_group != owner_group` and returns
    /// `true` once cross-group adds exceed `reads + participant_count` (`R48 §5.6`, `AC-T1.14.7`).
    pub fn record_escrow_cross_group_add(
        &self,
        key: EscrowKey,
        holder_group: GroupId,
        participant_count: usize,
    ) -> bool {
        let tracker = self
            .escrow_traffic
            .get_or_init(|| Mutex::new(EscrowTrafficTracker::default()));
        tracker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .record_cross_group_add(key, holder_group, participant_count)
    }

    /// Records a read targeting `(table_oid, pk_key)` and returns any tracked escrow keys on
    /// `table_oid` where reads now strictly outnumber adds (`R48 §5.6`).
    #[must_use]
    pub fn record_escrow_read(&self, table_oid: u32, pk_key: Option<&str>) -> Vec<EscrowKey> {
        let tracker = self
            .escrow_traffic
            .get_or_init(|| Mutex::new(EscrowTrafficTracker::default()));
        tracker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .record_read(table_oid, pk_key)
    }

    /// Whether any cross-group additive updates have been tracked on this database (`0` locks).
    #[must_use]
    pub fn has_tracked_escrow_traffic(&self) -> bool {
        self.escrow_traffic.get().is_some()
    }

    /// Records a read targeting `(table_oid, pk_key)` when cross-group additive traffic is being
    /// tracked so read-modify-write keys (`reads >= adds`) never falsely activate escrow (`R48 §5.6`).
    pub fn record_escrow_read_if_tracked(&self, table_oid: u32, pk_key: Option<&str>) {
        if let Some(tracker) = self.escrow_traffic.get() {
            let _ = tracker
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .record_read(table_oid, pk_key);
        }
    }

    /// Resets workload-activation traffic counters for one revoked escrow key.
    pub fn reset_escrow_traffic_key(&self, key: &EscrowKey) {
        if let Some(tracker) = self.escrow_traffic.get() {
            tracker
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .reset_key(key);
        }
    }

    /// Resets workload-activation traffic counters for an entire table (e.g. DDL / DROP TABLE).
    pub fn reset_escrow_traffic_table(&self, table_oid: u32) {
        if let Some(tracker) = self.escrow_traffic.get() {
            tracker
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .reset_table(table_oid);
        }
    }

    /// Current live `(epoch, RangeMap, local_holders)` snapshot for this database.
    #[must_use]
    pub fn live_ranges(&self) -> Arc<LiveRanges> {
        Arc::clone(
            &self
                .live_ranges
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Current live F1 online schema snapshot for this database (`AC-T1.14.5`).
    #[must_use]
    pub fn live_schema(&self) -> Arc<LiveSchema> {
        Arc::clone(
            &self
                .live_schema
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Installs a granted F1 [`SchemaLease`] into this database's lock-free lease cache
    /// (allocating the cache lazily on first F1 schema change so unsplit DBs pay `0` bytes).
    pub fn install_schema_lease(&self, lease: SchemaLease) -> Result<LeaseInstall, SchemaRefusal> {
        let cache = self
            .schema_leases
            .get_or_init(|| SchemaLeaseCache::new(schema_lease_cache_capacity()));
        cache.install(lease)
    }

    /// Checks this node's held F1 [`SchemaLease`] for `table_id` (`0` for database-wide lease)
    /// against `now_latest_hlc` (`AC-T1.14.5`).
    pub fn check_schema_lease(
        &self,
        table_id: u64,
        now_latest_hlc: u64,
    ) -> Result<SchemaLease, SchemaRefusal> {
        let Some(cache) = self.schema_leases.get() else {
            return Err(SchemaRefusal::NoLease { table_id });
        };
        let lease = cache.lease(table_id)?;
        lease.assert_valid(now_latest_hlc)?;
        Ok(lease)
    }

    /// Adopts a coordinator-granted F1 schema lease on this node, updating both the lock-free
    /// lease cache and `live_schema.lease_expiry_hlc`.
    pub fn adopt_schema_lease(&self, version: u64, lease_expiry_hlc: u64) {
        if version == 0 {
            return;
        }
        let _ = self.install_schema_lease(SchemaLease {
            table_id: 0,
            version,
            lease_expiry_hlc,
        });
        let mut guard = self
            .live_schema
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if version > guard.version
            || (version == guard.version && lease_expiry_hlc > guard.lease_expiry_hlc)
        {
            let mut next = (**guard).clone();
            next.version = version;
            next.lease_expiry_hlc = lease_expiry_hlc;
            for &table_id in next.state.tables.keys() {
                let _ = self.install_schema_lease(SchemaLease {
                    table_id,
                    version,
                    lease_expiry_hlc,
                });
            }
            *guard = Arc::new(next);
            self.schema_version.fetch_max(version, Ordering::Release);
        }
    }

    /// Takes the next cached sequence value from this node's pre-allocated durable block, if one
    /// is available and valid for the current invalidation epoch (`W49-5b`).
    #[must_use]
    pub fn take_cached_sequence_value(&self, seq_name: &str) -> Option<i64> {
        self.sequence_cache
            .get()
            .and_then(|cache| cache.take_cached(seq_name))
    }

    /// Installs a newly Raft-persisted sequence block `[first..=end]` (step `increment`) into this
    /// node's lazy cache and consumes `first` immediately (`W49-5b`).
    #[must_use]
    pub fn install_sequence_block(
        &self,
        seq_name: &str,
        first: i64,
        end: i64,
        increment: i64,
        epoch: u64,
    ) -> i64 {
        let cache = self.sequence_cache.get_or_init(SequenceBlockCache::default);
        cache.install_and_take_first(seq_name, first, end, increment, epoch)
    }

    /// Invalidates cached sequence block(s) on this node when `setval`, `ALTER SEQUENCE`, or
    /// `DROP SEQUENCE` commits on `home` (`W49-5b`).
    pub fn invalidate_sequence_cache(&self, seq_name: Option<&str>, new_epoch: u64) {
        let cache = self.sequence_cache.get_or_init(SequenceBlockCache::default);
        cache.invalidate(seq_name, new_epoch);
    }

    /// Drops any locally cached sequence block tail for `seq_name` without raising its epoch floor.
    pub fn drop_cached_sequence_block(&self, seq_name: &str) {
        if let Some(cache) = self.sequence_cache.get() {
            cache.drop_block(seq_name);
        }
    }

    /// Derives the requested sequence block size from the active session concurrency on this
    /// database (`no-picked-constants`: 1 session -> 1, `N` concurrent sessions -> `N`; the
    /// authoritative home allocator further raises this to at least the sequence's `CACHE` clause).
    #[must_use]
    pub fn sequence_concurrency_hint(&self) -> u64 {
        u64::try_from(self.sessions().max(1)).unwrap_or(1)
    }

    /// Looks up cached sequence-backed column defaults for `table_name`, if populated.
    #[must_use]
    pub fn cached_table_seq_defaults(&self, table_name: &str) -> Option<Vec<TableSeqDefault>> {
        let map = self.table_seq_defaults.get()?;
        map.read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(table_name)
            .cloned()
    }

    /// Records sequence-backed column defaults for `table_name` in this database's lazy cache.
    pub fn set_cached_table_seq_defaults(&self, table_name: &str, defs: Vec<TableSeqDefault>) {
        let map = self
            .table_seq_defaults
            .get_or_init(|| RwLock::new(BTreeMap::new()));
        map.write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(table_name.to_owned(), defs);
    }

    /// Clears cached sequence-backed column defaults for `table_name` (or all tables if `None`).
    pub fn invalidate_table_seq_defaults(&self, table_name: Option<&str>) {
        let Some(map) = self.table_seq_defaults.get() else {
            return;
        };
        let mut guard = map.write().unwrap_or_else(PoisonError::into_inner);
        match table_name {
            Some(name) => {
                guard.remove(name);
            }
            None => guard.clear(),
        }
    }

    /// Returns whether `__amphora_pg_unique_keys` is known to exist on `group`.
    #[must_use]
    pub fn is_unique_keys_table_ensured(&self, group: GroupId) -> bool {
        self.ensured_unique_groups.get().is_some_and(|set| {
            set.read()
                .unwrap_or_else(PoisonError::into_inner)
                .contains(&group)
        })
    }

    /// Records that `__amphora_pg_unique_keys` has been created/verified on `group`.
    pub fn mark_unique_keys_table_ensured(&self, group: GroupId) {
        let set = self
            .ensured_unique_groups
            .get_or_init(|| RwLock::new(BTreeSet::new()));
        set.write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(group);
    }

    /// Lock-free written-byte accumulation on unsplit replicated databases (`0` locks, `0` allocs).
    #[inline]
    pub fn record_unsplit_write_bytes(&self, bytes: u64) -> u64 {
        self.unsplit_written_bytes
            .fetch_add(bytes.max(1), Ordering::Relaxed)
            .saturating_add(bytes.max(1))
    }

    /// Cumulative written bytes observed while unsplit (reset after auto-split trigger check).
    #[must_use]
    pub fn unsplit_written_bytes(&self) -> u64 {
        self.unsplit_written_bytes.load(Ordering::Relaxed)
    }

    /// Resets the inline unsplit written-bytes accumulator after an auto-split scan.
    pub fn reset_unsplit_written_bytes(&self) {
        self.unsplit_written_bytes.store(0, Ordering::Relaxed);
    }

    /// Records a write at key position `pos` of `bytes` weight for `(table_oid, group)` into this
    /// database's bounded [`Weights`] reservoir (`AC-T1.14.6`).
    pub fn record_range_write(&self, table_oid: u32, group: GroupId, pos: Pos, bytes: u64) {
        let tracker = self
            .range_weights
            .get_or_init(|| Mutex::new(RangeWeightTracker::default()));
        tracker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .record(table_oid, group, pos, bytes);
    }

    /// Clears recorded write-load weights for `(table_oid, group)` after a split/move/merge.
    pub fn clear_range_weights(&self, table_oid: u32, group: GroupId) {
        if let Some(tracker) = self.range_weights.get() {
            tracker
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear_table_group(table_oid, group);
        }
    }

    /// Computes the live [`Cut`] and `(approx_bytes, write_ops)` from recorded write weights for
    /// `(table_oid, group)`, if any.
    #[must_use]
    pub fn range_weight_cut(&self, table_oid: u32, group: GroupId) -> Option<(Cut, u64, u64)> {
        let tracker = self.range_weights.get()?;
        let guard = tracker.lock().unwrap_or_else(PoisonError::into_inner);
        let entry = guard.entries.get(&(table_oid, group))?;
        let cut = entry.weights.cut()?;
        Some((cut, entry.approx_bytes, entry.write_ops))
    }

    /// Returns `Some(Cut)` when `(table_oid, group)` exceeds the derived automatic split byte
    /// threshold (`auto_split_range_bytes(SNAPSHOT_CHUNK_TARGET_BYTES, voter_count)`), has a
    /// valid two-sided key cut, AND `SharedPgLog` retains admission headroom (`AC-T1.14.6`,
    /// `no-picked-constants`).
    #[must_use]
    pub fn check_auto_split_eligible(
        &self,
        table_oid: u32,
        group: GroupId,
        voter_count: usize,
        distinct_groups: usize,
        max_groups: Option<usize>,
    ) -> Option<Cut> {
        if let Some(limit) = max_groups
            && !auto_split_admission_headroom(distinct_groups, limit, voter_count)
        {
            return None;
        }
        let threshold = auto_split_range_bytes(SNAPSHOT_CHUNK_TARGET_BYTES, voter_count);
        let (cut, approx_bytes, _) = self.range_weight_cut(table_oid, group)?;
        if approx_bytes >= threshold && cut.left > 0 && cut.right > 0 {
            Some(cut)
        } else {
            None
        }
    }

    /// Returns any `(table_oid, GroupId, Cut)` across this database's tracked ranges currently
    /// eligible for automatic online split (`AC-T1.14.6`).
    #[must_use]
    pub fn next_auto_split_candidate(
        &self,
        voter_count: usize,
        distinct_groups: usize,
        max_groups: Option<usize>,
    ) -> Option<(u32, GroupId, Cut)> {
        if let Some(limit) = max_groups
            && !auto_split_admission_headroom(distinct_groups, limit, voter_count)
        {
            return None;
        }
        let threshold = auto_split_range_bytes(SNAPSHOT_CHUNK_TARGET_BYTES, voter_count);
        let tracker = self.range_weights.get()?;
        let guard = tracker.lock().unwrap_or_else(PoisonError::into_inner);
        for (&(table_oid, group), entry) in &guard.entries {
            if entry.approx_bytes >= threshold
                && let Some(cut) = entry.weights.cut()
                && cut.left > 0
                && cut.right > 0
            {
                return Some((table_oid, group, cut));
            }
        }
        None
    }

    /// Synchronizes live `(range_epoch, RangeMap, local_holders)` AND live F1 `(schema_version,
    /// SchemaF1State, SchemaLease)` from authoritative `row` (`AC-T1.14.2`, `AC-T1.14.5`).
    pub(crate) fn sync_row_routing(&self, row: &DatabaseRow) {
        let mut guard = self
            .live_ranges
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let routing_changed = guard.ranges.tables != row.ranges.tables
            || guard.local_holders != row.local_holders
            || guard.ranges.draining_local_holders != row.ranges.draining_local_holders;
        if routing_changed || guard.ranges != row.ranges {
            let next_epoch = if routing_changed {
                guard.epoch.saturating_add(1).max(1)
            } else {
                guard.epoch
            };
            *guard = Arc::new(LiveRanges {
                epoch: next_epoch,
                ranges: row.ranges.clone(),
                local_holders: row.local_holders.clone(),
            });
            if routing_changed {
                self.range_epoch.store(next_epoch, Ordering::Release);
            }
        }
        drop(guard);

        let new_v = row.schema_version();
        let new_f1 = row.schema_f1();
        let mut sguard = self
            .live_schema
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if sguard.version != new_v || sguard.state != *new_f1 {
            let expiry = if new_v == 0 {
                0
            } else {
                let carried = if new_v == sguard.version {
                    sguard.lease_expiry_hlc
                } else {
                    0
                };
                new_f1.lease_horizon_hlc.max(carried)
            };
            if new_v > 0 && expiry > 0 {
                let _ = self.install_schema_lease(SchemaLease {
                    table_id: 0,
                    version: new_v,
                    lease_expiry_hlc: expiry,
                });
                for &table_id in new_f1.tables.keys() {
                    let _ = self.install_schema_lease(SchemaLease {
                        table_id,
                        version: new_v,
                        lease_expiry_hlc: expiry,
                    });
                }
            }
            *sguard = Arc::new(LiveSchema {
                version: new_v,
                state: new_f1.clone(),
                lease_expiry_hlc: expiry,
            });
            self.schema_version.store(new_v, Ordering::Release);
        }
        drop(sguard);

        let new_escrow_count = u64::try_from(row.ranges.escrow_grants.len()).unwrap_or(u64::MAX);
        let new_catalog_escrow_epoch = row.ranges.escrow_next_epoch;
        if new_escrow_count != 0
            || self.escrow_active_count.load(Ordering::Acquire) != 0
            || new_catalog_escrow_epoch != self.catalog_escrow_epoch.load(Ordering::Acquire)
        {
            let mut eguard = self
                .live_escrow
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            if eguard.grants != row.ranges.escrow_grants || eguard.epoch != new_catalog_escrow_epoch
            {
                let next_escrow_epoch = eguard
                    .epoch
                    .max(new_catalog_escrow_epoch)
                    .saturating_add(u64::from(eguard.grants != row.ranges.escrow_grants));
                *eguard = Arc::new(LiveEscrowGrants {
                    epoch: next_escrow_epoch,
                    grants: row.ranges.escrow_grants.clone(),
                });
                self.escrow_epoch
                    .store(next_escrow_epoch, Ordering::Release);
            }
            self.catalog_escrow_epoch
                .fetch_max(new_catalog_escrow_epoch, Ordering::AcqRel);
            self.escrow_active_count
                .store(new_escrow_count, Ordering::Release);
        }
    }

    fn wake_evict_waiters(&self) {
        let wakers = {
            let mut guard = self
                .evict_waiters
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut guard.wakers)
        };
        for (_, waker) in wakers {
            waker.wake();
        }
    }

    /// Marks this database handle permanently evicted and wakes every parked session immediately
    /// so `DROP DATABASE ... WITH (FORCE)` releases threads, storage, and descriptors promptly.
    pub fn evict(&self) {
        self.evicted.store(true, Ordering::Release);
        self.wake_evict_waiters();
    }

    /// Terminates all currently bound sessions with `57P01` (`TerminateOtherDBBackends`) without
    /// marking the database permanently unavailable for future logins if the drop later aborts.
    pub fn terminate_sessions(&self) {
        self.terminate_gen.fetch_add(1, Ordering::AcqRel);
        self.wake_evict_waiters();
    }

    /// Returns `true` once this database was force-dropped or evicted due to an isolated failure.
    #[must_use]
    pub fn is_evicted(&self) -> bool {
        self.evicted.load(Ordering::Acquire)
    }

    /// Returns `true` if this database is permanently evicted OR `terminate_sessions` fired after
    /// `bound_gen`.
    #[must_use]
    pub fn is_evicted_for_gen(&self, bound_gen: u64) -> bool {
        self.evicted.load(Ordering::Acquire)
            || self.terminate_gen.load(Ordering::Acquire) != bound_gen
    }

    /// The catalog row describing this database.
    #[must_use]
    pub fn row(&self) -> &Arc<DatabaseRow> {
        &self.row
    }

    /// The home [`PgRuntime`] serving this database's catalog, sequences, and unsplit tables.
    #[must_use]
    pub fn home(&self) -> &PgRuntime {
        &self.home
    }

    /// Cloned [`Arc<PgRuntime>`] handle for the home group.
    #[must_use]
    pub fn home_arc(&self) -> Arc<PgRuntime> {
        Arc::clone(&self.home)
    }

    /// Exact count of currently bound client sessions (`DROP DATABASE` checks this in `W48A-3`).
    #[must_use]
    pub fn sessions(&self) -> usize {
        self.sessions.load(Ordering::Acquire)
    }

    /// Binds one client session to this database, returning an RAII [`DatabaseTarget`] guard.
    #[must_use]
    pub fn bind(self: &Arc<Self>) -> DatabaseTarget {
        let bound_gen = self.terminate_gen.load(Ordering::Acquire);
        let _ = self
            .sessions
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                Some(n.saturating_add(1))
            });
        DatabaseTarget {
            db: Arc::clone(self),
            bound_gen,
        }
    }
}

/// RAII session handle bound once at login (`R48 §4.2`).
///
/// Increments [`PgDatabase::sessions`] on bind and decrements it on [`Drop`] so disconnects and
/// unwinds never leak live session counts.
pub struct DatabaseTarget {
    db: Arc<PgDatabase>,
    bound_gen: u64,
}

impl DatabaseTarget {
    /// The hosted [`PgDatabase`] this session is bound to.
    #[must_use]
    pub fn database(&self) -> &Arc<PgDatabase> {
        &self.db
    }

    /// Termination epoch captured when this session bound (`TerminateOtherDBBackends`).
    #[must_use]
    pub fn bound_gen(&self) -> u64 {
        self.bound_gen
    }

    /// Returns `true` once this session's database was evicted or its sessions were force-terminated.
    #[must_use]
    pub fn is_evicted(&self) -> bool {
        self.db.is_evicted_for_gen(self.bound_gen)
    }

    /// Canonical database name returned by `current_database()`.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.db.row.name
    }

    /// The catalog row for this session's database.
    #[must_use]
    pub fn row(&self) -> &Arc<DatabaseRow> {
        &self.db.row
    }

    /// The home [`PgRuntime`] for this session's database.
    #[must_use]
    pub fn home(&self) -> &PgRuntime {
        &self.db.home
    }

    /// Home Raft [`GroupId`] for this session's database.
    #[must_use]
    pub fn home_group(&self) -> GroupId {
        self.db.row.home
    }

    /// Lock-free monotonic routing epoch (`0` only when both `ranges` and `local_holders` are
    /// empty; `0` locks, `0` heap allocations).
    #[must_use]
    pub fn range_epoch(&self) -> u64 {
        self.db.range_epoch()
    }

    /// Lock-free monotonic F1 schema version (`0` on unsplit / no-F1-DDL DBs; `0` locks, `0`
    /// heap allocations).
    #[must_use]
    pub fn schema_version(&self) -> u64 {
        self.db.schema_version()
    }

    /// Authoritative live `(epoch, RangeMap, local_holders)` snapshot for this session's database.
    #[must_use]
    pub fn live_ranges(&self) -> Arc<LiveRanges> {
        self.db.live_ranges()
    }

    /// Authoritative live F1 online schema snapshot for this session's database (`AC-T1.14.5`).
    #[must_use]
    pub fn live_schema(&self) -> Arc<LiveSchema> {
        self.db.live_schema()
    }

    /// Lock-free count of active/revoking Doppel local escrow grants (`0` locks, `0` allocs).
    #[must_use]
    pub fn escrow_active_count(&self) -> u64 {
        self.db.escrow_active_count()
    }

    /// Lock-free monotonic Doppel escrow change counter (`0` when no grant has ever activated).
    #[must_use]
    pub fn escrow_epoch(&self) -> u64 {
        self.db.escrow_epoch()
    }

    /// Authoritative Group 1 `escrow_next_epoch` observed by this node (`0` locks, `0` allocs).
    #[must_use]
    pub fn catalog_escrow_epoch(&self) -> u64 {
        self.db.catalog_escrow_epoch()
    }

    /// Authoritative live Doppel local escrow grant snapshot (`AC-T1.14.7`).
    #[must_use]
    pub fn live_escrow(&self) -> Arc<LiveEscrowGrants> {
        self.db.live_escrow()
    }
}

impl Drop for DatabaseTarget {
    fn drop(&mut self) {
        let _ = self
            .db
            .sessions
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                Some(n.saturating_sub(1))
            });
    }
}

struct DatabaseOpSlot {
    result: Option<Result<DatabaseOpDone, PgError>>,
    waker: Option<Waker>,
}

struct DatabaseOpPoolState {
    workers: BTreeMap<u64, std::thread::JoinHandle<()>>,
    finished: Vec<u64>,
    next_id: u64,
    stopped: bool,
}

struct WorkerDoneGuard {
    id: u64,
    state: Arc<Mutex<DatabaseOpPoolState>>,
}

impl Drop for WorkerDoneGuard {
    fn drop(&mut self) {
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        guard.finished.push(self.id);
    }
}

/// Bounded, lazily spawned, cleanly joined worker tracker for off-shard `CREATE DATABASE` /
/// `DROP DATABASE` operations (`CLAUDE.md §2`, `fail-safely`, `no-picked-constants`).
///
/// Spawns zero idle threads at startup, caps concurrent operations at `max_workers` (derived from
/// `SharedPgLog::max_groups` / `single_block_group_capacity(PAGE_SIZE)`), refuses excess
/// concurrency with typed `53400` (`configuration_limit_exceeded`), reaps finished handles on
/// subsequent spawns, and joins all remaining workers cleanly on shutdown or drop.
struct DatabaseOpPool {
    max_workers: usize,
    stopped: AtomicBool,
    state: Arc<Mutex<DatabaseOpPoolState>>,
}

impl DatabaseOpPool {
    fn new(max_workers: usize) -> Self {
        Self {
            max_workers: max_workers.max(1),
            stopped: AtomicBool::new(false),
            state: Arc::new(Mutex::new(DatabaseOpPoolState {
                workers: BTreeMap::new(),
                finished: Vec::new(),
                next_id: 0,
                stopped: false,
            })),
        }
    }

    fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    fn reap_finished(&self) {
        let handles: Vec<std::thread::JoinHandle<()>> = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let done_ids = std::mem::take(&mut guard.finished);
            let mut handles = Vec::with_capacity(done_ids.len());
            for id in done_ids {
                if let Some(handle) = guard.workers.remove(&id) {
                    handles.push(handle);
                }
            }
            handles
        };
        for handle in handles {
            let _ = handle.join();
        }
    }

    fn spawn(
        &self,
        work: impl FnOnce() -> Result<DatabaseOpDone, PgError> + Send + 'static,
    ) -> Result<DatabaseOpWaiter, PgError> {
        self.reap_finished();
        let slot = Arc::new(Mutex::new(DatabaseOpSlot {
            result: None,
            waker: None,
        }));
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.stopped || self.stopped.load(Ordering::Acquire) {
            return Err(PgError::error(
                ADMIN_SHUTDOWN,
                "database host is shutting down",
            ));
        }
        if guard.workers.len() >= self.max_workers {
            return Err(PgError::error(
                CONFIGURATION_LIMIT_EXCEEDED,
                format!(
                    "too many concurrent database catalog operations in progress (limit {})",
                    self.max_workers
                ),
            ));
        }
        guard.next_id = guard.next_id.wrapping_add(1);
        let id = guard.next_id;
        let worker_slot = Arc::clone(&slot);
        let pool_state = Arc::clone(&self.state);
        let handle = std::thread::Builder::new()
            .name("amphora.pg-db-op".into())
            .spawn(move || {
                let _done = WorkerDoneGuard {
                    id,
                    state: pool_state,
                };
                let res = work();
                let waker = {
                    let mut slot_guard = worker_slot.lock().unwrap_or_else(PoisonError::into_inner);
                    slot_guard.result = Some(res);
                    slot_guard.waker.take()
                };
                if let Some(waker) = waker {
                    waker.wake();
                }
            })
            .map_err(|err| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    format!("spawning database operation worker: {err}"),
                )
            })?;
        guard.workers.insert(id, handle);
        Ok(DatabaseOpWaiter { slot })
    }

    fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        guard.stopped = true;
    }

    fn join_all(&self) {
        self.stop();
        let handles: Vec<std::thread::JoinHandle<()>> = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            guard.finished.clear();
            std::mem::take(&mut guard.workers).into_values().collect()
        };
        for handle in handles {
            let _ = handle.join();
        }
    }
}

/// Non-blocking async waiter for an off-shard `CREATE DATABASE` or `DROP DATABASE` operation
/// (`event-driven`: wakes the session's `Waker` on completion without blocking any `hyper-rt` shard).
pub(crate) struct DatabaseOpWaiter {
    slot: Arc<Mutex<DatabaseOpSlot>>,
}

impl DatabaseOpWaiter {
    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<Result<DatabaseOpDone, PgError>> {
        let mut guard = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(res) = guard.result.take() {
            return Poll::Ready(res);
        }
        guard.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// Node-wide PostgreSQL database registry (`R48 §4.2`): one unified path for standalone and
/// replicated modes across TCP, UDS, and `--pg-shm`.
pub struct PgDatabases {
    /// Control database (`postgres`, `GroupId(1)`), held directly without map lookup.
    control: Arc<PgDatabase>,
    /// Latest committed catalog snapshot (read once per login and on `pg_database` queries).
    catalog: RwLock<Arc<PgCatalog>>,
    /// Event-driven change notification for waiters on `catalog` or `open` state (`CREATE`/`DROP`).
    catalog_changed: (Mutex<u64>, Condvar),
    /// All databases open on this node, indexed by home [`GroupId`].
    open: RwLock<BTreeMap<GroupId, Arc<PgDatabase>>>,
    /// Non-home range & `KeyMap::Local` holder runtimes hosted on this node (`AC-T1.14.3`),
    /// empty for home-only Option A databases (zero duplicate per-DB control state).
    range_groups: RwLock<BTreeMap<GroupId, Arc<PgRuntime>>>,
    /// Node-wide remote PG execution hub attached once `MuxPeerHub` is live (`AC-T1.14.3`).
    remote_hub: OnceLock<Arc<RemotePgHub>>,
    /// Serializes standalone `__amphora_pg_databases` commits.
    standalone_catalog_lock: Mutex<()>,
    /// Default preferred leader stored on newly created rows (`W48A-4` overrides via rebalance).
    default_lead: NodeId,
    /// Local node identity (`NodeId(1)` in standalone mode).
    node_id: NodeId,
    /// Deadline used for control-group consensus & lifecycle waits.
    deadline: Duration,
    /// Event-driven wake bell into the dedicated [`crate::postgres::host::GroupHost`] thread.
    host_wake: RwLock<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// Cumulative non-control group failures drained and isolated by [`GroupHost`].
    isolated_failures_drained: AtomicU64,
    /// Latest local open failure reason per non-control group so failed `CREATE DATABASE`
    /// surfaces the concrete cause and rolls back without leaking a zombie `Creating` row.
    open_failures: Mutex<BTreeMap<GroupId, String>>,
    /// Bounded, cleanly joined worker pool for concurrent `CREATE DATABASE` / `DROP DATABASE`
    /// operations (derived from `max_groups`, never spawning unbounded detached OS threads).
    db_ops: DatabaseOpPool,
    /// Optional deterministic reshard phase hook for integration & crash testing (`AC-T1.14.6`).
    reshard_phase_hook: RwLock<Option<ReshardPhaseHook>>,
    /// Deduplication registry + condition variable for `(database, table_oid)` reshard drivers
    /// currently running or intentionally paused on this node (`no-shared-writes`, `event-driven`).
    active_reshard_drivers: Arc<(Mutex<ReshardDriverRegistry>, Condvar)>,
    /// Cumulative committed cross-group Parallel Commits on this node (`AC-T1.14.7`).
    xgroup_commits_total: AtomicU64,
    /// Cumulative committed Doppel local escrow adds on this node (`AC-T1.14.7`).
    local_escrow_adds_total: AtomicU64,
    /// Cumulative completed Doppel escrow revocations on this node (`AC-T1.14.7`).
    escrow_revocations_total: AtomicU64,
    /// Cumulative completed Doppel escrow allowance replenishes on this node (`AC-T1.14.7`).
    escrow_replenishes_total: AtomicU64,
    /// Serializes node-local Doppel escrow grant/revoke/replenish control transitions.
    escrow_control_lock: Mutex<()>,
    /// Shared multi-group `postgres-raft.log` in replicated mode (`None` in standalone mode).
    /// Declared last so `control` and `open` release their group handles before the log closes.
    shared_log: Option<SharedPgLog>,
}

impl Drop for PgDatabases {
    fn drop(&mut self) {
        self.shutdown_db_ops();
    }
}

impl PgDatabases {
    /// Creates a standalone registry holding only the `postgres` control database, honoring the
    /// configured operation `deadline` (`--deadline-ms`).
    #[must_use]
    pub fn standalone(runtime: PgRuntime, deadline: Duration) -> Arc<Self> {
        Self::new_inner(NodeId(1), NodeId(1), deadline, runtime, None)
    }

    /// Opens the replicated `postgres` control database (`GroupId(1)`) on the node's shared
    /// multi-group `postgres-raft.log` and wraps both in [`PgDatabases`].
    pub(crate) fn open_replicated(open: ReplicatedPgOpen<'_>) -> anyhow::Result<Arc<Self>> {
        let node_id = NodeId(open.config.node_id);
        let deadline = open.deadline;
        let lead = NodeId(
            open.config
                .voters
                .first()
                .copied()
                .unwrap_or(open.config.node_id),
        );
        let (runtime, shared_log) = PgRuntime::open_replicated(open)?;
        Ok(Self::new_inner(
            lead,
            node_id,
            deadline,
            runtime,
            Some(shared_log),
        ))
    }

    fn new_inner(
        lead: NodeId,
        node_id: NodeId,
        deadline: Duration,
        runtime: PgRuntime,
        shared_log: Option<SharedPgLog>,
    ) -> Arc<Self> {
        let catalog = Arc::new(PgCatalog::initial(lead));
        let control_row = catalog
            .databases
            .values()
            .next()
            .cloned()
            .unwrap_or_else(|| Arc::new(DatabaseRow::control(lead)));
        let control = PgDatabase::new(Arc::clone(&control_row), runtime);
        let mut open = BTreeMap::new();
        open.insert(control_row.home, Arc::clone(&control));
        let max_db_ops = shared_log
            .as_ref()
            .map(SharedPgLog::max_groups)
            .unwrap_or_else(|| {
                crate::database::replicated::single_block_group_capacity(
                    amphora_engine::storage::versioned::page::PAGE_SIZE,
                )
                .unwrap_or(1)
            })
            .max(1);
        Arc::new(Self {
            control,
            catalog: RwLock::new(catalog),
            catalog_changed: (Mutex::new(0), Condvar::new()),
            open: RwLock::new(open),
            range_groups: RwLock::new(BTreeMap::new()),
            remote_hub: OnceLock::new(),
            standalone_catalog_lock: Mutex::new(()),
            default_lead: lead,
            node_id,
            deadline,
            host_wake: RwLock::new(None),
            isolated_failures_drained: AtomicU64::new(0),
            open_failures: Mutex::new(BTreeMap::new()),
            db_ops: DatabaseOpPool::new(max_db_ops),
            reshard_phase_hook: RwLock::new(None),
            active_reshard_drivers: Arc::new((
                Mutex::new(ReshardDriverRegistry::default()),
                Condvar::new(),
            )),
            xgroup_commits_total: AtomicU64::new(0),
            local_escrow_adds_total: AtomicU64::new(0),
            escrow_revocations_total: AtomicU64::new(0),
            escrow_replenishes_total: AtomicU64::new(0),
            escrow_control_lock: Mutex::new(()),
            shared_log,
        })
    }

    /// Configured operation deadline (`--deadline-ms`) for catalog consensus and lifecycle waits.
    #[must_use]
    pub(crate) fn deadline(&self) -> Duration {
        self.deadline
    }

    /// Direct reference to the `postgres` control database (`GroupId(1)`).
    #[must_use]
    pub fn control(&self) -> &Arc<PgDatabase> {
        &self.control
    }

    /// Default preferred leader node ID for new databases.
    #[must_use]
    pub(crate) fn default_lead(&self) -> NodeId {
        self.default_lead
    }

    /// Local node ID (`NodeId(1)` in standalone mode).
    #[must_use]
    pub(crate) fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Shared multi-group `postgres-raft.log` in replicated mode (`None` in standalone mode).
    #[must_use]
    pub(crate) fn shared_log(&self) -> Option<&SharedPgLog> {
        self.shared_log.as_ref()
    }

    /// All group IDs persisted in the shared `postgres-raft.log` (empty in standalone mode).
    pub fn shared_log_groups(&self) -> Result<Vec<GroupId>, amphora_api::Refusal> {
        match &self.shared_log {
            Some(log) => log.groups(),
            None => Ok(Vec::new()),
        }
    }

    /// Physical flush and frame counters of the node-shared `postgres-raft.log` (`None` standalone).
    #[must_use]
    pub fn shared_log_stats(&self) -> Option<SharedPgLogStats> {
        self.shared_log.as_ref()?.stats().ok()
    }

    /// Serializes standalone `__amphora_pg_databases` transactions.
    pub(crate) fn lock_standalone_catalog(&self) -> MutexGuard<'_, ()> {
        self.standalone_catalog_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Attaches the dedicated `GroupHost` event-driven wakeup callback.
    pub(crate) fn set_host_wake(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        *self
            .host_wake
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(wake);
    }

    /// Clears the `GroupHost` wakeup callback on shutdown.
    pub(crate) fn clear_host_wake(&self) {
        *self
            .host_wake
            .write()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// Whether a live [`crate::postgres::host::GroupHost`] is attached to this registry.
    #[must_use]
    pub(crate) fn has_host(&self) -> bool {
        self.host_wake
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .is_some()
    }

    /// Rings `GroupHost` event-driven (`ZERO` polling).
    pub(crate) fn wake_host(&self) {
        let cb = self
            .host_wake
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(cb) = cb {
            cb();
        }
    }

    fn notify_catalog_waiters(&self) {
        let (lock, cv) = &self.catalog_changed;
        let mut seq = lock.lock().unwrap_or_else(PoisonError::into_inner);
        *seq = seq.wrapping_add(1);
        cv.notify_all();
    }

    /// Event-driven wait on [`PgCatalog`] and open-group updates bounded strictly by `until`.
    pub(crate) fn wait_catalog_until<T>(
        &self,
        until: Instant,
        mut check: impl FnMut(&PgCatalog) -> Option<Result<T, PgError>>,
    ) -> Result<T, PgError> {
        let (lock, cv) = &self.catalog_changed;
        let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if self.db_ops.is_stopped() {
                return Err(PgError::error(
                    ADMIN_SHUTDOWN,
                    "database host is shutting down",
                ));
            }
            let snap = self.catalog();
            if let Some(done) = check(&snap) {
                return done;
            }
            let now = Instant::now();
            let Some(remaining) = until.checked_duration_since(now) else {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    "timed out waiting for database lifecycle transition",
                ));
            };
            if remaining.is_zero() {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    "timed out waiting for database lifecycle transition",
                ));
            }
            let (next_guard, _) = cv
                .wait_timeout(guard, remaining)
                .unwrap_or_else(PoisonError::into_inner);
            guard = next_guard;
        }
    }

    /// Returns an immutable snapshot of the current [`PgCatalog`].
    #[must_use]
    pub fn catalog(&self) -> Arc<PgCatalog> {
        Arc::clone(&self.catalog.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Replaces the live [`PgCatalog`] snapshot monotonically (never regressing to an older epoch),
    /// synchronizes live `(range_epoch, RangeMap, local_holders)` on every open [`PgDatabase`]
    /// under the SAME catalog lock as [`Self::register_open`], and notifies any waiting
    /// `CREATE`/`DROP` sessions (`AC-T1.14.2`).
    pub fn set_catalog(&self, catalog: Arc<PgCatalog>) {
        let mut to_evict = Vec::new();
        let updated = {
            let mut guard = self.catalog.write().unwrap_or_else(PoisonError::into_inner);
            if catalog.epoch > guard.epoch || (catalog.epoch == guard.epoch && *catalog != **guard)
            {
                *guard = Arc::clone(&catalog);
                let open = self.open.read().unwrap_or_else(PoisonError::into_inner);
                for row in catalog.databases.values() {
                    if row.home == self.control.row.home {
                        self.control.sync_row_routing(row);
                    } else if let Some(db) = open.get(&row.home) {
                        db.sync_row_routing(row);
                        if matches!(row.state, DatabaseState::Dropping { force: true, .. }) {
                            to_evict.push(Arc::clone(db));
                        }
                    }
                }
                true
            } else {
                false
            }
        };
        if updated {
            // Establish Dekker store-load ordering against `bind_login`'s increment-then-recheck.
            std::sync::atomic::fence(Ordering::SeqCst);
            for db in to_evict {
                db.evict();
            }
            self.notify_catalog_waiters();
        }
    }

    /// Records a local `GroupHost::exec_open` failure reason for `group` and wakes waiters.
    pub(crate) fn record_group_open_failure(&self, group: GroupId, reason: String) {
        self.open_failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(group, reason);
        self.notify_catalog_waiters();
    }

    /// Clears any cached local open failure reason for `group`.
    pub(crate) fn clear_group_open_failure(&self, group: GroupId) {
        self.open_failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&group);
    }

    /// Returns the latest local open failure reason for `group`, if any.
    #[must_use]
    pub(crate) fn group_open_failure(&self, group: GroupId) -> Option<String> {
        self.open_failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&group)
            .cloned()
    }

    /// Takes and clears the latest local open failure reason for `group`, if any.
    #[must_use]
    pub(crate) fn take_group_open_failure(&self, group: GroupId) -> Option<String> {
        self.open_failures
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&group)
    }

    /// Registers an opened database group on this node under the SAME catalog lock as
    /// [`Self::set_catalog`], initializing its live `(range_epoch, RangeMap, local_holders)` from
    /// the current authoritative catalog row rather than a stale pre-open `spec.row` snapshot
    /// (`AC-T1.14.2`).
    pub fn register_open(&self, db: Arc<PgDatabase>) {
        self.clear_group_open_failure(db.row.home);
        let evict_now = {
            let cat = self.catalog.read().unwrap_or_else(PoisonError::into_inner);
            let mut evict = false;
            if let Some(current_row) = cat.row_by_group(db.row.home) {
                db.sync_row_routing(current_row);
                if matches!(
                    current_row.state,
                    DatabaseState::Dropping { force: true, .. }
                ) && current_row.home != self.control.row.home
                {
                    evict = true;
                }
            }
            self.open
                .write()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(db.row.home, Arc::clone(&db));
            evict
        };
        if evict_now {
            db.evict();
        }
        self.notify_catalog_waiters();
    }

    /// Attaches the node-wide [`RemotePgHub`] for stateful single-group remote execution
    /// (`AC-T1.14.3`).
    pub(crate) fn set_remote_hub(&self, hub: Arc<RemotePgHub>) {
        let _ = self.remote_hub.set(hub);
    }

    /// Returns the attached [`RemotePgHub`], if running on a replicated node.
    #[must_use]
    pub fn remote_hub(&self) -> Option<&Arc<RemotePgHub>> {
        self.remote_hub.get()
    }

    /// Registers an opened non-home range or `KeyMap::Local` holder runtime on this node without
    /// duplicating per-DB control state (`AC-T1.14.3`).
    pub fn register_range_group(&self, group: GroupId, runtime: Arc<PgRuntime>) {
        if group == self.control.row.home {
            return;
        }
        self.clear_group_open_failure(group);
        self.range_groups
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(group, runtime);
        self.notify_catalog_waiters();
    }

    /// Unregisters a closed non-home range or `KeyMap::Local` holder runtime on this node.
    pub fn unregister_range_group(&self, group: GroupId) {
        if group == self.control.row.home {
            return;
        }
        self.range_groups
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&group);
        self.notify_catalog_waiters();
    }

    /// Looks up the local [`PgRuntime`] for ANY hosted physical group (`control`, home `open`, or
    /// non-home `range_groups`; `AC-T1.14.3`).
    #[must_use]
    pub fn group_runtime(&self, group: GroupId) -> Option<Arc<PgRuntime>> {
        if group == self.control.row.home {
            return Some(self.control.home_arc());
        }
        if let Some(db) = self
            .open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&group)
        {
            return Some(db.home_arc());
        }
        self.range_groups
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&group)
            .cloned()
    }

    /// Durably records `group` in `database`'s `DatabaseRow::local_holders` via
    /// `PgCatalog::add_local_holder` BEFORE acknowledging a first `KeyMap::Local` write to a
    /// non-home group (`AC-T1.14.3`). Fast-path no-op once already recorded.
    pub fn ensure_local_holder(&self, database: &str, group: GroupId) -> Result<(), PgError> {
        let snap = self.catalog();
        if let Some(row) = snap.databases.get(database)
            && (group == row.home || row.local_holders.contains(&group))
        {
            return Ok(());
        }
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        ensure_local_holder_durable(self, database, group, until)
    }

    /// Removes `group` from the live open map (never removes the control group).
    pub fn unregister_open(&self, group: GroupId) {
        if group == self.control.row.home {
            return;
        }
        self.open
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&group);
        self.range_groups
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&group);
        self.notify_catalog_waiters();
    }

    /// Marks non-control `group` unavailable (`57P03` on new logins, `57P01` on existing sessions)
    /// without affecting the control database or any other hosted database (`R48 §4.2`).
    pub fn mark_group_unavailable(&self, group: GroupId) {
        if group == self.control.row.home {
            return;
        }
        let removed = self
            .open
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&group);
        if let Some(db) = removed {
            db.evict();
        }
        self.range_groups
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&group);
        self.notify_catalog_waiters();
    }

    /// Records that [`crate::postgres::host::GroupHost`] finished draining an isolated non-control
    /// group failure (`R48 §4.2`), returning the cumulative count and waking catalog waiters.
    pub(crate) fn record_isolated_failure_drained(&self) -> u64 {
        let count = self
            .isolated_failures_drained
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1);
        self.notify_catalog_waiters();
        count
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn isolated_failures_drained(&self) -> u64 {
        self.isolated_failures_drained.load(Ordering::Acquire)
    }

    /// Records one committed cross-group Parallel Commit (`AC-T1.14.7`).
    pub fn record_xgroup_commit(&self) {
        self.xgroup_commits_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Cumulative committed cross-group Parallel Commits observed on this node (`AC-T1.14.7`).
    #[must_use]
    pub fn xgroup_commits_total(&self) -> u64 {
        self.xgroup_commits_total.load(Ordering::Relaxed)
    }

    /// Records `count` committed Doppel local escrow adds (`AC-T1.14.7`).
    pub fn record_local_escrow_adds(&self, count: u64) {
        if count > 0 {
            self.local_escrow_adds_total
                .fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Cumulative committed Doppel local escrow adds executed on this node (`AC-T1.14.7`).
    #[must_use]
    pub fn local_escrow_adds_total(&self) -> u64 {
        self.local_escrow_adds_total.load(Ordering::Relaxed)
    }

    /// Records one completed Doppel escrow revocation (`AC-T1.14.7`).
    pub fn record_escrow_revocation(&self) {
        self.escrow_revocations_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Cumulative completed Doppel escrow revocations on this node.
    #[must_use]
    pub fn escrow_revocations_total(&self) -> u64 {
        self.escrow_revocations_total.load(Ordering::Relaxed)
    }

    /// Records one completed Doppel escrow allowance replenish (`AC-T1.14.7`).
    pub fn record_escrow_replenish(&self) {
        self.escrow_replenishes_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Cumulative completed Doppel escrow allowance replenishes on this node.
    #[must_use]
    pub fn escrow_replenishes_total(&self) -> u64 {
        self.escrow_replenishes_total.load(Ordering::Relaxed)
    }

    /// Acquires the node-local Doppel escrow control lock to coalesce concurrent grant/revoke
    /// transitions cleanly.
    pub(crate) fn lock_escrow_control(&self) -> MutexGuard<'_, ()> {
        self.escrow_control_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns `true` when `group` is currently open on this node (home or range group).
    #[must_use]
    pub fn is_group_open(&self, group: GroupId) -> bool {
        if group == self.control.row.home {
            return true;
        }
        if self
            .open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&group)
        {
            return true;
        }
        self.range_groups
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&group)
    }

    /// Returns the open [`PgDatabase`] handle for `group` when currently hosted on this node.
    #[must_use]
    pub fn open_database(&self, group: GroupId) -> Option<Arc<PgDatabase>> {
        if group == self.control.row.home {
            return Some(Arc::clone(&self.control));
        }
        self.open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&group)
            .cloned()
    }

    /// Returns the open [`PgDatabase`] handle for `database` by name when currently hosted.
    #[must_use]
    pub fn open_database_by_name(&self, database: &str) -> Option<Arc<PgDatabase>> {
        if database == self.control.row.name {
            return Some(Arc::clone(&self.control));
        }
        let home = self.catalog().databases.get(database)?.home;
        self.open_database(home)
    }

    /// Lock-free applied F1 `schema_version` on local group `group` (`0` if absent or standalone;
    /// `AC-T1.14.5`).
    #[must_use]
    pub fn group_schema_version(&self, group: GroupId) -> u64 {
        self.group_runtime(group)
            .and_then(|rt| {
                rt.replica
                    .as_ref()
                    .map(|r| r.published_read_point().schema_version())
            })
            .unwrap_or(0)
    }

    /// Current live F1 schema version for `database` (`0` if unsplit / no F1 DDL yet).
    #[must_use]
    pub fn database_schema_version(&self, database: &str) -> u64 {
        if let Some(db) = self.open_database_by_name(database) {
            return db.schema_version();
        }
        self.catalog()
            .databases
            .get(database)
            .map_or(0, |r| r.schema_version())
    }

    /// Adopts a granted F1 schema lease on `database` on this node (`AC-T1.14.5`), returning
    /// the current observed lease expiry HLC.
    pub fn adopt_schema_lease(&self, database: &str, version: u64, lease_expiry_hlc: u64) {
        if let Some(db) = self.open_database_by_name(database) {
            db.adopt_schema_lease(version, lease_expiry_hlc);
        }
        self.notify_catalog_waiters();
    }

    /// Invalidates cached sequence blocks for `database` on this node (`W49-5b`).
    pub fn invalidate_sequence_cache(
        &self,
        database: &str,
        seq_name: Option<&str>,
        new_epoch: u64,
    ) {
        if let Some(db) = self.open_database_by_name(database) {
            db.invalidate_sequence_cache(seq_name, new_epoch);
        }
    }

    /// Spawns a non-blocking online F1 DDL operation on the bounded `db_ops` worker pool so the
    /// `hyper-rt` shard never stalls while phases propagate and backfill runs (`AC-T1.14.5`,
    /// `event-driven`).
    pub(crate) fn spawn_online_ddl<F>(&self, work: F) -> Result<DatabaseOpWaiter, PgError>
    where
        F: FnOnce() -> Result<DatabaseOpDone, PgError> + Send + 'static,
    {
        self.db_ops.spawn(work)
    }

    /// Registers or clears a deterministic phase-boundary hook invoked by the online SQL reshard
    /// driver (`AC-T1.14.6`, `tests-assert-behaviour`).
    pub fn set_reshard_phase_hook(&self, hook: Option<ReshardPhaseHook>) {
        *self
            .reshard_phase_hook
            .write()
            .unwrap_or_else(PoisonError::into_inner) = hook;
    }

    /// Invokes the registered reshard phase hook (if any), returning [`ReshardHookAction::Continue`]
    /// when unset.
    #[must_use]
    pub(crate) fn invoke_reshard_phase_hook(&self, event: ReshardPhaseEvent) -> ReshardHookAction {
        let hook = self
            .reshard_phase_hook
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        match hook {
            Some(cb) => cb(event),
            None => ReshardHookAction::Continue,
        }
    }

    /// Returns `true` when `database`'s `table_oid` currently has an active local reshard driver.
    #[must_use]
    pub(crate) fn is_reshard_driver_active(&self, database: &str, table_oid: u32) -> bool {
        let guard = self
            .active_reshard_drivers
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.active.contains(&(database.to_owned(), table_oid))
    }

    /// Returns `true` when `op_id` on `(database, table_oid)` was explicitly paused on this node
    /// via `ReshardHookAction::StopDriver`.
    #[must_use]
    pub(crate) fn is_reshard_driver_paused(
        &self,
        database: &str,
        table_oid: u32,
        op_id: OpId,
    ) -> bool {
        let guard = self
            .active_reshard_drivers
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .paused
            .get(&(database.to_owned(), table_oid))
            .is_some_and(|&paused_op| paused_op == op_id)
    }

    /// Prunes local paused-driver markers for jobs that have finished or advanced to a new `OpId`.
    pub(crate) fn prune_paused_reshard_drivers(&self, active_jobs: &BTreeMap<(String, u32), OpId>) {
        let mut guard = self
            .active_reshard_drivers
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .paused
            .retain(|k, op_id| active_jobs.get(k) == Some(op_id));
    }

    /// Claims exclusive local driver ownership for `(database, table_oid)` on this node without
    /// blocking (`None` when another driver is already active).
    pub(crate) fn try_claim_reshard_driver(
        &self,
        database: &str,
        table_oid: u32,
    ) -> Option<ReshardDriverGuard> {
        let key = (database.to_owned(), table_oid);
        let mut guard = self
            .active_reshard_drivers
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !guard.active.insert(key.clone()) {
            return None;
        }
        guard.paused.remove(&key);
        Some(ReshardDriverGuard {
            key,
            registry: Arc::clone(&self.active_reshard_drivers),
        })
    }

    /// Event-driven claim of exclusive local driver ownership for `(database, table_oid)`: waits
    /// on the registry `Condvar` until any stopping driver drops its [`ReshardDriverGuard`],
    /// clears any local pause marker, and returns the new guard (`event-driven`).
    pub(crate) fn claim_reshard_driver_wait(
        &self,
        database: &str,
        table_oid: u32,
        until: Instant,
    ) -> Result<ReshardDriverGuard, PgError> {
        let key = (database.to_owned(), table_oid);
        let (lock, cv) = &*self.active_reshard_drivers;
        let mut guard = lock.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if self.is_db_ops_stopped() {
                return Err(PgError::error(
                    ADMIN_SHUTDOWN,
                    "database operations are shutting down",
                ));
            }
            if guard.active.insert(key.clone()) {
                guard.paused.remove(&key);
                return Ok(ReshardDriverGuard {
                    key,
                    registry: Arc::clone(&self.active_reshard_drivers),
                });
            }
            let Some(rem) = until.checked_duration_since(Instant::now()) else {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    format!(
                        "timed out waiting for active reshard driver on {database}.{table_oid}"
                    ),
                ));
            };
            let (next_guard, _) = cv
                .wait_timeout(guard, rem)
                .unwrap_or_else(PoisonError::into_inner);
            guard = next_guard;
        }
    }

    /// Triggers an online SQL range `Split` of `table_name` on `source_group` (`AC-T1.14.6`):
    /// computes the split cut via `reshard::plan::cut` on live key weights when `explicit_cut`
    /// is `None`, allocates a fresh group (or uses `explicit_target_group` for colocated shared
    /// groups) with least-loaded voter placement from `choose_initial_lead`, and drives all
    /// phases (`Prepare -> Copy -> CatchUp -> Fence -> Final Tail -> Flip -> Cleanup`) cleanly.
    pub fn trigger_range_split(
        self: &Arc<Self>,
        database: &str,
        table_name: &str,
        source_group: GroupId,
        explicit_cut: Option<Pos>,
        target_lead: Option<NodeId>,
    ) -> Result<SqlReshardJob, PgError> {
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        run_trigger_range_split(
            self,
            TriggerRangeSplitArgs {
                database,
                table_name,
                source_group,
                explicit_cut,
                explicit_target_group: None,
                target_lead,
                until,
            },
        )
    }

    /// Like [`Self::trigger_range_split`], allowing placement onto an explicit same-database
    /// target group (including an existing shared non-home group for multi-table colocation;
    /// `AC-T1.14.6`).
    pub fn trigger_range_split_to_group(
        self: &Arc<Self>,
        database: &str,
        table_name: &str,
        source_group: GroupId,
        explicit_cut: Option<Pos>,
        explicit_target_group: Option<GroupId>,
        target_lead: Option<NodeId>,
    ) -> Result<SqlReshardJob, PgError> {
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        run_trigger_range_split(
            self,
            TriggerRangeSplitArgs {
                database,
                table_name,
                source_group,
                explicit_cut,
                explicit_target_group,
                target_lead,
                until,
            },
        )
    }

    /// Resumes any durable in-flight [`SqlReshardJob`] for `(database, table_oid)` to completion
    /// (`AC-T1.14.6`, crash-recovery test helper). Returns `Ok(None)` if no job is active.
    pub fn resume_sql_reshard(
        self: &Arc<Self>,
        database: &str,
        table_oid: u32,
    ) -> Result<Option<SqlReshardJob>, PgError> {
        let Some(job) = self
            .catalog()
            .databases
            .get(database)
            .and_then(|r| r.ranges.active_reshard_jobs.get(&table_oid))
            .cloned()
        else {
            return Ok(None);
        };
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        drive_sql_reshard_job(
            self,
            database,
            table_oid,
            job.op_id,
            None,
            ReshardDriverClaim::WaitUntil,
            until,
        )
        .map(Some)
    }

    /// Triggers an online SQL range `Move` of `table_name`'s span on `from_group` to a new or
    /// existing destination group (`AC-T1.14.6`), preserving sibling tables and `local_holders`
    /// on `from_group`.
    pub fn trigger_range_move(
        self: &Arc<Self>,
        database: &str,
        table_name: &str,
        from_group: GroupId,
        target_lead: Option<NodeId>,
        target_group: Option<GroupId>,
    ) -> Result<SqlReshardJob, PgError> {
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        run_trigger_range_move(
            self,
            database,
            table_name,
            from_group,
            target_lead,
            target_group,
            until,
        )
    }

    /// Triggers an online SQL range `Merge` of `table_name`'s span on `from_group` into adjacent
    /// survivor `into_group` (`AC-T1.14.6`), preserving sibling tables and `local_holders` on
    /// `from_group`.
    pub fn trigger_range_merge(
        self: &Arc<Self>,
        database: &str,
        table_name: &str,
        from_group: GroupId,
        into_group: GroupId,
    ) -> Result<SqlReshardJob, PgError> {
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        run_trigger_range_merge(self, database, table_name, from_group, into_group, until)
    }

    /// Atomically and idempotently drains all committed `KeyMap::Local` rows from non-home
    /// `source_group` into `database`'s `home` group, removes `source_group` from
    /// `DatabaseRow::local_holders` in Group 1, and triggers physical retirement once all four
    /// B8 retirement invariants hold (`AC-T1.14.6`). Returns the number of rows drained.
    pub fn drain_local_holder_to_home(
        self: &Arc<Self>,
        database: &str,
        source_group: GroupId,
    ) -> Result<u64, PgError> {
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        run_drain_local_holder_to_home(self, database, source_group, until)
    }

    /// Current monotonic HLC nanoseconds observed by this node for F1 schema leases.
    #[must_use]
    pub fn now_schema_hlc_ns(&self) -> u64 {
        advance_hlc_ns(0)
    }

    /// All open non-control database and range Raft replica handles (`GroupId(2+)`) for graceful
    /// shutdown settling (`Daemon::shutdown`).
    #[must_use]
    pub(crate) fn open_user_replicas(&self) -> Vec<(GroupId, ReplicaHandle)> {
        let mut reps: Vec<(GroupId, ReplicaHandle)> = self
            .open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter_map(|(&group, db)| {
                if group == self.control.row.home {
                    None
                } else {
                    db.home().replica.clone().map(|rep| (group, rep))
                }
            })
            .collect();
        for (&group, rt) in self
            .range_groups
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
        {
            if group != self.control.row.home
                && let Some(rep) = rt.replica.clone()
            {
                reps.push((group, rep));
            }
        }
        reps
    }

    /// Returns `true` once [`Self::stop_db_ops`] has initiated shutdown for background ops.
    #[must_use]
    pub(crate) fn is_db_ops_stopped(&self) -> bool {
        self.db_ops.stopped.load(Ordering::Acquire)
    }

    /// Marks catalog operation workers stopping and wakes any parked `wait_catalog_until` or
    /// reshard-driver waits.
    pub(crate) fn stop_db_ops(&self) {
        self.db_ops.stop();
        self.active_reshard_drivers.1.notify_all();
        self.notify_catalog_waiters();
    }

    /// Joins every tracked `CREATE DATABASE` / `DROP DATABASE` worker thread cleanly.
    pub(crate) fn join_db_ops(&self) {
        self.db_ops.join_all();
    }

    /// Stops and joins every tracked catalog operation worker thread cleanly on teardown.
    pub(crate) fn shutdown_db_ops(&self) {
        self.stop_db_ops();
        self.join_db_ops();
    }

    /// Spawns a non-blocking `CREATE DATABASE` operation running off the `hyper-rt` shard.
    pub(crate) fn start_create_database(
        self: &Arc<Self>,
        name: String,
        owner: String,
    ) -> Result<DatabaseOpWaiter, PgError> {
        if !self.has_host() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "CREATE DATABASE requires a running database host",
            ));
        }
        let dbs = Arc::clone(self);
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        self.db_ops
            .spawn(move || run_create_database(&dbs, &name, &owner, until))
    }

    /// Immediately terminates active sessions on non-control database `name` (`57P01`,
    /// PostgreSQL 19 `TerminateOtherDBBackends`) when `DROP DATABASE ... WITH (FORCE)` begins.
    pub(crate) fn terminate_sessions_for(&self, name: &str, session_db: &str) {
        if name == self.control.row.name || name == session_db {
            return;
        }
        let catalog = self.catalog();
        let Some(row) = catalog.databases.get(name) else {
            return;
        };
        if row.home == self.control.row.home {
            return;
        }
        if let Some(db) = self.open_database(row.home) {
            db.terminate_sessions();
        }
    }

    /// Spawns a non-blocking `DROP DATABASE` operation running off the `hyper-rt` shard.
    pub(crate) fn start_drop_database(
        self: &Arc<Self>,
        name: String,
        session_db: String,
        missing_ok: bool,
        force: bool,
    ) -> Result<DatabaseOpWaiter, PgError> {
        if !self.has_host() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "DROP DATABASE requires a running database host",
            ));
        }
        if force {
            self.terminate_sessions_for(&name, &session_db);
        }
        let dbs = Arc::clone(self);
        let until = Instant::now()
            .checked_add(self.deadline)
            .unwrap_or_else(Instant::now);
        self.db_ops
            .spawn(move || run_drop_database(&dbs, &name, &session_db, missing_ok, force, until))
    }

    /// Block-derived multi-group capacity of the shared `postgres-raft.log` in replicated mode
    /// (`None` in standalone mode).
    #[must_use]
    pub fn shared_log_capacity(&self) -> Option<usize> {
        self.shared_log.as_ref().map(SharedPgLog::max_groups)
    }

    /// Live session count for `group` (zero if not open).
    #[must_use]
    pub fn sessions_for(&self, group: GroupId) -> usize {
        if group == self.control.row.home {
            return self.control.sessions();
        }
        self.open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&group)
            .map_or(0, |db| db.sessions())
    }

    /// Resolves `(database, user)` once at login and binds an RAII [`DatabaseTarget`] (`R48 §4.2`).
    ///
    /// - Exact database match first, else role-name default resolves to `"postgres"`, else `3D000`.
    /// - Non-`Ready` (`Creating` / `Dropping`) or not-yet-open groups refuse `57P03`.
    /// - Control database (`postgres`, `GroupId(1)`) binds `self.control` directly without taking
    ///   the `open` map lock.
    pub fn bind_login(&self, database: &str, user: &str) -> Result<DatabaseTarget, PgError> {
        let catalog = self.catalog();
        let row = catalog
            .resolve_login(database, user)
            .map_err(|refusal| refusal.to_pg_error())?;
        if row.home == self.control.row.home {
            return Ok(self.control.bind());
        }
        let open = self
            .open
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&row.home)
            .cloned();
        let Some(db) = open else {
            return Err(PgError::fatal(
                CANNOT_CONNECT_NOW,
                format!("database \"{}\" is not open on this node yet", row.name),
            ));
        };
        // Dekker bind-then-recheck (`no-shared-writes`): increment `db.sessions` FIRST and then
        // re-read `db.is_evicted()` and `self.catalog()` across a `SeqCst` fence so a concurrent
        // non-`FORCE` `DROP DATABASE` (which publishes `Dropping` before reading `db.sessions()`)
        // cannot observe `sessions == 0` while this login proceeds to bind.
        let target = db.bind();
        std::sync::atomic::fence(Ordering::SeqCst);
        if db.is_evicted() {
            drop(target);
            return Err(PgError::fatal(
                CANNOT_CONNECT_NOW,
                format!("database \"{}\" is not open on this node yet", row.name),
            ));
        }
        let latest = self.catalog();
        let still_ready = latest
            .databases
            .get(&row.name)
            .is_some_and(|cur| cur.home == row.home && cur.state == DatabaseState::Ready);
        if !still_ready {
            drop(target);
            return Err(PgError::fatal(
                CANNOT_CONNECT_NOW,
                format!(
                    "database \"{}\" is not currently accepting connections",
                    row.name
                ),
            ));
        }
        Ok(target)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::catalog::{DatabaseState, POSTGRES_DB_NAME, RangeMap};
    use crate::postgres::wire::{Severity, SqlState};

    fn standalone_runtime(dir: &std::path::Path, name: &str) -> PgRuntime {
        let budget = crate::memory::process();
        PgRuntime::open(&dir.join(name), &budget, 4, false).unwrap()
    }

    #[test]
    fn w48a_1_databases_bind_login_and_raii_session_refcount() {
        let dir = tempfile::tempdir().unwrap();
        let dbs = PgDatabases::standalone(
            standalone_runtime(dir.path(), "postgres.db"),
            Duration::from_secs(10),
        );
        assert_eq!(dbs.control().sessions(), 0);

        // Exact match + role fallback both bind `postgres` and track exact live session count.
        let t1 = dbs.bind_login("postgres", "alice").unwrap();
        assert_eq!(t1.name(), POSTGRES_DB_NAME);
        assert_eq!(dbs.control().sessions(), 1);

        let t2 = dbs.bind_login("alice", "alice").unwrap();
        assert_eq!(t2.name(), POSTGRES_DB_NAME);
        assert_eq!(dbs.control().sessions(), 2);

        // Dropping a target (including during unwind) decrements back cleanly with zero leak.
        let unwind_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let t3 = dbs.bind_login("postgres", "bob").unwrap();
            assert_eq!(dbs.control().sessions(), 3);
            let _hold = t3;
            panic!("simulated session abort");
        }));
        assert!(unwind_res.is_err());
        assert_eq!(dbs.control().sessions(), 2);

        drop(t1);
        assert_eq!(dbs.control().sessions(), 1);
        drop(t2);
        assert_eq!(dbs.control().sessions(), 0);
    }

    #[test]
    fn w48a_1_databases_bind_login_routes_second_database_and_refuses_3d000_57p03() {
        let dir = tempfile::tempdir().unwrap();
        let dbs = PgDatabases::standalone(
            standalone_runtime(dir.path(), "postgres.db"),
            Duration::from_secs(10),
        );

        // Unknown DB -> 3D000.
        let err = dbs.bind_login("ghost", "alice").err().unwrap();
        assert_eq!(err.severity, Severity::Fatal);
        assert_eq!(err.code, SqlState::INVALID_CATALOG_NAME);

        // Add `app` (Ready, not yet open -> 57P03), `making` (Creating -> 57P03), `leaving`
        // (Dropping -> 57P03) to catalog snapshot.
        let mut next = (*dbs.catalog()).clone();
        next.epoch = 1;
        let app_row = Arc::new(DatabaseRow {
            oid: 16384,
            name: "app".to_owned(),
            owner: "alice".to_owned(),
            state: DatabaseState::Ready,
            home: GroupId(2),
            lead: NodeId(1),
            ranges: RangeMap::default(),
            local_holders: BTreeSet::new(),
        });
        next.databases
            .insert("app".to_owned(), Arc::clone(&app_row));
        next.databases.insert(
            "making".to_owned(),
            Arc::new(DatabaseRow {
                oid: 16385,
                name: "making".to_owned(),
                owner: "alice".to_owned(),
                state: DatabaseState::Creating { op: 1 },
                home: GroupId(3),
                lead: NodeId(1),
                ranges: RangeMap::default(),
                local_holders: BTreeSet::new(),
            }),
        );
        next.databases.insert(
            "leaving".to_owned(),
            Arc::new(DatabaseRow {
                oid: 16386,
                name: "leaving".to_owned(),
                owner: "alice".to_owned(),
                state: DatabaseState::Dropping {
                    op: 2,
                    force: false,
                },
                home: GroupId(4),
                lead: NodeId(1),
                ranges: RangeMap::default(),
                local_holders: BTreeSet::new(),
            }),
        );
        dbs.set_catalog(Arc::new(next));

        assert_eq!(
            dbs.bind_login("app", "alice").err().unwrap().code,
            CANNOT_CONNECT_NOW
        );
        assert_eq!(
            dbs.bind_login("making", "alice").err().unwrap().code,
            CANNOT_CONNECT_NOW
        );
        assert_eq!(
            dbs.bind_login("leaving", "alice").err().unwrap().code,
            CANNOT_CONNECT_NOW
        );

        // Once Group 2 is registered open, `app` binds cleanly with its own session counter.
        let app_db = PgDatabase::new(app_row, standalone_runtime(dir.path(), "app.db"));
        dbs.register_open(app_db);
        let bound = dbs.bind_login("app", "alice").unwrap();
        assert_eq!(bound.name(), "app");
        assert_eq!(dbs.sessions_for(GroupId(2)), 1);
        assert_eq!(dbs.sessions_for(GroupId(1)), 0);
        drop(bound);
        assert_eq!(dbs.sessions_for(GroupId(2)), 0);
    }

    #[test]
    fn w48a_4b_set_catalog_monotonic_deadline_and_eviction_waker() {
        let dir = tempfile::tempdir().unwrap();
        let custom_deadline = Duration::from_millis(1750);
        let dbs = PgDatabases::standalone(
            standalone_runtime(dir.path(), "postgres.db"),
            custom_deadline,
        );
        assert_eq!(dbs.deadline(), custom_deadline);

        // Monotonic `set_catalog`: advancing epoch succeeds, older epoch is ignored.
        let (e1, row1) = dbs
            .catalog()
            .begin_create("alpha", "alice", NodeId(1), None)
            .unwrap();
        let e2 = e1.finish_create("alpha", 1).unwrap();
        dbs.set_catalog(Arc::new(e2.clone()));
        assert_eq!(dbs.catalog().epoch, e2.epoch);
        dbs.set_catalog(Arc::new(e1));
        assert_eq!(
            dbs.catalog().epoch,
            e2.epoch,
            "stale lower-epoch catalog snapshot must never regress live snapshot"
        );
        assert_eq!(dbs.catalog().databases["alpha"].state, DatabaseState::Ready);

        // `EvictionFuture` parks until `PgDatabase::evict()` fires and wakes immediately.
        let app_db = PgDatabase::new(row1, standalone_runtime(dir.path(), "alpha.db"));
        let woken = Arc::new(AtomicBool::new(false));
        struct FlagWake(Arc<AtomicBool>);
        impl std::task::Wake for FlagWake {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Release);
            }
        }
        let waker = Waker::from(Arc::new(FlagWake(Arc::clone(&woken))));
        let mut cx = Context::from_waker(&waker);
        let mut ev_fut = EvictionFuture::new(Arc::downgrade(&app_db), 0);
        assert_eq!(Pin::new(&mut ev_fut).poll(&mut cx), Poll::Pending);
        assert!(!woken.load(Ordering::Acquire));

        app_db.evict();
        assert!(
            woken.load(Ordering::Acquire),
            "PgDatabase::evict must wake parked session immediately"
        );
        assert_eq!(Pin::new(&mut ev_fut).poll(&mut cx), Poll::Ready(()));
    }

    #[test]
    fn w48a_5b_database_op_pool_bounds_concurrency_with_53400_and_joins_on_shutdown() {
        let pool = DatabaseOpPool::new(2);
        let entered = Arc::new(std::sync::Barrier::new(3));
        let release = Arc::new(std::sync::Barrier::new(3));

        let mut waiters = Vec::new();
        for _ in 0..2 {
            let e = Arc::clone(&entered);
            let r = Arc::clone(&release);
            waiters.push(
                pool.spawn(move || {
                    e.wait();
                    r.wait();
                    Ok(DatabaseOpDone::Created)
                })
                .unwrap(),
            );
        }
        // Both workers are now active; a 3rd concurrent op must be refused with typed 53400.
        entered.wait();
        let err = pool
            .spawn(|| Ok(DatabaseOpDone::Created))
            .err()
            .expect("3rd concurrent op past limit=2 must be refused");
        assert_eq!(err.code, CONFIGURATION_LIMIT_EXCEEDED);

        // Release the 2 active ops, wait for both to complete, and verify a 3rd op now succeeds
        // after finished workers are reaped.
        release.wait();
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        for waiter in &waiters {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Poll::Ready(res) = waiter.poll(&mut cx) {
                    assert_eq!(res.unwrap(), DatabaseOpDone::Created);
                    break;
                }
                assert!(Instant::now() < deadline, "worker did not finish");
                std::thread::yield_now();
            }
        }
        // Wait for `WorkerDoneGuard` to register finished IDs before spawning again.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match pool.spawn(|| Ok(DatabaseOpDone::Created)) {
                Ok(w) => {
                    loop {
                        if let Poll::Ready(res) = w.poll(&mut cx) {
                            assert_eq!(res.unwrap(), DatabaseOpDone::Created);
                            break;
                        }
                        assert!(Instant::now() < deadline);
                        std::thread::yield_now();
                    }
                    break;
                }
                Err(e) if e.code == CONFIGURATION_LIMIT_EXCEEDED && Instant::now() < deadline => {
                    std::thread::yield_now();
                }
                Err(e) => panic!("unexpected error after workers completed: {e:?}"),
            }
        }

        pool.join_all();
        let after_stop = pool
            .spawn(|| Ok(DatabaseOpDone::Created))
            .err()
            .expect("spawn after shutdown must be refused");
        assert_eq!(after_stop.code, ADMIN_SHUTDOWN);
    }
}
