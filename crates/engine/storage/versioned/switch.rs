//! Amphora: the switch that puts a connection's B-trees on the versioned storage (G7 step 2,
//! `AC-NS.2.1`; Amphora's `docs/design/engine.md`, decision 13). Off by default: the pager's
//! B-trees stay the engine's storage until the engine's suites pass on this one.
//!
//! A database's connections share one versioned storage, made by the first connection that asks
//! for it: [`ConnectOpts::with_versioned_storage`](crate::ConnectOpts::with_versioned_storage), or
//! `AMPHORA_STORAGE=versioned` in the environment (so the engine's suites run on it unchanged).
//! With it on, the executor's cursors are [`VersionedCursor`]s on its trees, a tree's id is its
//! root page in `sqlite_schema` (tree 1 is `sqlite_schema` itself), and each SQL transaction is one
//! transaction of the storage, begun by its first cursor and committed or rolled back where the
//! pager's ends. The pager still runs beside it for what the trees don't hold yet: the database
//! header (the schema cookie, the user version). Only a program that writes that header takes the
//! pager's write lock, so writers of rows run beside each other and conflict only on the rows
//! they touch (`PreparedProgram::writes_pager_header`). An index tree's order is recorded in the storage
//! when its first cursor brings it ([`encode_order`]), so a reopened database orders the tree as
//! before it replays a row of it.

use super::blink::{
    batch_wave_width, Comparator, Descender, RoutedProbeOutcome, WaveRoute, MAX_BATCH_WAVE,
};
use super::cursor::{rowid_key, Access, KeyOrder, SharedTxn, VersionedCursor};
use super::disk::{Disk, Files, Simulated};
use super::durable::{
    ApplyResolvedOutcome, CommitDurability, ConsistentBaseExport, Database as VDatabase,
    DurableAdvanceSubscription, GroupMeasure, RecoveryPaceHook, RestoredSnapshotMeta,
    SnapshotReader, SnapshotSummary, SnapshotWriter, HEADER_ROOT_SLOTS,
};
use super::epoch_slots::WorkerTable;
use super::escrow_bamboo::{self, EscrowDelta, EscrowEligibility, EscrowSpec, IntDomain};
use super::memory::Source;
use super::overflow;
use super::pool::Room;
use super::redo::{CommitMeta, Op, RecoveryCut, RedoFloorPin, RedoRecordEntry, RedoSegmentInfo};
use super::txn_arena::{HeaderDelta, HeaderMetadata};
use super::version::{
    Clock, GetIntoCtx, GetIntoState, HeldTree, OverlaySavepoint, ResolvedCommit, RowidTryAlloc,
    Rules, Savepoint, SharedSpeculative, Snapshot, Ts, Txn, TxnScratch, UnwrittenRefusal,
    Validation, VersionedOverlay,
};
use crate::error::LimboError;
use crate::sync::atomic::{fence, AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use crate::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use crate::translate::collate::CollationSeq;
use crate::translate::direct::{
    coerce_and_validate_column, eval_direct_value, not_null_error, unique_pk_error,
    CommutativeDeltaPlan, DirectColumnMeta, DirectValueExpr, InsertRowidSource, PgIntDomain,
    PointDeletePlan, PointInsertPlan, PointLookupRoute, PointUpdatePlan,
};
use crate::types::{
    AsValueRef, ImmutableRecord, IndexInfo, KeyInfo, RecordBuf, Value, ValueIterator, ValueRef,
};
use crate::{Pager, Result};
use amphora_engine_parser::ast::{NullsOrder, SortOrder};
use rustc_hash::FxHashMap;
use smallvec::SmallVec;

/// Cold read-only metadata of a generation's durable checkpoint (`S4a`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableCheckpointInfo {
    pub checkpoint_ts: Ts,
    pub commit_sec: Option<u64>,
    pub raft_index: Option<u64>,
}

/// The environment variable that turns the switch on for every connection: `versioned`.
pub const ENV: &str = "AMPHORA_STORAGE";

/// Whether the environment asks for the versioned storage.
pub fn asked() -> bool {
    std::env::var(ENV).is_ok_and(|v| v == "versioned")
}

/// Whether a test of the pager itself stands aside (G7 step 2, `AC-NS.2.1`): with the switch on,
/// the run that judges the engine's suites on the versioned storage, a test whose subject is the
/// pager (its log, its MVCC store, its coordination between processes, cursors over its pages)
/// says why on stderr and checks nothing; with it off, it runs.
#[cfg(test)]
pub fn pager_only(why: &str) -> bool {
    let on = asked();
    if on {
        eprintln!("pager-only: {why}");
    }
    on
}

/// The trees a storage is made with: tree 0, which no root page names (SQLite's page numbers start
/// at 1), and tree 1, `sqlite_schema` (root page 1). The overflow tree comes after them (2), and
/// every tree made later takes the next id, which is its root page.
const TREES: usize = 2;

/// Shared per-index-tree order slot holding a rollbackable staged [`KeyOrder`] until commit and a
/// wait-free committed [`OnceLock<KeyOrder>`] once its `Op::Ordered` record is durable.
struct OrderSlot {
    committed: OnceLock<KeyOrder>,
    staged: RwLock<Option<(KeyOrder, usize)>>,
    recorded: AtomicBool,
}

impl OrderSlot {
    fn new_unrecorded() -> Self {
        Self {
            committed: OnceLock::new(),
            staged: RwLock::new(None),
            recorded: AtomicBool::new(false),
        }
    }

    fn new_recorded(order: KeyOrder) -> Self {
        let cell = OnceLock::new();
        let _ = cell.set(order);
        Self {
            committed: cell,
            staged: RwLock::new(None),
            recorded: AtomicBool::new(true),
        }
    }

    #[inline]
    fn get_cloned(&self) -> Option<KeyOrder> {
        if let Some(order) = self.committed.get() {
            return Some(order.clone());
        }
        self.staged.read().as_ref().map(|(order, _)| order.clone())
    }

    #[inline]
    fn compare(&self, a: &[u8], b: &[u8]) -> std::cmp::Ordering {
        if let Some(order) = self.committed.get() {
            return order.compare(a, b);
        }
        match self.staged.read().as_ref() {
            Some((order, _)) => order.compare(a, b),
            None => a.cmp(b),
        }
    }

    /// Stages `order` while an uncommitted writer holds an active `Op::Ordered` on this slot.
    /// Returns `(effective_order, incremented)` where `incremented` is `true` iff this call
    /// incremented the active stager count and must be paired with [`Self::revert_staged`] or
    /// [`Self::commit_recorded`].
    fn stage(&self, order: KeyOrder) -> (KeyOrder, bool) {
        if let Some(existing) = self.committed.get() {
            return (existing.clone(), false);
        }
        let mut guard = self.staged.write();
        if let Some(existing) = self.committed.get() {
            return (existing.clone(), false);
        }
        match guard.as_mut() {
            Some((existing, count)) => {
                *count = count.saturating_add(1);
                (existing.clone(), true)
            }
            None => {
                *guard = Some((order.clone(), 1));
                (order, true)
            }
        }
    }

    fn revert_staged(&self) {
        if self.is_recorded() {
            return;
        }
        let mut guard = self.staged.write();
        if self.committed.get().is_some() {
            *guard = None;
            return;
        }
        if let Some((_, count)) = guard.as_mut() {
            if *count <= 1 {
                *guard = None;
            } else {
                *count = count.saturating_sub(1);
            }
        }
    }

    fn commit_recorded(&self, fallback: Option<KeyOrder>) {
        if self.committed.get().is_none() {
            let mut guard = self.staged.write();
            let staged_order = guard.take().map(|(order, _)| order);
            if let Some(order) = staged_order.or(fallback) {
                let _ = self.committed.set(order);
            }
        }
        if self.committed.get().is_some() {
            self.recorded.store(true, Ordering::Release);
        }
    }

    #[inline]
    fn is_recorded(&self) -> bool {
        self.recorded.load(Ordering::Acquire)
    }
}

/// RAII guard balancing [`OrderSlot::stage`] until the staged entry transfers to
/// [`SwitchState::staged_recorded_orders`].
struct StagedOrderGuard {
    slot: Option<Arc<OrderSlot>>,
}

impl StagedOrderGuard {
    fn arm(slot: Arc<OrderSlot>) -> Self {
        Self { slot: Some(slot) }
    }

    fn disarm(&mut self) -> Option<Arc<OrderSlot>> {
        self.slot.take()
    }
}

impl Drop for StagedOrderGuard {
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            slot.revert_staged();
        }
    }
}

/// Generation-bound durability fence (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
///
/// Lexicographic ordering on `(gen_id, ts)` guarantees that once `Storage` durably swaps to a
/// newer generation (`current.gen_id > fence.gen_id`), any older generation's pending fence is
/// satisfied cleanly even when the replacement snapshot's MVCC clock starts lower (`ts=20 < 900`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct DurableFence {
    pub gen_id: u64,
    pub ts: Ts,
}

impl DurableFence {
    pub const ZERO: Self = Self { gen_id: 0, ts: 0 };
    pub const MAX: Self = Self {
        gen_id: u64::MAX,
        ts: Ts::MAX,
    };

    #[inline]
    #[must_use]
    pub const fn new(gen_id: u64, ts: Ts) -> Self {
        Self { gen_id, ts }
    }

    /// True iff durable watermark `durable` covers this fence (same generation with
    /// `durable.ts >= self.ts`, or any strictly newer generation `durable.gen_id > self.gen_id`).
    #[inline]
    #[must_use]
    pub const fn is_satisfied_by(self, durable: Self) -> bool {
        durable.gen_id > self.gen_id || (durable.gen_id == self.gen_id && durable.ts >= self.ts)
    }
}

/// Sealed Raft read point published atomically alongside an installed or applied generation
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AppliedReadPoint {
    pub applied_index: u64,
    pub applied_term: u64,
    pub closed_micros: u64,
    pub mvcc_ts: Ts,
    pub gen_id: u64,
}

/// Shared lock-free generation + mutation epoch linking [`Storage`] to [`crate::skipping::SkipRegistry`],
/// so snapshot swaps (`install_snapshot`) and replicated batches (`apply_resolved`) invalidate
/// stale table summaries immediately without taking locks.
#[derive(Debug, Default)]
pub(crate) struct VersionedSkipEpoch {
    gen_id: AtomicU64,
    epoch: AtomicU64,
}

impl VersionedSkipEpoch {
    pub(crate) fn new(initial_gen: u64) -> Self {
        Self {
            gen_id: AtomicU64::new(initial_gen),
            epoch: AtomicU64::new(0),
        }
    }

    #[inline]
    pub(crate) fn on_generation_swap(&self, next_gen_id: u64) {
        self.gen_id.store(next_gen_id, Ordering::Release);
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    #[inline]
    pub(crate) fn on_external_mutation(&self) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
    }

    #[inline]
    pub(crate) fn snapshot(&self) -> (u64, u64) {
        let epoch = self.epoch.load(Ordering::Acquire);
        let gen_id = self.gen_id.load(Ordering::Acquire);
        (gen_id, epoch)
    }
}

/// Immutable published storage generation (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
///
/// Deferred directory unlink (`RetiredGenCleanup`) lives on [`VDatabase`] itself (as its final
/// field) so `gen-<old>/` is unlinked strictly AFTER every OS file handle in `db` closes—even if a
/// cached `Statement`'s recycled `VersionedCursor` outlives this `Arc<Generation>`.
/// `copies` is declared before `db` so per-generation column copies drop their feeds before `db`.
pub struct Generation {
    pub gen_id: u64,
    pub(crate) copies: super::columns_sql::Copies,
    pub db: Arc<VDatabase>,
    orders: RwLock<FxHashMap<u64, Arc<OrderSlot>>>,
    header_cache: AtomicU64,
    applied_point: Mutex<Option<AppliedReadPoint>>,
    /// Per-generation newest snapshot an SSI read served without a transaction past
    /// `durable_published` (Ports & Grittner PVLDB 2012 §4.3 safe snapshot). Lives on `Generation`
    /// so lower-clock replacement generations start cleanly at `0` without cross-generation floor
    /// contamination (`no-implicit-states`).
    ssi_fast_read_floor: AtomicU64,
}

impl Generation {
    fn new(
        gen_id: u64,
        db: Arc<VDatabase>,
        orders: FxHashMap<u64, Arc<OrderSlot>>,
        applied_point: Option<AppliedReadPoint>,
        source: Arc<dyn Source>,
        rebuy: super::columns_sql::Rebuy,
    ) -> Self {
        let initial_cookie = db.schema_cookie();
        let copies = super::columns_sql::Copies::new(source);
        copies.set_rebuy(rebuy);
        Self {
            gen_id,
            copies,
            db,
            orders: RwLock::new(orders),
            header_cache: AtomicU64::new(u64::from(initial_cookie)),
            applied_point: Mutex::new(applied_point),
            ssi_fast_read_floor: AtomicU64::new(0),
        }
    }

    #[inline]
    #[must_use]
    pub fn applied_point(&self) -> Option<AppliedReadPoint> {
        *self.applied_point.lock()
    }

    #[inline]
    pub fn set_applied_point(&self, point: AppliedReadPoint) {
        *self.applied_point.lock() = Some(point);
    }

    #[inline]
    #[must_use]
    pub fn cached_header_cookie(&self) -> u32 {
        u32::try_from(self.header_cache.load(Ordering::Acquire) & 0xffff_ffff).unwrap_or(0)
    }
}

impl Drop for Generation {
    fn drop(&mut self) {
        self.db.stop_durable_flusher();
        self.db.stop_background_checkpoint();
    }
}

/// A read snapshot [`Storage::hold_snapshot_at`] pinned on one generation; dropping it closes the
/// snapshot on that generation, whichever generation is active by then.
pub struct HeldSnapshot {
    // Field order matters: `_pin` drops before `gen` so the worker slot is released while the
    // owning `Generation` is still alive.
    _pin: super::version::SnapshotPin,
    gen: Arc<Generation>,
}

impl HeldSnapshot {
    /// The generation the snapshot is pinned on.
    #[must_use]
    pub fn gen_id(&self) -> u64 {
        self.gen.gen_id
    }
}

/// Wait-free guard giving zero-lock, zero-`Arc::clone` access to a [`VDatabase`] handle from
/// [`Storage`].
pub(crate) struct GenDbGuard(arc_swap::Guard<Arc<Generation>>);

impl std::ops::Deref for GenDbGuard {
    type Target = Arc<VDatabase>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0.db
    }
}

/// Per-connection guard borrowing a [`VDatabase`] handle directly from [`Switch`]'s cached
/// generation without TLS debt traffic or `Arc<Generation>` refcount bouncing.
pub(crate) struct SwitchDbGuard<'a>(crate::sync::RwLockReadGuard<'a, Arc<Generation>>);

impl std::ops::Deref for SwitchDbGuard<'_> {
    type Target = Arc<VDatabase>;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0.db
    }
}

/// Validates and parses the contents of `<path>-versioned/CURRENT` (`"gen-<u64>"`).
fn parse_current_pointer(bytes: &[u8]) -> Result<(u64, String)> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| LimboError::Corrupt("versioned storage: CURRENT pointer is not UTF-8".into()))?
        .trim();
    let suffix = text.strip_prefix("gen-").ok_or_else(|| {
        LimboError::Corrupt(format!(
            "versioned storage: malformed CURRENT pointer {text:?}"
        ))
    })?;
    let gen_id = suffix.parse::<u64>().map_err(|_| {
        LimboError::Corrupt(format!(
            "versioned storage: invalid generation id in CURRENT {text:?}"
        ))
    })?;
    Ok((gen_id, format!("gen-{gen_id}")))
}

/// Resolves the active generation directory from `root_disk/CURRENT` when present (sweeping any
/// orphan `CURRENT.tmp`, superseded `gen-*` directories, and retired flat-root gen-0 files left by
/// a crashed swap), or opens the pre-`CURRENT` flat root at `gen_id = 0` after sweeping any
/// partial `CURRENT.tmp` / `gen-*` leftovers from an interrupted first install.
fn resolve_active_generation_disk(
    root_disk: &Arc<dyn Disk>,
    lanes: usize,
) -> Result<(u64, Arc<dyn Disk>)> {
    let pointer = match root_disk.read_file("CURRENT")? {
        Some(bytes) => bytes,
        None => {
            if let Ok(entries) = root_disk.list_entries() {
                let mut swept = false;
                for entry in entries {
                    if entry == "CURRENT.tmp" {
                        let _ = root_disk.remove_file(&entry);
                        swept = true;
                    } else if entry.starts_with("gen-") {
                        let _ = root_disk.remove_dir_all(&entry);
                        swept = true;
                    }
                }
                if swept {
                    let _ = root_disk.sync_dir();
                }
            }
            return Ok((0, Arc::clone(root_disk)));
        }
    };
    let (gen_id, active_dir) = parse_current_pointer(&pointer)?;
    let active_disk = root_disk.open_subdir(&active_dir, lanes)?;
    if let Ok(entries) = root_disk.list_entries() {
        let mut swept = false;
        for entry in entries {
            if entry == "CURRENT.tmp"
                || entry == "data"
                || entry == "journal"
                || entry == "journal-next"
                || entry == "spill"
                || entry.starts_with("redo")
            {
                let _ = root_disk.remove_file(&entry);
                swept = true;
            } else if entry.starts_with("gen-") && entry != active_dir {
                let _ = root_disk.remove_dir_all(&entry);
                swept = true;
            }
        }
        if swept {
            let _ = root_disk.sync_dir();
        }
    }
    Ok((gen_id, active_disk))
}

/// Opened [`VDatabase`] and its recovered index [`OrderSlot`] map for one storage generation.
type OpenedGeneration = (Arc<VDatabase>, FxHashMap<u64, Arc<OrderSlot>>);

/// Seal-aware exact-cut opener for one generation's [`VDatabase`] and index [`OrderSlot`] map
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
fn open_generation_db_recovering_through(
    active_disk: Arc<dyn Disk>,
    source: &Arc<dyn Source>,
    cut: RecoveryCut,
    pace_hook: Option<RecoveryPaceHook>,
) -> Result<OpenedGeneration> {
    open_generation_db_inner(active_disk, source, cut, pace_hook, true)
}

fn open_generation_db_inner(
    active_disk: Arc<dyn Disk>,
    source: &Arc<dyn Source>,
    cut: RecoveryCut,
    pace_hook: Option<RecoveryPaceHook>,
    enable_bg_checkpoint: bool,
) -> Result<OpenedGeneration> {
    let recovered: Mutex<FxHashMap<u64, Arc<OrderSlot>>> = Mutex::new(FxHashMap::default());
    let db = Arc::new(VDatabase::open_recovering_through(
        active_disk,
        Room::Shared(source.clone()),
        TREES,
        || KeyOrder::rowid().comparator(),
        |tree, bytes| {
            let order = decode_order(bytes)?;
            let slot = Arc::new(OrderSlot::new_recorded(order.clone()));
            recovered.lock().insert(tree, slot);
            Ok(order.comparator())
        },
        cut,
        pace_hook,
    )?);
    let recovered = recovered.into_inner();
    for (tree, slot) in &recovered {
        if slot.get_cloned().is_some_and(|o| o.is_byte_order()) {
            db.v.mark_tree_byte_order(*tree);
        }
    }
    db.v.keep_catalog(1);
    db.enable_commit_sec_clock();
    db.enable_adaptive_lanes();
    if enable_bg_checkpoint {
        db.enable_background_checkpoint();
    }
    Ok((db, recovered))
}

/// A database's versioned storage, shared by its connections, publishing immutable [`Generation`]
/// snapshots atomically behind `storage_gen: AtomicU64`.
fn new_unpinned_write_shards() -> Box<[super::version::CachePadded<AtomicUsize>]> {
    (0..super::version::contention_shard_count())
        .map(|_| super::version::CachePadded(AtomicUsize::new(0)))
        .collect()
}

/// Read-mostly hot atomics co-located on one 128-byte isolated cache line so concurrent point
/// reads hit a single shared L1 line without false sharing against mutable `Storage` counters or
/// locks (`no-shared-writes`).
struct StorageReadHot {
    /// Monotonic generation ID bumped on every durable [`Storage::install_snapshot`] publication.
    storage_gen: AtomicU64,
    /// Packed `(gen << 32) | schema_cookie` (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.2`):
    /// odd `gen` marks an in-flight schema header commit (`SchemaHeaderWriteGuard`), even `gen`
    /// publishes the current committed `schema_cookie` lock-free in a single `Acquire` load.
    schema_cookie_packed: AtomicU64,
    /// Monotonic highest published timestamp at which an escrow slot was registered (`0` if none):
    /// forces `FULL` readers/transactions to snapshot at `visible` until durability reaches it so
    /// every transaction opening after registration has `txn.start >= registered_at`.
    escrow_registered_at: AtomicU64,
}

pub struct Storage {
    /// Hot read-mostly atomics isolated onto their own cache line.
    read_hot: super::version::CachePadded<StorageReadHot>,
    /// Weak self-handle attached to each published [`Generation`]'s `durable::Database` so
    /// committed schema cookie changes publish directly into `read_hot.schema_cookie_packed`.
    self_weak: OnceLock<Weak<Self>>,
    /// Root disk holding flat gen-0 files or `<path>-versioned/CURRENT` + `gen-<u64>/` subdirs.
    root_disk: Arc<dyn Disk>,
    lanes: usize,
    /// When `false`, this `Storage` is an ephemeral staged validator handle whose `Generation`
    /// ownership transfers to the parent `Storage` on success (on error, `Generation::drop`
    /// itself stops any background threads).
    stop_threads_on_drop: bool,
    /// Active published generation; wait-free [`arc_swap::ArcSwap`] load eliminates shared-lock
    /// cache-line contention across concurrent wire/engine readers (`no-shared-writes`).
    current_gen: arc_swap::ArcSwap<Generation>,
    /// Serializes cold [`Storage::install_snapshot`] publications and tracks the highest
    /// generation ID whose `CURRENT` rename has been attempted or whose cleanup was deferred
    /// (never touched on hot paths).
    install_lock: Mutex<u64>,
    source: Arc<dyn Source>,
    /// Column-copy rebuy policy propagated onto every newly installed [`Generation`].
    copy_rebuy: Mutex<super::columns_sql::Rebuy>,
    /// Optional deterministic wall-clock hook propagated onto newly installed [`Generation`]s.
    commit_sec_clock: Mutex<Option<Arc<dyn Fn() -> u64 + Send + Sync>>>,
    /// Shared lock-free skipping invalidation epoch linked into `Database::skipping`.
    skipping_epoch: Arc<VersionedSkipEpoch>,
    /// Held written across a schema header commit and the shared schema it publishes after
    /// (`SchemaHeaderWriteGuard`), and read by a READ COMMITTED statement taking the schema
    /// again ([`Storage::hold_schema`]): the header it reads then never holds a cookie whose
    /// schema is not yet the database's.
    header_writes: RwLock<()>,
    /// A test's pause of a skipping build ([`Switch::pause_next_build`]): the table's root page,
    /// told when the build paused, and what lets it go on.
    #[cfg(test)]
    build_pause: Mutex<Option<BuildPause>>,
    /// A test's pause of the next header/schema commit ([`Switch::pause_next_header_commit`]):
    /// told when it paused, and what lets it go on.
    #[cfg(test)]
    commit_pause: Mutex<Option<CommitPause>>,
    /// A test's pause of the next fast rowid point read ([`Switch::pause_next_fast_read`]): told
    /// when it paused, and what lets it go on.
    #[cfg(test)]
    fast_read_pause: Mutex<Option<CommitPause>>,
    /// A test's pause of the next direct write after entering `execute_direct_*` and before
    /// mutating storage ([`Switch::pause_next_direct_write_before_mutate`]).
    #[cfg(test)]
    direct_write_before_mutate_pause: Mutex<Option<CommitPause>>,
    /// A test's pause of the next autocommit direct write immediately after `end_with_gen`
    /// publishes the commit and before returning to `Statement`
    /// ([`Switch::pause_next_direct_write_after_commit`]).
    #[cfg(test)]
    direct_write_after_commit_pause: Mutex<Option<CommitPause>>,
    /// Backing [`Simulated`] disk for deterministic fault-injection tests on in-memory storage.
    #[cfg(test)]
    sim: Option<Arc<Simulated>>,
    /// Non-vacuous counter of committed lock-free [`super::version::Versioned::escrow_add`]
    /// deltas served by [`crate::translate::direct::DirectPlan::CommutativeDeltaUpdate`].
    escrow_hits: AtomicU64,
    /// Cold lifecycle serializer pairing escrow promotion with general-write pinning/quiescing so
    /// a concurrent promotion can never land on a tree while a general write cursor is active.
    escrow_transition: Mutex<()>,
    /// Per-tree active general-write pin counts (`tree -> active connections with a write cursor`).
    general_write_pins: RwLock<FxHashMap<u64, AtomicUsize>>,
    /// Latched `true` (`SeqCst`) once escrow has been lazily enabled on this storage, pairing with
    /// `unpinned_write_shards` so pre-enable VDBE general writers stay zero-bounce while closing
    /// the first-time `enable_escrow` race structurally.
    escrow_enabled: AtomicBool,
    /// Latched `true` once every shard in `unpinned_write_shards` has been observed `0` after
    /// `escrow_enabled` became `true`.
    unpinned_writes_drained: AtomicBool,
    /// Core-local sharded active counts of pre-enable VDBE general writers that skipped per-tree
    /// `general_write_pins` while `escrow_enabled == false` (`no-shared-writes`).
    unpinned_write_shards: Box<[super::version::CachePadded<AtomicUsize>]>,
    /// Lock-free flag indicating hot-row promotions queued on contention and ready to register once
    /// the conflicting open writer finishes in [`Switch::end`].
    pending_escrow_flag: AtomicBool,
    /// Bounded pending hot-row escrow promotions (`len <= escrow_capacity`).
    pending_escrow: Mutex<Vec<PendingEscrowPromotion>>,
    /// Derived escrow slot capacity once lazily initialized (`0` until enabled).
    escrow_capacity: AtomicUsize,
}

/// How a point read decodes the row it found: its rowid, its record's bytes, and the escrow
/// deltas laid over its columns (`(column, value)`).
type PointDecode<'a> = dyn FnMut(i64, &[u8], &[(u16, i64)]) -> Result<()> + 'a;

/// Access intent for opening or rebinding a [`VersionedCursor`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorIntent {
    /// Read-only cursor in a read-only statement: eligible for zero-`Txn` durable snapshots and
    /// never pins or quiesces escrow on the target tree.
    ReadOnly,
    /// Read-only cursor in a write statement (e.g., `INSERT INTO dst SELECT ... FROM src`): joins
    /// the write transaction's snapshot so own writes and uncommitted escrow deltas are visible,
    /// without pinning or quiescing escrow on the read-only source tree.
    ReadInWriteStmt,
    /// Write or row-locking cursor (`OpenWrite`, `ClearBtree`, zone-map scan): joins the write
    /// transaction and pins/quiesces active escrow on the target tree before access.
    WriteTree,
}

impl CursorIntent {
    #[inline]
    fn opens_write_txn(self) -> bool {
        !matches!(self, Self::ReadOnly)
    }

    #[inline]
    fn mutates_tree(self) -> bool {
        matches!(self, Self::WriteTree)
    }
}

/// One contended hot commutative column queued for lazy escrow registration once the open writer
/// on `(tree, rowid)` commits or rolls back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PendingEscrowPromotion {
    tree: u64,
    rowid: i64,
    col_idx: u16,
    domain: IntDomain,
}

/// RAII guard marking an in-flight pager header write on a versioned [`Storage`]: bumps
/// `schema_cookie_gen` odd on entry and even on exit so concurrent readers fall back to the
/// pager header check during DDL and never cache a stale cookie across a DDL commit.
pub(crate) struct SchemaHeaderWriteGuard<'a> {
    storage: &'a Storage,
    _writing: crate::sync::RwLockWriteGuard<'a, ()>,
}

impl Drop for SchemaHeaderWriteGuard<'_> {
    fn drop(&mut self) {
        let mut cur = self
            .storage
            .read_hot
            .schema_cookie_packed
            .load(Ordering::SeqCst);
        loop {
            let next_gen = (cur >> 32).wrapping_add(1) & 0xffff_ffff;
            let packed = (next_gen << 32) | (cur & 0xffff_ffff);
            match self
                .storage
                .read_hot
                .schema_cookie_packed
                .compare_exchange_weak(cur, packed, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for Storage {
    fn drop(&mut self) {
        if self.stop_threads_on_drop {
            let gen = self.current_gen.load();
            gen.db.stop_durable_flusher();
            gen.db.stop_background_checkpoint();
        }
    }
}

#[cfg(test)]
type CommitPause = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

#[cfg(test)]
type BuildPause = (
    i64,
    std::sync::mpsc::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

/// The versioned storage of the database at `path`: in memory for a memory database or one whose
/// files the engine keeps in memory (`memory`), else in the directory `<path>-versioned`. It holds
/// what its memory source grants (the shell's process budget, else [`super::memory::machine`]),
/// pages and row versions alike, as they grow: no part is set aside for either. Its redo log takes
/// a lane per thread the machine runs (decision 11).
pub fn open(path: &str, memory: bool, source: Option<Arc<dyn Source>>) -> Result<Arc<Storage>> {
    open_with_disk(path, memory, source, None)
}

/// Opens the versioned storage for `path`, optionally backed by a caller-supplied [`Disk`]
/// (`OpenOptions::with_versioned_disk`) and memory budget (`OpenOptions::with_memory`).
pub fn open_with_disk(
    path: &str,
    memory: bool,
    source: Option<Arc<dyn Source>>,
    custom_disk: Option<Arc<dyn Disk>>,
) -> Result<Arc<Storage>> {
    open_recovering_through(path, memory, source, custom_disk, RecoveryCut::All, None)
}

/// Seal-aware exact-cut recovery open for [`Storage`] (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5):
/// validates multi-lane [`super::redo::Op::EpochSeal`] completeness before selecting `cut`
/// (`All`, `CommitTs`, `CommitSec`, or `RaftIndex`) and invokes optional `pace_hook` per replay
/// step (`T-T1.12.C8`).
pub fn open_recovering_through(
    path: &str,
    memory: bool,
    source: Option<Arc<dyn Source>>,
    custom_disk: Option<Arc<dyn Disk>>,
    cut: RecoveryCut,
    pace_hook: Option<RecoveryPaceHook>,
) -> Result<Arc<Storage>> {
    let source = source.unwrap_or_else(super::memory::machine);
    let lanes = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
    #[cfg(test)]
    let mut sim_handle: Option<Arc<Simulated>> = None;
    let root_disk: Arc<dyn Disk> = if let Some(disk) = custom_disk {
        disk
    } else if memory || crate::database::is_memory_like(path) {
        let sim = Arc::new(Simulated::new(0, lanes)?);
        #[cfg(test)]
        {
            sim_handle = Some(Arc::clone(&sim));
        }
        sim
    } else {
        let dir = std::path::PathBuf::from(format!("{path}-versioned"));
        std::fs::create_dir_all(&dir).map_err(|e| {
            LimboError::InternalError(format!("versioned storage: making {}: {e}", dir.display()))
        })?;
        Arc::new(Files::open(&dir, lanes)?)
    };
    let effective_lanes = root_disk.lanes().max(1);
    let (gen_id, active_disk) = resolve_active_generation_disk(&root_disk, effective_lanes)?;
    let (db, recovered) =
        open_generation_db_recovering_through(active_disk, &source, cut, pace_hook)?;
    let initial_cookie = db.schema_cookie();
    let initial_rebuy = super::columns_sql::Rebuy::asked();
    let initial_gen = Arc::new(Generation::new(
        gen_id,
        db,
        recovered,
        None,
        Arc::clone(&source),
        initial_rebuy,
    ));
    let storage = Arc::new(Storage {
        read_hot: super::version::CachePadded(StorageReadHot {
            storage_gen: AtomicU64::new(gen_id),
            schema_cookie_packed: AtomicU64::new(u64::from(initial_cookie)),
            escrow_registered_at: AtomicU64::new(0),
        }),
        self_weak: OnceLock::new(),
        root_disk,
        lanes: effective_lanes,
        stop_threads_on_drop: true,
        current_gen: arc_swap::ArcSwap::new(initial_gen),
        install_lock: Mutex::new(gen_id),
        source,
        copy_rebuy: Mutex::new(initial_rebuy),
        commit_sec_clock: Mutex::new(None),
        skipping_epoch: Arc::new(VersionedSkipEpoch::new(gen_id)),
        header_writes: RwLock::new(()),
        #[cfg(test)]
        build_pause: Mutex::new(None),
        #[cfg(test)]
        commit_pause: Mutex::new(None),
        #[cfg(test)]
        fast_read_pause: Mutex::new(None),
        #[cfg(test)]
        direct_write_before_mutate_pause: Mutex::new(None),
        #[cfg(test)]
        direct_write_after_commit_pause: Mutex::new(None),
        #[cfg(test)]
        sim: sim_handle,
        escrow_hits: AtomicU64::new(0),
        escrow_transition: Mutex::new(()),
        general_write_pins: RwLock::new(FxHashMap::default()),
        escrow_enabled: AtomicBool::new(false),
        unpinned_writes_drained: AtomicBool::new(false),
        unpinned_write_shards: new_unpinned_write_shards(),
        pending_escrow_flag: AtomicBool::new(false),
        pending_escrow: Mutex::new(Vec::new()),
        escrow_capacity: AtomicUsize::new(0),
    });
    let weak = Arc::downgrade(&storage);
    let _ = storage.self_weak.set(weak.clone());
    storage
        .current_gen
        .load()
        .db
        .attach_schema_cookie_observer(weak, gen_id);
    Ok(storage)
}

impl Storage {
    /// Shared memory budget source governing this storage (reused by `ATTACH` databases).
    #[inline]
    pub(crate) fn memory_source(&self) -> Arc<dyn Source> {
        Arc::clone(&self.source)
    }

    /// Marks a schema header write in progress until the returned guard drops, bumping the packed
    /// generation odd on entry and publishing `(even_gen << 32) | latest_schema_cookie` on exit.
    pub(crate) fn begin_schema_header_write(&self) -> SchemaHeaderWriteGuard<'_> {
        let writing = self.header_writes.write();
        let mut cur = self.read_hot.schema_cookie_packed.load(Ordering::SeqCst);
        loop {
            let odd_gen = ((cur >> 32).wrapping_add(1) | 1u64) & 0xffff_ffff;
            let packed = (odd_gen << 32) | (cur & 0xffff_ffff);
            match self.read_hot.schema_cookie_packed.compare_exchange_weak(
                cur,
                packed,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        SchemaHeaderWriteGuard {
            storage: self,
            _writing: writing,
        }
    }

    /// Waits out a schema header commit under way and keeps the next from starting until the
    /// guard drops: a read begun under it sees only headers whose schema the database
    /// has published.
    pub(crate) fn hold_schema(&self) -> crate::sync::RwLockReadGuard<'_, ()> {
        self.header_writes.read()
    }

    /// Publishes the latest committed `schema_cookie` into `schema_cookie_packed` when no
    /// [`SchemaHeaderWriteGuard`] is active (even generation).
    #[inline]
    pub(crate) fn sync_schema_cookie_from_db(&self) {
        let mut cur = self.read_hot.schema_cookie_packed.load(Ordering::SeqCst);
        loop {
            let gen = cur >> 32;
            if (gen & 1) != 0 {
                // `SchemaHeaderWriteGuard::drop` publishes the latest cookie atomically on drop.
                return;
            }
            let latest = self.current_gen.load().db.schema_cookie();
            if (cur & 0xffff_ffff) == u64::from(latest) {
                return;
            }
            let next_gen = gen.wrapping_add(2) & 0xffff_ffff;
            let next = (next_gen << 32) | u64::from(latest);
            match self.read_hot.schema_cookie_packed.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Invalidates any cached schema cookie generation while refreshing the packed cookie.
    pub(crate) fn invalidate_schema_cookie(&self) {
        let _writing = self.header_writes.write();
        let mut cur = self.read_hot.schema_cookie_packed.load(Ordering::SeqCst);
        loop {
            let latest = self.current_gen.load().db.schema_cookie();
            let next_gen = ((cur >> 32).wrapping_add(2) & !1u64) & 0xffff_ffff;
            let next = (next_gen << 32) | u64::from(latest);
            match self.read_hot.schema_cookie_packed.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Publishes a committed `schema_cookie` directly into `schema_cookie_packed` under
    /// `Clock::publish`, preserving the odd parity of any active [`SchemaHeaderWriteGuard`] so
    /// lock-free [`Self::schema_cookie`] observes committed cookies monotonically without
    /// regressing across guard entry/exit (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.2`,
    /// `AC-NS.2.1`).
    pub(super) fn publish_committed_schema_cookie(&self, gen_id: u64, cookie: u32) {
        let mut cur = self.read_hot.schema_cookie_packed.load(Ordering::SeqCst);
        loop {
            if self.read_hot.storage_gen.load(Ordering::SeqCst) != gen_id {
                return;
            }
            if (cur & 0xffff_ffff) == u64::from(cookie) {
                return;
            }
            let next_gen = (cur >> 32).wrapping_add(2) & 0xffff_ffff;
            let next = (next_gen << 32) | u64::from(cookie);
            match self.read_hot.schema_cookie_packed.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Lock-free committed `schema_cookie` read (single `Acquire` load, zero mutex acquisition —
    /// `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.2`, `AC-NS.2.1`). Updated atomically under
    /// `Clock::publish` even while [`SchemaHeaderWriteGuard`] holds an odd generation.
    #[inline]
    #[must_use]
    pub fn schema_cookie(&self) -> u32 {
        u32::try_from(self.read_hot.schema_cookie_packed.load(Ordering::Acquire) & 0xffff_ffff)
            .unwrap_or(0)
    }

    /// True iff no schema header write is in flight and the verified committed schema cookie
    /// equals `expected`. Single `Acquire` load.
    #[inline(always)]
    pub(crate) fn schema_cookie_matches(&self, expected: u32) -> bool {
        let packed = self.read_hot.schema_cookie_packed.load(Ordering::Acquire);
        ((packed >> 32) & 1) == 0 && (packed & 0xffff_ffff) == u64::from(expected)
    }

    /// The verified committed schema cookie when no schema write is in flight, or `None` while
    /// [`SchemaHeaderWriteGuard`] holds an odd generation. Single `Acquire` load.
    #[inline]
    pub(crate) fn cached_schema_cookie(&self) -> Option<u32> {
        let packed = self.read_hot.schema_cookie_packed.load(Ordering::Acquire);
        if ((packed >> 32) & 1) != 0 {
            return None;
        }
        u32::try_from(packed & 0xffff_ffff).ok()
    }

    /// Refreshes the packed schema cookie from authoritative storage if generation stayed even.
    #[inline]
    pub(crate) fn cache_schema_cookie(&self, gen_before: u64, _cookie: u32) {
        if (gen_before & 1) == 0 {
            self.sync_schema_cookie_from_db();
        }
    }

    /// Shared lock-free generation/mutation epoch handle wired into `Database::skipping`.
    #[inline]
    pub(crate) fn skipping_epoch_handle(&self) -> Arc<VersionedSkipEpoch> {
        Arc::clone(&self.skipping_epoch)
    }

    /// What the SQL tables' column copies have counted (G11 step 5): copies kept, statements
    /// they answered, statements sent to the rows, rebuilds.
    pub fn copy_counts(&self) -> super::columns_sql::CopyCounts {
        self.current_gen.load().copies.counts()
    }

    /// The last SQL table's column copy let go for its memory, and why (G11 step 5).
    pub fn copy_dropped(&self) -> Option<super::columns_sql::Dropped> {
        self.current_gen.load().copies.last_dropped()
    }

    /// Sets how a copy the memory source refused is bought again, as `AMPHORA_COLUMN_REBUY` does
    /// at open (lane colcopy-5, AC-CB.4.2).
    pub fn set_copy_rebuy(&self, rebuy: super::columns_sql::Rebuy) {
        let mut guard = self.copy_rebuy.lock();
        *guard = rebuy;
        self.current_gen.load().copies.set_rebuy(*guard);
    }

    /// What the copies asked their memory source for (lane colcopy-5, AC-CB.4.2).
    pub fn copy_meter(&self) -> super::columns_sql::Meter {
        self.current_gen.load().copies.meter()
    }

    /// The copies' resident bytes and the bytes granted them (lane colcopy-5, AC-CB.4.2).
    pub fn copy_held(&self) -> (u64, u64) {
        self.current_gen.load().copies.held()
    }

    /// The copies let go and waiting for room, what each waits for and how long it has waited
    /// (lane colcopy-7, AC-CB.3.2), for the bench's records.
    pub fn copy_waiting(&self) -> Vec<super::columns_sql::Wait> {
        self.current_gen.load().copies.waiting()
    }

    /// Current published storage generation ID (`0` before the first [`Self::install_snapshot`]).
    #[inline(always)]
    #[must_use]
    pub fn storage_gen(&self) -> u64 {
        self.read_hot.storage_gen.load(Ordering::Acquire)
    }

    /// Active immutable [`Generation`] handle (cold path; hot [`Switch`] operations cache it and
    /// check [`Self::storage_gen`] in a single `Acquire` load).
    #[inline]
    pub fn current_generation(&self) -> Arc<Generation> {
        self.current_gen.load_full()
    }

    /// Last applied consensus read point recorded on the active generation, if any.
    #[inline]
    #[must_use]
    pub fn applied_read_point(&self) -> Option<AppliedReadPoint> {
        self.current_gen.load().applied_point()
    }

    /// Updates the applied consensus read point on the active generation.
    #[inline]
    pub fn set_applied_read_point(&self, point: AppliedReadPoint) {
        self.current_gen.load().set_applied_point(point);
    }

    /// Holds a read snapshot of the commits published through `ts` on generation `gen_id`, so
    /// garbage collection there never reclaims what `ts` reads while the [`HeldSnapshot`] lives.
    /// `None` when the active generation is no longer `gen_id`, or `ts` can't be pinned
    /// ([`super::version::Clock::snapshot_at`]).
    pub fn hold_snapshot_at(&self, gen_id: u64, ts: Ts) -> Result<Option<HeldSnapshot>> {
        let gen = self.current_gen.load_full();
        if gen.gen_id != gen_id {
            return Ok(None);
        }
        let Some(pin) = gen.db.v.clock.snapshot_at(ts)? else {
            return Ok(None);
        };
        Ok(Some(HeldSnapshot { _pin: pin, gen }))
    }

    /// Wait-free guard to the active published generation's [`VDatabase`].
    #[inline]
    pub(crate) fn db(&self) -> GenDbGuard {
        GenDbGuard(self.current_gen.load())
    }

    /// Current steady-state active redo lane width (`docs/design/engine.md §16.2`).
    pub fn active_lanes(&self) -> usize {
        self.current_gen.load().db.active_lanes()
    }

    /// Current active redo routing width (`1..=lane_count()`).
    pub fn routing_lanes(&self) -> usize {
        self.current_gen.load().db.routing_lanes()
    }

    /// Snapshot of online redo lane-adaptation state and counters.
    pub fn adaptation_stats(&self) -> super::redo::AdaptationStats {
        self.current_gen.load().db.adaptation_stats()
    }

    /// Redo log flushes and flushed record counts so far.
    pub fn log_counters(&self) -> super::redo::Counters {
        self.current_gen.load().db.log_counters()
    }

    /// Newest published commit timestamp on the active generation.
    pub fn newest(&self) -> Ts {
        self.current_gen.load().db.newest()
    }

    /// Newest published commit bound to the active generation ID.
    #[inline]
    #[must_use]
    pub fn newest_fence(&self) -> DurableFence {
        let gen = self.current_gen.load();
        DurableFence::new(gen.gen_id, gen.db.newest())
    }

    /// Total lock-free [`super::version::Versioned::escrow_add`] hits executed by
    /// [`crate::translate::direct::DirectPlan::CommutativeDeltaUpdate`] (`AC-NS.2.1`).
    #[inline]
    pub fn escrow_direct_hits(&self) -> u64 {
        self.escrow_hits.load(Ordering::Relaxed)
    }

    fn note_escrow_registered_at(&self, registered_at: Ts) {
        self.read_hot
            .escrow_registered_at
            .fetch_max(registered_at, Ordering::AcqRel);
    }

    fn pin_general_write_tree(&self, tree: u64) {
        if let Some(pin) = self.general_write_pins.read().get(&tree) {
            pin.fetch_add(1, Ordering::SeqCst);
            return;
        }
        let mut pins = self.general_write_pins.write();
        pins.entry(tree)
            .or_insert_with(|| AtomicUsize::new(0))
            .fetch_add(1, Ordering::SeqCst);
    }

    fn unpin_general_write_tree(&self, tree: u64) {
        if let Some(pin) = self.general_write_pins.read().get(&tree) {
            let _ = pin.try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
        }
    }

    fn unpin_general_write_trees(&self, trees: &[u64]) {
        if trees.is_empty() {
            return;
        }
        let pins = self.general_write_pins.read();
        for &tree in trees {
            if let Some(pin) = pins.get(&tree) {
                let _ = pin.try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
            }
        }
    }

    fn is_general_write_pinned(&self, tree: u64) -> bool {
        self.general_write_pins
            .read()
            .get(&tree)
            .is_some_and(|pin| pin.load(Ordering::SeqCst) > 0)
    }

    fn pin_unpinned_write_shard(&self) -> usize {
        let idx = super::version::thread_stripe_index(self.unpinned_write_shards.len());
        if let Some(shard) = self.unpinned_write_shards.get(idx) {
            shard.0.fetch_add(1, Ordering::SeqCst);
        }
        idx
    }

    fn unpin_unpinned_write_shard(&self, idx: usize) {
        if let Some(shard) = self.unpinned_write_shards.get(idx) {
            let _ = shard
                .0
                .try_update(Ordering::SeqCst, Ordering::Acquire, |n| n.checked_sub(1));
        }
    }

    fn release_write_pins(&self, trees: &[u64], unpinned_shard: Option<usize>) {
        self.unpin_general_write_trees(trees);
        if let Some(idx) = unpinned_shard {
            self.unpin_unpinned_write_shard(idx);
        }
    }

    fn unpinned_writes_drained(&self) -> bool {
        if self.unpinned_writes_drained.load(Ordering::Acquire) {
            return true;
        }
        if self
            .unpinned_write_shards
            .iter()
            .any(|shard| shard.0.load(Ordering::SeqCst) != 0)
        {
            return false;
        }
        self.unpinned_writes_drained.store(true, Ordering::Release);
        true
    }

    fn prune_retired_escrow(&self, dropped: &[u64]) {
        if !dropped.is_empty() && self.pending_escrow_flag.load(Ordering::Acquire) {
            let mut pending = self.pending_escrow.lock();
            pending.retain(|p| !dropped.contains(&p.tree));
            self.pending_escrow_flag
                .store(!pending.is_empty(), Ordering::Release);
        }
        if !dropped.is_empty() {
            let mut pins = self.general_write_pins.write();
            for tree in dropped {
                if pins
                    .get(tree)
                    .is_some_and(|p| p.load(Ordering::Acquire) == 0)
                {
                    pins.remove(tree);
                }
            }
        }
    }

    /// Hardware- and OS-page-derived escrow slot capacity: one OS VM page of 128-byte isolated
    /// [`super::escrow_bamboo::EscrowSlot`]s per hardware redo lane (`no-picked-constants`).
    fn derived_escrow_capacity_for_lanes(lane_count: usize) -> usize {
        let slot_bytes = size_of::<escrow_bamboo::EscrowSlot>().max(1);
        let os_page = crate::storage::machine_profile::MachineProfile::current()
            .map_or(super::page::PAGE_SIZE, |p| p.os_page_bytes);
        let page_bytes = if os_page >= slot_bytes {
            os_page
        } else {
            super::page::PAGE_SIZE
        };
        let per_page = page_bytes.checked_div(slot_bytes).unwrap_or(1).max(1);
        per_page.saturating_mul(lane_count.max(1)).max(1)
    }

    fn derived_escrow_capacity(&self) -> usize {
        Self::derived_escrow_capacity_for_lanes(self.current_gen.load().db.lane_count())
    }

    fn ensure_escrow_enabled(&self) -> Option<usize> {
        let gen = self.current_gen.load();
        let existing = self.escrow_capacity.load(Ordering::Acquire);
        if existing > 0 && gen.db.v.escrow_table().is_some() {
            if !self.escrow_enabled.load(Ordering::Acquire) {
                self.escrow_enabled.store(true, Ordering::SeqCst);
            }
            return Some(existing);
        }
        let mut cap = Self::derived_escrow_capacity_for_lanes(gen.db.lane_count());
        if gen.db.v.escrow_table().is_some() {
            self.escrow_enabled.store(true, Ordering::SeqCst);
            self.escrow_capacity.store(cap, Ordering::Release);
            return Some(cap);
        }
        while cap >= 1 {
            match gen.db.v.enable_escrow(cap) {
                Ok(_) => {
                    self.escrow_enabled.store(true, Ordering::SeqCst);
                    self.escrow_capacity.store(cap, Ordering::Release);
                    return Some(cap);
                }
                Err(LimboError::MemoryBudget(_)) if cap > 1 => {
                    cap >>= 1;
                }
                Err(_) => return None,
            }
        }
        None
    }

    fn queue_pending_escrow(&self, promo: PendingEscrowPromotion) {
        let cap = self
            .escrow_capacity
            .load(Ordering::Acquire)
            .max(self.derived_escrow_capacity());
        let mut pending = self.pending_escrow.lock();
        if pending.len() >= cap || pending.contains(&promo) {
            return;
        }
        pending.push(promo);
        self.pending_escrow_flag.store(true, Ordering::Release);
    }

    /// [`Storage::newest`] without the publish gate, so a read fence never waits on a writer:
    /// never past a commit still publishing, never back, and behind `newest` only by
    /// parallel-epoch commits no seal has folded in yet (`newest` folds them in).
    #[inline]
    pub fn latest_published(&self) -> Ts {
        self.current_gen.load().db.v.clock.published()
    }

    /// Generation-bound [`Self::latest_published`].
    #[inline]
    #[must_use]
    pub fn latest_published_fence(&self) -> DurableFence {
        let gen = self.current_gen.load();
        DurableFence::new(gen.gen_id, gen.db.v.clock.published())
    }

    /// Highest commit timestamp guaranteed durable on disk (`F_FULLFSYNC`) on the active generation.
    #[inline]
    pub fn durable_published(&self) -> Ts {
        self.current_gen.load().db.durable_published()
    }

    /// Generation-bound durable watermark (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.4).
    #[inline]
    #[must_use]
    pub fn durable_fence(&self) -> DurableFence {
        let gen = self.current_gen.load();
        DurableFence::new(gen.gen_id, gen.db.durable_published())
    }

    /// Returns `Err` if a prior built-in group-commit `F_FULLFSYNC` failed on the active generation.
    #[inline]
    pub fn durable_wait_error(&self) -> Result<()> {
        self.current_gen.load().db.durable_wait_error()
    }

    /// Generation-aware durability error check: returns `Ok(())` once `fence.gen_id` has been
    /// superseded by a newer durable [`Self::install_snapshot`].
    #[inline]
    pub fn durable_wait_error_for(&self, fence: DurableFence) -> Result<()> {
        let gen = self.current_gen.load();
        if gen.gen_id > fence.gen_id {
            return Ok(());
        }
        gen.db.durable_wait_error()
    }

    /// Lazily starts and wakes the built-in event-driven group-commit `F_FULLFSYNC` flusher if
    /// sleeping, so pipelined deferred commits flush continuously to disk.
    #[inline]
    pub fn kick_durable_flusher(&self) {
        self.current_gen.load().db.kick_durable_flusher();
    }

    /// Compaction-driven flusher kick targeting at least `target_ts` (`§1.3`).
    #[inline]
    pub fn kick_durable_flusher_through(&self, target_ts: Ts) {
        self.current_gen
            .load()
            .db
            .kick_durable_flusher_through(target_ts);
    }

    /// Passive subscription to durable watermark advances (never requests a flush or wakes
    /// [`DurableFlusher`]).
    pub fn subscribe_durable_advance(&self) -> DurableAdvanceSubscription {
        self.current_gen.load().db.subscribe_durable_advance()
    }

    /// Writer-side sealed watermark readable wait-free without acquiring `publish_gate.write()`.
    #[inline]
    #[must_use]
    pub fn latest_sealed(&self) -> Ts {
        self.current_gen.load().db.v.clock.latest_sealed()
    }

    /// Cumulative `publish_gate.write()` acquisitions observed on this storage's clock.
    #[inline]
    #[must_use]
    pub fn publish_gate_write_count(&self) -> u64 {
        self.current_gen.load().db.v.clock.publish_gate_writes()
    }

    /// Runs `f` while holding `publish_gate.write()` exclusively (used for coordination and
    /// verifying wait-free sealed read independence).
    pub fn at_publish<R>(&self, f: impl FnOnce(Ts) -> R) -> R {
        self.current_gen.load().db.v.clock.at_publish(f)
    }

    /// Persisted completeness state of this storage's `Op::Header` metadata.
    #[inline]
    #[must_use]
    pub fn header_authority(&self) -> super::durable::HeaderAuthority {
        self.current_gen.load().db.header_authority()
    }

    /// Whether this storage already carries a complete v2 `Op::Header` record.
    #[inline]
    #[must_use]
    pub fn has_authoritative_header(&self) -> bool {
        self.current_gen.load().db.has_authoritative_header()
    }

    /// Atomically imports a legacy pager header into a pre-migration flat root that lacked
    /// `Op::Header` (`§1.2`).
    pub fn import_legacy_header(&self, meta: HeaderMetadata) -> Result<HeaderMetadata> {
        let gen = self.current_gen.load();
        let mut d = Descender::new();
        let committed = gen.db.import_legacy_header(&mut d, meta)?;
        self.sync_schema_cookie_from_db();
        Ok(committed)
    }

    /// Atomically commits a sparse `HeaderDelta` in a standalone durable transaction (`§1.2`).
    pub fn commit_header_delta(&self, delta: HeaderDelta) -> Result<HeaderMetadata> {
        let gen = self.current_gen.load();
        let mut txn = gen.db.begin()?;
        gen.db.set_header_delta(&mut txn, delta)?;
        let mut d = Descender::new();
        let _ = gen.db.commit(txn, &mut d, gen.db.lane(), true)?;
        self.sync_schema_cookie_from_db();
        Ok(gen.db.header_metadata())
    }

    /// Blocks cleanly on the built-in group-commit flusher until `durable_published() >= ts`,
    /// propagating any flush failure.
    pub fn wait_durable(&self, ts: Ts) -> Result<()> {
        let gen = self.current_gen.load();
        gen.db.wait_durable(ts)
    }

    /// Blocks cleanly until `fence` is durable on its generation OR a newer durable generation
    /// supersedes `fence.gen_id` (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.4).
    pub fn wait_durable_fence(&self, fence: DurableFence) -> Result<()> {
        if fence.ts == 0 {
            return Ok(());
        }
        let gen = self.current_gen.load();
        if gen.gen_id > fence.gen_id {
            return Ok(());
        }
        match gen.db.wait_durable(fence.ts) {
            Ok(()) => Ok(()),
            Err(err) => {
                if self.read_hot.storage_gen.load(Ordering::Acquire) > fence.gen_id {
                    Ok(())
                } else {
                    Err(err)
                }
            }
        }
    }

    /// Registers `waker` with the built-in group-commit flusher
    /// ([`VDatabase::register_durable_waker`]) to be woken once `durable_published() >= target_ts`
    /// or a flush fails, waking the flusher if it sleeps: `Ok(true)` when `target_ts` is durable
    /// by the time it returns, `Ok(false)` when registered, `Err` on a failed flush. A caller polls
    /// again on every wake and re-registers while `Ok(false)`; an `Ok(true)` or `Err` that raced
    /// the flusher may leave the clone it registered until the next flush wakes it.
    pub fn register_durable_waker(&self, target_ts: Ts, waker: &std::task::Waker) -> Result<bool> {
        let gen = self.current_gen.load();
        gen.db.register_durable_waker(target_ts, waker)
    }

    /// Generation-bound [`Self::register_durable_waker`]: resolves immediately with `Ok(true)` if
    /// `storage_gen > fence.gen_id` before or after registration, and wakes immediately when a
    /// concurrent [`Self::install_snapshot`] supersedes `fence.gen_id`.
    pub fn register_durable_waker_fence(
        &self,
        fence: DurableFence,
        waker: &std::task::Waker,
    ) -> Result<bool> {
        if fence.ts == 0 {
            return Ok(true);
        }
        let gen = self.current_gen.load();
        if gen.gen_id > fence.gen_id {
            return Ok(true);
        }
        let ready = gen.db.register_durable_waker(fence.ts, waker)?;
        if ready || self.read_hot.storage_gen.load(Ordering::Acquire) > fence.gen_id {
            return Ok(true);
        }
        Ok(false)
    }

    /// The built-in group-commit flusher's monotonic flush-completion epoch (0 before it starts).
    #[must_use]
    pub fn durable_flush_epoch(&self) -> u64 {
        self.current_gen.load().db.durable_flush_epoch()
    }

    /// The built-in group-commit flusher's counters ([`Database::durable_flusher_stats`]).
    pub fn durable_flusher_stats(&self) -> super::durable::DurableFlusherStats {
        self.current_gen.load().db.durable_flusher_stats()
    }

    /// Makes every commit through `ts` durable across all dirty redo lanes and advances the
    /// durable snapshot watermark.
    pub fn sync_through(&self, ts: Ts) -> Result<()> {
        let gen = self.current_gen.load();
        gen.db.sync_through(ts)
    }

    /// Number of background checkpoints completed on this storage.
    #[must_use]
    pub fn background_checkpoints(&self) -> u64 {
        self.current_gen.load().db.background_checkpoints()
    }

    /// Stops and joins the background checkpointer thread so test budget checks observe steady room.
    #[cfg(test)]
    pub(crate) fn quiesce_background_checkpoint(&self) {
        self.current_gen.load().db.stop_background_checkpoint();
    }

    /// Current committed atomic database header metadata (`Op::Header`: `schema_cookie`,
    /// `user_version`, `application_id`, monotonic `pg_next_oid`).
    pub fn header_metadata(&self) -> HeaderMetadata {
        self.current_gen.load().db.header_metadata()
    }

    /// Streams a consistent logical v2 snapshot (`amphora.snapshot.v2\0`) of the active generation
    /// into `out` with escrow-resolved snapshot values (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3).
    pub fn write_snapshot<W: std::io::Write>(&self, out: W) -> Result<SnapshotSummary> {
        let gen = self.current_gen.load();
        let snap = gen.db.snapshot()?;
        let res = SnapshotWriter::write_database(&gen.db, &snap, out);
        gen.db.close_snapshot(snap);
        res
    }

    /// Exports a 100% tear-free online backup base (`amphora.snapshot.v2\0`) of the active
    /// generation at a wait-free pinned `snap_ts` with ZERO `publish_gate.write()` acquisitions,
    /// returning exact redo boundary metadata (`snap_ts`, `snap_raft_index`, `gen_id`, `header`,
    /// `summary`; `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
    pub fn export_consistent_base<W: std::io::Write>(
        &self,
        out: W,
    ) -> Result<ConsistentBaseExport> {
        let gen = self.current_gen.load();
        let mut exported = gen.db.export_consistent_base(out)?;
        exported.gen_id = gen.gen_id;
        Ok(exported)
    }

    /// Opens a [`Storage`] recovering strictly through `cut` (`All`, `CommitTs`, `CommitSec`, or
    /// `RaftIndex`) after validating complete multi-lane epoch seals (`S1c`).
    pub fn open_recovering_through(
        path: &str,
        memory: bool,
        source: Option<Arc<dyn Source>>,
        custom_disk: Option<Arc<dyn Disk>>,
        cut: RecoveryCut,
        pace_hook: Option<RecoveryPaceHook>,
    ) -> Result<Arc<Storage>> {
        open_recovering_through(path, memory, source, custom_disk, cut, pace_hook)
    }

    /// Installs a deterministic standalone `commit_sec` wall clock (`Fn() -> u64`, Unix seconds) on
    /// this storage and propagates it atomically across generation swaps (`S1c`).
    pub fn set_commit_sec_clock(&self, clock: Arc<dyn Fn() -> u64 + Send + Sync>) {
        let mut guard = self.commit_sec_clock.lock();
        *guard = Some(Arc::clone(&clock));
        self.current_gen.load().db.set_commit_sec_clock(clock);
    }

    /// Raises the standalone causal `commit_sec` floor to at least `sec`, synchronized against
    /// concurrent generation swaps (`S1c`).
    pub fn observe_causal_sec(&self, sec: u64) -> u64 {
        let _guard = self.commit_sec_clock.lock();
        self.current_gen.load().db.observe_causal_sec(sec)
    }

    /// Current standalone causal `commit_sec` floor of the active generation.
    #[must_use]
    pub fn latest_commit_sec(&self) -> u64 {
        self.current_gen.load().db.latest_commit_sec()
    }

    /// Latest deterministic `raft_index` applied on the active generation, if any.
    #[must_use]
    pub fn latest_raft_index(&self) -> Option<u64> {
        self.current_gen.load().db.latest_raft_index()
    }

    /// Exact `raft_index` committed at or before MVCC snapshot timestamp `ts` on the active
    /// generation, if any.
    #[must_use]
    pub fn raft_index_at(&self, ts: Ts) -> Option<u64> {
        self.current_gen.load().db.raft_index_at(ts)
    }

    /// Pins the active generation's redo floor at `floor_ts` and retains the owning [`Generation`]
    /// alive so neither `amphora-vckpt` `redo.cut` nor [`Storage::install_snapshot`] can truncate
    /// or unlink the pinned generation's redo segments while the returned [`RedoFloorPin`] is held
    /// (`S1c`).
    pub fn pin_redo_floor(&self, floor_ts: Ts) -> RedoFloorPin {
        let gen = self.current_gen.load_full();
        let gen_id = gen.gen_id;
        let pin = gen.db.pin_redo_floor(floor_ts);
        let keepalive: Arc<dyn std::any::Any + Send + Sync> = gen;
        pin.with_generation(gen_id, keepalive)
    }

    /// Pins `floor_ts` strictly on generation `gen_id` (matching a prior
    /// [`Storage::export_consistent_base`] `gen_id`), returning `None` if a snapshot swap has
    /// already moved the active generation past `gen_id` (`S1c`).
    pub fn pin_redo_floor_on_gen(&self, gen_id: u64, floor_ts: Ts) -> Option<RedoFloorPin> {
        let gen = self.current_gen.load_full();
        if gen.gen_id != gen_id {
            return None;
        }
        let pin = gen.db.pin_redo_floor(floor_ts);
        let keepalive: Arc<dyn std::any::Any + Send + Sync> = gen;
        Some(pin.with_generation(gen_id, keepalive))
    }

    /// Minimum commit timestamp currently pinned across all active [`RedoFloorPin`] handles on
    /// the active generation.
    #[must_use]
    pub fn min_pinned_redo_floor(&self) -> Option<Ts> {
        self.current_gen.load().db.min_pinned_redo_floor()
    }

    /// Number of active [`RedoFloorPin`] handles on the active generation.
    #[must_use]
    pub fn active_redo_pins(&self) -> usize {
        self.current_gen.load().db.active_redo_pins()
    }

    /// Read-only inspection of every `(lane, turn)` redo segment on the active generation (`S4a`).
    pub fn inspect_redo_segments(&self) -> Result<Vec<RedoSegmentInfo>> {
        self.current_gen.load().db.inspect_redo_segments()
    }

    /// Read-only seal-validated iteration of committed durable redo records on the active
    /// generation with `ts > after_ts` (and `<= through_ts`, clamped to `durable_published` when
    /// `None`) including `ts`, `commit_sec`, and `raft_index` (`S4a`).
    pub fn read_committed_redo_records(
        &self,
        after_ts: Ts,
        through_ts: Option<Ts>,
    ) -> Result<Vec<RedoRecordEntry>> {
        self.current_gen
            .load()
            .db
            .read_committed_redo_records(after_ts, through_ts)
    }

    /// Active generation's backing [`Disk`] handle.
    #[must_use]
    pub fn active_disk(&self) -> Arc<dyn Disk> {
        self.current_gen.load().db.disk()
    }

    /// Cold read-only lookup of the backing [`Disk`] handle strictly on generation `gen_id`,
    /// returning `None` if a snapshot swap has already moved past `gen_id` (`S4a`).
    #[must_use]
    pub fn disk_on_gen(&self, gen_id: u64) -> Option<Arc<dyn Disk>> {
        let gen = self.current_gen.load();
        if gen.gen_id != gen_id {
            return None;
        }
        Some(gen.db.disk())
    }

    /// Cold read-only lookup of the durable checkpoint metadata strictly on generation `gen_id`,
    /// returning `Ok(None)` if a snapshot swap has already moved past `gen_id` (`S4a`).
    pub fn durable_checkpoint_info_on_gen(
        &self,
        gen_id: u64,
    ) -> Result<Option<DurableCheckpointInfo>> {
        let gen = self.current_gen.load();
        if gen.gen_id != gen_id {
            return Ok(None);
        }
        let state = super::durable::durable_checkpoint_state(&*gen.db.disk())?;
        Ok(Some(DurableCheckpointInfo {
            checkpoint_ts: state.checkpoint_ts,
            commit_sec: state.commit_sec,
            raft_index: state.raft_index,
        }))
    }

    fn new_ephemeral_staged(
        staged_disk: Arc<dyn Disk>,
        lanes: usize,
        staged_gen: Arc<Generation>,
        source: Arc<dyn Source>,
        rebuy: super::columns_sql::Rebuy,
    ) -> Arc<Self> {
        let gen_id = staged_gen.gen_id;
        let initial_cookie = staged_gen.db.schema_cookie();
        Arc::new(Self {
            read_hot: super::version::CachePadded(StorageReadHot {
                storage_gen: AtomicU64::new(gen_id),
                schema_cookie_packed: AtomicU64::new(u64::from(initial_cookie)),
                escrow_registered_at: AtomicU64::new(0),
            }),
            self_weak: OnceLock::new(),
            root_disk: staged_disk,
            lanes,
            stop_threads_on_drop: false,
            current_gen: arc_swap::ArcSwap::new(staged_gen),
            install_lock: Mutex::new(gen_id),
            source,
            copy_rebuy: Mutex::new(rebuy),
            commit_sec_clock: Mutex::new(None),
            skipping_epoch: Arc::new(VersionedSkipEpoch::new(gen_id)),
            header_writes: RwLock::new(()),
            #[cfg(test)]
            build_pause: Mutex::new(None),
            #[cfg(test)]
            commit_pause: Mutex::new(None),
            #[cfg(test)]
            fast_read_pause: Mutex::new(None),
            #[cfg(test)]
            direct_write_before_mutate_pause: Mutex::new(None),
            #[cfg(test)]
            direct_write_after_commit_pause: Mutex::new(None),
            #[cfg(test)]
            sim: None,
            escrow_hits: AtomicU64::new(0),
            escrow_transition: Mutex::new(()),
            general_write_pins: RwLock::new(FxHashMap::default()),
            escrow_enabled: AtomicBool::new(false),
            unpinned_writes_drained: AtomicBool::new(false),
            unpinned_write_shards: new_unpinned_write_shards(),
            pending_escrow_flag: AtomicBool::new(false),
            pending_escrow: Mutex::new(Vec::new()),
            escrow_capacity: AtomicUsize::new(0),
        })
    }

    /// Validates and streams a logical v2 snapshot directly into a fresh `gen-<N+1>/` directory,
    /// durably publishes `CURRENT` via write + fsync + atomic rename + parent `sync_dir()`, swaps
    /// the active [`Generation`] lock-free, invalidates cached schemas/copies, arms deferred unlink
    /// of the retired generation directory, and wakes every durability waiter parked on the
    /// superseded generation (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.3–§1.4).
    pub fn install_snapshot<R: std::io::Read>(
        &self,
        reader: R,
        applied_point: Option<AppliedReadPoint>,
        replica_marker: Option<&[u8]>,
    ) -> Result<(u64, RestoredSnapshotMeta)> {
        self.install_snapshot_validated(reader, applied_point, replica_marker, |_| Ok(()))
    }

    /// Streams a logical v2 snapshot into a fresh `gen-<N+1>/` directory (`1x` write amplification,
    /// `O(page_size)` RAM), invokes `validate` against an ephemeral staged [`Storage`] handle
    /// backed directly by the staged generation BEFORE publishing `CURRENT`, and atomically commits
    /// `CURRENT` only if `validate` returns `Ok(())`. On validation failure, panic, or retained
    /// staged handle, cleans up `gen-<N+1>/` (deferring via `arm_retire_unlink` if a clone keeps
    /// file handles open) and leaves `CURRENT` and the live generation untouched.
    pub fn install_snapshot_validated<R, F>(
        &self,
        reader: R,
        applied_point: Option<AppliedReadPoint>,
        replica_marker: Option<&[u8]>,
        validate: F,
    ) -> Result<(u64, RestoredSnapshotMeta)>
    where
        R: std::io::Read,
        F: FnOnce(&Arc<Storage>) -> Result<()>,
    {
        struct StagedDirGuard<'a> {
            root_disk: Arc<dyn Disk>,
            dir: Option<String>,
            retire_db: Option<Arc<VDatabase>>,
            gen_id: u64,
            attempted_gen: &'a mut u64,
        }

        impl StagedDirGuard<'_> {
            fn mark_attempted_and_disarm(&mut self) {
                *self.attempted_gen = (*self.attempted_gen).max(self.gen_id);
                self.dir = None;
                self.retire_db = None;
            }
        }

        impl Drop for StagedDirGuard<'_> {
            fn drop(&mut self) {
                if let Some(dir) = self.dir.take() {
                    if let Some(db) = self.retire_db.take() {
                        match Arc::try_unwrap(db) {
                            Ok(owned_db) => {
                                drop(owned_db);
                                if self.root_disk.remove_dir_all(&dir).is_err() {
                                    *self.attempted_gen = (*self.attempted_gen).max(self.gen_id);
                                }
                            }
                            Err(shared_db) => {
                                *self.attempted_gen = (*self.attempted_gen).max(self.gen_id);
                                shared_db.arm_retire_unlink(Arc::clone(&self.root_disk), dir);
                            }
                        }
                    } else if self.root_disk.remove_dir_all(&dir).is_err() {
                        *self.attempted_gen = (*self.attempted_gen).max(self.gen_id);
                    }
                }
            }
        }

        // Validate magic + header CRC BEFORE taking locks or touching disk.
        let snap_reader = SnapshotReader::open(reader)?;
        let mut install_guard = self.install_lock.lock();
        let mut prev_gen_id = self
            .read_hot
            .storage_gen
            .load(Ordering::Acquire)
            .max(*install_guard);
        if let Some(bytes) = self.root_disk.read_file("CURRENT")? {
            if let Ok((disk_gen_id, _)) = parse_current_pointer(&bytes) {
                prev_gen_id = prev_gen_id.max(disk_gen_id);
            }
        }
        let next_gen_id = prev_gen_id
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let next_dir = format!("gen-{next_gen_id}");
        let _ = self.root_disk.remove_dir_all(&next_dir);
        self.root_disk.create_dir(&next_dir)?;
        let mut dir_guard = StagedDirGuard {
            root_disk: Arc::clone(&self.root_disk),
            dir: Some(next_dir.clone()),
            retire_db: None,
            gen_id: next_gen_id,
            attempted_gen: &mut install_guard,
        };
        let next_disk = self.root_disk.open_subdir(&next_dir, self.lanes)?;
        let (prev_committed_sec, prev_causal_sec) = {
            let cur = self.current_gen.load();
            (cur.db.committed_commit_sec(), cur.db.latest_commit_sec())
        };
        let install_meta = CommitMeta {
            commit_sec: if prev_committed_sec > 0 {
                Some(prev_committed_sec)
            } else {
                None
            },
            raft_index: applied_point
                .map(|ap| ap.applied_index)
                .filter(|&idx| idx > 0),
        };
        let meta = snap_reader.install_to_disk_with_order_and_journal_meta(
            next_disk.as_ref(),
            replica_marker,
            install_meta,
            prev_causal_sec,
            |_tree, bytes| Ok(decode_order(bytes)?.comparator()),
        )?;
        let (new_db, recovered_orders) = open_generation_db_inner(
            Arc::clone(&next_disk),
            &self.source,
            RecoveryCut::All,
            None,
            false,
        )?;
        let rebuy = *self.copy_rebuy.lock();
        let new_gen = Arc::new(Generation::new(
            next_gen_id,
            new_db,
            recovered_orders,
            applied_point,
            Arc::clone(&self.source),
            rebuy,
        ));
        dir_guard.retire_db = Some(Arc::clone(&new_gen.db));
        let staged_storage = Self::new_ephemeral_staged(
            next_disk,
            self.lanes,
            Arc::clone(&new_gen),
            Arc::clone(&self.source),
            rebuy,
        );
        if let Err(err) = validate(&staged_storage) {
            drop(staged_storage);
            drop(new_gen);
            return Err(err);
        }
        match Arc::try_unwrap(staged_storage) {
            Ok(owned_staged) => drop(owned_staged),
            Err(leaked_staged) => {
                drop(leaked_staged);
                drop(new_gen);
                return Err(LimboError::InvalidArgument(
                    "versioned storage: snapshot validator retained staged Storage handle".into(),
                ));
            }
        }
        let pointer_payload = format!("{next_dir}\n");
        if let Err(err) = self
            .root_disk
            .write_file("CURRENT.tmp", pointer_payload.as_bytes())
            .and_then(|()| self.root_disk.sync_file("CURRENT.tmp"))
        {
            let _ = self.root_disk.remove_file("CURRENT.tmp");
            drop(new_gen);
            return Err(err);
        }
        // Record `next_gen_id` and disarm before attempting rename so a failed/ambiguous
        // rename or post-rename `sync_dir()` error never unlinks or reuses a `next_dir`
        // that `CURRENT` may already reference.
        dir_guard.mark_attempted_and_disarm();
        if let Err(err) = self
            .root_disk
            .rename_file("CURRENT.tmp", "CURRENT")
            .and_then(|()| self.root_disk.sync_dir())
        {
            drop(new_gen);
            return Err(err);
        }
        new_gen.db.enable_background_checkpoint();
        if let Some(weak) = self.self_weak.get() {
            new_gen
                .db
                .attach_schema_cookie_observer(weak.clone(), next_gen_id);
        }
        let old_gen = {
            let clock_guard = self.commit_sec_clock.lock();
            if let Some(clock) = clock_guard.as_ref() {
                new_gen.db.seed_commit_sec_clock_private(Arc::clone(clock));
            }
            let latest_prev_sec = self.current_gen.load().db.latest_commit_sec();
            if latest_prev_sec > new_gen.db.latest_commit_sec() {
                new_gen.db.seed_causal_floor_private(latest_prev_sec);
            }
            let rebuy_guard = self.copy_rebuy.lock();
            new_gen.copies.set_rebuy(*rebuy_guard);
            self.current_gen.swap(Arc::clone(&new_gen))
        };
        self.read_hot
            .storage_gen
            .store(next_gen_id, Ordering::SeqCst);
        self.skipping_epoch.on_generation_swap(next_gen_id);
        self.invalidate_schema_cookie();
        self.read_hot
            .escrow_registered_at
            .store(0, Ordering::Release);
        self.escrow_capacity.store(0, Ordering::Release);
        {
            let mut pending = self.pending_escrow.lock();
            pending.clear();
            self.pending_escrow_flag.store(false, Ordering::Release);
        }
        if old_gen.gen_id > 0 {
            old_gen.db.arm_retire_unlink(
                Arc::clone(&self.root_disk),
                format!("gen-{}", old_gen.gen_id),
            );
        }
        old_gen.db.wake_waiters_for_superseded_gen();
        Ok((next_gen_id, meta))
    }

    /// Estimated logical snapshot bytes for the active generation (`§1.3`).
    #[must_use]
    pub fn encoded_snapshot_bytes(&self) -> u64 {
        self.current_gen.load().db.encoded_snapshot_bytes()
    }

    /// Unconditionally measures `tree`'s logical used bytes and computes an optional balanced
    /// split key when `tree` holds at least two keys (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
    pub fn measure_and_split(&self, tree: u64) -> Result<GroupMeasure> {
        let gen = self.current_gen.load();
        gen.db.measure_and_split(tree)
    }

    /// Applies one replicated batch of resolved redo operations directly to the active generation
    /// without invoking SQL triggers, quiescing any pre-existing local `EscrowSlot`s first and
    /// updating `schema_cookie` ONLY when `sqlite_schema` or `Op::Header` changed (`§1.2`).
    pub fn apply_resolved(
        &self,
        ops: &[Op],
        durability: CommitDurability,
    ) -> Result<ApplyResolvedOutcome> {
        self.apply_resolved_with_raft_index(ops, durability, None)
    }

    /// [`Storage::apply_resolved`], persisting an optional deterministic `raft_index` inside the
    /// redo record header and MVCC `raft_index` history (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.5).
    pub fn apply_resolved_with_raft_index(
        &self,
        ops: &[Op],
        durability: CommitDurability,
        raft_index: Option<u64>,
    ) -> Result<ApplyResolvedOutcome> {
        let gen = self.current_gen.load();
        let mut d = Descender::new();
        let outcome = gen.db.apply_resolved_for_trees(
            &mut d,
            ops,
            durability,
            raft_index,
            |_tree| (KeyOrder::rowid().comparator(), true),
            |_tree, bytes| {
                let order = decode_order(bytes)?;
                let byte_order = order.is_byte_order();
                Ok((order.comparator(), byte_order))
            },
        )?;
        if !outcome.applied_orders.is_empty() {
            let mut orders = gen.orders.write();
            for (tree, encoded) in &outcome.applied_orders {
                let order = decode_order(encoded)?;
                if order.is_byte_order() {
                    gen.db.v.mark_tree_byte_order(*tree);
                }
                if let Some(existing) = orders.get(tree) {
                    existing.commit_recorded(Some(order.clone()));
                }
                orders.insert(*tree, Arc::new(OrderSlot::new_recorded(order)));
            }
        }
        if !outcome.dropped_trees.is_empty() {
            gen.orders
                .write()
                .retain(|&tree, _| !gen.db.v.tree_retired(tree));
            self.prune_retired_escrow(&outcome.dropped_trees);
        }
        for &tree in &outcome.affected_trees {
            gen.copies.forget(&gen.db, tree);
        }
        if !outcome.affected_trees.is_empty() {
            self.skipping_epoch.on_external_mutation();
        }
        if outcome.schema_or_header_changed {
            self.sync_schema_cookie_from_db();
        }
        Ok(outcome)
    }

    /// What it holds in memory now, by use.
    pub fn meter(&self) -> Meter {
        let gen = self.current_gen.load();
        let pool = gen.db.v.pool.held();
        Meter {
            pool_frames: pool.frames,
            pool_pages: pool.pages,
            versions: gen.db.v.budget_held(),
            versioned_rows: u64::try_from(gen.db.v.versioned_rows()).unwrap_or(u64::MAX),
            copies: gen.copies.held().0,
        }
    }

    /// True iff any open transaction currently holds uncommitted writes in this versioned storage.
    #[must_use]
    pub fn has_open_writers(&self) -> bool {
        self.current_gen.load().db.v.clock.has_open_writers()
    }

    /// The checkpoint `PRAGMA wal_checkpoint` and [`crate::Connection::checkpoint`] ask of the
    /// versioned storage (W3C-2c, `AC-NS.2.1`): every page written since the last made durable in
    /// the data file and the redo log before it cut ([`VDatabase::checkpoint`], a no-op when
    /// nothing has been logged or dirtied since the last checkpoint). Blocking modes (`FULL`,
    /// `RESTART`, `TRUNCATE`) return [`LimboError::Busy`] while another transaction holds
    /// uncommitted writes, leaving the redo log and page buffers untouched. A `RESTART` or
    /// `TRUNCATE` one, which SQLite's log starts over from, still lets go of every clean page
    /// buffer no one latches: CLOCK's two passes, the first clearing each page's reference bit
    /// and the second letting go of the pages no one used since ([`super::pool::Pool::reclaim`]),
    /// each read in again from the data file when next asked for.
    pub fn checkpoint(&self, mode: crate::CheckpointMode) -> Result<()> {
        let gen = self.current_gen.load();
        if !matches!(mode, crate::CheckpointMode::Passive { .. })
            && gen.db.v.clock.has_open_writers()
        {
            return Err(LimboError::Busy);
        }
        gen.db.checkpoint()?;
        if matches!(
            mode,
            crate::CheckpointMode::Restart | crate::CheckpointMode::Truncate { .. }
        ) {
            gen.db.v.pool.reclaim()?;
            gen.db.v.pool.reclaim()?;
        }
        Ok(())
    }

    /// The trees the storage holds now, dropped ones not counted.
    pub fn live_trees(&self) -> usize {
        self.current_gen
            .load()
            .db
            .v
            .roots()
            .iter()
            .filter(|&&r| r != 0)
            .count()
    }

    /// Total committed tree-ID slots allocated in `TreeTable` (never incremented by rolled-back DDL).
    #[must_use]
    pub fn tree_slot_count(&self) -> usize {
        self.current_gen.load().db.v.root_slots()
    }
}

/// A versioned storage's memory by use ([`Storage::meter`]), in bytes but for `versioned_rows`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Meter {
    /// The pool's frames' state, their pages not counted.
    pub pool_frames: u64,
    /// The page buffers the pool's frames hold.
    pub pool_pages: u64,
    /// The row versions, transactions' records and commits kept for validation.
    pub versions: u64,
    /// The rows keeping versions beside their pages.
    pub versioned_rows: u64,
    /// The column copies' resident bytes.
    pub copies: u64,
}

/// The version of a recorded order whose keys are records ([`KeyOrder::Record`]).
const ORDER_V1_RECORD: u8 = 1;
/// The version of a recorded order whose keys are a unique integer column's
/// ([`KeyOrder::UniqueIntBe8`]).
const ORDER_V2_UNIQUE_INT_BE8: u8 = 2;

/// The encoding of an index's order the storage records (G7 step 2, `AC-NS.2.1`; a format of
/// this storage's own): a version (`u8`: [`ORDER_V1_RECORD`] or [`ORDER_V2_UNIQUE_INT_BE8`]),
/// whether the key ends in a rowid (`u8`), whether it is unique (`u8`), the column count (`u64`),
/// the key column count (`u32`), and each key column's sort order (`u8`: 0 ascending, 1
/// descending), nulls order (`u8`: 0 none, 1 first, 2 last) and collation (`u8`: 0 unset, 1
/// binary, 2 nocase, 3 rtrim, 4 a locale's, 5 a connection's own, those two then their name's
/// length (`u32`) and name). A collation goes by name, not by the process's id for it. A table's
/// tree records none (`InternalError`).
pub fn encode_order(order: &KeyOrder) -> Result<Vec<u8>> {
    let (version, info) = match order {
        KeyOrder::Record { info, .. } => (ORDER_V1_RECORD, info),
        KeyOrder::UniqueIntBe8(info) => (ORDER_V2_UNIQUE_INT_BE8, info),
        KeyOrder::Rowid => {
            return Err(LimboError::InternalError(
                "versioned storage: a table's tree records no order".into(),
            ))
        }
    };
    let mut out = vec![version, u8::from(info.has_rowid), u8::from(info.is_unique)];
    out.extend_from_slice(
        &u64::try_from(info.num_cols)
            .map_err(|_| LimboError::IntegerOverflow)?
            .to_le_bytes(),
    );
    let n = u32::try_from(info.key_info.len()).map_err(|_| LimboError::IntegerOverflow)?;
    out.extend_from_slice(&n.to_le_bytes());
    for k in info.key_info.iter() {
        out.push(match k.sort_order {
            SortOrder::Asc => 0,
            SortOrder::Desc => 1,
        });
        out.push(match k.nulls_order {
            None => 0,
            Some(NullsOrder::First) => 1,
            Some(NullsOrder::Last) => 2,
        });
        let named = |kind: u8, out: &mut Vec<u8>| -> Result<()> {
            let name = k.collation.name();
            out.push(kind);
            let len = u32::try_from(name.len()).map_err(|_| LimboError::IntegerOverflow)?;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(name.as_bytes());
            Ok(())
        };
        match k.collation {
            CollationSeq::Unset => out.push(0),
            CollationSeq::Binary => out.push(1),
            CollationSeq::NoCase => out.push(2),
            CollationSeq::Rtrim => out.push(3),
            CollationSeq::Locale(_) => named(4, &mut out)?,
            CollationSeq::Custom(_) => named(5, &mut out)?,
        }
    }
    Ok(out)
}

fn take<'a>(bytes: &'a [u8], at: &mut usize, n: usize) -> Result<&'a [u8]> {
    let end = at.checked_add(n).ok_or(LimboError::IntegerOverflow)?;
    let got = bytes.get(*at..end).ok_or_else(|| {
        LimboError::Corrupt("versioned storage: a tree's recorded order is cut short".into())
    })?;
    *at = end;
    Ok(got)
}

fn take_u8(bytes: &[u8], at: &mut usize) -> Result<u8> {
    take(bytes, at, 1)?
        .first()
        .copied()
        .ok_or(LimboError::IntegerOverflow)
}

fn take_u32(bytes: &[u8], at: &mut usize) -> Result<usize> {
    let b: [u8; 4] = take(bytes, at, 4)?
        .try_into()
        .map_err(|_| LimboError::IntegerOverflow)?;
    usize::try_from(u32::from_le_bytes(b)).map_err(|_| LimboError::IntegerOverflow)
}

/// The index order [`encode_order`] encoded; damage refused (`Corrupt`), as is a unique integer
/// order on any index but a unique one of one ascending column and the rowid.
pub fn decode_order(bytes: &[u8]) -> Result<KeyOrder> {
    let bad = |what: &str| {
        LimboError::Corrupt(format!(
            "versioned storage: a tree's recorded order: {what}"
        ))
    };
    let mut at = 0;
    let version = take_u8(bytes, &mut at)?;
    if version != ORDER_V1_RECORD && version != ORDER_V2_UNIQUE_INT_BE8 {
        return Err(bad("an encoding this build doesn't read"));
    }
    let has_rowid = take_u8(bytes, &mut at)? != 0;
    let is_unique = take_u8(bytes, &mut at)? != 0;
    let num: [u8; 8] = take(bytes, &mut at, 8)?
        .try_into()
        .map_err(|_| LimboError::IntegerOverflow)?;
    let num_cols =
        usize::try_from(u64::from_le_bytes(num)).map_err(|_| LimboError::IntegerOverflow)?;
    let n = take_u32(bytes, &mut at)?;
    // Each key column takes at least three bytes: a count past what the bytes hold is damage.
    if n > bytes.len() / 3 {
        return Err(bad("more key columns than it holds"));
    }
    let mut keys = Vec::with_capacity(n);
    for _ in 0..n {
        let sort_order = match take_u8(bytes, &mut at)? {
            0 => SortOrder::Asc,
            1 => SortOrder::Desc,
            _ => return Err(bad("a sort order")),
        };
        let nulls_order = match take_u8(bytes, &mut at)? {
            0 => None,
            1 => Some(NullsOrder::First),
            2 => Some(NullsOrder::Last),
            _ => return Err(bad("a nulls order")),
        };
        let kind = take_u8(bytes, &mut at)?;
        let collation = match kind {
            0 => CollationSeq::Unset,
            1 => CollationSeq::Binary,
            2 => CollationSeq::NoCase,
            3 => CollationSeq::Rtrim,
            4 | 5 => {
                let len = take_u32(bytes, &mut at)?;
                let name = std::str::from_utf8(take(bytes, &mut at, len)?)
                    .map_err(|_| bad("a collation's name"))?;
                if kind == 4 {
                    CollationSeq::new(name)?
                } else {
                    CollationSeq::custom(name)
                }
            }
            _ => return Err(bad("a collation")),
        };
        keys.push(KeyInfo {
            sort_order,
            collation,
            nulls_order,
        });
    }
    if at != bytes.len() {
        return Err(bad("bytes past its end"));
    }
    let one_ascending_column = matches!(
        keys.as_slice(),
        [column, rowid] if column.sort_order == SortOrder::Asc && rowid.sort_order == SortOrder::Asc
    );
    if version == ORDER_V2_UNIQUE_INT_BE8
        && !(has_rowid && is_unique && num_cols == 2 && one_ascending_column)
    {
        return Err(bad("a unique integer order on an index of another shape"));
    }
    let info = Arc::new(
        IndexInfo::new(keys, has_rowid, num_cols, is_unique)
            .map_err(|_| {
                LimboError::InternalError(
                    "versioned storage: no memory for an index's order".into(),
                )
            })?
            .with_unique_int_be8(version == ORDER_V2_UNIQUE_INT_BE8),
    );
    Ok(if version == ORDER_V2_UNIQUE_INT_BE8 {
        KeyOrder::unique_int_be8(info)
    } else {
        KeyOrder::index(info)
    })
}

/// A comparison that orders as `slot`'s order once it is known, and by bytes before (when the tree
/// holds nothing to compare).
fn late(slot: Arc<OrderSlot>) -> Comparator {
    Box::new(move |a: &[u8], b: &[u8]| slot.compare(a, b))
}

#[inline]
pub(crate) fn tree_of(root_page: i64) -> Result<u64> {
    u64::try_from(root_page).map_err(|_| no_tree_at(root_page))
}

#[cold]
#[inline(never)]
fn no_tree_at(root_page: i64) -> LimboError {
    LimboError::InternalError(format!(
        "versioned storage: no tree at root page {root_page}"
    ))
}

/// A session's isolation level on this storage, as PostgreSQL names them
/// (docs/design/postgres.md section 8). READ UNCOMMITTED runs as READ COMMITTED, as 19's does.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Level {
    ReadUncommitted,
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

impl Level {
    /// Its transactions' rules: each statement's snapshot and the wait for a row's holder are the
    /// session's ([`Switch::renew`], `RowTaken`). SERIALIZABLE validates by SSI as PostgreSQL's
    /// does ([`Validation::Ssi`], section 8): refused only where a commit would complete a
    /// dangerous structure, never for one read-write antidependency alone (S2.4.2).
    fn rules(self) -> Rules {
        Rules {
            validation: Some(match self {
                Self::ReadUncommitted | Self::ReadCommitted | Self::RepeatableRead => {
                    Validation::Snapshot
                }
                Self::Serializable => Validation::Ssi,
            }),
            waits: true,
            follows: self.statement_snapshots(),
        }
    }

    /// Whether each statement of its transactions reads a snapshot of its own.
    #[must_use]
    pub fn statement_snapshots(self) -> bool {
        matches!(self, Self::ReadUncommitted | Self::ReadCommitted)
    }
}

impl crate::Connection {
    /// Acknowledges this connection's commits before they are durable from here on, the storage's
    /// group-commit flusher asked to make each durable behind it (PostgreSQL's
    /// `synchronous_commit = off`). What it answers waits on no commit, and what it answered is
    /// shown to every later reader; a close or a drop of the storage flushes what is left.
    /// [`crate::Connection::set_versioned_deferred_sync`] ends it.
    pub fn set_versioned_async_commit(&self) {
        if let Some(switch) = &self.versioned {
            switch.set_sync_mode(SyncMode::Async);
        }
    }

    /// This connection's next answers depend on `fence`, a commit another connection made for it:
    /// its reads show the commit even before it is durable, and
    /// [`crate::Connection::last_dependency_fence`] covers it, as for one it made itself
    /// (T-T1.3.1).
    pub fn depend_on_commit(&self, fence: DurableFence) -> Result<()> {
        let Some(switch) = &self.versioned else {
            return Ok(());
        };
        switch.refresh_if_needed();
        match fence.gen_id.cmp(&switch.db_gen()) {
            std::cmp::Ordering::Equal => switch.depend_on(fence.ts),
            // A generation is replaced only once all it holds is durable.
            std::cmp::Ordering::Less => {}
            // The connection is held on an older generation, whose timestamps can't name it.
            std::cmp::Ordering::Greater => switch.storage().wait_durable_fence(fence)?,
        }
        Ok(())
    }
}

/// What a READ COMMITTED statement took again before its snapshot ([`Switch::renew`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Renewal {
    /// The snapshot alone: the schema and the pager read it is checked in are kept.
    Snapshot,
    /// The pager read and the schema, after a catalog change ([`Switch::catalog_moved`]).
    Schema,
}

/// Per-statement cached tree handle, [`Descender`], leased read snapshot slot, and scratch buffer
/// for [`Switch::read_rowid_point_fast`], avoiding per-query `Arc<VTree>` refcount churn,
/// `WorkerSlot::in_use` CAS churn, and `Descender` inner-page cache rebuilds across
/// `Statement::reset()`.
#[derive(Default)]
struct FastIndexCache {
    tree_id: u64,
    vtree: Option<HeldTree>,
    descender: Descender,
}

impl FastIndexCache {
    fn heap_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(self.descender.heap_bytes())
    }
}

/// Lookup parameters for [`Switch::read_rowid_point_fast`], [`Switch::read_rowid_point_in_txn`],
/// and [`Switch::read_rowid_point_in_burst`].
#[derive(Clone, Copy)]
pub(crate) struct FastPointSpec {
    pub(crate) route: PointLookupRoute,
    pub(crate) schema_cookie: u32,
    pub(crate) key: i64,
    pub(crate) is_postgres: bool,
    pub(crate) max_col_prefix: Option<u32>,
}

/// Lookup parameters for [`Switch::read_secondary_point_fast`].
#[derive(Clone, Copy)]
pub(crate) struct FastSecondarySpec {
    pub(crate) index_root: i64,
    pub(crate) table_root: i64,
    pub(crate) schema_cookie: u32,
    pub(crate) max_col_prefix: Option<u32>,
}

/// Borrowed lookup key for [`Switch::read_secondary_point_fast`].
#[derive(Clone, Copy)]
pub(crate) enum SecondaryKeyRef<'a> {
    Text(&'a str),
    Int(i64),
}

#[inline]
fn encode_secondary_probe_stack(key: SecondaryKeyRef<'_>, out: &mut [u8; 256]) -> Option<usize> {
    match key {
        SecondaryKeyRef::Int(v) => {
            // SQLite record `[i64, i64::MIN]`: header `[3, 6, 6]`, body = 16 BE bytes.
            out.get_mut(..3)?.copy_from_slice(&[3u8, 6u8, 6u8]);
            out.get_mut(3..11)?.copy_from_slice(&v.to_be_bytes());
            out.get_mut(11..19)?
                .copy_from_slice(&i64::MIN.to_be_bytes());
            Some(19)
        }
        SecondaryKeyRef::Text(s) => {
            let bytes = s.as_bytes();
            let st0 = bytes.len().checked_mul(2)?.checked_add(13)?;
            let mut pos = 1usize;
            if st0 < 128 {
                *out.get_mut(pos)? = u8::try_from(st0).ok()?;
                pos = pos.checked_add(1)?;
            } else if st0 < 16_384 {
                *out.get_mut(pos)? = u8::try_from((st0 >> 7) | 0x80).ok()?;
                *out.get_mut(pos.checked_add(1)?)? = u8::try_from(st0 & 0x7f).ok()?;
                pos = pos.checked_add(2)?;
            } else {
                return None;
            }
            *out.get_mut(pos)? = 6u8;
            let hdr_len = pos.checked_add(1)?;
            *out.get_mut(0)? = u8::try_from(hdr_len).ok()?;
            let text_end = hdr_len.checked_add(bytes.len())?;
            let total = text_end.checked_add(8)?;
            if total > out.len() {
                return None;
            }
            out.get_mut(hdr_len..text_end)?.copy_from_slice(bytes);
            out.get_mut(text_end..total)?
                .copy_from_slice(&i64::MIN.to_be_bytes());
            Some(total)
        }
    }
}

#[inline]
fn decode_sqlite_varint_slice(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut val = 0u64;
    for i in 0..9usize {
        let b = *buf.get(*pos)?;
        *pos = pos.checked_add(1)?;
        if i == 8 {
            val = (val << 8) | u64::from(b);
            return Some(val);
        }
        val = (val << 7) | u64::from(b & 0x7f);
        if (b & 0x80) == 0 {
            return Some(val);
        }
    }
    None
}

#[inline]
fn decode_sqlite_int_col(st: u64, body: &[u8]) -> Option<(i64, usize)> {
    match st {
        8 => Some((0, 0)),
        9 => Some((1, 0)),
        1 => {
            let b = *body.first()?;
            Some((i64::from(i8::from_be_bytes([b])), 1))
        }
        2 => {
            let arr: [u8; 2] = body.get(..2)?.try_into().ok()?;
            Some((i64::from(i16::from_be_bytes(arr)), 2))
        }
        3 => {
            let [b0, b1, b2] = <[u8; 3]>::try_from(body.get(..3)?).ok()?;
            let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
            Some((i64::from(i32::from_be_bytes([sign, b0, b1, b2])), 3))
        }
        4 => {
            let arr: [u8; 4] = body.get(..4)?.try_into().ok()?;
            Some((i64::from(i32::from_be_bytes(arr)), 4))
        }
        5 => {
            let [b0, b1, b2, b3, b4, b5] = <[u8; 6]>::try_from(body.get(..6)?).ok()?;
            let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
            Some((i64::from_be_bytes([sign, sign, b0, b1, b2, b3, b4, b5]), 6))
        }
        6 => {
            let arr: [u8; 8] = body.get(..8)?.try_into().ok()?;
            Some((i64::from_be_bytes(arr), 8))
        }
        _ => None,
    }
}

#[inline]
fn match_secondary_record_key(
    cell_key: &[u8],
    target: SecondaryKeyRef<'_>,
) -> super::blink::PrefixMatch {
    use super::blink::PrefixMatch;
    let mut pos = 0usize;
    let Some(hdr_len_u64) = decode_sqlite_varint_slice(cell_key, &mut pos) else {
        return PrefixMatch::Ambiguous;
    };
    let Ok(hdr_len) = usize::try_from(hdr_len_u64) else {
        return PrefixMatch::Ambiguous;
    };
    let Some(st0) = decode_sqlite_varint_slice(cell_key, &mut pos) else {
        return PrefixMatch::Ambiguous;
    };
    let Some(st1) = decode_sqlite_varint_slice(cell_key, &mut pos) else {
        return PrefixMatch::Ambiguous;
    };
    if pos != hdr_len {
        return PrefixMatch::Ambiguous;
    }
    let Some(body) = cell_key.get(hdr_len..) else {
        return PrefixMatch::Ambiguous;
    };
    let col0_len = match target {
        SecondaryKeyRef::Text(want) => {
            let want_b = want.as_bytes();
            let Some(want_st) = u64::try_from(want_b.len())
                .ok()
                .and_then(|l| l.checked_mul(2))
                .and_then(|n| n.checked_add(13))
            else {
                return PrefixMatch::Ambiguous;
            };
            if st0 != want_st {
                return PrefixMatch::NoMatch;
            }
            if body.get(..want_b.len()) != Some(want_b) {
                return PrefixMatch::NoMatch;
            }
            want_b.len()
        }
        SecondaryKeyRef::Int(want) => {
            if st0 == 7 {
                // Stored REAL may compare equal to INTEGER in SQLite (e.g. `1.0 == 1`).
                return PrefixMatch::Ambiguous;
            }
            let Some((val, width)) = decode_sqlite_int_col(st0, body) else {
                return PrefixMatch::NoMatch;
            };
            if val != want {
                return PrefixMatch::NoMatch;
            }
            width
        }
    };
    let Some(col1_body) = body.get(col0_len..) else {
        return PrefixMatch::Ambiguous;
    };
    match decode_sqlite_int_col(st1, col1_body) {
        Some((rowid, _)) => PrefixMatch::Match(rowid),
        None => PrefixMatch::Ambiguous,
    }
}

pub(crate) struct FastRowidCache {
    gen_id: u64,
    tree_id: u64,
    vtree: Option<HeldTree>,
    descender: Descender,
    /// Lazily allocated only for 2-hop [`KeyOrder::UniqueIntBe8`] lookups so 1-hop statements
    /// pay only one pointer when idle.
    index: Option<Box<FastIndexCache>>,
    scratch: Vec<u8>,
    /// Reusable row copy buffer for escrowed point lookups so steady-state reads of escrowed rows
    /// allocate zero bytes and non-escrowed rows never touch it (`CLAUDE.md §2`).
    escrow_row_buf: Vec<u8>,
    /// Recycled record buffer reused across steady-state direct writes (`PointInsert`,
    /// `PointUpdate`), released past [`RETAINED_ROW_BUF_BYTES`] (`CLAUDE.md §2`).
    record_buf: Option<RecordBuf>,
    leased_slot: Option<(Arc<WorkerTable>, usize)>,
    /// Index tree id already verified as durably recorded [`KeyOrder::UniqueIntBe8`] in `gen_id`,
    /// avoiding repeated `gen.orders.read()` lock probes on steady-state direct writes.
    verified_unique_int_tree: u64,
    /// Index tree id already verified as a single-column ascending `BINARY` `KeyOrder::Record`
    /// index with rowid in `gen_id`.
    verified_secondary_record_tree: u64,
}

/// Capacity past which a recycled fast-path row buffer is released rather than kept for the next
/// statement: the cell bytes of one page, four [`super::page::MAX_CELL`] cells (the count that
/// constant is derived from). A buffer past it held a row spilled to overflow pages
/// (`CLAUDE.md §2`).
const RETAINED_ROW_BUF_BYTES: usize = super::page::MAX_CELL.saturating_mul(4);

/// The recycled record buffer in `slot`, or a fresh one.
#[inline]
fn take_record_buf(slot: &mut Option<RecordBuf>) -> RecordBuf {
    slot.take().unwrap_or_else(RecordBuf::alloc)
}

/// Keeps `record`'s buffer in `slot` for the next direct write unless it grew past
/// [`RETAINED_ROW_BUF_BYTES`].
#[inline]
fn recycle_record_buf(slot: &mut Option<RecordBuf>, record: ImmutableRecord) {
    let buf = record.retire();
    if buf.capacity() <= RETAINED_ROW_BUF_BYTES {
        *slot = Some(buf);
    }
}

impl Default for FastRowidCache {
    fn default() -> Self {
        Self {
            gen_id: u64::MAX,
            tree_id: 0,
            vtree: None,
            descender: Descender::new(),
            index: None,
            scratch: Vec::new(),
            escrow_row_buf: Vec::new(),
            record_buf: None,
            leased_slot: None,
            verified_unique_int_tree: 0,
            verified_secondary_record_tree: 0,
        }
    }
}

impl FastRowidCache {
    /// Allocates a cold [`FastRowidCache`] out of line so hot statement fast paths never reserve a
    /// 2 KiB [`Descender`] stack frame on steady-state hits.
    #[cold]
    #[inline(never)]
    pub(crate) fn new_boxed() -> Box<Self> {
        Box::new(Self::default())
    }

    #[inline]
    fn invalidate_if_gen_changed(&mut self, gen_id: u64) {
        if self.gen_id != gen_id {
            self.invalidate_slow(gen_id);
        }
    }

    #[cold]
    #[inline(never)]
    fn invalidate_slow(&mut self, gen_id: u64) {
        self.gen_id = gen_id;
        self.tree_id = 0;
        self.vtree = None;
        self.descender = Descender::new();
        self.index = None;
        self.record_buf = None;
        self.verified_unique_int_tree = 0;
        self.verified_secondary_record_tree = 0;
        if let Some((workers, slot)) = self.leased_slot.take() {
            workers.release_read_snapshot_slot(slot);
        }
    }

    /// Bytes owned by this cached fast-path state (the boxed cache itself, its scratch buffer,
    /// its recycled record buffer, and its cached table/index descender routing tables).
    pub(crate) fn heap_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(self.scratch.capacity())
            .saturating_add(self.escrow_row_buf.capacity())
            .saturating_add(self.record_buf.as_ref().map_or(0, RecordBuf::capacity))
            .saturating_add(self.descender.heap_bytes())
            .saturating_add(self.index.as_ref().map_or(0, |idx| idx.heap_bytes()))
    }
}

impl Drop for FastRowidCache {
    fn drop(&mut self) {
        if let Some((workers, slot)) = self.leased_slot.take() {
            workers.release_read_snapshot_slot(slot);
        }
    }
}

/// One read snapshot pinned for a burst of autocommit rowid point reads on one connection
/// ([`Switch::begin_read_burst`]); unpinned when dropped. [`ReadBurstGuard::finish`] is the only
/// way to learn whether the burst's answers may be sent: under SSI it says whether every read the
/// burst served still stands, and it alone hands out the commit they wait on to be durable.
#[must_use = "call finish() to validate SSI and obtain the durable dependency before sending burst answers"]
pub struct ReadBurstGuard<'a> {
    switch: &'a Switch,
    gen: crate::sync::RwLockReadGuard<'a, Arc<Generation>>,
    slot: usize,
    snap: Snapshot,
    schema_cookie_at_pin: u32,
    ssi_seq_before: Option<u64>,
    durable_dependency: Option<Ts>,
    /// The connection's sync mode, SSI and last commit as the burst began: a read after any of
    /// them changed reads statement by statement ([`Switch::read_rowid_point_in_burst`]).
    pinned_mode: SyncMode,
    pinned_ssi: bool,
    pinned_commit_ts: Ts,
    served: AtomicBool,
    finished: bool,
}

impl ReadBurstGuard<'_> {
    /// The commit timestamp the pinned snapshot reads at.
    #[must_use]
    pub fn snap_ts(&self) -> Ts {
        self.snap.start
    }

    /// The schema cookie the snapshot was pinned under: a statement compiled for another reads
    /// statement by statement.
    #[must_use]
    pub fn schema_cookie_at_pin(&self) -> u32 {
        self.schema_cookie_at_pin
    }

    /// Generation-bound version of [`Self::finish`].
    pub fn finish_fence(self) -> Result<Option<DurableFence>> {
        let gen_id = self.gen.gen_id;
        self.finish()
            .map(|opt| opt.map(|ts| DurableFence::new(gen_id, ts)))
    }

    /// Ends the burst: the commit that must be durable before any answer it read is sent, or
    /// `None` when its snapshot was already durable (T-T1.3.1); under SSI,
    /// [`LimboError::SerializationFailure`] when a read-write antidependency reached a read the
    /// burst served after it began, so its answers must not be sent.
    pub fn finish(mut self) -> Result<Option<Ts>> {
        self.finished = true;
        match self.ssi_seq_before {
            Some(before) if self.gen.db.v.clock.out_first_seq() != before => {
                self.switch.refused_on(&self.gen.db);
                Err(LimboError::SerializationFailure)
            }
            Some(_) | None => Ok(self.durable_dependency),
        }
    }
}

impl Drop for ReadBurstGuard<'_> {
    fn drop(&mut self) {
        let clock = &self.gen.db.v.clock;
        clock.unpin_leased_read_snapshot(self.slot);
        clock.snap_workers().release_read_snapshot_slot(self.slot);
        self.switch.active_bursts.fetch_sub(1, Ordering::AcqRel);
        if !self.finished && self.served.load(Ordering::Relaxed) && !std::thread::panicking() {
            tracing::error!(
                target: "amphora.versioned",
                event = "read_burst_unfinished",
                snap_ts = self.snap.start,
                "a read burst that served rows was dropped without finish(): its answers were never validated"
            );
        }
    }
}

/// Outcome of [`Switch::read_rowid_point_fast`] and [`Switch::read_rowid_point_in_txn`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FastRowidOutcome {
    /// Target rowid found and decoded directly into the statement's output registers.
    Found,
    /// Target rowid absent in the pinned durable snapshot.
    NotFound,
    /// Precondition not met (explicit tx, schema mismatch, overflow row, unsafe SSI snapshot);
    /// caller falls back transparently to standard VDBE execution.
    Fallback,
}

/// Context passed to [`Switch::read_rowid_point_batch_fast`] and
/// [`Switch::read_rowid_point_batch_in_burst`].
pub(crate) struct FastBatchSpec<'a> {
    pub(crate) in_txn: bool,
    pub(crate) is_postgres: bool,
    pub(crate) route: PointLookupRoute,
    pub(crate) schema_cookie: u32,
    pub(crate) keys: &'a [i64],
}

/// Internal per-batch execution state shared across wave loops in [`Switch::read_point_batch_on_route`].
struct BatchExecCtx<'a> {
    route: PointLookupRoute,
    keys: &'a [i64],
    snap: &'a Snapshot,
    track: Option<(&'a SharedTxn, u64)>,
    escrow_txn: Option<(&'a SharedTxn, u64)>,
    is_postgres: bool,
    escrow_tree: Option<Arc<super::version::EscrowReadTree>>,
    ssi_seq_before: Option<u64>,
    is_interrupted: &'a dyn Fn() -> bool,
}

/// Parameters for finishing one overflow row inside a batch lookup.
struct OverflowBatchRow<'a> {
    snap: &'a Snapshot,
    table_tree: u64,
    key8: &'a [u8; 8],
    key_idx: usize,
    key: i64,
    rowid: i64,
    escrow_tree: Option<&'a super::version::EscrowReadTree>,
    txn: Option<(&'a SharedTxn, u64)>,
    is_postgres: bool,
}

/// Outcome of [`Switch::read_rowid_point_batch_fast`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BatchPointOutcome {
    /// All keys in the batch completed; `found` rows matched and were streamed to the caller.
    Served { found: usize },
    /// Preconditions failed before any row was emitted; caller falls back transparently.
    Fallback,
}

/// Validated explicit-transaction read snapshot prepared for one or batched fast point lookups.
struct PreparedTxnRead {
    shared: SharedTxn,
    txn_id: u64,
    snap: Snapshot,
    seen: Ts,
    tracks_reads: bool,
    holds_escrow: bool,
    opened_txn: bool,
}

/// What an analytic statement answered by a column copy reads at ([`Switch::reading`]).
pub(crate) enum Reading {
    /// The connection's transaction.
    Txn(SharedTxn),
    /// An autocommit statement's own snapshot, closed by [`Switch::close_reading`].
    Own(OwnSnapshot),
}

pub(crate) struct OwnSnapshot {
    pub(crate) gen: Arc<Generation>,
    pub(crate) snap: Snapshot,
    pin: OwnPin,
}

enum OwnPin {
    /// A durable snapshot pinned in a worker slot, with the SSI sequence its close checks.
    Slot {
        slot: usize,
        ssi_seq_before: Option<u64>,
    },
    /// A snapshot of every commit published.
    Visible,
    /// Borrowed from an active closure-pinned [`ReadOnlySnapGuard`]: closing the reading does not
    /// release the outer snapshot slot.
    Borrowed,
}

/// How a statement opening a cursor stands to the transaction the open begins when none is open
/// (`AC-NS.2.1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Opening {
    /// Inside an explicit transaction, whose snapshot every one of its statements shares.
    InTransaction,
    /// Inside an explicit transaction, by one of its write statements (its statement savepoint,
    /// or a direct write): as [`Opening::InTransaction`], except that a READ COMMITTED
    /// transaction it opens reads at the snapshot [`Switch::renew`] gives each later statement,
    /// every durable commit when no undurable read floor holds it past `durable_published`.
    InTransactionWrite,
    /// Its own (autocommit) transaction: a write's snapshot takes every commit published as it
    /// begins, the connection's own deferred ones among them, so all its reads see that one
    /// snapshot.
    Autocommit,
    /// Its own (autocommit) transaction, a single-key write whose only read of a row already
    /// there is the single-key lookup (plus optional unique-index key resolution) of the key it
    /// writes (`DirectPlan::{PointInsert, PointUpdate, PointDelete, CommutativeDeltaUpdate}` and
    /// `vdbe::writes_unsealed_single_key`): it begins without sealing the open parallel epoch,
    /// and its key probe seals and renews lazily only if it meets a commit newer than its
    /// snapshot (`Txn::takes_unsealed_renewal`).
    AutocommitUnsealed,
}

impl Opening {
    /// How a single-key autocommit write (or explicit-txn write) opens: in the explicit
    /// transaction, or an unsealed autocommit transaction that renews lazily on same-key
    /// cross-epoch conflict.
    fn write_unsealed(in_txn: bool) -> Self {
        if in_txn {
            Self::InTransactionWrite
        } else {
            Self::AutocommitUnsealed
        }
    }

    /// Whether the statement runs inside an explicit transaction.
    fn in_transaction(self) -> bool {
        matches!(self, Self::InTransaction | Self::InTransactionWrite)
    }
}

/// Cold boxed state for an active speculative Raft capture transaction
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2).
struct SpeculativeActive {
    snap: Snapshot,
    /// RAII pin a capture acquired at a held point ([`Clock::snapshot_at`]); `None` for one
    /// pinned at what is published now, closed by its start.
    pin: Option<super::version::SnapshotPin>,
    overlay: SharedSpeculative,
    root_savepoint: OverlaySavepoint,
    statements: Vec<(OverlaySavepoint, Mark)>,
    named: Vec<(String, OverlaySavepoint, Mark)>,
    initial_pg_next_oid: u32,
    verdict_validated: bool,
}

impl SpeculativeActive {
    fn close_snapshot(&mut self, db: &VDatabase) {
        if self.pin.take().is_none() {
            db.close_snapshot(self.snap);
        }
    }
}

/// Ownership of an active [`ActiveTx::ReadOnlySnap`] snapshot slot (`no-implicit-states`).
#[derive(Clone, Copy)]
enum ReadOnlySnapPin {
    /// Per-statement autocommit read snapshot closed on [`Switch::finish`] or [`Switch::drop`].
    Autocommit {
        slot: usize,
        ssi_seq_before: Option<u64>,
    },
    /// Closure-pinned snapshot owned by a [`ReadOnlySnapGuard`]; stays open across statements and
    /// is closed by [`ReadOnlySnapGuard::drop`] (or [`Switch::drop`] if leaked).
    PinnedClosure { slot: usize },
    /// Closure-pinned snapshot borrowed from another [`Switch`]'s live [`ReadOnlySnapGuard`];
    /// stays open across statements and is never closed by this [`Switch`].
    BorrowedClosure,
}

impl ReadOnlySnapPin {
    #[inline]
    const fn is_pinned_closure(self) -> bool {
        matches!(self, Self::PinnedClosure { .. } | Self::BorrowedClosure)
    }
}

/// Explicit active transaction/snapshot state on a connection's [`Switch`] (`no-implicit-states`):
/// distinguishes no active transaction, a zero-`Txn` read-only autocommit durable snapshot
/// (`Access::Read(Snapshot)`), a full read/write or SSI-tracked transaction
/// (`Access::Write(SharedTxn)`), and a non-publishing speculative capture transaction
/// (`Access::Speculative`).
#[derive(Default)]
enum ActiveTx {
    #[default]
    None,
    ReadOnlySnap {
        snap: Snapshot,
        pin: ReadOnlySnapPin,
    },
    Txn(SharedTxn),
    Speculative(Box<SpeculativeActive>),
}

/// RAII guard pinning a standalone wait-free sealed read-only snapshot on a [`Switch`]
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.4`).
///
/// Acquires zero `publish_gate.write()` locks; general SQL queries run inside the guard share the
/// exact pinned snapshot, while any write attempt fails cleanly with [`LimboError::ReadOnly`].
pub struct ReadOnlySnapGuard<'a> {
    switch: &'a Switch,
    slot: usize,
    snap: Snapshot,
}

impl ReadOnlySnapGuard<'_> {
    /// Commit timestamp pinned by this wait-free sealed snapshot.
    #[inline]
    #[must_use]
    pub const fn snap_ts(&self) -> Ts {
        self.snap.start
    }
}

impl Drop for ReadOnlySnapGuard<'_> {
    fn drop(&mut self) {
        let gen = {
            let mut state = self.switch.lock_state();
            let gen = self.switch.current_gen();
            if matches!(
                state.tx,
                ActiveTx::ReadOnlySnap {
                    pin: ReadOnlySnapPin::PinnedClosure { slot },
                    ..
                } if slot == self.slot
            ) {
                state.tx = ActiveTx::None;
            }
            gen
        };
        gen.db.v.clock.close_snapshot_slot(self.slot);
    }
}

/// Explicit recycled `SharedTxn` state held on [`SwitchState`] (`no-implicit-states`).
enum SpareTxn {
    /// Empty `Arc<Mutex<Option<Txn>>>` shell ready to hold a newly constructed `Txn`.
    Empty(SharedTxn),
    /// Exclusively-owned `SharedTxn` holding an already-finalized warm `Txn` ready for zero-move
    /// [`Database::rebegin_in_place`].
    Warm(SharedTxn),
}

/// Per-connection mutable transaction, DDL, savepoint, and cached index-order state consolidated
/// under one uncontended lock (`data-structures-first`), avoiding 8+ mutex acquisitions and
/// per-transaction `Arc<Mutex<...>>` allocations on every autocommit statement.
#[derive(Default)]
struct SwitchState {
    /// Recycled `SharedTxn` shell (`Arc::strong_count == 1`) reused across consecutive
    /// transactions with zero heap allocation and (when `Warm`) zero `Txn` struct copies.
    spare_txn: Option<SpareTxn>,
    level: Option<Level>,
    /// When set, the open or next-begun transaction is escalated to [`Txn::validate_fully`]
    /// (`Validation::Precision`, no statement snapshot renewals) until it commits or rolls back.
    validate_fully: bool,
    tx: ActiveTx,
    /// Core-local shard index in [`Storage::unpinned_write_shards`] held by this transaction when
    /// it opened a VDBE write cursor while `escrow_enabled == false`.
    unpinned_write_shard: Option<usize>,
    /// Trees pinned by this connection's active transaction against concurrent escrow promotion
    /// while a general write cursor is open; unpinned on [`Switch::end`] / [`Switch::drop`].
    general_write_trees: SmallVec<[u64; 2]>,
    failed: Option<LimboError>,
    statements: Vec<(Savepoint, Mark)>,
    made: Vec<u64>,
    dropped: Vec<u64>,
    undone: Vec<u64>,
    /// Index order slots for uncommitted provisional trees created in this transaction (promoted
    /// to `storage.orders` on commit, discarded cleanly on rollback or savepoint unwind).
    provisional_orders: FxHashMap<u64, Arc<OrderSlot>>,
    /// Index trees (existing committed or provisional) whose `Op::Ordered` was staged in this
    /// transaction and should be committed with their [`KeyOrder`] once the commit succeeds (or
    /// reverted on rollback, savepoint unwind, or same-transaction drop).
    staged_recorded_orders: Vec<(u64, Arc<OrderSlot>, KeyOrder)>,
    named: Vec<(String, Savepoint, Mark)>,
    /// Connection-local cache of resolved index tree orders (`tree_id -> KeyOrder`), pruned
    /// whenever the storage's `catalog_epoch` advances so dropped trees never accumulate
    /// (`CLAUDE.md §2`).
    local_orders: FxHashMap<u64, KeyOrder>,
    local_orders_epoch: u64,
}

impl SwitchState {
    #[inline]
    fn shared_txn(&self) -> Option<&SharedTxn> {
        match &self.tx {
            ActiveTx::Txn(txn) => Some(txn),
            ActiveTx::None | ActiveTx::ReadOnlySnap { .. } | ActiveTx::Speculative(_) => None,
        }
    }

    #[inline]
    fn speculative(&self) -> Option<&SpeculativeActive> {
        match &self.tx {
            ActiveTx::Speculative(spec) => Some(spec),
            ActiveTx::None | ActiveTx::ReadOnlySnap { .. } | ActiveTx::Txn(_) => None,
        }
    }

    #[inline]
    fn speculative_mut(&mut self) -> Option<&mut SpeculativeActive> {
        match &mut self.tx {
            ActiveTx::Speculative(spec) => Some(spec),
            ActiveTx::None | ActiveTx::ReadOnlySnap { .. } | ActiveTx::Txn(_) => None,
        }
    }
}

/// Explicit durability mode for a connection's versioned switch (`no-implicit-states`):
/// distinguishes user-visible `PRAGMA synchronous = OFF` (which exposes undurable state externally
/// and must advance `unflushed_external_ts` for strict linearizability) from internal group-commit
/// `Deferred` mode (where a dedicated flusher calls `Storage::sync_through` before acknowledging
/// callers, letting concurrent `Full` readers snapshot at `durable_visible` with zero flushes).
///
/// `Async` is PostgreSQL's `synchronous_commit = off` (REL_19_0 src/backend/access/transam/xact.c,
/// `RecordTransactionCommit`): a commit is acknowledged before it is durable, as at `Off`, and the
/// group-commit flusher is asked at once to make it durable, as 19 tells its WAL writer of one
/// (`XLogSetAsyncXactLSN`), so a crash undoes at most what two flushes had yet to write.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
enum SyncMode {
    Full = 0,
    Off = 1,
    Deferred = 2,
    Async = 3,
}

impl SyncMode {
    fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Off,
            2 => Self::Deferred,
            3 => Self::Async,
            _ => Self::Full,
        }
    }

    /// Whether answers leave before the commits they show are durable, so every later reader must
    /// be shown those commits too (`unflushed_external_ts`).
    const fn answers_undurable(self) -> bool {
        match self {
            Self::Off | Self::Async => true,
            Self::Full | Self::Deferred => false,
        }
    }

    /// Whether the group-commit flusher makes its commits durable behind it, and wakes the
    /// collection of the versions they leave.
    const fn flushed_behind(self) -> bool {
        match self {
            Self::Deferred | Self::Async => true,
            Self::Full | Self::Off => false,
        }
    }

    const fn commit_durability(self) -> CommitDurability {
        match self {
            Self::Full => CommitDurability::GroupFlusher,
            Self::Deferred | Self::Async => CommitDurability::Deferred,
            Self::Off => CommitDurability::Unflushed,
        }
    }
}

impl SwitchState {
    fn mark(&self) -> Mark {
        Mark {
            made: self.made.len(),
            dropped: self.dropped.len(),
            staged_recorded_orders: self.staged_recorded_orders.len(),
        }
    }

    fn undo_to(&mut self, mark: Mark) {
        let from = mark.made.min(self.made.len());
        for tree in self.made.drain(from..) {
            self.provisional_orders.remove(&tree);
            self.local_orders.remove(&tree);
        }
        self.dropped.truncate(mark.dropped);
        let staged_from = mark
            .staged_recorded_orders
            .min(self.staged_recorded_orders.len());
        for (_, slot, _) in self.staged_recorded_orders.drain(staged_from..) {
            slot.revert_staged();
        }
    }
}

mod switch_state {
    use super::{ActiveTx, AtomicU8, Level, Mutex, Ordering, SpareTxn, SwitchState, SyncMode};

    const FAST_FLAG_IDLE_CLEAN: u8 = 1 << 0;
    const FAST_FLAG_IS_SSI: u8 = 1 << 1;
    const FAST_FLAG_PINNED_RO_SNAP: u8 = 1 << 2;
    const FAST_FLAG_SPECULATIVE: u8 = 1 << 3;

    /// Lock-free hot header mirrored from [`SwitchState`] on every lock release and co-located on
    /// [`super::Switch`]'s leading 64-byte read cache line (`no-implicit-states`,
    /// `data-structures-first`).
    #[repr(C)]
    pub(super) struct SwitchFastHeader {
        fast_flags: AtomicU8,
        pub(super) sync_mode: AtomicU8,
        default_ssi: bool,
    }

    impl SwitchFastHeader {
        pub(super) fn new(default_ssi: bool) -> Self {
            let initial = FAST_FLAG_IDLE_CLEAN | if default_ssi { FAST_FLAG_IS_SSI } else { 0 };
            Self {
                fast_flags: AtomicU8::new(initial),
                sync_mode: AtomicU8::new(SyncMode::Full as u8),
                default_ssi,
            }
        }

        #[inline]
        pub(super) fn fast_flags(&self) -> (bool, bool) {
            let bits = self.fast_flags.load(Ordering::Acquire);
            (
                bits & FAST_FLAG_IDLE_CLEAN != 0,
                bits & FAST_FLAG_IS_SSI != 0,
            )
        }

        #[inline]
        pub(super) fn is_pinned_ro_snap(&self) -> bool {
            (self.fast_flags.load(Ordering::Acquire) & FAST_FLAG_PINNED_RO_SNAP) != 0
        }

        #[inline]
        pub(super) fn is_speculative(&self) -> bool {
            (self.fast_flags.load(Ordering::Acquire) & FAST_FLAG_SPECULATIVE) != 0
        }
    }

    /// Mutex wrapper around [`SwitchState`] whose visibility forces every caller to access state
    /// through either [`SwitchStateGuard`] (which mirrors changes to [`SwitchFastHeader`]) or
    /// [`IdleCleanSpareGuard`] (which can only touch `spare_txn` while `IDLE_CLEAN` holds, making
    /// `fast_flags` drift impossible by construction).
    pub(super) struct SwitchStateMutex {
        inner: Mutex<SwitchState>,
    }

    impl SwitchStateMutex {
        pub(super) fn new() -> Self {
            Self {
                inner: Mutex::new(SwitchState::default()),
            }
        }

        #[inline]
        pub(super) fn lock<'a>(&'a self, header: &'a SwitchFastHeader) -> SwitchStateGuard<'a> {
            let guard = self.inner.lock();
            let prev_bits = header.fast_flags.load(Ordering::Relaxed);
            SwitchStateGuard {
                guard,
                fast_flags: &header.fast_flags,
                default_ssi: header.default_ssi,
                prev_bits,
            }
        }

        /// Locks [`SwitchState`] for an autocommit direct point write iff `FAST_FLAG_IDLE_CLEAN`
        /// holds. Because [`IdleCleanSpareGuard`] exposes only `spare_txn` and read-only `level`,
        /// none of the fields mirrored into `fast_flags` can change, so releasing the guard skips
        /// `publish_fast_flags` altogether.
        #[inline]
        pub(super) fn try_lock_idle_clean<'a>(
            &'a self,
            header: &SwitchFastHeader,
        ) -> Option<IdleCleanSpareGuard<'a>> {
            let guard = self.inner.lock();
            if (header.fast_flags.load(Ordering::Relaxed) & FAST_FLAG_IDLE_CLEAN) == 0 {
                return None;
            }
            Some(IdleCleanSpareGuard { guard })
        }
    }

    pub(super) struct IdleCleanSpareGuard<'a> {
        guard: parking_lot::MutexGuard<'a, SwitchState>,
    }

    impl IdleCleanSpareGuard<'_> {
        #[inline]
        pub(super) fn level(&self) -> Option<Level> {
            self.guard.level
        }

        #[inline]
        pub(super) fn spare_txn_mut(&mut self) -> &mut Option<SpareTxn> {
            &mut self.guard.spare_txn
        }
    }

    pub(super) struct SwitchStateGuard<'a> {
        guard: parking_lot::MutexGuard<'a, SwitchState>,
        fast_flags: &'a AtomicU8,
        default_ssi: bool,
        prev_bits: u8,
    }

    impl std::ops::Deref for SwitchStateGuard<'_> {
        type Target = SwitchState;
        #[inline]
        fn deref(&self) -> &Self::Target {
            &self.guard
        }
    }

    impl std::ops::DerefMut for SwitchStateGuard<'_> {
        #[inline]
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.guard
        }
    }

    impl SwitchStateGuard<'_> {
        /// Runs `f` with the state's lock released, as a release would leave it, and retaken after:
        /// how a wait for durability (an `F_FULLFSYNC`) runs without holding the connection's state.
        pub(super) fn unlocked<R>(&mut self, f: impl FnOnce() -> R) -> R {
            self.publish_fast_flags();
            let res = parking_lot::MutexGuard::unlocked(&mut self.guard, f);
            self.prev_bits = self.fast_flags.load(Ordering::Relaxed);
            res
        }

        /// Whether the connection's transactions run under SSI: its isolation level, or the
        /// database's default when none was set.
        #[inline]
        pub(super) fn is_ssi(&self) -> bool {
            self.guard
                .level
                .map_or(self.default_ssi, |lvl| lvl == Level::Serializable)
        }

        #[inline]
        fn publish_fast_flags(&mut self) {
            let state = &*self.guard;
            let pinned_ro = matches!(
                state.tx,
                ActiveTx::ReadOnlySnap { pin, .. } if pin.is_pinned_closure()
            );
            let speculative = matches!(state.tx, ActiveTx::Speculative(_));
            let idle_clean = matches!(state.tx, ActiveTx::None)
                && state.failed.is_none()
                && !state.validate_fully
                && state.statements.is_empty()
                && state.named.is_empty()
                && state.made.is_empty()
                && state.dropped.is_empty()
                && state.undone.is_empty()
                && state.provisional_orders.is_empty()
                && state.staged_recorded_orders.is_empty()
                && state.general_write_trees.is_empty()
                && state.unpinned_write_shard.is_none();
            let bits = (if idle_clean { FAST_FLAG_IDLE_CLEAN } else { 0 })
                | (if self.is_ssi() { FAST_FLAG_IS_SSI } else { 0 })
                | (if pinned_ro {
                    FAST_FLAG_PINNED_RO_SNAP
                } else {
                    0
                })
                | (if speculative {
                    FAST_FLAG_SPECULATIVE
                } else {
                    0
                });
            if bits != self.prev_bits {
                self.fast_flags.store(bits, Ordering::Release);
                self.prev_bits = bits;
            }
        }
    }

    impl Drop for SwitchStateGuard<'_> {
        #[inline]
        fn drop(&mut self) {
            self.publish_fast_flags();
        }
    }
}

use switch_state::{IdleCleanSpareGuard, SwitchFastHeader, SwitchStateGuard, SwitchStateMutex};

/// One connection's side of the switch: the storage, its cached generation handle, and the
/// transaction its cursors share.
#[repr(C, align(64))]
pub struct Switch {
    /// Line 0 (bytes 0..64): hot per-connection read fields grouped onto ONE 64-byte cache line
    /// (x86_64 and arm64 alike), isolated from write atomics and the multi-KiB `Descender`.
    storage: Arc<Storage>,
    /// Per-connection cached [`Generation`] swapped via non-blocking `try_write()` in
    /// [`Switch::refresh_slow`] (zero TLS debt traffic, zero `Arc::clone` refcount bouncing, and
    /// zero idle-statement generation pinning; `no-shared-writes`).
    gen: RwLock<Arc<Generation>>,
    /// Generation ID for which this connection last loaded `sqlite_schema`, so even an equal
    /// `schema_cookie` across [`Storage::install_snapshot`] forces a clean schema reload.
    schema_gen_synced: AtomicU64,
    /// Newest commit a reply or error frame from this connection depends on, monotonic (`0` if
    /// none): [`Switch::last_dependency_ts`]. Always `>= owes` because every commit records
    /// `depend_on(ts)` before raising `owes`.
    last_dependency_ts: AtomicU64,
    /// Monotonic floor of published timestamps observed by [`Switch::await_published`] when a
    /// pager schema cookie changed (`0` = no schema reparse yet). Kept monotonically so subsequent
    /// transactions never snapshot below the parsed schema until durability reaches it.
    reparse_at: AtomicU64,
    /// Snapshot of this connection's most recent read (`0` if none): [`Switch::last_read_snapshot_ts`].
    last_read_snapshot_ts: AtomicU64,
    /// Packed `fast_flags` + `sync_mode` + `default_ssi` sitting at bytes 56..64 of Line 0.
    fast_header: SwitchFastHeader,
    /// Line 1 (bytes 64..128): hot per-connection write atomics packed adjacently beside Line 0 so
    /// autocommit point writes touch sequential L1 lines instead of jumping across `SwitchState`.
    /// Cached generation ID currently bound to `self.gen` (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md`
    /// §1.4): compared against `storage.storage_gen` in ONE `Acquire` load on slow/write paths.
    db_gen: AtomicU64,
    /// Highest commit timestamp made here while not in `SyncMode::Full` (`0` = owes nothing): what
    /// [`Switch::sync`] ensures is durable on `DETACH`, `close()`, or `Drop`.
    owes: AtomicU64,
    /// Commit timestamp of this connection's most recent committed versioned transaction (`0` if none).
    last_commit_ts: AtomicU64,
    /// Active [`ReadBurstGuard`] count pinning `self.gen` (prevents mid-burst generation swaps).
    active_bursts: AtomicUsize,
    /// Per-connection `WorkerSlot` hint keeping consecutive read-only autocommit snapshots on the
    /// same L1-resident cache line without bouncing `WorkerTable::acquire_hint` (`no-shared-writes`).
    last_snap_slot: AtomicUsize,
    /// `Storage::schema_cookie_gen` captured right before this connection opened a slow-path pager
    /// read transaction (`u64::MAX` = none pending).
    last_pager_cookie_gen: AtomicU64,
    /// Published timestamp sampled by [`Switch::pager_read_begins`] (`u64::MAX` = none yet),
    /// stored atomically so `op_transaction` avoids locking `SwitchState` on every write.
    header_at: AtomicU64,
    /// Line 1/2 boundary: the lock word at byte 120 (Line 1); the [`SwitchState`] it guards
    /// begins at byte 128 (Line 2), its fields in the order Rust's default layout gives them.
    state: SwitchStateMutex,
    /// Warmed per-connection transaction scratch bundle (`TxnArena` + `CreditLease`) recycled
    /// across consecutive transactions to eliminate steady-state slab/lease reallocations.
    scratch: Mutex<Option<TxnScratch>>,
    d: Mutex<Descender>,
}

impl Drop for Switch {
    fn drop(&mut self) {
        // AC-NS.2.1: a transaction still open here rolls back, so its versions, its count among
        // each tree's writers, and the waits on it end with it.
        if self.is_speculative() {
            let _ = self.abort_speculative(0);
        } else if !self.is_idle_clean() {
            if let Err(error) = self.finish(true) {
                tracing::error!(target: "amphora.versioned", event = "rollback_failed", %error);
            }
        }
        let gen = self.current_gen();
        let db = &gen.db;
        if SyncMode::from_u8(
            self.fast_header
                .sync_mode
                .swap(SyncMode::Full as u8, Ordering::AcqRel),
        )
        .flushed_behind()
        {
            db.v.clock.leave_deferred_writer();
            db.wake_background_collect_if_due();
        }
        let (tx, pinned, unpinned_shard) = {
            let mut state = self.lock_state();
            (
                std::mem::replace(&mut state.tx, ActiveTx::None),
                std::mem::take(&mut state.general_write_trees),
                state.unpinned_write_shard.take(),
            )
        };
        self.storage.release_write_pins(&pinned, unpinned_shard);
        match tx {
            ActiveTx::ReadOnlySnap { pin, .. } => match pin {
                ReadOnlySnapPin::Autocommit { slot, .. }
                | ReadOnlySnapPin::PinnedClosure { slot } => {
                    db.v.clock.close_snapshot_slot(slot);
                }
                ReadOnlySnapPin::BorrowedClosure => {}
            },
            ActiveTx::Speculative(mut spec) => {
                let _ = spec.overlay.lock().take();
                spec.close_snapshot(db);
            }
            ActiveTx::None | ActiveTx::Txn(_) => {}
        }
    }
}

/// How many trees the transaction had made and dropped when a savepoint was taken: rolling back
/// to it undoes the DDL after it too.
#[derive(Clone, Copy)]
struct Mark {
    made: usize,
    dropped: usize,
    staged_recorded_orders: usize,
}

/// Parameters for [`Switch::read_point_under_escrow`].
struct EscrowPointRead<'a> {
    table_tree: u64,
    read_tree: &'a super::version::EscrowReadTree,
    key: i64,
    max_col_prefix: Option<u32>,
    snap: &'a Snapshot,
    txn: Option<(&'a SharedTxn, u64)>,
    is_postgres: bool,
}

impl Switch {
    #[inline]
    fn lock_state(&self) -> SwitchStateGuard<'_> {
        self.state.lock(&self.fast_header)
    }

    /// Lock-free check that this switch has no active transaction, failure state, savepoints, or
    /// staged DDL (`FAST_FLAG_IDLE_CLEAN`).
    #[inline]
    #[must_use]
    pub(crate) fn is_idle_clean(&self) -> bool {
        self.fast_header.fast_flags().0
    }

    pub fn new(storage: Arc<Storage>) -> Self {
        let initial_gen_id = storage.storage_gen();
        Self::new_with_schema_gen(storage, initial_gen_id)
    }

    /// Creates a [`Switch`] whose initial schema synchronization generation matches the shared
    /// `Database::schema`'s `schema_gen`, so a brand-new connection opened after
    /// [`Storage::install_snapshot`] sees `schema_gen_stale() == true` and reloads `sqlite_schema`.
    pub(crate) fn new_with_schema_gen(storage: Arc<Storage>, schema_gen: u64) -> Self {
        let initial_gen = storage.current_generation();
        let initial_gen_id = initial_gen.gen_id;
        let default_ssi = initial_gen.db.v.validation() == Validation::Ssi;
        Self {
            db_gen: AtomicU64::new(initial_gen_id),
            schema_gen_synced: AtomicU64::new(schema_gen),
            active_bursts: AtomicUsize::new(0),
            gen: RwLock::new(initial_gen),
            storage,
            fast_header: SwitchFastHeader::new(default_ssi),
            state: SwitchStateMutex::new(),
            d: Mutex::new(Descender::new()),
            scratch: Mutex::new(None),
            owes: AtomicU64::new(0),
            reparse_at: AtomicU64::new(0),
            last_snap_slot: AtomicUsize::new(usize::MAX),
            last_pager_cookie_gen: AtomicU64::new(u64::MAX),
            header_at: AtomicU64::new(u64::MAX),
            last_commit_ts: AtomicU64::new(0),
            last_read_snapshot_ts: AtomicU64::new(0),
            last_dependency_ts: AtomicU64::new(0),
        }
    }

    /// Creates a [`Switch`] pinned directly to an already-pinned wait-free read-only
    /// `(Generation, Snapshot)` borrowed from another [`Switch`]'s live [`ReadOnlySnapGuard`].
    ///
    /// Starts with `is_read_only_snap_pinned() == true` and `schema_gen_stale() == true`, and
    /// never closes the borrowed snapshot slot on drop.
    pub(crate) fn new_borrowed_read_only_snap(
        storage: Arc<Storage>,
        gen: Arc<Generation>,
        snap: Snapshot,
    ) -> Self {
        let gen_id = gen.gen_id;
        let default_ssi = gen.db.v.validation() == Validation::Ssi;
        let switch = Self {
            db_gen: AtomicU64::new(gen_id),
            schema_gen_synced: AtomicU64::new(u64::MAX),
            active_bursts: AtomicUsize::new(0),
            gen: RwLock::new(gen),
            storage,
            fast_header: SwitchFastHeader::new(default_ssi),
            state: SwitchStateMutex::new(),
            d: Mutex::new(Descender::new()),
            scratch: Mutex::new(None),
            owes: AtomicU64::new(0),
            reparse_at: AtomicU64::new(0),
            last_snap_slot: AtomicUsize::new(usize::MAX),
            last_pager_cookie_gen: AtomicU64::new(u64::MAX),
            header_at: AtomicU64::new(u64::MAX),
            last_commit_ts: AtomicU64::new(0),
            last_read_snapshot_ts: AtomicU64::new(0),
            last_dependency_ts: AtomicU64::new(0),
        };
        {
            let mut state = switch.lock_state();
            state.tx = ActiveTx::ReadOnlySnap {
                snap,
                pin: ReadOnlySnapPin::BorrowedClosure,
            };
        }
        switch.read_at(snap.start);
        switch
    }

    /// Returns the exact `(Generation, Snapshot)` pinned by an active closure-pinned read-only
    /// snapshot, or `None` if no closure-pinned snapshot is active.
    pub(crate) fn pinned_read_only_gen_snap(&self) -> Option<(Arc<Generation>, Snapshot)> {
        let state = self.lock_state();
        let snap = match state.tx {
            ActiveTx::ReadOnlySnap { snap, pin } if pin.is_pinned_closure() => snap,
            _ => return None,
        };
        Some((Arc::clone(&self.gen.read()), snap))
    }

    /// Generation ID currently cached by this connection.
    #[inline]
    #[must_use]
    pub fn db_gen(&self) -> u64 {
        self.db_gen.load(Ordering::Acquire)
    }

    /// Returns a cloned strong handle to this connection's currently pinned [`Generation`].
    #[inline]
    pub(crate) fn pinned_generation(&self) -> Arc<Generation> {
        Arc::clone(&self.gen.read())
    }

    /// Whether `tree` has active or quiesced escrow entries on this connection's pinned generation.
    #[inline]
    pub(crate) fn tree_has_escrow(&self, tree: u64) -> bool {
        self.db().v.tree_has_escrow(tree)
    }

    /// Refreshes this connection's cached [`Generation`] when [`Storage::storage_gen`] has
    /// advanced and this connection is idle (steady state: ONE `Acquire` load, zero locks, zero
    /// `Arc::clone` — `RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.4).
    #[inline]
    pub fn refresh_if_needed(&self) -> bool {
        let target = self.storage.read_hot.storage_gen.load(Ordering::Acquire);
        if target == self.db_gen.load(Ordering::Relaxed) {
            return false;
        }
        self.refresh_slow()
    }

    #[cold]
    #[inline(never)]
    fn refresh_slow(&self) -> bool {
        if !self.is_idle_clean() || self.active_bursts.load(Ordering::Acquire) != 0 {
            return false;
        }
        let old_gen = {
            let mut state = self.lock_state();
            if !matches!(state.tx, ActiveTx::None)
                || self.active_bursts.load(Ordering::Acquire) != 0
            {
                return false;
            }
            let Some(mut gen_slot) = self.gen.try_write() else {
                return false;
            };
            let new_gen = self.storage.current_generation();
            let new_gen_id = new_gen.gen_id;
            if new_gen_id == self.db_gen.load(Ordering::Acquire) {
                return false;
            }
            let mode = self.sync_mode();
            let new_db_deferred = mode.flushed_behind().then(|| Arc::clone(&new_gen.db));
            let old_gen = std::mem::replace(&mut *gen_slot, new_gen);
            if let Some(new_db) = new_db_deferred {
                old_gen.db.v.clock.leave_deferred_writer();
                old_gen.db.wake_background_collect_if_due();
                new_db.v.clock.enter_deferred_writer();
            }
            state.spare_txn = None;
            state.local_orders.clear();
            state.local_orders_epoch = 0;
            *self.scratch.lock() = None;
            *self.d.lock() = Descender::new();
            self.last_snap_slot.store(usize::MAX, Ordering::Relaxed);
            self.last_pager_cookie_gen
                .store(u64::MAX, Ordering::Relaxed);
            self.header_at.store(u64::MAX, Ordering::Relaxed);
            self.owes.store(0, Ordering::Release);
            self.reparse_at.store(0, Ordering::Release);
            self.last_commit_ts.store(0, Ordering::Release);
            self.last_read_snapshot_ts.store(0, Ordering::Release);
            self.last_dependency_ts.store(0, Ordering::Release);
            self.db_gen.store(new_gen_id, Ordering::Release);
            drop(gen_slot);
            old_gen
        };
        // Drop the retired generation strictly outside `self.gen` and `self.state` locks so
        // `Generation::drop` / `RetiredGenCleanup` never executes while holding a connection lock.
        drop(old_gen);
        true
    }

    /// True iff this connection's schema was loaded on the current generation AND no schema write
    /// is in flight AND the committed schema cookie equals `expected`.
    #[inline]
    pub(crate) fn schema_cookie_matches(&self, expected: u32) -> bool {
        self.refresh_if_needed();
        self.schema_cookie_matches_pinned(expected)
    }

    /// [`Self::schema_cookie_matches`] without re-running [`Self::refresh_if_needed`] (used after
    /// the caller has already refreshed and pinned a [`Generation`] guard).
    #[inline]
    fn schema_cookie_matches_pinned(&self, expected: u32) -> bool {
        if self.schema_gen_stale() {
            return false;
        }
        self.storage.schema_cookie_matches(expected)
    }

    /// [`Self::schema_cookie_matches_pinned`] against an already-borrowed `gen.gen_id` (avoids
    /// re-loading `self.db_gen` while the caller holds `self.gen.read()`).
    #[inline]
    fn schema_cookie_matches_on_gen(&self, gen_id: u64, expected: u32) -> bool {
        if self.schema_gen_synced.load(Ordering::Acquire) != gen_id {
            return false;
        }
        self.storage.schema_cookie_matches(expected)
    }

    /// True iff [`Storage::install_snapshot`] published a newer generation than the one this
    /// connection last loaded `sqlite_schema` from (even when `schema_cookie` is unchanged).
    #[inline]
    pub(crate) fn schema_gen_stale(&self) -> bool {
        self.schema_gen_synced.load(Ordering::Acquire) != self.db_gen.load(Ordering::Acquire)
    }

    /// Marks this connection's in-memory schema as synchronized with its currently cached
    /// generation (`Connection::load_versioned_schema`).
    #[inline]
    pub(crate) fn mark_schema_gen_synced(&self) {
        self.schema_gen_synced
            .store(self.db_gen.load(Ordering::Acquire), Ordering::Release);
    }

    /// Marks this connection's in-memory schema as synchronized with an exact generation `gen_id`.
    #[inline]
    pub(crate) fn mark_schema_gen_synced_to(&self, gen_id: u64) {
        self.schema_gen_synced.store(gen_id, Ordering::Release);
    }

    /// Marks this connection's in-memory schema as stale so the next prepare/step forces a reload.
    #[inline]
    pub(crate) fn mark_schema_gen_stale(&self) {
        self.schema_gen_synced.store(u64::MAX, Ordering::Release);
    }

    /// True iff this connection is currently capturing a speculative transaction into a
    /// [`VersionedOverlay`] without mutating live [`super::version::Versioned`].
    #[inline]
    #[must_use]
    pub fn is_speculative(&self) -> bool {
        self.fast_header.is_speculative()
    }

    /// Generation-bound commit fence of this connection's most recent committed write (`ts == 0`
    /// if none on the active generation).
    #[inline]
    #[must_use]
    pub fn last_commit_fence(&self) -> DurableFence {
        let gen_id = self.db_gen.load(Ordering::Acquire);
        let ts = self.last_commit_ts.load(Ordering::Acquire);
        DurableFence::new(gen_id, ts)
    }

    /// Generation-bound snapshot fence of this connection's most recent read (`ts == 0` if none
    /// on the active generation).
    #[inline]
    #[must_use]
    pub fn last_read_snapshot_fence(&self) -> DurableFence {
        let gen_id = self.db_gen.load(Ordering::Acquire);
        let ts = self.last_read_snapshot_ts.load(Ordering::Acquire);
        DurableFence::new(gen_id, ts)
    }

    /// Generation-bound newest commit any reply or error frame on this connection depends on.
    #[inline]
    #[must_use]
    pub fn last_dependency_fence(&self) -> DurableFence {
        let gen_id = self.db_gen.load(Ordering::Acquire);
        let ts = self.last_dependency_ts.load(Ordering::Acquire);
        DurableFence::new(gen_id, ts)
    }

    /// Begins a non-publishing speculative execution transaction layered over the current snapshot
    /// (and optional frozen `parent` overlay), charging all buffered writes/reads against
    /// [`Storage::memory_source`] (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2).
    pub fn begin_speculative(
        &self,
        parent: Option<Arc<VersionedOverlay>>,
        initial_pg_next_oid: u32,
    ) -> Result<SharedSpeculative> {
        self.open_speculative(parent, initial_pg_next_oid, None)?
            .ok_or_else(|| {
                LimboError::InternalError(
                    "versioned storage: an unpinned speculative capture found no snapshot".into(),
                )
            })
    }

    /// [`Switch::begin_speculative`] over the commits published through `ts` on generation
    /// `gen_id`, a point the caller already holds (a replica's published read point), however far
    /// newer commits have gone past it. `None` when the generation is no longer `gen_id`, `ts`
    /// can't be pinned, or the schema changed after `ts`: what the caller holds is out of date,
    /// and it reads its point again.
    pub fn begin_speculative_at(
        &self,
        parent: Option<Arc<VersionedOverlay>>,
        initial_pg_next_oid: u32,
        gen_id: u64,
        ts: Ts,
    ) -> Result<Option<SharedSpeculative>> {
        self.open_speculative(parent, initial_pg_next_oid, Some((gen_id, ts)))
    }

    fn open_speculative(
        &self,
        parent: Option<Arc<VersionedOverlay>>,
        initial_pg_next_oid: u32,
        at: Option<(u64, Ts)>,
    ) -> Result<Option<SharedSpeculative>> {
        self.refresh_if_needed();
        let mut state = self.lock_state();
        if !matches!(state.tx, ActiveTx::None) {
            return Err(LimboError::TxError(
                "versioned storage: cannot begin speculative capture while another transaction is active".into(),
            ));
        }
        if let Some(error) = state.failed.take() {
            return Err(error);
        }
        let gen = self.current_gen();
        let gen_id = gen.gen_id;
        let (snap, pin) = match at {
            None => (gen.db.snapshot()?, None),
            Some((held_gen, _)) if held_gen != gen_id => return Ok(None),
            Some((_, ts)) => {
                let Some(pin) = gen.db.v.clock.snapshot_at(ts)? else {
                    return Ok(None);
                };
                let snap = pin.snapshot();
                if gen.db.header_at(snap.start).schema_cookie != gen.db.schema_cookie() {
                    drop(pin);
                    return Ok(None);
                }
                (snap, Some(pin))
            }
        };
        let base_header = gen.db.header_at(snap.start);
        let live_slots =
            u64::try_from(gen.db.v.root_slots()).map_err(|_| LimboError::IntegerOverflow)?;
        let mut overlay = VersionedOverlay::new(
            self.storage.memory_source(),
            parent,
            snap.start,
            gen_id,
            base_header,
            live_slots,
        );
        overlay.record_spent_pg_next_oid(initial_pg_next_oid);
        let root_savepoint = overlay.savepoint();
        let shared: SharedSpeculative = Arc::new(Mutex::new(Some(overlay)));
        state.tx = ActiveTx::Speculative(Box::new(SpeculativeActive {
            snap,
            pin,
            overlay: Arc::clone(&shared),
            root_savepoint,
            statements: Vec::new(),
            named: Vec::new(),
            initial_pg_next_oid,
            verdict_validated: false,
        }));
        Ok(Some(shared))
    }

    /// Runs the engine's non-publishing commit-verdict checks (poisoned transaction, abandoned
    /// unfinished write statements, deferred FK constraints) against the active speculative
    /// capture without publishing anything to live [`super::version::Versioned`] (`§1.2`).
    pub fn validate_commit_verdict(&self, conn: &crate::Connection) -> Result<()> {
        if !self.is_speculative() {
            return Err(LimboError::TxError(
                "versioned storage: no active speculative transaction".into(),
            ));
        }
        crate::vdbe::execute::validate_commit_verdict_on_conn(conn)?;
        let mut state = self.lock_state();
        if let Some(spec) = state.speculative_mut() {
            spec.verdict_validated = true;
            Ok(())
        } else {
            Err(LimboError::TxError(
                "versioned storage: no active speculative transaction".into(),
            ))
        }
    }

    /// Validates commit verdict and freezes the active speculative capture into a proposable
    /// [`ResolvedCommit`] (including chainable frozen `Arc<VersionedOverlay>`) without mutating
    /// live [`super::version::Versioned`] (`§1.2`).
    pub fn finish_speculative(
        &self,
        conn: &crate::Connection,
        dialect_next_oid: u32,
    ) -> Result<ResolvedCommit> {
        self.validate_commit_verdict(conn)?;
        let (mut spec, pinned_write_trees, unpinned_shard) = {
            let mut state = self.lock_state();
            if !matches!(state.tx, ActiveTx::Speculative(_)) {
                return Err(LimboError::TxError(
                    "versioned storage: no active speculative transaction".into(),
                ));
            }
            let prev = std::mem::replace(&mut state.tx, ActiveTx::None);
            let made = std::mem::take(&mut state.made);
            for tree in &made {
                state.local_orders.remove(tree);
            }
            state.dropped.clear();
            state.undone.clear();
            state.provisional_orders.clear();
            for (_, slot, _) in state.staged_recorded_orders.drain(..) {
                slot.revert_staged();
            }
            state.statements.clear();
            state.named.clear();
            let pinned = std::mem::take(&mut state.general_write_trees);
            let unpinned = state.unpinned_write_shard.take();
            match prev {
                ActiveTx::Speculative(spec) => (spec, pinned, unpinned),
                _ => {
                    return Err(LimboError::TxError(
                        "versioned storage: no active speculative transaction".into(),
                    ))
                }
            }
        };
        self.storage
            .release_write_pins(&pinned_write_trees, unpinned_shard);
        spec.close_snapshot(&self.db());
        let mut overlay = spec.overlay.lock().take().ok_or_else(|| {
            LimboError::TxError("versioned storage: speculative overlay already consumed".into())
        })?;
        overlay.record_spent_pg_next_oid(dialect_next_oid);
        Ok(overlay.into_resolved_commit())
    }

    /// Aborts the active speculative capture, freeing 100% of overlay-charged memory, suppressing
    /// any local redo `advance_pg_next_oid` write, and returning the highest `spent_pg_next_oid`
    /// observed (`§1.2`).
    pub fn abort_speculative(&self, dialect_next_oid: u32) -> Result<u32> {
        let (mut spec, pinned_write_trees, unpinned_shard) = {
            let mut state = self.lock_state();
            if !matches!(state.tx, ActiveTx::Speculative(_)) {
                return Err(LimboError::TxError(
                    "versioned storage: no active speculative transaction".into(),
                ));
            }
            let prev = std::mem::replace(&mut state.tx, ActiveTx::None);
            let made = std::mem::take(&mut state.made);
            for tree in &made {
                state.local_orders.remove(tree);
            }
            state.dropped.clear();
            state.undone.clear();
            state.provisional_orders.clear();
            for (_, slot, _) in state.staged_recorded_orders.drain(..) {
                slot.revert_staged();
            }
            state.statements.clear();
            state.named.clear();
            let pinned = std::mem::take(&mut state.general_write_trees);
            let unpinned = state.unpinned_write_shard.take();
            match prev {
                ActiveTx::Speculative(spec) => (spec, pinned, unpinned),
                _ => {
                    return Err(LimboError::TxError(
                        "versioned storage: no active speculative transaction".into(),
                    ))
                }
            }
        };
        self.storage
            .release_write_pins(&pinned_write_trees, unpinned_shard);
        spec.close_snapshot(&self.db());
        let overlay = spec.overlay.lock().take();
        let spent = overlay
            .as_ref()
            .map_or(
                spec.initial_pg_next_oid,
                VersionedOverlay::spent_pg_next_oid,
            )
            .max(dialect_next_oid);
        drop(overlay);
        Ok(spent)
    }

    /// Stages a commutative delta update as an [`EscrowSpec`] (or demotes to a plain `Put` if
    /// ineligible or previously read) inside the active speculative capture (`§1.2`).
    pub fn record_speculative_escrow(
        &self,
        spec: EscrowSpec,
        resolved_record: Vec<u8>,
        eligibility: EscrowEligibility,
    ) -> Result<bool> {
        let overlay_arc = {
            let state = self.lock_state();
            state
                .speculative()
                .map(|s| Arc::clone(&s.overlay))
                .ok_or_else(|| {
                    LimboError::TxError(
                        "versioned storage: no active speculative transaction".into(),
                    )
                })?
        };
        let mut guard = overlay_arc.lock();
        let overlay = guard.as_mut().ok_or_else(|| {
            LimboError::TxError("versioned storage: speculative overlay already consumed".into())
        })?;
        overlay.put_escrow_or_demote(spec, resolved_record, eligibility)
    }

    /// Guard borrowing this switch's cached [`Generation`] with zero TLS debt and zero
    /// `Arc::clone` refcount bouncing.
    #[inline]
    fn current_gen(&self) -> crate::sync::RwLockReadGuard<'_, Arc<Generation>> {
        self.gen.read()
    }

    /// Borrows this switch's cached [`Generation`] after checking whether [`Storage::storage_gen`]
    /// has advanced in one `Acquire` load against `gen.gen_id`, avoiding the redundant `db_gen`
    /// check of [`Self::refresh_if_needed`] followed by [`Self::current_gen`].
    #[inline]
    fn current_gen_fresh(&self) -> crate::sync::RwLockReadGuard<'_, Arc<Generation>> {
        let gen = self.gen.read();
        if self.storage.read_hot.storage_gen.load(Ordering::Acquire) == gen.gen_id {
            return gen;
        }
        drop(gen);
        self.refresh_and_current_gen_slow()
    }

    #[cold]
    #[inline(never)]
    fn refresh_and_current_gen_slow(&self) -> crate::sync::RwLockReadGuard<'_, Arc<Generation>> {
        self.refresh_slow();
        self.gen.read()
    }

    /// Commit timestamp assigned to this connection's most recent committed write transaction.
    #[inline]
    pub fn last_commit_ts(&self) -> Ts {
        self.last_commit_ts.load(Ordering::Acquire)
    }

    /// The snapshot this connection's most recent read read at: a statement's or transaction's,
    /// a column copy's, a fast point read's or a read burst's (`0` if none).
    #[inline]
    pub fn last_read_snapshot_ts(&self) -> Ts {
        self.last_read_snapshot_ts.load(Ordering::Acquire)
    }

    /// The newest commit any reply or error frame this connection has produced depends on
    /// (T-T1.3.1): a wire layer sends nothing read, acknowledged or refused here until
    /// `durable_published` reaches it, so no answer or refusal ever names a commit a crash could
    /// undo. Monotonic, so a caller compares it against `durable_published` in O(1) with no lock;
    /// `0` when nothing has depended on a commit.
    #[inline]
    pub fn last_dependency_ts(&self) -> Ts {
        self.last_dependency_ts.load(Ordering::Acquire)
    }

    #[inline]
    fn depend_on(&self, ts: Ts) {
        self.last_dependency_ts.fetch_max(ts, Ordering::AcqRel);
    }

    /// A commit at `ts` made here under `mode`: its acknowledgement depends on it, and the
    /// connection owes its durability until a flush covers it. At `Async` the acknowledgement
    /// leaves first and the flusher owes it instead ([`VDatabase::flush_behind`], out of line so
    /// the commits that wait carry none of it).
    #[inline]
    fn committed_on(&self, db: &Arc<VDatabase>, mode: SyncMode, ts: Ts) {
        self.last_commit_ts.store(ts, Ordering::Release);
        if mode == SyncMode::Async {
            db.flush_behind(ts);
            return;
        }
        self.depend_on(ts);
        self.owes.fetch_max(ts, Ordering::Release);
    }

    /// What is answered here under `mode` shows commits up to `ts`, some not yet durable: it depends
    /// on them, or, at `Async`, it leaves before they are durable and every later reader is shown
    /// them.
    #[inline]
    fn show_undurable_on(&self, db: &VDatabase, mode: SyncMode, ts: Ts) {
        if mode == SyncMode::Async {
            db.record_unflushed_external(ts);
        } else {
            self.depend_on(ts);
        }
    }

    /// Records a durable read snapshot `start` (`start <= db.durable_published()` by construction on
    /// every [`VDatabase`]), skipping the redundant `durable_published()` load.
    #[inline(always)]
    fn record_durable_read_at(&self, start: Ts) {
        if self.last_read_snapshot_ts.load(Ordering::Acquire) < start {
            self.last_read_snapshot_ts
                .fetch_max(start, Ordering::AcqRel);
        }
    }

    /// A read under `mode` at snapshot `start` on a specific pinned `db`: what it answers may show
    /// any commit up to `start`, so it depends on `start` while that is past
    /// `db.durable_published()`.
    #[inline]
    fn read_at_on(&self, db: &VDatabase, mode: SyncMode, start: Ts) {
        // Only this method writes the field, and only upward: a read at a snapshot no newer than
        // the last one's leaves it as it is, without the read-modify-write.
        self.record_durable_read_at(start);
        if start > db.durable_published() {
            self.show_undurable_on(db, mode, start);
        }
    }

    /// A read at snapshot `start`: what it answers may show any commit up to `start`, so it
    /// depends on `start` while that is past `durable_published`.
    #[inline]
    pub(crate) fn read_at(&self, start: Ts) {
        let gen = self.gen.read();
        self.read_at_on(&gen.db, self.sync_mode(), start);
    }

    #[inline]
    fn settle_external_read_on(&self, gen: &Generation, start: Ts) -> Result<()> {
        let db = &gen.db;
        let mode = self.sync_mode();
        if mode == SyncMode::Off {
            db.record_unflushed_external(start);
        }
        self.settle_read_ts_on(gen, start)?;
        self.read_at_on(db, mode, start);
        Ok(())
    }

    /// A read at snapshot `start` outside the connection's transaction (a blob handle whose
    /// transaction ended, `PRAGMA integrity_check`), held to what a statement's own read is: at
    /// `FULL` it returns once `start` is durable, and at `OFF` the commits it may show are owed
    /// to the next `FULL` reader (T-T1.3.1).
    pub(crate) fn settle_external_read(&self, start: Ts) -> Result<()> {
        let gen = self.current_gen();
        self.settle_external_read_on(&gen, start)
    }

    /// A refusal returned outside the connection's transaction (a blob handle expired by another
    /// connection's write), bounded by the newest commit made, as [`Switch::refused`] bounds one,
    /// and settled as [`Switch::settle_external_read`] settles a read.
    pub(crate) fn settle_external_refusal(&self) -> Result<()> {
        let gen = self.current_gen();
        let db = &gen.db;
        let newest = db.newest();
        let mode = self.sync_mode();
        if mode == SyncMode::Off {
            db.record_unflushed_external(newest);
        }
        self.settle_read_ts_on(&gen, newest)?;
        if newest > db.durable_published() {
            self.show_undurable_on(db, mode, newest);
        }
        Ok(())
    }

    /// A refusal returned here (a serialization failure, a failed commit, a statement or
    /// transaction rolled back after a write conflict or a constraint's refusal) may name a commit
    /// newer than the transaction's snapshot, which the switch is not told: it depends on the
    /// newest published commit, which bounds it, while that is past `durable_published`. When
    /// `newest_committed` is already published (`<= published()`), the lock-free fast path records
    /// it directly; only in the brief in-flight publish window (or after a failed status write
    /// where `committed_floor` moved ahead of `visible`) does it fall back to `db.newest()`.
    #[inline]
    fn refused_on(&self, db: &VDatabase) {
        let nc = db.v.clock.newest_committed();
        let durable = db.durable_published();
        if nc <= durable {
            return;
        }
        if nc <= db.v.clock.published() {
            self.show_undurable_on(db, self.sync_mode(), nc);
            return;
        }
        let newest = db.newest();
        if newest > db.durable_published() {
            self.show_undurable_on(db, self.sync_mode(), newest);
        }
    }

    #[inline]
    pub(crate) fn refused(&self) {
        let gen = self.gen.read();
        self.refused_on(&gen.db);
    }

    /// Underlying versioned durable database shared by this connection's cached generation.
    #[inline]
    pub(crate) fn db(&self) -> SwitchDbGuard<'_> {
        SwitchDbGuard(self.gen.read())
    }

    #[inline]
    pub(crate) fn take_pager_cookie_gen(&self) -> Option<u64> {
        let g = self.last_pager_cookie_gen.swap(u64::MAX, Ordering::Relaxed);
        if g != u64::MAX {
            Some(g)
        } else {
            None
        }
    }

    #[inline]
    fn sync_mode(&self) -> SyncMode {
        SyncMode::from_u8(self.fast_header.sync_mode.load(Ordering::Acquire))
    }

    fn set_sync_mode(&self, mode: SyncMode) {
        let prev = SyncMode::from_u8(
            self.fast_header
                .sync_mode
                .swap(mode as u8, Ordering::AcqRel),
        );
        match (prev.flushed_behind(), mode.flushed_behind()) {
            (false, true) => self.db().v.clock.enter_deferred_writer(),
            (true, false) => self.db().v.clock.leave_deferred_writer(),
            _ => {}
        }
    }

    /// Makes the ends of the connection's transactions durable before they return, or not (the
    /// connection's `PRAGMA synchronous = OFF`): at OFF, versioned storage buffers redo records in
    /// process memory, marks them externally visible in `unflushed_external_ts` so later `FULL`
    /// connections preserve strict serializability, and flushes them on the next durable commit or
    /// read, checkpoint, `DETACH`, `close()`, or `Drop`.
    pub fn set_durable(&self, durable: bool) {
        let mode = if durable {
            SyncMode::Full
        } else {
            SyncMode::Off
        };
        self.set_sync_mode(mode);
    }

    /// Enables or disables internal deferred group-commit mode (used by `Store` / `Db` and
    /// `MultiWriterVersioned`, where a dedicated flusher calls [`Storage::sync_through`] before
    /// acknowledging external callers). Unlike `PRAGMA synchronous = OFF`, commits made in
    /// deferred mode are not externally acknowledged yet and therefore do not force concurrent
    /// `FULL` readers to flush.
    pub fn set_deferred_sync(&self, deferred: bool) {
        let mode = if deferred {
            SyncMode::Deferred
        } else {
            SyncMode::Full
        };
        self.set_sync_mode(mode);
    }

    /// Whether a non-statement-snapshot opening must take every commit published now rather than
    /// `durable_ts`: any write, any mode outside `FULL` (`Deferred` or `OFF`), or a read with an
    /// undurable floor (T-T1.3.1).
    #[inline]
    fn needs_latest_snapshot_on(
        &self,
        db: &VDatabase,
        mode: SyncMode,
        durable_ts: Ts,
        for_write: bool,
    ) -> bool {
        for_write || mode != SyncMode::Full || self.has_undurable_read_floor_on(db, durable_ts)
    }

    /// Whether an explicit `READ COMMITTED` / `READ UNCOMMITTED` statement-snapshot opening or
    /// renewal must take every commit published now rather than `durable_ts`: at `OFF` or `Async`,
    /// or when an undurable read floor holds. Clean statement-snapshot openings at `FULL` or
    /// `Deferred` read `durable_ts` so their answers wait on no flush of another session's
    /// unacknowledged commit (T-T1.3.1).
    #[inline]
    fn needs_latest_statement_snapshot_on(
        &self,
        db: &VDatabase,
        mode: SyncMode,
        durable_ts: Ts,
    ) -> bool {
        mode.answers_undurable() || self.has_undurable_read_floor_on(db, durable_ts)
    }

    /// Highest undurable commit timestamp this connection or database must observe before reading:
    /// this connection's owed commits (`<= last_dependency_ts`), a commit an answer of its already
    /// depends on (reads never go back in time), another's at `OFF`, a reparse, catalog or header
    /// change, or a freshly registered escrow column.
    #[inline(always)]
    fn undurable_read_floor_on(&self, db: &VDatabase) -> Ts {
        self.last_dependency_ts
            .load(Ordering::Acquire)
            .max(self.reparse_at.load(Ordering::Acquire))
            .max(db.unflushed_external_ts())
            .max(db.v.catalog_changed_at())
            .max(db.header_content_ts())
            .max(
                self.storage
                    .read_hot
                    .escrow_registered_at
                    .load(Ordering::Acquire),
            )
    }

    /// Whether a read at `durable_ts` would miss what this connection or the database must show.
    #[inline(always)]
    fn has_undurable_read_floor_on(&self, db: &VDatabase, durable_ts: Ts) -> bool {
        self.undurable_read_floor_on(db) > durable_ts
    }

    /// Whether an SSI read-only snapshot at `start` on `gen` may serve reads without a transaction
    /// (Ports & Grittner PVLDB 2012 §4.3): no commit with an outgoing rw-antidependency is newer
    /// and no open transaction is older. A snapshot past `durable_published` first raises
    /// `gen.ssi_fast_read_floor`, and `SeqCst` on both sides makes this a Dekker pair with
    /// [`Switch::txn_locked_on`]'s pin-then-check.
    #[inline]
    fn ssi_safe_read_snapshot_on(&self, gen: &Generation, start: Ts) -> bool {
        if start > gen.db.durable_published() {
            gen.ssi_fast_read_floor.fetch_max(start, Ordering::SeqCst);
        }
        fence(Ordering::SeqCst);
        let clock = &gen.db.v.clock;
        clock.max_out_first_commit_ts() <= start && clock.has_no_older_open_txn(start)
    }

    /// Whether an explicit SERIALIZABLE transaction pinned at `start` is older than a snapshot an
    /// SSI read served without a transaction ([`Switch::ssi_safe_read_snapshot_on`]), so it must
    /// begin again at `visible`: the fence orders its pin before the floor's load.
    #[inline]
    fn below_ssi_fast_read_floor_on(&self, gen: &Generation, start: Ts) -> bool {
        fence(Ordering::SeqCst);
        gen.ssi_fast_read_floor.load(Ordering::SeqCst) > start
    }

    /// Moves `txn`, an explicit SERIALIZABLE transaction just pinned at the durable snapshot with
    /// nothing read yet (`checked`), to `visible` when an SSI read raced it past that snapshot.
    #[inline]
    fn lift_above_ssi_fast_reads_on(
        &self,
        gen: &Generation,
        txn: &mut Txn,
        checked: bool,
    ) -> Result<()> {
        if checked && self.below_ssi_fast_read_floor_on(gen, txn.start) {
            gen.db.v.clock.renew(txn)?;
        }
        Ok(())
    }

    /// The commit a `FULL` snapshot begun at `start` must wait to be durable before it is read,
    /// or `None` (T-T1.3.1): the newest commit it shows that was acknowledged undurable (this
    /// connection's owed ones, another's at `OFF`) or that its snapshot was begun past
    /// `durable_published` to read (a schema, catalog or header change), up to `start`, so commits
    /// made after the snapshot never extend the wait. A snapshot at or below `durable_published`,
    /// every clean read's, costs one load past the mode.
    #[inline]
    fn owed_by_snapshot_on(&self, db: &VDatabase, start: Ts) -> Option<Ts> {
        if self.sync_mode() != SyncMode::Full {
            return None;
        }
        let durable = db.durable_published();
        if start <= durable {
            return None;
        }
        let shown = self
            .owes
            .load(Ordering::Acquire)
            .max(self.reparse_at.load(Ordering::Acquire))
            .max(db.unflushed_external_ts())
            .max(db.v.catalog_changed_at())
            .max(db.header_content_ts())
            .min(start);
        (shown > durable).then_some(shown)
    }

    /// Clears `owes` when every unsynced commit this connection made is covered by `durable_ts`,
    /// leaving `owes` intact if a newer unsynced commit raced ahead.
    pub(crate) fn clear_owed_through(&self, durable_ts: Ts) {
        let mut owed = self.owes.load(Ordering::Acquire);
        while owed != 0 && owed <= durable_ts {
            match self
                .owes
                .compare_exchange_weak(owed, 0, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(actual) => owed = actual,
            }
        }
    }

    /// Waits until `fence` is durable, then stops owing commits covered by it and wakes version
    /// collection if due (T-T1.3.1): resolves immediately if `fence.gen_id` was superseded by a
    /// newer durable [`Storage::install_snapshot`].
    pub(crate) fn settle_durable_fence(&self, fence: DurableFence) -> Result<()> {
        self.storage.wait_durable_fence(fence)?;
        if self.db_gen.load(Ordering::Acquire) == fence.gen_id {
            self.clear_owed_through(fence.ts);
            self.db().wake_background_collect_if_due();
        }
        Ok(())
    }

    /// Makes the commits this connection made at `PRAGMA synchronous = OFF` durable, if one may not
    /// be yet ([`VDatabase::sync`]): run on `DETACH`, `close()`, and `Drop` so clean teardown loses
    /// no committed OFF writes. A connection that owes nothing does a single `Acquire` load with
    /// zero locks or I/O.
    pub fn sync(&self) -> Result<()> {
        if self.owes.load(Ordering::Acquire) == 0 {
            return Ok(());
        }
        let gen = self.current_gen_fresh();
        let owed = self.owes.load(Ordering::Acquire);
        if owed == 0 {
            return Ok(());
        }
        let db = &gen.db;
        if db.durable() < owed {
            db.sync()?;
        }
        let _ = self
            .owes
            .compare_exchange(owed, 0, Ordering::AcqRel, Ordering::Acquire);
        Ok(())
    }

    /// Current committed atomic database header metadata (`Op::Header`).
    pub fn header_metadata(&self) -> HeaderMetadata {
        self.db().header_metadata()
    }

    /// Effective header metadata visible to this connection at its active snapshot (`ReadOnlySnap`,
    /// `Txn`, or `Speculative`), overlaying any uncommitted `HeaderDelta` / `Op::Header` buffered
    /// in the active transaction.
    pub fn effective_header(&self) -> HeaderMetadata {
        self.refresh_if_needed();
        if self.is_idle_clean() {
            return self.db().header_metadata();
        }
        enum ActiveHeaderSource {
            None,
            Snap(Ts),
            Txn(SharedTxn),
            Spec(SharedSpeculative),
        }
        let source = {
            let state = self.lock_state();
            match &state.tx {
                ActiveTx::None => ActiveHeaderSource::None,
                ActiveTx::ReadOnlySnap { snap, .. } => ActiveHeaderSource::Snap(snap.start),
                ActiveTx::Txn(shared) => ActiveHeaderSource::Txn(shared.clone()),
                ActiveTx::Speculative(spec) => ActiveHeaderSource::Spec(Arc::clone(&spec.overlay)),
            }
        };
        let db = self.db();
        match source {
            ActiveHeaderSource::None => db.header_metadata(),
            ActiveHeaderSource::Snap(read_ts) => db.header_at(read_ts),
            ActiveHeaderSource::Txn(shared) => match shared.lock().as_ref() {
                Some(txn) => {
                    let base = db.header_at(txn.snapshot().start);
                    txn.effective_header(base)
                }
                None => db.header_metadata(),
            },
            ActiveHeaderSource::Spec(overlay) => match overlay.lock().as_mut() {
                Some(ov) => ov.record_header_read(
                    HeaderDelta::ALL_CONTENT_MASK | HeaderDelta::BIT_PG_NEXT_OID,
                ),
                None => db.header_metadata(),
            },
        }
    }

    /// Like [`Self::effective_header`], pinning a read transaction snapshot first when inside an
    /// explicit `BEGIN` transaction that has not yet opened any table cursor, so a cookie read as
    /// the first statement in `BEGIN` pins the exact same snapshot as subsequent row reads.
    pub fn effective_header_pinned(&self) -> Result<HeaderMetadata> {
        self.refresh_if_needed();
        enum PinnedHeaderSource {
            Snap(Ts),
            Txn(SharedTxn),
            Spec(SharedSpeculative),
        }
        let gen = self.current_gen();
        let source = {
            let mut state = self.lock_state();
            match &state.tx {
                ActiveTx::ReadOnlySnap { snap, .. } => PinnedHeaderSource::Snap(snap.start),
                ActiveTx::Txn(shared) => PinnedHeaderSource::Txn(shared.clone()),
                ActiveTx::Speculative(spec) => PinnedHeaderSource::Spec(Arc::clone(&spec.overlay)),
                ActiveTx::None => {
                    let shared =
                        self.txn_locked_on(&gen, &mut state, false, Opening::InTransaction)?;
                    PinnedHeaderSource::Txn(shared)
                }
            }
        };
        let db = &gen.db;
        match source {
            PinnedHeaderSource::Snap(read_ts) => Ok(db.header_at(read_ts)),
            PinnedHeaderSource::Txn(shared) => Ok(match shared.lock().as_ref() {
                Some(txn) => {
                    let base = db.header_at(txn.snapshot().start);
                    txn.effective_header(base)
                }
                None => db.header_metadata(),
            }),
            PinnedHeaderSource::Spec(overlay) => Ok(match overlay.lock().as_mut() {
                Some(ov) => ov.record_header_read(
                    HeaderDelta::ALL_CONTENT_MASK | HeaderDelta::BIT_PG_NEXT_OID,
                ),
                None => db.header_metadata(),
            }),
        }
    }

    /// Effective `schema_cookie` visible to this connection (lock-free single `Acquire` load when
    /// idle; reads snapshot-consistent `schema_cookie` when in `ReadOnlySnap`, `Txn`, or
    /// `Speculative`, overlaying any uncommitted `SchemaVersion` delta).
    #[inline]
    pub fn effective_schema_cookie(&self) -> u32 {
        self.refresh_if_needed();
        let committed = self.storage.schema_cookie();
        if self.is_idle_clean() {
            return committed;
        }
        enum ActiveCookieSource {
            None,
            Snap(Ts),
            Txn(SharedTxn),
            Spec(SharedSpeculative),
        }
        let source = {
            let state = self.lock_state();
            match &state.tx {
                ActiveTx::None => ActiveCookieSource::None,
                ActiveTx::ReadOnlySnap { snap, .. } => ActiveCookieSource::Snap(snap.start),
                ActiveTx::Txn(shared) => ActiveCookieSource::Txn(shared.clone()),
                ActiveTx::Speculative(spec) => ActiveCookieSource::Spec(Arc::clone(&spec.overlay)),
            }
        };
        match source {
            ActiveCookieSource::None => committed,
            ActiveCookieSource::Snap(read_ts) => self.db().header_at(read_ts).schema_cookie,
            ActiveCookieSource::Txn(shared) => shared.lock().as_ref().map_or(committed, |txn| {
                let base = self.db().header_at(txn.snapshot().start).schema_cookie;
                txn.effective_schema_cookie(base)
            }),
            ActiveCookieSource::Spec(overlay) => overlay.lock().as_mut().map_or(committed, |ov| {
                ov.record_header_read(HeaderDelta::BIT_SCHEMA_COOKIE)
                    .schema_cookie
            }),
        }
    }

    /// Buffers a per-field [`HeaderDelta`] update in the connection's active transaction so
    /// independent cookie updates merge cleanly at commit without touching the pager.
    pub fn set_header_delta(&self, delta: HeaderDelta) -> Result<()> {
        let maybe_spec = {
            let state = self.lock_state();
            state.speculative().map(|s| Arc::clone(&s.overlay))
        };
        if let Some(overlay) = maybe_spec {
            let mut guard = overlay.lock();
            let ov = guard.as_mut().ok_or_else(|| {
                LimboError::TxError("versioned storage: speculative overlay closed".into())
            })?;
            return ov.set_header_delta(delta);
        }
        let gen = self.current_gen();
        let shared = self.txn_on(&gen)?;
        let mut guard = shared.lock();
        let txn = guard
            .as_mut()
            .ok_or_else(|| LimboError::TxError("versioned storage: no transaction".into()))?;
        gen.db.set_header_delta(txn, delta)
    }

    /// Whether the connection's active transaction holds any uncommitted header cookie update.
    pub fn has_pending_header_update(&self) -> bool {
        if self.is_idle_clean() {
            return false;
        }
        let state = self.lock_state();
        match &state.tx {
            ActiveTx::Speculative(spec) => spec
                .overlay
                .lock()
                .as_ref()
                .is_some_and(VersionedOverlay::has_pending_header_update),
            ActiveTx::Txn(s) => s.lock().as_ref().is_some_and(Txn::has_header_updates),
            ActiveTx::None | ActiveTx::ReadOnlySnap { .. } => false,
        }
    }

    /// Whether this connection is currently inside a closure-pinned wait-free sealed
    /// [`ReadOnlySnapGuard`].
    #[inline]
    #[must_use]
    pub fn is_read_only_snap_pinned(&self) -> bool {
        self.fast_header.is_pinned_ro_snap()
    }

    /// Pins a standalone wait-free sealed read-only snapshot on this connection with **zero**
    /// `publish_gate.write()` acquisitions (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md §1.4`).
    pub fn enter_read_only_snap(&self, min_ts: Option<Ts>) -> Result<ReadOnlySnapGuard<'_>> {
        self.refresh_if_needed();
        let mut state = self.lock_state();
        if !matches!(state.tx, ActiveTx::None) {
            return Err(LimboError::TxError(
                "versioned storage: cannot enter read-only snapshot while a transaction is active"
                    .into(),
            ));
        }
        if let Some(error) = state.failed.take() {
            return Err(error);
        }
        let raw_hint = self.last_snap_slot.load(Ordering::Relaxed);
        let hint = if raw_hint != usize::MAX {
            Some(raw_hint)
        } else {
            None
        };
        let (slot, snap) = self
            .db()
            .v
            .clock
            .pin_sealed_read_snapshot_at(min_ts.unwrap_or(0), hint)?;
        self.last_snap_slot.store(slot, Ordering::Relaxed);
        state.tx = ActiveTx::ReadOnlySnap {
            snap,
            pin: ReadOnlySnapPin::PinnedClosure { slot },
        };
        self.read_at(snap.start);
        Ok(ReadOnlySnapGuard {
            switch: self,
            slot,
            snap,
        })
    }

    /// Runs `f` with a standalone wait-free sealed read-only snapshot pinned on this connection
    /// (zero `publish_gate.write()` calls).
    pub fn with_read_only_snap<R>(&self, f: impl FnOnce(Ts) -> Result<R>) -> Result<R> {
        let guard = self.enter_read_only_snap(None)?;
        let ts = guard.snap_ts();
        f(ts)
    }

    /// Runs `f` with a standalone wait-free sealed read-only snapshot pinned at `>= min_ts`
    /// (zero `publish_gate.write()` calls).
    pub fn with_read_only_snap_at<R>(
        &self,
        min_ts: Ts,
        f: impl FnOnce(Ts) -> Result<R>,
    ) -> Result<R> {
        let guard = self.enter_read_only_snap(Some(min_ts))?;
        let ts = guard.snap_ts();
        f(ts)
    }

    /// Buffers an atomic [`HeaderMetadata`] update (`Op::Header`) in the connection's transaction.
    pub fn set_header_metadata(&self, meta: HeaderMetadata) -> Result<()> {
        let maybe_spec = {
            let state = self.lock_state();
            state.speculative().map(|s| Arc::clone(&s.overlay))
        };
        if let Some(overlay) = maybe_spec {
            let mut guard = overlay.lock();
            let ov = guard.as_mut().ok_or_else(|| {
                LimboError::TxError("versioned storage: speculative overlay closed".into())
            })?;
            return ov.set_header_delta(HeaderDelta::from_full(meta));
        }
        let gen = self.current_gen();
        let shared = self.txn_on(&gen)?;
        let mut guard = shared.lock();
        let txn = guard
            .as_mut()
            .ok_or_else(|| LimboError::TxError("versioned storage: no transaction".into()))?;
        gen.db.set_header(txn, meta)
    }

    /// Monotonically advances and durably persists `pg_next_oid` via [`Op::Header`] (`S1.5.4`),
    /// or records `spent_pg_next_oid` in the active speculative overlay without touching local
    /// redo (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2).
    pub fn advance_pg_next_oid(&self, next_oid: u32) -> Result<u32> {
        if self.is_speculative() {
            let overlay = {
                let state = self.lock_state();
                state.speculative().map(|s| Arc::clone(&s.overlay))
            };
            if let Some(overlay) = overlay {
                let mut guard = overlay.lock();
                let ov = guard.as_mut().ok_or_else(|| {
                    LimboError::TxError("versioned storage: speculative overlay closed".into())
                })?;
                ov.record_spent_pg_next_oid(next_oid);
                return Ok(ov.spent_pg_next_oid());
            }
        }
        let mut d = self.d.lock();
        self.db().advance_pg_next_oid(&mut d, next_oid)
    }

    /// The level of the transactions this connection begins from now on, and of no transaction open
    /// (docs/design/postgres.md section 8).
    pub(crate) fn isolate(&self, level: Level) {
        self.lock_state().level = Some(level);
    }

    /// Whether the connection's open transaction takes a snapshot per statement: a READ
    /// COMMITTED one's ([`Switch::renew`]), open here or, with `pager_read`, only in the
    /// connection's pager read, which a statement that opened no table here began.
    pub(crate) fn renews(&self, pager_read: bool) -> bool {
        let state = self.lock_state();
        !state.validate_fully
            && state.level.is_some_and(Level::statement_snapshots)
            && (pager_read || state.shared_txn().is_some())
    }

    /// Whether a commit changed the catalog after the connection's pager read began
    /// ([`Switch::pager_read_begins`]): the header that read sees, and the schema checked
    /// against it, may lack it. Lock-free, so a statement with no schema change beside it
    /// keeps its pager read and schema (lane g7s2-19, `AC-NS.2.1`).
    pub(crate) fn catalog_moved(&self) -> bool {
        self.db().v.catalog_changed_at() > self.header_at.load(Ordering::Acquire)
    }

    /// A READ COMMITTED transaction's next statement's snapshot: every durable commit published
    /// now (or latest `visible` when `synchronous = OFF` or this connection must read past
    /// `durable_published`, settled durable first at `FULL` via [`Switch::settle_read_ts_on`]);
    /// any other level keeps its own (docs/design/postgres.md section 8). Taken after the
    /// statement's schema, so the snapshot holds every catalog change that schema has. With
    /// [`Renewal::Schema`], a transaction that has written nothing has its schema checks from
    /// the pager read begun last ([`super::version::Txn::schema_renewed`]).
    pub(crate) fn renew(&self, renewal: Renewal) -> Result<()> {
        let Some((shared, gen)) = ({
            let state = self.lock_state();
            if state.validate_fully || !state.level.is_some_and(Level::statement_snapshots) {
                return Ok(());
            }
            state
                .shared_txn()
                .cloned()
                .map(|shared| (shared, self.current_gen()))
        }) else {
            return Ok(());
        };
        let db = &gen.db;
        let mode = self.sync_mode();
        let durable_ts = db.durable_published();
        let start = {
            let mut guard = shared.lock();
            let Some(txn) = guard.as_mut() else {
                return Ok(());
            };
            if !txn.follows_statements() {
                return Ok(());
            }
            let floor = self.undurable_read_floor_on(db).max(txn.max_seen_ts());
            let needs_latest =
                renewal == Renewal::Schema || mode.answers_undurable() || floor > durable_ts;
            if needs_latest {
                if renewal == Renewal::Schema
                    || mode.answers_undurable()
                    || txn.needs_seal_on_renew()
                    || floor > db.v.clock.latest_sealed()
                {
                    db.v.clock.renew(txn)?;
                } else {
                    db.v.clock.renew_at_visible(txn)?;
                }
            } else {
                db.v.clock.renew_durable(txn)?;
            }
            if mode == SyncMode::Off {
                db.record_unflushed_external(txn.start);
            }
            if renewal == Renewal::Schema {
                txn.schema_renewed(self.header_at.load(Ordering::Acquire));
            }
            txn.start
        };
        self.settle_read_ts_on(&gen, start)?;
        self.read_at_on(db, mode, start);
        Ok(())
    }

    /// The connection's open or next-begun transaction is validated by precision locking from here
    /// on ([`super::version::Txn::validate_fully`]) until it ends.
    pub(crate) fn validate_fully(&self) {
        let shared = {
            let mut state = self.lock_state();
            state.validate_fully = true;
            state.shared_txn().cloned()
        };
        if let Some(shared) = shared {
            let mut guard = shared.lock();
            if let Some(txn) = guard.as_mut() {
                txn.validate_fully();
            }
        }
    }

    /// Clears a pending [`Self::validate_fully`] request when a DDL statement failed before
    /// opening a transaction.
    pub(crate) fn clear_pending_validate_fully(&self) {
        let mut state = self.lock_state();
        if state.shared_txn().is_none() {
            state.validate_fully = false;
        }
    }

    /// Captures and stamps `schema_seen` when `FreshCopySession` inspects a table's schema and
    /// indexes: returns the active transaction's `schema_seen.min(published)` when a transaction is
    /// already open, or stores `published` into `header_at` so the transaction opened on flush
    /// inherits the exact pre-DDL timestamp (`AC-NS.2.1`).
    pub(crate) fn stamp_fresh_copy_schema_seen(&self, published: Ts) -> Ts {
        let shared = self.lock_state().shared_txn().cloned();
        if let Some(shared) = shared {
            let guard = shared.lock();
            if let Some(txn) = guard.as_ref() {
                return txn.schema_seen().min(published);
            }
        }
        self.header_at.store(published, Ordering::Release);
        published
    }

    /// Constrains any active transaction's `schema_seen` to at most `schema_seen`.
    pub(crate) fn constrain_txn_schema_seen(&self, schema_seen: Ts) {
        let Some(shared) = self.lock_state().shared_txn().cloned() else {
            return;
        };
        let mut guard = shared.lock();
        if let Some(txn) = guard.as_mut() {
            txn.schema_seen_by(schema_seen);
        }
    }

    /// Whether the connection's transactions wait for a row another holds: an UPDATE of it then takes
    /// each row before it changes it ([`super::version::VTree::lock`]).
    pub(crate) fn locks_rows(&self) -> bool {
        self.lock_state()
            .level
            .is_some_and(|level| level.rules().waits)
    }

    /// The connection's open transaction, as the waits name it.
    pub(crate) fn txn_id(&self) -> Option<u64> {
        self.lock_state()
            .shared_txn()
            .and_then(|shared| shared.lock().as_ref().map(|txn| txn.id))
    }

    /// Registers `wake` for transaction `holder`'s end; `false` when it has ended
    /// ([`super::version::Clock::wait_for`]).
    pub(crate) fn wait_for(&self, holder: u64, wake: &std::task::Waker) -> Result<bool> {
        self.db().v.clock.wait_for(self.txn_id(), holder, wake)
    }

    /// The ring of waits the connection's wait closes ([`super::version::Clock::deadlock`]).
    pub(crate) fn deadlock(&self) -> Vec<(u64, u64)> {
        self.txn_id()
            .map_or_else(Vec::new, |waiter| self.db().v.clock.deadlock(waiter))
    }

    /// The connection waits no more ([`super::version::Clock::stop_waiting`]).
    pub(crate) fn stop_waiting(&self) {
        if let Some(waiter) = self.txn_id() {
            self.db().v.clock.stop_waiting(waiter);
        }
    }

    /// The connection's pager is about to begin a read (lane g7s2-19, `AC-NS.2.1`): the
    /// statements run in it check the schema cookie in the header that read sees, and a schema
    /// change commits the pager's part (the cookie) before it publishes its rows. So the storage's
    /// newest commit is read here, before the read begins, and kept as the limit of the
    /// transaction begun in it ([`super::version::Txn::schema_seen_by`]): a commit that changed
    /// the catalog after it may be missing from the header its statements were checked against,
    /// though the transaction's snapshot, begun later, holds it, so its writes are refused. Read
    /// after the pager's read began, a schema change could be published between, its pager part
    /// unseen and its timestamp inside the limit. Kept until the next read begins, as the age of
    /// the schema the connection holds ([`Switch::catalog_moved`]). An open transaction that has
    /// written nothing makes every write from here on in this read, so its limit is this read's
    /// ([`super::version::Txn::schema_renewed`]) rather than one an earlier transaction's read left
    /// (REV-PG-W1B-R3 P1).
    pub fn pager_read_begins(&self) {
        let header_at = self.db().v.clock.published();
        self.header_at.store(header_at, Ordering::Release);
        let Some(shared) = self.lock_state().shared_txn().cloned() else {
            return;
        };
        let mut guard = shared.lock();
        if let Some(txn) = guard.as_mut() {
            txn.schema_renewed(header_at);
        }
    }

    /// Returns once every commit whose pager part a read of the header may have seen is
    /// published (lane g7s2-19, `AC-NS.2.1`): the pager's part of a schema change commits under
    /// the storage's publish lock, before its rows are published, so passing that lock closes the
    /// gap. A schema read after this reads the rows of the cookie it read; before, it could read
    /// the older rows, keep them under the newer cookie, and give them to every connection. What
    /// holds the publish lock never waits on a pager reader (a commit's checkpoint is passive), so
    /// a reader that waits here holds nothing it waits for.
    pub fn await_published(&self) {
        if self.is_read_only_snap_pinned() {
            return;
        }
        let published = self.db().v.clock.at_publish(|ts| ts);
        self.reparse_at.fetch_max(published, Ordering::Release);
    }

    /// A test's pause of the next header/schema commit inside the unified [`Switch::end`] path,
    /// under the publish lock before the storage publishes its rows (`AC-NS.2.1`): returns a
    /// receiver told when it has paused, and a sender that lets it go on (or is dropped).
    #[cfg(test)]
    pub(crate) fn pause_next_header_commit(
        &self,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release) = std::sync::mpsc::channel();
        *self.storage.commit_pause.lock() = Some((entered, release));
        (entered_rx, release_tx)
    }

    /// Drops a pause no commit took: its test hears the commit ended without pausing.
    #[cfg(test)]
    pub(crate) fn clear_commit_pause(&self) {
        *self.storage.commit_pause.lock() = None;
    }

    /// Keeps a rollback's failure that no caller could be given: the connection's next
    /// transaction is refused with it. A later failure kept before one is seen replaces it.
    pub(crate) fn rollback_failed(&self, error: LimboError) {
        self.lock_state().failed = Some(error);
    }

    /// The storage the connection shares.
    pub(crate) fn storage(&self) -> &Arc<Storage> {
        &self.storage
    }

    /// Whether the connection's open transaction has changed a row.
    pub(crate) fn wrote(&self) -> bool {
        let state = self.lock_state();
        match &state.tx {
            ActiveTx::Txn(t) => t.lock().as_ref().is_some_and(|t| t.wrote()),
            ActiveTx::Speculative(spec) => spec
                .overlay
                .lock()
                .as_ref()
                .is_some_and(VersionedOverlay::has_writes),
            ActiveTx::None | ActiveTx::ReadOnlySnap { .. } => false,
        }
    }

    /// The transaction an analytic statement answered by a column copy reads in (lane
    /// colcopy-10, AC-CB.4.7): the connection's open one; with none open, in an explicit
    /// transaction one begun now, as the statement's first cursor would begin it, so its later
    /// statements read the same snapshot; in autocommit none (the statement reads at a snapshot
    /// of its own).
    pub(crate) fn reading(&self, autocommit: bool) -> Result<Reading> {
        let gen = self.current_gen_fresh();
        let state = self.lock_state();
        self.reading_locked(&gen, state, autocommit)
    }

    /// Like [`Self::reading`], pinning any new autocommit snapshot strictly on the caller's
    /// already-loaded [`Generation`] `gen` without refreshing mid-operation.
    pub(crate) fn reading_on(&self, gen: &Arc<Generation>, autocommit: bool) -> Result<Reading> {
        let state = self.lock_state();
        if self.db_gen.load(Ordering::Acquire) != gen.gen_id {
            return Err(LimboError::TxError(
                "versioned storage: storage generation changed before reading".into(),
            ));
        }
        self.reading_locked(gen, state, autocommit)
    }

    fn reading_locked(
        &self,
        gen: &Arc<Generation>,
        mut state: SwitchStateGuard<'_>,
        autocommit: bool,
    ) -> Result<Reading> {
        let db = &gen.db;
        let (open, is_ssi) = match &state.tx {
            ActiveTx::ReadOnlySnap { snap, pin } if pin.is_pinned_closure() => {
                return Ok(Reading::Own(OwnSnapshot {
                    gen: Arc::clone(gen),
                    snap: *snap,
                    pin: OwnPin::Borrowed,
                }));
            }
            ActiveTx::Txn(txn) => (Some(txn.clone()), false),
            _ if !autocommit => {
                return self
                    .txn_locked_on(gen, &mut state, false, Opening::InTransaction)
                    .map(Reading::Txn);
            }
            _ => (None, self.is_ssi_on(db, &state)),
        };
        drop(state);
        match open {
            Some(txn) => {
                let seen = txn
                    .lock()
                    .as_ref()
                    .map(|txn| txn.start.max(txn.max_seen_ts()));
                if let Some(seen) = seen {
                    self.settle_external_read_on(gen, seen)?;
                }
                Ok(Reading::Txn(txn))
            }
            None => self.own_snapshot_on(gen, is_ssi).map(Reading::Own),
        }
    }

    /// An autocommit statement's own snapshot, taken as its first cursor's would be
    /// ([`Switch::access_for_open_on`]): at `FULL`, a safe durable one when there is one, else every
    /// commit published, settled durable first via [`Switch::settle_read_ts_on`]; at `OFF`, every
    /// commit published, marked externally visible.
    fn own_snapshot_on(&self, gen: &Arc<Generation>, is_ssi: bool) -> Result<OwnSnapshot> {
        let mode = self.sync_mode();
        let gen = Arc::clone(gen);
        let db = &gen.db;
        if mode == SyncMode::Full {
            if let Some((slot, snap, ssi_seq_before)) = self.pin_safe_durable_on(&gen, is_ssi)? {
                self.read_at_on(db, mode, snap.start);
                return Ok(OwnSnapshot {
                    gen,
                    snap,
                    pin: OwnPin::Slot {
                        slot,
                        ssi_seq_before,
                    },
                });
            }
        }
        let snap = db.snapshot()?;
        if mode == SyncMode::Off {
            db.record_unflushed_external(snap.start);
        }
        if let Err(e) = self.settle_read_ts_on(&gen, snap.start) {
            db.close_snapshot(snap);
            return Err(e);
        }
        self.read_at_on(db, mode, snap.start);
        Ok(OwnSnapshot {
            gen,
            snap,
            pin: OwnPin::Visible,
        })
    }

    /// Closes an autocommit statement's own snapshot ([`Switch::reading`]). A durable one read
    /// under SSI is refused, typed, when a transaction with an rw-antidependency out committed
    /// while it was read, as [`Switch::end`] refuses a cursor's.
    pub(crate) fn close_reading(&self, own: OwnSnapshot) -> Result<()> {
        let db = &own.gen.db;
        match own.pin {
            OwnPin::Slot {
                slot,
                ssi_seq_before,
            } => {
                db.v.clock.close_snapshot_slot(slot);
                match ssi_seq_before {
                    Some(seq) if db.v.clock.out_first_seq() != seq => {
                        self.refused_on(db);
                        Err(LimboError::SerializationFailure)
                    }
                    _ => Ok(()),
                }
            }
            OwnPin::Visible => {
                db.close_snapshot(own.snap);
                Ok(())
            }
            OwnPin::Borrowed => Ok(()),
        }
    }

    /// The connection's generation ID, snapshot timestamp, and newest commit published on that
    /// generation, for skipping summaries (G7 step 2, `AC-NS.2.1`): the open transaction's start,
    /// or with none open the newest commit where the connection's next read begins.
    pub(crate) fn skipping_positions(&self) -> (u64, super::version::Ts, super::version::Ts) {
        self.refresh_if_needed();
        let gen = self.gen.read();
        let newest = gen.db.newest();
        let start = match &self.lock_state().tx {
            ActiveTx::None => None,
            ActiveTx::ReadOnlySnap { snap, .. } => Some(snap.start),
            ActiveTx::Txn(shared) => shared.lock().as_ref().map(|txn| txn.start),
            ActiveTx::Speculative(spec) => Some(spec.snap.start),
        };
        (gen.gen_id, start.unwrap_or(newest), newest)
    }

    /// Why a skipping summary of the table at `root_page`, built in the connection's open
    /// transaction, misses rows the newest commit or a later one will hold (G7 step 2,
    /// `AC-NS.2.1`); `None` when it holds exactly the newest commit. Writers here take no single
    /// write lock, so one may have changed the table before the build, beside it, and commit after.
    /// The tree's writers are read before the newest commit: a writer is uncounted only after its
    /// commit is published, so one that ended between is seen by its commit.
    pub(crate) fn skipping_build_missed(&self, root_page: i64) -> Result<Option<&'static str>> {
        let tree = tree_of(root_page)?;
        let gen = self.gen.read();
        if gen.gen_id != self.storage.storage_gen() {
            return Ok(Some("storage generation changed during build"));
        }
        let (start, own) = match &self.lock_state().tx {
            ActiveTx::None => (None, false),
            ActiveTx::ReadOnlySnap { snap, .. } => (Some(snap.start), false),
            ActiveTx::Txn(shared) => match shared.lock().as_ref() {
                Some(txn) => (Some(txn.start), txn.wrote_tree(tree)),
                None => (None, false),
            },
            ActiveTx::Speculative(spec) => (Some(spec.snap.start), true),
        };
        let writers = gen.db.v.clock.writers_of(tree);
        let newest = gen.db.newest();
        if writers > u64::from(own) {
            return Ok(Some("another open transaction has changed the table"));
        }
        if start.is_some_and(|start| start != newest) {
            return Ok(Some("a commit passed the build's snapshot"));
        }
        Ok(None)
    }

    /// Blocks until no open transaction has changed a row of the table at `root_page`, woken by
    /// its last writer's end, not by a timer (G7 step 2, `AC-NS.2.1`; a skipping build under
    /// `AMPHORA_SKIP_BUILD=wait`). Whether it waited. The caller holds no transaction: one of its
    /// own would never end. Refused, typed (lane g7s2-17): at once, when an open writer of the
    /// table changed it on the caller's thread (on another connection: it would wait on itself
    /// for good); and when `give_up` (what is left of the caller's statement's deadline) passes
    /// first, the waiter then taken out.
    pub(crate) fn wait_unwritten(
        &self,
        root_page: i64,
        give_up: Option<std::time::Duration>,
    ) -> Result<std::result::Result<bool, UnwrittenRefusal>> {
        let tree = tree_of(root_page)?;
        let clock = &self.db().v.clock;
        let wait = match clock.when_unwritten(tree, std::thread::current().id()) {
            Ok(Some(wait)) => wait,
            Ok(None) => return Ok(Ok(false)),
            Err(refused) => return Ok(Err(refused)),
        };
        let untold = || {
            LimboError::InternalError(
                "versioned storage: a table's writers ended untold".to_string(),
            )
        };
        match give_up {
            None => wait.told.recv().map_err(|_| untold())?,
            Some(left) => match wait.told.recv_timeout(left) {
                Ok(()) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    clock.give_up(tree, wait.waiter);
                    // Told between the timeout and the give-up: the writers ended.
                    if wait.told.try_recv().is_ok() {
                        return Ok(Ok(true));
                    }
                    return Ok(Err(UnwrittenRefusal::Deadline));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return Err(untold()),
            },
        }
        // Ensure every commit published by the writer(s) we just waited on is durable before
        // returning so a `SyncMode::Full` skipping build sees them in its very first snapshot.
        self.await_published();
        Ok(Ok(true))
    }

    /// A test's pause of the next skipping build of the table at `root_page`, once it has read
    /// its rows and before it checks for open writers (lane g7s2-17, `AC-NS.2.1`): a receiver
    /// told when it has paused, and a sender that lets it go on (or is dropped).
    #[cfg(test)]
    pub(crate) fn pause_next_build(
        &self,
        root_page: i64,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release) = std::sync::mpsc::channel();
        *self.storage.build_pause.lock() = Some((root_page, entered, release));
        (entered_rx, release_tx)
    }

    /// A test's pause of the next fast rowid point read ([`Switch::read_rowid_point_fast`]), once
    /// its first schema cookie check passed and before it pins its snapshot (`AC-NS.2.1`): a
    /// receiver told when it has paused, and a sender that lets it go on (or is dropped).
    #[cfg(test)]
    pub(crate) fn pause_next_fast_read(
        &self,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release) = std::sync::mpsc::channel();
        *self.storage.fast_read_pause.lock() = Some((entered, release));
        (entered_rx, release_tx)
    }

    /// A fast rowid point read is about to pin its snapshot: paused here if a test asked
    /// ([`Switch::pause_next_fast_read`]).
    #[cfg(test)]
    fn fast_read_paused(&self) {
        let pause = self.storage.fast_read_pause.lock().take();
        if let Some((entered, release)) = pause {
            entered.send(()).ok();
            release.recv().ok();
        }
    }

    /// Pauses the next direct write after `begin_direct_write_txn_on` succeeds and before any row
    /// mutation registers `writers_of(tree)` (`AC-NS.2.1`).
    #[cfg(test)]
    pub(crate) fn pause_next_direct_write_before_mutate(
        &self,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release) = std::sync::mpsc::channel();
        *self.storage.direct_write_before_mutate_pause.lock() = Some((entered, release));
        (entered_rx, release_tx)
    }

    #[cfg(test)]
    fn direct_write_before_mutate_paused(&self) {
        let pause = self.storage.direct_write_before_mutate_pause.lock().take();
        if let Some((entered, release)) = pause {
            entered.send(()).ok();
            release.recv().ok();
        }
    }

    /// Pauses the next autocommit direct write immediately after `end_with_gen` publishes its
    /// commit and before `finish_direct_write_on` returns to `Statement` (`AC-NS.2.1`).
    #[cfg(test)]
    pub(crate) fn pause_next_direct_write_after_commit(
        &self,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release) = std::sync::mpsc::channel();
        *self.storage.direct_write_after_commit_pause.lock() = Some((entered, release));
        (entered_rx, release_tx)
    }

    #[cfg(test)]
    fn direct_write_after_commit_paused(&self) {
        let pause = self.storage.direct_write_after_commit_pause.lock().take();
        if let Some((entered, release)) = pause {
            entered.send(()).ok();
            release.recv().ok();
        }
    }

    /// Drops a pause no build took: its test hears the build ended without pausing.
    #[cfg(test)]
    pub(crate) fn clear_build_pause(&self) {
        *self.storage.build_pause.lock() = None;
    }

    /// A skipping build of the table at `root_page` has read its rows: paused here if a test
    /// asked ([`Switch::pause_next_build`]).
    #[cfg(test)]
    pub(crate) fn built(&self, root_page: i64) {
        let pause = {
            let mut slot = self.storage.build_pause.lock();
            if slot.as_ref().is_some_and(|(root, _, _)| *root == root_page) {
                slot.take()
            } else {
                None
            }
        };
        if let Some((_, entered, release)) = pause {
            entered.send(()).ok();
            release.recv().ok();
        }
    }

    /// How many wait for the table at `root_page`'s open writers to end (tests of
    /// [`Switch::wait_unwritten`]).
    #[cfg(test)]
    pub(crate) fn waiting_on(&self, root_page: i64) -> Result<usize> {
        Ok(self.db().v.clock.waiting_on(tree_of(root_page)?))
    }

    /// The connection's transaction, begun if none is open (reusing a spare `SharedTxn` shell
    /// when available to avoid per-statement `Arc<Mutex<_>>` heap allocations). Write statements
    /// (`for_write == true`) begin at `visible` (sealed first unless [`Opening::AutocommitUnsealed`]),
    /// except clean explicit `READ COMMITTED` / `READ UNCOMMITTED` first-write openings
    /// ([`Opening::InTransactionWrite`]); clean read-only `FULL` statements and clean explicit
    /// `Level::statement_snapshots` openings at `FULL` or `Deferred` begin at `durable_visible`
    /// whenever no undurable read floor holds. Non-statement-snapshot `Deferred` openings
    /// (including SQLite default `level: None`, plain `BEGIN`, `REPEATABLE READ`, and autocommit
    /// reads) begin at `visible`. At `FULL`,
    /// reads settle their full snapshot start ([`Switch::settle_read_unlocked_on`]) while writes
    /// settle only externally owed commits ([`Switch::settle_snapshot_on`]) so concurrent group-commit
    /// writers pipeline freely: an autocommit write's own `F_FULLFSYNC` covers its snapshot before
    /// it returns, and whatever a write shows before its commit is durable settles the snapshot
    /// first ([`Switch::settle_open_snapshot`]). A transaction is installed only once its snapshot
    /// settles: one that cannot settle is dropped with its worker slot, and the connection is left
    /// with none ([`Switch::settle_before_install_on`]).
    fn txn_locked_on(
        &self,
        gen: &Generation,
        state: &mut SwitchStateGuard<'_>,
        for_write: bool,
        opening: Opening,
    ) -> Result<SharedTxn> {
        if self.db_gen.load(Ordering::Acquire) != gen.gen_id {
            return Err(LimboError::InternalError(
                "versioned storage: generation mismatch while opening transaction".into(),
            ));
        }
        if for_write && self.storage.storage_gen() != gen.gen_id {
            return Err(LimboError::SchemaConflict);
        }
        let db = &gen.db;
        match &state.tx {
            ActiveTx::Txn(txn) => {
                let txn = txn.clone();
                if !for_write {
                    // A statement after `Clock::follow` reads at the newest snapshot the
                    // transaction has seen, which may be past its `start`.
                    let begun = txn
                        .lock()
                        .as_ref()
                        .map(|txn| (txn.id, txn.start.max(txn.max_seen_ts())));
                    if let Some((id, seen)) = begun {
                        if self.read_waits_on(db, seen) {
                            state.unlocked(|| {
                                self.settle_durable_fence(DurableFence::new(gen.gen_id, seen))
                            })?;
                            let still_open = self.db_gen.load(Ordering::Acquire) == gen.gen_id
                                && matches!(&state.tx, ActiveTx::Txn(cur) if Arc::ptr_eq(cur, &txn))
                                && txn.lock().as_ref().is_some_and(|txn| txn.id == id);
                            if !still_open {
                                return Err(LimboError::TxError(
                                    "versioned storage: the connection's transaction ended while a read waited for its snapshot to be durable".into(),
                                ));
                            }
                        }
                        let mode = self.sync_mode();
                        if mode == SyncMode::Off {
                            db.record_unflushed_external(seen);
                        }
                        self.read_at_on(db, mode, seen);
                    }
                }
                return Ok(txn);
            }
            ActiveTx::ReadOnlySnap {
                pin: ReadOnlySnapPin::PinnedClosure { .. } | ReadOnlySnapPin::BorrowedClosure,
                ..
            } => {
                return Err(LimboError::ReadOnly);
            }
            ActiveTx::ReadOnlySnap {
                pin: ReadOnlySnapPin::Autocommit { slot, .. },
                ..
            } => {
                let slot = *slot;
                state.tx = ActiveTx::None;
                db.v.clock.close_snapshot_slot(slot);
            }
            ActiveTx::Speculative(_) => {
                return Err(LimboError::TxError(
                    "versioned storage: cannot open live MVCC Txn during speculative capture"
                        .into(),
                ));
            }
            ActiveTx::None => {}
        }
        if let Some(error) = state.failed.take() {
            return Err(error);
        }
        let mode = self.sync_mode();
        let durable_ts = db.durable_published();
        // An explicit SERIALIZABLE transaction can write after it reads, so it never reads older
        // than a snapshot an SSI read served without a transaction (`Generation::ssi_fast_read_floor`).
        let serializable_txn = opening.in_transaction() && state.is_ssi();
        let statement_snapshot = opening.in_transaction()
            && !state.validate_fully
            && state.level.is_some_and(Level::statement_snapshots)
            && (!for_write || opening == Opening::InTransactionWrite);
        let needs_latest = if statement_snapshot {
            self.needs_latest_statement_snapshot_on(db, mode, durable_ts)
        } else {
            self.needs_latest_snapshot_on(db, mode, durable_ts, for_write)
        } || (serializable_txn
            && gen.ssi_fast_read_floor.load(Ordering::Acquire) > durable_ts);
        let lift_checked = serializable_txn && !needs_latest;
        let header_at = self.header_at.load(Ordering::Acquire);

        let spare_empty = match state.spare_txn.take() {
            Some(SpareTxn::Warm(mut warm)) => {
                let mut rebegun_at: Option<Ts> = None;
                let mut rebegin_err: Option<LimboError> = None;
                if let Some(slot_opt) = Arc::get_mut(&mut warm).map(Mutex::get_mut) {
                    if let Some(txn) = slot_opt.as_mut() {
                        if txn.can_rebegin_in_place() {
                            match db
                                .rebegin_in_place(
                                    txn,
                                    needs_latest,
                                    for_write && opening == Opening::AutocommitUnsealed,
                                )
                                .and_then(|()| {
                                    self.lift_above_ssi_fast_reads_on(gen, txn, lift_checked)
                                }) {
                                Ok(()) => {
                                    if mode == SyncMode::Off && !for_write {
                                        db.record_unflushed_external(txn.start);
                                    }
                                    if let Some(level) = state.level {
                                        txn.isolate(level.rules());
                                    }
                                    if state.validate_fully {
                                        txn.validate_fully();
                                    }
                                    if header_at != u64::MAX {
                                        txn.schema_seen_by(header_at);
                                    }
                                    rebegun_at = Some(txn.start);
                                }
                                Err(e) => {
                                    rebegin_err = Some(e);
                                }
                            }
                        }
                    }
                }
                if let Some(err) = rebegin_err {
                    // A renewal that failed may leave the transaction pinning its worker slot:
                    // dropping it now releases the slot (`Drop for Txn`), so no low watermark
                    // waits on a connection that holds no transaction.
                    *warm.lock() = None;
                    state.spare_txn = Some(SpareTxn::Empty(warm));
                    return Err(err);
                }
                if let Some(start) = rebegun_at {
                    if let Err(e) = self.settle_before_install_on(gen, state, for_write, start) {
                        *warm.lock() = None;
                        if state.spare_txn.is_none() {
                            state.spare_txn = Some(SpareTxn::Empty(warm));
                        }
                        return Err(e);
                    }
                    state.tx = ActiveTx::Txn(warm.clone());
                    return Ok(warm);
                }
                *warm.lock() = None;
                Some(warm)
            }
            Some(SpareTxn::Empty(empty)) => Some(empty),
            None => None,
        };

        let scratch = match self.scratch.lock().take() {
            Some(s) => s,
            None => match TxnScratch::try_new(db.v.clock.budget()) {
                Ok(s) => s,
                Err(e) => {
                    if let Some(spare) = spare_empty {
                        if state.spare_txn.is_none() {
                            state.spare_txn = Some(SpareTxn::Empty(spare));
                        }
                    }
                    return Err(e);
                }
            },
        };
        let mut began = if needs_latest {
            if for_write && opening == Opening::AutocommitUnsealed {
                db.begin_with_scratch_unsealed(scratch)?
            } else {
                db.begin_with_scratch(scratch)?
            }
        } else {
            db.begin_durable_with_scratch(scratch)?
        };
        self.lift_above_ssi_fast_reads_on(gen, &mut began, lift_checked)?;
        if mode == SyncMode::Off && !for_write {
            db.record_unflushed_external(began.start);
        }
        if let Some(level) = state.level {
            began.isolate(level.rules());
        }
        if state.validate_fully {
            began.validate_fully();
        }
        // Its statements' schema checks are as old as the pager's read they ran in (lane
        // g7s2-19, `AC-NS.2.1`).
        if header_at != u64::MAX {
            began.schema_seen_by(header_at);
        }
        if let Err(e) = self.settle_before_install_on(gen, state, for_write, began.start) {
            drop(began);
            if let Some(spare) = spare_empty {
                if state.spare_txn.is_none() {
                    state.spare_txn = Some(SpareTxn::Empty(spare));
                }
            }
            return Err(e);
        }
        let txn = match spare_empty {
            Some(spare) if Arc::strong_count(&spare) == 1 => {
                *spare.lock() = Some(began);
                spare
            }
            _ => Arc::new(Mutex::new(Some(began))),
        };
        state.tx = ActiveTx::Txn(txn.clone());
        Ok(txn)
    }

    /// Settles a transaction begun at `start` before the connection's state takes it: at `FULL`, a
    /// write's externally owed commits ([`Switch::settle_snapshot_on`]), a read's whole snapshot
    /// ([`Switch::settle_read_unlocked_on`]). The state is unlocked across any wait, so a statement
    /// that began the connection's transaction meanwhile refuses this one rather than be replaced.
    fn settle_before_install_on(
        &self,
        gen: &Generation,
        state: &mut SwitchStateGuard<'_>,
        for_write: bool,
        start: Ts,
    ) -> Result<()> {
        if for_write {
            self.settle_snapshot_on(gen, state, start)?;
        } else {
            self.settle_read_unlocked_on(gen, state, start)?;
        }
        if matches!(state.tx, ActiveTx::None) && self.db_gen.load(Ordering::Acquire) == gen.gen_id {
            self.read_at_on(&gen.db, self.sync_mode(), start);
            Ok(())
        } else {
            Err(LimboError::TxError(
                "versioned storage: another statement began the connection's transaction while this one's snapshot settled".into(),
            ))
        }
    }

    /// Makes durable what the connection's `FULL` snapshot begun at `start` would show undurable
    /// ([`Switch::owed_by_snapshot_on`]) before its first read, the connection's state unlocked
    /// for the wait (T-T1.3.1).
    fn settle_snapshot_on(
        &self,
        gen: &Generation,
        state: &mut SwitchStateGuard<'_>,
        start: Ts,
    ) -> Result<()> {
        match self.owed_by_snapshot_on(&gen.db, start) {
            Some(owed) => {
                state.unlocked(|| self.settle_durable_fence(DurableFence::new(gen.gen_id, owed)))
            }
            None => Ok(()),
        }
    }

    /// Settles every commit the open transaction's snapshot holds on `gen`, as
    /// [`Switch::settle_external_read_on`] settles a read (T-T1.3.1).
    #[inline]
    fn settle_open_snapshot_on(&self, gen: &Generation) -> Result<()> {
        let seen = {
            let state = self.lock_state();
            if self.db_gen.load(Ordering::Acquire) != gen.gen_id {
                return Ok(());
            }
            state.shared_txn().and_then(|txn| {
                txn.lock()
                    .as_ref()
                    .map(|txn| txn.start.max(txn.max_seen_ts()))
            })
        };
        seen.map_or(Ok(()), |seen| self.settle_external_read_on(gen, seen))
    }

    /// Settles every commit the open transaction's snapshot holds, as
    /// [`Switch::settle_external_read`] settles a read (T-T1.3.1): a write's snapshot begins at
    /// `visible` unsettled, so what the write shows before its own commit is durable (a
    /// `RETURNING` row, the rows `changes()` counts in an explicit transaction, a constraint's
    /// refusal) waits here at `FULL` until that snapshot is durable, is owed to the next `FULL`
    /// reader at `OFF`, and at every mode is a dependency of the connection's next answer. A
    /// snapshot at or below `durable_published` costs the state lock and one `Acquire` load.
    pub(crate) fn settle_open_snapshot(&self) -> Result<()> {
        let (gen, seen) = {
            let state = self.lock_state();
            let Some(seen) = state.shared_txn().and_then(|txn| {
                txn.lock()
                    .as_ref()
                    .map(|txn| txn.start.max(txn.max_seen_ts()))
            }) else {
                return Ok(());
            };
            (self.current_gen(), seen)
        };
        self.settle_external_read_on(&gen, seen)
    }

    /// Ensures a `FULL` read at `start` exposes no commit until it is durable on disk
    /// (`AC-NS.2.1`, `T-T1.3.1`). Clean reads at or below `durable_published` return after one
    /// `Acquire` load past the mode check.
    #[inline]
    fn settle_read_ts_on(&self, gen: &Generation, start: Ts) -> Result<()> {
        if self.sync_mode() != SyncMode::Full || start <= gen.db.durable_published() {
            return Ok(());
        }
        self.settle_durable_fence(DurableFence::new(gen.gen_id, start))
    }

    /// [`Switch::settle_read_ts_on`] with the connection's state lock released across any
    /// durability wait.
    #[inline]
    fn settle_read_unlocked_on(
        &self,
        gen: &Generation,
        state: &mut SwitchStateGuard<'_>,
        start: Ts,
    ) -> Result<()> {
        if !self.read_waits_on(&gen.db, start) {
            return Ok(());
        }
        state.unlocked(|| self.settle_durable_fence(DurableFence::new(gen.gen_id, start)))
    }

    /// Whether a `FULL` read at `start` must wait for durability before it reads: its snapshot
    /// holds a commit past `durable_published`.
    #[inline]
    fn read_waits_on(&self, db: &VDatabase, start: Ts) -> bool {
        self.sync_mode() == SyncMode::Full && start > db.durable_published()
    }

    #[inline]
    fn is_ssi_on(&self, db: &VDatabase, state: &SwitchState) -> bool {
        state.level.map_or_else(
            || db.v.validation() == Validation::Ssi,
            |lvl| lvl == Level::Serializable,
        )
    }

    /// A durable snapshot pinned in a worker slot that a clean read-only `FULL` read may take with
    /// no `Txn`, with the SSI sequence its end checks; `None` when it is not safe: when the read
    /// must see past it (strict serializability), or under SSI when it is not a safe snapshot
    /// (Ports & Grittner §4.3).
    #[inline]
    fn pin_safe_durable_on(
        &self,
        gen: &Generation,
        is_ssi: bool,
    ) -> Result<Option<(usize, Snapshot, Option<u64>)>> {
        let db = &gen.db;
        let clock = &db.v.clock;
        let seq_before = if is_ssi {
            Some(clock.out_first_seq())
        } else {
            None
        };
        let raw_hint = self.last_snap_slot.load(Ordering::Relaxed);
        let hint = if raw_hint == usize::MAX {
            None
        } else {
            Some(raw_hint)
        };
        let Some((slot, snap)) = clock.pin_durable_read_snapshot_slot(hint)? else {
            return Ok(None);
        };
        self.last_snap_slot.store(slot, Ordering::Relaxed);
        let mode = self.sync_mode();
        let safe = !(mode != SyncMode::Full || self.has_undurable_read_floor_on(db, snap.start))
            && (!is_ssi
                || (clock.max_out_first_commit_ts() <= snap.start
                    && clock.has_no_older_open_txn(snap.start)));
        if safe {
            return Ok(Some((slot, snap, seq_before)));
        }
        clock.close_snapshot_slot(slot);
        Ok(None)
    }

    /// Resolves cursor [`Access`] for a statement opening a tree: clean read-only autocommit
    /// statements take a zero-`Txn` durable snapshot (`Access::Read(Snapshot)`) when all
    /// strict-serializability and Ports & Grittner §4.3 safe-snapshot conditions hold, eliminating
    /// per-row `txn.lock()` and read-set tracking (`AC-NS.2.1`).
    fn access_for_open_on(
        &self,
        gen: &Generation,
        state: &mut SwitchStateGuard<'_>,
        for_write: bool,
        opening: Opening,
    ) -> Result<Access> {
        if self.db_gen.load(Ordering::Acquire) != gen.gen_id {
            return Err(LimboError::InternalError(
                "versioned storage: generation mismatch while opening cursor access".into(),
            ));
        }
        let db = &gen.db;
        match &state.tx {
            ActiveTx::Txn(_) => {
                return self
                    .txn_locked_on(gen, state, for_write, opening)
                    .map(Access::Write)
            }
            ActiveTx::Speculative(spec) => {
                return Ok(Access::Speculative {
                    snap: spec.snap,
                    overlay: Arc::clone(&spec.overlay),
                });
            }
            ActiveTx::ReadOnlySnap { snap, .. } if !for_write => return Ok(Access::Read(*snap)),
            ActiveTx::ReadOnlySnap {
                pin: ReadOnlySnapPin::PinnedClosure { .. } | ReadOnlySnapPin::BorrowedClosure,
                ..
            } => {
                return Err(LimboError::ReadOnly);
            }
            ActiveTx::ReadOnlySnap {
                pin: ReadOnlySnapPin::Autocommit { slot, .. },
                ..
            } => {
                let slot = *slot;
                state.tx = ActiveTx::None;
                db.v.clock.close_snapshot_slot(slot);
            }
            ActiveTx::None => {}
        }
        if !for_write
            && !opening.in_transaction()
            && state.failed.is_none()
            && state.statements.is_empty()
            && state.named.is_empty()
            && self.sync_mode() == SyncMode::Full
        {
            let is_ssi = self.is_ssi_on(db, state);
            if let Some((slot, snap, ssi_seq_before)) = self.pin_safe_durable_on(gen, is_ssi)? {
                state.tx = ActiveTx::ReadOnlySnap {
                    snap,
                    pin: ReadOnlySnapPin::Autocommit {
                        slot,
                        ssi_seq_before,
                    },
                };
                self.read_at_on(db, SyncMode::Full, snap.start);
                return Ok(Access::Read(snap));
            }
        }
        self.txn_locked_on(gen, state, for_write, opening)
            .map(Access::Write)
    }

    fn txn_on(&self, gen: &Generation) -> Result<SharedTxn> {
        let mut state = self.lock_state();
        self.txn_locked_on(gen, &mut state, true, Opening::InTransaction)
    }

    /// Rebinds a recycled [`VersionedCursor`] in place when it matches `(self.db(), root_page)` at
    /// the current catalog epoch, avoiding heap allocations, `Arc::clone` refcount churn, and
    /// `Descender` inner-page cache rebuilds across `Statement::reset()`. Returns `Ok(true)` when
    /// rebound in place, `Ok(false)` when a fresh cursor must be opened.
    pub(crate) fn try_rebind_cursor(
        &self,
        cursor: &mut VersionedCursor,
        root_page: i64,
        intent: CursorIntent,
        opening: Opening,
    ) -> Result<bool> {
        let tree = tree_of(root_page)?;
        let gen = self.current_gen_fresh();
        let catalog_epoch = gen.db.v.catalog_epoch();
        if !cursor.can_reuse_for(&gen.db, gen.gen_id, tree, catalog_epoch) {
            return Ok(false);
        }
        if intent.mutates_tree() && !self.is_speculative() {
            self.prepare_general_write_tree_on(&gen.db, tree)?;
        }
        let access = {
            let mut state = self.lock_state();
            if self.db_gen.load(Ordering::Acquire) != gen.gen_id {
                return Ok(false);
            }
            self.access_for_open_on(&gen, &mut state, intent.opens_write_txn(), opening)?
        };
        cursor.rebind(access)?;
        Ok(true)
    }

    /// Executes a single-table autocommit `SeekRowid` point lookup directly on the versioned
    /// B-link tree (`AC-NS.2.1`), invoking `decode` on the validated record bytes when found and
    /// non-overflowing. It reads the snapshot the standard path's read would ([`Switch::cursor`]):
    /// at `FULL`, a pinned safe durable snapshot; in the other modes, which never wait on
    /// durability to read, every commit published now, an answer at `OFF` marked externally
    /// visible as [`Switch::own_snapshot_on`] marks it, so a later `FULL` read on any connection
    /// waits for what it showed. Returns [`FastRowidOutcome::Fallback`] whenever any
    /// precondition does not hold (active explicit transaction, a schema cookie that does not
    /// match after the snapshot is pinned, a `FULL` read that must wait on durability,
    /// unsafe SSI snapshot, overflow row, or missing tree) so the caller runs standard VDBE with
    /// zero semantic divergence.
    #[cold]
    #[inline(never)]
    fn pin_latest_read_snapshot_cold(clock: &Clock, slot: usize) -> Result<Option<Snapshot>> {
        clock.pin_leased_latest_read_snapshot(slot)
    }

    #[inline(always)]
    pub(crate) fn read_rowid_point_fast(
        &self,
        spec: FastPointSpec,
        cache: &mut FastRowidCache,
        mut decode: impl FnMut(i64, &[u8], &[(u16, i64)]) -> Result<()>,
    ) -> Result<FastRowidOutcome> {
        let FastPointSpec {
            route,
            schema_cookie,
            key,
            is_postgres,
            max_col_prefix,
        } = spec;
        let mode = self.sync_mode();
        let durable_read = match mode {
            SyncMode::Full => true,
            SyncMode::Off | SyncMode::Deferred | SyncMode::Async => false,
        };
        let (idle_clean, is_ssi) = self.fast_header.fast_flags();
        if !idle_clean {
            return Ok(FastRowidOutcome::Fallback);
        }
        // Borrow this connection's cached `Arc<Generation>` once from `self.gen` (zero
        // `ArcSwap::load()` TLS debt, zero `Arc::clone`, zero idle-statement generation pinning)
        // and execute pinning, post-pin validation, lookup, and unpinning strictly against this
        // single pinned generation.
        let pinned_gen = self.gen.read();
        let pinned_db: &VDatabase = &pinned_gen.db;
        let pinned_gen_id = pinned_gen.gen_id;
        cache.invalidate_if_gen_changed(pinned_gen_id);
        let seq_before = if is_ssi {
            Some(pinned_db.v.clock.out_first_seq())
        } else {
            None
        };
        let Some(slot) = self.acquire_or_reuse_fast_slot(pinned_db, cache) else {
            return Ok(FastRowidOutcome::Fallback);
        };
        #[cfg(test)]
        self.fast_read_paused();
        let pinned = if durable_read {
            pinned_db.v.clock.pin_leased_durable_read_snapshot(slot)?
        } else {
            Self::pin_latest_read_snapshot_cold(&pinned_db.v.clock, slot)?
        };
        let Some(snap) = pinned else {
            return Ok(FastRowidOutcome::Fallback);
        };

        struct LeasedUnpinGuard<'a>(&'a Clock, usize);
        impl Drop for LeasedUnpinGuard<'_> {
            #[inline(always)]
            fn drop(&mut self) {
                self.0.unpin_leased_read_snapshot(self.1);
            }
        }
        let guard = LeasedUnpinGuard(&pinned_db.v.clock, slot);

        // `pin_leased_*` executes a `SeqCst` fence after publishing the slot and `Acquire`-loads
        // the clock floor; paired with `SchemaHeaderWriteGuard`'s pre-commit `SeqCst` odd-mark,
        // `install_snapshot`'s `Release` generation bump, and commit-path `Release` floor stores,
        // this single post-pin `Acquire` check catches concurrent DDL, generation swaps, or
        // undurable read floors without pre-pin loads or cross-clock unpins.
        let safe = self.storage.storage_gen() == pinned_gen_id
            && self.schema_gen_synced.load(Ordering::Acquire) == pinned_gen_id
            && self.storage.schema_cookie_matches(schema_cookie)
            && !(durable_read && self.has_undurable_read_floor_on(pinned_db, snap.start))
            && (!is_ssi || self.ssi_safe_read_snapshot_on(&pinned_gen, snap.start));
        if !safe {
            drop(guard);
            let stale_gen = self.storage.storage_gen() != pinned_gen_id;
            drop(pinned_gen);
            if stale_gen {
                self.refresh_slow();
            }
            return Ok(FastRowidOutcome::Fallback);
        }

        let escrow_pin = if pinned_db.v.has_escrow() {
            Self::route_escrow_read_tree(pinned_db, route)
        } else {
            None
        };
        let outcome = match escrow_pin {
            None => {
                let (outcome, _) = self.read_point_on_route_with_rowid(
                    &pinned_gen,
                    route,
                    (key, max_col_prefix),
                    &snap,
                    cache,
                    |rowid, val_bytes| decode(rowid, val_bytes, &[]),
                )?;
                outcome
            }
            Some((table_tree, read_tree)) => {
                let (outcome, _) = self.read_point_under_escrow(
                    &pinned_gen,
                    route,
                    EscrowPointRead {
                        table_tree,
                        read_tree: &read_tree,
                        key,
                        max_col_prefix,
                        snap: &snap,
                        txn: None,
                        is_postgres,
                    },
                    cache,
                    &mut decode,
                )?;
                outcome
            }
        };
        drop(guard);
        if outcome == FastRowidOutcome::Fallback {
            return Ok(outcome);
        }
        if let Some(before) = seq_before {
            if pinned_db.v.clock.out_first_seq() != before {
                self.refused_on(pinned_db);
                return Err(LimboError::SerializationFailure);
            }
        }
        if durable_read {
            self.record_durable_read_at(snap.start);
        } else {
            if mode == SyncMode::Off {
                pinned_db.record_unflushed_external(snap.start);
            }
            self.read_at_on(pinned_db, mode, snap.start);
        }
        Ok(outcome)
    }

    /// Lock-free 2-hop point lookup through a single-column ascending `BINARY` `KeyOrder::Record`
    /// secondary index (`DirectPlan::SecondaryPointSelect`), returning `Found` for a unique match,
    /// `NotFound` for a proven 0-row miss, or `Fallback` for duplicates/versioned chains.
    pub(crate) fn read_secondary_point_fast(
        &self,
        spec: FastSecondarySpec,
        key: SecondaryKeyRef<'_>,
        cache: &mut FastRowidCache,
        mut decode: impl FnMut(i64, &[u8]) -> Result<()>,
    ) -> Result<FastRowidOutcome> {
        let FastSecondarySpec {
            index_root,
            table_root,
            schema_cookie,
            max_col_prefix,
        } = spec;
        let (Ok(index_tree), Ok(table_tree)) = (tree_of(index_root), tree_of(table_root)) else {
            return Ok(FastRowidOutcome::Fallback);
        };
        let mode = self.sync_mode();
        let durable_read = match mode {
            SyncMode::Full => true,
            SyncMode::Off | SyncMode::Deferred | SyncMode::Async => false,
        };
        let (idle_clean, is_ssi) = self.fast_header.fast_flags();
        if !idle_clean {
            return Ok(FastRowidOutcome::Fallback);
        }
        let pinned_gen = self.gen.read();
        let pinned_db: &VDatabase = &pinned_gen.db;
        let pinned_gen_id = pinned_gen.gen_id;
        cache.invalidate_if_gen_changed(pinned_gen_id);
        let seq_before = if is_ssi {
            Some(pinned_db.v.clock.out_first_seq())
        } else {
            None
        };
        let Some(slot) = self.acquire_or_reuse_fast_slot(pinned_db, cache) else {
            return Ok(FastRowidOutcome::Fallback);
        };
        #[cfg(test)]
        self.fast_read_paused();
        let pinned = if durable_read {
            pinned_db.v.clock.pin_leased_durable_read_snapshot(slot)?
        } else {
            Self::pin_latest_read_snapshot_cold(&pinned_db.v.clock, slot)?
        };
        let Some(snap) = pinned else {
            return Ok(FastRowidOutcome::Fallback);
        };
        struct LeasedUnpinGuard<'a>(&'a Clock, usize);
        impl Drop for LeasedUnpinGuard<'_> {
            #[inline(always)]
            fn drop(&mut self) {
                self.0.unpin_leased_read_snapshot(self.1);
            }
        }
        let guard = LeasedUnpinGuard(&pinned_db.v.clock, slot);
        let safe = self.storage.storage_gen() == pinned_gen_id
            && self.schema_gen_synced.load(Ordering::Acquire) == pinned_gen_id
            && self.storage.schema_cookie_matches(schema_cookie)
            && !(durable_read && self.has_undurable_read_floor_on(pinned_db, snap.start))
            && (!is_ssi || self.ssi_safe_read_snapshot_on(&pinned_gen, snap.start))
            && (!pinned_db.v.has_escrow() || !pinned_db.v.tree_has_escrow(table_tree));
        if !safe {
            drop(guard);
            let stale_gen = self.storage.storage_gen() != pinned_gen_id;
            drop(pinned_gen);
            if stale_gen {
                self.refresh_slow();
            }
            return Ok(FastRowidOutcome::Fallback);
        }
        if !self.ensure_secondary_record_index_tree(&pinned_gen, index_tree, &snap, cache) {
            return Ok(FastRowidOutcome::Fallback);
        }
        let Some(idx_cache) = cache.index.as_mut() else {
            return Ok(FastRowidOutcome::Fallback);
        };
        let Some(idx_vt) = idx_cache
            .vtree
            .as_ref()
            .and_then(|h| h.current(&pinned_db.v, Some(snap.start)))
        else {
            return Ok(FastRowidOutcome::Fallback);
        };
        let mut stack_buf = [0u8; 256];
        let mut heap_probe: Option<ImmutableRecord> = None;
        let probe_bytes: &[u8] = if let Some(len) =
            encode_secondary_probe_stack(key, &mut stack_buf)
        {
            stack_buf.get(..len).unwrap_or_default()
        } else {
            let val_ref = match key {
                SecondaryKeyRef::Text(s) => ValueRef::Text(crate::types::TextRef::new(
                    s,
                    crate::types::TextSubtype::Text,
                )),
                SecondaryKeyRef::Int(v) => ValueRef::Numeric(crate::numeric::Numeric::Integer(v)),
            };
            let rec = ImmutableRecord::build(
                [
                    val_ref,
                    ValueRef::Numeric(crate::numeric::Numeric::Integer(i64::MIN)),
                ],
                take_record_buf(&mut cache.record_buf),
            )?;
            let slot = heap_probe.insert(rec);
            slot.get_payload()
        };
        let target = match key {
            SecondaryKeyRef::Int(v) => super::blink::SecondaryTarget::Int(v),
            SecondaryKeyRef::Text(s) => super::blink::SecondaryTarget::Text(s),
        };
        let probe = idx_vt.probe_secondary_unique_prefix_fast(
            &pinned_db.v.pool,
            &mut idx_cache.descender,
            &snap,
            target,
            probe_bytes,
            |cell_key| match_secondary_record_key(cell_key, key),
        )?;
        if let Some(rec) = heap_probe {
            recycle_record_buf(&mut cache.record_buf, rec);
        }
        let outcome = match probe {
            super::blink::SecondaryPrefixProbe::Absent => FastRowidOutcome::NotFound,
            super::blink::SecondaryPrefixProbe::Fallback => FastRowidOutcome::Fallback,
            super::blink::SecondaryPrefixProbe::UniqueRowid(rowid) => {
                match Self::read_point_on(
                    pinned_db,
                    table_tree,
                    (rowid, max_col_prefix),
                    &snap,
                    cache,
                    |val_bytes| decode(rowid, val_bytes),
                )? {
                    FastRowidOutcome::Found => FastRowidOutcome::Found,
                    FastRowidOutcome::NotFound | FastRowidOutcome::Fallback => {
                        FastRowidOutcome::Fallback
                    }
                }
            }
        };
        drop(guard);
        if outcome == FastRowidOutcome::Fallback {
            return Ok(outcome);
        }
        if let Some(before) = seq_before {
            if pinned_db.v.clock.out_first_seq() != before {
                self.refused_on(pinned_db);
                return Err(LimboError::SerializationFailure);
            }
        }
        if durable_read {
            self.record_durable_read_at(snap.start);
        } else {
            if mode == SyncMode::Off {
                pinned_db.record_unflushed_external(snap.start);
            }
            self.read_at_on(pinned_db, mode, snap.start);
        }
        Ok(outcome)
    }

    fn ensure_secondary_record_index_tree(
        &self,
        gen: &Generation,
        index_tree: u64,
        snap: &Snapshot,
        cache: &mut FastRowidCache,
    ) -> bool {
        if cache.verified_secondary_record_tree == index_tree && index_tree != 0 {
            if let Some(idx_cache) = cache.index.as_ref() {
                if idx_cache.tree_id == index_tree
                    && idx_cache
                        .vtree
                        .as_ref()
                        .is_some_and(|h| h.current(&gen.db.v, Some(snap.start)).is_some())
                {
                    return true;
                }
            }
        }
        Self::ensure_secondary_record_index_tree_cold(gen, index_tree, snap, cache)
    }

    #[cold]
    #[inline(never)]
    fn ensure_secondary_record_index_tree_cold(
        gen: &Generation,
        index_tree: u64,
        snap: &Snapshot,
        cache: &mut FastRowidCache,
    ) -> bool {
        let db = &gen.db;
        let is_eligible = gen
            .orders
            .read()
            .get(&index_tree)
            .and_then(|slot| slot.get_cloned())
            .is_some_and(|order| match order {
                KeyOrder::Record { info, .. } => {
                    info.has_rowid
                        && info.key_info.len() == 2
                        && info.key_info.first().is_some_and(|k| {
                            k.sort_order == amphora_engine_parser::ast::SortOrder::Asc
                                && k.nulls_order.is_none()
                                && matches!(
                                    k.collation,
                                    crate::translate::collate::CollationSeq::Unset
                                        | crate::translate::collate::CollationSeq::Binary
                                )
                        })
                        && info.key_info.get(1).is_some_and(|k| {
                            k.sort_order == amphora_engine_parser::ast::SortOrder::Asc
                                && k.nulls_order.is_none()
                        })
                }
                _ => false,
            });
        if !is_eligible {
            return false;
        }
        let Ok(vt) = db.v.tree_arc(index_tree, snap) else {
            return false;
        };
        let valid = vt.current(&db.v, Some(snap.start)).is_some();
        let idx_cache = cache
            .index
            .get_or_insert_with(|| Box::new(FastIndexCache::default()));
        idx_cache.tree_id = index_tree;
        idx_cache.vtree = Some(vt);
        idx_cache.descender = Descender::new();
        if valid {
            cache.verified_secondary_record_tree = index_tree;
        }
        valid
    }

    /// Pins the table's lock-free [`EscrowReadTree`] when `route`'s table holds any active,
    /// quiesced, or pre-drop escrow entries (`None` when the table is not escrowed).
    #[cold]
    #[inline(never)]
    fn route_escrow_read_tree(
        db: &VDatabase,
        route: PointLookupRoute,
    ) -> Option<(u64, Arc<super::version::EscrowReadTree>)> {
        let (PointLookupRoute::Rowid { table_root }
        | PointLookupRoute::UniqueIntIndex { table_root, .. }) = route;
        let table_tree = tree_of(table_root).ok()?;
        db.v.tree_escrow_read_snapshot(table_tree)
            .map(|read_tree| (table_tree, read_tree))
    }

    #[inline]
    fn escrow_overrides_for_read_tree(
        db: &VDatabase,
        read_tree: &super::version::EscrowReadTree,
        table_tree: u64,
        rowid8: &[u8; 8],
        snap_start: Ts,
        txn: Option<(&SharedTxn, u64)>,
        is_postgres: bool,
    ) -> Result<SmallVec<[(u16, i64); 2]>> {
        let on_overflow = |domain| {
            if is_postgres {
                PgIntDomain::from_escrow_domain(domain).overflow_error()
            } else {
                LimboError::IntegerOverflow
            }
        };
        match txn {
            Some((shared, txn_id)) => {
                let mut guard = shared.lock();
                let txn_ref = guard.as_mut().filter(|t| t.id == txn_id).ok_or_else(|| {
                    LimboError::TxError(
                        "versioned storage: transaction ended during point read".into(),
                    )
                })?;
                db.v.escrow_overrides_from_tree(
                    read_tree,
                    table_tree,
                    rowid8,
                    snap_start,
                    Some(txn_ref),
                    on_overflow,
                )
            }
            None => db.v.escrow_overrides_from_tree(
                read_tree,
                table_tree,
                rowid8,
                snap_start,
                None,
                on_overflow,
            ),
        }
    }

    #[inline]
    fn recycle_escrow_row_buf(cache: &mut FastRowidCache, mut buf: Vec<u8>) {
        if buf.capacity() > RETAINED_ROW_BUF_BYTES {
            buf.clear();
            buf.shrink_to(super::page::MAX_CELL);
        }
        cache.escrow_row_buf = buf;
    }

    /// Point read in a table holding escrow slots: probes `read_tree` row presence first so
    /// non-escrowed rows decode directly from B-link `val_bytes` with 0 heap allocations; when
    /// the row *is* escrowed, copies into reusable `cache.escrow_row_buf` and evaluates escrow
    /// overrides strictly after optimistic leaf seqlock validation.
    #[cold]
    #[inline(never)]
    fn read_point_under_escrow(
        &self,
        gen: &Generation,
        route: PointLookupRoute,
        req: EscrowPointRead<'_>,
        cache: &mut FastRowidCache,
        decode: &mut PointDecode<'_>,
    ) -> Result<(FastRowidOutcome, Option<i64>)> {
        let EscrowPointRead {
            table_tree,
            read_tree,
            key,
            max_col_prefix,
            snap,
            txn,
            is_postgres,
        } = req;
        if matches!(route, PointLookupRoute::Rowid { .. }) {
            let key8 = rowid_key(key);
            if !read_tree.row_has_escrow_at(&key8, snap.start) {
                return self.read_point_on_route_with_rowid(
                    gen,
                    route,
                    (key, max_col_prefix),
                    snap,
                    cache,
                    |rowid, val_bytes| decode(rowid, val_bytes, &[]),
                );
            }
        }
        let mut escrow_buf = std::mem::take(&mut cache.escrow_row_buf);
        let mut found_rowid = key;
        let mut row_escrowed = false;
        let read_res = self.read_point_on_route_with_rowid(
            gen,
            route,
            (key, max_col_prefix),
            snap,
            cache,
            |rowid, val_bytes| {
                found_rowid = rowid;
                let rowid8 = rowid_key(rowid);
                if read_tree.row_has_escrow_at(&rowid8, snap.start) {
                    row_escrowed = true;
                    escrow_buf.clear();
                    escrow_buf.extend_from_slice(val_bytes);
                    Ok(())
                } else {
                    row_escrowed = false;
                    decode(rowid, val_bytes, &[])
                }
            },
        );
        let (outcome, resolved_rowid) = match read_res {
            Ok(pair) => pair,
            Err(err) => {
                Self::recycle_escrow_row_buf(cache, escrow_buf);
                return Err(err);
            }
        };
        if outcome == FastRowidOutcome::Found && row_escrowed {
            let rowid8 = rowid_key(found_rowid);
            let overrides_res = Self::escrow_overrides_for_read_tree(
                &gen.db,
                read_tree,
                table_tree,
                &rowid8,
                snap.start,
                txn,
                is_postgres,
            );
            let decode_res = match overrides_res {
                Ok(overrides) => decode(found_rowid, &escrow_buf, &overrides),
                Err(err) => Err(err),
            };
            Self::recycle_escrow_row_buf(cache, escrow_buf);
            decode_res?;
        } else {
            Self::recycle_escrow_row_buf(cache, escrow_buf);
        }
        Ok((outcome, resolved_rowid))
    }

    #[inline]
    fn acquire_or_reuse_fast_slot(
        &self,
        db: &VDatabase,
        cache: &mut FastRowidCache,
    ) -> Option<usize> {
        if let Some((_, slot)) = cache.leased_slot.as_ref() {
            return Some(*slot);
        }
        self.acquire_fast_slot_slow(db, cache)
    }

    #[cold]
    #[inline(never)]
    fn acquire_fast_slot_slow(&self, db: &VDatabase, cache: &mut FastRowidCache) -> Option<usize> {
        let workers = db.v.clock.snap_workers();
        let raw_hint = self.last_snap_slot.load(Ordering::Relaxed);
        let hint = if raw_hint == usize::MAX {
            None
        } else {
            Some(raw_hint)
        };
        let acquired = db.v.clock.acquire_leased_read_slot(hint).ok()?;
        self.last_snap_slot.store(acquired, Ordering::Relaxed);
        cache.leased_slot = Some((Arc::clone(workers), acquired));
        Some(acquired)
    }

    /// Cheap pre-check before opening a pager read transaction for statement #1 inside an explicit
    /// `BEGIN` block (`Statement::fast_point_eligibility`).
    #[inline]
    pub(crate) fn can_fast_read_in_txn(&self, schema_cookie: u32) -> bool {
        if !self.schema_cookie_matches(schema_cookie) {
            return false;
        }
        let state = self.lock_state();
        !matches!(
            state.tx,
            ActiveTx::ReadOnlySnap { .. } | ActiveTx::Speculative(_)
        ) && state.failed.is_none()
            && state.made.is_empty()
            && state.dropped.is_empty()
            && state.undone.is_empty()
    }

    /// Rolls back a newly opened transaction on a non-error fallback unwind, propagating any
    /// rollback failure directly to the caller (`CLAUDE.md §3`).
    #[inline]
    fn rollback_opened_for_fallback_on(&self, gen: &Generation, opened: bool) -> Result<()> {
        if opened {
            let _ = self.end_with_gen(gen, true, false)?;
        }
        Ok(())
    }

    /// Rolls back a newly opened transaction while unwinding an already-failed operation on `gen`,
    /// logging any secondary rollback failure via structured tracing without masking the primary
    /// error (`CLAUDE.md §3`).
    #[cold]
    fn rollback_opened_after_error_on(
        &self,
        gen: &Generation,
        opened: bool,
        context: &'static str,
    ) {
        if opened {
            if let Err(error) = self.end_with_gen(gen, true, false) {
                tracing::warn!(
                    target: "amphora.versioned",
                    event = "rollback_failed",
                    context,
                    %error,
                    "failed to roll back newly opened fast-read transaction while unwinding error"
                );
            }
        }
    }

    /// Rolls back a newly opened transaction while unwinding an already-failed operation, logging
    /// any secondary rollback failure via structured tracing without masking the primary error
    /// (`CLAUDE.md §3`).
    #[cold]
    pub(crate) fn rollback_opened_after_error(&self, opened: bool, context: &'static str) {
        if opened {
            let gen = self.current_gen();
            self.rollback_opened_after_error_on(&gen, true, context);
        }
    }

    /// Records snapshot durability dependencies for a batch once any row is about to be emitted
    /// (or when an all-miss batch completes), enforcing `T-T1.3.1` even on mid-batch errors.
    #[inline]
    fn record_batch_durability_on(&self, db: &VDatabase, mode: SyncMode, ts: Ts) {
        if mode == SyncMode::Off {
            db.record_unflushed_external(ts);
        }
        self.read_at_on(db, mode, ts);
    }

    /// Resolves (or lazily opens for statement #1 of an explicit `BEGIN`) the active
    /// [`SharedTxn`] snapshot on `gen`, settling any unsettled `FULL` snapshot and re-validating
    /// `schema_cookie` after snapshot pinning. Rolls back any newly opened transaction on decline
    /// or failure so callers never observe a half-open state.
    fn prepare_txn_fast_read_on(
        &self,
        gen: &Generation,
        schema_cookie: u32,
    ) -> Result<Option<PreparedTxnRead>> {
        if !self.schema_cookie_matches_pinned(schema_cookie) {
            return Ok(None);
        }
        let (shared, opened_txn) = {
            let mut state = self.lock_state();
            if self.db_gen.load(Ordering::Acquire) != gen.gen_id
                || matches!(
                    state.tx,
                    ActiveTx::ReadOnlySnap { .. } | ActiveTx::Speculative(_)
                )
                || state.failed.is_some()
                || !state.made.is_empty()
                || !state.dropped.is_empty()
                || !state.undone.is_empty()
            {
                return Ok(None);
            }
            match &state.tx {
                ActiveTx::Txn(txn) => (txn.clone(), false),
                ActiveTx::None => (
                    self.txn_locked_on(gen, &mut state, false, Opening::InTransaction)?,
                    true,
                ),
                ActiveTx::ReadOnlySnap { .. } | ActiveTx::Speculative(_) => return Ok(None),
            }
        };
        let (txn_id, snap, seen, tracks_reads, holds_escrow) = {
            let guard = shared.lock();
            let Some(txn) = guard.as_ref() else {
                drop(guard);
                self.rollback_opened_for_fallback_on(gen, opened_txn)?;
                return Ok(None);
            };
            if txn.has_buffered_writes() || txn.takes_unsealed_renewal() {
                drop(guard);
                self.rollback_opened_for_fallback_on(gen, opened_txn)?;
                return Ok(None);
            }
            (
                txn.id,
                txn.snapshot(),
                txn.start.max(txn.max_seen_ts()),
                txn.tracks_reads(),
                txn.holds_escrow(),
            )
        };
        if self.read_waits_on(&gen.db, seen) {
            if let Err(e) = self.settle_durable_fence(DurableFence::new(gen.gen_id, seen)) {
                self.rollback_opened_after_error_on(
                    gen,
                    opened_txn,
                    "prepare_txn_fast_read_settle",
                );
                return Err(e);
            }
            let still_open = {
                let state = self.lock_state();
                matches!(&state.tx, ActiveTx::Txn(cur) if Arc::ptr_eq(cur, &shared))
                    && shared.lock().as_ref().is_some_and(|txn| txn.id == txn_id)
            };
            if !still_open {
                self.rollback_opened_after_error_on(gen, opened_txn, "prepare_txn_fast_read_ended");
                return Err(LimboError::TxError(
                    "versioned storage: the connection's transaction ended while a read waited for its snapshot to be durable".into(),
                ));
            }
        }
        if !self.schema_cookie_matches_pinned(schema_cookie) {
            self.rollback_opened_for_fallback_on(gen, opened_txn)?;
            return Ok(None);
        }
        Ok(Some(PreparedTxnRead {
            shared,
            txn_id,
            snap,
            seen,
            tracks_reads,
            holds_escrow,
            opened_txn,
        }))
    }

    #[inline]
    fn record_point_read_on_txn_on(
        db: &VDatabase,
        txn: &mut Txn,
        route: PointLookupRoute,
        key: i64,
        found_rowid: Option<i64>,
    ) -> Result<()> {
        match route {
            PointLookupRoute::Rowid { table_root } => {
                let tree = tree_of(table_root)?;
                let key8 = rowid_key(key);
                db.v.keep_point(txn, tree, &key8)
            }
            PointLookupRoute::UniqueIntIndex {
                index_root,
                table_root,
            } => {
                let index_tree = tree_of(index_root)?;
                let key8 = rowid_key(key);
                db.v.keep_point(txn, index_tree, &key8)?;
                if let Some(rowid) = found_rowid {
                    let table_tree = tree_of(table_root)?;
                    let rowid8 = rowid_key(rowid);
                    db.v.keep_point(txn, table_tree, &rowid8)?;
                }
                Ok(())
            }
        }
    }

    /// Executes a single-table point lookup inside an active explicit (or pipelined) transaction
    /// directly on the transaction's already-pinned MVCC snapshot (`snap.own = Some(txn.id)`),
    /// seeing in-place own-writes and savepoint rollbacks accurately, recording exact `keep_point`
    /// read tracking whenever `txn.tracks_reads()` holds (SSI / Precision), and advancing
    /// `last_read_snapshot_ts` / `last_dependency_ts` identically to VDBE. Returns `(outcome,
    /// opened_txn)` so the caller can atomically roll back a statement-#1 open on interrupt.
    pub(crate) fn read_rowid_point_in_txn(
        &self,
        spec: FastPointSpec,
        cache: &mut FastRowidCache,
        mut decode: impl FnMut(i64, &[u8], &[(u16, i64)]) -> Result<()>,
    ) -> Result<(FastRowidOutcome, bool)> {
        let FastPointSpec {
            route,
            schema_cookie,
            key,
            is_postgres,
            max_col_prefix,
        } = spec;
        let pinned_gen = self.current_gen_fresh();
        cache.invalidate_if_gen_changed(pinned_gen.gen_id);
        let Some(prep) = self.prepare_txn_fast_read_on(&pinned_gen, schema_cookie)? else {
            return Ok((FastRowidOutcome::Fallback, false));
        };
        let table_tree = match route {
            PointLookupRoute::Rowid { table_root }
            | PointLookupRoute::UniqueIntIndex { table_root, .. } => match tree_of(table_root) {
                Ok(t) => t,
                Err(_) => {
                    self.rollback_opened_for_fallback_on(&pinned_gen, prep.opened_txn)?;
                    return Ok((FastRowidOutcome::Fallback, false));
                }
            },
        };
        let escrow_tree = if pinned_gen.db.v.has_escrow() {
            pinned_gen.db.v.tree_escrow_read_snapshot(table_tree)
        } else {
            None
        };
        let txn_for_escrow =
            (prep.holds_escrow || prep.tracks_reads).then_some((&prep.shared, prep.txn_id));
        let read_res = match escrow_tree.as_deref() {
            None => self.read_point_on_route_with_rowid(
                &pinned_gen,
                route,
                (key, max_col_prefix),
                &prep.snap,
                cache,
                |rowid, val_bytes| decode(rowid, val_bytes, &[]),
            ),
            Some(read_tree) => self.read_point_under_escrow(
                &pinned_gen,
                route,
                EscrowPointRead {
                    table_tree,
                    read_tree,
                    key,
                    max_col_prefix,
                    snap: &prep.snap,
                    txn: txn_for_escrow,
                    is_postgres,
                },
                cache,
                &mut decode,
            ),
        };
        let (outcome, found_rowid) = match read_res {
            Ok((FastRowidOutcome::Fallback, _)) => {
                self.rollback_opened_for_fallback_on(&pinned_gen, prep.opened_txn)?;
                return Ok((FastRowidOutcome::Fallback, false));
            }
            Ok(pair) => pair,
            Err(err) => {
                self.rollback_opened_after_error_on(
                    &pinned_gen,
                    prep.opened_txn,
                    "read_rowid_point_in_txn",
                );
                return Err(err);
            }
        };
        if prep.tracks_reads {
            let tracked = {
                let mut guard = prep.shared.lock();
                match guard.as_mut() {
                    Some(txn) if txn.id == prep.txn_id => Self::record_point_read_on_txn_on(
                        &pinned_gen.db,
                        txn,
                        route,
                        key,
                        found_rowid,
                    ),
                    _ => Err(LimboError::TxError(
                        "versioned storage: transaction ended during point read".into(),
                    )),
                }
            };
            if let Err(err) = tracked {
                self.rollback_opened_after_error_on(
                    &pinned_gen,
                    prep.opened_txn,
                    "read_rowid_point_in_txn_track",
                );
                return Err(err);
            }
        }
        let mode = self.sync_mode();
        if mode == SyncMode::Off {
            pinned_gen.db.record_unflushed_external(prep.seen);
        }
        self.read_at_on(&pinned_gen.db, mode, prep.seen);
        Ok((outcome, prep.opened_txn))
    }

    /// Executes a batch of integer point lookups for `spec.keys` against ONE pinned snapshot
    /// (either an autocommit leased snapshot or the connection's active explicit transaction
    /// snapshot) using staged hardware-derived B-link waves (`blink::Tree::route_batch_u64` +
    /// `probe_routed_u64_with`), streaming each hit to
    /// `on_row(key_idx, key, rowid, record_bytes, escrow_overrides)` in strict ascending `key_idx`
    /// order. Pins `Option<Arc<EscrowReadTree>>` once per batch.
    pub(crate) fn read_rowid_point_batch_fast(
        &self,
        spec: FastBatchSpec<'_>,
        cache: &mut FastRowidCache,
        row_buf: &mut Vec<u8>,
        is_interrupted: &dyn Fn() -> bool,
        mut on_txn_ready: impl FnMut(bool),
        on_row: impl FnMut(usize, i64, i64, &[u8], &[(u16, i64)]) -> Result<()>,
    ) -> Result<BatchPointOutcome> {
        let FastBatchSpec {
            in_txn,
            is_postgres,
            route,
            schema_cookie,
            keys,
        } = spec;
        let table_tree = match route {
            PointLookupRoute::Rowid { table_root }
            | PointLookupRoute::UniqueIntIndex { table_root, .. } => match tree_of(table_root) {
                Ok(t) => t,
                Err(_) => return Ok(BatchPointOutcome::Fallback),
            },
        };
        let mut on_row = on_row;
        if in_txn {
            let pinned_gen = self.current_gen_fresh();
            cache.invalidate_if_gen_changed(pinned_gen.gen_id);
            let Some(prep) = self.prepare_txn_fast_read_on(&pinned_gen, schema_cookie)? else {
                return Ok(BatchPointOutcome::Fallback);
            };
            if !self.ensure_route_trees(&pinned_gen, route, &prep.snap, cache) {
                self.rollback_opened_for_fallback_on(&pinned_gen, prep.opened_txn)?;
                return Ok(BatchPointOutcome::Fallback);
            }
            if is_interrupted() {
                self.rollback_opened_after_error_on(
                    &pinned_gen,
                    prep.opened_txn,
                    "read_rowid_point_batch_fast_interrupt",
                );
                return Err(LimboError::Interrupt);
            }
            on_txn_ready(prep.opened_txn);
            let escrow_tree = if pinned_gen.db.v.has_escrow() {
                pinned_gen.db.v.tree_escrow_read_snapshot(table_tree)
            } else {
                None
            };
            let track = prep.tracks_reads.then_some((&prep.shared, prep.txn_id));
            let escrow_txn = prep.holds_escrow.then_some((&prep.shared, prep.txn_id));
            let mode = self.sync_mode();
            let mut recorded_durability = false;
            let found = self.read_point_batch_on_route(
                &pinned_gen,
                BatchExecCtx {
                    route,
                    keys,
                    snap: &prep.snap,
                    track,
                    escrow_txn,
                    is_postgres,
                    escrow_tree,
                    ssi_seq_before: None,
                    is_interrupted,
                },
                cache,
                row_buf,
                |key_idx, key, rowid, record_bytes, overrides| {
                    if !recorded_durability {
                        recorded_durability = true;
                        self.record_batch_durability_on(&pinned_gen.db, mode, prep.seen);
                    }
                    on_row(key_idx, key, rowid, record_bytes, overrides)
                },
            )?;
            if !recorded_durability {
                self.record_batch_durability_on(&pinned_gen.db, mode, prep.seen);
            }
            return Ok(BatchPointOutcome::Served { found });
        }

        let mode = self.sync_mode();
        let durable_read = match mode {
            SyncMode::Full => true,
            SyncMode::Off | SyncMode::Deferred | SyncMode::Async => false,
        };
        let (idle_clean, is_ssi) = self.fast_header.fast_flags();
        if !idle_clean {
            return Ok(BatchPointOutcome::Fallback);
        }
        let pinned_gen = self.gen.read();
        let pinned_db: &VDatabase = &pinned_gen.db;
        let pinned_gen_id = pinned_gen.gen_id;
        cache.invalidate_if_gen_changed(pinned_gen_id);
        let seq_before = is_ssi.then(|| pinned_db.v.clock.out_first_seq());
        let Some(slot) = self.acquire_or_reuse_fast_slot(pinned_db, cache) else {
            return Ok(BatchPointOutcome::Fallback);
        };
        #[cfg(test)]
        self.fast_read_paused();
        let pinned = if durable_read {
            pinned_db.v.clock.pin_leased_durable_read_snapshot(slot)?
        } else {
            Self::pin_latest_read_snapshot_cold(&pinned_db.v.clock, slot)?
        };
        let Some(snap) = pinned else {
            return Ok(BatchPointOutcome::Fallback);
        };

        struct LeasedUnpinGuard<'a>(&'a Clock, usize);
        impl Drop for LeasedUnpinGuard<'_> {
            #[inline(always)]
            fn drop(&mut self) {
                self.0.unpin_leased_read_snapshot(self.1);
            }
        }
        let guard = LeasedUnpinGuard(&pinned_db.v.clock, slot);

        let safe = self.storage.storage_gen() == pinned_gen_id
            && self.schema_gen_synced.load(Ordering::Acquire) == pinned_gen_id
            && self.storage.schema_cookie_matches(schema_cookie)
            && !(durable_read
                && (self.sync_mode() != SyncMode::Full
                    || self.has_undurable_read_floor_on(pinned_db, snap.start)))
            && (!is_ssi || self.ssi_safe_read_snapshot_on(&pinned_gen, snap.start));
        if !safe {
            drop(guard);
            let stale_gen = self.storage.storage_gen() != pinned_gen_id;
            drop(pinned_gen);
            if stale_gen {
                self.refresh_slow();
            }
            return Ok(BatchPointOutcome::Fallback);
        }
        if !self.ensure_route_trees(&pinned_gen, route, &snap, cache) {
            return Ok(BatchPointOutcome::Fallback);
        }
        let escrow_tree = if pinned_db.v.has_escrow() {
            pinned_db.v.tree_escrow_read_snapshot(table_tree)
        } else {
            None
        };

        let mut recorded_durability = false;
        let found = self.read_point_batch_on_route(
            &pinned_gen,
            BatchExecCtx {
                route,
                keys,
                snap: &snap,
                track: None,
                escrow_txn: None,
                is_postgres,
                escrow_tree,
                ssi_seq_before: seq_before,
                is_interrupted,
            },
            cache,
            row_buf,
            |key_idx, key, rowid, record_bytes, overrides| {
                if !recorded_durability {
                    recorded_durability = true;
                    if durable_read {
                        self.record_durable_read_at(snap.start);
                    } else {
                        if mode == SyncMode::Off {
                            pinned_db.record_unflushed_external(snap.start);
                        }
                        self.read_at_on(pinned_db, mode, snap.start);
                    }
                }
                on_row(key_idx, key, rowid, record_bytes, overrides)
            },
        )?;
        drop(guard);
        if let Some(before) = seq_before {
            if pinned_db.v.clock.out_first_seq() != before {
                self.refused_on(pinned_db);
                return Err(LimboError::SerializationFailure);
            }
        }
        if !recorded_durability {
            if durable_read {
                self.record_durable_read_at(snap.start);
            } else {
                if mode == SyncMode::Off {
                    pinned_db.record_unflushed_external(snap.start);
                }
                self.read_at_on(pinned_db, mode, snap.start);
            }
        }
        Ok(BatchPointOutcome::Served { found })
    }

    /// Ensures the cached [`HeldTree`] handle(s) for `route` are valid at `snap` (and, for 2-hop
    /// routes, verifies `KeyOrder::UniqueIntBe8` on the index tree) BEFORE a batch emits any row.
    fn ensure_route_trees(
        &self,
        gen: &Generation,
        route: PointLookupRoute,
        snap: &Snapshot,
        cache: &mut FastRowidCache,
    ) -> bool {
        match route {
            PointLookupRoute::Rowid { table_root } => {
                let Ok(tree) = tree_of(table_root) else {
                    return false;
                };
                self.ensure_table_tree(&gen.db, tree, snap, cache)
            }
            PointLookupRoute::UniqueIntIndex {
                index_root,
                table_root,
            } => {
                let (Ok(index_tree), Ok(table_tree)) = (tree_of(index_root), tree_of(table_root))
                else {
                    return false;
                };
                self.ensure_index_tree(gen, index_tree, snap, cache)
                    && self.ensure_table_tree(&gen.db, table_tree, snap, cache)
            }
        }
    }

    #[inline]
    fn ensure_table_tree(
        &self,
        db: &VDatabase,
        tree: u64,
        snap: &Snapshot,
        cache: &mut FastRowidCache,
    ) -> bool {
        Self::ensure_table_tree_parts(
            db,
            tree,
            snap,
            &mut cache.tree_id,
            &mut cache.vtree,
            &mut cache.descender,
        )
    }

    #[inline]
    fn ensure_table_tree_parts(
        db: &VDatabase,
        tree: u64,
        snap: &Snapshot,
        tree_id: &mut u64,
        vtree: &mut Option<HeldTree>,
        descender: &mut Descender,
    ) -> bool {
        if *tree_id == tree
            && vtree
                .as_ref()
                .is_some_and(|h| h.current(&db.v, Some(snap.start)).is_some())
        {
            return true;
        }
        Self::ensure_table_tree_cold(db, tree, snap, tree_id, vtree, descender)
    }

    #[cold]
    #[inline(never)]
    fn ensure_table_tree_cold(
        db: &VDatabase,
        tree: u64,
        snap: &Snapshot,
        tree_id: &mut u64,
        vtree: &mut Option<HeldTree>,
        descender: &mut Descender,
    ) -> bool {
        let Ok(vt) = db.v.tree_arc(tree, snap) else {
            return false;
        };
        let valid = vt.current(&db.v, Some(snap.start)).is_some();
        *tree_id = tree;
        *vtree = Some(vt);
        *descender = Descender::new();
        valid
    }

    #[inline]
    fn ensure_index_tree(
        &self,
        gen: &Generation,
        index_tree: u64,
        snap: &Snapshot,
        cache: &mut FastRowidCache,
    ) -> bool {
        if let Some(idx_cache) = cache.index.as_ref() {
            if idx_cache.tree_id == index_tree
                && idx_cache
                    .vtree
                    .as_ref()
                    .is_some_and(|h| h.current(&gen.db.v, Some(snap.start)).is_some())
            {
                return true;
            }
        }
        Self::ensure_index_tree_cold(gen, index_tree, snap, cache)
    }

    #[cold]
    #[inline(never)]
    fn ensure_index_tree_cold(
        gen: &Generation,
        index_tree: u64,
        snap: &Snapshot,
        cache: &mut FastRowidCache,
    ) -> bool {
        let db = &gen.db;
        let idx_cache = cache
            .index
            .get_or_insert_with(|| Box::new(FastIndexCache::default()));
        let is_unique_int = gen
            .orders
            .read()
            .get(&index_tree)
            .and_then(|slot| slot.get_cloned())
            .is_some_and(|order| matches!(order, KeyOrder::UniqueIntBe8(_)));
        if !is_unique_int {
            return false;
        }
        let Ok(vt) = db.v.tree_arc(index_tree, snap) else {
            return false;
        };
        let valid = vt.current(&db.v, Some(snap.start)).is_some();
        idx_cache.tree_id = index_tree;
        idx_cache.vtree = Some(vt);
        idx_cache.descender = Descender::new();
        valid
    }

    /// Joins overflow chunks into `row_buf` for an inline cell prefix that reached
    /// `overflow::inline_len`, evaluates any escrow overrides post-join, invokes `on_row`, and
    /// contracts `row_buf` under CLRS §17.4 so a rare large row does not bloat statement buffers.
    #[cold]
    fn finish_overflow_batch_row(
        db: &VDatabase,
        d: &mut Descender,
        ovf: OverflowBatchRow<'_>,
        row_buf: &mut Vec<u8>,
        on_row: &mut impl FnMut(usize, i64, i64, &[u8], &[(u16, i64)]) -> Result<()>,
    ) -> Result<()> {
        db.join(d, ovf.snap, ovf.table_tree, ovf.key8, row_buf)?;
        let res = match ovf
            .escrow_tree
            .filter(|rt| rt.row_has_escrow_at(ovf.key8, ovf.snap.start))
        {
            Some(rt) => match Self::escrow_overrides_for_read_tree(
                db,
                rt,
                ovf.table_tree,
                ovf.key8,
                ovf.snap.start,
                ovf.txn,
                ovf.is_postgres,
            ) {
                Ok(overrides) => on_row(ovf.key_idx, ovf.key, ovf.rowid, row_buf, &overrides),
                Err(err) => Err(err),
            },
            None => on_row(ovf.key_idx, ovf.key, ovf.rowid, row_buf, &[]),
        };
        if row_buf.capacity() > RETAINED_ROW_BUF_BYTES {
            row_buf.clear();
            row_buf.shrink_to(super::page::MAX_CELL);
        }
        res
    }

    fn read_point_batch_on_route(
        &self,
        gen: &Generation,
        ctx: BatchExecCtx<'_>,
        cache: &mut FastRowidCache,
        row_buf: &mut Vec<u8>,
        mut on_row: impl FnMut(usize, i64, i64, &[u8], &[(u16, i64)]) -> Result<()>,
    ) -> Result<usize> {
        let db = &gen.db;
        let BatchExecCtx {
            route,
            keys,
            snap,
            track,
            escrow_txn,
            is_postgres,
            escrow_tree,
            ssi_seq_before,
            is_interrupted,
        } = ctx;
        let escrow_tree_ref = escrow_tree.as_deref();
        if keys.is_empty() {
            return Ok(0);
        }
        let wave_width = batch_wave_width();
        let mut found_total = 0usize;
        match route {
            PointLookupRoute::Rowid { table_root } => {
                let table_tree = tree_of(table_root)?;
                let Some(tbl_vt) = cache
                    .vtree
                    .as_ref()
                    .and_then(|h| h.current(&db.v, Some(snap.start)))
                else {
                    return Err(LimboError::InternalError(
                        "versioned storage: batch table tree missing after check".into(),
                    ));
                };
                let mut keys_be = [0u64; MAX_BATCH_WAVE];
                let mut routes = [WaveRoute::default(); MAX_BATCH_WAVE];
                let mut refreshed = [None; MAX_BATCH_WAVE];

                let mut base = 0usize;
                while base < keys.len() {
                    if is_interrupted() {
                        return Err(LimboError::Interrupt);
                    }
                    if let Some(before) = ssi_seq_before {
                        if db.v.clock.out_first_seq() != before {
                            self.refused_on(db);
                            return Err(LimboError::SerializationFailure);
                        }
                    }
                    let end = base.saturating_add(wave_width).min(keys.len());
                    let wave_keys = keys.get(base..end).ok_or_else(|| {
                        LimboError::InternalError(
                            "versioned storage: batch wave slice out of bounds".into(),
                        )
                    })?;
                    let w = wave_keys.len();
                    for (slot, &k) in keys_be.iter_mut().take(w).zip(wave_keys.iter()) {
                        *slot = u64::from_be_bytes(rowid_key(k));
                    }
                    if let Some((shared, txn_id)) = track {
                        let mut guard = shared.lock();
                        let txn = guard.as_mut().filter(|t| t.id == txn_id).ok_or_else(|| {
                            LimboError::TxError(
                                "versioned storage: transaction ended during batch read".into(),
                            )
                        })?;
                        for &k in wave_keys {
                            let key8 = rowid_key(k);
                            db.v.keep_point(txn, table_tree, &key8)?;
                        }
                    }
                    let keys_be_slice = keys_be.get(..w).ok_or_else(|| {
                        LimboError::InternalError(
                            "versioned storage: batch key buffer shorter than wave".into(),
                        )
                    })?;
                    let routes_slice = routes.get_mut(..w).ok_or_else(|| {
                        LimboError::InternalError(
                            "versioned storage: batch route buffer shorter than wave".into(),
                        )
                    })?;
                    tbl_vt.tree().route_batch_u64(
                        &db.v.pool,
                        &mut cache.descender,
                        keys_be_slice,
                        routes_slice,
                    )?;
                    let mut prev_leaf: u64 = 0;
                    let mut prev_fid: Option<super::seqlock_pool::FrameId> = None;
                    for i in 0..w {
                        let &key = wave_keys.get(i).ok_or_else(|| {
                            LimboError::InternalError(
                                "versioned storage: batch wave key index out of bounds".into(),
                            )
                        })?;
                        let mut route_i = routes.get(i).copied().ok_or_else(|| {
                            LimboError::InternalError(
                                "versioned storage: batch wave route index out of bounds".into(),
                            )
                        })?;
                        if route_i.leaf_hint.is_none()
                            && route_i.leaf_page != 0
                            && route_i.leaf_page == prev_leaf
                        {
                            route_i.leaf_hint = prev_fid;
                        }
                        let key_idx = base.saturating_add(i);
                        let key8 = rowid_key(key);
                        let mut overflowed = false;
                        let (probe, fid) = tbl_vt.tree().probe_routed_u64_with(
                            &db.v.pool,
                            &mut cache.descender,
                            &route_i,
                            snap.start,
                            |val_bytes| {
                                if overflow::continues(&key8, val_bytes) {
                                    row_buf.clear();
                                    row_buf.extend_from_slice(val_bytes);
                                    overflowed = true;
                                    Ok(())
                                } else if let Some(rt) = escrow_tree_ref
                                    .filter(|rt| rt.row_has_escrow_at(&key8, snap.start))
                                {
                                    let overrides = Self::escrow_overrides_for_read_tree(
                                        db,
                                        rt,
                                        table_tree,
                                        &key8,
                                        snap.start,
                                        escrow_txn,
                                        is_postgres,
                                    )?;
                                    on_row(key_idx, key, key, val_bytes, &overrides)
                                } else {
                                    on_row(key_idx, key, key, val_bytes, &[])
                                }
                            },
                        )?;
                        let ref_slot = refreshed.get_mut(i).ok_or_else(|| {
                            LimboError::InternalError(
                                "versioned storage: batch hint buffer index out of bounds".into(),
                            )
                        })?;
                        *ref_slot = fid;
                        if route_i.leaf_page != 0 {
                            prev_leaf = route_i.leaf_page;
                            prev_fid = fid.or(route_i.leaf_hint);
                        }
                        match probe {
                            RoutedProbeOutcome::FoundInline => {
                                if overflowed {
                                    Self::finish_overflow_batch_row(
                                        db,
                                        &mut cache.descender,
                                        OverflowBatchRow {
                                            snap,
                                            table_tree,
                                            key8: &key8,
                                            key_idx,
                                            key,
                                            rowid: key,
                                            escrow_tree: escrow_tree_ref,
                                            txn: escrow_txn,
                                            is_postgres,
                                        },
                                        row_buf,
                                        &mut on_row,
                                    )?;
                                }
                                found_total = found_total.saturating_add(1);
                            }
                            RoutedProbeOutcome::Absent if !tbl_vt.needs_graveyard(snap.start) => {}
                            RoutedProbeOutcome::NeedsMvcc | RoutedProbeOutcome::Absent => {
                                let mut got_mvcc = false;
                                let mut mvcc_overflow = false;
                                let hit = tbl_vt.read_value_fast(
                                    super::version::FastReadCtx {
                                        pool: &db.v.pool,
                                        descender: &mut cache.descender,
                                        clock: &db.v.clock,
                                        snap,
                                        scratch: &mut cache.scratch,
                                    },
                                    &key8,
                                    |val_bytes| {
                                        row_buf.clear();
                                        row_buf.extend_from_slice(val_bytes);
                                        mvcc_overflow = overflow::continues(&key8, val_bytes);
                                        got_mvcc = true;
                                        Ok(())
                                    },
                                )?;
                                if hit.is_some() && got_mvcc {
                                    if mvcc_overflow {
                                        Self::finish_overflow_batch_row(
                                            db,
                                            &mut cache.descender,
                                            OverflowBatchRow {
                                                snap,
                                                table_tree,
                                                key8: &key8,
                                                key_idx,
                                                key,
                                                rowid: key,
                                                escrow_tree: escrow_tree_ref,
                                                txn: escrow_txn,
                                                is_postgres,
                                            },
                                            row_buf,
                                            &mut on_row,
                                        )?;
                                    } else if let Some(rt) = escrow_tree_ref
                                        .filter(|rt| rt.row_has_escrow_at(&key8, snap.start))
                                    {
                                        let overrides = Self::escrow_overrides_for_read_tree(
                                            db,
                                            rt,
                                            table_tree,
                                            &key8,
                                            snap.start,
                                            escrow_txn,
                                            is_postgres,
                                        )?;
                                        on_row(key_idx, key, key, row_buf, &overrides)?;
                                    } else {
                                        on_row(key_idx, key, key, row_buf, &[])?;
                                    }
                                    found_total = found_total.saturating_add(1);
                                }
                            }
                        }
                    }
                    for (fid, route_i) in refreshed.iter().take(w).zip(routes.iter().take(w)) {
                        if let Some(fid) = *fid {
                            cache.descender.apply_wave_hint(route_i, fid);
                        }
                    }
                    base = end;
                }
                Ok(found_total)
            }
            PointLookupRoute::UniqueIntIndex {
                index_root,
                table_root,
            } => {
                let index_tree = tree_of(index_root)?;
                let table_tree = tree_of(table_root)?;
                let Some(tbl_vt) = cache
                    .vtree
                    .as_ref()
                    .and_then(|h| h.current(&db.v, Some(snap.start)))
                else {
                    return Err(LimboError::InternalError(
                        "versioned storage: batch table tree missing after check".into(),
                    ));
                };
                let Some(idx_cache) = cache.index.as_mut() else {
                    return Err(LimboError::InternalError(
                        "versioned storage: batch index cache missing after check".into(),
                    ));
                };
                let Some(idx_vt) = idx_cache
                    .vtree
                    .as_ref()
                    .and_then(|h| h.current(&db.v, Some(snap.start)))
                else {
                    return Err(LimboError::InternalError(
                        "versioned storage: batch index tree missing after check".into(),
                    ));
                };
                let mut idx_keys_be = [0u64; MAX_BATCH_WAVE];
                let mut idx_routes = [WaveRoute::default(); MAX_BATCH_WAVE];
                let mut idx_refreshed = [None; MAX_BATCH_WAVE];
                let mut hop1_rowids = [None; MAX_BATCH_WAVE];
                let mut tbl_keys_be = [0u64; MAX_BATCH_WAVE];
                let mut tbl_map = [0usize; MAX_BATCH_WAVE];
                let mut tbl_routes = [WaveRoute::default(); MAX_BATCH_WAVE];
                let mut tbl_refreshed = [None; MAX_BATCH_WAVE];

                let mut base = 0usize;
                while base < keys.len() {
                    if is_interrupted() {
                        return Err(LimboError::Interrupt);
                    }
                    if let Some(before) = ssi_seq_before {
                        if db.v.clock.out_first_seq() != before {
                            self.refused_on(db);
                            return Err(LimboError::SerializationFailure);
                        }
                    }
                    let end = base.saturating_add(wave_width).min(keys.len());
                    let wave_keys = keys.get(base..end).ok_or_else(|| {
                        LimboError::InternalError(
                            "versioned storage: batch wave slice out of bounds".into(),
                        )
                    })?;
                    let w = wave_keys.len();

                    // Wave Hop 1: sweep `index_tree` for all `w` keys together (keeps
                    // `idx_cache.descender` L1-hot without thrashing against `table_tree`).
                    for (slot, &k) in idx_keys_be.iter_mut().take(w).zip(wave_keys.iter()) {
                        *slot = u64::from_be_bytes(rowid_key(k));
                    }
                    let idx_keys_slice = idx_keys_be.get(..w).ok_or_else(|| {
                        LimboError::InternalError(
                            "versioned storage: batch index key buffer shorter than wave".into(),
                        )
                    })?;
                    let idx_routes_slice = idx_routes.get_mut(..w).ok_or_else(|| {
                        LimboError::InternalError(
                            "versioned storage: batch index route buffer shorter than wave".into(),
                        )
                    })?;
                    idx_vt.tree().route_batch_u64(
                        &db.v.pool,
                        &mut idx_cache.descender,
                        idx_keys_slice,
                        idx_routes_slice,
                    )?;
                    let mut prev_leaf: u64 = 0;
                    let mut prev_fid: Option<super::seqlock_pool::FrameId> = None;
                    let mut tbl_n = 0usize;
                    for i in 0..w {
                        let &key = wave_keys.get(i).ok_or_else(|| {
                            LimboError::InternalError(
                                "versioned storage: batch hop-1 key index out of bounds".into(),
                            )
                        })?;
                        let mut route_i = idx_routes.get(i).copied().ok_or_else(|| {
                            LimboError::InternalError(
                                "versioned storage: batch hop-1 route index out of bounds".into(),
                            )
                        })?;
                        if route_i.leaf_hint.is_none()
                            && route_i.leaf_page != 0
                            && route_i.leaf_page == prev_leaf
                        {
                            route_i.leaf_hint = prev_fid;
                        }
                        let mut parsed_rowid: Option<i64> = None;
                        let (probe, fid) = idx_vt.tree().probe_routed_u64_with(
                            &db.v.pool,
                            &mut idx_cache.descender,
                            &route_i,
                            snap.start,
                            |val_bytes| {
                                let bytes: [u8; 8] = val_bytes.try_into().map_err(|_| {
                                    LimboError::Corrupt(
                                        "versioned cursor: a unique integer index row's rowid not 8 bytes"
                                            .into(),
                                    )
                                })?;
                                parsed_rowid = Some(i64::from_be_bytes(bytes));
                                Ok(())
                            },
                        )?;
                        let ref_slot = idx_refreshed.get_mut(i).ok_or_else(|| {
                            LimboError::InternalError(
                                "versioned storage: batch hop-1 hint buffer index out of bounds"
                                    .into(),
                            )
                        })?;
                        *ref_slot = fid;
                        if route_i.leaf_page != 0 {
                            prev_leaf = route_i.leaf_page;
                            prev_fid = fid.or(route_i.leaf_hint);
                        }
                        let resolved = match probe {
                            RoutedProbeOutcome::FoundInline => parsed_rowid,
                            RoutedProbeOutcome::Absent if !idx_vt.needs_graveyard(snap.start) => {
                                None
                            }
                            RoutedProbeOutcome::NeedsMvcc | RoutedProbeOutcome::Absent => {
                                let key8 = rowid_key(key);
                                let mut mvcc_rowid: Option<i64> = None;
                                let hit = idx_vt.read_value_fast(
                                    super::version::FastReadCtx {
                                        pool: &db.v.pool,
                                        descender: &mut idx_cache.descender,
                                        clock: &db.v.clock,
                                        snap,
                                        scratch: &mut cache.scratch,
                                    },
                                    &key8,
                                    |val_bytes| {
                                        let bytes: [u8; 8] = val_bytes.try_into().map_err(|_| {
                                            LimboError::Corrupt(
                                                "versioned cursor: a unique integer index row's rowid not 8 bytes"
                                                    .into(),
                                            )
                                        })?;
                                        mvcc_rowid = Some(i64::from_be_bytes(bytes));
                                        Ok(())
                                    },
                                )?;
                                hit.and(mvcc_rowid)
                            }
                        };
                        let slot = hop1_rowids.get_mut(i).ok_or_else(|| {
                            LimboError::InternalError(
                                "versioned storage: batch hop-1 rowid buffer index out of bounds"
                                    .into(),
                            )
                        })?;
                        *slot = resolved;
                        if let Some(rowid) = resolved {
                            let (tk, tm) = tbl_keys_be
                                .get_mut(tbl_n)
                                .zip(tbl_map.get_mut(tbl_n))
                                .ok_or_else(|| {
                                LimboError::InternalError(
                                    "versioned storage: batch hop-2 table buffer overflow".into(),
                                )
                            })?;
                            *tk = u64::from_be_bytes(rowid_key(rowid));
                            *tm = i;
                            tbl_n = tbl_n.saturating_add(1);
                        }
                    }
                    for (fid, route_i) in
                        idx_refreshed.iter().take(w).zip(idx_routes.iter().take(w))
                    {
                        if let Some(fid) = *fid {
                            idx_cache.descender.apply_wave_hint(route_i, fid);
                        }
                    }

                    // Track all index keys (and found table rowids) under ONE txn lock per wave.
                    if let Some((shared, txn_id)) = track {
                        let mut guard = shared.lock();
                        let txn = guard.as_mut().filter(|t| t.id == txn_id).ok_or_else(|| {
                            LimboError::TxError(
                                "versioned storage: transaction ended during batch read".into(),
                            )
                        })?;
                        for (&k, &resolved) in wave_keys.iter().zip(hop1_rowids.iter().take(w)) {
                            let key8 = rowid_key(k);
                            db.v.keep_point(txn, index_tree, &key8)?;
                            if let Some(rowid) = resolved {
                                let rowid8 = rowid_key(rowid);
                                db.v.keep_point(txn, table_tree, &rowid8)?;
                            }
                        }
                    }

                    // Wave Hop 2: sweep `table_tree` for all `tbl_n` resolved rowids together.
                    if tbl_n > 0 {
                        let tbl_keys_slice = tbl_keys_be.get(..tbl_n).ok_or_else(|| {
                            LimboError::InternalError(
                                "versioned storage: batch hop-2 key buffer shorter than hits"
                                    .into(),
                            )
                        })?;
                        let tbl_routes_slice = tbl_routes.get_mut(..tbl_n).ok_or_else(|| {
                            LimboError::InternalError(
                                "versioned storage: batch hop-2 route buffer shorter than hits"
                                    .into(),
                            )
                        })?;
                        tbl_vt.tree().route_batch_u64(
                            &db.v.pool,
                            &mut cache.descender,
                            tbl_keys_slice,
                            tbl_routes_slice,
                        )?;
                        let mut prev_tbl_leaf: u64 = 0;
                        let mut prev_tbl_fid: Option<super::seqlock_pool::FrameId> = None;
                        for j in 0..tbl_n {
                            let &i = tbl_map.get(j).ok_or_else(|| {
                                LimboError::InternalError(
                                    "versioned storage: batch hop-2 map index out of bounds".into(),
                                )
                            })?;
                            let &key = wave_keys.get(i).ok_or_else(|| {
                                LimboError::InternalError(
                                    "versioned storage: batch hop-2 key index out of bounds".into(),
                                )
                            })?;
                            let rowid = hop1_rowids.get(i).copied().flatten().ok_or_else(|| {
                                LimboError::InternalError(
                                    "versioned storage: batch hop-2 missing resolved rowid".into(),
                                )
                            })?;
                            let mut route_j = tbl_routes.get(j).copied().ok_or_else(|| {
                                LimboError::InternalError(
                                    "versioned storage: batch hop-2 route index out of bounds"
                                        .into(),
                                )
                            })?;
                            if route_j.leaf_hint.is_none()
                                && route_j.leaf_page != 0
                                && route_j.leaf_page == prev_tbl_leaf
                            {
                                route_j.leaf_hint = prev_tbl_fid;
                            }
                            let key_idx = base.saturating_add(i);
                            let rowid8 = rowid_key(rowid);
                            let mut overflowed = false;
                            let (probe, fid) = tbl_vt.tree().probe_routed_u64_with(
                                &db.v.pool,
                                &mut cache.descender,
                                &route_j,
                                snap.start,
                                |val_bytes| {
                                    if overflow::continues(&rowid8, val_bytes) {
                                        row_buf.clear();
                                        row_buf.extend_from_slice(val_bytes);
                                        overflowed = true;
                                        Ok(())
                                    } else if let Some(rt) = escrow_tree_ref
                                        .filter(|rt| rt.row_has_escrow_at(&rowid8, snap.start))
                                    {
                                        let overrides = Self::escrow_overrides_for_read_tree(
                                            db,
                                            rt,
                                            table_tree,
                                            &rowid8,
                                            snap.start,
                                            escrow_txn,
                                            is_postgres,
                                        )?;
                                        on_row(key_idx, key, rowid, val_bytes, &overrides)
                                    } else {
                                        on_row(key_idx, key, rowid, val_bytes, &[])
                                    }
                                },
                            )?;
                            let ref_slot = tbl_refreshed.get_mut(j).ok_or_else(|| {
                                LimboError::InternalError(
                                    "versioned storage: batch hop-2 hint buffer index out of bounds"
                                        .into(),
                                )
                            })?;
                            *ref_slot = fid;
                            if route_j.leaf_page != 0 {
                                prev_tbl_leaf = route_j.leaf_page;
                                prev_tbl_fid = fid.or(route_j.leaf_hint);
                            }
                            match probe {
                                RoutedProbeOutcome::FoundInline => {
                                    if overflowed {
                                        Self::finish_overflow_batch_row(
                                            db,
                                            &mut cache.descender,
                                            OverflowBatchRow {
                                                snap,
                                                table_tree,
                                                key8: &rowid8,
                                                key_idx,
                                                key,
                                                rowid,
                                                escrow_tree: escrow_tree_ref,
                                                txn: escrow_txn,
                                                is_postgres,
                                            },
                                            row_buf,
                                            &mut on_row,
                                        )?;
                                    }
                                    found_total = found_total.saturating_add(1);
                                }
                                RoutedProbeOutcome::Absent
                                    if !tbl_vt.needs_graveyard(snap.start) => {}
                                RoutedProbeOutcome::NeedsMvcc | RoutedProbeOutcome::Absent => {
                                    let mut got_mvcc = false;
                                    let mut mvcc_overflow = false;
                                    let hit = tbl_vt.read_value_fast(
                                        super::version::FastReadCtx {
                                            pool: &db.v.pool,
                                            descender: &mut cache.descender,
                                            clock: &db.v.clock,
                                            snap,
                                            scratch: &mut cache.scratch,
                                        },
                                        &rowid8,
                                        |val_bytes| {
                                            row_buf.clear();
                                            row_buf.extend_from_slice(val_bytes);
                                            mvcc_overflow = overflow::continues(&rowid8, val_bytes);
                                            got_mvcc = true;
                                            Ok(())
                                        },
                                    )?;
                                    if hit.is_some() && got_mvcc {
                                        if mvcc_overflow {
                                            Self::finish_overflow_batch_row(
                                                db,
                                                &mut cache.descender,
                                                OverflowBatchRow {
                                                    snap,
                                                    table_tree,
                                                    key8: &rowid8,
                                                    key_idx,
                                                    key,
                                                    rowid,
                                                    escrow_tree: escrow_tree_ref,
                                                    txn: escrow_txn,
                                                    is_postgres,
                                                },
                                                row_buf,
                                                &mut on_row,
                                            )?;
                                        } else if let Some(rt) = escrow_tree_ref
                                            .filter(|rt| rt.row_has_escrow_at(&rowid8, snap.start))
                                        {
                                            let overrides = Self::escrow_overrides_for_read_tree(
                                                db,
                                                rt,
                                                table_tree,
                                                &rowid8,
                                                snap.start,
                                                escrow_txn,
                                                is_postgres,
                                            )?;
                                            on_row(key_idx, key, rowid, row_buf, &overrides)?;
                                        } else {
                                            on_row(key_idx, key, rowid, row_buf, &[])?;
                                        }
                                        found_total = found_total.saturating_add(1);
                                    }
                                }
                            }
                        }
                        for (fid, route_j) in tbl_refreshed
                            .iter()
                            .take(tbl_n)
                            .zip(tbl_routes.iter().take(tbl_n))
                        {
                            if let Some(fid) = *fid {
                                cache.descender.apply_wave_hint(route_j, fid);
                            }
                        }
                    }
                    base = end;
                }
                Ok(found_total)
            }
        }
    }

    /// Reads one point lookup along `route` at `snap` on `gen`: either directly on the table tree
    /// or in two hops through a verified [`KeyOrder::UniqueIntBe8`] index tree, also returning the
    /// resolved table rowid on a hit (for exact `keep_point` tracking under SSI / Precision).
    #[inline(always)]
    fn read_point_on_route_with_rowid(
        &self,
        gen: &Generation,
        route: PointLookupRoute,
        (key, max_col_prefix): (i64, Option<u32>),
        snap: &Snapshot,
        cache: &mut FastRowidCache,
        mut decode: impl FnMut(i64, &[u8]) -> Result<()>,
    ) -> Result<(FastRowidOutcome, Option<i64>)> {
        let db = &*gen.db;
        match route {
            PointLookupRoute::Rowid { table_root } => {
                let Ok(tree) = tree_of(table_root) else {
                    return Ok((FastRowidOutcome::Fallback, None));
                };
                let outcome = Self::read_point_on(
                    db,
                    tree,
                    (key, max_col_prefix),
                    snap,
                    cache,
                    |val_bytes| decode(key, val_bytes),
                )?;
                let found_key = if outcome == FastRowidOutcome::Found {
                    Some(key)
                } else {
                    None
                };
                Ok((outcome, found_key))
            }
            PointLookupRoute::UniqueIntIndex {
                index_root,
                table_root,
            } => self.read_point_on_unique_index(
                gen,
                (index_root, table_root),
                (key, max_col_prefix),
                snap,
                cache,
                decode,
            ),
        }
    }

    #[inline(never)]
    fn read_point_on_unique_index(
        &self,
        gen: &Generation,
        (index_root, table_root): (i64, i64),
        (key, max_col_prefix): (i64, Option<u32>),
        snap: &Snapshot,
        cache: &mut FastRowidCache,
        mut decode: impl FnMut(i64, &[u8]) -> Result<()>,
    ) -> Result<(FastRowidOutcome, Option<i64>)> {
        let db = &*gen.db;
        let (Ok(index_tree), Ok(table_tree)) = (tree_of(index_root), tree_of(table_root)) else {
            return Ok((FastRowidOutcome::Fallback, None));
        };
        if !self.ensure_index_tree(gen, index_tree, snap, cache) {
            return Ok((FastRowidOutcome::Fallback, None));
        }
        let Some(idx_cache) = cache.index.as_mut() else {
            return Ok((FastRowidOutcome::Fallback, None));
        };
        let Some(idx_vt) = idx_cache
            .vtree
            .as_ref()
            .and_then(|h| h.current(&db.v, Some(snap.start)))
        else {
            return Ok((FastRowidOutcome::Fallback, None));
        };
        let key8 = rowid_key(key);
        let mut found_rowid: Option<i64> = None;
        let hop1 = idx_vt.read_value_fast(
            super::version::FastReadCtx {
                pool: &db.v.pool,
                descender: &mut idx_cache.descender,
                clock: &db.v.clock,
                snap,
                scratch: &mut cache.scratch,
            },
            &key8,
            |val_bytes| {
                if overflow::continues(&key8, val_bytes) {
                    return Ok(false);
                }
                let bytes: [u8; 8] = val_bytes.try_into().map_err(|_| {
                    LimboError::Corrupt(
                        "versioned cursor: a unique integer index row's rowid not 8 bytes".into(),
                    )
                })?;
                found_rowid = Some(i64::from_be_bytes(bytes));
                Ok(true)
            },
        )?;
        let rowid = match hop1 {
            Some(true) => match found_rowid {
                Some(rowid) => rowid,
                None => return Ok((FastRowidOutcome::Fallback, None)),
            },
            Some(false) => return Ok((FastRowidOutcome::Fallback, None)),
            None => return Ok((FastRowidOutcome::NotFound, None)),
        };
        match Self::read_point_on(
            db,
            table_tree,
            (rowid, max_col_prefix),
            snap,
            cache,
            |val_bytes| decode(rowid, val_bytes),
        )? {
            FastRowidOutcome::Found => Ok((FastRowidOutcome::Found, Some(rowid))),
            FastRowidOutcome::NotFound | FastRowidOutcome::Fallback => {
                Ok((FastRowidOutcome::Fallback, None))
            }
        }
    }

    /// The row at `rowid` in `tree` as `snap` shows it on `db`, through the statement's held tree
    /// and descender: [`FastRowidOutcome::Fallback`] when the tree is missing at `snap` or the row
    /// overflows its cell.
    #[inline(always)]
    fn read_point_on(
        db: &VDatabase,
        tree: u64,
        (rowid, max_col_prefix): (i64, Option<u32>),
        snap: &Snapshot,
        cache: &mut FastRowidCache,
        mut decode: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<FastRowidOutcome> {
        if cache.tree_id == tree {
            if let Some(vt) = cache
                .vtree
                .as_ref()
                .and_then(|held| held.current(&db.v, Some(snap.start)))
            {
                let key8 = rowid_key(rowid);
                let read_res = vt.read_value_fast_prefix(
                    super::version::FastReadCtx {
                        pool: &db.v.pool,
                        descender: &mut cache.descender,
                        clock: &db.v.clock,
                        snap,
                        scratch: &mut cache.scratch,
                    },
                    &key8,
                    max_col_prefix,
                    |val_bytes| {
                        if overflow::continues(&key8, val_bytes) {
                            return Ok(false);
                        }
                        decode(val_bytes)?;
                        Ok(true)
                    },
                )?;
                return Ok(match read_res {
                    Some(true) => FastRowidOutcome::Found,
                    Some(false) => FastRowidOutcome::Fallback,
                    None => FastRowidOutcome::NotFound,
                });
            }
        }
        Self::read_point_on_miss_slow(db, tree, (rowid, max_col_prefix), snap, cache, decode)
    }

    #[cold]
    #[inline(never)]
    fn read_point_on_miss_slow(
        db: &VDatabase,
        tree: u64,
        (rowid, max_col_prefix): (i64, Option<u32>),
        snap: &Snapshot,
        cache: &mut FastRowidCache,
        mut decode: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<FastRowidOutcome> {
        let Ok(vt) = db.v.tree_arc(tree, snap) else {
            return Ok(FastRowidOutcome::Fallback);
        };
        cache.tree_id = tree;
        cache.vtree = Some(vt);
        cache.descender = Descender::new();
        let Some(vt) = cache
            .vtree
            .as_ref()
            .and_then(|held| held.current(&db.v, Some(snap.start)))
        else {
            return Ok(FastRowidOutcome::Fallback);
        };
        let key8 = rowid_key(rowid);
        let read_res = vt.read_value_fast_prefix(
            super::version::FastReadCtx {
                pool: &db.v.pool,
                descender: &mut cache.descender,
                clock: &db.v.clock,
                snap,
                scratch: &mut cache.scratch,
            },
            &key8,
            max_col_prefix,
            |val_bytes| {
                if overflow::continues(&key8, val_bytes) {
                    return Ok(false);
                }
                decode(val_bytes)?;
                Ok(true)
            },
        )?;
        Ok(match read_res {
            Some(true) => FastRowidOutcome::Found,
            Some(false) => FastRowidOutcome::Fallback,
            None => FastRowidOutcome::NotFound,
        })
    }

    /// Pins one read snapshot for a burst of autocommit rowid point reads on this connection
    /// ([`Switch::read_rowid_point_in_burst`]). At `FULL` and deferred sync, the durable snapshot
    /// unless [`Switch::has_undurable_read_floor_on`] says it would miss what this connection or the
    /// database must show (its own owed commits, a commit it already depends on, another
    /// connection's at `OFF`, a reparse, catalog or header change), then every commit published
    /// now, whose durability the burst's answers wait on ([`ReadBurstGuard::finish`] returns it);
    /// at `OFF`, every commit published now.
    /// `Ok(None)` when the connection is in a transaction, a schema change is under way or the
    /// snapshot can't be pinned or isn't safe under SSI: the caller reads statement by statement.
    pub fn begin_read_burst(&self) -> Result<Option<ReadBurstGuard<'_>>> {
        self.refresh_if_needed();
        if self.schema_gen_stale() {
            return Ok(None);
        }
        let (idle_clean, is_ssi) = self.fast_header.fast_flags();
        if !idle_clean {
            return Ok(None);
        }
        let Some(schema_cookie_at_pin) = self.storage.cached_schema_cookie() else {
            return Ok(None);
        };
        // Increment `active_bursts` BEFORE loading `self.gen` so `refresh_slow()` cannot swap
        // generations mid-burst; decrement automatically on any early return before ownership
        // transfers to `ReadBurstGuard`.
        struct ActiveBurstLease<'a>(&'a AtomicUsize);
        impl Drop for ActiveBurstLease<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }
        self.active_bursts.fetch_add(1, Ordering::AcqRel);
        let burst_count_lease = ActiveBurstLease(&self.active_bursts);

        let pinned_gen = self.current_gen();
        let pinned_gen_id = pinned_gen.gen_id;
        if self.storage.storage_gen() != pinned_gen_id {
            return Ok(None);
        }
        let pinned_commit_ts = self.last_commit_ts();
        let mode = self.sync_mode();
        let (ssi_seq_before, slot, snap, durable_dependency) = {
            let db = &pinned_gen.db;
            let clock = &db.v.clock;
            let ssi_seq_before = is_ssi.then(|| clock.out_first_seq());
            let Ok(slot) = clock.acquire_leased_read_slot(None) else {
                return Ok(None);
            };
            struct BorrowedSlotLease<'g>(&'g WorkerTable, usize);
            impl Drop for BorrowedSlotLease<'_> {
                fn drop(&mut self) {
                    self.0.release_read_snapshot_slot(self.1);
                }
            }
            let slot_lease = BorrowedSlotLease(clock.snap_workers(), slot);
            let durable_read = match mode {
                SyncMode::Full | SyncMode::Deferred => {
                    !self.has_undurable_read_floor_on(db, db.durable_published())
                }
                SyncMode::Off | SyncMode::Async => false,
            };
            let mut pinned = if durable_read {
                clock.pin_leased_durable_read_snapshot(slot)?
            } else {
                clock.pin_leased_latest_read_snapshot(slot)?
            };
            if durable_read
                && pinned
                    .as_ref()
                    .is_some_and(|snap| self.has_undurable_read_floor_on(db, snap.start))
            {
                clock.unpin_leased_read_snapshot(slot);
                pinned = clock.pin_leased_latest_read_snapshot(slot)?;
            }
            let Some(snap) = pinned else {
                return Ok(None);
            };
            let durable_dependency = match mode {
                SyncMode::Full | SyncMode::Deferred => {
                    if snap.start > db.durable_published() {
                        Some(snap.start)
                    } else {
                        None
                    }
                }
                SyncMode::Off | SyncMode::Async => None,
            };
            // Transfer leased slot ownership into `ReadBurstGuard` (released in its Drop).
            std::mem::forget(slot_lease);
            (ssi_seq_before, slot, snap, durable_dependency)
        };
        // Transfer `active_bursts` count ownership into `ReadBurstGuard` (decremented in its Drop).
        std::mem::forget(burst_count_lease);
        let burst = ReadBurstGuard {
            switch: self,
            gen: pinned_gen,
            slot,
            snap,
            schema_cookie_at_pin,
            ssi_seq_before,
            durable_dependency,
            pinned_mode: mode,
            pinned_ssi: is_ssi,
            pinned_commit_ts,
            served: AtomicBool::new(false),
            finished: false,
        };
        let safe = self.storage.storage_gen() == pinned_gen_id
            && self.schema_gen_synced.load(Ordering::Acquire) == pinned_gen_id
            && self.storage.cached_schema_cookie() == Some(schema_cookie_at_pin)
            && (!is_ssi || self.ssi_safe_read_snapshot_on(&burst.gen, snap.start));
        if !safe {
            return Ok(None);
        }
        self.read_at_on(&burst.gen.db, mode, snap.start);
        Ok(Some(burst))
    }

    /// [`Switch::read_rowid_point_fast`] on `burst`'s pinned snapshot, no pin of its own:
    /// [`FastRowidOutcome::Fallback`] when `burst` is another connection's, the statement was
    /// compiled for another schema than the one pinned, or since the burst began the connection
    /// has begun a transaction, committed, changed its sync mode or isolation, or read or
    /// depended on a commit newer than the burst's snapshot (reads never go back in time).
    #[inline]
    pub(crate) fn read_rowid_point_in_burst(
        &self,
        burst: &ReadBurstGuard<'_>,
        spec: FastPointSpec,
        cache: &mut FastRowidCache,
        mut decode: impl FnMut(i64, &[u8], &[(u16, i64)]) -> Result<()>,
    ) -> Result<FastRowidOutcome> {
        let FastPointSpec {
            route,
            schema_cookie,
            key,
            is_postgres,
            max_col_prefix,
        } = spec;
        if !std::ptr::eq(burst.switch, self)
            || schema_cookie != burst.schema_cookie_at_pin
            || self.fast_header.fast_flags() != (true, burst.pinned_ssi)
            || self.sync_mode() != burst.pinned_mode
            || self.last_commit_ts() != burst.pinned_commit_ts
            || self.last_read_snapshot_ts() > burst.snap.start
            || self.last_dependency_ts() > burst.snap.start
        {
            return Ok(FastRowidOutcome::Fallback);
        }
        let table_tree = match route {
            PointLookupRoute::Rowid { table_root }
            | PointLookupRoute::UniqueIntIndex { table_root, .. } => match tree_of(table_root) {
                Ok(t) => t,
                Err(_) => return Ok(FastRowidOutcome::Fallback),
            },
        };
        cache.invalidate_if_gen_changed(burst.gen.gen_id);
        let escrow_tree = if burst.gen.db.v.has_escrow() {
            burst.gen.db.v.tree_escrow_read_snapshot(table_tree)
        } else {
            None
        };
        let (outcome, _) = match escrow_tree.as_deref() {
            None => self.read_point_on_route_with_rowid(
                &burst.gen,
                route,
                (key, max_col_prefix),
                &burst.snap,
                cache,
                |rowid, val_bytes| decode(rowid, val_bytes, &[]),
            )?,
            Some(read_tree) => self.read_point_under_escrow(
                &burst.gen,
                route,
                EscrowPointRead {
                    table_tree,
                    read_tree,
                    key,
                    max_col_prefix,
                    snap: &burst.snap,
                    txn: None,
                    is_postgres,
                },
                cache,
                &mut decode,
            )?,
        };
        if outcome != FastRowidOutcome::Fallback {
            burst.served.store(true, Ordering::Relaxed);
            if burst.pinned_mode == SyncMode::Off {
                burst.gen.db.record_unflushed_external(burst.snap.start);
            }
        }
        Ok(outcome)
    }

    /// Runs a staged batch of integer point lookups for `keys` directly on `burst`'s already-pinned
    /// lock-free snapshot with zero publish locks, zero redo flushes, and zero per-batch snapshot
    /// pinning (`AC-NS.2.1`, `T-T1.3.1`). Pins `Option<Arc<EscrowReadTree>>` once per batch so
    /// non-escrowed keys pass `&[]` overrides straight through AMAC and escrowed keys apply exact
    /// post-seqlock overlays. Returns [`BatchPointOutcome::Fallback`] if `burst` does not match
    /// this connection/schema/state or if the route trees cannot be pinned at `burst.snap`.
    pub(crate) fn read_rowid_point_batch_in_burst(
        &self,
        burst: &ReadBurstGuard<'_>,
        spec: FastBatchSpec<'_>,
        cache: &mut FastRowidCache,
        row_buf: &mut Vec<u8>,
        is_interrupted: &dyn Fn() -> bool,
        mut on_row: impl FnMut(usize, i64, i64, &[u8], &[(u16, i64)]) -> Result<()>,
    ) -> Result<BatchPointOutcome> {
        let FastBatchSpec {
            in_txn,
            is_postgres,
            route,
            schema_cookie,
            keys,
        } = spec;
        if in_txn
            || !std::ptr::eq(burst.switch, self)
            || schema_cookie != burst.schema_cookie_at_pin
            || self.fast_header.fast_flags() != (true, burst.pinned_ssi)
            || self.sync_mode() != burst.pinned_mode
            || self.last_commit_ts() != burst.pinned_commit_ts
            || self.last_read_snapshot_ts() > burst.snap.start
            || self.last_dependency_ts() > burst.snap.start
        {
            return Ok(BatchPointOutcome::Fallback);
        }
        let table_tree = match route {
            PointLookupRoute::Rowid { table_root }
            | PointLookupRoute::UniqueIntIndex { table_root, .. } => match tree_of(table_root) {
                Ok(t) => t,
                Err(_) => return Ok(BatchPointOutcome::Fallback),
            },
        };
        // Strictly stay on `burst.gen` — never swap generations mid-burst!
        cache.invalidate_if_gen_changed(burst.gen.gen_id);
        if !self.ensure_route_trees(&burst.gen, route, &burst.snap, cache) {
            return Ok(BatchPointOutcome::Fallback);
        }
        if keys.is_empty() {
            return Ok(BatchPointOutcome::Served { found: 0 });
        }
        let escrow_tree = if burst.gen.db.v.has_escrow() {
            burst.gen.db.v.tree_escrow_read_snapshot(table_tree)
        } else {
            None
        };
        let mut recorded_served = false;
        let found = self.read_point_batch_on_route(
            &burst.gen,
            BatchExecCtx {
                route,
                keys,
                snap: &burst.snap,
                track: None,
                escrow_txn: None,
                is_postgres,
                escrow_tree,
                ssi_seq_before: burst.ssi_seq_before,
                is_interrupted,
            },
            cache,
            row_buf,
            |key_idx, key, rowid, record_bytes, overrides| {
                if !recorded_served {
                    recorded_served = true;
                    burst.served.store(true, Ordering::Relaxed);
                    if burst.pinned_mode == SyncMode::Off {
                        burst.gen.db.record_unflushed_external(burst.snap.start);
                    }
                }
                on_row(key_idx, key, rowid, record_bytes, overrides)
            },
        )?;
        if !recorded_served {
            burst.served.store(true, Ordering::Relaxed);
            if burst.pinned_mode == SyncMode::Off {
                burst.gen.db.record_unflushed_external(burst.snap.start);
            }
        }
        Ok(BatchPointOutcome::Served { found })
    }

    /// A cursor on the tree at `root_page`, in the connection's transaction: keyed by rowid, or by
    /// record for `index` (an index's or a WITHOUT ROWID table's key).
    pub fn cursor(
        &self,
        root_page: i64,
        index: Option<Arc<IndexInfo>>,
        pager: Arc<Pager>,
    ) -> Result<VersionedCursor> {
        self.cursor_with_access(
            root_page,
            index,
            pager,
            CursorIntent::WriteTree,
            Opening::InTransaction,
        )
    }

    /// [`Switch::cursor`], passing the cursor's [`CursorIntent`] and how it stands to its
    /// transaction ([`Opening`]): clean read-only autocommit `FULL` statements use
    /// `Access::Read(Snapshot)` with zero `Txn` allocation, read-only cursors in write statements
    /// join the write `SharedTxn` without quiescing escrow on their source tree, and write cursors
    /// pin and quiesce active escrow on the target tree before opening.
    pub fn cursor_with_access(
        &self,
        root_page: i64,
        index: Option<Arc<IndexInfo>>,
        pager: Arc<Pager>,
        intent: CursorIntent,
        opening: Opening,
    ) -> Result<VersionedCursor> {
        self.cursor_with_access_lazy(
            root_page,
            index.map(|info| move || Ok(Some(info))),
            pager,
            intent,
            opening,
        )
    }

    /// [`Switch::cursor_with_access`], deferring `make_index` until an index tree's order is not
    /// already cached on this connection or recorded in `storage.orders`. An index tree opened
    /// after reopen with no saved order slot yet allocates and persists its `KeyOrder` on first
    /// open so later schema changes cannot silently reinterpret a non-empty tree.
    pub fn cursor_with_access_lazy(
        &self,
        root_page: i64,
        make_index: Option<impl FnOnce() -> Result<Option<Arc<IndexInfo>>>>,
        pager: Arc<Pager>,
        intent: CursorIntent,
        opening: Opening,
    ) -> Result<VersionedCursor> {
        let tree = tree_of(root_page)?;
        let speculative = self.is_speculative();
        let gen = self.current_gen_fresh();
        let for_write = intent.opens_write_txn();
        let (order, access) = {
            if intent.mutates_tree() && !speculative {
                self.prepare_general_write_tree_on(&gen.db, tree)?;
            }
            let mut state = self.lock_state();
            let catalog_epoch = gen.db.v.catalog_epoch();
            if state.local_orders_epoch != catalog_epoch {
                state.local_orders.clear();
                state.local_orders_epoch = catalog_epoch;
            }
            let order = match make_index {
                Some(make_info) => {
                    let provisional_slot = state.provisional_orders.get(&tree).cloned();
                    if let Some(slot) = provisional_slot {
                        if let Some(order) = slot.get_cloned() {
                            order
                        } else {
                            let spec_overlay = state.speculative().map(|s| Arc::clone(&s.overlay));
                            drop(state);
                            drop(gen);
                            let info_opt = make_info()?;
                            let gen = self.current_gen();
                            let mut newly_staged_slot: Option<(StagedOrderGuard, KeyOrder)> = None;
                            let resolved = match info_opt {
                                Some(info) => {
                                    let order = if info.unique_int_be8 {
                                        KeyOrder::unique_int_be8(info)
                                    } else {
                                        KeyOrder::index(info)
                                    };
                                    let (staged_order, did_stage) = slot.stage(order);
                                    if did_stage {
                                        newly_staged_slot = Some((
                                            StagedOrderGuard::arm(Arc::clone(&slot)),
                                            staged_order.clone(),
                                        ));
                                    }
                                    let encoded = encode_order(&staged_order)?;
                                    if let Some(overlay) = spec_overlay {
                                        let mut guard = overlay.lock();
                                        let ov = guard.as_mut().ok_or_else(|| {
                                            LimboError::TxError(
                                                "versioned storage: speculative overlay closed"
                                                    .into(),
                                            )
                                        })?;
                                        ov.order_tree(tree, encoded)?;
                                    } else {
                                        let shared = self.txn_on(&gen)?;
                                        {
                                            let mut guard = shared.lock();
                                            let txn = guard.as_mut().ok_or_else(|| {
                                                LimboError::TxError(
                                                    "versioned storage: no transaction".into(),
                                                )
                                            })?;
                                            txn.stage_order_tree(tree, encoded);
                                            if staged_order.is_byte_order() {
                                                gen.db
                                                    .v
                                                    .mark_provisional_tree_byte_order(tree, txn.id);
                                            }
                                        }
                                    }
                                    staged_order
                                }
                                None => {
                                    if spec_overlay.is_none() {
                                        let shared = self.txn_on(&gen)?;
                                        let guard = shared.lock();
                                        if let Some(txn) = guard.as_ref() {
                                            gen.db.v.mark_provisional_tree_byte_order(tree, txn.id);
                                        }
                                    }
                                    KeyOrder::rowid()
                                }
                            };
                            let mut state = self.lock_state();
                            if let Some((mut guard, staged_order)) = newly_staged_slot {
                                if let Some(slot) = guard.disarm() {
                                    state
                                        .staged_recorded_orders
                                        .push((tree, slot, staged_order));
                                }
                            }
                            let access =
                                self.access_for_open_on(&gen, &mut state, for_write, opening)?;
                            return Ok(VersionedCursor::new(
                                Arc::clone(&gen.db),
                                tree,
                                resolved,
                                access,
                                pager,
                            )?
                            .with_gen_id(gen.gen_id));
                        }
                    } else if let Some(cached) = state.local_orders.get(&tree) {
                        cached.clone()
                    } else {
                        let existing_slot = gen.orders.read().get(&tree).cloned();
                        let ready_order = existing_slot
                            .as_ref()
                            .filter(|slot| !for_write || slot.is_recorded())
                            .and_then(|slot| slot.get_cloned());
                        let resolved = if let Some(order) = ready_order {
                            if !speculative && order.is_byte_order() {
                                gen.db.v.mark_tree_byte_order(tree);
                            }
                            if existing_slot.as_ref().is_some_and(|s| s.is_recorded()) {
                                state.local_orders.insert(tree, order.clone());
                            }
                            order
                        } else {
                            // Cold path (first cursor on an unrecorded committed index tree):
                            // release `self.state` before reading the connection's schema and
                            // stage `Op::Ordered` transactionally on writes (zero eager `log_alone`).
                            let spec_overlay = state.speculative().map(|s| Arc::clone(&s.overlay));
                            let pre_make_gen_id = gen.gen_id;
                            drop(state);
                            drop(gen);
                            let info_opt = make_info()?;
                            let gen = self.current_gen();
                            let mut existing_slot = existing_slot;
                            if spec_overlay.is_none() && gen.gen_id != pre_make_gen_id {
                                existing_slot = None;
                                if intent.mutates_tree() && !speculative {
                                    self.prepare_general_write_tree_on(&gen.db, tree)?;
                                }
                            }
                            let mut newly_staged_slot: Option<(StagedOrderGuard, KeyOrder)> = None;
                            let resolved = match &info_opt {
                                Some(info) => {
                                    if let Some(overlay) = spec_overlay {
                                        let order = if info.unique_int_be8 {
                                            KeyOrder::unique_int_be8(Arc::clone(info))
                                        } else {
                                            KeyOrder::index(Arc::clone(info))
                                        };
                                        if for_write
                                            && !existing_slot
                                                .as_ref()
                                                .is_some_and(|s| s.is_recorded())
                                        {
                                            let encoded = encode_order(&order)?;
                                            let mut guard = overlay.lock();
                                            let ov = guard.as_mut().ok_or_else(|| {
                                                LimboError::TxError(
                                                    "versioned storage: speculative overlay closed"
                                                        .into(),
                                                )
                                            })?;
                                            ov.order_tree(tree, encoded)?;
                                        }
                                        order
                                    } else {
                                        let slot = match existing_slot {
                                            Some(slot) if gen.gen_id == pre_make_gen_id => slot,
                                            _ => gen
                                                .orders
                                                .write()
                                                .entry(tree)
                                                .or_insert_with(|| {
                                                    Arc::new(OrderSlot::new_unrecorded())
                                                })
                                                .clone(),
                                        };
                                        let base_order = match slot.get_cloned() {
                                            Some(order) => order,
                                            None => {
                                                if info.unique_int_be8 {
                                                    KeyOrder::unique_int_be8(Arc::clone(info))
                                                } else {
                                                    KeyOrder::index(Arc::clone(info))
                                                }
                                            }
                                        };
                                        if for_write && !slot.is_recorded() {
                                            let (staged_order, did_stage) = slot.stage(base_order);
                                            if did_stage {
                                                newly_staged_slot = Some((
                                                    StagedOrderGuard::arm(Arc::clone(&slot)),
                                                    staged_order.clone(),
                                                ));
                                            }
                                            let encoded = encode_order(&staged_order)?;
                                            let shared = self.txn_on(&gen)?;
                                            if !slot.is_recorded() {
                                                let mut guard = shared.lock();
                                                let txn = guard.as_mut().ok_or_else(|| {
                                                    LimboError::TxError(
                                                        "versioned storage: no transaction".into(),
                                                    )
                                                })?;
                                                txn.stage_order_tree(tree, encoded);
                                            } else {
                                                newly_staged_slot = None;
                                            }
                                            staged_order
                                        } else {
                                            base_order
                                        }
                                    }
                                }
                                None => {
                                    if !speculative {
                                        gen.db.v.mark_tree_byte_order(tree);
                                    }
                                    KeyOrder::rowid()
                                }
                            };
                            if !speculative && resolved.is_byte_order() {
                                gen.db.v.mark_tree_byte_order(tree);
                            }
                            let mut state = self.lock_state();
                            if let Some((mut guard, staged_order)) = newly_staged_slot {
                                if let Some(slot) = guard.disarm() {
                                    state
                                        .staged_recorded_orders
                                        .push((tree, slot, staged_order));
                                }
                            } else if !speculative {
                                let latest_epoch = gen.db.v.catalog_epoch();
                                if state.local_orders_epoch != latest_epoch {
                                    state.local_orders.clear();
                                    state.local_orders_epoch = latest_epoch;
                                }
                                if gen
                                    .orders
                                    .read()
                                    .get(&tree)
                                    .is_some_and(|s| s.is_recorded())
                                {
                                    state.local_orders.insert(tree, resolved.clone());
                                }
                            }
                            let access =
                                self.access_for_open_on(&gen, &mut state, for_write, opening)?;
                            return Ok(VersionedCursor::new(
                                Arc::clone(&gen.db),
                                tree,
                                resolved,
                                access,
                                pager,
                            )?
                            .with_gen_id(gen.gen_id));
                        };
                        resolved
                    }
                }
                None => {
                    let provisional = match &state.tx {
                        ActiveTx::Txn(shared) => shared
                            .lock()
                            .as_ref()
                            .is_some_and(|txn| gen.db.v.has_provisional_tree(tree, txn.id)),
                        ActiveTx::Speculative(_) => true,
                        ActiveTx::None | ActiveTx::ReadOnlySnap { .. } => false,
                    };
                    if !provisional {
                        gen.db.v.mark_tree_byte_order(tree);
                    }
                    KeyOrder::rowid()
                }
            };
            let access = self.access_for_open_on(&gen, &mut state, for_write, opening)?;
            (order, access)
        };
        Ok(
            VersionedCursor::new(Arc::clone(&gen.db), tree, order, access, pager)?
                .with_gen_id(gen.gen_id),
        )
    }

    /// Makes a provisional tree inside the connection's active transaction (`PendingDdl::Made`,
    /// zero eager `log_alone()`): a table's, keyed by rowid, or an index's (or a WITHOUT ROWID
    /// table's), keyed by record in the order its first cursor brings. Promoted atomically to
    /// `TreeTable` on commit and discarded with zero leaked tree IDs on rollback (`§1.2`).
    pub fn make_tree(&self, table: bool) -> Result<i64> {
        let maybe_spec = {
            let state = self.lock_state();
            state.speculative().map(|s| Arc::clone(&s.overlay))
        };
        if let Some(overlay) = maybe_spec {
            let max_slots =
                u64::try_from(HEADER_ROOT_SLOTS).map_err(|_| LimboError::IntegerOverflow)?;
            let id = {
                let mut guard = overlay.lock();
                let ov = guard.as_mut().ok_or_else(|| {
                    LimboError::TxError("versioned storage: speculative overlay closed".into())
                })?;
                ov.make_tree(table, max_slots)?
            };
            let mut state = self.lock_state();
            state.made.push(id);
            if !table {
                state
                    .provisional_orders
                    .insert(id, Arc::new(OrderSlot::new_unrecorded()));
            }
            return i64::try_from(id).map_err(|_| LimboError::IntegerOverflow);
        }
        let gen = self.current_gen();
        let shared = self.txn_on(&gen)?;
        let db = &gen.db;
        let (id, maybe_slot) = {
            let mut guard = shared.lock();
            let txn = guard
                .as_mut()
                .ok_or_else(|| LimboError::TxError("versioned storage: no transaction".into()))?;
            if table {
                let id = db.make_provisional_tree(
                    txn,
                    KeyOrder::rowid().comparator(),
                    HEADER_ROOT_SLOTS,
                )?;
                db.v.mark_provisional_tree_byte_order(id, txn.id);
                (id, None)
            } else {
                let slot = Arc::new(OrderSlot::new_unrecorded());
                let id = db.make_provisional_tree(txn, late(slot.clone()), HEADER_ROOT_SLOTS)?;
                (id, Some(slot))
            }
        };
        let mut state = self.lock_state();
        state.made.push(id);
        if let Some(slot) = maybe_slot {
            state.provisional_orders.insert(id, slot);
        }
        i64::try_from(id).map_err(|_| LimboError::IntegerOverflow)
    }

    /// Stages dropping the tree at `root_page` (`PendingDdl::Dropped`) inside the connection's
    /// active transaction so the drop commits atomically in the same compound redo record as
    /// `sqlite_schema` and `HeaderDelta`, and is undone cleanly on rollback (`§1.2`).
    pub fn drop_tree(&self, root_page: i64) -> Result<()> {
        let tree = tree_of(root_page)?;
        let maybe_spec = {
            let state = self.lock_state();
            state.speculative().map(|s| Arc::clone(&s.overlay))
        };
        if let Some(overlay) = maybe_spec {
            {
                let mut guard = overlay.lock();
                let ov = guard.as_mut().ok_or_else(|| {
                    LimboError::TxError("versioned storage: speculative overlay closed".into())
                })?;
                ov.drop_tree(tree)?;
            }
            self.lock_state().dropped.push(tree);
            return Ok(());
        }
        let gen = self.current_gen();
        let shared = self.txn_on(&gen)?;
        {
            let mut guard = shared.lock();
            let txn = guard
                .as_mut()
                .ok_or_else(|| LimboError::TxError("versioned storage: no transaction".into()))?;
            txn.stage_drop_tree(tree);
        }
        self.lock_state().dropped.push(tree);
        Ok(())
    }

    /// Cleans up connection/storage metadata for trees dropped by a committed transaction.
    fn finish_committed_drops_on(&self, gen: &Generation, trees: &[u64]) {
        if trees.is_empty() {
            return;
        }
        {
            let mut state = self.lock_state();
            if self.db_gen.load(Ordering::Acquire) == gen.gen_id {
                for &tree in trees {
                    state.local_orders.remove(&tree);
                }
            }
        }
        for &tree in trees {
            gen.copies.forget(&gen.db, tree);
        }
        // A dropped index's order stays while a snapshot older than its drop may read it
        // ([`Switch::check`]), and goes once its tree is retired (`AC-NS.2.5`).
        gen.orders
            .write()
            .retain(|&tree, _| !gen.db.v.tree_retired(tree));
        self.storage.prune_retired_escrow(trees);
    }

    /// `PRAGMA integrity_check` on the versioned storage (G7 step 2, `AC-NS.2.1`): reads every
    /// committed row of each tree at `roots` and checks each key follows the one before in the
    /// tree's order. What it found wrong, at most `most`, as the pragma's lines. It reads a batch
    /// of rows at a time, as many as the pool has frames, so what it holds is bounded by the pool.
    pub fn check(&self, roots: &[i64], most: usize) -> Result<Vec<String>> {
        let trees = roots
            .iter()
            .map(|&root| Ok((root, tree_of(root)?)))
            .collect::<Result<Vec<_>>>()?;
        let gen = self.current_gen();
        let db = &gen.db;
        let batch = db.v.pool.capacity().max(2);
        let snap = db.snapshot()?;
        let start = snap.start;
        let mut d = Descender::new();
        let mut found = Vec::new();
        let checked = (|| -> Result<()> {
            self.settle_external_read_on(&gen, start)?;
            for &(root, tree) in &trees {
                let slot = gen.orders.read().get(&tree).cloned();
                let order = match slot.as_ref().and_then(|s| s.get_cloned()) {
                    Some(order) => order,
                    None => KeyOrder::rowid(),
                };
                let mut last: Option<Vec<u8>> = None;
                let mut row = 0u64;
                loop {
                    let rows = match db.scan(&mut d, &snap, tree, last.as_deref(), batch) {
                        Ok(rows) => rows,
                        Err(e) => {
                            found.push(format!("tree at root page {root}: unreadable: {e}"));
                            break;
                        }
                    };
                    let mut fresh = 0usize;
                    for (key, _) in rows {
                        if let Some(prev) = &last {
                            match order.compare(prev, &key) {
                                std::cmp::Ordering::Less => {}
                                // The batch's first row is the last one read before.
                                std::cmp::Ordering::Equal if fresh == 0 => continue,
                                _ => found.push(format!(
                                    "tree at root page {root}: row {row} out of order"
                                )),
                            }
                        }
                        fresh = fresh.saturating_add(1);
                        row = row.saturating_add(1);
                        last = Some(key);
                        if found.len() >= most {
                            return Ok(());
                        }
                    }
                    if fresh == 0 {
                        break;
                    }
                }
            }
            Ok(())
        })();
        db.close_snapshot(snap);
        checked?;
        found.truncate(most);
        Ok(found)
    }

    /// Removes every row of the tree at `root_page` in the connection's transaction: how many.
    pub fn clear(&self, root_page: i64, pager: Arc<Pager>) -> Result<u64> {
        let tree = tree_of(root_page)?;
        let speculative = self.is_speculative();
        let gen = self.current_gen_fresh();
        if !speculative {
            self.prepare_general_write_tree_on(&gen.db, tree)?;
        }
        let access = {
            let mut state = self.lock_state();
            self.access_for_open_on(&gen, &mut state, true, Opening::InTransaction)?
        };
        let slot = gen.orders.read().get(&tree).cloned();
        let order = match slot.as_ref().and_then(|s| s.get_cloned()) {
            Some(order) => order,
            // A table's tree, or an index's no cursor has opened: empty.
            None => KeyOrder::rowid(),
        };
        let mut cursor = VersionedCursor::new(Arc::clone(&gen.db), tree, order, access, pager)?
            .with_gen_id(gen.gen_id);
        cursor.clear_rows()
    }

    /// Opens a savepoint for a write statement in an explicit transaction (SQLite's statement
    /// journal), so the statement can be undone alone (`AC-NS.2.3`'s savepoints).
    pub fn begin_statement(&self) -> Result<()> {
        let mut state = self.lock_state();
        let mark = state.mark();
        if let Some(spec) = state.speculative_mut() {
            let sp = spec
                .overlay
                .lock()
                .as_ref()
                .ok_or_else(|| {
                    LimboError::TxError("versioned storage: speculative overlay closed".into())
                })?
                .savepoint();
            spec.statements.push((sp, mark));
            return Ok(());
        }
        let gen = self.current_gen();
        let shared = self.txn_locked_on(&gen, &mut state, true, Opening::InTransactionWrite)?;
        let sp = shared
            .lock()
            .as_ref()
            .ok_or_else(|| LimboError::TxError("versioned storage: no transaction".into()))?
            .savepoint();
        state.statements.push((sp, mark));
        Ok(())
    }

    /// Opens SQL's savepoint `name` (`SAVEPOINT name`) in the connection's transaction.
    pub fn push_named(&self, name: &str) -> Result<()> {
        let mut state = self.lock_state();
        let mark = state.mark();
        if let Some(spec) = state.speculative_mut() {
            let sp = spec
                .overlay
                .lock()
                .as_ref()
                .ok_or_else(|| {
                    LimboError::TxError("versioned storage: speculative overlay closed".into())
                })?
                .savepoint();
            spec.named.push((name.to_string(), sp, mark));
            return Ok(());
        }
        let gen = self.current_gen();
        let shared = self.txn_locked_on(&gen, &mut state, true, Opening::InTransaction)?;
        let sp = shared
            .lock()
            .as_ref()
            .ok_or_else(|| LimboError::TxError("versioned storage: no transaction".into()))?
            .savepoint();
        state.named.push((name.to_string(), sp, mark));
        Ok(())
    }

    /// Releases the newest savepoint `name` and those opened after it (`RELEASE name`).
    pub fn release_named(&self, name: &str) {
        let mut state = self.lock_state();
        if let Some(spec) = state.speculative_mut() {
            if let Some(i) = spec.named.iter().rposition(|(n, _, _)| n == name) {
                spec.named.truncate(i);
            }
            return;
        }
        if let Some(i) = state.named.iter().rposition(|(n, _, _)| n == name) {
            state.named.truncate(i);
        }
    }

    /// Rolls the transaction back to the newest savepoint `name` (`ROLLBACK TO name`), which
    /// stays open; those opened after it end.
    pub fn rollback_named(&self, name: &str) -> Result<()> {
        let (txn_target, spec_target) = {
            let mut state = self.lock_state();
            if let Some(spec) = state.speculative_mut() {
                let Some(i) = spec.named.iter().rposition(|(n, _, _)| n == name) else {
                    return Ok(());
                };
                spec.named
                    .truncate(i.checked_add(1).ok_or(LimboError::IntegerOverflow)?);
                let Some((_, sp, mark)) = spec.named.get(i).map(|(_, sp, m)| ((), *sp, *m)) else {
                    return Ok(());
                };
                let overlay = Arc::clone(&spec.overlay);
                state.undo_to(mark);
                (None, Some((sp, overlay)))
            } else {
                let Some(i) = state.named.iter().rposition(|(n, _, _)| n == name) else {
                    return Ok(());
                };
                state
                    .named
                    .truncate(i.checked_add(1).ok_or(LimboError::IntegerOverflow)?);
                let Some((_, sp, mark)) = state.named.get(i).map(|(_, sp, m)| ((), *sp, *m)) else {
                    return Ok(());
                };
                state.undo_to(mark);
                (state.shared_txn().cloned().map(|shared| (sp, shared)), None)
            }
        };
        if let Some((sp, overlay)) = spec_target {
            let mut guard = overlay.lock();
            if let Some(ov) = guard.as_mut() {
                ov.rollback_to(sp)?;
            }
        } else if let Some((sp, shared)) = txn_target {
            let mut guard = shared.lock();
            let Some(txn) = guard.as_mut() else {
                return Ok(());
            };
            self.db().rollback_to(&mut self.d.lock(), txn, sp)?;
        }
        Ok(())
    }

    /// Ends the newest statement's savepoint: kept, or rolled back to (its changes undone, the
    /// transaction's earlier ones kept).
    pub fn end_statement(&self, rollback: bool) -> Result<()> {
        let speculative = self.is_speculative();
        let mut gen = (!speculative).then(|| self.current_gen());
        let (non_speculative, txn_target, spec_target) = {
            let mut state = self.lock_state();
            if let Some(spec) = state.speculative_mut() {
                let Some((sp, mark)) = spec.statements.pop() else {
                    return Ok(());
                };
                if !rollback {
                    return Ok(());
                }
                let overlay = Arc::clone(&spec.overlay);
                state.undo_to(mark);
                (false, None, Some((sp, overlay)))
            } else {
                let gen_ref = gen.get_or_insert_with(|| self.current_gen());
                // What the statement answers (its rows, its count, a `FAIL` refusal that keeps the
                // transaction open) may show any commit its transaction has seen.
                let seen = state
                    .shared_txn()
                    .and_then(|txn| txn.lock().as_ref().map(Txn::max_seen_ts));
                if let Some(seen) = seen {
                    self.read_at_on(&gen_ref.db, self.sync_mode(), seen);
                }
                let txn_target = match state.statements.pop() {
                    Some((sp, mark)) if rollback => {
                        state.undo_to(mark);
                        state.shared_txn().cloned().map(|shared| (sp, shared))
                    }
                    _ => None,
                };
                (true, txn_target, None)
            }
        };
        if rollback && non_speculative {
            if let Some(gen) = gen.as_ref() {
                self.refused_on(&gen.db);
            }
        }
        if let Some((sp, overlay)) = spec_target {
            let mut guard = overlay.lock();
            if let Some(ov) = guard.as_mut() {
                ov.rollback_to(sp)?;
            }
        } else if let Some((sp, shared)) = txn_target {
            let mut guard = shared.lock();
            let Some(txn) = guard.as_mut() else {
                return Ok(());
            };
            if let Some(gen) = gen.as_ref() {
                gen.db.rollback_to(&mut self.d.lock(), txn, sp)?;
            } else {
                self.db().rollback_to(&mut self.d.lock(), txn, sp)?;
            }
        }
        Ok(())
    }

    /// Ends the connection's transaction, if one is open: commits it (durable before it returns
    /// unless [`Switch::set_durable`] made it not), or rolls it back. A cursor still holding it is
    /// refused its next write.
    /// Trees the transaction made are dropped if it rolls back; trees it dropped, once it commits.
    pub fn finish(&self, rollback: bool) -> Result<()> {
        let _ = self.finish_with_durability(rollback, false)?;
        Ok(())
    }

    /// Ends the connection's transaction, optionally returning `Some(DurableFence)` when `rollback`
    /// is false, `async_durable` is true, and the committed transaction's redo record is not yet
    /// covered by `F_FULLFSYNC` (`durable_published < commit_ts`). The MVCC transaction, scratch,
    /// and descender are always released before returning so async callers can pipeline while the
    /// built-in group-commit flusher finishes durability.
    pub(crate) fn finish_with_durability(
        &self,
        rollback: bool,
        async_durable: bool,
    ) -> Result<Option<DurableFence>> {
        self.end(rollback, async_durable)
    }

    /// Unified commit/rollback path for [`Switch::finish`] and [`Switch::finish_with_durability`].
    /// Every `SyncMode::Full` commit runs through [`CommitDurability::GroupFlusher`]. A commit of
    /// a transaction that wrote nothing ends it without a timestamp, a redo record or the publish
    /// lock (AUDIT 2.4, [`Database::end_unwritten`](super::durable::Database::end_unwritten)):
    /// what it saw is durable before it returns, as a commit is, unless [`Switch::set_durable`]
    /// made it not.
    fn end(&self, rollback: bool, async_durable: bool) -> Result<Option<DurableFence>> {
        let gen = self.current_gen();
        let state = self.lock_state();
        self.end_locked(&gen, state, rollback, async_durable)
    }

    #[inline]
    fn end_with_gen(
        &self,
        gen: &Generation,
        rollback: bool,
        async_durable: bool,
    ) -> Result<Option<DurableFence>> {
        let state = self.lock_state();
        if self.db_gen.load(Ordering::Relaxed) != gen.gen_id {
            return self.end_with_reloaded_gen(state, rollback, async_durable);
        }
        self.end_locked(gen, state, rollback, async_durable)
    }

    #[cold]
    #[inline(never)]
    fn end_with_reloaded_gen(
        &self,
        state: SwitchStateGuard<'_>,
        rollback: bool,
        async_durable: bool,
    ) -> Result<Option<DurableFence>> {
        let gen = self.current_gen();
        self.end_locked(&gen, state, rollback, async_durable)
    }

    #[inline]
    fn finish_committed_tail(
        &self,
        db: &VDatabase,
        gen_id: u64,
        pending_durable_ts: Option<Ts>,
        async_durable: bool,
    ) -> Result<Option<DurableFence>> {
        if db.v.has_pending_escrow_quiesces() {
            self.drain_pending_escrow_quiesces_cold(db);
        }
        if self.storage.pending_escrow_flag.load(Ordering::Acquire) {
            self.drain_pending_escrow_promotions_on(db);
        }
        if let Some(ts) = pending_durable_ts {
            return self.wait_or_return_durable_fence(db, gen_id, ts, async_durable);
        }
        Ok(None)
    }

    #[cold]
    #[inline(never)]
    fn drain_pending_escrow_quiesces_cold(&self, db: &VDatabase) {
        if let Err(error) = self.drain_pending_escrow_quiesces_on(db) {
            tracing::warn!(
                target: "amphora.versioned",
                event = "escrow_quiesce_drain_failed",
                %error,
                "deferred escrow tree quiesce failed"
            );
        }
    }

    #[cold]
    #[inline(never)]
    fn record_in_place_commit_error_cold(&self, db: &VDatabase) {
        self.refused_on(db);
        if db.v.has_pending_escrow_quiesces() {
            self.drain_pending_escrow_quiesces_cold(db);
        }
    }

    #[cold]
    #[inline(never)]
    fn finish_in_place_error_cold(
        &self,
        db: &VDatabase,
        err: LimboError,
    ) -> Result<Option<DurableFence>> {
        self.record_in_place_commit_error_cold(db);
        Err(err)
    }

    #[inline]
    fn wait_or_return_durable_fence(
        &self,
        db: &VDatabase,
        gen_id: u64,
        ts: Ts,
        async_durable: bool,
    ) -> Result<Option<DurableFence>> {
        if db.durable_published() >= ts {
            if self.db_gen.load(Ordering::Acquire) == gen_id {
                self.clear_owed_through(ts);
                if !async_durable {
                    db.owe_after_durable(&mut self.d.lock());
                }
            }
            return Ok(None);
        }
        if async_durable {
            return Ok(Some(DurableFence::new(gen_id, ts)));
        }
        self.wait_durable_fence_cold(db, gen_id, ts)
    }

    #[cold]
    #[inline(never)]
    fn wait_durable_fence_cold(
        &self,
        db: &VDatabase,
        gen_id: u64,
        ts: Ts,
    ) -> Result<Option<DurableFence>> {
        let fence = DurableFence::new(gen_id, ts);
        self.storage.wait_durable_fence(fence)?;
        if self.db_gen.load(Ordering::Acquire) == gen_id {
            self.clear_owed_through(ts);
            db.owe_after_durable(&mut self.d.lock());
        }
        Ok(None)
    }

    fn end_locked(
        &self,
        gen: &Generation,
        mut state: SwitchStateGuard<'_>,
        rollback: bool,
        async_durable: bool,
    ) -> Result<Option<DurableFence>> {
        let clean_meta = !state.validate_fully
            && state.made.is_empty()
            && state.dropped.is_empty()
            && state.undone.is_empty()
            && state.provisional_orders.is_empty()
            && state.staged_recorded_orders.is_empty()
            && state.statements.is_empty()
            && state.named.is_empty();
        if clean_meta {
            if !rollback {
                if let ActiveTx::Txn(s) = &mut state.tx {
                    if let Some(slot_opt) = Arc::get_mut(s).map(Mutex::get_mut) {
                        if let Some(txn) = slot_opt.as_mut() {
                            if txn.wrote()
                                && txn.can_recycle_in_place()
                                && self.storage.storage_gen() == gen.gen_id
                            {
                                let db = &gen.db;
                                let gen_id = gen.gen_id;
                                let mode = self.sync_mode();
                                let escrow_deltas = txn.escrow_reservation_count();
                                let durability = mode.commit_durability();
                                let res = {
                                    let mut d = self.d.lock();
                                    db.commit_opt_with_routed_in_place(
                                        txn,
                                        &mut d,
                                        durability,
                                        None::<fn() -> Result<()>>,
                                    )
                                };
                                match res {
                                    Ok((ts, _)) => {
                                        if escrow_deltas > 0 {
                                            self.storage.escrow_hits.fetch_add(
                                                u64::try_from(escrow_deltas).unwrap_or(u64::MAX),
                                                Ordering::Relaxed,
                                            );
                                        }
                                        self.committed_on(db, mode, ts);
                                        let pending_durable_ts =
                                            (mode == SyncMode::Full).then_some(ts);
                                        let dropped_txn = if let ActiveTx::Txn(owned) =
                                            std::mem::replace(&mut state.tx, ActiveTx::None)
                                        {
                                            if state.spare_txn.is_none() {
                                                state.spare_txn = Some(SpareTxn::Warm(owned));
                                                None
                                            } else {
                                                Some(owned)
                                            }
                                        } else {
                                            None
                                        };
                                        let pinned_write_trees =
                                            std::mem::take(&mut state.general_write_trees);
                                        let unpinned_shard = state.unpinned_write_shard.take();
                                        drop(state);
                                        if !pinned_write_trees.is_empty()
                                            || unpinned_shard.is_some()
                                        {
                                            self.storage.release_write_pins(
                                                &pinned_write_trees,
                                                unpinned_shard,
                                            );
                                        }
                                        drop(dropped_txn);
                                        return self.finish_committed_tail(
                                            db,
                                            gen_id,
                                            pending_durable_ts,
                                            async_durable,
                                        );
                                    }
                                    Err(e) => {
                                        *slot_opt = None;
                                        let dropped_txn = if let ActiveTx::Txn(owned) =
                                            std::mem::replace(&mut state.tx, ActiveTx::None)
                                        {
                                            if state.spare_txn.is_none() {
                                                state.spare_txn = Some(SpareTxn::Empty(owned));
                                                None
                                            } else {
                                                Some(owned)
                                            }
                                        } else {
                                            None
                                        };
                                        let pinned_write_trees =
                                            std::mem::take(&mut state.general_write_trees);
                                        let unpinned_shard = state.unpinned_write_shard.take();
                                        drop(state);
                                        if !pinned_write_trees.is_empty()
                                            || unpinned_shard.is_some()
                                        {
                                            self.storage.release_write_pins(
                                                &pinned_write_trees,
                                                unpinned_shard,
                                            );
                                        }
                                        drop(dropped_txn);
                                        return self.finish_in_place_error_cold(db, e);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if let ActiveTx::ReadOnlySnap {
                pin:
                    ReadOnlySnapPin::Autocommit {
                        slot,
                        ssi_seq_before,
                    },
                ..
            } = state.tx
            {
                state.tx = ActiveTx::None;
                let pinned_write_trees = std::mem::take(&mut state.general_write_trees);
                let unpinned_shard = state.unpinned_write_shard.take();
                drop(state);
                if !pinned_write_trees.is_empty() || unpinned_shard.is_some() {
                    self.storage
                        .release_write_pins(&pinned_write_trees, unpinned_shard);
                }
                let db = &gen.db;
                db.v.clock.close_snapshot_slot(slot);
                // A durable snapshot closed by a rollback answers nothing: the refusal that
                // rolled it back, if any, is recorded where it is returned (`Program::abort`).
                if !rollback {
                    if let Some(seq_before) = ssi_seq_before {
                        if db.v.clock.out_first_seq() != seq_before {
                            self.refused_on(db);
                            return Err(LimboError::SerializationFailure);
                        }
                    }
                    if self.sync_mode() == SyncMode::Full && self.owes.load(Ordering::Acquire) != 0
                    {
                        self.clear_owed_through(db.durable());
                    }
                }
                return Ok(None);
            }
        }
        self.end_locked_slow(gen, state, rollback, async_durable)
    }

    #[inline(never)]
    fn end_locked_slow(
        &self,
        gen: &Generation,
        state: SwitchStateGuard<'_>,
        rollback: bool,
        async_durable: bool,
    ) -> Result<Option<DurableFence>> {
        let mode = self.sync_mode();
        let durable = mode == SyncMode::Full;
        let mut pending_durable_ts: Option<Ts> = None;
        let mut committed_header_delta = false;
        let mut in_place_done: Option<Result<()>> = None;
        let db = &gen.db;
        let gen_id = gen.gen_id;
        let (
            made,
            dropped,
            provisional_orders,
            staged_recorded_orders,
            active_tx,
            pinned_write_trees,
            unpinned_shard,
        ) = {
            let mut state = state;
            if matches!(state.tx, ActiveTx::Speculative(_)) {
                // Keep speculative capture open across statements (only `finish_speculative` or
                // `abort_speculative` terminates it). On rollback, rewind overlay mutations back
                // to the capture's root savepoint while preserving `spent_pg_next_oid`.
                let pinned_write_trees = std::mem::take(&mut state.general_write_trees);
                let unpinned_shard = state.unpinned_write_shard.take();
                if rollback {
                    let mut root_overlay: Option<(OverlaySavepoint, SharedSpeculative)> = None;
                    if let ActiveTx::Speculative(spec) = &mut state.tx {
                        spec.statements.clear();
                        spec.named.clear();
                        root_overlay = Some((spec.root_savepoint, Arc::clone(&spec.overlay)));
                    }
                    state.undo_to(Mark {
                        made: 0,
                        dropped: 0,
                        staged_recorded_orders: 0,
                    });
                    drop(state);
                    self.storage
                        .release_write_pins(&pinned_write_trees, unpinned_shard);
                    if let Some((root_sp, overlay)) = root_overlay {
                        if let Some(ov) = overlay.lock().as_mut() {
                            ov.rollback_to(root_sp)?;
                        }
                    }
                    return Ok(None);
                }
                drop(state);
                self.storage
                    .release_write_pins(&pinned_write_trees, unpinned_shard);
                return Ok(None);
            }
            if matches!(
                state.tx,
                ActiveTx::ReadOnlySnap { pin, .. } if pin.is_pinned_closure()
            ) {
                // Keep closure-pinned wait-free snapshot open across statements inside the
                // closure; only `ReadOnlySnapGuard::drop` unpins it.
                let pinned_write_trees = std::mem::take(&mut state.general_write_trees);
                let unpinned_shard = state.unpinned_write_shard.take();
                drop(state);
                self.storage
                    .release_write_pins(&pinned_write_trees, unpinned_shard);
                return Ok(None);
            }
            state.validate_fully = false;
            let pinned_write_trees = std::mem::take(&mut state.general_write_trees);
            let unpinned_shard = state.unpinned_write_shard.take();
            let clean_meta = state.made.is_empty()
                && state.dropped.is_empty()
                && state.undone.is_empty()
                && state.provisional_orders.is_empty()
                && state.staged_recorded_orders.is_empty()
                && state.statements.is_empty()
                && state.named.is_empty();
            if clean_meta {
                if let ActiveTx::ReadOnlySnap {
                    pin:
                        ReadOnlySnapPin::Autocommit {
                            slot,
                            ssi_seq_before,
                        },
                    ..
                } = state.tx
                {
                    state.tx = ActiveTx::None;
                    drop(state);
                    self.storage
                        .release_write_pins(&pinned_write_trees, unpinned_shard);
                    db.v.clock.close_snapshot_slot(slot);
                    if !rollback {
                        if let Some(seq_before) = ssi_seq_before {
                            if db.v.clock.out_first_seq() != seq_before {
                                self.refused_on(db);
                                return Err(LimboError::SerializationFailure);
                            }
                        }
                        if durable && self.owes.load(Ordering::Acquire) != 0 {
                            self.clear_owed_through(db.durable());
                        }
                    }
                    return Ok(None);
                }
                let active_tx = std::mem::replace(&mut state.tx, ActiveTx::None);
                (
                    Vec::new(),
                    Vec::new(),
                    FxHashMap::default(),
                    Vec::new(),
                    active_tx,
                    pinned_write_trees,
                    unpinned_shard,
                )
            } else {
                state.statements.clear();
                state.named.clear();
                let made = std::mem::take(&mut state.made);
                let dropped = std::mem::take(&mut state.dropped);
                state.undone.clear();
                let provisional_orders = std::mem::take(&mut state.provisional_orders);
                let staged_recorded_orders = std::mem::take(&mut state.staged_recorded_orders);
                let active_tx = std::mem::replace(&mut state.tx, ActiveTx::None);
                (
                    made,
                    dropped,
                    provisional_orders,
                    staged_recorded_orders,
                    active_tx,
                    pinned_write_trees,
                    unpinned_shard,
                )
            }
        };
        // A commit that drops a tree waits whatever the connection asks, as 19's does one that drops
        // a relation (`RecordTransactionCommit`'s `nrels > 0`, REL_19_0
        // src/backend/access/transam/xact.c).
        let mode = if mode == SyncMode::Async && !dropped.is_empty() {
            SyncMode::Deferred
        } else {
            mode
        };
        let (shared, read_snap_ended) = match active_tx {
            ActiveTx::None => (None, None),
            ActiveTx::ReadOnlySnap { pin, .. } => match pin {
                ReadOnlySnapPin::Autocommit {
                    slot,
                    ssi_seq_before,
                } => {
                    db.v.clock.close_snapshot_slot(slot);
                    (None, Some(ssi_seq_before))
                }
                ReadOnlySnapPin::PinnedClosure { slot } => {
                    db.v.clock.close_snapshot_slot(slot);
                    (None, Some(None))
                }
                ReadOnlySnapPin::BorrowedClosure => (None, None),
            },
            ActiveTx::Txn(s) => (Some(s), None),
            ActiveTx::Speculative(_) => (None, None),
        };
        let mut returned_scratch: Option<TxnScratch> = None;
        let mut shared = shared;
        if in_place_done.is_none() && !rollback && self.storage.storage_gen() == gen_id {
            if let Some(mut s) = shared.take() {
                let ran_in_place = if let Some(slot_opt) = Arc::get_mut(&mut s).map(Mutex::get_mut)
                {
                    if let Some(txn) = slot_opt.as_mut() {
                        if txn.wrote() && txn.can_recycle_in_place() {
                            let escrow_deltas = txn.escrow_reservation_count();
                            let durability = mode.commit_durability();
                            let res = {
                                let mut d = self.d.lock();
                                db.commit_opt_with_routed_in_place(
                                    txn,
                                    &mut d,
                                    durability,
                                    None::<fn() -> Result<()>>,
                                )
                            };
                            match res {
                                Ok((ts, _)) => {
                                    if escrow_deltas > 0 {
                                        self.storage.escrow_hits.fetch_add(
                                            u64::try_from(escrow_deltas).unwrap_or(u64::MAX),
                                            Ordering::Relaxed,
                                        );
                                    }
                                    self.committed_on(db, mode, ts);
                                    if mode == SyncMode::Full {
                                        pending_durable_ts = Some(ts);
                                    }
                                    in_place_done = Some(Ok(()));
                                    true
                                }
                                Err(e) => {
                                    *slot_opt = None;
                                    in_place_done = Some(Err(e));
                                    true
                                }
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                } else {
                    false
                };
                if ran_in_place {
                    let mut state = self.lock_state();
                    if self.db_gen.load(Ordering::Acquire) == gen_id && state.spare_txn.is_none() {
                        state.spare_txn =
                            Some(if in_place_done.as_ref().is_some_and(Result::is_ok) {
                                SpareTxn::Warm(s)
                            } else {
                                SpareTxn::Empty(s)
                            });
                    }
                } else {
                    shared = Some(s);
                }
            }
        }
        let ended = if let Some(done) = in_place_done {
            done
        } else {
            let txn = shared.as_ref().and_then(|s| s.lock().take());
            if let Some(shared) = shared {
                if Arc::strong_count(&shared) == 1 {
                    let mut state = self.lock_state();
                    if self.db_gen.load(Ordering::Acquire) == gen_id && state.spare_txn.is_none() {
                        state.spare_txn = Some(SpareTxn::Empty(shared));
                    }
                }
            }
            match txn {
                Some(txn) => {
                    if rollback {
                        let mut d = self.d.lock();
                        match db.abort_returning_scratch(txn, &mut d) {
                            Ok(scratch) => {
                                returned_scratch = scratch;
                                Ok(())
                            }
                            Err(e) => Err(e),
                        }
                    } else if txn.wrote() && self.storage.storage_gen() != gen_id {
                        let mut d = self.d.lock();
                        match db.abort_returning_scratch(txn, &mut d) {
                            Ok(scratch) => {
                                returned_scratch = scratch;
                                Err(LimboError::SchemaConflict)
                            }
                            Err(e) => Err(e),
                        }
                    } else {
                        let seen_ts = txn.max_seen_ts();
                        let unwritten = if txn.wrote() {
                            Ok((Some(txn), None))
                        } else {
                            db.end_unwritten_durable_if(txn, durable)
                        };
                        match unwritten {
                            Ok((Some(txn), _)) => {
                                let escrow_deltas = txn.escrow_reservation_count();
                                let has_header_updates = txn.has_header_updates();
                                let durability = mode.commit_durability();
                                #[cfg(test)]
                                let pause_hook = if has_header_updates {
                                    self.storage.commit_pause.lock().take().map(
                                        |(entered, release)| {
                                            move || {
                                                entered.send(()).ok();
                                                release.recv().ok();
                                                Ok(())
                                            }
                                        },
                                    )
                                } else {
                                    None
                                };
                                #[cfg(not(test))]
                                let pause_hook = None::<fn() -> Result<()>>;
                                let mut d = self.d.lock();
                                db.commit_opt_with_routed_returning_scratch(
                                    txn, &mut d, durability, pause_hook,
                                )
                                .map(|(ts, _, scratch)| {
                                    if escrow_deltas > 0 {
                                        self.storage.escrow_hits.fetch_add(
                                            u64::try_from(escrow_deltas).unwrap_or(u64::MAX),
                                            Ordering::Relaxed,
                                        );
                                    }
                                    committed_header_delta = has_header_updates;
                                    returned_scratch = scratch;
                                    self.committed_on(db, mode, ts);
                                    if mode == SyncMode::Full {
                                        pending_durable_ts = Some(ts);
                                    }
                                })
                            }
                            Ok((None, scratch)) => {
                                returned_scratch = scratch;
                                self.read_at_on(db, mode, seen_ts);
                                if mode == SyncMode::Off {
                                    db.record_unflushed_external(seen_ts);
                                } else if durable && self.owes.load(Ordering::Acquire) != 0 {
                                    self.clear_owed_through(db.durable());
                                }
                                Ok(())
                            }
                            Err(e) => Err(e),
                        }
                    }
                }
                None if rollback => Ok(()),
                None => {
                    if let Some(Some(seq_before)) = read_snap_ended {
                        if db.v.clock.out_first_seq() != seq_before {
                            Err(LimboError::SerializationFailure)
                        } else {
                            Ok(())
                        }
                    } else {
                        Ok(())
                    }
                }
            }
        };
        if let Some(scratch) = returned_scratch {
            *self.scratch.lock() = Some(scratch);
        }
        // A transaction that didn't commit leaves the trees it made named by no schema row: they
        // are dropped, a failed commit's too. A commit whose flush failed may be durable, but its
        // log is then refused (the redo log is poisoned), so its trees stay for recovery to judge.
        // A failed commit's refusal is returned here; a rollback's, if an error caused it, where
        // that error is returned (`Program::abort`, `Connection::renew_snapshot`,
        // `Connection::record_versioned_refusal`), so a clean reset or drop depends on nothing.
        if ended.is_err() {
            self.refused_on(db);
        }
        if rollback || ended.is_err() {
            if !made.is_empty() {
                let mut state = self.lock_state();
                if self.db_gen.load(Ordering::Acquire) == gen_id {
                    for tree in &made {
                        state.local_orders.remove(tree);
                    }
                }
            }
            drop(provisional_orders);
            for (_, slot, _) in staged_recorded_orders {
                slot.revert_staged();
            }
        } else {
            if committed_header_delta {
                self.storage.sync_schema_cookie_from_db();
            }
            for (tree, slot, order) in staged_recorded_orders {
                if dropped.contains(&tree) {
                    slot.revert_staged();
                } else {
                    slot.commit_recorded(Some(order));
                }
            }
            if !provisional_orders.is_empty() {
                let mut orders = gen.orders.write();
                for (tree, slot) in provisional_orders {
                    if !dropped.contains(&tree) {
                        if db.has_recorded_order(tree) {
                            if let Some(order) = slot.get_cloned() {
                                slot.commit_recorded(Some(order));
                            }
                        } else if !slot.is_recorded() {
                            slot.revert_staged();
                        }
                        if !db.v.tree_retired(tree) {
                            orders.insert(tree, slot);
                        }
                    }
                }
            }
            self.finish_committed_drops_on(gen, &dropped);
        }
        self.storage
            .release_write_pins(&pinned_write_trees, unpinned_shard);
        if db.v.has_pending_escrow_quiesces() {
            self.drain_pending_escrow_quiesces_cold(db);
        }
        ended?;
        if self.storage.pending_escrow_flag.load(Ordering::Acquire) {
            self.drain_pending_escrow_promotions_on(db);
        }
        if let Some(ts) = pending_durable_ts {
            return self.wait_or_return_durable_fence(db, gen_id, ts, async_durable);
        }
        Ok(None)
    }

    /// Lock-free check of whether any row/column on this storage has active or quiesced
    /// transactional escrow entries (`docs/design/engine.md §16.8`).
    #[inline]
    pub(crate) fn has_active_escrow(&self) -> bool {
        self.db().v.has_escrow()
    }

    /// Reads any active or pre-quiesce escrow column overrides for `(tree, rowid)` at `snap_start`
    /// (plus own uncommitted escrow deltas when `txn` is `Some`) on `db`.
    fn escrow_overrides_for_row(
        &self,
        db: &VDatabase,
        tree: u64,
        rowid: i64,
        snap_start: Ts,
        txn: Option<&mut Txn>,
        is_postgres: bool,
    ) -> Result<SmallVec<[(u16, i64); 2]>> {
        let rowid8 = rowid_key(rowid);
        db.v.escrow_overrides_for_snapshot(tree, &rowid8, snap_start, txn, |domain| {
            if is_postgres {
                PgIntDomain::from_escrow_domain(domain).overflow_error()
            } else {
                LimboError::IntegerOverflow
            }
        })
    }

    /// Reads an escrowed column value for the connection's currently active transaction or
    /// read-only snapshot (used by the VDBE's cold `Insn::Column` / `Insn::ColumnRange` overlay so
    /// scans, joins, and aggregates always see exact transactional escrow values).
    pub(crate) fn read_escrow_column_current(
        &self,
        tree: u64,
        rowid: i64,
        col_idx: u16,
        is_postgres: bool,
    ) -> Result<Option<i64>> {
        let db = self.db();
        if !db.v.tree_has_escrow(tree) {
            return Ok(None);
        }
        let active = {
            let state = self.lock_state();
            match &state.tx {
                ActiveTx::Txn(shared) => ActiveEscrowRead::Txn(shared.clone()),
                ActiveTx::ReadOnlySnap { snap, .. } => ActiveEscrowRead::Snap(snap.start),
                ActiveTx::Speculative(spec) => {
                    let rowid8 = rowid_key(rowid);
                    let in_overlay = spec.overlay.lock().as_ref().is_some_and(|ov| {
                        !matches!(
                            ov.lookup(tree, &rowid8),
                            super::version::OverlayLookup::Fallthrough
                        )
                    });
                    if in_overlay {
                        return Ok(None);
                    }
                    ActiveEscrowRead::Snap(spec.snap.start)
                }
                ActiveTx::None => return Ok(None),
            }
        };
        let rowid8 = rowid_key(rowid);
        let on_overflow = |domain| {
            if is_postgres {
                PgIntDomain::from_escrow_domain(domain).overflow_error()
            } else {
                LimboError::IntegerOverflow
            }
        };
        match active {
            ActiveEscrowRead::Txn(shared) => {
                let mut guard = shared.lock();
                let Some(txn) = guard.as_mut() else {
                    return Ok(None);
                };
                let start = txn.snapshot().start;
                db.v.escrow_column_override_at(
                    tree,
                    &rowid8,
                    col_idx,
                    start,
                    Some(txn),
                    on_overflow,
                )
            }
            ActiveEscrowRead::Snap(start) => {
                db.v.escrow_column_override_at(tree, &rowid8, col_idx, start, None, on_overflow)
            }
        }
    }

    /// Reads all active or pre-quiesce escrow column overrides for `(tree, rowid)` in the
    /// connection's current transaction or read-only snapshot (used by the VDBE's cold
    /// `Insn::RowData` overlay so xfer-style `INSERT ... SELECT *` copies exact escrow values).
    pub(crate) fn read_escrow_overrides_current(
        &self,
        tree: u64,
        rowid: i64,
        is_postgres: bool,
    ) -> Result<SmallVec<[(u16, i64); 2]>> {
        let db = self.db();
        if !db.v.tree_has_escrow(tree) {
            return Ok(SmallVec::new());
        }
        let active = {
            let state = self.lock_state();
            match &state.tx {
                ActiveTx::Txn(shared) => ActiveEscrowRead::Txn(shared.clone()),
                ActiveTx::ReadOnlySnap { snap, .. } => ActiveEscrowRead::Snap(snap.start),
                ActiveTx::Speculative(spec) => {
                    let rowid8 = rowid_key(rowid);
                    let in_overlay = spec.overlay.lock().as_ref().is_some_and(|ov| {
                        !matches!(
                            ov.lookup(tree, &rowid8),
                            super::version::OverlayLookup::Fallthrough
                        )
                    });
                    if in_overlay {
                        return Ok(SmallVec::new());
                    }
                    ActiveEscrowRead::Snap(spec.snap.start)
                }
                ActiveTx::None => return Ok(SmallVec::new()),
            }
        };
        match active {
            ActiveEscrowRead::Txn(shared) => {
                let mut guard = shared.lock();
                let Some(txn) = guard.as_mut() else {
                    return Ok(SmallVec::new());
                };
                let start = txn.snapshot().start;
                self.escrow_overrides_for_row(&db, tree, rowid, start, Some(txn), is_postgres)
            }
            ActiveEscrowRead::Snap(start) => {
                self.escrow_overrides_for_row(&db, tree, rowid, start, None, is_postgres)
            }
        }
    }

    fn pin_general_write_tree_for_txn(&self, tree: u64) -> bool {
        let mut state = self.lock_state();
        if state.general_write_trees.contains(&tree) {
            return false;
        }
        self.storage.pin_general_write_tree(tree);
        state.general_write_trees.push(tree);
        true
    }

    fn unpin_newly_pinned_write_tree(&self, tree: u64, newly_pinned: bool) {
        if !newly_pinned {
            return;
        }
        let mut state = self.lock_state();
        if let Some(pos) = state.general_write_trees.iter().position(|&t| t == tree) {
            state.general_write_trees.remove(pos);
            drop(state);
            self.storage.unpin_general_write_tree(tree);
        }
    }

    fn pin_unpinned_write_shard_for_txn(&self) -> Option<usize> {
        let mut state = self.lock_state();
        if state.unpinned_write_shard.is_some() {
            return None;
        }
        let idx = self.storage.pin_unpinned_write_shard();
        state.unpinned_write_shard = Some(idx);
        Some(idx)
    }

    fn unpin_unpinned_write_shard_for_txn(&self, newly_pinned: Option<usize>) {
        let Some(idx) = newly_pinned else {
            return;
        };
        let mut state = self.lock_state();
        if state.unpinned_write_shard == Some(idx) {
            state.unpinned_write_shard = None;
            drop(state);
            self.storage.unpin_unpinned_write_shard(idx);
        }
    }

    /// Pins `tree` against concurrent escrow promotion for this transaction and quiesces any
    /// active escrowed rows on `tree` before opening a general VDBE write cursor or `clear`.
    fn prepare_general_write_tree_on(&self, db: &VDatabase, tree: u64) -> Result<()> {
        if db.v.escrow_table().is_none() && !self.storage.escrow_enabled.load(Ordering::Acquire) {
            let newly_sharded = self.pin_unpinned_write_shard_for_txn();
            if db.v.escrow_table().is_none() && !self.storage.escrow_enabled.load(Ordering::SeqCst)
            {
                return Ok(());
            }
            self.unpin_unpinned_write_shard_for_txn(newly_sharded);
        }
        let newly_pinned = self.pin_general_write_tree_for_txn(tree);
        if !db.v.tree_has_active_escrow(tree) {
            return Ok(());
        }
        let res = {
            let _trans = self.storage.escrow_transition.lock();
            let mut d = self.d.lock();
            db.quiesce_escrow_tree(&mut d, tree)
        };
        match res {
            Ok(_) => Ok(()),
            Err(err) => {
                self.unpin_newly_pinned_write_tree(tree, newly_pinned);
                if matches!(err, LimboError::WriteWriteConflict) && self.own_txn_holds_escrow() {
                    db.v.request_escrow_tree_quiesce(tree);
                }
                Err(err)
            }
        }
    }

    fn own_txn_holds_escrow(&self) -> bool {
        let shared = {
            let state = self.lock_state();
            state.shared_txn().cloned()
        };
        shared
            .as_ref()
            .is_some_and(|s| s.lock().as_ref().is_some_and(Txn::holds_escrow))
    }

    /// Quiesces a single active escrowed row `(tree, rowid)` before a direct `PointUpdate`,
    /// `PointDelete`, or `PointInsert`.
    fn quiesce_escrow_row_for_write_on(
        &self,
        db: &VDatabase,
        tree: u64,
        rowid: i64,
        own_holds_escrow: bool,
    ) -> Result<()> {
        let rowid8 = rowid_key(rowid);
        if !db.v.row_has_active_escrow(tree, &rowid8) {
            return Ok(());
        }
        let res = {
            let _trans = self.storage.escrow_transition.lock();
            let mut d = self.d.lock();
            db.quiesce_escrow_row(&mut d, tree, &rowid8)
        };
        match res {
            Ok(_) => Ok(()),
            Err(err) => {
                if matches!(err, LimboError::WriteWriteConflict) && own_holds_escrow {
                    db.v.request_escrow_tree_quiesce(tree);
                }
                Err(err)
            }
        }
    }

    /// Lazily enables escrow and registers `(tree, rowid, col_idx)` with `domain` when `tree`
    /// has no kept `COLUMNAR` feed and no active general write cursor.
    fn try_register_escrow_slot_on(
        &self,
        db: &VDatabase,
        tree: u64,
        rowid: i64,
        col_idx: u16,
        domain: IntDomain,
    ) -> Result<EscrowRegOutcome> {
        if db.has_column_feed(tree) {
            return Ok(EscrowRegOutcome::Declined);
        }
        if self.storage.ensure_escrow_enabled().is_none() {
            return Ok(EscrowRegOutcome::Declined);
        }
        let _trans = self.storage.escrow_transition.lock();
        if !self.storage.unpinned_writes_drained() {
            return Ok(EscrowRegOutcome::OpenWriter);
        }
        if db.has_column_feed(tree) || self.storage.is_general_write_pinned(tree) {
            return Ok(EscrowRegOutcome::Declined);
        }
        let rowid8 = rowid_key(rowid);
        if db.v.escrow_column_for(tree, &rowid8, col_idx).is_some() {
            if let Some(reg_at) = db.v.escrow_registered_at(tree, &rowid8, col_idx) {
                self.storage.note_escrow_registered_at(reg_at);
            }
            return Ok(EscrowRegOutcome::Registered);
        }
        let registered = {
            let mut d = self.d.lock();
            db.register_escrow_column_if(&mut d, tree, &rowid8, col_idx, domain, || {
                !self.storage.is_general_write_pinned(tree)
            })
        };
        match registered {
            Ok(Some(_)) => {
                let reg_at =
                    db.v.escrow_registered_at(tree, &rowid8, col_idx)
                        .unwrap_or_else(|| db.v.clock.published());
                self.storage.note_escrow_registered_at(reg_at);
                Ok(EscrowRegOutcome::Registered)
            }
            Err(LimboError::WriteWriteConflict) => Ok(EscrowRegOutcome::OpenWriter),
            Ok(None)
            | Err(
                LimboError::InvalidArgument(_)
                | LimboError::MemoryBudget(_)
                | LimboError::IntegerOverflow,
            ) => Ok(EscrowRegOutcome::Declined),
            Err(err) => Err(err),
        }
    }

    #[cfg(test)]
    fn try_register_escrow_slot(
        &self,
        tree: u64,
        rowid: i64,
        col_idx: u16,
        domain: IntDomain,
    ) -> Result<EscrowRegOutcome> {
        let gen = self.current_gen();
        self.try_register_escrow_slot_on(&gen.db, tree, rowid, col_idx, domain)
    }

    fn drain_pending_escrow_quiesces_on(&self, db: &VDatabase) -> Result<()> {
        let drained = db.v.take_pending_escrow_quiesce_trees();
        if drained.is_empty() {
            return Ok(());
        }
        let mut first_err: Option<LimboError> = None;
        for tree in drained {
            if !db.v.tree_has_active_escrow(tree) {
                continue;
            }
            let res = {
                let _trans = self.storage.escrow_transition.lock();
                let mut d = self.d.lock();
                db.quiesce_escrow_tree(&mut d, tree)
            };
            match res {
                Ok(_) => {}
                Err(LimboError::WriteWriteConflict) => {
                    db.v.request_escrow_tree_quiesce(tree);
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    #[cfg(test)]
    fn drain_pending_escrow_quiesces(&self) -> Result<()> {
        let gen = self.current_gen();
        self.drain_pending_escrow_quiesces_on(&gen.db)
    }

    fn drain_pending_escrow_promotions_on(&self, db: &VDatabase) {
        let drained = {
            let mut pending = self.storage.pending_escrow.lock();
            self.storage
                .pending_escrow_flag
                .store(false, Ordering::Release);
            std::mem::take(&mut *pending)
        };
        if drained.is_empty() {
            return;
        }
        for promo in drained {
            if matches!(
                self.try_register_escrow_slot_on(
                    db,
                    promo.tree,
                    promo.rowid,
                    promo.col_idx,
                    promo.domain,
                ),
                Ok(EscrowRegOutcome::OpenWriter)
            ) {
                self.storage.queue_pending_escrow(promo);
            }
        }
    }

    /// Verifies that `index_tree` is already durably recorded as [`KeyOrder::UniqueIntBe8`].
    /// Unrecorded freshly created empty index trees fall back once to VDBE so `Op::Ordered` is
    /// committed atomically inside the write transaction with zero eager `log_alone()`.
    fn ensure_unique_int_index_order_on(gen: &Generation, index_tree: u64) -> Result<bool> {
        let Some(slot) = gen.orders.read().get(&index_tree).cloned() else {
            return Ok(false);
        };
        Ok(slot.is_recorded()
            && slot
                .get_cloned()
                .is_some_and(|existing| matches!(existing, KeyOrder::UniqueIntBe8(_))))
    }

    /// Generation-cached variant of [`Self::ensure_unique_int_index_order_on`]: once an index
    /// tree's recorded [`KeyOrder::UniqueIntBe8`] is verified in `gen.gen_id`, its recorded order
    /// is immutable for that generation so subsequent executions skip `gen.orders.read()`.
    #[inline]
    fn ensure_unique_int_index_order_cached(
        gen: &Generation,
        index_tree: u64,
        cache: &mut FastRowidCache,
    ) -> Result<bool> {
        if cache.gen_id == gen.gen_id
            && cache.verified_unique_int_tree == index_tree
            && index_tree != 0
        {
            return Ok(true);
        }
        let ok = Self::ensure_unique_int_index_order_on(gen, index_tree)?;
        if ok && cache.gen_id == gen.gen_id {
            cache.verified_unique_int_tree = index_tree;
        }
        Ok(ok)
    }

    fn begin_direct_write_txn_on(
        &self,
        gen: &Generation,
        schema_cookie: u32,
        opening: Opening,
    ) -> Result<Option<PreparedDirectWrite>> {
        let in_txn = opening.in_transaction();
        // Mirror `vdbe/execute.rs` autocommit write fast path: capture `published()` BEFORE
        // validating the cached schema cookie so a prior DDL on this connection does not leave a
        // stale `header_at` (spurious `SchemaConflict`), while any concurrent catalog change after
        // this point is still caught at commit (`Switch::pager_read_begins`, `AC-NS.2.1`).
        let autocommit_header_at = (!in_txn).then(|| gen.db.v.clock.published());
        if self.storage.storage_gen() != gen.gen_id {
            return if self.active_bursts.load(Ordering::Acquire) != 0 {
                Err(LimboError::SchemaConflict)
            } else {
                Ok(None)
            };
        }
        if self.is_speculative() || !self.schema_cookie_matches_on_gen(gen.gen_id, schema_cookie) {
            return Ok(None);
        }
        let (shared, opened_txn, is_read_committed) = {
            let mut state = self.lock_state();
            if self.db_gen.load(Ordering::Relaxed) != gen.gen_id {
                return Ok(None);
            }
            if in_txn {
                if matches!(
                    state.tx,
                    ActiveTx::ReadOnlySnap { .. } | ActiveTx::Speculative(_)
                ) || state.failed.is_some()
                    || !state.made.is_empty()
                    || !state.dropped.is_empty()
                    || !state.undone.is_empty()
                {
                    return Ok(None);
                }
                let is_rc = state.level.is_some_and(Level::statement_snapshots);
                match &state.tx {
                    ActiveTx::Txn(t) => (t.clone(), false, is_rc),
                    ActiveTx::None => (
                        self.txn_locked_on(gen, &mut state, true, opening)?,
                        true,
                        is_rc,
                    ),
                    ActiveTx::ReadOnlySnap { .. } | ActiveTx::Speculative(_) => return Ok(None),
                }
            } else {
                if !matches!(state.tx, ActiveTx::None)
                    || state.failed.is_some()
                    || !state.statements.is_empty()
                    || !state.named.is_empty()
                    || !state.made.is_empty()
                    || !state.dropped.is_empty()
                    || !state.undone.is_empty()
                {
                    return Ok(None);
                }
                if let Some(at) = autocommit_header_at {
                    self.header_at.store(at, Ordering::Release);
                }
                let is_rc = state.level.is_some_and(Level::statement_snapshots);
                (
                    self.txn_locked_on(gen, &mut state, true, opening)?,
                    true,
                    is_rc,
                )
            }
        };
        let sp = {
            let mut guard = shared.lock();
            let Some(txn) = guard.as_mut() else {
                drop(guard);
                self.rollback_opened_for_fallback_on(gen, opened_txn)?;
                return Ok(None);
            };
            // Only an unsealed single-key write's key probes renew a snapshot begun before the
            // epoch's seal; every other direct write reads at a sealed snapshot.
            if txn.has_buffered_writes()
                || (opening != Opening::AutocommitUnsealed && txn.takes_unsealed_renewal())
            {
                drop(guard);
                self.rollback_opened_for_fallback_on(gen, opened_txn)?;
                return Ok(None);
            }
            if txn.has_staged_fresh_trees() {
                let mut d = Descender::new();
                gen.db.v.demote_staged_fresh_trees(&mut d, txn)?;
            }
            if in_txn {
                Some(txn.savepoint())
            } else {
                None
            }
        };
        if self.storage.storage_gen() != gen.gen_id {
            self.rollback_opened_for_fallback_on(gen, opened_txn)?;
            return if self.active_bursts.load(Ordering::Acquire) != 0 {
                Err(LimboError::SchemaConflict)
            } else {
                Ok(None)
            };
        }
        if !self.schema_cookie_matches_on_gen(gen.gen_id, schema_cookie) {
            self.rollback_opened_for_fallback_on(gen, opened_txn)?;
            return Ok(None);
        }
        #[cfg(test)]
        self.direct_write_before_mutate_paused();
        Ok(Some(PreparedDirectWrite {
            shared,
            opened_txn,
            sp,
            is_read_committed,
        }))
    }

    #[cfg(test)]
    fn begin_direct_write_txn(
        &self,
        schema_cookie: u32,
        opening: Opening,
    ) -> Result<Option<PreparedDirectWrite>> {
        let gen = self.current_gen_fresh();
        self.begin_direct_write_txn_on(&gen, schema_cookie, opening)
    }

    fn rollback_direct_write_for_fallback_on(
        &self,
        gen: &Generation,
        prep: &PreparedDirectWrite,
    ) -> Result<()> {
        if prep.opened_txn {
            let _ = self.end_with_gen(gen, true, false)?;
        } else if let Some(sp) = prep.sp {
            let mut guard = prep.shared.lock();
            if let Some(txn) = guard.as_mut() {
                let mut d = self.d.lock();
                gen.db.rollback_to(&mut d, txn, sp)?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn rollback_direct_write_for_fallback(&self, prep: &PreparedDirectWrite) -> Result<()> {
        let gen = self.current_gen();
        self.rollback_direct_write_for_fallback_on(&gen, prep)
    }

    #[inline]
    fn error_needs_refusal_settle(err: &LimboError) -> bool {
        matches!(
            err,
            LimboError::Constraint(_)
                | LimboError::ForeignKeyConstraint(_)
                | LimboError::Raise(..)
                | LimboError::Postgres { .. }
                | LimboError::IntegerOverflow
                | LimboError::ParseError(_)
                | LimboError::TooBig
                | LimboError::SqlError(_)
                | LimboError::InvalidArgument(_)
                | LimboError::ConversionError(_)
        )
    }

    /// At `FULL`, a constraint, raise, or dialect/arithmetic refusal from a direct write exposes
    /// what its open snapshot observed; settle that snapshot durably before rolling back the
    /// transaction (`T-T1.3.1`, mirroring `Program::abort`'s `settle_shown_snapshot`).
    #[inline]
    fn settle_direct_refusal_on(&self, gen: &Generation, err: &LimboError) -> Option<LimboError> {
        if Self::error_needs_refusal_settle(err) {
            self.settle_open_snapshot_on(gen).err()
        } else {
            None
        }
    }

    /// Maps a versioned storage missing-tree error (`"versioned storage: no tree N"`) to
    /// [`LimboError::SchemaConflict`] when tree `N` was dropped concurrently (`AC-NS.2.1`).
    #[cold]
    #[inline(never)]
    pub(crate) fn map_dropped_tree_error(&self, err: LimboError) -> LimboError {
        let LimboError::InternalError(ref msg) = err else {
            return err;
        };
        let Some(missing_id) = msg
            .strip_prefix("versioned storage: no tree ")
            .and_then(|s| s.parse::<u64>().ok())
        else {
            return err;
        };
        let gen = self.current_gen();
        let tree_dropped = gen.db.v.tree_retired(missing_id)
            || matches!(
                gen.db.v.with_tree_for_txn(missing_id, 0, |_| Ok(())),
                Err(LimboError::InternalError(ref m))
                    if m.starts_with("versioned storage: no tree ")
            );
        if tree_dropped {
            return LimboError::SchemaConflict;
        }
        err
    }

    #[cold]
    #[inline(never)]
    fn map_retired_tree_error_on(
        &self,
        gen: &Generation,
        target: DirectWriteTarget,
        err: LimboError,
    ) -> LimboError {
        let LimboError::InternalError(ref msg) = err else {
            return err;
        };
        let Some(missing_id) = msg
            .strip_prefix("versioned storage: no tree ")
            .and_then(|s| s.parse::<u64>().ok())
        else {
            return err;
        };
        let targets_plan_tree = missing_id == target.table_tree
            || target.index_tree.is_some_and(|idx| idx == missing_id);
        if !targets_plan_tree {
            return err;
        }
        let tree_missing_now = gen.db.v.tree_retired(missing_id)
            || matches!(
                gen.db.v.with_tree_for_txn(missing_id, 0, |_| Ok(())),
                Err(LimboError::InternalError(ref m))
                    if m.starts_with("versioned storage: no tree ")
            )
            || !self.schema_cookie_matches_on_gen(gen.gen_id, target.schema_cookie);
        if tree_missing_now {
            return LimboError::SchemaConflict;
        }
        err
    }

    /// Unified single-lock in-place autocommit direct-write runner (`PointInsert`, `PointUpdate`,
    /// `PointDelete`): re-begins the connection's warm recycled [`Txn`] inside one
    /// [`SwitchStateMutex::try_lock_idle_clean`] scope with zero `Arc` clones, zero `shared.lock()`
    /// round-trips, zero `self.d.lock()` acquisitions, zero `publish_fast_flags` stores, and zero
    /// `clock.published()` cross-core loads (`AC-NS.2.1`, `T-T1.3.1`).
    ///
    /// Returns [`AutocommitDirectAttempt::UseGeneralPath`] whenever the general path is needed
    /// (explicit transaction, cold un-warmed `spare_txn`, active escrow, `SyncMode::Full` with
    /// externally owed `OFF` writes, or cold auto-rowid allocator seeding).
    #[inline]
    fn run_autocommit_direct_write_on(
        &self,
        gen: &Generation,
        target: DirectWriteTarget,
        opts: DirectWriteOpts<'_>,
        d: &mut Descender,
        mutate: impl FnOnce(&mut Txn, &mut Descender) -> AutocommitMutateStep,
    ) -> AutocommitDirectAttempt {
        if opts.in_txn || self.is_speculative() {
            return AutocommitDirectAttempt::UseGeneralPath;
        }
        let db = &gen.db;
        if db.v.escrow_table().is_some() {
            return AutocommitDirectAttempt::UseGeneralPath;
        }
        if self.storage.storage_gen() != gen.gen_id {
            return if self.active_bursts.load(Ordering::Acquire) != 0 {
                AutocommitDirectAttempt::Handled(Err(LimboError::SchemaConflict))
            } else {
                AutocommitDirectAttempt::Handled(Ok(DirectWriteOutcome::Fallback))
            };
        }
        if !self.schema_cookie_matches_on_gen(gen.gen_id, target.schema_cookie) {
            return AutocommitDirectAttempt::Handled(Ok(DirectWriteOutcome::Fallback));
        }
        let mode = self.sync_mode();
        let Some(spare_guard) = self.state.try_lock_idle_clean(&self.fast_header) else {
            return AutocommitDirectAttempt::Handled(Ok(DirectWriteOutcome::Fallback));
        };
        if self.db_gen.load(Ordering::Relaxed) != gen.gen_id {
            return AutocommitDirectAttempt::Handled(Ok(DirectWriteOutcome::Fallback));
        }
        let level = spare_guard.level();
        let mut guard = WarmAutocommitGuard::new(spare_guard);
        let Some(txn) = guard.arm_and_txn_mut() else {
            return AutocommitDirectAttempt::UseGeneralPath;
        };
        if let Err(err) = db.rebegin_in_place(txn, true, true) {
            guard.discard_and_release();
            return AutocommitDirectAttempt::Handled(Err(err));
        }
        if let Some(lvl) = level {
            txn.isolate(lvl.rules());
        }
        let start = txn.start;
        if mode == SyncMode::Full && self.owed_by_snapshot_on(db, start).is_some() {
            let txn_owned = guard.take_txn_and_release();
            return self.abort_attempt_then_cold(
                db,
                txn_owned,
                d,
                AutocommitDirectAttempt::UseGeneralPath,
            );
        }
        // Validate generation and schema cookie AFTER pinning `txn.start`: paired with
        // `install_snapshot`'s `Release` generation bump and `SchemaHeaderWriteGuard`'s
        // pre-commit `SeqCst` odd-mark, any swap or DDL at `<= start` fails here and any DDL
        // at `> start` fails `catalog.changed_at > txn.schema_seen` (`start`) at commit (`AC-NS.2.1`).
        if self.storage.storage_gen() != gen.gen_id {
            let txn_owned = guard.take_txn_and_release();
            let next = if self.active_bursts.load(Ordering::Acquire) != 0 {
                AutocommitDirectAttempt::Handled(Err(LimboError::SchemaConflict))
            } else {
                AutocommitDirectAttempt::Handled(Ok(DirectWriteOutcome::Fallback))
            };
            return self.abort_attempt_then_cold(db, txn_owned, d, next);
        }
        if !self.schema_cookie_matches_on_gen(gen.gen_id, target.schema_cookie) {
            let txn_owned = guard.take_txn_and_release();
            return self.abort_attempt_then_cold(
                db,
                txn_owned,
                d,
                AutocommitDirectAttempt::Handled(Ok(DirectWriteOutcome::Fallback)),
            );
        }
        #[cfg(test)]
        self.direct_write_before_mutate_paused();

        match mutate(txn, d) {
            AutocommitMutateStep::Written {
                changes,
                last_insert_rowid,
            } => {
                if !txn.wrote() || !txn.can_recycle_in_place() {
                    let txn_owned = guard.take_txn_and_release();
                    return self.abort_attempt_then_cold(
                        db,
                        txn_owned,
                        d,
                        AutocommitDirectAttempt::UseGeneralPath,
                    );
                }
                let seen = txn.start.max(txn.max_seen_ts());
                if self.storage.storage_gen() != gen.gen_id {
                    let txn_owned = guard.take_txn_and_release();
                    return self.abort_attempt_then_cold(
                        db,
                        txn_owned,
                        d,
                        AutocommitDirectAttempt::Handled(Err(LimboError::SchemaConflict)),
                    );
                }
                // Never acquire `SkipRegistry::entries` while holding `Switch::state` (ABBA with
                // `SkipRegistry::{probe,set_checked_with_build,pin_build_at,write_checked}` ->
                // `Switch::lock_state()`): on the cold path where a skipping summary was installed
                // concurrently, release `Switch::state` first, mark stale before commit publication
                // to preserve Dekker ordering, then commit outside `Switch::state`.
                if changes > 0 && opts.skip_guard.installs_changed() {
                    let txn_owned = guard.take_txn_and_release();
                    return AutocommitDirectAttempt::Handled(
                        self.finish_local_autocommit_after_skip_install_cold(
                            gen,
                            target,
                            txn_owned,
                            LocalCommitMeta {
                                seen,
                                changes,
                                last_insert_rowid,
                                mode,
                                async_durable: opts.async_durable,
                            },
                            opts.skip_guard,
                            d,
                        ),
                    );
                }
                let durability = mode.commit_durability();
                match db.commit_opt_with_routed_in_place(
                    txn,
                    d,
                    durability,
                    None::<fn() -> Result<()>>,
                ) {
                    Ok((ts, _)) => {
                        self.record_durable_read_at(seen);
                        self.committed_on(db, mode, ts);
                        let pending_durable_ts = if mode == SyncMode::Full {
                            Some(ts)
                        } else {
                            None
                        };
                        guard.disarm_and_release();
                        match self.finish_committed_tail(
                            db,
                            gen.gen_id,
                            pending_durable_ts,
                            opts.async_durable,
                        ) {
                            Ok(pending_durable_fence) => {
                                #[cfg(test)]
                                self.direct_write_after_commit_paused();
                                AutocommitDirectAttempt::Handled(Ok(DirectWriteOutcome::Done {
                                    changes,
                                    last_insert_rowid,
                                    pending_durable_fence,
                                }))
                            }
                            Err(err) => AutocommitDirectAttempt::Handled(Err(err)),
                        }
                    }
                    Err(err) => {
                        guard.discard_and_release();
                        self.record_durable_read_at(seen);
                        let err = self.map_retired_tree_error_on(gen, target, err);
                        self.record_in_place_commit_error_cold(db);
                        AutocommitDirectAttempt::Handled(Err(err))
                    }
                }
            }
            AutocommitMutateStep::NoOp => {
                let seen = txn.start.max(txn.max_seen_ts());
                let txn_owned = guard.take_txn_and_release();
                AutocommitDirectAttempt::Handled(self.finish_local_autocommit_noop_cold(
                    gen,
                    target,
                    txn_owned,
                    LocalNoopMeta {
                        seen,
                        mode,
                        async_durable: opts.async_durable,
                    },
                    d,
                ))
            }
            AutocommitMutateStep::Fallback => {
                let txn_owned = guard.take_txn_and_release();
                self.abort_attempt_then_cold(
                    db,
                    txn_owned,
                    d,
                    AutocommitDirectAttempt::Handled(Ok(DirectWriteOutcome::Fallback)),
                )
            }
            AutocommitMutateStep::NeedGeneralPath => {
                let txn_owned = guard.take_txn_and_release();
                self.abort_attempt_then_cold(
                    db,
                    txn_owned,
                    d,
                    AutocommitDirectAttempt::UseGeneralPath,
                )
            }
            AutocommitMutateStep::Error(err) => {
                let seen = txn.start.max(txn.max_seen_ts());
                let txn_owned = guard.take_txn_and_release();
                AutocommitDirectAttempt::Handled(
                    self.finish_local_autocommit_error_cold(gen, target, txn_owned, seen, err, d),
                )
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn finish_local_autocommit_after_skip_install_cold(
        &self,
        gen: &Generation,
        target: DirectWriteTarget,
        txn: Option<Txn>,
        meta: LocalCommitMeta,
        skip_guard: DirectSkipGuard<'_>,
        d: &mut Descender,
    ) -> Result<DirectWriteOutcome> {
        skip_guard.mark_stale_now();
        let db = &gen.db;
        let Some(txn) = txn else {
            return Ok(DirectWriteOutcome::Fallback);
        };
        if self.storage.storage_gen() != gen.gen_id {
            self.abort_local_autocommit_txn_cold(db, txn, d)?;
            return Err(LimboError::SchemaConflict);
        }
        let durability = meta.mode.commit_durability();
        match db.commit_opt_with_routed_returning_scratch(
            txn,
            d,
            durability,
            None::<fn() -> Result<()>>,
        ) {
            Ok((ts, _, scratch)) => {
                if let Some(scratch) = scratch {
                    *self.scratch.lock() = Some(scratch);
                }
                self.record_durable_read_at(meta.seen);
                self.committed_on(db, meta.mode, ts);
                let pending_durable_ts = if meta.mode == SyncMode::Full {
                    Some(ts)
                } else {
                    None
                };
                let pending_durable_fence = self.finish_committed_tail(
                    db,
                    gen.gen_id,
                    pending_durable_ts,
                    meta.async_durable,
                )?;
                #[cfg(test)]
                self.direct_write_after_commit_paused();
                Ok(DirectWriteOutcome::Done {
                    changes: meta.changes,
                    last_insert_rowid: meta.last_insert_rowid,
                    pending_durable_fence,
                })
            }
            Err(err) => {
                self.record_durable_read_at(meta.seen);
                let err = self.map_retired_tree_error_on(gen, target, err);
                self.record_in_place_commit_error_cold(db);
                Err(err)
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn abort_local_autocommit_txn_cold(
        &self,
        db: &VDatabase,
        txn: Txn,
        d: &mut Descender,
    ) -> Result<()> {
        if let Some(scratch) = db.abort_returning_scratch(txn, d)? {
            *self.scratch.lock() = Some(scratch);
        }
        Ok(())
    }

    /// Aborts an autocommit attempt's transaction, taken out of the warm spare, before the
    /// statement goes on as `next`; a failed abort is the statement's refusal instead, as the
    /// general path's [`Switch::rollback_direct_write_for_fallback_on`] returns its own
    /// (`CLAUDE.md §3`).
    #[cold]
    #[inline(never)]
    fn abort_attempt_then_cold(
        &self,
        db: &VDatabase,
        txn: Option<Txn>,
        d: &mut Descender,
        next: AutocommitDirectAttempt,
    ) -> AutocommitDirectAttempt {
        let Some(txn) = txn else {
            return next;
        };
        match self.abort_local_autocommit_txn_cold(db, txn, d) {
            Ok(()) => next,
            Err(err) => AutocommitDirectAttempt::Handled(Err(err)),
        }
    }

    #[cold]
    #[inline(never)]
    fn finish_local_autocommit_noop_cold(
        &self,
        gen: &Generation,
        target: DirectWriteTarget,
        txn: Option<Txn>,
        meta: LocalNoopMeta,
        d: &mut Descender,
    ) -> Result<DirectWriteOutcome> {
        let db = &gen.db;
        let durable = meta.mode == SyncMode::Full;
        let mut pending_durable_fence = None;
        if let Some(txn) = txn {
            match db.end_unwritten_durable_if(txn, durable) {
                Ok((None, scratch)) => {
                    if let Some(scratch) = scratch {
                        *self.scratch.lock() = Some(scratch);
                    }
                    self.read_at_on(db, meta.mode, meta.seen);
                    if meta.mode == SyncMode::Off {
                        db.record_unflushed_external(meta.seen);
                    } else if durable && self.owes.load(Ordering::Acquire) != 0 {
                        self.clear_owed_through(db.durable());
                    }
                }
                Ok((Some(leftover), _)) => {
                    let durability = meta.mode.commit_durability();
                    match db.commit_opt_with_routed_returning_scratch(
                        leftover,
                        d,
                        durability,
                        None::<fn() -> Result<()>>,
                    ) {
                        Ok((ts, _, scratch)) => {
                            if let Some(scratch) = scratch {
                                *self.scratch.lock() = Some(scratch);
                            }
                            self.record_durable_read_at(meta.seen);
                            self.committed_on(db, meta.mode, ts);
                            let pending_durable_ts = if durable { Some(ts) } else { None };
                            pending_durable_fence = self.finish_committed_tail(
                                db,
                                gen.gen_id,
                                pending_durable_ts,
                                meta.async_durable,
                            )?;
                        }
                        Err(err) => {
                            self.record_durable_read_at(meta.seen);
                            let err = self.map_retired_tree_error_on(gen, target, err);
                            self.record_in_place_commit_error_cold(db);
                            return Err(err);
                        }
                    }
                }
                Err(err) => {
                    self.refused_on(db);
                    return Err(err);
                }
            }
        }
        #[cfg(test)]
        self.direct_write_after_commit_paused();
        Ok(DirectWriteOutcome::Done {
            changes: 0,
            last_insert_rowid: None,
            pending_durable_fence,
        })
    }

    #[cold]
    #[inline(never)]
    fn finish_local_autocommit_error_cold(
        &self,
        gen: &Generation,
        target: DirectWriteTarget,
        txn: Option<Txn>,
        seen: Ts,
        err: LimboError,
        d: &mut Descender,
    ) -> Result<DirectWriteOutcome> {
        let db = &gen.db;
        if let Some(txn) = txn {
            if let Err(error) = self.abort_local_autocommit_txn_cold(db, txn, d) {
                tracing::warn!(
                    target: "amphora.versioned",
                    event = "rollback_failed",
                    context = "autocommit_direct_write_refused",
                    %error,
                    "failed to abort a refused autocommit direct write"
                );
                self.rollback_failed(error);
            }
        }
        let err = self.map_retired_tree_error_on(gen, target, err);
        self.record_durable_read_at(seen);
        self.refused_on(db);
        if Self::error_needs_refusal_settle(&err) {
            self.settle_external_read_on(gen, seen)?;
        }
        Err(err)
    }

    fn rollback_direct_write_after_error_on(
        &self,
        gen: &Generation,
        prep: &PreparedDirectWrite,
        in_txn: bool,
        rollback_whole_txn: bool,
        context: &'static str,
    ) {
        self.refused_on(&gen.db);
        if !in_txn || rollback_whole_txn {
            self.rollback_opened_after_error_on(gen, true, context);
        } else if let Some(sp) = prep.sp {
            let mut guard = prep.shared.lock();
            if let Some(txn) = guard.as_mut() {
                let mut d = self.d.lock();
                if let Err(error) = gen.db.rollback_to(&mut d, txn, sp) {
                    tracing::warn!(
                        target: "amphora.versioned",
                        event = "statement_rollback_failed",
                        context,
                        %error,
                        "failed to roll back direct write statement savepoint"
                    );
                }
            }
        }
    }

    /// Ends a direct write's statement on `gen`. It takes the statement's [`PreparedDirectWrite`],
    /// so no second handle on the transaction outlives it: an autocommit end commits in place and
    /// keeps the transaction warm for the next statement only while it holds the one handle
    /// ([`Switch::end_with_gen`]). Any concurrent skipping install is marked stale strictly before
    /// commit publication (`AC-NS.2.1`).
    fn finish_direct_write_on(
        &self,
        gen: &Generation,
        prep: PreparedDirectWrite,
        opts: DirectWriteOpts<'_>,
        changes: i64,
        last_insert_rowid: Option<i64>,
    ) -> Result<DirectWriteOutcome> {
        drop(prep);
        if changes > 0 {
            opts.skip_guard.mark_stale_if_installed();
        }
        if !opts.in_txn {
            let pending_durable_fence = self.end_with_gen(gen, false, opts.async_durable)?;
            #[cfg(test)]
            self.direct_write_after_commit_paused();
            Ok(DirectWriteOutcome::Done {
                changes,
                last_insert_rowid,
                pending_durable_fence,
            })
        } else {
            self.settle_open_snapshot_on(gen)?;
            Ok(DirectWriteOutcome::Done {
                changes,
                last_insert_rowid,
                pending_durable_fence: None,
            })
        }
    }

    /// Reads `key` from `tree` at `txn.snapshot()` into `out`, probing unsealed parallel-epoch
    /// heads and graveyard deletes whenever `txn.takes_unsealed_renewal()` is true.
    fn direct_get_checked_into_on(
        db: &VDatabase,
        d: &mut Descender,
        txn: &Txn,
        tree: u64,
        key: &[u8; 8],
        out: &mut Vec<u8>,
    ) -> Result<GetIntoState> {
        let snap = txn.snapshot();
        let ctx = GetIntoCtx {
            pool: &db.v.pool,
            clock: &db.v.clock,
            snap: &snap,
            check_unsealed: txn.takes_unsealed_renewal(),
        };
        out.clear();
        db.v.with_tree_at(tree, &snap, |vt| vt.get_into_checked(ctx, d, key, out))
    }

    /// Reads `key` from `tree` at `txn.snapshot()`, probing unsealed parallel-epoch heads and
    /// graveyard deletes whenever `txn.takes_unsealed_renewal()` is true. Returns
    /// [`DirectGetState::NewerCommitted`] if the key carries a committed version or delete newer
    /// than `txn.start` so the caller can lazily seal and renew once before re-reading from Hop 1.
    fn direct_get_checked_on(
        db: &VDatabase,
        d: &mut Descender,
        txn: &Txn,
        tree: u64,
        key: &[u8; 8],
    ) -> Result<DirectGetState> {
        let mut out = Vec::new();
        match Self::direct_get_checked_into_on(db, d, txn, tree, key, &mut out)? {
            GetIntoState::Found => Ok(DirectGetState::Found(out)),
            GetIntoState::Absent => Ok(DirectGetState::Absent),
            GetIntoState::NewerCommitted => Ok(DirectGetState::NewerCommitted),
        }
    }

    fn resolve_direct_write_target_into_on(
        db: &VDatabase,
        d: &mut Descender,
        txn: &mut Txn,
        route: PointLookupRoute,
        key: i64,
        scratch: &mut Vec<u8>,
    ) -> Result<ResolvedWriteTarget> {
        match route {
            PointLookupRoute::Rowid { table_root } => {
                let Ok(table_tree) = tree_of(table_root) else {
                    return Ok(ResolvedWriteTarget::Fallback);
                };
                Ok(ResolvedWriteTarget::Found {
                    table_tree,
                    rowid: key,
                    index_tree: None,
                })
            }
            PointLookupRoute::UniqueIntIndex {
                index_root,
                table_root,
            } => {
                let (Ok(index_tree), Ok(table_tree)) = (tree_of(index_root), tree_of(table_root))
                else {
                    return Ok(ResolvedWriteTarget::Fallback);
                };
                let key8 = rowid_key(key);
                match Self::direct_get_checked_into_on(db, d, txn, index_tree, &key8, scratch)? {
                    GetIntoState::NewerCommitted => Ok(ResolvedWriteTarget::NeedsRenewal),
                    GetIntoState::Absent => {
                        if txn.tracks_reads() {
                            db.v.keep_point(txn, index_tree, &key8)?;
                        }
                        Ok(ResolvedWriteTarget::Missing)
                    }
                    GetIntoState::Found => {
                        // Defer `keep_point(index_tree, &key8)` until Hop 2 settles so
                        // `txn.takes_unsealed_renewal()` stays true across Hop 1 -> Hop 2.
                        let bytes: [u8; 8] = scratch.as_slice().try_into().map_err(|_| {
                            LimboError::Corrupt(
                                "versioned storage: unique integer index value not 8 bytes".into(),
                            )
                        })?;
                        let rowid = i64::from_be_bytes(bytes);
                        Ok(ResolvedWriteTarget::Found {
                            table_tree,
                            rowid,
                            index_tree: Some(index_tree),
                        })
                    }
                }
            }
        }
    }

    fn resolve_direct_write_target_on(
        db: &VDatabase,
        d: &mut Descender,
        txn: &mut Txn,
        route: PointLookupRoute,
        key: i64,
    ) -> Result<ResolvedWriteTarget> {
        let mut scratch = Vec::new();
        Self::resolve_direct_write_target_into_on(db, d, txn, route, key, &mut scratch)
    }

    /// Runs `try_escrow_add` on an expected-registered slot, returning
    /// [`EscrowApplyOutcome::NotRegistered`] if a concurrent quiesce unregistered the column in
    /// the TOCTOU window, translating `Constraint` into unmatched `WHERE` (`changes = 0`),
    /// `CHECK` failure (`23514`), or transient headroom contention (`WriteWriteConflict`), and
    /// mapping `IntegerOverflow` to `22003` on PG.
    fn apply_escrow_add_on_txn_on(
        db: &VDatabase,
        txn: &mut Txn,
        plan: &CommutativeDeltaPlan,
        table_tree: u64,
        rowid: i64,
        delta: EscrowDelta,
        allow_inline_renew: bool,
    ) -> Result<EscrowApplyOutcome> {
        let rowid8 = rowid_key(rowid);
        match db
            .v
            .try_escrow_add(txn, table_tree, &rowid8, plan.target_col_idx, delta)
        {
            Ok(super::version::EscrowAddOutcome::Applied) => {
                if txn.tracks_reads() && (delta.where_min.is_some() || delta.where_max.is_some()) {
                    db.v.keep_point(txn, table_tree, &rowid8)?;
                }
                Ok(EscrowApplyOutcome::Applied(1))
            }
            Ok(super::version::EscrowAddOutcome::NotRegistered) => {
                Ok(EscrowApplyOutcome::NotRegistered)
            }
            Ok(super::version::EscrowAddOutcome::StaleSnapshot) => {
                Ok(EscrowApplyOutcome::StaleSnapshot)
            }
            Err(LimboError::Constraint(_)) => {
                if txn.takes_unsealed_renewal()
                    && (db.v.clock.has_unsealed_epoch() || db.v.clock.published() > txn.start)
                {
                    if !allow_inline_renew {
                        return Ok(EscrowApplyOutcome::NeedsRenewal);
                    }
                    db.v.clock.renew(txn)?;
                }
                let Some(cur) =
                    db.v.try_escrow_value(txn, table_tree, &rowid8, plan.target_col_idx)?
                else {
                    return Ok(EscrowApplyOutcome::NotRegistered);
                };
                let outcome = i128::from(cur)
                    .checked_add(i128::from(delta.delta))
                    .ok_or_else(|| plan.overflow_error())?;
                if delta.where_min.is_some_and(|m| outcome < i128::from(m))
                    || delta.where_max.is_some_and(|m| outcome > i128::from(m))
                {
                    return Ok(EscrowApplyOutcome::Applied(0));
                }
                let (least, greatest) = plan.domain.range();
                if outcome < i128::from(least) || outcome > i128::from(greatest) {
                    return Err(plan.overflow_error());
                }
                if delta.min_bound.is_some_and(|m| outcome < i128::from(m))
                    || delta.max_bound.is_some_and(|m| outcome > i128::from(m))
                {
                    return Err(plan.check_violation_error());
                }
                Err(LimboError::WriteWriteConflict)
            }
            Err(LimboError::IntegerOverflow) => Err(plan.overflow_error()),
            Err(err) => Err(err),
        }
    }

    /// Re-resolves `plan.route` + `key` on a fresh autocommit or renewed `READ COMMITTED`
    /// transaction after `DeltaStepResult::Contended` promoted an escrow slot, so a
    /// `UniqueIntIndex` delta update never mutates a stale `rowid` whose indexed key moved
    /// concurrently (`AC-NS.2.1`).
    fn retry_promoted_escrow_on_txn_on(
        db: &VDatabase,
        d: &mut Descender,
        txn: &mut Txn,
        plan: &CommutativeDeltaPlan,
        key: i64,
        delta: EscrowDelta,
    ) -> Result<EscrowApplyOutcome> {
        let mut renewed_for_reg = false;
        loop {
            match Self::resolve_direct_write_target_on(db, d, txn, plan.route, key)? {
                ResolvedWriteTarget::NeedsRenewal => {
                    db.v.clock.renew(txn)?;
                }
                ResolvedWriteTarget::Fallback => return Ok(EscrowApplyOutcome::NotRegistered),
                ResolvedWriteTarget::Missing => return Ok(EscrowApplyOutcome::Applied(0)),
                ResolvedWriteTarget::Found {
                    table_tree,
                    rowid,
                    index_tree,
                } => {
                    let rowid8 = rowid_key(rowid);
                    let Some(reg_at) =
                        db.v.escrow_registered_at(table_tree, &rowid8, plan.target_col_idx)
                    else {
                        return Ok(EscrowApplyOutcome::NotRegistered);
                    };
                    if txn.start < reg_at {
                        if renewed_for_reg {
                            return Err(LimboError::WriteWriteConflict);
                        }
                        renewed_for_reg = true;
                        db.v.clock.renew(txn)?;
                        continue;
                    }
                    match Self::apply_escrow_add_on_txn_on(
                        db,
                        txn,
                        plan,
                        table_tree,
                        rowid,
                        delta,
                        index_tree.is_none(),
                    )? {
                        EscrowApplyOutcome::NeedsRenewal => {
                            db.v.clock.renew(txn)?;
                        }
                        EscrowApplyOutcome::StaleSnapshot => {
                            if renewed_for_reg {
                                return Err(LimboError::WriteWriteConflict);
                            }
                            renewed_for_reg = true;
                            db.v.clock.renew(txn)?;
                        }
                        EscrowApplyOutcome::Applied(changes) => {
                            if let Some(idx_tree) = index_tree {
                                if txn.tracks_reads() {
                                    let key8 = rowid_key(key);
                                    db.v.keep_point(txn, idx_tree, &key8)?;
                                }
                            }
                            return Ok(EscrowApplyOutcome::Applied(changes));
                        }
                        EscrowApplyOutcome::NotRegistered => {
                            return Ok(EscrowApplyOutcome::NotRegistered);
                        }
                    }
                }
            }
        }
    }

    fn execute_direct_escrow_step_on(
        db: &VDatabase,
        txn: &mut Txn,
        plan: &CommutativeDeltaPlan,
        target: DirectEscrowTarget,
        delta: EscrowDelta,
        can_renew: bool,
    ) -> DeltaStepResult {
        let mut renewed = false;
        if txn.start < target.reg_at {
            if can_renew {
                if let Err(err) = db.v.clock.renew(txn) {
                    return DeltaStepResult::Error {
                        err,
                        rollback_whole_txn: true,
                    };
                }
                renewed = true;
            } else {
                return DeltaStepResult::Error {
                    err: LimboError::WriteWriteConflict,
                    rollback_whole_txn: true,
                };
            }
        }
        loop {
            match Self::apply_escrow_add_on_txn_on(
                db,
                txn,
                plan,
                target.table_tree,
                target.rowid,
                delta,
                true,
            ) {
                Ok(EscrowApplyOutcome::Applied(changes)) => return DeltaStepResult::Done(changes),
                Ok(EscrowApplyOutcome::NotRegistered) => return DeltaStepResult::Fallback,
                Ok(EscrowApplyOutcome::StaleSnapshot) => {
                    if !can_renew || renewed {
                        return DeltaStepResult::Error {
                            err: LimboError::WriteWriteConflict,
                            rollback_whole_txn: true,
                        };
                    }
                    renewed = true;
                    if let Err(err) = db.v.clock.renew(txn) {
                        return DeltaStepResult::Error {
                            err,
                            rollback_whole_txn: true,
                        };
                    }
                }
                Ok(EscrowApplyOutcome::NeedsRenewal) => {
                    return DeltaStepResult::Error {
                        err: LimboError::WriteWriteConflict,
                        rollback_whole_txn: true,
                    };
                }
                Err(err) => {
                    return DeltaStepResult::Error {
                        rollback_whole_txn: matches!(
                            err,
                            LimboError::WriteWriteConflict
                                | LimboError::SchemaConflict
                                | LimboError::SerializationFailure
                        ),
                        err,
                    };
                }
            }
        }
    }

    #[cfg(test)]
    fn execute_direct_escrow_step(
        &self,
        txn: &mut Txn,
        plan: &CommutativeDeltaPlan,
        target: DirectEscrowTarget,
        delta: EscrowDelta,
        can_renew: bool,
    ) -> DeltaStepResult {
        let gen = self.current_gen();
        Self::execute_direct_escrow_step_on(&gen.db, txn, plan, target, delta, can_renew)
    }

    /// Executes [`crate::translate::direct::DirectPlan::CommutativeDeltaUpdate`] with zero VDBE
    /// instructions: uses lock-free [`super::version::Versioned::escrow_add`] on registered hot
    /// rows, and executes direct B-link delta patching on cold rows with automatic zero-knob
    /// contention-triggered escrow promotion (`docs/design/engine.md §16.8`).
    pub(crate) fn execute_direct_delta_update(
        &self,
        plan: &CommutativeDeltaPlan,
        key: i64,
        delta: EscrowDelta,
        opts: DirectWriteOpts<'_>,
        cache: &mut FastRowidCache,
    ) -> Result<DirectWriteOutcome> {
        let in_txn = opts.in_txn;
        let table_root = match plan.route {
            PointLookupRoute::Rowid { table_root }
            | PointLookupRoute::UniqueIntIndex { table_root, .. } => table_root,
        };
        let Ok(plan_table_tree) = tree_of(table_root) else {
            return Ok(DirectWriteOutcome::Fallback);
        };
        let gen = self.current_gen_fresh();
        cache.invalidate_if_gen_changed(gen.gen_id);
        let db = &gen.db;
        let plan_index_tree = match plan.route {
            PointLookupRoute::Rowid { .. } => None,
            PointLookupRoute::UniqueIntIndex { index_root, .. } => {
                let Ok(index_tree) = tree_of(index_root) else {
                    return Ok(DirectWriteOutcome::Fallback);
                };
                if !Self::ensure_unique_int_index_order_cached(&gen, index_tree, cache)? {
                    return Ok(DirectWriteOutcome::Fallback);
                }
                Some(index_tree)
            }
        };
        let target = DirectWriteTarget {
            schema_cookie: plan.schema_cookie,
            table_tree: plan_table_tree,
            index_tree: plan_index_tree,
        };
        let Some(prep) = self.begin_direct_write_txn_on(
            &gen,
            plan.schema_cookie,
            Opening::write_unsealed(in_txn),
        )?
        else {
            return Ok(DirectWriteOutcome::Fallback);
        };
        let step_result = {
            let mut guard = prep.shared.lock();
            let Some(txn) = guard.as_mut() else {
                drop(guard);
                self.rollback_direct_write_for_fallback_on(&gen, &prep)?;
                return Ok(DirectWriteOutcome::Fallback);
            };
            let mut d = self.d.lock();
            let mut renewed_for_reg = false;
            loop {
                match Self::resolve_direct_write_target_on(db, &mut d, txn, plan.route, key) {
                    Err(err) => {
                        break DeltaStepResult::Error {
                            err,
                            rollback_whole_txn: false,
                        };
                    }
                    Ok(ResolvedWriteTarget::NeedsRenewal) => {
                        if let Err(err) = db.v.clock.renew(txn) {
                            break DeltaStepResult::Error {
                                err,
                                rollback_whole_txn: true,
                            };
                        }
                        continue;
                    }
                    Ok(ResolvedWriteTarget::Fallback) => break DeltaStepResult::Fallback,
                    Ok(ResolvedWriteTarget::Missing) => break DeltaStepResult::Done(0),
                    Ok(ResolvedWriteTarget::Found {
                        table_tree,
                        rowid,
                        index_tree,
                    }) => {
                        let rowid8 = rowid_key(rowid);
                        if let Some(reg_at) =
                            db.v.escrow_registered_at(table_tree, &rowid8, plan.target_col_idx)
                        {
                            let can_renew = !in_txn || prep.is_read_committed;
                            if let Some(idx_tree) = index_tree {
                                if txn.start < reg_at {
                                    if !can_renew || renewed_for_reg {
                                        break DeltaStepResult::Error {
                                            err: LimboError::WriteWriteConflict,
                                            rollback_whole_txn: true,
                                        };
                                    }
                                    renewed_for_reg = true;
                                    if let Err(err) = db.v.clock.renew(txn) {
                                        break DeltaStepResult::Error {
                                            err,
                                            rollback_whole_txn: true,
                                        };
                                    }
                                    continue;
                                }
                                match Self::apply_escrow_add_on_txn_on(
                                    db, txn, plan, table_tree, rowid, delta, false,
                                ) {
                                    Ok(EscrowApplyOutcome::NeedsRenewal) => {
                                        if let Err(err) = db.v.clock.renew(txn) {
                                            break DeltaStepResult::Error {
                                                err,
                                                rollback_whole_txn: true,
                                            };
                                        }
                                        continue;
                                    }
                                    Ok(EscrowApplyOutcome::StaleSnapshot) => {
                                        if !can_renew || renewed_for_reg {
                                            break DeltaStepResult::Error {
                                                err: LimboError::WriteWriteConflict,
                                                rollback_whole_txn: true,
                                            };
                                        }
                                        renewed_for_reg = true;
                                        if let Err(err) = db.v.clock.renew(txn) {
                                            break DeltaStepResult::Error {
                                                err,
                                                rollback_whole_txn: true,
                                            };
                                        }
                                        continue;
                                    }
                                    Ok(EscrowApplyOutcome::Applied(changes)) => {
                                        if txn.tracks_reads() {
                                            let key8 = rowid_key(key);
                                            if let Err(err) = db.v.keep_point(txn, idx_tree, &key8)
                                            {
                                                break DeltaStepResult::Error {
                                                    err,
                                                    rollback_whole_txn: true,
                                                };
                                            }
                                        }
                                        break DeltaStepResult::Done(changes);
                                    }
                                    Ok(EscrowApplyOutcome::NotRegistered) => {
                                        break DeltaStepResult::Fallback;
                                    }
                                    Err(err) => {
                                        break DeltaStepResult::Error {
                                            rollback_whole_txn: matches!(
                                                err,
                                                LimboError::WriteWriteConflict
                                                    | LimboError::SchemaConflict
                                                    | LimboError::SerializationFailure
                                            ),
                                            err,
                                        };
                                    }
                                }
                            }
                            drop(d);
                            break Self::execute_direct_escrow_step_on(
                                db,
                                txn,
                                plan,
                                DirectEscrowTarget {
                                    table_tree,
                                    rowid,
                                    reg_at,
                                },
                                delta,
                                can_renew,
                            );
                        }
                        let existing =
                            match Self::direct_get_checked_on(db, &mut d, txn, table_tree, &rowid8)
                            {
                                Ok(DirectGetState::NewerCommitted) => {
                                    if let Err(err) = db.v.clock.renew(txn) {
                                        break DeltaStepResult::Error {
                                            err,
                                            rollback_whole_txn: true,
                                        };
                                    }
                                    continue;
                                }
                                Ok(DirectGetState::Found(row)) => Some(row),
                                Ok(DirectGetState::Absent) => None,
                                Err(err) => {
                                    drop(d);
                                    drop(guard);
                                    let err = self.map_retired_tree_error_on(&gen, target, err);
                                    self.rollback_direct_write_after_error_on(
                                        &gen,
                                        &prep,
                                        in_txn,
                                        matches!(
                                            err,
                                            LimboError::WriteWriteConflict
                                                | LimboError::SchemaConflict
                                                | LimboError::SerializationFailure
                                        ),
                                        "execute_direct_delta_update_get",
                                    );
                                    return Err(err);
                                }
                            };
                        if txn.tracks_reads() {
                            if let Some(idx_tree) = index_tree {
                                let key8 = rowid_key(key);
                                if let Err(err) = db.v.keep_point(txn, idx_tree, &key8) {
                                    drop(d);
                                    drop(guard);
                                    self.rollback_direct_write_after_error_on(
                                        &gen,
                                        &prep,
                                        in_txn,
                                        true,
                                        "execute_direct_delta_update_keep_index_point",
                                    );
                                    return Err(err);
                                }
                            }
                            if let Err(err) = db.v.keep_point(txn, table_tree, &rowid8) {
                                drop(d);
                                drop(guard);
                                self.rollback_direct_write_after_error_on(
                                    &gen,
                                    &prep,
                                    in_txn,
                                    true,
                                    "execute_direct_delta_update_keep_point",
                                );
                                return Err(err);
                            }
                        }
                        break match existing {
                            None => DeltaStepResult::Done(0),
                            Some(row_bytes) if overflow::continues(&rowid8, &row_bytes) => {
                                DeltaStepResult::Fallback
                            }
                            Some(row_bytes) => {
                                match escrow_bamboo::decode_record_int_column(
                                    &row_bytes,
                                    plan.target_col_idx,
                                ) {
                                    Ok(escrow_bamboo::RecordIntColumn::Null) => {
                                        if delta.where_min.is_some() || delta.where_max.is_some() {
                                            DeltaStepResult::Done(0)
                                        } else if plan.target_col_notnull {
                                            DeltaStepResult::Error {
                                                err: not_null_error(
                                                    &plan.table_name,
                                                    &plan.target_col_name,
                                                    plan.is_postgres,
                                                ),
                                                rollback_whole_txn: false,
                                            }
                                        } else {
                                            match db
                                                .put(&mut d, txn, table_tree, &rowid8, &row_bytes)
                                            {
                                                Ok(_) => DeltaStepResult::Done(1),
                                                Err(err) => DeltaStepResult::Error {
                                                    rollback_whole_txn: matches!(
                                                        err,
                                                        LimboError::WriteWriteConflict
                                                            | LimboError::SchemaConflict
                                                            | LimboError::SerializationFailure
                                                    ),
                                                    err,
                                                },
                                            }
                                        }
                                    }
                                    Ok(escrow_bamboo::RecordIntColumn::Int {
                                        value: cur, ..
                                    }) => {
                                        match i128::from(cur).checked_add(i128::from(delta.delta)) {
                                            None => {
                                                if plan.is_postgres {
                                                    DeltaStepResult::Error {
                                                        err: plan.overflow_error(),
                                                        rollback_whole_txn: false,
                                                    }
                                                } else {
                                                    DeltaStepResult::Fallback
                                                }
                                            }
                                            Some(outcome) => {
                                                if delta
                                                    .where_min
                                                    .is_some_and(|m| outcome < i128::from(m))
                                                    || delta
                                                        .where_max
                                                        .is_some_and(|m| outcome > i128::from(m))
                                                {
                                                    DeltaStepResult::Done(0)
                                                } else {
                                                    let (least, greatest) = plan.domain.range();
                                                    if outcome < i128::from(least)
                                                        || outcome > i128::from(greatest)
                                                    {
                                                        if plan.is_postgres {
                                                            DeltaStepResult::Error {
                                                                err: plan.overflow_error(),
                                                                rollback_whole_txn: false,
                                                            }
                                                        } else {
                                                            DeltaStepResult::Fallback
                                                        }
                                                    } else if delta
                                                        .min_bound
                                                        .is_some_and(|m| outcome < i128::from(m))
                                                        || delta.max_bound.is_some_and(|m| {
                                                            outcome > i128::from(m)
                                                        })
                                                    {
                                                        DeltaStepResult::Error {
                                                            err: plan.check_violation_error(),
                                                            rollback_whole_txn: false,
                                                        }
                                                    } else {
                                                        match i64::try_from(outcome)
                                                        .map_err(|_| ())
                                                        .and_then(|new_val| {
                                                            escrow_bamboo::patch_record_int_column(
                                                                &row_bytes,
                                                                plan.target_col_idx,
                                                                |_| Ok(new_val),
                                                            )
                                                            .map_err(|_| ())
                                                        }) {
                                                        Err(()) => DeltaStepResult::Fallback,
                                                        Ok(patched) => {
                                                            match db.put(
                                                                &mut d,
                                                                txn,
                                                                table_tree,
                                                                &rowid8,
                                                                &patched,
                                                            ) {
                                                                Ok(_) => DeltaStepResult::Done(1),
                                                                Err(
                                                                    err @ (LimboError::WriteWriteConflict
                                                                    | LimboError::RowTaken(_)),
                                                                ) => DeltaStepResult::Contended {
                                                                    table_tree,
                                                                    rowid,
                                                                    err,
                                                                },
                                                                Err(LimboError::InvalidArgument(_))
                                                                    if db
                                                                        .v
                                                                        .escrow_column_for(
                                                                            table_tree,
                                                                            &rowid8,
                                                                            plan.target_col_idx,
                                                                        )
                                                                        .is_some() =>
                                                                {
                                                                    DeltaStepResult::Contended {
                                                                        table_tree,
                                                                        rowid,
                                                                        err: LimboError::WriteWriteConflict,
                                                                    }
                                                                }
                                                                Err(err) => DeltaStepResult::Error {
                                                                    rollback_whole_txn: matches!(
                                                                        err,
                                                                        LimboError::SchemaConflict
                                                                            | LimboError::SerializationFailure
                                                                    ),
                                                                    err,
                                                                },
                                                            }
                                                        }
                                                    }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    Err(LimboError::InvalidArgument(_)) => {
                                        DeltaStepResult::Fallback
                                    }
                                    Err(err) => DeltaStepResult::Error {
                                        err,
                                        rollback_whole_txn: false,
                                    },
                                }
                            }
                        };
                    }
                }
            }
        };

        match step_result {
            DeltaStepResult::Fallback => {
                self.rollback_direct_write_for_fallback_on(&gen, &prep)?;
                Ok(DirectWriteOutcome::Fallback)
            }
            DeltaStepResult::Done(changes) => self
                .finish_direct_write_on(&gen, prep, opts, changes, None)
                .map_err(|err| self.map_retired_tree_error_on(&gen, target, err)),
            DeltaStepResult::Error {
                err,
                rollback_whole_txn,
            } => {
                let err = self.map_retired_tree_error_on(&gen, target, err);
                let rollback_whole_txn =
                    rollback_whole_txn || matches!(err, LimboError::SchemaConflict);
                let settle_err = self.settle_direct_refusal_on(&gen, &err);
                self.rollback_direct_write_after_error_on(
                    &gen,
                    &prep,
                    in_txn,
                    rollback_whole_txn,
                    "execute_direct_delta_update_err",
                );
                Err(settle_err.unwrap_or(err))
            }
            DeltaStepResult::Contended {
                table_tree,
                rowid,
                err,
            } => {
                let reg_outcome = self
                    .try_register_escrow_slot_on(
                        db,
                        table_tree,
                        rowid,
                        plan.target_col_idx,
                        plan.domain,
                    )
                    .unwrap_or(EscrowRegOutcome::Declined);
                let promoted = reg_outcome == EscrowRegOutcome::Registered;
                if promoted && (!in_txn || prep.is_read_committed) {
                    if !in_txn {
                        let old_gen_id = gen.gen_id;
                        self.rollback_opened_after_error_on(
                            &gen,
                            true,
                            "execute_direct_delta_update_promote_autocommit",
                        );
                        drop(gen);
                        let retry_gen = self.current_gen_fresh();
                        if retry_gen.gen_id != old_gen_id {
                            if let PointLookupRoute::UniqueIntIndex { index_root, .. } = plan.route
                            {
                                let Ok(index_tree) = tree_of(index_root) else {
                                    return Ok(DirectWriteOutcome::Fallback);
                                };
                                if !Self::ensure_unique_int_index_order_on(&retry_gen, index_tree)?
                                {
                                    return Ok(DirectWriteOutcome::Fallback);
                                }
                            }
                        }
                        let Some(fresh) = self.begin_direct_write_txn_on(
                            &retry_gen,
                            plan.schema_cookie,
                            Opening::AutocommitUnsealed,
                        )?
                        else {
                            return Ok(DirectWriteOutcome::Fallback);
                        };
                        let res = {
                            let mut guard = fresh.shared.lock();
                            match guard.as_mut() {
                                Some(txn) => {
                                    let mut d = self.d.lock();
                                    Self::retry_promoted_escrow_on_txn_on(
                                        &retry_gen.db,
                                        &mut d,
                                        txn,
                                        plan,
                                        key,
                                        delta,
                                    )
                                }
                                None => Err(err),
                            }
                        };
                        match res {
                            Ok(EscrowApplyOutcome::Applied(changes)) => {
                                return self.finish_direct_write_on(
                                    &retry_gen, fresh, opts, changes, None,
                                );
                            }
                            Ok(
                                EscrowApplyOutcome::NotRegistered
                                | EscrowApplyOutcome::NeedsRenewal,
                            ) => {
                                self.rollback_direct_write_for_fallback_on(&retry_gen, &fresh)?;
                                return Ok(DirectWriteOutcome::Fallback);
                            }
                            Ok(EscrowApplyOutcome::StaleSnapshot) => {
                                let wwc = LimboError::WriteWriteConflict;
                                self.rollback_direct_write_after_error_on(
                                    &retry_gen,
                                    &fresh,
                                    false,
                                    true,
                                    "execute_direct_delta_update_promoted_retry_stale",
                                );
                                return Err(wwc);
                            }
                            Err(e) => {
                                let settle_err = self.settle_direct_refusal_on(&retry_gen, &e);
                                self.rollback_direct_write_after_error_on(
                                    &retry_gen,
                                    &fresh,
                                    false,
                                    true,
                                    "execute_direct_delta_update_promoted_retry",
                                );
                                return Err(settle_err.unwrap_or(e));
                            }
                        }
                    }
                    // Explicit READ COMMITTED: roll back statement savepoint, renew snapshot,
                    // re-resolve the route on the renewed snapshot, and execute `escrow_add`
                    // cleanly without aborting the transaction.
                    let retry_res = {
                        let mut guard = prep.shared.lock();
                        match guard.as_mut() {
                            Some(txn) => {
                                let mut d = self.d.lock();
                                let rb = match prep.sp {
                                    Some(sp) => db.rollback_to(&mut d, txn, sp),
                                    None => Ok(()),
                                };
                                rb.and_then(|()| db.v.clock.renew(txn)).and_then(|()| {
                                    Self::retry_promoted_escrow_on_txn_on(
                                        db, &mut d, txn, plan, key, delta,
                                    )
                                })
                            }
                            None => Err(err),
                        }
                    };
                    match retry_res {
                        Ok(EscrowApplyOutcome::Applied(changes)) => {
                            return self.finish_direct_write_on(&gen, prep, opts, changes, None);
                        }
                        Ok(
                            EscrowApplyOutcome::NotRegistered | EscrowApplyOutcome::NeedsRenewal,
                        ) => {
                            self.rollback_direct_write_for_fallback_on(&gen, &prep)?;
                            return Ok(DirectWriteOutcome::Fallback);
                        }
                        Ok(EscrowApplyOutcome::StaleSnapshot) => {
                            let wwc = LimboError::WriteWriteConflict;
                            self.rollback_direct_write_after_error_on(
                                &gen,
                                &prep,
                                true,
                                true,
                                "execute_direct_delta_update_rc_retry_stale",
                            );
                            return Err(wwc);
                        }
                        Err(e) => {
                            let settle_err = self.settle_direct_refusal_on(&gen, &e);
                            self.rollback_direct_write_after_error_on(
                                &gen,
                                &prep,
                                true,
                                matches!(
                                    e,
                                    LimboError::WriteWriteConflict
                                        | LimboError::SchemaConflict
                                        | LimboError::SerializationFailure
                                ),
                                "execute_direct_delta_update_rc_retry",
                            );
                            return Err(settle_err.unwrap_or(e));
                        }
                    }
                }
                let rollback_whole_txn = matches!(err, LimboError::WriteWriteConflict);
                self.rollback_direct_write_after_error_on(
                    &gen,
                    &prep,
                    in_txn,
                    rollback_whole_txn,
                    "execute_direct_delta_update_contended",
                );
                // Queue AFTER rolling back this contender's own transaction so our own
                // `Switch::end(rollback = true)` never drains and retries while the holder is open.
                if reg_outcome == EscrowRegOutcome::OpenWriter {
                    self.storage.queue_pending_escrow(PendingEscrowPromotion {
                        tree: table_tree,
                        rowid,
                        col_idx: plan.target_col_idx,
                        domain: plan.domain,
                    });
                }
                Err(err)
            }
        }
    }

    fn apply_direct_update_row_on<'a>(
        db: &VDatabase,
        d: &mut Descender,
        txn: &mut Txn,
        ctx: &DirectUpdateRowCtx<'_>,
        get_param: &impl Fn(std::num::NonZero<usize>) -> Option<&'a Value>,
        record_buf: &mut Option<RecordBuf>,
    ) -> SimpleWriteStep {
        let plan = ctx.plan;
        let table_tree = ctx.table_tree;
        let rowid8 = ctx.rowid8;
        let row_bytes = ctx.row_bytes;
        let fp_digits = ctx.fp_digits;
        let pinned_for_stmt = ctx.pinned_for_stmt;
        if overflow::continues(rowid8, row_bytes) {
            return SimpleWriteStep::Fallback;
        }
        let mut existing_vals: SmallVec<[Value; 8]> = SmallVec::with_capacity(plan.columns.len());
        let mut iter = match ValueIterator::new(row_bytes) {
            Ok(it) => it,
            Err(err) => {
                return SimpleWriteStep::Error {
                    err,
                    rollback_whole_txn: false,
                };
            }
        };
        for col_meta in plan.columns.iter() {
            let val = match iter.next() {
                Some(Ok(vref)) => match vref.to_owned() {
                    Ok(v) => v,
                    Err(_) => {
                        return SimpleWriteStep::Error {
                            err: LimboError::OutOfMemory,
                            rollback_whole_txn: false,
                        };
                    }
                },
                Some(Err(err)) => {
                    return SimpleWriteStep::Error {
                        err,
                        rollback_whole_txn: false,
                    };
                }
                None => col_meta.default.clone().unwrap_or(Value::Null),
            };
            existing_vals.push(val);
        }
        let mut updates: SmallVec<[(usize, Value); 4]> =
            SmallVec::with_capacity(plan.assignments.len());
        for (phys_col, expr) in plan.assignments.iter() {
            let Some(col_meta) = plan.columns.get(*phys_col) else {
                return SimpleWriteStep::Fallback;
            };
            match eval_direct_value(expr, Some(&existing_vals), get_param, plan.is_postgres) {
                Ok(Some(mut new_val)) => match coerce_and_validate_column(
                    &plan.table_name,
                    col_meta,
                    &mut new_val,
                    plan.is_postgres,
                    plan.is_strict,
                    fp_digits,
                ) {
                    Ok(true) => updates.push((*phys_col, new_val)),
                    Ok(false) => return SimpleWriteStep::Fallback,
                    Err(err) => {
                        return SimpleWriteStep::Error {
                            err,
                            rollback_whole_txn: false,
                        };
                    }
                },
                Ok(None) => return SimpleWriteStep::Fallback,
                Err(err) => {
                    return SimpleWriteStep::Error {
                        err,
                        rollback_whole_txn: false,
                    };
                }
            }
        }
        for (phys_col, new_val) in updates {
            if let Some(slot) = existing_vals.get_mut(phys_col) {
                *slot = new_val;
            }
        }
        match ImmutableRecord::build(existing_vals.iter(), take_record_buf(record_buf)) {
            Err(err) => SimpleWriteStep::Error {
                err,
                rollback_whole_txn: false,
            },
            Ok(record) => {
                let put_res = db.put(d, txn, table_tree, rowid8, record.get_payload());
                recycle_record_buf(record_buf, record);
                match put_res {
                    Ok(_) => SimpleWriteStep::Done(1, None),
                    Err(LimboError::InvalidArgument(_))
                        if (!pinned_for_stmt && db.v.escrow_table().is_some())
                            || db.v.row_has_active_escrow(table_tree, rowid8) =>
                    {
                        SimpleWriteStep::Error {
                            err: LimboError::WriteWriteConflict,
                            rollback_whole_txn: true,
                        }
                    }
                    Err(err) => SimpleWriteStep::Error {
                        rollback_whole_txn: matches!(
                            err,
                            LimboError::WriteWriteConflict
                                | LimboError::SchemaConflict
                                | LimboError::SerializationFailure
                        ),
                        err,
                    },
                }
            }
        }
    }

    #[inline]
    fn contract_direct_scratch(scratch: &mut Vec<u8>) {
        if scratch.capacity() > RETAINED_ROW_BUF_BYTES {
            scratch.clear();
            scratch.shrink_to(super::page::MAX_CELL);
        }
    }

    /// Executes [`crate::translate::direct::DirectPlan::PointUpdate`] with zero VDBE instructions.
    pub(crate) fn execute_direct_point_update<'a>(
        &self,
        plan: &PointUpdatePlan,
        key: i64,
        get_param: impl Fn(std::num::NonZero<usize>) -> Option<&'a Value>,
        opts: DirectWriteOpts<'_>,
        cache: &mut FastRowidCache,
    ) -> Result<DirectWriteOutcome> {
        let table_root = match plan.route {
            PointLookupRoute::Rowid { table_root }
            | PointLookupRoute::UniqueIntIndex { table_root, .. } => table_root,
        };
        let Ok(plan_table_tree) = tree_of(table_root) else {
            return Ok(DirectWriteOutcome::Fallback);
        };
        let gen = self.current_gen_fresh();
        cache.invalidate_if_gen_changed(gen.gen_id);
        let db = &gen.db;
        let plan_index_tree = match plan.route {
            PointLookupRoute::Rowid { .. } => None,
            PointLookupRoute::UniqueIntIndex { index_root, .. } => {
                let Ok(index_tree) = tree_of(index_root) else {
                    return Ok(DirectWriteOutcome::Fallback);
                };
                if !Self::ensure_unique_int_index_order_cached(&gen, index_tree, cache)? {
                    return Ok(DirectWriteOutcome::Fallback);
                }
                Some(index_tree)
            }
        };
        let target = DirectWriteTarget {
            schema_cookie: plan.schema_cookie,
            table_tree: plan_table_tree,
            index_tree: plan_index_tree,
        };
        if !opts.in_txn {
            let scratch = &mut cache.scratch;
            let record_buf = &mut cache.record_buf;
            let attempt = self.run_autocommit_direct_write_on(
                &gen,
                target,
                opts,
                &mut cache.descender,
                |txn, d| loop {
                    match Self::resolve_direct_write_target_into_on(
                        db, d, txn, plan.route, key, scratch,
                    ) {
                        Err(err) => break AutocommitMutateStep::Error(err),
                        Ok(ResolvedWriteTarget::NeedsRenewal) => {
                            if let Err(err) = db.v.clock.renew(txn) {
                                break AutocommitMutateStep::Error(err);
                            }
                            continue;
                        }
                        Ok(ResolvedWriteTarget::Fallback) => break AutocommitMutateStep::Fallback,
                        Ok(ResolvedWriteTarget::Missing) => break AutocommitMutateStep::NoOp,
                        Ok(ResolvedWriteTarget::Found {
                            table_tree,
                            rowid,
                            index_tree,
                        }) => {
                            if db.v.escrow_table().is_some() {
                                break AutocommitMutateStep::NeedGeneralPath;
                            }
                            let rowid8 = rowid_key(rowid);
                            let found = match Self::direct_get_checked_into_on(
                                db, d, txn, table_tree, &rowid8, scratch,
                            ) {
                                Ok(GetIntoState::NewerCommitted) => {
                                    if let Err(err) = db.v.clock.renew(txn) {
                                        break AutocommitMutateStep::Error(err);
                                    }
                                    continue;
                                }
                                Ok(GetIntoState::Found) => true,
                                Ok(GetIntoState::Absent) => false,
                                Err(err) => break AutocommitMutateStep::Error(err),
                            };
                            if txn.tracks_reads() {
                                if let Some(idx_tree) = index_tree {
                                    let key8 = rowid_key(key);
                                    if let Err(err) = db.v.keep_point(txn, idx_tree, &key8) {
                                        break AutocommitMutateStep::Error(err);
                                    }
                                }
                                if let Err(err) = db.v.keep_point(txn, table_tree, &rowid8) {
                                    break AutocommitMutateStep::Error(err);
                                }
                            }
                            if !found {
                                break AutocommitMutateStep::NoOp;
                            }
                            let step = Self::apply_direct_update_row_on(
                                db,
                                d,
                                txn,
                                &DirectUpdateRowCtx {
                                    plan,
                                    table_tree,
                                    rowid8: &rowid8,
                                    row_bytes: scratch,
                                    fp_digits: opts.fp_digits,
                                    pinned_for_stmt: false,
                                },
                                &get_param,
                                record_buf,
                            );
                            Self::contract_direct_scratch(scratch);
                            break match step {
                                SimpleWriteStep::Done(0, _) => AutocommitMutateStep::NoOp,
                                SimpleWriteStep::Done(changes, last_insert_rowid) => {
                                    AutocommitMutateStep::Written {
                                        changes,
                                        last_insert_rowid,
                                    }
                                }
                                SimpleWriteStep::Fallback => AutocommitMutateStep::Fallback,
                                SimpleWriteStep::Error { err, .. } => {
                                    AutocommitMutateStep::Error(err)
                                }
                            };
                        }
                    }
                },
            );
            if let AutocommitDirectAttempt::Handled(res) = attempt {
                return res;
            }
        }
        let Some(prep) = self.begin_direct_write_txn_on(
            &gen,
            plan.schema_cookie,
            Opening::write_unsealed(opts.in_txn),
        )?
        else {
            return Ok(DirectWriteOutcome::Fallback);
        };
        let mut pinned_for_stmt = db.v.escrow_table().is_some();
        let mut pin_guard = PinnedWriteTreeGuard {
            switch: self,
            tree: plan_table_tree,
            armed: pinned_for_stmt && self.pin_general_write_tree_for_txn(plan_table_tree),
        };
        let step_result = {
            let mut guard = prep.shared.lock();
            let Some(mut txn) = guard.as_mut() else {
                drop(guard);
                self.rollback_direct_write_for_fallback_on(&gen, &prep)?;
                return Ok(DirectWriteOutcome::Fallback);
            };
            let d = &mut cache.descender;
            let scratch = &mut cache.scratch;
            let record_buf = &mut cache.record_buf;
            loop {
                match Self::resolve_direct_write_target_into_on(
                    db, d, txn, plan.route, key, scratch,
                ) {
                    Err(err) => {
                        break SimpleWriteStep::Error {
                            err,
                            rollback_whole_txn: false,
                        };
                    }
                    Ok(ResolvedWriteTarget::NeedsRenewal) => {
                        if let Err(err) = db.v.clock.renew(txn) {
                            break SimpleWriteStep::Error {
                                err,
                                rollback_whole_txn: true,
                            };
                        }
                        continue;
                    }
                    Ok(ResolvedWriteTarget::Fallback) => break SimpleWriteStep::Fallback,
                    Ok(ResolvedWriteTarget::Missing) => break SimpleWriteStep::Done(0, None),
                    Ok(ResolvedWriteTarget::Found {
                        table_tree,
                        rowid,
                        index_tree,
                    }) => {
                        let rowid8 = rowid_key(rowid);
                        if db.v.escrow_table().is_some() {
                            if !pinned_for_stmt {
                                drop(guard);
                                pin_guard.armed = self.pin_general_write_tree_for_txn(table_tree);
                                pinned_for_stmt = true;
                                guard = prep.shared.lock();
                                let Some(txn_ref) = guard.as_mut() else {
                                    drop(guard);
                                    self.rollback_direct_write_for_fallback_on(&gen, &prep)?;
                                    return Ok(DirectWriteOutcome::Fallback);
                                };
                                txn = txn_ref;
                            }
                            if db.v.row_has_active_escrow(table_tree, &rowid8) {
                                let own_holds_escrow = txn.holds_escrow();
                                drop(guard);
                                if let Err(err) = self.quiesce_escrow_row_for_write_on(
                                    db,
                                    table_tree,
                                    rowid,
                                    own_holds_escrow,
                                ) {
                                    self.rollback_direct_write_after_error_on(
                                        &gen,
                                        &prep,
                                        opts.in_txn,
                                        matches!(
                                            err,
                                            LimboError::WriteWriteConflict
                                                | LimboError::SchemaConflict
                                                | LimboError::SerializationFailure
                                        ),
                                        "execute_direct_point_update_escrow_quiesce",
                                    );
                                    return Err(err);
                                }
                                guard = prep.shared.lock();
                                let Some(txn_ref) = guard.as_mut() else {
                                    drop(guard);
                                    self.rollback_direct_write_for_fallback_on(&gen, &prep)?;
                                    return Ok(DirectWriteOutcome::Fallback);
                                };
                                let renewed = if !opts.in_txn || prep.is_read_committed {
                                    if let Err(err) = db.v.clock.renew(txn_ref) {
                                        drop(guard);
                                        self.rollback_direct_write_after_error_on(
                                            &gen,
                                            &prep,
                                            opts.in_txn,
                                            true,
                                            "execute_direct_point_update_renew",
                                        );
                                        return Err(err);
                                    }
                                    true
                                } else {
                                    false
                                };
                                txn = txn_ref;
                                if renewed && index_tree.is_some() {
                                    continue;
                                }
                            }
                        }
                        let found = match Self::direct_get_checked_into_on(
                            db, d, txn, table_tree, &rowid8, scratch,
                        ) {
                            Ok(GetIntoState::NewerCommitted) => {
                                if let Err(err) = db.v.clock.renew(txn) {
                                    break SimpleWriteStep::Error {
                                        err,
                                        rollback_whole_txn: true,
                                    };
                                }
                                continue;
                            }
                            Ok(GetIntoState::Found) => true,
                            Ok(GetIntoState::Absent) => false,
                            Err(err) => {
                                drop(guard);
                                let err = self.map_retired_tree_error_on(&gen, target, err);
                                self.rollback_direct_write_after_error_on(
                                    &gen,
                                    &prep,
                                    opts.in_txn,
                                    matches!(
                                        err,
                                        LimboError::WriteWriteConflict
                                            | LimboError::SchemaConflict
                                            | LimboError::SerializationFailure
                                    ),
                                    "execute_direct_point_update_get",
                                );
                                return Err(err);
                            }
                        };
                        if txn.tracks_reads() {
                            if let Some(idx_tree) = index_tree {
                                let key8 = rowid_key(key);
                                if let Err(err) = db.v.keep_point(txn, idx_tree, &key8) {
                                    drop(guard);
                                    self.rollback_direct_write_after_error_on(
                                        &gen,
                                        &prep,
                                        opts.in_txn,
                                        true,
                                        "execute_direct_point_update_keep_index_point",
                                    );
                                    return Err(err);
                                }
                            }
                            if let Err(err) = db.v.keep_point(txn, table_tree, &rowid8) {
                                drop(guard);
                                self.rollback_direct_write_after_error_on(
                                    &gen,
                                    &prep,
                                    opts.in_txn,
                                    true,
                                    "execute_direct_point_update_keep_point",
                                );
                                return Err(err);
                            }
                        }
                        if !found {
                            break SimpleWriteStep::Done(0, None);
                        }
                        let step = Self::apply_direct_update_row_on(
                            db,
                            d,
                            txn,
                            &DirectUpdateRowCtx {
                                plan,
                                table_tree,
                                rowid8: &rowid8,
                                row_bytes: scratch,
                                fp_digits: opts.fp_digits,
                                pinned_for_stmt,
                            },
                            &get_param,
                            record_buf,
                        );
                        Self::contract_direct_scratch(scratch);
                        break step;
                    }
                }
            }
        };
        if matches!(step_result, SimpleWriteStep::Done(..)) {
            pin_guard.armed = false;
        }
        self.finalize_simple_write_on(&gen, target, step_result, prep, opts)
    }

    /// Executes [`crate::translate::direct::DirectPlan::PointDelete`] with zero VDBE instructions.
    pub(crate) fn execute_direct_point_delete(
        &self,
        plan: &PointDeletePlan,
        key: i64,
        opts: DirectWriteOpts<'_>,
        cache: &mut FastRowidCache,
    ) -> Result<DirectWriteOutcome> {
        let in_txn = opts.in_txn;
        let table_root = match plan.route {
            PointLookupRoute::Rowid { table_root }
            | PointLookupRoute::UniqueIntIndex { table_root, .. } => table_root,
        };
        let Ok(plan_table_tree) = tree_of(table_root) else {
            return Ok(DirectWriteOutcome::Fallback);
        };
        let gen = self.current_gen_fresh();
        cache.invalidate_if_gen_changed(gen.gen_id);
        let db = &gen.db;
        let plan_index_tree = match plan.route {
            PointLookupRoute::Rowid { .. } => None,
            PointLookupRoute::UniqueIntIndex { index_root, .. } => {
                let Ok(index_tree) = tree_of(index_root) else {
                    return Ok(DirectWriteOutcome::Fallback);
                };
                if !Self::ensure_unique_int_index_order_cached(&gen, index_tree, cache)? {
                    return Ok(DirectWriteOutcome::Fallback);
                }
                Some(index_tree)
            }
        };
        let target = DirectWriteTarget {
            schema_cookie: plan.schema_cookie,
            table_tree: plan_table_tree,
            index_tree: plan_index_tree,
        };
        if !in_txn {
            let scratch = &mut cache.scratch;
            let attempt = self.run_autocommit_direct_write_on(
                &gen,
                target,
                opts,
                &mut cache.descender,
                |txn, d| loop {
                    match Self::resolve_direct_write_target_into_on(
                        db, d, txn, plan.route, key, scratch,
                    ) {
                        Err(err) => break AutocommitMutateStep::Error(err),
                        Ok(ResolvedWriteTarget::NeedsRenewal) => {
                            if let Err(err) = db.v.clock.renew(txn) {
                                break AutocommitMutateStep::Error(err);
                            }
                            continue;
                        }
                        Ok(ResolvedWriteTarget::Fallback) => break AutocommitMutateStep::Fallback,
                        Ok(ResolvedWriteTarget::Missing) => break AutocommitMutateStep::NoOp,
                        Ok(ResolvedWriteTarget::Found {
                            table_tree,
                            rowid,
                            index_tree,
                        }) => {
                            if db.v.escrow_table().is_some() {
                                break AutocommitMutateStep::NeedGeneralPath;
                            }
                            let rowid8 = rowid_key(rowid);
                            match db.remove(d, txn, table_tree, &rowid8) {
                                Err(
                                    LimboError::WriteWriteConflict | LimboError::RowTaken(None),
                                ) if txn.takes_unsealed_renewal()
                                    && (db.v.clock.has_unsealed_epoch()
                                        || db.v.clock.published() > txn.start) =>
                                {
                                    if let Err(err) = db.v.clock.renew(txn) {
                                        break AutocommitMutateStep::Error(err);
                                    }
                                    continue;
                                }
                                Ok(Some(_)) => {
                                    if let Some(idx_tree) = index_tree {
                                        let key8 = rowid_key(key);
                                        break match db.remove(d, txn, idx_tree, &key8) {
                                            Ok(_) => {
                                                if txn.tracks_reads() {
                                                    if let Err(err) =
                                                        db.v.keep_point(txn, table_tree, &rowid8)
                                                    {
                                                        break AutocommitMutateStep::Error(err);
                                                    }
                                                    if let Err(err) =
                                                        db.v.keep_point(txn, idx_tree, &key8)
                                                    {
                                                        break AutocommitMutateStep::Error(err);
                                                    }
                                                }
                                                AutocommitMutateStep::Written {
                                                    changes: 1,
                                                    last_insert_rowid: None,
                                                }
                                            }
                                            Err(err) => AutocommitMutateStep::Error(err),
                                        };
                                    }
                                    break AutocommitMutateStep::Written {
                                        changes: 1,
                                        last_insert_rowid: None,
                                    };
                                }
                                Ok(None) => {
                                    if txn.takes_unsealed_renewal()
                                        && index_tree.is_some()
                                        && (db.v.clock.has_unsealed_epoch()
                                            || db.v.clock.published() > txn.start)
                                    {
                                        if let Err(err) = db.v.clock.renew(txn) {
                                            break AutocommitMutateStep::Error(err);
                                        }
                                        continue;
                                    }
                                    if txn.tracks_reads() {
                                        if let Some(idx_tree) = index_tree {
                                            let key8 = rowid_key(key);
                                            if let Err(err) = db.v.keep_point(txn, idx_tree, &key8)
                                            {
                                                break AutocommitMutateStep::Error(err);
                                            }
                                        }
                                        if let Err(err) = db.v.keep_point(txn, table_tree, &rowid8)
                                        {
                                            break AutocommitMutateStep::Error(err);
                                        }
                                    }
                                    break AutocommitMutateStep::NoOp;
                                }
                                Err(LimboError::InvalidArgument(_))
                                    if db.v.escrow_table().is_some()
                                        || db.v.row_has_active_escrow(table_tree, &rowid8) =>
                                {
                                    break AutocommitMutateStep::Error(
                                        LimboError::WriteWriteConflict,
                                    );
                                }
                                Err(err) => break AutocommitMutateStep::Error(err),
                            }
                        }
                    }
                },
            );
            if let AutocommitDirectAttempt::Handled(res) = attempt {
                return res;
            }
        }
        let Some(prep) = self.begin_direct_write_txn_on(
            &gen,
            plan.schema_cookie,
            Opening::write_unsealed(in_txn),
        )?
        else {
            return Ok(DirectWriteOutcome::Fallback);
        };
        let mut pinned_for_stmt = db.v.escrow_table().is_some();
        let mut pin_guard = PinnedWriteTreeGuard {
            switch: self,
            tree: plan_table_tree,
            armed: pinned_for_stmt && self.pin_general_write_tree_for_txn(plan_table_tree),
        };
        let step_result = {
            let mut guard = prep.shared.lock();
            let Some(mut txn) = guard.as_mut() else {
                drop(guard);
                self.rollback_direct_write_for_fallback_on(&gen, &prep)?;
                return Ok(DirectWriteOutcome::Fallback);
            };
            let d = &mut cache.descender;
            let scratch = &mut cache.scratch;
            loop {
                match Self::resolve_direct_write_target_into_on(
                    db, d, txn, plan.route, key, scratch,
                ) {
                    Err(err) => {
                        break SimpleWriteStep::Error {
                            err,
                            rollback_whole_txn: false,
                        };
                    }
                    Ok(ResolvedWriteTarget::NeedsRenewal) => {
                        if let Err(err) = db.v.clock.renew(txn) {
                            break SimpleWriteStep::Error {
                                err,
                                rollback_whole_txn: true,
                            };
                        }
                        continue;
                    }
                    Ok(ResolvedWriteTarget::Fallback) => break SimpleWriteStep::Fallback,
                    Ok(ResolvedWriteTarget::Missing) => break SimpleWriteStep::Done(0, None),
                    Ok(ResolvedWriteTarget::Found {
                        table_tree,
                        rowid,
                        index_tree,
                    }) => {
                        let rowid8 = rowid_key(rowid);
                        if db.v.escrow_table().is_some() {
                            if !pinned_for_stmt {
                                drop(guard);
                                pin_guard.armed = self.pin_general_write_tree_for_txn(table_tree);
                                pinned_for_stmt = true;
                                guard = prep.shared.lock();
                                let Some(txn_ref) = guard.as_mut() else {
                                    drop(guard);
                                    self.rollback_direct_write_for_fallback_on(&gen, &prep)?;
                                    return Ok(DirectWriteOutcome::Fallback);
                                };
                                txn = txn_ref;
                            }
                            if db.v.row_has_active_escrow(table_tree, &rowid8) {
                                let own_holds_escrow = txn.holds_escrow();
                                drop(guard);
                                if let Err(err) = self.quiesce_escrow_row_for_write_on(
                                    db,
                                    table_tree,
                                    rowid,
                                    own_holds_escrow,
                                ) {
                                    self.rollback_direct_write_after_error_on(
                                        &gen,
                                        &prep,
                                        in_txn,
                                        matches!(
                                            err,
                                            LimboError::WriteWriteConflict
                                                | LimboError::SchemaConflict
                                                | LimboError::SerializationFailure
                                        ),
                                        "execute_direct_point_delete_escrow_quiesce",
                                    );
                                    return Err(err);
                                }
                                guard = prep.shared.lock();
                                let Some(txn_ref) = guard.as_mut() else {
                                    drop(guard);
                                    self.rollback_direct_write_for_fallback_on(&gen, &prep)?;
                                    return Ok(DirectWriteOutcome::Fallback);
                                };
                                let renewed = if !in_txn || prep.is_read_committed {
                                    if let Err(err) = db.v.clock.renew(txn_ref) {
                                        drop(guard);
                                        self.rollback_direct_write_after_error_on(
                                            &gen,
                                            &prep,
                                            in_txn,
                                            true,
                                            "execute_direct_point_delete_renew",
                                        );
                                        return Err(err);
                                    }
                                    true
                                } else {
                                    false
                                };
                                txn = txn_ref;
                                if renewed && index_tree.is_some() {
                                    continue;
                                }
                            }
                        }
                        let removed_table = db.remove(d, txn, table_tree, &rowid8);
                        match removed_table {
                            Err(LimboError::WriteWriteConflict | LimboError::RowTaken(None))
                                if txn.takes_unsealed_renewal()
                                    && (db.v.clock.has_unsealed_epoch()
                                        || db.v.clock.published() > txn.start) =>
                            {
                                if let Err(err) = db.v.clock.renew(txn) {
                                    break SimpleWriteStep::Error {
                                        err,
                                        rollback_whole_txn: true,
                                    };
                                }
                                continue;
                            }
                            Ok(Some(_)) => {
                                if let Some(idx_tree) = index_tree {
                                    let key8 = rowid_key(key);
                                    break match db.remove(d, txn, idx_tree, &key8) {
                                        Ok(_) => {
                                            // Keep point reads in write order (`table_tree`,
                                            // `idx_tree`) so FWW subsumption prunes both for
                                            // lock-free parallel commits even under SERIALIZABLE.
                                            if txn.tracks_reads() {
                                                if let Err(err) =
                                                    db.v.keep_point(txn, table_tree, &rowid8)
                                                {
                                                    break SimpleWriteStep::Error {
                                                        err,
                                                        rollback_whole_txn: true,
                                                    };
                                                }
                                                if let Err(err) =
                                                    db.v.keep_point(txn, idx_tree, &key8)
                                                {
                                                    break SimpleWriteStep::Error {
                                                        err,
                                                        rollback_whole_txn: true,
                                                    };
                                                }
                                            }
                                            SimpleWriteStep::Done(1, None)
                                        }
                                        Err(err) => SimpleWriteStep::Error {
                                            rollback_whole_txn: matches!(
                                                err,
                                                LimboError::WriteWriteConflict
                                                    | LimboError::SchemaConflict
                                                    | LimboError::SerializationFailure
                                            ),
                                            err,
                                        },
                                    };
                                }
                                break SimpleWriteStep::Done(1, None);
                            }
                            Ok(None) => {
                                if txn.takes_unsealed_renewal()
                                    && index_tree.is_some()
                                    && (db.v.clock.has_unsealed_epoch()
                                        || db.v.clock.published() > txn.start)
                                {
                                    if let Err(err) = db.v.clock.renew(txn) {
                                        break SimpleWriteStep::Error {
                                            err,
                                            rollback_whole_txn: true,
                                        };
                                    }
                                    continue;
                                }
                                if txn.tracks_reads() {
                                    if let Some(idx_tree) = index_tree {
                                        let key8 = rowid_key(key);
                                        if let Err(err) = db.v.keep_point(txn, idx_tree, &key8) {
                                            drop(guard);
                                            self.rollback_direct_write_after_error_on(
                                                &gen,
                                                &prep,
                                                in_txn,
                                                true,
                                                "execute_direct_point_delete_keep_index_point",
                                            );
                                            return Err(err);
                                        }
                                    }
                                    if let Err(err) = db.v.keep_point(txn, table_tree, &rowid8) {
                                        drop(guard);
                                        self.rollback_direct_write_after_error_on(
                                            &gen,
                                            &prep,
                                            in_txn,
                                            true,
                                            "execute_direct_point_delete_keep_point",
                                        );
                                        return Err(err);
                                    }
                                }
                                break SimpleWriteStep::Done(0, None);
                            }
                            Err(LimboError::InvalidArgument(_))
                                if (!pinned_for_stmt && db.v.escrow_table().is_some())
                                    || db.v.row_has_active_escrow(table_tree, &rowid8) =>
                            {
                                break SimpleWriteStep::Error {
                                    err: LimboError::WriteWriteConflict,
                                    rollback_whole_txn: true,
                                };
                            }
                            Err(err) => {
                                break SimpleWriteStep::Error {
                                    rollback_whole_txn: matches!(
                                        err,
                                        LimboError::WriteWriteConflict
                                            | LimboError::SchemaConflict
                                            | LimboError::SerializationFailure
                                    ),
                                    err,
                                };
                            }
                        }
                    }
                }
            }
        };
        if matches!(step_result, SimpleWriteStep::Done(..)) {
            pin_guard.armed = false;
        }
        self.finalize_simple_write_on(&gen, target, step_result, prep, opts)
    }

    #[inline]
    fn execute_direct_insert_body_on(
        db: &VDatabase,
        d: &mut Descender,
        txn: &mut Txn,
        args: &DirectInsertBodyArgs<'_>,
        tree_id: &mut u64,
        vtree: &mut Option<HeldTree>,
    ) -> SimpleWriteStep {
        let mut early: Option<SimpleWriteStep> = None;
        if let Some(pk) = args.unique_pk {
            let pk_key8 = rowid_key(pk.pk_val);
            match Self::direct_insert_probe_on(db, d, txn, pk.idx_tree, &pk_key8) {
                Ok(true) => {
                    if txn.tracks_reads() {
                        let _ = db.v.keep_point(txn, pk.idx_tree, &pk_key8);
                    }
                    early = Some(SimpleWriteStep::Error {
                        err: unique_pk_error(
                            &args.plan.table_name,
                            pk.col_name,
                            args.plan.is_postgres,
                        ),
                        rollback_whole_txn: false,
                    });
                }
                Ok(false) => {
                    if txn.tracks_reads() {
                        if let Err(err) = db.v.keep_point(txn, pk.idx_tree, &pk_key8) {
                            early = Some(SimpleWriteStep::Error {
                                err,
                                rollback_whole_txn: true,
                            });
                        }
                    }
                }
                Err(err) => {
                    early = Some(SimpleWriteStep::Error {
                        rollback_whole_txn: matches!(
                            err,
                            LimboError::WriteWriteConflict
                                | LimboError::SchemaConflict
                                | LimboError::SerializationFailure
                        ),
                        err,
                    });
                }
            }
        }
        if let Some(step) = early {
            return step;
        }
        let rowid8 = rowid_key(args.rowid);
        let mut written = false;
        if args.explicit_rowid
            && !(args.escrow_enabled && db.v.row_has_active_escrow(args.table_tree, &rowid8))
        {
            match Self::insert_row_if_absent_parts_on(
                db,
                d,
                txn,
                DirectInsertRow {
                    tree: args.table_tree,
                    rowid: args.rowid,
                    payload: args.payload,
                },
                tree_id,
                vtree,
            ) {
                Ok(true) => {
                    written = true;
                    if txn.tracks_reads() {
                        if let Err(err) = db.v.keep_point(txn, args.table_tree, &rowid8) {
                            early = Some(SimpleWriteStep::Error {
                                err,
                                rollback_whole_txn: true,
                            });
                        }
                    }
                }
                Ok(false) => {}
                Err(LimboError::InvalidArgument(_))
                    if (!args.escrow_enabled && db.v.escrow_table().is_some())
                        || db.v.row_has_active_escrow(args.table_tree, &rowid8) => {}
                Err(err) => {
                    early = Some(SimpleWriteStep::Error {
                        rollback_whole_txn: matches!(
                            err,
                            LimboError::WriteWriteConflict
                                | LimboError::SchemaConflict
                                | LimboError::SerializationFailure
                        ),
                        err,
                    });
                }
            }
        }
        if early.is_none() && args.explicit_rowid && !written {
            early = Self::probe_explicit_rowid_after_unique_on(
                db,
                d,
                txn,
                ExplicitRowidTarget {
                    table_tree: args.table_tree,
                    rowid: args.rowid,
                    pk_name: args.rowid_pk_name,
                    table_name: &args.plan.table_name,
                    is_postgres: args.plan.is_postgres,
                },
                args.unique_pk,
            );
        }
        if let Some(step) = early {
            return step;
        }
        let table_put = if written {
            Ok(None)
        } else {
            db.put(d, txn, args.table_tree, &rowid8, args.payload)
        };
        match table_put {
            Ok(_) => {
                if let Some(pk) = args.unique_pk {
                    let pk_key8 = rowid_key(pk.pk_val);
                    let rowid_be = args.rowid.to_be_bytes();
                    match db.put(d, txn, pk.idx_tree, &pk_key8, &rowid_be) {
                        Ok(_) => SimpleWriteStep::Done(1, Some(args.rowid)),
                        Err(err) => SimpleWriteStep::Error {
                            rollback_whole_txn: matches!(
                                err,
                                LimboError::WriteWriteConflict
                                    | LimboError::SchemaConflict
                                    | LimboError::SerializationFailure
                            ),
                            err,
                        },
                    }
                } else {
                    SimpleWriteStep::Done(1, Some(args.rowid))
                }
            }
            Err(LimboError::InvalidArgument(_))
                if (!args.escrow_enabled && db.v.escrow_table().is_some())
                    || db.v.row_has_active_escrow(args.table_tree, &rowid8) =>
            {
                SimpleWriteStep::Error {
                    err: LimboError::WriteWriteConflict,
                    rollback_whole_txn: true,
                }
            }
            Err(err) => SimpleWriteStep::Error {
                rollback_whole_txn: matches!(
                    err,
                    LimboError::WriteWriteConflict
                        | LimboError::SchemaConflict
                        | LimboError::SerializationFailure
                ),
                err,
            },
        }
    }

    /// Executes [`crate::translate::direct::DirectPlan::PointInsert`] with zero VDBE instructions.
    pub(crate) fn execute_direct_point_insert<'a>(
        &self,
        plan: &'a PointInsertPlan,
        get_param: impl Fn(std::num::NonZero<usize>) -> Option<&'a Value>,
        opts: DirectWriteOpts<'_>,
        pager: &Arc<Pager>,
        cache: &mut FastRowidCache,
    ) -> Result<DirectWriteOutcome> {
        let Ok(table_tree) = tree_of(plan.table_root) else {
            return Ok(DirectWriteOutcome::Fallback);
        };
        let mut vals: SmallVec<[DirectVal<'a>; 8]> = SmallVec::with_capacity(plan.values.len());
        for (col_meta, expr) in plan.columns.iter().zip(plan.values.iter()) {
            let Some(val) = eval_and_validate_direct_insert_val(
                plan,
                col_meta,
                expr,
                &get_param,
                opts.fp_digits,
            )?
            else {
                return Ok(DirectWriteOutcome::Fallback);
            };
            vals.push(val);
        }
        let (explicit_rowid, rowid_pk_name) = match &plan.rowid_source {
            InsertRowidSource::AutoGenerated => (None, "rowid"),
            InsertRowidSource::Explicit {
                expr,
                forbids_null,
                pk_col_name,
                pg_int_domain,
            } => {
                let raw_rowid = match expr {
                    DirectValueExpr::Param(idx) => get_param(*idx).unwrap_or(&STATIC_NULL_VALUE),
                    DirectValueExpr::Literal(val) => val,
                    DirectValueExpr::ColDelta { .. } => return Ok(DirectWriteOutcome::Fallback),
                };
                match raw_rowid {
                    Value::Null => {
                        if *forbids_null {
                            return Err(not_null_error(
                                &plan.table_name,
                                pk_col_name,
                                plan.is_postgres,
                            ));
                        }
                        (None, pk_col_name.as_ref())
                    }
                    Value::Numeric(crate::numeric::Numeric::Integer(i)) => {
                        if let Some(domain) = *pg_int_domain {
                            let _ = domain.check_i64(*i)?;
                        }
                        (Some(*i), pk_col_name.as_ref())
                    }
                    _ => return Ok(DirectWriteOutcome::Fallback),
                }
            }
        };
        let gen = self.current_gen_fresh();
        cache.invalidate_if_gen_changed(gen.gen_id);
        let db = &gen.db;
        let unique_pk = match &plan.unique_int_pk {
            None => None,
            Some(pk_meta) => {
                let Ok(idx_tree) = tree_of(pk_meta.index_root) else {
                    return Ok(DirectWriteOutcome::Fallback);
                };
                let Some(ValueRef::Numeric(crate::numeric::Numeric::Integer(pk_val))) =
                    vals.get(pk_meta.pk_col_idx).map(AsValueRef::as_value_ref)
                else {
                    return Ok(DirectWriteOutcome::Fallback);
                };
                if !Self::ensure_unique_int_index_order_cached(&gen, idx_tree, cache)? {
                    return Ok(DirectWriteOutcome::Fallback);
                }
                Some(DirectInsertUniquePk {
                    idx_tree,
                    pk_val,
                    col_name: pk_meta.pk_col_name.as_ref(),
                })
            }
        };
        let target = DirectWriteTarget {
            schema_cookie: plan.schema_cookie,
            table_tree,
            index_tree: unique_pk.map(|pk| pk.idx_tree),
        };
        let record = ImmutableRecord::build(vals.iter(), take_record_buf(&mut cache.record_buf))?;
        let use_partitioned_rowid =
            plan.is_postgres && matches!(plan.rowid_source, InsertRowidSource::AutoGenerated);
        if !opts.in_txn {
            let tree_id = &mut cache.tree_id;
            let vtree = &mut cache.vtree;
            let payload = record.get_payload();
            let attempt = self.run_autocommit_direct_write_on(
                &gen,
                target,
                opts,
                &mut cache.descender,
                |txn, d| {
                    let rowid = match explicit_rowid {
                        Some(r) => r,
                        None if use_partitioned_rowid => {
                            match db.v.try_next_partitioned_rowid_for_txn(txn, table_tree) {
                                Ok(RowidTryAlloc::Ready(Some(r))) => r,
                                Ok(RowidTryAlloc::Ready(None)) => {
                                    match db.v.try_next_rowid_after_for_txn(txn, table_tree, None) {
                                        Ok(RowidTryAlloc::Ready(Some((r, _)))) => r,
                                        Ok(RowidTryAlloc::Ready(None)) => {
                                            return AutocommitMutateStep::Fallback;
                                        }
                                        Ok(RowidTryAlloc::Uninitialized) => {
                                            return AutocommitMutateStep::NeedGeneralPath;
                                        }
                                        Err(err) => return AutocommitMutateStep::Error(err),
                                    }
                                }
                                Ok(RowidTryAlloc::Uninitialized) => {
                                    return AutocommitMutateStep::NeedGeneralPath;
                                }
                                Err(err) => return AutocommitMutateStep::Error(err),
                            }
                        }
                        None => match db.v.try_next_rowid_after_for_txn(txn, table_tree, None) {
                            Ok(RowidTryAlloc::Ready(Some((r, _)))) => r,
                            Ok(RowidTryAlloc::Ready(None)) => {
                                return AutocommitMutateStep::Fallback
                            }
                            Ok(RowidTryAlloc::Uninitialized) => {
                                return AutocommitMutateStep::NeedGeneralPath;
                            }
                            Err(err) => return AutocommitMutateStep::Error(err),
                        },
                    };
                    let step = Self::execute_direct_insert_body_on(
                        db,
                        d,
                        txn,
                        &DirectInsertBodyArgs {
                            plan,
                            table_tree,
                            rowid,
                            explicit_rowid: explicit_rowid.is_some(),
                            rowid_pk_name,
                            unique_pk,
                            payload,
                            escrow_enabled: false,
                        },
                        tree_id,
                        vtree,
                    );
                    match step {
                        SimpleWriteStep::Done(0, _) => AutocommitMutateStep::NoOp,
                        SimpleWriteStep::Done(changes, last_insert_rowid) => {
                            AutocommitMutateStep::Written {
                                changes,
                                last_insert_rowid,
                            }
                        }
                        SimpleWriteStep::Fallback => AutocommitMutateStep::Fallback,
                        SimpleWriteStep::Error { err, .. } => AutocommitMutateStep::Error(err),
                    }
                },
            );
            if let AutocommitDirectAttempt::Handled(res) = attempt {
                recycle_record_buf(&mut cache.record_buf, record);
                return res;
            }
        }
        let res = self.execute_direct_point_insert_general_on(
            &gen,
            DirectInsertGeneralArgs {
                plan,
                table_tree,
                explicit_rowid,
                rowid_pk_name,
                unique_pk,
                payload: record.get_payload(),
                opts,
                pager,
            },
            cache,
        );
        recycle_record_buf(&mut cache.record_buf, record);
        res
    }

    #[inline(never)]
    fn execute_direct_point_insert_general_on(
        &self,
        gen: &Generation,
        args: DirectInsertGeneralArgs<'_>,
        cache: &mut FastRowidCache,
    ) -> Result<DirectWriteOutcome> {
        let db = &gen.db;
        let target = DirectWriteTarget {
            schema_cookie: args.plan.schema_cookie,
            table_tree: args.table_tree,
            index_tree: args.unique_pk.map(|pk| pk.idx_tree),
        };
        let opening = Opening::write_unsealed(args.opts.in_txn);
        let Some(prep) = self.begin_direct_write_txn_on(gen, args.plan.schema_cookie, opening)?
        else {
            return Ok(DirectWriteOutcome::Fallback);
        };
        let escrow_enabled = db.v.escrow_table().is_some();
        let mut pin_guard = PinnedWriteTreeGuard {
            switch: self,
            tree: args.table_tree,
            armed: escrow_enabled && self.pin_general_write_tree_for_txn(args.table_tree),
        };

        // Pre-seed the tree's lock-free RowidAllocator outside `shared.lock()` on first auto-rowid
        // insert into a cold/reopened table. For PostgreSQL anonymous heap tables (no explicit
        // rowid alias), allocate from this shard's disjoint key band so concurrent shards append
        // to independent B-link leaf pages (`no-shared-writes`).
        let mut allocated_rowid = args.explicit_rowid;
        let use_partitioned_rowid = args.plan.is_postgres
            && matches!(args.plan.rowid_source, InsertRowidSource::AutoGenerated);
        if allocated_rowid.is_none() && use_partitioned_rowid {
            let part_probe = {
                let guard = prep.shared.lock();
                match guard.as_ref() {
                    Some(txn) => {
                        db.v.try_next_partitioned_rowid_for_txn(txn, args.table_tree)
                            .map(|alloc| (alloc, txn.id))
                    }
                    None => {
                        drop(guard);
                        self.rollback_direct_write_for_fallback_on(gen, &prep)?;
                        return Ok(DirectWriteOutcome::Fallback);
                    }
                }
            };
            match part_probe {
                Ok((RowidTryAlloc::Ready(Some(r)), _)) => allocated_rowid = Some(r),
                Ok((RowidTryAlloc::Ready(None), _)) => {}
                Ok((RowidTryAlloc::Uninitialized, txn_id)) => {
                    let committed_snap = {
                        let mut guard = prep.shared.lock();
                        match guard.as_mut() {
                            Some(txn) => Self::renew_unsealed_if_fresh_on(db, txn)
                                .map(|()| txn.snapshot().committed_only()),
                            None => {
                                drop(guard);
                                self.rollback_direct_write_for_fallback_on(gen, &prep)?;
                                return Ok(DirectWriteOutcome::Fallback);
                            }
                        }
                    };
                    let seeds = committed_snap.and_then(|snap| {
                        let range =
                            db.v.current_rowid_partition_range(txn_id, args.table_tree)?;
                        let shard_seed = match range {
                            Some((lo, hi)) => Self::largest_committed_rowid_in_range_on(
                                gen,
                                args.table_tree,
                                snap,
                                args.pager,
                                lo,
                                hi,
                            )?,
                            None => None,
                        };
                        let global_seed = Self::largest_committed_rowid_for_seed_on(
                            gen,
                            args.table_tree,
                            snap,
                            args.pager,
                        )?;
                        Ok((shard_seed, global_seed))
                    });
                    match seeds {
                        Ok((shard_seed, global_seed)) => {
                            let seeded = {
                                let guard = prep.shared.lock();
                                match guard.as_ref() {
                                    Some(txn) => db.v.init_and_next_partitioned_rowid_for_txn(
                                        txn,
                                        args.table_tree,
                                        shard_seed,
                                        global_seed,
                                    ),
                                    None => Ok(None),
                                }
                            };
                            match seeded {
                                Ok(Some(r)) => allocated_rowid = Some(r),
                                Ok(None) => {}
                                Err(err) => {
                                    let err = self.map_retired_tree_error_on(gen, target, err);
                                    let whole = matches!(err, LimboError::SchemaConflict);
                                    self.rollback_direct_write_after_error_on(
                                        gen,
                                        &prep,
                                        args.opts.in_txn,
                                        whole,
                                        "execute_direct_point_insert_init_part_alloc",
                                    );
                                    return Err(err);
                                }
                            }
                        }
                        Err(err) => {
                            let err = self.map_retired_tree_error_on(gen, target, err);
                            let whole = matches!(err, LimboError::SchemaConflict);
                            self.rollback_direct_write_after_error_on(
                                gen,
                                &prep,
                                args.opts.in_txn,
                                whole,
                                "execute_direct_point_insert_part_seed",
                            );
                            return Err(err);
                        }
                    }
                }
                Err(err) => {
                    let err = self.map_retired_tree_error_on(gen, target, err);
                    let whole = matches!(err, LimboError::SchemaConflict);
                    self.rollback_direct_write_after_error_on(
                        gen,
                        &prep,
                        args.opts.in_txn,
                        whole,
                        "execute_direct_point_insert_part_alloc",
                    );
                    return Err(err);
                }
            }
        }
        if allocated_rowid.is_none() {
            let alloc_probe = {
                let mut guard = prep.shared.lock();
                match guard.as_mut() {
                    Some(txn) => match db
                        .v
                        .try_next_rowid_after_for_txn(txn, args.table_tree, None)
                    {
                        Ok(RowidTryAlloc::Ready(Some((r, _)))) => Ok(Some(r)),
                        Ok(RowidTryAlloc::Ready(None)) => {
                            drop(guard);
                            self.rollback_direct_write_for_fallback_on(gen, &prep)?;
                            return Ok(DirectWriteOutcome::Fallback);
                        }
                        Ok(RowidTryAlloc::Uninitialized) => Ok(None),
                        Err(err) => Err(err),
                    },
                    None => {
                        drop(guard);
                        self.rollback_direct_write_for_fallback_on(gen, &prep)?;
                        return Ok(DirectWriteOutcome::Fallback);
                    }
                }
            };
            match alloc_probe {
                Ok(Some(r)) => allocated_rowid = Some(r),
                Ok(None) => {
                    let committed_snap = {
                        let mut guard = prep.shared.lock();
                        match guard.as_mut() {
                            Some(txn) => Self::renew_unsealed_if_fresh_on(db, txn)
                                .map(|()| txn.snapshot().committed_only()),
                            None => {
                                drop(guard);
                                self.rollback_direct_write_for_fallback_on(gen, &prep)?;
                                return Ok(DirectWriteOutcome::Fallback);
                            }
                        }
                    };
                    let seed = match committed_snap.and_then(|committed_snap| {
                        Self::largest_committed_rowid_for_seed_on(
                            gen,
                            args.table_tree,
                            committed_snap,
                            args.pager,
                        )
                    }) {
                        Ok(seed) => seed,
                        Err(err) => {
                            let err = self.map_retired_tree_error_on(gen, target, err);
                            let whole = matches!(err, LimboError::SchemaConflict);
                            self.rollback_direct_write_after_error_on(
                                gen,
                                &prep,
                                args.opts.in_txn,
                                whole,
                                "execute_direct_point_insert_seed",
                            );
                            return Err(err);
                        }
                    };
                    let seeded = {
                        let mut guard = prep.shared.lock();
                        match guard.as_mut() {
                            Some(txn) => db.v.init_and_next_rowid_after_for_txn(
                                txn,
                                args.table_tree,
                                seed,
                                None,
                            ),
                            None => Ok(None),
                        }
                    };
                    match seeded {
                        Ok(Some((r, _))) => allocated_rowid = Some(r),
                        Ok(None) => {
                            self.rollback_direct_write_for_fallback_on(gen, &prep)?;
                            return Ok(DirectWriteOutcome::Fallback);
                        }
                        Err(err) => {
                            let err = self.map_retired_tree_error_on(gen, target, err);
                            let whole = matches!(err, LimboError::SchemaConflict);
                            self.rollback_direct_write_after_error_on(
                                gen,
                                &prep,
                                args.opts.in_txn,
                                whole,
                                "execute_direct_point_insert_init_alloc",
                            );
                            return Err(err);
                        }
                    }
                }
                Err(err) => {
                    let err = self.map_retired_tree_error_on(gen, target, err);
                    let whole = matches!(err, LimboError::SchemaConflict);
                    self.rollback_direct_write_after_error_on(
                        gen,
                        &prep,
                        args.opts.in_txn,
                        whole,
                        "execute_direct_point_insert_alloc",
                    );
                    return Err(err);
                }
            }
        }

        let Some(rowid) = allocated_rowid else {
            self.rollback_direct_write_for_fallback_on(gen, &prep)?;
            return Ok(DirectWriteOutcome::Fallback);
        };
        let step_result = {
            let mut guard = prep.shared.lock();
            let Some(txn) = guard.as_mut() else {
                drop(guard);
                self.rollback_direct_write_for_fallback_on(gen, &prep)?;
                return Ok(DirectWriteOutcome::Fallback);
            };
            Self::execute_direct_insert_body_on(
                db,
                &mut cache.descender,
                txn,
                &DirectInsertBodyArgs {
                    plan: args.plan,
                    table_tree: args.table_tree,
                    rowid,
                    explicit_rowid: args.explicit_rowid.is_some(),
                    rowid_pk_name: args.rowid_pk_name,
                    unique_pk: args.unique_pk,
                    payload: args.payload,
                    escrow_enabled,
                },
                &mut cache.tree_id,
                &mut cache.vtree,
            )
        };
        if matches!(step_result, SimpleWriteStep::Done(..)) {
            pin_guard.armed = false;
        }
        self.finalize_simple_write_on(gen, target, step_result, prep, args.opts)
    }

    /// [`VersionedCursor`]'s `ensure_unsealed_visible_if_fresh` for a direct write: an autocommit
    /// blind write that has neither read nor written moves its snapshot to every commit published
    /// now, the open epoch's sealed first, so what it reads next shows them (`AC-NS.2.1`).
    fn renew_unsealed_if_fresh_on(db: &VDatabase, txn: &mut Txn) -> Result<()> {
        let clock = &db.v.clock;
        if txn.takes_unsealed_renewal()
            && (clock.has_unsealed_epoch() || clock.published() > txn.snapshot().start)
        {
            clock.renew(txn)?;
        }
        Ok(())
    }

    /// A direct insert's row under its explicit `rowid` put in one descent when no leaf holds the
    /// key, as [`VersionedCursor`]'s `insert_rowid_if_absent` puts it (`AC-NS.2.1`): through the
    /// statement's held tree, so no `Arc` of the tree is taken per row. `Ok(false)`, nothing
    /// changed, when the key may be there (a cell, a head, a delete newer than the snapshot),
    /// the transaction has buffered writes no leaf shows, or the row overflows its cell; the
    /// caller then probes and puts.
    #[inline]
    fn insert_row_if_absent_parts_on(
        db: &VDatabase,
        d: &mut Descender,
        txn: &mut Txn,
        row: DirectInsertRow<'_>,
        tree_id: &mut u64,
        vtree: &mut Option<HeldTree>,
    ) -> Result<bool> {
        if txn.has_buffered_writes()
            || !Self::ensure_table_tree_parts(db, row.tree, &txn.snapshot(), tree_id, vtree, d)
        {
            return Ok(false);
        }
        let Some(held) = vtree.as_ref() else {
            return Ok(false);
        };
        db.put_if_absent_on_vtree(held, d, txn, &rowid_key(row.rowid), row.payload, row.rowid)
    }

    /// Probes `target.rowid` on `target.table_tree` after `insert_row_if_absent_on` declined the
    /// single-descent fast path. If `direct_insert_probe_on` renews an unsealed blind-write
    /// snapshot (`txn.start > start_before`) and `unique_pk` was already probed before the
    /// renewal, re-probes `unique_pk.idx_tree` at the renewed snapshot so a concurrent unique-key
    /// commit between the two probes is refused (`UNIQUE` / `23505`) instead of overwritten
    /// (`AC-NS.2.1`).
    fn probe_explicit_rowid_after_unique_on(
        db: &VDatabase,
        d: &mut Descender,
        txn: &mut Txn,
        target: ExplicitRowidTarget<'_>,
        unique_pk: Option<DirectInsertUniquePk<'_>>,
    ) -> Option<SimpleWriteStep> {
        let rowid8 = rowid_key(target.rowid);
        let start_before = txn.start;
        match Self::direct_insert_probe_on(db, d, txn, target.table_tree, &rowid8) {
            Ok(true) => {
                if txn.tracks_reads() {
                    let _ = db.v.keep_point(txn, target.table_tree, &rowid8);
                }
                Some(SimpleWriteStep::Error {
                    err: unique_pk_error(target.table_name, target.pk_name, target.is_postgres),
                    rollback_whole_txn: false,
                })
            }
            Ok(false) => {
                if txn.start > start_before {
                    if let Some(pk) = unique_pk {
                        let pk_key8 = rowid_key(pk.pk_val);
                        match Self::direct_insert_probe_on(db, d, txn, pk.idx_tree, &pk_key8) {
                            Ok(true) => {
                                if txn.tracks_reads() {
                                    let _ = db.v.keep_point(txn, pk.idx_tree, &pk_key8);
                                }
                                return Some(SimpleWriteStep::Error {
                                    err: unique_pk_error(
                                        target.table_name,
                                        pk.col_name,
                                        target.is_postgres,
                                    ),
                                    rollback_whole_txn: false,
                                });
                            }
                            Ok(false) => {}
                            Err(err) => {
                                return Some(SimpleWriteStep::Error {
                                    rollback_whole_txn: matches!(
                                        err,
                                        LimboError::WriteWriteConflict
                                            | LimboError::SchemaConflict
                                            | LimboError::SerializationFailure
                                    ),
                                    err,
                                });
                            }
                        }
                    }
                }
                if txn.tracks_reads() {
                    if let Err(err) = db.v.keep_point(txn, target.table_tree, &rowid8) {
                        return Some(SimpleWriteStep::Error {
                            err,
                            rollback_whole_txn: true,
                        });
                    }
                }
                if let Err(err) =
                    db.v.observe_rowid_for_txn(txn, target.table_tree, target.rowid)
                {
                    return Some(SimpleWriteStep::Error {
                        err,
                        rollback_whole_txn: false,
                    });
                }
                None
            }
            Err(err) => Some(SimpleWriteStep::Error {
                rollback_whole_txn: matches!(
                    err,
                    LimboError::WriteWriteConflict
                        | LimboError::SchemaConflict
                        | LimboError::SerializationFailure
                ),
                err,
            }),
        }
    }

    #[cfg(test)]
    fn probe_explicit_rowid_after_unique(
        &self,
        d: &mut Descender,
        txn: &mut Txn,
        target: ExplicitRowidTarget<'_>,
        unique_pk: Option<DirectInsertUniquePk<'_>>,
    ) -> Option<SimpleWriteStep> {
        let gen = self.current_gen();
        Self::probe_explicit_rowid_after_unique_on(&gen.db, d, txn, target, unique_pk)
    }

    /// Whether `key` is in `tree` as `txn` sees it: a direct insert's uniqueness probe. A blind
    /// write's probe that meets a commit newer than its unsealed snapshot renews into the epoch
    /// and probes again, as [`VersionedCursor`]'s `seek_rowid_exact` does, so a same-key insert
    /// committed in the epoch is a unique violation, never a write-write conflict (`AC-NS.2.1`).
    fn direct_insert_probe_on(
        db: &VDatabase,
        d: &mut Descender,
        txn: &mut Txn,
        tree: u64,
        key: &[u8; 8],
    ) -> Result<bool> {
        if txn.takes_unsealed_renewal() {
            let snap = txn.snapshot();
            let ctx = GetIntoCtx {
                pool: &db.v.pool,
                clock: &db.v.clock,
                snap: &snap,
                check_unsealed: true,
            };
            let mut row = Vec::new();
            match db
                .v
                .with_tree_at(tree, &snap, |vt| vt.get_into_checked(ctx, d, key, &mut row))?
            {
                GetIntoState::Found => return Ok(true),
                GetIntoState::Absent => return Ok(false),
                GetIntoState::NewerCommitted => db.v.clock.renew(txn)?,
            }
        }
        Ok(db.get(d, &txn.snapshot(), tree, key)?.is_some())
    }

    #[cfg(test)]
    fn direct_insert_probe(
        &self,
        d: &mut Descender,
        txn: &mut Txn,
        tree: u64,
        key: &[u8; 8],
    ) -> Result<bool> {
        let gen = self.current_gen();
        Self::direct_insert_probe_on(&gen.db, d, txn, tree, key)
    }

    fn largest_committed_rowid_for_seed_on(
        gen: &Generation,
        table_tree: u64,
        committed_snap: Snapshot,
        pager: &Arc<Pager>,
    ) -> Result<Option<i64>> {
        use crate::storage::btree::CursorTrait;
        let mut cursor = VersionedCursor::new(
            Arc::clone(&gen.db),
            table_tree,
            KeyOrder::rowid(),
            Access::Read(committed_snap),
            Arc::clone(pager),
        )?
        .with_gen_id(gen.gen_id);
        match cursor.last().map_err(|e| *e)? {
            crate::types::IOResult::Done(()) => match cursor.rowid().map_err(|e| *e)? {
                crate::types::IOResult::Done(rowid) => Ok(rowid),
                crate::types::IOResult::IO(_) => Ok(None),
            },
            crate::types::IOResult::IO(_) => Ok(None),
        }
    }

    /// Returns the largest committed rowid inside `[lo, hi]` on `table_tree` for seeding a
    /// shard's disjoint PostgreSQL anonymous-rowid partition across reopens and mixed-shard
    /// topologies.
    fn largest_committed_rowid_in_range_on(
        gen: &Generation,
        table_tree: u64,
        committed_snap: Snapshot,
        pager: &Arc<Pager>,
        lo: i64,
        hi: i64,
    ) -> Result<Option<i64>> {
        use crate::storage::btree::CursorTrait;
        use crate::types::{SeekKey, SeekOp, SeekResult};
        let mut cursor = VersionedCursor::new(
            Arc::clone(&gen.db),
            table_tree,
            KeyOrder::rowid(),
            Access::Read(committed_snap),
            Arc::clone(pager),
        )?
        .with_gen_id(gen.gen_id);
        match cursor
            .seek(SeekKey::TableRowId(hi), SeekOp::LE { eq_only: false })
            .map_err(|e| *e)?
        {
            crate::types::IOResult::Done(SeekResult::Found | SeekResult::TryAdvance) => {
                match cursor.rowid().map_err(|e| *e)? {
                    crate::types::IOResult::Done(Some(rowid)) if rowid >= lo && rowid <= hi => {
                        Ok(Some(rowid))
                    }
                    _ => Ok(None),
                }
            }
            _ => Ok(None),
        }
    }

    fn finalize_simple_write_on(
        &self,
        gen: &Generation,
        target: DirectWriteTarget,
        step: SimpleWriteStep,
        prep: PreparedDirectWrite,
        opts: DirectWriteOpts<'_>,
    ) -> Result<DirectWriteOutcome> {
        match step {
            SimpleWriteStep::Fallback => {
                self.rollback_direct_write_for_fallback_on(gen, &prep)?;
                Ok(DirectWriteOutcome::Fallback)
            }
            SimpleWriteStep::Done(changes, last_insert_rowid) => self
                .finish_direct_write_on(gen, prep, opts, changes, last_insert_rowid)
                .map_err(|err| self.map_retired_tree_error_on(gen, target, err)),
            SimpleWriteStep::Error {
                err,
                rollback_whole_txn,
            } => {
                let err = self.map_retired_tree_error_on(gen, target, err);
                let rollback_whole_txn =
                    rollback_whole_txn || matches!(err, LimboError::SchemaConflict);
                let settle_err = self.settle_direct_refusal_on(gen, &err);
                self.rollback_direct_write_after_error_on(
                    gen,
                    &prep,
                    opts.in_txn,
                    rollback_whole_txn,
                    "finalize_simple_write",
                );
                Err(settle_err.unwrap_or(err))
            }
        }
    }
}

struct PinnedWriteTreeGuard<'a> {
    switch: &'a Switch,
    tree: u64,
    armed: bool,
}

impl Drop for PinnedWriteTreeGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.switch.unpin_newly_pinned_write_tree(self.tree, true);
        }
    }
}

struct DirectInsertRow<'a> {
    tree: u64,
    rowid: i64,
    payload: &'a [u8],
}

static STATIC_NULL_VALUE: Value = Value::Null;

/// Borrowed-or-owned direct-insert value avoiding per-row `Value::Text`/`Value::Blob` heap clones
/// whenever column validation and affinity leave the parameter or literal unchanged.
enum DirectVal<'a> {
    Borrowed(&'a Value),
    Owned(Value),
}

impl AsValueRef for DirectVal<'_> {
    #[inline]
    fn as_value_ref(&self) -> ValueRef<'_> {
        match self {
            Self::Borrowed(v) => v.as_value_ref(),
            Self::Owned(v) => v.as_value_ref(),
        }
    }
}

#[inline]
fn affinity_already_settled(val: &Value, affinity: crate::vdbe::affinity::Affinity) -> bool {
    use crate::numeric::Numeric;
    use crate::vdbe::affinity::Affinity;
    match affinity {
        Affinity::Blob | Affinity::None => true,
        Affinity::Text => matches!(val, Value::Text(_) | Value::Null | Value::Blob(_)),
        Affinity::Integer | Affinity::Numeric => matches!(
            val,
            Value::Numeric(Numeric::Integer(_)) | Value::Null | Value::Blob(_)
        ),
        Affinity::Real => match val {
            Value::Numeric(Numeric::Float(f)) => *f != 0.0,
            Value::Null | Value::Blob(_) => true,
            _ => false,
        },
    }
}

#[inline]
fn eval_and_validate_direct_insert_val<'a>(
    plan: &'a PointInsertPlan,
    col: &DirectColumnMeta,
    expr: &'a DirectValueExpr,
    get_param: &impl Fn(std::num::NonZero<usize>) -> Option<&'a Value>,
    fp_digits: crate::numeric::fp::FpDigits,
) -> Result<Option<DirectVal<'a>>> {
    let raw = match expr {
        DirectValueExpr::Param(idx) => get_param(*idx).unwrap_or(&STATIC_NULL_VALUE),
        DirectValueExpr::Literal(val) => val,
        DirectValueExpr::ColDelta { .. } => return Ok(None),
    };
    if matches!(raw, Value::Null) {
        if col.notnull && !col.is_rowid_alias {
            return Err(not_null_error(
                &plan.table_name,
                &col.name,
                plan.is_postgres,
            ));
        }
        return Ok(Some(DirectVal::Borrowed(raw)));
    }
    if col.has_type_params {
        return Ok(None);
    }
    if plan.is_postgres {
        if let Some(domain) = col.pg_int_domain {
            return match *raw {
                Value::Numeric(crate::numeric::Numeric::Integer(i)) => {
                    let _ = domain.check_i64(i)?;
                    Ok(Some(DirectVal::Borrowed(raw)))
                }
                _ => Ok(None),
            };
        }
        if col.is_bpchar {
            return if let Value::Text(t) = raw {
                let s = t.as_str();
                let trimmed = s.trim_end_matches(' ');
                if trimmed.len() == s.len() {
                    Ok(Some(DirectVal::Borrowed(raw)))
                } else {
                    Ok(Some(DirectVal::Owned(Value::build_text(
                        trimmed.to_string(),
                    ))))
                }
            } else {
                Ok(None)
            };
        }
        return Ok(Some(DirectVal::Borrowed(raw)));
    }
    if affinity_already_settled(raw, col.affinity) {
        if plan.is_strict {
            if let Some(expected_type) = col.strict_type {
                if raw.value_type() != expected_type {
                    let mut owned = raw.clone();
                    let _ = coerce_and_validate_column(
                        &plan.table_name,
                        col,
                        &mut owned,
                        false,
                        true,
                        fp_digits,
                    )?;
                }
            }
        }
        return Ok(Some(DirectVal::Borrowed(raw)));
    }
    let mut owned = raw.clone();
    if coerce_and_validate_column(
        &plan.table_name,
        col,
        &mut owned,
        false,
        plan.is_strict,
        fp_digits,
    )? {
        Ok(Some(DirectVal::Owned(owned)))
    } else {
        Ok(None)
    }
}

struct DirectUpdateRowCtx<'a> {
    plan: &'a PointUpdatePlan,
    table_tree: u64,
    rowid8: &'a [u8; 8],
    row_bytes: &'a [u8],
    fp_digits: crate::numeric::fp::FpDigits,
    pinned_for_stmt: bool,
}

struct DirectInsertBodyArgs<'a> {
    plan: &'a PointInsertPlan,
    table_tree: u64,
    rowid: i64,
    explicit_rowid: bool,
    rowid_pk_name: &'a str,
    unique_pk: Option<DirectInsertUniquePk<'a>>,
    payload: &'a [u8],
    escrow_enabled: bool,
}

struct DirectInsertGeneralArgs<'a> {
    plan: &'a PointInsertPlan,
    table_tree: u64,
    explicit_rowid: Option<i64>,
    rowid_pk_name: &'a str,
    unique_pk: Option<DirectInsertUniquePk<'a>>,
    payload: &'a [u8],
    opts: DirectWriteOpts<'a>,
    pager: &'a Arc<Pager>,
}

enum AutocommitMutateStep {
    Written {
        changes: i64,
        last_insert_rowid: Option<i64>,
    },
    NoOp,
    Fallback,
    NeedGeneralPath,
    Error(LimboError),
}

enum AutocommitDirectAttempt {
    Handled(Result<DirectWriteOutcome>),
    UseGeneralPath,
}

/// Outcome of a 0-VDBE direct write execution on [`Switch`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DirectWriteOutcome {
    Done {
        changes: i64,
        last_insert_rowid: Option<i64>,
        pending_durable_fence: Option<DurableFence>,
    },
    Fallback,
}

/// Borrowed pre-commit guard tying a 0-VDBE direct write to `SkipRegistry::installs`
/// (`AC-NS.2.1`): checked strictly after row mutation registers `writers_of(tree) > 0`
/// and strictly before [`Switch::end_with_gen`] publishes an autocommit timestamp.
#[derive(Clone, Copy)]
pub(crate) struct DirectSkipGuard<'a> {
    skipping: &'a crate::skipping::SkipRegistry,
    installs_before: u64,
    table_root: i64,
}

impl<'a> DirectSkipGuard<'a> {
    #[inline]
    pub(crate) const fn new(
        skipping: &'a crate::skipping::SkipRegistry,
        installs_before: u64,
        table_root: i64,
    ) -> Self {
        Self {
            skipping,
            installs_before,
            table_root,
        }
    }

    #[inline]
    pub(crate) fn installs_changed(self) -> bool {
        self.skipping.installs() != self.installs_before
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn mark_stale_now(self) {
        self.skipping.mark_stale(self.table_root);
    }

    #[inline]
    pub(crate) fn mark_stale_if_installed(self) {
        if self.installs_changed() {
            self.mark_stale_now();
        }
    }
}

/// Target metadata for a 0-VDBE direct write plan, used to validate the schema cookie and map
/// concurrent `DROP TABLE` retired-tree errors to [`LimboError::SchemaConflict`].
#[derive(Clone, Copy)]
struct DirectWriteTarget {
    schema_cookie: u32,
    table_tree: u64,
    index_tree: Option<u64>,
}

#[derive(Clone, Copy)]
struct LocalCommitMeta {
    seen: Ts,
    changes: i64,
    last_insert_rowid: Option<i64>,
    mode: SyncMode,
    async_durable: bool,
}

#[derive(Clone, Copy)]
struct LocalNoopMeta {
    seen: Ts,
    mode: SyncMode,
    async_durable: bool,
}

/// RAII guard over [`IdleCleanSpareGuard`] during [`Switch::run_autocommit_direct_write_on`].
/// Consolidates `SpareTxn::Warm -> SpareTxn::Empty` cleanup and ensures a panic unwind never
/// leaves an active uncommitted [`Txn`] inside `SpareTxn::Warm` with `FAST_FLAG_IDLE_CLEAN == 1`.
struct WarmAutocommitGuard<'a> {
    spare_guard: Option<IdleCleanSpareGuard<'a>>,
    armed: bool,
}

impl<'a> WarmAutocommitGuard<'a> {
    #[inline]
    fn new(spare_guard: IdleCleanSpareGuard<'a>) -> Self {
        Self {
            spare_guard: Some(spare_guard),
            armed: false,
        }
    }

    #[inline]
    fn arm_and_txn_mut(&mut self) -> Option<&mut Txn> {
        let spare_guard = self.spare_guard.as_mut()?;
        let SpareTxn::Warm(warm) = spare_guard.spare_txn_mut().as_mut()? else {
            return None;
        };
        let txn = Arc::get_mut(warm)?.get_mut().as_mut()?;
        if !txn.can_rebegin_in_place() {
            return None;
        }
        self.armed = true;
        Some(txn)
    }

    #[inline]
    fn disarm_and_release(mut self) {
        self.armed = false;
        drop(self.spare_guard.take());
    }

    #[cold]
    #[inline(never)]
    fn take_txn_and_release(mut self) -> Option<Txn> {
        self.armed = false;
        self.extract_and_release()
    }

    #[cold]
    #[inline(never)]
    fn discard_and_release(mut self) {
        self.armed = false;
        let dropped = self.extract_and_release();
        drop(dropped);
    }

    #[inline]
    fn extract_and_release(&mut self) -> Option<Txn> {
        let mut spare_guard = self.spare_guard.take()?;
        let txn = if let Some(SpareTxn::Warm(mut shell)) = spare_guard.spare_txn_mut().take() {
            let txn = Arc::get_mut(&mut shell).and_then(|m| m.get_mut().take());
            *spare_guard.spare_txn_mut() = Some(SpareTxn::Empty(shell));
            txn
        } else {
            None
        };
        drop(spare_guard);
        txn
    }
}

impl Drop for WarmAutocommitGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.armed {
            let txn = self.extract_and_release();
            drop(txn);
        }
    }
}

/// Execution options shared by all 0-VDBE direct write paths.
#[derive(Clone, Copy)]
pub(crate) struct DirectWriteOpts<'a> {
    pub(crate) in_txn: bool,
    pub(crate) async_durable: bool,
    pub(crate) fp_digits: crate::numeric::fp::FpDigits,
    pub(crate) skip_guard: DirectSkipGuard<'a>,
}

struct PreparedDirectWrite {
    shared: SharedTxn,
    opened_txn: bool,
    sp: Option<Savepoint>,
    is_read_committed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EscrowRegOutcome {
    Registered,
    OpenWriter,
    Declined,
}

enum ActiveEscrowRead {
    Txn(SharedTxn),
    Snap(Ts),
}

enum DirectGetState {
    Found(Vec<u8>),
    Absent,
    NewerCommitted,
}

enum ResolvedWriteTarget {
    Found {
        table_tree: u64,
        rowid: i64,
        index_tree: Option<u64>,
    },
    Missing,
    NeedsRenewal,
    Fallback,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EscrowApplyOutcome {
    Applied(i64),
    NotRegistered,
    NeedsRenewal,
    StaleSnapshot,
}

#[derive(Clone, Copy)]
struct DirectEscrowTarget {
    table_tree: u64,
    rowid: i64,
    reg_at: Ts,
}

enum DeltaStepResult {
    Done(i64),
    Fallback,
    Error {
        err: LimboError,
        rollback_whole_txn: bool,
    },
    Contended {
        table_tree: u64,
        rowid: i64,
        err: LimboError,
    },
}

#[derive(Clone, Copy)]
struct DirectInsertUniquePk<'a> {
    idx_tree: u64,
    pk_val: i64,
    col_name: &'a str,
}

#[derive(Clone, Copy)]
struct ExplicitRowidTarget<'a> {
    table_tree: u64,
    rowid: i64,
    pk_name: &'a str,
    table_name: &'a str,
    is_postgres: bool,
}

enum SimpleWriteStep {
    Done(i64, Option<i64>),
    Fallback,
    Error {
        err: LimboError,
        rollback_whole_txn: bool,
    },
}

#[cfg(test)]
mod tests {
    use crate::io::{MemoryIO, IO};
    use crate::sync::Arc;
    use crate::{ConnectOpts, Database, LimboError, SqliteDialect};

    /// W2-1 (AC-NS.2.1): do: record a unique integer order for an index tree, put entries for
    /// `i64::MAX`, 0, `i64::MIN`, 1 and -1 through a cursor, commit durably, drop the storage and
    /// open it again; then decode a recorded order of an unknown version, unique integer orders
    /// on a descending column and on two columns, and encode a table's. Expect: the reopened
    /// storage holds the tree's order as a unique integer one, a cursor on it walks the entries
    /// in integer order with their rowids, a record order still decodes as one, each damaged or
    /// misshapen order is refused `Corrupt`, and a table's tree records no order.
    #[test]
    fn a_unique_int_order_survives_reopen_and_a_misshapen_one_is_refused() {
        use super::{decode_order, encode_order, Access, KeyOrder, VersionedCursor};
        use crate::storage::btree::{BTreeKey, CursorTrait};
        use crate::translate::collate::CollationSeq;
        use crate::types::{IOResult, ImmutableRecord, ImmutableRecordRef, IndexInfo, KeyInfo};
        use crate::vdbe::Register;
        use amphora_engine_parser::ast::SortOrder;

        let key = |sort_order| KeyInfo {
            sort_order,
            collation: CollationSeq::Binary,
            nulls_order: None,
        };
        let info = |sort_order, num_cols| {
            Arc::new(
                IndexInfo::new([key(sort_order), key(SortOrder::Asc)], true, num_cols, true)
                    .unwrap(),
            )
        };
        let order = KeyOrder::unique_int_be8(info(SortOrder::Asc, 2));
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let engine = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = engine.connect(ConnectOpts::new()).unwrap();
        let pager = conn.pager.load().clone();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("unique-int-order.db");
        let path = path.to_str().unwrap();
        let tree = {
            let storage = super::open(path, false, None).unwrap();
            let db = Arc::clone(&*storage.db());
            let mut d = crate::storage::versioned::blink::Descender::new();
            let tree = db.make_tree(&mut d, order.comparator()).unwrap();
            db.order_tree(&mut d, tree, encode_order(&order).unwrap())
                .unwrap();
            let txn = Arc::new(crate::sync::Mutex::new(Some(db.begin().unwrap())));
            {
                let mut w = VersionedCursor::new(
                    db.clone(),
                    tree,
                    order.clone(),
                    Access::Write(txn.clone()),
                    pager.clone(),
                )
                .unwrap();
                for (int, rowid) in [(i64::MAX, 5), (0, 3), (i64::MIN, 1), (1, 4), (-1, 2)] {
                    let regs = [
                        Register::Value(crate::Value::from_i64(int)),
                        Register::Value(crate::Value::from_i64(rowid)),
                    ];
                    let entry = ImmutableRecord::from_registers(&regs, regs.len()).unwrap();
                    let put = w
                        .insert(&BTreeKey::new_index_key(
                            ImmutableRecordRef::from_bin_record(entry.get_payload()),
                        ))
                        .unwrap();
                    assert!(matches!(put, IOResult::Done(())));
                }
            }
            let txn = txn.lock().take().unwrap();
            db.commit(txn, &mut d, db.lane(), true).unwrap();
            tree
        };
        let storage = super::open(path, false, None).unwrap();
        let recovered = storage
            .current_generation()
            .orders
            .read()
            .get(&tree)
            .and_then(|slot| slot.get_cloned())
            .expect("the tree's order recovered");
        assert!(matches!(recovered, KeyOrder::UniqueIntBe8(_)));
        let mut r = VersionedCursor::new(
            Arc::clone(&*storage.db()),
            tree,
            recovered,
            Access::Read(storage.db().snapshot().unwrap()),
            pager,
        )
        .unwrap();
        assert!(matches!(r.rewind().unwrap(), IOResult::Done(())));
        let mut walked = Vec::new();
        while r.has_record() {
            let IOResult::Done(Some(record)) = r.record().unwrap() else {
                panic!("a row with no record");
            };
            walked.push(format!("{:?}", record.get_values().unwrap()));
            assert!(matches!(r.next().unwrap(), IOResult::Done(())));
        }
        let want: Vec<String> = [(i64::MIN, 1), (-1, 2), (0, 3), (1, 4), (i64::MAX, 5)]
            .into_iter()
            .map(|(int, rowid)| {
                format!(
                    "{:?}",
                    [
                        crate::ValueRef::Numeric(crate::Numeric::Integer(int)),
                        crate::ValueRef::Numeric(crate::Numeric::Integer(rowid)),
                    ]
                )
            })
            .collect();
        assert_eq!(walked, want);

        let record_order = KeyOrder::index(info(SortOrder::Asc, 2));
        assert!(matches!(
            decode_order(&encode_order(&record_order).unwrap()).unwrap(),
            KeyOrder::Record { .. }
        ));
        let mut unknown = encode_order(&order).unwrap();
        if let Some(version) = unknown.first_mut() {
            *version = 3;
        }
        for misshapen in [
            unknown,
            encode_order(&KeyOrder::unique_int_be8(info(SortOrder::Desc, 2))).unwrap(),
            encode_order(&KeyOrder::unique_int_be8(info(SortOrder::Asc, 3))).unwrap(),
        ] {
            let refused = decode_order(&misshapen).map(|_| ());
            assert!(
                matches!(refused, Err(LimboError::Corrupt(_))),
                "{refused:?}"
            );
        }
        assert!(matches!(
            encode_order(&KeyOrder::rowid()),
            Err(LimboError::InternalError(_))
        ));
    }

    /// AC-G8.2.1, decision 10: do a SQL load of 1,000 rows and an index over them, no reader
    /// open, then count them through the index. Expect: no row keeps versions once the index's
    /// commit returns (the commits collected what no snapshot sees), and all 1,000 counted.
    #[test]
    fn g8_2_sql_commits_leave_no_versions_no_snapshot_sees() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER PRIMARY KEY, y TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t SELECT value, 'row' FROM generate_series(1, 1000)")
            .unwrap();
        conn.execute("CREATE INDEX t_y ON t (y)").unwrap();
        let switch = conn.versioned.as_ref().unwrap().clone();
        assert_eq!(switch.storage.meter().versioned_rows, 0);
        let mut stmt = conn
            .prepare("SELECT count(*) FROM t WHERE y = 'row'")
            .unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![crate::Value::from_i64(1000)]]
        );
    }

    /// AC-NS.2.1: do: a switch beside the connection's holds a transaction that wrote a row of
    /// `t`, and is dropped with it still open. Expect: the transaction rolled back as the switch
    /// goes: `t` counted with one writer before, none after, so no wait for `t`'s writers to end
    /// is left waiting on it, and `t` still empty to the connection.
    #[test]
    fn a_switch_dropped_with_its_transaction_open_rolls_it_back() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        let (conn, tree) = conn_with_t();
        let main = conn.versioned.as_ref().unwrap().clone();
        let beside = super::Switch::new(main.storage.clone());
        hold_a_write(&beside, tree);
        drop(beside);
        assert_eq!(main.db().v.clock.writers_of(tree), 0);
        let rows = conn
            .prepare("SELECT count(*) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows, vec![vec![crate::Value::from_i64(0)]]);
    }

    /// AC-NS.2.1: do: a connection in autocommit, with no transaction of its own begun, is
    /// dropped while its switch holds an open transaction that wrote a row of `t` (a nested or
    /// cut-short statement's), the switch kept alive past the connection. Expect: the
    /// connection's drop rolls that transaction back: `t` counted with one writer before, none
    /// after.
    #[test]
    fn a_connection_dropped_with_its_switchs_transaction_open_rolls_it_back() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        let (conn, tree) = conn_with_t();
        let main = conn.versioned.as_ref().unwrap().clone();
        hold_a_write(&main, tree);
        assert!(conn.get_auto_commit());
        drop(conn);
        assert_eq!(main.db().v.clock.writers_of(tree), 0);
    }

    /// AC-NS.2.1: do: a connection in autocommit, with no transaction of its own begun, is
    /// closed while its switch holds an open transaction that wrote a row of `t` (a nested or
    /// cut-short statement's), the switch kept alive past the connection. Expect: the close
    /// returns `Ok` having rolled that transaction back: `t` counted with one writer before,
    /// none after, though the closed connection's drop rolls back nothing.
    #[test]
    fn a_connection_closed_with_its_switchs_transaction_open_rolls_it_back() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        let (conn, tree) = conn_with_t();
        let main = conn.versioned.as_ref().unwrap().clone();
        hold_a_write(&main, tree);
        assert!(conn.get_auto_commit());
        conn.close().unwrap();
        assert_eq!(main.db().v.clock.writers_of(tree), 0);
    }

    /// A connection on versioned storage with a table `t`, and `t`'s tree.
    fn conn_with_t() -> (Arc<crate::Connection>, u64) {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER PRIMARY KEY, y TEXT)")
            .unwrap();
        let rows = conn
            .prepare("SELECT rootpage FROM sqlite_schema WHERE name = 't'")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let root = (1..64)
            .find(|n| rows.first().and_then(|r| r.first()) == Some(&crate::Value::from_i64(*n)))
            .unwrap();
        (conn, super::tree_of(root).unwrap())
    }

    /// Makes `switch`'s transaction an open one that wrote a row of tree `tree`.
    fn hold_a_write(switch: &super::Switch, tree: u64) {
        let v = &switch.db().v;
        let t = v.tree(tree).unwrap();
        let mut d = super::Descender::new();
        let mut txn = v.clock.begin().unwrap();
        t.put(
            &v.pool,
            &mut d,
            &v.clock,
            &mut txn,
            &7u64.to_be_bytes(),
            b"x",
        )
        .unwrap();
        assert_eq!(v.clock.writers_of(tree), 1);
        switch.lock_state().tx = super::ActiveTx::Txn(Arc::new(super::Mutex::new(Some(txn))));
    }

    /// AUDIT 2.4, AC-NS.2.1: do autocommit SELECTs, then an INSERT; expect the SELECTs to log
    /// no redo record and flush nothing (they wrote nothing), the INSERT to flush its record
    /// before it returns as before, and a SELECT after it to read the row.
    #[test]
    fn audit_2_4_read_only_autocommit_logs_and_flushes_nothing() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER PRIMARY KEY, y TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
        let switch = conn.versioned.as_ref().unwrap().clone();
        let before = switch.db().log_counters();
        for _ in 0..10 {
            let mut stmt = conn.prepare("SELECT y FROM t WHERE x = 1").unwrap();
            let rows = stmt.run_collect_rows().unwrap();
            assert_eq!(rows.len(), 1);
        }
        let read = switch.db().log_counters();
        assert_eq!(read.records, before.records, "a read logged a record");
        assert_eq!(read.flushes, before.flushes, "a read flushed");
        conn.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
        let wrote = switch.db().log_counters();
        assert_eq!(wrote.records, read.records + 1, "the write's record");
        assert_eq!(
            wrote.flushes,
            read.flushes + 1,
            "the write flushed before it returned"
        );
        let mut stmt = conn.prepare("SELECT count(*) FROM t").unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows.len(), 1);
    }

    /// AC-NS.2.1, AC-T1.4.4: commit at the default `synchronous` (FULL), then at OFF, read at OFF
    /// and at FULL, and commit at NORMAL. Expect the FULL commit, the FULL read and the NORMAL
    /// commit durable before they return (every commit published by then durable, the FULL read
    /// flushing the ten OFF commits' records), and the OFF commits and the OFF read to flush
    /// nothing, buffering redo records in process memory until a later durable commit or read,
    /// checkpoint, `DETACH`, `close()`, or `Drop`.
    #[test]
    fn synchronous_off_commits_unsynced_and_full_and_normal_stay_durable() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER PRIMARY KEY, y TEXT)")
            .unwrap();
        let switch = conn.versioned.as_ref().unwrap().clone();
        let all_durable = || switch.db().durable() >= switch.db().v.clock.published();
        let count = || {
            let mut stmt = conn.prepare("SELECT count(*) FROM t").unwrap();
            stmt.run_collect_rows().unwrap()
        };

        let before = switch.db().log_counters();
        conn.execute("INSERT INTO t VALUES (1, 'full')").unwrap();
        let full = switch.db().log_counters();
        assert_eq!(full.flushes, before.flushes + 1, "a FULL commit flushed");
        assert!(
            all_durable(),
            "a FULL commit returned before it was durable"
        );

        conn.execute("PRAGMA synchronous = OFF").unwrap();
        for x in 2..12 {
            conn.execute(format!("INSERT INTO t VALUES ({x}, 'off')"))
                .unwrap();
        }
        let off = switch.db().log_counters();
        assert_eq!(off, full, "an OFF commit flushed");
        assert!(!all_durable(), "the OFF commits were made durable");

        assert_eq!(count(), vec![vec![crate::Value::from_i64(11)]]);
        assert_eq!(switch.db().log_counters(), off, "an OFF read flushed");
        assert!(!all_durable(), "an OFF read made the OFF commits durable");

        conn.execute("PRAGMA synchronous = FULL").unwrap();
        assert_eq!(count(), vec![vec![crate::Value::from_i64(11)]]);
        assert_eq!(
            switch.db().log_counters().records,
            off.records + 10,
            "the FULL read flushed the OFF commits' records"
        );
        assert!(
            all_durable(),
            "a FULL read returned before what it saw was durable"
        );

        conn.execute("PRAGMA synchronous = OFF").unwrap();
        conn.execute("INSERT INTO t VALUES (12, 'off')").unwrap();
        assert!(!all_durable(), "the OFF commit was made durable");
        conn.execute("PRAGMA synchronous = NORMAL").unwrap();
        conn.execute("INSERT INTO t VALUES (13, 'normal')").unwrap();
        assert!(
            all_durable(),
            "a NORMAL commit returned before it was durable"
        );
    }

    /// AC-NS.2.1, AC-T1.4.4: commit at `PRAGMA synchronous = OFF`, then close the connection;
    /// commit on a second connection at the default (FULL), then close it. Expect the OFF commits
    /// buffered in process memory before the close and durable once it returns, and the FULL
    /// connection's close to flush nothing.
    #[test]
    fn synchronous_off_commits_are_durable_once_the_connection_closes() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER PRIMARY KEY)")
            .unwrap();
        let switch = conn.versioned.as_ref().unwrap().clone();
        let all_durable = || switch.db().durable() >= switch.db().v.clock.published();
        conn.execute("PRAGMA synchronous = OFF").unwrap();
        for x in 1..4 {
            conn.execute(format!("INSERT INTO t VALUES ({x})")).unwrap();
        }
        assert!(!all_durable(), "the OFF commits were made durable");
        conn.close().unwrap();
        assert!(all_durable(), "a clean close left OFF commits not durable");

        let full = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        full.execute("INSERT INTO t VALUES (4)").unwrap();
        assert!(
            all_durable(),
            "a FULL commit returned before it was durable"
        );
        let before = switch.db().log_counters();
        full.close().unwrap();
        assert_eq!(switch.db().log_counters(), before, "a FULL close flushed");
    }

    /// AC-NS.2.1: a rollback of the versioned storage that failed where no caller could be given
    /// its error (the pager's `rollback_tx`, ending an aborted statement) is not only logged: the
    /// connection's next statement is refused with it, once, and the one after runs.
    #[test]
    fn ns_2_1_a_failed_rollback_refuses_the_next_statement_once() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER)").unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        let switch = conn.versioned.as_ref().unwrap();
        switch.rollback_failed(LimboError::InternalError("rollback refused".into()));
        let refused = conn.execute("INSERT INTO t VALUES (2)");
        assert!(
            matches!(&refused, Err(LimboError::InternalError(m)) if m == "rollback refused"),
            "{refused:?}"
        );
        conn.execute("INSERT INTO t VALUES (3)").unwrap();
        let mut stmt = conn.prepare("SELECT count(*), sum(x) FROM t").unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(
            rows,
            vec![vec![crate::Value::from_i64(2), crate::Value::from_i64(4)]]
        );
    }

    /// A versioned database whose table `t` spans many leaves: `rows` rows of 100 bytes each.
    fn many_leaves(rows: i64) -> (Arc<crate::Connection>, i64) {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER, pad BLOB)")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        for i in 0..rows {
            conn.execute(format!("INSERT INTO t VALUES ({i}, zeroblob(100))"))
                .unwrap();
        }
        conn.execute("COMMIT").unwrap();
        let mut stmt = conn
            .prepare("SELECT rootpage FROM sqlite_schema WHERE name = 't'")
            .unwrap();
        let found = stmt.run_collect_rows().unwrap();
        let root = found
            .first()
            .and_then(|row| row.first())
            .map(|v| v.to_string().parse::<i64>().unwrap())
            .unwrap();
        (conn, root)
    }

    /// AC-NS.2.7 (G7 step 2): a count over many leaves on the versioned storage, interrupted,
    /// stops at the next leaf refused `Interrupt`; not interrupted, the same cursor counts every
    /// row.
    #[test]
    fn ns_2_7_an_interrupted_count_stops_at_the_next_leaf() {
        use crate::storage::btree::CursorTrait;
        use crate::sync::atomic::Ordering;
        use crate::types::IOResult;
        let (conn, root) = many_leaves(2000);
        let switch = conn.versioned_for(crate::MAIN_DB_ID).unwrap();
        let pager = conn.pager.load().clone();
        let mut cursor = switch
            .cursor(root, None, pager.clone())
            .unwrap()
            .watched_by(&conn);
        assert!(matches!(cursor.count(), Ok(IOResult::Done(2000))));
        conn.interrupt_requested.store(true, Ordering::SeqCst);
        let mut cursor = switch.cursor(root, None, pager).unwrap().watched_by(&conn);
        let stopped = cursor.count();
        conn.interrupt_requested.store(false, Ordering::SeqCst);
        assert!(
            matches!(
                stopped.as_ref().map_err(|e| &**e),
                Err(LimboError::Interrupt)
            ),
            "{stopped:?}"
        );
        switch.finish(true).unwrap();
    }

    /// Pauses the first time it's asked at `NextStart`, never again.
    #[derive(Debug, Default)]
    struct PauseOnce(crate::sync::atomic::AtomicBool);

    impl crate::mvcc::yield_points::YieldInjector for PauseOnce {
        fn should_yield(
            &self,
            _instance_id: u64,
            _selection_key: u64,
            point: crate::mvcc::yield_points::YieldPoint,
        ) -> bool {
            use crate::mvcc::yield_hooks::YieldPointMarker;
            point == crate::mvcc::cursor::CursorYieldPoint::NextStart.point()
                && !self.0.swap(true, crate::sync::atomic::Ordering::SeqCst)
        }
    }

    /// AC-NS.2.7 (G7 step 2): the connection's yield injector pauses a scan on the versioned
    /// storage where it pauses the pager's cursor (a step's start), and the statement resumed
    /// returns every row once.
    #[test]
    fn ns_2_7_a_scan_paused_at_a_steps_start_resumes_whole() {
        let (conn, _) = many_leaves(300);
        let injector = Arc::new(PauseOnce::default());
        conn.set_yield_injector(Some(injector));
        let mut stmt = conn.prepare("SELECT x FROM t").unwrap();
        let (mut rows, mut paused) = (0i64, 0);
        loop {
            match stmt.step().unwrap() {
                crate::StepResult::Row => rows += 1,
                crate::StepResult::Yield => paused += 1,
                crate::StepResult::IO => stmt.get_pager().io.step().unwrap(),
                crate::StepResult::Done => break,
                other => panic!("{other:?}"),
            }
        }
        conn.set_yield_injector(None);
        assert_eq!((rows, paused), (300, 1));
    }

    /// Phase 1 (`Switch::scratch` + `Op::Header`): verifies `Switch` recycles its per-connection
    /// `TxnScratch` across consecutive SQL commit, rollback, and read-only transactions without
    /// losing or reallocating its scratch bundle, and persists `Op::Header` / monotonic
    /// `pg_next_oid` across file reopen.
    #[test]
    fn phase1_switch_recycles_txn_scratch_and_persists_op_header_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("switch_phase1.db");
        let path_str = path.to_str().unwrap();

        let expected_meta = super::HeaderMetadata::new(11, 77, 0x4150_4852, 42_000);
        {
            let io: Arc<dyn crate::IO> = Arc::new(crate::PlatformIO::new().unwrap());
            let opts = crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
                .db_opts(crate::DatabaseOpts::new());
            let db = crate::Database::open(io, path_str, opts).unwrap();
            let conn = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let switch = conn.versioned_for(crate::MAIN_DB_ID).unwrap();
            conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();

            let has_retained = || {
                switch.scratch.lock().is_some()
                    || matches!(
                        switch.lock_state().spare_txn,
                        Some(super::SpareTxn::Warm(_))
                    )
            };
            // Consecutive commit, rollback, and read-only transactions must retain the warmed
            // `TxnScratch` (or warm in-place `Txn`) on `Switch` after every completed transaction.
            for i in 0..10i64 {
                conn.execute(format!("INSERT INTO t VALUES ({i}, 'v{i}')"))
                    .unwrap();
                assert!(
                    has_retained(),
                    "Switch must retain recycled scratch/warm Txn after commit {i}"
                );
            }
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t VALUES (999, 'rolled_back')")
                .unwrap();
            conn.execute("ROLLBACK").unwrap();
            assert!(
                has_retained(),
                "Switch must retain recycled scratch/warm Txn after ROLLBACK"
            );
            let mut stmt = conn.prepare("SELECT COUNT(*) FROM t").unwrap();
            let rows = stmt.run_collect_rows().unwrap();
            assert_eq!(rows, vec![vec![crate::Value::from_i64(10)]]);
            assert!(
                has_retained(),
                "Switch must retain recycled scratch/warm Txn after read-only SELECT"
            );

            // Atomic `Op::Header` update combined with SQL DML inside one transaction + monotonic
            // `pg_next_oid` advance via Switch.
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t VALUES (10, 'with_header')")
                .unwrap();
            switch.set_header_metadata(expected_meta).unwrap();
            conn.execute("COMMIT").unwrap();
            assert_eq!(switch.header_metadata(), expected_meta);
            // Attempting a regressive OID advance returns current high-water mark unchanged.
            assert_eq!(switch.advance_pg_next_oid(12_000).unwrap(), 42_000);
            assert_eq!(switch.advance_pg_next_oid(50_000).unwrap(), 50_000);
        }

        // Reopen file database: both table rows and Op::Header metadata must persist.
        let io: Arc<dyn crate::IO> = Arc::new(crate::PlatformIO::new().unwrap());
        let opts = crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
            .db_opts(crate::DatabaseOpts::new());
        let db = crate::Database::open(io, path_str, opts).unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let switch = conn.versioned_for(crate::MAIN_DB_ID).unwrap();
        assert_eq!(
            switch.header_metadata(),
            super::HeaderMetadata::new(11, 77, 0x4150_4852, 50_000)
        );
        let mut stmt = conn.prepare("SELECT COUNT(*) FROM t").unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows, vec![vec![crate::Value::from_i64(11)]]);
    }

    /// AC-NS.2.1, AC-T1.4.4: commit rows to an attached database at `PRAGMA aux.synchronous = OFF`,
    /// cleanly `DETACH aux`, then reopen and re-attach `aux`. Expect all committed rows persisted.
    #[test]
    fn synchronous_off_detach_persists_committed_rows_on_reattach() {
        let dir = tempfile::tempdir().unwrap();
        let main_path = dir.path().join("detach_main.db");
        let aux_path = dir.path().join("detach_aux.db");
        let main_str = main_path.to_str().unwrap();
        let aux_str = aux_path.to_str().unwrap();

        {
            let io: Arc<dyn crate::IO> = Arc::new(crate::PlatformIO::new().unwrap());
            let opts = crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
                .db_opts(crate::DatabaseOpts::new().with_attach(true));
            let db = crate::Database::open(io, main_str, opts).unwrap();
            let conn = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            conn.execute(format!("ATTACH '{aux_str}' AS aux")).unwrap();
            conn.execute("CREATE TABLE aux.t (v INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute("PRAGMA aux.synchronous = OFF").unwrap();
            for v in [10i64, 20, 30] {
                conn.execute(format!("INSERT INTO aux.t VALUES ({v})"))
                    .unwrap();
            }
            let before_detach = conn
                .prepare("SELECT v FROM aux.t ORDER BY v")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(
                before_detach,
                vec![
                    vec![crate::Value::from_i64(10)],
                    vec![crate::Value::from_i64(20)],
                    vec![crate::Value::from_i64(30)],
                ]
            );
            // Active uncommitted write on `aux` must refuse DETACH and keep `aux` attached.
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO aux.t VALUES (999)").unwrap();
            assert!(
                conn.execute("DETACH aux").is_err(),
                "DETACH must refuse while an uncommitted write holds aux"
            );
            conn.execute("ROLLBACK").unwrap();
            conn.execute("DETACH aux").unwrap();
            conn.close().unwrap();
        }

        let io: Arc<dyn crate::IO> = Arc::new(crate::PlatformIO::new().unwrap());
        let opts = crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
            .db_opts(crate::DatabaseOpts::new().with_attach(true));
        let db = crate::Database::open(io, main_str, opts).unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute(format!("ATTACH '{aux_str}' AS aux")).unwrap();
        let reattached = conn
            .prepare("SELECT v FROM aux.t ORDER BY v")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            reattached,
            vec![
                vec![crate::Value::from_i64(10)],
                vec![crate::Value::from_i64(20)],
                vec![crate::Value::from_i64(30)],
            ],
            "DETACH lost committed synchronous=OFF rows from attached database"
        );
        conn.close().unwrap();
    }

    /// AC-NS.2.1, AC-T1.4.4: commit rows at `PRAGMA synchronous = OFF` on both main and an
    /// attached database, start an uncommitted transaction, and drop the connection without calling
    /// `close()`. Expect all committed OFF rows persisted on reopen and uncommitted rows rolled back.
    #[test]
    fn synchronous_off_connection_drop_persists_committed_rows_on_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let main_path = dir.path().join("drop_main.db");
        let aux_path = dir.path().join("drop_aux.db");
        let main_str = main_path.to_str().unwrap();
        let aux_str = aux_path.to_str().unwrap();

        {
            let io: Arc<dyn crate::IO> = Arc::new(crate::PlatformIO::new().unwrap());
            let opts = crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
                .db_opts(crate::DatabaseOpts::new().with_attach(true));
            let db = crate::Database::open(io, main_str, opts).unwrap();
            let conn = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            conn.execute(format!("ATTACH '{aux_str}' AS aux")).unwrap();
            conn.execute("CREATE TABLE t (v INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute("CREATE TABLE aux.t (v INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute("PRAGMA main.synchronous = OFF").unwrap();
            conn.execute("PRAGMA aux.synchronous = OFF").unwrap();
            conn.execute("INSERT INTO t VALUES (1)").unwrap();
            conn.execute("INSERT INTO t VALUES (2)").unwrap();
            conn.execute("INSERT INTO aux.t VALUES (101)").unwrap();
            conn.execute("INSERT INTO aux.t VALUES (102)").unwrap();
            // Leave an open uncommitted transaction when dropping via RAII.
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t VALUES (999)").unwrap();
            conn.execute("INSERT INTO aux.t VALUES (999)").unwrap();
            // Intentionally drop `conn` and `db` without calling `conn.close()`.
        }

        let io: Arc<dyn crate::IO> = Arc::new(crate::PlatformIO::new().unwrap());
        let opts = crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
            .db_opts(crate::DatabaseOpts::new().with_attach(true));
        let db = crate::Database::open(io, main_str, opts).unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute(format!("ATTACH '{aux_str}' AS aux")).unwrap();
        let main_rows = conn
            .prepare("SELECT v FROM t ORDER BY v")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            main_rows,
            vec![
                vec![crate::Value::from_i64(1)],
                vec![crate::Value::from_i64(2)],
            ],
            "RAII connection drop lost committed synchronous=OFF rows on main"
        );
        let aux_rows = conn
            .prepare("SELECT v FROM aux.t ORDER BY v")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            aux_rows,
            vec![
                vec![crate::Value::from_i64(101)],
                vec![crate::Value::from_i64(102)],
            ],
            "RAII connection drop lost committed synchronous=OFF rows on aux"
        );
        conn.close().unwrap();
    }

    /// AC-NS.2.1, AC-T1.4.4: Conn A commits at OFF, switches to FULL and commits (or reads),
    /// clearing its owed commit watermark. Conn B then commits at OFF. Expect Conn A's `close()`
    /// to perform 0 flushes and leave Conn B's OFF commit unsynced until Conn B closes/drops.
    #[test]
    fn synchronous_off_then_full_clears_owes_and_does_not_sync_other_connections_off_commits() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("owes_watermark.db");
        let path_str = path.to_str().unwrap();

        {
            let io: Arc<dyn crate::IO> = Arc::new(crate::PlatformIO::new().unwrap());
            let opts = crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
                .db_opts(crate::DatabaseOpts::new());
            let db = crate::Database::open(io, path_str, opts).unwrap();
            let conn_a = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let conn_b = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let conn_c = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let switch_a = conn_a.versioned.as_ref().unwrap().clone();

            conn_a
                .execute("CREATE TABLE t (v INTEGER PRIMARY KEY)")
                .unwrap();

            // Path 1: Conn A writes OFF, switches to FULL, writes FULL.
            conn_a.execute("PRAGMA synchronous = OFF").unwrap();
            conn_a.execute("INSERT INTO t VALUES (1)").unwrap();
            conn_a.execute("PRAGMA synchronous = FULL").unwrap();
            conn_a.execute("INSERT INTO t VALUES (2)").unwrap();

            // Conn B writes OFF; Conn A no longer owes anything, so close() does 0 flushes.
            conn_b.execute("PRAGMA synchronous = OFF").unwrap();
            conn_b.execute("INSERT INTO t VALUES (3)").unwrap();
            let before_a_close = switch_a.db().log_counters();
            conn_a.close().unwrap();
            assert_eq!(
                switch_a.db().log_counters(),
                before_a_close,
                "Conn A flushed Conn B's OFF commit after Conn A had already synced via FULL commit"
            );
            assert!(
                switch_a.db().durable() < switch_a.db().v.clock.published(),
                "Conn A's close should not have made Conn B's OFF commit durable"
            );

            // Path 2: Conn C writes OFF, switches to FULL, runs durable read, then closes while
            // Conn B has another unsynced OFF commit.
            conn_c.execute("PRAGMA synchronous = OFF").unwrap();
            conn_c.execute("INSERT INTO t VALUES (4)").unwrap();
            conn_c.execute("PRAGMA synchronous = FULL").unwrap();
            let _ = conn_c
                .prepare("SELECT count(*) FROM t")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            conn_b.execute("INSERT INTO t VALUES (5)").unwrap();
            let before_c_close = switch_a.db().log_counters();
            conn_c.close().unwrap();
            assert_eq!(
                switch_a.db().log_counters(),
                before_c_close,
                "Conn C flushed Conn B's OFF commit after Conn C had already synced via FULL read"
            );
            // Conn B drops via RAII and persists rows 3 and 5.
        }

        let io: Arc<dyn crate::IO> = Arc::new(crate::PlatformIO::new().unwrap());
        let opts = crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
            .db_opts(crate::DatabaseOpts::new());
        let db = crate::Database::open(io, path_str, opts).unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let rows = conn
            .prepare("SELECT v FROM t ORDER BY v")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![crate::Value::from_i64(1)],
                vec![crate::Value::from_i64(2)],
                vec![crate::Value::from_i64(3)],
                vec![crate::Value::from_i64(4)],
                vec![crate::Value::from_i64(5)],
            ]
        );
        conn.close().unwrap();
    }

    /// AC-NS.2.1, T-T1.3.1: under `PRAGMA synchronous = FULL`, a read-only `SELECT` on a clean
    /// connection (`owes == 0`) executes zero redo flushes even when a concurrent connection has
    /// un-flushed commits in flight, never observes un-durable commits, and always sees every
    /// prior acknowledged durable commit.
    #[test]
    fn p0_full_read_only_select_does_zero_flushes_and_never_sees_undurable_writes() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let writer = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let reader = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        writer
            .execute("CREATE TABLE t (x INTEGER PRIMARY KEY)")
            .unwrap();
        writer.execute("INSERT INTO t VALUES (1)").unwrap();

        let switch_r = reader.versioned.as_ref().unwrap().clone();
        let read_all = || {
            reader
                .prepare("SELECT x FROM t ORDER BY x")
                .unwrap()
                .run_collect_rows()
                .unwrap()
        };

        // Durable row 1 is visible with zero flushes.
        let before_r1 = switch_r.db().log_counters();
        assert_eq!(read_all(), vec![vec![crate::Value::from_i64(1)]]);
        assert_eq!(
            switch_r.db().log_counters(),
            before_r1,
            "FULL read flushed when everything was already durable"
        );

        // Concurrent group-commit writer publishes an un-flushed commit (row 2) in internal
        // deferred-sync mode — simulating a concurrent writer whose F_FULLFSYNC is still in flight
        // and not yet acknowledged to any caller.
        writer.set_versioned_deferred_sync(true);
        writer.execute("INSERT INTO t VALUES (2)").unwrap();
        assert!(
            switch_r.db().durable() < switch_r.db().v.clock.published()
                || switch_r.db().v.clock.has_pending_seal()
        );

        // FULL reader with owes == 0 must do ZERO flushes and NEVER observe un-durable row 2.
        let before_r2 = switch_r.db().log_counters();
        let seen = read_all();
        assert_eq!(
            switch_r.db().log_counters(),
            before_r2,
            "FULL read-only SELECT stalled and flushed behind an in-flight deferred writer"
        );
        assert_eq!(
            seen,
            vec![vec![crate::Value::from_i64(1)]],
            "FULL read-only SELECT observed un-durable row 2"
        );

        // Once writer commits durably (row 3, syncing 2 and 3), FULL reader sees [1, 2, 3]
        // immediately with zero flushes.
        writer.set_versioned_deferred_sync(false);
        writer.execute("INSERT INTO t VALUES (3)").unwrap();
        let before_r3 = switch_r.db().log_counters();
        assert_eq!(
            read_all(),
            vec![
                vec![crate::Value::from_i64(1)],
                vec![crate::Value::from_i64(2)],
                vec![crate::Value::from_i64(3)],
            ]
        );
        assert_eq!(
            switch_r.db().log_counters(),
            before_r3,
            "FULL read flushed after prior durable commit"
        );
    }

    /// AC-NS.2.1 (`p0-fast-rw-rev` S1): after another connection runs `CREATE INDEX` under
    /// `PRAGMA synchronous = OFF`, a `FULL` reader MUST NOT evaluate the new index against an
    /// older durable snapshot (whether reparse happens in autocommit or a rolled-back `BEGIN`).
    #[test]
    fn p0_w2a_s1_off_create_index_visible_to_full_reader() {
        for rollback_first in [false, true] {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let w = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let r = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            w.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER)")
                .unwrap();
            for i in 0..50 {
                w.execute(format!("INSERT INTO t VALUES ({i}, {i})"))
                    .unwrap();
            }
            let warm = r
                .prepare("SELECT x FROM t WHERE x = 7")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(warm, vec![vec![crate::Value::from_i64(7)]]);

            w.execute("PRAGMA synchronous = OFF").unwrap();
            w.execute("CREATE INDEX tx ON t(x)").unwrap();

            if rollback_first {
                r.execute("BEGIN").unwrap();
                let inside = r
                    .prepare("SELECT x FROM t WHERE x = 7")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap();
                assert_eq!(inside, vec![vec![crate::Value::from_i64(7)]]);
                r.execute("ROLLBACK").unwrap();
            } else {
                let first = r
                    .prepare("SELECT x FROM t WHERE x = 7")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap();
                assert_eq!(first, vec![vec![crate::Value::from_i64(7)]]);
            }

            let second = r
                .prepare("SELECT x FROM t WHERE x = 7")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            let cnt = r
                .prepare("SELECT count(*) FROM t WHERE x >= 0")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(
                second,
                vec![vec![crate::Value::from_i64(7)]],
                "rollback_first={rollback_first}: FULL indexed lookup missed row 7"
            );
            assert_eq!(
                cnt,
                vec![vec![crate::Value::from_i64(50)]],
                "rollback_first={rollback_first}: FULL indexed count missed rows"
            );
        }
    }

    /// AC-NS.2.1 (`p0-fast-rw-rev` S2): cross-connection real-time linearizability across mixed
    /// `PRAGMA synchronous = OFF` and `FULL` connections (`W(OFF) -> R_off(2) -> R_full(2)`).
    #[test]
    fn p0_w2a_s2_off_commit_and_reader_preserve_full_reader_realtime_order() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let w = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r_off = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r_full = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute("CREATE TABLE t (x INTEGER PRIMARY KEY)").unwrap();
        w.execute("INSERT INTO t VALUES (1)").unwrap();
        let _ = r_full
            .prepare("SELECT x FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        w.execute("PRAGMA synchronous = OFF").unwrap();
        w.execute("INSERT INTO t VALUES (2)").unwrap();
        r_off.execute("PRAGMA synchronous = OFF").unwrap();
        let seen_off = r_off
            .prepare("SELECT count(*) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let seen_full = r_full
            .prepare("SELECT count(*) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(seen_off, vec![vec![crate::Value::from_i64(2)]]);
        assert_eq!(
            seen_full, seen_off,
            "later FULL reader missed a commit already returned by OFF writer and reader"
        );
    }

    /// AC-NS.2.1 (`p0-fast-rw-rev` S4): a READ COMMITTED transaction's statement snapshot must
    /// never move backwards when durability advances only partway through prior commits.
    #[test]
    fn p0_w2a_s4_read_committed_renew_snapshot_never_moves_backwards() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let w = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute("CREATE TABLE t (x INTEGER PRIMARY KEY)").unwrap();
        w.execute("INSERT INTO t VALUES (1)").unwrap();
        let st = r.versioned_storage().unwrap();
        r.execute("PRAGMA synchronous = OFF").unwrap();
        r.execute("INSERT INTO t VALUES (2)").unwrap();
        let ts_r = st.newest();
        r.execute("PRAGMA synchronous = FULL").unwrap();
        w.execute("PRAGMA synchronous = OFF").unwrap();
        for v in 3..=5 {
            w.execute(format!("INSERT INTO t VALUES ({v})")).unwrap();
        }
        r.set_isolation(super::Level::ReadCommitted);
        r.execute("BEGIN").unwrap();
        let first = r
            .prepare("SELECT count(*) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        st.sync_through(ts_r).unwrap();
        r.renew_snapshot().unwrap();
        let second = r
            .prepare("SELECT count(*) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        r.execute("COMMIT").unwrap();
        assert_eq!(first, vec![vec![crate::Value::from_i64(5)]]);
        assert_eq!(
            second, first,
            "READ COMMITTED renew_snapshot moved backwards from {first:?} to {second:?}"
        );
    }

    /// AC-NS.2.1 (lane g7s2-19; REV-PG-W1B-R2 #2, #3, #4): a READ COMMITTED statement begins its
    /// pager read and takes its schema again only once a commit changed the catalog. Do: r, READ
    /// COMMITTED, counts t in one transaction while w commits a row before each statement. Expect:
    /// each count sees the new row, and r's pager read is the one it began with (the limit read
    /// before it began is unmoved). Do: w makes u with a row. Expect: r's next statement begins its
    /// pager read again and reads u; r adds a row to u and commits, kept.
    #[test]
    fn a_read_committed_statement_keeps_its_pager_read_until_the_catalog_moves() {
        use crate::sync::atomic::Ordering;
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let w = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute("CREATE TABLE t (x INTEGER PRIMARY KEY)").unwrap();
        w.execute("INSERT INTO t VALUES (1)").unwrap();
        let rows = |conn: &Arc<crate::Connection>, sql: &str| {
            conn.prepare(sql).unwrap().run_collect_rows().unwrap()
        };
        let one = |n: i64| vec![vec![crate::Value::from_i64(n)]];
        r.set_isolation(super::Level::ReadCommitted);
        r.execute("BEGIN").unwrap();
        assert_eq!(rows(&r, "SELECT count(*) FROM t"), one(1));
        let switch = r.versioned.as_ref().unwrap();
        let began = switch.header_at.load(Ordering::Acquire);
        for n in 2..=4 {
            w.execute(format!("INSERT INTO t VALUES ({n})")).unwrap();
            r.renew_snapshot().unwrap();
            assert_eq!(rows(&r, "SELECT count(*) FROM t"), one(n));
            assert_eq!(
                switch.header_at.load(Ordering::Acquire),
                began,
                "no catalog change, so the statement keeps the pager read"
            );
        }
        w.execute("CREATE TABLE u (y INTEGER PRIMARY KEY)").unwrap();
        w.execute("INSERT INTO u VALUES (7)").unwrap();
        r.renew_snapshot().unwrap();
        assert!(
            switch.header_at.load(Ordering::Acquire) > began,
            "a catalog change begins the pager read again"
        );
        assert_eq!(rows(&r, "SELECT y FROM u"), one(7));
        r.execute("INSERT INTO u VALUES (8)").unwrap();
        r.execute("COMMIT").unwrap();
        assert_eq!(rows(&w, "SELECT count(*) FROM u"), one(2));
    }

    /// AC-NS.2.1 (`p0-fast-rw-rev` S5): a `FULL` writer must cleanly update a row last modified by
    /// a returned `OFF` commit without starving in `WriteWriteConflict`.
    #[test]
    fn p0_w2a_s5_full_writer_updates_row_after_off_commit() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let w = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let x = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        w.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
        let _ = x
            .prepare("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        w.execute("PRAGMA synchronous = OFF").unwrap();
        w.execute("UPDATE t SET v = 'w' WHERE id = 1").unwrap();
        for _ in 0..3 {
            x.execute("UPDATE t SET v = 'x' WHERE id = 1").unwrap();
        }
        let after = x
            .prepare("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(after, vec![vec![crate::Value::build_text("x".to_string())]]);
    }

    /// AC-NS.2.1 (W2A 1A + 1B): two concurrent writers inserting disjoint `(session, id)` keys
    /// into a table with `PRIMARY KEY (session, id)` incur ZERO SSI/rowid conflicts, while two
    /// concurrent writers inserting the exact same `(session, id)` key still properly conflict.
    #[test]
    fn p0_w2a_concurrent_disjoint_unique_inserts_zero_ssi_conflicts_and_same_key_conflicts() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let c1 = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let c2 = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        c1.execute(
            "CREATE TABLE events (session TEXT NOT NULL, id TEXT NOT NULL, val TEXT NOT NULL, PRIMARY KEY (session, id))",
        )
        .unwrap();
        // Seed boundary keys so both inserts fall inside the same B-link index leaf gap.
        c1.execute("INSERT INTO events VALUES ('s0', 'e0', 'seed0')")
            .unwrap();
        c1.execute("INSERT INTO events VALUES ('s0', 'e9', 'seed9')")
            .unwrap();

        // 1. Disjoint keys in the exact same leaf gap under concurrent explicit transactions:
        //    ZERO rowid collision AND ZERO SSI gap collision.
        c1.execute("BEGIN").unwrap();
        c2.execute("BEGIN").unwrap();
        c1.execute(
            "INSERT INTO events VALUES ('s0', 'e1', 'v1') ON CONFLICT (session, id) DO UPDATE SET val = excluded.val",
        )
        .unwrap();
        c2.execute(
            "INSERT INTO events VALUES ('s0', 'e2', 'v2') ON CONFLICT (session, id) DO UPDATE SET val = excluded.val",
        )
        .unwrap();
        c1.execute("COMMIT").unwrap();
        c2.execute("COMMIT").unwrap();

        let rows = c1
            .prepare("SELECT id, val FROM events ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows.len(), 4);

        // 2. Identical `(session, id)` key under concurrent transactions MUST still conflict!
        c1.execute("BEGIN").unwrap();
        c2.execute("BEGIN").unwrap();
        c1.execute(
            "INSERT INTO events VALUES ('s0', 'e5', 'a') ON CONFLICT (session, id) DO UPDATE SET val = excluded.val",
        )
        .unwrap();
        c2.execute(
            "INSERT INTO events VALUES ('s0', 'e5', 'b') ON CONFLICT (session, id) DO UPDATE SET val = excluded.val",
        )
        .unwrap();
        c1.execute("COMMIT").unwrap();
        let conflict = c2.execute("COMMIT");
        assert!(
            matches!(
                conflict,
                Err(LimboError::SerializationFailure | LimboError::WriteWriteConflict)
            ),
            "concurrent inserts of identical PRIMARY KEY (session, id) must conflict, got: {conflict:?}"
        );
        let _ = c2.execute("ROLLBACK");
    }

    /// AC-NS.2.1 (P0-W2B A1): 16 concurrent writers inserting disjoint `(session, id)` rows into a
    /// table with `PRIMARY KEY (session, id)` + 3 non-unique monotonic secondary indexes
    /// (`(session, seq)`, `(at)`, `(rev)`) under SSI (`Level::Serializable`) must incur ZERO
    /// serialization conflicts, while all rows and index lookups match 100%.
    #[test]
    fn p0_w2b_16_concurrent_ssi_writers_with_three_monotonic_indexes_zero_conflicts() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let setup = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        setup
            .execute(
                "CREATE TABLE events (
                    session TEXT NOT NULL,
                    id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    at INTEGER NOT NULL,
                    rev INTEGER NOT NULL,
                    val TEXT NOT NULL,
                    PRIMARY KEY (session, id)
                )",
            )
            .unwrap();
        setup
            .execute("CREATE INDEX events_by_seq ON events(session, seq)")
            .unwrap();
        setup
            .execute("CREATE INDEX events_by_time ON events(at)")
            .unwrap();
        setup
            .execute("CREATE INDEX events_by_rev ON events(rev)")
            .unwrap();
        setup
            .execute("INSERT INTO events VALUES ('s0', 'seed', 0, 1000, 1, 'seed')")
            .unwrap();

        let workers = 16usize;
        let rows_per_worker = 25usize;
        let rev_counter = Arc::new(crate::sync::atomic::AtomicU64::new(10));
        let conflicts = Arc::new(crate::sync::atomic::AtomicU64::new(0));
        let barrier = Arc::new(std::sync::Barrier::new(workers));

        let mut handles = Vec::with_capacity(workers);
        for w in 0..workers {
            let db = Arc::clone(&db);
            let rev_counter = Arc::clone(&rev_counter);
            let conflicts = Arc::clone(&conflicts);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let conn = db
                    .connect(ConnectOpts::new().with_versioned_storage())
                    .unwrap();
                conn.versioned
                    .as_ref()
                    .unwrap()
                    .isolate(super::Level::Serializable);
                let mut stmt = conn
                    .prepare(
                        "INSERT INTO events(session, id, seq, at, rev, val)
                         VALUES (?, ?, ?, ?, ?, ?)
                         ON CONFLICT (session, id) DO UPDATE SET val = excluded.val",
                    )
                    .unwrap();
                barrier.wait();
                for i in 0..rows_per_worker {
                    let rev = rev_counter.fetch_add(1, crate::sync::atomic::Ordering::Relaxed);
                    let session = format!("s{w}");
                    let id = format!("e{i}");
                    let seq = i64::try_from(i + 1).unwrap();
                    let at = 1_000_000i64 + i64::try_from(rev).unwrap();
                    let rev_i64 = i64::try_from(rev).unwrap();
                    let val = format!("v-{w}-{i}");
                    loop {
                        stmt.reset().unwrap();
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(1).unwrap(),
                            crate::Value::from_text(session.clone()),
                        )
                        .unwrap();
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(2).unwrap(),
                            crate::Value::from_text(id.clone()),
                        )
                        .unwrap();
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(3).unwrap(),
                            crate::Value::from_i64(seq),
                        )
                        .unwrap();
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(4).unwrap(),
                            crate::Value::from_i64(at),
                        )
                        .unwrap();
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(5).unwrap(),
                            crate::Value::from_i64(rev_i64),
                        )
                        .unwrap();
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(6).unwrap(),
                            crate::Value::from_text(val.clone()),
                        )
                        .unwrap();
                        match stmt.run_ignore_rows() {
                            Ok(()) => break,
                            Err(
                                LimboError::SerializationFailure | LimboError::WriteWriteConflict,
                            ) => {
                                conflicts.fetch_add(1, crate::sync::atomic::Ordering::Relaxed);
                            }
                            Err(e) => panic!("unexpected error on worker {w} row {i}: {e}"),
                        }
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let total_conflicts = conflicts.load(crate::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            total_conflicts, 0,
            "16 concurrent SSI writers on disjoint (session, id) with 3 monotonic secondary indexes must incur 0 conflicts, got {total_conflicts}"
        );

        let expected = i64::try_from(1 + workers * rows_per_worker).unwrap();
        let cnt = setup
            .prepare("SELECT count(*) FROM events")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(cnt, vec![vec![crate::Value::from_i64(expected)]]);
        let by_rev = setup
            .prepare("SELECT count(*) FROM events WHERE rev > 0")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(by_rev, vec![vec![crate::Value::from_i64(expected)]]);
        let by_seq = setup
            .prepare("SELECT count(*) FROM events WHERE session = 's3' AND seq >= 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            by_seq,
            vec![vec![crate::Value::from_i64(
                i64::try_from(rows_per_worker).unwrap()
            )]]
        );
    }

    /// AC-NS.2.1 (P0 review fix): serial UNIQUE, composite PK, DESC, NOCASE, RTRIM, multi-NULL,
    /// UPSERT in-place update, FK parent validation, and `PRAGMA integrity_check` all hold on
    /// `seek_values_unique_exact` + `seek_values_full_exact`.
    #[test]
    fn p0_w2b_unique_pk_upsert_fk_nulls_and_collations_hold() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let c = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();

        // 1. Composite PK + UPSERT + serial duplicate refusal + exact lookup.
        c.execute(
            "CREATE TABLE events (session TEXT NOT NULL, id TEXT NOT NULL, val TEXT NOT NULL, PRIMARY KEY (session, id))",
        )
        .unwrap();
        c.execute("INSERT INTO events VALUES ('s0', 'e1', 'a')")
            .unwrap();
        c.execute(
            "INSERT INTO events VALUES ('s0', 'e1', 'b') ON CONFLICT (session, id) DO UPDATE SET val = excluded.val",
        )
        .unwrap();
        assert!(
            c.execute("INSERT INTO events VALUES ('s0', 'e1', 'c')")
                .is_err(),
            "serial duplicate composite PK must fail"
        );
        let pk_rows = c
            .prepare("SELECT val FROM events WHERE session = 's0' AND id = 'e1'")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(pk_rows, vec![vec![crate::Value::from_text("b")]]);

        // 2. ASC UNIQUE + FK + UPSERT + PRAGMA integrity_check.
        c.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, u INTEGER UNIQUE)")
            .unwrap();
        for i in 1..=60 {
            c.execute(format!("INSERT INTO a VALUES ({i}, {i})"))
                .unwrap();
        }
        assert_eq!(
            c.prepare("SELECT id FROM a WHERE u = 7")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![crate::Value::from_i64(7)]]
        );
        assert!(c.execute("INSERT INTO a VALUES (100, 7)").is_err());
        c.execute("PRAGMA foreign_keys = ON").unwrap();
        c.execute("CREATE TABLE ch (id INTEGER PRIMARY KEY, p INTEGER REFERENCES a(u))")
            .unwrap();
        c.execute("INSERT INTO ch VALUES (1, 30)").unwrap();
        assert!(c.execute("INSERT INTO ch VALUES (2, 999)").is_err());
        c.execute("INSERT INTO a VALUES (500, 9) ON CONFLICT(u) DO UPDATE SET id = id")
            .unwrap();
        assert_eq!(
            c.prepare("SELECT count(*) FROM a WHERE u = 9")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![crate::Value::from_i64(1)]]
        );
        assert_eq!(
            c.prepare("PRAGMA integrity_check")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![crate::Value::from_text("ok")]]
        );

        // 3. DESC UNIQUE + numeric 7 vs 7.0 + NOCASE + RTRIM + multi-NULL equality loop.
        c.execute("CREATE TABLE d (id INTEGER PRIMARY KEY, u INTEGER)")
            .unwrap();
        c.execute("CREATE UNIQUE INDEX ud ON d(u DESC)").unwrap();
        for i in 1..=20 {
            c.execute(format!("INSERT INTO d VALUES ({i}, {i})"))
                .unwrap();
        }
        assert_eq!(
            c.prepare("SELECT id FROM d WHERE u = 7")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![crate::Value::from_i64(7)]]
        );
        assert!(c.execute("INSERT INTO d VALUES (100, 7)").is_err());
        assert!(c.execute("INSERT INTO d VALUES (101, 7.0)").is_err());

        c.execute("CREATE TABLE nc (id INTEGER PRIMARY KEY, u TEXT COLLATE NOCASE UNIQUE)")
            .unwrap();
        c.execute("INSERT INTO nc VALUES (1, 'AbC')").unwrap();
        assert!(c.execute("INSERT INTO nc VALUES (2, 'abc')").is_err());
        assert_eq!(
            c.prepare("SELECT id FROM nc WHERE u = 'abc'")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![crate::Value::from_i64(1)]]
        );

        c.execute("CREATE TABLE rt (id INTEGER PRIMARY KEY, u TEXT COLLATE RTRIM UNIQUE)")
            .unwrap();
        c.execute("INSERT INTO rt VALUES (1, 'abc')").unwrap();
        assert!(c.execute("INSERT INTO rt VALUES (2, 'abc   ')").is_err());
        assert_eq!(
            c.prepare("SELECT id FROM rt WHERE u = 'abc  '")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![crate::Value::from_i64(1)]]
        );

        c.execute("CREATE TABLE nl (id INTEGER PRIMARY KEY, u INTEGER UNIQUE)")
            .unwrap();
        for i in 1..=5 {
            c.execute(format!("INSERT INTO nl VALUES ({i}, NULL)"))
                .unwrap();
        }
        let null_ids = c
            .prepare("SELECT id FROM nl WHERE u IS NULL")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            null_ids,
            (1..=5)
                .map(|i| vec![crate::Value::from_i64(i)])
                .collect::<Vec<_>>()
        );
    }

    /// AC-NS.2.1 (P2 bulk-insert review fix): multi-row `INSERT` mixing explicit and NULL rowids
    /// must observe explicit rowids in statement order before allocating subsequent NULL rowids.
    #[test]
    fn p0_w2b_bulk_insert_observes_explicit_rowids_before_null_allocations() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let c = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();

        c.execute("CREATE TABLE q (id INTEGER PRIMARY KEY, v)")
            .unwrap();
        c.execute("INSERT INTO q VALUES (1, 'a'), (NULL, 'b')")
            .unwrap();
        assert_eq!(
            c.prepare("SELECT id FROM q ORDER BY id")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![
                vec![crate::Value::from_i64(1)],
                vec![crate::Value::from_i64(2)],
            ]
        );

        c.execute("CREATE TABLE p (id INTEGER PRIMARY KEY, v)")
            .unwrap();
        c.execute("INSERT INTO p(id, v) VALUES (1000, 1), (NULL, 2), (5, 3), (NULL, 4)")
            .unwrap();
        assert_eq!(
            c.prepare("SELECT id FROM p ORDER BY id")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![
                vec![crate::Value::from_i64(5)],
                vec![crate::Value::from_i64(1000)],
                vec![crate::Value::from_i64(1001)],
                vec![crate::Value::from_i64(1002)],
            ]
        );

        c.execute("INSERT INTO p(v) SELECT v FROM p").unwrap();
        c.execute("INSERT INTO p(id, v) SELECT id + 5000, v FROM p WHERE id < 2000")
            .unwrap();
        c.execute("INSERT INTO p(v) VALUES (9)").unwrap();
        let max_id = c
            .prepare("SELECT max(id) FROM p")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let prev_max = c
            .prepare("SELECT max(id) FROM p WHERE id < (SELECT max(id) FROM p)")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            max_id[0][0].as_int(),
            prev_max[0][0].as_int().map(|m| m + 1)
        );
    }

    /// AC-NS.2.1 (P0-W2B B1): Fekete's read-only anomaly under `Level::Serializable` (SSI) must
    /// still be refused when an older read-write transaction is open beside the read-only
    /// autocommit `SELECT`, while an uncontended read-only autocommit `SELECT` reuses its cursor
    /// and snapshot cleanly across resets.
    #[test]
    fn p0_w2b_b1_fekete_readonly_ssi_anomaly_still_caught() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let t2 = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let t3 = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        t2.execute("CREATE TABLE kv (k TEXT PRIMARY KEY, v INTEGER)")
            .unwrap();
        t2.execute("INSERT INTO kv VALUES ('x', 0), ('y', 0)")
            .unwrap();

        for conn in [&t2, &t3, &r] {
            conn.versioned
                .as_ref()
                .unwrap()
                .isolate(super::Level::Serializable);
        }

        // T2 begins at initial snapshot, reads x = 0.
        t2.execute("BEGIN").unwrap();
        let x2 = t2
            .prepare("SELECT v FROM kv WHERE k = 'x'")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(x2, vec![vec![crate::Value::from_i64(0)]]);

        // T3 begins at initial snapshot, reads y = 0, updates x = 1, and commits first.
        t3.execute("BEGIN").unwrap();
        let y3 = t3
            .prepare("SELECT v FROM kv WHERE k = 'y'")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(y3, vec![vec![crate::Value::from_i64(0)]]);
        t3.execute("UPDATE kv SET v = 1 WHERE k = 'x'").unwrap();
        t3.execute("COMMIT").unwrap();

        // Read-only autocommit R reads both x (= 1) and y (= 0) while T2 is still open.
        let mut r_stmt = r.prepare("SELECT k, v FROM kv ORDER BY k").unwrap();
        let seen = r_stmt.run_collect_rows().unwrap();
        assert_eq!(
            seen,
            vec![
                vec![crate::Value::from_text("x"), crate::Value::from_i64(1)],
                vec![crate::Value::from_text("y"), crate::Value::from_i64(0)],
            ]
        );

        // T2 now writes y = 1 and tries to commit: R -> T2 -> T3 -> R is a cycle -> MUST fail!
        t2.execute("UPDATE kv SET v = 1 WHERE k = 'y'").unwrap();
        let commit_res = t2.execute("COMMIT");
        assert!(
            matches!(commit_res, Err(LimboError::SerializationFailure)),
            "Fekete read-only SSI anomaly must abort T2 with SerializationFailure, got {commit_res:?}"
        );
        let _ = t2.execute("ROLLBACK");

        // Now with no older open txns, repeated autocommit reset+step reuses the cursor cleanly.
        for _ in 0..5 {
            r_stmt.reset().unwrap();
            let again = r_stmt.run_collect_rows().unwrap();
            assert_eq!(again, seen);
        }
    }

    /// Concurrent multi-writer K0-shaped `INSERT ... ON CONFLICT (session, id) DO UPDATE` with
    /// secondary indexes across disjoint sessions must complete with 0 serialization/conflict
    /// retries and exact table + index row counts.
    #[test]
    fn concurrent_disjoint_session_upsert_with_secondary_indexes_has_zero_retries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("k0_upsert.db");
        let io = Arc::new(crate::PlatformIO::new().unwrap());
        let db = crate::Database::open(
            io,
            path.to_str().unwrap(),
            crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
                .db_opts(crate::DatabaseOpts::new().with_without_rowid(true)),
        )
        .unwrap();
        let setup = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        setup
            .execute(
                "CREATE TABLE events (
                    session TEXT NOT NULL,
                    id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    ts INTEGER NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (session, id)
                )",
            )
            .unwrap();
        setup
            .execute("CREATE INDEX events_by_seq ON events(session, seq)")
            .unwrap();
        setup
            .execute("CREATE INDEX events_by_ts ON events(ts)")
            .unwrap();
        drop(setup);

        let writers = 8usize;
        let batches_per_writer = 8usize;
        let rows_per_batch = 16usize;
        let barrier = Arc::new(std::sync::Barrier::new(writers));
        let mut handles = Vec::with_capacity(writers);

        for w in 0..writers {
            let db = db.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                let conn = db
                    .connect(crate::ConnectOpts::new().with_versioned_storage())
                    .unwrap();
                conn.set_versioned_deferred_sync(true);
                let mut sql = String::from(
                    "INSERT INTO events(session, id, seq, ts, payload) VALUES ",
                );
                for r in 0..rows_per_batch {
                    if r > 0 {
                        sql.push(',');
                    }
                    sql.push_str("(?, ?, ?, ?, ?)");
                }
                sql.push_str(
                    " ON CONFLICT(session, id) DO UPDATE SET seq = excluded.seq, ts = excluded.ts, payload = excluded.payload",
                );
                let mut stmt = conn.prepare(&sql).unwrap();
                barrier.wait();
                for b in 0..batches_per_writer {
                    stmt.reset().unwrap();
                    let session = format!("s-{w}");
                    let mut p = 1usize;
                    for r in 0..rows_per_batch {
                        let seq = i64::try_from(b * rows_per_batch + r).unwrap();
                        let id = format!("e-{w}-{seq}");
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(p).unwrap(),
                            crate::Value::from_text(session.clone()),
                        )
                        .unwrap();
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(p + 1).unwrap(),
                            crate::Value::from_text(id),
                        )
                        .unwrap();
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(p + 2).unwrap(),
                            crate::Value::from_i64(seq),
                        )
                        .unwrap();
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(p + 3).unwrap(),
                            crate::Value::from_i64(seq * 10 + i64::try_from(w).unwrap()),
                        )
                        .unwrap();
                        stmt.bind_at(
                            std::num::NonZeroUsize::new(p + 4).unwrap(),
                            crate::Value::from_text(format!("p-{w}-{seq}")),
                        )
                        .unwrap();
                        p += 5;
                    }
                    stmt.run_ignore_rows().expect(
                        "disjoint-session ON CONFLICT batch must commit with 0 retries",
                    );
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let verify = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let storage = verify.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();
        let expected = i64::try_from(writers * batches_per_writer * rows_per_batch).unwrap();
        let cnt = verify
            .prepare("SELECT COUNT(*) FROM events")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(cnt, vec![vec![crate::Value::from_i64(expected)]]);
        let idx_cnt = verify
            .prepare("SELECT COUNT(*) FROM events WHERE seq >= 0")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(idx_cnt, vec![vec![crate::Value::from_i64(expected)]]);
    }

    /// T-T1.3.1, CLAUDE.md §3: a deterministic `Simulated` disk `SyncBarrier` failure inside the
    /// built-in group-commit `DurableFlusher` MUST wake `Statement::step_with_waker` and surface
    /// `Err` (never silently return `StepResult::Done`), and subsequent synchronous writes MUST
    /// also refuse rather than acknowledging un-durable data.
    #[test]
    fn t_t1_3_1_durable_flusher_sync_fault_propagates_through_step_with_waker() {
        use std::sync::{Condvar, Mutex as StdMutex};
        use std::task::{Wake, Waker};
        use std::time::Duration;

        #[derive(Default)]
        struct TestWaker {
            notified: StdMutex<bool>,
            cv: Condvar,
        }

        impl TestWaker {
            fn wait(&self, timeout: Duration) -> bool {
                let mut g = self.notified.lock().unwrap();
                if *g {
                    *g = false;
                    return true;
                }
                let (mut g, res) = self.cv.wait_timeout(g, timeout).unwrap();
                let woke = *g || !res.timed_out();
                *g = false;
                woke
            }
        }

        impl Wake for TestWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                let mut g = self.notified.lock().unwrap();
                *g = true;
                self.cv.notify_all();
            }
        }

        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        let storage = conn.versioned_storage().unwrap();
        let sim = storage.sim.as_ref().expect("in-memory simulated disk");

        // Inject a deterministic durability barrier fault before the next redo F_FULLFSYNC.
        sim.inject_fault_after(0, super::super::io_ring::FaultStage::SyncBarrier);

        let mut stmt = conn
            .prepare("INSERT INTO kv(id, val) VALUES (1, 'must-fail')")
            .unwrap();
        let tw = Arc::new(TestWaker::default());
        let waker = Waker::from(Arc::clone(&tw));

        let mut saw_err: Option<LimboError> = None;
        for _ in 0..8 {
            match stmt.step_with_waker(&waker) {
                Ok(crate::StepResult::IO) => {
                    assert!(
                        tw.wait(Duration::from_secs(5)),
                        "DurableFlusher failed to wake step_with_waker after injected SyncBarrier fault"
                    );
                }
                Ok(crate::StepResult::Done) => {
                    panic!(
                        "Statement::step_with_waker returned StepResult::Done despite SyncBarrier failure!"
                    );
                }
                Ok(other) => panic!("unexpected step result: {other:?}"),
                Err(e) => {
                    saw_err = Some(e);
                    break;
                }
            }
        }
        assert!(
            saw_err.is_some(),
            "expected flush error from Statement::step_with_waker"
        );

        // Subsequent synchronous write MUST also refuse (poisoned redo log).
        let sync_res = conn.execute("INSERT INTO kv(id, val) VALUES (2, 'after-poison')");
        assert!(
            sync_res.is_err(),
            "synchronous write after poisoned flush must return Err, got {sync_res:?}"
        );
    }

    /// T-T1.3.1 (rev6 v1-agy P3 #1): a `FULL` read whose snapshot cannot be made durable is
    /// refused and leaves its connection no transaction, whether it began fresh or rebegan a warm
    /// spare: do a read past another connection's unflushed `OFF` commit while the next sync
    /// barrier fails, expect `Err`, no transaction installed, and no live one kept as the spare
    /// (so no worker slot stays pinned).
    #[test]
    fn a_read_whose_snapshot_cannot_settle_leaves_no_transaction() {
        use super::{ActiveTx, SpareTxn};

        for warm in [false, true] {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let open = || {
                db.connect(ConnectOpts::new().with_versioned_storage())
                    .unwrap()
            };
            let (setup, r, off) = (open(), open(), open());
            setup
                .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY)")
                .unwrap();
            if warm {
                r.execute("INSERT INTO kv VALUES (1)").unwrap();
            }
            let storage = r.versioned_storage().unwrap();
            storage.sync_through(storage.newest()).unwrap();
            off.execute("PRAGMA synchronous = OFF").unwrap();
            off.execute("INSERT INTO kv VALUES (2)").unwrap();
            assert!(
                storage.durable_published() < off.last_versioned_commit_ts(),
                "warm={warm}: non-vacuity: the OFF commit starts unflushed"
            );
            storage
                .sim
                .as_ref()
                .expect("in-memory simulated disk")
                .inject_fault_after(0, super::super::io_ring::FaultStage::SyncBarrier);

            let mut seen = None;
            r.each_versioned(|switch| {
                let spare_was_warm =
                    matches!(switch.lock_state().spare_txn, Some(SpareTxn::Warm(_)));
                let read = switch.reading(false).map(|_| ());
                let state = switch.lock_state();
                let installed = !matches!(state.tx, ActiveTx::None);
                let spare_live = match &state.spare_txn {
                    Some(SpareTxn::Warm(shell) | SpareTxn::Empty(shell)) => shell
                        .lock()
                        .as_ref()
                        .is_some_and(|txn| !txn.can_rebegin_in_place()),
                    None => false,
                };
                seen = Some((spare_was_warm, read, installed, spare_live));
                Ok(())
            })
            .unwrap();
            let (spare_was_warm, read, installed, spare_live) =
                seen.expect("the connection's main versioned storage");
            assert_eq!(
                spare_was_warm, warm,
                "warm={warm}: non-vacuity: the begin takes the arm under test"
            );
            assert!(
                read.is_err(),
                "warm={warm}: a read whose snapshot cannot settle is refused"
            );
            assert!(
                !installed,
                "warm={warm}: the refused read leaves no transaction installed"
            );
            assert!(
                !spare_live,
                "warm={warm}: the refused read keeps no live transaction as the spare"
            );
        }
    }

    /// What `stmt` streams in `burst`: `None` when it doesn't serve the read, else whether the row
    /// was found and its values as `Debug` text.
    fn stream_in_burst(
        stmt: &mut crate::Statement,
        burst: &super::ReadBurstGuard<'_>,
    ) -> Option<(bool, Vec<String>)> {
        let mut row = Vec::new();
        let found = stmt
            .try_stream_point_fast_in_burst(burst, |_, value| {
                row.push(format!("{:?}", value.to_owned().unwrap()));
                Ok(())
            })
            .unwrap()?;
        stmt.reset().unwrap();
        Some((found, row))
    }

    /// T-T1.3.1: begin a read burst, commit a change on another connection, then read three keys
    /// in the burst. Expect every read served from the one snapshot pinned at the burst's start
    /// (the change unseen, a missing key a miss), the burst to finish clean, and a read after it
    /// to see the change.
    #[test]
    fn a_read_burst_serves_many_point_reads_from_one_pinned_snapshot() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let other = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER PRIMARY KEY, y TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'a'), (3, 'c')")
            .unwrap();
        let mut one = conn.prepare("SELECT y FROM t WHERE x = 1").unwrap();
        let mut three = conn.prepare("SELECT y FROM t WHERE x = 3").unwrap();
        let mut nine = conn.prepare("SELECT y FROM t WHERE x = 9").unwrap();
        assert_eq!(one.run_collect_rows().unwrap().len(), 1);
        one.reset().unwrap();

        let burst = conn
            .begin_read_burst()
            .unwrap()
            .expect("a clean autocommit connection begins a burst");
        other.execute("UPDATE t SET y = 'z' WHERE x = 1").unwrap();
        let text = |s: &str| format!("{:?}", crate::Value::build_text(s.to_owned()));
        assert_eq!(
            stream_in_burst(&mut one, &burst),
            Some((true, vec![text("a")]))
        );
        assert_eq!(
            stream_in_burst(&mut three, &burst),
            Some((true, vec![text("c")]))
        );
        assert_eq!(
            stream_in_burst(&mut nine, &burst),
            Some((false, Vec::new()))
        );
        assert_eq!(
            stream_in_burst(&mut one, &burst),
            Some((true, vec![text("a")]))
        );
        burst.finish().unwrap();

        assert_eq!(
            one.run_collect_rows().unwrap(),
            vec![vec![crate::Value::build_text("z")]]
        );
    }

    /// T-T1.3.1: begin a read burst, change the schema on its connection, then prepare a
    /// statement. Expect the statement compiled for the new schema refused by the burst pinned
    /// under the old one, and, the connection having committed since the burst began, one
    /// compiled before the change refused too (REV-W2-0-PREP-P1 P1 #2); a burst begun after
    /// serves the new statement.
    #[test]
    fn a_statement_compiled_after_a_schema_change_falls_back_from_the_burst() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER PRIMARY KEY, y TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
        let mut before = conn.prepare("SELECT y FROM t WHERE x = 2").unwrap();
        assert_eq!(before.run_collect_rows().unwrap().len(), 1);
        before.reset().unwrap();

        let burst = conn.begin_read_burst().unwrap().expect("a burst begins");
        let pinned = burst.schema_cookie_at_pin();
        assert_eq!(
            stream_in_burst(&mut before, &burst),
            Some((true, vec![format!("{:?}", crate::Value::build_text("b"))])),
            "non-vacuity: the burst serves before the change"
        );
        conn.execute("CREATE TABLE u (k INTEGER PRIMARY KEY)")
            .unwrap();
        let mut after = conn.prepare("SELECT y FROM t WHERE x = 2").unwrap();
        assert_eq!(stream_in_burst(&mut after, &burst), None);
        assert_eq!(stream_in_burst(&mut before, &burst), None);
        burst.finish().unwrap();

        assert_eq!(after.run_collect_rows().unwrap().len(), 1);
        after.reset().unwrap();
        let next = conn.begin_read_burst().unwrap().expect("a burst begins");
        assert_ne!(next.schema_cookie_at_pin(), pinned);
        assert_eq!(
            stream_in_burst(&mut after, &next),
            Some((true, vec![format!("{:?}", crate::Value::build_text("b"))]))
        );
        next.finish().unwrap();
    }

    /// T-T1.3.1, AC-NS.2.1: commit a row at `synchronous = OFF` on one connection, then begin a
    /// read burst at `FULL` on another. Expect the burst to read the row (never the durable
    /// snapshot that lacks it) and, while the row isn't durable, to name a commit at or past it
    /// that its answers wait on.
    #[test]
    fn an_off_write_makes_a_full_burst_read_the_latest_snapshot() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let w = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute("CREATE TABLE t (x INTEGER PRIMARY KEY)").unwrap();
        w.execute("INSERT INTO t VALUES (1)").unwrap();
        let mut two = r.prepare("SELECT x FROM t WHERE x = 2").unwrap();
        assert!(two.run_collect_rows().unwrap().is_empty());
        two.reset().unwrap();
        let st = w.versioned_storage().unwrap();
        w.execute("PRAGMA synchronous = OFF").unwrap();
        w.execute("INSERT INTO t VALUES (2)").unwrap();
        let written = st.newest();

        let burst = r.begin_read_burst().unwrap().expect("a burst begins");
        assert!(
            burst.snap_ts() >= written,
            "the burst pinned a snapshot without the OFF write"
        );
        assert_eq!(
            stream_in_burst(&mut two, &burst),
            Some((true, vec![format!("{:?}", crate::Value::from_i64(2))]))
        );
        let durable = st.durable_published();
        let dependency = burst.finish().unwrap();
        assert!(
            durable >= written || dependency.is_some_and(|ts| ts >= written),
            "an undurable OFF write was read with nothing for the answer to wait on"
        );
    }

    /// One fresh database holding `t (id, v)` with rows `(1, 'a')`, `(2, 'b')`, `(3, 'c')`, all
    /// durable, `n` versioned connections on it, and its storage.
    fn connections_on_three_durable_rows(
        n: usize,
    ) -> (Vec<Arc<crate::Connection>>, Arc<super::Storage>) {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conns: Vec<_> = (0..n)
            .map(|_| {
                db.connect(ConnectOpts::new().with_versioned_storage())
                    .unwrap()
            })
            .collect();
        conns[0]
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conns[0]
            .execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            .unwrap();
        let storage = conns[0].versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();
        (conns, storage)
    }

    fn text(s: &str) -> String {
        format!("{:?}", crate::Value::build_text(s.to_owned()))
    }

    /// AC-NS.2.1, T-T1.3.1 (CP25-FIX-1-S3, narrow D2): w commits row 2 at deferred sync, unsynced;
    /// r, READ COMMITTED at deferred sync, runs an explicit transaction as the PostgreSQL
    /// executor runs it (its snapshot renewed before each statement). Do: (a) BEGIN, an UPDATE
    /// of row 3 and an INSERT of row 4 as the first two statements, a read of both; expect none
    /// to wait on a flush. (b) An UPDATE of row 2 on its own value; expect it to build on w's
    /// version and depend on w's commit, and COMMIT on its own.
    #[test]
    fn cp25_s3_read_committed_first_write_statement_uses_durable_snapshot_when_clean() {
        let (c, storage) = connections_on_three_durable_rows(2);
        let (w, r) = (&c[0], &c[1]);
        w.set_versioned_deferred_sync(true);
        r.set_versioned_deferred_sync(true);
        r.set_isolation(super::Level::ReadCommitted);
        w.execute("UPDATE t SET v = 'w' WHERE id = 2").unwrap();
        let other = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < other,
            "non-vacuity: w's commit is unsynced"
        );
        let run = |sql: &str| {
            r.renew_snapshot().unwrap();
            r.prepare(sql).unwrap().run_collect_rows().unwrap()
        };
        let rows = |vs: &[&str]| {
            vs.iter()
                .map(|v| vec![crate::Value::build_text((*v).to_owned())])
                .collect::<Vec<_>>()
        };
        let waits =
            || r.last_dependency_ts().max(r.last_read_snapshot_ts()) > storage.durable_published();

        r.execute("BEGIN").unwrap();
        run("UPDATE t SET v = 'r' WHERE id = 3");
        assert!(!waits(), "(a) a clean first write waits on no flush");
        run("INSERT INTO t VALUES (4, 'n')");
        assert!(!waits(), "(a) a clean second write waits on no flush");
        assert_eq!(
            run("SELECT v FROM t WHERE id IN (3, 4) ORDER BY id"),
            rows(&["r", "n"])
        );
        assert!(!waits(), "(a) reading its own writes waits on no flush");
        run("UPDATE t SET v = v || '+r' WHERE id = 2");
        assert!(
            r.last_dependency_ts() >= other,
            "(b) a write that meets w's unsynced version follows it and waits for its commit"
        );
        assert_eq!(run("SELECT v FROM t WHERE id = 2"), rows(&["w+r"]));
        r.execute("COMMIT").unwrap();
        let own = r.last_versioned_commit_ts();
        assert!(
            own > other && r.last_dependency_ts() >= own,
            "(b) COMMIT's answer waits for its own commit"
        );
    }

    /// AC-NS.2.1, T-T1.3.1 (REV-CP25-FIX-1 P2, narrow D2): when statement #1 of a clean explicit
    /// `READ COMMITTED` deferred-sync transaction is a direct `INSERT` (without `open_statement`),
    /// it opens as `Opening::InTransactionWrite` at `durable_published` and waits on no peer flush.
    /// If it collides with an unsynced peer insert on the same key, it surfaces `RowTaken(None)`,
    /// calls `refused()` so `renew_snapshot()` advances past the peer, and the retry surfaces
    /// `UNIQUE` / `23505` cleanly.
    #[test]
    fn cp25_s5_read_committed_first_insert_uses_durable_snapshot_and_conflicts_to_unique() {
        let (c, storage) = connections_on_three_durable_rows(2);
        let (w, r) = (&c[0], &c[1]);
        w.set_versioned_deferred_sync(true);
        r.set_versioned_deferred_sync(true);
        r.set_isolation(super::Level::ReadCommitted);
        // Warm r's schema cookie before w's unsynced commits so direct PointInsert runs (0 insns).
        r.prepare("SELECT COUNT(*) FROM sqlite_schema")
            .unwrap()
            .run_collect_rows()
            .unwrap();

        w.execute("UPDATE t SET v = 'w' WHERE id = 2").unwrap();
        w.execute("INSERT INTO t VALUES (5, 'w5')").unwrap();
        let other = w.last_versioned_commit_ts();
        let durable = storage.durable_published();
        assert!(durable < other, "non-vacuity: w's commits are unsynced");

        // (a) Clean first-statement direct INSERT on a disjoint key opens at durable_published.
        r.execute("BEGIN").unwrap();
        let mut ins4 = r.prepare("INSERT INTO t VALUES (4, 'n')").unwrap();
        let before = ins4.metrics().insn_executed;
        ins4.run_collect_rows().unwrap();
        assert_eq!(
            ins4.metrics().insn_executed.saturating_sub(before),
            0,
            "non-vacuity: first-statement INSERT runs DirectPlan::PointInsert"
        );
        assert!(
            r.last_dependency_ts().max(r.last_read_snapshot_ts()) <= durable,
            "(a) clean first-statement direct INSERT must open at durable_published ({durable}), got dep={} snap={}",
            r.last_dependency_ts(),
            r.last_read_snapshot_ts()
        );
        r.execute("ROLLBACK").unwrap();

        // (b) Clean first-statement direct INSERT colliding with w's unsynced key 5 yields
        // RowTaken(None) -> refused() -> renew_snapshot() -> UNIQUE Constraint.
        r.execute("BEGIN").unwrap();
        let mut ins5 = r.prepare("INSERT INTO t VALUES (5, 'conflict')").unwrap();
        let before = ins5.metrics().insn_executed;
        let first_err = ins5
            .run_collect_rows()
            .expect_err("colliding with unsynced peer insert must refuse at durable snapshot");
        assert_eq!(
            ins5.metrics().insn_executed.saturating_sub(before),
            0,
            "non-vacuity: conflicting first-statement INSERT runs DirectPlan::PointInsert"
        );
        assert!(
            matches!(first_err, LimboError::RowTaken(None)),
            "(b) expected RowTaken(None) on unsynced peer collision, got {first_err:?}"
        );
        assert!(
            r.last_dependency_ts() >= other,
            "(b) refused() must record dependency on unsynced peer commit {other}, got {}",
            r.last_dependency_ts()
        );
        r.renew_snapshot().unwrap();
        let mut retry5 = r.prepare("INSERT INTO t VALUES (5, 'conflict')").unwrap();
        let retry_err = retry5
            .run_collect_rows()
            .expect_err("retry after renew_snapshot must see peer row and raise UNIQUE");
        assert!(
            matches!(retry_err, LimboError::Constraint(_)),
            "(b) expected UNIQUE Constraint after renew_snapshot, got {retry_err:?}"
        );
        r.execute("ROLLBACK").unwrap();
        assert_eq!(
            w.prepare("SELECT v FROM t WHERE id = 5")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![crate::Value::build_text("w5".to_owned())]]
        );
    }

    /// AC-NS.2.1 (REV-CP25-FIX-1 dual-probe unsealed-renewal guard): when an unsealed blind-write
    /// direct insert probes `idx_tree` (`Ok(false)`, leaving `takes_unsealed_renewal() == true`),
    /// and a concurrent peer deletes `table_tree[rowid]` while committing the same unique key in
    /// `idx_tree`, `table_tree`'s `direct_insert_probe` advances `txn.start`; the renewal guard
    /// must re-probe `idx_tree` and refuse with `UNIQUE` instead of silently overwriting the
    /// peer's index entry, while still permitting non-conflicting renewals to proceed.
    #[test]
    fn cp25_s5_direct_point_insert_dual_probe_renewal_reprobes_unique_index() {
        let storage = super::open(":memory:", true, None).unwrap();
        let sw = super::Switch::new(Arc::clone(&storage));
        let mut d = super::Descender::new();
        let cmp = || -> super::super::blink::Comparator { Box::new(|a: &[u8], b: &[u8]| a.cmp(b)) };
        let table_tree = sw.db().make_tree(&mut d, cmp()).unwrap();
        let idx_tree = sw.db().make_tree(&mut d, cmp()).unwrap();

        // Seed two rows (rowid 42 -> k=10, rowid 43 -> k=11) that peer will later delete to force
        // unsealed tombstone renewals on `table_tree`.
        let mut init = sw.db().begin().unwrap();
        for (rowid, k) in [(42i64, 10i64), (43i64, 11i64)] {
            sw.db()
                .put(
                    &mut d,
                    &mut init,
                    table_tree,
                    &super::rowid_key(rowid),
                    b"old",
                )
                .unwrap();
            sw.db()
                .put(
                    &mut d,
                    &mut init,
                    idx_tree,
                    &super::rowid_key(k),
                    &rowid.to_be_bytes(),
                )
                .unwrap();
        }
        sw.db().commit(init, &mut d, sw.db().lane(), true).unwrap();

        // Case 1: concurrent peer claims unique key k=100 AND deletes rowid=42 between probes.
        let mut txn = sw
            .db()
            .begin_with_scratch_unsealed(super::TxnScratch::new(sw.db().v.clock.budget()))
            .unwrap();
        assert!(txn.takes_unsealed_renewal());
        assert!(
            !sw.direct_insert_probe(&mut d, &mut txn, idx_tree, &super::rowid_key(100))
                .unwrap(),
            "first idx_tree probe observes k=100 absent"
        );
        assert!(
            txn.takes_unsealed_renewal(),
            "non-vacuity: non-SSI blind write still takes unsealed renewal after first probe"
        );
        let start_before = txn.start;

        let mut peer = sw.db().begin().unwrap();
        sw.db()
            .remove(&mut d, &mut peer, table_tree, &super::rowid_key(42))
            .unwrap();
        sw.db()
            .put(
                &mut d,
                &mut peer,
                table_tree,
                &super::rowid_key(50),
                b"peer",
            )
            .unwrap();
        sw.db()
            .put(
                &mut d,
                &mut peer,
                idx_tree,
                &super::rowid_key(100),
                &50i64.to_be_bytes(),
            )
            .unwrap();
        sw.db().commit(peer, &mut d, sw.db().lane(), true).unwrap();

        let step = sw.probe_explicit_rowid_after_unique(
            &mut d,
            &mut txn,
            super::ExplicitRowidTarget {
                table_tree,
                rowid: 42,
                pk_name: "rowid",
                table_name: "t",
                is_postgres: false,
            },
            Some(super::DirectInsertUniquePk {
                idx_tree,
                pk_val: 100,
                col_name: "k",
            }),
        );
        assert!(
            txn.start > start_before,
            "non-vacuity: table_tree probe must have triggered unsealed renewal"
        );
        match step {
            Some(super::SimpleWriteStep::Error {
                err: LimboError::Constraint(_),
                rollback_whole_txn: false,
            }) => {}
            Some(super::SimpleWriteStep::Error {
                err,
                rollback_whole_txn,
            }) => panic!(
                "expected UNIQUE Constraint (rollback_whole_txn=false), got err={err:?} rollback_whole_txn={rollback_whole_txn}"
            ),
            Some(super::SimpleWriteStep::Done(n, r)) => {
                panic!("expected UNIQUE Constraint after renewal re-probe, got Done({n}, {r:?})")
            }
            Some(super::SimpleWriteStep::Fallback) => {
                panic!("expected UNIQUE Constraint after renewal re-probe, got Fallback")
            }
            None => panic!("expected UNIQUE Constraint after renewal re-probe, got None"),
        }
        sw.db().abort(txn, &mut d).unwrap();
        let snap = sw.db().snapshot().unwrap();
        let idx_entry = sw
            .db()
            .get(&mut d, &snap, idx_tree, &super::rowid_key(100))
            .unwrap();
        assert_eq!(
            idx_entry.as_deref(),
            Some(50i64.to_be_bytes().as_slice()),
            "peer's unique index entry must remain intact"
        );
        sw.db().close_snapshot(snap);

        // Case 2: non-conflicting renewal (peer deletes rowid=43 without claiming k=200) succeeds.
        let mut txn2 = sw
            .db()
            .begin_with_scratch_unsealed(super::TxnScratch::new(sw.db().v.clock.budget()))
            .unwrap();
        assert!(!sw
            .direct_insert_probe(&mut d, &mut txn2, idx_tree, &super::rowid_key(200))
            .unwrap());
        let start_before2 = txn2.start;
        let mut peer2 = sw.db().begin().unwrap();
        sw.db()
            .remove(&mut d, &mut peer2, table_tree, &super::rowid_key(43))
            .unwrap();
        sw.db().commit(peer2, &mut d, sw.db().lane(), true).unwrap();

        let step2 = sw.probe_explicit_rowid_after_unique(
            &mut d,
            &mut txn2,
            super::ExplicitRowidTarget {
                table_tree,
                rowid: 43,
                pk_name: "rowid",
                table_name: "t",
                is_postgres: false,
            },
            Some(super::DirectInsertUniquePk {
                idx_tree,
                pk_val: 200,
                col_name: "k",
            }),
        );
        assert!(
            txn2.start > start_before2,
            "non-vacuity: Case 2 also exercised renewal"
        );
        assert!(
            step2.is_none(),
            "non-conflicting renewal re-probe must allow insert to proceed"
        );
        sw.db()
            .put(&mut d, &mut txn2, table_tree, &super::rowid_key(43), b"new")
            .unwrap();
        sw.db()
            .put(
                &mut d,
                &mut txn2,
                idx_tree,
                &super::rowid_key(200),
                &43i64.to_be_bytes(),
            )
            .unwrap();
        sw.db().commit(txn2, &mut d, sw.db().lane(), true).unwrap();
    }

    /// AC-NS.2.1, T-T1.3.1 (CP25-FIX-1-S3, narrow D2 leaves reads alone): w commits row 2 at
    /// deferred sync, unsynced; r, READ COMMITTED at deferred sync, BEGINs and reads row 2 through
    /// a cursor (a range, not a point plan) as its first statement. Expect what 2268a303 answers
    /// before the write opening changed: the durable value, its answer waiting on no flush.
    #[test]
    fn cp25_s3_read_committed_transaction_opened_by_a_cursor_read_keeps_its_snapshot() {
        let (c, storage) = connections_on_three_durable_rows(2);
        let (w, r) = (&c[0], &c[1]);
        w.set_versioned_deferred_sync(true);
        r.set_versioned_deferred_sync(true);
        r.set_isolation(super::Level::ReadCommitted);
        w.execute("UPDATE t SET v = 'w' WHERE id = 2").unwrap();
        let other = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < other,
            "non-vacuity: w's commit is unsynced"
        );
        r.execute("BEGIN").unwrap();
        r.renew_snapshot().unwrap();
        let got = r
            .prepare("SELECT v FROM t WHERE id >= 2 AND id <= 2")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(got, vec![vec![crate::Value::build_text("b".to_owned())]]);
        assert!(
            r.last_dependency_ts().max(r.last_read_snapshot_ts()) <= storage.durable_published(),
            "the read's answer waits on no flush"
        );
        r.execute("COMMIT").unwrap();
    }

    /// T-T1.3.1 (REV-W2-0-PREP-P1 P0 #1): commit at `OFF`, then at deferred sync, then begin a
    /// `FULL` read burst on another connection. Expect the burst to read the deferred commit and
    /// `finish` to return that newest commit, never the older `OFF` one, as what its answers wait on.
    #[test]
    fn w2_0_a_full_burst_depends_on_its_whole_snapshot_not_the_oldest_undurable_commit() {
        let (c, storage) = connections_on_three_durable_rows(2);
        let (w, r) = (&c[0], &c[1]);
        let mut three = r.prepare("SELECT v FROM t WHERE id = 3").unwrap();
        w.execute("PRAGMA synchronous = OFF").unwrap();
        w.execute("UPDATE t SET v = 'off' WHERE id = 1").unwrap();
        let off = w.last_versioned_commit_ts();
        w.set_versioned_deferred_sync(true);
        w.execute("UPDATE t SET v = 'deferred' WHERE id = 3")
            .unwrap();
        let deferred = w.last_versioned_commit_ts();
        assert!(off < deferred);

        let burst = r.begin_read_burst().unwrap().expect("a burst begins");
        assert_eq!(burst.snap_ts(), deferred);
        assert_eq!(
            stream_in_burst(&mut three, &burst),
            Some((true, vec![text("deferred")]))
        );
        assert!(
            storage.durable_published() < off,
            "non-vacuity: neither commit is durable"
        );
        assert_eq!(burst.finish().unwrap(), Some(deferred));
    }

    /// T-T1.3.1 (REV-W2-0-PREP-P1 P0 #1): at deferred sync, begin a read burst while another
    /// deferred connection's commit is unsynced, then after this connection's own deferred commit.
    /// Expect the first burst to read the durable snapshot (the other's commit unseen) and depend
    /// on nothing; the second to read its own commit and depend on its snapshot.
    #[test]
    fn w2_0_a_deferred_burst_reads_durable_until_its_own_commit_is_owed() {
        let (c, storage) = connections_on_three_durable_rows(2);
        let (w, r) = (&c[0], &c[1]);
        w.set_versioned_deferred_sync(true);
        r.set_versioned_deferred_sync(true);
        w.execute("UPDATE t SET v = 'w' WHERE id = 2").unwrap();
        let other = w.last_versioned_commit_ts();
        let mut two = r.prepare("SELECT v FROM t WHERE id = 2").unwrap();
        let mut three = r.prepare("SELECT v FROM t WHERE id = 3").unwrap();

        let clean = r.begin_read_burst().unwrap().expect("a burst begins");
        assert!(clean.snap_ts() < other);
        assert_eq!(
            stream_in_burst(&mut two, &clean),
            Some((true, vec![text("b")]))
        );
        assert!(
            storage.durable_published() < other,
            "non-vacuity: the other connection's commit is unsynced"
        );
        assert_eq!(clean.finish().unwrap(), None);

        r.execute("UPDATE t SET v = 'r' WHERE id = 3").unwrap();
        let own = r.last_versioned_commit_ts();
        let owed = r.begin_read_burst().unwrap().expect("a burst begins");
        let snap = owed.snap_ts();
        assert!(snap >= own);
        assert_eq!(
            stream_in_burst(&mut three, &owed),
            Some((true, vec![text("r")]))
        );
        assert!(
            storage.durable_published() < own,
            "non-vacuity: the connection's own commit is unsynced"
        );
        assert_eq!(owed.finish().unwrap(), Some(snap));
    }

    /// BUG-CP25-1a (`AC-NS.2.1`): an autocommit `DirectPlan::PointInsert` is a blind write. Do:
    /// `a` inserts key 10 at deferred sync, its commit left in the open epoch; `b` inserts key 11
    /// through its direct plan, then key 10. Expect `b`'s disjoint insert to seal nothing
    /// (`published` unmoved: no exclusive publish gate on the hot path), and its duplicate, whose
    /// probe meets `a`'s commit and renews into the epoch, refused `UNIQUE` with `a`'s row kept.
    #[test]
    fn cp25_1a_a_direct_insert_seals_nothing_until_its_probe_meets_a_newer_commit() {
        use std::num::NonZeroUsize;
        let (c, _storage) = connections_on_three_durable_rows(2);
        let (a, b) = (&c[0], &c[1]);
        for conn in [a, b] {
            conn.set_versioned_deferred_sync(true);
            conn.prepare("SELECT COUNT(*) FROM sqlite_schema")
                .unwrap()
                .run_collect_rows()
                .unwrap();
        }
        let mut ins_b = b.prepare("INSERT INTO t VALUES (?1, ?2)").unwrap();
        let mut insert = |k: i64, v: &str| {
            ins_b.reset().unwrap();
            ins_b
                .bind_at(NonZeroUsize::new(1).unwrap(), crate::Value::from_i64(k))
                .unwrap();
            ins_b
                .bind_at(
                    NonZeroUsize::new(2).unwrap(),
                    crate::Value::build_text(v.to_owned()),
                )
                .unwrap();
            let before = ins_b.metrics().insn_executed;
            let res = ins_b.run_collect_rows().map(|_| ());
            (ins_b.metrics().insn_executed - before, res)
        };
        a.execute("INSERT INTO t VALUES (10, 'a')").unwrap();
        let clock = &b.versioned.as_ref().unwrap().db().v.clock;
        let a_ts = a.last_versioned_commit_ts();
        let published = clock.published();
        assert!(
            published < a_ts,
            "non-vacuity: a's commit {a_ts} is in the open epoch, past {published}"
        );

        let (insns, res) = insert(11, "b");
        res.unwrap();
        assert_eq!(insns, 0, "b's insert runs its direct plan");
        assert_eq!(
            clock.published(),
            published,
            "a disjoint blind insert seals nothing"
        );

        let (insns, res) = insert(10, "b");
        assert!(
            matches!(&res, Err(LimboError::Constraint(msg)) if msg.contains("UNIQUE")),
            "the duplicate is a unique violation: {res:?}"
        );
        assert_eq!(insns, 0, "the direct plan refuses the duplicate");
        assert!(
            clock.published() >= a_ts,
            "the duplicate's probe renewed into the epoch"
        );
        let rows = b
            .prepare("SELECT id, v FROM t WHERE id >= 10 ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![
                    crate::Value::from_i64(10),
                    crate::Value::build_text("a".to_owned())
                ],
                vec![
                    crate::Value::from_i64(11),
                    crate::Value::build_text("b".to_owned())
                ],
            ]
        );
    }

    /// BUG-CP25-3b(a) (T-T1.3.1, `AC-T1.1.1`): at deferred sync a READ COMMITTED transaction's
    /// statements read durable commits while the connection has no undurable read floor, so no
    /// answer waits on a flush of another session's unacknowledged commit. Do: `w` commits row 2
    /// at deferred sync, unsynced; `r`, READ COMMITTED at deferred sync, runs BEGIN, a read of row
    /// 2, an update and a read of row 3, COMMIT; then, owing that commit, BEGIN and a read of row 2.
    /// Expect the first reads to show durable row 2 and r's own row 3 and depend on nothing past
    /// `durable_published`; COMMIT to depend on its own commit; and the read past r's owed commit
    /// to show w's row and depend on it.
    #[test]
    fn cp25_3b_deferred_read_committed_statements_read_durable_until_they_depend() {
        let (c, storage) = connections_on_three_durable_rows(2);
        let (w, r) = (&c[0], &c[1]);
        w.set_versioned_deferred_sync(true);
        r.set_versioned_deferred_sync(true);
        r.set_isolation(super::Level::ReadCommitted);
        w.execute("UPDATE t SET v = 'w' WHERE id = 2").unwrap();
        let other = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < other,
            "non-vacuity: w's commit is unsynced"
        );
        let read = |sql: &str| {
            r.renew_snapshot().unwrap();
            r.prepare(sql).unwrap().run_collect_rows().unwrap()
        };
        let one = |v: &str| vec![vec![crate::Value::build_text(v.to_owned())]];
        let waits =
            || r.last_dependency_ts().max(r.last_read_snapshot_ts()) > storage.durable_published();

        r.execute("BEGIN").unwrap();
        assert_eq!(read("SELECT v FROM t WHERE id = 2"), one("b"));
        assert!(!waits(), "a clean read waits on no flush");
        r.renew_snapshot().unwrap();
        r.execute("UPDATE t SET v = 'r' WHERE id = 3").unwrap();
        assert_eq!(read("SELECT v FROM t WHERE id = 3"), one("r"));
        assert!(
            !waits(),
            "reading its own uncommitted write waits on no flush"
        );
        r.execute("COMMIT").unwrap();
        let own = r.last_versioned_commit_ts();
        assert!(
            own > storage.durable_published() && r.last_dependency_ts() >= own,
            "COMMIT's answer waits for its own commit"
        );

        r.execute("BEGIN").unwrap();
        assert_eq!(read("SELECT v FROM t WHERE id = 2"), one("w"));
        assert!(
            r.last_dependency_ts() >= other,
            "a read past its own owed commit shows w's commit and waits for it"
        );
        r.execute("COMMIT").unwrap();
    }

    /// T-T1.3.1, AC-NS.2.1, AC-T1.1.1 (BUGBASH-DEFERRED-WIRE-FIX): deferred durable-snapshot
    /// pinning is scoped strictly to clean explicit `Level::statement_snapshots` (`READ COMMITTED`)
    /// openings and renewals. With durable value `100` and a held deferred update to `200`, clean
    /// deferred readers observe:
    /// - SQLite default autocommit scan (`level: None`): `200`, `snap == held_ts`, `dep == held_ts`;
    /// - plain `BEGIN` first scan (`level: None`): `200`, `snap == held_ts`, `dep == held_ts`;
    /// - `REPEATABLE READ` first scan: `200`, `snap == held_ts`, `dep == held_ts`;
    /// - `READ COMMITTED` autocommit scan: `200`, `snap == held_ts`, `dep == held_ts`;
    /// - clean explicit `READ COMMITTED` read-only (`InTransaction`) and first-write
    ///   (`InTransactionWrite`): `100`, `snap == durable_ts`, `dep == 0`;
    /// - an external `SyncMode::Off` commit to `300`: observed with `dep == off_ts` even by clean
    ///   explicit `READ COMMITTED`.
    #[test]
    fn deferred_durable_pin_scoped_to_statement_snapshots() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let connect = || {
            db.connect(ConnectOpts::new().with_versioned_storage())
                .unwrap()
        };
        let setup = connect();
        setup
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        setup
            .execute("INSERT INTO t (id, v) VALUES (1, 100), (2, 100)")
            .unwrap();
        let storage = setup.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();
        let durable_ts = storage.durable_published();

        let make_reader = |level: Option<super::Level>| {
            let conn = connect();
            conn.set_versioned_deferred_sync(true);
            if let Some(lvl) = level {
                conn.set_isolation(lvl);
            }
            // Prepare while durable so schema loading does not disturb the held-commit check.
            let scan = conn
                .prepare("SELECT v FROM t WHERE id >= 1 AND id <= 1")
                .unwrap();
            assert_eq!(conn.last_dependency_ts(), 0);
            (conn, scan)
        };
        let run_scan = |stmt: &mut crate::Statement| -> i64 {
            stmt.reset().unwrap();
            let before = stmt.metrics().insn_executed;
            let rows = stmt.run_collect_rows().unwrap();
            assert!(
                stmt.metrics().insn_executed > before,
                "non-vacuity: range scan executes on VDBE"
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].len(), 1);
            match rows[0][0] {
                crate::Value::Numeric(crate::Numeric::Integer(v)) => v,
                ref other => panic!("expected integer value, got {other:?}"),
            }
        };

        let (r_auto_none, mut s_auto_none) = make_reader(None);
        let (r_begin_none, mut s_begin_none) = make_reader(None);
        let (r_rr, mut s_rr) = make_reader(Some(super::Level::RepeatableRead));
        let (r_rc_auto, mut s_rc_auto) = make_reader(Some(super::Level::ReadCommitted));
        let (r_rc_ro, mut s_rc_ro) = make_reader(Some(super::Level::ReadCommitted));
        let (r_rc_wr, mut s_rc_wr) = make_reader(Some(super::Level::ReadCommitted));
        let (r_off_none, mut s_off_none) = make_reader(None);
        let (r_off_rc, mut s_off_rc) = make_reader(Some(super::Level::ReadCommitted));

        let writer = connect();
        writer.set_versioned_deferred_sync(true);
        writer.execute("UPDATE t SET v = 200 WHERE id = 1").unwrap();
        let held_ts = writer.last_versioned_commit_ts();
        assert!(
            held_ts > durable_ts && storage.durable_published() == durable_ts,
            "non-vacuity: held deferred commit {held_ts} sits past durable {durable_ts}"
        );

        // 1. SQLite default autocommit scan (level: None).
        assert_eq!(run_scan(&mut s_auto_none), 200);
        assert_eq!(r_auto_none.last_read_snapshot_ts(), held_ts);
        assert_eq!(r_auto_none.last_dependency_ts(), held_ts);

        // 2. Plain BEGIN first scan (level: None).
        r_begin_none.execute("BEGIN").unwrap();
        assert_eq!(run_scan(&mut s_begin_none), 200);
        assert_eq!(r_begin_none.last_read_snapshot_ts(), held_ts);
        assert_eq!(r_begin_none.last_dependency_ts(), held_ts);
        r_begin_none.execute("COMMIT").unwrap();

        // 3. REPEATABLE READ first scan.
        r_rr.execute("BEGIN").unwrap();
        assert_eq!(run_scan(&mut s_rr), 200);
        assert_eq!(r_rr.last_read_snapshot_ts(), held_ts);
        assert_eq!(r_rr.last_dependency_ts(), held_ts);
        r_rr.execute("COMMIT").unwrap();

        // 4. Autocommit READ COMMITTED scan matches direct point / own_snapshot (latest).
        assert_eq!(run_scan(&mut s_rc_auto), 200);
        assert_eq!(r_rc_auto.last_read_snapshot_ts(), held_ts);
        assert_eq!(r_rc_auto.last_dependency_ts(), held_ts);

        // 5. Clean explicit READ COMMITTED read-only (Opening::InTransaction).
        r_rc_ro.execute("BEGIN").unwrap();
        r_rc_ro.renew_snapshot().unwrap();
        assert_eq!(run_scan(&mut s_rc_ro), 100);
        assert_eq!(r_rc_ro.last_read_snapshot_ts(), durable_ts);
        assert_eq!(r_rc_ro.last_dependency_ts(), 0);
        r_rc_ro.execute("COMMIT").unwrap();

        // 6. Clean explicit READ COMMITTED first-write (Opening::InTransactionWrite).
        r_rc_wr.execute("BEGIN").unwrap();
        r_rc_wr.renew_snapshot().unwrap();
        r_rc_wr
            .execute("UPDATE t SET v = 150 WHERE id = 2")
            .unwrap();
        assert_eq!(r_rc_wr.last_read_snapshot_ts(), durable_ts);
        assert_eq!(r_rc_wr.last_dependency_ts(), 0);
        r_rc_wr.renew_snapshot().unwrap();
        assert_eq!(run_scan(&mut s_rc_wr), 100);
        assert_eq!(r_rc_wr.last_read_snapshot_ts(), durable_ts);
        assert_eq!(r_rc_wr.last_dependency_ts(), 0);
        r_rc_wr.execute("ROLLBACK").unwrap();

        assert_eq!(
            storage.durable_published(),
            durable_ts,
            "non-vacuity: none of the deferred reads forced a flush"
        );

        // 7. External SyncMode::Off commit raises the undurable floor for all readers.
        let writer_off = connect();
        writer_off.set_sync_mode(crate::SyncMode::Off);
        writer_off
            .execute("UPDATE t SET v = 300 WHERE id = 1")
            .unwrap();
        let off_ts = writer_off.last_versioned_commit_ts();
        assert!(
            off_ts > held_ts && storage.durable_published() == durable_ts,
            "non-vacuity: OFF commit {off_ts} is still unflushed"
        );

        assert_eq!(run_scan(&mut s_off_none), 300);
        assert_eq!(r_off_none.last_read_snapshot_ts(), off_ts);
        assert_eq!(r_off_none.last_dependency_ts(), off_ts);

        r_off_rc.execute("BEGIN").unwrap();
        r_off_rc.renew_snapshot().unwrap();
        assert_eq!(run_scan(&mut s_off_rc), 300);
        assert_eq!(r_off_rc.last_read_snapshot_ts(), off_ts);
        assert_eq!(r_off_rc.last_dependency_ts(), off_ts);
        r_off_rc.execute("COMMIT").unwrap();
    }

    /// T-T1.3.1 (REV-W2-0-PREP-P1 P0 #2, Fekete et al. read-only anomaly): T3 sets x = 1 at
    /// deferred sync; R, owing a deferred commit of its own, reads x and y in an SSI read burst past
    /// `durable_published`; then T2 at `FULL` runs `BEGIN; SELECT x; UPDATE y; COMMIT`. Expect
    /// no non-serializable outcome: R never sees (x = 1, y = 0) while T2 reads x = 0 and commits.
    #[test]
    fn w2_0_a_safe_snapshot_read_past_durable_never_closes_a_fekete_cycle() {
        let (c, storage) = connections_on_three_durable_rows(3);
        let (t3, r, t2) = (&c[0], &c[1], &c[2]);
        r.set_isolation(super::Level::Serializable);
        t2.set_isolation(super::Level::Serializable);
        let mut x = r.prepare("SELECT v FROM t WHERE id = 1").unwrap();
        let mut y = r.prepare("SELECT v FROM t WHERE id = 2").unwrap();
        t3.set_versioned_deferred_sync(true);
        r.set_versioned_deferred_sync(true);
        t3.execute("UPDATE t SET v = 'x1' WHERE id = 1").unwrap();
        r.execute("UPDATE t SET v = 'r' WHERE id = 3").unwrap();

        let burst = r.begin_read_burst().unwrap().expect("a burst begins");
        let r_saw = (
            stream_in_burst(&mut x, &burst),
            stream_in_burst(&mut y, &burst),
        );
        assert!(
            burst.snap_ts() > storage.durable_published(),
            "non-vacuity: R's snapshot is past durable_published"
        );
        burst.finish().unwrap();
        assert_eq!(
            r_saw,
            (
                Some((true, vec![text("x1")])),
                Some((true, vec![text("b")]))
            ),
            "non-vacuity: R served (x = 1, y = 0) without a transaction"
        );

        t2.execute("BEGIN").unwrap();
        let t2_x = t2
            .prepare("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let committed = t2
            .execute("UPDATE t SET v = 'y1' WHERE id = 2")
            .and_then(|()| t2.execute("COMMIT"));
        let t2_saw_old_x = t2_x == vec![vec![crate::Value::build_text("a")]];
        assert!(
            !(t2_saw_old_x && committed.is_ok()),
            "T2 read x = 0 below R's snapshot and committed: {t2_x:?} {committed:?}"
        );
        assert_eq!(t2_x, vec![vec![crate::Value::build_text("x1")]]);
        committed.unwrap();
    }

    /// T-T1.3.1 (REV-W2-0-PREP-P1 P3): begin an SSI read burst and read in it, then commit a
    /// transaction with an outgoing rw-antidependency at deferred sync. Expect `finish` to refuse
    /// with a serialization failure and the refusal to depend on that undurable commit.
    #[test]
    fn w2_0_a_burst_finish_refuses_after_a_mid_burst_antidependency() {
        let (c, storage) = connections_on_three_durable_rows(3);
        let (r, a, b) = (&c[0], &c[1], &c[2]);
        r.set_isolation(super::Level::Serializable);
        a.set_isolation(super::Level::Serializable);
        let mut one = r.prepare("SELECT v FROM t WHERE id = 1").unwrap();
        let burst = r.begin_read_burst().unwrap().expect("a burst begins");
        assert_eq!(
            stream_in_burst(&mut one, &burst),
            Some((true, vec![text("a")]))
        );

        a.set_versioned_deferred_sync(true);
        a.execute("BEGIN").unwrap();
        a.prepare("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        b.execute("UPDATE t SET v = 'b1' WHERE id = 1").unwrap();
        a.execute("UPDATE t SET v = 'a2' WHERE id = 2").unwrap();
        a.execute("COMMIT").unwrap();
        let pivot = a.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < pivot,
            "non-vacuity: the antidependent commit is unsynced"
        );

        assert!(matches!(
            burst.finish(),
            Err(LimboError::SerializationFailure)
        ));
        assert!(r.last_dependency_ts() >= pivot);
    }

    /// T-T1.3.1 (REV-W2-0-PREP-R2 P1 #4): at deferred sync, read another connection's undurable
    /// deferred commit statement by statement, then begin a read burst. Expect the burst to read
    /// that commit again, never the older durable snapshot.
    #[test]
    fn w2_0_r4_a_deferred_burst_never_reads_older_than_a_read_before_it() {
        let (c, storage) = connections_on_three_durable_rows(2);
        let (w, r) = (&c[0], &c[1]);
        w.set_versioned_deferred_sync(true);
        r.set_versioned_deferred_sync(true);
        w.execute("UPDATE t SET v = 'w' WHERE id = 2").unwrap();
        let other = w.last_versioned_commit_ts();
        let mut two = r.prepare("SELECT v FROM t WHERE id = 2").unwrap();
        assert_eq!(
            two.run_collect_rows().unwrap(),
            vec![vec![crate::Value::build_text("w")]],
            "non-vacuity: the read statement by statement sees the deferred commit"
        );
        two.reset().unwrap();
        assert!(
            storage.durable_published() < other,
            "non-vacuity: the commit is unsynced"
        );

        let burst = r.begin_read_burst().unwrap().expect("a burst begins");
        assert!(burst.snap_ts() >= other);
        assert_eq!(
            stream_in_burst(&mut two, &burst),
            Some((true, vec![text("w")]))
        );
        burst.finish().unwrap();
    }

    /// T-T1.3.1 (REV-W2-0-PREP-R2 P2 #5): begin a read burst, commit a change on another
    /// connection, read it statement by statement on the burst's connection, then read the same
    /// row in the burst. Expect the burst not to serve it (the read falls back), never the older
    /// value its snapshot holds.
    #[test]
    fn w2_0_r4_a_burst_never_serves_older_than_a_read_beside_it() {
        let (c, _storage) = connections_on_three_durable_rows(2);
        let (r, w) = (&c[0], &c[1]);
        let mut fast = r.prepare("SELECT v FROM t WHERE id = 1").unwrap();
        let burst = r.begin_read_burst().unwrap().expect("a burst begins");
        w.execute("UPDATE t SET v = 'z' WHERE id = 1").unwrap();
        assert_eq!(
            r.prepare("SELECT v FROM t WHERE id = 1")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![crate::Value::build_text("z")]],
            "non-vacuity: the read beside the burst sees the newer commit"
        );
        assert_eq!(stream_in_burst(&mut fast, &burst), None);
        burst.finish().unwrap();
    }

    /// T-T1.3.1 (REV-W2-0-PREP-P1 P1 #2): begin a read burst, then change the connection's
    /// isolation, its sync mode, or commit on it. Expect the burst to serve no further read (the
    /// statement reads statement by statement), never a stale row or one past its SSI or
    /// durability checks.
    #[test]
    fn w2_0_a_burst_serves_nothing_after_its_connection_changes() {
        for change in ["isolation", "sync", "commit"] {
            let (c, _storage) = connections_on_three_durable_rows(1);
            let r = &c[0];
            r.set_isolation(super::Level::Serializable);
            if change == "sync" {
                r.execute("PRAGMA synchronous = OFF").unwrap();
            }
            let mut one = r.prepare("SELECT v FROM t WHERE id = 1").unwrap();
            let burst = r.begin_read_burst().unwrap().expect("a burst begins");
            assert_eq!(
                stream_in_burst(&mut one, &burst),
                Some((true, vec![text("a")])),
                "{change}: non-vacuity: the burst serves before the change"
            );
            match change {
                "isolation" => r.set_isolation(super::Level::ReadCommitted),
                "sync" => r.execute("PRAGMA synchronous = FULL").unwrap(),
                _ => r.execute("UPDATE t SET v = 'new' WHERE id = 1").unwrap(),
            }
            assert_eq!(stream_in_burst(&mut one, &burst), None, "{change}");
            let _ = burst.finish();
        }
    }

    /// T-T1.3.1 (REV-W2-0-PREP-P1 P3): register a waker for an unsynced deferred commit. Expect it
    /// woken until the flusher has made the commit durable, the flush epoch past where it was;
    /// then, with the next sync failing, a registration for a later commit refused with an error.
    #[test]
    fn w2_0_a_durable_waker_wakes_on_its_flush_and_reports_a_failed_one() {
        struct Wakes(std::sync::mpsc::Sender<()>);
        impl std::task::Wake for Wakes {
            fn wake(self: Arc<Self>) {
                let _ = self.0.send(());
            }
        }
        let safety = std::time::Duration::from_secs(60);
        let (c, storage) = connections_on_three_durable_rows(1);
        let w = &c[0];
        let (tx, rx) = std::sync::mpsc::channel();
        let waker = std::task::Waker::from(Arc::new(Wakes(tx)));
        w.set_versioned_deferred_sync(true);
        w.execute("UPDATE t SET v = 'w' WHERE id = 1").unwrap();
        let first = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < first,
            "non-vacuity: the deferred commit is unsynced"
        );
        let epoch_before = storage.durable_flush_epoch();
        while !storage.register_durable_waker(first, &waker).unwrap() {
            rx.recv_timeout(safety)
                .expect("the flusher wakes its waiter");
        }
        assert!(storage.durable_published() >= first);
        assert!(storage.durable_flush_epoch() > epoch_before);

        storage
            .sim
            .as_ref()
            .expect("in-memory simulated disk")
            .inject_fault_after(0, super::super::io_ring::FaultStage::SyncBarrier);
        w.execute("UPDATE t SET v = 'x' WHERE id = 1").unwrap();
        let second = w.last_versioned_commit_ts();
        let refused = loop {
            match storage.register_durable_waker(second, &waker) {
                Ok(true) => break Ok(()),
                Ok(false) => rx
                    .recv_timeout(safety)
                    .expect("the flusher wakes its waiter"),
                Err(e) => break Err(e),
            }
        };
        assert!(
            refused.is_err(),
            "a failed flush reaches its waiter: {refused:?}"
        );
        assert!(storage.durable_published() < second);
    }

    /// T-T1.3.1 (REV-W2-0-PREP-P1 P1 #2): `BEGIN`, then ask for a read burst before any statement
    /// opens the transaction. Expect none.
    #[test]
    fn w2_0_no_read_burst_begins_inside_a_transaction() {
        let (c, _storage) = connections_on_three_durable_rows(1);
        let r = &c[0];
        r.execute("BEGIN").unwrap();
        assert!(r.begin_read_burst().unwrap().is_none());
        r.execute("COMMIT").unwrap();
        let burst = r.begin_read_burst().unwrap();
        assert!(burst.is_some(), "non-vacuity: a burst begins after COMMIT");
        burst
            .map(super::ReadBurstGuard::finish)
            .transpose()
            .unwrap();
    }

    /// T-T1.3.1: register a waker for a commit already durable. Expect `Ok(true)` (nothing
    /// registered, the caller goes on at once), for the durable watermark and for timestamp 0.
    #[test]
    fn a_durable_waker_for_a_durable_commit_answers_at_once() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (x INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        let st = conn.versioned_storage().unwrap();
        st.sync_through(st.newest()).unwrap();
        let durable = st.durable_published();
        assert!(durable >= st.newest());
        let waker = std::task::Waker::noop();
        assert!(st.register_durable_waker(durable, waker).unwrap());
        assert!(st.register_durable_waker(0, waker).unwrap());
    }

    /// Two versioned connections on one fresh database holding `t (id, v)` with row `(1, 'a')`,
    /// everything durable, and its storage.
    fn two_on_one_durable_row() -> (
        Arc<crate::Connection>,
        Arc<crate::Connection>,
        Arc<super::Storage>,
    ) {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let open = || {
            db.connect(ConnectOpts::new().with_versioned_storage())
                .unwrap()
        };
        let (w, r) = (open(), open());
        w.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        w.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
        let storage = w.versioned_storage().unwrap();
        storage.sync_through(storage.newest()).unwrap();
        (w, r, storage)
    }

    /// T-T1.3.1 (W2-0): commit at `OFF`, expect the connection's dependency to be exactly that
    /// commit, so a wire layer holds its acknowledgement until the commit is durable.
    #[test]
    fn w2_0_an_undurable_commit_is_what_its_acknowledgement_depends_on() {
        let (w, _, storage) = two_on_one_durable_row();
        w.execute("PRAGMA synchronous = OFF").unwrap();
        w.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
        let commit = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < commit,
            "non-vacuity: the OFF commit is still unflushed"
        );
        assert_eq!(w.last_dependency_ts(), commit);
    }

    /// AC-T1.1.1, AC-NS.2.1: on a connection whose commits are acknowledged before they are durable
    /// (PostgreSQL's `synchronous_commit = off`), change a row, read it, fail a duplicate insert,
    /// and drop a table. Expect: its answers depend on neither the commit nor the read nor the
    /// refusal, while the storage owes the commit to later readers, a `FULL` one showing it; the
    /// flusher makes the commit durable though nobody waits for it; the drop is depended on.
    #[test]
    fn an_asynchronous_commit_is_shown_to_all_and_waited_on_by_none() {
        let (w, r, storage) = two_on_one_durable_row();
        w.execute("CREATE TABLE gone (x INTEGER)").unwrap();
        let depended = w.last_dependency_ts();
        w.set_versioned_async_commit();
        w.execute("UPDATE t SET v = 'w' WHERE id = 1").unwrap();
        let commit = w.last_versioned_commit_ts();
        assert!(commit > depended, "non-vacuity: the update committed");
        assert!(storage.current_generation().db.unflushed_external_ts() >= commit);
        let shown = |conn: &Arc<crate::Connection>| {
            conn.prepare("SELECT v FROM t WHERE id = 1")
                .unwrap()
                .run_collect_rows()
                .unwrap()
        };
        let want = vec![vec![crate::Value::build_text("w")]];
        assert_eq!(shown(&w), want);
        assert!(w.execute("INSERT INTO t VALUES (1, 'again')").is_err());
        assert_eq!(w.last_dependency_ts(), depended);
        assert_eq!(shown(&r), want, "a FULL reader is shown it");
        storage
            .current_generation()
            .db
            .subscribe_durable_advance()
            .wait_through(commit)
            .unwrap();
        w.execute("DROP TABLE gone").unwrap();
        assert_eq!(w.last_dependency_ts(), w.last_versioned_commit_ts());
    }

    /// T-T1.3.1 (W2-0): read, at `DEFERRED` and at `OFF`, a row another connection changed at
    /// `OFF`, expect the read's snapshot to hold that undurable commit and to be both the
    /// reader's last read snapshot and its dependency.
    #[test]
    fn w2_0_a_non_full_read_of_an_undurable_commit_depends_on_its_snapshot() {
        for deferred in [true, false] {
            let (w, r, storage) = two_on_one_durable_row();
            w.execute("PRAGMA synchronous = OFF").unwrap();
            w.execute("UPDATE t SET v = 'w' WHERE id = 1").unwrap();
            let undurable = w.last_versioned_commit_ts();
            if deferred {
                r.set_versioned_deferred_sync(true);
            } else {
                r.execute("PRAGMA synchronous = OFF").unwrap();
            }
            let rows = r
                .prepare("SELECT v FROM t WHERE id = 1")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(
                rows,
                vec![vec![crate::Value::build_text("w".to_string())]],
                "deferred={deferred}: the read shows the OFF commit"
            );
            assert!(
                storage.durable_published() < undurable,
                "deferred={deferred}: non-vacuity: the OFF commit is still unflushed"
            );
            let snap = r.last_read_snapshot_ts();
            assert!(snap >= undurable, "deferred={deferred}: snapshot {snap}");
            assert_eq!(r.last_dependency_ts(), snap, "deferred={deferred}");
        }
    }

    /// T-T1.3.1 (W2-0): update, in a transaction begun before it, a row another connection then
    /// changed at `OFF`, expect the refusal (a write conflict or a serialization failure) to depend
    /// on that undurable commit though the transaction's own snapshot is older.
    #[test]
    fn w2_0_a_refusal_by_an_undurable_commit_depends_on_it() {
        let (w, x, storage) = two_on_one_durable_row();
        x.execute("BEGIN").unwrap();
        x.prepare("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        w.execute("PRAGMA synchronous = OFF").unwrap();
        w.execute("UPDATE t SET v = 'w' WHERE id = 1").unwrap();
        let undurable = w.last_versioned_commit_ts();
        assert!(
            x.last_dependency_ts() < undurable,
            "non-vacuity: the transaction's snapshot is older than the commit it conflicts with"
        );
        let refused = match x.execute("UPDATE t SET v = 'x' WHERE id = 1") {
            Ok(()) => x.execute("COMMIT"),
            Err(e) => Err(e),
        };
        assert!(
            matches!(
                refused,
                Err(LimboError::SerializationFailure | LimboError::WriteWriteConflict)
            ),
            "got {refused:?}"
        );
        assert!(
            storage.durable_published() < undurable,
            "non-vacuity: the commit conflicted with is still unflushed"
        );
        assert!(
            x.last_dependency_ts() >= undurable,
            "dependency {} below the conflicting commit {undurable}",
            x.last_dependency_ts()
        );
        let _ = x.execute("ROLLBACK");
    }

    /// T-T1.3.1 (REV-W2-0-PREP-R3 P2 #2): check the table at `OFF` through [`Switch::check`]
    /// after another connection's deferred commit, then read at `FULL` on a third. Expect the check
    /// to owe what it read to `FULL` readers, so the `FULL` read shows the deferred row.
    #[test]
    fn w2_0_an_off_integrity_check_owes_what_it_read_to_full_readers() {
        let (c, storage) = connections_on_three_durable_rows(3);
        let (w, x, r) = (&c[0], &c[1], &c[2]);
        x.prepare("SELECT v FROM t WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let root = x
            .with_schema_mut(|schema| schema.get_btree_table("t").map(|t| t.root_page))
            .unwrap()
            .unwrap();
        w.set_versioned_deferred_sync(true);
        w.execute("UPDATE t SET v = 'w' WHERE id = 2").unwrap();
        let deferred = w.last_versioned_commit_ts();
        x.execute("PRAGMA synchronous = OFF").unwrap();
        let switch = x.versioned_for(crate::MAIN_DB_ID).unwrap();
        assert_eq!(switch.check(&[root], 10).unwrap(), Vec::<String>::new());
        assert!(
            storage.durable_published() < deferred,
            "non-vacuity: the deferred commit is unsynced when the FULL read begins"
        );
        let rows = r
            .prepare("SELECT v FROM t WHERE id = 2")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows, vec![vec![crate::Value::build_text("w")]]);
    }

    /// T-T1.3.1 (REV-W2-0-PREP-R3 P1 #1): open a blob handle at `FULL`, end its transaction with
    /// another statement, change its row on another connection at deferred sync, then read the
    /// handle. Expect `BlobHandleExpired` only once the commit that expired it is durable.
    #[test]
    fn w2_0_a_full_blob_handle_refused_by_an_undurable_commit_waits_for_it() {
        let (c, storage) = connections_on_three_durable_rows(2);
        let (w, r) = (&c[0], &c[1]);
        r.prepare("SELECT v FROM t WHERE id = 2")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        let mut blob = r.blob_open("t", "v", 2, false).unwrap();
        let mut buf = [0u8; 1];
        blob.read(0, &mut buf).unwrap();
        assert_eq!(&buf, b"b");
        r.prepare("SELECT v FROM t WHERE id = 3")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        w.set_versioned_deferred_sync(true);
        w.execute("UPDATE t SET v = 'w' WHERE id = 2").unwrap();
        let deferred = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < deferred,
            "non-vacuity: the commit that expires the handle is unsynced"
        );
        let expired = blob.read(0, &mut buf);
        assert!(
            matches!(expired, Err(LimboError::BlobHandleExpired)),
            "got {expired:?}"
        );
        assert!(
            storage.durable_published() >= deferred,
            "the refusal returned before the commit that expired the handle was durable"
        );
    }

    /// T-T1.3.1 (REV-W2-0-PREP-R3 P3 #1): at `FULL`, step a read to its first row and reset it
    /// while another connection's deferred commit is unsynced, then read again. Expect the clean
    /// reset to depend on nothing and the next read to take no flush.
    #[test]
    fn w2_0_a_clean_reset_of_a_full_read_depends_on_nothing() {
        let (c, storage) = connections_on_three_durable_rows(2);
        let (w, r) = (&c[0], &c[1]);
        w.set_versioned_deferred_sync(true);
        w.execute("UPDATE t SET v = 'w' WHERE id = 2").unwrap();
        let deferred = w.last_versioned_commit_ts();
        let mut all = r.prepare("SELECT v FROM t ORDER BY id").unwrap();
        loop {
            match all.step().unwrap() {
                crate::StepResult::Row => break,
                crate::StepResult::IO => all.get_pager().io.step().unwrap(),
                other => panic!("{other:?}"),
            }
        }
        all.reset().unwrap();
        let durable = storage.durable_published();
        assert!(
            durable < deferred,
            "non-vacuity: the deferred commit is unsynced"
        );
        assert!(
            r.last_dependency_ts() <= durable,
            "a clean reset depends on {} past durable {durable}",
            r.last_dependency_ts()
        );
        let rows = r
            .prepare("SELECT v FROM t WHERE id = 2")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows, vec![vec![crate::Value::build_text("b")]]);
        assert_eq!(
            storage.durable_published(),
            durable,
            "the next FULL read flushed"
        );
    }

    /// T-T1.3.1 (REV-W2-0-PREP-R3 P2 #4): in an explicit transaction on an attached database,
    /// insert a key another connection's unsynced commit holds under `UNIQUE`. Expect the
    /// statement's refusal (an ABORT, which keeps the transaction) to depend on that commit.
    #[test]
    fn w2_0_an_attached_abort_in_an_explicit_transaction_depends_on_the_commit_it_names() {
        let dir = tempfile::tempdir().unwrap();
        let main = dir.path().join("refusal_main.db");
        let aux = dir.path().join("refusal_aux.db");
        let io: Arc<dyn IO> = Arc::new(crate::PlatformIO::new().unwrap());
        let opts = crate::OpenOptions::new(Arc::new(SqliteDialect))
            .db_opts(crate::DatabaseOpts::new().with_attach(true));
        let db = Database::open(io, main.to_str().unwrap(), opts).unwrap();
        let open = || {
            let conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            conn.execute(format!("ATTACH '{}' AS aux", aux.to_str().unwrap()))
                .unwrap();
            conn
        };
        let (w, x) = (open(), open());
        w.execute("CREATE TABLE aux.u (id INTEGER PRIMARY KEY, k TEXT UNIQUE)")
            .unwrap();
        w.execute("INSERT INTO aux.u VALUES (1, 'a')").unwrap();
        let attached = |conn: &Arc<crate::Connection>| {
            conn.versioned_attached
                .read()
                .values()
                .next()
                .cloned()
                .unwrap()
        };
        w.execute("PRAGMA aux.synchronous = OFF").unwrap();
        w.execute("INSERT INTO aux.u VALUES (2, 'dup')").unwrap();
        let undurable = attached(&w).last_commit_ts();
        x.execute("PRAGMA aux.synchronous = OFF").unwrap();
        x.execute("BEGIN").unwrap();
        let refused = x.execute("INSERT INTO aux.u VALUES (3, 'dup')");
        assert!(
            matches!(refused, Err(LimboError::Constraint(_))),
            "got {refused:?}"
        );
        let switch = attached(&x);
        assert!(
            switch.db().durable_published() < undurable,
            "non-vacuity: the commit the refusal names is unsynced"
        );
        assert!(
            switch.last_dependency_ts() >= undurable,
            "dependency {} below the commit the refusal names {undurable}",
            switch.last_dependency_ts()
        );
        x.execute("ROLLBACK").unwrap();
    }

    /// Opens, on the second of three connections at `OFF` (`off`) or deferred sync, a write
    /// transaction over the first's unsynced deferred commit, settles it with `settle`, and checks
    /// what the settle owes: at `OFF`, a `FULL` read on the third shows the deferred row; at
    /// deferred sync, the second's dependency is at least the snapshot its transaction has seen.
    /// At deferred sync the write opens before the deferred commit and its snapshot is then moved
    /// past it on the clock alone (as a READ COMMITTED renewal or an EvalPlanQual follow moves it),
    /// so nothing but `settle` can raise the dependency to what it has seen (REV-W2-0-PREP-R5 P3).
    fn settles_an_open_write_over_a_deferred_commit(
        settle: impl Fn(&super::Switch) -> crate::Result<()>,
    ) {
        for off in [true, false] {
            let (c, storage) = connections_on_three_durable_rows(3);
            let (w, x, r) = (&c[0], &c[1], &c[2]);
            w.set_versioned_deferred_sync(true);
            let commit_deferred = || {
                w.execute("UPDATE t SET v = 'w' WHERE id = 2").unwrap();
                w.last_versioned_commit_ts()
            };
            let seen_by = |switch: &super::Switch| {
                switch
                    .lock_state()
                    .shared_txn()
                    .and_then(|txn| {
                        txn.lock()
                            .as_ref()
                            .map(|txn| txn.start.max(txn.max_seen_ts()))
                    })
                    .unwrap()
            };
            if off {
                x.execute("PRAGMA synchronous = OFF").unwrap();
            } else {
                x.set_versioned_deferred_sync(true);
            }
            x.execute("BEGIN").unwrap();
            x.execute("INSERT INTO t VALUES (4, 'x')").unwrap();
            let switch = x.versioned_for(crate::MAIN_DB_ID).unwrap();
            let opened = seen_by(&switch);
            let deferred = commit_deferred();
            assert!(
                opened < deferred,
                "off={off}: non-vacuity: the write opened at {opened}, before the deferred commit {deferred}"
            );
            let shared = switch.lock_state().shared_txn().cloned().unwrap();
            let mut guard = shared.lock();
            switch.db().v.clock.renew(guard.as_mut().unwrap()).unwrap();
            drop(guard);
            let seen = seen_by(&switch);
            assert!(seen >= deferred, "off={off}: the write's snapshot {seen}");
            if off {
                assert!(
                    switch.db().unflushed_external_ts() < deferred,
                    "non-vacuity: unflushed_external_ts {} already covers deferred commit {deferred}",
                    switch.db().unflushed_external_ts()
                );
            } else {
                assert!(
                    x.last_dependency_ts() < seen,
                    "non-vacuity: dependency {} already covers the snapshot shown {seen}",
                    x.last_dependency_ts()
                );
            }
            settle(&switch).unwrap();
            assert!(
                storage.durable_published() < deferred,
                "off={off}: non-vacuity: the deferred commit is unsynced"
            );
            if off {
                let rows = r
                    .prepare("SELECT v FROM t WHERE id = 2")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap();
                assert_eq!(rows, vec![vec![crate::Value::build_text("w")]]);
            } else {
                assert!(
                    x.last_dependency_ts() >= seen,
                    "dependency {} below the snapshot shown {seen}",
                    x.last_dependency_ts()
                );
            }
            x.execute("ROLLBACK").unwrap();
        }
    }

    /// T-T1.3.1 (REV-W2-0-PREP-R4 P2 #1): settle what an open write shows
    /// ([`Switch::settle_open_snapshot`]) at `OFF` and at deferred sync. Expect: at `OFF` the
    /// snapshot shown owed to `FULL` readers, at deferred sync a dependency of the connection.
    #[test]
    fn settle_open_snapshot_off_records_unflushed_external_and_deferred_records_seen() {
        settles_an_open_write_over_a_deferred_commit(super::Switch::settle_open_snapshot);
    }

    /// T-T1.3.1 (REV-W2-0-PREP-R4 P2 #2): answer an analytic read in an open write
    /// ([`Switch::reading`]) at `OFF` and at deferred sync. Expect: at `OFF` the snapshot read owed
    /// to `FULL` readers, at deferred sync a dependency of the connection.
    #[test]
    fn reading_open_txn_off_records_unflushed_external_and_deferred_tracks_seen() {
        settles_an_open_write_over_a_deferred_commit(|switch| switch.reading(false).map(drop));
    }

    /// T-T1.3.1 (REV-W2-1A P1 #1): simulate `committed_floor > visible` (an unpublished combiner
    /// commit or a failed status write leaving a phantom floor) and call [`Switch::refused`].
    /// Expect: the connection's dependency never exceeds `visible`, while an already-published
    /// undurable commit is still recorded.
    #[test]
    fn w2_1_refused_never_depends_on_an_unpublished_committed_floor() {
        let (w, r, storage) = two_on_one_durable_row();
        let switch = r.versioned_for(crate::MAIN_DB_ID).unwrap();
        let visible = switch.db().v.clock.published();
        let phantom = visible + 10;
        switch.db().v.clock.raise_committed_floor_for_test(phantom);
        assert_eq!(switch.db().v.clock.newest_committed(), phantom);
        assert_eq!(switch.db().v.clock.published(), visible);
        switch.refused();
        assert!(
            switch.last_dependency_ts() <= visible,
            "refused depended on unpublished committed_floor {}: visible is {visible}",
            switch.last_dependency_ts()
        );

        w.execute("PRAGMA synchronous = OFF").unwrap();
        w.execute("UPDATE t SET v = 'w' WHERE id = 1").unwrap();
        let undurable = w.last_versioned_commit_ts();
        assert!(
            storage.durable_published() < undurable,
            "non-vacuity: the OFF commit is still unflushed"
        );
        let published = switch.db().v.clock.published();
        assert!(published >= undurable);
        let phantom2 = published + 10;
        switch.db().v.clock.raise_committed_floor_for_test(phantom2);
        assert_eq!(switch.db().v.clock.newest_committed(), phantom2);
        switch.refused();
        assert_eq!(
            switch.last_dependency_ts(),
            published,
            "refused must record the published watermark {published}, never phantom {phantom2}"
        );
    }

    /// W3-1 (`REV-W3-1-CLAUDE` P1, `AC-NS.2.1`, `T-NS.2.6`): a concurrent `DELETE` + GC tombstone
    /// evacuation into the graveyard landing mid-batch must never cause
    /// `Statement::try_stream_point_batch_fast` (rowid route) to drop a row visible to its pinned
    /// snapshot; batch output matches the VDBE oracle in an explicit snapshot transaction.
    #[test]
    fn w3_1_batch_rowid_mid_batch_delete_gc_evacuation_matches_vdbe_oracle() {
        let io: Arc<dyn crate::io::IO> = Arc::new(crate::io::MemoryIO::new());
        let db =
            crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
        let w = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let oracle_conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        for i in 1..=200 {
            w.execute(format!("INSERT INTO t VALUES ({i}, 'v{i}')"))
                .unwrap();
        }

        // Pin VDBE oracle snapshot BEFORE the delete+GC.
        oracle_conn.execute("BEGIN").unwrap();
        let mut oracle_stmt = oracle_conn
            .prepare("SELECT id, v FROM t WHERE id = ?")
            .unwrap();
        oracle_stmt
            .bind_at(
                std::num::NonZeroUsize::new(1).unwrap(),
                crate::Value::from_i64(1),
            )
            .unwrap();
        let _ = oracle_stmt.run_collect_rows().unwrap();

        let mut stmt = r.prepare("SELECT id, v FROM t WHERE id = ?").unwrap();
        stmt.bind_at(
            std::num::NonZeroUsize::new(1).unwrap(),
            crate::Value::from_i64(1),
        )
        .unwrap();
        let _ = stmt.run_collect_rows().unwrap();
        stmt.reset().unwrap();

        let keys: Vec<i64> = (1..=200).collect();
        let mut seen = vec![None::<String>; 200];
        let mut fired = false;
        let mut collected = 0usize;
        let res = stmt
            .try_stream_point_batch_fast(&keys, |key_idx, col_idx, v| {
                if key_idx == 0 && col_idx == 0 && !fired {
                    fired = true;
                    w.execute("DELETE FROM t WHERE id = 150").unwrap();
                    let sw = w.main_versioned().unwrap();
                    let mut d = super::Descender::new();
                    collected = sw.db().collect(&mut d).unwrap();
                }
                if col_idx == 1 {
                    if let crate::ValueRef::Text(t) = v {
                        seen[key_idx] = Some(t.as_str().to_owned());
                    }
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(
            res,
            Some(200),
            "batch must see all 200 rows from its pinned snapshot (collected {collected})"
        );
        assert!(
            collected >= 1,
            "non-vacuity: GC must have evacuated the deleted tombstone"
        );

        // Compare key 150 against VDBE oracle under its pre-delete snapshot.
        oracle_conn.set_progress_handler(100_000, Some(Box::new(|| false)));
        oracle_stmt.reset().unwrap();
        oracle_stmt
            .bind_at(
                std::num::NonZeroUsize::new(1).unwrap(),
                crate::Value::from_i64(150),
            )
            .unwrap();
        let oracle_rows = oracle_stmt.run_collect_rows().unwrap();
        oracle_conn.set_progress_handler(0, None);
        oracle_conn.execute("COMMIT").unwrap();
        assert_eq!(oracle_rows.len(), 1, "VDBE oracle sees evacuated row 150");
        assert_eq!(
            seen[149].as_deref(),
            Some("v150"),
            "batch rowid lookup must see evacuated row 150 identically to VDBE oracle"
        );
    }

    /// W3-1 (`REV-W3-1-CLAUDE` P1, `AC-NS.2.1`, `T-NS.2.6`): a concurrent `DELETE` + GC tombstone
    /// evacuation into both index and table graveyards landing mid-batch must never cause
    /// `Statement::try_stream_point_batch_fast` (`UniqueIntBe8` 2-hop route) to drop a row visible
    /// to its pinned snapshot; batch output matches the VDBE oracle.
    #[test]
    fn w3_1_batch_unique_int_be8_mid_batch_delete_gc_evacuation_matches_vdbe_oracle() {
        let io: Arc<dyn crate::io::IO> = Arc::new(crate::io::MemoryIO::new());
        let db =
            crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
        let w = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let r = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let oracle_conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        w.execute(
            "CREATE TABLE a(id INTEGER PRIMARY KEY, aid INTEGER NOT NULL, abalance INTEGER) STRICT",
        )
        .unwrap();
        w.execute("CREATE UNIQUE INDEX a_aid ON a(aid)").unwrap();
        for i in 1..=200 {
            w.execute(format!(
                "INSERT INTO a VALUES ({}, {i}, {})",
                i + 1000,
                i * 10
            ))
            .unwrap();
        }

        // Pin VDBE oracle snapshot BEFORE the delete+GC.
        oracle_conn.execute("BEGIN").unwrap();
        let mut oracle_stmt = oracle_conn
            .prepare("SELECT abalance FROM a WHERE aid = ?")
            .unwrap();
        oracle_stmt
            .bind_at(
                std::num::NonZeroUsize::new(1).unwrap(),
                crate::Value::from_i64(1),
            )
            .unwrap();
        let _ = oracle_stmt.run_collect_rows().unwrap();

        let mut stmt = r.prepare("SELECT abalance FROM a WHERE aid = ?").unwrap();
        stmt.bind_at(
            std::num::NonZeroUsize::new(1).unwrap(),
            crate::Value::from_i64(1),
        )
        .unwrap();
        let _ = stmt.run_collect_rows().unwrap();
        stmt.reset().unwrap();

        let keys: Vec<i64> = (1..=200).collect();
        let mut balances = vec![None::<i64>; 200];
        let mut fired = false;
        let mut collected = 0usize;
        let res = stmt
            .try_stream_point_batch_fast(&keys, |key_idx, col_idx, v| {
                if key_idx == 0 && col_idx == 0 && !fired {
                    fired = true;
                    w.execute("DELETE FROM a WHERE aid = 150").unwrap();
                    let sw = w.main_versioned().unwrap();
                    let mut d = super::Descender::new();
                    collected = sw.db().collect(&mut d).unwrap();
                }
                if col_idx == 0 {
                    if let crate::ValueRef::Numeric(crate::Numeric::Integer(n)) = v {
                        balances[key_idx] = Some(n);
                    }
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(
            res,
            Some(200),
            "2-hop batch must see all 200 rows from its pinned snapshot (collected {collected})"
        );
        assert!(
            collected >= 1,
            "non-vacuity: GC must have evacuated the deleted index+table tombstones"
        );

        oracle_conn.set_progress_handler(100_000, Some(Box::new(|| false)));
        oracle_stmt.reset().unwrap();
        oracle_stmt
            .bind_at(
                std::num::NonZeroUsize::new(1).unwrap(),
                crate::Value::from_i64(150),
            )
            .unwrap();
        let oracle_rows = oracle_stmt.run_collect_rows().unwrap();
        oracle_conn.set_progress_handler(0, None);
        oracle_conn.execute("COMMIT").unwrap();
        assert_eq!(
            oracle_rows,
            vec![vec![crate::Value::from_i64(1500)]],
            "VDBE oracle sees evacuated aid 150"
        );
        assert_eq!(
            balances[149],
            Some(1500),
            "2-hop batch lookup must see evacuated aid 150 identically to VDBE oracle"
        );
    }

    /// W3-2-FIX-R3 (`P4`, §16.8): `Database::register_escrow_column_if` and
    /// `Switch::try_register_escrow_slot` decline atomically under `state.keys.write()` when the
    /// tree is pinned for general writes, claiming zero slots, exposing zero active rows, and
    /// leaving zero budget leaks so no third session can grab a reservation on a declined slot.
    #[test]
    fn register_escrow_column_if_declines_atomically_when_pinned() {
        let io: Arc<dyn crate::io::IO> = Arc::new(crate::io::MemoryIO::new());
        let db =
            crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INT NOT NULL)")
            .unwrap();
        conn.execute("INSERT INTO acct VALUES (1, 100)").unwrap();
        let root = conn
            .schema
            .read()
            .get_btree_table("acct")
            .unwrap()
            .root_page;
        let tree = super::tree_of(root).unwrap();
        let sw = conn.main_versioned().unwrap();
        sw.storage.ensure_escrow_enabled().unwrap();
        let budget_before = sw.db().v.budget_held();

        let key1 = super::rowid_key(1);
        let mut d = super::Descender::new();
        let res = sw
            .db()
            .register_escrow_column_if(&mut d, tree, &key1, 1, super::IntDomain::Int8, || false)
            .unwrap();
        assert_eq!(res, None, "declined allow() must return Ok(None)");
        assert!(!sw.db().v.tree_has_active_escrow(tree));
        assert!(!sw.db().v.has_escrow());
        assert_eq!(sw.db().v.budget_held(), budget_before);

        // Pin `tree` as a concurrent general writer would, then run `try_register_escrow_slot`.
        assert!(sw.pin_general_write_tree_for_txn(tree));
        let outcome = sw
            .try_register_escrow_slot(tree, 1, 1, super::IntDomain::Int8)
            .unwrap();
        assert_eq!(outcome, super::EscrowRegOutcome::Declined);
        assert!(!sw.db().v.tree_has_active_escrow(tree));
        assert!(!sw.db().v.has_escrow());
        sw.unpin_newly_pinned_write_tree(tree, true);

        // Once unpinned, registration succeeds cleanly.
        let outcome = sw
            .try_register_escrow_slot(tree, 1, 1, super::IntDomain::Int8)
            .unwrap();
        assert_eq!(outcome, super::EscrowRegOutcome::Registered);
        assert!(sw.db().v.tree_has_active_escrow(tree));
    }

    /// W3-2-FIX-R3 (`P5`, `CLAUDE.md §2–3`): deferred quiescing lives on `EscrowTree` itself
    /// (`quiesce_pending`), so every active escrowed tree up to 100% of `EscrowTable::capacity()`
    /// is retained with zero separate queue and zero silent drops, and cleared automatically when
    /// a tree quiesces or drops.
    #[test]
    fn escrow_tree_pending_quiesce_flag_bounded_by_active_trees_with_zero_drops() {
        let disk: Arc<dyn super::super::disk::Disk> =
            Arc::new(super::super::disk::Simulated::new(931, 1).unwrap());
        let cmp = || -> super::super::blink::Comparator { Box::new(|a: &[u8], b: &[u8]| a.cmp(b)) };
        let db = super::super::durable::Database::open(disk, 64, 1, cmp).unwrap();
        let mut d = super::Descender::new();
        let cap = 4usize;
        db.v.enable_escrow(cap).unwrap();

        let mut trees = Vec::new();
        for i in 0..cap {
            let tree = db.make_tree(&mut d, cmp()).unwrap();
            let mut tx = db.begin().unwrap();
            let rec = crate::types::ImmutableRecord::from_values(
                &[
                    crate::Value::from_i64(1),
                    crate::Value::from_i64(100 + i as i64),
                ],
                2,
            )
            .expect("encode test record");
            db.put(&mut d, &mut tx, tree, b"k", rec.get_payload())
                .unwrap();
            db.commit(tx, &mut d, db.lane(), true).unwrap();
            db.register_escrow_column(&mut d, tree, b"k", 1, super::IntDomain::Int8)
                .unwrap()
                .unwrap();
            trees.push(tree);
        }

        // Request deferred quiesce on ALL `cap` active trees plus an unregistered tree id.
        for &tree in &trees {
            db.v.request_escrow_tree_quiesce(tree);
            // Idempotent re-request must not double-count.
            db.v.request_escrow_tree_quiesce(tree);
        }
        db.v.request_escrow_tree_quiesce(999_999);
        assert!(db.v.has_pending_escrow_quiesces());

        let mut drained = db.v.take_pending_escrow_quiesce_trees();
        drained.sort_unstable();
        let mut expected = trees.clone();
        expected.sort_unstable();
        assert_eq!(
            drained, expected,
            "every active escrowed tree up to full capacity must drain with zero drops"
        );
        assert!(!db.v.has_pending_escrow_quiesces());

        // Marking pending then quiescing or dropping clears the pending flag automatically.
        db.v.request_escrow_tree_quiesce(trees[0]);
        assert!(db.v.has_pending_escrow_quiesces());
        assert!(db.quiesce_escrow_row(&mut d, trees[0], b"k").unwrap());
        assert!(!db.v.has_pending_escrow_quiesces());

        db.v.request_escrow_tree_quiesce(trees[1]);
        assert!(db.v.has_pending_escrow_quiesces());
        db.drop_tree(&mut d, trees[1]).unwrap();
        assert!(!db.v.has_pending_escrow_quiesces());
    }

    /// W3-2-FIX-R4 (`P3`, §16.8): when another connection quiesces an active escrow row between
    /// `escrow_registered_at` and `apply_escrow_add_on_txn`, `execute_direct_escrow_step` returns
    /// `DeltaStepResult::Fallback` (never `InvalidArgument`) and leaves the connection clean for
    /// standard VDBE execution, while genuine `InvalidArgument` errors (wrong-store `Txn`) still
    /// surface as `DeltaStepResult::Error { err: InvalidArgument(_) }`.
    #[test]
    fn execute_direct_escrow_step_maps_vanished_registration_to_fallback_and_preserves_invalid_arg()
    {
        let io: Arc<dyn crate::io::IO> = Arc::new(crate::io::MemoryIO::new());
        let db =
            crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INT NOT NULL)")
            .unwrap();
        conn.execute("INSERT INTO acct VALUES (1, 100)").unwrap();

        let stmt = conn
            .prepare("UPDATE acct SET bal = bal + 1 WHERE id = 1")
            .unwrap();
        let crate::translate::direct::DirectPlan::CommutativeDeltaUpdate(plan) = stmt
            .program
            .direct_plan
            .as_deref()
            .expect("expected CommutativeDeltaUpdate DirectPlan")
        else {
            panic!("expected CommutativeDeltaUpdate");
        };
        let root = conn
            .schema
            .read()
            .get_btree_table("acct")
            .unwrap()
            .root_page;
        let tree = super::tree_of(root).unwrap();
        let key1 = super::rowid_key(1);
        let delta = super::super::escrow_bamboo::EscrowDelta {
            delta: 1,
            min_bound: None,
            max_bound: None,
            where_min: None,
            where_max: None,
        };
        let sw = conn.main_versioned().unwrap();
        sw.storage.ensure_escrow_enabled().unwrap();

        // Register row 1, capture `reg_at`, then quiesce row 1 before `execute_direct_escrow_step`
        // runs (exact TOCTOU window between `escrow_registered_at` and `apply_escrow_add_on_txn`).
        assert_eq!(
            sw.try_register_escrow_slot(tree, 1, 1, super::IntDomain::Int8)
                .unwrap(),
            super::EscrowRegOutcome::Registered
        );
        let reg_at = sw
            .db()
            .v
            .escrow_registered_at(tree, &key1, 1)
            .expect("row 1 must be registered");
        let mut d = super::Descender::new();
        assert!(sw.db().quiesce_escrow_row(&mut d, tree, &key1).unwrap());

        // Case 1 (autocommit): returns Fallback and rolls back cleanly.
        let prep = sw
            .begin_direct_write_txn(plan.schema_cookie, super::Opening::Autocommit)
            .unwrap()
            .expect("autocommit prep");
        let step = {
            let mut guard = prep.shared.lock();
            let txn = guard.as_mut().expect("open txn");
            sw.execute_direct_escrow_step(
                txn,
                plan,
                super::DirectEscrowTarget {
                    table_tree: tree,
                    rowid: 1,
                    reg_at,
                },
                delta,
                true,
            )
        };
        assert!(
            matches!(step, super::DeltaStepResult::Fallback),
            "vanished escrow registration must map to Fallback"
        );
        sw.rollback_direct_write_for_fallback(&prep).unwrap();

        // Standard SQL execution succeeds immediately after fallback with exact balance 101.
        conn.execute("UPDATE acct SET bal = bal + 1 WHERE id = 1")
            .unwrap();
        let rows = conn
            .prepare("SELECT bal FROM acct WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows, vec![vec![crate::Value::from_i64(101)]]);

        // Case 2 (explicit transaction): vanished registration maps to Fallback and rolls back
        // statement savepoint without aborting the outer transaction.
        assert_eq!(
            sw.try_register_escrow_slot(tree, 1, 1, super::IntDomain::Int8)
                .unwrap(),
            super::EscrowRegOutcome::Registered
        );
        let reg_at2 = sw
            .db()
            .v
            .escrow_registered_at(tree, &key1, 1)
            .expect("row 1 re-registered");
        conn.execute("BEGIN").unwrap();
        let prep2 = sw
            .begin_direct_write_txn(plan.schema_cookie, super::Opening::InTransaction)
            .unwrap()
            .expect("explicit txn prep");
        assert!(sw.db().quiesce_escrow_row(&mut d, tree, &key1).unwrap());
        let step2 = {
            let mut guard = prep2.shared.lock();
            let txn = guard.as_mut().expect("explicit txn");
            sw.execute_direct_escrow_step(
                txn,
                plan,
                super::DirectEscrowTarget {
                    table_tree: tree,
                    rowid: 1,
                    reg_at: reg_at2,
                },
                delta,
                false,
            )
        };
        assert!(
            matches!(step2, super::DeltaStepResult::Fallback),
            "explicit-txn vanished registration must map to Fallback"
        );
        sw.rollback_direct_write_for_fallback(&prep2).unwrap();
        conn.execute("UPDATE acct SET bal = bal + 2 WHERE id = 1")
            .unwrap();
        conn.execute("COMMIT").unwrap();
        let rows2 = conn
            .prepare("SELECT bal FROM acct WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(rows2, vec![vec![crate::Value::from_i64(103)]]);

        // Case 3: a genuine `InvalidArgument` (transaction holding escrow reservations from a
        // different `Versioned` store) MUST NOT be swallowed as Fallback.
        let other = super::super::version::Versioned::new(64, 1, |_| {
            Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
        })
        .unwrap();
        other.enable_escrow(4).unwrap();
        other
            .register_escrow_column(0, b"other", 1, super::IntDomain::Int8, Some(10))
            .unwrap()
            .unwrap();
        let mut foreign_txn = other.clock.begin().unwrap();
        other
            .escrow_add(&mut foreign_txn, 0, b"other", 1, delta)
            .unwrap();
        let foreign_step = sw.execute_direct_escrow_step(
            &mut foreign_txn,
            plan,
            super::DirectEscrowTarget {
                table_tree: tree,
                rowid: 1,
                reg_at: 0,
            },
            delta,
            false,
        );
        assert!(
            matches!(
                foreign_step,
                super::DeltaStepResult::Error {
                    err: LimboError::InvalidArgument(_),
                    ..
                }
            ),
            "genuine InvalidArgument from cross-store txn must never be swallowed as Fallback"
        );
        other.abort(foreign_txn, &mut d).unwrap();
    }

    /// W3-2-FIX-R4 (`P5`, `no-hidden-flow-control`): `drain_pending_escrow_quiesces` re-requests
    /// deferred quiescing ONLY on `LimboError::WriteWriteConflict`, and surfaces non-WWC errors
    /// (such as `MemoryBudget`) without silently discarding or re-queuing them.
    #[test]
    fn drain_pending_escrow_quiesces_rerequests_only_wwc_and_surfaces_non_wwc() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct FailWhenArmed {
            fail: AtomicBool,
            inner: super::super::memory::Machine,
        }
        impl super::super::memory::Source for FailWhenArmed {
            fn take(&self, what: &'static str, bytes: u64) -> crate::Result<()> {
                if self.fail.load(Ordering::Acquire) {
                    return Err(LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                        what,
                        asked: bytes,
                        held: 0,
                        limit: 0,
                    })));
                }
                self.inner.take(what, bytes)
            }
            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }
            fn room(&self) -> crate::Result<u64> {
                if self.fail.load(Ordering::Acquire) {
                    return Ok(0);
                }
                self.inner.room()
            }
        }

        let source = Arc::new(FailWhenArmed {
            fail: AtomicBool::new(false),
            inner: super::super::memory::Machine::new(),
        });
        let storage = super::open(":memory:", true, Some(Arc::clone(&source) as _)).unwrap();
        let sw = super::Switch::new(Arc::clone(&storage));
        let mut d = super::Descender::new();
        let cmp = || -> super::super::blink::Comparator { Box::new(|a: &[u8], b: &[u8]| a.cmp(b)) };
        let tree = sw.db().make_tree(&mut d, cmp()).unwrap();
        let key1 = super::rowid_key(1);
        let rec = crate::types::ImmutableRecord::from_values(
            &[crate::Value::from_i64(1), crate::Value::from_i64(100)],
            2,
        )
        .unwrap();
        let mut init = sw.db().begin().unwrap();
        sw.db()
            .put(&mut d, &mut init, tree, &key1, rec.get_payload())
            .unwrap();
        sw.db().commit(init, &mut d, sw.db().lane(), true).unwrap();

        storage.ensure_escrow_enabled().unwrap();
        sw.db()
            .register_escrow_column(&mut d, tree, &key1, 1, super::IntDomain::Int8)
            .unwrap()
            .unwrap();

        let delta = super::super::escrow_bamboo::EscrowDelta {
            delta: 5,
            min_bound: None,
            max_bound: None,
            where_min: None,
            where_max: None,
        };

        // Part 1: while an open holder holds a reservation, WWC re-requests pending quiesce and
        // returns Ok(()).
        let mut holder = sw.db().begin().unwrap();
        sw.db()
            .v
            .escrow_add(&mut holder, tree, &key1, 1, delta)
            .unwrap();
        sw.db().v.request_escrow_tree_quiesce(tree);
        sw.drain_pending_escrow_quiesces().unwrap();
        assert!(
            sw.db().v.has_pending_escrow_quiesces(),
            "WWC must re-request deferred quiesce"
        );
        assert!(sw.db().v.tree_has_active_escrow(tree));

        // Once the holder commits, draining quiesces cleanly.
        sw.db()
            .commit(holder, &mut d, sw.db().lane(), true)
            .unwrap();
        sw.drain_pending_escrow_quiesces().unwrap();
        assert!(!sw.db().v.has_pending_escrow_quiesces());
        assert!(!sw.db().v.tree_has_active_escrow(tree));

        // Part 2: non-WWC (`MemoryBudget`) must propagate and NOT re-request pending quiesce.
        sw.db()
            .register_escrow_column(&mut d, tree, &key1, 1, super::IntDomain::Int8)
            .unwrap()
            .unwrap();
        let old_snap = sw.db().snapshot().unwrap();
        let mut t = sw.db().begin().unwrap();
        sw.db().v.escrow_add(&mut t, tree, &key1, 1, delta).unwrap();
        sw.db().commit(t, &mut d, sw.db().lane(), true).unwrap();

        source.fail.store(true, Ordering::Release);
        sw.db().v.request_escrow_tree_quiesce(tree);
        let err = sw.drain_pending_escrow_quiesces().unwrap_err();
        assert!(
            matches!(err, LimboError::MemoryBudget(_)),
            "non-WWC drain failure must propagate instead of being swallowed: {err:?}"
        );
        assert!(
            !sw.db().v.has_pending_escrow_quiesces(),
            "non-WWC drain failure must not silently re-request pending quiesce"
        );

        source.fail.store(false, Ordering::Release);
        sw.db().close_snapshot(old_snap);
        assert_eq!(sw.db().quiesce_escrow_tree(&mut d, tree).unwrap(), 1);
    }

    /// R2 Finding #2: `Storage::sync_schema_cookie_from_db`, `SchemaHeaderWriteGuard`, and
    /// `invalidate_schema_cookie` never regress `Storage::schema_cookie()` backward under
    /// concurrent monotonic header commits and lock-free readers.
    #[test]
    fn schema_cookie_publication_is_strictly_monotonic_under_concurrency() {
        use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
        let storage = super::open(":memory:", true, None).unwrap();
        let next_cookie = Arc::new(AtomicU32::new(1));
        let done = Arc::new(AtomicBool::new(false));
        let barrier = Arc::new(std::sync::Barrier::new(6));

        let mut handles = Vec::new();
        // 2 writers committing strictly increasing schema cookies without SchemaHeaderWriteGuard
        // while racing `sync_schema_cookie_from_db`.
        for _ in 0..2 {
            let st = Arc::clone(&storage);
            let next = Arc::clone(&next_cookie);
            let bar = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                bar.wait();
                for _ in 0..80 {
                    let c = next.fetch_add(1, Ordering::AcqRel);
                    let mut d = super::Descender::new();
                    loop {
                        let st_db = st.db();
                        let mut txn = st_db.begin().unwrap();
                        let cur = st_db.header_metadata().schema_cookie;
                        let target = cur.max(c);
                        st_db
                            .set_header_delta(&mut txn, super::HeaderDelta::schema_cookie(target))
                            .unwrap();
                        match st_db.commit(txn, &mut d, st_db.lane(), false) {
                            Ok(_) => {
                                st.sync_schema_cookie_from_db();
                                break;
                            }
                            Err(LimboError::WriteWriteConflict) => continue,
                            Err(e) => panic!("unexpected header commit error: {e:?}"),
                        }
                    }
                }
            }));
        }

        // 1 thread toggling `SchemaHeaderWriteGuard` + `invalidate_schema_cookie` concurrently.
        {
            let st = Arc::clone(&storage);
            let bar = Arc::clone(&barrier);
            let done_flag = Arc::clone(&done);
            handles.push(std::thread::spawn(move || {
                bar.wait();
                let mut i = 0u32;
                while !done_flag.load(Ordering::Acquire) {
                    if i.is_multiple_of(2) {
                        let _guard = st.begin_schema_header_write();
                        std::thread::yield_now();
                    } else {
                        st.invalidate_schema_cookie();
                    }
                    i = i.wrapping_add(1);
                }
            }));
        }

        // 1 thread hammering stale `sync_schema_cookie_from_db` + `cache_schema_cookie`.
        {
            let st = Arc::clone(&storage);
            let bar = Arc::clone(&barrier);
            let done_flag = Arc::clone(&done);
            handles.push(std::thread::spawn(move || {
                bar.wait();
                while !done_flag.load(Ordering::Acquire) {
                    st.sync_schema_cookie_from_db();
                    st.cache_schema_cookie(0, 1);
                    std::thread::yield_now();
                }
            }));
        }

        // 2 lock-free readers verifying `Storage::schema_cookie()` never moves backward.
        for _ in 0..2 {
            let st = Arc::clone(&storage);
            let bar = Arc::clone(&barrier);
            let done_flag = Arc::clone(&done);
            handles.push(std::thread::spawn(move || {
                bar.wait();
                let mut highest_seen = 0u32;
                while !done_flag.load(Ordering::Acquire) {
                    let observed = st.schema_cookie();
                    assert!(
                        observed >= highest_seen,
                        "Storage::schema_cookie regressed backward from {highest_seen} to {observed}"
                    );
                    highest_seen = observed;
                }
            }));
        }

        // Wait for the 2 committing writers first, then signal the auxiliary threads to stop.
        let mut iter = handles.into_iter();
        iter.next().unwrap().join().unwrap();
        iter.next().unwrap().join().unwrap();
        done.store(true, Ordering::Release);
        for h in iter {
            h.join().unwrap();
        }
        storage.sync_schema_cookie_from_db();
        let final_db = storage.db().schema_cookie();
        assert_eq!(storage.schema_cookie(), final_db);
        assert!(final_db > 0);
    }

    /// Regression (`AC-NS.2.1`): while [`SchemaHeaderWriteGuard`] holds an odd generation (e.g.
    /// after `CREATE INDEX` commits `HeaderDelta::schema_cookie` and `catalog.changed_at` while
    /// waiting on `DurableFlusher` before publishing the new `Schema`), `Storage::schema_cookie()`
    /// and idle `Switch::effective_schema_cookie()` must return the authoritative committed
    /// `db.schema_cookie()` rather than the pre-guard stale cookie in `schema_cookie_packed`.
    #[test]
    fn schema_cookie_reads_authoritative_db_cookie_while_header_write_guard_active() {
        let storage = super::open(":memory:", true, None).unwrap();
        let reader = super::Switch::new(Arc::clone(&storage));
        storage
            .commit_header_delta(super::HeaderDelta::schema_cookie(1))
            .unwrap();
        assert_eq!(storage.schema_cookie(), 1);
        assert_eq!(reader.effective_schema_cookie(), 1);
        assert!(storage.schema_cookie_matches(1));

        let guard = storage.begin_schema_header_write();
        assert!(!storage.schema_cookie_matches(1));
        assert_eq!(storage.cached_schema_cookie(), None);
        assert_eq!(storage.schema_cookie(), 1);

        // Simulate `main.finish(false)` committing cookie=2 while `_header_guard` is still held.
        let mut d = super::Descender::new();
        let db = storage.db();
        let mut txn = db.begin().unwrap();
        db.set_header_delta(&mut txn, super::HeaderDelta::schema_cookie(2))
            .unwrap();
        db.commit(txn, &mut d, db.lane(), false).unwrap();

        assert_eq!(storage.schema_cookie(), 2);
        assert_eq!(reader.effective_schema_cookie(), 2);
        assert!(!storage.schema_cookie_matches(1));
        assert!(!storage.schema_cookie_matches(2));
        assert_eq!(storage.cached_schema_cookie(), None);

        drop(guard);
        assert_eq!(storage.schema_cookie(), 2);
        assert_eq!(reader.effective_schema_cookie(), 2);
        assert!(storage.schema_cookie_matches(2));
        assert_eq!(storage.cached_schema_cookie(), Some(2));
    }

    /// R2 Finding #1: `db.collect()` preserves `HeaderHistory` for a pinned wait-free
    /// `ReadOnlySnapGuard` (`with_read_only_snap`) while later header updates commit.
    #[test]
    fn collect_preserves_header_history_for_pinned_read_only_snap() {
        let storage = super::open(":memory:", true, None).unwrap();
        let reader = super::Switch::new(Arc::clone(&storage));
        let mut d = super::Descender::new();

        storage
            .commit_header_delta(super::HeaderDelta::user_version(11))
            .unwrap();
        let observed_during_snap = reader
            .with_read_only_snap(|_ts| {
                assert_eq!(reader.effective_header().user_version, 11);
                storage
                    .commit_header_delta(super::HeaderDelta::user_version(22))
                    .unwrap();
                storage
                    .commit_header_delta(super::HeaderDelta::user_version(33))
                    .unwrap();
                let _ = storage.db().collect(&mut d).unwrap();
                Ok(reader.effective_header().user_version)
            })
            .unwrap();
        assert_eq!(observed_during_snap, 11);
        assert_eq!(storage.header_metadata().user_version, 33);
    }

    /// Do: pause an autocommit `try_stream_point_batch_fast` reader via `pause_next_fast_read()`
    /// right before snapshot pinning; while paused, promote `id = 1` to escrow, commit `+100_000`
    /// through escrow, and commit `id = 2 -> bal = 999`; then release the reader across
    /// `SyncMode::{Full, Deferred, Off}`.
    /// Expect: `try_stream_point_batch_fast` never returns a torn pre-escrow row (`bal = 11`)
    /// alongside post-escrow `id = 2 -> bal = 999`; it falls back (`Ok(None)`) and standard reads
    /// return `(100_011, 999)` (`AC-NS.2.1`, `T-T1.3.1`).
    #[test]
    fn batch_fast_read_falls_back_when_escrow_promotes_between_pre_pin_and_post_pin() {
        let p = |idx: usize| std::num::NonZeroUsize::new(idx).unwrap();
        let run_dml = |stmt: &mut crate::Statement| -> crate::Result<()> {
            loop {
                match stmt.step()? {
                    crate::StepResult::Done => return Ok(()),
                    crate::StepResult::Row => {}
                    crate::StepResult::IO
                    | crate::StepResult::Yield
                    | crate::StepResult::Sleep { .. } => {
                        stmt._io().step()?;
                    }
                    crate::StepResult::Interrupt => return Err(crate::LimboError::Interrupt),
                    crate::StepResult::Busy => return Err(crate::LimboError::Busy),
                }
            }
        };

        for mode in [
            super::SyncMode::Full,
            super::SyncMode::Deferred,
            super::SyncMode::Off,
            super::SyncMode::Async,
        ] {
            let io: Arc<dyn crate::io::IO> = Arc::new(crate::io::MemoryIO::new());
            let opts = crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
                .db_opts(crate::DatabaseOpts::new().with_without_rowid(true));
            let db = crate::Database::open(io, ":memory:", opts).unwrap();

            let connect = |m: super::SyncMode| {
                let conn = db
                    .connect(crate::ConnectOpts::new().with_versioned_storage())
                    .unwrap();
                match m {
                    super::SyncMode::Full => conn.set_sync_mode(crate::SyncMode::Full),
                    super::SyncMode::Deferred => conn.set_versioned_deferred_sync(true),
                    super::SyncMode::Off => conn.set_sync_mode(crate::SyncMode::Off),
                    super::SyncMode::Async => conn.set_versioned_async_commit(),
                }
                conn
            };

            let setup = connect(super::SyncMode::Full);
            setup
                .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)")
                .unwrap();
            setup
                .execute("INSERT INTO t VALUES (1, 10), (2, 0)")
                .unwrap();
            let storage = setup.versioned_storage().unwrap();

            let reader = connect(mode);
            let _ = reader
                .prepare("SELECT count(*) FROM t")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            let mut batch_stmt = reader.prepare("SELECT bal FROM t WHERE id = ?1").unwrap();

            let w1 = connect(mode);
            let w2 = connect(mode);
            for w in [&w1, &w2] {
                let _ = w
                    .prepare("SELECT bal FROM t WHERE id = 1")
                    .unwrap()
                    .run_collect_rows()
                    .unwrap();
            }

            let mut s_commit = w1.prepare("COMMIT").unwrap();
            let mut s_escrow = w2
                .prepare("UPDATE t SET bal = bal + ?1 WHERE id = ?2")
                .unwrap();
            let mut s_marker = w2.prepare("UPDATE t SET bal = ?1 WHERE id = ?2").unwrap();

            w1.execute("BEGIN").unwrap();
            {
                let mut s1 = w1
                    .prepare("UPDATE t SET bal = bal + ?1 WHERE id = ?2")
                    .unwrap();
                s1.bind_at(p(1), crate::Value::from_i64(1)).unwrap();
                s1.bind_at(p(2), crate::Value::from_i64(1)).unwrap();
                run_dml(&mut s1).unwrap();
            }
            // Collide w2 against open w1 to arm pending escrow while `tree_has_escrow` is still false.
            s_escrow.bind_at(p(1), crate::Value::from_i64(1)).unwrap();
            s_escrow.bind_at(p(2), crate::Value::from_i64(1)).unwrap();
            assert!(
                run_dml(&mut s_escrow).is_err(),
                "{mode:?}: expected write conflict to arm pending escrow promotion"
            );
            s_escrow.reset().unwrap();
            s_escrow
                .bind_at(p(1), crate::Value::from_i64(100_000))
                .unwrap();
            s_escrow.bind_at(p(2), crate::Value::from_i64(1)).unwrap();
            s_marker.bind_at(p(1), crate::Value::from_i64(999)).unwrap();
            s_marker.bind_at(p(2), crate::Value::from_i64(2)).unwrap();

            let (entered, release) = reader.main_versioned().unwrap().pause_next_fast_read();
            let (batch_res, vals) = std::thread::scope(|s| {
                s.spawn(move || {
                    entered.recv().unwrap();
                    run_dml(&mut s_commit).unwrap();
                    run_dml(&mut s_escrow).unwrap();
                    assert!(
                        storage.escrow_direct_hits() >= 1,
                        "{mode:?}: expected escrow_direct_hits >= 1"
                    );
                    run_dml(&mut s_marker).unwrap();
                    release.send(()).unwrap();
                });
                let mut seen = [-1i64; 2];
                let res = batch_stmt
                    .try_stream_point_batch_fast(&[1, 2], |key_idx, _col_idx, val| {
                        seen[key_idx] = val.as_int().expect("integer bal");
                        Ok(())
                    })
                    .unwrap();
                (res, seen)
            });

            assert_eq!(
                batch_res,
                Some(2),
                "{mode:?}: W50-1 batch fast read must serve post-escrow rows directly via AMAC overlay; got {batch_res:?} with vals={vals:?}"
            );
            assert_eq!(
                vals, [100_011, 999],
                "{mode:?}: batch fast read must observe post-escrow delta + marker with zero torn pre-escrow row"
            );

            // Standard read path after fallback observes both the escrow delta and the marker row.
            let mut verify = reader.prepare("SELECT bal FROM t WHERE id = ?1").unwrap();
            for (id, expected) in [(1i64, 100_011i64), (2i64, 999i64)] {
                verify.reset().unwrap();
                verify.bind_at(p(1), crate::Value::from_i64(id)).unwrap();
                let rows = verify.run_collect_rows().unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0][0].as_int(), Some(expected), "{mode:?}: id={id}");
            }
        }
    }

    /// W41B (AC-NS.2.1): 65 and 128 concurrent SQL sessions on `versioned` storage each commit
    /// twice. Expect: EVERY session (including #65..#128) obtains a distinct `CreditLease`, keeps
    /// a `SpareTxn::Warm` eligible for `rebegin_in_place` after commit #1, reuses that exact
    /// `CreditLease` slot in place on commit #2 (zero fallback to slow-path begin, zero silent
    /// `lease = None`), exact SQL state parity, and zero leaked budget bytes once closed.
    #[test]
    fn w41b_dynamic_credit_lease_128_sessions_reuse_in_place() {
        let _global = super::super::memory::test_global_memory_lock();
        use std::collections::HashSet;

        for session_count in [65usize, 128usize] {
            let io: Arc<dyn crate::IO> = Arc::new(crate::MemoryIO::new());
            let db =
                crate::Database::open_file(io, ":memory:", Arc::new(crate::SqliteDialect)).unwrap();
            let setup = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            setup
                .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)")
                .unwrap();
            for i in 0..session_count {
                setup
                    .execute(format!("INSERT INTO t VALUES ({i}, 10)"))
                    .unwrap();
            }
            drop(setup);

            let conns: Vec<_> = (0..session_count)
                .map(|_| {
                    db.connect(crate::ConnectOpts::new().with_versioned_storage())
                        .unwrap()
                })
                .collect();

            let mut first_slots = Vec::with_capacity(session_count);
            let mut distinct_slots = HashSet::with_capacity(session_count);

            for (i, conn) in conns.iter().enumerate() {
                conn.execute("BEGIN").unwrap();
                conn.execute(format!("UPDATE t SET bal = bal + 1 WHERE id = {i}"))
                    .unwrap();
                conn.execute("COMMIT").unwrap();

                let switch = conn.versioned_for(crate::MAIN_DB_ID).unwrap();
                let state = switch.lock_state();
                let slot_idx = match &state.spare_txn {
                    Some(super::SpareTxn::Warm(shell)) => {
                        let guard = shell.lock();
                        let txn = guard
                            .as_ref()
                            .expect("warm spare shell must hold a recycled Txn");
                        assert!(
                            txn.can_rebegin_in_place(),
                            "sessions={session_count} conn={i}: warm Txn must be eligible for rebegin_in_place"
                        );
                        txn.credit_lease_slot_index().expect(
                            "every concurrent session must hold a CreditLease (zero silent None)",
                        )
                    }
                    other => panic!(
                        "sessions={session_count} conn={i}: expected SpareTxn::Warm after commit #1, got {}",
                        match other {
                            Some(super::SpareTxn::Warm(_)) => "Warm",
                            Some(super::SpareTxn::Empty(_)) => "Empty",
                            None => "None",
                        }
                    ),
                };
                assert!(
                    distinct_slots.insert(slot_idx),
                    "sessions={session_count} conn={i}: duplicate CreditLease slot index {slot_idx}"
                );
                first_slots.push(slot_idx);
            }
            assert_eq!(distinct_slots.len(), session_count);

            // Second commit on every session must reuse its exact warm Txn & CreditLease in place.
            for (i, conn) in conns.iter().enumerate() {
                conn.execute("BEGIN").unwrap();
                conn.execute(format!("UPDATE t SET bal = bal + 2 WHERE id = {i}"))
                    .unwrap();
                conn.execute("COMMIT").unwrap();

                let switch = conn.versioned_for(crate::MAIN_DB_ID).unwrap();
                let state = switch.lock_state();
                let slot_idx = match &state.spare_txn {
                    Some(super::SpareTxn::Warm(shell)) => {
                        let guard = shell.lock();
                        let txn = guard.as_ref().expect("warm Txn after commit #2");
                        assert!(
                            txn.can_rebegin_in_place(),
                            "sessions={session_count} conn={i}: commit #2 must remain warm"
                        );
                        txn.credit_lease_slot_index()
                            .expect("commit #2 must retain its CreditLease")
                    }
                    _ => panic!(
                        "sessions={session_count} conn={i}: commit #2 lost SpareTxn::Warm in-place reuse"
                    ),
                };
                assert_eq!(
                    slot_idx, first_slots[i],
                    "sessions={session_count} conn={i}: commit #2 fell off in-place reuse onto a different lease slot"
                );
            }

            let verify = db
                .connect(crate::ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let mut stmt = verify.prepare("SELECT SUM(bal) FROM t").unwrap();
            let rows = stmt.run_collect_rows().unwrap();
            let expected = i64::try_from(session_count).unwrap() * 13;
            assert_eq!(rows, vec![vec![crate::Value::from_i64(expected)]]);
            let storage = verify.versioned_storage().unwrap();
            drop(stmt);
            drop(verify);
            drop(conns);
            // Once all sessions drop and versions are collected, zero dynamic lease bytes remain held.
            let _ = storage.db().collect(&mut super::Descender::new());
            assert_eq!(
                storage.db().v.clock.budget().held(),
                0,
                "sessions={session_count}: zero leaked budget bytes after all sessions drop"
            );
        }
    }
}
