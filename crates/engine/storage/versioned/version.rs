//! Amphora: row versions in the versioned storage (Amphora's `docs/design/engine.md`, decision 4).
//!
//! A row's newest version is its cell in the B-link tree, changed in place by its writer under the
//! leaf's exclusive latch. While a snapshot may still need an older one, the cell is flagged
//! versioned and the row's key maps, beside the pages, to a head: who wrote the cell's version (a
//! transaction while it is open, then its commit timestamp) and the versions before it, newest
//! first, each with the timestamp of the commit that wrote it (0: before any snapshot now open).
//! A removed row keeps its cell, flagged removed, until no snapshot can see the row.
//!
//! Commits take timestamps from one clock and are published in order under one short lock, so a
//! snapshot that begins at timestamp `t` sees exactly the commits at or before `t`. A reader sees,
//! for each row, the cell's version if its writer committed at or before its snapshot (or is its
//! own transaction), else the newest older version committed at or before it. A writer that finds a
//! row's newest version written by another open transaction, or committed after its own snapshot
//! began, is refused (`WriteWriteConflict`): the first writer wins. Versions no snapshot can see go:
//! the low watermark is the oldest open snapshot's timestamp ([`Clock::low_watermark`]).
//!
//! A serializable transaction reads through [`VTree::read`] and [`VTree::read_range`], which keep
//! what it read, or through the SQL cursor (`cursor.rs`), whose every move keeps the span of keys
//! it read past ([`Versioned::keep_read`]); its commit is validated by the database's
//! [`Validation`] under the publish lock, and refused with `SerializationFailure` where
//! serializability asks (decision 5, and the prototypes G8 step 1 measures against each other).
//!
//! Memory is bounded (decision 10, G8 step 2): collection keeps, of a row's older versions, only
//! those some open snapshot sees (Steam's pruning, so a long reader holds one version a row, not
//! one an update); and every version, transaction record and commit kept for validation is charged
//! to one [`Budget`], which refuses past it with a typed `MemoryBudget`. Commits are kept for
//! validation only while a transaction begun before them is open: a read-only snapshot never
//! validates. A transaction's reads past the budget are escalated to its whole tree (PostgreSQL's
//! lock escalation), a coarser record that refuses more but never less.
//!
//! A transaction rolls back to a [`Savepoint`] (SQLite's `ROLLBACK TO`; G7 step 2, `NS.2`) from
//! the same versions: a row it first changed after the savepoint gets back the version it
//! replaced, as its abort would put it back; a row it changed before the savepoint and again after
//! gets back, in place, the value its last change before the savepoint left (the transaction's own
//! changes are its redo record, so that value is in it). Its changes after the savepoint leave its
//! redo record and its rows; what it read after it stays kept for its validation, as PostgreSQL
//! keeps a subtransaction's predicate locks after its rollback (a superset refuses more, never less).
//!
//! Locks are always taken the publish lock, then the recent commits', then a page latch, then a
//! head's shard, then a transaction's state, then the open snapshots', then the budget's, so
//! readers, writers, rollbacks, cleanups, collections and validations never wait on each other in
//! a cycle.

use super::blink::{
    Cell, Change, Descender, FreshMemoryMeter, FreshPageAllocator, FreshTreeBuilder,
    FreshTreeBuilt, InlineStampHint, LeafBatchOutcome, Tree, TreeStructureStats,
};
use super::credit_lease::{CreditLease, HierarchicalBudget};
use super::epoch_slots::{
    EpochGuard, TreeSlotState, TreeTable, TxnStatus, TxnStatusTable, WorkerTable, STATUS_ABORTED,
    STATUS_OPEN, STATUS_PENDING_BIT,
};
use super::escrow_bamboo::{self, EscrowDelta, EscrowSlot, EscrowSlotId, EscrowTable, IntDomain};
use super::hdcc_caracal::{HotKeyController, HotKeySketch};
use super::memory::{self, ReclaimGuard, Source};
use super::overflow;
use super::page::{self, Flags};
use super::pool::Pool;
use super::redo::{self, LaneId, Op, OpIter, OpRef, PreparedFrame, Redo};
use super::txn_arena::{BufferedLookup, HeaderMetadata, SavepointMark, TxnArena, WriteKind};
use super::undo_slab::{
    default_segment_bytes, GraveyardIndex, PerHeadCompaction, UndoSlabBank, VersionHandle,
    RECORD_HEADER_BYTES, SEGMENT_HEADER_BYTES, UNDO_FLAG_REMOVED,
};
use crate::error::LimboError;
use crate::sync::atomic::{
    self, AtomicBool, AtomicI64, AtomicU64, AtomicU8, AtomicUsize, Ordering,
};
use crate::sync::{Arc, Mutex, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};
use crate::Result;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::cmp::Ordering as Order;
use std::collections::VecDeque;
use std::mem::size_of;
use std::num::NonZeroUsize;
use std::task::Waker;
use std::time::Instant;

/// RFC 6298 §2.3 (Jacobson/Karels) EWMA smoothing denominator (`α = 1/8`), matching `txn_arena.rs`
/// and `credit_lease.rs`.
const SCRATCH_EWMA_DENOMINATOR: u64 = 8;
/// CLRS §17.4 dynamic-table contraction high-water multiplier (`4×` learned EWMA).
const SCRATCH_HIGH_WATER_MULTIPLIER: u64 = 4;
/// CLRS §17.4 dynamic-table contraction target multiplier (`2×` learned EWMA).
const SCRATCH_TARGET_MULTIPLIER: u64 = 2;

/// Deterministic 64-bit FNV-1a key hash over `(tree, key)` for [`HotKeyController`] /
/// [`HotKeySketch`] tracking (zero allocations).
#[inline]
#[must_use]
pub fn hot_key_hash(tree: u64, key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in tree.to_le_bytes() {
        h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
    }
    for &b in key {
        h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// RFC 6298 §2.3 EWMA step (`α = 1/8`) matching `txn_arena.rs` and `credit_lease.rs`.
#[inline]
fn update_scratch_ewma(ewma: &mut u64, sample: u64) {
    if *ewma == 0 {
        *ewma = sample;
        return;
    }
    let delta = sample.abs_diff(*ewma).div_ceil(SCRATCH_EWMA_DENOMINATOR);
    *ewma = if sample >= *ewma {
        ewma.saturating_add(delta)
    } else {
        ewma.saturating_sub(delta)
    };
}

/// Bytes `v`'s backing buffer holds.
#[inline]
fn capacity_bytes<T>(v: &Vec<T>) -> u64 {
    u64::try_from(v.capacity().saturating_mul(size_of::<T>())).unwrap_or(u64::MAX)
}

/// Frees an emptied pooled buffer whose capacity passed the CLRS §17.4 high water (`4×` its
/// learned EWMA length), so the next transaction regrows it to what it uses.
#[inline]
fn contract_emptied<T>(v: &mut Vec<T>, ewma_len: u64) {
    let high = ewma_len.saturating_mul(SCRATCH_HIGH_WATER_MULTIPLIER);
    if u64::try_from(v.capacity()).unwrap_or(u64::MAX) > high {
        *v = Vec::new();
    }
}

/// The rows a transaction's [`Txn::locked`] held at most since its last finish, as an EWMA
/// sample: the high water its put-back or savepoint rollbacks recorded, or its length now.
#[inline]
fn locked_sample(used: usize, len: usize) -> u64 {
    u64::try_from(used.max(len)).unwrap_or(u64::MAX)
}

/// What a refusal to grow a transaction's [`Txn::locked`] names.
const LOCKED_ROWS: &str = "a transaction's locked rows";

/// Frees the emptied `v`, then refunds `cap_charged`, the charge for exactly its capacity.
fn free_emptied_charged<T>(v: &mut Vec<T>, cap_charged: &mut u64, payer: &mut CreditPayer<'_>) {
    drop(std::mem::take(v));
    let freed = std::mem::take(cap_charged);
    if freed > 0 {
        payer.release(freed);
    }
}

/// Ids at or above this name a transaction; below it, a commit timestamp.
const TX: u64 = 1 << 63;

/// Minimum shard count of a tree's head map; scaled by host L1D cache and core count via
/// [`head_shard_count`] so random point reads stay L1D-resident while writers stay isolated
/// (`no-shared-writes`, `no-picked-constants`).
const SHARDS: usize = 64;

/// Power-of-two head-shard count derived from host core count (`16× cores`, minimum [`SHARDS`]) so
/// concurrent writers stay collision-free across head shards while zero-head reads bypass the
/// directory completely (`HEAD_ANY_BIT == 0`).
#[inline]
fn head_shard_count() -> usize {
    let cores = crate::storage::MachineProfile::current()
        .ok()
        .map_or_else(budget_shard_count, |p| p.cores);
    cores.saturating_mul(16).next_power_of_two().max(SHARDS)
}

/// Power-of-two transaction status ring slab count derived from host L2 cache / core count
/// (`no-shared-writes`, `no-picked-constants`). Slabs allocate backing pages lazily via `OnceLock`,
/// so small databases pay only for active slabs while high-throughput multi-core writers never
/// exhaust the ring under OS preemption or `F_FULLFSYNC` bursts.
#[inline]
fn status_max_slabs() -> usize {
    let profile = crate::storage::MachineProfile::current().ok();
    let cores = profile
        .as_ref()
        .map_or_else(budget_shard_count, |p| p.cores);
    let l2_pages = profile
        .as_ref()
        .and_then(|p| p.l2_bytes)
        .map_or(0, |l2| l2.get().checked_div(page::PAGE_SIZE).unwrap_or(0));
    let min_from_cores = cores.saturating_mul(32);
    l2_pages
        .max(min_from_cores)
        .min(page::PAGE_SIZE)
        .next_power_of_two()
        .max(STATUS_MAX_SLABS)
}

/// A commit timestamp.
pub type Ts = u64;

#[inline]
fn shard_of_len(bytes: &[u8], shard_count: usize) -> usize {
    // Hash all but the trailing byte on multi-byte keys so 256-key sequential runs stay L1-hot
    // on one shard per writer thread instead of bouncing all shards across cores, while distinct
    // 256-key ranges and random keys distribute uniformly via SplitMix64 avalanche.
    let prefix = if bytes.len() >= 2 {
        bytes.get(..bytes.len().saturating_sub(1)).unwrap_or(bytes)
    } else {
        bytes
    };
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in prefix {
        h = (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    let mask = shard_count.saturating_sub(1);
    usize::try_from(h & u64::try_from(mask).unwrap_or(0)).unwrap_or(0)
}

/// Result of [`VTree::get_into_checked`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum GetIntoState {
    Found,
    Absent,
    /// Key carries a committed head newer than `snap.start` while an unsealed parallel epoch is active.
    NewerCommitted,
}

/// Read context and unsealed-epoch check option for [`VTree::get_into_checked`].
#[derive(Clone, Copy)]
pub(crate) struct GetIntoCtx<'a> {
    pub(crate) pool: &'a Pool,
    pub(crate) clock: &'a Clock,
    pub(crate) snap: &'a Snapshot,
    pub(crate) check_unsealed: bool,
}

/// What a version's writer is, resolved.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Writer {
    Committed(Ts),
    Open(u64),
    Aborted,
}

/// Status slab width derived from one database page of 8-byte `AtomicU64` status words.
const STATUS_SLAB_LEN: usize = page::PAGE_SIZE / size_of::<AtomicU64>();
/// Status slab ring count derived from one database page of 128-byte cache-line slab headers.
const STATUS_MAX_SLABS: usize = page::PAGE_SIZE / 128;

/// Buckets hashbrown's `capacity_to_buckets` (`src/raw/mod.rs`, the table behind `std`'s
/// `HashMap`) gives a table that must hold `cap` entries.
fn swiss_buckets(cap: usize) -> Option<usize> {
    match cap {
        0 => Some(0),
        1..=3 => Some(4),
        4..=7 => Some(8),
        _ => cap
            .checked_mul(8)?
            .checked_div(7)?
            .checked_next_power_of_two(),
    }
}

/// Entries a table of `buckets` holds before it grows (hashbrown's `bucket_mask_to_capacity`).
fn swiss_capacity(buckets: usize) -> usize {
    if buckets < 8 {
        buckets.saturating_sub(1)
    } else {
        buckets
            .checked_div(8)
            .map_or(0, |eighth| buckets.saturating_sub(eighth))
    }
}

/// Bytes hashbrown allocates for `buckets` `(u64, u64)` slots: the slots, one control byte each and
/// one trailing control group (`Group::WIDTH`, at most the 128-bit SSE2 group).
fn swiss_bytes(buckets: usize) -> Option<u64> {
    if buckets == 0 {
        return Some(0);
    }
    let slot = size_of::<(u64, u64)>().checked_add(1)?;
    let bytes = buckets.checked_mul(slot)?.checked_add(size_of::<u128>())?;
    u64::try_from(bytes).ok()
}

fn deque_bytes(cap: usize) -> Option<u64> {
    u64::try_from(cap.checked_mul(size_of::<(u64, u64)>())?).ok()
}

const OVERFLOW_WHAT: &str = "overflow transaction statuses";

struct OverflowInner {
    states: FxHashMap<u64, u64>,
    retired: VecDeque<(u64, u64)>,
    /// Buckets in `states`' allocation: `capacity()` reports only its free room, which tombstones
    /// left by removals lower below the allocation's.
    buckets: usize,
    /// Bytes charged to the budget: what `states` and `retired` hold, at least.
    charged: u64,
}

impl OverflowInner {
    fn held(&self) -> Result<u64> {
        swiss_bytes(self.buckets)
            .zip(deque_bytes(self.retired.capacity()))
            .and_then(|(table, deque)| table.checked_add(deque))
            .ok_or(LimboError::IntegerOverflow)
    }

    /// Brings `charged` to what the allocations hold now, giving back any surplus.
    fn settle(&mut self, budget: &HierarchicalBudget) -> Result<()> {
        let held = self.held()?;
        match self.charged.checked_sub(held) {
            Some(0) => {}
            Some(surplus) => budget.give(surplus),
            None => {
                let deficit = held
                    .checked_sub(self.charged)
                    .ok_or(LimboError::IntegerOverflow)?;
                budget.take(OVERFLOW_WHAT, deficit)?;
            }
        }
        self.charged = held;
        Ok(())
    }

    /// Makes room for one more entry in `states` and for every entry in `retired`, so neither an
    /// insert nor a later retirement allocates; the larger allocations are charged before they are
    /// made, and a refusal leaves both as they were.
    fn reserve_one(&mut self, budget: &HierarchicalBudget) -> Result<()> {
        let len = self
            .states
            .len()
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let full = swiss_capacity(self.buckets);
        let buckets = if self.states.capacity() >= len {
            self.buckets
        } else {
            full.checked_add(1)
                .and_then(|grown| swiss_buckets(len.max(grown)))
                .ok_or(LimboError::IntegerOverflow)?
        };
        let deque_cap = self.retired.capacity();
        let deque = if deque_cap >= len {
            deque_cap
        } else {
            deque_cap
                .checked_mul(2)
                .map(|doubled| doubled.max(len))
                .ok_or(LimboError::IntegerOverflow)?
        };
        let want = swiss_bytes(buckets)
            .zip(deque_bytes(deque))
            .and_then(|(table, deque)| table.checked_add(deque))
            .ok_or(LimboError::IntegerOverflow)?;
        if let Some(grow) = want.checked_sub(self.charged).filter(|&grow| grow > 0) {
            budget.take(OVERFLOW_WHAT, grow)?;
            self.charged = want;
        }
        let reserved = self.states.try_reserve(1).is_ok()
            && self
                .retired
                .try_reserve_exact(deque.saturating_sub(self.retired.len()))
                .is_ok();
        if self.states.capacity() > full {
            self.buckets =
                swiss_buckets(self.states.capacity()).ok_or(LimboError::IntegerOverflow)?;
        }
        self.settle(budget)?;
        if reserved {
            Ok(())
        } else {
            Err(LimboError::OutOfMemory)
        }
    }

    /// CLRS §17.4 contraction: once the live entries fill a quarter of an allocation or less, it
    /// shrinks to twice them (to nothing when none are left). The new allocation is charged before
    /// the copy into it; a refusal keeps the larger, already charged one.
    fn contract(&mut self, budget: &HierarchicalBudget) -> Result<()> {
        let live = self.states.len();
        let (Some(target), Some(quarter)) = (live.checked_mul(2), live.checked_mul(4)) else {
            return Err(LimboError::IntegerOverflow);
        };
        if quarter <= swiss_capacity(self.buckets) {
            let buckets = swiss_buckets(target).ok_or(LimboError::IntegerOverflow)?;
            if buckets < self.buckets && self.charge_copy(budget, swiss_bytes(buckets))? {
                self.states.shrink_to(target);
                self.buckets = buckets;
                self.settle(budget)?;
            }
        }
        let deque_cap = self.retired.capacity();
        if quarter <= deque_cap
            && target < deque_cap
            && self.charge_copy(budget, deque_bytes(target))?
        {
            self.retired.shrink_to(target);
            self.settle(budget)?;
        }
        Ok(())
    }

    /// Charges `bytes` for an allocation a shrink copies into; `false` when the budget refuses.
    fn charge_copy(&mut self, budget: &HierarchicalBudget, bytes: Option<u64>) -> Result<bool> {
        let bytes = bytes.ok_or(LimboError::IntegerOverflow)?;
        let charged = self
            .charged
            .checked_add(bytes)
            .ok_or(LimboError::IntegerOverflow)?;
        if bytes > 0 && budget.take(OVERFLOW_WHAT, bytes).is_err() {
            return Ok(false);
        }
        self.charged = charged;
        Ok(true)
    }
}

/// Cold overflow transaction status map shared by `Clock` and any [`Txn`] begun while the bounded
/// [`TxnStatusTable`] ring is full. Removed entries are retired behind `op_workers` reclamation
/// epochs so concurrent readers holding an [`EpochGuard`] never lose a status mid-resolution.
///
/// Bounded by the clock's budget (`CLAUDE.md` §2): every byte `states` and `retired` allocate is
/// charged to it before the allocation, and [`OverflowStates::insert_open`] refuses a transaction
/// the budget has no room for with its typed error. An open entry reserves its own retirement
/// slot, so ending a transaction never allocates. Drained retirements contract both allocations
/// (CLRS §17.4) and give their bytes back; an empty map holds and charges nothing.
struct OverflowStates {
    /// Exact count of entries currently resolvable in `inner.states` (live + retired awaiting
    /// epoch drain).
    count: AtomicUsize,
    /// Number of retired entries queued in `inner.retired`, letting reclaim skip the lock in O(1)
    /// when empty.
    retired_count: AtomicUsize,
    op_workers: Arc<WorkerTable>,
    budget: Arc<HierarchicalBudget>,
    inner: Mutex<OverflowInner>,
}

impl Drop for OverflowStates {
    fn drop(&mut self) {
        let mut inner = self.inner.lock();
        inner.states = FxHashMap::default();
        inner.retired = VecDeque::new();
        let charged = std::mem::take(&mut inner.charged);
        drop(inner);
        self.budget.give(charged);
    }
}

impl OverflowStates {
    fn new(op_workers: Arc<WorkerTable>, budget: Arc<HierarchicalBudget>) -> Self {
        Self {
            count: AtomicUsize::new(0),
            retired_count: AtomicUsize::new(0),
            op_workers,
            budget,
            inner: Mutex::new(OverflowInner {
                states: FxHashMap::default(),
                retired: VecDeque::new(),
                buckets: 0,
                charged: 0,
            }),
        }
    }

    /// Opens `raw`, first reusing the room of retirements every operation guard has passed.
    fn insert_open(&self, raw: u64) -> Result<()> {
        let min_active_epoch = self.op_workers.min_active_epoch();
        let mut inner = self.inner.lock();
        self.drain(&mut inner, min_active_epoch)?;
        if inner.states.contains_key(&raw) {
            return Err(LimboError::InternalError(
                "versioned storage: overflow transaction opened twice".into(),
            ));
        }
        inner.reserve_one(&self.budget)?;
        inner.states.insert(raw, STATUS_OPEN);
        self.count.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Records `word` for `raw`, which [`OverflowStates::insert_open`] opened; in place, so it
    /// never allocates.
    fn set_status(&self, raw: u64, word: u64) -> Result<()> {
        let mut inner = self.inner.lock();
        let status = inner.states.get_mut(&raw).ok_or_else(|| {
            LimboError::InternalError(
                "versioned storage: status of an overflow transaction never opened".into(),
            )
        })?;
        *status = word;
        Ok(())
    }

    fn get(&self, raw: u64) -> Option<u64> {
        if self.count.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.inner.lock().states.get(&raw).copied()
    }

    /// Retires `raw` behind an `op_workers` epoch advance after `stamp_writer` / `set_aborted` and
    /// immediately drains retired entries whose epoch every active [`EpochGuard`] has passed.
    fn retire_and_reclaim(&self, raw: u64) {
        atomic::fence(Ordering::SeqCst);
        let Ok(new_epoch) = self.op_workers.advance_epoch() else {
            return;
        };
        let retire_epoch = new_epoch.saturating_sub(1);
        {
            let mut inner = self.inner.lock();
            if !inner.states.contains_key(&raw) || inner.retired.len() >= inner.retired.capacity() {
                return;
            }
            let ordered_epoch = inner
                .retired
                .back()
                .map_or(retire_epoch, |&(last, _)| retire_epoch.max(last));
            inner.retired.push_back((ordered_epoch, raw));
            self.retired_count.fetch_add(1, Ordering::AcqRel);
        }
        self.reclaim(self.op_workers.min_active_epoch());
    }

    /// Marks an unfinalized overflow transaction aborted on premature `Txn::drop`, then
    /// epoch-retires it so concurrent readers resolve `Writer::Aborted` cleanly.
    fn abort_and_retire(&self, raw: u64) {
        if self.set_status(raw, STATUS_ABORTED).is_ok() {
            self.retire_and_reclaim(raw);
        }
    }

    /// Forgets `raw` at once: no row ever named it, so no reader can be resolving it.
    fn forget_unnamed(&self, raw: u64) {
        let mut inner = self.inner.lock();
        if inner.states.remove(&raw).is_some() {
            self.count.fetch_sub(1, Ordering::AcqRel);
            let _ = inner.contract(&self.budget);
        }
    }

    /// Removes retired entries whose retirement epoch is strictly below `min_active_epoch`.
    fn reclaim(&self, min_active_epoch: u64) {
        if self.retired_count.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut inner = self.inner.lock();
        let _ = self.drain(&mut inner, min_active_epoch);
    }

    /// Drains retired entries `min_active_epoch` has passed, then contracts what they held.
    fn drain(&self, inner: &mut OverflowInner, min_active_epoch: u64) -> Result<()> {
        let mut drained = 0usize;
        let mut removed = 0usize;
        while let Some(&(retire_epoch, raw)) = inner.retired.front() {
            if min_active_epoch <= retire_epoch {
                break;
            }
            inner.retired.pop_front();
            drained = drained.saturating_add(1);
            if inner.states.remove(&raw).is_some() {
                removed = removed.saturating_add(1);
            }
        }
        if drained > 0 {
            self.retired_count.fetch_sub(drained, Ordering::AcqRel);
        }
        if removed > 0 {
            self.count.fetch_sub(removed, Ordering::AcqRel);
        }
        if drained > 0 {
            inner.contract(&self.budget)?;
        }
        Ok(())
    }
}

/// Cache-line-isolated wrapper avoiding false sharing across 128-byte Apple Silicon L1/L2 cache
/// lines and 64-byte x86_64 adjacent-line spatial prefetcher pairs.
#[repr(align(128))]
pub(super) struct CachePadded<T>(pub(super) T);

impl<T> std::ops::Deref for CachePadded<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        &self.0
    }
}

/// The commit clock, the transactions in flight and the snapshots open.
/// Per-thread cache-line-isolated parallel epoch sequencer lane (`no-shared-writes`, `T-T1.3.1`).
#[repr(align(128))]
struct ParEpochLane {
    /// Monotonic 0-based commit sequence within the active parallel epoch.
    local_seq: AtomicU64,
    /// Highest commit timestamp stamped by this lane in the active parallel epoch (`0` when idle).
    max_ts: AtomicU64,
}

impl ParEpochLane {
    fn new() -> Self {
        Self {
            local_seq: AtomicU64::new(0),
            max_ts: AtomicU64::new(0),
        }
    }
}

/// Cache-line-padded shard holding per-tree open writer counts for [`Clock::writing_shards`].
type WritingShard = CachePadded<Mutex<FxHashMap<u64, TreeWriting>>>;

/// Cache-line-isolated commit timestamp and epoch coordinator.
pub struct Clock {
    /// Every commit at or below it is published: snapshots begin here (writer-hot).
    visible: CachePadded<AtomicU64>,
    /// Highest timestamp a serialized commit took, raised before its status reads committed and
    /// so before `visible` moves to its batch: [`Clock::newest_committed`] misses none in between.
    committed_floor: CachePadded<AtomicU64>,
    /// Highest commit timestamp known to be both published (`<= visible`) and durable on disk
    /// (reader-hot, isolated from writer-mutated `visible`).
    durable_visible: CachePadded<AtomicU64>,
    /// Highest commit timestamp observed externally without a durability barrier (returned by a
    /// `PRAGMA synchronous = OFF` commit or read). Clean `FULL` reads pin at `durable_visible`
    /// only when `unflushed_external_ts <= durable_visible` (`AC-NS.2.1`).
    unflushed_external_ts: AtomicU64,
    /// True when [`super::durable::Database`] enables durable-snapshot reads.
    durable_bounded: AtomicBool,
    /// Number of active connections in internal deferred group-commit mode (`SyncMode::Deferred`),
    /// where a dedicated flusher continuously advances `durable_visible`. Only while `> 0` (and
    /// `unflushed_external_ts <= durable_visible`) does GC cap at `durable_visible`; otherwise GC
    /// uses `visible` so non-deferred and columnar workloads reclaim immediately (`CLAUDE.md §2`).
    deferred_writers: AtomicUsize,
    /// Highest watermark already reclaimed by version/history collection (`SeqCst` Dekker-fenced
    /// against snapshot pinning so a durable snapshot below `gc_floor` always falls back cleanly
    /// to `visible`).
    gc_floor: CachePadded<AtomicU64>,
    /// Monotonic counter incremented under `publish` whenever a commit records an outgoing SSI
    /// `rw`-antidependency (`out_first.is_some()`), enabling safe-snapshot read-only autocommit
    /// validation with zero per-row read tracking (`AC-NS.2.1`).
    out_first_seq: CachePadded<AtomicU64>,
    /// Highest commit timestamp whose commit recorded `out_first.is_some()`.
    max_out_first_commit_ts: CachePadded<AtomicU64>,
    /// Cache-line-sharded publish gate (`no-shared-writes`, `AC-NS.2.1`): non-conflicting
    /// post-FWW-empty-read commits hold their thread-local shard shared and publish in parallel;
    /// read-validating, catalog/DDL, custom-log, checkpoint (`at_publish`), `follow`, and
    /// `recovered` paths hold all shards exclusive.
    publish_gate: ShardedGate,
    /// Per-thread cache-line-isolated parallel epoch lanes assigning disjoint strictly ascending
    /// timestamps (`epoch_base + 2 + (local_seq << par_lane_shift) + lane_idx`) with zero global
    /// shared cache-line writes per commit (`no-shared-writes`, `T-T1.3.1`).
    par_lanes: Box<[ParEpochLane]>,
    par_lane_shift: u32,
    /// Sealed commit timestamp right before the active parallel epoch began (read-only shared
    /// cache line throughout the epoch; updated exclusively under `publish_gate.write()`).
    epoch_base: CachePadded<AtomicU64>,
    /// Earliest `epoch_base` of a sealed or active parallel epoch whose `Op::EpochSeal` has not
    /// yet been emitted into redo (`u64::MAX` when no parallel epoch seal is pending).
    pending_seal_from: CachePadded<AtomicU64>,
    /// `seal_ts` of the one reserved `Op::EpochSeal` not yet durable (`0` when none): no new seal
    /// is reserved and `durable_visible` never reaches it until [`Clock::settle_seal`].
    seal_in_flight: CachePadded<AtomicU64>,
    /// `from_ts` of the reserved seal; written with `seal_in_flight` under `publish_gate.write()`.
    seal_in_flight_from: AtomicU64,
    /// True once at least one parallel commit has been stamped in the active parallel epoch and
    /// has not yet been folded into `visible`.
    epoch_dirty: CachePadded<AtomicBool>,
    /// Highest commit timestamp ever assigned on the parallel path (updated under
    /// `publish_gate.write()` on seal for O(1) `validate_reads_against_tree` checks).
    parallel_max_ts: CachePadded<AtomicU64>,
    /// True once at least one commit published via the parallel lock-free path without pushing a
    /// `Committed` record into `recent`, instructing subsequent read-bearing SSI/Precision commits
    /// to check tree versions past their snapshot; reset under `publish_gate.write()` once
    /// `oldest_txn >= parallel_max_ts`.
    any_parallel: CachePadded<AtomicBool>,
    next_tx: CachePadded<AtomicU64>,
    /// Lock-free direct-indexed transaction status ring (`epoch_slots::TxnStatusTable`).
    statuses: Arc<TxnStatusTable>,
    /// Cold overflow status map touched only when open transactions pin all
    /// [`status_max_slabs`] ring slabs simultaneously.
    overflow: OnceLock<Arc<OverflowStates>>,
    /// Lock-free 128B cache-line-isolated worker table pinning long-lived snapshots & transactions.
    snap_workers: Arc<WorkerTable>,
    /// Lock-free 128B cache-line-isolated worker table pinning short operation reclamation epochs
    /// (protects `TreeTable` reads and `TxnStatusTable` slab recycling independently of long reads).
    op_workers: Arc<WorkerTable>,
    /// Cache-line-sharded per-tree open writer counts (`no-shared-writes`, `AC-NS.2.1`): each
    /// writer updates only its thread's own shard, avoiding global lock contention across cores.
    writing_shards: Box<[WritingShard]>,
    /// Rare waiter registry for [`Clock::when_unwritten`] / [`Clock::give_up`], guarded by a
    /// Dekker fence on `writing_idle_waiters` so steady-state commits touch zero shared locks.
    writing_idle: Mutex<WritingIdle>,
    writing_idle_waiters: AtomicUsize,
    /// The transactions that wait for another's end (docs/design/postgres.md section 8), and how many
    /// wakers they left: none, and an end takes no lock.
    waits: Mutex<Waits>,
    waiting: AtomicU64,
    /// What versions, transactions' records and kept commits may hold.
    budget: Budget,
    /// Optional fixed-size HDCC [`HotKeyController`] / [`HotKeySketch`] initialized on demand via
    /// [`Versioned::enable_hot_key_tracking`]; zero overhead when uninitialized.
    hot_keys: OnceLock<HotKeyController>,
    /// Exact byte charge recorded in `budget.credit_budget()` for `hot_keys` (refunded on drop).
    hot_keys_charged: AtomicU64,
}

impl Drop for Clock {
    fn drop(&mut self) {
        let charged = self.hot_keys_charged.swap(0, Ordering::AcqRel);
        if charged > 0 {
            drop(self.hot_keys.take());
            self.budget.credit_budget().give(charged);
        }
    }
}

/// Which open transaction each waiting one waits for, and who is woken when one ends
/// (docs/design/postgres.md section 8): a wait is a `Waker`'s word, never a timer. Bounded by the
/// transactions that wait, each once. A ring of them is found by the one whose deadline to look for
/// it passes first ([`Clock::deadlock`]).
#[derive(Default)]
struct Waits {
    on: FxHashMap<u64, u64>,
    told: FxHashMap<u64, Vec<(Option<u64>, Waker)>>,
}

/// Per-tree open writer state on one contention shard (`data-structures-first`): `first` holds
/// the single-writer fast slot with zero heap allocation and `extra` retains capacity across
/// overlapping writers on the same shard.
#[derive(Default)]
struct TreeWriting {
    count: u64,
    first: Option<std::thread::ThreadId>,
    extra: Vec<std::thread::ThreadId>,
}

impl TreeWriting {
    fn add_writer(&mut self, thread: std::thread::ThreadId) -> Result<()> {
        let next = self
            .count
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        if self.first.is_none() {
            self.first = Some(thread);
        } else {
            self.extra.push(thread);
        }
        self.count = next;
        Ok(())
    }

    fn remove_writer(&mut self, thread: Option<std::thread::ThreadId>) {
        self.count = self.count.saturating_sub(1);
        if let Some(thread) = thread {
            if self.first == Some(thread) {
                self.first = self.extra.pop();
            } else if let Some(at) = self.extra.iter().position(|t| *t == thread) {
                self.extra.swap_remove(at);
            }
        }
    }

    fn has_thread(&self, thread: std::thread::ThreadId) -> bool {
        self.first == Some(thread) || self.extra.contains(&thread)
    }
}

/// Rare waiter registry for [`Clock::when_unwritten`] / [`Clock::give_up`]. Bounded by active
/// waiters per live tree.
#[derive(Default)]
struct WritingIdle {
    idle: FxHashMap<u64, Vec<(u64, std::sync::mpsc::SyncSender<()>)>>,
    /// The next waiter's number.
    next_waiter: u64,
}

/// Power-of-two contention shard width derived directly from host hardware parallelism
/// (`no-picked-constants`, `no-shared-writes`).
pub(super) fn contention_shard_count() -> usize {
    budget_shard_count().next_power_of_two()
}

/// Stable per-thread stripe index mapped onto `0..shards` (power-of-two `shards`), giving each
/// concurrent worker thread an isolated L1-resident cache line.
#[inline]
pub(super) fn thread_stripe_index(shards: usize) -> usize {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    thread_local! {
        static STRIPE: usize = NEXT.fetch_add(1, Ordering::Relaxed);
    }
    let idx = STRIPE.try_with(|&s| s).unwrap_or(0);
    if shards.is_power_of_two() {
        idx & shards.saturating_sub(1)
    } else {
        idx.checked_rem(shards).unwrap_or(0)
    }
}

/// Cache-line-sharded reader-writer gate (`no-shared-writes`): in steady state readers lock only
/// their thread's local L1-resident shard with zero cross-core atomic bouncing; exclusive writers
/// serialize on `exclusive`, raise `exclusive_active` with a `SeqCst` Dekker fence, and drain each
/// shard in place with zero heap allocations, zero `Arc`s, zero TLS, and zero recursion
/// (`CLAUDE.md §11`, `CLAUDE.md §12`).
pub(super) struct ShardedGate {
    exclusive_active: CachePadded<AtomicBool>,
    exclusive: CachePadded<RwLock<()>>,
    shards: Box<[CachePadded<RwLock<()>>]>,
}

pub(super) struct ShardedGateReadGuard<'a> {
    _guard: RwLockReadGuard<'a, ()>,
}

pub(super) struct ShardedGateWriteGuard<'a> {
    gate: &'a ShardedGate,
    _exclusive: RwLockWriteGuard<'a, ()>,
}

impl Drop for ShardedGateWriteGuard<'_> {
    fn drop(&mut self) {
        self.gate.exclusive_active.store(false, Ordering::Release);
    }
}

impl ShardedGate {
    pub(super) fn new() -> Self {
        let shards = (0..contention_shard_count())
            .map(|_| CachePadded(RwLock::new(())))
            .collect();
        Self {
            exclusive_active: CachePadded(AtomicBool::new(false)),
            exclusive: CachePadded(RwLock::new(())),
            shards,
        }
    }

    #[inline]
    pub(super) fn read(&self) -> ShardedGateReadGuard<'_> {
        if !self.exclusive_active.load(Ordering::Acquire) {
            let idx = thread_stripe_index(self.shards.len());
            if let Some(shard) = self.shards.get(idx).or_else(|| self.shards.first()) {
                let guard = shard.read();
                atomic::fence(Ordering::SeqCst);
                if !self.exclusive_active.load(Ordering::Acquire) {
                    return ShardedGateReadGuard { _guard: guard };
                }
                drop(guard);
            }
        }
        ShardedGateReadGuard {
            _guard: self.exclusive.read(),
        }
    }

    pub(super) fn write(&self) -> ShardedGateWriteGuard<'_> {
        let exclusive_guard = self.exclusive.write();
        let guard = ShardedGateWriteGuard {
            gate: self,
            _exclusive: exclusive_guard,
        };
        self.exclusive_active.store(true, Ordering::Release);
        atomic::fence(Ordering::SeqCst);
        for shard in &self.shards {
            drop(shard.write());
        }
        guard
    }
}

/// A wait for a tree's open writers to end ([`Clock::when_unwritten`]): told once the last one
/// ends; `waiter` takes it out if it gives up first ([`Clock::give_up`]).
pub struct Unwritten {
    pub told: std::sync::mpsc::Receiver<()>,
    pub waiter: u64,
}

/// Why a wait for a tree's open writers to end is refused (G7 step 2, `AC-NS.2.1`; lane
/// g7s2-17).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UnwrittenRefusal {
    /// An open writer of the tree changed it on the waiting thread: only that thread can end it,
    /// so the wait would never end.
    #[error("an open writer of the table is the waiting thread's own")]
    OwnThread,
    /// The waiter's deadline (its statement's) passed before the writers ended.
    #[error("the deadline passed before the table's writers ended")]
    Deadline,
}

/// Returns this host's available parallelism (at least 1) as the shard count for [`Budget`].
fn budget_shard_count() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
}

/// Stable monotonic per-thread stripe index so concurrent threads map onto distinct budget shards.
#[cfg(test)]
fn budget_thread_stripe() -> usize {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    thread_local! {
        static STRIPE: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    }
    STRIPE.with(|slot| match slot.get() {
        Some(idx) => idx,
        None => {
            let idx = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            slot.set(Some(idx));
            idx
        }
    })
}

/// Originating-shard ownership tag for a budget charge so cross-thread releases settle in one
/// shard lock (O(1)) with exact zero-live return.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Charge {
    shard: usize,
    bytes: u64,
}

/// Cache-line-padded per-shard budget state. Aligned to 128 bytes on both `aarch64` (Apple
/// Silicon 128-byte L1/L2 cache lines) and `x86_64` (Intel 64 and IA-32 Architectures
/// Optimization Reference Manual adjacent-line spatial prefetcher; `crossbeam-utils`
/// `CachePadded`; `shared_pages.rs`).
#[repr(align(128))]
struct BudgetShard {
    state: Mutex<ShardState>,
}

impl Default for BudgetShard {
    fn default() -> Self {
        Self {
            state: Mutex::new(ShardState::default()),
        }
    }
}

/// Per-shard live bytes and pre-reserved credit (both unsigned: `0 <= held <= credit`).
#[derive(Default)]
struct ShardState {
    held: u64,
    credit: u64,
}

/// Explicit backing state for [`Budget`] (`no-implicit-states`): separates confirmed `Source`
/// grants from local-cap admission so `Budget::taken() <= source.held() <= Source::limit` holds
/// at every instant.
enum Backing {
    Local {
        limit: u64,
        reserved: AtomicU64,
    },
    Shared {
        source: Arc<dyn Source>,
        confirmed_taken: AtomicU64,
    },
}

struct BudgetInner {
    backing: Backing,
    shards: Box<[BudgetShard]>,
    /// Lock-free hierarchical credit budget (`credit_lease.rs`) backed via `Weak<BudgetInner>`
    /// (zero `Arc` cycles), used by all live engine paths (`Txn`, `TxnArena`, `UndoSlabBank`,
    /// `GraveyardIndex`, `VTree` heads, and `Committed`) to eliminate hot-path budget mutexes.
    credit_budget: OnceLock<Arc<HierarchicalBudget>>,
    /// Stays registered for the exact lifetime of `BudgetInner` (including while retained
    /// `Arc<VTree>` or `Txn` handles outlive `Versioned`/`Budget`), holding only a
    /// `Weak<BudgetInner>` in the process registry (zero `Arc` cycles).
    reclaim_guard: Option<ReclaimGuard>,
}

/// Zero-cycle `Source` bridge connecting `HierarchicalBudget` refills/returns to `BudgetInner`'s
/// `Backing` (`Local` CAS cap or `Shared` upstream `Source`).
struct BudgetInnerSource {
    inner: Weak<BudgetInner>,
}

impl Source for BudgetInnerSource {
    fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
        let Some(inner) = self.inner.upgrade() else {
            return Err(LimboError::InternalError(
                "versioned storage: budget dropped while credit lease active".into(),
            ));
        };
        inner.try_acquire_global(what, bytes)
    }

    fn give(&self, bytes: u64) {
        if let Some(inner) = self.inner.upgrade() {
            inner.return_global(bytes);
        }
    }

    fn room(&self) -> Result<u64> {
        let Some(inner) = self.inner.upgrade() else {
            return Ok(0);
        };
        match &inner.backing {
            Backing::Local { limit, reserved } => {
                Ok(limit.saturating_sub(reserved.load(Ordering::Acquire)))
            }
            Backing::Shared { source, .. } => source.room(),
        }
    }

    fn reclaims_on_refusal(&self) -> bool {
        self.inner.upgrade().is_none_or(|inner| {
            matches!(inner.backing, Backing::Local { .. }) || inner.source_reclaims_on_refusal()
        })
    }
}

/// Commits `asked` live bytes and `acquired` credit to `s` iff `s.held + asked <= s.credit + acquired`
/// without `u64` overflow. When `return_surplus` is true (a process-budget waiter is parked),
/// trims `s.credit = s.held` and returns `Some(surplus)` for the caller to return to `Source::give`
/// immediately after dropping the shard lock.
#[cfg(test)]
fn commit_if_fits(
    s: &mut ShardState,
    asked: u64,
    acquired: u64,
    return_surplus: bool,
) -> Option<u64> {
    let new_credit = s.credit.checked_add(acquired)?;
    let slack = new_credit.checked_sub(s.held)?;
    if asked <= slack {
        s.held = s.held.checked_add(asked)?;
        if return_surplus {
            let surplus = new_credit.checked_sub(s.held)?;
            s.credit = s.held;
            Some(surplus)
        } else {
            s.credit = new_credit;
            Some(0)
        }
    } else {
        None
    }
}

#[cfg(test)]
fn shard_credit_underflow() -> LimboError {
    LimboError::InternalError("versioned storage: budget shard credit underflow".into())
}

impl BudgetInner {
    fn new(backing: Backing, shard_count: usize, reclaim_guard: Option<ReclaimGuard>) -> Self {
        let count = shard_count.max(1);
        let shards = (0..count)
            .map(|_| BudgetShard::default())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            backing,
            shards,
            credit_budget: OnceLock::new(),
            reclaim_guard,
        }
    }

    /// Returns the lock-free [`HierarchicalBudget`] bridged to this `BudgetInner`'s backing.
    fn credit_budget(self: &Arc<Self>) -> &Arc<HierarchicalBudget> {
        self.credit_budget.get_or_init(|| {
            let upstream: Arc<dyn Source> = Arc::new(BudgetInnerSource {
                inner: Arc::downgrade(self),
            });
            Arc::new(HierarchicalBudget::with_source(
                upstream,
                self.shards.len().max(SHARDS),
            ))
        })
    }

    #[cfg(test)]
    fn current_shard(&self) -> usize {
        budget_thread_stripe()
            .checked_rem(self.shards.len())
            .unwrap_or(0)
    }

    #[cfg(test)]
    fn shard(&self, idx: usize) -> Result<&BudgetShard> {
        self.shards.get(idx).ok_or_else(|| {
            LimboError::InternalError("versioned storage: a missing budget shard".into())
        })
    }

    /// Exact linearizable sum of live bytes across all shards and hierarchical credit leases.
    fn held(&self) -> u64 {
        let guards: Vec<_> = self.shards.iter().map(|s| s.state.lock()).collect();
        let shard_held = guards
            .iter()
            .fold(0u64, |sum, state| sum.saturating_add(state.held));
        drop(guards);
        let credit_held = self.credit_budget.get().map_or(0, |cb| cb.live_used());
        shard_held.saturating_add(credit_held)
    }

    /// Strictly confirmed bytes currently held from the shared [`Source`] (0 for local budgets).
    fn taken(&self) -> u64 {
        match &self.backing {
            Backing::Local { .. } => 0,
            Backing::Shared {
                confirmed_taken, ..
            } => confirmed_taken.load(Ordering::Acquire),
        }
    }

    fn limit(&self) -> u64 {
        match &self.backing {
            Backing::Local { limit, .. } => *limit,
            Backing::Shared { .. } => u64::MAX,
        }
    }

    /// Acquires `bytes` from the global backing strictly outside all shard locks.
    /// Never modifies `confirmed_taken` before `Source::take` succeeds, and preserves every
    /// `Source` error (including `MemoryBudget { limit }` and non-capacity errors) verbatim.
    fn try_acquire_global(&self, what: &'static str, bytes: u64) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        match &self.backing {
            Backing::Local { limit, reserved } => {
                let limit = *limit;
                reserved
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                        cur.checked_add(bytes).filter(|after| *after <= limit)
                    })
                    .map(|_| ())
                    .map_err(|_| {
                        LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                            what,
                            asked: bytes,
                            held: self.held(),
                            limit,
                        }))
                    })
            }
            Backing::Shared {
                source,
                confirmed_taken,
            } => {
                source.take(what, bytes)?;
                confirmed_taken.fetch_add(bytes, Ordering::AcqRel);
                Ok(())
            }
        }
    }

    /// Tries `preferred` first, falling back to `exact` strictly on `LimboError::MemoryBudget`
    /// when `preferred > exact`. Any non-capacity error propagates immediately without fallback.
    #[cfg(test)]
    fn try_acquire_with_fallback(
        &self,
        what: &'static str,
        preferred: u64,
        exact: u64,
    ) -> Result<u64> {
        match self.try_acquire_global(what, preferred) {
            Ok(()) => Ok(preferred),
            Err(LimboError::MemoryBudget(_)) if preferred > exact => {
                self.try_acquire_global(what, exact).map(|()| exact)
            }
            Err(err) => Err(err),
        }
    }

    /// Returns `bytes` to the global backing strictly outside all shard locks.
    /// Decrements `confirmed_taken` before `Source::give` so `taken() <= source.held()` holds at
    /// every instant.
    fn return_global(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        match &self.backing {
            Backing::Local { reserved, .. } => {
                let _ = reserved.try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    Some(cur.saturating_sub(bytes))
                });
            }
            Backing::Shared {
                source,
                confirmed_taken,
            } => {
                confirmed_taken.fetch_sub(bytes, Ordering::AcqRel);
                source.give(bytes);
            }
        }
    }

    /// Reclaims idle slack (`credit - held`) from every shard one shard lock at a time and
    /// sweeps parked lock-free [`HierarchicalBudget`] worker credits, returning freed credit
    /// outside locks.
    fn reclaim_idle(&self) -> u64 {
        let mut reclaimed = 0u64;
        for shard in &self.shards {
            let freed = {
                let mut s = shard.state.lock();
                if let Some(slack) = s.credit.checked_sub(s.held) {
                    s.credit = s.held;
                    slack
                } else {
                    0
                }
            };
            if freed > 0 {
                self.return_global(freed);
                reclaimed = reclaimed.saturating_add(freed);
            }
        }
        if let Some(cb) = self.credit_budget.get() {
            reclaimed = reclaimed.saturating_add(cb.reclaim_idle_credits());
        }
        reclaimed
    }

    #[cfg(test)]
    fn shared_has_waiters(&self) -> bool {
        matches!(self.backing, Backing::Shared { .. }) && memory::has_waiters()
    }

    fn source_reclaims_on_refusal(&self) -> bool {
        match &self.backing {
            Backing::Local { .. } => false,
            Backing::Shared { source, .. } => source.reclaims_on_refusal(),
        }
    }

    /// Re-verifies `asked` against `shards[shard_idx]` after acquiring `held_grant` off-lock,
    /// topping up if concurrent reclaim shrunk local slack, re-sampling whenever the positive
    /// remaining deficit strictly decreases (`exact_need = asked - (local_slack + held_grant)`),
    /// trimming any leftover idle surplus immediately when a process-budget waiter is parked, and
    /// refunding the entire accumulated `held_grant` cleanly on terminal refusal (zero overshoot,
    /// zero leak).
    #[cfg(test)]
    fn try_commit_on_shard(
        &self,
        shard_idx: usize,
        what: &'static str,
        asked: u64,
        mut held_grant: u64,
    ) -> Result<()> {
        let shard = match self.shard(shard_idx) {
            Ok(shard) => shard,
            Err(err) => {
                self.return_global(held_grant);
                return Err(err);
            }
        };

        let (mut prev_deficit, full_top_up) = {
            let mut s = shard.state.lock();
            if let Some(surplus) =
                commit_if_fits(&mut s, asked, held_grant, self.shared_has_waiters())
            {
                drop(s);
                if surplus > 0 {
                    self.return_global(surplus);
                }
                return Ok(());
            }
            let Some(after_credit) = s.credit.checked_add(held_grant) else {
                drop(s);
                self.return_global(held_grant);
                return Err(LimboError::IntegerOverflow);
            };
            let Some(avail) = after_credit.checked_sub(s.held) else {
                drop(s);
                self.return_global(held_grant);
                return Err(shard_credit_underflow());
            };
            let exact_need = asked.saturating_sub(avail);
            let full_top_up = asked.saturating_sub(held_grant);
            (exact_need, full_top_up)
        };

        if prev_deficit == 0 || full_top_up == 0 {
            self.return_global(held_grant);
            return Err(LimboError::IntegerOverflow);
        }

        let top_up_ask = if self.shared_has_waiters() {
            prev_deficit
        } else {
            full_top_up
        };
        let mut last_err = match self.try_acquire_global(what, top_up_ask) {
            Ok(()) => {
                held_grant = held_grant.saturating_add(top_up_ask);
                let mut s = shard.state.lock();
                if let Some(surplus) =
                    commit_if_fits(&mut s, asked, held_grant, self.shared_has_waiters())
                {
                    drop(s);
                    if surplus > 0 {
                        self.return_global(surplus);
                    }
                    return Ok(());
                }
                if top_up_ask == full_top_up {
                    drop(s);
                    self.return_global(held_grant);
                    return Err(LimboError::IntegerOverflow);
                }
                // `top_up_ask == prev_deficit < full_top_up` and concurrent reclaim shrunk local
                // slack: continue into the decreasing exact-deficit loop below with a fresh error
                // if needed.
                let Some(after_credit) = s.credit.checked_add(held_grant) else {
                    drop(s);
                    self.return_global(held_grant);
                    return Err(LimboError::IntegerOverflow);
                };
                let Some(avail) = after_credit.checked_sub(s.held) else {
                    drop(s);
                    self.return_global(held_grant);
                    return Err(shard_credit_underflow());
                };
                let rem = asked.saturating_sub(avail);
                drop(s);
                match self.try_acquire_global(what, rem) {
                    Ok(()) => {
                        held_grant = held_grant.saturating_add(rem);
                        let mut s = shard.state.lock();
                        if let Some(surplus) =
                            commit_if_fits(&mut s, asked, held_grant, self.shared_has_waiters())
                        {
                            drop(s);
                            if surplus > 0 {
                                self.return_global(surplus);
                            }
                            return Ok(());
                        }
                        drop(s);
                        self.return_global(held_grant);
                        return Err(LimboError::IntegerOverflow);
                    }
                    Err(LimboError::MemoryBudget(err)) => err,
                    Err(other) => {
                        self.return_global(held_grant);
                        return Err(other);
                    }
                }
            }
            Err(LimboError::MemoryBudget(e_full)) => {
                if prev_deficit < top_up_ask {
                    match self.try_acquire_global(what, prev_deficit) {
                        Ok(()) => {
                            held_grant = held_grant.saturating_add(prev_deficit);
                            e_full
                        }
                        Err(LimboError::MemoryBudget(e_exact)) => e_exact,
                        Err(other) => {
                            self.return_global(held_grant);
                            return Err(other);
                        }
                    }
                } else {
                    e_full
                }
            }
            Err(other) => {
                self.return_global(held_grant);
                return Err(other);
            }
        };

        // Strictly decreasing exact-deficit commit/re-sampling loop (bounded by initial
        // `prev_deficit`, zero picked retry constants).
        loop {
            let exact_need = {
                let mut s = shard.state.lock();
                if let Some(surplus) =
                    commit_if_fits(&mut s, asked, held_grant, self.shared_has_waiters())
                {
                    drop(s);
                    if surplus > 0 {
                        self.return_global(surplus);
                    }
                    return Ok(());
                }
                let Some(after_credit) = s.credit.checked_add(held_grant) else {
                    drop(s);
                    self.return_global(held_grant);
                    return Err(LimboError::IntegerOverflow);
                };
                let Some(avail) = after_credit.checked_sub(s.held) else {
                    drop(s);
                    self.return_global(held_grant);
                    return Err(shard_credit_underflow());
                };
                asked.saturating_sub(avail)
            };
            if exact_need == 0 || exact_need >= prev_deficit {
                self.return_global(held_grant);
                return Err(LimboError::MemoryBudget(last_err));
            }
            prev_deficit = exact_need;
            match self.try_acquire_global(what, exact_need) {
                Ok(()) => {
                    held_grant = held_grant.saturating_add(exact_need);
                }
                Err(LimboError::MemoryBudget(err)) => {
                    last_err = err;
                }
                Err(other) => {
                    self.return_global(held_grant);
                    return Err(other);
                }
            }
        }
    }

    /// Reserves `n` bytes on `shard_idx` using Cormen §17.4 per-shard doubling, Pass-2 idle
    /// credit reclaim, exact-deficit fallback, and post-refusal monotonic late-release re-sampling.
    #[cfg(test)]
    fn reserve_on(&self, shard_idx: usize, what: &'static str, n: usize) -> Result<u64> {
        self.reserve_preferred_or_exact_on(shard_idx, what, n, n)
    }

    /// Reserves `preferred` bytes on `shard_idx`, falling back to `exact` (`<= preferred`) on
    /// `MemoryBudget` inside a single Pass-1/Pass-2 cycle so doubling callers (`RedoBuf`,
    /// `txn.changed`) never trigger double global reclaim sweeps on refusal.
    #[cfg(test)]
    fn reserve_preferred_or_exact_on(
        &self,
        shard_idx: usize,
        what: &'static str,
        preferred: usize,
        exact: usize,
    ) -> Result<u64> {
        let exact_u64 = u64::try_from(exact).map_err(|_| LimboError::IntegerOverflow)?;
        let preferred_u64 =
            u64::try_from(preferred.max(exact)).map_err(|_| LimboError::IntegerOverflow)?;
        if exact_u64 == 0 {
            return Ok(0);
        }
        let shard = self.shard(shard_idx)?;

        let (exact_need, more, held_before, slack_before, waiting_pass1) = {
            let mut s = shard.state.lock();
            let waiting = self.shared_has_waiters();
            if let Some(surplus) = commit_if_fits(&mut s, preferred_u64, 0, waiting) {
                drop(s);
                if surplus > 0 {
                    self.return_global(surplus);
                }
                return Ok(preferred_u64);
            }
            let slack = s
                .credit
                .checked_sub(s.held)
                .ok_or_else(shard_credit_underflow)?;
            let pref_need = preferred_u64.saturating_sub(slack);
            let exact_need = exact_u64.saturating_sub(slack);
            // Cormen §17.4 doubling: max(credit + need, 2 * credit) - credit == max(need, credit).
            // When credit == 0, `more == pref_need == preferred` (seeded from caller's request).
            // While a process-budget waiter is parked, request only the exact deficit `pref_need`.
            let more = if waiting {
                pref_need
            } else {
                pref_need.max(s.credit)
            };
            (exact_need, more, s.held, slack, waiting)
        };

        // Pass 1 (pre-reclaim): try doubling grant for `preferred`, falling back directly to
        // `exact_need` for `exact` (<= 2 global sweeps total on refusal).
        let pass1_refusal = if exact_need == 0 {
            match self.try_acquire_global(what, more) {
                Ok(()) => match self.try_commit_on_shard(shard_idx, what, preferred_u64, more) {
                    Ok(()) => return Ok(preferred_u64),
                    Err(LimboError::MemoryBudget(_)) => None,
                    Err(other) => return Err(other),
                },
                Err(LimboError::MemoryBudget(_)) => {
                    let mut s = shard.state.lock();
                    if let Some(surplus) =
                        commit_if_fits(&mut s, exact_u64, 0, self.shared_has_waiters())
                    {
                        drop(s);
                        if surplus > 0 {
                            self.return_global(surplus);
                        }
                        return Ok(exact_u64);
                    }
                    None
                }
                Err(other) => return Err(other),
            }
        } else {
            match self.try_acquire_global(what, more) {
                Ok(()) => match self.try_commit_on_shard(shard_idx, what, preferred_u64, more) {
                    Ok(()) => return Ok(preferred_u64),
                    Err(LimboError::MemoryBudget(err)) => Some((err, preferred_u64, held_before)),
                    Err(other) => return Err(other),
                },
                Err(LimboError::MemoryBudget(_)) if more > exact_need => {
                    match self.try_acquire_global(what, exact_need) {
                        Ok(()) => {
                            match self.try_commit_on_shard(shard_idx, what, exact_u64, exact_need) {
                                Ok(()) => return Ok(exact_u64),
                                Err(LimboError::MemoryBudget(err)) => {
                                    Some((err, exact_u64, held_before))
                                }
                                Err(other) => return Err(other),
                            }
                        }
                        Err(LimboError::MemoryBudget(err)) => {
                            Some((err, exact_need, held_before.saturating_sub(slack_before)))
                        }
                        Err(other) => return Err(other),
                    }
                }
                Err(LimboError::MemoryBudget(err)) => {
                    Some((err, exact_need, held_before.saturating_sub(slack_before)))
                }
                Err(other) => return Err(other),
            }
        };
        let taken_after_pass1 = self.taken();
        let asked = exact_u64;

        // Pass 2: reclaim idle credits strictly outside all shard locks. When `Source::take`
        // already swept global idle credits on refusal, skip the duplicate process-wide sweep and
        // still reclaim this budget's own sibling shards.
        let reclaimed_local = self.reclaim_idle();
        let source_reclaims = self.source_reclaims_on_refusal();
        if matches!(self.backing, Backing::Shared { .. }) && !source_reclaims {
            memory::reclaim_idle_credits();
        }

        let (mut prev_need, held_after, waiting_pass2) = {
            let mut s = shard.state.lock();
            let waiting = self.shared_has_waiters();
            if let Some(surplus) = commit_if_fits(&mut s, asked, 0, waiting) {
                drop(s);
                if surplus > 0 {
                    self.return_global(surplus);
                }
                return Ok(asked);
            }
            let slack = s
                .credit
                .checked_sub(s.held)
                .ok_or_else(shard_credit_underflow)?;
            (asked.saturating_sub(slack), s.held, waiting)
        };
        // Skip Pass-2 short-circuit if a waiter was observed (redirecting releases straight to
        // `Source`), if this budget returned net bytes to `Source` after Pass 1 failed, or if
        // shard-local live bytes fell below `min_held` (so `held_after + asked` can now fit even
        // when a waiter or quarter-contraction returned the freed bytes to `Source`).
        if let Some((err, tried_need, min_held)) = pass1_refusal {
            if source_reclaims
                && reclaimed_local == 0
                && !waiting_pass1
                && !waiting_pass2
                && self.taken() >= taken_after_pass1
                && held_after >= min_held
                && prev_need >= tried_need
            {
                return Err(LimboError::MemoryBudget(err));
            }
        }

        let pass2_preferred = if self.shared_has_waiters() {
            prev_need
        } else {
            asked
        };
        let post_acquired = match self.try_acquire_with_fallback(what, pass2_preferred, prev_need) {
            Ok(acquired) => acquired,
            Err(LimboError::MemoryBudget(mut last_err)) => {
                // Strictly decreasing late-release re-sampling loop (bounded by `prev_need`).
                loop {
                    let exact_need = {
                        let mut s = shard.state.lock();
                        if let Some(surplus) =
                            commit_if_fits(&mut s, asked, 0, self.shared_has_waiters())
                        {
                            drop(s);
                            if surplus > 0 {
                                self.return_global(surplus);
                            }
                            return Ok(asked);
                        }
                        let slack = s
                            .credit
                            .checked_sub(s.held)
                            .ok_or_else(shard_credit_underflow)?;
                        asked.saturating_sub(slack)
                    };
                    if exact_need >= prev_need {
                        return Err(LimboError::MemoryBudget(last_err));
                    }
                    prev_need = exact_need;
                    match self.try_acquire_global(what, exact_need) {
                        Ok(()) => break exact_need,
                        Err(LimboError::MemoryBudget(err)) => {
                            last_err = err;
                        }
                        Err(other) => return Err(other),
                    }
                }
            }
            Err(other) => return Err(other),
        };

        self.try_commit_on_shard(shard_idx, what, asked, post_acquired)?;
        Ok(asked)
    }

    /// Releases `n` bytes directly on originating `shard_idx` in O(1) (1 shard lock), returning
    /// freed shard slack immediately to `Source` when any process-budget waiter is parked
    /// (`memory::has_waiters()`), and otherwise applying Cormen §17.4 quarter-contraction (100%
    /// return when `held == 0`).
    #[cfg(test)]
    fn release_on(&self, shard_idx: usize, n: u64) {
        if n == 0 {
            return;
        }
        let Some(shard) = self.shards.get(shard_idx) else {
            return;
        };
        let freed = {
            let mut s = shard.state.lock();
            s.held = s.held.saturating_sub(n);
            if matches!(self.backing, Backing::Shared { .. }) && memory::has_waiters() {
                if let Some(slack) = s.credit.checked_sub(s.held) {
                    s.credit = s.held;
                    slack
                } else {
                    0
                }
            } else if s.held.saturating_mul(4) < s.credit {
                let keep = s.held.saturating_mul(2);
                if let Some(freed) = s.credit.checked_sub(keep) {
                    s.credit = keep;
                    freed
                } else {
                    0
                }
            } else {
                0
            }
        };
        if freed > 0 {
            self.return_global(freed);
        }
    }
}

impl Drop for BudgetInner {
    fn drop(&mut self) {
        if let Some(guard) = self.reclaim_guard.take() {
            guard.unregister();
        }
        if let Backing::Shared {
            source,
            confirmed_taken,
        } = &self.backing
        {
            let remaining = confirmed_taken.swap(0, Ordering::AcqRel);
            if remaining > 0 {
                source.give(remaining);
            }
        }
    }
}

/// The bytes the versioned storage may hold beside its pages (decision 10, §16.4): row versions
/// and their heads, transactions' read and write records, and the commits kept for validation. A
/// reservation past `limit`, or one its memory source refuses, is refused, typed, and nothing is
/// taken.
pub struct Budget {
    inner: Arc<BudgetInner>,
}

impl Budget {
    pub fn new(limit: u64) -> Self {
        Self::new_with_shards(limit, budget_shard_count())
    }

    /// A budget whose bytes come from `source`, as much as it grants.
    pub fn shared(source: Arc<dyn Source>) -> Self {
        Self::shared_with_shards(source, budget_shard_count())
    }

    fn new_with_shards(limit: u64, shard_count: usize) -> Self {
        let inner = Arc::new(BudgetInner::new(
            Backing::Local {
                limit,
                reserved: AtomicU64::new(0),
            },
            shard_count,
            None,
        ));
        Self { inner }
    }

    fn shared_with_shards(source: Arc<dyn Source>, shard_count: usize) -> Self {
        let inner = Arc::new_cyclic(|weak: &Weak<BudgetInner>| {
            let weak = weak.clone();
            let guard = memory::register_reclaimer(Arc::new(move || {
                weak.upgrade().map_or(0, |budget| budget.reclaim_idle())
            }));
            BudgetInner::new(
                Backing::Shared {
                    source,
                    confirmed_taken: AtomicU64::new(0),
                },
                shard_count,
                Some(guard),
            )
        });
        Self { inner }
    }

    pub fn limit(&self) -> u64 {
        self.inner.limit()
    }

    /// The bytes held now.
    pub fn held(&self) -> u64 {
        self.inner.held()
    }

    /// The bytes taken from the source now (0 without one).
    pub fn taken(&self) -> u64 {
        self.inner.taken()
    }

    /// Returns the lock-free [`HierarchicalBudget`] bridged to this budget's backing.
    pub fn credit_budget(&self) -> &Arc<HierarchicalBudget> {
        self.inner.credit_budget()
    }

    /// Returns a lock-free [`Source`] backed by this budget's [`HierarchicalBudget`].
    pub fn credit_source(&self) -> Arc<dyn Source> {
        Arc::clone(self.credit_budget()) as Arc<dyn Source>
    }

    #[cfg(test)]
    fn current_shard(&self) -> usize {
        self.inner.current_shard()
    }

    #[cfg(test)]
    fn reserve_on(&self, shard: usize, what: &'static str, n: usize) -> Result<u64> {
        self.inner.reserve_on(shard, what, n)
    }

    #[cfg(test)]
    fn release_on(&self, shard: usize, n: u64) {
        self.inner.release_on(shard, n);
    }

    #[cfg(test)]
    fn reserve(&self, what: &'static str, n: usize) -> Result<Charge> {
        let shard = self.current_shard();
        let bytes = self.reserve_on(shard, what, n)?;
        Ok(Charge { shard, bytes })
    }

    #[cfg(test)]
    fn release(&self, charge: Charge) {
        self.release_on(charge.shard, charge.bytes);
    }
}

impl FreshMemoryMeter for Budget {
    fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
        self.credit_budget().take(what, bytes)
    }

    fn give(&self, bytes: u64) {
        self.credit_budget().give(bytes);
    }
}

/// Reusable pool-page recycler for unreachable pages allocated by aborted, rolled-back, or
/// replaced [`FreshTreeBuilder`] runs so retries and failures leak zero pool pages (`I2`).
pub(super) struct PageFreeList {
    pages: Mutex<Vec<u64>>,
    available: AtomicUsize,
    reclaimed_total: AtomicU64,
    reused_total: AtomicU64,
}

impl PageFreeList {
    pub(super) fn new() -> Self {
        Self {
            pages: Mutex::new(Vec::new()),
            available: AtomicUsize::new(0),
            reclaimed_total: AtomicU64::new(0),
            reused_total: AtomicU64::new(0),
        }
    }

    pub(super) fn available(&self) -> usize {
        self.available.load(Ordering::Acquire)
    }

    pub(super) fn reclaimed_total(&self) -> u64 {
        self.reclaimed_total.load(Ordering::Acquire)
    }

    pub(super) fn reused_total(&self) -> u64 {
        self.reused_total.load(Ordering::Acquire)
    }

    pub(super) fn push_pages(&self, pages: &[u64]) {
        if pages.is_empty() {
            return;
        }
        let mut list = self.pages.lock();
        let mut added = 0u64;
        for &p in pages {
            if p != 0 {
                list.push(p);
                added = added.saturating_add(1);
            }
        }
        self.available.store(list.len(), Ordering::Release);
        drop(list);
        if added > 0 {
            self.reclaimed_total.fetch_add(added, Ordering::AcqRel);
        }
    }

    fn pop_page(&self) -> Option<u64> {
        if self.available.load(Ordering::Acquire) == 0 {
            return None;
        }
        let mut list = self.pages.lock();
        let page = list.pop()?;
        self.available.store(list.len(), Ordering::Release);
        drop(list);
        self.reused_total.fetch_add(1, Ordering::AcqRel);
        Some(page)
    }
}

impl FreshPageAllocator for PageFreeList {
    fn alloc_page(&self, pool: &Pool) -> Result<u64> {
        if let Some(reused) = self.pop_page() {
            return Ok(reused);
        }
        pool.allocate()
    }

    fn reclaim_pages(&self, pages: &[u64]) {
        self.push_pages(pages);
    }
}

/// Summary of one finished bottom-up fresh tree build staged on a transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FreshTreeSummary {
    pub tree: u64,
    pub root_page: u64,
    pub height: u8,
    pub key_count: u64,
    pub page_count: u64,
}

/// Budget-charged flat stream of encoded `Op::Put` overflow chunks owned by an active
/// [`super::durable::FreshTreeSession`] or staged [`StagedFreshTree`] until commit materializes
/// them into the overflow tree. Automatically refunds 100% of charged memory on drop.
pub(super) struct StagedOverflowChunks {
    bytes: Vec<u8>,
    charged: u64,
    budget: Arc<BudgetInner>,
}

impl StagedOverflowChunks {
    pub(super) fn new(budget: &Budget) -> Self {
        Self {
            bytes: Vec::new(),
            charged: 0,
            budget: Arc::clone(&budget.inner),
        }
    }

    pub(super) fn push_chunk(
        &mut self,
        overflow_tree: u64,
        chunk_key: &[u8],
        chunk: &[u8],
    ) -> Result<()> {
        let need = redo::put_encoded_len(chunk_key.len(), chunk.len())?;
        let target_len = self
            .bytes
            .len()
            .checked_add(need)
            .ok_or(LimboError::TooBig)?;
        if target_len > self.bytes.capacity() {
            let doubled = self.bytes.capacity().saturating_mul(2);
            let want_cap = target_len.max(doubled);
            let want_u64 = u64::try_from(want_cap).map_err(|_| LimboError::TooBig)?;
            let delta = want_u64.saturating_sub(self.charged);
            if delta > 0 {
                self.budget
                    .credit_budget()
                    .take("fresh tree overflow chunks", delta)?;
            }
            let reserve_add = want_cap.saturating_sub(self.bytes.len());
            if self.bytes.try_reserve(reserve_add).is_err() {
                if delta > 0 {
                    self.budget.credit_budget().give(delta);
                }
                return Err(LimboError::OutOfMemory);
            }
            let actual = u64::try_from(self.bytes.capacity()).map_err(|_| LimboError::TooBig)?;
            let now_charged = self.charged.saturating_add(delta);
            if actual > now_charged {
                let extra = actual.saturating_sub(now_charged);
                if let Err(err) = self
                    .budget
                    .credit_budget()
                    .take("fresh tree overflow chunks", extra)
                {
                    self.charged = now_charged;
                    return Err(err);
                }
                self.charged = actual;
            } else {
                let surplus = now_charged.saturating_sub(actual);
                if surplus > 0 {
                    self.budget.credit_budget().give(surplus);
                }
                self.charged = actual;
            }
        }
        redo::encode_put_into(&mut self.bytes, overflow_tree, chunk_key, chunk)
    }

    #[inline]
    pub(super) fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
}

impl Drop for StagedOverflowChunks {
    fn drop(&mut self) {
        self.bytes = Vec::new();
        let freed = std::mem::take(&mut self.charged);
        if freed > 0 {
            self.budget.credit_budget().give(freed);
        }
    }
}

/// Uncommitted bottom-up fresh tree build owned by an active [`Txn`] until commit, rollback,
/// abort, or drop.
pub(super) struct StagedFreshTree {
    pub(super) tree: u64,
    pub(super) root_page: u64,
    pub(super) height: u8,
    pub(super) key_count: u64,
    pub(super) allocated_pages: Vec<u64>,
    pub(super) root_index: usize,
    pub(super) alloc_cap_charged: u64,
    pub(super) overflow_chunks: Option<StagedOverflowChunks>,
}

/// Active bottom-up fresh tree build session on [`Versioned`], holding exclusive build ownership
/// of `tree` for `txn_id` and automatically reclaiming all allocated pages and releasing
/// ownership on mid-stream error, explicit abort, or drop before [`Self::finish_and_stage`].
pub struct VFreshTreeSession<'a> {
    v: &'a Versioned,
    tree: u64,
    txn_id: u64,
    builder: Option<FreshTreeBuilder<'a>>,
    disarmed: bool,
}

impl VFreshTreeSession<'_> {
    #[inline]
    #[must_use]
    pub fn tree(&self) -> u64 {
        self.tree
    }

    #[inline]
    #[must_use]
    pub fn key_count(&self) -> u64 {
        self.builder.as_ref().map_or(0, FreshTreeBuilder::key_count)
    }

    #[inline]
    #[must_use]
    pub fn allocated_page_count(&self) -> usize {
        self.builder
            .as_ref()
            .map_or(0, FreshTreeBuilder::allocated_page_count)
    }

    fn release_on_failure(&mut self) {
        self.builder = None;
        if !self.disarmed {
            let _ = self
                .v
                .with_tree_or_dropped_unpinned(self.tree, |t| t.release_fresh_builder(self.txn_id));
            self.disarmed = true;
        }
    }

    /// Appends one strictly ascending `(key, value)` pair to the fresh tree; on any error
    /// (duplicate key, out-of-order key, `TooBig`, `MemoryBudget`, `DatabaseFull`), immediately
    /// reclaims every allocated page and releases tree build ownership.
    pub fn push(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let Some(builder) = self.builder.as_mut() else {
            return Err(LimboError::InvalidArgument(
                "versioned storage: fresh tree build session already ended".into(),
            ));
        };
        match builder.push(key, value) {
            Ok(()) => Ok(()),
            Err(err) => {
                self.release_on_failure();
                Err(err)
            }
        }
    }

    /// Flushes remaining open levels and stages the finished tree atomically on `txn` for root
    /// publication at commit time.
    pub fn finish_and_stage(self, txn: &mut Txn) -> Result<FreshTreeSummary> {
        self.finish_and_stage_with_overflow(txn, None)
    }

    /// Flushes remaining open levels and stages the finished tree together with any owned
    /// [`StagedOverflowChunks`] atomically on `txn` for publication at commit time.
    pub(super) fn finish_and_stage_with_overflow(
        mut self,
        txn: &mut Txn,
        overflow_chunks: Option<StagedOverflowChunks>,
    ) -> Result<FreshTreeSummary> {
        if txn.id != self.txn_id {
            self.release_on_failure();
            return Err(LimboError::InvalidArgument(
                "versioned storage: fresh tree build staged onto a different transaction".into(),
            ));
        }
        let Some(builder) = self.builder.take() else {
            self.release_on_failure();
            return Err(LimboError::InvalidArgument(
                "versioned storage: fresh tree build session already ended".into(),
            ));
        };
        let built = match builder.finish() {
            Ok(built) => built,
            Err(err) => {
                self.release_on_failure();
                return Err(err);
            }
        };
        let page_count =
            u64::try_from(built.allocated_pages.len()).map_err(|_| LimboError::IntegerOverflow)?;
        let summary = FreshTreeSummary {
            tree: self.tree,
            root_page: built.root_page,
            height: built.height,
            key_count: built.key_count,
            page_count,
        };
        txn.push_staged_fresh(self.tree, built, overflow_chunks, self.v.page_free_list());
        self.disarmed = true;
        Ok(summary)
    }

    /// Explicitly aborts the session, reclaiming every allocated page and releasing ownership.
    pub fn abort(mut self) {
        self.release_on_failure();
    }
}

impl Drop for VFreshTreeSession<'_> {
    fn drop(&mut self) {
        self.release_on_failure();
    }
}

impl Drop for Budget {
    fn drop(&mut self) {
        // Return idle shard slack and parked worker credits immediately; any retained `Arc<VTree>`
        // or `Txn` still holds a strong `Arc<BudgetInner>`, keeping its live bytes charged to
        // `Source` and its `ReclaimGuard` active until the final `Arc<BudgetInner>` drops.
        self.inner.reclaim_idle();
    }
}

/// Lock-free credit accounting adapter used by transaction buffers (`CreditLease` on the fast
/// path, falling back directly to lock-free `HierarchicalBudget` `Source::take`/`give` when
/// concurrent transactions exceed `max_workers` lease slots).
struct CreditPayer<'a> {
    lease: &'a mut Option<CreditLease<'static>>,
    budget: &'a Arc<HierarchicalBudget>,
}

impl CreditPayer<'_> {
    #[inline]
    fn reserve_u64(&mut self, what: &'static str, bytes: u64) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        match self.lease.as_mut() {
            Some(lease) => lease.reserve(what, bytes),
            None => self.budget.take(what, bytes),
        }
    }

    #[inline]
    fn reserve(&mut self, what: &'static str, n: usize) -> Result<u64> {
        let bytes = u64::try_from(n).map_err(|_| LimboError::IntegerOverflow)?;
        self.reserve_u64(what, bytes)?;
        Ok(bytes)
    }

    fn reserve_preferred_or_exact(
        &mut self,
        what: &'static str,
        preferred: usize,
        exact: usize,
    ) -> Result<u64> {
        let exact_u64 = u64::try_from(exact).map_err(|_| LimboError::IntegerOverflow)?;
        let preferred_u64 =
            u64::try_from(preferred.max(exact)).map_err(|_| LimboError::IntegerOverflow)?;
        if exact_u64 == 0 {
            return Ok(0);
        }
        match self.reserve_u64(what, preferred_u64) {
            Ok(()) => Ok(preferred_u64),
            Err(LimboError::MemoryBudget(_)) if preferred_u64 > exact_u64 => {
                self.reserve_u64(what, exact_u64).map(|()| exact_u64)
            }
            Err(err) => Err(err),
        }
    }

    #[inline]
    fn release(&mut self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        match self.lease.as_mut() {
            Some(lease) => lease.release(bytes),
            None => self.budget.give(bytes),
        }
    }
}

/// Fallibly contracts `vec`'s backing buffer toward `target.max(vec.len())` without ever invoking
/// infallible `Vec::shrink_to` on a non-zero target (which aborts on allocator OOM, `CLAUDE.md §1`)
/// and without exceeding `payer`'s budget during the temporary copy.
fn shrink_vec_fallible<T>(
    vec: &mut Vec<T>,
    target: usize,
    payer: &mut CreditPayer<'_>,
    what: &'static str,
) -> Result<()> {
    let target = target.max(vec.len());
    let old_cap = vec.capacity();
    if target >= old_cap {
        return Ok(());
    }
    if target == 0 {
        let old = std::mem::take(vec);
        drop(old);
        return Ok(());
    }
    let elem_size = size_of::<T>();
    let temp_bytes = target
        .checked_mul(elem_size)
        .ok_or(LimboError::IntegerOverflow)?;
    let reserved_temp = match payer.reserve(what, temp_bytes) {
        Ok(n) => n,
        Err(LimboError::MemoryBudget(_)) => return Ok(()),
        Err(e) => return Err(e),
    };
    let mut shrunk: Vec<T> = Vec::new();
    if shrunk.try_reserve_exact(target).is_err() {
        payer.release(reserved_temp);
        return Ok(());
    }
    let new_cap = shrunk.capacity();
    if new_cap >= old_cap {
        drop(shrunk);
        payer.release(reserved_temp);
        return Ok(());
    }
    let new_bytes = match new_cap
        .checked_mul(elem_size)
        .and_then(|b| u64::try_from(b).ok())
    {
        Some(b) => b,
        None => {
            drop(shrunk);
            payer.release(reserved_temp);
            return Err(LimboError::IntegerOverflow);
        }
    };
    let mut total_temp = reserved_temp;
    if new_bytes > reserved_temp {
        let surplus = match new_bytes
            .checked_sub(reserved_temp)
            .and_then(|d| usize::try_from(d).ok())
        {
            Some(s) => s,
            None => {
                drop(shrunk);
                payer.release(reserved_temp);
                return Err(LimboError::IntegerOverflow);
            }
        };
        match payer.reserve(what, surplus) {
            Ok(extra) => {
                total_temp = match total_temp.checked_add(extra) {
                    Some(t) => t,
                    None => {
                        drop(shrunk);
                        payer.release(total_temp);
                        payer.release(extra);
                        return Err(LimboError::IntegerOverflow);
                    }
                };
            }
            Err(LimboError::MemoryBudget(_)) => {
                drop(shrunk);
                payer.release(reserved_temp);
                return Ok(());
            }
            Err(e) => {
                drop(shrunk);
                payer.release(reserved_temp);
                return Err(e);
            }
        }
    }
    shrunk.append(vec);
    let old = std::mem::replace(vec, shrunk);
    drop(old);
    payer.release(total_temp);
    Ok(())
}

/// Ensures `vec` holds at least `needed_cap` elements using Cormen §17.4 doubling with
/// exact-deficit fallback on `MemoryBudget`, fallible `try_reserve_exact`, and exact
/// backing-capacity accounting (`u64::try_from(vec.capacity() * size_of::<T>()) == *cap_charged`).
fn grow_vec_budgeted<T>(
    vec: &mut Vec<T>,
    needed_cap: usize,
    cap_charged: &mut u64,
    txn_charged: &mut u64,
    payer: &mut CreditPayer<'_>,
    what: &'static str,
) -> Result<bool> {
    let old_cap = vec.capacity();
    if needed_cap <= old_cap {
        return Ok(false);
    }
    let elem_size = size_of::<T>();
    let exact_bytes = needed_cap
        .checked_sub(old_cap)
        .and_then(|d| d.checked_mul(elem_size))
        .ok_or(LimboError::IntegerOverflow)?;
    let target_cap = needed_cap.max(old_cap.saturating_mul(2));
    let preferred_bytes = target_cap
        .checked_sub(old_cap)
        .and_then(|d| d.checked_mul(elem_size))
        .unwrap_or(exact_bytes);
    let preferred_cap = if preferred_bytes == exact_bytes {
        needed_cap
    } else {
        target_cap
    };
    let reserved_delta = payer.reserve_preferred_or_exact(what, preferred_bytes, exact_bytes)?;
    let granted_cap = if usize::try_from(reserved_delta).ok() == Some(preferred_bytes) {
        preferred_cap
    } else {
        needed_cap
    };
    let additional = granted_cap
        .checked_sub(vec.len())
        .ok_or(LimboError::IntegerOverflow)?;
    if vec.try_reserve_exact(additional).is_err() {
        payer.release(reserved_delta);
        return Err(LimboError::OutOfMemory);
    }
    let actual_cap = vec.capacity();
    let actual_bytes = actual_cap
        .checked_mul(elem_size)
        .and_then(|b| u64::try_from(b).ok())
        .ok_or(LimboError::IntegerOverflow)?;
    let expected_bytes = cap_charged
        .checked_add(reserved_delta)
        .ok_or(LimboError::IntegerOverflow)?;
    if actual_bytes > expected_bytes {
        let surplus = actual_bytes
            .checked_sub(expected_bytes)
            .and_then(|d| usize::try_from(d).ok())
            .ok_or(LimboError::IntegerOverflow)?;
        if let Err(e) = payer.reserve(what, surplus) {
            let _ = shrink_vec_fallible(vec, old_cap, payer, what);
            let after_cap = vec.capacity();
            let after_bytes = after_cap
                .checked_mul(elem_size)
                .and_then(|b| u64::try_from(b).ok())
                .unwrap_or(actual_bytes);
            let kept_delta = after_bytes.saturating_sub(*cap_charged);
            if kept_delta <= reserved_delta {
                let refund = reserved_delta.saturating_sub(kept_delta);
                if refund > 0 {
                    payer.release(refund);
                }
                *cap_charged = after_bytes;
                *txn_charged = txn_charged
                    .checked_add(kept_delta)
                    .ok_or(LimboError::IntegerOverflow)?;
            } else {
                payer.release(reserved_delta);
            }
            return Err(e);
        }
    } else if expected_bytes > actual_bytes {
        let excess = expected_bytes
            .checked_sub(actual_bytes)
            .ok_or(LimboError::IntegerOverflow)?;
        if excess > 0 {
            payer.release(excess);
        }
    }
    let realized_delta = actual_bytes
        .checked_sub(*cap_charged)
        .ok_or(LimboError::IntegerOverflow)?;
    *txn_charged = txn_charged
        .checked_add(realized_delta)
        .ok_or(LimboError::IntegerOverflow)?;
    *cap_charged = actual_bytes;
    Ok(true)
}

/// Fallibly contracts `vec` toward `target` (clamped to `vec.len()`) BEFORE refunding the exact
/// realized byte decrease from `*cap_charged`, `*txn_charged`, and `payer`.
fn shrink_vec_budgeted<T>(
    vec: &mut Vec<T>,
    target: usize,
    cap_charged: &mut u64,
    txn_charged: &mut u64,
    payer: &mut CreditPayer<'_>,
    what: &'static str,
) -> Result<()> {
    let elem_size = size_of::<T>();
    let old_bytes = *cap_charged;
    shrink_vec_fallible(vec, target, payer, what)?;
    let new_bytes = vec
        .capacity()
        .checked_mul(elem_size)
        .and_then(|b| u64::try_from(b).ok())
        .ok_or(LimboError::IntegerOverflow)?;
    let freed = old_bytes.checked_sub(new_bytes).ok_or_else(|| {
        LimboError::InternalError("versioned storage: vec capacity grew during shrink".into())
    })?;
    let new_txn_charged = txn_charged.checked_sub(freed).ok_or_else(|| {
        LimboError::InternalError("versioned storage: transaction charge underflow".into())
    })?;
    *cap_charged = new_bytes;
    *txn_charged = new_txn_charged;
    if freed > 0 {
        payer.release(freed);
    }
    Ok(())
}

/// Contiguous per-transaction buffer of pure encoded [`Op`]s starting at byte `0`
/// (`docs/design/engine.md §16.1`).
///
/// Hard invariant: `u64::try_from(self.bytes.capacity()) == Ok(self.charged)`.
pub struct RedoBuf {
    bytes: Vec<u8>,
    op_count: u32,
    charged: u64,
}

impl RedoBuf {
    fn new() -> Self {
        Self {
            bytes: Vec::new(),
            op_count: 0,
            charged: 0,
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    pub fn op_count(&self) -> u32 {
        self.op_count
    }

    pub fn charged(&self) -> u64 {
        self.charged
    }

    pub fn is_empty(&self) -> bool {
        self.op_count == 0 && self.bytes.is_empty()
    }

    fn prepare_grow(
        &mut self,
        add: usize,
        payer: &mut CreditPayer<'_>,
        txn_charged: &mut u64,
    ) -> Result<bool> {
        let _ = self.op_count.checked_add(1).ok_or(LimboError::TooBig)?;
        let needed = self
            .bytes
            .len()
            .checked_add(add)
            .ok_or(LimboError::IntegerOverflow)?;
        let _ = u32::try_from(needed).map_err(|_| LimboError::TooBig)?;
        grow_vec_budgeted(
            &mut self.bytes,
            needed,
            &mut self.charged,
            txn_charged,
            payer,
            "a transaction's changes",
        )
    }

    fn shrink_to_budgeted(
        &mut self,
        target: usize,
        payer: &mut CreditPayer<'_>,
        txn_charged: &mut u64,
    ) -> Result<()> {
        shrink_vec_budgeted(
            &mut self.bytes,
            target,
            &mut self.charged,
            txn_charged,
            payer,
            "a transaction's changes",
        )
    }

    fn push_put_unchecked_cap(&mut self, tree: u64, key: &[u8], value: &[u8]) -> Result<()> {
        let next = self.op_count.checked_add(1).ok_or(LimboError::TooBig)?;
        redo::encode_put_into(&mut self.bytes, tree, key, value)?;
        self.op_count = next;
        Ok(())
    }

    fn push_remove_unchecked_cap(&mut self, tree: u64, key: &[u8]) -> Result<()> {
        let next = self.op_count.checked_add(1).ok_or(LimboError::TooBig)?;
        redo::encode_remove_into(&mut self.bytes, tree, key)?;
        self.op_count = next;
        Ok(())
    }

    fn push_header_unchecked_cap(&mut self, meta: HeaderMetadata) -> Result<()> {
        let next = self.op_count.checked_add(1).ok_or(LimboError::TooBig)?;
        redo::encode_header_into(&mut self.bytes, meta)?;
        self.op_count = next;
        Ok(())
    }

    fn push_escrow_add_unchecked_cap(
        &mut self,
        tree: u64,
        key: &[u8],
        col_idx: u16,
        delta: i64,
    ) -> Result<()> {
        let next = self.op_count.checked_add(1).ok_or(LimboError::TooBig)?;
        redo::encode_escrow_add_into(&mut self.bytes, tree, key, col_idx, delta)?;
        self.op_count = next;
        Ok(())
    }
}

/// A read's view: the commits at or before `start`, and its own transaction's changes.
#[derive(Clone, Copy, Debug)]
pub struct Snapshot {
    pub start: Ts,
    own: Option<u64>,
}

impl Snapshot {
    /// Inactive placeholder snapshot for an idle recycled cursor (`VersionedCursor::rebind_idle`).
    #[inline]
    pub(crate) const fn idle() -> Self {
        Self {
            start: 0,
            own: None,
        }
    }

    /// This snapshot seeing only committed rows at `self.start` (excluding uncommitted own writes).
    #[inline]
    pub(super) const fn committed_only(self) -> Self {
        Self {
            start: self.start,
            own: None,
        }
    }
}

/// How a finalized [`Txn`]'s warm buffers are handled after commit or abort (`no-implicit-states`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScratchRecycle {
    /// Free all owned buffers and refund 100% of credit immediately.
    Drop,
    /// Pack warm buffers into a standalone [`TxnScratch`] returned to the caller.
    Extract,
    /// Reset buffers and park the credit lease directly inside the existing heap-allocated `Txn`
    /// so [`Clock::rebegin_in_place`] can reuse it with zero struct moves.
    KeepInPlace,
}

/// Reusable per-connection transaction scratch bundle holding a warm [`TxnArena`], [`CreditLease`],
/// and pooled commit buffers (`redo`, `changed`, recycled key buffers, `trees`, `locked`, `reads`)
/// across transactions (`Switch` reuse path). All retained capacities stay strictly accounted in
/// `budget` and contract adaptively via CLRS §17.4 / RFC 6298 §2.3 EWMA.
pub struct TxnScratch {
    budget: Option<Arc<BudgetInner>>,
    snap_workers: Option<Arc<WorkerTable>>,
    statuses: Option<Arc<TxnStatusTable>>,
    /// Unused leased transaction ID block `[tx_next, tx_end)` within one active `StatusSlab`.
    tx_next: u64,
    tx_end: u64,
    arena: Option<TxnArena<'static>>,
    lease: Option<CreditLease<'static>>,
    redo: RedoBuf,
    changed: Vec<(u64, Vec<u8>)>,
    changed_cap_charged: u64,
    key_pool: Vec<Vec<u8>>,
    key_pool_cap_charged: u64,
    key_pool_keys_charged: u64,
    trees: Vec<u64>,
    locked: Vec<LockedRow>,
    /// The charge for the capacity `locked` keeps: the next transaction's `locked_cap_charged`.
    locked_cap_charged: u64,
    reads: Reads,
    /// The charge for the capacity `trees` and `reads` keep: the next transaction's
    /// `read_bytes` starts at it.
    retained_charged: u64,
    ewma_redo_bytes: u64,
    ewma_changed_len: u64,
    ewma_key_bytes: u64,
    ewma_trees_len: u64,
    ewma_locked_len: u64,
    ewma_reads_len: u64,
    /// Weak handle to the owning [`Versioned::trees`] table carried across transactions so
    /// [`Txn::drop`] can release any remaining `RowidAllocator` active-user registrations with
    /// zero steady-state refcount traffic.
    rowid_table: Option<Weak<TreeTable<TreeSlotEntry>>>,
    /// Reusable flat-combiner waiter slot recycled across transactions on the same connection so
    /// steady-state combined commits allocate zero synchronization objects.
    commit_waiter: Option<Arc<CommitWaiter>>,
}

struct TxnScratchParts {
    budget: Option<Arc<BudgetInner>>,
    snap_workers: Option<Arc<WorkerTable>>,
    statuses: Option<Arc<TxnStatusTable>>,
    tx_next: u64,
    tx_end: u64,
    arena: Option<TxnArena<'static>>,
    lease: Option<CreditLease<'static>>,
    redo: RedoBuf,
    changed: Vec<(u64, Vec<u8>)>,
    changed_cap_charged: u64,
    key_pool: Vec<Vec<u8>>,
    key_pool_cap_charged: u64,
    key_pool_keys_charged: u64,
    trees: Vec<u64>,
    locked: Vec<LockedRow>,
    locked_cap_charged: u64,
    reads: Reads,
    retained_charged: u64,
    ewma_redo_bytes: u64,
    ewma_changed_len: u64,
    ewma_key_bytes: u64,
    ewma_trees_len: u64,
    ewma_locked_len: u64,
    ewma_reads_len: u64,
    rowid_table: Option<Weak<TreeTable<TreeSlotEntry>>>,
    commit_waiter: Option<Arc<CommitWaiter>>,
}

impl TxnScratch {
    /// Creates a warm scratch bundle bound to `budget`'s lock-free [`HierarchicalBudget`].
    pub fn new(budget: &Budget) -> Self {
        let cb = budget.credit_budget();
        let lease = cb.acquire_lease_shared().ok();
        Self {
            budget: Some(Arc::clone(&budget.inner)),
            snap_workers: None,
            statuses: None,
            tx_next: 0,
            tx_end: 0,
            arena: Some(TxnArena::new_shared(Arc::clone(cb))),
            lease,
            redo: RedoBuf::new(),
            changed: Vec::new(),
            changed_cap_charged: 0,
            key_pool: Vec::new(),
            key_pool_cap_charged: 0,
            key_pool_keys_charged: 0,
            trees: Vec::new(),
            locked: Vec::new(),
            locked_cap_charged: 0,
            reads: Reads::default(),
            retained_charged: 0,
            ewma_redo_bytes: 0,
            ewma_changed_len: 0,
            ewma_key_bytes: 0,
            ewma_trees_len: 0,
            ewma_locked_len: 0,
            ewma_reads_len: 0,
            rowid_table: None,
            commit_waiter: None,
        }
    }

    fn into_parts(mut self) -> TxnScratchParts {
        let budget = self.budget.take();
        let snap_workers = self.snap_workers.take();
        let statuses = self.statuses.take();
        let tx_next = std::mem::take(&mut self.tx_next);
        let tx_end = std::mem::take(&mut self.tx_end);
        let arena = self.arena.take();
        let lease = self.lease.take();
        let redo = std::mem::replace(&mut self.redo, RedoBuf::new());
        let changed = std::mem::take(&mut self.changed);
        let changed_cap_charged = std::mem::take(&mut self.changed_cap_charged);
        let key_pool = std::mem::take(&mut self.key_pool);
        let key_pool_cap_charged = std::mem::take(&mut self.key_pool_cap_charged);
        let key_pool_keys_charged = std::mem::take(&mut self.key_pool_keys_charged);
        let trees = std::mem::take(&mut self.trees);
        let locked = std::mem::take(&mut self.locked);
        let locked_cap_charged = std::mem::take(&mut self.locked_cap_charged);
        let reads = std::mem::take(&mut self.reads);
        let retained_charged = std::mem::take(&mut self.retained_charged);
        let rowid_table = self.rowid_table.take();
        let commit_waiter = self.commit_waiter.take();
        TxnScratchParts {
            budget,
            snap_workers,
            statuses,
            tx_next,
            tx_end,
            arena,
            lease,
            redo,
            changed,
            changed_cap_charged,
            key_pool,
            key_pool_cap_charged,
            key_pool_keys_charged,
            trees,
            locked,
            locked_cap_charged,
            reads,
            retained_charged,
            ewma_redo_bytes: self.ewma_redo_bytes,
            ewma_changed_len: self.ewma_changed_len,
            ewma_key_bytes: self.ewma_key_bytes,
            ewma_trees_len: self.ewma_trees_len,
            ewma_locked_len: self.ewma_locked_len,
            ewma_reads_len: self.ewma_reads_len,
            rowid_table,
            commit_waiter,
        }
    }

    /// Number of heap allocation/reallocation events performed inside the warmed arena so far.
    #[inline]
    #[must_use]
    pub fn arena_alloc_events(&self) -> u64 {
        self.arena.as_ref().map_or(0, TxnArena::alloc_events)
    }

    /// Current charged capacity bytes retained by the warmed arena.
    #[inline]
    #[must_use]
    pub fn arena_charged_bytes(&self) -> u64 {
        self.arena.as_ref().map_or(0, TxnArena::charged_bytes)
    }
}

impl Drop for TxnScratch {
    fn drop(&mut self) {
        if self.tx_next < self.tx_end {
            if let Some(ref statuses) = self.statuses {
                statuses.abandon_unused(self.tx_next, self.tx_end);
            }
            self.tx_next = self.tx_end;
        }
        // Free pooled buffers FIRST before releasing their charges to `HierarchicalBudget`.
        let redo_bytes = std::mem::take(&mut self.redo.bytes);
        let redo_charged = std::mem::take(&mut self.redo.charged);
        self.redo.op_count = 0;
        let changed = std::mem::take(&mut self.changed);
        let changed_cap_charged = std::mem::take(&mut self.changed_cap_charged);
        let key_pool = std::mem::take(&mut self.key_pool);
        let key_pool_cap_charged = std::mem::take(&mut self.key_pool_cap_charged);
        let key_pool_keys_charged = std::mem::take(&mut self.key_pool_keys_charged);
        let trees = std::mem::take(&mut self.trees);
        let locked = std::mem::take(&mut self.locked);
        let locked_cap_charged = std::mem::take(&mut self.locked_cap_charged);
        let reads = std::mem::take(&mut self.reads);
        let retained_charged = std::mem::take(&mut self.retained_charged);
        let arena = self.arena.take();
        drop(redo_bytes);
        drop(changed);
        drop(key_pool);
        drop(trees);
        drop(locked);
        drop(reads);
        drop(arena);
        let total = redo_charged
            .saturating_add(changed_cap_charged)
            .saturating_add(key_pool_cap_charged)
            .saturating_add(key_pool_keys_charged)
            .saturating_add(locked_cap_charged)
            .saturating_add(retained_charged);
        if total > 0 {
            if let Some(mut lease) = self.lease.take() {
                let _ = lease.resume();
                lease.release(total);
                drop(lease);
            } else if let Some(ref budget) = self.budget {
                budget.credit_budget().give(total);
            }
        }
    }
}

/// A transaction: its id, its snapshot, and the rows it changed, each once, in order. It ends by
/// [`Versioned::commit`] or [`Versioned::abort`]; after any error of a change, by `abort`.
pub struct Txn {
    pub id: u64,
    pub start: Ts,
    /// Highest snapshot timestamp this transaction has ever observed across `begin`, `renew`,
    /// and `follow`.
    max_seen: Ts,
    /// Monotonic per-transaction counter bumped on every mutation (`put`, `remove`, `rollback_to`)
    /// or snapshot shift (`renew`, `follow`) so cursors can detect self-writes in O(1).
    mutation_seq: u64,
    /// Its snapshot was pinned at `visible` without sealing the active parallel epoch (an
    /// autocommit blind write's, [`Clock::begin_with_scratch_unsealed`]): only such a snapshot
    /// may move forward before its first read or write ([`Txn::takes_unsealed_renewal`]); any
    /// other is fixed for the transaction's life, as REPEATABLE READ and SERIALIZABLE require.
    seal_deferred: bool,
    /// The newest commit the schema its statements were checked against can hold (lane
    /// g7s2-19, `AC-NS.2.1`): its start, or earlier, the newest commit published before its
    /// connection's pager began the read whose header its schema checks read
    /// ([`Txn::schema_seen_by`]). A commit that changed the catalog after it refuses its writes.
    schema_seen: Ts,
    /// Dedicated slot index inside `Clock::snap_workers` holding this transaction's watermark.
    snap_slot: usize,
    snap_workers: Option<Arc<WorkerTable>>,
    statuses: Option<Arc<TxnStatusTable>>,
    /// Remaining unused leased transaction IDs `[tx_next, tx_end)` within one active `StatusSlab`,
    /// carried across [`TxnScratch`] reuse so each writer thread owns a dedicated L1-local slab.
    tx_next: u64,
    tx_end: u64,
    finalized: bool,
    slot_released: bool,
    /// `Some` only for the cold overflow path when all [`status_max_slabs`] slabs are pinned;
    /// `None` in steady state (zero `Arc` cloning or dropping).
    overflow: Option<Arc<OverflowStates>>,
    changed: Vec<(u64, Vec<u8>)>,
    /// Exact backing-array byte capacity currently charged for `changed` (subtotal of `charged`).
    changed_cap_charged: u64,
    /// Recycled empty key buffers pooled across transactions in [`TxnScratch`] so steady-state
    /// commits avoid per-row `Vec<u8>` allocations; tracked separately from `Txn::charged` and
    /// strictly accounted in `HierarchicalBudget`.
    key_pool: Vec<Vec<u8>>,
    key_pool_cap_charged: u64,
    key_pool_keys_charged: u64,
    /// Learned per-transaction working-set EWMAs carried across [`TxnScratch`] reuses (RFC 6298).
    ewma_redo_bytes: u64,
    ewma_changed_len: u64,
    ewma_key_bytes: u64,
    ewma_trees_len: u64,
    ewma_locked_len: u64,
    ewma_reads_len: u64,
    /// Begin timestamp recorded only when `Clock::hot_keys` tracking is enabled (0 syscalls off).
    started_at: Option<Instant>,
    /// The trees it has changed a row of, each once, counted in [`Clock`]'s `writing` until it
    /// ends (G7 step 2, `AC-NS.2.1`). A rollback to a savepoint keeps them: counted a little
    /// longer, a summary is only built again.
    trees: Vec<u64>,
    /// The thread it first changed a row on, counted with it among each tree's writers (lane
    /// g7s2-17): a wait on that thread for the tree's writers is refused.
    writer: Option<std::thread::ThreadId>,
    /// Exact shard in `Clock::writing_shards` where `trees` were registered (ensures cross-thread
    /// `Txn` moves always decrement the matching shard).
    writing_shard: usize,
    /// Pure encoded `Op` stream in write order, capacity-charged inside `charged`
    /// (`docs/design/engine.md §16.1`).
    redo: RedoBuf,
    /// What it read through [`VTree::read`], [`VTree::read_range`] and [`Versioned::keep_read`]: its
    /// commit's validation.
    reads: Reads,
    /// Strong handle to the originating budget so a `Txn` outliving `Versioned::drop` keeps its
    /// live charges accounted in `Source` and drops free buffers before refunding. Moved back into
    /// [`TxnScratch`] on commit/abort without atomic refcount churn.
    budget: Option<Arc<BudgetInner>>,
    /// Lock-free worker credit lease (`credit_lease.rs`); when `None` (>max_workers concurrent
    /// transactions), falls back directly to lock-free `HierarchicalBudget` `Source::take`/`give`.
    credit_lease: Option<CreditLease<'static>>,
    /// Reusable contiguous scratch arena (`txn_arena.rs`) for buffered writes, O(1) savepoints,
    /// and atomic [`Op::Header`] updates.
    arena: Option<TxnArena<'static>>,
    /// Monotonic `pg_next_oid` high-water mark observed during this transaction (persists across
    /// savepoint rollback and abort per S1.5.4).
    pg_next_oid_high_water: u32,
    /// The snapshot its first surviving header write ([`Txn::set_header`]) was made against, kept
    /// across [`Clock::renew`] and [`Clock::follow`], which move its snapshot: another's header
    /// commit after it is a lost update its commit refuses.
    header_base: Option<Ts>,
    /// Canonical transaction ledger (`docs/design/engine.md §16.1, §16.4`):
    /// `charged == redo.charged + changed_cap_charged + sum(changed[i].1.capacity())`.
    charged: u64,
    /// Head-entry bytes charged through this transaction's [`CreditLease`] during `VTree::take`,
    /// folded into `lease.record_txn_footprint` so adaptive refill quanta cover version-head churn.
    head_bytes_charged: u64,
    /// The charge for its reads, plus, when it began from a [`TxnScratch`], the capacity that
    /// scratch's `reads` and `trees` kept.
    read_bytes: u64,
    rules: Rules,
    /// Whether its reads stand as PostgreSQL's SIREAD locks: kept past its commit for the SSI
    /// transactions concurrent with it, whatever validation its commit then takes (a SERIALIZABLE
    /// one's that changes the catalog is the database's, [`Txn::validate_fully`]).
    siread: bool,
    /// Where its running statement reads, kept open while the statement's changes are made against
    /// later commits ([`Clock::follow`]): `start` is then the newest it follows.
    reading: Option<Ts>,
    /// The rows [`VTree::lock`] took for it, in lock order, each by its entry in `changed` (so a
    /// rollback to a [`Savepoint`] drops the ones taken after it with them): one its statement
    /// then left as it was is put back as it was, unchanged, at its commit. Its capacity is
    /// charged in `locked_cap_charged`, never in `read_bytes`: a commit kept for its reads
    /// (`Committed::charge_bytes`) holds nothing of it.
    locked: Vec<LockedRow>,
    /// Exact backing-array byte capacity charged for `locked` (`capacity_bytes(&locked)`).
    locked_cap_charged: u64,
    /// The most rows `locked` held at once since its last finish: its commit's put-back clears
    /// `locked` and a rollback to a savepoint cuts it, so its length alone undercounts the
    /// transaction's locks for `ewma_locked_len`.
    locked_used: usize,
    /// Upper bound inside `changed` (`..fww_subsumed_end`) of keys inserted by
    /// `put_sorted_fresh_batch` / `put_sorted_fresh_rowid_batch` without recording a separate
    /// point read; `rollback_to` restores point reads for `sp.changed..fww_subsumed_end` before
    /// truncating writes so FWW-subsumed reads stay intact across subtransaction rollback.
    fww_subsumed_end: usize,
    /// Per-tree `RowidAllocator` active-user tracking (at most one entry per distinct table tree
    /// touched in this transaction). Each entry owns one `+1` count in that tree's
    /// `RowidAllocator::state` until released on commit, abort, savepoint rollback, or drop.
    rowid_trees: SmallVec<[RowidTreeTrack; ROWID_INLINE_TREES]>,
    /// Weak reference to [`Versioned::trees`] used only by [`Txn::drop`] if the transaction is
    /// dropped without passing through `commit`, `abort`, or `end_unwritten`.
    rowid_table: Option<Weak<TreeTable<TreeSlotEntry>>>,
    /// Metadata for fresh-insert cells stored inline in leaf pages (`INLINE_WRITER`) rather than
    /// `HeadShard`, strictly ascending by `changed_idx` (inline up to [`INLINE_WRITES_CAP`] for
    /// zero-alloc single-row autocommit; heap backing charged to `Budget` on spill).
    inline_writes: SmallVec<[InlineWriteLoc; INLINE_WRITES_CAP]>,
    /// Exact heap-backing byte charge for `inline_writes` when spilled past inline capacity.
    inline_writes_cap_charged: u64,
    /// Reusable flat-combiner waiter slot recycled through [`TxnScratch`].
    commit_waiter: Option<Arc<CommitWaiter>>,
    /// The escrow reservations it holds ([`Versioned::escrow_add`]), oldest first: committed at
    /// its commit timestamp; given back by its abort, a rollback to a [`Savepoint`] taken before
    /// them, or its drop. Each slot's history buffer charges its exact backing capacity to the
    /// store's budget.
    escrow: SmallVec<[EscrowEntry; ESCROW_INLINE]>,
    /// The budget charge for `escrow`'s heap buffer once it spills past [`ESCROW_INLINE`]: its
    /// capacity's entries ([`Txn::settle_escrow_capacity`]).
    escrow_cap_charged: u64,
    /// The escrow state of the store its reservations are held in ([`Versioned::escrow_add`]
    /// adopts its store's while it holds none).
    escrow_state: Option<Arc<EscrowState>>,
    /// Uncommitted bottom-up fresh tree builds staged on this transaction; published atomically
    /// on commit or reclaimed into `page_free_list` on rollback/abort/drop.
    staged_fresh: Vec<StagedFreshTree>,
    /// Shared page recycler attached only when staging a fresh tree build (zero `Arc` churn on
    /// regular transactions).
    page_free_list: Option<Arc<PageFreeList>>,
}

/// One escrow reservation a transaction holds: its slot, and the delta whose headroom the slot
/// holds for it.
#[derive(Clone, Copy, Debug)]
struct EscrowEntry {
    slot: EscrowSlotId,
    delta: i64,
}

/// Inline capacity for [`Txn::escrow`]: `4 * size_of::<EscrowEntry>() == 64` bytes, one
/// `x86_64` cache line (Intel Optimization Reference Manual), as `INLINE_WRITES_CAP` is sized.
const ESCROW_INLINE: usize = 4;

/// Inline capacity for [`Txn::inline_writes`], derived from 128-byte cache-line geometry
/// (`4 * size_of::<InlineWriteLoc>() <= 128B`, matching [`ROWID_INLINE_TREES`]).
const INLINE_WRITES_CAP: usize = 4;

/// Location metadata for one inline-writer fresh insert inside [`Txn::changed`].
#[derive(Clone, Copy, Debug)]
struct InlineWriteLoc {
    changed_idx: usize,
    open_shard: u32,
    hint: InlineStampHint,
}

/// Inline capacity for per-transaction touched table-tree rowid tracking and savepoint marks.
/// Derived from cache-line geometry (`4 * size_of::<RowidTreeTrack>() <= 128B`, one Apple Silicon
/// L1 cache line) so 1 primary table plus up to 3 secondary/FK/trigger tables stay inline with
/// zero heap allocation, spilling transparently to heap for wider DDL/multi-table transactions.
const ROWID_INLINE_TREES: usize = 4;

/// Allocator baseline observed when a transaction first registered on a table tree.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RowidBaseline {
    /// The allocator was not yet [`RowidSeeding::Ready`] when this transaction entered.
    Uninitialized,
    /// The allocator was seeded with `max_rowid == max` when this transaction entered.
    Initialized(i64),
}

/// O(1)-per-tree tracking entry for one table tree whose `RowidAllocator` this transaction
/// registered on. Owns exactly one active-user count in `RowidAllocator::shards[shard]`.
#[derive(Clone, Copy, Debug)]
struct RowidTreeTrack {
    tree_id: u64,
    shard: usize,
    baseline: RowidBaseline,
    max_touched: Option<i64>,
    has_bump: bool,
}

impl RowidTreeTrack {
    #[inline]
    fn record(&mut self, rowid: i64, bumped: bool) {
        self.max_touched = Some(self.max_touched.map_or(rowid, |m| m.max(rowid)));
        if bumped {
            self.has_bump = true;
        }
    }

    #[inline]
    fn has_bump_at(baseline: RowidBaseline, saved_max: Option<i64>) -> bool {
        match (baseline, saved_max) {
            (RowidBaseline::Initialized(init), Some(saved)) => saved > init,
            // Found unseeded, any rowid it touched seeded the allocator or sits in a shard's
            // observed rowids, either of which its rollback must undo.
            (RowidBaseline::Uninitialized, Some(_)) => true,
            (_, None) => false,
        }
    }
}

/// Per-tree savepoint snapshot for the first [`ROWID_INLINE_TREES`] tracked trees.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct RowidTreeMark {
    tree_id: u64,
    max_touched: Option<i64>,
}

impl RowidTreeMark {
    const EMPTY: Self = Self {
        tree_id: 0,
        max_touched: None,
    };
}

/// How a transaction is isolated where it is not the database's default (docs/design/postgres.md
/// section 8): the validation its commit is checked by, and whether a row another open
/// transaction has changed refuses it or makes it wait. A session of the PostgreSQL dialect
/// chooses them by its isolation level ([`super::switch::Level`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct Rules {
    /// The validation of its commit: the database's when none.
    pub validation: Option<Validation>,
    /// Whether a row of another's keeps its statement waiting (`RowTaken`) rather than refusing
    /// its transaction (`WriteWriteConflict`).
    pub waits: bool,
    /// Whether its statement goes on with the newest version of a row that a commit since the
    /// statement's snapshot changed (READ COMMITTED's, rechecked: [`VTree::lock`]), rather than
    /// being refused it.
    pub follows: bool,
}

/// What [`VTree::lock`] took: the version its statement's snapshot saw, or a later one, which may
/// have removed the row.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Locked {
    Held,
    Moved { removed: bool },
}

/// How a database validates a commit (decision 5). Each one is the floor, snapshot isolation with
/// the first writer winning, and what it adds; G8 step 1 measures the three that make it
/// serializable against each other on the same commit path, and keeps one.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum Validation {
    /// Nothing: snapshot isolation, which allows write skew. The Elle checks' control, set by
    /// [`Versioned::with_validation`], which the Elle checks, this file's tests and the validations'
    /// bench (`amphora-bench --cc`) call on a storage of their own; and a transaction's own, from a
    /// session's level (`Rules`, docs/design/postgres.md section 8). SQL's storage
    /// (`durable::Database`, through the switch) is never opened with it. Its gap (lane g7s2-18,
    /// `AC-NS.2.1`): a `CREATE INDEX` that read its table while a writer of the table committed
    /// beside it is not refused here, and its index lacks that writer's rows; every other
    /// validation refuses it, and a session's transaction that changes the catalog takes the
    /// database's validation ([`Txn::validate_fully`]).
    Snapshot,
    /// Precision locking as HyPer adapts it (Neumann, Mühlbauer, Kemper, SIGMOD 2015): a
    /// transaction that wrote checks the rows and spans it read against the rows written by the
    /// commits since its snapshot; any match refuses it. One that only read commits as of its
    /// snapshot, unchecked.
    #[default]
    Precision,
    /// Serializable snapshot isolation as PostgreSQL makes it (Cahill, Röhm, Fekete, SIGMOD 2008;
    /// Ports, Grittner, PVLDB 5(12), 2012): read-write antidependencies among concurrent
    /// transactions, refusing one only where it would complete a dangerous structure
    /// `in -> pivot -> out` whose `out` committed first (before its snapshot, for a read-only
    /// `in`). The reads of each commit it validates are kept while a concurrent transaction is
    /// open. PostgreSQL's SERIALIZABLE ([`super::switch::Level`]).
    Ssi,
    /// Optimistic validation as Silo makes it (Tu, Zheng, Kohler, Liskov, Madden, SOSP 2013): each
    /// row read is checked in its tree, by the version its head names, for a commit since the
    /// snapshot; each span is read again for one (Silo's node set, at row grain: an open writer's
    /// in-place change moves a leaf's version, which would refuse its own readers). Nothing is
    /// kept between commits.
    Occ,
}

/// Inline key storage for transaction read-set and validation write-set tracking: avoids per-key
/// heap allocations for 8-byte rowids and short composite index keys while spilling transparently
/// for long keys.
type ReadKey = SmallVec<[u8; 24]>;

#[inline]
fn tree_bit(tree: u64) -> u64 {
    1u64 << (tree & 63)
}

/// Exact sorted-set intersection over `(tree, key)` runs belonging to one tree, using O(1)
/// min/max bounding-box rejection followed by whichever of binary search (`O(min * log max)`) or
/// two-pointer merge (`O(a + b)`) performs fewer comparisons (zero picked constants, zero heap
/// allocations).
#[inline]
fn sorted_slices_intersect(
    a: &[(u64, ReadKey)],
    b: &[(u64, ReadKey)],
    cmp: impl Fn(&[u8], &[u8]) -> Order,
) -> bool {
    let (Some((_, a_first)), Some((_, a_last))) = (a.first(), a.last()) else {
        return false;
    };
    let (Some((_, b_first)), Some((_, b_last))) = (b.first(), b.last()) else {
        return false;
    };
    if cmp(a_last, b_first) == Order::Less || cmp(b_last, a_first) == Order::Less {
        return false;
    }
    let (small, large) = if a.len() <= b.len() { (a, b) } else { (b, a) };
    let log2_large = usize::try_from(usize::BITS.saturating_sub(large.len().leading_zeros()))
        .unwrap_or(1)
        .max(1);
    if small.len().saturating_mul(log2_large) < small.len().saturating_add(large.len()) {
        for (_, sk) in small {
            if large.binary_search_by(|(_, lk)| cmp(lk, sk)).is_ok() {
                return true;
            }
        }
        return false;
    }
    let mut i = 0usize;
    let mut j = 0usize;
    while let (Some((_, ak)), Some((_, bk))) = (a.get(i), b.get(j)) {
        match cmp(ak, bk) {
            Order::Equal => return true,
            Order::Less => i = i.saturating_add(1),
            Order::Greater => j = j.saturating_add(1),
        }
    }
    false
}

/// Checks whether any key in sorted single-tree slice `writes` falls within inclusive span
/// `[from, to]` in `O(log writes.len())` via `partition_point`.
#[inline]
fn sorted_writes_hit_span(
    writes: &[(u64, ReadKey)],
    from: Option<&[u8]>,
    to: Option<&[u8]>,
    cmp: impl Fn(&[u8], &[u8]) -> Order,
) -> bool {
    if writes.is_empty() {
        return false;
    }
    let idx = match from {
        None => 0,
        Some(lo) => writes.partition_point(|(_, wk)| cmp(wk, lo) == Order::Less),
    };
    let Some((_, wk)) = writes.get(idx) else {
        return false;
    };
    to.is_none_or(|hi| cmp(wk, hi) != Order::Greater)
}

/// Sorts `(tree, key)` entries in place by `tree` and then each tree's own key order (skipping
/// already-sorted runs in O(N)), falling back to lexicographical byte order if a tree was
/// dropped.
fn sort_tree_key_pairs(v: &Versioned, pairs: &mut [(u64, ReadKey)]) {
    if pairs.len() <= 1 {
        return;
    }
    if !pairs.is_sorted_by_key(|(t, _)| *t) {
        pairs.sort_unstable_by_key(|(t, _)| *t);
    }
    let mut start = 0usize;
    while let Some(&(tree, _)) = pairs.get(start) {
        let mut end = start.saturating_add(1);
        while pairs.get(end).is_some_and(|(t, _)| *t == tree) {
            end = end.saturating_add(1);
        }
        if end.saturating_sub(start) > 1 {
            if let Some(run) = pairs.get_mut(start..end) {
                let sorted_in_tree = v.with_tree_slot_unpinned(tree, |t| {
                    if t.tree.is_byte_order() {
                        if !run.is_sorted_by(|a, b| a.1.as_slice() <= b.1.as_slice()) {
                            run.sort_unstable_by(|a, b| a.1.as_slice().cmp(b.1.as_slice()));
                        }
                    } else {
                        let cmp = t.tree.compare();
                        if !run.is_sorted_by(|a, b| cmp(&a.1, &b.1) != Order::Greater) {
                            run.sort_unstable_by(|a, b| cmp(&a.1, &b.1));
                        }
                    }
                    Ok(())
                });
                if sorted_in_tree.is_none()
                    && !run.is_sorted_by(|a, b| a.1.as_slice() <= b.1.as_slice())
                {
                    run.sort_unstable_by(|a, b| a.1.as_slice().cmp(b.1.as_slice()));
                }
            }
        }
        start = end;
    }
}

/// What a transaction read: rows by key, and spans of keys, each in its tree.
#[derive(Default)]
struct Reads {
    points: Vec<(u64, ReadKey)>,
    spans: Vec<Span>,
    /// Bitmask of `tree & 63` over all entries in `points` and `spans` for 1-instruction
    /// disjoint-tree pruning during validation.
    tree_mask: u64,
    /// Bitmask of `tree & 63` over `whole_trees`: a negative prefilter only, since trees `1` and
    /// `65` share a bit.
    whole_mask: u64,
    /// The trees a span from the least key to the greatest covers (`AC-NS.2.1`): exact
    /// membership for [`Reads::whole`], so each kept read costs O(1) however many spans are kept.
    /// Its capacity is charged with the reads' buffers ([`whole_set_bytes`]).
    whole_trees: FxHashSet<u64>,
    /// True once `points` has been sorted by `(tree, t.tree.compare())` prior to validation.
    points_sorted: bool,
    /// Whether a read went unkept: the budget refused even the whole-tree span after the
    /// narrower reads were let go ([`Reads::keep`]), so these reads no longer stand for what the
    /// transaction read, and a commit that validates by them refuses (decision 5).
    lost: bool,
    /// The most reads held before a [`Reads::clear`] since the scratch last sampled it: the
    /// transaction's read-set size for the pooled buffers' EWMA contraction.
    used: usize,
    /// Entries [`Reads::whole`] examined: its work, counted for its O(1) bound (`AC-NS.2.1`).
    #[cfg(test)]
    whole_probes: std::sync::atomic::AtomicU64,
}

/// A read [`Reads::keep`] keeps, borrowed: its keys are copied only once it is kept.
enum Kept<'k> {
    /// The lookup of one key.
    Point(&'k [u8]),
    /// The keys from `from` to `to`, both included (none: from the least, to the greatest).
    Span {
        from: Option<&'k [u8]>,
        to: Option<&'k [u8]>,
    },
    /// The last kept span, of the same tree, grown to `end`: ahead (its `to`) or behind (its
    /// `from`).
    Join { ahead: bool, end: Option<&'k [u8]> },
}

/// The bytes a span read from `from` to `to` keeps.
fn span_bytes(from: Option<&[u8]>, to: Option<&[u8]>) -> u64 {
    let ends = from
        .map_or(0, <[u8]>::len)
        .saturating_add(to.map_or(0, <[u8]>::len));
    u64::try_from(size_of::<Span>().saturating_add(ends)).unwrap_or(u64::MAX)
}

/// The keys of a tree from `from` to `to`, both included (none: from the least, to the greatest).
struct Span {
    tree: u64,
    from: Option<ReadKey>,
    to: Option<ReadKey>,
}

/// Bytes a `FxHashSet<u64>` of `capacity` holds: the buckets hashbrown gives that capacity
/// ([`swiss_buckets`]), each a `u64` and one control byte, plus one SIMD group of trailing control
/// bytes, 16 on SSE2, the widest (hashbrown `raw/mod.rs`, `Group::WIDTH`).
fn whole_set_bytes(capacity: usize) -> u64 {
    if capacity == 0 {
        return 0;
    }
    let buckets = swiss_buckets(capacity).unwrap_or(usize::MAX);
    let bytes = buckets
        .saturating_mul(size_of::<u64>().saturating_add(1))
        .saturating_add(size_of::<u128>());
    u64::try_from(bytes).unwrap_or(u64::MAX)
}

impl Reads {
    /// Whether the whole of tree `tree` is read: no narrower read of it needs keeping. O(1):
    /// `whole_mask` rules most trees out in one instruction and `whole_trees` decides the rest.
    #[inline]
    fn whole(&self, tree: u64) -> bool {
        if (self.whole_mask & tree_bit(tree)) == 0 {
            return false;
        }
        #[cfg(test)]
        self.whole_probes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.whole_trees.contains(&tree)
    }

    /// Room in `whole_trees` for one more tree, taken before a read that makes a tree whole
    /// changes anything, so a refusal leaves the reads as they were. The set's capacity is charged
    /// as the points' and spans' capacity is: the span itself at its read, the buffers' slack when
    /// the transaction ends ([`Reads::capacity_bytes`]).
    fn reserve_whole(&mut self) -> Result<()> {
        self.whole_trees
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)
    }

    /// Records that a kept span covers the whole of `tree`, in room [`Reads::reserve_whole`] took.
    fn note_whole(&mut self, tree: u64) {
        self.whole_trees.insert(tree);
        self.whole_mask |= tree_bit(tree);
    }

    /// Whether keeping `read` leaves a span of its tree from the least key to the greatest: a
    /// scan of both ends, or a walk whose joined ends reach both.
    fn makes_whole(&self, read: &Kept<'_>) -> bool {
        match read {
            Kept::Point(_) => false,
            Kept::Span { from, to } => from.is_none() && to.is_none(),
            Kept::Join { ahead, end } => {
                end.is_none()
                    && self.spans.last().is_some_and(|last| {
                        if *ahead {
                            last.from.is_none()
                        } else {
                            last.to.is_none()
                        }
                    })
            }
        }
    }

    fn add(&mut self, tree: u64, read: Kept<'_>) {
        match read {
            Kept::Point(key) => self.push_point(tree, key),
            Kept::Span { from, to } => self.spans.push(Span {
                tree,
                from: from.map(ReadKey::from_slice),
                to: to.map(ReadKey::from_slice),
            }),
            Kept::Join { ahead, end } => {
                if let Some(last) = self.spans.last_mut() {
                    let slot = if ahead { &mut last.to } else { &mut last.from };
                    match (slot.as_mut(), end) {
                        (Some(buf), Some(bytes)) => {
                            buf.clear();
                            buf.extend_from_slice(bytes);
                        }
                        (_, Some(bytes)) => *slot = Some(ReadKey::from_slice(bytes)),
                        (_, None) => *slot = None,
                    }
                }
            }
        }
    }

    /// Keeps a read the budget lets it keep; past it, every read of `tree` becomes the whole tree
    /// (PostgreSQL's escalation of predicate locks to the relation: a superset of what was read,
    /// so a validation refuses at least what it would have). `bytes` charged via lock-free `payer`.
    /// Room for a whole tree is taken before anything changes: a refusal changes nothing.
    fn keep(
        &mut self,
        payer: &mut CreditPayer<'_>,
        bytes: &mut u64,
        tree: u64,
        size: usize,
        read: Kept<'_>,
    ) -> Result<()> {
        if self.lost || self.whole(tree) {
            return Ok(());
        }
        let whole = self.makes_whole(&read);
        if whole {
            self.reserve_whole()?;
        }
        match payer.reserve("a transaction's reads", size) {
            Ok(n) => {
                self.add(tree, read);
                self.tree_mask |= tree_bit(tree);
                *bytes = bytes.saturating_add(n);
                if whole {
                    self.note_whole(tree);
                }
                Ok(())
            }
            Err(LimboError::MemoryBudget(_)) => {
                self.reserve_whole()?;
                let mut freed = 0u64;
                self.points.retain(|(t, k)| {
                    if *t == tree {
                        freed = freed.saturating_add(point_bytes(k));
                    }
                    *t != tree
                });
                self.spans.retain(|s| {
                    if s.tree == tree {
                        freed = freed.saturating_add(s.bytes());
                    }
                    s.tree != tree
                });
                payer.release(freed);
                *bytes = bytes.saturating_sub(freed);
                let whole = Span {
                    tree,
                    from: None,
                    to: None,
                };
                let n = match payer.reserve("a transaction's reads", size_of::<Span>()) {
                    Ok(n) => n,
                    Err(e) => {
                        self.lost = true;
                        return Err(e);
                    }
                };
                self.spans.push(whole);
                self.tree_mask |= tree_bit(tree);
                *bytes = bytes.saturating_add(n);
                self.note_whole(tree);
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    fn is_empty(&self) -> bool {
        self.points.is_empty() && self.spans.is_empty()
    }

    #[inline]
    fn push_point(&mut self, tree: u64, key: &[u8]) {
        self.points.push((tree, ReadKey::from_slice(key)));
        self.points_sorted = false;
    }

    /// Prepares `points` in `(tree, tree_order)` order once off-lock prior to validation.
    fn prepare_sorted(&mut self, v: &Versioned) {
        if !self.points_sorted {
            sort_tree_key_pairs(v, &mut self.points);
            self.points_sorted = true;
        }
    }

    /// Empties the reads, keeping the buffers' capacity, and records how many there were.
    fn clear(&mut self) {
        self.used = self
            .used
            .max(self.points.len().saturating_add(self.spans.len()));
        self.points.clear();
        self.spans.clear();
        self.whole_trees.clear();
        self.tree_mask = 0;
        self.whole_mask = 0;
        self.points_sorted = false;
        self.lost = false;
    }

    /// Bytes the emptied buffers still hold.
    fn capacity_bytes(&self) -> u64 {
        capacity_bytes(&self.points)
            .saturating_add(capacity_bytes(&self.spans))
            .saturating_add(whole_set_bytes(self.whole_trees.capacity()))
    }

    /// Whether these reads hold any point or span on `tree` (1-instruction bitmask check).
    #[inline]
    fn may_cover(&self, tree: u64) -> bool {
        (self.tree_mask & tree_bit(tree)) != 0
    }

    /// Whether these reads intersect any key in `sorted_writes` (which must be sorted by
    /// `(tree, t.tree.compare())`), looking up each distinct intersecting tree at most once and
    /// using O(1) range bounding-box rejection, exact sorted point intersection, and `O(S log W)`
    /// span checks with zero false negatives and zero Bloom saturation.
    fn intersects_sorted_writes(
        &self,
        v: &Versioned,
        sorted_writes: &[(u64, ReadKey)],
        guard: &EpochGuard<'_>,
    ) -> Result<bool> {
        if sorted_writes.is_empty() || self.is_empty() {
            return Ok(false);
        }
        let has_points = !self.points.is_empty();
        let has_spans = !self.spans.is_empty();
        let mut w_start = 0usize;
        while let Some(&(tree, _)) = sorted_writes.get(w_start) {
            let mut w_end = w_start.saturating_add(1);
            while sorted_writes.get(w_end).is_some_and(|(t, _)| *t == tree) {
                w_end = w_end.saturating_add(1);
            }
            if self.may_cover(tree) {
                let w_slice = sorted_writes.get(w_start..w_end).unwrap_or(&[]);
                let hit = v.with_tree_order_pinned(tree, guard, |t| {
                    let byte_order = t.tree.is_byte_order();
                    if has_points {
                        if self.points_sorted {
                            let p_start = self.points.partition_point(|(pt, _)| *pt < tree);
                            let p_tail = self.points.get(p_start..).unwrap_or(&[]);
                            let p_len = p_tail.partition_point(|(pt, _)| *pt == tree);
                            let p_slice = p_tail.get(..p_len).unwrap_or(&[]);
                            if !p_slice.is_empty() {
                                let matched = if byte_order {
                                    sorted_slices_intersect(p_slice, w_slice, |a, b| a.cmp(b))
                                } else {
                                    let cmp = t.tree.compare();
                                    sorted_slices_intersect(p_slice, w_slice, |a, b| cmp(a, b))
                                };
                                if matched {
                                    return Ok(true);
                                }
                            }
                        } else if byte_order {
                            for (pt, pk) in &self.points {
                                if *pt == tree
                                    && w_slice
                                        .binary_search_by(|(_, wk)| wk.as_slice().cmp(pk))
                                        .is_ok()
                                {
                                    return Ok(true);
                                }
                            }
                        } else {
                            let cmp = t.tree.compare();
                            for (pt, pk) in &self.points {
                                if *pt == tree
                                    && w_slice.binary_search_by(|(_, wk)| cmp(wk, pk)).is_ok()
                                {
                                    return Ok(true);
                                }
                            }
                        }
                    }
                    if has_spans {
                        if byte_order {
                            for s in &self.spans {
                                if s.tree == tree
                                    && sorted_writes_hit_span(
                                        w_slice,
                                        s.from.as_deref(),
                                        s.to.as_deref(),
                                        |a, b| a.cmp(b),
                                    )
                                {
                                    return Ok(true);
                                }
                            }
                        } else {
                            let cmp = t.tree.compare();
                            for s in &self.spans {
                                if s.tree == tree
                                    && sorted_writes_hit_span(
                                        w_slice,
                                        s.from.as_deref(),
                                        s.to.as_deref(),
                                        |a, b| cmp(a, b),
                                    )
                                {
                                    return Ok(true);
                                }
                            }
                        }
                    }
                    Ok(false)
                })?;
                if hit {
                    return Ok(true);
                }
            }
            w_start = w_end;
        }
        Ok(false)
    }

    /// Whether these reads cover any tree in `whole_trees` (point read, span read, or whole-tree
    /// read), used for O(1) serializability validation against [`FreshTreeBuilder`] commits.
    fn intersects_whole_trees(&self, whole_trees: &[u64]) -> bool {
        if whole_trees.is_empty() || self.is_empty() {
            return false;
        }
        for &tree in whole_trees {
            if !self.may_cover(tree) {
                continue;
            }
            if self.points.iter().any(|(t, _)| *t == tree)
                || self.spans.iter().any(|s| s.tree == tree)
                || ((self.whole_mask & tree_bit(tree)) != 0 && self.whole_trees.contains(&tree))
            {
                return true;
            }
        }
        false
    }
}

/// The bytes a row read keeps (its key and its entry).
fn point_bytes(key: &[u8]) -> u64 {
    u64::try_from(size_of::<(u64, ReadKey)>().saturating_add(key.len())).unwrap_or(u64::MAX)
}

impl Span {
    /// The bytes a span read keeps.
    fn bytes(&self) -> u64 {
        span_bytes(self.from.as_deref(), self.to.as_deref())
    }
}

/// Inline-first sorted write-set storage (`data-structures-first`): single-row commits (`b = 1`)
/// live inline in `One` with zero heap allocations; multi-row commits spill cleanly to `Many`.
#[derive(Default)]
enum KeptWrites {
    #[default]
    Empty,
    One((u64, ReadKey)),
    Many(Vec<(u64, ReadKey)>),
}

impl KeptWrites {
    #[inline]
    fn as_slice(&self) -> &[(u64, ReadKey)] {
        match self {
            Self::Empty => &[],
            Self::One(pair) => std::slice::from_ref(pair),
            Self::Many(vec) => vec.as_slice(),
        }
    }

    #[inline]
    fn heap_bytes(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One((_, k)) => k.len().saturating_sub(24),
            Self::Many(vec) => vec.iter().fold(0usize, |n, (_, k)| {
                n.saturating_add(size_of::<(u64, ReadKey)>())
                    .saturating_add(k.len().saturating_sub(24))
            }),
        }
    }
}

/// Redo payload passed into [`Versioned::commit_logged_fast_in_place`] for parallel/flat-combined
/// commits (`durable.rs`). Borrows caller stack scratch so `size_of::<FastRedoPayload<'_>>() == 16`
/// (zero 280-byte enum stack moves on `FastRedoPayload::Raw`).
#[derive(Clone, Copy)]
pub(crate) enum FastRedoPayload<'a> {
    /// Read directly from `txn.redo.as_bytes()` with zero copy or heap allocation.
    Raw,
    /// Small LZ4-compressed frame payload borrowed from caller stack scratch.
    Slice(&'a [u8]),
}

/// Per-commit options for [`Versioned::commit_logged_fast_in_place`].
#[derive(Clone, Copy)]
pub(crate) struct FastCommitOpts {
    pub(crate) recycle: ScratchRecycle,
    pub(crate) defer_visible: bool,
    pub(crate) fixed_lane: Option<LaneId>,
}

/// Validation commit history guarded by `Versioned::recent`, tracking the exact count of kept
/// commits with non-empty or unkept read sets so read-free/FWW-subsumed writers validate in O(1).
#[derive(Default)]
struct RecentLog {
    commits: VecDeque<Committed>,
    with_reads: usize,
}

impl RecentLog {
    #[inline]
    fn push_back(&mut self, c: Committed) {
        if !c.reads.is_empty() || c.reads_unkept {
            self.with_reads = self.with_reads.saturating_add(1);
        }
        self.commits.push_back(c);
    }

    #[inline]
    fn pop_front(&mut self) -> Option<Committed> {
        let c = self.commits.pop_front()?;
        if !c.reads.is_empty() || c.reads_unkept {
            self.with_reads = self.with_reads.saturating_sub(1);
        }
        Some(c)
    }

    #[inline]
    fn front(&self) -> Option<&Committed> {
        self.commits.front()
    }

    #[inline]
    fn len(&self) -> usize {
        self.commits.len()
    }

    #[inline]
    fn iter(&self) -> std::collections::vec_deque::Iter<'_, Committed> {
        self.commits.iter()
    }
}

struct PublishCommitInput<'a> {
    txn_id: u64,
    start: Ts,
    schema_seen: Ts,
    eff_validation: Validation,
    has_changes: bool,
    changes_catalog: bool,
    overflow: Option<&'a Arc<OverflowStates>>,
    rowid_trees: &'a [(u64, Option<i64>)],
    reads: &'a mut Reads,
    read_bytes: u64,
    prepared_writes: &'a mut KeptWrites,
    whole_write_trees: &'a [u64],
    txn_write_mask: u64,
}

struct PublishBatchCtx<'a> {
    batch_ts: &'a mut Ts,
    recent: &'a mut RecentLog,
    committed_rowids: &'a mut SmallVec<[(u64, i64); 8]>,
    batch_freed: &'a mut u64,
    batch_cat_epoch: u64,
    validated_tree: Option<u64>,
    /// Highest commit timestamp published via the parallel lock-free path (`0` if none since last
    /// `oldest_txn` catch-up), sampled once per exclusive batch under `publish_gate.write()`.
    parallel_max_ts: Ts,
    /// Scratch descender for tree-side read-set validation against parallel commits.
    descender: &'a mut Descender,
}

/// Options forwarded into [`Versioned::commit_logged_inner`].
struct CommitInnerOpts<'s> {
    recycle: ScratchRecycle,
    scratch_out: Option<&'s mut Option<TxnScratch>>,
    defer_visible: bool,
}

/// Result of a fused single-tree parallel epoch commit inside [`Versioned::commit_logged_inner`].
struct FusedParallelCommit {
    ts: Ts,
    lane: LaneId,
    rowid_res: Result<()>,
    stamp_res: Result<()>,
}

/// Target sink for [`Versioned::commit_logged_inner`]: standard redo-only OLTP commits coalesce
/// through the built-in flat combiner under the ONE `Clock::publish` + `recent` lock and append
/// redo bytes in parallel off-lock under `Redo`'s `in_flight` prefix fence; DDL, atomic header
/// updates, column feeds, OCC, and generic callers execute through the exact same
/// `publish_one_commit_locked` helper.
enum CommitLogTarget<'a, P, F> {
    RedoFast {
        redo: &'a Arc<Redo>,
        fixed_lane: Option<LaneId>,
        frame: PreparedFrame,
        payload: FastRedoPayload<'a>,
    },
    Custom {
        prepared: P,
        log: F,
    },
}

/// Compact zero-`Txn`-copy request submitted into a cache-line-padded [`CommitSlot`].
/// Caller keeps `Txn`, `PreparedFrame`, and `FastRedoPayload` on its own stack and appends redo
/// bytes in parallel off `Clock::publish` once `(ts, lane, turn)` is assigned.
struct FastPublishReq {
    txn_id: u64,
    start: Ts,
    schema_seen: Ts,
    eff_validation: Validation,
    has_changes: bool,
    changes_catalog: bool,
    reads: Reads,
    read_bytes: u64,
    prepared_writes: KeptWrites,
    write_tree_mask: u64,
    rowid_trees: SmallVec<[(u64, Option<i64>); 2]>,
    redo: Arc<Redo>,
    fixed_lane: Option<LaneId>,
    /// Present only for >64-thread overflow submissions; 64-slot fast path delivers directly into
    /// the caller's dedicated `CommitSlot` via atomic stores with zero mutex locks.
    waiter: Option<Arc<CommitWaiter>>,
}

struct WaiterOutcome {
    result: Result<(Ts, LaneId, usize)>,
}

const SLOT_IDLE: u8 = 0;
const SLOT_SUBMITTED: u8 = 1;
const SLOT_DONE: u8 = 2;
const SLOT_PARKED: u8 = 3;

/// Number of cache-line-padded fast-path slots in [`CommitCombiner`], matching the 64-bit
/// `AtomicU64` pending bitmask (threads beyond 64 concurrent committers spill cleanly to
/// `overflow`).
const COMBINER_SLOTS: usize = u64::BITS as usize;

#[inline]
fn pack_lane_turn(lane: LaneId, turn: usize) -> u64 {
    let lane_u64 = u64::try_from(lane.index()).unwrap_or(0);
    let turn_bit = u64::try_from(turn & 1).unwrap_or(0);
    (lane_u64 << 1) | turn_bit
}

#[inline]
fn unpack_lane_turn(packed: u64) -> (LaneId, usize) {
    let turn = usize::try_from(packed & 1).unwrap_or(0);
    let lane_idx = usize::try_from(packed >> 1).unwrap_or(0);
    (LaneId::from_index(lane_idx), turn)
}

struct CommitWaiter {
    state: AtomicU8,
    outcome: parking_lot::Mutex<Option<WaiterOutcome>>,
    cv: parking_lot::Condvar,
}

impl CommitWaiter {
    fn new() -> Self {
        Self {
            state: AtomicU8::new(SLOT_IDLE),
            outcome: parking_lot::Mutex::new(None),
            cv: parking_lot::Condvar::new(),
        }
    }

    fn reset(&self) {
        self.state.store(SLOT_SUBMITTED, Ordering::Release);
    }

    fn deliver(&self, outcome: WaiterOutcome) {
        *self.outcome.lock() = Some(outcome);
        let prev = self.state.swap(SLOT_DONE, Ordering::AcqRel);
        if prev == SLOT_PARKED {
            let _g = self.outcome.lock();
            self.cv.notify_one();
        }
    }

    fn wait(&self, versioned: &Versioned) -> WaiterOutcome {
        loop {
            let deadline = versioned.combiner.spin_deadline();
            let mut spin = 0usize;
            loop {
                if self.state.load(Ordering::Acquire) == SLOT_DONE {
                    if let Some(out) = self.outcome.lock().take() {
                        self.state.store(SLOT_IDLE, Ordering::Release);
                        return out;
                    }
                }
                if !versioned.combiner.combiner_active.load(Ordering::Acquire)
                    && versioned
                        .combiner
                        .combiner_active
                        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    versioned.drain_combiner_slots();
                    if self.state.load(Ordering::Acquire) == SLOT_DONE {
                        if let Some(out) = self.outcome.lock().take() {
                            self.state.store(SLOT_IDLE, Ordering::Release);
                            return out;
                        }
                    }
                }
                if (spin & 63) == 63 && CommitCombiner::spin_expired(deadline) {
                    break;
                }
                std::hint::spin_loop();
                spin = spin.wrapping_add(1);
            }
            let mut guard = self.outcome.lock();
            if let Some(out) = guard.take() {
                self.state.store(SLOT_IDLE, Ordering::Release);
                return out;
            }
            versioned
                .combiner
                .parked_count
                .fetch_add(1, Ordering::SeqCst);
            if self
                .state
                .compare_exchange(
                    SLOT_SUBMITTED,
                    SLOT_PARKED,
                    Ordering::SeqCst,
                    Ordering::Acquire,
                )
                .is_err()
            {
                versioned
                    .combiner
                    .parked_count
                    .fetch_sub(1, Ordering::SeqCst);
                continue;
            }
            if !versioned.combiner.combiner_active.load(Ordering::SeqCst) {
                let became = self
                    .state
                    .compare_exchange(
                        SLOT_PARKED,
                        SLOT_SUBMITTED,
                        Ordering::SeqCst,
                        Ordering::Acquire,
                    )
                    .is_ok();
                versioned
                    .combiner
                    .parked_count
                    .fetch_sub(1, Ordering::SeqCst);
                drop(guard);
                if became
                    && versioned
                        .combiner
                        .combiner_active
                        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    versioned.drain_combiner_slots();
                }
                continue;
            }
            self.cv.wait(&mut guard);
            versioned
                .combiner
                .parked_count
                .fetch_sub(1, Ordering::SeqCst);
            if let Some(out) = guard.take() {
                self.state.store(SLOT_IDLE, Ordering::Release);
                return out;
            }
        }
    }
}

#[inline]
fn pack_inline_meta(
    key_len: usize,
    eff_validation: Validation,
    has_rowid_tree: bool,
    has_rowid_max: bool,
    fixed_lane: Option<LaneId>,
) -> u64 {
    let val_code: u64 = match eff_validation {
        Validation::Snapshot => 0,
        Validation::Precision => 1,
        Validation::Ssi => 2,
        Validation::Occ => 3,
    };
    let kl = u64::try_from(key_len).unwrap_or(0) & 0x0f;
    let rt = u64::from(has_rowid_tree);
    let rm = u64::from(has_rowid_max);
    let (fl_present, fl_idx) = match fixed_lane {
        Some(l) => (1u64, u64::try_from(l.index()).unwrap_or(0)),
        None => (0u64, 0u64),
    };
    kl | (val_code << 4) | (rt << 6) | (rm << 7) | (fl_present << 8) | (fl_idx << 16)
}

#[inline]
fn unpack_inline_meta(packed: u64) -> (usize, Validation, bool, bool, Option<LaneId>) {
    let key_len = usize::try_from(packed & 0x0f).unwrap_or(0).min(8);
    let eff_validation = match (packed >> 4) & 0x03 {
        0 => Validation::Snapshot,
        1 => Validation::Precision,
        2 => Validation::Ssi,
        _ => Validation::Occ,
    };
    let has_rowid_tree = ((packed >> 6) & 1) != 0;
    let has_rowid_max = ((packed >> 7) & 1) != 0;
    let fixed_lane = if ((packed >> 8) & 1) != 0 {
        Some(LaneId::from_index(
            usize::try_from(packed >> 16).unwrap_or(0),
        ))
    } else {
        None
    };
    (
        key_len,
        eff_validation,
        has_rowid_tree,
        has_rowid_max,
        fixed_lane,
    )
}

/// One cache-line-isolated publication slot in [`CommitCombiner`].
///
/// Single-row `<= 8B`-key writes with post-FWW-empty read sets submit lock-free through the inline
/// atomic payload (`is_inline = true`, zero mutex locks and zero `Arc<Redo>` clones); multi-row,
/// wider-key, catalog, or read-bearing commits use `req` on the exact same slot and combiner.
struct CommitSlot {
    busy: AtomicBool,
    state: AtomicU8,
    is_inline: AtomicBool,
    result_ts: AtomicU64,
    lane_turn: AtomicU64,
    inline_txn_id: AtomicU64,
    inline_start: AtomicU64,
    inline_schema_seen: AtomicU64,
    inline_tree_id: AtomicU64,
    inline_key_words: AtomicU64,
    inline_rowid_max: AtomicI64,
    inline_meta: AtomicU64,
    req: parking_lot::Mutex<Option<FastPublishReq>>,
    err: parking_lot::Mutex<Option<LimboError>>,
    park_lock: parking_lot::Mutex<()>,
    cv: parking_lot::Condvar,
}

impl CommitSlot {
    fn new() -> Self {
        Self {
            busy: AtomicBool::new(false),
            state: AtomicU8::new(SLOT_IDLE),
            is_inline: AtomicBool::new(false),
            result_ts: AtomicU64::new(0),
            lane_turn: AtomicU64::new(0),
            inline_txn_id: AtomicU64::new(0),
            inline_start: AtomicU64::new(0),
            inline_schema_seen: AtomicU64::new(0),
            inline_tree_id: AtomicU64::new(0),
            inline_key_words: AtomicU64::new(0),
            inline_rowid_max: AtomicI64::new(0),
            inline_meta: AtomicU64::new(0),
            req: parking_lot::Mutex::new(None),
            err: parking_lot::Mutex::new(None),
            park_lock: parking_lot::Mutex::new(()),
            cv: parking_lot::Condvar::new(),
        }
    }

    #[inline]
    fn deliver_ok_packed_deferred_wake(&self, ts: Ts, packed_lane_turn: u64) -> bool {
        self.lane_turn.store(packed_lane_turn, Ordering::Relaxed);
        self.result_ts.store(ts, Ordering::Relaxed);
        self.state.swap(SLOT_DONE, Ordering::AcqRel) == SLOT_PARKED
    }

    #[inline]
    fn deliver_err_deferred_wake(&self, err: LimboError) -> bool {
        *self.err.lock() = Some(err);
        self.result_ts.store(0, Ordering::Relaxed);
        self.state.swap(SLOT_DONE, Ordering::AcqRel) == SLOT_PARKED
    }

    #[inline]
    fn wake_if_parked(&self) {
        let _g = self.park_lock.lock();
        self.cv.notify_one();
    }
}

/// Safe, zero-`unsafe` lock-free bitmask flat combiner inside [`Versioned::commit_logged_inner`]
/// (Hendler et al., SPAA 2010): concurrent writers publish compact metadata into thread-striped
/// cache-line-padded [`CommitSlot`]s via a single `AtomicU64::fetch_or` bitmask and elect one
/// combiner via `combiner_active` CAS. The combiner validates, assigns timestamps, stamps
/// `Redo::in_flight`, and publishes the micro-batch under ONE `Clock::publish` + ONE `recent`
/// write lock, while each thread executes redo framing + stripe append in parallel off-lock.
struct CommitCombiner {
    slots: Box<[CachePadded<CommitSlot>]>,
    pending_mask: CachePadded<AtomicU64>,
    combiner_active: CachePadded<AtomicBool>,
    parked_count: CachePadded<AtomicUsize>,
    /// Shared [`Redo`] reference cached once for the database so inline combiner commits never
    /// bounce `Arc<Redo>` strong refcounts per commit.
    cached_redo: OnceLock<Arc<Redo>>,
    overflow_nonempty: AtomicBool,
    overflow: parking_lot::Mutex<Vec<FastPublishReq>>,
    /// Wall time of the newest combine pass, in nanoseconds.
    pass_nanos: CachePadded<AtomicU64>,
}

impl Default for CommitCombiner {
    fn default() -> Self {
        let mut slots = Vec::with_capacity(COMBINER_SLOTS);
        for _ in 0..COMBINER_SLOTS {
            slots.push(CachePadded(CommitSlot::new()));
        }
        Self {
            slots: slots.into_boxed_slice(),
            pending_mask: CachePadded(AtomicU64::new(0)),
            combiner_active: CachePadded(AtomicBool::new(false)),
            parked_count: CachePadded(AtomicUsize::new(0)),
            cached_redo: OnceLock::new(),
            overflow_nonempty: AtomicBool::new(false),
            overflow: parking_lot::Mutex::new(Vec::new()),
            pass_nanos: CachePadded(AtomicU64::new(0)),
        }
    }
}

impl CommitCombiner {
    /// When a committer submitting now stops spinning on its own slot's cache line and parks: a
    /// slot submitted just after a pass took the pending word waits out that pass and then the one
    /// that takes it, so it spins for two passes as long as the newest one measured (`None`: park
    /// at once).
    fn spin_deadline(&self) -> Option<Instant> {
        let pass = std::time::Duration::from_nanos(self.pass_nanos.load(Ordering::Relaxed));
        Instant::now().checked_add(pass.checked_mul(2)?)
    }

    fn spin_expired(deadline: Option<Instant>) -> bool {
        deadline.is_none_or(|at| Instant::now() >= at)
    }

    #[inline]
    fn try_claim_slot(&self) -> Option<usize> {
        static NEXT_COMBINER_SLOT: AtomicUsize = AtomicUsize::new(0);
        std::thread_local! {
            static LOCAL_COMBINER_SLOT: std::cell::Cell<Option<usize>> =
                const { std::cell::Cell::new(None) };
        }
        let start = LOCAL_COMBINER_SLOT.with(|cell| {
            if let Some(id) = cell.get() {
                id
            } else {
                let id = NEXT_COMBINER_SLOT.fetch_add(1, Ordering::Relaxed) & (COMBINER_SLOTS - 1);
                cell.set(Some(id));
                id
            }
        });
        for off in 0..COMBINER_SLOTS {
            let idx = (start.wrapping_add(off)) & (COMBINER_SLOTS - 1);
            if let Some(slot) = self.slots.get(idx) {
                if slot
                    .busy
                    .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
                {
                    return Some(idx);
                }
            }
        }
        None
    }

    #[inline]
    fn has_pending_work(&self) -> bool {
        self.pending_mask.load(Ordering::SeqCst) != 0
            || self.overflow_nonempty.load(Ordering::SeqCst)
    }
}

/// RAII guard guaranteeing `combiner_active` is released even on early return.
struct CombinerActiveGuard<'a> {
    combiner: &'a CommitCombiner,
    held: bool,
}

impl CombinerActiveGuard<'_> {
    fn release(&mut self) {
        if self.held {
            self.held = false;
            self.combiner.combiner_active.store(false, Ordering::SeqCst);
        }
    }
}

impl Drop for CombinerActiveGuard<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

/// A commit precision locking or SSI keeps while a transaction concurrent with it is open: its
/// timestamp, the rows it wrote, and for SSI what it read and the earliest commit it read past
/// that came before its own (its `out` edge to a transaction that committed first).
#[derive(Clone, Copy)]
struct WriteSetView<'a> {
    writes: &'a [(u64, ReadKey)],
    whole_trees: &'a [u64],
    tree_mask: u64,
}

struct ValidateIncrementalCtx<'a> {
    vmeta: ValidateMeta,
    reads: &'a Reads,
    txn_writes: WriteSetView<'a>,
    recent: &'a RecentLog,
    occ_txn: Option<&'a Txn>,
    parallel_max_ts: Ts,
    pre: PreValidate,
}

#[derive(Clone, Copy)]
struct KeptCommitMeta {
    write_tree_mask: u64,
    read_bytes: u64,
    ts: Ts,
    out_first: Option<Ts>,
}

struct Committed {
    ts: Ts,
    /// Where it stands as the `in` of a dangerous structure `in -> pivot -> out`: its commit, or,
    /// for one that only read, its snapshot, since a read-only `in` completes one only where `out`
    /// committed before that snapshot (Ports & Grittner, PVLDB 5(12) 2012, section 4.1).
    in_at: Ts,
    /// Committed keys sorted by `(tree, t.tree.compare())` using inline [`KeptWrites`] storage
    /// (zero heap allocations for single-row `<= 24B` key commits).
    writes: KeptWrites,
    /// Trees published wholesale by [`FreshTreeBuilder`] in this commit (empty for normal writes).
    whole_write_trees: SmallVec<[u64; 1]>,
    /// Bitmask of `tree & 63` over `writes` and `whole_write_trees` for 1-instruction pruning.
    write_tree_mask: u64,
    reads: Reads,
    /// Whether it read rows under the database's serializable validation (precision or OCC)
    /// and its reads were let go: an SSI commit after it takes it as having read whatever that
    /// one wrote, the `in` edge it can no longer rule out.
    reads_unkept: bool,
    out_first: Option<Ts>,
    /// Exact bytes charged to `HierarchicalBudget` for this kept commit.
    charge_bytes: u64,
}

impl Txn {
    #[inline]
    pub(super) fn has_buffered_writes(&self) -> bool {
        self.arena.as_ref().is_some_and(|a| !a.writes().is_empty())
    }

    /// Whether it has changed a row or buffered a mutation/header update: a read of a column
    /// copy, fed by commits alone, would miss it (G11 step 5, CS.5).
    pub fn wrote(&self) -> bool {
        !self.changed.is_empty()
            || !self.redo.is_empty()
            || !self.staged_fresh.is_empty()
            || self.arena.as_ref().is_some_and(|a| !a.writes().is_empty())
    }

    #[inline]
    pub(super) fn has_staged_fresh_trees(&self) -> bool {
        !self.staged_fresh.is_empty()
    }

    #[inline]
    pub(super) fn staged_fresh_trees(&self) -> &[StagedFreshTree] {
        &self.staged_fresh
    }

    #[inline]
    pub(super) fn has_staged_fresh_overflow(&self) -> bool {
        self.staged_fresh
            .iter()
            .any(|s| s.overflow_chunks.as_ref().is_some_and(|c| !c.is_empty()))
    }

    pub(super) fn take_staged_fresh_overflow_at(
        &mut self,
        idx: usize,
    ) -> Option<StagedOverflowChunks> {
        self.staged_fresh
            .get_mut(idx)
            .and_then(|s| s.overflow_chunks.take())
    }

    /// Stages a finished fresh tree build on `self`, transferring ownership of its allocated pages,
    /// any staged overflow chunks, and their exact budget charges so commit publishes them and
    /// rollback/abort/drop reclaims them.
    pub(super) fn push_staged_fresh(
        &mut self,
        tree: u64,
        built: FreshTreeBuilt,
        overflow_chunks: Option<StagedOverflowChunks>,
        free_list: &Arc<PageFreeList>,
    ) {
        if self.page_free_list.is_none() {
            self.page_free_list = Some(Arc::clone(free_list));
        }
        self.staged_fresh.push(StagedFreshTree {
            tree,
            root_page: built.root_page,
            height: built.height,
            key_count: built.key_count,
            allocated_pages: built.allocated_pages,
            root_index: built.root_index,
            alloc_cap_charged: built.allocated_cap_charged,
            overflow_chunks,
        });
        self.mutation_seq = self.mutation_seq.wrapping_add(1);
    }

    /// Discards staged fresh trees from `keep..`, releasing their `fresh_builder` owner tokens,
    /// returning every allocated page to `page_free_list`, and refunding their budget charges.
    fn discard_staged_fresh_from(&mut self, keep: usize) {
        if self.staged_fresh.len() <= keep {
            return;
        }
        let table = self.rowid_table.as_ref().and_then(Weak::upgrade);
        let free_list = self.page_free_list.as_ref();
        let mut refunded = 0u64;
        for staged in self.staged_fresh.drain(keep..) {
            if let Some(ref table) = table {
                if let Some(slot_id) = staged.tree.checked_add(1) {
                    if let Some(entry) = table.get_initialized_unpinned(slot_id) {
                        entry.with_vtree(|t| t.release_fresh_builder(self.id));
                    }
                }
            }
            if let Some(fl) = free_list {
                fl.push_pages(&staged.allocated_pages);
            }
            refunded = refunded.saturating_add(staged.alloc_cap_charged);
            drop(staged.allocated_pages);
        }
        if refunded > 0 {
            if let Some(ref budget) = self.budget {
                budget.credit_budget().give(refunded);
            }
        }
        if self.staged_fresh.is_empty() {
            self.staged_fresh = Vec::new();
            self.page_free_list = None;
        }
    }

    /// Whether it holds an escrow reservation ([`Versioned::escrow_add`]).
    #[inline]
    #[must_use]
    pub fn holds_escrow(&self) -> bool {
        !self.escrow.is_empty()
    }

    /// Number of uncommitted escrow reservations currently held by this transaction.
    #[inline]
    #[must_use]
    pub fn escrow_reservation_count(&self) -> usize {
        self.escrow.len()
    }

    /// Gives back, newest first, the headroom of every escrow reservation past the first `keep`
    /// and contracts each slot's history buffer (refunding any freed capacity to the budget);
    /// every reservation is released before the first refusal (a broken slot invariant) is returned.
    fn release_escrow_from(&mut self, keep: usize) -> Result<()> {
        let Some(state) = self.escrow_state.as_ref() else {
            return Ok(());
        };
        let budget = state.budget.credit_budget();
        let mut first = Ok(());
        while self.escrow.len() > keep {
            let Some(entry) = self.escrow.pop() else {
                break;
            };
            let aborted = state
                .table
                .slot(entry.slot)
                .and_then(|slot| slot.abort_held(entry.delta, budget, &state.history_bytes));
            if let Err(e) = aborted {
                if first.is_ok() {
                    first = Err(e);
                }
            }
        }
        self.escrow.shrink_to_fit();
        let settled = self.settle_escrow_capacity();
        first.and(settled)
    }

    /// The heap bytes `escrow` holds: none while inline, its capacity's entries once spilled.
    fn escrow_heap_bytes(&self) -> Result<u64> {
        if !self.escrow.spilled() {
            return Ok(0);
        }
        self.escrow
            .capacity()
            .checked_mul(size_of::<EscrowEntry>())
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or(LimboError::IntegerOverflow)
    }

    /// Makes room in `escrow` for one more reservation, charging its heap buffer's growth before
    /// allocating it: doubled (CLRS §17.4) to the power of two past its entries, refused with the
    /// budget's refusal or [`LimboError::OutOfMemory`] with the buffer and its charge as they
    /// were. Returns the buffer's capacity before.
    fn reserve_escrow_entry(&mut self) -> Result<usize> {
        let before = self.escrow.capacity();
        if self.escrow.len() < before {
            return Ok(before);
        }
        let exact = self
            .escrow
            .len()
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let doubled = exact
            .checked_next_power_of_two()
            .ok_or(LimboError::IntegerOverflow)?;
        // Doubled first; on the budget's refusal, exactly one more, as `EscrowSlot::reserve_held`
        // falls back, so a tight budget refuses only the reservation it cannot hold.
        match self.grow_escrow_to(doubled) {
            Err(LimboError::MemoryBudget(_)) if doubled > exact => self.grow_escrow_to(exact)?,
            grown => grown?,
        }
        Ok(before)
    }

    /// Grows `escrow`'s heap buffer to `target` entries, its growth charged before it is
    /// allocated; refused with the buffer and its charge as they were.
    fn grow_escrow_to(&mut self, target: usize) -> Result<()> {
        let held = target
            .checked_mul(size_of::<EscrowEntry>())
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or(LimboError::IntegerOverflow)?;
        let more = held
            .checked_sub(self.escrow_cap_charged)
            .ok_or(LimboError::IntegerOverflow)?;
        let more_usize = usize::try_from(more).map_err(|_| LimboError::IntegerOverflow)?;
        let additional = target
            .checked_sub(self.escrow.len())
            .ok_or(LimboError::IntegerOverflow)?;
        self.reserve_credit("escrow reservations", more_usize)?;
        if self.escrow.try_reserve_exact(additional).is_err() {
            self.release_credit(more);
            return Err(LimboError::OutOfMemory);
        }
        self.escrow_cap_charged = held;
        self.settle_escrow_capacity()
    }

    /// Moves the budget charge for `escrow`'s heap buffer to the bytes it holds now: taken as it
    /// grows (on the budget's refusal the buffer is shrunk back and the refusal returned), given
    /// back as it shrinks.
    fn settle_escrow_capacity(&mut self) -> Result<()> {
        let held = self.escrow_heap_bytes()?;
        if held > self.escrow_cap_charged {
            let more = usize::try_from(held.saturating_sub(self.escrow_cap_charged))
                .map_err(|_| LimboError::IntegerOverflow)?;
            if let Err(e) = self.reserve_credit("escrow reservations", more) {
                self.escrow.shrink_to_fit();
                let kept = self.escrow_heap_bytes()?;
                if kept < self.escrow_cap_charged {
                    self.release_credit(self.escrow_cap_charged.saturating_sub(kept));
                    self.escrow_cap_charged = kept;
                }
                return Err(e);
            }
        } else if held < self.escrow_cap_charged {
            self.release_credit(self.escrow_cap_charged.saturating_sub(held));
        }
        self.escrow_cap_charged = held;
        Ok(())
    }

    /// Whether no reads have been recorded on this transaction yet.
    #[inline]
    pub(crate) fn reads_empty(&self) -> bool {
        self.reads.is_empty() && !self.reads.lost
    }

    /// Whether its snapshot may still move up to commits sealed since it began: it deferred the
    /// seal at begin and has neither read nor written since (`AC-NS.2.1`).
    #[inline]
    pub(crate) fn takes_unsealed_renewal(&self) -> bool {
        self.seal_deferred && !self.wrote() && self.reads_empty()
    }

    /// Whether it has changed a row of tree `tree`, in place or buffered in its arena (G7 step 2,
    /// `AC-NS.2.1`).
    pub fn wrote_tree(&self, tree: u64) -> bool {
        self.trees.contains(&tree)
            || self.arena.as_ref().is_some_and(|a| {
                a.writes().iter().any(|w| {
                    w.tree() == tree && matches!(w.kind(), WriteKind::Put | WriteKind::Remove)
                })
            })
    }

    /// Its statements checked the schema against a header read in a pager snapshot begun when
    /// `ts` was the newest commit published ([`Clock::published`], read before that snapshot
    /// began), so a catalog change after `ts` may be missing from what they were compiled
    /// against, though its snapshot, begun later, holds it (lane g7s2-19, `AC-NS.2.1`).
    pub fn schema_seen_by(&mut self, ts: Ts) {
        self.schema_seen = self.schema_seen.min(ts);
    }

    /// A READ COMMITTED statement took the schema again in a pager read begun when `ts` was the
    /// newest commit published: if it has written nothing, every write it makes is checked against
    /// that schema, so its limit is `ts` (or its snapshot, if older). One that wrote keeps its
    /// older limit: what it wrote was checked against the older schema (lane g7s2-17).
    pub fn schema_renewed(&mut self, ts: Ts) {
        if !self.wrote() {
            self.schema_seen = ts.min(self.start);
        }
    }

    /// Highest snapshot timestamp observed by this transaction across `begin`, `renew`, and
    /// `follow`.
    #[inline]
    #[must_use]
    pub fn max_seen_ts(&self) -> Ts {
        self.max_seen
    }

    /// Monotonic counter bumped on every mutation or snapshot shift of this transaction.
    #[inline]
    #[must_use]
    pub fn mutation_seq(&self) -> u64 {
        self.mutation_seq
    }

    /// Whether its reads need keeping for validation (`false` under Snapshot isolation).
    #[inline]
    #[must_use]
    pub fn tracks_reads(&self) -> bool {
        self.rules.validation != Some(Validation::Snapshot)
    }

    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            start: self.reading.unwrap_or(self.start),
            own: Some(self.id),
        }
    }

    /// What its changes are made against: its snapshot, or the commits its statement followed
    /// ([`Clock::follow`]).
    pub fn newest(&self) -> Snapshot {
        Snapshot {
            start: self.start,
            own: Some(self.id),
        }
    }

    /// Its isolation, chosen before it changes or reads a row.
    pub fn isolate(&mut self, rules: Rules) {
        self.rules = rules;
        self.siread = rules.validation == Some(Validation::Ssi);
    }

    /// Its commit is validated by the database's validation from here on, what it reads kept for it:
    /// a transaction that changes the catalog, so that an index it builds beside a commit that adds
    /// rows is refused ([`Validation::Snapshot`] alone would let it stand).
    pub fn validate_fully(&mut self) {
        self.rules.validation = None;
    }

    /// Why it can't change a row another's newest version is of: `holder` the open transaction's id,
    /// none for one that committed since its snapshot.
    fn taken(&self, holder: Option<u64>) -> LimboError {
        if self.rules.waits {
            LimboError::RowTaken(holder)
        } else {
            LimboError::WriteWriteConflict
        }
    }

    /// Buffers an atomic database [`HeaderMetadata`] update inside this transaction's [`TxnArena`]
    /// (`Op::Header`), updating the monotonic `pg_next_oid` high-water mark so savepoint rollback
    /// and transaction abort never regress OIDs (`docs/CONCURRENCY_DESIGN.md`, S1.5.4).
    pub fn set_header(&mut self, meta: HeaderMetadata) -> Result<()> {
        let floor = self.pg_next_oid_high_water.max(meta.pg_next_oid);
        let meta = meta.with_monotonic_oid(floor);
        self.ensure_arena_and_lease()?;
        let Some(arena) = self.arena.as_mut() else {
            return Err(LimboError::InternalError(
                "versioned storage: missing txn arena".into(),
            ));
        };
        let Some(lease) = self.credit_lease.as_mut() else {
            return Err(LimboError::Busy);
        };
        arena.put_header(lease, meta)?;
        self.pg_next_oid_high_water = floor.max(arena.pg_next_oid_high_water());
        if self.header_base.is_none() {
            self.header_base = Some(self.snapshot().start);
        }
        Ok(())
    }

    /// The snapshot its header write is judged against for a lost update: that of its first
    /// surviving header write, else its own.
    #[inline]
    #[must_use]
    pub fn header_base(&self) -> Ts {
        self.header_base.unwrap_or_else(|| self.snapshot().start)
    }

    /// Latest buffered [`HeaderMetadata`] recorded in this transaction (after any savepoint
    /// rollbacks), if any.
    #[inline]
    #[must_use]
    pub fn latest_header(&self) -> Option<HeaderMetadata> {
        self.arena
            .as_ref()
            .and_then(|a| a.latest_header().ok().flatten())
    }

    /// Monotonic `pg_next_oid` high-water mark observed across this transaction's lifetime
    /// (preserved across savepoint rollbacks and transaction abort per S1.5.4).
    #[inline]
    #[must_use]
    pub fn pg_next_oid_high_water(&self) -> u32 {
        let arena_oid = self
            .arena
            .as_ref()
            .map_or(0, TxnArena::pg_next_oid_high_water);
        self.pg_next_oid_high_water.max(arena_oid)
    }

    /// Buffers a `Put(tree, key, value)` in this transaction's contiguous [`TxnArena`] with O(1)
    /// RYOW lookup and O(1) savepoint/abort rollback (`docs/CONCURRENCY_DESIGN.md`, Item 1.5).
    /// Buffered writes flush into the B-link trees and redo log atomically at [`Versioned::commit`].
    pub fn put_buffered(&mut self, tree: u64, key: &[u8], value: &[u8]) -> Result<()> {
        Tree::check_row(key, value)?;
        self.ensure_arena_and_lease()?;
        let Some(arena) = self.arena.as_mut() else {
            return Err(LimboError::InternalError(
                "versioned storage: missing txn arena".into(),
            ));
        };
        let Some(lease) = self.credit_lease.as_mut() else {
            return Err(LimboError::Busy);
        };
        arena.put(lease, tree, key, value)?;
        self.mutation_seq = self.mutation_seq.wrapping_add(1);
        Ok(())
    }

    /// Buffers a `Remove(tree, key)` in this transaction's contiguous [`TxnArena`] with O(1) RYOW
    /// lookup and O(1) savepoint/abort rollback.
    pub fn remove_buffered(&mut self, tree: u64, key: &[u8]) -> Result<()> {
        self.ensure_arena_and_lease()?;
        let Some(arena) = self.arena.as_mut() else {
            return Err(LimboError::InternalError(
                "versioned storage: missing txn arena".into(),
            ));
        };
        let Some(lease) = self.credit_lease.as_mut() else {
            return Err(LimboError::Busy);
        };
        arena.remove(lease, tree, key)?;
        self.mutation_seq = self.mutation_seq.wrapping_add(1);
        Ok(())
    }

    /// O(1) read-your-own-writes lookup against buffered writes in this transaction's [`TxnArena`].
    #[inline]
    #[must_use]
    pub fn get_buffered(&self, tree: u64, key: &[u8]) -> Option<BufferedLookup<'_>> {
        self.arena.as_ref().and_then(|a| a.get(tree, key))
    }

    /// Number of buffered write / header records currently staged in this transaction's [`TxnArena`].
    #[inline]
    #[must_use]
    pub fn buffered_write_count(&self) -> usize {
        self.arena.as_ref().map_or(0, |a| a.writes().len())
    }

    fn ensure_arena_and_lease(&mut self) -> Result<()> {
        let Some(budget) = self.budget.as_ref() else {
            return Err(LimboError::InternalError(
                "versioned storage: transaction missing memory budget".into(),
            ));
        };
        if self.credit_lease.is_none() {
            let cb = budget.credit_budget();
            self.credit_lease = Some(cb.acquire_lease_shared()?);
        }
        if self.arena.is_none() {
            let cb = Arc::clone(budget.credit_budget());
            self.arena = Some(TxnArena::new_shared(cb));
        }
        Ok(())
    }

    /// Extracts the warmed [`TxnArena`] + [`CreditLease`] bundle (resetting the arena in O(1) and
    /// parking unused credit for lock-free peer reclamation) so a connection can reuse it across
    /// transactions with zero steady-state heap allocations.
    /// Marks keys pushed into `changed` up to the current length as having FWW-subsumed point
    /// reads that must be restored into `reads` if rolled back to an earlier savepoint.
    #[inline]
    pub(super) fn note_fww_subsumed(&mut self) {
        self.fww_subsumed_end = self.fww_subsumed_end.max(self.changed.len());
    }

    #[inline]
    fn rowid_tree_index(&self, tree_id: u64) -> Option<usize> {
        self.rowid_trees
            .iter()
            .position(|track| track.tree_id == tree_id)
    }

    #[inline]
    fn attach_rowid_table(&mut self, trees: &Arc<TreeTable<TreeSlotEntry>>) {
        #[cfg(not(shuttle))]
        let same = self
            .rowid_table
            .as_ref()
            .is_some_and(|w| std::ptr::eq(w.as_ptr(), Arc::as_ptr(trees)));
        #[cfg(shuttle)]
        let same = self
            .rowid_table
            .as_ref()
            .and_then(Weak::upgrade)
            .is_some_and(|t| Arc::ptr_eq(&t, trees));
        if !same {
            self.rowid_table = Some(Arc::downgrade(trees));
        }
    }

    /// Number of distinct table trees currently tracked on this transaction's `RowidAllocator`
    /// set (exposed to tests to verify O(1)-per-tree scaling).
    #[cfg(test)]
    #[must_use]
    pub(crate) fn rowid_trees_len(&self) -> usize {
        self.rowid_trees.len()
    }

    /// A savepoint here: [`Versioned::rollback_to`] puts the transaction's rows and buffered arena
    /// writes back as they are now.
    pub fn savepoint(&self) -> Savepoint {
        let mut rowid_marks = [RowidTreeMark::EMPTY; ROWID_INLINE_TREES];
        for (dst, track) in rowid_marks.iter_mut().zip(self.rowid_trees.iter()) {
            *dst = RowidTreeMark {
                tree_id: track.tree_id,
                max_touched: track.max_touched,
            };
        }
        Savepoint {
            txn: self.id,
            ops_bytes: self.redo.len(),
            ops_count: self.redo.op_count(),
            changed: self.changed.len(),
            locked: self.locked.len(),
            arena_mark: self.arena.as_ref().map(TxnArena::mark),
            rowid_trees_len: self.rowid_trees.len(),
            rowid_marks,
            escrow_len: self.escrow.len(),
            staged_fresh_len: self.staged_fresh.len(),
        }
    }

    pub fn redo_bytes(&self) -> &[u8] {
        self.redo.as_bytes()
    }

    pub fn redo_capacity(&self) -> usize {
        self.redo.capacity()
    }

    pub fn redo_op_count(&self) -> u32 {
        self.redo.op_count()
    }

    pub fn redo_charged(&self) -> u64 {
        self.redo.charged()
    }

    pub fn changed_cap_charged(&self) -> u64 {
        self.changed_cap_charged
    }

    pub fn changed_capacity(&self) -> usize {
        self.changed.capacity()
    }

    pub fn changed_keys_capacity(&self) -> u64 {
        self.changed.iter().fold(0u64, |acc, (_, k)| {
            acc.saturating_add(u64::try_from(k.capacity()).unwrap_or(u64::MAX))
        })
    }

    pub fn charged(&self) -> u64 {
        self.charged
    }

    fn check_budget(&self, budget: &Budget) -> Result<()> {
        if self
            .budget
            .as_ref()
            .is_some_and(|b| Arc::ptr_eq(b, &budget.inner))
        {
            Ok(())
        } else {
            Err(LimboError::InvalidArgument(
                "versioned storage: transaction belongs to a different memory budget".into(),
            ))
        }
    }

    fn reserve_credit(&mut self, what: &'static str, n: usize) -> Result<u64> {
        let Some(budget) = self.budget.as_ref() else {
            return Err(LimboError::InternalError(
                "versioned storage: transaction missing memory budget".into(),
            ));
        };
        let cb = budget.credit_budget();
        let mut payer = CreditPayer {
            lease: &mut self.credit_lease,
            budget: cb,
        };
        payer.reserve(what, n)
    }

    fn release_credit(&mut self, bytes: u64) {
        if let Some(budget) = self.budget.as_ref() {
            let cb = budget.credit_budget();
            let mut payer = CreditPayer {
                lease: &mut self.credit_lease,
                budget: cb,
            };
            payer.release(bytes);
        }
    }

    /// Reserves heap capacity in `Budget` before pushing a new [`InlineWriteLoc`] whenever
    /// `inline_writes` would grow past its inline capacity (zero-cost no-op for `<= 4` rows).
    #[inline(always)]
    fn push_inline_write(&mut self, loc: InlineWriteLoc) -> Result<()> {
        if self.inline_writes.len() < self.inline_writes.capacity() {
            self.inline_writes.push(loc);
            return Ok(());
        }
        self.push_inline_write_slow(loc)
    }

    #[cold]
    #[inline(never)]
    fn push_inline_write_slow(&mut self, loc: InlineWriteLoc) -> Result<()> {
        let next_cap = self
            .inline_writes
            .capacity()
            .checked_mul(2)
            .ok_or(LimboError::IntegerOverflow)?;
        let elem = size_of::<InlineWriteLoc>();
        let next_bytes = u64::try_from(
            next_cap
                .checked_mul(elem)
                .ok_or(LimboError::IntegerOverflow)?,
        )
        .map_err(|_| LimboError::IntegerOverflow)?;
        let extra = next_bytes.saturating_sub(self.inline_writes_cap_charged);
        let extra_usize = usize::try_from(extra).map_err(|_| LimboError::IntegerOverflow)?;
        if extra_usize > 0 {
            let _ = self.reserve_credit("inline write hints", extra_usize)?;
        }
        if self.inline_writes.try_reserve(1).is_err() {
            if extra > 0 {
                self.release_credit(extra);
            }
            return Err(LimboError::OutOfMemory);
        }
        let actual_bytes = u64::try_from(
            self.inline_writes
                .capacity()
                .checked_mul(elem)
                .ok_or(LimboError::IntegerOverflow)?,
        )
        .map_err(|_| LimboError::IntegerOverflow)?;
        let charged_now = self.inline_writes_cap_charged.saturating_add(extra);
        if actual_bytes > charged_now {
            let delta = usize::try_from(actual_bytes.saturating_sub(charged_now))
                .map_err(|_| LimboError::IntegerOverflow)?;
            if let Err(e) = self.reserve_credit("inline write hints", delta) {
                if extra > 0 {
                    self.release_credit(extra);
                }
                return Err(e);
            }
        } else if charged_now > actual_bytes {
            self.release_credit(charged_now.saturating_sub(actual_bytes));
        }
        self.inline_writes_cap_charged = actual_bytes;
        self.inline_writes.push(loc);
        Ok(())
    }

    /// Removes and returns the [`InlineWriteLoc`] matching `(tree_id, key)`, preserving ascending
    /// `changed_idx` ordering (cold path when a transaction promotes its own inline insert).
    fn remove_inline_write_for(&mut self, tree_id: u64, key: &[u8]) -> Option<InlineWriteLoc> {
        let pos = self.inline_write_pos(tree_id, key)?;
        Some(self.inline_writes.remove(pos))
    }

    /// Position in `inline_writes` of the [`InlineWriteLoc`] of `(tree_id, key)`.
    fn inline_write_pos(&self, tree_id: u64, key: &[u8]) -> Option<usize> {
        self.inline_writes.iter().rposition(|w| {
            self.changed
                .get(w.changed_idx)
                .is_some_and(|(t, k)| *t == tree_id && k.as_slice() == key)
        })
    }

    /// Points the [`InlineWriteLoc`] of `(tree_id, key)` at where the transaction's latest rewrite
    /// of its own inline cell left it, so commit stamps the live cell.
    fn refresh_inline_hint(&mut self, tree_id: u64, key: &[u8], hint: InlineStampHint) {
        if let Some(loc) = self
            .inline_write_pos(tree_id, key)
            .and_then(|pos| self.inline_writes.get_mut(pos))
        {
            loc.hint = hint;
        }
    }

    /// Room for one more row in `locked`, its capacity charged in `locked_cap_charged`, made
    /// before [`VTree::lock`] takes the row so that recording the lock is never refused after the
    /// take.
    fn reserve_lock(&mut self, budget: &Arc<HierarchicalBudget>) -> Result<()> {
        let needed = self
            .locked
            .len()
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let mut locked_total = self.locked_cap_charged;
        let mut payer = CreditPayer {
            lease: &mut self.credit_lease,
            budget,
        };
        grow_vec_budgeted(
            &mut self.locked,
            needed,
            &mut self.locked_cap_charged,
            &mut locked_total,
            &mut payer,
            LOCKED_ROWS,
        )?;
        Ok(())
    }

    /// Records the row [`VTree::lock`] just took, `changed`'s last entry, in the room
    /// [`Txn::reserve_lock`] made.
    fn push_lock(&mut self, tree: u64, key: &[u8]) -> Result<()> {
        let changed = self.changed.len().checked_sub(1);
        let taken_last = changed
            .and_then(|i| self.changed.get(i))
            .is_some_and(|(t, k)| *t == tree && k.as_slice() == key);
        let (Some(changed), true, true) = (
            changed,
            taken_last,
            self.locked.len() < self.locked.capacity(),
        ) else {
            return Err(LimboError::InternalError(
                "versioned storage: a lock recorded without its take or its reserved room".into(),
            ));
        };
        self.locked.push(LockedRow {
            changed,
            written: false,
        });
        Ok(())
    }

    /// Its put or remove of `(tree, key)` was just recorded: when that row is its newest lock,
    /// its commit knows without a look at the redo that the lock is no row to put back.
    fn note_written(&mut self, tree: u64, key: &[u8]) {
        if let Some(last) = self.locked.last_mut() {
            if self
                .changed
                .get(last.changed)
                .is_some_and(|(t, k)| *t == tree && k.as_slice() == key)
            {
                last.written = true;
            }
        }
    }

    /// Reserves (or pops from the recycled `key_pool`) `noted_key` and grows `self.changed`
    /// backing capacity via [`grow_vec_budgeted`] so the subsequent `self.changed.push((tree,
    /// noted_key))` is infallible and preserves the exact canonical `Txn` ledger.
    fn prepare_changed_push(&mut self, key: &[u8]) -> Result<Vec<u8>> {
        let key_len = key.len();
        let (noted_key, key_reserved) = if key_len == 0 {
            (Vec::new(), 0u64)
        } else if let Some(mut pooled) = self.key_pool.pop() {
            let old_cap = u64::try_from(pooled.capacity()).unwrap_or(u64::MAX);
            self.key_pool_keys_charged = self.key_pool_keys_charged.saturating_sub(old_cap);
            pooled.clear();
            if key_len <= pooled.capacity() {
                pooled.extend_from_slice(key);
                (pooled, old_cap)
            } else {
                let extra_needed = match key_len.checked_sub(pooled.capacity()) {
                    Some(d) => d,
                    None => {
                        self.key_pool_keys_charged =
                            self.key_pool_keys_charged.saturating_add(old_cap);
                        self.key_pool.push(pooled);
                        return Err(LimboError::IntegerOverflow);
                    }
                };
                let extra_res = match self.reserve_credit("a transaction's changes", extra_needed) {
                    Ok(n) => n,
                    Err(e) => {
                        self.key_pool_keys_charged =
                            self.key_pool_keys_charged.saturating_add(old_cap);
                        self.key_pool.push(pooled);
                        return Err(e);
                    }
                };
                let mut total_reserved = match old_cap.checked_add(extra_res) {
                    Some(t) => t,
                    None => {
                        drop(pooled);
                        self.release_credit(old_cap);
                        self.release_credit(extra_res);
                        return Err(LimboError::IntegerOverflow);
                    }
                };
                if pooled.try_reserve_exact(key_len).is_err() {
                    drop(pooled);
                    self.release_credit(total_reserved);
                    return Err(LimboError::OutOfMemory);
                }
                pooled.extend_from_slice(key);
                let actual_key_cap = match u64::try_from(pooled.capacity()) {
                    Ok(c) => c,
                    Err(_) => {
                        drop(pooled);
                        self.release_credit(total_reserved);
                        return Err(LimboError::IntegerOverflow);
                    }
                };
                if actual_key_cap > total_reserved {
                    let surplus = match actual_key_cap
                        .checked_sub(total_reserved)
                        .and_then(|d| usize::try_from(d).ok())
                    {
                        Some(s) => s,
                        None => {
                            drop(pooled);
                            self.release_credit(total_reserved);
                            return Err(LimboError::IntegerOverflow);
                        }
                    };
                    if let Err(e) = self.reserve_credit("a transaction's changes", surplus) {
                        drop(pooled);
                        self.release_credit(total_reserved);
                        return Err(e);
                    }
                    total_reserved = actual_key_cap;
                } else if total_reserved > actual_key_cap {
                    self.release_credit(total_reserved.saturating_sub(actual_key_cap));
                    total_reserved = actual_key_cap;
                }
                (pooled, total_reserved)
            }
        } else {
            let mut reserved = self.reserve_credit("a transaction's changes", key_len)?;
            let mut noted_key = Vec::new();
            if noted_key.try_reserve_exact(key_len).is_err() {
                self.release_credit(reserved);
                return Err(LimboError::OutOfMemory);
            }
            noted_key.extend_from_slice(key);
            let actual_key_cap = match u64::try_from(noted_key.capacity()) {
                Ok(c) => c,
                Err(_) => {
                    drop(noted_key);
                    self.release_credit(reserved);
                    return Err(LimboError::IntegerOverflow);
                }
            };
            if actual_key_cap > reserved {
                let surplus = match actual_key_cap
                    .checked_sub(reserved)
                    .and_then(|d| usize::try_from(d).ok())
                {
                    Some(s) => s,
                    None => {
                        drop(noted_key);
                        self.release_credit(reserved);
                        return Err(LimboError::IntegerOverflow);
                    }
                };
                if let Err(e) = self.reserve_credit("a transaction's changes", surplus) {
                    drop(noted_key);
                    self.release_credit(reserved);
                    return Err(e);
                }
                reserved = actual_key_cap;
            }
            (noted_key, reserved)
        };
        let needed_cap = match self.changed.len().checked_add(1) {
            Some(n) => n,
            None => {
                drop(noted_key);
                self.release_credit(key_reserved);
                return Err(LimboError::IntegerOverflow);
            }
        };
        let grow_res = {
            let Some(budget) = self.budget.as_ref() else {
                drop(noted_key);
                return Err(LimboError::InternalError(
                    "versioned storage: transaction missing memory budget".into(),
                ));
            };
            let cb = budget.credit_budget();
            let mut payer = CreditPayer {
                lease: &mut self.credit_lease,
                budget: cb,
            };
            grow_vec_budgeted(
                &mut self.changed,
                needed_cap,
                &mut self.changed_cap_charged,
                &mut self.charged,
                &mut payer,
                "a transaction's changes",
            )
        };
        if let Err(e) = grow_res {
            drop(noted_key);
            self.release_credit(key_reserved);
            return Err(e);
        }
        match self.charged.checked_add(key_reserved) {
            Some(total) => {
                self.charged = total;
                Ok(noted_key)
            }
            None => {
                drop(noted_key);
                self.release_credit(key_reserved);
                Err(LimboError::IntegerOverflow)
            }
        }
    }

    /// Reverses an uncommitted `prepare_changed_push` allocation (used if a subsequent undo slab
    /// append fails under memory pressure), preserving the exact `Txn` byte ledger.
    fn undo_prepared_changed_push(&mut self, noted_key: Vec<u8>) {
        let key_cap = u64::try_from(noted_key.capacity()).unwrap_or(u64::MAX);
        drop(noted_key);
        self.charged = self.charged.saturating_sub(key_cap);
        self.release_credit(key_cap);
        let len = self.changed.len();
        if let Some(budget) = self.budget.as_ref() {
            let cb = budget.credit_budget();
            let mut payer = CreditPayer {
                lease: &mut self.credit_lease,
                budget: cb,
            };
            let _ = shrink_vec_budgeted(
                &mut self.changed,
                len,
                &mut self.changed_cap_charged,
                &mut self.charged,
                &mut payer,
                "a transaction's changes",
            );
        }
    }

    /// Clears and returns reusable transaction buffers into a warmed [`TxnScratch`] when
    /// Returns `true` when this transaction carries warm reusable buffers eligible for zero-move
    /// [`ScratchRecycle::KeepInPlace`] recycling.
    #[inline]
    pub(crate) fn can_recycle_in_place(&self) -> bool {
        self.arena.is_some() && self.credit_lease.is_some() && self.budget.is_some()
    }

    /// Returns `true` when this finalized transaction is ready for [`Clock::rebegin_in_place`].
    #[inline]
    pub(crate) fn can_rebegin_in_place(&self) -> bool {
        self.finalized && self.slot_released && self.can_recycle_in_place()
    }

    /// Recycles transaction buffers per `recycle` (`KeepInPlace`, `Extract`, or `Drop`). On `Drop`,
    /// frees every heap buffer FIRST and releases 100% of charged bytes to `HierarchicalBudget`
    /// (idempotent on subsequent `Drop`).
    fn finish_buffers(
        &mut self,
        recycle: ScratchRecycle,
        scratch_out: Option<&mut Option<TxnScratch>>,
    ) {
        if self.escrow.is_empty() {
            self.escrow_state = None;
            if self.escrow.spilled() {
                self.escrow = SmallVec::new();
            }
            let freed = std::mem::take(&mut self.escrow_cap_charged);
            if freed > 0 {
                self.release_credit(freed);
            }
        }
        if !matches!(recycle, ScratchRecycle::Drop)
            && self.arena.is_some()
            && self.credit_lease.is_some()
            && self.budget.is_some()
        {
            // Steady-state single-key `KeepInPlace` fast recycle (100% identical budget charges
            // and EWMA updates): bypasses `std::mem::take`/`drain`/`CreditPayer` churn when
            // `changed` holds 1 key, `key_pool` has spare capacity, auxiliary sets are empty, and
            // all capacities remain within the CLRS §17.4 4× EWMA contraction bound.
            if matches!(recycle, ScratchRecycle::KeepInPlace)
                && self.changed.len() == 1
                && self.key_pool.len() < self.key_pool.capacity()
                && self.head_bytes_charged == 0
                && self.read_bytes == 0
                && self.reads.is_empty()
                && self.reads.used == 0
                && self.reads.points.capacity() == 0
                && self.reads.spans.capacity() == 0
                && self.reads.whole_trees.capacity() == 0
                && self.trees.is_empty()
                && self.trees.capacity() == 0
                && self.locked.is_empty()
                && self.locked.capacity() == 0
                && self.staged_fresh.is_empty()
                && self.staged_fresh.capacity() == 0
                && !self.inline_writes.spilled()
                && self
                    .arena
                    .as_ref()
                    .is_some_and(|a| a.writes().is_empty() && a.charged_bytes() == 0)
            {
                let used_redo = u64::try_from(self.redo.len()).unwrap_or(u64::MAX);
                let max_key_len = self
                    .changed
                    .first()
                    .map_or(0u64, |(_, k)| u64::try_from(k.len()).unwrap_or(u64::MAX));
                let k_cap = self.changed.first().map_or(0u64, |(_, k)| {
                    u64::try_from(k.capacity()).unwrap_or(u64::MAX)
                });
                let mut ewma_redo = self.ewma_redo_bytes;
                let mut ewma_changed = self.ewma_changed_len;
                let mut ewma_key = self.ewma_key_bytes;
                let mut ewma_trees = self.ewma_trees_len;
                let mut ewma_locked = self.ewma_locked_len;
                let mut ewma_reads = self.ewma_reads_len;
                update_scratch_ewma(&mut ewma_redo, used_redo);
                update_scratch_ewma(&mut ewma_changed, 1);
                if max_key_len > 0 {
                    update_scratch_ewma(&mut ewma_key, max_key_len);
                }
                update_scratch_ewma(&mut ewma_trees, 0);
                update_scratch_ewma(&mut ewma_locked, locked_sample(self.locked_used, 0));
                update_scratch_ewma(&mut ewma_reads, 0);
                let redo_high = ewma_redo.saturating_mul(SCRATCH_HIGH_WATER_MULTIPLIER);
                let changed_high = ewma_changed.saturating_mul(SCRATCH_HIGH_WATER_MULTIPLIER);
                let key_high = ewma_key.saturating_mul(SCRATCH_HIGH_WATER_MULTIPLIER);
                let next_pool_len = self.key_pool.len().saturating_add(usize::from(k_cap > 0));
                let keys_within_bound = key_high == 0
                    || (k_cap <= key_high
                        && self
                            .key_pool
                            .iter()
                            .all(|k| u64::try_from(k.capacity()).unwrap_or(0) <= key_high));
                if u64::try_from(self.redo.capacity()).unwrap_or(u64::MAX) <= redo_high
                    && u64::try_from(self.changed.capacity()).unwrap_or(u64::MAX) <= changed_high
                    && u64::try_from(next_pool_len).unwrap_or(u64::MAX) <= changed_high
                    && u64::try_from(self.key_pool.capacity()).unwrap_or(u64::MAX) <= changed_high
                    && keys_within_bound
                {
                    let commit_footprint = self
                        .charged
                        .saturating_add(self.key_pool_cap_charged)
                        .saturating_add(self.key_pool_keys_charged);
                    if let Some((_, mut k)) = self.changed.pop() {
                        if k_cap > 0 {
                            self.charged = self.charged.saturating_sub(k_cap);
                            k.clear();
                            self.key_pool.push(k);
                            self.key_pool_keys_charged =
                                self.key_pool_keys_charged.saturating_add(k_cap);
                        }
                    }
                    self.inline_writes.clear();
                    self.redo.bytes.clear();
                    self.redo.op_count = 0;
                    self.ewma_redo_bytes = ewma_redo;
                    self.ewma_changed_len = ewma_changed;
                    self.ewma_key_bytes = ewma_key;
                    self.ewma_trees_len = ewma_trees;
                    self.ewma_locked_len = ewma_locked;
                    self.locked_used = 0;
                    self.ewma_reads_len = ewma_reads;
                    if let Some(lease) = self.credit_lease.as_mut() {
                        if commit_footprint > 0 {
                            lease.record_txn_footprint(commit_footprint);
                        }
                        lease.park();
                    }
                    self.charged = self.redo.charged.saturating_add(self.changed_cap_charged);
                    return;
                }
            }
            let used_redo = u64::try_from(self.redo.len()).unwrap_or(u64::MAX);
            let used_changed = u64::try_from(self.changed.len()).unwrap_or(u64::MAX);
            let max_key_len = self.changed.iter().fold(0u64, |m, (_, k)| {
                m.max(u64::try_from(k.len()).unwrap_or(u64::MAX))
            });
            let used_trees = u64::try_from(self.trees.len()).unwrap_or(u64::MAX);
            let used_locked = locked_sample(self.locked_used, self.locked.len());
            self.locked_used = 0;
            let head_bytes_charged = std::mem::take(&mut self.head_bytes_charged);
            let commit_footprint = self
                .charged
                .saturating_add(head_bytes_charged)
                .saturating_add(self.read_bytes)
                .saturating_add(self.key_pool_cap_charged)
                .saturating_add(self.key_pool_keys_charged);

            if let (Some(arena), Some(lease)) = (self.arena.as_mut(), self.credit_lease.as_mut()) {
                let arena_active = !arena.writes().is_empty() || arena.charged_bytes() > 0;
                if arena_active {
                    arena.reset(lease);
                }
            }

            self.reads.clear();
            let used_reads =
                u64::try_from(std::mem::take(&mut self.reads.used)).unwrap_or(u64::MAX);
            let read_bytes = std::mem::take(&mut self.read_bytes);

            // Recycle `changed` inner key buffers into `key_pool` with zero heap frees/allocs.
            let Some(budget_ref) = self.budget.as_ref() else {
                return;
            };
            let cb = budget_ref.credit_budget();
            let mut drained_changed = std::mem::take(&mut self.changed);
            for (_, mut k) in drained_changed.drain(..) {
                let k_cap = u64::try_from(k.capacity()).unwrap_or(u64::MAX);
                self.charged = self.charged.saturating_sub(k_cap);
                if k_cap == 0 {
                    continue;
                }
                let needed = self.key_pool.len().saturating_add(1);
                let mut pool_total = self.key_pool_cap_charged;
                let grown = {
                    let mut payer = CreditPayer {
                        lease: &mut self.credit_lease,
                        budget: cb,
                    };
                    grow_vec_budgeted(
                        &mut self.key_pool,
                        needed,
                        &mut self.key_pool_cap_charged,
                        &mut pool_total,
                        &mut payer,
                        "a transaction's changes",
                    )
                };
                if grown.is_ok() {
                    k.clear();
                    self.key_pool.push(k);
                    self.key_pool_keys_charged = self.key_pool_keys_charged.saturating_add(k_cap);
                } else {
                    drop(k);
                    if let Some(ref mut lease) = self.credit_lease {
                        lease.release(k_cap);
                    }
                }
            }
            self.changed = drained_changed;
            self.inline_writes.clear();
            if self.inline_writes.spilled() {
                self.inline_writes = SmallVec::new();
                let freed = std::mem::take(&mut self.inline_writes_cap_charged);
                if freed > 0 {
                    let mut payer = CreditPayer {
                        lease: &mut self.credit_lease,
                        budget: cb,
                    };
                    payer.release(freed);
                }
            }
            self.redo.bytes.clear();
            self.redo.op_count = 0;
            self.trees.clear();
            self.locked.clear();

            if used_redo > 0 || used_changed > 0 {
                if let Some(ref mut lease) = self.credit_lease {
                    if commit_footprint > 0 {
                        lease.record_txn_footprint(commit_footprint);
                    }
                }
                update_scratch_ewma(&mut self.ewma_redo_bytes, used_redo);
                update_scratch_ewma(&mut self.ewma_changed_len, used_changed);
                if max_key_len > 0 {
                    update_scratch_ewma(&mut self.ewma_key_bytes, max_key_len);
                }
                update_scratch_ewma(&mut self.ewma_trees_len, used_trees);

                // CLRS §17.4 adaptive contraction of pooled commit buffers past 4x EWMA -> 2x EWMA.
                let mut payer = CreditPayer {
                    lease: &mut self.credit_lease,
                    budget: cb,
                };
                let redo_high = self
                    .ewma_redo_bytes
                    .saturating_mul(SCRATCH_HIGH_WATER_MULTIPLIER);
                if u64::try_from(self.redo.capacity()).unwrap_or(u64::MAX) > redo_high {
                    let target = usize::try_from(
                        self.ewma_redo_bytes
                            .saturating_mul(SCRATCH_TARGET_MULTIPLIER),
                    )
                    .unwrap_or_else(|_| self.redo.capacity());
                    let _ = self
                        .redo
                        .shrink_to_budgeted(target, &mut payer, &mut self.charged);
                }
                let changed_high = self
                    .ewma_changed_len
                    .saturating_mul(SCRATCH_HIGH_WATER_MULTIPLIER);
                if u64::try_from(self.changed.capacity()).unwrap_or(u64::MAX) > changed_high {
                    let target = usize::try_from(
                        self.ewma_changed_len
                            .saturating_mul(SCRATCH_TARGET_MULTIPLIER),
                    )
                    .unwrap_or_else(|_| self.changed.capacity());
                    let _ = shrink_vec_budgeted(
                        &mut self.changed,
                        target,
                        &mut self.changed_cap_charged,
                        &mut self.charged,
                        &mut payer,
                        "a transaction's changes",
                    );
                }
                let key_high = self
                    .ewma_key_bytes
                    .saturating_mul(SCRATCH_HIGH_WATER_MULTIPLIER);
                if key_high > 0 {
                    let mut idx = 0usize;
                    while idx < self.key_pool.len() {
                        let drop_it = self
                            .key_pool
                            .get(idx)
                            .is_some_and(|k| u64::try_from(k.capacity()).unwrap_or(0) > key_high);
                        if drop_it {
                            let dropped = self.key_pool.swap_remove(idx);
                            let freed = u64::try_from(dropped.capacity()).unwrap_or(u64::MAX);
                            drop(dropped);
                            self.key_pool_keys_charged =
                                self.key_pool_keys_charged.saturating_sub(freed);
                            payer.release(freed);
                        } else {
                            idx = idx.saturating_add(1);
                        }
                    }
                }
                let pool_target = usize::try_from(
                    self.ewma_changed_len
                        .saturating_mul(SCRATCH_TARGET_MULTIPLIER),
                )
                .unwrap_or(self.key_pool.len());
                if u64::try_from(self.key_pool.len()).unwrap_or(u64::MAX) > changed_high {
                    while self.key_pool.len() > pool_target {
                        if let Some(dropped) = self.key_pool.pop() {
                            let freed = u64::try_from(dropped.capacity()).unwrap_or(u64::MAX);
                            drop(dropped);
                            self.key_pool_keys_charged =
                                self.key_pool_keys_charged.saturating_sub(freed);
                            payer.release(freed);
                        }
                    }
                }
                if u64::try_from(self.key_pool.capacity()).unwrap_or(u64::MAX) > changed_high {
                    let mut pool_total = self.key_pool_cap_charged;
                    let _ = shrink_vec_budgeted(
                        &mut self.key_pool,
                        pool_target,
                        &mut self.key_pool_cap_charged,
                        &mut pool_total,
                        &mut payer,
                        "a transaction's changes",
                    );
                }
            } else if memory::has_waiters() {
                // Under global budget pressure, drop idle pooled commit buffers (0 allocs).
                let mut payer = CreditPayer {
                    lease: &mut self.credit_lease,
                    budget: cb,
                };
                let _ = self
                    .redo
                    .shrink_to_budgeted(0, &mut payer, &mut self.charged);
                let _ = shrink_vec_budgeted(
                    &mut self.changed,
                    0,
                    &mut self.changed_cap_charged,
                    &mut self.charged,
                    &mut payer,
                    "a transaction's changes",
                );
                let dropped_keys = std::mem::take(&mut self.key_pool);
                drop(dropped_keys);
                let freed_pool = std::mem::take(&mut self.key_pool_cap_charged)
                    .saturating_add(std::mem::take(&mut self.key_pool_keys_charged));
                payer.release(freed_pool);
            }

            // The emptied `locked` is charged on its own and freed past its high water or while
            // a memory waiter is parked, whether or not this transaction wrote. The emptied
            // `reads` and `trees` keep their capacity only charged: the reads' charge covers it
            // first, any shortfall is reserved, and a refusal frees them.
            update_scratch_ewma(&mut self.ewma_locked_len, used_locked);
            let locked_high = self
                .ewma_locked_len
                .saturating_mul(SCRATCH_HIGH_WATER_MULTIPLIER);
            if self.locked.capacity() > 0
                && (u64::try_from(self.locked.capacity()).unwrap_or(u64::MAX) > locked_high
                    || memory::has_waiters())
            {
                let mut payer = CreditPayer {
                    lease: &mut self.credit_lease,
                    budget: cb,
                };
                free_emptied_charged(&mut self.locked, &mut self.locked_cap_charged, &mut payer);
            }
            update_scratch_ewma(&mut self.ewma_reads_len, used_reads);
            contract_emptied(&mut self.reads.points, self.ewma_reads_len);
            contract_emptied(&mut self.reads.spans, self.ewma_reads_len);
            if u64::try_from(self.reads.whole_trees.capacity()).unwrap_or(u64::MAX)
                > self
                    .ewma_reads_len
                    .saturating_mul(SCRATCH_HIGH_WATER_MULTIPLIER)
                || memory::has_waiters()
            {
                self.reads.whole_trees = FxHashSet::default();
            }
            contract_emptied(&mut self.trees, self.ewma_trees_len);
            let retained = self
                .reads
                .capacity_bytes()
                .saturating_add(capacity_bytes(&self.trees));
            let retained_charged = {
                let mut payer = CreditPayer {
                    lease: &mut self.credit_lease,
                    budget: cb,
                };
                let covered = match retained.checked_sub(read_bytes) {
                    None | Some(0) => true,
                    Some(short) => payer
                        .reserve_u64("a transaction's pooled buffers", short)
                        .is_ok(),
                };
                if covered {
                    payer.release(read_bytes.saturating_sub(retained));
                    retained
                } else {
                    self.reads = Reads::default();
                    self.trees = Vec::new();
                    payer.release(read_bytes);
                    0
                }
            };

            if let Some(lease) = self.credit_lease.as_mut() {
                lease.park();
            } else {
                return;
            }

            if matches!(recycle, ScratchRecycle::KeepInPlace) {
                self.read_bytes = retained_charged;
                self.charged = self.redo.charged.saturating_add(self.changed_cap_charged);
                return;
            }

            let Some(out) = scratch_out else {
                self.read_bytes = retained_charged;
                self.charged = self.redo.charged.saturating_add(self.changed_cap_charged);
                return;
            };
            let Some(budget) = self.budget.take() else {
                return;
            };
            let Some(arena) = self.arena.take() else {
                self.budget = Some(budget);
                return;
            };
            let Some(lease) = self.credit_lease.take() else {
                self.budget = Some(budget);
                self.arena = Some(arena);
                return;
            };

            let snap_workers = self.snap_workers.take();
            let statuses = self.statuses.take();
            let tx_next = std::mem::take(&mut self.tx_next);
            let tx_end = std::mem::take(&mut self.tx_end);
            let redo = std::mem::replace(&mut self.redo, RedoBuf::new());
            let changed = std::mem::take(&mut self.changed);
            let changed_cap_charged = std::mem::take(&mut self.changed_cap_charged);
            let key_pool = std::mem::take(&mut self.key_pool);
            let key_pool_cap_charged = std::mem::take(&mut self.key_pool_cap_charged);
            let key_pool_keys_charged = std::mem::take(&mut self.key_pool_keys_charged);
            let trees = std::mem::take(&mut self.trees);
            let locked = std::mem::take(&mut self.locked);
            let locked_cap_charged = std::mem::take(&mut self.locked_cap_charged);
            let reads = std::mem::take(&mut self.reads);
            let rowid_table = self.rowid_table.take();
            let commit_waiter = self.commit_waiter.take();
            // Ownership of `redo.charged + changed_cap_charged` and `locked_cap_charged` moved
            // into `TxnScratch`.
            self.charged = 0;

            *out = Some(TxnScratch {
                budget: Some(budget),
                snap_workers,
                statuses,
                tx_next,
                tx_end,
                arena: Some(arena),
                lease: Some(lease),
                redo,
                changed,
                changed_cap_charged,
                key_pool,
                key_pool_cap_charged,
                key_pool_keys_charged,
                trees,
                locked,
                locked_cap_charged,
                reads,
                retained_charged,
                ewma_redo_bytes: self.ewma_redo_bytes,
                ewma_changed_len: self.ewma_changed_len,
                ewma_key_bytes: self.ewma_key_bytes,
                ewma_trees_len: self.ewma_trees_len,
                ewma_locked_len: self.ewma_locked_len,
                ewma_reads_len: self.ewma_reads_len,
                rowid_table,
                commit_waiter,
            });
            return;
        }

        // Free transaction-local Vec/Redo/Reads/KeyPool buffers BEFORE releasing credit so freed
        // memory never outlives its accounting.
        let changed = std::mem::take(&mut self.changed);
        self.changed_cap_charged = 0;
        let inline_writes = std::mem::take(&mut self.inline_writes);
        let inline_writes_charged = std::mem::take(&mut self.inline_writes_cap_charged);
        let key_pool = std::mem::take(&mut self.key_pool);
        let key_pool_charged = std::mem::take(&mut self.key_pool_cap_charged)
            .saturating_add(std::mem::take(&mut self.key_pool_keys_charged));
        let redo_bytes = std::mem::take(&mut self.redo.bytes);
        self.redo.op_count = 0;
        self.redo.charged = 0;
        let reads = std::mem::take(&mut self.reads);
        let locked = std::mem::take(&mut self.locked);
        self.locked_used = 0;
        let trees = std::mem::take(&mut self.trees);
        let arena = self.arena.take();
        self.rowid_table = None;
        drop(changed);
        drop(inline_writes);
        drop(key_pool);
        drop(redo_bytes);
        drop(reads);
        drop(locked);
        let locked_charged = std::mem::take(&mut self.locked_cap_charged);
        drop(trees);
        drop(arena);

        let charged = std::mem::take(&mut self.charged);
        let read_bytes = std::mem::take(&mut self.read_bytes);
        let refund = charged
            .checked_add(read_bytes)
            .and_then(|s| s.checked_add(key_pool_charged))
            .and_then(|s| s.checked_add(inline_writes_charged))
            .and_then(|s| s.checked_add(locked_charged));
        // The footprint is an EWMA sample and saturates; the refund is released exactly.
        let total_footprint = refund.unwrap_or(u64::MAX);

        if total_footprint > 0 {
            if let Some(ref mut lease) = self.credit_lease {
                lease.record_txn_footprint(total_footprint);
            }
            if let Some(refund) = refund {
                self.release_credit(refund);
            } else {
                self.release_credit(charged);
                self.release_credit(read_bytes);
                self.release_credit(key_pool_charged);
                self.release_credit(inline_writes_charged);
                self.release_credit(locked_charged);
            }
        }
    }

    fn release_buffers_and_charge(&mut self) {
        self.finish_buffers(ScratchRecycle::Drop, None);
    }
}

impl Drop for Txn {
    fn drop(&mut self) {
        self.discard_staged_fresh_from(0);
        if let Err(error) = self.release_escrow_from(0) {
            tracing::error!(
                target: "amphora.escrow",
                event = "escrow.release_on_drop_failed",
                %error,
                "a dropped transaction could not give its escrow headroom back"
            );
        }
        // Mark the transaction aborted BEFORE releasing rowid allocator active-user registrations
        // so no concurrent sole-user rewind can observe this transaction as still open.
        if !self.finalized {
            let raw = self.id ^ TX;
            if let Some(overflow) = self.overflow.take() {
                // A row this transaction wrote still names `raw` until collection stamps it, so
                // the id stays resolvable (as `Writer::Aborted`) rather than retired, as
                // `Versioned::commit` keeps it when stamping is cut short. One that never wrote
                // was never named by a row, so no reader can be resolving it.
                if self.changed.is_empty() && self.mutation_seq == 0 {
                    overflow.forget_unnamed(raw);
                } else if self.changed.is_empty() {
                    overflow.abort_and_retire(raw);
                } else {
                    let _ = overflow.set_status(raw, STATUS_ABORTED);
                }
            } else if let Some(ref statuses) = self.statuses {
                // Dropped with no pool to take its versions out, the heads and inline cells it
                // wrote keep naming `raw`, so its slab must outlive them.
                let _ = if self.changed.is_empty() {
                    statuses.abort(raw)
                } else {
                    statuses.abort_holding(raw)
                };
            }
            self.finalized = true;
        }
        if self.tx_next < self.tx_end {
            if let Some(ref statuses) = self.statuses {
                statuses.abandon_unused(self.tx_next, self.tx_end);
            }
            self.tx_next = self.tx_end;
        }
        if !self.inline_writes.is_empty() {
            if let Some(table) = self.rowid_table.as_ref().and_then(Weak::upgrade) {
                for loc in self.inline_writes.drain(..) {
                    if let Some((tree_id, key)) = self.changed.get(loc.changed_idx) {
                        if let Some(slot_id) = tree_id.checked_add(1) {
                            if let Some(entry) = table.get_initialized_unpinned(slot_id) {
                                entry.with_vtree(|t| {
                                    t.remove_open_inline(
                                        usize::try_from(loc.open_shard).unwrap_or(0),
                                        self.id,
                                        key.as_slice(),
                                    );
                                });
                            }
                        }
                    }
                }
            } else {
                self.inline_writes.clear();
            }
        }
        if !self.rowid_trees.is_empty() {
            if let Some(table) = self.rowid_table.as_ref().and_then(Weak::upgrade) {
                for track in self.rowid_trees.drain(..) {
                    if let Some(slot_id) = track.tree_id.checked_add(1) {
                        if let Some(entry) = table.get_initialized_unpinned(slot_id) {
                            entry.with_vtree(|t| {
                                let _ = t.rowid_leave_user(track.shard);
                            });
                        }
                    }
                }
            } else {
                self.rowid_trees.clear();
            }
        }
        if !self.slot_released {
            if let Some(ref snap_workers) = self.snap_workers {
                snap_workers.release_txn_slot(self.snap_slot);
            }
            self.slot_released = true;
        }
        self.release_buffers_and_charge();
    }
}

/// A row [`VTree::lock`] took for a transaction ([`Txn::locked`]): `changed` indexes its entry in
/// the transaction's `changed`. `written` is set once a put or remove of the row follows while it
/// is the newest lock ([`Txn::note_written`]), and cleared by a rollback to a [`Savepoint`];
/// clear, the commit looks the row up in the redo to know whether it was written.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct LockedRow {
    changed: usize,
    written: bool,
}

/// A place in a transaction to roll back to: byte offset and op count in [`RedoBuf`], changed
/// and locked row counts, and [`TxnArena`] savepoint mark when it was taken. Good until the
/// transaction rolls back to one taken before it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Savepoint {
    txn: u64,
    ops_bytes: usize,
    ops_count: u32,
    changed: usize,
    locked: usize,
    arena_mark: Option<SavepointMark>,
    rowid_trees_len: usize,
    rowid_marks: [RowidTreeMark; ROWID_INLINE_TREES],
    /// The escrow reservations it held ([`Txn::escrow`]).
    escrow_len: usize,
    /// Staged fresh tree builds held when this savepoint was taken.
    staged_fresh_len: usize,
}

pub(super) fn no_tree(id: u64) -> LimboError {
    LimboError::InternalError(format!("versioned storage: no tree {id}"))
}

/// Whether `cell` is one a promotion ([`VTree::take`]) moved out of the leaf into a head: a
/// versioned cell no longer carrying an inline writer.
fn promoted_cell(cell: Cell<'_>) -> bool {
    cell.flags.versioned && cell.inline_writer.is_none()
}

fn unknown_writer(writer: u64) -> LimboError {
    LimboError::InternalError(format!(
        "versioned storage: a version written by transaction {} the clock no longer knows",
        writer ^ TX
    ))
}

/// A row: its tree and its key.
type Row<'a> = (u64, &'a [u8]);

#[cfg(test)]
std::thread_local! {
    /// Runs once on its thread after a cell's writer word was read and before the clock pins the
    /// reclaim epoch to resolve it: the window in which the word's status can be retired.
    static BEFORE_RESOLVE_PIN: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn before_resolve_pin() {
    if let Some(hook) = BEFORE_RESOLVE_PIN.with(|h| h.borrow_mut().take()) {
        hook();
    }
}

impl Clock {
    /// A clock whose versions and records may hold `budget` bytes.
    pub fn new(budget: u64) -> Self {
        Self::within(Budget::new(budget))
    }

    /// A clock whose versions and records are held to `budget`.
    pub fn within(budget: Budget) -> Self {
        let initial_workers =
            budget_shard_count().clamp(1, usize::from(VersionHandle::MAX_WORKERS));
        let max_workers = usize::from(VersionHandle::MAX_WORKERS);
        let writing_shards: Box<[WritingShard]> = (0..contention_shard_count())
            .map(|_| CachePadded(Mutex::new(FxHashMap::default())))
            .collect();
        let par_lane_count = contention_shard_count();
        let par_lanes: Box<[ParEpochLane]> =
            (0..par_lane_count).map(|_| ParEpochLane::new()).collect();
        let par_lane_shift = par_lane_count.trailing_zeros();
        Self {
            visible: CachePadded(AtomicU64::new(0)),
            committed_floor: CachePadded(AtomicU64::new(0)),
            durable_visible: CachePadded(AtomicU64::new(0)),
            unflushed_external_ts: AtomicU64::new(0),
            durable_bounded: AtomicBool::new(false),
            deferred_writers: AtomicUsize::new(0),
            gc_floor: CachePadded(AtomicU64::new(0)),
            out_first_seq: CachePadded(AtomicU64::new(0)),
            max_out_first_commit_ts: CachePadded(AtomicU64::new(0)),
            publish_gate: ShardedGate::new(),
            par_lanes,
            par_lane_shift,
            epoch_base: CachePadded(AtomicU64::new(0)),
            pending_seal_from: CachePadded(AtomicU64::new(u64::MAX)),
            seal_in_flight: CachePadded(AtomicU64::new(0)),
            seal_in_flight_from: AtomicU64::new(0),
            epoch_dirty: CachePadded(AtomicBool::new(false)),
            parallel_max_ts: CachePadded(AtomicU64::new(0)),
            any_parallel: CachePadded(AtomicBool::new(false)),
            next_tx: CachePadded(AtomicU64::new(0)),
            statuses: Arc::new(TxnStatusTable::new_ring_infallible(
                STATUS_SLAB_LEN,
                status_max_slabs(),
            )),
            overflow: OnceLock::new(),
            snap_workers: Arc::new(WorkerTable::new_segmented_infallible(
                initial_workers,
                max_workers,
            )),
            op_workers: Arc::new(WorkerTable::new_segmented_infallible(
                initial_workers,
                max_workers,
            )),
            writing_shards,
            writing_idle: Mutex::new(WritingIdle::default()),
            writing_idle_waiters: AtomicUsize::new(0),
            waits: Mutex::new(Waits::default()),
            waiting: AtomicU64::new(0),
            budget,
            hot_keys: OnceLock::new(),
            hot_keys_charged: AtomicU64::new(0),
        }
    }

    /// What versions, transactions' records and kept commits hold, and may.
    pub fn budget(&self) -> &Budget {
        &self.budget
    }

    /// Reclaims completed status slabs and retired overflow entries whose retirement epoch has
    /// been passed by all active operation guards (`op_workers`), never stalling behind
    /// long-lived SQL snapshots.
    fn try_reclaim_status_slabs(&self) {
        let _ = self.statuses.retire_completed_advancing(&self.op_workers);
        let wm = self.op_workers.gc_snapshot(&self.visible);
        let _ = self.statuses.reclaim(wm.min_active_epoch);
        if let Some(overflow) = self.overflow.get() {
            overflow.reclaim(wm.min_active_epoch);
        }
    }

    /// Advances `next_tx` past the end of `n`'s slab after a `Busy` spill to `OverflowStates`, so
    /// subsequent callers move to the next generation instead of pulling further IDs from the
    /// poisoned slab.
    #[inline]
    fn advance_next_tx_past_slab(&self, n: u64, slab_len_u64: u64) {
        if let Some(slab_end) = n
            .checked_div(slab_len_u64)
            .and_then(|s| s.checked_add(1))
            .and_then(|s| s.checked_mul(slab_len_u64))
        {
            self.next_tx.fetch_max(slab_end, Ordering::AcqRel);
        }
    }

    /// The newest commit published now (lane g7s2-19, `AC-NS.2.1`), read without the publish
    /// gate: `visible`, which a commit passes only once its rows are readable and a seal only once
    /// it has folded its epoch in. A commit's work under the publish lock (the pager's header
    /// among it, `durable::Database::commit_with`) happens before its timestamp is published, so
    /// whatever begins after this read sees the work of every commit up to it. It never goes
    /// back, and is behind [`Clock::at_publish`] only by parallel-epoch commits no seal has
    /// folded in yet.
    #[inline]
    pub fn published(&self) -> Ts {
        self.visible.load(Ordering::Acquire)
    }

    /// Enables durable-snapshot reads anchored at `durable_visible` (`<= visible`).
    pub fn enable_durable_snapshots(&self, durable: Ts) {
        let clamped = durable.min(self.visible.load(Ordering::Acquire));
        self.durable_visible.fetch_max(clamped, Ordering::Release);
        self.durable_bounded.store(true, Ordering::Release);
    }

    /// Advances the durable published watermark up to `ts`, clamped to `visible` and to the base
    /// of every parallel epoch whose `Op::EpochSeal` is not yet durable: the active epoch
    /// (`epoch_base`), a sealed one awaiting its marker (`pending_seal_from`), and a reserved
    /// marker not yet on disk (`seal_in_flight_from`). Recovery replays none of an epoch's commits
    /// until its marker is on disk (`T-T1.3.1`).
    ///
    /// Read order mirrors the writers' order under `publish_gate.write()`: [`Clock::seal_locked`]
    /// stores `pending_seal_from` before `visible`, and [`Clock::seal_for_durable_flush`] stores
    /// `seal_in_flight_from` and `seal_in_flight` before `visible` and before clearing
    /// `pending_seal_from`, so a `visible` read here is never newer than the clamps read after it.
    #[inline]
    pub fn advance_durable(&self, ts: Ts) {
        let clamped = ts
            .min(self.visible.load(Ordering::Acquire))
            .min(self.seal_fence());
        if self.durable_visible.load(Ordering::Acquire) < clamped {
            self.durable_visible.fetch_max(clamped, Ordering::Release);
        }
    }

    /// The newest timestamp no unsealed parallel epoch, pending seal, or seal still being
    /// written holds back (`Ts::MAX` when none does): a parallel epoch's commits are durable
    /// only once the `Op::EpochSeal` sealing them is (`T-T1.3.1`).
    #[must_use]
    pub fn seal_fence(&self) -> Ts {
        // Loaded in the reverse of the order `seal_locked` and `seal_for_flush` store them, so a
        // load that sees one step of a seal also sees every step stored before it: a sealed epoch
        // is never missed between its `epoch_dirty` clearing and its `pending_seal_from` setting.
        let base = self.epoch_base.load(Ordering::Acquire);
        let dirty = self.epoch_dirty.load(Ordering::Acquire);
        let mut fence = self.pending_seal_from.load(Ordering::Acquire);
        if dirty {
            fence = fence.min(base);
        }
        if self.seal_in_flight.load(Ordering::Acquire) != 0 {
            fence = fence.min(self.seal_in_flight_from.load(Ordering::Acquire));
        }
        fence
    }

    /// Highest commit timestamp known to be both published and durable on disk.
    #[inline]
    #[must_use]
    pub fn durable_published(&self) -> Ts {
        self.durable_visible.load(Ordering::Acquire)
    }

    /// Records that commit timestamp `ts` was exposed externally without a durability barrier
    /// (e.g. a `PRAGMA synchronous = OFF` commit or read).
    #[inline]
    pub fn record_unflushed_external(&self, ts: Ts) {
        if ts > self.durable_visible.load(Ordering::Acquire)
            && ts > self.unflushed_external_ts.load(Ordering::Acquire)
        {
            self.unflushed_external_ts.fetch_max(ts, Ordering::Release);
        }
    }

    /// Highest commit timestamp exposed externally without a durability barrier.
    #[inline]
    #[must_use]
    pub fn unflushed_external(&self) -> Ts {
        self.unflushed_external_ts.load(Ordering::Acquire)
    }

    /// Registers a connection entering internal deferred group-commit mode (`SyncMode::Deferred`).
    #[inline]
    pub(crate) fn enter_deferred_writer(&self) {
        self.deferred_writers.fetch_add(1, Ordering::AcqRel);
    }

    /// Unregisters a connection leaving internal deferred group-commit mode (`SyncMode::Deferred`).
    #[inline]
    pub(crate) fn leave_deferred_writer(&self) {
        let _ = self
            .deferred_writers
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(1))
            });
    }

    /// Returns `true` while at least one deferred-sync group-commit writer is registered.
    #[inline]
    pub(crate) fn has_deferred_writers(&self) -> bool {
        self.deferred_writers.load(Ordering::Acquire) > 0
    }

    /// Advances the GC reclamation floor strictly before pruning row versions or validation
    /// history (`SeqCst` Dekker-paired with durable snapshot pinning).
    #[inline]
    fn advance_gc_floor(&self, ts: Ts) {
        if ts > self.gc_floor.load(Ordering::Acquire) {
            self.gc_floor.fetch_max(ts, Ordering::SeqCst);
        }
    }

    /// Records under `Clock::publish` (before `visible` advances) that a commit at `ts` carried an
    /// outgoing SSI `rw`-antidependency (`out_first.is_some()`).
    #[inline]
    fn record_out_first(&self, ts: Ts) {
        self.max_out_first_commit_ts
            .0
            .fetch_max(ts, Ordering::Release);
        self.out_first_seq.0.fetch_add(1, Ordering::Release);
    }

    /// Current monotonic counter of commits with `out_first.is_some()`.
    #[inline]
    #[must_use]
    pub(crate) fn out_first_seq(&self) -> u64 {
        self.out_first_seq.0.load(Ordering::Acquire)
    }

    /// Highest commit timestamp whose commit carried `out_first.is_some()`.
    #[inline]
    #[must_use]
    pub(crate) fn max_out_first_commit_ts(&self) -> Ts {
        self.max_out_first_commit_ts.0.load(Ordering::Acquire)
    }

    /// Returns `true` when no currently open transaction started before `ts` (Ports & Grittner
    /// PVLDB 2012 §4.3 safe-snapshot condition for read-only SSI transactions).
    #[inline]
    #[must_use]
    pub(crate) fn has_no_older_open_txn(&self, ts: Ts) -> bool {
        self.snap_workers.oldest_txn_ts(&self.visible) >= ts
    }

    /// Clock source bounding version/history reclamation: stays at `durable_visible` only while
    /// internal deferred group-commit writers are active with no externally visible undurable
    /// state; otherwise uses `visible` so non-deferred and columnar workloads reclaim immediately
    /// (`CLAUDE.md §2`).
    #[inline]
    fn gc_clock_source(&self) -> &AtomicU64 {
        if self.durable_bounded.load(Ordering::Acquire)
            && (self.deferred_writers.load(Ordering::Acquire) > 0
                || self.epoch_dirty.load(Ordering::Acquire)
                || self.durable_visible.load(Ordering::Acquire)
                    < self.visible.load(Ordering::Acquire))
            && self.unflushed_external_ts.load(Ordering::Acquire)
                <= self.durable_visible.load(Ordering::Acquire)
        {
            &self.durable_visible
        } else {
            &self.visible
        }
    }

    #[inline]
    fn snapshot_floor(&self) -> &AtomicU64 {
        if self.durable_bounded.load(Ordering::Acquire) {
            &self.durable_visible
        } else {
            &self.visible
        }
    }

    /// Ends a read-only snapshot that began at `start` ([`Clock::snapshot`]).
    pub fn close(&self, start: Ts) {
        self.snap_workers.close_read_snapshot(start);
    }

    /// Shared handle to this clock's snapshot worker table for per-statement leased read slots.
    #[inline]
    pub(crate) fn snap_workers(&self) -> &Arc<WorkerTable> {
        &self.snap_workers
    }

    /// Leases a dedicated read-only snapshot slot (`in_use = true`, `snap_ts = TS_UNPINNED`) so
    /// repeated point reads avoid per-query `in_use` CAS while preserving exact GC watermarks.
    pub(crate) fn acquire_leased_read_slot(&self, hint: Option<usize>) -> Result<usize> {
        self.snap_workers.acquire_leased_read_slot(hint)
    }

    /// Pins a durable read-only snapshot into a caller-leased slot returned by
    /// [`Clock::acquire_leased_read_slot`]. Returns `Ok(None)` if GC advanced `gc_floor` past the
    /// pinned durable watermark (caller falls back to a standard `visible` transaction).
    #[inline]
    pub(crate) fn pin_leased_durable_read_snapshot(&self, slot: usize) -> Result<Option<Snapshot>> {
        self.pin_leased_read_snapshot_on(slot, self.snapshot_floor())
    }

    /// [`Clock::pin_leased_durable_read_snapshot`] at every commit published now, any parallel
    /// epoch sealed in first: the snapshot a transaction begun now reads ([`Clock::begin`]).
    #[inline]
    pub(crate) fn pin_leased_latest_read_snapshot(&self, slot: usize) -> Result<Option<Snapshot>> {
        let _ = self.seal_if_dirty();
        self.pin_leased_read_snapshot_on(slot, &self.visible)
    }

    #[inline]
    fn pin_leased_read_snapshot_on(
        &self,
        slot: usize,
        floor: &AtomicU64,
    ) -> Result<Option<Snapshot>> {
        let start = self.snap_workers.pin_leased_read_snapshot(slot, floor)?;
        // `publish_snapshot` already executed `fence(SeqCst)` after publishing `slot.snap_ts`, so
        // `Acquire` orders this load strictly after the Dekker fence.
        if start < self.gc_floor.load(Ordering::Acquire) {
            self.snap_workers.unpin_leased_read_snapshot(slot);
            return Ok(None);
        }
        Ok(Some(Snapshot { start, own: None }))
    }

    /// Unpins a snapshot on a caller-leased slot without releasing the slot lease (`1` `Release`
    /// store).
    #[inline]
    pub(crate) fn unpin_leased_read_snapshot(&self, slot: usize) {
        self.snap_workers.unpin_leased_read_snapshot(slot);
    }

    /// Releases a read-only snapshot slot pinned via [`Clock::pin_durable_read_snapshot_slot`] in
    /// O(1) without scanning the worker table.
    #[inline]
    pub(crate) fn close_snapshot_slot(&self, slot: usize) {
        self.snap_workers.release_read_snapshot_slot(slot);
    }

    /// A read-only snapshot of every commit published now; [`Clock::close`] it.
    pub fn snapshot(&self) -> Result<Snapshot> {
        let _ = self.seal_if_dirty();
        let start = self.snap_workers.pin_read_snapshot(&self.visible)?;
        Ok(Snapshot { start, own: None })
    }

    /// Pins a lightweight read-only durable snapshot (`Access::Read`) into a hinted `WorkerSlot`
    /// with zero `Txn`, zero `TxnStatusTable`, and zero `CreditLease` overhead. Returns
    /// `Ok(None)` if GC already advanced `gc_floor` past the pinned `durable_visible` timestamp
    /// (caller falls back to a standard `visible` transaction).
    #[inline]
    pub(crate) fn pin_durable_read_snapshot_slot(
        &self,
        hint: Option<usize>,
    ) -> Result<Option<(usize, Snapshot)>> {
        let (slot, start) = self
            .snap_workers
            .pin_read_snapshot_slot(self.snapshot_floor(), hint)?;
        if start < self.gc_floor.load(Ordering::SeqCst) {
            self.snap_workers.release_read_snapshot_slot(slot);
            return Ok(None);
        }
        Ok(Some((slot, Snapshot { start, own: None })))
    }

    /// A transaction on a snapshot of every commit published now.
    pub fn begin(&self) -> Result<Txn> {
        let _ = self.seal_if_dirty();
        self.begin_inner(None, &self.visible)
    }

    /// A transaction on a snapshot of every commit published now, reusing a connection's warmed
    /// [`TxnScratch`] (`TxnArena` + `CreditLease`) with zero upfront heap allocations.
    pub fn begin_with_scratch(&self, scratch: TxnScratch) -> Result<Txn> {
        let _ = self.seal_if_dirty();
        self.begin_with_scratch_at_visible(scratch)
    }

    /// Like [`Clock::begin_with_scratch`], without sealing the active parallel write epoch first:
    /// used strictly for autocommit blind writes (`switch::Opening::AutocommitBlindWrite`), whose
    /// one probe seals and renews lazily if it meets a key committed past its snapshot. The
    /// renewal is owed whatever the epoch looks like now: another thread may seal it between this
    /// snapshot and the probe.
    pub(crate) fn begin_with_scratch_unsealed(&self, scratch: TxnScratch) -> Result<Txn> {
        let mut txn = self.begin_with_scratch_at_visible(scratch)?;
        txn.seal_deferred = true;
        Ok(txn)
    }

    /// A transaction on a snapshot pinned at `visible` as it stands, reusing `scratch`.
    fn begin_with_scratch_at_visible(&self, scratch: TxnScratch) -> Result<Txn> {
        if !scratch
            .budget
            .as_ref()
            .is_some_and(|b| Arc::ptr_eq(b, &self.budget.inner))
        {
            return Err(LimboError::InvalidArgument(
                "versioned storage: transaction scratch belongs to a different memory budget"
                    .into(),
            ));
        }
        self.begin_inner(Some(scratch), &self.visible)
    }

    /// A transaction on a snapshot of every durable published commit (`durable_visible`),
    /// reusing a connection's warmed [`TxnScratch`]. Because every row visible to this snapshot
    /// is already durable on disk before the transaction begins, an unwritten `FULL` read ends
    /// with zero redo flushes while preserving strict linearizability (`AC-NS.2.1`, `T-T1.3.1`).
    /// Falls back cleanly to `visible` if GC already reclaimed past `durable_visible`.
    pub fn begin_durable_with_scratch(&self, scratch: TxnScratch) -> Result<Txn> {
        if !scratch
            .budget
            .as_ref()
            .is_some_and(|b| Arc::ptr_eq(b, &self.budget.inner))
        {
            return Err(LimboError::InvalidArgument(
                "versioned storage: transaction scratch belongs to a different memory budget"
                    .into(),
            ));
        }
        let mut txn = self.begin_inner(Some(scratch), self.snapshot_floor())?;
        if txn.start < self.gc_floor.load(Ordering::SeqCst) {
            self.renew(&mut txn)?;
        }
        Ok(txn)
    }

    /// Re-begins an already-finalized, buffer-warm [`Txn`] directly in place on the heap, avoiding
    /// all `Txn` / `TxnScratch` struct copies (`no-shared-writes`, `data-structures-first`).
    pub(crate) fn rebegin_in_place(
        &self,
        txn: &mut Txn,
        durable_only: bool,
        skip_seal: bool,
    ) -> Result<()> {
        if !txn.can_rebegin_in_place() {
            return Err(LimboError::InvalidArgument(
                "versioned storage: transaction is not eligible for in-place rebegin".into(),
            ));
        }
        if !txn
            .budget
            .as_ref()
            .is_some_and(|b| Arc::ptr_eq(b, &self.budget.inner))
        {
            return Err(LimboError::InvalidArgument(
                "versioned storage: transaction belongs to a different memory budget".into(),
            ));
        }
        if !durable_only && !skip_seal {
            let _ = self.seal_if_dirty();
        }
        let clock_source = if durable_only {
            self.snapshot_floor()
        } else {
            &self.visible
        };
        let (snap_slot, start) = self.snap_workers.pin_txn_snapshot(clock_source)?;
        let slab_len_u64 = u64::try_from(self.statuses.slab_len()).unwrap_or(1);

        let same_clock = txn
            .statuses
            .as_ref()
            .is_some_and(|st| Arc::ptr_eq(st, &self.statuses));
        let reused_from_slab = same_clock && txn.tx_next < txn.tx_end;
        let (n, mut tx_next, mut tx_end) = if reused_from_slab {
            let n = txn.tx_next;
            let next = n.saturating_add(1);
            (n, next, txn.tx_end)
        } else {
            if txn.tx_next < txn.tx_end {
                if let Some(ref st) = txn.statuses {
                    st.abandon_unused(txn.tx_next, txn.tx_end);
                }
                txn.tx_next = 0;
                txn.tx_end = 0;
            }
            let leased = loop {
                let cur = self.next_tx.load(Ordering::Acquire);
                let off = cur.checked_rem(slab_len_u64).unwrap_or(0);
                let take = slab_len_u64.saturating_sub(off).max(1);
                let Some(end) = cur.checked_add(take) else {
                    self.snap_workers.release_txn_slot(snap_slot);
                    return Err(LimboError::IntegerOverflow);
                };
                if self
                    .next_tx
                    .compare_exchange_weak(cur, end, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    break (cur, cur.saturating_add(1), end);
                }
            };
            if leased.0 > 0
                && self.statuses.occupied_slabs()
                    >= self.statuses.max_slabs().checked_div(4).unwrap_or(1).max(1)
            {
                self.try_reclaim_status_slabs();
            }
            leased
        };

        if n >= TX {
            self.snap_workers.release_txn_slot(snap_slot);
            return Err(LimboError::IntegerOverflow);
        }
        let overflow = match self.statuses.begin_advancing(n) {
            Ok(()) => None,
            Err(LimboError::Busy) => {
                self.try_reclaim_status_slabs();
                match self.statuses.begin_advancing_or_skip(n) {
                    Ok(()) => None,
                    Err(LimboError::Busy) => {
                        self.advance_next_tx_past_slab(n, slab_len_u64);
                        if tx_next < tx_end {
                            if reused_from_slab {
                                self.statuses.abandon_unused(n, tx_end);
                            }
                            tx_next = 0;
                            tx_end = 0;
                        }
                        let overflow = Arc::clone(self.overflow.get_or_init(|| {
                            Arc::new(OverflowStates::new(
                                Arc::clone(&self.op_workers),
                                Arc::clone(self.budget.credit_budget()),
                            ))
                        }));
                        if let Err(e) = overflow.insert_open(n) {
                            self.snap_workers.release_txn_slot(snap_slot);
                            return Err(e);
                        }
                        Some(overflow)
                    }
                    Err(e) => {
                        if !reused_from_slab && tx_next < tx_end {
                            self.statuses.abandon_unused(tx_next, tx_end);
                        }
                        self.snap_workers.release_txn_slot(snap_slot);
                        return Err(e);
                    }
                }
            }
            Err(e) => {
                if !reused_from_slab && tx_next < tx_end {
                    self.statuses.abandon_unused(tx_next, tx_end);
                }
                self.snap_workers.release_txn_slot(snap_slot);
                return Err(e);
            }
        };

        if let Some(ref mut lease) = txn.credit_lease {
            let _ = lease.resume();
        }
        if !same_clock {
            txn.statuses = Some(Arc::clone(&self.statuses));
        }
        if !txn
            .snap_workers
            .as_ref()
            .is_some_and(|w| Arc::ptr_eq(w, &self.snap_workers))
        {
            txn.snap_workers = Some(Arc::clone(&self.snap_workers));
        }

        txn.id = TX | n;
        txn.start = start;
        txn.max_seen = start;
        txn.seal_deferred = !durable_only && skip_seal;
        txn.mutation_seq = 0;
        txn.schema_seen = start;
        txn.snap_slot = snap_slot;
        txn.tx_next = tx_next;
        txn.tx_end = tx_end;
        txn.finalized = false;
        txn.slot_released = false;
        txn.overflow = overflow;
        txn.started_at = if self.hot_keys.get().is_some() {
            Some(Instant::now())
        } else {
            None
        };
        txn.writer = None;
        txn.writing_shard = 0;
        txn.pg_next_oid_high_water = 0;
        txn.header_base = None;
        txn.charged = txn.redo.charged.saturating_add(txn.changed_cap_charged);
        txn.head_bytes_charged = 0;
        txn.rules = Rules::default();
        txn.siread = false;
        txn.reading = None;
        txn.fww_subsumed_end = 0;
        txn.rowid_trees.clear();

        if durable_only && txn.start < self.gc_floor.load(Ordering::SeqCst) {
            self.renew(txn)?;
        }
        Ok(())
    }

    fn begin_inner(
        &self,
        mut scratch: Option<TxnScratch>,
        clock_source: &AtomicU64,
    ) -> Result<Txn> {
        let (snap_slot, start) = self.snap_workers.pin_txn_snapshot(clock_source)?;
        let slab_len_u64 = u64::try_from(self.statuses.slab_len()).unwrap_or(1);

        let has_scratch = scratch.is_some();
        let reused_from_scratch = scratch.as_mut().and_then(|s| {
            let same_clock = s
                .statuses
                .as_ref()
                .is_some_and(|st| Arc::ptr_eq(st, &self.statuses));
            if same_clock && s.tx_next < s.tx_end {
                let n = s.tx_next;
                s.tx_next = n.saturating_add(1);
                Some((n, s.tx_next, s.tx_end))
            } else {
                None
            }
        });

        let (n, mut tx_next, mut tx_end) = if let Some((n, next, end)) = reused_from_scratch {
            (n, next, end)
        } else if has_scratch {
            let leased = loop {
                let cur = self.next_tx.load(Ordering::Acquire);
                let off = cur.checked_rem(slab_len_u64).unwrap_or(0);
                let take = slab_len_u64.saturating_sub(off).max(1);
                let Some(end) = cur.checked_add(take) else {
                    self.snap_workers.release_txn_slot(snap_slot);
                    return Err(LimboError::IntegerOverflow);
                };
                if self
                    .next_tx
                    .compare_exchange_weak(cur, end, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    break (cur, cur.saturating_add(1), end);
                }
            };
            if leased.0 > 0
                && self.statuses.occupied_slabs()
                    >= self.statuses.max_slabs().checked_div(4).unwrap_or(1).max(1)
            {
                self.try_reclaim_status_slabs();
            }
            leased
        } else {
            let cur = self.next_tx.fetch_add(1, Ordering::AcqRel);
            if cur > 0
                && cur.is_multiple_of(slab_len_u64)
                && self.statuses.occupied_slabs()
                    >= self.statuses.max_slabs().checked_div(4).unwrap_or(1).max(1)
            {
                self.try_reclaim_status_slabs();
            }
            (cur, 0, 0)
        };

        if n >= TX {
            self.snap_workers.release_txn_slot(snap_slot);
            return Err(LimboError::IntegerOverflow);
        }
        let overflow = match self.statuses.begin_advancing(n) {
            Ok(()) => None,
            Err(LimboError::Busy) => {
                self.try_reclaim_status_slabs();
                match self.statuses.begin_advancing_or_skip(n) {
                    Ok(()) => None,
                    Err(LimboError::Busy) => {
                        self.advance_next_tx_past_slab(n, slab_len_u64);
                        if tx_next < tx_end {
                            if reused_from_scratch.is_some() {
                                self.statuses.abandon_unused(n, tx_end);
                            }
                            tx_next = 0;
                            tx_end = 0;
                        }
                        let overflow = Arc::clone(self.overflow.get_or_init(|| {
                            Arc::new(OverflowStates::new(
                                Arc::clone(&self.op_workers),
                                Arc::clone(self.budget.credit_budget()),
                            ))
                        }));
                        if let Err(e) = overflow.insert_open(n) {
                            self.snap_workers.release_txn_slot(snap_slot);
                            return Err(e);
                        }
                        Some(overflow)
                    }
                    Err(e) => {
                        if reused_from_scratch.is_none() && tx_next < tx_end {
                            self.statuses.abandon_unused(tx_next, tx_end);
                        }
                        self.snap_workers.release_txn_slot(snap_slot);
                        return Err(e);
                    }
                }
            }
            Err(e) => {
                if reused_from_scratch.is_none() && tx_next < tx_end {
                    self.statuses.abandon_unused(tx_next, tx_end);
                }
                self.snap_workers.release_txn_slot(snap_slot);
                return Err(e);
            }
        };

        let (
            parts_budget,
            parts_snap_workers,
            parts_statuses,
            credit_lease,
            arena,
            redo,
            changed,
            changed_cap_charged,
            key_pool,
            key_pool_cap_charged,
            key_pool_keys_charged,
            trees,
            locked,
            locked_cap_charged,
            reads,
            read_bytes,
            ewma_redo_bytes,
            ewma_changed_len,
            ewma_key_bytes,
            ewma_trees_len,
            ewma_locked_len,
            ewma_reads_len,
            rowid_table,
            commit_waiter,
        ) = match scratch {
            Some(s) => {
                let mut parts = s.into_parts();
                if let Some(ref mut lease) = parts.lease {
                    let _ = lease.resume();
                } else {
                    parts.lease = self.budget.credit_budget().acquire_lease_shared().ok();
                }
                let same_clock = parts
                    .statuses
                    .as_ref()
                    .is_some_and(|st| Arc::ptr_eq(st, &self.statuses));
                if reused_from_scratch.is_none() && parts.tx_next < parts.tx_end {
                    if let Some(ref st) = parts.statuses {
                        st.abandon_unused(parts.tx_next, parts.tx_end);
                    }
                }
                let reused_statuses = if same_clock { parts.statuses } else { None };
                let reused_workers = parts
                    .snap_workers
                    .filter(|w| Arc::ptr_eq(w, &self.snap_workers));
                (
                    parts.budget,
                    reused_workers,
                    reused_statuses,
                    parts.lease,
                    parts.arena,
                    parts.redo,
                    parts.changed,
                    parts.changed_cap_charged,
                    parts.key_pool,
                    parts.key_pool_cap_charged,
                    parts.key_pool_keys_charged,
                    parts.trees,
                    parts.locked,
                    parts.locked_cap_charged,
                    parts.reads,
                    parts.retained_charged,
                    parts.ewma_redo_bytes,
                    parts.ewma_changed_len,
                    parts.ewma_key_bytes,
                    parts.ewma_trees_len,
                    parts.ewma_locked_len,
                    parts.ewma_reads_len,
                    parts.rowid_table,
                    parts.commit_waiter,
                )
            }
            None => {
                tx_next = 0;
                tx_end = 0;
                (
                    None,
                    None,
                    None,
                    self.budget.credit_budget().acquire_lease_shared().ok(),
                    None,
                    RedoBuf::new(),
                    Vec::new(),
                    0,
                    Vec::new(),
                    0,
                    0,
                    Vec::new(),
                    Vec::new(),
                    0,
                    Reads::default(),
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    None,
                    None,
                )
            }
        };

        let charged = redo.charged.saturating_add(changed_cap_charged);
        let started_at = if self.hot_keys.get().is_some() {
            Some(Instant::now())
        } else {
            None
        };
        let id = TX | n;
        Ok(Txn {
            id,
            start,
            max_seen: start,
            seal_deferred: false,
            mutation_seq: 0,
            schema_seen: start,
            snap_slot,
            snap_workers: Some(
                parts_snap_workers.unwrap_or_else(|| Arc::clone(&self.snap_workers)),
            ),
            statuses: Some(parts_statuses.unwrap_or_else(|| Arc::clone(&self.statuses))),
            tx_next,
            tx_end,
            finalized: false,
            slot_released: false,
            overflow,
            changed,
            changed_cap_charged,
            key_pool,
            key_pool_cap_charged,
            key_pool_keys_charged,
            ewma_redo_bytes,
            ewma_changed_len,
            ewma_key_bytes,
            ewma_trees_len,
            ewma_locked_len,
            ewma_reads_len,
            started_at,
            trees,
            writer: None,
            writing_shard: 0,
            redo,
            reads,
            budget: Some(parts_budget.unwrap_or_else(|| Arc::clone(&self.budget.inner))),
            credit_lease,
            arena,
            pg_next_oid_high_water: 0,
            header_base: None,
            charged,
            head_bytes_charged: 0,
            read_bytes,
            rules: Rules::default(),
            siread: false,
            reading: None,
            locked,
            locked_cap_charged,
            locked_used: 0,
            fww_subsumed_end: 0,
            rowid_trees: SmallVec::new(),
            rowid_table,
            inline_writes: SmallVec::new(),
            inline_writes_cap_charged: 0,
            commit_waiter,
            escrow: SmallVec::new(),
            escrow_cap_charged: 0,
            escrow_state: None,
            staged_fresh: Vec::new(),
            page_free_list: None,
        })
    }

    /// `txn`'s snapshot moved to every commit published now: a READ COMMITTED transaction's, at the
    /// start of each statement (docs/design/postgres.md section 8). Lock-free Dekker fence on the
    /// transaction's worker slot ensures collection sees the old one or the new, never neither.
    pub fn renew(&self, txn: &mut Txn) -> Result<()> {
        let _ = self.seal_if_dirty();
        let start = self
            .snap_workers
            .renew_txn_snapshot(txn.snap_slot, &self.visible)?;
        txn.seal_deferred = false;
        txn.reading = None;
        txn.start = start;
        txn.max_seen = txn.max_seen.max(start);
        txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
        Ok(())
    }

    /// [`Clock::renew`] anchored at durable published commits (`durable_visible`), never moving
    /// backwards behind commits this transaction has already observed (`txn.max_seen`) or below
    /// already-collected versions (`gc_floor`).
    pub fn renew_durable(&self, txn: &mut Txn) -> Result<()> {
        let floor = self.snapshot_floor();
        let source = if floor.load(Ordering::Acquire) < txn.max_seen {
            let _ = self.seal_if_dirty();
            &self.visible
        } else {
            floor
        };
        let mut start = self
            .snap_workers
            .renew_txn_snapshot(txn.snap_slot, source)?;
        if start < self.gc_floor.load(Ordering::SeqCst) {
            let _ = self.seal_if_dirty();
            start = self
                .snap_workers
                .renew_txn_snapshot(txn.snap_slot, &self.visible)?;
        }
        txn.reading = None;
        txn.start = start;
        txn.max_seen = txn.max_seen.max(start);
        txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
        Ok(())
    }

    /// Whether any parallel epoch commits need sealing into `visible` or an `Op::EpochSeal` marker.
    #[inline]
    pub(crate) fn has_unsealed_epoch(&self) -> bool {
        self.epoch_dirty.load(Ordering::Acquire)
    }

    /// Whether an `Op::EpochSeal` marker is pending emission for at least one parallel epoch.
    #[inline]
    pub(crate) fn has_pending_seal(&self) -> bool {
        self.epoch_dirty.load(Ordering::Acquire)
            || self.pending_seal_from.load(Ordering::Acquire) != u64::MAX
    }

    /// Whether a seal is pending emission or reserved and not yet durable: while true, no commit
    /// past the parallel epoch may be acknowledged durable without the seal on disk first.
    ///
    /// Reads in the reverse of the writers' store order, as [`Clock::advance_durable`] does:
    /// [`Clock::seal_locked`] stores `pending_seal_from` before clearing `epoch_dirty`, and
    /// [`Clock::seal_for_durable_flush`] stores `seal_in_flight` before clearing
    /// `pending_seal_from`, so a cleared flag read here makes the store before it visible and a
    /// seal moving from pending to reserved is never missed by both reads.
    #[inline]
    pub(crate) fn has_unsettled_seal(&self) -> bool {
        self.has_pending_seal() || self.has_reserved_seal()
    }

    /// Whether a seal is reserved and not yet durable.
    #[inline]
    pub(crate) fn has_reserved_seal(&self) -> bool {
        self.seal_in_flight.load(Ordering::Acquire) != 0
    }

    /// Marks the reserved seal `seal_ts` durable, letting `durable_visible` pass it.
    pub(crate) fn settle_seal(&self, seal_ts: Ts) {
        let _ =
            self.seal_in_flight
                .compare_exchange(seal_ts, 0, Ordering::AcqRel, Ordering::Acquire);
    }

    /// The newest timestamp a commit holds: `visible`; past it a commit of the parallel epoch not
    /// yet sealed into it, or a serialized commit whose batch has not yet moved `visible`
    /// (`committed_floor`, raised before its status reads committed). Reads the lanes before
    /// `visible`, and a seal ([`Clock::seal_locked`]) publishes `visible` before it zeroes the
    /// lanes, so a lane read as zeroed by a seal is followed by a `visible` that holds what the
    /// seal folded in: no commit is missed. An upper bound, not an exact watermark: it may pass
    /// `visible` by one where a commit's status write failed after `committed_floor` was raised.
    pub(crate) fn newest_committed(&self) -> Ts {
        let unsealed = self
            .par_lanes
            .iter()
            .map(|lane| lane.max_ts.load(Ordering::Acquire))
            .max()
            .unwrap_or(0);
        std::sync::atomic::fence(Ordering::SeqCst);
        unsealed
            .max(self.visible.load(Ordering::SeqCst))
            .max(self.committed_floor.load(Ordering::Acquire))
    }

    #[cfg(test)]
    pub(super) fn raise_committed_floor_for_test(&self, ts: Ts) {
        self.committed_floor.fetch_max(ts, Ordering::Release);
    }

    /// Highest commit timestamp published on the parallel path (valid under
    /// `publish_gate.write()` after sealing).
    #[inline]
    fn parallel_max_ts(&self) -> Ts {
        self.parallel_max_ts.load(Ordering::Acquire)
    }

    /// Assigns a unique strictly ascending per-lane timestamp within the active parallel epoch
    /// under `publish_gate.read()` with zero shared cache-line writes (`no-shared-writes`).
    /// Leaves `epoch_base + 1` empty so an unsealed/torn tail epoch is never replayed by the
    /// legacy contiguous `ts == prev + 1` recovery rule (`T-T1.3.1`).
    #[inline]
    fn allocate_parallel_ts(&self) -> Result<Ts> {
        let lane_idx = thread_stripe_index(self.par_lanes.len());
        let lane = self.par_lanes.get(lane_idx).ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing parallel epoch lane".into())
        })?;
        let base = self.epoch_base.load(Ordering::Acquire);
        let seq = lane.local_seq.fetch_add(1, Ordering::Relaxed);
        // `checked_shl` only refuses shifts of 64 or more; a sequence whose high bits the shift
        // would drop is refused too.
        let shifted = (seq.leading_zeros() >= self.par_lane_shift)
            .then(|| seq.checked_shl(self.par_lane_shift))
            .flatten()
            .ok_or(LimboError::IntegerOverflow)?;
        let lane_u64 = u64::try_from(lane_idx).map_err(|_| LimboError::IntegerOverflow)?;
        let ts = base
            .checked_add(2)
            .and_then(|v| v.checked_add(shifted))
            .and_then(|v| v.checked_add(lane_u64))
            .ok_or(LimboError::IntegerOverflow)?;
        if ts >= TX || ts >= STATUS_PENDING_BIT {
            return Err(LimboError::IntegerOverflow);
        }
        if lane.max_ts.load(Ordering::Relaxed) < ts {
            lane.max_ts.fetch_max(ts, Ordering::Release);
        }
        Ok(ts)
    }

    /// Folds all unsealed parallel commits across `par_lanes` into `visible`, `epoch_base`, and
    /// `parallel_max_ts` under `publish_gate.write()` (guaranteeing every parallel writer has
    /// exited `publish_gate.read()` and finished both `TxnStatusTable` and thread-local redo
    /// stripe appends).
    #[inline]
    fn seal_locked(&self, _guard: &ShardedGateWriteGuard<'_>) -> Ts {
        let mut last = self.visible.load(Ordering::Acquire);
        if self.epoch_dirty.load(Ordering::Acquire) {
            let prev_base = self.epoch_base.load(Ordering::Acquire);
            // `publish_gate.write()` holds every parallel writer out, so no lane changes between
            // this read and the zeroing below.
            let max_ts = self
                .par_lanes
                .iter()
                .map(|lane| lane.max_ts.load(Ordering::Acquire))
                .fold(last, Ts::max);
            if max_ts > last {
                // Before `visible`, so `advance_durable` never sees the epoch published without
                // its pending seal.
                self.pending_seal_from
                    .fetch_min(prev_base, Ordering::AcqRel);
                self.visible.store(max_ts, Ordering::SeqCst);
                self.epoch_base.store(max_ts, Ordering::Release);
                if max_ts > self.parallel_max_ts.load(Ordering::Relaxed) {
                    self.parallel_max_ts.store(max_ts, Ordering::Release);
                }
                last = max_ts;
            }
            // Only after `visible` holds the epoch, so `newest_committed` never reads a lane
            // zeroed while `visible` still lacks its commits.
            for lane in &self.par_lanes {
                lane.max_ts.store(0, Ordering::Release);
                lane.local_seq.store(0, Ordering::Release);
            }
            self.epoch_dirty.store(false, Ordering::Release);
        }
        last
    }

    /// Seals any active parallel commit epoch into `visible` (1 `Acquire` load when clean).
    #[inline]
    pub(crate) fn seal_if_dirty(&self) -> Ts {
        if !self.epoch_dirty.load(Ordering::Acquire) {
            return self.visible.load(Ordering::Acquire);
        }
        let guard = self.publish_gate.write();
        self.seal_locked(&guard)
    }

    /// The `Op::EpochSeal` `(from_ts, seal_ts)` a durable flush must write next: the one already
    /// reserved and not yet durable, else a fresh reservation covering every parallel commit since
    /// the last emitted seal (which stays reserved until [`Clock::settle_seal`]).
    /// Returns `(published_ts, None)` when no parallel epochs occurred since the previous seal.
    /// `on_reserve` runs once per fresh reservation, still under `publish_gate.write()`, so the
    /// caller flips the redo epoch parity before any post-seal writer resumes (`no-shared-writes`,
    /// `T-T1.3.1`).
    pub(crate) fn seal_for_durable_flush(
        &self,
        on_reserve: impl FnOnce(Ts),
    ) -> Result<(Ts, Option<(Ts, Ts)>)> {
        self.seal_for_flush(true, on_reserve)
    }

    /// [`Clock::seal_for_durable_flush`] that never reserves a fresh seal: the one reserved and
    /// not yet durable, else `(published_ts, None)`. Checked under `publish_gate.write()`, so a
    /// reservation settling after the caller saw it never makes this reserve one.
    pub(crate) fn reserved_seal_for_durable_flush(&self) -> Result<(Ts, Option<(Ts, Ts)>)> {
        self.seal_for_flush(false, |_| {})
    }

    fn seal_for_flush(
        &self,
        may_reserve: bool,
        on_reserve: impl FnOnce(Ts),
    ) -> Result<(Ts, Option<(Ts, Ts)>)> {
        if !self.has_unsettled_seal() {
            return Ok((self.visible.load(Ordering::Acquire), None));
        }
        let guard = self.publish_gate.write();
        let last = self.seal_locked(&guard);
        let reserved = self.seal_in_flight.load(Ordering::Acquire);
        if reserved != 0 {
            let reserved_from = self.seal_in_flight_from.load(Ordering::Acquire);
            return Ok((reserved, Some((reserved_from, reserved))));
        }
        let from_ts = self.pending_seal_from.load(Ordering::Acquire);
        if from_ts == u64::MAX || !may_reserve {
            return Ok((last, None));
        }
        let seal_ts = last.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        if seal_ts >= TX || seal_ts >= STATUS_PENDING_BIT {
            return Err(LimboError::IntegerOverflow);
        }
        self.seal_in_flight_from.store(from_ts, Ordering::Release);
        self.seal_in_flight.store(seal_ts, Ordering::Release);
        self.visible.store(seal_ts, Ordering::Release);
        self.epoch_base.store(seal_ts, Ordering::Release);
        if seal_ts > self.parallel_max_ts.load(Ordering::Relaxed) {
            self.parallel_max_ts.store(seal_ts, Ordering::Release);
        }
        self.pending_seal_from.store(u64::MAX, Ordering::Release);
        on_reserve(seal_ts);
        Ok((seal_ts, Some((from_ts, seal_ts))))
    }

    /// Acquires exclusive ownership over commit publication (draining and sealing all active
    /// parallel epoch publishers) and returns the current prefix-complete commit timestamp.
    #[inline]
    fn lock_publish_exclusive(&self) -> (ShardedGateWriteGuard<'_>, Ts) {
        let guard = self.publish_gate.write();
        let last = self.seal_locked(&guard);
        (guard, last)
    }

    /// `txn`'s changes made against every commit published now, its running statement still reading
    /// where it began: 19's EvalPlanQual changes the newest version of a row and scans the rest at
    /// the statement's snapshot (docs/design/postgres.md section 8). The snapshot stays open, so no
    /// version it sees is collected, until the next statement's ([`Clock::renew`]) or the end.
    fn follow(&self, txn: &mut Txn) -> Result<()> {
        // Drains and seals any in-flight parallel commit whose status was finalized before its
        // timestamp became visible so what `take` found is guaranteed published in `self.visible`.
        let guard = self.publish_gate.write();
        let _ = self.seal_locked(&guard);
        drop(guard);
        let has_epq = txn.reading.is_some();
        let cur_snap = txn.start;
        let new_start =
            self.snap_workers
                .follow_txn_epq(txn.snap_slot, cur_snap, has_epq, &self.visible)?;
        if !has_epq {
            txn.reading = Some(cur_snap);
        }
        txn.start = new_start;
        txn.max_seen = txn.max_seen.max(new_start);
        txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
        Ok(())
    }

    fn is_txn_open(&self, holder: u64) -> bool {
        if holder < TX {
            return false;
        }
        let raw = holder ^ TX;
        match self.statuses.resolve(raw) {
            TxnStatus::Open => true,
            TxnStatus::Committed(_) | TxnStatus::Aborted => false,
            TxnStatus::Unknown => self
                .overflow
                .get()
                .is_some_and(|overflow| overflow.get(raw) == Some(STATUS_OPEN)),
        }
    }

    /// Registers `wake` to be called once transaction `holder` ends, for `waiter` (its transaction,
    /// none when its statement ran in one of its own, already ended): `false` when `holder` has
    /// ended, and nothing is registered. Dekker `SeqCst` handshake between `waiting` increment
    /// here and `forget` guarantees no end is missed.
    pub fn wait_for(&self, waiter: Option<u64>, holder: u64, wake: &Waker) -> Result<bool> {
        let mut waits = self.waits.lock();
        // Counted with SeqCst before reading holder's status; holder's end finalizes its status
        // and executes fence(SeqCst) before loading `waiting`, so no end can slip between.
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let held = || self.waiting.fetch_sub(1, Ordering::SeqCst);
        if !self.is_txn_open(holder) {
            held();
            return Ok(false);
        }
        if let Some(waiter) = waiter {
            waits.on.insert(waiter, holder);
        }
        let told = waits.told.entry(holder).or_default();
        if told.iter().any(|(_, other)| other.will_wake(wake)) {
            // A task that polls again is told once.
            held();
        } else {
            told.push((waiter, wake.clone()));
        }
        Ok(true)
    }

    /// The ring of waits `waiter`'s wait closes, each with the transaction it waits for, `waiter`
    /// first; none when it closes none. 19's `DeadLockCheck` (deadlock.c), which the session whose
    /// `deadlock_timeout` passed runs: it is the one refused.
    pub fn deadlock(&self, waiter: u64) -> Vec<(u64, u64)> {
        let waits = self.waits.lock();
        // Each transaction waits for one other, so a ring is a path back to the first.
        let mut ring = Vec::new();
        let mut at = waiter;
        for _ in 0..waits.on.len() {
            let Some(&next) = waits.on.get(&at) else {
                return Vec::new();
            };
            ring.push((at, next));
            if next == waiter {
                return ring;
            }
            at = next;
        }
        Vec::new()
    }

    /// `waiter` waits no more, its holder not ended: its wait was refused or given up.
    pub fn stop_waiting(&self, waiter: u64) {
        let mut waits = self.waits.lock();
        let Some(holder) = waits.on.remove(&waiter) else {
            return;
        };
        if let Some(told) = waits.told.get_mut(&holder) {
            let before = told.len();
            told.retain(|(by, _)| *by != Some(waiter));
            let gone = before.saturating_sub(told.len());
            if told.is_empty() {
                waits.told.remove(&holder);
            }
            self.waiting
                .fetch_sub(u64::try_from(gone).unwrap_or(0), Ordering::SeqCst);
        }
    }

    fn resolve_pinned(&self, writer: u64, guard: &EpochGuard<'_>) -> Result<Writer> {
        self.known_pinned(writer, guard)
            .ok_or_else(|| unknown_writer(writer))
    }

    /// `writer` as the clock knows it under `guard`'s pin: `None` once its status is retired.
    fn known_pinned(&self, writer: u64, guard: &EpochGuard<'_>) -> Option<Writer> {
        if writer < TX {
            return Some(Writer::Committed(writer));
        }
        let raw = writer ^ TX;
        match self.statuses.resolve_pinned(raw, guard) {
            TxnStatus::Open => Some(Writer::Open(writer)),
            TxnStatus::Committed(ts) => Some(Writer::Committed(ts)),
            TxnStatus::Aborted => Some(Writer::Aborted),
            TxnStatus::Unknown => self
                .overflow
                .get()
                .and_then(|overflow| overflow.get(raw))
                .map(|word| match word {
                    STATUS_OPEN => Writer::Open(writer),
                    STATUS_ABORTED => Writer::Aborted,
                    ts => Writer::Committed(ts),
                }),
        }
    }

    /// Resolves `head`'s writer safely against concurrent shared-lock `stamp_writer` and
    /// epoch-reclaimed status-slab / `OverflowStates` removal: fast-paths already-stamped
    /// timestamps (`< TX`) with one `Acquire` load, and otherwise pins an `op_workers` reclamation
    /// epoch BEFORE re-reading `head.writer_id()` so neither status slabs nor overflow entries can
    /// be reclaimed while resolving an unstamped transaction ID.
    #[inline]
    fn resolve_head(&self, head: &Head) -> Result<Writer> {
        let writer = head.writer_id();
        if writer < TX {
            return Ok(Writer::Committed(writer));
        }
        let guard = self.op_workers.enter_reclaim_epoch()?;
        let writer = head.writer_id();
        if writer < TX {
            return Ok(Writer::Committed(writer));
        }
        self.resolve_pinned(writer, &guard)
    }

    /// Resolves the writer word of an `INLINE_WRITER` cell read under the leaf's latch, which
    /// always resolves (see [`Clock::resolve_cell`]): an unknown writer is refused.
    fn resolve(&self, writer: u64) -> Result<Writer> {
        self.resolve_cell(writer)?
            .ok_or_else(|| unknown_writer(writer))
    }

    /// Resolves the writer word of an `INLINE_WRITER` cell, `None` once its status is retired.
    /// Stamping the cell and rolling it back both take the leaf's write latch and come before the
    /// writer's status is retired, so a word read under the leaf's latch always resolves; a word
    /// read optimistically under the leaf's seqlock can name a status retired since, and `None`
    /// for it means the read is stale, for [`Tree::read_cell`] to retry under the latch.
    fn resolve_cell(&self, writer: u64) -> Result<Option<Writer>> {
        if writer < TX {
            return Ok(Some(Writer::Committed(writer)));
        }
        #[cfg(test)]
        before_resolve_pin();
        let guard = self.op_workers.enter_reclaim_epoch()?;
        Ok(self.known_pinned(writer, &guard))
    }

    /// Records a commit status word under the caller-held `Clock::publish` lock, after raising
    /// `committed_floor` to `ts`: whoever reads the status committed reads a
    /// [`Clock::newest_committed`] that covers it, before `visible` moves to the batch. A `ts` no
    /// status word can hold is refused before `committed_floor` moves.
    #[inline]
    fn mark_committed_status_raw(
        &self,
        txn_id: u64,
        overflow: Option<&Arc<OverflowStates>>,
        ts: Ts,
    ) -> Result<()> {
        if ts >= TX || ts >= STATUS_PENDING_BIT {
            return Err(LimboError::IntegerOverflow);
        }
        self.committed_floor.fetch_max(ts, Ordering::Release);
        let raw = txn_id ^ TX;
        if let Some(overflow) = overflow {
            overflow.set_status(raw, ts)?;
        } else {
            self.statuses.commit_pending(raw, ts)?;
        }
        Ok(())
    }

    /// Publishes `txn`'s commit: its timestamp, after every commit before it; `log` given the
    /// timestamp and encoded redo buffer first, under the same lock (so commits are logged in
    /// timestamp order), and a failure of it leaves the transaction open, for its caller to roll
    /// back.
    #[cfg(test)]
    fn commit(&self, txn: &Txn, log: impl FnOnce(Ts, &RedoBuf) -> Result<()>) -> Result<Ts> {
        let (_guard, last) = self.lock_publish_exclusive();
        let ts = last.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        // Refused before it is logged: a status word holds commit timestamps below its pending bit.
        if ts >= TX || ts >= STATUS_PENDING_BIT {
            return Err(LimboError::IntegerOverflow);
        }
        log(ts, &txn.redo)?;
        self.mark_committed_status_raw(txn.id, txn.overflow.as_ref(), ts)?;
        self.epoch_base.store(ts, Ordering::Release);
        self.visible.store(ts, Ordering::Release);
        Ok(ts)
    }

    /// Lets `txn`'s status slab retire once its rows name its commit timestamp, not its id: the
    /// end of what [`Clock::commit`] began.
    fn stamped(&self, txn: &Txn) -> Result<()> {
        if txn.overflow.is_some() {
            return Ok(());
        }
        self.statuses.release_committed(txn.id ^ TX)
    }

    /// `f` with the last commit's timestamp, while no commit can be published: a checkpoint's
    /// timestamp and the redo log's switch at it (decisions 6 and 7).
    pub fn at_publish<R>(&self, f: impl FnOnce(Ts) -> R) -> R {
        let (_guard, last) = self.lock_publish_exclusive();
        f(last)
    }

    /// After recovery: commits up to `ts` are in, published, and the next is after it.
    pub fn recovered(&self, ts: Ts) {
        let (_guard, cur) = self.lock_publish_exclusive();
        let next = cur.max(ts);
        self.epoch_base.store(next, Ordering::Release);
        self.visible.store(next, Ordering::Release);
    }

    /// Marks `txn` aborted. `holding`: rows it wrote still name it, so its status stays
    /// resolvable until they go (`TxnStatusTable::abort_holding`).
    fn set_aborted(&self, txn: &mut Txn, holding: bool) -> Result<()> {
        if txn.finalized {
            return Ok(());
        }
        let raw = txn.id ^ TX;
        if let Some(ref overflow) = txn.overflow {
            overflow.set_status(raw, STATUS_ABORTED)?;
        } else if holding {
            self.statuses.abort_holding(raw)?;
        } else {
            self.statuses.abort(raw)?;
        }
        txn.finalized = true;
        Ok(())
    }

    /// Ends `txn`: its state, its snapshot, and its records' charge (its reads' already moved to
    /// a kept commit when it committed). Frees owned transaction buffers before releasing charges,
    /// optionally returning a warmed [`TxnScratch`] bundle when `keep_scratch` is `true`.
    /// When `release_overflow` is `false` (post-publish stamping left a row naming `txn.id`),
    /// any overflow status entry is retained so readers can continue resolving `txn.id`.
    fn forget(
        &self,
        txn: &mut Txn,
        keep_scratch: bool,
        release_overflow: bool,
    ) -> Result<Option<TxnScratch>> {
        let recycle = if keep_scratch {
            ScratchRecycle::Extract
        } else {
            ScratchRecycle::Drop
        };
        let mut out = None;
        self.forget_with(
            txn,
            recycle,
            release_overflow,
            if keep_scratch { Some(&mut out) } else { None },
        )?;
        Ok(out)
    }

    fn forget_with(
        &self,
        txn: &mut Txn,
        recycle: ScratchRecycle,
        release_overflow: bool,
        scratch_out: Option<&mut Option<TxnScratch>>,
    ) -> Result<()> {
        if !txn.finalized {
            self.set_aborted(txn, !release_overflow)?;
        }
        if release_overflow {
            if let Some(overflow) = txn.overflow.take() {
                overflow.retire_and_reclaim(txn.id ^ TX);
            }
        }
        if !txn.slot_released {
            self.snap_workers.release_txn_slot(txn.snap_slot);
            txn.slot_released = true;
        }
        // After its commit is published: one who finds it no longer writing finds its commit.
        if !txn.trees.is_empty() {
            if let Some(shard) = self.writing_shards.get(txn.writing_shard) {
                let mut writing = shard.lock();
                for tree in &txn.trees {
                    if let Some(entry) = writing.get_mut(tree) {
                        entry.remove_writer(txn.writer);
                    }
                }
            }
            atomic::fence(Ordering::SeqCst);
            if self.writing_idle_waiters.load(Ordering::SeqCst) > 0 {
                let mut woken = Vec::new();
                {
                    let mut idle_reg = self.writing_idle.lock();
                    for tree in &txn.trees {
                        if idle_reg.idle.contains_key(tree) && self.writers_of(*tree) == 0 {
                            if let Some(waiters) = idle_reg.idle.remove(tree) {
                                let n = waiters.len();
                                let _ = self.writing_idle_waiters.try_update(
                                    Ordering::SeqCst,
                                    Ordering::SeqCst,
                                    |cur| Some(cur.saturating_sub(n)),
                                );
                                woken.extend(waiters.into_iter().map(|(_, tell)| tell));
                            }
                        }
                    }
                }
                // A waiter that went away dropped its end: nothing to tell it.
                for waiter in woken {
                    let _ = waiter.try_send(());
                }
            }
        }
        // Dekker SeqCst fence pairing with `wait_for`'s `waiting.fetch_add(1, SeqCst)` before
        // checking `is_txn_open(holder)`.
        atomic::fence(Ordering::SeqCst);
        if self.waiting.load(Ordering::SeqCst) > 0 {
            let told = {
                let mut waits = self.waits.lock();
                let told = waits.told.remove(&txn.id).unwrap_or_default();
                for (waiter, _) in &told {
                    if let Some(waiter) = waiter {
                        waits.on.remove(waiter);
                    }
                }
                told
            };
            for (_, waker) in told {
                self.waiting.fetch_sub(1, Ordering::SeqCst);
                waker.wake();
            }
        }
        txn.finish_buffers(recycle, scratch_out);
        Ok(())
    }

    /// `txn` changes a row of tree `tree`: counted among the tree's writers once, before the
    /// change is made, until it ends (G7 step 2, `AC-NS.2.1`).
    fn writes_to(&self, txn: &mut Txn, tree: u64) -> Result<()> {
        if txn.trees.contains(&tree) {
            return Ok(());
        }
        let thread = *txn
            .writer
            .get_or_insert_with(|| std::thread::current().id());
        if txn.trees.is_empty() {
            txn.writing_shard = thread_stripe_index(self.writing_shards.len());
        }
        let shard = self.writing_shards.get(txn.writing_shard).ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing writing shard".into())
        })?;
        shard.lock().entry(tree).or_default().add_writer(thread)?;
        txn.trees.push(tree);
        Ok(())
    }

    /// Removes idle writer tracking state for a dropped tree so `writing_shards` stays bounded by
    /// live trees.
    fn forget_tree_writing(&self, tree: u64) {
        let has_idle = self
            .writing_idle
            .lock()
            .idle
            .get(&tree)
            .is_some_and(|v| !v.is_empty());
        if has_idle {
            return;
        }
        for shard in &self.writing_shards {
            let mut map = shard.lock();
            if map.get(&tree).is_some_and(|e| e.count == 0) {
                map.remove(&tree);
            }
        }
    }

    /// Enables fixed-size HDCC [`HotKeyController`] / [`HotKeySketch`] tracking on this clock,
    /// charging the sketch's exact byte footprint to `self.budget` (zero allocations after init).
    pub fn enable_hot_key_tracking(
        &self,
        width: NonZeroUsize,
        depth: NonZeroUsize,
    ) -> Result<&HotKeyController> {
        if let Some(ctrl) = self.hot_keys.get() {
            return Ok(ctrl);
        }
        let submitters =
            NonZeroUsize::new(budget_shard_count()).ok_or(LimboError::IntegerOverflow)?;
        let estimated = width
            .get()
            .checked_mul(depth.get())
            .and_then(|cells| cells.checked_mul(size_of::<AtomicU64>()))
            .and_then(|half| half.checked_mul(2))
            .and_then(|b| u64::try_from(b).ok())
            .ok_or(LimboError::IntegerOverflow)?;
        self.budget
            .credit_budget()
            .take("hot-key sketch", estimated)?;
        let ctrl = match HotKeyController::new(width, depth, submitters) {
            Ok(c) => c,
            Err(_) => {
                self.budget.credit_budget().give(estimated);
                return Err(LimboError::IntegerOverflow);
            }
        };
        let actual = match u64::try_from(ctrl.sketch().bytes()) {
            Ok(b) => b,
            Err(_) => {
                drop(ctrl);
                self.budget.credit_budget().give(estimated);
                return Err(LimboError::IntegerOverflow);
            }
        };
        if actual > estimated {
            let extra = actual.saturating_sub(estimated);
            if let Err(e) = self.budget.credit_budget().take("hot-key sketch", extra) {
                drop(ctrl);
                self.budget.credit_budget().give(estimated);
                return Err(e);
            }
        } else if estimated > actual {
            self.budget
                .credit_budget()
                .give(estimated.saturating_sub(actual));
        }
        match self.hot_keys.set(ctrl) {
            Ok(()) => {
                self.hot_keys_charged.store(actual, Ordering::Release);
                self.hot_keys.get().ok_or_else(|| {
                    LimboError::InternalError(
                        "versioned storage: missing hot-key controller".into(),
                    )
                })
            }
            Err(loser) => {
                drop(loser);
                self.budget.credit_budget().give(actual);
                self.hot_keys.get().ok_or_else(|| {
                    LimboError::InternalError(
                        "versioned storage: missing hot-key controller".into(),
                    )
                })
            }
        }
    }

    /// Returns the enabled [`HotKeyController`], or `None` if hot-key tracking was not enabled.
    #[inline]
    #[must_use]
    pub fn hot_keys(&self) -> Option<&HotKeyController> {
        self.hot_keys.get()
    }

    #[inline]
    fn observe_hot_key_conflict(&self, tree: u64, key: &[u8], started_at: Option<Instant>) {
        let Some(ctrl) = self.hot_keys.get() else {
            return;
        };
        let elapsed_ns = started_at.map_or(1u64, |t| {
            u64::try_from(t.elapsed().as_nanos())
                .unwrap_or(u64::MAX)
                .max(1)
        });
        ctrl.observe_attempt(hot_key_hash(tree, key), elapsed_ns);
    }

    #[inline]
    fn observe_hot_key_commit(&self, tree: u64, key: &[u8]) {
        let Some(ctrl) = self.hot_keys.get() else {
            return;
        };
        ctrl.observe_attempt(hot_key_hash(tree, key), 0);
    }

    /// How many open transactions have changed a row of tree `tree` (G7 step 2, `AC-NS.2.1`): a
    /// skipping summary built while one is open misses its rows when it commits. One that ended
    /// is no longer counted only after its commit was published ([`Clock::forget`]), so a caller
    /// that reads this first, then the newest commit, sees either the writer or its commit.
    pub fn writers_of(&self, tree: u64) -> u64 {
        let mut total = 0u64;
        for shard in &self.writing_shards {
            if let Some(entry) = shard.lock().get(&tree) {
                total = total.saturating_add(entry.count);
            }
        }
        total
    }

    /// Tree `tree`'s end of writing (G7 step 2, `AC-NS.2.1`), waited for on thread `thread`:
    /// `None` when no open transaction has changed a row of it, else a receiver told once its last
    /// open writer ends (after that writer's commit is published, [`Clock::forget`]). Read and
    /// registered under one lock, so no end is missed between. Refused at once, registering
    /// nothing, when an open writer of the tree is `thread`'s own (lane g7s2-17): `thread` would
    /// wait on itself for good.
    pub fn when_unwritten(
        &self,
        tree: u64,
        thread: std::thread::ThreadId,
    ) -> std::result::Result<Option<Unwritten>, UnwrittenRefusal> {
        let mut idle_reg = self.writing_idle.lock();
        self.writing_idle_waiters.fetch_add(1, Ordering::SeqCst);
        atomic::fence(Ordering::SeqCst);
        let mut total = 0u64;
        let mut own_thread = false;
        for shard in &self.writing_shards {
            let map = shard.lock();
            if let Some(entry) = map.get(&tree) {
                total = total.saturating_add(entry.count);
                if entry.count > 0 && entry.has_thread(thread) {
                    own_thread = true;
                }
            }
        }
        if own_thread {
            let _ =
                self.writing_idle_waiters
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                        Some(cur.saturating_sub(1))
                    });
            return Err(UnwrittenRefusal::OwnThread);
        }
        if total == 0 {
            let _ =
                self.writing_idle_waiters
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                        Some(cur.saturating_sub(1))
                    });
            return Ok(None);
        }
        let waiter = idle_reg.next_waiter;
        idle_reg.next_waiter = waiter.wrapping_add(1);
        let (tell, told) = std::sync::mpsc::sync_channel(1);
        idle_reg.idle.entry(tree).or_default().push((waiter, tell));
        Ok(Some(Unwritten { told, waiter }))
    }

    /// Takes waiter `waiter` of tree `tree` out, one that gave up before the tree's writers ended
    /// (lane g7s2-17), so waiters that give up hold nothing while writers keep the tree open.
    pub fn give_up(&self, tree: u64, waiter: u64) {
        let mut idle_reg = self.writing_idle.lock();
        if let Some(list) = idle_reg.idle.get_mut(&tree) {
            let before = list.len();
            list.retain(|(w, _)| *w != waiter);
            let removed = before.saturating_sub(list.len());
            if removed > 0 {
                let _ = self.writing_idle_waiters.try_update(
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                    |cur| Some(cur.saturating_sub(removed)),
                );
            }
            if list.is_empty() {
                idle_reg.idle.remove(&tree);
            }
        }
    }

    /// How many wait for tree `tree`'s last open writer to end ([`Clock::when_unwritten`]).
    pub fn waiting_on(&self, tree: u64) -> usize {
        self.writing_idle.lock().idle.get(&tree).map_or(0, Vec::len)
    }

    /// The oldest open snapshot's timestamp, or the last commit's with none open: versions older
    /// than the newest one committed at or before it no snapshot can see.
    pub fn low_watermark(&self) -> Ts {
        self.snap_workers
            .gc_snapshot(self.gc_clock_source())
            .low_watermark
    }

    /// The oldest open transaction's start, or the last commit's with none open: no commit at or
    /// before it is concurrent with a transaction that may still commit.
    ///
    /// For validation-history (`recent`) pruning, a future `FULL` read-only snapshot at
    /// `durable_visible` can only form an SSI cycle if some commit past `durable_visible`
    /// recorded an outgoing `rw`-antidependency (`max_out_first_commit_ts > durable_visible`);
    /// otherwise `recent` can safely prune up to `oldest_txn_ts(&self.visible)` so bursty
    /// async/deferred group-commit waves keep `recent` O(active_txns) (`AC-NS.2.1`).
    fn oldest_txn(&self) -> Ts {
        let clock_src = if self.max_out_first_commit_ts.load(Ordering::Acquire)
            <= self.durable_visible.load(Ordering::Acquire)
        {
            &self.visible
        } else {
            self.gc_clock_source()
        };
        self.snap_workers.oldest_txn_ts(clock_src)
    }

    /// Every open snapshot's start, oldest first, and the last commit's, read at once: a snapshot
    /// opened after begins at or after that commit (collection's pruning).
    fn open_starts(&self) -> (Vec<Ts>, Ts) {
        self.snap_workers.open_starts(self.gc_clock_source())
    }
}

/// A row's versions before its cell's: who wrote the cell's version, the packed 8-byte
/// [`VersionHandle`] pointing into [`UndoSlabBank`], logical older version count, and whether the
/// leaf cell currently holds a logical delete tombstone.
struct Head {
    writer: AtomicU64,
    undo_head: VersionHandle,
    older_len: usize,
    removed: bool,
}

impl Head {
    #[inline]
    fn writer_id(&self) -> u64 {
        self.writer.load(Ordering::Acquire)
    }

    #[inline]
    fn set_writer(&self, id: u64) {
        self.writer.store(id, Ordering::Release);
    }

    #[inline]
    fn stamp_writer(&self, txn_id: u64, ts: Ts) -> bool {
        self.writer
            .compare_exchange(txn_id, ts, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

/// The bytes a head under a key of `key_len` bytes holds, with no older versions: its map entry
/// and, for a key longer than [`ReadKey`]'s inline storage, the whole key, which
/// `ReadKey::from_slice` then moves to an exact-length heap allocation.
fn head_entry_bytes(key_len: usize) -> usize {
    let heap = if key_len > ReadKey::new().inline_size() {
        key_len
    } else {
        0
    };
    size_of::<(ReadKey, Head)>().saturating_add(heap)
}

/// Per-tree segmented undo slab bank paired with per-lane OS-parked write locks (acquired via
/// uncontended lock-free `try_lock` probing on the common path, falling back cleanly to OS-parked
/// blocking under >cores writer oversubscription with zero spinning/sleeping).
struct UndoLaneBank {
    bank: RwLock<UndoSlabBank>,
    lane_locks: Box<[Mutex<()>]>,
}

/// Cache-line isolated head shard eliminating false sharing and read-read serialization across
/// concurrent readers (`no-shared-writes`).
#[repr(align(128))]
struct HeadShard {
    map: RwLock<FxHashMap<ReadKey, Head>>,
    /// Number of heads currently held by open (uncommitted) transactions in this shard; allows
    /// [`VTree::corrections`] to skip fully committed shards in O(1) during checkpoint pauses.
    open_writers: AtomicUsize,
    /// Exact entry count in `map`, updated under `map.write()` so point readers on empty shards
    /// bypass `RwLock::read` and `FxHashMap::get` in a single shared L1 load.
    len: AtomicUsize,
    /// Highest `low_watermark` already pruned in this shard, avoiding redundant full-shard
    /// `heads.retain` scans while holding both leaf and shard locks when `lwm` has not advanced.
    last_pruned_lwm: AtomicU64,
}

impl HeadShard {
    fn new() -> Self {
        Self {
            map: RwLock::new(FxHashMap::default()),
            open_writers: AtomicUsize::new(0),
            len: AtomicUsize::new(0),
            last_pruned_lwm: AtomicU64::new(0),
        }
    }

    #[inline]
    fn read(&self) -> crate::sync::RwLockReadGuard<'_, FxHashMap<ReadKey, Head>> {
        self.map.read()
    }

    #[inline]
    fn write(&self) -> crate::sync::RwLockWriteGuard<'_, FxHashMap<ReadKey, Head>> {
        self.map.write()
    }
}

/// Outcome of [`VTree::put_sorted_fresh_batch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchInsertOutcome {
    /// Every row in the sorted batch was absent and inserted cleanly.
    AllInserted,
    /// `rows[pos]` already existed visibly in the snapshot; rows `0..inserted` were inserted.
    ConflictAt { pos: usize, inserted: usize },
}

/// Outcome of a fast-path rowid allocation attempt before falling back to lazy committed seeding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowidTryAlloc<T> {
    /// Allocator is not yet seeded; caller must read the committed max rowid and call `init_and_*`.
    Uninitialized,
    /// Allocator is seeded (`None` only at `i64::MAX` overflow for random fallback).
    Ready(Option<T>),
}

/// Exclusive sole-user rewind bit in each [`RowidAllocator::shards`] slot (bit 63). Acquired ONLY
/// across every shard via `compare_exchange(expected, expected | ROWID_REWINDING)` when total
/// `active_users == 1`.
const ROWID_REWINDING: u64 = 1u64 << 63;

/// The largest rowid recorded in one place, or none. Whether one was recorded is kept apart from
/// the value because every `i64` is a rowid SQLite can hold, `i64::MIN` included
/// (https://sqlite.org/lang_createtable.html#rowid).
struct RowidMax {
    recorded: AtomicBool,
    max: AtomicI64,
}

impl RowidMax {
    fn new() -> Self {
        Self {
            recorded: AtomicBool::new(false),
            max: AtomicI64::new(i64::MIN),
        }
    }

    /// Its loads are `SeqCst`, as is every access in [`Self::raise`]: the seeding's sweep and a
    /// recorder's check of [`RowidAllocator::state`] are the two sides of a Dekker exchange.
    fn get(&self) -> Option<i64> {
        self.recorded
            .load(Ordering::SeqCst)
            .then(|| self.max.load(Ordering::SeqCst))
    }

    /// Records `rowid`, returning whether it is larger than every rowid recorded before it.
    #[inline]
    fn raise(&self, rowid: i64) -> bool {
        let recorded = self.recorded.load(Ordering::SeqCst);
        if recorded && rowid <= self.max.load(Ordering::SeqCst) {
            return false;
        }
        let prev = self.max.fetch_max(rowid, Ordering::SeqCst);
        if recorded {
            return rowid > prev;
        }
        !self.recorded.swap(true, Ordering::SeqCst) || rowid > prev
    }

    /// Replaces what is recorded; only under an exclusive rewind, when nothing records here.
    fn reset_to(&self, rowid: Option<i64>) {
        self.max.store(rowid.unwrap_or(i64::MIN), Ordering::Release);
        self.recorded.store(rowid.is_some(), Ordering::Release);
    }
}

/// Cache-line-isolated per-thread shard for [`RowidAllocator`] (`no-shared-writes`).
#[repr(align(128))]
struct RowidShard {
    /// Packed `ROWID_REWINDING | active_users`.
    state: AtomicU64,
    /// Monotonic floor of committed explicit/allocated rowids recorded on this shard.
    committed_max: RowidMax,
    /// Explicit rowids live transactions on this shard inserted, kept until a sole-user rewind.
    observed_max: RowidMax,
}

impl RowidShard {
    fn new() -> Self {
        Self {
            state: AtomicU64::new(0),
            committed_max: RowidMax::new(),
            observed_max: RowidMax::new(),
        }
    }
}

/// RAII guard for sharded [`ROWID_REWINDING`] bits, clearing bit 63 on every locked shard via CAS
/// (and atomically decrementing `owner_shard` when `leave_owner` is true) even on unwind.
struct RewindGuard<'a> {
    shards: &'a [RowidShard],
    locked_count: usize,
    owner_shard: usize,
    leave_owner: bool,
}

impl RewindGuard<'_> {
    fn release_all(&mut self) {
        let count = std::mem::take(&mut self.locked_count);
        for i in 0..count {
            let Some(slot) = self.shards.get(i) else {
                continue;
            };
            let dec = self.leave_owner && i == self.owner_shard;
            loop {
                let cur = slot.state.load(Ordering::Acquire);
                let cleared = cur & !ROWID_REWINDING;
                let next = if dec {
                    cleared.saturating_sub(1)
                } else {
                    cleared
                };
                if slot
                    .state
                    .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    break;
                }
            }
        }
    }
}

impl Drop for RewindGuard<'_> {
    fn drop(&mut self) {
        self.release_all();
    }
}

/// Where a [`RowidAllocator`] is in its seeding, kept as a `u8` in [`RowidAllocator::state`].
/// `Unseeded -> Seeding -> Ready` runs under `init_lock`; `Ready -> Unseeded` only under an
/// exclusive rewind, which no seeding can overlap: both need a registered user, and an exclusive
/// rewind's is the only one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum RowidSeeding {
    /// Nothing allocates; a recorded rowid stays in its shard for the next seeding's sweep.
    Unseeded = 0,
    /// The sweep is under way: nothing allocates, and a rowid recorded now raises `max_rowid`
    /// once it ends.
    Seeding = 1,
    /// `max_rowid` is past every rowid recorded so far, and allocations take from it.
    Ready = 2,
}

impl RowidSeeding {
    /// `state` holds only the values [`RowidAllocator::set_state`] stores.
    fn from_u8(state: u8) -> Self {
        match state {
            1 => Self::Seeding,
            2 => Self::Ready,
            _ => Self::Unseeded,
        }
    }
}

/// Cache-line-sharded lock-free per-tree monotonic rowid allocator (lazily seeded once from
/// committed rows without recording an SSI tail span), eliminating both multi-writer `OP_NewRowid`
/// retry storms and cross-core `active_users` / `committed_max` cache-line bouncing (`AC-NS.2.1`,
/// `no-shared-writes`).
///
/// Seeding protocol (a Dekker exchange, every access below `SeqCst`):
/// - A rowid recorded (explicit, or committed) raises its shard's [`RowidMax`] first, then reads
///   `state`: `Unseeded`, it stops, for the next seeding's sweep starts after the read and finds
///   it; `Seeding`, it waits out `init_lock` and raises `max_rowid` once `Ready`; `Ready`, it
///   raises `max_rowid`.
/// - The seeding stores `Seeding` before it sweeps the shards, and `Ready` only after
///   `max_rowid` holds the sweep. A rowid recorded before the store is in the sweep; one recorded
///   after it reads `Seeding` or `Ready`. Nothing allocates before `Ready`, so no allocation
///   precedes a rowid recorded before it.
///
/// Exclusive sole-user rewind protocol:
/// - Each transaction registers once per touched tree (`enter_user`) on its thread's cache-line
///   shard before initializing, allocating, or observing any rowid on that tree.
/// - Rewind acquires `rewind_lock` and sets `ROWID_REWINDING` via CAS across EVERY shard ONLY when
///   `owner_shard == 1` and every other shard `== 0`, proving zero other live users exist, zero
///   new users can enter any shard, and zero commits can race.
/// - Commits raise their shard's `committed_max` BEFORE decrementing `active_users` (`AcqRel`),
///   so any subsequent sole-user `AcqRel` CAS sees every committed floor across all shards.
#[repr(align(128))]
struct RowidAllocator {
    init_lock: Mutex<()>,
    rewind_lock: Mutex<()>,
    /// A [`RowidSeeding`].
    state: AtomicU8,
    /// Per-thread cache-line-isolated `(state, committed_max, observed_max)` shards.
    shards: Box<[RowidShard]>,
    max_rowid: CachePadded<AtomicI64>,
    /// Seed/rewind monotonic floor of committed rowids on this tree.
    committed_max: CachePadded<RowidMax>,
}

impl RowidAllocator {
    fn new() -> Self {
        let shards: Box<[RowidShard]> = (0..contention_shard_count())
            .map(|_| RowidShard::new())
            .collect();
        Self {
            init_lock: Mutex::new(()),
            rewind_lock: Mutex::new(()),
            state: AtomicU8::new(RowidSeeding::Unseeded as u8),
            shards,
            max_rowid: CachePadded(AtomicI64::new(0)),
            committed_max: CachePadded(RowidMax::new()),
        }
    }

    #[inline]
    fn seeding(&self, order: Ordering) -> RowidSeeding {
        RowidSeeding::from_u8(self.state.load(order))
    }

    #[inline]
    fn set_state(&self, state: RowidSeeding, order: Ordering) {
        self.state.store(state as u8, order);
    }

    /// Whether allocations may take from `max_rowid`: only once seeding has ended.
    #[inline]
    fn is_initialized(&self) -> bool {
        self.seeding(Ordering::Acquire) == RowidSeeding::Ready
    }

    /// Registers one live transaction on its thread's cache-line shard, returning the shard index
    /// to pass back on leave/rewind. Yields cleanly if a lone transaction is currently inside the
    /// nanosecond exclusive rewind window.
    #[inline]
    fn enter_user(&self) -> Result<usize> {
        let shard = thread_stripe_index(self.shards.len());
        let slot = self.shards.get(shard).ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing rowid allocator shard".into())
        })?;
        let mut spins = 0u32;
        loop {
            let s = slot.state.load(Ordering::Acquire);
            if (s & ROWID_REWINDING) != 0 {
                #[cfg(shuttle)]
                shuttle::thread::yield_now();
                #[cfg(not(shuttle))]
                {
                    if spins < u32::BITS {
                        std::hint::spin_loop();
                        spins = spins.saturating_add(1);
                    } else {
                        std::thread::yield_now();
                    }
                }
                continue;
            }
            let next = s
                .checked_add(1)
                .filter(|&n| (n & ROWID_REWINDING) == 0)
                .ok_or(LimboError::IntegerOverflow)?;
            if slot
                .state
                .compare_exchange_weak(s, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(shard);
            }
        }
    }

    /// Releases one active-user registration on `shard` with checked underflow protection.
    #[inline]
    fn leave_user(&self, shard: usize) -> Result<()> {
        let slot = self.shards.get(shard).ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing rowid allocator shard".into())
        })?;
        loop {
            let s = slot.state.load(Ordering::Acquire);
            let active = s & !ROWID_REWINDING;
            let Some(next_active) = active.checked_sub(1) else {
                return Err(LimboError::InternalError(
                    "versioned storage: rowid allocator active_users underflow".into(),
                ));
            };
            let next = (s & ROWID_REWINDING) | next_active;
            if slot
                .state
                .compare_exchange_weak(s, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(());
            }
        }
    }

    /// Captures the allocator's baseline while the caller holds an active-user registration.
    #[inline]
    fn capture_baseline(&self) -> RowidBaseline {
        if self.is_initialized() {
            RowidBaseline::Initialized(self.max_rowid.load(Ordering::Acquire))
        } else {
            RowidBaseline::Uninitialized
        }
    }

    /// Folds `rowid` into `self.max_rowid` monotonically.
    #[inline]
    fn raise_global_max_rowid(&self, rowid: i64) -> bool {
        let mut cur = self.max_rowid.load(Ordering::Acquire);
        while rowid > cur {
            match self.max_rowid.compare_exchange_weak(
                cur,
                rowid,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
        false
    }

    /// The largest committed rowid recorded: the seed floor's and every shard's.
    #[inline]
    fn folded_committed_max(&self) -> Option<i64> {
        self.shards
            .iter()
            .map(|s| s.committed_max.get())
            .fold(self.committed_max.get(), Option::max)
    }

    /// The largest rowid recorded, committed or observed in a live transaction.
    fn folded_recorded_max(&self) -> Option<i64> {
        self.shards
            .iter()
            .map(|s| s.observed_max.get())
            .fold(self.folded_committed_max(), Option::max)
    }

    /// One-time lazy initialization from committed `seed`. Must be called ONLY while the caller
    /// holds an active-user registration (`active_users >= 1`) so no concurrent exclusive rewind
    /// can race initialization.
    ///
    /// The next rowid is one past the largest rowid the table holds, committed (`seed`, committed
    /// floors) or observed in a live transaction, negative ones included, and `1` when it holds
    /// none (SQLite 3.54.1 `OP_NewRowid`, https://sqlite.org/autoinc.html).
    fn ensure_initialized(&self, seed: Option<i64>) {
        if !self.is_initialized() {
            let _guard = self.init_lock.lock();
            if !self.is_initialized() {
                if let Some(seed) = seed {
                    self.committed_max.raise(seed);
                }
                self.set_state(RowidSeeding::Seeding, Ordering::SeqCst);
                // Before `Ready`, nothing allocates and a recorder waits on `init_lock`, so
                // nothing else writes `max_rowid`.
                self.max_rowid
                    .store(self.folded_recorded_max().unwrap_or(0), Ordering::Release);
                self.set_state(RowidSeeding::Ready, Ordering::Release);
                return;
            }
        }
        // Seeded already: `seed` is a rowid the table holds, which allocations stay above.
        if let Some(seed) = seed {
            self.committed_max.raise(seed);
            self.raise_global_max_rowid(seed);
        }
    }

    #[inline]
    fn allocate_block_cas(&self, count: i64) -> Option<i64> {
        if count <= 0 {
            return Some(self.max_rowid.load(Ordering::Acquire));
        }
        loop {
            let cur = self.max_rowid.load(Ordering::Acquire);
            let next = cur.checked_add(count)?;
            if self
                .max_rowid
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(cur);
            }
        }
    }

    #[inline]
    fn allocate_cas(&self) -> Option<(i64, Option<i64>)> {
        loop {
            let cur = self.max_rowid.load(Ordering::Acquire);
            let next = cur.checked_add(1)?;
            if self
                .max_rowid
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                let prev = if cur == 0 { None } else { Some(cur) };
                return Some((next, prev));
            }
        }
    }

    /// The recorder's side of the seeding protocol, once `rowid` is in its shard: raises
    /// `max_rowid` to `rowid` when seeded, waiting out a seeding under way. Its caller holds an
    /// active-user registration, so no rewind unseeds the allocator meanwhile, and never holds
    /// `init_lock`.
    #[inline]
    fn raise_seeded_max_rowid(&self, rowid: i64) -> bool {
        match self.seeding(Ordering::SeqCst) {
            RowidSeeding::Unseeded => false,
            RowidSeeding::Seeding => {
                drop(self.init_lock.lock());
                self.is_initialized() && self.raise_global_max_rowid(rowid)
            }
            RowidSeeding::Ready => self.raise_global_max_rowid(rowid),
        }
    }

    /// Observes an explicitly inserted table rowid while the caller holds an active-user
    /// registration on `shard`. Touches zero shared cache lines while unseeded.
    #[inline]
    fn observe_rowid_registered(&self, shard: usize, rowid: i64) -> bool {
        let advanced_local = self
            .shards
            .get(shard)
            .is_some_and(|slot| slot.observed_max.raise(rowid));
        self.raise_seeded_max_rowid(rowid) || advanced_local
    }

    /// Permanently raises the committed rowid floor on `shard` before releasing `active_users`.
    /// Touches zero shared cache lines while unseeded.
    #[inline]
    fn note_committed_rowid_on_shard(&self, shard: usize, rowid: i64) {
        match self.shards.get(shard) {
            Some(slot) => slot.committed_max.raise(rowid),
            None => self.committed_max.raise(rowid),
        };
        self.raise_seeded_max_rowid(rowid);
    }

    /// Permanently raises the committed rowid floor on this thread's shard.
    #[inline]
    fn note_committed_rowid(&self, rowid: i64) {
        let shard = thread_stripe_index(self.shards.len());
        self.note_committed_rowid_on_shard(shard, rowid);
    }

    /// Attempts to lock every shard exclusively iff total `active_users == 1` (owned by
    /// `owner_shard`). Returns `Some(RewindGuard)` when exclusive access is proven across all
    /// shards, or `None` (rolling back any partial locks cleanly) if another user is active.
    fn try_acquire_exclusive_rewind(
        &self,
        owner_shard: usize,
        leave_owner: bool,
    ) -> Option<RewindGuard<'_>> {
        if self
            .shards
            .get(owner_shard)
            .is_none_or(|s| s.state.load(Ordering::Acquire) != 1)
        {
            return None;
        }
        let mut guard = RewindGuard {
            shards: &self.shards,
            locked_count: 0,
            owner_shard,
            leave_owner: false,
        };
        for (i, slot) in self.shards.iter().enumerate() {
            let expected = if i == owner_shard { 1u64 } else { 0u64 };
            if slot
                .state
                .compare_exchange(
                    expected,
                    expected | ROWID_REWINDING,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
            {
                guard.release_all();
                return None;
            }
            guard.locked_count = i.saturating_add(1);
        }
        guard.leave_owner = leave_owner;
        Some(guard)
    }

    /// Attempts an exclusive sole-user rewind back to `baseline` (clamped at `committed_max`) and
    /// releases this transaction's active-user registration atomically. If another transaction is
    /// active (`total active_users > 1`) or `has_bump == false`, leaves `max_rowid` untouched and
    /// only decrements `shards[shard]`.
    #[inline]
    fn try_exclusive_rewind_and_leave(
        &self,
        shard: usize,
        baseline: RowidBaseline,
        has_bump: bool,
    ) -> Result<()> {
        if !has_bump {
            return self.leave_user(shard);
        }
        let Some(_rewind_lock) = self.rewind_lock.try_lock() else {
            return self.leave_user(shard);
        };
        let Some(_guard) = self.try_acquire_exclusive_rewind(shard, true) else {
            drop(_rewind_lock);
            return self.leave_user(shard);
        };
        match baseline {
            RowidBaseline::Initialized(init_max) => {
                let target = self
                    .folded_committed_max()
                    .map_or(init_max, |committed| init_max.max(committed));
                let cur = self.max_rowid.load(Ordering::Acquire);
                if target < cur {
                    self.max_rowid.store(target, Ordering::Release);
                }
                self.forget_observed();
            }
            // Back to the largest committed rowid: this transaction's negative rowids may have
            // left `max_rowid` below it.
            RowidBaseline::Uninitialized => self.rewind_to(self.folded_committed_max()),
        }
        Ok(())
    }

    /// Clears every shard's observed rowids; only under an exclusive rewind.
    fn forget_observed(&self) {
        for s in &self.shards {
            s.observed_max.reset_to(None);
        }
    }

    /// Sets the largest rowid to `largest` with no rowid observed; only under an exclusive rewind.
    /// With none, the allocator goes back unseeded, so the next allocation seeds it from what the
    /// table then holds: seeded at `0`, an emptied table would number a later
    /// `INSERT (-10), (NULL)` `1`, where SQLite 3.54.1 numbers it `-9`.
    fn rewind_to(&self, largest: Option<i64>) {
        match largest {
            Some(largest) => self.max_rowid.store(largest, Ordering::Release),
            None => {
                self.set_state(RowidSeeding::Unseeded, Ordering::Release);
                self.max_rowid.store(0, Ordering::Release);
            }
        }
        self.forget_observed();
    }

    /// Attempts an exclusive sole-user rewind for `ROLLBACK TO` while keeping this transaction
    /// registered on `shard`. Returns `true` iff the exclusive rewind executed.
    #[inline]
    fn try_exclusive_rewind_staying(
        &self,
        shard: usize,
        baseline: RowidBaseline,
        saved_max_touched: Option<i64>,
    ) -> bool {
        let Some(_rewind_lock) = self.rewind_lock.try_lock() else {
            return false;
        };
        let Some(_guard) = self.try_acquire_exclusive_rewind(shard, false) else {
            return false;
        };
        let entered_at = match baseline {
            RowidBaseline::Initialized(init_max) => Some(init_max),
            RowidBaseline::Uninitialized => None,
        };
        // Exclusive here, so the savepoint's largest rowid is restored exactly, also when rowids
        // below it (negative ones) were taken after the savepoint.
        self.rewind_to(
            [entered_at, saved_max_touched, self.folded_committed_max()]
                .into_iter()
                .flatten()
                .max(),
        );
        if let Some(slot) = self.shards.get(shard) {
            slot.observed_max.reset_to(saved_max_touched);
        }
        true
    }
}

/// Active (uncommitted or not-yet-stamped) inline-writer fresh insert tracked per tree so
/// checkpoint `corrections` and `open_changes` stay O(active_txns) with zero committed-row RSS.
struct OpenInlineEntry {
    txn_id: u64,
    key: ReadKey,
}

/// Cache-line-isolated thread-striped shard of open inline writes (`no-shared-writes`).
#[repr(align(128))]
struct OpenInlineShard {
    entries: Mutex<Vec<OpenInlineEntry>>,
    count: AtomicUsize,
    /// In-flight mutating operations pinned on this thread stripe for lock-free Dekker exclusion
    /// against [`VTree::claim_fresh_builder`].
    in_flight: AtomicUsize,
}

impl OpenInlineShard {
    fn new() -> Self {
        Self {
            entries: Mutex::new(Vec::new()),
            count: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
        }
    }
}

struct VTreeWritePin<'a> {
    shard: &'a OpenInlineShard,
}

impl Drop for VTreeWritePin<'_> {
    fn drop(&mut self) {
        self.shard.in_flight.fetch_sub(1, Ordering::Release);
    }
}

/// A B-link tree whose rows have versions backed by immutable segmented [`UndoSlabBank`] slabs
/// and a LeanStore-style [`GraveyardIndex`].
pub struct VTree {
    pub id: u64,
    tree: Tree,
    heads: Vec<HeadShard>,
    /// Thread-striped shards tracking only currently open (or not-yet-stamped) inline-writer
    /// fresh inserts (`O(active_txns)` total entries, zero committed-row heap/RSS).
    open_inline: Box<[OpenInlineShard]>,
    /// Set once (`false -> true`, Release) on the first inline-writer fresh insert into this tree
    /// (zero shared writes in steady state); gates inline read-set probes in SSI/Precision/OCC.
    has_inline_writes: CachePadded<AtomicBool>,
    rowid_alloc: RowidAllocator,
    /// Segmented undo slab bank (initialized lazily on first non-empty undo version append).
    undo: OnceLock<UndoLaneBank>,
    /// Auxiliary tombstone graveyard (initialized lazily when `collect` moves a committed delete
    /// out of hot leaves; bypassed in 1 `Acquire` load when empty or `snap_ts >= graveyard_max_ts`).
    graveyard: OnceLock<GraveyardIndex>,
    /// Packed `(gen << 1) | any_heads_bit`: bit 0 is set whenever any [`HeadShard`] may hold a
    /// version head; `gen` increments on every clean->dirty transition so optimistic point reads on
    /// clean trees verify zero heads existed before, during, and after the leaf probe and skip
    /// `pool.version(leaf)` completely without adding any shared write on the write hot path.
    head_state: CachePadded<AtomicU64>,
    /// Highest `visible` timestamp at which Steam undo compaction pruned intermediate versions on
    /// this tree (enables sound SSI `out_first` lower-bounding against parallel commits).
    last_compacted_ts: AtomicU64,
    /// Granting budget captured lazily on first version reservation so retained `Arc<VTree>`
    /// handles keep live charges accounted in `Source` past `Versioned::drop` and handles obtained
    /// before `Versioned::with_budget` always bind to the replacement budget (zero `Arc` cycles).
    budget: OnceLock<Arc<BudgetInner>>,
    /// Active transaction ID owning a bottom-up [`FreshTreeBuilder`] on this tree (`0` when none).
    /// Structurally serializes concurrent writers against an in-flight fresh build without locks.
    fresh_builder: AtomicU64,
    /// Commit timestamp at which a fresh-tree publish installed this [`VTree`] (`0` for non-fresh
    /// trees). Any writer whose snapshot predates this timestamp is refused `WriteWriteConflict`.
    published_at: AtomicU64,
    /// Commit timestamp at which a newer [`VTree`] replaced this one (`0` while current). Once
    /// non-zero, this historical [`VTree`] is strictly read-only.
    replaced_at: AtomicU64,
}

const HEAD_ANY_BIT: u64 = 1;
const HEAD_GEN_STEP: u64 = 2;

/// Borrowing context for [`VTree::read_value_fast`].
pub struct FastReadCtx<'a> {
    pub pool: &'a Pool,
    pub descender: &'a mut Descender,
    pub clock: &'a Clock,
    pub snap: &'a Snapshot,
    pub scratch: &'a mut Vec<u8>,
}

/// The row a cell holds (None: removed, or no cell).
fn row_of(cell: Option<Cell<'_>>) -> Option<Vec<u8>> {
    cell.filter(|c| !c.flags.removed).map(|c| c.value.to_vec())
}

impl VTree {
    pub fn new(id: u64, tree: Tree) -> Self {
        let shards = head_shard_count();
        let open_inline: Box<[OpenInlineShard]> = (0..contention_shard_count())
            .map(|_| OpenInlineShard::new())
            .collect();
        Self {
            id,
            tree,
            heads: (0..shards).map(|_| HeadShard::new()).collect(),
            open_inline,
            has_inline_writes: CachePadded(AtomicBool::new(false)),
            rowid_alloc: RowidAllocator::new(),
            undo: OnceLock::new(),
            graveyard: OnceLock::new(),
            head_state: CachePadded(AtomicU64::new(0)),
            last_compacted_ts: AtomicU64::new(0),
            budget: OnceLock::new(),
            fresh_builder: AtomicU64::new(0),
            published_at: AtomicU64::new(0),
            replaced_at: AtomicU64::new(0),
        }
    }

    /// Creates a replacement [`VTree`] sharing `self`'s id, comparator, and byte-order mode,
    /// anchored at freshly constructed `new_root`.
    pub(super) fn new_from_existing(&self, new_root: u64) -> Self {
        Self::new(self.id, self.tree.with_new_root(new_root))
    }

    #[inline]
    pub(super) fn has_active_fresh_builder(&self) -> bool {
        self.fresh_builder.load(Ordering::Acquire) != 0
    }

    fn verify_empty_for_fresh_publish(
        &self,
        pool: &Pool,
        conflict_on_non_empty: bool,
    ) -> Result<()> {
        for shard in &self.open_inline {
            if shard.in_flight.load(Ordering::SeqCst) > 0 || shard.count.load(Ordering::Acquire) > 0
            {
                return Err(LimboError::WriteWriteConflict);
            }
        }
        let non_empty_err = || {
            if conflict_on_non_empty {
                LimboError::WriteWriteConflict
            } else {
                LimboError::InvalidArgument(format!(
                    "versioned storage: tree {} is not empty for fresh tree build",
                    self.id
                ))
            }
        };
        if self.has_any_heads() {
            for shard in &self.heads {
                if shard.len.load(Ordering::Acquire) > 0 && !shard.read().is_empty() {
                    return Err(non_empty_err());
                }
            }
        }
        let r = pool.read(self.tree.root())?;
        if page::kind(&r)? != page::Kind::Leaf
            || page::count(&r)? != 0
            || page::right(&r)?.is_some()
            || page::high(&r)?.is_some()
        {
            return Err(non_empty_err());
        }
        Ok(())
    }

    /// Claims exclusive bottom-up fresh-build ownership of this tree for `txn_id` after verifying
    /// `txn_start` is not older than this tree's publication and the tree has zero rows, zero
    /// version heads, zero open inline writes, and zero in-flight writers.
    pub(super) fn claim_fresh_builder(
        &self,
        pool: &Pool,
        txn_id: u64,
        txn_start: Ts,
    ) -> Result<()> {
        if txn_id == 0 {
            return Err(LimboError::InvalidArgument(
                "versioned storage: invalid transaction id for fresh tree build".into(),
            ));
        }
        let pub_at = self.published_at.load(Ordering::Acquire);
        if (pub_at != 0 && pub_at > txn_start) || self.replaced_at.load(Ordering::Acquire) != 0 {
            return Err(LimboError::WriteWriteConflict);
        }
        if self
            .fresh_builder
            .compare_exchange(0, txn_id, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(LimboError::WriteWriteConflict);
        }
        if let Err(err) = self.verify_empty_for_fresh_publish(pool, false) {
            let _ =
                self.fresh_builder
                    .compare_exchange(txn_id, 0, Ordering::SeqCst, Ordering::SeqCst);
            return Err(err);
        }
        Ok(())
    }

    #[inline]
    pub(super) fn release_fresh_builder(&self, txn_id: u64) {
        let _ = self
            .fresh_builder
            .compare_exchange(txn_id, 0, Ordering::SeqCst, Ordering::SeqCst);
    }

    /// Non-pinning check refusing writes from snapshots predating a fresh-tree publish, onto a
    /// replaced historical tree, or onto a tree with an active fresh-tree builder.
    #[inline]
    pub(super) fn check_writable_for(&self, txn: &Txn) -> Result<()> {
        if self.fresh_builder.load(Ordering::SeqCst) != 0 {
            return Err(LimboError::WriteWriteConflict);
        }
        let pub_at = self.published_at.load(Ordering::Acquire);
        if pub_at != 0 && pub_at > txn.start {
            return Err(LimboError::WriteWriteConflict);
        }
        if self.replaced_at.load(Ordering::Acquire) != 0 {
            return Err(LimboError::WriteWriteConflict);
        }
        Ok(())
    }

    /// Pins this thread stripe as an in-flight writer BEFORE loading `fresh_builder` (`SeqCst`
    /// Dekker pair with [`VTree::claim_fresh_builder`]), then enforces fresh-publish snapshot
    /// fencing and replaced-tree immutability.
    #[inline]
    fn enter_write_for(&self, txn: &Txn) -> Result<VTreeWritePin<'_>> {
        let shard_idx = thread_stripe_index(self.open_inline.len());
        let shard = self.open_inline.get(shard_idx).ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing open inline shard".into())
        })?;
        shard.in_flight.fetch_add(1, Ordering::SeqCst);
        let pin = VTreeWritePin { shard };
        self.check_writable_for(txn)?;
        Ok(pin)
    }

    #[inline]
    fn has_inline_writes(&self) -> bool {
        self.has_inline_writes.load(Ordering::Acquire)
    }

    #[inline]
    fn mark_has_inline_writes(&self) {
        if !self.has_inline_writes.load(Ordering::Relaxed) {
            self.has_inline_writes.store(true, Ordering::Release);
        }
    }

    #[inline]
    fn record_open_inline(&self, txn_id: u64, key: &[u8]) -> Result<usize> {
        let shard_idx = thread_stripe_index(self.open_inline.len());
        let shard = self.open_inline.get(shard_idx).ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing open inline shard".into())
        })?;
        let mut entries = shard.entries.lock();
        entries.push(OpenInlineEntry {
            txn_id,
            key: ReadKey::from_slice(key),
        });
        shard.count.store(entries.len(), Ordering::Release);
        drop(entries);
        self.mark_has_inline_writes();
        Ok(shard_idx)
    }

    #[inline]
    fn remove_open_inline(&self, shard_idx: usize, txn_id: u64, key: &[u8]) {
        if let Some(shard) = self.open_inline.get(shard_idx) {
            let mut entries = shard.entries.lock();
            if let Some(pos) = entries
                .iter()
                .rposition(|e| e.txn_id == txn_id && e.key.as_slice() == key)
            {
                entries.swap_remove(pos);
                let len = entries.len();
                shard.count.store(len, Ordering::Release);
                if entries.capacity() > 16 && len.saturating_mul(4) < entries.capacity() {
                    entries.shrink_to(len.saturating_mul(2).max(4));
                }
            }
        }
    }

    /// Drops `txn_id`'s open-inline entry for `key` from whichever shard holds it: for a writer
    /// whose cell another writer took over, whose shard is not known here.
    fn forget_open_inline(&self, txn_id: u64, key: &[u8]) {
        for (idx, shard) in self.open_inline.iter().enumerate() {
            if shard.count.load(Ordering::Acquire) > 0 {
                self.remove_open_inline(idx, txn_id, key);
            }
        }
    }

    #[inline]
    fn remove_all_open_inline_for_txn(&self, shard_idx: usize, txn_id: u64) {
        if let Some(shard) = self.open_inline.get(shard_idx) {
            let mut entries = shard.entries.lock();
            let before = entries.len();
            entries.retain(|e| e.txn_id != txn_id);
            let len = entries.len();
            if len != before {
                shard.count.store(len, Ordering::Release);
                if entries.capacity() > 16 && len.saturating_mul(4) < entries.capacity() {
                    entries.shrink_to(len.saturating_mul(2).max(4));
                }
            }
        }
    }

    /// Lock-free visibility check for an `INLINE_WRITER` cell read under its leaf's latch (zero
    /// `HeadShard` touches).
    #[inline]
    fn inline_writer_seen(&self, clock: &Clock, snap: &Snapshot, writer: u64) -> Result<bool> {
        self.inline_writer_seen_cell(clock, snap, writer)?
            .ok_or_else(|| unknown_writer(writer))
    }

    /// [`VTree::inline_writer_seen`] for a cell however it was read: `None` when its word names a
    /// status retired since it was read ([`Clock::resolve_cell`]).
    #[inline]
    fn inline_writer_seen_cell(
        &self,
        clock: &Clock,
        snap: &Snapshot,
        writer: u64,
    ) -> Result<Option<bool>> {
        if (writer & TX) == 0 {
            return Ok(Some(writer <= snap.start));
        }
        Ok(clock.resolve_cell(writer)?.map(|w| match w {
            Writer::Open(id) => snap.own == Some(id),
            Writer::Committed(ts) => ts <= snap.start,
            Writer::Aborted => false,
        }))
    }

    /// Returns `true` if `key` currently has an entry in its [`HeadShard`], bypassing the shard
    /// lock completely whenever the tree or shard holds zero heads.
    #[inline]
    fn has_head_for_key(&self, key: &[u8]) -> Result<bool> {
        if !self.has_any_heads() {
            return Ok(false);
        }
        let shard = self.heads(key)?;
        if shard.len.load(Ordering::Acquire) == 0 {
            return Ok(false);
        }
        Ok(shard.read().contains_key(key))
    }

    #[inline]
    fn has_any_heads(&self) -> bool {
        (self.head_state.load(Ordering::Acquire) & HEAD_ANY_BIT) != 0
    }

    #[inline]
    fn mark_has_heads(&self) {
        let mut cur = self.head_state.load(Ordering::Relaxed);
        while (cur & HEAD_ANY_BIT) == 0 {
            let next = cur.wrapping_add(HEAD_GEN_STEP) | HEAD_ANY_BIT;
            match self.head_state.compare_exchange_weak(
                cur,
                next,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => cur = observed,
            }
        }
    }

    #[inline]
    fn clear_any_heads(&self) {
        self.head_state.fetch_and(!HEAD_ANY_BIT, Ordering::Release);
    }

    #[inline]
    fn rowid_is_initialized(&self) -> bool {
        self.rowid_alloc.is_initialized()
    }

    #[inline]
    fn rowid_enter_user(&self) -> Result<usize> {
        self.rowid_alloc.enter_user()
    }

    #[inline]
    fn rowid_leave_user(&self, shard: usize) -> Result<()> {
        self.rowid_alloc.leave_user(shard)
    }

    #[inline]
    fn rowid_capture_baseline(&self) -> RowidBaseline {
        self.rowid_alloc.capture_baseline()
    }

    fn rowid_ensure_initialized(&self, seed: Option<i64>) {
        self.rowid_alloc.ensure_initialized(seed);
    }

    #[inline]
    fn rowid_allocate_cas(&self) -> Option<(i64, Option<i64>)> {
        self.rowid_alloc.allocate_cas()
    }

    #[inline]
    fn rowid_allocate_block_cas(&self, count: i64) -> Option<i64> {
        self.rowid_alloc.allocate_block_cas(count)
    }

    #[inline]
    fn rowid_observe_registered(&self, shard: usize, rowid: i64) -> bool {
        self.rowid_alloc.observe_rowid_registered(shard, rowid)
    }

    #[inline]
    fn note_committed_rowid(&self, rowid: i64) {
        self.rowid_alloc.note_committed_rowid(rowid);
    }

    #[inline]
    fn note_committed_rowid_on_shard(&self, shard: usize, rowid: i64) {
        self.rowid_alloc.note_committed_rowid_on_shard(shard, rowid);
    }

    #[inline]
    fn rowid_try_exclusive_rewind_and_leave(
        &self,
        shard: usize,
        baseline: RowidBaseline,
        has_bump: bool,
    ) -> Result<()> {
        self.rowid_alloc
            .try_exclusive_rewind_and_leave(shard, baseline, has_bump)
    }

    #[inline]
    fn rowid_try_exclusive_rewind_staying(
        &self,
        shard: usize,
        baseline: RowidBaseline,
        saved_max_touched: Option<i64>,
    ) -> bool {
        self.rowid_alloc
            .try_exclusive_rewind_staying(shard, baseline, saved_max_touched)
    }

    #[inline]
    fn heads(&self, key: &[u8]) -> Result<&HeadShard> {
        self.heads
            .get(shard_of_len(key, self.heads.len()))
            .ok_or_else(|| {
                LimboError::InternalError("versioned storage: a missing head shard".into())
            })
    }

    fn check_budget(&self, budget: &Budget) -> Result<()> {
        if let Some(bound) = self.budget.get() {
            if !Arc::ptr_eq(bound, &budget.inner) {
                return Err(LimboError::InvalidArgument(
                    "versioned storage: tree is bound to a different memory budget".into(),
                ));
            }
        }
        Ok(())
    }

    fn bind_budget(&self, budget: &Budget) -> Result<()> {
        let bound = self.budget.get_or_init(|| Arc::clone(&budget.inner));
        if Arc::ptr_eq(bound, &budget.inner) {
            Ok(())
        } else {
            Err(LimboError::InvalidArgument(
                "versioned storage: tree is bound to a different memory budget".into(),
            ))
        }
    }

    fn ensure_undo(&self, budget: &Budget) -> Result<&UndoLaneBank> {
        if let Some(undo) = self.undo.get() {
            return Ok(undo);
        }
        let worker_count = budget_shard_count().clamp(1, SHARDS);
        let min_seg = SEGMENT_HEADER_BYTES
            .checked_add(RECORD_HEADER_BYTES)
            .ok_or(LimboError::IntegerOverflow)?;
        let default_seg = default_segment_bytes();
        let limit = budget.limit();
        let segment_bytes = if limit == u64::MAX {
            default_seg
        } else {
            let denom = u64::try_from(worker_count.saturating_mul(4)).unwrap_or(u64::MAX);
            let derived = limit.checked_div(denom).unwrap_or(0);
            usize::try_from(derived)
                .unwrap_or(default_seg)
                .clamp(min_seg, default_seg)
        };
        let bank = UndoSlabBank::with_source(worker_count, segment_bytes, budget.credit_source())?;
        let lane_locks = (0..worker_count)
            .map(|_| Mutex::new(()))
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let _ = self.undo.set(UndoLaneBank {
            bank: RwLock::new(bank),
            lane_locks,
        });
        self.undo.get().ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing undo slab bank".into())
        })
    }

    fn ensure_graveyard(&self, budget: &Budget) -> &GraveyardIndex {
        self.graveyard
            .get_or_init(|| GraveyardIndex::with_source(budget.credit_source()))
    }

    /// 1-load fast-path check: returns `false` with zero locks whenever the graveyard is absent,
    /// empty, or strictly older than `snap_ts`.
    #[inline]
    pub fn needs_graveyard(&self, snap_ts: Ts) -> bool {
        self.graveyard
            .get()
            .is_some_and(|gy| gy.needs_graveyard(snap_ts))
    }

    fn append_undo(
        &self,
        budget: &Budget,
        hint: usize,
        commit_ts: Ts,
        prev: VersionHandle,
        flags: u8,
        payload: &[u8],
    ) -> Result<VersionHandle> {
        let undo = self.ensure_undo(budget)?;
        let bank = undo.bank.read();
        let len = undo.lane_locks.len();
        let start = hint.checked_rem(len).unwrap_or(0);
        for offset in 0..len {
            let raw = start.saturating_add(offset);
            let idx = if raw >= len {
                raw.saturating_sub(len)
            } else {
                raw
            };
            let Some(lock) = undo.lane_locks.get(idx) else {
                continue;
            };
            if let Some(_guard) = lock.try_lock() {
                let worker_id = u16::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
                return bank.append(worker_id, commit_ts, prev, flags, payload);
            }
        }
        let lock = undo.lane_locks.get(start).ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing undo lane lock".into())
        })?;
        let _guard = lock.lock();
        let worker_id = u16::try_from(start).map_err(|_| LimboError::IntegerOverflow)?;
        bank.append(worker_id, commit_ts, prev, flags, payload)
    }

    fn resolve_undo_as_of(&self, head: VersionHandle, snap_ts: Ts) -> Result<Option<Vec<u8>>> {
        if head.is_none() {
            return Ok(None);
        }
        let Some(undo) = self.undo.get() else {
            return Err(LimboError::Corrupt(
                "versioned storage: undo handle present without undo slab bank".into(),
            ));
        };
        let bank = undo.bank.read();
        match bank.resolve_as_of(head, snap_ts)? {
            Some(delta) if !delta.is_removed() => Ok(Some(delta.payload.to_vec()?)),
            _ => Ok(None),
        }
    }

    fn resolve_undo_top_value(&self, head: VersionHandle) -> Result<Option<Vec<u8>>> {
        if head.is_none() {
            return Ok(None);
        }
        let Some(undo) = self.undo.get() else {
            return Err(LimboError::Corrupt(
                "versioned storage: undo handle present without undo slab bank".into(),
            ));
        };
        let bank = undo.bank.read();
        let delta = bank.get(head)?;
        Ok(if delta.is_removed() {
            None
        } else {
            Some(delta.payload.to_vec()?)
        })
    }

    fn resolve_undo_top_ts(&self, head: VersionHandle) -> Result<Ts> {
        if head.is_none() {
            return Ok(0);
        }
        let Some(undo) = self.undo.get() else {
            return Err(LimboError::Corrupt(
                "versioned storage: undo handle present without undo slab bank".into(),
            ));
        };
        let bank = undo.bank.read();
        Ok(bank.get(head)?.commit_ts)
    }

    fn lookup_graveyard_as_of(&self, key: &[u8], snap_ts: Ts) -> Result<Option<Vec<u8>>> {
        let Some(gy) = self.graveyard.get() else {
            return Ok(None);
        };
        gy.lookup_with(key, snap_ts, |entry| match entry {
            Some(e) => self.resolve_undo_as_of(e.prev_handle, snap_ts),
            None => Ok(None),
        })
    }

    fn lookup_graveyard_into(&self, key: &[u8], snap_ts: Ts, out: &mut Vec<u8>) -> Result<bool> {
        let Some(gy) = self.graveyard.get() else {
            return Ok(false);
        };
        gy.lookup_with(key, snap_ts, |entry| match entry {
            Some(e) if e.prev_handle.is_some() => {
                let Some(undo) = self.undo.get() else {
                    return Err(LimboError::Corrupt(
                        "versioned storage: undo handle present without undo slab bank".into(),
                    ));
                };
                let bank = undo.bank.read();
                match bank.resolve_as_of(e.prev_handle, snap_ts)? {
                    Some(delta) if !delta.is_removed() => {
                        delta.payload.append_to(out)?;
                        Ok(true)
                    }
                    _ => Ok(false),
                }
            }
            _ => Ok(false),
        })
    }

    fn has_graveyard_row_as_of(&self, key: &[u8], snap_ts: Ts) -> Result<bool> {
        let Some(gy) = self.graveyard.get() else {
            return Ok(false);
        };
        gy.lookup_with(key, snap_ts, |entry| match entry {
            Some(e) => {
                if e.prev_handle.is_none() {
                    return Ok(false);
                }
                let Some(undo) = self.undo.get() else {
                    return Err(LimboError::Corrupt(
                        "versioned storage: undo handle present without undo slab bank".into(),
                    ));
                };
                let bank = undo.bank.read();
                Ok(matches!(
                    bank.resolve_as_of(e.prev_handle, snap_ts)?,
                    Some(delta) if !delta.is_removed()
                ))
            }
            None => Ok(false),
        })
    }

    #[inline]
    fn graveyard_has_newer_delete(&self, key: &[u8], snap_ts: Ts) -> bool {
        self.graveyard
            .get()
            .is_some_and(|gy| gy.lookup_as_of(key, snap_ts).is_some())
    }

    /// Collects visible graveyard `(key, value)` rows for `snap_ts` sorted by this tree's
    /// comparator, filtered by `predicate`. Cold path only called when `needs_graveyard(snap_ts)`.
    fn collect_graveyard_rows(
        &self,
        snap_ts: Ts,
        mut predicate: impl FnMut(&[u8]) -> Result<bool>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let Some(gy) = self.graveyard.get() else {
            return Ok(Vec::new());
        };
        if !gy.needs_graveyard(snap_ts) {
            return Ok(Vec::new());
        }
        let mut rows: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        gy.visit_as_of(.., snap_ts, |key, entry| {
            if predicate(key)? {
                if let Some(val) = self.resolve_undo_as_of(entry.prev_handle, snap_ts)? {
                    rows.push((key.to_vec(), val));
                }
            }
            Ok(())
        })?;
        if rows.len() > 1 {
            let cmp = self.tree.compare();
            rows.sort_by(|(a, _), (b, _)| cmp(a, b));
        }
        Ok(rows)
    }

    /// Smallest committed timestamp strictly greater than `after_ts` in `head` and its undo chain
    /// (zero recursion, bounded by `head.older_len + 1`). When Steam compaction pruned intermediate
    /// versions after `after_ts` and a newer version exists, returns `after_ts + 1` as a sound
    /// conservative SSI lower bound.
    fn min_committed_ts_after(
        &self,
        clock: &Clock,
        head: &Head,
        after_ts: Ts,
        guard: &EpochGuard<'_>,
    ) -> Result<Option<Ts>> {
        let mut min_ts: Option<Ts> = None;
        match clock.resolve_pinned(head.writer_id(), guard)? {
            Writer::Committed(ts) => {
                if ts <= after_ts {
                    return Ok(None);
                }
                min_ts = Some(ts);
            }
            Writer::Open(_) | Writer::Aborted => {}
        }
        if head.undo_head.is_some() {
            if let Some(undo) = self.undo.get() {
                let bank = undo.bank.read();
                let mut cur = head.undo_head;
                let max_steps = head.older_len.saturating_add(1);
                for _ in 0..max_steps {
                    if cur.is_none() {
                        break;
                    }
                    let delta = bank.get(cur)?;
                    if delta.commit_ts <= after_ts {
                        break;
                    }
                    min_ts = Some(min_ts.map_or(delta.commit_ts, |m| m.min(delta.commit_ts)));
                    cur = delta.prev;
                }
            }
        }
        if min_ts.is_some() && self.last_compacted_ts.load(Ordering::Acquire) > after_ts {
            return Ok(Some(after_ts.saturating_add(1)));
        }
        Ok(min_ts)
    }

    /// Smallest committed timestamp strictly greater than `after_ts` along an undo chain starting
    /// at `handle` (used for graveyard tombstones whose `delete_ts > after_ts`).
    fn min_undo_ts_after(&self, handle: VersionHandle, after_ts: Ts) -> Result<Option<Ts>> {
        if handle.is_none() {
            return Ok(None);
        }
        let Some(undo) = self.undo.get() else {
            return Ok(None);
        };
        let bank = undo.bank.read();
        let mut cur = handle;
        let mut min_ts: Option<Ts> = None;
        // Counted bound matching UndoSlabBank chain safety (`CLAUDE.md §2`).
        let mut steps = 0usize;
        let limit = page::PAGE_SIZE.saturating_mul(16);
        while cur.is_some() && steps < limit {
            let delta = bank.get(cur)?;
            if delta.commit_ts <= after_ts {
                break;
            }
            min_ts = Some(min_ts.map_or(delta.commit_ts, |m| m.min(delta.commit_ts)));
            cur = delta.prev;
            steps = steps.saturating_add(1);
        }
        if min_ts.is_some() && self.last_compacted_ts.load(Ordering::Acquire) > after_ts {
            return Ok(Some(after_ts.saturating_add(1)));
        }
        Ok(min_ts)
    }

    /// The version of a row `snap` sees, its cell and head given (the leaf latched).
    fn visible(
        &self,
        clock: &Clock,
        snap: &Snapshot,
        key: &[u8],
        cell: Option<Cell<'_>>,
        head: Option<&Head>,
    ) -> Result<Option<Vec<u8>>> {
        let Some(c) = cell else {
            return self.lookup_graveyard_as_of(key, snap.start);
        };
        if !c.flags.versioned {
            return Ok(row_of(Some(c)));
        }
        if let Some(w) = c.inline_writer {
            if self.inline_writer_seen(clock, snap, w)? {
                return Ok(row_of(Some(c)));
            }
            return self.lookup_graveyard_as_of(key, snap.start);
        }
        let Some(head) = head else {
            if !c.flags.removed {
                // Live row whose head was pruned once `commit_ts <= lwm <= snap.start`.
                return Ok(Some(c.value.to_vec()));
            }
            return Err(LimboError::InternalError(
                "versioned storage: a versioned cell with no versions beside it".into(),
            ));
        };
        let cell_seen = match clock.resolve_head(head)? {
            Writer::Open(id) => snap.own == Some(id),
            Writer::Committed(ts) => ts <= snap.start,
            Writer::Aborted => false,
        };
        if cell_seen {
            return Ok(row_of(Some(c)));
        }
        if head.undo_head.is_some() {
            if let Some(undo) = self.undo.get() {
                let bank = undo.bank.read();
                if let Some(delta) = bank.resolve_as_of(head.undo_head, snap.start)? {
                    return Ok(if delta.is_removed() {
                        None
                    } else {
                        Some(delta.payload.to_vec()?)
                    });
                }
            }
        }
        self.lookup_graveyard_as_of(key, snap.start)
    }

    /// Whether `snap` sees a live (non-removed) row under `key`, without copying its payload.
    fn is_visible(
        &self,
        clock: &Clock,
        snap: &Snapshot,
        key: &[u8],
        cell: Option<Cell<'_>>,
        head: Option<&Head>,
    ) -> Result<bool> {
        let Some(c) = cell else {
            return self.has_graveyard_row_as_of(key, snap.start);
        };
        if !c.flags.versioned {
            return Ok(!c.flags.removed);
        }
        if let Some(w) = c.inline_writer {
            if self.inline_writer_seen(clock, snap, w)? {
                return Ok(!c.flags.removed);
            }
            return self.has_graveyard_row_as_of(key, snap.start);
        }
        let Some(head) = head else {
            if !c.flags.removed {
                return Ok(true);
            }
            return Err(LimboError::InternalError(
                "versioned storage: a versioned cell with no versions beside it".into(),
            ));
        };
        let cell_seen = match clock.resolve_head(head)? {
            Writer::Open(id) => snap.own == Some(id),
            Writer::Committed(ts) => ts <= snap.start,
            Writer::Aborted => false,
        };
        if cell_seen {
            return Ok(!c.flags.removed);
        }
        if head.undo_head.is_some() {
            if let Some(undo) = self.undo.get() {
                let bank = undo.bank.read();
                if let Some(delta) = bank.resolve_as_of(head.undo_head, snap.start)? {
                    return Ok(!delta.is_removed());
                }
            }
        }
        self.has_graveyard_row_as_of(key, snap.start)
    }

    /// Appends the version of a row `snap` sees directly into `out`, returning `true` when
    /// present — zero intermediate `Vec<u8>` allocations on both unversioned and versioned cells.
    fn visible_into(
        &self,
        clock: &Clock,
        snap: &Snapshot,
        key: &[u8],
        cell: Option<Cell<'_>>,
        head: Option<&Head>,
        out: &mut Vec<u8>,
    ) -> Result<bool> {
        let Some(c) = cell else {
            return self.lookup_graveyard_into(key, snap.start, out);
        };
        if !c.flags.versioned {
            if c.flags.removed {
                return Ok(false);
            }
            out.extend_from_slice(c.value);
            return Ok(true);
        }
        if let Some(w) = c.inline_writer {
            if self.inline_writer_seen(clock, snap, w)? {
                if c.flags.removed {
                    return Ok(false);
                }
                out.extend_from_slice(c.value);
                return Ok(true);
            }
            return self.lookup_graveyard_into(key, snap.start, out);
        }
        let Some(head) = head else {
            if !c.flags.removed {
                out.extend_from_slice(c.value);
                return Ok(true);
            }
            return Err(LimboError::InternalError(
                "versioned storage: a versioned cell with no versions beside it".into(),
            ));
        };
        let cell_seen = match clock.resolve_head(head)? {
            Writer::Open(id) => snap.own == Some(id),
            Writer::Committed(ts) => ts <= snap.start,
            Writer::Aborted => false,
        };
        if cell_seen {
            if c.flags.removed {
                return Ok(false);
            }
            out.extend_from_slice(c.value);
            return Ok(true);
        }
        if head.undo_head.is_some() {
            if let Some(undo) = self.undo.get() {
                let bank = undo.bank.read();
                if let Some(delta) = bank.resolve_as_of(head.undo_head, snap.start)? {
                    if delta.is_removed() {
                        return Ok(false);
                    }
                    delta.payload.append_to(out)?;
                    return Ok(true);
                }
            }
        }
        self.lookup_graveyard_into(key, snap.start, out)
    }

    /// Borrowed-or-owned version of a row `snap` sees under a latched leaf: returns
    /// `Cow::Borrowed(c.value)` with zero heap allocations whenever the cell's own version is
    /// visible (the common case for both unversioned and freshly-committed versioned cells).
    fn visible_cow<'a>(
        &self,
        clock: &Clock,
        snap: &Snapshot,
        key: &[u8],
        cell: Cell<'a>,
        head: Option<&Head>,
    ) -> Result<Option<Cow<'a, [u8]>>> {
        if !cell.flags.versioned {
            return Ok(if cell.flags.removed {
                None
            } else {
                Some(Cow::Borrowed(cell.value))
            });
        }
        if let Some(w) = cell.inline_writer {
            if self.inline_writer_seen(clock, snap, w)? {
                return Ok(if cell.flags.removed {
                    None
                } else {
                    Some(Cow::Borrowed(cell.value))
                });
            }
            return Ok(self
                .lookup_graveyard_as_of(key, snap.start)?
                .map(Cow::Owned));
        }
        let Some(head) = head else {
            if !cell.flags.removed {
                return Ok(Some(Cow::Borrowed(cell.value)));
            }
            return Err(LimboError::InternalError(
                "versioned storage: a versioned cell with no versions beside it".into(),
            ));
        };
        let cell_seen = match clock.resolve_head(head)? {
            Writer::Open(id) => snap.own == Some(id),
            Writer::Committed(ts) => ts <= snap.start,
            Writer::Aborted => false,
        };
        if cell_seen {
            return Ok(if cell.flags.removed {
                None
            } else {
                Some(Cow::Borrowed(cell.value))
            });
        }
        if head.undo_head.is_some() {
            if let Some(undo) = self.undo.get() {
                let bank = undo.bank.read();
                if let Some(delta) = bank.resolve_as_of(head.undo_head, snap.start)? {
                    return Ok(if delta.is_removed() {
                        None
                    } else {
                        Some(Cow::Owned(delta.payload.to_vec()?))
                    });
                }
            }
        }
        Ok(self
            .lookup_graveyard_as_of(key, snap.start)?
            .map(Cow::Owned))
    }

    /// Whether a latched leaf cell under `key` is visible to `snap`, using a shared read lock on
    /// `heads` only when `cell.flags.versioned` is true and not inline-versioned (zero allocation).
    pub(super) fn is_cell_visible(
        &self,
        clock: &Clock,
        snap: &Snapshot,
        key: &[u8],
        cell: Cell<'_>,
    ) -> Result<bool> {
        if !cell.flags.versioned {
            return Ok(!cell.flags.removed);
        }
        if let Some(w) = cell.inline_writer {
            if self.inline_writer_seen(clock, snap, w)? {
                return Ok(!cell.flags.removed);
            }
            return self.has_graveyard_row_as_of(key, snap.start);
        }
        if !cell.flags.removed && !self.has_any_heads() {
            return Ok(true);
        }
        let shard = self.heads(key)?;
        if !cell.flags.removed && shard.len.load(Ordering::Acquire) == 0 {
            return Ok(true);
        }
        let heads = shard.read();
        self.is_visible(clock, snap, key, Some(cell), heads.get(key))
    }

    /// Collects visible graveyard keys matching `predicate` for `snap_ts` (cold path when
    /// `needs_graveyard(snap_ts)` is true).
    pub(super) fn has_visible_graveyard_match(
        &self,
        snap_ts: Ts,
        mut predicate: impl FnMut(&[u8]) -> Result<bool>,
    ) -> Result<Option<Vec<u8>>> {
        let Some(gy) = self.graveyard.get() else {
            return Ok(None);
        };
        if !gy.needs_graveyard(snap_ts) {
            return Ok(None);
        }
        let mut found: Option<Vec<u8>> = None;
        let cmp = self.tree.compare();
        gy.visit_as_of(.., snap_ts, |key, entry| {
            if predicate(key)? && self.has_graveyard_row_entry(entry.prev_handle, snap_ts)? {
                match &found {
                    Some(prev) if cmp(prev, key) != Order::Greater => {}
                    _ => found = Some(key.to_vec()),
                }
            }
            Ok(())
        })?;
        Ok(found)
    }

    fn has_graveyard_row_entry(&self, prev_handle: VersionHandle, snap_ts: Ts) -> Result<bool> {
        if prev_handle.is_none() {
            return Ok(false);
        }
        let Some(undo) = self.undo.get() else {
            return Err(LimboError::Corrupt(
                "versioned storage: undo handle present without undo slab bank".into(),
            ));
        };
        let bank = undo.bank.read();
        Ok(matches!(
            bank.resolve_as_of(prev_handle, snap_ts)?,
            Some(delta) if !delta.is_removed()
        ))
    }

    /// The row under `key` as `snap` sees it. Both unversioned and versioned cells use the
    /// lock-free seqlock-coupled fast path (`Tree::read_cell`) with zero `RwLock` page latches and
    /// zero 4 KiB leaf copies; absent cells skip an empty/older graveyard in 1 load.
    pub fn get(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        snap: &Snapshot,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let h0 = self.head_state.load(Ordering::Acquire);
        let clean_before = (h0 & HEAD_ANY_BIT) == 0;
        self.tree
            .read_cell(pool, d, key, |cell, optimistic| match cell {
                Some(c) if !c.flags.versioned => Ok(Some((row_of(Some(c)), false))),
                Some(c) if c.inline_writer.is_some() => {
                    if let Some(w) = c.inline_writer {
                        match self.inline_writer_seen_cell(clock, snap, w)? {
                            Some(true) => return Ok(Some((row_of(Some(c)), false))),
                            Some(false) => {}
                            None if optimistic => return Ok(None),
                            None => return Err(unknown_writer(w)),
                        }
                    }
                    self.lookup_graveyard_as_of(key, snap.start)
                        .map(|r| Some((r, self.needs_graveyard(snap.start))))
                }
                Some(c)
                    if !c.flags.removed
                        && clean_before
                        && self.head_state.load(Ordering::Acquire) == h0 =>
                {
                    Ok(Some((Some(c.value.to_vec()), false)))
                }
                Some(c) if !c.flags.removed && !self.has_any_heads() => {
                    Ok(Some((Some(c.value.to_vec()), true)))
                }
                Some(c) => {
                    let shard = self.heads(key)?;
                    if !c.flags.removed && shard.len.load(Ordering::Acquire) == 0 {
                        return Ok(Some((Some(c.value.to_vec()), true)));
                    }
                    let heads = shard.read();
                    let Some(head) = heads.get(key) else {
                        if !c.flags.removed {
                            return Ok(Some((Some(c.value.to_vec()), true)));
                        }
                        if optimistic {
                            return Ok(None);
                        }
                        return Err(LimboError::InternalError(
                            "versioned storage: a versioned cell with no versions beside it".into(),
                        ));
                    };
                    self.visible(clock, snap, key, Some(c), Some(head))
                        .map(|r| Some((r, true)))
                }
                None => self
                    .lookup_graveyard_as_of(key, snap.start)
                    .map(|r| Some((r, true))),
            })
    }

    /// Reads the committed cell under `key` as of `snap` for durable escrow column registration,
    /// refusing with [`LimboError::WriteWriteConflict`] if an uncommitted transaction holds a
    /// write on `key`.
    pub(crate) fn read_committed_for_escrow(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        snap: &Snapshot,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let has_open_writer = self.tree.read_cell(pool, d, key, |cell, optimistic| {
            let Some(c) = cell else {
                return Ok(Some((false, false)));
            };
            if !c.flags.versioned {
                return Ok(Some((false, false)));
            }
            if let Some(w) = c.inline_writer {
                return match clock.resolve(w) {
                    Ok(Writer::Open(_)) => Ok(Some((true, false))),
                    Ok(Writer::Committed(_) | Writer::Aborted) => Ok(Some((false, false))),
                    Err(_) if optimistic => Ok(None),
                    Err(e) => Err(e),
                };
            }
            if !self.has_any_heads() {
                return Ok(Some((false, false)));
            }
            let shard = self.heads(key)?;
            if shard.len.load(Ordering::Acquire) == 0 {
                return Ok(Some((false, false)));
            }
            let heads = shard.read();
            let Some(head) = heads.get(key) else {
                return Ok(Some((false, false)));
            };
            match clock.resolve_head(head) {
                Ok(Writer::Open(_)) => Ok(Some((true, true))),
                Ok(Writer::Committed(_) | Writer::Aborted) => Ok(Some((false, true))),
                Err(_) if optimistic => Ok(None),
                Err(e) => Err(e),
            }
        })?;
        if has_open_writer {
            return Err(LimboError::WriteWriteConflict);
        }
        self.get(pool, d, clock, snap, key)
    }

    /// Materializes an escrowed row's folded `patched_value` into the B-link cell at
    /// `effective_ts` (the newest escrow delta commit timestamp on the row), preserving the prior
    /// pre-registration cell on the MVCC undo chain for snapshots with `start < effective_ts`
    /// (`docs/design/engine.md §16.6`, `§16.8`). Called strictly under `Database::gate.write()`.
    pub(crate) fn materialize_escrow_row(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        key: &[u8],
        patched_value: &[u8],
        effective_ts: Ts,
    ) -> Result<()> {
        Tree::check_row(key, patched_value)?;
        self.check_budget(&clock.budget)?;
        self.bind_budget(&clock.budget)?;
        let lane_hint = thread_stripe_index(self.heads.len());
        let lwm = clock.low_watermark();
        self.tree.modify(pool, d, key, |cell| {
            let Some(c) = cell.filter(|c| !c.flags.removed) else {
                return Ok((Change::Keep, ()));
            };
            let shard = self.heads(key)?;
            let mut heads = shard.write();
            match heads.get_mut(key) {
                Some(head) => match clock.resolve_head(head)? {
                    Writer::Open(_) => return Err(LimboError::WriteWriteConflict),
                    Writer::Committed(old_ts) => {
                        let handle = self.append_undo(
                            &clock.budget,
                            lane_hint,
                            old_ts,
                            head.undo_head,
                            0,
                            c.value,
                        )?;
                        head.undo_head = handle;
                        head.older_len = head.older_len.saturating_add(1);
                        head.set_writer(effective_ts.max(old_ts));
                        head.removed = false;
                    }
                    Writer::Aborted => {
                        head.set_writer(effective_ts);
                        head.removed = false;
                        let _ = shard.open_writers.try_update(
                            Ordering::AcqRel,
                            Ordering::Acquire,
                            |n| n.checked_sub(1),
                        );
                    }
                },
                None => {
                    let (old_ts, superseded_inline) = if let Some(w) = c.inline_writer {
                        match clock.resolve(w)? {
                            Writer::Open(_) => return Err(LimboError::WriteWriteConflict),
                            Writer::Committed(w_ts) => (
                                if w_ts <= lwm { 0 } else { w_ts },
                                if page::unstamped(w) { Some(w) } else { None },
                            ),
                            Writer::Aborted => return Ok((Change::Keep, ())),
                        }
                    } else {
                        (0, None)
                    };
                    let head_bytes = u64::try_from(head_entry_bytes(key.len()))
                        .map_err(|_| LimboError::IntegerOverflow)?;
                    clock
                        .budget
                        .credit_budget()
                        .take("a row's version", head_bytes)?;
                    let handle = match self.append_undo(
                        &clock.budget,
                        lane_hint,
                        old_ts,
                        VersionHandle::NONE,
                        0,
                        c.value,
                    ) {
                        Ok(h) => h,
                        Err(e) => {
                            clock.budget.credit_budget().give(head_bytes);
                            return Err(e);
                        }
                    };
                    if let Some(w) = superseded_inline {
                        self.forget_open_inline(w, key);
                    }
                    heads.insert(
                        ReadKey::from_slice(key),
                        Head {
                            writer: AtomicU64::new(effective_ts),
                            undo_head: handle,
                            older_len: 1,
                            removed: false,
                        },
                    );
                    shard.len.store(heads.len(), Ordering::Release);
                    self.mark_has_heads();
                }
            }
            let flags = Flags {
                versioned: true,
                removed: false,
                inline_writer: false,
            };
            Ok((Change::Put(Cow::Borrowed(patched_value), flags), ()))
        })
    }

    /// Lock-free seqlock-coupled point read passing the visible payload slice directly to `on_found`
    /// without intermediate `Vec<u8>` allocations on the unversioned common path (falls back to
    /// `ctx.scratch` only when resolving an older version from undo/graveyard).
    #[inline]
    pub fn read_value_fast<R>(
        &self,
        ctx: FastReadCtx<'_>,
        key: &[u8],
        mut on_found: impl FnMut(&[u8]) -> Result<R>,
    ) -> Result<Option<R>> {
        let FastReadCtx {
            pool,
            descender,
            clock,
            snap,
            scratch,
        } = ctx;
        let h0 = self.head_state.load(Ordering::Acquire);
        let clean_before = (h0 & HEAD_ANY_BIT) == 0;
        self.tree
            .read_cell(pool, descender, key, |cell, optimistic| match cell {
                Some(c) if !c.flags.versioned => {
                    if c.flags.removed {
                        Ok(Some((None, false)))
                    } else {
                        on_found(c.value).map(|r| Some((Some(r), false)))
                    }
                }
                Some(c) if c.inline_writer.is_some() => {
                    if let Some(w) = c.inline_writer {
                        match self.inline_writer_seen_cell(clock, snap, w)? {
                            Some(true) => {
                                return if c.flags.removed {
                                    Ok(Some((None, false)))
                                } else {
                                    on_found(c.value).map(|r| Some((Some(r), false)))
                                };
                            }
                            Some(false) => {}
                            None if optimistic => return Ok(None),
                            None => return Err(unknown_writer(w)),
                        }
                    }
                    scratch.clear();
                    if self.lookup_graveyard_into(key, snap.start, scratch)? {
                        on_found(scratch).map(|r| Some((Some(r), true)))
                    } else {
                        Ok(Some((None, self.needs_graveyard(snap.start))))
                    }
                }
                Some(c)
                    if !c.flags.removed
                        && clean_before
                        && self.head_state.load(Ordering::Acquire) == h0 =>
                {
                    on_found(c.value).map(|r| Some((Some(r), false)))
                }
                Some(c) if !c.flags.removed && !self.has_any_heads() => {
                    on_found(c.value).map(|r| Some((Some(r), true)))
                }
                Some(c) => {
                    let shard = self.heads(key)?;
                    if !c.flags.removed && shard.len.load(Ordering::Acquire) == 0 {
                        return on_found(c.value).map(|r| Some((Some(r), true)));
                    }
                    let heads = shard.read();
                    let Some(head) = heads.get(key) else {
                        if !c.flags.removed {
                            drop(heads);
                            return on_found(c.value).map(|r| Some((Some(r), true)));
                        }
                        if optimistic {
                            return Ok(None);
                        }
                        return Err(LimboError::InternalError(
                            "versioned storage: a versioned cell with no versions beside it".into(),
                        ));
                    };
                    let cell_seen = match clock.resolve_head(head)? {
                        Writer::Open(id) => snap.own == Some(id),
                        Writer::Committed(ts) => ts <= snap.start,
                        Writer::Aborted => false,
                    };
                    if cell_seen {
                        drop(heads);
                        if c.flags.removed {
                            Ok(Some((None, true)))
                        } else {
                            on_found(c.value).map(|r| Some((Some(r), true)))
                        }
                    } else {
                        scratch.clear();
                        if self.visible_into(clock, snap, key, Some(c), Some(head), scratch)? {
                            drop(heads);
                            on_found(scratch).map(|r| Some((Some(r), true)))
                        } else {
                            Ok(Some((None, true)))
                        }
                    }
                }
                None => {
                    scratch.clear();
                    if self.lookup_graveyard_into(key, snap.start, scratch)? {
                        on_found(scratch).map(|r| Some((Some(r), true)))
                    } else {
                        Ok(Some((None, true)))
                    }
                }
            })
    }

    /// Reads the row under `key` as `snap` sees it directly into `out`, returning `true` when
    /// present. Lock-free seqlock-coupled on both unversioned and versioned cells with zero
    /// intermediate `Vec<u8>` allocations and zero 4 KiB leaf copies.
    pub fn get_into(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        snap: &Snapshot,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<bool> {
        Ok(matches!(
            self.get_into_checked(
                GetIntoCtx {
                    pool,
                    clock,
                    snap,
                    check_unsealed: false,
                },
                d,
                key,
                out,
            )?,
            GetIntoState::Found
        ))
    }

    /// Like [`VTree::get_into`], optionally reporting [`GetIntoState::NewerCommitted`] when
    /// `ctx.check_unsealed` is true and the probed key carries a committed head newer than
    /// `ctx.snap.start` (sealed or not by now), so autocommit writes can seal & renew lazily for
    /// exact read-your-writes semantics without penalizing disjoint inserts.
    #[inline]
    pub(crate) fn get_into_checked(
        &self,
        ctx: GetIntoCtx<'_>,
        d: &mut Descender,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<GetIntoState> {
        let GetIntoCtx {
            pool,
            clock,
            snap,
            check_unsealed,
        } = ctx;
        let out_start = out.len();
        let h0 = self.head_state.load(Ordering::Acquire);
        let clean_before = (h0 & HEAD_ANY_BIT) == 0;
        self.tree.read_cell(pool, d, key, |cell, optimistic| {
            out.truncate(out_start);
            match cell {
                Some(c) if !c.flags.versioned => {
                    if c.flags.removed {
                        Ok(Some((GetIntoState::Absent, false)))
                    } else {
                        out.extend_from_slice(c.value);
                        Ok(Some((GetIntoState::Found, false)))
                    }
                }
                Some(c) if c.inline_writer.is_some() => {
                    if let Some(w) = c.inline_writer {
                        if (w & TX) == 0 {
                            if w <= snap.start {
                                if c.flags.removed {
                                    return Ok(Some((GetIntoState::Absent, false)));
                                }
                                out.extend_from_slice(c.value);
                                return Ok(Some((GetIntoState::Found, false)));
                            }
                            // Committed past the snapshot, sealed or not by now: another thread
                            // may have sealed its epoch since the snapshot was taken.
                            if check_unsealed {
                                return Ok(Some((GetIntoState::NewerCommitted, false)));
                            }
                        } else {
                            let Some(writer) = clock.resolve_cell(w)? else {
                                if optimistic {
                                    return Ok(None);
                                }
                                return Err(unknown_writer(w));
                            };
                            match writer {
                                Writer::Open(id) if snap.own == Some(id) => {
                                    if c.flags.removed {
                                        return Ok(Some((GetIntoState::Absent, false)));
                                    }
                                    out.extend_from_slice(c.value);
                                    return Ok(Some((GetIntoState::Found, false)));
                                }
                                Writer::Committed(ts) if ts <= snap.start => {
                                    if c.flags.removed {
                                        return Ok(Some((GetIntoState::Absent, false)));
                                    }
                                    out.extend_from_slice(c.value);
                                    return Ok(Some((GetIntoState::Found, false)));
                                }
                                Writer::Committed(_) if check_unsealed => {
                                    return Ok(Some((GetIntoState::NewerCommitted, false)));
                                }
                                Writer::Open(_) | Writer::Committed(_) | Writer::Aborted => {}
                            }
                        }
                    }
                    if check_unsealed && self.graveyard_has_newer_delete(key, snap.start) {
                        return Ok(Some((GetIntoState::NewerCommitted, true)));
                    }
                    self.lookup_graveyard_into(key, snap.start, out).map(|r| {
                        Some((
                            if r {
                                GetIntoState::Found
                            } else {
                                GetIntoState::Absent
                            },
                            self.needs_graveyard(snap.start),
                        ))
                    })
                }
                Some(c)
                    if !c.flags.removed
                        && clean_before
                        && self.head_state.load(Ordering::Acquire) == h0 =>
                {
                    out.extend_from_slice(c.value);
                    Ok(Some((GetIntoState::Found, false)))
                }
                Some(c) if !c.flags.removed && !self.has_any_heads() => {
                    out.extend_from_slice(c.value);
                    Ok(Some((GetIntoState::Found, true)))
                }
                Some(c) => {
                    let shard = self.heads(key)?;
                    if !c.flags.removed && shard.len.load(Ordering::Acquire) == 0 {
                        out.extend_from_slice(c.value);
                        return Ok(Some((GetIntoState::Found, true)));
                    }
                    let heads = shard.read();
                    let Some(head) = heads.get(key) else {
                        if !c.flags.removed {
                            out.extend_from_slice(c.value);
                            return Ok(Some((GetIntoState::Found, true)));
                        }
                        if optimistic {
                            return Ok(None);
                        }
                        return Err(LimboError::InternalError(
                            "versioned storage: a versioned cell with no versions beside it".into(),
                        ));
                    };
                    if check_unsealed {
                        // Another writer's version, open or dropped, can sit above a commit newer
                        // than the snapshot: the one its undo record keeps, or a delete moved to
                        // the graveyard before it inserted the key again.
                        let newer = match clock.resolve_head(head)? {
                            Writer::Committed(ts) => ts > snap.start,
                            Writer::Open(id) if snap.own == Some(id) => false,
                            Writer::Open(_) | Writer::Aborted => {
                                self.undo_top_ts(head.undo_head)?
                                    .is_some_and(|ts| ts > snap.start)
                                    || self.graveyard_has_newer_delete(key, snap.start)
                            }
                        };
                        if newer {
                            return Ok(Some((GetIntoState::NewerCommitted, true)));
                        }
                    }
                    self.visible_into(clock, snap, key, Some(c), Some(head), out)
                        .map(|r| {
                            Some((
                                if r {
                                    GetIntoState::Found
                                } else {
                                    GetIntoState::Absent
                                },
                                true,
                            ))
                        })
                }
                None => {
                    if check_unsealed && self.graveyard_has_newer_delete(key, snap.start) {
                        return Ok(Some((GetIntoState::NewerCommitted, true)));
                    }
                    self.lookup_graveyard_into(key, snap.start, out).map(|r| {
                        Some((
                            if r {
                                GetIntoState::Found
                            } else {
                                GetIntoState::Absent
                            },
                            true,
                        ))
                    })
                }
            }
        })
    }

    /// `f` on each row from `from` on as `snap` sees it, in key order, while it returns true.
    ///
    /// Walks leaves one shared latch at a time via [`Tree::leaf_for`] / [`Tree::read_leaf`] and
    /// checks/merges `[low, high)` graveyard rows under each leaf's shared latch so concurrent
    /// tombstone evacuation in `collect` never drops a row visible to `snap`.
    fn rows_while(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        snap: &Snapshot,
        from: Option<&[u8]>,
        mut f: impl FnMut(&[u8], Vec<u8>) -> bool,
    ) -> Result<()> {
        let cmp = self.tree.compare();
        let mut before_first = |k: &[u8]| Ok(from.is_some_and(|lo| cmp(k, lo) == Order::Less));
        let mut before_next = |_: &[u8]| Ok(false);
        let (mut leaf, mut low) = self.tree.leaf_for(pool, d, &mut before_first)?;
        let mut moves = 0u64;
        let mut first = true;
        loop {
            let before: &mut dyn FnMut(&[u8]) -> Result<bool> = if first {
                &mut before_first
            } else {
                &mut before_next
            };
            first = false;
            let (keep_going, next_leaf, next_low) =
                self.tree.read_leaf(pool, leaf, low, before, |l| {
                    let count = page::count(l.page)?;
                    let high = page::high(l.page)?;
                    let right = page::right(l.page)?;
                    let slice = LeafSlice {
                        page: l.page,
                        cells: l.split..count,
                        low: l.low,
                        high,
                    };
                    let kept = self.leaf_rows_bounded(
                        clock,
                        snap,
                        slice,
                        |k| Ok(from.is_none_or(|lo| cmp(k, lo) != Order::Less)),
                        |key, value| Ok(f(key, value.to_vec())),
                    )?;
                    Ok((kept, right, high.map(<[u8]>::to_vec)))
                })?;
            if !keep_going {
                return Ok(());
            }
            let Some(next) = next_leaf else {
                return Ok(());
            };
            moves = moves.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            if moves > pool.allocated() {
                return Err(LimboError::Corrupt(format!(
                    "versioned storage: right links from page {leaf} that don't end"
                )));
            }
            leaf = next;
            low = next_low;
        }
    }

    /// Up to `most` rows from `from` on as `snap` sees them, in key order.
    pub fn scan(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        snap: &Snapshot,
        from: Option<&[u8]>,
        most: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        if most == 0 {
            return Ok(out);
        }
        self.rows_while(pool, d, clock, snap, from, |key, row| {
            out.push((key.to_vec(), row));
            out.len() < most
        })?;
        Ok(out)
    }

    /// The rows after `after` (from the least with none) as `snap` sees them, in key order, up to
    /// the first whose keys' and rows' bytes with the ones before reach `bytes`: at least one row
    /// unless none is left.
    pub fn page(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        snap: &Snapshot,
        after: Option<&[u8]>,
        bytes: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        let mut held = 0usize;
        self.rows_while(pool, d, clock, snap, after, |key, row| {
            if after == Some(key) {
                return true;
            }
            held = held.saturating_add(key.len()).saturating_add(row.len());
            out.push((key.to_vec(), row));
            held < bytes
        })?;
        Ok(out)
    }

    /// The row under `key` as `txn` sees it, the read kept for its commit's validation: a
    /// serializable read (decision 5). `get` with `txn`'s snapshot reads without keeping it.
    pub fn read(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        txn.check_budget(&clock.budget)?;
        let row = self.get(pool, d, clock, &txn.snapshot(), key)?;
        if txn.rules.validation == Some(Validation::Snapshot) {
            return Ok(row);
        }
        let size = size_of::<(u64, ReadKey)>().saturating_add(key.len());
        let tree = self.id;
        let cb = clock.budget.credit_budget();
        let mut payer = CreditPayer {
            lease: &mut txn.credit_lease,
            budget: cb,
        };
        txn.reads.keep(
            &mut payer,
            &mut txn.read_bytes,
            tree,
            size,
            Kept::Point(key),
        )?;
        Ok(row)
    }

    /// Up to `most` rows from `from` on as `txn` sees them, in key order, the span read kept for
    /// its commit's validation: up to the last row given when there are `most`, else to the end.
    pub fn read_range(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        from: Option<&[u8]>,
        most: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        txn.check_budget(&clock.budget)?;
        if most == 0 {
            return Ok(Vec::new());
        }
        let rows = self.scan(pool, d, clock, &txn.snapshot(), from, most)?;
        if txn.rules.validation == Some(Validation::Snapshot) {
            return Ok(rows);
        }
        let to = if rows.len() < most {
            None
        } else {
            rows.last().map(|(k, _)| k.as_slice())
        };
        let size =
            usize::try_from(span_bytes(from, to)).map_err(|_| LimboError::IntegerOverflow)?;
        let cb = clock.budget.credit_budget();
        let mut payer = CreditPayer {
            lease: &mut txn.credit_lease,
            budget: cb,
        };
        txn.reads.keep(
            &mut payer,
            &mut txn.read_bytes,
            self.id,
            size,
            Kept::Span { from, to },
        )?;
        Ok(rows)
    }

    /// `txn` takes the row under `key` (its leaf latched, `cell` its cell): refused if another
    /// transaction's change to it is open or committed after `txn`'s snapshot; the version `txn`
    /// replaces is appended into [`UndoSlabBank`] for the snapshots that see it. Returns a zero-copy
    /// Prunes ripe committed heads in `shard` when `heads` is about to rehash AND `low_watermark`
    /// has strictly advanced since the last prune on this shard, returning freed credit bytes.
    fn prune_ripe_heads_locked(
        &self,
        clock: &Clock,
        shard: &HeadShard,
        heads: &mut FxHashMap<ReadKey, Head>,
    ) -> u64 {
        if heads.len() < heads.capacity() || heads.capacity() == 0 {
            return 0;
        }
        let prev_lwm = shard.last_pruned_lwm.load(Ordering::Relaxed);
        if clock.visible.load(Ordering::Acquire) <= prev_lwm {
            return 0;
        }
        let lwm = clock.low_watermark();
        if lwm <= prev_lwm {
            return 0;
        }
        clock.advance_gc_floor(lwm);
        let mut pruned_bytes = 0u64;
        let before_len = heads.len();
        heads.retain(|k, h| {
            if !h.removed && h.undo_head.is_none() {
                if let Ok(Writer::Committed(ts)) = clock.resolve_head(h) {
                    if ts <= lwm {
                        pruned_bytes = pruned_bytes
                            .saturating_add(u64::try_from(head_entry_bytes(k.len())).unwrap_or(0));
                        return false;
                    }
                }
            }
            true
        });
        if heads.len() != before_len {
            shard.len.store(heads.len(), Ordering::Release);
        }
        shard.last_pruned_lwm.store(lwm, Ordering::Release);
        pruned_bytes
    }

    /// Single-lookup `take` for [`VTree::put_if_absent`]: inserts a brand-new uncommitted head
    /// (`removed = false`, zero undo slab allocation) iff `key` is absent from both `heads` and
    /// `graveyard`, eliminating redundant `contains_key` + `get_mut` + `insert` + `get_mut`
    /// probes under the leaf and shard write locks.
    fn take_if_absent(
        &self,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
        shard: &HeadShard,
        heads: &mut FxHashMap<ReadKey, Head>,
    ) -> Result<bool> {
        use std::collections::hash_map::Entry;
        txn.check_budget(&clock.budget)?;
        self.bind_budget(&clock.budget)?;
        let pruned_bytes = self.prune_ripe_heads_locked(clock, shard, heads);
        let entry = heads.entry(ReadKey::from_slice(key));
        let vacant = match entry {
            Entry::Occupied(_) => {
                if pruned_bytes > 0 {
                    txn.release_credit(pruned_bytes);
                }
                return Ok(false);
            }
            Entry::Vacant(v) => v,
        };
        if self.graveyard_has_newer_delete(key, txn.start) {
            if pruned_bytes > 0 {
                txn.release_credit(pruned_bytes);
            }
            return Ok(false);
        }
        if let Err(e) = clock.writes_to(txn, self.id) {
            if pruned_bytes > 0 {
                txn.release_credit(pruned_bytes);
            }
            return Err(e);
        }
        let head_bytes =
            u64::try_from(head_entry_bytes(key.len())).map_err(|_| LimboError::IntegerOverflow)?;
        if pruned_bytes >= head_bytes {
            let excess = pruned_bytes.saturating_sub(head_bytes);
            if excess > 0 {
                txn.release_credit(excess);
            }
        } else {
            let need = head_bytes.saturating_sub(pruned_bytes);
            let cb = clock.budget.credit_budget();
            let charge_res = if let Some(lease) = txn.credit_lease.as_mut() {
                lease.reserve("a row's version", need)
            } else {
                cb.take("a row's version", need)
            };
            if let Err(e) = charge_res {
                if pruned_bytes > 0 {
                    txn.release_credit(pruned_bytes);
                }
                return Err(e);
            }
        }
        txn.head_bytes_charged = txn.head_bytes_charged.saturating_add(head_bytes);
        let noted_key = match txn.prepare_changed_push(key) {
            Ok(k) => k,
            Err(e) => {
                txn.head_bytes_charged = txn.head_bytes_charged.saturating_sub(head_bytes);
                txn.release_credit(head_bytes);
                return Err(e);
            }
        };
        vacant.insert(Head {
            writer: AtomicU64::new(txn.id),
            undo_head: VersionHandle::NONE,
            older_len: 0,
            removed: false,
        });
        shard.len.store(heads.len(), Ordering::Release);
        self.mark_has_heads();
        shard.open_writers.fetch_add(1, Ordering::Release);
        txn.changed.push((self.id, noted_key));
        Ok(true)
    }

    /// Gives `txn` the row under `key` to change: its newest version becomes `txn`'s, its previous
    /// one pushed into the per-tree [`UndoSlabBank`]. Refused (`RowTaken`) if another open
    /// transaction holds it or a commit after `txn.start` changed it (FWW). Returns the row as
    /// `txn` saw it before: borrowed from the leaf, or owned when a dropped writer's version
    /// covers it there and its undo record keeps it.
    fn take<'c>(
        &self,
        clock: &Clock,
        txn: &mut Txn,
        row: (&[u8], Option<Cell<'c>>, Option<bool>),
        shard: &HeadShard,
        heads: &mut FxHashMap<ReadKey, Head>,
    ) -> Result<Option<Cow<'c, [u8]>>> {
        let (key, cell, next_removed) = row;
        txn.check_budget(&clock.budget)?;
        self.bind_budget(&clock.budget)?;
        let mut before: Option<Cow<'c, [u8]>> = cell
            .filter(|c| !c.flags.removed)
            .map(|c| Cow::Borrowed(c.value));
        clock.writes_to(txn, self.id)?;
        let lane_hint = txn.snap_slot;
        match heads.get_mut(key) {
            Some(head) => match clock.resolve_head(head)? {
                Writer::Open(id) if id == txn.id => {
                    if let Some(r) = next_removed {
                        head.removed = r;
                    }
                }
                Writer::Open(id) => {
                    clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                    return Err(txn.taken(Some(id)));
                }
                Writer::Committed(ts) if ts > txn.start => {
                    clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                    return Err(txn.taken(None));
                }
                Writer::Committed(ts) => {
                    let noted_key = txn.prepare_changed_push(key)?;
                    let (flags, payload): (u8, &[u8]) = match before.as_deref() {
                        Some(v) => (0, v),
                        None => (UNDO_FLAG_REMOVED, &[]),
                    };
                    let handle = match self.append_undo(
                        &clock.budget,
                        lane_hint,
                        ts,
                        head.undo_head,
                        flags,
                        payload,
                    ) {
                        Ok(h) => h,
                        Err(e) => {
                            txn.undo_prepared_changed_push(noted_key);
                            return Err(e);
                        }
                    };
                    head.undo_head = handle;
                    head.older_len = head.older_len.saturating_add(1);
                    head.set_writer(txn.id);
                    if let Some(r) = next_removed {
                        head.removed = r;
                    }
                    shard.open_writers.fetch_add(1, Ordering::Release);
                    txn.changed.push((self.id, noted_key));
                }
                // A transaction dropped without a pool left its version of a row that had none
                // before (`TxnStatusTable::abort_holding`): no snapshot ever saw it, so the row
                // is absent and the head is this transaction's.
                Writer::Aborted if head.undo_head.is_none() => {
                    if self.graveyard_has_newer_delete(key, txn.start) {
                        clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                        return Err(txn.taken(None));
                    }
                    let noted_key = txn.prepare_changed_push(key)?;
                    before = None;
                    head.set_writer(txn.id);
                    head.removed = next_removed.unwrap_or(true);
                    // The dropped writer's count in `open_writers` was never taken back: it is
                    // this transaction's now, taken back at its commit or abort.
                    txn.changed.push((self.id, noted_key));
                }
                // A transaction dropped without a pool left its version over a committed one: no
                // snapshot ever saw it, so the row is that committed version, which the head's
                // undo record keeps and this transaction's rollback puts back.
                Writer::Aborted => {
                    let (prior_ts, _, prior_value) = self.undo_top(head.undo_head)?;
                    if prior_ts > txn.start
                        || (prior_value.is_none()
                            && self.graveyard_has_newer_delete(key, txn.start))
                    {
                        clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                        return Err(txn.taken(None));
                    }
                    let noted_key = txn.prepare_changed_push(key)?;
                    head.set_writer(txn.id);
                    head.removed = next_removed.unwrap_or_else(|| prior_value.is_none());
                    before = prior_value.map(Cow::Owned);
                    // The dropped writer's count in `open_writers` was never taken back: it is
                    // this transaction's now, taken back at its commit or abort.
                    txn.changed.push((self.id, noted_key));
                }
            },
            None => {
                // Handle existing `INLINE_WRITER` cell (fresh insert stored inline on the leaf
                // with zero `HeadShard` entry): check FWW conflict, promote own open write without
                // duplicating `txn.changed`, or promote a committed inline insert with exact
                // `prior_undo_ts` (`0` if `ts <= lwm`, else `ts`) preserving older snapshots!
                let mut promoting_own_inline = false;
                let mut aborted_inline = false;
                let mut inline_prior_ts: Ts = 0;
                // Another writer's still-unstamped inline cell this head takes over: its
                // open-inline entry no longer names the row.
                let mut superseded_inline: Option<u64> = None;
                if let Some(w) = cell.and_then(|c| c.inline_writer) {
                    match clock.resolve(w)? {
                        Writer::Open(id) if id == txn.id => {
                            promoting_own_inline = true;
                        }
                        Writer::Open(id) => {
                            clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                            return Err(txn.taken(Some(id)));
                        }
                        Writer::Committed(ts) if ts > txn.start => {
                            clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                            return Err(txn.taken(None));
                        }
                        Writer::Committed(ts) => {
                            let lwm = clock.low_watermark();
                            clock.advance_gc_floor(lwm);
                            inline_prior_ts = if ts <= lwm { 0 } else { ts };
                            superseded_inline = if page::unstamped(w) { Some(w) } else { None };
                        }
                        // An insert a transaction dropped without a pool left in place
                        // (`TxnStatusTable::abort_holding`): no snapshot ever saw it, so the row
                        // is absent and its cell is overwritten.
                        Writer::Aborted => {
                            aborted_inline = true;
                            before = None;
                            superseded_inline = Some(w);
                        }
                    }
                }
                // FWW conflict against a committed delete already moved to GraveyardIndex.
                if !promoting_own_inline && self.graveyard_has_newer_delete(key, txn.start) {
                    clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                    return Err(txn.taken(None));
                }
                let pruned_bytes = self.prune_ripe_heads_locked(clock, shard, heads);
                let head_bytes = u64::try_from(head_entry_bytes(key.len()))
                    .map_err(|_| LimboError::IntegerOverflow)?;
                if pruned_bytes >= head_bytes {
                    let excess = pruned_bytes.saturating_sub(head_bytes);
                    if excess > 0 {
                        txn.release_credit(excess);
                    }
                } else {
                    let need = head_bytes.saturating_sub(pruned_bytes);
                    let cb = clock.budget.credit_budget();
                    let reserved = match txn.credit_lease.as_mut() {
                        Some(lease)
                            if before.is_none()
                                || promoting_own_inline
                                || lease.available() >= need =>
                        {
                            lease.reserve("a row's version", need)
                        }
                        _ => cb.take("a row's version", need),
                    };
                    if let Err(e) = reserved {
                        // The pruned heads' credit is the transaction's from the prune on; with
                        // the rest refused, none of it is held for the head never made.
                        if pruned_bytes > 0 {
                            txn.release_credit(pruned_bytes);
                        }
                        return Err(e);
                    }
                }
                // The head's bytes are charged to `txn` only once the head is in place below.
                let noted_key = if promoting_own_inline {
                    None
                } else {
                    match txn.prepare_changed_push(key) {
                        Ok(k) => Some(k),
                        Err(e) => {
                            txn.release_credit(head_bytes);
                            return Err(e);
                        }
                    }
                };
                // Brand-new key insert (`before.is_none()`) or promoting own open inline insert:
                // skip UndoSlabBank allocation (`undo_head = VersionHandle::NONE`, `older_len = 0`).
                let (undo_head, older_len) = if promoting_own_inline {
                    (VersionHandle::NONE, 0usize)
                } else {
                    match before.as_deref() {
                        Some(v) => match self.append_undo(
                            &clock.budget,
                            lane_hint,
                            inline_prior_ts,
                            VersionHandle::NONE,
                            0,
                            v,
                        ) {
                            Ok(h) => (h, 1usize),
                            Err(e) => {
                                if let Some(nk) = noted_key {
                                    txn.undo_prepared_changed_push(nk);
                                }
                                txn.release_credit(head_bytes);
                                return Err(e);
                            }
                        },
                        None => (VersionHandle::NONE, 0usize),
                    }
                };
                if promoting_own_inline {
                    if let Some(loc) = txn.remove_inline_write_for(self.id, key) {
                        self.remove_open_inline(
                            usize::try_from(loc.open_shard).unwrap_or(0),
                            txn.id,
                            key,
                        );
                    }
                }
                if let Some(w) = superseded_inline {
                    self.forget_open_inline(w, key);
                }
                let removed = next_removed
                    .unwrap_or_else(|| aborted_inline || cell.is_some_and(|c| c.flags.removed));
                heads.insert(
                    ReadKey::from_slice(key),
                    Head {
                        writer: AtomicU64::new(txn.id),
                        undo_head,
                        older_len,
                        removed,
                    },
                );
                txn.head_bytes_charged = txn.head_bytes_charged.saturating_add(head_bytes);
                shard.len.store(heads.len(), Ordering::Release);
                self.mark_has_heads();
                shard.open_writers.fetch_add(1, Ordering::Release);
                if let Some(nk) = noted_key {
                    txn.changed.push((self.id, nk));
                }
            }
        }
        Ok(before)
    }

    /// `txn` takes the row under `key` before its statement, which found it at `seen` (its
    /// snapshot's start), changes it, so that no other transaction changes it in between: refused as
    /// [`VTree::put`]'s is, but for a commit since `seen` that the transaction follows
    /// ([`Rules::follows`]), whose version the row then is, [`Locked::Moved`], to be judged again.
    /// 19's `table_tuple_lock` of the last version (`ExecUpdate`, REL_19_0
    /// src/backend/executor/nodeModifyTable.c:2661).
    pub fn lock(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
        seen: Ts,
    ) -> Result<Locked> {
        let _write_pin = self.enter_write_for(txn)?;
        txn.check_budget(&clock.budget)?;
        self.check_budget(&clock.budget)?;
        txn.reserve_lock(clock.budget.credit_budget())?;
        let mut take = |txn: &mut Txn| {
            self.tree.modify(pool, d, key, |cell| {
                let shard = self.heads(key)?;
                let mut heads = shard.write();
                // `prior`: the committed version a dropped transaction's covers in the leaf,
                // which the leaf takes back (`None` inside: that version is a delete).
                // `mine`: the row is already this transaction's, written or locked by it before.
                let (newest, cell, prior, mine) = match heads.get(key) {
                    Some(head) => match clock.resolve_head(head)? {
                        Writer::Committed(ts) => (ts, cell, None, false),
                        // A dropped transaction's version of a row that had none before: the
                        // row is as absent as if its cell were not there.
                        Writer::Aborted if head.undo_head.is_none() => (0, None, None, false),
                        Writer::Aborted => {
                            let (prior_ts, _, prior_value) = self.undo_top(head.undo_head)?;
                            (prior_ts, cell, Some(prior_value), false)
                        }
                        Writer::Open(id) => (0, cell, None, id == txn.id),
                    },
                    None => match cell.and_then(|c| c.inline_writer) {
                        Some(w) => match clock.resolve(w)? {
                            Writer::Committed(ts) => (ts, cell, None, false),
                            Writer::Open(id) => (0, cell, None, id == txn.id),
                            // An insert a transaction dropped without a pool left in place
                            // (`TxnStatusTable::abort_holding`): no snapshot ever saw it, so the
                            // row is as absent as if its cell were not there.
                            Writer::Aborted => (0, None, None, false),
                        },
                        None => (0, cell, None, false),
                    },
                };
                let Some(c) = cell else {
                    // If the row was deleted and moved to the graveyard after the statement saw it
                    // (`seen`: a follow may have moved `txn.start` past that delete), report
                    // `RowTaken(None)` so READ COMMITTED EPQ can follow or report `Gone`.
                    if let Some(entry) = self
                        .graveyard
                        .get()
                        .and_then(|gy| gy.lookup_as_of(key, seen))
                    {
                        if txn.rules.follows {
                            return Ok((Change::Keep, (entry.delete_ts, true, false)));
                        }
                        clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                        return Err(txn.taken(None));
                    }
                    return Err(LimboError::InternalError(
                        "versioned storage: a row locked that is in no leaf".into(),
                    ));
                };
                let (removed, promoted_val) = match prior {
                    Some(value) => (value.is_none(), value),
                    None => (
                        c.flags.removed,
                        c.flags.inline_writer.then(|| c.value.to_vec()),
                    ),
                };
                self.take(clock, txn, (key, cell, None), shard, &mut heads)?;
                let flags = Flags {
                    versioned: true,
                    removed,
                    inline_writer: false,
                };
                let change = match promoted_val {
                    Some(val) => Change::Put(Cow::Owned(val), flags),
                    None => Change::Mark(flags),
                };
                Ok((change, (newest, removed, !mine)))
            })
        };
        let taken = match take(txn) {
            Err(LimboError::RowTaken(None)) if txn.rules.follows => {
                clock.follow(txn)?;
                take(txn)
            }
            taken => taken,
        };
        let (newest, removed, took) = taken?;
        // Held or moved, the row taken is no change of the transaction's until it writes it:
        // its commit puts the row back unwritten, and a rollback to a later savepoint resets it.
        if took {
            txn.push_lock(self.id, key)?;
        }
        if newest <= seen {
            return Ok(Locked::Held);
        }
        Ok(Locked::Moved { removed })
    }

    /// Single-descent `NotExists + Put` through the exact same `Tree::modify` + MVCC pipeline:
    /// inserts `(key, value)` iff the key has no cell, no version head, and no newer graveyard
    /// delete, using bit-13 `INLINE_WRITER` directly on the leaf whenever `(key, value)` + 8B
    /// fits `MAX_CELL` (zero `HeadShard` lock, zero `Head` RSS!) and returning `Ok(true)` if
    /// written or `Ok(false)` (with zero mutations) so the caller falls back cleanly (`AC-NS.2.1`).
    pub(crate) fn put_if_absent(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
        value: &[u8],
    ) -> Result<bool> {
        let _write_pin = self.enter_write_for(txn)?;
        Tree::check_row(key, value)?;
        txn.check_budget(&clock.budget)?;
        self.check_budget(&clock.budget)?;
        self.bind_budget(&clock.budget)?;
        let fits_inline = page::fits_inline_writer(key, value)?;
        let op_len = redo::put_encoded_len(key.len(), value.len())?;
        let old_len = txn.redo.len();
        let old_op_count = txn.redo.op_count();
        let grew = {
            let cb = clock.budget.credit_budget();
            let mut payer = CreditPayer {
                lease: &mut txn.credit_lease,
                budget: cb,
            };
            txn.redo
                .prepare_grow(op_len, &mut payer, &mut txn.charged)?
        };
        let mut inline_added: Option<(usize, usize)> = None;
        let res = self.tree.modify_with_lwm(
            pool,
            d,
            key,
            || {
                let lwm = clock.low_watermark();
                clock.advance_gc_floor(lwm);
                Some(lwm)
            },
            |cell| {
                if cell.is_some() {
                    return Ok((Change::Keep, false));
                }
                if fits_inline {
                    if self.graveyard_has_newer_delete(key, txn.start)
                        || self.has_head_for_key(key)?
                    {
                        return Ok((Change::Keep, false));
                    }
                    clock.writes_to(txn, self.id)?;
                    let noted_key = txn.prepare_changed_push(key)?;
                    let changed_idx = txn.changed.len();
                    let open_shard = match self.record_open_inline(txn.id, key) {
                        Ok(s) => s,
                        Err(e) => {
                            txn.undo_prepared_changed_push(noted_key);
                            return Err(e);
                        }
                    };
                    if let Err(e) = txn.push_inline_write(InlineWriteLoc {
                        changed_idx,
                        open_shard: u32::try_from(open_shard).unwrap_or(0),
                        hint: InlineStampHint::default(),
                    }) {
                        self.remove_open_inline(open_shard, txn.id, key);
                        txn.undo_prepared_changed_push(noted_key);
                        return Err(e);
                    }
                    txn.changed.push((self.id, noted_key));
                    inline_added = Some((changed_idx, open_shard));
                    txn.redo.push_put_unchecked_cap(self.id, key, value)?;
                    txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
                    return Ok((Change::PutInline(Cow::Borrowed(value), txn.id), true));
                }
                let shard = self.heads(key)?;
                let mut heads = shard.write();
                if !self.take_if_absent(clock, txn, key, shard, &mut heads)? {
                    return Ok((Change::Keep, false));
                }
                drop(heads);
                txn.redo.push_put_unchecked_cap(self.id, key, value)?;
                txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
                let flags = Flags {
                    versioned: true,
                    removed: false,
                    inline_writer: false,
                };
                Ok((Change::Put(Cow::Borrowed(value), flags), true))
            },
        );
        match res {
            Ok((true, hint)) => {
                if let Some((changed_idx, _)) = inline_added {
                    if let Some(loc) = txn.inline_writes.last_mut() {
                        if loc.changed_idx == changed_idx {
                            loc.hint = hint;
                        }
                    }
                }
                Ok(true)
            }
            Ok((false, _)) => {
                if grew {
                    let cb = clock.budget.credit_budget();
                    let mut payer = CreditPayer {
                        lease: &mut txn.credit_lease,
                        budget: cb,
                    };
                    let _ = txn
                        .redo
                        .shrink_to_budgeted(old_len, &mut payer, &mut txn.charged);
                }
                Ok(false)
            }
            Err(e) => {
                if let Some((changed_idx, open_shard)) = inline_added {
                    self.remove_open_inline(open_shard, txn.id, key);
                    if txn
                        .inline_writes
                        .last()
                        .is_some_and(|loc| loc.changed_idx == changed_idx)
                    {
                        txn.inline_writes.pop();
                    }
                    if txn.changed.len() > changed_idx {
                        if let Some((_, nk)) = txn.changed.pop() {
                            txn.undo_prepared_changed_push(nk);
                        }
                    }
                    txn.redo.bytes.truncate(old_len);
                    txn.redo.op_count = old_op_count;
                }
                if grew {
                    let cb = clock.budget.credit_budget();
                    let mut payer = CreditPayer {
                        lease: &mut txn.credit_lease,
                        budget: cb,
                    };
                    let _ = txn
                        .redo
                        .shrink_to_budgeted(old_len, &mut payer, &mut txn.charged);
                }
                Err(e)
            }
        }
    }

    fn put_inner<R>(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        row: (&[u8], &[u8]),
        map_before: impl FnOnce(Option<&[u8]>) -> R,
    ) -> Result<R> {
        let _write_pin = self.enter_write_for(txn)?;
        let (key, value) = row;
        Tree::check_row(key, value)?;
        txn.check_budget(&clock.budget)?;
        self.check_budget(&clock.budget)?;
        self.bind_budget(&clock.budget)?;
        let fits_inline = page::fits_inline_writer(key, value)?;
        let op_len = redo::put_encoded_len(key.len(), value.len())?;
        let old_len = txn.redo.len();
        let old_op_count = txn.redo.op_count();
        let grew = {
            let cb = clock.budget.credit_budget();
            let mut payer = CreditPayer {
                lease: &mut txn.credit_lease,
                budget: cb,
            };
            txn.redo
                .prepare_grow(op_len, &mut payer, &mut txn.charged)?
        };
        let mut updated_own_inline = false;
        let res = self.tree.modify_with_lwm(
            pool,
            d,
            key,
            || {
                let lwm = clock.low_watermark();
                clock.advance_gc_floor(lwm);
                Some(lwm)
            },
            |cell| {
                // Same transaction updating its own open inline insert: keep inline with zero
                // `HeadShard` allocation whenever the updated value still fits inline.
                if fits_inline {
                    if let Some(c) = cell {
                        if c.inline_writer == Some(txn.id) {
                            let before =
                                map_before(if c.flags.removed { None } else { Some(c.value) });
                            updated_own_inline = true;
                            txn.redo.push_put_unchecked_cap(self.id, key, value)?;
                            txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
                            return Ok((Change::PutInline(Cow::Borrowed(value), txn.id), before));
                        }
                    }
                }
                let shard = self.heads(key)?;
                let mut heads = shard.write();
                let before = map_before(
                    self.take(clock, txn, (key, cell, Some(false)), shard, &mut heads)?
                        .as_deref(),
                );
                drop(heads);
                txn.redo.push_put_unchecked_cap(self.id, key, value)?;
                txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
                let flags = Flags {
                    versioned: true,
                    removed: false,
                    inline_writer: false,
                };
                Ok((Change::Put(Cow::Borrowed(value), flags), before))
            },
        );
        match res {
            Ok((out, hint)) => {
                if updated_own_inline {
                    txn.refresh_inline_hint(self.id, key, hint);
                } else {
                    txn.note_written(self.id, key);
                }
                Ok(out)
            }
            Err(e) => {
                if updated_own_inline {
                    txn.redo.bytes.truncate(old_len);
                    txn.redo.op_count = old_op_count;
                }
                if grew {
                    let cb = clock.budget.credit_budget();
                    let mut payer = CreditPayer {
                        lease: &mut txn.credit_lease,
                        budget: cb,
                    };
                    let _ = txn
                        .redo
                        .shrink_to_budgeted(old_len, &mut payer, &mut txn.charged);
                }
                Err(e)
            }
        }
    }

    /// Inserts a strictly ascending slice of fresh non-overflow `(key, value)` rows into a
    /// byte-order tree using leaf-batched writes (1 descent, 1 leaf latch, and 1 seqlock publish
    /// per leaf, 1 batched credit reservation for all version heads, and 1 `txn.redo` reserve).
    ///
    /// Stops cleanly at the first visibly existing key (`BatchInsertOutcome::ConflictAt`) so the
    /// caller preserves exact SQLite constraint error precedence, and falls back transparently to
    /// [`VTree::put_inner`] on boundary rows requiring a leaf split, compaction, or tombstone
    /// overwrite.
    pub fn put_sorted_fresh_batch(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        rows: &[(&[u8], &[u8])],
    ) -> Result<BatchInsertOutcome> {
        if rows.is_empty() {
            return Ok(BatchInsertOutcome::AllInserted);
        }
        let _write_pin = self.enter_write_for(txn)?;
        txn.check_budget(&clock.budget)?;
        self.check_budget(&clock.budget)?;
        self.bind_budget(&clock.budget)?;
        clock.writes_to(txn, self.id)?;

        let mut total_redo_len = 0usize;
        let mut total_head_bytes = 0u64;
        let mut all_fit_inline = true;
        for &(key, value) in rows {
            Tree::check_row(key, value)?;
            if all_fit_inline && !page::fits_inline_writer(key, value)? {
                all_fit_inline = false;
            }
            let op_len = redo::put_encoded_len(key.len(), value.len())?;
            total_redo_len = total_redo_len
                .checked_add(op_len)
                .ok_or(LimboError::TooBig)?;
            let hb = u64::try_from(head_entry_bytes(key.len()))
                .map_err(|_| LimboError::IntegerOverflow)?;
            total_head_bytes = total_head_bytes
                .checked_add(hb)
                .ok_or(LimboError::IntegerOverflow)?;
        }

        // Pre-reserve redo buffer (and head credit only when falling back to HeadShard).
        let old_redo_len = txn.redo.len();
        let redo_grew = {
            let cb = clock.budget.credit_budget();
            let mut payer = CreditPayer {
                lease: &mut txn.credit_lease,
                budget: cb,
            };
            txn.redo
                .prepare_grow(total_redo_len, &mut payer, &mut txn.charged)?
        };
        struct HeadCreditPool<'a> {
            budget: &'a Budget,
            remaining: u64,
        }
        impl Drop for HeadCreditPool<'_> {
            fn drop(&mut self) {
                if self.remaining > 0 {
                    self.budget.credit_budget().give(self.remaining);
                }
            }
        }
        let reserved_head_bytes = if all_fit_inline { 0 } else { total_head_bytes };
        if reserved_head_bytes > 0 {
            if let Err(e) = clock
                .budget
                .credit_budget()
                .take("a row's version", reserved_head_bytes)
            {
                if redo_grew {
                    let cb = clock.budget.credit_budget();
                    let mut payer = CreditPayer {
                        lease: &mut txn.credit_lease,
                        budget: cb,
                    };
                    let _ = txn
                        .redo
                        .shrink_to_budgeted(old_redo_len, &mut payer, &mut txn.charged);
                }
                return Err(e);
            }
        }
        let mut head_pool = HeadCreditPool {
            budget: &clock.budget,
            remaining: reserved_head_bytes,
        };

        let flags = if all_fit_inline {
            Flags::inline_live()
        } else {
            Flags {
                versioned: true,
                removed: false,
                inline_writer: false,
            }
        };
        let batch_inline_writer = if all_fit_inline { Some(txn.id) } else { None };
        let mut pos = 0usize;
        let mut exists_scratch = Vec::new();
        while pos < rows.len() {
            let tail = rows.get(pos..).unwrap_or(&[]);
            let outcome = self.tree.insert_sorted_fresh_leaf_batch(
                pool,
                d,
                tail,
                flags,
                batch_inline_writer,
                |rel_idx, leaf_page| {
                    let Some(&(key, value)) = tail.get(rel_idx) else {
                        return Ok(false);
                    };
                    if self.graveyard_has_newer_delete(key, txn.start) {
                        clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                        return Err(txn.taken(None));
                    }
                    if all_fit_inline {
                        if self.has_head_for_key(key)? {
                            return Ok(false);
                        }
                        let noted_key = txn.prepare_changed_push(key)?;
                        let changed_idx = txn.changed.len();
                        let open_shard = match self.record_open_inline(txn.id, key) {
                            Ok(s) => s,
                            Err(e) => {
                                txn.undo_prepared_changed_push(noted_key);
                                return Err(e);
                            }
                        };
                        if let Err(e) = txn.push_inline_write(InlineWriteLoc {
                            changed_idx,
                            open_shard: u32::try_from(open_shard).unwrap_or(0),
                            hint: InlineStampHint {
                                leaf: leaf_page,
                                ..InlineStampHint::default()
                            },
                        }) {
                            self.remove_open_inline(open_shard, txn.id, key);
                            txn.undo_prepared_changed_push(noted_key);
                            return Err(e);
                        }
                        txn.changed.push((self.id, noted_key));
                        txn.note_fww_subsumed();
                        txn.redo.push_put_unchecked_cap(self.id, key, value)?;
                        txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
                        return Ok(true);
                    }
                    let hb = u64::try_from(head_entry_bytes(key.len()))
                        .map_err(|_| LimboError::IntegerOverflow)?;
                    if head_pool.remaining < hb {
                        return Ok(false);
                    }
                    let noted_key = txn.prepare_changed_push(key)?;
                    let shard = self.heads(key)?;
                    let (inserted_head, pruned_bytes) = {
                        let mut heads = shard.write();
                        if heads.contains_key(key) {
                            (false, 0u64)
                        } else {
                            let mut pruned = 0u64;
                            if heads.len() >= heads.capacity() && heads.capacity() > 0 {
                                let lwm = clock.low_watermark();
                                clock.advance_gc_floor(lwm);
                                heads.retain(|k, h| {
                                    if !h.removed && h.undo_head.is_none() {
                                        if let Ok(Writer::Committed(ts)) = clock.resolve_head(h) {
                                            if ts <= lwm {
                                                pruned = pruned.saturating_add(
                                                    u64::try_from(head_entry_bytes(k.len()))
                                                        .unwrap_or(0),
                                                );
                                                return false;
                                            }
                                        }
                                    }
                                    true
                                });
                            }
                            heads.insert(
                                ReadKey::from_slice(key),
                                Head {
                                    writer: AtomicU64::new(txn.id),
                                    undo_head: VersionHandle::NONE,
                                    older_len: 0,
                                    removed: false,
                                },
                            );
                            shard.len.store(heads.len(), Ordering::Release);
                            self.mark_has_heads();
                            shard.open_writers.fetch_add(1, Ordering::Release);
                            (true, pruned)
                        }
                    };
                    if pruned_bytes > 0 {
                        head_pool.remaining = head_pool.remaining.saturating_add(pruned_bytes);
                    }
                    if !inserted_head {
                        txn.undo_prepared_changed_push(noted_key);
                        return Ok(false);
                    }
                    head_pool.remaining = head_pool.remaining.saturating_sub(hb);
                    txn.changed.push((self.id, noted_key));
                    txn.note_fww_subsumed();
                    txn.redo.push_put_unchecked_cap(self.id, key, value)?;
                    txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
                    Ok(true)
                },
            )?;
            match outcome {
                LeafBatchOutcome::Inserted { count: n, .. } if n > 0 => {
                    pos = pos.checked_add(n).ok_or(LimboError::IntegerOverflow)?;
                }
                LeafBatchOutcome::Inserted { .. } | LeafBatchOutcome::NeedsSplitFirst => {
                    let Some(&(key, value)) = rows.get(pos) else {
                        break;
                    };
                    self.put_inner(pool, d, clock, txn, (key, value), |_| ())?;
                    txn.note_fww_subsumed();
                    pos = pos.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                }
                LeafBatchOutcome::ExistingFirst => {
                    let Some(&(key, value)) = rows.get(pos) else {
                        break;
                    };
                    exists_scratch.clear();
                    let visible =
                        self.get_into(pool, d, clock, &txn.newest(), key, &mut exists_scratch)?;
                    if visible {
                        drop(head_pool);
                        return Ok(BatchInsertOutcome::ConflictAt { pos, inserted: pos });
                    }
                    self.put_inner(pool, d, clock, txn, (key, value), |_| ())?;
                    txn.note_fww_subsumed();
                    pos = pos.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                }
            }
        }
        drop(head_pool);
        Ok(BatchInsertOutcome::AllInserted)
    }

    /// `txn` puts `value` under `key`: the row it saw there before, if any.
    pub fn put(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
        value: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        self.put_inner(pool, d, clock, txn, (key, value), |b| b.map(<[u8]>::to_vec))
    }

    /// `txn` puts `value` under `key` without cloning the prior row value (zero heap allocations
    /// on steady-state in-place updates).
    pub fn set(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
        value: &[u8],
    ) -> Result<()> {
        self.put_inner(pool, d, clock, txn, (key, value), |_| ())
    }

    fn remove_inner<R>(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
        map_before: impl FnOnce(Option<&[u8]>) -> R,
    ) -> Result<R> {
        let _write_pin = self.enter_write_for(txn)?;
        txn.check_budget(&clock.budget)?;
        self.check_budget(&clock.budget)?;
        let op_len = redo::remove_encoded_len(key.len())?;
        self.tree.modify(pool, d, key, |cell| {
            let shard = self.heads(key)?;
            let mut heads = shard.write();
            let seen = self.is_visible(clock, &txn.newest(), key, cell, heads.get(key))?;
            if !seen {
                // Nothing to remove, unless the cell (inline or head) or graveyard holds another's
                // newer change.
                if let Some(head) = heads.get(key) {
                    match clock.resolve_head(head)? {
                        Writer::Open(id) if id != txn.id => {
                            clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                            return Err(txn.taken(Some(id)));
                        }
                        Writer::Committed(ts) if ts > txn.start => {
                            clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                            return Err(txn.taken(None));
                        }
                        // A dropped transaction's version over a commit newer than the snapshot:
                        // the row is that commit, which its undo record keeps.
                        Writer::Aborted
                            if self
                                .undo_top_ts(head.undo_head)?
                                .is_some_and(|ts| ts > txn.start) =>
                        {
                            clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                            return Err(txn.taken(None));
                        }
                        Writer::Open(_) | Writer::Committed(_) | Writer::Aborted => {}
                    }
                } else if let Some(w) = cell.and_then(|c| c.inline_writer) {
                    match clock.resolve(w)? {
                        Writer::Open(id) if id != txn.id => {
                            clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                            return Err(txn.taken(Some(id)));
                        }
                        Writer::Committed(ts) if ts > txn.start => {
                            clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                            return Err(txn.taken(None));
                        }
                        Writer::Open(_) | Writer::Committed(_) | Writer::Aborted => {}
                    }
                }
                if self.graveyard_has_newer_delete(key, txn.start) {
                    clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                    return Err(txn.taken(None));
                }
                return Ok((Change::Keep, map_before(None)));
            }
            if cell.is_none() && self.graveyard_has_newer_delete(key, txn.start) {
                clock.observe_hot_key_conflict(self.id, key, txn.started_at);
                return Err(txn.taken(None));
            }
            self.bind_budget(&clock.budget)?;
            let old_len = txn.redo.len();
            let grew = {
                let cb = clock.budget.credit_budget();
                let mut payer = CreditPayer {
                    lease: &mut txn.credit_lease,
                    budget: cb,
                };
                txn.redo
                    .prepare_grow(op_len, &mut payer, &mut txn.charged)?
            };
            let was_inline = cell.is_some_and(|c| c.flags.inline_writer);
            let before = match self.take(clock, txn, (key, cell, Some(true)), shard, &mut heads) {
                Ok(before) => map_before(before.as_deref()),
                Err(e) => {
                    if grew {
                        let cb = clock.budget.credit_budget();
                        let mut payer = CreditPayer {
                            lease: &mut txn.credit_lease,
                            budget: cb,
                        };
                        txn.redo
                            .shrink_to_budgeted(old_len, &mut payer, &mut txn.charged)?;
                    }
                    return Err(e);
                }
            };
            txn.redo.push_remove_unchecked_cap(self.id, key)?;
            txn.note_written(self.id, key);
            txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
            let flags = Flags {
                versioned: true,
                removed: true,
                inline_writer: false,
            };
            let change = if was_inline {
                Change::Put(Cow::Borrowed(&[]), flags)
            } else {
                Change::Mark(flags)
            };
            Ok((change, before))
        })
    }

    /// `txn` removes the row under `key`: the row it saw there, if any (none: nothing removed).
    pub fn remove(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        self.remove_inner(pool, d, clock, txn, key, |b| b.map(<[u8]>::to_vec))
    }

    /// `txn` removes the row under `key` without cloning the prior row value, returning `true` if
    /// a visible row was deleted.
    pub fn delete(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &mut Txn,
        key: &[u8],
    ) -> Result<bool> {
        self.remove_inner(pool, d, clock, txn, key, |b| b.is_some())
    }

    /// `op` made directly, with no versions: recovery's corrections and replay (decision 8).
    pub fn apply_plain(&self, pool: &Pool, d: &mut Descender, op: &Op) -> Result<()> {
        match op {
            Op::Put { key, value, .. } => {
                Tree::check_row(key, value)?;
                self.tree.modify(pool, d, key, |_| {
                    Ok((
                        Change::Put(Cow::Borrowed(value.as_slice()), Flags::default()),
                        (),
                    ))
                })
            }
            Op::Remove { key, .. } => self.tree.modify(pool, d, key, |_| Ok((Change::Remove, ()))),
            // The row holds its column as of the checkpoint ([`Versioned::corrections`]) plus
            // every delta replayed before this one: none is applied twice or missed.
            Op::EscrowAdd {
                key,
                col_idx,
                delta,
                ..
            } => self.tree.modify(pool, d, key, |cell| {
                let row = cell.filter(|c| !c.flags.removed).ok_or_else(|| {
                    LimboError::Corrupt(format!(
                        "versioned storage: an escrow delta of tree {} names no row",
                        self.id
                    ))
                })?;
                // Registration admits only rows held whole in their cell, with room for every
                // escrow column at full width (`Database::register_escrow_column`): a chunked row,
                // or one a delta grows to the overflow sentinel's length, was never escrowed.
                if overflow::continues(key, row.value) {
                    return Err(LimboError::Corrupt(format!(
                        "versioned storage: an escrow delta of tree {} names a chunked row",
                        self.id
                    )));
                }
                let patched = escrow_bamboo::patch_record_int_column(row.value, *col_idx, |v| {
                    v.checked_add(*delta).ok_or_else(|| {
                        LimboError::Corrupt(
                            "versioned storage: a replayed escrow delta overflows its column"
                                .into(),
                        )
                    })
                })?;
                if !overflow::inline_len(key).is_some_and(|limit| patched.len() < limit) {
                    return Err(LimboError::Corrupt(format!(
                        "versioned storage: an escrow delta of tree {} grows its row past its cell",
                        self.id
                    )));
                }
                Tree::check_row(key, &patched)?;
                Ok((Change::Put(Cow::Owned(patched), Flags::default()), ()))
            }),
            Op::Made { .. }
            | Op::Dropped { .. }
            | Op::Ordered { .. }
            | Op::Header(_)
            | Op::EpochSeal { .. } => Err(LimboError::InternalError(
                "versioned storage: a tree DDL or header record replayed as a row change".into(),
            )),
        }
    }

    /// The rows whose cell isn't their version as of `ts` (a change of a transaction still open,
    /// committed after `ts`, or deleted into the graveyard after `ts`), each with that version: a
    /// checkpoint's list (decision 7). Asked while no page can change.
    fn corrections(&self, pool: &Pool, clock: &Clock, ts: Ts, out: &mut Vec<Op>) -> Result<()> {
        let mut covered: FxHashSet<Vec<u8>> = FxHashSet::default();
        let has_gy = self.needs_graveyard(ts);
        let at_head = ts >= clock.published();
        let track_covered = has_gy || (!at_head && self.has_inline_writes());
        for shard in &self.heads {
            if !has_gy && at_head && shard.open_writers.load(Ordering::Acquire) == 0 {
                continue;
            }
            let heads = shard.read();
            for (key, head) in heads.iter() {
                if track_covered {
                    covered.insert(key.to_vec());
                }
                if matches!(clock.resolve_head(head)?, Writer::Committed(w) if w <= ts) {
                    continue;
                }
                let then = if head.undo_head.is_some() {
                    if let Some(undo) = self.undo.get() {
                        let bank = undo.bank.read();
                        match bank.resolve_as_of(head.undo_head, ts)? {
                            Some(delta) => {
                                if delta.is_removed() {
                                    None
                                } else {
                                    Some(delta.payload.to_vec()?)
                                }
                            }
                            None => self.lookup_graveyard_as_of(key, ts)?,
                        }
                    } else {
                        self.lookup_graveyard_as_of(key, ts)?
                    }
                } else {
                    self.lookup_graveyard_as_of(key, ts)?
                };
                out.push(match then {
                    Some(value) => Op::Put {
                        tree: self.id,
                        key: key.to_vec(),
                        value,
                    },
                    None => Op::Remove {
                        tree: self.id,
                        key: key.to_vec(),
                    },
                });
            }
        }
        let mut unstamped_d: Option<Descender> = None;
        for shard in &self.open_inline {
            if shard.count.load(Ordering::Acquire) == 0 {
                continue;
            }
            let entries = shard.entries.lock();
            for entry in entries.iter() {
                // A cell no longer naming this entry's writer (stamped, promoted to a version head,
                // or taken over by a later writer once this one aborted or committed) is not this
                // entry's row: the heads above or the scan below correct it.
                let d = unstamped_d.get_or_insert_with(Descender::new);
                let owned = self
                    .tree
                    .read_cell(pool, d, entry.key.as_slice(), |cell, _| {
                        let owned = cell.and_then(|c| {
                            (c.inline_writer == Some(entry.txn_id)).then(|| c.value.to_vec())
                        });
                        Ok(Some((owned, false)))
                    })?;
                let Some(value) = owned else {
                    continue;
                };
                if track_covered {
                    covered.insert(entry.key.to_vec());
                }
                if matches!(clock.resolve(entry.txn_id)?, Writer::Committed(w) if w <= ts) {
                    // Committed by `ts` but not yet stamped (a stamp cut short): the page goes to
                    // disk naming the writer, which recovery cannot resolve, so the list carries
                    // the row as committed.
                    out.push(Op::Put {
                        tree: self.id,
                        key: entry.key.to_vec(),
                        value,
                    });
                    continue;
                }
                let then = self.lookup_graveyard_as_of(entry.key.as_slice(), ts)?;
                out.push(match then {
                    Some(value) => Op::Put {
                        tree: self.id,
                        key: entry.key.to_vec(),
                        value,
                    },
                    None => Op::Remove {
                        tree: self.id,
                        key: entry.key.to_vec(),
                    },
                });
            }
        }
        if !at_head && self.has_inline_writes() {
            let mut d = Descender::new();
            self.tree.scan_with(pool, &mut d, None, |key, cell| {
                if let Some(w) = cell.inline_writer {
                    if !covered.contains(key)
                        && !matches!(clock.resolve(w)?, Writer::Committed(cts) if cts <= ts)
                    {
                        if has_gy {
                            covered.insert(key.to_vec());
                        }
                        let then = self.lookup_graveyard_as_of(key, ts)?;
                        out.push(match then {
                            Some(value) => Op::Put {
                                tree: self.id,
                                key: key.to_vec(),
                                value,
                            },
                            None => Op::Remove {
                                tree: self.id,
                                key: key.to_vec(),
                            },
                        });
                    }
                }
                Ok(true)
            })?;
        }
        if has_gy {
            if let Some(gy) = self.graveyard.get() {
                gy.visit_as_of(.., ts, |key, entry| {
                    if covered.contains(key) {
                        return Ok(());
                    }
                    if let Some(value) = self.resolve_undo_as_of(entry.prev_handle, ts)? {
                        out.push(Op::Put {
                            tree: self.id,
                            key: key.to_vec(),
                            value,
                        });
                    }
                    Ok(())
                })?;
            }
        }
        Ok(())
    }

    /// The tree's root page.
    pub fn root(&self) -> u64 {
        self.tree.root()
    }

    /// The B-link tree under the versions: a cursor walks its leaves ([`super::cursor`]).
    pub(super) fn tree(&self) -> &Tree {
        &self.tree
    }

    /// `f` on each of cells in `slice` (a page under its shared latch) whose row `snap` sees, in
    /// key order, while `f` returns `Ok(true)`. When `needs_graveyard(snap.start)` is true, merges
    /// graveyard tombstones in `[slice.low, slice.high)` satisfying `include_graveyard` in
    /// comparator order. Returns `Ok(false)` if `f` requested early stop.
    pub(super) fn leaf_rows_bounded(
        &self,
        clock: &Clock,
        snap: &Snapshot,
        slice: LeafSlice<'_>,
        mut include_graveyard: impl FnMut(&[u8]) -> Result<bool>,
        mut f: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<bool> {
        if !self.needs_graveyard(snap.start) {
            let has_any_heads = self.has_any_heads();
            for i in slice.cells {
                let key = page::key(slice.page, i)?;
                let (flags, inline_writer, value) = page::leaf_cell(slice.page, i)?;
                let cell = Cell {
                    flags,
                    inline_writer,
                    value,
                };
                if let Some(w) = cell.inline_writer {
                    if self.inline_writer_seen(clock, snap, w)?
                        && !cell.flags.removed
                        && !f(key, cell.value)?
                    {
                        return Ok(false);
                    }
                } else if cell.flags.versioned && (cell.flags.removed || has_any_heads) {
                    let shard = self.heads(key)?;
                    if !cell.flags.removed && shard.len.load(Ordering::Acquire) == 0 {
                        if !f(key, cell.value)? {
                            return Ok(false);
                        }
                    } else {
                        let heads = shard.read();
                        if let Some(row) =
                            self.visible_cow(clock, snap, key, cell, heads.get(key))?
                        {
                            if !f(key, &row)? {
                                return Ok(false);
                            }
                        }
                    }
                } else if !cell.flags.removed && !f(key, cell.value)? {
                    return Ok(false);
                }
            }
            return Ok(true);
        }

        let cmp = self.tree.compare();
        let gy_rows = self.collect_graveyard_rows(snap.start, |k| {
            let in_bounds = slice.low.is_none_or(|l| cmp(k, l) != Order::Less)
                && slice.high.is_none_or(|h| cmp(k, h) == Order::Less);
            if !in_bounds {
                return Ok(false);
            }
            include_graveyard(k)
        })?;
        let mut gy_iter = gy_rows.into_iter().peekable();

        for i in slice.cells {
            let key = page::key(slice.page, i)?;
            while let Some((gk, _)) = gy_iter.peek() {
                match cmp(gk, key) {
                    Order::Less => {
                        if let Some((gk, gv)) = gy_iter.next() {
                            if !f(&gk, &gv)? {
                                return Ok(false);
                            }
                        }
                    }
                    Order::Equal => {
                        let _ = gy_iter.next();
                        break;
                    }
                    Order::Greater => break,
                }
            }
            let (flags, inline_writer, value) = page::leaf_cell(slice.page, i)?;
            let cell = Cell {
                flags,
                inline_writer,
                value,
            };
            if cell.inline_writer.is_some() {
                if let Some(row) = self.visible_cow(clock, snap, key, cell, None)? {
                    if !f(key, &row)? {
                        return Ok(false);
                    }
                }
            } else if cell.flags.versioned {
                let heads = self.heads(key)?.read();
                if let Some(row) = self.visible_cow(clock, snap, key, cell, heads.get(key))? {
                    if !f(key, &row)? {
                        return Ok(false);
                    }
                }
            } else if !cell.flags.removed && !f(key, cell.value)? {
                return Ok(false);
            }
        }
        for (gk, gv) in gy_iter {
            if !f(&gk, &gv)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Puts `value` (none: removed) back in place as `txn`'s version of the row under `key`, which
    /// it holds: a rollback to a savepoint after which it changed the row again. With none given, the
    /// version it locked ([`VTree::lock`]) and had not changed. Returns where the reset left the
    /// row's inline cell when the row is `txn`'s own inline insert (a rewrite that no longer fits
    /// in place moves the cell), for the caller to refresh the insert's stamp hint.
    fn reset_own(
        &self,
        pool: &Pool,
        d: &mut Descender,
        txn: &Txn,
        key: &[u8],
        value: Option<Option<&[u8]>>,
    ) -> Result<Option<InlineStampHint>> {
        if let Some(Some(v)) = value {
            Tree::check_row(key, v)?;
        }
        // The head's `removed` follows the leaf only once the leaf has taken the change.
        let ((removed, was_inline), hint) = self.tree.modify_with_lwm(
            pool,
            d,
            key,
            || None,
            |cell| {
                if cell.is_some_and(|c| c.inline_writer == Some(txn.id)) {
                    let Some(Some(v)) = value else {
                        return Err(LimboError::InternalError(
                            "versioned storage: inline savepoint reset expects a prior value"
                                .into(),
                        ));
                    };
                    if !page::fits_inline_writer(key, v)? {
                        return Err(LimboError::InternalError(
                            "versioned storage: inline savepoint value exceeds inline cell limit"
                                .into(),
                        ));
                    }
                    return Ok((Change::PutInline(Cow::Borrowed(v), txn.id), (false, true)));
                }
                let heads = self.heads(key)?.read();
                let Some(head) = heads.get(key).filter(|h| h.writer_id() == txn.id) else {
                    return Err(LimboError::InternalError(
                        "versioned storage: a savepoint's row its transaction doesn't hold".into(),
                    ));
                };
                let value: Option<Cow<'_, [u8]>> = match value {
                    Some(value) => value.map(Cow::Borrowed),
                    None => self.resolve_undo_top_value(head.undo_head)?.map(Cow::Owned),
                };
                let removed = value.is_none();
                let change = match (value, cell) {
                    (Some(v), _) => Change::Put(
                        v,
                        Flags {
                            versioned: true,
                            removed: false,
                            inline_writer: false,
                        },
                    ),
                    (None, Some(_)) => Change::Mark(Flags {
                        versioned: true,
                        removed: true,
                        inline_writer: false,
                    }),
                    (None, None) => Change::Keep,
                };
                Ok((change, (removed, false)))
            },
        )?;
        if was_inline {
            return Ok(Some(hint));
        }
        let mut heads = self.heads(key)?.write();
        if let Some(head) = heads.get_mut(key).filter(|h| h.writer_id() == txn.id) {
            head.removed = removed;
        }
        Ok(None)
    }

    /// Removes an uncommitted bit-13 `INLINE_WRITER` fresh insert owned by `txn` during abort or
    /// savepoint rollback (zero `HeadShard` lock).
    fn restore_inline(
        &self,
        pool: &Pool,
        d: &mut Descender,
        txn: &Txn,
        key: &[u8],
        leaf_page: u64,
        open_shard: usize,
    ) -> Result<()> {
        self.tree
            .remove_inline_writer(pool, d, leaf_page, key, txn.id)?;
        self.remove_open_inline(open_shard, txn.id, key);
        Ok(())
    }

    /// Puts back the version `txn` replaced under `key` (its rollback).
    fn restore(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        txn: &Txn,
        key: &[u8],
    ) -> Result<()> {
        txn.check_budget(&clock.budget)?;
        self.check_budget(&clock.budget)?;
        self.put_back(pool, d, clock, key, |h| h.writer_id() == txn.id)
            .map(|_| ())
    }

    /// Puts back the version under `key` that the head `owned` picks replaced: the leaf takes
    /// it, the head names it, and the writer's count in `open_writers` is taken back. Whether
    /// it was put back.
    fn put_back(
        &self,
        pool: &Pool,
        d: &mut Descender,
        clock: &Clock,
        key: &[u8],
        owned: impl Fn(&Head) -> bool,
    ) -> Result<bool> {
        // The leaf takes the prior version first and the head follows only once it has: a leaf
        // change refused (a split without a page) leaves the head naming its writer, its undo
        // record in place, so readers still find the prior version and nothing is released.
        let undone = self.tree.modify(pool, d, key, |cell| {
            let heads = self.heads(key)?.read();
            let Some(head) = heads.get(key).filter(|h| owned(h)) else {
                return Ok((Change::Keep, false));
            };
            if head.undo_head.is_none() {
                // Brand-new key inserted by `txn` with no prior version: remove head and leaf cell.
                let change = match cell {
                    Some(_) => Change::Remove,
                    None => Change::Keep,
                };
                return Ok((change, true));
            }
            let (prior_ts, prior_prev, prior_value) = self.undo_top(head.undo_head)?;
            let change = if prior_prev.is_none() && prior_ts == 0 {
                // No snapshot needs anything older: the row is as it was before any.
                match (prior_value, cell) {
                    (Some(v), _) => Change::Put(Cow::Owned(v), Flags::default()),
                    (None, Some(_)) => Change::Remove,
                    (None, None) => Change::Keep,
                }
            } else {
                match prior_value {
                    Some(v) => Change::Put(
                        Cow::Owned(v),
                        Flags {
                            versioned: true,
                            removed: false,
                            inline_writer: false,
                        },
                    ),
                    None => Change::Mark(Flags {
                        versioned: true,
                        removed: true,
                        inline_writer: false,
                    }),
                }
            };
            Ok((change, true))
        })?;
        if !undone {
            return Ok(false);
        }
        let mut detached = DetachedCharges::new(&clock.budget);
        let res = (|| -> Result<bool> {
            let shard = self.heads(key)?;
            let mut heads = shard.write();
            let Some(head) = heads.get_mut(key).filter(|h| owned(h)) else {
                return Ok(false);
            };
            let forget = if head.undo_head.is_none() {
                true
            } else {
                let popped_undo = head.undo_head;
                let (prior_ts, prior_prev, prior_value) = self.undo_top(popped_undo)?;
                head.set_writer(prior_ts);
                head.undo_head = prior_prev;
                head.older_len = head.older_len.saturating_sub(1);
                head.removed = prior_value.is_none();
                detached.undo = self.undo.get();
                detached.undo_handle = Some(popped_undo);
                head.undo_head.is_none() && prior_ts == 0
            };
            if forget {
                if let Some((removed_key, removed_head)) = heads.remove_entry(key) {
                    shard.len.store(heads.len(), Ordering::Release);
                    detached.bytes = detached.bytes.saturating_add(
                        u64::try_from(head_entry_bytes(removed_key.len())).unwrap_or(u64::MAX),
                    );
                    detached.detached = Some((removed_key, removed_head));
                }
            }
            let _ = shard
                .open_writers
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1));
            Ok(true)
        })();
        drop(detached);
        res
    }

    /// The undo record `handle` names: its commit timestamp, the record before it, and its value
    /// (`None`: the row was removed).
    fn undo_top(&self, handle: VersionHandle) -> Result<(Ts, VersionHandle, Option<Vec<u8>>)> {
        let Some(undo) = self.undo.get() else {
            return Err(LimboError::Corrupt(
                "versioned storage: undo handle present without undo slab bank".into(),
            ));
        };
        let bank = undo.bank.read();
        let delta = bank.get(handle)?;
        let value = if delta.is_removed() {
            None
        } else {
            Some(delta.payload.to_vec()?)
        };
        Ok((delta.commit_ts, delta.prev, value))
    }

    /// The commit timestamp of the undo record `handle` names (`None`: no record).
    fn undo_top_ts(&self, handle: VersionHandle) -> Result<Option<Ts>> {
        if handle.is_none() {
            return Ok(None);
        }
        let Some(undo) = self.undo.get() else {
            return Err(LimboError::Corrupt(
                "versioned storage: undo handle present without undo slab bank".into(),
            ));
        };
        let bank = undo.bank.read();
        Ok(Some(bank.get(handle)?.commit_ts))
    }
}

/// Borrowed view of one latched leaf's cell range and B-link key bounds `[low, high)`.
pub(super) struct LeafSlice<'a> {
    pub(super) page: &'a [u8],
    pub(super) cells: std::ops::Range<usize>,
    pub(super) low: Option<&'a [u8]>,
    pub(super) high: Option<&'a [u8]>,
}

/// Drops detached head/key payloads, pops any detached tail undo record, and settles detached
/// head bytes strictly after `Tree::modify` returns on both `Ok` and `Err` (outside head-shard
/// locks and leaf latches).
struct DetachedCharges<'a> {
    budget: &'a Budget,
    undo: Option<&'a UndoLaneBank>,
    undo_handle: Option<VersionHandle>,
    detached: Option<(ReadKey, Head)>,
    bytes: u64,
}

impl<'a> DetachedCharges<'a> {
    fn new(budget: &'a Budget) -> Self {
        Self {
            budget,
            undo: None,
            undo_handle: None,
            detached: None,
            bytes: 0,
        }
    }
}

impl Drop for DetachedCharges<'_> {
    fn drop(&mut self) {
        drop(self.detached.take());
        if let (Some(undo), Some(handle)) = (self.undo, self.undo_handle.take()) {
            let mut bank = undo.bank.write();
            let _ = bank.pop_tail(handle);
        }
        if self.bytes > 0 {
            self.budget.credit_budget().give(self.bytes);
        }
    }
}

impl Drop for VTree {
    fn drop(&mut self) {
        let Some(budget) = self.budget.get() else {
            return;
        };
        let mut total_head_bytes = 0u64;
        for shard in &self.heads {
            // Drain the map and drop all keys and Heads FIRST, then refund charges strictly
            // outside head-shard locks. `undo` and `graveyard` drop immediately after, freeing
            // their segment/tombstone buffers before their `BudgetBacking::drop` refunds `Source`.
            let drained = std::mem::take(&mut *shard.write());
            if drained.is_empty() {
                continue;
            }
            for key in drained.keys() {
                total_head_bytes = total_head_bytes
                    .saturating_add(u64::try_from(head_entry_bytes(key.len())).unwrap_or(u64::MAX));
            }
            drop(drained);
        }
        if total_head_bytes > 0 {
            budget.credit_budget().give(total_head_bytes);
        }
    }
}

/// Maximum addressable tree IDs in [`TreeTable`], derived from SQLite's 32-bit root page space.
#[inline]
fn tree_table_capacity() -> usize {
    usize::try_from(u32::MAX).unwrap_or(usize::MAX.saturating_sub(1))
}

/// Previous [`VTree`] retained strictly for snapshots started before `published_at` after an
/// atomic [`FreshTreeBuilder`] root publication replaced it.
struct ReplacedTree {
    published_at: Ts,
    prev: Arc<VTree>,
}

/// Lock-free epoch-pinned tree slot entry stored inside [`TreeTable`].
///
/// Hot reads (`with_ref_at`) borrow `&VTree` with zero `RwLock`, zero `Arc::clone`, and zero
/// refcount bouncing (`arc_swap::ArcSwapOption::load`), while `clear` drops the `Arc<VTree>`
/// immediately once active operation epochs advance past `drop_epoch`.
struct TreeSlotEntry {
    #[cfg(not(shuttle))]
    tree: arc_swap::ArcSwapOption<VTree>,
    #[cfg(shuttle)]
    tree: Mutex<Option<Arc<VTree>>>,
    /// Commit timestamp of the latest [`FreshTreeBuilder`] root replacement (`0` when never
    /// replaced or once all older snapshots have closed — zero hot-path overhead).
    published_at: AtomicU64,
    /// Historical `VTree` versions visible to snapshots with `start < published_at`, oldest first.
    replaced: Mutex<Vec<ReplacedTree>>,
    /// The commit timestamp of the tree's drop, [`TREE_NOT_DROPPED`] while it is not dropped: a
    /// snapshot started before it still reads the tree (`AC-NS.2.5`).
    dropped_at: AtomicU64,
}

/// [`TreeSlotEntry::dropped_at`] of a tree not dropped: no snapshot starts at or after it.
const TREE_NOT_DROPPED: Ts = Ts::MAX;

/// Whether a tree dropped at `dropped_at` is there for a reader on a snapshot started at `at`,
/// or, with `None`, for the current state, which a write changes (`AC-NS.2.5`).
#[inline]
fn tree_seen_at(dropped_at: Ts, at: Option<Ts>) -> bool {
    match at {
        None => dropped_at == TREE_NOT_DROPPED,
        Some(start) => start < dropped_at,
    }
}

/// A tree's handle kept past one operation (a cursor's, the rowid point fast path's), with the
/// [`Versioned::catalog_epoch`] read before it and its drop's timestamp as they were when taken:
/// it answers only while the catalog is unchanged, and only for the snapshots and writes the
/// tree is there for (`AC-NS.2.5`).
pub(crate) struct HeldTree {
    id: u64,
    vtree: Arc<VTree>,
    catalog_epoch: u64,
    dropped_at: Ts,
    historical: bool,
}

impl HeldTree {
    /// The tree's id.
    #[inline]
    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    /// The tree for a reader on a snapshot started at `at`, or for a write with `None`, while
    /// `v`'s catalog is as it was when the handle was taken; otherwise none, and the holder goes
    /// through the catalog, which refuses a dropped tree.
    #[inline]
    pub(crate) fn current(&self, v: &Versioned, at: Option<Ts>) -> Option<&Arc<VTree>> {
        if v.catalog_epoch() == self.catalog_epoch && self.serves(at) {
            Some(&self.vtree)
        } else {
            None
        }
    }

    /// Whether the tree was there, when the handle was taken, for a reader on a snapshot started
    /// at `at`, or for a write with `None`.
    #[inline]
    pub(crate) fn serves(&self, at: Option<Ts>) -> bool {
        if at.is_none() && self.historical {
            return false;
        }
        tree_seen_at(self.dropped_at, at)
    }

    /// Whether the handle serves a holder recycled at `catalog_epoch`: taken at it, on a tree not
    /// dropped then.
    #[inline]
    pub(crate) fn reusable_at(&self, catalog_epoch: u64) -> bool {
        !self.historical
            && self.catalog_epoch == catalog_epoch
            && self.dropped_at == TREE_NOT_DROPPED
    }
}

/// A tree's drop readied before its record is logged ([`Versioned::ready_drop`]).
pub(super) struct DropReady<'a> {
    v: &'a Versioned,
    entry: &'a TreeSlotEntry,
    slot_id: u64,
}

impl DropReady<'_> {
    /// Marks the tree dropped at `at`, its record's timestamp, before `at` is published
    /// (`AC-NS.2.5`): the current state and every snapshot started at or past `at` are refused
    /// it, one started before still reads it, and its slot retires once the low watermark
    /// reaches `at`. Its escrow rows are marked with it under the same `pending_drops` hold
    /// ([`Versioned::retire_escrow_tree`]), so a collection that retires the slot finds them
    /// marked. Takes `pending_drops`, then the escrow registry, so it runs under the publish
    /// lock: nothing holding either waits for that lock. Refused (`no tree`) for a tree another
    /// drop marked first, so a tree has at most one entry in `pending_drops`.
    pub(super) fn mark(self, at: Ts) -> Result<()> {
        if at == TREE_NOT_DROPPED {
            return Err(LimboError::IntegerOverflow);
        }
        let tree = self.slot_id.saturating_sub(1);
        let mut pending = self.v.pending_drops.lock();
        pending
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.entry
            .dropped_at
            .compare_exchange(TREE_NOT_DROPPED, at, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| no_tree(tree))?;
        self.v.retire_escrow_tree(tree, at)?;
        pending.push((self.slot_id, at));
        self.v
            .pending_drop_count
            .store(pending.len(), Ordering::Release);
        self.v.catalog_epoch.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }
}

impl TreeSlotEntry {
    fn new(tree: Arc<VTree>) -> Self {
        #[cfg(not(shuttle))]
        {
            Self {
                tree: arc_swap::ArcSwapOption::from(Some(tree)),
                published_at: AtomicU64::new(0),
                replaced: Mutex::new(Vec::new()),
                dropped_at: AtomicU64::new(TREE_NOT_DROPPED),
            }
        }
        #[cfg(shuttle)]
        {
            Self {
                tree: Mutex::new(Some(tree)),
                published_at: AtomicU64::new(0),
                replaced: Mutex::new(Vec::new()),
                dropped_at: AtomicU64::new(TREE_NOT_DROPPED),
            }
        }
    }

    /// Whether the tree is there for a reader on a snapshot started at `at`, or, with `None`,
    /// for the current state, which a dropped tree has left (`AC-NS.2.5`).
    #[inline]
    fn seen_at(&self, at: Option<Ts>) -> bool {
        tree_seen_at(self.dropped_at.load(Ordering::Acquire), at)
    }

    /// Resolves the [`VTree`] visible at snapshot `at` (`None`: current head). Common path
    /// (`published_at == 0` or `at >= published_at`) takes zero locks and zero `Arc` clones.
    #[inline]
    fn with_ref_at<R>(
        &self,
        at: Option<Ts>,
        f: impl FnOnce(&VTree) -> Result<R>,
    ) -> Option<Result<R>> {
        if let Some(start) = at {
            let pub_at = self.published_at.load(Ordering::Acquire);
            if pub_at != 0 && start < pub_at {
                let hist = {
                    let replaced = self.replaced.lock();
                    replaced
                        .iter()
                        .find(|r| start < r.published_at)
                        .map(|r| Arc::clone(&r.prev))
                };
                if let Some(vt) = hist {
                    return Some(f(&vt));
                }
            }
        }
        self.with_ref(f)
    }

    #[inline]
    fn clone_arc_at(&self, at: Option<Ts>) -> Option<(Arc<VTree>, bool)> {
        if let Some(start) = at {
            let pub_at = self.published_at.load(Ordering::Acquire);
            if pub_at != 0 && start < pub_at {
                let hist = {
                    let replaced = self.replaced.lock();
                    replaced
                        .iter()
                        .find(|r| start < r.published_at)
                        .map(|r| Arc::clone(&r.prev))
                };
                if let Some(vt) = hist {
                    return Some((vt, true));
                }
            }
        }
        self.clone_arc().map(|vt| (vt, false))
    }

    /// Pre-reserves capacity in `replaced` before a commit logs its redo record so
    /// [`TreeSlotEntry::install_replaced`] is infallible after logging.
    fn reserve_replaced(&self) -> Result<()> {
        self.replaced
            .lock()
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)
    }

    /// Atomically replaces the active [`VTree`] at commit timestamp `at`, preserving the prior
    /// [`VTree`] in `replaced` for older snapshots (`start < at`).
    fn install_replaced(&self, new_tree: Arc<VTree>, at: Ts) -> Option<Arc<VTree>> {
        let mut replaced = self.replaced.lock();
        new_tree.published_at.store(at, Ordering::Release);
        #[cfg(not(shuttle))]
        let old = self.tree.swap(Some(new_tree));
        #[cfg(shuttle)]
        let old = self.tree.lock().replace(new_tree);
        if let Some(ref prev) = old {
            prev.replaced_at.store(at, Ordering::Release);
            replaced.push(ReplacedTree {
                published_at: at,
                prev: Arc::clone(prev),
            });
            self.published_at.store(at, Ordering::Release);
        }
        old
    }

    /// Unconditionally replaces the active [`VTree`] during crash recovery (no open snapshots).
    fn install_plain(&self, new_tree: Arc<VTree>) {
        let mut replaced = self.replaced.lock();
        replaced.clear();
        self.published_at.store(0, Ordering::Release);
        #[cfg(not(shuttle))]
        {
            drop(self.tree.swap(Some(new_tree)));
        }
        #[cfg(shuttle)]
        {
            drop(self.tree.lock().replace(new_tree));
        }
    }

    /// Retires historical replaced [`VTree`]s whose replacement timestamp is `<= low`, returning
    /// them outside the lock so callers can recycle their unreachable root pages.
    fn retire_replaced_before(&self, low: Ts) -> Vec<Arc<VTree>> {
        let mut replaced = self.replaced.lock();
        if replaced.is_empty() {
            return Vec::new();
        }
        let mut retired = Vec::new();
        let mut i = 0usize;
        while let Some(entry) = replaced.get(i) {
            if entry.published_at <= low {
                retired.push(replaced.remove(i).prev);
            } else {
                i = i.saturating_add(1);
            }
        }
        if replaced.is_empty() {
            self.published_at.store(0, Ordering::Release);
        }
        retired
    }

    #[inline]
    fn with_ref<R>(&self, f: impl FnOnce(&VTree) -> Result<R>) -> Option<Result<R>> {
        #[cfg(not(shuttle))]
        {
            let guard = self.tree.load();
            guard.as_deref().map(f)
        }
        #[cfg(shuttle)]
        {
            let tree = self.tree.lock().clone()?;
            Some(f(&tree))
        }
    }

    #[inline]
    fn with_vtree(&self, f: impl FnOnce(&VTree)) -> bool {
        #[cfg(not(shuttle))]
        {
            let guard = self.tree.load();
            if let Some(vt) = guard.as_deref() {
                f(vt);
                true
            } else {
                false
            }
        }
        #[cfg(shuttle)]
        {
            let Some(tree) = self.tree.lock().clone() else {
                return false;
            };
            f(&tree);
            true
        }
    }

    #[inline]
    fn clone_arc(&self) -> Option<Arc<VTree>> {
        #[cfg(not(shuttle))]
        {
            self.tree.load_full()
        }
        #[cfg(shuttle)]
        {
            self.tree.lock().clone()
        }
    }

    #[inline]
    fn root_page(&self) -> Option<u64> {
        #[cfg(not(shuttle))]
        {
            self.tree.load().as_deref().map(VTree::root)
        }
        #[cfg(shuttle)]
        {
            self.tree.lock().as_deref().map(VTree::root)
        }
    }

    fn clear(&self) {
        self.replaced.lock().clear();
        self.published_at.store(0, Ordering::Release);
        #[cfg(not(shuttle))]
        {
            drop(self.tree.swap(None));
        }
        #[cfg(shuttle)]
        {
            drop(self.tree.lock().take());
        }
    }
}

/// Bounded escrow table + `(tree, key) -> EscrowSlotId` registry lazily enabled on [`Versioned`],
/// with all table and key-map bytes strictly charged to `Clock::budget` and refunded on drop.
struct EscrowState {
    table: EscrowTable,
    keys: RwLock<FxHashMap<u64, EscrowTree>>,
    charged_bytes: AtomicU64,
    /// Exact backing-capacity bytes charged across every slot's `History::deltas` buffer, updated
    /// on grow and contraction and refunded on drop.
    history_bytes: AtomicU64,
    /// The budget `charged_bytes` and `history_bytes` are charged to, given back when the last
    /// holder (the store or a transaction holding a reservation) lets go, as a tree's are.
    budget: Arc<BudgetInner>,
    /// How many of `keys`' trees are dropped ([`EscrowTree::dropped_at`]), changed under its
    /// write lock: collection runs while one is, until it leaves the registry
    /// ([`Versioned::has_pending_drops`]).
    dropped_trees: AtomicUsize,
    /// Number of active escrowed rows across all trees (lock-free fast check).
    active_rows: AtomicUsize,
    /// Number of quiesced rows retained for pre-quiesce open snapshots until `lwm >= quiesced_at`.
    quiesced_rows: AtomicUsize,
    /// Number of trees in `keys` with `quiesce_pending == true` (updated under `keys.write()`).
    pending_quiesce_trees: AtomicUsize,
}

impl Drop for EscrowState {
    fn drop(&mut self) {
        self.table.clear_histories();
        self.keys.get_mut().clear();
        let charged = self
            .charged_bytes
            .swap(0, Ordering::AcqRel)
            .saturating_add(self.history_bytes.swap(0, Ordering::AcqRel));
        if charged > 0 {
            self.budget.credit_budget().give(charged);
        }
    }
}

/// Result of inspecting whether `(tree, key, col_idx)` is already registered in [`EscrowState`].
pub(crate) enum ExistingEscrow {
    /// Column `col_idx` is already registered with the matching [`IntDomain`].
    Registered(EscrowSlotId),
    /// Column `col_idx` is not yet registered; carries any other registered `(col_idx, domain)`
    /// columns on the same row so durable registration can bound total inline record growth.
    Unregistered(SmallVec<[(u16, IntDomain); 1]>),
}

/// Target column metadata for registering an active escrow slot (`Versioned::register_escrow_column_at_if`).
pub(crate) struct EscrowColSpec<'a> {
    pub(crate) tree: u64,
    pub(crate) key: &'a [u8],
    pub(crate) col_idx: u16,
    pub(crate) domain: IntDomain,
}

/// One active registered escrow column on a row, anchored at its registration timestamp `reg_at`.
#[derive(Clone, Copy)]
struct EscrowCol {
    col_idx: u16,
    slot_id: EscrowSlotId,
    reg_at: Ts,
}

/// One retired escrow column retained after quiescing so snapshots with
/// `reg_at <= snap.start < quiesced_at` still observe exact pre-quiesce deltas until GC passes
/// `quiesced_at`.
#[derive(Clone, Copy)]
struct QuiescedEscrowCol {
    col_idx: u16,
    slot_id: EscrowSlotId,
    reg_at: Ts,
    quiesced_at: Ts,
}

/// A row's active escrow columns, by column index.
type EscrowColumns = SmallVec<[EscrowCol; 1]>;

/// A row's quiesced historical escrow columns kept for open pre-quiesce snapshots.
type QuiescedColumns = SmallVec<[QuiescedEscrowCol; 1]>;

/// Active escrow state for one row `(tree, key)`.
struct ActiveEscrowRow {
    columns: EscrowColumns,
    /// Set under `keys.write()` while `quiesce_escrow_*` materializes this row under `gate.write()`:
    /// concurrent `escrow_add` sees `quiescing == true` and returns retryable `WriteWriteConflict`.
    quiescing: bool,
}

/// A tree's registered escrow rows, quiesced historical rows kept for open pre-quiesce snapshots,
/// and its drop's commit timestamp once dropped: a dropped tree's rows stay, their slots retired,
/// for the snapshots begun before the drop, and leave the registry as its slot retires
/// ([`Versioned::reclaim_dropped_trees`]).
#[derive(Default)]
struct EscrowTree {
    rows: FxHashMap<Vec<u8>, ActiveEscrowRow>,
    quiesced: FxHashMap<Vec<u8>, QuiescedColumns>,
    dropped_at: Option<Ts>,
    /// Marked when an escrow-holding transaction self-conflicts trying to quiesce this tree;
    /// drained in `Switch::end` right after the reservation releases. Bounded by
    /// `EscrowTable::capacity()` by construction with zero separate queue and zero silent drops.
    quiesce_pending: bool,
}

/// The bytes an active registry row charges: its map entry, its key's `key_len` bytes, and its
/// columns' heap buffer of `columns_cap` entries once spilled past the inline one.
fn escrow_row_bytes(key_len: usize, columns_cap: usize) -> Result<u64> {
    let spilled = if columns_cap > EscrowColumns::new().inline_size() {
        columns_cap.checked_mul(size_of::<EscrowCol>())
    } else {
        Some(0)
    };
    spilled
        .and_then(|heap| heap.checked_add(size_of::<(Vec<u8>, ActiveEscrowRow)>()))
        .and_then(|bytes| bytes.checked_add(key_len))
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or(LimboError::IntegerOverflow)
}

/// The bytes a quiesced registry row charges.
fn quiesced_row_bytes(key_len: usize, columns_cap: usize) -> Result<u64> {
    let spilled = if columns_cap > QuiescedColumns::new().inline_size() {
        columns_cap.checked_mul(size_of::<QuiescedEscrowCol>())
    } else {
        Some(0)
    };
    spilled
        .and_then(|heap| heap.checked_add(size_of::<(Vec<u8>, QuiescedColumns)>()))
        .and_then(|bytes| bytes.checked_add(key_len))
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or(LimboError::IntegerOverflow)
}

/// The bytes a tree's registry rows charge ([`escrow_row_bytes`] + [`quiesced_row_bytes`]).
fn escrow_tree_bytes(escrowed: &EscrowTree) -> Result<u64> {
    let mut bytes = 0u64;
    for (key, active) in &escrowed.rows {
        bytes = bytes
            .checked_add(escrow_row_bytes(key.len(), active.columns.capacity())?)
            .ok_or(LimboError::IntegerOverflow)?;
    }
    for (key, cols) in &escrowed.quiesced {
        bytes = bytes
            .checked_add(quiesced_row_bytes(key.len(), cols.capacity())?)
            .ok_or(LimboError::IntegerOverflow)?;
    }
    Ok(bytes)
}

fn column_entry(columns: &EscrowColumns, col_idx: u16) -> Option<EscrowCol> {
    columns.iter().find(|c| c.col_idx == col_idx).copied()
}

fn column_slot(columns: &EscrowColumns, col_idx: u16) -> Option<EscrowSlotId> {
    column_entry(columns, col_idx).map(|c| c.slot_id)
}

fn not_escrowed(tree: u64, col_idx: u16) -> LimboError {
    LimboError::InvalidArgument(format!(
        "versioned storage: column {col_idx} of that row of tree {tree} is not an escrow column"
    ))
}

fn escrow_not_enabled() -> LimboError {
    LimboError::InvalidArgument("versioned storage: escrow table is not enabled".into())
}

/// Outcome of [`Versioned::try_escrow_add`]: either the delta was reserved on an active escrow
/// slot, or the target row/column is not currently registered (e.g., concurrently quiesced).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EscrowAddOutcome {
    Applied,
    NotRegistered,
}

/// A database's versioned trees, their pool, their clock, and how its commits are validated.
pub struct Versioned {
    pub pool: Pool,
    pub clock: Clock,
    /// Lock-free epoch-pinned segmented tree directory (`epoch_slots::TreeTable`, 1-based slot
    /// IDs `id + 1`). Hot lookups run with zero `RwLock` and zero `Arc::clone`.
    trees: Arc<TreeTable<TreeSlotEntry>>,
    /// Total allocated 0-based tree IDs (including dropped trees whose IDs are never reused).
    tree_slots: AtomicUsize,
    /// Cold DDL serializer guarding `make_tree`, `remake_tree`, and `drop_tree` (never taken by
    /// hot reads or DML).
    tree_ddl: Mutex<()>,
    /// Each dropped tree a snapshot older than its drop may still read, as `(slot id, dropped
    /// at)`: retired once the low watermark reaches its drop. At most one entry per tree id:
    /// [`DropReady::mark`] pushes it for a tree [`Versioned::ready_drop`] found not dropped.
    pending_drops: Mutex<Vec<(u64, Ts)>>,
    /// `pending_drops`' length, stored under its lock at each change: read without the lock by
    /// collection's gates ([`Versioned::has_pending_drops`]).
    pending_drop_count: AtomicUsize,
    /// Replaced tree slots retaining a prior [`VTree`] for older snapshots after a
    /// [`FreshTreeBuilder`] root publication, retired once `low_watermark >= published_at`.
    pending_replacements: Mutex<Vec<(u64, Ts)>>,
    pending_replace_count: AtomicUsize,
    /// Recycled unreachable pool pages returned by aborted/rolled-back/replaced fresh tree builds.
    page_free_list: Arc<PageFreeList>,
    /// Monotonic count of mutations to `trees`, bumped under `tree_ddl`.
    catalog_epoch: AtomicU64,
    validation: Validation,
    /// The commits a validation may still check against, oldest first: each later than the low
    /// watermark, so bounded as the versions are (every row one of them wrote keeps its head
    /// until its newest version is at or below the watermark). Shared reads allow optimistic
    /// off-lock pre-validation; writes run strictly under the publish lock.
    recent: RwLock<RecentLog>,
    /// The catalog's tree and its newest change ([`Versioned::keep_catalog`]).
    catalog: Catalog,
    /// Optional bounded [`EscrowTable`] for lock-free hot-counter updates initialized on demand
    /// via [`Versioned::enable_escrow`]; zero overhead when uninitialized.
    escrow: OnceLock<Arc<EscrowState>>,
    /// Built-in flat combiner coalescing concurrent commits inside [`Versioned::commit_logged_inner`].
    combiner: CommitCombiner,
}

/// Compact commit validation metadata shared by zero-copy fast combiner and custom commits.
#[derive(Clone, Copy)]
struct ValidateMeta {
    eff_validation: Validation,
    start: Ts,
    has_changes: bool,
}

/// Result of Phase-1 off-lock pre-validation against commits already in `recent`.
#[derive(Clone, Copy)]
struct PreValidate {
    after_ts: Ts,
    out_first: Option<Ts>,
    in_last: Option<Ts>,
}

/// The tree whose rows are the database's catalog (`sqlite_schema` on the switch), named once,
/// and the timestamp of the newest commit that changed a row of it, moved under the publish lock
/// (lane g7s2-17, `AC-NS.2.1`).
struct Catalog {
    tree: crate::sync::OnceLock<u64>,
    changed_at: AtomicU64,
}

impl Catalog {
    fn new() -> Self {
        Self {
            tree: crate::sync::OnceLock::new(),
            changed_at: AtomicU64::new(0),
        }
    }
}

/// The budget of a pool's versions and records (decision 10). A pool of a fixed count of frames
/// holds them to as many bytes as the pages they version, until the database is given its own
/// ([`Versioned::with_budget`]): InnoDB keeps undo in buffer-pool pages and LeanStore its version
/// records in the buffer manager (Alhomssi, Leis, PVLDB 2023), so in both the memory the database
/// was given for pages bounds its versions too.
/// A pool whose frames come from a memory source takes its versions' bytes from it too, as much
/// as it grants beside the pages (G7 step 2, `AC-NS.2.1`): no part of it is set aside for either.
fn pool_budget(pool: &Pool) -> Budget {
    match pool.source() {
        Some(source) => Budget::shared(source),
        None => Budget::new(
            u64::try_from(pool.capacity().saturating_mul(super::page::PAGE_SIZE))
                .unwrap_or(u64::MAX),
        ),
    }
}

impl Versioned {
    /// `trees` empty trees in a pool of `frames` pages, tree `i` ordered by `cmp(i)`.
    pub fn new(
        frames: usize,
        trees: usize,
        cmp: impl Fn(usize) -> super::blink::Comparator,
    ) -> Result<Self> {
        Self::new_in(Pool::new(frames), trees, cmp)
    }

    /// `trees` empty trees in `pool` (one over a disk evicts, G7 step 4), tree `i` ordered by
    /// `cmp(i)`.
    pub fn new_in(
        pool: Pool,
        trees: usize,
        cmp: impl Fn(usize) -> super::blink::Comparator,
    ) -> Result<Self> {
        let budget = pool_budget(&pool);
        let table = TreeTable::new(tree_table_capacity())?;
        for i in 0..trees {
            let id = u64::try_from(i).map_err(|_| LimboError::IntegerOverflow)?;
            let slot_id = id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            let vt = Arc::new(VTree::new(id, Tree::create(&pool, cmp(i))?));
            table.insert(slot_id, TreeSlotEntry::new(vt))?;
        }
        Ok(Self {
            pool,
            clock: Clock::within(budget),
            trees: Arc::new(table),
            tree_slots: AtomicUsize::new(trees),
            tree_ddl: Mutex::new(()),
            pending_drops: Mutex::new(Vec::new()),
            pending_drop_count: AtomicUsize::new(0),
            pending_replacements: Mutex::new(Vec::new()),
            pending_replace_count: AtomicUsize::new(0),
            page_free_list: Arc::new(PageFreeList::new()),
            catalog_epoch: AtomicU64::new(0),
            validation: Validation::default(),
            recent: RwLock::new(RecentLog::default()),
            catalog: Catalog::new(),
            escrow: OnceLock::new(),
            combiner: CommitCombiner::default(),
        })
    }

    /// The same database, its versions and records held to `bytes` (decision 10): the memory the
    /// process gives it, learned where it runs. Given before any transaction begins.
    pub fn with_budget(mut self, bytes: u64) -> Self {
        self.clock.budget = Budget::new(bytes);
        self
    }

    /// The same database, its commits validated by `validation`.
    pub fn with_validation(mut self, validation: Validation) -> Self {
        self.validation = validation;
        self
    }

    pub fn validation(&self) -> Validation {
        self.validation
    }

    /// The validation `txn`'s commit is checked by: its own ([`Rules::validation`]), else the
    /// database's.
    fn validation_of(&self, txn: &Txn) -> Validation {
        txn.rules.validation.unwrap_or(self.validation)
    }

    /// Whether `txn`'s reads are kept past its commit for the SSI transactions concurrent with it:
    /// it validates by SSI, or its reads are SIREAD locks ([`Txn::siread`]).
    fn keeps_reads(&self, txn: &Txn) -> bool {
        txn.siread || self.validation_of(txn) == Validation::Ssi
    }

    /// Names tree `tree` the catalog, once (lane g7s2-17, `AC-NS.2.1`): writers no longer take
    /// one lock, so a transaction that changed rows commits only if no commit changed the catalog
    /// after its snapshot. Its statements were compiled against the catalog its snapshot saw (an
    /// index, a trigger, a column it didn't know of would be left out of its rows); refused,
    /// typed (`SchemaConflict`), it rolls back and runs again against the new one. Every schema
    /// change against every writer begun before it, as PostgreSQL's DDL locks and this engine's
    /// MVCC store refuse them: a table-grain rule is a later A/B.
    pub fn keep_catalog(&self, tree: u64) {
        let _ = self.catalog.tree.set(tree);
    }

    /// Timestamp of the newest commit that modified the catalog tree (`0` if never modified).
    #[inline]
    #[must_use]
    pub(crate) fn catalog_changed_at(&self) -> Ts {
        self.catalog.changed_at.load(Ordering::Acquire)
    }

    /// Whether `txn` changed a row of the catalog.
    fn changes_catalog(&self, txn: &Txn) -> bool {
        self.catalog
            .tree
            .get()
            .is_some_and(|tree| txn.trees.contains(tree))
    }

    /// The trees whose roots are `roots`, in `pool` (recovery), tree `i` ordered by `cmp(i)`.
    pub fn open(
        pool: Pool,
        roots: &[u64],
        cmp: impl Fn(usize) -> super::blink::Comparator,
    ) -> Result<Self> {
        let budget = pool_budget(&pool);
        let table = TreeTable::new(tree_table_capacity())?;
        for (i, &root) in roots.iter().enumerate() {
            let id = u64::try_from(i).map_err(|_| LimboError::IntegerOverflow)?;
            // Root 0, the data file's header, is never a tree's: the tree was dropped.
            if root != 0 {
                let slot_id = id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                let vt = Arc::new(VTree::new(id, Tree::open(root, cmp(i))));
                table.insert(slot_id, TreeSlotEntry::new(vt))?;
            }
        }
        Ok(Self {
            pool,
            clock: Clock::within(budget),
            trees: Arc::new(table),
            tree_slots: AtomicUsize::new(roots.len()),
            tree_ddl: Mutex::new(()),
            pending_drops: Mutex::new(Vec::new()),
            pending_drop_count: AtomicUsize::new(0),
            pending_replacements: Mutex::new(Vec::new()),
            pending_replace_count: AtomicUsize::new(0),
            page_free_list: Arc::new(PageFreeList::new()),
            catalog_epoch: AtomicU64::new(0),
            validation: Validation::default(),
            recent: RwLock::new(RecentLog::default()),
            catalog: Catalog::new(),
            escrow: OnceLock::new(),
            combiner: CommitCombiner::default(),
        })
    }

    /// Retires each dropped tree no open snapshot reads any longer (its drop at or before the low
    /// watermark), and takes every dropped tree's escrow rows with a drop at or before it out of
    /// the registry ([`Versioned::forget_dropped_escrow`]), then reclaims any retired slots whose
    /// `drop_epoch` has been passed by all active operation guards, dropping `TreeTable`'s
    /// `Arc<VTree>` outside all DDL locks.
    pub(super) fn reclaim_dropped_trees(&self) -> Result<()> {
        let low = {
            let _ddl = self.tree_ddl.lock();
            let mut pending = self.pending_drops.lock();
            if pending.is_empty() && !self.escrow_trees_dropped() {
                None
            } else {
                let low = self.clock.low_watermark();
                let mut i = 0usize;
                while let Some(&(slot_id, at)) = pending.get(i) {
                    if at > low {
                        i = i.saturating_add(1);
                        continue;
                    }
                    let retired = self
                        .trees
                        .drop_tree_advancing(slot_id, &self.clock.op_workers)?;
                    pending.swap_remove(i);
                    self.pending_drop_count
                        .store(pending.len(), Ordering::Release);
                    if retired.is_none() {
                        return Err(no_tree(slot_id.saturating_sub(1)));
                    }
                }
                Some(low)
            }
        };
        if let Some(low) = low {
            self.forget_dropped_escrow(low)?;
        }
        if self.pending_replace_count.load(Ordering::Acquire) > 0 {
            let low = self.clock.low_watermark();
            let mut retired_vtrees: Vec<Arc<VTree>> = Vec::new();
            {
                let _ddl = self.tree_ddl.lock();
                let mut repls = self.pending_replacements.lock();
                let mut i = 0usize;
                while let Some(&(slot_id, at)) = repls.get(i) {
                    if at > low {
                        i = i.saturating_add(1);
                        continue;
                    }
                    if let Some(entry) = self.trees.get_initialized_unpinned(slot_id) {
                        retired_vtrees.extend(entry.retire_replaced_before(low));
                    }
                    repls.swap_remove(i);
                }
                self.pending_replace_count
                    .store(repls.len(), Ordering::Release);
            }
            for prev in retired_vtrees {
                if let Ok(owned) = Arc::try_unwrap(prev) {
                    let old_root = owned.tree.root();
                    if let Ok(r) = self.pool.read(old_root) {
                        if page::kind(&r).ok() == Some(page::Kind::Leaf)
                            && page::count(&r).ok() == Some(0)
                            && page::right(&r).ok() == Some(None)
                            && page::high(&r).ok() == Some(None)
                        {
                            drop(r);
                            self.page_free_list.push_pages(&[old_root]);
                        }
                    }
                }
            }
        }
        if self.trees.pending_retired_count() == 0 {
            return Ok(());
        }
        let wm = self.clock.op_workers.gc_snapshot(&self.clock.visible);
        let _ = self
            .trees
            .reclaim_retired_with(wm.min_active_epoch, |_, entry| entry.clear());
        Ok(())
    }

    /// Root-directory slots, including dropped trees whose IDs cannot be reused.
    pub(super) fn root_slots(&self) -> usize {
        self.tree_slots.load(Ordering::Acquire)
    }

    /// Monotonic count of tree-directory mutations (`make_tree`, `remake_tree`, `drop_tree`).
    pub fn catalog_epoch(&self) -> u64 {
        self.catalog_epoch.load(Ordering::Acquire)
    }

    /// Each tree's root page and matching [`Versioned::catalog_epoch`], sampled consistently under
    /// `tree_ddl`.
    pub(super) fn roots_with_epoch(&self) -> (Vec<u64>, u64) {
        let _ddl = self.tree_ddl.lock();
        let epoch = self.catalog_epoch.load(Ordering::Acquire);
        let slots = self.tree_slots.load(Ordering::Acquire);
        let mut roots = Vec::with_capacity(slots);
        if let Ok(guard) = self.clock.op_workers.enter_reclaim_epoch() {
            for i in 0..slots {
                let slot_id = u64::try_from(i).unwrap_or(0).saturating_add(1);
                let root = self
                    .trees
                    .get(slot_id, &guard)
                    .filter(|entry| entry.seen_at(None))
                    .and_then(TreeSlotEntry::root_page)
                    .unwrap_or(0);
                roots.push(root);
            }
        }
        (roots, epoch)
    }

    /// Each tree's root page, by tree; 0 for a tree dropped (`AC-NS.2.5`).
    pub fn roots(&self) -> Vec<u64> {
        self.roots_with_epoch().0
    }

    /// The trees not dropped: a tree dropped that older snapshots still read is left out, as the
    /// checkpoint's roots leave it (`AC-NS.2.5`).
    fn live(&self) -> Vec<Arc<VTree>> {
        let slots = self.tree_slots.load(Ordering::Acquire);
        let mut out = Vec::new();
        let Ok(guard) = self.clock.op_workers.enter_reclaim_epoch() else {
            return out;
        };
        for i in 0..slots {
            let slot_id = u64::try_from(i).unwrap_or(0).saturating_add(1);
            if let Some(tree) = self
                .trees
                .get(slot_id, &guard)
                .filter(|entry| entry.seen_at(None))
                .and_then(TreeSlotEntry::clone_arc)
            {
                out.push(tree);
            }
        }
        out
    }

    /// Lock-free, zero-`RwLock`, zero-`Arc::clone` access to tree `id` inside an operation epoch,
    /// as it is now: refused once it is dropped (`AC-NS.2.5`).
    #[inline]
    pub fn with_tree<R>(&self, id: u64, f: impl FnOnce(&VTree) -> Result<R>) -> Result<R> {
        let guard = self.clock.op_workers.enter_reclaim_epoch()?;
        self.with_tree_pinned(id, None, &guard, f)
    }

    /// Tree `id` for a reader on `snap`: there while `snap` began before the tree's drop
    /// (`AC-NS.2.5`), as every row `snap` reads is.
    #[inline]
    pub fn with_tree_at<R>(
        &self,
        id: u64,
        snap: &Snapshot,
        f: impl FnOnce(&VTree) -> Result<R>,
    ) -> Result<R> {
        let guard = self.clock.op_workers.enter_reclaim_epoch()?;
        self.with_tree_pinned(id, Some(snap.start), &guard, f)
    }

    /// Lock-free access to tree `id` reusing an already-held operation epoch guard, as a snapshot
    /// started at `at` sees it, or as it is now with `None` ([`TreeSlotEntry::seen_at`]).
    #[inline]
    fn with_tree_pinned<R>(
        &self,
        id: u64,
        at: Option<Ts>,
        guard: &EpochGuard<'_>,
        f: impl FnOnce(&VTree) -> Result<R>,
    ) -> Result<R> {
        let slot_id = id.checked_add(1).ok_or_else(|| no_tree(id))?;
        let Some(entry) = self.trees.get(slot_id, guard).filter(|e| e.seen_at(at)) else {
            return Err(no_tree(id));
        };
        entry.with_ref_at(at, f).unwrap_or_else(|| Err(no_tree(id)))
    }

    /// Tree `id` while its slot is there, dropped or not: for what needs only its order, which a
    /// drop leaves as it was (commit validation's intersections, `AC-NS.2.5`).
    #[inline]
    fn with_tree_order_pinned<R>(
        &self,
        id: u64,
        guard: &EpochGuard<'_>,
        f: impl FnOnce(&VTree) -> Result<R>,
    ) -> Result<R> {
        let slot_id = id.checked_add(1).ok_or_else(|| no_tree(id))?;
        let Some(entry) = self.trees.get(slot_id, guard) else {
            return Err(no_tree(id));
        };
        entry.with_ref(f).unwrap_or_else(|| Err(no_tree(id)))
    }

    /// Lock-free access to live tree `id` without acquiring an `op_workers` slot: `TreeSlotEntry`
    /// pins the `VTree` handle via `ArcSwapOption::load()`, so nested `clock.resolve` or rollback
    /// paths never demand an extra `op_workers` slot.
    #[inline]
    fn with_tree_live_unpinned<R>(
        &self,
        id: u64,
        f: impl FnOnce(&VTree) -> Result<R>,
    ) -> Result<R> {
        let slot_id = id.checked_add(1).ok_or_else(|| no_tree(id))?;
        let Some(entry) = self.trees.get_live_unpinned(slot_id) else {
            return Err(no_tree(id));
        };
        entry.with_ref(f).unwrap_or_else(|| Err(no_tree(id)))
    }

    /// [`Versioned::with_tree_live_unpinned`] as tree `id` is now: refused once it is dropped,
    /// for a change a commit makes (its buffered writes, `AC-NS.2.5`).
    #[inline]
    fn with_current_tree_unpinned<R>(
        &self,
        id: u64,
        f: impl FnOnce(&VTree) -> Result<R>,
    ) -> Result<R> {
        let slot_id = id.checked_add(1).ok_or_else(|| no_tree(id))?;
        let Some(entry) = self
            .trees
            .get_live_unpinned(slot_id)
            .filter(|e| e.seen_at(None))
        else {
            return Err(no_tree(id));
        };
        entry.with_ref(f).unwrap_or_else(|| Err(no_tree(id)))
    }

    /// Lock-free access to any initialized tree `id` without acquiring an `op_workers` slot,
    /// returning `None` once the tree has been dropped and reclaimed. Used by rollback restore and
    /// post-publish stamping so neither can fail with `LimboError::Busy`.
    #[inline]
    fn with_tree_slot_unpinned<R>(
        &self,
        id: u64,
        f: impl FnOnce(&VTree) -> Result<R>,
    ) -> Option<Result<R>> {
        let slot_id = id.checked_add(1)?;
        let entry = self.trees.get_initialized_unpinned(slot_id)?;
        entry.with_ref(f)
    }

    /// Invokes `f` on tree `id`'s `VTree` if still present, returning `Ok(())` only if the tree
    /// was explicitly dropped (`Dropping | Dropped | Reclaimed`, whose IDs are never reused) and
    /// `Err(no_tree(id))` if a non-dropped slot is unexpectedly missing.
    #[inline]
    fn with_tree_or_dropped_unpinned(&self, id: u64, f: impl FnOnce(&VTree)) -> Result<()> {
        let slot_id = id.checked_add(1).ok_or_else(|| no_tree(id))?;
        if let Some(entry) = self.trees.get_initialized_unpinned(slot_id) {
            if entry.with_vtree(f) {
                return Ok(());
            }
        }
        match self.trees.state(slot_id) {
            Some(
                TreeSlotState::Dropping | TreeSlotState::Dropped { .. } | TreeSlotState::Reclaimed,
            ) => Ok(()),
            _ => Err(no_tree(id)),
        }
    }

    /// Gives `txn`, about to write inline cells, this database's tree table, so a transaction
    /// dropped without commit or abort still unregisters its cells from [`VTree::open_inline`]
    /// ([`Txn::drop`]). A pointer compare once attached.
    pub(super) fn attach_trees(&self, txn: &mut Txn) {
        txn.attach_rowid_table(&self.trees);
    }

    /// Registers `txn` as an active user of `vt`'s `RowidAllocator` at most once per `(txn, tree)`.
    /// Registered, no other transaction's rewind can unseed the allocator under it.
    fn ensure_txn_rowid_tree<'a>(
        txn: &'a mut Txn,
        trees: &Arc<TreeTable<TreeSlotEntry>>,
        vt: &VTree,
    ) -> Result<&'a mut RowidTreeTrack> {
        if let Some(idx) = txn.rowid_tree_index(vt.id) {
            return txn.rowid_trees.get_mut(idx).ok_or_else(|| {
                LimboError::InternalError(
                    "versioned storage: rowid tree track index invalid".into(),
                )
            });
        }
        let shard = vt.rowid_enter_user()?;
        let baseline = vt.rowid_capture_baseline();
        txn.attach_rowid_table(trees);
        txn.rowid_trees.push(RowidTreeTrack {
            tree_id: vt.id,
            shard,
            baseline,
            max_touched: None,
            has_bump: false,
        });
        txn.rowid_trees.last_mut().ok_or_else(|| {
            LimboError::InternalError(
                "versioned storage: rowid tree track missing after push".into(),
            )
        })
    }

    /// Fast lock-free auto-rowid allocation for `txn` on `tree_id` when already seeded, optionally
    /// observing an explicit `after` rowid first.
    pub(crate) fn try_next_rowid_after_for_txn(
        &self,
        txn: &mut Txn,
        tree_id: u64,
        after: Option<i64>,
    ) -> Result<RowidTryAlloc<(i64, Option<i64>)>> {
        self.with_tree(tree_id, |vt| {
            let track = Self::ensure_txn_rowid_tree(txn, &self.trees, vt)?;
            if !vt.rowid_is_initialized() {
                return Ok(RowidTryAlloc::Uninitialized);
            }
            if let Some(seen) = after {
                let bumped = vt.rowid_observe_registered(track.shard, seen);
                track.record(seen, bumped);
            }
            let allocated = vt.rowid_allocate_cas();
            if let Some((next, _)) = allocated {
                track.record(next, true);
            }
            Ok(RowidTryAlloc::Ready(allocated))
        })
    }

    /// Observes `after`, lazily seeds `tree_id`'s `RowidAllocator` from committed `seed` and
    /// `after`, and allocates the next rowid for `txn`.
    pub(crate) fn init_and_next_rowid_after_for_txn(
        &self,
        txn: &mut Txn,
        tree_id: u64,
        seed: Option<i64>,
        after: Option<i64>,
    ) -> Result<Option<(i64, Option<i64>)>> {
        self.with_tree(tree_id, |vt| {
            let track = Self::ensure_txn_rowid_tree(txn, &self.trees, vt)?;
            if let Some(seen) = after {
                let bumped = vt.rowid_observe_registered(track.shard, seen);
                track.record(seen, bumped);
            }
            vt.rowid_ensure_initialized(seed);
            let allocated = vt.rowid_allocate_cas();
            if let Some((next, _)) = allocated {
                track.record(next, true);
            }
            Ok(allocated)
        })
    }

    /// Fast lock-free contiguous block reservation of `count` auto-generated rowids for `txn` on
    /// `tree_id` when already seeded.
    pub(crate) fn try_next_rowid_block_for_txn(
        &self,
        txn: &mut Txn,
        tree_id: u64,
        count: i64,
    ) -> Result<RowidTryAlloc<i64>> {
        self.with_tree(tree_id, |vt| {
            let track = Self::ensure_txn_rowid_tree(txn, &self.trees, vt)?;
            if !vt.rowid_is_initialized() {
                return Ok(RowidTryAlloc::Uninitialized);
            }
            let base_max = vt.rowid_allocate_block_cas(count);
            if count > 0 {
                if let Some(end) = base_max.and_then(|base| base.checked_add(count)) {
                    track.record(end, true);
                }
            }
            Ok(RowidTryAlloc::Ready(base_max))
        })
    }

    /// Lazily seeds `tree_id`'s `RowidAllocator` from committed `seed` and reserves `count`
    /// contiguous auto-generated rowids for `txn`.
    pub(crate) fn init_and_next_rowid_block_for_txn(
        &self,
        txn: &mut Txn,
        tree_id: u64,
        seed: Option<i64>,
        count: i64,
    ) -> Result<Option<i64>> {
        self.with_tree(tree_id, |vt| {
            let track = Self::ensure_txn_rowid_tree(txn, &self.trees, vt)?;
            vt.rowid_ensure_initialized(seed);
            // Found unseeded, this call seeded the allocator, which a rollback must undo even
            // when it reserves no rowid (`count <= 0`): else an emptied table stays seeded at
            // `0` and numbers `INSERT (-10), (NULL)`'s second row `1`, not SQLite's `-9`.
            if track.baseline == RowidBaseline::Uninitialized {
                track.has_bump = true;
            }
            let base_max = vt.rowid_allocate_block_cas(count);
            if count > 0 {
                if let Some(end) = base_max.and_then(|base| base.checked_add(count)) {
                    track.record(end, true);
                }
            }
            Ok(base_max)
        })
    }

    /// Registers `txn` on `tree_id`'s `RowidAllocator` (once per txn) and observes an explicitly
    /// inserted table `rowid` in O(1) per tree.
    pub(crate) fn observe_rowid_for_txn(
        &self,
        txn: &mut Txn,
        tree_id: u64,
        rowid: i64,
    ) -> Result<()> {
        self.with_tree(tree_id, |vt| self.observe_rowid_on_vtree(txn, vt, rowid))
    }

    /// Like [`Versioned::observe_rowid_for_txn`] using a caller-cached `&VTree` (validated against
    /// `catalog_epoch`), avoiding a redundant `TreeTable` lookup and `ArcSwap::load`.
    #[inline]
    pub(crate) fn observe_rowid_on_vtree(
        &self,
        txn: &mut Txn,
        vt: &VTree,
        rowid: i64,
    ) -> Result<()> {
        let track = Self::ensure_txn_rowid_tree(txn, &self.trees, vt)?;
        let bumped = vt.rowid_observe_registered(track.shard, rowid);
        track.record(rowid, bumped);
        Ok(())
    }

    /// Clones a long-lived tree handle once at cursor creation so hot operations skip repeated
    /// `enter_reclaim_epoch` + `ArcSwap::load` per row while `catalog_epoch` is unchanged: refused
    /// once the tree is dropped for `snap`.
    pub(crate) fn tree_arc(&self, id: u64, snap: &Snapshot) -> Result<HeldTree> {
        let catalog_epoch = self.catalog_epoch();
        let guard = self.clock.op_workers.enter_reclaim_epoch()?;
        let slot_id = id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        let entry = self.trees.get(slot_id, &guard).ok_or_else(|| no_tree(id))?;
        let dropped_at = entry.dropped_at.load(Ordering::Acquire);
        if !tree_seen_at(dropped_at, Some(snap.start)) {
            return Err(no_tree(id));
        }
        let (vtree, historical) = entry
            .clone_arc_at(Some(snap.start))
            .ok_or_else(|| no_tree(id))?;
        Ok(HeldTree {
            id,
            vtree,
            catalog_epoch,
            dropped_at,
            historical,
        })
    }

    /// Marks tree `id` as strictly lexicographical byte-ordered (e.g. a rowid table tree).
    pub fn mark_tree_byte_order(&self, id: u64) {
        let _ = self.with_tree(id, |t| {
            t.tree.mark_byte_order();
            Ok(())
        });
    }

    pub(super) fn page_free_list(&self) -> &Arc<PageFreeList> {
        &self.page_free_list
    }

    /// Currently available reclaimed pool pages awaiting reuse by future fresh tree builds.
    #[inline]
    #[must_use]
    pub fn reclaimed_pages(&self) -> usize {
        self.page_free_list.available()
    }

    /// Cumulative pool pages reclaimed back into the recycler across aborted/replaced builds.
    #[inline]
    #[must_use]
    pub fn total_reclaimed_pages(&self) -> u64 {
        self.page_free_list.reclaimed_total()
    }

    /// Cumulative pool pages reused from the recycler by subsequent fresh tree builds.
    #[inline]
    #[must_use]
    pub fn total_reused_pages(&self) -> u64 {
        self.page_free_list.reused_total()
    }

    /// Verifies every B-link structural invariant of live tree `id`.
    pub fn verify_tree_structure(&self, id: u64) -> Result<TreeStructureStats> {
        self.with_tree(id, |t| t.tree.verify_structure(&self.pool))
    }

    /// Begins a bottom-up [`FreshTreeBuilder`] build on empty tree `id` owned exclusively by
    /// `txn` until staged, committed, aborted, or dropped.
    pub fn begin_fresh_tree_build(&self, txn: &mut Txn, id: u64) -> Result<VFreshTreeSession<'_>> {
        txn.check_budget(&self.clock.budget)?;
        let (cmp, byte_order) = self.with_tree(id, |t| {
            t.claim_fresh_builder(&self.pool, txn.id, txn.start)?;
            Ok((t.tree.shared_comparator(), t.tree.is_byte_order()))
        })?;
        if let Err(err) = self.clock.writes_to(txn, id) {
            let _ = self.with_tree_or_dropped_unpinned(id, |t| t.release_fresh_builder(txn.id));
            return Err(err);
        }
        self.attach_trees(txn);
        match FreshTreeBuilder::with_hooks(
            &self.pool,
            cmp,
            byte_order,
            Some(&*self.page_free_list),
            Some(&self.clock.budget),
        ) {
            Ok(builder) => Ok(VFreshTreeSession {
                v: self,
                tree: id,
                txn_id: txn.id,
                builder: Some(builder),
                disarmed: false,
            }),
            Err(err) => {
                let _ = self.with_tree_or_dropped_unpinned(id, |t| t.release_fresh_builder(txn.id));
                Err(err)
            }
        }
    }

    /// Installs freshly recovered `new_root` onto tree `id` directly during crash recovery (no
    /// concurrent snapshots exist).
    pub(super) fn install_fresh_tree_plain(&self, id: u64, new_root: u64) -> Result<()> {
        let slot_id = id.checked_add(1).ok_or_else(|| no_tree(id))?;
        let _ddl = self.tree_ddl.lock();
        let entry = self
            .trees
            .get_live_unpinned(slot_id)
            .filter(|e| e.seen_at(None))
            .ok_or_else(|| no_tree(id))?;
        let new_vtree = entry
            .with_ref(|old| Ok(Arc::new(old.new_from_existing(new_root))))
            .ok_or_else(|| no_tree(id))??;
        entry.install_plain(new_vtree);
        self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn tree_published_after(&self, id: u64, start: Ts) -> bool {
        id.checked_add(1)
            .and_then(|slot_id| self.trees.get_initialized_unpinned(slot_id))
            .is_some_and(|entry| entry.published_at.load(Ordering::Acquire) > start)
    }

    /// Pre-allocates replacement [`VTree`]s and reserves slot/retirement vector capacities before
    /// logging the commit record so [`Versioned::install_prepared_fresh`] cannot fail after log.
    fn prepare_fresh_publishes(&self, txn: &Txn) -> Result<Vec<(u64, u64, Arc<VTree>)>> {
        if txn.staged_fresh.is_empty() {
            return Ok(Vec::new());
        }
        let mut prepared = Vec::new();
        prepared
            .try_reserve_exact(txn.staged_fresh.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        {
            let mut repls = self.pending_replacements.lock();
            repls
                .try_reserve(txn.staged_fresh.len())
                .map_err(|_| LimboError::OutOfMemory)?;
        }
        for staged in &txn.staged_fresh {
            let slot_id = staged
                .tree
                .checked_add(1)
                .ok_or_else(|| no_tree(staged.tree))?;
            let entry = self
                .trees
                .get_live_unpinned(slot_id)
                .filter(|e| e.seen_at(None))
                .ok_or_else(|| no_tree(staged.tree))?;
            entry.reserve_replaced()?;
            let new_vt = entry
                .with_ref(|old| {
                    if old.fresh_builder.load(Ordering::Acquire) != txn.id
                        || old.replaced_at.load(Ordering::Acquire) != 0
                    {
                        return Err(LimboError::WriteWriteConflict);
                    }
                    old.verify_empty_for_fresh_publish(&self.pool, true)?;
                    Ok(Arc::new(old.new_from_existing(staged.root_page)))
                })
                .ok_or_else(|| no_tree(staged.tree))??;
            prepared.push((staged.tree, slot_id, new_vt));
        }
        Ok(prepared)
    }

    /// Atomically installs prepared replacement [`VTree`]s at commit timestamp `ts` under
    /// `Clock::publish` before `visible` advances, releasing builder ownership and staging memory.
    fn install_prepared_fresh(&self, prepared: Vec<(u64, u64, Arc<VTree>)>, txn: &mut Txn, ts: Ts) {
        if prepared.is_empty() {
            return;
        }
        let mut repls = self.pending_replacements.lock();
        for (_tree, slot_id, new_vt) in prepared {
            if let Some(entry) = self.trees.get_live_unpinned(slot_id) {
                if let Some(old_vt) = entry.install_replaced(new_vt, ts) {
                    old_vt.release_fresh_builder(txn.id);
                    repls.push((slot_id, ts));
                }
            }
        }
        self.pending_replace_count
            .store(repls.len(), Ordering::Release);
        drop(repls);
        self.catalog_epoch.fetch_add(1, Ordering::AcqRel);

        let mut refunded = 0u64;
        for staged in txn.staged_fresh.drain(..) {
            refunded = refunded.saturating_add(staged.alloc_cap_charged);
            drop(staged.allocated_pages);
        }
        txn.staged_fresh = Vec::new();
        txn.page_free_list = None;
        if refunded > 0 {
            self.clock.budget.credit_budget().give(refunded);
        }
    }

    pub fn make_tree(&self, cmp: super::blink::Comparator) -> Result<u64> {
        let _ddl = self.tree_ddl.lock();
        let next = self.tree_slots.load(Ordering::Acquire);
        let id = u64::try_from(next).map_err(|_| LimboError::IntegerOverflow)?;
        let slot_id = id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        let vt = Arc::new(VTree::new(id, Tree::create(&self.pool, cmp)?));
        self.trees.insert(slot_id, TreeSlotEntry::new(vt))?;
        let new_slots = next.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        self.tree_slots.store(new_slots, Ordering::Release);
        self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
        Ok(id)
    }

    /// Recovery's replay of a tree made: an empty tree ordered by `cmp` under `id`, at or past the
    /// next (`AC-NS.2.5`). Ids between are of trees whose making failed before its record was
    /// durable: none of them is a tree.
    pub fn remake_tree(&self, id: u64, cmp: super::blink::Comparator) -> Result<()> {
        let _ddl = self.tree_ddl.lock();
        let cur_slots = self.tree_slots.load(Ordering::Acquire);
        let at = usize::try_from(id).map_err(|_| LimboError::IntegerOverflow)?;
        if at < cur_slots {
            return Err(LimboError::Corrupt(format!(
                "versioned storage: tree {id} made twice"
            )));
        }
        // Each id between was handed out by a making that took a page for its root, and a
        // making that fails stops the database's durability (the redo log's poison), so a gap
        // wider than the pool's frames is damage, refused.
        if at.saturating_sub(cur_slots) > self.pool.capacity() {
            return Err(LimboError::Corrupt(format!(
                "versioned storage: tree {id} made past every tree the pages could hold"
            )));
        }
        let slot_id = id.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        let tree = Tree::create(&self.pool, cmp)?;
        self.trees
            .insert(slot_id, TreeSlotEntry::new(Arc::new(VTree::new(id, tree))))?;
        let new_slots = at.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        self.tree_slots.store(new_slots, Ordering::Release);
        self.catalog_epoch.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Drops tree `id` for every snapshot, open or not (`AC-NS.2.5`): a tree no reader may have
    /// seen (recovery's replay, a making whose record failed).
    pub fn drop_tree(&self, id: u64) -> Result<()> {
        self.drop_tree_at(id, 0)
    }

    /// Drops tree `id` at commit timestamp `at` (`AC-NS.2.5`): `DropReady::mark`, then
    /// [`Versioned::dropped`].
    pub fn drop_tree_at(&self, id: u64, at: Ts) -> Result<()> {
        self.ready_drop(id)?.mark(at)?;
        self.dropped(id)
    }

    /// Readies tree `id`'s drop before its record is logged (`AC-NS.2.5`): refused (`no tree`)
    /// once the tree is dropped, with room made in `pending_drops` for its entry, so marking it
    /// dropped while the record publishes is refused nothing. A slot leaves `Live` only under
    /// `tree_ddl` (`reclaim_dropped_trees`), and only once dropped, so the entry stays.
    pub(super) fn ready_drop(&self, id: u64) -> Result<DropReady<'_>> {
        let slot_id = id.checked_add(1).ok_or_else(|| no_tree(id))?;
        let _ddl = self.tree_ddl.lock();
        let entry = self
            .trees
            .get_live_unpinned(slot_id)
            .filter(|e| e.seen_at(None))
            .ok_or_else(|| no_tree(id))?;
        self.pending_drops
            .lock()
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        Ok(DropReady {
            v: self,
            entry,
            slot_id,
        })
    }

    /// Whether a dropped tree waits for the snapshots older than its drop to close before its
    /// slot retires, or a retired slot waits for the operation epochs that may still read it:
    /// collection runs for either though no row has versions (`AC-NS.2.5`).
    #[inline]
    pub(crate) fn has_pending_drops(&self) -> bool {
        self.pending_drop_count.load(Ordering::Acquire) > 0
            || self.pending_replace_count.load(Ordering::Acquire) > 0
            || self.trees.pending_retired_count() > 0
            || self.escrow_trees_dropped()
            || self.escrow_rows_quiesced()
    }

    /// Whether a dropped tree's escrow rows are still in the registry, waiting for the low
    /// watermark to reach its drop ([`Versioned::forget_dropped_escrow`]).
    #[inline]
    fn escrow_trees_dropped(&self) -> bool {
        self.escrow
            .get()
            .is_some_and(|state| state.dropped_trees.load(Ordering::Acquire) > 0)
    }

    /// Whether any quiesced escrow rows await collection once `lwm` passes their `quiesced_at`.
    #[inline]
    fn escrow_rows_quiesced(&self) -> bool {
        self.escrow
            .get()
            .is_some_and(|state| state.quiesced_rows.load(Ordering::Acquire) > 0)
    }

    /// What follows tree `id`'s drop once its record is durable: its writers forgotten, and each
    /// dropped tree no open snapshot reads retired (`AC-NS.2.5`).
    pub(super) fn dropped(&self, id: u64) -> Result<()> {
        self.clock.forget_tree_writing(id);
        self.reclaim_dropped_trees()
    }

    /// Whether a transaction holds an escrow reservation on a registered row of tree `tree`.
    /// Visits the tree's registered columns, at most the escrow table's capacity.
    fn escrow_held_on(&self, tree: u64) -> Result<bool> {
        let Some(state) = self.escrow.get() else {
            return Ok(false);
        };
        let by_tree = state.keys.read();
        let Some(escrowed) = by_tree.get(&tree) else {
            return Ok(false);
        };
        for active in escrowed.rows.values() {
            for col in &active.columns {
                if state.table.slot(col.slot_id)?.holds_reservations() {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Retires dropped tree `tree`'s escrow slots ([`EscrowSlot::retire`]), so no reservation
    /// on them is taken or committed after the drop, and marks its registry rows dropped at
    /// `at`, the drop's timestamp, before `at` is published ([`DropReady::mark`]): a snapshot
    /// begun before it still reads them and its commit is still validated against their deltas
    /// until the low watermark reaches `at`, which takes them out of the registry
    /// ([`Versioned::forget_dropped_escrow`]).
    fn retire_escrow_tree(&self, tree: u64, at: Ts) -> Result<()> {
        let Some(state) = self.escrow.get() else {
            return Ok(());
        };
        let mut by_tree = state.keys.write();
        let Some(escrowed) = by_tree.get_mut(&tree) else {
            return Ok(());
        };
        for active in escrowed.rows.values() {
            for col in &active.columns {
                state.table.slot(col.slot_id)?.retire();
            }
        }
        if escrowed.quiesce_pending {
            escrowed.quiesce_pending = false;
            state.pending_quiesce_trees.fetch_sub(1, Ordering::AcqRel);
        }
        if escrowed.dropped_at.is_none() {
            escrowed.dropped_at = Some(at);
            state.dropped_trees.fetch_add(1, Ordering::AcqRel);
        }
        Ok(())
    }

    /// Takes out of the escrow registry every dropped tree's rows whose drop is at or before
    /// `low`, the low watermark collection retired dropped slots at: no open snapshot reads
    /// them. Gives their charge back to the budget. Visits the registry's trees, at most the
    /// escrow table's capacity, and only while one is dropped.
    fn forget_dropped_escrow(&self, low: Ts) -> Result<()> {
        let Some(state) = self
            .escrow
            .get()
            .filter(|state| state.dropped_trees.load(Ordering::Acquire) > 0)
        else {
            return Ok(());
        };
        let forgotten = |escrowed: &EscrowTree| escrowed.dropped_at.is_some_and(|at| at <= low);
        let mut by_tree = state.keys.write();
        let mut freed = 0u64;
        let mut trees = 0usize;
        let mut dropped_active = 0usize;
        let mut dropped_quiesced = 0usize;
        let mut dropped_pending = 0usize;
        for escrowed in by_tree.values().filter(|escrowed| forgotten(escrowed)) {
            freed = freed
                .checked_add(escrow_tree_bytes(escrowed)?)
                .ok_or(LimboError::IntegerOverflow)?;
            trees = trees.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            dropped_active = dropped_active
                .checked_add(escrowed.rows.len())
                .ok_or(LimboError::IntegerOverflow)?;
            dropped_quiesced = dropped_quiesced
                .checked_add(escrowed.quiesced.len())
                .ok_or(LimboError::IntegerOverflow)?;
            if escrowed.quiesce_pending {
                dropped_pending = dropped_pending
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
            }
        }
        by_tree.retain(|_, escrowed| !forgotten(escrowed));
        state.dropped_trees.fetch_sub(trees, Ordering::AcqRel);
        if dropped_active > 0 {
            state
                .active_rows
                .fetch_sub(dropped_active, Ordering::AcqRel);
        }
        if dropped_quiesced > 0 {
            state
                .quiesced_rows
                .fetch_sub(dropped_quiesced, Ordering::AcqRel);
        }
        if dropped_pending > 0 {
            state
                .pending_quiesce_trees
                .fetch_sub(dropped_pending, Ordering::AcqRel);
        }
        drop(by_tree);
        if freed > 0 {
            state.charged_bytes.fetch_sub(freed, Ordering::AcqRel);
            self.clock.budget.credit_budget().give(freed);
        }
        Ok(())
    }

    /// Whether tree `id`'s slot is retired: a drop no snapshot reads any longer (`AC-NS.2.5`).
    pub(crate) fn tree_retired(&self, id: u64) -> bool {
        id.checked_add(1)
            .and_then(|slot_id| self.trees.state(slot_id))
            .is_some_and(|state| {
                matches!(
                    state,
                    TreeSlotState::Dropping
                        | TreeSlotState::Dropped { .. }
                        | TreeSlotState::Reclaimed
                )
            })
    }

    /// Whether a transaction still open has changed a row of tree `id`, or holds an escrow
    /// reservation on one (§16.6): a drop then waits for it (`AC-NS.2.5`).
    pub fn open_changes(&self, id: u64) -> Result<bool> {
        if self.escrow_held_on(id)? {
            return Ok(true);
        }
        let guard = self.clock.op_workers.enter_reclaim_epoch()?;
        self.with_tree_pinned(id, None, &guard, |t| {
            if t.has_active_fresh_builder() {
                return Ok(true);
            }
            for shard in &t.heads {
                for head in shard.read().values() {
                    if matches!(
                        self.clock.resolve_pinned(head.writer_id(), &guard)?,
                        Writer::Open(_)
                    ) {
                        return Ok(true);
                    }
                }
            }
            for shard in &t.open_inline {
                if shard.count.load(Ordering::Acquire) == 0 {
                    continue;
                }
                for entry in shard.entries.lock().iter() {
                    if matches!(
                        self.clock.resolve_pinned(entry.txn_id, &guard)?,
                        Writer::Open(_)
                    ) {
                        return Ok(true);
                    }
                }
            }
            Ok(false)
        })
    }

    /// Clears the versions on every tree's cells, dropping removed rows' (recovery, which starts
    /// with no heads: each cell is every snapshot's).
    pub fn clear_versions(&self, d: &mut Descender) -> Result<()> {
        for t in &self.live() {
            t.tree.clear_versions(&self.pool, d)?;
        }
        Ok(())
    }

    /// Every tree's rows whose cell isn't their version as of `ts`, with that version (decision 7).
    pub fn corrections(&self, ts: Ts) -> Result<Vec<Op>> {
        let mut out = Vec::new();
        let live = self.live();
        for t in &live {
            t.corrections(&self.pool, &self.clock, ts, &mut out)?;
        }
        self.escrow_corrections(&live, ts, &mut out)?;
        Ok(out)
    }

    /// Lists each escrowed row of `live` as of `ts` with its escrow columns holding their values
    /// as of `ts` (§16.6): its cell holds the value its column held when registered, so the
    /// checkpoint at `ts` carries the row whole and a recovery replays only the deltas committed
    /// after `ts` ([`VTree::apply_plain`]). A row listed already (its cell is not its version as
    /// of `ts`) has that listed version patched; a row absent as of `ts` is not listed.
    fn escrow_corrections(&self, live: &[Arc<VTree>], ts: Ts, out: &mut Vec<Op>) -> Result<()> {
        let Some(state) = self.escrow.get() else {
            return Ok(());
        };
        let by_tree = state.keys.read();
        if by_tree.is_empty() {
            return Ok(());
        }
        let mut listed: FxHashMap<(u64, &[u8]), usize> = FxHashMap::default();
        for (at, op) in out.iter().enumerate() {
            let (tree, key) = match op {
                Op::Put { tree, key, .. } | Op::Remove { tree, key } => (*tree, key.as_slice()),
                Op::Made { .. }
                | Op::Dropped { .. }
                | Op::Ordered { .. }
                | Op::Header(_)
                | Op::EpochSeal { .. }
                | Op::EscrowAdd { .. } => continue,
            };
            if let Some((held, _)) = by_tree
                .get(&tree)
                .and_then(|escrowed| escrowed.rows.get_key_value(key))
            {
                listed.insert((tree, held.as_slice()), at);
            }
        }
        let mut d = Descender::new();
        for t in live {
            let Some(escrowed) = by_tree.get(&t.id) else {
                continue;
            };
            for (key, active) in &escrowed.rows {
                let at = listed.get(&(t.id, key.as_slice())).copied();
                let row = match at.and_then(|at| out.get(at)) {
                    Some(Op::Put { value, .. }) => Some(value.clone()),
                    Some(_) => None,
                    None => t.tree.read_cell(&self.pool, &mut d, key, |cell, _| {
                        let value = cell.filter(|c| !c.flags.removed).map(|c| c.value.to_vec());
                        Ok(Some((value, false)))
                    })?,
                };
                let Some(mut row) = row else {
                    continue;
                };
                for col in &active.columns {
                    let value = state.table.slot(col.slot_id)?.value_at(ts)?;
                    row = escrow_bamboo::patch_record_int_column(&row, col.col_idx, |_| Ok(value))?;
                }
                match at.and_then(|at| out.get_mut(at)) {
                    Some(Op::Put { value, .. }) => *value = row,
                    _ => out.push(Op::Put {
                        tree: t.id,
                        key: key.clone(),
                        value: row,
                    }),
                }
            }
        }
        Ok(())
    }

    /// Lock-free lookup returning a cloned `Arc<VTree>` for callers that retain a tree handle.
    pub fn tree(&self, id: u64) -> Result<Arc<VTree>> {
        let slot_id = id.checked_add(1).ok_or_else(|| no_tree(id))?;
        let guard = self.clock.op_workers.enter_reclaim_epoch()?;
        self.trees
            .get(slot_id, &guard)
            .filter(|entry| entry.seen_at(None))
            .and_then(TreeSlotEntry::clone_arc)
            .ok_or_else(|| no_tree(id))
    }

    /// Flushes any buffered [`TxnArena`] mutations (`put_buffered`, `remove_buffered`,
    /// `set_header`) into the versioned B-link trees and `txn.redo` before validation & commit.
    fn flush_buffered_arena(&self, txn: &mut Txn, d: &mut Descender) -> Result<()> {
        if !txn.arena.as_ref().is_some_and(|a| !a.writes().is_empty()) {
            return Ok(());
        }
        // A header buffered before a savepoint rolled back carries an OID older than one the
        // transaction already handed out (S1.5.4): the flushed `Op::Header` never goes below it.
        let oid_floor = txn.pg_next_oid_high_water();
        let Some(arena) = txn.arena.take() else {
            return Ok(());
        };
        let res = (|| -> Result<()> {
            for w in arena.writes() {
                let key = arena.write_key(w).ok_or_else(|| {
                    LimboError::Corrupt("versioned storage: arena key slice out of bounds".into())
                })?;
                let val = arena.write_value(w).ok_or_else(|| {
                    LimboError::Corrupt("versioned storage: arena value slice out of bounds".into())
                })?;
                match w.kind() {
                    WriteKind::Put => {
                        self.refuse_escrowed_write(w.tree(), key)?;
                        self.with_current_tree_unpinned(w.tree(), |t| {
                            t.set(&self.pool, d, &self.clock, txn, key, val)
                        })?;
                    }
                    WriteKind::Remove => {
                        self.refuse_escrowed_write(w.tree(), key)?;
                        self.with_current_tree_unpinned(w.tree(), |t| {
                            let _ = t.delete(&self.pool, d, &self.clock, txn, key)?;
                            Ok(())
                        })?;
                    }
                    WriteKind::HeaderUpdate => {
                        let meta = HeaderMetadata::decode(val)?.with_monotonic_oid(oid_floor);
                        let op_len = redo::header_encoded_len();
                        let cb = self.clock.budget.credit_budget();
                        let mut payer = CreditPayer {
                            lease: &mut txn.credit_lease,
                            budget: cb,
                        };
                        let _ = txn
                            .redo
                            .prepare_grow(op_len, &mut payer, &mut txn.charged)?;
                        txn.redo.push_header_unchecked_cap(meta)?;
                    }
                }
            }
            Ok(())
        })();
        txn.arena = Some(arena);
        res
    }

    /// Commits `txn`: its changes visible to every snapshot from its timestamp on, which it
    /// returns; its versions then name the timestamp, not the transaction. A commit that fails is
    /// rolled back.
    pub fn commit(&self, txn: Txn, d: &mut Descender) -> Result<Ts> {
        self.commit_logged(txn, d, |_| Ok(()), |_, _, ()| Ok(()))
    }

    /// [`Versioned::commit`], running `prepare` off-lock BEFORE acquiring `Clock::publish` (after
    /// flushing buffered arena writes and `put_back_unwritten`), then passing the timestamp,
    /// encoded [`RedoBuf`], and prepared state to `log` under the publish lock
    /// (`docs/design/engine.md §16.1`). A failure in flush, `prepare`, validation, or `log` rolls
    /// `txn` back.
    pub fn commit_logged<P>(
        &self,
        mut txn: Txn,
        d: &mut Descender,
        prepare: impl FnOnce(&RedoBuf) -> Result<P>,
        log: impl FnOnce(Ts, &RedoBuf, P) -> Result<()>,
    ) -> Result<Ts> {
        self.commit_logged_inner(
            &mut txn,
            d,
            CommitInnerOpts {
                recycle: ScratchRecycle::Drop,
                scratch_out: None,
                defer_visible: false,
            },
            prepare,
            |prepared| CommitLogTarget::Custom { prepared, log },
        )
        .map(|(ts, _)| ts)
    }

    /// [`Versioned::commit_logged`], additionally returning the warmed [`TxnScratch`] bundle (on
    /// commit success) for connection-level reuse across transactions.
    pub fn commit_logged_returning_scratch<P>(
        &self,
        mut txn: Txn,
        d: &mut Descender,
        prepare: impl FnOnce(&RedoBuf) -> Result<P>,
        log: impl FnOnce(Ts, &RedoBuf, P) -> Result<()>,
    ) -> Result<(Ts, Option<TxnScratch>)> {
        let mut scratch = None;
        let (ts, _) = self.commit_logged_inner(
            &mut txn,
            d,
            CommitInnerOpts {
                recycle: ScratchRecycle::Extract,
                scratch_out: Some(&mut scratch),
                defer_visible: false,
            },
            prepare,
            |prepared| CommitLogTarget::Custom { prepared, log },
        )?;
        Ok((ts, scratch))
    }

    /// In-place [`Versioned::commit_logged`] operating directly on `&mut Txn` per `recycle`.
    pub(crate) fn commit_logged_in_place<P>(
        &self,
        txn: &mut Txn,
        d: &mut Descender,
        recycle: ScratchRecycle,
        scratch_out: Option<&mut Option<TxnScratch>>,
        prepare: impl FnOnce(&RedoBuf) -> Result<P>,
        log: impl FnOnce(Ts, &RedoBuf, P) -> Result<()>,
    ) -> Result<Ts> {
        self.commit_logged_inner(
            txn,
            d,
            CommitInnerOpts {
                recycle,
                scratch_out,
                defer_visible: false,
            },
            prepare,
            |prepared| CommitLogTarget::Custom { prepared, log },
        )
        .map(|(ts, _)| ts)
    }

    /// Unified redo-only commit entry into [`Versioned::commit_logged_inner`]: executes the exact
    /// same validation, catalog check, `kept`, status publish, redo append, stamping, and `forget`
    /// pipeline, sequencing non-conflicting commits via the epoch-packed parallel path and
    /// read-validating commits via the built-in flat combiner (`AC-NS.2.1`).
    #[inline]
    pub(crate) fn commit_logged_fast_in_place<'a>(
        &self,
        txn: &mut Txn,
        d: &mut Descender,
        opts: FastCommitOpts,
        scratch_out: Option<&mut Option<TxnScratch>>,
        redo: &'a Arc<Redo>,
        prepare: impl FnOnce(&RedoBuf) -> Result<(PreparedFrame, FastRedoPayload<'a>)>,
    ) -> Result<(Ts, LaneId)> {
        let FastCommitOpts {
            recycle,
            defer_visible,
            fixed_lane,
        } = opts;
        let (ts, lane) = self.commit_logged_inner(
            txn,
            d,
            CommitInnerOpts {
                recycle,
                scratch_out,
                defer_visible,
            },
            prepare,
            move |(frame, payload)| {
                CommitLogTarget::<(), fn(Ts, &RedoBuf, ()) -> Result<()>>::RedoFast {
                    redo,
                    fixed_lane,
                    frame,
                    payload,
                }
            },
        )?;
        let lane = lane.unwrap_or_else(|| fixed_lane.unwrap_or_else(|| redo.route_lane(ts)));
        Ok((ts, lane))
    }

    /// Validates, logs/fences, and publishes ONE commit under caller-held `Clock::publish` +
    /// `recent` write lock (shared by both single/custom commits and flat-combined micro-batches
    /// so every commit in Amphora obeys the exact same `AC-NS.2.1` strict-serializability proof).
    fn publish_one_commit_locked(
        &self,
        input: PublishCommitInput<'_>,
        ctx: &mut PublishBatchCtx<'_>,
        occ_txn: Option<&Txn>,
        log_fn: impl FnOnce(Ts) -> Result<()>,
    ) -> Result<Ts> {
        let PublishCommitInput {
            txn_id,
            start,
            schema_seen,
            eff_validation,
            has_changes,
            changes_catalog,
            overflow,
            rowid_trees,
            reads,
            read_bytes,
            prepared_writes,
            whole_write_trees,
            txn_write_mask,
        } = input;
        let ts = ctx
            .batch_ts
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        if ts >= TX || ts >= STATUS_PENDING_BIT {
            reads.clear();
            *ctx.batch_freed = ctx.batch_freed.saturating_add(read_bytes);
            return Err(LimboError::IntegerOverflow);
        }
        // A writer whose schema checks came before the catalog's newest change wrote against
        // an older one (lane g7s2-17; its limit, lane g7s2-19, `Txn::schema_seen_by`):
        // checked and moved under this lock, so none slips between.
        if has_changes && self.catalog.changed_at.load(Ordering::Acquire) > schema_seen {
            reads.clear();
            *ctx.batch_freed = ctx.batch_freed.saturating_add(read_bytes);
            return Err(LimboError::SchemaConflict);
        }
        let vmeta = ValidateMeta {
            eff_validation,
            start,
            has_changes,
        };
        let pre = PreValidate {
            after_ts: start,
            out_first: None,
            in_last: None,
        };
        let out_first = match self.validate_incremental_meta(
            ValidateIncrementalCtx {
                vmeta,
                reads,
                txn_writes: WriteSetView {
                    writes: prepared_writes.as_slice(),
                    whole_trees: whole_write_trees,
                    tree_mask: txn_write_mask,
                },
                recent: ctx.recent,
                occ_txn,
                parallel_max_ts: ctx.parallel_max_ts,
                pre,
            },
            ctx.descender,
        ) {
            Ok(out_first) => out_first,
            Err(e) => {
                if matches!(e, LimboError::SerializationFailure)
                    && !has_changes
                    && self.clock.hot_keys().is_some()
                {
                    let now = Instant::now();
                    for (tree, key) in &reads.points {
                        self.clock.observe_hot_key_conflict(*tree, key, Some(now));
                    }
                }
                reads.clear();
                *ctx.batch_freed = ctx.batch_freed.saturating_add(read_bytes);
                return Err(e);
            }
        };
        if has_changes && !rowid_trees.is_empty() {
            for &(tree_id, _) in rowid_trees {
                let already_ok = ctx.validated_tree == Some(tree_id)
                    && self.catalog_epoch.load(Ordering::Acquire) == ctx.batch_cat_epoch;
                if !already_ok {
                    if let Err(e) = self.with_tree_or_dropped_unpinned(tree_id, |_| {}) {
                        reads.clear();
                        *ctx.batch_freed = ctx.batch_freed.saturating_add(read_bytes);
                        return Err(e);
                    }
                    if self.catalog_epoch.load(Ordering::Acquire) == ctx.batch_cat_epoch {
                        ctx.validated_tree = Some(tree_id);
                    }
                }
            }
        }
        let kept = self.kept_meta(
            vmeta,
            reads,
            prepared_writes,
            whole_write_trees,
            KeptCommitMeta {
                write_tree_mask: txn_write_mask,
                read_bytes,
                ts,
                out_first,
            },
            ctx.batch_freed,
        )?;
        if let Err(e) = log_fn(ts) {
            if let Some(c) = kept {
                let charge_bytes = c.charge_bytes;
                drop(c);
                *ctx.batch_freed = ctx.batch_freed.saturating_add(charge_bytes);
            }
            return Err(e);
        }
        if let Err(e) = self.clock.mark_committed_status_raw(txn_id, overflow, ts) {
            if let Some(c) = kept {
                let charge_bytes = c.charge_bytes;
                drop(c);
                *ctx.batch_freed = ctx.batch_freed.saturating_add(charge_bytes);
            }
            return Err(e);
        }
        if let Some(c) = kept {
            ctx.recent.push_back(c);
        }
        if out_first.is_some() {
            self.clock.record_out_first(ts);
        }
        // Moved only here, under the publish lock, where timestamps rise.
        if changes_catalog {
            self.catalog.changed_at.store(ts, Ordering::Release);
        }
        if has_changes && !rowid_trees.is_empty() {
            for &(tree_id, max_touched) in rowid_trees {
                if let Some(max_touched) = max_touched {
                    if let Some((_, existing)) = ctx
                        .committed_rowids
                        .iter_mut()
                        .find(|(tid, _)| *tid == tree_id)
                    {
                        if max_touched > *existing {
                            *existing = max_touched;
                        }
                    } else {
                        ctx.committed_rowids.push((tree_id, max_touched));
                    }
                }
            }
        }
        *ctx.batch_ts = ts;
        Ok(ts)
    }

    fn apply_committed_rowids(&self, committed_rowids: &[(u64, i64)]) {
        for &(tree_id, max_touched) in committed_rowids {
            let _ = self.with_tree_or_dropped_unpinned(tree_id, |t| {
                t.note_committed_rowid(max_touched);
            });
        }
    }

    fn publish_one_fast_req_locked(
        &self,
        req: &mut FastPublishReq,
        slot_idx: Option<usize>,
        ctx: &mut PublishBatchCtx<'_>,
    ) -> Result<(Ts, LaneId, usize)> {
        let mut chosen_lane = req
            .fixed_lane
            .unwrap_or_else(|| req.redo.route_lane(*ctx.batch_ts));
        let mut chosen_turn = 0usize;
        let redo = &req.redo;
        let fixed_lane = req.fixed_lane;
        let ts = self.publish_one_commit_locked(
            PublishCommitInput {
                txn_id: req.txn_id,
                start: req.start,
                schema_seen: req.schema_seen,
                eff_validation: req.eff_validation,
                has_changes: req.has_changes,
                changes_catalog: req.changes_catalog,
                overflow: None,
                rowid_trees: &req.rowid_trees,
                reads: &mut req.reads,
                read_bytes: req.read_bytes,
                prepared_writes: &mut req.prepared_writes,
                whole_write_trees: &[],
                txn_write_mask: req.write_tree_mask,
            },
            ctx,
            None,
            |ts| {
                redo.usable()?;
                let lane = fixed_lane.unwrap_or_else(|| redo.route_lane(ts));
                let turn = redo.current_turn();
                chosen_lane = lane;
                chosen_turn = turn;
                let _ = redo.begin_in_flight(slot_idx, ts);
                Ok(())
            },
        )?;
        Ok((ts, chosen_lane, chosen_turn))
    }

    fn publish_inline_slot_locked(
        &self,
        slot: &CommitSlot,
        slot_idx: usize,
        redo: &Redo,
        ctx: &mut PublishBatchCtx<'_>,
    ) -> Result<(Ts, LaneId, usize)> {
        let txn_id = slot.inline_txn_id.load(Ordering::Relaxed);
        let start = slot.inline_start.load(Ordering::Relaxed);
        let schema_seen = slot.inline_schema_seen.load(Ordering::Relaxed);
        let tree_id = slot.inline_tree_id.load(Ordering::Relaxed);
        let key_words = slot.inline_key_words.load(Ordering::Relaxed);
        let rowid_max = slot.inline_rowid_max.load(Ordering::Relaxed);
        let meta = slot.inline_meta.load(Ordering::Relaxed);
        let (key_len, eff_validation, has_rowid_tree, has_rowid_max, fixed_lane) =
            unpack_inline_meta(meta);
        let key_raw = key_words.to_ne_bytes();
        let key_slice = key_raw.get(..key_len).unwrap_or(&[]);
        let mut prepared_writes = KeptWrites::One((tree_id, ReadKey::from_slice(key_slice)));
        let mut empty_reads = Reads::default();
        let rowid_buf = [(tree_id, if has_rowid_max { Some(rowid_max) } else { None })];
        let rowid_slice: &[(u64, Option<i64>)] = if has_rowid_tree { &rowid_buf } else { &[] };
        let mut chosen_lane = fixed_lane.unwrap_or_else(|| redo.route_lane(*ctx.batch_ts));
        let mut chosen_turn = 0usize;
        let ts = self.publish_one_commit_locked(
            PublishCommitInput {
                txn_id,
                start,
                schema_seen,
                eff_validation,
                has_changes: true,
                changes_catalog: false,
                overflow: None,
                rowid_trees: rowid_slice,
                reads: &mut empty_reads,
                read_bytes: 0,
                prepared_writes: &mut prepared_writes,
                whole_write_trees: &[],
                txn_write_mask: tree_bit(tree_id),
            },
            ctx,
            None,
            |ts| {
                redo.usable()?;
                let lane = fixed_lane.unwrap_or_else(|| redo.route_lane(ts));
                let turn = redo.current_turn();
                chosen_lane = lane;
                chosen_turn = turn;
                let _ = redo.begin_in_flight(Some(slot_idx), ts);
                Ok(())
            },
        )?;
        Ok((ts, chosen_lane, chosen_turn))
    }

    fn drain_combiner_slots(&self) {
        let mut active_guard = CombinerActiveGuard {
            combiner: &self.combiner,
            held: true,
        };
        // One drain sweeps the pending-slot word once: it hands the combiner role off when a slot it
        // already served this drain submits again (every committer then waiting has been served)
        // or it has served a full word of requests, unless a committer is parked on it.
        let mut served_slots = 0u64;
        let mut served = 0usize;
        let mut swept = false;
        loop {
            let mut mask = self.combiner.pending_mask.swap(0, Ordering::SeqCst);
            let mut overflow_jobs: Vec<FastPublishReq> =
                if self.combiner.overflow_nonempty.load(Ordering::Acquire) {
                    let mut ov = self.combiner.overflow.lock();
                    self.combiner
                        .overflow_nonempty
                        .store(false, Ordering::Release);
                    std::mem::take(&mut *ov)
                } else {
                    Vec::new()
                };

            if mask == 0 && overflow_jobs.is_empty() {
                active_guard.release();
                // Dekker fence: `combiner_active = false` (SeqCst) happened-before reading
                // `pending_mask` / `overflow_nonempty` (SeqCst).
                if self.combiner.has_pending_work()
                    && (!swept || self.combiner.parked_count.load(Ordering::SeqCst) > 0)
                    && self
                        .combiner
                        .combiner_active
                        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    active_guard.held = true;
                    continue;
                }
                return;
            }
            swept = swept || mask & served_slots != 0;
            served_slots |= mask;
            served = served
                .saturating_add(usize::try_from(mask.count_ones()).unwrap_or(COMBINER_SLOTS))
                .saturating_add(overflow_jobs.len());
            swept = swept || served >= COMBINER_SLOTS;

            let mut slot_indices = [0u8; COMBINER_SLOTS];
            let mut slot_count = 0usize;
            while mask != 0 {
                let idx = usize::try_from(mask.trailing_zeros()).unwrap_or(0);
                mask &= mask.wrapping_sub(1);
                if let Some(entry) = slot_indices.get_mut(slot_count) {
                    *entry = u8::try_from(idx).unwrap_or(0);
                    slot_count = slot_count.saturating_add(1);
                }
            }
            if slot_count == 0 && overflow_jobs.is_empty() {
                continue;
            }

            let mut ok_results = [(0u8, 0u64, 0u64); COMBINER_SLOTS];
            let mut ok_count = 0usize;
            let mut err_results: SmallVec<[(usize, LimboError); 4]> = SmallVec::new();
            let mut overflow_results: Vec<Result<(Ts, LaneId, usize)>> = if overflow_jobs.is_empty()
            {
                Vec::new()
            } else {
                Vec::with_capacity(overflow_jobs.len())
            };
            let cached_redo = self.combiner.cached_redo.get();

            // Timed from when the pass holds the publish locks, so a wait for them (a checkpoint's)
            // never stretches how long committers spin.
            let pass_start;
            let batch_freed = {
                let (_pub_guard, last) = self.clock.lock_publish_exclusive();
                let mut recent = self.recent.write();
                pass_start = Instant::now();
                let parallel_max_ts = if self.clock.any_parallel.load(Ordering::Acquire) {
                    self.clock.parallel_max_ts()
                } else {
                    0
                };
                let mut batch_freed = self.let_go_accum(&mut recent, parallel_max_ts);
                let batch_count = slot_count.saturating_add(overflow_jobs.len());
                let need_batch = u64::try_from(batch_count)
                    .unwrap_or(0)
                    .saturating_mul(u64::try_from(size_of::<Committed>()).unwrap_or(0));
                if batch_freed < need_batch {
                    let shortfall = need_batch.saturating_sub(batch_freed);
                    if self
                        .clock
                        .budget
                        .credit_budget()
                        .take("kept commits batch", shortfall)
                        .is_ok()
                    {
                        batch_freed = batch_freed.saturating_add(shortfall);
                    }
                }
                let mut batch_ts = last;
                let mut committed_rowids: SmallVec<[(u64, i64); 8]> = SmallVec::new();
                let mut fallback_redo: Option<Arc<Redo>> = None;
                let batch_cat_epoch = self.catalog_epoch.load(Ordering::Acquire);
                let mut batch_descender = Descender::new();
                {
                    let mut ctx = PublishBatchCtx {
                        batch_ts: &mut batch_ts,
                        recent: &mut recent,
                        committed_rowids: &mut committed_rowids,
                        batch_freed: &mut batch_freed,
                        batch_cat_epoch,
                        validated_tree: None,
                        parallel_max_ts,
                        descender: &mut batch_descender,
                    };
                    for &idx_u8 in slot_indices.get(..slot_count).unwrap_or(&[]) {
                        let idx = usize::from(idx_u8);
                        let Some(slot) = self.combiner.slots.get(idx) else {
                            continue;
                        };
                        let res = if slot.is_inline.load(Ordering::Acquire) {
                            if let Some(redo) = cached_redo {
                                self.publish_inline_slot_locked(slot, idx, redo, &mut ctx)
                            } else {
                                Err(LimboError::InternalError(
                                    "versioned storage: missing cached redo for inline slot".into(),
                                ))
                            }
                        } else if let Some(mut req) = slot.req.lock().take() {
                            let res =
                                self.publish_one_fast_req_locked(&mut req, Some(idx), &mut ctx);
                            if res.is_ok() && cached_redo.is_none() && fallback_redo.is_none() {
                                fallback_redo = Some(Arc::clone(&req.redo));
                            }
                            res
                        } else {
                            continue;
                        };
                        match res {
                            Ok((ts, lane, turn)) => {
                                if let Some(out) = ok_results.get_mut(ok_count) {
                                    *out = (idx_u8, ts, pack_lane_turn(lane, turn));
                                    ok_count = ok_count.saturating_add(1);
                                }
                            }
                            Err(e) => err_results.push((idx, e)),
                        }
                    }
                    for req in &mut overflow_jobs {
                        let res = self.publish_one_fast_req_locked(req, None, &mut ctx);
                        if res.is_ok() && cached_redo.is_none() && fallback_redo.is_none() {
                            fallback_redo = Some(Arc::clone(&req.redo));
                        }
                        overflow_results.push(res);
                    }
                }
                if !committed_rowids.is_empty() {
                    self.apply_committed_rowids(&committed_rowids);
                }
                if batch_ts > last {
                    if let Some(redo) = cached_redo.map(Arc::as_ref).or(fallback_redo.as_deref()) {
                        redo.note_published(batch_ts);
                    }
                    self.clock.epoch_base.store(batch_ts, Ordering::Release);
                    self.clock.visible.store(batch_ts, Ordering::Release);
                }
                batch_freed
            };
            if batch_freed > 0 {
                self.clock.budget.credit_budget().give(batch_freed);
            }

            let mut parked_slots: SmallVec<[usize; 32]> = SmallVec::new();
            for &(idx_u8, ts, packed) in ok_results.get(..ok_count).unwrap_or(&[]) {
                let idx = usize::from(idx_u8);
                if let Some(slot) = self.combiner.slots.get(idx) {
                    if slot.deliver_ok_packed_deferred_wake(ts, packed) {
                        parked_slots.push(idx);
                    }
                }
            }
            for (idx, e) in err_results {
                if let Some(slot) = self.combiner.slots.get(idx) {
                    if slot.deliver_err_deferred_wake(e) {
                        parked_slots.push(idx);
                    }
                }
            }
            for (req, res) in overflow_jobs.into_iter().zip(overflow_results) {
                if let Some(waiter) = req.waiter {
                    waiter.deliver(WaiterOutcome { result: res });
                }
            }
            self.combiner.pass_nanos.store(
                u64::try_from(pass_start.elapsed().as_nanos()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            let done_combining = !parked_slots.is_empty()
                || (swept && self.combiner.parked_count.load(Ordering::Acquire) == 0);
            if done_combining {
                active_guard.release();
                for idx in parked_slots {
                    if let Some(slot) = self.combiner.slots.get(idx) {
                        slot.wake_if_parked();
                    }
                }
                if self.combiner.has_pending_work()
                    && self.combiner.parked_count.load(Ordering::SeqCst) > 0
                    && self
                        .combiner
                        .combiner_active
                        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    active_guard.held = true;
                    continue;
                }
                return;
            }
        }
    }

    fn wait_combiner_slot(&self, idx: usize) -> Result<(Ts, LaneId, usize)> {
        let slot = self.combiner.slots.get(idx).ok_or_else(|| {
            LimboError::InternalError("versioned storage: invalid combiner slot".into())
        })?;
        let read_done = |slot: &CommitSlot| -> Result<(Ts, LaneId, usize)> {
            let ts = slot.result_ts.load(Ordering::Relaxed);
            if ts != 0 {
                let (lane, turn) = unpack_lane_turn(slot.lane_turn.load(Ordering::Relaxed));
                slot.state.store(SLOT_IDLE, Ordering::Release);
                Ok((ts, lane, turn))
            } else {
                let err = slot.err.lock().take().unwrap_or_else(|| {
                    LimboError::InternalError("versioned storage: missing combiner error".into())
                });
                slot.state.store(SLOT_IDLE, Ordering::Release);
                Err(err)
            }
        };
        loop {
            let deadline = self.combiner.spin_deadline();
            let mut spin = 0usize;
            loop {
                if slot.state.load(Ordering::Acquire) == SLOT_DONE {
                    return read_done(slot);
                }
                if (spin & 63) == 63 {
                    if !self.combiner.combiner_active.load(Ordering::Acquire)
                        && self
                            .combiner
                            .combiner_active
                            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok()
                    {
                        self.drain_combiner_slots();
                        if slot.state.load(Ordering::Acquire) == SLOT_DONE {
                            return read_done(slot);
                        }
                    }
                    if CommitCombiner::spin_expired(deadline) {
                        break;
                    }
                }
                std::hint::spin_loop();
                spin = spin.wrapping_add(1);
            }

            let mut guard = slot.park_lock.lock();
            if slot.state.load(Ordering::Acquire) == SLOT_DONE {
                drop(guard);
                return read_done(slot);
            }
            self.combiner.parked_count.fetch_add(1, Ordering::SeqCst);
            if slot
                .state
                .compare_exchange(
                    SLOT_SUBMITTED,
                    SLOT_PARKED,
                    Ordering::SeqCst,
                    Ordering::Acquire,
                )
                .is_err()
            {
                self.combiner.parked_count.fetch_sub(1, Ordering::SeqCst);
                continue;
            }
            if !self.combiner.combiner_active.load(Ordering::SeqCst) {
                let became = slot
                    .state
                    .compare_exchange(
                        SLOT_PARKED,
                        SLOT_SUBMITTED,
                        Ordering::SeqCst,
                        Ordering::Acquire,
                    )
                    .is_ok();
                self.combiner.parked_count.fetch_sub(1, Ordering::SeqCst);
                drop(guard);
                if became
                    && self
                        .combiner
                        .combiner_active
                        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                {
                    self.drain_combiner_slots();
                }
                continue;
            }
            slot.cv.wait(&mut guard);
            self.combiner.parked_count.fetch_sub(1, Ordering::SeqCst);
            if slot.state.load(Ordering::Acquire) == SLOT_DONE {
                drop(guard);
                return read_done(slot);
            }
        }
    }

    fn commit_logged_inner<'a, P, F, M>(
        &self,
        txn: &mut Txn,
        d: &mut Descender,
        opts: CommitInnerOpts<'_>,
        prepare: impl FnOnce(&RedoBuf) -> Result<P>,
        make_target: impl FnOnce(P) -> CommitLogTarget<'a, M, F>,
    ) -> Result<(Ts, Option<LaneId>)>
    where
        F: FnOnce(Ts, &RedoBuf, M) -> Result<()>,
    {
        let CommitInnerOpts {
            recycle,
            scratch_out,
            defer_visible,
        } = opts;
        txn.check_budget(&self.clock.budget)?;
        if let Err(e) = self.flush_buffered_arena(txn, d) {
            self.abort_in_place(txn, d, ScratchRecycle::Drop)?;
            return Err(e);
        }
        if let Err(e) = self.put_back_unwritten(txn, d) {
            self.abort_in_place(txn, d, ScratchRecycle::Drop)?;
            return Err(e);
        }
        let prepared = match prepare(&txn.redo) {
            Ok(p) => p,
            Err(e) => {
                self.abort_in_place(txn, d, ScratchRecycle::Drop)?;
                return Err(e);
            }
        };
        if (!txn.changed.is_empty() || txn.holds_escrow() || !txn.staged_fresh.is_empty())
            && self.catalog.changed_at.load(Ordering::Acquire) > txn.schema_seen
        {
            drop(prepared);
            self.abort_in_place(txn, d, ScratchRecycle::Drop)?;
            return Err(LimboError::SchemaConflict);
        }
        let eff_validation = self.validation_of(txn);
        let has_reads = !txn.reads.is_empty() || txn.reads.lost;
        let (mut reads, read_bytes) = if has_reads {
            let mut reads = std::mem::take(&mut txn.reads);
            // The reads' charge moves to the kept commit, or is released on abort / FWW pruning.
            let mut read_bytes = std::mem::take(&mut txn.read_bytes);

            // First-Writer-Wins subsumption at commit time (`AC-NS.2.1`): after all savepoint
            // rollbacks are finalized, any point read of `(tree, k)` that this transaction ALSO
            // wrote via `VTree::take` cannot have an incoming `rw`-edge from an earlier concurrent
            // writer (FWW already verified `newest <= txn.start`) nor an outgoing `rw`-edge with a
            // later concurrent writer (FWW rejects any later concurrent write to `k`). Pruning
            // subsumed point reads off-lock eliminates redundant `recent` scans and enables
            // lock-free parallel commit sequencing. Both lists are in access order and a statement
            // writes a key after it reads it, so one pass over each settles it in O(reads +
            // writes): a read not met in that order is kept, never pruned wrongly.
            if !txn.changed.is_empty()
                && !reads.lost
                && reads.spans.is_empty()
                && !reads.points.is_empty()
            {
                let mut writes = txn.changed.iter().peekable();
                let all_subsumed = reads.points.iter().all(|(rt, rk)| {
                    while let Some((wt, wk)) = writes.peek() {
                        if wt == rt && wk.as_slice() == rk.as_slice() {
                            return true;
                        }
                        writes.next();
                    }
                    false
                });
                if all_subsumed {
                    reads.clear();
                    if read_bytes > 0 {
                        txn.release_credit(read_bytes);
                        read_bytes = 0;
                    }
                }
            }

            if reads.is_empty() && !reads.lost {
                // Nothing read is kept: the emptied `Reads` buffers and what is left of
                // `read_bytes` (the capacity a scratch's `reads` and `trees` kept, unless the
                // subsumption above released it) go back to `txn` for `finish_buffers`, and
                // `parallel_eligible` sees no read bytes. `locked` is charged apart, never here.
                txn.reads = reads;
                txn.read_bytes = read_bytes;
                (Reads::default(), 0)
            } else {
                // Validation reads the points and spans alone: the whole-tree set goes back to
                // `txn`'s pooled reads, emptied, with its capacity's charge and this
                // transaction's read count for the scratch's sizing, before the commit
                // publishes; the kept commit is charged for the rest.
                txn.reads.whole_trees = std::mem::take(&mut reads.whole_trees);
                txn.reads.whole_trees.clear();
                txn.reads.used = reads
                    .used
                    .max(reads.points.len().saturating_add(reads.spans.len()));
                reads.whole_mask = 0;
                let whole_bytes = whole_set_bytes(txn.reads.whole_trees.capacity()).min(read_bytes);
                txn.read_bytes = whole_bytes;
                (reads, read_bytes.saturating_sub(whole_bytes))
            }
        } else {
            (Reads::default(), 0)
        };

        let target = make_target(prepared);
        if txn.holds_escrow() && matches!(target, CommitLogTarget::RedoFast { .. }) {
            drop(target);
            drop(reads);
            if read_bytes > 0 {
                txn.release_credit(read_bytes);
            }
            self.abort_in_place(txn, d, ScratchRecycle::Drop)?;
            return Err(LimboError::InternalError(
                "versioned storage: escrow reservations commit only under the publish lock".into(),
            ));
        }
        let has_changes =
            !txn.changed.is_empty() || txn.holds_escrow() || !txn.staged_fresh.is_empty();
        let changes_catalog = self.changes_catalog(txn);

        // Parallel Lock-Free Epoch Commit Sequencer (`AC-NS.2.1`, `T-T1.3.1`, `no-shared-writes`):
        // A redo-only non-catalog write whose read set is empty (after FWW subsumption) has zero
        // outgoing `rw`-antidependencies (`out_first = None`) and zero SSI reads to keep. It
        // publishes completely in parallel across cores under `publish_gate.read()`, stamping
        // `TxnStatusTable` + `FLAG_EPOCH_MEMBER` redo stripe append without touching `recent` or
        // serializing behind a single combiner core. Any concurrent read-bearing SSI/Precision
        // transaction validates against these commits via `validate_reads_against_tree`.
        let parallel_eligible = defer_visible
            && txn.overflow.is_none()
            && txn.staged_fresh.is_empty()
            && has_changes
            && !changes_catalog
            && reads.is_empty()
            && !reads.lost
            && read_bytes == 0;

        let mut escrow_broken: Option<LimboError> = None;
        let mut remaining_target = Some(target);
        let mut parallel_done: Option<(Result<Ts>, Option<LaneId>)> = None;
        if parallel_eligible && matches!(remaining_target, Some(CommitLogTarget::RedoFast { .. })) {
            if let Some(CommitLogTarget::RedoFast {
                redo,
                fixed_lane,
                frame,
                payload,
            }) = remaining_target.take()
            {
                let epoch_frame = frame.with_epoch_member();
                // Single-tree point-write fused path: resolve `VTree` ONCE via `TreeTable`
                // (`ArcSwap::load`) across existence check, committed-rowid recording,
                // `rowid_leave_user`, and `Head.writer` stamping (`3 -> 1` lookups).
                let single_tree_match = match (txn.rowid_trees.as_slice(), txn.changed.as_slice()) {
                    ([track], [(changed_tree, _)]) if track.tree_id == *changed_tree => {
                        Some(*track)
                    }
                    _ => None,
                };
                if let Some(track) = single_tree_match {
                    let slice: &[u8] = match payload {
                        FastRedoPayload::Raw => txn.redo.as_bytes(),
                        FastRedoPayload::Slice(buf) => buf,
                    };
                    let mut append_poisoned: Option<LimboError> = None;
                    let mut fused_outcome: Option<Result<FusedParallelCommit>> = None;
                    let _ = self.with_tree_slot_unpinned(track.tree_id, |vtree| {
                        let pub_shared = self.clock.publish_gate.read();
                        if self.catalog.changed_at.load(Ordering::Acquire) > txn.schema_seen {
                            drop(pub_shared);
                            fused_outcome = Some(Err(LimboError::SchemaConflict));
                            return Ok(());
                        }
                        if let Err(e) = redo.usable() {
                            drop(pub_shared);
                            fused_outcome = Some(Err(e));
                            return Ok(());
                        }
                        let ts = match self.clock.allocate_parallel_ts() {
                            Ok(ts) => ts,
                            Err(e) => {
                                drop(pub_shared);
                                fused_outcome = Some(Err(e));
                                return Ok(());
                            }
                        };
                        if let Err(e) = self.clock.statuses.commit_pending_open(txn.id ^ TX, ts) {
                            drop(pub_shared);
                            fused_outcome = Some(Err(e));
                            return Ok(());
                        }
                        let turn = redo.current_turn();
                        let parity = redo.current_parity();
                        if !self.clock.epoch_dirty.load(Ordering::Acquire) {
                            self.clock.epoch_dirty.store(true, Ordering::Release);
                        }
                        if !self.clock.any_parallel.load(Ordering::Acquire) {
                            self.clock.any_parallel.store(true, Ordering::Release);
                        }
                        let lane = fixed_lane.unwrap_or_else(|| redo.route_lane(ts));
                        let append_res =
                            redo.ready_framed(lane, ts, &epoch_frame, slice)
                                .and_then(|ready| {
                                    redo.push_framed_parallel_parity(ready, turn, parity)
                                });
                        if append_res.is_ok() {
                            if let Some(max_touched) = track.max_touched {
                                vtree.note_committed_rowid_on_shard(track.shard, max_touched);
                            }
                        }
                        drop(pub_shared);
                        if let Err(e) = append_res {
                            append_poisoned = Some(e);
                            return Ok(());
                        }
                        let rowid_res = vtree.rowid_leave_user(track.shard);
                        let stamp_res = match txn.changed.first() {
                            Some((_, key)) => {
                                if let Some(loc) = txn
                                    .inline_writes
                                    .first()
                                    .copied()
                                    .filter(|w| w.changed_idx == 0)
                                {
                                    let res = vtree.tree.stamp_inline_writer(
                                        &self.pool,
                                        d,
                                        loc.hint,
                                        key.as_slice(),
                                        txn.id,
                                        ts,
                                    );
                                    if res.is_ok() {
                                        vtree.remove_open_inline(
                                            usize::try_from(loc.open_shard).unwrap_or(0),
                                            txn.id,
                                            key.as_slice(),
                                        );
                                    }
                                    res
                                } else {
                                    match vtree.heads(key) {
                                        Ok(shard) => {
                                            let heads = shard.read();
                                            if let Some(head) = heads.get(key.as_slice()) {
                                                if head.stamp_writer(txn.id, ts) {
                                                    let _ = shard.open_writers.try_update(
                                                        Ordering::AcqRel,
                                                        Ordering::Acquire,
                                                        |n| n.checked_sub(1),
                                                    );
                                                }
                                            }
                                            Ok(())
                                        }
                                        Err(e) => Err(e),
                                    }
                                }
                            }
                            None => Ok(()),
                        };
                        fused_outcome = Some(Ok(FusedParallelCommit {
                            ts,
                            lane,
                            rowid_res,
                            stamp_res,
                        }));
                        Ok(())
                    });
                    if let Some(e) = append_poisoned {
                        redo.poison(&e);
                        txn.finalized = true;
                        let _ = self.leave_rowid_trees(&mut txn.rowid_trees);
                        return Err(e);
                    }
                    if let Some(outcome) = fused_outcome {
                        match outcome {
                            Ok(FusedParallelCommit {
                                ts,
                                lane,
                                rowid_res: rowid_released,
                                stamp_res: stamping,
                            }) => {
                                txn.finalized = true;
                                txn.rowid_trees.clear();
                                if self.clock.hot_keys().is_some() {
                                    if let Some((tree, key)) = txn.changed.first() {
                                        self.clock.observe_hot_key_commit(*tree, key);
                                    }
                                }
                                let stamped_all = stamping.is_ok();
                                let released = if stamped_all {
                                    self.clock.stamped(txn)
                                } else {
                                    Ok(())
                                };
                                let forgotten =
                                    self.clock
                                        .forget_with(txn, recycle, stamped_all, scratch_out);
                                rowid_released?;
                                stamping?;
                                released?;
                                forgotten?;
                                return Ok((ts, Some(lane)));
                            }
                            Err(e) => {
                                self.abort_in_place(txn, d, ScratchRecycle::Drop)?;
                                return Err(e);
                            }
                        }
                    }
                }
                let pub_shared = self.clock.publish_gate.read();
                // Everything that can fail runs before the redo append, which can't be taken back:
                // a rowid noted here for a commit then refused leaves only a gap in the rowids
                // allocated next, never a rowid allocated twice.
                let pre_check: Result<()> = (|| {
                    if self.catalog.changed_at.load(Ordering::Acquire) > txn.schema_seen {
                        return Err(LimboError::SchemaConflict);
                    }
                    redo.usable()?;
                    for tr in &txn.rowid_trees {
                        self.with_tree_or_dropped_unpinned(tr.tree_id, |t| {
                            if let Some(max_touched) = tr.max_touched {
                                t.note_committed_rowid_on_shard(tr.shard, max_touched);
                            }
                        })?;
                    }
                    Ok(())
                })();
                match pre_check {
                    Err(e) => {
                        drop(pub_shared);
                        parallel_done = Some((Err(e), None));
                    }
                    Ok(()) => match self.clock.allocate_parallel_ts() {
                        Err(e) => {
                            drop(pub_shared);
                            parallel_done = Some((Err(e), None));
                        }
                        Ok(ts) => match self.clock.statuses.commit_pending_open(txn.id ^ TX, ts) {
                            Err(e) => {
                                drop(pub_shared);
                                parallel_done = Some((Err(e), None));
                            }
                            Ok(()) => {
                                let turn = redo.current_turn();
                                let parity = redo.current_parity();
                                if !self.clock.epoch_dirty.load(Ordering::Acquire) {
                                    self.clock.epoch_dirty.store(true, Ordering::Release);
                                }
                                if !self.clock.any_parallel.load(Ordering::Acquire) {
                                    self.clock.any_parallel.store(true, Ordering::Release);
                                }
                                let lane = fixed_lane.unwrap_or_else(|| redo.route_lane(ts));
                                let slice: &[u8] = match payload {
                                    FastRedoPayload::Raw => txn.redo.as_bytes(),
                                    FastRedoPayload::Slice(buf) => buf,
                                };
                                let append_res = redo
                                    .ready_framed(lane, ts, &epoch_frame, slice)
                                    .and_then(|ready| {
                                        redo.push_framed_parallel_parity(ready, turn, parity)
                                    });
                                drop(pub_shared);
                                match append_res {
                                    Ok(()) => {
                                        parallel_done = Some((Ok(ts), Some(lane)));
                                    }
                                    Err(e) => {
                                        redo.poison(&e);
                                        txn.finalized = true;
                                        let _ = self.leave_rowid_trees(&mut txn.rowid_trees);
                                        return Err(e);
                                    }
                                }
                            }
                        },
                    },
                }
            }
        }

        let (published_ts, chosen_lane) = if let Some(done) = parallel_done {
            done
        } else {
            let Some(target) = remaining_target else {
                self.abort_in_place(txn, d, ScratchRecycle::Drop)?;
                return Err(LimboError::InternalError(
                    "versioned storage: missing commit log target".into(),
                ));
            };
            if matches!(eff_validation, Validation::Precision | Validation::Ssi) {
                reads.prepare_sorted(self);
            }
            let needs_sorted_writes = has_changes
                && (self.keeps_reads(txn)
                    || matches!(self.validation, Validation::Precision | Validation::Ssi)
                    || matches!(eff_validation, Validation::Ssi));
            let mut prepared_writes = if needs_sorted_writes {
                match (txn.changed.as_slice(), txn.holds_escrow()) {
                    ([single], false) => {
                        KeptWrites::One((single.0, ReadKey::from_slice(&single.1)))
                    }
                    _ => match self.sorted_write_set(txn) {
                        Ok(w) => w,
                        Err(e) => {
                            drop(target);
                            if read_bytes > 0 {
                                txn.release_credit(read_bytes);
                            }
                            self.abort_in_place(txn, d, ScratchRecycle::Drop)?;
                            return Err(e);
                        }
                    },
                }
            } else {
                KeptWrites::Empty
            };
            let whole_write_trees: SmallVec<[u64; 1]> = txn
                .staged_fresh
                .iter()
                .filter(|s| s.key_count > 0)
                .map(|s| s.tree)
                .collect();
            let txn_write_mask = txn
                .changed
                .iter()
                .map(|(tree, _)| *tree)
                .chain(prepared_writes.as_slice().iter().map(|(tree, _)| *tree))
                .chain(whole_write_trees.iter().copied())
                .fold(0u64, |mask, tree| mask | tree_bit(tree));

            let use_fast_combiner = txn.overflow.is_none()
                && txn.staged_fresh.is_empty()
                && !matches!(eff_validation, Validation::Occ);
            match target {
                CommitLogTarget::RedoFast {
                    redo,
                    fixed_lane,
                    frame,
                    payload,
                } if use_fast_combiner => {
                    let cached_redo = self.combiner.cached_redo.get_or_init(|| Arc::clone(redo));
                    let claimed_slot = self.combiner.try_claim_slot();
                    let publish_res = if let Some(slot_idx) = claimed_slot {
                        let inline_key: Option<(u64, [u8; 8], usize)> =
                            if Arc::ptr_eq(cached_redo, redo)
                                && !changes_catalog
                                && reads.is_empty()
                                && !reads.lost
                                && read_bytes == 0
                                && txn.rowid_trees.len() <= 1
                            {
                                match &prepared_writes {
                                    KeptWrites::One((wt, wk))
                                        if wk.len() <= 8
                                            && txn
                                                .rowid_trees
                                                .first()
                                                .is_none_or(|tr| tr.tree_id == *wt) =>
                                    {
                                        let mut buf = [0u8; 8];
                                        if let Some(dst) = buf.get_mut(..wk.len()) {
                                            dst.copy_from_slice(wk.as_slice());
                                        }
                                        Some((*wt, buf, wk.len()))
                                    }
                                    _ => None,
                                }
                            } else {
                                None
                            };
                        if let Some(slot) = self.combiner.slots.get(slot_idx) {
                            if let Some((wt, key_buf, key_len)) = inline_key {
                                let (has_rowid_tree, has_rowid_max, rowid_max) =
                                    match txn.rowid_trees.first() {
                                        Some(tr) => match tr.max_touched {
                                            Some(m) => (true, true, m),
                                            None => (true, false, 0),
                                        },
                                        None => (false, false, 0),
                                    };
                                slot.inline_txn_id.store(txn.id, Ordering::Relaxed);
                                slot.inline_start.store(txn.start, Ordering::Relaxed);
                                slot.inline_schema_seen
                                    .store(txn.schema_seen, Ordering::Relaxed);
                                slot.inline_tree_id.store(wt, Ordering::Relaxed);
                                slot.inline_key_words
                                    .store(u64::from_ne_bytes(key_buf), Ordering::Relaxed);
                                slot.inline_rowid_max.store(rowid_max, Ordering::Relaxed);
                                slot.inline_meta.store(
                                    pack_inline_meta(
                                        key_len,
                                        eff_validation,
                                        has_rowid_tree,
                                        has_rowid_max,
                                        fixed_lane,
                                    ),
                                    Ordering::Relaxed,
                                );
                                slot.is_inline.store(true, Ordering::Release);
                                slot.state.store(SLOT_SUBMITTED, Ordering::Release);
                            } else {
                                let rowid_trees: SmallVec<[(u64, Option<i64>); 2]> = txn
                                    .rowid_trees
                                    .iter()
                                    .map(|tr| (tr.tree_id, tr.max_touched))
                                    .collect();
                                let req = FastPublishReq {
                                    txn_id: txn.id,
                                    start: txn.start,
                                    schema_seen: txn.schema_seen,
                                    eff_validation,
                                    has_changes,
                                    changes_catalog,
                                    reads,
                                    read_bytes,
                                    prepared_writes,
                                    write_tree_mask: txn_write_mask,
                                    rowid_trees,
                                    redo: Arc::clone(redo),
                                    fixed_lane,
                                    waiter: None,
                                };
                                *slot.req.lock() = Some(req);
                                slot.is_inline.store(false, Ordering::Release);
                                slot.state.store(SLOT_SUBMITTED, Ordering::Release);
                            }
                        }
                        let bit = 1u64.wrapping_shl(u32::try_from(slot_idx).unwrap_or(0));
                        self.combiner.pending_mask.fetch_or(bit, Ordering::SeqCst);
                        if !self.combiner.combiner_active.load(Ordering::Acquire)
                            && self
                                .combiner
                                .combiner_active
                                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                                .is_ok()
                        {
                            self.drain_combiner_slots();
                        }
                        self.wait_combiner_slot(slot_idx)
                    } else {
                        let rowid_trees: SmallVec<[(u64, Option<i64>); 2]> = txn
                            .rowid_trees
                            .iter()
                            .map(|tr| (tr.tree_id, tr.max_touched))
                            .collect();
                        let waiter = txn
                            .commit_waiter
                            .get_or_insert_with(|| Arc::new(CommitWaiter::new()))
                            .clone();
                        waiter.reset();
                        let req = FastPublishReq {
                            txn_id: txn.id,
                            start: txn.start,
                            schema_seen: txn.schema_seen,
                            eff_validation,
                            has_changes,
                            changes_catalog,
                            reads,
                            read_bytes,
                            prepared_writes,
                            write_tree_mask: txn_write_mask,
                            rowid_trees,
                            redo: Arc::clone(redo),
                            fixed_lane,
                            waiter: Some(Arc::clone(&waiter)),
                        };
                        {
                            let mut ov = self.combiner.overflow.lock();
                            ov.push(req);
                            self.combiner
                                .overflow_nonempty
                                .store(true, Ordering::SeqCst);
                        }
                        if !self.combiner.combiner_active.load(Ordering::Acquire)
                            && self
                                .combiner
                                .combiner_active
                                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                                .is_ok()
                        {
                            self.drain_combiner_slots();
                        }
                        waiter.wait(self).result
                    };
                    match publish_res {
                        Ok((ts, lane, turn)) => {
                            struct InFlightGuard<'r> {
                                redo: &'r Redo,
                                slot_idx: Option<usize>,
                                ts: Ts,
                            }
                            impl Drop for InFlightGuard<'_> {
                                fn drop(&mut self) {
                                    self.redo.end_in_flight(self.slot_idx, self.ts);
                                }
                            }
                            let slice: &[u8] = match payload {
                                FastRedoPayload::Raw => txn.redo.as_bytes(),
                                FastRedoPayload::Slice(buf) => buf,
                            };
                            let append_res = {
                                let _inflight = InFlightGuard {
                                    redo,
                                    slot_idx: claimed_slot,
                                    ts,
                                };
                                redo.ready_framed(lane, ts, &frame, slice)
                                    .and_then(|ready| redo.push_framed_parallel(ready, turn))
                            };
                            if let Some(slot_idx) = claimed_slot {
                                if let Some(slot) = self.combiner.slots.get(slot_idx) {
                                    slot.busy.store(false, Ordering::Release);
                                }
                            }
                            match append_res {
                                Ok(()) => (Ok(ts), Some(lane)),
                                Err(e) => {
                                    redo.poison(&e);
                                    txn.finalized = true;
                                    let _ = self.leave_rowid_trees(&mut txn.rowid_trees);
                                    return Err(e);
                                }
                            }
                        }
                        Err(e) => {
                            if let Some(slot_idx) = claimed_slot {
                                if let Some(slot) = self.combiner.slots.get(slot_idx) {
                                    slot.busy.store(false, Ordering::Release);
                                }
                            }
                            if matches!(e, LimboError::SerializationFailure)
                                && !txn.changed.is_empty()
                                && self.clock.hot_keys().is_some()
                            {
                                for (tree, key) in &txn.changed {
                                    self.clock
                                        .observe_hot_key_conflict(*tree, key, txn.started_at);
                                }
                            }
                            (Err(e), None)
                        }
                    }
                }
                CommitLogTarget::RedoFast {
                    redo,
                    fixed_lane,
                    frame,
                    payload,
                } => {
                    let rowid_trees: SmallVec<[(u64, Option<i64>); 2]> = txn
                        .rowid_trees
                        .iter()
                        .map(|tr| (tr.tree_id, tr.max_touched))
                        .collect();
                    let mut chosen_lane = fixed_lane.unwrap_or_else(|| redo.route_lane(0));
                    let (res, batch_freed) = {
                        let (_pub_guard, last) = self.clock.lock_publish_exclusive();
                        let mut recent = self.recent.write();
                        let parallel_max_ts = if self.clock.any_parallel.load(Ordering::Acquire) {
                            self.clock.parallel_max_ts()
                        } else {
                            0
                        };
                        let mut batch_freed = self.let_go_accum(&mut recent, parallel_max_ts);
                        let mut batch_ts = last;
                        let mut committed_rowids: SmallVec<[(u64, i64); 8]> = SmallVec::new();
                        let res = {
                            let mut ctx = PublishBatchCtx {
                                batch_ts: &mut batch_ts,
                                recent: &mut recent,
                                committed_rowids: &mut committed_rowids,
                                batch_freed: &mut batch_freed,
                                batch_cat_epoch: self.catalog_epoch.load(Ordering::Acquire),
                                validated_tree: None,
                                parallel_max_ts,
                                descender: d,
                            };
                            self.publish_one_commit_locked(
                                PublishCommitInput {
                                    txn_id: txn.id,
                                    start: txn.start,
                                    schema_seen: txn.schema_seen,
                                    eff_validation,
                                    has_changes,
                                    changes_catalog,
                                    overflow: txn.overflow.as_ref(),
                                    rowid_trees: &rowid_trees,
                                    reads: &mut reads,
                                    read_bytes,
                                    prepared_writes: &mut prepared_writes,
                                    whole_write_trees: &[],
                                    txn_write_mask,
                                },
                                &mut ctx,
                                Some(txn),
                                |ts| {
                                    let lane = fixed_lane.unwrap_or_else(|| redo.route_lane(ts));
                                    chosen_lane = lane;
                                    let slice: &[u8] = match payload {
                                        FastRedoPayload::Raw => txn.redo.as_bytes(),
                                        FastRedoPayload::Slice(buf) => buf,
                                    };
                                    let ready = redo.ready_framed(lane, ts, &frame, slice)?;
                                    redo.push_framed(ready)
                                },
                            )
                        };
                        if res.is_ok() {
                            if !committed_rowids.is_empty() {
                                self.apply_committed_rowids(&committed_rowids);
                            }
                            self.clock.epoch_base.store(batch_ts, Ordering::Release);
                            self.clock.visible.store(batch_ts, Ordering::Release);
                        }
                        (res, batch_freed)
                    };
                    if batch_freed > 0 {
                        self.clock.budget.credit_budget().give(batch_freed);
                    }
                    if matches!(res, Err(LimboError::SerializationFailure))
                        && !txn.changed.is_empty()
                        && self.clock.hot_keys().is_some()
                    {
                        for (tree, key) in &txn.changed {
                            self.clock
                                .observe_hot_key_conflict(*tree, key, txn.started_at);
                        }
                    }
                    drop(prepared_writes);
                    (res, Some(chosen_lane))
                }
                CommitLogTarget::Custom { prepared, log } => {
                    let rowid_trees: SmallVec<[(u64, Option<i64>); 2]> = txn
                        .rowid_trees
                        .iter()
                        .map(|tr| (tr.tree_id, tr.max_touched))
                        .collect();
                    let (res, batch_freed) = {
                        let (_pub_guard, last) = self.clock.lock_publish_exclusive();
                        let escrow_ready = self.check_escrow_commit(txn, last);
                        let fresh_ready = match escrow_ready {
                            Ok(()) => self.prepare_fresh_publishes(txn),
                            Err(e) => Err(e),
                        };
                        let mut recent = self.recent.write();
                        let parallel_max_ts = if self.clock.any_parallel.load(Ordering::Acquire) {
                            self.clock.parallel_max_ts()
                        } else {
                            0
                        };
                        let mut batch_freed = self.let_go_accum(&mut recent, parallel_max_ts);
                        let mut batch_ts = last;
                        let mut committed_rowids: SmallVec<[(u64, i64); 8]> = SmallVec::new();
                        let mut prepared_fresh = Vec::new();
                        let res = match fresh_ready {
                            Err(e) => {
                                reads.clear();
                                batch_freed = batch_freed.saturating_add(read_bytes);
                                Err(e)
                            }
                            Ok(fresh) => {
                                prepared_fresh = fresh;
                                let mut ctx = PublishBatchCtx {
                                    batch_ts: &mut batch_ts,
                                    recent: &mut recent,
                                    committed_rowids: &mut committed_rowids,
                                    batch_freed: &mut batch_freed,
                                    batch_cat_epoch: self.catalog_epoch.load(Ordering::Acquire),
                                    validated_tree: None,
                                    parallel_max_ts,
                                    descender: d,
                                };
                                self.publish_one_commit_locked(
                                    PublishCommitInput {
                                        txn_id: txn.id,
                                        start: txn.start,
                                        schema_seen: txn.schema_seen,
                                        eff_validation,
                                        has_changes,
                                        changes_catalog,
                                        overflow: txn.overflow.as_ref(),
                                        rowid_trees: &rowid_trees,
                                        reads: &mut reads,
                                        read_bytes,
                                        prepared_writes: &mut prepared_writes,
                                        whole_write_trees: &whole_write_trees,
                                        txn_write_mask,
                                    },
                                    &mut ctx,
                                    Some(txn),
                                    |ts| log(ts, &txn.redo, prepared),
                                )
                            }
                        };
                        // Before `ts` is visible, so no snapshot at or after it misses a delta or a
                        // freshly published tree root. A refusal here broke a slot invariant
                        // `check_escrow_commit` holds: the commit is logged and published, so it is
                        // never rolled back, and `ts` is not made visible with a delta missing.
                        if let Ok(ts) = &res {
                            self.install_prepared_fresh(prepared_fresh, txn, *ts);
                            match self.commit_escrow(txn, *ts) {
                                Ok(()) => {
                                    if !committed_rowids.is_empty() {
                                        self.apply_committed_rowids(&committed_rowids);
                                    }
                                    self.clock.epoch_base.store(batch_ts, Ordering::Release);
                                    self.clock.visible.store(batch_ts, Ordering::Release);
                                }
                                Err(e) => escrow_broken = Some(e),
                            }
                        }
                        (res, batch_freed)
                    };
                    if batch_freed > 0 {
                        self.clock.budget.credit_budget().give(batch_freed);
                    }
                    if matches!(res, Err(LimboError::SerializationFailure))
                        && !txn.changed.is_empty()
                        && self.clock.hot_keys().is_some()
                    {
                        for (tree, key) in &txn.changed {
                            self.clock
                                .observe_hot_key_conflict(*tree, key, txn.started_at);
                        }
                    }
                    drop(prepared_writes);
                    (res, None)
                }
            }
        };

        let track_hot_keys = self.clock.hot_keys().is_some();
        let (ts, rowid_released, stamping) = match published_ts {
            Ok(ts) => {
                txn.finalized = true;
                // Single-tree point-write fast path: fuse `rowid_leave_user` + head stamping
                // under ONE `TreeTable` lookup (`ArcSwap::load`) instead of two.
                let fused = if txn.wrote() && txn.rowid_trees.len() == 1 && txn.changed.len() == 1 {
                    match (txn.rowid_trees.first(), txn.changed.first()) {
                        (Some(track), Some((tree, key))) if track.tree_id == *tree => {
                            let track = *track;
                            txn.rowid_trees.clear();
                            let tree = *tree;
                            let mut rowid_res: Result<()> = Ok(());
                            let stamp_res = match self.with_tree_slot_unpinned(tree, |t| {
                                rowid_res = t.rowid_leave_user(track.shard);
                                if let Some(loc) = txn
                                    .inline_writes
                                    .first()
                                    .copied()
                                    .filter(|w| w.changed_idx == 0)
                                {
                                    let res = t.tree.stamp_inline_writer(
                                        &self.pool,
                                        d,
                                        loc.hint,
                                        key.as_slice(),
                                        txn.id,
                                        ts,
                                    );
                                    if res.is_ok() {
                                        t.remove_open_inline(
                                            usize::try_from(loc.open_shard).unwrap_or(0),
                                            txn.id,
                                            key.as_slice(),
                                        );
                                    }
                                    return res;
                                }
                                let shard = t.heads(key)?;
                                let heads = shard.read();
                                if let Some(head) = heads.get(key.as_slice()) {
                                    if head.stamp_writer(txn.id, ts) {
                                        let _ = shard.open_writers.try_update(
                                            Ordering::AcqRel,
                                            Ordering::Acquire,
                                            |n| n.checked_sub(1),
                                        );
                                    }
                                }
                                Ok(())
                            }) {
                                Some(res) => res,
                                None => Ok(()),
                            };
                            if track_hot_keys {
                                self.clock.observe_hot_key_commit(tree, key);
                            }
                            Some((rowid_res, stamp_res))
                        }
                        _ => None,
                    }
                } else {
                    None
                };
                if let Some((rowid_res, stamp_res)) = fused {
                    (ts, rowid_res, stamp_res)
                } else {
                    let rowid_released = if txn.wrote() {
                        self.leave_rowid_trees(&mut txn.rowid_trees)
                    } else {
                        self.rewind_and_leave_rowid_trees(&mut txn.rowid_trees)
                    };
                    // Stamp each contiguous tree run under one tree-slot load and shared shard
                    // read locks (`Head.writer: AtomicU64`), or batch-stamp contiguous inline
                    // leaf writes under one leaf latch via `stamp_inline_run`.
                    let stamping = (|| -> Result<()> {
                        let mut idx = 0usize;
                        let mut iw_pos = 0usize;
                        let mut leaf_keys: Vec<&[u8]> = Vec::new();
                        let mut open_shards: SmallVec<[usize; 4]> = SmallVec::new();
                        while let Some((tree, _)) = txn.changed.get(idx) {
                            let tree = *tree;
                            let mut end = idx.saturating_add(1);
                            while txn.changed.get(end).is_some_and(|(t, _)| *t == tree) {
                                end = end.saturating_add(1);
                            }
                            let run = txn.changed.get(idx..end).unwrap_or(&[]);
                            if let Some(stamped) = self.with_tree_slot_unpinned(tree, |t| {
                                open_shards.clear();
                                let mut cur = idx;
                                while cur < end {
                                    if let Some(first_loc) = txn
                                        .inline_writes
                                        .get(iw_pos)
                                        .copied()
                                        .filter(|w| w.changed_idx == cur)
                                    {
                                        let leaf_page = first_loc.hint.leaf;
                                        leaf_keys.clear();
                                        while cur < end {
                                            let Some(loc) = txn
                                                .inline_writes
                                                .get(iw_pos)
                                                .copied()
                                                .filter(|w| {
                                                    w.changed_idx == cur && w.hint.leaf == leaf_page
                                                })
                                            else {
                                                break;
                                            };
                                            if let Some((_, k)) = txn.changed.get(cur) {
                                                leaf_keys.push(k.as_slice());
                                            }
                                            let os = usize::try_from(loc.open_shard).unwrap_or(0);
                                            if !open_shards.contains(&os) {
                                                open_shards.push(os);
                                            }
                                            iw_pos = iw_pos.saturating_add(1);
                                            cur = cur.saturating_add(1);
                                        }
                                        t.tree.stamp_inline_run(
                                            &self.pool, d, leaf_page, &leaf_keys, txn.id, ts,
                                        )?;
                                        continue;
                                    }
                                    if let Some((_, key)) = txn.changed.get(cur) {
                                        let shard = t.heads(key)?;
                                        let heads = shard.read();
                                        if let Some(head) = heads.get(key.as_slice()) {
                                            if head.stamp_writer(txn.id, ts) {
                                                let _ = shard.open_writers.try_update(
                                                    Ordering::AcqRel,
                                                    Ordering::Acquire,
                                                    |n| n.checked_sub(1),
                                                );
                                            }
                                        }
                                    }
                                    cur = cur.saturating_add(1);
                                }
                                for &shard_idx in &open_shards {
                                    t.remove_all_open_inline_for_txn(shard_idx, txn.id);
                                }
                                Ok(())
                            }) {
                                stamped?;
                            } else {
                                while txn
                                    .inline_writes
                                    .get(iw_pos)
                                    .is_some_and(|w| w.changed_idx < end)
                                {
                                    iw_pos = iw_pos.saturating_add(1);
                                }
                            }
                            if track_hot_keys {
                                for (_, key) in run {
                                    self.clock.observe_hot_key_commit(tree, key);
                                }
                            }
                            idx = end;
                        }
                        Ok(())
                    })();
                    (ts, rowid_released, stamping)
                }
            }
            Err(e) => {
                self.abort_in_place(txn, d, ScratchRecycle::Drop)?;
                return Err(e);
            }
        };
        // A row left unstamped still names the id, which its status slab or overflow map must go
        // on resolving.
        let stamped_all = stamping.is_ok();
        let released = if stamped_all {
            self.clock.stamped(txn)
        } else {
            Ok(())
        };
        let forgotten = self
            .clock
            .forget_with(txn, recycle, stamped_all, scratch_out);
        rowid_released?;
        stamping?;
        released?;
        forgotten?;
        if let Some(broken) = escrow_broken {
            return Err(broken);
        }
        Ok((ts, chosen_lane))
    }

    /// The rows `txn` locked and left as they were ([`VTree::lock`]) are no change of its: put back,
    /// so that no snapshot older than its commit takes one for changed (19's row locks are none).
    fn put_back_unwritten(&self, txn: &mut Txn, d: &mut Descender) -> Result<()> {
        txn.locked_used = txn.locked_used.max(txn.locked.len());
        if txn.locked.iter().all(|l| l.written) {
            txn.locked.clear();
            return Ok(());
        }
        let back: FxHashSet<(u64, Vec<u8>)> = {
            let mut written: FxHashSet<Row<'_>> = FxHashSet::default();
            for op in OpIter::new(txn.redo.as_bytes()) {
                match op? {
                    OpRef::Put { tree, key, .. } | OpRef::Remove { tree, key } => {
                        written.insert((tree, key));
                    }
                    OpRef::Made { .. }
                    | OpRef::Dropped { .. }
                    | OpRef::Ordered { .. }
                    | OpRef::Header(_)
                    | OpRef::EpochSeal { .. }
                    | OpRef::EscrowAdd { .. } => {}
                }
            }
            let mut back = FxHashSet::default();
            for lock in txn.locked.iter().filter(|l| !l.written) {
                let (tree, key) = txn.changed.get(lock.changed).ok_or_else(|| {
                    LimboError::InternalError(
                        "versioned storage: a lock past its transaction's changes".into(),
                    )
                })?;
                if !written.contains(&(*tree, key.as_slice())) {
                    back.insert((*tree, key.clone()));
                }
            }
            back
        };
        // `changed` is compacted below: its indexes in `locked` end here.
        txn.locked.clear();
        if back.is_empty() {
            return Ok(());
        }
        for (tree, key) in &back {
            self.with_tree_live_unpinned(*tree, |t| {
                t.restore(&self.pool, d, &self.clock, txn, key)
            })?;
        }
        let mut removed_keys = 0u64;
        let mut overflow = false;
        let mut old_idx = 0usize;
        let mut new_idx = 0usize;
        let mut iw_read = 0usize;
        let mut iw_write = 0usize;
        txn.changed.retain(|row| {
            let keep = if back.contains(row) {
                match u64::try_from(row.1.capacity())
                    .ok()
                    .and_then(|c| removed_keys.checked_add(c))
                {
                    Some(sum) => removed_keys = sum,
                    None => overflow = true,
                }
                false
            } else {
                true
            };
            if let Some(loc) = txn
                .inline_writes
                .get(iw_read)
                .copied()
                .filter(|w| w.changed_idx == old_idx)
            {
                iw_read = iw_read.saturating_add(1);
                if keep {
                    if let Some(dst) = txn.inline_writes.get_mut(iw_write) {
                        *dst = InlineWriteLoc {
                            changed_idx: new_idx,
                            ..loc
                        };
                    }
                    iw_write = iw_write.saturating_add(1);
                }
            }
            old_idx = old_idx.saturating_add(1);
            if keep {
                new_idx = new_idx.saturating_add(1);
            }
            keep
        });
        txn.inline_writes.truncate(iw_write);
        if overflow {
            return Err(LimboError::IntegerOverflow);
        }
        let after_keys = txn.charged.checked_sub(removed_keys).ok_or_else(|| {
            LimboError::InternalError("versioned storage: transaction charge underflow".into())
        })?;
        txn.charged = after_keys;
        if removed_keys > 0 {
            txn.release_credit(removed_keys);
        }
        let target_len = txn.changed.len();
        let cb = self.clock.budget.credit_budget();
        let mut payer = CreditPayer {
            lease: &mut txn.credit_lease,
            budget: cb,
        };
        shrink_vec_budgeted(
            &mut txn.changed,
            target_len,
            &mut txn.changed_cap_charged,
            &mut txn.charged,
            &mut payer,
            "a transaction's changes",
        )
    }

    /// Finishes an unchanged transaction at its snapshot when validation needs no read history
    /// (AUDIT 2.4, `AC-NS.2.1`). SSI must retain tracked reads and reject a transaction that
    /// lost its read evidence (`T-G8.4.3`). Returns the transaction intact when it needs the
    /// full commit path. Otherwise it releases the snapshot, transaction state and read charge.
    pub fn end_unwritten(&self, txn: Txn) -> Result<Option<Txn>> {
        self.end_unwritten_inner(txn, false).map(|(opt, _)| opt)
    }

    /// [`Versioned::end_unwritten`], returning the warmed [`TxnScratch`] bundle when ended early.
    pub fn end_unwritten_returning_scratch(
        &self,
        txn: Txn,
    ) -> Result<(Option<Txn>, Option<TxnScratch>)> {
        self.end_unwritten_inner(txn, true)
    }

    fn end_unwritten_inner(
        &self,
        mut txn: Txn,
        keep_scratch: bool,
    ) -> Result<(Option<Txn>, Option<TxnScratch>)> {
        txn.check_budget(&self.clock.budget)?;
        let validate_reads = self.keeps_reads(&txn) && (txn.reads.lost || !txn.reads.is_empty());
        if txn.wrote() || validate_reads {
            return Ok((Some(txn), None));
        }
        let rowid_rewound = self.rewind_and_leave_rowid_trees(&mut txn.rowid_trees);
        let scratch = self.clock.forget(&mut txn, keep_scratch, true)?;
        rowid_rewound?;
        Ok((None, scratch))
    }

    /// Keeps, for `txn`'s commit's validation, that it read tree `tree`'s keys from `from` to `to`,
    /// both included (none: from the least, to the greatest), as its snapshot sees them: the rows
    /// there and the gaps between them, as [`VTree::read_range`] keeps a scan. The SQL cursor's
    /// reads (`cursor.rs`, T-G8.4.1): without them SQL on this storage was snapshot isolation, and
    /// Elle's histories through SQL showed G2. A span that continues the last one kept (a cursor's
    /// walk from row to row, either way) joins it, so a walk keeps one span.
    pub(super) fn keep_read(
        &self,
        txn: &mut Txn,
        tree: u64,
        from: Option<&[u8]>,
        to: Option<&[u8]>,
    ) -> Result<()> {
        txn.check_budget(&self.clock.budget)?;
        if self.validation_of(txn) == Validation::Snapshot && !txn.siread {
            return Ok(());
        }
        let len = |k: Option<&[u8]>| k.map_or(0, <[u8]>::len);
        let joined = txn
            .reads
            .spans
            .last()
            .filter(|s| s.tree == tree)
            .and_then(|last| {
                if from.is_some() && last.to.as_deref() == from {
                    Some((true, len(to).saturating_sub(len(last.to.as_deref()))))
                } else if to.is_some() && last.from.as_deref() == to {
                    Some((false, len(from).saturating_sub(len(last.from.as_deref()))))
                } else {
                    None
                }
            });
        let cb = self.clock.budget.credit_budget();
        let mut payer = CreditPayer {
            lease: &mut txn.credit_lease,
            budget: cb,
        };
        if let Some((ahead, grown)) = joined {
            let end = if ahead { to } else { from };
            return txn.reads.keep(
                &mut payer,
                &mut txn.read_bytes,
                tree,
                grown,
                Kept::Join { ahead, end },
            );
        }
        let size =
            usize::try_from(span_bytes(from, to)).map_err(|_| LimboError::IntegerOverflow)?;
        txn.reads.keep(
            &mut payer,
            &mut txn.read_bytes,
            tree,
            size,
            Kept::Span { from, to },
        )
    }

    /// `txn`'s write set as validations read it, sorted with duplicates removed: every row it
    /// changed and every row it holds an escrow reservation on, read from its `Op::EscrowAdd`
    /// records (§16.6). A reader of an escrowed row conflicts with the delta's commit as with a
    /// put; blind escrow writers read nothing, so they still meet no conflict among themselves.
    fn sorted_write_set(&self, txn: &Txn) -> Result<KeptWrites> {
        let room = txn
            .changed
            .len()
            .checked_add(txn.escrow.len())
            .ok_or(LimboError::IntegerOverflow)?;
        let mut w = Vec::new();
        w.try_reserve_exact(room)
            .map_err(|_| LimboError::OutOfMemory)?;
        for (tree, key) in &txn.changed {
            w.push((*tree, ReadKey::from_slice(key)));
        }
        if txn.holds_escrow() {
            for op in OpIter::new(txn.redo.as_bytes()) {
                if let OpRef::EscrowAdd { tree, key, .. } = op? {
                    if w.len() == w.capacity() {
                        return Err(LimboError::InternalError(
                            "versioned storage: more escrow records than reservations".into(),
                        ));
                    }
                    w.push((tree, ReadKey::from_slice(key)));
                }
            }
        }
        sort_tree_key_pairs(self, &mut w);
        w.dedup_by(|a, b| a.0 == b.0 && a.1.as_slice() == b.1.as_slice());
        // A row with many reservations leaves the buffer longer than its rows: the kept commit is
        // charged for the rows it keeps ([`KeptWrites::heap_bytes`]), so it holds no more.
        if w.len() < w.capacity() {
            w.shrink_to_fit();
        }
        Ok(match w.len() {
            1 => w.pop().map_or(KeptWrites::Empty, KeptWrites::One),
            _ => KeptWrites::Many(w),
        })
    }

    /// Whether an escrow column of row `(tree, key)` holds a delta committed after `start`
    /// (§16.6): the row a reader saw has moved though its cell has not.
    fn escrow_moved_since(&self, tree: u64, key: &[u8], start: Ts) -> Result<bool> {
        let Some(state) = self.escrow.get() else {
            return Ok(false);
        };
        let by_tree = state.keys.read();
        let Some(active) = by_tree.get(&tree).and_then(|t| t.rows.get(key)) else {
            return Ok(false);
        };
        for col in &active.columns {
            if state.table.slot(col.slot_id)?.newest_commit() > start {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether an escrow column of a row of `tree` in the span `[from, to]` (an absent bound
    /// leaves that side open), ordered by `cmp`, holds a delta committed after `start` (§16.6):
    /// a span read saw the row though its cell has not moved. Visits the tree's registered rows,
    /// at most the escrow table's capacity.
    fn escrow_span_moved_since(
        &self,
        tree: u64,
        from: Option<&[u8]>,
        to: Option<&[u8]>,
        cmp: page::Compare<'_>,
        start: Ts,
    ) -> Result<bool> {
        let Some(state) = self.escrow.get() else {
            return Ok(false);
        };
        let by_tree = state.keys.read();
        let Some(escrowed) = by_tree.get(&tree) else {
            return Ok(false);
        };
        for (key, active) in &escrowed.rows {
            let in_span = from.is_none_or(|f| cmp(f, key) != Order::Greater)
                && to.is_none_or(|t| cmp(key, t) != Order::Greater);
            if !in_span {
                continue;
            }
            for col in &active.columns {
                if state.table.slot(col.slot_id)?.newest_commit() > start {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Keeps, for `txn`'s commit's validation, that a point lookup read `key` in `tree`.
    pub(super) fn keep_point(&self, txn: &mut Txn, tree: u64, key: &[u8]) -> Result<()> {
        txn.check_budget(&self.clock.budget)?;
        if self.validation_of(txn) == Validation::Snapshot && !txn.siread {
            return Ok(());
        }
        let size = size_of::<(u64, ReadKey)>().saturating_add(key.len());
        let cb = self.clock.budget.credit_budget();
        let mut payer = CreditPayer {
            lease: &mut txn.credit_lease,
            budget: cb,
        };
        txn.reads.keep(
            &mut payer,
            &mut txn.read_bytes,
            tree,
            size,
            Kept::Point(key),
        )
    }

    /// Validates against commits in `recent` with `c.ts > pre.after_ts`, folding SSI `out_first`
    /// / `in_last` edges onto prior Phase-1 results. Returns in O(1) with zero iterations when
    /// `reads` is empty and no kept commit holds reads (`recent.with_reads == 0`).
    fn validate_window_meta(
        &self,
        vmeta: ValidateMeta,
        reads: &Reads,
        txn_writes: WriteSetView<'_>,
        recent: &RecentLog,
        pre: PreValidate,
    ) -> Result<(Option<Ts>, Option<Ts>)> {
        let mut out_first = pre.out_first;
        let mut in_last = pre.in_last;
        let since = || recent.iter().rev().take_while(|c| c.ts > pre.after_ts);
        match vmeta.eff_validation {
            Validation::Snapshot => Ok((None, None)),
            // One that only read is serialized at its snapshot, a prefix of the commit order.
            Validation::Precision | Validation::Occ if !vmeta.has_changes => Ok((None, None)),
            // Reads lost to a refused escalation (`Reads::keep`) can't show what it read.
            _ if reads.lost => Err(LimboError::SerializationFailure),
            Validation::Precision => {
                if reads.is_empty() {
                    return Ok((None, None));
                }
                // Fast O(1)-per-commit path for single-key byte-order point reads (the exact shape
                // of point INSERT/UPDATE/DELETE): zero epoch-guard or TreeTable lookup per entry.
                if reads.spans.is_empty() {
                    if let [(rt, rk)] = reads.points.as_slice() {
                        let rt = *rt;
                        let is_byte_order = self
                            .with_tree_slot_unpinned(rt, |t| Ok(t.tree.is_byte_order()))
                            .is_some_and(|r| matches!(r, Ok(true)));
                        if is_byte_order {
                            let rk_bytes = rk.as_slice();
                            for c in since() {
                                if (reads.tree_mask & c.write_tree_mask) == 0 {
                                    continue;
                                }
                                let hit = c.whole_write_trees.contains(&rt)
                                    || match &c.writes {
                                        KeptWrites::Empty => false,
                                        KeptWrites::One((ct, ck)) => {
                                            *ct == rt && ck.as_slice() == rk_bytes
                                        }
                                        KeptWrites::Many(ws) => ws
                                            .binary_search_by(|(ct, ck)| {
                                                ct.cmp(&rt)
                                                    .then_with(|| ck.as_slice().cmp(rk_bytes))
                                            })
                                            .is_ok(),
                                    };
                                if hit {
                                    return Err(LimboError::SerializationFailure);
                                }
                            }
                            return Ok((None, None));
                        }
                    }
                }
                let mut pinned: Option<EpochGuard<'_>> = None;
                for c in since() {
                    if (reads.tree_mask & c.write_tree_mask) == 0 {
                        continue;
                    }
                    if reads.intersects_whole_trees(&c.whole_write_trees) {
                        return Err(LimboError::SerializationFailure);
                    }
                    let guard = match pinned.as_ref() {
                        Some(guard) => guard,
                        None => pinned.insert(self.clock.op_workers.enter_reclaim_epoch()?),
                    };
                    if reads.intersects_sorted_writes(self, c.writes.as_slice(), guard)? {
                        return Err(LimboError::SerializationFailure);
                    }
                }
                Ok((None, None))
            }
            Validation::Occ => Ok((None, None)),
            Validation::Ssi => {
                // `txn -> c` where it read past a row `c` wrote; `c -> txn` where `c` read past
                // one `txn` wrote. Each pair is seen at the later commit of the two, so only
                // committed transactions need checking (Fekete et al.'s theorem: every cycle
                // has a dangerous structure whose `out` commits first).
                let read_only = !vmeta.has_changes;
                if reads.is_empty() && (read_only || recent.with_reads == 0) {
                    return Ok((out_first, in_last));
                }
                let mut pinned: Option<EpochGuard<'_>> = None;
                for c in since() {
                    let out = if (reads.tree_mask & c.write_tree_mask) != 0 {
                        if reads.intersects_whole_trees(&c.whole_write_trees) {
                            true
                        } else {
                            let guard = match pinned.as_ref() {
                                Some(guard) => guard,
                                None => pinned.insert(self.clock.op_workers.enter_reclaim_epoch()?),
                            };
                            reads.intersects_sorted_writes(self, c.writes.as_slice(), guard)?
                        }
                    } else {
                        false
                    };
                    if out {
                        // `txn -> c -> o` with `o` committed before `c`, so before a writer
                        // `txn`; a read-only `txn` completes it only where `o` is in its snapshot.
                        if c.out_first.is_some_and(|o| !read_only || o <= vmeta.start) {
                            return Err(LimboError::SerializationFailure);
                        }
                        out_first = Some(out_first.map_or(c.ts, |o| o.min(c.ts)));
                    }
                    let mut came_in = c.reads_unkept && !read_only;
                    if !came_in && !read_only && (c.reads.tree_mask & txn_writes.tree_mask) != 0 {
                        if c.reads.intersects_whole_trees(txn_writes.whole_trees) {
                            came_in = true;
                        } else {
                            let guard = match pinned.as_ref() {
                                Some(guard) => guard,
                                None => pinned.insert(self.clock.op_workers.enter_reclaim_epoch()?),
                            };
                            came_in =
                                c.reads
                                    .intersects_sorted_writes(self, txn_writes.writes, guard)?;
                        }
                    }
                    if came_in {
                        in_last = Some(in_last.map_or(c.in_at, |i| i.max(c.in_at)));
                    }
                }
                // `c -> txn -> o` with `o` committed no later than `c` (the same, a two-cycle).
                if let (Some(o), Some(i)) = (out_first, in_last) {
                    if i >= o {
                        return Err(LimboError::SerializationFailure);
                    }
                }
                Ok((out_first, in_last))
            }
        }
    }

    /// Validates read-set points and spans directly against tree heads, undo chains, and graveyard
    /// entries when one or more blind/FWW-subsumed writes committed via the parallel lock-free
    /// sequencer after `vmeta.start` (`AC-NS.2.1`).
    ///
    /// - Under [`Validation::Precision`], returns `Err(SerializationFailure)` as soon as any key
    ///   or span has a committed version `ts > vmeta.start`.
    /// - Under [`Validation::Ssi`], returns the smallest committed `ts > vmeta.start` across all
    ///   read points and spans so the caller folds it into `out_first` and checks `in_last >= out_first`.
    fn validate_reads_against_tree(
        &self,
        vmeta: ValidateMeta,
        reads: &Reads,
        d: &mut Descender,
        guard: &EpochGuard<'_>,
    ) -> Result<Option<Ts>> {
        let abort_on_any = matches!(vmeta.eff_validation, Validation::Precision);
        let mut min_out: Option<Ts> = None;
        for (tree, key) in &reads.points {
            let hit = self.with_tree_pinned(*tree, Some(vmeta.start), guard, |t| {
                let mut found: Option<Ts> = None;
                let mut had_head = false;
                let shard = t.heads(key)?;
                if shard.len.load(Ordering::Acquire) > 0 {
                    let heads = shard.read();
                    if let Some(head) = heads.get(key.as_slice()) {
                        had_head = true;
                        found = t.min_committed_ts_after(&self.clock, head, vmeta.start, guard)?;
                    }
                }
                if !had_head && (!abort_on_any || found.is_none()) && t.has_inline_writes() {
                    let (inline_ts, promoted) =
                        t.tree.read_cell(&self.pool, d, key, |cell, _| {
                            let inline_ts = match cell.and_then(|c| c.inline_writer) {
                                Some(w) => match self.clock.resolve_pinned(w, guard)? {
                                    Writer::Committed(ts) if ts > vmeta.start => Some(ts),
                                    _ => None,
                                },
                                None => None,
                            };
                            Ok(Some(((inline_ts, cell.is_some_and(promoted_cell)), false)))
                        })?;
                    if let Some(ts) = inline_ts {
                        found = Some(found.map_or(ts, |cur| cur.min(ts)));
                    }
                    // A promotion puts the head in before it clears the leaf's inline writer, so a
                    // cleared leaf read after the head probe missed means the head is there now.
                    if promoted {
                        if let Some(head) = shard.read().get(key.as_slice()) {
                            if let Some(ts) =
                                t.min_committed_ts_after(&self.clock, head, vmeta.start, guard)?
                            {
                                found = Some(found.map_or(ts, |cur| cur.min(ts)));
                            }
                        }
                    }
                }
                if (!abort_on_any || found.is_none()) && t.needs_graveyard(vmeta.start) {
                    if let Some(entry) = t
                        .graveyard
                        .get()
                        .and_then(|gy| gy.lookup_as_of(key.as_slice(), vmeta.start))
                    {
                        let mut gy_ts = entry.delete_ts;
                        if let Some(older) = t.min_undo_ts_after(entry.prev_handle, vmeta.start)? {
                            gy_ts = gy_ts.min(older);
                        }
                        found = Some(found.map_or(gy_ts, |cur| cur.min(gy_ts)));
                    }
                }
                Ok(found)
            })?;
            if let Some(ts) = hit {
                if abort_on_any {
                    return Err(LimboError::SerializationFailure);
                }
                min_out = Some(min_out.map_or(ts, |o| o.min(ts)));
            }
        }
        for s in &reads.spans {
            let hit = self.with_tree_pinned(s.tree, Some(vmeta.start), guard, |t| {
                let cmp = t.tree.compare();
                let mut found: Option<Ts> = None;
                let has_any_heads = t.has_any_heads();
                let has_inline = t.has_inline_writes();
                if has_any_heads || has_inline {
                    t.tree
                        .scan_with(&self.pool, d, s.from.as_deref(), |key, cell| {
                            if s.to
                                .as_deref()
                                .is_some_and(|to| cmp(key, to) == Order::Greater)
                            {
                                return Ok(false);
                            }
                            if let Some(w) = cell.inline_writer {
                                if let Writer::Committed(ts) =
                                    self.clock.resolve_pinned(w, guard)?
                                {
                                    if ts > vmeta.start {
                                        found = Some(found.map_or(ts, |cur| cur.min(ts)));
                                        if abort_on_any {
                                            return Ok(false);
                                        }
                                    }
                                }
                            } else if cell.flags.versioned {
                                let shard = t.heads(key)?;
                                if shard.len.load(Ordering::Acquire) > 0 {
                                    let heads = shard.read();
                                    if let Some(head) = heads.get(key) {
                                        if let Some(ts) = t.min_committed_ts_after(
                                            &self.clock,
                                            head,
                                            vmeta.start,
                                            guard,
                                        )? {
                                            found = Some(found.map_or(ts, |cur| cur.min(ts)));
                                            if abort_on_any {
                                                return Ok(false);
                                            }
                                        }
                                    }
                                }
                            }
                            Ok(true)
                        })?;
                }
                if (!abort_on_any || found.is_none()) && t.needs_graveyard(vmeta.start) {
                    if let Some(gy) = t.graveyard.get() {
                        gy.visit_as_of(.., vmeta.start, |key, entry| {
                            let in_span = s
                                .from
                                .as_deref()
                                .is_none_or(|f| cmp(f, key) != Order::Greater)
                                && s.to
                                    .as_deref()
                                    .is_none_or(|to| cmp(key, to) != Order::Greater);
                            if in_span {
                                let mut gy_ts = entry.delete_ts;
                                if let Some(older) =
                                    t.min_undo_ts_after(entry.prev_handle, vmeta.start)?
                                {
                                    gy_ts = gy_ts.min(older);
                                }
                                found = Some(found.map_or(gy_ts, |cur| cur.min(gy_ts)));
                            }
                            Ok(())
                        })?;
                    }
                }
                Ok(found)
            })?;
            if let Some(ts) = hit {
                if abort_on_any {
                    return Err(LimboError::SerializationFailure);
                }
                min_out = Some(min_out.map_or(ts, |o| o.min(ts)));
            }
        }
        Ok(min_out)
    }

    /// Whether the commit may go ahead (decision 5) under the exclusive publish gate with `recent`
    /// write-locked.
    fn validate_incremental_meta(
        &self,
        ctx: ValidateIncrementalCtx<'_>,
        descender: &mut Descender,
    ) -> Result<Option<Ts>> {
        let ValidateIncrementalCtx {
            vmeta,
            reads,
            txn_writes,
            recent,
            occ_txn,
            parallel_max_ts,
            pre,
        } = ctx;
        match vmeta.eff_validation {
            Validation::Snapshot => Ok(None),
            Validation::Precision | Validation::Occ if !vmeta.has_changes => Ok(None),
            _ if reads.lost => Err(LimboError::SerializationFailure),
            Validation::Occ => {
                if reads.is_empty() {
                    return Ok(None);
                }
                let Some(txn) = occ_txn else {
                    return Err(LimboError::InternalError(
                        "versioned storage: missing OCC validation context".into(),
                    ));
                };
                let guard = self.clock.op_workers.enter_reclaim_epoch()?;
                self.occ_pinned(txn, reads, descender, &guard)?;
                Ok(None)
            }
            Validation::Precision | Validation::Ssi => {
                let (mut out_first, in_last) =
                    self.validate_window_meta(vmeta, reads, txn_writes, recent, pre)?;
                if parallel_max_ts > vmeta.start && !reads.is_empty() {
                    let guard = self.clock.op_workers.enter_reclaim_epoch()?;
                    if let Some(tree_out) =
                        self.validate_reads_against_tree(vmeta, reads, descender, &guard)?
                    {
                        out_first = Some(out_first.map_or(tree_out, |o| o.min(tree_out)));
                        if let (Some(o), Some(i)) = (out_first, in_last) {
                            if i >= o {
                                return Err(LimboError::SerializationFailure);
                            }
                        }
                    }
                }
                Ok(out_first)
            }
        }
    }

    /// Silo's read-set check at row grain using the caller's epoch pin: refused if a row `txn`
    /// read, or one in a span it read (read again), has a version committed after its snapshot.
    /// A head no longer kept was last written at or below the low watermark, at or before the
    /// snapshot. The newest committed version is the head's own when its writer committed, else
    /// the newest older one: an open writer's change (another's, or `txn`'s own) stands over a
    /// commit made since the snapshot that `txn` read past, and must not hide it.
    fn occ_pinned(
        &self,
        txn: &Txn,
        reads: &Reads,
        d: &mut Descender,
        guard: &EpochGuard<'_>,
    ) -> Result<()> {
        let moved = |t: &VTree, head: &Head| -> Result<bool> {
            let newest = match self.clock.resolve_pinned(head.writer_id(), guard)? {
                Writer::Committed(ts) => ts,
                Writer::Open(_) | Writer::Aborted => t.resolve_undo_top_ts(head.undo_head)?,
            };
            Ok(newest > txn.start)
        };
        for (tree, key) in &reads.points {
            if self.tree_published_after(*tree, txn.start) {
                return Err(LimboError::SerializationFailure);
            }
            let refused = self.with_tree_pinned(*tree, Some(txn.start), guard, |t| {
                let mut had_head = false;
                let shard = t.heads(key)?;
                if shard.len.load(Ordering::Acquire) > 0 {
                    let heads = shard.read();
                    if let Some(head) = heads.get(key.as_slice()) {
                        had_head = true;
                        if moved(t, head)? {
                            return Ok(true);
                        }
                    }
                }
                if !had_head && t.has_inline_writes() {
                    let (inline_moved, promoted) =
                        t.tree.read_cell(&self.pool, d, key, |cell, _| {
                            let hit = match cell.and_then(|c| c.inline_writer) {
                                Some(w) => matches!(
                                    self.clock.resolve_pinned(w, guard)?,
                                    Writer::Committed(ts) if ts > txn.start
                                ),
                                None => false,
                            };
                            Ok(Some(((hit, cell.is_some_and(promoted_cell)), false)))
                        })?;
                    if inline_moved {
                        return Ok(true);
                    }
                    // As in `validate_reads_against_tree`: a cleared leaf means the head is in.
                    if promoted {
                        if let Some(head) = shard.read().get(key.as_slice()) {
                            if moved(t, head)? {
                                return Ok(true);
                            }
                        }
                    }
                }
                Ok(t.graveyard_has_newer_delete(key.as_slice(), txn.start))
            })?;
            if refused || self.escrow_moved_since(*tree, key.as_slice(), txn.start)? {
                return Err(LimboError::SerializationFailure);
            }
        }
        for s in &reads.spans {
            if self.tree_published_after(s.tree, txn.start) {
                return Err(LimboError::SerializationFailure);
            }
            let refused = self.with_tree_pinned(s.tree, Some(txn.start), guard, |t| {
                let cmp = t.tree.compare();
                let mut hit = false;
                if t.has_any_heads() || t.has_inline_writes() {
                    t.tree
                        .scan_with(&self.pool, d, s.from.as_deref(), |key, cell| {
                            if s.to
                                .as_deref()
                                .is_some_and(|to| cmp(key, to) == Order::Greater)
                            {
                                return Ok(false);
                            }
                            if let Some(w) = cell.inline_writer {
                                if matches!(
                                    self.clock.resolve_pinned(w, guard)?,
                                    Writer::Committed(ts) if ts > txn.start
                                ) {
                                    hit = true;
                                }
                            } else if cell.flags.versioned {
                                let heads = t.heads(key)?.read();
                                if let Some(head) = heads.get(key) {
                                    hit = moved(t, head)?;
                                }
                            }
                            Ok(!hit)
                        })?;
                }
                if !hit && t.needs_graveyard(txn.start) {
                    if let Some(gy) = t.graveyard.get() {
                        gy.visit_as_of(.., txn.start, |key, _| {
                            let in_span = s
                                .from
                                .as_deref()
                                .is_none_or(|f| cmp(f, key) != Order::Greater)
                                && s.to
                                    .as_deref()
                                    .is_none_or(|to| cmp(key, to) != Order::Greater);
                            if in_span {
                                hit = true;
                            }
                            Ok(())
                        })?;
                    }
                }
                if !hit {
                    hit = self.escrow_span_moved_since(
                        s.tree,
                        s.from.as_deref(),
                        s.to.as_deref(),
                        cmp,
                        txn.start,
                    )?;
                }
                Ok(hit)
            })?;
            if refused {
                return Err(LimboError::SerializationFailure);
            }
        }
        Ok(())
    }

    /// Drops kept commits no open transaction began before and returns the freed credit byte total
    /// so the publish batch reuses freed credit without touching global `CreditBudget` on steady
    /// state commits. Also clears `Clock::any_parallel` once every open transaction began at or
    /// after `parallel_max_ts`.
    fn let_go_accum(&self, recent: &mut RecentLog, parallel_max_ts: Ts) -> u64 {
        let mut oldest = self.clock.oldest_txn();
        let durable_bounded = self.clock.durable_bounded.load(Ordering::Acquire);
        let dur_vis = self.clock.durable_visible.load(Ordering::Acquire);
        if durable_bounded
            && dur_vis < oldest
            && recent
                .front()
                .is_some_and(|c| c.ts <= oldest && c.ts > dur_vis)
        {
            // Dekker handshake with `begin_durable_with_scratch`: publish `gc_floor` before
            // re-sampling `oldest_txn` so no concurrent durable-snapshot transaction pinning
            // `start <= oldest` can miss entries pruned past `durable_visible` (`AC-NS.2.1`).
            self.clock.advance_gc_floor(oldest);
            oldest = self.clock.oldest_txn().min(oldest);
        }
        let mut dropped_ts = 0u64;
        let mut freed_bytes = 0u64;
        while recent.front().is_some_and(|c| c.ts <= oldest) {
            if let Some(c) = recent.pop_front() {
                dropped_ts = dropped_ts.max(c.ts);
                freed_bytes = freed_bytes.saturating_add(c.charge_bytes);
                drop(c);
            }
        }
        if dropped_ts > 0 {
            self.clock.advance_gc_floor(dropped_ts);
        }
        let parallel_clear_bound = if durable_bounded {
            oldest.min(dur_vis)
        } else {
            oldest
        };
        if parallel_max_ts > 0 && parallel_clear_bound >= parallel_max_ts {
            self.clock.any_parallel.store(false, Ordering::Release);
        }
        freed_bytes
    }

    /// Commit at `ts` as kept for validations of concurrent transactions, reusing `batch_freed`
    /// credit before calling global `CreditBudget::take` and moving pre-sorted `prepared_writes`
    /// in O(1) without cloning under `Clock::publish`.
    fn kept_meta(
        &self,
        vmeta: ValidateMeta,
        reads: &mut Reads,
        prepared_writes: &mut KeptWrites,
        whole_write_trees: &[u64],
        meta: KeptCommitMeta,
        batch_freed: &mut u64,
    ) -> Result<Option<Committed>> {
        // Its writes are read by the database's validation where that checks commits since a
        // snapshot, and by any SSI transaction's; its reads only by SSI's, so kept where it takes
        // part in SSI (PostgreSQL keeps a SERIALIZABLE transaction's SIREAD locks past its
        // commit while a concurrent one is open: Ports & Grittner, PVLDB 5(12) 2012, section 5).
        let ssi = matches!(vmeta.eff_validation, Validation::Ssi);
        let keeps_writes =
            ssi || matches!(self.validation, Validation::Precision | Validation::Ssi);
        let keep_reads = ssi && !reads.is_empty();
        let reads_unkept = !ssi
            && !reads.is_empty()
            && matches!(
                vmeta.eff_validation,
                Validation::Precision | Validation::Occ
            );
        if !keep_reads {
            reads.clear();
        }
        // An escrow writer's write set holds its escrowed rows (`sorted_write_set`): blind deltas
        // commute, but a transaction that read one of those rows conflicts with them.
        let writes_kept = keeps_writes
            && vmeta.has_changes
            && (!prepared_writes.as_slice().is_empty() || !whole_write_trees.is_empty());
        let keep = writes_kept || keep_reads;
        let read_bytes = if keep_reads {
            meta.read_bytes
        } else {
            *batch_freed = batch_freed.saturating_add(meta.read_bytes);
            0
        };
        if !keep {
            return Ok(None);
        }
        let whole_heap = whole_write_trees
            .len()
            .saturating_sub(1)
            .saturating_mul(size_of::<u64>());
        let size = size_of::<Committed>()
            .saturating_add(prepared_writes.heap_bytes())
            .saturating_add(whole_heap);
        let size_u64 = u64::try_from(size).map_err(|_| LimboError::IntegerOverflow)?;
        if *batch_freed >= size_u64 {
            *batch_freed = batch_freed.saturating_sub(size_u64);
        } else {
            let need = size_u64.saturating_sub(*batch_freed);
            let cb = self.clock.budget.credit_budget();
            if let Err(e) = cb.take("a commit kept for validation", need) {
                reads.clear();
                *batch_freed = batch_freed.saturating_add(read_bytes);
                return Err(e);
            }
            *batch_freed = 0;
        }
        let kept_reads = if keep_reads {
            std::mem::take(reads)
        } else {
            Reads::default()
        };
        let writes = if writes_kept {
            std::mem::take(prepared_writes)
        } else {
            KeptWrites::Empty
        };
        let kept_whole = if writes_kept {
            SmallVec::from_slice(whole_write_trees)
        } else {
            SmallVec::new()
        };
        Ok(Some(Committed {
            ts: meta.ts,
            in_at: if !vmeta.has_changes {
                vmeta.start
            } else {
                meta.ts
            },
            writes,
            whole_write_trees: kept_whole,
            write_tree_mask: meta.write_tree_mask,
            reads: kept_reads,
            reads_unkept,
            out_first: meta.out_first,
            charge_bytes: size_u64.saturating_add(read_bytes),
        }))
    }

    /// Commits kept for validations: a measure of [`Versioned`]'s `recent`.
    pub fn recent_commits(&self) -> usize {
        self.recent.read().len()
    }

    /// Rolls `txn` back: each row it changed as it was before, last change first; buffered
    /// [`TxnArena`] writes are discarded in O(1).
    pub fn abort(&self, txn: Txn, d: &mut Descender) -> Result<()> {
        self.abort_inner(txn, d, false).map(|_| ())
    }

    /// [`Versioned::abort`], returning the warmed [`TxnScratch`] bundle (with arena reset in O(1)
    /// and unused credit parked) for connection-level reuse.
    pub fn abort_returning_scratch(
        &self,
        txn: Txn,
        d: &mut Descender,
    ) -> Result<Option<TxnScratch>> {
        self.abort_inner(txn, d, true)
    }

    /// Releases every active-user `RowidAllocator` registration held by `tracks` without rewinding
    /// (used after a committed transaction has already raised `committed_max` under publish).
    fn leave_rowid_trees(
        &self,
        tracks: &mut SmallVec<[RowidTreeTrack; ROWID_INLINE_TREES]>,
    ) -> Result<()> {
        let mut first_err: Option<LimboError> = None;
        for track in tracks.drain(..) {
            let mut inner_err: Option<LimboError> = None;
            if let Err(e) = self.with_tree_or_dropped_unpinned(track.tree_id, |t| {
                if let Err(err) = t.rowid_leave_user(track.shard) {
                    inner_err = Some(err);
                }
            }) {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            } else if let Some(err) = inner_err {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Attempts exclusive sole-user rewind back to each tree's baseline and releases every
    /// registration in `tracks`, always invoked AFTER rolled-back rows are restored from B-trees
    /// and `heads`.
    fn rewind_and_leave_rowid_trees(
        &self,
        tracks: &mut SmallVec<[RowidTreeTrack; ROWID_INLINE_TREES]>,
    ) -> Result<()> {
        let mut first_err: Option<LimboError> = None;
        for track in tracks.drain(..).rev() {
            let mut inner_err: Option<LimboError> = None;
            if let Err(e) = self.with_tree_or_dropped_unpinned(track.tree_id, |t| {
                if let Err(err) = t.rowid_try_exclusive_rewind_and_leave(
                    track.shard,
                    track.baseline,
                    track.has_bump,
                ) {
                    inner_err = Some(err);
                }
            }) {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            } else if let Some(err) = inner_err {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Rolls `tracks` back to a savepoint: trees first touched after the savepoint (`keep_len..`)
    /// attempt exclusive rewind and release `active_users`; surviving inline-marked trees attempt
    /// exclusive rewind to their saved `max_touched` while staying registered.
    fn rollback_rowid_trees_to(
        &self,
        tracks: &mut SmallVec<[RowidTreeTrack; ROWID_INLINE_TREES]>,
        keep_len: usize,
        marks: &[RowidTreeMark; ROWID_INLINE_TREES],
    ) -> Result<()> {
        let mut first_err: Option<LimboError> = None;
        while tracks.len() > keep_len {
            if let Some(track) = tracks.pop() {
                let mut inner_err: Option<LimboError> = None;
                if let Err(e) = self.with_tree_or_dropped_unpinned(track.tree_id, |t| {
                    if let Err(err) = t.rowid_try_exclusive_rewind_and_leave(
                        track.shard,
                        track.baseline,
                        track.has_bump,
                    ) {
                        inner_err = Some(err);
                    }
                }) {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                } else if let Some(err) = inner_err {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        let marked_len = keep_len.min(ROWID_INLINE_TREES);
        for idx in 0..marked_len {
            let (Some(track), Some(mark)) = (tracks.get_mut(idx), marks.get(idx)) else {
                continue;
            };
            if track.has_bump && track.max_touched != mark.max_touched {
                let mut rewound = false;
                if let Err(e) = self.with_tree_or_dropped_unpinned(track.tree_id, |t| {
                    rewound = t.rowid_try_exclusive_rewind_staying(
                        track.shard,
                        track.baseline,
                        mark.max_touched,
                    );
                }) {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                if rewound {
                    track.has_bump = RowidTreeTrack::has_bump_at(track.baseline, mark.max_touched);
                }
            }
            track.max_touched = mark.max_touched;
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn abort_inner(
        &self,
        mut txn: Txn,
        d: &mut Descender,
        keep_scratch: bool,
    ) -> Result<Option<TxnScratch>> {
        let recycle = if keep_scratch {
            ScratchRecycle::Extract
        } else {
            ScratchRecycle::Drop
        };
        self.abort_in_place(&mut txn, d, recycle)
    }

    pub(crate) fn abort_in_place(
        &self,
        txn: &mut Txn,
        d: &mut Descender,
        recycle: ScratchRecycle,
    ) -> Result<Option<TxnScratch>> {
        txn.check_budget(&self.clock.budget)?;
        let mut iw_rem = txn.inline_writes.len();
        let mut restored = Ok(());
        for (idx, (tree, key)) in txn.changed.iter().enumerate().rev() {
            let inline_loc = iw_rem
                .checked_sub(1)
                .and_then(|pos| txn.inline_writes.get(pos).copied())
                .filter(|w| w.changed_idx == idx);
            if inline_loc.is_some() {
                iw_rem = iw_rem.saturating_sub(1);
            }
            // Unpinned slot lookup keeps abort immune to `op_workers` exhaustion; a tree already
            // dropped and reclaimed has no heads left to restore.
            if let Some(Err(e)) = self.with_tree_slot_unpinned(*tree, |t| match inline_loc {
                Some(loc) => t.restore_inline(
                    &self.pool,
                    d,
                    txn,
                    key,
                    loc.hint.leaf,
                    usize::try_from(loc.open_shard).unwrap_or(0),
                ),
                None => t.restore(&self.pool, d, &self.clock, txn, key),
            }) {
                restored = Err(e);
                break;
            }
        }
        // A restore refused leaves rows naming `txn`, as a transaction dropped with no pool does:
        // aborted, its status is held for them (`TxnStatusTable::abort_holding`) and its
        // open-inline entries go, but it ends all the same: no longer a writer, its waiters woken.
        let left = restored.is_err();
        if left {
            for loc in &txn.inline_writes {
                if let Some((tree, key)) = txn.changed.get(loc.changed_idx) {
                    if let Some(entry) = tree
                        .checked_add(1)
                        .and_then(|slot_id| self.trees.get_initialized_unpinned(slot_id))
                    {
                        entry.with_vtree(|t| {
                            t.remove_open_inline(
                                usize::try_from(loc.open_shard).unwrap_or(0),
                                txn.id,
                                key,
                            );
                        });
                    }
                }
            }
        }
        txn.inline_writes.clear();
        txn.discard_staged_fresh_from(0);
        let escrow_released = txn.release_escrow_from(0);
        let aborted = self.clock.set_aborted(txn, left);
        let rowid_rewound = self.rewind_and_leave_rowid_trees(&mut txn.rowid_trees);
        let mut scratch = None;
        let out = if matches!(recycle, ScratchRecycle::Extract) {
            Some(&mut scratch)
        } else {
            None
        };
        let forgot = self.clock.forget_with(txn, recycle, !left, out);
        restored?;
        aborted?;
        forgot?;
        rowid_rewound?;
        escrow_released?;
        Ok(scratch)
    }

    /// Rolls `txn` back to `sp`, which stays good (SQLite's `ROLLBACK TO` keeps its savepoint):
    /// buffered [`TxnArena`] mutations roll back in O(1), each eager row first changed after `sp`
    /// is restored to its pre-`txn` version, and each eager row changed before and after is reset
    /// to its `sp` value. Monotonic `pg_next_oid_high_water` is preserved across rollback.
    pub fn rollback_to(&self, txn: &mut Txn, sp: Savepoint, d: &mut Descender) -> Result<()> {
        txn.check_budget(&self.clock.budget)?;
        let marked_len = sp.rowid_trees_len.min(ROWID_INLINE_TREES);
        let rowid_mark_invalid = (0..marked_len).any(|idx| {
            let (Some(track), Some(mark)) = (txn.rowid_trees.get(idx), sp.rowid_marks.get(idx))
            else {
                return true;
            };
            track.tree_id != mark.tree_id || track.max_touched < mark.max_touched
        });
        if sp.txn != txn.id
            || sp.ops_bytes > txn.redo.len()
            || sp.ops_count > txn.redo.op_count()
            || sp.changed > txn.changed.len()
            || sp.locked > txn.locked.len()
            || sp.rowid_trees_len > txn.rowid_trees.len()
            || sp.escrow_len > txn.escrow.len()
            || sp.staged_fresh_len > txn.staged_fresh.len()
            || rowid_mark_invalid
        {
            return Err(LimboError::InternalError(
                "versioned storage: a savepoint not of this transaction, or rolled back past"
                    .into(),
            ));
        }
        // Preserve point reads for any FWW-subsumed leaf-batched inserts being rolled back BEFORE
        // mutating `arena`, B-trees, `redo`, or `changed` so Precision, OCC, and SSI all keep
        // their read-set coverage across savepoint rollbacks (`AC-NS.2.1`) and a budget refusal
        // cannot leave `rollback_to` half-applied.
        let preserve_rolled_back_reads =
            txn.tracks_reads() && (self.validation_of(txn) != Validation::Snapshot || txn.siread);
        let restore_end = txn.fww_subsumed_end.min(txn.changed.len());
        if preserve_rolled_back_reads && sp.changed < restore_end {
            let cb = self.clock.budget.credit_budget();
            let mut payer = CreditPayer {
                lease: &mut txn.credit_lease,
                budget: cb,
            };
            if let Some(subsumed) = txn.changed.get(sp.changed..restore_end) {
                for (tree, key) in subsumed {
                    let size = size_of::<(u64, ReadKey)>().saturating_add(key.len());
                    txn.reads.keep(
                        &mut payer,
                        &mut txn.read_bytes,
                        *tree,
                        size,
                        Kept::Point(key),
                    )?;
                }
            }
        }
        // O(1) rollback of buffered `TxnArena` writes & header updates (preserving monotonic OID).
        txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
        if let Some(ref mut arena) = txn.arena {
            txn.pg_next_oid_high_water = txn
                .pg_next_oid_high_water
                .max(arena.pg_next_oid_high_water());
            match sp.arena_mark {
                Some(mark) => arena.rollback_to(mark)?,
                None => {
                    if let Some(ref mut lease) = txn.credit_lease {
                        arena.reset(lease);
                    }
                }
            }
        }
        if txn.latest_header().is_none() {
            txn.header_base = None;
        }
        let mut moved_hints: Vec<(usize, InlineStampHint)> = Vec::new();
        {
            let kept_bytes = txn.redo.as_bytes().get(..sp.ops_bytes).ok_or_else(|| {
                LimboError::InternalError(
                    "versioned storage: savepoint ops offset out of range".into(),
                )
            })?;
            let later_bytes = txn.redo.as_bytes().get(sp.ops_bytes..).ok_or_else(|| {
                LimboError::InternalError(
                    "versioned storage: savepoint ops offset out of range".into(),
                )
            })?;
            let fresh = txn.changed.get(sp.changed..).ok_or_else(|| {
                LimboError::InternalError(
                    "versioned storage: savepoint changed index out of range".into(),
                )
            })?;
            let fresh_rows: FxHashSet<Row<'_>> =
                fresh.iter().map(|(t, k)| (*t, k.as_slice())).collect();
            let mut then: FxHashMap<Row<'_>, Option<&[u8]>> = FxHashMap::default();
            let mut kept_count = 0u32;
            for op in OpIter::new(kept_bytes) {
                kept_count = kept_count
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                match op? {
                    OpRef::Put { tree, key, value } => {
                        then.insert((tree, key), Some(value));
                    }
                    OpRef::Remove { tree, key } => {
                        then.insert((tree, key), None);
                    }
                    OpRef::Made { .. }
                    | OpRef::Dropped { .. }
                    | OpRef::Ordered { .. }
                    | OpRef::Header(_)
                    | OpRef::EpochSeal { .. }
                    | OpRef::EscrowAdd { .. } => continue,
                }
            }
            if kept_count != sp.ops_count {
                return Err(LimboError::InternalError(
                    "versioned storage: savepoint op count mismatch".into(),
                ));
            }
            let mut again: Vec<(Row<'_>, Option<Option<&[u8]>>)> = Vec::new();
            let mut seen: FxHashSet<Row<'_>> = FxHashSet::default();
            let mut later_count = 0u32;
            for op in OpIter::new(later_bytes) {
                later_count = later_count
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                let row = match op? {
                    OpRef::Put { tree, key, .. } | OpRef::Remove { tree, key } => (tree, key),
                    OpRef::Made { .. }
                    | OpRef::Dropped { .. }
                    | OpRef::Ordered { .. }
                    | OpRef::Header(_)
                    | OpRef::EpochSeal { .. }
                    | OpRef::EscrowAdd { .. } => continue,
                };
                if fresh_rows.contains(&row) || !seen.insert(row) {
                    continue;
                }
                let value = then.get(&row).copied();
                let locked = || {
                    txn.locked.iter().any(|l| {
                        txn.changed
                            .get(l.changed)
                            .is_some_and(|(t, k)| (*t, k.as_slice()) == row)
                    })
                };
                if value.is_none() && !locked() {
                    return Err(LimboError::InternalError(
                        "versioned storage: a row changed before a savepoint with no change of it"
                            .into(),
                    ));
                }
                again.push((row, value));
            }
            if sp.ops_count.checked_add(later_count) != Some(txn.redo.op_count()) {
                return Err(LimboError::InternalError(
                    "versioned storage: redo buffer op count mismatch on rollback".into(),
                ));
            }
            for ((tree, key), then) in &again {
                let moved = self.with_tree_live_unpinned(*tree, |t| {
                    t.reset_own(&self.pool, d, txn, key, *then)
                })?;
                if let Some(hint) = moved {
                    if let Some(pos) = txn.inline_write_pos(*tree, key) {
                        moved_hints.push((pos, hint));
                    }
                }
            }
            let mut iw_rem = txn.inline_writes.len();
            for (offset, (tree, key)) in fresh.iter().enumerate().rev() {
                let abs_idx = sp.changed.saturating_add(offset);
                let inline_loc = iw_rem
                    .checked_sub(1)
                    .and_then(|pos| txn.inline_writes.get(pos).copied())
                    .filter(|w| w.changed_idx == abs_idx);
                if inline_loc.is_some() {
                    iw_rem = iw_rem.saturating_sub(1);
                }
                self.with_tree_live_unpinned(*tree, |t| match inline_loc {
                    Some(loc) => t.restore_inline(
                        &self.pool,
                        d,
                        txn,
                        key,
                        loc.hint.leaf,
                        usize::try_from(loc.open_shard).unwrap_or(0),
                    ),
                    None => t.restore(&self.pool, d, &self.clock, txn, key),
                })?;
            }
        }
        for (pos, hint) in moved_hints {
            if let Some(loc) = txn.inline_writes.get_mut(pos) {
                loc.hint = hint;
            }
        }

        while txn
            .inline_writes
            .last()
            .is_some_and(|w| w.changed_idx >= sp.changed)
        {
            txn.inline_writes.pop();
        }

        let removed_keys = txn
            .changed
            .get(sp.changed..)
            .ok_or_else(|| {
                LimboError::InternalError(
                    "versioned storage: savepoint changed index out of range".into(),
                )
            })?
            .iter()
            .try_fold(0u64, |acc, (_, k)| {
                u64::try_from(k.capacity())
                    .ok()
                    .and_then(|c| acc.checked_add(c))
                    .ok_or(LimboError::IntegerOverflow)
            })?;
        txn.release_escrow_from(sp.escrow_len)?;
        txn.discard_staged_fresh_from(sp.staged_fresh_len);
        txn.redo.bytes.truncate(sp.ops_bytes);
        txn.redo.op_count = sp.ops_count;
        txn.changed.truncate(sp.changed);
        // The locks taken after `sp` index the changes just dropped; a write of a lock kept that
        // came after `sp` is undone, so the commit looks each kept one up in the redo again.
        txn.locked_used = txn.locked_used.max(txn.locked.len());
        txn.locked.truncate(sp.locked);
        for lock in &mut txn.locked {
            lock.written = false;
        }
        txn.fww_subsumed_end = txn.fww_subsumed_end.min(sp.changed);
        self.rollback_rowid_trees_to(&mut txn.rowid_trees, sp.rowid_trees_len, &sp.rowid_marks)?;

        let after_keys = txn.charged.checked_sub(removed_keys).ok_or_else(|| {
            LimboError::InternalError("versioned storage: transaction charge underflow".into())
        })?;
        txn.charged = after_keys;
        if removed_keys > 0 {
            txn.release_credit(removed_keys);
        }

        let cb = self.clock.budget.credit_budget();
        let mut payer = CreditPayer {
            lease: &mut txn.credit_lease,
            budget: cb,
        };
        shrink_vec_budgeted(
            &mut txn.changed,
            sp.changed,
            &mut txn.changed_cap_charged,
            &mut txn.charged,
            &mut payer,
            "a transaction's changes",
        )?;
        let mut locked_total = txn.locked_cap_charged;
        shrink_vec_budgeted(
            &mut txn.locked,
            sp.locked,
            &mut txn.locked_cap_charged,
            &mut locked_total,
            &mut payer,
            LOCKED_ROWS,
        )?;
        txn.redo
            .shrink_to_budgeted(sp.ops_bytes, &mut payer, &mut txn.charged)
    }

    /// Drops the versions no open snapshot can see: rows whose cell's version every snapshot sees
    /// lose their heads (and their cells, if removed); committed tombstones above `lwm` move out
    /// of hot leaves into [`GraveyardIndex`]; surviving undo chains are Steam-compacted inside
    /// [`UndoSlabBank`]; retired status slabs and dropped tree slots are epoch-reclaimed.
    pub fn collect(&self, d: &mut Descender) -> Result<usize> {
        self.collect_with_gate(d, None)
    }

    /// [`Versioned::collect`], acquiring `gate` shared around small L1-sized batches of leaf
    /// mutations so a concurrent checkpoint's exclusive pause never starves writers behind a
    /// full-table GC sweep.
    pub(super) fn collect_with_gate(
        &self,
        d: &mut Descender,
        gate: Option<&ShardedGate>,
    ) -> Result<usize> {
        let chunk_len = crate::storage::MachineProfile::current()
            .ok()
            .and_then(|p| p.l1d_bytes)
            .and_then(|b| b.get().checked_div(page::PAGE_SIZE))
            .unwrap_or(1)
            .max(1);
        let _steam_guard = self.clock.snap_workers.enter_steam_window();
        let (open, visible) = self.clock.open_starts();
        let lwm = open.first().map_or(visible, |&oldest| oldest.min(visible));
        self.clock.advance_gc_floor(lwm);
        self.forget_escrow_history(lwm)?;
        // Kept commits no open transaction began before validate nothing: given back here as a
        // publish gives them back, so a store that stops committing holds none.
        let kept_freed = {
            let _publish = self.clock.lock_publish_exclusive();
            let mut recent = self.recent.write();
            self.let_go_accum(&mut recent, 0)
        };
        if kept_freed > 0 {
            self.clock.budget.credit_budget().give(kept_freed);
        }
        let mut collected = 0usize;
        for t in &self.live() {
            // 1. Prune expired tombstones from GraveyardIndex first.
            if let Some(gy) = t.graveyard.get() {
                let _ = gy.prune_below(lwm);
            }

            // 2. Reclaim ripe live heads (`!head.removed && ts <= lwm`) directly in O(1) without
            //    descending B-link leaves; collect only ripe delete tombstones (for physical leaf
            //    removal) and live delete tombstones (`ts > lwm`, for GraveyardIndex evacuation).
            let mut ripe_tombstones = Vec::new();
            let mut gy_candidates = Vec::new();
            // Heads a transaction dropped without a pool left over a committed version: the
            // writer and undo record seen, so only that version is put back.
            let mut dropped_over = Vec::new();
            let mut total_remaining = 0usize;
            for shard in &t.heads {
                if shard.len.load(Ordering::Acquire) == 0 {
                    continue;
                }
                let mut freed_bytes = 0u64;
                let mut removed_live = 0usize;
                let mut dropped_heads: Vec<(ReadKey, Head)> = Vec::new();
                {
                    let mut heads = shard.write();
                    let mut ripe_live_keys: SmallVec<[ReadKey; 32]> = SmallVec::new();
                    for (key, head) in heads.iter() {
                        match self.clock.resolve_head(head)? {
                            Writer::Committed(ts) => {
                                if ts <= lwm {
                                    if head.removed {
                                        ripe_tombstones.push(key.clone());
                                    } else {
                                        ripe_live_keys.push(key.clone());
                                    }
                                } else if head.removed {
                                    gy_candidates.push(key.clone());
                                }
                            }
                            // A dropped transaction's version of a row that had none before:
                            // its head and cell go as a ripe tombstone's do.
                            Writer::Aborted if head.undo_head.is_none() => {
                                ripe_tombstones.push(key.clone());
                            }
                            Writer::Aborted => {
                                dropped_over.push((key.clone(), head.writer_id(), head.undo_head));
                            }
                            Writer::Open(_) => {}
                        }
                    }
                    for key in ripe_live_keys {
                        if let Some((rk, rh)) = heads.remove_entry(key.as_slice()) {
                            freed_bytes = freed_bytes.saturating_add(
                                u64::try_from(head_entry_bytes(rk.len())).unwrap_or(u64::MAX),
                            );
                            dropped_heads.push((rk, rh));
                            removed_live = removed_live.saturating_add(1);
                        }
                    }
                    let rem = heads.len();
                    if removed_live > 0 {
                        shard.len.store(rem, Ordering::Release);
                    }
                    total_remaining = total_remaining.saturating_add(rem);
                }
                drop(dropped_heads);
                if freed_bytes > 0 {
                    self.clock.budget.credit_budget().give(freed_bytes);
                }
                collected = collected.saturating_add(removed_live);
            }
            if t.tree.is_byte_order() && ripe_tombstones.len() > 1 {
                ripe_tombstones.sort_unstable();
            }

            for chunk in dropped_over.chunks(chunk_len) {
                let _changing = gate.map(ShardedGate::read);
                for (key, writer, undo) in chunk {
                    let owned = |h: &Head| h.writer_id() == *writer && h.undo_head == *undo;
                    if t.put_back(&self.pool, d, &self.clock, key.as_slice(), owned)? {
                        collected = collected.saturating_add(1);
                    }
                }
            }

            // 3. Physically remove ripe tombstone cells (`head.removed && ts <= lwm`) in short
            //    gate-shared chunks.
            for chunk in ripe_tombstones.chunks(chunk_len) {
                let _changing = gate.map(ShardedGate::read);
                for key in chunk {
                    let mut detached = DetachedCharges::new(&self.clock.budget);
                    let key_bytes = key.as_slice();
                    let res = t.tree.modify(&self.pool, d, key_bytes, |cell| {
                        let shard = t.heads(key_bytes)?;
                        let mut heads = shard.write();
                        let never_was = match heads.get(key_bytes) {
                            Some(head) => match self.clock.resolve_head(head)? {
                                Writer::Committed(ts) if ts <= lwm => false,
                                Writer::Aborted if head.undo_head.is_none() => true,
                                Writer::Committed(_) | Writer::Open(_) | Writer::Aborted => {
                                    return Ok((Change::Keep, false));
                                }
                            },
                            None => return Ok((Change::Keep, false)),
                        };
                        if let Some((removed_key, removed_head)) = heads.remove_entry(key_bytes) {
                            shard.len.store(heads.len(), Ordering::Release);
                            detached.bytes = detached.bytes.saturating_add(
                                u64::try_from(head_entry_bytes(removed_key.len()))
                                    .unwrap_or(u64::MAX),
                            );
                            detached.detached = Some((removed_key, removed_head));
                        }
                        if never_was {
                            // The dropped writer's count was never taken back by a commit.
                            let _ = shard.open_writers.try_update(
                                Ordering::AcqRel,
                                Ordering::Acquire,
                                |n| n.checked_sub(1),
                            );
                        }
                        let change = match cell {
                            Some(_) if never_was => Change::Remove,
                            Some(c) if c.flags.removed => Change::Remove,
                            Some(_) => Change::Mark(Flags::default()),
                            None => Change::Keep,
                        };
                        Ok((change, true))
                    });
                    drop(detached);
                    if res? {
                        collected = collected.saturating_add(1);
                    }
                }
            }

            // 4. Evacuate committed delete tombstones (`ts > lwm`) from hot leaves to GraveyardIndex.
            for chunk in gy_candidates.chunks(chunk_len) {
                let _changing = gate.map(ShardedGate::read);
                for key in chunk {
                    let mut detached = DetachedCharges::new(&self.clock.budget);
                    let key_bytes = key.as_slice();
                    let res = t.tree.modify(&self.pool, d, key_bytes, |cell| {
                        let Some(c) = cell else {
                            return Ok((Change::Keep, false));
                        };
                        if !c.flags.removed {
                            return Ok((Change::Keep, false));
                        }
                        let shard = t.heads(key_bytes)?;
                        let mut heads = shard.write();
                        let Some(head) = heads.get(key_bytes) else {
                            return Ok((Change::Keep, false));
                        };
                        let Writer::Committed(ts) = self.clock.resolve_head(head)? else {
                            return Ok((Change::Keep, false));
                        };
                        if ts <= lwm {
                            return Ok((Change::Keep, false));
                        }
                        let gy = t.ensure_graveyard(&self.clock.budget);
                        match gy.move_tombstone_to_graveyard(key_bytes, ts, head.undo_head) {
                            Ok(()) => {
                                if let Some((removed_key, removed_head)) =
                                    heads.remove_entry(key_bytes)
                                {
                                    shard.len.store(heads.len(), Ordering::Release);
                                    detached.bytes = detached.bytes.saturating_add(
                                        u64::try_from(head_entry_bytes(removed_key.len()))
                                            .unwrap_or(u64::MAX),
                                    );
                                    detached.detached = Some((removed_key, removed_head));
                                }
                                Ok((Change::Remove, true))
                            }
                            Err(LimboError::MemoryBudget(_)) => Ok((Change::Keep, false)),
                            Err(e) => Err(e),
                        }
                    });
                    drop(detached);
                    if res? {
                        collected = collected.saturating_add(1);
                    }
                }
            }

            // 5. Per-head Steam interval compaction of UndoSlabBank under canonical lock order
            //    `heads[0..SHARDS] -> graveyard -> undo.bank.write()`.
            if let Some(undo) = t.undo.get() {
                let mut shard_guards: Vec<_> = t.heads.iter().map(|s| s.write()).collect();
                let mut specs: Vec<PerHeadCompaction> = Vec::new();
                let mut head_locations: Vec<(usize, Vec<u8>)> = Vec::new();
                for (shard_idx, guard) in shard_guards.iter().enumerate() {
                    for (key, head) in guard.iter() {
                        if head.undo_head.is_none() {
                            continue;
                        }
                        let cell_ts = match self.clock.resolve_head(head)? {
                            Writer::Committed(ts) => Some(ts),
                            Writer::Open(_) | Writer::Aborted => None,
                        };
                        specs.push(PerHeadCompaction {
                            head: head.undo_head,
                            cell_ts,
                            kept_count: head.older_len,
                        });
                        head_locations.push((shard_idx, key.to_vec()));
                    }
                }
                let head_spec_count = specs.len();
                let mut compacted = false;
                if let Some(gy) = t.graveyard.get() {
                    gy.compact_with_lock(&mut specs, |all_specs| {
                        let mut bank = undo.bank.write();
                        let stats =
                            bank.compact_for_per_head_snapshots(&open, visible, all_specs)?;
                        compacted = !all_specs.is_empty() && stats.records_dropped > 0;
                        Ok(())
                    })?;
                } else {
                    let mut bank = undo.bank.write();
                    let stats = bank.compact_for_per_head_snapshots(&open, visible, &mut specs)?;
                    compacted = !specs.is_empty() && stats.records_dropped > 0;
                }
                if compacted {
                    t.last_compacted_ts.fetch_max(visible, Ordering::Release);
                }

                for ((shard_idx, key), spec) in head_locations
                    .iter()
                    .zip(specs.iter().take(head_spec_count))
                {
                    if let Some(guard) = shard_guards.get_mut(*shard_idx) {
                        if let Some(head) = guard.get_mut(key.as_slice()) {
                            head.undo_head = spec.head;
                            head.older_len = spec.kept_count;
                        }
                    }
                }
                drop(shard_guards);
            }

            // 6. Contract sparse head shards (CLRS §17.4.2) and clear `any_heads` when clean.
            let mut empty_after = true;
            for shard in &t.heads {
                let mut heads = shard.write();
                let len = heads.len();
                if len > 0 {
                    empty_after = false;
                }
                if len.saturating_mul(4) < heads.capacity() {
                    heads.shrink_to(len.saturating_mul(2));
                }
            }
            if empty_after && total_remaining == 0 && t.has_any_heads() {
                let guards: Vec<_> = t.heads.iter().map(|s| s.write()).collect();
                if guards.iter().all(|g| g.is_empty()) {
                    t.clear_any_heads();
                }
            }
        }
        // 7. Epoch-reclaim completed status slabs and dropped tree slots.
        self.clock.try_reclaim_status_slabs();
        self.reclaim_dropped_trees()?;
        Ok(collected)
    }

    /// Enables fixed-size HDCC [`HotKeyController`] / [`HotKeySketch`] tracking on this store's
    /// clock (zero overhead when disabled; sketch bytes charged to `clock.budget`).
    pub fn enable_hot_key_tracking(
        &self,
        width: NonZeroUsize,
        depth: NonZeroUsize,
    ) -> Result<&HotKeyController> {
        self.clock.enable_hot_key_tracking(width, depth)
    }

    /// Returns the enabled [`HotKeyController`], or `None` if hot-key tracking is not enabled.
    #[inline]
    #[must_use]
    pub fn hot_keys(&self) -> Option<&HotKeyController> {
        self.clock.hot_keys()
    }

    /// Returns the fixed-size [`HotKeySketch`] when hot-key tracking is enabled.
    #[inline]
    #[must_use]
    pub fn hot_key_sketch(&self) -> Option<&HotKeySketch> {
        self.clock.hot_keys().map(HotKeyController::sketch)
    }

    /// Enables a bounded [`EscrowTable`] of `capacity` hot-counter slots on this store, charging
    /// its exact slot array footprint to `clock.budget` (zero overhead when disabled).
    pub fn enable_escrow(&self, capacity: usize) -> Result<&EscrowTable> {
        if let Some(state) = self.escrow.get() {
            return Ok(&state.table);
        }
        let table_bytes = capacity
            .checked_mul(size_of::<EscrowSlot>())
            .and_then(|b| u64::try_from(b).ok())
            .ok_or(LimboError::IntegerOverflow)?;
        self.clock
            .budget
            .credit_budget()
            .take("escrow table", table_bytes)?;
        let state = Arc::new(EscrowState {
            table: EscrowTable::new(capacity),
            keys: RwLock::new(FxHashMap::default()),
            charged_bytes: AtomicU64::new(table_bytes),
            history_bytes: AtomicU64::new(0),
            budget: Arc::clone(&self.clock.budget.inner),
            dropped_trees: AtomicUsize::new(0),
            active_rows: AtomicUsize::new(0),
            quiesced_rows: AtomicUsize::new(0),
            pending_quiesce_trees: AtomicUsize::new(0),
        });
        // A losing state gives its table charge back as it drops.
        drop(self.escrow.set(state));
        self.escrow.get().map(|s| &s.table).ok_or_else(|| {
            LimboError::InternalError("versioned storage: missing escrow state".into())
        })
    }

    /// Returns the enabled [`EscrowTable`], or `None` if escrow is not enabled.
    #[inline]
    #[must_use]
    pub fn escrow_table(&self) -> Option<&EscrowTable> {
        self.escrow.get().map(|s| &s.table)
    }

    /// Lock-free check of whether any tree currently holds active or quiesced escrow entries.
    #[inline]
    #[must_use]
    pub fn has_escrow(&self) -> bool {
        self.escrow.get().is_some_and(|s| {
            s.active_rows.load(Ordering::Acquire) > 0 || s.quiesced_rows.load(Ordering::Acquire) > 0
        })
    }

    /// Whether `tree` currently has any active or quiesced escrow entries requiring read overlays.
    #[inline]
    #[must_use]
    pub fn tree_has_escrow(&self, tree: u64) -> bool {
        let Some(state) = self.escrow.get() else {
            return false;
        };
        if state.active_rows.load(Ordering::Acquire) == 0
            && state.quiesced_rows.load(Ordering::Acquire) == 0
        {
            return false;
        }
        state
            .keys
            .read()
            .get(&tree)
            .is_some_and(|t| !t.rows.is_empty() || !t.quiesced.is_empty())
    }

    /// Whether `tree` currently has any active (unquiesced) escrow rows.
    #[inline]
    #[must_use]
    pub fn tree_has_active_escrow(&self, tree: u64) -> bool {
        let Some(state) = self.escrow.get() else {
            return false;
        };
        if state.active_rows.load(Ordering::SeqCst) == 0 {
            return false;
        }
        state
            .keys
            .read()
            .get(&tree)
            .is_some_and(|t| t.dropped_at.is_none() && !t.rows.is_empty())
    }

    /// Whether row `(tree, key)` currently has any active (unquiesced) escrow columns.
    #[inline]
    #[must_use]
    pub fn row_has_active_escrow(&self, tree: u64, key: &[u8]) -> bool {
        let Some(state) = self.escrow.get() else {
            return false;
        };
        if state.active_rows.load(Ordering::SeqCst) == 0 {
            return false;
        }
        state
            .keys
            .read()
            .get(&tree)
            .is_some_and(|t| t.dropped_at.is_none() && t.rows.contains_key(key))
    }

    /// Marks `tree` for deferred quiescing once its active escrow holder finishes. Stored directly
    /// on [`EscrowTree::quiesce_pending`] so it is bounded by `EscrowTable::capacity()` with zero
    /// separate queue and zero silent drops; a no-op if `tree` has no active un-dropped escrow rows.
    pub fn request_escrow_tree_quiesce(&self, tree: u64) {
        let Some(state) = self.escrow.get() else {
            return;
        };
        if state.active_rows.load(Ordering::Acquire) == 0 {
            return;
        }
        let mut by_tree = state.keys.write();
        let Some(escrowed) = by_tree.get_mut(&tree) else {
            return;
        };
        if escrowed.dropped_at.is_some() || escrowed.rows.is_empty() {
            return;
        }
        if !escrowed.quiesce_pending {
            escrowed.quiesce_pending = true;
            state.pending_quiesce_trees.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Lock-free check of whether any active escrowed tree has a deferred quiesce pending.
    #[inline]
    #[must_use]
    pub fn has_pending_escrow_quiesces(&self) -> bool {
        self.escrow
            .get()
            .is_some_and(|s| s.pending_quiesce_trees.load(Ordering::Acquire) > 0)
    }

    /// Clears all pending quiesce flags and returns every tree that still has active un-dropped
    /// escrow rows.
    pub fn take_pending_escrow_quiesce_trees(&self) -> Vec<u64> {
        let Some(state) = self.escrow.get() else {
            return Vec::new();
        };
        if state.pending_quiesce_trees.load(Ordering::Acquire) == 0 {
            return Vec::new();
        }
        let mut by_tree = state.keys.write();
        let mut out = Vec::new();
        for (&tree, escrowed) in by_tree.iter_mut() {
            if escrowed.quiesce_pending {
                escrowed.quiesce_pending = false;
                if escrowed.dropped_at.is_none() && !escrowed.rows.is_empty() {
                    out.push(tree);
                }
            }
        }
        state.pending_quiesce_trees.store(0, Ordering::Release);
        out
    }

    /// Returns the registration timestamp `reg_at` of active escrow column `(tree, key, col_idx)`.
    #[must_use]
    pub fn escrow_registered_at(&self, tree: u64, key: &[u8], col_idx: u16) -> Option<Ts> {
        let state = self.escrow.get()?;
        if state.active_rows.load(Ordering::Acquire) == 0 {
            return None;
        }
        let by_tree = state.keys.read();
        by_tree
            .get(&tree)
            .filter(|t| t.dropped_at.is_none())
            .and_then(|t| t.rows.get(key))
            .and_then(|active| column_entry(&active.columns, col_idx))
            .map(|c| c.reg_at)
    }

    /// Inspects `(tree, key, col_idx)` against the enabled escrow registry: returns
    /// [`ExistingEscrow::Registered`] if already registered with `domain`, refuses with
    /// [`LimboError::InvalidArgument`] if escrow is disabled or registered with a conflicting
    /// domain, or returns [`ExistingEscrow::Unregistered`] with the row's other escrow columns.
    pub(crate) fn inspect_escrow_column(
        &self,
        tree: u64,
        key: &[u8],
        col_idx: u16,
        domain: IntDomain,
    ) -> Result<ExistingEscrow> {
        let state = self.escrow.get().ok_or_else(escrow_not_enabled)?;
        let by_tree = state.keys.read();
        let escrowed = by_tree.get(&tree);
        if escrowed.is_some_and(|escrowed| escrowed.dropped_at.is_some()) {
            return Err(no_tree(tree));
        }
        let Some(active) = escrowed.and_then(|escrowed| escrowed.rows.get(key)) else {
            return Ok(ExistingEscrow::Unregistered(SmallVec::new()));
        };
        let mut others = SmallVec::new();
        for col in &active.columns {
            let slot_domain = state.table.slot(col.slot_id)?.domain();
            if col.col_idx == col_idx {
                if slot_domain != domain {
                    return Err(LimboError::InvalidArgument(format!(
                        "versioned storage: escrow column {col_idx} of tree {tree} is already registered with a different domain"
                    )));
                }
                return Ok(ExistingEscrow::Registered(col.slot_id));
            }
            others.push((col.col_idx, slot_domain));
        }
        Ok(ExistingEscrow::Unregistered(others))
    }

    /// Registers column `col_idx` of row `(tree, key)`, a `domain` integer whose stored value is
    /// `stored`, with an [`EscrowSlot`], as [`EscrowSlot::seeded`] admits one: a stored `NULL`
    /// (`None`) takes none and returns `None`, so [`Versioned::escrow_add`] refuses the row and
    /// its update runs as a read-modify-write; a value outside `domain` is refused with
    /// [`LimboError::IntegerOverflow`], claiming nothing. A column already registered with the
    /// same domain returns its slot; a conflicting domain is refused with
    /// [`LimboError::InvalidArgument`]. The registry entry is charged to `clock.budget`.
    pub fn register_escrow_column(
        &self,
        tree: u64,
        key: &[u8],
        col_idx: u16,
        domain: IntDomain,
        stored: Option<i64>,
    ) -> Result<Option<EscrowSlotId>> {
        // The row's value is the one committed at or before `visible`: an older snapshot is
        // refused rather than read a value it never saw.
        let seeded_at = self.clock.visible.load(Ordering::Acquire);
        self.register_escrow_column_at(tree, key, col_idx, domain, stored, seeded_at)
    }

    /// Like [`Versioned::register_escrow_column`], anchoring the new slot's history floor at the
    /// exact commit timestamp `seeded_at` from which `stored` was read.
    pub(crate) fn register_escrow_column_at(
        &self,
        tree: u64,
        key: &[u8],
        col_idx: u16,
        domain: IntDomain,
        stored: Option<i64>,
        seeded_at: Ts,
    ) -> Result<Option<EscrowSlotId>> {
        self.register_escrow_column_at_if(
            EscrowColSpec {
                tree,
                key,
                col_idx,
                domain,
            },
            stored,
            seeded_at,
            || true,
        )
    }

    /// Like [`Versioned::register_escrow_column_at`], evaluating `allow` under `state.keys.write()`
    /// after `SeqCst`-incrementing `active_rows` and before claiming a slot or inserting into
    /// `rows`. When `allow()` returns `false`, rolls back `active_rows` before releasing
    /// `state.keys.write()` so no concurrent `escrow_add` can ever observe a declined registration.
    pub(crate) fn register_escrow_column_at_if(
        &self,
        spec: EscrowColSpec<'_>,
        stored: Option<i64>,
        seeded_at: Ts,
        allow: impl FnOnce() -> bool,
    ) -> Result<Option<EscrowSlotId>> {
        let EscrowColSpec {
            tree,
            key,
            col_idx,
            domain,
        } = spec;
        let state = self.escrow.get().ok_or_else(escrow_not_enabled)?;
        let Some(initial) = stored else {
            return Ok(None);
        };
        struct ActiveRowRollback<'a> {
            active_rows: &'a AtomicUsize,
            armed: bool,
        }
        impl Drop for ActiveRowRollback<'_> {
            fn drop(&mut self) {
                if self.armed {
                    self.active_rows.fetch_sub(1, Ordering::SeqCst);
                }
            }
        }
        let mut by_tree = state.keys.write();
        if by_tree
            .get(&tree)
            .is_some_and(|escrowed| escrowed.dropped_at.is_some())
        {
            return Err(no_tree(tree));
        }
        let columns = by_tree
            .get(&tree)
            .and_then(|escrowed| escrowed.rows.get(key))
            .map(|active| &active.columns);
        if let Some(existing) = columns.and_then(|cols| column_slot(cols, col_idx)) {
            if state.table.slot(existing)?.domain() != domain {
                return Err(LimboError::InvalidArgument(format!(
                    "versioned storage: escrow column {col_idx} of tree {tree} is already registered with a different domain"
                )));
            }
            if !allow() {
                return Ok(None);
            }
            return Ok(Some(existing));
        }
        let mut active_guard = if columns.is_none() {
            state.active_rows.fetch_add(1, Ordering::SeqCst);
            ActiveRowRollback {
                active_rows: &state.active_rows,
                armed: true,
            }
        } else {
            ActiveRowRollback {
                active_rows: &state.active_rows,
                armed: false,
            }
        };
        if !allow() {
            return Ok(None);
        }
        // A row's columns grow one at a time to exactly the entries they hold, so the bytes
        // charged before the push are the bytes its buffer holds after it.
        let (entry_bytes, grows) = match columns {
            None => (
                escrow_row_bytes(key.len(), EscrowColumns::new().capacity())?,
                false,
            ),
            Some(cols) => {
                let grows = cols.len() == cols.capacity();
                let cap_after = if grows {
                    cols.len()
                        .checked_add(1)
                        .ok_or(LimboError::IntegerOverflow)?
                } else {
                    cols.capacity()
                };
                let before = escrow_row_bytes(key.len(), cols.capacity())?;
                let after = escrow_row_bytes(key.len(), cap_after)?;
                let grown = after
                    .checked_sub(before)
                    .ok_or(LimboError::IntegerOverflow)?;
                (grown, grows)
            }
        };
        let budget = self.clock.budget.credit_budget();
        budget.take("escrow key", entry_bytes)?;
        let mut key_buf = Vec::new();
        if columns.is_none() {
            if key_buf.try_reserve_exact(key.len()).is_err() {
                budget.give(entry_bytes);
                return Err(LimboError::OutOfMemory);
            }
            key_buf.extend_from_slice(key);
        }
        let rows = &mut by_tree.entry(tree).or_default().rows;
        if let Some(active) = rows.get_mut(key).filter(|_| grows) {
            if active.columns.try_reserve_exact(1).is_err() {
                budget.give(entry_bytes);
                return Err(LimboError::OutOfMemory);
            }
        }
        let slot_id = match state.table.claim_seeded(initial, domain, seeded_at) {
            Ok(id) => id,
            Err(e) => {
                if let Some(active) = rows.get_mut(key).filter(|_| grows) {
                    active.columns.shrink_to_fit();
                }
                budget.give(entry_bytes);
                return Err(e);
            }
        };
        let entry = EscrowCol {
            col_idx,
            slot_id,
            reg_at: seeded_at,
        };
        match rows.get_mut(key) {
            Some(active) => active.columns.push(entry),
            None => {
                let mut cols = EscrowColumns::new();
                cols.push(entry);
                rows.insert(
                    key_buf,
                    ActiveEscrowRow {
                        columns: cols,
                        quiescing: false,
                    },
                );
                active_guard.armed = false;
            }
        }
        state.charged_bytes.fetch_add(entry_bytes, Ordering::AcqRel);
        Ok(Some(slot_id))
    }

    /// Quiesces a single active escrowed row `(tree, key)` under `Database::gate.write()`:
    /// refuses with retryable [`LimboError::WriteWriteConflict`] if any transaction holds an
    /// uncommitted escrow reservation on it; otherwise materializes its committed escrow column
    /// values into the B-link cell at `effective_ts`, retires its slots, removes the active
    /// registration, and retains pre-quiesce slot history for any open snapshot older than
    /// `effective_ts`. Returns `Ok(true)` if an active row was quiesced.
    pub(crate) fn quiesce_escrow_row(
        &self,
        d: &mut Descender,
        tree: u64,
        key: &[u8],
    ) -> Result<bool> {
        let Some(state) = self.escrow.get() else {
            return Ok(false);
        };
        if state.active_rows.load(Ordering::Acquire) == 0 {
            return Ok(false);
        }
        let keys = {
            let by_tree = state.keys.read();
            let Some(escrowed) = by_tree.get(&tree) else {
                return Ok(false);
            };
            if escrowed.dropped_at.is_some() || !escrowed.rows.contains_key(key) {
                return Ok(false);
            }
            vec![key.to_vec()]
        };
        Ok(self.quiesce_escrow_keys(d, tree, &keys)? > 0)
    }

    /// Quiesces every active escrowed row of `tree` under `Database::gate.write()` (used before
    /// general VDBE write cursors, `ALTER TABLE`, `Switch::clear`, and `COLUMNAR` copy builds).
    /// Refuses with retryable [`LimboError::WriteWriteConflict`] if any row in `tree` currently
    /// has an in-flight escrow holder. Returns the number of rows quiesced.
    pub(crate) fn quiesce_escrow_tree(&self, d: &mut Descender, tree: u64) -> Result<usize> {
        let Some(state) = self.escrow.get() else {
            return Ok(0);
        };
        if state.active_rows.load(Ordering::Acquire) == 0 {
            return Ok(0);
        }
        let keys: Vec<Vec<u8>> = {
            let by_tree = state.keys.read();
            let Some(escrowed) = by_tree.get(&tree) else {
                return Ok(0);
            };
            if escrowed.dropped_at.is_some() || escrowed.rows.is_empty() {
                return Ok(0);
            }
            escrowed.rows.keys().cloned().collect()
        };
        self.quiesce_escrow_keys(d, tree, &keys)
    }

    fn quiesce_escrow_keys(&self, d: &mut Descender, tree: u64, keys: &[Vec<u8>]) -> Result<usize> {
        let Some(state) = self.escrow.get() else {
            return Ok(0);
        };
        if keys.is_empty() {
            return Ok(0);
        }
        // Fail fast if any target row currently has an uncommitted escrow holder before touching
        // any row in the batch, so callers see clean retryable `WriteWriteConflict`.
        {
            let by_tree = state.keys.read();
            let Some(escrowed) = by_tree.get(&tree) else {
                return Ok(0);
            };
            if escrowed.dropped_at.is_some() {
                return Ok(0);
            }
            for key in keys {
                if let Some(active) = escrowed.rows.get(key.as_slice()) {
                    if active.quiescing {
                        return Err(LimboError::WriteWriteConflict);
                    }
                    for col in &active.columns {
                        if state.table.slot(col.slot_id)?.holds_reservations() {
                            return Err(LimboError::WriteWriteConflict);
                        }
                    }
                }
            }
        }
        let mut quiesced_count = 0usize;
        for key in keys {
            if self.quiesce_one_escrow_key(state, d, tree, key.as_slice())? {
                quiesced_count = quiesced_count.saturating_add(1);
            }
        }
        Ok(quiesced_count)
    }

    fn quiesce_one_escrow_key(
        &self,
        state: &EscrowState,
        d: &mut Descender,
        tree: u64,
        key: &[u8],
    ) -> Result<bool> {
        struct QuiesceReset<'a> {
            state: &'a EscrowState,
            tree: u64,
            key: &'a [u8],
            armed: bool,
        }
        impl Drop for QuiesceReset<'_> {
            fn drop(&mut self) {
                if self.armed {
                    let mut by_tree = self.state.keys.write();
                    if let Some(active) = by_tree
                        .get_mut(&self.tree)
                        .and_then(|t| t.rows.get_mut(self.key))
                    {
                        active.quiescing = false;
                    }
                }
            }
        }

        // Phase 1: under `keys.write()`, verify zero reservations and mark `quiescing = true` so
        // concurrent `escrow_add` calls (which hold `keys.read()` across `reserve_held`) receive
        // retryable `WriteWriteConflict` instead of taking new reservations.
        let snapshot_cols: SmallVec<[(EscrowCol, i64, Ts); 2]> = {
            let mut by_tree = state.keys.write();
            let Some(escrowed) = by_tree.get_mut(&tree) else {
                return Ok(false);
            };
            if escrowed.dropped_at.is_some() {
                return Ok(false);
            }
            let Some(active) = escrowed.rows.get_mut(key) else {
                return Ok(false);
            };
            if active.quiescing {
                return Err(LimboError::WriteWriteConflict);
            }
            for col in &active.columns {
                if state.table.slot(col.slot_id)?.holds_reservations() {
                    return Err(LimboError::WriteWriteConflict);
                }
            }
            let mut cols: SmallVec<[(EscrowCol, i64, Ts); 2]> = SmallVec::new();
            for &col in &active.columns {
                let slot = state.table.slot(col.slot_id)?;
                cols.push((col, slot.committed(), slot.newest_commit()));
            }
            active.quiescing = true;
            cols
        };
        let mut guard = QuiesceReset {
            state,
            tree,
            key,
            armed: true,
        };

        let mut effective_ts: Ts = 0;
        let mut has_deltas = false;
        for &(col, _, newest) in &snapshot_cols {
            if newest > effective_ts {
                effective_ts = newest;
            }
            if newest > col.reg_at {
                has_deltas = true;
            }
        }

        // Phase 2: pre-allocate and budget-charge the quiesced history entry (if any open snapshot
        // can still observe timestamps below `effective_ts`) BEFORE mutating the B-link cell, so
        // Phase 4 (finalizing the unregister) is infallible.
        let lwm = self.clock.low_watermark();
        let keep_quiesced = has_deltas && lwm < effective_ts;
        let budget = self.clock.budget.credit_budget();
        let mut prepped_quiesced: Option<(Option<Vec<u8>>, QuiescedColumns, u64, u64)> = None;
        if keep_quiesced {
            let (existing_len, existing_cap, had_key) = {
                let by_tree = state.keys.read();
                match by_tree.get(&tree).and_then(|t| t.quiesced.get(key)) {
                    Some(q) => (q.len(), q.capacity(), true),
                    None => (0, 0, false),
                }
            };
            let new_len = existing_len
                .checked_add(snapshot_cols.len())
                .ok_or(LimboError::IntegerOverflow)?;
            let mut merged = QuiescedColumns::new();
            let extra = new_len.saturating_sub(merged.inline_size());
            if extra > 0 && merged.try_reserve_exact(new_len).is_err() {
                return Err(LimboError::OutOfMemory);
            }
            let before_bytes = if had_key {
                quiesced_row_bytes(key.len(), existing_cap)?
            } else {
                0
            };
            let after_bytes = quiesced_row_bytes(key.len(), merged.capacity())?;
            let charge_delta = after_bytes.saturating_sub(before_bytes);
            let shrink_refund = before_bytes.saturating_sub(after_bytes);
            if charge_delta > 0 {
                budget.take("escrow quiesced history", charge_delta)?;
            }
            let key_buf = if had_key {
                None
            } else {
                let mut kb = Vec::new();
                if kb.try_reserve_exact(key.len()).is_err() {
                    if charge_delta > 0 {
                        budget.give(charge_delta);
                    }
                    return Err(LimboError::OutOfMemory);
                }
                kb.extend_from_slice(key);
                Some(kb)
            };
            prepped_quiesced = Some((key_buf, merged, charge_delta, shrink_refund));
        }

        // Phase 3: read committed row, fold all escrowed columns into it, and materialize into the
        // B-link tree at `effective_ts` when at least one delta committed since registration.
        if has_deltas {
            let snap = match self.clock.snapshot() {
                Ok(s) => s,
                Err(e) => {
                    if let Some((_, _, charged, _)) = prepped_quiesced.take() {
                        if charged > 0 {
                            budget.give(charged);
                        }
                    }
                    return Err(e);
                }
            };
            let read_res = self.with_tree_at(tree, &snap, |t| {
                t.read_committed_for_escrow(&self.pool, d, &self.clock, &snap, key)
            });
            self.clock.close(snap.start);
            let row_opt = match read_res {
                Ok(r) => r,
                Err(e) => {
                    if let Some((_, _, charged, _)) = prepped_quiesced.take() {
                        if charged > 0 {
                            budget.give(charged);
                        }
                    }
                    return Err(e);
                }
            };
            if let Some(mut row) = row_opt {
                for &(col, committed, _) in &snapshot_cols {
                    match escrow_bamboo::patch_record_int_column(&row, col.col_idx, |_| {
                        Ok(committed)
                    }) {
                        Ok(patched) => row = patched,
                        Err(e) => {
                            if let Some((_, _, charged, _)) = prepped_quiesced.take() {
                                if charged > 0 {
                                    budget.give(charged);
                                }
                            }
                            return Err(e);
                        }
                    }
                }
                if let Err(e) = self.with_tree(tree, |t| {
                    t.materialize_escrow_row(&self.pool, d, &self.clock, key, &row, effective_ts)
                }) {
                    if let Some((_, _, charged, _)) = prepped_quiesced.take() {
                        if charged > 0 {
                            budget.give(charged);
                        }
                    }
                    return Err(e);
                }
            } else if let Some((_, _, charged, _)) = prepped_quiesced.take() {
                if charged > 0 {
                    budget.give(charged);
                }
            }
        }

        // Phase 4: retire slots, unregister active row, install pre-allocated quiesced history
        // (if needed), and reconcile exact memory budget accounting.
        let mut freed_bytes = 0u64;
        {
            let mut by_tree = state.keys.write();
            guard.armed = false;
            if let Some(escrowed) = by_tree.get_mut(&tree) {
                if let Some(removed) = escrowed.rows.remove(key) {
                    for col in &removed.columns {
                        if let Ok(slot) = state.table.slot(col.slot_id) {
                            slot.retire();
                        }
                    }
                    state.active_rows.fetch_sub(1, Ordering::SeqCst);
                    if let Ok(rb) = escrow_row_bytes(key.len(), removed.columns.capacity()) {
                        freed_bytes = freed_bytes.saturating_add(rb);
                    }
                    if escrowed.rows.is_empty() && escrowed.quiesce_pending {
                        escrowed.quiesce_pending = false;
                        state.pending_quiesce_trees.fetch_sub(1, Ordering::AcqRel);
                    }
                }
                if let Some((key_buf, mut merged, charged, shrink_refund)) = prepped_quiesced.take()
                {
                    if let Some(existing) = escrowed.quiesced.remove(key) {
                        for item in existing {
                            merged.push(item);
                        }
                        for &(col, _, _) in &snapshot_cols {
                            merged.push(QuiescedEscrowCol {
                                col_idx: col.col_idx,
                                slot_id: col.slot_id,
                                reg_at: col.reg_at,
                                quiesced_at: effective_ts,
                            });
                        }
                        let insert_key = key_buf.unwrap_or_else(|| key.to_vec());
                        escrowed.quiesced.insert(insert_key, merged);
                    } else {
                        for &(col, _, _) in &snapshot_cols {
                            merged.push(QuiescedEscrowCol {
                                col_idx: col.col_idx,
                                slot_id: col.slot_id,
                                reg_at: col.reg_at,
                                quiesced_at: effective_ts,
                            });
                        }
                        let insert_key = key_buf.unwrap_or_else(|| key.to_vec());
                        escrowed.quiesced.insert(insert_key, merged);
                        state.quiesced_rows.fetch_add(1, Ordering::AcqRel);
                    }
                    if charged > 0 {
                        state.charged_bytes.fetch_add(charged, Ordering::AcqRel);
                    }
                    if shrink_refund > 0 {
                        freed_bytes = freed_bytes.saturating_add(shrink_refund);
                    }
                }
                if escrowed.dropped_at.is_none()
                    && escrowed.rows.is_empty()
                    && escrowed.quiesced.is_empty()
                {
                    by_tree.remove(&tree);
                }
            } else if let Some((_, _, charged, _)) = prepped_quiesced.take() {
                if charged > 0 {
                    budget.give(charged);
                }
            }
        }
        if freed_bytes > 0 {
            state.charged_bytes.fetch_sub(freed_bytes, Ordering::AcqRel);
            budget.give(freed_bytes);
        }
        Ok(true)
    }

    /// Reads all active and pre-quiesce escrow column overrides for row `(tree, key)` at
    /// `snap_start` (plus own uncommitted reservations when `txn` is `Some`), calling
    /// `on_overflow` when an own-write sum exceeds a column's [`IntDomain`].
    pub(crate) fn escrow_overrides_for_snapshot(
        &self,
        tree: u64,
        key: &[u8],
        snap_start: Ts,
        mut txn: Option<&mut Txn>,
        on_overflow: impl Fn(IntDomain) -> LimboError,
    ) -> Result<SmallVec<[(u16, i64); 2]>> {
        let Some(state) = self.escrow.get() else {
            return Ok(SmallVec::new());
        };
        if state.active_rows.load(Ordering::Acquire) == 0
            && state.quiesced_rows.load(Ordering::Acquire) == 0
        {
            return Ok(SmallVec::new());
        }
        let mut matched: SmallVec<[(u16, EscrowSlotId, bool); 2]> = SmallVec::new();
        let mut needs_keep_point = false;
        {
            let by_tree = state.keys.read();
            let Some(escrowed) = by_tree.get(&tree) else {
                return Ok(SmallVec::new());
            };
            if escrowed.dropped_at.is_some_and(|at| snap_start >= at) {
                return Ok(SmallVec::new());
            }
            if let Some(active) = escrowed.rows.get(key) {
                for &col in &active.columns {
                    if snap_start >= col.reg_at {
                        matched.push((col.col_idx, col.slot_id, true));
                    } else {
                        needs_keep_point = true;
                    }
                }
            }
            if let Some(quiesced) = escrowed.quiesced.get(key) {
                for &q in quiesced {
                    if snap_start >= q.reg_at && snap_start < q.quiesced_at {
                        matched.push((q.col_idx, q.slot_id, false));
                    }
                }
            }
        }
        if (needs_keep_point || !matched.is_empty())
            && txn.as_deref().is_some_and(Txn::tracks_reads)
        {
            if let Some(t) = txn.as_deref_mut() {
                self.keep_point(t, tree, key)?;
            }
        }
        let mut out: SmallVec<[(u16, i64); 2]> = SmallVec::new();
        for (col_idx, slot_id, is_active) in matched {
            let slot = state.table.slot(slot_id)?;
            let domain = slot.domain();
            match slot.value_at(snap_start) {
                Ok(base) => {
                    let mut val = i128::from(base);
                    if is_active {
                        if let Some(t) = txn.as_deref() {
                            if t.escrow_state
                                .as_ref()
                                .is_some_and(|held| Arc::ptr_eq(held, state))
                            {
                                for entry in t.escrow.iter().filter(|e| e.slot == slot_id) {
                                    val = val
                                        .checked_add(i128::from(entry.delta))
                                        .ok_or_else(|| on_overflow(domain))?;
                                }
                            }
                        }
                    }
                    let final_val = slot.in_domain(val).map_err(|err| match err {
                        LimboError::IntegerOverflow => on_overflow(domain),
                        other => other,
                    })?;
                    out.push((col_idx, final_val));
                }
                Err(LimboError::InvalidArgument(_)) => {}
                Err(LimboError::IntegerOverflow) => return Err(on_overflow(domain)),
                Err(err) => return Err(err),
            }
        }
        Ok(out)
    }

    /// Reads the single escrow column override `(tree, key, col_idx)` at `snap_start` (checking
    /// both active and pre-quiesce historical entries), or `Ok(None)` when the B-link cell holds
    /// the exact value for `snap_start`.
    pub(crate) fn escrow_column_override_at(
        &self,
        tree: u64,
        key: &[u8],
        col_idx: u16,
        snap_start: Ts,
        mut txn: Option<&mut Txn>,
        on_overflow: impl Fn(IntDomain) -> LimboError,
    ) -> Result<Option<i64>> {
        let Some(state) = self.escrow.get() else {
            return Ok(None);
        };
        if state.active_rows.load(Ordering::Acquire) == 0
            && state.quiesced_rows.load(Ordering::Acquire) == 0
        {
            return Ok(None);
        }
        let mut found: Option<(EscrowSlotId, bool)> = None;
        let mut needs_keep_point = false;
        {
            let by_tree = state.keys.read();
            let Some(escrowed) = by_tree.get(&tree) else {
                return Ok(None);
            };
            if escrowed.dropped_at.is_some_and(|at| snap_start >= at) {
                return Ok(None);
            }
            if let Some(active) = escrowed.rows.get(key) {
                if let Some(col) = column_entry(&active.columns, col_idx) {
                    if snap_start >= col.reg_at {
                        found = Some((col.slot_id, true));
                    } else {
                        needs_keep_point = true;
                    }
                }
            }
            if found.is_none() {
                if let Some(quiesced) = escrowed.quiesced.get(key) {
                    if let Some(q) = quiesced
                        .iter()
                        .find(|q| {
                            q.col_idx == col_idx
                                && snap_start >= q.reg_at
                                && snap_start < q.quiesced_at
                        })
                        .copied()
                    {
                        found = Some((q.slot_id, false));
                    }
                }
            }
        }
        if (needs_keep_point || found.is_some()) && txn.as_deref().is_some_and(Txn::tracks_reads) {
            if let Some(t) = txn.as_deref_mut() {
                self.keep_point(t, tree, key)?;
            }
        }
        let Some((slot_id, is_active)) = found else {
            return Ok(None);
        };
        let slot = state.table.slot(slot_id)?;
        let domain = slot.domain();
        match slot.value_at(snap_start) {
            Ok(base) => {
                let mut val = i128::from(base);
                if is_active {
                    if let Some(t) = txn.as_deref() {
                        if t.escrow_state
                            .as_ref()
                            .is_some_and(|held| Arc::ptr_eq(held, state))
                        {
                            for entry in t.escrow.iter().filter(|e| e.slot == slot_id) {
                                val = val
                                    .checked_add(i128::from(entry.delta))
                                    .ok_or_else(|| on_overflow(domain))?;
                            }
                        }
                    }
                }
                let final_val = slot.in_domain(val).map_err(|err| match err {
                    LimboError::IntegerOverflow => on_overflow(domain),
                    other => other,
                })?;
                Ok(Some(final_val))
            }
            Err(LimboError::InvalidArgument(_)) => Ok(None),
            Err(LimboError::IntegerOverflow) => Err(on_overflow(domain)),
            Err(err) => Err(err),
        }
    }

    /// Refuses a general write (a put or a removal) of row `(tree, key)` while it has active
    /// escrow columns, with [`LimboError::InvalidArgument`]: its cell holds the values those
    /// columns were registered with, so a put would carry them back over every delta committed
    /// since, and a delta committed after a removal would name no row for recovery to replay it on
    /// (§16.6).
    pub fn refuse_escrowed_write(&self, tree: u64, key: &[u8]) -> Result<()> {
        let Some(state) = self.escrow.get() else {
            return Ok(());
        };
        if state.active_rows.load(Ordering::Acquire) == 0 {
            return Ok(());
        }
        if state
            .keys
            .read()
            .get(&tree)
            .is_some_and(|escrowed| escrowed.rows.contains_key(key))
        {
            return Err(LimboError::InvalidArgument(format!(
                "versioned storage: a row of tree {tree} with escrow columns takes no general write"
            )));
        }
        Ok(())
    }

    /// Looks up the [`EscrowSlotId`] registered for column `col_idx` of `(tree, key)` with zero
    /// heap allocations.
    #[must_use]
    pub fn escrow_column_for(&self, tree: u64, key: &[u8], col_idx: u16) -> Option<EscrowSlotId> {
        let state = self.escrow.get()?;
        if state.active_rows.load(Ordering::Acquire) == 0 {
            return None;
        }
        let by_tree = state.keys.read();
        by_tree
            .get(&tree)
            .and_then(|escrowed| escrowed.rows.get(key))
            .and_then(|active| column_slot(&active.columns, col_idx))
    }

    /// Like [`Versioned::escrow_add`], returning [`EscrowAddOutcome::NotRegistered`] instead of
    /// [`LimboError::InvalidArgument`] when `(tree, key, col_idx)` is not currently registered
    /// (for instance after a concurrent quiesce between registration check and add). Other
    /// invalid-argument errors (escrow disabled, or a transaction holding escrow reservations of
    /// another store) still return `Err(LimboError::InvalidArgument(_))`.
    pub fn try_escrow_add(
        &self,
        txn: &mut Txn,
        tree: u64,
        key: &[u8],
        col_idx: u16,
        delta: EscrowDelta,
    ) -> Result<EscrowAddOutcome> {
        txn.check_budget(&self.clock.budget)?;
        let state = self.escrow.get().ok_or_else(escrow_not_enabled)?;
        let op_len = redo::escrow_add_encoded_len(key.len())?;
        let needs_state = match txn.escrow_state.as_ref() {
            Some(held) if Arc::ptr_eq(held, state) => false,
            Some(_) if txn.holds_escrow() => {
                return Err(LimboError::InvalidArgument(
                    "versioned storage: a transaction's escrow reservations are of another store"
                        .into(),
                ));
            }
            _ => true,
        };
        let budget = self.clock.budget.credit_budget();
        // Hold `state.keys.read()` across `slot.reserve_held` so a concurrent `quiesce_escrow_*`
        // (which takes `state.keys.write()`) either sees `holds_reservations() == true` or marks
        // `quiescing = true` before this lookup — zero reservation/quiesce race.
        let (slot_id, slot, held, prev_cap) = {
            let by_tree = state.keys.read();
            let Some(active) = by_tree
                .get(&tree)
                .and_then(|escrowed| escrowed.rows.get(key))
            else {
                return Ok(EscrowAddOutcome::NotRegistered);
            };
            if active.quiescing {
                return Err(LimboError::WriteWriteConflict);
            }
            let Some(slot_id) = column_slot(&active.columns, col_idx) else {
                return Ok(EscrowAddOutcome::NotRegistered);
            };
            let slot = state.table.slot(slot_id)?;
            let (held, prev_cap) = slot.reserve_held(delta, budget, &state.history_bytes)?;
            (slot_id, slot, held, prev_cap)
        };
        let escrow_cap = match txn.reserve_escrow_entry() {
            Ok(cap) => cap,
            Err(e) => {
                slot.rollback_reserve_held(held, prev_cap, budget, &state.history_bytes)?;
                return Err(e);
            }
        };
        let logged = {
            let mut payer = CreditPayer {
                lease: &mut txn.credit_lease,
                budget,
            };
            txn.redo
                .prepare_grow(op_len, &mut payer, &mut txn.charged)
                .and_then(|_| {
                    txn.redo
                        .push_escrow_add_unchecked_cap(tree, key, col_idx, held)
                })
        };
        if let Err(e) = logged {
            slot.rollback_reserve_held(held, prev_cap, budget, &state.history_bytes)?;
            if txn.escrow.capacity() > escrow_cap {
                txn.escrow.shrink_to_fit();
                txn.settle_escrow_capacity()?;
            }
            return Err(e);
        }
        if needs_state {
            txn.escrow_state = Some(Arc::clone(state));
        }
        txn.escrow.push(EscrowEntry {
            slot: slot_id,
            delta: held,
        });
        txn.mutation_seq = txn.mutation_seq.wrapping_add(1);
        Ok(EscrowAddOutcome::Applied)
    }

    /// Reserves `delta` (with its bounds, [`EscrowSlot::reserve`]) on the registered escrow
    /// column `col_idx` of row `(tree, key)` for `txn`, taking no row lock. Refused with the
    /// slot's typed refusal (a bound's [`LimboError::Constraint`], the column type's
    /// [`LimboError::IntegerOverflow`]), with [`LimboError::WriteWriteConflict`] while the row is
    /// being quiesced, with [`LimboError::InvalidArgument`] for a column not registered, and with
    /// [`LimboError::MemoryBudget`] when the budget cannot hold the history entry its commit
    /// keeps; a refusal leaves `txn` as it was. The reservation commits at `txn`'s commit
    /// timestamp, under the clock's publish lock, logged as one [`Op::EscrowAdd`]; `txn`'s abort,
    /// a rollback to a [`Savepoint`] taken before it, or its drop gives its headroom back.
    pub fn escrow_add(
        &self,
        txn: &mut Txn,
        tree: u64,
        key: &[u8],
        col_idx: u16,
        delta: EscrowDelta,
    ) -> Result<()> {
        match self.try_escrow_add(txn, tree, key, col_idx, delta)? {
            EscrowAddOutcome::Applied => Ok(()),
            EscrowAddOutcome::NotRegistered => Err(not_escrowed(tree, col_idx)),
        }
    }

    /// Like [`Versioned::escrow_value`], returning `Ok(None)` instead of
    /// [`LimboError::InvalidArgument`] when `(tree, key, col_idx)` has neither an active slot nor
    /// a quiesced history entry covering `txn`'s snapshot.
    pub fn try_escrow_value(
        &self,
        txn: &mut Txn,
        tree: u64,
        key: &[u8],
        col_idx: u16,
    ) -> Result<Option<i64>> {
        txn.check_budget(&self.clock.budget)?;
        let state = self.escrow.get().ok_or_else(escrow_not_enabled)?;
        let snap = txn.snapshot();
        self.with_tree_at(tree, &snap, |_| Ok(()))?;
        let slot_id = {
            let by_tree = state.keys.read();
            let Some(escrowed) = by_tree.get(&tree) else {
                return Ok(None);
            };
            let quiesced_match = || {
                escrowed.quiesced.get(key).and_then(|cols| {
                    cols.iter().find_map(|q| {
                        if q.col_idx == col_idx
                            && snap.start >= q.reg_at
                            && snap.start < q.quiesced_at
                        {
                            Some(q.slot_id)
                        } else {
                            None
                        }
                    })
                })
            };
            if let Some(active) = escrowed.rows.get(key) {
                if let Some(col) = column_entry(&active.columns, col_idx) {
                    if snap.start >= col.reg_at {
                        col.slot_id
                    } else if let Some(q_slot) = quiesced_match() {
                        q_slot
                    } else {
                        col.slot_id
                    }
                } else if let Some(q_slot) = quiesced_match() {
                    q_slot
                } else {
                    return Ok(None);
                }
            } else if let Some(q_slot) = quiesced_match() {
                q_slot
            } else {
                return Ok(None);
            }
        };
        let slot = state.table.slot(slot_id)?;
        self.keep_point(txn, tree, key)?;
        let mut value = i128::from(slot.value_at(snap.start)?);
        if txn
            .escrow_state
            .as_ref()
            .is_some_and(|held| Arc::ptr_eq(held, state))
        {
            for entry in txn.escrow.iter().filter(|entry| entry.slot == slot_id) {
                value = value
                    .checked_add(i128::from(entry.delta))
                    .ok_or(LimboError::IntegerOverflow)?;
            }
        }
        slot.in_domain(value).map(Some)
    }

    /// The value `txn` reads in escrow column `col_idx` of row `(tree, key)`: the committed value
    /// its snapshot holds ([`EscrowSlot::value_at`]; REPEATABLE READ and SERIALIZABLE keep the
    /// snapshot they began with, a READ COMMITTED statement's is renewed to the newest commit),
    /// plus every delta `txn` itself holds on the column. The read is kept as a point read of the
    /// row ([`Versioned::keep_point`]) under every validation but snapshot isolation, so a
    /// concurrent delta's commit conflicts with `txn` as a concurrent put of the row would.
    /// The sum is taken exactly and refused with [`LimboError::IntegerOverflow`] only when it
    /// falls outside the column's [`IntDomain`]; a transaction of another store is refused with
    /// [`LimboError::InvalidArgument`]. A dropped tree's column is read by a snapshot begun
    /// before the drop and refused (`no tree`) to one begun at or past it, as the tree is
    /// ([`Versioned::with_tree_at`]).
    pub fn escrow_value(&self, txn: &mut Txn, tree: u64, key: &[u8], col_idx: u16) -> Result<i64> {
        self.try_escrow_value(txn, tree, key, col_idx)?
            .ok_or_else(|| not_escrowed(tree, col_idx))
    }

    /// Checks, under the publish lock and before `txn` is logged, that every escrow reservation
    /// it holds commits after `last` ([`EscrowSlot::check_commit_held`]), so its settlement
    /// ([`Versioned::commit_escrow`]) cannot be refused once the commit is published. Sorts
    /// `txn.escrow` by slot, which no later step depends on the order of.
    fn check_escrow_commit(&self, txn: &mut Txn, last: Ts) -> Result<()> {
        let Some(state) = txn.escrow_state.as_ref() else {
            return Ok(());
        };
        txn.escrow.sort_unstable_by_key(|entry| entry.slot);
        for run in txn.escrow.chunk_by(|a, b| a.slot == b.slot) {
            if let Some(first) = run.first() {
                state
                    .table
                    .slot(first.slot)?
                    .check_commit_held(run.len(), last)?;
            }
        }
        Ok(())
    }

    /// Commits every escrow reservation `txn` holds at its commit timestamp `ts`, under the
    /// publish lock and before `ts` is visible; every slot's history capacity was pre-charged
    /// during [`Versioned::escrow_add`]. Every reservation is settled before the first refusal,
    /// a broken slot invariant, is returned.
    fn commit_escrow(&self, txn: &mut Txn, ts: Ts) -> Result<()> {
        let Some(state) = txn.escrow_state.as_ref() else {
            return Ok(());
        };
        let mut first = Ok(());
        for entry in txn.escrow.drain(..) {
            let committed = state
                .table
                .slot(entry.slot)
                .and_then(|slot| slot.commit_held(entry.delta, ts));
            if let Err(e) = committed {
                if first.is_ok() {
                    first = Err(e);
                }
            }
        }
        txn.escrow.shrink_to_fit();
        let settled = txn.settle_escrow_capacity();
        first.and(settled)
    }

    /// Forgets the committed escrow deltas at or before `lwm`, the oldest open snapshot,
    /// contracting each slot's history buffer and reclaiming quiesced entries whose `quiesced_at
    /// <= lwm`, refunding freed bytes to the budget.
    fn forget_escrow_history(&self, lwm: Ts) -> Result<()> {
        let Some(state) = self.escrow.get() else {
            return Ok(());
        };
        let budget = self.clock.budget.credit_budget();
        for slot in state.table.claimed_slots() {
            let _ = slot.forget_through(lwm, budget, &state.history_bytes)?;
        }
        if state.quiesced_rows.load(Ordering::Acquire) > 0 {
            let mut by_tree = state.keys.write();
            let mut freed = 0u64;
            let mut removed_rows = 0usize;
            for escrowed in by_tree.values_mut() {
                if escrowed.dropped_at.is_some() || escrowed.quiesced.is_empty() {
                    continue;
                }
                let mut empty_keys: SmallVec<[Vec<u8>; 4]> = SmallVec::new();
                for (key, cols) in &mut escrowed.quiesced {
                    let before_cap = cols.capacity();
                    cols.retain(|q| q.quiesced_at > lwm);
                    if cols.is_empty() {
                        freed = freed
                            .checked_add(quiesced_row_bytes(key.len(), before_cap)?)
                            .ok_or(LimboError::IntegerOverflow)?;
                        empty_keys.push(key.clone());
                    } else if cols.len().saturating_mul(4) <= cols.capacity() {
                        cols.shrink_to_fit();
                        let before_b = quiesced_row_bytes(key.len(), before_cap)?;
                        let after_b = quiesced_row_bytes(key.len(), cols.capacity())?;
                        freed = freed
                            .checked_add(before_b.saturating_sub(after_b))
                            .ok_or(LimboError::IntegerOverflow)?;
                    }
                }
                for key in empty_keys {
                    if escrowed.quiesced.remove(&key).is_some() {
                        removed_rows = removed_rows.saturating_add(1);
                    }
                }
            }
            by_tree.retain(|_, escrowed| {
                escrowed.dropped_at.is_some()
                    || !escrowed.rows.is_empty()
                    || !escrowed.quiesced.is_empty()
            });
            if removed_rows > 0 {
                state
                    .quiesced_rows
                    .fetch_sub(removed_rows, Ordering::AcqRel);
            }
            drop(by_tree);
            if freed > 0 {
                state.charged_bytes.fetch_sub(freed, Ordering::AcqRel);
                budget.give(freed);
            }
        }
        Ok(())
    }

    /// The bytes its [`Budget`] holds now: versions, transactions' records and kept commits.
    pub fn budget_held(&self) -> u64 {
        self.clock.budget.held()
    }

    /// The heads' shards of every tree not dropped: what a collection visits besides its rows.
    pub fn head_shards(&self) -> usize {
        self.live().len().saturating_mul(head_shard_count())
    }

    /// Rows with versions kept beside the pages (in version heads or graveyard), in every tree.
    pub fn versioned_rows(&self) -> usize {
        self.live()
            .iter()
            .map(|t| {
                let Some(gy) = t.graveyard.get() else {
                    if !t.has_any_heads() {
                        return 0;
                    }
                    return t.heads.iter().map(|s| s.len.load(Ordering::Acquire)).sum();
                };
                let guards: Vec<_> = t.heads.iter().map(|s| s.read()).collect();
                let head_count: usize = guards.iter().map(|g| g.len()).sum();
                let gy_only = gy.count_keys_not_in(|key| {
                    guards
                        .get(shard_of_len(key, t.heads.len()))
                        .is_some_and(|g| g.contains_key(key))
                });
                head_count.saturating_add(gy_only)
            })
            .sum()
    }
}

impl Drop for Versioned {
    fn drop(&mut self) {
        // Free kept `Committed` buffers and the store's `EscrowState` handle FIRST, then release
        // their charges, and clear every tree slot in `TreeTable` before `Budget::drop` runs so
        // retained `Arc<VTree>` / `Txn` handles keep only their own live bytes charged to `Source`.
        drop(self.escrow.take());
        let recent = std::mem::take(&mut *self.recent.write());
        let total_recent: u64 = recent
            .iter()
            .fold(0u64, |acc, c| acc.saturating_add(c.charge_bytes));
        drop(recent);
        if total_recent > 0 {
            self.clock.budget.credit_budget().give(total_recent);
        }
        let slots = self.tree_slots.load(Ordering::Acquire);
        if let Ok(guard) = self.clock.op_workers.enter_reclaim_epoch() {
            for i in 0..slots {
                let slot_id = u64::try_from(i).unwrap_or(0).saturating_add(1);
                if let Some(entry) = self.trees.get(slot_id, &guard) {
                    entry.clear();
                }
            }
        }
        let _ = self
            .trees
            .reclaim_retired_with(u64::MAX, |_, entry| entry.clear());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::{Arc, Weak};

    fn db() -> Versioned {
        Versioned::new(20_000, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b))).unwrap()
    }

    /// The rowid key [`read_across_an_inline_writers_retirement`] inserts.
    const RETIRED_KEY: [u8; 8] = 7u64.to_be_bytes();

    /// Inserts [`RETIRED_KEY`] fresh into a rowid (byte-order) tree, as an `INLINE_WRITER` cell,
    /// in a transaction left open, then runs `read` at a snapshot taken before that transaction
    /// commits. `read` is paused once it holds the cell's writer word and before the clock pins
    /// the reclaim epoch to resolve it, while another thread commits the insert (stamping the
    /// cell), ends the rest of its status slab and reclaims the slab. Returns what `read` returned,
    /// whether the pause happened with the writer's status retired by its end, and the database.
    fn read_across_an_inline_writers_retirement<R>(
        read: impl FnOnce(&Versioned, &VTree, &mut Descender, &Snapshot) -> Result<R>,
    ) -> (Result<R>, bool, Versioned) {
        let v = db().with_validation(Validation::Snapshot);
        v.mark_tree_byte_order(0);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut w = v.clock.begin().unwrap();
        let raw = w.id ^ TX;
        let inserted = t
            .put_sorted_fresh_batch(
                &v.pool,
                &mut d,
                &v.clock,
                &mut w,
                &[(&RETIRED_KEY[..], &b"v"[..])],
            )
            .unwrap();
        assert!(matches!(inserted, BatchInsertOutcome::AllInserted));
        let word = t
            .tree
            .read_cell(&v.pool, &mut d, &RETIRED_KEY, |cell, _| {
                Ok(Some((cell.and_then(|c| c.inline_writer), false)))
            })
            .unwrap();
        assert_eq!(
            word,
            Some(w.id),
            "a fresh insert keeps its writer's id inline"
        );
        let before = w.snapshot().committed_only();
        let (paused_tx, paused_rx) = std::sync::mpsc::channel::<()>();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        BEFORE_RESOLVE_PIN.with(|h| {
            *h.borrow_mut() = Some(Box::new(move || {
                paused_tx.send(()).unwrap();
                go_rx.recv().unwrap();
            }));
        });
        let (got, retired) = std::thread::scope(|s| {
            let shared = &v;
            let retire = s.spawn(move || {
                let v = shared;
                // Disconnected when `read` resolved no inline writer's word.
                paused_rx.recv().ok().map(|()| {
                    let mut d = Descender::new();
                    v.commit(w, &mut d).unwrap();
                    for _ in 1..STATUS_SLAB_LEN {
                        let filler = v.clock.begin().unwrap();
                        v.abort(filler, &mut d).unwrap();
                    }
                    v.clock.try_reclaim_status_slabs();
                    let retired = v.clock.statuses.resolve(raw) == TxnStatus::Unknown;
                    go_tx.send(()).unwrap();
                    retired
                })
            });
            let got = read(&v, &t, &mut d, &before);
            BEFORE_RESOLVE_PIN.with(|h| h.borrow_mut().take());
            (got, retire.join().unwrap())
        });
        (got, retired == Some(true), v)
    }

    /// AC-NS.2.1, CLAUDE.md §3 (swarm-n0-100m-10m LOSS #2): each lock-free point read (`get`,
    /// `read_value_fast`, `get_into_checked` with and without the unsealed check) reads an
    /// `INLINE_WRITER` cell's word under the leaf's seqlock, and before it resolves the word the
    /// writer commits, the cell is stamped and the writer's status slab is retired and reclaimed.
    /// Expect: the read retries under the leaf's latch and answers as its snapshot sees the row
    /// (absent; committed past it for the unsealed check), never an unknown-writer error; and a
    /// snapshot taken after the commit sees the row.
    #[test]
    fn n0_an_optimistic_read_whose_inline_writer_retires_before_it_resolves_retries_latched() {
        let (got, retired, _) = read_across_an_inline_writers_retirement(|v, t, d, snap| {
            t.get(&v.pool, d, &v.clock, snap, &RETIRED_KEY)
        });
        assert!(retired, "get: paused with the writer's status retired");
        assert_eq!(
            got.unwrap(),
            None,
            "get: the insert committed past the snapshot"
        );

        let (got, retired, _) = read_across_an_inline_writers_retirement(|v, t, d, snap| {
            let mut scratch = Vec::new();
            let ctx = FastReadCtx {
                pool: &v.pool,
                descender: d,
                clock: &v.clock,
                snap,
                scratch: &mut scratch,
            };
            t.read_value_fast(ctx, &RETIRED_KEY, |row| Ok(row.to_vec()))
        });
        assert!(
            retired,
            "read_value_fast: paused with the writer's status retired"
        );
        assert_eq!(
            got.unwrap(),
            None,
            "read_value_fast: committed past the snapshot"
        );

        for check_unsealed in [false, true] {
            let (got, retired, v) = read_across_an_inline_writers_retirement(|v, t, d, snap| {
                let ctx = GetIntoCtx {
                    pool: &v.pool,
                    clock: &v.clock,
                    snap,
                    check_unsealed,
                };
                t.get_into_checked(ctx, d, &RETIRED_KEY, &mut Vec::new())
            });
            assert!(
                retired,
                "get_into_checked: paused with the writer's status retired"
            );
            let want = if check_unsealed {
                GetIntoState::NewerCommitted
            } else {
                GetIntoState::Absent
            };
            assert_eq!(got.unwrap(), want, "get_into_checked({check_unsealed})");

            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let after = v.clock.begin().unwrap();
            assert_eq!(
                t.get(&v.pool, &mut d, &v.clock, &after.snapshot(), &RETIRED_KEY)
                    .unwrap(),
                Some(b"v".to_vec()),
                "a snapshot after the commit sees the row"
            );
            v.abort(after, &mut d).unwrap();
        }
    }

    /// AC-NS.2.1, CLAUDE.md §2 (from rev2-v2-agy `take-inline-prune-budget-leak`): a head shard
    /// full of ripe committed heads, a budget nearly spent, and a put of a large new key into that
    /// shard: its inline prune frees the ripe heads' credit, then the rest of the new head's
    /// credit is refused. Expect: the put refused with `MemoryBudget`, and once every
    /// transaction has ended and versions are collected, the budget holds what it held at the
    /// start (no credit kept for the head never made).
    #[test]
    fn a_refused_put_after_an_inline_prune_keeps_no_credit() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        let v = Versioned::new(64, 2, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Snapshot)
            .with_budget(16 * 1024);
        let tree0 = v.tree(0).unwrap();
        let tree1 = v.tree(1).unwrap();
        let mut d = Descender::new();
        let baseline = v.budget_held();
        let warm = {
            let mut t = v
                .clock
                .begin_with_scratch(TxnScratch::new(v.clock.budget()))
                .unwrap();
            tree1
                .put(&v.pool, &mut d, &v.clock, &mut t, &[b'w'; 800], b"v")
                .unwrap();
            v.abort_returning_scratch(t, &mut d).unwrap().unwrap()
        };
        for last in 0u8..3 {
            let mut t = v.clock.begin().unwrap();
            tree0
                .put(&v.pool, &mut d, &v.clock, &mut t, &[0, last], b"v")
                .unwrap();
            v.commit(t, &mut d).unwrap();
        }
        let shards = 4096;
        let bucket = shard_of_len(&[0, 0], shards);
        let mut big = vec![b'X'; 800];
        let nonce = (0u64..1_000_000)
            .find(|n| {
                big[..8].copy_from_slice(&n.to_be_bytes());
                shard_of_len(&big, shards) == bucket
            })
            .expect("an 800-byte key in the ripe heads' shard");
        big[..8].copy_from_slice(&nonce.to_be_bytes());
        let mut filler = v.clock.begin().unwrap();
        for f in 0..500u64 {
            let mut fk = vec![b'f'; 64];
            fk[..8].copy_from_slice(&f.to_be_bytes());
            if tree1
                .put(&v.pool, &mut d, &v.clock, &mut filler, &fk, b"v")
                .is_err()
            {
                break;
            }
        }
        let mut probe = v.clock.begin_with_scratch(warm).unwrap();
        let refused = tree0.put(&v.pool, &mut d, &v.clock, &mut probe, &big, b"v");
        assert!(
            matches!(refused, Err(LimboError::MemoryBudget(_))),
            "{refused:?}"
        );
        v.abort(probe, &mut d).unwrap();
        v.abort(filler, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
        assert_eq!(
            v.budget_held(),
            baseline,
            "credit kept after every transaction ended"
        );
    }

    /// S1.5.4 (v1-gemini P1 #5b): buffer a header with OID 100, take a savepoint, buffer one with
    /// OID 200, roll back to the savepoint and commit. Expect the logged `Op::Header` to carry
    /// OID 200, the transaction's high water, never the rolled-back-to 100.
    #[test]
    fn a_header_flushed_after_a_savepoint_rollback_keeps_the_oid_high_water() {
        let v = db();
        let mut d = Descender::new();
        let header = |pg_next_oid| HeaderMetadata {
            schema_cookie: 1,
            user_version: 0,
            application_id: 0,
            pg_next_oid,
        };
        let mut txn = v.clock.begin().unwrap();
        txn.set_header(header(100)).unwrap();
        let sp = txn.savepoint();
        txn.set_header(header(200)).unwrap();
        v.rollback_to(&mut txn, sp, &mut d).unwrap();
        let mut logged = Vec::new();
        v.commit_logged(
            txn,
            &mut d,
            |_| Ok(()),
            |_, redo, ()| {
                for op in OpIter::new(redo.as_bytes()) {
                    if let OpRef::Header(meta) = op? {
                        logged.push(meta.pg_next_oid);
                    }
                }
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(logged, vec![200]);
    }

    /// S1.1.4 (w2-seams P1 #1): a transaction changes a row and commits while, from inside its
    /// redo append (under the publish lock), every free operation slot is taken until one is
    /// refused `Busy`. Expect the commit to succeed with its row stamped, a later snapshot to read
    /// it, and the next writer of the row to change it and commit: stamping after the publish
    /// needs no slot beyond the one the commit held from before it.
    #[test]
    fn a_commit_stamps_its_rows_while_every_operation_slot_is_taken() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut w = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"k", b"1")
            .unwrap();
        let mut held = Vec::new();
        let mut saturated = false;
        let ts = v
            .commit_logged(
                w,
                &mut d,
                |_| Ok(()),
                |_, _, ()| {
                    for _ in 0..=usize::from(VersionHandle::MAX_WORKERS) {
                        match v.clock.op_workers.enter_reclaim_epoch() {
                            Ok(guard) => held.push(guard),
                            Err(LimboError::Busy) => {
                                saturated = true;
                                break;
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert!(saturated, "the operation slots were never all taken");
        drop(held);
        let stamped = t
            .heads(b"k")
            .unwrap()
            .read()
            .get(b"k".as_slice())
            .map(|head| head.writer_id());
        assert_eq!(stamped, Some(ts));
        let later = v.clock.snapshot().unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &later, b"k").unwrap(),
            Some(b"1".to_vec())
        );
        let mut next = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut next, b"k", b"2")
            .unwrap();
        v.commit(next, &mut d).unwrap();
    }

    /// S1.1.4 (w3-seams P1 + P3 #2a): with `MAX_WORKERS - 1` operation slots already held before
    /// `commit_logged`, a validating writer with point + range reads and a concurrent prior commit
    /// commits cleanly across Precision, SSI, and OCC without self-starving with `Busy`.
    #[test]
    fn w3_seams_commit_with_reads_does_not_self_starve_at_max_workers_minus_one() {
        let limit = usize::from(VersionHandle::MAX_WORKERS) - 1;
        for validation in [Validation::Precision, Validation::Ssi, Validation::Occ] {
            let v = db().with_validation(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut seed = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut seed, b"k1", b"seed1")
                .unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut seed, b"k2", b"seed2")
                .unwrap();
            v.commit(seed, &mut d).unwrap();

            let mut w = v.clock.begin().unwrap();
            assert_eq!(
                t.read(&v.pool, &mut d, &v.clock, &mut w, b"k1").unwrap(),
                Some(b"seed1".to_vec())
            );
            let _ = t
                .read_range(&v.pool, &mut d, &v.clock, &mut w, Some(b"k1"), 2)
                .unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut w, b"k2", b"updated")
                .unwrap();

            // Prior non-conflicting commit after `w.start` forces `since()` validation to run.
            let mut other = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut other, b"k9", b"other")
                .unwrap();
            v.commit(other, &mut d).unwrap();

            let mut held = Vec::with_capacity(limit);
            for _ in 0..limit {
                held.push(v.clock.op_workers.enter_reclaim_epoch().unwrap());
            }

            let ts = v
                .commit_logged(w, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
                .unwrap_or_else(|e| {
                    panic!("validation {validation:?} self-starved at MAX_WORKERS - 1 slots: {e:?}")
                });
            drop(held);

            let stamped = t
                .heads(b"k2")
                .unwrap()
                .read()
                .get(b"k2".as_slice())
                .map(|head| head.writer_id());
            assert_eq!(stamped, Some(ts));
            let snap = v.clock.snapshot().unwrap();
            assert_eq!(
                t.get(&v.pool, &mut d, &v.clock, &snap, b"k2").unwrap(),
                Some(b"updated".to_vec())
            );
            v.clock.close(snap.start);

            // Also verify `put_buffered` flush + validation under `MAX_WORKERS - 1` slots.
            let mut wb = v.clock.begin().unwrap();
            assert_eq!(
                t.read(&v.pool, &mut d, &v.clock, &mut wb, b"k1").unwrap(),
                Some(b"seed1".to_vec())
            );
            wb.put_buffered(0, b"k2", b"buffered_updated").unwrap();
            let mut other2 = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut other2, b"k8", b"other2")
                .unwrap();
            v.commit(other2, &mut d).unwrap();

            let mut held_b = Vec::with_capacity(limit);
            for _ in 0..limit {
                held_b.push(v.clock.op_workers.enter_reclaim_epoch().unwrap());
            }
            let ts_b = v
                .commit_logged(wb, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
                .unwrap_or_else(|e| {
                    panic!(
                        "buffered validation {validation:?} self-starved at MAX_WORKERS - 1 slots: {e:?}"
                    )
                });
            drop(held_b);
            let snap_b = v.clock.snapshot().unwrap();
            assert_eq!(
                t.get(&v.pool, &mut d, &v.clock, &snap_b, b"k2").unwrap(),
                Some(b"buffered_updated".to_vec())
            );
            v.clock.close(snap_b.start);
            assert!(ts_b > ts);
        }
    }

    /// S1.1.4 (w3-seams P1 + P3 #2b): saturating all `MAX_WORKERS` operation slots before `commit`
    /// (or `abort`) on a writer with a changed row never leaves unrestored rows poisoned with
    /// `STATUS_ABORTED` and never leaks `Clock::writing`.
    #[test]
    fn w3_seams_full_op_workers_saturation_restores_rows_without_poisoning_or_leaking_writing() {
        let max = usize::from(VersionHandle::MAX_WORKERS);
        for validation in [Validation::Precision, Validation::Ssi, Validation::Occ] {
            let v = db().with_validation(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut seed = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut seed, b"k", b"v0")
                .unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut seed, b"r", b"r0")
                .unwrap();
            v.commit(seed, &mut d).unwrap();

            let mut w = v.clock.begin().unwrap();
            let _ = t.read(&v.pool, &mut d, &v.clock, &mut w, b"r").unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut w, b"k", b"v1")
                .unwrap();

            // Prior non-conflicting commit so Precision/SSI/OCC all enter validation.
            let mut other = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut other, b"z", b"z0")
                .unwrap();
            v.commit(other, &mut d).unwrap();

            let mut held = Vec::with_capacity(max);
            for _ in 0..max {
                held.push(v.clock.op_workers.enter_reclaim_epoch().unwrap());
            }
            assert!(matches!(
                v.clock.op_workers.enter_reclaim_epoch(),
                Err(LimboError::Busy)
            ));

            let res = v.commit(w, &mut d);
            assert!(
                matches!(res, Err(LimboError::Busy)),
                "validation {validation:?} with all slots held should refuse Busy, got {res:?}"
            );
            drop(held);

            assert!(
                matches!(
                    v.clock.when_unwritten(0, std::thread::current().id()),
                    Ok(None)
                ),
                "Clock::writing leaked after Busy commit refusal under {validation:?}"
            );
            let snap = v.clock.snapshot().unwrap();
            assert_eq!(
                t.get(&v.pool, &mut d, &v.clock, &snap, b"k").unwrap(),
                Some(b"v0".to_vec()),
                "row must be restored to prior committed value under {validation:?}"
            );
            v.clock.close(snap.start);

            let mut next = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut next, b"k", b"v2")
                .unwrap();
            v.commit(next, &mut d).unwrap();
            let snap2 = v.clock.snapshot().unwrap();
            assert_eq!(
                t.get(&v.pool, &mut d, &v.clock, &snap2, b"k").unwrap(),
                Some(b"v2".to_vec())
            );
            v.clock.close(snap2.start);
        }

        // Direct `abort` under full `MAX_WORKERS` saturation must also restore cleanly.
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut seed = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut seed, b"k", b"base")
            .unwrap();
        v.commit(seed, &mut d).unwrap();

        let mut w = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"k", b"aborted")
            .unwrap();
        let mut held = Vec::with_capacity(max);
        for _ in 0..max {
            held.push(v.clock.op_workers.enter_reclaim_epoch().unwrap());
        }
        v.abort(w, &mut d)
            .expect("abort must restore rows even when all op_workers slots are saturated");
        drop(held);

        assert!(matches!(
            v.clock.when_unwritten(0, std::thread::current().id()),
            Ok(None)
        ));
        let mut next = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut next, b"k", b"clean")
            .unwrap();
        v.commit(next, &mut d).unwrap();
        let snap = v.clock.snapshot().unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &snap, b"k").unwrap(),
            Some(b"clean".to_vec())
        );
        v.clock.close(snap.start);
    }

    /// S1.1.4 (w3-seams P3 #2c + P1 overflow drop): committed status slabs retire and reclaim once
    /// stamping finishes, and dropping an unfinalized overflow transaction cleans up
    /// `overflow_states` without stranding `Writer::Open`.
    #[test]
    fn w3_seams_committed_status_slab_reclaims_and_overflow_drop_cleans_up() {
        let v = db().with_validation(Validation::Snapshot);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();

        // Fill and commit every entry of slab 0 (ids 0..STATUS_SLAB_LEN).
        for i in 0..STATUS_SLAB_LEN {
            let mut w = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut w, b"k", &i.to_le_bytes())
                .unwrap();
            v.commit(w, &mut d).unwrap();
        }
        // Trigger reclamation; slab 0 must retire and reclaim completely after stamping.
        v.clock.try_reclaim_status_slabs();
        assert_eq!(
            v.clock.statuses.resolve(0),
            TxnStatus::Unknown,
            "committed slab 0 must reclaim after post-publish stamping releases it"
        );
        assert_eq!(v.clock.statuses.retired_slabs(), 0);
        assert_eq!(v.clock.statuses.active_slabs(), 0);

        // Pin one open txn in each of the ring's slabs to force an overflow txn.
        let max_slabs = status_max_slabs();
        let mut pins = Vec::with_capacity(max_slabs);
        for _ in 0..max_slabs {
            let pin = v.clock.begin().unwrap();
            pins.push(pin);
            for _ in 1..STATUS_SLAB_LEN {
                let filler = v.clock.begin().unwrap();
                v.abort(filler, &mut d).unwrap();
            }
        }
        let ov = v.clock.begin().unwrap();
        let ov_id = ov.id;
        assert!(v.clock.is_txn_open(ov_id));
        drop(ov);
        assert!(
            !v.clock.is_txn_open(ov_id),
            "dropping an unfinalized overflow transaction must remove it from overflow_states"
        );

        // P4: committing an overflow txn and forgetting with `release_overflow = false` (simulating
        // failed post-publish stamping) must keep its committed ts resolvable even after `Txn::drop`,
        // while `release_overflow = true` removes it cleanly.
        let mut ov_unstamped = v.clock.begin().unwrap();
        let unstamped_id = ov_unstamped.id;
        let committed_ts = v.clock.commit(&ov_unstamped, |_, _| Ok(())).unwrap();
        ov_unstamped.finalized = true;
        let _ = v.clock.forget(&mut ov_unstamped, false, false).unwrap();
        drop(ov_unstamped);
        assert_eq!(
            v.clock.resolve(unstamped_id).unwrap(),
            Writer::Committed(committed_ts),
            "unstamped overflow commit must stay resolvable after Clock::forget(..., false) and Drop"
        );

        let mut ov_stamped = v.clock.begin().unwrap();
        let stamped_id = ov_stamped.id;
        let _ = v.clock.commit(&ov_stamped, |_, _| Ok(())).unwrap();
        ov_stamped.finalized = true;
        let _ = v.clock.forget(&mut ov_stamped, false, true).unwrap();
        drop(ov_stamped);
        assert!(
            v.clock.resolve(stamped_id).is_err(),
            "stamped overflow commit must be removed from overflow_states on Clock::forget(..., true)"
        );

        for pin in pins {
            v.abort(pin, &mut d).unwrap();
        }
    }

    /// Do: a transaction changes a row and adds one while another, begun before, reads; then it
    /// commits. Expect: the earlier reader sees the rows as they were before and after the commit;
    /// a reader begun after sees the changes; the writer sees its own changes before it commits.
    #[test]
    fn a_snapshot_sees_the_commits_before_it_and_its_own_changes() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut setup, b"a", b"1")
            .unwrap();
        v.commit(setup, &mut d).unwrap();

        let reader = v.clock.snapshot().unwrap();
        let mut w = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"a", b"2")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"b", b"9")
            .unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &w.snapshot(), b"a")
                .unwrap(),
            Some(b"2".to_vec())
        );
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader, b"a").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader, b"b").unwrap(),
            None
        );
        v.commit(w, &mut d).unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader, b"a").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader, b"b").unwrap(),
            None
        );
        let later = v.clock.snapshot().unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &later, b"a").unwrap(),
            Some(b"2".to_vec())
        );
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &later, None, 10).unwrap(),
            vec![
                (b"a".to_vec(), b"2".to_vec()),
                (b"b".to_vec(), b"9".to_vec())
            ]
        );
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &reader, None, 10)
                .unwrap(),
            vec![(b"a".to_vec(), b"1".to_vec())]
        );
        v.clock.close(reader.start);
        v.clock.close(later.start);
    }

    #[derive(Default)]
    struct Told(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for Told {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl Told {
        fn times(&self) -> usize {
            self.0.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn told() -> (std::sync::Arc<Told>, Waker) {
        let told = std::sync::Arc::new(Told::default());
        (told.clone(), Waker::from(told))
    }

    /// Do: a waiting transaction changes the row another open transaction changed, for a session that
    /// waits (`Rules`); the holder commits, and then one rolls back. Expect: `RowTaken` naming the
    /// holder while it is open, and none once its commit passed the snapshot; the waiter told once,
    /// by the holder's end, and a wait for an ended holder not registered (T-PG.14.1).
    #[test]
    fn t_pg_14_1_a_waiting_writer_is_told_once_by_the_holders_end() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let waits = Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: false,
        };
        let mut a = v.clock.begin().unwrap();
        let mut b = v.clock.begin().unwrap();
        b.isolate(waits);
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"k", b"a")
            .unwrap();
        let holder = a.id;
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"k", b"b"),
            Err(LimboError::RowTaken(Some(id))) if id == holder
        ));
        let (told_b, waker) = told();
        assert!(v.clock.wait_for(Some(b.id), holder, &waker).unwrap());
        assert!(v.clock.wait_for(Some(b.id), holder, &waker).unwrap());
        assert_eq!(told_b.times(), 0);
        v.commit(a, &mut d).unwrap();
        assert_eq!(told_b.times(), 1);
        assert!(!v.clock.wait_for(Some(b.id), holder, &waker).unwrap());
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"k", b"b"),
            Err(LimboError::RowTaken(None))
        ));
        v.clock.renew(&mut b).unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut b, b"k", b"b")
            .unwrap();
        let mut c = v.clock.begin().unwrap();
        c.isolate(waits);
        assert!(matches!(
            t.remove(&v.pool, &mut d, &v.clock, &mut c, b"k"),
            Err(LimboError::RowTaken(Some(id))) if id == b.id
        ));
        let (told_c, waker) = told();
        assert!(v.clock.wait_for(Some(c.id), b.id, &waker).unwrap());
        v.abort(b, &mut d).unwrap();
        assert_eq!(told_c.times(), 1);
        t.remove(&v.pool, &mut d, &v.clock, &mut c, b"k").unwrap();
        v.commit(c, &mut d).unwrap();
        assert_eq!(told_b.times(), 1);
    }

    /// Do: waits of `a` for `b`, of `b` for `c` and of `d` for `a`, then one of `c` for `a`, and last `c`'s given
    /// up. Expect: no ring until `c`'s wait closes one, then the same ring found from each of its three,
    /// the asker first, and from `d`, which waits for it, none; none once `c` waits no more, and `a` told by
    /// `b`'s end alone (T-PG.15.2).
    #[test]
    fn t_pg_15_2_a_ring_of_waits_is_found_from_each_of_its_own() {
        let v = db();
        let mut descender = Descender::new();
        let [a, b, c, d] = std::array::from_fn(|_| v.clock.begin().unwrap());
        let (told_a, waker_a) = told();
        let (_, waker) = told();
        assert!(v.clock.wait_for(Some(a.id), b.id, &waker_a).unwrap());
        assert!(v.clock.wait_for(Some(b.id), c.id, &waker).unwrap());
        assert!(v.clock.wait_for(Some(d.id), a.id, &waker).unwrap());
        for id in [a.id, b.id, c.id, d.id] {
            assert!(v.clock.deadlock(id).is_empty());
        }
        assert!(v.clock.wait_for(Some(c.id), a.id, &waker).unwrap());
        let ring = [(a.id, b.id), (b.id, c.id), (c.id, a.id)];
        for at in 0..3 {
            let mut from = ring;
            from.rotate_left(at);
            assert_eq!(v.clock.deadlock(from[0].0), from);
        }
        assert!(v.clock.deadlock(d.id).is_empty());
        v.clock.stop_waiting(c.id);
        assert!(v.clock.deadlock(a.id).is_empty());
        v.abort(b, &mut descender).unwrap();
        assert_eq!(told_a.times(), 1);
        for txn in [a, c, d] {
            v.abort(txn, &mut descender).unwrap();
        }
        assert_eq!(v.clock.waiting.load(Ordering::SeqCst), 0);
    }

    /// Commits `k = v0`, deletes it in a later commit, and collects while `holder` (begun before
    /// the delete) holds the delete's tombstone in the graveyard; then a transaction inserts `k`
    /// inline and is dropped without commit or abort, leaving its cell in the leaf.
    fn a_graveyard_delete_under_a_dropped_inline_insert(
        v: &Versioned,
        t: &VTree,
        d: &mut Descender,
        holder: impl FnOnce(&Versioned) -> Txn,
    ) -> Txn {
        let mut first = v.clock.begin().unwrap();
        t.put(&v.pool, d, &v.clock, &mut first, b"k", b"v0")
            .unwrap();
        v.commit(first, d).unwrap();
        let held = holder(v);
        let mut del = v.clock.begin().unwrap();
        assert_eq!(
            t.remove(&v.pool, d, &v.clock, &mut del, b"k").unwrap(),
            Some(b"v0".to_vec())
        );
        v.commit(del, d).unwrap();
        v.collect(d).unwrap();
        let mut dropped = v.clock.begin().unwrap();
        assert!(t
            .put_if_absent(&v.pool, d, &v.clock, &mut dropped, b"k", b"ABORTED")
            .unwrap());
        drop(dropped);
        held
    }

    /// Do: a READ COMMITTED transaction (`Rules::follows`) that saw `k`'s first version locks it
    /// after a later commit deleted it, that delete was moved to the graveyard, and a dropped
    /// transaction left an inline insert of `k` in the leaf. Expect: the row reported gone
    /// (`Locked::Moved { removed: true }`, EPQ's `RowLock::Gone`), and after the locker commits,
    /// `k` still absent: the dropped insert's value is never made a committed row (AC-NS.2.1,
    /// T-PG.15.1).
    #[test]
    fn a_lock_past_a_graveyard_delete_under_a_dropped_inline_insert_reports_it_gone() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut epq = a_graveyard_delete_under_a_dropped_inline_insert(&v, &t, &mut d, |v| {
            let mut epq = v.clock.begin().unwrap();
            epq.isolate(Rules {
                validation: Some(Validation::Snapshot),
                waits: true,
                follows: true,
            });
            epq
        });
        let seen = epq.snapshot().start;
        assert_eq!(
            t.lock(&v.pool, &mut d, &v.clock, &mut epq, b"k", seen)
                .unwrap(),
            Locked::Moved { removed: true }
        );
        v.commit(epq, &mut d).unwrap();
        let reader = v.clock.begin().unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader.snapshot(), b"k")
                .unwrap(),
            None
        );
    }

    /// Do: a transaction begun before `k` was ever inserted removes `k` after a later commit
    /// inserted it, another deleted it (moved since to the graveyard), and a dropped
    /// transaction's inline insert of `k` was left in the leaf. Expect: the first-writer-wins
    /// refusal (`RowTaken(None)` for a waiting transaction), never a quiet no-op (AC-NS.2.1).
    #[test]
    fn a_remove_past_a_graveyard_delete_under_a_dropped_inline_insert_is_refused() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut reader = v.clock.begin().unwrap();
        reader.isolate(Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: false,
        });
        let mut put = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut put, b"k", b"v1")
            .unwrap();
        v.commit(put, &mut d).unwrap();
        let mut del = v.clock.begin().unwrap();
        t.remove(&v.pool, &mut d, &v.clock, &mut del, b"k").unwrap();
        v.commit(del, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        let mut dropped = v.clock.begin().unwrap();
        assert!(t
            .put_if_absent(&v.pool, &mut d, &v.clock, &mut dropped, b"k", b"ABORTED")
            .unwrap());
        drop(dropped);
        let res = t.remove(&v.pool, &mut d, &v.clock, &mut reader, b"k");
        assert!(
            matches!(res, Err(LimboError::RowTaken(None))),
            "a delete committed since the snapshot was not refused: {res:?}"
        );
    }

    /// Do: a reader whose snapshot predates a committed delete of `k` that collection moved to the
    /// graveyard asks for `k` checking for unsealed commits (`seek_rowid_exact`'s probe), first
    /// with no cell for `k`, then with a dropped transaction's inline insert of `k` in the leaf.
    /// Expect: both times told a newer commit exists (`NewerCommitted`), never the deleted row
    /// as found, which an INSERT's key check would take for a conflict (AC-NS.2.1).
    #[test]
    fn a_checked_read_past_a_graveyard_delete_reports_the_newer_commit() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut first = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut first, b"k", b"v0")
            .unwrap();
        v.commit(first, &mut d).unwrap();
        let reader = v.clock.begin().unwrap();
        let mut del = v.clock.begin().unwrap();
        t.remove(&v.pool, &mut d, &v.clock, &mut del, b"k").unwrap();
        v.commit(del, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        let snap = reader.snapshot();
        let checked = |d: &mut Descender| {
            let ctx = GetIntoCtx {
                pool: &v.pool,
                clock: &v.clock,
                snap: &snap,
                check_unsealed: true,
            };
            t.get_into_checked(ctx, d, b"k", &mut Vec::new()).unwrap()
        };
        assert_eq!(checked(&mut d), GetIntoState::NewerCommitted, "no cell");
        let mut dropped = v.clock.begin().unwrap();
        assert!(t
            .put_if_absent(&v.pool, &mut d, &v.clock, &mut dropped, b"k", b"ABORTED")
            .unwrap());
        drop(dropped);
        assert_eq!(
            checked(&mut d),
            GetIntoState::NewerCommitted,
            "a dropped inline insert's cell"
        );
    }

    /// Do: a transaction inserts `k` inline and is dropped without commit or abort, then another
    /// puts `k` and commits; a checkpoint asks for its corrections. Expect: none removes `k` (the
    /// dropped writer's leftover entry names a cell that is no longer its own), so the checkpoint
    /// keeps the committed row (AC-NS.2.1, decision 7).
    #[test]
    fn a_dropped_inline_writers_entry_never_corrects_a_later_committed_row() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut dropped = v.clock.begin().unwrap();
        assert!(t
            .put_if_absent(&v.pool, &mut d, &v.clock, &mut dropped, b"k", b"ABORTED")
            .unwrap());
        drop(dropped);
        let mut good = v.clock.begin().unwrap();
        assert_eq!(
            t.put(&v.pool, &mut d, &v.clock, &mut good, b"k", b"good")
                .unwrap(),
            None
        );
        v.commit(good, &mut d).unwrap();
        let fixes = v.corrections(v.clock.published()).unwrap();
        assert!(
            !fixes
                .iter()
                .any(|op| matches!(op, Op::Remove { key, .. } if key.as_slice() == b"k")),
            "the checkpoint removes the committed row: {fixes:?}"
        );
        let reader = v.clock.begin().unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader.snapshot(), b"k")
                .unwrap(),
            Some(b"good".to_vec())
        );
    }

    /// Do: `b` locks a row (`Rules::follows`) that a commit since its snapshot changed, and leaves it as it
    /// is; locks another and puts a value to it, rolls back to before the put, and commits. Expect: the
    /// lock given the newest version and held against another writer until `b` ends, the rows `b` left
    /// unchanged by its commit (a snapshot before it changes them still), and the rest of `b`'s reads at
    /// its own snapshot (T-PG.15.1).
    #[test]
    fn t_pg_15_1_a_row_locked_at_a_later_version_and_left_is_no_change() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let follows = Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: true,
        };
        let mut first = v.clock.begin().unwrap();
        for key in [b"k", b"l", b"m"] {
            t.put(&v.pool, &mut d, &v.clock, &mut first, key, b"0")
                .unwrap();
        }
        v.commit(first, &mut d).unwrap();
        let mut b = v.clock.begin().unwrap();
        b.isolate(follows);
        let seen = b.snapshot().start;
        let mut a = v.clock.begin().unwrap();
        for key in [b"k", b"l", b"m"] {
            t.put(&v.pool, &mut d, &v.clock, &mut a, key, b"1").unwrap();
        }
        v.commit(a, &mut d).unwrap();
        let locked = |b: &mut Txn, d: &mut Descender, key: &[u8]| {
            t.lock(&v.pool, d, &v.clock, b, key, seen).unwrap()
        };
        assert_eq!(
            locked(&mut b, &mut d, b"k"),
            Locked::Moved { removed: false }
        );
        let read = |snap: &Snapshot, d: &mut Descender, key: &[u8]| {
            t.get(&v.pool, d, &v.clock, snap, key).unwrap()
        };
        // Its own row is its newest version; the rest of its statement reads where it began.
        assert_eq!(read(&b.newest(), &mut d, b"k").unwrap(), b"1");
        assert_eq!(read(&b.snapshot(), &mut d, b"m").unwrap(), b"0");
        let mut other = v.clock.begin().unwrap();
        other.isolate(Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: false,
        });
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut other, b"k", b"2"),
            Err(LimboError::RowTaken(Some(id))) if id == b.id
        ));
        assert_eq!(
            locked(&mut b, &mut d, b"l"),
            Locked::Moved { removed: false }
        );
        let before = b.savepoint();
        t.put(&v.pool, &mut d, &v.clock, &mut b, b"l", b"3")
            .unwrap();
        v.rollback_to(&mut b, before, &mut d).unwrap();
        assert_eq!(read(&b.newest(), &mut d, b"l").unwrap(), b"1");
        v.commit(b, &mut d).unwrap();
        for key in [b"k", b"l"] {
            assert_eq!(read(&other.snapshot(), &mut d, key).unwrap(), b"1");
            t.put(&v.pool, &mut d, &v.clock, &mut other, key, b"2")
                .unwrap();
        }
        v.commit(other, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
    }

    /// Do: under a 16 KiB budget, one transaction takes a savepoint, then 10,000 times locks a
    /// committed row at the version its snapshot sees and rolls back to the savepoint; then it
    /// commits. Expect: each lock `Held`, each rollback leaving the transaction no change and no
    /// lock, the budget holding the same after every round as after the first, and the row
    /// unchanged by the commit: another transaction begun before it changes it (T-PG.15.1).
    #[test]
    fn locks_rolled_back_to_a_savepoint_leave_no_lock_and_no_charge() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        let v = Versioned::new(64, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Snapshot)
            .with_budget(16 * 1024);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut first = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut first, b"k", b"0")
            .unwrap();
        v.commit(first, &mut d).unwrap();
        let mut b = v.clock.begin().unwrap();
        b.isolate(Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: true,
        });
        let mut other = v.clock.begin().unwrap();
        let seen = b.snapshot().start;
        let held_before_sp = v.budget_held();
        let sp = b.savepoint();
        for round in 0..10_000u32 {
            assert_eq!(
                t.lock(&v.pool, &mut d, &v.clock, &mut b, b"k", seen)
                    .unwrap(),
                Locked::Held
            );
            v.rollback_to(&mut b, sp, &mut d).unwrap();
            assert_eq!((b.changed.len(), b.locked.len()), (0, 0), "round {round}");
            assert_eq!(v.budget_held(), held_before_sp, "round {round}");
        }
        v.commit(b, &mut d).unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut other, b"k", b"1")
            .unwrap();
        v.commit(other, &mut d).unwrap();
    }

    /// Commits `txn` keeping its scratch, logging nothing.
    fn commit_keeping_scratch(v: &Versioned, txn: Txn, d: &mut Descender) -> TxnScratch {
        v.commit_logged_returning_scratch(txn, d, |_| Ok(()), |_, _, ()| Ok(()))
            .unwrap()
            .1
            .unwrap()
    }

    /// 1,024 committed rows `[0, 0]..[3, 255]` in `t`, written 64 to a transaction and collected
    /// after each.
    fn lock_burst_rows(v: &Versioned, t: &VTree, d: &mut Descender) -> Vec<[u8; 2]> {
        let rows: Vec<[u8; 2]> = (0u16..1024).map(u16::to_be_bytes).collect();
        for chunk in rows.chunks(64) {
            let mut w = v.clock.begin().unwrap();
            for key in chunk {
                t.put(&v.pool, d, &v.clock, &mut w, key, b"0").unwrap();
            }
            v.commit(w, d).unwrap();
            v.collect(d).unwrap();
        }
        rows
    }

    /// Do: under SSI and a 256 KiB budget with a reader open, a transaction reads the unwritten
    /// row `r`, locks 1,024 committed rows (16,384 B of locks), writes the row `t` and commits,
    /// kept for the reader; then one locks the
    /// 1,024 rows and aborts keeping its scratch, which 10 transactions in turn reuse, each
    /// reading `r` and writing one row. Expect: after a collection, the commit kept for the reader
    /// holds less than the locks' bytes, and every reuse commits (no `MemoryBudget`) with the
    /// budget grown by less than the locks' bytes over all 10 (T-PG.15.1, docs/design/engine.md
    /// §16.4).
    #[test]
    fn ssi_locked_budget_is_never_a_kept_commits_charge() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        let v = Versioned::new(64, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Ssi)
            .with_budget(256 * 1024);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let rows = lock_burst_rows(&v, &t, &mut d);
        let lock_bytes = u64::try_from(rows.len() * size_of::<LockedRow>()).unwrap();
        assert_eq!(lock_bytes, 16_384);
        let r0 = v.clock.begin().unwrap();
        let held_before = v.budget_held();
        let mut t1 = v.clock.begin().unwrap();
        let seen = t1.snapshot().start;
        assert_eq!(
            t.read(&v.pool, &mut d, &v.clock, &mut t1, b"r").unwrap(),
            None
        );
        for key in &rows {
            assert_eq!(
                t.lock(&v.pool, &mut d, &v.clock, &mut t1, key, seen)
                    .unwrap(),
                Locked::Held
            );
        }
        t.put(&v.pool, &mut d, &v.clock, &mut t1, b"t", b"1")
            .unwrap();
        v.commit(t1, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        let kept = v.budget_held().saturating_sub(held_before);
        assert!(kept < lock_bytes, "the kept commit holds {kept} B");

        let mut burst = v
            .clock
            .begin_with_scratch(TxnScratch::new(v.clock.budget()))
            .unwrap();
        let seen = burst.snapshot().start;
        for key in &rows {
            assert_eq!(
                t.lock(&v.pool, &mut d, &v.clock, &mut burst, key, seen)
                    .unwrap(),
                Locked::Held
            );
        }
        let mut scratch = v.abort_returning_scratch(burst, &mut d).unwrap().unwrap();
        v.collect(&mut d).unwrap();
        let held_after_abort = v.budget_held();
        for i in 0u8..10 {
            let mut w = v.clock.begin_with_scratch(scratch).unwrap();
            assert_eq!(
                t.read(&v.pool, &mut d, &v.clock, &mut w, b"r").unwrap(),
                None
            );
            if let Err(e) = t.put(&v.pool, &mut d, &v.clock, &mut w, &[b'w', i], b"1") {
                panic!("reuse {i} refused: {e:?}");
            }
            scratch = commit_keeping_scratch(&v, w, &mut d);
        }
        v.collect(&mut d).unwrap();
        let grown = v.budget_held().saturating_sub(held_after_abort);
        assert!(grown < lock_bytes, "10 reuses grew the budget {grown} B");
        drop(scratch);
        drop(r0);
    }

    /// Do: a transaction locks 1,024 committed rows (16,384 B of locks) and aborts keeping its
    /// scratch; 100 transactions in turn reuse it, each writing one row. Expect: the scratch then
    /// holds less than the locks' bytes of the budget: what dropping it gives back (T-PG.15.1).
    #[test]
    fn aborted_lock_burst_gives_its_room_back_to_reuses() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        let v = Versioned::new(64, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Snapshot)
            .with_budget(256 * 1024);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let rows = lock_burst_rows(&v, &t, &mut d);
        let lock_bytes = u64::try_from(rows.len() * size_of::<LockedRow>()).unwrap();
        let mut burst = v
            .clock
            .begin_with_scratch(TxnScratch::new(v.clock.budget()))
            .unwrap();
        let seen = burst.snapshot().start;
        for key in &rows {
            assert_eq!(
                t.lock(&v.pool, &mut d, &v.clock, &mut burst, key, seen)
                    .unwrap(),
                Locked::Held
            );
        }
        let mut scratch = v.abort_returning_scratch(burst, &mut d).unwrap().unwrap();
        for i in 0u8..100 {
            let mut w = v.clock.begin_with_scratch(scratch).unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut w, &[b'w', i], b"1")
                .unwrap();
            scratch = commit_keeping_scratch(&v, w, &mut d);
        }
        let held_with_scratch = v.budget_held();
        drop(scratch);
        let retained = held_with_scratch.saturating_sub(v.budget_held());
        assert!(
            retained < lock_bytes,
            "the reused scratch holds {retained} B"
        );
    }

    /// Do: on a shared budget, a transaction locks 1,024 committed rows (16,384 B of locks) and
    /// aborts keeping its scratch, which one transaction reuses to write one row, committing
    /// keeping it; and on a new scratch a transaction locks the 1,024 rows and aborts keeping it.
    /// Each runs once with no memory waiter and once with one parked (the burst before the
    /// write, before it parks). Expect: with no waiter each scratch keeps its lock list's charge;
    /// with one, each keeps no lock list and no charge for one, and holds at least the locks'
    /// bytes less of the budget than its twin with no waiter: the waiter gets the room
    /// (T-PG.15.1, docs/design/engine.md §16.4).
    #[test]
    fn aborted_lock_burst_gives_its_room_to_a_memory_waiter() {
        let _global = memory::test_global_memory_lock();
        let source = Arc::new(super::super::memory::Capped::new(16 << 20));
        let mut v = Versioned::new(64, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Snapshot);
        v.clock = Clock::within(Budget::shared(source));
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let rows = lock_burst_rows(&v, &t, &mut d);
        let lock_bytes = u64::try_from(rows.len() * size_of::<LockedRow>()).unwrap();
        assert_eq!(lock_bytes, 16_384);
        let lock_all = |d: &mut Descender, scratch: TxnScratch| {
            let mut burst = v.clock.begin_with_scratch(scratch).unwrap();
            let seen = burst.snapshot().start;
            for key in &rows {
                assert_eq!(
                    t.lock(&v.pool, d, &v.clock, &mut burst, key, seen).unwrap(),
                    Locked::Held
                );
            }
            v.abort_returning_scratch(burst, d).unwrap().unwrap()
        };
        let write_one = |d: &mut Descender, scratch: TxnScratch, key: &[u8]| {
            let mut w = v.clock.begin_with_scratch(scratch).unwrap();
            t.put(&v.pool, d, &v.clock, &mut w, key, b"1").unwrap();
            commit_keeping_scratch(&v, w, d)
        };
        let held_by = |scratch: TxnScratch| {
            let held = v.budget_held();
            drop(scratch);
            held.saturating_sub(v.budget_held())
        };

        let alone = lock_all(&mut d, TxnScratch::new(v.clock.budget()));
        let written_alone = write_one(&mut d, alone, b"x");
        assert!(
            written_alone.locked_cap_charged >= lock_bytes,
            "with no waiter a write keeps the burst's lock list"
        );
        let written_alone = held_by(written_alone);
        let aborted_alone = lock_all(&mut d, TxnScratch::new(v.clock.budget()));
        assert!(
            aborted_alone.locked_cap_charged >= lock_bytes,
            "with no waiter an aborted burst keeps its lock list"
        );
        let aborted_alone = held_by(aborted_alone);

        let burst = lock_all(&mut d, TxnScratch::new(v.clock.budget()));
        let _waiter = memory::enter_waiter();
        let written = write_one(&mut d, burst, b"y");
        assert_eq!(
            (written.locked.capacity(), written.locked_cap_charged),
            (0, 0),
            "a write under a waiter"
        );
        let written = held_by(written);
        assert!(
            written_alone.saturating_sub(written) >= lock_bytes,
            "under a waiter the written scratch holds {written} B, with none {written_alone} B"
        );
        let aborted = lock_all(&mut d, TxnScratch::new(v.clock.budget()));
        assert_eq!(
            (aborted.locked.capacity(), aborted.locked_cap_charged),
            (0, 0),
            "an aborted burst under a waiter"
        );
        let aborted = held_by(aborted);
        assert!(
            aborted_alone.saturating_sub(aborted) >= lock_bytes,
            "under a waiter the aborted scratch holds {aborted} B, with none {aborted_alone} B"
        );
    }

    /// Do: two open transactions change the same row; then one commits and a transaction begun
    /// before that commit changes the row. Expect: the second writer refused each time
    /// (`WriteWriteConflict`); a transaction begun after the commit may change it.
    #[test]
    fn the_first_writer_wins() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut a = v.clock.begin().unwrap();
        let mut b = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"k", b"a")
            .unwrap();
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"k", b"b"),
            Err(LimboError::WriteWriteConflict)
        ));
        assert!(matches!(
            t.remove(&v.pool, &mut d, &v.clock, &mut b, b"k"),
            Err(LimboError::WriteWriteConflict)
        ));
        v.commit(a, &mut d).unwrap();
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"k", b"b"),
            Err(LimboError::WriteWriteConflict)
        ));
        v.abort(b, &mut d).unwrap();
        let mut c = v.clock.begin().unwrap();
        assert_eq!(
            t.put(&v.pool, &mut d, &v.clock, &mut c, b"k", b"c")
                .unwrap(),
            Some(b"a".to_vec())
        );
        v.commit(c, &mut d).unwrap();
    }

    /// Do: a transaction changes, adds and removes rows, then rolls back. Expect: every row as it
    /// was, to readers before and after, and no versions left once collected.
    #[test]
    fn a_rollback_puts_every_row_back() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in [b"a", b"b", b"c"] {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, k, b"0")
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        let mut w = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"a", b"1")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"a", b"2")
            .unwrap();
        t.remove(&v.pool, &mut d, &v.clock, &mut w, b"b").unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, b"z", b"1")
            .unwrap();
        v.abort(w, &mut d).unwrap();
        let snap = v.clock.snapshot().unwrap();
        let want = vec![
            (b"a".to_vec(), b"0".to_vec()),
            (b"b".to_vec(), b"0".to_vec()),
            (b"c".to_vec(), b"0".to_vec()),
        ];
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &snap, None, 10).unwrap(),
            want
        );
        v.clock.close(snap.start);
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
        let snap = v.clock.snapshot().unwrap();
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &snap, None, 10).unwrap(),
            want
        );
        v.clock.close(snap.start);
    }

    /// Do: change and remove rows many times with a reader holding an early snapshot, then collect,
    /// close the reader and collect again. Expect: while the reader is open it still sees its
    /// rows, and versions the oldest snapshot needs stay; after, no versions remain, removed rows'
    /// cells are gone, and every row reads as last committed.
    #[test]
    fn versions_no_snapshot_sees_are_collected() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in 0..100u8 {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, &[k], &[0])
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        let early = v.clock.snapshot().unwrap();
        for round in 1..5u8 {
            let mut w = v.clock.begin().unwrap();
            for k in 0..100u8 {
                if k.is_multiple_of(10) {
                    t.remove(&v.pool, &mut d, &v.clock, &mut w, &[k]).unwrap();
                } else {
                    t.put(&v.pool, &mut d, &v.clock, &mut w, &[k], &[round])
                        .unwrap();
                }
            }
            v.commit(w, &mut d).unwrap();
        }
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 100, "the early reader's versions stay");
        assert_eq!(
            t.scan(&v.pool, &mut d, &v.clock, &early, None, 1000)
                .unwrap()
                .len(),
            100
        );
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &early, &[3]).unwrap(),
            Some(vec![0])
        );
        v.clock.close(early.start);
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
        let now = v.clock.snapshot().unwrap();
        let rows = t.scan(&v.pool, &mut d, &v.clock, &now, None, 1000).unwrap();
        assert_eq!(rows.len(), 90);
        assert!(rows.iter().all(|(_, val)| val == &vec![4]));
        let cells = t.tree.scan(&v.pool, &mut d, None, 1000).unwrap();
        assert_eq!(cells.len(), 90, "removed rows' cells are gone");
        v.clock.close(now.start);
    }

    /// The entries the heads' maps of every tree have room for now.
    fn head_room(v: &Versioned) -> usize {
        v.live()
            .iter()
            .flat_map(|t| t.heads.iter().map(|s| s.read().capacity()))
            .sum()
    }

    /// CLAUDE.md §2, AC-G8.2.1: do commit 5,000 rows, then collect with no snapshot open. Expect:
    /// no row keeps versions, and the heads' maps keep room for none of them (the room the load
    /// grew them to goes back with its versions).
    #[test]
    fn collected_heads_give_back_the_room_they_grew_to() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut w = v.clock.begin().unwrap();
        for k in 0..5_000u32 {
            t.put(&v.pool, &mut d, &v.clock, &mut w, &k.to_be_bytes(), &[1])
                .unwrap();
        }
        v.commit(w, &mut d).unwrap();
        assert!(head_room(&v) >= 5_000);
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
        assert_eq!(head_room(&v), 0);
    }

    /// Do: 16 threads move amounts between 50 accounts in transactions (read two, write both),
    /// retrying when refused, while 4 threads sum every account in a snapshot; collect at the end.
    /// Expect: every reader's sum is the total (a snapshot is consistent), and after all
    /// transfers the total and every account's existence hold.
    #[test]
    fn concurrent_transfers_keep_the_total_in_every_snapshot() {
        let v = Arc::new(db());
        let accounts = 50u8;
        let start = 1_000u64;
        {
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut setup = v.clock.begin().unwrap();
            for a in 0..accounts {
                t.put(
                    &v.pool,
                    &mut d,
                    &v.clock,
                    &mut setup,
                    &[a],
                    &start.to_be_bytes(),
                )
                .unwrap();
            }
            v.commit(setup, &mut d).unwrap();
        }
        let total = start * u64::from(accounts);
        let amount = |bytes: &[u8]| u64::from_be_bytes(bytes.try_into().unwrap());
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (v, done) = (v.clone(), done.clone());
                std::thread::spawn(move || {
                    let t = v.tree(0).unwrap();
                    let mut d = Descender::new();
                    let mut sums = 0;
                    while !done.load(std::sync::atomic::Ordering::Relaxed) {
                        let snap = v.clock.snapshot().unwrap();
                        let rows = t
                            .scan(&v.pool, &mut d, &v.clock, &snap, None, 1000)
                            .unwrap();
                        v.clock.close(snap.start);
                        assert_eq!(rows.len(), usize::from(accounts));
                        assert_eq!(rows.iter().map(|(_, b)| amount(b)).sum::<u64>(), total);
                        sums += 1;
                    }
                    sums
                })
            })
            .collect();
        let writers: Vec<_> = (0..16u64)
            .map(|w| {
                let v = v.clone();
                std::thread::spawn(move || {
                    let t = v.tree(0).unwrap();
                    let mut d = Descender::new();
                    let mut seed = w + 1;
                    let mut moved = 0;
                    while moved < 300 {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        let from = u8::try_from((seed >> 33) % u64::from(accounts)).unwrap();
                        let to = u8::try_from((seed >> 40) % u64::from(accounts)).unwrap();
                        if from == to {
                            continue;
                        }
                        let mut txn = v.clock.begin().unwrap();
                        let snap = txn.snapshot();
                        let attempt = (|| -> Result<()> {
                            let a =
                                amount(&t.get(&v.pool, &mut d, &v.clock, &snap, &[from])?.unwrap());
                            let b =
                                amount(&t.get(&v.pool, &mut d, &v.clock, &snap, &[to])?.unwrap());
                            let x = a.min(7);
                            t.put(
                                &v.pool,
                                &mut d,
                                &v.clock,
                                &mut txn,
                                &[from],
                                &(a - x).to_be_bytes(),
                            )?;
                            t.put(
                                &v.pool,
                                &mut d,
                                &v.clock,
                                &mut txn,
                                &[to],
                                &(b + x).to_be_bytes(),
                            )?;
                            Ok(())
                        })();
                        match attempt {
                            Ok(()) => {
                                v.commit(txn, &mut d).unwrap();
                                moved += 1;
                            }
                            Err(LimboError::WriteWriteConflict) => v.abort(txn, &mut d).unwrap(),
                            Err(e) => panic!("{e}"),
                        }
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        let sums: usize = readers.into_iter().map(|r| r.join().unwrap()).sum();
        assert!(sums > 0, "the readers summed");
        let mut d = Descender::new();
        v.collect(&mut d).unwrap();
        assert_eq!(v.versioned_rows(), 0);
        let t = v.tree(0).unwrap();
        let snap = v.clock.snapshot().unwrap();
        let rows = t
            .scan(&v.pool, &mut d, &v.clock, &snap, None, 1000)
            .unwrap();
        assert_eq!(rows.iter().map(|(_, b)| amount(b)).sum::<u64>(), total);
        v.clock.close(snap.start);
    }

    const SERIALIZABLE: [Validation; 3] = [Validation::Precision, Validation::Ssi, Validation::Occ];
    const EVERY: [Validation; 4] = [
        Validation::Snapshot,
        Validation::Precision,
        Validation::Ssi,
        Validation::Occ,
    ];

    /// A database validating by `validation`, with rows `x` and `y` at 1.
    fn xy(validation: Validation) -> Versioned {
        let v = db().with_validation(validation);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in [b"x", b"y"] {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, k, b"1")
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        v
    }

    fn refused(r: Result<Ts>) -> bool {
        matches!(r, Err(LimboError::SerializationFailure))
    }

    /// G8 step 1 (T-G8.1.2): do two transactions each read `x` and `y` and write the one the
    /// other didn't, both from the same snapshot. Expect: snapshot isolation commits both (write
    /// skew, G2); each serializable validation refuses the second, its write rolled back.
    #[test]
    fn g8_1_write_skew_is_refused_by_each_serializable_validation() {
        for validation in EVERY {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            let mut b = v.clock.begin().unwrap();
            for txn in [&mut a, &mut b] {
                for k in [b"x", b"y"] {
                    t.read(&v.pool, &mut d, &v.clock, txn, k).unwrap();
                }
            }
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"x", b"0")
                .unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"y", b"0")
                .unwrap();
            v.commit(a, &mut d).unwrap();
            let second = v.commit(b, &mut d);
            if validation == Validation::Snapshot {
                assert!(second.is_ok(), "{validation:?}: {second:?}");
            } else {
                assert!(refused(second), "{validation:?}");
                let snap = v.clock.snapshot().unwrap();
                assert_eq!(
                    t.get(&v.pool, &mut d, &v.clock, &snap, b"y").unwrap(),
                    Some(b"1".to_vec()),
                    "{validation:?}: the refused write rolled back"
                );
                v.clock.close(snap.start);
            }
        }
    }

    /// T-G8.1.2: do a transaction read every row from `a` on (fewer than it asked for), another
    /// read `x`, insert `m` into that span and commit, then the first write `x` and commit.
    /// Expect: refused by each serializable validation (each read past the other's write, a
    /// cycle through a phantom), committed under snapshot isolation.
    #[test]
    fn g8_1_a_phantom_in_a_span_read_is_refused() {
        for validation in EVERY {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            let rows = t
                .read_range(&v.pool, &mut d, &v.clock, &mut a, Some(b"a"), 10)
                .unwrap();
            assert_eq!(rows.len(), 2);
            let mut b = v.clock.begin().unwrap();
            t.read(&v.pool, &mut d, &v.clock, &mut b, b"x").unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"m", b"1")
                .unwrap();
            v.commit(b, &mut d).unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"x", b"2")
                .unwrap();
            let r = v.commit(a, &mut d);
            assert_eq!(
                refused(r),
                validation != Validation::Snapshot,
                "{validation:?}"
            );
        }
    }

    /// T-G8.1.2: do a transaction read `x`, another write `x` and commit, then the first write
    /// `y` and commit. Expect: precision locking and OCC refuse it (a row it read changed since
    /// its snapshot); SSI commits it (one antidependency, no dangerous structure): what makes
    /// SSI's aborts fewer.
    #[test]
    fn g8_1_a_lone_antidependency_commits_under_ssi_alone() {
        for validation in SERIALIZABLE {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            t.read(&v.pool, &mut d, &v.clock, &mut a, b"x").unwrap();
            let mut b = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"x", b"2")
                .unwrap();
            v.commit(b, &mut d).unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"y", b"2")
                .unwrap();
            let r = v.commit(a, &mut d);
            assert_eq!(refused(r), validation != Validation::Ssi, "{validation:?}");
        }
    }

    /// AC-NS.2.5 (REV-PG-W1B-R4B P1 #3): do `a`, under its own SSI, read `x` of tree 1; `b`
    /// write `x` of tree 1 and commit; drop tree 1 at `b`'s timestamp; `a` write `y` of tree 0
    /// and commit. Expect: `a` commits: its one antidependency, on `b`, makes no cycle, and its
    /// validation finds the order of the tree it read though the tree was dropped since.
    #[test]
    fn ns2_5_ssi_validation_finds_the_order_of_a_tree_dropped_since_its_read() {
        let v = Versioned::new(20_000, 2, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Precision);
        let (t, u) = (v.tree(0).unwrap(), v.tree(1).unwrap());
        let mut d = Descender::new();
        let mut a = v.clock.begin().unwrap();
        a.isolate(own(Some(Validation::Ssi)));
        u.read(&v.pool, &mut d, &v.clock, &mut a, b"x").unwrap();
        let mut b = v.clock.begin().unwrap();
        b.isolate(own(Some(Validation::Ssi)));
        u.put(&v.pool, &mut d, &v.clock, &mut b, b"x", b"2")
            .unwrap();
        let at = v.commit(b, &mut d).unwrap();
        drop(u);
        v.drop_tree_at(1, at).unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"y", b"2")
            .unwrap();
        let committed = v.commit(a, &mut d);
        assert!(committed.is_ok(), "{committed:?}");
    }

    /// Rules choosing `validation` for one transaction, as a session's level does.
    fn own(validation: Option<Validation>) -> Rules {
        Rules {
            validation,
            waits: true,
            follows: false,
        }
    }

    /// S2.4.2 (T-G8.1.2): on the default database (precision locking), do a transaction read `x`,
    /// another write `x` and commit, then the first write `y` and commit, each by its own SSI
    /// (PostgreSQL's SERIALIZABLE). Expect: committed, one antidependency; the same transactions
    /// under the database's validation are refused.
    #[test]
    fn s2_4_2_own_ssi_commits_a_lone_antidependency_on_a_precision_database() {
        for validation in [Some(Validation::Ssi), None] {
            let v = xy(Validation::Precision);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            a.isolate(own(validation));
            t.read(&v.pool, &mut d, &v.clock, &mut a, b"x").unwrap();
            let mut b = v.clock.begin().unwrap();
            b.isolate(own(validation));
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"x", b"2")
                .unwrap();
            v.commit(b, &mut d).unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"y", b"2")
                .unwrap();
            let r = v.commit(a, &mut d);
            assert_eq!(refused(r), validation.is_none(), "{validation:?}");
        }
    }

    /// S2.4.1 (T-G8.1.2, v2-claude P3 #2): on the default database (precision locking), do `s`
    /// read `y` under its own SSI; `p`, on the database's validation, read `x` (or, as the
    /// control, nothing), write `y` and commit; then `s` write `x` and commit. Expect: `p`
    /// commits; `s` is refused where `p` read `x` (the cycle `p -> s -> p`) and commits where
    /// `p` read nothing (the lone antidependency `s -> p`).
    #[test]
    fn s2_4_1_own_ssi_beside_a_precision_writer_never_commits_write_skew() {
        for p_reads_x in [true, false] {
            let v = xy(Validation::Precision);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut s = v.clock.begin().unwrap();
            s.isolate(own(Some(Validation::Ssi)));
            t.read(&v.pool, &mut d, &v.clock, &mut s, b"y").unwrap();
            let mut p = v.clock.begin().unwrap();
            if p_reads_x {
                t.read(&v.pool, &mut d, &v.clock, &mut p, b"x").unwrap();
            }
            t.put(&v.pool, &mut d, &v.clock, &mut p, b"y", b"1")
                .unwrap();
            v.commit(p, &mut d).unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut s, b"x", b"1")
                .unwrap();
            let r = v.commit(s, &mut d);
            assert_eq!(refused(r), p_reads_x, "p read x: {p_reads_x}");
        }
    }

    /// S2.4.3 (T-G8.1.2): pivot `p` reads `x` and writes `y`; read-only `r` reads `y`; `o` writes
    /// `x` and commits; `r` commits, then `p`. Do it with `r` beginning before `o` commits, and
    /// after. Expect: `r` and `o` commit both times; `p` commits where `r`'s snapshot predates
    /// `o`'s commit (`r` serializes first: Ports & Grittner, PVLDB 5(12) 2012, section 4.1) and
    /// is refused where `o` is in it (the read-only anomaly), under the database's SSI and under
    /// each transaction's own on a precision-locking database.
    #[test]
    fn s2_4_3_a_read_only_in_completes_a_dangerous_structure_only_past_its_snapshot() {
        let setups = [
            (Validation::Ssi, None),
            (Validation::Precision, Some(Validation::Ssi)),
        ];
        for (database, validation) in setups {
            for reader_first in [true, false] {
                let v = xy(database);
                let t = v.tree(0).unwrap();
                let mut d = Descender::new();
                let begin = || -> Txn {
                    let mut txn = v.clock.begin().unwrap();
                    txn.isolate(own(validation));
                    txn
                };
                let mut p = begin();
                t.read(&v.pool, &mut d, &v.clock, &mut p, b"x").unwrap();
                t.put(&v.pool, &mut d, &v.clock, &mut p, b"y", b"2")
                    .unwrap();
                let early = if reader_first { Some(begin()) } else { None };
                let mut o = begin();
                t.put(&v.pool, &mut d, &v.clock, &mut o, b"x", b"2")
                    .unwrap();
                v.commit(o, &mut d).unwrap();
                let mut r = early.unwrap_or_else(begin);
                assert_eq!(
                    t.read(&v.pool, &mut d, &v.clock, &mut r, b"y").unwrap(),
                    Some(b"1".to_vec())
                );
                v.commit(r, &mut d).unwrap();
                let pivot = v.commit(p, &mut d);
                assert_eq!(
                    refused(pivot),
                    !reader_first,
                    "{database:?} {validation:?} reader_first={reader_first}"
                );
            }
        }
    }

    /// T-G8.1.2: on the default database, each transaction by its own SSI: `p` reads `y`; `o`
    /// writes `y` and commits; `i` begins, reads `x`, changes the catalog (validated by the
    /// database's precision locking from then on, [`Txn::validate_fully`]), writes `z` and
    /// commits; `p` writes `x` and commits. Expect: `i` commits and `p` is refused, the pivot of
    /// `i -> p -> o` with `o` committed first, so `i`'s reads stay kept past its commit.
    #[test]
    fn a_serializable_catalog_change_keeps_its_reads_for_a_later_pivot() {
        let v = xy(Validation::Precision);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let begin = || -> Txn {
            let mut txn = v.clock.begin().unwrap();
            txn.isolate(own(Some(Validation::Ssi)));
            txn
        };
        let mut p = begin();
        t.read(&v.pool, &mut d, &v.clock, &mut p, b"y").unwrap();
        let mut o = begin();
        t.put(&v.pool, &mut d, &v.clock, &mut o, b"y", b"2")
            .unwrap();
        v.commit(o, &mut d).unwrap();
        let mut i = begin();
        t.read(&v.pool, &mut d, &v.clock, &mut i, b"x").unwrap();
        i.validate_fully();
        t.put(&v.pool, &mut d, &v.clock, &mut i, b"z", b"1")
            .unwrap();
        v.commit(i, &mut d).unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut p, b"x", b"2")
            .unwrap();
        assert!(refused(v.commit(p, &mut d)));
    }

    /// T-G8.1.2: Fekete, O'Neil and O'Neil's read-only anomaly ("A Read-Only Transaction Anomaly
    /// Under Snapshot Isolation", SIGMOD Record 33(3), 2004). Do: `w` reads `x` and `y`; `d`
    /// writes `y` and commits; a reader begins after, reads both and commits; `w` writes `x` and
    /// commits. Expect: the reader commits under every validation; `w` is refused by each
    /// serializable one (under SSI as the pivot of `reader -> w -> d`, `d` committed first).
    #[test]
    fn g8_1_the_read_only_anomaly_is_refused() {
        for validation in EVERY {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut desc = Descender::new();
            let d = &mut desc;
            let mut w = v.clock.begin().unwrap();
            t.read(&v.pool, d, &v.clock, &mut w, b"x").unwrap();
            t.read(&v.pool, d, &v.clock, &mut w, b"y").unwrap();
            let mut deposit = v.clock.begin().unwrap();
            t.read(&v.pool, d, &v.clock, &mut deposit, b"y").unwrap();
            t.put(&v.pool, d, &v.clock, &mut deposit, b"y", b"21")
                .unwrap();
            v.commit(deposit, d).unwrap();
            let mut reader = v.clock.begin().unwrap();
            t.read(&v.pool, d, &v.clock, &mut reader, b"x").unwrap();
            t.read(&v.pool, d, &v.clock, &mut reader, b"y").unwrap();
            v.commit(reader, d).unwrap();
            t.put(&v.pool, d, &v.clock, &mut w, b"x", b"-10").unwrap();
            let r = v.commit(w, d);
            assert_eq!(
                refused(r),
                validation != Validation::Snapshot,
                "{validation:?}"
            );
        }
    }

    /// T-G8.1.2: do a transaction read `x` while another changes `x` and stays open, then the
    /// first write `y` and commit. Expect: committed under each validation: the open writer
    /// commits after it, so it reads before that writer in the serial order (Silo's refusal of a
    /// read row locked by a writer is for its validation outside a publish lock, which this
    /// commit path doesn't have).
    #[test]
    fn g8_1_an_open_writer_of_a_row_read_refuses_nothing() {
        for validation in EVERY {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            t.read(&v.pool, &mut d, &v.clock, &mut a, b"x").unwrap();
            let mut b = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"x", b"2")
                .unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"y", b"2")
                .unwrap();
            v.commit(a, &mut d).unwrap();
            v.commit(b, &mut d).unwrap();
        }
    }

    /// T-G8.1.2: do a transaction read `x`, another write `x` and commit, a third begin after and
    /// write `x` and stay open, then the first write `y` and commit. Expect: precision locking and
    /// OCC refuse it as they do with no third (the open writer's change stands over the commit it
    /// read past, and OCC finds that commit under it); SSI commits it (one antidependency).
    #[test]
    fn g8_1_an_open_writer_does_not_hide_a_commit_read_past() {
        for validation in SERIALIZABLE {
            let v = xy(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut a = v.clock.begin().unwrap();
            t.read(&v.pool, &mut d, &v.clock, &mut a, b"x").unwrap();
            let mut c = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut c, b"x", b"2")
                .unwrap();
            v.commit(c, &mut d).unwrap();
            let mut b = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"x", b"3")
                .unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut a, b"y", b"2")
                .unwrap();
            let r = v.commit(a, &mut d);
            assert_eq!(refused(r), validation != Validation::Ssi, "{validation:?}");
            v.commit(b, &mut d).unwrap();
        }
    }

    /// T-G8.1.2, T-G8.2.2: do 100 commits one after another, then 100 with a read-only snapshot
    /// held open, then 100 with a transaction held open from the first, then one after it ends.
    /// Expect: the commits kept for validation are the last one alone with nothing open and with
    /// only the read-only snapshot (it never validates), every one since the held transaction
    /// began while it is open, and the last alone again once it ends.
    #[test]
    fn g8_1_commits_are_kept_only_while_a_transaction_before_them_is_open() {
        for validation in [Validation::Precision, Validation::Ssi] {
            let v = db().with_validation(validation);
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut write = |n: u8| {
                let mut txn = v.clock.begin().unwrap();
                t.read(&v.pool, &mut d, &v.clock, &mut txn, &[n]).unwrap();
                t.put(&v.pool, &mut d, &v.clock, &mut txn, &[n], &[n])
                    .unwrap();
                v.commit(txn, &mut d).unwrap();
            };
            for n in 0..100 {
                write(n);
            }
            assert_eq!(v.recent_commits(), 1, "{validation:?}");
            let snap = v.clock.snapshot().unwrap();
            for n in 0..100 {
                write(n);
            }
            assert_eq!(v.recent_commits(), 1, "{validation:?}");
            let held = v.clock.begin().unwrap();
            for n in 0..100 {
                write(n);
            }
            assert_eq!(v.recent_commits(), 100, "{validation:?}");
            v.abort(held, &mut Descender::new()).unwrap();
            write(0);
            assert_eq!(v.recent_commits(), 1, "{validation:?}");
            v.clock.close(snap.start);
        }
    }

    /// The bytes kept commits hold: with no transaction open, all the budget should hold.
    fn kept_bytes(v: &Versioned) -> u64 {
        v.recent.read().iter().map(|c| c.charge_bytes).sum()
    }

    /// Older versions kept beside the pages, in every tree.
    fn older_versions(v: &Versioned) -> usize {
        v.live()
            .iter()
            .flat_map(|t| t.heads.iter())
            .map(|s| s.read().values().map(|h| h.older_len).sum::<usize>())
            .sum()
    }

    /// T-G8.2.3: do a transaction read rows one by one under a budget too small for its reads,
    /// then a commit write one of them. Expect: no read refused (past the budget its reads become
    /// the whole tree, held to one span), and the reader's commit refused as one that read the
    /// row would be (escalation refuses at least what the finer record would).
    #[test]
    fn g8_2_reads_past_the_budget_escalate_to_the_whole_tree() {
        let span = u64::try_from(size_of::<Span>()).unwrap();
        let point = point_bytes(&[0]);
        let v = db().with_budget(64 * 1024);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in 0..=255u8 {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, &[k], &[0])
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        let room = v.clock.budget().limit() - v.clock.budget().held();
        let mut reader = v.clock.begin().unwrap();
        // Writes enough to stand between the reader's reads and the budget.
        let filler_rows = usize::try_from((room - 8 * point) / point).unwrap();
        let filler = v
            .clock
            .budget
            .reserve("test filler", filler_rows * usize::try_from(point).unwrap())
            .unwrap();
        for k in 0..=255u8 {
            t.read(&v.pool, &mut d, &v.clock, &mut reader, &[k])
                .unwrap();
        }
        v.clock.budget.release(filler);
        assert!(reader.reads.whole(0), "escalated");
        assert!(reader.reads.points.is_empty());
        assert_eq!(reader.read_bytes, span);
        t.put(&v.pool, &mut d, &v.clock, &mut reader, &[0], &[1])
            .unwrap();
        let mut w = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut w, &[200], &[1])
            .unwrap();
        v.commit(w, &mut d).unwrap();
        assert!(matches!(
            v.commit(reader, &mut d),
            Err(LimboError::SerializationFailure)
        ));
    }

    /// T-G8.4.3, CP-T1.4: do a transaction write a row, then read one while the budget has no room left
    /// even for the whole-tree span its escalation keeps. Expect the read refused `MemoryBudget`
    /// and, though no commit came since its snapshot, its commit refused `SerializationFailure`:
    /// its reads were lost, so it can't be validated (before, it committed unvalidated).
    #[test]
    fn g8_4_3_reads_lost_to_a_refused_escalation_refuse_the_commit() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        let v = db().with_budget(64 * 1024);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in 0..4u8 {
            t.put(&v.pool, &mut d, &v.clock, &mut setup, &[k], &[0])
                .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        let mut txn = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut txn, &[0], &[1])
            .unwrap();
        let room = v.clock.budget().limit() - v.clock.budget().held();
        let filler = v
            .clock
            .budget
            .reserve("test filler", usize::try_from(room).unwrap())
            .unwrap();
        assert!(matches!(
            t.read(&v.pool, &mut d, &v.clock, &mut txn, &[2]),
            Err(LimboError::MemoryBudget(_))
        ));
        v.clock.budget.release(filler);
        assert!(txn.reads.lost);
        assert!(matches!(
            v.commit(txn, &mut d),
            Err(LimboError::SerializationFailure)
        ));
    }

    /// T-G8.4.3. An SSI reader whose budget refused even a whole-tree read has an empty
    /// read set but has lost its validation evidence. A read-only finish must refuse it.
    #[test]
    fn review_unwritten_ssi_reader_keeps_a_lost_read_for_validation() {
        let v = db().with_budget(64 * 1024).with_validation(Validation::Ssi);
        let mut txn = v.clock.begin().unwrap();
        let room = v.clock.budget().limit() - v.clock.budget().held();
        let filler = v.clock.budget.reserve("test", room as usize).unwrap();
        assert!(matches!(
            v.keep_read(&mut txn, 0, Some(b"a"), Some(b"z")),
            Err(LimboError::MemoryBudget { .. })
        ));
        v.clock.budget.release(filler);
        assert!(txn.reads.lost && txn.reads.is_empty());
        let result = v.end_unwritten(txn).and_then(|remaining| match remaining {
            Some(txn) => v.commit(txn, &mut Descender::new()).map(drop),
            None => Ok(()),
        });
        assert!(
            matches!(result, Err(LimboError::SerializationFailure)),
            "{result:?}"
        );
    }

    /// T-G8.2.1, the soak (AC-G8.2.1): a reader holds one snapshot open while 32 writers change
    /// its rows (read two, write two, retry when refused) and a collector runs, for each
    /// validation that keeps commits; then one transaction changes every row. Expect: the budget
    /// never holds past its limit; each refusal is typed (a conflict, a serialization failure or
    /// `MemoryBudget`); the reader's every scan is its snapshot's rows; collected, each row keeps
    /// at most the reader's version, not one per update; the transaction changing every row is
    /// refused `MemoryBudget` and its rollback gives back every byte it took; once the reader
    /// closes, no versions stay and the budget holds only the commits kept for validation.
    /// `AMPHORA_G8_SOAK_SECONDS` runs the writers that long (the coordinator's hour-long run);
    /// unset, each writer runs 200 transactions.
    #[test]
    fn g8_2_a_long_reader_under_32_writers_keeps_memory_within_budget() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        use std::sync::atomic::AtomicBool;
        let rows: u16 = 512;
        let width = 64usize;
        let soak = std::env::var("AMPHORA_G8_SOAK_SECONDS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .map(std::time::Duration::from_secs);
        let row = |r: u16| r.to_be_bytes().to_vec();
        let value = move |who: u16, n: u32| {
            let mut out = Vec::with_capacity(width);
            while out.len() < width {
                out.extend_from_slice(&who.to_be_bytes());
                out.extend_from_slice(&n.to_be_bytes());
            }
            out.truncate(width);
            out
        };
        // Room for the reader's version of every row, and as much again for the writers: a
        // budget the writers fill, so the refusals are exercised.
        let version = head_entry_bytes(2) + RECORD_HEADER_BYTES + width;
        let budget = u64::try_from(version * usize::from(rows) * 2).unwrap();
        for validation in [Validation::Precision, Validation::Ssi] {
            let v = Arc::new(db().with_validation(validation).with_budget(budget));
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            for chunk in 0..rows / 64 {
                let mut setup = v.clock.begin().unwrap();
                for r in chunk * 64..(chunk + 1) * 64 {
                    t.put(&v.pool, &mut d, &v.clock, &mut setup, &row(r), &value(r, 0))
                        .unwrap();
                }
                v.commit(setup, &mut d).unwrap();
                v.collect(&mut d).unwrap();
            }
            let reader = v.clock.snapshot().unwrap();
            let seen = t
                .scan(
                    &v.pool,
                    &mut d,
                    &v.clock,
                    &reader,
                    None,
                    usize::from(rows) + 1,
                )
                .unwrap();
            assert_eq!(seen.len(), usize::from(rows));
            let done = Arc::new(AtomicBool::new(false));
            let refused_budget = Arc::new(AtomicU64::new(0));
            let commits = Arc::new(AtomicU64::new(0));
            let began = std::time::Instant::now();
            let writers: Vec<_> = (0..32u16)
                .map(|who| {
                    let (v, refused_budget, commits) =
                        (v.clone(), refused_budget.clone(), commits.clone());
                    std::thread::spawn(move || {
                        let t = v.tree(0).unwrap();
                        let mut d = Descender::new();
                        let mut seed = u64::from(who) * 0x9e37_79b9 + 1;
                        let mut next = || {
                            seed = seed
                                .wrapping_mul(6_364_136_223_846_793_005)
                                .wrapping_add(1_442_695_040_888_963_407);
                            u16::try_from((seed >> 33) % u64::from(rows)).unwrap()
                        };
                        let mut n = 0u32;
                        loop {
                            n += 1;
                            let more = match soak {
                                Some(limit) => began.elapsed() < limit,
                                None => n <= 200,
                            };
                            if !more {
                                break;
                            }
                            let mut txn = v.clock.begin().unwrap();
                            let (a, b) = (next(), next());
                            let step = (|| {
                                for r in [a, b] {
                                    t.read(&v.pool, &mut d, &v.clock, &mut txn, &row(r))?;
                                    t.put(
                                        &v.pool,
                                        &mut d,
                                        &v.clock,
                                        &mut txn,
                                        &row(r),
                                        &value(who, n),
                                    )?;
                                }
                                Ok::<_, LimboError>(())
                            })();
                            let end = match step {
                                Ok(()) => v.commit(txn, &mut d).map(|_| ()),
                                Err(e) => {
                                    v.abort(txn, &mut d).unwrap();
                                    Err(e)
                                }
                            };
                            match end {
                                Ok(()) => {
                                    commits.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(LimboError::MemoryBudget(_)) => {
                                    refused_budget.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(
                                    LimboError::WriteWriteConflict
                                    | LimboError::SerializationFailure,
                                ) => {}
                                Err(e) => panic!("an untyped refusal: {e}"),
                            }
                        }
                    })
                })
                .collect();
            let collector = {
                let (v, done) = (v.clone(), done.clone());
                std::thread::spawn(move || {
                    let mut d = Descender::new();
                    let mut rounds = 0u64;
                    while !done.load(Ordering::Acquire) {
                        v.collect(&mut d).unwrap();
                        assert!(v.clock.budget().held() <= v.clock.budget().limit());
                        rounds += 1;
                    }
                    rounds
                })
            };
            let reads = {
                let (v, done, seen) = (v.clone(), done.clone(), seen.clone());
                std::thread::spawn(move || {
                    let t = v.tree(0).unwrap();
                    let mut d = Descender::new();
                    let mut scans = 0u64;
                    while !done.load(Ordering::Acquire) {
                        let now = t
                            .scan(
                                &v.pool,
                                &mut d,
                                &v.clock,
                                &reader,
                                None,
                                usize::from(rows) + 1,
                            )
                            .unwrap();
                        assert!(now == seen, "the reader's rows moved");
                        scans += 1;
                    }
                    scans
                })
            };
            for w in writers {
                w.join().unwrap();
            }
            done.store(true, Ordering::Release);
            let rounds = collector.join().unwrap();
            let scans = reads.join().unwrap();
            assert!(
                commits.load(Ordering::Relaxed) > 0,
                "{validation:?}: nothing committed"
            );
            assert!(
                rounds > 0 && scans > 0,
                "{validation:?}: {rounds} collections, {scans} scans"
            );
            v.collect(&mut d).unwrap();
            assert!(
                older_versions(&v) <= usize::from(rows),
                "{validation:?}: {} older versions for {rows} rows",
                older_versions(&v)
            );

            // One transaction changing every row: past the budget, refused typed, given back.
            let held = v.clock.budget().held();
            let mut all = v.clock.begin().unwrap();
            let mut refusal = None;
            for r in 0..rows {
                if let Err(e) = t.put(&v.pool, &mut d, &v.clock, &mut all, &row(r), &value(999, 0))
                {
                    refusal = Some(e);
                    break;
                }
            }
            assert!(
                matches!(refusal, Some(LimboError::MemoryBudget(_))),
                "{validation:?}: {refusal:?}"
            );
            v.abort(all, &mut d).unwrap();
            v.collect(&mut d).unwrap();
            assert_eq!(v.clock.budget().held(), held, "{validation:?}");
            let now = t
                .scan(
                    &v.pool,
                    &mut d,
                    &v.clock,
                    &reader,
                    None,
                    usize::from(rows) + 1,
                )
                .unwrap();
            assert!(now == seen, "{validation:?}: the reader's rows moved");

            v.clock.close(reader.start);
            v.collect(&mut d).unwrap();
            assert_eq!(v.versioned_rows(), 0, "{validation:?}");
            assert_eq!(v.clock.budget().held(), kept_bytes(&v), "{validation:?}");
            eprintln!(
                "{validation:?}: {} commits, {} refused by the budget, {rounds} collections, {scans} scans, budget {budget}",
                commits.load(Ordering::Relaxed),
                refused_budget.load(Ordering::Relaxed)
            );
        }
    }

    /// T-NS.2.10: a budget over the machine's memory source reserves and releases row bytes.
    /// Expect: what it takes from the source doubles as it grows (once per doubling), halves
    /// down to twice what is held once that falls under a quarter, and is all given back when the
    /// budget drops (`AC-NS.2.1`).
    #[test]
    fn ns2_a_shared_budget_takes_from_its_source_as_a_dynamic_table() {
        let _global = memory::test_global_memory_lock();
        let machine = Arc::new(super::super::memory::Machine::new());
        let source: Arc<dyn Source> = machine.clone();
        let budget = Budget::shared(source);
        let shard = budget.current_shard();
        budget.reserve_on(shard, "a test's rows", 100).unwrap();
        assert_eq!((budget.held(), budget.taken()), (100, 100));
        budget.reserve_on(shard, "a test's rows", 10).unwrap();
        assert_eq!((budget.held(), budget.taken()), (110, 200));
        budget.reserve_on(shard, "a test's rows", 80).unwrap();
        assert_eq!((budget.held(), budget.taken()), (190, 200));
        assert_eq!(machine.held(), 200);
        budget.release_on(shard, 100);
        assert_eq!((budget.held(), budget.taken()), (90, 200));
        budget.release_on(shard, 50);
        assert_eq!((budget.held(), budget.taken()), (40, 80));
        budget.release_on(shard, 21);
        assert_eq!((budget.held(), budget.taken()), (19, 38));
        assert_eq!(machine.held(), 38);
        drop(budget);
        assert_eq!(machine.held(), 0);
    }

    /// Do: two transactions change rows of one tree, one of them twice, beside a third that only
    /// reads it; one commits, one rolls back. Expect (G7 step 2, `AC-NS.2.1`): the tree counts each
    /// writer once while it is open, the reader not at all, and none once they end; a write refused
    /// by the first writer's win still counts its transaction until it rolls back.
    #[test]
    fn t_ns_2_1_a_tree_counts_its_open_writers() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut a = v.clock.begin().unwrap();
        let mut b = v.clock.begin().unwrap();
        let reader = v.clock.begin().unwrap();
        assert_eq!(v.clock.writers_of(0), 0);
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"x", b"1")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"y", b"1")
            .unwrap();
        assert!(a.wrote_tree(0) && !b.wrote_tree(0));
        assert_eq!(v.clock.writers_of(0), 1);
        t.put(&v.pool, &mut d, &v.clock, &mut b, b"z", b"2")
            .unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader.snapshot(), b"x")
                .unwrap(),
            None
        );
        assert_eq!(v.clock.writers_of(0), 2);
        assert!(matches!(
            t.put(&v.pool, &mut d, &v.clock, &mut b, b"x", b"2"),
            Err(LimboError::WriteWriteConflict)
        ));
        assert_eq!(v.clock.writers_of(0), 2);
        v.commit(a, &mut d).unwrap();
        assert_eq!(v.clock.writers_of(0), 1);
        v.abort(b, &mut d).unwrap();
        v.commit(reader, &mut d).unwrap();
        assert_eq!(v.clock.writers_of(0), 0);
    }

    /// Do: wait for a tree's writers to end while two are open; end one, then the other. Expect
    /// (G7 step 2, `AC-NS.2.1`, `AMPHORA_SKIP_BUILD=wait`): no wait with none open, the waiter
    /// untold while either is open and told once, by the last one's end.
    #[test]
    fn t_ns_2_1_a_tree_tells_its_waiters_when_its_last_writer_ends() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        // The waiter is another thread's: the writers below are this thread's own.
        let other = std::thread::spawn(|| std::thread::current().id())
            .join()
            .unwrap();
        assert!(v.clock.when_unwritten(0, other).unwrap().is_none());
        let mut a = v.clock.begin().unwrap();
        let mut b = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"x", b"1")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut b, b"y", b"2")
            .unwrap();
        let wait = v.clock.when_unwritten(0, other).unwrap().unwrap();
        assert_eq!(v.clock.waiting_on(0), 1);
        v.commit(a, &mut d).unwrap();
        assert!(wait.told.try_recv().is_err(), "told while a writer is open");
        v.commit(b, &mut d).unwrap();
        assert!(
            wait.told.try_recv().is_ok(),
            "untold after the last writer ended"
        );
        assert_eq!(v.clock.waiting_on(0), 0);
        assert!(v.clock.when_unwritten(0, other).unwrap().is_none());
    }

    /// Do (lane g7s2-17, `AC-NS.2.1`): this thread opens a writer of a tree, then waits for the
    /// tree's writers to end on this thread and on another; the other's waiter gives up. Expect:
    /// this thread's wait is refused at once as its own (nothing registered: it would wait on
    /// itself for good); the other's is registered, and taken out when it gives up, so nothing is
    /// held for it while the writer stays open; once the writer ends, none is refused.
    #[test]
    fn t_ns_2_1_a_wait_on_its_own_threads_writer_is_refused() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let here = std::thread::current().id();
        let other = std::thread::spawn(|| std::thread::current().id())
            .join()
            .unwrap();
        let mut a = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut a, b"x", b"1")
            .unwrap();
        assert_eq!(
            v.clock.when_unwritten(0, here).err(),
            Some(UnwrittenRefusal::OwnThread)
        );
        assert_eq!(v.clock.waiting_on(0), 0);
        let wait = v.clock.when_unwritten(0, other).unwrap().unwrap();
        assert_eq!(v.clock.waiting_on(0), 1);
        v.clock.give_up(0, wait.waiter);
        assert_eq!(v.clock.waiting_on(0), 0);
        v.commit(a, &mut d).unwrap();
        assert!(v.clock.when_unwritten(0, here).unwrap().is_none());
        // A writer on another thread: this thread may wait for it.
        let (begun, mut b) = (std::sync::mpsc::channel(), None);
        std::thread::scope(|s| {
            s.spawn(|| {
                let mut txn = v.clock.begin().unwrap();
                let mut d = Descender::new();
                t.put(&v.pool, &mut d, &v.clock, &mut txn, b"y", b"2")
                    .unwrap();
                begun.0.send(txn).unwrap();
            });
            b = begun.1.recv().ok();
        });
        assert!(v.clock.when_unwritten(0, here).unwrap().is_some());
        v.commit(b.unwrap(), &mut d).unwrap();
        assert_eq!(v.clock.waiting_on(0), 0);
    }

    /// W4-C3 (§16.4): Budget shards are 128-byte aligned and derived from `available_parallelism()`.
    #[test]
    fn w4_c3_budget_shard_alignment_and_parallelism_count() {
        let _global = memory::test_global_memory_lock();
        assert_eq!(std::mem::align_of::<BudgetShard>(), 128);
        assert!(std::mem::size_of::<BudgetShard>() >= 128);
        let expected = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        assert_eq!(Budget::new(4096).inner.shards.len(), expected);
        let src = super::super::memory::capped(4096);
        assert_eq!(Budget::shared(src).inner.shards.len(), expected);
    }

    /// W4-C3 (§16.4): confirmed-only `Budget::taken()` never overshoots `source.held()` or
    /// `Source::limit` (including mid-acquire during refused doubling `6 -> 12` against `10`), and
    /// `limit = 10, held = 6, credit = 8, ask = 5` recomputes a fresh post-reclaim deficit `5` and
    /// refuses cleanly with `source`'s exact `limit == 10`.
    #[test]
    fn w4_c3_zero_overshoot_refused_doubling_and_fresh_post_reclaim_deficit() {
        let _global = memory::test_global_memory_lock();
        struct ObservingSource {
            inner: super::super::memory::Capped,
            budget: Mutex<Option<Weak<BudgetInner>>>,
            observations: AtomicU64,
        }
        impl ObservingSource {
            fn check(&self) {
                if let Some(b) = self.budget.lock().as_ref().and_then(Weak::upgrade) {
                    let taken = b.taken();
                    let held = self.inner.held();
                    assert!(
                        taken <= held,
                        "taken ({taken}) exceeded source.held ({held})"
                    );
                    assert!(held <= 10, "source.held ({held}) exceeded limit 10");
                    self.observations.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        impl Source for ObservingSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                self.check();
                let res = self.inner.take(what, bytes);
                self.check();
                res
            }
            fn give(&self, bytes: u64) {
                self.check();
                self.inner.give(bytes);
                self.check();
            }
            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
        }

        let obs = Arc::new(ObservingSource {
            inner: super::super::memory::Capped::new(10),
            budget: Mutex::new(None),
            observations: AtomicU64::new(0),
        });
        let src: Arc<dyn Source> = obs.clone();
        let budget = Budget::shared_with_shards(src, 2);
        *obs.budget.lock() = Some(Arc::downgrade(&budget.inner));

        // Seed shard 0 with 6 (`held=6, credit=6, taken=6`).
        assert_eq!(budget.reserve_on(0, "rows", 6).unwrap(), 6);
        assert_eq!((budget.held(), budget.taken(), obs.inner.held()), (6, 6, 6));

        // Ask 2: doubling tries +6 (`6 -> 12`, refused against 10 without touching `taken()`),
        // falls back to exact +2 (`held=8, credit=8, taken=8`).
        assert_eq!(budget.reserve_on(0, "rows", 2).unwrap(), 2);
        assert_eq!((budget.held(), budget.taken(), obs.inner.held()), (8, 8, 8));

        // Release 2 -> `held=6, credit=8, taken=8` (above 1/4 threshold).
        budget.release_on(0, 2);
        assert_eq!((budget.held(), budget.taken(), obs.inner.held()), (6, 8, 8));

        // Ask 5: Pass 1 fails, Pass 2 reclaims `credit: 8 -> 6`, computes FRESH `prev_need = 5`,
        // refuses cleanly against `4` free bytes with exact `limit == 10` (never `u64::MAX`).
        let err = budget.reserve_on(0, "rows", 5).unwrap_err();
        match err {
            LimboError::MemoryBudget(full) => {
                assert_eq!(full.limit, 10);
                assert_eq!(full.asked, 5);
            }
            other => panic!("expected MemoryBudget(limit=10), got {other:?}"),
        }
        assert_eq!((budget.held(), budget.taken(), obs.inner.held()), (6, 6, 6));
        assert!(obs.observations.load(Ordering::Relaxed) >= 4);

        budget.release_on(0, 6);
        assert_eq!((budget.held(), budget.taken(), obs.inner.held()), (0, 0, 0));
    }

    /// W4-C3 (§16.4): Pass-2 exact-deficit fallback (`pass-two`), post-refusal monotonic
    /// late-release re-sampling (`late-release`), and `exact_need == 0` direct commit inside the
    /// re-sampling loop.
    #[test]
    fn w4_c3_pass_two_exact_deficit_fallback_and_late_release_resampling() {
        let _global = memory::test_global_memory_lock();
        type TakeHook = Box<dyn Fn(u64) + Send + Sync>;

        struct HookSource {
            inner: super::super::memory::Capped,
            on_take: Mutex<Option<TakeHook>>,
        }
        impl Source for HookSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                let hook = self.on_take.lock().take();
                if let Some(f) = hook {
                    f(bytes);
                }
                self.inner.take(what, bytes)
            }
            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }
            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
        }

        // Case 1 (`late-release`): limit=10, A=(4,4), B=(1,4), ask(A, 5).
        // Pass 1 fails (source=8, 8+5>10). Pass 2 reclaims B -> B=(1,1), source=5, samples
        // `prev_need = 5`, unlocks A, and calls `source.take(5)`. Right inside that hook, another
        // thread releases 2 on A (`A=(2,4)`) and reserves 2 on B (`B=(3,3)`, source=7, free=3).
        // `source.take(5)` fails (`7+5>10`); post-refusal re-sampling computes `exact_need = 3 < 5`,
        // acquires 3 (`source=10`), and commits cleanly -> `A=(7,7), B=(3,3)`.
        {
            let hook_src = Arc::new(HookSource {
                inner: super::super::memory::Capped::new(10),
                on_take: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let budget = Budget::shared_with_shards(src, 2);

            assert_eq!(budget.reserve_on(0, "a", 4).unwrap(), 4);
            assert_eq!(budget.reserve_on(1, "b", 2).unwrap(), 2);
            assert_eq!(budget.reserve_on(1, "b", 1).unwrap(), 1); // B credit doubles 2 -> 4
            budget.release_on(1, 2); // B=(1,4)
            assert_eq!(hook_src.inner.held(), 8);

            // Install a two-stage hook: pass 1's `take(5)` fires nothing (re-arms for Pass 2),
            // Pass 2's `take(5)` runs `release_on(0, 2)` + `reserve_on(1, 2)`.
            let inner_for_hook = Arc::clone(&budget.inner);
            let hook_src_for_rearm = Arc::clone(&hook_src);
            *hook_src.on_take.lock() = Some(Box::new(move |bytes| {
                assert_eq!(bytes, 5);
                let inner2 = Arc::clone(&inner_for_hook);
                *hook_src_for_rearm.on_take.lock() = Some(Box::new(move |bytes2| {
                    assert_eq!(bytes2, 5);
                    inner2.release_on(0, 2);
                    assert_eq!(inner2.reserve_on(1, "b-late", 2).unwrap(), 2);
                }));
            }));

            assert_eq!(budget.reserve_on(0, "a-ask5", 5).unwrap(), 5);
            let s0 = budget.inner.shards[0].state.lock();
            let s1 = budget.inner.shards[1].state.lock();
            assert_eq!((s0.held, s0.credit), (7, 7));
            assert_eq!((s1.held, s1.credit), (3, 3));
            assert_eq!((budget.taken(), hook_src.inner.held()), (10, 10));
            drop(s0);
            drop(s1);
            budget.release_on(0, 7);
            budget.release_on(1, 3);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
        }

        // Case 2 (`exact_need == 0` in re-sampling loop): concurrent release frees >= `asked`
        // right before Pass 2's `source.take(5)` fails -> commits directly under shard lock!
        {
            let hook_src = Arc::new(HookSource {
                inner: super::super::memory::Capped::new(10),
                on_take: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let budget = Budget::shared_with_shards(src, 2);

            assert_eq!(budget.reserve_on(0, "a", 6).unwrap(), 6);
            assert_eq!(budget.reserve_on(1, "b", 4).unwrap(), 4);
            // Source is full (10/10). Ask 4 on shard 0; Pass 1 fails, Pass 2 reclaims (0), tries
            // `take(4)`: hook releases 4 on shard 0 (making `slack = 4`, keeping credit 6 because
            // `2 * 4 = 8 >= 6`), then `take(4)` still fails because `source.held() == 10`!
            // Re-sampling loop sees `asked (4) <= slack (4)` -> commits directly with `held = 6`!
            let inner_for_hook = Arc::clone(&budget.inner);
            let hook_src_for_rearm = Arc::clone(&hook_src);
            *hook_src.on_take.lock() = Some(Box::new(move |_| {
                let inner2 = Arc::clone(&inner_for_hook);
                *hook_src_for_rearm.on_take.lock() = Some(Box::new(move |_| {
                    inner2.release_on(0, 4);
                }));
            }));

            assert_eq!(budget.reserve_on(0, "a-zero-need", 4).unwrap(), 4);
            let s0 = budget.inner.shards[0].state.lock();
            assert_eq!((s0.held, s0.credit), (6, 6));
            drop(s0);
            budget.release_on(0, 6);
            budget.release_on(1, 4);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
        }

        // Case 3 (`pass-two` exact-deficit fallback): Pass 1's `try_commit_on_shard` fails due to
        // a concurrent reclaim shrinking shard A (`4 -> 2`), then Pass 2 sees `A=(2, 4), B=(3, 3),
        // source free = 3` (`prev_need = 3 < asked = 5`), tries `asked = 5` (refused), falls back
        // to exact `prev_need = 3` (succeeds), and commits cleanly `A=(7, 7), B=(3, 3)`.
        {
            let hook_src = Arc::new(HookSource {
                inner: super::super::memory::Capped::new(10),
                on_take: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let budget = Budget::shared_with_shards(src, 2);

            // Set up A=(4,4), B=(1,4), source=8 -> Pass 1 asks `more=5, need=5` -> refused (`8+5>10`).
            // Right after Pass 2's reclaim runs (shrinking B to (1,1), source=5) and before Pass 2
            // locks A, simulate concurrent activity via a registered reclaimer? Better: start with
            // A=(2,4), B=(3,3), source=7, ask(A, 5):
            //   Pass 1 computes `need=3, more=4`.
            //   Hook on `take(4)` (which will fail: `7+4>10`) re-arms for `take(3)`.
            //   Hook on `take(3)` (which succeeds: `source=10`) runs `reclaim_idle()` BEFORE
            //   `take(3)` completes, shrinking A `4 -> 2` (`source: 7 -> 5`), then reserves 2 on B
            //   (`source: 5 -> 7`), then `take(3)` runs (`source=10`), so Pass 1's
            //   `try_commit_on_shard` sees `A=(2,2) + acquired(3) = 5 < 2+5 = 7` -> needs `extra=2`,
            //   fails (`10+2>10`), returns `acquired=3`, enters Pass 2!
            //   Meanwhile a reclaimer callback releases 2 on A (`A=(2,4)` from `A=(4,4)` -> wait:
            //   set `A=(4,4)` right before Pass 2 reclaims, or simpler: test `try_acquire_with_fallback(5, 3)`
            //   by registering a reclaimer that releases 2 on A after `reclaim_idle()`!)
            assert_eq!(budget.reserve_on(0, "a0", 2).unwrap(), 2);
            assert_eq!(budget.reserve_on(0, "a1", 2).unwrap(), 2); // A=(4,4)
            assert_eq!(budget.reserve_on(1, "b0", 3).unwrap(), 3); // B=(3,3)
                                                                   // Pin 2 bytes externally so Pass 1 fails (`9 + 5 > 10`)!
            hook_src.inner.take("pin", 2).unwrap(); // source=9
                                                    // Register a temporary reclaimer: when Pass 2 calls `reclaim_idle_credits()`, unpin
                                                    // 2 bytes (`source=7`) AND release 2 on A (`A=(2,4)`, slack=2, so Pass 2 computes
                                                    // `prev_need = 5 - 2 = 3 < asked = 5`, tries `5` -> refused `7+5>10`, falls back to
                                                    // exact `3` -> succeeds `7+3=10`!).
            let inner_cb = Arc::clone(&budget.inner);
            let src_cb = Arc::clone(&hook_src);
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let fired_cb = Arc::clone(&fired);
            let _guard = memory::register_reclaimer(Arc::new(move || {
                if !fired_cb.swap(true, std::sync::atomic::Ordering::AcqRel) {
                    src_cb.inner.give(2);
                    inner_cb.release_on(0, 2);
                    2
                } else {
                    0
                }
            }));

            assert_eq!(budget.reserve_on(0, "a-pass-two", 5).unwrap(), 5);
            assert!(fired.load(std::sync::atomic::Ordering::Acquire));
            drop(_guard);
            let s0 = budget.inner.shards[0].state.lock();
            let s1 = budget.inner.shards[1].state.lock();
            assert_eq!((s0.held, s0.credit), (7, 7));
            assert_eq!((s1.held, s1.credit), (3, 3));
            assert_eq!((budget.taken(), hook_src.inner.held()), (10, 10));
            drop(s0);
            drop(s1);
            budget.release_on(0, 7);
            budget.release_on(1, 3);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
        }
    }

    /// W4-C3 (§16.4): exact cross-thread zero-live return (`A` reserves 1 & 99, `B` releases 1,
    /// `A` releases 99 -> `[0, ..., 0]`, `taken == 0`, `source == 0`) and deterministic O(1)
    /// single-lock proof across `S = 2, 8, 32, 128` shards.
    #[test]
    fn w4_c3_cross_thread_zero_live_return_and_o1_single_lock_scaling() {
        let _global = memory::test_global_memory_lock();
        for shard_count in [2usize, 8, 32, 128] {
            let capped = Arc::new(super::super::memory::Capped::new(1024));
            let src: Arc<dyn Source> = capped.clone();
            let budget = Budget::shared_with_shards(src, shard_count);

            assert_eq!(budget.reserve_on(0, "one", 1).unwrap(), 1);
            assert_eq!(budget.reserve_on(0, "rest", 99).unwrap(), 99);
            assert_eq!(budget.held(), 100);

            // Hold locks on EVERY shard `1..S` simultaneously while releasing on shard `0`:
            // if `release_on(0, ...)` ever touched any shard other than `0`, this would deadlock.
            {
                let _other_shards: Vec<_> = budget.inner.shards[1..]
                    .iter()
                    .map(|s| s.state.lock())
                    .collect();
                budget.release_on(0, 1);
                budget.release_on(0, 99);
            }

            assert_eq!(budget.held(), 0);
            assert_eq!(budget.taken(), 0);
            assert_eq!(capped.held(), 0);
            for (idx, shard) in budget.inner.shards.iter().enumerate() {
                let s = shard.state.lock();
                assert_eq!(
                    (s.held, s.credit),
                    (0, 0),
                    "shard {idx}/{shard_count} stranded credit"
                );
            }
        }
    }

    /// W4-C3 (§16.4): `Backing::Local` enforces `sum_s credit <= reserved <= limit` with zero
    /// overshoot under concurrent threads, returns `taken() == 0`, and reclaims peer shard idle
    /// credit cleanly on Pass 2.
    #[test]
    fn w4_c3_local_budget_cas_zero_overshoot_and_self_reclaim() {
        // Deterministic self-reclaim across shards on a local budget.
        let local = Budget::new_with_shards(60, 4);
        assert_eq!(local.taken(), 0);
        assert_eq!(local.limit(), 60);
        assert_eq!(local.reserve_on(0, "a", 20).unwrap(), 20);
        assert_eq!(local.reserve_on(0, "a", 1).unwrap(), 1); // credit 20 -> 40
        local.release_on(0, 1); // shard 0 now holds (20, 40)
                                // Shard 1 asks 40: Pass 1 sees `reserved = 40`, `40 + 40 > 60`; Pass 2 reclaims shard 0's
                                // 20 idle credit (`reserved: 40 -> 20`), then grants shard 1's 40 cleanly!
        assert_eq!(local.reserve_on(1, "b", 40).unwrap(), 40);
        assert_eq!(local.held(), 60);
        assert_eq!(local.taken(), 0);
        assert!(matches!(
            local.reserve_on(2, "c", 1),
            Err(LimboError::MemoryBudget(full)) if full.limit == 60
        ));
        local.release_on(0, 20);
        local.release_on(1, 40);
        assert_eq!(local.held(), 0);
        if let Backing::Local { reserved, .. } = &local.inner.backing {
            assert_eq!(reserved.load(Ordering::Acquire), 0);
        }

        // Concurrent stress across 8 threads on a tight local cap.
        let stress = Arc::new(Budget::new_with_shards(1024, 8));
        std::thread::scope(|s| {
            for tid in 0..8usize {
                let b = Arc::clone(&stress);
                s.spawn(move || {
                    for iter in 0..200u64 {
                        let ask = usize::try_from((iter % 97) + 1).unwrap();
                        if let Ok(n) = b.reserve_on(tid, "stress", ask) {
                            assert!(b.held() <= 1024);
                            assert_eq!(b.taken(), 0);
                            b.release_on(tid, n);
                        }
                    }
                });
            }
        });
        assert_eq!(stress.held(), 0);
        if let Backing::Local { reserved, .. } = &stress.inner.backing {
            assert_eq!(reserved.load(Ordering::Acquire), 0);
        }
    }

    /// W4-C3 (§16.4, `partial-top-up`): in Pass 2's `try_commit_on_shard`, a 6-byte request
    /// holding an unpublished 3-byte partial grant whose top-up of 3 fails while a concurrent
    /// release leaves 2 bytes of local shard slack + 1 byte free at `Source` must recompute
    /// `exact_need = 6 - (2 + 3) = 1 < 3`, acquire that 1 byte, and commit cleanly; on terminal
    /// refusal it must refund the entire accumulated `held_grant` exactly once.
    #[test]
    fn w4_c3_pass_two_partial_top_up_resamples_shrinking_deficit() {
        let _global = memory::test_global_memory_lock();
        type TakeHook = Box<dyn Fn(u64) + Send + Sync>;

        struct HookSource {
            inner: super::super::memory::Capped,
            on_take: Mutex<Option<TakeHook>>,
        }
        impl Source for HookSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                let hook = self.on_take.lock().take();
                if let Some(f) = hook {
                    f(bytes);
                }
                self.inner.take(what, bytes)
            }
            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }
            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
        }

        // Case 1: 6-byte request, 3-byte partial grant already held, 2-byte local shard slack
        // arrives concurrently + 1 byte free at Source -> acquires 1 byte and commits cleanly!
        {
            let hook_src = Arc::new(HookSource {
                inner: super::super::memory::Capped::new(10),
                on_take: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let budget = Budget::shared_with_shards(src, 2);

            // Shard 0: (3, 3), Shard 1: (3, 3), plus an unpublished 3-byte partial grant held from
            // Source (total Source held = 9, leaving exactly 1 byte free at Source).
            assert_eq!(budget.reserve_on(0, "a", 3).unwrap(), 3);
            assert_eq!(budget.reserve_on(1, "b", 3).unwrap(), 3);
            budget.inner.try_acquire_global("partial", 3).unwrap();
            assert_eq!((budget.taken(), hook_src.inner.held()), (9, 9));

            // When `try_commit_on_shard(0, "req6", 6, 3)` tries to top up by 3, concurrently
            // release 2 bytes on shard 0 -> shard 0 becomes (1, 3) (`local_slack = 2`, credit stays
            // 3 because `1 * 4 = 4 >= 3`), leaving `exact_need = 6 - (2 + 3) = 1`, which fits in
            // the 1 free byte at Source!
            let inner_cb = Arc::clone(&budget.inner);
            *hook_src.on_take.lock() = Some(Box::new(move |bytes| {
                assert_eq!(bytes, 3);
                inner_cb.release_on(0, 2);
            }));

            budget.inner.try_commit_on_shard(0, "req6", 6, 3).expect(
                "shrinking remaining deficit (3 -> 1) with 1 free byte at Source must commit",
            );

            let s0 = budget.inner.shards[0].state.lock();
            let s1 = budget.inner.shards[1].state.lock();
            assert_eq!((s0.held, s0.credit), (7, 7));
            assert_eq!((s1.held, s1.credit), (3, 3));
            assert_eq!((budget.taken(), hook_src.inner.held()), (10, 10));
            drop(s0);
            drop(s1);
            budget.release_on(0, 7);
            budget.release_on(1, 3);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
        }

        // Case 2: terminal refusal with 0 bytes free at Source even after deficit shrinks (3 -> 1)
        // must refund the entire accumulated `held_grant = 3` exactly once and preserve limit=10.
        {
            let hook_src = Arc::new(HookSource {
                inner: super::super::memory::Capped::new(10),
                on_take: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let budget = Budget::shared_with_shards(src, 2);

            assert_eq!(budget.reserve_on(0, "a", 3).unwrap(), 3);
            assert_eq!(budget.reserve_on(1, "b", 4).unwrap(), 4);
            budget.inner.try_acquire_global("partial", 3).unwrap();
            assert_eq!((budget.taken(), hook_src.inner.held()), (10, 10));

            let inner_cb = Arc::clone(&budget.inner);
            *hook_src.on_take.lock() = Some(Box::new(move |bytes| {
                assert_eq!(bytes, 3);
                inner_cb.release_on(0, 2);
            }));

            let err = budget
                .inner
                .try_commit_on_shard(0, "req6-full", 6, 3)
                .unwrap_err();
            assert!(
                matches!(err, LimboError::MemoryBudget(ref full) if full.limit == 10 && full.asked == 1),
                "{err:?}"
            );
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (5, 7, 7)
            );
            budget.release_on(0, 1);
            budget.release_on(1, 4);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
        }
    }

    /// W4-C3 (§16.4, `rebound-handle` with shared `Source`): a `VTree` handle acquired before the
    /// database's budget is replaced binds lazily on first reservation to the replacement `Source`
    /// and refunds 100% of its charges to that replacement `Source` on `VTree::drop`.
    #[test]
    fn w4_c3_rebound_handle_refunds_replacement_shared_source() {
        let _global = memory::test_global_memory_lock();
        let initial = Arc::new(super::super::memory::Capped::new(1 << 20));
        let replacement = Arc::new(super::super::memory::Capped::new(1 << 20));
        let mut v = Versioned::new_in(Pool::shared(initial.clone()), 1, |_| {
            Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
        })
        .unwrap();
        let handle = v.tree(0).unwrap();
        v.clock.budget = Budget::shared(replacement.clone());

        let mut d = Descender::new();
        let mut txn = v.clock.begin().unwrap();
        handle
            .put(&v.pool, &mut d, &v.clock, &mut txn, b"k", &[b'x'; 256])
            .unwrap();
        v.commit(txn, &mut d).unwrap();
        assert!(replacement.held() > 0);

        v.drop_tree(0).unwrap();
        drop(handle);
        drop(v);
        assert_eq!(replacement.held(), 0);
        assert_eq!(initial.held(), 0);
    }

    /// W4-C3 R2 (`parked-waiter` refill): while a memory waiter is active (`enter_waiter()`),
    /// `reserve_on` requests only the exact deficit (no speculative 2x doubling) AND an already
    /// in-flight 2x refill whose waiter parks before shard commit immediately trims and returns
    /// its leftover idle surplus to `Source::give` (zero hoarded credit!).
    #[test]
    fn w4_c3_r2_refill_never_hoards_surplus_while_waiter_is_parked() {
        let _global = memory::test_global_memory_lock();
        type OnceTakeHook = Box<dyn FnOnce(u64) + Send + Sync>;

        struct HookSource {
            inner: super::super::memory::Capped,
            on_take: Mutex<Option<OnceTakeHook>>,
        }
        impl Source for HookSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                let res = self.inner.take(what, bytes);
                if res.is_ok() {
                    if let Some(hook) = self.on_take.lock().take() {
                        hook(bytes);
                    }
                }
                res
            }
            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }
            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
        }

        // Case 1: waiter enters DURING an in-flight 2x refill (`ask=1` acquires `more=4` when
        // `credit=4, held=4`, cap=8). Upon shard commit, the 3 B surplus MUST be trimmed and
        // returned immediately to `Source` so a parked waiter needing 3 B sees 3 B free!
        let hook_src = Arc::new(HookSource {
            inner: super::super::memory::Capped::new(8),
            on_take: Mutex::new(None),
        });
        let src: Arc<dyn Source> = hook_src.clone();
        let budget = Budget::shared_with_shards(src, 1);

        assert_eq!(budget.reserve_on(0, "seed", 4).unwrap(), 4);
        assert_eq!(
            (budget.held(), budget.taken(), hook_src.inner.held()),
            (4, 4, 4)
        );

        let parked_guard: Arc<Mutex<Option<memory::WaiterGuard>>> = Arc::new(Mutex::new(None));
        let parked_slot = Arc::clone(&parked_guard);
        *hook_src.on_take.lock() = Some(Box::new(move |bytes| {
            // Confirm speculative 2x refill of 4 B was in flight before the waiter parked.
            assert_eq!(bytes, 4);
            *parked_slot.lock() = Some(memory::enter_waiter());
        }));

        assert_eq!(budget.reserve_on(0, "ask1", 1).unwrap(), 1);
        assert_eq!(
            (budget.held(), budget.taken(), hook_src.inner.held()),
            (5, 5, 5),
            "in-flight 2x refill must trim and return its 3 B surplus once waiter is active"
        );
        assert_eq!(hook_src.inner.room().unwrap(), 3);

        // Case 2: subsequent `reserve_on` while waiter is STILL active requests exact deficit (1 B).
        assert_eq!(budget.reserve_on(0, "ask1-while-waiting", 1).unwrap(), 1);
        assert_eq!(
            (budget.held(), budget.taken(), hook_src.inner.held()),
            (6, 6, 6),
            "reserve_on while waiter is active must not speculatively double"
        );

        drop(parked_guard.lock().take());
        budget.release_on(0, 6);
        assert_eq!(
            (budget.held(), budget.taken(), hook_src.inner.held()),
            (0, 0, 0)
        );
    }

    /// W4-C3 R3 (`restore_leak`, P2): when `VTree::restore` detaches `prior` and `Head` inside
    /// `Tree::modify` and `modify` fails with `DatabaseFull` on a refused leaf split, detached
    /// charges are released unconditionally after payloads drop so `BudgetInner::held()`,
    /// `BudgetInner::taken()`, and `Source::held()` all reach exact 0 after teardown (even while
    /// `BudgetInner` itself is still retained).
    #[test]
    fn w4_c3_r3_restore_refused_split_releases_detached_charges_exact_held_and_taken() {
        let _global = memory::test_global_memory_lock();
        const BIG: usize = 900;

        let source = Arc::new(super::super::memory::Capped::new(16 << 20));
        let mut v = Versioned::new(1, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b))).unwrap();
        v.clock = Clock::within(Budget::shared(source.clone()));
        let budget_inner = Arc::clone(&v.clock.budget.inner);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();

        let mut t0 = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut t0, b"k", &vec![7u8; BIG])
            .unwrap();
        v.commit(t0, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        v.commit(v.clock.begin().unwrap(), &mut d).unwrap();
        assert_eq!(
            (budget_inner.held(), budget_inner.taken(), source.held()),
            (0, 0, 0)
        );

        let mut t1 = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut t1, b"k", b"s")
            .unwrap();

        let mut i = u32::MAX;
        let mut filled = 0u32;
        loop {
            let mut tn = v.clock.begin().unwrap();
            let mut key = b"k".to_vec();
            key.extend_from_slice(&i.to_be_bytes());
            match t.put(&v.pool, &mut d, &v.clock, &mut tn, &key, &[1u8; 64]) {
                Ok(_) => {
                    v.commit(tn, &mut d).unwrap();
                    filled += 1;
                    i -= 1;
                }
                Err(LimboError::DatabaseFull) => {
                    v.abort(tn, &mut d).unwrap();
                    break;
                }
                Err(other) => panic!("unexpected fill error: {other:?}"),
            }
            assert!(filled <= 10_000);
        }
        assert!(filled > 0);

        struct SendOnWake(std::sync::Mutex<std::sync::mpsc::Sender<()>>);
        impl std::task::Wake for SendOnWake {
            fn wake(self: std::sync::Arc<Self>) {
                let _ = self.0.lock().unwrap().send(());
            }
        }
        let holder = t1.id;
        assert_eq!(v.clock.writers_of(0), 1);
        let (wake_tx, wake_rx) = std::sync::mpsc::channel();
        let waker = Waker::from(std::sync::Arc::new(SendOnWake(std::sync::Mutex::new(
            wake_tx,
        ))));
        assert!(v.clock.wait_for(None, holder, &waker).unwrap());
        // Bounds a missed wake to a failure instead of a hang; asserts nothing about speed.
        let blocked =
            std::thread::spawn(move || wake_rx.recv_timeout(std::time::Duration::from_secs(60)));
        let abort_res = v.abort(t1, &mut d);
        assert!(
            matches!(abort_res, Err(LimboError::DatabaseFull)),
            "expected DatabaseFull on refused restore split, got {abort_res:?}"
        );
        assert_eq!(
            blocked.join().unwrap(),
            Ok(()),
            "the holder's waiter is woken"
        );
        assert_eq!(v.clock.writers_of(0), 0);
        assert!(!v.clock.wait_for(None, holder, &waker).unwrap());

        // Drop `t` and `v` while keeping `budget_inner` alive so any leaked charge would remain
        // visible in `held()`, `taken()`, and `source.held()`.
        drop(t);
        drop(v);
        assert_eq!(
            budget_inner.held(),
            0,
            "BudgetInner::held() must be exact 0 after teardown"
        );
        assert_eq!(
            budget_inner.taken(),
            0,
            "BudgetInner::taken() must be exact 0 after teardown"
        );
        assert_eq!(
            source.held(),
            0,
            "Source::held() must be exact 0 after teardown even before BudgetInner drops"
        );
        drop(budget_inner);
        assert_eq!(source.held(), 0);
    }

    /// W4-C3 R4 (P4): with a `Source` where `reclaims_on_refusal() == true`, Pass 2's
    /// short-circuit (`source_reclaims && reclaimed_local == 0 && prev_need >= tried_need`)
    /// fires when a shard-local late release frees at most the starting slack (`L <= S0`,
    /// returning `Err(MemoryBudget)` with zero Pass-2 `Source::take` / sweep calls) and lets
    /// Pass 2 run and return `Ok(asked)` when the late release frees strictly more (`L > S0`,
    /// reducing `prev_need < tried_need`).
    #[test]
    fn w4_c3_r4_pass_two_short_circuit_reclaims_on_refusal_late_release() {
        use std::sync::atomic::AtomicUsize;

        let _global = memory::test_global_memory_lock();

        type AfterLocalReclaimHook = Box<dyn FnOnce() + Send + Sync>;

        struct ReclaimingHookSource {
            inner: super::super::memory::Capped,
            budget: Mutex<Option<Weak<BudgetInner>>>,
            take_calls: AtomicUsize,
            refusal_sweeps: AtomicUsize,
            on_after_local_reclaim: Mutex<Option<AfterLocalReclaimHook>>,
        }

        impl Source for ReclaimingHookSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                self.take_calls.fetch_add(1, Ordering::AcqRel);
                match self.inner.take(what, bytes) {
                    Ok(()) => Ok(()),
                    Err(LimboError::MemoryBudget(_)) => {
                        self.refusal_sweeps.fetch_add(1, Ordering::AcqRel);
                        if let Some(b) = self.budget.lock().as_ref().and_then(Weak::upgrade) {
                            let _ = b.reclaim_idle();
                        }
                        self.inner.take(what, bytes)
                    }
                    Err(other) => Err(other),
                }
            }

            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }

            fn room(&self) -> Result<u64> {
                self.inner.room()
            }

            fn reclaims_on_refusal(&self) -> bool {
                if let Some(hook) = self.on_after_local_reclaim.lock().take() {
                    hook();
                }
                true
            }
        }

        // Identical pre-Pass-1 state across all cases: `limit = 10`, external `pin = 1`,
        // shard 0 = `(held = 6, credit = 8)` (`S0 = 2`), and `asked = 6` (`tried_need = 4`).
        // Pass 1 fails `take(8)` (which sweeps `S0 = 2` -> shard 0 = `(6, 6)`, `Source.held = 7`,
        // `room = 3`) and fails `take(4)` (`7 + 4 > 10`). Pass 2 then runs `reclaim_idle()`
        // (`reclaimed_local == 0`) followed by `source.reclaims_on_refusal()`, where the hook
        // lands a shard-local late release of `late_release` bytes on shard 0.
        let run_case = |late_release: u64| {
            let hook_src = Arc::new(ReclaimingHookSource {
                inner: super::super::memory::Capped::new(10),
                budget: Mutex::new(None),
                take_calls: AtomicUsize::new(0),
                refusal_sweeps: AtomicUsize::new(0),
                on_after_local_reclaim: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let inner = Arc::new(BudgetInner::new(
                Backing::Shared {
                    source: src,
                    confirmed_taken: AtomicU64::new(0),
                },
                1,
                None,
            ));
            *hook_src.budget.lock() = Some(Arc::downgrade(&inner));
            let budget = Budget { inner };

            assert_eq!(budget.reserve_on(0, "seed", 8).unwrap(), 8);
            budget.release_on(0, 2);
            hook_src.inner.take("pin", 1).unwrap();
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (6, 8, 9)
            );

            hook_src.take_calls.store(0, Ordering::Release);
            hook_src.refusal_sweeps.store(0, Ordering::Release);

            let inner_cb = Arc::clone(&budget.inner);
            let src_cb = Arc::clone(&hook_src);
            let hook_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let hook_ran_cb = Arc::clone(&hook_ran);
            let takes_at_pass2_entry = Arc::new(AtomicUsize::new(0));
            let takes_at_pass2_entry_cb = Arc::clone(&takes_at_pass2_entry);
            let sweeps_at_pass2_entry = Arc::new(AtomicUsize::new(0));
            let sweeps_at_pass2_entry_cb = Arc::clone(&sweeps_at_pass2_entry);
            *hook_src.on_after_local_reclaim.lock() = Some(Box::new(move || {
                hook_ran_cb.store(true, Ordering::Release);
                takes_at_pass2_entry_cb
                    .store(src_cb.take_calls.load(Ordering::Acquire), Ordering::Release);
                sweeps_at_pass2_entry_cb.store(
                    src_cb.refusal_sweeps.load(Ordering::Acquire),
                    Ordering::Release,
                );
                inner_cb.release_on(0, late_release);
            }));

            let res = budget.reserve_on(0, "ask6", 6);
            assert!(
                hook_ran.load(Ordering::Acquire),
                "expected reserve_on to reach Pass 2's reclaims_on_refusal check"
            );
            let pass1_takes = takes_at_pass2_entry.load(Ordering::Acquire);
            let pass1_sweeps = sweeps_at_pass2_entry.load(Ordering::Acquire);
            assert_eq!(
                pass1_takes, 2,
                "Pass 1 should try doubling (8) then exact deficit (4)"
            );
            assert_eq!(pass1_sweeps, 2, "Pass 1 should sweep once per refused take");
            let total_takes = hook_src.take_calls.load(Ordering::Acquire);
            let total_sweeps = hook_src.refusal_sweeps.load(Ordering::Acquire);
            let final_held = budget.held();
            let final_taken = budget.taken();
            let final_src_held = hook_src.inner.held();

            budget.release_on(0, final_held);
            hook_src.inner.give(1);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );

            (
                res,
                total_takes - pass1_takes,
                total_sweeps - pass1_sweeps,
                final_held,
                final_taken,
                final_src_held,
            )
        };

        // Case 1 (`L = 3 > S0 = 2`): `prev_need = 6 - 3 = 3 < tried_need (4)` -> short-circuit
        // does NOT fire; Pass 2 runs and returns `Ok(6)` with exact accounting `(9, 9, 10)`.
        let (res_gt, pass2_takes_gt, pass2_sweeps_gt, held_gt, taken_gt, src_gt) = run_case(3);
        assert_eq!(
            res_gt.expect("L > S0 must bypass Pass-2 short-circuit and succeed"),
            6
        );
        assert!(
            pass2_takes_gt >= 1,
            "Pass 2 must issue a Source::take once prev_need < tried_need"
        );
        assert_eq!(pass2_sweeps_gt, 1);
        assert_eq!((held_gt, taken_gt, src_gt), (9, 9, 10));

        // Case 2 (`L = 2 == S0 = 2`): `prev_need = 6 - 2 = 4 == tried_need (4)` -> short-circuit
        // fires on equality and returns `Err(MemoryBudget)` with ZERO Pass-2 Source::take / sweeps.
        let (res_eq, pass2_takes_eq, pass2_sweeps_eq, held_eq, taken_eq, src_eq) = run_case(2);
        assert!(
            matches!(res_eq, Err(LimboError::MemoryBudget(ref full)) if full.limit == 10 && full.asked == 4),
            "L == S0 must short-circuit with Pass 1's MemoryBudget(limit=10, asked=4), got {res_eq:?}"
        );
        assert_eq!(
            pass2_takes_eq, 0,
            "L == S0 short-circuit must not issue any Pass-2 Source::take"
        );
        assert_eq!(
            pass2_sweeps_eq, 0,
            "L == S0 short-circuit must not issue any Pass-2 refusal sweep"
        );
        assert_eq!((held_eq, taken_eq, src_eq), (4, 6, 7));

        // Case 3 (`L = 1 < S0 = 2`): `prev_need = 6 - 1 = 5 > tried_need (4)` -> short-circuit
        // fires and returns `Err(MemoryBudget)` with ZERO Pass-2 Source::take / sweeps.
        let (res_lt, pass2_takes_lt, pass2_sweeps_lt, held_lt, taken_lt, src_lt) = run_case(1);
        assert!(
            matches!(res_lt, Err(LimboError::MemoryBudget(ref full)) if full.limit == 10 && full.asked == 4),
            "L < S0 must short-circuit with Pass 1's MemoryBudget(limit=10, asked=4), got {res_lt:?}"
        );
        assert_eq!(
            pass2_takes_lt, 0,
            "L < S0 short-circuit must not issue any Pass-2 Source::take"
        );
        assert_eq!(
            pass2_sweeps_lt, 0,
            "L < S0 short-circuit must not issue any Pass-2 refusal sweep"
        );
        assert_eq!((held_lt, taken_lt, src_lt), (5, 6, 7));
    }

    /// W4-C3 R5 (P4): when a late release between Pass 1 and Pass 2 returns freed bytes directly
    /// to `Source` (via a parked `WaiterGuard`, a transient waiter that leaves before Pass 2
    /// re-locks the shard, or waiter-free Cormen quarter-contraction), Pass 2's short-circuit MUST
    /// NOT fire with stale Pass-1 `held` numbers even though shard slack stays 0 (`prev_need >=
    /// tried_need`).
    #[test]
    fn w4_c3_r5_pass_two_short_circuit_respects_waiter_and_source_returns() {
        use std::sync::atomic::AtomicUsize;

        let _global = memory::test_global_memory_lock();
        assert!(!memory::has_waiters());

        type Hook = Box<dyn FnOnce() + Send + Sync>;

        struct WaiterHookSource {
            inner: super::super::memory::Capped,
            budget: Mutex<Option<Weak<BudgetInner>>>,
            take_calls: AtomicUsize,
            refusal_sweeps: AtomicUsize,
            on_after_local_reclaim: Mutex<Option<Hook>>,
        }

        impl Source for WaiterHookSource {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                self.take_calls.fetch_add(1, Ordering::AcqRel);
                match self.inner.take(what, bytes) {
                    Ok(()) => Ok(()),
                    Err(LimboError::MemoryBudget(_)) => {
                        self.refusal_sweeps.fetch_add(1, Ordering::AcqRel);
                        if let Some(b) = self.budget.lock().as_ref().and_then(Weak::upgrade) {
                            let _ = b.reclaim_idle();
                        }
                        self.inner.take(what, bytes)
                    }
                    Err(other) => Err(other),
                }
            }

            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }

            fn room(&self) -> Result<u64> {
                self.inner.room()
            }

            fn reclaims_on_refusal(&self) -> bool {
                if let Some(hook) = self.on_after_local_reclaim.lock().take() {
                    hook();
                }
                true
            }
        }

        #[derive(Clone, Copy)]
        enum Mode {
            ParkedWaiter,
            TransientWaiter,
            QuarterContraction,
        }

        let run_case = |mode: Mode, late_release: u64| {
            let hook_src = Arc::new(WaiterHookSource {
                inner: super::super::memory::Capped::new(10),
                budget: Mutex::new(None),
                take_calls: AtomicUsize::new(0),
                refusal_sweeps: AtomicUsize::new(0),
                on_after_local_reclaim: Mutex::new(None),
            });
            let src: Arc<dyn Source> = hook_src.clone();
            let inner = Arc::new(BudgetInner::new(
                Backing::Shared {
                    source: src,
                    confirmed_taken: AtomicU64::new(0),
                },
                1,
                None,
            ));
            *hook_src.budget.lock() = Some(Arc::downgrade(&inner));
            let budget = Budget { inner };

            // Pre-Pass-1 state: limit=10, pin=1, shard 0=(6, 8) (S0=2), asked=6 (tried_need=4).
            // Pass 1 fails take(8) (sweeps S0=2 -> shard 0=(6, 6), Source.held=7) and take(4).
            assert_eq!(budget.reserve_on(0, "seed", 8).unwrap(), 8);
            budget.release_on(0, 2);
            hook_src.inner.take("pin", 1).unwrap();
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (6, 8, 9)
            );

            hook_src.take_calls.store(0, Ordering::Release);
            hook_src.refusal_sweeps.store(0, Ordering::Release);

            let parked_guard: Arc<Mutex<Option<memory::WaiterGuard>>> = Arc::new(Mutex::new(None));
            let parked_slot = Arc::clone(&parked_guard);
            let inner_cb = Arc::clone(&budget.inner);
            let src_cb = Arc::clone(&hook_src);
            let takes_at_pass2_entry = Arc::new(AtomicUsize::new(0));
            let takes_cb = Arc::clone(&takes_at_pass2_entry);
            let sweeps_at_pass2_entry = Arc::new(AtomicUsize::new(0));
            let sweeps_cb = Arc::clone(&sweeps_at_pass2_entry);

            *hook_src.on_after_local_reclaim.lock() = Some(Box::new(move || {
                takes_cb.store(src_cb.take_calls.load(Ordering::Acquire), Ordering::Release);
                sweeps_cb.store(
                    src_cb.refusal_sweeps.load(Ordering::Acquire),
                    Ordering::Release,
                );
                match mode {
                    Mode::ParkedWaiter => {
                        *parked_slot.lock() = Some(memory::enter_waiter());
                        inner_cb.release_on(0, late_release);
                    }
                    Mode::TransientWaiter => {
                        let _transient = memory::enter_waiter();
                        inner_cb.release_on(0, late_release);
                    }
                    Mode::QuarterContraction => {
                        inner_cb.release_on(0, late_release);
                    }
                }
            }));

            let res = budget.reserve_on(0, "ask6", 6);
            drop(parked_guard.lock().take());
            assert!(!memory::has_waiters());

            let pass1_takes = takes_at_pass2_entry.load(Ordering::Acquire);
            let pass1_sweeps = sweeps_at_pass2_entry.load(Ordering::Acquire);
            assert_eq!(pass1_takes, 2);
            assert_eq!(pass1_sweeps, 2);
            let pass2_takes = hook_src.take_calls.load(Ordering::Acquire) - pass1_takes;
            let pass2_sweeps = hook_src.refusal_sweeps.load(Ordering::Acquire) - pass1_sweeps;
            let final_triple = (budget.held(), budget.taken(), hook_src.inner.held());

            budget.release_on(0, final_triple.0);
            hook_src.inner.give(1);
            assert_eq!(
                (budget.held(), budget.taken(), hook_src.inner.held()),
                (0, 0, 0)
            );
            (res, pass2_takes, pass2_sweeps, final_triple)
        };

        // Case 1: parked waiter redirects L=3 straight to Source -> shard slack=0 (prev_need=6 >=
        // tried_need=4), Source.held=4, room=6 -> Pass 2 MUST run and return Ok(6).
        let (res1, p2_takes1, p2_sweeps1, triple1) = run_case(Mode::ParkedWaiter, 3);
        assert_eq!(
            res1.expect("parked-waiter late release L=3 to Source must bypass short-circuit"),
            6
        );
        assert_eq!(p2_takes1, 1);
        assert_eq!(p2_sweeps1, 0);
        assert_eq!(triple1, (9, 9, 10));

        // Case 2: parked waiter redirects L=2 straight to Source -> shard=(4, 4), Source.held=5,
        // room=5 < prev_need=6 -> Pass 2 MUST run and return FRESH held=5 (not stale Pass-1 held=7).
        let (res2, p2_takes2, p2_sweeps2, triple2) = run_case(Mode::ParkedWaiter, 2);
        assert!(
            matches!(
                res2,
                Err(LimboError::MemoryBudget(ref full))
                    if full.limit == 10 && full.asked == 6 && full.held == 5
            ),
            "expected fresh MemoryBudget(asked=6, held=5, limit=10), got {res2:?}"
        );
        assert_eq!(p2_takes2, 1);
        assert_eq!(p2_sweeps2, 1);
        assert_eq!(triple2, (4, 4, 5));

        // Case 3: transient waiter parks, redirects L=3 to Source, and drops BEFORE Pass 2
        // re-locks shard 0 -> Pass 2 MUST still run and return Ok(6).
        let (res3, p2_takes3, p2_sweeps3, triple3) = run_case(Mode::TransientWaiter, 3);
        assert_eq!(
            res3.expect("transient-waiter late release L=3 to Source must bypass short-circuit"),
            6
        );
        assert_eq!(p2_takes3, 1);
        assert_eq!(p2_sweeps3, 0);
        assert_eq!(triple3, (9, 9, 10));

        // Case 4: waiter-free Cormen quarter-contraction (L=5 on (6, 6) -> (1, 2), freeing 4 to
        // Source) leaves prev_need=5 >= tried_need=4 with Source.held=3 -> Pass 2 MUST run and
        // return Ok(6) with exact (held=7, taken=8, source=9).
        let (res4, p2_takes4, p2_sweeps4, triple4) = run_case(Mode::QuarterContraction, 5);
        assert_eq!(
            res4.expect("quarter-contraction late release L=5 to Source must bypass short-circuit"),
            6
        );
        assert_eq!(p2_takes4, 1);
        assert_eq!(p2_sweeps4, 0);
        assert_eq!(triple4, (7, 8, 9));
    }

    /// Phase 1 (`TxnScratch` + `CreditLease` EWMA + `TxnArena` steady-state reuse): verifies
    /// returning `TxnScratch` on commit/abort/end_unwritten warms the worker `CreditLease` EWMA
    /// and local credit pocket so steady-state transactions reuse both `TxnArena` slabs (0 arena
    /// reallocs) and local credit (0 global refills), and refund cleanly to 0 on drop.
    #[test]
    fn phase1_txn_scratch_reuse_warms_credit_lease_ewma_and_zero_arena_reallocs() {
        let v = Versioned::new(128, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_budget(2 * 1024 * 1024)
            .with_validation(Validation::Snapshot);
        let budget = v.clock.budget();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();

        {
            let mut seed = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut seed, b"k", b"00000000")
                .unwrap();
            v.commit(seed, &mut d).unwrap();
        }

        let mut scratch = TxnScratch::new(budget);
        // Warm up over 8 transactions mixing buffered commits and aborts.
        for i in 0..8u64 {
            let mut txn = v.clock.begin_with_scratch(scratch).unwrap();
            txn.put_buffered(0, b"k", &i.to_le_bytes()).unwrap();
            let (_, back) = v
                .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
                .unwrap();
            scratch = back.expect("scratch must return");
        }

        let lease_ewma = scratch
            .lease
            .as_ref()
            .expect("warm scratch must hold credit lease")
            .ewma_txn_bytes();
        assert!(
            lease_ewma > 0,
            "returning TxnScratch across commits must warm CreditLease EWMA, got 0"
        );

        let cas_before = scratch.lease.as_ref().unwrap().global_cas_ops();
        let arena_events_before = scratch.arena_alloc_events();

        for i in 0..50u64 {
            let mut txn = v.clock.begin_with_scratch(scratch).unwrap();
            txn.put_buffered(0, b"k", &i.to_le_bytes()).unwrap();
            if i % 3 == 0 {
                scratch = v
                    .abort_returning_scratch(txn, &mut d)
                    .unwrap()
                    .expect("scratch must return on abort");
            } else {
                let (_, back) = v
                    .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
                    .unwrap();
                scratch = back.expect("scratch must return on commit");
            }
        }

        assert_eq!(
            scratch.arena_alloc_events(),
            arena_events_before,
            "warmed TxnArena must incur 0 reallocations in steady state"
        );
        let cas_after = scratch.lease.as_ref().unwrap().global_cas_ops();
        assert_eq!(
            cas_after, cas_before,
            "warmed CreditLease local pocket must serve steady-state txns with 0 global CAS ops (before={cas_before}, after={cas_after})"
        );

        // Clean drain on drop + collect.
        drop(scratch);
        v.collect(&mut d).unwrap();
        assert_eq!(budget.held(), 0);
    }

    /// Phase 1 (`UndoSlabBank::pop_tail` + `GraveyardIndex` concurrent scan isolation): verifies
    /// O(1) active-segment tail rewind & sole-record segment freeing (active + overflow) with
    /// immediate budget refund, AND verifies concurrent `collect()` tombstone evacuation +
    /// compaction never drops or duplicates rows observed by staggered `rows_while`/`scan`/`get`
    /// readers.
    #[test]
    fn phase1_undo_slab_pop_tail_and_graveyard_concurrent_scan_isolation() {
        use super::super::undo_slab::{PopTailOutcome, UndoSlabBank};
        use crate::sync::atomic::AtomicBool;

        // Part 1: UndoSlabBank::pop_tail exact O(1) behavior on active, multi-record, and overflow.
        let slab_budget = Arc::new(HierarchicalBudget::new(1024 * 1024, 4));
        let mut bank =
            UndoSlabBank::with_source(4, 4096, Arc::clone(&slab_budget) as Arc<dyn Source>)
                .unwrap();
        let h1 = bank.append(0, 1, VersionHandle::NONE, 0, b"v1").unwrap();
        let bytes_one_seg = slab_budget.global_used();
        assert!(bytes_one_seg >= 4096);
        let h2 = bank.append(0, 2, h1, 0, b"v2").unwrap();
        // Non-tail handle refuses without mutating.
        assert_eq!(bank.pop_tail(h1).unwrap(), PopTailOutcome::NotAtTail);
        assert_eq!(bank.get(h1).unwrap().payload, b"v1".as_slice());
        assert_eq!(bank.get(h2).unwrap().payload, b"v2".as_slice());
        // Tail handle rewinds active segment in O(1), invalidating h2 while preserving h1.
        assert!(matches!(
            bank.pop_tail(h2).unwrap(),
            PopTailOutcome::Rewound { bytes_reusable } if bytes_reusable > 0
        ));
        assert_eq!(bank.get(h1).unwrap().payload, b"v1".as_slice());
        assert!(matches!(bank.get(h2), Err(LimboError::Corrupt(_))));
        assert_eq!(bank.live_segments(), 1);
        // Popping sole remaining record frees the active segment and refunds budget immediately.
        assert!(matches!(
            bank.pop_tail(h1).unwrap(),
            PopTailOutcome::SegmentFreed { bytes_reclaimed } if bytes_reclaimed >= 4096
        ));
        assert!(matches!(bank.get(h1), Err(LimboError::Corrupt(_))));
        assert_eq!(bank.live_segments(), 0);
        assert_eq!(slab_budget.global_used(), 0);
        // Sole-record overflow segment (> 4096 bytes) also frees and refunds immediately.
        let big = vec![0x5au8; 8192];
        let h_big = bank.append(0, 3, VersionHandle::NONE, 0, &big).unwrap();
        assert!(slab_budget.global_used() >= 8192);
        assert!(matches!(
            bank.pop_tail(h_big).unwrap(),
            PopTailOutcome::SegmentFreed { bytes_reclaimed } if bytes_reclaimed >= 8192
        ));
        assert_eq!(bank.live_segments(), 0);
        assert_eq!(slab_budget.global_used(), 0);

        // Part 2: Concurrent `collect()` graveyard evacuation + compaction vs 4 reader threads
        // scanning `rows_while`, `scan`, and `get` at staggered snapshots.
        let v = Arc::new(
            Versioned::new(512, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
                .unwrap()
                .with_budget(16 * 1024 * 1024),
        );
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut oracle1: std::collections::BTreeMap<Vec<u8>, Vec<u8>> =
            std::collections::BTreeMap::new();
        let mut oracle2: std::collections::BTreeMap<Vec<u8>, Vec<u8>> =
            std::collections::BTreeMap::new();

        // Populate 200 keys across multiple B-link leaves.
        {
            let mut txn = v.clock.begin().unwrap();
            for i in 0..200u16 {
                let k = i.to_be_bytes().to_vec();
                let val = vec![u8::try_from(i % 251).unwrap(); 64];
                t.put(&v.pool, &mut d, &v.clock, &mut txn, &k, &val)
                    .unwrap();
                oracle1.insert(k.clone(), val.clone());
                oracle2.insert(k, val);
            }
            v.commit(txn, &mut d).unwrap();
        }
        let s1 = v.clock.snapshot().unwrap();

        // Update even keys, delete every 3rd key -> snapshot s2.
        {
            let mut txn = v.clock.begin().unwrap();
            for i in 0..200u16 {
                let k = i.to_be_bytes().to_vec();
                if i % 3 == 0 {
                    t.remove(&v.pool, &mut d, &v.clock, &mut txn, &k).unwrap();
                    oracle2.remove(&k);
                } else if i % 2 == 0 {
                    let val = vec![u8::try_from((i + 7) % 251).unwrap(); 80];
                    t.put(&v.pool, &mut d, &v.clock, &mut txn, &k, &val)
                        .unwrap();
                    oracle2.insert(k, val);
                }
            }
            v.commit(txn, &mut d).unwrap();
        }
        let s2 = v.clock.snapshot().unwrap();

        // Concurrently delete remaining odd keys, re-insert some, and run aggressive `collect()`
        // (evacuating tombstones from `t.heads` into `t.graveyard` and compacting `UndoSlabBank`)
        // while 4 readers verify exact `rows_while` / `scan` / `get` parity at `s1` and `s2`.
        let done = Arc::new(AtomicBool::new(false));
        let start = Arc::new(std::sync::Barrier::new(5));
        let oracle1 = Arc::new(oracle1);
        let oracle2 = Arc::new(oracle2);
        let s1_copy = s1.start;
        let s2_copy = s2.start;

        std::thread::scope(|scope| {
            for r in 0..4usize {
                let v = Arc::clone(&v);
                let t = t.clone();
                let done = Arc::clone(&done);
                let start = Arc::clone(&start);
                let expected = if r % 2 == 0 {
                    Arc::clone(&oracle1)
                } else {
                    Arc::clone(&oracle2)
                };
                let snap = Snapshot {
                    start: if r % 2 == 0 { s1_copy } else { s2_copy },
                    own: None,
                };
                scope.spawn(move || {
                    let mut rd = Descender::new();
                    start.wait();
                    let mut iters = 0usize;
                    while !done.load(Ordering::Acquire) || iters < 30 {
                        let mut got = std::collections::BTreeMap::new();
                        t.rows_while(&v.pool, &mut rd, &v.clock, &snap, None, |k, val| {
                            let prev = got.insert(k.to_vec(), val.to_vec());
                            assert!(prev.is_none(), "duplicate key during concurrent graveyard scan");
                            true
                        })
                        .unwrap();
                        assert_eq!(
                            &got,
                            expected.as_ref(),
                            "rows_while diverged from oracle under concurrent collect/graveyard (reader {r}, iter {iters})"
                        );
                        iters += 1;
                    }
                });
            }

            start.wait();
            for round in 0..20u16 {
                let mut txn = v.clock.begin().unwrap();
                for i in (round * 10)..((round + 1) * 10).min(200) {
                    let k = i.to_be_bytes();
                    if round % 2 == 0 {
                        let _ = t.remove(&v.pool, &mut d, &v.clock, &mut txn, &k).unwrap();
                    } else {
                        let val = vec![u8::try_from((i + round) % 251).unwrap(); 48];
                        let _ = t
                            .put(&v.pool, &mut d, &v.clock, &mut txn, &k, &val)
                            .unwrap();
                    }
                }
                v.commit(txn, &mut d).unwrap();
                v.collect(&mut d).unwrap();
            }
            done.store(true, Ordering::Release);
        });

        v.clock.close(s1.start);
        v.clock.close(s2.start);
        v.collect(&mut d).unwrap();
        assert_eq!(
            t.graveyard.get().map_or(0, |g| g.key_count()),
            0,
            "graveyard must drain to 0 once all snapshots close and collect runs"
        );
    }

    /// Large-batch (`batch = 512`) sorted-per-tree validation must produce zero false conflicts on
    /// disjoint write/read sets across byte-ordered and custom-comparator trees, while catching
    /// both exact point overlaps (including at the tail of a 512-key batch) and range-span hits.
    #[test]
    fn large_batch_sorted_validation_disjoint_and_exact_conflicts() {
        let v = Versioned::new(1024, 2, |id| {
            if id == 1 {
                Box::new(|a: &[u8], b: &[u8]| b.cmp(a))
            } else {
                Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
            }
        })
        .unwrap()
        .with_validation(Validation::Precision);
        let mut d = Descender::new();
        let t_bytes = v.tree(0).unwrap();
        let t_rev = v.tree(1).unwrap();

        // Seed 1,024 keys in both trees.
        {
            let mut tx = v.clock.begin().unwrap();
            for i in 0u64..1024 {
                let k = i.to_be_bytes();
                t_bytes
                    .put(&v.pool, &mut d, &v.clock, &mut tx, &k, b"v0")
                    .unwrap();
                t_rev
                    .put(&v.pool, &mut d, &v.clock, &mut tx, &k, b"v0")
                    .unwrap();
            }
            v.commit(tx, &mut d).unwrap();
        }

        // Case 1: 512 disjoint even reads vs 512 disjoint odd writes -> must commit cleanly.
        let mut t1 = v.clock.begin().unwrap();
        let mut t2 = v.clock.begin().unwrap();
        for i in 0u64..512 {
            let even = (i * 2).to_be_bytes();
            let odd = (i * 2 + 1).to_be_bytes();
            assert!(t_bytes
                .read(&v.pool, &mut d, &v.clock, &mut t1, &even)
                .unwrap()
                .is_some());
            assert!(t_rev
                .read(&v.pool, &mut d, &v.clock, &mut t1, &even)
                .unwrap()
                .is_some());
            t_bytes
                .put(&v.pool, &mut d, &v.clock, &mut t2, &odd, b"v1")
                .unwrap();
            t_rev
                .put(&v.pool, &mut d, &v.clock, &mut t2, &odd, b"v1")
                .unwrap();
        }
        v.commit(t2, &mut d).unwrap();
        t_bytes
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut t1,
                &9000u64.to_be_bytes(),
                b"w1",
            )
            .unwrap();
        v.commit(t1, &mut d).unwrap();

        let precision = Rules {
            validation: Some(Validation::Precision),
            waits: false,
            follows: false,
        };

        // Case 2: 512 reads overlapping at the very last key (1022) on reverse-ordered tree ->
        // must fail with Conflict under Precision validation.
        let mut t3 = v.clock.begin().unwrap();
        t3.isolate(precision);
        let mut t4 = v.clock.begin().unwrap();
        for i in 0u64..512 {
            let even = (i * 2).to_be_bytes();
            assert!(t_rev
                .read(&v.pool, &mut d, &v.clock, &mut t3, &even)
                .unwrap()
                .is_some());
        }
        for i in 0u64..511 {
            let odd = (i * 2 + 1).to_be_bytes();
            t_rev
                .put(&v.pool, &mut d, &v.clock, &mut t4, &odd, b"v2")
                .unwrap();
        }
        // Single overlapping key at the end of a 512-write batch.
        t_rev
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut t4,
                &1022u64.to_be_bytes(),
                b"hit",
            )
            .unwrap();
        v.commit(t4, &mut d).unwrap();
        t_bytes
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut t3,
                &9001u64.to_be_bytes(),
                b"w3",
            )
            .unwrap();
        assert!(
            matches!(v.commit(t3, &mut d), Err(LimboError::SerializationFailure)),
            "expected SerializationFailure on single tail overlap in 512-key reverse-ordered batch"
        );

        // Case 3: span read [100..=200] vs 512 writes with single hit at 150 -> must conflict.
        let mut t5 = v.clock.begin().unwrap();
        t5.isolate(precision);
        let mut t6 = v.clock.begin().unwrap();
        v.keep_read(
            &mut t5,
            0,
            Some(&100u64.to_be_bytes()),
            Some(&200u64.to_be_bytes()),
        )
        .unwrap();
        for i in 500u64..1011 {
            t_bytes
                .put(&v.pool, &mut d, &v.clock, &mut t6, &i.to_be_bytes(), b"s")
                .unwrap();
        }
        t_bytes
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut t6,
                &150u64.to_be_bytes(),
                b"span-hit",
            )
            .unwrap();
        v.commit(t6, &mut d).unwrap();
        t_bytes
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut t5,
                &9002u64.to_be_bytes(),
                b"w5",
            )
            .unwrap();
        assert!(
            matches!(v.commit(t5, &mut d), Err(LimboError::SerializationFailure)),
            "expected SerializationFailure on span overlap inside 512-write sorted batch"
        );
    }

    /// AC-NS.2.1: Sorted per-tree SSI validation must compare both point reads and range spans
    /// using the tree's custom comparator (e.g. NOCASE) rather than raw byte order.
    #[test]
    fn nocase_sorted_ssi_validation_catches_point_and_span_conflicts() {
        fn nocase_key(i: u64) -> Vec<u8> {
            // Even keys upper-case, odd lower-case: raw byte order sorts all 'K' before all 'k',
            // while NOCASE order interleaves them numerically.
            if i.is_multiple_of(2) {
                format!("K{i:04}").into_bytes()
            } else {
                format!("k{i:04}").into_bytes()
            }
        }

        fn make_nocase_db() -> Versioned {
            Versioned::new(4096, 1, |_| {
                Box::new(|a: &[u8], b: &[u8]| {
                    a.to_ascii_lowercase()
                        .cmp(&b.to_ascii_lowercase())
                        .then_with(|| a.cmp(b))
                })
            })
            .unwrap()
            .with_validation(Validation::Precision)
        }

        let precision = Rules {
            validation: Some(Validation::Precision),
            waits: false,
            follows: false,
        };

        // 1. Point reads on 300 even ('K') keys vs 600 odd ('k') writes (+ optional K0298 hit).
        for overlap in [true, false] {
            let v = make_nocase_db();
            let mut d = Descender::new();
            let t = v.tree(0).unwrap();
            {
                let mut tx = v.clock.begin().unwrap();
                for i in 0u64..2000 {
                    t.put(&v.pool, &mut d, &v.clock, &mut tx, &nocase_key(i), b"v0")
                        .unwrap();
                }
                v.commit(tx, &mut d).unwrap();
            }

            let mut r = v.clock.begin().unwrap();
            r.isolate(precision);
            let mut w = v.clock.begin().unwrap();
            for i in 0u64..300 {
                assert!(t
                    .read(&v.pool, &mut d, &v.clock, &mut r, &nocase_key(i * 2))
                    .unwrap()
                    .is_some());
            }
            for i in 0u64..600 {
                t.put(
                    &v.pool,
                    &mut d,
                    &v.clock,
                    &mut w,
                    &nocase_key(i * 2 + 1),
                    b"w",
                )
                .unwrap();
            }
            if overlap {
                t.put(&v.pool, &mut d, &v.clock, &mut w, &nocase_key(298), b"hit")
                    .unwrap();
            }
            v.commit(w, &mut d).unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut r, &nocase_key(1999), b"r")
                .unwrap();
            let got = v.commit(r, &mut d);
            if overlap {
                assert!(
                    matches!(got, Err(LimboError::SerializationFailure)),
                    "missed point conflict on NOCASE tree: {got:?}"
                );
            } else {
                assert!(
                    got.is_ok(),
                    "false conflict on disjoint NOCASE point sets: {got:?}"
                );
            }
        }

        // 2. Span read [K0100, K0200] holds k0151 under NOCASE (though raw bytes sort 'k0151'
        //    after 'K0200'). 512 writes outside [1000..1512) + optional k0151 must conflict iff hit.
        for overlap in [true, false] {
            let v = make_nocase_db();
            let mut d = Descender::new();
            let t = v.tree(0).unwrap();
            {
                let mut tx = v.clock.begin().unwrap();
                for i in 0u64..2000 {
                    t.put(&v.pool, &mut d, &v.clock, &mut tx, &nocase_key(i), b"v0")
                        .unwrap();
                }
                v.commit(tx, &mut d).unwrap();
            }

            let mut r = v.clock.begin().unwrap();
            r.isolate(precision);
            let mut w = v.clock.begin().unwrap();
            v.keep_read(&mut r, 0, Some(&nocase_key(100)), Some(&nocase_key(200)))
                .unwrap();
            for i in 1000u64..1512 {
                t.put(&v.pool, &mut d, &v.clock, &mut w, &nocase_key(i), b"w")
                    .unwrap();
            }
            if overlap {
                t.put(&v.pool, &mut d, &v.clock, &mut w, &nocase_key(151), b"hit")
                    .unwrap();
            }
            v.commit(w, &mut d).unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut r, &nocase_key(1999), b"r")
                .unwrap();
            let got = v.commit(r, &mut d);
            if overlap {
                assert!(
                    matches!(got, Err(LimboError::SerializationFailure)),
                    "missed span conflict on NOCASE tree: {got:?}"
                );
            } else {
                assert!(
                    got.is_ok(),
                    "false conflict on disjoint NOCASE span: {got:?}"
                );
            }
        }
    }

    /// Wave-3 P4 (`CLAUDE.md §1, §3`): `RowidAllocator::leave_user` rejects active-user underflow
    /// with a typed `LimboError::InternalError` and leaves the shard count at `0`.
    #[test]
    fn w3_p4_rowid_allocator_leave_user_rejects_underflow() {
        let alloc = RowidAllocator::new();
        let err = alloc.leave_user(0).unwrap_err();
        assert!(
            matches!(err, LimboError::InternalError(_)),
            "expected typed InternalError on active_users underflow, got {err:?}"
        );
        assert_eq!(alloc.shards[0].state.load(Ordering::Acquire), 0);
        // Invalid out-of-range shard index also returns typed error.
        let oob = alloc.leave_user(alloc.shards.len()).unwrap_err();
        assert!(matches!(oob, LimboError::InternalError(_)));
    }

    /// Wave-3 P4 (`AC-NS.2.1`): cross-shard sole-user rewind refuses while another shard holds an
    /// active user, and rewinds back to baseline once every other shard drains to `0`.
    #[test]
    fn w3_p4_rowid_allocator_cross_shard_sole_user_rewind() {
        let alloc = RowidAllocator::new();
        assert!(
            alloc.shards.len() >= 2,
            "expected sharded RowidAllocator with >= 2 shards"
        );
        // Register owner on shard 0 and a concurrent user on distinct shard 1.
        alloc.shards[0].state.store(1, Ordering::Release);
        alloc.shards[1].state.store(1, Ordering::Release);
        alloc.ensure_initialized(Some(10));
        let baseline = alloc.capture_baseline();
        assert_eq!(alloc.allocate_cas(), Some((11, Some(10))));
        assert_eq!(alloc.max_rowid.load(Ordering::Acquire), 11);

        // Concurrent user on shard 1 blocks sole-user rewind.
        assert!(
            !alloc.try_exclusive_rewind_staying(0, baseline, None),
            "rewind must refuse while another shard holds an active user"
        );
        assert_eq!(alloc.max_rowid.load(Ordering::Acquire), 11);

        // Once shard 1 leaves, shard 0 is sole user across ALL shards and rewinds cleanly.
        alloc.leave_user(1).unwrap();
        alloc
            .try_exclusive_rewind_and_leave(0, baseline, true)
            .unwrap();
        assert_eq!(alloc.max_rowid.load(Ordering::Acquire), 10);
        assert_eq!(alloc.shards[0].state.load(Ordering::Acquire), 0);
        assert_eq!(alloc.shards[1].state.load(Ordering::Acquire), 0);
    }

    /// `AC-T1.8.6`, `T-T1.7.1`, `AC-NS.2.1`: no allocation hands out a rowid recorded before it
    /// began, while seeding, allocations, explicit rowids and committed rowids race, before and
    /// after a sole-user rewind back to unseeded.
    /// Do: per trial, on a fresh allocator, race a seeding allocator, an allocator taking rowids
    /// once seeded, an observer of explicit rowids and a committer of rowids (`i64::MIN`,
    /// negatives and `1..`), each registered as a user; then rewind the last user back to the
    /// largest committed rowid (unseeded where none was committed) and race once more.
    /// Expect: each allocated rowid is above every rowid whose recording ended before the
    /// allocation began, and above the seed; with nothing committed, the rewind unseeds.
    #[test]
    fn rowid_allocator_never_allocates_a_rowid_recorded_before_it_across_seeding_and_rewind() {
        // Enough trials for the recorders to land inside a seeding's sweep many times over.
        let trials = 400_usize;
        let explicit: Vec<i64> = [i64::MIN, -7, -1].into_iter().chain(1..=48).collect();
        let floor_of = |hi: &AtomicI64| hi.load(Ordering::SeqCst);
        for trial in 0..trials {
            let alloc = RowidAllocator::new();
            let commits = trial % 2 == 0;
            let seed = (trial % 3 == 0).then_some(-3_i64);
            let committed_hi = AtomicI64::new(i64::MIN);
            for round in 0..2 {
                let observed_hi = AtomicI64::new(i64::MIN);
                let start = std::sync::Barrier::new(4);
                let floor = || floor_of(&observed_hi).max(floor_of(&committed_hi));
                let shards: Vec<usize> = std::thread::scope(|s| {
                    let seeder = s.spawn(|| {
                        let shard = alloc.enter_user().unwrap();
                        start.wait();
                        let before = floor();
                        alloc.ensure_initialized(seed);
                        let base = alloc.allocate_block_cas(4).unwrap();
                        assert!(
                            base >= before && seed.is_none_or(|s| base >= s),
                            "trial {trial} round {round}: block after {base} reuses a recorded \
                             rowid (floor {before}, seed {seed:?})"
                        );
                        shard
                    });
                    let taker = s.spawn(|| {
                        let shard = alloc.enter_user().unwrap();
                        start.wait();
                        while !alloc.is_initialized() {
                            std::hint::spin_loop();
                        }
                        for _ in 0..explicit.len() {
                            let before = floor();
                            let (next, _) = alloc.allocate_cas().unwrap();
                            assert!(
                                next > before,
                                "trial {trial} round {round}: allocated {next}, recorded {before}"
                            );
                        }
                        shard
                    });
                    let observer = s.spawn(|| {
                        let shard = alloc.enter_user().unwrap();
                        start.wait();
                        for &rowid in &explicit {
                            alloc.observe_rowid_registered(shard, rowid);
                            observed_hi.fetch_max(rowid, Ordering::SeqCst);
                        }
                        shard
                    });
                    let committer = s.spawn(|| {
                        let shard = alloc.enter_user().unwrap();
                        start.wait();
                        if commits {
                            for &rowid in &explicit {
                                alloc.note_committed_rowid_on_shard(shard, rowid);
                                committed_hi.fetch_max(rowid, Ordering::SeqCst);
                            }
                        }
                        shard
                    });
                    [seeder, taker, observer, committer]
                        .into_iter()
                        .map(|h| h.join().unwrap())
                        .collect()
                });
                let (&last, rest) = shards.split_last().unwrap();
                for &shard in rest {
                    alloc.leave_user(shard).unwrap();
                }
                alloc
                    .try_exclusive_rewind_and_leave(last, RowidBaseline::Uninitialized, true)
                    .unwrap();
                assert_eq!(
                    alloc.is_initialized(),
                    commits || seed.is_some(),
                    "trial {trial} round {round}: a rewind with nothing committed unseeds"
                );
            }
        }
    }

    /// `AC-T1.8.6`, `T-T1.7.1`: a transaction that seeds the allocator reserving no rowid and
    /// rolls back leaves it unseeded.
    /// Do: on an empty table, reserve a block of `0` rowids, roll back; then insert `-10` and
    /// reserve one rowid.
    /// Expect: the reserved rowid is `-9`, one past `-10` (SQLite 3.54.1 `OP_NewRowid`).
    #[test]
    fn rowid_block_of_none_rolled_back_leaves_the_allocator_unseeded() {
        let v = db();
        let mut d = Descender::new();
        let mut empty = v.clock.begin().unwrap();
        v.init_and_next_rowid_block_for_txn(&mut empty, 0, None, 0)
            .unwrap();
        v.abort(empty, &mut d).unwrap();

        let mut txn = v.clock.begin().unwrap();
        v.observe_rowid_for_txn(&mut txn, 0, -10).unwrap();
        assert_eq!(
            v.try_next_rowid_block_for_txn(&mut txn, 0, 1).unwrap(),
            RowidTryAlloc::Uninitialized,
            "the rolled-back reservation of no rowid must leave the allocator unseeded"
        );
        let base = v
            .init_and_next_rowid_block_for_txn(&mut txn, 0, None, 1)
            .unwrap();
        assert_eq!(base.and_then(|b| b.checked_add(1)), Some(-9));
        v.abort(txn, &mut d).unwrap();
    }

    /// Wave-3 P4 (`AC-NS.2.1`): dropping an unfinalized `Txn` marks its transaction status aborted
    /// BEFORE releasing its `RowidAllocator` active-user registration, leaving zero leaked shard
    /// users so a subsequent sole-user rewind succeeds.
    #[test]
    fn w3_p4_txn_drop_aborts_status_before_releasing_rowid_allocator() {
        let v = Versioned::new(512, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b))).unwrap();
        let mut d = Descender::new();

        // Seed committed rowid = 100.
        let mut seed_tx = v.clock.begin().unwrap();
        v.observe_rowid_for_txn(&mut seed_tx, 0, 100).unwrap();
        v.tree(0)
            .unwrap()
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut seed_tx,
                &100i64.to_be_bytes(),
                b"v",
            )
            .unwrap();
        v.commit(seed_tx, &mut d).unwrap();

        // Begin an unfinalized transaction that allocates a rowid and drops without commit/abort.
        let dropped_id = {
            let mut abandoned = v.clock.begin().unwrap();
            let id = abandoned.id;
            let (next, _) = v
                .init_and_next_rowid_after_for_txn(&mut abandoned, 0, Some(100), None)
                .unwrap()
                .unwrap();
            assert_eq!(next, 101);
            id
        };
        assert_eq!(
            v.clock.resolve(dropped_id).unwrap(),
            Writer::Aborted,
            "dropped unfinalized Txn must resolve as Aborted"
        );

        // Verify all shards drained to 0 and a fresh sole user can exclusively rewind its own bump.
        let tree = v.tree(0).unwrap();
        let total_active: u64 = tree
            .rowid_alloc
            .shards
            .iter()
            .map(|s| s.state.load(Ordering::Acquire))
            .sum();
        assert_eq!(
            total_active, 0,
            "Txn::drop must release all RowidAllocator shard registrations"
        );
        let mut next_tx = v.clock.begin().unwrap();
        let (allocated, _) = v
            .init_and_next_rowid_after_for_txn(&mut next_tx, 0, Some(100), None)
            .unwrap()
            .unwrap();
        assert_eq!(allocated, 102);
        v.abort(next_tx, &mut d).unwrap();
        assert_eq!(
            tree.rowid_alloc.max_rowid.load(Ordering::Acquire),
            101,
            "sole-user abort after dropped Txn must rewind back to pre-txn baseline"
        );
    }

    /// AC-NS.2.1: the newest published commit reads without the publish gate. Do: hold the gate
    /// shared, as a parallel publisher does, with its commit allocated and not yet sealed in, and
    /// read from another thread. Expect: the read returns what was published before; once a seal
    /// folds the epoch in, it meets `at_publish`.
    #[test]
    fn published_reads_beside_a_publisher_holding_the_gate() {
        let clock = Clock::new(1 << 20);
        let before = clock.at_publish(|ts| ts);
        assert_eq!(clock.published(), before);
        let publishing = clock.publish_gate.read();
        let ts = clock.allocate_parallel_ts().unwrap();
        clock.epoch_dirty.store(true, Ordering::Release);
        let reader = &clock;
        let (tx, rx) = std::sync::mpsc::channel();
        let seen = std::thread::scope(|s| {
            s.spawn(move || tx.send(reader.published()));
            // A hang guard, not a timing assertion: a read that took the gate would wait on
            // `publishing` until it is dropped below.
            let seen = rx.recv_timeout(std::time::Duration::from_secs(60));
            drop(publishing);
            seen
        });
        assert_eq!(
            seen,
            Ok(before),
            "a commit still publishing is not published"
        );
        assert_eq!(clock.at_publish(|last| last), ts, "the seal folds it in");
        assert_eq!(clock.published(), ts);
    }

    /// AC-NS.2.1: a serialized commit is the newest committed from the moment its status reads
    /// committed. Do: under the exclusive publish lock, record a transaction's status committed at
    /// the next timestamp without moving `visible`, as a batch does before its last commit.
    /// Expect: `newest_committed` returns that timestamp while `published` still reads the one
    /// before; once `visible` moves, both agree.
    #[test]
    fn newest_committed_covers_a_commit_before_visible_moves_to_its_batch() {
        let clock = Clock::new(1 << 20);
        let mut txn = clock.begin().unwrap();
        let (guard, last) = clock.lock_publish_exclusive();
        let ts = last + 1;
        clock
            .mark_committed_status_raw(txn.id, txn.overflow.as_ref(), ts)
            .unwrap();
        assert_eq!(clock.published(), last, "visible has not moved");
        assert_eq!(
            clock.newest_committed(),
            ts,
            "a commit whose status reads committed is not missed"
        );
        clock.epoch_base.store(ts, Ordering::Release);
        clock.visible.store(ts, Ordering::Release);
        drop(guard);
        assert_eq!(clock.published(), ts);
        assert_eq!(clock.newest_committed(), ts);
        txn.finalized = true;
        let _ = clock.forget(&mut txn, false, true).unwrap();
    }

    /// T-T1.3.1: a reserved `Op::EpochSeal` stays unsettled, holding `durable_visible` below its
    /// epoch, until it is written and settled.
    #[test]
    fn a_reserved_seal_stays_unsettled_until_settled() {
        let clock = Clock::new(1 << 20);
        assert!(!clock.has_unsettled_seal());
        // Simulate a parallel epoch commit marking `epoch_dirty`.
        {
            let _shared = clock.publish_gate.read();
            let ts = clock.allocate_parallel_ts().unwrap();
            assert!(ts >= 2);
            clock.epoch_dirty.store(true, Ordering::Release);
        }
        assert!(clock.has_unsettled_seal());
        // Reserve the `Op::EpochSeal` timestamp (before disk write/fsync finishes).
        let mut flipped = 0;
        let (seal_ts, seal) = clock.seal_for_durable_flush(|_| flipped += 1).unwrap();
        assert_eq!(seal, Some((0, seal_ts)));
        assert_eq!(flipped, 1, "a fresh reservation runs its callback once");
        assert!(
            clock.has_unsettled_seal(),
            "a reserved seal stays unsettled until it is settled"
        );
        clock.advance_durable(seal_ts);
        assert!(
            clock.durable_published() < seal_ts,
            "durable_visible never passes an unsettled seal's epoch"
        );
        // Asking again returns the same reservation without running the callback.
        assert_eq!(
            clock.seal_for_durable_flush(|_| flipped += 1).unwrap(),
            (seal_ts, Some((0, seal_ts)))
        );
        assert_eq!(flipped, 1);
        clock.settle_seal(seal_ts);
        assert!(!clock.has_unsettled_seal());
        clock.advance_durable(seal_ts);
        assert_eq!(clock.durable_published(), seal_ts);
    }

    /// AC-T1.3.6 (rev6-v2 Blocker 1): an overflow transaction that wrote a row and is dropped
    /// unfinished leaves that row's head naming its id. Expect the id to keep resolving as
    /// aborted after reclaim, and the key to keep reading its committed value, rather than
    /// failing with an id the clock no longer knows.
    #[test]
    fn a_dropped_overflow_writer_leaves_its_rows_readable() {
        let v = Versioned::new(512, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Snapshot);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        {
            let mut init = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut init, b"k", b"v0")
                .unwrap();
            v.commit(init, &mut d).unwrap();
        }
        let max_slabs = status_max_slabs();
        let mut pins = Vec::with_capacity(max_slabs);
        for _ in 0..max_slabs {
            pins.push(v.clock.begin().unwrap());
            let rest = v
                .clock
                .begin_with_scratch(TxnScratch::new(v.clock.budget()))
                .unwrap();
            drop(rest);
        }

        let mut ov = v.clock.begin().unwrap();
        assert!(ov.overflow.is_some());
        let ov_id = ov.id;
        t.put(&v.pool, &mut d, &v.clock, &mut ov, b"k", b"dropped")
            .unwrap();
        drop(ov);
        v.clock.try_reclaim_status_slabs();
        assert_eq!(v.clock.resolve(ov_id).unwrap(), Writer::Aborted);

        let snap = v.clock.snapshot().unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &snap, b"k").unwrap(),
            Some(b"v0".to_vec())
        );
        v.clock.close(snap.start);
        drop(pins);
        v.clock.try_reclaim_status_slabs();

        let snap = v.clock.snapshot().unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &snap, b"k").unwrap(),
            Some(b"v0".to_vec())
        );
        v.clock.close(snap.start);
    }

    /// AC-T1.3.6 (v2-ring-pool-gate Blocker 1): force transactions into `OverflowStates` by
    /// pinning every status ring slab, hold an `op_workers` reclamation guard while committing and
    /// forgetting an overflow transaction, and also race concurrent overflow commits against
    /// readers. Expect the retired overflow entry to stay resolvable until the guard drops, then
    /// drain to zero on reclaim, and concurrent readers to see zero `InternalError`s.
    #[test]
    fn overflow_states_epoch_retire_keeps_concurrent_readers_resolvable_and_drains() {
        let v = Arc::new(
            Versioned::new(512, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
                .unwrap()
                .with_validation(Validation::Snapshot),
        );
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        {
            let mut init = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut init, b"k", b"v0")
                .unwrap();
            v.commit(init, &mut d).unwrap();
        }

        // Pin one open transaction in every ring slab so every subsequent transaction spills to
        // `OverflowStates`.
        let max_slabs = status_max_slabs();
        let mut pins = Vec::with_capacity(max_slabs);
        for _ in 0..max_slabs {
            pins.push(v.clock.begin().unwrap());
            let rest = v
                .clock
                .begin_with_scratch(TxnScratch::new(v.clock.budget()))
                .unwrap();
            drop(rest);
        }

        // 1. Deterministic epoch-pinning oracle: an active `op_workers` EpochGuard keeps a
        //    forgotten stamped overflow entry resolvable until the guard drops and reclaim runs.
        let op_guard = v.clock.op_workers.enter_reclaim_epoch().unwrap();
        let mut ov = v.clock.begin().unwrap();
        assert!(ov.overflow.is_some());
        let ov_id = ov.id;
        let ts = v.clock.commit(&ov, |_, _| Ok(())).unwrap();
        ov.finalized = true;
        let _ = v.clock.forget(&mut ov, false, true).unwrap();
        drop(ov);
        assert_eq!(
            v.clock.resolve_pinned(ov_id, &op_guard).unwrap(),
            Writer::Committed(ts),
            "retired overflow status must remain resolvable while an older EpochGuard is active"
        );
        drop(op_guard);
        v.clock.try_reclaim_status_slabs();
        assert!(
            v.clock.resolve(ov_id).is_err(),
            "retired overflow status must drain once every older EpochGuard has exited"
        );
        assert_eq!(
            v.clock
                .overflow
                .get()
                .unwrap()
                .count
                .load(Ordering::Acquire),
            0
        );

        // 2. Concurrent overflow commits + concurrent readers on the same hot key `b"k"`.
        let stop = Arc::new(AtomicBool::new(false));
        let reads = Arc::new(AtomicUsize::new(0));
        let start = Arc::new(std::sync::Barrier::new(3));
        let mut handles = Vec::new();
        for _ in 0..2 {
            let v = Arc::clone(&v);
            let t = t.clone();
            let stop = Arc::clone(&stop);
            let reads = Arc::clone(&reads);
            let start = Arc::clone(&start);
            handles.push(std::thread::spawn(move || {
                let mut rd = Descender::new();
                start.wait();
                while !stop.load(Ordering::Acquire) {
                    let snap = v.clock.snapshot().unwrap();
                    let val = t.get(&v.pool, &mut rd, &v.clock, &snap, b"k").unwrap();
                    assert!(val.is_some());
                    v.clock.close(snap.start);
                    reads.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }
        start.wait();
        for i in 0..512u64 {
            let mut w = v.clock.begin().unwrap();
            assert!(w.overflow.is_some());
            t.put(&v.pool, &mut d, &v.clock, &mut w, b"k", &i.to_le_bytes())
                .unwrap();
            v.commit(w, &mut d).unwrap();
        }
        stop.store(true, Ordering::Release);
        for h in handles {
            h.join().unwrap();
        }
        assert!(reads.load(Ordering::Acquire) > 0);
        v.clock.try_reclaim_status_slabs();
        assert_eq!(
            v.clock
                .overflow
                .get()
                .unwrap()
                .count
                .load(Ordering::Acquire),
            0
        );

        for pin in pins {
            v.abort(pin, &mut d).unwrap();
        }
    }

    /// AC-T1.3.6 (v2-ring-pool-gate Blocker 2): trigger a `Busy` spill from single-ID
    /// `Clock::begin()` across every ring slot, release and collect all pins, then run
    /// `begin_with_scratch()` and verify zero slabs are zombied (`occupied_slabs() == 0` after
    /// `collect()`, and subsequent `Clock::begin()` calls stay in `TxnStatusTable`, never
    /// spilling to `OverflowStates`).
    #[test]
    fn clock_begin_transient_busy_spills_never_zombie_status_slabs() {
        let v = Versioned::new(256, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Snapshot);
        let mut d = Descender::new();
        let max_slabs = status_max_slabs();
        let batch = (max_slabs / 2).clamp(1, 512);
        let mut done = 0usize;
        while done < max_slabs {
            let n = (max_slabs - done).min(batch);
            let mut pins = Vec::with_capacity(n);
            for _ in 0..n {
                pins.push(v.clock.begin().unwrap());
                let rest = v
                    .clock
                    .begin_with_scratch(TxnScratch::new(v.clock.budget()))
                    .unwrap();
                drop(rest);
            }
            for _ in 0..(max_slabs - n) {
                let filler = v
                    .clock
                    .begin_with_scratch(TxnScratch::new(v.clock.budget()))
                    .unwrap();
                drop(filler);
            }
            for pin in pins {
                let spill = v.clock.begin().unwrap();
                drop(pin);
                let _ = v.collect(&mut d).unwrap();
                let next = v
                    .clock
                    .begin_with_scratch(TxnScratch::new(v.clock.budget()))
                    .unwrap();
                drop(next);
                drop(spill);
            }
            done += n;
        }
        for _ in 0..4 {
            let _ = v.collect(&mut d).unwrap();
        }
        assert_eq!(
            v.clock.statuses.occupied_slabs(),
            0,
            "every status slab must reclaim cleanly with zero permanent zombies"
        );
        let fresh: Vec<_> = (0..STATUS_SLAB_LEN)
            .map(|_| v.clock.begin().unwrap())
            .collect();
        assert!(
            fresh.iter().all(|txn| txn.overflow.is_none()),
            "post-recovery begins must use the reclaimed status ring rather than OverflowStates"
        );
        drop(fresh);
        let _ = v.collect(&mut d).unwrap();
        assert_eq!(v.clock.statuses.occupied_slabs(), 0);
    }

    /// AC-NS.2.1 (v2-ring-pool-gate Blocker 3): verify `ShardedGate` enforces strict mutual
    /// exclusion between concurrent `read()` holders across threads and exclusive `write()`
    /// sections with zero races.
    #[test]
    fn sharded_gate_enforces_reader_writer_mutual_exclusion() {
        let gate = Arc::new(ShardedGate::new());
        let active_readers = Arc::new(AtomicUsize::new(0));
        let active_writers = Arc::new(AtomicUsize::new(0));
        let start = Arc::new(std::sync::Barrier::new(6));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let gate = Arc::clone(&gate);
            let active_readers = Arc::clone(&active_readers);
            let active_writers = Arc::clone(&active_writers);
            let start = Arc::clone(&start);
            handles.push(std::thread::spawn(move || {
                start.wait();
                for _ in 0..1_000 {
                    let _r = gate.read();
                    active_readers.fetch_add(1, Ordering::AcqRel);
                    assert_eq!(
                        active_writers.load(Ordering::Acquire),
                        0,
                        "reader entered while exclusive writer was active"
                    );
                    active_readers.fetch_sub(1, Ordering::AcqRel);
                }
            }));
        }
        for _ in 0..2 {
            let gate = Arc::clone(&gate);
            let active_readers = Arc::clone(&active_readers);
            let active_writers = Arc::clone(&active_writers);
            let start = Arc::clone(&start);
            handles.push(std::thread::spawn(move || {
                start.wait();
                for _ in 0..400 {
                    let _w = gate.write();
                    let prev_w = active_writers.fetch_add(1, Ordering::AcqRel);
                    assert_eq!(prev_w, 0, "two exclusive writers overlapped");
                    assert_eq!(
                        active_readers.load(Ordering::Acquire),
                        0,
                        "exclusive writer entered while readers were active"
                    );
                    active_writers.fetch_sub(1, Ordering::AcqRel);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(active_readers.load(Ordering::Acquire), 0);
        assert_eq!(active_writers.load(Ordering::Acquire), 0);
    }

    /// Commits `k = v0`; then a transaction puts `k` (or removes it, `remove`), taking the
    /// committed row into a head whose undo record keeps `v0`, and is dropped without commit or
    /// abort, its version left in the leaf.
    fn a_dropped_writer_over_a_committed_row(
        v: &Versioned,
        t: &VTree,
        d: &mut Descender,
        remove: bool,
    ) {
        let mut first = v.clock.begin().unwrap();
        t.put(&v.pool, d, &v.clock, &mut first, b"k", b"v0")
            .unwrap();
        v.commit(first, d).unwrap();
        let mut dropped = v.clock.begin().unwrap();
        let before = if remove {
            t.remove(&v.pool, d, &v.clock, &mut dropped, b"k")
        } else {
            t.put(&v.pool, d, &v.clock, &mut dropped, b"k", b"ABORTED")
        };
        assert_eq!(before.unwrap(), Some(b"v0".to_vec()));
        drop(dropped);
    }

    fn open_writers_of(t: &VTree, key: &[u8]) -> usize {
        t.heads(key).unwrap().open_writers.load(Ordering::Acquire)
    }

    /// Do: a transaction puts `k` after a dropped one changed its committed `v0`, and commits.
    /// Expect: the put given `v0` as the row before it, never refused as an internal error; the
    /// new value read after; and no writer left counted on `k`'s shard (AC-NS.2.1).
    #[test]
    fn a_put_over_a_dropped_writers_version_of_a_committed_row_takes_the_committed_one() {
        for remove in [false, true] {
            let v = db();
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            a_dropped_writer_over_a_committed_row(&v, &t, &mut d, remove);
            let mut w = v.clock.begin().unwrap();
            assert_eq!(
                t.put(&v.pool, &mut d, &v.clock, &mut w, b"k", b"v1")
                    .unwrap(),
                Some(b"v0".to_vec()),
                "remove={remove}"
            );
            v.commit(w, &mut d).unwrap();
            assert_eq!(open_writers_of(&t, b"k"), 0, "remove={remove}");
            let reader = v.clock.begin().unwrap();
            assert_eq!(
                t.get(&v.pool, &mut d, &v.clock, &reader.snapshot(), b"k")
                    .unwrap(),
                Some(b"v1".to_vec()),
                "remove={remove}"
            );
        }
    }

    /// Do: a READ COMMITTED transaction locks `k` after a dropped one changed its committed
    /// `v0`, and commits without changing it. Expect: the lock held on `v0` (no commit since the
    /// statement saw it), and `v0` read after: the dropped writer's value never made a committed
    /// row (AC-NS.2.1, T-PG.15.1).
    #[test]
    fn a_lock_over_a_dropped_writers_version_of_a_committed_row_keeps_the_committed_one() {
        for remove in [false, true] {
            let v = db();
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            a_dropped_writer_over_a_committed_row(&v, &t, &mut d, remove);
            let mut locker = v.clock.begin().unwrap();
            locker.isolate(Rules {
                validation: Some(Validation::Snapshot),
                waits: true,
                follows: true,
            });
            let seen = locker.snapshot().start;
            assert_eq!(
                t.lock(&v.pool, &mut d, &v.clock, &mut locker, b"k", seen)
                    .unwrap(),
                Locked::Held,
                "remove={remove}"
            );
            v.commit(locker, &mut d).unwrap();
            assert_eq!(open_writers_of(&t, b"k"), 0, "remove={remove}");
            let reader = v.clock.begin().unwrap();
            assert_eq!(
                t.get(&v.pool, &mut d, &v.clock, &reader.snapshot(), b"k")
                    .unwrap(),
                Some(b"v0".to_vec()),
                "remove={remove}"
            );
        }
    }

    /// Do: collect after a dropped transaction changed `k`'s committed `v0`, then remove `k`.
    /// Expect: the collection puts `v0` back in the leaf and takes the dropped writer's count off
    /// `k`'s shard (one before, none after), `v0` read, and the remove given `v0` (AC-NS.2.1).
    #[test]
    fn collection_puts_back_the_committed_row_under_a_dropped_writers_version() {
        for remove in [false, true] {
            let v = db();
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            a_dropped_writer_over_a_committed_row(&v, &t, &mut d, remove);
            assert_eq!(open_writers_of(&t, b"k"), 1, "remove={remove}");
            v.collect(&mut d).unwrap();
            assert_eq!(open_writers_of(&t, b"k"), 0, "remove={remove}");
            let reader = v.clock.begin().unwrap();
            assert_eq!(
                t.get(&v.pool, &mut d, &v.clock, &reader.snapshot(), b"k")
                    .unwrap(),
                Some(b"v0".to_vec()),
                "remove={remove}"
            );
            let mut w = v.clock.begin().unwrap();
            assert_eq!(
                t.remove(&v.pool, &mut d, &v.clock, &mut w, b"k").unwrap(),
                Some(b"v0".to_vec()),
                "remove={remove}"
            );
            v.commit(w, &mut d).unwrap();
        }
    }

    /// Do: a READ COMMITTED transaction that saw `k1` and `k2` at its start locks both after a
    /// later commit changed `k1` and deleted `k2`, the delete moved by collection to the
    /// graveyard; locking `k1` moves its start past that delete. Expect: `k1` moved, and `k2`
    /// reported gone (`Locked::Moved { removed: true }`), never an internal error (T-PG.15.1).
    #[test]
    fn a_lock_after_a_follow_finds_the_graveyard_delete_its_statement_saw_past() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut first = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut first, b"k1", b"a")
            .unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut first, b"k2", b"b")
            .unwrap();
        v.commit(first, &mut d).unwrap();
        let mut epq = v.clock.begin().unwrap();
        epq.isolate(Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: true,
        });
        let seen = epq.snapshot().start;
        let mut other = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut other, b"k1", b"a2")
            .unwrap();
        assert_eq!(
            t.remove(&v.pool, &mut d, &v.clock, &mut other, b"k2")
                .unwrap(),
            Some(b"b".to_vec())
        );
        v.commit(other, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        assert_eq!(
            t.lock(&v.pool, &mut d, &v.clock, &mut epq, b"k1", seen)
                .unwrap(),
            Locked::Moved { removed: false }
        );
        assert!(epq.start > seen, "locking k1 followed the newer commit");
        assert_eq!(
            t.lock(&v.pool, &mut d, &v.clock, &mut epq, b"k2", seen)
                .unwrap(),
            Locked::Moved { removed: true }
        );
        v.abort(epq, &mut d).unwrap();
    }

    /// Do: a reader whose snapshot holds `k = v0` asks for `k` checking for unsealed commits
    /// (an autocommit blind write's probe) after a later commit deleted `k` and another
    /// transaction then put it again, that one still open and, second time, dropped; the delete
    /// kept as the new version's undo record, or moved first by collection to the graveyard.
    /// Expect: told a newer commit exists (`NewerCommitted`) every time, never `v0` as found
    /// (AC-NS.2.1).
    #[test]
    fn a_checked_read_under_another_writers_version_reports_the_newer_commit_beneath() {
        for (drop_writer, evacuate_to_graveyard) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let v = db();
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut first = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut first, b"k", b"v0")
                .unwrap();
            v.commit(first, &mut d).unwrap();
            let reader = v.clock.begin().unwrap();
            let mut del = v.clock.begin().unwrap();
            t.remove(&v.pool, &mut d, &v.clock, &mut del, b"k").unwrap();
            v.commit(del, &mut d).unwrap();
            if evacuate_to_graveyard {
                v.collect(&mut d).unwrap();
            }
            assert_eq!(
                t.graveyard_has_newer_delete(b"k", reader.snapshot().start),
                evacuate_to_graveyard,
                "drop_writer={drop_writer} evacuate_to_graveyard={evacuate_to_graveyard}"
            );
            let mut open = v.clock.begin().unwrap();
            assert_eq!(
                t.put(&v.pool, &mut d, &v.clock, &mut open, b"k", b"new")
                    .unwrap(),
                None
            );
            let open = if drop_writer {
                drop(open);
                None
            } else {
                Some(open)
            };
            let snap = reader.snapshot();
            let ctx = GetIntoCtx {
                pool: &v.pool,
                clock: &v.clock,
                snap: &snap,
                check_unsealed: true,
            };
            assert_eq!(
                t.get_into_checked(ctx, &mut d, b"k", &mut Vec::new())
                    .unwrap(),
                GetIntoState::NewerCommitted,
                "drop_writer={drop_writer} evacuate_to_graveyard={evacuate_to_graveyard}"
            );
            if let Some(open) = open {
                v.abort(open, &mut d).unwrap();
            }
        }
    }

    /// Do: a transaction whose snapshot began before `k`'s first commit removes `k` after
    /// another transaction changed that commit (a put, or a remove) and was dropped without
    /// commit or abort. Expect: refused as a write-write conflict (the commit beneath the dropped
    /// writer's version is newer than its snapshot: first committer wins), never `Ok(None)` as
    /// if no row had been committed there (AC-NS.2.1).
    #[test]
    fn a_remove_under_a_dropped_writers_version_of_a_newer_commit_is_refused() {
        for remove in [false, true] {
            let v = db();
            let t = v.tree(0).unwrap();
            let mut d = Descender::new();
            let mut late = v.clock.begin().unwrap();
            a_dropped_writer_over_a_committed_row(&v, &t, &mut d, remove);
            assert!(
                matches!(
                    t.remove(&v.pool, &mut d, &v.clock, &mut late, b"k"),
                    Err(LimboError::WriteWriteConflict)
                ),
                "remove={remove}"
            );
            v.abort(late, &mut d).unwrap();
        }
    }

    /// Do: a READ COMMITTED transaction locks `k` (held: no commit since its statement saw
    /// `v0`), takes a savepoint, puts `k = v1`, and rolls back to the savepoint. Expect: the
    /// rollback succeeds, never refused as a row changed before the savepoint with no change of
    /// it; `k` reads `v0` to the transaction, and to a reader after it commits (AC-NS.2.1,
    /// T-PG.15.1).
    #[test]
    fn a_rollback_to_a_savepoint_after_a_held_lock_restores_the_locked_row() {
        let v = db();
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut first = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut first, b"k", b"v0")
            .unwrap();
        v.commit(first, &mut d).unwrap();
        let mut locker = v.clock.begin().unwrap();
        locker.isolate(Rules {
            validation: Some(Validation::Snapshot),
            waits: true,
            follows: true,
        });
        let seen = locker.snapshot().start;
        assert_eq!(
            t.lock(&v.pool, &mut d, &v.clock, &mut locker, b"k", seen)
                .unwrap(),
            Locked::Held
        );
        let sp = locker.savepoint();
        t.put(&v.pool, &mut d, &v.clock, &mut locker, b"k", b"v1")
            .unwrap();
        v.rollback_to(&mut locker, sp, &mut d).unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &locker.newest(), b"k")
                .unwrap(),
            Some(b"v0".to_vec())
        );
        v.commit(locker, &mut d).unwrap();
        let reader = v.clock.begin().unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &reader.snapshot(), b"k")
                .unwrap(),
            Some(b"v0".to_vec())
        );
    }
}

#[cfg(test)]
mod whole_tree_reads {
    use super::*;

    /// `AC-NS.2.5`: drop a tree while an operation epoch is held, so its slot retires but can't be
    /// reclaimed yet; expect `has_pending_drops` true for the retired slot alone (collection must
    /// still run for it), and false once the epoch ends and the slot is reclaimed.
    #[test]
    fn a_retired_slot_awaiting_its_epoch_is_a_pending_drop() {
        let v = Versioned::new(64, 2, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b))).unwrap();
        let epoch = v.clock.op_workers.enter_reclaim_epoch().unwrap();
        v.drop_tree(1).unwrap();
        assert_eq!(v.pending_drop_count.load(Ordering::Acquire), 0);
        assert!(
            v.trees.pending_retired_count() > 0,
            "the held epoch keeps the slot"
        );
        assert!(
            v.has_pending_drops(),
            "a retired slot is still owed a collection"
        );
        drop(epoch);
        v.reclaim_dropped_trees().unwrap();
        assert_eq!(v.trees.pending_retired_count(), 0);
        assert!(!v.has_pending_drops());
    }

    fn bytes_order() -> Versioned {
        Versioned::new(4096, 66, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Precision)
    }

    fn precision() -> Rules {
        Rules {
            validation: Some(Validation::Precision),
            waits: false,
            follows: false,
        }
    }

    /// `AC-NS.2.1`: read tree `3` whole, then empty the reads for reuse. Expect tree `3` no longer
    /// whole (mask and set emptied, the set's room kept and counted in the buffers' bytes), a
    /// narrow read of it kept again, and every byte the reads took given back once the
    /// transaction ends.
    #[test]
    fn emptied_reads_forget_whole_trees_and_give_back_their_charge() {
        let v = bytes_order();
        let mut d = Descender::new();
        let held = v.clock.budget().held();
        let mut r = v.clock.begin().unwrap();
        r.isolate(precision());
        v.keep_read(&mut r, 3, None, None).unwrap();
        assert!(r.reads.whole(3));
        let room = r.reads.whole_trees.capacity();
        assert!(room > 0);
        r.reads.clear();
        assert!(!r.reads.whole(3), "emptied reads hold no whole tree");
        assert_eq!(r.reads.whole_mask, 0);
        assert!(r.reads.whole_trees.is_empty());
        assert_eq!(r.reads.whole_trees.capacity(), room, "room kept for reuse");
        assert!(r.reads.capacity_bytes() >= whole_set_bytes(room));
        v.keep_point(&mut r, 3, b"k").unwrap();
        assert_eq!(
            r.reads.points.len(),
            1,
            "a narrow read of tree 3 is kept again"
        );
        v.abort(r, &mut d).unwrap();
        assert_eq!(
            v.clock.budget().held(),
            held,
            "the reads' charge given back"
        );
    }

    /// `AC-NS.2.1`: under SSI with a reader open, a transaction reads tree 3 whole, writes a row
    /// and commits keeping its scratch, three rounds over one scratch. Expect the kept commit to
    /// hold the whole-tree span but no whole-tree set (capacity 0), the scratch to keep the set
    /// emptied with its room, and the budget's holding the same after each round once the reader
    /// is gone and a later commit prunes what was kept for it.
    #[test]
    fn an_ssi_commit_pools_its_whole_tree_set_in_the_scratch_not_the_kept_commit() {
        let _global = crate::storage::versioned::memory::test_global_memory_lock();
        let v = Versioned::new(4096, 4, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Ssi);
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut scratch = Some(TxnScratch::new(v.clock.budget()));
        let mut held_after = Vec::new();
        for _ in 0..3 {
            let reader = v.clock.begin().unwrap();
            let mut w = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
            v.keep_read(&mut w, 3, None, None).unwrap();
            assert!(w.reads.whole(3));
            t.put(&v.pool, &mut d, &v.clock, &mut w, b"k", b"v")
                .unwrap();
            let (_, kept_scratch) = v
                .commit_logged_returning_scratch(w, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
                .unwrap();
            let kept_scratch = kept_scratch.unwrap();
            assert!(
                kept_scratch.reads.whole_trees.capacity() > 0,
                "the whole-tree set's room went back to the scratch"
            );
            assert!(kept_scratch.reads.whole_trees.is_empty());
            {
                let recent = v.recent.read();
                assert!(
                    recent.iter().any(|c| !c.reads.spans.is_empty()),
                    "the whole-tree span kept for the reader"
                );
                assert!(recent.iter().all(|c| c.reads.whole_trees.capacity() == 0));
            }
            v.abort(reader, &mut d).unwrap();
            let mut later = v.clock.begin().unwrap();
            t.put(&v.pool, &mut d, &v.clock, &mut later, b"j", b"v")
                .unwrap();
            v.commit(later, &mut d).unwrap();
            v.collect(&mut d).unwrap();
            held_after.push(v.clock.budget().held());
            scratch = Some(kept_scratch);
        }
        assert!(
            held_after.windows(2).all(|w| w[0] == w[1]),
            "the budget's holding drifted: {held_after:?}"
        );
        let with_scratch = v.clock.budget().held();
        drop(scratch);
        assert!(v.clock.budget().held() <= with_scratch);
    }

    /// `AC-NS.2.1`: a walk kept as a span from the least key to `m`, then one from `m` to the
    /// greatest. Expect the two joined into one span of the whole tree, the tree whole, and a
    /// later point read of it not kept.
    #[test]
    fn two_partial_spans_joined_to_both_ends_read_the_whole_tree() {
        let v = bytes_order();
        let mut d = Descender::new();
        let mut r = v.clock.begin().unwrap();
        r.isolate(precision());
        v.keep_read(&mut r, 3, None, Some(b"m")).unwrap();
        assert!(!r.reads.whole(3), "half a tree is not the whole");
        v.keep_read(&mut r, 3, Some(b"m"), None).unwrap();
        assert!(r.reads.whole(3));
        assert_eq!(r.reads.spans.len(), 1, "the walk joined into one span");
        assert!(r
            .reads
            .spans
            .iter()
            .all(|s| s.tree == 3 && s.from.is_none() && s.to.is_none()));
        v.keep_point(&mut r, 3, b"z").unwrap();
        assert!(r.reads.points.is_empty(), "the whole tree stands for it");
        v.abort(r, &mut d).unwrap();
    }

    /// `AC-NS.2.1`: tree `65` read whole, then tree `1` (sharing its mask bit) read row by row
    /// past the budget. Expect tree `1` escalated to its own whole span beside tree `65`'s, both
    /// whole, no point of tree `1` left and no read lost.
    #[test]
    fn escalating_tree_1_beside_whole_tree_65_keeps_both_whole() {
        let v = Versioned::new(4096, 66, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b)))
            .unwrap()
            .with_validation(Validation::Precision)
            .with_budget(64 * 1024);
        let mut d = Descender::new();
        let mut r = v.clock.begin().unwrap();
        r.isolate(precision());
        v.keep_read(&mut r, 65, None, None).unwrap();
        let point = point_bytes(&[0, 0]);
        let room = v.clock.budget().limit() - v.clock.budget().held();
        let filler_rows = usize::try_from((room - 8 * point) / point).unwrap();
        let filler = v
            .clock
            .budget
            .reserve("test filler", filler_rows * usize::try_from(point).unwrap())
            .unwrap();
        for k in 0..4096u16 {
            v.keep_point(&mut r, 1, &k.to_be_bytes()).unwrap();
        }
        v.clock.budget.release(filler);
        assert!(r.reads.whole(1), "tree 1 escalated");
        assert!(r.reads.whole(65), "tree 65 still whole");
        assert!(r.reads.points.iter().all(|(t, _)| *t != 1));
        let whole_spans: Vec<u64> = r
            .reads
            .spans
            .iter()
            .filter(|s| s.from.is_none() && s.to.is_none())
            .map(|s| s.tree)
            .collect();
        assert_eq!(whole_spans, vec![65, 1]);
        assert!(!r.reads.lost);
        v.abort(r, &mut d).unwrap();
    }

    /// `AC-NS.2.1`: mark trees `65, 129, …` (each `1 + 64k`, all sharing tree `1`'s `tree & 63`
    /// bit) whole, expect tree `1` still read narrowly, each of its kept reads probed at most
    /// once whether 4 or 16,384 colliding trees are whole, and every one of its reads kept.
    #[test]
    fn a_tree_read_whole_never_stands_for_one_sharing_its_bit_and_costs_one_probe() {
        let v = bytes_order();
        let mut d = Descender::new();
        for colliding in [4u64, 64, 1024, 16_384] {
            let mut r = v.clock.begin().unwrap();
            r.isolate(precision());
            for k in 1..=colliding {
                v.keep_read(&mut r, 1 + 64 * k, None, None).unwrap();
            }
            assert!(r.reads.whole(65), "tree 65 was read whole");
            assert!(r.reads.whole(1 + 64 * colliding));
            assert!(!r.reads.whole(1), "tree 1 shares 65's bit, not its read");
            let before = r
                .reads
                .whole_probes
                .load(std::sync::atomic::Ordering::Relaxed);
            let reads = 1_000u64;
            for i in 0..reads {
                v.keep_point(&mut r, 1, &i.to_be_bytes()).unwrap();
            }
            assert_eq!(
                r.reads
                    .whole_probes
                    .load(std::sync::atomic::Ordering::Relaxed)
                    - before,
                reads,
                "one probe per kept read with {colliding} colliding trees whole"
            );
            let kept = r.reads.points.iter().filter(|(t, _)| *t == 1).count();
            assert_eq!(kept, 1_000, "every read of tree 1 kept");
            v.abort(r, &mut d).unwrap();
        }
    }

    /// `AC-NS.2.1`: an index build's interleaved walk (a source-table row span, then an index
    /// probe span, a million times) keeps each read with at most one probe of the whole-tree
    /// set, never a pass over the spans already kept (the quadratic stall of `pgbench -i`).
    #[test]
    fn a_million_interleaved_spans_cost_at_most_one_probe_each() {
        let v = bytes_order();
        let mut d = Descender::new();
        let mut r = v.clock.begin().unwrap();
        r.isolate(precision());
        let rows = 1_000_000u64;
        for i in 0..rows {
            let from = i.to_be_bytes();
            let to = (i + 1).to_be_bytes();
            v.keep_read(&mut r, 0, Some(&from), Some(&to)).unwrap();
            v.keep_read(&mut r, 1, Some(&to), Some(&to)).unwrap();
        }
        assert!(
            r.reads
                .whole_probes
                .load(std::sync::atomic::Ordering::Relaxed)
                <= 2 * rows,
            "at most one probe per kept read: {}",
            r.reads
                .whole_probes
                .load(std::sync::atomic::Ordering::Relaxed)
        );
        assert!(!r.reads.lost, "every read stands for what was read");
        v.abort(r, &mut d).unwrap();
    }

    /// `AC-NS.2.1`: tree `65` read whole and tree `1` read at one key; another transaction's
    /// commit changes that key; expect the reader's commit refused (the colliding whole read never
    /// absorbs tree `1`'s), and a disjoint change to tree `65`'s neighbour committing alone.
    #[test]
    fn a_whole_read_of_tree_65_keeps_validation_of_tree_1() {
        let v = bytes_order();
        let mut d = Descender::new();
        let t1 = v.tree(1).unwrap();
        let t0 = v.tree(0).unwrap();
        {
            let mut tx = v.clock.begin().unwrap();
            t1.put(&v.pool, &mut d, &v.clock, &mut tx, b"k1", b"v0")
                .unwrap();
            v.commit(tx, &mut d).unwrap();
        }
        let mut r = v.clock.begin().unwrap();
        r.isolate(precision());
        v.keep_read(&mut r, 65, None, None).unwrap();
        assert!(t1
            .read(&v.pool, &mut d, &v.clock, &mut r, b"k1")
            .unwrap()
            .is_some());
        let mut w = v.clock.begin().unwrap();
        t1.put(&v.pool, &mut d, &v.clock, &mut w, b"k1", b"v1")
            .unwrap();
        v.commit(w, &mut d).unwrap();
        t0.put(&v.pool, &mut d, &v.clock, &mut r, b"x", b"y")
            .unwrap();
        let got = v.commit(r, &mut d);
        assert!(
            matches!(got, Err(LimboError::SerializationFailure)),
            "tree 1's read conflict must survive tree 65's whole read: {got:?}"
        );
    }

    /// `AC-NS.2.1`: an index build (`validate_fully`) reads its source table whole; a concurrent
    /// commit adds a row to it; expect the build's commit refused.
    #[test]
    fn an_index_build_reading_its_table_whole_is_refused_beside_a_new_row() {
        let v = bytes_order();
        let mut d = Descender::new();
        let source = v.tree(1).unwrap();
        let index = v.tree(2).unwrap();
        {
            let mut tx = v.clock.begin().unwrap();
            for i in 0u64..64 {
                source
                    .put(&v.pool, &mut d, &v.clock, &mut tx, &i.to_be_bytes(), b"v")
                    .unwrap();
            }
            v.commit(tx, &mut d).unwrap();
        }
        let mut build = v.clock.begin().unwrap();
        build.isolate(Rules {
            validation: Some(Validation::Snapshot),
            waits: false,
            follows: false,
        });
        build.validate_fully();
        v.keep_read(&mut build, 1, None, None).unwrap();
        assert!(build.reads.whole(1));
        let mut w = v.clock.begin().unwrap();
        source
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut w,
                &99u64.to_be_bytes(),
                b"new",
            )
            .unwrap();
        v.commit(w, &mut d).unwrap();
        index
            .put(&v.pool, &mut d, &v.clock, &mut build, b"ix", b"")
            .unwrap();
        let got = v.commit(build, &mut d);
        assert!(
            matches!(got, Err(LimboError::SerializationFailure)),
            "a build that read its table whole must see the concurrent row: {got:?}"
        );
    }
}

#[cfg(test)]
mod kept_write_sets {
    use super::*;

    /// `CLAUDE.md §2`, §16.6: a transaction holds 500 deltas on each of two escrowed rows. Expect
    /// its write set to keep the two rows in a buffer of two: a kept commit holds no more than it
    /// is charged for ([`KeptWrites::heap_bytes`]).
    #[test]
    fn many_deltas_on_few_rows_keep_a_write_set_of_the_rows() {
        let v = Versioned::new(64, 1, |_| Box::new(|a: &[u8], b: &[u8]| a.cmp(b))).unwrap();
        v.enable_escrow(4).unwrap();
        for key in [b"A", b"B"] {
            v.register_escrow_column(0, key, 1, IntDomain::Int8, Some(100))
                .unwrap()
                .unwrap();
        }
        let mut txn = v.clock.begin().unwrap();
        for _ in 0..500 {
            for key in [b"A", b"B"] {
                let delta = EscrowDelta {
                    delta: 1,
                    min_bound: None,
                    max_bound: None,
                    where_min: None,
                    where_max: None,
                };
                v.escrow_add(&mut txn, 0, key, 1, delta).unwrap();
            }
        }
        match v.sorted_write_set(&txn).unwrap() {
            KeptWrites::Many(w) => assert_eq!((w.len(), w.capacity()), (2, 2)),
            _ => panic!("two rows keep a write set of two"),
        }
        let mut d = Descender::new();
        v.abort(txn, &mut d).unwrap();
    }
}
