//! Lockless epoch-pinned [`TreeTable`], 128-byte cache-line-isolated [`WorkerSlot`] watermarks,
//! and lock-free bounded [`TxnStatusTable`] (`docs/CONCURRENCY_DESIGN.md`, Phase 1 Item 1.1).
//!
//! # Memory-Ordering Contract (`EpochGuard::enter` vs `WorkerTable::gc_snapshot`)
//!
//! `WorkerTable::gc_snapshot` MUST load `visible` and `global_epoch` and issue
//! [`asymmetric_gc_barrier`] **BEFORE** scanning any [`WorkerSlot`]. Conversely,
//! [`EpochGuard::enter`] publishes the initial `(epoch, snap_ts)` into the worker's private cache
//! line, issues `fence(SeqCst)`, and then reads the final `(epoch, snap_ts)` from
//! `(global_epoch, visible)`:
//!
//! - If GC's `SeqCst` barrier precedes `enter`'s `SeqCst` fence in the total `SeqCst` order, GC's
//!   `visible` / `global_epoch` loads precede `enter`'s post-fence loads, so
//!   `gc.visible <= guard.snap_ts` and `gc.global_epoch <= guard.epoch`.
//! - If `enter`'s `SeqCst` fence precedes GC's `SeqCst` barrier, `enter`'s pre-fence stores to
//!   `(slot.epoch, slot.snap_ts)` are observed by GC's post-barrier scan (or a later monotonic
//!   refinement `<= guard`'s returned values), so `gc.low_watermark <= guard.snap_ts` and
//!   `gc.min_active_epoch <= guard.epoch`.
//!
//! In every interleaving, GC can never compute a watermark higher than any live [`EpochGuard`]'s
//! snapshot timestamp or reclamation epoch.
//!
//! Steam pruning ([`WorkerTable::open_starts`]) keeps versions for each *exact* published
//! timestamp, so `<=` is not enough there: a snapshot is returned only once the value stored
//! before the fence equals the value `visible` holds after it ([`publish_stable`]). A GC scan that
//! misses that store loaded `vis <= snap_ts` before its barrier, and one that sees it keeps
//! `snap_ts` itself.

use crate::error::LimboError;
use crate::sync::atomic::{self, AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use crate::sync::{Mutex, OnceLock};
use crate::Result;
use std::marker::PhantomData;

/// Stores `first` into `pin`, then republishes the newest `visible` until the value stored before
/// a `SeqCst` fence is the value `visible` holds after it, and returns that stable timestamp
/// (`None` once `visible` reaches [`TS_UNPINNED`]).
///
/// Bound: every extra pass is caused by a commit that advanced the monotone `visible`, so the
/// passes never exceed the commits published during the call and end at [`TS_UNPINNED`] at most.
fn publish_stable(pin: &AtomicU64, visible: &AtomicU64, first: u64) -> Option<u64> {
    let mut ts = first;
    loop {
        pin.store(ts, Ordering::Release);
        atomic::fence(Ordering::SeqCst);
        let now = visible.load(Ordering::Acquire);
        if now == ts {
            return Some(ts);
        }
        if now == TS_UNPINNED {
            return None;
        }
        ts = now;
    }
}

/// Wait-free 1-pass snapshot publisher under high commit rates: when `visible` advances during the
/// Dekker fence and no Steam window overlapped, publishing `ts1` once is already sound for every
/// `gc_snapshot` watermark (scans before the first fence saw `vis <= ts1`, scans after saw
/// `pin >= ts0 <= ts1`, and future Steam compactions see `pin == ts1`). Falls back to
/// [`publish_stable`] whenever a Steam window overlaps.
#[inline]
fn publish_snapshot(
    pin: &AtomicU64,
    visible: &AtomicU64,
    steam: &SteamWindows,
    first: u64,
) -> Option<u64> {
    let gen0 = steam.generation();
    pin.store(first, Ordering::Release);
    atomic::fence(Ordering::SeqCst);
    let ts1 = visible.load(Ordering::Acquire);
    if ts1 == TS_UNPINNED {
        return None;
    }
    if ts1 == first {
        return Some(first);
    }
    pin.store(ts1, Ordering::Release);
    atomic::fence(Ordering::SeqCst);
    if steam.quiet_since(gen0) {
        return Some(ts1);
    }
    publish_stable(pin, visible, ts1)
}

/// Steam windows (a compaction under [`WorkerTable::enter_steam_window`], or an
/// [`WorkerTable::open_starts`] scan): how many are open, and a generation every window's entry
/// and exit bumps. A count can't cancel out the way one odd/even epoch does when two windows
/// overlap, so a publish that sees no window open and an unchanged generation overlapped none.
struct SteamWindows {
    open: PaddedAtomicUsize,
    generation: PaddedAtomicU64,
}

impl SteamWindows {
    fn new() -> Self {
        Self {
            open: PaddedAtomicUsize(AtomicUsize::new(0)),
            generation: PaddedAtomicU64(AtomicU64::new(0)),
        }
    }

    fn enter(&self) -> SteamEpochGuard<'_> {
        self.open.0.fetch_add(1, Ordering::SeqCst);
        self.generation.0.fetch_add(1, Ordering::SeqCst);
        SteamEpochGuard { windows: self }
    }

    fn generation(&self) -> u64 {
        self.generation.0.load(Ordering::Acquire)
    }

    /// No window is open and none opened or closed since `generation` was read.
    fn quiet_since(&self, generation: u64) -> bool {
        self.open.0.load(Ordering::Acquire) == 0 && self.generation() == generation
    }
}

/// Power-of-two cache-line shard count derived from host hardware parallelism.
fn worker_shard_count() -> usize {
    std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .next_power_of_two()
}

/// Sentinel stored in [`WorkerSlot`] timestamp fields when no snapshot is pinned.
/// Valid snapshot timestamps lie strictly in `0..TS_UNPINNED`.
pub const TS_UNPINNED: u64 = u64::MAX;

/// Sentinel stored in [`WorkerSlot`] epoch fields and uninitialized drop/retire epochs.
/// Valid reclamation epochs lie strictly in `0..EPOCH_UNPINNED`.
pub const EPOCH_UNPINNED: u64 = u64::MAX;

/// Status word in [`TxnStatusTable`] encoding an in-flight transaction.
pub const STATUS_OPEN: u64 = 0;

/// Status word in [`TxnStatusTable`] encoding an unallocated slot (`TxnStatus::Unknown`).
pub const STATUS_EMPTY: u64 = u64::MAX.saturating_sub(1);

/// Status word in [`TxnStatusTable`] encoding an aborted transaction.
pub const STATUS_ABORTED: u64 = u64::MAX;

/// Set beside the commit timestamp in a status word from [`TxnStatusTable::commit_pending`] until
/// [`TxnStatusTable::release_committed`] clears it, so each pending commit is released once.
/// Valid commit timestamps lie strictly in `1..STATUS_PENDING_BIT`.
pub const STATUS_PENDING_BIT: u64 = 1 << 62;

/// Number of power-of-two segment buckets in [`TreeTable`], matching `u64::BITS` (64).
const TREE_BUCKETS: usize = 64;

/// Number of doubling segment buckets in [`WorkerTable`] (`initial_cap * 2^31` ceiling).
const WORKER_BUCKETS: usize = 32;

const TREE_EMPTY: u8 = 0;
const TREE_INITIALIZING: u8 = 1;
const TREE_LIVE: u8 = 2;
const TREE_DROPPING: u8 = 3;
const TREE_DROPPED: u8 = 4;
const TREE_RECLAIMED: u8 = 5;

/// High bit set in `StatusSlab::slab_id` when a ring slot is unmapped and waiting exclusively
/// for generation `slab_id & !SLAB_FREE_BIT`, preventing ABA and out-of-order slab stealing.
const SLAB_FREE_BIT: u64 = 1u64 << 63;
/// Transient exclusive claim tag held for two atomic ops while checking `min_claimable_slab`.
const SLAB_CLAIMING: u64 = u64::MAX.saturating_sub(1);
/// Spins a waiter on a [`SLAB_CLAIMING`] slab takes before yielding its core to a preempted
/// claimer: the `1 << SPIN_LIMIT` (`SPIN_LIMIT = 6`) ceiling of crossbeam-utils' `Backoff`.
#[cfg(not(shuttle))]
const CLAIMING_SPIN_LIMIT: u32 = 1 << 6;
const SLAB_RECYCLING: u64 = u64::MAX;

/// Low bit of `WorkerSlot::lease_state`: `1` while leased, `0` while free.
const LEASE_IN_USE: u64 = 1;
/// Monotonic per-slot release generation increment (`bit 1..63`), advanced on every slot release
/// so [`WorkerTable::acquire_slot_index_hinted`] detects moving-hole slot churn with zero shared
/// writes (`no-shared-writes`).
const LEASE_GEN_STEP: u64 = 2;

enum SlotAcquire {
    Acquired,
    Busy(u64),
    Contended,
}

const PHASE_ACTIVE: u8 = 0;
const PHASE_SEALING: u8 = 1;
const PHASE_RETIRED: u8 = 2;
const PHASE_RECYCLING: u8 = 3;

/// Active memory-barrier strategy used by [`asymmetric_gc_barrier`].
///
/// All five supported targets (macOS arm64, Linux amd64/arm64, Windows amd64/arm64) currently use
/// [`GcBarrierKind::PortableSeqCst`] in 100% safe Rust (`CLAUDE.md §12`), pairing symmetrically
/// with [`EpochGuard::enter`]'s `SeqCst` fence. Kernel asymmetric barriers (`membarrier` on Linux
/// and `FlushProcessWriteBuffers` on Windows) plug into [`asymmetric_gc_barrier`] behind `cfg`
/// once the OS seam is added to `CLAUDE.md §12`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcBarrierKind {
    /// Portable `atomic::fence(Ordering::SeqCst)` pairing with `EpochGuard::enter`.
    PortableSeqCst,
}

/// Reports the barrier strategy active on this platform.
#[must_use]
pub const fn gc_barrier_kind() -> GcBarrierKind {
    GcBarrierKind::PortableSeqCst
}

/// Named OS asymmetric-barrier seam invoked by [`WorkerTable::gc_snapshot`] immediately after
/// loading `visible` and `global_epoch` and strictly before scanning any [`WorkerSlot`].
///
/// Platform dispatch seam for Linux `membarrier(MEMBARRIER_CMD_PRIVATE_EXPEDITED)`, Windows
/// `FlushProcessWriteBuffers`, and macOS arm64 / portable `fence(SeqCst)`. Currently executes the
/// 100% safe-Rust `SeqCst` hardware fence on every target (`CLAUDE.md §12`).
#[inline]
pub fn asymmetric_gc_barrier() {
    #[cfg(target_os = "linux")]
    {
        atomic::fence(Ordering::SeqCst);
    }
    #[cfg(target_os = "windows")]
    {
        atomic::fence(Ordering::SeqCst);
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        atomic::fence(Ordering::SeqCst);
    }
}

/// Cache-line-isolated per-worker watermark and reclamation state.
///
/// Aligned to 128 bytes to prevent false sharing across both 128 B Apple Silicon L1/L2 cache
/// lines and 64 B x86_64 adjacent-line spatial prefetcher pairs (`docs/CONCURRENCY_DESIGN.md §0`).
#[repr(align(128))]
pub struct WorkerSlot {
    /// Active primary snapshot timestamp, or [`TS_UNPINNED`] when idle.
    snap_ts: AtomicU64,
    /// Optional secondary snapshot timestamp for PostgreSQL EvalPlanQual (`Clock::follow`),
    /// or [`TS_UNPINNED`] when inactive.
    epq_snap_ts: AtomicU64,
    /// Timestamp a read-only snapshot closes by ([`WorkerTable::close_read_snapshot`]), or
    /// [`TS_UNPINNED`] on a free slot and on one its holder releases by number, which no close of
    /// another snapshot at the same timestamp may take.
    read_closable: AtomicU64,
    /// Active reclamation epoch, or [`EPOCH_UNPINNED`] when unpinned.
    epoch: AtomicU64,
    /// Lock-free active writer generation/bitset (0 = not writing).
    writing_gen: AtomicU64,
    /// Ownership claim bit (`bit 0`) packed with a monotonic per-slot release generation
    /// (`bits 1..63`) for linearizable full-table exhaustion checks without shared writes.
    lease_state: AtomicU64,
    /// Whether this slot pins a transaction snapshot (counted by [`WorkerTable::oldest_txn_ts`])
    /// rather than a read-only snapshot.
    is_txn: AtomicBool,
}

impl WorkerSlot {
    fn new() -> Self {
        Self {
            snap_ts: AtomicU64::new(TS_UNPINNED),
            epq_snap_ts: AtomicU64::new(TS_UNPINNED),
            read_closable: AtomicU64::new(TS_UNPINNED),
            epoch: AtomicU64::new(EPOCH_UNPINNED),
            writing_gen: AtomicU64::new(0),
            lease_state: AtomicU64::new(0),
            is_txn: AtomicBool::new(false),
        }
    }

    #[inline]
    fn try_acquire_fast(&self) -> bool {
        let state = self.lease_state.load(Ordering::Relaxed);
        (state & LEASE_IN_USE) == 0
            && self
                .lease_state
                .compare_exchange(
                    state,
                    state | LEASE_IN_USE,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_ok()
    }

    #[inline]
    fn try_acquire_scan(&self) -> SlotAcquire {
        let state = self.lease_state.load(Ordering::Acquire);
        if (state & LEASE_IN_USE) != 0 {
            return SlotAcquire::Busy(state.wrapping_shr(1));
        }
        if self
            .lease_state
            .compare_exchange(
                state,
                state | LEASE_IN_USE,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            SlotAcquire::Acquired
        } else {
            SlotAcquire::Contended
        }
    }

    #[inline]
    fn release_slot(&self) {
        let cur = self.lease_state.load(Ordering::Relaxed);
        self.lease_state.store(
            (cur & !LEASE_IN_USE).wrapping_add(LEASE_GEN_STEP),
            Ordering::Release,
        );
    }

    /// Returns the currently pinned primary snapshot timestamp, or `None` if unpinned.
    #[inline]
    #[must_use]
    pub fn active_snap_ts(&self) -> Option<u64> {
        let ts = self.snap_ts.load(Ordering::Acquire);
        if ts == TS_UNPINNED {
            None
        } else {
            Some(ts)
        }
    }

    /// Returns the currently pinned secondary EvalPlanQual snapshot timestamp, or `None`.
    #[inline]
    #[must_use]
    pub fn active_epq_snap_ts(&self) -> Option<u64> {
        let ts = self.epq_snap_ts.load(Ordering::Acquire);
        if ts == TS_UNPINNED {
            None
        } else {
            Some(ts)
        }
    }

    /// Returns the currently pinned reclamation epoch, or `None` if unpinned.
    #[inline]
    #[must_use]
    pub fn active_epoch(&self) -> Option<u64> {
        let ep = self.epoch.load(Ordering::Acquire);
        if ep == EPOCH_UNPINNED {
            None
        } else {
            Some(ep)
        }
    }

    /// Returns the current writer generation/bitset word (`0` when not writing).
    #[inline]
    #[must_use]
    pub fn writing_gen(&self) -> u64 {
        self.writing_gen.load(Ordering::Acquire)
    }

    /// Returns whether this slot is currently leased to a [`WorkerLease`].
    #[inline]
    #[must_use]
    pub fn is_in_use(&self) -> bool {
        (self.lease_state.load(Ordering::Acquire) & LEASE_IN_USE) != 0
    }
}

/// Cache-line-padded atomic counter so `global_epoch` (read on every `EpochGuard::enter`,
/// mutated only on cold DDL/reclaim) never false-shares with `acquire_hint`.
#[repr(align(128))]
struct PaddedAtomicU64(AtomicU64);

#[repr(align(128))]
struct PaddedAtomicUsize(AtomicUsize);

/// Watermark snapshot computed by [`WorkerTable::gc_snapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcWatermark {
    /// `visible` commit timestamp sampled before the GC barrier and slot scan.
    pub visible: u64,
    /// `global_epoch` sampled before the GC barrier and slot scan.
    pub global_epoch: u64,
    /// Safe version-collection watermark: `<= visible` and `<=` every active `snap_ts` and
    /// `epq_snap_ts` across all workers.
    pub low_watermark: u64,
    /// Safe epoch-reclamation bound: `<= global_epoch` and `<=` every active worker's `epoch`.
    /// Dropped structures with `drop_epoch < min_active_epoch` are safe to reclaim.
    pub min_active_epoch: u64,
    /// Number of slots observed with an active [`EpochGuard`] pin during the scan.
    pub active_guards: usize,
    /// Number of slots observed leased (`in_use == true`) during the scan.
    pub active_workers: usize,
    /// Number of slots observed with nonzero `writing_gen` during the scan.
    pub active_writers: usize,
}

/// Bounded, lock-free table of cache-line-isolated [`WorkerSlot`]s owning the domain's
/// monotonic reclamation epoch.
///
/// Uses power-of-two doubling segments (`buckets`) so [`WorkerTable::new`] keeps a single fixed
/// segment while [`WorkerTable::new_segmented`] starts at hardware parallelism and grows lazily
/// without moving existing slots or taking any lock.
/// An open Steam window: concurrent snapshot pins fall back to exact [`publish_stable`]
/// convergence while any is held.
pub(super) struct SteamEpochGuard<'a> {
    windows: &'a SteamWindows,
}

impl Drop for SteamEpochGuard<'_> {
    fn drop(&mut self) {
        // The generation moves before the count falls, so a publish that reads the fallen count
        // reads the moved generation too.
        self.windows.generation.0.fetch_add(1, Ordering::SeqCst);
        self.windows.open.0.fetch_sub(1, Ordering::SeqCst);
    }
}

const OPEN_TXN_CLEAN: u64 = 0;
const OPEN_TXN_SWEEPING: u64 = 1;
const OPEN_TXN_DIRTY: u64 = 2;
const OPEN_TXN_STATE_MASK: u64 = 3;
const OPEN_TXN_GEN_STEP: u64 = 4;

pub struct WorkerTable {
    global_epoch: PaddedAtomicU64,
    acquire_hint: PaddedAtomicUsize,
    /// ABA-free 3-state summary (`(gen << 2) | state`) of `open_txn_shards` (`no-implicit-states`,
    /// `no-shared-writes`): steady-state writers read `OPEN_TXN_DIRTY` with zero shared writes,
    /// while idle read-only SSI `oldest_txn_ts` exits in 1 `SeqCst` load on `OPEN_TXN_CLEAN`.
    open_txn_state: PaddedAtomicU64,
    /// Cache-line-sharded count of currently pinned transaction slots (`is_txn == true`), indexed
    /// by `slot_index & open_txn_mask` so concurrent `begin`/`forget` never bounce one shared line.
    open_txn_shards: Box<[PaddedAtomicUsize]>,
    open_txn_mask: usize,
    steam: SteamWindows,
    initial_cap: usize,
    max_cap: usize,
    bucket_count: usize,
    allocated_cap: AtomicUsize,
    buckets: [OnceLock<Box<[WorkerSlot]>>; WORKER_BUCKETS],
}

impl WorkerTable {
    /// Creates a bounded table with `capacity` worker slots. Refuses `capacity == 0`.
    pub fn new(capacity: usize) -> Result<Self> {
        Self::new_segmented(capacity, capacity)
    }

    /// Creates a lazily doubling worker table starting at `initial_cap` slots and growing up to
    /// `max_cap` slots without moving previously allocated slots.
    pub fn new_segmented(initial_cap: usize, max_cap: usize) -> Result<Self> {
        if initial_cap == 0 || max_cap < initial_cap {
            return Err(LimboError::InvalidArgument(
                "worker table initial_cap must be >= 1 and <= max_cap".into(),
            ));
        }
        let mut bucket_count = 1usize;
        let mut covered = initial_cap;
        let mut next_size = initial_cap;
        while covered < max_cap {
            bucket_count = bucket_count
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
            if bucket_count > WORKER_BUCKETS {
                return Err(LimboError::InvalidArgument(
                    "worker table max_cap exceeds segmented bucket ceiling".into(),
                ));
            }
            covered = covered.saturating_add(next_size);
            next_size = next_size.saturating_mul(2);
        }

        let mut first = Vec::new();
        first
            .try_reserve_exact(initial_cap)
            .map_err(|_| LimboError::OutOfMemory)?;
        first.resize_with(initial_cap, WorkerSlot::new);
        let buckets: [OnceLock<Box<[WorkerSlot]>>; WORKER_BUCKETS] =
            std::array::from_fn(|_| OnceLock::new());
        if let Some(cell) = buckets.first() {
            let _ = cell.set(first.into_boxed_slice());
        }
        let shards = worker_shard_count();
        let mut open_txn_shards = Vec::new();
        open_txn_shards
            .try_reserve_exact(shards)
            .map_err(|_| LimboError::OutOfMemory)?;
        open_txn_shards.resize_with(shards, || PaddedAtomicUsize(AtomicUsize::new(0)));

        Ok(Self {
            global_epoch: PaddedAtomicU64(AtomicU64::new(1)),
            acquire_hint: PaddedAtomicUsize(AtomicUsize::new(0)),
            open_txn_state: PaddedAtomicU64(AtomicU64::new(OPEN_TXN_CLEAN)),
            open_txn_shards: open_txn_shards.into_boxed_slice(),
            open_txn_mask: shards.saturating_sub(1),
            steam: SteamWindows::new(),
            initial_cap,
            max_cap,
            bucket_count,
            allocated_cap: AtomicUsize::new(initial_cap),
            buckets,
        })
    }

    /// Creates a lazily doubling worker table for `Clock` with statically validated non-zero
    /// bounds (`1 <= initial_cap <= max_cap`), avoiding unwrap in infallible `Clock::new`.
    pub(super) fn new_segmented_infallible(initial_cap: usize, max_cap: usize) -> Self {
        let initial_cap = initial_cap.max(1);
        let max_cap = max_cap.max(initial_cap);
        let mut bucket_count = 1usize;
        let mut covered = initial_cap;
        let mut next_size = initial_cap;
        while covered < max_cap && bucket_count < WORKER_BUCKETS {
            bucket_count = bucket_count.saturating_add(1);
            covered = covered.saturating_add(next_size);
            next_size = next_size.saturating_mul(2);
        }
        let effective_max = max_cap.min(covered);
        let mut first = Vec::with_capacity(initial_cap);
        first.resize_with(initial_cap, WorkerSlot::new);
        let buckets: [OnceLock<Box<[WorkerSlot]>>; WORKER_BUCKETS] =
            std::array::from_fn(|_| OnceLock::new());
        if let Some(cell) = buckets.first() {
            let _ = cell.set(first.into_boxed_slice());
        }
        let shards = worker_shard_count();
        let open_txn_shards: Box<[PaddedAtomicUsize]> = (0..shards)
            .map(|_| PaddedAtomicUsize(AtomicUsize::new(0)))
            .collect();
        Self {
            global_epoch: PaddedAtomicU64(AtomicU64::new(1)),
            acquire_hint: PaddedAtomicUsize(AtomicUsize::new(0)),
            open_txn_state: PaddedAtomicU64(AtomicU64::new(OPEN_TXN_CLEAN)),
            open_txn_shards,
            open_txn_mask: shards.saturating_sub(1),
            steam: SteamWindows::new(),
            initial_cap,
            max_cap: effective_max,
            bucket_count,
            allocated_cap: AtomicUsize::new(initial_cap),
            buckets,
        }
    }

    /// Opens a Steam compaction window until the guard drops.
    pub(super) fn enter_steam_window(&self) -> SteamEpochGuard<'_> {
        self.steam.enter()
    }

    #[inline]
    fn open_txn_shard(&self, slot_index: usize) -> Option<&PaddedAtomicUsize> {
        self.open_txn_shards.get(slot_index & self.open_txn_mask)
    }

    /// Configured maximum number of concurrent [`WorkerLease`]s.
    #[inline]
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.max_cap
    }

    #[inline]
    fn locate_slot(&self, index: usize) -> Option<(usize, usize)> {
        if index >= self.max_cap {
            return None;
        }
        if index < self.initial_cap {
            return Some((0, index));
        }
        let q = index.checked_div(self.initial_cap)?;
        let shift = usize::BITS.checked_sub(1)?.checked_sub(q.leading_zeros())?;
        let b = usize::try_from(shift).ok()?.checked_add(1)?;
        let start = self.initial_cap.checked_shl(shift)?;
        let offset = index.checked_sub(start)?;
        Some((b, offset))
    }

    fn ensure_bucket(&self, b: usize) -> Result<usize> {
        if b >= self.bucket_count {
            return Err(LimboError::Busy);
        }
        let cell = self.buckets.get(b).ok_or(LimboError::Busy)?;
        if cell.get().is_none() {
            let bucket_len = if b == 0 {
                self.initial_cap
            } else {
                let shift =
                    u32::try_from(b.saturating_sub(1)).map_err(|_| LimboError::IntegerOverflow)?;
                let start = self
                    .initial_cap
                    .checked_shl(shift)
                    .ok_or(LimboError::IntegerOverflow)?;
                let rem = self
                    .max_cap
                    .checked_sub(start)
                    .ok_or(LimboError::IntegerOverflow)?;
                start.min(rem)
            };
            let mut slice = Vec::new();
            slice
                .try_reserve_exact(bucket_len)
                .map_err(|_| LimboError::OutOfMemory)?;
            slice.resize_with(bucket_len, WorkerSlot::new);
            let _ = cell.set(slice.into_boxed_slice());
        }
        let new_cap = if b == 0 {
            self.initial_cap
        } else {
            let shift = u32::try_from(b).map_err(|_| LimboError::IntegerOverflow)?;
            self.initial_cap
                .checked_shl(shift)
                .map_or(self.max_cap, |end| end.min(self.max_cap))
        };
        self.allocated_cap.fetch_max(new_cap, Ordering::AcqRel);
        Ok(new_cap)
    }

    fn acquire_slot_index(&self) -> Result<usize> {
        self.acquire_slot_index_hinted(None)
    }

    /// Claims a free slot, probing `hint` first and otherwise scanning from this thread's own
    /// starting offset (`no-shared-writes`: the shared `acquire_hint` is written once per thread,
    /// to seed that offset).
    ///
    /// Refuses with [`LimboError::Busy`] on the linearizable proof that every slot was held at
    /// one instant (two consecutive full scans, no claim contention, unchanged release
    /// generations). A scan that instead saw slots turning over retries: `max_cap` spinning
    /// passes, then `max_cap` passes yielding the CPU so the holders it raced finish; a table
    /// still turning over after a full rotation of every slot's holder is oversubscribed by
    /// acquirers and refuses with `Busy` (the bound `CLAUDE.md §2` requires).
    fn acquire_slot_index_hinted(&self, hint: Option<usize>) -> Result<usize> {
        thread_local! {
            static LOCAL_SCAN_START: std::cell::Cell<usize> =
                const { std::cell::Cell::new(usize::MAX) };
        }
        if let Some(idx) = hint {
            if let Some(slot) = self.slot(idx) {
                if slot.try_acquire_fast() {
                    return Ok(idx);
                }
            }
        }
        let mut scan_start = LOCAL_SCAN_START.with(std::cell::Cell::get);
        if scan_start == usize::MAX {
            scan_start = self.acquire_hint.0.fetch_add(1, Ordering::Relaxed);
        }
        let mut prev_gen_sum: Option<u64> = None;
        let mut turnover_passes = 0usize;
        let spin_passes = self.max_cap.max(1);
        let turnover_budget = spin_passes.saturating_mul(2);
        loop {
            let cap = self.allocated_cap.load(Ordering::Acquire);
            let start = scan_start.checked_rem(cap).unwrap_or(0);
            let mut gen_sum = 0u64;
            let mut saw_transition = false;
            for offset in 0..cap {
                let raw = start.saturating_add(offset);
                let idx = if raw >= cap {
                    raw.saturating_sub(cap)
                } else {
                    raw
                };
                let Some(slot) = self.slot(idx) else {
                    continue;
                };
                match slot.try_acquire_scan() {
                    SlotAcquire::Acquired => {
                        LOCAL_SCAN_START.with(|c| c.set(idx));
                        return Ok(idx);
                    }
                    SlotAcquire::Busy(gen) => {
                        gen_sum = gen_sum.wrapping_add(gen);
                    }
                    SlotAcquire::Contended => {
                        saw_transition = true;
                    }
                }
            }
            if cap >= self.max_cap {
                // Two consecutive full scans with no CAS contention and identical monotone
                // release-generation sums prove every slot remained continuously occupied across
                // the boundary between the two scans (linearizable `Busy`).
                if !saw_transition && prev_gen_sum == Some(gen_sum) {
                    return Err(LimboError::Busy);
                }
                let turned_over = saw_transition || prev_gen_sum.is_some();
                prev_gen_sum = if saw_transition { None } else { Some(gen_sum) };
                scan_start = scan_start.wrapping_add(1);
                if turned_over {
                    turnover_passes = turnover_passes.saturating_add(1);
                    if turnover_passes > turnover_budget {
                        return Err(LimboError::Busy);
                    }
                }
                #[cfg(shuttle)]
                shuttle::thread::yield_now();
                #[cfg(not(shuttle))]
                {
                    if turnover_passes > spin_passes {
                        std::thread::yield_now();
                    } else {
                        std::hint::spin_loop();
                    }
                }
                continue;
            }
            let Some((next_bucket, _)) = self.locate_slot(cap) else {
                return Err(LimboError::Busy);
            };
            let _ = self.ensure_bucket(next_bucket)?;
            prev_gen_sum = None;
            turnover_passes = 0;
        }
    }

    /// Current reclamation epoch.
    #[inline]
    #[must_use]
    pub fn current_epoch(&self) -> u64 {
        self.global_epoch.0.load(Ordering::Acquire)
    }

    /// Advances `global_epoch` by 1 and returns the new epoch. Refuses overflow before reaching
    /// [`EPOCH_UNPINNED`].
    pub fn advance_epoch(&self) -> Result<u64> {
        let mut cur = self.global_epoch.0.load(Ordering::Acquire);
        loop {
            let next = cur
                .checked_add(1)
                .filter(|&v| v < EPOCH_UNPINNED)
                .ok_or(LimboError::IntegerOverflow)?;
            match self.global_epoch.0.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(next),
                Err(observed) => cur = observed,
            }
        }
    }

    /// Exposes the underlying `global_epoch` atomic for coordinated epoch-advancing drops.
    #[inline]
    #[must_use]
    pub fn global_epoch(&self) -> &AtomicU64 {
        &self.global_epoch.0
    }

    /// Acquires an exclusive [`WorkerLease`] over a free [`WorkerSlot`].
    ///
    /// Returns [`LimboError::Busy`] when all `capacity` slots are currently leased (never grows
    /// unboundedly).
    pub fn acquire(&self) -> Result<WorkerLease<'_>> {
        let slot_index = self.acquire_slot_index()?;
        Ok(WorkerLease {
            table: self,
            slot_index,
        })
    }

    /// Acquires a temporary [`WorkerSlot`] and pins only the reclamation epoch for the lifetime
    /// of the returned [`EpochGuard`], releasing the slot automatically on drop.
    #[inline]
    pub fn enter_reclaim_epoch(&self) -> Result<EpochGuard<'_>> {
        thread_local! {
            static LOCAL_OP_HINT: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
        }
        let hint = LOCAL_OP_HINT.with(|c| {
            let v = c.get();
            if v == usize::MAX {
                None
            } else {
                Some(v)
            }
        });
        let slot_index = self.acquire_slot_index_hinted(hint)?;
        LOCAL_OP_HINT.with(|c| c.set(slot_index));
        let Some(slot) = self.slot(slot_index) else {
            return Err(LimboError::InternalError(
                "epoch_slots: missing acquired worker slot".into(),
            ));
        };
        let ep0 = self.global_epoch.0.load(Ordering::Acquire);
        if ep0 == EPOCH_UNPINNED {
            slot.release_slot();
            return Err(LimboError::IntegerOverflow);
        }
        slot.epoch.store(ep0, Ordering::Release);
        atomic::fence(Ordering::SeqCst);
        let ep1 = self.global_epoch.0.load(Ordering::Acquire);
        if ep1 == EPOCH_UNPINNED {
            slot.epoch.store(EPOCH_UNPINNED, Ordering::Release);
            slot.release_slot();
            return Err(LimboError::IntegerOverflow);
        }
        if ep1 != ep0 {
            slot.epoch.store(ep1, Ordering::Release);
        }
        Ok(EpochGuard {
            table: self,
            slot_index,
            snap_ts: TS_UNPINNED,
            epq_snap_ts: None,
            epoch: ep1,
            owns_slot: true,
            _exclusive: PhantomData,
        })
    }

    /// Pins a lock-free read-only snapshot against `visible` into a free [`WorkerSlot`], paired
    /// with [`WorkerTable::close_read_snapshot`].
    pub fn pin_read_snapshot(&self, visible: &AtomicU64) -> Result<u64> {
        let (slot_index, start) = self.pin_read_snapshot_slot(visible, None)?;
        if let Some(slot) = self.slot(slot_index) {
            slot.read_closable.store(start, Ordering::Release);
        }
        Ok(start)
    }

    /// Pins a lock-free read-only snapshot against `visible` trying `hint` first to keep hot
    /// readers on their own L1-resident slot (`no-shared-writes`), returning `(slot_index, start)`
    /// for O(1) release via [`WorkerTable::release_read_snapshot_slot`].
    #[inline]
    pub fn pin_read_snapshot_slot(
        &self,
        visible: &AtomicU64,
        hint: Option<usize>,
    ) -> Result<(usize, u64)> {
        let slot_index = self.acquire_slot_index_hinted(hint)?;
        let Some(slot) = self.slot(slot_index) else {
            return Err(LimboError::InternalError(
                "epoch_slots: missing acquired read snapshot slot".into(),
            ));
        };
        slot.is_txn.store(false, Ordering::Release);
        let v0 = visible.load(Ordering::Acquire);
        if v0 == TS_UNPINNED {
            slot.release_slot();
            return Err(LimboError::IntegerOverflow);
        }
        let Some(v1) = publish_snapshot(&slot.snap_ts, visible, &self.steam, v0) else {
            slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
            slot.release_slot();
            return Err(LimboError::IntegerOverflow);
        };
        Ok((slot_index, v1))
    }

    /// Leases a dedicated read-only [`WorkerSlot`] (`in_use = true`, `is_txn = false`,
    /// `snap_ts = TS_UNPINNED`) so hot repeated autocommit reads pin/unpin their snapshot without
    /// per-query `in_use` CAS or `is_txn`/`read_closable` stores. Caller MUST release via
    /// [`WorkerTable::release_read_snapshot_slot`] on drop.
    pub fn acquire_leased_read_slot(&self, hint: Option<usize>) -> Result<usize> {
        let slot_index = self.acquire_slot_index_hinted(hint)?;
        let Some(slot) = self.slot(slot_index) else {
            return Err(LimboError::InternalError(
                "epoch_slots: missing acquired leased read slot".into(),
            ));
        };
        slot.is_txn.store(false, Ordering::Release);
        slot.read_closable.store(TS_UNPINNED, Ordering::Release);
        slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
        Ok(slot_index)
    }

    /// Pins a read-only snapshot against `visible` into a caller-leased [`WorkerSlot`] returned by
    /// [`WorkerTable::acquire_leased_read_slot`]. Paired with
    /// [`WorkerTable::unpin_leased_read_snapshot`].
    #[inline]
    pub fn pin_leased_read_snapshot(&self, slot_index: usize, visible: &AtomicU64) -> Result<u64> {
        let Some(slot) = self.slot(slot_index) else {
            return Err(LimboError::InternalError(
                "epoch_slots: missing leased read snapshot slot".into(),
            ));
        };
        let v0 = visible.load(Ordering::Acquire);
        if v0 == TS_UNPINNED {
            return Err(LimboError::IntegerOverflow);
        }
        let Some(v1) = publish_snapshot(&slot.snap_ts, visible, &self.steam, v0) else {
            slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
            return Err(LimboError::IntegerOverflow);
        };
        Ok(v1)
    }

    /// Unpins a snapshot on a caller-leased [`WorkerSlot`] while keeping the slot leased for
    /// subsequent queries (`1` `Release` store, zero `in_use` churn).
    #[inline]
    pub fn unpin_leased_read_snapshot(&self, slot_index: usize) {
        if let Some(slot) = self.slot(slot_index) {
            slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
        }
    }

    /// Releases a read-only snapshot slot previously returned by
    /// [`WorkerTable::pin_read_snapshot_slot`] or [`WorkerTable::acquire_leased_read_slot`] in
    /// O(1) with zero table scanning.
    #[inline]
    pub fn release_read_snapshot_slot(&self, slot_index: usize) {
        if let Some(slot) = self.slot(slot_index) {
            slot.read_closable.store(TS_UNPINNED, Ordering::Release);
            slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
            slot.release_slot();
        }
    }

    /// Releases one read-only snapshot previously pinned at `start` via
    /// [`WorkerTable::pin_read_snapshot`].
    pub fn close_read_snapshot(&self, start: u64) {
        if start == TS_UNPINNED {
            return;
        }
        for cell in self.buckets.iter().take(self.bucket_count) {
            let Some(slice) = cell.get() else {
                continue;
            };
            for slot in slice.iter() {
                if slot.read_closable.load(Ordering::Acquire) == start
                    && slot
                        .read_closable
                        .compare_exchange(start, TS_UNPINNED, Ordering::AcqRel, Ordering::Relaxed)
                        .is_ok()
                {
                    slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
                    slot.release_slot();
                    return;
                }
            }
        }
    }

    /// Pins a lock-free transaction snapshot against `visible`, returning `(slot_index, start)`.
    /// Caller MUST eventually release `slot_index` via [`WorkerTable::release_txn_slot`].
    pub fn pin_txn_snapshot(&self, visible: &AtomicU64) -> Result<(usize, u64)> {
        thread_local! {
            static LOCAL_TXN_HINT: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
        }
        let hint = LOCAL_TXN_HINT.with(|c| {
            let v = c.get();
            if v == usize::MAX {
                None
            } else {
                Some(v)
            }
        });
        let slot_index = self.acquire_slot_index_hinted(hint)?;
        LOCAL_TXN_HINT.with(|c| c.set(slot_index));
        let Some(slot) = self.slot(slot_index) else {
            return Err(LimboError::InternalError(
                "epoch_slots: missing acquired txn snapshot slot".into(),
            ));
        };
        slot.read_closable.store(TS_UNPINNED, Ordering::Release);
        slot.epq_snap_ts.store(TS_UNPINNED, Ordering::Release);
        slot.is_txn.store(true, Ordering::Release);
        if let Some(shard) = self.open_txn_shard(slot_index) {
            shard.0.fetch_add(1, Ordering::SeqCst);
        }
        if (self.open_txn_state.0.load(Ordering::SeqCst) & OPEN_TXN_STATE_MASK) != OPEN_TXN_DIRTY {
            let _ = self
                .open_txn_state
                .0
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                    if (v & OPEN_TXN_STATE_MASK) != OPEN_TXN_DIRTY {
                        Some((v & !OPEN_TXN_STATE_MASK) | OPEN_TXN_DIRTY)
                    } else {
                        None
                    }
                });
        }
        let v0 = visible.load(Ordering::Acquire);
        if v0 == TS_UNPINNED {
            if slot.is_txn.swap(false, Ordering::AcqRel) {
                if let Some(shard) = self.open_txn_shard(slot_index) {
                    shard.0.fetch_sub(1, Ordering::Release);
                }
            }
            slot.release_slot();
            return Err(LimboError::IntegerOverflow);
        }
        let Some(v1) = publish_snapshot(&slot.snap_ts, visible, &self.steam, v0) else {
            slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
            if slot.is_txn.swap(false, Ordering::AcqRel) {
                if let Some(shard) = self.open_txn_shard(slot_index) {
                    shard.0.fetch_sub(1, Ordering::Release);
                }
            }
            slot.release_slot();
            return Err(LimboError::IntegerOverflow);
        };
        Ok((slot_index, v1))
    }

    /// Advances a pinned transaction slot's snapshot timestamp to `visible` and clears any
    /// secondary EPQ pin (`Clock::renew`).
    pub fn renew_txn_snapshot(&self, slot_index: usize, visible: &AtomicU64) -> Result<u64> {
        let slot = self.slot(slot_index).ok_or_else(|| {
            LimboError::InternalError("epoch_slots: missing txn snapshot slot".into())
        })?;
        let prev = slot.snap_ts.load(Ordering::Acquire);
        let v0 = visible.load(Ordering::Acquire);
        if v0 == TS_UNPINNED {
            return Err(LimboError::IntegerOverflow);
        }
        let Some(v1) = publish_snapshot(&slot.snap_ts, visible, &self.steam, v0) else {
            slot.snap_ts.store(prev, Ordering::Release);
            return Err(LimboError::IntegerOverflow);
        };
        slot.epq_snap_ts.store(TS_UNPINNED, Ordering::Release);
        Ok(v1)
    }

    /// Performs PostgreSQL EvalPlanQual (`Clock::follow`) on a pinned transaction slot: preserves
    /// `cur_snap` in `epq_snap_ts` (if not already pinned) before advancing `snap_ts` to `visible`.
    pub fn follow_txn_epq(
        &self,
        slot_index: usize,
        cur_snap: u64,
        has_epq: bool,
        visible: &AtomicU64,
    ) -> Result<u64> {
        let slot = self.slot(slot_index).ok_or_else(|| {
            LimboError::InternalError("epoch_slots: missing txn snapshot slot".into())
        })?;
        let v0 = visible.load(Ordering::Acquire);
        if v0 == TS_UNPINNED {
            return Err(LimboError::IntegerOverflow);
        }
        if !has_epq {
            slot.epq_snap_ts.store(cur_snap, Ordering::Release);
            atomic::fence(Ordering::SeqCst);
        }
        let Some(v1) = publish_snapshot(&slot.snap_ts, visible, &self.steam, v0) else {
            slot.snap_ts.store(cur_snap, Ordering::Release);
            if !has_epq {
                slot.epq_snap_ts.store(TS_UNPINNED, Ordering::Release);
            }
            return Err(LimboError::IntegerOverflow);
        };
        Ok(v1)
    }

    /// Releases a transaction snapshot slot previously returned by [`WorkerTable::pin_txn_snapshot`].
    pub fn release_txn_slot(&self, slot_index: usize) {
        if let Some(slot) = self.slot(slot_index) {
            slot.epq_snap_ts.store(TS_UNPINNED, Ordering::Release);
            slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
            slot.read_closable.store(TS_UNPINNED, Ordering::Release);
            slot.epoch.store(EPOCH_UNPINNED, Ordering::Release);
            let was_txn = slot.is_txn.swap(false, Ordering::AcqRel);
            slot.writing_gen.store(0, Ordering::Release);
            slot.release_slot();
            if was_txn {
                if let Some(shard) = self.open_txn_shard(slot_index) {
                    shard.0.fetch_sub(1, Ordering::Release);
                }
            }
        }
    }

    /// Returns a shared reference to slot `index`, or `None` if out of bounds or uninitialized.
    #[inline]
    #[must_use]
    pub fn slot(&self, index: usize) -> Option<&WorkerSlot> {
        let (b, offset) = self.locate_slot(index)?;
        self.buckets.get(b)?.get()?.get(offset)
    }

    /// Wait-free update of slot `slot_index`'s `writing_gen` word (`0` = not writing).
    #[inline]
    pub fn set_slot_writing_gen(&self, slot_index: usize, generation: u64) {
        if let Some(slot) = self.slot(slot_index) {
            slot.writing_gen.store(generation, Ordering::Release);
        }
    }

    /// Lock-free scan returning `true` iff any initialized worker slot currently holds a non-zero
    /// `writing_gen`.
    #[inline]
    #[must_use]
    pub fn has_active_writers(&self) -> bool {
        for cell in self.buckets.iter().take(self.bucket_count) {
            let Some(slice) = cell.get() else {
                continue;
            };
            for slot in slice.iter() {
                if slot.writing_gen.load(Ordering::Acquire) != 0 {
                    return true;
                }
            }
        }
        false
    }

    /// Computes a race-free GC watermark across all workers against a monotonically non-decreasing
    /// `visible` commit clock.
    ///
    /// Loads `visible` and `self.global_epoch` and executes [`asymmetric_gc_barrier`] strictly
    /// **before** scanning any [`WorkerSlot`]. Within each slot, reads `snap_ts` before
    /// `epq_snap_ts` (pairing with [`EpochGuard::follow_epq`]'s reverse-order `Release` stores)
    /// so no EvalPlanQual transition can expose a gap.
    #[must_use]
    pub fn gc_snapshot(&self, visible: &AtomicU64) -> GcWatermark {
        let vis = visible.load(Ordering::Acquire);
        let cur_epoch = self.global_epoch.0.load(Ordering::Acquire);
        asymmetric_gc_barrier();

        let mut low_watermark = vis;
        let mut min_active_epoch = cur_epoch;
        let mut active_guards = 0usize;
        let mut active_workers = 0usize;
        let mut active_writers = 0usize;

        for cell in self.buckets.iter().take(self.bucket_count) {
            let Some(slice) = cell.get() else {
                continue;
            };
            for slot in slice.iter() {
                if slot.is_in_use() {
                    active_workers = active_workers.saturating_add(1);
                }
                if slot.writing_gen.load(Ordering::Acquire) != 0 {
                    active_writers = active_writers.saturating_add(1);
                }
                // Read `snap_ts` before `epq_snap_ts` so `follow_epq` (which stores `epq_snap_ts`
                // with `Release` before updating `snap_ts`) never leaves a window where GC misses
                // the preserved statement snapshot.
                let ts = slot.snap_ts.load(Ordering::Acquire);
                let epq = slot.epq_snap_ts.load(Ordering::Acquire);
                let ep = slot.epoch.load(Ordering::Acquire);

                if ts != TS_UNPINNED {
                    low_watermark = low_watermark.min(ts);
                }
                if epq != TS_UNPINNED {
                    low_watermark = low_watermark.min(epq);
                }
                if ep != EPOCH_UNPINNED {
                    min_active_epoch = min_active_epoch.min(ep);
                }
                if ts != TS_UNPINNED || epq != TS_UNPINNED || ep != EPOCH_UNPINNED {
                    active_guards = active_guards.saturating_add(1);
                }
            }
        }

        GcWatermark {
            visible: vis,
            global_epoch: cur_epoch,
            low_watermark,
            min_active_epoch,
            active_guards,
            active_workers,
            active_writers,
        }
    }

    /// Computes the minimum active reclamation epoch across all workers (`<= global_epoch`) with
    /// the same barrier ordering as [`WorkerTable::gc_snapshot`], for callers reclaiming
    /// epoch-retired state without a commit clock reference.
    #[must_use]
    pub(super) fn min_active_epoch(&self) -> u64 {
        let cur_epoch = self.global_epoch.0.load(Ordering::Acquire);
        asymmetric_gc_barrier();

        let mut min_active = cur_epoch;
        for cell in self.buckets.iter().take(self.bucket_count) {
            let Some(slice) = cell.get() else {
                continue;
            };
            for slot in slice.iter() {
                let ep = slot.epoch.load(Ordering::Acquire);
                if ep != EPOCH_UNPINNED {
                    min_active = min_active.min(ep);
                }
            }
        }
        min_active
    }

    /// Computes the oldest active transaction snapshot timestamp (excluding read-only snapshots),
    /// bounded above by `visible`.
    #[must_use]
    pub fn oldest_txn_ts(&self, visible: &AtomicU64) -> u64 {
        let vis = visible.load(Ordering::SeqCst);
        let state = self.open_txn_state.0.load(Ordering::SeqCst);
        if (state & OPEN_TXN_STATE_MASK) == OPEN_TXN_CLEAN {
            return vis;
        }
        if (state & OPEN_TXN_STATE_MASK) == OPEN_TXN_DIRTY {
            let sweep =
                (state & !OPEN_TXN_STATE_MASK).wrapping_add(OPEN_TXN_GEN_STEP) | OPEN_TXN_SWEEPING;
            if self
                .open_txn_state
                .0
                .compare_exchange(state, sweep, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                let all_zero = self
                    .open_txn_shards
                    .iter()
                    .all(|s| s.0.load(Ordering::SeqCst) == 0);
                if all_zero {
                    let clean = (sweep & !OPEN_TXN_STATE_MASK) | OPEN_TXN_CLEAN;
                    if self
                        .open_txn_state
                        .0
                        .compare_exchange(sweep, clean, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                    {
                        return vis;
                    }
                } else {
                    let dirty = (sweep & !OPEN_TXN_STATE_MASK) | OPEN_TXN_DIRTY;
                    let _ = self.open_txn_state.0.compare_exchange(
                        sweep,
                        dirty,
                        Ordering::SeqCst,
                        Ordering::Relaxed,
                    );
                }
            }
        }
        asymmetric_gc_barrier();

        let mut oldest = vis;
        for cell in self.buckets.iter().take(self.bucket_count) {
            let Some(slice) = cell.get() else {
                continue;
            };
            for slot in slice.iter() {
                if !slot.is_txn.load(Ordering::Acquire) {
                    continue;
                }
                let ts = slot.snap_ts.load(Ordering::Acquire);
                let epq = slot.epq_snap_ts.load(Ordering::Acquire);
                if ts != TS_UNPINNED {
                    oldest = oldest.min(ts);
                }
                if epq != TS_UNPINNED {
                    oldest = oldest.min(epq);
                }
            }
        }
        oldest
    }

    /// Collects all distinct active snapshot timestamps (sorted ascending) together with the
    /// `visible` commit timestamp sampled before the GC barrier (Steam version pruning).
    #[must_use]
    pub fn open_starts(&self, visible: &AtomicU64) -> (Vec<u64>, u64) {
        let _window = self.steam.enter();
        let vis = visible.load(Ordering::Acquire);
        asymmetric_gc_barrier();

        let mut starts = Vec::new();
        for cell in self.buckets.iter().take(self.bucket_count) {
            let Some(slice) = cell.get() else {
                continue;
            };
            for slot in slice.iter() {
                let ts = slot.snap_ts.load(Ordering::Acquire);
                let epq = slot.epq_snap_ts.load(Ordering::Acquire);
                if ts != TS_UNPINNED {
                    starts.push(ts);
                }
                if epq != TS_UNPINNED {
                    starts.push(epq);
                }
            }
        }
        starts.sort_unstable();
        starts.dedup();
        (starts, vis)
    }
}

/// Exclusive lock-free lease on one [`WorkerSlot`].
///
/// Stores `slot_index` explicitly (never `thread_local!`), so moving and dropping a lease on a
/// different OS thread always releases the exact leased slot.
pub struct WorkerLease<'a> {
    table: &'a WorkerTable,
    slot_index: usize,
}

impl WorkerLease<'_> {
    /// Index of the leased [`WorkerSlot`] within its [`WorkerTable`].
    #[inline]
    #[must_use]
    pub fn slot_index(&self) -> usize {
        self.slot_index
    }

    /// Pins this worker's epoch and snapshot timestamp against `visible` with zero locks.
    #[inline]
    pub fn enter(&mut self, visible: &AtomicU64) -> Result<EpochGuard<'_>> {
        EpochGuard::enter(self, visible)
    }

    /// Publishes an active writer generation/bitset on this worker's private cache line.
    #[inline]
    pub fn set_writing_gen(&mut self, generation: u64) {
        if let Some(slot) = self.table.slot(self.slot_index) {
            slot.writing_gen.store(generation, Ordering::Release);
        }
    }

    /// Clears this worker's active writer generation back to `0`.
    #[inline]
    pub fn clear_writing_gen(&mut self) {
        self.set_writing_gen(0);
    }

    /// Reads this worker's current writer generation/bitset word.
    #[inline]
    #[must_use]
    pub fn writing_gen(&self) -> u64 {
        self.table
            .slot(self.slot_index)
            .map_or(0, WorkerSlot::writing_gen)
    }
}

impl Drop for WorkerLease<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.table.slot(self.slot_index) {
            slot.epq_snap_ts.store(TS_UNPINNED, Ordering::Release);
            slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
            slot.read_closable.store(TS_UNPINNED, Ordering::Release);
            slot.epoch.store(EPOCH_UNPINNED, Ordering::Release);
            slot.is_txn.store(false, Ordering::Release);
            slot.writing_gen.store(0, Ordering::Release);
            slot.release_slot();
        }
    }
}

/// Lifetime-bound epoch and snapshot pin over a worker's private [`WorkerSlot`].
///
/// Exclusively borrows the owning [`WorkerLease`] so two guards cannot alias one slot, while
/// storing `slot_index` directly so cross-thread `Drop` is 100% sound without `thread_local!`.
pub struct EpochGuard<'a> {
    table: &'a WorkerTable,
    slot_index: usize,
    snap_ts: u64,
    epq_snap_ts: Option<u64>,
    epoch: u64,
    owns_slot: bool,
    _exclusive: PhantomData<&'a mut WorkerSlot>,
}

impl<'a> EpochGuard<'a> {
    /// Opens an epoch and snapshot pin with wait-free O(1) stores to the worker's own cache line
    /// against a monotonically non-decreasing `visible` commit clock.
    ///
    /// Publishes initial `(ep0, v0)` before `fence(SeqCst)`, then re-reads `(ep1, v1)` after the
    /// fence and publishes any monotonic advance (`ep1 >= ep0`; `snap_ts` through
    /// [`publish_stable`] until the stored and re-read values agree). Because any concurrent
    /// [`WorkerTable::gc_snapshot`] or [`WorkerTable::open_starts`] either precedes the last fence
    /// (and read `vis <= v1, cur_ep <= ep1`) or follows it (and observes `slot == v1`,
    /// `slot <= ep1`), GC can never miss this guard's returned `(snap_ts, epoch)`.
    pub fn enter(lease: &'a mut WorkerLease<'_>, visible: &AtomicU64) -> Result<Self> {
        let table = lease.table;
        let slot_index = lease.slot_index;
        let slot = table.slot(slot_index).ok_or_else(|| {
            LimboError::InternalError("epoch_slots: missing leased worker slot".into())
        })?;

        let ep0 = table.global_epoch.0.load(Ordering::Acquire);
        let v0 = visible.load(Ordering::Acquire);
        if ep0 == EPOCH_UNPINNED || v0 == TS_UNPINNED {
            return Err(LimboError::IntegerOverflow);
        }

        slot.epoch.store(ep0, Ordering::Release);
        slot.snap_ts.store(v0, Ordering::Release);
        atomic::fence(Ordering::SeqCst);

        let ep1 = table.global_epoch.0.load(Ordering::Acquire);
        let seen = visible.load(Ordering::Acquire);
        let stable = match seen {
            TS_UNPINNED => None,
            _ if seen == v0 => Some(v0),
            _ => publish_stable(&slot.snap_ts, visible, seen),
        };
        let Some(v1) = stable.filter(|_| ep1 != EPOCH_UNPINNED) else {
            slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
            slot.epoch.store(EPOCH_UNPINNED, Ordering::Release);
            return Err(LimboError::IntegerOverflow);
        };
        if ep1 != ep0 {
            slot.epoch.store(ep1, Ordering::Release);
        }

        Ok(Self {
            table,
            slot_index,
            snap_ts: v1,
            epq_snap_ts: None,
            epoch: ep1,
            owns_slot: false,
            _exclusive: PhantomData,
        })
    }

    /// Slot index backing this guard.
    #[inline]
    #[must_use]
    pub fn slot_index(&self) -> usize {
        self.slot_index
    }

    /// Active primary snapshot timestamp protected by this guard.
    #[inline]
    #[must_use]
    pub fn snap_ts(&self) -> u64 {
        self.snap_ts
    }

    /// Active secondary EvalPlanQual snapshot timestamp, if pinned.
    #[inline]
    #[must_use]
    pub fn epq_snap_ts(&self) -> Option<u64> {
        self.epq_snap_ts
    }

    /// Active reclamation epoch protected by this guard.
    #[inline]
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Pins a secondary EvalPlanQual snapshot timestamp from `visible` onto this worker's
    /// dedicated `epq_snap_ts` slot without altering `snap_ts` and without touching any mutex.
    pub fn pin_epq(&mut self, visible: &AtomicU64) -> Result<u64> {
        let slot = self.table.slot(self.slot_index).ok_or_else(|| {
            LimboError::InternalError("epoch_slots: missing guard worker slot".into())
        })?;
        let v0 = visible.load(Ordering::Acquire);
        if v0 == TS_UNPINNED {
            return Err(LimboError::IntegerOverflow);
        }
        let prev = self.epq_snap_ts.unwrap_or(TS_UNPINNED);
        let Some(v1) = publish_stable(&slot.epq_snap_ts, visible, v0) else {
            slot.epq_snap_ts.store(prev, Ordering::Release);
            return Err(LimboError::IntegerOverflow);
        };
        self.epq_snap_ts = Some(v1);
        Ok(v1)
    }

    /// PostgreSQL EvalPlanQual (`Clock::follow`) transition: preserves the original statement
    /// snapshot in `epq_snap_ts` (if not already pinned) and advances `snap_ts` to `visible`
    /// atomically without any gap where GC could advance past the preserved snapshot.
    pub fn follow_epq(&mut self, visible: &AtomicU64) -> Result<u64> {
        let slot = self.table.slot(self.slot_index).ok_or_else(|| {
            LimboError::InternalError("epoch_slots: missing guard worker slot".into())
        })?;
        let v0 = visible.load(Ordering::Acquire);
        if v0 == TS_UNPINNED {
            return Err(LimboError::IntegerOverflow);
        }

        let prev_epq = self.epq_snap_ts;
        let prev_snap = self.snap_ts;

        // Publish `epq_snap_ts` BEFORE updating `snap_ts` (matching `gc_snapshot`'s read order:
        // `snap_ts` then `epq_snap_ts`).
        if prev_epq.is_none() {
            slot.epq_snap_ts.store(prev_snap, Ordering::Release);
            atomic::fence(Ordering::SeqCst);
        }

        let Some(v1) = publish_stable(&slot.snap_ts, visible, v0) else {
            slot.snap_ts.store(prev_snap, Ordering::Release);
            if prev_epq.is_none() {
                slot.epq_snap_ts.store(TS_UNPINNED, Ordering::Release);
            }
            return Err(LimboError::IntegerOverflow);
        };
        if prev_epq.is_none() {
            self.epq_snap_ts = Some(prev_snap);
        }
        self.snap_ts = v1;
        Ok(v1)
    }

    /// Releases the secondary EvalPlanQual snapshot pin while keeping `snap_ts` and `epoch` live.
    #[inline]
    pub fn clear_epq(&mut self) {
        if let Some(slot) = self.table.slot(self.slot_index) {
            slot.epq_snap_ts.store(TS_UNPINNED, Ordering::Release);
        }
        self.epq_snap_ts = None;
    }

    /// Advances `snap_ts` to `visible` and clears any secondary EPQ pin (`READ COMMITTED`
    /// statement boundary `Clock::renew`).
    pub fn renew(&mut self, visible: &AtomicU64) -> Result<u64> {
        let slot = self.table.slot(self.slot_index).ok_or_else(|| {
            LimboError::InternalError("epoch_slots: missing guard worker slot".into())
        })?;
        let v0 = visible.load(Ordering::Acquire);
        if v0 == TS_UNPINNED {
            return Err(LimboError::IntegerOverflow);
        }
        let prev_snap = self.snap_ts;
        let Some(v1) = publish_stable(&slot.snap_ts, visible, v0) else {
            slot.snap_ts.store(prev_snap, Ordering::Release);
            return Err(LimboError::IntegerOverflow);
        };
        slot.epq_snap_ts.store(TS_UNPINNED, Ordering::Release);
        self.snap_ts = v1;
        self.epq_snap_ts = None;
        Ok(v1)
    }

    /// Publishes an active writer generation/bitset on this guard's worker slot.
    #[inline]
    pub fn set_writing_gen(&mut self, generation: u64) {
        if let Some(slot) = self.table.slot(self.slot_index) {
            slot.writing_gen.store(generation, Ordering::Release);
        }
    }

    /// Clears this guard's active writer generation back to `0`.
    #[inline]
    pub fn clear_writing_gen(&mut self) {
        self.set_writing_gen(0);
    }

    /// Reads this guard's current writer generation/bitset word.
    #[inline]
    #[must_use]
    pub fn writing_gen(&self) -> u64 {
        self.table
            .slot(self.slot_index)
            .map_or(0, WorkerSlot::writing_gen)
    }
}

impl Drop for EpochGuard<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.table.slot(self.slot_index) {
            slot.epq_snap_ts.store(TS_UNPINNED, Ordering::Release);
            slot.snap_ts.store(TS_UNPINNED, Ordering::Release);
            slot.epoch.store(EPOCH_UNPINNED, Ordering::Release);
            if self.owns_slot {
                slot.writing_gen.store(0, Ordering::Release);
                slot.release_slot();
            }
        }
    }
}

/// Explicit lifecycle state of one slot inside [`TreeTable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreeSlotState {
    Empty,
    Initializing,
    Live,
    Dropping,
    Dropped { drop_epoch: u64 },
    Reclaimed,
}

struct TreeSlot<T> {
    state: AtomicU8,
    drop_epoch: AtomicU64,
    value: OnceLock<T>,
}

impl<T> TreeSlot<T> {
    fn new() -> Self {
        Self {
            state: AtomicU8::new(TREE_EMPTY),
            drop_epoch: AtomicU64::new(EPOCH_UNPINNED),
            value: OnceLock::new(),
        }
    }

    fn inspect_state(&self) -> TreeSlotState {
        match self.state.load(Ordering::Acquire) {
            TREE_EMPTY => TreeSlotState::Empty,
            TREE_INITIALIZING => TreeSlotState::Initializing,
            TREE_LIVE => TreeSlotState::Live,
            TREE_DROPPING => TreeSlotState::Dropping,
            TREE_DROPPED => TreeSlotState::Dropped {
                drop_epoch: self.drop_epoch.load(Ordering::Acquire),
            },
            TREE_RECLAIMED => TreeSlotState::Reclaimed,
            _ => TreeSlotState::Empty,
        }
    }
}

#[derive(Clone, Copy)]
struct RetiredTree {
    id: u64,
    drop_epoch: u64,
}

/// Append-only, power-of-two segmented, epoch-pinned tree directory (`pool.rs::Slots` layout).
///
/// Hot reads (`get`) execute with **zero locks, zero `Arc::clone`, zero heap allocations, and
/// zero writes**, returning `&'g T` lifetime-bound to the caller's [`EpochGuard`]. Segments never
/// move or reallocate once published.
pub struct TreeTable<T> {
    max_trees: usize,
    next_id: AtomicU64,
    buckets: [OnceLock<Box<[TreeSlot<T>]>>; TREE_BUCKETS],
    pending_retired: AtomicUsize,
    retired: Mutex<Vec<RetiredTree>>,
}

impl<T> TreeTable<T> {
    /// Creates a bounded tree table supporting IDs `1..=max_trees`. Refuses `0` and `usize::MAX`.
    pub fn new(max_trees: usize) -> Result<Self> {
        if max_trees == 0 || max_trees == usize::MAX {
            return Err(LimboError::InvalidArgument(
                "tree table max_trees must be in 1..usize::MAX".into(),
            ));
        }
        Ok(Self {
            max_trees,
            next_id: AtomicU64::new(1),
            buckets: std::array::from_fn(|_| OnceLock::new()),
            pending_retired: AtomicUsize::new(0),
            retired: Mutex::new(Vec::new()),
        })
    }

    /// Configured maximum tree ID (`1..=capacity`).
    #[inline]
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.max_trees
    }

    /// Maps tree ID (`>= 1`) to `(bucket_index, slot_offset)` matching `pool.rs::Slots::at`.
    #[inline]
    fn locate(&self, id: u64) -> Option<(usize, usize)> {
        if id == 0 {
            return None;
        }
        let max_id = u64::try_from(self.max_trees).ok()?;
        if id > max_id {
            return None;
        }
        let b_u32 = 63u32.checked_sub(id.leading_zeros())?;
        let first = 1u64.checked_shl(b_u32)?;
        let b = usize::try_from(b_u32).ok()?;
        let offset = usize::try_from(id.checked_sub(first)?).ok()?;
        Some((b, offset))
    }

    fn slot_ref(&self, id: u64) -> Option<&TreeSlot<T>> {
        let (b, offset) = self.locate(id)?;
        self.buckets.get(b)?.get()?.get(offset)
    }

    fn ensure_slot(&self, id: u64) -> Result<&TreeSlot<T>> {
        if id == 0 {
            return Err(LimboError::InvalidArgument(
                "tree id must be at least 1".into(),
            ));
        }
        let max_id = u64::try_from(self.max_trees).map_err(|_| LimboError::IntegerOverflow)?;
        if id > max_id {
            return Err(LimboError::DatabaseFull);
        }
        let (b, offset) = self.locate(id).ok_or(LimboError::IntegerOverflow)?;
        let cell = self.buckets.get(b).ok_or(LimboError::IntegerOverflow)?;
        if cell.get().is_none() {
            let b_u32 = u32::try_from(b).map_err(|_| LimboError::IntegerOverflow)?;
            let first = 1u64.checked_shl(b_u32).ok_or(LimboError::IntegerOverflow)?;
            let remaining = max_id
                .checked_sub(first)
                .and_then(|d| d.checked_add(1))
                .ok_or(LimboError::IntegerOverflow)?;
            let bucket_len =
                usize::try_from(first.min(remaining)).map_err(|_| LimboError::IntegerOverflow)?;
            let mut slice = Vec::new();
            slice
                .try_reserve_exact(bucket_len)
                .map_err(|_| LimboError::OutOfMemory)?;
            slice.resize_with(bucket_len, TreeSlot::new);
            let _ = cell.set(slice.into_boxed_slice());
        }
        cell.get()
            .and_then(|s| s.get(offset))
            .ok_or(LimboError::IntegerOverflow)
    }

    /// Inserts `value` at explicit `id` (`1..=capacity`).
    ///
    /// Returns [`LimboError::InvalidArgument`] for `id == 0`, [`LimboError::DatabaseFull`] for
    /// `id > capacity`, and [`LimboError::Conflict`] if `id` is already occupied.
    pub fn insert(&self, id: u64, value: T) -> Result<()> {
        let slot = self.ensure_slot(id)?;
        if slot
            .state
            .compare_exchange(
                TREE_EMPTY,
                TREE_INITIALIZING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return Err(LimboError::Conflict(format!(
                "tree slot {id} is already occupied"
            )));
        }
        if slot.value.set(value).is_err() {
            return Err(LimboError::InternalError(
                "epoch_slots: tree slot OnceLock already initialized".into(),
            ));
        }
        slot.state.store(TREE_LIVE, Ordering::Release);
        Ok(())
    }

    /// Monotonically allocates the next free tree ID (`1..=capacity`), skipping any IDs already
    /// populated via [`TreeTable::insert`]. Returns [`LimboError::DatabaseFull`] when exhausted.
    pub fn allocate(&self, value: T) -> Result<u64> {
        let max_id = u64::try_from(self.max_trees).map_err(|_| LimboError::IntegerOverflow)?;
        loop {
            let mut cur = self.next_id.load(Ordering::Acquire);
            let id = loop {
                if cur > max_id {
                    return Err(LimboError::DatabaseFull);
                }
                let next = cur.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                match self.next_id.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break cur,
                    Err(observed) => cur = observed,
                }
            };

            let slot = self.ensure_slot(id)?;
            if slot
                .state
                .compare_exchange(
                    TREE_EMPTY,
                    TREE_INITIALIZING,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                if slot.value.set(value).is_err() {
                    return Err(LimboError::InternalError(
                        "epoch_slots: allocated tree slot OnceLock already initialized".into(),
                    ));
                }
                slot.state.store(TREE_LIVE, Ordering::Release);
                return Ok(id);
            }
        }
    }

    /// Lock-free, zero-`Arc` lookup of tree `id`, returning `&'g T` lifetime-bound to `_guard`.
    ///
    /// Returns `None` if `id` is out of bounds, empty, dropped, or reclaimed.
    #[inline]
    #[must_use]
    pub fn get<'g>(&'g self, id: u64, _guard: &'g EpochGuard<'_>) -> Option<&'g T> {
        let slot = self.slot_ref(id)?;
        if slot.state.load(Ordering::Acquire) != TREE_LIVE {
            return None;
        }
        slot.value.get()
    }

    /// Lock-free lookup of a live tree slot without pinning an operation epoch, for slot payloads
    /// that self-protect against concurrent reclamation (such as `ArcSwapOption`).
    #[inline]
    pub(super) fn get_live_unpinned(&self, id: u64) -> Option<&T> {
        let slot = self.slot_ref(id)?;
        if slot.state.load(Ordering::Acquire) != TREE_LIVE {
            return None;
        }
        slot.value.get()
    }

    /// Lock-free lookup of any initialized tree slot (`Live` through `Reclaimed`) without pinning
    /// an operation epoch, for rollback restore and post-publish stamping on self-protecting slot
    /// payloads.
    #[inline]
    pub(super) fn get_initialized_unpinned(&self, id: u64) -> Option<&T> {
        let slot = self.slot_ref(id)?;
        if slot.state.load(Ordering::Acquire) < TREE_LIVE {
            return None;
        }
        slot.value.get()
    }

    /// Returns the current lifecycle state of slot `id`, or `None` if `id` is out of range or its
    /// segment has not been allocated.
    #[must_use]
    pub fn state(&self, id: u64) -> Option<TreeSlotState> {
        self.slot_ref(id).map(TreeSlot::inspect_state)
    }

    /// Transitions a live tree `id` to `Dropped` recording `current_epoch`.
    ///
    /// Returns `Ok(true)` if transitioned from `Live`, `Ok(false)` if absent or already dropped.
    /// Callers must advance the global epoch strictly after `drop_tree` returns so reclamation
    /// waits until all readers pinned at or before `current_epoch` exit.
    pub fn drop_tree(&self, id: u64, current_epoch: u64) -> Result<bool> {
        if current_epoch == EPOCH_UNPINNED {
            return Err(LimboError::IntegerOverflow);
        }
        let Some(slot) = self.slot_ref(id) else {
            return Ok(false);
        };
        if slot.state.load(Ordering::Acquire) != TREE_LIVE {
            return Ok(false);
        }
        let mut retired = self.retired.lock();
        retired
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        if slot
            .state
            .compare_exchange(
                TREE_LIVE,
                TREE_DROPPING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return Ok(false);
        }
        slot.drop_epoch.store(current_epoch, Ordering::Release);
        slot.state.store(TREE_DROPPED, Ordering::Release);
        retired.push(RetiredTree {
            id,
            drop_epoch: current_epoch,
        });
        self.pending_retired.fetch_add(1, Ordering::Release);
        Ok(true)
    }

    /// Atomically transitions tree `id` out of `Live`, issues a `SeqCst` fence, advances
    /// `workers`'s global epoch, and records the pre-advance epoch as `drop_epoch`.
    ///
    /// Guarantees that every [`EpochGuard`] created after this epoch bump observes `None` on
    /// [`TreeTable::get`], while every pre-drop reader holds `guard.epoch() <= drop_epoch` so
    /// [`TreeTable::reclaim_retired`] waits until the last pre-drop guard closes.
    pub fn drop_tree_advancing(&self, id: u64, workers: &WorkerTable) -> Result<Option<u64>> {
        let Some(slot) = self.slot_ref(id) else {
            return Ok(None);
        };
        if slot.state.load(Ordering::Acquire) != TREE_LIVE {
            return Ok(None);
        }
        let mut retired = self.retired.lock();
        retired
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        if slot
            .state
            .compare_exchange(
                TREE_LIVE,
                TREE_DROPPING,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return Ok(None);
        }
        atomic::fence(Ordering::SeqCst);
        let new_epoch = match workers.advance_epoch() {
            Ok(ep) => ep,
            Err(err) => {
                slot.state.store(TREE_LIVE, Ordering::Release);
                return Err(err);
            }
        };
        let drop_epoch = new_epoch.saturating_sub(1);
        slot.drop_epoch.store(drop_epoch, Ordering::Release);
        slot.state.store(TREE_DROPPED, Ordering::Release);
        retired.push(RetiredTree { id, drop_epoch });
        self.pending_retired.fetch_add(1, Ordering::Release);
        Ok(Some(drop_epoch))
    }

    /// Number of dropped trees awaiting epoch reclamation.
    #[inline]
    #[must_use]
    pub fn pending_retired_count(&self) -> usize {
        self.pending_retired.load(Ordering::Acquire)
    }

    /// Reclaims every dropped tree whose `drop_epoch < min_active_epoch`, returning the retired
    /// tree IDs.
    #[must_use]
    pub fn reclaim_retired(&self, min_active_epoch: u64) -> Vec<u64> {
        self.reclaim_retired_with(min_active_epoch, |_, _| {})
    }

    /// Reclaims every dropped tree strictly satisfying `min_active_epoch > drop_epoch`, invoking
    /// `on_reclaim(id, &T)` exactly once per retired tree outside all internal locks so callers
    /// can release backing pages/buffers safely.
    #[must_use]
    pub fn reclaim_retired_with<F>(&self, min_active_epoch: u64, mut on_reclaim: F) -> Vec<u64>
    where
        F: FnMut(u64, &T),
    {
        if self.pending_retired.load(Ordering::Acquire) == 0 {
            return Vec::new();
        }
        let ready: Vec<u64> = {
            let mut retired = self.retired.lock();
            let mut eligible = Vec::new();
            retired.retain(|entry| {
                if entry.drop_epoch != EPOCH_UNPINNED && min_active_epoch > entry.drop_epoch {
                    eligible.push(entry.id);
                    false
                } else {
                    true
                }
            });
            self.pending_retired.store(retired.len(), Ordering::Release);
            eligible
        };

        let mut reclaimed = Vec::with_capacity(ready.len());
        for id in ready {
            if let Some(slot) = self.slot_ref(id) {
                if slot
                    .state
                    .compare_exchange(
                        TREE_DROPPED,
                        TREE_RECLAIMED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    )
                    .is_ok()
                {
                    if let Some(val) = slot.value.get() {
                        on_reclaim(id, val);
                    }
                    reclaimed.push(id);
                }
            }
        }
        reclaimed
    }
}

/// Decoded transaction status returned by [`TxnStatusTable::resolve`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnStatus {
    /// Transaction ID has not begun yet or its slab has already been epoch-reclaimed.
    Unknown,
    /// Transaction is currently in-flight (`STATUS_OPEN`).
    Open,
    /// Transaction committed at the given commit timestamp (`1..STATUS_PENDING_BIT`).
    Committed(u64),
    /// Transaction aborted (`STATUS_ABORTED`).
    Aborted,
}

#[inline]
fn decode_txn_status(raw: u64) -> TxnStatus {
    match raw {
        STATUS_OPEN => TxnStatus::Open,
        STATUS_ABORTED => TxnStatus::Aborted,
        STATUS_EMPTY => TxnStatus::Unknown,
        word => TxnStatus::Committed(word & !STATUS_PENDING_BIT),
    }
}

/// A commit [`TxnStatusTable::commit_pending`] made that no release has followed yet.
#[inline]
fn is_pending(word: u64) -> bool {
    word != STATUS_EMPTY && word != STATUS_ABORTED && word & STATUS_PENDING_BIT != 0
}

/// Refuses a commit timestamp a status word can't hold: 0 is [`STATUS_OPEN`]
/// (`InvalidArgument`), and from [`STATUS_PENDING_BIT`] up it would read as a pending commit or a
/// sentinel (`IntegerOverflow`).
fn check_commit_ts(ts: u64) -> Result<()> {
    if ts == STATUS_OPEN {
        return Err(LimboError::InvalidArgument(
            "commit timestamp must be at least 1".into(),
        ));
    }
    if ts >= STATUS_PENDING_BIT {
        return Err(LimboError::IntegerOverflow);
    }
    Ok(())
}

/// Cache-line-isolated slab metadata in [`TxnStatusTable`]'s bounded ring.
///
/// `open_count` is mutated strictly via balanced `fetch_add(1)` / `fetch_sub(1)` pairs (never
/// overwritten with `store(0)` during recycling) so a preempted straggler `begin` rolling back on
/// a recycled ring slot can never underflow `open_count`.
#[repr(align(128))]
struct StatusSlab {
    /// Active mapped `slab_id` (`< SLAB_FREE_BIT`), `SLAB_FREE_BIT | expected_slab_id` when free
    /// and awaiting that exact monotonic generation, `SLAB_CLAIMING` during advancing claim check,
    /// or `SLAB_RECYCLING` while wiping.
    slab_id: AtomicU64,
    /// Lowest `slab_id` allowed to claim this ring slot via `begin_advancing*`; raised to
    /// `slab_id + 1` whenever an advancing caller spills `slab_id` to `OverflowStates`, so a
    /// partially-spilled generation can never later be claimed and zombied.
    min_claimable_slab: AtomicU64,
    phase: AtomicU8,
    open_count: AtomicUsize,
    finalized_count: AtomicUsize,
    retire_epoch: AtomicU64,
    entries: OnceLock<Box<[AtomicU64]>>,
}

impl StatusSlab {
    fn new(initial_slab_id: u64) -> Self {
        Self {
            slab_id: AtomicU64::new(SLAB_FREE_BIT | initial_slab_id),
            min_claimable_slab: AtomicU64::new(0),
            phase: AtomicU8::new(PHASE_ACTIVE),
            open_count: AtomicUsize::new(0),
            finalized_count: AtomicUsize::new(0),
            retire_epoch: AtomicU64::new(EPOCH_UNPINNED),
            entries: OnceLock::new(),
        }
    }

    fn ensure_entries(&self, slab_len: usize) -> Result<&[AtomicU64]> {
        if let Some(entries) = self.entries.get() {
            return Ok(entries);
        }
        let mut buf = Vec::new();
        buf.try_reserve_exact(slab_len)
            .map_err(|_| LimboError::OutOfMemory)?;
        buf.resize_with(slab_len, || AtomicU64::new(STATUS_EMPTY));
        let _ = self.entries.set(buf.into_boxed_slice());
        self.entries
            .get()
            .map(Box::as_ref)
            .ok_or_else(|| LimboError::InternalError("epoch_slots: missing slab entries".into()))
    }
}

/// When a finalized transaction stops holding its slab open.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Release {
    Now,
    Later,
}

/// How [`TxnStatusTable::retire_inner`] stamps a sealed slab's `retire_epoch`.
enum RetireEpoch<'a> {
    Fixed(u64),
    Advance(&'a WorkerTable),
}

/// RAII Dekker pin keeping `slab.open_count >= 1` while `release_committed` or `finalize_as`
/// inspects and mutates a status word, dropping `release_count` on exit (`1` on error or deferred
/// release, `2` when also releasing `begin`'s pin atomically).
struct SlabPin<'a> {
    slab: &'a StatusSlab,
    release_count: usize,
}

impl Drop for SlabPin<'_> {
    fn drop(&mut self) {
        self.slab
            .open_count
            .fetch_sub(self.release_count, Ordering::AcqRel);
    }
}

/// Lock-free, bounded, epoch-reclaimed direct-indexed transaction status table.
///
/// Replaces `Clock::states: Vec<Mutex<FxHashMap<u64, State>>>` with a fixed ring of `max_slabs`
/// direct-indexed `AtomicU64` slabs (`slab_len` entries each). Every hot operation (`begin`,
/// `commit`, `abort`, `resolve`, `resolve_pinned`) uses zero locks, zero `FxHashMap`, and zero
/// `Arc`.
pub struct TxnStatusTable {
    slab_len: usize,
    slab_len_u64: u64,
    slab_shift: Option<u32>,
    slab_mask: u64,
    max_slabs: usize,
    max_slabs_u64: u64,
    ring_mask: Option<u64>,
    occupied_slabs: AtomicUsize,
    slabs: Box<[StatusSlab]>,
}

impl TxnStatusTable {
    /// Creates a bounded table with `max_slabs` reusable slabs of `slab_len` entries each.
    /// Refuses zero dimensions or overflowing `slab_len * max_slabs`.
    pub fn new(slab_len: usize, max_slabs: usize) -> Result<Self> {
        if slab_len == 0 || max_slabs == 0 {
            return Err(LimboError::InvalidArgument(
                "txn status table slab_len and max_slabs must be at least 1".into(),
            ));
        }
        if slab_len.checked_mul(max_slabs).is_none() {
            return Err(LimboError::IntegerOverflow);
        }
        let slab_len_u64 = u64::try_from(slab_len).map_err(|_| LimboError::IntegerOverflow)?;
        let max_slabs_u64 = u64::try_from(max_slabs).map_err(|_| LimboError::IntegerOverflow)?;
        if max_slabs_u64 >= SLAB_FREE_BIT {
            return Err(LimboError::IntegerOverflow);
        }
        let (slab_shift, slab_mask) = if slab_len_u64.is_power_of_two() {
            (
                Some(slab_len_u64.trailing_zeros()),
                slab_len_u64.saturating_sub(1),
            )
        } else {
            (None, 0)
        };
        let ring_mask = if max_slabs_u64.is_power_of_two() {
            Some(max_slabs_u64.saturating_sub(1))
        } else {
            None
        };
        let mut slabs = Vec::new();
        slabs
            .try_reserve_exact(max_slabs)
            .map_err(|_| LimboError::OutOfMemory)?;
        for ring_idx in 0..max_slabs {
            let initial_id = u64::try_from(ring_idx).map_err(|_| LimboError::IntegerOverflow)?;
            slabs.push(StatusSlab::new(initial_id));
        }

        Ok(Self {
            slab_len,
            slab_len_u64,
            slab_shift,
            slab_mask,
            max_slabs,
            max_slabs_u64,
            ring_mask,
            occupied_slabs: AtomicUsize::new(0),
            slabs: slabs.into_boxed_slice(),
        })
    }

    /// Creates a bounded power-of-two status slab ring for `Clock` (infallible for statically
    /// valid non-zero power-of-two `slab_len` and `max_slabs`).
    pub(super) fn new_ring_infallible(slab_len: usize, max_slabs: usize) -> Self {
        let slab_len = slab_len.max(1);
        let max_slabs = max_slabs.max(1);
        let slab_len_u64 = u64::try_from(slab_len).unwrap_or(1);
        let max_slabs_u64 = u64::try_from(max_slabs).unwrap_or(1);
        let (slab_shift, slab_mask) = if slab_len_u64.is_power_of_two() {
            (
                Some(slab_len_u64.trailing_zeros()),
                slab_len_u64.saturating_sub(1),
            )
        } else {
            (None, 0)
        };
        let ring_mask = if max_slabs_u64.is_power_of_two() {
            Some(max_slabs_u64.saturating_sub(1))
        } else {
            None
        };
        let mut slabs = Vec::with_capacity(max_slabs);
        for ring_idx in 0..max_slabs {
            let initial_id = u64::try_from(ring_idx).unwrap_or(0);
            slabs.push(StatusSlab::new(initial_id));
        }
        Self {
            slab_len,
            slab_len_u64,
            slab_shift,
            slab_mask,
            max_slabs,
            max_slabs_u64,
            ring_mask,
            occupied_slabs: AtomicUsize::new(0),
            slabs: slabs.into_boxed_slice(),
        }
    }

    /// O(1) count of currently occupied (non-free) slabs in the ring.
    #[inline]
    #[must_use]
    pub fn occupied_slabs(&self) -> usize {
        self.occupied_slabs.load(Ordering::Acquire)
    }

    /// Number of transaction status words per slab.
    #[inline]
    #[must_use]
    pub fn slab_len(&self) -> usize {
        self.slab_len
    }

    /// Maximum number of concurrent slabs in the bounded ring.
    #[inline]
    #[must_use]
    pub fn max_slabs(&self) -> usize {
        self.max_slabs
    }

    /// Maximum total transaction IDs resident concurrently (`slab_len * max_slabs`).
    #[inline]
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.slab_len.saturating_mul(self.max_slabs)
    }

    #[inline]
    fn locate(&self, txn_id: u64) -> Option<(u64, usize, usize)> {
        let (slab_id, offset_u64) = match self.slab_shift {
            Some(shift) => (txn_id.checked_shr(shift)?, txn_id & self.slab_mask),
            None => (
                txn_id.checked_div(self.slab_len_u64)?,
                txn_id.checked_rem(self.slab_len_u64)?,
            ),
        };
        if slab_id >= SLAB_FREE_BIT {
            return None;
        }
        let ring_u64 = match self.ring_mask {
            Some(mask) => slab_id & mask,
            None => slab_id.checked_rem(self.max_slabs_u64)?,
        };
        let ring_idx = usize::try_from(ring_u64).ok()?;
        let offset = usize::try_from(offset_u64).ok()?;
        Some((slab_id, ring_idx, offset))
    }

    /// Registers `txn_id` as [`TxnStatus::Open`].
    ///
    /// A free ring slot is claimed only by the exact generation it awaits, so a caller retrying
    /// `txn_id` on [`LimboError::Busy`] never has its slot taken by a later generation.
    ///
    /// Returns [`LimboError::Busy`] when the target ring slab is still occupied by an unreclaimed
    /// older slab, awaits another generation or holds one `begin_advancing_or_skip` poisoned,
    /// [`LimboError::Conflict`] if `txn_id` was already begun, or [`LimboError::IntegerOverflow`]
    /// if `txn_id` maps past the representable slab range.
    pub fn begin(&self, txn_id: u64) -> Result<()> {
        self.begin_inner(txn_id, false, false)
    }

    /// [`TxnStatusTable::begin`] for a caller that skips generations already spilled to overflow:
    /// a free ring slot awaiting an older generation is claimed by `txn_id`'s later one unless
    /// that generation was poisoned by [`TxnStatusTable::begin_advancing_or_skip`].
    pub(crate) fn begin_advancing(&self, txn_id: u64) -> Result<()> {
        self.begin_inner(txn_id, true, false)
    }

    /// Final advancing attempt before spilling `txn_id` to `OverflowStates`: if the ring slot
    /// cannot accept `txn_id`'s slab, poisons `slab_id` in `min_claimable_slab` (with a `SeqCst`
    /// handshake against concurrent claims) so no concurrent or future caller can claim a partial
    /// slab whose `finalized_count` would stay below `slab_len` forever.
    pub(crate) fn begin_advancing_or_skip(&self, txn_id: u64) -> Result<()> {
        self.begin_inner(txn_id, true, true)
    }

    fn begin_inner(&self, txn_id: u64, allow_skip: bool, poison_on_busy: bool) -> Result<()> {
        let (slab_id, ring_idx, offset) = self.locate(txn_id).ok_or(LimboError::IntegerOverflow)?;
        let slab = self
            .slabs
            .get(ring_idx)
            .ok_or_else(|| LimboError::InternalError("epoch_slots: missing status slab".into()))?;
        let entries = slab.ensure_entries(self.slab_len)?;

        let mut poisoned_retry = false;
        #[cfg(not(shuttle))]
        let mut claiming_spins = 0u32;
        loop {
            // After poisoning, this load is the second half of the Dekker handshake with a
            // claimer's `SeqCst` CAS then `min_claimable_slab` load, so it must be `SeqCst` too.
            let cur = slab.slab_id.load(if poisoned_retry {
                Ordering::SeqCst
            } else {
                Ordering::Acquire
            });
            if cur == SLAB_CLAIMING {
                #[cfg(shuttle)]
                shuttle::thread::yield_now();
                #[cfg(not(shuttle))]
                {
                    if claiming_spins < CLAIMING_SPIN_LIMIT {
                        claiming_spins = claiming_spins.saturating_add(1);
                        std::hint::spin_loop();
                    } else {
                        std::thread::yield_now();
                    }
                }
                continue;
            }
            let awaited = cur & !SLAB_FREE_BIT;
            let claimable = awaited == slab_id || (allow_skip && awaited < slab_id);
            if cur >= SLAB_FREE_BIT && cur != SLAB_RECYCLING && claimable {
                if slab_id < slab.min_claimable_slab.load(Ordering::Acquire) {
                    return Err(LimboError::Busy);
                }
                match slab.slab_id.compare_exchange(
                    cur,
                    SLAB_CLAIMING,
                    Ordering::SeqCst,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        if slab_id < slab.min_claimable_slab.load(Ordering::SeqCst) {
                            slab.slab_id.store(cur, Ordering::Release);
                            return Err(LimboError::Busy);
                        }
                        slab.slab_id.store(slab_id, Ordering::SeqCst);
                        self.occupied_slabs.fetch_add(1, Ordering::AcqRel);
                    }
                    Err(observed) if observed == slab_id => {}
                    Err(observed) if observed == SLAB_CLAIMING => continue,
                    Err(_) => {
                        if poison_on_busy && !poisoned_retry {
                            slab.min_claimable_slab
                                .fetch_max(slab_id.saturating_add(1), Ordering::SeqCst);
                            poisoned_retry = true;
                            continue;
                        }
                        return Err(LimboError::Busy);
                    }
                }
            } else if cur != slab_id {
                if poison_on_busy && !poisoned_retry {
                    slab.min_claimable_slab
                        .fetch_max(slab_id.saturating_add(1), Ordering::SeqCst);
                    poisoned_retry = true;
                    continue;
                }
                return Err(LimboError::Busy);
            }
            break;
        }

        // Dekker handshake with `retire_before`: increment `open_count` with `SeqCst` before
        // checking `phase == PHASE_ACTIVE && slab_id == target` so a concurrent retirement cannot
        // seal the slab out from under us.
        slab.open_count.fetch_add(1, Ordering::SeqCst);
        if slab.phase.load(Ordering::SeqCst) != PHASE_ACTIVE
            || slab.slab_id.load(Ordering::SeqCst) != slab_id
        {
            slab.open_count.fetch_sub(1, Ordering::AcqRel);
            return Err(LimboError::Busy);
        }

        let cell = entries
            .get(offset)
            .ok_or_else(|| LimboError::InternalError("epoch_slots: missing slab entry".into()))?;
        if cell
            .compare_exchange(
                STATUS_EMPTY,
                STATUS_OPEN,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            slab.open_count.fetch_sub(1, Ordering::AcqRel);
            return Err(LimboError::Conflict(format!(
                "transaction {txn_id} is already registered"
            )));
        }
        Ok(())
    }

    /// Atomically transitions `txn_id` from `Open` to `Committed(ts)`.
    ///
    /// Refuses `ts == 0` (`InvalidArgument`), `ts >= STATUS_PENDING_BIT` (`IntegerOverflow`),
    /// unknown `txn_id` (`NoSuchTransactionID`), or already finalized `txn_id` (`Conflict`).
    pub fn commit(&self, txn_id: u64, ts: u64) -> Result<()> {
        check_commit_ts(ts)?;
        self.finalize(txn_id, ts)
    }

    /// [`TxnStatusTable::commit`] that keeps `txn_id`'s slab from retiring until
    /// [`TxnStatusTable::release_committed`]: the committer still names `txn_id` in rows it has
    /// yet to stamp with `ts`, and a reader resolving one must find the status.
    pub fn commit_pending(&self, txn_id: u64, ts: u64) -> Result<()> {
        check_commit_ts(ts)?;
        self.finalize_as(txn_id, ts | STATUS_PENDING_BIT, Release::Later)
    }

    /// Fast-path [`TxnStatusTable::commit_pending`] for a transaction currently known to be open
    /// (holding `slab.open_count >= 1` from [`TxnStatusTable::begin`]), avoiding the redundant
    /// `SeqCst` slab pin/unpin pair inside the parallel commit window.
    #[inline]
    pub(super) fn commit_pending_open(&self, txn_id: u64, ts: u64) -> Result<()> {
        check_commit_ts(ts)?;
        let (slab_id, ring_idx, offset) = self.locate(txn_id).ok_or(LimboError::IntegerOverflow)?;
        let slab = self
            .slabs
            .get(ring_idx)
            .ok_or_else(|| LimboError::InternalError("epoch_slots: missing status slab".into()))?;
        if slab.slab_id.load(Ordering::Acquire) != slab_id {
            return Err(LimboError::NoSuchTransactionID(txn_id.to_string()));
        }
        let Some(entries) = slab.entries.get() else {
            return Err(LimboError::NoSuchTransactionID(txn_id.to_string()));
        };
        let cell = entries
            .get(offset)
            .ok_or_else(|| LimboError::InternalError("epoch_slots: missing slab entry".into()))?;
        match cell.compare_exchange(
            STATUS_OPEN,
            ts | STATUS_PENDING_BIT,
            Ordering::Release,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                // While this transaction holds its `begin` open_count (released only by
                // `release_committed`), `slab` cannot retire or recycle.
                slab.finalized_count.fetch_add(1, Ordering::AcqRel);
                Ok(())
            }
            Err(STATUS_EMPTY) => Err(LimboError::NoSuchTransactionID(txn_id.to_string())),
            Err(_) => Err(LimboError::Conflict(format!(
                "transaction {txn_id} is already finalized"
            ))),
        }
    }

    fn pin_active_slab<'a>(slab: &'a StatusSlab, slab_id: u64, txn_id: u64) -> Result<SlabPin<'a>> {
        loop {
            if slab.slab_id.load(Ordering::Acquire) != slab_id {
                return Err(LimboError::NoSuchTransactionID(txn_id.to_string()));
            }
            // Dekker handshake with `retire_inner`: pin `open_count` with `SeqCst` before checking
            // `phase == PHASE_ACTIVE && slab_id == target` so the slab cannot retire or recycle
            // out from under `release_committed` or `finalize_as`.
            slab.open_count.fetch_add(1, Ordering::SeqCst);
            let phase = slab.phase.load(Ordering::SeqCst);
            if slab.slab_id.load(Ordering::SeqCst) != slab_id {
                slab.open_count.fetch_sub(1, Ordering::AcqRel);
                return Err(LimboError::NoSuchTransactionID(txn_id.to_string()));
            }
            match phase {
                PHASE_ACTIVE => {
                    return Ok(SlabPin {
                        slab,
                        release_count: 1,
                    });
                }
                PHASE_SEALING => {
                    slab.open_count.fetch_sub(1, Ordering::AcqRel);
                    #[cfg(shuttle)]
                    shuttle::thread::yield_now();
                    #[cfg(not(shuttle))]
                    std::hint::spin_loop();
                }
                _ => {
                    slab.open_count.fetch_sub(1, Ordering::AcqRel);
                    return Err(LimboError::NoSuchTransactionID(txn_id.to_string()));
                }
            }
        }
    }

    /// Lets `txn_id`'s slab retire once more after [`TxnStatusTable::commit_pending`], once. Refuses
    /// an id whose slab is not the one it committed in or that never began (`NoSuchTransactionID`),
    /// and one with no pending commit, open, aborted, committed outright or already released
    /// (`Conflict`), leaving its slab's open count as it was.
    pub fn release_committed(&self, txn_id: u64) -> Result<()> {
        let (slab_id, ring_idx, offset) = self.locate(txn_id).ok_or(LimboError::IntegerOverflow)?;
        let slab = self
            .slabs
            .get(ring_idx)
            .ok_or_else(|| LimboError::InternalError("epoch_slots: missing status slab".into()))?;
        let mut pin = Self::pin_active_slab(slab, slab_id, txn_id)?;
        let Some(entries) = slab.entries.get() else {
            return Err(LimboError::NoSuchTransactionID(txn_id.to_string()));
        };
        let cell = entries
            .get(offset)
            .ok_or_else(|| LimboError::InternalError("epoch_slots: missing slab entry".into()))?;
        let word = cell.load(Ordering::Acquire);
        if word == STATUS_EMPTY {
            return Err(LimboError::NoSuchTransactionID(txn_id.to_string()));
        }
        let not_pending =
            || LimboError::Conflict(format!("transaction {txn_id} has no pending commit"));
        if !is_pending(word) {
            return Err(not_pending());
        }
        cell.compare_exchange(
            word,
            word & !STATUS_PENDING_BIT,
            Ordering::AcqRel,
            Ordering::Acquire,
        )
        .map_err(|_| not_pending())?;
        pin.release_count = 2;
        Ok(())
    }

    /// Atomically transitions `txn_id` from `Open` to `Aborted`.
    pub fn abort(&self, txn_id: u64) -> Result<()> {
        self.finalize(txn_id, STATUS_ABORTED)
    }

    /// [`TxnStatusTable::abort`] that keeps `txn_id`'s slab from ever retiring, as
    /// [`TxnStatusTable::commit_pending`] does for a commit left unstamped: leaf cells and version
    /// heads still name `txn_id` and nothing at hand can remove them all, so a reader resolving
    /// one must go on finding it aborted until reopen's recovery drops them.
    pub fn abort_holding(&self, txn_id: u64) -> Result<()> {
        self.finalize_as(txn_id, STATUS_ABORTED, Release::Later)
    }

    /// Accounts for never-begun transaction IDs `[start_id, end_id)` when a connection drops its
    /// leased ID block early, allowing each already-activated slab the block covers to retire
    /// cleanly once all its begun transactions finish. Each slab is credited only the IDs inside
    /// it, so a block reaching past its slab's end can never retire that slab early.
    pub(super) fn abandon_unused(&self, start_id: u64, end_id: u64) {
        let mut next = start_id;
        while next < end_id {
            let Some((slab_id, ring_idx, offset)) = self.locate(next) else {
                return;
            };
            let in_slab = usize::try_from(end_id.saturating_sub(next))
                .unwrap_or(usize::MAX)
                .min(self.slab_len.saturating_sub(offset));
            let Some(step) = u64::try_from(in_slab).ok().filter(|&n| n > 0) else {
                return;
            };
            if let Some(slab) = self.slabs.get(ring_idx) {
                if let Ok(pin) = Self::pin_active_slab(slab, slab_id, next) {
                    let max_len = self.slab_len;
                    let _ = slab.finalized_count.try_update(
                        Ordering::AcqRel,
                        Ordering::Acquire,
                        |cur| Some(cur.saturating_add(in_slab).min(max_len)),
                    );
                    drop(pin);
                }
            }
            next = next.saturating_add(step);
        }
    }

    fn finalize(&self, txn_id: u64, target_word: u64) -> Result<()> {
        self.finalize_as(txn_id, target_word, Release::Now)
    }

    fn finalize_as(&self, txn_id: u64, target_word: u64, release: Release) -> Result<()> {
        let (slab_id, ring_idx, offset) = self.locate(txn_id).ok_or(LimboError::IntegerOverflow)?;
        let slab = self
            .slabs
            .get(ring_idx)
            .ok_or_else(|| LimboError::InternalError("epoch_slots: missing status slab".into()))?;
        let mut pin = Self::pin_active_slab(slab, slab_id, txn_id)?;
        let Some(entries) = slab.entries.get() else {
            return Err(LimboError::NoSuchTransactionID(txn_id.to_string()));
        };
        let cell = entries
            .get(offset)
            .ok_or_else(|| LimboError::InternalError("epoch_slots: missing slab entry".into()))?;

        match cell.compare_exchange(
            STATUS_OPEN,
            target_word,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                // Increment `finalized_count` strictly BEFORE `pin` drops `open_count`: while
                // `open_count >= 1`, `slab` cannot retire or recycle; after `pin` drops, never
                // touch `slab` again so a preempted finalizer cannot ABA a recycled slab.
                slab.finalized_count.fetch_add(1, Ordering::AcqRel);
                if release == Release::Now {
                    pin.release_count = 2;
                }
                Ok(())
            }
            Err(STATUS_EMPTY) => Err(LimboError::NoSuchTransactionID(txn_id.to_string())),
            Err(_) => Err(LimboError::Conflict(format!(
                "transaction {txn_id} is already finalized"
            ))),
        }
    }

    /// Lock-free status lookup safe even without an active [`EpochGuard`].
    #[inline]
    #[must_use]
    pub fn resolve(&self, txn_id: u64) -> TxnStatus {
        let Some((slab_id, ring_idx, offset)) = self.locate(txn_id) else {
            return TxnStatus::Unknown;
        };
        let Some(slab) = self.slabs.get(ring_idx) else {
            return TxnStatus::Unknown;
        };
        if slab.slab_id.load(Ordering::Acquire) != slab_id {
            return TxnStatus::Unknown;
        }
        let Some(entries) = slab.entries.get() else {
            return TxnStatus::Unknown;
        };
        let Some(cell) = entries.get(offset) else {
            return TxnStatus::Unknown;
        };
        let raw = cell.load(Ordering::Acquire);
        if slab.slab_id.load(Ordering::Acquire) != slab_id {
            return TxnStatus::Unknown;
        }
        decode_txn_status(raw)
    }

    /// Epoch-pinned hot-path status lookup: verifies slab identity before and after loading the
    /// status cell so a recycled slab never returns a newer transaction's status.
    #[inline]
    #[must_use]
    pub fn resolve_pinned(&self, txn_id: u64, _guard: &EpochGuard<'_>) -> TxnStatus {
        let Some((slab_id, ring_idx, offset)) = self.locate(txn_id) else {
            return TxnStatus::Unknown;
        };
        let Some(slab) = self.slabs.get(ring_idx) else {
            return TxnStatus::Unknown;
        };
        if slab.slab_id.load(Ordering::Acquire) != slab_id {
            return TxnStatus::Unknown;
        }
        let Some(entries) = slab.entries.get() else {
            return TxnStatus::Unknown;
        };
        let Some(cell) = entries.get(offset) else {
            return TxnStatus::Unknown;
        };
        let raw = cell.load(Ordering::Acquire);
        if slab.slab_id.load(Ordering::Acquire) != slab_id {
            return TxnStatus::Unknown;
        }
        decode_txn_status(raw)
    }

    /// Stamps `current_epoch` on every completely filled and finalized slab (`finalized ==
    /// slab_len && open == 0`), marking it ready for [`TxnStatusTable::reclaim`] once
    /// `min_active_epoch > current_epoch`.
    pub fn retire_completed(&self, current_epoch: u64) -> Result<usize> {
        self.retire_inner(None, RetireEpoch::Fixed(current_epoch))
    }

    /// Atomically seals every completely filled and finalized slab (`PHASE_ACTIVE ->
    /// PHASE_SEALING`), issues a `SeqCst` fence, advances `workers`'s global epoch, stamps
    /// `retire_epoch = new_epoch - 1`, and publishes `PHASE_RETIRED` (mirroring
    /// [`TreeTable::drop_tree_advancing`]).
    pub fn retire_completed_advancing(&self, workers: &WorkerTable) -> Result<usize> {
        self.retire_inner(None, RetireEpoch::Advance(workers))
    }

    /// Retires every completed slab and every sparsely-populated active slab whose entire ID
    /// range lies strictly below `min_future_txn_id` and currently has `open_count == 0`.
    pub fn retire_before(&self, min_future_txn_id: u64, current_epoch: u64) -> Result<usize> {
        self.retire_inner(Some(min_future_txn_id), RetireEpoch::Fixed(current_epoch))
    }

    fn retire_inner(
        &self,
        min_future_txn_id: Option<u64>,
        epoch: RetireEpoch<'_>,
    ) -> Result<usize> {
        if let RetireEpoch::Fixed(current_epoch) = epoch {
            if current_epoch == EPOCH_UNPINNED {
                return Err(LimboError::IntegerOverflow);
            }
        }
        let mut newly_retired = 0usize;
        for slab in self.slabs.iter() {
            let sid = slab.slab_id.load(Ordering::Acquire);
            if sid >= SLAB_FREE_BIT {
                continue;
            }
            if slab.phase.load(Ordering::Acquire) != PHASE_ACTIVE {
                continue;
            }
            let fully_done = slab.finalized_count.load(Ordering::Acquire) == self.slab_len
                && slab.open_count.load(Ordering::Acquire) == 0;
            let below_cutoff = match min_future_txn_id {
                Some(cutoff) => {
                    let slab_end = sid
                        .checked_add(1)
                        .and_then(|next| next.checked_mul(self.slab_len_u64));
                    slab_end.is_some_and(|end| end <= cutoff)
                        && slab.open_count.load(Ordering::Acquire) == 0
                }
                None => false,
            };
            if !fully_done && !below_cutoff {
                continue;
            }
            if slab
                .phase
                .compare_exchange(
                    PHASE_ACTIVE,
                    PHASE_SEALING,
                    Ordering::SeqCst,
                    Ordering::Acquire,
                )
                .is_err()
            {
                continue;
            }
            // Dekker + ABA re-check against concurrent `begin`, `finalize_as`, `release_committed`,
            // and slab recycling.
            let still_same_slab = slab.slab_id.load(Ordering::SeqCst) == sid;
            let still_no_open = slab.open_count.load(Ordering::SeqCst) == 0;
            let still_eligible =
                below_cutoff || slab.finalized_count.load(Ordering::Acquire) == self.slab_len;
            if !still_same_slab || !still_no_open || !still_eligible {
                slab.phase.store(PHASE_ACTIVE, Ordering::Release);
                continue;
            }
            let retire_epoch = match epoch {
                RetireEpoch::Fixed(ep) => ep,
                RetireEpoch::Advance(workers) => {
                    atomic::fence(Ordering::SeqCst);
                    match workers.advance_epoch() {
                        Ok(new_epoch) => new_epoch.saturating_sub(1),
                        Err(err) => {
                            slab.phase.store(PHASE_ACTIVE, Ordering::Release);
                            return Err(err);
                        }
                    }
                }
            };
            slab.retire_epoch.store(retire_epoch, Ordering::Release);
            slab.phase.store(PHASE_RETIRED, Ordering::Release);
            newly_retired = newly_retired.saturating_add(1);
        }
        Ok(newly_retired)
    }

    /// Reclaims and recycles every retired slab strictly satisfying
    /// `min_active_epoch > retire_epoch`, making its ring slot immediately reusable by `begin`.
    #[must_use]
    pub fn reclaim(&self, min_active_epoch: u64) -> usize {
        let mut reclaimed = 0usize;
        for slab in self.slabs.iter() {
            let sid = slab.slab_id.load(Ordering::Acquire);
            if sid >= SLAB_FREE_BIT {
                continue;
            }
            if slab.phase.load(Ordering::Acquire) != PHASE_RETIRED {
                continue;
            }
            let retire_ep = slab.retire_epoch.load(Ordering::Acquire);
            if retire_ep == EPOCH_UNPINNED || min_active_epoch <= retire_ep {
                continue;
            }
            if slab
                .phase
                .compare_exchange(
                    PHASE_RETIRED,
                    PHASE_RECYCLING,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
            {
                continue;
            }
            // ABA re-check under exclusive `PHASE_RECYCLING` ownership: a concurrent reclaimer
            // may have recycled and re-retired this ring slot at a newer epoch while we were
            // preempted before the CAS.
            let actual_sid = slab.slab_id.load(Ordering::Acquire);
            let actual_ep = slab.retire_epoch.load(Ordering::Acquire);
            if actual_sid != sid || actual_ep == EPOCH_UNPINNED || min_active_epoch <= actual_ep {
                slab.phase.store(PHASE_RETIRED, Ordering::Release);
                continue;
            }
            slab.slab_id.store(SLAB_RECYCLING, Ordering::Release);
            atomic::fence(Ordering::SeqCst);
            if let Some(entries) = slab.entries.get() {
                for cell in entries.iter() {
                    cell.store(STATUS_EMPTY, Ordering::Release);
                }
            }
            slab.finalized_count.store(0, Ordering::Relaxed);
            slab.retire_epoch.store(EPOCH_UNPINNED, Ordering::Relaxed);
            let next_free_tag = actual_sid
                .checked_add(self.max_slabs_u64)
                .filter(|&v| v < SLAB_FREE_BIT)
                .map_or(SLAB_RECYCLING, |next| SLAB_FREE_BIT | next);
            slab.phase.store(PHASE_ACTIVE, Ordering::Release);
            slab.slab_id.store(next_free_tag, Ordering::Release);
            let _ = self
                .occupied_slabs
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                    Some(n.saturating_sub(1))
                });
            reclaimed = reclaimed.saturating_add(1);
        }
        reclaimed
    }

    /// Number of ring slabs currently mapped and not yet retired.
    #[must_use]
    pub fn active_slabs(&self) -> usize {
        let mut count = 0usize;
        for slab in self.slabs.iter() {
            if slab.slab_id.load(Ordering::Acquire) < SLAB_FREE_BIT {
                let phase = slab.phase.load(Ordering::Acquire);
                if phase != PHASE_RETIRED && phase != PHASE_RECYCLING {
                    count = count.saturating_add(1);
                }
            }
        }
        count
    }

    /// Number of ring slabs currently retired and awaiting epoch reclamation.
    #[must_use]
    pub fn retired_slabs(&self) -> usize {
        let mut count = 0usize;
        for slab in self.slabs.iter() {
            if slab.slab_id.load(Ordering::Acquire) < SLAB_FREE_BIT
                && slab.phase.load(Ordering::Acquire) == PHASE_RETIRED
            {
                count = count.saturating_add(1);
            }
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// AC-NS.2.1, AC-T1.8.5 (docs/design/replication.md, "Decision (W38A)"): a snapshot released by
    /// its slot is nobody else's to close. Do: in a table of two slots pin one snapshot released by
    /// its slot and one closed by its timestamp, both at 7, and close timestamp 7.
    /// Expect: the first still holds its slot and its timestamp; once it lets go, both slots can be
    /// taken again.
    #[test]
    fn closing_a_timestamp_never_takes_a_slot_released_by_its_number() {
        let visible = AtomicU64::new(7);
        let table = WorkerTable::new(2).unwrap();
        let (slot, start) = table.pin_read_snapshot_slot(&visible, None).unwrap();
        assert_eq!(start, 7);
        assert_eq!(table.pin_read_snapshot(&visible).unwrap(), 7);

        table.close_read_snapshot(7);
        let held = table.slot(slot).unwrap();
        assert!(held.is_in_use(), "its slot was freed under it");
        assert_eq!(held.active_snap_ts(), Some(7), "collection may pass it");

        table.release_read_snapshot_slot(slot);
        let both = [table.acquire(), table.acquire()];
        assert!(
            both.iter().all(Result::is_ok),
            "a slot was never given back"
        );
    }

    /// S1.1.4. Do: occupy ring slot 0 with `slab_id = 0`, trigger `LimboError::Busy` on wrapped
    /// `slab_id = 2`, retire and reclaim slab 0, then skip generation `slab_id = 2` the way the
    /// clock does (`begin_advancing`) and begin transactions in `slab_id = 4` (ring slot 0) before
    /// retiring and reclaiming again.
    /// Expect: ring slot 0 recovers cleanly without becoming a zombie slab, commits and reports
    /// exact `TxnStatus::Committed` and `occupied_slabs()`, and still rejects older stale
    /// generations (`slab_id = 2` after slab 4 is reclaimed) with `LimboError::Busy` on both
    /// `begin` and `begin_advancing`.
    #[test]
    fn txn_status_table_recovers_ring_slot_after_transient_busy_slab_skip() {
        let workers = WorkerTable::new(4).unwrap();
        let table = TxnStatusTable::new(4, 2).unwrap();
        assert_eq!(table.occupied_slabs(), 0);

        // Fill slab 0 (txn_ids 0..4, ring slot 0).
        for id in 0..4u64 {
            table.begin(id).unwrap();
            table.commit(id, id + 1).unwrap();
        }
        assert_eq!(table.occupied_slabs(), 1);

        // Wrapped slab_id = 2 (txn_id = 8 -> ring slot 0) is refused with Busy while slab 0 lives.
        assert!(matches!(table.begin(8), Err(LimboError::Busy)));

        // Retire and reclaim slab 0; ring slot 0 advances to `SLAB_FREE_BIT | 2`.
        assert_eq!(table.retire_completed_advancing(&workers).unwrap(), 1);
        let vis1 = AtomicU64::new(10);
        let wm = workers.gc_snapshot(&vis1);
        assert_eq!(table.reclaim(wm.min_active_epoch), 1);
        assert_eq!(table.occupied_slabs(), 0);

        // Simulate caller skipping the Busy generation (`slab_id = 2`, ids 8..12) and jumping to
        // `slab_id = 4` (ids 16..20, ring slot 0). Must claim cleanly with no zombie lock-out.
        for id in 16..20u64 {
            table.begin_advancing(id).unwrap();
            table.commit(id, id + 100).unwrap();
            assert_eq!(table.resolve(id), TxnStatus::Committed(id + 100));
        }
        assert_eq!(table.occupied_slabs(), 1);

        // Retire and reclaim slab 4; ring slot 0 advances to `SLAB_FREE_BIT | 6`.
        assert_eq!(table.retire_completed_advancing(&workers).unwrap(), 1);
        let vis2 = AtomicU64::new(200);
        let wm2 = workers.gc_snapshot(&vis2);
        assert_eq!(table.reclaim(wm2.min_active_epoch), 1);
        assert_eq!(table.occupied_slabs(), 0);

        // Stale older generation (`slab_id = 2`, txn_id = 8) must still be refused (anti-ABA).
        assert!(matches!(table.begin(8), Err(LimboError::Busy)));
        assert!(matches!(table.begin_advancing(8), Err(LimboError::Busy)));
        // Future generation (`slab_id = 6`, txn_id = 24) succeeds cleanly.
        table.begin(24).unwrap();
        table.commit(24, 300).unwrap();
        assert_eq!(table.resolve(24), TxnStatus::Committed(300));
        assert_eq!(table.occupied_slabs(), 1);
    }

    /// S1.1.4. Do: in a `4 x 2` ring, fill and reclaim slab 0 so ring slot 0 awaits generation
    /// `slab_id = 2`, then `begin` an id of the later generation `slab_id = 4` (same ring slot)
    /// before the retrying `slab_id = 2` caller begins its ids.
    /// Expect: `begin(16)` is refused `LimboError::Busy` and leaves the slot awaiting
    /// `slab_id = 2`, which then claims it and commits all four ids; while slab 2 lives, a later
    /// generation is refused `Busy` on both `begin` and `begin_advancing` (no stealing, so a
    /// caller that retries its refused id is never starved by later ones).
    #[test]
    fn txn_status_table_begin_never_lets_a_later_generation_take_an_awaited_slot() {
        let workers = WorkerTable::new(4).unwrap();
        let table = TxnStatusTable::new(4, 2).unwrap();
        for id in 0..4u64 {
            table.begin(id).unwrap();
            table.commit(id, id + 1).unwrap();
        }
        assert!(matches!(table.begin(8), Err(LimboError::Busy)));
        assert_eq!(table.retire_completed_advancing(&workers).unwrap(), 1);
        let vis = AtomicU64::new(10);
        let wm = workers.gc_snapshot(&vis);
        assert_eq!(table.reclaim(wm.min_active_epoch), 1);
        assert_eq!(table.occupied_slabs(), 0);

        assert!(matches!(table.begin(16), Err(LimboError::Busy)));
        assert_eq!(table.occupied_slabs(), 0);

        for id in 8..12u64 {
            table.begin(id).unwrap();
            table.commit(id, id + 50).unwrap();
            assert_eq!(table.resolve(id), TxnStatus::Committed(id + 50));
        }
        assert_eq!(table.occupied_slabs(), 1);
        assert!(matches!(table.begin(16), Err(LimboError::Busy)));
        assert!(matches!(table.begin_advancing(16), Err(LimboError::Busy)));
    }

    /// AC-T1.3.6. Do: open two overlapping Steam windows, publish a snapshot while both are open,
    /// then close them one at a time, checking the generation that publish began from at each step.
    /// Expect: the publish overlapped a window while either is open and for every generation read
    /// before the last one closed (two windows never cancel out the way one odd/even epoch did), so
    /// it takes the `publish_stable` path and still pins the newest `visible`.
    #[test]
    fn overlapping_steam_windows_never_read_as_quiet() {
        let workers = WorkerTable::new(4).unwrap();
        let steam = &workers.steam;
        let before = steam.generation();
        let outer = workers.enter_steam_window();
        let inner = workers.enter_steam_window();
        let both_open = steam.generation();
        assert!(
            !steam.quiet_since(both_open),
            "two open windows read as none"
        );

        let pin = AtomicU64::new(TS_UNPINNED);
        let visible = AtomicU64::new(9);
        assert_eq!(publish_snapshot(&pin, &visible, steam, 5), Some(9));
        assert_eq!(pin.load(Ordering::Acquire), 9);

        drop(inner);
        assert!(!steam.quiet_since(both_open), "one window is still open");
        drop(outer);
        assert!(
            !steam.quiet_since(both_open),
            "both windows closed after it began"
        );
        assert!(!steam.quiet_since(before));
        let after = steam.generation();
        assert!(steam.quiet_since(after), "no window opened or closed since");
    }

    /// AC-T1.3.6. Do: leave txn 0 open in slab 0, begin and commit txns 6 and 7 in slab 1, then
    /// abandon the never-begun block `[1, 6)` that reaches from slab 0 into slab 1.
    /// Expect: only slab 1 (every ID finished or abandoned) retires; slab 0 stays active so txn 0
    /// still commits, and retires once it has.
    #[test]
    fn an_abandoned_block_credits_each_slab_only_its_own_ids() {
        let workers = WorkerTable::new(4).unwrap();
        let table = TxnStatusTable::new(4, 2).unwrap();
        table.begin(0).unwrap();
        for id in 6..8u64 {
            table.begin(id).unwrap();
            table.commit(id, id + 1).unwrap();
        }
        table.abandon_unused(1, 6);

        assert_eq!(table.retire_completed_advancing(&workers).unwrap(), 1);
        table.commit(0, 50).unwrap();
        assert_eq!(table.resolve(0), TxnStatus::Committed(50));
        assert_eq!(table.retire_completed_advancing(&workers).unwrap(), 1);
    }

    /// S1.1.4 (v2-ring-pool-gate Blocker 2): after `begin_advancing_or_skip` spills offset 0 of a
    /// wrapped generation while the ring slot is occupied, reclaiming the old slab must still keep
    /// later offsets of that spilled generation from claiming a partial zombie slab, while the
    /// next full generation claims and reclaims cleanly.
    #[test]
    fn begin_advancing_or_skip_poisons_spilled_slab_and_recovers_next_generation() {
        let workers = WorkerTable::new(4).unwrap();
        let table = TxnStatusTable::new(4, 2).unwrap();
        for id in 0..4u64 {
            table.begin_advancing(id).unwrap();
            table.commit(id, id + 1).unwrap();
        }
        // Ring slot 0 still holds slab 0: spill offset 0 of slab 2 (id 8).
        assert!(matches!(
            table.begin_advancing_or_skip(8),
            Err(LimboError::Busy)
        ));
        assert_eq!(table.retire_completed_advancing(&workers).unwrap(), 1);
        let vis = AtomicU64::new(10);
        assert_eq!(table.reclaim(workers.gc_snapshot(&vis).min_active_epoch), 1);
        assert_eq!(table.occupied_slabs(), 0);

        // Offset 1 of poisoned slab 2 (id 9) must be refused Busy instead of claiming a partial
        // zombie slab whose finalized_count could never reach 4.
        assert!(matches!(table.begin_advancing(9), Err(LimboError::Busy)));
        assert_eq!(table.occupied_slabs(), 0);

        // Next full generation (slab 4, ids 16..20) claims, commits, retires, and reclaims cleanly.
        for id in 16..20u64 {
            table.begin_advancing(id).unwrap();
            table.commit(id, id + 10).unwrap();
            assert_eq!(table.resolve(id), TxnStatus::Committed(id + 10));
        }
        assert_eq!(table.retire_completed_advancing(&workers).unwrap(), 1);
        assert_eq!(table.reclaim(workers.gc_snapshot(&vis).min_active_epoch), 1);
        assert_eq!(table.occupied_slabs(), 0);
    }

    /// S1.1.3 (v2-ring-pool-gate Blocker 6): exact-capacity `WorkerTable` (`2 * N` slots for `N`
    /// persistent leases plus `N` concurrently churning pins) must never suffer false `Busy` from
    /// moving-hole linear scans, while static full-table exhaustion still returns `Busy`.
    #[test]
    fn worker_table_exact_capacity_churn_never_returns_false_busy() {
        const THREADS: usize = 6;
        let workers = WorkerTable::new(THREADS * 2).unwrap();
        let visible = AtomicU64::new(1);
        let start = std::sync::Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                let (workers, visible, start) = (&workers, &visible, &start);
                scope.spawn(move || {
                    let _lease = workers.acquire().unwrap();
                    start.wait();
                    for _ in 0..1_000 {
                        let (slot, _ts) = workers.pin_txn_snapshot(visible).unwrap();
                        workers.release_txn_slot(slot);
                        let snap = workers.pin_read_snapshot(visible).unwrap();
                        workers.close_read_snapshot(snap);
                    }
                });
            }
        });
        assert_eq!(workers.gc_snapshot(&visible).active_workers, 0);

        // Static exhaustion at exact capacity still returns `LimboError::Busy`.
        let held: Vec<_> = (0..(THREADS * 2))
            .map(|_| workers.acquire().unwrap())
            .collect();
        assert!(matches!(workers.acquire(), Err(LimboError::Busy)));
        drop(held);
        assert_eq!(workers.gc_snapshot(&visible).active_workers, 0);
    }
}
