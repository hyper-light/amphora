//! Lock-free hierarchical thread-local memory budget credit leases
//! (`docs/CONCURRENCY_DESIGN.md`, Phase 1 Item 1.2).
//!
//! Each worker holds a lifetime-bound [`CreditLease`] pinned to a dedicated 128-byte-aligned
//! [`CreditSlot`] inside [`HierarchicalBudget`]. Steady-state [`CreditLease::reserve`] and
//! [`CreditLease::release`] run with zero global atomics and zero locks against the lease's private
//! `available` balance. Refill quanta (`2× ewma_txn_bytes`) and amortized contraction
//! (`> 4× ewma_txn_bytes` back to `2× ewma_txn_bytes`, CLRS §17.4) adapt dynamically from
//! observed per-transaction footprints via RFC 6298 §2.3 EWMA (`α = 1/8`). Once a footprint is
//! learned, a refill is also at least the bytes the running transaction holds, so a transaction
//! outgrowing every footprint seen before doubles its credit at each refill (CLRS §17.4 table
//! doubling) and refills `O(log N)` times for `N` bytes, not once per reservation.
//!
//! Under global headroom pressure, callers lock-free reclaim parked unused credit from idle
//! workers via partial compare-exchange on `CreditSlot::idle_available` before refusing with
//! [`LimboError::MemoryBudget`], preserving `sum(in_use + available + parked) == global_used <= global_limit`
//! to the exact byte at every instruction.

use super::memory::{self, Source};
use crate::error::LimboError;
use crate::sync::atomic::{fence, AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use crate::sync::{Arc, RwLock};
use crate::Result;
use std::fmt;

/// CLRS §17.4 dynamic-table expansion target multiplier (`2× ewma_txn_bytes`).
const TARGET_MULTIPLIER: u64 = 2;
/// CLRS §17.4 dynamic-table contraction high-water multiplier (`4× ewma_txn_bytes`).
const CONTRACTION_HIGH_WATER_MULTIPLIER: u64 = 4;
/// RFC 6298 §2.3 (Jacobson/Karels) EWMA smoothing denominator (`α = 1/8`).
const EWMA_DENOMINATOR: u64 = 8;
/// Doubling segment buckets indexed by a 32-bit occupancy bitmask (`u32::BITS`).
const CREDIT_BUCKETS: usize = 32;
/// Slots tracked per atomic free-bitmap word (`u64::BITS`).
const BITMAP_WORD_BITS: usize = 64;
/// High bit on [`CreditSegment::occupied_count`] marking a retired empty segment so concurrent
/// acquirers cannot claim from a segment being removed and refunded.
const SEG_RETIRED: usize = 1usize.wrapping_shl(usize::BITS.saturating_sub(1));

/// Stable per-thread stripe index so concurrent threads probe distinct [`CreditSlot`]s first.
fn worker_stripe() -> usize {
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

/// 128-byte cache-line-isolated `AtomicU64` preventing false sharing on both 64-byte `x86_64`
/// adjacent-line spatial prefetch pairs (Intel Optimization Reference Manual) and 128-byte
/// Apple Silicon (`aarch64`) L1/L2 cache lines.
#[repr(align(128))]
struct PaddedAtomicU64(AtomicU64);

impl PaddedAtomicU64 {
    fn new(value: u64) -> Self {
        Self(AtomicU64::new(value))
    }
}

#[repr(align(128))]
struct PaddedAtomicU32(AtomicU32);

impl PaddedAtomicU32 {
    fn new(value: u32) -> Self {
        Self(AtomicU32::new(value))
    }
}

#[repr(align(128))]
struct PaddedAtomicUsize(AtomicUsize);

impl PaddedAtomicUsize {
    fn new(value: usize) -> Self {
        Self(AtomicUsize::new(value))
    }
}

/// Cache-line-isolated per-worker credit slot (`docs/CONCURRENCY_DESIGN.md`, Phase 1 Item 1.2).
///
/// Aligned to 128 bytes to isolate adjacent workers on both 64-byte `x86_64` spatial prefetch
/// pairs and 128-byte Apple Silicon L1/L2 cache lines.
#[repr(align(128))]
pub struct CreditSlot {
    occupied: AtomicBool,
    active_flag: AtomicBool,
    local_available: AtomicU64,
    idle_available: AtomicU64,
    reclaim_epoch: AtomicU64,
}

impl CreditSlot {
    fn new() -> Self {
        Self {
            occupied: AtomicBool::new(false),
            active_flag: AtomicBool::new(false),
            local_available: AtomicU64::new(0),
            idle_available: AtomicU64::new(0),
            reclaim_epoch: AtomicU64::new(0),
        }
    }

    /// Returns `true` while an owning worker is active (spending local credit with 0 global atomics).
    pub fn is_active(&self) -> bool {
        self.active_flag.load(Ordering::Acquire)
    }

    /// Returns `true` while a live [`CreditLease`] owns this slot.
    pub fn is_occupied(&self) -> bool {
        self.occupied.load(Ordering::Acquire)
    }

    /// Returns the unused credit currently parked in this slot for peer reclamation.
    pub fn idle_available(&self) -> u64 {
        self.idle_available.load(Ordering::Acquire)
    }

    /// Monotonic count of peer credit reclamations executed against this slot.
    pub fn reclaim_epoch(&self) -> u64 {
        self.reclaim_epoch.load(Ordering::Acquire)
    }
}

/// Explicit per-lease lifecycle state (`no-implicit-states`): private `available` credit exists
/// only while `Active`, making simultaneous active spending and idle parking unrepresentable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaseState {
    Active { available: u64 },
    Idle,
}

enum BudgetHandle<'a> {
    Borrowed(&'a HierarchicalBudget),
    Shared(Arc<HierarchicalBudget>),
}

impl BudgetHandle<'_> {
    #[inline]
    fn as_ref(&self) -> &HierarchicalBudget {
        match self {
            Self::Borrowed(b) => b,
            Self::Shared(b) => b,
        }
    }
}

#[derive(Default)]
struct AcquireCounters {
    global_cas_ops: u64,
    reclaim_cas_ops: u64,
    reclaimed_bytes: u64,
}

/// Shared byte-accounting core held by [`HierarchicalBudget`] and dynamic [`CreditSegment`]s so
/// a retired segment refunds its byte charge strictly on final `Arc<CreditSegment>` destruction
/// (after freeing its backing arrays) without forming a reference cycle.
struct GlobalAccounting {
    global_used: PaddedAtomicU64,
    pooled_idle: PaddedAtomicU64,
    upstream: Option<Arc<dyn Source>>,
}

impl GlobalAccounting {
    fn new(upstream: Option<Arc<dyn Source>>) -> Self {
        Self {
            global_used: PaddedAtomicU64::new(0),
            pooled_idle: PaddedAtomicU64::new(0),
            upstream,
        }
    }

    fn sub_global_used(&self, bytes: u64) -> u64 {
        let mut cur = self.global_used.0.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(bytes);
            match self.global_used.0.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return next,
                Err(observed) => cur = observed,
            }
        }
    }

    fn return_global_direct(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let new_used = self.sub_global_used(bytes);
        let Some(ref upstream) = self.upstream else {
            return;
        };
        if new_used == 0 || memory::has_waiters() {
            fence(Ordering::SeqCst);
            let extra = self.pooled_idle.0.swap(0, Ordering::SeqCst);
            upstream.give(bytes.saturating_add(extra));
        } else {
            upstream.give(bytes);
        }
    }

    fn steal_from_pool(&self, max_bytes: u64) -> u64 {
        if max_bytes == 0 {
            return 0;
        }
        let mut cur = self.pooled_idle.0.load(Ordering::Acquire);
        loop {
            if cur == 0 {
                return 0;
            }
            let take = cur.min(max_bytes);
            let next = cur.saturating_sub(take);
            match self.pooled_idle.0.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return take,
                Err(observed) => cur = observed,
            }
        }
    }

    fn return_global(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let new_used = self.sub_global_used(bytes);
        let Some(ref upstream) = self.upstream else {
            return;
        };
        if new_used == 0 || memory::has_waiters() {
            fence(Ordering::SeqCst);
            let extra = self.pooled_idle.0.swap(0, Ordering::SeqCst);
            upstream.give(bytes.saturating_add(extra));
            return;
        }
        // Retain released upstream credit in `pooled_idle` across transactions so consecutive
        // transactions avoid `Source` traffic, contracting back to `2× live` (`pool == live`)
        // whenever total retained credit exceeds `4× live` (`pool > 3× live`, CLRS §17.4).
        let prev_pool = self.pooled_idle.0.fetch_add(bytes, Ordering::SeqCst);
        let pool_after = prev_pool.saturating_add(bytes);
        let used_now = self.global_used.0.load(Ordering::SeqCst);
        if used_now == 0 || memory::has_waiters() {
            let drained = self.pooled_idle.0.swap(0, Ordering::SeqCst);
            if drained > 0 {
                upstream.give(drained);
            }
            return;
        }
        let high_water_pool = used_now.saturating_mul(3);
        if pool_after > high_water_pool {
            let excess = pool_after.saturating_sub(used_now);
            let give_back = self.steal_from_pool(excess);
            if give_back > 0 {
                upstream.give(give_back);
            }
        }
    }
}

/// Lock-free dynamically growable segment of cache-line-isolated [`CreditSlot`]s with a
/// word-level atomic free-slot bitmap (`1` = free, `0` = occupied).
struct CreditSegment {
    bucket_idx: usize,
    base_index: usize,
    charged_bytes: u64,
    accounting: Option<Arc<GlobalAccounting>>,
    occupied_count: PaddedAtomicUsize,
    free_bitmap: Box<[AtomicU64]>,
    slots: Box<[CreditSlot]>,
}

impl Drop for CreditSegment {
    fn drop(&mut self) {
        // Free both heap backing arrays BEFORE refunding the dynamic segment's byte charge so
        // budget is never credited while any live `Arc<CreditSegment>` reader or backing heap
        // allocation still exists (`CLAUDE.md §2`).
        let _ = std::mem::replace(&mut self.slots, Box::new([]));
        let _ = std::mem::replace(&mut self.free_bitmap, Box::new([]));
        if self.charged_bytes > 0 {
            if let Some(accounting) = self.accounting.take() {
                accounting.return_global_direct(self.charged_bytes);
            }
        }
    }
}

impl CreditSegment {
    fn bitmap_word_count(slot_count: usize) -> Result<usize> {
        if slot_count == 0 {
            return Ok(0);
        }
        slot_count
            .saturating_sub(1)
            .checked_div(BITMAP_WORD_BITS)
            .and_then(|w| w.checked_add(1))
            .ok_or(LimboError::IntegerOverflow)
    }

    /// Exact allocation footprint of `ArcInner<CreditSegment>` (two atomic refcounts plus
    /// alignment padding before the 128-byte-aligned payload, matching `alloc::sync::ArcInner`).
    fn arc_inner_bytes() -> Result<usize> {
        let header = std::alloc::Layout::new::<[std::sync::atomic::AtomicUsize; 2]>();
        let payload = std::alloc::Layout::new::<Self>();
        let (combined, _) = header
            .extend(payload)
            .map_err(|_| LimboError::IntegerOverflow)?;
        Ok(combined.pad_to_align().size())
    }

    fn footprint_bytes(slot_count: usize) -> Result<u64> {
        let words = Self::bitmap_word_count(slot_count)?;
        let slots_bytes = slot_count
            .checked_mul(std::mem::size_of::<CreditSlot>())
            .ok_or(LimboError::IntegerOverflow)?;
        let bitmap_bytes = words
            .checked_mul(std::mem::size_of::<AtomicU64>())
            .ok_or(LimboError::IntegerOverflow)?;
        let arc_bytes = Self::arc_inner_bytes()?;
        let total = slots_bytes
            .checked_add(bitmap_bytes)
            .and_then(|n| n.checked_add(arc_bytes))
            .ok_or(LimboError::IntegerOverflow)?;
        u64::try_from(total).map_err(|_| LimboError::IntegerOverflow)
    }

    fn try_new(
        bucket_idx: usize,
        base_index: usize,
        slot_count: usize,
        charged_bytes: u64,
        accounting: Option<Arc<GlobalAccounting>>,
        preclaim_first: bool,
    ) -> Result<Arc<Self>> {
        let words = Self::bitmap_word_count(slot_count)?;
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(slot_count)
            .map_err(|_| LimboError::OutOfMemory)?;
        slots.resize_with(slot_count, CreditSlot::new);
        let mut bitmap = Vec::new();
        bitmap
            .try_reserve_exact(words)
            .map_err(|_| LimboError::OutOfMemory)?;
        for w in 0..words {
            let start = w.saturating_mul(BITMAP_WORD_BITS);
            let rem = slot_count.saturating_sub(start);
            let mut mask = if rem >= BITMAP_WORD_BITS {
                u64::MAX
            } else {
                let shift = u32::try_from(rem).unwrap_or(0);
                1u64.wrapping_shl(shift).wrapping_sub(1)
            };
            if preclaim_first && w == 0 {
                mask &= !1u64;
            }
            bitmap.push(AtomicU64::new(mask));
        }
        let initial_occupied = if preclaim_first && slot_count > 0 {
            if let Some(first_slot) = slots.first() {
                first_slot.occupied.store(true, Ordering::Release);
                first_slot.local_available.store(0, Ordering::Release);
                first_slot.active_flag.store(true, Ordering::Release);
            }
            1
        } else {
            0
        };
        Ok(Arc::new(Self {
            bucket_idx,
            base_index,
            charged_bytes,
            accounting,
            occupied_count: PaddedAtomicUsize::new(initial_occupied),
            free_bitmap: bitmap.into_boxed_slice(),
            slots: slots.into_boxed_slice(),
        }))
    }

    fn new_fixed(slot_count: usize) -> Arc<Self> {
        let words = Self::bitmap_word_count(slot_count).unwrap_or(0);
        let slots: Box<[CreditSlot]> = (0..slot_count).map(|_| CreditSlot::new()).collect();
        let bitmap: Box<[AtomicU64]> = (0..words)
            .map(|w| {
                let start = w.saturating_mul(BITMAP_WORD_BITS);
                let rem = slot_count.saturating_sub(start);
                let mask = if rem >= BITMAP_WORD_BITS {
                    u64::MAX
                } else {
                    let shift = u32::try_from(rem).unwrap_or(0);
                    1u64.wrapping_shl(shift).wrapping_sub(1)
                };
                AtomicU64::new(mask)
            })
            .collect();
        Arc::new(Self {
            bucket_idx: 0,
            base_index: 0,
            charged_bytes: 0,
            accounting: None,
            occupied_count: PaddedAtomicUsize::new(0),
            free_bitmap: bitmap,
            slots,
        })
    }

    #[inline]
    fn try_enter(&self) -> bool {
        let mut cur = self.occupied_count.0.load(Ordering::Acquire);
        loop {
            if (cur & SEG_RETIRED) != 0 {
                return false;
            }
            let Some(next) = cur.checked_add(1) else {
                return false;
            };
            if (next & SEG_RETIRED) != 0 {
                return false;
            }
            match self.occupied_count.0.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(obs) => cur = obs,
            }
        }
    }

    /// Lock-free claim of a free slot in this segment via word-level atomic bitmap (`trailing_zeros`
    /// + CAS per word, probing up to `ceil(slots / 64)` words from `worker_stripe() % words`).
    fn try_claim_slot(&self) -> Option<usize> {
        let words = self.free_bitmap.len();
        if words == 0 || !self.try_enter() {
            return None;
        }
        let start = worker_stripe().checked_rem(words).unwrap_or(0);
        for step in 0..words {
            let raw = start.saturating_add(step);
            let w = if raw >= words {
                raw.saturating_sub(words)
            } else {
                raw
            };
            let Some(word_atom) = self.free_bitmap.get(w) else {
                continue;
            };
            let mut cur = word_atom.load(Ordering::Acquire);
            while cur != 0 {
                let bit = cur.trailing_zeros();
                let next = cur & !1u64.wrapping_shl(bit);
                match word_atom.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        let offset = w
                            .saturating_mul(BITMAP_WORD_BITS)
                            .saturating_add(usize::try_from(bit).unwrap_or(0));
                        if let Some(slot) = self.slots.get(offset) {
                            slot.occupied.store(true, Ordering::Release);
                            slot.local_available.store(0, Ordering::Release);
                            slot.active_flag.store(true, Ordering::Release);
                            return Some(offset);
                        }
                        // Defensive undo if offset was somehow out of bounds.
                        word_atom.fetch_or(1u64.wrapping_shl(bit), Ordering::Release);
                        break;
                    }
                    Err(obs) => cur = obs,
                }
            }
        }
        self.occupied_count.0.fetch_sub(1, Ordering::AcqRel);
        None
    }

    #[inline]
    fn release_bit(&self, offset: usize) {
        let word = offset.checked_div(BITMAP_WORD_BITS).unwrap_or(0);
        let bit = offset.checked_rem(BITMAP_WORD_BITS).unwrap_or(0);
        if let Some(atom) = self.free_bitmap.get(word) {
            let shift = u32::try_from(bit).unwrap_or(0);
            atom.fetch_or(1u64.wrapping_shl(shift), Ordering::SeqCst);
        }
    }

    #[inline]
    fn has_any_free(&self) -> bool {
        self.free_bitmap
            .iter()
            .any(|w| w.load(Ordering::Acquire) != 0)
    }

    #[inline]
    fn try_mark_retired(&self) -> bool {
        self.occupied_count
            .0
            .compare_exchange(0, SEG_RETIRED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

#[inline]
fn bucket_bit(bucket_idx: usize) -> u32 {
    u32::try_from(bucket_idx)
        .ok()
        .filter(|&b| b < u32::BITS)
        .map_or(0, |b| 1u32.wrapping_shl(b))
}

/// Global byte-bounded memory budget with cache-line-isolated [`CreditSlot`] segments.
///
/// Supports both fixed-capacity budgets ([`Self::new`], [`Self::with_source`]) and dynamically
/// doubling segmented budgets ([`Self::new_segmented`], [`Self::with_source_segmented`]) whose
/// grown segments are strictly charged to the budget and retired when empty.
///
/// Implements [`Source`] so shared storage components and per-worker [`CreditLease`]s draw from
/// the same strict ceiling (`global_used <= global_limit`) with automatic lock-free idle credit
/// reclamation on pressure.
pub struct HierarchicalBudget {
    accounting: Arc<GlobalAccounting>,
    has_upstream: bool,
    global_reclaim_epoch: PaddedAtomicU64,
    non_full_buckets: PaddedAtomicU32,
    active_buckets: PaddedAtomicU32,
    global_limit: u64,
    initial_cap: usize,
    max_cap: usize,
    bucket_count: usize,
    charge_dynamic_segments: bool,
    first_bucket: Option<Arc<CreditSegment>>,
    dynamic_buckets: Box<[RwLock<Option<Arc<CreditSegment>>>]>,
}

impl fmt::Debug for HierarchicalBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HierarchicalBudget")
            .field("global_used", &self.global_used())
            .field(
                "pooled_idle",
                &self.accounting.pooled_idle.0.load(Ordering::Acquire),
            )
            .field("global_limit", &self.global_limit)
            .field("initial_workers", &self.initial_cap)
            .field("allocated_workers", &self.allocated_workers())
            .field("max_workers", &self.max_cap)
            .field("reclaim_epoch", &self.reclaim_epoch())
            .finish()
    }
}

impl HierarchicalBudget {
    fn build(
        global_limit: u64,
        upstream: Option<Arc<dyn Source>>,
        initial_cap: usize,
        dynamic: bool,
    ) -> Self {
        let has_upstream = upstream.is_some();
        let accounting = Arc::new(GlobalAccounting::new(upstream));
        if !dynamic {
            let (first_bucket, bucket_count, init_mask) = if initial_cap == 0 {
                (None, 0, 0u32)
            } else {
                (Some(CreditSegment::new_fixed(initial_cap)), 1, 1u32)
            };
            return Self {
                accounting,
                has_upstream,
                global_reclaim_epoch: PaddedAtomicU64::new(0),
                non_full_buckets: PaddedAtomicU32::new(init_mask),
                active_buckets: PaddedAtomicU32::new(init_mask),
                global_limit,
                initial_cap,
                max_cap: initial_cap,
                bucket_count,
                charge_dynamic_segments: false,
                first_bucket,
                dynamic_buckets: Box::new([]),
            };
        }

        let initial_cap = initial_cap.max(1);
        let mut bucket_count = 1usize;
        let mut covered = initial_cap;
        let mut next_size = initial_cap;
        while bucket_count < CREDIT_BUCKETS {
            let Some(next_covered) = covered.checked_add(next_size) else {
                break;
            };
            if CreditSegment::footprint_bytes(next_size).is_err() {
                break;
            }
            bucket_count = bucket_count.saturating_add(1);
            covered = next_covered;
            match next_size.checked_mul(2) {
                Some(doubled) => next_size = doubled,
                None => break,
            }
        }
        let dynamic_len = bucket_count.saturating_sub(1);
        let dynamic_buckets: Box<[RwLock<Option<Arc<CreditSegment>>>]> =
            (0..dynamic_len).map(|_| RwLock::new(None)).collect();
        Self {
            accounting,
            has_upstream,
            global_reclaim_epoch: PaddedAtomicU64::new(0),
            non_full_buckets: PaddedAtomicU32::new(1),
            active_buckets: PaddedAtomicU32::new(1),
            global_limit,
            initial_cap,
            max_cap: covered,
            bucket_count,
            charge_dynamic_segments: true,
            first_bucket: Some(CreditSegment::new_fixed(initial_cap)),
            dynamic_buckets,
        }
    }

    /// Creates a budget capped at `global_limit` bytes with `max_workers` fixed credit slots.
    pub fn new(global_limit: u64, max_workers: usize) -> Self {
        Self::build(global_limit, None, max_workers, false)
    }

    /// Creates a budget capped at `global_limit` bytes starting with `initial_workers` credit
    /// slots and growing doubling segments on demand strictly bounded by `global_limit`.
    pub fn new_segmented(global_limit: u64, initial_workers: usize) -> Self {
        Self::build(global_limit, None, initial_workers, true)
    }

    /// Creates a budget drawing coarse credit refills from an upstream [`Source`] with
    /// `max_workers` fixed credit slots.
    pub fn with_source(source: Arc<dyn Source>, max_workers: usize) -> Self {
        Self::build(u64::MAX, Some(source), max_workers, false)
    }

    /// Creates a budget drawing coarse credit refills from an upstream [`Source`], starting at
    /// `initial_workers` slots and growing doubling segments on demand strictly bounded by
    /// `source`.
    pub fn with_source_segmented(source: Arc<dyn Source>, initial_workers: usize) -> Self {
        Self::build(u64::MAX, Some(source), initial_workers, true)
    }

    /// Creates a budget sized to this host's runtime available parallelism (at least 1 slot).
    pub fn with_default_workers(global_limit: u64) -> Self {
        let workers = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        Self::new(global_limit, workers)
    }

    fn bucket_layout(&self, bucket_idx: usize) -> Option<(usize, usize)> {
        if bucket_idx >= self.bucket_count {
            return None;
        }
        if bucket_idx == 0 {
            return Some((0, self.initial_cap));
        }
        let shift = u32::try_from(bucket_idx.saturating_sub(1)).ok()?;
        let base = self.initial_cap.checked_shl(shift)?;
        let rem = self.max_cap.checked_sub(base)?;
        let len = base.min(rem);
        if len == 0 {
            return None;
        }
        Some((base, len))
    }

    fn segment_ref(&self, bucket_idx: usize) -> Option<Arc<CreditSegment>> {
        if bucket_idx == 0 {
            return self.first_bucket.clone();
        }
        let dyn_idx = bucket_idx.checked_sub(1)?;
        self.dynamic_buckets.get(dyn_idx)?.read().clone()
    }

    fn clear_bucket_non_full(&self, bucket_idx: usize, seg: &Arc<CreditSegment>) -> Option<usize> {
        let bit = bucket_bit(bucket_idx);
        if bucket_idx == 0 {
            if bit != 0 {
                self.non_full_buckets.0.fetch_and(!bit, Ordering::SeqCst);
            }
            // Dekker re-check paired with `CreditSegment::release_bit` (`SeqCst`) + `non_full_buckets.fetch_or`.
            if seg.has_any_free() {
                if bit != 0 {
                    self.non_full_buckets.0.fetch_or(bit, Ordering::Release);
                }
                return seg.try_claim_slot();
            }
            return None;
        }
        let dyn_idx = bucket_idx.checked_sub(1)?;
        let lock = self.dynamic_buckets.get(dyn_idx)?;
        // Hold the bucket read guard while clearing `non_full_buckets` so neither `grow_bucket`
        // nor `try_retire_segment` can swap this bucket concurrently, and refuse to clear if a
        // newer segment has already replaced `seg`.
        let guard = lock.read();
        let installed = guard.as_ref()?;
        if !Arc::ptr_eq(installed, seg) {
            return None;
        }
        if bit != 0 {
            self.non_full_buckets.0.fetch_and(!bit, Ordering::SeqCst);
        }
        if seg.has_any_free() {
            if bit != 0 {
                self.non_full_buckets.0.fetch_or(bit, Ordering::Release);
            }
            return seg.try_claim_slot();
        }
        None
    }

    fn grow_bucket(&self, bucket_idx: usize) -> Result<Option<(Arc<CreditSegment>, usize)>> {
        let Some((base_index, slot_count)) = self.bucket_layout(bucket_idx) else {
            return Ok(None);
        };
        let Some(dyn_idx) = bucket_idx.checked_sub(1) else {
            return Ok(None);
        };
        let Some(lock) = self.dynamic_buckets.get(dyn_idx) else {
            return Ok(None);
        };
        let charged_bytes = if self.charge_dynamic_segments {
            let bytes = CreditSegment::footprint_bytes(slot_count)?;
            let mut counters = AcquireCounters::default();
            self.acquire_credit(
                "credit lease slots",
                bytes,
                bytes,
                bytes,
                None,
                &mut counters,
            )?;
            bytes
        } else {
            0
        };
        let seg_accounting = if charged_bytes > 0 {
            Some(Arc::clone(&self.accounting))
        } else {
            None
        };
        let seg = match CreditSegment::try_new(
            bucket_idx,
            base_index,
            slot_count,
            charged_bytes,
            seg_accounting,
            true,
        ) {
            Ok(seg) => seg,
            Err(err) => {
                if charged_bytes > 0 {
                    self.accounting.return_global_direct(charged_bytes);
                }
                return Err(err);
            }
        };
        let bit = bucket_bit(bucket_idx);
        let winner = {
            let mut guard = lock.write();
            if let Some(existing) = guard.as_ref() {
                Some(Arc::clone(existing))
            } else {
                *guard = Some(Arc::clone(&seg));
                if bit != 0 {
                    self.active_buckets.0.fetch_or(bit, Ordering::Release);
                    if slot_count > 1 {
                        self.non_full_buckets.0.fetch_or(bit, Ordering::Release);
                    }
                }
                None
            }
        };
        if let Some(existing) = winner {
            // Another thread installed this bucket concurrently: `CreditSegment::drop` frees our
            // spare arrays before refunding `charged_bytes`.
            drop(seg);
            if let Some(offset) = existing.try_claim_slot() {
                return Ok(Some((existing, offset)));
            }
            return Ok(None);
        }
        Ok(Some((seg, 0)))
    }

    fn claim_slot(&self) -> Result<(Arc<CreditSegment>, usize)> {
        if self.bucket_count == 0 {
            return Err(LimboError::Busy);
        }
        loop {
            // Fast path: probe only buckets whose bit is set in `non_full_buckets` (skipping
            // completely occupied segments). Empty dynamic directory observations never clear
            // `non_full_buckets` without holding the bucket guard so a stale claimant cannot
            // erase a newly installed bucket's availability hint.
            let mut mask = self.non_full_buckets.0.load(Ordering::Acquire);
            while mask != 0 {
                let b = usize::try_from(mask.trailing_zeros()).unwrap_or(0);
                let bit = bucket_bit(b);
                mask &= !bit;
                let Some(seg) = self.segment_ref(b) else {
                    continue;
                };
                if let Some(offset) = seg.try_claim_slot() {
                    return Ok((seg, offset));
                }
                if let Some(offset) = self.clear_bucket_non_full(b, &seg) {
                    return Ok((seg, offset));
                }
            }

            if self.bucket_count <= 1 {
                // Single-bucket fixed cap: re-check once after `SeqCst` clear before returning Busy.
                if let Some(ref seg) = self.first_bucket {
                    if let Some(offset) = seg.try_claim_slot() {
                        return Ok((Arc::clone(seg), offset));
                    }
                }
                return Err(LimboError::Busy);
            }

            // All currently installed buckets appear full: find the smallest unallocated dynamic
            // bucket and grow it on demand (charged to the memory budget).
            let active = self.active_buckets.0.load(Ordering::Acquire);
            let mut target_bucket = None;
            for b in 1..self.bucket_count {
                let bit = bucket_bit(b);
                if bit != 0 && (active & bit) == 0 {
                    target_bucket = Some(b);
                    break;
                }
            }
            let Some(b) = target_bucket else {
                // Every bucket up to `bucket_count` is installed: re-check installed buckets once
                // in case a concurrent release raced our scan.
                for b in 0..self.bucket_count {
                    if let Some(seg) = self.segment_ref(b) {
                        if let Some(offset) = seg.try_claim_slot() {
                            return Ok((seg, offset));
                        }
                    }
                }
                return Err(LimboError::Busy);
            };
            match self.grow_bucket(b) {
                Ok(Some(claimed)) => return Ok(claimed),
                Ok(None) => {}
                Err(err) => {
                    // Before refusing due to growth budget pressure, recheck all already-funded
                    // active buckets for newly freed or unhinted slots.
                    for idx in 0..self.bucket_count {
                        if let Some(seg) = self.segment_ref(idx) {
                            if let Some(offset) = seg.try_claim_slot() {
                                let bit = bucket_bit(idx);
                                if bit != 0 && seg.has_any_free() {
                                    self.non_full_buckets.0.fetch_or(bit, Ordering::Release);
                                }
                                return Ok((seg, offset));
                            }
                        }
                    }
                    return Err(err);
                }
            }
        }
    }

    #[inline]
    fn can_retire_idle_segment(&self) -> bool {
        // Retire empty dynamic segments once demand falls back into bucket 0 (zero thrashing while
        // active concurrency stays above `initial_cap`, immediate reclamation once bucket 0
        // regains capacity). `SeqCst` pairs with `CreditLease::drop` Dekker handoff.
        (self.non_full_buckets.0.load(Ordering::SeqCst) & 1) != 0
    }

    fn try_retire_segment(&self, bucket_idx: usize, seg: Option<Arc<CreditSegment>>) -> u64 {
        let Some(dyn_idx) = bucket_idx.checked_sub(1) else {
            return 0;
        };
        let Some(lock) = self.dynamic_buckets.get(dyn_idx) else {
            return 0;
        };
        let retired = {
            let mut guard = lock.write();
            let matches = match (guard.as_ref(), seg.as_ref()) {
                (Some(cur), Some(target)) => Arc::ptr_eq(cur, target),
                (Some(_), None) => true,
                _ => false,
            };
            if !matches {
                None
            } else if let Some(cur) = guard.as_ref() {
                if cur.try_mark_retired() {
                    let bit = bucket_bit(bucket_idx);
                    if bit != 0 {
                        self.non_full_buckets.0.fetch_and(!bit, Ordering::SeqCst);
                        self.active_buckets.0.fetch_and(!bit, Ordering::Release);
                    }
                    guard.take()
                } else {
                    None
                }
            } else {
                None
            }
        };
        drop(seg);
        if let Some(retired_seg) = retired {
            let charged = retired_seg.charged_bytes;
            if let Some(owned) = Arc::into_inner(retired_seg) {
                // No live scan reader holds a clone: `CreditSegment::drop` frees both backing
                // arrays and immediately refunds `charged`.
                drop(owned);
                return charged;
            }
            // A live reader still owns an `Arc<CreditSegment>`: refund is deferred to its final
            // `Arc::drop` so budget stays charged while the segment's heap remains allocated.
        }
        0
    }

    fn retire_empty_dynamic_segments(&self) -> u64 {
        let mut freed_total = 0u64;
        let mut dyn_bits = self.active_buckets.0.load(Ordering::Acquire) & !1u32;
        while dyn_bits != 0 {
            let b = usize::try_from(dyn_bits.trailing_zeros()).unwrap_or(0);
            let bit = bucket_bit(b);
            dyn_bits &= !bit;
            let freed = self.try_retire_segment(b, None);
            freed_total = freed_total.saturating_add(freed);
        }
        freed_total
    }

    fn for_each_active_segment(&self, mut f: impl FnMut(&CreditSegment)) {
        if let Some(ref seg) = self.first_bucket {
            f(seg);
        }
        let mut dyn_bits = self.active_buckets.0.load(Ordering::Acquire) & !1u32;
        while dyn_bits != 0 {
            let b = usize::try_from(dyn_bits.trailing_zeros()).unwrap_or(0);
            let bit = bucket_bit(b);
            dyn_bits &= !bit;
            if let Some(seg) = self.segment_ref(b) {
                f(&seg);
            }
        }
    }

    /// Acquires an exclusive [`CreditLease`] bound to a free slot, growing segments on demand for
    /// segmented budgets (bounded by memory budget with typed [`LimboError::MemoryBudget`]) or
    /// returning [`LimboError::Busy`] when a fixed-capacity budget's slots are all occupied.
    pub fn acquire_lease(&self) -> Result<CreditLease<'_>> {
        let (segment, slot_offset) = self.claim_slot()?;
        let slot_idx = segment.base_index.saturating_add(slot_offset);
        Ok(CreditLease {
            budget: BudgetHandle::Borrowed(self),
            segment: Some(segment),
            slot_offset,
            slot_idx,
            state: LeaseState::Active { available: 0 },
            ewma_txn_bytes: 0,
            txn_live: 0,
            global_cas_ops: 0,
            reclaim_cas_ops: 0,
            global_return_ops: 0,
            reclaimed_bytes: 0,
        })
    }

    /// Acquires an owned `'static` [`CreditLease`] holding an [`Arc`] clone of this budget.
    pub fn acquire_lease_shared(self: &Arc<Self>) -> Result<CreditLease<'static>> {
        let (segment, slot_offset) = self.claim_slot()?;
        let slot_idx = segment.base_index.saturating_add(slot_offset);
        Ok(CreditLease {
            budget: BudgetHandle::Shared(Arc::clone(self)),
            segment: Some(segment),
            slot_offset,
            slot_idx,
            state: LeaseState::Active { available: 0 },
            ewma_txn_bytes: 0,
            txn_live: 0,
            global_cas_ops: 0,
            reclaim_cas_ops: 0,
            global_return_ops: 0,
            reclaimed_bytes: 0,
        })
    }

    /// Current globally accounted bytes (`sum(in_use + dynamic_segments + local_available + idle_available)`).
    pub fn global_used(&self) -> u64 {
        self.accounting.global_used.0.load(Ordering::Acquire)
    }

    /// Live bytes actively in use (`global_used - sum(cached_available)`), excluding unused
    /// per-worker local and parked credit caches.
    pub fn live_used(&self) -> u64 {
        let used = self.accounting.global_used.0.load(Ordering::Acquire);
        let mut cached = 0u64;
        self.for_each_active_segment(|seg| {
            for slot in &seg.slots {
                let slot_cached = if slot.active_flag.load(Ordering::Acquire) {
                    slot.local_available.load(Ordering::Acquire)
                } else {
                    slot.idle_available.load(Ordering::Acquire)
                };
                cached = cached.saturating_add(slot_cached);
            }
        });
        used.saturating_sub(cached)
    }

    /// Hard upper bound in bytes that `global_used` never exceeds.
    pub fn global_limit(&self) -> u64 {
        self.global_limit
    }

    /// Upper slot capacity configured on this budget.
    pub fn max_workers(&self) -> usize {
        self.max_cap
    }

    /// Number of credit slots currently allocated across active segments.
    pub fn allocated_workers(&self) -> usize {
        let mut count = 0usize;
        self.for_each_active_segment(|seg| {
            count = count.saturating_add(seg.slots.len());
        });
        count
    }

    /// Monotonic count of idle-credit reclamation sweeps that recovered nonzero bytes.
    pub fn reclaim_epoch(&self) -> u64 {
        self.global_reclaim_epoch.0.load(Ordering::Acquire)
    }

    /// Point-in-time sum of unused bytes currently parked across all idle worker slots and the
    /// upstream idle credit pool.
    pub fn total_idle_available(&self) -> u64 {
        let mut parked = 0u64;
        self.for_each_active_segment(|seg| {
            for slot in &seg.slots {
                parked = parked.saturating_add(slot.idle_available());
            }
        });
        parked.saturating_add(self.accounting.pooled_idle.0.load(Ordering::Acquire))
    }

    /// Lock-free sweeps all idle worker slots, retires any empty dynamic segments, and drains
    /// pooled upstream idle credit back to `global_used` and any upstream [`Source`].
    pub fn reclaim_idle_credits(&self) -> u64 {
        let mut reclaimed = 0u64;
        self.for_each_active_segment(|seg| {
            for slot in &seg.slots {
                let (stolen, _) = try_steal_slot(slot, u64::MAX);
                if stolen > 0 {
                    self.return_global_direct(stolen);
                    reclaimed = reclaimed.saturating_add(stolen);
                }
            }
        });
        // Retire any empty dynamic segments so burst metadata returns to the budget under pressure.
        reclaimed = reclaimed.saturating_add(self.retire_empty_dynamic_segments());
        let pooled = self.accounting.pooled_idle.0.swap(0, Ordering::AcqRel);
        if pooled > 0 {
            if let Some(ref upstream) = self.accounting.upstream {
                upstream.give(pooled);
            }
            reclaimed = reclaimed.saturating_add(pooled);
        }
        if reclaimed > 0 {
            self.global_reclaim_epoch.0.fetch_add(1, Ordering::Release);
        }
        reclaimed
    }

    #[inline]
    fn has_upstream_waiters(&self) -> bool {
        self.has_upstream && memory::has_waiters()
    }

    fn budget_full(&self, what: &'static str, asked: u64, held: u64) -> LimboError {
        LimboError::MemoryBudget(Box::new(crate::BudgetFull {
            what,
            asked,
            held,
            limit: self.global_limit,
        }))
    }

    fn sub_global_used(&self, bytes: u64) -> u64 {
        self.accounting.sub_global_used(bytes)
    }

    fn return_global_direct(&self, bytes: u64) {
        self.accounting.return_global_direct(bytes);
    }

    fn steal_from_pool(&self, max_bytes: u64) -> u64 {
        self.accounting.steal_from_pool(max_bytes)
    }

    fn return_global(&self, bytes: u64) {
        self.accounting.return_global(bytes);
    }

    /// Steals up to `max_bytes` directly from parked peer slots via partial CAS on each slot's
    /// `idle_available`, leaving any excess credit intact for the parked worker or other peers.
    fn steal_from_idle_slots(&self, max_bytes: u64, exclude_slot: Option<usize>) -> (u64, u64) {
        if max_bytes == 0 || self.bucket_count == 0 {
            return (0, 0);
        }
        let stripe = worker_stripe();
        let mut stolen_total = 0u64;
        let mut cas_ops = 0u64;
        self.for_each_active_segment(|seg| {
            let len = seg.slots.len();
            if len == 0 || stolen_total >= max_bytes {
                return;
            }
            let start = match exclude_slot {
                Some(idx) if idx >= seg.base_index && idx < seg.base_index.saturating_add(len) => {
                    idx.saturating_sub(seg.base_index)
                        .checked_add(1)
                        .and_then(|n| n.checked_rem(len))
                        .unwrap_or(0)
                }
                _ => stripe.checked_rem(len).unwrap_or(0),
            };
            let iter = seg
                .slots
                .iter()
                .enumerate()
                .skip(start)
                .chain(seg.slots.iter().enumerate().take(start));
            for (offset, slot) in iter {
                let global_idx = seg.base_index.saturating_add(offset);
                if exclude_slot == Some(global_idx) {
                    continue;
                }
                let remaining = max_bytes.saturating_sub(stolen_total);
                if remaining == 0 {
                    break;
                }
                let (stolen, ops) = try_steal_slot(slot, remaining);
                cas_ops = cas_ops.saturating_add(ops);
                stolen_total = stolen_total.saturating_add(stolen);
            }
        });
        (stolen_total, cas_ops)
    }

    /// Core lock-free acquisition shared by [`CreditLease::reserve`] refills and [`Source::take`].
    ///
    /// Guarantees `deficit <= granted <= target.max(deficit)` on success. Under pressure
    /// (`headroom < rem_deficit`), degrades smoothly to exact deficit (`rem_deficit`) when
    /// reclaiming from idle peer slots so one worker cannot hoard peer credit and starve others,
    /// and refunds any partially stolen idle bytes to `global_used` on terminal refusal so zero
    /// bytes leak.
    fn acquire_credit(
        &self,
        what: &'static str,
        asked: u64,
        deficit: u64,
        target: u64,
        exclude_slot: Option<usize>,
        counters: &mut AcquireCounters,
    ) -> Result<u64> {
        if deficit == 0 {
            return Ok(0);
        }
        if let Some(ref upstream) = self.accounting.upstream {
            return self.acquire_credit_upstream(
                upstream.as_ref(),
                what,
                deficit,
                target,
                exclude_slot,
                counters,
            );
        }
        if asked > self.global_limit || deficit > self.global_limit {
            return Err(self.budget_full(what, asked, self.global_used()));
        }

        let target = target.max(deficit);
        let mut stolen_acc = 0u64;

        loop {
            let rem_deficit = deficit.saturating_sub(stolen_acc);
            if rem_deficit == 0 {
                counters.reclaimed_bytes = counters.reclaimed_bytes.saturating_add(stolen_acc);
                return Ok(stolen_acc);
            }
            // Once pressure triggered idle reclamation (`stolen_acc > 0`), stay exact-fit.
            let rem_target = if stolen_acc > 0 {
                rem_deficit
            } else {
                target.max(rem_deficit)
            };

            let cur = self.accounting.global_used.0.load(Ordering::Acquire);
            let headroom = self.global_limit.saturating_sub(cur);
            if headroom >= rem_deficit {
                let grant = rem_target.min(headroom);
                let Some(next) = cur.checked_add(grant) else {
                    self.return_global(stolen_acc);
                    return Err(LimboError::IntegerOverflow);
                };
                counters.global_cas_ops = counters.global_cas_ops.saturating_add(1);
                if self
                    .accounting
                    .global_used
                    .0
                    .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    let Some(total_granted) = stolen_acc.checked_add(grant) else {
                        self.return_global(stolen_acc);
                        self.return_global(grant);
                        return Err(LimboError::IntegerOverflow);
                    };
                    counters.reclaimed_bytes = counters.reclaimed_bytes.saturating_add(stolen_acc);
                    return Ok(total_granted);
                }
                continue;
            }

            let (stolen_now, slot_cas_ops) = self.steal_from_idle_slots(rem_deficit, exclude_slot);
            counters.reclaim_cas_ops = counters.reclaim_cas_ops.saturating_add(slot_cas_ops);
            if stolen_now > 0 {
                self.global_reclaim_epoch.0.fetch_add(1, Ordering::Release);
                let Some(next_stolen) = stolen_acc.checked_add(stolen_now) else {
                    self.return_global(stolen_acc);
                    self.return_global(stolen_now);
                    return Err(LimboError::IntegerOverflow);
                };
                stolen_acc = next_stolen;
                continue;
            }

            let cur_after = self.accounting.global_used.0.load(Ordering::Acquire);
            if self.global_limit.saturating_sub(cur_after) >= rem_deficit {
                continue;
            }

            if stolen_acc > 0 {
                self.return_global(stolen_acc);
            }
            let held = self.accounting.global_used.0.load(Ordering::Acquire);
            return Err(self.budget_full(what, asked, held));
        }
    }

    fn refund_upstream_partial(
        &self,
        upstream: &dyn Source,
        from_pool_acc: u64,
        stolen_slots_acc: u64,
        give_to_upstream: bool,
    ) {
        if give_to_upstream {
            if stolen_slots_acc > 0 {
                self.return_global_direct(stolen_slots_acc);
            }
            if from_pool_acc > 0 {
                upstream.give(from_pool_acc);
            }
        } else {
            if stolen_slots_acc > 0 {
                self.sub_global_used(stolen_slots_acc);
            }
            let restore = from_pool_acc.saturating_add(stolen_slots_acc);
            if restore > 0 {
                self.accounting
                    .pooled_idle
                    .0
                    .fetch_add(restore, Ordering::AcqRel);
            }
        }
    }

    fn acquire_credit_upstream(
        &self,
        upstream: &dyn Source,
        what: &'static str,
        deficit: u64,
        target: u64,
        exclude_slot: Option<usize>,
        counters: &mut AcquireCounters,
    ) -> Result<u64> {
        let target = target.max(deficit);
        let mut from_pool_acc = 0u64;
        let mut stolen_slots_acc = 0u64;
        let mut did_global_reclaim = false;
        let mut did_pressure_evict = false;

        loop {
            let have = from_pool_acc.saturating_add(stolen_slots_acc);
            let rem_deficit = deficit.saturating_sub(have);
            if rem_deficit == 0 {
                if from_pool_acc > 0 {
                    self.accounting
                        .global_used
                        .0
                        .fetch_add(from_pool_acc, Ordering::AcqRel);
                }
                counters.reclaimed_bytes =
                    counters.reclaimed_bytes.saturating_add(stolen_slots_acc);
                return Ok(have);
            }

            // Fast path (0 upstream calls): claim retained idle credit from `pooled_idle`.
            let want_pool = if have > 0 || did_global_reclaim || memory::has_waiters() {
                rem_deficit
            } else {
                target.max(rem_deficit)
            };
            let pool_hit = self.steal_from_pool(want_pool);
            if pool_hit > 0 {
                let Some(next_pool) = from_pool_acc.checked_add(pool_hit) else {
                    self.refund_upstream_partial(upstream, from_pool_acc, stolen_slots_acc, true);
                    upstream.give(pool_hit);
                    return Err(LimboError::IntegerOverflow);
                };
                from_pool_acc = next_pool;
                let total_have = from_pool_acc.saturating_add(stolen_slots_acc);
                if total_have >= deficit {
                    self.accounting
                        .global_used
                        .0
                        .fetch_add(from_pool_acc, Ordering::AcqRel);
                    counters.reclaimed_bytes =
                        counters.reclaimed_bytes.saturating_add(stolen_slots_acc);
                    return Ok(total_have);
                }
                continue;
            }

            let rem_target = if have > 0 || did_global_reclaim || memory::has_waiters() {
                rem_deficit
            } else {
                target.max(rem_deficit)
            };

            counters.global_cas_ops = counters.global_cas_ops.saturating_add(1);
            match upstream.take(what, rem_target) {
                Ok(()) => {
                    let Some(add_global) = from_pool_acc.checked_add(rem_target) else {
                        upstream.give(rem_target);
                        self.refund_upstream_partial(
                            upstream,
                            from_pool_acc,
                            stolen_slots_acc,
                            true,
                        );
                        return Err(LimboError::IntegerOverflow);
                    };
                    let Some(total_granted) = have.checked_add(rem_target) else {
                        upstream.give(rem_target);
                        self.refund_upstream_partial(
                            upstream,
                            from_pool_acc,
                            stolen_slots_acc,
                            true,
                        );
                        return Err(LimboError::IntegerOverflow);
                    };
                    self.accounting
                        .global_used
                        .0
                        .fetch_add(add_global, Ordering::AcqRel);
                    counters.reclaimed_bytes =
                        counters.reclaimed_bytes.saturating_add(stolen_slots_acc);
                    return Ok(total_granted);
                }
                Err(LimboError::MemoryBudget(mut last_err)) => {
                    let late_pool = self.steal_from_pool(rem_deficit);
                    if late_pool > 0 {
                        let Some(next_pool) = from_pool_acc.checked_add(late_pool) else {
                            self.refund_upstream_partial(
                                upstream,
                                from_pool_acc,
                                stolen_slots_acc,
                                true,
                            );
                            upstream.give(late_pool);
                            return Err(LimboError::IntegerOverflow);
                        };
                        from_pool_acc = next_pool;
                        continue;
                    }
                    let (stolen_now, slot_cas_ops) =
                        self.steal_from_idle_slots(rem_deficit, exclude_slot);
                    counters.reclaim_cas_ops =
                        counters.reclaim_cas_ops.saturating_add(slot_cas_ops);
                    if stolen_now > 0 {
                        self.global_reclaim_epoch.0.fetch_add(1, Ordering::Release);
                        let Some(next_stolen) = stolen_slots_acc.checked_add(stolen_now) else {
                            self.return_global_direct(stolen_now);
                            self.refund_upstream_partial(
                                upstream,
                                from_pool_acc,
                                stolen_slots_acc,
                                true,
                            );
                            return Err(LimboError::IntegerOverflow);
                        };
                        stolen_slots_acc = next_stolen;
                        continue;
                    }
                    if rem_target > rem_deficit {
                        counters.global_cas_ops = counters.global_cas_ops.saturating_add(1);
                        match upstream.take(what, rem_deficit) {
                            Ok(()) => {
                                let Some(add_global) = from_pool_acc.checked_add(rem_deficit)
                                else {
                                    upstream.give(rem_deficit);
                                    self.refund_upstream_partial(
                                        upstream,
                                        from_pool_acc,
                                        stolen_slots_acc,
                                        true,
                                    );
                                    return Err(LimboError::IntegerOverflow);
                                };
                                let Some(total_granted) = have.checked_add(rem_deficit) else {
                                    upstream.give(rem_deficit);
                                    self.refund_upstream_partial(
                                        upstream,
                                        from_pool_acc,
                                        stolen_slots_acc,
                                        true,
                                    );
                                    return Err(LimboError::IntegerOverflow);
                                };
                                self.accounting
                                    .global_used
                                    .0
                                    .fetch_add(add_global, Ordering::AcqRel);
                                counters.reclaimed_bytes =
                                    counters.reclaimed_bytes.saturating_add(stolen_slots_acc);
                                return Ok(total_granted);
                            }
                            Err(LimboError::MemoryBudget(exact_err)) => {
                                last_err = exact_err;
                            }
                            Err(other) => {
                                self.refund_upstream_partial(
                                    upstream,
                                    from_pool_acc,
                                    stolen_slots_acc,
                                    false,
                                );
                                return Err(other);
                            }
                        }
                    }
                    if !did_global_reclaim && !upstream.reclaims_on_refusal() {
                        did_global_reclaim = true;
                        let reclaimed = memory::reclaim_idle_credits();
                        if reclaimed > 0 {
                            continue;
                        }
                    }
                    if !did_pressure_evict {
                        did_pressure_evict = true;
                        if memory::reclaim_pressure_for(upstream) > 0 {
                            continue;
                        }
                    }
                    self.refund_upstream_partial(upstream, from_pool_acc, stolen_slots_acc, true);
                    return Err(LimboError::MemoryBudget(last_err));
                }
                Err(other) => {
                    self.refund_upstream_partial(upstream, from_pool_acc, stolen_slots_acc, false);
                    return Err(other);
                }
            }
        }
    }
}

impl Drop for HierarchicalBudget {
    fn drop(&mut self) {
        for lock in &self.dynamic_buckets {
            // `CreditSegment::drop` frees each segment's arrays and refunds its charge once the
            // final `Arc<CreditSegment>` is dropped.
            let _ = lock.write().take();
        }
        let remaining_pool = self.accounting.pooled_idle.0.swap(0, Ordering::AcqRel);
        if remaining_pool > 0 {
            if let Some(ref upstream) = self.accounting.upstream {
                upstream.give(remaining_pool);
            }
        }
    }
}

impl Source for HierarchicalBudget {
    fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
        let mut counters = AcquireCounters::default();
        self.acquire_credit(what, bytes, bytes, bytes, None, &mut counters)
            .map(|_| ())
    }

    fn give(&self, bytes: u64) {
        self.return_global(bytes);
    }

    fn room(&self) -> Result<u64> {
        match &self.accounting.upstream {
            Some(upstream) => upstream.room(),
            None => Ok(self.global_limit.saturating_sub(self.global_used())),
        }
    }

    fn reclaims_on_refusal(&self) -> bool {
        true
    }
}

/// Atomically transfers up to `max_bytes` out of a parked slot's `idle_available`.
///
/// The CAS on `slot.idle_available` is totally ordered with the owning worker's `swap(0)` in
/// [`CreditLease::resume`] and [`CreditLease::drop`], guaranteeing each parked byte is claimed
/// by at most one thread.
fn try_steal_slot(slot: &CreditSlot, max_bytes: u64) -> (u64, u64) {
    if max_bytes == 0 || slot.active_flag.load(Ordering::Acquire) {
        return (0, 0);
    }
    let mut cur = slot.idle_available.load(Ordering::Acquire);
    let mut cas_ops = 0u64;
    loop {
        if cur == 0 || slot.active_flag.load(Ordering::Acquire) {
            return (0, cas_ops);
        }
        let take = cur.min(max_bytes);
        let next = cur.saturating_sub(take);
        cas_ops = cas_ops.saturating_add(1);
        match slot.idle_available.compare_exchange_weak(
            cur,
            next,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                slot.reclaim_epoch.fetch_add(1, Ordering::Release);
                return (take, cas_ops);
            }
            Err(observed) => cur = observed,
        }
    }
}

/// Per-worker lock-free memory credit lease (`docs/CONCURRENCY_DESIGN.md`, Phase 1 Item 1.2).
///
/// Steady-state [`CreditLease::reserve`] and [`CreditLease::release`] execute with zero global
/// atomics and zero locks. Dropping the lease returns 100% of remaining cached and parked credit
/// back to the parent [`HierarchicalBudget`].
pub struct CreditLease<'a> {
    budget: BudgetHandle<'a>,
    segment: Option<Arc<CreditSegment>>,
    slot_offset: usize,
    slot_idx: usize,
    state: LeaseState,
    ewma_txn_bytes: u64,
    /// The bytes the running transaction holds: reserved less released since it began.
    txn_live: u64,
    global_cas_ops: u64,
    reclaim_cas_ops: u64,
    global_return_ops: u64,
    reclaimed_bytes: u64,
}

impl fmt::Debug for CreditLease<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreditLease")
            .field("slot_idx", &self.slot_idx)
            .field("state", &self.state)
            .field("ewma_txn_bytes", &self.ewma_txn_bytes)
            .field("txn_live", &self.txn_live)
            .field("global_cas_ops", &self.global_cas_ops)
            .field("reclaim_cas_ops", &self.reclaim_cas_ops)
            .field("global_return_ops", &self.global_return_ops)
            .field("reclaimed_bytes", &self.reclaimed_bytes)
            .finish()
    }
}

impl CreditLease<'_> {
    #[inline]
    fn budget(&self) -> &HierarchicalBudget {
        self.budget.as_ref()
    }

    #[inline]
    fn slot(&self) -> Option<&CreditSlot> {
        self.segment
            .as_ref()
            .and_then(|seg| seg.slots.get(self.slot_offset))
    }

    #[inline]
    fn publish_local_available(&self, available: u64) {
        if let Some(slot) = self.slot() {
            slot.local_available.store(available, Ordering::Release);
        }
    }

    /// Reserves `bytes` for `what`.
    ///
    /// Executes zero global atomics and zero locks when active with `bytes <= available`. Refusal
    /// via [`LimboError::MemoryBudget`] leaves the caller's available balance unchanged.
    #[inline]
    pub fn reserve(&mut self, what: &'static str, bytes: u64) -> Result<()> {
        if let LeaseState::Active { available } = &mut self.state {
            if bytes <= *available {
                let next = available.saturating_sub(bytes);
                *available = next;
                self.publish_local_available(next);
                self.txn_live = self.txn_live.saturating_add(bytes);
                return Ok(());
            }
        }
        if bytes == 0 {
            return Ok(());
        }
        self.reserve_slow(what, bytes)
    }

    #[cold]
    fn reserve_slow(&mut self, what: &'static str, bytes: u64) -> Result<()> {
        if matches!(self.state, LeaseState::Idle) {
            let _ = self.resume();
        }
        let avail_before = match &mut self.state {
            LeaseState::Active { available } => {
                if bytes <= *available {
                    let next = available.saturating_sub(bytes);
                    *available = next;
                    self.publish_local_available(next);
                    self.txn_live = self.txn_live.saturating_add(bytes);
                    return Ok(());
                }
                *available
            }
            LeaseState::Idle => 0,
        };
        let Some(deficit) = bytes.checked_sub(avail_before) else {
            return Err(LimboError::IntegerOverflow);
        };
        // A lease with no learned footprint refills exact-fit (no picked initial quantum); one
        // with a footprint doubles a transaction's credit past it at each refill.
        let held = if self.ewma_txn_bytes > 0 {
            self.txn_live
        } else {
            0
        };
        let target = deficit
            .max(self.ewma_txn_bytes.saturating_mul(TARGET_MULTIPLIER))
            .max(held);
        let mut counters = AcquireCounters::default();
        let res = self.budget().acquire_credit(
            what,
            bytes,
            deficit,
            target,
            Some(self.slot_idx),
            &mut counters,
        );
        self.global_cas_ops = self.global_cas_ops.saturating_add(counters.global_cas_ops);
        self.reclaim_cas_ops = self
            .reclaim_cas_ops
            .saturating_add(counters.reclaim_cas_ops);
        self.reclaimed_bytes = self
            .reclaimed_bytes
            .saturating_add(counters.reclaimed_bytes);
        let granted = res?;
        self.txn_live = self.txn_live.saturating_add(bytes);
        let new_available = granted.saturating_sub(deficit);
        self.state = LeaseState::Active {
            available: new_available,
        };
        self.publish_local_available(new_available);
        Ok(())
    }

    /// Returns `bytes` of released memory to this lease.
    ///
    /// While active within `<= 4× ewma_txn_bytes` (and without parked process-budget waiters),
    /// executes zero global atomics. Past `4× ewma_txn_bytes`, contracts excess credit down to
    /// `2× ewma_txn_bytes` (CLRS §17.4). While parked, returns directly to `global_used`.
    #[inline]
    pub fn release(&mut self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.txn_live = self.txn_live.saturating_sub(bytes);
        let has_waiters = self.budget().has_upstream_waiters();
        match &mut self.state {
            LeaseState::Active { available } => {
                if has_waiters {
                    let give_back = available.saturating_add(bytes);
                    *available = 0;
                    self.publish_local_available(0);
                    self.contract_slow(give_back);
                    return;
                }
                let next = available.saturating_add(bytes);
                *available = next;
                self.publish_local_available(next);
                self.maybe_contract();
            }
            LeaseState::Idle => {
                self.global_return_ops = self.global_return_ops.saturating_add(1);
                self.budget().return_global(bytes);
            }
        }
    }

    /// Ends the running transaction's count of the bytes it holds, updates the learned
    /// transaction footprint EWMA (RFC 6298 §2.3, `α = 1/8`), and contracts excess local credit
    /// if the updated `4×` ceiling fell below cached `available`.
    pub fn record_txn_footprint(&mut self, bytes: u64) {
        self.txn_live = 0;
        if bytes == 0 {
            return;
        }
        if self.ewma_txn_bytes == 0 {
            self.ewma_txn_bytes = bytes;
        } else if bytes > self.ewma_txn_bytes {
            let diff = bytes.saturating_sub(self.ewma_txn_bytes);
            let step = diff
                .saturating_sub(1)
                .checked_div(EWMA_DENOMINATOR)
                .unwrap_or(0)
                .saturating_add(1);
            self.ewma_txn_bytes = self.ewma_txn_bytes.saturating_add(step);
        } else if bytes < self.ewma_txn_bytes {
            let diff = self.ewma_txn_bytes.saturating_sub(bytes);
            let step = diff
                .saturating_sub(1)
                .checked_div(EWMA_DENOMINATOR)
                .unwrap_or(0)
                .saturating_add(1);
            self.ewma_txn_bytes = self.ewma_txn_bytes.saturating_sub(step);
        }
        self.maybe_contract();
    }

    /// Parks this worker between transactions, exposing unused local credit in `slot.idle_available`
    /// for lock-free peer reclamation under budget pressure. Idempotent if already parked.
    pub fn park(&mut self) {
        self.txn_live = 0;
        let avail = match self.state {
            LeaseState::Active { available } => available,
            LeaseState::Idle => return,
        };
        self.state = LeaseState::Idle;
        if let Some(slot) = self.slot() {
            if avail > 0 {
                slot.idle_available.fetch_add(avail, Ordering::AcqRel);
            }
            slot.active_flag.store(false, Ordering::Release);
            slot.local_available.store(0, Ordering::Release);
        }
    }

    /// Transitions a parked lease back to active, atomically claiming any un-reclaimed credit from
    /// `slot.idle_available` so reclaimed bytes can never be double-spent. Returns the local credit
    /// balance now held by this active lease.
    pub fn resume(&mut self) -> u64 {
        match self.state {
            LeaseState::Active { available } => available,
            LeaseState::Idle => {
                let kept = if let Some(slot) = self.slot() {
                    slot.active_flag.store(true, Ordering::Release);
                    let kept = slot.idle_available.swap(0, Ordering::AcqRel);
                    slot.local_available.store(kept, Ordering::Release);
                    kept
                } else {
                    0
                };
                self.state = LeaseState::Active { available: kept };
                kept
            }
        }
    }

    /// Returns `true` while this lease is parked and its unused credit is eligible for reclaim.
    pub fn is_parked(&self) -> bool {
        matches!(self.state, LeaseState::Idle)
    }

    /// Unused credit currently held privately (when active) or parked in this lease's slot.
    pub fn available(&self) -> u64 {
        match self.state {
            LeaseState::Active { available } => available,
            LeaseState::Idle => self.slot().map_or(0, CreditSlot::idle_available),
        }
    }

    /// Current learned transaction footprint EWMA in bytes (`0` before first observation).
    pub fn ewma_txn_bytes(&self) -> u64 {
        self.ewma_txn_bytes
    }

    /// Index of the [`CreditSlot`] owned by this lease inside [`HierarchicalBudget`].
    pub fn slot_index(&self) -> usize {
        self.slot_idx
    }

    /// Monotonic count of peer credit reclamations executed against this lease's slot.
    pub fn slot_reclaim_epoch(&self) -> u64 {
        self.slot().map_or(0, CreditSlot::reclaim_epoch)
    }

    /// Total `global_used` CAS attempts executed by this lease across slow-path refills.
    pub fn global_cas_ops(&self) -> u64 {
        self.global_cas_ops
    }

    /// Total peer-slot CAS attempts executed by this lease during idle-credit reclamation.
    pub fn reclaim_cas_ops(&self) -> u64 {
        self.reclaim_cas_ops
    }

    /// Total contraction or idle-release returns issued to `global_used` by this lease.
    pub fn global_return_ops(&self) -> u64 {
        self.global_return_ops
    }

    /// Sum of global CAS refills, peer-reclaim CAS attempts, and global contraction returns.
    pub fn total_global_atomic_ops(&self) -> u64 {
        self.global_cas_ops
            .saturating_add(self.reclaim_cas_ops)
            .saturating_add(self.global_return_ops)
    }

    /// Total bytes directly reclaimed from idle peer slots by this lease.
    pub fn reclaimed_bytes(&self) -> u64 {
        self.reclaimed_bytes
    }

    #[inline]
    fn maybe_contract(&mut self) {
        if let LeaseState::Active { available } = &mut self.state {
            let high_water = self
                .ewma_txn_bytes
                .saturating_mul(CONTRACTION_HIGH_WATER_MULTIPLIER);
            if high_water > 0 && *available > high_water {
                let target = self.ewma_txn_bytes.saturating_mul(TARGET_MULTIPLIER);
                let give_back = available.saturating_sub(target);
                *available = target;
                self.publish_local_available(target);
                self.contract_slow(give_back);
            }
        }
    }

    #[cold]
    fn contract_slow(&mut self, give_back: u64) {
        self.global_return_ops = self.global_return_ops.saturating_add(1);
        self.budget().return_global(give_back);
    }
}

impl Drop for CreditLease<'_> {
    fn drop(&mut self) {
        let local_avail = match self.state {
            LeaseState::Active { available } => available,
            LeaseState::Idle => 0,
        };
        self.state = LeaseState::Idle;
        if let Some(seg) = self.segment.take() {
            if let Some(slot) = seg.slots.get(self.slot_offset) {
                slot.active_flag.store(true, Ordering::Release);
                slot.local_available.store(0, Ordering::Release);
                let parked_avail = slot.idle_available.swap(0, Ordering::AcqRel);
                let total_return = local_avail.saturating_add(parked_avail);
                if total_return > 0 {
                    self.budget().return_global(total_return);
                }
                slot.active_flag.store(false, Ordering::Release);
                slot.occupied.store(false, Ordering::Release);
            } else if local_avail > 0 {
                self.budget().return_global(local_avail);
            }
            seg.release_bit(self.slot_offset);
            let bucket_idx = seg.bucket_idx;
            let bit = bucket_bit(bucket_idx);
            let prev_non_full = if bit != 0 {
                self.budget()
                    .non_full_buckets
                    .0
                    .fetch_or(bit, Ordering::SeqCst)
            } else {
                0
            };
            let prev = seg.occupied_count.0.fetch_sub(1, Ordering::SeqCst);
            if bucket_idx > 0 && prev == 1 && self.budget().can_retire_idle_segment() {
                let _ = self.budget().try_retire_segment(bucket_idx, Some(seg));
                let _ = self.budget().retire_empty_dynamic_segments();
            } else if bucket_idx == 0
                && (prev == 1 || (prev_non_full & 1) == 0 || prev == seg.slots.len())
                && (self.budget().active_buckets.0.load(Ordering::SeqCst) & !1u32) != 0
            {
                drop(seg);
                let _ = self.budget().retire_empty_dynamic_segments();
            }
        } else if local_avail > 0 {
            self.budget().return_global(local_avail);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::versioned::memory::{test_global_memory_lock, Capped};

    /// An upstream source that counts the takes it is asked for.
    struct Counted {
        inner: Capped,
        takes: AtomicU64,
    }

    impl Counted {
        fn new(limit: u64) -> Arc<Self> {
            Arc::new(Self {
                inner: Capped::new(limit),
                takes: AtomicU64::new(0),
            })
        }

        fn takes(&self) -> u64 {
            self.takes.load(Ordering::Acquire)
        }
    }

    impl Source for Counted {
        fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
            self.takes.fetch_add(1, Ordering::AcqRel);
            self.inner.take(what, bytes)
        }

        fn give(&self, bytes: u64) {
            self.inner.give(bytes);
        }

        fn room(&self) -> Result<u64> {
            self.inner.room()
        }
    }

    const HEAD: u64 = 56;
    const ROWS: u64 = 100_000;

    /// AC-NS.2.1 (docs/CONCURRENCY_DESIGN.md Phase 1 Item 1.2): a lease whose last transaction
    /// held one 56-byte version head runs one reserving a head 100,000 times, as a 100,000-row
    /// index build after a one-row one does. Expect:
    /// every reservation granted, the upstream asked at most `log2(total) + 1` times because each
    /// refill is at least the bytes the transaction already holds (its credit doubles), and every
    /// byte back upstream once the transaction ends and the lease and budget drop.
    #[test]
    fn one_transactions_refills_double_so_n_reservations_ask_upstream_log_n_times() {
        let _serial = test_global_memory_lock();
        let total = HEAD * ROWS;
        let upstream = Counted::new(total * 4);
        {
            let source: Arc<dyn Source> = upstream.clone();
            let budget = HierarchicalBudget::with_source(source, 1);
            let mut lease = budget.acquire_lease().unwrap();
            lease.record_txn_footprint(HEAD);
            for _ in 0..ROWS {
                lease.reserve("a row's version", HEAD).unwrap();
            }
            let log2_total = u64::from(u64::BITS - total.leading_zeros());
            assert!(
                upstream.takes() <= log2_total + 1,
                "{} upstream takes for {ROWS} reservations; doubling refills take at most {}",
                upstream.takes(),
                log2_total + 1
            );
            lease.release(total);
            lease.record_txn_footprint(total);
        }
        assert_eq!(upstream.inner.held(), 0);
    }

    /// AC-NS.2.1: reservations of one head at a time against a 1 MiB upstream until refused.
    /// Expect: refused only once less than one head's bytes are left (a doubled refill the room
    /// can't hold falls back to the exact deficit), never more held upstream than its limit.
    #[test]
    fn doubled_refills_never_refuse_a_reservation_the_room_still_holds() {
        let _serial = test_global_memory_lock();
        let limit = 1u64 << 20;
        let upstream = Counted::new(limit);
        let source: Arc<dyn Source> = upstream.clone();
        let budget = HierarchicalBudget::with_source(source, 1);
        let mut lease = budget.acquire_lease().unwrap();
        lease.record_txn_footprint(HEAD);
        let mut reserved = 0u64;
        while lease.reserve("a row's version", HEAD).is_ok() {
            reserved += HEAD;
            assert!(upstream.inner.held() <= limit);
        }
        assert!(
            limit - reserved < HEAD,
            "refused with {} bytes left",
            limit - reserved
        );
        assert!(matches!(
            lease.reserve("a row's version", HEAD),
            Err(LimboError::MemoryBudget(_))
        ));
    }

    /// AC-NS.2.1: a transaction whose refills doubled ends. Expect: the credit past twice the
    /// learned footprint goes back upstream at its end, and the next transaction's first refill
    /// starts from the learned footprint again rather than the last doubled refill.
    #[test]
    fn a_transactions_end_returns_its_doubled_credit_and_resets_the_doubling() {
        let _serial = test_global_memory_lock();
        let total = HEAD * ROWS;
        let upstream = Counted::new(total * 4);
        let source: Arc<dyn Source> = upstream.clone();
        let budget = HierarchicalBudget::with_source(source, 1);
        let mut lease = budget.acquire_lease().unwrap();
        lease.record_txn_footprint(HEAD);
        for _ in 0..ROWS {
            lease.reserve("a row's version", HEAD).unwrap();
        }
        lease.release(total);
        lease.record_txn_footprint(HEAD);
        assert!(
            lease.available() <= HEAD * 4,
            "{} bytes kept after the transaction ended",
            lease.available()
        );
        assert!(
            upstream.inner.held() <= HEAD * 8,
            "{} bytes held upstream after the transaction ended",
            upstream.inner.held()
        );
        lease
            .reserve("a row's version", lease.available() + 1)
            .unwrap();
        assert!(
            upstream.inner.held() <= HEAD * 8,
            "the next transaction's first refill held {} bytes upstream",
            upstream.inner.held()
        );
    }

    /// W41B (AC-NS.2.1): segmented dynamic credit leases scale cleanly past 64/128/256 sessions
    /// from a small initial segment, retire empty dynamic segments on any drop order (0..N and
    /// N..0), enforce exact `MemoryBudget` refusal when the shared budget is exhausted, and stay
    /// leak-free under 128-thread concurrent pressure.
    #[test]
    fn w41b_segmented_credit_lease_growth_retirement_budget_bound_and_128_thread_stress() {
        let _serial = test_global_memory_lock();
        use std::collections::HashSet;

        assert!(std::mem::align_of::<CreditSlot>() >= 128);
        assert_eq!(std::mem::size_of::<CreditSlot>() % 128, 0);

        // 1. Forward and reverse drop orders both retire 100% of dynamic segments and refund 0 leaks.
        let upstream = Counted::new(4 * 1024 * 1024);
        let budget = Arc::new(HierarchicalBudget::with_source_segmented(
            upstream.clone(),
            4,
        ));
        for reverse_drop in [false, true] {
            let mut leases = Vec::with_capacity(260);
            let mut seen = HashSet::with_capacity(260);
            for _ in 0..260 {
                let mut l = budget.acquire_lease_shared().unwrap();
                l.reserve("txn", 512).unwrap();
                assert!(seen.insert(l.slot_index()));
                l.release(512);
                leases.push(l);
            }
            assert_eq!(seen.len(), 260);
            assert!(budget.allocated_workers() >= 260);
            if reverse_drop {
                while let Some(l) = leases.pop() {
                    drop(l);
                }
            } else {
                drop(leases);
            }
            assert_eq!(budget.allocated_workers(), 4, "reverse_drop={reverse_drop}");
            assert_eq!(budget.global_used(), 0, "reverse_drop={reverse_drop}");
            assert_eq!(upstream.inner.held(), 0, "reverse_drop={reverse_drop}");
        }

        // 2. Local segmented budget refuses growth with typed MemoryBudget when limit exhausted.
        let tight = HierarchicalBudget::new_segmented(4096, 4);
        let mut initial = Vec::new();
        for _ in 0..4 {
            let mut l = tight.acquire_lease().unwrap();
            l.reserve("pin", 1024).unwrap();
            initial.push(l);
        }
        assert_eq!(tight.global_used(), 4096);
        assert!(matches!(
            tight.acquire_lease(),
            Err(LimboError::MemoryBudget(_))
        ));
        // Park one worker's 1024 B so idle reclamation frees room for growth once sufficient.
        for l in &mut initial {
            l.release(1024);
            l.park();
        }
        let grown = tight
            .acquire_lease()
            .expect("reclaiming parked idle credit must fund dynamic segment growth");
        assert!(grown.slot_index() >= 4);
        drop(grown);
        drop(initial);
        assert_eq!(tight.global_used(), 0);
        assert_eq!(tight.allocated_workers(), 4);

        // 3. 128-thread concurrent acquire/reserve/park/reclaim/drop stress.
        let limit = 8 * 1024 * 1024u64;
        let stress_up = Counted::new(limit);
        let stress_budget = Arc::new(HierarchicalBudget::with_source_segmented(
            stress_up.clone(),
            4,
        ));
        let barrier = std::sync::Barrier::new(128);
        std::thread::scope(|scope| {
            for tid in 0..128usize {
                let b = Arc::clone(&stress_budget);
                let up = Arc::clone(&stress_up);
                let bar = &barrier;
                scope.spawn(move || {
                    bar.wait();
                    for round in 0..16u64 {
                        let mut lease = b.acquire_lease_shared().unwrap();
                        let bytes = ((tid as u64 % 8) + 1 + (round % 4)) * 256;
                        lease.reserve("stress", bytes).unwrap();
                        assert!(up.inner.held() <= limit);
                        lease.release(bytes);
                        if round % 2 == 0 {
                            lease.park();
                            let _ = lease.resume();
                        }
                        drop(lease);
                    }
                });
            }
        });
        assert_eq!(stress_budget.global_used(), 0);
        assert_eq!(stress_budget.allocated_workers(), 4);
        assert_eq!(stress_up.inner.held(), 0);
    }

    /// REV-MAIN-L137-L139 P2 #1: retiring a dynamic segment while a concurrent scan reader still
    /// owns an `Arc<CreditSegment>` must keep the segment's byte charge held until the reader
    /// drops its final `Arc` clone, then refund exact baseline (`0`).
    #[test]
    fn rev_l137_p2_1_retirement_keeps_charge_until_live_reader_arc_drops() {
        let _serial = test_global_memory_lock();
        let upstream = Counted::new(4 * 1024 * 1024);
        let budget = Arc::new(HierarchicalBudget::with_source_segmented(
            upstream.clone(),
            2,
        ));
        let b0_a = budget.acquire_lease_shared().unwrap();
        let b0_b = budget.acquire_lease_shared().unwrap();
        let b1 = budget.acquire_lease_shared().unwrap();
        let expected_dyn = CreditSegment::footprint_bytes(2).unwrap();
        assert_eq!(budget.global_used(), expected_dyn);
        assert_eq!(upstream.inner.held(), expected_dyn);

        // Simulate a concurrent reader holding an `Arc<CreditSegment>` across retirement.
        let reader_seg = budget
            .segment_ref(1)
            .expect("bucket 1 must be installed while b1 lease is held");

        drop(b0_a);
        drop(b0_b);
        drop(b1);

        assert_eq!(budget.allocated_workers(), 2);
        assert_eq!(
            budget.global_used(),
            expected_dyn,
            "budget must remain charged while live reader still owns Arc<CreditSegment>"
        );
        assert_eq!(
            upstream.inner.held(),
            expected_dyn,
            "upstream must remain charged while live reader still owns Arc<CreditSegment>"
        );

        drop(reader_seg);
        assert_eq!(budget.global_used(), 0);
        assert_eq!(upstream.inner.held(), 0);
    }

    /// REV-MAIN-L137-L139 P3 #1: `CreditSegment::footprint_bytes` must include the exact
    /// `ArcInner<CreditSegment>` control-block + alignment-padding layout bytes.
    #[test]
    fn rev_l137_p3_1_segment_footprint_includes_arc_inner_control_block_and_alignment() {
        let header = std::alloc::Layout::new::<[std::sync::atomic::AtomicUsize; 2]>();
        let payload = std::alloc::Layout::new::<CreditSegment>();
        let expected_arc_inner = header.extend(payload).unwrap().0.pad_to_align().size();
        assert!(
            expected_arc_inner
                >= std::mem::size_of::<CreditSegment>() + std::mem::align_of::<CreditSegment>(),
            "expected ArcInner layout ({expected_arc_inner}) to exceed bare CreditSegment ({}) by alignment ({})",
            std::mem::size_of::<CreditSegment>(),
            std::mem::align_of::<CreditSegment>()
        );
        for slot_count in [1usize, 2, 4, 64, 65, 128] {
            let words = slot_count.div_ceil(BITMAP_WORD_BITS);
            let expected = u64::try_from(
                slot_count * std::mem::size_of::<CreditSlot>()
                    + words * std::mem::size_of::<AtomicU64>()
                    + expected_arc_inner,
            )
            .unwrap();
            assert_eq!(
                CreditSegment::footprint_bytes(slot_count).unwrap(),
                expected,
                "slot_count={slot_count}"
            );
        }
    }

    /// REV-MAIN-L137-L139 P2 #2: a stale claimant observing an old/retired segment must never
    /// clear `non_full_buckets` for a newly installed replacement segment, and a growth
    /// `MemoryBudget` refusal must recheck already-funded active buckets before failing.
    #[test]
    fn rev_l137_p2_2_stale_claimant_cannot_clear_new_bucket_hint_and_growth_rechecks_funded() {
        let _serial = test_global_memory_lock();
        let dyn_bytes = CreditSegment::footprint_bytes(2).unwrap();
        // Allow `old_seg` (held by the paused stale claimant) and `new_seg` to coexist, while
        // leaving 0 bytes for bucket 2 (`footprint_bytes(4)`).
        let budget = HierarchicalBudget::new_segmented(dyn_bytes.saturating_mul(2), 2);

        // Install bucket 1 (2 slots), capture its Arc, then retire it cleanly.
        let b0_a = budget.acquire_lease().unwrap();
        let b0_b = budget.acquire_lease().unwrap();
        let b1_a = budget.acquire_lease().unwrap();
        let b1_b = budget.acquire_lease().unwrap();
        let old_seg = budget.segment_ref(1).unwrap();
        assert!(!old_seg.has_any_free());
        drop(b0_a);
        drop(b0_b);
        drop(b1_a);
        drop(b1_b);
        assert_eq!(budget.allocated_workers(), 2);

        // Reinstall a fresh segment in bucket 1 (1 of 2 slots occupied, 1 free; budget now full
        // so bucket 2 cannot be funded).
        let b0_a = budget.acquire_lease().unwrap();
        let b0_b = budget.acquire_lease().unwrap();
        let b1_new = budget.acquire_lease().unwrap();
        assert_ne!(budget.non_full_buckets.0.load(Ordering::Acquire) & 2, 0);

        // Stale claimant holding `old_seg` must NOT clear bit 1 of the replacement bucket.
        assert!(budget.clear_bucket_non_full(1, &old_seg).is_none());
        assert_ne!(
            budget.non_full_buckets.0.load(Ordering::Acquire) & 2,
            0,
            "stale claimant cleared non_full hint for newly installed bucket 1"
        );

        // Even if bit 1 is cleared while bucket 1 still has an already-funded free slot and
        // bucket 2 hits MemoryBudget, `acquire_lease` must recheck funded active buckets.
        budget.non_full_buckets.0.fetch_and(!2, Ordering::SeqCst);
        let b1_second = budget
            .acquire_lease()
            .expect("must claim already-funded free slot in bucket 1 instead of MemoryBudget");
        assert!(b1_second.slot_index() >= 2 && b1_second.slot_index() < 4);

        drop(b1_second);
        drop(b1_new);
        drop(b0_a);
        drop(b0_b);
        drop(old_seg);
        assert_eq!(budget.global_used(), 0);
        assert_eq!(budget.allocated_workers(), 2);
    }

    /// REV-MAIN-L137-L139 P3 #2: empty dynamic segments whose retirement was deferred while
    /// bucket 0 was full must retire immediately once bucket 0 regains free capacity, even with
    /// one base lease still retained.
    #[test]
    fn rev_l137_p3_2_partial_drain_retires_empty_dynamic_segment_with_one_base_lease_retained() {
        let _serial = test_global_memory_lock();
        let upstream = Counted::new(4 * 1024 * 1024);
        let budget = Arc::new(HierarchicalBudget::with_source_segmented(
            upstream.clone(),
            4,
        ));

        let mut base = Vec::new();
        for _ in 0..4 {
            base.push(budget.acquire_lease_shared().unwrap());
        }
        let dyn_lease = budget.acquire_lease_shared().unwrap();
        assert_eq!(budget.allocated_workers(), 8);
        assert!(budget.global_used() > 0);

        // Drop dynamic lease while bucket 0 is completely full: contraction is deferred.
        drop(dyn_lease);
        assert_eq!(budget.allocated_workers(), 8);

        // Drop 3 of 4 base leases, keeping 1 base lease alive: bucket 0 transitions full ->
        // non-full and must immediately retire the empty dynamic segment.
        base.truncate(1);
        assert_eq!(
            budget.allocated_workers(),
            4,
            "empty dynamic segment must retire as soon as bucket 0 regains capacity"
        );
        assert_eq!(budget.global_used(), 0);
        assert_eq!(upstream.inner.held(), 0);

        drop(base);
        assert_eq!(budget.global_used(), 0);
        assert_eq!(upstream.inner.held(), 0);
    }
}
