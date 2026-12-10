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
use crate::sync::atomic::{fence, AtomicBool, AtomicU64, Ordering};
use crate::sync::Arc;
use crate::Result;
use std::fmt;

/// CLRS §17.4 dynamic-table expansion target multiplier (`2× ewma_txn_bytes`).
const TARGET_MULTIPLIER: u64 = 2;
/// CLRS §17.4 dynamic-table contraction high-water multiplier (`4× ewma_txn_bytes`).
const CONTRACTION_HIGH_WATER_MULTIPLIER: u64 = 4;
/// RFC 6298 §2.3 (Jacobson/Karels) EWMA smoothing denominator (`α = 1/8`).
const EWMA_DENOMINATOR: u64 = 8;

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

/// Global byte-bounded memory budget with a bounded array of cache-line-isolated [`CreditSlot`]s.
///
/// Implements [`Source`] so shared storage components and per-worker [`CreditLease`]s draw from
/// the same strict ceiling (`global_used <= global_limit`) with automatic lock-free idle credit
/// reclamation on pressure.
pub struct HierarchicalBudget {
    global_used: PaddedAtomicU64,
    pooled_idle: PaddedAtomicU64,
    global_reclaim_epoch: PaddedAtomicU64,
    global_limit: u64,
    upstream: Option<Arc<dyn Source>>,
    slots: Box<[CreditSlot]>,
}

impl fmt::Debug for HierarchicalBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HierarchicalBudget")
            .field("global_used", &self.global_used())
            .field("pooled_idle", &self.pooled_idle.0.load(Ordering::Acquire))
            .field("global_limit", &self.global_limit)
            .field("max_workers", &self.slots.len())
            .field("reclaim_epoch", &self.reclaim_epoch())
            .finish()
    }
}

impl HierarchicalBudget {
    /// Creates a budget capped at `global_limit` bytes with `max_workers` bounded credit slots.
    pub fn new(global_limit: u64, max_workers: usize) -> Self {
        let slots = (0..max_workers)
            .map(|_| CreditSlot::new())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            global_used: PaddedAtomicU64::new(0),
            pooled_idle: PaddedAtomicU64::new(0),
            global_reclaim_epoch: PaddedAtomicU64::new(0),
            global_limit,
            upstream: None,
            slots,
        }
    }

    /// Creates a budget drawing coarse credit refills from an upstream [`Source`] with
    /// `max_workers` bounded credit slots.
    pub fn with_source(source: Arc<dyn Source>, max_workers: usize) -> Self {
        let slots = (0..max_workers)
            .map(|_| CreditSlot::new())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            global_used: PaddedAtomicU64::new(0),
            pooled_idle: PaddedAtomicU64::new(0),
            global_reclaim_epoch: PaddedAtomicU64::new(0),
            global_limit: u64::MAX,
            upstream: Some(source),
            slots,
        }
    }

    /// Creates a budget sized to this host's runtime available parallelism (at least 1 slot).
    pub fn with_default_workers(global_limit: u64) -> Self {
        let workers = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        Self::new(global_limit, workers)
    }

    fn claim_slot_index(&self) -> Result<usize> {
        let len = self.slots.len();
        if len == 0 {
            return Err(LimboError::Busy);
        }
        let start = worker_stripe().checked_rem(len).unwrap_or(0);
        let probe = self
            .slots
            .iter()
            .enumerate()
            .skip(start)
            .chain(self.slots.iter().enumerate().take(start));
        for (idx, slot) in probe {
            if slot
                .occupied
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                slot.local_available.store(0, Ordering::Release);
                slot.active_flag.store(true, Ordering::Release);
                return Ok(idx);
            }
        }
        Err(LimboError::Busy)
    }

    /// Acquires an exclusive [`CreditLease`] bound to a free slot, or returns [`LimboError::Busy`]
    /// if all `max_workers` slots are currently occupied.
    pub fn acquire_lease(&self) -> Result<CreditLease<'_>> {
        let slot_idx = self.claim_slot_index()?;
        Ok(CreditLease {
            budget: BudgetHandle::Borrowed(self),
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

    /// Acquires an owned `'static` [`CreditLease`] holding an [`Arc`] clone of this budget,
    /// returning [`LimboError::Busy`] if all `max_workers` slots are currently occupied.
    pub fn acquire_lease_shared(self: &Arc<Self>) -> Result<CreditLease<'static>> {
        let slot_idx = self.claim_slot_index()?;
        Ok(CreditLease {
            budget: BudgetHandle::Shared(Arc::clone(self)),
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

    /// Current globally accounted bytes (`sum(in_use + local_available + idle_available)`).
    pub fn global_used(&self) -> u64 {
        self.global_used.0.load(Ordering::Acquire)
    }

    /// Live bytes actively in use (`global_used - sum(cached_available)`), excluding unused
    /// per-worker local and parked credit caches.
    pub fn live_used(&self) -> u64 {
        let used = self.global_used.0.load(Ordering::Acquire);
        let cached = self.slots.iter().fold(0u64, |sum, slot| {
            let slot_cached = if slot.active_flag.load(Ordering::Acquire) {
                slot.local_available.load(Ordering::Acquire)
            } else {
                slot.idle_available.load(Ordering::Acquire)
            };
            sum.saturating_add(slot_cached)
        });
        used.saturating_sub(cached)
    }

    /// Hard upper bound in bytes that `global_used` never exceeds.
    pub fn global_limit(&self) -> u64 {
        self.global_limit
    }

    /// Bounded number of concurrent worker slots configured on this budget.
    pub fn max_workers(&self) -> usize {
        self.slots.len()
    }

    /// Monotonic count of idle-credit reclamation sweeps that recovered nonzero bytes.
    pub fn reclaim_epoch(&self) -> u64 {
        self.global_reclaim_epoch.0.load(Ordering::Acquire)
    }

    /// Point-in-time sum of unused bytes currently parked across all idle worker slots and the
    /// upstream idle credit pool.
    pub fn total_idle_available(&self) -> u64 {
        let parked = self
            .slots
            .iter()
            .fold(0u64, |sum, slot| sum.saturating_add(slot.idle_available()));
        parked.saturating_add(self.pooled_idle.0.load(Ordering::Acquire))
    }

    /// Lock-free sweeps all idle worker slots and pooled upstream idle credit, returning freed
    /// bytes directly to `global_used` and any upstream [`Source`].
    pub fn reclaim_idle_credits(&self) -> u64 {
        let mut reclaimed = 0u64;
        for slot in &self.slots {
            let (stolen, _) = try_steal_slot(slot, u64::MAX);
            if stolen > 0 {
                self.return_global_direct(stolen);
                reclaimed = reclaimed.saturating_add(stolen);
            }
        }
        let pooled = self.pooled_idle.0.swap(0, Ordering::AcqRel);
        if pooled > 0 {
            if let Some(ref upstream) = self.upstream {
                upstream.give(pooled);
            }
            reclaimed = reclaimed.saturating_add(pooled);
        }
        if reclaimed > 0 {
            self.global_reclaim_epoch.0.fetch_add(1, Ordering::Release);
        }
        reclaimed
    }

    fn has_upstream_waiters(&self) -> bool {
        self.upstream.is_some() && memory::has_waiters()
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
        self.sub_global_used(bytes);
        if let Some(ref upstream) = self.upstream {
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

    /// Steals up to `max_bytes` directly from parked peer slots via partial CAS on each slot's
    /// `idle_available`, leaving any excess credit intact for the parked worker or other peers.
    fn steal_from_idle_slots(&self, max_bytes: u64, exclude_slot: Option<usize>) -> (u64, u64) {
        let len = self.slots.len();
        if max_bytes == 0 || len == 0 {
            return (0, 0);
        }
        let start = match exclude_slot {
            Some(idx) => idx
                .checked_add(1)
                .and_then(|n| n.checked_rem(len))
                .unwrap_or(0),
            None => worker_stripe().checked_rem(len).unwrap_or(0),
        };
        let mut stolen_total = 0u64;
        let mut cas_ops = 0u64;
        let iter = self
            .slots
            .iter()
            .enumerate()
            .skip(start)
            .chain(self.slots.iter().enumerate().take(start));
        for (idx, slot) in iter {
            if exclude_slot == Some(idx) {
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
        if let Some(ref upstream) = self.upstream {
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

            let cur = self.global_used.0.load(Ordering::Acquire);
            let headroom = self.global_limit.saturating_sub(cur);
            if headroom >= rem_deficit {
                let grant = rem_target.min(headroom);
                let Some(next) = cur.checked_add(grant) else {
                    self.return_global(stolen_acc);
                    return Err(LimboError::IntegerOverflow);
                };
                counters.global_cas_ops = counters.global_cas_ops.saturating_add(1);
                if self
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

            let cur_after = self.global_used.0.load(Ordering::Acquire);
            if self.global_limit.saturating_sub(cur_after) >= rem_deficit {
                continue;
            }

            if stolen_acc > 0 {
                self.return_global(stolen_acc);
            }
            let held = self.global_used.0.load(Ordering::Acquire);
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
                self.pooled_idle.0.fetch_add(restore, Ordering::AcqRel);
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
                    self.global_used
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
                    self.global_used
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
                    self.global_used.0.fetch_add(add_global, Ordering::AcqRel);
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
                                self.global_used.0.fetch_add(add_global, Ordering::AcqRel);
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
        let remaining_pool = self.pooled_idle.0.swap(0, Ordering::AcqRel);
        if remaining_pool > 0 {
            if let Some(ref upstream) = self.upstream {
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
        match &self.upstream {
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
        self.budget().slots.get(self.slot_idx)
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
        if let Some(slot) = self.slot() {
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
}
