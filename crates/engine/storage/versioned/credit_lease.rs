//! Lock-free hierarchical thread-local memory budget credit leases
//! (`docs/CONCURRENCY_DESIGN.md`, Phase 1 Item 1.2).
//!
//! Each worker holds a lifetime-bound [`CreditLease`] pinned to a dedicated 128-byte-aligned
//! [`CreditSlot`] inside [`HierarchicalBudget`]. Steady-state [`CreditLease::reserve`] and
//! [`CreditLease::release`] run with zero atomics and zero locks against the lease's private
//! `available` balance. Refill quanta (`2× ewma_txn_bytes`) and amortized contraction
//! (`> 4× ewma_txn_bytes` back to `2× ewma_txn_bytes`, CLRS §17.4) adapt dynamically from
//! observed per-transaction footprints via RFC 6298 §2.3 EWMA (`α = 1/8`).
//!
//! Under global headroom pressure, callers lock-free reclaim parked unused credit from idle
//! workers via partial compare-exchange on `CreditSlot::idle_available` before refusing with
//! [`LimboError::MemoryBudget`], preserving `sum(in_use + available + parked) == global_used <= global_limit`
//! to the exact byte at every instruction.

use super::memory::Source;
use crate::error::LimboError;
use crate::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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
    idle_available: AtomicU64,
    reclaim_epoch: AtomicU64,
}

impl CreditSlot {
    fn new() -> Self {
        Self {
            occupied: AtomicBool::new(false),
            active_flag: AtomicBool::new(false),
            idle_available: AtomicU64::new(0),
            reclaim_epoch: AtomicU64::new(0),
        }
    }

    /// Returns `true` while an owning worker is active (spending local credit with 0 atomics).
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
    global_reclaim_epoch: PaddedAtomicU64,
    global_limit: u64,
    slots: Box<[CreditSlot]>,
}

impl fmt::Debug for HierarchicalBudget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HierarchicalBudget")
            .field("global_used", &self.global_used())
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
            global_reclaim_epoch: PaddedAtomicU64::new(0),
            global_limit,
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

    /// Acquires an exclusive [`CreditLease`] bound to a free slot, or returns [`LimboError::Busy`]
    /// if all `max_workers` slots are currently occupied.
    pub fn acquire_lease(&self) -> Result<CreditLease<'_>> {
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
                slot.active_flag.store(true, Ordering::Release);
                return Ok(CreditLease {
                    budget: self,
                    slot,
                    slot_idx: idx,
                    state: LeaseState::Active { available: 0 },
                    ewma_txn_bytes: 0,
                    global_cas_ops: 0,
                    reclaim_cas_ops: 0,
                    global_return_ops: 0,
                    reclaimed_bytes: 0,
                });
            }
        }
        Err(LimboError::Busy)
    }

    /// Current globally accounted bytes (`sum(in_use + local_available + idle_available)`).
    pub fn global_used(&self) -> u64 {
        self.global_used.0.load(Ordering::Acquire)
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

    /// Point-in-time sum of unused bytes currently parked across all idle worker slots.
    pub fn total_idle_available(&self) -> u64 {
        self.slots
            .iter()
            .fold(0u64, |sum, slot| sum.saturating_add(slot.idle_available()))
    }

    /// Lock-free sweeps all idle worker slots and returns their parked credit to `global_used`.
    pub fn reclaim_idle_credits(&self) -> u64 {
        let mut reclaimed = 0u64;
        for slot in &self.slots {
            let (stolen, _) = try_steal_slot(slot, u64::MAX);
            if stolen > 0 {
                self.return_global(stolen);
                reclaimed = reclaimed.saturating_add(stolen);
            }
        }
        if reclaimed > 0 {
            self.global_reclaim_epoch.0.fetch_add(1, Ordering::Release);
        }
        reclaimed
    }

    fn budget_full(&self, what: &'static str, asked: u64, held: u64) -> LimboError {
        LimboError::MemoryBudget(Box::new(crate::BudgetFull {
            what,
            asked,
            held,
            limit: self.global_limit,
        }))
    }

    fn return_global(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut cur = self.global_used.0.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(bytes);
            match self.global_used.0.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(observed) => cur = observed,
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
        Ok(self.global_limit.saturating_sub(self.global_used()))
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
/// Steady-state [`CreditLease::reserve`] and [`CreditLease::release`] execute with zero atomics
/// and zero locks. Dropping the lease returns 100% of remaining cached and parked credit back to
/// the parent [`HierarchicalBudget`].
pub struct CreditLease<'a> {
    budget: &'a HierarchicalBudget,
    slot: &'a CreditSlot,
    slot_idx: usize,
    state: LeaseState,
    ewma_txn_bytes: u64,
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
            .field("global_cas_ops", &self.global_cas_ops)
            .field("reclaim_cas_ops", &self.reclaim_cas_ops)
            .field("global_return_ops", &self.global_return_ops)
            .field("reclaimed_bytes", &self.reclaimed_bytes)
            .finish()
    }
}

impl CreditLease<'_> {
    /// Reserves `bytes` for `what`.
    ///
    /// Executes zero atomics and zero locks when active with `bytes <= available`. Refusal via
    /// [`LimboError::MemoryBudget`] leaves the caller's available balance unchanged.
    #[inline]
    pub fn reserve(&mut self, what: &'static str, bytes: u64) -> Result<()> {
        if let LeaseState::Active { available } = &mut self.state {
            if bytes <= *available {
                *available = available.saturating_sub(bytes);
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
                    *available = available.saturating_sub(bytes);
                    return Ok(());
                }
                *available
            }
            LeaseState::Idle => 0,
        };
        let Some(deficit) = bytes.checked_sub(avail_before) else {
            return Err(LimboError::IntegerOverflow);
        };
        let target = deficit.max(self.ewma_txn_bytes.saturating_mul(TARGET_MULTIPLIER));
        let mut counters = AcquireCounters::default();
        let res = self.budget.acquire_credit(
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
        let new_available = granted.saturating_sub(deficit);
        self.state = LeaseState::Active {
            available: new_available,
        };
        Ok(())
    }

    /// Returns `bytes` of released memory to this lease.
    ///
    /// While active within `<= 4× ewma_txn_bytes`, executes zero atomics. Past `4× ewma_txn_bytes`,
    /// contracts excess credit down to `2× ewma_txn_bytes` (CLRS §17.4). While parked, returns
    /// directly to `global_used`.
    #[inline]
    pub fn release(&mut self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        match &mut self.state {
            LeaseState::Active { available } => {
                *available = available.saturating_add(bytes);
                self.maybe_contract();
            }
            LeaseState::Idle => {
                self.global_return_ops = self.global_return_ops.saturating_add(1);
                self.budget.return_global(bytes);
            }
        }
    }

    /// Updates the learned transaction footprint EWMA (RFC 6298 §2.3, `α = 1/8`) and contracts
    /// excess local credit if the updated `4×` ceiling fell below cached `available`.
    pub fn record_txn_footprint(&mut self, bytes: u64) {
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
        let avail = match self.state {
            LeaseState::Active { available } => available,
            LeaseState::Idle => return,
        };
        self.state = LeaseState::Idle;
        if avail > 0 {
            self.slot.idle_available.fetch_add(avail, Ordering::AcqRel);
        }
        self.slot.active_flag.store(false, Ordering::Release);
    }

    /// Transitions a parked lease back to active, atomically claiming any un-reclaimed credit from
    /// `slot.idle_available` so reclaimed bytes can never be double-spent. Returns the local credit
    /// balance now held by this active lease.
    pub fn resume(&mut self) -> u64 {
        match self.state {
            LeaseState::Active { available } => available,
            LeaseState::Idle => {
                self.slot.active_flag.store(true, Ordering::Release);
                let kept = self.slot.idle_available.swap(0, Ordering::AcqRel);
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
            LeaseState::Idle => self.slot.idle_available(),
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
        self.slot.reclaim_epoch()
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
                self.contract_slow(give_back);
            }
        }
    }

    #[cold]
    fn contract_slow(&mut self, give_back: u64) {
        self.global_return_ops = self.global_return_ops.saturating_add(1);
        self.budget.return_global(give_back);
    }
}

impl Drop for CreditLease<'_> {
    fn drop(&mut self) {
        let local_avail = match self.state {
            LeaseState::Active { available } => available,
            LeaseState::Idle => 0,
        };
        self.state = LeaseState::Idle;
        self.slot.active_flag.store(true, Ordering::Release);
        let parked_avail = self.slot.idle_available.swap(0, Ordering::AcqRel);
        let total_return = local_avail.saturating_add(parked_avail);
        if total_return > 0 {
            self.budget.return_global(total_return);
        }
        self.slot.active_flag.store(false, Ordering::Release);
        self.slot.occupied.store(false, Ordering::Release);
    }
}
