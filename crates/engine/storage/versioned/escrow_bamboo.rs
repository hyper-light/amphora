//! Hot-row contention without row-lock stalls (`docs/CONCURRENCY_DESIGN.md`, Phase 2 Item 2.3).
//!
//! [`EscrowSlot`] partitions a hot numeric column's withdrawal/deposit headroom across
//! cache-line-isolated per-lane shards (`no-shared-writes`, `no-picked-constants`, O'Neil, "The
//! Escrow Transactional Method", ACM TODS 11(4), 1986). Steady-state reservations and aborts touch
//! only the calling thread's own 128-byte shard cache line; cross-shard borrowing and envelope
//! adjustments rebalance exact global headroom lazily without ever permitting a temporary bound or
//! domain violation.
//!
//! [`BambooCoordinator`] keeps the commit dependencies an early-retired write lock creates (Guo,
//! Wu, Yu & Tan, "Releasing Locks As Early As You Can", SIGMOD 2021): a dependent's commit reply
//! tracks a monotonic transitive `max_dep_ts` watermark settled in one flush wave via
//! [`BambooCoordinator::advance_durable_watermark`], and a predecessor's abort dooms every
//! transitive dependent at once.

use super::credit_lease::HierarchicalBudget;
use super::memory::Source;
use super::version::{contention_shard_count, thread_stripe_index, CachePadded};
use crate::error::{BudgetFull, LimboError};
use crate::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use amphora_engine_parser::ast::{Expr, Literal, Name, Operator, UnaryOperator};
use arc_swap::ArcSwapOption;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::mem::ManuallyDrop;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Instant;

/// Per-lane headroom, pending reservation, and history-slot quota held inside one isolated
/// 128-byte cache line (`no-shared-writes`, `no-picked-constants`).
#[derive(Debug, Default)]
struct ShardState {
    neg_quota: u128,
    pos_quota: u128,
    pending_neg: u128,
    pending_pos: u128,
    held: usize,
    cap_quota: usize,
}

#[repr(align(128))]
#[derive(Debug, Default)]
struct EscrowShard {
    state: parking_lot::Mutex<ShardState>,
}

/// Slow-path quota rebalance and exact-envelope state for one [`EscrowSlot`].
///
/// Global conservation invariants (exact under `rebalance` + all `shards[0..S]`):
/// - `env_min + central_neg_pool + sum(neg_quota) == committed - sum(pending_neg) == floor`
/// - `env_max - central_pos_pool - sum(pos_quota) == committed + sum(pending_pos) == ceil`
#[derive(Debug)]
struct RebalanceState {
    env_min: i64,
    env_max: i64,
    central_neg_pool: u128,
    central_pos_pool: u128,
}

/// Exact heap bytes of one claimed [`EscrowSlot`]'s per-core shard array, derived strictly from
/// hardware concurrency (`contention_shard_count() * size_of::<EscrowShard>()`).
pub(crate) fn escrow_shards_bytes() -> Result<u64, LimboError> {
    contention_shard_count()
        .checked_mul(size_of::<EscrowShard>())
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or(LimboError::IntegerOverflow)
}

/// Linearizable committed balance and newest commit timestamp paired with an even/odd seqlock
/// sequence counter on a single isolated 128-byte cache line (Boehm 2012, MSPC, Theorem 1).
///
/// Writers hold `EscrowSlot::history`, bump `seq` to odd, issue `fence(Release)`, update
/// `value`/`newest_ts`, and publish even `seq` with `Release`. Readers observing equal even
/// `seq` across `fence(Acquire)` with `start >= newest_ts` return `value` wait-free without
/// acquiring `history.lock()`.
#[derive(Debug)]
struct CommittedReadLine {
    seq: AtomicU64,
    value: AtomicI64,
    newest_ts: AtomicU64,
}

impl CommittedReadLine {
    const fn new(value: i64, newest_ts: u64) -> Self {
        Self {
            seq: AtomicU64::new(0),
            value: AtomicI64::new(value),
            newest_ts: AtomicU64::new(newest_ts),
        }
    }
}

/// RAII seqlock write guard (caller must hold `EscrowSlot::history`). Restores an even sequence
/// number even on error unwind so readers never observe a permanently odd seqlock.
struct CommitSeqGuard<'a> {
    seq: &'a AtomicU64,
    done: u64,
}

impl<'a> CommitSeqGuard<'a> {
    #[inline]
    fn begin(seq: &'a AtomicU64) -> Self {
        let s = seq.load(Ordering::Relaxed);
        seq.store(s.wrapping_add(1), Ordering::Relaxed);
        crate::sync::atomic::fence(Ordering::Release);
        Self {
            seq,
            done: s.wrapping_add(2),
        }
    }
}

impl Drop for CommitSeqGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        self.seq.store(self.done, Ordering::Release);
    }
}

/// One hot commutative column (a counter, balance or quota), with read-mostly envelope metadata
/// separated from its linearizable committed balance and per-lane 128-byte padded headroom shards.
///
/// Lock hierarchy (deadlock-free by construction): `rebalance -> history -> shards[0..S]`.
#[repr(align(128))]
#[derive(Debug)]
pub struct EscrowSlot {
    /// Domain limits and active fast-path envelope (`env_min <= floor <= committed <= ceil <=
    /// env_max`), kept on a read-mostly cache line so concurrent writers hold it in Shared state.
    least: AtomicI64,
    greatest: AtomicI64,
    env_min: AtomicI64,
    env_max: AtomicI64,
    retired: AtomicBool,
    shards: ArcSwapOption<Box<[EscrowShard]>>,
    /// Linearizable `(seq, committed, newest_commit_ts)` on its own isolated 128-byte cache line.
    committed_line: CachePadded<CommittedReadLine>,
    /// Slow-path quota rebalance and exact-bound coordinator on its own isolated 128-byte line.
    rebalance: CachePadded<parking_lot::Mutex<RebalanceState>>,
    /// Snapshot history and capacity accounting on its own isolated 128-byte line.
    history: CachePadded<parking_lot::Mutex<History>>,
}

/// The deltas committed after the oldest open snapshot, oldest first, as `(commit_ts, delta)`;
/// `floor`: the newest commit timestamp forgotten ([`EscrowSlot::forget_through`]), below which
/// no snapshot can be answered; `reserved_slots`: total reservations currently held across all
/// shards PLUS unconsumed per-shard `cap_quota` grants; `charged_cap`: the exact
/// `deltas.capacity()` charged to the store's budget; `retired`: the slot's row left the registry
/// with its tree's drop or quiesce ([`EscrowSlot::retire`]), so no reservation is taken or
/// committed on it again.
///
/// Invariants: `deltas.capacity() >= deltas.len() + reserved_slots` and
/// `charged_cap == deltas.capacity()`.
#[derive(Debug, Default)]
struct History {
    deltas: VecDeque<(u64, i64)>,
    floor: u64,
    reserved_slots: usize,
    charged_cap: usize,
    retired: bool,
}

/// The refusal of a reservation or commit on a slot whose tree was dropped: the transaction
/// changed a table a concurrent DDL removed.
fn retired_slot() -> LimboError {
    LimboError::SchemaConflict
}

/// Bytes occupied by `entries` `(commit_ts, delta)` history slots.
fn history_entry_bytes(entries: usize) -> Result<u64, LimboError> {
    entries
        .checked_mul(size_of::<(u64, i64)>())
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or(LimboError::IntegerOverflow)
}

/// Splits non-negative headroom `total` evenly across `shard_count` shards plus a central
/// remainder pool (`central + shard_count * per_shard == total`).
#[inline]
fn split_quota(total: u128, shard_count: usize) -> (u128, u128) {
    let denom = u128::try_from(shard_count.max(1)).unwrap_or(1);
    let per_shard = total.checked_div(denom).unwrap_or(0);
    let rem = total.checked_rem(denom).unwrap_or(0);
    (per_shard, rem)
}

/// Non-negative difference `hi - lo` in `u128` (`0` if `hi <= lo`).
#[inline]
fn headroom_u128(hi: i128, lo: i128) -> Result<u128, LimboError> {
    let diff = hi.checked_sub(lo).ok_or(LimboError::IntegerOverflow)?;
    if diff <= 0 {
        Ok(0)
    } else {
        u128::try_from(diff).map_err(|_| LimboError::IntegerOverflow)
    }
}

/// Allocates a fresh hardware-derived slice of 128-byte-isolated shards seeded with `initial`
/// inside `[least, greatest]`, returning `(shards, central_neg_pool, central_pos_pool)`.
fn make_seeded_shards(
    initial: i64,
    least: i64,
    greatest: i64,
) -> Result<(Box<[EscrowShard]>, u128, u128), LimboError> {
    let count = contention_shard_count().max(1);
    let neg_total = headroom_u128(i128::from(initial), i128::from(least))?;
    let pos_total = headroom_u128(i128::from(greatest), i128::from(initial))?;
    let (neg_per, neg_rem) = split_quota(neg_total, count);
    let (pos_per, pos_rem) = split_quota(pos_total, count);
    let shards: Box<[EscrowShard]> = (0..count)
        .map(|_| EscrowShard {
            state: parking_lot::Mutex::new(ShardState {
                neg_quota: neg_per,
                pos_quota: pos_per,
                pending_neg: 0,
                pending_pos: 0,
                held: 0,
                cap_quota: 0,
            }),
        })
        .collect();
    Ok((shards, neg_rem, pos_rem))
}

impl History {
    /// The newest commit timestamp the slot's value holds.
    fn newest(&self) -> u64 {
        self.deltas.back().map_or(self.floor, |&(last, _)| last)
    }

    /// CLRS §17.4.2 contraction, as the heads' shards contract: once the deltas kept and the room
    /// held for reservations fill a quarter of the buffer or less, it shrinks to twice them, and
    /// to nothing when none are left. Updates `charged_cap` and `history_bytes` to match the new
    /// capacity and returns the exact bytes to give back to the budget after dropping the lock.
    fn contract_and_refund(&mut self, history_bytes: &AtomicU64) -> Result<u64, LimboError> {
        let live = self.deltas.len().saturating_add(self.reserved_slots);
        if live == 0 {
            self.deltas = VecDeque::new();
        } else if live.saturating_mul(4) <= self.deltas.capacity() {
            self.deltas.shrink_to(live.saturating_mul(2));
        }
        self.reconcile_shrink(history_bytes)
    }

    /// Reconciles `charged_cap` and `history_bytes` after `deltas` contracted, returning freed
    /// bytes to refund to the budget once the history lock drops.
    fn reconcile_shrink(&mut self, history_bytes: &AtomicU64) -> Result<u64, LimboError> {
        let new_cap = self.deltas.capacity();
        if new_cap < self.charged_cap {
            let freed_bytes = history_entry_bytes(self.charged_cap.saturating_sub(new_cap))?;
            self.charged_cap = new_cap;
            history_bytes.fetch_sub(freed_bytes, Ordering::AcqRel);
            Ok(freed_bytes)
        } else {
            Ok(0)
        }
    }

    /// Grows `deltas` to at least `needed` entries using CLRS §17.4 geometric doubling with
    /// exact-fit fallback on tight budgets, charging exact capacity to `budget` before allocation.
    fn ensure_capacity(
        &mut self,
        needed: usize,
        budget: &HierarchicalBudget,
        history_bytes: &AtomicU64,
    ) -> Result<(), LimboError> {
        let old_cap = self.deltas.capacity();
        if needed <= old_cap {
            return Ok(());
        }
        let preferred_cap = needed.max(old_cap.saturating_mul(2));
        let preferred_delta = history_entry_bytes(
            preferred_cap
                .checked_sub(self.charged_cap)
                .ok_or(LimboError::IntegerOverflow)?,
        )?;
        let exact_delta = history_entry_bytes(
            needed
                .checked_sub(self.charged_cap)
                .ok_or(LimboError::IntegerOverflow)?,
        )?;
        let (target_cap, reserved_bytes) =
            match budget.take("escrow delta history", preferred_delta) {
                Ok(()) => (preferred_cap, preferred_delta),
                Err(LimboError::MemoryBudget(_)) if preferred_delta > exact_delta => {
                    budget.take("escrow delta history", exact_delta)?;
                    (needed, exact_delta)
                }
                Err(e) => return Err(e),
            };
        let additional = target_cap
            .checked_sub(self.deltas.len())
            .ok_or(LimboError::IntegerOverflow)?;
        if self.deltas.try_reserve_exact(additional).is_err() {
            budget.give(reserved_bytes);
            return Err(LimboError::OutOfMemory);
        }
        let actual_cap = self.deltas.capacity();
        let actual_total = history_entry_bytes(actual_cap)?;
        let prev_total = history_entry_bytes(self.charged_cap)?;
        let already_charged = prev_total
            .checked_add(reserved_bytes)
            .ok_or(LimboError::IntegerOverflow)?;
        if actual_total > already_charged {
            let extra = actual_total.saturating_sub(already_charged);
            if let Err(e) = budget.take("escrow delta history", extra) {
                if old_cap == 0 {
                    self.deltas = VecDeque::new();
                } else {
                    self.deltas.shrink_to(old_cap);
                }
                let after_cap = self.deltas.capacity();
                let after_total = history_entry_bytes(after_cap)?;
                if already_charged > after_total {
                    budget.give(already_charged.saturating_sub(after_total));
                }
                if after_total > prev_total {
                    history_bytes
                        .fetch_add(after_total.saturating_sub(prev_total), Ordering::AcqRel);
                } else if prev_total > after_total {
                    history_bytes
                        .fetch_sub(prev_total.saturating_sub(after_total), Ordering::AcqRel);
                }
                self.charged_cap = after_cap;
                return Err(e);
            }
            history_bytes.fetch_add(actual_total.saturating_sub(prev_total), Ordering::AcqRel);
        } else {
            let refund = already_charged.saturating_sub(actual_total);
            if refund > 0 {
                budget.give(refund);
            }
            if actual_total > prev_total {
                history_bytes.fetch_add(actual_total.saturating_sub(prev_total), Ordering::AcqRel);
            }
        }
        self.charged_cap = actual_cap;
        Ok(())
    }
}

/// The integers a column's type holds: an outcome outside them is an overflow (SQLSTATE
/// `22003`, PostgreSQL 19 §8.1.1 "Integer Types"), not a bound's refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntDomain {
    /// PostgreSQL `int4` / `integer`: `i32::MIN..=i32::MAX`.
    Int4,
    /// PostgreSQL `int8` / `bigint`, and SQLite's `INTEGER`: `i64::MIN..=i64::MAX`.
    Int8,
}

impl IntDomain {
    /// The least and greatest value the type holds.
    pub fn range(self) -> (i64, i64) {
        match self {
            Self::Int4 => (i64::from(i32::MIN), i64::from(i32::MAX)),
            Self::Int8 => (i64::MIN, i64::MAX),
        }
    }

    /// Maximum SQLite record body width in bytes for any value in this domain
    /// (<https://www.sqlite.org/fileformat2.html#record_format>).
    pub(crate) fn max_serial_width(self) -> usize {
        match self {
            Self::Int4 => 4,
            Self::Int8 => 8,
        }
    }
}

/// Validates a reservation's directional `WHERE` bounds and non-empty `[min, max]` interval.
fn validate_delta_bounds(d: EscrowDelta) -> Result<(Option<i64>, Option<i64>), LimboError> {
    let delta = d.delta;
    if (d.where_min.is_some() && delta >= 0) || (d.where_max.is_some() && delta <= 0) {
        return Err(LimboError::InvalidArgument(format!(
            "escrow delta {delta} has a WHERE bound against its direction"
        )));
    }
    let min = d.min_bound.into_iter().chain(d.where_min).max();
    let max = d.max_bound.into_iter().chain(d.where_max).min();
    if let (Some(lo), Some(hi)) = (min, max) {
        if lo > hi {
            return Err(LimboError::InvalidArgument(format!(
                "escrow bounds are empty: minimum {lo} is above maximum {hi}"
            )));
        }
    }
    Ok((min, max))
}

/// Evaluates exact global `lowest`/`highest` outcomes against `WHERE`, `IntDomain`, and `CHECK`
/// bounds in SQL evaluation precedence (`WHERE` before overflow before `CHECK`).
fn check_global_bounds(
    d: EscrowDelta,
    floor: i128,
    ceil: i128,
    least: i64,
    greatest: i64,
) -> Result<(i128, i128), LimboError> {
    let shift = i128::from(d.delta);
    let withdrawal = d.delta < 0;
    let lowest = floor
        .checked_add(shift)
        .ok_or(LimboError::IntegerOverflow)?;
    let highest = ceil.checked_add(shift).ok_or(LimboError::IntegerOverflow)?;
    if let Some(min) = d.where_min.filter(|&m| lowest < i128::from(m)) {
        return Err(LimboError::Constraint(format!(
            "escrow delta {} could leave {lowest}, below its minimum {min}",
            d.delta
        )));
    }
    if let Some(max) = d.where_max.filter(|&m| highest > i128::from(m)) {
        return Err(LimboError::Constraint(format!(
            "escrow delta {} could leave {highest}, above its maximum {max}",
            d.delta
        )));
    }
    if lowest < i128::from(least) || highest > i128::from(greatest) {
        return Err(LimboError::IntegerOverflow);
    }
    if let Some(min) = d.min_bound.filter(|&m| lowest < i128::from(m)) {
        return Err(LimboError::Constraint(format!(
            "escrow delta {} could leave {lowest}, below its minimum {min}",
            d.delta
        )));
    }
    if let Some(max) = d.max_bound.filter(|&m| highest > i128::from(m)) {
        return Err(LimboError::Constraint(format!(
            "escrow delta {} could leave {highest}, above its maximum {max}",
            d.delta
        )));
    }
    let _ = i64::try_from(if withdrawal { lowest } else { highest })
        .map_err(|_| LimboError::IntegerOverflow)?;
    Ok((lowest, highest))
}

impl EscrowSlot {
    pub fn new(committed: i64) -> Self {
        Self::holding(committed, IntDomain::Int8)
    }

    /// An unclaimed slot inside [`EscrowTable`] holding zero shard allocations until claimed.
    fn unclaimed() -> Self {
        let (least, greatest) = IntDomain::Int8.range();
        Self {
            least: AtomicI64::new(least),
            greatest: AtomicI64::new(greatest),
            env_min: AtomicI64::new(least),
            env_max: AtomicI64::new(greatest),
            retired: AtomicBool::new(false),
            shards: ArcSwapOption::empty(),
            committed_line: CachePadded(CommittedReadLine::new(0, 0)),
            rebalance: CachePadded(parking_lot::Mutex::new(RebalanceState {
                env_min: least,
                env_max: greatest,
                central_neg_pool: 0,
                central_pos_pool: 0,
            })),
            history: CachePadded(parking_lot::Mutex::new(History::default())),
        }
    }

    fn holding(committed: i64, domain: IntDomain) -> Self {
        let (least, greatest) = domain.range();
        let (shards, central_neg_pool, central_pos_pool) =
            make_seeded_shards(committed, least, greatest).unwrap_or_else(|_| {
                let fallback: Box<[EscrowShard]> = vec![EscrowShard::default()].into_boxed_slice();
                (fallback, 0, 0)
            });
        Self {
            least: AtomicI64::new(least),
            greatest: AtomicI64::new(greatest),
            env_min: AtomicI64::new(least),
            env_max: AtomicI64::new(greatest),
            retired: AtomicBool::new(false),
            shards: ArcSwapOption::from(Some(Arc::new(shards))),
            committed_line: CachePadded(CommittedReadLine::new(committed, 0)),
            rebalance: CachePadded(parking_lot::Mutex::new(RebalanceState {
                env_min: least,
                env_max: greatest,
                central_neg_pool,
                central_pos_pool,
            })),
            history: CachePadded(parking_lot::Mutex::new(History::default())),
        }
    }

    /// A slot for a row's stored value of a `domain` column. A stored SQL `NULL` takes none
    /// (`NULL + d` is `NULL`: the update runs as a read-modify-write); a column declared nullable
    /// whose stored value is an integer takes one like any other. A stored value outside `domain`
    /// is refused with [`LimboError::IntegerOverflow`].
    pub fn seeded(stored: Option<i64>, domain: IntDomain) -> Result<Option<Self>, LimboError> {
        let Some(committed) = stored else {
            return Ok(None);
        };
        let (least, greatest) = domain.range();
        if committed < least || committed > greatest {
            return Err(LimboError::IntegerOverflow);
        }
        Ok(Some(Self::holding(committed, domain)))
    }

    /// Number of cache-line-isolated per-lane shards currently allocated for this slot.
    pub fn shard_count(&self) -> usize {
        self.shards.load().as_ref().map_or(0, |s| s.len())
    }

    /// The value every committed delta has been applied to.
    #[inline]
    pub fn committed(&self) -> i64 {
        self.committed_line.value.load(Ordering::Acquire)
    }

    /// The lowest value any combination of pending commits and aborts can leave.
    pub fn floor(&self) -> i64 {
        let reb = self.rebalance.0.lock();
        let shards_guard = self.shards.load();
        let Some(shards) = shards_guard.as_ref() else {
            return self.committed();
        };
        let mut guards = Vec::with_capacity(shards.len());
        for shard in shards.iter() {
            guards.push(shard.state.lock());
        }
        let mut neg_sum = reb.central_neg_pool;
        for g in &guards {
            neg_sum = neg_sum.saturating_add(g.neg_quota);
        }
        let floor = i128::from(reb.env_min).saturating_add(i128::try_from(neg_sum).unwrap_or(0));
        i64::try_from(floor).unwrap_or_else(|_| self.committed())
    }

    /// The highest value any combination of pending commits and aborts can leave.
    pub fn ceil(&self) -> i64 {
        let reb = self.rebalance.0.lock();
        let shards_guard = self.shards.load();
        let Some(shards) = shards_guard.as_ref() else {
            return self.committed();
        };
        let mut guards = Vec::with_capacity(shards.len());
        for shard in shards.iter() {
            guards.push(shard.state.lock());
        }
        let mut pos_sum = reb.central_pos_pool;
        for g in &guards {
            pos_sum = pos_sum.saturating_add(g.pos_quota);
        }
        let ceil = i128::from(reb.env_max).saturating_sub(i128::try_from(pos_sum).unwrap_or(0));
        i64::try_from(ceil).unwrap_or_else(|_| self.committed())
    }

    /// Reserves `delta`, admitted only when every outcome in which it commits stays inside
    /// `[min_bound, max_bound]` and inside the slot's [`IntDomain`]: bounds tested once the new
    /// value is computed, as a column `CHECK` is.
    pub fn try_reserve(
        &self,
        delta: i64,
        min_bound: Option<i64>,
        max_bound: Option<i64>,
    ) -> Result<EscrowReservation<'_>, LimboError> {
        self.reserve(EscrowDelta {
            delta,
            min_bound,
            max_bound,
            where_min: None,
            where_max: None,
        })
    }

    /// Reserves a classified update's delta on the calling thread's isolated shard cache line when
    /// local quota and the active envelope satisfy all bounds, rebalancing across shards lazily
    /// only when local quota is exhausted or bounds tighten.
    pub fn reserve(&self, d: EscrowDelta) -> Result<EscrowReservation<'_>, LimboError> {
        let (min, max) = validate_delta_bounds(d)?;
        let shards_guard = self.shards.load();
        let shards = shards_guard.as_ref().ok_or_else(retired_slot)?;
        let idx = thread_stripe_index(shards.len());
        let delta = d.delta;
        let need = u128::from(delta.unsigned_abs());

        // Fast core-local path: touches only `shards[idx]`'s 128-byte cache line.
        if let Some(shard) = shards.get(idx) {
            let mut s = shard.state.lock();
            let least = self.least.load(Ordering::Acquire);
            let greatest = self.greatest.load(Ordering::Acquire);
            let env_min = self.env_min.load(Ordering::Acquire);
            let env_max = self.env_max.load(Ordering::Acquire);
            let min_ok = min.is_none_or(|m| m <= env_min) && least <= env_min;
            let max_ok = max.is_none_or(|m| m >= env_max) && greatest >= env_max;
            if min_ok && max_ok {
                if delta < 0 && s.neg_quota >= need {
                    s.neg_quota = s.neg_quota.saturating_sub(need);
                    s.pending_neg = s
                        .pending_neg
                        .checked_add(need)
                        .ok_or(LimboError::IntegerOverflow)?;
                    return Ok(EscrowReservation {
                        slot: self,
                        delta,
                        shard: u32::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?,
                    });
                }
                if delta > 0 && s.pos_quota >= need {
                    s.pos_quota = s.pos_quota.saturating_sub(need);
                    s.pending_pos = s
                        .pending_pos
                        .checked_add(need)
                        .ok_or(LimboError::IntegerOverflow)?;
                    return Ok(EscrowReservation {
                        slot: self,
                        delta,
                        shard: u32::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?,
                    });
                }
                if delta == 0 {
                    return Ok(EscrowReservation {
                        slot: self,
                        delta: 0,
                        shard: u32::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?,
                    });
                }
            }
        }

        self.reserve_slow(d, min, max, idx)
    }

    #[cold]
    fn reserve_slow(
        &self,
        d: EscrowDelta,
        min: Option<i64>,
        max: Option<i64>,
        idx: usize,
    ) -> Result<EscrowReservation<'_>, LimboError> {
        let mut reb = self.rebalance.0.lock();
        let shards_guard = self.shards.load();
        let shards = shards_guard.as_ref().ok_or_else(retired_slot)?;
        let mut guards = Vec::with_capacity(shards.len());
        for shard in shards.iter() {
            guards.push(shard.state.lock());
        }
        let target_idx = if idx < guards.len() { idx } else { 0 };
        let least = self.least.load(Ordering::Acquire);
        let greatest = self.greatest.load(Ordering::Acquire);
        let committed = i128::from(self.committed());
        let (mut total_pending_neg, mut total_pending_pos) = (0u128, 0u128);
        for g in &guards {
            total_pending_neg = total_pending_neg
                .checked_add(g.pending_neg)
                .ok_or(LimboError::IntegerOverflow)?;
            total_pending_pos = total_pending_pos
                .checked_add(g.pending_pos)
                .ok_or(LimboError::IntegerOverflow)?;
        }
        let floor_before = committed
            .checked_sub(
                i128::try_from(total_pending_neg).map_err(|_| LimboError::IntegerOverflow)?,
            )
            .ok_or(LimboError::IntegerOverflow)?;
        let ceil_before = committed
            .checked_add(
                i128::try_from(total_pending_pos).map_err(|_| LimboError::IntegerOverflow)?,
            )
            .ok_or(LimboError::IntegerOverflow)?;
        let _ = check_global_bounds(d, floor_before, ceil_before, least, greatest)?;

        let delta = d.delta;
        let need = u128::from(delta.unsigned_abs());
        let (floor_after, ceil_after) = if delta < 0 {
            let target = guards.get_mut(target_idx).ok_or_else(retired_slot)?;
            target.pending_neg = target
                .pending_neg
                .checked_add(need)
                .ok_or(LimboError::IntegerOverflow)?;
            (
                floor_before
                    .checked_add(i128::from(delta))
                    .ok_or(LimboError::IntegerOverflow)?,
                ceil_before,
            )
        } else if delta > 0 {
            let target = guards.get_mut(target_idx).ok_or_else(retired_slot)?;
            target.pending_pos = target
                .pending_pos
                .checked_add(need)
                .ok_or(LimboError::IntegerOverflow)?;
            (
                floor_before,
                ceil_before
                    .checked_add(i128::from(delta))
                    .ok_or(LimboError::IntegerOverflow)?,
            )
        } else {
            (floor_before, ceil_before)
        };

        self.rebalance_quotas_locked(
            &mut reb,
            &mut guards,
            (least, greatest),
            (min, max),
            (floor_after, ceil_after),
        )?;
        Ok(EscrowReservation {
            slot: self,
            delta,
            shard: u32::try_from(target_idx).map_err(|_| LimboError::IntegerOverflow)?,
        })
    }

    /// Re-derives `[env_min, env_max]` for the new global `(floor_after, ceil_after)` and
    /// redistributes remaining headroom evenly across all shards and the central remainder pools.
    fn rebalance_quotas_locked(
        &self,
        reb: &mut RebalanceState,
        guards: &mut [parking_lot::MutexGuard<'_, ShardState>],
        (least, greatest): (i64, i64),
        (min, max): (Option<i64>, Option<i64>),
        (floor_after, ceil_after): (i128, i128),
    ) -> Result<(), LimboError> {
        let desired_min = min.map_or(least, |m| m.max(least));
        let new_env_min = if i128::from(desired_min) <= floor_after {
            desired_min
        } else {
            least
        };
        let desired_max = max.map_or(greatest, |m| m.min(greatest));
        let new_env_max = if i128::from(desired_max) >= ceil_after {
            desired_max
        } else {
            greatest
        };
        let neg_total = headroom_u128(floor_after, i128::from(new_env_min))?;
        let pos_total = headroom_u128(i128::from(new_env_max), ceil_after)?;
        let (neg_per, neg_rem) = split_quota(neg_total, guards.len());
        let (pos_per, pos_rem) = split_quota(pos_total, guards.len());
        for g in guards.iter_mut() {
            g.neg_quota = neg_per;
            g.pos_quota = pos_per;
        }
        reb.env_min = new_env_min;
        reb.env_max = new_env_max;
        reb.central_neg_pool = neg_rem;
        reb.central_pos_pool = pos_rem;
        self.env_min.store(new_env_min, Ordering::Release);
        self.env_max.store(new_env_max, Ordering::Release);
        Ok(())
    }

    /// Folds a committed reservation in on `shard`: updates `committed`, clears `pending_*` on
    /// `shard`, and replenishes the opposite headroom quota on `shard` so alternating `+`/`-`
    /// traffic (e.g. `tpcb`) stays 100% cache-local. Caller holds `shard`'s lock (or `history`
    /// then `shard`).
    fn settle_commit_on_shard(
        &self,
        delta: i64,
        shard_state: &mut ShardState,
        release_held: bool,
    ) -> Result<i64, LimboError> {
        let next_held = if release_held {
            Some(shard_state.held.checked_sub(1).ok_or_else(|| {
                LimboError::InternalError("escrow commit of a reservation not held".into())
            })?)
        } else {
            None
        };
        let need = u128::from(delta.unsigned_abs());
        let next_quota = if delta < 0 {
            let pending_neg = shard_state.pending_neg.checked_sub(need).ok_or_else(|| {
                LimboError::InternalError("escrow negative pending underflow on commit".into())
            })?;
            let pos_quota = shard_state
                .pos_quota
                .checked_add(need)
                .ok_or(LimboError::IntegerOverflow)?;
            Some((true, pending_neg, pos_quota))
        } else if delta > 0 {
            let pending_pos = shard_state.pending_pos.checked_sub(need).ok_or_else(|| {
                LimboError::InternalError("escrow positive pending underflow on commit".into())
            })?;
            let neg_quota = shard_state
                .neg_quota
                .checked_add(need)
                .ok_or(LimboError::IntegerOverflow)?;
            Some((false, pending_pos, neg_quota))
        } else {
            None
        };
        let after = add_to(&self.committed_line.value, delta)?;
        if let Some(held) = next_held {
            shard_state.held = held;
        }
        if let Some((is_neg, pending, quota)) = next_quota {
            if is_neg {
                shard_state.pending_neg = pending;
                shard_state.pos_quota = quota;
            } else {
                shard_state.pending_pos = pending;
                shard_state.neg_quota = quota;
            }
        }
        Ok(after)
    }

    /// Reserves `d` and holds it for a transaction, keeping room for its commit's history entry
    /// with exact capacity pre-charging to `budget`. In steady state, touches only the calling
    /// thread's own 128-byte shard cache line with zero `history.lock()` acquisition.
    /// Returns `(delta, shard, prev_cap)` (`prev_cap == usize::MAX` when no history growth ran).
    pub(crate) fn reserve_held(
        &self,
        d: EscrowDelta,
        budget: &HierarchicalBudget,
        history_bytes: &AtomicU64,
    ) -> Result<(i64, u32, usize), LimboError> {
        let (min, max) = validate_delta_bounds(d)?;
        if self.retired.load(Ordering::Acquire) {
            return Err(retired_slot());
        }
        let shards_guard = self.shards.load();
        let shards = shards_guard.as_ref().ok_or_else(retired_slot)?;
        let idx = thread_stripe_index(shards.len());
        let delta = d.delta;
        let need = u128::from(delta.unsigned_abs());

        // Fast core-local path: single local shard lock, zero `history.lock()`, zero shared writes.
        if let Some(shard) = shards.get(idx) {
            let mut s = shard.state.lock();
            if self.retired.load(Ordering::Acquire) {
                return Err(retired_slot());
            }
            if s.cap_quota >= 1 {
                let least = self.least.load(Ordering::Acquire);
                let greatest = self.greatest.load(Ordering::Acquire);
                let env_min = self.env_min.load(Ordering::Acquire);
                let env_max = self.env_max.load(Ordering::Acquire);
                let min_ok = min.is_none_or(|m| m <= env_min) && least <= env_min;
                let max_ok = max.is_none_or(|m| m >= env_max) && greatest >= env_max;
                if min_ok && max_ok {
                    let quota_ok = if delta < 0 {
                        s.neg_quota >= need
                    } else if delta > 0 {
                        s.pos_quota >= need
                    } else {
                        true
                    };
                    if quota_ok {
                        let new_held = s.held.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                        if delta < 0 {
                            s.neg_quota = s.neg_quota.saturating_sub(need);
                            s.pending_neg = s
                                .pending_neg
                                .checked_add(need)
                                .ok_or(LimboError::IntegerOverflow)?;
                        } else if delta > 0 {
                            s.pos_quota = s.pos_quota.saturating_sub(need);
                            s.pending_pos = s
                                .pending_pos
                                .checked_add(need)
                                .ok_or(LimboError::IntegerOverflow)?;
                        }
                        s.cap_quota = s.cap_quota.saturating_sub(1);
                        s.held = new_held;
                        let shard_u32 =
                            u32::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
                        return Ok((delta, shard_u32, usize::MAX));
                    }
                }
            }
        }

        // Slow path: rebalance headroom and/or refill or grow history capacity under strict order
        // `rebalance -> history -> shards[0..S]`.
        let mut reb = self.rebalance.0.lock();
        let mut history = self.history.0.lock();
        if history.retired {
            return Err(retired_slot());
        }
        let shards_guard = self.shards.load();
        let shards = shards_guard.as_ref().ok_or_else(retired_slot)?;
        let mut guards = Vec::with_capacity(shards.len());
        for shard in shards.iter() {
            guards.push(shard.state.lock());
        }
        let target_idx = if idx < guards.len() { idx } else { 0 };
        let least = self.least.load(Ordering::Acquire);
        let greatest = self.greatest.load(Ordering::Acquire);
        let committed = i128::from(self.committed());
        let (mut total_pending_neg, mut total_pending_pos, mut total_held) = (0u128, 0u128, 0usize);
        for g in &guards {
            total_pending_neg = total_pending_neg
                .checked_add(g.pending_neg)
                .ok_or(LimboError::IntegerOverflow)?;
            total_pending_pos = total_pending_pos
                .checked_add(g.pending_pos)
                .ok_or(LimboError::IntegerOverflow)?;
            total_held = total_held
                .checked_add(g.held)
                .ok_or(LimboError::IntegerOverflow)?;
        }
        let floor_before = committed
            .checked_sub(
                i128::try_from(total_pending_neg).map_err(|_| LimboError::IntegerOverflow)?,
            )
            .ok_or(LimboError::IntegerOverflow)?;
        let ceil_before = committed
            .checked_add(
                i128::try_from(total_pending_pos).map_err(|_| LimboError::IntegerOverflow)?,
            )
            .ok_or(LimboError::IntegerOverflow)?;
        let _ = check_global_bounds(d, floor_before, ceil_before, least, greatest)?;

        let new_total_held = total_held
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        let needed = history
            .deltas
            .len()
            .checked_add(new_total_held)
            .ok_or(LimboError::IntegerOverflow)?;
        let old_cap = history.deltas.capacity();
        history.ensure_capacity(needed, budget, history_bytes)?;

        // Reclaim all unconsumed shard capacity quotas and re-distribute available slack evenly
        // across shards so subsequent calls stay on the core-local fast path.
        for g in guards.iter_mut() {
            g.cap_quota = 0;
        }
        let free_slots = history
            .deltas
            .capacity()
            .saturating_sub(history.deltas.len())
            .saturating_sub(new_total_held);
        let shard_count = guards.len().max(1);
        let per_shard_cap = free_slots.checked_div(shard_count).unwrap_or(0);
        let rem_cap = free_slots.checked_rem(shard_count).unwrap_or(0);
        let mut granted_cap = 0usize;
        for (i, g) in guards.iter_mut().enumerate() {
            let give = if i == target_idx {
                per_shard_cap.saturating_add(rem_cap)
            } else {
                per_shard_cap
            };
            g.cap_quota = give;
            granted_cap = granted_cap.saturating_add(give);
        }
        history.reserved_slots = new_total_held
            .checked_add(granted_cap)
            .ok_or(LimboError::IntegerOverflow)?;

        let (floor_after, ceil_after) = {
            let target = guards.get_mut(target_idx).ok_or_else(retired_slot)?;
            target.held = target
                .held
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
            if delta < 0 {
                target.pending_neg = target
                    .pending_neg
                    .checked_add(need)
                    .ok_or(LimboError::IntegerOverflow)?;
                (
                    floor_before
                        .checked_add(i128::from(delta))
                        .ok_or(LimboError::IntegerOverflow)?,
                    ceil_before,
                )
            } else if delta > 0 {
                target.pending_pos = target
                    .pending_pos
                    .checked_add(need)
                    .ok_or(LimboError::IntegerOverflow)?;
                (
                    floor_before,
                    ceil_before
                        .checked_add(i128::from(delta))
                        .ok_or(LimboError::IntegerOverflow)?,
                )
            } else {
                (floor_before, ceil_before)
            }
        };

        self.rebalance_quotas_locked(
            &mut reb,
            &mut guards,
            (least, greatest),
            (min, max),
            (floor_after, ceil_after),
        )?;
        let shard_u32 = u32::try_from(target_idx).map_err(|_| LimboError::IntegerOverflow)?;
        Ok((delta, shard_u32, old_cap))
    }

    /// Commits a held reservation's `delta` ([`EscrowSlot::reserve_held`]) at commit timestamp
    /// `ts`, kept for the snapshots older than `ts` until [`EscrowSlot::forget_through`] passes
    /// it, in the room its reservation kept.
    pub(crate) fn commit_held(&self, delta: i64, shard: u32, ts: u64) -> Result<i64, LimboError> {
        let mut history = self.history.0.lock();
        let newest = history.newest();
        if ts < newest {
            return Err(LimboError::InternalError(format!(
                "escrow commit at {ts} is before the last, at {newest}"
            )));
        }
        let next_reserved = history.reserved_slots.checked_sub(1).ok_or_else(|| {
            LimboError::InternalError("escrow commit of a reservation not held".into())
        })?;
        let shards_guard = self.shards.load();
        let shards = shards_guard.as_ref().ok_or_else(retired_slot)?;
        let shard_idx = usize::try_from(shard).map_err(|_| LimboError::IntegerOverflow)?;
        let target = shards.get(shard_idx).ok_or_else(|| {
            LimboError::InternalError(format!("escrow commit shard {shard} out of range"))
        })?;
        let mut s = target.state.lock();
        let _seq = CommitSeqGuard::begin(&self.committed_line.seq);
        let after = self.settle_commit_on_shard(delta, &mut s, true)?;
        history.reserved_slots = next_reserved;
        history.deltas.push_back((ts, delta));
        self.committed_line.newest_ts.store(ts, Ordering::Relaxed);
        drop(_seq);
        drop(s);
        Ok(after)
    }

    /// Whether `count` reservations held on the slot can commit at a timestamp after `last`.
    pub(crate) fn check_commit_held(
        &self,
        shard_counts: &[(u32, usize)],
        total_count: usize,
        last: u64,
    ) -> Result<(), LimboError> {
        let history = self.history.0.lock();
        if history.retired {
            return Err(retired_slot());
        }
        let newest = history.newest();
        if newest > last {
            return Err(LimboError::InternalError(format!(
                "escrow commit after {last} is before the last, at {newest}"
            )));
        }
        if history.reserved_slots < total_count {
            return Err(LimboError::InternalError(format!(
                "escrow commit of {total_count} reservations where {} are reserved",
                history.reserved_slots
            )));
        }
        let shards_guard = self.shards.load();
        let shards = shards_guard.as_ref().ok_or_else(retired_slot)?;
        for &(shard, count) in shard_counts {
            let shard_idx = usize::try_from(shard).map_err(|_| LimboError::IntegerOverflow)?;
            let target = shards.get(shard_idx).ok_or_else(|| {
                LimboError::InternalError(format!("escrow check shard {shard} out of range"))
            })?;
            let held = target.state.lock().held;
            if held < count {
                return Err(LimboError::InternalError(format!(
                    "escrow commit of {count} reservations on shard {shard} where {held} are held"
                )));
            }
        }
        Ok(())
    }

    /// The newest commit timestamp the slot's value holds (wait-free `Acquire` load): its last
    /// delta's, or, with none kept, the newest forgotten or the one it was registered at.
    #[inline]
    pub(crate) fn newest_commit(&self) -> u64 {
        self.committed_line.newest_ts.load(Ordering::Acquire)
    }

    /// Whether any transaction holds a reservation on the slot ([`EscrowSlot::reserve_held`]).
    pub(crate) fn holds_reservations(&self) -> bool {
        let shards_guard = self.shards.load();
        let Some(shards) = shards_guard.as_ref() else {
            return false;
        };
        shards.iter().any(|shard| shard.state.lock().held > 0)
    }

    /// Retires the slot as its tree's drop or quiesce takes its row out of the active registry.
    pub(crate) fn retire(&self) {
        let mut history = self.history.0.lock();
        history.retired = true;
        self.retired.store(true, Ordering::Release);
    }

    /// Drops the per-core shard array of a permanently retired slot with zero held reservations,
    /// returning the exact shard-array heap bytes freed (`0` if already released or still held).
    pub(crate) fn release_shards(&self) -> u64 {
        let _reb = self.rebalance.0.lock();
        let history = self.history.0.lock();
        if !history.retired {
            return 0;
        }
        {
            let shards_guard = self.shards.load();
            if let Some(shards) = shards_guard.as_ref() {
                if shards.iter().any(|shard| shard.state.lock().held > 0) {
                    return 0;
                }
            } else {
                return 0;
            }
        }
        match self.shards.swap(None) {
            Some(shards) => shards
                .len()
                .checked_mul(size_of::<EscrowShard>())
                .and_then(|bytes| u64::try_from(bytes).ok())
                .unwrap_or(0),
            None => 0,
        }
    }

    /// The [`IntDomain`] this slot was registered with.
    pub(crate) fn domain(&self) -> IntDomain {
        if self.least.load(Ordering::Acquire) == i64::from(i32::MIN)
            && self.greatest.load(Ordering::Acquire) == i64::from(i32::MAX)
        {
            IntDomain::Int4
        } else {
            IntDomain::Int8
        }
    }

    /// `value` as the slot's column holds it: refused with [`LimboError::IntegerOverflow`] outside
    /// its [`IntDomain`].
    pub(crate) fn in_domain(&self, value: i128) -> Result<i64, LimboError> {
        let least = i128::from(self.least.load(Ordering::Acquire));
        let greatest = i128::from(self.greatest.load(Ordering::Acquire));
        if value < least || value > greatest {
            return Err(LimboError::IntegerOverflow);
        }
        i64::try_from(value).map_err(|_| LimboError::IntegerOverflow)
    }

    /// Gives a held reservation's headroom back ([`EscrowSlot::reserve_held`]) on its owning
    /// shard cache line with zero `history.lock()` acquisition in steady state; collection
    /// ([`EscrowSlot::forget_through`]) reclaims idle capacity quotas and contracts `deltas`.
    pub(crate) fn abort_held(&self, delta: i64, shard: u32) -> Result<(), LimboError> {
        let shards_guard = self.shards.load();
        let shards = shards_guard.as_ref().ok_or_else(retired_slot)?;
        let shard_idx = usize::try_from(shard).map_err(|_| LimboError::IntegerOverflow)?;
        let target = shards.get(shard_idx).ok_or_else(|| {
            LimboError::InternalError(format!("escrow abort shard {shard} out of range"))
        })?;
        let mut s = target.state.lock();
        s.held = s.held.checked_sub(1).ok_or_else(|| {
            LimboError::InternalError("escrow abort of a reservation not held".into())
        })?;
        s.cap_quota = s.cap_quota.saturating_add(1);
        self.settle_abort_on_shard(delta, &mut s)
    }

    /// Undoes a just-taken [`EscrowSlot::reserve_held`] when the transaction could not record the
    /// reservation (e.g., redo or escrow buffer budget refusal), shrinking any growth above
    /// `max(live, prev_cap)` and refunding freed capacity to `budget`.
    pub(crate) fn rollback_reserve_held(
        &self,
        delta: i64,
        shard: u32,
        prev_cap: usize,
        budget: &HierarchicalBudget,
        history_bytes: &AtomicU64,
    ) -> Result<(), LimboError> {
        let freed_bytes = {
            let _reb = self.rebalance.0.lock();
            let mut history = self.history.0.lock();
            let shards_guard = self.shards.load();
            let shards = shards_guard.as_ref().ok_or_else(retired_slot)?;
            let mut guards = Vec::with_capacity(shards.len());
            for sh in shards.iter() {
                guards.push(sh.state.lock());
            }
            let shard_idx = usize::try_from(shard).map_err(|_| LimboError::IntegerOverflow)?;
            {
                let target = guards.get_mut(shard_idx).ok_or_else(|| {
                    LimboError::InternalError(format!("escrow rollback shard {shard} out of range"))
                })?;
                target.held = target.held.checked_sub(1).ok_or_else(|| {
                    LimboError::InternalError("escrow rollback of a reservation not held".into())
                })?;
                self.settle_abort_on_shard(delta, target)?;
            }
            let mut total_held = 0usize;
            for g in guards.iter_mut() {
                g.cap_quota = 0;
                total_held = total_held.saturating_add(g.held);
            }
            history.reserved_slots = total_held;
            if prev_cap != usize::MAX {
                let live = history.deltas.len().saturating_add(total_held);
                let target_cap = live.max(prev_cap);
                if target_cap == 0 {
                    history.deltas = VecDeque::new();
                } else if target_cap < history.deltas.capacity() {
                    history.deltas.shrink_to(target_cap);
                }
            }
            history.reconcile_shrink(history_bytes)?
        };
        if freed_bytes > 0 {
            budget.give(freed_bytes);
        }
        Ok(())
    }

    /// The committed value a snapshot taken at `start` sees: every delta committed at or before
    /// `start` and none after. A `start` older than the deltas forgotten is refused with
    /// [`LimboError::InvalidArgument`]: its value is no longer known.
    ///
    /// Takes a wait-free seqlock fast path with zero `history.lock()` when `start >= newest_ts`
    /// (every steady-state read at or past the latest commit), falling back to `history.lock()`
    /// for historical snapshots or concurrent commit overlap.
    #[inline]
    pub fn value_at(&self, start: u64) -> Result<i64, LimboError> {
        let seq1 = self.committed_line.seq.load(Ordering::Acquire);
        if (seq1 & 1) == 0 {
            let newest = self.committed_line.newest_ts.load(Ordering::Relaxed);
            let value = self.committed_line.value.load(Ordering::Relaxed);
            crate::sync::atomic::fence(Ordering::Acquire);
            let seq2 = self.committed_line.seq.load(Ordering::Relaxed);
            if seq1 == seq2 && start >= newest {
                return Ok(value);
            }
        }
        self.value_at_slow(start)
    }

    #[cold]
    #[inline(never)]
    fn value_at_slow(&self, start: u64) -> Result<i64, LimboError> {
        let history = self.history.0.lock();
        if start < history.floor {
            return Err(LimboError::InvalidArgument(format!(
                "escrow snapshot at {start} is older than its kept history, from {}",
                history.floor
            )));
        }
        let mut value = self.committed();
        for &(ts, delta) in history.deltas.iter().rev() {
            if ts <= start {
                break;
            }
            value = value
                .checked_sub(delta)
                .ok_or(LimboError::IntegerOverflow)?;
        }
        Ok(value)
    }

    /// Forgets the deltas committed at or before `floor`, the oldest snapshot still open, which
    /// no snapshot reads behind, reclaiming idle per-shard capacity quotas, contracting the
    /// history buffer and refunding freed capacity to `budget`. Returns how many deltas it forgot.
    pub(crate) fn forget_through(
        &self,
        floor: u64,
        budget: &HierarchicalBudget,
        history_bytes: &AtomicU64,
    ) -> Result<usize, LimboError> {
        let (forgot, freed_bytes) = {
            let _reb = self.rebalance.0.lock();
            let mut history = self.history.0.lock();
            let shards_guard = self.shards.load();
            let mut total_held = 0usize;
            if let Some(shards) = shards_guard.as_ref() {
                for shard in shards.iter() {
                    let mut s = shard.state.lock();
                    s.cap_quota = 0;
                    total_held = total_held.saturating_add(s.held);
                }
            }
            history.reserved_slots = total_held;
            let mut forgot = 0usize;
            while let Some(&(ts, _)) = history.deltas.front() {
                if ts > floor {
                    break;
                }
                history.deltas.pop_front();
                forgot = forgot.saturating_add(1);
            }
            let _seq = CommitSeqGuard::begin(&self.committed_line.seq);
            history.floor = history.floor.max(floor);
            let newest = history.newest();
            let cur_newest = self.committed_line.newest_ts.load(Ordering::Relaxed);
            if newest > cur_newest {
                self.committed_line
                    .newest_ts
                    .store(newest, Ordering::Relaxed);
            }
            drop(_seq);
            let freed_bytes = history.contract_and_refund(history_bytes)?;
            (forgot, freed_bytes)
        };
        if freed_bytes > 0 {
            budget.give(freed_bytes);
        }
        Ok(forgot)
    }

    /// The committed deltas still kept for open snapshots.
    pub fn kept_deltas(&self) -> usize {
        self.history.0.lock().deltas.len()
    }

    /// The `(commit_ts, delta)` entries the slot's history buffer has room for: its kept deltas,
    /// the room held for its reservations' commits, and the slack contraction leaves.
    pub fn history_capacity(&self) -> usize {
        self.history.0.lock().deltas.capacity()
    }

    /// Gives an aborted reservation's headroom back to `shard_state`.
    fn settle_abort_on_shard(
        &self,
        delta: i64,
        shard_state: &mut ShardState,
    ) -> Result<(), LimboError> {
        let need = u128::from(delta.unsigned_abs());
        if delta < 0 {
            shard_state.pending_neg =
                shard_state.pending_neg.checked_sub(need).ok_or_else(|| {
                    LimboError::InternalError("escrow negative pending underflow on abort".into())
                })?;
            shard_state.neg_quota = shard_state
                .neg_quota
                .checked_add(need)
                .ok_or(LimboError::IntegerOverflow)?;
        } else if delta > 0 {
            shard_state.pending_pos =
                shard_state.pending_pos.checked_sub(need).ok_or_else(|| {
                    LimboError::InternalError("escrow positive pending underflow on abort".into())
                })?;
            shard_state.pos_quota = shard_state
                .pos_quota
                .checked_add(need)
                .ok_or(LimboError::IntegerOverflow)?;
        }
        Ok(())
    }

    /// Gives a standalone [`EscrowReservation`]'s headroom back on its owning shard cache line.
    fn settle_abort(&self, delta: i64, shard: u32) -> Result<(), LimboError> {
        let shards_guard = self.shards.load();
        let shards = shards_guard.as_ref().ok_or_else(retired_slot)?;
        let shard_idx = usize::try_from(shard).map_err(|_| LimboError::IntegerOverflow)?;
        let target = shards.get(shard_idx).ok_or_else(|| {
            LimboError::InternalError(format!("escrow abort shard {shard} out of range"))
        })?;
        let mut s = target.state.lock();
        self.settle_abort_on_shard(delta, &mut s)
    }
}

/// Adds `delta` to `cell`, refusing an outcome outside `i64`; returns the new value.
fn add_to(cell: &AtomicI64, delta: i64) -> Result<i64, LimboError> {
    let mut current = cell.load(Ordering::Acquire);
    loop {
        let next = current
            .checked_add(delta)
            .ok_or(LimboError::IntegerOverflow)?;
        match cell.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Ok(next),
            Err(actual) => current = actual,
        }
    }
}

/// A delta held against one [`EscrowSlot`] until it commits or aborts. Dropping it aborts it,
/// so headroom is never held by a reservation nobody can settle.
#[must_use = "dropping a reservation aborts it"]
#[derive(Debug)]
pub struct EscrowReservation<'s> {
    slot: &'s EscrowSlot,
    delta: i64,
    shard: u32,
}

impl EscrowReservation<'_> {
    pub fn delta(&self) -> i64 {
        self.delta
    }

    /// Applies the delta to the committed value and returns the value it leaves.
    pub fn commit(self) -> Result<i64, LimboError> {
        let settled = ManuallyDrop::new(self);
        let shards_guard = settled.slot.shards.load();
        let shards = shards_guard.as_ref().ok_or_else(retired_slot)?;
        let shard_idx = usize::try_from(settled.shard).map_err(|_| LimboError::IntegerOverflow)?;
        let target = shards.get(shard_idx).ok_or_else(|| {
            LimboError::InternalError(format!(
                "escrow commit shard {} out of range",
                settled.shard
            ))
        })?;
        let mut s = target.state.lock();
        settled
            .slot
            .settle_commit_on_shard(settled.delta, &mut s, false)
    }

    /// Releases the delta's headroom at once, for the next reservation to use.
    pub fn abort(self) -> Result<(), LimboError> {
        let settled = ManuallyDrop::new(self);
        settled.slot.settle_abort(settled.delta, settled.shard)
    }
}

impl Drop for EscrowReservation<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.slot.settle_abort(self.delta, self.shard) {
            tracing::error!(
                target: "amphora.escrow",
                event = "escrow.abort_on_drop_failed",
                delta = self.delta,
                %error,
                "a dropped escrow reservation could not give its headroom back"
            );
        }
    }
}

/// Names one slot of an [`EscrowTable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EscrowSlotId(u32);

/// A fixed number of [`EscrowSlot`]s, sized by its owner (who charges `capacity` slots to its
/// memory budget); a claim past the last slot is refused.
#[derive(Debug)]
pub struct EscrowTable {
    slots: Box<[EscrowSlot]>,
    /// The slots before it are claimed and set: raised only once the next slot is.
    claimed: AtomicUsize,
    /// Held by a claim while it sets its slot, so `claimed` never counts a slot not yet set.
    /// Claims are registrations, off every commit's path.
    claiming: parking_lot::Mutex<()>,
}

impl EscrowTable {
    pub fn new(capacity: usize) -> Self {
        Self {
            slots: (0..capacity).map(|_| EscrowSlot::unclaimed()).collect(),
            claimed: AtomicUsize::new(0),
            claiming: parking_lot::Mutex::new(()),
        }
    }

    /// Claims the next free slot holding `initial` of a `domain` column, for a table kept apart
    /// from any store's clock: every snapshot reads it. Refuses with
    /// [`LimboError::IntegerOverflow`] an `initial` outside `domain`, claiming nothing, and with
    /// [`LimboError::MemoryBudget`] when every slot is claimed.
    pub fn claim(&self, initial: i64, domain: IntDomain) -> Result<EscrowSlotId, LimboError> {
        self.claim_seeded(initial, domain, 0)
    }

    /// [`EscrowTable::claim`] of a value committed at `committed_at` on its store's clock: a
    /// snapshot older than that is refused by [`EscrowSlot::value_at`], which cannot know the
    /// value it read.
    pub(crate) fn claim_seeded(
        &self,
        initial: i64,
        domain: IntDomain,
        committed_at: u64,
    ) -> Result<EscrowSlotId, LimboError> {
        let (least, greatest) = domain.range();
        if initial < least || initial > greatest {
            return Err(LimboError::IntegerOverflow);
        }
        let _claiming = self.claiming.lock();
        let limit = self.slots.len();
        let index = self.claimed.load(Ordering::Acquire);
        let id_u32 = u32::try_from(index).map_err(|_| LimboError::IntegerOverflow)?;
        let next = index
            .checked_add(1)
            .filter(|next| *next <= limit)
            .ok_or_else(|| budget_full::<EscrowSlot>("escrow slot", index, limit))?;
        let slot = self.slots.get(index).ok_or_else(|| {
            LimboError::InternalError(format!("escrow slot {index} claimed past {limit}"))
        })?;
        let (shards, central_neg_pool, central_pos_pool) =
            make_seeded_shards(initial, least, greatest)?;
        {
            let mut reb = slot.rebalance.0.lock();
            let mut history = slot.history.0.lock();
            slot.least.store(least, Ordering::Release);
            slot.greatest.store(greatest, Ordering::Release);
            slot.env_min.store(least, Ordering::Release);
            slot.env_max.store(greatest, Ordering::Release);
            slot.retired.store(false, Ordering::Release);
            let _seq = CommitSeqGuard::begin(&slot.committed_line.seq);
            slot.committed_line.value.store(initial, Ordering::Relaxed);
            slot.committed_line
                .newest_ts
                .store(committed_at, Ordering::Relaxed);
            drop(_seq);
            slot.shards.store(Some(Arc::new(shards)));
            *reb = RebalanceState {
                env_min: least,
                env_max: greatest,
                central_neg_pool,
                central_pos_pool,
            };
            *history = History {
                deltas: VecDeque::new(),
                floor: committed_at,
                reserved_slots: 0,
                charged_cap: 0,
                retired: false,
            };
        }
        self.claimed.store(next, Ordering::Release);
        Ok(EscrowSlotId(id_u32))
    }

    /// Every slot claimed so far.
    pub fn claimed_slots(&self) -> &[EscrowSlot] {
        let claimed = self.claimed.load(Ordering::Acquire);
        self.slots.get(..claimed).unwrap_or(&[])
    }

    /// Drops every slot's history buffer and shard array before its owner refunds charges on drop.
    pub(crate) fn clear_histories(&mut self) {
        for slot in self.slots.iter_mut() {
            let history = slot.history.0.get_mut();
            history.deltas = VecDeque::new();
            history.charged_cap = 0;
            slot.shards.store(None);
        }
    }

    /// The claimed slot `id` names; an id past the claimed slots is refused.
    pub fn slot(&self, id: EscrowSlotId) -> Result<&EscrowSlot, LimboError> {
        let claimed = self.claimed.load(Ordering::Acquire);
        let idx = usize::try_from(id.0).map_err(|_| LimboError::IntegerOverflow)?;
        self.slots
            .get(idx)
            .filter(|_| idx < claimed)
            .ok_or_else(|| {
                LimboError::InvalidArgument(format!(
                    "escrow slot {} is not one of the {claimed} claimed",
                    id.0
                ))
            })
    }
}

/// The refusal for a table of `limit` entries of `T` with `held` taken, in bytes.
fn budget_full<T>(what: &'static str, held: usize, limit: usize) -> LimboError {
    let entry = u64::try_from(std::mem::size_of::<T>()).unwrap_or(u64::MAX);
    let bytes = |count: usize| {
        u64::try_from(count)
            .ok()
            .and_then(|count| count.checked_mul(entry))
            .unwrap_or(u64::MAX)
    };
    LimboError::MemoryBudget(Box::new(BudgetFull {
        what,
        asked: entry,
        held: bytes(held),
        limit: bytes(limit),
    }))
}

/// Decoded column value for durable escrow column registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordIntColumn {
    /// SQL `NULL` (serial type 0): takes no escrow slot.
    Null,
    /// Integer column value and its current encoded width in bytes inside the record body.
    Int { value: i64, width: usize },
}

struct ColumnSpan {
    type_at: usize,
    type_len: usize,
    serial: u64,
    body_at: usize,
    width: usize,
}

struct LocatedColumn {
    size_len: usize,
    header_end: usize,
    col_count: u16,
    target: Option<ColumnSpan>,
}

/// Validates a SQLite record's header and body lengths and locates `col_idx`, if present.
fn locate_record_column(record: &[u8], col_idx: u16) -> Result<LocatedColumn, LimboError> {
    let (header_len, size_len) = read_varint(record, 0)?;
    let header_end = usize::try_from(header_len)
        .ok()
        .filter(|&end| end >= size_len && end <= record.len())
        .ok_or_else(|| record_corrupt("header size outside the record"))?;
    let mut target = None;
    let mut next_type = size_len;
    let mut next_body = header_end;
    let mut column = Some(0u16);
    let mut col_count = 0u16;
    while next_type < header_end {
        let (serial, len) = read_varint(record, next_type)?;
        let width = serial_width(serial)?;
        let this = column.ok_or_else(|| record_corrupt("past 65,536 columns"))?;
        if this == col_idx {
            target = Some(ColumnSpan {
                type_at: next_type,
                type_len: len,
                serial,
                body_at: next_body,
                width,
            });
        }
        next_type = next_type
            .checked_add(len)
            .ok_or(LimboError::IntegerOverflow)?;
        next_body = next_body
            .checked_add(width)
            .ok_or(LimboError::IntegerOverflow)?;
        column = this.checked_add(1);
        col_count = column.unwrap_or(u16::MAX);
    }
    if next_type != header_end {
        return Err(record_corrupt("serial type past its header"));
    }
    if next_body != record.len() {
        return Err(record_corrupt("body not the length its header declares"));
    }
    Ok(LocatedColumn {
        size_len,
        header_end,
        col_count,
        target,
    })
}

/// Decodes column `col_idx` of a SQLite record for durable escrow registration:
/// `Ok(RecordIntColumn::Null)` for SQL `NULL`, `Ok(RecordIntColumn::Int { .. })` for an integer,
/// [`LimboError::InvalidArgument`] for an out-of-range column or non-integer (`REAL`/`TEXT`/`BLOB`),
/// and [`LimboError::Corrupt`] for a malformed SQLite record.
pub(crate) fn decode_record_int_column(
    record: &[u8],
    col_idx: u16,
) -> Result<RecordIntColumn, LimboError> {
    let located = locate_record_column(record, col_idx)?;
    let span = located.target.ok_or_else(|| {
        LimboError::InvalidArgument(format!(
            "escrow: column {col_idx} is out of range for record with {} columns",
            located.col_count
        ))
    })?;
    if span.serial == 0 {
        return Ok(RecordIntColumn::Null);
    }
    let body_end = span
        .body_at
        .checked_add(span.width)
        .ok_or(LimboError::IntegerOverflow)?;
    let held = record
        .get(span.body_at..body_end)
        .ok_or_else(|| record_corrupt("body cut short"))?;
    let value = int_of(span.serial, held).ok_or_else(|| {
        LimboError::InvalidArgument(format!(
            "escrow: column {col_idx} is not an integer (serial type {})",
            span.serial
        ))
    })?;
    Ok(RecordIntColumn::Int {
        value,
        width: span.width,
    })
}

/// The SQLite record `record` with its integer column `col_idx` holding `f` of the value it
/// holds now: an escrow delta replayed ([`super::redo::Op::EscrowAdd`]) or a slot's value
/// written into its row. The record format is SQLite's
/// (<https://www.sqlite.org/fileformat2.html#record_format>). The column takes the smallest
/// serial type holding its new value, as SQLite and the engine's record writer choose
/// (8 and 9 for 0 and 1). Every other column's serial type and bytes are kept as they are,
/// and the header size is re-encoded for the header's new length. Refused with
/// [`LimboError::Corrupt`] when the header or body is cut short, when there is no column
/// `col_idx`, or when the column is not an integer (`NULL`, a float, text or a blob). `f`'s
/// own refusal is returned as it is.
pub fn patch_record_int_column(
    record: &[u8],
    col_idx: u16,
    f: impl FnOnce(i64) -> Result<i64, LimboError>,
) -> Result<Vec<u8>, LimboError> {
    let LocatedColumn {
        size_len,
        header_end,
        target,
        ..
    } = locate_record_column(record, col_idx)?;
    let ColumnSpan {
        type_at,
        type_len,
        serial,
        body_at,
        width,
    } = target.ok_or_else(|| record_corrupt("column past its last"))?;
    let type_end = type_at
        .checked_add(type_len)
        .ok_or(LimboError::IntegerOverflow)?;
    let body_end = body_at
        .checked_add(width)
        .ok_or(LimboError::IntegerOverflow)?;
    let held = record
        .get(body_at..body_end)
        .ok_or_else(|| record_corrupt("body cut short"))?;
    let now = int_of(serial, held).ok_or_else(|| record_corrupt("column not an integer"))?;
    let value = f(now)?;
    let (new_serial, new_width) = int_serial(value);
    let cut = |range: std::ops::Range<usize>| {
        record.get(range).ok_or_else(|| record_corrupt("cut short"))
    };
    let types_before = cut(size_len..type_at)?;
    let types_after = cut(type_end..header_end)?;
    let body_before = cut(header_end..body_at)?;
    let body_after = record
        .get(body_end..)
        .ok_or_else(|| record_corrupt("body cut short"))?;
    let new_bytes = value
        .to_be_bytes()
        .get(8usize.saturating_sub(new_width)..)
        .map(<[u8]>::to_vec)
        .ok_or(LimboError::IntegerOverflow)?;
    let types_len = types_before
        .len()
        .checked_add(1)
        .and_then(|n| n.checked_add(types_after.len()))
        .ok_or(LimboError::IntegerOverflow)?;
    // The header size counts its own varint, whose length depends on the size.
    let header_new = (1..=9usize)
        .filter_map(|len| Some((len, types_len.checked_add(len)?)))
        .find(|&(len, size)| u64::try_from(size).is_ok_and(|s| varint_len(s) == len))
        .map(|(_, size)| size)
        .ok_or(LimboError::IntegerOverflow)?;
    let total = [body_before.len(), new_bytes.len(), body_after.len()]
        .into_iter()
        .try_fold(header_new, usize::checked_add)
        .ok_or(LimboError::IntegerOverflow)?;
    let mut out = Vec::new();
    out.try_reserve_exact(total)
        .map_err(|_| LimboError::OutOfMemory)?;
    push_varint(
        &mut out,
        u64::try_from(header_new).map_err(|_| LimboError::IntegerOverflow)?,
    );
    out.extend_from_slice(types_before);
    out.push(new_serial);
    out.extend_from_slice(types_after);
    out.extend_from_slice(body_before);
    out.extend_from_slice(&new_bytes);
    out.extend_from_slice(body_after);
    Ok(out)
}

/// Reads an integer column `col_idx` from a SQLite record: `Ok(Some(v))` for integer serial types
/// (`1..=6`, `8`, `9`), `Ok(None)` for SQL `NULL` (serial type `0`), or `Err(Corrupt)` for
/// non-integer types or malformed records.
pub fn read_record_int_column(record: &[u8], col_idx: u16) -> Result<Option<i64>, LimboError> {
    let LocatedColumn { target, .. } = locate_record_column(record, col_idx)?;
    let ColumnSpan {
        serial,
        body_at,
        width,
        ..
    } = target.ok_or_else(|| record_corrupt("column past its last"))?;
    if serial == 0 {
        return Ok(None);
    }
    let body_end = body_at
        .checked_add(width)
        .ok_or(LimboError::IntegerOverflow)?;
    let held = record
        .get(body_at..body_end)
        .ok_or_else(|| record_corrupt("body cut short"))?;
    int_of(serial, held)
        .map(Some)
        .ok_or_else(|| record_corrupt("column not an integer"))
}

/// Computes the exact SQLite record byte length if integer column `col_idx` in `record` were
/// replaced with `new_value`, returning `(current_value, new_record_len)` without allocating.
pub fn record_len_after_int_patch(
    record: &[u8],
    col_idx: u16,
    new_value: i64,
) -> Result<(i64, usize), LimboError> {
    let LocatedColumn {
        size_len,
        header_end,
        target,
        ..
    } = locate_record_column(record, col_idx)?;
    let ColumnSpan {
        type_at,
        type_len,
        serial,
        body_at,
        width,
    } = target.ok_or_else(|| record_corrupt("column past its last"))?;
    let type_end = type_at
        .checked_add(type_len)
        .ok_or(LimboError::IntegerOverflow)?;
    let body_end = body_at
        .checked_add(width)
        .ok_or(LimboError::IntegerOverflow)?;
    let held = record
        .get(body_at..body_end)
        .ok_or_else(|| record_corrupt("body cut short"))?;
    let now = int_of(serial, held).ok_or_else(|| record_corrupt("column not an integer"))?;
    let (_, new_width) = int_serial(new_value);
    let types_before = type_at.saturating_sub(size_len);
    let types_after = header_end.saturating_sub(type_end);
    let types_len = types_before
        .checked_add(1)
        .and_then(|n| n.checked_add(types_after))
        .ok_or(LimboError::IntegerOverflow)?;
    let header_new = (1..=9usize)
        .filter_map(|len| Some((len, types_len.checked_add(len)?)))
        .find(|&(len, size)| u64::try_from(size).is_ok_and(|s| varint_len(s) == len))
        .map(|(_, size)| size)
        .ok_or(LimboError::IntegerOverflow)?;
    let body_before = body_at.saturating_sub(header_end);
    let body_after = record.len().saturating_sub(body_end);
    let total = [body_before, new_width, body_after]
        .into_iter()
        .try_fold(header_new, usize::checked_add)
        .ok_or(LimboError::IntegerOverflow)?;
    Ok((now, total))
}

/// Explicit blind-update eligibility facts required before emitting an [`EscrowSpec`]
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2, `no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EscrowEligibility {
    pub has_returning: bool,
    pub read_col_before: bool,
    pub read_col_after: bool,
    pub has_triggers: bool,
    pub has_secondary_index_on_col: bool,
    pub has_foreign_key: bool,
    pub is_generated_col: bool,
    pub has_multi_col_check: bool,
    pub is_non_null_int_cell: bool,
    pub affected_rows: u64,
}

impl EscrowEligibility {
    /// True iff every blind-update precondition holds.
    #[inline]
    #[must_use]
    pub const fn is_eligible(self) -> bool {
        !self.has_returning
            && !self.read_col_before
            && !self.read_col_after
            && !self.has_triggers
            && !self.has_secondary_index_on_col
            && !self.has_foreign_key
            && !self.is_generated_col
            && !self.has_multi_col_check
            && self.is_non_null_int_cell
            && self.affected_rows == 1
    }
}

/// Deterministic pre-proposal conflict returned by [`EscrowSpec::validate_against_record`] and
/// [`EscrowSpec::validate_log_rebase`] (never `Fatal` on apply).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EscrowRebaseConflict {
    NotEligible,
    SchemaChanged { expected: u32, actual: u32 },
    NonEscrowRowMutation,
    OtherColumnEscrowMutation { col_idx: u16 },
    RowMissing,
    OverflowRow,
    NonIntegerOrNull,
    DeltaOverflow,
    WhereBoundViolated { pre: i128 },
    DomainOverflow { post: i128, domain: IntDomain },
    CheckBoundViolated { post: i128 },
    InlineWidthExceeded { needed: usize, limit: usize },
    CorruptRecord(String),
}

impl From<EscrowRebaseConflict> for LimboError {
    fn from(_conflict: EscrowRebaseConflict) -> Self {
        LimboError::WriteWriteConflict
    }
}

/// Unshifted commutative update specification for speculative capture and pure log-order rebase
/// (`RAFT_VERSIONED_UNIFY_BLUEPRINT_V7.md` §1.2).
///
/// Unlike [`EscrowDelta`] (which pre-shifts `WHERE` bounds to `k + delta` for [`EscrowSlot`]),
/// `where_min` and `where_max` store **unshifted pre-image bounds** (`k`), evaluated strictly
/// against `pre = base_val + sum(intervening_deltas)` before `IntDomain`, `[min_bound, max_bound]`,
/// and inline record width are evaluated against `post = pre + delta`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EscrowSpec {
    pub tree: u64,
    pub key: Vec<u8>,
    pub col_idx: u16,
    pub delta: i64,
    pub domain: IntDomain,
    pub min_bound: Option<i64>,
    pub max_bound: Option<i64>,
    pub where_min: Option<i64>,
    pub where_max: Option<i64>,
    pub max_inline_bytes: usize,
}

impl EscrowSpec {
    /// Converts this spec into its wire/redo [`super::redo::Op::EscrowAdd`] record.
    #[must_use]
    pub fn into_redo_op(&self) -> super::redo::Op {
        super::redo::Op::EscrowAdd {
            tree: self.tree,
            key: self.key.clone(),
            col_idx: self.col_idx,
            delta: self.delta,
        }
    }

    /// Pure checked `i128` validation of this spec against `base_record` (as of `orig_base`) and
    /// `intervening_deltas` committed on `(tree, key, col_idx)` since `orig_base`.
    ///
    /// Evaluates `[where_min, where_max]` strictly against pre-image `pre`, and evaluates
    /// `domain`, `[min_bound, max_bound]`, and inline record width strictly against post-image
    /// `post = pre + delta`. Returns `Ok(post_i64)` if safe to propose, or a deterministic
    /// [`EscrowRebaseConflict`] before proposal.
    pub fn validate_against_record(
        &self,
        base_record: &[u8],
        intervening_deltas: &[i64],
    ) -> Result<i64, EscrowRebaseConflict> {
        if super::overflow::continues(&self.key, base_record) {
            return Err(EscrowRebaseConflict::OverflowRow);
        }
        let base_val = match read_record_int_column(base_record, self.col_idx) {
            Ok(Some(v)) => v,
            Ok(None) => return Err(EscrowRebaseConflict::NonIntegerOrNull),
            Err(LimboError::Corrupt(msg)) => {
                if msg.contains("not an integer") {
                    return Err(EscrowRebaseConflict::NonIntegerOrNull);
                }
                return Err(EscrowRebaseConflict::CorruptRecord(msg));
            }
            Err(err) => return Err(EscrowRebaseConflict::CorruptRecord(err.to_string())),
        };
        let mut pre = i128::from(base_val);
        for &d in intervening_deltas {
            pre = pre
                .checked_add(i128::from(d))
                .ok_or(EscrowRebaseConflict::DeltaOverflow)?;
        }
        if let Some(wmin) = self.where_min {
            if pre < i128::from(wmin) {
                return Err(EscrowRebaseConflict::WhereBoundViolated { pre });
            }
        }
        if let Some(wmax) = self.where_max {
            if pre > i128::from(wmax) {
                return Err(EscrowRebaseConflict::WhereBoundViolated { pre });
            }
        }
        let post = pre
            .checked_add(i128::from(self.delta))
            .ok_or(EscrowRebaseConflict::DeltaOverflow)?;
        let (least, greatest) = self.domain.range();
        if post < i128::from(least) || post > i128::from(greatest) {
            return Err(EscrowRebaseConflict::DomainOverflow {
                post,
                domain: self.domain,
            });
        }
        if let Some(min_b) = self.min_bound {
            if post < i128::from(min_b) {
                return Err(EscrowRebaseConflict::CheckBoundViolated { post });
            }
        }
        if let Some(max_b) = self.max_bound {
            if post > i128::from(max_b) {
                return Err(EscrowRebaseConflict::CheckBoundViolated { post });
            }
        }
        let post_i64 = i64::try_from(post).map_err(|_| EscrowRebaseConflict::DomainOverflow {
            post,
            domain: self.domain,
        })?;
        let (_, new_record_len) =
            record_len_after_int_patch(base_record, self.col_idx, post_i64)
                .map_err(|e| EscrowRebaseConflict::CorruptRecord(e.to_string()))?;
        let cell_limit = super::overflow::inline_len(&self.key)
            .map(|limit| limit.saturating_sub(1))
            .unwrap_or(0);
        let effective_limit = self.max_inline_bytes.min(cell_limit);
        if new_record_len > effective_limit {
            return Err(EscrowRebaseConflict::InlineWidthExceeded {
                needed: new_record_len,
                limit: effective_limit,
            });
        }
        Ok(post_i64)
    }

    /// Full pure log-order rebase check over every intervening [`super::redo::Op`] in
    /// `(orig_base + 1 ..= current_head)` (applied or unapplied): rejects any non-escrow
    /// mutation/DDL on `(tree, key)`, any `schema_cookie` change, or any `EscrowAdd` on another
    /// column of the same row (which could alter record width), then validates checked `i128`
    /// pre-image and post-image bounds via [`Self::validate_against_record`].
    pub fn validate_log_rebase(
        &self,
        base_record: &[u8],
        orig_schema_cookie: u32,
        intervening_ops: &[&super::redo::Op],
    ) -> Result<i64, EscrowRebaseConflict> {
        let mut deltas: Vec<i64> = Vec::new();
        for op in intervening_ops {
            match op {
                super::redo::Op::Header(meta) if meta.schema_cookie != orig_schema_cookie => {
                    return Err(EscrowRebaseConflict::SchemaChanged {
                        expected: orig_schema_cookie,
                        actual: meta.schema_cookie,
                    });
                }
                super::redo::Op::Put { tree, key, value }
                    if *tree == super::redo::HEADER_DELTA_TREE =>
                {
                    if let Ok(delta) = super::redo::decode_header_delta_op(key, value) {
                        if (delta.mask & super::txn_arena::HeaderDelta::BIT_SCHEMA_COOKIE) != 0
                            && delta.values.schema_cookie != orig_schema_cookie
                        {
                            return Err(EscrowRebaseConflict::SchemaChanged {
                                expected: orig_schema_cookie,
                                actual: delta.values.schema_cookie,
                            });
                        }
                    } else {
                        return Err(EscrowRebaseConflict::NonEscrowRowMutation);
                    }
                }
                super::redo::Op::Made { tree }
                | super::redo::Op::Dropped { tree }
                | super::redo::Op::Ordered { tree, .. }
                    if *tree == self.tree =>
                {
                    return Err(EscrowRebaseConflict::NonEscrowRowMutation);
                }
                super::redo::Op::Put { tree, key, .. } | super::redo::Op::Remove { tree, key }
                    if *tree == self.tree && key.as_slice() == self.key.as_slice() =>
                {
                    return Err(EscrowRebaseConflict::NonEscrowRowMutation);
                }
                super::redo::Op::EscrowAdd {
                    tree,
                    key,
                    col_idx,
                    delta,
                } if *tree == self.tree && key.as_slice() == self.key.as_slice() => {
                    if *col_idx == self.col_idx {
                        deltas.push(*delta);
                    } else {
                        return Err(EscrowRebaseConflict::OtherColumnEscrowMutation {
                            col_idx: *col_idx,
                        });
                    }
                }
                _ => {}
            }
        }
        self.validate_against_record(base_record, &deltas)
    }
}

/// Unshifted `WHERE` pre-image bounds and `CHECK` post-image bounds classified from SQL guards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnshiftedEscrowBounds {
    pub delta: i64,
    pub min_bound: Option<i64>,
    pub max_bound: Option<i64>,
    pub where_min: Option<i64>,
    pub where_max: Option<i64>,
}

/// Classifies a commutative `SET column = column + d` update into exact unshifted pre-image
/// `where_min`/`where_max` bounds (`k`, never `k + d`) and post-image `min_bound`/`max_bound`
/// bounds (`CHECK` or `WHERE column + d OP k`) for [`EscrowSpec`].
pub fn classify_escrow_spec_bounds(
    column: &str,
    key_column: &str,
    value: &Expr,
    guards: &[Guard<'_>],
    param: &dyn Fn(NonZeroU32) -> Option<i64>,
) -> Option<UnshiftedEscrowBounds> {
    if column.eq_ignore_ascii_case(key_column) {
        return None;
    }
    let delta = match linear_in(column, value, param)? {
        Linear::Shifted(delta) => delta,
        Linear::Constant(_) => return None,
    };
    let mut out = UnshiftedEscrowBounds {
        delta,
        min_bound: None,
        max_bound: None,
        where_min: None,
        where_max: None,
    };
    let mut terms: Vec<&Expr> = Vec::new();
    let mut key_seen = false;
    for guard in guards {
        let (expr, looks_up) = match guard {
            Guard::Where(expr) => (*expr, true),
            Guard::Check(expr) => (*expr, false),
        };
        terms.clear();
        terms.push(expr);
        while let Some(term) = terms.pop() {
            match unparenthesized(term) {
                Expr::Binary(lhs, Operator::And, rhs) => {
                    terms.push(lhs);
                    terms.push(rhs);
                }
                term => {
                    // For `Guard::Where`, keep bare `column OP k` strictly unshifted (`shift = 0`)
                    // while still recognizing post-image `column + delta OP k` (`offset == delta`).
                    let Expr::Binary(lhs, op, rhs) = term else {
                        return None;
                    };
                    let (lhs, rhs) = (unparenthesized(lhs), unparenthesized(rhs));
                    if *op == Operator::Equals {
                        let keyed = (names_column(key_column, lhs)
                            && constant(rhs, param).is_some())
                            || (names_column(key_column, rhs) && constant(lhs, param).is_some());
                        if keyed && looks_up && !key_seen {
                            key_seen = true;
                            continue;
                        }
                        return None;
                    }
                    let (offset, limit, op) = match (
                        linear_in(column, lhs, param)?,
                        linear_in(column, rhs, param)?,
                    ) {
                        (Linear::Shifted(offset), Linear::Constant(limit)) => (offset, limit, *op),
                        (Linear::Constant(limit), Linear::Shifted(offset)) => {
                            (offset, limit, mirrored(*op)?)
                        }
                        _ => return None,
                    };
                    if looks_up {
                        if offset != 0 && offset != delta {
                            return None;
                        }
                    } else if offset != 0 {
                        return None;
                    }
                    let edge = match op {
                        Operator::GreaterEquals => (true, limit),
                        Operator::Greater => (true, limit.checked_add(1)?),
                        Operator::LessEquals => (false, limit),
                        Operator::Less => (false, limit.checked_sub(1)?),
                        _ => return None,
                    };
                    let is_pre_where = looks_up && offset == 0;
                    match (edge.0, is_pre_where) {
                        (true, true) => {
                            out.where_min = Some(out.where_min.map_or(edge.1, |h| h.max(edge.1)));
                        }
                        (false, true) => {
                            out.where_max = Some(out.where_max.map_or(edge.1, |h| h.min(edge.1)));
                        }
                        (true, false) => {
                            out.min_bound = Some(out.min_bound.map_or(edge.1, |h| h.max(edge.1)));
                        }
                        (false, false) => {
                            out.max_bound = Some(out.max_bound.map_or(edge.1, |h| h.min(edge.1)));
                        }
                    }
                }
            }
        }
    }
    if !key_seen {
        return None;
    }
    if let (Some(wmin), Some(wmax)) = (out.where_min, out.where_max) {
        if wmin > wmax {
            return None;
        }
    }
    if let (Some(cmin), Some(cmax)) = (out.min_bound, out.max_bound) {
        if cmin > cmax {
            return None;
        }
    }
    Some(out)
}

fn record_corrupt(what: &str) -> LimboError {
    LimboError::Corrupt(format!("escrow: SQLite record {what}"))
}

/// The SQLite varint at `at` in `bytes`, and its length
/// (<https://www.sqlite.org/fileformat2.html#varint>).
fn read_varint(bytes: &[u8], at: usize) -> Result<(u64, usize), LimboError> {
    let tail = bytes
        .get(at..)
        .ok_or_else(|| record_corrupt("varint past its end"))?;
    let shifted = |value: u64, by: u32| {
        value
            .checked_shl(by)
            .ok_or_else(|| record_corrupt("varint too long"))
    };
    let mut value = 0u64;
    for (len, &byte) in (1usize..=9).zip(tail) {
        if len == 9 {
            return Ok((shifted(value, 8)? | u64::from(byte), len));
        }
        value = shifted(value, 7)? | u64::from(byte & 0x7f);
        if byte & 0x80 == 0 {
            return Ok((value, len));
        }
    }
    Err(record_corrupt("varint cut short"))
}

/// The length of `value` as a SQLite varint: 7 bits a byte, the ninth byte all 8.
fn varint_len(value: u64) -> usize {
    if value > 0x00ff_ffff_ffff_ffff {
        return 9;
    }
    let bits = u64::BITS.saturating_sub(value.leading_zeros());
    usize::try_from(bits.div_ceil(7).max(1)).unwrap_or(9)
}

fn push_varint(out: &mut Vec<u8>, value: u64) {
    let len = varint_len(value);
    let mut buf = [0u8; 9];
    let mut rest = value;
    let mut bytes = buf.iter_mut().take(len).rev();
    let mut continues = false;
    if len == 9 {
        if let Some(last) = bytes.next() {
            *last = u8::try_from(rest & 0xff).unwrap_or(0);
            rest = rest.checked_shr(8).unwrap_or(0);
            continues = true;
        }
    }
    for byte in bytes {
        let low = u8::try_from(rest & 0x7f).unwrap_or(0);
        *byte = if continues { low | 0x80 } else { low };
        continues = true;
        rest = rest.checked_shr(7).unwrap_or(0);
    }
    out.extend_from_slice(buf.get(..len).unwrap_or_default());
}

/// The bytes a value of SQLite serial type `serial` takes in the record's body.
fn serial_width(serial: u64) -> Result<usize, LimboError> {
    let width = match serial {
        0 | 8 | 9 => 0,
        1 => 1,
        2 => 2,
        3 => 3,
        4 => 4,
        5 => 6,
        6 | 7 => 8,
        10 | 11 => return Err(record_corrupt("reserved serial type")),
        n => n
            .checked_sub(12)
            .and_then(|m| m.checked_div(2))
            .ok_or(LimboError::IntegerOverflow)?,
    };
    usize::try_from(width).map_err(|_| record_corrupt("value larger than the address space"))
}

/// The integer a value of serial type `serial` holds in `bytes`: big-endian two's complement
/// for 1 through 6, the constants of 8 and 9, `None` for any other type.
fn int_of(serial: u64, bytes: &[u8]) -> Option<i64> {
    match serial {
        8 => Some(0),
        9 => Some(1),
        1..=6 => {
            let fill = if bytes.first().is_some_and(|b| b & 0x80 != 0) {
                0xff
            } else {
                0
            };
            let mut be = [fill; 8];
            be.get_mut(8usize.checked_sub(bytes.len())?..)?
                .copy_from_slice(bytes);
            Some(i64::from_be_bytes(be))
        }
        _ => None,
    }
}

/// The smallest SQLite serial type holding `value`, and its width in bytes.
fn int_serial(value: i64) -> (u8, usize) {
    match value {
        0 => (8, 0),
        1 => (9, 0),
        -0x80..=0x7f => (1, 1),
        -0x8000..=0x7fff => (2, 2),
        -0x80_0000..=0x7f_ffff => (3, 3),
        -0x8000_0000..=0x7fff_ffff => (4, 4),
        -0x8000_0000_0000..=0x7fff_ffff_ffff => (5, 6),
        _ => (6, 8),
    }
}

/// The redo descriptor of a commutative delta, carried instead of a read-modify-write
/// overwrite of the row's column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    EscrowAdd {
        tree: u64,
        key: Vec<u8>,
        col_idx: u16,
        delta: i64,
        min_bound: Option<i64>,
        max_bound: Option<i64>,
        where_min: Option<i64>,
        where_max: Option<i64>,
    },
}

/// A commutative update recognized by [`classify_escrow_update`]: the delta and the bounds the
/// column's new value must stay inside ([`EscrowSlot::reserve`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EscrowDelta {
    pub delta: i64,
    /// Bounds tested once the new value is computed: a column `CHECK`, or a `WHERE` term that
    /// computes the new value itself (`column + delta`), which overflows before it compares.
    pub min_bound: Option<i64>,
    pub max_bound: Option<i64>,
    /// The `WHERE`'s bounds on the column as read before the update (`column >= k`), as bounds
    /// on the new value: tested before the new value is, on the edge the delta moves alone.
    pub where_min: Option<i64>,
    pub where_max: Option<i64>,
}

impl EscrowDelta {
    pub fn into_op(self, tree: u64, key: Vec<u8>, col_idx: u16) -> Op {
        Op::EscrowAdd {
            tree,
            key,
            col_idx,
            delta: self.delta,
            min_bound: self.min_bound,
            max_bound: self.max_bound,
            where_min: self.where_min,
            where_max: self.where_max,
        }
    }
}

/// A predicate an escrow update must keep true.
#[derive(Debug, Clone, Copy)]
pub enum Guard<'e> {
    /// The statement's `WHERE`: it reads the column before the update.
    Where(&'e Expr),
    /// A column `CHECK`: it reads the column after the update.
    Check(&'e Expr),
}

/// Recognizes `SET column = column + d` (or `d + column`, `column - d`) on an integer column, with
/// `d` an integer literal or a bound parameter that `param` resolves, as a commutative delta.
///
/// Every `AND` term of every guard must be a bound on the column (`column` compared by `>=`, `>`,
/// `<=` or `<` with an integer, either side; in the `WHERE`, `column [+-] d` with `d` the delta
/// too), save one term of the `WHERE`: an equality of `key_column`, the primary key the caller
/// looks the row up by, with an integer. Any other term (an equality of any other column, a
/// second key equality, an equality in a `CHECK`: each a predicate the delta would never test;
/// or a sum other than the outcome, which can overflow before it is compared) returns `None`, as
/// do bounds no value meets and an update of the key column itself; the update then runs as a
/// read-modify-write. So does a `WHERE` bound against the delta's direction (a floor on a
/// deposit, a ceiling on a withdrawal, any bound on a zero delta): [`EscrowSlot::reserve`] moves
/// only the edge the delta moves and reads the other unsynchronized, sound for a bound every
/// reservation shares (a `CHECK`) but not for two statements' opposite predicates, whose
/// reservations would both pass and together break both (G2 write skew).
pub fn classify_escrow_update(
    column: &str,
    key_column: &str,
    value: &Expr,
    guards: &[Guard<'_>],
    param: &dyn Fn(NonZeroU32) -> Option<i64>,
) -> Option<EscrowDelta> {
    if column.eq_ignore_ascii_case(key_column) {
        return None;
    }
    let delta = match linear_in(column, value, param)? {
        Linear::Shifted(delta) => delta,
        Linear::Constant(_) => return None,
    };
    let mut found = EscrowDelta {
        delta,
        min_bound: None,
        max_bound: None,
        where_min: None,
        where_max: None,
    };
    let mut terms: Vec<&Expr> = Vec::new();
    let mut key_seen = false;
    for guard in guards {
        let (expr, shift, looks_up) = match guard {
            Guard::Where(expr) => (*expr, delta, true),
            Guard::Check(expr) => (*expr, 0, false),
        };
        terms.clear();
        terms.push(expr);
        while let Some(term) = terms.pop() {
            match unparenthesized(term) {
                Expr::Binary(lhs, Operator::And, rhs) => {
                    terms.push(lhs);
                    terms.push(rhs);
                }
                term => match bound_of(column, key_column, term, shift, param)? {
                    Bound::Key if looks_up && !key_seen => key_seen = true,
                    Bound::Key => return None,
                    Bound::Min { .. } if looks_up && delta >= 0 => return None,
                    Bound::Max { .. } if looks_up && delta <= 0 => return None,
                    Bound::Min { edge, bare } => {
                        let held = if looks_up && bare {
                            &mut found.where_min
                        } else {
                            &mut found.min_bound
                        };
                        *held = Some(held.map_or(edge, |held| held.max(edge)));
                    }
                    Bound::Max { edge, bare } => {
                        let held = if looks_up && bare {
                            &mut found.where_max
                        } else {
                            &mut found.max_bound
                        };
                        *held = Some(held.map_or(edge, |held| held.min(edge)));
                    }
                },
            }
        }
    }
    let min = found.min_bound.into_iter().chain(found.where_min).max();
    let max = found.max_bound.into_iter().chain(found.where_max).min();
    if let (Some(min), Some(max)) = (min, max) {
        if min > max {
            return None;
        }
    }
    Some(found)
}

/// An expression's shape as a function of the column: `column + k`, or a constant `k`.
enum Linear {
    Shifted(i64),
    Constant(i64),
}

enum Bound {
    Key,
    /// A floor on the new value; `bare`: the term reads the column alone, computing nothing.
    Min {
        edge: i64,
        bare: bool,
    },
    /// A ceiling on the new value; `bare` as for `Min`.
    Max {
        edge: i64,
        bare: bool,
    },
}

fn unparenthesized(mut expr: &Expr) -> &Expr {
    while let Expr::Parenthesized(inner) = expr {
        match inner.as_slice() {
            [only] => expr = only.as_ref(),
            _ => break,
        }
    }
    expr
}

/// Whether `expr` names `column` unqualified. A qualified name (`other.bal`) may name another
/// table's column of the same name, so it never matches.
fn names_column(column: &str, expr: &Expr) -> bool {
    let name: &Name = match expr {
        Expr::Id(name) | Expr::Name(name) => name,
        _ => return false,
    };
    name.as_str().eq_ignore_ascii_case(column)
}

/// An integer literal or bound parameter under any signs and parentheses, peeled in a loop.
fn constant(expr: &Expr, param: &dyn Fn(NonZeroU32) -> Option<i64>) -> Option<i64> {
    let mut negated = false;
    let mut expr = unparenthesized(expr);
    let value = loop {
        match expr {
            Expr::Unary(UnaryOperator::Negative, inner) => {
                negated = !negated;
                expr = unparenthesized(inner);
            }
            Expr::Unary(UnaryOperator::Positive, inner) => expr = unparenthesized(inner),
            Expr::Literal(Literal::Numeric(text)) => break text.parse::<i64>().ok()?,
            Expr::Variable(variable) => break param(variable.index)?,
            _ => return None,
        }
    };
    if negated {
        value.checked_neg()
    } else {
        Some(value)
    }
}

fn linear_in(
    column: &str,
    expr: &Expr,
    param: &dyn Fn(NonZeroU32) -> Option<i64>,
) -> Option<Linear> {
    let expr = unparenthesized(expr);
    if names_column(column, expr) {
        return Some(Linear::Shifted(0));
    }
    if let Expr::Binary(lhs, op, rhs) = expr {
        let (lhs, rhs) = (unparenthesized(lhs), unparenthesized(rhs));
        return match op {
            Operator::Add if names_column(column, lhs) => {
                Some(Linear::Shifted(constant(rhs, param)?))
            }
            Operator::Add if names_column(column, rhs) => {
                Some(Linear::Shifted(constant(lhs, param)?))
            }
            Operator::Subtract if names_column(column, lhs) => {
                Some(Linear::Shifted(constant(rhs, param)?.checked_neg()?))
            }
            _ => constant(expr, param).map(Linear::Constant),
        };
    }
    constant(expr, param).map(Linear::Constant)
}

/// A guard term's bound on the column's new value; `shift` is the delta when the term reads the
/// column before the update. `None`: a term that is neither a bound nor an equality of
/// `key_column` with an integer.
fn bound_of(
    column: &str,
    key_column: &str,
    term: &Expr,
    shift: i64,
    param: &dyn Fn(NonZeroU32) -> Option<i64>,
) -> Option<Bound> {
    let Expr::Binary(lhs, op, rhs) = term else {
        return None;
    };
    let (lhs, rhs) = (unparenthesized(lhs), unparenthesized(rhs));
    if *op == Operator::Equals {
        let keyed = (names_column(key_column, lhs) && constant(rhs, param).is_some())
            || (names_column(key_column, rhs) && constant(lhs, param).is_some());
        return if keyed { Some(Bound::Key) } else { None };
    }
    let (offset, limit, op) = match (
        linear_in(column, lhs, param)?,
        linear_in(column, rhs, param)?,
    ) {
        (Linear::Shifted(offset), Linear::Constant(limit)) => (offset, limit, *op),
        (Linear::Constant(limit), Linear::Shifted(offset)) => (offset, limit, mirrored(*op)?),
        _ => return None,
    };
    // `column + offset` overflows the column's type, an error (SQLSTATE `22003`), before it is
    // compared; the slot tests only the outcome against the type, so only a term computing nothing
    // or the outcome itself (`offset` the delta, the column read before the update) is a bound.
    if offset != 0 && offset != shift {
        return None;
    }
    // `column + offset OP limit` with the column read before the update is
    // `new_value OP limit - offset + shift`, since `new_value = column + shift`.
    let edge = limit.checked_sub(offset)?.checked_add(shift)?;
    let bare = offset == 0;
    match op {
        Operator::GreaterEquals => Some(Bound::Min { edge, bare }),
        Operator::Greater => Some(Bound::Min {
            edge: edge.checked_add(1)?,
            bare,
        }),
        Operator::LessEquals => Some(Bound::Max { edge, bare }),
        Operator::Less => Some(Bound::Max {
            edge: edge.checked_sub(1)?,
            bare,
        }),
        _ => None,
    }
}

fn mirrored(op: Operator) -> Option<Operator> {
    match op {
        Operator::GreaterEquals => Some(Operator::LessEquals),
        Operator::Greater => Some(Operator::Less),
        Operator::LessEquals => Some(Operator::GreaterEquals),
        Operator::Less => Some(Operator::Greater),
        _ => None,
    }
}

/// A transaction the [`BambooCoordinator`] tracks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TxnId(pub u64);

impl fmt::Display for TxnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// `dependent` read `predecessor`'s retired, uncommitted write: it may not externalize its commit
/// before `predecessor` is durable, and is doomed if `predecessor` aborts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitDep {
    pub predecessor: TxnId,
    pub dependent: TxnId,
}

/// What [`BambooCoordinator::retire_early`] decided for a hot row's write lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retirement {
    /// Nobody waits on the row: the holder keeps its lock, as there is nothing to pipeline.
    NoWaiter,
    /// The waiter already (transitively) precedes the holder: a dependency back would close a
    /// cycle of commit waits, so the holder keeps its lock.
    WouldCycle,
    /// The lock passes to the waiter under this dependency.
    Retired(CommitDep),
}

/// How a dependent's wait on its predecessors ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepOutcome {
    /// Every predecessor is durable: the dependent's commit may be made durable and externalized.
    PredecessorsDurable,
    /// `aborted`, a predecessor, aborted: the dependent's attempt is over (the coordinator has
    /// forgotten it). It truncates its buffered writes and re-executes under a fresh registration
    /// (a single statement or `READ COMMITTED`) or aborts (an explicit multi-statement
    /// transaction).
    PredecessorAborted { aborted: TxnId },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Running,
    /// Settled as durable by a watermark wave and detached from all dependents; retained until its
    /// owner retires the registration via [`BambooCoordinator::mark_durable`].
    Durable,
    /// A predecessor's abort reached this transaction; it ends when its owner observes it.
    Doomed {
        aborted: TxnId,
    },
}

/// One tracked attempt. Every edge is held at both ends (`a.dependents` has `b` exactly when
/// `b.predecessors` has `a`) while both are tracked, so forgetting an attempt removes all of its
/// edges and a later attempt under the same id starts with none.
#[derive(Debug)]
struct Node {
    phase: Phase,
    /// Predecessors not yet durable: the commit gate opens when this is empty.
    predecessors: Vec<TxnId>,
    dependents: Vec<TxnId>,
    /// Redo commit timestamp once logged (`None` while still executing).
    commit_ts: Option<u64>,
    /// Monotonic upper bound across all transitive committed predecessors' timestamps and self,
    /// allowing one redo flush wave (`durable_published() >= max_dep_ts`) to settle the whole
    /// chain instead of daisy-chaining serial waits.
    max_dep_ts: u64,
    /// Active callers inside [`BambooCoordinator::await_predecessors_durable`].
    waiters: usize,
}

#[derive(Debug)]
struct Graph {
    nodes: HashMap<TxnId, Node>,
    capacity: usize,
    durable_watermark: u64,
}

impl Graph {
    /// Stops tracking `txn`, detaching it from both ends of each of its edges.
    fn forget(&mut self, txn: TxnId) -> Result<Node, LimboError> {
        let node = self
            .nodes
            .remove(&txn)
            .ok_or_else(|| LimboError::NoSuchTransactionID(txn.to_string()))?;
        for predecessor in &node.predecessors {
            if let Some(held) = self.nodes.get_mut(predecessor) {
                held.dependents.retain(|dependent| *dependent != txn);
            }
        }
        for dependent in &node.dependents {
            if let Some(waiting) = self.nodes.get_mut(dependent) {
                waiting
                    .predecessors
                    .retain(|predecessor| *predecessor != txn);
            }
        }
        Ok(node)
    }

    /// Detaches `txn` from its dependents without removing `txn` itself (used when a waiter is
    /// still blocked on `txn` inside `await_predecessors_durable`), returning its former dependents.
    fn detach_dependents(&mut self, txn: TxnId) -> Vec<TxnId> {
        let dependents = match self.nodes.get_mut(&txn) {
            Some(node) => std::mem::take(&mut node.dependents),
            None => return Vec::new(),
        };
        for dependent in &dependents {
            if let Some(waiting) = self.nodes.get_mut(dependent) {
                waiting
                    .predecessors
                    .retain(|predecessor| *predecessor != txn);
            }
        }
        dependents
    }

    fn running(&self, txn: TxnId) -> Result<&Node, LimboError> {
        let node = self
            .nodes
            .get(&txn)
            .ok_or_else(|| LimboError::NoSuchTransactionID(txn.to_string()))?;
        match node.phase {
            Phase::Running => Ok(node),
            Phase::Durable => Err(LimboError::TxError(format!(
                "transaction {txn} is already durable"
            ))),
            Phase::Doomed { .. } => Err(LimboError::CommitDependencyAborted),
        }
    }

    /// Whether `to` is reachable from `from` along dependency edges, walked breadth-first with
    /// each node visited once.
    fn reaches(&self, from: TxnId, to: TxnId) -> bool {
        let mut seen: HashSet<TxnId> = HashSet::new();
        let mut queue: VecDeque<TxnId> = VecDeque::from([from]);
        while let Some(txn) = queue.pop_front() {
            if txn == to {
                return true;
            }
            if !seen.insert(txn) {
                continue;
            }
            if let Some(node) = self.nodes.get(&txn) {
                queue.extend(node.dependents.iter().copied());
            }
        }
        false
    }

    /// Iteratively raises `max_dep_ts` on `start` and all transitive dependents (zero recursion).
    fn propagate_dep_ts(&mut self, start: TxnId, ts: u64) {
        if ts == 0 {
            return;
        }
        let mut queue: VecDeque<TxnId> = VecDeque::from([start]);
        while let Some(id) = queue.pop_front() {
            let Some(node) = self.nodes.get_mut(&id) else {
                continue;
            };
            if node.max_dep_ts >= ts {
                continue;
            }
            node.max_dep_ts = ts;
            queue.extend(node.dependents.iter().copied());
        }
    }

    /// Settles every committed non-doomed transaction whose transitive predecessor chain is
    /// covered by `self.durable_watermark` in one iterative topological wave.
    ///
    /// Settled transactions transition to `Phase::Durable` and detach from all dependents without
    /// deleting their node, so owners calling [`BambooCoordinator::await_predecessors_durable`]
    /// and [`BambooCoordinator::mark_durable`] observe a single race-free lifecycle with zero
    /// spurious `NoSuchTransactionID` and zero slot leaks.
    fn settle_covered_wave(&mut self) -> Result<usize, LimboError> {
        let watermark = self.durable_watermark;
        if watermark == 0 {
            return Ok(0);
        }
        let mut ready: VecDeque<TxnId> = self
            .nodes
            .iter()
            .filter_map(|(&id, node)| {
                let covered = node.phase == Phase::Running
                    && node.predecessors.is_empty()
                    && node.commit_ts.is_some_and(|ts| ts <= watermark);
                if covered {
                    Some(id)
                } else {
                    None
                }
            })
            .collect();
        let mut settled = 0usize;
        while let Some(id) = ready.pop_front() {
            let is_ready = matches!(
                self.nodes.get(&id),
                Some(node)
                    if node.phase == Phase::Running
                        && node.predecessors.is_empty()
                        && node.commit_ts.is_some_and(|ts| ts <= watermark)
            );
            if !is_ready {
                continue;
            }
            if let Some(node) = self.nodes.get_mut(&id) {
                node.phase = Phase::Durable;
            }
            let dependents = self.detach_dependents(id);
            settled = settled.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
            for dep in dependents {
                if let Some(dep_node) = self.nodes.get(&dep) {
                    if dep_node.phase == Phase::Running
                        && dep_node.predecessors.is_empty()
                        && dep_node.commit_ts.is_some_and(|ts| ts <= watermark)
                    {
                        ready.push_back(dep);
                    }
                }
            }
        }
        Ok(settled)
    }
}

/// The commit dependencies of early-retired hot-row write locks, for at most `capacity`
/// transactions at once.
///
/// Its state sits under one mutex: an abort's cascade and a durable flush wave settle several
/// transactions together. Waits are event-driven on one condition variable, rung by each
/// transition that can end one.
#[derive(Debug)]
pub struct BambooCoordinator {
    graph: parking_lot::Mutex<Graph>,
    changed: parking_lot::Condvar,
}

impl BambooCoordinator {
    pub fn new(capacity: usize) -> Self {
        Self {
            graph: parking_lot::Mutex::new(Graph {
                nodes: HashMap::new(),
                capacity,
                durable_watermark: 0,
            }),
            changed: parking_lot::Condvar::new(),
        }
    }

    /// Starts tracking `txn`'s attempt; refused with [`LimboError::MemoryBudget`] at capacity.
    pub fn register(&self, txn: TxnId) -> Result<(), LimboError> {
        let mut graph = self.graph.lock();
        if graph.nodes.contains_key(&txn) {
            return Err(LimboError::InvalidArgument(format!(
                "transaction {txn} is already registered"
            )));
        }
        if graph.nodes.len() >= graph.capacity {
            return Err(budget_full::<Node>(
                "bamboo transaction",
                graph.nodes.len(),
                graph.capacity,
            ));
        }
        graph.nodes.insert(
            txn,
            Node {
                phase: Phase::Running,
                predecessors: Vec::new(),
                dependents: Vec::new(),
                commit_ts: None,
                max_dep_ts: 0,
                waiters: 0,
            },
        );
        Ok(())
    }

    /// Retires `holder`'s write lock on a hot row it has finished changing (and will not roll
    /// back internally) to the head of the row's wait queue: only when someone waits
    /// (`next_waiter` is `Some`, a wait-queue depth of at least one), and never into a cycle.
    pub fn retire_early(
        &self,
        holder: TxnId,
        next_waiter: Option<TxnId>,
    ) -> Result<Retirement, LimboError> {
        let Some(waiter) = next_waiter else {
            return Ok(Retirement::NoWaiter);
        };
        if waiter == holder {
            return Err(LimboError::InvalidArgument(format!(
                "transaction {holder} cannot wait on its own lock"
            )));
        }
        let mut graph = self.graph.lock();
        let dep = CommitDep {
            predecessor: holder,
            dependent: waiter,
        };
        let holder_dep_ts = {
            let holder_node = graph.running(holder)?;
            if holder_node.dependents.contains(&waiter) {
                graph.running(waiter)?;
                return Ok(Retirement::Retired(dep));
            }
            holder_node
                .max_dep_ts
                .max(holder_node.commit_ts.unwrap_or(0))
        };
        graph.running(waiter)?;
        if graph.reaches(waiter, holder) {
            return Ok(Retirement::WouldCycle);
        }
        graph
            .nodes
            .get_mut(&waiter)
            .ok_or_else(|| LimboError::NoSuchTransactionID(waiter.to_string()))?
            .predecessors
            .push(holder);
        graph
            .nodes
            .get_mut(&holder)
            .ok_or_else(|| LimboError::NoSuchTransactionID(holder.to_string()))?
            .dependents
            .push(waiter);
        if holder_dep_ts > 0 {
            graph.propagate_dep_ts(waiter, holder_dep_ts);
        }
        Ok(Retirement::Retired(dep))
    }

    /// Records `txn`'s positive redo commit timestamp `commit_ts` once, propagating the monotonic
    /// transitive watermark `max_dep_ts` to every dependent so one redo flush wave settles the
    /// entire chain. Refuses `commit_ts == 0` and duplicate calls with
    /// [`LimboError::InvalidArgument`]. Returns `txn`'s effective transitive `max_dep_ts`.
    pub fn record_committed(&self, txn: TxnId, commit_ts: u64) -> Result<u64, LimboError> {
        if commit_ts == 0 {
            return Err(LimboError::InvalidArgument(
                "bamboo commit timestamp must be positive".into(),
            ));
        }
        let mut graph = self.graph.lock();
        let effective_ts = {
            let node = graph
                .nodes
                .get(&txn)
                .ok_or_else(|| LimboError::NoSuchTransactionID(txn.to_string()))?;
            match node.phase {
                Phase::Doomed { .. } => return Err(LimboError::CommitDependencyAborted),
                Phase::Durable => {
                    return Err(LimboError::InvalidArgument(format!(
                        "transaction {txn} is already durable"
                    )));
                }
                Phase::Running => {
                    if node.commit_ts.is_some() {
                        return Err(LimboError::InvalidArgument(format!(
                            "transaction {txn} already recorded a commit timestamp"
                        )));
                    }
                    node.max_dep_ts.max(commit_ts)
                }
            }
        };
        if let Some(node) = graph.nodes.get_mut(&txn) {
            node.commit_ts = Some(commit_ts);
        }
        graph.propagate_dep_ts(txn, effective_ts);
        let settled = graph.settle_covered_wave()?;
        drop(graph);
        if settled > 0 {
            self.changed.notify_all();
        }
        Ok(effective_ts)
    }

    /// The highest transitive commit timestamp across `txn` and its predecessors (`0` if none
    /// have logged a commit timestamp yet).
    pub fn max_dep_ts(&self, txn: TxnId) -> Result<u64, LimboError> {
        let graph = self.graph.lock();
        let node = graph
            .nodes
            .get(&txn)
            .ok_or_else(|| LimboError::NoSuchTransactionID(txn.to_string()))?;
        match node.phase {
            Phase::Running | Phase::Durable => Ok(node.max_dep_ts),
            Phase::Doomed { .. } => Err(LimboError::CommitDependencyAborted),
        }
    }

    /// Advances the durable redo watermark to `durable_ts` and settles every committed,
    /// non-doomed transaction whose transitive predecessors are covered by `durable_ts` in a
    /// single topological wave, waking every unblocked waiter at once. Returns how many
    /// transactions settled.
    pub fn advance_durable_watermark(&self, durable_ts: u64) -> Result<usize, LimboError> {
        let mut graph = self.graph.lock();
        if durable_ts > graph.durable_watermark {
            graph.durable_watermark = durable_ts;
        }
        let settled = graph.settle_covered_wave()?;
        drop(graph);
        if settled > 0 {
            self.changed.notify_all();
        }
        Ok(settled)
    }

    /// Records that `txn`'s commit is durable and forgets it, releasing its slot (and detaching
    /// any remaining dependents if not already settled by a watermark wave).
    ///
    /// Refused while a predecessor of `txn` is not yet durable (a dependent's commit may not be
    /// made durable before its predecessors'), and with [`LimboError::CommitDependencyAborted`]
    /// once a predecessor's abort has doomed it.
    pub fn mark_durable(&self, txn: TxnId) -> Result<(), LimboError> {
        let mut graph = self.graph.lock();
        let (phase, pending) = {
            let node = graph
                .nodes
                .get(&txn)
                .ok_or_else(|| LimboError::NoSuchTransactionID(txn.to_string()))?;
            (node.phase, node.predecessors.len())
        };
        match phase {
            Phase::Doomed { .. } => return Err(LimboError::CommitDependencyAborted),
            Phase::Durable => {
                graph.forget(txn)?;
            }
            Phase::Running => {
                if pending > 0 {
                    return Err(LimboError::TxError(format!(
                        "transaction {txn} cannot be durable before its {pending} predecessors"
                    )));
                }
                graph.forget(txn)?;
                let _ = graph.settle_covered_wave()?;
            }
        }
        drop(graph);
        self.changed.notify_all();
        Ok(())
    }

    /// Records that `txn` aborted and forgets it, dooming every transitive dependent still
    /// running (breadth-first, each once) and waking their waits. Returns how many it doomed.
    /// Refused if `txn` has already been settled as durable by a watermark wave.
    pub fn notify_abort(&self, txn: TxnId) -> Result<usize, LimboError> {
        let mut graph = self.graph.lock();
        match graph.nodes.get(&txn) {
            None => return Err(LimboError::NoSuchTransactionID(txn.to_string())),
            Some(node) if node.phase == Phase::Durable => {
                return Err(LimboError::TxError(format!(
                    "transaction {txn} is already durable and cannot abort"
                )));
            }
            Some(_) => {}
        }
        let node = graph.forget(txn)?;
        let aborted = match node.phase {
            Phase::Running | Phase::Durable => txn,
            Phase::Doomed { aborted } => aborted,
        };
        let mut doomed = 0usize;
        let mut queue: VecDeque<TxnId> = node.dependents.into();
        while let Some(dependent) = queue.pop_front() {
            let Some(node) = graph.nodes.get_mut(&dependent) else {
                continue;
            };
            if node.phase != Phase::Running {
                continue;
            }
            node.phase = Phase::Doomed { aborted };
            queue.extend(node.dependents.iter().copied());
            doomed = doomed.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        }
        drop(graph);
        self.changed.notify_all();
        Ok(doomed)
    }

    /// Waits until every predecessor of `txn` is durable or one has aborted, or refuses with
    /// [`LimboError::Busy`] once `deadline` passes with neither (the attempt stays registered).
    ///
    /// On [`DepOutcome::PredecessorsDurable`], `txn` stays registered (whether still `Running` or
    /// already settled to `Phase::Durable` by a flush wave) so the caller always retires its slot
    /// uniformly via [`BambooCoordinator::mark_durable`]. On [`DepOutcome::PredecessorAborted`],
    /// the coordinator forgets the doomed attempt once its last waiter exits.
    pub fn await_predecessors_durable(
        &self,
        txn: TxnId,
        deadline: Instant,
    ) -> Result<DepOutcome, LimboError> {
        let mut graph = self.graph.lock();
        {
            let node = graph
                .nodes
                .get_mut(&txn)
                .ok_or_else(|| LimboError::NoSuchTransactionID(txn.to_string()))?;
            node.waiters = node
                .waiters
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
        }
        let mut timed_out = false;
        let outcome = loop {
            let state = match graph.nodes.get(&txn) {
                Some(node) => (node.phase, node.predecessors.is_empty()),
                None => break Err(LimboError::NoSuchTransactionID(txn.to_string())),
            };
            match state {
                (Phase::Doomed { aborted }, _) => {
                    break Ok(DepOutcome::PredecessorAborted { aborted });
                }
                (Phase::Durable, _) | (Phase::Running, true) => {
                    break Ok(DepOutcome::PredecessorsDurable);
                }
                (Phase::Running, false) if timed_out => {
                    break Err(LimboError::Busy);
                }
                (Phase::Running, false) => {}
            }
            timed_out = self.changed.wait_until(&mut graph, deadline).timed_out();
        };
        if let Some(node) = graph.nodes.get_mut(&txn) {
            node.waiters = node.waiters.saturating_sub(1);
            if node.waiters == 0 && matches!(node.phase, Phase::Doomed { .. }) {
                let _ = graph.forget(txn);
            }
        }
        outcome
    }
}

#[cfg(test)]
mod w50_1_seqlock_tests {
    use super::*;
    use std::sync::Barrier;

    /// Releases a reader's MVCC snapshot pin on scope exit (including panic unwind) so the
    /// writer's LWM scan never stalls if an assertion fails.
    struct SnapshotPinGuard<'a>(&'a AtomicU64);

    impl Drop for SnapshotPinGuard<'_> {
        fn drop(&mut self) {
            self.0.store(u64::MAX, Ordering::Release);
        }
    }

    fn active_reader_lwm(pins: &[CachePadded<AtomicU64>], committed: u64) -> u64 {
        let mut lwm = committed;
        for pin in pins {
            lwm = lwm.min(pin.load(Ordering::SeqCst));
        }
        lwm
    }

    /// W50-1 (`no-shared-writes`): multi-thread stress test racing `commit_held` and LWM-safe
    /// `forget_through` against lock-free `EscrowSlot::value_at` readers, verifying exact MVCC
    /// linearizable snapshot reads, monotonic latest reads, and zero torn `(value, newest_ts)`
    /// observations.
    #[test]
    fn w50_1_value_at_seqlock_concurrent_commits_and_forgets_linearizable() {
        const READERS: usize = 4;
        const INITIAL: i64 = 1000;
        const COMMITS: u64 = 2000;
        const FORGET_CADENCE: u64 = 64;
        const FORGET_WINDOW: u64 = 128;

        let table = Arc::new(EscrowTable::new(1));
        let slot_id = table.claim_seeded(INITIAL, IntDomain::Int8, 0).unwrap();
        let budget = Arc::new(HierarchicalBudget::new(64 * 1024 * 1024, 16));
        let history_bytes = Arc::new(AtomicU64::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let committed_ts = Arc::new(AtomicU64::new(0));
        let reader_pins: Arc<[CachePadded<AtomicU64>; READERS]> =
            Arc::new(std::array::from_fn(|_| {
                CachePadded(AtomicU64::new(u64::MAX))
            }));
        let start_barrier = Arc::new(Barrier::new(READERS + 1));

        let mut total_forgot = 0usize;
        let total_reads = std::thread::scope(|s| {
            let mut handles = Vec::with_capacity(READERS);
            for reader_idx in 0..READERS {
                let table = Arc::clone(&table);
                let stop = Arc::clone(&stop);
                let committed_ts = Arc::clone(&committed_ts);
                let reader_pins = Arc::clone(&reader_pins);
                let start_barrier = Arc::clone(&start_barrier);
                handles.push(s.spawn(move || {
                    let slot = table.slot(slot_id).unwrap();
                    let my_pin = &reader_pins[reader_idx];
                    let mut prev_val = INITIAL;
                    let mut reads = 0u64;
                    start_barrier.wait();
                    loop {
                        // Dekker store/load against the writer's `committed_ts` store + pin scan
                        // so `ts >= history.floor` holds until `pin_guard` drops.
                        let pin_guard = SnapshotPinGuard(my_pin);
                        let ts = loop {
                            let latest_ts = committed_ts.load(Ordering::Acquire);
                            let candidate = if reads.is_multiple_of(2) {
                                latest_ts
                            } else {
                                latest_ts.saturating_sub(FORGET_CADENCE / 2)
                            };
                            my_pin.store(candidate, Ordering::SeqCst);
                            let observed = committed_ts.load(Ordering::SeqCst);
                            if observed.saturating_sub(FORGET_WINDOW) <= candidate {
                                break candidate;
                            }
                        };
                        let val = slot.value_at(ts).unwrap();
                        drop(pin_guard);
                        let expected = INITIAL + i64::try_from(ts).unwrap();
                        assert_eq!(
                            val, expected,
                            "value_at({ts}) returned non-linearizable value {val} (expected {expected})"
                        );
                        let latest = slot.value_at(u64::MAX).unwrap();
                        assert!(
                            latest >= prev_val && latest >= expected,
                            "latest value_at regressed: latest={latest}, prev={prev_val}, expected>={expected}"
                        );
                        prev_val = latest;
                        reads = reads.wrapping_add(1);
                        if stop.load(Ordering::Acquire) {
                            break reads;
                        }
                    }
                }));
            }

            let slot = table.slot(slot_id).unwrap();
            let delta = EscrowDelta {
                delta: 1,
                min_bound: None,
                max_bound: None,
                where_min: None,
                where_max: None,
            };
            let mut last_floor = 0u64;
            start_barrier.wait();
            for ts in 1..=COMMITS {
                let (d, shard, _) = slot.reserve_held(delta, &budget, &history_bytes).unwrap();
                let after = slot.commit_held(d, shard, ts).unwrap();
                assert_eq!(after, INITIAL + i64::try_from(ts).unwrap());
                committed_ts.store(ts, Ordering::SeqCst);
                if ts.is_multiple_of(FORGET_CADENCE) && ts >= FORGET_WINDOW {
                    let target = ts.saturating_sub(FORGET_WINDOW);
                    loop {
                        let lwm = active_reader_lwm(reader_pins.as_slice(), ts);
                        let floor = target.min(lwm);
                        if floor > last_floor {
                            total_forgot +=
                                slot.forget_through(floor, &budget, &history_bytes).unwrap();
                            last_floor = floor;
                        }
                        if last_floor >= target {
                            break;
                        }
                        std::thread::yield_now();
                    }
                }
            }
            stop.store(true, Ordering::Release);
            handles.into_iter().map(|h| h.join().unwrap()).sum::<u64>()
        });

        assert!(total_reads >= u64::try_from(READERS).unwrap());
        let expected_forgot =
            usize::try_from((COMMITS - (COMMITS % FORGET_CADENCE)).saturating_sub(FORGET_WINDOW))
                .unwrap();
        assert_eq!(
            total_forgot, expected_forgot,
            "forget_through should prune {expected_forgot} deltas concurrently during the run"
        );
        let slot = table.slot(slot_id).unwrap();
        assert_eq!(
            slot.kept_deltas(),
            usize::try_from(COMMITS).unwrap() - expected_forgot
        );
        assert_eq!(slot.value_at(2000).unwrap(), 3000);
        assert_eq!(slot.value_at(1999).unwrap(), 2999);
        assert!(matches!(
            slot.value_at(1),
            Err(LimboError::InvalidArgument(_))
        ));
    }
}
