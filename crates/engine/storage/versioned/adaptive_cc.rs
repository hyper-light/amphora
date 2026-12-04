//! Online adaptive contention control (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 7 Item 7.3).
//!
//! - [`PolicyCostTelemetry`] keeps, per key bucket, the effective nanoseconds one committed
//!   transaction costs under each of five contention actions from Polyjuice's policy space (Wang et
//!   al., "Polyjuice: High-Performance Transactions via Learned Concurrency Control", OSDI 2021),
//!   as EWMAs updated online from measured samples, and picks the cheapest action the
//!   transaction's mode allows, measuring an unchosen one again once its estimate ages out: no
//!   offline training, no contention threshold.
//! - [`ActionMask::legal_for`] is that allowance, read from the live [`TxnPolicy`] and
//!   [`TxShape`]: an action is legal only if every outcome it can produce is one the dialect mode
//!   itself produces under some timing, so PostgreSQL's `40001` rules and `READ COMMITTED`'s
//!   EvalPlanQual are never bypassed.
//! - [`DelayPart`] partitions a Lane B micro-batch ("Wait and See", SIGMOD 2025): the transactions
//!   that conflict with nothing planned before them dispatch now at full parallelism, the
//!   conflicting ones wait one wave, and a transaction that has waited once is pinned to the head
//!   of the next wave, so none waits twice.

use super::hdcc_caracal::TxShape;
use super::txn_policy::{ContentionMode, TxnPolicy, ValidationMode};
use crate::error::LimboError;
use rustc_hash::FxHashSet;
use std::num::{NonZeroU64, NonZeroUsize};

/// What a transaction does when a row it wants is held by another.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CcAction {
    /// Refuse at once.
    OptimisticAbort,
    /// Wait for the holder; what follows is the mode's own: EvalPlanQual's recheck under
    /// `READ COMMITTED`, failure on the holder's commit under every other mode.
    RowWait,
    /// Take the holder's early-retired write under a commit dependency (Guo et al., "Releasing
    /// Locks As Early As You Can", SIGMOD 2021).
    BambooEarlyRetire,
    /// Run as one piece of the hot key's Caracal wave.
    DeterministicLane,
    /// Apply a commutative delta inside escrow bounds (O'Neil, ACM TODS 11(4), 1986).
    Escrow,
}

impl CcAction {
    pub const ALL: [Self; 5] = [
        Self::OptimisticAbort,
        Self::RowWait,
        Self::BambooEarlyRetire,
        Self::DeterministicLane,
        Self::Escrow,
    ];

    const fn bit(self) -> u8 {
        match self {
            Self::OptimisticAbort => 0b0_0001,
            Self::RowWait => 0b0_0010,
            Self::BambooEarlyRetire => 0b0_0100,
            Self::DeterministicLane => 0b0_1000,
            Self::Escrow => 0b1_0000,
        }
    }

    /// The live contention mode this action runs as under `policy`. A row wait keeps the mode's
    /// own outcome, so it can never turn a `REPEATABLE READ` or `SERIALIZABLE` wait into a recheck
    /// against data committed after the snapshot.
    pub const fn contention(self, policy: TxnPolicy) -> ContentionMode {
        match self {
            Self::OptimisticAbort => ContentionMode::OptimisticAbort,
            Self::RowWait => match policy.contention {
                ContentionMode::WaitAndRecheck => ContentionMode::WaitAndRecheck,
                ContentionMode::OptimisticAbort
                | ContentionMode::WaitThenFailCommit
                | ContentionMode::BambooEarlyRetire
                | ContentionMode::DeterministicLane => ContentionMode::WaitThenFailCommit,
            },
            Self::BambooEarlyRetire => ContentionMode::BambooEarlyRetire,
            Self::DeterministicLane | Self::Escrow => ContentionMode::DeterministicLane,
        }
    }

    const fn native(policy: TxnPolicy) -> Self {
        match policy.contention {
            ContentionMode::OptimisticAbort => Self::OptimisticAbort,
            ContentionMode::WaitAndRecheck | ContentionMode::WaitThenFailCommit => Self::RowWait,
            ContentionMode::BambooEarlyRetire => Self::BambooEarlyRetire,
            ContentionMode::DeterministicLane => Self::DeterministicLane,
        }
    }
}

/// The actions one transaction may take; always holds its mode's own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ActionMask {
    bits: u8,
    native: CcAction,
}

impl ActionMask {
    /// The actions legal for a transaction of `policy` and `shape`:
    /// - read-only: its own mode alone, nothing of it contends;
    /// - interactive: its own mode alone, since its client sees every refusal and every wait.
    ///   Refusing at once would raise a `40001` where the `REPEATABLE READ`, `SERIALIZABLE` or
    ///   SQLite `IMMEDIATE`/`EXCLUSIVE` wait commits once the holder rolls back (S2.2.1, SQLite's
    ///   `busy_timeout`), and a row wait would hold a SQLite `DEFERRED`/`CONCURRENT` client that
    ///   its mode answers at once;
    /// - one-shot under PostgreSQL `READ COMMITTED` (no validation): its row wait with
    ///   EvalPlanQual. Refusing at once would raise a `40001` the mode never raises, and an
    ///   early-retired write would show it uncommitted data;
    /// - one-shot under snapshot-validated modes (`REPEATABLE READ`, `SERIALIZABLE`): the row wait
    ///   that fails on the holder's commit, or refusing at once, which only refuses earlier what
    ///   the wait may refuse. An early-retired write would break the snapshot's reads;
    /// - one-shot under resolver-validated modes (SQLite, Records): both, and Bamboo, as the
    ///   transaction externalizes nothing before its commit dependencies settle;
    /// - in any mode, a single-region one-shot transaction may run in a deterministic wave (its
    ///   snapshot taken at its turn, which some timing of the mode also gives it), and a
    ///   commutative one may run under escrow (its result is that of some serial order).
    pub const fn legal_for(policy: TxnPolicy, shape: TxShape) -> Self {
        let native = CcAction::native(policy);
        let own = Self {
            bits: native.bit(),
            native,
        };
        let single_region = match shape {
            TxShape::Interactive => return own,
            TxShape::OneShotKnownKeys { multi_region } => !multi_region,
            TxShape::CommutativeEscrow => true,
        };
        if policy.read_only {
            return own;
        }
        let waits = CcAction::RowWait.bit() | CcAction::OptimisticAbort.bit();
        let mut bits = native.bit()
            | match policy.validation {
                ValidationMode::None => 0,
                ValidationMode::SnapshotOnly | ValidationMode::PostgresSsi => waits,
                ValidationMode::ResolverRange => waits | CcAction::BambooEarlyRetire.bit(),
            };
        if single_region {
            bits |= CcAction::DeterministicLane.bit();
        }
        if matches!(shape, TxShape::CommutativeEscrow) {
            bits |= CcAction::Escrow.bit();
        }
        Self { bits, native }
    }

    pub const fn contains(self, action: CcAction) -> bool {
        self.bits & action.bit() != 0
    }

    /// The action the transaction's own mode takes.
    pub const fn native(self) -> CcAction {
        self.native
    }
}

/// What one committed transaction cost under the action it ran, in nanoseconds: its execution,
/// time waiting on a holder, attempts aborted before it, time queued for its wave, and time its
/// commit waited on a predecessor's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CostSample {
    pub exec_ns: u64,
    pub wait_ns: u64,
    pub abort_ns: u64,
    pub queue_ns: u64,
    pub cascade_ns: u64,
}

impl CostSample {
    /// The whole cost, saturating: a cost past `u64::MAX` ns (584 years) is no worse than one at it.
    pub fn effective_ns(self) -> u64 {
        self.exec_ns
            .saturating_add(self.wait_ns)
            .saturating_add(self.abort_ns)
            .saturating_add(self.queue_ns)
            .saturating_add(self.cascade_ns)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Estimate {
    Unmeasured,
    /// `cost` ns per transaction, last sampled when the bucket's observed total reached `at`.
    Ewma {
        cost: u64,
        at: u128,
    },
}

/// Where an action stands in [`PolicyCostTelemetry::choose_lowest_cost`]'s ranking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Pick {
    /// Its estimate aged out: measured again before estimates are compared.
    AgedOut(CcAction),
    /// The least current estimate.
    Cheapest(u64, CcAction),
}

/// One key bucket's live effective cost per committed transaction under each action. Each EWMA
/// weighs a sample `1/submitters`: one sample from each concurrent submitter replaces the
/// estimate's history, the rule `hdcc_caracal::HotKeyController` derives its weight by.
///
/// Only the action that ran is observed, so an estimate ages on the cost the bucket observed since
/// its last sample: once that exceeds `submitters` times the estimate, the action is measured
/// again and that sample replaces the estimate. A cost that fell while its action went unchosen (a
/// hotspot cooling, a cold-start spike) is so found again, as the sliding-window UCB of Garivier
/// and Moulines keeps only the samples inside its window ("On Upper-Confidence Bound Policies for
/// Switching Bandit Problems", ALT 2011). At its estimate, the one sample is under `1/submitters`
/// of its window, the share the EWMA gives one sample, so while costs hold, measuring the other
/// legal actions again takes under `(legal - 1)/submitters` of the cost observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PolicyCostTelemetry {
    weight: NonZeroU64,
    /// Every effective cost observed, summed: the clock estimates age on. At `u128` it cannot
    /// wrap: `u64::MAX` ns per sample for `u64::MAX` samples fits.
    observed_ns: u128,
    optimistic: Estimate,
    row_wait: Estimate,
    bamboo: Estimate,
    lane: Estimate,
    escrow: Estimate,
}

impl PolicyCostTelemetry {
    pub fn new(submitters: NonZeroUsize) -> Result<Self, LimboError> {
        let weight = u64::try_from(submitters.get())
            .ok()
            .and_then(NonZeroU64::new)
            .ok_or(LimboError::IntegerOverflow)?;
        Ok(Self {
            weight,
            observed_ns: 0,
            optimistic: Estimate::Unmeasured,
            row_wait: Estimate::Unmeasured,
            bamboo: Estimate::Unmeasured,
            lane: Estimate::Unmeasured,
            escrow: Estimate::Unmeasured,
        })
    }

    /// A transaction committed after running under `action` at `sample`'s cost. The sample may be
    /// measured, or derived for an action that did not run, as `HotKeyController::observe_batched`
    /// derives the optimistic cost a wave stood in for. It moves a current estimate one EWMA step
    /// and replaces an aged-out one.
    pub fn observe(&mut self, action: CcAction, sample: CostSample) {
        let cost = sample.effective_ns();
        let now = self.observed_ns.saturating_add(u128::from(cost));
        let weight = self.weight;
        let aged_out = self.aged_out(self.estimate(action));
        let estimate = self.estimate_mut(action);
        *estimate = match *estimate {
            Estimate::Ewma { cost: current, .. } if !aged_out => Estimate::Ewma {
                cost: ewma_step(current, cost, weight),
                at: now,
            },
            Estimate::Unmeasured | Estimate::Ewma { .. } => Estimate::Ewma { cost, at: now },
        };
        self.observed_ns = now;
    }

    /// The current estimate for `action`; `None` before its first sample.
    pub fn estimate_ns(&self, action: CcAction) -> Option<u64> {
        match self.estimate(action) {
            Estimate::Unmeasured => None,
            Estimate::Ewma { cost, .. } => Some(cost),
        }
    }

    /// The legal action to run next: one not yet measured, else one whose estimate aged out, else
    /// the one of least estimated cost. The mode's own action comes first among equals, so it is
    /// the cold start's first try and wins an exact tie; the rest follow [`CcAction::ALL`]'s
    /// order. Never returns an action outside `allowed`.
    pub fn choose_lowest_cost(&self, allowed: ActionMask) -> CcAction {
        let native = allowed.native();
        let others = CcAction::ALL
            .into_iter()
            .filter(|action| *action != native && allowed.contains(*action));
        let mut pick: Option<Pick> = None;
        for action in std::iter::once(native).chain(others) {
            let estimate = self.estimate(action);
            let candidate = match estimate {
                Estimate::Unmeasured => return action,
                Estimate::Ewma { .. } if self.aged_out(estimate) => Pick::AgedOut(action),
                Estimate::Ewma { cost, .. } => Pick::Cheapest(cost, action),
            };
            pick = Some(match (pick, candidate) {
                (Some(Pick::AgedOut(first)), _) => Pick::AgedOut(first),
                (Some(Pick::Cheapest(least, first)), Pick::Cheapest(cost, _)) if least <= cost => {
                    Pick::Cheapest(least, first)
                }
                (None | Some(Pick::Cheapest(..)), candidate) => candidate,
            });
        }
        match pick {
            Some(Pick::AgedOut(action) | Pick::Cheapest(_, action)) => action,
            None => native,
        }
    }

    /// The bucket has observed more than `submitters` times the estimate since its last sample.
    fn aged_out(&self, estimate: Estimate) -> bool {
        match estimate {
            Estimate::Unmeasured => false,
            Estimate::Ewma { cost, at } => {
                self.observed_ns.saturating_sub(at)
                    > u128::from(self.weight.get()).saturating_mul(u128::from(cost))
            }
        }
    }

    fn estimate(&self, action: CcAction) -> Estimate {
        match action {
            CcAction::OptimisticAbort => self.optimistic,
            CcAction::RowWait => self.row_wait,
            CcAction::BambooEarlyRetire => self.bamboo,
            CcAction::DeterministicLane => self.lane,
            CcAction::Escrow => self.escrow,
        }
    }

    fn estimate_mut(&mut self, action: CcAction) -> &mut Estimate {
        match action {
            CcAction::OptimisticAbort => &mut self.optimistic,
            CcAction::RowWait => &mut self.row_wait,
            CcAction::BambooEarlyRetire => &mut self.bamboo,
            CcAction::DeterministicLane => &mut self.lane,
            CcAction::Escrow => &mut self.escrow,
        }
    }
}

/// One EWMA step of weight `1/weight` toward `sample`, rounded away from the current value so a
/// constant sample is reached exactly.
fn ewma_step(current: u64, sample: u64, weight: NonZeroU64) -> u64 {
    let step = current.abs_diff(sample).div_ceil(weight.get());
    if sample >= current {
        current.saturating_add(step)
    } else {
        current.saturating_sub(step)
    }
}

/// Whether a transaction has already waited a wave. A pinned transaction is never deferred, so
/// no transaction waits more than one wave.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arrival {
    Fresh,
    Pinned,
}

/// One transaction of a Lane B micro-batch: the keys it reads and writes.
#[derive(Clone, Copy, Debug)]
pub struct BatchTxn<'k> {
    pub reads: &'k [u64],
    pub writes: &'k [u64],
    pub arrival: Arrival,
}

/// One wave's plan, as indexes into the batch it was made from.
#[derive(Debug, Default)]
pub struct WavePlan {
    dispatch: Vec<usize>,
    /// How many of `dispatch`'s leading entries are pinned.
    pinned_len: usize,
    deferred: Vec<usize>,
}

impl WavePlan {
    pub fn new() -> Self {
        Self::default()
    }

    /// The wave in its serial order: [`Self::pinned`], then [`Self::parallel`].
    pub fn dispatch(&self) -> &[usize] {
        &self.dispatch
    }

    /// The wave's head: every pinned transaction, in batch order.
    pub fn pinned(&self) -> &[usize] {
        self.dispatch
            .get(..self.pinned_len)
            .unwrap_or(&self.dispatch)
    }

    /// The fresh transactions after the head, which conflict with nothing before them and so run
    /// in parallel.
    pub fn parallel(&self) -> &[usize] {
        self.dispatch.get(self.pinned_len..).unwrap_or_default()
    }

    /// The fresh transactions that wait for the next wave, where they arrive [`Arrival::Pinned`].
    pub fn deferred(&self) -> &[usize] {
        &self.deferred
    }
}

/// DelayPart's partitioner, its key sets reused from wave to wave.
#[derive(Debug, Default)]
pub struct DelayPart {
    reads: FxHashSet<u64>,
    writes: FxHashSet<u64>,
}

impl DelayPart {
    pub fn new() -> Self {
        Self::default()
    }

    /// Plans one wave of `batch` into `plan`: every pinned transaction, in batch order, then each
    /// fresh one, in batch order, that neither writes a key planned before it nor reads one
    /// written before it; every other fresh one is deferred. The plan and key sets grow to the
    /// batch at most, which the Lane B ring bounds; [`LimboError::OutOfMemory`] if they cannot.
    pub fn partition(
        &mut self,
        batch: &[BatchTxn<'_>],
        plan: &mut WavePlan,
    ) -> Result<(), LimboError> {
        plan.dispatch.clear();
        plan.pinned_len = 0;
        plan.deferred.clear();
        self.reads.clear();
        self.writes.clear();
        let (read_keys, write_keys) =
            batch.iter().fold((0usize, 0usize), |(reads, writes), txn| {
                (
                    reads.saturating_add(txn.reads.len()),
                    writes.saturating_add(txn.writes.len()),
                )
            });
        plan.dispatch
            .try_reserve(batch.len())
            .and_then(|()| plan.deferred.try_reserve(batch.len()))
            .map_err(|_| LimboError::OutOfMemory)?;
        self.reads
            .try_reserve(read_keys)
            .and_then(|()| self.writes.try_reserve(write_keys))
            .map_err(|_| LimboError::OutOfMemory)?;
        for pass in [Arrival::Pinned, Arrival::Fresh] {
            if pass == Arrival::Fresh {
                plan.pinned_len = plan.dispatch.len();
            }
            for (index, txn) in batch.iter().enumerate() {
                if txn.arrival != pass {
                    continue;
                }
                if pass == Arrival::Fresh && self.conflicts(txn) {
                    plan.deferred.push(index);
                    continue;
                }
                self.reads.extend(txn.reads.iter().copied());
                self.writes.extend(txn.writes.iter().copied());
                plan.dispatch.push(index);
            }
        }
        Ok(())
    }

    fn conflicts(&self, txn: &BatchTxn<'_>) -> bool {
        txn.writes
            .iter()
            .any(|key| self.writes.contains(key) || self.reads.contains(key))
            || txn.reads.iter().any(|key| self.writes.contains(key))
    }
}
