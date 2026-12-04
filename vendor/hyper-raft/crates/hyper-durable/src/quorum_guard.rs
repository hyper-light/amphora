//! Partition-safe automated eviction limiter and quorum-cliff configuration guard.
//!
//! Pure sans-io, zero-allocation state machines for operators that automate dead-voter eviction:
//! - [`EvictionLimiter`] freezes automated eviction during correlated failures or partitions
//!   ([`EvictionDecision::FrozenSystemic`]) and rate-limits sequential evictions via scaled GCRA
//!   (ITU-T I.371 / ATM Forum TM 4.0) over a caller-configured window
//!   ([`EvictionDecision::FrozenBudget`]), while permitting isolated single-voter replacement
//!   ([`EvictionDecision::Allow`]).
//! - [`QuorumGuard`] pairs [`EvictionLimiter`] with the opt-in no-even-cliff configuration check
//!   ([`Configuration::is_even_quorum_shrink`]), rejecting shrinks such as `3 -> 2` or `5 -> 4`
//!   unless a replacement voter is promoted in the same joint change.

use std::time::Duration;

use hyper_raft::Configuration;
use hyper_raft::proto::Plan;

/// Outcome of evaluating an automated dead-voter eviction request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictionDecision {
    /// Eviction is permitted: concurrent suspects are strictly below the systemic threshold and
    /// the rate budget has room in the configured window.
    Allow,
    /// Eviction is frozen because a systemic number of voters or peers are suspect concurrently,
    /// indicating a likely network partition or correlated outage rather than a single dead peer.
    FrozenSystemic,
    /// Eviction is frozen because the eviction rate budget for the configured window is
    /// exhausted.
    FrozenBudget,
}

/// Outcome of checking a voter configuration change against the no-even-cliff rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShrinkDecision {
    /// The configuration change does not create an even-quorum cliff.
    Allow,
    /// Rejected because shrinking from `before` to `after` voters lands on an even quorum of at
    /// least two voters without promoting a replacement learner in the same joint change.
    EvenQuorumCliff {
        /// Voter count before the change.
        before: usize,
        /// Voter count after the change.
        after: usize,
    },
}

/// Caller-supplied rate and systemic-failure bounds for [`EvictionLimiter`].
///
/// Every bound is explicitly provided or derived by the caller (for example from measured
/// `election_span` or peer-repair duration); no policy constants are hardcoded here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvictionBudget {
    /// Sliding rate window over which at most `max_evictions` evictions are budgeted. Zero fails
    /// closed with [`EvictionDecision::FrozenBudget`].
    pub window: Duration,
    /// Maximum evictions permitted per [`EvictionBudget::window`]. Zero freezes all automated
    /// evictions with [`EvictionDecision::FrozenBudget`].
    pub max_evictions: u32,
    /// Optional fleet-wide concurrent-suspect threshold: when `Some(limit)` with `limit > 0`,
    /// `suspect_peers >= limit` freezes automated eviction as [`EvictionDecision::FrozenSystemic`]
    /// even if only one voter in this particular Raft group is suspect.
    pub systemic_peers: Option<usize>,
}

impl EvictionBudget {
    /// Builds a budget whose window is `multiplier * base_span` (e.g. a multiple of
    /// `election_span`). Returns `None` if `base_span` is zero, `multiplier == 0`, or the
    /// product overflows [`Duration`].
    pub fn from_span(
        base_span: Duration,
        multiplier: u32,
        max_evictions: u32,
        systemic_peers: Option<usize>,
    ) -> Option<Self> {
        if base_span.is_zero() || multiplier == 0 {
            return None;
        }
        let window = base_span.checked_mul(multiplier)?;
        Some(Self {
            window,
            max_evictions,
            systemic_peers,
        })
    }
}

/// Pure sans-io, zero-allocation eviction limiter combining concurrent-suspect partition detection
/// with scaled GCRA rate limiting (ITU-T I.371).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvictionLimiter {
    window: Duration,
    max_evictions: u32,
    systemic_peers: Option<usize>,
    /// Theoretical arrival time in scaled nanoseconds (`1 ns == max_evictions` ticks), avoiding
    /// any integer division rounding drift when `window` in nanoseconds is not divisible by
    /// `max_evictions`.
    tat_scaled: u128,
    initialized: bool,
}

impl EvictionLimiter {
    /// Creates a new limiter from `budget`.
    pub fn new(budget: EvictionBudget) -> Self {
        Self {
            window: budget.window,
            max_evictions: budget.max_evictions,
            systemic_peers: budget.systemic_peers,
            tat_scaled: 0,
            initialized: false,
        }
    }

    /// Concurrent suspect-voter count at or above which automated eviction freezes as systemic
    /// for a group of `voters` voters (Ongaro's thesis §3.2 quorum fault tolerance
    /// `f = floor((n - 1) / 2)`):
    /// - For `voters <= 2`, fault tolerance `f == 0`, so any single suspect threatens quorum
    ///   (`threshold = 1`).
    /// - For `voters == 3` or `4`, a single dead voter must remain replaceable while `2`
    ///   concurrent suspects lose quorum (`threshold = 2`).
    /// - For `voters >= 5`, `threshold = floor((voters - 1) / 2)`, freezing as soon as the
    ///   group's entire fault-tolerance budget goes suspect concurrently.
    pub const fn systemic_threshold(voters: usize) -> usize {
        if voters <= 2 {
            return 1;
        }
        let fault_tolerance = voters.saturating_sub(1) / 2;
        if fault_tolerance < 2 {
            2
        } else {
            fault_tolerance
        }
    }

    /// Whether `suspect_voters` (within a group of `voters`) or `suspect_peers` (fleet-wide)
    /// indicates a systemic outage or network partition.
    pub fn is_systemic(&self, voters: usize, suspect_voters: usize, suspect_peers: usize) -> bool {
        if voters == 0 || suspect_voters >= Self::systemic_threshold(voters) {
            return true;
        }
        self.systemic_peers
            .is_some_and(|limit| limit > 0 && suspect_peers >= limit)
    }

    /// Evaluates whether an automated eviction may proceed at `now_ns` without mutating budget
    /// state.
    pub fn check(
        &self,
        now_ns: u64,
        voters: usize,
        suspect_voters: usize,
        suspect_peers: usize,
    ) -> EvictionDecision {
        if self.is_systemic(voters, suspect_voters, suspect_peers) {
            return EvictionDecision::FrozenSystemic;
        }
        if !self.budget_allows(now_ns) {
            return EvictionDecision::FrozenBudget;
        }
        EvictionDecision::Allow
    }

    /// Evaluates and, when [`EvictionDecision::Allow`], consumes one eviction from the rate
    /// budget at `now_ns`.
    pub fn try_evict(
        &mut self,
        now_ns: u64,
        voters: usize,
        suspect_voters: usize,
        suspect_peers: usize,
    ) -> EvictionDecision {
        let decision = self.check(now_ns, voters, suspect_voters, suspect_peers);
        if decision == EvictionDecision::Allow {
            self.record_eviction(now_ns);
        }
        decision
    }

    /// Charges one eviction at `now_ns` against the rate budget.
    pub fn record_eviction(&mut self, now_ns: u64) {
        if self.max_evictions == 0 || self.window.is_zero() {
            return;
        }
        let now_scaled = self.scale(now_ns);
        let base = if self.initialized {
            self.tat_scaled.max(now_scaled)
        } else {
            now_scaled
        };
        self.tat_scaled = base.saturating_add(self.window.as_nanos());
        self.initialized = true;
    }

    /// Earliest monotonic timestamp in nanoseconds when the rate budget will permit the next
    /// eviction; `None` if `max_evictions == 0` or `window.is_zero()`.
    pub fn next_budget_ns(&self) -> Option<u64> {
        if self.max_evictions == 0 || self.window.is_zero() {
            return None;
        }
        if !self.initialized {
            return Some(0);
        }
        let allow_at_scaled = self.tat_scaled.saturating_sub(self.burst_scaled());
        let denom = u128::from(self.max_evictions);
        let ns = allow_at_scaled.div_ceil(denom);
        Some(u64::try_from(ns).unwrap_or(u64::MAX))
    }

    /// Updates the rate window dynamically (e.g. as measured `election_span` moves) without
    /// discarding prior arrival history, relaxing an already-frozen rate limit, or ratcheting
    /// across widen/shrink oscillations. Zero durations are ignored.
    pub fn set_window(&mut self, window: Duration) {
        if window.is_zero() || window == self.window {
            return;
        }
        if self.initialized {
            let prev_allow = self.tat_scaled.saturating_sub(self.burst_scaled());
            self.window = window;
            self.tat_scaled = prev_allow.saturating_add(self.burst_scaled());
        } else {
            self.window = window;
        }
    }

    /// Current configured rate window.
    pub const fn window(&self) -> Duration {
        self.window
    }

    /// Maximum evictions budgeted per window.
    pub fn max_evictions(&self) -> u32 {
        self.max_evictions
    }

    fn scale(&self, now_ns: u64) -> u128 {
        u128::from(now_ns).saturating_mul(u128::from(self.max_evictions))
    }

    fn burst_scaled(&self) -> u128 {
        u128::from(self.max_evictions.saturating_sub(1)).saturating_mul(self.window.as_nanos())
    }

    fn budget_allows(&self, now_ns: u64) -> bool {
        if self.max_evictions == 0 || self.window.is_zero() {
            return false;
        }
        if !self.initialized {
            return true;
        }
        let allow_at_scaled = self.tat_scaled.saturating_sub(self.burst_scaled());
        self.scale(now_ns) >= allow_at_scaled
    }
}

/// Combined partition-safe eviction limiter and opt-in no-even-cliff configuration guard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuorumGuard {
    limiter: EvictionLimiter,
    forbid_even_quorum_shrink: bool,
}

impl QuorumGuard {
    /// Creates a guard with `budget` and opt-in `forbid_even_quorum_shrink` enforcement.
    pub fn new(budget: EvictionBudget, forbid_even_quorum_shrink: bool) -> Self {
        Self {
            limiter: EvictionLimiter::new(budget),
            forbid_even_quorum_shrink,
        }
    }

    /// The underlying [`EvictionLimiter`].
    pub fn limiter(&self) -> &EvictionLimiter {
        &self.limiter
    }

    /// Mutable access to the underlying [`EvictionLimiter`].
    pub fn limiter_mut(&mut self) -> &mut EvictionLimiter {
        &mut self.limiter
    }

    /// Evaluates an automated eviction without consuming budget.
    pub fn check_eviction(
        &self,
        now_ns: u64,
        voters: usize,
        suspect_voters: usize,
        suspect_peers: usize,
    ) -> EvictionDecision {
        self.limiter
            .check(now_ns, voters, suspect_voters, suspect_peers)
    }

    /// Evaluates and, when allowed, charges an automated eviction at `now_ns`.
    pub fn try_evict(
        &mut self,
        now_ns: u64,
        voters: usize,
        suspect_voters: usize,
        suspect_peers: usize,
    ) -> EvictionDecision {
        self.limiter
            .try_evict(now_ns, voters, suspect_voters, suspect_peers)
    }

    /// Checks whether moving from `before_voters` to `after_voters` violates the no-even-cliff
    /// guard. Leaving a joint configuration (`is_joint == true`) is always permitted.
    pub fn check_shrink(
        &self,
        before_voters: usize,
        after_voters: usize,
        is_joint: bool,
    ) -> ShrinkDecision {
        if self.forbid_even_quorum_shrink
            && !is_joint
            && Configuration::is_even_quorum_shrink(before_voters, after_voters)
        {
            ShrinkDecision::EvenQuorumCliff {
                before: before_voters,
                after: after_voters,
            }
        } else {
            ShrinkDecision::Allow
        }
    }

    /// Checks a decoded Raft configuration change [`Plan`] against `current` under the
    /// no-even-cliff guard.
    pub fn check_plan(
        &self,
        current: &Configuration,
        plan: &Plan,
    ) -> Result<ShrinkDecision, hyper_raft::Error> {
        if current.is_joint() || plan.stated == 0 {
            return Ok(ShrinkDecision::Allow);
        }
        let changed = plan.apply(current)?;
        Ok(self.check_shrink(
            current.voters().len(),
            changed.configuration.voters().len(),
            false,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper_raft::proto::{ConfChangeSingle, ConfChangeTransition, ConfChangeType, ConfChangeV2};

    const SEC: u64 = 1_000_000_000;

    #[test]
    fn systemic_threshold_matches_fault_tolerance_and_allows_single_replacement() {
        assert_eq!(EvictionLimiter::systemic_threshold(1), 1);
        assert_eq!(EvictionLimiter::systemic_threshold(2), 1);
        assert_eq!(EvictionLimiter::systemic_threshold(3), 2);
        assert_eq!(EvictionLimiter::systemic_threshold(4), 2);
        assert_eq!(EvictionLimiter::systemic_threshold(5), 2);
        assert_eq!(EvictionLimiter::systemic_threshold(6), 2);
        assert_eq!(EvictionLimiter::systemic_threshold(7), 3);
        assert_eq!(EvictionLimiter::systemic_threshold(9), 4);
    }

    #[test]
    fn freezes_during_partition_caps_budget_and_allows_single_dead_voter() {
        let budget = EvictionBudget::from_span(Duration::from_secs(10), 6, 1, Some(3)).unwrap();
        assert_eq!(budget.window, Duration::from_secs(60));
        let mut guard = QuorumGuard::new(budget, true);

        // 5-voter group: 2 concurrent suspects == floor((5-1)/2) -> FrozenSystemic.
        assert_eq!(
            guard.try_evict(0, 5, 2, 2),
            EvictionDecision::FrozenSystemic
        );
        // 3-voter group: 2 concurrent suspects -> FrozenSystemic.
        assert_eq!(
            guard.try_evict(0, 3, 2, 2),
            EvictionDecision::FrozenSystemic
        );
        // Fleet-wide systemic outage (3 peers suspect) freezes even 1 suspect voter.
        assert_eq!(
            guard.try_evict(0, 5, 1, 3),
            EvictionDecision::FrozenSystemic
        );
        // 2-voter group cannot safely evict any suspect voter.
        assert_eq!(
            guard.try_evict(0, 2, 1, 1),
            EvictionDecision::FrozenSystemic
        );

        // Single dead voter in 3-voter or 5-voter group is allowed and consumes the budget.
        assert_eq!(guard.try_evict(10 * SEC, 3, 1, 1), EvictionDecision::Allow);
        // Second eviction inside the 60s window is frozen by budget.
        assert_eq!(
            guard.try_evict(20 * SEC, 3, 1, 1),
            EvictionDecision::FrozenBudget
        );
        assert_eq!(guard.limiter().next_budget_ns(), Some(70 * SEC));
        // Once the window elapses, eviction is allowed again.
        assert_eq!(guard.try_evict(70 * SEC, 5, 1, 1), EvictionDecision::Allow);
    }

    #[test]
    fn burst_budget_has_no_rounding_drift() {
        let budget = EvictionBudget {
            window: Duration::from_nanos(10),
            max_evictions: 3,
            systemic_peers: None,
        };
        let mut limiter = EvictionLimiter::new(budget);
        assert_eq!(limiter.try_evict(0, 5, 1, 1), EvictionDecision::Allow);
        assert_eq!(limiter.try_evict(0, 5, 1, 1), EvictionDecision::Allow);
        assert_eq!(limiter.try_evict(0, 5, 1, 1), EvictionDecision::Allow);
        assert_eq!(
            limiter.try_evict(0, 5, 1, 1),
            EvictionDecision::FrozenBudget
        );
        assert_eq!(limiter.next_budget_ns(), Some(4));
        assert_eq!(
            limiter.try_evict(3, 5, 1, 1),
            EvictionDecision::FrozenBudget
        );
        assert_eq!(limiter.try_evict(4, 5, 1, 1), EvictionDecision::Allow);
    }

    #[test]
    fn quorum_guard_rejects_even_cliff_and_allows_joint_or_add_then_remove() {
        let budget = EvictionBudget {
            window: Duration::from_secs(60),
            max_evictions: 1,
            systemic_peers: None,
        };
        let guard = QuorumGuard::new(budget, true);
        let three = Configuration::new(vec![1, 2, 3], vec![4]).unwrap();

        // 3 -> 2 rejected.
        let shrink = Plan::of(&ConfChangeV2 {
            transition: ConfChangeTransition::Auto,
            changes: vec![ConfChangeSingle {
                change_type: ConfChangeType::RemoveNode,
                node_id: 3,
            }],
            context: Vec::new(),
        })
        .unwrap();
        assert_eq!(
            guard.check_plan(&three, &shrink).unwrap(),
            ShrinkDecision::EvenQuorumCliff {
                before: 3,
                after: 2,
            }
        );

        // Joint replacement (remove 3 + promote learner 4 -> 3 voters) allowed.
        let joint_replace = Plan::of(&ConfChangeV2 {
            transition: ConfChangeTransition::Explicit,
            changes: vec![
                ConfChangeSingle {
                    change_type: ConfChangeType::RemoveNode,
                    node_id: 3,
                },
                ConfChangeSingle {
                    change_type: ConfChangeType::AddNode,
                    node_id: 4,
                },
            ],
            context: Vec::new(),
        })
        .unwrap();
        assert_eq!(
            guard.check_plan(&three, &joint_replace).unwrap(),
            ShrinkDecision::Allow
        );

        // 3 -> 4 -> 3 allowed.
        let grow = Plan::of(&ConfChangeV2 {
            transition: ConfChangeTransition::Auto,
            changes: vec![ConfChangeSingle {
                change_type: ConfChangeType::AddNode,
                node_id: 4,
            }],
            context: Vec::new(),
        })
        .unwrap();
        assert_eq!(
            guard.check_plan(&three, &grow).unwrap(),
            ShrinkDecision::Allow
        );
        let four = grow.apply(&three).unwrap().configuration;
        assert_eq!(
            guard.check_plan(&four, &shrink).unwrap(),
            ShrinkDecision::Allow
        );
    }

    #[test]
    fn eviction_limiter_zero_window_fails_closed_and_window_is_exact() {
        let zero = EvictionBudget {
            window: Duration::ZERO,
            max_evictions: 2,
            systemic_peers: None,
        };
        let mut limiter = EvictionLimiter::new(zero);
        assert_eq!(limiter.check(0, 5, 1, 1), EvictionDecision::FrozenBudget);
        assert_eq!(
            limiter.try_evict(100, 5, 1, 1),
            EvictionDecision::FrozenBudget
        );
        assert_eq!(limiter.next_budget_ns(), None);

        // `set_window(Duration::ZERO)` is ignored on an active limiter.
        let mut live = EvictionLimiter::new(EvictionBudget {
            window: Duration::from_secs(10),
            max_evictions: 1,
            systemic_peers: None,
        });
        live.set_window(Duration::ZERO);
        assert_eq!(live.window(), Duration::from_secs(10));
        assert_eq!(live.try_evict(0, 5, 1, 1), EvictionDecision::Allow);
        assert_eq!(
            live.try_evict(1_000, 5, 1, 1),
            EvictionDecision::FrozenBudget
        );

        // Durations exceeding `u64::MAX` ns round-trip through `window()` without truncation.
        let huge = Duration::new(u64::MAX / 2, 987_654_321);
        live.set_window(huge);
        assert_eq!(live.window(), huge);
    }

    #[test]
    fn widening_window_never_unlocks_frozen_budget() {
        let mut limiter = EvictionLimiter::new(EvictionBudget {
            window: Duration::from_secs(10),
            max_evictions: 2,
            systemic_peers: None,
        });
        // Exhaust burst of 2 at t = 0: next eviction allowed at t = 5s.
        assert_eq!(limiter.try_evict(0, 5, 1, 1), EvictionDecision::Allow);
        assert_eq!(limiter.try_evict(0, 5, 1, 1), EvictionDecision::Allow);
        let frozen_at = 3_000_000_000u64;
        assert_eq!(
            limiter.check(frozen_at, 5, 1, 1),
            EvictionDecision::FrozenBudget
        );
        let prev_next = limiter.next_budget_ns().unwrap();
        assert_eq!(prev_next, 5_000_000_000);

        // Widening window 10s -> 20s must NOT unlock the frozen eviction at t = 3s!
        limiter.set_window(Duration::from_secs(20));
        assert_eq!(
            limiter.check(frozen_at, 5, 1, 1),
            EvictionDecision::FrozenBudget
        );
        assert_eq!(
            limiter.try_evict(frozen_at, 5, 1, 1),
            EvictionDecision::FrozenBudget
        );
        assert!(limiter.next_budget_ns().unwrap() >= prev_next);
        // Once past the preserved allow timestamp, eviction is allowed again.
        assert_eq!(
            limiter.try_evict(prev_next, 5, 1, 1),
            EvictionDecision::Allow
        );

        // Widen-then-shrink oscillation (10s -> 60s -> 10s) after 1 of 2 evictions must NOT
        // ratchet `tat_scaled` upward: stays Allow with exact `next_budget_ns() == Some(100s)`.
        const SEC: u64 = 1_000_000_000;
        let mut osc = EvictionLimiter::new(EvictionBudget {
            window: Duration::from_secs(10),
            max_evictions: 2,
            systemic_peers: None,
        });
        assert_eq!(osc.try_evict(100 * SEC, 5, 1, 1), EvictionDecision::Allow);
        assert_eq!(osc.next_budget_ns(), Some(100 * SEC));
        osc.set_window(Duration::from_secs(60));
        assert_eq!(osc.next_budget_ns(), Some(100 * SEC));
        osc.set_window(Duration::from_secs(10));
        assert_eq!(osc.next_budget_ns(), Some(100 * SEC));
        assert_eq!(osc.check(100 * SEC, 5, 1, 1), EvictionDecision::Allow);

        // Shrinking window while frozen (20s -> 10s) preserves `next_budget_ns()` exactly without
        // extending the freeze.
        let mut shrink = EvictionLimiter::new(EvictionBudget {
            window: Duration::from_secs(20),
            max_evictions: 2,
            systemic_peers: None,
        });
        assert_eq!(shrink.try_evict(0, 5, 1, 1), EvictionDecision::Allow);
        assert_eq!(shrink.try_evict(0, 5, 1, 1), EvictionDecision::Allow);
        assert_eq!(shrink.next_budget_ns(), Some(10 * SEC));
        assert_eq!(
            shrink.check(5 * SEC, 5, 1, 1),
            EvictionDecision::FrozenBudget
        );
        shrink.set_window(Duration::from_secs(10));
        assert_eq!(shrink.next_budget_ns(), Some(10 * SEC));
        assert_eq!(
            shrink.check(5 * SEC, 5, 1, 1),
            EvictionDecision::FrozenBudget
        );
        assert_eq!(shrink.check(10 * SEC, 5, 1, 1), EvictionDecision::Allow);
    }
}
