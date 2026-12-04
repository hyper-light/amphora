//! Observability-only leader/term flapping detector.
//!
//! Tracks term and leader transitions in a fixed-capacity ring over a caller-configured window
//! derived from `election_span`, reporting flapping telemetry without ever delaying, throttling,
//! or blocking Raft elections.

use std::time::Duration;

use crate::NodeId;

/// Configuration for [`FlappingDetector`]: window length derived from `election_span` and the
/// transition count threshold that signals leader churn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlappingConfig {
    /// Sliding window length over which transitions are counted.
    pub window: Duration,
    /// Number of transitions within [`FlappingConfig::window`] at or above which
    /// [`FlappingReport::flapping`] becomes `true` (must be at least 2).
    pub threshold: usize,
}

impl FlappingConfig {
    /// Builds a configuration whose window is `span_multiplier * election_span`.
    ///
    /// Returns `None` if `election_span` is zero, `span_multiplier == 0`, `threshold < 2`, or
    /// the product overflows [`Duration`].
    pub fn from_election_span(
        election_span: Duration,
        span_multiplier: u32,
        threshold: usize,
    ) -> Option<Self> {
        if election_span.is_zero() || span_multiplier == 0 || threshold < 2 {
            return None;
        }
        let window = election_span.checked_mul(span_multiplier)?;
        Some(Self { window, threshold })
    }
}

/// One recorded term or leader transition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Transition {
    /// Caller's monotonic timestamp in nanoseconds.
    pub at_ns: u64,
    /// Raft term observed at the transition.
    pub term: u64,
    /// Leader identity observed at the transition (`0` if none).
    pub leader: NodeId,
}

/// Snapshot of flapping telemetry at a caller-supplied timestamp.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FlappingReport {
    /// Whether `transitions_in_window >= threshold`.
    pub flapping: bool,
    /// Distinct term/leader transitions inside `[now_ns - window, now_ns]`.
    pub transitions_in_window: usize,
    /// Cumulative transitions recorded since creation or reset.
    pub total_transitions: u64,
    /// Most recently observed Raft term.
    pub last_term: u64,
    /// Most recently observed leader (`0` if none).
    pub last_leader: NodeId,
}

/// Pure sans-io, observability-only detector for rapid Raft term/leader churn.
///
/// The internal ring buffer is allocated once with capacity `threshold` at construction, so
/// [`FlappingDetector::observe`] and [`FlappingDetector::report`] perform zero allocations and
/// never delay or block elections.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlappingDetector {
    window: Duration,
    threshold: usize,
    ring: Vec<Transition>,
    head: usize,
    last_term: u64,
    last_leader: NodeId,
    total_transitions: u64,
}

impl FlappingDetector {
    /// Creates a new detector from `config`.
    ///
    /// Returns `None` if `config.window` is zero, `config.threshold < 2`, or memory for the
    /// bounded ring cannot be reserved.
    pub fn new(config: FlappingConfig) -> Option<Self> {
        if config.window.is_zero() || config.threshold < 2 {
            return None;
        }
        let mut ring = Vec::new();
        ring.try_reserve_exact(config.threshold).ok()?;
        Some(Self {
            window: config.window,
            threshold: config.threshold,
            ring,
            head: 0,
            last_term: 0,
            last_leader: 0,
            total_transitions: 0,
        })
    }

    /// Creates a detector whose sliding window is `span_multiplier * election_span`.
    pub fn from_election_span(
        election_span: Duration,
        span_multiplier: u32,
        threshold: usize,
    ) -> Option<Self> {
        let config = FlappingConfig::from_election_span(election_span, span_multiplier, threshold)?;
        Self::new(config)
    }

    /// Current sliding window length.
    pub const fn window(&self) -> Duration {
        self.window
    }

    /// Transition count threshold that triggers [`FlappingReport::flapping`].
    pub fn threshold(&self) -> usize {
        self.threshold
    }

    /// Updates the sliding window without reallocating, e.g. as measured `election_span` moves.
    /// Zero durations are ignored.
    pub fn set_window(&mut self, window: Duration) {
        if !window.is_zero() {
            self.window = window;
        }
    }

    /// Clears recorded transitions while keeping the allocated ring capacity.
    pub fn reset(&mut self) {
        self.ring.clear();
        self.head = 0;
        self.last_term = 0;
        self.last_leader = 0;
        self.total_transitions = 0;
    }

    /// Observes the member's `(term, leader)` state at monotonic timestamp `now_ns` and returns
    /// updated flapping telemetry.
    ///
    /// A single election advancing `(term=T, leader=0) -> (term=T, leader=L)` is counted once
    /// (when the term advances), while repeated observations of the same state are ignored and
    /// consecutive term advances (including split-vote churn) or distinct leaders are each
    /// recorded in the bounded ring.
    pub fn observe(&mut self, now_ns: u64, term: u64, leader: NodeId) -> FlappingReport {
        if term < self.last_term {
            return self.report(now_ns);
        }
        let term_advanced = term > self.last_term;
        let leader_switched = leader != 0
            && leader != self.last_leader
            && (self.last_leader != 0 || (self.last_term == 0 && !term_advanced));
        if term_advanced || leader_switched {
            self.push(Transition {
                at_ns: now_ns,
                term,
                leader,
            });
            self.last_term = self.last_term.max(term);
            self.last_leader = leader;
        } else if term == self.last_term && leader != 0 && self.last_leader == 0 {
            self.last_leader = leader;
        }
        self.report(now_ns)
    }

    /// Evaluates flapping telemetry at `now_ns` without recording a new transition.
    pub fn report(&self, now_ns: u64) -> FlappingReport {
        let window_ns = self.window.as_nanos();
        let in_window = self
            .ring
            .iter()
            .filter(|t| {
                t.at_ns <= now_ns && u128::from(now_ns.saturating_sub(t.at_ns)) <= window_ns
            })
            .count();
        FlappingReport {
            flapping: in_window >= self.threshold,
            transitions_in_window: in_window,
            total_transitions: self.total_transitions,
            last_term: self.last_term,
            last_leader: self.last_leader,
        }
    }

    /// Whether the group is currently flapping at `now_ns`.
    pub fn is_flapping(&self, now_ns: u64) -> bool {
        self.report(now_ns).flapping
    }

    /// Appends `transition` into the pre-allocated bounded ring with zero heap allocations.
    fn push(&mut self, transition: Transition) {
        self.total_transitions = self.total_transitions.saturating_add(1);
        if self.ring.len() < self.threshold {
            self.ring.push(transition);
            return;
        }
        if let Some(slot) = self.ring.get_mut(self.head) {
            *slot = transition;
        }
        self.head = self
            .head
            .saturating_add(1)
            .checked_rem(self.threshold)
            .unwrap_or(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    #[test]
    fn validates_config_and_rejects_degenerate_bounds() {
        assert!(FlappingConfig::from_election_span(Duration::ZERO, 4, 3).is_none());
        assert!(FlappingConfig::from_election_span(Duration::from_millis(50), 0, 3).is_none());
        assert!(FlappingConfig::from_election_span(Duration::from_millis(50), 4, 1).is_none());
        assert!(FlappingConfig::from_election_span(Duration::MAX, 2, 3).is_none());

        let cfg = FlappingConfig::from_election_span(Duration::from_millis(50), 4, 3).unwrap();
        assert_eq!(cfg.window, Duration::from_millis(200));
        assert_eq!(cfg.threshold, 3);

        // Lossless Duration round-trip above `u64::MAX` ns.
        let huge = Duration::new(u64::MAX / 2, 123_456_789);
        let mut det = FlappingDetector::new(FlappingConfig {
            window: huge,
            threshold: 2,
        })
        .unwrap();
        assert_eq!(det.window(), huge);
        det.set_window(Duration::ZERO);
        assert_eq!(det.window(), huge);
    }

    #[test]
    fn flags_rapid_leader_churn_and_clears_after_window_without_blocking() {
        let mut det =
            FlappingDetector::from_election_span(Duration::from_millis(50), 4, 3).unwrap();
        // Idle startup (0, 0) does not count.
        let r = det.observe(0, 0, 0);
        assert!(!r.flapping);
        assert_eq!(r.transitions_in_window, 0);

        // One clean election (term 1 candidate -> term 1 leader 1) counts once.
        let r = det.observe(10 * MS, 1, 0);
        assert_eq!(r.transitions_in_window, 1);
        let r = det.observe(15 * MS, 1, 1);
        assert_eq!(r.transitions_in_window, 1);
        assert!(!r.flapping);
        // Repeated steady-state observations do not advance counters.
        assert_eq!(det.observe(20 * MS, 1, 1).transitions_in_window, 1);

        // Two more rapid term/leader changes inside the 200ms window trigger flapping.
        let r = det.observe(60 * MS, 2, 2);
        assert!(!r.flapping);
        assert_eq!(r.transitions_in_window, 2);

        let r = det.observe(120 * MS, 3, 1);
        assert!(r.flapping);
        assert_eq!(r.transitions_in_window, 3);
        assert_eq!(r.total_transitions, 3);

        // Ring stays bounded on further churn (zero allocations, capacity == threshold).
        let r = det.observe(150 * MS, 4, 2);
        assert!(r.flapping);
        assert_eq!(r.transitions_in_window, 3);
        assert_eq!(r.total_transitions, 4);
        assert_eq!(det.ring.len(), 3);
        assert_eq!(det.ring.capacity(), 3);

        // Once the window expires with stability, flapping clears automatically.
        let r = det.report(400 * MS);
        assert!(!r.flapping);
        assert_eq!(r.transitions_in_window, 0);
        assert_eq!(r.total_transitions, 4);
    }

    #[test]
    fn stale_lower_term_observation_is_ignored() {
        let mut det =
            FlappingDetector::from_election_span(Duration::from_millis(50), 4, 3).unwrap();
        let r = det.observe(10 * MS, 5, 2);
        assert_eq!(r.transitions_in_window, 1);
        assert_eq!(r.total_transitions, 1);
        assert_eq!(r.last_term, 5);
        assert_eq!(r.last_leader, 2);

        // Stale lower-term observation with a different leader must NOT record a transition or
        // regress `last_leader` / `last_term`.
        let stale = det.observe(15 * MS, 4, 1);
        assert_eq!(stale.transitions_in_window, 1);
        assert_eq!(stale.total_transitions, 1);
        assert_eq!(stale.last_term, 5);
        assert_eq!(stale.last_leader, 2);
        assert!(!stale.flapping);
    }
}
