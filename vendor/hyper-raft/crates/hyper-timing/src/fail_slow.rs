//! Peer-median fail-slow / gray-failure grader (Gunawi et al., FAST 2018, "Fail-Slow at Scale").
//!
//! Compares each peer's windowed latency against the fleet's peer median over the same window:
//! - A single slow outlier exceeds `slow_ratio * peer_median` and progresses
//!   [`FailSlowGrade::Healthy`] -> [`FailSlowGrade::Suspect`] -> [`FailSlowGrade::Drain`] once it
//!   remains slow for `consecutive_windows` consecutive windows (with hysteresis at `stay_ratio`).
//! - A uniform fleet-wide slowdown shifts every peer and the peer median together, so no peer is
//!   falsely drained.
//!
//! Strictly sans-io, bounded by `max_peers`, and allocation-free after construction. Every policy
//! threshold is caller-configured in [`FailSlowConfig`].

use std::fmt;
use std::time::{Duration, Instant};

/// Minimum peers required for a single outlier not to corrupt the sample median (median breakdown
/// point `floor((n - 1) / 2) / n`; Hampel 1971; Rousseeuw and Croux 1993).
const MIN_MEDIAN_PEERS: usize = 3;

/// Health grade assigned to a peer by [`FailSlowGrader`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FailSlowGrade {
    /// Peer latency tracks the fleet peer median within configured bounds.
    Healthy,
    /// Peer latency exceeded `slow_ratio` relative to the fleet peer median; awaiting sustained
    /// confirmation before draining.
    Suspect,
    /// Peer remained slow for `consecutive_windows` consecutive windows and should be drained or
    /// deprioritized.
    Drain,
}

/// Why a [`FailSlowConfig`] was rejected or a peer could not be recorded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailSlowError {
    /// `window` was zero.
    ZeroWindow,
    /// Either `slow_ratio.1` or `stay_ratio.1` was zero.
    ZeroDenominator,
    /// Ratios did not satisfy `1 <= stay_ratio <= slow_ratio` and `slow_ratio > 1`.
    InvalidRatio,
    /// `consecutive_windows` was zero.
    ZeroConsecutiveWindows,
    /// `min_samples` was zero.
    ZeroMinSamples,
    /// `min_peers` was below 3, the smallest peer count where one outlier cannot corrupt the median.
    InsufficientMinPeers,
    /// `max_peers` was smaller than `min_peers`.
    MaxPeersBelowMin,
    /// The grader is already tracking `max_peers` peers.
    PeerLimitReached,
}

impl fmt::Display for FailSlowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ZeroWindow => "fail-slow evaluation window must be nonzero",
            Self::ZeroDenominator => "fail-slow ratio denominator must be nonzero",
            Self::InvalidRatio => {
                "fail-slow ratios must satisfy 1 <= stay_ratio <= slow_ratio and slow_ratio > 1"
            }
            Self::ZeroConsecutiveWindows => "fail-slow consecutive window count must be nonzero",
            Self::ZeroMinSamples => "fail-slow minimum samples per window must be nonzero",
            Self::InsufficientMinPeers => "fail-slow minimum peers must be at least 3",
            Self::MaxPeersBelowMin => "fail-slow max_peers must be at least min_peers",
            Self::PeerLimitReached => "fail-slow grader peer table is full",
        })
    }
}

impl std::error::Error for FailSlowError {}

/// Caller-supplied thresholds for [`FailSlowGrader`].
///
/// Ratios are integer `(numerator, denominator)` pairs so no floating-point arithmetic enters
/// grading decisions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailSlowConfig {
    /// Evaluation window duration over which per-peer latencies are aggregated.
    pub window: Duration,
    /// Ratio `(numerator, denominator)` above the peer median at which a healthy peer is judged
    /// slow in a window (`denominator > 0`, `numerator > denominator`).
    pub slow_ratio: (u64, u64),
    /// Hysteresis ratio `(numerator, denominator)` above the peer median at which a `Suspect` or
    /// `Drain` peer remains judged slow (`denominator > 0`, `1 <= stay_ratio <= slow_ratio`).
    pub stay_ratio: (u64, u64),
    /// Consecutive slow windows required to enter [`FailSlowGrade::Drain`] (and consecutive
    /// healthy windows required to clear [`FailSlowGrade::Drain`]). Must be `>= 1`.
    pub consecutive_windows: u32,
    /// Minimum latency samples a peer must record in a window to be graded in that window (`>= 1`).
    pub min_samples: u32,
    /// Minimum qualified peers in a window required to trust the peer median (`>= 3`).
    pub min_peers: usize,
    /// Maximum peers tracked simultaneously (`>= min_peers`).
    pub max_peers: usize,
}

/// Summary produced when an evaluation window completes with at least `min_peers` qualified peers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FailSlowSummary {
    /// Number of peers that recorded at least `min_samples` in the window.
    pub qualified_peers: usize,
    /// Median peer mean latency across qualified peers, in nanoseconds.
    pub peer_median_ns: u64,
    /// Median absolute deviation across qualified peers, in nanoseconds.
    pub peer_mad_ns: u64,
    /// Peers currently graded [`FailSlowGrade::Suspect`].
    pub suspect: usize,
    /// Peers currently graded [`FailSlowGrade::Drain`].
    pub drain: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PeerPhase {
    Healthy,
    Suspect { slow_windows: u32 },
    Drain { healthy_windows: u32 },
}

impl PeerPhase {
    const fn grade(self) -> FailSlowGrade {
        match self {
            Self::Healthy => FailSlowGrade::Healthy,
            Self::Suspect { .. } => FailSlowGrade::Suspect,
            Self::Drain { .. } => FailSlowGrade::Drain,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PeerState {
    peer: u64,
    phase: PeerPhase,
    sum_ns: u128,
    samples: u64,
}

impl PeerState {
    const fn new(peer: u64) -> Self {
        Self {
            peer,
            phase: PeerPhase::Healthy,
            sum_ns: 0,
            samples: 0,
        }
    }

    fn mean_ns(&self) -> Option<u64> {
        if self.samples == 0 {
            return None;
        }
        let mean = self.sum_ns.checked_div(u128::from(self.samples))?;
        Some(u64::try_from(mean).unwrap_or(u64::MAX))
    }

    fn reset_window(&mut self) {
        self.sum_ns = 0;
        self.samples = 0;
    }
}

/// Sans-io peer-median fail-slow grader (`Healthy -> Suspect -> Drain`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailSlowGrader {
    config: FailSlowConfig,
    window_start: Instant,
    /// Peers sorted by peer id; capacity preallocated to `config.max_peers`.
    peers: Vec<PeerState>,
    /// Reusable buffer for median/MAD computation; capacity preallocated to `config.max_peers`.
    scratch: Vec<u64>,
    last_summary: Option<FailSlowSummary>,
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn validate_ratios(slow: (u64, u64), stay: (u64, u64)) -> Result<(), FailSlowError> {
    if slow.1 == 0 || stay.1 == 0 {
        return Err(FailSlowError::ZeroDenominator);
    }
    if slow.0 <= slow.1 || stay.0 < stay.1 {
        return Err(FailSlowError::InvalidRatio);
    }
    let stay_lhs = u128::from(stay.0).saturating_mul(u128::from(slow.1));
    let slow_rhs = u128::from(slow.0).saturating_mul(u128::from(stay.1));
    if stay_lhs > slow_rhs {
        return Err(FailSlowError::InvalidRatio);
    }
    Ok(())
}

fn validate_config(config: &FailSlowConfig) -> Result<(), FailSlowError> {
    if config.window.is_zero() {
        return Err(FailSlowError::ZeroWindow);
    }
    validate_ratios(config.slow_ratio, config.stay_ratio)?;
    if config.consecutive_windows == 0 {
        return Err(FailSlowError::ZeroConsecutiveWindows);
    }
    if config.min_samples == 0 {
        return Err(FailSlowError::ZeroMinSamples);
    }
    if config.min_peers < MIN_MEDIAN_PEERS {
        return Err(FailSlowError::InsufficientMinPeers);
    }
    if config.max_peers < config.min_peers {
        return Err(FailSlowError::MaxPeersBelowMin);
    }
    Ok(())
}

fn sorted_median(sorted: &[u64]) -> Option<u64> {
    let len = sorted.len();
    if len == 0 {
        return None;
    }
    let mid = len.checked_div(2)?;
    if len.checked_rem(2) == Some(1) {
        return sorted.get(mid).copied();
    }
    let lower = *sorted.get(mid.checked_sub(1)?)?;
    let upper = *sorted.get(mid)?;
    let sum = u128::from(lower).saturating_add(u128::from(upper));
    u64::try_from(sum.checked_div(2).unwrap_or(0)).ok()
}

fn exceeds_ratio(peer_ns: u64, median_ns: u64, (num, den): (u64, u64)) -> bool {
    if median_ns == 0 {
        return false;
    }
    let lhs = u128::from(peer_ns).saturating_mul(u128::from(den));
    let rhs = u128::from(median_ns).saturating_mul(u128::from(num));
    lhs > rhs
}

fn transition_phase(
    phase: PeerPhase,
    peer_ns: u64,
    median_ns: u64,
    config: &FailSlowConfig,
) -> PeerPhase {
    match phase {
        PeerPhase::Healthy => {
            if !exceeds_ratio(peer_ns, median_ns, config.slow_ratio) {
                return PeerPhase::Healthy;
            }
            if config.consecutive_windows <= 1 {
                PeerPhase::Drain { healthy_windows: 0 }
            } else {
                PeerPhase::Suspect { slow_windows: 1 }
            }
        }
        PeerPhase::Suspect { slow_windows } => {
            if !exceeds_ratio(peer_ns, median_ns, config.stay_ratio) {
                return PeerPhase::Healthy;
            }
            let next = slow_windows.saturating_add(1);
            if next >= config.consecutive_windows {
                PeerPhase::Drain { healthy_windows: 0 }
            } else {
                PeerPhase::Suspect { slow_windows: next }
            }
        }
        PeerPhase::Drain { healthy_windows } => {
            if exceeds_ratio(peer_ns, median_ns, config.stay_ratio) {
                return PeerPhase::Drain { healthy_windows: 0 };
            }
            let next = healthy_windows.saturating_add(1);
            if next >= config.consecutive_windows {
                PeerPhase::Healthy
            } else {
                PeerPhase::Drain {
                    healthy_windows: next,
                }
            }
        }
    }
}

impl FailSlowGrader {
    /// Creates a new [`FailSlowGrader`] anchored at `now`, preallocating buffers for `max_peers`.
    pub fn new(config: FailSlowConfig, now: Instant) -> Result<Self, FailSlowError> {
        validate_config(&config)?;
        Ok(Self {
            config,
            window_start: now,
            peers: Vec::with_capacity(config.max_peers),
            scratch: Vec::with_capacity(config.max_peers),
            last_summary: None,
        })
    }

    /// Returns the configuration this grader enforces.
    pub const fn config(&self) -> FailSlowConfig {
        self.config
    }

    /// Number of peers currently tracked.
    pub fn tracked_peers(&self) -> usize {
        self.peers.len()
    }

    /// Current grade for `peer`, or `None` if `peer` has not been recorded.
    pub fn grade(&self, peer: u64) -> Option<FailSlowGrade> {
        let idx = self.peers.binary_search_by_key(&peer, |p| p.peer).ok()?;
        self.peers.get(idx).map(|p| p.phase.grade())
    }

    /// Summary from the most recent completed evaluation window that met `min_peers`.
    pub const fn last_summary(&self) -> Option<FailSlowSummary> {
        self.last_summary
    }

    /// Removes `peer` from tracking (e.g. when a peer leaves the cluster). Returns `true` if
    /// present.
    pub fn remove_peer(&mut self, peer: u64) -> bool {
        let Ok(idx) = self.peers.binary_search_by_key(&peer, |p| p.peer) else {
            return false;
        };
        self.peers.remove(idx);
        true
    }

    /// Records one latency sample for `peer` observed at `now`.
    ///
    /// If `now` has reached or passed the end of the current evaluation window, evaluates and
    /// closes the finished window before adding this sample to the new window.
    pub fn record(
        &mut self,
        peer: u64,
        latency: Duration,
        now: Instant,
    ) -> Result<(), FailSlowError> {
        if now.saturating_duration_since(self.window_start) >= self.config.window {
            let _ = self.evaluate(now);
        }
        let idx = match self.peers.binary_search_by_key(&peer, |p| p.peer) {
            Ok(idx) => idx,
            Err(insert_at) => {
                if self.peers.len() >= self.config.max_peers {
                    return Err(FailSlowError::PeerLimitReached);
                }
                self.peers.insert(insert_at, PeerState::new(peer));
                insert_at
            }
        };
        if let Some(entry) = self.peers.get_mut(idx) {
            entry.sum_ns = entry.sum_ns.saturating_add(u128::from(nanos(latency)));
            entry.samples = entry.samples.saturating_add(1);
        }
        Ok(())
    }

    /// Evaluates the current window if `now` is at least `config.window` past `window_start`.
    ///
    /// Returns `Some(summary)` when a window elapsed and at least `min_peers` peers recorded
    /// `min_samples` samples; returns `None` if the window has not yet elapsed or lacked enough
    /// qualified peers (in which case peer grades are preserved and the window rolls forward).
    /// When `peer_median_ns == 0` (sub-resolution zero-latency baseline), no peer is judged slow
    /// relative to the zero median so zero-baseline noise cannot trigger false `Suspect`/`Drain`
    /// transitions.
    pub fn evaluate(&mut self, now: Instant) -> Option<FailSlowSummary> {
        if now.saturating_duration_since(self.window_start) < self.config.window {
            return None;
        }
        self.window_start = now;
        let stats = self.compute_fleet_stats();
        let Some((qualified, median_ns, mad_ns)) = stats else {
            self.reset_all_windows();
            return None;
        };
        let (suspect, drain) = self.apply_grades(median_ns);
        let summary = FailSlowSummary {
            qualified_peers: qualified,
            peer_median_ns: median_ns,
            peer_mad_ns: mad_ns,
            suspect,
            drain,
        };
        self.last_summary = Some(summary);
        Some(summary)
    }

    fn compute_fleet_stats(&mut self) -> Option<(usize, u64, u64)> {
        self.scratch.clear();
        let min_samples = u64::from(self.config.min_samples);
        for peer in &self.peers {
            if peer.samples >= min_samples
                && let Some(mean) = peer.mean_ns()
            {
                self.scratch.push(mean);
            }
        }
        let qualified = self.scratch.len();
        if qualified < self.config.min_peers {
            return None;
        }
        self.scratch.sort_unstable();
        let median_ns = sorted_median(&self.scratch)?;
        for value in &mut self.scratch {
            *value = value.abs_diff(median_ns);
        }
        self.scratch.sort_unstable();
        let mad_ns = sorted_median(&self.scratch).unwrap_or(0);
        Some((qualified, median_ns, mad_ns))
    }

    fn apply_grades(&mut self, median_ns: u64) -> (usize, usize) {
        let mut suspect = 0usize;
        let mut drain = 0usize;
        let min_samples = u64::from(self.config.min_samples);
        for peer in &mut self.peers {
            if peer.samples >= min_samples
                && let Some(mean_ns) = peer.mean_ns()
            {
                peer.phase = transition_phase(peer.phase, mean_ns, median_ns, &self.config);
            }
            peer.reset_window();
            match peer.phase.grade() {
                FailSlowGrade::Healthy => {}
                FailSlowGrade::Suspect => suspect = suspect.saturating_add(1),
                FailSlowGrade::Drain => drain = drain.saturating_add(1),
            }
        }
        (suspect, drain)
    }

    fn reset_all_windows(&mut self) {
        for peer in &mut self.peers {
            peer.reset_window();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn anchor() -> Instant {
        hyper_sim::Anchor::new().instant(0).unwrap()
    }

    fn test_config() -> FailSlowConfig {
        FailSlowConfig {
            window: Duration::from_secs(5),
            slow_ratio: (3, 1),
            stay_ratio: (3, 2),
            consecutive_windows: 3,
            min_samples: 3,
            min_peers: 3,
            max_peers: 8,
        }
    }

    fn feed_window(grader: &mut FailSlowGrader, latencies: &[(u64, Duration)], now: Instant) {
        for &(peer, lat) in latencies {
            for _ in 0..3 {
                grader.record(peer, lat, now).unwrap();
            }
        }
    }

    #[test]
    fn rejects_invalid_configs_and_enforces_peer_limit() {
        let t0 = anchor();
        let base = test_config();
        assert_eq!(
            FailSlowGrader::new(
                FailSlowConfig {
                    window: Duration::ZERO,
                    ..base
                },
                t0
            ),
            Err(FailSlowError::ZeroWindow)
        );
        assert_eq!(
            FailSlowGrader::new(
                FailSlowConfig {
                    slow_ratio: (3, 0),
                    ..base
                },
                t0
            ),
            Err(FailSlowError::ZeroDenominator)
        );
        assert_eq!(
            FailSlowGrader::new(
                FailSlowConfig {
                    slow_ratio: (1, 1),
                    ..base
                },
                t0
            ),
            Err(FailSlowError::InvalidRatio)
        );
        assert_eq!(
            FailSlowGrader::new(
                FailSlowConfig {
                    stay_ratio: (4, 1),
                    ..base
                },
                t0
            ),
            Err(FailSlowError::InvalidRatio)
        );
        assert_eq!(
            FailSlowGrader::new(
                FailSlowConfig {
                    min_peers: 2,
                    ..base
                },
                t0
            ),
            Err(FailSlowError::InsufficientMinPeers)
        );
        assert_eq!(
            FailSlowGrader::new(
                FailSlowConfig {
                    max_peers: 2,
                    ..base
                },
                t0
            ),
            Err(FailSlowError::MaxPeersBelowMin)
        );

        let mut bounded = FailSlowGrader::new(
            FailSlowConfig {
                max_peers: 3,
                ..base
            },
            t0,
        )
        .unwrap();
        bounded.record(1, Duration::from_millis(10), t0).unwrap();
        bounded.record(2, Duration::from_millis(10), t0).unwrap();
        bounded.record(3, Duration::from_millis(10), t0).unwrap();
        assert_eq!(
            bounded.record(4, Duration::from_millis(10), t0),
            Err(FailSlowError::PeerLimitReached)
        );
        assert!(bounded.remove_peer(2));
        bounded.record(4, Duration::from_millis(10), t0).unwrap();
        assert_eq!(bounded.tracked_peers(), 3);
    }

    #[test]
    fn outlier_slow_peer_escalates_healthy_suspect_drain_and_recovers() {
        let t0 = anchor();
        let cfg = test_config();
        let mut grader = FailSlowGrader::new(cfg, t0).unwrap();
        let w = cfg.window;

        // Window 0: all peers healthy at ~10ms.
        feed_window(
            &mut grader,
            &[
                (1, Duration::from_millis(10)),
                (2, Duration::from_millis(10)),
                (3, Duration::from_millis(10)),
                (4, Duration::from_millis(10)),
            ],
            t0 + Duration::from_secs(1),
        );
        let s0 = grader.evaluate(t0 + w).unwrap();
        assert_eq!(s0.peer_median_ns, 10_000_000);
        assert_eq!((s0.suspect, s0.drain), (0, 0));
        assert_eq!(grader.grade(4), Some(FailSlowGrade::Healthy));

        // Window 1: peer 4 degrades to 50ms (5x median > 3x slow_ratio) -> Suspect.
        feed_window(
            &mut grader,
            &[
                (1, Duration::from_millis(10)),
                (2, Duration::from_millis(10)),
                (3, Duration::from_millis(10)),
                (4, Duration::from_millis(50)),
            ],
            t0 + w + Duration::from_secs(1),
        );
        let s1 = grader.evaluate(t0 + w * 2).unwrap();
        assert_eq!((s1.suspect, s1.drain), (1, 0));
        assert_eq!(grader.grade(4), Some(FailSlowGrade::Suspect));
        assert_eq!(grader.grade(1), Some(FailSlowGrade::Healthy));

        // Window 2: peer 4 at 20ms (2x median > 1.5x stay_ratio) -> remains Suspect (2nd window).
        feed_window(
            &mut grader,
            &[
                (1, Duration::from_millis(10)),
                (2, Duration::from_millis(10)),
                (3, Duration::from_millis(10)),
                (4, Duration::from_millis(20)),
            ],
            t0 + w * 2 + Duration::from_secs(1),
        );
        let s2 = grader.evaluate(t0 + w * 3).unwrap();
        assert_eq!((s2.suspect, s2.drain), (1, 0));
        assert_eq!(grader.grade(4), Some(FailSlowGrade::Suspect));

        // Window 3: 3rd consecutive slow window -> Drain.
        feed_window(
            &mut grader,
            &[
                (1, Duration::from_millis(10)),
                (2, Duration::from_millis(10)),
                (3, Duration::from_millis(10)),
                (4, Duration::from_millis(20)),
            ],
            t0 + w * 3 + Duration::from_secs(1),
        );
        let s3 = grader.evaluate(t0 + w * 4).unwrap();
        assert_eq!((s3.suspect, s3.drain), (0, 1));
        assert_eq!(grader.grade(4), Some(FailSlowGrade::Drain));

        // Recovery: peer 4 returns to 12ms (1.2x <= 1.5x stay_ratio) for 3 consecutive windows.
        for step in 4..7u32 {
            feed_window(
                &mut grader,
                &[
                    (1, Duration::from_millis(10)),
                    (2, Duration::from_millis(10)),
                    (3, Duration::from_millis(10)),
                    (4, Duration::from_millis(12)),
                ],
                t0 + w * step + Duration::from_secs(1),
            );
            let _ = grader.evaluate(t0 + w * (step + 1)).unwrap();
            let expected = if step < 6 {
                FailSlowGrade::Drain
            } else {
                FailSlowGrade::Healthy
            };
            assert_eq!(grader.grade(4), Some(expected), "step={step}");
        }
    }

    #[test]
    fn uniform_fleet_slowdown_keeps_every_peer_healthy() {
        let t0 = anchor();
        let cfg = test_config();
        let mut grader = FailSlowGrader::new(cfg, t0).unwrap();
        let w = cfg.window;

        // Baseline: 5 peers at 10ms, then fleet-wide 20x slowdown to 200ms across 6 windows.
        for step in 0..6u32 {
            let lat = if step == 0 {
                Duration::from_millis(10)
            } else {
                Duration::from_millis(200)
            };
            feed_window(
                &mut grader,
                &[(1, lat), (2, lat), (3, lat), (4, lat), (5, lat)],
                t0 + w * step + Duration::from_secs(1),
            );
            let summary = grader.evaluate(t0 + w * (step + 1)).unwrap();
            assert_eq!(summary.suspect, 0);
            assert_eq!(summary.drain, 0);
            for peer in 1..=5 {
                assert_eq!(grader.grade(peer), Some(FailSlowGrade::Healthy));
            }
        }
        assert_eq!(grader.last_summary().unwrap().peer_median_ns, 200_000_000);
    }

    #[test]
    fn sparse_samples_and_insufficient_peers_preserve_grades() {
        let t0 = anchor();
        let cfg = test_config();
        let mut grader = FailSlowGrader::new(cfg, t0).unwrap();
        let w = cfg.window;

        // Only 2 peers have min_samples -> peer median cannot be trusted, returns None.
        feed_window(
            &mut grader,
            &[
                (1, Duration::from_millis(10)),
                (2, Duration::from_millis(500)),
            ],
            t0 + Duration::from_secs(1),
        );
        assert_eq!(grader.evaluate(t0 + w), None);
        assert_eq!(grader.grade(2), Some(FailSlowGrade::Healthy));

        // Recording past window end automatically rolls and evaluates the completed window.
        feed_window(
            &mut grader,
            &[
                (1, Duration::from_millis(10)),
                (2, Duration::from_millis(10)),
                (3, Duration::from_millis(80)),
            ],
            t0 + w + Duration::from_secs(1),
        );
        grader
            .record(1, Duration::from_millis(10), t0 + w * 2)
            .unwrap();
        assert_eq!(grader.grade(3), Some(FailSlowGrade::Suspect));
    }

    #[test]
    fn transient_suspect_clears_immediately_and_flapping_drain_resets_recovery() {
        let t0 = anchor();
        let cfg = test_config();
        let mut grader = FailSlowGrader::new(cfg, t0).unwrap();
        let w = cfg.window;
        let peers_cap = grader.peers.capacity();
        let scratch_cap = grader.scratch.capacity();

        // Single slow window -> Suspect, followed by one healthy window -> immediately Healthy.
        feed_window(
            &mut grader,
            &[
                (1, Duration::from_millis(10)),
                (2, Duration::from_millis(10)),
                (3, Duration::from_millis(50)),
            ],
            t0 + Duration::from_secs(1),
        );
        grader.evaluate(t0 + w).unwrap();
        assert_eq!(grader.grade(3), Some(FailSlowGrade::Suspect));

        feed_window(
            &mut grader,
            &[
                (1, Duration::from_millis(10)),
                (2, Duration::from_millis(10)),
                (3, Duration::from_millis(12)),
            ],
            t0 + w + Duration::from_secs(1),
        );
        grader.evaluate(t0 + w * 2).unwrap();
        assert_eq!(grader.grade(3), Some(FailSlowGrade::Healthy));

        // Drive peer 3 into Drain (3 slow windows).
        for step in 2..5u32 {
            feed_window(
                &mut grader,
                &[
                    (1, Duration::from_millis(10)),
                    (2, Duration::from_millis(10)),
                    (3, Duration::MAX),
                ],
                t0 + w * step + Duration::from_secs(1),
            );
            grader.evaluate(t0 + w * (step + 1)).unwrap();
        }
        assert_eq!(grader.grade(3), Some(FailSlowGrade::Drain));

        // 2 healthy windows then 1 slow window resets healthy streak (must stay Drain).
        for step in 5..7u32 {
            feed_window(
                &mut grader,
                &[
                    (1, Duration::from_millis(10)),
                    (2, Duration::from_millis(10)),
                    (3, Duration::from_millis(10)),
                ],
                t0 + w * step + Duration::from_secs(1),
            );
            grader.evaluate(t0 + w * (step + 1)).unwrap();
            assert_eq!(grader.grade(3), Some(FailSlowGrade::Drain));
        }
        feed_window(
            &mut grader,
            &[
                (1, Duration::from_millis(10)),
                (2, Duration::from_millis(10)),
                (3, Duration::from_millis(40)),
            ],
            t0 + w * 7 + Duration::from_secs(1),
        );
        grader.evaluate(t0 + w * 8).unwrap();
        assert_eq!(grader.grade(3), Some(FailSlowGrade::Drain));

        // Still needs 3 full fresh healthy windows after the flap.
        for step in 8..11u32 {
            feed_window(
                &mut grader,
                &[
                    (1, Duration::from_millis(10)),
                    (2, Duration::from_millis(10)),
                    (3, Duration::from_millis(10)),
                ],
                t0 + w * step + Duration::from_secs(1),
            );
            grader.evaluate(t0 + w * (step + 1)).unwrap();
        }
        assert_eq!(grader.grade(3), Some(FailSlowGrade::Healthy));

        // Zero reallocations across all recorded windows.
        assert_eq!(grader.peers.capacity(), peers_cap);
        assert_eq!(grader.scratch.capacity(), scratch_cap);
    }

    #[test]
    fn zero_median_baseline_never_triggers_false_suspect_or_drain() {
        let t0 = anchor();
        let w = Duration::from_secs(5);
        let cfg = FailSlowConfig {
            window: w,
            slow_ratio: (3, 1),
            stay_ratio: (2, 1),
            consecutive_windows: 2,
            min_samples: 2,
            min_peers: 3,
            max_peers: 4,
        };
        let mut grader = FailSlowGrader::new(cfg, t0).unwrap();

        // Both [0ns, 0ns, 1ns] and [0ns, 0ns, 1ms] have peer_median_ns == 0: zero false transitions!
        let cases = [
            Duration::from_nanos(1),
            Duration::from_nanos(1),
            Duration::from_millis(1),
            Duration::from_millis(1),
        ];
        for (step, third_latency) in cases.into_iter().enumerate() {
            let start = t0 + w * u32::try_from(step).unwrap();
            feed_window(
                &mut grader,
                &[(1, Duration::ZERO), (2, Duration::ZERO), (3, third_latency)],
                start + Duration::from_secs(1),
            );
            let summary = grader.evaluate(start + w).unwrap();
            assert_eq!(summary.peer_median_ns, 0);
            assert_eq!(summary.suspect, 0);
            assert_eq!(summary.drain, 0);
            for peer in 1..=3 {
                assert_eq!(grader.grade(peer), Some(FailSlowGrade::Healthy));
            }
        }
    }
}
