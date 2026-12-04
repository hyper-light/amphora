//! Retry-storm containment primitives: a sans-io, zero-allocation [`RetryBudget`] and a per-peer
//! [`CircuitBreaker`].
//!
//! Neither type allocates, locks, or reads a host clock; every decision is driven strictly by the
//! caller's `now: Instant` and caller-configured bounds (Google SRE, *Site Reliability
//! Engineering*, ch. 22 "Addressing Cascading Failures"; RFC 9002 §6.2.1 exponential backoff).

use std::fmt;
use std::time::{Duration, Instant};

use crate::backoff::decorrelated_jitter;

/// Binary exponential open-duration multiplier when a half-open recovery probe fails
/// (RFC 9002 §6.2.1 doubles probe backoff on consecutive timeouts).
const OPEN_BACKOFF_FACTOR: u32 = 2;

/// Why a [`RetryBudgetConfig`] could not be validated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryBudgetError {
    /// `ratio.1` (the denominator) was zero.
    ZeroDenominator,
    /// `reserve` exceeded `capacity`.
    ReserveExceedsCapacity,
}

impl fmt::Display for RetryBudgetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ZeroDenominator => "retry budget ratio denominator must be nonzero",
            Self::ReserveExceedsCapacity => "retry budget reserve must not exceed capacity",
        })
    }
}

impl std::error::Error for RetryBudgetError {}

/// Why [`RetryBudget::try_retry`] refused a retry attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryRefusal {
    /// No full retry token is currently available in the budget.
    BudgetExhausted,
}

impl fmt::Display for RetryRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("retry budget exhausted")
    }
}

impl std::error::Error for RetryRefusal {}

/// Caller-supplied bounds for a [`RetryBudget`].
///
/// Every policy parameter is explicit so no arbitrary magic number lives in `hyper-timing`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryBudgetConfig {
    /// Retry credit earned per fresh (non-retry) attempt, as `(numerator, denominator)`
    /// (for example `(1, 5)` grants one retry per five fresh attempts). `denominator` must be
    /// nonzero; a zero `numerator` permits only the configured `reserve`.
    pub ratio: (u64, u64),
    /// Minimum retry tokens maintained over each `window` (and the initial token floor), so
    /// low-rate traffic is not starved of retries when `requests * ratio < 1`.
    pub reserve: u64,
    /// Maximum retry tokens banked at once, bounding initial burst amplification at the onset of
    /// an outage. Must be at least `reserve`.
    pub capacity: u64,
    /// Duration over which the `reserve` floor replenishes by caller time alone. Set to
    /// [`Duration::ZERO`] to disable time-based reserve replenishment and account strictly by
    /// request/retry ratio plus the initial reserve.
    pub window: Duration,
}

/// Sans-io, lock-free, allocation-free token-bucket retry limiter.
///
/// Each fresh attempt ([`Self::record_request`]) credits `ratio.0 / ratio.1` retry tokens up to
/// `capacity`. Each retry ([`Self::try_retry`]) consumes one whole retry token. When tokens drop
/// below `reserve`, wall-clock time passed via `now` replenishes tokens at `reserve / window`
/// strictly up to `reserve` (never past `reserve`), ensuring low-rate traffic keeps its reserve
/// while high-rate error storms remain bounded by `ratio`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryBudget {
    config: RetryBudgetConfig,
    /// Current balance in sub-tokens (one whole retry token equals `config.ratio.1` sub-tokens).
    tokens_scaled: u128,
    /// Remainder carried across fractional time-based reserve refills, modulo `window.as_nanos()`.
    reserve_rem: u128,
    last_refill: Instant,
    requests: u64,
    admitted: u64,
    refused: u64,
}

/// Computes `((elapsed * rate) + rem) / window` and its remainder without overflowing `u128`.
fn refill_quotient_rem(elapsed: u128, rate: u128, rem: u128, window: u128) -> (u128, u128) {
    if let Some(num) = elapsed.checked_mul(rate).and_then(|p| p.checked_add(rem)) {
        let q = num.checked_div(window).unwrap_or(0);
        let r = num.checked_rem(window).unwrap_or(0);
        return (q, r);
    }
    let mut e = elapsed;
    let mut w = window;
    for _ in 0..u128::BITS {
        if w <= 1 || e.checked_mul(rate).is_some() {
            break;
        }
        e = e.checked_shr(1).unwrap_or(0);
        w = w.checked_shr(1).unwrap_or(1).max(1);
    }
    let num = e.saturating_mul(rate);
    (num.checked_div(w).unwrap_or(0), 0)
}

impl RetryBudget {
    /// Creates a new [`RetryBudget`] initialized at `now` with `config.reserve` tokens.
    pub fn new(config: RetryBudgetConfig, now: Instant) -> Result<Self, RetryBudgetError> {
        if config.ratio.1 == 0 {
            return Err(RetryBudgetError::ZeroDenominator);
        }
        if config.reserve > config.capacity {
            return Err(RetryBudgetError::ReserveExceedsCapacity);
        }
        let scale = u128::from(config.ratio.1);
        let initial = u128::from(config.reserve).saturating_mul(scale);
        Ok(Self {
            config,
            tokens_scaled: initial,
            reserve_rem: 0,
            last_refill: now,
            requests: 0,
            admitted: 0,
            refused: 0,
        })
    }

    /// Returns the configuration this budget enforces.
    pub const fn config(&self) -> RetryBudgetConfig {
        self.config
    }

    /// Whole retry tokens available at `now`, including any pending time-based reserve refill.
    pub fn available(&self, now: Instant) -> u64 {
        let mut copy = *self;
        copy.refill_reserve(now);
        let whole = copy.tokens_scaled.checked_div(copy.scale()).unwrap_or(0);
        u64::try_from(whole).unwrap_or(u64::MAX)
    }

    /// Total fresh attempts recorded via [`Self::record_request`].
    pub const fn requests(&self) -> u64 {
        self.requests
    }

    /// Total retries admitted via [`Self::try_retry`].
    pub const fn admitted(&self) -> u64 {
        self.admitted
    }

    /// Total retries refused via [`Self::try_retry`].
    pub const fn refused(&self) -> u64 {
        self.refused
    }

    /// Records one fresh (non-retry) attempt at `now`, crediting `ratio.0 / ratio.1` retry
    /// tokens up to `capacity`.
    pub fn record_request(&mut self, now: Instant) {
        self.refill_reserve(now);
        self.requests = self.requests.saturating_add(1);
        let deposit = u128::from(self.config.ratio.0);
        let cap = self.capacity_scaled();
        self.tokens_scaled = self.tokens_scaled.saturating_add(deposit).min(cap);
    }

    /// Attempts to consume one retry token at `now`.
    pub fn try_retry(&mut self, now: Instant) -> Result<(), RetryRefusal> {
        self.refill_reserve(now);
        let cost = self.scale();
        if let Some(left) = self.tokens_scaled.checked_sub(cost) {
            self.tokens_scaled = left;
            self.admitted = self.admitted.saturating_add(1);
            Ok(())
        } else {
            self.refused = self.refused.saturating_add(1);
            Err(RetryRefusal::BudgetExhausted)
        }
    }

    fn scale(&self) -> u128 {
        u128::from(self.config.ratio.1)
    }

    fn reserve_scaled(&self) -> u128 {
        u128::from(self.config.reserve).saturating_mul(self.scale())
    }

    fn capacity_scaled(&self) -> u128 {
        u128::from(self.config.capacity).saturating_mul(self.scale())
    }

    fn refill_reserve(&mut self, now: Instant) {
        if now <= self.last_refill {
            return;
        }
        let elapsed = now.saturating_duration_since(self.last_refill);
        self.last_refill = now;
        let reserve = self.reserve_scaled();
        if self.config.window.is_zero() || self.tokens_scaled >= reserve {
            self.reserve_rem = 0;
            return;
        }
        if elapsed >= self.config.window {
            self.tokens_scaled = reserve;
            self.reserve_rem = 0;
            return;
        }
        let window_ns = self.config.window.as_nanos();
        let (added, rem) =
            refill_quotient_rem(elapsed.as_nanos(), reserve, self.reserve_rem, window_ns);
        self.tokens_scaled = self.tokens_scaled.saturating_add(added).min(reserve);
        self.reserve_rem = if self.tokens_scaled >= reserve {
            0
        } else {
            rem
        };
    }
}

/// Why a [`CircuitBreakerConfig`] could not be validated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CircuitBreakerError {
    /// `failure_threshold` was zero.
    ZeroFailureThreshold,
    /// `half_open_probes` was zero.
    ZeroHalfOpenProbes,
    /// `recovery_threshold` was zero.
    ZeroRecoveryThreshold,
    /// `open_base` was zero.
    ZeroOpenBase,
    /// `open_cap` was smaller than `open_base`.
    CapBelowBase,
}

impl fmt::Display for CircuitBreakerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ZeroFailureThreshold => "circuit breaker failure threshold must be nonzero",
            Self::ZeroHalfOpenProbes => "circuit breaker half-open probe limit must be nonzero",
            Self::ZeroRecoveryThreshold => "circuit breaker recovery threshold must be nonzero",
            Self::ZeroOpenBase => "circuit breaker open base duration must be nonzero",
            Self::CapBelowBase => "circuit breaker open cap must be at least open base",
        })
    }
}

impl std::error::Error for CircuitBreakerError {}

/// Observable state of a [`CircuitBreaker`] at a given `now`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BreakerState {
    /// Normal operation: attempts are admitted and consecutive failures count toward opening.
    Closed,
    /// Tripped: attempts are refused until `until`.
    Open {
        /// Instant at which the open cooldown expires and probing may resume.
        until: Instant,
    },
    /// Recovery probing: up to `half_open_probes` concurrent probes are admitted.
    HalfOpen {
        /// Probes currently in flight.
        in_flight: u32,
        /// Consecutive successful probes recorded in this half-open cycle.
        successes: u32,
    },
}

/// Why [`CircuitBreaker::allow`] refused an attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BreakerRefusal {
    /// The breaker is open until `retry_at`.
    Open {
        /// When the open cooldown expires and a recovery probe may be sent.
        retry_at: Instant,
        /// Remaining wait until `retry_at` from the caller's `now`.
        remaining: Duration,
    },
    /// The breaker is half-open and every configured recovery probe slot is in flight.
    ProbeLimitReached {
        /// Number of probes currently in flight.
        in_flight: u32,
    },
}

impl fmt::Display for BreakerRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open { remaining, .. } => {
                write!(f, "circuit breaker open ({remaining:?} remaining)")
            }
            Self::ProbeLimitReached { in_flight } => {
                write!(
                    f,
                    "circuit breaker half-open probe limit reached ({in_flight} in flight)"
                )
            }
        }
    }
}

impl std::error::Error for BreakerRefusal {}

/// Caller-supplied thresholds for a per-peer [`CircuitBreaker`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CircuitBreakerConfig {
    /// Consecutive failures in [`BreakerState::Closed`] that trip the breaker open (`>= 1`).
    pub failure_threshold: u32,
    /// Maximum concurrent probes permitted while [`BreakerState::HalfOpen`] (`>= 1`).
    pub half_open_probes: u32,
    /// Successful probes required in [`BreakerState::HalfOpen`] to close the breaker (`>= 1`).
    pub recovery_threshold: u32,
    /// Initial open cooldown derived by the caller (e.g. from measured RTT / peer recovery).
    pub open_base: Duration,
    /// Maximum open cooldown across repeated failed recovery probes (`>= open_base`).
    pub open_cap: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Closed { failures: u32 },
    Open { until: Instant },
    HalfOpen { in_flight: u32, successes: u32 },
}

/// Per-peer sans-io circuit breaker (`Closed -> Open -> HalfOpen`).
///
/// Driven strictly by caller-passed `now: Instant` with zero heap allocations, zero locks, and
/// bounded exponential or jittered open backoff across repeated probe failures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CircuitBreaker {
    config: CircuitBreakerConfig,
    phase: Phase,
    last_open_delay: Option<Duration>,
    trips: u64,
}

impl CircuitBreaker {
    /// Creates a closed [`CircuitBreaker`] after validating `config`.
    pub fn new(config: CircuitBreakerConfig) -> Result<Self, CircuitBreakerError> {
        if config.failure_threshold == 0 {
            return Err(CircuitBreakerError::ZeroFailureThreshold);
        }
        if config.half_open_probes == 0 {
            return Err(CircuitBreakerError::ZeroHalfOpenProbes);
        }
        if config.recovery_threshold == 0 {
            return Err(CircuitBreakerError::ZeroRecoveryThreshold);
        }
        if config.open_base.is_zero() {
            return Err(CircuitBreakerError::ZeroOpenBase);
        }
        if config.open_cap < config.open_base {
            return Err(CircuitBreakerError::CapBelowBase);
        }
        Ok(Self {
            config,
            phase: Phase::Closed { failures: 0 },
            last_open_delay: None,
            trips: 0,
        })
    }

    /// Returns the configuration this breaker enforces.
    pub const fn config(&self) -> CircuitBreakerConfig {
        self.config
    }

    /// Observable breaker state at `now`. An expired `Open` cooldown reports [`BreakerState::HalfOpen`].
    pub fn state(&self, now: Instant) -> BreakerState {
        match self.phase {
            Phase::Closed { .. } => BreakerState::Closed,
            Phase::Open { until } if now >= until => BreakerState::HalfOpen {
                in_flight: 0,
                successes: 0,
            },
            Phase::Open { until } => BreakerState::Open { until },
            Phase::HalfOpen {
                in_flight,
                successes,
            } => BreakerState::HalfOpen {
                in_flight,
                successes,
            },
        }
    }

    /// Consecutive failures recorded in the current `Closed` streak (zero when `Open`/`HalfOpen`).
    pub const fn consecutive_failures(&self) -> u32 {
        match self.phase {
            Phase::Closed { failures } => failures,
            Phase::Open { .. } | Phase::HalfOpen { .. } => 0,
        }
    }

    /// Total number of times this breaker has tripped into [`BreakerState::Open`].
    pub const fn trips(&self) -> u64 {
        self.trips
    }

    /// Checks whether a request may be sent to this peer at `now`.
    ///
    /// When an [`BreakerState::Open`] cooldown has expired (`now >= until`), transitions into
    /// [`BreakerState::HalfOpen`] and admits the caller as the first recovery probe.
    pub fn allow(&mut self, now: Instant) -> Result<(), BreakerRefusal> {
        match self.phase {
            Phase::Closed { .. } => Ok(()),
            Phase::Open { until } if now < until => Err(BreakerRefusal::Open {
                retry_at: until,
                remaining: until.saturating_duration_since(now),
            }),
            Phase::Open { .. } => {
                self.phase = Phase::HalfOpen {
                    in_flight: 1,
                    successes: 0,
                };
                Ok(())
            }
            Phase::HalfOpen {
                in_flight,
                successes,
            } => {
                if in_flight >= self.config.half_open_probes {
                    return Err(BreakerRefusal::ProbeLimitReached { in_flight });
                }
                self.phase = Phase::HalfOpen {
                    in_flight: in_flight.saturating_add(1),
                    successes,
                };
                Ok(())
            }
        }
    }

    /// Records a successful outcome from the peer.
    ///
    /// In `Closed`, resets the consecutive failure counter. In `HalfOpen`, decrements in-flight
    /// probes and closes the breaker once `recovery_threshold` successes are reached.
    pub fn on_success(&mut self) {
        match self.phase {
            Phase::Closed { .. } => {
                self.phase = Phase::Closed { failures: 0 };
            }
            Phase::Open { .. } => {}
            Phase::HalfOpen {
                in_flight,
                successes,
            } => {
                let next_successes = successes.saturating_add(1);
                if next_successes >= self.config.recovery_threshold {
                    self.phase = Phase::Closed { failures: 0 };
                    self.last_open_delay = None;
                } else {
                    self.phase = Phase::HalfOpen {
                        in_flight: in_flight.saturating_sub(1),
                        successes: next_successes,
                    };
                }
            }
        }
    }

    /// Releases an in-flight `HalfOpen` probe slot when the caller cancels locally before
    /// observing a peer outcome.
    pub fn on_cancel(&mut self) {
        if let Phase::HalfOpen {
            in_flight,
            successes,
        } = self.phase
        {
            self.phase = Phase::HalfOpen {
                in_flight: in_flight.saturating_sub(1),
                successes,
            };
        }
    }

    /// Records a failure at `now`, tripping to `Open` with deterministic exponential open backoff
    /// bounded by `open_cap` on repeated half-open probe failures.
    pub fn on_failure(&mut self, now: Instant) {
        let delay = self.next_open_delay(None);
        self.apply_failure(now, delay);
    }

    /// Records a failure at `now`, tripping to `Open` with decorrelated-jitter open backoff
    /// bounded by `[open_base, open_cap]` using 64 random bits from `random`.
    pub fn on_failure_jittered(&mut self, now: Instant, random: u64) {
        let delay = self.next_open_delay(Some(random));
        self.apply_failure(now, delay);
    }

    /// Resets the breaker to a fresh [`BreakerState::Closed`] state (e.g. on peer replacement).
    pub fn reset(&mut self) {
        self.phase = Phase::Closed { failures: 0 };
        self.last_open_delay = None;
    }

    /// Updates the measured open-backoff bounds (`open_base..=open_cap`) without disturbing the
    /// breaker's current state.
    pub fn set_open_bounds(
        &mut self,
        open_base: Duration,
        open_cap: Duration,
    ) -> Result<(), CircuitBreakerError> {
        if open_base.is_zero() {
            return Err(CircuitBreakerError::ZeroOpenBase);
        }
        if open_cap < open_base {
            return Err(CircuitBreakerError::CapBelowBase);
        }
        self.config.open_base = open_base;
        self.config.open_cap = open_cap;
        if let Some(prev) = self.last_open_delay {
            self.last_open_delay = Some(prev.clamp(open_base, open_cap));
        }
        Ok(())
    }

    fn next_open_delay(&self, random: Option<u64>) -> Duration {
        let base = self.config.open_base;
        let cap = self.config.open_cap;
        match (self.last_open_delay, random) {
            (None, None) => base,
            (Some(prev), None) => prev.saturating_mul(OPEN_BACKOFF_FACTOR).min(cap),
            (prev, Some(bits)) => decorrelated_jitter(base, prev.unwrap_or(base), cap, bits),
        }
    }

    fn apply_failure(&mut self, now: Instant, delay: Duration) {
        match self.phase {
            Phase::Closed { failures } => {
                let next = failures.saturating_add(1);
                if next >= self.config.failure_threshold {
                    self.trip(now, delay);
                } else {
                    self.phase = Phase::Closed { failures: next };
                }
            }
            Phase::HalfOpen { .. } => self.trip(now, delay),
            Phase::Open { .. } => {}
        }
    }

    fn trip(&mut self, now: Instant, delay: Duration) {
        let until = saturating_add_instant(now, delay);
        self.phase = Phase::Open { until };
        self.last_open_delay = Some(delay);
        self.trips = self.trips.saturating_add(1);
    }
}

/// Adds `delay` to `now`, saturating toward the maximum representable [`Instant`] when
/// `now + delay` overflows the platform clock so extreme open cooldowns fail closed instead of
/// expiring immediately back to `now`.
fn saturating_add_instant(now: Instant, delay: Duration) -> Instant {
    if let Some(target) = now.checked_add(delay) {
        return target;
    }
    let mut best = now;
    let mut step = delay;
    while let Some(half) = step.checked_div(2) {
        if half.is_zero() {
            break;
        }
        step = half;
        if let Some(next) = best.checked_add(step) {
            best = next;
        }
    }
    best
}

#[cfg(test)]
mod tests {
    use super::*;

    fn anchor() -> Instant {
        hyper_sim::Anchor::new().instant(0).unwrap()
    }

    #[test]
    fn retry_budget_rejects_invalid_configs() {
        let t0 = anchor();
        assert_eq!(
            RetryBudget::new(
                RetryBudgetConfig {
                    ratio: (1, 0),
                    reserve: 1,
                    capacity: 5,
                    window: Duration::from_secs(10),
                },
                t0,
            ),
            Err(RetryBudgetError::ZeroDenominator)
        );
        assert_eq!(
            RetryBudget::new(
                RetryBudgetConfig {
                    ratio: (1, 5),
                    reserve: 10,
                    capacity: 5,
                    window: Duration::from_secs(10),
                },
                t0,
            ),
            Err(RetryBudgetError::ReserveExceedsCapacity)
        );
    }

    #[test]
    fn retry_budget_caps_amplification_under_error_storm() {
        let t0 = anchor();
        let config = RetryBudgetConfig {
            ratio: (1, 5), // 20% max steady-state retry amplification
            reserve: 5,
            capacity: 20,
            window: Duration::from_secs(10),
        };
        let mut budget = RetryBudget::new(config, t0).unwrap();

        // 1,000 fresh requests over 10s, 100% failing and each attempting 3 retries.
        let mut admitted = 0u64;
        let mut refused = 0u64;
        for i in 0..1_000u64 {
            let now = t0 + Duration::from_millis(i * 10);
            budget.record_request(now);
            for _ in 0..3 {
                match budget.try_retry(now) {
                    Ok(()) => admitted += 1,
                    Err(RetryRefusal::BudgetExhausted) => refused += 1,
                }
            }
        }
        assert_eq!(budget.requests(), 1_000);
        assert_eq!(budget.admitted(), admitted);
        assert_eq!(budget.refused(), refused);
        // 1,000 * 1/5 = 200 ratio tokens + 5 initial reserve + <= 5 window reserve refill = <= 210.
        // Without a budget, 3,000 retries would have been sent!
        assert!((200..=210).contains(&admitted), "admitted={admitted}");
        assert_eq!(admitted + refused, 3_000);
    }

    #[test]
    fn retry_budget_permits_healthy_retries_and_honors_low_rate_reserve() {
        let t0 = anchor();
        let config = RetryBudgetConfig {
            ratio: (1, 5),
            reserve: 3,
            capacity: 10,
            window: Duration::from_secs(6),
        };
        let mut budget = RetryBudget::new(config, t0).unwrap();

        // Initial reserve allows 3 retries immediately even with zero fresh requests.
        assert_eq!(budget.available(t0), 3);
        for _ in 0..3 {
            assert_eq!(budget.try_retry(t0), Ok(()));
        }
        assert_eq!(budget.try_retry(t0), Err(RetryRefusal::BudgetExhausted));

        // Low-QPS reserve replenishes over time (3 tokens per 6s = 1 token per 2s), capped at reserve=3.
        assert_eq!(budget.available(t0 + Duration::from_secs(2)), 1);
        assert_eq!(budget.available(t0 + Duration::from_secs(6)), 3);
        // Idle past a full window NEVER exceeds reserve (stays at 3, not capacity=10).
        assert_eq!(budget.available(t0 + Duration::from_secs(60)), 3);

        // Healthy traffic earns tokens up to capacity=10, allowing retries on transient failures.
        let t1 = t0 + Duration::from_secs(60);
        for _ in 0..100 {
            budget.record_request(t1);
        }
        assert_eq!(budget.available(t1), 10);
        for _ in 0..10 {
            assert_eq!(budget.try_retry(t1), Ok(()));
        }
        assert_eq!(budget.try_retry(t1), Err(RetryRefusal::BudgetExhausted));
    }

    #[test]
    fn retry_budget_zero_window_accounts_purely_by_ratio_and_initial_reserve() {
        let t0 = anchor();
        let config = RetryBudgetConfig {
            ratio: (1, 4),
            reserve: 2,
            capacity: 4,
            window: Duration::ZERO,
        };
        let mut budget = RetryBudget::new(config, t0).unwrap();
        assert_eq!(budget.try_retry(t0), Ok(()));
        assert_eq!(budget.try_retry(t0), Ok(()));
        assert_eq!(budget.try_retry(t0), Err(RetryRefusal::BudgetExhausted));
        // Advancing clock with window=0 does NOT add reserve tokens.
        let t1 = t0 + Duration::from_secs(3600);
        assert_eq!(budget.try_retry(t1), Err(RetryRefusal::BudgetExhausted));
        // Four fresh requests earn exactly one retry token.
        for _ in 0..4 {
            budget.record_request(t1);
        }
        assert_eq!(budget.try_retry(t1), Ok(()));
        assert_eq!(budget.try_retry(t1), Err(RetryRefusal::BudgetExhausted));
    }

    #[test]
    fn circuit_breaker_rejects_invalid_configs() {
        let base = CircuitBreakerConfig {
            failure_threshold: 3,
            half_open_probes: 1,
            recovery_threshold: 2,
            open_base: Duration::from_millis(100),
            open_cap: Duration::from_secs(5),
        };
        assert_eq!(
            CircuitBreaker::new(CircuitBreakerConfig {
                failure_threshold: 0,
                ..base
            }),
            Err(CircuitBreakerError::ZeroFailureThreshold)
        );
        assert_eq!(
            CircuitBreaker::new(CircuitBreakerConfig {
                half_open_probes: 0,
                ..base
            }),
            Err(CircuitBreakerError::ZeroHalfOpenProbes)
        );
        assert_eq!(
            CircuitBreaker::new(CircuitBreakerConfig {
                recovery_threshold: 0,
                ..base
            }),
            Err(CircuitBreakerError::ZeroRecoveryThreshold)
        );
        assert_eq!(
            CircuitBreaker::new(CircuitBreakerConfig {
                open_base: Duration::ZERO,
                ..base
            }),
            Err(CircuitBreakerError::ZeroOpenBase)
        );
        assert_eq!(
            CircuitBreaker::new(CircuitBreakerConfig {
                open_cap: Duration::from_millis(50),
                ..base
            }),
            Err(CircuitBreakerError::CapBelowBase)
        );
    }

    #[test]
    fn circuit_breaker_closed_open_half_open_closed_transitions() {
        let t0 = anchor();
        let mut cb = CircuitBreaker::new(CircuitBreakerConfig {
            failure_threshold: 3,
            half_open_probes: 1,
            recovery_threshold: 2,
            open_base: Duration::from_millis(200),
            open_cap: Duration::from_secs(2),
        })
        .unwrap();

        assert_eq!(cb.state(t0), BreakerState::Closed);
        assert_eq!(cb.allow(t0), Ok(()));

        // Two failures stay Closed; a success resets the failure streak.
        cb.on_failure(t0);
        cb.on_failure(t0);
        assert_eq!(cb.consecutive_failures(), 2);
        assert_eq!(cb.state(t0), BreakerState::Closed);
        cb.on_success();
        assert_eq!(cb.consecutive_failures(), 0);

        // Three consecutive failures trip Closed -> Open for open_base (200ms).
        cb.on_failure(t0);
        cb.on_failure(t0);
        cb.on_failure(t0);
        let until = t0 + Duration::from_millis(200);
        assert_eq!(cb.state(t0), BreakerState::Open { until });
        assert_eq!(cb.trips(), 1);
        assert_eq!(
            cb.allow(t0 + Duration::from_millis(50)),
            Err(BreakerRefusal::Open {
                retry_at: until,
                remaining: Duration::from_millis(150),
            })
        );

        // Once caller `now` reaches `until`, state observes HalfOpen and `allow` admits 1 probe.
        assert_eq!(
            cb.state(until),
            BreakerState::HalfOpen {
                in_flight: 0,
                successes: 0,
            }
        );
        assert_eq!(cb.allow(until), Ok(()));
        assert_eq!(
            cb.state(until),
            BreakerState::HalfOpen {
                in_flight: 1,
                successes: 0,
            }
        );
        // Second concurrent probe is refused by half_open_probes = 1.
        assert_eq!(
            cb.allow(until),
            Err(BreakerRefusal::ProbeLimitReached { in_flight: 1 })
        );

        // First probe succeeds -> stays HalfOpen (recovery_threshold = 2), frees probe slot.
        cb.on_success();
        assert_eq!(
            cb.state(until),
            BreakerState::HalfOpen {
                in_flight: 0,
                successes: 1,
            }
        );

        // Second probe admitted and succeeds -> HalfOpen -> Closed.
        assert_eq!(cb.allow(until), Ok(()));
        cb.on_success();
        assert_eq!(cb.state(until), BreakerState::Closed);
        assert_eq!(cb.consecutive_failures(), 0);
    }

    #[test]
    fn circuit_breaker_half_open_failure_reopens_with_backoff_and_cancel_releases_slot() {
        let t0 = anchor();
        let mut cb = CircuitBreaker::new(CircuitBreakerConfig {
            failure_threshold: 1,
            half_open_probes: 1,
            recovery_threshold: 1,
            open_base: Duration::from_millis(100),
            open_cap: Duration::from_millis(300),
        })
        .unwrap();

        // First trip: Open for 100ms.
        cb.on_failure(t0);
        let t1 = t0 + Duration::from_millis(100);
        assert_eq!(cb.state(t0), BreakerState::Open { until: t1 });

        // Admit probe and cancel locally -> slot is freed cleanly without tripping.
        assert_eq!(cb.allow(t1), Ok(()));
        assert_eq!(
            cb.allow(t1),
            Err(BreakerRefusal::ProbeLimitReached { in_flight: 1 })
        );
        cb.on_cancel();
        assert_eq!(cb.allow(t1), Ok(()));

        // Probe fails -> HalfOpen -> Open with doubled backoff (200ms).
        cb.on_failure(t1);
        let t2 = t1 + Duration::from_millis(200);
        assert_eq!(cb.state(t1), BreakerState::Open { until: t2 });
        assert_eq!(cb.trips(), 2);

        // Next probe fails -> capped at open_cap (300ms, not 400ms).
        assert_eq!(cb.allow(t2), Ok(()));
        cb.on_failure(t2);
        let t3 = t2 + Duration::from_millis(300);
        assert_eq!(cb.state(t2), BreakerState::Open { until: t3 });
        assert_eq!(cb.trips(), 3);

        // Recovering resets open backoff back to open_base on a subsequent trip.
        assert_eq!(cb.allow(t3), Ok(()));
        cb.on_success();
        assert_eq!(cb.state(t3), BreakerState::Closed);

        cb.on_failure(t3);
        assert_eq!(
            cb.state(t3),
            BreakerState::Open {
                until: t3 + Duration::from_millis(100),
            }
        );

        // Jittered trip stays strictly within [open_base, open_cap].
        let t4 = t3 + Duration::from_millis(100);
        assert_eq!(cb.allow(t4), Ok(()));
        cb.on_failure_jittered(t4, u64::MAX / 2);
        match cb.state(t4) {
            BreakerState::Open { until } => {
                let d = until.saturating_duration_since(t4);
                assert!(d >= Duration::from_millis(100) && d <= Duration::from_millis(300));
            }
            other => panic!("expected Open, got {other:?}"),
        }

        // Live measured open bounds update validates inputs and applies to subsequent trips.
        assert_eq!(
            cb.set_open_bounds(Duration::ZERO, Duration::from_secs(1)),
            Err(CircuitBreakerError::ZeroOpenBase)
        );
        assert_eq!(
            cb.set_open_bounds(Duration::from_secs(2), Duration::from_secs(1)),
            Err(CircuitBreakerError::CapBelowBase)
        );
        cb.set_open_bounds(Duration::from_millis(50), Duration::from_millis(150))
            .unwrap();
        cb.reset();
        assert_eq!(cb.state(t4), BreakerState::Closed);
        cb.on_failure(t4);
        assert_eq!(
            cb.state(t4),
            BreakerState::Open {
                until: t4 + Duration::from_millis(50),
            }
        );
    }

    #[test]
    fn retry_budget_lossless_fractional_refill_and_extreme_bounds() {
        let t0 = anchor();
        let mut budget = RetryBudget::new(
            RetryBudgetConfig {
                ratio: (0, 1),
                reserve: 5,
                capacity: 5,
                window: Duration::from_secs(10),
            },
            t0,
        )
        .unwrap();
        for _ in 0..5 {
            assert_eq!(budget.try_retry(t0), Ok(()));
        }
        assert_eq!(budget.available(t0), 0);

        // 2,000 tiny 1ms ticks (= 2s) replenish exactly 1 reserve token without rounding loss.
        for ms in 1..=2_000u64 {
            let now = t0 + Duration::from_millis(ms);
            budget.record_request(now);
        }
        assert_eq!(budget.available(t0 + Duration::from_millis(2_000)), 1);

        // Extreme configuration values never overflow or panic.
        let mut huge = RetryBudget::new(
            RetryBudgetConfig {
                ratio: (u64::MAX, u64::MAX),
                reserve: u64::MAX,
                capacity: u64::MAX,
                window: Duration::MAX,
            },
            t0,
        )
        .unwrap();
        assert_eq!(huge.try_retry(t0), Ok(()));
        huge.record_request(t0 + Duration::from_secs(1_000_000));
        assert!(huge.available(t0 + Duration::from_secs(1_000_000)) > 0);
    }

    #[test]
    fn circuit_breaker_duration_max_saturates_and_fails_closed() {
        let t0 = anchor();
        let mut cb = CircuitBreaker::new(CircuitBreakerConfig {
            failure_threshold: 1,
            half_open_probes: 1,
            recovery_threshold: 1,
            open_base: Duration::MAX,
            open_cap: Duration::MAX,
        })
        .unwrap();
        cb.on_failure(t0);
        match cb.state(t0) {
            BreakerState::Open { until } => {
                assert!(
                    until > t0,
                    "Duration::MAX open cooldown must saturate past now, not fail open"
                );
            }
            other => panic!("expected BreakerState::Open, got {other:?}"),
        }
        assert!(matches!(cb.allow(t0), Err(BreakerRefusal::Open { .. })));
    }
}
