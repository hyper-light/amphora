//! Jittered backoff and retry-after spacing so callers that failed together do not return
//! together (Marc Brooker, AWS Architecture Blog, "Exponential Backoff And Jitter", 2015).
//!
//! Every function here is pure, deterministic given its 64-bit random draw, allocation-free,
//! and overflow-free across the entire [`Duration`] range up to [`Duration::MAX`].

use std::time::Duration;

/// Nanoseconds in one second (SI definition).
const NANOS_PER_SEC: u128 = 1_000_000_000;
/// Bit width of a 64-bit uniform draw (`u64::BITS`).
const DRAW_BITS: u32 = u64::BITS;
/// Upper-bound expansion factor for decorrelated jitter
/// (`sleep = min(cap, random_between(base, sleep * 3))`; Marc Brooker, AWS Architecture Blog,
/// "Exponential Backoff And Jitter", 2015).
const DECORRELATED_FACTOR: u32 = 3;

/// Scales `span` uniformly by `random / 2^64` using exact 128-bit split-second arithmetic so no
/// intermediate overflows even when `span == Duration::MAX` and `random == u64::MAX`.
fn scale_duration(span: Duration, random: u64) -> Duration {
    let rand = u128::from(random);
    let secs_prod = u128::from(span.as_secs()).saturating_mul(rand);
    let q_secs = u64::try_from(secs_prod.checked_shr(DRAW_BITS).unwrap_or(0)).unwrap_or(u64::MAX);
    let r_secs = secs_prod & u128::from(u64::MAX);
    let nanos_num = r_secs
        .saturating_mul(NANOS_PER_SEC)
        .saturating_add(u128::from(span.subsec_nanos()).saturating_mul(rand));
    let total_nanos = nanos_num.checked_shr(DRAW_BITS).unwrap_or(0);
    let extra_secs =
        u64::try_from(total_nanos.checked_div(NANOS_PER_SEC).unwrap_or(0)).unwrap_or(0);
    let rem_nanos = u32::try_from(total_nanos.checked_rem(NANOS_PER_SEC).unwrap_or(0)).unwrap_or(0);
    Duration::new(q_secs.saturating_add(extra_secs), rem_nanos)
}

/// A pause spread by equal jitter (focal's F64; Marc Brooker, AWS Architecture Blog,
/// "Exponential Backoff And Jitter", 2015): drawn uniformly between half of `delay` and the
/// whole of it from `random`, sixty-four random bits.
///
/// Half the pause is kept whole because the pause has a meaning of its own (an unreachable peer
/// is not dialed again before its cooldown); the other half is the spread, so peers that lost one
/// node at once do not retry it in step.
pub fn spread(delay: Duration, random: u64) -> Duration {
    let half = delay.checked_div(2).unwrap_or(Duration::ZERO);
    half.saturating_add(scale_duration(half, random))
}

/// Decorrelated jitter backoff bounded by `cap` (Marc Brooker, AWS Architecture Blog,
/// "Exponential Backoff And Jitter", 2015): draws uniformly from `[base, min(cap, prev * 3)]`
/// using 64 random bits from `random`.
///
/// The upper bound is clamped to `cap` before drawing (rather than clamping after drawing) so
/// callers saturated at `cap` stay uniformly spread across `[base, cap]` instead of piling up
/// at `cap`. When `cap <= base`, returns `cap`.
pub fn decorrelated_jitter(base: Duration, prev: Duration, cap: Duration, random: u64) -> Duration {
    if cap <= base {
        return cap;
    }
    let ceiling = prev.saturating_mul(DECORRELATED_FACTOR).clamp(base, cap);
    let span = ceiling.saturating_sub(base);
    base.saturating_add(scale_duration(span, random))
}

/// Adds uniform positive jitter to a server-supplied `retry_after` pause, bounded by the caller's
/// measured `spread_bound` (for example, measured timer granularity `G` from [`crate::Lateness`]
/// or measured peer RTT from [`crate::ExchangeRtt`] / [`crate::PathRtt`]).
///
/// The returned duration is always at least `retry_after` (respecting the server's minimum wait)
/// and at most `retry_after.saturating_add(spread_bound)`, with zero arbitrary constants.
pub fn jitter_retry_after(retry_after: Duration, spread_bound: Duration, random: u64) -> Duration {
    retry_after.saturating_add(scale_duration(spread_bound, random))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spread_draws_uniformly_over_second_half() {
        let pause = Duration::from_millis(600);
        assert_eq!(spread(pause, 0), Duration::from_millis(300));
        let whole = spread(pause, u64::MAX);
        assert!(
            whole <= pause && whole >= pause - Duration::from_nanos(1),
            "{whole:?}"
        );
        let middle = spread(pause, u64::MAX / 2);
        assert!(
            middle >= Duration::from_millis(450) - Duration::from_nanos(1)
                && middle <= Duration::from_millis(450),
            "{middle:?}"
        );
        assert_eq!(spread(Duration::ZERO, u64::MAX), Duration::ZERO);
    }

    #[test]
    fn spread_extreme_inputs_never_overflow() {
        let half_max = Duration::MAX / 2;
        assert_eq!(spread(Duration::MAX, 0), half_max);
        let upper = spread(Duration::MAX, u64::MAX);
        assert!(upper >= half_max && upper <= Duration::MAX);
        let mid = spread(Duration::MAX, 1u64 << 63);
        assert!(mid >= half_max && mid <= upper);
        // Deterministic for identical inputs.
        assert_eq!(
            spread(Duration::MAX, 0xDEAD_BEEF),
            spread(Duration::MAX, 0xDEAD_BEEF)
        );
    }

    #[test]
    fn decorrelated_jitter_bounds_expansion_and_cap() {
        let base = Duration::from_millis(10);
        let cap = Duration::from_millis(100);

        // First step with prev = base draws in [10ms, 30ms].
        assert_eq!(decorrelated_jitter(base, base, cap, 0), base);
        let max_first = decorrelated_jitter(base, base, cap, u64::MAX);
        assert!(
            max_first <= Duration::from_millis(30)
                && max_first >= Duration::from_millis(30) - Duration::from_nanos(1),
            "{max_first:?}"
        );

        // Saturated prev = 50ms -> 3 * prev = 150ms > cap(100ms), stays uniform in [10ms, 100ms].
        let sat_low = decorrelated_jitter(base, Duration::from_millis(50), cap, 0);
        let sat_mid = decorrelated_jitter(base, Duration::from_millis(50), cap, 1u64 << 63);
        let sat_high = decorrelated_jitter(base, Duration::from_millis(50), cap, u64::MAX);
        assert_eq!(sat_low, base);
        assert_eq!(sat_mid, Duration::from_millis(55));
        assert!(sat_high <= cap && sat_high >= cap - Duration::from_nanos(1));

        // When cap < base, never exceeds cap.
        assert_eq!(
            decorrelated_jitter(
                Duration::from_millis(50),
                Duration::from_millis(50),
                base,
                u64::MAX
            ),
            base
        );

        // When prev < base, stays at base.
        assert_eq!(
            decorrelated_jitter(base, Duration::ZERO, cap, u64::MAX),
            base
        );
    }

    #[test]
    fn decorrelated_jitter_extreme_inputs_never_overflow() {
        assert_eq!(
            decorrelated_jitter(Duration::MAX, Duration::MAX, Duration::MAX, u64::MAX),
            Duration::MAX
        );
        let wide = decorrelated_jitter(Duration::ZERO, Duration::MAX, Duration::MAX, u64::MAX);
        assert!(wide <= Duration::MAX && wide > Duration::MAX / 2);
        assert_eq!(
            decorrelated_jitter(Duration::ZERO, Duration::ZERO, Duration::ZERO, u64::MAX),
            Duration::ZERO
        );
        assert_eq!(
            decorrelated_jitter(Duration::from_millis(1), Duration::MAX, Duration::MAX, 0),
            Duration::from_millis(1)
        );
    }

    #[test]
    fn jitter_retry_after_respects_floor_and_spread_bound() {
        let retry_after = Duration::from_millis(250);
        let measured_rtt = Duration::from_millis(40);

        assert_eq!(
            jitter_retry_after(retry_after, measured_rtt, 0),
            retry_after
        );
        assert_eq!(
            jitter_retry_after(retry_after, measured_rtt, 1u64 << 63),
            Duration::from_millis(270)
        );
        let high = jitter_retry_after(retry_after, measured_rtt, u64::MAX);
        assert!(
            high <= retry_after + measured_rtt
                && high >= retry_after + measured_rtt - Duration::from_nanos(1),
            "{high:?}"
        );
        assert_eq!(
            jitter_retry_after(retry_after, Duration::ZERO, u64::MAX),
            retry_after
        );
    }

    #[test]
    fn jitter_retry_after_extreme_inputs_never_overflow() {
        assert_eq!(
            jitter_retry_after(Duration::MAX, Duration::MAX, u64::MAX),
            Duration::MAX
        );
        assert_eq!(
            jitter_retry_after(Duration::MAX, Duration::from_millis(10), u64::MAX),
            Duration::MAX
        );
        let zero_base = jitter_retry_after(Duration::ZERO, Duration::MAX, u64::MAX);
        assert!(zero_base <= Duration::MAX);
        // Deterministic for identical inputs.
        assert_eq!(
            jitter_retry_after(Duration::from_secs(5), Duration::from_millis(12), 42),
            jitter_retry_after(Duration::from_secs(5), Duration::from_millis(12), 42)
        );
    }
}
