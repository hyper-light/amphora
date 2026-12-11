//! Adaptive look-while-paying spin-then-block state machine matching `hyper-rt`'s `park_cost.rs`
//! and `shm/ring.rs` (Karlin, Li, Manasse, Owicki, SOSP 1991; Smith, ISCA 1981; Wilks, 1941).
//!
//! Pure, `unsafe`-free arithmetic with zero picked constants: every spin budget and sample window
//! is derived from measured per-thread park/wake CPU cost and spread.

use crate::clock::{host_clock_ns, thread_cpu_now};

/// Wilks (1941): smallest sample whose maximum bounds the 95th percentile with 95% confidence
/// (`1 - 0.95^n >= 0.95` -> `n = 59`).
const MIN_SAMPLES: u64 = 59;

/// Two-sided 95% normal quantile in thousandths (`1.960`).
const Z_95_PERMILLE: u128 = 1960;

/// Stopping-rule interval width in thousandths (`10%`, matching `hyper-rt`).
const CONVERGED_WIDTH_PERMILLE: u64 = 100;

/// Format: fixed-point unit representing one sleep's worth of earned credit.
const SLEEP: u64 = 1 << 16;

/// Two sleeps' worth of earned credit (2-bit Smith saturating hysteresis: one outlier never flips
/// the mode; two consecutive late or fast waits do).
const MOST: u64 = SLEEP * 2;

fn sample_window(mean_ns: u64, sd_ns: u64) -> u64 {
    let half_width_permille = u128::from(CONVERGED_WIDTH_PERMILLE / 2).max(1);
    let spread = u128::from(sd_ns).saturating_mul(Z_95_PERMILLE);
    let scale = u128::from(mean_ns).saturating_mul(half_width_permille);
    if scale == 0 {
        return MIN_SAMPLES;
    }
    let ratio = spread.div_ceil(scale);
    u64::try_from(ratio.saturating_mul(ratio))
        .unwrap_or(u64::MAX)
        .max(MIN_SAMPLES)
}

fn window_shift(window: u64) -> u32 {
    let shift = window
        .saturating_sub(1)
        .checked_ilog2()
        .map_or(0, |bits| bits.saturating_add(1));
    shift.min(WakeEstimate::MAX_SHIFT)
}

/// Fixed-point exponentially weighted mean over `~2^shift` samples.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct WakeEstimate {
    scaled: u128,
    shift: u32,
}

impl WakeEstimate {
    const MAX_SHIFT: u32 = 63;

    fn new(prior_ns: u64, shift: u32) -> Self {
        let shift = shift.min(Self::MAX_SHIFT);
        Self {
            scaled: u128::from(prior_ns) << shift,
            shift,
        }
    }

    fn record(&mut self, value: u64) {
        self.scaled = self
            .scaled
            .saturating_sub(self.scaled >> self.shift)
            .saturating_add(u128::from(value));
    }

    fn mean_ns(&self) -> u64 {
        u64::try_from(self.scaled >> self.shift).unwrap_or(u64::MAX)
    }
}

/// Online mean of one CPU cost (park or doorbell kick), exact through [`MIN_SAMPLES`] and then
/// sampled once per derived window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParkCost {
    samples: u64,
    every: u64,
    unmeasured: u64,
    sum: u128,
    squares: u128,
    tracked: Option<WakeEstimate>,
}

impl ParkCost {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            samples: 0,
            every: 1,
            unmeasured: 0,
            sum: 0,
            squares: 0,
            tracked: None,
        }
    }

    /// Whether the upcoming operation should be timed via `thread_cpu_now()`.
    pub fn due(&mut self) -> bool {
        self.unmeasured = self.unmeasured.saturating_add(1);
        let due = self.unmeasured >= self.every;
        if due {
            self.unmeasured = 0;
        }
        due
    }

    /// Records one measured CPU cost.
    pub fn record(&mut self, cost: u64) {
        self.samples = self.samples.saturating_add(1);
        if let Some(estimate) = self.tracked.as_mut() {
            estimate.record(cost);
            return;
        }
        let v = u128::from(cost);
        self.sum = self.sum.saturating_add(v);
        self.squares = self.squares.saturating_add(v.saturating_mul(v));
        if self.samples >= MIN_SAMPLES
            && let Some((mean, sd)) = self.warm_mean_and_spread()
        {
            let window = sample_window(mean, sd);
            self.tracked = Some(WakeEstimate::new(mean, window_shift(window)));
            self.every = window;
        }
    }

    fn warm_mean_and_spread(&self) -> Option<(u64, u64)> {
        let count = u128::from(self.samples);
        let mean = self.sum.checked_div(count)?;
        let variance = self
            .squares
            .checked_div(count)?
            .saturating_sub(mean.saturating_mul(mean));
        Some((
            u64::try_from(mean).ok()?,
            u64::try_from(variance.isqrt()).ok()?,
        ))
    }

    #[must_use]
    pub fn mean_ns(&self) -> Option<u64> {
        match self.tracked {
            Some(estimate) => Some(estimate.mean_ns()),
            None => self
                .sum
                .checked_div(u128::from(self.samples))
                .and_then(|mean| u64::try_from(mean).ok()),
        }
    }
}

impl Default for ParkCost {
    fn default() -> Self {
        Self::new()
    }
}

/// Two-bit saturating hysteresis deciding whether spinning before parking has paid off.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Looking {
    earned: u64,
    ran_out_ns: Option<u64>,
}

impl Looking {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            earned: MOST,
            ran_out_ns: None,
        }
    }

    #[must_use]
    pub const fn pays(&self) -> bool {
        self.earned >= SLEEP
    }

    /// True when credit is already saturated at [`MOST`], so any fast answer (`after < sleep`)
    /// is a mathematical no-op (`(MOST + share).min(MOST) == MOST`).
    #[must_use]
    pub const fn is_max(&self) -> bool {
        self.earned >= MOST
    }

    pub fn answered(&mut self, sleep: u64, most: u64, after: u64) {
        let share = |part: u64| {
            part.saturating_mul(SLEEP)
                .checked_div(sleep)
                .unwrap_or(SLEEP)
        };
        self.earned = if after >= most {
            self.earned.saturating_sub(SLEEP)
        } else if let Some(saved) = sleep.checked_sub(after) {
            self.earned.saturating_add(share(saved)).min(MOST)
        } else {
            self.earned
                .saturating_sub(share(after.saturating_sub(sleep)))
        };
    }

    pub fn ran_out(&mut self, lasted_ns: u64) {
        self.ran_out_ns = Some(lasted_ns);
    }

    #[must_use]
    pub const fn lasts_ns(&self, spend: u64) -> Option<u64> {
        if cfg!(windows) {
            self.ran_out_ns
        } else {
            Some(spend)
        }
    }
}

impl Default for Looking {
    fn default() -> Self {
        Self::new()
    }
}

/// CPU budget spent during a spin look, in the same units as `ParkCost`.
#[derive(Clone, Copy, Debug)]
pub struct Spending {
    from: u64,
}

#[cfg(not(windows))]
impl Spending {
    #[must_use]
    pub const fn since(from_ns: u64) -> Option<Self> {
        Some(Self { from: from_ns })
    }

    #[must_use]
    pub const fn by(self, now_ns: u64) -> u64 {
        now_ns.saturating_sub(self.from)
    }
}

#[cfg(windows)]
impl Spending {
    #[must_use]
    pub fn since(_from_ns: u64) -> Option<Self> {
        thread_cpu_now().map(|from| Self { from })
    }

    #[must_use]
    pub fn by(self, _now_ns: u64) -> u64 {
        thread_cpu_now().map_or(u64::MAX, |now| now.saturating_sub(self.from))
    }
}

/// Runs `call` and records its thread CPU cost into `cost` when a measurement sample is due.
#[inline]
pub fn charged<T>(cost: &mut ParkCost, call: impl FnOnce() -> T) -> T {
    if !cost.due() {
        return call();
    }
    let before = thread_cpu_now();
    let done = call();
    if let (Some(before), Some(after)) = (before, thread_cpu_now()) {
        cost.record(after.saturating_sub(before));
    }
    done
}

/// Recorded start and budget of a wait that fell through to kernel parking.
#[derive(Clone, Copy, Debug)]
pub struct Wait {
    pub began_ns: u64,
    pub sleep: Option<u64>,
}

/// Peer's published doorbell timestamp pair (`SaidOffsets`).
#[derive(Clone, Copy, Debug)]
pub struct Rang {
    pub at_ns: u64,
    pub awake_ns: u64,
}

/// Per-endpoint learned CPU cost and look-while-paying state.
#[derive(Clone, Copy, Debug)]
pub struct Costs {
    pub sleep: ParkCost,
    pub bell: ParkCost,
    pub looking: Looking,
    pub awake_ns: u64,
    pub told: bool,
}

impl Default for Costs {
    fn default() -> Self {
        Self::new()
    }
}

impl Costs {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            sleep: ParkCost::new(),
            bell: ParkCost::new(),
            looking: Looking::new(),
            awake_ns: 0,
            told: false,
        }
    }

    /// Learned total CPU cost of a sleep+doorbell cycle, or `None` before the first sleep.
    #[must_use]
    pub fn sleep_window(&self) -> Option<u64> {
        self.sleep
            .mean_ns()
            .map(|own| own.saturating_add(self.bell.mean_ns().unwrap_or(0)))
    }

    /// Records a wait answered `after` units into a look window of `sleep`.
    pub fn answered(&mut self, sleep: u64, after: u64) {
        self.looking.answered(sleep, sleep, after);
    }

    /// Records wakeup after sleeping through `wait`, accounting for peer wake delay via `rang`.
    pub fn woke(&mut self, wait: Wait, rang: Rang) {
        self.awake_ns = host_clock_ns();
        if let Some(lasts) = wait.sleep.and_then(|sleep| self.looking.lasts_ns(sleep))
            && rang.at_ns >= wait.began_ns
        {
            let in_hand = wait.began_ns.max(rang.awake_ns);
            self.answered(lasts, rang.at_ns.saturating_sub(in_hand));
        }
    }
}
