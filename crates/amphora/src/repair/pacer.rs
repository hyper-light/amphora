//! The repair rate (DISTRIBUTED.md item 15.4, "Foreground-Headroom Dynamic Throttling"): an
//! additive-increase, multiplicative-decrease loop (Chiu and Jain, "Analysis of the Increase and
//! Decrease Algorithms for Congestion Avoidance in Computer Networks", 1989) driven by foreground
//! p99 latency and NVMe queue depth, spent through a GCRA (ITU-T I.371) kept as byte debt.
//!
//! Every bound is the caller's: the measured spare ceiling, the latency targets, the queue-depth
//! ceiling and the AIMD steps; none is picked here.
//!
//! Debt is held in byte-nanoseconds (`bytes × 10^9`) and drains by the rate in bytes per second
//! each nanosecond, so a rate change applies to the debt still owed with no rounding drift. Tier 0
//! bytes go to the emergency bucket, which drains at the larger of the AIMD rate and the Tier 0
//! floor; Tier 1 and 2 bytes go to the background bucket, which drains at the AIMD rate. Tier 1
//! and 2 wait out both buckets, so they never add to Tier 0's bytes, and Tier 0's bytes, paid at
//! Tier 0's rate, never pile up behind the slower one.

use super::{RepairError, RepairTier};

const NANOS_PER_SEC: u128 = 1_000_000_000;

/// A fraction in parts per million, `0..=1_000_000`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ppm(u32);

impl Ppm {
    pub const ONE: u32 = 1_000_000;

    /// # Errors
    /// [`RepairError::ConfigAboveBound`] above one million parts.
    pub fn new(parts_per_million: u32) -> Result<Self, RepairError> {
        if parts_per_million > Self::ONE {
            return Err(RepairError::ConfigAboveBound {
                field: "parts per million",
                value: u64::from(parts_per_million),
                bound: u64::from(Self::ONE),
            });
        }
        Ok(Self(parts_per_million))
    }

    #[must_use]
    pub fn get(self) -> u32 {
        self.0
    }

    /// `value × self`, rounded down.
    fn of(self, value: u64) -> u64 {
        u128::from(value)
            .saturating_mul(u128::from(self.0))
            .checked_div(u128::from(Self::ONE))
            .and_then(|scaled| u64::try_from(scaled).ok())
            .unwrap_or(value)
    }
}

/// What the pacer is told by the caller, all measured on the running hardware.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacerConfig {
    /// Spare disk and NIC bandwidth repair may use when foreground is quiet.
    pub measured_max_bytes_per_sec: u64,
    /// Foreground p99 at or below which repair speeds up.
    pub target_p99_ns: u64,
    /// Foreground p99 above which repair backs off; between the two the rate holds.
    pub max_p99_ns: u64,
    /// NVMe queue depth above which repair backs off.
    pub max_nvme_queue_depth: u32,
    /// Share of the measured ceiling added per quiet observation.
    pub additive_increase_fraction: Ppm,
    /// Share of the rate kept per congested observation.
    pub multiplicative_decrease_factor: Ppm,
    /// Tier 0's rate under any foreground load, so emergency durability never stops.
    pub min_tier0_floor_bytes_per_sec: u64,
}

/// What one foreground observation did to the rate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateSignal {
    Increase,
    Hold,
    Decrease,
}

/// Whether a transfer may start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pace {
    /// Start it now; its bytes are charged.
    Go,
    /// Ask again at this monotonic instant.
    WakeAt(u64),
    /// The rate is zero, or so low that what is owed would be paid past the last instant the
    /// clock counts: nothing is admitted until a foreground observation raises it.
    AwaitTelemetry,
}

/// Byte debt of one bucket, in byte-nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct Debt(u128);

impl Debt {
    fn drain(&mut self, elapsed_ns: u64, rate: u64) {
        // Idle time banks no credit: GCRA's `max(TAT, now)`.
        self.0 = self
            .0
            .saturating_sub(u128::from(elapsed_ns).saturating_mul(u128::from(rate)));
    }

    /// The debt with `bytes` more owed.
    fn charged(self, bytes: u64) -> Result<Self, RepairError> {
        u128::from(bytes)
            .checked_mul(NANOS_PER_SEC)
            .and_then(|scaled| self.0.checked_add(scaled))
            .map(Self)
            .ok_or(RepairError::Overflow {
                what: "repair debt",
            })
    }

    /// Nanoseconds until the debt is paid at `rate`: zero when nothing is owed, `u128::MAX`
    /// (never) at a zero rate.
    fn wait_ns(self, rate: u64) -> u128 {
        let rate = u128::from(rate);
        match (self.0.checked_div(rate), self.0.checked_rem(rate)) {
            (Some(whole), Some(0)) => whole,
            (Some(whole), Some(_)) => whole.saturating_add(1),
            _ if self.0 == 0 => 0,
            _ => u128::MAX,
        }
    }
}

/// The closed-loop repair rate and its GCRA.
#[derive(Debug, Clone)]
pub struct RepairPacer {
    config: PacerConfig,
    additive_step: u64,
    rate: u64,
    clock_ns: Option<u64>,
    emergency: Debt,
    background: Debt,
}

impl RepairPacer {
    /// A pacer starting at the Tier 0 floor, from where quiet observations raise it.
    ///
    /// # Errors
    /// [`RepairError::ZeroConfig`] for a zero ceiling, target, queue depth, floor or additive step;
    /// [`RepairError::ConfigAboveBound`] for a target above the maximum p99, a floor above the
    /// ceiling, or a decrease factor that keeps the whole rate.
    pub fn new(config: PacerConfig) -> Result<Self, RepairError> {
        let nonzero = [
            (
                "measured_max_bytes_per_sec",
                config.measured_max_bytes_per_sec,
            ),
            ("target_p99_ns", config.target_p99_ns),
            ("max_p99_ns", config.max_p99_ns),
            (
                "max_nvme_queue_depth",
                u64::from(config.max_nvme_queue_depth),
            ),
            (
                "min_tier0_floor_bytes_per_sec",
                config.min_tier0_floor_bytes_per_sec,
            ),
        ];
        if let Some((field, _)) = nonzero.iter().find(|(_, value)| *value == 0) {
            return Err(RepairError::ZeroConfig { field });
        }
        if config.target_p99_ns > config.max_p99_ns {
            return Err(RepairError::ConfigAboveBound {
                field: "target_p99_ns",
                value: config.target_p99_ns,
                bound: config.max_p99_ns,
            });
        }
        if config.min_tier0_floor_bytes_per_sec > config.measured_max_bytes_per_sec {
            return Err(RepairError::ConfigAboveBound {
                field: "min_tier0_floor_bytes_per_sec",
                value: config.min_tier0_floor_bytes_per_sec,
                bound: config.measured_max_bytes_per_sec,
            });
        }
        let keep = config.multiplicative_decrease_factor.get();
        if keep >= Ppm::ONE {
            return Err(RepairError::ConfigAboveBound {
                field: "multiplicative_decrease_factor",
                value: u64::from(keep),
                bound: u64::from(Ppm::ONE.saturating_sub(1)),
            });
        }
        let additive_step = config
            .additive_increase_fraction
            .of(config.measured_max_bytes_per_sec);
        if additive_step == 0 {
            return Err(RepairError::ZeroConfig {
                field: "additive_increase_fraction of measured_max_bytes_per_sec",
            });
        }
        Ok(Self {
            config,
            additive_step,
            rate: config.min_tier0_floor_bytes_per_sec,
            clock_ns: None,
            emergency: Debt::default(),
            background: Debt::default(),
        })
    }

    /// The rate `tier` is paced at now, in bytes per second.
    #[must_use]
    pub fn rate_bytes_per_sec(&self, tier: RepairTier) -> u64 {
        match tier {
            RepairTier::Emergency => self.rate.max(self.config.min_tier0_floor_bytes_per_sec),
            RepairTier::Degraded | RepairTier::Background => self.rate,
        }
    }

    #[must_use]
    pub fn config(&self) -> &PacerConfig {
        &self.config
    }

    /// Feeds one foreground sample: above `max_p99_ns` or the queue-depth ceiling the rate is cut
    /// by the decrease factor; above `target_p99_ns` it holds; otherwise it grows by the additive
    /// step, up to the measured ceiling.
    ///
    /// # Errors
    /// [`RepairError::ClockRegressed`] for a `now_ns` before an earlier call's.
    pub fn observe_foreground(
        &mut self,
        now_ns: u64,
        p99_ns: u64,
        nvme_queue_depth: u32,
    ) -> Result<RateSignal, RepairError> {
        self.advance(now_ns)?;
        let signal = if p99_ns > self.config.max_p99_ns
            || nvme_queue_depth > self.config.max_nvme_queue_depth
        {
            self.rate = self.config.multiplicative_decrease_factor.of(self.rate);
            RateSignal::Decrease
        } else if p99_ns > self.config.target_p99_ns {
            RateSignal::Hold
        } else {
            self.rate = self
                .rate
                .checked_add(self.additive_step)
                .map_or(self.config.measured_max_bytes_per_sec, |rate| {
                    rate.min(self.config.measured_max_bytes_per_sec)
                });
            RateSignal::Increase
        };
        Ok(signal)
    }

    /// Whether a `tier` transfer of `bytes` may start at `now_ns`; when it may, its bytes are
    /// charged. Tier 0 waits out its own bucket; Tier 1 and 2 wait out both.
    ///
    /// # Errors
    /// [`RepairError::ClockRegressed`] for a `now_ns` before an earlier call's;
    /// [`RepairError::Overflow`] for debt past what the counter holds, nothing charged.
    pub fn admit(
        &mut self,
        now_ns: u64,
        tier: RepairTier,
        bytes: u64,
    ) -> Result<Pace, RepairError> {
        self.advance(now_ns)?;
        let rate = self.rate_bytes_per_sec(tier);
        if rate == 0 {
            return Ok(Pace::AwaitTelemetry);
        }
        let emergency_wait = self
            .emergency
            .wait_ns(self.rate_bytes_per_sec(RepairTier::Emergency));
        let wait = match tier {
            RepairTier::Emergency => emergency_wait,
            RepairTier::Degraded | RepairTier::Background => {
                self.background.wait_ns(rate).max(emergency_wait)
            }
        };
        if wait > 0 {
            return Ok(u64::try_from(wait)
                .ok()
                .and_then(|wait| now_ns.checked_add(wait))
                .map_or(Pace::AwaitTelemetry, Pace::WakeAt));
        }
        self.charge(tier, bytes)?;
        Ok(Pace::Go)
    }

    /// Charges `bytes` to `tier`'s bucket for a transfer already admitted that found, once
    /// started, it had more to move (a rebuild widened past a damaged peer); later admissions
    /// wait them out.
    ///
    /// # Errors
    /// [`RepairError::Overflow`] for debt past what the counter holds, nothing charged.
    pub(super) fn charge(&mut self, tier: RepairTier, bytes: u64) -> Result<(), RepairError> {
        let bucket = match tier {
            RepairTier::Emergency => &mut self.emergency,
            RepairTier::Degraded | RepairTier::Background => &mut self.background,
        };
        *bucket = bucket.charged(bytes)?;
        Ok(())
    }

    fn advance(&mut self, now_ns: u64) -> Result<(), RepairError> {
        let last_ns = self.clock_ns.unwrap_or(now_ns);
        let elapsed = now_ns
            .checked_sub(last_ns)
            .ok_or(RepairError::ClockRegressed { last_ns, now_ns })?;
        self.emergency
            .drain(elapsed, self.rate_bytes_per_sec(RepairTier::Emergency));
        self.background
            .drain(elapsed, self.rate_bytes_per_sec(RepairTier::Background));
        self.clock_ns = Some(now_ns);
        Ok(())
    }
}
