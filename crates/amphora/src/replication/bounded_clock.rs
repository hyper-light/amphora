//! Lock-free bounded time intervals and clocks (`docs/CONCURRENCY_DESIGN_PT2.md` Phase 8 Item 8.2).
//!
//! All implementations in this module are 100% safe Rust and execute [`BoundedClock::now_bounds`]
//! with zero locks, zero syscalls, and zero heap allocations:
//! - [`ShmBoundedClock`]: reads [`ShmClockCell`] / [`ShmClockMap`] seqlock; widens uncertainty and
//!   falls back to a monotonic HLC floor on [`ShmClockStatus::Disrupted`], expired leases, or
//!   sudden clock steps so timestamps never regress.
//! - [`HuygensClock`]: sans-IO software peer-probe RTT/offset calibration (Geng et al.,
//!   "Exploiting a Natural Network Effect for Scalable, Fine-grained Clock Synchronization",
//!   NSDI 2018) with queueing-outlier rejection and a lock-free monotonic reader.
//! - [`LocalHlcClock`]: pure local HLC fallback (`uncertainty_ns == 0`).
//! - [`SimulatedBoundedClock`]: deterministic fault-injecting simulator backed by a real
//!   [`ShmClockCell`] and [`ShmBoundedClock`].

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering, fence};
use std::sync::{Arc, Mutex};

use amphora_engine::storage::versioned::shm_clock::{
    SHM_CLOCK_CELL_BYTES, ShmClockCell, ShmClockMap, ShmClockSample, ShmClockStatus,
};
use amphora_engine::{LimboError, Result};

/// Odd sentinel indicating no shm sequence has been observed yet (valid published sequences are
/// always even).
const UNINITIALIZED_SEQ: u64 = u64::MAX;

/// Bounded lock-free spin budget for reading the internal [`HuygensClock`] calibration seqlock,
/// matching the 64-byte cache-line geometry of [`ShmClockCell`].
const CAL_SEQLOCK_BUDGET: usize = SHM_CLOCK_CELL_BYTES;

/// Parts-per-million denominator (`10^6`) for deterministic clock drift math.
const PPM_DENOM: i128 = 1_000_000;

/// Lock-free bounded time interval `[earliest_ns, latest_ns]` in nanoseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeInterval {
    pub earliest_ns: u64,
    pub latest_ns: u64,
}

impl TimeInterval {
    /// Constructs a validated interval requiring `earliest_ns <= latest_ns`.
    pub fn new(earliest_ns: u64, latest_ns: u64) -> Result<Self> {
        if earliest_ns > latest_ns {
            return Err(LimboError::InvalidArgument(
                "bounded clock: earliest_ns exceeds latest_ns".into(),
            ));
        }
        Ok(Self {
            earliest_ns,
            latest_ns,
        })
    }

    /// Zero-uncertainty point interval `[ts_ns, ts_ns]`.
    #[inline]
    #[must_use]
    pub const fn point(ts_ns: u64) -> Self {
        Self {
            earliest_ns: ts_ns,
            latest_ns: ts_ns,
        }
    }

    /// Width of the uncertainty window `latest_ns - earliest_ns`.
    #[inline]
    #[must_use]
    pub const fn uncertainty_ns(self) -> u64 {
        self.latest_ns.saturating_sub(self.earliest_ns)
    }

    /// Strict external-consistency check: `true` iff `self` definitely happened before `other`.
    #[inline]
    #[must_use]
    pub const fn strictly_before(self, other: Self) -> bool {
        self.latest_ns < other.earliest_ns
    }

    /// Returns `true` iff the two intervals overlap (cannot be strictly ordered by time alone).
    #[inline]
    #[must_use]
    pub const fn overlaps(self, other: Self) -> bool {
        !self.strictly_before(other) && !other.strictly_before(self)
    }

    /// Overflow-free midpoint of the interval.
    #[inline]
    #[must_use]
    pub const fn midpoint_ns(self) -> u64 {
        self.earliest_ns.midpoint(self.latest_ns)
    }
}

/// Pure sans-IO bounded time seam: implemented by [`ShmBoundedClock`], [`HuygensClock`],
/// [`LocalHlcClock`], and [`SimulatedBoundedClock`].
pub trait BoundedClock: Send + Sync {
    fn now_bounds(&self) -> TimeInterval;
}

/// Advances an atomic monotonic floor to at least `candidate`, returning the resulting floor.
#[inline]
fn atomic_raise_floor(floor: &AtomicU64, candidate: u64) -> u64 {
    floor.fetch_max(candidate, Ordering::AcqRel).max(candidate)
}

/// Advances an atomic monotonic floor strictly past its current value (`max(prev + 1, candidate)`).
#[inline]
fn atomic_next_strict(floor: &AtomicU64, candidate: u64) -> u64 {
    let mut prev = floor.load(Ordering::Acquire);
    loop {
        let next = prev.saturating_add(1).max(candidate);
        match floor.compare_exchange_weak(prev, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return next,
            Err(observed) => prev = observed,
        }
    }
}

enum ShmClockSource {
    Cell(Arc<ShmClockCell>),
    Map(ShmClockMap),
}

impl ShmClockSource {
    #[inline]
    fn read_interval(&self) -> ShmClockSample {
        match self {
            Self::Cell(cell) => cell.read_interval(),
            Self::Map(map) => map.read_interval(),
        }
    }
}

/// Lock-free bounded clock backed by a [`ShmClockCell`] or read-only OS-mapped [`ShmClockMap`].
///
/// Automatically detects `Disrupted` status, expired leases (`latest_ns >= lease_expiry_ns` or
/// `hlc_floor >= lease_expiry_ns`), backward steps, and sudden single-tick forward jumps past the
/// prior lease horizon (`seq == prev_seq + 2 && latest_ns > prev_lease_expiry_ns`), widening
/// uncertainty and maintaining a strictly monotonic HLC floor without locks, syscalls, or
/// allocations.
pub struct ShmBoundedClock {
    source: ShmClockSource,
    hlc_floor_ns: AtomicU64,
    safe_earliest_ns: AtomicU64,
    last_seq: AtomicU64,
    last_lease_expiry_ns: AtomicU64,
    disrupted: AtomicBool,
    detected_steps: AtomicU64,
}

impl ShmBoundedClock {
    fn new_with_source(source: ShmClockSource) -> Self {
        Self {
            source,
            hlc_floor_ns: AtomicU64::new(0),
            safe_earliest_ns: AtomicU64::new(0),
            last_seq: AtomicU64::new(UNINITIALIZED_SEQ),
            last_lease_expiry_ns: AtomicU64::new(0),
            disrupted: AtomicBool::new(false),
            detected_steps: AtomicU64::new(0),
        }
    }

    /// Creates a bounded clock reading from a shared in-memory [`ShmClockCell`].
    #[must_use]
    pub fn from_cell(cell: Arc<ShmClockCell>) -> Self {
        Self::new_with_source(ShmClockSource::Cell(cell))
    }

    /// Creates a bounded clock reading from an opened [`ShmClockMap`].
    #[must_use]
    pub fn from_map(map: ShmClockMap) -> Self {
        Self::new_with_source(ShmClockSource::Map(map))
    }

    /// Opens an OS read-only `mmap` shm clock file, falling back safely to disrupted HLC mode if
    /// the file is missing, unreadable, or truncated.
    #[must_use]
    pub fn open_readonly(path: &Path) -> Self {
        Self::from_map(ShmClockMap::open_readonly(path))
    }

    /// Kulkarni's HLC receive rule: raises the monotonic floor to at least `remote_ts_ns`.
    pub fn observe_remote_ns(&self, remote_ts_ns: u64) -> u64 {
        atomic_raise_floor(&self.hlc_floor_ns, remote_ts_ns)
    }

    /// Issues a strictly increasing monotonic commit timestamp (`ts > every prior timestamp`),
    /// even across `+500 ms` jumps, backward corrections, `DISRUPTED` status, or expired leases.
    #[must_use]
    pub fn next_monotonic_ts(&self) -> u64 {
        let bounds = self.now_bounds();
        atomic_next_strict(&self.hlc_floor_ns, bounds.latest_ns)
    }

    /// Returns `true` if the most recent observation detected disruption, lease expiry, or a clock
    /// step whose uncertainty window has not yet stabilized.
    #[inline]
    #[must_use]
    pub fn is_disrupted(&self) -> bool {
        self.disrupted.load(Ordering::Acquire)
    }

    /// Total anomalous clock steps detected since construction.
    #[inline]
    #[must_use]
    pub fn detected_steps(&self) -> u64 {
        self.detected_steps.load(Ordering::Acquire)
    }
}

impl BoundedClock for ShmBoundedClock {
    fn now_bounds(&self) -> TimeInterval {
        let sample = self.source.read_interval();
        let prev_floor = self.hlc_floor_ns.load(Ordering::Acquire);
        let prev_earliest = self.safe_earliest_ns.load(Ordering::Acquire);
        let prev_seq = self.last_seq.load(Ordering::Acquire);
        let prev_lease = self.last_lease_expiry_ns.load(Ordering::Acquire);
        let initialized = prev_seq != UNINITIALIZED_SEQ;

        let sample_invalid = sample.status != ShmClockStatus::Synchronized
            || sample.earliest_ns > sample.latest_ns
            || sample.lease_expiry_ns == 0
            || sample.latest_ns >= sample.lease_expiry_ns
            || prev_floor >= sample.lease_expiry_ns;

        if sample_invalid {
            self.disrupted.store(true, Ordering::Release);
            if sample.seq != prev_seq
                && self
                    .last_seq
                    .compare_exchange(prev_seq, sample.seq, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                && initialized
                && sample.status == ShmClockStatus::Synchronized
                && sample.latest_ns < prev_floor
            {
                self.detected_steps.fetch_add(1, Ordering::AcqRel);
            }
            let latest_ns = atomic_next_strict(&self.hlc_floor_ns, prev_floor);
            let earliest_ns = prev_earliest.min(latest_ns);
            return TimeInterval {
                earliest_ns,
                latest_ns,
            };
        }

        // A healthy shm daemon refreshes before its prior lease expires; a single publication
        // (`seq == prev_seq + 2`) leaping past `prev_lease` proves a discontinuous forward step.
        let single_tick_forward_jump = initialized
            && sample.seq == prev_seq.wrapping_add(2)
            && prev_lease > 0
            && sample.latest_ns > prev_lease;
        let backward_step =
            initialized && (sample.latest_ns < prev_floor || sample.earliest_ns < prev_earliest);

        if single_tick_forward_jump {
            if self
                .last_seq
                .compare_exchange(prev_seq, sample.seq, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.last_lease_expiry_ns
                    .store(sample.lease_expiry_ns, Ordering::Release);
                self.disrupted.store(true, Ordering::Release);
                self.detected_steps.fetch_add(1, Ordering::AcqRel);
            }
            let latest_ns = atomic_raise_floor(&self.hlc_floor_ns, sample.latest_ns);
            let earliest_ns = prev_earliest.min(sample.earliest_ns).min(latest_ns);
            return TimeInterval {
                earliest_ns,
                latest_ns,
            };
        }

        if backward_step {
            if sample.seq != prev_seq
                && self
                    .last_seq
                    .compare_exchange(prev_seq, sample.seq, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                self.last_lease_expiry_ns
                    .store(sample.lease_expiry_ns, Ordering::Release);
                self.disrupted.store(true, Ordering::Release);
                self.detected_steps.fetch_add(1, Ordering::AcqRel);
            } else {
                self.disrupted.store(true, Ordering::Release);
            }
            let latest_ns = atomic_next_strict(&self.hlc_floor_ns, prev_floor);
            let earliest_ns = prev_earliest.min(sample.earliest_ns).min(latest_ns);
            self.safe_earliest_ns
                .fetch_min(earliest_ns, Ordering::AcqRel);
            return TimeInterval {
                earliest_ns,
                latest_ns,
            };
        }

        if sample.seq != prev_seq
            && self
                .last_seq
                .compare_exchange(prev_seq, sample.seq, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            self.last_lease_expiry_ns
                .store(sample.lease_expiry_ns, Ordering::Release);
            self.safe_earliest_ns
                .store(sample.earliest_ns, Ordering::Release);
            self.disrupted.store(false, Ordering::Release);
        }

        let latest_ns = atomic_raise_floor(&self.hlc_floor_ns, sample.latest_ns);
        let earliest_ns = if self.disrupted.load(Ordering::Acquire) {
            self.safe_earliest_ns.load(Ordering::Acquire).min(latest_ns)
        } else {
            sample.earliest_ns.min(latest_ns)
        };
        TimeInterval {
            earliest_ns,
            latest_ns,
        }
    }
}

/// Validated 4-timestamp NTP/Huygens peer-probe exchange in nanoseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerProbeSample {
    pub t1_local_send_ns: u64,
    pub t2_peer_recv_ns: u64,
    pub t3_peer_send_ns: u64,
    pub t4_local_recv_ns: u64,
}

impl PeerProbeSample {
    /// Parses and validates a peer probe sample at the boundary, rejecting negative local/peer
    /// durations or negative network round-trip times.
    pub fn new(
        t1_local_send_ns: u64,
        t2_peer_recv_ns: u64,
        t3_peer_send_ns: u64,
        t4_local_recv_ns: u64,
    ) -> Result<Self> {
        let local_elapsed = t4_local_recv_ns
            .checked_sub(t1_local_send_ns)
            .ok_or_else(|| LimboError::InvalidArgument("huygens probe: t4 precedes t1".into()))?;
        let peer_elapsed = t3_peer_send_ns
            .checked_sub(t2_peer_recv_ns)
            .ok_or_else(|| LimboError::InvalidArgument("huygens probe: t3 precedes t2".into()))?;
        if local_elapsed < peer_elapsed {
            return Err(LimboError::InvalidArgument(
                "huygens probe: negative round-trip time".into(),
            ));
        }
        Ok(Self {
            t1_local_send_ns,
            t2_peer_recv_ns,
            t3_peer_send_ns,
            t4_local_recv_ns,
        })
    }

    fn parsed(self) -> Result<ParsedProbe> {
        let local_elapsed = self
            .t4_local_recv_ns
            .checked_sub(self.t1_local_send_ns)
            .ok_or(LimboError::IntegerOverflow)?;
        let peer_elapsed = self
            .t3_peer_send_ns
            .checked_sub(self.t2_peer_recv_ns)
            .ok_or(LimboError::IntegerOverflow)?;
        let rtt_ns = local_elapsed
            .checked_sub(peer_elapsed)
            .ok_or(LimboError::IntegerOverflow)?;
        let half_rtt_ns = rtt_ns.div_ceil(2);
        let forward = i128::from(self.t2_peer_recv_ns)
            .checked_sub(i128::from(self.t1_local_send_ns))
            .ok_or(LimboError::IntegerOverflow)?;
        let backward = i128::from(self.t3_peer_send_ns)
            .checked_sub(i128::from(self.t4_local_recv_ns))
            .ok_or(LimboError::IntegerOverflow)?;
        let offset_2x = forward
            .checked_add(backward)
            .ok_or(LimboError::IntegerOverflow)?;
        let offset_ns = offset_2x
            .checked_div(2)
            .ok_or(LimboError::IntegerOverflow)?;
        Ok(ParsedProbe {
            rtt_ns,
            half_rtt_ns,
            offset_ns,
        })
    }
}

#[derive(Clone, Copy, Debug)]
struct ParsedProbe {
    rtt_ns: u64,
    half_rtt_ns: u64,
    offset_ns: i128,
}

/// Summary of one [`HuygensClock`] calibration pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CalibrationSnapshot {
    pub offset_ns: i64,
    pub uncertainty_ns: u64,
    pub accepted_samples: usize,
    pub rejected_outliers: usize,
}

/// Sans-IO software peer-probe clock calibration (Huygens, NSDI 2018) with high-RTT queueing
/// outlier rejection and a lock-free monotonic reader.
pub struct HuygensClock {
    window_capacity: usize,
    probes: Mutex<VecDeque<ParsedProbe>>,
    cal_seq: AtomicU64,
    min_offset_ns: AtomicI64,
    max_offset_ns: AtomicI64,
    local_now_ns: AtomicU64,
    hlc_floor_ns: AtomicU64,
}

impl HuygensClock {
    /// Creates a sans-IO [`HuygensClock`] keeping at most `window_capacity` recent probes.
    pub fn new(initial_local_ns: u64, window_capacity: usize) -> Result<Self> {
        if window_capacity == 0 {
            return Err(LimboError::InvalidArgument(
                "huygens clock: window_capacity must be >= 1".into(),
            ));
        }
        Ok(Self {
            window_capacity,
            probes: Mutex::new(VecDeque::with_capacity(window_capacity)),
            cal_seq: AtomicU64::new(0),
            min_offset_ns: AtomicI64::new(0),
            max_offset_ns: AtomicI64::new(0),
            local_now_ns: AtomicU64::new(initial_local_ns),
            hlc_floor_ns: AtomicU64::new(initial_local_ns),
        })
    }

    /// Ingests one validated peer probe, filters high-RTT queueing outliers (`rtt > median_rtt`),
    /// computes the conservative offset hull covering all unqueued probes, and publishes it to
    /// lock-free readers.
    pub fn record_probe(&self, sample: PeerProbeSample) -> Result<CalibrationSnapshot> {
        let parsed = sample.parsed()?;
        let mut ring = self
            .probes
            .lock()
            .map_err(|_| LimboError::InternalError("huygens clock: probe lock poisoned".into()))?;
        if ring.len() >= self.window_capacity {
            let _ = ring.pop_front();
        }
        ring.push_back(parsed);
        self.local_now_ns
            .fetch_max(sample.t4_local_recv_ns, Ordering::AcqRel);

        let mut rtts: Vec<u64> = ring.iter().map(|p| p.rtt_ns).collect();
        rtts.sort_unstable();
        let median_idx = rtts.len().checked_div(2).unwrap_or(0);
        let median_rtt = rtts.get(median_idx).copied().unwrap_or(parsed.rtt_ns);

        let mut min_lo = i128::MAX;
        let mut max_hi = i128::MIN;
        let mut accepted = 0usize;
        let mut rejected = 0usize;

        for probe in ring.iter() {
            if probe.rtt_ns <= median_rtt {
                let half = i128::from(probe.half_rtt_ns);
                let lo = probe.offset_ns.saturating_sub(half);
                let hi = probe.offset_ns.saturating_add(half);
                min_lo = min_lo.min(lo);
                max_hi = max_hi.max(hi);
                accepted = accepted.saturating_add(1);
            } else {
                rejected = rejected.saturating_add(1);
            }
        }
        drop(ring);

        if accepted == 0 || min_lo > max_hi {
            return Err(LimboError::InternalError(
                "huygens clock: calibration produced empty interval".into(),
            ));
        }

        let min_i64 = i64::try_from(min_lo.clamp(i128::from(i64::MIN), i128::from(i64::MAX)))
            .map_err(|_| LimboError::IntegerOverflow)?;
        let max_i64 = i64::try_from(max_hi.clamp(i128::from(i64::MIN), i128::from(i64::MAX)))
            .map_err(|_| LimboError::IntegerOverflow)?;

        self.publish_calibration(min_i64, max_i64);

        let midpoint = min_lo.midpoint(max_hi);
        let offset_ns = i64::try_from(midpoint.clamp(i128::from(i64::MIN), i128::from(i64::MAX)))
            .map_err(|_| LimboError::IntegerOverflow)?;
        let width = max_hi.saturating_sub(min_lo);
        let uncertainty_ns = u64::try_from(width).unwrap_or(u64::MAX);

        Ok(CalibrationSnapshot {
            offset_ns,
            uncertainty_ns,
            accepted_samples: accepted,
            rejected_outliers: rejected,
        })
    }

    fn publish_calibration(&self, min_offset: i64, max_offset: i64) {
        let prev = self.cal_seq.fetch_add(1, Ordering::Acquire);
        fence(Ordering::Release);
        self.min_offset_ns.store(min_offset, Ordering::Relaxed);
        self.max_offset_ns.store(max_offset, Ordering::Relaxed);
        self.cal_seq.store(prev.wrapping_add(2), Ordering::Release);
    }

    #[inline]
    fn read_calibration(&self) -> Option<(i64, i64)> {
        for _ in 0..CAL_SEQLOCK_BUDGET {
            let s1 = self.cal_seq.load(Ordering::Acquire);
            if (s1 & 1) != 0 {
                std::hint::spin_loop();
                continue;
            }
            let min_off = self.min_offset_ns.load(Ordering::Relaxed);
            let max_off = self.max_offset_ns.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            let s2 = self.cal_seq.load(Ordering::Relaxed);
            if s1 == s2 {
                return Some((min_off, max_off));
            }
            std::hint::spin_loop();
        }
        None
    }

    /// Advances the local sans-IO physical clock reference monotonically.
    pub fn advance_local_ns(&self, local_ns: u64) {
        self.local_now_ns.fetch_max(local_ns, Ordering::AcqRel);
    }

    /// Kulkarni's HLC receive rule: advances the monotonic floor to at least `remote_ts_ns`.
    pub fn observe_remote_ns(&self, remote_ts_ns: u64) -> u64 {
        atomic_raise_floor(&self.hlc_floor_ns, remote_ts_ns)
    }

    /// Issues a strictly increasing monotonic commit timestamp.
    #[must_use]
    pub fn next_monotonic_ts(&self) -> u64 {
        let bounds = self.now_bounds();
        atomic_next_strict(&self.hlc_floor_ns, bounds.latest_ns)
    }
}

#[inline]
fn apply_signed_offset(base_ns: u64, offset_ns: i64) -> u64 {
    let shifted = i128::from(base_ns).saturating_add(i128::from(offset_ns));
    if shifted <= 0 {
        0
    } else {
        u64::try_from(shifted).unwrap_or(u64::MAX)
    }
}

impl BoundedClock for HuygensClock {
    fn now_bounds(&self) -> TimeInterval {
        let local_ns = self.local_now_ns.load(Ordering::Acquire);
        match self.read_calibration() {
            Some((min_off, max_off)) => {
                let raw_earliest = apply_signed_offset(local_ns, min_off);
                let raw_latest = apply_signed_offset(local_ns, max_off);
                let latest_ns = atomic_raise_floor(&self.hlc_floor_ns, raw_latest);
                let earliest_ns = raw_earliest.min(latest_ns);
                TimeInterval {
                    earliest_ns,
                    latest_ns,
                }
            }
            None => {
                let latest_ns = atomic_next_strict(
                    &self.hlc_floor_ns,
                    self.hlc_floor_ns.load(Ordering::Acquire),
                );
                TimeInterval {
                    earliest_ns: 0,
                    latest_ns,
                }
            }
        }
    }
}

/// Pure HLC fallback clock for isolated single-node deployments (`uncertainty_ns == 0` locally).
pub struct LocalHlcClock {
    floor_ns: AtomicU64,
}

impl LocalHlcClock {
    /// Creates a local HLC clock initialized at `initial_ns`.
    #[must_use]
    pub const fn new(initial_ns: u64) -> Self {
        Self {
            floor_ns: AtomicU64::new(initial_ns),
        }
    }

    /// Advances the physical clock input; backward values are ignored cleanly.
    pub fn advance_ns(&self, physical_ns: u64) {
        let _ = atomic_raise_floor(&self.floor_ns, physical_ns);
    }

    /// Kulkarni's HLC receive rule.
    pub fn observe_ns(&self, remote_ns: u64) -> u64 {
        atomic_raise_floor(&self.floor_ns, remote_ns)
    }

    /// Issues a strictly increasing monotonic timestamp.
    #[must_use]
    pub fn next_monotonic_ts(&self) -> u64 {
        atomic_next_strict(&self.floor_ns, 0)
    }
}

impl BoundedClock for LocalHlcClock {
    #[inline]
    fn now_bounds(&self) -> TimeInterval {
        TimeInterval::point(self.floor_ns.load(Ordering::Acquire))
    }
}

struct SimClockState {
    physical_ns: u64,
    uncertainty_ns: u64,
    lease_duration_ns: u64,
    drift_ppm: i64,
    forced_disrupted: bool,
    lease_expired: bool,
}

/// Deterministic fault-injecting bounded clock driving a real [`ShmClockCell`] and
/// [`ShmBoundedClock`] so simulated clock jumps, drift, `DISRUPTED` status, and expired leases
/// exercise the exact production reader path.
pub struct SimulatedBoundedClock {
    cell: Arc<ShmClockCell>,
    reader: ShmBoundedClock,
    state: Mutex<SimClockState>,
}

impl SimulatedBoundedClock {
    /// Constructs a deterministic simulated bounded clock with an initial synchronized lease.
    pub fn new(initial_ns: u64, uncertainty_ns: u64, lease_duration_ns: u64) -> Result<Self> {
        if lease_duration_ns == 0 {
            return Err(LimboError::InvalidArgument(
                "simulated bounded clock: lease_duration_ns must be > 0".into(),
            ));
        }
        let half = uncertainty_ns.checked_div(2).unwrap_or(0);
        let earliest = initial_ns.saturating_sub(half);
        let latest = earliest.saturating_add(uncertainty_ns);
        let lease_expiry = latest
            .checked_add(lease_duration_ns)
            .ok_or(LimboError::IntegerOverflow)?;
        let cell = Arc::new(ShmClockCell::new_local(
            earliest,
            latest,
            lease_expiry,
            ShmClockStatus::Synchronized,
        ));
        let reader = ShmBoundedClock::from_cell(Arc::clone(&cell));
        Ok(Self {
            cell,
            reader,
            state: Mutex::new(SimClockState {
                physical_ns: initial_ns,
                uncertainty_ns,
                lease_duration_ns,
                drift_ppm: 0,
                forced_disrupted: false,
                lease_expired: false,
            }),
        })
    }

    fn publish_state(&self, st: &SimClockState) {
        let half = st.uncertainty_ns.checked_div(2).unwrap_or(0);
        let earliest = st.physical_ns.saturating_sub(half);
        let latest = earliest.saturating_add(st.uncertainty_ns);
        let lease_expiry = if st.lease_expired {
            latest
        } else {
            latest.saturating_add(st.lease_duration_ns)
        };
        let status = if st.forced_disrupted {
            ShmClockStatus::Disrupted
        } else {
            ShmClockStatus::Synchronized
        };
        let _ = self.cell.publish(earliest, latest, lease_expiry, status);
    }

    /// Advances simulated physical time normally (applying configured `drift_ppm`). If `delta_ns`
    /// spans more than half a lease period, publishes one intermediate lease renewal so normal
    /// elapsed time is distinguished from a single-tick clock step.
    pub fn advance_ns(&self, delta_ns: u64) {
        let Ok(mut st) = self.state.lock() else {
            return;
        };
        let drifted_delta = if st.drift_ppm == 0 {
            delta_ns
        } else {
            let scaled = i128::from(delta_ns)
                .saturating_mul(PPM_DENOM.saturating_add(i128::from(st.drift_ppm)))
                .checked_div(PPM_DENOM)
                .unwrap_or(i128::from(delta_ns));
            if scaled <= 0 {
                0
            } else {
                u64::try_from(scaled).unwrap_or(u64::MAX)
            }
        };
        let half_lease = st.lease_duration_ns.checked_div(2).unwrap_or(1).max(1);
        if drifted_delta > half_lease && !st.forced_disrupted && !st.lease_expired {
            let mid = st
                .physical_ns
                .saturating_add(drifted_delta.checked_div(2).unwrap_or(0));
            let mut mid_state = SimClockState {
                physical_ns: mid,
                ..*st
            };
            self.publish_state(&mid_state);
            mid_state.physical_ns = st.physical_ns.saturating_add(drifted_delta);
            st.physical_ns = mid_state.physical_ns;
            self.publish_state(&st);
            return;
        }
        st.physical_ns = st.physical_ns.saturating_add(drifted_delta);
        self.publish_state(&st);
    }

    /// Injects an instantaneous discontinuous clock step (positive or negative nanoseconds) in a
    /// single seqlock publication.
    pub fn inject_clock_jump_ns(&self, delta_ns: i64) {
        let Ok(mut st) = self.state.lock() else {
            return;
        };
        st.physical_ns = apply_signed_offset(st.physical_ns, delta_ns);
        self.publish_state(&st);
    }

    /// Configures simulated clock drift in parts per million (`ppm`).
    pub fn set_drift_ppm(&self, drift_ppm: i64) {
        if let Ok(mut st) = self.state.lock() {
            st.drift_ppm = drift_ppm;
        }
    }

    /// Forces `ShmClockStatus::Disrupted` on or off in the underlying shm cell.
    pub fn set_disrupted(&self, disrupted: bool) {
        if let Ok(mut st) = self.state.lock() {
            st.forced_disrupted = disrupted;
            self.publish_state(&st);
        }
    }

    /// Expires the current shm clock lease (`lease_expiry_ns == latest_ns`).
    pub fn expire_lease(&self) {
        if let Ok(mut st) = self.state.lock() {
            st.lease_expired = true;
            self.publish_state(&st);
        }
    }

    /// Renews the shm clock lease with `lease_duration_ns`.
    pub fn renew_lease(&self, lease_duration_ns: u64) {
        if let Ok(mut st) = self.state.lock()
            && lease_duration_ns > 0
        {
            st.lease_duration_ns = lease_duration_ns;
            st.lease_expired = false;
            self.publish_state(&st);
        }
    }

    /// Kulkarni's HLC receive rule.
    pub fn observe_remote_ns(&self, remote_ts_ns: u64) -> u64 {
        self.reader.observe_remote_ns(remote_ts_ns)
    }

    /// Issues a strictly increasing monotonic commit timestamp.
    #[must_use]
    pub fn next_monotonic_ts(&self) -> u64 {
        self.reader.next_monotonic_ts()
    }

    /// Returns `true` if the underlying [`ShmBoundedClock`] is currently disrupted or widened.
    #[inline]
    #[must_use]
    pub fn is_disrupted(&self) -> bool {
        self.reader.is_disrupted()
    }

    /// Total anomalous clock steps detected by the underlying [`ShmBoundedClock`].
    #[inline]
    #[must_use]
    pub fn detected_steps(&self) -> u64 {
        self.reader.detected_steps()
    }

    /// Borrows the underlying [`ShmClockCell`].
    #[inline]
    #[must_use]
    pub fn shm_cell(&self) -> &Arc<ShmClockCell> {
        &self.cell
    }
}

impl BoundedClock for SimulatedBoundedClock {
    #[inline]
    fn now_bounds(&self) -> TimeInterval {
        self.reader.now_bounds()
    }
}
