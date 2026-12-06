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
use std::sync::{Arc, Mutex, MutexGuard};

use amphora_engine::storage::versioned::shm_clock::{
    SHM_CLOCK_CELL_BYTES, ShmClockCell, ShmClockMap, ShmClockSample, ShmClockStatus,
};
use amphora_engine::{LimboError, Result};

/// Odd sentinel indicating no shm sequence has been observed yet (valid published sequences are
/// always even).
const UNINITIALIZED_SEQ: u64 = u64::MAX;

/// Bounded lock-free spin budget for the internal seqlocks ([`HuygensClock`]'s calibration and
/// [`ShmBoundedClock`]'s record): one attempt per byte of the [`ShmClockCell`] cache line, the
/// derivation of the cell's own seqlock budget (`SEQLOCK_SPIN_BUDGET`, `shm_clock.rs:29`).
const SEQLOCK_READ_BUDGET: usize = SHM_CLOCK_CELL_BYTES;

/// Parts-per-million denominator (`10^6`) for deterministic clock drift math.
const PPM_DENOM: i128 = 1_000_000;

/// Maximum accepted physical or remote nanosecond timestamp (`i64::MAX`, POSIX signed 64-bit
/// nanosecond epoch horizon). Rejecting inputs above this ceiling leaves `2^63` strictly monotonic
/// logical steps before `u64::MAX`, preventing hostile remote timestamps from freezing an HLC.
const MAX_HLC_OBSERVE_NS: u64 = i64::MAX.cast_unsigned();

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

/// Validates a remote or physical nanosecond timestamp against the POSIX signed-64-bit horizon so
/// `u64::MAX` saturation can never silently freeze monotonic progression.
#[inline]
fn validate_remote_ns(ts_ns: u64) -> Result<u64> {
    if ts_ns > MAX_HLC_OBSERVE_NS {
        return Err(LimboError::InvalidArgument(format!(
            "bounded clock: timestamp {ts_ns} ns exceeds POSIX i64::MAX horizon ({MAX_HLC_OBSERVE_NS} ns)"
        )));
    }
    Ok(ts_ns)
}

/// Advances an atomic monotonic floor to at least `candidate`, returning the resulting floor.
#[inline]
fn atomic_raise_floor(floor: &AtomicU64, candidate: u64) -> u64 {
    floor.fetch_max(candidate, Ordering::AcqRel).max(candidate)
}

/// Advances an atomic monotonic floor strictly past its current value (`max(prev + 1, candidate)`),
/// returning [`LimboError::IntegerOverflow`] if `prev == u64::MAX`.
#[inline]
fn atomic_try_next_strict(floor: &AtomicU64, candidate: u64) -> Result<u64> {
    let mut prev = floor.load(Ordering::Acquire);
    loop {
        let stepped = prev.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        let next = stepped.max(candidate);
        match floor.compare_exchange_weak(prev, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Ok(next),
            Err(observed) => prev = observed,
        }
    }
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
/// `hlc_floor >= lease_expiry_ns`), backward steps, and forward leaps past the prior lease horizon
/// (`seq != prev_seq && latest_ns > prev_lease_expiry_ns`, catching steps even across multiple
/// daemon publications between polls), widening uncertainty and maintaining a strictly monotonic
/// HLC floor without locks, syscalls, or allocations.
///
/// The reader's record of the last publication it judged (`last_seq`, `last_latest_ns`,
/// `last_lease_expiry_ns`, `safe_earliest_ns`, `disrupted`) sits behind one internal seqlock,
/// `state_seq` (Boehm, "Can seqlocks get along with programming language memory models?", MSPC
/// 2012, Fig. 4): a reading decides from one consistent record, and only the reading that holds
/// the writer bit records a new publication, writing every field before the next even generation.
pub struct ShmBoundedClock {
    source: ShmClockSource,
    hlc_floor_ns: AtomicU64,
    /// The record's seqlock word: odd while a reading records a publication.
    state_seq: AtomicU64,
    safe_earliest_ns: AtomicU64,
    last_seq: AtomicU64,
    last_latest_ns: AtomicU64,
    last_lease_expiry_ns: AtomicU64,
    disrupted: AtomicBool,
    detected_steps: AtomicU64,
    lease_gap_widenings: AtomicU64,
    /// Runs once inside the next recorded transition, before its record is published.
    #[cfg(test)]
    in_transition: TransitionHook,
}

#[cfg(test)]
type TransitionHook = Mutex<Option<Box<dyn FnOnce(&ShmBoundedClock) + Send>>>;

/// One consistent read of [`ShmBoundedClock`]'s record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Judged {
    seq: u64,
    latest_ns: u64,
    lease_expiry_ns: u64,
    safe_earliest_ns: u64,
    disrupted: bool,
}

impl ShmBoundedClock {
    fn new_with_source(source: ShmClockSource) -> Self {
        Self {
            source,
            hlc_floor_ns: AtomicU64::new(0),
            state_seq: AtomicU64::new(0),
            safe_earliest_ns: AtomicU64::new(0),
            last_seq: AtomicU64::new(UNINITIALIZED_SEQ),
            last_latest_ns: AtomicU64::new(0),
            last_lease_expiry_ns: AtomicU64::new(0),
            disrupted: AtomicBool::new(false),
            detected_steps: AtomicU64::new(0),
            lease_gap_widenings: AtomicU64::new(0),
            #[cfg(test)]
            in_transition: Mutex::new(None),
        }
    }

    #[cfg(test)]
    fn run_transition_hook(&self) {
        let hook = self.in_transition.lock().ok().and_then(|mut h| h.take());
        if let Some(hook) = hook {
            hook(self);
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

    /// Kulkarni's HLC receive rule: raises the monotonic floor to at least `remote_ts_ns`,
    /// refusing values past [`MAX_HLC_OBSERVE_NS`] with [`LimboError::InvalidArgument`].
    pub fn observe_remote_ns(&self, remote_ts_ns: u64) -> Result<u64> {
        let valid = validate_remote_ns(remote_ts_ns)?;
        Ok(atomic_raise_floor(&self.hlc_floor_ns, valid))
    }

    /// Issues a strictly increasing monotonic commit timestamp (`ts > every prior timestamp`),
    /// returning [`LimboError::IntegerOverflow`] if the clock floor has exhausted `u64`.
    pub fn try_next_monotonic_ts(&self) -> Result<u64> {
        let bounds = self.now_bounds();
        atomic_try_next_strict(&self.hlc_floor_ns, bounds.latest_ns)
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

    /// Total proven anomalous clock steps detected since construction (backward steps, single-tick
    /// leaps past the prior lease, or multi-publication leaps exceeding the lease chain horizon).
    #[inline]
    #[must_use]
    pub fn detected_steps(&self) -> u64 {
        self.detected_steps.load(Ordering::Acquire)
    }

    /// Total conservative uncertainty widenings triggered when an idle reader polled after `> 1`
    /// healthy daemon lease periods without proving an anomalous clock step.
    #[inline]
    #[must_use]
    pub fn lease_gap_widenings(&self) -> u64 {
        self.lease_gap_widenings.load(Ordering::Acquire)
    }
}

impl ShmBoundedClock {
    /// The interval of one observation, or `None` when that same observation could not bound
    /// time (an invalid or disrupted sample, a step, or a widening not yet stabilized). The answer
    /// and the interval come from one observation, so another reader recovering the clock can't
    /// make a frozen floor pass as a bound.
    #[inline]
    #[must_use]
    pub fn now_bounds_checked(&self) -> Option<TimeInterval> {
        match self.observe() {
            (bounds, true) => Some(bounds),
            (_, false) => None,
        }
    }

    /// One observation: its interval and whether it was synchronized. A reading of an unchanged
    /// publication decides from one consistent record and writes nothing to it; any other reading
    /// takes the record's writer bit, judges a sample it reads under that bit (so a sample read
    /// before another reading recorded a newer publication never moves the record back), and
    /// publishes the whole record at once. A reading that can't get a consistent record or the
    /// writer bit within the budget is refused as unsynchronized.
    fn observe(&self) -> (TimeInterval, bool) {
        let sample = self.source.read_interval();
        for _ in 0..SEQLOCK_READ_BUDGET {
            if let Some((generation, state)) = self.try_read_state() {
                let prev_floor = self.hlc_floor_ns.load(Ordering::Acquire);
                if sample.seq == state.seq
                    && !Self::invalid(&sample, prev_floor)
                    && !Self::backward(&state, &sample)
                {
                    return self.reading_on(&state, &sample);
                }
                if self.claim(generation) {
                    #[cfg(test)]
                    self.run_transition_hook();
                    let sample = self.source.read_interval();
                    let prev_floor = self.hlc_floor_ns.load(Ordering::Acquire);
                    let (next, reading) = self.judge(state, &sample, prev_floor);
                    self.publish_state(generation, next);
                    return reading;
                }
            }
            std::hint::spin_loop();
        }
        self.contended(&sample)
    }

    /// One read of the record, or `None` while a transition writes it.
    fn try_read_state(&self) -> Option<(u64, Judged)> {
        let generation = self.state_seq.load(Ordering::Acquire);
        if generation & 1 != 0 {
            return None;
        }
        let state = Judged {
            seq: self.last_seq.load(Ordering::Relaxed),
            latest_ns: self.last_latest_ns.load(Ordering::Relaxed),
            lease_expiry_ns: self.last_lease_expiry_ns.load(Ordering::Relaxed),
            safe_earliest_ns: self.safe_earliest_ns.load(Ordering::Relaxed),
            disrupted: self.disrupted.load(Ordering::Relaxed),
        };
        fence(Ordering::Acquire);
        if self.state_seq.load(Ordering::Relaxed) == generation {
            Some((generation, state))
        } else {
            None
        }
    }

    /// Takes the writer bit, only if no transition began since `generation` was read.
    fn claim(&self, generation: u64) -> bool {
        self.state_seq
            .compare_exchange(
                generation,
                generation | 1,
                Ordering::Acquire,
                Ordering::Relaxed,
            )
            .is_ok()
    }

    /// Writes every field of `next`, then releases the writer bit as the next even generation.
    fn publish_state(&self, generation: u64, next: Judged) {
        fence(Ordering::Release);
        self.last_seq.store(next.seq, Ordering::Relaxed);
        self.last_latest_ns.store(next.latest_ns, Ordering::Relaxed);
        self.last_lease_expiry_ns
            .store(next.lease_expiry_ns, Ordering::Relaxed);
        self.safe_earliest_ns
            .store(next.safe_earliest_ns, Ordering::Relaxed);
        self.disrupted.store(next.disrupted, Ordering::Relaxed);
        self.state_seq
            .store(generation.wrapping_add(2), Ordering::Release);
    }

    /// A sample that can't bound time: not synchronized, malformed, or past its own lease or
    /// the floor's.
    fn invalid(sample: &ShmClockSample, prev_floor: u64) -> bool {
        sample.status != ShmClockStatus::Synchronized
            || sample.earliest_ns > sample.latest_ns
            || sample.latest_ns > MAX_HLC_OBSERVE_NS
            || sample.lease_expiry_ns == 0
            || sample.latest_ns >= sample.lease_expiry_ns
            || prev_floor >= sample.lease_expiry_ns
    }

    /// A physical step back: a sample behind the record's `latest` or its safe `earliest`. The
    /// HLC floor is not physical time: issuing a timestamp or observing a remote one raises it
    /// past `latest` without any step.
    fn backward(state: &Judged, sample: &ShmClockSample) -> bool {
        state.seq != UNINITIALIZED_SEQ
            && (sample.latest_ns < state.latest_ns || sample.earliest_ns < state.safe_earliest_ns)
    }

    /// The reading `state` gives `sample` without changing: a disrupted record keeps `earliest`
    /// at its safe floor and is not synchronized.
    fn reading_on(&self, state: &Judged, sample: &ShmClockSample) -> (TimeInterval, bool) {
        let latest_ns = atomic_raise_floor(&self.hlc_floor_ns, sample.latest_ns);
        let earliest_ns = if state.disrupted {
            state.safe_earliest_ns
        } else {
            sample.earliest_ns
        };
        (
            TimeInterval {
                earliest_ns: earliest_ns.min(latest_ns),
                latest_ns,
            },
            !state.disrupted,
        )
    }

    /// Judges `sample` against `state` for the reading that holds the writer bit: the record to
    /// publish and this reading. Raises the HLC floor and counts a step or widening once per
    /// recorded publication.
    fn judge(
        &self,
        state: Judged,
        sample: &ShmClockSample,
        prev_floor: u64,
    ) -> (Judged, (TimeInterval, bool)) {
        let initialized = state.seq != UNINITIALIZED_SEQ;
        let fresh = sample.seq != state.seq;
        let prev_earliest = state.safe_earliest_ns;

        if Self::invalid(sample, prev_floor) {
            let mut next = Judged {
                disrupted: true,
                ..state
            };
            // A disrupted sample may be a seqlock read's contention fallback carrying the seq of
            // a healthy publication; recording that seq would pin the publication as disrupted.
            if fresh && sample.status == ShmClockStatus::Synchronized {
                next.seq = sample.seq;
                if initialized && sample.latest_ns < state.latest_ns {
                    self.detected_steps.fetch_add(1, Ordering::AcqRel);
                }
            }
            let latest_ns = atomic_next_strict(&self.hlc_floor_ns, prev_floor);
            let earliest_ns = prev_earliest.min(latest_ns);
            return (
                next,
                (
                    TimeInterval {
                        earliest_ns,
                        latest_ns,
                    },
                    false,
                ),
            );
        }

        // Any newly observed publication whose time horizon passed the prior lease cannot prove
        // continuity from the prior certified lease; widen uncertainty conservatively until the
        // next in-lease refresh stabilizes. Count proven steps (exceeding the maximum healthy
        // advance across the observed publication count) separately from idle-reader lease gaps.
        let past_prior_lease = initialized
            && fresh
            && state.lease_expiry_ns > 0
            && sample.latest_ns > state.lease_expiry_ns;
        let backward_step = Self::backward(&state, sample);

        if past_prior_lease {
            let prev_lease_len = state.lease_expiry_ns.saturating_sub(state.latest_ns);
            let publications = sample
                .seq
                .checked_sub(state.seq)
                .and_then(|delta| delta.checked_div(2))
                .unwrap_or(0);
            let proven_forward_step = if publications <= 1 {
                true
            } else {
                let extra_leases = publications.saturating_sub(1);
                let max_healthy_horizon = state
                    .lease_expiry_ns
                    .saturating_add(extra_leases.saturating_mul(prev_lease_len));
                sample.latest_ns > max_healthy_horizon
            };
            if proven_forward_step || backward_step {
                self.detected_steps.fetch_add(1, Ordering::AcqRel);
            } else {
                self.lease_gap_widenings.fetch_add(1, Ordering::AcqRel);
            }
            let latest_ns = atomic_raise_floor(&self.hlc_floor_ns, sample.latest_ns);
            let earliest_ns = prev_earliest.min(sample.earliest_ns).min(latest_ns);
            let next = Judged {
                seq: sample.seq,
                latest_ns: sample.latest_ns,
                lease_expiry_ns: sample.lease_expiry_ns,
                safe_earliest_ns: earliest_ns,
                disrupted: true,
            };
            return (
                next,
                (
                    TimeInterval {
                        earliest_ns,
                        latest_ns,
                    },
                    false,
                ),
            );
        }

        // The record keeps its pre-step `latest` and lease, so every publication behind them is
        // judged a step until the clock regains them; a publication behind `latest` is not
        // trusted to extend the lease.
        if backward_step {
            let mut next = Judged {
                disrupted: true,
                ..state
            };
            if fresh {
                next.seq = sample.seq;
                next.latest_ns = state.latest_ns.max(sample.latest_ns);
                if sample.latest_ns >= state.latest_ns {
                    next.lease_expiry_ns = state.lease_expiry_ns.max(sample.lease_expiry_ns);
                }
                self.detected_steps.fetch_add(1, Ordering::AcqRel);
            }
            let latest_ns =
                atomic_next_strict(&self.hlc_floor_ns, prev_floor.max(sample.latest_ns));
            let earliest_ns = prev_earliest.min(sample.earliest_ns).min(latest_ns);
            next.safe_earliest_ns = earliest_ns;
            return (
                next,
                (
                    TimeInterval {
                        earliest_ns,
                        latest_ns,
                    },
                    false,
                ),
            );
        }

        let next = if fresh {
            Judged {
                seq: sample.seq,
                latest_ns: sample.latest_ns,
                lease_expiry_ns: sample.lease_expiry_ns,
                safe_earliest_ns: sample.earliest_ns,
                disrupted: false,
            }
        } else {
            state
        };
        (next, self.reading_on(&next, sample))
    }

    /// A reading for which transitions held the record through every attempt: never
    /// synchronized, with `earliest` no later than a safe floor some record held.
    fn contended(&self, sample: &ShmClockSample) -> (TimeInterval, bool) {
        let prev_floor = self.hlc_floor_ns.load(Ordering::Acquire);
        let latest_ns = if Self::invalid(sample, prev_floor) {
            atomic_next_strict(&self.hlc_floor_ns, prev_floor)
        } else {
            atomic_raise_floor(&self.hlc_floor_ns, sample.latest_ns)
        };
        let earliest_ns = self
            .safe_earliest_ns
            .load(Ordering::Acquire)
            .min(sample.earliest_ns)
            .min(latest_ns);
        (
            TimeInterval {
                earliest_ns,
                latest_ns,
            },
            false,
        )
    }
}

impl BoundedClock for ShmBoundedClock {
    #[inline]
    fn now_bounds(&self) -> TimeInterval {
        self.observe().0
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
        if accepted == 0 || min_lo > max_hi {
            return Err(LimboError::InternalError(
                "huygens clock: calibration produced empty interval".into(),
            ));
        }

        let min_i64 = i64::try_from(min_lo.clamp(i128::from(i64::MIN), i128::from(i64::MAX)))
            .map_err(|_| LimboError::IntegerOverflow)?;
        let max_i64 = i64::try_from(max_hi.clamp(i128::from(i64::MIN), i128::from(i64::MAX)))
            .map_err(|_| LimboError::IntegerOverflow)?;

        self.publish_calibration(&ring, min_i64, max_i64);
        drop(ring);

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

    fn publish_calibration(
        &self,
        _guard: &MutexGuard<'_, VecDeque<ParsedProbe>>,
        min_offset: i64,
        max_offset: i64,
    ) {
        let prev = self.cal_seq.load(Ordering::Relaxed);
        self.cal_seq.store(prev.wrapping_add(1), Ordering::Relaxed);
        fence(Ordering::Release);
        self.min_offset_ns.store(min_offset, Ordering::Relaxed);
        self.max_offset_ns.store(max_offset, Ordering::Relaxed);
        self.cal_seq.store(prev.wrapping_add(2), Ordering::Release);
    }

    #[inline]
    fn read_calibration(&self) -> Option<(i64, i64)> {
        for _ in 0..SEQLOCK_READ_BUDGET {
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

    /// Advances the local sans-IO physical clock reference monotonically, refusing inputs past
    /// [`MAX_HLC_OBSERVE_NS`] with [`LimboError::InvalidArgument`].
    pub fn advance_local_ns(&self, local_ns: u64) -> Result<u64> {
        let valid = validate_remote_ns(local_ns)?;
        Ok(atomic_raise_floor(&self.local_now_ns, valid))
    }

    /// Kulkarni's HLC receive rule: advances the monotonic floor to at least `remote_ts_ns`,
    /// refusing values past [`MAX_HLC_OBSERVE_NS`] with [`LimboError::InvalidArgument`].
    pub fn observe_remote_ns(&self, remote_ts_ns: u64) -> Result<u64> {
        let valid = validate_remote_ns(remote_ts_ns)?;
        Ok(atomic_raise_floor(&self.hlc_floor_ns, valid))
    }

    /// Issues a strictly increasing monotonic commit timestamp, returning
    /// [`LimboError::IntegerOverflow`] if the HLC floor has exhausted `u64`.
    pub fn try_next_monotonic_ts(&self) -> Result<u64> {
        let bounds = self.now_bounds();
        atomic_try_next_strict(&self.hlc_floor_ns, bounds.latest_ns)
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
        u64::try_from(shifted)
            .unwrap_or(MAX_HLC_OBSERVE_NS)
            .min(MAX_HLC_OBSERVE_NS)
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

    /// Advances the physical clock input monotonically (backward values leave the floor
    /// unchanged), refusing inputs past [`MAX_HLC_OBSERVE_NS`] with
    /// [`LimboError::InvalidArgument`].
    pub fn advance_ns(&self, physical_ns: u64) -> Result<u64> {
        let valid = validate_remote_ns(physical_ns)?;
        Ok(atomic_raise_floor(&self.floor_ns, valid))
    }

    /// Kulkarni's HLC receive rule, refusing values past [`MAX_HLC_OBSERVE_NS`] with
    /// [`LimboError::InvalidArgument`].
    pub fn observe_ns(&self, remote_ns: u64) -> Result<u64> {
        let valid = validate_remote_ns(remote_ns)?;
        Ok(atomic_raise_floor(&self.floor_ns, valid))
    }

    /// Issues a strictly increasing monotonic timestamp, returning
    /// [`LimboError::IntegerOverflow`] if the clock floor has reached `u64::MAX`.
    pub fn try_next_monotonic_ts(&self) -> Result<u64> {
        atomic_try_next_strict(&self.floor_ns, 0)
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

    /// Advances simulated physical time in one seqlock publication (applying configured
    /// `drift_ppm`). Call once per daemon refresh interval (`<= lease_duration_ns`) to model
    /// continuous in-lease renewals.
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
                u64::try_from(scaled).unwrap_or(MAX_HLC_OBSERVE_NS)
            }
        };
        st.physical_ns = st
            .physical_ns
            .saturating_add(drifted_delta)
            .min(MAX_HLC_OBSERVE_NS);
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

    /// Kulkarni's HLC receive rule, refusing values past [`MAX_HLC_OBSERVE_NS`] with
    /// [`LimboError::InvalidArgument`].
    pub fn observe_remote_ns(&self, remote_ts_ns: u64) -> Result<u64> {
        self.reader.observe_remote_ns(remote_ts_ns)
    }

    /// Issues a strictly increasing monotonic commit timestamp, returning
    /// [`LimboError::IntegerOverflow`] if the HLC floor has exhausted `u64`.
    pub fn try_next_monotonic_ts(&self) -> Result<u64> {
        self.reader.try_next_monotonic_ts()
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

    /// [`ShmBoundedClock::now_bounds_checked`] on the underlying reader.
    #[inline]
    #[must_use]
    pub fn now_bounds_checked(&self) -> Option<TimeInterval> {
        self.reader.now_bounds_checked()
    }

    /// Total proven anomalous clock steps detected by the underlying [`ShmBoundedClock`].
    #[inline]
    #[must_use]
    pub fn detected_steps(&self) -> u64 {
        self.reader.detected_steps()
    }

    /// Total lease-gap uncertainty widenings observed by the underlying [`ShmBoundedClock`].
    #[inline]
    #[must_use]
    pub fn lease_gap_widenings(&self) -> u64 {
        self.reader.lease_gap_widenings()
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A checked reading answers for its own observation: `None` while the sample is disrupted,
    /// whatever a later reading does to the shared flag, and `Some` once synchronized again.
    #[test]
    fn a_checked_reading_answers_for_its_own_observation() {
        let clock = SimulatedBoundedClock::new(1_000, 10, 1_000_000).unwrap();
        let synchronized = clock.now_bounds_checked().unwrap();
        assert!(synchronized.earliest_ns <= synchronized.latest_ns);
        clock.set_disrupted(true);
        assert_eq!(clock.now_bounds_checked(), None);
        clock.set_disrupted(false);
        clock.advance_ns(100);
        let recovered = clock.now_bounds_checked().unwrap();
        assert!(recovered.latest_ns >= synchronized.latest_ns);
        assert!(!clock.is_disrupted());
    }

    /// Repro 1B of REV-P14-6-F1-SCHEMA-R3 P1: a remote timestamp observed inside the lease, ahead
    /// of the physical `latest`, raises the floor without making the clock unsynchronized; one at
    /// the lease's expiry still fails it closed.
    #[test]
    fn a_remote_timestamp_ahead_of_the_physical_clock_leaves_it_synchronized() {
        let clock = SimulatedBoundedClock::new(1_000, 10, 1_000_000).unwrap();
        assert_eq!(
            clock.now_bounds_checked(),
            Some(TimeInterval {
                earliest_ns: 995,
                latest_ns: 1_005
            })
        );
        assert_eq!(clock.observe_remote_ns(1_006).unwrap(), 1_006);
        for call in 1..=2 {
            assert_eq!(
                clock.now_bounds_checked(),
                Some(TimeInterval {
                    earliest_ns: 995,
                    latest_ns: 1_006
                }),
                "call {call}"
            );
        }
        assert!(!clock.is_disrupted());
        assert_eq!(clock.detected_steps(), 0);
        assert_eq!(clock.observe_remote_ns(1_001_005).unwrap(), 1_001_005);
        assert_eq!(
            clock.now_bounds_checked(),
            None,
            "a floor at the lease's expiry fails closed"
        );
    }

    /// REV-P14-6-F1-SCHEMA-R3 P1: a physical step back from `latest == 1005` to `505` is refused
    /// on every publication behind the pre-step `latest`, and accepted again once a publication
    /// reaches it.
    #[test]
    fn a_backward_step_is_refused_until_the_clock_regains_its_pre_step_latest() {
        let clock = SimulatedBoundedClock::new(1_000, 10, 1_000_000).unwrap();
        assert_eq!(clock.now_bounds_checked().map(|b| b.latest_ns), Some(1_005));
        clock.inject_clock_jump_ns(-500);
        assert_eq!(clock.now_bounds_checked(), None, "latest 505");
        assert_eq!(clock.now_bounds_checked(), None, "latest 505, read again");
        assert_eq!(clock.detected_steps(), 1);
        for latest in 506..1_005u64 {
            clock.advance_ns(1);
            assert_eq!(clock.now_bounds_checked(), None, "latest {latest}");
        }
        clock.advance_ns(1);
        let regained = clock.now_bounds_checked().expect("latest 1005 is accepted");
        assert_eq!(regained.earliest_ns, 995);
        assert!(regained.latest_ns >= 1_005, "{regained:?}");
        assert!(!clock.is_disrupted());
    }

    /// REV-P14-6-F1-SCHEMA-R3 P3: the conservative sample a seqlock read falls back to when it
    /// runs out of attempts carries whatever sequence the writer left, which can be the very
    /// publication it was writing. Judging it fails closed and leaves that healthy publication
    /// to be accepted by the next reading.
    #[test]
    fn a_contended_read_never_pins_a_healthy_publication_as_disrupted() {
        let start = 1u64 << 34;
        let cell = Arc::new(ShmClockCell::new_local(
            start - 4,
            start,
            start + LEASE,
            ShmClockStatus::Synchronized,
        ));
        let clock = ShmBoundedClock::from_cell(Arc::clone(&cell));
        assert!(clock.now_bounds_checked().is_some());
        let next = start + TICK;
        let healthy = cell
            .publish(next - 4, next, next + LEASE, ShmClockStatus::Synchronized)
            .unwrap();
        let (generation, state) = clock.try_read_state().unwrap();
        assert!(clock.claim(generation));
        let floor = clock.hlc_floor_ns.load(Ordering::Acquire);
        let (judged, (_, synchronized)) =
            clock.judge(state, &ShmClockSample::disrupted(healthy), floor);
        clock.publish_state(generation, judged);
        assert!(!synchronized, "the contended reading fails closed");
        assert_eq!(
            clock.now_bounds_checked(),
            Some(TimeInterval {
                earliest_ns: next - 4,
                latest_ns: next
            })
        );
    }

    /// The simulated daemon's lease and one in-lease tick, in simulated nanoseconds.
    const LEASE: u64 = 1 << 16;
    const TICK: u64 = 1 << 12;
    /// A publication stepped past the prior lease carries `earliest == 1 (mod 4)`; every other
    /// publication `0 (mod 4)`.
    const STEPPED: u64 = 1;

    /// Race C of REV-P14-6-F1-SCHEMA-R2 P1: a reading taken while another reading is recording a
    /// publication stepped past the prior lease never accepts that publication as synchronized.
    #[test]
    fn a_reading_inside_anothers_transition_never_accepts_a_stepped_publication() {
        let start = 1u64 << 34;
        let cell = Arc::new(ShmClockCell::new_local(
            start - 4,
            start,
            start + LEASE,
            ShmClockStatus::Synchronized,
        ));
        let clock = ShmBoundedClock::from_cell(Arc::clone(&cell));
        assert!(clock.now_bounds_checked().is_some());
        let stepped = start + LEASE + TICK;
        cell.publish(
            stepped - 4 + STEPPED,
            stepped,
            stepped + LEASE,
            ShmClockStatus::Synchronized,
        )
        .unwrap();
        let inside = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&inside);
        *clock.in_transition.lock().unwrap() = Some(Box::new(move |c: &ShmBoundedClock| {
            seen.lock().unwrap().push(c.now_bounds_checked());
        }));
        assert_eq!(clock.now_bounds_checked(), None);
        assert_eq!(
            *inside.lock().unwrap(),
            [None],
            "the hook ran once, refused"
        );
        assert_eq!(clock.now_bounds_checked(), None);
        let recovered = stepped + TICK;
        cell.publish(
            recovered - 4,
            recovered,
            recovered + LEASE,
            ShmClockStatus::Synchronized,
        )
        .unwrap();
        assert_eq!(
            clock.now_bounds_checked(),
            Some(TimeInterval {
                earliest_ns: recovered - 4,
                latest_ns: recovered
            })
        );
    }

    /// Readers on real threads racing a publisher that steps the clock past its prior lease and
    /// then back into that lease never accept a stepped publication as synchronized, nor a bound
    /// behind true time (REV-P14-6-F1-SCHEMA-R2 P1). The clock has judged the first publication
    /// before any step: a reader with no prior lease has nothing to measure a step against.
    #[test]
    fn concurrent_readers_never_accept_a_stepped_publication() {
        let start = 1u64 << 34;
        let cell = Arc::new(ShmClockCell::new_local(
            start - 4,
            start,
            start + LEASE,
            ShmClockStatus::Synchronized,
        ));
        let clock = ShmBoundedClock::from_cell(Arc::clone(&cell));
        assert!(clock.now_bounds_checked().is_some());
        let truth = AtomicU64::new(start - 4);
        let reads = AtomicU64::new(0);
        let done = AtomicBool::new(false);
        let readers = 4u64;
        let (accepted, refused) = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..readers)
                .map(|_| {
                    scope.spawn(|| {
                        let (mut accepted, mut refused) = (0u64, 0u64);
                        while !done.load(Ordering::Acquire) {
                            let at_start = truth.load(Ordering::SeqCst);
                            match clock.now_bounds_checked() {
                                Some(bounds) => {
                                    assert_ne!(
                                        bounds.earliest_ns % 4,
                                        STEPPED,
                                        "a stepped publication was accepted: {bounds:?}"
                                    );
                                    assert!(
                                        bounds.latest_ns >= at_start,
                                        "latest {} accepted at true time {at_start}",
                                        bounds.latest_ns
                                    );
                                    accepted += 1;
                                }
                                None => refused += 1,
                            }
                            reads.fetch_add(1, Ordering::AcqRel);
                        }
                        (accepted, refused)
                    })
                })
                .collect();
            let wait_for_reads = || {
                let seen = reads.load(Ordering::Acquire);
                while reads.load(Ordering::Acquire) < seen + readers
                    && !handles.iter().any(|h| h.is_finished())
                {
                    std::hint::spin_loop();
                }
            };
            let mut lease = start + LEASE;
            for _ in 0..20_000u64 {
                let stepped = lease + TICK;
                lease = stepped + LEASE;
                cell.publish(
                    stepped - 4 + STEPPED,
                    stepped,
                    lease,
                    ShmClockStatus::Synchronized,
                )
                .unwrap();
                truth.store(stepped - 4 + STEPPED, Ordering::SeqCst);
                wait_for_reads();
                let recovered = stepped + TICK;
                lease = recovered + LEASE;
                cell.publish(
                    recovered - 4,
                    recovered,
                    lease,
                    ShmClockStatus::Synchronized,
                )
                .unwrap();
                truth.store(recovered - 4, Ordering::SeqCst);
                wait_for_reads();
            }
            done.store(true, Ordering::Release);
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .fold((0, 0), |(a, r), (x, y)| (a + x, r + y))
        });
        assert!(
            accepted > 0 && refused > 0,
            "{accepted} accepted, {refused} refused"
        );
    }

    /// REV-P14-6-F1-SCHEMA-R4 P3: a publication whose `latest` moves forward inside the lease
    /// while its `earliest` falls behind the safe floor is refused, and every reading of it
    /// reports that publication's `latest`, never the floor it held before.
    #[test]
    fn an_earliest_only_step_back_reports_one_latest_on_every_reading() {
        let start = 1u64 << 34;
        let cell = Arc::new(ShmClockCell::new_local(
            start - 4,
            start,
            start + LEASE,
            ShmClockStatus::Synchronized,
        ));
        let clock = ShmBoundedClock::from_cell(Arc::clone(&cell));
        assert!(clock.now_bounds_checked().is_some());
        let next = start + TICK;
        cell.publish(start - 8, next, next + LEASE, ShmClockStatus::Synchronized)
            .unwrap();
        for call in 1..=2 {
            assert_eq!(
                clock.now_bounds(),
                TimeInterval {
                    earliest_ns: start - 8,
                    latest_ns: next
                },
                "call {call}"
            );
        }
        assert_eq!(clock.now_bounds_checked(), None);
        assert_eq!(clock.detected_steps(), 1);
    }

    /// REV-P14-6-F1-SCHEMA-R4 P4: a publication behind the record's `latest` can't extend the
    /// lease later publications are measured against, so a leap past the last trusted lease is
    /// still caught as a step.
    #[test]
    fn a_step_back_with_a_far_lease_never_hides_a_later_leap_past_the_trusted_lease() {
        let start = 1u64 << 34;
        let cell = Arc::new(ShmClockCell::new_local(
            start - 4,
            start,
            start + LEASE,
            ShmClockStatus::Synchronized,
        ));
        let clock = ShmBoundedClock::from_cell(Arc::clone(&cell));
        assert!(clock.now_bounds_checked().is_some());
        let back = start - TICK;
        cell.publish(back - 4, back, u64::MAX, ShmClockStatus::Synchronized)
            .unwrap();
        assert_eq!(clock.now_bounds_checked(), None, "a step back");
        assert_eq!(clock.detected_steps(), 1);
        let leap = start + LEASE + TICK;
        cell.publish(
            leap - 4 + STEPPED,
            leap,
            leap + LEASE,
            ShmClockStatus::Synchronized,
        )
        .unwrap();
        assert_eq!(
            clock.now_bounds_checked(),
            None,
            "a leap past the trusted lease"
        );
        assert_eq!(clock.detected_steps(), 2);
    }
}
