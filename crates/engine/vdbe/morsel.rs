//! Morsel-driven parallel execution: a scan with its filter and aggregates, and a hash join's
//! probe side, spread over the machine's cores (the query-speed plan's step 6, G5 step 3; Leis et
//! al., "Morsel-Driven Parallelism", SIGMOD 2014). docs/design/executor.md section 8 states the
//! design, its sources and what would falsify it.
//!
//! The input is cut into morsels, contiguous runs of rows that a dispatcher (one atomic counter)
//! hands to whichever worker asks next, so a slow worker takes fewer morsels and no worker waits
//! on a fixed share. Each worker folds its morsels into its own partial state; the partials merge
//! once every worker ends. Nothing here is a picked number: the worker count and the morsel size
//! come from [`choose_degree`], which minimizes a cost model whose terms are measured on the
//! running machine ([`MachineCosts`]) and in the running statement (a pilot run's cost per row).
//!
//! Answers are the same at every worker count and morsel size: counts and integer sums are exact,
//! REAL sums are exact until their one final rounding ([`ExactSum`], Shewchuk 1997), MIN and MAX
//! break ties by the earliest row, groups come out in key order, and a join's matches come out in
//! probe-row order. `ParallelMode::Off` (the default) runs the same code on one thread.

use std::cmp::Ordering as CmpOrdering;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::alloc::TryClone;
use crate::numeric::Numeric;
use crate::types::Value;
use crate::RealSums;

/// The switch: parallel execution is off until a caller turns it on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ParallelMode {
    /// One thread, the same pipeline code.
    #[default]
    Off,
    /// Workers as [`choose_degree`] picks them from measured costs.
    On,
}

/// What a parallel run refuses, and why.
#[derive(Debug, thiserror::Error)]
pub enum MorselError {
    #[error(
        "the statement's memory budget of {budget} bytes would be passed: {asked} more bytes asked with {used} in use"
    )]
    MemoryBudget {
        asked: usize,
        used: usize,
        budget: usize,
    },
    #[error("the machine's core count could not be read: {0}")]
    Cores(std::io::Error),
    #[error("a worker thread could not start: {0}")]
    Spawn(std::io::Error),
    #[error("worker {worker} ended without an answer")]
    WorkerLost { worker: usize },
    #[error("{what} overflowed")]
    Overflow { what: &'static str },
    #[error("integer overflow")]
    IntegerOverflow,
    #[error("column {column} is past the row's {width} columns")]
    NoColumn { column: usize, width: usize },
    #[error("SUM over a {kind} value is not a parallel aggregate")]
    Unsupported { kind: &'static str },
    #[error("out of memory")]
    Alloc,
    /// The copied loop body raised an error or stopped short: the serial loop answers, and
    /// raises any error the statement has its own way (lane qs6-7).
    #[error("the loop body declined: {0}")]
    Body(Box<crate::LimboError>),
    #[error("reading the table: {0}")]
    Storage(Box<crate::LimboError>),
    #[error("the table's b-tree is malformed: {0}")]
    Corrupt(&'static str),
}

impl From<std::collections::TryReserveError> for MorselError {
    fn from(_: std::collections::TryReserveError) -> Self {
        MorselError::Alloc
    }
}

/// A running mean of measured nanoseconds: O(1) memory, every sample weighted alike, so it
/// follows the machine as samples accumulate without a picked smoothing factor.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct MeanNanos {
    samples: u64,
    mean: f64,
}

impl MeanNanos {
    pub fn record(&mut self, nanos: f64) {
        // A duration read from `Instant` is finite and non-negative; anything else is not a sample.
        if !nanos.is_finite() || nanos < 0.0 {
            return;
        }
        self.samples = self.samples.saturating_add(1);
        self.mean += (nanos - self.mean) / self.samples as f64;
    }

    pub fn mean(&self) -> Option<f64> {
        if self.samples == 0 {
            None
        } else {
            Some(self.mean)
        }
    }

    pub fn samples(&self) -> u64 {
        self.samples
    }
}

fn nanos(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1e9
}

/// The machine's side of the cost model, measured where it runs and refined by every parallel
/// run: its cores, what starting a worker costs, and what one dispatch (a morsel claimed) costs.
#[derive(Clone, Debug)]
pub struct MachineCosts {
    /// The cores the runs may use: the machine's, or fewer when capped.
    cores: NonZeroUsize,
    /// The machine's cores, measured or stated.
    machine: NonZeroUsize,
    worker_start: MeanNanos,
    dispatch: MeanNanos,
}

impl MachineCosts {
    /// Measures this machine: its cores from the OS, one worker started and joined, one dispatch.
    pub fn measure() -> Result<Self, MorselError> {
        let cores = std::thread::available_parallelism().map_err(MorselError::Cores)?;
        let mut costs = MachineCosts {
            cores,
            machine: cores,
            worker_start: MeanNanos::default(),
            dispatch: MeanNanos::default(),
        };
        let before = Instant::now();
        let began = std::thread::scope(|scope| {
            let handle = std::thread::Builder::new()
                .spawn_scoped(scope, Instant::now)
                .map_err(MorselError::Spawn)?;
            handle
                .join()
                .map_err(|_| MorselError::WorkerLost { worker: 1 })
        })?;
        costs
            .worker_start
            .record(nanos(began.saturating_duration_since(before)));
        let next = AtomicUsize::new(0);
        let before = Instant::now();
        next.fetch_add(1, Ordering::Relaxed);
        costs.dispatch.record(nanos(before.elapsed()));
        Ok(costs)
    }

    /// Costs stated by the caller: a model fed from elsewhere, or a test's fixed machine.
    pub fn stated(cores: NonZeroUsize, worker_start_nanos: f64, dispatch_nanos: f64) -> Self {
        let mut costs = MachineCosts {
            cores,
            machine: cores,
            worker_start: MeanNanos::default(),
            dispatch: MeanNanos::default(),
        };
        costs.worker_start.record(worker_start_nanos);
        costs.dispatch.record(dispatch_nanos);
        costs
    }

    pub fn cores(&self) -> NonZeroUsize {
        self.cores
    }

    /// Caps the cores the runs may use at `cap`, never past the machine's (`None`: every core).
    pub fn cap(&mut self, cap: Option<NonZeroUsize>) {
        self.cores = cap.map_or(self.machine, |cap| cap.min(self.machine));
    }

    pub fn worker_start(&self) -> MeanNanos {
        self.worker_start
    }

    pub fn dispatch(&self) -> MeanNanos {
        self.dispatch
    }
}

/// How a pipeline runs: on one thread, or on `workers` threads (the caller's among them) taking
/// morsels of `morsel_rows` rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Degree {
    Serial,
    Parallel {
        workers: NonZeroUsize,
        morsel_rows: NonZeroUsize,
    },
}

/// The narrow hook that picks serial or parallel, for `rows` rows still to run at `row_nanos`
/// each (measured by the statement's pilot run).
///
/// The model: with `k` workers and morsels of `m` rows over `n` rows of work `W = n * r`, a run
/// takes `(k - 1) * s` to start the workers, `W / k` to do the work, `(n / m) * d / k` to claim the
/// morsels, and up to `m * r` waiting on the last morsel. For each `k` up to the cores, `m` is the
/// integer nearest the minimum of the last two terms (`m = sqrt(n * d / (k * r))`, bounded so each
/// worker has a morsel); the `k` with the least time wins, and serial (`W`) wins when no `k` beats
/// it, so a short statement stays on one thread.
pub fn choose_degree(
    mode: ParallelMode,
    rows: usize,
    row_nanos: f64,
    costs: &MachineCosts,
) -> Degree {
    if mode == ParallelMode::Off || rows < 2 || !row_nanos.is_finite() || row_nanos <= 0.0 {
        return Degree::Serial;
    }
    let (Some(start), Some(dispatch)) = (costs.worker_start.mean(), costs.dispatch.mean()) else {
        return Degree::Serial;
    };
    let n = rows as f64;
    let work = n * row_nanos;
    let mut best_time = work;
    let mut best = Degree::Serial;
    let most = costs.cores.get().min(rows);
    for k in 2..=most {
        let kf = k as f64;
        let Some(per_worker) = rows.checked_div(k) else {
            continue;
        };
        let m = morsel_rows(n, kf, row_nanos, dispatch, per_worker.max(1));
        let mf = m as f64;
        let time = (kf - 1.0) * start + work / kf + (n / mf) * dispatch / kf + mf * row_nanos;
        if time < best_time {
            if let (Some(workers), Some(morsel_rows)) = (NonZeroUsize::new(k), NonZeroUsize::new(m))
            {
                best_time = time;
                best = Degree::Parallel {
                    workers,
                    morsel_rows,
                };
            }
        }
    }
    best
}

/// The least integer `m` in `1..=most` with `k * r * m^2 >= n * d`: the minimum of
/// `(n / m) * d / k + m * r`, found by bisection (at most one step per bit of `most`).
fn morsel_rows(n: f64, k: f64, row_nanos: f64, dispatch: f64, most: usize) -> usize {
    let target = n * dispatch;
    let reaches = |m: usize| {
        let mf = m as f64;
        k * row_nanos * mf * mf >= target
    };
    let (mut low, mut high) = (1usize, most);
    while low < high {
        let mid = low.saturating_add(high.saturating_sub(low) / 2);
        if reaches(mid) {
            high = mid;
        } else {
            low = mid.saturating_add(1);
        }
    }
    low
}

/// The statement's memory, shared by its workers: each charge is refused once the total would pass
/// the limit, so no worker allocates past what the statement has left.
#[derive(Debug)]
pub struct MemoryBudget {
    limit: usize,
    used: AtomicUsize,
}

impl MemoryBudget {
    pub fn new(limit: usize) -> Self {
        MemoryBudget {
            limit,
            used: AtomicUsize::new(0),
        }
    }

    pub fn charge(&self, bytes: usize) -> Result<(), MorselError> {
        self.used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes).filter(|total| *total <= self.limit)
            })
            .map(|_| ())
            .map_err(|used| MorselError::MemoryBudget {
                asked: bytes,
                used,
                budget: self.limit,
            })
    }

    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}

/// One pipeline (scan to its next breaker), run morsel by morsel into partial states.
pub trait Pipeline: Sync {
    type Partial: Send;
    /// How many input rows the pipeline reads.
    fn rows(&self) -> usize;
    fn empty(&self) -> Self::Partial;
    /// Whether the pipeline holds all it needs (a LIMIT's rows, lane qs6-8): no more morsels are
    /// claimed. It is asked before each claim, and a morsel claimed runs, so the morsels run are a
    /// prefix of the input.
    fn done(&self) -> bool {
        false
    }
    /// Folds the rows of `rows` (input row positions) into `partial`.
    fn run(
        &self,
        rows: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError>;
    /// Folds a worker's partial into another.
    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError>;
}

/// What a run did: the workers that ran, its morsels, and the pilot's share.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RunStats {
    pub workers: usize,
    pub morsels: usize,
    pub morsel_rows: usize,
    pub pilot_rows: usize,
}

/// Runs a pipeline as the switch and the measured costs say: a pilot on the caller's thread first,
/// in morsels doubling from one row, until it has run as long as starting one worker costs (before
/// then no parallel plan can win) or the input ends; then the rest at [`choose_degree`]'s degree.
pub fn execute<P: Pipeline>(
    pipeline: &P,
    mode: ParallelMode,
    costs: &mut MachineCosts,
    budget: &MemoryBudget,
) -> Result<(P::Partial, RunStats), MorselError> {
    let total = pipeline.rows();
    let mut partial = pipeline.empty();
    let mut stats = RunStats {
        workers: 1,
        ..RunStats::default()
    };
    let Some(start_nanos) = costs
        .worker_start
        .mean()
        .filter(|_| mode == ParallelMode::On)
    else {
        pipeline.run(0..total, &mut partial, budget)?;
        stats.morsels = 1;
        stats.morsel_rows = total;
        stats.pilot_rows = total;
        return Ok((partial, stats));
    };
    let began = Instant::now();
    let mut done = 0usize;
    let mut size = 1usize;
    // Ends: every pass moves `done` forward by at least one row, and `done` stops at `total`.
    while done < total && !pipeline.done() {
        let end = done.saturating_add(size).min(total);
        pipeline.run(done..end, &mut partial, budget)?;
        stats.morsels = stats.morsels.saturating_add(1);
        done = end;
        if nanos(began.elapsed()) >= start_nanos {
            break;
        }
        size = size.saturating_mul(2);
    }
    stats.pilot_rows = done;
    let rest = total.saturating_sub(done);
    if rest == 0 || pipeline.done() {
        return Ok((partial, stats));
    }
    let row_nanos = nanos(began.elapsed()) / done.max(1) as f64;
    let degree = choose_degree(mode, rest, row_nanos, costs);
    let (more, run) = execute_at(pipeline, done, degree, Some(costs), budget)?;
    pipeline.merge(&mut partial, more, budget)?;
    stats.workers = run.workers;
    stats.morsels = stats.morsels.saturating_add(run.morsels);
    stats.morsel_rows = run.morsel_rows;
    Ok((partial, stats))
}

/// Runs a pipeline's rows from `first` on at a stated degree; `costs`, when given, learns this
/// run's worker starts and dispatches.
pub fn execute_at<P: Pipeline>(
    pipeline: &P,
    first: usize,
    degree: Degree,
    costs: Option<&mut MachineCosts>,
    budget: &MemoryBudget,
) -> Result<(P::Partial, RunStats), MorselError> {
    let total = pipeline.rows();
    let rest = total.saturating_sub(first);
    let (workers, morsel_rows) = match degree {
        Degree::Parallel {
            workers,
            morsel_rows,
        } if workers.get() > 1 && rest > 0 => (workers.get(), morsel_rows.get()),
        _ => {
            let mut partial = pipeline.empty();
            pipeline.run(first..total.max(first), &mut partial, budget)?;
            return Ok((
                partial,
                RunStats {
                    workers: 1,
                    morsels: 1,
                    morsel_rows: rest,
                    pilot_rows: 0,
                },
            ));
        }
    };
    let morsels = rest.div_ceil(morsel_rows);
    let next = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);
    // One worker's loop: claim a morsel, run it, until the morsels run out or a worker fails.
    let work = || -> WorkerResult<P::Partial> {
        let mut partial = pipeline.empty();
        let mut claim_nanos = 0.0;
        let mut claims = 0u64;
        // Ends: each pass takes the next morsel index, and indexes past `morsels` end the loop.
        loop {
            // Asked before the claim, so every morsel claimed runs (lane qs6-8).
            if pipeline.done() {
                break;
            }
            let before = Instant::now();
            let index = next.fetch_add(1, Ordering::Relaxed);
            claim_nanos += nanos(before.elapsed());
            claims = claims.saturating_add(1);
            if index >= morsels || stop.load(Ordering::Relaxed) {
                break;
            }
            let low = index
                .checked_mul(morsel_rows)
                .and_then(|offset| offset.checked_add(first))
                .ok_or(MorselError::Overflow {
                    what: "a morsel's first row",
                });
            let ran = low.and_then(|low| {
                pipeline.run(
                    low..low.saturating_add(morsel_rows).min(total),
                    &mut partial,
                    budget,
                )
            });
            if let Err(error) = ran {
                stop.store(true, Ordering::Relaxed);
                return WorkerResult {
                    partial: Err(error),
                    claim_nanos,
                    claims,
                    began: Instant::now(),
                };
            }
        }
        WorkerResult {
            partial: Ok(partial),
            claim_nanos,
            claims,
            began: Instant::now(),
        }
    };
    let work = &work;
    let mut started = 1usize;
    let outcome = std::thread::scope(|scope| -> Result<Joined<P::Partial>, MorselError> {
        let mut handles = Vec::new();
        handles.try_reserve_exact(workers.saturating_sub(1))?;
        for _ in 1..workers {
            let spawned_at = Instant::now();
            let spawned = std::thread::Builder::new().spawn_scoped(scope, move || {
                let began = Instant::now();
                let mut result = work();
                result.began = began;
                result
            });
            match spawned {
                Ok(handle) => {
                    handles.push((spawned_at, handle));
                    started = started.saturating_add(1);
                }
                // The workers that started, the caller's thread among them, take every morsel.
                Err(_) => break,
            }
        }
        let mine = work();
        let mut results = Vec::new();
        results.try_reserve_exact(handles.len().saturating_add(1))?;
        let mut starts = Vec::new();
        starts.try_reserve_exact(handles.len())?;
        results.push(mine);
        let mut lost = None;
        for (worker, (spawned_at, handle)) in handles.into_iter().enumerate() {
            match handle.join() {
                Ok(result) => {
                    starts.push(nanos(result.began.saturating_duration_since(spawned_at)));
                    results.push(result);
                }
                Err(_) => lost = Some(worker.saturating_add(1)),
            }
        }
        match lost {
            Some(worker) => Err(MorselError::WorkerLost { worker }),
            None => Ok((results, starts)),
        }
    })?;
    let (results, starts) = outcome;
    if let Some(costs) = costs {
        for start in starts {
            costs.worker_start.record(start);
        }
        for result in &results {
            if result.claims > 0 {
                costs
                    .dispatch
                    .record(result.claim_nanos / result.claims as f64);
            }
        }
    }
    let mut merged = pipeline.empty();
    for result in results {
        pipeline.merge(&mut merged, result.partial?, budget)?;
    }
    Ok((
        merged,
        RunStats {
            workers: started,
            morsels,
            morsel_rows,
            pilot_rows: 0,
        },
    ))
}

/// Every worker's result, and each started worker's start latency in nanoseconds.
type Joined<T> = (Vec<WorkerResult<T>>, Vec<f64>);

struct WorkerResult<T> {
    partial: Result<T, MorselError>,
    claim_nanos: f64,
    claims: u64,
    began: Instant,
}

/// A REAL sum kept exact until its one rounding: the non-overlapping partials of Shewchuk's
/// "Adaptive Precision Floating-Point Arithmetic" (1997), as Python's `math.fsum` keeps them, and
/// a count of [`CARRY_UNIT`]s the partials hand on (lane R4). The sum of a set of doubles is then
/// one number whatever the order they arrive in, so a parallel sum equals the serial one, even
/// where a running sum passes the double's range and comes back. Finite partials never overlap,
/// so there are at most as many as the double's exponent range over its precision (2098 / 53,
/// about 40): the bound is the format's.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExactSum {
    /// Each below [`CARRY_UNIT`], so together below twice it.
    partials: Vec<f64>,
    /// The sum's multiple of [`CARRY_UNIT`] the partials don't hold.
    carry: i64,
    /// The sum of the non-finite inputs.
    special: Option<f64>,
}

/// 2^1021, the unit of [`ExactSum`]'s carry. An input below it, a partial below it and the
/// partials' sum below twice it add to less than 2^1023, so no step of the two-sum overflows: a
/// finite binary64 is below 2^1024 (IEEE 754-2019, table 3.5: emax 1023).
const CARRY_UNIT: f64 = f64::from_bits(0x7FC0_0000_0000_0000);
/// 2^-1021, a normal double, so scaling by it is exact down to the subnormals.
const CARRY_UNIT_INVERSE: f64 = f64::from_bits(0x0020_0000_0000_0000);

impl ExactSum {
    pub fn add(&mut self, value: f64) -> Result<(), MorselError> {
        if !value.is_finite() {
            self.special = Some(self.special.map_or(value, |special| special + value));
            return Ok(());
        }
        let mut x = self.carry_out(value)?;
        let mut kept = 0usize;
        let count = self.partials.len();
        for j in 0..count {
            let Some(mut y) = self.partials.get(j).copied() else {
                break;
            };
            if x.abs() < y.abs() {
                std::mem::swap(&mut x, &mut y);
            }
            let high = x + y;
            let low = y - (high - x);
            if low != 0.0 {
                if let Some(slot) = self.partials.get_mut(kept) {
                    *slot = low;
                }
                kept = kept.saturating_add(1);
            }
            x = high;
        }
        self.partials.truncate(kept);
        let x = self.carry_out(x)?;
        self.partials.try_reserve(1)?;
        self.partials.push(x);
        Ok(())
    }

    /// Moves `value`'s whole [`CARRY_UNIT`]s into the carry and returns the rest, below one. Each
    /// step is exact: it changes only the bits from the unit's up. A finite double holds at most
    /// seven units.
    fn carry_out(&mut self, mut value: f64) -> Result<f64, MorselError> {
        let overflow = || MorselError::Overflow {
            what: "an exact sum's carry",
        };
        while value >= CARRY_UNIT {
            value -= CARRY_UNIT;
            self.carry = self.carry.checked_add(1).ok_or_else(overflow)?;
        }
        while value <= -CARRY_UNIT {
            value += CARRY_UNIT;
            self.carry = self.carry.checked_sub(1).ok_or_else(overflow)?;
        }
        Ok(value)
    }

    pub fn merge(&mut self, other: &ExactSum) -> Result<(), MorselError> {
        for partial in &other.partials {
            self.add(*partial)?;
        }
        self.carry = self
            .carry
            .checked_add(other.carry)
            .ok_or(MorselError::Overflow {
                what: "an exact sum's carry",
            })?;
        if let Some(special) = other.special {
            self.add(special)?;
        }
        Ok(())
    }

    /// The sum as a payload slot's bytes (lane G8, the serial loop under `RealSums::Exact`): a tag
    /// for `special` (0 none, 1 plus infinity, 2 minus infinity), the carry's eight bytes, then
    /// each partial's bits. A NaN special has none: the caller keeps it as SQLite's NULL.
    pub(crate) fn write_to(&self, out: &mut crate::alloc::Vec<u8>) -> Result<(), MorselError> {
        out.clear();
        out.try_reserve_exact(
            self.partials
                .len()
                .saturating_add(1)
                .saturating_mul(8)
                .saturating_add(1),
        )?;
        out.push(match self.special {
            Some(special) if special > 0.0 => 1,
            Some(_) => 2,
            None => 0,
        });
        out.extend_from_slice(&self.carry.to_le_bytes());
        for partial in &self.partials {
            out.extend_from_slice(&partial.to_bits().to_le_bytes());
        }
        Ok(())
    }

    /// The sum [`ExactSum::write_to`] wrote.
    pub(crate) fn read_from(bytes: &[u8]) -> Result<ExactSum, MorselError> {
        let (tag, rest) = bytes
            .split_first()
            .ok_or(MorselError::Corrupt("an exact sum's bytes are empty"))?;
        let special = match tag {
            0 => None,
            1 => Some(f64::INFINITY),
            2 => Some(f64::NEG_INFINITY),
            _ => return Err(MorselError::Corrupt("an exact sum's tag")),
        };
        let (carry, rest) = rest
            .split_first_chunk::<8>()
            .ok_or(MorselError::Corrupt("an exact sum's carry"))?;
        let carry = i64::from_le_bytes(*carry);
        let mut partials = Vec::new();
        partials.try_reserve_exact(rest.len() / 8)?;
        for chunk in rest.chunks(8) {
            let bits: [u8; 8] = chunk
                .try_into()
                .map_err(|_| MorselError::Corrupt("an exact sum's partial"))?;
            partials.push(f64::from_bits(u64::from_le_bytes(bits)));
        }
        Ok(ExactSum {
            partials,
            carry,
            special,
        })
    }

    /// Whether the sum met both infinities: SQLite's sum is then NULL.
    pub(crate) fn is_nan(&self) -> bool {
        self.special.is_some_and(f64::is_nan)
    }

    /// The exact sum of the finite inputs rounded once to the nearest double, ties to even; with
    /// non-finite inputs, their sum. The finite inputs' exact sum is a real number however far
    /// past the double's range, so it never turns an infinite input into NaN (lane R5).
    pub fn value(&self) -> f64 {
        if let Some(special) = self.special {
            return special;
        }
        let partials = self.partials.iter().rev().copied();
        match i8::try_from(self.carry) {
            Ok(0) => round_once(partials),
            // The carry's units are the largest partial (the others are below one), and the sum
            // is below 2^1023, so no step of the rounding overflows.
            Ok(units @ -2..=2) => {
                round_once(std::iter::once(f64::from(units) * CARRY_UNIT).chain(partials))
            }
            // The sum is at least one unit: rounded at 2^-1021 its size, where no step overflows,
            // then scaled back, which is exact or past the range an infinity. A partial below 1
            // there counts only by its sign (it settles a tie), so one that would vanish keeps it.
            Ok(units @ -9..=9) => {
                let scaled = partials.map(|partial| {
                    let scaled = partial * CARRY_UNIT_INVERSE;
                    if scaled == 0.0 && partial != 0.0 {
                        f64::from_bits(1).copysign(partial)
                    } else {
                        scaled
                    }
                });
                round_once(std::iter::once(f64::from(units)).chain(scaled)) * CARRY_UNIT
            }
            // At least (10 - 2) units, 2^1024: past the range.
            _ if self.carry < 0 => f64::NEG_INFINITY,
            _ => f64::INFINITY,
        }
    }
}

/// Non-overlapping partials, largest first, rounded once to the nearest double, ties to even
/// (`math.fsum`'s last step).
fn round_once(mut rest: impl Iterator<Item = f64>) -> f64 {
    let Some(mut high) = rest.next() else {
        return 0.0;
    };
    let mut low = 0.0;
    let mut below = None;
    while let Some(y) = rest.next() {
        let x = high;
        high = x + y;
        let rounded = high - x;
        low = y - rounded;
        if low != 0.0 {
            below = rest.next();
            break;
        }
    }
    if let Some(next) = below {
        if (low < 0.0 && next < 0.0) || (low > 0.0 && next > 0.0) {
            let y = low * 2.0;
            let x = high + y;
            if y == x - high {
                high = x;
            }
        }
    }
    high
}

/// A value as a grouping or join key: SQLite's numeric equality (an integral REAL equals its
/// INTEGER), text and blobs by their bytes.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum KeyPart {
    Null,
    Int(i64),
    Real(u64),
    Text(Box<str>),
    Blob(Box<[u8]>),
}

/// The doubles in `[-2^63, 2^63)`, the INTEGER range: an integral REAL in it is that INTEGER.
const I64_LOW: f64 = -9_223_372_036_854_775_808.0;
const I64_HIGH: f64 = 9_223_372_036_854_775_808.0;

pub(crate) fn key_part(value: &Value) -> KeyPart {
    match value {
        Value::Null => KeyPart::Null,
        Value::Numeric(Numeric::Integer(i)) => KeyPart::Int(*i),
        Value::Numeric(Numeric::Float(f)) => {
            let f = f64::from(*f);
            match integral(f) {
                Some(i) => KeyPart::Int(i),
                None => KeyPart::Real(f.to_bits()),
            }
        }
        Value::Text(text) => KeyPart::Text(Box::from(text.as_str())),
        Value::Blob(_) => KeyPart::Blob(Box::from(value.to_blob().unwrap_or_default())),
    }
}

/// The INTEGER an integral double in the INTEGER range equals, read from its bits (IEEE 754
/// binary64: 1 sign bit, 11 exponent bits biased by 1023, 52 fraction bits) without a lossy cast.
fn integral(f: f64) -> Option<i64> {
    if f.fract() != 0.0 || !(I64_LOW..I64_HIGH).contains(&f) {
        return None;
    }
    if f == 0.0 {
        return Some(0);
    }
    let bits = f.to_bits();
    let exponent = i32::try_from((bits >> 52) & 0x7ff)
        .ok()?
        .checked_sub(1075)?;
    let significand = i128::from((bits & 0xf_ffff_ffff_ffff) | 0x10_0000_0000_0000);
    let magnitude = if exponent >= 0 {
        significand.checked_shl(u32::try_from(exponent).ok()?)?
    } else {
        significand.checked_shr(exponent.unsigned_abs())?
    };
    let signed = if bits >> 63 == 1 {
        magnitude.checked_neg()?
    } else {
        magnitude
    };
    i64::try_from(signed).ok()
}

fn column(row: &[Value], column: usize) -> Result<&Value, MorselError> {
    row.get(column).ok_or(MorselError::NoColumn {
        column,
        width: row.len(),
    })
}

/// A comparison of a column with a constant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    Lt,
    Le,
    Eq,
    Ne,
    Gt,
    Ge,
}

/// One term of a scan's filter; a row passes when every term holds.
#[derive(Clone, Debug)]
pub enum Predicate {
    /// `column op constant`: false when either side is NULL, values compared as SQLite orders them.
    Compare {
        column: usize,
        op: CmpOp,
        value: Value,
    },
    IsNull {
        column: usize,
    },
    NotNull {
        column: usize,
    },
    /// `column op ?` (lane R9): a bound parameter, which only [`Predicate::bind`] turns into the
    /// `Compare` the pipelines test, once the statement runs.
    Parameter {
        column: usize,
        op: CmpOp,
        index: NonZeroUsize,
        /// The comparison's affinity, the serial loop's (`comparison_affinity`).
        affinity: crate::vdbe::affinity::Affinity,
    },
}

impl Predicate {
    /// The term with its parameter's bound value (an unbound one NULL, as `Variable` reads it),
    /// converted as the serial loop's comparison converts it (`Affinity::convert_for_compare`).
    /// The column's side needs no conversion: the shape takes a parameter only against an INTEGER
    /// or a REAL column, whose stored text is text no numeric affinity converts, and both
    /// pipelines read a REAL column's INTEGER as a REAL (`MorselAggregateData::reals`).
    pub(crate) fn bind(
        &self,
        parameters: &[Value],
        digits: crate::numeric::fp::FpDigits,
    ) -> Result<Predicate, MorselError> {
        let Predicate::Parameter {
            column,
            op,
            index,
            affinity,
        } = self
        else {
            return Ok(self.clone());
        };
        let bound = index
            .get()
            .checked_sub(1)
            .and_then(|at| parameters.get(at))
            .cloned()
            .unwrap_or(Value::Null);
        let value = match affinity.convert_for_compare(&bound, digits) {
            Some(either::Either::Left(converted)) => {
                converted.to_owned().map_err(|_| MorselError::Alloc)?
            }
            Some(either::Either::Right(converted)) => converted,
            None => bound,
        };
        Ok(Predicate::Compare {
            column: *column,
            op: *op,
            value,
        })
    }

    pub(crate) fn holds(&self, row: &[Value]) -> Result<bool, MorselError> {
        Ok(match self {
            Predicate::Parameter { .. } => {
                return Err(MorselError::Corrupt("a parameter's term tested unbound"))
            }
            Predicate::Compare {
                column: at,
                op,
                value,
            } => {
                let left = column(row, *at)?;
                if matches!(left, Value::Null) || matches!(value, Value::Null) {
                    return Ok(false);
                }
                let order = left.cmp(value);
                match op {
                    CmpOp::Lt => order == CmpOrdering::Less,
                    CmpOp::Le => order != CmpOrdering::Greater,
                    CmpOp::Eq => order == CmpOrdering::Equal,
                    CmpOp::Ne => order != CmpOrdering::Equal,
                    CmpOp::Gt => order == CmpOrdering::Greater,
                    CmpOp::Ge => order != CmpOrdering::Less,
                }
            }
            Predicate::IsNull { column: at } => matches!(column(row, *at)?, Value::Null),
            Predicate::NotNull { column: at } => !matches!(column(row, *at)?, Value::Null),
        })
    }
}

/// The rowids a scan reads (lane R11): those every term of `filter` on the rowid's alias column
/// `alias` admits, within `range`, each end inclusive, None unbounded: a term's bound that admits
/// every rowid on its side (an i64's end, a text or a blob as an upper bound) bounds nothing, so a
/// statement no term bounds, or bounds at both ends of the i64s, is a scan of the whole table. A
/// term admits the rowids [`Predicate::holds`] passes, as SQLite compares an INTEGER with the
/// value under NUMERIC affinity: an integer as itself, a real by its value (a start of 4.5 seeks
/// 5: `OP_SeekGE` in vdbe.c shifts the seek past the integer it truncates to), a text or a blob
/// no number reads as above every rowid, NULL true of none (`OP_SeekGE` jumps past the table for
/// one of them; the end's `OP_Gt` carries `SQLITE_JUMPIFNULL`, wherecode.c). It may admit rowids
/// the terms don't, never fewer: the terms still decide each row. When none is admitted,
/// `(Some(i64::MAX), Some(i64::MIN))`, which no rowid is between.
pub(crate) fn rowid_range(
    filter: &[Predicate],
    alias: usize,
    range: (Option<i64>, Option<i64>),
) -> (Option<i64>, Option<i64>) {
    let (mut lo, mut hi) = range;
    for term in filter {
        let Predicate::Compare { column, op, value } = term else {
            continue;
        };
        if *column != alias {
            continue;
        }
        let Some((least, greatest)) = admitted(*op, value) else {
            return (Some(i64::MAX), Some(i64::MIN));
        };
        if least > i64::MIN {
            lo = Some(lo.map_or(least, |at| at.max(least)));
        }
        if greatest < i64::MAX {
            hi = Some(hi.map_or(greatest, |at| at.min(greatest)));
        }
    }
    match (lo, hi) {
        (Some(least), Some(greatest)) if least > greatest => (Some(i64::MAX), Some(i64::MIN)),
        _ => (lo, hi),
    }
}

/// The least and greatest rowid `rowid op value` holds for; None: none.
fn admitted(op: CmpOp, value: &Value) -> Option<(i64, i64)> {
    let all = Some((i64::MIN, i64::MAX));
    // The least rowid at or above the value, and the greatest at or below it (None: no rowid is).
    let (up, down) = match value {
        Value::Null => return None,
        Value::Text(_) | Value::Blob(_) => {
            return match op {
                CmpOp::Lt | CmpOp::Le | CmpOp::Ne => all,
                CmpOp::Eq | CmpOp::Gt | CmpOp::Ge => None,
            }
        }
        Value::Numeric(Numeric::Integer(i)) => (Some(*i), Some(*i)),
        Value::Numeric(Numeric::Float(f)) => {
            let f = f64::from(*f);
            // Strictly between the ends a double's ceiling and floor are integers in range.
            let (Some(ceiling), Some(floor)) = (integral(f.ceil()), integral(f.floor())) else {
                return if f.is_nan() {
                    all
                } else if f >= I64_HIGH {
                    match op {
                        CmpOp::Lt | CmpOp::Le | CmpOp::Ne => all,
                        CmpOp::Eq | CmpOp::Gt | CmpOp::Ge => None,
                    }
                } else if f < I64_LOW {
                    match op {
                        CmpOp::Gt | CmpOp::Ge | CmpOp::Ne => all,
                        CmpOp::Eq | CmpOp::Lt | CmpOp::Le => None,
                    }
                } else {
                    all
                };
            };
            (Some(ceiling), Some(floor))
        }
    };
    match op {
        CmpOp::Ge => Some((up?, i64::MAX)),
        CmpOp::Gt => Some((down.map_or(Some(i64::MIN), |d| d.checked_add(1))?, i64::MAX)),
        CmpOp::Le => Some((i64::MIN, down?)),
        CmpOp::Lt => Some((i64::MIN, up.map_or(Some(i64::MAX), |u| u.checked_sub(1))?)),
        CmpOp::Eq => match (up, down) {
            (Some(u), Some(d)) if u == d => Some((u, u)),
            _ => None,
        },
        CmpOp::Ne => all,
    }
}

/// An aggregate a scan computes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Aggregate {
    CountStar,
    Count(usize),
    Sum(usize),
    Min(usize),
    Max(usize),
    /// AVG and TOTAL over integers (lane qs6-17): the serial loop sums them as doubles, which is
    /// exact while the sum of their magnitudes stays within a double's exact integers.
    Avg(usize),
    Total(usize),
    /// SUM(CASE WHEN .. THEN .. ELSE .. END) (lane C3): the versioned storage's column copies
    /// take it; the pager's morsels decline it to the serial loop.
    SumCase(Case),
}

/// `CASE WHEN <when> THEN <then> ELSE <otherwise> END` over one table's row (lane C3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Case {
    pub when: When,
    pub then: Arm,
    pub otherwise: Arm,
}

/// A CASE's condition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When {
    /// A column's own truth, as SQLite's: NULL and zero are false, any other number true.
    Truthy(usize),
    /// A column compared with an integer literal, its column INTEGER (the literal needs no
    /// conversion); NULL holds for no row.
    Compare {
        column: usize,
        op: CmpOp,
        value: i64,
    },
}

/// A CASE's result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arm {
    Column(usize),
    Integer(i64),
}

/// Integers a double holds exactly: below 2^53, its significand's 53 bits (IEEE 754 binary64).
/// While the magnitudes of AVG's or TOTAL's integers sum below it, every partial sum the serial
/// loop's compensated double sum takes, in any order, is exact, and so equals the exact sum.
pub(crate) const DOUBLE_EXACT: u128 = 1 << 53;

#[derive(Clone, Debug)]
enum Accumulator {
    Count(u64),
    /// Integers summed in 128 bits (no overflow before 2^64 rows), REALs exactly; `seen` is false
    /// while only NULLs have come. `pos_bound` and `neg_bound` upper-bound the sum of positive
    /// and negative integer magnitudes respectively so `finish` can prove no prefix sum in any
    /// row order could leave `i64` range (and fall back to serial VDBE otherwise).
    Sum {
        integers: i128,
        pos_bound: u128,
        neg_bound: u128,
        reals: ExactSum,
        any_real: bool,
        seen: bool,
    },
    /// AVG or TOTAL: the integers' exact sum, the sum of their magnitudes (the bound of every
    /// partial sum in any order) and how many values there were (lane qs6-17); under
    /// [`RealSums::Exact`] the REALs' exact sum too (lane G8).
    Mean {
        integers: i128,
        magnitude: u128,
        count: u64,
        total: bool,
        reals: ExactSum,
        exact: bool,
    },
    /// The least or greatest value with the row it came from; ties keep the earliest row.
    Extreme {
        best: Option<(Value, usize)>,
        greatest: bool,
    },
    /// SUM, AVG or TOTAL under [`RealSums::RowOrder`] (lane G9): each input with its row's
    /// position, folded at the end by the serial loop's own steps in row order.
    Ordered {
        func: crate::function::AggFunc,
        inputs: Vec<(usize, Value)>,
    },
}

impl Accumulator {
    fn new(aggregate: Aggregate, sums: RealSums) -> Self {
        use crate::function::AggFunc;
        match aggregate {
            Aggregate::Sum(_) | Aggregate::Avg(_) | Aggregate::Total(_)
                if sums == RealSums::RowOrder =>
            {
                Accumulator::Ordered {
                    func: match aggregate {
                        Aggregate::Avg(_) => AggFunc::Avg,
                        Aggregate::Total(_) => AggFunc::Total,
                        _ => AggFunc::Sum,
                    },
                    inputs: Vec::new(),
                }
            }
            Aggregate::CountStar | Aggregate::Count(_) => Accumulator::Count(0),
            // `step` declines it before folding a row.
            Aggregate::Sum(_) | Aggregate::SumCase(_) => Accumulator::Sum {
                integers: 0,
                pos_bound: 0,
                neg_bound: 0,
                reals: ExactSum::default(),
                any_real: false,
                seen: false,
            },
            Aggregate::Min(_) => Accumulator::Extreme {
                best: None,
                greatest: false,
            },
            Aggregate::Max(_) => Accumulator::Extreme {
                best: None,
                greatest: true,
            },
            Aggregate::Avg(_) | Aggregate::Total(_) => Accumulator::Mean {
                integers: 0,
                magnitude: 0,
                count: 0,
                total: matches!(aggregate, Aggregate::Total(_)),
                reals: ExactSum::default(),
                exact: sums == RealSums::Exact,
            },
        }
    }

    fn step(
        &mut self,
        aggregate: Aggregate,
        row: &[Value],
        position: usize,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        match (self, aggregate) {
            (_, Aggregate::SumCase(_)) => {
                return Err(MorselError::Unsupported {
                    kind: "a conditional sum on the pager's morsels",
                });
            }
            (
                Accumulator::Ordered { inputs, .. },
                Aggregate::Sum(at) | Aggregate::Avg(at) | Aggregate::Total(at),
            ) => {
                // The serial steps leave a sum as it was at a NULL.
                let value = column(row, at)?;
                if !matches!(value, Value::Null) {
                    budget.charge(std::mem::size_of::<(usize, Value)>())?;
                    inputs.try_reserve(1)?;
                    inputs.push((position, value.try_clone().map_err(|_| MorselError::Alloc)?));
                }
            }
            (Accumulator::Count(count), Aggregate::CountStar) => *count = count.saturating_add(1),
            (Accumulator::Count(count), Aggregate::Count(at)) => {
                if !matches!(column(row, at)?, Value::Null) {
                    *count = count.saturating_add(1);
                }
            }
            (
                Accumulator::Sum {
                    integers,
                    pos_bound,
                    neg_bound,
                    reals,
                    any_real,
                    seen,
                },
                Aggregate::Sum(at),
            ) => match column(row, at)? {
                Value::Null => {}
                Value::Numeric(Numeric::Integer(i)) => {
                    *integers =
                        integers
                            .checked_add(i128::from(*i))
                            .ok_or(MorselError::Overflow {
                                what: "an integer sum",
                            })?;
                    if *i > 0 {
                        *pos_bound = pos_bound.saturating_add(u128::from(i.unsigned_abs()));
                    } else if *i < 0 {
                        *neg_bound = neg_bound.saturating_add(u128::from(i.unsigned_abs()));
                    }
                    *seen = true;
                }
                Value::Numeric(Numeric::Float(f)) => {
                    reals.add(f64::from(*f))?;
                    *any_real = true;
                    *seen = true;
                }
                Value::Text(_) => return Err(MorselError::Unsupported { kind: "TEXT" }),
                Value::Blob(_) => return Err(MorselError::Unsupported { kind: "BLOB" }),
            },
            (
                Accumulator::Mean {
                    integers,
                    magnitude,
                    count,
                    reals,
                    exact,
                    ..
                },
                Aggregate::Avg(at) | Aggregate::Total(at),
            ) => match column(row, at)? {
                Value::Null => {}
                Value::Numeric(Numeric::Integer(i)) => {
                    *integers =
                        integers
                            .checked_add(i128::from(*i))
                            .ok_or(MorselError::Overflow {
                                what: "an average's sum",
                            })?;
                    *magnitude = magnitude.checked_add(u128::from(i.unsigned_abs())).ok_or(
                        MorselError::Overflow {
                            what: "an average's sum",
                        },
                    )?;
                    *count = count.saturating_add(1);
                }
                Value::Numeric(Numeric::Float(f)) if *exact => {
                    reals.add(f64::from(*f))?;
                    *count = count.saturating_add(1);
                }
                // The serial loop's compensated double sum over REALs isn't the exact sum.
                Value::Numeric(Numeric::Float(_)) => {
                    return Err(MorselError::Unsupported { kind: "REAL" })
                }
                Value::Text(_) => return Err(MorselError::Unsupported { kind: "TEXT" }),
                Value::Blob(_) => return Err(MorselError::Unsupported { kind: "BLOB" }),
            },
            (Accumulator::Extreme { best, greatest }, Aggregate::Min(at) | Aggregate::Max(at)) => {
                let value = column(row, at)?;
                if !matches!(value, Value::Null) {
                    let better = match best {
                        None => true,
                        Some((current, _)) => {
                            let order = value.cmp(current);
                            if *greatest {
                                order == CmpOrdering::Greater
                            } else {
                                order == CmpOrdering::Less
                            }
                        }
                    };
                    if better {
                        *best =
                            Some((value.try_clone().map_err(|_| MorselError::Alloc)?, position));
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn merge(&mut self, other: Accumulator) -> Result<(), MorselError> {
        match (self, other) {
            (Accumulator::Ordered { inputs, .. }, Accumulator::Ordered { inputs: more, .. }) => {
                inputs.try_reserve(more.len())?;
                inputs.extend(more);
            }
            (Accumulator::Count(count), Accumulator::Count(more)) => {
                *count = count.saturating_add(more)
            }
            (
                Accumulator::Sum {
                    integers,
                    pos_bound,
                    neg_bound,
                    reals,
                    any_real,
                    seen,
                },
                Accumulator::Sum {
                    integers: more,
                    pos_bound: more_pos,
                    neg_bound: more_neg,
                    reals: more_reals,
                    any_real: more_real,
                    seen: more_seen,
                },
            ) => {
                *integers = integers.checked_add(more).ok_or(MorselError::Overflow {
                    what: "an integer sum",
                })?;
                *pos_bound = pos_bound.saturating_add(more_pos);
                *neg_bound = neg_bound.saturating_add(more_neg);
                reals.merge(&more_reals)?;
                *any_real |= more_real;
                *seen |= more_seen;
            }
            (
                Accumulator::Mean {
                    integers,
                    magnitude,
                    count,
                    reals,
                    ..
                },
                Accumulator::Mean {
                    integers: more,
                    magnitude: more_magnitude,
                    count: more_count,
                    reals: more_reals,
                    ..
                },
            ) => {
                reals.merge(&more_reals)?;
                *integers = integers.checked_add(more).ok_or(MorselError::Overflow {
                    what: "an average's sum",
                })?;
                *magnitude =
                    magnitude
                        .checked_add(more_magnitude)
                        .ok_or(MorselError::Overflow {
                            what: "an average's sum",
                        })?;
                *count = count.saturating_add(more_count);
            }
            (
                Accumulator::Extreme { best, greatest },
                Accumulator::Extreme {
                    best: Some((value, position)),
                    ..
                },
            ) => {
                let better = match best {
                    None => true,
                    Some((current, at)) => match value.cmp(current) {
                        CmpOrdering::Equal => position < *at,
                        CmpOrdering::Greater => *greatest,
                        CmpOrdering::Less => !*greatest,
                    },
                };
                if better {
                    *best = Some((value, position));
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn finish(self) -> Result<Value, MorselError> {
        Ok(match self {
            Accumulator::Ordered { func, mut inputs } => {
                use crate::vdbe::execute::{
                    finalize_agg_payload, init_agg_payload, update_agg_payload,
                };
                let engine = |e: crate::LimboError| MorselError::Body(Box::new(e));
                inputs.sort_unstable_by_key(|(position, _)| *position);
                let mut payload = crate::alloc::vec![];
                init_agg_payload(&func, &mut payload).map_err(engine)?;
                for (_, value) in &inputs {
                    update_agg_payload(
                        &func,
                        value,
                        None,
                        &mut payload,
                        crate::translate::collate::CollationSeq::Binary,
                        || Ok(None),
                    )
                    .map_err(engine)?;
                }
                finalize_agg_payload(&func, &payload).map_err(engine)?
            }
            Accumulator::Count(count) => {
                Value::from_i64(i64::try_from(count).map_err(|_| MorselError::IntegerOverflow)?)
            }
            Accumulator::Sum { seen: false, .. } => Value::Null,
            Accumulator::Sum {
                integers,
                pos_bound,
                neg_bound,
                any_real: false,
                ..
            } => {
                let value = i64::try_from(integers).map_err(|_| MorselError::IntegerOverflow)?;
                if pos_bound > u128::from(i64::MAX.unsigned_abs())
                    || neg_bound > u128::from(i64::MIN.unsigned_abs())
                {
                    return Err(MorselError::Unsupported {
                        kind: "an integer sum whose partials may overflow",
                    });
                }
                Value::from_i64(value)
            }
            Accumulator::Sum {
                integers,
                reals,
                any_real: true,
                ..
            } => Value::from_f64(exact_total(integers, reals)?),
            // Lane G8: the exact sum rounded once, as the serial loop's under `RealSums::Exact`.
            Accumulator::Mean {
                total: false,
                count: 0,
                exact: true,
                ..
            } => Value::Null,
            Accumulator::Mean {
                integers,
                count,
                total,
                reals,
                exact: true,
                ..
            } => {
                let sum = exact_total(integers, reals)?;
                if total {
                    Value::from_f64(sum)
                } else {
                    Value::from_f64(sum / count as f64)
                }
            }
            // Past a double's exact integers the serial loop's rounding is its own: it answers.
            Accumulator::Mean { magnitude, .. } if magnitude >= DOUBLE_EXACT => {
                return Err(MorselError::Unsupported {
                    kind: "an average past a double's exact integers",
                })
            }
            Accumulator::Mean {
                total: false,
                count: 0,
                ..
            } => Value::Null,
            Accumulator::Mean {
                integers,
                count,
                total,
                ..
            } => {
                // Below 2^53 in magnitude, so the conversion is exact.
                let sum = i64::try_from(integers).map_err(|_| MorselError::IntegerOverflow)? as f64;
                if total {
                    Value::from_f64(sum)
                } else {
                    Value::from_f64(sum / count as f64)
                }
            }
            Accumulator::Extreme { best, .. } => best.map_or(Value::Null, |(value, _)| value),
        })
    }
}

/// The exact sum of `integers` and `reals`, rounded once. The integer part enters the exact sum in
/// three pieces each a double holds exactly: `integers` is top * 2^100 + middle * 2^50 + low, with
/// middle and low in [0, 2^50) and top within 2^28 of zero, so each converts to a double exactly.
fn exact_total(integers: i128, mut reals: ExactSum) -> Result<f64, MorselError> {
    let piece = |shift: u32, mask: i128| -> Result<f64, MorselError> {
        let part = integers.checked_shr(shift).ok_or(MorselError::Overflow {
            what: "a sum's piece",
        })? & mask;
        let whole = i64::try_from(part).map_err(|_| MorselError::Overflow {
            what: "a sum's piece",
        })? as f64;
        Ok(whole
            * 2f64.powi(i32::try_from(shift).map_err(|_| MorselError::Overflow {
                what: "a sum's piece",
            })?))
    };
    const LOW_50: i128 = 0x3_ffff_ffff_ffff;
    reals.add(piece(100, -1)?)?;
    reals.add(piece(50, LOW_50)?)?;
    reals.add(piece(0, LOW_50)?)?;
    Ok(reals.value())
}

#[derive(Clone, Debug)]
struct Group {
    first_row: usize,
    key: Vec<Value>,
    accumulators: Vec<Accumulator>,
}

/// A scan with a filter, grouped or not, and its aggregates: the morsel-driven pipeline of a
/// whole-table aggregate (Leis et al. section 4.4: partial aggregates per worker, merged once).
pub struct ScanAggregate<'a> {
    pub rows: &'a [Vec<Value>],
    pub filter: &'a [Predicate],
    pub group_by: &'a [usize],
    pub aggregates: &'a [Aggregate],
    /// How AVG and TOTAL take REALs (lane G8; SUM keeps them exact under every setting).
    pub sums: RealSums,
}

/// The partial state of a [`ScanAggregate`]: its groups by key.
#[derive(Debug, Default)]
pub struct AggregatePartial {
    groups: HashMap<Vec<KeyPart>, Group>,
}

impl ScanAggregate<'_> {
    /// The answer: one row per group, `group_by`'s values then the aggregates, in key order; with
    /// no `group_by`, one row even over no input.
    pub fn finish(&self, partial: AggregatePartial) -> Result<Vec<Vec<Value>>, MorselError> {
        let mut groups: Vec<Group> = partial.groups.into_values().collect();
        if groups.is_empty() && self.group_by.is_empty() {
            groups.push(Group {
                first_row: 0,
                key: Vec::new(),
                accumulators: self
                    .aggregates
                    .iter()
                    .map(|a| Accumulator::new(*a, self.sums))
                    .collect(),
            });
        }
        groups.sort_by(|a, b| a.key.cmp(&b.key).then(a.first_row.cmp(&b.first_row)));
        let mut out = Vec::new();
        out.try_reserve_exact(groups.len())?;
        for group in groups {
            let mut row = group.key;
            row.try_reserve_exact(group.accumulators.len())?;
            for accumulator in group.accumulators {
                row.push(accumulator.finish()?);
            }
            out.push(row);
        }
        Ok(out)
    }

    /// Folds one input row, at `position` in the input's order (the order ties break by), into
    /// `partial`: the loop body every source of rows shares, rows in memory or a worker's cursor
    /// (`morsel_scan.rs`).
    pub(crate) fn fold(
        &self,
        row: &[Value],
        position: usize,
        partial: &mut AggregatePartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        for term in self.filter {
            if !term.holds(row)? {
                return Ok(());
            }
        }
        self.fold_filtered(row, position, partial, budget)
    }

    /// Folds a row whose filter terms have already been proven true into `partial`.
    pub(crate) fn fold_filtered(
        &self,
        row: &[Value],
        position: usize,
        partial: &mut AggregatePartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let mut key = Vec::new();
        key.try_reserve_exact(self.group_by.len())?;
        for at in self.group_by {
            key.push(key_part(column(row, *at)?));
        }
        let group = match partial.groups.get_mut(&key) {
            Some(group) => group,
            None => {
                budget.charge(self.group_bytes())?;
                let mut values = Vec::new();
                values.try_reserve_exact(self.group_by.len())?;
                for at in self.group_by {
                    values.push(
                        column(row, *at)?
                            .try_clone()
                            .map_err(|_| MorselError::Alloc)?,
                    );
                }
                let accumulators = self
                    .aggregates
                    .iter()
                    .map(|a| Accumulator::new(*a, self.sums))
                    .collect();
                partial.groups.try_reserve(1)?;
                partial.groups.entry(key).or_insert(Group {
                    first_row: position,
                    key: values,
                    accumulators,
                })
            }
        };
        for (accumulator, aggregate) in group.accumulators.iter_mut().zip(self.aggregates) {
            accumulator.step(*aggregate, row, position, budget)?;
        }
        Ok(())
    }

    /// Merges one ungrouped [`super::copy_patch::AggValues`] batch result produced by the
    /// copy-and-patch JIT into `partial`, preserving `first_position` ordering and exact
    /// SQLite/PG accumulator semantics.
    pub(crate) fn merge_jit_agg(
        &self,
        agg: &super::copy_patch::AggValues,
        first_position: usize,
        partial: &mut AggregatePartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        use super::copy_patch::{Cell, Sum};
        if !self.group_by.is_empty() {
            return Err(MorselError::Unsupported {
                kind: "grouped aggregate in fused copy-and-patch merge",
            });
        }
        if agg.count_star == 0 {
            return Ok(());
        }
        let key = Vec::new();
        let group = match partial.groups.get_mut(&key) {
            Some(group) => {
                if first_position < group.first_row {
                    group.first_row = first_position;
                }
                group
            }
            None => {
                budget.charge(self.group_bytes())?;
                let accumulators = self
                    .aggregates
                    .iter()
                    .map(|a| Accumulator::new(*a, self.sums))
                    .collect();
                partial.groups.try_reserve(1)?;
                partial.groups.entry(key).or_insert(Group {
                    first_row: first_position,
                    key: Vec::new(),
                    accumulators,
                })
            }
        };
        let cell_to_value = |cell: Cell| -> Option<Value> {
            match cell {
                Cell::Null => None,
                Cell::Int(i) => Some(Value::from_i64(i)),
                Cell::Real(f) => Some(Value::from_f64(f)),
            }
        };
        for (accumulator, aggregate) in group.accumulators.iter_mut().zip(self.aggregates) {
            match (accumulator, *aggregate) {
                (Accumulator::Count(count), Aggregate::CountStar) => {
                    *count = count.saturating_add(agg.count_star);
                }
                (Accumulator::Count(count), Aggregate::Count(_)) => {
                    *count = count.saturating_add(agg.count);
                }
                (
                    Accumulator::Sum {
                        integers,
                        pos_bound,
                        neg_bound,
                        reals,
                        any_real,
                        seen,
                    },
                    Aggregate::Sum(_),
                ) => match agg.sum {
                    Sum::Null => {}
                    Sum::Int(v) => {
                        let total = i128::from(v);
                        *integers = integers.checked_add(total).ok_or(MorselError::Overflow {
                            what: "an integer sum",
                        })?;
                        let (batch_pos, batch_neg) = match (agg.min, agg.max) {
                            (Cell::Int(min_v), Cell::Int(_)) if min_v >= 0 => {
                                (u128::try_from(total).unwrap_or(u128::MAX), 0u128)
                            }
                            (Cell::Int(_), Cell::Int(max_v)) if max_v <= 0 => {
                                (0u128, total.unsigned_abs())
                            }
                            (Cell::Int(min_v), Cell::Int(max_v)) => {
                                let max_each = u128::from(agg.count.saturating_sub(1));
                                (
                                    max_each.saturating_mul(u128::from(max_v.unsigned_abs())),
                                    max_each.saturating_mul(u128::from(min_v.unsigned_abs())),
                                )
                            }
                            _ => (u128::MAX, u128::MAX),
                        };
                        *pos_bound = pos_bound.saturating_add(batch_pos);
                        *neg_bound = neg_bound.saturating_add(batch_neg);
                        *seen = true;
                    }
                    Sum::Numeric(v) => {
                        *integers = integers.checked_add(v).ok_or(MorselError::Overflow {
                            what: "an integer sum",
                        })?;
                        *pos_bound = u128::MAX;
                        *neg_bound = u128::MAX;
                        *seen = true;
                    }
                    Sum::Real(f) => {
                        reals.add(f)?;
                        *any_real = true;
                        *seen = true;
                    }
                },
                (
                    acc @ Accumulator::Extreme {
                        greatest: false, ..
                    },
                    Aggregate::Min(_),
                ) => {
                    if let Some(val) = cell_to_value(agg.min) {
                        acc.merge(Accumulator::Extreme {
                            best: Some((val, first_position)),
                            greatest: false,
                        })?;
                    }
                }
                (acc @ Accumulator::Extreme { greatest: true, .. }, Aggregate::Max(_)) => {
                    if let Some(val) = cell_to_value(agg.max) {
                        acc.merge(Accumulator::Extreme {
                            best: Some((val, first_position)),
                            greatest: true,
                        })?;
                    }
                }
                _ => {
                    return Err(MorselError::Unsupported {
                        kind: "aggregate mismatch in fused copy-and-patch merge",
                    });
                }
            }
        }
        Ok(())
    }

    /// Runs this in-memory [`ScanAggregate`] through the copy-and-patch Tier-1 JIT when eligible,
    /// falling back to [`Self::fold`] when ineligible or on dynamic type mismatches.
    pub fn run_with_jit(
        &self,
        executor: &super::copy_patch::Executor,
        dialect: super::copy_patch::Dialect,
        reals: &[usize],
        budget: &MemoryBudget,
    ) -> Result<Vec<Vec<Value>>, MorselError> {
        let mut partial = self.empty();
        if let Some(lowered) = lower_scan_aggregate(self, reals) {
            let mut driver = JitMorselDriver::new(&lowered, self, executor, dialect)?;
            for (pos, row) in self.rows.iter().enumerate() {
                driver.push_row(row, pos, &mut partial, budget)?;
            }
            driver.flush(&mut partial, budget)?;
        } else {
            for (pos, row) in self.rows.iter().enumerate() {
                self.fold(row, pos, &mut partial, budget)?;
            }
        }
        self.finish(partial)
    }

    fn group_bytes(&self) -> usize {
        let key = std::mem::size_of::<KeyPart>()
            .saturating_add(std::mem::size_of::<Value>())
            .saturating_mul(self.group_by.len());
        let accumulators = std::mem::size_of::<Accumulator>().saturating_mul(self.aggregates.len());
        std::mem::size_of::<Group>()
            .saturating_add(key)
            .saturating_add(accumulators)
    }
}

impl Pipeline for ScanAggregate<'_> {
    type Partial = AggregatePartial;

    fn rows(&self) -> usize {
        self.rows.len()
    }

    fn empty(&self) -> AggregatePartial {
        AggregatePartial::default()
    }

    fn run(
        &self,
        rows: Range<usize>,
        partial: &mut AggregatePartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let first = rows.start;
        let Some(morsel) = self.rows.get(rows) else {
            return Err(MorselError::Overflow {
                what: "a morsel's rows",
            });
        };
        for (offset, row) in morsel.iter().enumerate() {
            self.fold(row, first.saturating_add(offset), partial, budget)?;
        }
        Ok(())
    }

    fn merge(
        &self,
        into: &mut AggregatePartial,
        from: AggregatePartial,
        _budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        into.groups.try_reserve(from.groups.len())?;
        for (key, group) in from.groups {
            match into.groups.get_mut(&key) {
                None => {
                    into.groups.insert(key, group);
                }
                Some(mine) => {
                    if group.first_row < mine.first_row {
                        mine.first_row = group.first_row;
                        mine.key = group.key;
                    }
                    for (accumulator, other) in mine.accumulators.iter_mut().zip(group.accumulators)
                    {
                        accumulator.merge(other)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// One input slot of a [`LoweredScanAggregate`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum MorselInput {
    Column {
        column: usize,
        ty: super::copy_patch::ColumnType,
    },
    ConstReal(f64),
}

/// Execution mode of a [`LoweredScanAggregate`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoweredMorselMode {
    /// Filter and ungrouped aggregates execute together inside the kernel's `AggWhere`.
    FusedAgg,
    /// Filter executes in the kernel; passing rows fold into grouped or non-fused aggregates.
    FilterOnly { pred_slot: usize },
}

/// A [`ScanAggregate`] lowered into a copy-and-patch [`super::copy_patch::KernelPlan`].
#[derive(Clone, Debug)]
pub struct LoweredScanAggregate {
    pub plan: super::copy_patch::KernelPlan,
    pub inputs: Vec<MorselInput>,
    pub mode: LoweredMorselMode,
}

fn map_morsel_cmp(op: CmpOp) -> super::copy_patch::CmpOp {
    match op {
        CmpOp::Lt => super::copy_patch::CmpOp::Lt,
        CmpOp::Le => super::copy_patch::CmpOp::Le,
        CmpOp::Eq => super::copy_patch::CmpOp::Eq,
        CmpOp::Ne => super::copy_patch::CmpOp::Ne,
        CmpOp::Gt => super::copy_patch::CmpOp::Gt,
        CmpOp::Ge => super::copy_patch::CmpOp::Ge,
    }
}

/// Lowers an eligible [`ScanAggregate`] into a [`LoweredScanAggregate`], returning `None` when
/// the filter or aggregate shape should run through [`ScanAggregate::fold`] directly.
pub fn lower_scan_aggregate(
    shape: &ScanAggregate<'_>,
    reals: &[usize],
) -> Option<LoweredScanAggregate> {
    use super::copy_patch::{AggWhere, ColumnType, KernelPlan, Op};

    const DOUBLE_EXACT_INT: u64 = 1u64 << 53;

    let mut inputs: Vec<MorselInput> = Vec::new();
    let mut input_types: Vec<ColumnType> = Vec::new();
    let mut raw_ops: Vec<RawMorselOp> = Vec::new();

    #[derive(Clone, Copy)]
    enum RefSlot {
        Input(usize),
        Op(usize),
    }

    #[derive(Clone, Copy)]
    enum RawMorselOp {
        Imm(i64),
        IntCmp(super::copy_patch::CmpOp, RefSlot, RefSlot),
        RealCmp(super::copy_patch::CmpOp, RefSlot, RefSlot),
        And(RefSlot, RefSlot),
    }

    let add_input = |inputs: &mut Vec<MorselInput>,
                     input_types: &mut Vec<ColumnType>,
                     src: MorselInput,
                     ty: ColumnType|
     -> RefSlot {
        for (idx, existing) in inputs.iter().enumerate() {
            if *existing == src {
                return RefSlot::Input(idx);
            }
        }
        let idx = inputs.len();
        inputs.push(src);
        input_types.push(ty);
        RefSlot::Input(idx)
    };
    let emit = |raw_ops: &mut Vec<RawMorselOp>, op: RawMorselOp| -> RefSlot {
        let idx = raw_ops.len();
        raw_ops.push(op);
        RefSlot::Op(idx)
    };

    let mut pred_slot: Option<RefSlot> = None;
    for term in shape.filter {
        let term_slot = match term {
            Predicate::Compare { column, op, value } => {
                let cmp_op = map_morsel_cmp(*op);
                let is_real_col = reals.contains(column);
                match value {
                    Value::Null => emit(&mut raw_ops, RawMorselOp::Imm(0)),
                    Value::Numeric(Numeric::Integer(i)) if !is_real_col => {
                        let c = add_input(
                            &mut inputs,
                            &mut input_types,
                            MorselInput::Column {
                                column: *column,
                                ty: ColumnType::Int,
                            },
                            ColumnType::Int,
                        );
                        let imm = emit(&mut raw_ops, RawMorselOp::Imm(*i));
                        emit(&mut raw_ops, RawMorselOp::IntCmp(cmp_op, c, imm))
                    }
                    Value::Numeric(Numeric::Integer(i))
                        if is_real_col && i.unsigned_abs() < DOUBLE_EXACT_INT =>
                    {
                        let c = add_input(
                            &mut inputs,
                            &mut input_types,
                            MorselInput::Column {
                                column: *column,
                                ty: ColumnType::Real,
                            },
                            ColumnType::Real,
                        );
                        let rhs = add_input(
                            &mut inputs,
                            &mut input_types,
                            MorselInput::ConstReal(*i as f64),
                            ColumnType::Real,
                        );
                        emit(&mut raw_ops, RawMorselOp::RealCmp(cmp_op, c, rhs))
                    }
                    Value::Numeric(Numeric::Float(f)) if is_real_col => {
                        let c = add_input(
                            &mut inputs,
                            &mut input_types,
                            MorselInput::Column {
                                column: *column,
                                ty: ColumnType::Real,
                            },
                            ColumnType::Real,
                        );
                        let rhs = add_input(
                            &mut inputs,
                            &mut input_types,
                            MorselInput::ConstReal(f64::from(*f)),
                            ColumnType::Real,
                        );
                        emit(&mut raw_ops, RawMorselOp::RealCmp(cmp_op, c, rhs))
                    }
                    _ => return None,
                }
            }
            Predicate::NotNull { column } if !reals.contains(column) => {
                let c = add_input(
                    &mut inputs,
                    &mut input_types,
                    MorselInput::Column {
                        column: *column,
                        ty: ColumnType::Int,
                    },
                    ColumnType::Int,
                );
                emit(
                    &mut raw_ops,
                    RawMorselOp::IntCmp(super::copy_patch::CmpOp::Eq, c, c),
                )
            }
            Predicate::NotNull { .. } | Predicate::IsNull { .. } | Predicate::Parameter { .. } => {
                return None
            }
        };
        pred_slot = Some(match pred_slot {
            None => term_slot,
            Some(prev) => emit(&mut raw_ops, RawMorselOp::And(prev, term_slot)),
        });
    }

    let mut fused_col: Option<usize> = None;
    let can_fuse = shape.group_by.is_empty()
        && !shape.aggregates.is_empty()
        && shape.aggregates.iter().all(|agg| match *agg {
            Aggregate::CountStar => true,
            Aggregate::Count(c) | Aggregate::Min(c) | Aggregate::Max(c) => {
                if reals.contains(&c) {
                    return false;
                }
                match fused_col {
                    None => {
                        fused_col = Some(c);
                        true
                    }
                    Some(prev) => prev == c,
                }
            }
            Aggregate::Sum(c) => {
                if shape.sums == RealSums::RowOrder || reals.contains(&c) {
                    return false;
                }
                match fused_col {
                    None => {
                        fused_col = Some(c);
                        true
                    }
                    Some(prev) => prev == c,
                }
            }
            Aggregate::Avg(_) | Aggregate::Total(_) | Aggregate::SumCase(_) => false,
        });

    let (agg_refs, mode_ref) = if can_fuse {
        let p = match pred_slot {
            Some(p) => p,
            None => emit(&mut raw_ops, RawMorselOp::Imm(1)),
        };
        let v = match fused_col {
            Some(c) => add_input(
                &mut inputs,
                &mut input_types,
                MorselInput::Column {
                    column: c,
                    ty: ColumnType::Int,
                },
                ColumnType::Int,
            ),
            None => p,
        };
        (Some((p, v)), None)
    } else {
        let p = pred_slot?;
        (None, Some(p))
    };

    let n_inputs = inputs.len();
    let resolve = |slot: RefSlot| -> Option<u16> {
        let raw = match slot {
            RefSlot::Input(i) => i,
            RefSlot::Op(i) => n_inputs.checked_add(i)?,
        };
        u16::try_from(raw).ok()
    };

    let mut ops = Vec::new();
    ops.try_reserve_exact(raw_ops.len()).ok()?;
    for raw in raw_ops {
        let op = match raw {
            RawMorselOp::Imm(v) => Op::Imm(v),
            RawMorselOp::IntCmp(c, a, b) => Op::IntCmp(c, resolve(a)?, resolve(b)?),
            RawMorselOp::RealCmp(c, a, b) => Op::RealCmp(c, resolve(a)?, resolve(b)?),
            RawMorselOp::And(a, b) => Op::And(resolve(a)?, resolve(b)?),
        };
        ops.push(op);
    }

    let agg_where = match agg_refs {
        Some((p, v)) => Some(AggWhere {
            pred: resolve(p)?,
            val: resolve(v)?,
        }),
        None => None,
    };
    let mode = match mode_ref {
        None => LoweredMorselMode::FusedAgg,
        Some(p) => LoweredMorselMode::FilterOnly {
            pred_slot: usize::from(resolve(p)?),
        },
    };
    let plan = KernelPlan::new(&input_types, ops, agg_where).ok()?;
    Some(LoweredScanAggregate { plan, inputs, mode })
}

/// Per-worker copy-and-patch batch driver shared by [`ScanAggregate::run_with_jit`] and
/// [`super::morsel_scan::JitTableAggregate`]. Holds no shared mutable state across workers.
pub(crate) struct JitMorselDriver<'a> {
    lowered: &'a LoweredScanAggregate,
    shape: &'a ScanAggregate<'a>,
    executor: &'a super::copy_patch::Executor,
    dialect: super::copy_patch::Dialect,
    batch: super::copy_patch::Batch,
    batch_rows: usize,
    buffered: usize,
    first_position: usize,
    staged_rows: Vec<(usize, Vec<Value>)>,
    interp_ns: u64,
    compiled_kernel: Option<super::copy_patch::CompiledKernel>,
    batches_run: usize,
}

impl<'a> JitMorselDriver<'a> {
    pub(crate) fn new(
        lowered: &'a LoweredScanAggregate,
        shape: &'a ScanAggregate<'a>,
        executor: &'a super::copy_patch::Executor,
        dialect: super::copy_patch::Dialect,
    ) -> Result<Self, MorselError> {
        let batch_rows = super::copy_patch::Executor::l1_batch_rows(lowered.plan.slots());
        let batch = super::copy_patch::Batch::new(&lowered.plan, batch_rows)
            .map_err(|_| MorselError::Alloc)?;
        Ok(Self {
            lowered,
            shape,
            executor,
            dialect,
            batch,
            batch_rows,
            buffered: 0,
            first_position: usize::MAX,
            staged_rows: Vec::new(),
            interp_ns: 0,
            compiled_kernel: None,
            batches_run: 0,
        })
    }

    /// Pushes one row into the batch; flushes automatically when full or on a dynamic type
    /// mismatch (in which case the prefix is flushed first and this row folds via `shape.fold`).
    pub(crate) fn push_row(
        &mut self,
        row: &[Value],
        position: usize,
        partial: &mut AggregatePartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        use super::copy_patch::ColumnType;

        if self.buffered == 0 {
            self.batch
                .prepare_rows(self.batch_rows)
                .map_err(|_| MorselError::Alloc)?;
            self.first_position = position;
        }

        // Validate every input column's dynamic type before writing into the batch slot.
        let mut can_encode = true;
        for input in &self.lowered.inputs {
            match *input {
                MorselInput::Column { column: at, ty } => {
                    let val = column(row, at)?;
                    let ok = matches!(
                        (ty, val),
                        (
                            ColumnType::Int,
                            Value::Null | Value::Numeric(Numeric::Integer(_))
                        ) | (
                            ColumnType::Real,
                            Value::Null | Value::Numeric(Numeric::Float(_))
                        )
                    );
                    if !ok {
                        can_encode = false;
                        break;
                    }
                }
                MorselInput::ConstReal(_) => {}
            }
        }

        if !can_encode {
            self.flush(partial, budget)?;
            return self.shape.fold(row, position, partial, budget);
        }

        let row_idx = self.buffered;
        for (slot, input) in self.lowered.inputs.iter().enumerate() {
            let slot_u16 = u16::try_from(slot).map_err(|_| MorselError::Overflow {
                what: "a jit batch slot",
            })?;
            match *input {
                MorselInput::Column { column: at, ty } => {
                    let val = column(row, at)?;
                    let res = match (ty, val) {
                        (ColumnType::Int, Value::Null) => {
                            self.batch.set_int(slot_u16, row_idx, None)
                        }
                        (ColumnType::Int, Value::Numeric(Numeric::Integer(i))) => {
                            self.batch.set_int(slot_u16, row_idx, Some(*i))
                        }
                        (ColumnType::Real, Value::Null) => {
                            self.batch.set_real(slot_u16, row_idx, None)
                        }
                        (ColumnType::Real, Value::Numeric(Numeric::Float(f))) => {
                            self.batch.set_real(slot_u16, row_idx, Some(f64::from(*f)))
                        }
                        _ => return Err(MorselError::Corrupt("validated jit input changed")),
                    };
                    res.map_err(|_| MorselError::Corrupt("jit batch slot write failed"))?;
                }
                MorselInput::ConstReal(v) => {
                    self.batch
                        .set_real(slot_u16, row_idx, Some(v))
                        .map_err(|_| MorselError::Corrupt("jit batch const write failed"))?;
                }
            }
        }

        if matches!(self.lowered.mode, LoweredMorselMode::FilterOnly { .. }) {
            let mut owned = Vec::new();
            owned.try_reserve_exact(row.len())?;
            for value in row {
                owned.push(value.try_clone().map_err(|_| MorselError::Alloc)?);
            }
            self.staged_rows.try_reserve(1)?;
            self.staged_rows.push((position, owned));
        }

        if position < self.first_position {
            self.first_position = position;
        }
        self.buffered = self.buffered.saturating_add(1);
        if self.buffered >= self.batch_rows {
            self.flush(partial, budget)?;
        }
        Ok(())
    }

    /// Executes any buffered rows through [`super::copy_patch::ScanSession`] and merges their
    /// results into `partial`.
    pub(crate) fn flush(
        &mut self,
        partial: &mut AggregatePartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        use super::copy_patch::{
            eval_tier0_row, truthy, AggState, AggValues, Cell, KernelError, ScanSession, Sum,
        };

        let count = self.buffered;
        if count == 0 {
            return Ok(());
        }
        let first_pos = self.first_position;
        self.buffered = 0;
        self.first_position = usize::MAX;

        self.batch
            .compact_rows(count)
            .map_err(|_| MorselError::Corrupt("jit batch compact failed"))?;

        let mut session = ScanSession::with_carry(
            self.executor,
            &self.lowered.plan,
            self.dialect,
            self.interp_ns,
            self.compiled_kernel,
            true,
        );
        session.set_batches_run(self.batches_run);

        match self.lowered.mode {
            LoweredMorselMode::FusedAgg => {
                let run_res = session.step_batch_agg(&mut self.batch);
                self.interp_ns = session.cumulative_interp_ns();
                self.compiled_kernel = session.compiled_kernel();
                self.batches_run = session.batches_run();
                match run_res {
                    Ok(()) => {
                        let finished = session.finish();
                        self.shape
                            .merge_jit_agg(&finished, first_pos, partial, budget)?;
                    }
                    Err(KernelError::IntegerOverflow) => {
                        // Replay into 128-bit `Accumulator::Sum` with exact per-row sign bounds so
                        // `[i64::MAX, 1, 0.5]` preserves SQLite float promotion, all-int overflow
                        // `[i64::MAX, 1]` fails at `finish()`, and order-sensitive cancelling sums
                        // `[i64::MAX, 1, -10]` delegate via `Unsupported` to serial VDBE.
                        let agg_where = self
                            .lowered
                            .plan
                            .agg()
                            .ok_or(MorselError::Corrupt("fused jit plan missing agg"))?;
                        let mut regs = Vec::new();
                        for row in 0..count {
                            let mut single_agg = AggState::default();
                            eval_tier0_row(
                                &self.lowered.plan,
                                &self.batch,
                                row,
                                self.dialect,
                                &mut single_agg,
                                &mut regs,
                            )
                            .map_err(|_| MorselError::IntegerOverflow)?;
                            let pred = regs.get(usize::from(agg_where.pred)).copied().ok_or(
                                MorselError::Corrupt("jit agg predicate slot out of range"),
                            )?;
                            if !truthy(pred) {
                                continue;
                            }
                            let val = regs
                                .get(usize::from(agg_where.val))
                                .copied()
                                .ok_or(MorselError::Corrupt("jit agg value slot out of range"))?;
                            let single = AggValues {
                                count_star: 1,
                                count: u64::from(val != Cell::Null),
                                sum: match val {
                                    Cell::Null => Sum::Null,
                                    Cell::Int(i) => Sum::Int(i),
                                    Cell::Real(f) => Sum::Real(f),
                                },
                                min: val,
                                max: val,
                            };
                            self.shape
                                .merge_jit_agg(&single, first_pos, partial, budget)?;
                        }
                    }
                    Err(_) => {
                        return Err(MorselError::Corrupt("unexpected jit aggregate error"));
                    }
                }
            }
            LoweredMorselMode::FilterOnly { pred_slot } => {
                let preds = session
                    .step_batch_slots(&mut self.batch, &[pred_slot])
                    .map_err(|_| MorselError::Corrupt("unexpected jit filter error"))?;
                self.interp_ns = session.cumulative_interp_ns();
                self.compiled_kernel = session.compiled_kernel();
                self.batches_run = session.batches_run();
                for ((pos, row), &pred) in self.staged_rows.drain(..).zip(preds.iter()) {
                    if truthy(pred) {
                        self.shape.fold_filtered(&row, pos, partial, budget)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// A hash join's table, cut into partitions by each key's hash so the workers fill it together
/// (QT.6; Leis et al. 2014 section 4.2 build theirs in the same two phases): each worker scatters
/// its rows' entries into one run per partition, then each partition is filled by one worker from
/// every run, with no lock on the table. A key's build rows stay in build order, whatever worker
/// read them, because the runs are filled in the order of their rows.
pub struct PartitionedTable {
    partitioner: Partitioner,
    partitions: Vec<HashMap<Vec<KeyPart>, Vec<usize>>>,
}

/// One entry scattered for the fill: a build row's key and its place in the run that holds it.
pub(crate) type Entry = (Vec<KeyPart>, usize);

/// A worker's entries for one run of build rows, one list per partition.
pub(crate) type Scattered = Vec<Vec<Entry>>;

/// Says which partition a key goes to: the partition count is the build's, one per worker that
/// may fill (the machine's cores when parallel mode is on, one when it is off), so no partition
/// count is picked.
#[derive(Clone)]
pub struct Partitioner {
    hasher: std::hash::RandomState,
    count: NonZeroUsize,
}

impl Partitioner {
    pub fn new(count: NonZeroUsize) -> Self {
        Partitioner {
            hasher: std::hash::RandomState::new(),
            count,
        }
    }

    pub fn count(&self) -> NonZeroUsize {
        self.count
    }

    fn partition(&self, key: &[KeyPart]) -> Result<usize, MorselError> {
        use std::hash::BuildHasher;
        let count = u64::try_from(self.count.get()).map_err(|_| MorselError::Overflow {
            what: "the partition count",
        })?;
        let partition =
            self.hasher
                .hash_one(key)
                .checked_rem(count)
                .ok_or(MorselError::Overflow {
                    what: "a key's partition",
                })?;
        usize::try_from(partition).map_err(|_| MorselError::Overflow {
            what: "a key's partition",
        })
    }

    /// A run's empty lists, one per partition.
    pub(crate) fn empty(&self) -> Result<Scattered, MorselError> {
        let mut out = Vec::new();
        out.try_reserve_exact(self.count.get())?;
        out.resize_with(self.count.get(), Vec::new);
        Ok(out)
    }

    /// Scatters `row`'s entry, its key at `key_at`, as the run's row `at`, charging the entry
    /// (its key's parts and their text or blob bytes, and its place) to the statement's budget.
    /// False when the key holds a NULL: such a row matches nothing and is not kept.
    pub(crate) fn scatter(
        &self,
        row: &[Value],
        key_at: &[usize],
        at: usize,
        into: &mut Scattered,
        budget: &MemoryBudget,
    ) -> Result<bool, MorselError> {
        let Some(key) = join_key(row, key_at)? else {
            return Ok(false);
        };
        let bytes = key.iter().fold(
            std::mem::size_of::<Entry>()
                .saturating_add(std::mem::size_of::<KeyPart>().saturating_mul(key.len())),
            |sum, part| {
                sum.saturating_add(match part {
                    KeyPart::Text(text) => text.len(),
                    KeyPart::Blob(blob) => blob.len(),
                    _ => 0,
                })
            },
        );
        budget.charge(bytes)?;
        let partition = self.partition(&key)?;
        let list = into.get_mut(partition).ok_or(MorselError::Overflow {
            what: "a key's partition",
        })?;
        list.try_reserve(1)?;
        list.push((key, at));
        Ok(true)
    }

    /// Fills the table from the workers' runs, in the order of their rows: run `r`'s row `at` is
    /// build row `offsets[r] + at`. Each partition is filled by one worker, the workers as the
    /// switch and the measured costs pick them.
    pub(crate) fn fill(
        &self,
        runs: Vec<Scattered>,
        offsets: &[usize],
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(PartitionedTable, RunStats), MorselError> {
        if runs.len() != offsets.len() {
            return Err(MorselError::Overflow {
                what: "the build's runs",
            });
        }
        let count = self.count.get();
        let mut by_partition: Vec<Vec<(usize, Vec<Entry>)>> = Vec::new();
        by_partition.try_reserve_exact(count)?;
        by_partition.resize_with(count, Vec::new);
        for (run, offset) in runs.into_iter().zip(offsets) {
            if run.len() != count {
                return Err(MorselError::Overflow {
                    what: "a run's partitions",
                });
            }
            for (list, entries) in by_partition.iter_mut().zip(run) {
                if !entries.is_empty() {
                    list.try_reserve(1)?;
                    list.push((*offset, entries));
                }
            }
        }
        let mut lists = Vec::new();
        lists.try_reserve_exact(count)?;
        lists.extend(by_partition.into_iter().map(crate::sync::Mutex::new));
        let fill = Fill { lists };
        let (mut filled, stats) = execute(&fill, mode, costs, budget)?;
        filled.sort_by_key(|(partition, _)| *partition);
        if filled.len() != count {
            return Err(MorselError::Overflow {
                what: "the filled partitions",
            });
        }
        let mut partitions = Vec::new();
        partitions.try_reserve_exact(count)?;
        partitions.extend(filled.into_iter().map(|(_, map)| map));
        Ok((
            PartitionedTable {
                partitioner: self.clone(),
                partitions,
            },
            stats,
        ))
    }
}

/// A partition's entries from every run, each run with the build row its rows are numbered from.
type PartitionRuns = Vec<(usize, Vec<Entry>)>;

/// The fill's pipeline: its rows are the partitions, each taken whole by the worker that claims it.
struct Fill {
    lists: Vec<crate::sync::Mutex<PartitionRuns>>,
}

impl Pipeline for Fill {
    type Partial = Vec<(usize, HashMap<Vec<KeyPart>, Vec<usize>>)>;

    fn rows(&self) -> usize {
        self.lists.len()
    }

    fn empty(&self) -> Self::Partial {
        Vec::new()
    }

    fn run(
        &self,
        partitions: Range<usize>,
        partial: &mut Self::Partial,
        _budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        for partition in partitions {
            let list = self.lists.get(partition).ok_or(MorselError::Overflow {
                what: "a fill's partition",
            })?;
            let runs = std::mem::take(&mut *list.lock());
            let mut map: HashMap<Vec<KeyPart>, Vec<usize>> = HashMap::new();
            // Runs in the order of their rows, each run's entries in its rows' order: a key's
            // build rows go in in build order. Every entry was charged when it was scattered;
            // its key moves into the table.
            for (offset, entries) in runs {
                map.try_reserve(entries.len())?;
                for (key, at) in entries {
                    let position = offset.checked_add(at).ok_or(MorselError::Overflow {
                        what: "a build row's position",
                    })?;
                    let rows = map.entry(key).or_default();
                    rows.try_reserve(1)?;
                    rows.push(position);
                }
            }
            partial.try_reserve(1)?;
            partial.push((partition, map));
        }
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        _budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        into.try_reserve(from.len())?;
        into.extend(from);
        Ok(())
    }
}

impl PartitionedTable {
    /// The build rows whose key is `key`, in build order.
    fn get(&self, key: &[KeyPart]) -> Result<&[usize], MorselError> {
        let partition = self.partitioner.partition(key)?;
        Ok(self
            .partitions
            .get(partition)
            .and_then(|map| map.get(key))
            .map_or(&[], Vec::as_slice))
    }

    /// How many partitions hold at least one key: a test's count that the fill was partitioned.
    pub fn filled_partitions(&self) -> usize {
        self.partitions.iter().filter(|map| !map.is_empty()).count()
    }
}

/// A hash join's probe side, run in parallel against a table built once (an inner equi-join; a
/// row with a NULL in its key matches nothing). Matches come out in probe-row order, each probe
/// row's matches in build-row order, as the serial probe gives them.
pub struct HashProbe<'a> {
    probe: &'a [Vec<Value>],
    probe_key: &'a [usize],
    table: PartitionedTable,
}

/// A worker's matches, each run of them tagged with the first probe row of its morsel.
pub type ProbePartial = Vec<(usize, Vec<(usize, usize)>)>;

impl<'a> HashProbe<'a> {
    /// Builds the table from `build`'s rows on this thread, in one partition, charging it to the
    /// statement's budget.
    pub fn build(
        build: &[Vec<Value>],
        build_key: &[usize],
        probe: &'a [Vec<Value>],
        probe_key: &'a [usize],
        budget: &MemoryBudget,
    ) -> Result<Self, MorselError> {
        let partitioner = Partitioner::new(NonZeroUsize::MIN);
        let mut run = partitioner.empty()?;
        for (at, row) in build.iter().enumerate() {
            partitioner.scatter(row, build_key, at, &mut run, budget)?;
        }
        let mut runs = Vec::new();
        runs.try_reserve_exact(1)?;
        runs.push(run);
        let mut costs = MachineCosts::stated(NonZeroUsize::MIN, 0.0, 0.0);
        let (table, _) = partitioner.fill(runs, &[0], ParallelMode::Off, &mut costs, budget)?;
        Ok(Self::over(table, probe, probe_key))
    }

    /// The probe of a table built already (`TableBuild` fills one from a table's leaves).
    pub fn over(table: PartitionedTable, probe: &'a [Vec<Value>], probe_key: &'a [usize]) -> Self {
        HashProbe {
            probe,
            probe_key,
            table,
        }
    }

    /// The table probed.
    pub fn table(&self) -> &PartitionedTable {
        &self.table
    }

    /// The build rows whose key equals `row`'s at the probe key's columns, in build order; none
    /// when the key holds a NULL or nothing matches.
    pub(crate) fn matches(&self, row: &[Value]) -> Result<&[usize], MorselError> {
        let Some(key) = join_key(row, self.probe_key)? else {
            return Ok(&[]);
        };
        self.table.get(&key)
    }

    /// The matches as (probe row, build row), in the serial order.
    pub fn finish(&self, mut partial: ProbePartial) -> Result<Vec<(usize, usize)>, MorselError> {
        partial.sort_by_key(|(first, _)| *first);
        let total = partial
            .iter()
            .map(|(_, run)| run.len())
            .fold(0usize, usize::saturating_add);
        let mut out = Vec::new();
        out.try_reserve_exact(total)?;
        for (_, run) in partial {
            out.extend(run);
        }
        Ok(out)
    }
}

fn join_key(row: &[Value], at: &[usize]) -> Result<Option<Vec<KeyPart>>, MorselError> {
    let mut key = Vec::new();
    key.try_reserve_exact(at.len())?;
    for column_at in at {
        match key_part(column(row, *column_at)?) {
            KeyPart::Null => return Ok(None),
            part => key.push(part),
        }
    }
    Ok(Some(key))
}

impl Pipeline for HashProbe<'_> {
    type Partial = ProbePartial;

    fn rows(&self) -> usize {
        self.probe.len()
    }

    fn empty(&self) -> ProbePartial {
        Vec::new()
    }

    fn run(
        &self,
        rows: Range<usize>,
        partial: &mut ProbePartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let first = rows.start;
        let Some(morsel) = self.probe.get(rows) else {
            return Err(MorselError::Overflow {
                what: "a morsel's rows",
            });
        };
        let mut found = Vec::new();
        for (offset, row) in morsel.iter().enumerate() {
            let matches = self.matches(row)?;
            if matches.is_empty() {
                continue;
            }
            budget.charge(std::mem::size_of::<(usize, usize)>().saturating_mul(matches.len()))?;
            found.try_reserve(matches.len())?;
            let position = first.saturating_add(offset);
            found.extend(matches.iter().map(|build| (position, *build)));
        }
        partial.try_reserve(1)?;
        partial.push((first, found));
        Ok(())
    }

    fn merge(
        &self,
        into: &mut ProbePartial,
        from: ProbePartial,
        _budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        into.try_reserve(from.len())?;
        into.extend(from);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::{Rng, SeedableRng};
    use rand_chacha::ChaCha8Rng;

    const BIG: usize = usize::MAX;

    fn random_value(rng: &mut ChaCha8Rng, column: usize) -> Value {
        if rng.random_range(0..10) == 0 {
            return Value::Null;
        }
        match column {
            0 => Value::from_i64(rng.random_range(-20..20)),
            1 => Value::from_f64(
                f64::from(rng.random_range(-1000i32..1000)) / 8.0
                    + if rng.random_bool(0.3) { 1e15 } else { 0.0 },
            ),
            2 => {
                if rng.random_bool(0.5) {
                    Value::from_i64(rng.random_range(i64::MIN / 1024..i64::MAX / 1024))
                } else {
                    Value::from_f64(f64::from(rng.random_range(-8i32..8)))
                }
            }
            _ => Value::build_text(format!("t{}", rng.random_range(0..12))),
        }
    }

    fn random_table(rng: &mut ChaCha8Rng, rows: usize) -> Vec<Vec<Value>> {
        (0..rows)
            .map(|_| (0..4).map(|c| random_value(rng, c)).collect())
            .collect()
    }

    fn random_query(rng: &mut ChaCha8Rng) -> (Vec<Predicate>, Vec<usize>, Vec<Aggregate>) {
        let ops = [
            CmpOp::Lt,
            CmpOp::Le,
            CmpOp::Eq,
            CmpOp::Ne,
            CmpOp::Gt,
            CmpOp::Ge,
        ];
        let filter = (0..rng.random_range(0..3))
            .map(|_| {
                let column = rng.random_range(0..4);
                match rng.random_range(0..4) {
                    0 => Predicate::IsNull { column },
                    1 => Predicate::NotNull { column },
                    _ => Predicate::Compare {
                        column,
                        op: ops[rng.random_range(0..ops.len())],
                        value: random_value(rng, column),
                    },
                }
            })
            .collect();
        let group_by = (0..rng.random_range(0..3))
            .map(|_| [0, 3, 2][rng.random_range(0..3)])
            .collect();
        let aggregates = (0..rng.random_range(1..5))
            .map(|_| match rng.random_range(0..5) {
                0 => Aggregate::CountStar,
                1 => Aggregate::Count(rng.random_range(0..4)),
                2 => Aggregate::Sum(rng.random_range(0..3)),
                3 => Aggregate::Min(rng.random_range(0..4)),
                _ => Aggregate::Max(rng.random_range(0..4)),
            })
            .collect();
        (filter, group_by, aggregates)
    }

    fn degree(workers: usize, morsel_rows: usize) -> Degree {
        Degree::Parallel {
            workers: NonZeroUsize::new(workers).unwrap(),
            morsel_rows: NonZeroUsize::new(morsel_rows).unwrap(),
        }
    }

    /// The same value, REALs by their bits.
    fn same(a: &[Vec<Value>], b: &[Vec<Value>]) -> bool {
        a.len() == b.len()
            && a.iter().zip(b).all(|(x, y)| {
                x.len() == y.len()
                    && x.iter().zip(y).all(|(p, q)| match (p, q) {
                        (Value::Numeric(Numeric::Float(f)), Value::Numeric(Numeric::Float(g))) => {
                            f64::from(*f).to_bits() == f64::from(*g).to_bits()
                        }
                        (
                            Value::Numeric(Numeric::Integer(i)),
                            Value::Numeric(Numeric::Integer(j)),
                        ) => i == j,
                        (Value::Numeric(_), Value::Numeric(_)) => false,
                        _ => p == q,
                    })
            })
    }

    /// T-QT.6.1: random filters, groupings and aggregates over random tables; at 2, 3, 4 and 8
    /// workers and random morsel sizes the answer equals the serial one, value for value.
    #[test]
    fn t_qt_6_1_parallel_scan_aggregates_equal_serial() {
        let mut nonempty = 0;
        let mut multi_group = 0;
        let mut ran_parallel = 0;
        for seed in 0..300u64 {
            let mut rng = ChaCha8Rng::seed_from_u64(seed);
            let count = rng.random_range(0..600);
            let rows = random_table(&mut rng, count);
            let (filter, group_by, aggregates) = random_query(&mut rng);
            let pipeline = ScanAggregate {
                rows: &rows,
                filter: &filter,
                group_by: &group_by,
                aggregates: &aggregates,
                sums: RealSums::Serial,
            };
            let budget = MemoryBudget::new(BIG);
            let serial = execute_at(&pipeline, 0, Degree::Serial, None, &budget)
                .and_then(|(p, _)| pipeline.finish(p));
            for workers in [2, 3, 4, 8] {
                let morsel = rng.random_range(1..64);
                let budget = MemoryBudget::new(BIG);
                let parallel = execute_at(&pipeline, 0, degree(workers, morsel), None, &budget)
                    .and_then(|(p, stats)| {
                        if stats.workers > 1 {
                            ran_parallel += 1;
                        }
                        pipeline.finish(p)
                    });
                match (&serial, &parallel) {
                    (Ok(s), Ok(p)) => assert!(
                        same(s, p),
                        "seed {seed} at {workers} workers, morsels of {morsel}:\n{s:?}\n{p:?}"
                    ),
                    (Err(s), Err(p)) => assert_eq!(format!("{s}"), format!("{p}"), "seed {seed}"),
                    _ => panic!("seed {seed} at {workers} workers: {serial:?} vs {parallel:?}"),
                }
            }
            if let Ok(answer) = &serial {
                if !answer.is_empty() {
                    nonempty += 1;
                }
                if answer.len() > 1 {
                    multi_group += 1;
                }
            }
        }
        // Non-vacuity: most queries answer, many with several groups, and the runs were parallel.
        assert!(nonempty > 200, "{nonempty}");
        assert!(multi_group > 100, "{multi_group}");
        assert!(ran_parallel > 1000, "{ran_parallel}");
    }

    /// T-QT.6.2: random equi-joins on one or two key columns: the parallel probe's matches equal the
    /// serial probe's, in the same order, and a plain nested loop's set of matches.
    #[test]
    fn t_qt_6_2_parallel_hash_probe_equals_serial() {
        let mut matched = 0usize;
        for seed in 0..200u64 {
            let mut rng = ChaCha8Rng::seed_from_u64(seed ^ 0x5eed);
            let count = rng.random_range(0..200);
            let build = random_table(&mut rng, count);
            let count = rng.random_range(0..400);
            let probe = random_table(&mut rng, count);
            let keys: Vec<usize> = (0..rng.random_range(1..3))
                .map(|_| [0, 3, 2][rng.random_range(0..3)])
                .collect();
            let budget = MemoryBudget::new(BIG);
            let join = HashProbe::build(&build, &keys, &probe, &keys, &budget).unwrap();
            let (partial, _) = execute_at(&join, 0, Degree::Serial, None, &budget).unwrap();
            let serial = join.finish(partial).unwrap();
            let mut nested = Vec::new();
            for (p, prow) in probe.iter().enumerate() {
                for (b, brow) in build.iter().enumerate() {
                    if keys.iter().all(|k| {
                        !matches!(prow[*k], Value::Null)
                            && key_part(&prow[*k]) == key_part(&brow[*k])
                    }) {
                        nested.push((p, b));
                    }
                }
            }
            assert_eq!(serial, nested, "seed {seed}");
            matched += serial.len();
            for workers in [2, 4, 8] {
                let morsel = rng.random_range(1..50);
                let (partial, _) =
                    execute_at(&join, 0, degree(workers, morsel), None, &budget).unwrap();
                assert_eq!(
                    join.finish(partial).unwrap(),
                    serial,
                    "seed {seed} at {workers} workers"
                );
            }
        }
        assert!(matched > 10_000, "{matched}");
    }

    /// T-QT.6.3: a REAL sum's answer does not depend on the order of its terms.
    #[test]
    fn t_qt_6_3_exact_sum_is_order_free() {
        let terms = [1e100, 1.0, -1e100, 1e-30, 3.5, -2.25, 1e16, -1e16];
        let mut forward = ExactSum::default();
        terms.iter().for_each(|t| forward.add(*t).unwrap());
        let mut backward = ExactSum::default();
        terms.iter().rev().for_each(|t| backward.add(*t).unwrap());
        assert_eq!(forward.value().to_bits(), backward.value().to_bits());
        assert_eq!(forward.value(), 1.0 + 1e-30 + 3.5 - 2.25);
        let mut halves = ExactSum::default();
        terms[..3].iter().for_each(|t| halves.add(*t).unwrap());
        let mut other = ExactSum::default();
        terms[3..].iter().for_each(|t| other.add(*t).unwrap());
        halves.merge(&other).unwrap();
        assert_eq!(halves.value().to_bits(), forward.value().to_bits());
        let mut special = ExactSum::default();
        special.add(f64::INFINITY).unwrap();
        special.add(1.0).unwrap();
        assert_eq!(special.value(), f64::INFINITY);
    }

    /// Lane R4: a sum stays exact past the double's range. Do: R1's bigpairs (+1e308 +1e308
    /// -1e308 -1e308 an order, a short order's +1e308s unmatched), a running sum that overflows
    /// and comes back, and sums at the range's edge (a tie, and a tie a tiny term breaks), each
    /// cut in two at every place, merged both ways, and through the payload's bytes. Expect the
    /// exact sum rounded once: +inf for bigpairs (SQLite's too), never NULL.
    #[test]
    fn r4_exact_sum_stays_exact_past_the_range() {
        let max = f64::MAX;
        let half_ulp = 2f64.powi(970);
        let tiny = f64::from_bits(1);
        let cases: [(&str, &[f64], f64); 7] = [
            (
                "bigpairs",
                &[1e308, 1e308, -1e308, -1e308, 1e308, 1e308],
                f64::INFINITY,
            ),
            (
                "overflow and back",
                &[1e308, 1e308, -1e308, -1e308, 1.5],
                1.5,
            ),
            (
                "down and back",
                &[-max, -max, -max, max, max, max, -0.25],
                -0.25,
            ),
            ("max again", &[max, max, -max], max),
            ("the tie past max", &[max, half_ulp], f64::INFINITY),
            ("a tiny term breaks the tie", &[max, half_ulp, -tiny], max),
            (
                "an infinity beside an overflow the other way",
                &[f64::INFINITY, -1e308, -1e308],
                f64::INFINITY,
            ),
        ];
        for (name, terms, expected) in cases {
            for cut in 0..=terms.len() {
                let (left, right) = terms.split_at(cut);
                let mut a = ExactSum::default();
                left.iter().for_each(|t| a.add(*t).unwrap());
                let mut b = ExactSum::default();
                right.iter().rev().for_each(|t| b.add(*t).unwrap());
                let mut ab = a.clone();
                ab.merge(&b).unwrap();
                let mut ba = b.clone();
                ba.merge(&a).unwrap();
                let mut bytes = crate::alloc::Vec::new();
                ab.write_to(&mut bytes).unwrap();
                let read = ExactSum::read_from(&bytes).unwrap();
                for (way, sum) in [("a+b", &ab), ("b+a", &ba), ("bytes", &read)] {
                    assert!(!sum.is_nan(), "{name}, cut at {cut}, {way}");
                    assert_eq!(
                        sum.value().to_bits(),
                        expected.to_bits(),
                        "{name}, cut at {cut}, {way}: {}",
                        sum.value()
                    );
                }
            }
        }
    }

    /// T-QT.6.4: a statement whose workers together pass its memory budget is refused with the typed
    /// error at every worker count, and the budget's use never passes its limit.
    #[test]
    fn t_qt_6_4_memory_budget_refuses() {
        let mut rng = ChaCha8Rng::seed_from_u64(7);
        let rows = random_table(&mut rng, 2_000);
        let group_by = [0, 3];
        let aggregates = [Aggregate::CountStar];
        let pipeline = ScanAggregate {
            rows: &rows,
            filter: &[],
            group_by: &group_by,
            aggregates: &aggregates,
            sums: RealSums::Serial,
        };
        let limit = pipeline.group_bytes() * 10;
        for workers in [1, 2, 4, 8] {
            let budget = MemoryBudget::new(limit);
            let result = execute_at(&pipeline, 0, degree(workers, 16), None, &budget);
            assert!(
                matches!(result, Err(MorselError::MemoryBudget { .. })),
                "{workers}: {result:?}"
            );
            assert!(budget.used() <= limit);
        }
    }

    /// T-QT.6.5: the degree comes from the costs: off is serial, a short statement is serial, a long
    /// cheap-to-start one uses more than one worker and no more than the cores, and its morsels
    /// grow as the dispatch cost grows against the cost of a row.
    #[test]
    fn t_qt_6_5_degree_from_measured_costs() {
        let cores = NonZeroUsize::new(16).unwrap();
        let costs = MachineCosts::stated(cores, 50_000.0, 20.0);
        assert_eq!(
            choose_degree(ParallelMode::Off, 10_000_000, 50.0, &costs),
            Degree::Serial
        );
        assert_eq!(
            choose_degree(ParallelMode::On, 100, 50.0, &costs),
            Degree::Serial
        );
        let Degree::Parallel {
            workers,
            morsel_rows,
        } = choose_degree(ParallelMode::On, 10_000_000, 50.0, &costs)
        else {
            panic!("serial")
        };
        assert!(workers.get() > 1 && workers <= cores);
        let dearer = MachineCosts::stated(cores, 50_000.0, 2_000.0);
        let Degree::Parallel {
            morsel_rows: larger,
            ..
        } = choose_degree(ParallelMode::On, 10_000_000, 50.0, &dearer)
        else {
            panic!("serial")
        };
        assert!(larger > morsel_rows, "{larger} vs {morsel_rows}");
        let one = MachineCosts::stated(NonZeroUsize::new(1).unwrap(), 1.0, 1.0);
        assert_eq!(
            choose_degree(ParallelMode::On, 10_000_000, 50.0, &one),
            Degree::Serial
        );
    }

    /// T-QT.6.6: the whole path, pilot and measured machine included: the answer equals the serial
    /// one, and the machine's costs learn from the run.
    #[test]
    fn t_qt_6_6_execute_with_measured_costs_equals_serial() {
        let mut costs = MachineCosts::measure().unwrap();
        let mut rng = ChaCha8Rng::seed_from_u64(11);
        let rows = random_table(&mut rng, 50_000);
        let group_by = [3];
        let aggregates = [
            Aggregate::CountStar,
            Aggregate::Sum(1),
            Aggregate::Min(2),
            Aggregate::Max(0),
        ];
        let pipeline = ScanAggregate {
            rows: &rows,
            filter: &[],
            group_by: &group_by,
            aggregates: &aggregates,
            sums: RealSums::Serial,
        };
        let budget = MemoryBudget::new(BIG);
        let (serial, _) = execute(&pipeline, ParallelMode::Off, &mut costs, &budget).unwrap();
        let serial = pipeline.finish(serial).unwrap();
        let (parallel, stats) = execute(&pipeline, ParallelMode::On, &mut costs, &budget).unwrap();
        assert!(same(&serial, &pipeline.finish(parallel).unwrap()));
        assert!(stats.pilot_rows >= 1 && stats.workers <= costs.cores().get());
    }

    #[test]
    fn jit_morsel_fused_and_filter_match_fold_across_policies_and_overflow() {
        use crate::vdbe::copy_patch::{Dialect, Executor, TierPolicy};
        use crate::vdbe::jit_mem::ExecPolicy;

        let mut rows = Vec::new();
        for i in 0..10_000i64 {
            let val = if i % 11 == 0 {
                Value::Null
            } else {
                Value::from_i64((i * 7) - 5_000)
            };
            rows.push(vec![Value::from_i64(i), val, Value::from_i64(i % 5)]);
        }
        let filter = [
            Predicate::Compare {
                column: 0,
                op: CmpOp::Ge,
                value: Value::from_i64(100),
            },
            Predicate::NotNull { column: 1 },
        ];
        let aggs = [
            Aggregate::CountStar,
            Aggregate::Count(1),
            Aggregate::Sum(1),
            Aggregate::Min(1),
            Aggregate::Max(1),
        ];
        let shape = ScanAggregate {
            rows: &rows,
            filter: &filter,
            group_by: &[],
            aggregates: &aggs,
            sums: RealSums::Serial,
        };
        let budget = MemoryBudget::new(BIG);
        let mut ref_partial = shape.empty();
        for (pos, row) in rows.iter().enumerate() {
            shape.fold(row, pos, &mut ref_partial, &budget).unwrap();
        }
        let expected = shape.finish(ref_partial).unwrap();

        let exec_t0 = Executor::new(Executor::default_arena_budget_bytes(), ExecPolicy::Os);
        exec_t0.set_tier_policy(TierPolicy::ForceTier0);
        let got_t0 = shape
            .run_with_jit(&exec_t0, Dialect::Sqlite, &[], &budget)
            .unwrap();
        assert_eq!(got_t0, expected);
        assert_eq!(exec_t0.stats().snapshot().tier1_execs, 0);

        let exec_t1 = Executor::new(Executor::default_arena_budget_bytes(), ExecPolicy::Os);
        exec_t1.set_tier_policy(TierPolicy::ForceTier1);
        let got_t1 = shape
            .run_with_jit(&exec_t1, Dialect::Sqlite, &[], &budget)
            .unwrap();
        assert_eq!(got_t1, expected);
        assert!(exec_t1.stats().snapshot().tier1_execs > 0);

        let exec_deny = Executor::new(
            Executor::default_arena_budget_bytes(),
            ExecPolicy::NoExecSandbox,
        );
        let got_deny = shape
            .run_with_jit(&exec_deny, Dialect::Sqlite, &[], &budget)
            .unwrap();
        assert_eq!(got_deny, expected);
        assert_eq!(exec_deny.stats().snapshot().tier1_execs, 0);

        // SQLite SUM overflow: `[i64::MAX, 1]` -> IntegerOverflow; `[i64::MAX, 1, 0.5]` -> float.
        let ovf_rows = vec![vec![Value::from_i64(i64::MAX)], vec![Value::from_i64(1)]];
        let sum_agg = [Aggregate::Sum(0)];
        let ovf_shape = ScanAggregate {
            rows: &ovf_rows,
            filter: &[],
            group_by: &[],
            aggregates: &sum_agg,
            sums: RealSums::Serial,
        };
        let err = ovf_shape.run_with_jit(&exec_t1, Dialect::Sqlite, &[], &budget);
        assert!(matches!(err, Err(MorselError::IntegerOverflow)), "{err:?}");

        let mixed_rows = vec![
            vec![Value::from_i64(i64::MAX)],
            vec![Value::from_i64(1)],
            vec![Value::from_f64(0.5)],
        ];
        let mixed_shape = ScanAggregate {
            rows: &mixed_rows,
            filter: &[],
            group_by: &[],
            aggregates: &sum_agg,
            sums: RealSums::Exact,
        };
        let mixed = mixed_shape
            .run_with_jit(&exec_t1, Dialect::Sqlite, &[], &budget)
            .unwrap();
        let mut mixed_ref = mixed_shape.empty();
        for (pos, row) in mixed_rows.iter().enumerate() {
            mixed_shape.fold(row, pos, &mut mixed_ref, &budget).unwrap();
        }
        assert_eq!(mixed, mixed_shape.finish(mixed_ref).unwrap());

        // Order-sensitive cancelling overflow (`[i64::MAX, 1, -10]`) must refuse with Unsupported
        // so `op_morsel_aggregate` delegates to serial VDBE in exact row order.
        let cancel_rows = vec![
            vec![Value::from_i64(i64::MAX)],
            vec![Value::from_i64(1)],
            vec![Value::from_i64(-10)],
        ];
        let cancel_shape = ScanAggregate {
            rows: &cancel_rows,
            filter: &[],
            group_by: &[],
            aggregates: &sum_agg,
            sums: RealSums::Serial,
        };
        let mut cancel_ref = cancel_shape.empty();
        for (pos, row) in cancel_rows.iter().enumerate() {
            cancel_shape
                .fold(row, pos, &mut cancel_ref, &budget)
                .unwrap();
        }
        let fold_res = cancel_shape.finish(cancel_ref);
        assert!(
            matches!(fold_res, Err(MorselError::Unsupported { .. })),
            "{fold_res:?}"
        );
        let jit_res = cancel_shape.run_with_jit(&exec_t1, Dialect::Sqlite, &[], &budget);
        assert!(
            matches!(jit_res, Err(MorselError::Unsupported { .. })),
            "{jit_res:?}"
        );
    }
}
