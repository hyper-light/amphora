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
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering};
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

fn cached_available_parallelism() -> Result<NonZeroUsize, std::io::Error> {
    static CORES: std::sync::OnceLock<NonZeroUsize> = std::sync::OnceLock::new();
    if let Some(&cores) = CORES.get() {
        return Ok(cores);
    }
    let cores = std::thread::available_parallelism()?;
    let _ = CORES.set(cores);
    Ok(cores)
}

impl MachineCosts {
    /// Measures this machine: its cores from the OS, one worker started and joined, one dispatch.
    pub fn measure() -> Result<Self, MorselError> {
        let cores = cached_available_parallelism().map_err(MorselError::Cores)?;
        let mut costs = MachineCosts {
            cores,
            machine: cores,
            worker_start: MeanNanos::default(),
            dispatch: MeanNanos::default(),
        };
        let helpers = cores.get().saturating_sub(1).max(1);
        let before = Instant::now();
        std::thread::scope(|scope| -> Result<(), MorselError> {
            let mut handles = Vec::new();
            handles.try_reserve_exact(helpers)?;
            for _ in 0..helpers {
                let handle = std::thread::Builder::new()
                    .spawn_scoped(scope, || {})
                    .map_err(MorselError::Spawn)?;
                handles.push(handle);
            }
            for (idx, handle) in handles.into_iter().enumerate() {
                handle.join().map_err(|_| MorselError::WorkerLost {
                    worker: idx.saturating_add(1),
                })?;
            }
            Ok(())
        })?;
        // Measure contended multi-thread scoped lifecycle (spawn + join + stack teardown) per
        // helper so `choose_degree` prices OS thread overhead accurately without picked constants.
        costs
            .worker_start
            .record(nanos(before.elapsed()) / helpers as f64);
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
struct MemoryBudgetInner {
    limit: usize,
    used: AtomicUsize,
}

#[derive(Clone, Debug)]
pub struct MemoryBudget {
    inner: std::sync::Arc<MemoryBudgetInner>,
}

impl MemoryBudget {
    pub fn new(limit: usize) -> Self {
        MemoryBudget {
            inner: std::sync::Arc::new(MemoryBudgetInner {
                limit,
                used: AtomicUsize::new(0),
            }),
        }
    }

    pub fn limit(&self) -> usize {
        self.inner.limit
    }

    pub fn charge(&self, bytes: usize) -> Result<(), MorselError> {
        if bytes == 0 {
            return Ok(());
        }
        self.inner
            .used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|total| *total <= self.inner.limit)
            })
            .map(|_| ())
            .map_err(|used| MorselError::MemoryBudget {
                asked: bytes,
                used,
                budget: self.inner.limit,
            })
    }

    /// Releases previously charged bytes back to the statement's budget (e.g., when a partial
    /// table is consumed in Phase 2 combine or dropped on refusal).
    pub fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let _ = self
            .inner
            .used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                Some(used.saturating_sub(bytes))
            });
    }

    pub fn used(&self) -> usize {
        self.inner.used.load(Ordering::Acquire)
    }
}

/// Process-wide monotonic telemetry proving 2-phase radix-partitioned parallel combine ran across
/// multiple workers (read as `after - before` in tests).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RadixCombineStats {
    /// Combines where at least two distinct worker threads combined disjoint radix partitions.
    pub parallel_combines: u64,
    /// Total non-empty radix partitions combined in Phase 2 parallel combine.
    pub partitions_combined: u64,
    /// Sum of distinct worker threads that combined at least one partition across parallel runs.
    pub worker_participations: u64,
    /// Phase 1 L2 pre-aggregation table flushes into thread-local radix overflow partitions.
    pub l2_spills: u64,
    /// Maximum number of workers observed combining disjoint radix partitions in one query.
    pub max_workers_seen: u64,
}

static RADIX_PARALLEL_COMBINES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RADIX_PARTITIONS_COMBINED: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static RADIX_WORKER_PARTICIPATIONS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static RADIX_L2_SPILLS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static RADIX_MAX_WORKERS_SEEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Snapshot of monotonic radix parallel combine telemetry.
pub fn radix_combine_stats() -> RadixCombineStats {
    RadixCombineStats {
        parallel_combines: RADIX_PARALLEL_COMBINES.load(Ordering::Relaxed),
        partitions_combined: RADIX_PARTITIONS_COMBINED.load(Ordering::Relaxed),
        worker_participations: RADIX_WORKER_PARTICIPATIONS.load(Ordering::Relaxed),
        l2_spills: RADIX_L2_SPILLS.load(Ordering::Relaxed),
        max_workers_seen: RADIX_MAX_WORKERS_SEEN.load(Ordering::Relaxed),
    }
}

/// Derives a worker's Phase 1 L2 pre-aggregation table byte cap from [`crate::storage::MachineProfile`].
/// Uses half of per-core L2 cache (falling back to L1d or OS page size when the OS omits cache
/// topology) so thread-local hash tables stay L2-resident without hardcoded magic constants.
pub fn worker_l2_agg_bytes() -> usize {
    let raw = match crate::storage::MachineProfile::current() {
        Ok(profile) => profile
            .l2_bytes
            .map(NonZeroUsize::get)
            .or_else(|| profile.l1d_bytes.map(NonZeroUsize::get))
            .unwrap_or(profile.os_page_bytes)
            .checked_div(2)
            .unwrap_or(profile.os_page_bytes),
        Err(_) => crate::storage::versioned::memory::os_page_size().unwrap_or(4096),
    };
    raw.max(std::mem::size_of::<FlatGroup>())
}

/// Derives the power-of-two radix partition count `P = next_power_of_two(workers * 2)` (`1` when
/// running serially).
pub fn radix_partition_count(workers: usize) -> usize {
    if workers <= 1 {
        1
    } else {
        workers
            .saturating_mul(2)
            .checked_next_power_of_two()
            .unwrap_or(1usize.rotate_right(1))
    }
}

/// One pipeline (scan to its next breaker), run morsel by morsel into partial states.
pub trait Pipeline: Sync {
    type Partial: Send;
    /// How many input rows the pipeline reads.
    fn rows(&self) -> usize;
    fn empty(&self) -> Self::Partial;
    /// Creates a worker partial sized for `workers` concurrent threads and `budget`.
    fn empty_for(&self, _workers: usize, _budget: &MemoryBudget) -> Self::Partial {
        self.empty()
    }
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
    /// Refunds all bytes charged by `partial` to `budget` when discarded (e.g. on refusal/error).
    fn refund(&self, _partial: Self::Partial, _budget: &MemoryBudget) {}
    /// Configures an existing partial (e.g. the pilot's partial handed to worker 0) for a parallel
    /// execution with `workers` workers.
    fn prepare_worker(
        &self,
        _partial: &mut Self::Partial,
        _workers: usize,
        _budget: &MemoryBudget,
    ) {
    }
    /// Combines all worker partials after Phase 1. Pipelines supporting parallel Phase 2 combine
    /// (such as radix-partitioned aggregation or Top-N candidate merging) override this method.
    fn combine_all(
        &self,
        partials: Vec<Self::Partial>,
        _workers: usize,
        budget: &MemoryBudget,
    ) -> Result<Self::Partial, MorselError> {
        let mut iter = partials.into_iter();
        let Some(mut merged) = iter.next() else {
            return Ok(self.empty());
        };
        for from in iter {
            if let Err(err) = self.merge(&mut merged, from, budget) {
                self.refund(merged, budget);
                return Err(err);
            }
        }
        Ok(merged)
    }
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
        if let Err(err) = pipeline.run(0..total, &mut partial, budget) {
            pipeline.refund(partial, budget);
            return Err(err);
        }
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
        if let Err(err) = pipeline.run(done..end, &mut partial, budget) {
            pipeline.refund(partial, budget);
            return Err(err);
        }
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
    let (combined, run) =
        execute_at_with_seed(pipeline, done, degree, Some(costs), budget, Some(partial))?;
    stats.workers = run.workers;
    stats.morsels = stats.morsels.saturating_add(run.morsels);
    stats.morsel_rows = run.morsel_rows;
    Ok((combined, stats))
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
    execute_at_with_seed(pipeline, first, degree, costs, budget, None)
}

fn execute_at_with_seed<P: Pipeline>(
    pipeline: &P,
    first: usize,
    degree: Degree,
    costs: Option<&mut MachineCosts>,
    budget: &MemoryBudget,
    seed: Option<P::Partial>,
) -> Result<(P::Partial, RunStats), MorselError> {
    let total = pipeline.rows();
    let rest = total.saturating_sub(first);
    let (workers, morsel_rows) = match degree {
        Degree::Parallel {
            workers,
            morsel_rows,
        } if workers.get() > 1 && rest > 0 => (workers.get(), morsel_rows.get()),
        _ => {
            let mut partial = seed.unwrap_or_else(|| pipeline.empty_for(1, budget));
            if let Err(err) = pipeline.run(first..total.max(first), &mut partial, budget) {
                pipeline.refund(partial, budget);
                return Err(err);
            }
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
    let work = |mut partial: P::Partial| -> WorkerResult<P::Partial> {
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
                pipeline.refund(partial, budget);
                let now = Instant::now();
                return WorkerResult {
                    partial: Err(error),
                    claim_nanos,
                    claims,
                    began: now,
                    finished: now,
                };
            }
        }
        let now = Instant::now();
        WorkerResult {
            partial: Ok(partial),
            claim_nanos,
            claims,
            began: now,
            finished: now,
        }
    };
    let work = &work;
    let mut seed = seed;
    let mut started = 1usize;
    let outcome = std::thread::scope(|scope| -> Result<Joined<P::Partial>, MorselError> {
        let mut handles = Vec::new();
        handles.try_reserve_exact(workers.saturating_sub(1))?;
        for _ in 1..workers {
            let spawned_at = Instant::now();
            let spawned = std::thread::Builder::new().spawn_scoped(scope, move || {
                let began = Instant::now();
                let mut result = work(pipeline.empty_for(workers, budget));
                result.began = began;
                result.finished = Instant::now();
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
        let mut mine_partial = seed
            .take()
            .unwrap_or_else(|| pipeline.empty_for(workers, budget));
        pipeline.prepare_worker(&mut mine_partial, workers, budget);
        let mine = work(mine_partial);
        let mut results = Vec::new();
        results.try_reserve_exact(handles.len().saturating_add(1))?;
        let mut starts = Vec::new();
        starts.try_reserve_exact(handles.len())?;
        results.push(mine);
        let mut lost = None;
        for (worker, (spawned_at, handle)) in handles.into_iter().enumerate() {
            let join_start = Instant::now();
            match handle.join() {
                Ok(result) => {
                    let teardown =
                        Instant::now().saturating_duration_since(result.finished.max(join_start));
                    let lifecycle = result
                        .began
                        .saturating_duration_since(spawned_at)
                        .saturating_add(teardown);
                    starts.push(nanos(lifecycle));
                    results.push(result);
                }
                Err(_) => lost = Some(worker.saturating_add(1)),
            }
        }
        match lost {
            Some(worker) => {
                for result in results {
                    if let Ok(partial) = result.partial {
                        pipeline.refund(partial, budget);
                    }
                }
                Err(MorselError::WorkerLost { worker })
            }
            None => Ok((results, starts)),
        }
    });
    let (results, starts) = match outcome {
        Ok(ok) => ok,
        Err(err) => {
            if let Some(seed) = seed {
                pipeline.refund(seed, budget);
            }
            return Err(err);
        }
    };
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
    let mut partials = Vec::new();
    if let Err(err) = partials.try_reserve_exact(results.len()) {
        for result in results {
            if let Ok(partial) = result.partial {
                pipeline.refund(partial, budget);
            }
        }
        return Err(err.into());
    }
    let mut first_err: Option<MorselError> = None;
    for result in results {
        match result.partial {
            Ok(partial) => partials.push(partial),
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
    }
    if let Some(err) = first_err {
        for partial in partials {
            pipeline.refund(partial, budget);
        }
        return Err(err);
    }
    let merged = pipeline.combine_all(partials, started, budget)?;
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
    finished: Instant,
}

/// A `'static` parallel wave task executed by persistent [`MorselWorkerPool`] workers (zero
/// `unsafe`, zero per-query OS thread spawn/teardown).
pub(crate) trait PoolTask: Send + Sync + 'static {
    fn run_worker(&self, helper_slot: usize);
}

const WAVE_CLOSED_BIT: usize = 1usize << (usize::BITS - 1);

#[repr(align(128))]
struct PaddedAtomicUsize(AtomicUsize);

struct NoopPoolTask {
    entered: AtomicUsize,
}

impl PoolTask for NoopPoolTask {
    fn run_worker(&self, _helper_slot: usize) {
        self.entered.fetch_add(1, Ordering::Release);
    }
}

struct PoolWave {
    epoch: u64,
    task: std::sync::Arc<dyn PoolTask>,
    max_helpers: usize,
    /// High bit = `closed`; low bits = number of helpers that entered this wave.
    entered_and_closed: PaddedAtomicUsize,
    finished: PaddedAtomicUsize,
    panicked: AtomicBool,
    caller_parked: AtomicBool,
    caller: std::thread::Thread,
}

impl PoolWave {
    fn new(
        epoch: u64,
        task: std::sync::Arc<dyn PoolTask>,
        max_helpers: usize,
        caller: std::thread::Thread,
    ) -> Self {
        Self {
            epoch,
            task,
            max_helpers,
            entered_and_closed: PaddedAtomicUsize(AtomicUsize::new(0)),
            finished: PaddedAtomicUsize(AtomicUsize::new(0)),
            panicked: AtomicBool::new(false),
            caller_parked: AtomicBool::new(false),
            caller,
        }
    }

    /// Lock-free entry returning a unique helper slot index `0..max_helpers` for this wave.
    fn try_enter(&self) -> Option<usize> {
        let mut cur = self.entered_and_closed.0.load(Ordering::Acquire);
        loop {
            if (cur & WAVE_CLOSED_BIT) != 0 || cur >= self.max_helpers {
                return None;
            }
            match self.entered_and_closed.0.compare_exchange_weak(
                cur,
                cur.saturating_add(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(cur),
                Err(actual) => cur = actual,
            }
        }
    }

    fn close_and_wait(&self, spin_budget_iters: usize) -> Result<usize, MorselError> {
        // SeqCst pairs with `WaveExitGuard::drop`'s SeqCst `finished.fetch_add` (Dekker barrier)
        // so neither side can miss the other's write and lose the final wakeup.
        let prev = self
            .entered_and_closed
            .0
            .fetch_or(WAVE_CLOSED_BIT, Ordering::SeqCst);
        let entered = prev & !WAVE_CLOSED_BIT;
        let mut spun = 0usize;
        while self.finished.0.load(Ordering::Acquire) < entered {
            if spun < spin_budget_iters {
                std::hint::spin_loop();
                spun = spun.saturating_add(1);
                continue;
            }
            self.caller_parked.store(true, Ordering::SeqCst);
            if self.finished.0.load(Ordering::SeqCst) >= entered {
                self.caller_parked.store(false, Ordering::Relaxed);
                break;
            }
            std::thread::park();
            self.caller_parked.store(false, Ordering::Relaxed);
            spun = 0;
        }
        if self.panicked.load(Ordering::Acquire) {
            Err(MorselError::WorkerLost { worker: 1 })
        } else {
            Ok(entered.saturating_add(1))
        }
    }
}

struct WaveExitGuard<'a> {
    wave: &'a PoolWave,
    completed: bool,
}

impl Drop for WaveExitGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.wave.panicked.store(true, Ordering::Release);
        }
        let done = self
            .wave
            .finished
            .0
            .fetch_add(1, Ordering::SeqCst)
            .saturating_add(1);
        let state = self.wave.entered_and_closed.0.load(Ordering::SeqCst);
        if (state & WAVE_CLOSED_BIT) != 0
            && done >= (state & !WAVE_CLOSED_BIT)
            && self.wave.caller_parked.load(Ordering::SeqCst)
        {
            self.wave.caller.unpark();
        }
    }
}

const SLOT_IDLE: u8 = 0;
const SLOT_ASSIGNED: u8 = 1;

#[repr(align(128))]
struct HelperSlot {
    state: AtomicU8,
    target_epoch: AtomicU64,
    parked: AtomicBool,
    wave: arc_swap::ArcSwapOption<PoolWave>,
    thread: std::sync::OnceLock<std::thread::Thread>,
}

struct SlotReleaseGuard<'a> {
    slot: &'a HelperSlot,
}

impl Drop for SlotReleaseGuard<'_> {
    fn drop(&mut self) {
        self.slot.state.store(SLOT_IDLE, Ordering::Release);
    }
}

struct PoolShared {
    slots: Vec<HelperSlot>,
    ready_count: AtomicUsize,
    ping_acks: AtomicUsize,
    init_waiter: std::sync::OnceLock<std::thread::Thread>,
    /// 2-competitive ski-rental spin budget in `spin_loop()` iterations derived from live
    /// measured park/unpark round-trip latency, zero picked constants.
    spin_budget_iters: AtomicUsize,
    /// Measured nanoseconds per `spin_loop()` iteration scaled by 256 (calibrated at pool init).
    spin_ns_x256: AtomicU64,
    /// Running total of live-measured kernel `unpark` nanoseconds across all woken helpers.
    unpark_total_ns: AtomicU64,
    /// Running count of live-measured kernel `unpark` wakeups paired with `unpark_total_ns`.
    unpark_samples: AtomicU64,
}

impl PoolShared {
    fn live_wakeup_nanos(&self, fallback: f64) -> f64 {
        let samples = self.unpark_samples.load(Ordering::Relaxed);
        if samples == 0 {
            fallback
        } else {
            let total = self.unpark_total_ns.load(Ordering::Relaxed);
            (total as f64 / samples as f64).max(1.0)
        }
    }

    fn record_unparks(&self, elapsed_ns: u64, woken: usize, helpers: usize) {
        let woken_u64 = u64::try_from(woken).unwrap_or(0);
        if woken_u64 == 0 || elapsed_ns == 0 {
            return;
        }
        let prev_total = self
            .unpark_total_ns
            .fetch_add(elapsed_ns, Ordering::Relaxed);
        let prev_samples = self.unpark_samples.fetch_add(woken_u64, Ordering::Relaxed);
        let total = prev_total.saturating_add(elapsed_ns);
        let samples = prev_samples.saturating_add(woken_u64);
        let per_helper = total.checked_div(samples).unwrap_or(1).max(1);
        let helpers_u64 = u64::try_from(helpers).unwrap_or(1).max(1);
        let wave_ns = per_helper.saturating_mul(helpers_u64);
        let ns_x256 = self.spin_ns_x256.load(Ordering::Relaxed).max(1);
        let iters_u64 = wave_ns
            .saturating_mul(256)
            .checked_div(ns_x256)
            .unwrap_or(1)
            .max(1);
        let cap = usize::MAX >> 2;
        let iters = usize::try_from(iters_u64).unwrap_or(cap).min(cap);
        self.spin_budget_iters.store(iters, Ordering::Release);
    }
}

/// Lazily spawned lock-free persistent `'static` worker pool (`cores - 1` helper threads derived
/// from `available_parallelism()`, zero picked constants, zero `unsafe`, zero shared mutexes).
/// Each helper owns an independent 128-byte-aligned slot so concurrent queries claim disjoint
/// helpers without serializing behind a global dispatch lock.
pub(crate) struct MorselWorkerPool {
    shared: std::sync::Arc<PoolShared>,
    epoch: AtomicU64,
    cores: NonZeroUsize,
    helpers: usize,
    wakeup_nanos: f64,
    warm_worker_nanos: f64,
    dispatch_nanos: f64,
}

impl MorselWorkerPool {
    fn new() -> Option<Self> {
        let cores = cached_available_parallelism().ok()?;
        let helpers = cores.get().saturating_sub(1);
        let mut slots = Vec::new();
        slots.try_reserve_exact(helpers).ok()?;
        for _ in 0..helpers {
            slots.push(HelperSlot {
                state: AtomicU8::new(SLOT_IDLE),
                target_epoch: AtomicU64::new(0),
                parked: AtomicBool::new(false),
                wave: arc_swap::ArcSwapOption::empty(),
                thread: std::sync::OnceLock::new(),
            });
        }
        let shared = std::sync::Arc::new(PoolShared {
            slots,
            ready_count: AtomicUsize::new(0),
            ping_acks: AtomicUsize::new(0),
            init_waiter: std::sync::OnceLock::new(),
            spin_budget_iters: AtomicUsize::new(0),
            spin_ns_x256: AtomicU64::new(1),
            unpark_total_ns: AtomicU64::new(0),
            unpark_samples: AtomicU64::new(0),
        });
        let _ = shared.init_waiter.set(std::thread::current());
        let mut spawned = 0usize;
        for idx in 0..helpers {
            let pool_shared = std::sync::Arc::clone(&shared);
            let builder = std::thread::Builder::new().name(format!("amphora-morsel-{idx}"));
            if builder
                .spawn(move || {
                    let Some(slot) = pool_shared.slots.get(idx) else {
                        return;
                    };
                    let _ = slot.thread.set(std::thread::current());
                    let _ = pool_shared.ready_count.fetch_add(1, Ordering::SeqCst);
                    if let Some(waiter) = pool_shared.init_waiter.get() {
                        waiter.unpark();
                    }
                    let mut seen_epoch = 0u64;
                    loop {
                        let spin_budget = pool_shared.spin_budget_iters.load(Ordering::Acquire);
                        let mut spun = 0usize;
                        while slot.target_epoch.load(Ordering::Acquire) == seen_epoch {
                            if spun < spin_budget {
                                std::hint::spin_loop();
                                spun = spun.saturating_add(1);
                                continue;
                            }
                            slot.parked.store(true, Ordering::SeqCst);
                            if slot.target_epoch.load(Ordering::SeqCst) != seen_epoch {
                                slot.parked.store(false, Ordering::Relaxed);
                                break;
                            }
                            std::thread::park();
                            slot.parked.store(false, Ordering::Relaxed);
                            spun = 0;
                        }
                        let next = slot.target_epoch.load(Ordering::Acquire);
                        seen_epoch = next;
                        if next == 1 {
                            let _ = pool_shared.ping_acks.fetch_add(1, Ordering::SeqCst);
                            if let Some(waiter) = pool_shared.init_waiter.get() {
                                waiter.unpark();
                            }
                            continue;
                        }
                        let _release = SlotReleaseGuard { slot };
                        let Some(wave) = slot.wave.swap(None) else {
                            continue;
                        };
                        if wave.epoch != next {
                            continue;
                        }
                        if let Some(helper_slot) = wave.try_enter() {
                            let mut exit = WaveExitGuard {
                                wave: &wave,
                                completed: false,
                            };
                            wave.task.run_worker(helper_slot);
                            exit.completed = true;
                        }
                    }
                })
                .is_err()
            {
                break;
            }
            spawned = spawned.saturating_add(1);
        }
        // Wait for every spawned helper to enter its parked state before measuring one live
        // cold park/unpark round-trip so `choose_degree` prices real kernel wakeups and the
        // 2-competitive ski-rental spin budget matches 1x real park/unpark latency.
        let (wakeup_nanos, total_ping_nanos) = if spawned > 0 {
            while shared.ready_count.load(Ordering::SeqCst) < spawned {
                std::thread::park();
            }
            for slot in shared.slots.iter().take(spawned) {
                while !slot.parked.load(Ordering::SeqCst) {
                    std::thread::yield_now();
                }
            }
            let before = Instant::now();
            for slot in shared.slots.iter().take(spawned) {
                slot.target_epoch.store(1, Ordering::SeqCst);
                if let Some(t) = slot.thread.get() {
                    t.unpark();
                }
            }
            while shared.ping_acks.load(Ordering::SeqCst) < spawned {
                std::thread::park();
            }
            let elapsed_ping = before.elapsed();
            let total_ping_u64 = u64::try_from(elapsed_ping.as_nanos())
                .unwrap_or(u64::MAX)
                .max(1);
            let spawned_u64 = u64::try_from(spawned).unwrap_or(1).max(1);
            shared
                .unpark_total_ns
                .store(total_ping_u64, Ordering::Relaxed);
            shared.unpark_samples.store(spawned_u64, Ordering::Relaxed);
            let total = nanos(elapsed_ping).max(1.0);
            ((total / spawned as f64).max(1.0), total)
        } else {
            (1.0, 0.0)
        };
        // Calibrate `spin_loop()` duration against `total_ping_nanos` (Karlin-Manasse-McGeoch-Sleator
        // 2-competitive ski-rental rule: spin for 1x the measured park/unpark round-trip, then
        // park for 0% idle CPU).
        let (spin_budget_iters, spin_ns_x256) = if spawned > 0 && total_ping_nanos > 0.0 {
            let mut probe_iters = cores.get().max(1);
            let mut measured_nanos = 0.0;
            let mut measured_u64 = 0u64;
            while probe_iters < (usize::MAX >> 1) {
                let s0 = Instant::now();
                for _ in 0..probe_iters {
                    std::hint::spin_loop();
                }
                let el = s0.elapsed();
                let elapsed = nanos(el);
                if elapsed >= wakeup_nanos {
                    measured_nanos = elapsed;
                    measured_u64 = u64::try_from(el.as_nanos()).unwrap_or(u64::MAX).max(1);
                    break;
                }
                probe_iters = probe_iters.saturating_mul(2);
            }
            if measured_nanos > 0.0 {
                let probe_u64 = u64::try_from(probe_iters).unwrap_or(1).max(1);
                let ns_x256 = measured_u64
                    .saturating_mul(256)
                    .checked_div(probe_u64)
                    .unwrap_or(1)
                    .max(1);
                let ratio = (total_ping_nanos / measured_nanos).clamp(1.0, spawned as f64);
                let budget = (probe_iters as f64 * ratio).round();
                let iters =
                    if budget.is_finite() && budget >= 1.0 && budget < (usize::MAX >> 1) as f64 {
                        budget as usize
                    } else {
                        probe_iters
                    };
                (iters, ns_x256)
            } else {
                (0, 1)
            }
        } else {
            (0, 1)
        };
        shared.spin_ns_x256.store(spin_ns_x256, Ordering::Relaxed);
        shared
            .spin_budget_iters
            .store(spin_budget_iters, Ordering::Release);
        let dispatch_counter = AtomicUsize::new(0);
        let samples = cores.get().max(1);
        let d0 = Instant::now();
        for _ in 0..samples {
            dispatch_counter.fetch_add(1, Ordering::Relaxed);
        }
        let dispatch_nanos = (nanos(d0.elapsed()) / samples as f64).max(1.0);
        let mut pool = Self {
            shared,
            epoch: AtomicU64::new(2),
            cores,
            helpers: spawned,
            wakeup_nanos,
            warm_worker_nanos: wakeup_nanos,
            dispatch_nanos,
        };
        // First run a warmup wave to bring helpers out of `park()` (from the `spin_budget == 0`
        // init ping) into their active ski-rental spin loop, then time one real warm no-op wave
        // round-trip so `warm_worker_nanos` reflects warm dispatch rather than cold kernel unpark.
        if spawned > 0 {
            let wait_budget = spin_budget_iters.max(spawned);
            let warmup = std::sync::Arc::new(NoopPoolTask {
                entered: AtomicUsize::new(0),
            });
            let warmup_wait = std::sync::Arc::clone(&warmup);
            let _ = pool.try_dispatch_wave(warmup, spawned.saturating_add(1), || {
                let mut spun = 0usize;
                while warmup_wait.entered.load(Ordering::Acquire) < spawned && spun < wait_budget {
                    std::hint::spin_loop();
                    spun = spun.saturating_add(1);
                }
            });
            for slot in pool.shared.slots.iter().take(spawned) {
                let mut spun = 0usize;
                while slot.state.load(Ordering::Acquire) != SLOT_IDLE && spun < wait_budget {
                    std::hint::spin_loop();
                    spun = spun.saturating_add(1);
                }
            }
            let noop = std::sync::Arc::new(NoopPoolTask {
                entered: AtomicUsize::new(0),
            });
            let noop_wait = std::sync::Arc::clone(&noop);
            let w0 = Instant::now();
            if let Ok(Some(((), participated))) =
                pool.try_dispatch_wave(noop, spawned.saturating_add(1), || {
                    let mut spun = 0usize;
                    while noop_wait.entered.load(Ordering::Acquire) < spawned && spun < wait_budget
                    {
                        std::hint::spin_loop();
                        spun = spun.saturating_add(1);
                    }
                })
            {
                let active_helpers = participated.saturating_sub(1).max(1);
                let measured = (nanos(w0.elapsed()) / active_helpers as f64).max(dispatch_nanos);
                pool.warm_worker_nanos = measured.min(wakeup_nanos);
            }
        }
        Some(pool)
    }

    pub(crate) fn cores(&self) -> NonZeroUsize {
        self.cores
    }

    pub(crate) fn costs(&self, cap: Option<NonZeroUsize>) -> MachineCosts {
        let start = if self.helpers == 0 {
            self.dispatch_nanos
        } else {
            let mut warm_idle = 0usize;
            let mut parked_idle = 0usize;
            for slot in self.shared.slots.iter().take(self.helpers) {
                if slot.state.load(Ordering::Relaxed) == SLOT_IDLE {
                    if slot.parked.load(Ordering::Relaxed) {
                        parked_idle = parked_idle.saturating_add(1);
                    } else {
                        warm_idle = warm_idle.saturating_add(1);
                    }
                }
            }
            let idle = warm_idle.saturating_add(parked_idle);
            let live_wakeup = self.shared.live_wakeup_nanos(self.wakeup_nanos);
            if idle == 0 || warm_idle == 0 {
                live_wakeup
            } else if parked_idle == 0 {
                self.warm_worker_nanos
            } else {
                (warm_idle as f64 * self.warm_worker_nanos + parked_idle as f64 * live_wakeup)
                    / idle as f64
            }
        };
        let mut costs = MachineCosts::stated(self.cores, start, self.dispatch_nanos);
        costs.cap(cap);
        costs
    }

    /// Tries to dispatch `task` across up to `workers` threads (including the caller running
    /// `caller_work`) by claiming up to `workers - 1` idle helper slots lock-freely with zero
    /// global dispatch lock. Returns `Ok(None)` without running `caller_work` only if every helper
    /// slot is currently busy on another wave.
    pub(crate) fn try_dispatch_wave<T: PoolTask, R>(
        &self,
        task: std::sync::Arc<T>,
        workers: usize,
        caller_work: impl FnOnce() -> R,
    ) -> Result<Option<(R, usize)>, MorselError> {
        let want_helpers = workers.saturating_sub(1).min(self.helpers);
        if want_helpers == 0 {
            return Ok(Some((caller_work(), 1)));
        }
        let mut next_epoch = self.epoch.fetch_add(1, Ordering::Relaxed);
        while next_epoch <= 1 {
            next_epoch = self.epoch.fetch_add(1, Ordering::Relaxed);
        }
        let task: std::sync::Arc<dyn PoolTask> = task;
        let wave = std::sync::Arc::new(PoolWave::new(
            next_epoch,
            task,
            want_helpers,
            std::thread::current(),
        ));
        let mut claimed = 0usize;
        let mut woken = 0usize;
        let mut unpark_ns = 0u64;
        // Pass 1: claim warm (spinning) idle helpers first to keep the active helper set hot with
        // zero kernel `unpark` syscalls across consecutive queries.
        for idx in 0..self.helpers {
            if claimed >= want_helpers {
                break;
            }
            let Some(slot) = self.shared.slots.get(idx) else {
                continue;
            };
            if slot.state.load(Ordering::Relaxed) != SLOT_IDLE
                || slot.parked.load(Ordering::Acquire)
            {
                continue;
            }
            if slot
                .state
                .compare_exchange(
                    SLOT_IDLE,
                    SLOT_ASSIGNED,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                slot.wave.store(Some(std::sync::Arc::clone(&wave)));
                slot.target_epoch.store(next_epoch, Ordering::SeqCst);
                if slot.parked.load(Ordering::SeqCst) {
                    if let Some(t) = slot.thread.get() {
                        let u0 = Instant::now();
                        t.unpark();
                        unpark_ns = unpark_ns.saturating_add(
                            u64::try_from(u0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                        );
                        woken = woken.saturating_add(1);
                    }
                }
                claimed = claimed.saturating_add(1);
            }
        }
        // Pass 2: if more helpers are needed, claim parked idle helpers and update live wakeup
        // telemetry so `choose_degree` and ski-rental spin budgets adapt to real host load.
        if claimed < want_helpers {
            for idx in 0..self.helpers {
                if claimed >= want_helpers {
                    break;
                }
                let Some(slot) = self.shared.slots.get(idx) else {
                    continue;
                };
                if slot.state.load(Ordering::Relaxed) != SLOT_IDLE {
                    continue;
                }
                if slot
                    .state
                    .compare_exchange(
                        SLOT_IDLE,
                        SLOT_ASSIGNED,
                        Ordering::Acquire,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    slot.wave.store(Some(std::sync::Arc::clone(&wave)));
                    slot.target_epoch.store(next_epoch, Ordering::SeqCst);
                    if slot.parked.load(Ordering::SeqCst) {
                        if let Some(t) = slot.thread.get() {
                            let u0 = Instant::now();
                            t.unpark();
                            unpark_ns = unpark_ns.saturating_add(
                                u64::try_from(u0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                            );
                            woken = woken.saturating_add(1);
                        }
                    }
                    claimed = claimed.saturating_add(1);
                }
            }
        }
        if woken > 0 {
            self.shared.record_unparks(unpark_ns, woken, self.helpers);
        }
        if claimed == 0 {
            return Ok(None);
        }
        let out = caller_work();
        let spin_budget = self.shared.spin_budget_iters.load(Ordering::Acquire);
        let participated = wave.close_and_wait(spin_budget)?;
        Ok(Some((out, participated)))
    }

    /// Runs `task` across up to `workers` threads (including the caller running `caller_work`),
    /// falling back directly to the caller thread when another concurrent query holds the pool.
    pub(crate) fn run_wave_with_caller<T: PoolTask, R>(
        &self,
        task: std::sync::Arc<T>,
        workers: usize,
        caller_work: impl FnOnce() -> R,
    ) -> Result<(R, usize), MorselError> {
        let mut caller_opt = Some(caller_work);
        if let Some(done) =
            self.try_dispatch_wave(task, workers, || caller_opt.take().map(|f| f()))?
        {
            if let Some(out) = done.0 {
                return Ok((out, done.1));
            }
        }
        match caller_opt {
            Some(f) => Ok((f(), 1)),
            None => Err(MorselError::WorkerLost { worker: 0 }),
        }
    }
}

pub(crate) fn morsel_worker_pool() -> Option<&'static MorselWorkerPool> {
    static POOL: std::sync::OnceLock<Option<MorselWorkerPool>> = std::sync::OnceLock::new();
    POOL.get_or_init(MorselWorkerPool::new).as_ref()
}

#[repr(align(128))]
struct HelperResultSlot<T> {
    result: crate::sync::Mutex<Option<WorkerResult<T>>>,
}

struct OwnedMorselJob<P: Pipeline + Send + 'static>
where
    P::Partial: 'static,
{
    pipeline: std::sync::Arc<P>,
    budget: MemoryBudget,
    first: usize,
    total: usize,
    morsel_rows: usize,
    morsels: usize,
    workers: usize,
    next: AtomicUsize,
    stop: AtomicBool,
    helper_slots: Vec<HelperResultSlot<P::Partial>>,
}

impl<P: Pipeline + Send + 'static> OwnedMorselJob<P>
where
    P::Partial: 'static,
{
    fn claim_and_run(&self, mut partial: P::Partial) -> WorkerResult<P::Partial> {
        let mut claims = 0u64;
        loop {
            if self.pipeline.done() {
                break;
            }
            let index = self.next.fetch_add(1, Ordering::Relaxed);
            claims = claims.saturating_add(1);
            if index >= self.morsels || self.stop.load(Ordering::Relaxed) {
                break;
            }
            let low = index
                .checked_mul(self.morsel_rows)
                .and_then(|offset| offset.checked_add(self.first))
                .ok_or(MorselError::Overflow {
                    what: "a morsel's first row",
                });
            let ran = low.and_then(|low| {
                self.pipeline.run(
                    low..low.saturating_add(self.morsel_rows).min(self.total),
                    &mut partial,
                    &self.budget,
                )
            });
            if let Err(error) = ran {
                self.stop.store(true, Ordering::Relaxed);
                self.pipeline.refund(partial, &self.budget);
                let now = Instant::now();
                return WorkerResult {
                    partial: Err(error),
                    claim_nanos: 0.0,
                    claims,
                    began: now,
                    finished: now,
                };
            }
        }
        let now = Instant::now();
        WorkerResult {
            partial: Ok(partial),
            claim_nanos: 0.0,
            claims,
            began: now,
            finished: now,
        }
    }
}

impl<P: Pipeline + Send + 'static> PoolTask for OwnedMorselJob<P>
where
    P::Partial: 'static,
{
    fn run_worker(&self, helper_slot: usize) {
        let began = Instant::now();
        let mut result = self.claim_and_run(self.pipeline.empty_for(self.workers, &self.budget));
        result.began = began;
        result.finished = Instant::now();
        if let Some(slot) = self.helper_slots.get(helper_slot) {
            *slot.result.lock() = Some(result);
        } else if let Ok(partial) = result.partial {
            self.pipeline.refund(partial, &self.budget);
        }
    }
}

/// Runs a `'static` pipeline on the persistent [`MorselWorkerPool`] using live measured pool
/// wakeup costs (`choose_degree`), eliminating per-query OS thread spawn/teardown overhead.
pub fn execute_owned<P: Pipeline + Send + 'static>(
    pipeline: std::sync::Arc<P>,
    mode: ParallelMode,
    costs: &mut MachineCosts,
    budget: &MemoryBudget,
) -> Result<(P::Partial, RunStats), MorselError>
where
    P::Partial: 'static,
{
    let total = pipeline.rows();
    let mut partial = pipeline.empty();
    let mut stats = RunStats {
        workers: 1,
        ..RunStats::default()
    };
    if mode != ParallelMode::On {
        if let Err(err) = pipeline.run(0..total, &mut partial, budget) {
            pipeline.refund(partial, budget);
            return Err(err);
        }
        stats.morsels = 1;
        stats.morsel_rows = total;
        stats.pilot_rows = total;
        return Ok((partial, stats));
    }
    let Some(pool) = morsel_worker_pool() else {
        return execute(&*pipeline, mode, costs, budget);
    };
    let mut pool_costs = pool.costs(Some(costs.cores()));
    let mut using_stated = false;
    if let (Some(stated), Some(measured)) =
        (costs.worker_start.mean(), pool_costs.worker_start.mean())
    {
        if stated < measured {
            pool_costs = costs.clone();
            using_stated = true;
        }
    }
    let Some(start_nanos) = pool_costs.worker_start.mean() else {
        if let Err(err) = pipeline.run(0..total, &mut partial, budget) {
            pipeline.refund(partial, budget);
            return Err(err);
        }
        stats.morsels = 1;
        stats.morsel_rows = total;
        stats.pilot_rows = total;
        return Ok((partial, stats));
    };
    let began = Instant::now();
    let mut done = 0usize;
    let mut size = 1usize;
    let mut first_nanos = 0.0f64;
    let mut rest_nanos = 0.0f64;
    let mut rest_calls = 0usize;
    let mut rest_units = 0usize;
    while done < total && !pipeline.done() {
        let end = done.saturating_add(size).min(total);
        let units = end.saturating_sub(done);
        let call_start = Instant::now();
        if let Err(err) = pipeline.run(done..end, &mut partial, budget) {
            pipeline.refund(partial, budget);
            return Err(err);
        }
        let call_ns = nanos(call_start.elapsed());
        if stats.morsels == 0 {
            first_nanos = call_ns;
        } else {
            rest_nanos += call_ns;
            rest_calls = rest_calls.saturating_add(1);
            rest_units = rest_units.saturating_add(units);
        }
        stats.morsels = stats.morsels.saturating_add(1);
        done = end;
        // Run at least a second pilot call (`size = 2`) when total >= 3 so fixed per-morsel setup
        // cost (e.g., B-tree root-to-leaf descent) can be separated from marginal per-unit work;
        // if that call's marginal estimate is non-positive due to clock jitter, take one more
        // doubling so marginal work isn't overstated by setup cost.
        let need_setup_sample = !using_stated
            && ((stats.morsels == 1 && total >= 3)
                || (stats.morsels == 2
                    && rest_nanos <= (rest_calls as f64) * first_nanos
                    && done < total));
        if !need_setup_sample && nanos(began.elapsed()) >= start_nanos {
            break;
        }
        size = size.saturating_mul(2);
    }
    stats.pilot_rows = done;
    let rest = total.saturating_sub(done);
    if rest == 0 || pipeline.done() {
        return Ok((partial, stats));
    }
    let total_pilot_nanos = nanos(began.elapsed());
    let mean_row_nanos = (total_pilot_nanos / done.max(1) as f64).max(1.0);
    let (row_nanos, degree_costs) = if !using_stated && rest_calls > 0 && rest_units > rest_calls {
        let denom = rest_units.saturating_sub(rest_calls) as f64;
        let marginal = (rest_nanos - (rest_calls as f64) * first_nanos) / denom;
        let (r, setup) = if marginal.is_finite() && marginal > 0.0 && marginal <= first_nanos {
            (marginal, (first_nanos - marginal).max(0.0))
        } else {
            (mean_row_nanos, (first_nanos - mean_row_nanos).max(0.0))
        };
        let eff_dispatch = pool_costs.dispatch.mean().unwrap_or(1.0) + setup;
        (
            r,
            MachineCosts::stated(pool_costs.cores(), start_nanos, eff_dispatch),
        )
    } else {
        (mean_row_nanos, pool_costs)
    };
    let degree = choose_degree(mode, rest, row_nanos, &degree_costs);
    let (combined, run) = execute_owned_at_with_seed(
        pipeline,
        done,
        degree,
        pool,
        Some(costs),
        budget,
        Some(partial),
    )?;
    stats.workers = run.workers;
    stats.morsels = stats.morsels.saturating_add(run.morsels);
    stats.morsel_rows = run.morsel_rows;
    Ok((combined, stats))
}

fn execute_owned_at_with_seed<P: Pipeline + Send + 'static>(
    pipeline: std::sync::Arc<P>,
    first: usize,
    degree: Degree,
    pool: &MorselWorkerPool,
    costs: Option<&mut MachineCosts>,
    budget: &MemoryBudget,
    mut seed: Option<P::Partial>,
) -> Result<(P::Partial, RunStats), MorselError>
where
    P::Partial: 'static,
{
    let total = pipeline.rows();
    let rest = total.saturating_sub(first);
    let (workers, morsel_rows) = match degree {
        Degree::Parallel {
            workers,
            morsel_rows,
        } if workers.get() > 1 && rest > 0 => (workers.get(), morsel_rows.get()),
        _ => {
            let mut partial = seed.unwrap_or_else(|| pipeline.empty_for(1, budget));
            if let Err(err) = pipeline.run(first..total.max(first), &mut partial, budget) {
                pipeline.refund(partial, budget);
                return Err(err);
            }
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
    let want_helpers = workers.saturating_sub(1).min(pool.helpers);
    let mut helper_slots = Vec::new();
    helper_slots.try_reserve_exact(want_helpers)?;
    for _ in 0..want_helpers {
        helper_slots.push(HelperResultSlot {
            result: crate::sync::Mutex::new(None),
        });
    }
    let job = std::sync::Arc::new(OwnedMorselJob {
        pipeline: std::sync::Arc::clone(&pipeline),
        budget: budget.clone(),
        first,
        total,
        morsel_rows,
        morsels,
        workers,
        next: AtomicUsize::new(0),
        stop: AtomicBool::new(false),
        helper_slots,
    });
    let dispatched_at = Instant::now();
    let wave_res = pool.run_wave_with_caller(std::sync::Arc::clone(&job), workers, || {
        let mut mine_partial = seed
            .take()
            .unwrap_or_else(|| job.pipeline.empty_for(workers, &job.budget));
        job.pipeline
            .prepare_worker(&mut mine_partial, workers, &job.budget);
        job.claim_and_run(mine_partial)
    });
    let (mine, participated) = match wave_res {
        Ok(ok) => ok,
        Err(err) => {
            if let Some(leftover) = seed {
                pipeline.refund(leftover, budget);
            }
            for slot in &job.helper_slots {
                if let Some(result) = slot.result.lock().take() {
                    if let Ok(partial) = result.partial {
                        pipeline.refund(partial, budget);
                    }
                }
            }
            return Err(err);
        }
    };
    let mut helper_results = Vec::new();
    helper_results.try_reserve_exact(job.helper_slots.len())?;
    for slot in &job.helper_slots {
        if let Some(result) = slot.result.lock().take() {
            helper_results.push(result);
        }
    }
    if let Some(costs) = costs {
        for result in &helper_results {
            let wake = result.began.saturating_duration_since(dispatched_at);
            costs.worker_start.record(nanos(wake));
        }
    }
    let mut partials = Vec::new();
    if let Err(err) = partials.try_reserve_exact(helper_results.len().saturating_add(1)) {
        if let Ok(partial) = mine.partial {
            pipeline.refund(partial, budget);
        }
        for result in helper_results {
            if let Ok(partial) = result.partial {
                pipeline.refund(partial, budget);
            }
        }
        return Err(err.into());
    }
    let mut first_err: Option<MorselError> = None;
    for result in std::iter::once(mine).chain(helper_results) {
        match result.partial {
            Ok(partial) => partials.push(partial),
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
        }
    }
    if let Some(err) = first_err {
        for partial in partials {
            pipeline.refund(partial, budget);
        }
        return Err(err);
    }
    let merged = pipeline.combine_all(partials, participated, budget)?;
    Ok((
        merged,
        RunStats {
            workers: participated,
            morsels,
            morsel_rows,
            pilot_rows: 0,
        },
    ))
}

/// A REAL sum kept exact until its one rounding: the non-overlapping partials of Shewchuk's
/// "Adaptive Precision Floating-Point Arithmetic" (1997), as Python's `math.fsum` keeps them, and
/// a count of [`CARRY_UNIT`]s the partials hand on (lane R4). The sum of a set of doubles is then
/// one number whatever the order they arrive in, so a parallel sum equals the serial one, even
/// where a running sum passes the double's range and comes back. Finite partials never overlap,
/// so there are at most as many as the double's exponent range over its precision (2098 / 53,
/// about 40): the bound is the format's.
#[derive(Clone, Debug, Default)]
pub struct ExactSum {
    /// Inline zero-alloc exact two-component accumulator (`fast_hi + fast_lo` exact in ℝ via
    /// Knuth's TwoSum); flushed into `partials` only on overflow, special values, or finalization.
    fast_hi: f64,
    fast_lo: f64,
    fast_used: bool,
    /// Each below [`CARRY_UNIT`], so together below twice it.
    partials: Vec<f64>,
    /// The sum's multiple of [`CARRY_UNIT`] the partials don't hold.
    carry: i64,
    /// The sum of the non-finite inputs.
    special: Option<f64>,
}

impl PartialEq for ExactSum {
    fn eq(&self, other: &Self) -> bool {
        if !self.fast_used && !other.fast_used {
            return self.partials == other.partials
                && self.carry == other.carry
                && self.special == other.special;
        }
        let mut a = self.clone();
        let mut b = other.clone();
        let _ = a.flush_fast();
        let _ = b.flush_fast();
        a.partials == b.partials && a.carry == b.carry && a.special == b.special
    }
}

/// 2^1021, the unit of [`ExactSum`]'s carry. An input below it, a partial below it and the
/// partials' sum below twice it add to less than 2^1023, so no step of the two-sum overflows: a
/// finite binary64 is below 2^1024 (IEEE 754-2019, table 3.5: emax 1023).
const CARRY_UNIT: f64 = f64::from_bits(0x7FC0_0000_0000_0000);
/// 2^-1021, a normal double, so scaling by it is exact down to the subnormals.
const CARRY_UNIT_INVERSE: f64 = f64::from_bits(0x0020_0000_0000_0000);

impl ExactSum {
    #[inline]
    pub fn add(&mut self, value: f64) -> Result<(), MorselError> {
        // Zero-alloc exact Knuth TwoSum path for finite non-zero values below `CARRY_UNIT`
        // (Boldo-Graillat-Muller 2017: exact even under subnormals whenever `|a + b| <= f64::MAX`,
        // guaranteed since `|fast_hi|, |value| < 2^1021`). Zeroes route to `add_slow` so signed
        // zero (`-0.0 + -0.0 = -0.0`) stays bit-identical to Shewchuk expansion.
        if value != 0.0 && value.abs() < CARRY_UNIT {
            let s = self.fast_hi + value;
            let v = s - self.fast_hi;
            let e1 = (self.fast_hi - (s - v)) + (value - v);
            let lo_s = self.fast_lo + e1;
            let lo_v = lo_s - self.fast_lo;
            let e2 = (self.fast_lo - (lo_s - lo_v)) + (e1 - lo_v);
            if s.abs() < CARRY_UNIT && lo_s.abs() < CARRY_UNIT {
                self.fast_hi = s;
                self.fast_lo = lo_s;
                self.fast_used = true;
                if e2 == 0.0 {
                    return Ok(());
                }
                return self.add_slow(e2);
            }
            self.flush_fast()?;
        }
        self.add_slow(value)
    }

    fn flush_fast(&mut self) -> Result<(), MorselError> {
        if !self.fast_used {
            return Ok(());
        }
        let hi = self.fast_hi;
        let lo = self.fast_lo;
        self.fast_hi = 0.0;
        self.fast_lo = 0.0;
        self.fast_used = false;
        self.add_slow(hi)?;
        if lo != 0.0 {
            self.add_slow(lo)?;
        }
        Ok(())
    }

    fn add_slow(&mut self, value: f64) -> Result<(), MorselError> {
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
        if other.fast_used {
            self.add(other.fast_hi)?;
            if other.fast_lo != 0.0 {
                self.add(other.fast_lo)?;
            }
        }
        for partial in &other.partials {
            self.add_slow(*partial)?;
        }
        self.carry = self
            .carry
            .checked_add(other.carry)
            .ok_or(MorselError::Overflow {
                what: "an exact sum's carry",
            })?;
        if let Some(special) = other.special {
            self.add_slow(special)?;
        }
        Ok(())
    }

    /// The sum as a payload slot's bytes (lane G8, the serial loop under `RealSums::Exact`): a tag
    /// for `special` (0 none, 1 plus infinity, 2 minus infinity), the carry's eight bytes, then
    /// each partial's bits. A NaN special has none: the caller keeps it as SQLite's NULL.
    pub(crate) fn write_to(&self, out: &mut crate::alloc::Vec<u8>) -> Result<(), MorselError> {
        if self.fast_used {
            let mut flushed = self.clone();
            flushed.flush_fast()?;
            return flushed.write_to(out);
        }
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
            fast_hi: 0.0,
            fast_lo: 0.0,
            fast_used: false,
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
        if self.fast_used {
            if self.partials.is_empty() && self.carry == 0 {
                return self.fast_hi + self.fast_lo;
            }
            let mut flushed = self.clone();
            if flushed.flush_fast().is_ok() {
                return flushed.value();
            }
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

/// Format supported by zero-allocation integer `strftime(..., 'unixepoch')` grouping.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateBucketFormat {
    /// `strftime('%Y', ..., 'unixepoch')` -> `"YYYY"`, bucket key is `year`.
    Year,
    /// `strftime('%Y-%m', ..., 'unixepoch')` -> `"YYYY-MM"`, bucket key is `year * 12 + (month - 1)`.
    YearMonth,
    /// `strftime('%Y-%m-%d', ..., 'unixepoch')` -> `"YYYY-MM-DD"`, bucket key is `days` since epoch.
    YearMonthDay,
}

/// Specification for transforming an integer timestamp column into a zero-alloc date bucket key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DateBucketSpec {
    pub format: DateBucketFormat,
    /// Positive integer divisor applied with SQLite truncating integer division (`col / divisor`).
    pub divisor: i64,
}

/// Inclusive Unix-second bounds matching SQLite's proleptic Gregorian years `0000-01-01 00:00:00`
/// through `9999-12-31 23:59:59` (`JD 1721059.5 .. 5373484.5`).
const UNIX_SECS_YEAR_0000: i64 = -62_167_219_200;
const UNIX_SECS_YEAR_9999_END: i64 = 253_402_300_799;

/// Converts Unix epoch seconds into a packed sortable integer date-bucket key using Howard
/// Hinnant's exact civil-from-days algorithm (`chrono`-free, zero allocations). Returns `None`
/// outside `0000-01-01..=9999-12-31` so callers fall back identically to `exec_strftime`.
#[inline]
pub(crate) fn civil_bucket_key(unix_secs: i64, format: DateBucketFormat) -> Option<i64> {
    if !(UNIX_SECS_YEAR_0000..=UNIX_SECS_YEAR_9999_END).contains(&unix_secs) {
        return None;
    }
    let days = unix_secs.div_euclid(86_400);
    if matches!(format, DateBucketFormat::YearMonthDay) {
        return Some(days);
    }
    let (year, month, _) = civil_from_days(days)?;
    match format {
        DateBucketFormat::Year => Some(year),
        DateBucketFormat::YearMonth => year
            .checked_mul(12)
            .and_then(|ym| ym.checked_add(month.checked_sub(1)?)),
        DateBucketFormat::YearMonthDay => Some(days),
    }
}

#[inline]
fn civil_from_days(days: i64) -> Option<(i64, i64, i64)> {
    let z = days.checked_add(719_468)?;
    let era = z.div_euclid(146_097);
    let doe = z.checked_sub(era.checked_mul(146_097)?)?;
    let yoe = doe
        .checked_sub(doe.checked_div(1_460)?)?
        .checked_add(doe.checked_div(36_524)?)?
        .checked_sub(doe.checked_div(146_096)?)?
        .checked_div(365)?;
    let y = yoe.checked_add(era.checked_mul(400)?)?;
    let doy = doe.checked_sub(
        yoe.checked_mul(365)?
            .checked_add(yoe.checked_div(4)?)?
            .checked_sub(yoe.checked_div(100)?)?,
    )?;
    let mp = doy.checked_mul(5)?.checked_add(2)?.checked_div(153)?;
    let day = doy
        .checked_sub(mp.checked_mul(153)?.checked_add(2)?.checked_div(5)?)?
        .checked_add(1)?;
    let month = if mp < 10 {
        mp.checked_add(3)?
    } else {
        mp.checked_sub(9)?
    };
    let year = if month <= 2 { y.checked_add(1)? } else { y };
    Some((year, month, day))
}

/// Inverse of [`civil_from_days`] (Howard Hinnant's exact civil-to-days algorithm): returns the
/// Unix day number (`1970-01-01 == 0`) for `(year, month, day)`.
#[inline]
fn days_from_civil(year: i64, month: i64, day: i64) -> Option<i64> {
    let y = if month <= 2 {
        year.checked_sub(1)?
    } else {
        year
    };
    let era = y.div_euclid(400);
    let yoe = y.checked_sub(era.checked_mul(400)?)?;
    let m_adj = if month > 2 {
        month.checked_sub(3)?
    } else {
        month.checked_add(9)?
    };
    let doy = m_adj
        .checked_mul(153)?
        .checked_add(2)?
        .checked_div(5)?
        .checked_add(day.checked_sub(1)?)?;
    let doe = yoe
        .checked_mul(365)?
        .checked_add(yoe.checked_div(4)?)?
        .checked_sub(yoe.checked_div(100)?)?
        .checked_add(doy)?;
    era.checked_mul(146_097)?
        .checked_add(doe)?
        .checked_sub(719_468)
}

/// Returns `(bucket_key, lo_raw_inclusive, hi_raw_inclusive)` for a non-negative `unix_secs`
/// divided by positive `divisor`, so any raw timestamp `v in lo_raw..=hi_raw` lands in the exact
/// same `bucket_key` without repeating calendar division or hash lookup.
pub(crate) fn civil_bucket_raw_bounds(
    unix_secs: i64,
    divisor: i64,
    format: DateBucketFormat,
) -> Option<(i64, i64, i64)> {
    if divisor <= 0 || unix_secs < 0 {
        return None;
    }
    let key = civil_bucket_key(unix_secs, format)?;
    let (lo_sec, hi_sec_excl) = match format {
        DateBucketFormat::Year => {
            let d0 = days_from_civil(key, 1, 1)?;
            let d1 = days_from_civil(key.checked_add(1)?, 1, 1)?;
            (d0.checked_mul(86_400)?, d1.checked_mul(86_400)?)
        }
        DateBucketFormat::YearMonth => {
            let year = key.div_euclid(12);
            let month = key.rem_euclid(12).checked_add(1)?;
            let (ny, nm) = if month == 12 {
                (year.checked_add(1)?, 1)
            } else {
                (year, month.checked_add(1)?)
            };
            let d0 = days_from_civil(year, month, 1)?;
            let d1 = days_from_civil(ny, nm, 1)?;
            (d0.checked_mul(86_400)?, d1.checked_mul(86_400)?)
        }
        DateBucketFormat::YearMonthDay => (
            key.checked_mul(86_400)?,
            key.checked_add(1)?.checked_mul(86_400)?,
        ),
    };
    let clamped_lo = lo_sec.max(0);
    let clamped_hi = hi_sec_excl.min(UNIX_SECS_YEAR_9999_END.checked_add(1)?);
    if clamped_lo >= clamped_hi {
        return None;
    }
    let lo_raw = clamped_lo.checked_mul(divisor)?;
    let hi_raw = clamped_hi.checked_mul(divisor)?.checked_sub(1)?;
    Some((key, lo_raw, hi_raw))
}

/// Formats a packed integer bucket key produced by [`civil_bucket_key`] back to SQLite `strftime`
/// text (called once per distinct output group).
pub(crate) fn format_date_bucket(
    bucket_key: i64,
    format: DateBucketFormat,
) -> Result<Value, MorselError> {
    match format {
        DateBucketFormat::Year => Ok(Value::build_text(format!("{bucket_key:04}"))),
        DateBucketFormat::YearMonth => {
            let year = bucket_key.div_euclid(12);
            let month = bucket_key.rem_euclid(12).saturating_add(1);
            Ok(Value::build_text(format!("{year:04}-{month:02}")))
        }
        DateBucketFormat::YearMonthDay => {
            let (year, month, day) = civil_from_days(bucket_key).ok_or(MorselError::Overflow {
                what: "a date bucket key",
            })?;
            Ok(Value::build_text(format!("{year:04}-{month:02}-{day:02}")))
        }
    }
}

/// Operand source for a raw-scan `LIKE` pattern or `ESCAPE` clause.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LikeOperand {
    Literal(String),
    Parameter(NonZeroUsize),
}

/// `column [NOT] LIKE pattern [ESCAPE escape]` evaluated directly on raw record slices in
/// [`crate::vdbe::morsel_scan::TableRawRows`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LikeFilter {
    pub column: usize,
    pub pattern: LikeOperand,
    pub escape: Option<LikeOperand>,
    pub negated: bool,
}

/// Target integer operand for [`JsonIntFilter`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonIntTarget {
    Literal(i64),
    Parameter(NonZeroUsize),
}

/// Top-level JSON integer field equality (`json_extract(col, '$.key') = target` or
/// `CAST(col->>'key' AS BIGINT) = target`) evaluated directly on borrowed UTF-8 JSON bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsonIntFilter {
    pub column: usize,
    pub key: String,
    pub target: JsonIntTarget,
}

/// Result of zero-allocation RFC 8259 top-level JSON integer field scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonIntMatch {
    /// Document is a valid top-level JSON object whose unique `key` holds integer `v`.
    Int(i64),
    /// Document is a valid top-level JSON object where `key` is absent or JSON `null`.
    AbsentOrNull,
    /// Document is malformed, JSONB binary, non-object, uses escapes/duplicate keys, or holds a
    /// non-integer value requiring full SQLite/PG JSON evaluation.
    Fallback,
}

/// Validates a top-level RFC 8259 JSON object without heap allocation or recursion and extracts
/// an exact `i64` for `key`. Any non-trivial construct returns [`JsonIntMatch::Fallback`].
pub fn eval_json_top_level_int(bytes: &[u8], key: &str) -> JsonIntMatch {
    let key_bytes = key.as_bytes();
    let skip_ws = |mut p: usize| -> usize {
        while let Some(&b) = bytes.get(p) {
            if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                p = p.saturating_add(1);
            } else {
                break;
            }
        }
        p
    };
    let mut pos = skip_ws(0);
    if bytes.get(pos) != Some(&b'{') {
        return JsonIntMatch::Fallback;
    }
    pos = skip_ws(pos.saturating_add(1));
    if bytes.get(pos) == Some(&b'}') {
        pos = skip_ws(pos.saturating_add(1));
        return if pos == bytes.len() {
            JsonIntMatch::AbsentOrNull
        } else {
            JsonIntMatch::Fallback
        };
    }

    let mut matched: Option<Option<i64>> = None;
    loop {
        if bytes.get(pos) != Some(&b'"') {
            return JsonIntMatch::Fallback;
        }
        pos = pos.saturating_add(1);
        let key_start = pos;
        let mut closed = false;
        while let Some(&b) = bytes.get(pos) {
            if b == b'"' {
                closed = true;
                break;
            }
            if b == b'\\' || b < 0x20 {
                return JsonIntMatch::Fallback;
            }
            pos = pos.saturating_add(1);
        }
        if !closed {
            return JsonIntMatch::Fallback;
        }
        let Some(field) = bytes.get(key_start..pos) else {
            return JsonIntMatch::Fallback;
        };
        let is_target = field == key_bytes;
        pos = skip_ws(pos.saturating_add(1));
        if bytes.get(pos) != Some(&b':') {
            return JsonIntMatch::Fallback;
        }
        pos = skip_ws(pos.saturating_add(1));

        if is_target {
            if matched.is_some() {
                return JsonIntMatch::Fallback;
            }
            let Some(&first) = bytes.get(pos) else {
                return JsonIntMatch::Fallback;
            };
            if bytes.get(pos..pos.saturating_add(4)) == Some(b"null") {
                pos = pos.saturating_add(4);
                matched = Some(None);
            } else if first == b'-' || first.is_ascii_digit() {
                let val_start = pos;
                if first == b'-' {
                    pos = pos.saturating_add(1);
                }
                let digits_start = pos;
                while let Some(&d) = bytes.get(pos) {
                    if d.is_ascii_digit() {
                        pos = pos.saturating_add(1);
                    } else {
                        break;
                    }
                }
                if pos == digits_start {
                    return JsonIntMatch::Fallback;
                }
                if digits_start.saturating_add(1) < pos && bytes.get(digits_start) == Some(&b'0') {
                    return JsonIntMatch::Fallback;
                }
                if matches!(bytes.get(pos), Some(b'.' | b'e' | b'E')) {
                    return JsonIntMatch::Fallback;
                }
                let Some(num_bytes) = bytes.get(val_start..pos) else {
                    return JsonIntMatch::Fallback;
                };
                let Ok(num_str) = std::str::from_utf8(num_bytes) else {
                    return JsonIntMatch::Fallback;
                };
                let Ok(parsed) = num_str.parse::<i64>() else {
                    return JsonIntMatch::Fallback;
                };
                matched = Some(Some(parsed));
            } else {
                return JsonIntMatch::Fallback;
            }
        } else {
            // Skip non-target JSON value flatly (zero recursion, strict RFC 8259 check).
            let Some(next_pos) = skip_simple_json_value(bytes, pos) else {
                return JsonIntMatch::Fallback;
            };
            pos = next_pos;
        }

        pos = skip_ws(pos);
        match bytes.get(pos) {
            Some(&b',') => {
                pos = skip_ws(pos.saturating_add(1));
            }
            Some(&b'}') => {
                pos = skip_ws(pos.saturating_add(1));
                if pos != bytes.len() {
                    return JsonIntMatch::Fallback;
                }
                return match matched {
                    Some(Some(v)) => JsonIntMatch::Int(v),
                    Some(None) | None => JsonIntMatch::AbsentOrNull,
                };
            }
            _ => return JsonIntMatch::Fallback,
        }
    }
}

fn skip_scalar_json_value(bytes: &[u8], start: usize) -> Option<usize> {
    let mut pos = start;
    let first = *bytes.get(pos)?;
    match first {
        b'"' => {
            pos = pos.saturating_add(1);
            while let Some(&b) = bytes.get(pos) {
                if b == b'"' {
                    return Some(pos.saturating_add(1));
                }
                if b == b'\\' || b < 0x20 {
                    return None;
                }
                pos = pos.saturating_add(1);
            }
            None
        }
        b't' => (bytes.get(pos..pos.saturating_add(4)) == Some(b"true"))
            .then_some(pos.saturating_add(4)),
        b'f' => (bytes.get(pos..pos.saturating_add(5)) == Some(b"false"))
            .then_some(pos.saturating_add(5)),
        b'n' => (bytes.get(pos..pos.saturating_add(4)) == Some(b"null"))
            .then_some(pos.saturating_add(4)),
        b'-' | b'0'..=b'9' => {
            if first == b'-' {
                pos = pos.saturating_add(1);
            }
            let d0 = pos;
            while matches!(bytes.get(pos), Some(b'0'..=b'9')) {
                pos = pos.saturating_add(1);
            }
            if pos == d0 || (d0.saturating_add(1) < pos && bytes.get(d0) == Some(&b'0')) {
                return None;
            }
            if bytes.get(pos) == Some(&b'.') {
                pos = pos.saturating_add(1);
                let f0 = pos;
                while matches!(bytes.get(pos), Some(b'0'..=b'9')) {
                    pos = pos.saturating_add(1);
                }
                if pos == f0 {
                    return None;
                }
            }
            if matches!(bytes.get(pos), Some(b'e' | b'E')) {
                pos = pos.saturating_add(1);
                if matches!(bytes.get(pos), Some(b'+' | b'-')) {
                    pos = pos.saturating_add(1);
                }
                let e0 = pos;
                while matches!(bytes.get(pos), Some(b'0'..=b'9')) {
                    pos = pos.saturating_add(1);
                }
                if pos == e0 {
                    return None;
                }
            }
            Some(pos)
        }
        _ => None,
    }
}

/// Flat non-recursive scanner validating and skipping one JSON value (scalar or flat scalar array).
/// Returns `None` on anything malformed, nested, or escaped so the caller falls back to full JSON.
fn skip_simple_json_value(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'[') {
        return skip_scalar_json_value(bytes, start);
    }
    let mut pos = start.saturating_add(1);
    loop {
        while matches!(bytes.get(pos), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            pos = pos.saturating_add(1);
        }
        if bytes.get(pos) == Some(&b']') {
            return Some(pos.saturating_add(1));
        }
        pos = skip_scalar_json_value(bytes, pos)?;
        while matches!(bytes.get(pos), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            pos = pos.saturating_add(1);
        }
        match bytes.get(pos) {
            Some(&b',') => {
                pos = pos.saturating_add(1);
                while matches!(bytes.get(pos), Some(b' ' | b'\t' | b'\n' | b'\r')) {
                    pos = pos.saturating_add(1);
                }
                if bytes.get(pos) == Some(&b']') {
                    return None;
                }
            }
            Some(&b']') => return Some(pos.saturating_add(1)),
            _ => return None,
        }
    }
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
    /// `column` in boolean context: non-null non-zero numeric value (falls back on text/blob).
    Truthy {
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
            Predicate::Truthy { column: at } => match column(row, *at)? {
                Value::Null => false,
                Value::Numeric(Numeric::Integer(i)) => *i != 0,
                Value::Numeric(Numeric::Float(f)) => {
                    let v = f64::from(*f);
                    v != 0.0 && !v.is_nan()
                }
                Value::Text(_) | Value::Blob(_) => {
                    return Err(MorselError::Unsupported {
                        kind: "non-numeric truthy predicate",
                    });
                }
            },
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
    /// `COUNT(DISTINCT col)` over non-NULL values (parallel per-worker distinct sets merged across
    /// morsels with exact memory budget charging).
    CountDistinct(usize),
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
pub(crate) enum Accumulator {
    Count(u64),
    CountDistinct {
        set: rustc_hash::FxHashSet<KeyPart>,
        charged: usize,
    },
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
    pub(crate) fn new(aggregate: Aggregate, sums: RealSums) -> Self {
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
            Aggregate::CountDistinct(_) => Accumulator::CountDistinct {
                set: rustc_hash::FxHashSet::default(),
                charged: 0,
            },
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

    pub(crate) fn step(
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
            (Accumulator::CountDistinct { set, charged }, Aggregate::CountDistinct(at)) => {
                let value = column(row, at)?;
                if !matches!(value, Value::Null) {
                    let part = key_part(value);
                    if !set.contains(&part) {
                        let extra = std::mem::size_of::<KeyPart>().saturating_add(match &part {
                            KeyPart::Text(s) => s.len(),
                            KeyPart::Blob(b) => b.len(),
                            _ => 0,
                        });
                        budget.charge(extra)?;
                        if let Err(err) = set.try_reserve(1) {
                            budget.release(extra);
                            return Err(err.into());
                        }
                        *charged = charged.saturating_add(extra);
                        set.insert(part);
                    }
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

    pub(crate) fn merge(&mut self, other: Accumulator) -> Result<(), MorselError> {
        match (self, other) {
            (Accumulator::Ordered { inputs, .. }, Accumulator::Ordered { inputs: more, .. }) => {
                inputs.try_reserve(more.len())?;
                inputs.extend(more);
            }
            (Accumulator::Count(count), Accumulator::Count(more)) => {
                *count = count.saturating_add(more)
            }
            (
                Accumulator::CountDistinct { set, charged },
                Accumulator::CountDistinct {
                    set: more,
                    charged: more_charged,
                },
            ) => {
                set.try_reserve(more.len())?;
                set.extend(more);
                *charged = charged.saturating_add(more_charged);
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

    pub(crate) fn finish(self) -> Result<Value, MorselError> {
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
            Accumulator::CountDistinct { set, .. } => {
                Value::from_i64(i64::try_from(set.len()).map_err(|_| MorselError::IntegerOverflow)?)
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

/// Borrowed canonical key part used during hash lookup without heap allocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KeyPartRef<'a> {
    Null,
    Int(i64),
    Real(u64),
    Text(&'a [u8]),
    Blob(&'a [u8]),
}

#[inline]
fn canonical_real_bits(f: f64) -> u64 {
    if f.is_nan() {
        f64::NAN.to_bits()
    } else if f == 0.0 {
        0.0f64.to_bits()
    } else {
        f.to_bits()
    }
}

fn key_part_ref(value: &Value) -> KeyPartRef<'_> {
    match value {
        Value::Null => KeyPartRef::Null,
        Value::Numeric(Numeric::Integer(i)) => KeyPartRef::Int(*i),
        Value::Numeric(Numeric::Float(f)) => {
            let f = f64::from(*f);
            match integral(f) {
                Some(i) => KeyPartRef::Int(i),
                None => KeyPartRef::Real(canonical_real_bits(f)),
            }
        }
        Value::Text(text) => KeyPartRef::Text(text.as_str().as_bytes()),
        Value::Blob(_) => KeyPartRef::Blob(value.to_blob().unwrap_or_default()),
    }
}

#[inline]
fn splitmix64(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ z.wrapping_shr(30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ z.wrapping_shr(27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ z.wrapping_shr(31)
}

#[inline]
fn hash_bytes(mut acc: u64, bytes: &[u8]) -> u64 {
    let (chunks, rem) = bytes.as_chunks::<8>();
    for chunk in chunks {
        let word = u64::from_le_bytes(*chunk);
        acc = splitmix64(acc ^ word);
    }
    if !rem.is_empty() {
        let mut tail = 0u64;
        for (i, &b) in rem.iter().enumerate() {
            let shift = u32::try_from(i.saturating_mul(8)).unwrap_or(0);
            tail |= u64::from(b).wrapping_shl(shift);
        }
        acc = splitmix64(acc ^ tail);
    }
    acc = splitmix64(acc ^ u64::try_from(bytes.len()).unwrap_or(u64::MAX));
    acc
}

fn hash_key_refs(parts: &[KeyPartRef<'_>]) -> u64 {
    let mut h = splitmix64(u64::try_from(parts.len()).unwrap_or(u64::MAX));
    for part in parts {
        match *part {
            KeyPartRef::Null => {
                h = splitmix64(h ^ 0x01);
            }
            KeyPartRef::Int(i) => {
                h = splitmix64(h ^ 0x02 ^ u64::from_ne_bytes(i.to_ne_bytes()));
            }
            KeyPartRef::Real(bits) => {
                h = splitmix64(h ^ 0x03 ^ bits);
            }
            KeyPartRef::Text(bytes) => {
                h = hash_bytes(splitmix64(h ^ 0x04), bytes);
            }
            KeyPartRef::Blob(bytes) => {
                h = hash_bytes(splitmix64(h ^ 0x05), bytes);
            }
        }
    }
    splitmix64(h)
}

#[inline]
fn radix_partition_of(hash: u64, radix_bits: u32) -> usize {
    if radix_bits == 0 {
        return 0;
    }
    let shift = 64u32.saturating_sub(radix_bits);
    usize::try_from(hash.wrapping_shr(shift)).unwrap_or(0)
}

/// Canonical scalar key part stored inline with variable bytes in a contiguous arena.
#[derive(Clone, Copy, Debug)]
enum ScalarKey {
    Null,
    Int(i64),
    Real(u64),
    Text { offset: u32, len: u32 },
    Blob { offset: u32, len: u32 },
}

/// Inline key storage for 0, 1, or 2 scalar key columns; 3+ columns live in `multi_parts`.
#[derive(Clone, Copy, Debug)]
enum FlatKey {
    Empty,
    One(ScalarKey),
    Two(ScalarKey, ScalarKey),
    Multi { offset: u32, len: u32 },
}

/// Open-addressing hash slot storing 64-bit hash beside the flat group index.
#[derive(Clone, Copy, Debug)]
struct HashSlot {
    hash: u64,
    group: u32,
}

const EMPTY_SLOT: u32 = u32::MAX;
/// One cache line of open-addressing hash slots (`64 / size_of::<HashSlot>() == 4`).
const INITIAL_HASH_SLOTS: usize = 64 / std::mem::size_of::<HashSlot>();

#[derive(Clone, Copy, Debug)]
struct FlatGroup {
    hash: u64,
    first_row: usize,
    key: FlatKey,
}

fn value_payload_bytes(v: &Value) -> usize {
    match v {
        Value::Text(t) => t.as_str().len(),
        Value::Blob(b) => b.len(),
        Value::Null | Value::Numeric(_) => 0,
    }
}

fn key_part_payload_bytes(part: KeyPartRef<'_>) -> usize {
    match part {
        KeyPartRef::Text(b) | KeyPartRef::Blob(b) => b.len(),
        KeyPartRef::Null | KeyPartRef::Int(_) | KeyPartRef::Real(_) => 0,
    }
}

fn scalar_matches<'a>(scalar: ScalarKey, arena_bytes: &[u8], rhs: KeyPartRef<'a>) -> bool {
    match (scalar, rhs) {
        (ScalarKey::Null, KeyPartRef::Null) => true,
        (ScalarKey::Int(a), KeyPartRef::Int(b)) => a == b,
        (ScalarKey::Real(a), KeyPartRef::Real(b)) => a == b,
        (ScalarKey::Text { offset, len }, KeyPartRef::Text(b))
        | (ScalarKey::Blob { offset, len }, KeyPartRef::Blob(b)) => {
            let Some(start) = usize::try_from(offset).ok() else {
                return false;
            };
            let Some(length) = usize::try_from(len).ok() else {
                return false;
            };
            let Some(end) = start.checked_add(length) else {
                return false;
            };
            arena_bytes.get(start..end) == Some(b)
        }
        _ => false,
    }
}

fn scalar_as_ref(scalar: ScalarKey, arena_bytes: &[u8]) -> Result<KeyPartRef<'_>, MorselError> {
    match scalar {
        ScalarKey::Null => Ok(KeyPartRef::Null),
        ScalarKey::Int(i) => Ok(KeyPartRef::Int(i)),
        ScalarKey::Real(bits) => Ok(KeyPartRef::Real(bits)),
        ScalarKey::Text { offset, len } => {
            let start = usize::try_from(offset).map_err(|_| MorselError::Overflow {
                what: "key arena offset",
            })?;
            let length = usize::try_from(len).map_err(|_| MorselError::Overflow {
                what: "key arena length",
            })?;
            let end = start.checked_add(length).ok_or(MorselError::Overflow {
                what: "key arena end",
            })?;
            let slice = arena_bytes
                .get(start..end)
                .ok_or(MorselError::Corrupt("key arena text slice out of bounds"))?;
            Ok(KeyPartRef::Text(slice))
        }
        ScalarKey::Blob { offset, len } => {
            let start = usize::try_from(offset).map_err(|_| MorselError::Overflow {
                what: "key arena offset",
            })?;
            let length = usize::try_from(len).map_err(|_| MorselError::Overflow {
                what: "key arena length",
            })?;
            let end = start.checked_add(length).ok_or(MorselError::Overflow {
                what: "key arena end",
            })?;
            let slice = arena_bytes
                .get(start..end)
                .ok_or(MorselError::Corrupt("key arena blob slice out of bounds"))?;
            Ok(KeyPartRef::Blob(slice))
        }
    }
}

fn flat_key_equals(
    key: FlatKey,
    arena_bytes: &[u8],
    multi_parts: &[ScalarKey],
    rhs: &[KeyPartRef<'_>],
) -> bool {
    match key {
        FlatKey::Empty => rhs.is_empty(),
        FlatKey::One(s0) => rhs
            .first()
            .is_some_and(|r0| rhs.len() == 1 && scalar_matches(s0, arena_bytes, *r0)),
        FlatKey::Two(s0, s1) => match (rhs.first(), rhs.get(1)) {
            (Some(r0), Some(r1)) if rhs.len() == 2 => {
                scalar_matches(s0, arena_bytes, *r0) && scalar_matches(s1, arena_bytes, *r1)
            }
            _ => false,
        },
        FlatKey::Multi { offset, len } => {
            let Some(start) = usize::try_from(offset).ok() else {
                return false;
            };
            let Some(length) = usize::try_from(len).ok() else {
                return false;
            };
            if length != rhs.len() {
                return false;
            }
            let Some(end) = start.checked_add(length) else {
                return false;
            };
            let Some(slice) = multi_parts.get(start..end) else {
                return false;
            };
            slice
                .iter()
                .zip(rhs.iter())
                .all(|(&s, &r)| scalar_matches(s, arena_bytes, r))
        }
    }
}

fn push_scalar(part: KeyPartRef<'_>, arena_bytes: &mut Vec<u8>) -> Result<ScalarKey, MorselError> {
    match part {
        KeyPartRef::Null => Ok(ScalarKey::Null),
        KeyPartRef::Int(i) => Ok(ScalarKey::Int(i)),
        KeyPartRef::Real(bits) => Ok(ScalarKey::Real(bits)),
        KeyPartRef::Text(b) => {
            let offset = u32::try_from(arena_bytes.len()).map_err(|_| MorselError::Overflow {
                what: "key arena byte offset",
            })?;
            let len = u32::try_from(b.len()).map_err(|_| MorselError::Overflow {
                what: "key text length",
            })?;
            arena_bytes.try_reserve(b.len())?;
            arena_bytes.extend_from_slice(b);
            Ok(ScalarKey::Text { offset, len })
        }
        KeyPartRef::Blob(b) => {
            let offset = u32::try_from(arena_bytes.len()).map_err(|_| MorselError::Overflow {
                what: "key arena byte offset",
            })?;
            let len = u32::try_from(b.len()).map_err(|_| MorselError::Overflow {
                what: "key blob length",
            })?;
            arena_bytes.try_reserve(b.len())?;
            arena_bytes.extend_from_slice(b);
            Ok(ScalarKey::Blob { offset, len })
        }
    }
}

fn push_flat_key(
    parts: &[KeyPartRef<'_>],
    arena_bytes: &mut Vec<u8>,
    multi_parts: &mut Vec<ScalarKey>,
) -> Result<FlatKey, MorselError> {
    let prev_bytes = arena_bytes.len();
    let prev_multi = multi_parts.len();
    let res = match parts {
        [] => Ok(FlatKey::Empty),
        [p0] => push_scalar(*p0, arena_bytes).map(FlatKey::One),
        [p0, p1] => {
            let s0 = push_scalar(*p0, arena_bytes)?;
            let s1 = push_scalar(*p1, arena_bytes)?;
            Ok(FlatKey::Two(s0, s1))
        }
        many => {
            let offset = u32::try_from(multi_parts.len()).map_err(|_| MorselError::Overflow {
                what: "key multi_parts offset",
            })?;
            let len = u32::try_from(many.len()).map_err(|_| MorselError::Overflow {
                what: "key multi_parts length",
            })?;
            multi_parts.try_reserve(many.len())?;
            for &part in many {
                let s = push_scalar(part, arena_bytes)?;
                multi_parts.push(s);
            }
            Ok(FlatKey::Multi { offset, len })
        }
    };
    if res.is_err() {
        arena_bytes.truncate(prev_bytes);
        multi_parts.truncate(prev_multi);
    }
    res
}

fn extract_key_refs<'a>(
    key: FlatKey,
    arena_bytes: &'a [u8],
    multi_parts: &[ScalarKey],
    out: &mut smallvec::SmallVec<[KeyPartRef<'a>; 4]>,
) -> Result<(), MorselError> {
    out.clear();
    match key {
        FlatKey::Empty => {}
        FlatKey::One(s0) => out.push(scalar_as_ref(s0, arena_bytes)?),
        FlatKey::Two(s0, s1) => {
            out.push(scalar_as_ref(s0, arena_bytes)?);
            out.push(scalar_as_ref(s1, arena_bytes)?);
        }
        FlatKey::Multi { offset, len } => {
            let start = usize::try_from(offset).map_err(|_| MorselError::Overflow {
                what: "key multi_parts offset",
            })?;
            let length = usize::try_from(len).map_err(|_| MorselError::Overflow {
                what: "key multi_parts length",
            })?;
            let end = start.checked_add(length).ok_or(MorselError::Overflow {
                what: "key multi_parts end",
            })?;
            let slice = multi_parts
                .get(start..end)
                .ok_or(MorselError::Corrupt("key multi_parts out of bounds"))?;
            for &s in slice {
                out.push(scalar_as_ref(s, arena_bytes)?);
            }
        }
    }
    Ok(())
}

fn ordered_input_bytes(accs: &[Accumulator]) -> usize {
    accs.iter().fold(0usize, |sum, acc| {
        sum.saturating_add(match acc {
            Accumulator::Ordered { inputs, .. } => inputs
                .len()
                .saturating_mul(std::mem::size_of::<(usize, Value)>()),
            Accumulator::CountDistinct { charged, .. } => *charged,
            _ => 0,
        })
    })
}

fn entry_payload_bytes(parts: &[KeyPartRef<'_>], rep_values: &[Value], num_aggs: usize) -> usize {
    let key_bytes: usize = parts.iter().map(|&p| key_part_payload_bytes(p)).sum();
    let multi_bytes = if parts.len() > 2 {
        parts.len().saturating_mul(std::mem::size_of::<ScalarKey>())
    } else {
        0
    };
    let rep_bytes = rep_values.iter().fold(
        rep_values
            .len()
            .saturating_mul(std::mem::size_of::<Value>()),
        |sum, v| sum.saturating_add(value_payload_bytes(v)),
    );
    let acc_bytes = num_aggs.saturating_mul(std::mem::size_of::<Accumulator>());
    std::mem::size_of::<FlatGroup>()
        .saturating_add(key_bytes)
        .saturating_add(multi_bytes)
        .saturating_add(rep_bytes)
        .saturating_add(acc_bytes)
}

/// Flat contiguous radix partition buffer holding spilled/scattered groups without a hash index.
#[derive(Debug, Default)]
struct SpillPartition {
    num_keys: usize,
    num_aggs: usize,
    groups: Vec<FlatGroup>,
    arena_bytes: Vec<u8>,
    multi_parts: Vec<ScalarKey>,
    rep_values: Vec<Value>,
    accs: Vec<Accumulator>,
    charged: usize,
}

impl SpillPartition {
    fn new(num_keys: usize, num_aggs: usize) -> Self {
        Self {
            num_keys,
            num_aggs,
            groups: Vec::new(),
            arena_bytes: Vec::new(),
            multi_parts: Vec::new(),
            rep_values: Vec::new(),
            accs: Vec::new(),
            charged: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    fn refund(self, budget: &MemoryBudget) {
        let total = self.charged.saturating_add(ordered_input_bytes(&self.accs));
        budget.release(total);
    }

    /// Appends one pre-charged group moved out of a `FlatGroupTable` or another `SpillPartition`.
    fn push_moved(
        &mut self,
        hash: u64,
        first_row: usize,
        key_refs: &[KeyPartRef<'_>],
        rep_vals: &mut [Value],
        accs: &mut [Accumulator],
        transferred_bytes: usize,
    ) -> Result<(), MorselError> {
        let prev_bytes = self.arena_bytes.len();
        let prev_multi = self.multi_parts.len();
        let prev_reps = self.rep_values.len();
        let prev_accs = self.accs.len();

        let key = push_flat_key(key_refs, &mut self.arena_bytes, &mut self.multi_parts)?;
        if let Err(err) = self
            .rep_values
            .try_reserve(rep_vals.len())
            .and_then(|()| self.accs.try_reserve(accs.len()))
            .and_then(|()| self.groups.try_reserve(1))
        {
            self.arena_bytes.truncate(prev_bytes);
            self.multi_parts.truncate(prev_multi);
            return Err(err.into());
        }
        for slot in rep_vals.iter_mut() {
            self.rep_values.push(std::mem::replace(slot, Value::Null));
        }
        for slot in accs.iter_mut() {
            self.accs
                .push(std::mem::replace(slot, Accumulator::Count(0)));
        }
        self.groups.push(FlatGroup {
            hash,
            first_row,
            key,
        });
        let _ = (prev_reps, prev_accs);
        self.charged = self.charged.saturating_add(transferred_bytes);
        Ok(())
    }
}

/// Flat open-addressing group hash table backed by contiguous key, representative-value, and
/// accumulator arenas (zero per-group heap `Vec` allocations).
#[derive(Debug, Default)]
struct FlatGroupTable {
    num_keys: usize,
    num_aggs: usize,
    slots: Vec<HashSlot>,
    groups: Vec<FlatGroup>,
    arena_bytes: Vec<u8>,
    multi_parts: Vec<ScalarKey>,
    rep_values: Vec<Value>,
    accs: Vec<Accumulator>,
    charged: usize,
}

impl FlatGroupTable {
    fn new(num_keys: usize, num_aggs: usize) -> Self {
        Self {
            num_keys,
            num_aggs,
            slots: Vec::new(),
            groups: Vec::new(),
            arena_bytes: Vec::new(),
            multi_parts: Vec::new(),
            rep_values: Vec::new(),
            accs: Vec::new(),
            charged: 0,
        }
    }

    fn len(&self) -> usize {
        self.groups.len()
    }

    fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    fn slot_index(hash: u64, mask: usize) -> usize {
        let low =
            usize::try_from(hash & u64::try_from(usize::MAX).unwrap_or(u64::MAX)).unwrap_or(0);
        low & mask
    }

    fn refund(self, budget: &MemoryBudget) {
        let total = self.charged.saturating_add(ordered_input_bytes(&self.accs));
        budget.release(total);
    }

    fn find(&self, hash: u64, key_refs: &[KeyPartRef<'_>]) -> Result<Option<usize>, MorselError> {
        if self.slots.is_empty() {
            return Ok(None);
        }
        let mask = self.slots.len().checked_sub(1).ok_or(MorselError::Corrupt(
            "flat group table slots unexpectedly empty",
        ))?;
        let mut idx = Self::slot_index(hash, mask);
        loop {
            let slot = *self
                .slots
                .get(idx)
                .ok_or(MorselError::Corrupt("flat group slot out of bounds"))?;
            if slot.group == EMPTY_SLOT {
                return Ok(None);
            }
            if slot.hash == hash {
                let g = usize::try_from(slot.group).map_err(|_| MorselError::Overflow {
                    what: "flat group index",
                })?;
                let group = self
                    .groups
                    .get(g)
                    .ok_or(MorselError::Corrupt("flat group entry missing"))?;
                if flat_key_equals(group.key, &self.arena_bytes, &self.multi_parts, key_refs) {
                    return Ok(Some(g));
                }
            }
            idx = idx.wrapping_add(1) & mask;
        }
    }

    fn ensure_slot_capacity(&mut self, budget: &MemoryBudget) -> Result<(), MorselError> {
        let next_groups = self.groups.len().saturating_add(1);
        let need_grow = self.slots.is_empty()
            || next_groups.saturating_mul(10) > self.slots.len().saturating_mul(7);
        if !need_grow {
            return Ok(());
        }
        let old_len = self.slots.len();
        let new_len = if old_len == 0 {
            INITIAL_HASH_SLOTS.max(4)
        } else {
            old_len.checked_mul(2).ok_or(MorselError::Overflow {
                what: "flat group table slots",
            })?
        };
        let delta_bytes = new_len
            .saturating_sub(old_len)
            .saturating_mul(std::mem::size_of::<HashSlot>());
        budget.charge(delta_bytes)?;
        let mut new_slots = Vec::new();
        if let Err(err) = new_slots.try_reserve_exact(new_len) {
            budget.release(delta_bytes);
            return Err(err.into());
        }
        new_slots.resize(
            new_len,
            HashSlot {
                hash: 0,
                group: EMPTY_SLOT,
            },
        );
        let mask = new_len.checked_sub(1).ok_or(MorselError::Overflow {
            what: "flat group slot mask",
        })?;
        for slot in &self.slots {
            if slot.group == EMPTY_SLOT {
                continue;
            }
            let mut idx = Self::slot_index(slot.hash, mask);
            loop {
                let dst = new_slots
                    .get_mut(idx)
                    .ok_or(MorselError::Corrupt("rehash slot out of bounds"))?;
                if dst.group == EMPTY_SLOT {
                    *dst = *slot;
                    break;
                }
                idx = idx.wrapping_add(1) & mask;
            }
        }
        self.slots = new_slots;
        self.charged = self.charged.saturating_add(delta_bytes);
        Ok(())
    }

    fn insert_slot_unchecked(&mut self, hash: u64, g: u32) -> Result<(), MorselError> {
        let mask = self.slots.len().checked_sub(1).ok_or(MorselError::Corrupt(
            "flat group table slots empty on insert",
        ))?;
        let mut idx = Self::slot_index(hash, mask);
        loop {
            let slot = self
                .slots
                .get_mut(idx)
                .ok_or(MorselError::Corrupt("flat group slot out of bounds"))?;
            if slot.group == EMPTY_SLOT {
                *slot = HashSlot { hash, group: g };
                return Ok(());
            }
            idx = idx.wrapping_add(1) & mask;
        }
    }

    fn accs_mut(&mut self, group_idx: usize) -> Result<&mut [Accumulator], MorselError> {
        let start = group_idx
            .checked_mul(self.num_aggs)
            .ok_or(MorselError::Overflow {
                what: "accumulator slice start",
            })?;
        let end = start
            .checked_add(self.num_aggs)
            .ok_or(MorselError::Overflow {
                what: "accumulator slice end",
            })?;
        self.accs
            .get_mut(start..end)
            .ok_or(MorselError::Corrupt("accumulator slice out of bounds"))
    }

    fn rep_slice_mut(&mut self, group_idx: usize) -> Result<&mut [Value], MorselError> {
        let start = group_idx
            .checked_mul(self.num_keys)
            .ok_or(MorselError::Overflow {
                what: "representative value slice start",
            })?;
        let end = start
            .checked_add(self.num_keys)
            .ok_or(MorselError::Overflow {
                what: "representative value slice end",
            })?;
        self.rep_values
            .get_mut(start..end)
            .ok_or(MorselError::Corrupt("representative slice out of bounds"))
    }

    /// Inserts a brand-new group for `(hash, key_refs)` from a scanned row, charging its exact
    /// bytes to `budget` before allocating.
    fn insert_new_from_row(
        &mut self,
        hash: u64,
        key_refs: &[KeyPartRef<'_>],
        row: &[Value],
        shape: &ScanAggregate<'_>,
        position: usize,
        budget: &MemoryBudget,
    ) -> Result<usize, MorselError> {
        let group_by = shape.group_by;
        let aggregates = shape.aggregates;
        let sums = shape.sums;
        if self.groups.is_empty() && self.num_keys == 0 && self.num_aggs == 0 {
            self.num_keys = group_by.len();
            self.num_aggs = aggregates.len();
        }
        let g = self.groups.len();
        let g_u32 = u32::try_from(g).map_err(|_| MorselError::Overflow {
            what: "group count",
        })?;
        if g_u32 == EMPTY_SLOT {
            return Err(MorselError::Overflow {
                what: "group count",
            });
        }
        // Compute exact charge before reserving or cloning.
        let key_bytes: usize = key_refs.iter().map(|&p| key_part_payload_bytes(p)).sum();
        let multi_bytes = if key_refs.len() > 2 {
            key_refs
                .len()
                .saturating_mul(std::mem::size_of::<ScalarKey>())
        } else {
            0
        };
        let mut rep_payload = 0usize;
        for &at in group_by {
            rep_payload = rep_payload.saturating_add(value_payload_bytes(column(row, at)?));
        }
        let rep_bytes = group_by
            .len()
            .saturating_mul(std::mem::size_of::<Value>())
            .saturating_add(rep_payload);
        let acc_bytes = aggregates
            .len()
            .saturating_mul(std::mem::size_of::<Accumulator>());
        let entry_bytes = std::mem::size_of::<FlatGroup>()
            .saturating_add(key_bytes)
            .saturating_add(multi_bytes)
            .saturating_add(rep_bytes)
            .saturating_add(acc_bytes);

        self.ensure_slot_capacity(budget)?;
        budget.charge(entry_bytes)?;

        let prev_bytes = self.arena_bytes.len();
        let prev_multi = self.multi_parts.len();
        let prev_reps = self.rep_values.len();
        let prev_accs = self.accs.len();
        let insert_res = (|| -> Result<(), MorselError> {
            let flat_key = push_flat_key(key_refs, &mut self.arena_bytes, &mut self.multi_parts)?;
            self.rep_values.try_reserve(group_by.len())?;
            for &at in group_by {
                self.rep_values.push(
                    column(row, at)?
                        .try_clone()
                        .map_err(|_| MorselError::Alloc)?,
                );
            }
            self.accs.try_reserve(aggregates.len())?;
            for agg in aggregates {
                self.accs.push(Accumulator::new(*agg, sums));
            }
            self.groups.try_reserve(1)?;
            self.groups.push(FlatGroup {
                hash,
                first_row: position,
                key: flat_key,
            });
            self.insert_slot_unchecked(hash, g_u32)?;
            Ok(())
        })();
        if let Err(err) = insert_res {
            self.arena_bytes.truncate(prev_bytes);
            self.multi_parts.truncate(prev_multi);
            self.rep_values.truncate(prev_reps);
            self.accs.truncate(prev_accs);
            self.groups.truncate(g);
            budget.release(entry_bytes);
            return Err(err);
        }
        self.charged = self.charged.saturating_add(entry_bytes);
        Ok(g)
    }

    /// Merges a pre-charged moved group into `self`. Returns `true` if `transferred_bytes` was
    /// absorbed into `self.charged`, or `false` if the group merged into an existing entry (so the
    /// caller should immediately release `transferred_bytes` back to `budget`).
    fn fold_moved_group(
        &mut self,
        (hash, first_row): (u64, usize),
        key_refs: &[KeyPartRef<'_>],
        rep_vals: &mut [Value],
        accs: &mut [Accumulator],
        transferred_bytes: usize,
        budget: &MemoryBudget,
    ) -> Result<bool, MorselError> {
        if let Some(existing) = self.find(hash, key_refs)? {
            let group = self
                .groups
                .get_mut(existing)
                .ok_or(MorselError::Corrupt("existing flat group missing"))?;
            if first_row < group.first_row {
                group.first_row = first_row;
                let dst_reps = self.rep_slice_mut(existing)?;
                for (dst, src) in dst_reps.iter_mut().zip(rep_vals.iter_mut()) {
                    *dst = std::mem::replace(src, Value::Null);
                }
            }
            let dst_accs = self.accs_mut(existing)?;
            for (dst, src) in dst_accs.iter_mut().zip(accs.iter_mut()) {
                let moved = std::mem::replace(src, Accumulator::Count(0));
                dst.merge(moved)?;
            }
            return Ok(false);
        }
        let g = self.groups.len();
        let g_u32 = u32::try_from(g).map_err(|_| MorselError::Overflow {
            what: "group count",
        })?;
        if g_u32 == EMPTY_SLOT {
            return Err(MorselError::Overflow {
                what: "group count",
            });
        }
        self.ensure_slot_capacity(budget)?;
        let prev_bytes = self.arena_bytes.len();
        let prev_multi = self.multi_parts.len();
        let prev_reps = self.rep_values.len();
        let prev_accs = self.accs.len();
        let insert_res = (|| -> Result<(), MorselError> {
            let flat_key = push_flat_key(key_refs, &mut self.arena_bytes, &mut self.multi_parts)?;
            self.rep_values.try_reserve(rep_vals.len())?;
            self.accs.try_reserve(accs.len())?;
            self.groups.try_reserve(1)?;
            for slot in rep_vals.iter_mut() {
                self.rep_values.push(std::mem::replace(slot, Value::Null));
            }
            for slot in accs.iter_mut() {
                self.accs
                    .push(std::mem::replace(slot, Accumulator::Count(0)));
            }
            self.groups.push(FlatGroup {
                hash,
                first_row,
                key: flat_key,
            });
            self.insert_slot_unchecked(hash, g_u32)?;
            Ok(())
        })();
        if let Err(err) = insert_res {
            self.arena_bytes.truncate(prev_bytes);
            self.multi_parts.truncate(prev_multi);
            self.rep_values.truncate(prev_reps);
            self.accs.truncate(prev_accs);
            self.groups.truncate(g);
            return Err(err);
        }
        self.charged = self.charged.saturating_add(transferred_bytes);
        Ok(true)
    }

    /// Scatters all entries out of `self` into `buckets` (`buckets.len() == 1 << radix_bits`),
    /// transferring their charged bytes to the destination `SpillPartition`s. When `keep_slots` is
    /// true, clears `self` in place so its already-charged slot array is reused for L2 pre-agg.
    fn scatter_into(
        &mut self,
        buckets: &mut [SpillPartition],
        radix_bits: u32,
        keep_slots: bool,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let slots_bytes = self
            .slots
            .len()
            .saturating_mul(std::mem::size_of::<HashSlot>());
        let mut remaining_payload_charge = self.charged.saturating_sub(slots_bytes);
        {
            let mut key_refs: smallvec::SmallVec<[KeyPartRef<'_>; 4]> = smallvec::SmallVec::new();
            for g_idx in 0..self.groups.len() {
                let group = *self
                    .groups
                    .get(g_idx)
                    .ok_or(MorselError::Corrupt("flat group missing during scatter"))?;
                extract_key_refs(
                    group.key,
                    &self.arena_bytes,
                    &self.multi_parts,
                    &mut key_refs,
                )?;
                let rep_start = g_idx
                    .checked_mul(self.num_keys)
                    .ok_or(MorselError::Overflow {
                        what: "scatter rep start",
                    })?;
                let rep_end =
                    rep_start
                        .checked_add(self.num_keys)
                        .ok_or(MorselError::Overflow {
                            what: "scatter rep end",
                        })?;
                let acc_start = g_idx
                    .checked_mul(self.num_aggs)
                    .ok_or(MorselError::Overflow {
                        what: "scatter acc start",
                    })?;
                let acc_end =
                    acc_start
                        .checked_add(self.num_aggs)
                        .ok_or(MorselError::Overflow {
                            what: "scatter acc end",
                        })?;
                let rep_slice = self
                    .rep_values
                    .get_mut(rep_start..rep_end)
                    .ok_or(MorselError::Corrupt("scatter rep slice out of bounds"))?;
                let acc_slice = self
                    .accs
                    .get_mut(acc_start..acc_end)
                    .ok_or(MorselError::Corrupt("scatter acc slice out of bounds"))?;
                let bytes = entry_payload_bytes(&key_refs, rep_slice, self.num_aggs)
                    .min(remaining_payload_charge);
                let part = radix_partition_of(group.hash, radix_bits);
                let dst = buckets.get_mut(part).ok_or(MorselError::Overflow {
                    what: "radix partition index",
                })?;
                dst.push_moved(
                    group.hash,
                    group.first_row,
                    &key_refs,
                    rep_slice,
                    acc_slice,
                    bytes,
                )?;
                remaining_payload_charge = remaining_payload_charge.saturating_sub(bytes);
                self.charged = self.charged.saturating_sub(bytes);
            }
        }
        self.groups.clear();
        self.arena_bytes.clear();
        self.multi_parts.clear();
        self.rep_values.clear();
        self.accs.clear();
        if remaining_payload_charge > 0 {
            budget.release(remaining_payload_charge);
        }
        if keep_slots {
            self.slots.fill(HashSlot {
                hash: 0,
                group: EMPTY_SLOT,
            });
            self.charged = slots_bytes;
        } else {
            self.slots.clear();
            self.slots.shrink_to_fit();
            budget.release(slots_bytes);
            self.charged = 0;
        }
        Ok(())
    }

    fn drain_finish(self, out: &mut Vec<Vec<Value>>) -> Result<(), MorselError> {
        out.try_reserve(self.groups.len())?;
        let mut reps = self.rep_values.into_iter();
        let mut accs = self.accs.into_iter();
        for _ in 0..self.groups.len() {
            let mut row = Vec::new();
            row.try_reserve_exact(self.num_keys.saturating_add(self.num_aggs))?;
            for _ in 0..self.num_keys {
                let value = reps
                    .next()
                    .ok_or(MorselError::Corrupt("missing group key value"))?;
                row.push(value);
            }
            for _ in 0..self.num_aggs {
                let acc = accs
                    .next()
                    .ok_or(MorselError::Corrupt("missing group accumulator"))?;
                row.push(acc.finish()?);
            }
            out.push(row);
        }
        Ok(())
    }
}

/// Folds a single `SpillPartition` into `into`, immediately refunding duplicate group charges and
/// remaining spill bytes back to `budget`.
fn fold_spill_into(
    into: &mut FlatGroupTable,
    mut spill: SpillPartition,
    budget: &MemoryBudget,
) -> Result<(), MorselError> {
    let mut remaining_charge = spill.charged;
    let mut key_refs: smallvec::SmallVec<[KeyPartRef<'_>; 4]> = smallvec::SmallVec::new();
    for g_idx in 0..spill.groups.len() {
        let group = *spill
            .groups
            .get(g_idx)
            .ok_or(MorselError::Corrupt("spill group missing"))?;
        let res = (|| -> Result<(), MorselError> {
            extract_key_refs(
                group.key,
                &spill.arena_bytes,
                &spill.multi_parts,
                &mut key_refs,
            )?;
            let rep_start = g_idx
                .checked_mul(spill.num_keys)
                .ok_or(MorselError::Overflow {
                    what: "spill rep start",
                })?;
            let rep_end = rep_start
                .checked_add(spill.num_keys)
                .ok_or(MorselError::Overflow {
                    what: "spill rep end",
                })?;
            let acc_start = g_idx
                .checked_mul(spill.num_aggs)
                .ok_or(MorselError::Overflow {
                    what: "spill acc start",
                })?;
            let acc_end = acc_start
                .checked_add(spill.num_aggs)
                .ok_or(MorselError::Overflow {
                    what: "spill acc end",
                })?;
            let rep_slice = spill
                .rep_values
                .get_mut(rep_start..rep_end)
                .ok_or(MorselError::Corrupt("spill rep slice out of bounds"))?;
            let acc_slice = spill
                .accs
                .get_mut(acc_start..acc_end)
                .ok_or(MorselError::Corrupt("spill acc slice out of bounds"))?;
            let bytes =
                entry_payload_bytes(&key_refs, rep_slice, spill.num_aggs).min(remaining_charge);
            remaining_charge = remaining_charge.saturating_sub(bytes);
            let absorbed = into.fold_moved_group(
                (group.hash, group.first_row),
                &key_refs,
                rep_slice,
                acc_slice,
                bytes,
                budget,
            )?;
            if !absorbed {
                budget.release(bytes);
            }
            Ok(())
        })();
        if let Err(err) = res {
            // Release remaining spill bytes plus any unmoved `Accumulator::Ordered` inputs.
            let unmoved_ordered = ordered_input_bytes(&spill.accs);
            budget.release(remaining_charge.saturating_add(unmoved_ordered));
            return Err(err);
        }
    }
    if remaining_charge > 0 {
        budget.release(remaining_charge);
    }
    Ok(())
}

fn ensure_spilled_buckets(
    spilled: &mut Vec<SpillPartition>,
    p_count: usize,
    num_keys: usize,
    num_aggs: usize,
) -> Result<(), MorselError> {
    if spilled.len() == p_count {
        return Ok(());
    }
    spilled.clear();
    spilled.try_reserve_exact(p_count)?;
    spilled.resize_with(p_count, || SpillPartition::new(num_keys, num_aggs));
    Ok(())
}

/// A scan with a filter, grouped or not, and its aggregates: 2-phase radix-partitioned parallel
/// hash aggregation (Leis et al., SIGMOD 2014).
pub struct ScanAggregate<'a> {
    pub rows: &'a [Vec<Value>],
    pub filter: &'a [Predicate],
    pub group_by: &'a [usize],
    pub aggregates: &'a [Aggregate],
    /// How AVG and TOTAL take REALs (lane G8; SUM keeps them exact under every setting).
    pub sums: RealSums,
}

/// The partial state of a [`ScanAggregate`]: an L2-sized flat arena group table, optional
/// thread-local radix overflow partitions during Phase 1, and disjoint combined radix partitions
/// after Phase 2.
#[derive(Debug, Default)]
pub struct AggregatePartial {
    table: FlatGroupTable,
    spilled: Vec<SpillPartition>,
    combined: Vec<FlatGroupTable>,
    l2_cap_bytes: usize,
    radix_partitions: usize,
    l2_spills: u64,
}

impl AggregatePartial {
    /// Refunds all bytes held by this partial back to `budget`.
    pub(crate) fn refund(self, budget: &MemoryBudget) {
        self.table.refund(budget);
        for spill in self.spilled {
            spill.refund(budget);
        }
        for table in self.combined {
            table.refund(budget);
        }
    }

    fn has_any_groups(&self) -> bool {
        !self.table.is_empty()
            || self.spilled.iter().any(|s| !s.is_empty())
            || self.combined.iter().any(|t| !t.is_empty())
    }
}

impl ScanAggregate<'_> {
    /// Creates a Phase 1 worker partial configured with hardware-derived L2 pre-aggregation
    /// capacity and radix partition count `next_power_of_two(workers * 2)`.
    pub(crate) fn empty_for_workers(
        &self,
        workers: usize,
        budget: &MemoryBudget,
    ) -> AggregatePartial {
        let num_keys = self.group_by.len();
        let num_aggs = self.aggregates.len();
        let radix_partitions = if workers > 1 && num_keys > 0 {
            radix_partition_count(workers)
        } else {
            1
        };
        let per_worker_budget = budget
            .limit()
            .checked_div(workers.max(1))
            .unwrap_or_else(|| budget.limit());
        let l2_cap_bytes = worker_l2_agg_bytes()
            .min(per_worker_budget)
            .max(self.group_bytes().saturating_mul(2));
        AggregatePartial {
            table: FlatGroupTable::new(num_keys, num_aggs),
            spilled: Vec::new(),
            combined: Vec::new(),
            l2_cap_bytes,
            radix_partitions,
            l2_spills: 0,
        }
    }

    /// Configures an already-started pilot partial for parallel Phase 1 execution.
    pub(crate) fn configure_partial(
        &self,
        partial: &mut AggregatePartial,
        workers: usize,
        budget: &MemoryBudget,
    ) {
        if partial.l2_cap_bytes == 0 && workers > 1 && !self.group_by.is_empty() {
            let cfg = self.empty_for_workers(workers, budget);
            partial.l2_cap_bytes = cfg.l2_cap_bytes;
            partial.radix_partitions = cfg.radix_partitions;
        }
    }

    /// Returns sorted unique column indices referenced by `filter`, `group_by`, and `aggregates`
    /// so scanners decode only needed columns and skip unreferenced payloads.
    pub(crate) fn needed_columns(&self, width: usize) -> Vec<usize> {
        let mut cols: Vec<usize> = Vec::new();
        for pred in self.filter {
            let col = match pred {
                Predicate::Compare { column, .. }
                | Predicate::IsNull { column }
                | Predicate::NotNull { column }
                | Predicate::Truthy { column }
                | Predicate::Parameter { column, .. } => *column,
            };
            if col < width {
                cols.push(col);
            }
        }
        for &col in self.group_by {
            if col < width {
                cols.push(col);
            }
        }
        for agg in self.aggregates {
            match agg {
                Aggregate::CountStar => {}
                Aggregate::Count(c)
                | Aggregate::CountDistinct(c)
                | Aggregate::Sum(c)
                | Aggregate::Avg(c)
                | Aggregate::Total(c)
                | Aggregate::Min(c)
                | Aggregate::Max(c) => {
                    if *c < width {
                        cols.push(*c);
                    }
                }
                Aggregate::SumCase(case) => {
                    match case.when {
                        When::Truthy(c) | When::Compare { column: c, .. } if c < width => {
                            cols.push(c);
                        }
                        _ => {}
                    }
                    if let Arm::Column(c) = case.then {
                        if c < width {
                            cols.push(c);
                        }
                    }
                    if let Arm::Column(c) = case.otherwise {
                        if c < width {
                            cols.push(c);
                        }
                    }
                }
            }
        }
        cols.sort_unstable();
        cols.dedup();
        cols
    }

    /// Merges one pre-aggregated group (`key_vals` + `accs`) into `partial`, combining matching
    /// group keys identically to [`ScanAggregate::merge`].
    pub(crate) fn merge_group_accs(
        &self,
        key_vals: &[Value],
        first_row: usize,
        accs: Vec<Accumulator>,
        partial: &mut AggregatePartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let mut key_refs: smallvec::SmallVec<[KeyPartRef<'_>; 4]> = smallvec::SmallVec::new();
        for val in key_vals {
            key_refs.push(key_part_ref(val));
        }
        let hash = hash_key_refs(&key_refs);
        let group_idx = match partial.table.find(hash, &key_refs)? {
            Some(idx) => {
                if let Some(group) = partial.table.groups.get_mut(idx) {
                    if first_row < group.first_row {
                        group.first_row = first_row;
                        let dst_reps = partial.table.rep_slice_mut(idx)?;
                        for (dst, src) in dst_reps.iter_mut().zip(key_vals.iter()) {
                            *dst = src.try_clone().map_err(|_| MorselError::Alloc)?;
                        }
                    }
                }
                idx
            }
            None => {
                // Create a synthetic row containing `key_vals` aligned to `self.group_by` slots.
                // Callers pass `key_vals` in `self.group_by` order (i.e., `group_by == 0..key_vals.len()`).
                partial
                    .table
                    .insert_new_from_row(hash, &key_refs, key_vals, self, first_row, budget)?
            }
        };
        let dst_accs = partial.table.accs_mut(group_idx)?;
        for (dst, src) in dst_accs.iter_mut().zip(accs) {
            dst.merge(src)?;
        }
        Ok(())
    }

    /// Finalizes all groups into output rows without sorting (`O(groups)`), used when callers
    /// either need no order or apply their own `group_order`.
    pub fn finish_unordered(
        &self,
        partial: AggregatePartial,
    ) -> Result<Vec<Vec<Value>>, MorselError> {
        let AggregatePartial {
            table,
            spilled,
            combined,
            ..
        } = partial;
        let mut out = Vec::new();
        let has_groups = !table.is_empty()
            || combined.iter().any(|t| !t.is_empty())
            || spilled.iter().any(|s| !s.is_empty());
        if !has_groups && self.group_by.is_empty() {
            let mut row = Vec::new();
            row.try_reserve_exact(self.aggregates.len())?;
            for agg in self.aggregates {
                row.push(Accumulator::new(*agg, self.sums).finish()?);
            }
            out.try_reserve_exact(1)?;
            out.push(row);
            return Ok(out);
        }
        let total_groups = table
            .len()
            .saturating_add(
                combined
                    .iter()
                    .map(FlatGroupTable::len)
                    .fold(0usize, usize::saturating_add),
            )
            .saturating_add(
                spilled
                    .iter()
                    .map(|s| s.groups.len())
                    .fold(0usize, usize::saturating_add),
            );
        out.try_reserve_exact(total_groups)?;
        if !table.is_empty() {
            table.drain_finish(&mut out)?;
        }
        for part in combined {
            if !part.is_empty() {
                part.drain_finish(&mut out)?;
            }
        }
        if spilled.iter().any(|s| !s.is_empty()) {
            // Only reachable if a caller called `finish_unordered` directly on an uncombined
            // Phase 1 partial; merge any spilled entries into a single table before draining.
            let budget = MemoryBudget::new(usize::MAX);
            let mut merged = FlatGroupTable::new(self.group_by.len(), self.aggregates.len());
            for spill in spilled {
                if !spill.is_empty() {
                    fold_spill_into(&mut merged, spill, &budget)?;
                }
            }
            if !merged.is_empty() {
                merged.drain_finish(&mut out)?;
            }
        }
        Ok(out)
    }

    /// The answer: one row per group, `group_by`'s values then the aggregates, in key order; with
    /// no `group_by`, one row even over no input.
    pub fn finish(&self, partial: AggregatePartial) -> Result<Vec<Vec<Value>>, MorselError> {
        let mut out = self.finish_unordered(partial)?;
        let num_keys = self.group_by.len();
        if num_keys > 0 && out.len() > 1 {
            out.sort_by(|a, b| {
                let ka = a.get(..num_keys).unwrap_or_default();
                let kb = b.get(..num_keys).unwrap_or_default();
                ka.cmp(kb)
            });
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
        let mut key_refs: smallvec::SmallVec<[KeyPartRef<'_>; 4]> = smallvec::SmallVec::new();
        for &at in self.group_by {
            key_refs.push(key_part_ref(column(row, at)?));
        }
        let hash = hash_key_refs(&key_refs);
        let group_idx = match partial.table.find(hash, &key_refs)? {
            Some(idx) => {
                if let Some(group) = partial.table.groups.get_mut(idx) {
                    if position < group.first_row {
                        group.first_row = position;
                        let dst_reps = partial.table.rep_slice_mut(idx)?;
                        for (dst, &at) in dst_reps.iter_mut().zip(self.group_by.iter()) {
                            *dst = column(row, at)?
                                .try_clone()
                                .map_err(|_| MorselError::Alloc)?;
                        }
                    }
                }
                idx
            }
            None => {
                // Phase 1 L2 spill: when this worker's thread-local table reaches its L2 cache cap
                // on a parallel grouped query, flush it into `P` thread-local radix partitions and
                // reuse its L2 slot buffer.
                if !self.group_by.is_empty()
                    && partial.radix_partitions > 1
                    && partial.l2_cap_bytes > 0
                    && !partial.table.is_empty()
                    && partial.table.charged >= partial.l2_cap_bytes
                {
                    let p_count = partial.radix_partitions;
                    let radix_bits = p_count.trailing_zeros();
                    ensure_spilled_buckets(
                        &mut partial.spilled,
                        p_count,
                        self.group_by.len(),
                        self.aggregates.len(),
                    )?;
                    partial
                        .table
                        .scatter_into(&mut partial.spilled, radix_bits, true, budget)?;
                    partial.l2_spills = partial.l2_spills.saturating_add(1);
                }
                partial
                    .table
                    .insert_new_from_row(hash, &key_refs, row, self, position, budget)?
            }
        };
        let accs = partial.table.accs_mut(group_idx)?;
        for (accumulator, aggregate) in accs.iter_mut().zip(self.aggregates) {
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
        let empty_keys: [KeyPartRef<'_>; 0] = [];
        let hash = hash_key_refs(&empty_keys);
        let group_idx = match partial.table.find(hash, &empty_keys)? {
            Some(idx) => {
                if let Some(group) = partial.table.groups.get_mut(idx) {
                    if first_position < group.first_row {
                        group.first_row = first_position;
                    }
                }
                idx
            }
            None => partial.table.insert_new_from_row(
                hash,
                &empty_keys,
                &[],
                self,
                first_position,
                budget,
            )?,
        };
        let cell_to_value = |cell: Cell| -> Option<Value> {
            match cell {
                Cell::Null => None,
                Cell::Int(i) => Some(Value::from_i64(i)),
                Cell::Real(f) => Some(Value::from_f64(f)),
            }
        };
        let accs = partial.table.accs_mut(group_idx)?;
        for (accumulator, aggregate) in accs.iter_mut().zip(self.aggregates) {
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
                    Sum::Int(_) | Sum::Numeric(_) => {
                        let total = match agg.sum {
                            Sum::Int(i) => i128::from(i),
                            Sum::Numeric(n) => n,
                            _ => 0,
                        };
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
            let ctx = JitRunCtx {
                lowered: &lowered,
                shape: self,
                executor,
                dialect,
            };
            let mut driver = JitMorselDriver::new(&lowered)?;
            for (pos, row) in self.rows.iter().enumerate() {
                driver.push_row(&ctx, row, pos, &mut partial, budget)?;
            }
            driver.flush(&ctx, &mut partial, budget)?;
        } else {
            for (pos, row) in self.rows.iter().enumerate() {
                self.fold(row, pos, &mut partial, budget)?;
            }
        }
        self.finish(partial)
    }

    fn group_bytes(&self) -> usize {
        let rep = std::mem::size_of::<Value>().saturating_mul(self.group_by.len());
        let multi = if self.group_by.len() > 2 {
            std::mem::size_of::<ScalarKey>().saturating_mul(self.group_by.len())
        } else {
            0
        };
        let accumulators = std::mem::size_of::<Accumulator>().saturating_mul(self.aggregates.len());
        std::mem::size_of::<FlatGroup>()
            .saturating_add(std::mem::size_of::<HashSlot>().saturating_mul(2))
            .saturating_add(rep)
            .saturating_add(multi)
            .saturating_add(accumulators)
    }

    /// Phase 2 parallel radix-partitioned combine across `workers` threads. Every partition
    /// `p in 0..P` holds strictly disjoint keys and is combined by one worker without locks,
    /// leaving disjoint `FlatGroupTable`s in `AggregatePartial::combined` with zero serial merge.
    pub(crate) fn combine_partials(
        &self,
        partials: Vec<AggregatePartial>,
        workers: usize,
        budget: &MemoryBudget,
    ) -> Result<AggregatePartial, MorselError> {
        let total_spills: u64 = partials.iter().map(|p| p.l2_spills).sum();
        if total_spills > 0 {
            RADIX_L2_SPILLS.fetch_add(total_spills, Ordering::Relaxed);
        }
        let non_empty: Vec<AggregatePartial> = partials
            .into_iter()
            .filter_map(|p| {
                if p.has_any_groups() {
                    Some(p)
                } else {
                    p.refund(budget);
                    None
                }
            })
            .collect();
        if non_empty.is_empty() {
            return Ok(self.empty());
        }
        let num_keys = self.group_by.len();
        let num_aggs = self.aggregates.len();
        let total_partial_bytes: usize = non_empty
            .iter()
            .map(|p| p.table.charged)
            .fold(0usize, usize::saturating_add);
        // Fast path: ungrouped, single worker, or all partials combined fit inside one core's
        // L2 pre-agg budget (`worker_l2_agg_bytes()` from `MachineProfile`) with zero L2 spills,
        // avoiding radix allocation and barrier overhead on low-cardinality group tables.
        if num_keys == 0
            || workers <= 1
            || (total_spills == 0 && total_partial_bytes <= worker_l2_agg_bytes())
        {
            let mut iter = non_empty.into_iter();
            let Some(mut acc) = iter.next() else {
                return Ok(self.empty());
            };
            // If this single partial had L2 spills, fold them cleanly into its table.
            if !acc.spilled.is_empty() {
                let spilled = std::mem::take(&mut acc.spilled);
                for spill in spilled {
                    if !spill.is_empty() {
                        if let Err(err) = fold_spill_into(&mut acc.table, spill, budget) {
                            acc.refund(budget);
                            for rest in iter {
                                rest.refund(budget);
                            }
                            return Err(err);
                        }
                    } else {
                        spill.refund(budget);
                    }
                }
            }
            for other in iter {
                if let Err(err) = self.merge(&mut acc, other, budget) {
                    acc.refund(budget);
                    return Err(err);
                }
            }
            return Ok(acc);
        }

        // Phase 2 parallel radix combine across `P = next_power_of_two(workers * 2)` disjoint
        // partitions (`no-shared-writes`: each partition is owned and combined by one worker).
        let p_count = radix_partition_count(workers);
        let radix_bits = p_count.trailing_zeros();

        // Step 2a: scatter each worker's remaining L2 table (and any mismatched spills) into `P`
        // radix partitions in parallel across `workers` threads (preferring persistent pool).
        struct ScatterJob {
            partial_slots: Vec<crate::sync::Mutex<Option<AggregatePartial>>>,
            next_scatter: AtomicUsize,
            stop_scatter: AtomicBool,
            p_count: usize,
            radix_bits: u32,
            num_keys: usize,
            num_aggs: usize,
            budget: MemoryBudget,
            helper_out: crate::sync::Mutex<Vec<Result<Vec<Vec<SpillPartition>>, MorselError>>>,
        }
        impl ScatterJob {
            fn run_one(&self) -> Result<Vec<Vec<SpillPartition>>, MorselError> {
                let budget = &self.budget;
                let p_count = self.p_count;
                let radix_bits = self.radix_bits;
                let num_keys = self.num_keys;
                let num_aggs = self.num_aggs;
                let mut local_out: Vec<Vec<SpillPartition>> = Vec::new();
                loop {
                    if self.stop_scatter.load(Ordering::Relaxed) {
                        break;
                    }
                    let idx = self.next_scatter.fetch_add(1, Ordering::Relaxed);
                    let Some(slot) = self.partial_slots.get(idx) else {
                        break;
                    };
                    let Some(mut partial) = slot.lock().take() else {
                        continue;
                    };
                    let mut buckets = if partial.spilled.len() == p_count {
                        std::mem::take(&mut partial.spilled)
                    } else {
                        let old_spilled = std::mem::take(&mut partial.spilled);
                        let mut fresh = Vec::new();
                        if let Err(err) = fresh.try_reserve_exact(p_count) {
                            partial.refund(budget);
                            for s in old_spilled {
                                s.refund(budget);
                            }
                            for vecs in local_out {
                                for s in vecs {
                                    s.refund(budget);
                                }
                            }
                            self.stop_scatter.store(true, Ordering::Relaxed);
                            return Err(err.into());
                        }
                        fresh.resize_with(p_count, || SpillPartition::new(num_keys, num_aggs));
                        for mut old in old_spilled {
                            if old.is_empty() {
                                old.refund(budget);
                                continue;
                            }
                            let mut rem_charge = old.charged;
                            let mut key_refs: smallvec::SmallVec<[KeyPartRef<'_>; 4]> =
                                smallvec::SmallVec::new();
                            for g_idx in 0..old.groups.len() {
                                let group = match old.groups.get(g_idx).copied() {
                                    Some(g) => g,
                                    None => break,
                                };
                                let step = (|| -> Result<(), MorselError> {
                                    extract_key_refs(
                                        group.key,
                                        &old.arena_bytes,
                                        &old.multi_parts,
                                        &mut key_refs,
                                    )?;
                                    let r0 = g_idx.saturating_mul(old.num_keys);
                                    let r1 = r0.saturating_add(old.num_keys);
                                    let a0 = g_idx.saturating_mul(old.num_aggs);
                                    let a1 = a0.saturating_add(old.num_aggs);
                                    let reps = old
                                        .rep_values
                                        .get_mut(r0..r1)
                                        .ok_or(MorselError::Corrupt("rescat reps out of bounds"))?;
                                    let accs = old
                                        .accs
                                        .get_mut(a0..a1)
                                        .ok_or(MorselError::Corrupt("rescat accs out of bounds"))?;
                                    let bytes = entry_payload_bytes(&key_refs, reps, old.num_aggs)
                                        .min(rem_charge);
                                    rem_charge = rem_charge.saturating_sub(bytes);
                                    let p = radix_partition_of(group.hash, radix_bits);
                                    let dst = fresh.get_mut(p).ok_or(MorselError::Overflow {
                                        what: "radix partition",
                                    })?;
                                    dst.push_moved(
                                        group.hash,
                                        group.first_row,
                                        &key_refs,
                                        reps,
                                        accs,
                                        bytes,
                                    )
                                })();
                                if let Err(err) = step {
                                    budget.release(
                                        rem_charge.saturating_add(ordered_input_bytes(&old.accs)),
                                    );
                                    partial.refund(budget);
                                    for s in fresh {
                                        s.refund(budget);
                                    }
                                    for vecs in local_out {
                                        for s in vecs {
                                            s.refund(budget);
                                        }
                                    }
                                    self.stop_scatter.store(true, Ordering::Relaxed);
                                    return Err(err);
                                }
                            }
                            if rem_charge > 0 {
                                budget.release(rem_charge);
                            }
                        }
                        fresh
                    };
                    if !partial.table.is_empty() {
                        if let Err(err) =
                            partial
                                .table
                                .scatter_into(&mut buckets, radix_bits, false, budget)
                        {
                            partial.refund(budget);
                            for s in buckets {
                                s.refund(budget);
                            }
                            for vecs in local_out {
                                for s in vecs {
                                    s.refund(budget);
                                }
                            }
                            self.stop_scatter.store(true, Ordering::Relaxed);
                            return Err(err);
                        }
                    } else {
                        partial.table.refund(budget);
                    }
                    for mut combined_table in partial.combined {
                        if !combined_table.is_empty() {
                            if let Err(err) =
                                combined_table.scatter_into(&mut buckets, radix_bits, false, budget)
                            {
                                combined_table.refund(budget);
                                for s in buckets {
                                    s.refund(budget);
                                }
                                for vecs in local_out {
                                    for s in vecs {
                                        s.refund(budget);
                                    }
                                }
                                self.stop_scatter.store(true, Ordering::Relaxed);
                                return Err(err);
                            }
                        } else {
                            combined_table.refund(budget);
                        }
                    }
                    if let Err(err) = local_out.try_reserve(1) {
                        for s in buckets {
                            s.refund(budget);
                        }
                        for vecs in local_out {
                            for s in vecs {
                                s.refund(budget);
                            }
                        }
                        self.stop_scatter.store(true, Ordering::Relaxed);
                        return Err(err.into());
                    }
                    local_out.push(buckets);
                }
                Ok(local_out)
            }
        }
        impl PoolTask for ScatterJob {
            fn run_worker(&self, _helper_slot: usize) {
                let res = self.run_one();
                self.helper_out.lock().push(res);
            }
        }

        let mut partial_slots: Vec<crate::sync::Mutex<Option<AggregatePartial>>> = Vec::new();
        if let Err(err) = partial_slots.try_reserve_exact(non_empty.len()) {
            for p in non_empty {
                p.refund(budget);
            }
            return Err(err.into());
        }
        partial_slots.extend(
            non_empty
                .into_iter()
                .map(|p| crate::sync::Mutex::new(Some(p))),
        );
        let scatter_threads = workers.min(partial_slots.len()).max(1);
        let scatter_job = std::sync::Arc::new(ScatterJob {
            partial_slots,
            next_scatter: AtomicUsize::new(0),
            stop_scatter: AtomicBool::new(false),
            p_count,
            radix_bits,
            num_keys,
            num_aggs,
            budget: budget.clone(),
            helper_out: crate::sync::Mutex::new(Vec::new()),
        });

        let pool_scatter = if let Some(pool) = morsel_worker_pool() {
            pool.try_dispatch_wave(std::sync::Arc::clone(&scatter_job), scatter_threads, || {
                scatter_job.run_one()
            })?
        } else {
            None
        };
        let scatter_res: Result<Vec<Vec<SpillPartition>>, MorselError> = match pool_scatter {
            Some((mine, _)) => {
                let mut all_buckets = Vec::new();
                let mut first_err = None;
                for res in
                    std::iter::once(mine).chain(std::mem::take(&mut *scatter_job.helper_out.lock()))
                {
                    match res {
                        Ok(v) => all_buckets.extend(v),
                        Err(e) => {
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                        }
                    }
                }
                if let Some(err) = first_err {
                    for vecs in all_buckets {
                        for s in vecs {
                            s.refund(budget);
                        }
                    }
                    Err(err)
                } else {
                    Ok(all_buckets)
                }
            }
            None => {
                let job_ref = &scatter_job;
                std::thread::scope(|scope| -> Result<Vec<Vec<SpillPartition>>, MorselError> {
                    let mut handles = Vec::new();
                    handles.try_reserve_exact(scatter_threads.saturating_sub(1))?;
                    for _ in 1..scatter_threads {
                        if let Ok(h) =
                            std::thread::Builder::new().spawn_scoped(scope, || job_ref.run_one())
                        {
                            handles.push(h);
                        }
                    }
                    let mine = job_ref.run_one();
                    let mut all_buckets = Vec::new();
                    let mut first_err = None;
                    match mine {
                        Ok(v) => all_buckets.extend(v),
                        Err(e) => first_err = Some(e),
                    }
                    for (idx, h) in handles.into_iter().enumerate() {
                        match h.join() {
                            Ok(Ok(v)) => all_buckets.extend(v),
                            Ok(Err(e)) => {
                                if first_err.is_none() {
                                    first_err = Some(e);
                                }
                            }
                            Err(_) => {
                                if first_err.is_none() {
                                    first_err = Some(MorselError::WorkerLost {
                                        worker: idx.saturating_add(1),
                                    });
                                }
                            }
                        }
                    }
                    if let Some(err) = first_err {
                        for vecs in all_buckets {
                            for s in vecs {
                                s.refund(budget);
                            }
                        }
                        return Err(err);
                    }
                    Ok(all_buckets)
                })
            }
        };
        let all_buckets = match scatter_res {
            Ok(v) => v,
            Err(err) => {
                for slot in &scatter_job.partial_slots {
                    if let Some(p) = slot.lock().take() {
                        p.refund(budget);
                    }
                }
                return Err(err);
            }
        };

        // Transpose worker buckets into `P` disjoint partition queues (move-only, zero element copy).
        let mut by_part: Vec<Vec<SpillPartition>> = Vec::new();
        if let Err(err) = by_part.try_reserve_exact(p_count) {
            for vecs in all_buckets {
                for s in vecs {
                    s.refund(budget);
                }
            }
            return Err(err.into());
        }
        by_part.resize_with(p_count, Vec::new);
        for worker_buckets in all_buckets {
            for (dst, spill) in by_part.iter_mut().zip(worker_buckets) {
                if !spill.is_empty() {
                    if let Err(err) = dst.try_reserve(1) {
                        spill.refund(budget);
                        for list in by_part {
                            for s in list {
                                s.refund(budget);
                            }
                        }
                        return Err(err.into());
                    }
                    dst.push(spill);
                } else {
                    spill.refund(budget);
                }
            }
        }
        let mut part_slots: Vec<crate::sync::Mutex<Vec<SpillPartition>>> = Vec::new();
        if let Err(err) = part_slots.try_reserve_exact(p_count) {
            for list in by_part {
                for s in list {
                    s.refund(budget);
                }
            }
            return Err(err.into());
        }
        part_slots.extend(by_part.into_iter().map(crate::sync::Mutex::new));

        // Step 2b: All workers combine disjoint radix partitions in parallel (preferring persistent pool).
        type CombineWorkerOut = Result<(Vec<FlatGroupTable>, usize, bool), MorselError>;
        struct CombineJob {
            part_slots: Vec<crate::sync::Mutex<Vec<SpillPartition>>>,
            next_part: AtomicUsize,
            stop_combine: AtomicBool,
            num_keys: usize,
            num_aggs: usize,
            budget: MemoryBudget,
            helper_out: crate::sync::Mutex<Vec<CombineWorkerOut>>,
        }
        impl CombineJob {
            fn run_one(&self) -> CombineWorkerOut {
                let budget = &self.budget;
                let mut out_tables: Vec<FlatGroupTable> = Vec::new();
                let mut parts_done = 0usize;
                loop {
                    if self.stop_combine.load(Ordering::Relaxed) {
                        break;
                    }
                    let p = self.next_part.fetch_add(1, Ordering::Relaxed);
                    let Some(slot) = self.part_slots.get(p) else {
                        break;
                    };
                    let spills = std::mem::take(&mut *slot.lock());
                    if spills.is_empty() {
                        continue;
                    }
                    let mut table = FlatGroupTable::new(self.num_keys, self.num_aggs);
                    let mut iter = spills.into_iter();
                    for spill in &mut iter {
                        if let Err(err) = fold_spill_into(&mut table, spill, budget) {
                            table.refund(budget);
                            for rest in iter {
                                rest.refund(budget);
                            }
                            for t in out_tables {
                                t.refund(budget);
                            }
                            self.stop_combine.store(true, Ordering::Relaxed);
                            return Err(err);
                        }
                    }
                    if !table.is_empty() {
                        if let Err(err) = out_tables.try_reserve(1) {
                            table.refund(budget);
                            for t in out_tables {
                                t.refund(budget);
                            }
                            self.stop_combine.store(true, Ordering::Relaxed);
                            return Err(err.into());
                        }
                        out_tables.push(table);
                        parts_done = parts_done.saturating_add(1);
                    } else {
                        table.refund(budget);
                    }
                }
                let did_work = parts_done > 0;
                Ok((out_tables, parts_done, did_work))
            }
        }
        impl PoolTask for CombineJob {
            fn run_worker(&self, _helper_slot: usize) {
                let res = self.run_one();
                self.helper_out.lock().push(res);
            }
        }

        let combine_job = std::sync::Arc::new(CombineJob {
            part_slots,
            next_part: AtomicUsize::new(0),
            stop_combine: AtomicBool::new(false),
            num_keys,
            num_aggs,
            budget: budget.clone(),
            helper_out: crate::sync::Mutex::new(Vec::new()),
        });

        let pool_combine = if let Some(pool) = morsel_worker_pool() {
            pool.try_dispatch_wave(std::sync::Arc::clone(&combine_job), workers, || {
                combine_job.run_one()
            })?
        } else {
            None
        };
        let combine_res: Result<(Vec<FlatGroupTable>, usize, usize), MorselError> =
            match pool_combine {
                Some((mine, _)) => {
                    let mut all_tables = Vec::new();
                    let mut total_parts = 0usize;
                    let mut active_workers = 0usize;
                    let mut first_err = None;
                    for res in std::iter::once(mine)
                        .chain(std::mem::take(&mut *combine_job.helper_out.lock()))
                    {
                        match res {
                            Ok((tables, parts, active)) => {
                                all_tables.extend(tables);
                                total_parts = total_parts.saturating_add(parts);
                                active_workers = active_workers.saturating_add(usize::from(active));
                            }
                            Err(e) => {
                                if first_err.is_none() {
                                    first_err = Some(e);
                                }
                            }
                        }
                    }
                    if let Some(err) = first_err {
                        for t in all_tables {
                            t.refund(budget);
                        }
                        Err(err)
                    } else {
                        Ok((all_tables, total_parts, active_workers))
                    }
                }
                None => {
                    let job_ref = &combine_job;
                    std::thread::scope(
                        |scope| -> Result<(Vec<FlatGroupTable>, usize, usize), MorselError> {
                            let mut handles = Vec::new();
                            handles.try_reserve_exact(workers.saturating_sub(1))?;
                            for _ in 1..workers {
                                if let Ok(h) = std::thread::Builder::new()
                                    .spawn_scoped(scope, || job_ref.run_one())
                                {
                                    handles.push(h);
                                }
                            }
                            let mine = job_ref.run_one();
                            let mut all_tables = Vec::new();
                            let mut total_parts = 0usize;
                            let mut active_workers = 0usize;
                            let mut first_err = None;
                            match mine {
                                Ok((tables, parts, active)) => {
                                    all_tables.extend(tables);
                                    total_parts = total_parts.saturating_add(parts);
                                    active_workers =
                                        active_workers.saturating_add(usize::from(active));
                                }
                                Err(e) => first_err = Some(e),
                            }
                            for (idx, h) in handles.into_iter().enumerate() {
                                match h.join() {
                                    Ok(Ok((tables, parts, active))) => {
                                        all_tables.extend(tables);
                                        total_parts = total_parts.saturating_add(parts);
                                        active_workers =
                                            active_workers.saturating_add(usize::from(active));
                                    }
                                    Ok(Err(e)) => {
                                        if first_err.is_none() {
                                            first_err = Some(e);
                                        }
                                    }
                                    Err(_) => {
                                        if first_err.is_none() {
                                            first_err = Some(MorselError::WorkerLost {
                                                worker: idx.saturating_add(1),
                                            });
                                        }
                                    }
                                }
                            }
                            if let Some(err) = first_err {
                                for t in all_tables {
                                    t.refund(budget);
                                }
                                return Err(err);
                            }
                            Ok((all_tables, total_parts, active_workers))
                        },
                    )
                }
            };

        // Refund any untouched partitions on error.
        let (combined_tables, total_parts, active_workers) = match combine_res {
            Ok(ok) => ok,
            Err(err) => {
                for slot in &combine_job.part_slots {
                    for spill in std::mem::take(&mut *slot.lock()) {
                        spill.refund(budget);
                    }
                }
                return Err(err);
            }
        };

        let active_u64 = u64::try_from(active_workers).unwrap_or(u64::MAX);
        let parts_u64 = u64::try_from(total_parts).unwrap_or(u64::MAX);
        if active_workers >= 2 {
            RADIX_PARALLEL_COMBINES.fetch_add(1, Ordering::Relaxed);
        }
        if active_u64 > 0 {
            RADIX_WORKER_PARTICIPATIONS.fetch_add(active_u64, Ordering::Relaxed);
            RADIX_PARTITIONS_COMBINED.fetch_add(parts_u64, Ordering::Relaxed);
            RADIX_MAX_WORKERS_SEEN.fetch_max(active_u64, Ordering::Relaxed);
        }

        Ok(AggregatePartial {
            table: FlatGroupTable::new(num_keys, num_aggs),
            spilled: Vec::new(),
            combined: combined_tables,
            l2_cap_bytes: 0,
            radix_partitions: p_count,
            l2_spills: 0,
        })
    }
}

impl Pipeline for ScanAggregate<'_> {
    type Partial = AggregatePartial;

    fn rows(&self) -> usize {
        self.rows.len()
    }

    fn empty(&self) -> AggregatePartial {
        AggregatePartial {
            table: FlatGroupTable::new(self.group_by.len(), self.aggregates.len()),
            spilled: Vec::new(),
            combined: Vec::new(),
            l2_cap_bytes: 0,
            radix_partitions: 1,
            l2_spills: 0,
        }
    }

    fn empty_for(&self, workers: usize, budget: &MemoryBudget) -> AggregatePartial {
        self.empty_for_workers(workers, budget)
    }

    fn prepare_worker(
        &self,
        partial: &mut AggregatePartial,
        workers: usize,
        budget: &MemoryBudget,
    ) {
        self.configure_partial(partial, workers, budget);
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
        mut from: AggregatePartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        // Ensure `into.table` has valid dimensions and absorbs any prior `into.combined`/`spilled`.
        if into.table.num_keys == 0 && into.table.num_aggs == 0 {
            into.table.num_keys = self.group_by.len();
            into.table.num_aggs = self.aggregates.len();
        }
        let absorb_table =
            |dst: &mut FlatGroupTable, mut src: FlatGroupTable| -> Result<(), MorselError> {
                if src.is_empty() {
                    src.refund(budget);
                    return Ok(());
                }
                let mut single = [SpillPartition::new(src.num_keys, src.num_aggs)];
                if let Err(err) = src.scatter_into(&mut single, 0, false, budget) {
                    src.refund(budget);
                    for s in single {
                        s.refund(budget);
                    }
                    return Err(err);
                }
                for spill in single {
                    if !spill.is_empty() {
                        fold_spill_into(dst, spill, budget)?;
                    } else {
                        spill.refund(budget);
                    }
                }
                Ok(())
            };
        for prev in std::mem::take(&mut into.combined) {
            if let Err(err) = absorb_table(&mut into.table, prev) {
                from.refund(budget);
                return Err(err);
            }
        }
        for spill in std::mem::take(&mut into.spilled) {
            if !spill.is_empty() {
                if let Err(err) = fold_spill_into(&mut into.table, spill, budget) {
                    from.refund(budget);
                    return Err(err);
                }
            } else {
                spill.refund(budget);
            }
        }
        if let Err(err) = absorb_table(&mut into.table, std::mem::take(&mut from.table)) {
            from.refund(budget);
            return Err(err);
        }
        for spill in std::mem::take(&mut from.spilled) {
            if !spill.is_empty() {
                if let Err(err) = fold_spill_into(&mut into.table, spill, budget) {
                    from.refund(budget);
                    return Err(err);
                }
            } else {
                spill.refund(budget);
            }
        }
        for part in std::mem::take(&mut from.combined) {
            if let Err(err) = absorb_table(&mut into.table, part) {
                from.refund(budget);
                return Err(err);
            }
        }
        Ok(())
    }

    fn refund(&self, partial: AggregatePartial, budget: &MemoryBudget) {
        partial.refund(budget);
    }

    fn combine_all(
        &self,
        partials: Vec<AggregatePartial>,
        workers: usize,
        budget: &MemoryBudget,
    ) -> Result<AggregatePartial, MorselError> {
        self.combine_partials(partials, workers, budget)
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
            Predicate::NotNull { .. }
            | Predicate::IsNull { .. }
            | Predicate::Truthy { .. }
            | Predicate::Parameter { .. } => return None,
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
            Aggregate::Avg(_)
            | Aggregate::Total(_)
            | Aggregate::CountDistinct(_)
            | Aggregate::SumCase(_) => false,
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

/// Borrowed execution context passed to [`JitMorselDriver`] so the driver itself is `'static`.
pub(crate) struct JitRunCtx<'a> {
    pub(crate) lowered: &'a LoweredScanAggregate,
    pub(crate) shape: &'a ScanAggregate<'a>,
    pub(crate) executor: &'a super::copy_patch::Executor,
    pub(crate) dialect: super::copy_patch::Dialect,
}

/// Per-worker copy-and-patch batch driver shared by [`ScanAggregate::run_with_jit`] and
/// [`super::morsel_scan::JitTableAggregate`]. Holds no shared mutable state across workers.
pub(crate) struct JitMorselDriver {
    batch: super::copy_patch::Batch,
    batch_rows: usize,
    buffered: usize,
    first_position: usize,
    staged_positions: Vec<usize>,
    staged_values: Vec<Value>,
    staged_width: usize,
    interp_ns: u64,
    compiled_kernel: Option<super::copy_patch::CompiledKernel>,
    batches_run: usize,
}

impl JitMorselDriver {
    pub(crate) fn new(lowered: &LoweredScanAggregate) -> Result<Self, MorselError> {
        let batch_rows = super::copy_patch::Executor::l1_batch_rows(lowered.plan.slots());
        let batch = super::copy_patch::Batch::new(&lowered.plan, batch_rows)
            .map_err(|_| MorselError::Alloc)?;
        Ok(Self {
            batch,
            batch_rows,
            buffered: 0,
            first_position: usize::MAX,
            staged_positions: Vec::new(),
            staged_values: Vec::new(),
            staged_width: 0,
            interp_ns: 0,
            compiled_kernel: None,
            batches_run: 0,
        })
    }

    /// Pushes one row into the batch; flushes automatically when full or on a dynamic type
    /// mismatch (in which case the prefix is flushed first and this row folds via `shape.fold`).
    pub(crate) fn push_row(
        &mut self,
        ctx: &JitRunCtx<'_>,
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
            self.staged_width = row.len();
        }

        // Validate every input column's dynamic type before writing into the batch slot.
        let mut can_encode = true;
        for input in &ctx.lowered.inputs {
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

        if !can_encode || row.len() != self.staged_width {
            self.flush(ctx, partial, budget)?;
            return ctx.shape.fold(row, position, partial, budget);
        }

        let row_idx = self.buffered;
        for (slot, input) in ctx.lowered.inputs.iter().enumerate() {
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

        if matches!(ctx.lowered.mode, LoweredMorselMode::FilterOnly { .. }) {
            self.staged_positions.try_reserve(1)?;
            self.staged_positions.push(position);
            self.staged_values.try_reserve(row.len())?;
            for value in row {
                self.staged_values
                    .push(value.try_clone().map_err(|_| MorselError::Alloc)?);
            }
        }

        if position < self.first_position {
            self.first_position = position;
        }
        self.buffered = self.buffered.saturating_add(1);
        if self.buffered >= self.batch_rows {
            self.flush(ctx, partial, budget)?;
        }
        Ok(())
    }

    /// Executes any buffered rows through [`super::copy_patch::ScanSession`] and merges their
    /// results into `partial`.
    pub(crate) fn flush(
        &mut self,
        ctx: &JitRunCtx<'_>,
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
            ctx.executor,
            &ctx.lowered.plan,
            ctx.dialect,
            self.interp_ns,
            self.compiled_kernel,
            true,
        );
        session.set_batches_run(self.batches_run);

        match ctx.lowered.mode {
            LoweredMorselMode::FusedAgg => {
                let run_res = session.step_batch_agg(&mut self.batch);
                self.interp_ns = session.cumulative_interp_ns();
                self.compiled_kernel = session.compiled_kernel();
                self.batches_run = session.batches_run();
                match run_res {
                    Ok(()) => {
                        let finished = session.finish();
                        ctx.shape
                            .merge_jit_agg(&finished, first_pos, partial, budget)?;
                    }
                    Err(KernelError::IntegerOverflow) => {
                        let agg_where = ctx
                            .lowered
                            .plan
                            .agg()
                            .ok_or(MorselError::Corrupt("fused jit plan missing agg"))?;
                        let mut regs = Vec::new();
                        for row in 0..count {
                            let mut single_agg = AggState::default();
                            eval_tier0_row(
                                &ctx.lowered.plan,
                                &self.batch,
                                row,
                                ctx.dialect,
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
                            ctx.shape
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
                let width = self.staged_width;
                let mut res = Ok(());
                for (row_idx, (&pos, &pred)) in
                    self.staged_positions.iter().zip(preds.iter()).enumerate()
                {
                    if truthy(pred) {
                        let start = row_idx.saturating_mul(width);
                        let end = start.saturating_add(width);
                        let Some(row) = self.staged_values.get(start..end) else {
                            res = Err(MorselError::Corrupt("jit staged row out of bounds"));
                            break;
                        };
                        if let Err(err) = ctx.shape.fold_filtered(row, pos, partial, budget) {
                            res = Err(err);
                            break;
                        }
                    }
                }
                self.staged_positions.clear();
                self.staged_values.clear();
                res?;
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
        let fill = std::sync::Arc::new(Fill { lists });
        let (mut filled, stats) = execute_owned(fill, mode, costs, budget)?;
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
