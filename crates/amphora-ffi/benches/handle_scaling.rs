//! Statement prepare, step and finalize across threads (PT2 adaptation §6.3, H7), three paths:
//! `shared` puts every thread's statements in one `HandleTable`, whose free-list lock each prepare
//! and finalize takes (the known-contended control: a harness that can't see it collapse is
//! blind); `per-conn` gives each thread its own connection in one shared connection table, whose
//! statements live in the connection's own `LocalHandleTable`; `isolated` does the same with each
//! connection in a table of its own, the ceiling for `per-conn`, which shares nothing but the
//! connection table's allocation. Each thread runs the same cycles and times its own loop, so a
//! path that scales holds its per-thread rate as threads are added, and the time a thread waits to
//! be woken at the start (milliseconds on a loaded host, longer than a short run) is not counted
//! against any path. Thread counts are powers of two up to the machine's parallelism, and the
//! parallelism itself. At each count the paths take turns, run by run, so a change in the host's
//! load lands on all three alike; each point reports the median rate over every thread of every
//! run, and its spread.
//!
//! `cargo bench -p amphora-ffi --bench handle_scaling -- [cycles-per-thread [runs]]` (flags cargo
//! passes, such as `--bench`, are skipped).

use std::error::Error;
use std::io::Write;
use std::num::{NonZeroU32, NonZeroUsize};
use std::time::{Duration, Instant};

use amphora_ffi::FfiError;
use amphora_ffi::handles::{Db, HandleBudget, HandleTable, LocalHandleTable, Stmt};

type BenchResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

/// Statements a thread holds open at once: the cycle prepares one and finalizes the oldest.
const WINDOW: usize = 4;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Path {
    Shared,
    PerConnection,
    Isolated,
}

impl Path {
    const ALL: [Self; 3] = [Self::Shared, Self::PerConnection, Self::Isolated];

    fn name(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::PerConnection => "per-conn",
            Self::Isolated => "isolated",
        }
    }
}

struct Connection {
    statements: LocalHandleTable<Stmt, u64>,
}

/// The handles a thread holds open, oldest first, kept on its own stack: a heap buffer per
/// thread could share a cache line with another thread's and charge every path for it.
struct Window<H> {
    handles: [Option<H>; WINDOW],
    next: usize,
}

impl<H: Copy> Window<H> {
    fn new() -> Self {
        Self {
            handles: [None; WINDOW],
            next: 0,
        }
    }

    /// Takes the oldest out once the window is full, making room for the next.
    fn take_oldest(&mut self) -> Option<H> {
        self.handles.get_mut(self.next)?.take()
    }

    /// Holds `handle` where the oldest was.
    fn put(&mut self, handle: H) {
        if let Some(slot) = self.handles.get_mut(self.next) {
            *slot = Some(handle);
        }
        self.next = self.next.wrapping_add(1).checked_rem(WINDOW).unwrap_or(0);
    }

    fn drain(self) -> impl Iterator<Item = H> {
        self.handles.into_iter().flatten()
    }
}

fn budget(max: usize) -> BenchResult<HandleBudget> {
    Ok(HandleBudget {
        max_handles: NonZeroU32::try_from(u32::try_from(max)?)?,
        idle_lease_ns: None,
    })
}

/// One thread's cycles against the shared statement table, and how long they took.
fn shared_cycles(table: &HandleTable<Stmt, u64>, cycles: u64) -> Result<(u64, Duration), FfiError> {
    let began = Instant::now();
    let mut open = Window::new();
    let mut sum = 0u64;
    for cycle in 0..cycles {
        if let Some(oldest) = open.take_oldest() {
            sum = sum.wrapping_add(table.close(oldest)?);
        }
        let handle = table.insert(cycle, cycle)?;
        sum = sum.wrapping_add(table.with(handle, cycle, |value| *value)?);
        open.put(handle);
    }
    for handle in open.drain() {
        sum = sum.wrapping_add(table.close(handle)?);
    }
    Ok((sum, began.elapsed()))
}

/// One thread's cycles on its own connection's statement table, and how long they took.
fn connection_cycles(
    connections: &HandleTable<Db, Connection>,
    cycles: u64,
) -> BenchResult<(u64, Duration)> {
    let began = Instant::now();
    let conn = connections.insert(
        Connection {
            statements: LocalHandleTable::new(budget(WINDOW)?),
        },
        0,
    )?;
    let mut open = Window::new();
    let mut sum = 0u64;
    for cycle in 0..cycles {
        sum = connections.with(conn, cycle, |c| -> Result<u64, FfiError> {
            let mut sum = sum;
            if let Some(oldest) = open.take_oldest() {
                sum = sum.wrapping_add(c.statements.close(oldest)?);
            }
            let handle = c.statements.insert(cycle, cycle)?;
            sum = sum.wrapping_add(*c.statements.get_mut(handle, cycle)?);
            open.put(handle);
            Ok(sum)
        })??;
    }
    drop(connections.close(conn)?);
    Ok((sum, began.elapsed()))
}

/// Each thread's own time for its cycles.
fn run(threads: usize, cycles: u64, path: Path) -> BenchResult<Vec<Duration>> {
    let shared = HandleTable::<Stmt, u64>::new(budget(threads.saturating_mul(WINDOW))?);
    let connections = HandleTable::<Db, Connection>::new(budget(threads)?);
    let start = std::sync::Barrier::new(threads.saturating_add(1));
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                let (shared, connections, start) = (&shared, &connections, &start);
                scope.spawn(move || -> BenchResult<(u64, Duration)> {
                    let own = HandleTable::<Db, Connection>::new(budget(1)?);
                    start.wait();
                    match path {
                        Path::Shared => Ok(shared_cycles(shared, cycles)?),
                        Path::PerConnection => connection_cycles(connections, cycles),
                        Path::Isolated => connection_cycles(&own, cycles),
                    }
                })
            })
            .collect();
        start.wait();
        workers
            .into_iter()
            .map(|worker| {
                let (sum, elapsed) = worker
                    .join()
                    .map_err(|_| FfiError::internal("a bench thread panicked"))??;
                std::hint::black_box(sum);
                Ok(elapsed)
            })
            .collect()
    })
}

/// Cycles per second per thread.
fn rate(cycles: u64, elapsed: Duration) -> f64 {
    cycles as f64 / elapsed.as_secs_f64()
}

fn main() -> BenchResult<()> {
    let mut positional = std::env::args_os()
        .skip(1)
        .filter(|arg| arg.to_str().is_none_or(|text| !text.starts_with('-')));
    let mut number = |default: u64| -> BenchResult<u64> {
        match positional.next() {
            Some(arg) => Ok(arg
                .to_str()
                .ok_or_else(|| FfiError::invalid("argument", "it is not Unicode"))?
                .parse()?),
            None => Ok(default),
        }
    };
    let cycles = number(10_000_000)?;
    let runs = usize::try_from(number(7)?)?;
    let parallelism = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
    let mut counts: Vec<usize> = std::iter::successors(Some(1usize), |n| n.checked_mul(2))
        .take_while(|n| *n < parallelism)
        .collect();
    counts.push(parallelism);
    let mut out = std::io::stdout().lock();
    writeln!(
        out,
        "cycles/thread={cycles} runs={runs} window={WINDOW} parallelism={parallelism}; \
         rates are cycles/s/thread (median [min..max]); efficiency = median / its 1-thread median"
    )?;
    let mut one_thread = [None; Path::ALL.len()];
    for &threads in &counts {
        let mut samples: [Vec<f64>; Path::ALL.len()] = Default::default();
        for _ in 0..runs {
            for (path, rates) in Path::ALL.iter().zip(samples.iter_mut()) {
                rates.extend(
                    run(threads, cycles, *path)?
                        .into_iter()
                        .map(|elapsed| rate(cycles, elapsed)),
                );
            }
        }
        for ((path, rates), base) in Path::ALL
            .iter()
            .zip(samples.iter_mut())
            .zip(one_thread.iter_mut())
        {
            rates.sort_by(f64::total_cmp);
            let median = rates.get(rates.len() / 2).copied().unwrap_or(0.0);
            let min = rates.first().copied().unwrap_or(0.0);
            let max = rates.last().copied().unwrap_or(0.0);
            let base: f64 = *base.get_or_insert(median);
            writeln!(
                out,
                "{:<9} threads={threads:>2} {median:>12.0} [{min:>12.0}..{max:>12.0}] total={:>13.0} efficiency={:>6.1}%",
                path.name(),
                median * threads as f64,
                median / base * 100.0
            )?;
        }
    }
    Ok(())
}
