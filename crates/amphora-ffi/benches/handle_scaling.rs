//! Statement prepare, step and finalize across threads (PT2 adaptation §6.3, H7): `shared` puts
//! every thread's statements in one `HandleTable`, whose free-list lock each prepare and finalize
//! takes; `per-connection` gives each thread its own connection, whose statements live in its own
//! `LocalHandleTable`. Each thread runs the same cycles, so a path that scales holds its
//! per-thread rate as threads are added. Thread counts are powers of two up to the machine's
//! parallelism, and the parallelism itself; each point is the best of `RUNS` runs.
//!
//! `cargo bench -p amphora-ffi --bench handle_scaling [cycles-per-thread]`

use std::error::Error;
use std::io::Write;
use std::num::{NonZeroU32, NonZeroUsize};
use std::time::{Duration, Instant};

use amphora_ffi::FfiError;
use amphora_ffi::handles::{Db, HandleBudget, HandleTable, LocalHandleTable, Stmt};

/// Runs per point; the best is kept (CLAUDE.md §7).
const RUNS: usize = 5;
/// Statements a thread holds open at once: the cycle prepares one and finalizes the oldest.
const WINDOW: usize = 4;

struct Connection {
    statements: LocalHandleTable<Stmt, u64>,
}

/// One thread's cycles against the shared statement table.
fn shared_cycles(table: &HandleTable<Stmt, u64>, cycles: u64) -> Result<u64, FfiError> {
    let mut open = std::collections::VecDeque::with_capacity(WINDOW);
    let mut sum = 0u64;
    for cycle in 0..cycles {
        if open.len() == WINDOW
            && let Some(oldest) = open.pop_front()
        {
            sum = sum.wrapping_add(table.close(oldest)?);
        }
        let handle = table.insert(cycle, cycle)?;
        sum = sum.wrapping_add(table.with(handle, cycle, |value| *value)?);
        open.push_back(handle);
    }
    for handle in open {
        sum = sum.wrapping_add(table.close(handle)?);
    }
    Ok(sum)
}

/// One thread's cycles on its own connection's statement table.
fn connection_cycles(
    connections: &HandleTable<Db, Connection>,
    cycles: u64,
) -> Result<u64, Box<dyn Error + Send + Sync>> {
    let conn = connections.insert(
        Connection {
            statements: LocalHandleTable::new(HandleBudget {
                max_handles: NonZeroU32::try_from(u32::try_from(WINDOW)?)?,
                idle_lease_ns: None,
            }),
        },
        0,
    )?;
    let mut open = std::collections::VecDeque::with_capacity(WINDOW);
    let mut sum = 0u64;
    for cycle in 0..cycles {
        sum = connections.with(conn, cycle, |c| -> Result<u64, FfiError> {
            let mut sum = sum;
            if open.len() == WINDOW
                && let Some(oldest) = open.pop_front()
            {
                sum = sum.wrapping_add(c.statements.close(oldest)?);
            }
            let handle = c.statements.insert(cycle, cycle)?;
            sum = sum.wrapping_add(*c.statements.get_mut(handle, cycle)?);
            open.push_back(handle);
            Ok(sum)
        })??;
    }
    drop(connections.close(conn)?);
    Ok(sum)
}

fn run(
    threads: usize,
    cycles: u64,
    per_connection: bool,
) -> Result<Duration, Box<dyn Error + Send + Sync>> {
    let shared = HandleTable::<Stmt, u64>::new(HandleBudget {
        max_handles: NonZeroU32::try_from(u32::try_from(threads.saturating_mul(WINDOW))?)?,
        idle_lease_ns: None,
    });
    let connections = HandleTable::<Db, Connection>::new(HandleBudget {
        max_handles: NonZeroU32::try_from(u32::try_from(threads)?)?,
        idle_lease_ns: None,
    });
    let start = std::sync::Barrier::new(threads.saturating_add(1));
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                let (shared, connections, start) = (&shared, &connections, &start);
                scope.spawn(move || {
                    start.wait();
                    if per_connection {
                        connection_cycles(connections, cycles)
                    } else {
                        shared_cycles(shared, cycles).map_err(Into::into)
                    }
                })
            })
            .collect();
        start.wait();
        let began = Instant::now();
        for worker in workers {
            let sum = worker
                .join()
                .map_err(|_| FfiError::internal("a bench thread panicked"))??;
            std::hint::black_box(sum);
        }
        Ok(began.elapsed())
    })
}

fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let cycles = match std::env::args_os().nth(1) {
        Some(arg) => arg
            .to_str()
            .ok_or_else(|| FfiError::invalid("cycles", "it is not Unicode"))?
            .parse()?,
        None => 1_000_000u64,
    };
    let parallelism = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
    let mut counts: Vec<usize> = std::iter::successors(Some(1usize), |n| n.checked_mul(2))
        .take_while(|n| *n < parallelism)
        .collect();
    counts.push(parallelism);
    let mut out = std::io::stdout().lock();
    writeln!(
        out,
        "cycles/thread={cycles} runs={RUNS} window={WINDOW} parallelism={parallelism}"
    )?;
    writeln!(
        out,
        "{:<15} {:>7} {:>14} {:>16} {:>11}",
        "path", "threads", "cycles/s", "cycles/s/thread", "efficiency"
    )?;
    for per_connection in [false, true] {
        let name = if per_connection {
            "per-connection"
        } else {
            "shared"
        };
        let mut one_thread = None;
        for &threads in &counts {
            let mut best = Duration::MAX;
            for _ in 0..RUNS {
                best = best.min(run(threads, cycles, per_connection)?);
            }
            let total = cycles as f64 * threads as f64 / best.as_secs_f64();
            let per_thread = total / threads as f64;
            let base = *one_thread.get_or_insert(per_thread);
            writeln!(
                out,
                "{name:<15} {threads:>7} {total:>14.0} {per_thread:>16.0} {:>10.1}%",
                per_thread / base * 100.0
            )?;
        }
    }
    Ok(())
}
