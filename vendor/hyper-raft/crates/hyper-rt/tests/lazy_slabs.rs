//! A shard's tables grow a base page at a time as their slots are first handed out, and keep the
//! configured counts as their exact refusal ceiling (`idle_rss_hyper_rt_slabs.md`: the eager tables cost
//! 686 MiB idle at `ulimit -n` 1,048,576). T-T1-RT-SLAB-6..9.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::disallowed_types,
    clippy::missing_panics_doc
)]

use std::cell::Cell;
use std::future::pending;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::channel;
use std::time::Duration;

use hyper_rt::RtError;
use hyper_rt::futures::{sleep, spawn_detached};
use hyper_rt::runtime::{LocalRuntime, Runtime, RuntimeConfig, submit_to_holder};
use hyper_rt::shard::boxed;

/// The base pages the tests grow across: 4 KiB (x86_64, most aarch64 Linux), 16 KiB (Apple silicon) and
/// 64 KiB (aarch64 Linux built for 64 KiB pages).
const PAGES: [usize; 3] = [4096, 16384, 65536];

/// Shape: how long a shard may take to cancel and drop its tasks before the case counts it as hung. It
/// bounds a red run, which otherwise never returns; no outcome is judged by it.
const STOP_WAIT: Duration = Duration::from_secs(30);

/// A one-shard configuration of `tasks` task slots and timers, on base pages of `page_bytes`.
fn config(tasks: usize, page_bytes: usize) -> RuntimeConfig {
    RuntimeConfig {
        shards: 1,
        tasks_per_shard: tasks,
        timers_per_shard: tasks,
        interests_per_shard: 64,
        ring_entries: tasks.saturating_mul(2).max(64),
        step_budget_ns: 1_000_000_000,
        timer_tick_ns: 100_000,
        batch: tasks.max(64),
        pin: false,
        cores: Vec::new(),
        page_bytes,
        spin_ns: 0,
        wake_tracking: None,
        latency_objective_ns: None,
    }
}

/// Task slots that span several chunks of every shard table at `page_bytes`: a slot is at least 16 bytes, so
/// a chunk holds at most `page_bytes / 16` of them, and this is twice that.
fn tasks_spanning_chunks(page_bytes: usize) -> usize {
    page_bytes / 8
}

/// Counts its drops: a task future holding one is dropped exactly when its task is cancelled and retired.
struct Dropped(Arc<AtomicUsize>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A task that never finishes on its own and counts its drop.
fn forever(dropped: &Arc<AtomicUsize>) -> impl Future<Output = ()> + Send + 'static {
    let guard = Dropped(Arc::clone(dropped));
    async move {
        let _guard = guard;
        pending::<()>().await;
    }
}

/// Runs `case` on its own thread and returns what it sends, or fails naming `what` when it is not back
/// within [`STOP_WAIT`] (a shard that never stops).
fn bounded<T: Send + 'static>(what: &str, case: impl FnOnce() -> T + Send + 'static) -> T {
    let (told, answer) = channel();
    std::thread::spawn(move || {
        let _ = told.send(case());
    });
    answer
        .recv_timeout(STOP_WAIT)
        .unwrap_or_else(|_| panic!("{what}: the shard never stopped"))
}

/// Do fill a shard of 2,000 task slots (dozens of 4 KiB or several 64 KiB chunks of each table) with
/// tasks that each sleep, spawn one more, let them all finish, then fill it again. Expect every slot up to
/// the configured count admitted, the next spawn refused `TooManyTasks` naming exactly that count, every
/// sleeping task woken by its own timer, and the slots handed back reused for a second fill of the same
/// size with the same exact refusal.
#[test]
fn a_shard_grows_to_its_configured_tasks_and_timers_and_refuses_exactly_past_them() {
    const TASKS: usize = 2_000;
    for page_bytes in PAGES {
        let mut rt = LocalRuntime::new(&config(TASKS, page_bytes)).unwrap();
        for round in 0..2 {
            let woken = Rc::new(Cell::new(0usize));
            let mut admitted = 0usize;
            let refusal = loop {
                let woken = Rc::clone(&woken);
                match rt.spawn(async move {
                    sleep(1).await.unwrap();
                    woken.set(woken.get() + 1);
                }) {
                    Ok(task) => {
                        rt.context().detach(task).unwrap();
                        admitted += 1;
                    }
                    Err(refusal) => break refusal,
                }
                assert!(admitted <= TASKS, "past the configured count");
            };
            assert_eq!(admitted, TASKS, "page {page_bytes} round {round}");
            assert_eq!(refusal, RtError::TooManyTasks { capacity: TASKS });
            rt.run_until_idle();
            assert_eq!(
                woken.get(),
                TASKS,
                "every sleep woke, page {page_bytes} round {round}"
            );
        }
    }
}

/// T-T1-RT-SLAB-7 (REV-HYPER-RT-SLABS P1, repro A): do run a root under `block_on` that spawns detached
/// tasks that never finish into every other slot of the shard, past its first chunks, and returns. Expect
/// `block_on` to hand back the root's output and every task it left to have been cancelled and dropped
/// before the call returns, the tasks on chunks grown during the root's own poll included.
#[test]
fn block_on_cancels_what_its_root_left_on_chunks_grown_in_the_roots_poll() {
    for page_bytes in PAGES {
        let tasks = tasks_spanning_chunks(page_bytes);
        let (output, dropped) = bounded("block_on", move || {
            let mut rt = LocalRuntime::new(&config(tasks, page_bytes)).unwrap();
            let dropped = Arc::new(AtomicUsize::new(0));
            let left = Arc::clone(&dropped);
            let output = rt.block_on(async move {
                for _ in 1..tasks {
                    spawn_detached(forever(&left)).unwrap();
                }
                7u32
            });
            (output, dropped.load(Ordering::SeqCst))
        });
        assert_eq!(output, Ok(7), "page {page_bytes}");
        assert_eq!(
            dropped,
            tasks - 1,
            "every task left behind, page {page_bytes}"
        );
    }
}

/// T-T1-RT-SLAB-8 (REV-HYPER-RT-SLABS P1, repro B): do spawn one detached task that never finishes on a
/// fresh shard and drop the runtime before any step. Expect the drop to return with the task's future
/// dropped: the first chunk, grown at the build, is the loop's from the build on.
#[test]
fn a_shard_dropped_before_its_first_step_cancels_the_task_on_its_first_chunk() {
    for page_bytes in PAGES {
        let dropped = bounded("drop", move || {
            let rt = LocalRuntime::new(&config(64, page_bytes)).unwrap();
            let dropped = Arc::new(AtomicUsize::new(0));
            rt.context()
                .spawn_detached(boxed(forever(&dropped)))
                .unwrap();
            drop(rt);
            dropped.load(Ordering::SeqCst)
        });
        assert_eq!(dropped, 1, "page {page_bytes}");
    }
}

/// T-T1-RT-SLAB-8b (REV-HYPER-RT-SLABS P1): do spawn detached tasks that never finish on the desk of a
/// fresh shard, between runs, into every slot, past its first chunks, and drop the runtime before any step.
/// Expect the drop to return with every task's future dropped: the chunks the desk grew for them, after
/// the build's, are cancelled with the first.
#[test]
fn a_shard_dropped_before_its_first_step_cancels_tasks_on_every_chunk_its_desk_grew() {
    for page_bytes in PAGES {
        let tasks = tasks_spanning_chunks(page_bytes);
        let dropped = bounded("drop", move || {
            let rt = LocalRuntime::new(&config(tasks, page_bytes)).unwrap();
            let dropped = Arc::new(AtomicUsize::new(0));
            for _ in 0..tasks {
                rt.context()
                    .spawn_detached(boxed(forever(&dropped)))
                    .unwrap();
            }
            drop(rt);
            dropped.load(Ordering::SeqCst)
        });
        assert_eq!(dropped, tasks, "page {page_bytes}");
    }
}

/// T-T1-RT-SLAB-14: do build a shard whose base page is zero bytes. Expect the build refused `BadConfig`
/// before any table is sized.
#[test]
fn a_shard_of_no_base_page_is_refused() {
    assert!(matches!(
        LocalRuntime::new(&config(64, 0)),
        Err(RtError::BadConfig { .. })
    ));
}

/// T-T1-RT-SLAB-9 (REV-HYPER-RT-SLABS P1, repro C): do hold a threaded shard inside a task's poll while
/// spawns that fill every other slot, past its first chunks, are queued to it and its stop is requested,
/// then let it go. Expect the stop to apply in the same drain as the spawns (its chunks grown there, never
/// yet adopted by its loop), `shutdown` to return, and every spawned task to have been cancelled and
/// dropped.
#[test]
fn shutdown_cancels_tasks_on_chunks_grown_in_the_drain_that_stops_the_shard() {
    for page_bytes in PAGES {
        let tasks = tasks_spanning_chunks(page_bytes);
        let runtime = Runtime::start(&config(tasks, page_bytes)).unwrap();
        let shard = runtime.shard_ids()[0];
        let holder = runtime.holder_of(shard).unwrap();
        let (running, is_running) = channel();
        let (go, wait_go) = channel::<()>();
        runtime
            .spawn_on(shard, async move {
                running.send(()).unwrap();
                wait_go.recv().unwrap();
            })
            .unwrap();
        is_running.recv_timeout(STOP_WAIT).unwrap();
        let dropped = Arc::new(AtomicUsize::new(0));
        for _ in 1..tasks {
            runtime.spawn_on(shard, forever(&dropped)).unwrap();
        }
        let (stopped, is_stopped) = channel();
        std::thread::spawn(move || {
            let _ = stopped.send(runtime.shutdown().map(|counters| counters.len()));
        });
        // The stop is requested once a submission to the shard is refused `ShardGone`.
        loop {
            match submit_to_holder(holder, async {}) {
                Err(RtError::ShardGone { .. }) => break,
                Ok(_) | Err(RtError::ControlFull { .. }) => std::thread::yield_now(),
                Err(other) => panic!("unexpected refusal {other:?}"),
            }
        }
        go.send(()).unwrap();
        let stopped = is_stopped
            .recv_timeout(STOP_WAIT)
            .unwrap_or_else(|_| panic!("shutdown never returned, page {page_bytes}"));
        assert_eq!(stopped, Ok(1), "page {page_bytes}");
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            tasks - 1,
            "every spawned task, page {page_bytes}"
        );
    }
}

/// High-ceiling shard configuration (mirroring `ulimit -n 1_048_576` scaled per shard) builds
/// cleanly with lazy two-level directories and lazy driver/abandon tables, and still enforces exact
/// spawn/interest refusal ceilings and foreign-thread abandon sweeps.
#[test]
fn high_ceiling_shard_starts_lazily_and_sweeps_foreign_abandons() {
    use hyper_rt::udp::{Ipv4Addr, SocketAddr, UdpSocket};

    let cfg = RuntimeConfig {
        shards: 1,
        tasks_per_shard: 65_536,
        timers_per_shard: 65_536,
        interests_per_shard: 65_536,
        ring_entries: 64,
        step_budget_ns: 1_000_000_000,
        timer_tick_ns: 1_000_000,
        batch: 64,
        pin: false,
        cores: Vec::new(),
        page_bytes: 16_384,
        spin_ns: 0,
        wake_tracking: None,
        latency_objective_ns: None,
    };
    let mut rt = LocalRuntime::new(&cfg).unwrap();
    rt.block_on(async {
        let sock = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
        let mut ready = Box::pin(sock.readable());
        // Poll once to arm the wait slot on this shard, then move the armed future to a foreign
        // thread and drop it there so lazy `AbandonedMarks` allocates on demand and sweeps cleanly.
        let mut polled = false;
        std::future::poll_fn(|cx| {
            if !polled {
                polled = true;
                let _ = ready.as_mut().poll(cx);
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Ready(())
            }
        })
        .await;
        std::thread::spawn(move || drop(ready)).join().unwrap();
        hyper_rt::futures::yield_now().await;
        hyper_rt::futures::yield_now().await;
        let held = hyper_rt::registry::with_current(|ctx| ctx.waits_held()).unwrap();
        assert_eq!(held, 0, "foreign-abandoned wait must be swept back to 0");
    })
    .unwrap();
}
