//! A shard's tables grow a base page at a time as their slots are first handed out, and keep the
//! configured counts as their exact refusal ceiling (`idle_rss_hyper_rt_slabs.md`: the eager tables cost
//! 686 MiB idle at `ulimit -n` 1,048,576). T-T1-RT-SLAB-6.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use std::cell::Cell;
use std::rc::Rc;

use hyper_rt::RtError;
use hyper_rt::futures::sleep;
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};

/// A one-shard configuration of `tasks` task slots and timers, on base pages of `page_bytes`.
fn config(tasks: usize, page_bytes: usize) -> RuntimeConfig {
    RuntimeConfig {
        shards: 1,
        tasks_per_shard: tasks,
        timers_per_shard: tasks,
        interests_per_shard: 64,
        ring_entries: 64,
        step_budget_ns: 1_000_000_000,
        timer_tick_ns: 100_000,
        batch: 64,
        pin: false,
        cores: Vec::new(),
        page_bytes,
        spin_ns: 0,
        wake_tracking: None,
        latency_objective_ns: None,
    }
}

/// Do fill a shard of 2,000 task slots (dozens of 4 KiB or several 64 KiB chunks of each table) with
/// tasks that each sleep, spawn one more, let them all finish, then fill it again. Expect every slot up to
/// the configured count admitted, the next spawn refused `TooManyTasks` naming exactly that count, every
/// sleeping task woken by its own timer, and the slots handed back reused for a second fill of the same
/// size with the same exact refusal.
#[test]
fn a_shard_grows_to_its_configured_tasks_and_timers_and_refuses_exactly_past_them() {
    const TASKS: usize = 2_000;
    for page_bytes in [4096, 65536] {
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
