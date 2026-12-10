//! The thread's CPU clock (a system call) is read to learn what a park costs only by a shard that learns it,
//! and only around a wait the shard makes: two readings a measured park, every one measured until the cost's
//! spread is known and one in each sample window after, none for a shard that does not learn (`Counters::park_cost_reads`; mantle `docs/design/event-loop.md` D2). A reading after every park,
//! learning or not, doubled the cost of the loop item the runtime calibrates its poll batch by, and halved
//! every shard's batch (`benchmark-results/rtloop-async-fill-bisect-20261010`).

#![allow(clippy::unwrap_used, clippy::disallowed_macros)]

use hyper_rt::futures::sleep;
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig, WakeTracking};

/// Shape: the sleeps each case parks for: each ends in a park, whatever the host's speed.
const SLEEPS: u64 = 20;
/// Shape: each sleep's length, long against a step so the shard parks rather than finds its timer due.
const SLEEP_NS: u64 = 1_000_000;

fn config(learns: bool) -> RuntimeConfig {
    RuntimeConfig {
        shards: 1,
        tasks_per_shard: 16,
        timers_per_shard: 16,
        interests_per_shard: 16,
        ring_entries: 16,
        step_budget_ns: 1_000_000,
        timer_tick_ns: 100_000,
        batch: 16,
        pin: false,
        cores: Vec::new(),
        page_bytes: 4096,
        spin_ns: 0,
        wake_tracking: learns.then_some(WakeTracking {
            prior_ns: 1_000_000,
            shift: 4,
            idle_ratio: 1,
        }),
        latency_objective_ns: None,
    }
}

/// Runs `sleeps` sleeps on a shard configured by `learns` and hands back its counters.
fn parks(learns: bool, sleeps: u64) -> hyper_rt::shard_loop::Counters {
    let mut rt = LocalRuntime::new(&config(learns)).unwrap();
    rt.block_on(async move {
        for _ in 0..sleeps {
            sleep(SLEEP_NS).await.unwrap();
        }
    })
    .unwrap();
    rt.counters()
}

#[test]
fn a_shard_that_does_not_learn_reads_no_cpu_clock_when_it_parks() {
    let counters = parks(false, SLEEPS);
    assert!(counters.waits >= SLEEPS, "{counters:?}");
    assert_eq!(counters.park_cost_reads, 0, "{counters:?}");
}

#[test]
fn a_learning_shard_reads_its_cpu_clock_twice_a_measured_park() {
    let counters = parks(true, SLEEPS);
    assert!(counters.waits >= SLEEPS, "{counters:?}");
    assert!(counters.park_samples > 0, "{counters:?}");
    assert_eq!(
        counters.park_cost_reads,
        2 * counters.park_samples,
        "{counters:?}"
    );
}

/// Do: park a learning shard ten times as often as its warm-up measures. Expect: the warm-up's parks measured,
/// then at most one in as many more: a window is never shorter than the warm-up.
#[test]
fn a_shard_that_has_learned_measures_one_park_a_window() {
    let warm = u64::try_from(hyper_rt::machine::bench::MIN_SAMPLES).unwrap();
    let counters = parks(true, 10 * warm);
    assert!(counters.waits >= 10 * warm, "{counters:?}");
    let past = (counters.waits - warm).div_ceil(warm);
    assert!(
        (warm..=warm + past).contains(&counters.park_samples),
        "{counters:?}"
    );
    assert_eq!(
        counters.park_cost_reads,
        2 * counters.park_samples,
        "{counters:?}"
    );
}
