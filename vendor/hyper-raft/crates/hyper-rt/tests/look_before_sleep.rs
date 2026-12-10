//! A stream's read marks a client's activity (`ShardContext::note_activity`), so a tracking shard that served one
//! looks for its next request before it sleeps, and a shard whose clients have gone quiet sleeps and stays asleep
//! (docs/runtime.md §3.4). Until 2026-12-10 nothing marked a socket's reads, so a shard that served sockets slept
//! before every request.

// Test harness code: a panic here is a failed test (CLAUDE.md §1).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::missing_panics_doc
)]

use std::io::{Read as _, Write as _};
use std::sync::mpsc::channel;
use std::time::Duration;

use hyper_rt::registry;
use hyper_rt::runtime::{Runtime, RuntimeConfig, WakeTracking};
use hyper_rt::shard_loop::Counters;
use hyper_rt::tcp::{Ipv4Addr, SocketAddr, TcpListener};

/// Shape: requests served one at a time.
const ROUNDS: u8 = 64;
/// Shape: a stretch in which the client sends nothing: thousands of looks' worth, so one that did not end, or
/// began again by itself, shows in it.
const QUIET: Duration = Duration::from_millis(200);
/// Shape: how long the shard gets to answer a question about its counters.
const ANSWER: Duration = Duration::from_secs(30);

fn config() -> RuntimeConfig {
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
        wake_tracking: Some(WakeTracking {
            prior_ns: 10_000,
            shift: 4,
            idle_ratio: 1,
        }),
        latency_objective_ns: None,
    }
}

/// The shard's counters, asked of it by a task, which is no client's activity.
fn counters_of(rt: &Runtime) -> Counters {
    let (tx, rx) = channel();
    rt.spawn_on(rt.shard_ids()[0], async move {
        tx.send(registry::with_current(|ctx| ctx.counters()).unwrap())
            .unwrap();
    })
    .unwrap();
    rx.recv_timeout(ANSWER).unwrap()
}

/// The looks a shard has ended: each in a find, a timer's deadline or its time running out.
fn looks(counters: &Counters) -> u64 {
    counters.spin_hits + counters.spin_misses + counters.spin_deadlines
}

/// Do: serve a client one request at a time over a stream, then leave it connected and quiet. Expect: the shard
/// looked before it slept, having read; and through the quiet stretch it neither looked nor asked its driver
/// anything, waiting in it no more often than the test's own two questions woke it.
#[test]
fn a_shard_looks_after_a_streams_read_and_sleeps_through_the_quiet_that_follows() {
    let rt = Runtime::start(&config()).unwrap();
    let (told, address) = channel();
    rt.spawn_on(rt.shard_ids()[0], async move {
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 1).unwrap();
        told.send(listener.local_addr().unwrap()).unwrap();
        let stream = listener.accept().await.unwrap();
        let mut byte = [0u8; 1];
        while stream.read(&mut byte).await.unwrap() == 1 {
            stream.write_all(&byte).await.unwrap();
        }
    })
    .unwrap();
    let mut client = std::net::TcpStream::connect(address.recv().unwrap()).unwrap();
    client.set_nodelay(true).unwrap();
    for round in 0..ROUNDS {
        client.write_all(&[round]).unwrap();
        let mut back = [0u8; 1];
        client.read_exact(&mut back).unwrap();
        assert_eq!(back, [round]);
    }
    let served = counters_of(&rt);
    assert!(looks(&served) > 0, "it slept before every one: {served:?}");
    // Its last look is over by the time it slept once more, which the second question finds.
    let quiet = counters_of(&rt);
    let (_hold, silence) = channel::<()>();
    let _ = silence.recv_timeout(QUIET);
    let later = counters_of(&rt);
    assert_eq!(
        (looks(&later), later.harvests),
        (looks(&quiet), quiet.harvests),
        "a quiet client was looked for: {later:?}"
    );
    assert!(later.waits <= quiet.waits + 2, "{quiet:?} then {later:?}");
    drop(client);
    rt.shutdown().unwrap();
}
