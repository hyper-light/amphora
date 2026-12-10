//! A shard that waits in its driver once idle asks it nothing on the way there (docs/runtime.md §3.10):
//! the wait answers with what is ready, so a request and its answer cost one call of the driver, not two.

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
use std::time::{Duration, Instant};

use hyper_rt::runtime::{Runtime, RuntimeConfig};
use hyper_rt::tcp::{Ipv4Addr, SocketAddr, TcpListener};

/// Shape: requests answered one at a time.
const ROUNDS: u8 = 32;
/// Shape: the step quantum: far more than a shard takes from its wait's end to its next turn, so a turn
/// that has a task to run asks its driver nothing, on a loaded host too.
const QUANTUM: Duration = Duration::from_millis(1);

fn config() -> RuntimeConfig {
    RuntimeConfig {
        shards: 1,
        tasks_per_shard: 16,
        timers_per_shard: 16,
        interests_per_shard: 16,
        ring_entries: 16,
        step_budget_ns: u64::try_from(QUANTUM.as_nanos()).unwrap(),
        timer_tick_ns: 100_000,
        batch: 16,
        pin: false,
        cores: Vec::new(),
        page_bytes: 4096,
        spin_ns: 0,
        wake_tracking: None,
        latency_objective_ns: None,
    }
}

/// Do: have one client send a byte and wait for it back, round after round, of a shard that works past its
/// quantum on each, so every turn that finds nothing left to run comes a quantum after the driver was last
/// asked. Expect: the shard waited in its driver once a round at least, and asked it without waiting in
/// fewer than half of them: an idle turn leaves the asking to the wait.
#[test]
fn an_idle_turn_leaves_the_driver_to_the_wait_that_follows() {
    let rt = Runtime::start(&config()).unwrap();
    let (told, address) = channel();
    rt.spawn_on(rt.shard_ids()[0], async move {
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 1).unwrap();
        told.send(listener.local_addr().unwrap()).unwrap();
        let stream = listener.accept().await.unwrap();
        let mut byte = [0u8; 1];
        while stream.read(&mut byte).await.unwrap() == 1 {
            let until = Instant::now() + 2 * QUANTUM;
            while Instant::now() < until {
                std::hint::spin_loop();
            }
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
    drop(client);
    let counters = rt.shutdown().unwrap().remove(0);
    assert!(counters.waits >= u64::from(ROUNDS), "{counters:?}");
    assert!(
        counters.harvests < u64::from(ROUNDS) / 2,
        "{} asks of the driver beside {} waits",
        counters.harvests,
        counters.waits
    );
}
