//! [`hyper_rt::shm`] under a closed loop whose sides sleep and spin by turns: no doorbell is lost. Alone in
//! its file, for it keeps two cores busy and `shm_ring.rs` measures its own process's CPU.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::disallowed_methods
)]

use std::time::{Duration, Instant};

use hyper_rt::runtime::{LocalRuntime, RuntimeConfig, WakeTracking};
use hyper_rt::shm::{MIN_RING_BYTES, ShmChannel, ShmError};

/// Do: echo 30,000 frames between a blocking side and a task of a shard that measures its parks, the
/// blocking side pausing a seeded while between frames: from none, where both sides spin, to longer than
/// either spins, where both sleep. Expect: every frame back, in order; a ring lost would end both sides
/// asleep, which the hang guard tells.
#[test]
fn no_ring_is_lost_while_the_sides_sleep_and_spin_by_turns() {
    const FRAMES: u32 = 30_000;
    let (client, mut server) = ShmChannel::pair(MIN_RING_BYTES).unwrap();
    let serving = std::thread::spawn(move || {
        let config = RuntimeConfig {
            shards: 1,
            tasks_per_shard: 32,
            timers_per_shard: 32,
            interests_per_shard: 32,
            ring_entries: 64,
            step_budget_ns: 1_000_000_000,
            timer_tick_ns: 1_000_000,
            batch: 32,
            pin: false,
            cores: Vec::new(),
            page_bytes: 4096,
            spin_ns: 0,
            wake_tracking: Some(WakeTracking {
                prior_ns: 5_000,
                shift: 5,
                idle_ratio: 1,
            }),
            latency_objective_ns: None,
        };
        LocalRuntime::new(&config)
            .unwrap()
            .block_on(async move {
                let mut frame = [0u8; 64];
                loop {
                    match server.recv_into(&mut frame).await {
                        Ok(n) => server.send(&frame[..n]).await.unwrap(),
                        Err(ShmError::PeerDisconnected) => return,
                        Err(error) => panic!("{error}"),
                    }
                }
            })
            .unwrap();
    });
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut client = client;
        let (mut seed, mut frame) = (0x9E37_79B9_7F4A_7C15u64, [0u8; 64]);
        for i in 0..FRAMES {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let pause = Duration::from_nanos(if seed & 1 == 0 { 0 } else { seed % 20_000 });
            let began = Instant::now();
            while began.elapsed() < pause {
                std::hint::spin_loop();
            }
            client.send_blocking(&i.to_le_bytes(), None).unwrap();
            let n = client.recv_blocking(&mut frame, None).unwrap();
            assert_eq!(&frame[..n], i.to_le_bytes());
        }
        done.send(()).unwrap();
    });
    finished
        .recv_timeout(Duration::from_secs(120))
        .expect("a side slept through its doorbell");
    serving.join().unwrap();
}
