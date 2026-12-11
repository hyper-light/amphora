//! [`hyper_rt::shm`] under a closed loop whose sides sleep and spin by turns: no doorbell is lost. And the turns
//! its accepting shards take: every shard serves, whatever the count of those that serve sockets, and an accept
//! given up loses no connection. Apart from `shm_ring.rs`, for these keep cores busy and it measures its own
//! process's CPU.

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

#[cfg(unix)]
mod accepting {
    use std::path::PathBuf;
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use hyper_rt::local::{self, LocalStream};
    use hyper_rt::runtime::{Runtime, RuntimeConfig};
    use hyper_rt::shm::{MIN_RING_BYTES, ShmChannel, ShmListener};
    use hyper_rt::tcp::ConnectionBudget;

    const SHARDS: u16 = 4;
    /// Hang guard, as the test above's: a step takes microseconds.
    const HANG: Duration = Duration::from_secs(60);

    fn start() -> Runtime {
        Runtime::start(&RuntimeConfig {
            shards: SHARDS,
            tasks_per_shard: 64,
            timers_per_shard: 64,
            interests_per_shard: 64,
            ring_entries: 64,
            step_budget_ns: 1_000_000_000,
            timer_tick_ns: 10_000,
            batch: 32,
            pin: false,
            cores: Vec::new(),
            page_bytes: 4096,
            spin_ns: 0,
            wake_tracking: None,
            latency_objective_ns: None,
        })
        .unwrap()
    }

    struct SocketPath(PathBuf);

    impl SocketPath {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!("hst-{}-{name}.sock", std::process::id()));
            let _ = std::fs::remove_file(&path);
            Self(path)
        }
    }

    impl Drop for SocketPath {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    /// Has every shard of `runtime` accept on `path`'s listener and tell each channel which shard it is, giving
    /// an accept up after `patience` nanoseconds where one is given.
    fn accept_on_every_shard(runtime: &Runtime, path: &SocketPath, patience: Option<u64>) {
        let listener = Arc::new(ShmListener::bind(&path.0, MIN_RING_BYTES).unwrap());
        for shard in runtime.shard_ids() {
            let (listener, shard) = (Arc::clone(&listener), *shard);
            let accepts = async move {
                let mut patience = patience.map(|most| (most, u64::from(shard.0) + 1));
                loop {
                    let accepted = match &mut patience {
                        None => Some(listener.accept().await),
                        Some((most, seed)) => {
                            *seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                            hyper_rt::futures::within((*seed >> 33) % *most, listener.accept())
                                .await
                                .unwrap()
                        }
                    };
                    // A handshake given up in its midst closes its client, which connects again.
                    let Some(Ok(mut channel)) = accepted else {
                        continue;
                    };
                    hyper_rt::futures::spawn_detached(async move {
                        channel.send(&shard.0.to_le_bytes()).await.unwrap();
                        let _ = channel.recv_into(&mut [0u8; 8]).await;
                    })
                    .unwrap();
                }
            };
            runtime.spawn_on(shard, accepts).unwrap();
        }
    }

    /// Connects to `path`, again where the accept was given up midway, and reads which shard serves.
    fn connect(path: &SocketPath) -> (u16, ShmChannel) {
        loop {
            let Ok(mut channel) = ShmChannel::connect_blocking(&path.0) else {
                continue;
            };
            let mut shard = [0u8; 2];
            if channel.recv_blocking(&mut shard, Some(HANG)) == Ok(2) {
                return (u16::from_le_bytes(shard), channel);
            }
        }
    }

    /// Do: bring the count of shards that serve sockets to one of four, then connect eight clients over shared
    /// memory. Expect: two served on each shard: the count is the sockets' alone.
    #[test]
    fn every_shard_serves_shared_memory_whatever_the_sockets_count() {
        let runtime = start();
        let (sockets, rings) = (SocketPath::new("count"), SocketPath::new("rings"));
        let budget = ConnectionBudget::new(1).unwrap();
        let serving =
            local::serve(&runtime, &sockets.0, 1, budget, |_: LocalStream| async {}).unwrap();
        let placement = serving.placement();
        accept_on_every_shard(&runtime, &rings, None);
        let (done, told) = mpsc::channel();
        runtime
            .spawn_on(runtime.shard_ids()[0], async move {
                while placement.active_shards() > 1 {
                    let count = u64::try_from(placement.active_shards()).unwrap();
                    placement.record_request(Duration::from_micros(10 * count));
                }
                done.send(()).unwrap();
            })
            .unwrap();
        told.recv_timeout(HANG).unwrap();
        let clients: Vec<_> = (0..8).map(|_| connect(&rings)).collect();
        assert_eq!(placement.active_shards(), 1);
        for shard in runtime.shard_ids() {
            let served = clients.iter().filter(|(on, _)| *on == shard.0).count();
            assert_eq!(served, 2, "shard {shard:?} of {clients:?}");
        }
        runtime.shutdown().unwrap();
    }

    /// Do: connect two hundred clients, one after another, to four shards that each give their accept up after a
    /// seeded while of at most 50 µs and accept again. Expect: every client served: an accept given up hands its
    /// turn on.
    #[test]
    fn an_accept_given_up_hands_its_turn_on() {
        let runtime = start();
        let path = SocketPath::new("given-up");
        accept_on_every_shard(&runtime, &path, Some(50_000));
        let (done, all_served) = mpsc::channel();
        std::thread::spawn(move || {
            for _ in 0..200 {
                drop(connect(&path));
            }
            done.send(()).unwrap();
        });
        all_served
            .recv_timeout(HANG)
            .expect("a connection waited beside a turn nobody held");
        runtime.shutdown().unwrap();
    }
}
