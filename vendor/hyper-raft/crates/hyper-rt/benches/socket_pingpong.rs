//! Request and reply over real sockets through one shard: `cargo bench -p hyper-rt --bench socket_pingpong`.
//!
//! One shard serves an echo task per connection (`read`, then `write_all` of what it read), each read
//! that finds its socket empty awaiting readability through the shard's driver. `clients` plain threads,
//! each on a blocking socket of its own, send and wait for the echo:
//!
//! - **ping-pong**: one 8-byte request, then its reply, so every request parks or harvests the shard
//!   once and re-arms its socket once;
//! - **pipelined**: `DEPTH` requests in one write, then their replies.
//!
//! over TCP on loopback and a local (Unix) stream, at 1, 8 and 32 clients. Each row reports round trips a
//! second over the row and the client-side round-trip latency at p50, p99 and p99.9, from at least
//! Wilks' 2,995 samples a row [WILKS], so the 99.9th percentile is a one-sided 95% bound. The clients are
//! the same std code in every build; only the shard differs.
#![allow(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::arithmetic_side_effects,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::indexing_slicing
)]

use std::io::{Read, Write};
use std::path::PathBuf;
use std::time::Instant;

use hyper_rt::local::{LocalListener, LocalStream};
use hyper_rt::runtime::{Runtime, RuntimeConfig};
use hyper_rt::tcp::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};

/// Shape: bytes a request carries.
const REQUEST: usize = 8;
/// Shape: requests a pipelined client writes before reading their replies.
const DEPTH: usize = 16;
/// Shape: round trips a row measures, over all its clients: past Wilks' 2,995 for p99.9.
const TRIPS: usize = 32_000;
/// Shape: round trips each client makes unmeasured first.
const WARM: usize = 500;

fn config(clients: usize) -> RuntimeConfig {
    let room = (clients + 2).next_power_of_two().max(64);
    RuntimeConfig {
        shards: 1,
        tasks_per_shard: room,
        timers_per_shard: 64,
        interests_per_shard: room,
        ring_entries: room,
        step_budget_ns: 1_000_000_000,
        timer_tick_ns: 100_000,
        batch: 64,
        pin: false,
        cores: Vec::new(),
        page_bytes: 4096,
        spin_ns: 0,
        wake_tracking: None,
        latency_objective_ns: None,
    }
}

#[derive(Clone, Copy)]
enum Transport {
    Tcp,
    Local,
}

/// A client's blocking socket.
enum Client {
    Tcp(std::net::TcpStream),
    Local(std::os::unix::net::UnixStream),
}

impl Client {
    fn exchange(&mut self, out: &[u8], back: &mut [u8]) {
        match self {
            Client::Tcp(s) => {
                s.write_all(out).unwrap();
                s.read_exact(back).unwrap();
            }
            Client::Local(s) => {
                s.write_all(out).unwrap();
                s.read_exact(back).unwrap();
            }
        }
    }
}

async fn echo_tcp(stream: TcpStream) {
    let mut buf = vec![0u8; REQUEST * DEPTH * 4];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                if stream.write_all(&buf[..n]).await.is_err() {
                    return;
                }
            }
        }
    }
}

async fn echo_local(stream: LocalStream) {
    let mut buf = vec![0u8; REQUEST * DEPTH * 4];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                if stream.write_all(&buf[..n]).await.is_err() {
                    return;
                }
            }
        }
    }
}

fn socket_path() -> PathBuf {
    let base = std::env::var_os("HOME").map_or_else(
        || PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        |home| PathBuf::from(home).join(".cache"),
    );
    std::fs::create_dir_all(&base).unwrap();
    let path = base.join(format!("hrt-pp-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

/// Round trips a second and the sorted latencies, nanoseconds, of one row.
fn row(transport: Transport, clients: usize, depth: usize) -> (f64, Vec<u64>) {
    let rt = Runtime::start(&config(clients)).unwrap();
    let path = socket_path();
    let (addr_tx, addr_rx) = std::sync::mpsc::channel::<Option<SocketAddr>>();
    let at = path.clone();
    let shard = rt.shard_ids()[0];
    rt.spawn_on(shard, async move {
        match transport {
            Transport::Tcp => {
                let listener =
                    TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 1024).unwrap();
                addr_tx.send(Some(listener.local_addr().unwrap())).unwrap();
                while let Ok(stream) = listener.accept().await {
                    hyper_rt::futures::spawn_detached(echo_tcp(stream)).unwrap();
                }
            }
            Transport::Local => {
                let listener = LocalListener::bind(&at, 1024).unwrap();
                addr_tx.send(None).unwrap();
                while let Ok(stream) = listener.accept().await {
                    hyper_rt::futures::spawn_detached(echo_local(stream)).unwrap();
                }
            }
        }
    })
    .unwrap();
    let addr = addr_rx.recv().unwrap();
    let per_client = TRIPS.div_ceil(clients);
    let start = std::sync::Arc::new(std::sync::Barrier::new(clients + 1));
    let threads: Vec<_> = (0..clients)
        .map(|_| {
            let start = start.clone();
            let path = path.clone();
            std::thread::spawn(move || {
                let mut client = match transport {
                    Transport::Tcp => {
                        let s = std::net::TcpStream::connect(addr.unwrap()).unwrap();
                        s.set_nodelay(true).unwrap();
                        Client::Tcp(s)
                    }
                    Transport::Local => {
                        Client::Local(std::os::unix::net::UnixStream::connect(&path).unwrap())
                    }
                };
                let out = vec![7u8; REQUEST * depth];
                let mut back = vec![0u8; REQUEST * depth];
                for _ in 0..WARM {
                    client.exchange(&out, &mut back);
                }
                start.wait();
                let mut latencies = Vec::with_capacity(per_client);
                for _ in 0..per_client {
                    let began = Instant::now();
                    client.exchange(&out, &mut back);
                    latencies.push(began.elapsed().as_nanos() as u64);
                    assert_eq!(back, out, "the echo");
                }
                latencies
            })
        })
        .collect();
    start.wait();
    let began = Instant::now();
    let mut latencies: Vec<u64> = threads
        .into_iter()
        .flat_map(|t| t.join().unwrap())
        .collect();
    let elapsed = began.elapsed().as_secs_f64();
    drop(rt);
    let _ = std::fs::remove_file(&path);
    latencies.sort_unstable();
    ((latencies.len() * depth) as f64 / elapsed, latencies)
}

fn quantile(sorted: &[u64], q: f64) -> u64 {
    let at = ((sorted.len() as f64) * q).ceil() as usize;
    sorted[at.saturating_sub(1).min(sorted.len() - 1)]
}

fn main() {
    let label = std::env::var("PINGPONG_LABEL").unwrap_or_else(|_| "run".into());
    for transport in [Transport::Tcp, Transport::Local] {
        for depth in [1, DEPTH] {
            for clients in [1usize, 8, 32] {
                let (rate, latencies) = row(transport, clients, depth);
                let name = match transport {
                    Transport::Tcp => "tcp",
                    Transport::Local => "uds",
                };
                println!(
                    "{label}\t{name}\tP={depth}\tc={clients}\tops_per_s={rate:.0}\tp50_ns={}\tp99_ns={}\tp999_ns={}\tn={}",
                    quantile(&latencies, 0.50),
                    quantile(&latencies, 0.99),
                    quantile(&latencies, 0.999),
                    latencies.len()
                );
            }
        }
    }
}
