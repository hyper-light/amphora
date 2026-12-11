//! A request whose rest the peer sends only once its first part is acknowledged (RFC 896, Nagle's rule, kept
//! by every client that does not turn it off) is not held up by Linux's delayed acknowledgement: a stream
//! that waits for the rest acknowledges the part first (`TcpStream::readable`).
#![cfg(target_os = "linux")]
// Test harness code: a panic here is a failed test (CLAUDE.md §1).
#![allow(
    unsafe_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::disallowed_macros,
    clippy::disallowed_methods
)]

use std::io::{Read, Write};
use std::os::fd::BorrowedFd;

use hyper_rt::combine::{Either, race2};
use hyper_rt::futures::sleep;
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::tcp::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};

/// Shape: how long a wait goes on before it is a lost wake, nanoseconds.
const HANG_NS: u64 = 10_000_000_000;

fn config() -> RuntimeConfig {
    RuntimeConfig {
        shards: 1,
        tasks_per_shard: 64,
        timers_per_shard: 64,
        interests_per_shard: 64,
        ring_entries: 64,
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

/// Whether the kernel acknowledges what `ours` receives at once (`TCP_QUICKACK`), or waits for an answer to
/// send the acknowledgement with.
fn acknowledges_at_once(ours: &TcpStream) -> bool {
    // SAFETY: `ours` holds its descriptor open past this call.
    let fd = unsafe { BorrowedFd::borrow_raw(ours.readiness_handle()) };
    rustix::net::sockopt::tcp_quickack(fd).unwrap()
}

async fn read_one(ours: &TcpStream) {
    match race2(ours.read(&mut [0u8; 64]), sleep(HANG_NS)).await {
        Either::First(read) => assert_eq!(read.unwrap(), 1),
        Either::Second(_) => panic!("the peer's byte never came"),
    }
}

/// T-T1-RT-ACK-1. Do: exchange requests and answers until the kernel puts its acknowledgements off to send
/// with the answers, then take the first part of a request and wait for the rest, which its client, with
/// Nagle's rule on, sends only once the part is acknowledged. Expect: an answered request leaves the kernel's
/// way alone; the wait for the rest has the part acknowledged at once; and the rest comes.
#[test]
fn the_first_part_of_a_request_is_acknowledged_as_the_stream_waits_for_the_rest() {
    LocalRuntime::new(&config())
        .unwrap()
        .block_on(async {
            let listener =
                TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 1).unwrap();
            let mut client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            assert!(!client.nodelay().unwrap(), "the client keeps Nagle's rule");
            let ours = listener.accept().await.unwrap();
            let mut exchanges = 0u32;
            while exchanges == 0 || acknowledges_at_once(&ours) {
                client.write_all(&[1]).unwrap();
                read_one(&ours).await;
                ours.write_all(&[2]).await.unwrap();
                client.read_exact(&mut [0u8; 1]).unwrap();
                exchanges += 1;
                assert!(exchanges < 10_000, "the kernel never put one off");
            }
            client.write_all(&[3]).unwrap();
            read_one(&ours).await;
            assert!(
                !acknowledges_at_once(&ours),
                "reading alone asks nothing of the kernel: an answer may follow"
            );
            // Held by the client's kernel until the part is acknowledged.
            client.write_all(&[4]).unwrap();
            let rest = ours.readable();
            assert!(
                acknowledges_at_once(&ours),
                "nothing was sent that could carry the acknowledgement"
            );
            drop(rest);
            read_one(&ours).await;
            ours.write_all(&[5]).await.unwrap();
            client.read_exact(&mut [0u8; 1]).unwrap();
        })
        .unwrap();
}
