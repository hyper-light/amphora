//! Readiness waits whose arms the driver makes inside its next wait (kqueue on macOS: the arm's
//! `EV_ADD | EV_ONESHOT` rides in the wait's own `kevent` call) wake every waiter: both directions of a
//! stream at once, through writes that block mid-frame and a half-close, and descriptors closed and their
//! numbers reused at once.

#![cfg(unix)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::missing_panics_doc,
    clippy::cast_possible_truncation
)]

use std::future::Future;
use std::path::PathBuf;
use std::pin::pin;
use std::task::Poll;

use hyper_rt::combine::join2;
use hyper_rt::local::{LocalListener, LocalStream};
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::tcp::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};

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

/// Shape: bytes each end sends; far past what loopback TCP and a local stream buffer, so writes block
/// mid-frame (counted, below) while both ends read.
const BURST: usize = 16 << 20;

/// The byte at `at` of the stream `side` sends: a pattern the reader checks byte for byte.
fn byte(side: u8, at: usize) -> u8 {
    ((at % 251) as u8).wrapping_mul(31).wrapping_add(side)
}

/// Sends `BURST` bytes through `try_write`, awaiting writability whenever the send buffer is full, then
/// shuts its half: how many writes found the buffer full.
async fn send_all(stream: &TcpStream, side: u8) -> usize {
    let frame: Vec<u8> = (0..64 * 1024).map(|at| byte(side, at)).collect();
    let mut sent = 0;
    let mut blocked = 0;
    while sent < BURST {
        let from = sent % frame.len();
        let upto = frame.len().min(from + (BURST - sent));
        match stream.try_write(&frame[from..upto]).unwrap() {
            Some(taken) => sent += taken,
            None => {
                blocked += 1;
                stream.writable().await.unwrap();
            }
        }
    }
    stream.shutdown(Shutdown::Write).unwrap();
    blocked
}

/// Reads until end of stream through `try_read`, awaiting readability whenever nothing is there, checking
/// each byte against what `side` sent: the bytes read.
async fn receive_all(stream: &TcpStream, side: u8) -> usize {
    let mut buf = vec![0u8; 48 * 1024];
    let mut got = 0;
    loop {
        match stream.try_read(&mut buf).unwrap() {
            Some(0) => return got,
            Some(n) => {
                for (offset, value) in buf[..n].iter().enumerate() {
                    assert_eq!(
                        *value,
                        byte(side, (got + offset) % (64 * 1024)),
                        "byte {}",
                        got + offset
                    );
                }
                got += n;
            }
            None => stream.readable().await.unwrap(),
        }
    }
}

/// Do: two ends of one TCP stream each send 16 MiB while reading the other's 16 MiB at once, so each
/// descriptor has a reader and a writer waiting together, writes block mid-frame, and each sender
/// half-closes at its end. Expect: every byte arrives in order at each end, each sees end of stream, and
/// writes did block (the run is not vacuous).
#[test]
fn both_directions_at_once_through_blocked_writes_and_half_close_lose_no_wake() {
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async {
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 4).unwrap();
        let ours = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let theirs = listener.accept().await.unwrap();
        let ((our_blocked, our_got), (their_blocked, their_got)) = join2(
            join2(send_all(&ours, 1), receive_all(&ours, 2)),
            join2(send_all(&theirs, 2), receive_all(&theirs, 1)),
        )
        .await;
        assert_eq!(our_got, BURST);
        assert_eq!(their_got, BURST);
        assert!(
            our_blocked + their_blocked > 0,
            "a write found its buffer full"
        );
    })
    .unwrap();
}

/// A socket path of this test's own under `~/.cache` (Cargo's test scratch directory without a home),
/// short enough for `sun_path` (104 bytes on macOS).
fn path(name: &str) -> PathBuf {
    let base = std::env::var_os("HOME").map_or_else(
        || PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
        |home| PathBuf::from(home).join(".cache"),
    );
    std::fs::create_dir_all(&base).unwrap();
    let path = base.join(format!("hrt-{}-{name}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

/// Do: the same exchange over a local stream through its awaiting `read` and `write`, each end sending
/// 16 MiB (far past a local stream's buffer) while reading, then half-closing. Expect: every byte in
/// order at each end, and end of stream at each.
#[test]
fn a_local_stream_carries_both_directions_at_once_to_their_ends() {
    async fn send(stream: &LocalStream, side: u8) {
        let frame: Vec<u8> = (0..64 * 1024).map(|at| byte(side, at)).collect();
        let mut sent = 0;
        while sent < BURST {
            let from = sent % frame.len();
            let upto = frame.len().min(from + (BURST - sent));
            sent += stream.write(&frame[from..upto]).await.unwrap();
        }
        stream.shutdown(Shutdown::Write).unwrap();
    }
    async fn receive(stream: &LocalStream, side: u8) -> usize {
        let mut buf = vec![0u8; 48 * 1024];
        let mut got = 0;
        loop {
            let n = stream.read(&mut buf).await.unwrap();
            if n == 0 {
                return got;
            }
            for (offset, value) in buf[..n].iter().enumerate() {
                assert_eq!(*value, byte(side, (got + offset) % (64 * 1024)));
            }
            got += n;
        }
    }
    let path = path("both-ways");
    let mut rt = LocalRuntime::new(&config()).unwrap();
    let at = path.clone();
    rt.block_on(async move {
        let listener = LocalListener::bind(&at, 4).unwrap();
        let ours = LocalStream::connect(&at).await.unwrap();
        let theirs = listener.accept().await.unwrap();
        let ((_, our_got), (_, their_got)) = join2(
            join2(send(&ours, 1), receive(&ours, 2)),
            join2(send(&theirs, 2), receive(&theirs, 1)),
        )
        .await;
        assert_eq!(our_got, BURST);
        assert_eq!(their_got, BURST);
    })
    .unwrap();
    let _ = std::fs::remove_file(&path);
}

/// Polls `future` once, then drops it: a read that registered its wait and was abandoned.
async fn poll_once_and_drop(future: impl Future) {
    let mut future = pin!(future);
    std::future::poll_fn(|cx| {
        let _ = future.as_mut().poll(cx);
        Poll::Ready(())
    })
    .await;
}

/// Do: round after round, open a TCP pair whose descriptors take the numbers the last round's closed
/// ones left, abandon a read wait on it, then exchange a request and a reply naming the round, and close
/// both ends. Expect: each round's reader wakes for its own round's bytes, none for another's.
#[test]
fn descriptors_closed_and_their_numbers_reused_at_once_take_only_their_own_wakes() {
    /// Shape: rounds of open, abandon, exchange and close.
    const ROUNDS: u32 = 200;
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async {
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 4).unwrap();
        for round in 0..ROUNDS {
            let ours = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let theirs = listener.accept().await.unwrap();
            let mut scratch = [0u8; 4];
            poll_once_and_drop(theirs.read(&mut scratch)).await;
            let ((), reply) = join2(
                async {
                    let mut request = [0u8; 4];
                    let mut got = 0;
                    while got < request.len() {
                        got += theirs.read(&mut request[got..]).await.unwrap();
                    }
                    assert_eq!(
                        u32::from_le_bytes(request),
                        round,
                        "a request from this round"
                    );
                    theirs
                        .write_all(&(round ^ u32::MAX).to_le_bytes())
                        .await
                        .unwrap();
                },
                async {
                    ours.write_all(&round.to_le_bytes()).await.unwrap();
                    let mut reply = [0u8; 4];
                    let mut got = 0;
                    while got < reply.len() {
                        got += ours.read(&mut reply[got..]).await.unwrap();
                    }
                    u32::from_le_bytes(reply)
                },
            )
            .await;
            assert_eq!(reply, round ^ u32::MAX, "the reply to this round");
            drop(ours);
            drop(theirs);
        }
    })
    .unwrap();
}
