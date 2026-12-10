//! A stream read that comes back short emptied its socket, so the next one waits for the driver's edge instead
//! of asking the socket again (`TcpStream::read`). These tests hold what that must never cost, over TCP and
//! over a local socket: the end of a stream told in its last bytes' own edge, and bytes that come just after
//! a short read, whenever they come. Each wait has a hang guard ([`HANG_NS`]), so a wake lost fails a test
//! instead of stalling the suite.

// Test harness code: a panic here is a failed test (CLAUDE.md §1).
#![allow(
    unsafe_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::missing_panics_doc
)]

use std::path::PathBuf;

use hyper_rt::RtError;
use hyper_rt::combine::{Either, race2};
use hyper_rt::futures::{sleep, spawn_detached, yield_now};
use hyper_rt::local::{LocalListener, LocalStream};
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::sync::oneshot;
use hyper_rt::tcp::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};

/// Shape: how long a wait goes on before it is a lost wake, nanoseconds: thousands of times what any of them
/// takes.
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

async fn tcp_pair(_name: &str) -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 1).unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    (listener.accept().await.unwrap(), peer)
}

async fn local_pair(name: &str) -> (LocalStream, LocalStream) {
    let path: PathBuf =
        std::env::temp_dir().join(format!("hyper-rt-short-{name}-{}", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let listener = LocalListener::bind(&path, 1).unwrap();
    let peer = LocalStream::connect(&path).await.unwrap();
    let ours = listener.accept().await.unwrap();
    let _ = std::fs::remove_file(&path);
    (ours, peer)
}

/// The descriptor of a stream whose peer's bytes and end come by way of another thread, the loopback's.
fn tcp_handle(ours: &TcpStream) -> Option<i32> {
    Some(ours.readiness_handle())
}

/// None: a local socket holds what its peer wrote, and its end, when the peer's own calls return.
fn local_handle(_ours: &LocalStream) -> Option<i32> {
    None
}

/// Holds the shard until the socket `raw` holds its stream's end, behind the bytes before it, so that one edge
/// of the driver's tells both.
#[cfg(unix)]
fn until_ended(raw: i32) {
    use rustix::event::{PollFd, PollFlags, poll};
    /// Format: what `poll` tells a stream's end by, where it is asked to (poll(2), Linux).
    #[cfg(target_os = "linux")]
    const ENDED: PollFlags = PollFlags::RDHUP;
    /// Format: what `poll` tells a stream's end by, unasked (XNU).
    #[cfg(not(target_os = "linux"))]
    const ENDED: PollFlags = PollFlags::HUP;
    // SAFETY: the stream the test reads from owns the descriptor and outlives this call.
    let socket = unsafe { std::os::fd::BorrowedFd::borrow_raw(raw) };
    let began = std::time::Instant::now();
    loop {
        let mut asked = [PollFd::new(&socket, PollFlags::IN | ENDED)];
        poll(&mut asked, None).unwrap();
        if asked[0].revents().contains(ENDED) {
            return;
        }
        assert!(
            began.elapsed() < std::time::Duration::from_nanos(HANG_NS),
            "the end never reached the socket"
        );
        std::thread::yield_now();
    }
}

/// A level-triggered driver (AFD) tells the end again at each wait, in whichever edge it came.
#[cfg(not(unix))]
fn until_ended(_raw: i32) {}

/// What `read` found, or a failure naming the wake it never had.
async fn told(
    read: impl Future<Output = Result<usize, RtError>>,
    what: &str,
) -> Result<usize, RtError> {
    match race2(read, sleep(HANG_NS)).await {
        Either::First(read) => read,
        Either::Second(_) => panic!("{what}: no wake came"),
    }
}

/// The two halves of a frame, each shorter than the buffer it is read into.
const FIRST: &[u8] = b"the first half of a frame, ";
const SECOND: &[u8] = b"and its rest";

macro_rules! over {
    ($transport:ident, $pair:path, $handle:path) => {
        mod $transport {
            use super::*;

            /// Do: while a reader waits, send five bytes and shut the write half before the shard next asks
            /// its driver, so the bytes and the end are one edge, told once; on a socket the driver has told
            /// an edge of before, and on one it has not. Read into a longer buffer, then read again, twice.
            /// Expect: the five bytes, then the end of the stream each time: no reader waits for ever on an
            /// end that came with its last bytes.
            #[test]
            fn an_end_told_with_the_last_bytes_is_read() {
                for used_before in [false, true] {
                    let mut rt = LocalRuntime::new(&config()).unwrap();
                    rt.block_on(async move {
                        let (ours, peer) = $pair(stringify!($transport)).await;
                        let handle = $handle(&ours);
                        let mut buffer = [0u8; 64];
                        if used_before {
                            let (read, sent) =
                                hyper_rt::combine::join2(ours.read(&mut buffer), peer.write(b"x"))
                                    .await;
                            assert_eq!((read.unwrap(), sent.unwrap()), (1, 1));
                        }
                        let (waits, waiting) = oneshot().unwrap();
                        spawn_detached(async move {
                            waiting.await.unwrap();
                            peer.write_all(b"hello").await.unwrap();
                            peer.shutdown(Shutdown::Write).unwrap();
                            if let Some(raw) = handle {
                                until_ended(raw);
                            }
                            // The other half stays open: the end of this one is all there is to tell.
                            sleep(u64::MAX).await.unwrap();
                            drop(peer);
                        })
                        .unwrap();
                        waits.send(()).unwrap();
                        let got = told(ours.read(&mut buffer), "the last bytes").await;
                        assert_eq!(got.unwrap(), 5);
                        assert_eq!(&buffer[..5], b"hello");
                        for _ in 0..2 {
                            let end = told(ours.read(&mut buffer), "the end of the stream").await;
                            assert_eq!(end.unwrap(), 0, "used before: {used_before}");
                        }
                    })
                    .unwrap();
                }
            }

            /// Do: round after round, send half a frame and read it into a longer buffer, then send its rest
            /// at each moment it can come: before the reader asks again, in the same turn of the shard;
            /// after the driver was asked in between; and once the reader waits. Expect: the rest is read
            /// each time.
            #[test]
            fn the_rest_of_a_frame_is_read_whenever_it_comes() {
                /// Shape: rounds of each moment, enough to meet edges left by the rounds before.
                const ROUNDS: usize = 64;
                let mut rt = LocalRuntime::new(&config()).unwrap();
                rt.block_on(async move {
                    let (ours, peer) = $pair(concat!(stringify!($transport), "-rest")).await;
                    let mut buffer = [0u8; 256];
                    for round in 0..3 * ROUNDS {
                        peer.write_all(FIRST).await.unwrap();
                        let mut got = told(ours.read(&mut buffer), "a frame's first half")
                            .await
                            .unwrap();
                        assert_eq!(&buffer[..got], FIRST, "round {round}");
                        match round % 3 {
                            0 => peer.write_all(SECOND).await.unwrap(),
                            1 => {
                                peer.write_all(SECOND).await.unwrap();
                                // A timed wait asks the driver, which tells the edge to no waiter.
                                sleep(1).await.unwrap();
                                yield_now().await;
                            }
                            _ => {
                                let read = told(ours.read(&mut buffer[got..]), "its rest");
                                let sent = async {
                                    yield_now().await;
                                    peer.write_all(SECOND).await
                                };
                                let (read, sent) = hyper_rt::combine::join2(read, sent).await;
                                sent.unwrap();
                                got += read.unwrap();
                            }
                        }
                        while got < FIRST.len() + SECOND.len() {
                            got += told(ours.read(&mut buffer[got..]), "its rest")
                                .await
                                .unwrap();
                        }
                        assert_eq!(&buffer[FIRST.len()..got], SECOND, "round {round}");
                    }
                })
                .unwrap();
            }

            /// Do: from a thread of its own, answer each byte with one more, as fast as it can, while a
            /// shard's task reads into a longer buffer and writes the next. Expect: every answer is read:
            /// none is lost between a short read and the wait after it, whichever side is quicker.
            #[test]
            fn no_answer_is_lost_to_a_peer_on_another_thread() {
                /// Shape: exchanges, each a short read raced by the next answer.
                const EXCHANGES: u32 = 20_000;
                let mut rt = LocalRuntime::new(&config()).unwrap();
                rt.block_on(async move {
                    let (ours, peer) = $pair(concat!(stringify!($transport), "-thread")).await;
                    let answering = std::thread::spawn(move || {
                        let mut rt = LocalRuntime::new(&config()).unwrap();
                        rt.block_on(async move {
                            let mut byte = [0u8; 8];
                            while peer.read(&mut byte).await.unwrap() > 0 {
                                peer.write_all(&[byte[0].wrapping_add(1)]).await.unwrap();
                            }
                        })
                        .unwrap();
                    });
                    let mut at = 0u8;
                    let mut buffer = [0u8; 8];
                    for exchange in 0..EXCHANGES {
                        ours.write_all(&[at]).await.unwrap();
                        let got = told(ours.read(&mut buffer), "an answer").await.unwrap();
                        assert_eq!((got, buffer[0]), (1, at.wrapping_add(1)), "{exchange}");
                        at = buffer[0].wrapping_mul(7);
                    }
                    ours.shutdown(Shutdown::Write).unwrap();
                    assert_eq!(told(ours.read(&mut buffer), "the end").await.unwrap(), 0);
                    answering.join().unwrap();
                })
                .unwrap();
            }

            /// Do: read a stream empty, then read into no room. Expect: nothing, at once: there is no byte to
            /// wait for.
            #[test]
            fn a_read_into_no_room_never_waits() {
                let mut rt = LocalRuntime::new(&config()).unwrap();
                rt.block_on(async move {
                    let (ours, peer) = $pair(concat!(stringify!($transport), "-none")).await;
                    peer.write_all(b"hello").await.unwrap();
                    let mut buffer = [0u8; 64];
                    assert_eq!(told(ours.read(&mut buffer), "the bytes").await.unwrap(), 5);
                    assert_eq!(told(ours.read(&mut []), "no bytes").await.unwrap(), 0);
                })
                .unwrap();
            }
        }
    };
}

over!(tcp, super::tcp_pair, super::tcp_handle);
over!(local, super::local_pair, super::local_handle);

/// Do: take all a peer sent with one `try_read` into a longer buffer, then await readability; then have the
/// peer send again. Expect: the bytes already read answer no wait, so a reader sleeps at once rather than
/// asking an empty socket first; the next bytes answer it.
#[test]
fn bytes_already_read_answer_no_wait() {
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async move {
        let (ours, peer) = tcp_pair("ready").await;
        let mut buffer = [0u8; 64];
        for _ in 0..4 {
            assert_eq!(ours.try_read(&mut buffer).unwrap(), None);
            peer.write_all(b"hello").await.unwrap();
            ours.readable().await.unwrap();
            assert_eq!(ours.try_read(&mut buffer).unwrap(), Some(5));
            // Two turns of the driver, which told the five bytes' edge before the first.
            let quiet = async {
                sleep(1).await.unwrap();
                sleep(1).await.unwrap();
            };
            assert!(
                matches!(race2(ours.readable(), quiet).await, Either::Second(())),
                "woken for bytes already read"
            );
        }
        let woken = async {
            peer.write_all(b"again").await.unwrap();
            ours.readable().await.unwrap();
            ours.try_read(&mut buffer)
        };
        match race2(woken, sleep(HANG_NS)).await {
            Either::First(read) => assert_eq!(read.unwrap(), Some(5)),
            Either::Second(_) => panic!("no wake came for the next bytes"),
        }
    })
    .unwrap();
}
