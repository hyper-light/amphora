//! Readiness waits whose arms the driver makes inside its next wait (kqueue on macOS: the arm's
//! `EV_ADD | EV_ONESHOT` rides in the wait's own `kevent` call) wake every waiter: both directions of a
//! stream at once, through writes that block mid-frame and a half-close, and descriptors closed and their
//! numbers reused at once; a refusal of one direction's registration refuses that direction alone. Each
//! test runs under a hang guard ([`HANG_NS`]), so a lost wake fails it instead of stalling the suite.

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

use std::collections::HashSet;
use std::future::Future;
use std::path::PathBuf;
use std::pin::pin;
use std::task::Poll;

use hyper_rt::RtError;
use hyper_rt::combine::join2;
use hyper_rt::driver::{Completion, Driver, DriverKind, Kick};
use hyper_rt::futures::{sleep, within, yield_now};
use hyper_rt::interests::Readiness;
use hyper_rt::local::{LocalListener, LocalStream};
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::tcp::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};

/// Shape: the hang guard every test runs under, nanoseconds: past fifteen times this file's whole run
/// (0.33 s for its five tests in a debug build on an M-series Mac, measured 2026-12-05), so it ends a
/// lost wake, never a slow run.
const HANG_NS: u64 = 5_000_000_000;

/// Runs `work` to its end on `rt` under the hang guard: its output, or a failure naming the hang.
fn guarded<T: 'static>(rt: &mut LocalRuntime, work: impl Future<Output = T> + 'static) -> T {
    rt.block_on(within(HANG_NS, work))
        .unwrap()
        .unwrap()
        .expect("the work ended before the hang guard")
}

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
    guarded(&mut rt, async {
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
    });
}

/// A socket file of this test's own under `~/.cache` (Cargo's test scratch directory without a home; on
/// Windows its temporary directory, as `tests/local.rs`), short enough for `sun_path` (104 bytes on macOS,
/// 108 on Windows), removed when dropped.
struct SocketFile(PathBuf);

impl SocketFile {
    fn new(name: &str) -> SocketFile {
        let base = if cfg!(windows) {
            std::env::temp_dir()
        } else {
            std::env::var_os("HOME").map_or_else(
                || PathBuf::from(env!("CARGO_TARGET_TMPDIR")),
                |home| PathBuf::from(home).join(".cache"),
            )
        };
        std::fs::create_dir_all(&base).unwrap();
        let path = base.join(format!("hrt-{}-{name}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        SocketFile(path)
    }
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Do: the same exchange over a local stream through its awaiting `read` and `write`, each end sending
/// 16 MiB (far past a local stream's buffer) while reading, then half-closing. Expect: every byte in
/// order at each end, end of stream at each, and on Linux and macOS writes the buffer took short of their
/// frame (it was full, so the run is not vacuous). Windows took 16 MiB a write at a time without a short
/// write (CI run 39015895080, `tests/local.rs`).
#[test]
fn a_local_stream_carries_both_directions_at_once_to_their_ends() {
    /// Sends `BURST` bytes, then shuts its half: how many writes the buffer took short of what they offered.
    async fn send(stream: &LocalStream, side: u8) -> usize {
        let frame: Vec<u8> = (0..64 * 1024).map(|at| byte(side, at)).collect();
        let mut sent = 0;
        let mut short = 0;
        while sent < BURST {
            let from = sent % frame.len();
            let upto = frame.len().min(from + (BURST - sent));
            let taken = stream.write(&frame[from..upto]).await.unwrap();
            if taken < upto - from {
                short += 1;
            }
            sent += taken;
        }
        stream.shutdown(Shutdown::Write).unwrap();
        short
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
    let file = SocketFile::new("both-ways");
    let at = file.0.clone();
    let mut rt = LocalRuntime::new(&config()).unwrap();
    guarded(&mut rt, async move {
        let listener = LocalListener::bind(&at, 4).unwrap();
        let ours = LocalStream::connect(&at).await.unwrap();
        let theirs = listener.accept().await.unwrap();
        let ((our_short, our_got), (their_short, their_got)) = join2(
            join2(send(&ours, 1), receive(&ours, 2)),
            join2(send(&theirs, 2), receive(&theirs, 1)),
        )
        .await;
        assert_eq!(our_got, BURST);
        assert_eq!(their_got, BURST);
        if cfg!(not(windows)) {
            assert!(our_short + their_short > 0, "a write found its buffer full");
        }
    });
}

/// Polls `future` until its wait is registered with the shard and armed in its driver, then drops it: a
/// read that waited and was abandoned. The first poll asks for the wait; the yield lets the loop apply it
/// (`Shard::apply` runs after every poll, arming the driver), and the second poll finds it still waiting.
async fn arm_then_drop(future: impl Future) {
    let mut future = pin!(future);
    let first = std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx).is_pending())).await;
    assert!(first, "the read waits: nothing was sent yet");
    yield_now().await;
    let still = std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx).is_pending())).await;
    assert!(still, "the armed read still waits when abandoned");
}

/// Do: round after round, open a TCP pair whose descriptors take the numbers the last round's closed
/// ones left, arm a read wait on it and abandon it, then exchange a request and a reply naming the
/// round, and close both ends. Expect: each round's reader wakes for its own round's bytes, none for
/// another's, and rounds did reuse a number an earlier round closed (the run is not vacuous).
#[test]
fn descriptors_closed_and_their_numbers_reused_at_once_take_only_their_own_wakes() {
    /// Shape: rounds of open, abandon, exchange and close.
    const ROUNDS: u32 = 200;
    let mut rt = LocalRuntime::new(&config()).unwrap();
    let reused = guarded(&mut rt, async {
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 4).unwrap();
        let mut closed: HashSet<i32> = HashSet::new();
        let mut reused = 0;
        for round in 0..ROUNDS {
            let ours = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let theirs = listener.accept().await.unwrap();
            let numbers = [ours.readiness_handle(), theirs.readiness_handle()];
            reused += numbers
                .iter()
                .filter(|number| closed.contains(number))
                .count();
            let mut scratch = [0u8; 4];
            arm_then_drop(theirs.read(&mut scratch)).await;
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
            closed.extend(numbers);
        }
        reused
    });
    assert!(
        reused > 0,
        "a round's stream took a number an earlier round closed"
    );
    assert_eq!(
        rt.counters().interests_refused,
        0,
        "no registration refused"
    );
}

/// Do: round after round, on one TCP stream, wait for readability and writability at once while both
/// hold (the peer sent a byte; the send buffer has room), so one wait reports both; read the byte, then
/// close both ends and let the loop wait on its driver once more. Expect: both waits end each round, and
/// no registration is ever refused: nothing is armed again for a direction that fired in the same wait,
/// to outlive its descriptor (REV-1000X-HYPER-RT P1 2, path 2A).
#[test]
fn both_directions_firing_in_one_wait_leave_nothing_armed_past_close() {
    /// Shape: rounds of open, both waits, close.
    const ROUNDS: u32 = 16;
    /// Shape: the sleep that makes the loop wait on its driver after a close, nanoseconds.
    const SETTLE_NS: u64 = 1_000_000;
    let mut rt = LocalRuntime::new(&config()).unwrap();
    guarded(&mut rt, async {
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 4).unwrap();
        for _ in 0..ROUNDS {
            let ours = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let theirs = listener.accept().await.unwrap();
            ours.write_all(b"x").await.unwrap();
            let (read, write) = join2(theirs.readable(), theirs.writable()).await;
            read.unwrap();
            write.unwrap();
            let mut byte = [0u8; 1];
            assert_eq!(theirs.read(&mut byte).await.unwrap(), 1);
            drop(ours);
            drop(theirs);
            sleep(SETTLE_NS).await.unwrap();
        }
    });
    assert_eq!(
        rt.counters().interests_refused,
        0,
        "no registration refused"
    );
}

/// Format: the one handle [`SplitDriver`] serves, a driver's own name for it, never an OS descriptor.
const HANDLE: i32 = 7;

/// A driver whose one handle, armed for both directions, reports in one completion its readability fired
/// and its writability's registration refused with `EINVAL` (22), hand-packed as a driver packs it
/// ([`hyper_rt::interests::HandleNews`]): -(22 << 4 | write 0b10 << 2 | read 0b01).
struct SplitDriver {
    armed: Readiness,
    tag: u64,
    told: bool,
}

impl Driver for SplitDriver {
    fn kind(&self) -> DriverKind {
        DriverKind::Simulation
    }
    fn kick_handle(&self) -> Kick {
        Kick::None
    }
    fn now_ns(&self) -> u64 {
        0
    }
    fn wait(&mut self, _timeout: Option<u64>, out: &mut Vec<Completion>) -> Result<(), RtError> {
        if !self.told && self.armed == Readiness::READ.union(Readiness::WRITE) {
            self.told = true;
            out.push(Completion {
                user_data: self.tag,
                result: -(22 << 4 | 0b10 << 2 | 0b01),
            });
        }
        Ok(())
    }
    fn submit_nop(&mut self, _word: u64) -> Result<(), RtError> {
        Ok(())
    }
    fn arm(&mut self, raw: i32, want: Readiness, tag: u64) -> Result<(), RtError> {
        if raw != HANDLE {
            return Err(RtError::BadConfig {
                what: "the split driver's one handle",
            });
        }
        self.armed = want;
        self.tag = tag;
        Ok(())
    }
    fn has_pending(&self) -> bool {
        !self.told && self.armed == Readiness::READ.union(Readiness::WRITE)
    }
}

/// Do: wait on one handle's readability and writability at once, through a driver that reports in one
/// completion readability fired and writability's registration refused (`EINVAL`). Expect: the read
/// wait ends ready and the write wait alone is refused with that code: a refused filter refuses its
/// direction, never the other's waiter (REV-1000X-HYPER-RT P2 6).
#[test]
fn a_refused_direction_refuses_its_own_waiters_alone() {
    let mut rt = LocalRuntime::with_driver(
        &config(),
        Box::new(|_kick| {
            Ok(Box::new(SplitDriver {
                armed: Readiness::NONE,
                tag: 0,
                told: false,
            }) as Box<dyn Driver>)
        }),
        Kick::None,
    )
    .unwrap();
    let (read, write) = guarded(&mut rt, async {
        join2(
            hyper_rt::readiness::readable(HANDLE),
            hyper_rt::readiness::writable(HANDLE),
        )
        .await
    });
    assert_eq!(read, Ok(()), "readability fired");
    assert_eq!(
        write,
        Err(RtError::DriverRefused {
            call: "readiness registration",
            code: Some(22),
        }),
        "writability alone refused"
    );
}
