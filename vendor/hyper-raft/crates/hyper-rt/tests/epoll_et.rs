//! Regression tests for persistent `EPOLLET` socket registration semantics:
//! - Stale `EAGAIN` epoch filtering (Cases A, A2, B, fresh EAGAIN clear, UDP partial drain).
//! - Separation of socket deregistration from wait-slot-bounded `ShardContext::interests`.
//! - Off-shard, cross-shard drop, and cross-shard move reclamation of persistent `EdgeTable` slots.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::cognitive_complexity
)]

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};

use hyper_rt::RtError;
use hyper_rt::combine::{Either, race2};
use hyper_rt::driver::{Clock, Completion, Driver, DriverKind, Kick};
use hyper_rt::futures::{sleep, yield_now};
use hyper_rt::interests::{Readiness, is_socket_tag};
use hyper_rt::registry;
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::tcp::TcpStream;
use hyper_rt::udp::{Ipv4Addr, SocketAddr, UdpSocket};

fn config(interests_per_shard: usize) -> RuntimeConfig {
    RuntimeConfig {
        shards: 1,
        tasks_per_shard: 64,
        timers_per_shard: 64,
        interests_per_shard,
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

#[derive(Default)]
struct EdgeLog {
    clear_calls: Vec<(i32, Readiness, u64)>,
    arm_calls: Vec<(i32, Readiness, u64)>,
    deregister_calls: Vec<(i32, u64)>,
}

type SharedLog = Arc<Mutex<EdgeLog>>;
type SharedInject = Arc<Mutex<Vec<(i32, Readiness)>>>;

/// Public-`Driver`-trait mock modeling Linux persistent `EPOLLET` `EdgeTable` semantics so every
/// host OS exercises the exact `ShardLoop`/`SocketRegistration` contract.
struct EpollEtSimDriver {
    epoch: Instant,
    log: SharedLog,
    /// Maps raw fd -> (socket_gen, cached_ready, wanted, tag)
    entries: HashMap<i32, (u32, Readiness, Readiness, u64)>,
    bound: usize,
    pending: Vec<Completion>,
    inject_edges: SharedInject,
}

impl EpollEtSimDriver {
    fn sock_gen(tag: u64) -> u32 {
        u32::try_from((tag >> 32) & ((1u64 << 30) - 1)).unwrap_or(0)
    }

    fn runtime(interests_per_shard: usize) -> (LocalRuntime, SharedLog, SharedInject) {
        let log = Arc::new(Mutex::new(EdgeLog::default()));
        let inject = Arc::new(Mutex::new(Vec::new()));
        let log_d = Arc::clone(&log);
        let inject_d = Arc::clone(&inject);
        let rt = LocalRuntime::with_driver(
            &config(interests_per_shard),
            Box::new(move |_kick| {
                Ok(Box::new(EpollEtSimDriver {
                    epoch: Instant::now(),
                    log: log_d,
                    entries: HashMap::new(),
                    bound: interests_per_shard,
                    pending: Vec::new(),
                    inject_edges: inject_d,
                }))
            }),
            Kick::None,
        )
        .unwrap();
        (rt, log, inject)
    }
}

impl Driver for EpollEtSimDriver {
    fn kind(&self) -> DriverKind {
        DriverKind::Epoll
    }
    fn kick_handle(&self) -> Kick {
        Kick::None
    }
    fn now_ns(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }
    fn clock(&self) -> Clock {
        Clock::Published
    }
    fn reserve_handles(&mut self, handles: usize) -> Result<(), RtError> {
        self.bound = handles;
        Ok(())
    }
    fn clear_readiness(&mut self, raw: i32, direction: Readiness, tag: u64) {
        self.log
            .lock()
            .unwrap()
            .clear_calls
            .push((raw, direction, tag));
        let sgen = Self::sock_gen(tag);
        if let Some((eg, ready, _, _)) = self.entries.get_mut(&raw)
            && *eg == sgen
        {
            *ready = ready.difference(direction);
        }
    }
    fn arm(&mut self, raw: i32, want: Readiness, tag: u64) -> Result<(), RtError> {
        if let Ok(mut guard) = self.log.lock() {
            guard.arm_calls.push((raw, want, tag));
        }
        if is_socket_tag(tag) && Self::sock_gen(tag) != 0 {
            let sgen = Self::sock_gen(tag);
            if let Some((eg, ready, wanted, etag)) = self.entries.get_mut(&raw) {
                if *eg == sgen {
                    *etag = tag;
                    *wanted = want;
                    let imm = wanted.intersection(*ready);
                    if !imm.is_empty() {
                        *wanted = wanted.difference(imm);
                        self.pending.push(Completion {
                            user_data: tag,
                            result: imm.bits(),
                        });
                    }
                    return Ok(());
                }
                *eg = sgen;
                *ready = Readiness::NONE;
                *wanted = want;
                *etag = tag;
                return Ok(());
            }
            if self.entries.len() >= self.bound {
                return Err(RtError::Capacity {
                    what: "epoll edge handles",
                    bound: self.bound,
                });
            }
            self.entries.insert(raw, (sgen, Readiness::NONE, want, tag));
        }
        Ok(())
    }
    fn disarm(&mut self, raw: i32) {
        if let Some((_, _, wanted, _)) = self.entries.get_mut(&raw) {
            *wanted = Readiness::NONE;
        }
    }
    fn deregister(&mut self, raw: i32, tag: u64) {
        self.log.lock().unwrap().deregister_calls.push((raw, tag));
        let sgen = Self::sock_gen(tag);
        if self
            .entries
            .get(&raw)
            .is_some_and(|(eg, _, _, _)| *eg == sgen)
        {
            self.entries.remove(&raw);
        }
    }
    fn has_pending(&self) -> bool {
        !self.pending.is_empty() || !self.inject_edges.lock().unwrap().is_empty()
    }
    fn wait(&mut self, timeout_ns: Option<u64>, out: &mut Vec<Completion>) -> Result<(), RtError> {
        out.append(&mut self.pending);
        let injected: Vec<_> = match self.inject_edges.lock() {
            Ok(mut guard) => guard.drain(..).collect(),
            Err(_) => Vec::new(),
        };
        for (raw, fired) in injected {
            if let Some((_, ready, wanted, tag)) = self.entries.get_mut(&raw) {
                *ready = ready.union(fired);
                let deliv = wanted.intersection(*ready);
                if !deliv.is_empty() {
                    *wanted = wanted.difference(deliv);
                    out.push(Completion {
                        user_data: *tag,
                        result: deliv.bits(),
                    });
                }
            }
        }
        if out.is_empty()
            && let Some(ns) = timeout_ns
            && ns > 0
        {
            std::thread::sleep(Duration::from_nanos(ns.min(5_000_000)));
        }
        Ok(())
    }
    fn submit_nop(&mut self, _user_data: u64) -> Result<(), RtError> {
        Ok(())
    }
}

async fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
    std::future::poll_fn(|cx| Poll::Ready(std::pin::Pin::new(&mut *fut).poll(cx))).await
}

fn tcp_pair() -> (std::net::TcpStream, TcpStream) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = std::net::TcpStream::connect(addr).unwrap();
    let (accepted, _) = listener.accept().unwrap();
    let stream = TcpStream::from_owned(accepted.into()).unwrap();
    (peer, stream)
}

async fn register_persistent_tcp(stream: &TcpStream) {
    let mut init_ready = Box::pin(stream.readable());
    let _ = poll_once(&mut init_ready).await;
    yield_now().await;
    drop(init_ready);
    yield_now().await;
}

/// EP-1 Cases A, A2, B, and fresh-EAGAIN clear:
/// - Case A: `try_read() -> None` (EAGAIN), intervening `driver.wait()` harvests kernel `EPOLLIN`,
///   then `stream.readable().await` MUST NOT emit a stale `clear_readiness` and MUST return immediately.
/// - Case A2: `let fut = stream.readable()` created right after `EAGAIN`, then intervening `driver.wait()`
///   harvests `EPOLLIN`, then `fut.await` MUST NOT emit a stale `clear_readiness`.
/// - Case B: `try_read() -> None`, partial `try_read() -> Some(4)` in same epoch clears pending `EAGAIN`,
///   then `stream.readable().await` MUST NOT emit `clear_readiness`.
/// - Fresh EAGAIN: `try_read() -> None` immediately followed by `stream.readable().await` (same epoch)
///   DOES emit `clear_readiness` once and parks cleanly.
#[test]
fn ep1_stale_eagain_never_wipes_cached_epollet_edge_and_fresh_eagain_clears() {
    use std::io::Write;
    let (mut rt, log, inject) = EpollEtSimDriver::runtime(32);

    rt.block_on(async move {
        let (mut peer, stream) = tcp_pair();
        let raw = stream.readiness_handle();
        register_persistent_tcp(&stream).await;

        // Case A: EAGAIN -> intervening wait harvests EPOLLIN -> readable().await succeeds immediately.
        let mut buf4 = [0u8; 4];
        assert_eq!(stream.try_read(&mut buf4).unwrap(), None);
        peer.write_all(b"0123456789abcdef").unwrap();
        inject.lock().unwrap().push((raw, Readiness::READ));
        sleep(1_000_000).await.unwrap();
        assert!(inject.lock().unwrap().is_empty());

        let outcome_a = race2(stream.readable(), sleep(150_000_000)).await;
        assert!(
            matches!(outcome_a, Either::First(Ok(()))),
            "Case A hung: {outcome_a:?}"
        );
        assert_eq!(log.lock().unwrap().clear_calls.len(), 0);

        // Drain the 16 bytes so socket is empty again.
        let mut drain = [0u8; 16];
        let mut read_n = 0;
        while read_n < 16 {
            if let Some(n) = stream.try_read(&mut drain[read_n..]).unwrap() {
                read_n += n;
            } else {
                std::thread::sleep(Duration::from_micros(100));
            }
        }
        assert_eq!(&drain, b"0123456789abcdef");

        // Fresh EAGAIN in the same epoch MUST clear cached readiness and park cleanly.
        assert_eq!(stream.try_read(&mut buf4).unwrap(), None);
        let outcome_park = race2(stream.readable(), sleep(20_000_000)).await;
        assert!(
            matches!(outcome_park, Either::Second(Ok(()))),
            "fresh EAGAIN should clear cached readiness and park: {outcome_park:?}"
        );
        assert_eq!(log.lock().unwrap().clear_calls.len(), 1);

        // Case A2: EAGAIN -> future constructed before sleep -> sleep harvests EPOLLIN -> fut.await succeeds.
        assert_eq!(stream.try_read(&mut buf4).unwrap(), None);
        let deferred_fut = stream.readable();
        inject.lock().unwrap().push((raw, Readiness::READ));
        sleep(1_000_000).await.unwrap();
        let outcome_a2 = race2(deferred_fut, sleep(150_000_000)).await;
        assert!(
            matches!(outcome_a2, Either::First(Ok(()))),
            "Case A2 hung: {outcome_a2:?}"
        );
        assert_eq!(log.lock().unwrap().clear_calls.len(), 1);

        // Case B: EAGAIN -> data arrives -> partial try_read returns Some(4) -> readable().await succeeds
        // even without an intervening driver.wait() because Io::Ready cleared pending EAGAIN.
        assert_eq!(stream.try_read(&mut buf4).unwrap(), None);
        peer.write_all(b"ABCDEFGHIJKLMNOP").unwrap();
        let mut got = None;
        for _ in 0..1000 {
            if let Some(n) = stream.try_read(&mut buf4).unwrap() {
                got = Some(n);
                break;
            }
            std::thread::sleep(Duration::from_micros(100));
        }
        assert_eq!(got, Some(4));
        assert_eq!(&buf4, b"ABCD");
        let outcome_b = race2(stream.readable(), sleep(150_000_000)).await;
        assert!(
            matches!(outcome_b, Either::First(Ok(()))),
            "Case B hung with 12 unread bytes: {outcome_b:?}"
        );
        assert_eq!(log.lock().unwrap().clear_calls.len(), 1);
    })
    .unwrap();
}

/// EP-1 UDP partial drain: `try_recv_from -> None (EAGAIN)`, then two datagrams arrive and `try_recv_from`
/// returns `Some(...)` (clearing pending `EAGAIN`), then `readable().await` sees the cached edge immediately.
#[test]
fn ep1_udp_partial_try_recv_from_clears_pending_eagain() {
    let (mut rt, log, inject) = EpollEtSimDriver::runtime(32);
    rt.block_on(async move {
        let rx = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
        let tx = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
        let rx_addr = rx.local_addr().unwrap();
        let raw = rx.readiness_handle();

        // Register persistent entry.
        let mut init_r = Box::pin(rx.readable());
        let _ = poll_once(&mut init_r).await;
        yield_now().await;
        drop(init_r);
        yield_now().await;

        let mut buf = [0u8; 32];
        assert_eq!(rx.try_recv_from(&mut buf).unwrap(), None);
        tx.send_to(b"one", rx_addr).unwrap();
        tx.send_to(b"two", rx_addr).unwrap();
        inject.lock().unwrap().push((raw, Readiness::READ));
        sleep(1_000_000).await.unwrap();

        let (n, _) = rx.try_recv_from(&mut buf).unwrap().unwrap();
        assert_eq!(&buf[..n], b"one");

        let outcome = race2(rx.readable(), sleep(150_000_000)).await;
        assert!(
            matches!(outcome, Either::First(Ok(()))),
            "UDP readable() hung with second datagram queued: {outcome:?}"
        );
        assert_eq!(log.lock().unwrap().clear_calls.len(), 0);
    })
    .unwrap();
}

/// EP-2a: Dropping > `2 * interests_per_shard` armed sockets in a single poll NEVER overflows
/// `ShardContext::interests`, NEVER triggers spurious `RtError::Capacity`, and NEVER drops `Withdraw`
/// or leaks wait slots — verified on BOTH the native OS driver and `DriverKind::Epoll`.
#[test]
fn ep2a_bulk_socket_drop_never_overflows_interests_or_leaks_waits() {
    async fn run_bulk_drop_scenario() {
        let mut socks = Vec::new();
        for _ in 0..40 {
            let s = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
            let mut r = Box::pin(s.readable());
            let _ = poll_once(&mut r).await;
            drop(r);
            yield_now().await;
            socks.push(s);
        }
        let extra = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
        let leaked_sock = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();

        let mut live_ready = Box::pin(leaked_sock.readable());
        let _ = poll_once(&mut live_ready).await;
        yield_now().await;
        assert_eq!(
            registry::with_current(hyper_rt::shard::ShardContext::waits_held),
            Some(1)
        );

        // Drop all 40 sockets in one poll (exceeds interests ring cap = 2 * 16 = 32).
        drop(socks);

        // Arming `extra` in the same poll MUST succeed (Pending, never Capacity).
        let mut extra_ready = Box::pin(extra.readable());
        let extra_poll = poll_once(&mut extra_ready).await;
        assert!(
            matches!(extra_poll, Poll::Pending),
            "expected Poll::Pending, got {extra_poll:?}"
        );
        assert_eq!(
            registry::with_current(hyper_rt::shard::ShardContext::waits_held),
            Some(2)
        );

        // Drop `live_ready` in the same poll -> Withdraw MUST NOT be lost.
        drop(live_ready);
        for _ in 0..3 {
            yield_now().await;
        }
        assert_eq!(
            registry::with_current(hyper_rt::shard::ShardContext::waits_held),
            Some(1),
            "only extra_ready should remain held after live_ready dropped"
        );

        drop(extra_ready);
        for _ in 0..3 {
            yield_now().await;
        }
        assert_eq!(
            registry::with_current(hyper_rt::shard::ShardContext::waits_held),
            Some(0),
            "all wait slots must be reclaimed cleanly"
        );
    }

    // 1. Native host OS driver (kqueue on macOS, epoll on Linux, IOCP on Windows).
    let mut native_rt = LocalRuntime::new(&config(16)).unwrap();
    native_rt.block_on(run_bulk_drop_scenario()).unwrap();

    // 2. Persistent EPOLLET driver (exercises dedicated `deregisters` queue draining before `interests`).
    let (mut epoll_rt, log, _inject) = EpollEtSimDriver::runtime(16);
    epoll_rt.block_on(run_bulk_drop_scenario()).unwrap();
    assert!(
        log.lock().unwrap().deregister_calls.len() >= 40,
        "all 40 dropped persistent sockets must reach driver.deregister"
    );
}

/// EP-2b: Dropping armed sockets on another thread, dropping on another shard, or moving & arming
/// on another shard deterministically routes deregistration back to the owning shard so its
/// persistent `EdgeTable` never leaks slots or hits `RtError::Capacity`.
#[test]
fn ep2b_off_shard_and_cross_shard_drops_reclaim_persistent_edge_entries() {
    // Part 1: Off-shard thread drop.
    let (mut rt0, log0, _inject0) = EpollEtSimDriver::runtime(8);
    rt0.block_on(async move {
        let mut batch = Vec::new();
        for _ in 0..8 {
            let s = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
            let mut r = Box::pin(s.readable());
            let _ = poll_once(&mut r).await;
            yield_now().await;
            drop(r);
            yield_now().await;
            batch.push(s);
        }
        let mut pin_fds = Vec::new();
        for _ in 0..8 {
            pin_fds.push(UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap());
        }
        std::thread::spawn(move || drop(batch)).join().unwrap();
        yield_now().await;

        assert_eq!(
            log0.lock().unwrap().deregister_calls.len(),
            8,
            "all 8 off-shard drops must deregister on Shard 0"
        );
        let mut r = Box::pin(pin_fds[0].readable());
        let _ = poll_once(&mut r).await;
        yield_now().await;
        let res = poll_once(&mut r).await;
        assert!(
            matches!(res, Poll::Pending),
            "fresh socket must arm cleanly after off-shard drops: {res:?}"
        );
    })
    .unwrap();

    // Part 2: Cross-shard drop AND cross-shard re-arm (Shard A -> Shard B).
    let (mut rt_a, log_a, _inject_a) = EpollEtSimDriver::runtime(8);
    let (mut rt_b, log_b, _inject_b) = EpollEtSimDriver::runtime(8);

    let moved_socks: Vec<UdpSocket> = rt_a
        .block_on(async move {
            let mut batch = Vec::new();
            for _ in 0..8 {
                let s = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
                let mut r = Box::pin(s.readable());
                let _ = poll_once(&mut r).await;
                yield_now().await;
                drop(r);
                yield_now().await;
                batch.push(s);
            }
            batch
        })
        .unwrap();

    // On Shard B: re-arm socket 0 (switches owner A -> B), drop sockets 1..8 (deregisters on A).
    rt_b.block_on(async move {
        let mut iter = moved_socks.into_iter();
        let rearmed = iter.next().unwrap();
        let mut r = Box::pin(rearmed.readable());
        let _ = poll_once(&mut r).await;
        yield_now().await;
        drop(r);
        drop(rearmed);
        for s in iter {
            drop(s);
        }
        yield_now().await;
    })
    .unwrap();

    // Shard A processes its foreign deregister inbox and can arm a fresh socket with zero leaks.
    rt_a.block_on(async move {
        yield_now().await;
        assert_eq!(
            log_a.lock().unwrap().deregister_calls.len(),
            8,
            "Shard A must receive deregisters for both re-armed and cross-shard dropped sockets"
        );
        let fresh = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).unwrap();
        let mut r = Box::pin(fresh.readable());
        let _ = poll_once(&mut r).await;
        yield_now().await;
        let res = poll_once(&mut r).await;
        assert!(
            matches!(res, Poll::Pending),
            "Shard A leaked slots: {res:?}"
        );
    })
    .unwrap();
    assert_eq!(
        log_b.lock().unwrap().deregister_calls.len(),
        1,
        "Shard B must deregister the single socket that was re-armed on it"
    );
}
