//! TCP on every OS (docs/runtime.md §5.2): IPv6 with vectored reads into the caller's buffers and
//! vectored writes; the stream options read back from the OS; the process-wide connection budget closes
//! a connection past it, counts it, and takes connections again once a slot returns; shared listeners
//! bind one port where the OS spreads connections among them.

// Test harness code: a panic here is a failed test (CLAUDE.md §1).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros,
    clippy::disallowed_methods,
    clippy::missing_panics_doc,
    clippy::cognitive_complexity
)]

use std::io::{IoSlice, IoSliceMut};
use std::sync::mpsc::channel;

use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::tcp::{
    ConnectionBudget, Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, TcpListener, TcpStream,
};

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

/// Shape: the pending connections a test listener queues; the tests make at most three.
const BACKLOG: u32 = 4;
/// Shape: how many 1 ms sleeps a test task waits for another task's answer before it fails: a step
/// takes microseconds, so a second is generous and still ends a broken run.
const ANSWER_SLEEPS: u32 = 1_000;
/// Shape: one sleep of that wait, nanoseconds.
const SLEEP_NS: u64 = 1_000_000;

/// Do: over IPv6 loopback, a client writes eight bytes from two slices in one call and reads the echo
/// into two buffers of its own in one call. Expect: the server saw the bytes in order, and the reply
/// landed split across the client's buffers.
#[test]
fn an_ipv6_stream_reads_and_writes_vectored_into_the_callers_buffers() {
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async {
        let listener =
            TcpListener::bind(SocketAddr::from((Ipv6Addr::LOCALHOST, 0)), BACKLOG).unwrap();
        let addr = listener.local_addr().unwrap();
        assert!(addr.is_ipv6());
        hyper_rt::futures::spawn(async move {
            let stream = listener.accept().await.unwrap();
            assert!(stream.peer_addr().unwrap().is_ipv6());
            let mut request = [0u8; 8];
            let mut got = 0;
            while got < request.len() {
                got += stream.read(&mut request[got..]).await.unwrap();
            }
            stream.write_all(&request).await.unwrap();
            stream.shutdown(Shutdown::Write).unwrap();
        })
        .unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let sent = client
            .write_vectored(&[IoSlice::new(b"abc"), IoSlice::new(b"defgh")])
            .await
            .unwrap();
        assert_eq!(sent, 8, "one call took both slices");
        let (mut head, mut tail) = ([0u8; 3], [0u8; 5]);
        let mut got = 0;
        while got < 8 {
            let n = {
                let (head_rest, tail_rest) = if got < 3 {
                    (&mut head[got..], &mut tail[..])
                } else {
                    (&mut head[3..], &mut tail[got - 3..])
                };
                let mut bufs = [IoSliceMut::new(head_rest), IoSliceMut::new(tail_rest)];
                client.read_vectored(&mut bufs).await.unwrap()
            };
            assert_ne!(n, 0, "the echo ended early");
            got += n;
        }
        assert_eq!(&head, b"abc");
        assert_eq!(&tail, b"defgh");
        let mut end = [0u8; 1];
        assert_eq!(client.read(&mut end).await.unwrap(), 0, "end of stream");
    })
    .unwrap();
}

/// Hang guard: the most bytes the full-buffer half of the next test writes before it fails rather than
/// writes on; loopback's send and receive buffers hold a few MiB.
const FILL_GUARD_BYTES: usize = 1 << 30;

/// Do (T-T1-RT-WRITEV-1): over IPv4 loopback, a client writes two slices with `try_write_vectored` on a
/// fresh connection, then writes one 64 KiB slice after another, never awaiting, while the server reads
/// only the first eight bytes. Expect: the first call took both slices whole (`Some(8)`) and the server
/// read them in order; the later calls take bytes until the kernel's buffers are full, and then the call
/// returns `None` at once instead of waiting.
#[test]
fn try_write_vectored_takes_every_slice_at_once_and_returns_none_when_the_buffer_is_full() {
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async {
        let listener =
            TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), BACKLOG).unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let server = listener.accept().await.unwrap();
        let sent = client
            .try_write_vectored(&[IoSlice::new(b"abc"), IoSlice::new(b"defgh")])
            .unwrap();
        assert_eq!(sent, Some(8), "one call took both slices, without waiting");
        let mut request = [0u8; 8];
        let mut got = 0;
        while got < request.len() {
            let n = server.read(&mut request[got..]).await.unwrap();
            assert_ne!(n, 0, "the request ended early");
            got += n;
        }
        assert_eq!(&request, b"abcdefgh", "the server read them in order");
        let chunk = vec![7u8; 64 * 1024];
        let mut written = 0;
        loop {
            assert!(written < FILL_GUARD_BYTES, "the buffers never filled");
            match client.try_write_vectored(&[IoSlice::new(&chunk)]).unwrap() {
                Some(n) => {
                    assert_ne!(n, 0, "a call that takes nothing reports None");
                    written += n;
                }
                None => break,
            }
        }
        assert!(written > 0, "bytes were taken before the buffers filled");
        drop(server);
    })
    .unwrap();
}

/// Do (T-T1-RT-WRITEV-2): over IPv4 loopback, write no slices with `try_write_vectored`, then with
/// `write_vectored`, then one byte with `write_all`. Expect: both empty writes succeed taking nothing
/// (`Some(0)`, `0`), where macOS's `writev` refuses a call with no buffers (`EINVAL`, writev(2)), and the
/// server reads the byte that follows.
#[test]
fn a_vectored_write_of_no_slices_takes_nothing_and_succeeds() {
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async {
        let listener =
            TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), BACKLOG).unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let server = listener.accept().await.unwrap();
        assert_eq!(
            client.try_write_vectored(&[]).unwrap(),
            Some(0),
            "no slices: nothing taken, no refusal"
        );
        assert_eq!(
            client.write_vectored(&[]).await.unwrap(),
            0,
            "the awaiting write of no slices returns at once"
        );
        client.write_all(b"x").await.unwrap();
        let mut byte = [0u8; 1];
        assert_eq!(server.read(&mut byte).await.unwrap(), 1);
        assert_eq!(&byte, b"x", "the stream carries what follows");
    })
    .unwrap();
}

/// Shape: one slice more than one `sendmsg` or `writev` takes on Linux and macOS (`UIO_MAXIOV` in Linux's
/// uio.h, `IOV_MAX` in macOS's limits.h: 1024).
const PAST_SLICE_LIMIT: usize = 1025;

/// Do (T-T1-RT-WRITEV-3): over IPv4 loopback, a client writes 1025 two-byte slices, each holding its own
/// index, with `try_write_vectored`, then advances past what each call took and writes the rest with
/// `write_vectored`; the server reads every byte. Expect: the first call takes bytes (`Some(n)`, `n > 0`)
/// where the OS refuses that many slices in one call (Linux `EMSGSIZE`, macOS `EINVAL`), and the server
/// reads every slice's bytes once, in order.
#[test]
fn a_vectored_write_past_the_slice_limit_takes_a_prefix_and_the_rest_follows_in_order() {
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async {
        let listener =
            TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), BACKLOG).unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let server = listener.accept().await.unwrap();
        let chunks: Vec<[u8; 2]> = (0..PAST_SLICE_LIMIT)
            .map(|i| u16::try_from(i).unwrap().to_le_bytes())
            .collect();
        let expected = chunks.concat();
        let mut slices: Vec<IoSlice<'_>> = chunks.iter().map(|chunk| IoSlice::new(chunk)).collect();
        let mut rest = &mut slices[..];
        let taken = client
            .try_write_vectored(rest)
            .unwrap()
            .expect("a fresh connection's buffer takes bytes");
        assert!(taken > 0, "the first call took bytes");
        IoSlice::advance_slices(&mut rest, taken);
        let mut written = taken;
        while !rest.is_empty() {
            let n = client.write_vectored(rest).await.unwrap();
            assert_ne!(n, 0, "a write of the rest took nothing");
            IoSlice::advance_slices(&mut rest, n);
            written += n;
        }
        assert_eq!(written, expected.len(), "every byte was taken once");
        let mut got = vec![0u8; expected.len()];
        let mut read = 0;
        while read < got.len() {
            let n = server.read(&mut got[read..]).await.unwrap();
            assert_ne!(n, 0, "the stream ended early");
            read += n;
        }
        assert_eq!(got, expected, "every slice's bytes once, in order");
    })
    .unwrap();
}

/// Do: set the options on a connected stream and read them back from the OS. Expect: `TCP_NODELAY`
/// always; `TCP_NOTSENT_LOWAT` on Linux and macOS (macOS's value is declared in the crate, so a wrong one
/// fails here); the retransmission deadline on all three (macOS keeps whole seconds).
#[test]
fn the_stream_options_read_back() {
    /// Shape: a low-water mark, one write's worth.
    const LOWAT: u32 = 16_384;
    /// Shape: a deadline in whole seconds, so macOS's rounding keeps it exactly.
    const DEADLINE_MS: u32 = 5_000;
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async {
        let listener =
            TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), BACKLOG).unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let server = listener.accept().await.unwrap();
        for stream in [&client, &server] {
            assert!(stream.nodelay().unwrap(), "TCP_NODELAY");
            let offered = stream.set_notsent_lowat(LOWAT).unwrap();
            assert_eq!(offered, cfg!(any(target_os = "linux", target_os = "macos")));
            if offered {
                assert_eq!(stream.notsent_lowat().unwrap(), Some(LOWAT));
            }
            assert!(stream.set_user_timeout(DEADLINE_MS).unwrap());
            assert_eq!(stream.user_timeout_ms().unwrap(), Some(DEADLINE_MS));
        }
    })
    .unwrap();
}

/// Do: a budget of one; a first connection accepted, a second connected, the listener asked for the
/// next. Expect: the second is closed at once (its read ends) and counted; once the first stream drops,
/// its slot returns and a third connection is accepted under the budget.
#[test]
fn a_connection_past_the_budget_is_closed_and_counted_until_a_slot_returns() {
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async {
        let budget = ConnectionBudget::new(1).unwrap();
        let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), BACKLOG)
            .unwrap()
            .with_budget(budget.clone());
        let addr = listener.local_addr().unwrap();
        let _first_client = TcpStream::connect(addr).await.unwrap();
        let first = listener.accept().await.unwrap();
        assert_eq!(budget.open(), 1);
        let second = TcpStream::connect(addr).await.unwrap();
        let (answer, answered) = channel();
        hyper_rt::futures::spawn(async move {
            let third = listener.accept().await.map(|_| ());
            let _ = answer.send((third, listener.refused()));
        })
        .unwrap();
        let mut byte = [0u8; 1];
        let ended = second.read(&mut byte).await;
        assert!(
            matches!(ended, Ok(0) | Err(_)),
            "the refused connection ends: {ended:?}"
        );
        drop(first);
        assert_eq!(budget.open(), 0, "the slot returned with its stream");
        let _third_client = TcpStream::connect(addr).await.unwrap();
        let mut waited = 0;
        let (third, refused) = loop {
            if let Ok(answer) = answered.try_recv() {
                break answer;
            }
            assert!(
                waited < ANSWER_SLEEPS,
                "the third connection was not accepted"
            );
            waited += 1;
            hyper_rt::futures::sleep(SLEEP_NS).await.unwrap();
        };
        third.unwrap();
        assert_eq!(refused, 1, "the second connection was refused, once");
    })
    .unwrap();
}

/// Do: two shared listeners on one port, then a plain one. Expect: the shared ones both bind
/// (`SO_REUSEPORT`), and the plain one is refused the port.
#[cfg(unix)]
#[test]
fn shared_listeners_bind_one_port() {
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async {
        let first =
            TcpListener::bind_shared(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), BACKLOG).unwrap();
        let addr = first.local_addr().unwrap();
        let second = TcpListener::bind_shared(addr, BACKLOG);
        assert!(second.is_ok(), "a second shared listener binds: {second:?}");
        assert!(
            TcpListener::bind(addr, BACKLOG).is_err(),
            "a plain one does not"
        );
    })
    .unwrap();
}
