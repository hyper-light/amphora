//! Serving a local socket on every shard (docs/runtime.md §5.3): `local::serve` hands each connection to
//! the shard with the fewest open, under the process-wide budget, and its accept loop ends with the
//! runtime. Every wait runs under a hang guard ([`HANG_NS`]), so a lost connection fails the test instead
//! of stalling the suite.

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

use std::collections::BTreeMap;
use std::io::IoSlice;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::mpsc;
use std::time::Duration;

use hyper_rt::error::RtError;
use hyper_rt::futures::within;
use hyper_rt::local::{LocalListener, LocalStream, serve};
use hyper_rt::runtime::{LocalRuntime, Runtime, RuntimeConfig};
use hyper_rt::tcp::{ConnectionBudget, Shutdown};

fn config(shards: u16) -> RuntimeConfig {
    RuntimeConfig {
        shards,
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

/// A socket path of this test's own, short enough for `sun_path` (104 bytes on macOS), removed when it
/// drops, so a failing test leaves no socket file behind.
struct SocketPath(PathBuf);

impl SocketPath {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("hrt-{}-{name}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }
}

impl Deref for SocketPath {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for SocketPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Shape: the shards serving.
const SHARDS: u16 = 4;
/// Shape: the connections the budget admits, all held open at once: two per shard.
const CONNECTIONS: usize = 8;
/// Shape: the listener's accept queue: every connection, and the one past the budget, may be pending.
const BACKLOG: u32 = 16;
/// Hang guard: how long any one wait may take before the test fails rather than hangs; a step takes
/// microseconds.
const HANG_NS: u64 = 5_000_000_000;

/// Reads exactly `buf.len()` bytes under the hang guard.
async fn read_exact(stream: &LocalStream, buf: &mut [u8]) {
    let mut got = 0;
    while got < buf.len() {
        let n = within(HANG_NS, stream.read(&mut buf[got..]))
            .await
            .unwrap()
            .expect("read within the hang guard")
            .unwrap();
        assert_ne!(n, 0, "the server answered before its end");
        got += n;
    }
}

/// Do (T-T1-RT-LOCAL-SERVE-1): serve a local socket on four shards with a budget of eight and a handler
/// that first names its shard, then echoes; eight clients connect and hold, each sending a request in two
/// slices through one vectored write and reading its echo; a ninth connects past the budget; then the
/// eight close, and the runtime shuts down. Expect: every client named a shard and got its bytes back; all
/// four shards served and none more than ⌈8/4⌉ = 2; the ninth was closed by the server without a handler
/// while the budget and the shard counts stayed at eight; every count back to zero once the handlers
/// dropped their streams; no accept loop stopped while serving; and after the shutdown the path refuses a
/// connection, its accept loop and listener gone.
#[test]
fn local_serve_spreads_echoes_refuses_past_its_budget_and_ends_with_the_runtime() {
    let path = SocketPath::new("serve");
    let rt = Runtime::start(&config(SHARDS)).unwrap();
    let budget = ConnectionBudget::new(u64::try_from(CONNECTIONS).unwrap()).unwrap();
    let (closed_tx, closed_rx) = mpsc::channel::<u16>();
    let serving = serve(
        &rt,
        &path,
        BACKLOG,
        budget.clone(),
        move |stream: LocalStream| {
            let closed = closed_tx.clone();
            async move {
                let shard = hyper_rt::registry::with_current(|context| context.id).unwrap();
                if stream.write_all(&shard.to_le_bytes()).await.is_ok() {
                    let mut buf = [0u8; 64];
                    while let Ok(n @ 1..) = stream.read(&mut buf).await {
                        if stream.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
                drop(stream);
                let _ = closed.send(shard);
            }
        },
    )
    .unwrap();
    assert_eq!(serving.path(), &*path);

    let mut clients = LocalRuntime::new(&config(1)).unwrap();
    let client_path = path.to_path_buf();
    let (streams, by_shard, past_budget) = clients
        .block_on(async move {
            let mut streams = Vec::new();
            let mut by_shard = BTreeMap::<u16, usize>::new();
            for i in 0..CONNECTIONS {
                let stream = within(HANG_NS, LocalStream::connect(&client_path))
                    .await
                    .unwrap()
                    .expect("connected within the hang guard")
                    .unwrap();
                let mut shard = [0u8; 2];
                read_exact(&stream, &mut shard).await;
                *by_shard.entry(u16::from_le_bytes(shard)).or_default() += 1;
                let head = [u8::try_from(i).unwrap(); 3];
                let tail = *b"-echo";
                let slices = [IoSlice::new(&head), IoSlice::new(&tail)];
                let sent = stream.try_write_vectored(&slices).unwrap();
                assert_eq!(sent, Some(head.len() + tail.len()), "one call took both");
                let mut echo = [0u8; 8];
                read_exact(&stream, &mut echo).await;
                assert_eq!(&echo[..3], &head, "the head came back");
                assert_eq!(&echo[3..], &tail, "the tail came back");
                streams.push(stream);
            }
            let extra = within(HANG_NS, LocalStream::connect(&client_path))
                .await
                .unwrap()
                .expect("connected within the hang guard")
                .unwrap();
            let mut byte = [0u8; 1];
            let past_budget = within(HANG_NS, extra.read(&mut byte))
                .await
                .unwrap()
                .expect("closed within the hang guard");
            (streams, by_shard, past_budget)
        })
        .unwrap();

    assert!(
        matches!(past_budget, Ok(0) | Err(_)),
        "the connection past the budget is closed, never served: {past_budget:?}"
    );
    assert_eq!(budget.open(), CONNECTIONS as u64, "the budget holds eight");
    let open: u64 = serving.open().iter().map(|(_, open)| open).sum();
    assert_eq!(open, CONNECTIONS as u64, "every open connection is counted");
    let most = CONNECTIONS.div_ceil(usize::from(SHARDS));
    assert_eq!(
        by_shard.len(),
        usize::from(SHARDS),
        "every shard served: {by_shard:?}"
    );
    assert!(
        by_shard.values().all(|served| *served <= most),
        "no shard above ⌈{CONNECTIONS}/{SHARDS}⌉: {by_shard:?}"
    );

    for stream in &streams {
        stream.shutdown(Shutdown::Write).unwrap();
    }
    drop(streams);
    let mut ended = BTreeMap::<u16, usize>::new();
    for _ in 0..CONNECTIONS {
        let shard = closed_rx
            .recv_timeout(Duration::from_nanos(HANG_NS))
            .expect("every handler ends within the hang guard");
        *ended.entry(shard).or_default() += 1;
    }
    assert_eq!(ended, by_shard, "each handler ended on the shard it served");
    assert_eq!(budget.open(), 0, "every slot came back as its stream dropped");
    assert!(serving.open().iter().all(|(_, open)| *open == 0));
    assert!(serving.ended().is_empty(), "no accept loop stopped");

    rt.shutdown().unwrap();
    let after_shutdown = path.to_path_buf();
    let refused = clients
        .block_on(async move {
            within(HANG_NS, LocalStream::connect(&after_shutdown))
                .await
                .unwrap()
                .expect("answered within the hang guard")
        })
        .unwrap();
    assert!(
        refused.is_err(),
        "after the shutdown nothing listens at the path"
    );
    drop(serving);
}

/// Do (T-T1-RT-LOCAL-SERVE-2): serve a local socket on a runtime of no shards. Expect: refused as a bad
/// configuration before anything binds, so no socket file appears at the path.
#[test]
fn local_serve_on_a_runtime_of_no_shards_is_refused_before_it_binds() {
    let path = SocketPath::new("noshards");
    let rt = Runtime::start(&config(0)).unwrap();
    let served = serve(
        &rt,
        &path,
        BACKLOG,
        ConnectionBudget::new(1).unwrap(),
        |_stream: LocalStream| async {},
    );
    assert!(
        matches!(served, Err(RtError::BadConfig { .. })),
        "refused as a bad configuration: {served:?}"
    );
    assert!(!path.exists(), "nothing was bound at the path");
    rt.shutdown().unwrap();
}

/// Do (T-T1-RT-LOCAL-BUDGET-1): bind a local listener with a budget of one; a first client connects and is
/// accepted and held; a second connects while a task accepts. Expect: the second is closed at once (end
/// of stream or reset), the listener counts one refusal, and the budget holds only the first until it
/// drops.
#[test]
fn a_local_listener_closes_and_counts_a_connection_past_its_budget() {
    let path = SocketPath::new("budget");
    let at = path.to_path_buf();
    let mut rt = LocalRuntime::new(&config(1)).unwrap();
    rt.block_on(async move {
        let budget = ConnectionBudget::new(1).unwrap();
        let listener = Rc::new(
            LocalListener::bind(&at, BACKLOG)
                .unwrap()
                .with_budget(budget.clone()),
        );
        let _first_client = within(HANG_NS, LocalStream::connect(&at))
            .await
            .unwrap()
            .expect("connected within the hang guard")
            .unwrap();
        let first = within(HANG_NS, listener.accept())
            .await
            .unwrap()
            .expect("accepted within the hang guard")
            .unwrap();
        assert_eq!(budget.open(), 1, "the first holds the budget's slot");
        let second = within(HANG_NS, LocalStream::connect(&at))
            .await
            .unwrap()
            .expect("connected within the hang guard")
            .unwrap();
        let acceptor = Rc::clone(&listener);
        hyper_rt::futures::spawn(async move {
            let _ = acceptor.accept().await;
        })
        .unwrap();
        let mut byte = [0u8; 1];
        let ended = within(HANG_NS, second.read(&mut byte))
            .await
            .unwrap()
            .expect("closed within the hang guard");
        assert!(
            matches!(ended, Ok(0) | Err(_)),
            "the connection past the budget is closed, never served: {ended:?}"
        );
        assert_eq!(listener.refused(), 1, "the refusal is counted once");
        assert_eq!(budget.open(), 1, "the budget still holds only the first");
        drop(first);
        assert_eq!(budget.open(), 0, "the slot came back as the first dropped");
    })
    .unwrap();
}

/// Do (T-T1-RT-LOCAL-READ-1): on a connected pair, read without waiting while nothing came; wait for readiness and
/// read what the other end then sent, in two reads and a third; then have the other end close, wait and read
/// again. Expect: nothing to read, the bytes in order, nothing more, and the end.
#[test]
fn a_local_stream_waits_for_readiness_and_reads_without_waiting() {
    let path = SocketPath::new("tryread");
    let at = path.to_path_buf();
    LocalRuntime::new(&config(1))
        .unwrap()
        .block_on(async move {
            let listener = LocalListener::bind(&at, 1).unwrap();
            let client = LocalStream::connect(&at).await.unwrap();
            let served = listener.accept().await.unwrap();
            let mut buf = [0u8; 4];
            assert_eq!(served.try_read(&mut buf).unwrap(), None);
            hyper_rt::futures::spawn(async move {
                client.write_all(b"unread").await.unwrap();
                hyper_rt::futures::sleep(1_000_000).await.unwrap();
                drop(client);
            })
            .unwrap();
            let readable = || async {
                within(HANG_NS, served.readable())
                    .await
                    .unwrap()
                    .expect("ready within the hang guard")
                    .unwrap();
            };
            readable().await;
            assert_eq!(served.try_read(&mut buf).unwrap(), Some(4));
            assert_eq!(&buf, b"unre");
            assert_eq!(served.try_read(&mut buf).unwrap(), Some(2));
            assert_eq!(&buf[..2], b"ad");
            assert_eq!(served.try_read(&mut buf).unwrap(), None);
            // Readiness may be told once more for what was read already.
            loop {
                readable().await;
                match served.try_read(&mut buf).unwrap() {
                    None => {}
                    ended => break assert_eq!(ended, Some(0)),
                }
            }
        })
        .unwrap();
}
