//! Async non-blocking PostgreSQL `COMMIT` off `LocalRuntime` (W4-D3a):
//! - Peer sessions stay responsive on the single-threaded `LocalRuntime` while another session's
//!   `COMMIT` (explicit `COMMIT`, autocommit `INSERT`, Extended `Sync`, or `COPY`) runs off-thread.
//! - `lock_timeout` (`55P03`) and `deadlock_timeout` (`40P01`) never cancel an in-flight commit.
//! - Multi-statement Simple Queries resume cleanly after mid-query async `COMMIT`; commit errors
//!   emit `ErrorResponse` + accurate `ReadyForQuery` and keep the session usable.
//! - `CancelRequest` and pipelined queries during `WaitCommit` preserve framing and `ReadyForQuery`.
//! - Client disconnect mid-`WaitCommit` cleans up connections, charges, and worker threads cleanly.
//! - Committed rows survive reopen of the database file (`ReadyForQuery` waits for durable commit).

#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

use std::collections::VecDeque;
use std::future::Future;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream as StdTcpStream};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::Duration;

use amphora::memory::{Budget, Reading, Readings};
use amphora::postgres::execute::{Committer, Database};
use amphora::postgres::listener::{Listener, StoredRoles};
use amphora::postgres::scram;
use amphora::postgres::wire;
use amphora_engine::{Connection, LimboError};
use hmac::{Hmac, Mac};
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::tcp::{Ipv4Addr, TcpListener};
use sha2::{Digest, Sha256};

const PASSWORD: &str = "pencil";
const SALT: &[u8] = b"0123456789abcdef";
/// Generous hang-guard timeout so a broken/deadlocked run fails instead of hanging forever.
const GUARD_TIMEOUT: Duration = Duration::from_secs(15);
/// Timeout used by a concurrent peer client to prove the single-threaded event loop is not frozen.
const PEER_IO_TIMEOUT: Duration = Duration::from_secs(2);

struct Limit(u64);

impl Readings for Limit {
    fn read(&self) -> Reading {
        Reading {
            limit: Some(self.0),
            resident: None,
        }
    }
}

fn runtime_config() -> RuntimeConfig {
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

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn salted_password(salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut block = salt.to_vec();
    block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac_sha256(PASSWORD.as_bytes(), &block);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac_sha256(PASSWORD.as_bytes(), &u);
        for (o, x) in out.iter_mut().zip(u) {
            *o ^= x;
        }
    }
    out
}

fn cached_salted_password() -> [u8; 32] {
    static SALTED: OnceLock<[u8; 32]> = OnceLock::new();
    *SALTED.get_or_init(|| salted_password(SALT, scram::DEFAULT_ITERATIONS))
}

fn stored_roles() -> StoredRoles {
    static LINE: OnceLock<String> = OnceLock::new();
    let line = LINE.get_or_init(|| {
        let salted = cached_salted_password();
        let stored_key: [u8; 32] = Sha256::digest(hmac_sha256(&salted, b"Client Key")).into();
        let server_key = hmac_sha256(&salted, b"Server Key");
        format!(
            "ada SCRAM-SHA-256${}:{}${}:{} superuser\n",
            scram::DEFAULT_ITERATIONS,
            scram::base64_encode(SALT),
            scram::base64_encode(&stored_key),
            scram::base64_encode(&server_key)
        )
    });
    StoredRoles::parse(line).unwrap()
}

/// Event-driven shutdown signal that wakes `LocalRuntime` cleanly from any thread.
#[derive(Default)]
struct ShutdownState {
    done: bool,
    waker: Option<Waker>,
}

struct ShutdownFuture(Arc<Mutex<ShutdownState>>);

impl Future for ShutdownFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut guard = self.0.lock().unwrap();
        if guard.done {
            Poll::Ready(())
        } else {
            guard.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

struct ServerHandle {
    addr: SocketAddr,
    shutdown: Arc<Mutex<ShutdownState>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl ServerHandle {
    fn start(
        db_path: String,
        limit: u64,
        max_connections: usize,
        committer: Option<Committer>,
    ) -> Self {
        let (ready_tx, ready_rx) = mpsc::channel();
        let shutdown = Arc::new(Mutex::new(ShutdownState::default()));
        let shutdown_worker = Arc::clone(&shutdown);
        let thread = thread::Builder::new()
            .name("pg-test-server".to_owned())
            .spawn(move || {
                let db = Database::open(
                    &db_path,
                    amphora_engine::storage::versioned::memory::machine(),
                )
                .unwrap();
                let mut listener = Listener::new(
                    stored_roles(),
                    db,
                    Budget::new(Box::new(Limit(limit))),
                    max_connections,
                )
                .unwrap();
                if let Some(committer) = committer {
                    listener = listener.with_committer(committer);
                }
                let mut rt = LocalRuntime::new(&runtime_config()).unwrap();
                rt.block_on(async move {
                    let tcp =
                        TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 16).unwrap();
                    let addr = tcp.local_addr().unwrap();
                    ready_tx.send(addr).unwrap();
                    hyper_rt::futures::spawn_detached(async move {
                        let _ = Rc::new(listener).serve(tcp).await;
                    })
                    .unwrap();
                    ShutdownFuture(shutdown_worker).await;
                })
                .unwrap();
            })
            .unwrap();
        let addr = ready_rx.recv_timeout(GUARD_TIMEOUT).unwrap();
        Self {
            addr,
            shutdown,
            thread: Some(thread),
        }
    }

    fn stop(mut self) {
        self.signal_stop();
    }

    fn signal_stop(&mut self) {
        let waker = {
            let mut guard = self.shutdown.lock().unwrap();
            guard.done = true;
            guard.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        if let Some(handle) = self.thread.take() {
            handle.join().unwrap();
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.signal_stop();
    }
}

/// Deterministic commit gate for integration tests: lets tests hold specific commits or inject
/// typed engine errors without sleeps or polling.
enum CommitAction {
    /// Signal `entered`, wait on `release`, then execute the real `COMMIT` and signal `finished`.
    Hold {
        entered: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
        finished: Option<mpsc::Sender<()>>,
    },
    /// Return a typed engine error instead of committing.
    Fail(fn() -> LimboError),
}

#[derive(Default)]
struct CommitGate {
    actions: Mutex<VecDeque<CommitAction>>,
    commits_run: AtomicUsize,
}

impl CommitGate {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn committer(self: &Arc<Self>, max_connections: usize) -> Committer {
        let gate = Arc::clone(self);
        Committer::with_runner(max_connections, move |conn: &Arc<Connection>| {
            gate.commits_run.fetch_add(1, Ordering::SeqCst);
            let action = gate.actions.lock().unwrap().pop_front();
            match action {
                None => conn.execute("COMMIT"),
                Some(CommitAction::Hold {
                    entered,
                    release,
                    finished,
                }) => {
                    let _ = entered.send(());
                    let _ = release.recv_timeout(GUARD_TIMEOUT);
                    let res = conn.execute("COMMIT");
                    if let Some(done) = finished {
                        let _ = done.send(());
                    }
                    res
                }
                Some(CommitAction::Fail(make_err)) => Err(make_err()),
            }
        })
    }

    fn hold_next(&self) -> (mpsc::Receiver<()>, mpsc::Sender<()>, mpsc::Receiver<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        self.actions.lock().unwrap().push_back(CommitAction::Hold {
            entered: entered_tx,
            release: release_rx,
            finished: Some(done_tx),
        });
        (entered_rx, release_tx, done_rx)
    }

    fn fail_next(&self, make_err: fn() -> LimboError) {
        self.actions
            .lock()
            .unwrap()
            .push_back(CommitAction::Fail(make_err));
    }

    fn commits_run(&self) -> usize {
        self.commits_run.load(Ordering::SeqCst)
    }
}

fn frontend(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend_from_slice(&i32::try_from(body.len() + 4).unwrap().to_be_bytes());
    m.extend_from_slice(body);
    m
}

fn startup_packet() -> Vec<u8> {
    let mut body = wire::PROTOCOL_3_2.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0ada\0database\0ada\0\0");
    let mut p = u32::try_from(body.len() + 4)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    p.extend_from_slice(&body);
    p
}

fn cancel_packet(process_id: i32, key: &[u8]) -> Vec<u8> {
    let mut body = wire::CANCEL_REQUEST_CODE.to_be_bytes().to_vec();
    body.extend_from_slice(&process_id.to_be_bytes());
    body.extend_from_slice(key);
    let mut p = u32::try_from(body.len() + 4)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    p.extend_from_slice(&body);
    p
}

fn extended_stmt(sql: &str, params: &[&str]) -> Vec<u8> {
    let count = |n: usize| u16::try_from(n).unwrap().to_be_bytes();
    let mut parse = vec![0];
    parse.extend_from_slice(sql.as_bytes());
    parse.extend_from_slice(&[0, 0, 0]);
    let mut bind = vec![0, 0, 0, 0];
    bind.extend_from_slice(&count(params.len()));
    for param in params {
        bind.extend_from_slice(&u32::try_from(param.len()).unwrap().to_be_bytes());
        bind.extend_from_slice(param.as_bytes());
    }
    bind.extend_from_slice(&count(0));
    let mut messages = frontend(b'P', &parse);
    messages.extend(frontend(b'B', &bind));
    messages.extend(frontend(b'E', &[0, 0, 0, 0, 0]));
    messages
}

fn error_fields(body: &[u8]) -> Vec<(u8, String)> {
    body.split(|&b| b == 0)
        .filter(|f| !f.is_empty())
        .map(|f| (f[0], String::from_utf8(f[1..].to_vec()).unwrap()))
        .collect()
}

fn sqlstate(body: &[u8]) -> String {
    error_fields(body)
        .into_iter()
        .find(|(c, _)| *c == b'C')
        .unwrap()
        .1
}

/// Blocking TCP PostgreSQL client for deterministic cross-thread concurrency tests.
struct PgClient {
    stream: StdTcpStream,
    held: Vec<u8>,
    process_id: i32,
    cancel_key: Vec<u8>,
}

impl PgClient {
    fn connect(addr: SocketAddr, timeout: Duration) -> Self {
        let stream = StdTcpStream::connect_timeout(&addr, timeout).unwrap();
        stream.set_nodelay(true).unwrap();
        stream.set_read_timeout(Some(timeout)).unwrap();
        stream.set_write_timeout(Some(timeout)).unwrap();
        Self {
            stream,
            held: Vec::new(),
            process_id: 0,
            cancel_key: Vec::new(),
        }
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
    }

    fn try_recv(&mut self) -> std::io::Result<Option<(u8, Vec<u8>)>> {
        loop {
            if self.held.len() >= 5 {
                let len = usize::try_from(u32::from_be_bytes(self.held[1..5].try_into().unwrap()))
                    .unwrap();
                if self.held.len() > len {
                    let message: Vec<u8> = self.held.drain(..=len).collect();
                    return Ok(Some((message[0], message[5..].to_vec())));
                }
            }
            let mut chunk = [0u8; 4096];
            let n = self.stream.read(&mut chunk)?;
            if n == 0 {
                return Ok(None);
            }
            self.held.extend_from_slice(&chunk[..n]);
        }
    }

    fn recv(&mut self) -> Option<(u8, Vec<u8>)> {
        self.try_recv().unwrap()
    }

    fn log_in(&mut self) {
        assert!(self.try_log_in(), "expected login to be admitted");
    }

    /// Returns `false` if refused `53300` (`too_many_connections`), `true` once logged in.
    fn try_log_in(&mut self) -> bool {
        self.send(&startup_packet());
        let (tag, body) = self.recv().unwrap();
        if tag == b'E' && sqlstate(&body) == "53300" {
            return false;
        }
        assert_eq!((tag, &body[..4]), (b'R', &10i32.to_be_bytes()[..]));
        let client_first_bare = "n=,r=rOprNGfwEbeRWgbNEkqO";
        let data = format!("n,,{client_first_bare}");
        let mut initial = scram::MECHANISM.as_bytes().to_vec();
        initial.push(0);
        initial.extend_from_slice(&i32::try_from(data.len()).unwrap().to_be_bytes());
        initial.extend_from_slice(data.as_bytes());
        self.send(&frontend(b'p', &initial));
        let (tag, body) = self.recv().unwrap();
        assert_eq!((tag, &body[..4]), (b'R', &11i32.to_be_bytes()[..]));
        let server_first = String::from_utf8(body[4..].to_vec()).unwrap();
        let attr = |name: &str| {
            server_first
                .split(',')
                .find_map(|a| a.strip_prefix(name))
                .unwrap()
                .to_owned()
        };
        let salt_bytes = scram::base64_decode(attr("s=").as_bytes()).unwrap();
        let iterations: u32 = attr("i=").parse().unwrap();
        let salted = if salt_bytes == SALT && iterations == scram::DEFAULT_ITERATIONS {
            cached_salted_password()
        } else {
            salted_password(&salt_bytes, iterations)
        };
        let client_key = hmac_sha256(&salted, b"Client Key");
        let stored_key: [u8; 32] = Sha256::digest(client_key).into();
        let without_proof = format!("c=biws,r={}", attr("r="));
        let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
        let signature = hmac_sha256(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(signature)
            .map(|(k, s)| k ^ s)
            .collect();
        self.send(&frontend(
            b'p',
            format!("{without_proof},p={}", scram::base64_encode(&proof)).as_bytes(),
        ));
        let (tag, body) = self.recv().unwrap();
        assert_eq!((tag, &body[..4]), (b'R', &12i32.to_be_bytes()[..]));
        let (tag, body) = self.recv().unwrap();
        assert_eq!((tag, body), (b'R', 0i32.to_be_bytes().to_vec()));
        loop {
            match self.recv().unwrap() {
                (b'S', _) => {}
                (b'K', body) => {
                    self.process_id = i32::from_be_bytes(body[..4].try_into().unwrap());
                    self.cancel_key = body[4..].to_vec();
                }
                (b'Z', body) => {
                    assert_eq!(body, b"I");
                    break;
                }
                other => panic!("unexpected login message {other:?}"),
            }
        }
        true
    }

    fn send_query(&mut self, sql: &str) {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.send(&frontend(b'Q', &body));
    }

    fn read_until_ready(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut answer = Vec::new();
        loop {
            let msg = self.recv().expect("connection closed before ReadyForQuery");
            let done = msg.0 == b'Z';
            answer.push(msg);
            if done {
                return answer;
            }
        }
    }

    fn query(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        self.send_query(sql);
        self.read_until_ready()
    }

    fn assert_no_message_yet(&mut self) {
        let old = self.stream.read_timeout().unwrap();
        self.stream
            .set_read_timeout(Some(Duration::from_millis(40)))
            .unwrap();
        let res = self.try_recv();
        self.stream.set_read_timeout(old).unwrap();
        match res {
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            other => panic!("expected no wire message before commit finished, got {other:?}"),
        }
    }
}

fn data_row_single_text(body: &[u8]) -> String {
    assert_eq!(&body[..2], &1i16.to_be_bytes());
    let len = usize::try_from(i32::from_be_bytes(body[2..6].try_into().unwrap())).unwrap();
    String::from_utf8(body[6..6 + len].to_vec()).unwrap()
}

/// Requirement 2 (red-first): While Session A is suspended in a gated commit (explicit `COMMIT`,
/// autocommit `INSERT`, Extended `Sync`, and single-statement `COPY FROM STDIN`), Session B
/// completes multiple `SELECT` and Extended `Parse/Bind/Execute/Sync` queries over real TCP on the
/// SAME single-threaded `LocalRuntime` BEFORE Session A's commit barrier is released.
#[test]
fn concurrent_clients_do_not_freeze_on_local_runtime_during_peer_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir
        .path()
        .join("concurrent.db")
        .to_str()
        .unwrap()
        .to_owned();
    let gate = CommitGate::new();
    let server = ServerHandle::start(db_path, u64::MAX, 8, Some(gate.committer(8)));

    let mut client_a = PgClient::connect(server.addr, GUARD_TIMEOUT);
    client_a.log_in();
    let mut client_b = PgClient::connect(server.addr, PEER_IO_TIMEOUT);
    client_b.log_in();

    let created = client_a.query("CREATE TABLE items(id int NOT NULL, v int)");
    assert_eq!(created[0], (b'C', b"CREATE TABLE\0".to_vec()));
    let seed = client_a.query("INSERT INTO items(id, v) VALUES (1, 100)");
    assert_eq!(seed[0], (b'C', b"INSERT 0 1\0".to_vec()));

    let verify_peer_responsive = |peer: &mut PgClient, expected_v: &str| {
        for _ in 0..3 {
            let rows = peer.query("SELECT v FROM items WHERE id = 1");
            assert_eq!(rows[0].0, b'T');
            assert_eq!(data_row_single_text(&rows[1].1), expected_v);
            assert_eq!(rows[2], (b'C', b"SELECT 1\0".to_vec()));
            assert_eq!(rows[3], (b'Z', b"I".to_vec()));
        }
        let mut ext = extended_stmt("SELECT v FROM items WHERE id = $1", &["1"]);
        ext.extend(frontend(b'S', b""));
        peer.send(&ext);
        let ans = peer.read_until_ready();
        assert_eq!(ans[0].0, b'1');
        assert_eq!(ans[1].0, b'2');
        assert_eq!(data_row_single_text(&ans[2].1), expected_v);
        assert_eq!(ans[3], (b'C', b"SELECT 1\0".to_vec()));
        assert_eq!(ans[4], (b'Z', b"I".to_vec()));
    };

    // Case 1: Explicit BEGIN ... COMMIT.
    assert_eq!(client_a.query("BEGIN")[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(
        client_a.query("INSERT INTO items(id, v) VALUES (2, 200)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    let (entered, release, _done) = gate.hold_next();
    client_a.send_query("COMMIT");
    entered
        .recv_timeout(GUARD_TIMEOUT)
        .expect("explicit COMMIT entered commit runner");
    verify_peer_responsive(&mut client_b, "100");
    client_a.assert_no_message_yet();
    release.send(()).unwrap();
    let ans = client_a.read_until_ready();
    assert_eq!(
        ans,
        vec![(b'C', b"COMMIT\0".to_vec()), (b'Z', b"I".to_vec())]
    );

    // Case 2: Single-statement autocommit INSERT.
    let (entered, release, _done) = gate.hold_next();
    client_a.send_query("INSERT INTO items(id, v) VALUES (3, 300)");
    entered
        .recv_timeout(GUARD_TIMEOUT)
        .expect("autocommit INSERT entered commit runner");
    verify_peer_responsive(&mut client_b, "100");
    client_a.assert_no_message_yet();
    release.send(()).unwrap();
    let ans = client_a.read_until_ready();
    assert_eq!(
        ans,
        vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
    );

    // Case 3: Extended Query Parse/Bind/Execute/Sync.
    let (entered, release, _done) = gate.hold_next();
    let mut batch = extended_stmt("INSERT INTO items(id, v) VALUES ($1, $2)", &["4", "400"]);
    batch.extend(frontend(b'S', b""));
    client_a.send(&batch);
    entered
        .recv_timeout(GUARD_TIMEOUT)
        .expect("Extended Sync entered commit runner");
    verify_peer_responsive(&mut client_b, "100");
    // Parse/Bind/Execute responses (`1`, `2`, `C`) may already be flushed while reading Sync,
    // but `ReadyForQuery` (`Z`) MUST NOT be emitted until the off-thread commit settles.
    let mut pre_commit = Vec::new();
    let old_timeout = client_a.stream.read_timeout().unwrap();
    client_a
        .stream
        .set_read_timeout(Some(Duration::from_millis(40)))
        .unwrap();
    while let Ok(Some(msg)) = client_a.try_recv() {
        assert_ne!(
            msg.0, b'Z',
            "ReadyForQuery must not be sent before Sync commit completes"
        );
        pre_commit.push(msg);
    }
    client_a.stream.set_read_timeout(old_timeout).unwrap();
    release.send(()).unwrap();
    let mut ans = pre_commit;
    ans.extend(client_a.read_until_ready());
    assert_eq!(
        ans,
        vec![
            (b'1', Vec::new()),
            (b'2', Vec::new()),
            (b'C', b"INSERT 0 1\0".to_vec()),
            (b'Z', b"I".to_vec()),
        ]
    );

    // Case 4: Single-statement COPY FROM STDIN.
    let (entered, release, _done) = gate.hold_next();
    client_a.send_query("COPY items(id, v) FROM STDIN");
    assert_eq!(client_a.recv().unwrap().0, b'G');
    client_a.send(&frontend(b'd', b"5\t500\n"));
    client_a.send(&frontend(b'c', b""));
    entered
        .recv_timeout(GUARD_TIMEOUT)
        .expect("COPY FROM STDIN commit entered commit runner");
    verify_peer_responsive(&mut client_b, "100");
    client_a.assert_no_message_yet();
    release.send(()).unwrap();
    let ans = client_a.read_until_ready();
    assert_eq!(
        ans,
        vec![(b'C', b"COPY 1\0".to_vec()), (b'Z', b"I".to_vec())]
    );

    let count = client_b.query("SELECT count(*) FROM items");
    assert_eq!(data_row_single_text(&count[1].1), "5");
    assert!(
        gate.commits_run() >= 6,
        "every write/commit path ran through the off-thread committer: {}",
        gate.commits_run()
    );
    server.stop();
}

/// Requirement 1: `SET lock_timeout = '1ms'` and `SET deadlock_timeout = '1ms'` NEVER cancel an
/// in-flight durable commit with `55P03` or `40P01`. While Session A is suspended in `WaitCommit`,
/// Session B proves `LocalRuntime`'s timer wheel actually ticked past `1ms` by hitting a real
/// `55P03` lock timeout on a contended row lock held by Session C.
#[test]
fn lock_timeout_and_deadlock_timeout_never_cancel_in_flight_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir
        .path()
        .join("lock_timeout.db")
        .to_str()
        .unwrap()
        .to_owned();
    let gate = CommitGate::new();
    let server = ServerHandle::start(db_path, u64::MAX, 8, Some(gate.committer(8)));

    let mut client_a = PgClient::connect(server.addr, GUARD_TIMEOUT);
    client_a.log_in();
    let mut client_b = PgClient::connect(server.addr, GUARD_TIMEOUT);
    client_b.log_in();
    let mut client_c = PgClient::connect(server.addr, GUARD_TIMEOUT);
    client_c.log_in();

    client_a.query("CREATE TABLE items(id int NOT NULL, v int)");
    client_a.query("CREATE TABLE probe(id int NOT NULL, v int)");
    client_a.query("INSERT INTO probe(id, v) VALUES (1, 1)");

    assert_eq!(
        client_a.query("SET lock_timeout = '1ms'")[0],
        (b'C', b"SET\0".to_vec())
    );
    assert_eq!(
        client_a.query("SET deadlock_timeout = '1ms'")[0],
        (b'C', b"SET\0".to_vec())
    );
    assert_eq!(
        client_b.query("SET lock_timeout = '1ms'")[0],
        (b'C', b"SET\0".to_vec())
    );

    // Session C holds a row lock on `probe` so Session B deterministically exercises a real 1ms
    // `lock_timeout` on the exact same `LocalRuntime` timer wheel while Session A is in WaitCommit.
    assert_eq!(client_c.query("BEGIN")[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(
        client_c.query("UPDATE probe SET v = 2 WHERE id = 1")[0],
        (b'C', b"UPDATE 1\0".to_vec())
    );

    let prove_1ms_timer_fired_on_runtime = |peer: &mut PgClient| {
        let ans = peer.query("UPDATE probe SET v = 3 WHERE id = 1");
        assert_eq!(ans[0].0, b'E', "peer lock wait must time out: {ans:?}");
        assert_eq!(sqlstate(&ans[0].1), "55P03");
        assert_eq!(ans[1], (b'Z', b"I".to_vec()));
    };

    // 1. Explicit COMMIT with lock_timeout = 1ms.
    assert_eq!(client_a.query("BEGIN")[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(
        client_a.query("INSERT INTO items(id, v) VALUES (1, 10)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    let (entered, release, _done) = gate.hold_next();
    client_a.send_query("COMMIT");
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();
    prove_1ms_timer_fired_on_runtime(&mut client_b);
    release.send(()).unwrap();
    let ans = client_a.read_until_ready();
    assert_eq!(
        ans,
        vec![(b'C', b"COMMIT\0".to_vec()), (b'Z', b"I".to_vec())]
    );

    // 2. Autocommit INSERT with lock_timeout = 1ms.
    let (entered, release, _done) = gate.hold_next();
    client_a.send_query("INSERT INTO items(id, v) VALUES (2, 20)");
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();
    prove_1ms_timer_fired_on_runtime(&mut client_b);
    release.send(()).unwrap();
    let ans = client_a.read_until_ready();
    assert_eq!(
        ans,
        vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
    );

    // 3. Extended Query Sync with lock_timeout = 1ms.
    let (entered, release, _done) = gate.hold_next();
    let mut batch = extended_stmt("INSERT INTO items(id, v) VALUES ($1, $2)", &["3", "30"]);
    batch.extend(frontend(b'S', b""));
    client_a.send(&batch);
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();
    prove_1ms_timer_fired_on_runtime(&mut client_b);
    release.send(()).unwrap();
    let ans = client_a.read_until_ready();
    assert_eq!(
        ans,
        vec![
            (b'1', Vec::new()),
            (b'2', Vec::new()),
            (b'C', b"INSERT 0 1\0".to_vec()),
            (b'Z', b"I".to_vec()),
        ]
    );

    client_c.query("ROLLBACK");
    let count = client_a.query("SELECT count(*) FROM items");
    assert_eq!(data_row_single_text(&count[1].1), "3");
    server.stop();
}

/// Requirement 3: Extended Query `Sync`, Extended `Execute` of prepared `COMMIT`, multi-statement
/// Simple Queries (`BEGIN; INSERT ...; COMMIT; SELECT ...`), and commit error propagation.
#[test]
fn extended_sync_multi_statement_simple_query_and_commit_errors() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir
        .path()
        .join("multi_and_errors.db")
        .to_str()
        .unwrap()
        .to_owned();
    let gate = CommitGate::new();
    let server = ServerHandle::start(db_path, u64::MAX, 8, Some(gate.committer(8)));

    let mut client = PgClient::connect(server.addr, GUARD_TIMEOUT);
    client.log_in();
    let mut peer = PgClient::connect(server.addr, PEER_IO_TIMEOUT);
    peer.log_in();

    client.query("CREATE TABLE items(id int NOT NULL, v int)");

    // Multi-statement Simple Query with mid-query COMMIT followed by SELECT.
    let (entered, release, _done) = gate.hold_next();
    client.send_query(
        "BEGIN; INSERT INTO items(id, v) VALUES (1, 11); COMMIT; SELECT v FROM items WHERE id = 1",
    );
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();
    // Peer stays unblocked while mid-query COMMIT runs off-thread.
    let peer_check = peer.query("SELECT 1");
    assert_eq!(data_row_single_text(&peer_check[1].1), "1");
    release.send(()).unwrap();
    let ans = client.read_until_ready();
    assert_eq!(ans[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(ans[1], (b'C', b"INSERT 0 1\0".to_vec()));
    assert_eq!(ans[2], (b'C', b"COMMIT\0".to_vec()));
    assert_eq!(ans[3].0, b'T');
    assert_eq!(data_row_single_text(&ans[4].1), "11");
    assert_eq!(ans[5], (b'C', b"SELECT 1\0".to_vec()));
    assert_eq!(ans[6], (b'Z', b"I".to_vec()));

    // Multi-statement Simple Query with COMMIT followed by another write.
    let ans = client
        .query("BEGIN; INSERT INTO items(id, v) VALUES (2, 22); COMMIT; INSERT INTO items(id, v) VALUES (3, 33)");
    assert_eq!(
        ans,
        vec![
            (b'C', b"BEGIN\0".to_vec()),
            (b'C', b"INSERT 0 1\0".to_vec()),
            (b'C', b"COMMIT\0".to_vec()),
            (b'C', b"INSERT 0 1\0".to_vec()),
            (b'Z', b"I".to_vec()),
        ]
    );

    // Extended Execute of a prepared COMMIT inside BEGIN.
    assert_eq!(client.query("BEGIN")[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(
        client.query("INSERT INTO items(id, v) VALUES (4, 44)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    let (entered, release, _done) = gate.hold_next();
    let mut commit_ext = extended_stmt("COMMIT", &[]);
    commit_ext.extend(frontend(b'S', b""));
    client.send(&commit_ext);
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();
    assert_eq!(data_row_single_text(&peer.query("SELECT 2")[1].1), "2");
    release.send(()).unwrap();
    let ans = client.read_until_ready();
    assert_eq!(
        ans,
        vec![
            (b'1', Vec::new()),
            (b'2', Vec::new()),
            (b'C', b"COMMIT\0".to_vec()),
            (b'Z', b"I".to_vec()),
        ]
    );

    // Error propagation 1: explicit COMMIT failure (40001) emits ErrorResponse (no CommandComplete) + Z('I').
    assert_eq!(client.query("BEGIN")[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(
        client.query("INSERT INTO items(id, v) VALUES (10, 100)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    gate.fail_next(|| LimboError::SerializationFailure);
    let ans = client.query("COMMIT");
    assert_eq!(ans.len(), 2, "{ans:?}");
    assert_eq!(ans[0].0, b'E');
    assert_eq!(sqlstate(&ans[0].1), "40001");
    assert_eq!(ans[1], (b'Z', b"I".to_vec()));

    // Error propagation 2: multi-statement COMMIT failure stops before trailing SELECT.
    gate.fail_next(|| LimboError::SerializationFailure);
    let ans = client.query("BEGIN; INSERT INTO items(id, v) VALUES (11, 110); COMMIT; SELECT 999");
    assert_eq!(ans.len(), 4, "{ans:?}");
    assert_eq!(ans[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(ans[1], (b'C', b"INSERT 0 1\0".to_vec()));
    assert_eq!(ans[2].0, b'E');
    assert_eq!(sqlstate(&ans[2].1), "40001");
    assert_eq!(ans[3], (b'Z', b"I".to_vec()));

    // Error propagation 3: autocommit INSERT failure emits ErrorResponse (no CommandComplete) + Z('I').
    gate.fail_next(|| LimboError::InternalError("simulated disk flush failure".to_owned()));
    let ans = client.query("INSERT INTO items(id, v) VALUES (12, 120)");
    assert_eq!(ans.len(), 2, "{ans:?}");
    assert_eq!(ans[0].0, b'E');
    assert_eq!(sqlstate(&ans[0].1), "XX000");
    assert_eq!(ans[1], (b'Z', b"I".to_vec()));

    // Error propagation 4: Extended Sync commit failure emits ErrorResponse + Z('I').
    gate.fail_next(|| LimboError::SerializationFailure);
    let mut ext = extended_stmt("INSERT INTO items(id, v) VALUES ($1, $2)", &["13", "130"]);
    ext.extend(frontend(b'S', b""));
    client.send(&ext);
    let ans = client.read_until_ready();
    assert_eq!(ans.len(), 5, "{ans:?}");
    assert_eq!(ans[0].0, b'1');
    assert_eq!(ans[1].0, b'2');
    assert_eq!(ans[2], (b'C', b"INSERT 0 1\0".to_vec()));
    assert_eq!(ans[3].0, b'E');
    assert_eq!(sqlstate(&ans[3].1), "40001");
    assert_eq!(ans[4], (b'Z', b"I".to_vec()));

    // Session stays completely healthy after all 4 commit failures, and rolled-back rows are absent.
    let count = client.query("SELECT count(*) FROM items");
    assert_eq!(data_row_single_text(&count[1].1), "4");

    // Real engine serialization failure on async COMMIT (ALTER TABLE ADD PRIMARY KEY vs peer INSERT).
    assert_eq!(client.query("BEGIN")[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(
        client.query("ALTER TABLE items ADD PRIMARY KEY (id)")[0],
        (b'C', b"ALTER TABLE\0".to_vec())
    );
    assert_eq!(
        peer.query("INSERT INTO items(id, v) VALUES (5, 55)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    let ans = client.query("COMMIT");
    assert_eq!(ans.len(), 2, "{ans:?}");
    assert_eq!(ans[0].0, b'E');
    assert_eq!(sqlstate(&ans[0].1), "40001");
    assert_eq!(ans[1], (b'Z', b"I".to_vec()));
    let check = client.query("SELECT v FROM items WHERE id = 5");
    assert_eq!(data_row_single_text(&check[1].1), "55");
    server.stop();
}

/// Audit: `CancelRequest` arriving on a separate TCP connection targeting a session in `WaitCommit`,
/// and a pipelined query arriving on the same socket during `WaitCommit`, preserve wire framing and
/// never drop `ReadyForQuery`.
#[test]
fn cancel_request_and_pipelined_query_during_wait_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("cancel.db").to_str().unwrap().to_owned();
    let gate = CommitGate::new();
    let server = ServerHandle::start(db_path, u64::MAX, 8, Some(gate.committer(8)));

    let mut client = PgClient::connect(server.addr, GUARD_TIMEOUT);
    client.log_in();
    assert!(client.process_id > 0);
    assert!(!client.cancel_key.is_empty());

    client.query("CREATE TABLE items(id int NOT NULL, v int)");
    client.query("BEGIN");
    client.query("INSERT INTO items(id, v) VALUES (1, 77)");

    let (entered, release, _done) = gate.hold_next();
    client.send_query("COMMIT");
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();

    // Send a CancelRequest on a new TCP connection while COMMIT is suspended in WaitCommit.
    let mut cancel_conn = StdTcpStream::connect_timeout(&server.addr, PEER_IO_TIMEOUT).unwrap();
    cancel_conn.set_read_timeout(Some(PEER_IO_TIMEOUT)).unwrap();
    cancel_conn
        .write_all(&cancel_packet(client.process_id, &client.cancel_key))
        .unwrap();
    let mut buf = [0u8; 16];
    let n = cancel_conn.read(&mut buf).unwrap();
    assert_eq!(n, 0, "CancelRequest closes with no reply");

    // Pipeline a follow-up query on the same TCP connection while COMMIT is still in flight.
    client.send_query("SELECT v FROM items WHERE id = 1");

    release.send(()).unwrap();
    let first = client.read_until_ready();
    assert_eq!(
        first,
        vec![(b'C', b"COMMIT\0".to_vec()), (b'Z', b"I".to_vec())]
    );
    let second = client.read_until_ready();
    assert_eq!(second[0].0, b'T');
    assert_eq!(data_row_single_text(&second[1].1), "77");
    assert_eq!(second[2], (b'C', b"SELECT 1\0".to_vec()));
    assert_eq!(second[3], (b'Z', b"I".to_vec()));
    server.stop();
}

/// Requirement 4: Dropping a TCP client mid-`WaitCommit` cleans up cleanly (releasing its
/// `max_connections` slot and memory budget `Charge`) with zero panics and zero leaked threads,
/// and the listener keeps serving new connections.
#[test]
fn client_disconnect_mid_commit_cleans_up_and_listener_keeps_serving() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir
        .path()
        .join("disconnect.db")
        .to_str()
        .unwrap()
        .to_owned();
    let gate = CommitGate::new();
    // `max_connections = 1` proves the dropped session's `Live` guard and `Budget` charge are freed.
    let server = ServerHandle::start(db_path, 1 << 20, 1, Some(gate.committer(1)));

    let mut client_a = PgClient::connect(server.addr, GUARD_TIMEOUT);
    client_a.log_in();
    client_a.query("CREATE TABLE items(id int NOT NULL, v int)");
    client_a.query("BEGIN");
    client_a.query("INSERT INTO items(id, v) VALUES (1, 42)");

    let (entered, release, finished) = gate.hold_next();
    client_a.send_query("COMMIT");
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();

    // Drop Client A's TCP socket abruptly while the server is suspended in WaitCommit.
    drop(client_a);

    // Release the commit barrier and wait for the worker to finish.
    release.send(()).unwrap();
    finished.recv_timeout(GUARD_TIMEOUT).unwrap();

    // A brand-new Client B must be admitted by the `max_connections = 1` listener once A's task
    // observes the closed socket and drops its `Live` guard.
    let deadline = std::time::Instant::now() + GUARD_TIMEOUT;
    let mut admitted = false;
    while std::time::Instant::now() < deadline {
        let mut client_b = PgClient::connect(server.addr, GUARD_TIMEOUT);
        if !client_b.try_log_in() {
            // Session A's task is still winding down on the event loop; yield and retry until freed.
            thread::yield_now();
            continue;
        }
        let row = client_b.query("SELECT v FROM items WHERE id = 1");
        assert_eq!(data_row_single_text(&row[1].1), "42");
        let ins = client_b.query("INSERT INTO items(id, v) VALUES (2, 84)");
        assert_eq!(
            ins,
            vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
        );
        // Terminate Client B cleanly so its `max_connections = 1` slot is freed before Client C.
        client_b.send(&frontend(b'X', b""));
        assert_eq!(client_b.recv(), None);
        admitted = true;
        break;
    }
    assert!(
        admitted,
        "listener failed to reclaim max_connections slot after mid-commit disconnect"
    );

    // Also prove dropping the server/runtime while a commit is actively in flight joins cleanly.
    let (entered2, release2, _done2) = gate.hold_next();
    let mut client_c = PgClient::connect(server.addr, GUARD_TIMEOUT);
    client_c.log_in();
    client_c.send_query("INSERT INTO items(id, v) VALUES (3, 99)");
    entered2.recv_timeout(GUARD_TIMEOUT).unwrap();
    let releaser = thread::spawn(move || {
        // Release after triggering server shutdown so Executor::drop races with in-flight commit.
        release2.send(()).unwrap();
    });
    server.stop();
    releaser.join().unwrap();
}

/// Verifies `Wait -> resume -> WaitCommit` and `WaitCommit -> Wait -> WaitCommit` transitions
/// end-to-end over real TCP when a row-lock wait interacts with async commits.
#[test]
fn row_lock_wait_and_async_commit_transitions_preserve_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir
        .path()
        .join("wait_transitions.db")
        .to_str()
        .unwrap()
        .to_owned();
    let gate = CommitGate::new();
    let server = ServerHandle::start(db_path, u64::MAX, 8, Some(gate.committer(8)));

    let mut holder = PgClient::connect(server.addr, GUARD_TIMEOUT);
    holder.log_in();
    let mut waiter = PgClient::connect(server.addr, GUARD_TIMEOUT);
    waiter.log_in();
    let mut peer = PgClient::connect(server.addr, PEER_IO_TIMEOUT);
    peer.log_in();

    holder.query("CREATE TABLE items(id int NOT NULL, v int)");
    holder.query("INSERT INTO items(id, v) VALUES (1, 10)");

    // Holder locks row 1.
    holder.query("BEGIN");
    holder.query("UPDATE items SET v = 20 WHERE id = 1");

    // Waiter runs a multi-statement Simple Query:
    //   1. `BEGIN; INSERT ...; COMMIT` enters WaitCommit first;
    //   2. trailing `UPDATE items SET v = v + 5 WHERE id = 1` hits holder's lock (WaitCommit -> Wait);
    //   3. once holder commits, waiter resumes UPDATE and finishes with async commit (Wait -> WaitCommit).
    let (entered_first, release_first, _done_first) = gate.hold_next();
    waiter.send_query(
        "BEGIN; INSERT INTO items(id, v) VALUES (2, 200); COMMIT; UPDATE items SET v = v + 5 WHERE id = 1",
    );
    entered_first.recv_timeout(GUARD_TIMEOUT).unwrap();
    assert_eq!(
        data_row_single_text(&peer.query("SELECT v FROM items WHERE id = 1")[1].1),
        "10"
    );
    release_first.send(()).unwrap();

    // Now waiter is blocked on holder's row lock; holder commits and wakes waiter.
    assert_eq!(
        holder.query("COMMIT"),
        vec![(b'C', b"COMMIT\0".to_vec()), (b'Z', b"I".to_vec())]
    );
    let waiter_ans = waiter.read_until_ready();
    assert_eq!(
        waiter_ans,
        vec![
            (b'C', b"BEGIN\0".to_vec()),
            (b'C', b"INSERT 0 1\0".to_vec()),
            (b'C', b"COMMIT\0".to_vec()),
            (b'C', b"UPDATE 1\0".to_vec()),
            (b'Z', b"I".to_vec()),
        ]
    );
    assert_eq!(
        data_row_single_text(&peer.query("SELECT v FROM items WHERE id = 1")[1].1),
        "25"
    );
    assert_eq!(
        data_row_single_text(&peer.query("SELECT v FROM items WHERE id = 2")[1].1),
        "200"
    );
    server.stop();
}

/// Requirement 5: Real end-to-end TCP durability using the default production `Listener::new`
/// (real `F_FULLFSYNC`/`fdatasync`): committed rows survive reopen of the database file, and
/// `ReadyForQuery` is never emitted before the commit finishes.
#[test]
fn real_tcp_durability_survives_reopen_and_ready_for_query_waits_for_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir
        .path()
        .join("durability.db")
        .to_str()
        .unwrap()
        .to_owned();

    // Part 1: Default production `Listener::new` (no custom committer) over real TCP.
    {
        let server = ServerHandle::start(db_path.clone(), u64::MAX, 4, None);
        let mut client = PgClient::connect(server.addr, GUARD_TIMEOUT);
        client.log_in();

        assert_eq!(
            client.query("CREATE TABLE ledger(id int NOT NULL, v int)")[0],
            (b'C', b"CREATE TABLE\0".to_vec())
        );
        // Autocommit INSERT.
        assert_eq!(
            client.query("INSERT INTO ledger(id, v) VALUES (1, 10)")[0],
            (b'C', b"INSERT 0 1\0".to_vec())
        );
        // Explicit BEGIN ... COMMIT.
        client.query("BEGIN");
        client.query("INSERT INTO ledger(id, v) VALUES (2, 20)");
        assert_eq!(
            client.query("COMMIT"),
            vec![(b'C', b"COMMIT\0".to_vec()), (b'Z', b"I".to_vec())]
        );
        // Multi-statement Simple Query.
        let multi = client.query(
            "BEGIN; INSERT INTO ledger(id, v) VALUES (3, 30); COMMIT; INSERT INTO ledger(id, v) VALUES (4, 40)",
        );
        assert_eq!(multi.last(), Some(&(b'Z', b"I".to_vec())));
        // Extended Query Parse/Bind/Execute/Sync.
        let mut ext = extended_stmt("INSERT INTO ledger(id, v) VALUES ($1, $2)", &["5", "50"]);
        ext.extend(frontend(b'S', b""));
        client.send(&ext);
        let ans = client.read_until_ready();
        assert_eq!(ans.last(), Some(&(b'Z', b"I".to_vec())));
        // COPY FROM STDIN.
        client.send_query("COPY ledger(id, v) FROM STDIN");
        assert_eq!(client.recv().unwrap().0, b'G');
        client.send(&frontend(b'd', b"6\t60\n"));
        client.send(&frontend(b'c', b""));
        let copy_ans = client.read_until_ready();
        assert_eq!(
            copy_ans,
            vec![(b'C', b"COPY 1\0".to_vec()), (b'Z', b"I".to_vec())]
        );
        client.send(&frontend(b'X', b""));
        assert_eq!(client.recv(), None);
        server.stop();
    }

    // Reopen from disk and verify every single committed row survived.
    {
        let commit_finished = Arc::new(AtomicBool::new(false));
        let finished_flag = Arc::clone(&commit_finished);
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let entered_slot = Mutex::new(Some(entered_tx));
        let release_slot = Mutex::new(Some(release_rx));
        let committer = Committer::with_runner(4, move |conn| {
            if let Some(tx) = entered_slot.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = release_slot.lock().unwrap().take() {
                let _ = rx.recv_timeout(GUARD_TIMEOUT);
            }
            let res = conn.execute("COMMIT");
            finished_flag.store(true, Ordering::SeqCst);
            res
        });

        let server = ServerHandle::start(db_path.clone(), u64::MAX, 4, Some(committer));
        let mut client = PgClient::connect(server.addr, GUARD_TIMEOUT);
        client.log_in();

        let count = client.query("SELECT count(*) FROM ledger");
        assert_eq!(data_row_single_text(&count[1].1), "6");
        for (id, expected) in [
            (1, "10"),
            (2, "20"),
            (3, "30"),
            (4, "40"),
            (5, "50"),
            (6, "60"),
        ] {
            let row = client.query(&format!("SELECT v FROM ledger WHERE id = {id}"));
            assert_eq!(data_row_single_text(&row[1].1), expected);
        }

        // Part 2: Prove ReadyForQuery is never observed before disk commit completes.
        client.send_query("INSERT INTO ledger(id, v) VALUES (7, 70)");
        entered_rx.recv_timeout(GUARD_TIMEOUT).unwrap();
        assert!(!commit_finished.load(Ordering::SeqCst));
        client.assert_no_message_yet();
        release_tx.send(()).unwrap();
        let ans = client.read_until_ready();
        assert!(commit_finished.load(Ordering::SeqCst));
        assert_eq!(
            ans,
            vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
        );
        server.stop();
    }

    // Reopen a second time to verify row 7 also survived disk reopen.
    {
        let server = ServerHandle::start(db_path, u64::MAX, 4, None);
        let mut client = PgClient::connect(server.addr, GUARD_TIMEOUT);
        client.log_in();
        let row = client.query("SELECT v FROM ledger WHERE id = 7");
        assert_eq!(data_row_single_text(&row[1].1), "70");
        server.stop();
    }
}
