//! Comprehensive end-to-end tests for the strict-eligibility, event-driven PostgreSQL 19
//! autocommit `INSERT` coalescer (W4-D3b; requirements: `AC-T1.1.1`, `AC-T1.3.1`, `AC-T1.4.1`,
//! `AC-MB.1.2`, `T-PG.9.1`, `T-PG.9.3`, `T-PG.10.2`, `T-PG.15.1`):
//! 1. 64 concurrent live TCP clients (32 Simple Query + 32 Extended Query) coalescing 640 real
//!    `F_FULLFSYNC` autocommit inserts into far fewer durable commits with 100% reopen durability.
//! 2. 512 concurrent `Executor` sessions coalesced into 2 durable commits with mixed valid +
//!    invalid rows (`23505` intra-wave & pre-existing duplicates, `23502` NOT NULL, `23514` CHECK,
//!    `23503` FK): arrival-order savepoint binary split commits all valid clients in strict order
//!    and delivers exact PG 19 SQLSTATEs ONLY to offending clients.
//! 3. Live TCP mixed valid/invalid wave across Simple & Extended clients verifying exact wire
//!    framing (`BindComplete` + `ErrorResponse` + `ReadyForQuery('I')`).
//! 4. Strict fail-closed exclusions: explicit `BEGIN`/`ROLLBACK`, `Block::Failed` (`25P02`),
//!    multi-statement Simple Query (`Block::Implicit`), `ON CONFLICT DO UPDATE`/`DO NOTHING`,
//!    `RETURNING`, `INSERT ... SELECT`, omitted volatile/sequence `DEFAULT`s, row triggers,
//!    role/`search_path` isolation, non-default startup GUCs, and GUC-sensitive types.
//! 5. Tight `Memory::Budget` (`Use::Queues`) returns typed `53200` with zero leaked budget bytes.
//! 6. Single-client zero-timer immediate dispatch + anti-starvation FIFO fairness for concurrent
//!    non-coalesced `SELECT` / `UPDATE` / `BEGIN ... COMMIT` sessions.
//! 7. `W4-D3a` non-cancellable `WaitCommit` (`lock_timeout` never cancels in-flight coalesced
//!    commit), `RowTaken` fallback preserving real `55P03` lock timeout without blocking peer
//!    clients in the wave, and mid-wave client disconnect cleanup with zero leaked charges.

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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, OnceLock, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use amphora::memory::{Budget, Reading, Readings, Use};
use amphora::postgres::coalesce::{Coalescer, CoalescerStats};
use amphora::postgres::execute::{Committer, Database, SessionRole};
use amphora::postgres::listener::{Listener, StoredRoles};
use amphora::postgres::scram;
use amphora::postgres::session::{Flow, Statements};
use amphora::postgres::wire;
use amphora_engine::{ConnectOpts, Connection, PlatformIO, PostgresDialect};
use hmac::{Hmac, Mac};
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::tcp::{Ipv4Addr, TcpListener};
use sha2::{Digest, Sha256};

const PASSWORD: &str = "pencil";
const SALT: &[u8] = b"0123456789abcdef";
const GUARD_TIMEOUT: Duration = Duration::from_secs(20);
const PEER_IO_TIMEOUT: Duration = Duration::from_secs(3);

struct FixedLimit(u64);

impl Readings for FixedLimit {
    fn read(&self) -> Reading {
        Reading {
            limit: Some(self.0),
            resident: None,
        }
    }
}

fn runtime_config(max_connections: usize) -> RuntimeConfig {
    let tasks = max_connections.saturating_mul(2).saturating_add(16).max(64);
    RuntimeConfig {
        shards: 1,
        tasks_per_shard: tasks,
        timers_per_shard: tasks,
        interests_per_shard: tasks,
        ring_entries: tasks.next_power_of_two(),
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
        let verifier = format!(
            "SCRAM-SHA-256${}:{}${}:{}",
            scram::DEFAULT_ITERATIONS,
            scram::base64_encode(SALT),
            scram::base64_encode(&stored_key),
            scram::base64_encode(&server_key)
        );
        format!("ada {verifier} superuser\nalice {verifier}\nbob {verifier}\n")
    });
    StoredRoles::parse(line).unwrap()
}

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
    coalescer: Coalescer,
    budget: Arc<Budget>,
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
        let budget = Budget::new(Box::new(FixedLimit(limit)));
        let server_budget = Arc::clone(&budget);
        let thread = thread::Builder::new()
            .name("pg-coalesce-test-server".to_owned())
            .spawn(move || {
                let db = Database::open(
                    &db_path,
                    amphora_engine::storage::versioned::memory::machine(),
                )
                .unwrap();
                let mut listener =
                    Listener::new(stored_roles(), db, server_budget, max_connections).unwrap();
                if let Some(committer) = committer {
                    listener = listener.with_committer(committer);
                }
                let coalescer = listener.coalescer().clone();
                let backlog = u32::try_from(max_connections.saturating_mul(2).max(16)).unwrap();
                let mut rt = LocalRuntime::new(&runtime_config(max_connections)).unwrap();
                rt.block_on(async move {
                    let tcp =
                        TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), backlog)
                            .unwrap();
                    let addr = tcp.local_addr().unwrap();
                    ready_tx.send((addr, coalescer)).unwrap();
                    hyper_rt::futures::spawn_detached(async move {
                        let _ = Rc::new(listener).serve(tcp).await;
                    })
                    .unwrap();
                    ShutdownFuture(shutdown_worker).await;
                })
                .unwrap();
            })
            .unwrap();
        let (addr, coalescer) = ready_rx.recv_timeout(GUARD_TIMEOUT).unwrap();
        Self {
            addr,
            coalescer,
            budget,
            shutdown,
            thread: Some(thread),
        }
    }

    fn stats(&self) -> CoalescerStats {
        self.coalescer.stats()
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

enum CommitAction {
    Hold {
        entered: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
        finished: Option<mpsc::Sender<()>>,
    },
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

fn startup_packet_with(user: &str, options: &[(&str, &str)]) -> Vec<u8> {
    let mut body = wire::PROTOCOL_3_2.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(user.as_bytes());
    body.push(0);
    body.extend_from_slice(b"database\0");
    body.extend_from_slice(user.as_bytes());
    body.push(0);
    for (k, v) in options {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut p = u32::try_from(body.len() + 4)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    p.extend_from_slice(&body);
    p
}

fn parse_msg(statement: &str, sql: &str) -> Vec<u8> {
    let mut parse = statement.as_bytes().to_vec();
    parse.push(0);
    parse.extend_from_slice(sql.as_bytes());
    parse.extend_from_slice(&[0, 0, 0]);
    frontend(b'P', &parse)
}

fn bind_exec_sync(statement: &str, params: &[Option<&str>]) -> Vec<u8> {
    let count = |n: usize| u16::try_from(n).unwrap().to_be_bytes();
    let mut bind = vec![0]; // unnamed portal
    bind.extend_from_slice(statement.as_bytes());
    bind.push(0);
    bind.extend_from_slice(&count(0)); // parameter formats
    bind.extend_from_slice(&count(params.len()));
    for param in params {
        match param {
            None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(text) => {
                bind.extend_from_slice(&i32::try_from(text.len()).unwrap().to_be_bytes());
                bind.extend_from_slice(text.as_bytes());
            }
        }
    }
    bind.extend_from_slice(&count(0)); // result formats
    let mut out = frontend(b'B', &bind);
    out.extend(frontend(b'E', &[0, 0, 0, 0, 0]));
    out.extend(frontend(b'S', b""));
    out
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

fn data_row_single_text(body: &[u8]) -> String {
    assert_eq!(&body[..2], &1i16.to_be_bytes());
    let len = usize::try_from(i32::from_be_bytes(body[2..6].try_into().unwrap())).unwrap();
    String::from_utf8(body[6..6 + len].to_vec()).unwrap()
}

fn decode_wire_frames(mut bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut frames = Vec::new();
    while !bytes.is_empty() {
        let len = usize::try_from(u32::from_be_bytes(bytes[1..5].try_into().unwrap())).unwrap();
        frames.push((bytes[0], bytes[5..=len].to_vec()));
        bytes = &bytes[len + 1..];
    }
    frames
}

struct PgClient {
    stream: StdTcpStream,
    held: Vec<u8>,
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
        self.log_in_as("ada", &[]);
    }

    fn log_in_as(&mut self, user: &str, options: &[(&str, &str)]) {
        self.send(&startup_packet_with(user, options));
        let (tag, body) = self.recv().unwrap();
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
                (b'S' | b'K', _) => {}
                (b'Z', body) => {
                    assert_eq!(body, b"I");
                    break;
                }
                other => panic!("unexpected login message {other:?}"),
            }
        }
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

    fn close(mut self) {
        let _ = self.stream.write_all(&frontend(b'X', b""));
        let _ = self.try_recv();
    }
}

struct WakeSignal(mpsc::Sender<()>);

impl Wake for WakeSignal {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
}

fn open_engine_conn(path: &str) -> (Arc<amphora_engine::Database>, Arc<Connection>) {
    let db = amphora_engine::Database::open_file(
        Arc::new(PlatformIO::new().unwrap()),
        path,
        Arc::new(PostgresDialect::new()),
    )
    .unwrap();
    let conn = db
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();
    (db, conn)
}

/// 1. 64 concurrent live TCP clients (32 Simple Query + 32 Extended Query) running 10 rounds each
///    (640 durable autocommit inserts) against the production `Listener::new` (real `F_FULLFSYNC`):
///    proves real commit coalescing (`waves_committed << rows_committed`), 100% reopen durability,
///    and zero leaked `Use::Queues` budget bytes.
#[test]
fn concurrent_64_tcp_clients_coalesce_simple_and_extended_with_reopen_durability() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("tcp64.db").to_str().unwrap().to_owned();
    let server = ServerHandle::start(db_path.clone(), u64::MAX, 64, None);

    {
        let mut setup = PgClient::connect(server.addr, GUARD_TIMEOUT);
        setup.log_in();
        let created = setup.query("CREATE TABLE ledger(id int NOT NULL, v int NOT NULL)");
        assert_eq!(created[0], (b'C', b"CREATE TABLE\0".to_vec()));
        let pk = setup.query("ALTER TABLE ledger ADD PRIMARY KEY (id)");
        assert_eq!(pk[0], (b'C', b"ALTER TABLE\0".to_vec()));
        setup.close();
    }

    const CLIENTS: usize = 64;
    const EXT_ROUNDS: usize = 10;
    const MIXED_ROUNDS: usize = 4;
    let addr = server.addr;

    // Phase A: 64 concurrent live TCP Extended Query clients (Parse once, Bind+Execute+Sync × 10
    // = 640 real F_FULLFSYNC inserts) proving strong live commit coalescing.
    {
        let barrier = Arc::new(Barrier::new(CLIENTS));
        let mut handles = Vec::with_capacity(CLIENTS);
        for client_id in 0..CLIENTS {
            let start = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                let mut client = PgClient::connect(addr, GUARD_TIMEOUT);
                client.log_in();
                let mut prepare = parse_msg("ins", "INSERT INTO ledger(id, v) VALUES ($1, $2)");
                prepare.extend(frontend(b'S', b""));
                client.send(&prepare);
                let prep = client.read_until_ready();
                assert_eq!(prep, vec![(b'1', Vec::new()), (b'Z', b"I".to_vec())]);
                start.wait();
                for round in 0..EXT_ROUNDS {
                    let id = client_id * EXT_ROUNDS + round + 1;
                    let v = id * 7;
                    let id_s = id.to_string();
                    let v_s = v.to_string();
                    client.send(&bind_exec_sync("ins", &[Some(&id_s), Some(&v_s)]));
                    let ans = client.read_until_ready();
                    assert_eq!(
                        ans,
                        vec![
                            (b'2', Vec::new()),
                            (b'C', b"INSERT 0 1\0".to_vec()),
                            (b'Z', b"I".to_vec()),
                        ],
                        "extended client {client_id} round {round}"
                    );
                }
                client.close();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }

    let ext_stats = server.stats();
    let ext_inserts = u64::try_from(CLIENTS * EXT_ROUNDS).unwrap();
    eprintln!(
        "64-client live TCP Extended coalescing: rows_committed={}, waves_committed={}, ratio={:.2}x",
        ext_stats.rows_committed,
        ext_stats.waves_committed,
        ext_stats.rows_committed as f64 / ext_stats.waves_committed.max(1) as f64
    );
    assert_eq!(ext_stats.rows_committed, ext_inserts);
    assert!(
        ext_stats.waves_committed < ext_inserts / 2,
        "expected strong live Extended coalescing reduction (waves << inserts), got {ext_stats:?}"
    );

    // Phase B: 64 concurrent live TCP clients mixing 32 Simple Query + 32 Extended Query clients
    // into the exact same table (256 more real F_FULLFSYNC inserts).
    let base_id = CLIENTS * EXT_ROUNDS;
    {
        let barrier = Arc::new(Barrier::new(CLIENTS));
        let mut handles = Vec::with_capacity(CLIENTS);
        for client_id in 0..CLIENTS {
            let start = Arc::clone(&barrier);
            let extended = client_id % 2 == 1;
            handles.push(thread::spawn(move || {
                let mut client = PgClient::connect(addr, GUARD_TIMEOUT);
                client.log_in();
                if extended {
                    let mut prepare = parse_msg("ins", "INSERT INTO ledger(id, v) VALUES ($1, $2)");
                    prepare.extend(frontend(b'S', b""));
                    client.send(&prepare);
                    let prep = client.read_until_ready();
                    assert_eq!(prep, vec![(b'1', Vec::new()), (b'Z', b"I".to_vec())]);
                }
                start.wait();
                for round in 0..MIXED_ROUNDS {
                    let id = base_id + client_id * MIXED_ROUNDS + round + 1;
                    let v = id * 7;
                    if extended {
                        let id_s = id.to_string();
                        let v_s = v.to_string();
                        client.send(&bind_exec_sync("ins", &[Some(&id_s), Some(&v_s)]));
                        let ans = client.read_until_ready();
                        assert_eq!(
                            ans,
                            vec![
                                (b'2', Vec::new()),
                                (b'C', b"INSERT 0 1\0".to_vec()),
                                (b'Z', b"I".to_vec()),
                            ]
                        );
                    } else {
                        let ans =
                            client.query(&format!("INSERT INTO ledger(id, v) VALUES ({id}, {v})"));
                        assert_eq!(
                            ans,
                            vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
                        );
                    }
                }
                client.close();
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }

    let stats = server.stats();
    let total_inserts = u64::try_from(CLIENTS * (EXT_ROUNDS + MIXED_ROUNDS)).unwrap();
    eprintln!(
        "64-client live TCP total (Extended + Mixed): rows_committed={}, waves_committed={}, ratio={:.2}x",
        stats.rows_committed,
        stats.waves_committed,
        stats.rows_committed as f64 / stats.waves_committed.max(1) as f64
    );
    assert_eq!(
        stats.rows_committed, total_inserts,
        "every eligible insert should flow through coalescer: {stats:?}"
    );
    assert!(
        stats.waves_committed < total_inserts / 2,
        "expected strong coalescing commit reduction (waves << inserts), got {stats:?}"
    );
    assert_eq!(
        server.budget.held(Use::Queues),
        0,
        "zero leaked Use::Queues bytes after all clients finished"
    );
    server.stop();

    // Reopen from disk and verify 100% durability of all 640 rows.
    let reopened = ServerHandle::start(db_path, u64::MAX, 4, None);
    let mut verifier = PgClient::connect(reopened.addr, GUARD_TIMEOUT);
    verifier.log_in();
    let count = verifier.query("SELECT count(*) FROM ledger");
    assert_eq!(data_row_single_text(&count[1].1), total_inserts.to_string());
    for sample_id in [1usize, 17, 128, 321, 512, 640] {
        let row = verifier.query(&format!("SELECT v FROM ledger WHERE id = {sample_id}"));
        assert_eq!(data_row_single_text(&row[1].1), (sample_id * 7).to_string());
    }
    verifier.close();
    reopened.stop();
}

/// 2. 512 concurrent `Executor` sessions coalesced into 2 durable commits mixing valid rows +
///    intra-wave duplicate PK (`23505`), pre-existing PK (`23505`), `NOT NULL` (`23502`), and
///    `CHECK` (`23514`), plus a foreign-key (`23503`) binary-split wave: arrival-order savepoint
///    binary split commits all valid clients in strict left-to-right order and delivers exact
///    PostgreSQL 19 SQLSTATEs ONLY to offending clients.
#[test]
fn concurrent_512_sessions_coalesce_and_binary_split_exact_sqlstates() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("split512.db").to_str().unwrap().to_owned();

    // Seed tables with PRIMARY KEY, NOT NULL, CHECK, and FOREIGN KEY via engine DDL.
    {
        let (_edb, conn) = open_engine_conn(&db_path);
        conn.execute("CREATE TABLE items(id INT PRIMARY KEY, v INT NOT NULL CHECK (v > 0))")
            .unwrap();
        conn.execute(
            "CREATE TABLE child_orders(oid INT PRIMARY KEY, item_id INT NOT NULL REFERENCES items(id))",
        )
        .unwrap();
        conn.execute("INSERT INTO items(id, v) VALUES (99999, 1)")
            .unwrap();
    }

    let db = Database::open(
        &db_path,
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    let gate = CommitGate::new();
    let committer = gate.committer(512);
    let budget = Budget::new(Box::new(FixedLimit(u64::MAX)));
    let coalescer = Coalescer::new(&db, committer.clone(), Arc::clone(&budget), 512);
    let role = SessionRole {
        name: "ada",
        superuser: true,
    };

    const TOTAL: usize = 512;
    let mut sessions: Vec<_> = (0..TOTAL)
        .map(|i| {
            db.session(role, "UTC", i32::try_from(i + 1).unwrap())
                .unwrap()
                .charged_to(Arc::clone(&budget))
                .with_committer(committer.clone())
                .with_coalescer(coalescer.clone())
        })
        .collect();

    // Hold Wave 1 (session 0) so sessions 1..512 ALL queue into Wave 2 in strict arrival order.
    let (entered, release, _done) = gate.hold_next();
    let mut outs: Vec<Vec<u8>> = (0..TOTAL).map(|_| Vec::new()).collect();
    assert_eq!(
        sessions[0]
            .simple_query("INSERT INTO items(id, v) VALUES (1, 10)", &mut outs[0])
            .unwrap(),
        Flow::Committing
    );
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();

    // Classify every session 1..512 deterministically.
    enum Expect {
        Ok,
        Err(&'static str),
        ExtErr(&'static str),
    }
    let mut expected = Vec::with_capacity(TOTAL);
    expected.push(Expect::Ok);

    for i in 1..TOTAL {
        if i == 150 || i == 350 {
            // NOT NULL violation via Extended Query NULL parameter inside the EXACT same wave.
            let id_s = (i + 1).to_string();
            let parse = parse_msg("ins", "INSERT INTO items(id, v) VALUES ($1, $2)");
            let p_body = &parse[5..];
            let msg_p = amphora::postgres::extended::Message::read(b'P', p_body).unwrap();
            assert_eq!(
                sessions[i].extended(msg_p, &mut outs[i]).unwrap(),
                Flow::Done
            );
            let bes = bind_exec_sync("ins", &[Some(&id_s), None]);
            let frames = decode_wire_frames(&bes);
            let msg_b = amphora::postgres::extended::Message::read(b'B', &frames[0].1).unwrap();
            assert_eq!(
                sessions[i].extended(msg_b, &mut outs[i]).unwrap(),
                Flow::Done
            );
            let msg_e = amphora::postgres::extended::Message::read(b'E', &frames[1].1).unwrap();
            assert_eq!(
                sessions[i].extended(msg_e, &mut outs[i]).unwrap(),
                Flow::Done
            );
            outs[i].clear();
            assert_eq!(
                sessions[i].sync(&mut outs[i]).unwrap(),
                Flow::Committing,
                "extended NOT NULL session {i} must enter coalescer wave"
            );
            expected.push(Expect::ExtErr("23502"));
            continue;
        }
        let (sql, exp) = if i == 50 {
            // Pre-existing duplicate PK (99999).
            (
                "INSERT INTO items(id, v) VALUES (99999, 77)".to_owned(),
                Expect::Err("23505"),
            )
        } else if i == 100 {
            // Intra-wave duplicate of session 10 (id = 11, which arrived earlier with v = 110).
            (
                "INSERT INTO items(id, v) VALUES (11, 999)".to_owned(),
                Expect::Err("23505"),
            )
        } else if i == 200 || i == 400 {
            // CHECK (v > 0) violation.
            (
                format!("INSERT INTO items(id, v) VALUES ({}, -5)", i + 1),
                Expect::Err("23514"),
            )
        } else if i == 250 {
            // Intra-wave duplicate of session 0's Wave 1 row (id = 1).
            (
                "INSERT INTO items(id, v) VALUES (1, 555)".to_owned(),
                Expect::Err("23505"),
            )
        } else {
            let id = i + 1;
            let v = i64::try_from(id * 10).unwrap();
            (
                format!("INSERT INTO items(id, v) VALUES ({id}, {v})"),
                Expect::Ok,
            )
        };
        assert_eq!(
            sessions[i].simple_query(&sql, &mut outs[i]).unwrap(),
            Flow::Committing,
            "session {i} must enter coalescer wave"
        );
        expected.push(exp);
    }

    // Release Wave 1 so Wave 2 runs its single bulk batch + arrival-order savepoint binary split.
    release.send(()).unwrap();

    // Drive every session to completion via its event-driven Waker.
    for i in 0..TOTAL {
        let (tx, rx) = mpsc::channel();
        let waker: Waker = Arc::new(WakeSignal(tx)).into();
        let mut cx = Context::from_waker(&waker);
        while sessions[i].poll_commit(&mut cx).is_pending() {
            rx.recv_timeout(GUARD_TIMEOUT).unwrap();
        }
        assert_eq!(
            sessions[i].finish_commit(&mut outs[i]).unwrap(),
            Flow::Done,
            "session {i} finish_commit"
        );
        let frames = decode_wire_frames(&outs[i]);
        match &expected[i] {
            Expect::Ok => {
                assert_eq!(
                    frames,
                    vec![(b'C', b"INSERT 0 1\0".to_vec())],
                    "valid session {i} must succeed cleanly"
                );
            }
            Expect::Err(code) => {
                assert_eq!(frames.len(), 1, "error session {i}: {frames:?}");
                assert_eq!(frames[0].0, b'E', "session {i} must get ErrorResponse");
                assert_eq!(
                    sqlstate(&frames[0].1),
                    *code,
                    "session {i} must get exact SQLSTATE {code}"
                );
            }
            Expect::ExtErr(code) => {
                assert_eq!(frames.len(), 2, "extended error session {i}: {frames:?}");
                assert_eq!(
                    frames[0].0, b'2',
                    "extended session {i} emits BindComplete first"
                );
                assert_eq!(frames[1].0, b'E', "session {i} must get ErrorResponse");
                assert_eq!(
                    sqlstate(&frames[1].1),
                    *code,
                    "session {i} must get exact SQLSTATE {code}"
                );
            }
        }
    }

    let stats = coalescer.stats();
    let expected_valid: u64 = expected
        .iter()
        .filter(|e| matches!(e, Expect::Ok))
        .count()
        .try_into()
        .unwrap();
    assert_eq!(
        stats.waves_committed, 2,
        "512 concurrent sessions must coalesce into exactly 2 durable commits: {stats:?}"
    );
    assert_eq!(stats.rows_committed, expected_valid);
    assert_eq!(
        stats.binary_splits, 1,
        "Wave 2 must trigger arrival-order savepoint binary split once: {stats:?}"
    );

    // Also verify FK violation (23503) isolation in a mixed coalesced wave on `child_orders`
    // with `foreign_keys_enabled = true` propagated through `WaveKey` onto the worker connection.
    for s in &sessions[0..4] {
        s.set_foreign_keys_enabled(true);
    }
    let (fk_entered, fk_release, _fk_done) = gate.hold_next();
    let mut fk_outs = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    assert_eq!(
        sessions[0]
            .simple_query(
                "INSERT INTO child_orders(oid, item_id) VALUES (1, 1)",
                &mut fk_outs[0]
            )
            .unwrap(),
        Flow::Committing
    );
    fk_entered.recv_timeout(GUARD_TIMEOUT).unwrap();
    // Session 1 valid FK (item_id = 11), Session 2 invalid FK (item_id = 888888 -> 23503),
    // Session 3 valid FK (item_id = 12).
    assert_eq!(
        sessions[1]
            .simple_query(
                "INSERT INTO child_orders(oid, item_id) VALUES (2, 11)",
                &mut fk_outs[1]
            )
            .unwrap(),
        Flow::Committing
    );
    assert_eq!(
        sessions[2]
            .simple_query(
                "INSERT INTO child_orders(oid, item_id) VALUES (3, 888888)",
                &mut fk_outs[2]
            )
            .unwrap(),
        Flow::Committing
    );
    assert_eq!(
        sessions[3]
            .simple_query(
                "INSERT INTO child_orders(oid, item_id) VALUES (4, 12)",
                &mut fk_outs[3]
            )
            .unwrap(),
        Flow::Committing
    );
    fk_release.send(()).unwrap();
    for idx in 0..4 {
        let (tx, rx) = mpsc::channel();
        let waker: Waker = Arc::new(WakeSignal(tx)).into();
        let mut cx = Context::from_waker(&waker);
        while sessions[idx].poll_commit(&mut cx).is_pending() {
            rx.recv_timeout(GUARD_TIMEOUT).unwrap();
        }
        assert_eq!(
            sessions[idx].finish_commit(&mut fk_outs[idx]).unwrap(),
            Flow::Done
        );
    }
    assert_eq!(
        decode_wire_frames(&fk_outs[0]),
        vec![(b'C', b"INSERT 0 1\0".to_vec())]
    );
    assert_eq!(
        decode_wire_frames(&fk_outs[1]),
        vec![(b'C', b"INSERT 0 1\0".to_vec())]
    );
    let fk_err = decode_wire_frames(&fk_outs[2]);
    assert_eq!(fk_err[0].0, b'E');
    assert_eq!(sqlstate(&fk_err[0].1), "23503");
    assert_eq!(
        decode_wire_frames(&fk_outs[3]),
        vec![(b'C', b"INSERT 0 1\0".to_vec())]
    );

    drop(sessions);
    drop(coalescer);
    drop(committer);
    drop(db);
    assert_eq!(budget.held(Use::Queues), 0);

    // Reopen from disk and verify exact persisted state including strict arrival order on id=11.
    let reopened = ServerHandle::start(db_path, u64::MAX, 4, None);
    let mut verifier = PgClient::connect(reopened.addr, GUARD_TIMEOUT);
    verifier.log_in();
    let count = verifier.query("SELECT count(*) FROM items");
    // +1 for pre-existing seed row (99999, 1).
    assert_eq!(
        data_row_single_text(&count[1].1),
        (expected_valid + 1).to_string()
    );
    // Arrival-order check: session 10 (id=11, v=110) beat session 100 (id=11, v=999).
    let arrival = verifier.query("SELECT v FROM items WHERE id = 11");
    assert_eq!(data_row_single_text(&arrival[1].1), "110");
    // Wave 1 row (id=1, v=10) beat Wave 2 duplicate session 250 (id=1, v=555).
    let w1 = verifier.query("SELECT v FROM items WHERE id = 1");
    assert_eq!(data_row_single_text(&w1[1].1), "10");
    // Child orders persisted exactly 3 valid FK rows.
    let child_cnt = verifier.query("SELECT count(*) FROM child_orders");
    assert_eq!(data_row_single_text(&child_cnt[1].1), "3");
    verifier.close();
    reopened.stop();
}

/// 3. Live TCP mixed valid + invalid Simple and Extended Query clients in the SAME wave verify
///    exact PG 19 wire framing (`BindComplete` before `ErrorResponse` on Extended; no bogus
///    `CommandComplete` on failed inserts) and 100% reopen durability.
#[test]
fn mixed_valid_and_invalid_tcp_clients_in_same_wave_isolate_exact_sqlstates() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("tcp_mixed.db").to_str().unwrap().to_owned();
    {
        let (_edb, conn) = open_engine_conn(&db_path);
        conn.execute("CREATE TABLE items(id INT PRIMARY KEY, v INT NOT NULL CHECK (v > 0))")
            .unwrap();
    }
    let gate = CommitGate::new();
    let server = ServerHandle::start(db_path.clone(), u64::MAX, 24, Some(gate.committer(24)));

    // Wave 1: hold a seed insert so all Wave 2 TCP clients arrive together.
    let (entered, release, _done) = gate.hold_next();
    let mut seed = PgClient::connect(server.addr, GUARD_TIMEOUT);
    seed.log_in();
    seed.send_query("INSERT INTO items(id, v) VALUES (1, 10)");
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();

    // Prepare 6 concurrent TCP clients for Wave 2 (mixing Simple & Extended, valid & invalid).
    let mut c_valid_simple = PgClient::connect(server.addr, GUARD_TIMEOUT);
    c_valid_simple.log_in();
    let mut c_dup_simple = PgClient::connect(server.addr, GUARD_TIMEOUT);
    c_dup_simple.log_in();
    let mut c_null_ext = PgClient::connect(server.addr, GUARD_TIMEOUT);
    c_null_ext.log_in();
    let mut c_chk_ext = PgClient::connect(server.addr, GUARD_TIMEOUT);
    c_chk_ext.log_in();
    let mut c_valid_ext = PgClient::connect(server.addr, GUARD_TIMEOUT);
    c_valid_ext.log_in();
    let mut c_dup_ext = PgClient::connect(server.addr, GUARD_TIMEOUT);
    c_dup_ext.log_in();

    for c in [
        &mut c_null_ext,
        &mut c_chk_ext,
        &mut c_valid_ext,
        &mut c_dup_ext,
    ] {
        let mut p = parse_msg("ins", "INSERT INTO items(id, v) VALUES ($1, $2)");
        p.extend(frontend(b'S', b""));
        c.send(&p);
        assert_eq!(
            c.read_until_ready(),
            vec![(b'1', Vec::new()), (b'Z', b"I".to_vec())]
        );
    }

    // Send all 6 Wave 2 requests concurrently while Wave 1 is held.
    c_valid_simple.send_query("INSERT INTO items(id, v) VALUES (2, 20)");
    c_dup_simple.send_query("INSERT INTO items(id, v) VALUES (1, 99)"); // dup of Wave 1
    c_null_ext.send(&bind_exec_sync("ins", &[Some("3"), None])); // 23502
    c_chk_ext.send(&bind_exec_sync("ins", &[Some("4"), Some("-7")])); // 23514
    c_valid_ext.send(&bind_exec_sync("ins", &[Some("5"), Some("50")])); // valid
    c_dup_ext.send(&bind_exec_sync("ins", &[Some("1"), Some("88")])); // 23505

    // Give the event loop a brief turn to read all 6 loopback frames into Wave 2 by verifying a
    // peer SELECT completes on LocalRuntime after all 6 writes were flushed to kernel sockets.
    let mut probe = PgClient::connect(server.addr, PEER_IO_TIMEOUT);
    probe.log_in();
    assert_eq!(data_row_single_text(&probe.query("SELECT 1")[1].1), "1");
    probe.close();

    release.send(()).unwrap();

    assert_eq!(
        seed.read_until_ready(),
        vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
    );
    assert_eq!(
        c_valid_simple.read_until_ready(),
        vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
    );

    let dup_s = c_dup_simple.read_until_ready();
    assert_eq!(dup_s.len(), 2, "{dup_s:?}");
    assert_eq!(dup_s[0].0, b'E');
    assert_eq!(sqlstate(&dup_s[0].1), "23505");
    assert_eq!(dup_s[1], (b'Z', b"I".to_vec()));

    let null_e = c_null_ext.read_until_ready();
    assert_eq!(null_e.len(), 3, "{null_e:?}");
    assert_eq!(null_e[0].0, b'2');
    assert_eq!(null_e[1].0, b'E');
    assert_eq!(sqlstate(&null_e[1].1), "23502");
    assert_eq!(null_e[2], (b'Z', b"I".to_vec()));

    let chk_e = c_chk_ext.read_until_ready();
    assert_eq!(
        chk_e.len(),
        3,
        "Extended error must emit BindComplete + Error + Z: {chk_e:?}"
    );
    assert_eq!(chk_e[0].0, b'2');
    assert_eq!(chk_e[1].0, b'E');
    assert_eq!(sqlstate(&chk_e[1].1), "23514");
    assert_eq!(chk_e[2], (b'Z', b"I".to_vec()));

    assert_eq!(
        c_valid_ext.read_until_ready(),
        vec![
            (b'2', Vec::new()),
            (b'C', b"INSERT 0 1\0".to_vec()),
            (b'Z', b"I".to_vec()),
        ]
    );

    let dup_e = c_dup_ext.read_until_ready();
    assert_eq!(dup_e.len(), 3, "{dup_e:?}");
    assert_eq!(dup_e[0].0, b'2');
    assert_eq!(dup_e[1].0, b'E');
    assert_eq!(sqlstate(&dup_e[1].1), "23505");
    assert_eq!(dup_e[2], (b'Z', b"I".to_vec()));

    let stats = server.stats();
    assert_eq!(stats.rows_committed, 3);
    assert!(
        stats.waves_committed < 3,
        "valid rows across Simple + Extended clients should coalesce: {stats:?}"
    );
    assert!(stats.binary_splits >= 1, "{stats:?}");

    for c in [
        seed,
        c_valid_simple,
        c_dup_simple,
        c_null_ext,
        c_chk_ext,
        c_valid_ext,
        c_dup_ext,
    ] {
        c.close();
    }
    server.stop();

    // Verify reopened durability.
    let reopened = ServerHandle::start(db_path, u64::MAX, 4, None);
    let mut v = PgClient::connect(reopened.addr, GUARD_TIMEOUT);
    v.log_in();
    assert_eq!(
        data_row_single_text(&v.query("SELECT count(*) FROM items")[1].1),
        "3"
    );
    v.close();
    reopened.stop();
}

/// 4. Strict fail-closed exclusions: every excluded construct bypasses the coalescer completely
///    (`waves_committed` / `rows_committed` unchanged) and preserves exact PG 19 semantics.
#[test]
fn strict_fail_closed_exclusions_preserve_exact_pg19_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir
        .path()
        .join("exclusions.db")
        .to_str()
        .unwrap()
        .to_owned();

    // Create tables with triggers, volatile defaults, and autoincrement directly on engine schema.
    {
        let (_edb, conn) = open_engine_conn(&db_path);
        conn.execute("CREATE TABLE plain_t(id INT PRIMARY KEY, v INT)")
            .unwrap();
        conn.execute("CREATE TABLE trig_t(id INT PRIMARY KEY, v INT)")
            .unwrap();
        conn.execute("CREATE TABLE trig_audit(seen INT)").unwrap();
        conn.execute(
            "CREATE TRIGGER trig_t_ai AFTER INSERT ON trig_t BEGIN INSERT INTO trig_audit(seen) VALUES (NEW.id); END",
        )
        .unwrap();
        conn.execute("CREATE TABLE vol_t(id INT, rnd INT DEFAULT (random()))")
            .unwrap();
        conn.execute("CREATE TABLE autoinc_t(id INTEGER PRIMARY KEY AUTOINCREMENT, v INT)")
            .unwrap();
        conn.execute("CREATE TABLE ts_t(id INT, ts TIMESTAMPTZ)")
            .unwrap();
    }

    let server = ServerHandle::start(db_path, u64::MAX, 16, None);
    let mut client = PgClient::connect(server.addr, GUARD_TIMEOUT);
    client.log_in();

    let stats_before = server.stats();

    // (a) Explicit BEGIN ... INSERT ... COMMIT & ROLLBACK.
    assert_eq!(client.query("BEGIN")[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(
        client.query("INSERT INTO plain_t(id, v) VALUES (1, 10)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    assert_eq!(client.query("COMMIT")[0], (b'C', b"COMMIT\0".to_vec()));
    assert_eq!(client.query("BEGIN")[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(
        client.query("INSERT INTO plain_t(id, v) VALUES (2, 20)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    assert_eq!(client.query("ROLLBACK")[0], (b'C', b"ROLLBACK\0".to_vec()));

    // (b) Block::Failed (25P02).
    assert_eq!(client.query("BEGIN")[0], (b'C', b"BEGIN\0".to_vec()));
    let dup = client.query("INSERT INTO plain_t(id, v) VALUES (1, 99)");
    assert_eq!(sqlstate(&dup[0].1), "23505");
    assert_eq!(dup[1], (b'Z', b"E".to_vec()));
    let aborted = client.query("INSERT INTO plain_t(id, v) VALUES (3, 30)");
    assert_eq!(sqlstate(&aborted[0].1), "25P02");
    assert_eq!(client.query("ROLLBACK")[0], (b'C', b"ROLLBACK\0".to_vec()));

    // (c) Multi-statement Simple Query (Block::Implicit).
    let multi = client.query(
        "INSERT INTO plain_t(id, v) VALUES (4, 40); INSERT INTO plain_t(id, v) VALUES (5, 50)",
    );
    assert_eq!(multi[0], (b'C', b"INSERT 0 1\0".to_vec()));
    assert_eq!(multi[1], (b'C', b"INSERT 0 1\0".to_vec()));
    assert_eq!(multi[2], (b'Z', b"I".to_vec()));

    // (d) ON CONFLICT DO UPDATE / DO NOTHING and RETURNING fail closed to normal path (0A000 in PG19 v1 analysis).
    let on_conf = client
        .query("INSERT INTO plain_t(id, v) VALUES (6, 60) ON CONFLICT (id) DO UPDATE SET v = 61");
    assert_eq!(on_conf[0].0, b'E');
    let ret = client.query("INSERT INTO plain_t(id, v) VALUES (6, 60) RETURNING id");
    assert_eq!(ret[0].0, b'E');

    // (e) INSERT ... SELECT generate_series.
    let ins_sel = client
        .query("INSERT INTO plain_t(id, v) SELECT g, g + 10 FROM generate_series(10, 12) AS g");
    assert_eq!(ins_sel[0], (b'C', b"INSERT 0 3\0".to_vec()));

    // (f) Row trigger table: trigger fires on EVERY insert, coalescer untouched.
    assert_eq!(
        client.query("INSERT INTO trig_t(id, v) VALUES (101, 1)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    assert_eq!(
        client.query("INSERT INTO trig_t(id, v) VALUES (102, 2)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    assert_eq!(
        data_row_single_text(&client.query("SELECT count(*) FROM trig_audit")[1].1),
        "2"
    );

    // (g) Omitted volatile DEFAULT (random()) & AUTOINCREMENT fail closed.
    assert_eq!(
        client.query("INSERT INTO vol_t(id) VALUES (1)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    assert_eq!(
        client.query("INSERT INTO autoinc_t(id, v) VALUES (1, 42)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );

    // (h) GUC-sensitive TIMESTAMPTZ column fails closed.
    assert_eq!(
        client.query("INSERT INTO ts_t(id, ts) VALUES (1, '2026-12-03 00:00:00+00')")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );

    // (i) Non-default GUC startup options (DateStyle / IntervalStyle) fail closed.
    let mut guc_client = PgClient::connect(server.addr, GUARD_TIMEOUT);
    guc_client.log_in_as("ada", &[("DateStyle", "German, DMY")]);
    assert_eq!(
        guc_client.query("INSERT INTO plain_t(id, v) VALUES (20, 200)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    guc_client.close();

    assert_eq!(
        server.stats(),
        stats_before,
        "NONE of the excluded queries may enter the coalescer"
    );

    // (j) Role / search_path isolation: `alice` and `bob` arriving in the same busy window MUST
    //     stay in distinct wave buckets (never coalesced into one wave across roles).
    client.close();
    server.stop();

    let dir2 = tempfile::tempdir().unwrap();
    let db_path2 = dir2.path().join("role_iso.db").to_str().unwrap().to_owned();
    let gate = CommitGate::new();
    let srv2 = ServerHandle::start(db_path2, u64::MAX, 8, Some(gate.committer(8)));
    let mut ada = PgClient::connect(srv2.addr, GUARD_TIMEOUT);
    ada.log_in();
    ada.query("CREATE TABLE shared_t(id INT NOT NULL, v INT)");

    let (entered, release, _done) = gate.hold_next();
    ada.send_query("INSERT INTO shared_t(id, v) VALUES (1, 1)");
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();

    let mut alice = PgClient::connect(srv2.addr, GUARD_TIMEOUT);
    alice.log_in_as("alice", &[]);
    let mut bob = PgClient::connect(srv2.addr, GUARD_TIMEOUT);
    bob.log_in_as("bob", &[]);

    alice.send_query("INSERT INTO shared_t(id, v) VALUES (2, 2)");
    bob.send_query("INSERT INTO shared_t(id, v) VALUES (3, 3)");

    // Ensure LocalRuntime read both requests before releasing Wave 1.
    let mut probe = PgClient::connect(srv2.addr, PEER_IO_TIMEOUT);
    probe.log_in();
    assert_eq!(data_row_single_text(&probe.query("SELECT 1")[1].1), "1");
    probe.close();

    release.send(()).unwrap();
    assert_eq!(ada.read_until_ready()[0], (b'C', b"INSERT 0 1\0".to_vec()));
    assert_eq!(
        alice.read_until_ready()[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );
    assert_eq!(bob.read_until_ready()[0], (b'C', b"INSERT 0 1\0".to_vec()));

    // 3 distinct roles (`ada`, `alice`, `bob`) => 3 separate waves (never mixed!).
    assert_eq!(
        srv2.stats().waves_committed,
        3,
        "distinct effective roles must never coalesce into one wave: {:?}",
        srv2.stats()
    );
    assert_eq!(srv2.stats().rows_committed, 3);
    ada.close();
    alice.close();
    bob.close();
    srv2.stop();
}

/// 5. Tight `Memory::Budget` (`Use::Queues`) pressure returns typed PostgreSQL SQLSTATE `53200`
///    (`out_of_memory`) and leaks ZERO budget bytes after all clients close.
#[test]
fn tight_memory_budget_returns_typed_53200_with_zero_leaked_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("budget.db").to_str().unwrap().to_owned();
    let gate = CommitGate::new();
    // Enough room for 6 connections + ~1 large row in queue, too tight for many simultaneous
    // 16 KiB rows queued in `Use::Queues`.
    let budget_limit = 64 * 1024;
    let server = ServerHandle::start(db_path, budget_limit, 8, Some(gate.committer(8)));

    let mut setup = PgClient::connect(server.addr, GUARD_TIMEOUT);
    setup.log_in();
    assert_eq!(
        setup.query("CREATE TABLE blobs(id INT NOT NULL, body TEXT)")[0],
        (b'C', b"CREATE TABLE\0".to_vec())
    );
    setup.close();

    let (entered, release, _done) = gate.hold_next();
    let mut c0 = PgClient::connect(server.addr, GUARD_TIMEOUT);
    c0.log_in();
    c0.send_query("INSERT INTO blobs(id, body) VALUES (0, 'seed')");
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();

    // Spawn 4 clients pushing 12 KiB payloads while Wave 1 is held; budget must refuse at least
    // one with typed 53200 while letting admitted ones commit cleanly once Wave 1 releases.
    let big = "x".repeat(12 * 1024);
    let mut clients = Vec::new();
    for id in 1..=4 {
        let mut c = PgClient::connect(server.addr, GUARD_TIMEOUT);
        c.log_in();
        c.send_query(&format!(
            "INSERT INTO blobs(id, body) VALUES ({id}, '{big}')"
        ));
        clients.push(c);
    }

    // Drain any immediate 53200 responses or let LocalRuntime process all 4 before releasing.
    let mut probe = PgClient::connect(server.addr, PEER_IO_TIMEOUT);
    probe.log_in();
    assert_eq!(data_row_single_text(&probe.query("SELECT 1")[1].1), "1");
    probe.close();

    release.send(()).unwrap();
    assert_eq!(c0.read_until_ready()[0], (b'C', b"INSERT 0 1\0".to_vec()));
    c0.close();

    let mut saw_53200 = 0usize;
    let mut saw_ok = 0usize;
    for mut c in clients {
        let ans = c.read_until_ready();
        match ans[0].0 {
            b'C' => {
                assert_eq!(ans[0].1, b"INSERT 0 1\0");
                saw_ok += 1;
            }
            b'E' => {
                assert_eq!(sqlstate(&ans[0].1), "53200");
                saw_53200 += 1;
            }
            other => panic!("unexpected frame {other:?}"),
        }
        assert_eq!(ans.last(), Some(&(b'Z', b"I".to_vec())));
        c.close();
    }

    assert!(
        saw_53200 >= 1,
        "expected tight budget to trigger at least one typed 53200 refusal (ok={saw_ok})"
    );
    assert!(
        server.stats().budget_refusals >= 1,
        "expected budget_refusals counter to reflect 53200 refusals: {:?}",
        server.stats()
    );
    assert_eq!(
        server.budget.held(Use::Queues),
        0,
        "zero leaked Use::Queues bytes after 53200 refusals and completions"
    );
    server.stop();
}

/// 6. Single-client zero-timer dispatch + fair non-starvation of concurrent `SELECT` and
///    non-coalesced explicit `BEGIN ... UPDATE ... COMMIT` sessions under coalescer load.
#[test]
fn single_client_zero_timer_wait_and_fair_non_starvation_of_peer_commits_and_selects() {
    // Part 1: Single client through default Listener dispatches every insert immediately (zero timer).
    {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("single.db").to_str().unwrap().to_owned();
        let server = ServerHandle::start(db_path, u64::MAX, 4, None);
        let mut client = PgClient::connect(server.addr, GUARD_TIMEOUT);
        client.log_in();
        client.query("CREATE TABLE solo(id INT NOT NULL, v INT)");

        for i in 1..=20 {
            let ans = client.query(&format!("INSERT INTO solo(id, v) VALUES ({i}, {i})"));
            assert_eq!(
                ans,
                vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
            );
        }
        let stats = server.stats();
        assert_eq!(stats.waves_committed, 20);
        assert_eq!(stats.rows_committed, 20);
        client.close();
        server.stop();
    }

    // Part 2: Fairness on a 1-worker Committer pool (`max_connections` = 1 worker via custom
    // Committer(1)) proving explicit COMMIT queued during Wave 1 runs BEFORE Wave 2, while
    // concurrent SELECTs stay completely unblocked throughout.
    {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("fair.db").to_str().unwrap().to_owned();
        let gate = CommitGate::new();
        // Use a single-worker committer so execution order is 100% deterministic FIFO.
        let committer = gate.committer(1);
        let db = Database::open(
            &db_path,
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let budget = Budget::new(Box::new(FixedLimit(u64::MAX)));
        let coalescer = Coalescer::new(&db, committer.clone(), Arc::clone(&budget), 16);
        let role = SessionRole {
            name: "ada",
            superuser: true,
        };

        let mut setup = db.session(role, "UTC", 1).unwrap();
        setup
            .simple_query("CREATE TABLE t(id INT NOT NULL, v INT)", &mut Vec::new())
            .unwrap();
        setup
            .simple_query("INSERT INTO t(id, v) VALUES (1, 10)", &mut Vec::new())
            .unwrap();

        let mut w1 = db
            .session(role, "UTC", 2)
            .unwrap()
            .with_committer(committer.clone())
            .with_coalescer(coalescer.clone());
        let mut w2 = db
            .session(role, "UTC", 3)
            .unwrap()
            .with_committer(committer.clone())
            .with_coalescer(coalescer.clone());
        let mut explicit = db
            .session(role, "UTC", 4)
            .unwrap()
            .with_committer(committer.clone())
            .with_coalescer(coalescer.clone());
        let mut reader = db.session(role, "UTC", 5).unwrap();

        // Explicit session runs BEGIN + UPDATE (ready to COMMIT).
        assert_eq!(
            explicit.simple_query("BEGIN", &mut Vec::new()).unwrap(),
            Flow::Done
        );
        assert_eq!(
            explicit
                .simple_query("UPDATE t SET v = 99 WHERE id = 1", &mut Vec::new())
                .unwrap(),
            Flow::Done
        );

        // Wave 1 enters the single worker and pauses on gate 1.
        let (e1, r1, _d1) = gate.hold_next();
        let mut out_w1 = Vec::new();
        assert_eq!(
            w1.simple_query("INSERT INTO t(id, v) VALUES (2, 20)", &mut out_w1)
                .unwrap(),
            Flow::Committing
        );
        e1.recv_timeout(GUARD_TIMEOUT).unwrap();

        // While Wave 1 is in flight:
        // 1. Reader SELECT runs completely non-blocking.
        let mut read_out = Vec::new();
        assert_eq!(
            reader
                .simple_query("SELECT v FROM t WHERE id = 1", &mut read_out)
                .unwrap(),
            Flow::Done
        );
        assert_eq!(
            data_row_single_text(&decode_wire_frames(&read_out)[1].1),
            "10"
        );
        // 2. Wave 2 autocommit INSERT queues in coalescer.
        let mut out_w2 = Vec::new();
        assert_eq!(
            w2.simple_query("INSERT INTO t(id, v) VALUES (3, 30)", &mut out_w2)
                .unwrap(),
            Flow::Committing
        );
        // 3. Explicit COMMIT enqueues onto Committer's FIFO queue.
        let mut out_exp = Vec::new();
        assert_eq!(
            explicit.simple_query("COMMIT", &mut out_exp).unwrap(),
            Flow::Committing
        );

        // Gate 2 will catch whichever job runs SECOND after Wave 1 finishes.
        // Because Wave 2's token is re-enqueued at the BACK of Committer's FIFO queue AFTER Wave 1
        // finishes, the explicit COMMIT MUST run BEFORE Wave 2!
        let (e2, r2, _d2) = gate.hold_next();
        r1.send(()).unwrap();
        e2.recv_timeout(GUARD_TIMEOUT).unwrap();

        // Wave 1 is done, and the second commit is held on gate 2: prove Wave 2 has NOT committed
        // yet (explicit COMMIT is what's running on gate 2!).
        assert_eq!(
            coalescer.stats().waves_committed,
            1,
            "Wave 2 must yield to queued explicit COMMIT"
        );
        r2.send(()).unwrap();

        for (sess, out) in [
            (&mut w1, &mut out_w1),
            (&mut explicit, &mut out_exp),
            (&mut w2, &mut out_w2),
        ] {
            let (tx, rx) = mpsc::channel();
            let waker: Waker = Arc::new(WakeSignal(tx)).into();
            let mut cx = Context::from_waker(&waker);
            while sess.poll_commit(&mut cx).is_pending() {
                rx.recv_timeout(GUARD_TIMEOUT).unwrap();
            }
            assert_eq!(sess.finish_commit(out).unwrap(), Flow::Done);
        }
        assert_eq!(coalescer.stats().waves_committed, 2);
        assert_eq!(gate.commits_run(), 3);
    }
}

/// 7. `W4-D3a` non-cancellable `WaitCommit` (`lock_timeout = 1ms` never cancels an in-flight
///    coalesced commit), `RowTaken` fallback preserving real `55P03` lock timeout without blocking
///    peer wave clients, and abrupt mid-wave client disconnects releasing all charges cleanly.
#[test]
fn lock_timeout_row_taken_fallback_and_mid_wave_disconnects_preserve_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("d3a_rt.db").to_str().unwrap().to_owned();
    // Create a rowid-alias primary key table so concurrent uncommitted INSERT on the same key
    // raises real `RowTaken(Some(holder))` in versioned storage (matching `postgres_pipeline_fusion`).
    {
        let (_edb, conn) = open_engine_conn(&db_path);
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INT)")
            .unwrap();
    }
    let gate = CommitGate::new();
    let server = ServerHandle::start(db_path, u64::MAX, 16, Some(gate.committer(16)));

    let mut holder = PgClient::connect(server.addr, GUARD_TIMEOUT);
    holder.log_in();
    let mut waiter = PgClient::connect(server.addr, GUARD_TIMEOUT);
    waiter.log_in();
    let mut peer = PgClient::connect(server.addr, GUARD_TIMEOUT);
    peer.log_in();

    // Part A: `SET lock_timeout = '1ms'` and `SET deadlock_timeout = '1ms'` NEVER cancel a held
    // coalesced commit with `55P03` or `40P01`.
    assert_eq!(
        waiter.query("SET lock_timeout = '1ms'")[0],
        (b'C', b"SET\0".to_vec())
    );
    assert_eq!(
        waiter.query("SET deadlock_timeout = '1ms'")[0],
        (b'C', b"SET\0".to_vec())
    );
    let (entered, release, done) = gate.hold_next();
    waiter.send_query("INSERT INTO t(id, v) VALUES (1, 10)");
    entered.recv_timeout(GUARD_TIMEOUT).unwrap();
    // Prove the commit remains held well past the 1ms lock_timeout/deadlock_timeout window
    // without being cancelled.
    assert!(
        done.recv_timeout(Duration::from_millis(20)).is_err(),
        "held coalesced commit must stay paused until gate release"
    );
    release.send(()).unwrap();
    assert_eq!(
        waiter.read_until_ready(),
        vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
    );

    // Part B: Session `holder` holds an uncommitted PK row (id=2). `waiter` (lock_timeout=20ms,
    // id=2) and `peer` (id=3) enter Wave 2 together behind a held Wave 1 seed (id=4):
    // `peer` (id=3) MUST commit cleanly in Wave 2 while `waiter` (id=2) falls back cleanly to
    // its own connection, enters `Next::Wait`, and hits real `55P03`!
    assert_eq!(
        waiter.query("SET lock_timeout = '20ms'")[0],
        (b'C', b"SET\0".to_vec())
    );
    assert_eq!(holder.query("BEGIN")[0], (b'C', b"BEGIN\0".to_vec()));
    assert_eq!(
        holder.query("INSERT INTO t(id, v) VALUES (2, 20)")[0],
        (b'C', b"INSERT 0 1\0".to_vec())
    );

    let (e_seed, r_seed, _d_seed) = gate.hold_next();
    let mut seed = PgClient::connect(server.addr, GUARD_TIMEOUT);
    seed.log_in();
    seed.send_query("INSERT INTO t(id, v) VALUES (4, 40)");
    e_seed.recv_timeout(GUARD_TIMEOUT).unwrap();

    // Also connect a client that will abruptly disconnect while Queued in Wave 2!
    let mut quitter = PgClient::connect(server.addr, GUARD_TIMEOUT);
    quitter.log_in();

    waiter.send_query("INSERT INTO t(id, v) VALUES (2, 200)");
    peer.send_query("INSERT INTO t(id, v) VALUES (3, 30)");
    quitter.send_query("INSERT INTO t(id, v) VALUES (99, 990)");

    let mut probe = PgClient::connect(server.addr, PEER_IO_TIMEOUT);
    probe.log_in();
    assert_eq!(data_row_single_text(&probe.query("SELECT 1")[1].1), "1");
    probe.close();

    // Abruptly drop `quitter` mid-wave!
    drop(quitter);

    // Release Wave 1 -> Wave 2 commits `peer` (id=3), skips/discards `quitter`, and returns
    // Fallback to `waiter` (id=2) so `waiter` waits on `holder` and times out with 55P03.
    r_seed.send(()).unwrap();
    assert_eq!(
        seed.read_until_ready(),
        vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
    );
    assert_eq!(
        peer.read_until_ready(),
        vec![(b'C', b"INSERT 0 1\0".to_vec()), (b'Z', b"I".to_vec())]
    );
    let wait_ans = waiter.read_until_ready();
    assert_eq!(wait_ans.len(), 2, "{wait_ans:?}");
    assert_eq!(wait_ans[0].0, b'E');
    assert_eq!(
        sqlstate(&wait_ans[0].1),
        "55P03",
        "RowTaken fallback must honor real lock_timeout (55P03)"
    );
    assert_eq!(wait_ans[1], (b'Z', b"I".to_vec()));
    assert!(
        server.stats().fallbacks >= 1,
        "RowTaken must increment fallbacks counter: {:?}",
        server.stats()
    );

    // Commit `holder` and verify rows 1, 2 (v=20), 3 (v=30), 4 (v=40) exist cleanly.
    assert_eq!(holder.query("COMMIT")[0], (b'C', b"COMMIT\0".to_vec()));
    assert_eq!(
        data_row_single_text(&peer.query("SELECT v FROM t WHERE id = 2")[1].1),
        "20"
    );
    assert_eq!(
        data_row_single_text(&peer.query("SELECT v FROM t WHERE id = 3")[1].1),
        "30"
    );

    seed.close();
    holder.close();
    waiter.close();
    peer.close();
    assert_eq!(
        server.budget.held(Use::Queues),
        0,
        "zero leaked Use::Queues bytes after fallbacks and mid-wave disconnect"
    );
    server.stop();
}
