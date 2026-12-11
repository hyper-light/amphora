//! What a PostgreSQL session waits for when it writes, over TCP on real versioned storage
//! (docs/design/postgres.md, section 12; AC-T1.1.1, T-PG.10.1).
//! - No commit is answered before the flush that makes it durable: one the disk refuses refuses
//!   every commit that waited on it, coalesced `INSERT`s too, and a server killed at any moment
//!   loses nothing it acknowledged.
//! - Concurrent transactions over a few hot rows lose no update and tear none, and every session
//!   sees a commit once it is acknowledged.
//! - A pipelined client reads its own coalesced `INSERT` before that is durable.
//!
//! The disk's refusal and the kill are a process's, so those scenarios run a server in a re-run of
//! this test binary.
#![cfg(unix)]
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

use std::future::Future;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::Duration;

use amphora::memory::{Budget, Reading, Readings};
use amphora::postgres::execute::Database;
use amphora::postgres::listener::{Listener, StoredRoles};
use amphora::postgres::{scram, wire};
use hmac::{Hmac, Mac};
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::tcp::{Ipv4Addr, TcpListener};
use sha2::{Digest, Sha256};

const PASSWORD: &str = "pencil";
const SALT: &[u8] = b"0123456789abcdef";
/// Ends a run that hangs; no assertion depends on it.
const HANG: Duration = Duration::from_secs(60);
/// Names the database a re-run of this binary serves.
const SERVE: &str = "AMPHORA_TEST_WRITE_WALLS_DB";

struct Unlimited;

impl Readings for Unlimited {
    fn read(&self) -> Reading {
        Reading {
            limit: Some(u64::MAX),
            resident: None,
        }
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn salted_password() -> [u8; 32] {
    static SALTED: OnceLock<[u8; 32]> = OnceLock::new();
    *SALTED.get_or_init(|| {
        let mut block = SALT.to_vec();
        block.extend_from_slice(&1u32.to_be_bytes());
        let mut u = hmac_sha256(PASSWORD.as_bytes(), &block);
        let mut out = u;
        for _ in 1..scram::DEFAULT_ITERATIONS {
            u = hmac_sha256(PASSWORD.as_bytes(), &u);
            for (o, x) in out.iter_mut().zip(u) {
                *o ^= x;
            }
        }
        out
    })
}

fn stored_roles() -> StoredRoles {
    let salted = salted_password();
    let stored_key: [u8; 32] = Sha256::digest(hmac_sha256(&salted, b"Client Key")).into();
    StoredRoles::parse(&format!(
        "ada SCRAM-SHA-256${}:{}${}:{} superuser\n",
        scram::DEFAULT_ITERATIONS,
        scram::base64_encode(SALT),
        scram::base64_encode(&stored_key),
        scram::base64_encode(&hmac_sha256(&salted, b"Server Key"))
    ))
    .unwrap()
}

#[derive(Default)]
struct Stop {
    done: bool,
    waker: Option<Waker>,
}

impl Stop {
    fn end(stop: &Mutex<Self>) {
        let waker = {
            let mut stop = stop.lock().unwrap();
            stop.done = true;
            stop.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

struct Stopped(Arc<Mutex<Stop>>);

impl Future for Stopped {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut stop = self.0.lock().unwrap();
        if stop.done {
            return Poll::Ready(());
        }
        stop.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// Serves `path` on this thread until `stop`, its address sent once it listens.
fn serve(path: &Path, stop: Arc<Mutex<Stop>>, at: impl Fn(SocketAddr) + 'static) {
    let db = Database::open(
        path.to_str().unwrap(),
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    let listener =
        Listener::new(stored_roles(), db, Budget::new(Box::new(Unlimited)), 256).unwrap();
    let mut runtime = LocalRuntime::new(&RuntimeConfig {
        shards: 1,
        tasks_per_shard: 512,
        timers_per_shard: 512,
        interests_per_shard: 512,
        ring_entries: 512,
        step_budget_ns: 1_000_000_000,
        timer_tick_ns: 100_000,
        batch: 64,
        pin: false,
        cores: Vec::new(),
        page_bytes: 4096,
        spin_ns: 0,
        wake_tracking: None,
        latency_objective_ns: None,
    })
    .unwrap();
    runtime
        .block_on(async move {
            let tcp = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 256).unwrap();
            at(tcp.local_addr().unwrap());
            hyper_rt::futures::spawn_detached(async move {
                let _ = Rc::new(listener).serve(tcp).await;
            })
            .unwrap();
            Stopped(stop).await;
        })
        .unwrap();
}

/// A server on a thread of this process.
struct Server {
    addr: SocketAddr,
    stop: Arc<Mutex<Stop>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Server {
    fn start(path: &Path) -> Self {
        let (tell, told) = mpsc::channel();
        let stop = Arc::new(Mutex::new(Stop::default()));
        let (path, stopped) = (path.to_owned(), Arc::clone(&stop));
        let thread = thread::spawn(move || {
            serve(&path, stopped, move |addr| tell.send(addr).unwrap());
        });
        Self {
            addr: told.recv_timeout(HANG).unwrap(),
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        Stop::end(&self.stop);
        let ended = self.thread.take().unwrap().join();
        assert!(ended.is_ok() || thread::panicking());
    }
}

/// A server in a re-run of this binary, killed when this drops. `refuse` closes its disk: every
/// write to a file fails `EFBIG` from then on (`RLIMIT_FSIZE`, POSIX `setrlimit`).
struct Process {
    child: Child,
    addr: SocketAddr,
}

impl Process {
    fn start(path: &Path) -> Self {
        let mut child = Command::new("/bin/sh")
            .arg("-c")
            .arg("trap '' XFSZ; exec \"$0\" \"$@\"")
            .arg(std::env::current_exe().unwrap())
            .args(["serves_for_another_test", "--exact", "--nocapture"])
            .env(SERVE, path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let addr = lines
            .find_map(|line| Some(line.unwrap().split_once("SERVES ")?.1.parse().unwrap()))
            .expect("the server started");
        Self { child, addr }
    }

    fn refuse(&mut self) {
        let stdin = self.child.stdin.as_mut().unwrap();
        stdin.write_all(b"refuse\n").unwrap();
        stdin.flush().unwrap();
    }

    fn kill(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The server of [`Process`]; nothing to do in a run of its own.
#[test]
fn serves_for_another_test() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let Some(path) = std::env::var_os(SERVE) else {
        return;
    };
    let stop = Arc::new(Mutex::new(Stop::default()));
    let gone = Arc::clone(&stop);
    thread::spawn(move || {
        let mut line = String::new();
        while std::io::stdin().read_line(&mut line).unwrap() > 0 {
            assert_eq!(line, "refuse\n");
            let maximum = getrlimit(Resource::Fsize).maximum;
            let current = Some(0);
            setrlimit(Resource::Fsize, Rlimit { current, maximum }).unwrap();
            line.clear();
        }
        Stop::end(&gone);
    });
    serve(Path::new(&path), stop, |addr| println!("SERVES {addr}"));
}

type Message = (u8, Vec<u8>);

struct Client {
    stream: TcpStream,
    held: Vec<u8>,
}

fn message(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    out.extend_from_slice(&u32::try_from(body.len() + 4).unwrap().to_be_bytes());
    out.extend_from_slice(body);
    out
}

impl Client {
    fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect_timeout(&addr, HANG).unwrap();
        stream.set_nodelay(true).unwrap();
        stream.set_read_timeout(Some(HANG)).unwrap();
        let mut client = Self {
            stream,
            held: Vec::new(),
        };
        client.log_in();
        client
    }

    fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).unwrap();
    }

    /// The next message; none once the server is gone.
    fn recv(&mut self) -> Option<Message> {
        loop {
            if let Some(len) = self.held.get(1..5) {
                let len = usize::try_from(u32::from_be_bytes(len.try_into().unwrap())).unwrap();
                if self.held.len() > len {
                    let whole: Vec<u8> = self.held.drain(..=len).collect();
                    return Some((whole[0], whole[5..].to_vec()));
                }
            }
            let mut chunk = [0u8; 4096];
            match self.stream.read(&mut chunk) {
                Ok(0) => return None,
                Ok(n) => self.held.extend_from_slice(&chunk[..n]),
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => return None,
                Err(error) => panic!("{error}"),
            }
        }
    }

    fn log_in(&mut self) {
        let mut body = wire::PROTOCOL_3_2.to_be_bytes().to_vec();
        body.extend_from_slice(b"user\0ada\0database\0ada\0\0");
        let mut startup = u32::try_from(body.len() + 4)
            .unwrap()
            .to_be_bytes()
            .to_vec();
        startup.extend_from_slice(&body);
        self.send(&startup);
        assert_eq!(self.recv().unwrap().0, b'R');
        let bare = "n=,r=rOprNGfwEbeRWgbNEkqO";
        let data = format!("n,,{bare}");
        let mut initial = scram::MECHANISM.as_bytes().to_vec();
        initial.push(0);
        initial.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        initial.extend_from_slice(data.as_bytes());
        self.send(&message(b'p', &initial));
        let (_, body) = self.recv().unwrap();
        let first = String::from_utf8(body[4..].to_vec()).unwrap();
        let nonce = first
            .split(',')
            .find_map(|part| part.strip_prefix("r="))
            .unwrap();
        let key = hmac_sha256(&salted_password(), b"Client Key");
        let last = format!("c=biws,r={nonce}");
        let signature = hmac_sha256(
            &Sha256::digest(key),
            format!("{bare},{first},{last}").as_bytes(),
        );
        let proof: Vec<u8> = key.iter().zip(signature).map(|(k, s)| k ^ s).collect();
        self.send(&message(
            b'p',
            format!("{last},p={}", scram::base64_encode(&proof)).as_bytes(),
        ));
        let answer = self.answer().expect("logged in");
        assert!(answer.iter().all(|(tag, _)| *tag != b'E'), "{answer:?}");
    }

    /// The messages up to ReadyForQuery; none once the server is gone before it.
    fn answer(&mut self) -> Option<Vec<Message>> {
        let mut answer = Vec::new();
        loop {
            let next = self.recv()?;
            let ready = next.0 == b'Z';
            answer.push(next);
            if ready {
                return Some(answer);
            }
        }
    }

    fn ask(&mut self, sql: &str) {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        // A server killed under a client refuses the write as it does the read after it.
        let _ = self.stream.write_all(&message(b'Q', &body));
    }

    fn query(&mut self, sql: &str) -> Option<Vec<Message>> {
        self.ask(sql);
        self.answer()
    }

    /// Runs `sql`, which must succeed.
    fn run(&mut self, sql: &str) -> Vec<Message> {
        let answer = self.query(sql).expect("the server answers");
        assert!(
            answer.iter().all(|(tag, _)| *tag != b'E'),
            "{sql}: {answer:?}"
        );
        answer
    }

    /// Makes `table`, its rows an `id` and an integer `column`, keyed by `id`.
    fn keyed(&mut self, table: &str, column: &str) {
        self.run(&format!(
            "CREATE TABLE {table}(id int NOT NULL, {column} int NOT NULL)"
        ));
        self.run(&format!("ALTER TABLE {table} ADD PRIMARY KEY (id)"));
    }

    /// The first column of `sql`'s rows, integers.
    fn integers(&mut self, sql: &str) -> Vec<i64> {
        first_integers(&self.run(sql))
    }
}

/// The first column of `answer`'s rows, integers in text.
fn first_integers(answer: &[Message]) -> Vec<i64> {
    answer
        .iter()
        .filter(|(tag, _)| *tag == b'D')
        .map(|(_, row)| {
            let len = usize::try_from(u32::from_be_bytes(row[2..6].try_into().unwrap()));
            let text = std::str::from_utf8(&row[6..6 + len.unwrap()]).unwrap();
            text.parse().unwrap()
        })
        .collect()
}

fn sqlstate(error: &[u8]) -> String {
    error
        .split(|&byte| byte == 0)
        .find_map(|field| field.strip_prefix(b"C"))
        .map(|code| String::from_utf8(code.to_vec()).unwrap())
        .unwrap()
}

/// AC-T1.1.1. Do: with twelve sessions logged in, have the disk refuse every write from here on;
/// then, all at once, commit an UPDATE from six (two of them by COMMIT) and a coalesced autocommit
/// INSERT from six. Expect: each commit refused `58030` with no CommandComplete of it, then
/// ReadyForQuery; reopened, the database holds what was committed before and nothing of theirs.
#[test]
fn a_flush_the_disk_refuses_refuses_every_commit_that_waited_on_it() {
    const SESSIONS: usize = 12;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("refused.db");
    let mut server = Process::start(&path);
    let mut setup = Client::connect(server.addr);
    setup.keyed("held", "v");
    setup.run("CREATE TABLE made(id int NOT NULL, v int)");
    for id in 0..SESSIONS {
        setup.run(&format!("INSERT INTO held(id, v) VALUES ({id}, 7)"));
    }
    let mut clients: Vec<Client> = (0..SESSIONS)
        .map(|_| Client::connect(server.addr))
        .collect();
    for (id, client) in clients.iter_mut().enumerate().take(2) {
        client.run("BEGIN");
        client.run(&format!("UPDATE held SET v = 8 WHERE id = {id}"));
    }
    server.refuse();
    // The child lowers its limit as it reads the line: commits made before that are acknowledged
    // and durable, so ask until one is refused, then every later one must be.
    let probe = (0..).find(|id| {
        let answer = setup
            .query(&format!(
                "INSERT INTO made(id, v) VALUES ({}, 0)",
                1000 + id
            ))
            .unwrap();
        answer.iter().any(|(tag, _)| *tag == b'E')
    });
    let kept = i64::from(probe.unwrap());
    for (id, client) in clients.iter_mut().enumerate() {
        client.ask(&match id {
            0 | 1 => "COMMIT".to_owned(),
            2..6 => format!("UPDATE held SET v = 8 WHERE id = {id}"),
            _ => format!("INSERT INTO made(id, v) VALUES ({id}, 8)"),
        });
    }
    for (id, client) in clients.iter_mut().enumerate() {
        let answer = client.answer().unwrap();
        let refusals: Vec<String> = answer
            .iter()
            .filter(|(tag, _)| *tag == b'E')
            .map(|(_, body)| sqlstate(body))
            .collect();
        assert_eq!(refusals, ["58030"], "session {id}: {answer:?}");
        assert!(
            answer.iter().all(|(tag, _)| *tag != b'C'),
            "session {id} was acknowledged: {answer:?}"
        );
    }
    server.kill();
    let server = Server::start(&path);
    let mut client = Client::connect(server.addr);
    assert_eq!(client.integers("SELECT v FROM held"), vec![7; SESSIONS]);
    assert_eq!(client.integers("SELECT count(*) FROM made"), [kept]);
}

/// AC-T1.1.1. Do: commit at `synchronous_commit = off`, have the disk refuse every write, commit at
/// `on` until one is refused, then commit at `off` again. Expect: that commit refused `58030` with no
/// CommandComplete, though none at `off` waits for a flush; reopened, the database holds the first
/// and not the last.
#[test]
fn a_flush_the_disk_refused_refuses_the_next_commit_at_off() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("refused_off.db");
    let mut server = Process::start(&path);
    let mut on = Client::connect(server.addr);
    on.run("CREATE TABLE made(id int NOT NULL, v int)");
    let mut off = Client::connect(server.addr);
    off.run("SET synchronous_commit = off");
    off.run("INSERT INTO made(id, v) VALUES (1, 0)");
    // Its answer is durable, and the commit before it with it.
    on.run("INSERT INTO made(id, v) VALUES (2, 0)");
    server.refuse();
    let refused = |answer: &[Message]| {
        answer
            .iter()
            .find(|(tag, _)| *tag == b'E')
            .map(|(_, body)| sqlstate(body))
    };
    while refused(&on.query("INSERT INTO made(id, v) VALUES (3, 0)").unwrap()).is_none() {}
    let answer = off.query("INSERT INTO made(id, v) VALUES (4, 0)").unwrap();
    assert_eq!(refused(&answer).as_deref(), Some("58030"), "{answer:?}");
    assert!(answer.iter().all(|(tag, _)| *tag != b'C'), "{answer:?}");
    server.kill();
    let server = Server::start(&path);
    let mut client = Client::connect(server.addr);
    assert_eq!(
        client.integers("SELECT count(*) FROM made WHERE id = 1"),
        [1]
    );
    assert_eq!(
        client.integers("SELECT count(*) FROM made WHERE id = 4"),
        [0]
    );
}

/// AC-T1.1.1, T-PG.10.1. Do: from twenty-four sessions at once, commit over and over, a third by
/// UPDATE, a third by BEGIN, UPDATE and COMMIT, a third by coalesced INSERT, each counting the
/// commits ReadyForQuery acknowledged; once every one has some, kill the server (`SIGKILL`) and
/// reopen its database. Expect: every commit acknowledged is there, and at most the one each
/// session had under way past them.
#[test]
fn a_server_killed_at_any_moment_loses_no_commit_it_acknowledged() {
    const SESSIONS: usize = 24;
    const EACH: u64 = 20;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("killed.db");
    let mut server = Process::start(&path);
    let addr = server.addr;
    let mut setup = Client::connect(addr);
    setup.keyed("counted", "v");
    setup.run("CREATE TABLE made(id int NOT NULL, v int)");
    for id in 0..SESSIONS {
        setup.run(&format!("INSERT INTO counted(id, v) VALUES ({id}, 0)"));
    }
    let acknowledged: Vec<AtomicU64> = (0..SESSIONS).map(|_| AtomicU64::new(0)).collect();
    let (tell, told) = mpsc::channel();
    thread::scope(|scope| {
        for (id, acknowledged) in acknowledged.iter().enumerate() {
            let tell = tell.clone();
            scope.spawn(move || {
                let mut client = Client::connect(addr);
                let update = format!("UPDATE counted SET v = v + 1 WHERE id = {id}");
                loop {
                    let answer = match id % 3 {
                        0 => client.query(&update),
                        1 => client
                            .query("BEGIN")
                            .and_then(|_| client.query(&update))
                            .and_then(|_| client.query("COMMIT")),
                        _ => client.query(&format!("INSERT INTO made(id, v) VALUES ({id}, 1)")),
                    };
                    let Some(answer) = answer else { return };
                    assert!(answer.iter().all(|(tag, _)| *tag != b'E'), "{answer:?}");
                    if acknowledged.fetch_add(1, Ordering::SeqCst) + 1 == EACH {
                        tell.send(id).unwrap();
                    }
                }
            });
        }
        for _ in 0..SESSIONS {
            told.recv_timeout(HANG).unwrap();
        }
        server.kill();
    });
    let server = Server::start(&path);
    let mut client = Client::connect(server.addr);
    for (id, acknowledged) in acknowledged.iter().enumerate() {
        let held = if id % 3 == 2 {
            client.integers(&format!("SELECT count(*) FROM made WHERE id = {id}"))
        } else {
            client.integers(&format!("SELECT v FROM counted WHERE id = {id}"))
        };
        let acknowledged = i64::try_from(acknowledged.load(Ordering::SeqCst)).unwrap();
        assert!(
            held[0] == acknowledged || held[0] == acknowledged + 1,
            "session {id}: {} held, {acknowledged} acknowledged",
            held[0]
        );
    }
}

/// AC-T1.1.1 (no update lost). Do: from sixty-four sessions at once, run pgbench's TPC-B-like
/// transaction at scale 1 (an account, a teller, the one branch, a history row), each with deltas
/// of its own. Expect: the accounts, the tellers, the branch and the history all hold the same
/// total, that of the deltas acknowledged, and one history row a transaction acknowledged.
#[test]
fn concurrent_transactions_over_hot_rows_conserve_every_balance() {
    const SESSIONS: i64 = 64;
    const EACH: i64 = 12;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tpcb.db");
    let server = Server::start(&path);
    let mut setup = Client::connect(server.addr);
    for table in ["accounts", "tellers", "branches"] {
        setup.keyed(table, "balance");
    }
    setup.run("CREATE TABLE history(tid int, aid int, delta int)");
    setup.run("INSERT INTO branches(id, balance) VALUES (1, 0)");
    for tid in 0..10 {
        setup.run(&format!(
            "INSERT INTO tellers(id, balance) VALUES ({tid}, 0)"
        ));
    }
    for aid in 0..100 {
        setup.run(&format!(
            "INSERT INTO accounts(id, balance) VALUES ({aid}, 0)"
        ));
    }
    let addr = server.addr;
    let total: i64 = thread::scope(|scope| {
        let sessions: Vec<_> = (0..SESSIONS)
            .map(|session| {
                scope.spawn(move || {
                    let mut client = Client::connect(addr);
                    let mut total = 0;
                    for round in 0..EACH {
                        let delta = session * 31 + round * 7 - 900;
                        let (aid, tid) = ((session * 13 + round) % 100, (session + round) % 10);
                        client.run("BEGIN");
                        for (table, id) in [("accounts", aid), ("tellers", tid), ("branches", 1)] {
                            let done = client.run(&format!(
                                "UPDATE {table} SET balance = balance + {delta} WHERE id = {id}"
                            ));
                            assert_eq!(done[0].1, b"UPDATE 1\0");
                        }
                        client.run(&format!(
                            "INSERT INTO history(tid, aid, delta) VALUES ({tid}, {aid}, {delta})"
                        ));
                        let ended = client.run("END");
                        assert_eq!(ended[0].1, b"COMMIT\0");
                        total += delta;
                    }
                    total
                })
            })
            .collect();
        sessions.into_iter().map(|s| s.join().unwrap()).sum()
    });
    drop(server);
    let server = Server::start(&path);
    let mut client = Client::connect(server.addr);
    for sum in [
        "SELECT sum(balance) FROM accounts",
        "SELECT sum(balance) FROM tellers",
        "SELECT sum(balance) FROM branches",
        "SELECT sum(delta) FROM history",
    ] {
        assert_eq!(client.integers(sum), [total], "{sum}");
    }
    assert_eq!(
        client.integers("SELECT count(*) FROM history"),
        [SESSIONS * EACH]
    );
}

/// AC-T1.1.1. Do: from one session UPDATE a row and, once each commit is acknowledged, read it from
/// seven others at once, 40 times. Expect: every read answers the value acknowledged before it.
#[test]
fn every_session_reads_a_commit_once_it_is_acknowledged() {
    const READERS: usize = 7;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("seen.db");
    let server = Server::start(&path);
    let mut writer = Client::connect(server.addr);
    writer.keyed("seen", "v");
    writer.run("INSERT INTO seen(id, v) VALUES (1, 0)");
    let mut readers: Vec<Client> = (0..READERS).map(|_| Client::connect(server.addr)).collect();
    for value in 1..=40 {
        writer.run(&format!("UPDATE seen SET v = {value} WHERE id = 1"));
        for reader in &mut readers {
            reader.ask("SELECT v FROM seen WHERE id = 1");
        }
        for reader in &mut readers {
            assert_eq!(first_integers(&reader.answer().unwrap()), [value]);
        }
    }
}

/// AC-T1.1.1, T-PG.10.1 (a session reads its own writes). Do: 40 times, send in one write an
/// autocommit INSERT the coalescer takes and a `count(*)` of its table, waiting for neither.
/// Expect: the count answers every row inserted so far, the one just before it among them.
#[test]
fn a_pipelined_select_counts_the_coalesced_insert_before_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("own.db");
    let server = Server::start(&path);
    let mut client = Client::connect(server.addr);
    client.run("CREATE TABLE own(id int NOT NULL, v int)");
    for id in 1..=40 {
        let insert = format!("INSERT INTO own(id, v) VALUES ({id}, 1)\0");
        let mut burst = message(b'Q', insert.as_bytes());
        burst.extend_from_slice(&message(b'Q', b"SELECT count(*) FROM own\0"));
        client.send(&burst);
        let inserted = client.answer().unwrap();
        assert_eq!(
            inserted[0],
            (b'C', b"INSERT 0 1\0".to_vec()),
            "{inserted:?}"
        );
        assert_eq!(first_integers(&client.answer().unwrap()), [id]);
    }
}

/// AC-T1.1.1, T-PG.10.1 (lock-free `adopt_database_schema` DDL visibility). Do: while eight
/// concurrent reader sessions hammer point reads on `base`, a writer commits `CREATE TABLE`,
/// `ALTER TABLE ADD PRIMARY KEY`, `CREATE INDEX`, `CREATE UNIQUE INDEX`, same-name table
/// replacement (`DROP TABLE IF EXISTS` + `CREATE TABLE` with a new column), and
/// `DROP TABLE IF EXISTS` across 8 rounds; after each DDL commits, warm sibling sessions
/// immediately query and probe constraints on the new, indexed, replaced, and dropped objects.
/// Expect: zero stale schema reads, exact post-DDL rows/columns visible immediately, `23505` on
/// duplicate PK/unique-index writes, `42703` on retired columns, and `42P01` after drop.
#[test]
fn concurrent_ddl_invalidation_and_point_reads_never_see_stale_schema() {
    const BG_READERS: i64 = 8;
    const ROUNDS: i64 = 8;
    fn error_code(ans: &[Message]) -> Option<String> {
        ans.iter()
            .find(|(tag, _)| *tag == b'E')
            .map(|(_, body)| sqlstate(body))
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ddl_vis.db");
    let server = Server::start(&path);
    let mut writer = Client::connect(server.addr);
    writer.keyed("base", "v");
    for id in 1..=32 {
        writer.run(&format!(
            "INSERT INTO base(id, v) VALUES ({id}, {})",
            id * 10
        ));
    }

    // Warm sibling sessions so each has already adopted the initial schema epoch.
    let mut warm_readers: Vec<Client> = (0..4).map(|_| Client::connect(server.addr)).collect();
    for r in &mut warm_readers {
        assert_eq!(r.integers("SELECT v FROM base WHERE id = 7"), [70]);
    }

    let stop_bg = Arc::new(AtomicBool::new(false));
    struct StopGuard(Arc<AtomicBool>);
    impl Drop for StopGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    let bg_reads = Arc::new(AtomicU64::new(0));
    let addr = server.addr;

    thread::scope(|scope| {
        let _stop_guard = StopGuard(Arc::clone(&stop_bg));
        let mut handles = Vec::new();
        for tid in 0..BG_READERS {
            let stop_bg = Arc::clone(&stop_bg);
            let bg_reads = Arc::clone(&bg_reads);
            handles.push(scope.spawn(move || {
                let mut client = Client::connect(addr);
                let mut i = 0i64;
                while !stop_bg.load(Ordering::Acquire) {
                    let id = ((tid + i) % 32) + 1;
                    assert_eq!(
                        client.integers(&format!("SELECT v FROM base WHERE id = {id}")),
                        [id * 10]
                    );
                    i += 1;
                    bg_reads.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }

        for round in 1..=ROUNDS {
            let tbl = format!("dyn_t_{round}");
            let idx = format!("dyn_idx_{round}");
            let uidx = format!("dyn_uidx_{round}");
            let col = format!("c_{round}");
            let val = round * 100;
            let tag = round * 1000 + 1;

            writer.run(&format!(
                "CREATE TABLE {tbl}(id int NOT NULL, v int NOT NULL, tag int NOT NULL)"
            ));
            writer.run(&format!(
                "INSERT INTO {tbl}(id, v, tag) VALUES (1, {val}, {tag})"
            ));
            for r in &mut warm_readers {
                assert_eq!(
                    r.integers(&format!("SELECT v FROM {tbl} WHERE id = 1")),
                    [val],
                    "round {round}: warm reader missed CREATE TABLE {tbl}"
                );
            }

            writer.run(&format!("ALTER TABLE {tbl} ADD PRIMARY KEY (id)"));
            for r in &mut warm_readers {
                assert_eq!(
                    r.integers(&format!("SELECT v FROM {tbl} WHERE id = 1")),
                    [val],
                    "round {round}: warm reader failed after ADD PRIMARY KEY on {tbl}"
                );
            }
            let dup_pk = warm_readers[0]
                .query(&format!(
                    "INSERT INTO {tbl}(id, v, tag) VALUES (1, {}, {})",
                    val + 9,
                    tag + 9
                ))
                .expect("server answers");
            assert_eq!(
                error_code(&dup_pk).as_deref(),
                Some("23505"),
                "round {round}: warm reader missed PRIMARY KEY on {tbl}: {dup_pk:?}"
            );

            writer.run(&format!("CREATE INDEX {idx} ON {tbl}(v)"));
            writer.run(&format!("CREATE UNIQUE INDEX {uidx} ON {tbl}(tag)"));
            writer.run(&format!(
                "INSERT INTO {tbl}(id, v, tag) VALUES (2, {}, {})",
                val + 2,
                tag + 2
            ));
            for r in &mut warm_readers {
                assert_eq!(
                    r.integers(&format!("SELECT id FROM {tbl} WHERE v = {val}")),
                    [1],
                    "round {round}: warm reader failed after CREATE INDEX {idx}"
                );
                assert_eq!(
                    r.integers(&format!("SELECT id FROM {tbl} WHERE tag = {}", tag + 2)),
                    [2],
                    "round {round}: warm reader failed after CREATE UNIQUE INDEX {uidx}"
                );
            }
            let dup_tag = warm_readers[1]
                .query(&format!(
                    "INSERT INTO {tbl}(id, v, tag) VALUES (3, {}, {})",
                    val + 3,
                    tag + 2
                ))
                .expect("server answers");
            assert_eq!(
                error_code(&dup_tag).as_deref(),
                Some("23505"),
                "round {round}: warm reader missed UNIQUE INDEX {uidx}: {dup_tag:?}"
            );

            writer.run("DROP TABLE IF EXISTS reused_t");
            writer.run(&format!(
                "CREATE TABLE reused_t(id int NOT NULL, {col} int NOT NULL)"
            ));
            writer.run("ALTER TABLE reused_t ADD PRIMARY KEY (id)");
            writer.run(&format!(
                "INSERT INTO reused_t(id, {col}) VALUES (1, {})",
                round * 1000 + 7
            ));
            for r in &mut warm_readers {
                assert_eq!(
                    r.integers(&format!("SELECT {col} FROM reused_t WHERE id = 1")),
                    [round * 1000 + 7],
                    "round {round}: warm reader missed replaced column {col}"
                );
                if round > 1 {
                    let prev_col = format!("c_{}", round - 1);
                    let stale_col = r
                        .query(&format!("SELECT {prev_col} FROM reused_t WHERE id = 1"))
                        .expect("server answers");
                    assert_eq!(
                        error_code(&stale_col).as_deref(),
                        Some("42703"),
                        "round {round}: warm reader saw stale column {prev_col}: {stale_col:?}"
                    );
                }
            }

            writer.run(&format!("DROP TABLE IF EXISTS {tbl}"));
            for r in &mut warm_readers {
                let ans = r
                    .query(&format!("SELECT v FROM {tbl} WHERE id = 1"))
                    .expect("server answers");
                assert_eq!(
                    error_code(&ans).as_deref(),
                    Some("42P01"),
                    "round {round}: warm reader saw stale dropped table {tbl}: {ans:?}"
                );
            }
        }

        writer.run("DROP TABLE IF EXISTS reused_t");
        for r in &mut warm_readers {
            let ans = r
                .query("SELECT id FROM reused_t WHERE id = 1")
                .expect("server answers");
            assert_eq!(
                error_code(&ans).as_deref(),
                Some("42P01"),
                "warm reader saw stale dropped table reused_t: {ans:?}"
            );
        }

        stop_bg.store(true, Ordering::Release);
        for h in handles {
            h.join().unwrap();
        }
    });
    assert!(bg_reads.load(Ordering::Relaxed) > 0);
}
