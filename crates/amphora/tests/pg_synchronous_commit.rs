//! `synchronous_commit` as PostgreSQL 19 has it, over TCP on real versioned storage
//! (docs/design/postgres.md, section 12; AC-T1.1.1, AC-NS.2.1, T-PG.10.1).
//! - Any role sets it, by SET, SET LOCAL or its startup packet; a rollback undoes a SET, and RESET
//!   goes back to what the session started with.
//! - At `off` a commit's answer waits for no flush, and nothing else about the commit changes: every
//!   session reads it from then on, a killed server holds a prefix of each session's commits and
//!   tears none, and a clean stop loses none.
//! - At `on` a killed server loses nothing it acknowledged, whatever the sessions beside it chose.
//!
//! The kill is a process's, so that scenario runs a server in a re-run of this test binary.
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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use amphora::memory::{Budget, Reading, Readings};
use amphora::postgres::execute::{Committer, Database, Executor, SessionRole};
use amphora::postgres::listener::{Listener, StoredRoles};
use amphora::postgres::session::{Flow, Statements};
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
const SERVE: &str = "AMPHORA_TEST_SYNCHRONOUS_COMMIT_DB";
/// The startup parameter that has a session's commits acknowledged before they are durable.
const OFF: (&str, &str) = ("options", "-c synchronous_commit=off");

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

/// `ada`, a superuser, and `bob`, who is none.
fn stored_roles() -> StoredRoles {
    let salted = salted_password();
    let stored_key: [u8; 32] = Sha256::digest(hmac_sha256(&salted, b"Client Key")).into();
    let secret = format!(
        "SCRAM-SHA-256${}:{}${}:{}",
        scram::DEFAULT_ITERATIONS,
        scram::base64_encode(SALT),
        scram::base64_encode(&stored_key),
        scram::base64_encode(&hmac_sha256(&salted, b"Server Key"))
    );
    StoredRoles::parse(&format!("ada {secret} superuser\nbob {secret}\n")).unwrap()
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

/// A server in a re-run of this binary, killed when this drops.
struct Process {
    child: Child,
    addr: SocketAddr,
}

impl Process {
    fn start(path: &Path) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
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
    let Some(path) = std::env::var_os(SERVE) else {
        return;
    };
    let stop = Arc::new(Mutex::new(Stop::default()));
    let gone = Arc::clone(&stop);
    thread::spawn(move || {
        let mut line = String::new();
        while std::io::stdin().read_line(&mut line).unwrap() > 0 {}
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

/// Field `code` of an ErrorResponse's `body` (doc/src/sgml/protocol.sgml, "Error and Notice Message
/// Fields"), empty when it has none.
fn field(body: &[u8], code: u8) -> String {
    body.split(|&byte| byte == 0)
        .find(|field| field.first() == Some(&code))
        .map(|field| String::from_utf8(field[1..].to_vec()).unwrap())
        .unwrap_or_default()
}

/// The first ErrorResponse of `answer`.
fn refusal(answer: &[Message]) -> Option<&[u8]> {
    answer
        .iter()
        .find(|(tag, _)| *tag == b'E')
        .map(|(_, body)| body.as_slice())
}

/// The first column of `answer`'s rows, as text.
fn first_column(answer: &[Message]) -> Vec<String> {
    answer
        .iter()
        .filter(|(tag, _)| *tag == b'D')
        .map(|(_, row)| {
            let len = usize::try_from(u32::from_be_bytes(row[2..6].try_into().unwrap())).unwrap();
            String::from_utf8(row[6..6 + len].to_vec()).unwrap()
        })
        .collect()
}

impl Client {
    /// `user` logged in with `parameters` in its startup packet, or the ErrorResponse that ended it.
    fn open(addr: SocketAddr, user: &str, parameters: &[(&str, &str)]) -> Result<Self, Vec<u8>> {
        let stream = TcpStream::connect_timeout(&addr, HANG).unwrap();
        stream.set_nodelay(true).unwrap();
        stream.set_read_timeout(Some(HANG)).unwrap();
        let mut client = Self {
            stream,
            held: Vec::new(),
        };
        let mut body = wire::PROTOCOL_3_2.to_be_bytes().to_vec();
        for (name, value) in [("user", user), ("database", "bank")]
            .iter()
            .chain(parameters)
        {
            body.extend_from_slice(format!("{name}\0{value}\0").as_bytes());
        }
        body.push(0);
        let mut startup = u32::try_from(body.len() + 4)
            .unwrap()
            .to_be_bytes()
            .to_vec();
        startup.extend_from_slice(&body);
        client.send(&startup);
        assert_eq!(client.recv().unwrap().0, b'R');
        let bare = "n=,r=rOprNGfwEbeRWgbNEkqO";
        let data = format!("n,,{bare}");
        let mut initial = scram::MECHANISM.as_bytes().to_vec();
        initial.push(0);
        initial.extend_from_slice(&u32::try_from(data.len()).unwrap().to_be_bytes());
        initial.extend_from_slice(data.as_bytes());
        client.send(&message(b'p', &initial));
        let (_, body) = client.recv().unwrap();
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
        client.send(&message(
            b'p',
            format!("{last},p={}", scram::base64_encode(&proof)).as_bytes(),
        ));
        loop {
            match client.recv().expect("the server answers a login") {
                (b'Z', _) => return Ok(client),
                (b'E', body) => return Err(body),
                _ => {}
            }
        }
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

    /// The messages that answer `sql`; none once the server is gone before its ReadyForQuery.
    fn query(&mut self, sql: &str) -> Option<Vec<Message>> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        // A server killed under a client refuses the write as it does the read after it.
        let _ = self.stream.write_all(&message(b'Q', &body));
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

    /// Runs `sql`, which must succeed.
    fn run(&mut self, sql: &str) -> Vec<Message> {
        let answer = self.query(sql).expect("the server answers");
        assert!(refusal(&answer).is_none(), "{sql}: {answer:?}");
        answer
    }

    fn refused(&mut self, sql: &str) -> Vec<u8> {
        let answer = self.query(sql).expect("the server answers");
        refusal(&answer)
            .unwrap_or_else(|| panic!("{sql}: {answer:?}"))
            .to_vec()
    }

    /// What SHOW answers for `synchronous_commit`.
    fn shown(&mut self) -> String {
        first_column(&self.run("SHOW synchronous_commit")).concat()
    }

    fn integers(&mut self, sql: &str) -> Vec<i64> {
        first_column(&self.run(sql))
            .iter()
            .map(|text| text.parse().unwrap())
            .collect()
    }
}

/// T-PG.15.3, AC-T1.1.1. Do: as a role that is no superuser, SET every value 19 takes, RESET, SET a
/// value it does not take, and SET and SET LOCAL in transactions that commit, roll back and fail.
/// Expect: `on` at first; each value shown by 19's name for it; the bad one refused `22023` with
/// 19's hint and nothing changed; a SET lasting past its COMMIT alone, a SET LOCAL past neither end.
#[test]
fn any_role_sets_synchronous_commit_and_a_rollback_undoes_it() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(&dir.path().join("set.db"));
    let mut bob = Client::open(server.addr, "bob", &[]).unwrap();
    assert_eq!(bob.shown(), "on");
    for (given, shown) in [
        ("off", "off"),
        ("on", "on"),
        ("'OFF'", "off"),
        ("local", "local"),
        ("remote_write", "remote_write"),
        ("remote_apply", "remote_apply"),
        ("false", "off"),
        ("true", "on"),
        ("no", "off"),
        ("yes", "on"),
        ("0", "off"),
        ("1", "on"),
    ] {
        bob.run(&format!("SET synchronous_commit = {given}"));
        assert_eq!(bob.shown(), shown, "SET synchronous_commit = {given}");
    }
    for reset in [
        "RESET synchronous_commit",
        "SET synchronous_commit TO DEFAULT",
    ] {
        bob.run("SET synchronous_commit = off");
        bob.run(reset);
        assert_eq!(bob.shown(), "on", "{reset}");
    }
    let refused = bob.refused("SET synchronous_commit = sometimes");
    assert_eq!(field(&refused, b'C'), "22023");
    assert_eq!(
        field(&refused, b'M'),
        "invalid value for parameter \"synchronous_commit\": \"sometimes\""
    );
    assert_eq!(
        field(&refused, b'H'),
        "Available values: local, remote_write, remote_apply, on, off."
    );
    assert_eq!(bob.shown(), "on");

    for (set, end, after) in [
        ("SET synchronous_commit = off", "ROLLBACK", "on"),
        ("SET LOCAL synchronous_commit = off", "ROLLBACK", "on"),
        ("SET LOCAL synchronous_commit = off", "COMMIT", "on"),
        ("SET synchronous_commit = off", "COMMIT", "off"),
        ("SET LOCAL synchronous_commit = on", "COMMIT", "off"),
    ] {
        let within = set.rsplit(' ').next().unwrap();
        bob.run("BEGIN");
        bob.run(set);
        assert_eq!(bob.shown(), within, "{set} in its transaction");
        bob.run(end);
        assert_eq!(bob.shown(), after, "{set}; {end}");
    }
    bob.run("BEGIN");
    bob.run("SET synchronous_commit = on");
    assert_eq!(field(&bob.refused("SELECT 1/0"), b'C'), "22012");
    bob.run("COMMIT");
    assert_eq!(
        bob.shown(),
        "off",
        "a failed transaction's COMMIT undoes it"
    );
}

/// T-PG.15.3. Do: start sessions with `synchronous_commit` in their startup packets, as a parameter
/// and by each form 19's `options` switches take, change it, and RESET it; start others with a value
/// it does not take, a switch with none, and what is no switch. Expect: the value given, gone back
/// to by RESET; the others refused FATAL in 19's words, `22023` and `42601`.
#[test]
fn a_startup_packet_sets_synchronous_commit_and_reset_goes_back_to_it() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(&dir.path().join("startup.db"));
    for given in [
        ("synchronous_commit", "off"),
        OFF,
        ("options", "-csynchronous_commit=off"),
        ("options", "--synchronous-commit=off"),
        (
            "options",
            "-e -d 1  -c search_path=a\\ b -c synchronous_commit=off",
        ),
        (
            "options",
            "-c synchronous_commit=local -c synchronous_commit=off",
        ),
    ] {
        let mut bob = Client::open(server.addr, "bob", &[given]).unwrap();
        assert_eq!(bob.shown(), "off", "{given:?}");
        bob.run("SET synchronous_commit = on");
        assert_eq!(bob.shown(), "on", "{given:?}");
        bob.run("RESET synchronous_commit");
        assert_eq!(bob.shown(), "off", "{given:?}");
    }
    for (switches, sqlstate, text) in [
        (
            "-c synchronous_commit=sometimes",
            "22023",
            "invalid value for parameter \"synchronous_commit\": \"sometimes\"",
        ),
        (
            "-c synchronous_commit",
            "42601",
            "-c synchronous_commit requires a value",
        ),
        (
            "-c",
            "42601",
            "invalid command-line argument for server process: -c",
        ),
        (
            "-e synchronous_commit=off",
            "42601",
            "invalid command-line argument for server process: synchronous_commit=off",
        ),
        (
            "-q",
            "42601",
            "invalid command-line argument for server process: -q",
        ),
    ] {
        let Err(refused) = Client::open(server.addr, "bob", &[("options", switches)]) else {
            panic!("{switches}: the session opened");
        };
        assert_eq!(field(&refused, b'S'), "FATAL", "{switches}");
        assert_eq!(field(&refused, b'C'), sqlstate, "{switches}");
        assert_eq!(field(&refused, b'M'), text);
    }
}

struct Parked(thread::Thread);

impl Wake for Parked {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Runs `sql`, which must succeed, and tells whether its answer waits on a commit, waiting that out
/// so the next answer waits on nothing older.
fn waits(session: &mut Executor, sql: &str) -> bool {
    let mark = session.mark();
    let mut out = Vec::new();
    assert_eq!(session.simple_query(sql, &mut out).unwrap(), Flow::Done);
    assert_ne!(out[0], b'E', "{sql}: {}", String::from_utf8_lossy(&out));
    let Some(fence) = session.fence(mark) else {
        return false;
    };
    let waker = Waker::from(Arc::new(Parked(thread::current())));
    let mut cx = Context::from_waker(&waker);
    while session.poll_durable(fence, &mut cx).map(Result::unwrap) == Poll::Pending {
        thread::park_timeout(HANG);
    }
    true
}

/// AC-T1.1.1, T-PG.10.1. Do: from one session, commit at `on`, at `off`, in transactions whose SET
/// LOCAL says otherwise than their session, and drop a table at `off`, asking after each statement
/// whether its answer waits on a commit. Expect: the answer to a commit waits by the value in force
/// as it ran and the DROP's whatever it is, as 19's do; no BEGIN or SET waits on a commit made at
/// `off`, only a statement at `on` that shows one while it is not durable yet; and the session may
/// move to another shard as soon as one is answered.
#[test]
fn a_commit_waits_by_the_value_in_force_as_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("waits.db");
    let db = Database::open(
        path.to_str().unwrap(),
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    let role = SessionRole {
        name: "bob",
        superuser: false,
    };
    let mut session = db
        .session(role, "UTC", 1)
        .unwrap()
        .charged_to(Budget::new(Box::new(Unlimited)))
        .with_committer(Committer::new(1));
    // None where the statement shows, at `on`, a commit made at `off` that may be durable by then.
    for (sql, expected) in [
        ("CREATE TABLE t(id int NOT NULL, v int)", Some(true)),
        ("CREATE TABLE gone(id int)", Some(true)),
        ("INSERT INTO t VALUES (1, 0)", Some(true)),
        ("SET synchronous_commit = local", Some(false)),
        ("INSERT INTO t VALUES (2, 0)", Some(true)),
        ("SET synchronous_commit = off", Some(false)),
        ("INSERT INTO t VALUES (3, 0)", Some(false)),
        ("UPDATE t SET v = 1 WHERE id = 3", Some(false)),
        ("SELECT v FROM t", Some(false)),
        ("BEGIN", Some(false)),
        ("UPDATE t SET v = 2 WHERE id = 3", Some(false)),
        ("COMMIT", Some(false)),
        ("BEGIN", Some(false)),
        ("SET LOCAL synchronous_commit = on", Some(false)),
        ("UPDATE t SET v = 3 WHERE id = 3", None),
        ("COMMIT", Some(true)),
        (
            "INSERT INTO t VALUES (4, 0); INSERT INTO t VALUES (5, 0)",
            Some(false),
        ),
        ("DROP TABLE IF EXISTS gone", Some(true)),
        ("INSERT INTO t VALUES (6, 0)", Some(false)),
        ("SET synchronous_commit = on", Some(false)),
        ("BEGIN", Some(false)),
        ("SET LOCAL synchronous_commit = off", Some(false)),
        ("INSERT INTO t VALUES (7, 0)", Some(false)),
        ("COMMIT", Some(false)),
        ("BEGIN", Some(false)),
        ("INSERT INTO t VALUES (8, 0)", None),
        ("COMMIT", Some(true)),
    ] {
        let waited = waits(&mut session, sql);
        assert_eq!(waited, expected.unwrap_or(waited), "{sql}");
        let open = session.status() != amphora::postgres::session::TxStatus::Idle;
        assert_eq!(session.can_migrate(), !open, "{sql}");
    }
}

/// AC-T1.1.1, AC-NS.2.1. Do: UPDATE a row from a session at `off` and, once each commit is
/// acknowledged, read it from that session, from one at `off`, from one at `on`, and inside a READ
/// COMMITTED transaction opened before the commit, 40 times. Expect: every read answers the value
/// acknowledged before it, though nothing waited for it to be durable.
#[test]
fn every_session_reads_an_asynchronous_commit_once_it_is_acknowledged() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(&dir.path().join("seen.db"));
    let mut writer = Client::open(server.addr, "bob", &[OFF]).unwrap();
    writer.run("CREATE TABLE seen(id int NOT NULL, v int NOT NULL)");
    writer.run("ALTER TABLE seen ADD PRIMARY KEY (id)");
    writer.run("INSERT INTO seen(id, v) VALUES (1, 0)");
    let mut off = Client::open(server.addr, "ada", &[OFF]).unwrap();
    let mut on = Client::open(server.addr, "ada", &[]).unwrap();
    let mut within = Client::open(server.addr, "ada", &[]).unwrap();
    let read = "SELECT v FROM seen WHERE id = 1";
    for value in 1..=40 {
        within.run("BEGIN");
        within.run("SELECT 1");
        writer.run(&format!("UPDATE seen SET v = {value} WHERE id = 1"));
        for (reader, name) in [
            (&mut writer, "its writer"),
            (&mut off, "a session at off"),
            (&mut on, "a session at on"),
            (&mut within, "a transaction under way"),
        ] {
            assert_eq!(reader.integers(read), [value], "{name}");
        }
        within.run("COMMIT");
    }
}

/// AC-T1.1.1, T-PG.10.1. Do: from twenty-four sessions at once, half of them at `off`, commit over
/// and over a transaction that counts itself in one table and adds its number to another; once each
/// has some acknowledged, kill the server (`SIGKILL`) and reopen its database. Expect: each session's
/// count and rows agree, its rows numbered from one with none missing; a session at `on` holds every
/// commit acknowledged; none holds more than the one under way past those.
#[test]
fn a_killed_server_holds_every_commit_at_on_and_a_prefix_of_those_at_off() {
    const SESSIONS: usize = 24;
    const EACH: u64 = 20;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("killed.db");
    let mut server = Process::start(&path);
    let addr = server.addr;
    let mut setup = Client::open(addr, "ada", &[]).unwrap();
    setup.run("CREATE TABLE counted(id int NOT NULL, v int NOT NULL)");
    setup.run("ALTER TABLE counted ADD PRIMARY KEY (id)");
    setup.run("CREATE TABLE made(id int NOT NULL, n int NOT NULL)");
    for id in 0..SESSIONS {
        setup.run(&format!("INSERT INTO counted(id, v) VALUES ({id}, 0)"));
    }
    let acknowledged: Vec<AtomicU64> = (0..SESSIONS).map(|_| AtomicU64::new(0)).collect();
    let (tell, told) = mpsc::channel();
    thread::scope(|scope| {
        for (id, acknowledged) in acknowledged.iter().enumerate() {
            let tell = tell.clone();
            scope.spawn(move || {
                let parameters: &[(&str, &str)] = if id % 2 == 1 { &[OFF] } else { &[] };
                let mut client = Client::open(addr, "bob", parameters).unwrap();
                for n in 1u64.. {
                    let each = [
                        "BEGIN".to_owned(),
                        format!("UPDATE counted SET v = v + 1 WHERE id = {id}"),
                        format!("INSERT INTO made(id, n) VALUES ({id}, {n})"),
                        "COMMIT".to_owned(),
                    ];
                    for sql in each {
                        let Some(answer) = client.query(&sql) else {
                            return;
                        };
                        assert!(refusal(&answer).is_none(), "{sql}: {answer:?}");
                    }
                    acknowledged.store(n, Ordering::SeqCst);
                    if n == EACH {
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
    let mut client = Client::open(server.addr, "ada", &[]).unwrap();
    for (id, acknowledged) in acknowledged.iter().enumerate() {
        let held = client.integers(&format!("SELECT v FROM counted WHERE id = {id}"))[0];
        let mut numbered = client.integers(&format!("SELECT n FROM made WHERE id = {id}"));
        numbered.sort_unstable();
        assert_eq!(numbered, (1..=held).collect::<Vec<_>>(), "session {id}");
        let acknowledged = i64::try_from(acknowledged.load(Ordering::SeqCst)).unwrap();
        assert!(held <= acknowledged + 1, "session {id}: {held}");
        assert!(
            id % 2 == 1 || held >= acknowledged,
            "session {id} at on: {held} held, {acknowledged} acknowledged"
        );
    }
}

/// AC-T1.1.1, AC-NS.2.1. Do: from four sessions at `off` commit 50 rows each, stop the server as
/// soon as the last is acknowledged, and reopen its database, 5 times over. Expect: every row.
#[test]
fn a_clean_stop_loses_no_commit_acknowledged_at_off() {
    const SESSIONS: i64 = 4;
    const EACH: i64 = 50;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stopped.db");
    {
        let server = Server::start(&path);
        let mut setup = Client::open(server.addr, "ada", &[]).unwrap();
        setup.run("CREATE TABLE made(id int NOT NULL, n int NOT NULL)");
    }
    for round in 1..=5 {
        let server = Server::start(&path);
        let addr = server.addr;
        thread::scope(|scope| {
            for id in 0..SESSIONS {
                scope.spawn(move || {
                    let mut client = Client::open(addr, "bob", &[OFF]).unwrap();
                    for n in 0..EACH {
                        client.run(&format!("INSERT INTO made(id, n) VALUES ({id}, {n})"));
                    }
                });
            }
        });
        drop(server);
        let server = Server::start(&path);
        let mut client = Client::open(server.addr, "ada", &[]).unwrap();
        assert_eq!(
            client.integers("SELECT count(*) FROM made"),
            [round * SESSIONS * EACH]
        );
    }
}
