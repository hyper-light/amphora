//! A prepared statement's contract over a real socket, the one a plan and statement cache on
//! `Prepared` must keep (docs/design/postgres.md; PostgreSQL 19 `plancache.c`): pipelined
//! `Parse`/`Bind`/`Execute`/`Sync` frames a client sends in one write each answered in order; a
//! statement re-executed after its rows changed answering the rows as they are; and several
//! sessions running one prepared `SELECT` at once each answered its own rows.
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
use std::net::SocketAddr;
use std::rc::Rc;

use amphora::memory::{Budget, Reading, Readings};
use amphora::postgres::execute::Database;
use amphora::postgres::listener::{Listener, StoredRoles};
use amphora::postgres::scram;
use hmac::{Hmac, Mac};
use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
use hyper_rt::tcp::{Ipv4Addr, TcpListener, TcpStream};
use sha2::{Digest, Sha256};

const PASSWORD: &str = "pencil";
const SALT: &[u8] = b"0123456789abcdef";

struct Limit(u64);

impl Readings for Limit {
    fn read(&self) -> Reading {
        Reading {
            limit: Some(self.0),
            resident: None,
        }
    }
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

fn hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
    mac.update(data);
    mac.finalize().into_bytes().into()
}

/// RFC 5802 §2.2's Hi, written here apart from the server's.
fn salted_password(salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut block = salt.to_vec();
    block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac(PASSWORD.as_bytes(), &block);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac(PASSWORD.as_bytes(), &u);
        for (o, x) in out.iter_mut().zip(u) {
            *o ^= x;
        }
    }
    out
}

/// `ada`'s verifier as `pg_authid.rolpassword` keeps it.
fn stored_roles() -> StoredRoles {
    let salted = salted_password(SALT, scram::DEFAULT_ITERATIONS);
    let stored_key: [u8; 32] = Sha256::digest(hmac(&salted, b"Client Key")).into();
    let server_key = hmac(&salted, b"Server Key");
    let line = format!(
        "ada SCRAM-SHA-256${}:{}${}:{} superuser\n",
        scram::DEFAULT_ITERATIONS,
        scram::base64_encode(SALT),
        scram::base64_encode(&stored_key),
        scram::base64_encode(&server_key)
    );
    StoredRoles::parse(&line).unwrap()
}

/// A listener on a database of `dir`'s, its sessions' room `limit` bytes.
fn listener(dir: &tempfile::TempDir, limit: u64, max_connections: usize) -> Listener {
    let path = dir.path().join("postgres.db");
    Listener::new(
        stored_roles(),
        Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap(),
        Budget::new(Box::new(Limit(limit))),
        max_connections,
    )
    .unwrap()
}

/// Serves `listener` on a loopback port and runs `client` against it to its end.
fn run<F: Future<Output = ()> + 'static>(
    listener: Listener,
    client: impl FnOnce(SocketAddr) -> F + 'static,
) {
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async move {
        let tcp = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 8).unwrap();
        let addr = tcp.local_addr().unwrap();
        hyper_rt::futures::spawn_detached(async move {
            Rc::new(listener).serve(tcp).await.unwrap();
        })
        .unwrap();
        client(addr).await;
    })
    .unwrap();
}

fn frontend(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![tag];
    m.extend_from_slice(&i32::try_from(body.len() + 4).unwrap().to_be_bytes());
    m.extend_from_slice(body);
    m
}

fn startup_packet() -> Vec<u8> {
    let mut body = 0x0003_0000u32.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0ada\0database\0ada\0\0");
    let mut p = u32::try_from(body.len() + 4)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    p.extend_from_slice(&body);
    p
}

/// A client's end of one connection, reading whole backend messages.
struct Client {
    stream: TcpStream,
    held: Vec<u8>,
}

impl Client {
    async fn connect(addr: SocketAddr) -> Self {
        Self {
            stream: TcpStream::connect(addr).await.unwrap(),
            held: Vec::new(),
        }
    }

    async fn send(&self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.unwrap();
    }

    /// The next message, or `None` once the server closed between messages.
    async fn recv(&mut self) -> Option<(u8, Vec<u8>)> {
        loop {
            if self.held.len() >= 5 {
                let len = usize::try_from(u32::from_be_bytes(self.held[1..5].try_into().unwrap()))
                    .unwrap();
                if self.held.len() > len {
                    let message: Vec<u8> = self.held.drain(..=len).collect();
                    return Some((message[0], message[5..].to_vec()));
                }
            }
            let mut chunk = [0u8; 4096];
            let n = self.stream.read(&mut chunk).await.unwrap();
            if n == 0 {
                assert!(self.held.is_empty(), "the server closed mid-message");
                return None;
            }
            self.held.extend_from_slice(&chunk[..n]);
        }
    }

    /// A Query's answer, through its ReadyForQuery.
    async fn query(&mut self, sql: &str) -> Vec<(u8, Vec<u8>)> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        self.send(&frontend(b'Q', &body)).await;
        let mut answer = Vec::new();
        loop {
            let message = self.recv().await.unwrap();
            let ended = message.0 == b'Z';
            answer.push(message);
            if ended {
                return answer;
            }
        }
    }

    /// Start-up and SCRAM-SHA-256 as `ada`, through to ReadyForQuery.
    async fn log_in(&mut self) {
        self.send(&startup_packet()).await;
        let (tag, body) = self.recv().await.unwrap();
        assert_eq!(
            (tag, &body[..4]),
            (b'R', &10i32.to_be_bytes()[..]),
            "AuthenticationSASL"
        );
        assert!(body[4..].starts_with(b"SCRAM-SHA-256\0"));
        let client_first_bare = "n=,r=rOprNGfwEbeRWgbNEkqO";
        let data = format!("n,,{client_first_bare}");
        let mut initial = scram::MECHANISM.as_bytes().to_vec();
        initial.push(0);
        initial.extend_from_slice(&i32::try_from(data.len()).unwrap().to_be_bytes());
        initial.extend_from_slice(data.as_bytes());
        self.send(&frontend(b'p', &initial)).await;
        let (tag, body) = self.recv().await.unwrap();
        assert_eq!(
            (tag, &body[..4]),
            (b'R', &11i32.to_be_bytes()[..]),
            "AuthenticationSASLContinue"
        );
        let server_first = String::from_utf8(body[4..].to_vec()).unwrap();
        let attr = |name: &str| {
            server_first
                .split(',')
                .find_map(|a| a.strip_prefix(name))
                .unwrap()
                .to_owned()
        };
        let salted = salted_password(
            &scram::base64_decode(attr("s=").as_bytes()).unwrap(),
            attr("i=").parse().unwrap(),
        );
        let client_key = hmac(&salted, b"Client Key");
        let stored_key: [u8; 32] = Sha256::digest(client_key).into();
        let without_proof = format!("c=biws,r={}", attr("r="));
        let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
        let signature = hmac(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(signature)
            .map(|(k, s)| k ^ s)
            .collect();
        self.send(&frontend(
            b'p',
            format!("{without_proof},p={}", scram::base64_encode(&proof)).as_bytes(),
        ))
        .await;
        let (tag, body) = self.recv().await.unwrap();
        let server_signature = hmac(&hmac(&salted, b"Server Key"), auth_message.as_bytes());
        assert_eq!(tag, b'R');
        assert_eq!(&body[..4], &12i32.to_be_bytes(), "AuthenticationSASLFinal");
        assert_eq!(
            body[4..],
            format!("v={}", scram::base64_encode(&server_signature)).into_bytes()[..],
            "the server proved it holds the verifier"
        );
        let (tag, body) = self.recv().await.unwrap();
        assert_eq!(
            (tag, body),
            (b'R', 0i32.to_be_bytes().to_vec()),
            "AuthenticationOk"
        );
        let mut parameters = 0;
        loop {
            match self.recv().await.unwrap() {
                (b'S', _) => parameters += 1,
                (b'K', _) => {}
                (b'Z', body) => {
                    assert_eq!(body, b"I");
                    break;
                }
                other => panic!("unexpected {other:?} before ReadyForQuery"),
            }
        }
        assert_eq!(
            parameters, 15,
            "PostgreSQL 19's fifteen ParameterStatus values"
        );
    }
}

fn fields(body: &[u8]) -> Vec<(u8, String)> {
    body.split(|&b| b == 0)
        .filter(|f| !f.is_empty())
        .map(|f| (f[0], String::from_utf8(f[1..].to_vec()).unwrap()))
        .collect()
}

/// A Parse of `sql` as statement `name`, its parameters' types left to analysis.
fn parse(name: &str, sql: &str) -> Vec<u8> {
    let mut body = name.as_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.extend_from_slice(&[0, 0, 0]);
    frontend(b'P', &body)
}

/// A Bind of statement `name` to the unnamed portal with `params` in text, an Execute of all its
/// rows, and a Sync: what libpq sends for each `PQexecPrepared`, in one write.
fn bind_execute_sync(name: &str, params: &[&str]) -> Vec<u8> {
    let count = |n: usize| u16::try_from(n).unwrap().to_be_bytes();
    let mut bind = vec![0];
    bind.extend_from_slice(name.as_bytes());
    bind.push(0);
    bind.extend_from_slice(&count(0));
    bind.extend_from_slice(&count(params.len()));
    for param in params {
        bind.extend_from_slice(&u32::try_from(param.len()).unwrap().to_be_bytes());
        bind.extend_from_slice(param.as_bytes());
    }
    bind.extend_from_slice(&count(0));
    let mut messages = frontend(b'B', &bind);
    messages.extend(frontend(b'E', &[0, 0, 0, 0, 0]));
    messages.extend(frontend(b'S', b""));
    messages
}

/// The text values of a DataRow's columns.
fn row(body: &[u8]) -> Vec<Option<String>> {
    let count = u16::from_be_bytes([body[0], body[1]]);
    let mut at = 2;
    (0..count)
        .map(|_| {
            let len = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
            at += 4;
            (len >= 0).then(|| {
                let len = usize::try_from(len).unwrap();
                let value = String::from_utf8(body[at..at + len].to_vec()).unwrap();
                at += len;
                value
            })
        })
        .collect()
}

impl Client {
    /// Every message through the next ReadyForQuery.
    async fn through_ready(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut answer = Vec::new();
        loop {
            let message = self.recv().await.unwrap();
            let ended = message.0 == b'Z';
            answer.push(message);
            if ended {
                return answer;
            }
        }
    }

    /// A simple Query that must succeed.
    async fn ok(&mut self, sql: &str) {
        let answer = self.query(sql).await;
        assert!(
            answer.iter().all(|(tag, _)| *tag != b'E'),
            "{sql}: {:?}",
            answer
                .iter()
                .filter(|(tag, _)| *tag == b'E')
                .map(|(_, body)| fields(body))
                .collect::<Vec<_>>()
        );
    }
}

/// The SQLSTATE of the one ErrorResponse in `answer`.
fn sqlstate(answer: &[(u8, Vec<u8>)]) -> Option<String> {
    answer
        .iter()
        .find(|(tag, _)| *tag == b'E')
        .and_then(|(_, body)| {
            fields(body)
                .into_iter()
                .find(|(code, _)| *code == b'C')
                .map(|(_, state)| state)
        })
}

/// The fields of `answer`'s ErrorResponse, for a failed assertion's message.
fn sqlstate_and_message(answer: &[(u8, Vec<u8>)]) -> Vec<Vec<(u8, String)>> {
    answer
        .iter()
        .filter(|(tag, _)| *tag == b'E')
        .map(|(_, body)| fields(body))
        .collect()
}

/// The tags of `answer`'s messages, in order.
fn tags(answer: &[(u8, Vec<u8>)]) -> Vec<u8> {
    answer.iter().map(|(tag, _)| *tag).collect()
}

/// T-PG.10.1: a client sends a named Parse and then three Bind/Execute/Sync runs of it in ONE
/// write, as a pipelining client does. Expect: each run answered in order with BindComplete,
/// its one DataRow, CommandComplete and ReadyForQuery, every parameter's own row, none dropped.
#[test]
fn t_pg_10_1_frames_sent_in_one_write_are_each_answered_in_order() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        client
            .ok("CREATE TABLE acc (aid int NOT NULL, abalance int)")
            .await;
        client.ok("ALTER TABLE acc ADD PRIMARY KEY (aid)").await;
        for (aid, abalance) in [(1, 10), (2, 20), (3, 30)] {
            client
                .ok(&format!(
                    "INSERT INTO acc(aid, abalance) VALUES ({aid}, {abalance})"
                ))
                .await;
        }
        let mut batch = parse("sel", "SELECT abalance FROM acc WHERE aid = $1");
        batch.extend(frontend(b'S', b""));
        for aid in ["3", "1", "2"] {
            batch.extend(bind_execute_sync("sel", &[aid]));
        }
        client.send(&batch).await;
        assert_eq!(tags(&client.through_ready().await), b"1Z");
        for expected in ["30", "10", "20"] {
            let answer = client.through_ready().await;
            assert_eq!(tags(&answer), b"2DCZ", "{answer:?}");
            assert_eq!(row(&answer[1].1), vec![Some(expected.to_owned())]);
        }
    });
}

/// T-PG.10.1: a prepared `SELECT` runs, its row is updated and another inserted, and it runs
/// again for each. Expect: each later run answers the row as it is now, never the first run's.
#[test]
fn t_pg_10_1_a_prepared_statement_answers_rows_as_they_are_at_each_run() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        client.ok("CREATE TABLE r (k int NOT NULL, v int)").await;
        client.ok("ALTER TABLE r ADD PRIMARY KEY (k)").await;
        client.ok("INSERT INTO r(k, v) VALUES (1, 100)").await;
        let mut prepare = parse("get", "SELECT v FROM r WHERE k = $1");
        prepare.extend(bind_execute_sync("get", &["1"]));
        client.send(&prepare).await;
        let answer = client.through_ready().await;
        assert_eq!(
            tags(&answer),
            b"12DCZ",
            "{:?}",
            sqlstate_and_message(&answer)
        );
        assert_eq!(row(&answer[2].1), vec![Some("100".to_owned())]);
        client.ok("UPDATE r SET v = v + 1 WHERE k = 1").await;
        client.ok("INSERT INTO r(k, v) VALUES (2, 5)").await;
        client.send(&bind_execute_sync("get", &["1"])).await;
        let answer = client.through_ready().await;
        assert_eq!(
            tags(&answer),
            b"2DCZ",
            "{:?}",
            sqlstate_and_message(&answer)
        );
        assert_eq!(row(&answer[1].1), vec![Some("101".to_owned())]);
        client.send(&bind_execute_sync("get", &["2"])).await;
        let answer = client.through_ready().await;
        assert_eq!(
            tags(&answer),
            b"2DCZ",
            "{:?}",
            sqlstate_and_message(&answer)
        );
        assert_eq!(row(&answer[1].1), vec![Some("5".to_owned())]);
    });
}

/// T-PG.10.1, T-PG.10.3: four sessions each prepare one `SELECT` and run it 50 times, each run's
/// Bind/Execute/Sync in one write, interleaved on one runtime. Expect: every run answers its own
/// parameter's row, on every session.
#[test]
fn t_pg_10_1_sessions_running_one_prepared_select_at_once_each_get_their_own_rows() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, 1 << 26, 8), |addr| async move {
        let mut setup = Client::connect(addr).await;
        setup.log_in().await;
        setup
            .ok("CREATE TABLE acc (aid int NOT NULL, abalance int)")
            .await;
        setup.ok("ALTER TABLE acc ADD PRIMARY KEY (aid)").await;
        for aid in 1..=200u32 {
            setup
                .ok(&format!(
                    "INSERT INTO acc(aid, abalance) VALUES ({aid}, {})",
                    aid * 3
                ))
                .await;
        }
        let mut clients = Vec::new();
        for _ in 0..4 {
            let mut client = Client::connect(addr).await;
            client.log_in().await;
            let mut prepare = parse("sel", "SELECT abalance FROM acc WHERE aid = $1");
            prepare.extend(frontend(b'S', b""));
            client.send(&prepare).await;
            assert_eq!(tags(&client.through_ready().await), b"1Z");
            clients.push(client);
        }
        for round in 0..50u32 {
            for (at, client) in clients.iter().enumerate() {
                let aid = 1 + (round * 4 + u32::try_from(at).unwrap()) % 200;
                client
                    .send(&bind_execute_sync("sel", &[&aid.to_string()]))
                    .await;
            }
            for (at, client) in clients.iter_mut().enumerate() {
                let aid = 1 + (round * 4 + u32::try_from(at).unwrap()) % 200;
                let answer = client.through_ready().await;
                assert_eq!(tags(&answer), b"2DCZ", "{answer:?}");
                assert_eq!(row(&answer[1].1), vec![Some((aid * 3).to_string())]);
            }
        }
    });
}
