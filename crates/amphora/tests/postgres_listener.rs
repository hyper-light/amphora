//! The PostgreSQL listener (docs/design/postgres.md, section 11's unit 2) over a real socket, driven
//! by a protocol client written here: SCRAM-SHA-256 against a verifier given in PostgreSQL's stored
//! form, a statement refused `0A000`, a session past `max_connections` or the memory budget refused
//! `53300` after its startup packet, a frame past the budget refused `53200`, and an invalid
//! startup length closed with nothing sent; and pgbench's and psql's statements on two sessions,
//! answered as a PostgreSQL 19 server answered them.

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

mod tpcb;

use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

use amphora::memory::{Budget, Reading, Readings, Use};
use amphora::postgres::execute::Database;
use amphora::postgres::listener::{Listener, StoredRoles};
use amphora::postgres::scram;
use hmac::{Hmac, Mac};
use hyper_rt::runtime::{LocalRuntime, Runtime, RuntimeConfig};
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

#[test]
fn t_pg_2_1_a_client_logs_in_with_scram_over_a_socket_and_a_statement_is_refused_0a000() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        // A set operation's rules aren't ported (section 3), so 19 takes it and the parser refuses it.
        client
            .send(&frontend(b'Q', b"SELECT 1 UNION SELECT 2\0"))
            .await;
        let (tag, body) = client.recv().await.unwrap();
        assert_eq!(tag, b'E');
        assert!(
            fields(&body).contains(&(b'C', "0A000".to_owned())),
            "{:?}",
            fields(&body)
        );
        assert_eq!(client.recv().await.unwrap(), (b'Z', b"I".to_vec()));
        client.send(&frontend(b'X', b"")).await;
        assert_eq!(client.recv().await, None, "Terminate closes the connection");
    });
}

#[test]
fn t_pg_2_2_a_session_past_max_connections_is_refused_53300_after_its_startup_packet() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 1), |addr| async move {
        let mut first = Client::connect(addr).await;
        first.log_in().await;
        let mut second = Client::connect(addr).await;
        second.send(&startup_packet()).await;
        let (tag, body) = second.recv().await.unwrap();
        assert_eq!(tag, b'E');
        let fields = fields(&body);
        assert!(fields.contains(&(b'S', "FATAL".to_owned())));
        assert!(fields.contains(&(b'C', "53300".to_owned())));
        assert!(fields.contains(&(b'M', "sorry, too many clients already".to_owned())));
        assert_eq!(second.recv().await, None);
        first.send(&frontend(b'Q', b"SELECT 1\0")).await;
        assert_eq!(
            first.recv().await.unwrap().0,
            b'T',
            "the live session still answers"
        );
    });
}

#[test]
fn t_pg_2_2_a_session_the_memory_budget_has_no_room_for_is_refused_53300() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, 0, 4), |addr| async move {
        let mut client = Client::connect(addr).await;
        client.send(&startup_packet()).await;
        let (tag, body) = client.recv().await.unwrap();
        assert_eq!(tag, b'E');
        assert!(fields(&body).contains(&(b'C', "53300".to_owned())));
        assert_eq!(client.recv().await, None);
    });
}

#[test]
fn t_pg_2_3_a_frame_past_the_memory_budget_is_refused_53200_before_it_is_held() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, 1 << 16, 4), |addr| async move {
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        // Only the header goes out: the refusal comes from its length alone.
        let mut header = vec![b'Q'];
        header.extend_from_slice(&(1u32 << 17).to_be_bytes());
        client.send(&header).await;
        let (tag, body) = client.recv().await.unwrap();
        assert_eq!(tag, b'E');
        let fields = fields(&body);
        assert!(fields.contains(&(b'S', "FATAL".to_owned())));
        assert!(fields.contains(&(b'C', "53200".to_owned())));
        assert_eq!(client.recv().await, None);
    });
}

/// T-PG.2.3, AC-MB.1.1 (REV-PG-W1B-R2 #6): what the client sent of a frame the budget refuses is
/// taken before the close. Do: log in under a 12 KiB budget, send a whole 12 KiB Query. Expect:
/// FATAL 53200, then the connection closes cleanly rather than with a reset.
#[test]
fn t_pg_2_3_a_whole_frame_past_the_memory_budget_is_refused_53200_and_closed_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, 12 * 1024, 4), |addr| async move {
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        let query = format!("select '{}'\0", "x".repeat(12 * 1024));
        client.send(&frontend(b'Q', query.as_bytes())).await;
        let (tag, body) = client.recv().await.unwrap();
        assert_eq!(tag, b'E');
        let fields = fields(&body);
        assert!(fields.contains(&(b'S', "FATAL".to_owned())), "{fields:?}");
        assert!(fields.contains(&(b'C', "53200".to_owned())), "{fields:?}");
        assert_eq!(client.recv().await, None, "closed, not reset");
    });
}

/// T-PG.2.3, AC-MB.1.1, AC-MB.1.2 (REV-PG-W1B-R2 #6): the room a session's input holds is charged
/// while it holds it, and given back when it is no longer needed: the room its startup read took
/// (`PQ_RECV_BUFFER_SIZE`, 8192 bytes, REL_19_0 src/backend/libpq/pqcomm.c) once the startup packet
/// is in, and the room a large frame took once it is stepped. Do: log in, run a short statement, go
/// idle. Expect: the session holds less than those 8192 bytes. Do: run a 12 KiB statement, go idle.
/// Expect: the session again holds less than 8192 bytes.
#[test]
fn t_pg_2_3_an_idle_sessions_input_room_is_given_back_after_startup_and_a_large_frame() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("postgres.db");
    let budget = Budget::new(Box::new(Limit(1 << 26)));
    let listener = Listener::new(
        stored_roles(),
        Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap(),
        std::sync::Arc::clone(&budget),
        4,
    )
    .unwrap();
    run(listener, move |addr| async move {
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        client.query("select 1").await;
        let idle = budget.held(Use::Sessions);
        assert!(
            idle < 8192,
            "an idle session's charge {idle} still holds its startup's room"
        );
        client
            .query(&format!("select '{}'", "x".repeat(12 * 1024)))
            .await;
        let after = budget.held(Use::Sessions);
        assert!(
            after < 8192,
            "an idle session's charge {after} still holds the room a 12 KiB frame took"
        );
    });
}

/// The SQLSTATE an answer was refused with, if it was.
fn refused_with(answer: &[(u8, Vec<u8>)]) -> Option<String> {
    let (tag, body) = answer.first()?;
    (*tag == b'E').then(|| {
        fields(body)
            .into_iter()
            .find_map(|(field, value)| if field == b'C' { Some(value) } else { None })
            .unwrap_or_default()
    })
}

/// T-PG.9.3 (PG-W1B item 5, PG-W3A): a foreign key added by ALTER TABLE holds over the wire as
/// PostgreSQL 19's does (`RI_FKey_check`, `RI_FKey_noaction_upd`, `RI_FKey_cascade_upd`,
/// src/backend/utils/adt/ri_triggers.c). Do: add `child_pid_fkey`, insert an orphan child, change
/// and truncate its referenced parent key, then add an `ON UPDATE CASCADE` key and change its
/// parent's key. Expect: ALTER TABLE; 23503 for the orphan and the change; TRUNCATE refused with
/// the parent kept; the referencing row following its parent's new key.
#[test]
fn t_pg_9_3_a_foreign_key_added_by_alter_table_is_enforced_over_the_wire() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        for sql in [
            "CREATE TABLE parent (id int4 NOT NULL)",
            "ALTER TABLE parent ADD PRIMARY KEY (id)",
            "CREATE TABLE child (pid int4)",
            "CREATE TABLE items (pid int4)",
            "INSERT INTO parent (id) VALUES (1)",
            "INSERT INTO parent (id) VALUES (2)",
            "INSERT INTO child (pid) VALUES (1)",
            "INSERT INTO items (pid) VALUES (2)",
        ] {
            let answer = client.query(sql).await;
            assert_eq!(refused_with(&answer), None, "{sql}: {answer:?}");
        }
        let answer = client
            .query(
                "ALTER TABLE child ADD CONSTRAINT child_pid_fkey FOREIGN KEY (pid) \
                 REFERENCES parent (id)",
            )
            .await;
        assert_eq!(answer[0], (b'C', b"ALTER TABLE\0".to_vec()), "{answer:?}");
        let answer = client.query("INSERT INTO child (pid) VALUES (99)").await;
        assert_eq!(
            refused_with(&answer).as_deref(),
            Some("23503"),
            "{answer:?}"
        );
        let answer = client.query("UPDATE parent SET id = 3 WHERE id = 1").await;
        assert_eq!(
            refused_with(&answer).as_deref(),
            Some("23503"),
            "{answer:?}"
        );
        let answer = client.query("TRUNCATE parent").await;
        assert_eq!(
            refused_with(&answer).as_deref(),
            Some("0A000"),
            "{answer:?}"
        );
        let answer = client.query("SELECT count(*) FROM parent").await;
        assert_eq!(answer[1], (b'D', b"\x00\x01\x00\x00\x00\x012".to_vec()));
        let answer = client
            .query(
                "ALTER TABLE items ADD CONSTRAINT items_pid_fkey FOREIGN KEY (pid) \
                 REFERENCES parent (id) ON UPDATE CASCADE",
            )
            .await;
        assert_eq!(answer[0], (b'C', b"ALTER TABLE\0".to_vec()), "{answer:?}");
        let answer = client.query("UPDATE parent SET id = 4 WHERE id = 2").await;
        assert_eq!(answer[0], (b'C', b"UPDATE 1\0".to_vec()), "{answer:?}");
        let answer = client.query("SELECT pid FROM items").await;
        assert_eq!(answer[1], (b'D', b"\x00\x01\x00\x00\x00\x014".to_vec()));
    });
}

/// T-PG.14.3, `AC-NS.2.1` (REV-PG-W1B-R3 P1): a READ COMMITTED transaction beside another
/// session's DDL is checked against the schema its statements ran with, not one an earlier
/// transaction of the session read. Do: s1 writes and reads `t`; s2 creates `u`; s1 runs `BEGIN`,
/// an INSERT and `COMMIT`. Do: s1 runs `BEGIN` and reads `t`; s2 creates `v`; s1 runs an INSERT and
/// `COMMIT`. Expect: no statement refused, both COMMITs answered `COMMIT`, and s1 reads all three
/// rows. (`SAVEPOINT` has no ported action over the wire yet, `0A000`.)
#[test]
fn t_pg_14_3_a_transaction_beside_another_sessions_ddl_commits() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut first = Client::connect(addr).await;
        first.log_in().await;
        let mut second = Client::connect(addr).await;
        second.log_in().await;
        for sql in [
            "CREATE TABLE t (id int4)",
            "INSERT INTO t (id) VALUES (0)",
            "SELECT 1 FROM t",
        ] {
            let answer = first.query(sql).await;
            assert_eq!(refused_with(&answer), None, "{sql}: {answer:?}");
        }
        for (before, ddl, after) in [
            (
                &[][..],
                "CREATE TABLE u (id int4)",
                &["BEGIN", "INSERT INTO t (id) VALUES (1)"][..],
            ),
            (
                &["BEGIN", "SELECT 1 FROM t"][..],
                "CREATE TABLE v (id int4)",
                &["INSERT INTO t (id) VALUES (2)"][..],
            ),
        ] {
            for sql in before {
                let answer = first.query(sql).await;
                assert_eq!(refused_with(&answer), None, "{sql}: {answer:?}");
            }
            let answer = second.query(ddl).await;
            assert_eq!(refused_with(&answer), None, "{ddl}: {answer:?}");
            for sql in after {
                let answer = first.query(sql).await;
                assert_eq!(refused_with(&answer), None, "{sql}: {answer:?}");
            }
            let answer = first.query("COMMIT").await;
            assert_eq!(
                answer[0],
                (b'C', b"COMMIT\0".to_vec()),
                "after {ddl}: {answer:?}"
            );
        }
        let answer = first.query("SELECT count(*) FROM t").await;
        assert_eq!(answer[1], (b'D', b"\x00\x01\x00\x00\x00\x013".to_vec()));
    });
}

#[test]
fn t_pg_2_4_an_invalid_startup_length_closes_with_nothing_sent() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        for length in [7u32, 10_009, u32::MAX] {
            let mut client = Client::connect(addr).await;
            client.send(&length.to_be_bytes()).await;
            assert_eq!(
                client.recv().await,
                None,
                "length {length}: closed with nothing sent"
            );
        }
    });
}

/// T-PG.9.3: the statements psql and pgbench send (pgbench's tables, its rows, its TPC-B script on two
/// sessions statement by statement, ROLLBACK, comparisons, refusals, several statements in one Query),
/// each a Query to the listener, answer as a PostgreSQL 19.0 server answered the same statements
/// (scripts/postgres-tpcb-answers.sh): every message of each, but a table's OID, a CURRENT_TIMESTAMP's
/// value, and an error's or a notice's source file, line and routine.
#[test]
fn t_pg_9_3_psql_and_pgbench_statements_answer_as_a_19_server_does() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut sessions = BTreeMap::new();
        for name in ["s1", "s2"] {
            let mut client = Client::connect(addr).await;
            client.log_in().await;
            sessions.insert(name.to_owned(), client);
        }
        let answers = tpcb::answers(include_str!("tpcb/listener-answers.txt"));
        let statements: Vec<&str> = include_str!("tpcb/listener.txt").lines().collect();
        assert_eq!(answers.len(), statements.len());
        let mut wrong = Vec::new();
        let mut compared = 0;
        for ((session, sql, theirs), line) in answers.iter().zip(statements) {
            assert_eq!(line, format!("{session}|{sql}"));
            let ours = sessions.get_mut(session).unwrap().query(sql).await;
            let (got, want) = (tpcb::told(sql, &ours), tpcb::told(sql, theirs));
            compared += want.len();
            if got != want {
                wrong.push(format!(
                    "{session}|{sql}:\n  here: {got:#?}\n  19:   {want:#?}"
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        assert!(
            compared > 200,
            "every message of every statement is compared: {compared}"
        );
    });
}

/// T-PG.9.3: a client that ends its session in an open transaction leaves none of its writes, and
/// nothing held: the row it wrote is another session's to write.
#[test]
fn t_pg_9_3_a_session_that_ends_in_a_transaction_leaves_nothing_of_it() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut first = Client::connect(addr).await;
        first.log_in().await;
        for sql in [
            "create table t(a int not null, b int)",
            "insert into t(a, b) values (1, 10)",
            "begin",
            "update t set b = 20 where a = 1",
        ] {
            let answer = first.query(sql).await;
            assert_eq!(answer[0].0, b'C', "{sql}: {answer:?}");
        }
        first.send(&frontend(b'X', b"")).await;
        assert_eq!(first.recv().await, None, "Terminate closes the connection");
        let mut second = Client::connect(addr).await;
        second.log_in().await;
        let answer = second.query("update t set b = b + 1 where a = 1").await;
        assert_eq!(answer[0], (b'C', b"UPDATE 1\0".to_vec()));
        let answer = second.query("select b from t where a = 1").await;
        assert_eq!(answer[1], (b'D', b"\x00\x01\x00\x00\x00\x0211".to_vec()));
    });
}

/// T-PG.14.3: over sockets, a session whose statement waits for a row another session's open
/// transaction changed is answered when that transaction commits, and stops no other: a third
/// session's statement is answered meanwhile.
#[test]
fn t_pg_14_3_a_waiting_session_holds_no_other_and_is_answered_when_its_holder_commits() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut clients = Vec::new();
        for _ in 0..3 {
            let mut client = Client::connect(addr).await;
            client.log_in().await;
            clients.push(client);
        }
        let [holder, waiter, other] = clients.as_mut_slice() else {
            panic!("three clients");
        };
        for sql in [
            "create table t(a int not null, b int)",
            "insert into t(a, b) values (1, 10)",
            "begin",
            "update t set b = b + 1 where a = 1",
        ] {
            let answer = holder.query(sql).await;
            assert_eq!(answer[0].0, b'C', "{sql}: {answer:?}");
        }
        let mut body = b"update t set b = b + 100 where a = 1".to_vec();
        body.push(0);
        waiter.send(&frontend(b'Q', &body)).await;
        let answer = other.query("select b from t where a = 1").await;
        assert_eq!(answer[1], (b'D', b"\x00\x01\x00\x00\x00\x0210".to_vec()));
        let answer = holder.query("commit").await;
        assert_eq!(answer[0], (b'C', b"COMMIT\0".to_vec()));
        assert_eq!(
            waiter.recv().await,
            Some((b'C', b"UPDATE 1\0".to_vec())),
            "the statement that waited applies to the committed value"
        );
        assert_eq!(waiter.recv().await, Some((b'Z', b"I".to_vec())));
        let answer = other.query("select b from t where a = 1").await;
        assert_eq!(answer[1], (b'D', b"\x00\x01\x00\x00\x00\x03111".to_vec()));
    });
}

/// T-PG.14.3: over sockets, a write sent in one burst with a statement that then waits for a row
/// another session's open transaction changed is answered while that transaction is still open,
/// once its own commit is durable, and the statement that waited is answered when the holder
/// commits (REV-W4-A1-R2-GEMINI attack1). Were the first answer held behind the wait, this test
/// would read nothing until a commit it never sends.
#[test]
fn t_pg_14_3_a_write_pipelined_before_a_lock_wait_is_answered_while_the_holder_is_open() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut holder = Client::connect(addr).await;
        holder.log_in().await;
        let mut waiter = Client::connect(addr).await;
        waiter.log_in().await;
        for sql in [
            "create table t(a int not null, b int)",
            "insert into t(a, b) values (1, 10)",
            "insert into t(a, b) values (2, 20)",
            "begin",
            "update t set b = b + 1 where a = 2",
        ] {
            let answer = holder.query(sql).await;
            assert_eq!(answer[0].0, b'C', "{sql}: {answer:?}");
        }
        let mut burst = Vec::new();
        for sql in [
            "update t set b = b + 1 where a = 1",
            "update t set b = b + 100 where a = 2",
        ] {
            let mut body = sql.as_bytes().to_vec();
            body.push(0);
            burst.extend_from_slice(&frontend(b'Q', &body));
        }
        waiter.send(&burst).await;
        assert_eq!(
            waiter.recv().await,
            Some((b'C', b"UPDATE 1\0".to_vec())),
            "the write before the wait is answered while the holder is open"
        );
        assert_eq!(waiter.recv().await, Some((b'Z', b"I".to_vec())));
        let answer = holder.query("commit").await;
        assert_eq!(answer[0], (b'C', b"COMMIT\0".to_vec()));
        assert_eq!(waiter.recv().await, Some((b'C', b"UPDATE 1\0".to_vec())));
        assert_eq!(waiter.recv().await, Some((b'Z', b"I".to_vec())));
        let answer = holder.query("select b from t where a = 1").await;
        assert_eq!(answer[1], (b'D', b"\x00\x01\x00\x00\x00\x0211".to_vec()));
        let answer = holder.query("select b from t where a = 2").await;
        assert_eq!(answer[1], (b'D', b"\x00\x01\x00\x00\x00\x03121".to_vec()));
    });
}

/// T-PG.15.3: over sockets, the two deadlines end a wait by themselves: of two sessions that wait for
/// each other, the one whose `deadlock_timeout` passes is refused `40P01` and the other, whose own
/// is far off, is answered; and a wait longer than its `lock_timeout` is refused `55P03`.
#[test]
fn t_pg_15_3_a_deadlock_and_a_lock_timeout_end_a_wait_by_themselves() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut clients = Vec::new();
        for _ in 0..2 {
            let mut client = Client::connect(addr).await;
            client.log_in().await;
            clients.push(client);
        }
        let [first, second] = clients.as_mut_slice() else {
            panic!("two clients");
        };
        for sql in [
            "create table t(a int not null, b int)",
            "insert into t(a, b) values (1, 10)",
            "insert into t(a, b) values (2, 20)",
            "begin",
            "set deadlock_timeout = '1h'",
            "update t set b = b + 1 where a = 1",
        ] {
            let answer = first.query(sql).await;
            assert_eq!(answer[0].0, b'C', "{sql}: {answer:?}");
        }
        for sql in [
            "begin",
            "set deadlock_timeout = '1ms'",
            "update t set b = b + 1 where a = 2",
        ] {
            let answer = second.query(sql).await;
            assert_eq!(answer[0].0, b'C', "{sql}: {answer:?}");
        }
        first
            .send(&frontend(b'Q', b"update t set b = b + 1 where a = 2\0"))
            .await;
        let answer = second.query("update t set b = b + 1 where a = 1").await;
        let refused = |answer: &[(u8, Vec<u8>)], code: &[u8]| {
            answer[0].0 == b'E' && answer[0].1.windows(code.len()).any(|w| w == code)
        };
        assert!(refused(&answer, b"C40P01"), "{answer:?}");
        assert_eq!(
            first.recv().await,
            Some((b'C', b"UPDATE 1\0".to_vec())),
            "the victim's refusal lets the other go on before its ROLLBACK"
        );
        assert_eq!(first.recv().await, Some((b'Z', b"T".to_vec())));
        second.query("rollback").await;
        second.query("set lock_timeout = '1ms'").await;
        let answer = second.query("update t set b = b + 1 where a = 1").await;
        assert!(refused(&answer, b"C55P03"), "{answer:?}");
        first.query("commit").await;
        let answer = second.query("update t set b = b + 1 where a = 1").await;
        assert_eq!(answer[0], (b'C', b"UPDATE 1\0".to_vec()));
    });
}

/// Parse, Bind of text parameters and Execute of the unnamed statement and portal.
fn statement(sql: &str, params: &[&str]) -> Vec<u8> {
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

/// T-PG.10.2: over sockets, an Execute that waits for a row another session's open transaction changed
/// is answered once that transaction ends, and what a Flush before it asked for is sent meanwhile; one
/// whose `lock_timeout` passes is refused, and the messages until Sync with it, and what its transaction
/// had changed is gone.
#[test]
fn t_pg_10_2_an_execute_waits_and_what_was_flushed_before_it_is_sent() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut clients = Vec::new();
        for _ in 0..2 {
            let mut client = Client::connect(addr).await;
            client.log_in().await;
            clients.push(client);
        }
        let [holder, waiter] = clients.as_mut_slice() else {
            panic!("two clients");
        };
        for sql in [
            "create table t(a int not null, b int)",
            "insert into t(a, b) values (1, 10)",
            "insert into t(a, b) values (2, 20)",
            "begin",
            "update t set b = b + 1 where a = 1",
        ] {
            let answer = holder.query(sql).await;
            assert_eq!(answer[0].0, b'C', "{sql}: {answer:?}");
        }
        let mut batch = statement("select b from t where a = $1", &["1"]);
        batch.extend(frontend(b'H', b""));
        batch.extend(statement(
            "update t set b = b + $1 where a = $2",
            &["100", "1"],
        ));
        batch.extend(frontend(b'S', b""));
        waiter.send(&batch).await;
        for expected in [
            (b'1', Vec::new()),
            (b'2', Vec::new()),
            (b'D', b"\x00\x01\x00\x00\x00\x0210".to_vec()),
            (b'C', b"SELECT 1\0".to_vec()),
        ] {
            assert_eq!(
                waiter.recv().await,
                Some(expected),
                "flushed before the wait"
            );
        }
        let answer = holder.query("commit").await;
        assert_eq!(answer[0], (b'C', b"COMMIT\0".to_vec()));
        for expected in [
            (b'1', Vec::new()),
            (b'2', Vec::new()),
            (b'C', b"UPDATE 1\0".to_vec()),
            (b'Z', b"I".to_vec()),
        ] {
            assert_eq!(waiter.recv().await, Some(expected), "once the holder ended");
        }
        let answer = holder.query("select b from t where a = 1").await;
        assert_eq!(answer[1], (b'D', b"\x00\x01\x00\x00\x00\x03111".to_vec()));

        waiter.query("set lock_timeout = '1ms'").await;
        holder.query("begin").await;
        holder.query("update t set b = 0 where a = 1").await;
        let mut batch = statement("update t set b = $1 where a = 2", &["21"]);
        batch.extend(statement("update t set b = $1 where a = 1", &["2"]));
        batch.extend(statement("select b from t where a = 2", &[]));
        batch.extend(frontend(b'S', b""));
        waiter.send(&batch).await;
        for tag in *b"12C12" {
            assert_eq!(waiter.recv().await.unwrap().0, tag);
        }
        let (tag, body) = waiter.recv().await.unwrap();
        assert_eq!(tag, b'E');
        assert!(fields(&body).contains(&(b'C', "55P03".to_owned())));
        assert_eq!(waiter.recv().await, Some((b'Z', b"I".to_vec())));
        holder.query("rollback").await;
        let answer = holder.query("select b from t where a = 2").await;
        assert_eq!(
            answer[1],
            (b'D', b"\x00\x01\x00\x00\x00\x0220".to_vec()),
            "the refusal undid the Execute before it"
        );
    });
}

/// T-PG.10.3: a session's prepared statements are charged to the process's budget: one there is no room
/// for is refused `53200`, the session goes on, and the room a Close gives back is the next one's.
#[test]
fn t_pg_10_3_prepared_statements_are_charged_to_the_budget() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, 1 << 16, 4), |addr| async move {
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        let parse = |name: &str| {
            let mut body = name.as_bytes().to_vec();
            body.extend_from_slice(b"\0SELECT 1 + 2 + 3\0\0\0");
            frontend(b'P', &body)
        };
        let sync = frontend(b'S', b"");
        let mut held = 0;
        let refused = loop {
            client.send(&parse(&format!("s{held}"))).await;
            client.send(&sync).await;
            let (tag, body) = client.recv().await.unwrap();
            assert_eq!(client.recv().await, Some((b'Z', b"I".to_vec())));
            if tag == b'E' {
                break fields(&body);
            }
            assert_eq!(tag, b'1');
            held += 1;
            assert!(held < 10_000, "65,536 bytes hold this many statements");
        };
        assert!(held > 0);
        assert!(refused.contains(&(b'S', "ERROR".to_owned())), "{refused:?}");
        assert!(refused.contains(&(b'C', "53200".to_owned())), "{refused:?}");
        client.send(&frontend(b'C', b"Ss0\0")).await;
        client.send(&parse("s0")).await;
        client.send(&sync).await;
        for tag in *b"31Z" {
            assert_eq!(client.recv().await.unwrap().0, tag);
        }
    });
}

/// A listener on a database of `dir`'s whose sessions are charged to `budget`.
fn listener_charged_to(dir: &tempfile::TempDir, budget: &Arc<Budget>, max: usize) -> Listener {
    listener_in(dir.path(), budget, max)
}

/// A listener on a database in `dir` whose sessions are charged to `budget`.
fn listener_in(dir: &std::path::Path, budget: &Arc<Budget>, max: usize) -> Listener {
    let path = dir.join("postgres.db");
    Listener::new(
        stored_roles(),
        Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap(),
        Arc::clone(budget),
        max,
    )
    .unwrap()
}

/// Waits until the sessions hold exactly `bytes`: the fact a server on other threads reaches.
fn until_held(budget: &Budget, bytes: u64) {
    let guard = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while budget.held(Use::Sessions) != bytes {
        assert!(
            std::time::Instant::now() < guard,
            "the sessions hold {} bytes, not {bytes}",
            budget.held(Use::Sessions)
        );
        std::thread::yield_now();
    }
}

/// Waits until the sessions hold something below one receive buffer (8192 bytes): one session
/// admitted and waiting with no frame begun. What they hold then.
fn until_one_waits(budget: &Budget, before: u64) -> u64 {
    let guard = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let held = budget.held(Use::Sessions);
        if held > before && held - before < 8192 {
            return held - before;
        }
        assert!(std::time::Instant::now() < guard, "no session was admitted");
        std::thread::yield_now();
    }
}

/// T-PG.2.2, AC-T1.1.1 (docs/design/daemon.md section 1): `amphora postgres` serves on every shard
/// of one runtime, and `max_connections` holds for the process, not for a shard. Do: serve on 4
/// shards with `max_connections` 16, log 16 clients in in turn, each answering `select 1`, then
/// send a 17th's startup packet. Expect: the 16 are open on more than one shard, and the 17th,
/// whichever shard has it, is refused 53300.
#[test]
fn t_pg_2_2_all_core_sessions_spread_over_shards_and_max_connections_holds_for_the_process() {
    let dir = tempfile::tempdir().unwrap();
    let server = Runtime::start(&RuntimeConfig {
        shards: 4,
        ..config()
    })
    .unwrap();
    let serving = Rc::new(
        Arc::new(listener(&dir, u64::MAX, 16))
            .serve_all(&server, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 64)
            .unwrap(),
    );
    let addr = serving.local_addr();
    let seen = Rc::clone(&serving);
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async move {
        let mut clients = Vec::new();
        for _ in 0..16 {
            let mut client = Client::connect(addr).await;
            client.log_in().await;
            assert_eq!(refused_with(&client.query("select 1").await), None);
            clients.push(client);
        }
        let open = seen.open();
        assert!(
            open.iter().filter(|(_, n)| *n > 0).count() > 1,
            "16 sessions open on one shard: {open:?}"
        );
        let mut past = Client::connect(addr).await;
        past.send(&startup_packet()).await;
        let (tag, body) = past.recv().await.unwrap();
        assert_eq!(tag, b'E');
        assert!(fields(&body).contains(&(b'C', "53300".to_owned())));
        assert_eq!(past.recv().await, None);
        drop(clients);
    })
    .unwrap();
    drop(serving);
    server.shutdown().unwrap();
}

/// T-PG.2.2 (docs/design/daemon.md section 1): a connection takes its place among
/// `max_connections` when it is accepted, before it authenticates, on whichever shard it is
/// handed to, as a PostgreSQL backend does. Do: serve on 4 shards with `max_connections` 2; open
/// two connections that send nothing; send a third's startup packet; close one of the two; log a
/// fourth in. Expect: the third is refused 53300; the fourth logs in once the closed one's place
/// is given back.
#[test]
fn t_pg_2_2_connections_yet_to_authenticate_hold_their_places_on_every_shard() {
    let dir = tempfile::tempdir().unwrap();
    let budget = Budget::new(Box::new(Limit(u64::MAX)));
    let server = Runtime::start(&RuntimeConfig {
        shards: 4,
        ..config()
    })
    .unwrap();
    let serving = Arc::new(listener_charged_to(&dir, &budget, 2))
        .serve_all(&server, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 64)
        .unwrap();
    let addr = serving.local_addr();
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async move {
        let first = Client::connect(addr).await;
        let one = until_one_waits(&budget, 0);
        let second = Client::connect(addr).await;
        until_held(&budget, 2 * one);
        let mut third = Client::connect(addr).await;
        third.send(&startup_packet()).await;
        let (tag, body) = third.recv().await.unwrap();
        assert_eq!(tag, b'E');
        assert!(fields(&body).contains(&(b'C', "53300".to_owned())));
        assert_eq!(third.recv().await, None);
        drop(first);
        until_held(&budget, one);
        let mut fourth = Client::connect(addr).await;
        fourth.log_in().await;
        assert_eq!(refused_with(&fourth.query("select 1").await), None);
        drop((second, fourth));
    })
    .unwrap();
    drop(serving);
    server.shutdown().unwrap();
}

/// AC-MB.1.2, T-PG.2.3 (docs/design/daemon.md section 3; REV-W4-A1-GEMINI P3 #5): a session
/// waiting for its client holds no receive buffer, however large its last burst or frame was. Do:
/// log in and answer `select 1`, note what the sessions hold, then three times run a 64-query burst
/// sent in one write and a 12 KiB statement. Expect: what they hold after `select 1` is less than
/// one receive buffer (8192 bytes), and idle after each round they hold exactly that again.
#[test]
fn t_pg_2_3_a_warmed_session_holds_no_receive_room_once_idle() {
    let dir = tempfile::tempdir().unwrap();
    let budget = Budget::new(Box::new(Limit(1 << 26)));
    let listener = listener_charged_to(&dir, &budget, 4);
    run(listener, move |addr| async move {
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        assert_eq!(refused_with(&client.query("select 1").await), None);
        let alone = budget.held(Use::Sessions);
        assert!(alone < 8192, "an idle session holds {alone} bytes");
        let burst: Vec<u8> = (0..64)
            .flat_map(|_| frontend(b'Q', b"select 1\0"))
            .collect();
        let large = format!("select '{}'", "x".repeat(12 * 1024));
        for round in 0..3 {
            client.send(&burst).await;
            for _ in 0..64 {
                loop {
                    let (tag, _) = client.recv().await.unwrap();
                    assert_ne!(tag, b'E', "round {round}");
                    if tag == b'Z' {
                        break;
                    }
                }
            }
            assert_eq!(refused_with(&client.query(&large).await), None);
            let idle = budget.held(Use::Sessions);
            assert_eq!(
                idle, alone,
                "round {round}: idle held {idle}, alone {alone}"
            );
        }
    });
}

/// A budget whose limit the test moves while sessions run.
struct Movable(Arc<std::sync::atomic::AtomicU64>);

impl Readings for Movable {
    fn read(&self) -> Reading {
        Reading {
            limit: Some(self.0.load(std::sync::atomic::Ordering::Acquire)),
            resident: None,
        }
    }
}

/// T-PG.2.3, AC-MB.1.2 (REV-W4-A1-GEMINI P1 #4: a frame split across reads asked for twice its
/// room). Do: serve on another runtime; log in, answer `select 1` and let the session go idle;
/// leave the sessions 12 KiB more than they hold; send the 5-byte header of a 14-byte `select 1`,
/// wait until the session has taken its read's charge, then send the other 9 bytes. Expect: the
/// query answered, no 53200, and the session idle again holding what it held before.
#[test]
fn t_pg_2_3_a_query_split_across_reads_is_answered_within_one_receive_buffer() {
    let dir = tempfile::tempdir().unwrap();
    let limit = Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX));
    let budget = Budget::new(Box::new(Movable(Arc::clone(&limit))));
    let server = Runtime::start(&RuntimeConfig {
        shards: 2,
        ..config()
    })
    .unwrap();
    let serving = Arc::new(listener_charged_to(&dir, &budget, 4))
        .serve_all(&server, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 16)
        .unwrap();
    let addr = serving.local_addr();
    let mut rt = LocalRuntime::new(&config()).unwrap();
    rt.block_on(async move {
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        assert_eq!(refused_with(&client.query("select 1").await), None);
        let alone = until_one_waits(&budget, 0);
        limit.store(alone + 12 * 1024, std::sync::atomic::Ordering::Release);
        let query = frontend(b'Q', b"select 1\0");
        assert_eq!(query.len(), 14);
        client.send(&query[..5]).await;
        until_held(&budget, alone + 8192);
        client.send(&query[5..]).await;
        let mut answer = Vec::new();
        loop {
            let message = client.recv().await.unwrap();
            let ended = message.0 == b'Z';
            answer.push(message);
            if ended {
                break;
            }
        }
        assert_eq!(refused_with(&answer), None, "{answer:?}");
        until_held(&budget, alone);
    })
    .unwrap();
    drop(serving);
    server.shutdown().unwrap();
}

/// AC-T1.1.1, T-PG.2.3 (REV-W4-A1-GEMINI P1 #3; CLAUDE.md section 3): a client that sends a
/// statement and closes its side still reads the answer. Do: log in, send an INSERT and shut the
/// write side at once; read to the end. Expect: CommandComplete `INSERT 0 1` and ReadyForQuery,
/// then the server's close; another session reads the row.
#[test]
fn t_pg_2_3_a_client_that_closes_its_side_after_a_statement_reads_its_answer() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut setup = Client::connect(addr).await;
        setup.log_in().await;
        assert_eq!(
            refused_with(&setup.query("create table hc(v int not null)").await),
            None
        );
        let mut client = Client::connect(addr).await;
        client.log_in().await;
        client
            .send(&frontend(b'Q', b"insert into hc(v) values (7)\0"))
            .await;
        client
            .stream
            .shutdown(hyper_rt::tcp::Shutdown::Write)
            .unwrap();
        assert_eq!(client.recv().await, Some((b'C', b"INSERT 0 1\0".to_vec())));
        assert_eq!(client.recv().await, Some((b'Z', b"I".to_vec())));
        assert_eq!(client.recv().await, None);
        let answer = setup.query("select v from hc").await;
        assert_eq!(answer[1], (b'D', b"\x00\x01\x00\x00\x00\x017".to_vec()));
    });
}

/// T-PG.14.3, T-PG.2.3 (REV-W4-A1-GEMINI P2): a statement that waits for a row lock does not hold
/// back the answers of the statements pipelined before it. Do: one session holds row 2 in an open
/// transaction; another, whose `lock_timeout` (30 s) only guards the test from hanging, sends a
/// `select` of row 1 and an `update` of row 2 in one write. Expect: the select's answer, through
/// its ReadyForQuery, before the holder ends; then, once it commits, `UPDATE 1`.
#[test]
fn t_pg_14_3_a_statement_waiting_for_a_lock_does_not_hold_back_earlier_answers() {
    let dir = tempfile::tempdir().unwrap();
    run(listener(&dir, u64::MAX, 4), |addr| async move {
        let mut clients = Vec::new();
        for _ in 0..2 {
            let mut client = Client::connect(addr).await;
            client.log_in().await;
            clients.push(client);
        }
        let [holder, waiter] = clients.as_mut_slice() else {
            panic!("two clients");
        };
        for sql in [
            "create table lk(a int not null, b int)",
            "insert into lk(a, b) values (1, 10)",
            "insert into lk(a, b) values (2, 20)",
            "begin",
            "update lk set b = 21 where a = 2",
        ] {
            let answer = holder.query(sql).await;
            assert_eq!(answer[0].0, b'C', "{sql}: {answer:?}");
        }
        assert_eq!(
            refused_with(&waiter.query("set lock_timeout = '30s'").await),
            None
        );
        let mut pipeline = frontend(b'Q', b"select b from lk where a = 1\0");
        pipeline.extend(frontend(b'Q', b"update lk set b = 99 where a = 2\0"));
        waiter.send(&pipeline).await;
        assert_eq!(waiter.recv().await.unwrap().0, b'T');
        for expected in [
            (b'D', b"\x00\x01\x00\x00\x00\x0210".to_vec()),
            (b'C', b"SELECT 1\0".to_vec()),
            (b'Z', b"I".to_vec()),
        ] {
            assert_eq!(
                waiter.recv().await,
                Some(expected),
                "before the holder ends"
            );
        }
        let answer = holder.query("commit").await;
        assert_eq!(answer[0], (b'C', b"COMMIT\0".to_vec()));
        assert_eq!(waiter.recv().await, Some((b'C', b"UPDATE 1\0".to_vec())));
        assert_eq!(waiter.recv().await, Some((b'Z', b"I".to_vec())));
    });
}

/// The environment variable naming the directory a child of this binary runs a refusing-disk
/// test in.
#[cfg(unix)]
const REFUSING_DISK: &str = "AMPHORA_TEST_REFUSING_DISK";

/// Runs `refused` in a child of this test binary with SIGXFSZ ignored, so a write past the file
/// size limit `refused` lowers fails `EFBIG` rather than killing it (POSIX `setrlimit`); the test
/// passes when the child's does.
#[cfg(unix)]
fn on_a_refusing_disk(name: &str, refused: fn(&std::path::Path)) {
    if let Some(dir) = std::env::var_os(REFUSING_DISK) {
        refused(std::path::Path::new(&dir));
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let ran = std::process::Command::new("/bin/sh")
        .arg("-c")
        .arg("trap '' XFSZ; exec \"$0\" \"$@\"")
        .arg(std::env::current_exe().unwrap())
        .args([name, "--exact", "--nocapture", "--test-threads=1"])
        .env(REFUSING_DISK, dir.path())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&ran.stdout);
    let stderr = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}\n{stderr}");
}

/// Lowers the file size limit to nothing, so every write to a file fails `EFBIG`; the limit it
/// replaced.
#[cfg(unix)]
fn refuse_every_write() -> rustix::process::Rlimit {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
    let open = getrlimit(Resource::Fsize);
    setrlimit(
        Resource::Fsize,
        Rlimit {
            current: Some(0),
            maximum: open.maximum,
        },
    )
    .unwrap();
    open
}

/// Bind of prepared statement `name` to the unnamed portal, Execute and Sync.
fn bind_execute_sync(name: &str) -> Vec<u8> {
    let mut bind = vec![0];
    bind.extend_from_slice(name.as_bytes());
    bind.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0]);
    let mut unit = frontend(b'B', &bind);
    unit.extend(frontend(b'E', &[0, 0, 0, 0, 0]));
    unit.extend(frontend(b'S', b""));
    unit
}

/// AC-T1.1.1, T-PG.10.1, T-PG.2.3 (REV-W4-A1-GEMINI P0): a frame refused 53200 never sends an
/// answer that waits on a commit before that commit is durable. Do: under a 64 KiB budget, prepare
/// an UPDATE; on a disk that refuses every write, send in one write its Bind/Execute/Sync and the
/// header of a 128 KiB Query. Expect: BindComplete, the commit refused 58030 (never `UPDATE 1`)
/// and ReadyForQuery, then FATAL 53200 and the close.
#[cfg(unix)]
#[test]
fn t_pg_2_3_a_frame_refused_53200_never_acknowledges_a_commit_before_it_is_durable() {
    on_a_refusing_disk(
        "t_pg_2_3_a_frame_refused_53200_never_acknowledges_a_commit_before_it_is_durable",
        |dir| {
            let budget = Budget::new(Box::new(Limit(1 << 16)));
            run(listener_in(dir, &budget, 4), |addr| async move {
                let mut client = Client::connect(addr).await;
                client.log_in().await;
                for sql in [
                    "create table t(id int not null, v int)",
                    "insert into t(id, v) values (1, 10)",
                ] {
                    assert_eq!(refused_with(&client.query(sql).await), None, "{sql}");
                }
                let mut prepare = frontend(b'P', b"u1\0update t set v = 99 where id = 1\0\0\0");
                prepare.extend(frontend(b'S', b""));
                client.send(&prepare).await;
                assert_eq!(client.recv().await.unwrap().0, b'1');
                assert_eq!(client.recv().await.unwrap().0, b'Z');
                let open = refuse_every_write();
                let mut burst = bind_execute_sync("u1");
                burst.push(b'Q');
                burst.extend_from_slice(&(1u32 << 17).to_be_bytes());
                client.send(&burst).await;
                let mut answers = Vec::new();
                while let Some(message) = client.recv().await {
                    answers.push(message);
                }
                rustix::process::setrlimit(rustix::process::Resource::Fsize, open).unwrap();
                let tags: Vec<u8> = answers.iter().map(|(tag, _)| *tag).collect();
                assert_eq!(tags, b"2EZE".to_vec(), "{answers:?}");
                assert!(fields(&answers[1].1).contains(&(b'C', "58030".to_owned())));
                assert!(fields(&answers[3].1).contains(&(b'C', "53200".to_owned())));
            });
        },
    );
}

/// AC-T1.1.1, T-PG.10.1 (REV-W4-A1-GEMINI P1 #2): answers that wait on no commit leave intact
/// when a commit pipelined after them is refused by the disk, even once a failed flush is known.
/// Do: a first session prepares an UPDATE, a second prepares another; on a disk that refuses every
/// write, run the first's, so the flush failure is already recorded; then the second sends in one
/// write a `set` (session state alone, so its answer waits on no commit) and its UPDATE's
/// Bind/Execute/Sync. Expect: the first refused 58030; the second's `SET` answered by
/// CommandComplete `SET` and ReadyForQuery, never by an ErrorResponse; then BindComplete, its
/// commit refused 58030 and ReadyForQuery.
#[cfg(unix)]
#[test]
fn t_pg_10_1_answers_before_a_commit_the_disk_refuses_leave_intact() {
    on_a_refusing_disk(
        "t_pg_10_1_answers_before_a_commit_the_disk_refuses_leave_intact",
        |dir| {
            let budget = Budget::new(Box::new(Limit(u64::MAX)));
            run(listener_in(dir, &budget, 4), |addr| async move {
                let mut clients = Vec::new();
                for _ in 0..2 {
                    let mut client = Client::connect(addr).await;
                    client.log_in().await;
                    clients.push(client);
                }
                let [first, second] = clients.as_mut_slice() else {
                    panic!("two clients");
                };
                for sql in [
                    "create table ff(id int not null, v int)",
                    "insert into ff(id, v) values (1, 100)",
                    "insert into ff(id, v) values (2, 200)",
                ] {
                    assert_eq!(refused_with(&first.query(sql).await), None, "{sql}");
                }
                for (client, parse) in [
                    (
                        &mut *first,
                        &b"u\0update ff set v = 222 where id = 2\0\0\0"[..],
                    ),
                    (
                        &mut *second,
                        &b"u\0update ff set v = 111 where id = 1\0\0\0"[..],
                    ),
                ] {
                    let mut prepare = frontend(b'P', parse);
                    prepare.extend(frontend(b'S', b""));
                    client.send(&prepare).await;
                    for tag in *b"1Z" {
                        assert_eq!(client.recv().await.unwrap().0, tag);
                    }
                }
                let open = refuse_every_write();
                first.send(&bind_execute_sync("u")).await;
                let mut primed = Vec::new();
                for _ in 0..3 {
                    primed.push(first.recv().await.unwrap());
                }
                assert_eq!(primed[1].0, b'E', "{primed:?}");
                assert!(fields(&primed[1].1).contains(&(b'C', "58030".to_owned())));
                let mut pipeline = frontend(b'Q', b"set lock_timeout = '1s'\0");
                pipeline.extend(bind_execute_sync("u"));
                second.send(&pipeline).await;
                let mut answers = Vec::new();
                while answers.iter().filter(|(tag, _)| *tag == b'Z').count() < 2 {
                    answers.push(second.recv().await.unwrap());
                }
                rustix::process::setrlimit(rustix::process::Resource::Fsize, open).unwrap();
                let set = answers.iter().position(|(tag, _)| *tag == b'Z').unwrap();
                assert!(
                    answers[..set].contains(&(b'C', b"SET\0".to_vec())),
                    "{answers:?}"
                );
                assert!(
                    answers[..set].iter().all(|(tag, _)| *tag != b'E'),
                    "{answers:?}"
                );
                let tags: Vec<u8> = answers[set..].iter().map(|(tag, _)| *tag).collect();
                assert_eq!(tags, b"Z2EZ".to_vec(), "{answers:?}");
                assert!(fields(&answers[set + 2].1).contains(&(b'C', "58030".to_owned())));
            });
        },
    );
}

/// A holder with row 2 of `lk(a, b)` locked in its open transaction, and a waiter whose
/// `lock_timeout` (30 s) only guards the test from hanging.
#[cfg(unix)]
async fn row_two_held(addr: SocketAddr) -> (Client, Client) {
    let mut holder = Client::connect(addr).await;
    holder.log_in().await;
    for sql in [
        "create table lk(a int not null, b int)",
        "insert into lk(a, b) values (1, 10)",
        "insert into lk(a, b) values (2, 20)",
        "begin",
        "update lk set b = 21 where a = 2",
    ] {
        assert_eq!(refused_with(&holder.query(sql).await), None, "{sql}");
    }
    let mut waiter = Client::connect(addr).await;
    waiter.log_in().await;
    assert_eq!(
        refused_with(&waiter.query("set lock_timeout = '30s'").await),
        None
    );
    (holder, waiter)
}

/// The answers to the next `cycles` cycles `client` reads, each through its ReadyForQuery.
#[cfg(unix)]
async fn answered_cycles(client: &mut Client, cycles: usize) -> Vec<Vec<(u8, Vec<u8>)>> {
    let mut answered = Vec::new();
    for _ in 0..cycles {
        let mut cycle = Vec::new();
        while let Some(message) = client.recv().await {
            let ready = message.0 == b'Z';
            cycle.push(message);
            if ready {
                break;
            }
        }
        answered.push(cycle);
    }
    answered
}

/// The ErrorResponses in `cycle`, each by its SQLSTATE.
#[cfg(unix)]
fn refusals(cycle: &[(u8, Vec<u8>)]) -> Vec<String> {
    cycle
        .iter()
        .filter(|(tag, _)| *tag == b'E')
        .filter_map(|(_, body)| {
            fields(body)
                .into_iter()
                .find(|(field, _)| *field == b'C')
                .map(|(_, value)| value)
        })
        .collect()
}

/// AC-T1.1.1, T-PG.14.3, T-PG.10.1 (REV-W4-A1-R3-GEMINI P2): a Query whose statement waits for a
/// row lock, refused because the disk refused a commit answered before it, is answered once. Do:
/// a holder keeps row 2 locked; on a disk that refuses every write, a waiter sends in one write an
/// UPDATE of row 1, `select 1; update` of row 2, and `select 42`. Expect, while the holder is
/// open: the first two Queries each answered by exactly one ErrorResponse 58030 and ReadyForQuery
/// `I`, the third answered, and no `UPDATE 1`.
#[cfg(unix)]
#[test]
fn t_pg_14_3_a_query_waiting_for_a_lock_refused_by_an_earlier_commit_is_answered_once() {
    on_a_refusing_disk(
        "t_pg_14_3_a_query_waiting_for_a_lock_refused_by_an_earlier_commit_is_answered_once",
        |dir| {
            let budget = Budget::new(Box::new(Limit(u64::MAX)));
            run(listener_in(dir, &budget, 4), |addr| async move {
                let (mut holder, mut waiter) = row_two_held(addr).await;
                let open = refuse_every_write();
                let mut burst = frontend(b'Q', b"update lk set b = 11 where a = 1\0");
                burst.extend(frontend(
                    b'Q',
                    b"select 1; update lk set b = 99 where a = 2\0",
                ));
                burst.extend(frontend(b'Q', b"select 42\0"));
                waiter.send(&burst).await;
                let cycles = answered_cycles(&mut waiter, 3).await;
                rustix::process::setrlimit(rustix::process::Resource::Fsize, open).unwrap();
                for cycle in &cycles[..2] {
                    assert_eq!(refusals(cycle), ["58030"], "{cycles:?}");
                    assert_eq!(cycle.last(), Some(&(b'Z', b"I".to_vec())), "{cycles:?}");
                    assert!(cycle.iter().all(|(tag, _)| *tag != b'C'), "{cycles:?}");
                }
                assert!(refusals(&cycles[2]).len() <= 1, "{cycles:?}");
                assert!(
                    cycles[2].iter().any(|(tag, _)| matches!(*tag, b'C' | b'E')),
                    "{cycles:?}"
                );
                holder.query("rollback").await;
            });
        },
    );
}

/// AC-T1.1.1, T-PG.14.3, T-PG.10.1 (REV-W4-A1-R3-GEMINI P2): an Execute that waits for a row lock,
/// refused because the disk refused a commit answered before it, is answered once and skips to its
/// Sync. Do: a holder keeps row 2 locked; the waiter prepares an UPDATE of row 1 and one of row 2;
/// on a disk that refuses every write, it sends in one write Bind/Execute/Sync of the first, then
/// Bind/Execute of the second, a Parse and a Sync. Expect, while the holder is open: the first
/// cycle BindComplete, one ErrorResponse 58030 and ReadyForQuery `I`; the second one
/// ErrorResponse 58030 and ReadyForQuery `I`, its Parse skipped; and no `UPDATE 1`.
#[cfg(unix)]
#[test]
fn t_pg_14_3_an_execute_waiting_for_a_lock_refused_by_an_earlier_commit_is_answered_once() {
    on_a_refusing_disk(
        "t_pg_14_3_an_execute_waiting_for_a_lock_refused_by_an_earlier_commit_is_answered_once",
        |dir| {
            let budget = Budget::new(Box::new(Limit(u64::MAX)));
            run(listener_in(dir, &budget, 4), |addr| async move {
                let (mut holder, mut waiter) = row_two_held(addr).await;
                let mut prepare = frontend(b'P', b"u1\0update lk set b = 11 where a = 1\0\0\0");
                prepare.extend(frontend(
                    b'P',
                    b"u2\0update lk set b = 99 where a = 2\0\0\0",
                ));
                prepare.extend(frontend(b'S', b""));
                waiter.send(&prepare).await;
                for tag in *b"11Z" {
                    assert_eq!(waiter.recv().await.unwrap().0, tag);
                }
                let open = refuse_every_write();
                let mut burst = bind_execute_sync("u1");
                let mut waits = bind_execute_sync("u2");
                waits.truncate(waits.len() - 5);
                burst.extend(waits);
                burst.extend(frontend(b'P', b"s3\0select 1\0\0\0"));
                burst.extend(frontend(b'S', b""));
                waiter.send(&burst).await;
                let cycles = answered_cycles(&mut waiter, 2).await;
                rustix::process::setrlimit(rustix::process::Resource::Fsize, open).unwrap();
                let tags: Vec<Vec<u8>> = cycles
                    .iter()
                    .map(|cycle| cycle.iter().map(|(tag, _)| *tag).collect())
                    .collect();
                assert_eq!(tags, [b"2EZ".to_vec(), b"EZ".to_vec()], "{cycles:?}");
                for cycle in &cycles {
                    assert_eq!(refusals(cycle), ["58030"], "{cycles:?}");
                    assert_eq!(cycle.last(), Some(&(b'Z', b"I".to_vec())), "{cycles:?}");
                }
                holder.query("rollback").await;
            });
        },
    );
}

/// AC-T1.1.1, T-PG.14.3, T-PG.10.1 (REV-W4-A1-R4-GEMINI P2): an Execute that waits for a row lock
/// inside a transaction block, refused because the disk refused a commit answered before the
/// block began, is answered at its Flush and skips to its Sync. Do: a holder keeps row 2 locked;
/// the waiter prepares an UPDATE of row 2; on a disk that refuses every write, it sends in one
/// write an UPDATE of row 1, `begin`, Bind of the prepared UPDATE to portal `p` and Sync, then
/// Execute of `p` and Flush; once answered, a Sync. Expect, while the holder is open: the three
/// cycles each answered by one ErrorResponse 58030, with ReadyForQuery `I`, `E` and `E`; the
/// Execute by one ErrorResponse 58030; the Sync by ReadyForQuery `E` alone.
#[cfg(unix)]
#[test]
fn t_pg_14_3_an_execute_waiting_for_a_lock_in_a_block_refused_by_an_earlier_commit_is_answered_at_its_flush()
 {
    on_a_refusing_disk(
        "t_pg_14_3_an_execute_waiting_for_a_lock_in_a_block_refused_by_an_earlier_commit_is_answered_at_its_flush",
        |dir| {
            let budget = Budget::new(Box::new(Limit(u64::MAX)));
            run(listener_in(dir, &budget, 4), |addr| async move {
                let (mut holder, mut waiter) = row_two_held(addr).await;
                let mut prepare = frontend(b'P', b"u2\0update lk set b = 99 where a = 2\0\0\0");
                prepare.extend(frontend(b'S', b""));
                waiter.send(&prepare).await;
                for tag in *b"1Z" {
                    assert_eq!(waiter.recv().await.unwrap().0, tag);
                }
                let open = refuse_every_write();
                let mut burst = frontend(b'Q', b"update lk set b = 11 where a = 1\0");
                burst.extend(frontend(b'Q', b"begin\0"));
                burst.extend(frontend(b'B', b"p\0u2\0\0\0\0\0\0\0"));
                burst.extend(frontend(b'S', b""));
                burst.extend(frontend(b'E', b"p\0\0\0\0\0"));
                burst.extend(frontend(b'H', b""));
                waiter.send(&burst).await;
                let cycles = answered_cycles(&mut waiter, 3).await;
                let execute = waiter.recv().await.unwrap();
                waiter.send(&frontend(b'S', b"")).await;
                let sync = answered_cycles(&mut waiter, 1).await;
                rustix::process::setrlimit(rustix::process::Resource::Fsize, open).unwrap();
                for (cycle, status) in cycles.iter().zip([b"I", b"E", b"E"]) {
                    assert_eq!(refusals(cycle), ["58030"], "{cycles:?}");
                    assert_eq!(cycle.len(), 2, "{cycles:?}");
                    assert_eq!(cycle.last(), Some(&(b'Z', status.to_vec())), "{cycles:?}");
                }
                assert_eq!(
                    refusals(std::slice::from_ref(&execute)),
                    ["58030"],
                    "{execute:?}"
                );
                assert_eq!(sync, [vec![(b'Z', b"E".to_vec())]], "{sync:?}");
                holder.query("rollback").await;
            });
        },
    );
}

/// AC-MB.1.1, AC-MB.1.2, T-PG.2.3: a session refused 53200 gives back all it held. Do: under a
/// 64 KiB budget, log one session in and let it wait; log a second in and send the header of a
/// 128 KiB Query. Expect: the second is refused 53200 and closed, and the sessions then hold exactly
/// what the first held alone.
#[test]
fn t_pg_2_3_a_frame_refused_53200_leaves_nothing_held() {
    let dir = tempfile::tempdir().unwrap();
    let budget = Budget::new(Box::new(Limit(1 << 16)));
    let listener = listener_charged_to(&dir, &budget, 4);
    run(listener, move |addr| async move {
        let mut first = Client::connect(addr).await;
        first.log_in().await;
        assert_eq!(refused_with(&first.query("select 1").await), None);
        let alone = budget.held(Use::Sessions);
        let mut second = Client::connect(addr).await;
        second.log_in().await;
        let mut header = vec![b'Q'];
        header.extend_from_slice(&(1u32 << 17).to_be_bytes());
        second.send(&header).await;
        let (tag, body) = second.recv().await.unwrap();
        assert_eq!(tag, b'E');
        assert!(fields(&body).contains(&(b'C', "53200".to_owned())));
        assert_eq!(second.recv().await, None);
        assert_eq!(budget.held(Use::Sessions), alone);
        assert_eq!(refused_with(&first.query("select 1").await), None);
    });
}
