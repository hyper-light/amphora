//! End-to-end PostgreSQL 19 v3 pipeline homogeneous `INSERT` fusion & `Statements::flush` tests
//! (W4-D1; requirements: `AC-T1.1.1`, `AC-T1.3.1`, `AC-T1.4.1`, `AC-MB.1.2`, `T-PG.10.1`,
//! `T-PG.10.2`, `T-PG.10.3`, `T-PG.11.1`, `T-PG.14.1`, `T-PG.15.1`):
//! 1. 200× pipelined homogeneous `Bind+Execute` + `Sync` -> exact `200 × (BindComplete +
//!    CommandComplete("INSERT 0 1")) + ReadyForQuery('I')`, durable reopen, and non-vacuous proof
//!    that `Connection::bulk_insert_rows` sorted-batch fast path ran (`bulk_insert_fast_path_runs`).
//! 2. Interactive `Bind+Execute+Flush` (`b'H'`) without `Sync` -> immediate `BindComplete +
//!    CommandComplete("INSERT 0 1")` over live TCP without deadlock, plus `Bind+Flush` materialization.
//! 3. Mid-pipeline failures (`23505` UNIQUE, `23503` FK with per-Execute FK-vs-UNIQUE ordering,
//!    `23514` CHECK, `23502` NOT NULL, and malformed `Bind` parameter at row `k`) in both implicit
//!    pipeline transactions and explicit `BEGIN` (`25P02`) blocks.
//! 4. Mixed pipelines (`INSERT × 5 + SELECT + INSERT × 5 + Sync`), `Describe`/`Close` barriers,
//!    named-portal reuse (`42P03`), single-use named portals, `max_rows > 0` non-fusion, trigger /
//!    `char(n)` / `ON CONFLICT` / `RETURNING` / schema-change non-fusion fallbacks, and tight
//!    `Memory::Budget` automatic wave flushing with zero leaked charges.
//! 5. Interaction with `W4-D3a` async off-thread commit (`SET lock_timeout = '1ms'` + slow commit)
//!    and concurrent `RowTaken` lock wait + resume across sessions.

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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use amphora::memory::{Budget, Reading, Readings, Use};
use amphora::postgres::execute::{self, Committer, Executor};
use amphora::postgres::scram::{self, ScramSecret};
use amphora::postgres::session::{Config, Next, Role, Roles, Seed, Session, Statements};
use amphora::postgres::wire;
use amphora_engine::{ConnectOpts, Connection, LimboError, PlatformIO, PostgresDialect, Value};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

const PASSWORD: &str = "pencil";
const SALT: [u8; 16] = *b"0123456789abcdef";
const GUARD_TIMEOUT: Duration = Duration::from_secs(15);

struct FixedLimit(u64);

impl Readings for FixedLimit {
    fn read(&self) -> Reading {
        Reading {
            limit: Some(self.0),
            resident: None,
        }
    }
}

struct OneRole {
    secret: ScramSecret,
}

impl Roles for OneRole {
    fn role(&self, user: &str) -> Option<Role> {
        (user == "ada").then(|| Role {
            secret: self.secret.clone(),
            superuser: true,
        })
    }
}

fn roles() -> &'static OneRole {
    static ROLES: OnceLock<OneRole> = OnceLock::new();
    ROLES.get_or_init(|| OneRole {
        secret: ScramSecret::derive(PASSWORD.as_bytes(), &SALT, scram::DEFAULT_ITERATIONS).unwrap(),
    })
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

fn client_final(client_first_bare: &str, server_first: &str) -> String {
    let attr = |name: &str| {
        server_first
            .split(',')
            .find_map(|a| a.strip_prefix(name))
            .unwrap()
            .to_owned()
    };
    let salted = salted_password();
    let client_key = hmac_sha256(&salted, b"Client Key");
    let stored_key: [u8; 32] = Sha256::digest(client_key).into();
    let without_proof = format!("c={},r={}", scram::base64_encode(b"n,,"), attr("r="));
    let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
    let signature = hmac_sha256(&stored_key, auth_message.as_bytes());
    let proof: Vec<u8> = client_key
        .iter()
        .zip(signature)
        .map(|(k, s)| k ^ s)
        .collect();
    format!("{without_proof},p={}", scram::base64_encode(&proof))
}

fn frontend(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut message = vec![tag];
    message.extend_from_slice(&u32::try_from(body.len() + 4).unwrap().to_be_bytes());
    message.extend_from_slice(body);
    message
}

fn query_msg(sql: &str) -> Vec<u8> {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    frontend(b'Q', &body)
}

fn parse_msg(statement: &str, sql: &str, type_oids: &[u32]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(statement.as_bytes());
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    body.extend_from_slice(&u16::try_from(type_oids.len()).unwrap().to_be_bytes());
    for oid in type_oids {
        body.extend_from_slice(&oid.to_be_bytes());
    }
    frontend(b'P', &body)
}

fn bind_msg(
    portal: &str,
    statement: &str,
    param_formats: &[i16],
    params: &[Option<&[u8]>],
    result_formats: &[i16],
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(portal.as_bytes());
    body.push(0);
    body.extend_from_slice(statement.as_bytes());
    body.push(0);
    body.extend_from_slice(&u16::try_from(param_formats.len()).unwrap().to_be_bytes());
    for fmt in param_formats {
        body.extend_from_slice(&fmt.to_be_bytes());
    }
    body.extend_from_slice(&u16::try_from(params.len()).unwrap().to_be_bytes());
    for param in params {
        match param {
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                body.extend_from_slice(&i32::try_from(bytes.len()).unwrap().to_be_bytes());
                body.extend_from_slice(bytes);
            }
        }
    }
    body.extend_from_slice(&u16::try_from(result_formats.len()).unwrap().to_be_bytes());
    for fmt in result_formats {
        body.extend_from_slice(&fmt.to_be_bytes());
    }
    frontend(b'B', &body)
}

fn bind_text(portal: &str, statement: &str, params: &[Option<&str>]) -> Vec<u8> {
    let raw: Vec<Option<&[u8]>> = params.iter().map(|p| p.map(str::as_bytes)).collect();
    bind_msg(portal, statement, &[], &raw, &[])
}

fn execute_msg(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut body = portal.as_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(&max_rows.to_be_bytes());
    frontend(b'E', &body)
}

fn describe_msg(kind: u8, name: &str) -> Vec<u8> {
    let mut body = vec![kind];
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    frontend(b'D', &body)
}

fn close_msg(kind: u8, name: &str) -> Vec<u8> {
    let mut body = vec![kind];
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    frontend(b'C', &body)
}

fn sync_msg() -> Vec<u8> {
    frontend(b'S', b"")
}

fn flush_msg() -> Vec<u8> {
    frontend(b'H', b"")
}

fn startup_packet() -> Vec<u8> {
    let mut body = wire::PROTOCOL_3_0.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0ada\0database\0ada\0\0");
    let mut packet = u32::try_from(body.len() + 4)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    packet.extend_from_slice(&body);
    packet
}

fn sasl_initial(data: &[u8]) -> Vec<u8> {
    let mut body = scram::MECHANISM.as_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(&i32::try_from(data.len()).unwrap().to_be_bytes());
    body.extend_from_slice(data);
    frontend(b'p', &body)
}

fn parse_messages(mut bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut all = Vec::new();
    while !bytes.is_empty() {
        let tag = bytes[0];
        let len = usize::try_from(u32::from_be_bytes(bytes[1..5].try_into().unwrap())).unwrap();
        all.push((tag, bytes[5..1 + len].to_vec()));
        bytes = &bytes[1 + len..];
    }
    all
}

fn error_field(body: &[u8], code: u8) -> Option<String> {
    body.split(|&b| b == 0)
        .filter(|f| !f.is_empty())
        .find(|f| f[0] == code)
        .map(|f| String::from_utf8(f[1..].to_vec()).unwrap())
}

fn command_tag(body: &[u8]) -> String {
    String::from_utf8(body.strip_suffix(b"\0").unwrap().to_vec()).unwrap()
}

fn data_rows(msgs: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    let mut out = Vec::new();
    for (tag, body) in msgs {
        if *tag != b'D' {
            continue;
        }
        let cols = usize::try_from(i16::from_be_bytes(body[0..2].try_into().unwrap())).unwrap();
        let mut at = 2usize;
        let mut row = Vec::with_capacity(cols);
        for _ in 0..cols {
            let len = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
            at += 4;
            if len == -1 {
                row.push(None);
            } else {
                let n = usize::try_from(len).unwrap();
                row.push(Some(String::from_utf8(body[at..at + n].to_vec()).unwrap()));
                at += n;
            }
        }
        out.push(row);
    }
    out
}

#[derive(Clone, Copy)]
enum Pace {
    Frames,
    Bytes,
}

fn drive_paced(session: &mut Session, input: &[u8], pace: Pace) -> Vec<(u8, Vec<u8>)> {
    let mut held = Vec::new();
    let mut fed = 0;
    let mut out = Vec::new();
    loop {
        let step = session.step(&held, roles(), &mut out).unwrap();
        held.drain(..step.consumed);
        match step.next {
            Next::Continue | Next::Flush => {}
            Next::Need(total) => {
                if fed == input.len() {
                    return parse_messages(&out);
                }
                let want = match pace {
                    Pace::Frames => total - held.len(),
                    Pace::Bytes => 1,
                };
                let end = (fed + want).min(input.len());
                held.extend_from_slice(&input[fed..end]);
                fed = end;
            }
            other => panic!("unexpected step outcome: {other:?}"),
        }
    }
}

fn drive(session: &mut Session, input: &[u8]) -> Vec<(u8, Vec<u8>)> {
    drive_paced(session, input, Pace::Frames)
}

fn log_in(statements: Box<dyn Statements>, pid: i32) -> Session {
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [9; 32],
        },
        Seed {
            process_id: pid,
            cancel_key: [1; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(statements)));
    drive(&mut session, &startup_packet());
    let bare = "n=,r=clientnonce123";
    let msgs = drive(&mut session, &sasl_initial(format!("n,,{bare}").as_bytes()));
    let server_first = String::from_utf8(msgs[0].1[4..].to_vec()).unwrap();
    let final_msg = client_final(bare, &server_first);
    let msgs = drive(&mut session, &frontend(b'p', final_msg.as_bytes()));
    assert_eq!(msgs.last().unwrap(), &(b'Z', b"I".to_vec()));
    session
}

fn open_pg_engine(path: &std::path::Path) -> (Arc<amphora_engine::Database>, Arc<Connection>) {
    let io: Arc<dyn amphora_engine::IO> = Arc::new(PlatformIO::new().unwrap());
    let db = amphora_engine::Database::open_file(
        io,
        path.to_str().unwrap(),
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

fn make_session(conn: &Arc<Connection>, budget: Option<Arc<Budget>>, pid: i32) -> Session {
    make_session_with_committer(conn, budget, None, pid)
}

fn make_session_with_committer(
    conn: &Arc<Connection>,
    budget: Option<Arc<Budget>>,
    committer: Option<Committer>,
    pid: i32,
) -> Session {
    let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
    let mut executor = Executor::new(
        Arc::clone(conn),
        "ada",
        zone,
        Box::new(execute::system_clock),
    );
    if let Some(budget) = budget {
        executor = executor.charged_to(budget);
    }
    if let Some(committer) = committer {
        executor = executor.with_committer(committer);
    }
    log_in(Box::new(executor), pid)
}

fn drive_until_flush(session: &mut Session, input: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut held = input.to_vec();
    let mut out = Vec::new();
    loop {
        let step = session.step(&held, roles(), &mut out).unwrap();
        held.drain(..step.consumed);
        match step.next {
            Next::Continue => {}
            Next::Flush => {
                assert!(
                    held.is_empty(),
                    "expected all bytes consumed at Flush, {} left",
                    held.len()
                );
                return parse_messages(&out);
            }
            other => panic!("expected Next::Flush, got {other:?}"),
        }
    }
}

struct NotifyWaker(mpsc::Sender<()>);

impl Wake for NotifyWaker {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
    fn wake_by_ref(self: &Arc<Self>) {
        let _ = self.0.send(());
    }
}

fn query_engine_rows(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn assert_insert_pipeline_reply(msgs: &[(u8, Vec<u8>)], count: usize, rfq: u8) {
    assert_eq!(
        msgs.len(),
        count * 2 + 1,
        "expected {count} x (2 + C) + Z, got {} messages: {:?}",
        msgs.len(),
        msgs.iter()
            .map(|(t, b)| (char::from(*t), String::from_utf8_lossy(b).into_owned()))
            .collect::<Vec<_>>()
    );
    for i in 0..count {
        assert_eq!(msgs[i * 2].0, b'2', "row {i} BindComplete");
        assert_eq!(msgs[i * 2 + 1].0, b'C', "row {i} CommandComplete");
        assert_eq!(command_tag(&msgs[i * 2 + 1].1), "INSERT 0 1", "row {i} tag");
    }
    assert_eq!(msgs[count * 2], (b'Z', vec![rfq]));
}

/// AC-T1.1.1, T-PG.10.1: 200× pipelined homogeneous `Bind+Execute` + `Sync` emits exact `200 ×
/// (BindComplete + CommandComplete("INSERT 0 1")) + ReadyForQuery('I')`, survives durable reopen,
/// and proves `Connection::bulk_insert_rows` sorted-batch fast path executed.
#[test]
fn pipelined_200_homogeneous_inserts_use_bulk_fast_path_and_survive_reopen() {
    for pace in [Pace::Frames, Pace::Bytes] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pipe200.db");
        {
            let (_db, conn) = open_pg_engine(&path);
            // Table A: created via engine PostgresDialect with INTEGER PRIMARY KEY (rowid alias)
            // so `bulk_insert_rows` executes the sorted-batch fast path with PK enforcement.
            conn.execute("CREATE TABLE items (id integer primary key, note text, tag text)")
                .unwrap();
            let mut session = make_session(&conn, None, 1001);

            // Table B: created via pure PG wire protocol DDL.
            let msgs = drive(
                &mut session,
                &query_msg("CREATE TABLE log_entries (a int not null, b text)"),
            );
            assert_eq!(command_tag(&msgs[0].1), "CREATE TABLE");

            // Prepare both statements (including a constant literal column `'fixed'`).
            let mut prep = Vec::new();
            prep.extend(parse_msg(
                "ins_items",
                "INSERT INTO items (id, note, tag) VALUES ($1, $2, 'fixed')",
                &[],
            ));
            prep.extend(parse_msg(
                "ins_log",
                "INSERT INTO log_entries (a, b) VALUES ($1, $2)",
                &[],
            ));
            prep.extend(sync_msg());
            let msgs = drive_paced(&mut session, &prep, pace);
            assert_eq!(
                msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
                vec![b'1', b'1', b'Z'],
                "unexpected Parse replies: {msgs:?}"
            );

            // Pipeline 200 homogeneous Bind+Execute pairs onto `items` mixing text, binary & NULL.
            let runs_before = conn.bulk_insert_fast_path_runs();
            let mut pipe = Vec::new();
            for i in 1..=200i32 {
                if i % 3 == 0 {
                    let id_be = i.to_be_bytes();
                    pipe.extend(bind_msg(
                        "",
                        "ins_items",
                        &[1, 0],
                        &[Some(&id_be), None],
                        &[],
                    ));
                } else if i % 2 == 0 {
                    let id_be = i.to_be_bytes();
                    let note = format!("bin-{i}");
                    pipe.extend(bind_msg(
                        "",
                        "ins_items",
                        &[1, 1],
                        &[Some(&id_be), Some(note.as_bytes())],
                        &[],
                    ));
                } else {
                    let id_s = i.to_string();
                    let note = format!("txt-{i}");
                    pipe.extend(bind_text("", "ins_items", &[Some(&id_s), Some(&note)]));
                }
                pipe.extend(execute_msg("", 0));
            }
            pipe.extend(sync_msg());
            let msgs = drive_paced(&mut session, &pipe, pace);
            assert_insert_pipeline_reply(&msgs, 200, b'I');
            assert_eq!(
                conn.bulk_insert_fast_path_runs(),
                runs_before + 1,
                "200 pipelined INSERTs must fuse into a single bulk_insert_rows fast-path execution"
            );

            // Pipeline 200 homogeneous Bind+Execute pairs onto pure-PG-wire `log_entries`.
            let runs_before_log = conn.bulk_insert_fast_path_runs();
            let mut pipe_log = Vec::new();
            for i in 1..=200i32 {
                let a = i.to_string();
                let b = format!("entry-{i}");
                pipe_log.extend(bind_text("", "ins_log", &[Some(&a), Some(&b)]));
                pipe_log.extend(execute_msg("", 0));
            }
            pipe_log.extend(sync_msg());
            let msgs = drive_paced(&mut session, &pipe_log, pace);
            assert_insert_pipeline_reply(&msgs, 200, b'I');
            assert_eq!(
                conn.bulk_insert_fast_path_runs(),
                runs_before_log + 1,
                "200 pipelined PG-wire table INSERTs must fuse into one bulk_insert_rows fast-path run"
            );
        }

        // Durable reopen: verify all 200 rows in both tables survived reopen intact.
        let (_db, conn) = open_pg_engine(&path);
        let item_rows = query_engine_rows(&conn, "SELECT id, note, tag FROM items ORDER BY id");
        assert_eq!(item_rows.len(), 200);
        for (idx, row) in item_rows.iter().enumerate() {
            let i = i64::try_from(idx + 1).unwrap();
            assert_eq!(row[0], Value::from_i64(i));
            let expected_note = if i % 3 == 0 {
                Value::Null
            } else if i % 2 == 0 {
                Value::build_text(format!("bin-{i}"))
            } else {
                Value::build_text(format!("txt-{i}"))
            };
            assert_eq!(row[1], expected_note);
            assert_eq!(row[2], Value::build_text("fixed".to_owned()));
        }
        let log_rows = query_engine_rows(&conn, "SELECT a, b FROM log_entries ORDER BY a");
        assert_eq!(log_rows.len(), 200);
        assert_eq!(
            log_rows[0],
            vec![Value::from_i64(1), Value::build_text("entry-1".to_owned())]
        );
        assert_eq!(
            log_rows[199],
            vec![
                Value::from_i64(200),
                Value::build_text("entry-200".to_owned())
            ]
        );
    }
}

/// AC-T1.1.1, T-PG.10.1, T-PG.10.2: Interactive `Bind+Execute+Flush` (`b'H'`) without `Sync`
/// returns `Next::Flush` with `BindComplete + CommandComplete("INSERT 0 1")` immediately without
/// deadlocking, `Bind+Flush` returns `BindComplete` immediately before any `Execute`, and a
/// multi-row fused batch flushed via `Flush` executes the bulk fast path immediately before `Sync`.
#[test]
fn interactive_bind_execute_flush_without_sync_never_deadlocks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("interactive_flush.db");
    {
        let (_db, conn) = open_pg_engine(&path);
        let mut session = make_session(&conn, None, 1004);
        let msgs = drive(
            &mut session,
            &query_msg("CREATE TABLE t (a int not null, b text)"),
        );
        assert_eq!(command_tag(&msgs[0].1), "CREATE TABLE");

        let mut prep = parse_msg("ins", "INSERT INTO t (a, b) VALUES ($1, $2)", &[]);
        prep.extend(parse_msg(
            "sel",
            "SELECT a, b FROM t ORDER BY a ASC LIMIT 100",
            &[],
        ));
        prep.extend(sync_msg());
        let msgs = drive(&mut session, &prep);
        assert_eq!(
            msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
            vec![b'1', b'1', b'Z'],
            "unexpected Parse replies: {msgs:?}"
        );

        // Interactive Bind + Execute + Flush WITHOUT Sync: must emit 2 + C and Next::Flush immediately!
        let mut first = bind_text("", "ins", &[Some("1"), Some("one")]);
        first.extend(execute_msg("", 0));
        first.extend(flush_msg());
        let reply = drive_until_flush(&mut session, &first);
        assert_eq!(reply.len(), 2);
        assert_eq!(reply[0].0, b'2');
        assert_eq!(reply[1].0, b'C');
        assert_eq!(command_tag(&reply[1].1), "INSERT 0 1");

        // Interactive Bind + Flush (no Execute yet!): must materialize BindComplete immediately.
        let mut bind_only = bind_text("p_two", "ins", &[Some("2"), Some("two")]);
        bind_only.extend(flush_msg());
        let reply = drive_until_flush(&mut session, &bind_only);
        assert_eq!(reply.len(), 1);
        assert_eq!(reply[0].0, b'2');

        // Execute the materialized portal + SELECT + Flush to verify RYW before Sync.
        let mut exec_and_read = execute_msg("p_two", 0);
        exec_and_read.extend(bind_text("", "sel", &[]));
        exec_and_read.extend(execute_msg("", 0));
        exec_and_read.extend(flush_msg());
        let reply = drive_until_flush(&mut session, &exec_and_read);
        assert_eq!(reply.len(), 5); // C(INSERT 0 1), 2(sel), D(row1), D(row2), C(SELECT 2)
        assert_eq!(reply[0].0, b'C');
        assert_eq!(command_tag(&reply[0].1), "INSERT 0 1");
        assert_eq!(reply[1].0, b'2');
        assert_eq!(
            data_rows(&reply),
            vec![
                vec![Some("1".to_owned()), Some("one".to_owned())],
                vec![Some("2".to_owned()), Some("two".to_owned())],
            ]
        );
        assert_eq!(command_tag(&reply[4].1), "SELECT 2");

        // Multi-row fused batch flushed purely by Flush (still without Sync!) runs bulk fast path.
        let runs_before = conn.bulk_insert_fast_path_runs();
        let mut wave = Vec::new();
        for i in 3..=7 {
            let s = i.to_string();
            let v = format!("v{i}");
            wave.extend(bind_text("", "ins", &[Some(&s), Some(&v)]));
            wave.extend(execute_msg("", 0));
        }
        wave.extend(flush_msg());
        let reply = drive_until_flush(&mut session, &wave);
        assert_eq!(reply.len(), 10);
        for i in 0..5 {
            assert_eq!(reply[i * 2].0, b'2');
            assert_eq!(command_tag(&reply[i * 2 + 1].1), "INSERT 0 1");
        }
        assert_eq!(
            conn.bulk_insert_fast_path_runs(),
            runs_before + 1,
            "Flush barrier must flush fused batch via bulk_insert_rows fast path"
        );

        // Now send Sync to commit all 7 rows durably.
        let rfq = drive(&mut session, &sync_msg());
        assert_eq!(rfq, vec![(b'Z', b"I".to_vec())]);
    }

    // Durable reopen verifies all 7 flushed rows committed cleanly at Sync.
    let (_db, conn) = open_pg_engine(&path);
    let rows = query_engine_rows(&conn, "SELECT a, b FROM t ORDER BY a");
    assert_eq!(rows.len(), 7);
    assert_eq!(
        rows[0],
        vec![Value::from_i64(1), Value::build_text("one".to_owned())]
    );
    assert_eq!(
        rows[6],
        vec![Value::from_i64(7), Value::build_text("v7".to_owned())]
    );
}

/// AC-T1.1.1, T-PG.10.1: Mid-pipeline failures (`23505` UNIQUE, `23503` FK with per-Execute
/// FK-vs-UNIQUE order when FKs are enabled, `23514` CHECK, `23502` NOT NULL, and malformed `Bind`
/// parameter) in both implicit pipeline transactions and explicit `BEGIN` (`25P02`) blocks.
#[test]
fn mid_pipeline_errors_implicit_and_explicit_match_pg19() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("errors.db");
    let (_db, conn) = open_pg_engine(&path);
    // Explicitly enable FKs on this test's connection to prove `FkCheckMode::PerRow` ordering
    // (`23503` on row 1 beats `23505` on row 3) whenever FKs are enabled on a session.
    conn.set_foreign_keys_enabled(true);

    conn.execute("CREATE TABLE parent (id integer primary key)")
        .unwrap();
    conn.execute("INSERT INTO parent VALUES (1)").unwrap();
    conn.execute(
        "CREATE TABLE child (id integer primary key, pid integer NOT NULL REFERENCES parent(id), amount integer CHECK (amount > 0))",
    )
    .unwrap();
    // Seed existing row (10, 1, 100) for UNIQUE conflict tests.
    conn.execute("INSERT INTO child VALUES (10, 1, 100)")
        .unwrap();

    let mut session = make_session(&conn, None, 1002);
    let mut prep = parse_msg(
        "ins",
        "INSERT INTO child (id, pid, amount) VALUES ($1, $2, $3)",
        &[],
    );
    prep.extend(sync_msg());
    let msgs = drive(&mut session, &prep);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'1', b'Z']
    );

    let assert_only_seed_row = |conn: &Arc<Connection>, ctx: &str| {
        let rows = query_engine_rows(conn, "SELECT id, pid, amount FROM child ORDER BY id");
        assert_eq!(
            rows,
            vec![vec![
                Value::from_i64(10),
                Value::from_i64(1),
                Value::from_i64(100)
            ]],
            "{ctx}: expected rollback to leave only seed row"
        );
    };

    type ErrorCase<'a> = (&'a str, usize, &'a str, &'a [[Option<&'a str>; 3]]);

    // Run a 5-row pipeline where row `fail_at` fails Execute with `want_state`, in both
    // implicit pipeline mode and explicit BEGIN (25P02) mode.
    let cases: &[ErrorCase<'_>] = &[
        (
            "23505_unique_preexisting",
            2,
            "23505",
            &[
                [Some("101"), Some("1"), Some("10")],
                [Some("102"), Some("1"), Some("10")],
                [Some("10"), Some("1"), Some("10")],
                [Some("104"), Some("1"), Some("10")],
                [Some("105"), Some("1"), Some("10")],
            ],
        ),
        (
            "23505_unique_intra_batch",
            2,
            "23505",
            &[
                [Some("201"), Some("1"), Some("10")],
                [Some("202"), Some("1"), Some("10")],
                [Some("201"), Some("1"), Some("10")],
                [Some("204"), Some("1"), Some("10")],
            ],
        ),
        (
            // PG 19 per-Execute FK-vs-UNIQUE order: row 1 violates FK (pid=999), row 3 violates
            // UNIQUE (id=10). Row 1's 23503 MUST fire before row 3's 23505!
            "23503_fk_beats_later_unique",
            1,
            "23503",
            &[
                [Some("301"), Some("1"), Some("10")],
                [Some("302"), Some("999"), Some("10")],
                [Some("303"), Some("1"), Some("10")],
                [Some("10"), Some("1"), Some("10")],
            ],
        ),
        (
            "23514_check_violation",
            2,
            "23514",
            &[
                [Some("401"), Some("1"), Some("10")],
                [Some("402"), Some("1"), Some("20")],
                [Some("403"), Some("1"), Some("-5")],
                [Some("404"), Some("1"), Some("30")],
            ],
        ),
        (
            "23502_not_null_violation",
            2,
            "23502",
            &[
                [Some("501"), Some("1"), Some("10")],
                [Some("502"), Some("1"), Some("20")],
                [Some("503"), None, Some("30")],
                [Some("504"), Some("1"), Some("40")],
            ],
        ),
    ];

    for &(label, fail_at, want_state, rows) in cases {
        // --- Implicit pipeline transaction ---
        let mut pipe = Vec::new();
        for row in rows {
            pipe.extend(bind_text("", "ins", row));
            pipe.extend(execute_msg("", 0));
        }
        pipe.extend(sync_msg());
        let msgs = drive(&mut session, &pipe);
        // Expect `fail_at * (2 + C)` + `2` (for failing row's Bind) + `E(want_state)` + `Z('I')`.
        assert_eq!(
            msgs.len(),
            fail_at * 2 + 3,
            "{label} (implicit): wrong message count: {:?}",
            msgs.iter().map(|m| char::from(m.0)).collect::<Vec<_>>()
        );
        for i in 0..fail_at {
            assert_eq!(msgs[i * 2].0, b'2', "{label} implicit row {i} BindComplete");
            assert_eq!(command_tag(&msgs[i * 2 + 1].1), "INSERT 0 1");
        }
        assert_eq!(
            msgs[fail_at * 2].0,
            b'2',
            "{label} implicit failing row must still emit BindComplete before Execute error"
        );
        assert_eq!(msgs[fail_at * 2 + 1].0, b'E');
        assert_eq!(
            error_field(&msgs[fail_at * 2 + 1].1, b'C').as_deref(),
            Some(want_state),
            "{label} implicit SQLSTATE"
        );
        assert_eq!(msgs[fail_at * 2 + 2], (b'Z', b"I".to_vec()));
        assert_only_seed_row(&conn, &format!("{label} implicit"));

        // --- Explicit BEGIN transaction (25P02 aborted block until ROLLBACK) ---
        let begin_msgs = drive(&mut session, &query_msg("BEGIN"));
        assert_eq!(begin_msgs.last().unwrap(), &(b'Z', b"T".to_vec()));
        let msgs = drive(&mut session, &pipe);
        assert_eq!(msgs.len(), fail_at * 2 + 3, "{label} explicit count");
        for i in 0..fail_at {
            assert_eq!(msgs[i * 2].0, b'2');
            assert_eq!(command_tag(&msgs[i * 2 + 1].1), "INSERT 0 1");
        }
        assert_eq!(msgs[fail_at * 2].0, b'2');
        assert_eq!(
            error_field(&msgs[fail_at * 2 + 1].1, b'C').as_deref(),
            Some(want_state),
            "{label} explicit SQLSTATE"
        );
        assert_eq!(msgs[fail_at * 2 + 2], (b'Z', b"E".to_vec()));

        // Next statement in aborted explicit block must return 25P02.
        let mut aborted_cmd = bind_text("", "ins", &[Some("999"), Some("1"), Some("10")]);
        aborted_cmd.extend(execute_msg("", 0));
        aborted_cmd.extend(sync_msg());
        let aborted_msgs = drive(&mut session, &aborted_cmd);
        assert_eq!(aborted_msgs[0].0, b'E');
        assert_eq!(
            error_field(&aborted_msgs[0].1, b'C').as_deref(),
            Some("25P02"),
            "{label} explicit 25P02"
        );
        assert_eq!(aborted_msgs.last().unwrap(), &(b'Z', b"E".to_vec()));

        // ROLLBACK restores Idle ('I') and commits 0 rows.
        let rb = drive(&mut session, &query_msg("ROLLBACK"));
        assert_eq!(command_tag(&rb[0].1), "ROLLBACK");
        assert_eq!(rb.last().unwrap(), &(b'Z', b"I".to_vec()));
        assert_only_seed_row(&conn, &format!("{label} explicit"));
    }

    // --- Malformed Bind parameter at row 2 (after 2 valid rows) in implicit and explicit ---
    let mut bad_bind = Vec::new();
    bad_bind.extend(bind_text("", "ins", &[Some("601"), Some("1"), Some("10")]));
    bad_bind.extend(execute_msg("", 0));
    bad_bind.extend(bind_text("", "ins", &[Some("602"), Some("1"), Some("10")]));
    bad_bind.extend(execute_msg("", 0));
    bad_bind.extend(bind_text(
        "",
        "ins",
        &[Some("not_an_int"), Some("1"), Some("10")],
    ));
    bad_bind.extend(execute_msg("", 0));
    bad_bind.extend(bind_text("", "ins", &[Some("604"), Some("1"), Some("10")]));
    bad_bind.extend(execute_msg("", 0));
    bad_bind.extend(sync_msg());

    // Implicit: rows 0 & 1 emit 2+C, row 2 emits E(22P02) with NO BindComplete, row 3 skipped, Z('I').
    let msgs = drive(&mut session, &bad_bind);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'2', b'C', b'E', b'Z']
    );
    assert_eq!(error_field(&msgs[4].1, b'C').as_deref(), Some("22P02"));
    assert_eq!(msgs[5], (b'Z', b"I".to_vec()));
    assert_only_seed_row(&conn, "bad_bind implicit");

    // Explicit: same wire error, Z('E'), 25P02 until ROLLBACK.
    drive(&mut session, &query_msg("BEGIN"));
    let msgs = drive(&mut session, &bad_bind);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'2', b'C', b'E', b'Z']
    );
    assert_eq!(error_field(&msgs[4].1, b'C').as_deref(), Some("22P02"));
    assert_eq!(msgs[5], (b'Z', b"E".to_vec()));
    let rb = drive(&mut session, &query_msg("ROLLBACK"));
    assert_eq!(rb.last().unwrap(), &(b'Z', b"I".to_vec()));
    assert_only_seed_row(&conn, "bad_bind explicit");

    // Precedence check: earlier row 1 UNIQUE error (23505) MUST beat later row 2 malformed Bind (22P02).
    let mut earlier_wins = Vec::new();
    earlier_wins.extend(bind_text("", "ins", &[Some("701"), Some("1"), Some("10")]));
    earlier_wins.extend(execute_msg("", 0));
    earlier_wins.extend(bind_text("", "ins", &[Some("10"), Some("1"), Some("10")]));
    earlier_wins.extend(execute_msg("", 0));
    earlier_wins.extend(bind_text(
        "",
        "ins",
        &[Some("bad_int"), Some("1"), Some("10")],
    ));
    earlier_wins.extend(execute_msg("", 0));
    earlier_wins.extend(sync_msg());
    let msgs = drive(&mut session, &earlier_wins);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'2', b'E', b'Z']
    );
    assert_eq!(error_field(&msgs[3].1, b'C').as_deref(), Some("23505"));
    assert_only_seed_row(&conn, "earlier_unique_beats_later_bind_error");

    // Precedence check: earlier row 0 UNIQUE error MUST skip trailing SimpleQuery before Sync
    // with NO ReadyForQuery from the skipped SimpleQuery.
    let mut skip_q = Vec::new();
    skip_q.extend(bind_text("", "ins", &[Some("10"), Some("1"), Some("10")]));
    skip_q.extend(execute_msg("", 0));
    skip_q.extend(query_msg("SELECT 999"));
    skip_q.extend(sync_msg());
    let msgs = drive(&mut session, &skip_q);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'E', b'Z']
    );
    assert_eq!(error_field(&msgs[1].1, b'C').as_deref(), Some("23505"));
    assert_only_seed_row(&conn, "earlier_error_skips_trailing_simple_query");
}

/// AC-T1.1.1, AC-MB.1.2, T-PG.10.1, T-PG.10.3: Mixed pipeline (`INSERT × 5 + SELECT + INSERT × 5 +
/// Sync`), `Describe`/`Close` barriers, named-portal reuse / `max_rows > 0` non-fusion, trigger /
/// `char(n)` / `ON CONFLICT` / `RETURNING` / schema-change fallbacks, and tight `Memory::Budget`
/// wave flushing without error.
#[test]
fn mixed_pipeline_barriers_non_fusion_fallbacks_and_tight_budget_waves() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed_and_budget.db");
    let (_db, conn) = open_pg_engine(&path);
    conn.execute("CREATE TABLE nums (id integer primary key, pad text)")
        .unwrap();
    conn.execute("CREATE TABLE trig_t (id integer primary key, val text)")
        .unwrap();
    conn.execute("CREATE TABLE trig_log (seen integer)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_after_ins AFTER INSERT ON trig_t BEGIN INSERT INTO trig_log VALUES (NEW.id); END",
    )
    .unwrap();
    conn.execute("CREATE TABLE fixed_c (id integer primary key, code char(4))")
        .unwrap();

    // Tight budget (~64 KiB) so 120 × ~600 B rows must flush across multiple automatic waves
    // without failing 53200 and with zero leaked bytes after Sync.
    let budget = Budget::new(Box::new(FixedLimit(64 * 1024)));
    let mut session = make_session(&conn, Some(Arc::clone(&budget)), 1003);

    // Prepare statements.
    let mut prep = Vec::new();
    prep.extend(parse_msg(
        "ins",
        "INSERT INTO nums (id, pad) VALUES ($1, $2)",
        &[],
    ));
    prep.extend(parse_msg("cnt", "SELECT count(*) FROM nums", &[]));
    prep.extend(parse_msg(
        "ins_trig",
        "INSERT INTO trig_t (id, val) VALUES ($1, $2)",
        &[],
    ));
    prep.extend(parse_msg(
        "ins_c4",
        "INSERT INTO fixed_c (id, code) VALUES ($1, $2)",
        &[],
    ));
    prep.extend(sync_msg());
    let msgs = drive(&mut session, &prep);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'1', b'1', b'1', b'1', b'Z']
    );

    // (a) Mixed pipeline: INSERT x 5 + SELECT + INSERT x 5 + Sync.
    let runs_before = conn.bulk_insert_fast_path_runs();
    let mut mixed = Vec::new();
    for i in 1..=5 {
        let s = i.to_string();
        mixed.extend(bind_text("", "ins", &[Some(&s), Some("w1")]));
        mixed.extend(execute_msg("", 0));
    }
    mixed.extend(bind_text("", "cnt", &[]));
    mixed.extend(execute_msg("", 0));
    for i in 6..=10 {
        let s = i.to_string();
        mixed.extend(bind_text("", "ins", &[Some(&s), Some("w2")]));
        mixed.extend(execute_msg("", 0));
    }
    mixed.extend(sync_msg());
    let msgs = drive(&mut session, &mixed);
    assert_eq!(
        conn.bulk_insert_fast_path_runs(),
        runs_before + 2,
        "two homogeneous INSERT waves separated by SELECT must run bulk fast path twice"
    );
    assert_eq!(data_rows(&msgs), vec![vec![Some("5".to_owned())]]);
    assert_eq!(msgs.last().unwrap(), &(b'Z', b"I".to_vec()));
    assert_eq!(
        query_engine_rows(&conn, "SELECT count(*) FROM nums"),
        vec![vec![Value::from_i64(10)]]
    );

    // (b) Describe / Close barriers + distinct named portals + named-portal reuse (42P03).
    let mut named_ok = Vec::new();
    named_ok.extend(bind_text("p1", "ins", &[Some("11"), Some("a")]));
    named_ok.extend(execute_msg("p1", 0));
    named_ok.extend(bind_text("p2", "ins", &[Some("12"), Some("b")]));
    named_ok.extend(execute_msg("p2", 0));
    named_ok.extend(describe_msg(b'P', "p2"));
    named_ok.extend(close_msg(b'P', "p1"));
    named_ok.extend(bind_text("p1", "ins", &[Some("13"), Some("c")]));
    named_ok.extend(execute_msg("p1", 0));
    named_ok.extend(sync_msg());
    let msgs = drive(&mut session, &named_ok);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'2', b'C', b'n', b'3', b'2', b'C', b'Z']
    );

    // Named-portal reuse without Close must fail with 42P03 and roll back the pipeline.
    let mut named_reuse = Vec::new();
    named_reuse.extend(bind_text("dup_p", "ins", &[Some("14"), Some("d")]));
    named_reuse.extend(execute_msg("dup_p", 0));
    named_reuse.extend(bind_text("dup_p", "ins", &[Some("15"), Some("e")]));
    named_reuse.extend(execute_msg("dup_p", 0));
    named_reuse.extend(sync_msg());
    let msgs = drive(&mut session, &named_reuse);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'E', b'Z']
    );
    assert_eq!(error_field(&msgs[2].1, b'C').as_deref(), Some("42P03"));
    assert_eq!(
        query_engine_rows(&conn, "SELECT count(*) FROM nums"),
        vec![vec![Value::from_i64(13)]]
    );

    // (c) max_rows > 0 non-fusion fallback executes cleanly without incrementing bulk fast path.
    let runs_before = conn.bulk_insert_fast_path_runs();
    let mut max_rows_pipe = Vec::new();
    max_rows_pipe.extend(bind_text("", "ins", &[Some("14"), Some("mr")]));
    max_rows_pipe.extend(execute_msg("", 1));
    max_rows_pipe.extend(sync_msg());
    let msgs = drive(&mut session, &max_rows_pipe);
    assert_insert_pipeline_reply(&msgs, 1, b'I');
    assert_eq!(
        conn.bulk_insert_fast_path_runs(),
        runs_before,
        "max_rows > 0 must not fuse onto bulk_insert_rows"
    );

    // (d) Trigger non-fusion fallback: every row fires trigger, zero bulk fast-path runs.
    let runs_before = conn.bulk_insert_fast_path_runs();
    let mut trig_pipe = Vec::new();
    for i in 1..=5 {
        let s = i.to_string();
        trig_pipe.extend(bind_text("", "ins_trig", &[Some(&s), Some("t")]));
        trig_pipe.extend(execute_msg("", 0));
    }
    trig_pipe.extend(sync_msg());
    let msgs = drive(&mut session, &trig_pipe);
    assert_insert_pipeline_reply(&msgs, 5, b'I');
    assert_eq!(
        conn.bulk_insert_fast_path_runs(),
        runs_before,
        "trigger-bearing table must fail closed from pipeline fusion"
    );
    assert_eq!(
        query_engine_rows(&conn, "SELECT seen FROM trig_log ORDER BY seen"),
        vec![
            vec![Value::from_i64(1)],
            vec![Value::from_i64(2)],
            vec![Value::from_i64(3)],
            vec![Value::from_i64(4)],
            vec![Value::from_i64(5)],
        ]
    );

    // (e) char(4) typmod coercion fails closed and still enforces 22001 at Bind time.
    let runs_before = conn.bulk_insert_fast_path_runs();
    let mut c4_pipe = Vec::new();
    c4_pipe.extend(bind_text("", "ins_c4", &[Some("1"), Some("ok")]));
    c4_pipe.extend(execute_msg("", 0));
    c4_pipe.extend(bind_text("", "ins_c4", &[Some("2"), Some("toolong")]));
    c4_pipe.extend(execute_msg("", 0));
    c4_pipe.extend(sync_msg());
    let msgs = drive(&mut session, &c4_pipe);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'E', b'Z']
    );
    assert_eq!(error_field(&msgs[2].1, b'C').as_deref(), Some("22001"));
    assert_eq!(conn.bulk_insert_fast_path_runs(), runs_before);
    assert_eq!(
        query_engine_rows(&conn, "SELECT count(*) FROM fixed_c"),
        vec![vec![Value::from_i64(0)]]
    );

    // (f) ON CONFLICT / RETURNING are never fused (rejected cleanly at Parse).
    for sql in [
        "INSERT INTO nums (id, pad) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        "INSERT INTO nums (id, pad) VALUES ($1, $2) RETURNING id",
    ] {
        let mut p = parse_msg("", sql, &[]);
        p.extend(sync_msg());
        let msgs = drive(&mut session, &p);
        assert_eq!(msgs[0].0, b'E');
        assert_eq!(error_field(&msgs[0].1, b'C').as_deref(), Some("0A000"));
    }

    // (g) Tight Memory::Budget automatic wave flushing without OOM error or leaked charges.
    let held_before = budget.held(Use::Sessions);
    let runs_before = conn.bulk_insert_fast_path_runs();
    let big_pad = "x".repeat(700);
    let mut wave_pipe = Vec::new();
    for i in 1000..1120 {
        let s = i.to_string();
        wave_pipe.extend(bind_text("", "ins", &[Some(&s), Some(&big_pad)]));
        wave_pipe.extend(execute_msg("", 0));
    }
    wave_pipe.extend(sync_msg());
    let msgs = drive(&mut session, &wave_pipe);
    assert_insert_pipeline_reply(&msgs, 120, b'I');
    assert!(
        conn.bulk_insert_fast_path_runs() >= runs_before + 2,
        "120 x 700B rows under 64 KiB budget must automatically flush across >= 2 bulk waves (runs delta = {})",
        conn.bulk_insert_fast_path_runs() - runs_before
    );
    assert_eq!(
        budget.held(Use::Sessions),
        held_before,
        "all fused wave charges must be refunded cleanly after Sync"
    );
    assert_eq!(
        query_engine_rows(&conn, "SELECT count(*) FROM nums WHERE id >= 1000"),
        vec![vec![Value::from_i64(120)]]
    );

    // Multi-wave rollback: wave 1 flushes cleanly under tight budget, then wave 2 hits 23505 ->
    // BOTH wave 1 AND wave 2 must roll back completely!
    let mut wave_fail = Vec::new();
    for i in 2000..2110 {
        let s = i.to_string();
        wave_fail.extend(bind_text("", "ins", &[Some(&s), Some(&big_pad)]));
        wave_fail.extend(execute_msg("", 0));
    }
    // Duplicate key 1000 in wave 2+:
    wave_fail.extend(bind_text("", "ins", &[Some("1000"), Some(&big_pad)]));
    wave_fail.extend(execute_msg("", 0));
    wave_fail.extend(sync_msg());
    let msgs = drive(&mut session, &wave_fail);
    assert_eq!(msgs.len(), 110 * 2 + 3);
    assert_eq!(msgs[110 * 2].0, b'2');
    assert_eq!(
        error_field(&msgs[110 * 2 + 1].1, b'C').as_deref(),
        Some("23505")
    );
    assert_eq!(msgs[110 * 2 + 2], (b'Z', b"I".to_vec()));
    assert_eq!(
        budget.held(Use::Sessions),
        held_before,
        "failed multi-wave pipeline must refund all budget charges"
    );
    assert_eq!(
        query_engine_rows(&conn, "SELECT count(*) FROM nums WHERE id >= 2000"),
        vec![vec![Value::from_i64(0)]],
        "wave 1 rows must be rolled back when wave 2 fails in implicit pipeline transaction"
    );

    // (h) Schema change between Parse and Bind fails closed cleanly (42P01 after DROP TABLE).
    let drop_msgs = drive(&mut session, &query_msg("DROP TABLE IF EXISTS nums"));
    assert_eq!(command_tag(&drop_msgs[0].1), "DROP TABLE");
    let mut after_drop = bind_text("", "ins", &[Some("9999"), Some("gone")]);
    after_drop.extend(execute_msg("", 0));
    after_drop.extend(sync_msg());
    let msgs = drive(&mut session, &after_drop);
    assert_eq!(msgs[0].0, b'E');
    assert_eq!(error_field(&msgs[0].1, b'C').as_deref(), Some("42P01"));
    assert_eq!(msgs.last().unwrap(), &(b'Z', b"I".to_vec()));
}

/// AC-T1.4.1, T-PG.10.1, T-PG.15.1: Interaction with `W4-D3a` async commit: `SET lock_timeout =
/// '1ms'` with 200× pipelined inserts and `Sync` flushes fused rows via `bulk_insert_rows` first,
/// then transitions to `Next::WaitCommit`, ignores `lock_timed_out()` / `check_deadlock()` while
/// commit runs off-thread, completes durably on `finish_commit`, and cleanly surfaces off-thread
/// commit errors.
#[test]
fn pipeline_fusion_preserves_w4d3a_async_commit_under_short_lock_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("async_commit_pipe.db");
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let entered = Mutex::new(Some(entered_tx));
    let release = Mutex::new(Some(release_rx));
    let armed = Arc::new(AtomicBool::new(false));
    let armed_worker = Arc::clone(&armed);

    let committer = Committer::with_runner(16, move |conn| {
        if armed_worker.swap(false, Ordering::SeqCst) {
            if let Some(tx) = entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = release.lock().unwrap().take() {
                let _ = rx.recv_timeout(GUARD_TIMEOUT);
            }
        }
        conn.execute("COMMIT")
    });

    {
        let (_db, conn) = open_pg_engine(&path);
        let mut session = make_session_with_committer(&conn, None, Some(committer), 1005);

        let drive_async = |session: &mut Session, input: &[u8]| -> Vec<(u8, Vec<u8>)> {
            let mut held = input.to_vec();
            let mut out = Vec::new();
            let (wake_tx, wake_rx) = mpsc::channel();
            let waker = Waker::from(Arc::new(NotifyWaker(wake_tx)));
            loop {
                let step = session.step(&held, roles(), &mut out).unwrap();
                held.drain(..step.consumed);
                match step.next {
                    Next::Continue | Next::Flush => {}
                    Next::Need(_) if held.is_empty() => return parse_messages(&out),
                    Next::WaitCommit => {
                        let mut cx = Context::from_waker(&waker);
                        while session.poll_commit(&mut cx).is_pending() {
                            wake_rx.recv_timeout(GUARD_TIMEOUT).unwrap();
                        }
                        let done = session.finish_commit(&mut out).unwrap();
                        assert_eq!(done.next, Next::Continue);
                    }
                    other => panic!("unexpected step outcome: {other:?}"),
                }
            }
        };

        let msgs = drive_async(
            &mut session,
            &query_msg("CREATE TABLE events (id int not null, payload text)"),
        );
        assert_eq!(command_tag(&msgs[0].1), "CREATE TABLE");

        let msgs = drive_async(&mut session, &query_msg("SET lock_timeout = '1ms'"));
        assert_eq!(command_tag(&msgs[0].1), "SET");

        let mut prep = parse_msg(
            "ins",
            "INSERT INTO events (id, payload) VALUES ($1, $2)",
            &[],
        );
        prep.extend(sync_msg());
        let msgs = drive_async(&mut session, &prep);
        assert_eq!(
            msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
            vec![b'1', b'Z']
        );

        // Arm the slow commit gate right before the 200-row pipeline Sync.
        let runs_before = conn.bulk_insert_fast_path_runs();
        armed.store(true, Ordering::SeqCst);
        let mut pipe = Vec::new();
        for i in 1..=200 {
            let s = i.to_string();
            let p = format!("ev-{i}");
            pipe.extend(bind_text("", "ins", &[Some(&s), Some(&p)]));
            pipe.extend(execute_msg("", 0));
        }
        pipe.extend(sync_msg());

        let mut held = pipe;
        let mut out = Vec::new();
        loop {
            let step = session.step(&held, roles(), &mut out).unwrap();
            held.drain(..step.consumed);
            match step.next {
                Next::Continue => {}
                Next::WaitCommit => break,
                other => panic!("expected WaitCommit after fused Sync flush, got {other:?}"),
            }
        }
        assert!(
            held.is_empty(),
            "all pipeline + Sync bytes consumed before WaitCommit"
        );
        assert_eq!(
            conn.bulk_insert_fast_path_runs(),
            runs_before + 1,
            "Sync must flush the fused batch via bulk_insert_rows BEFORE starting off-thread commit"
        );
        // All 200 (2 + C) messages are already written; ReadyForQuery waits for durable commit.
        let before_commit = parse_messages(&out);
        assert_eq!(before_commit.len(), 400);
        assert!(
            before_commit
                .iter()
                .all(|(tag, _)| *tag == b'2' || *tag == b'C')
        );

        // Wait until Sync's off-thread commit is actively executing on the commit worker.
        entered_rx.recv_timeout(GUARD_TIMEOUT).unwrap();
        let (wake_tx, wake_rx) = mpsc::channel();
        let waker = Waker::from(Arc::new(NotifyWaker(wake_tx)));
        let mut cx = Context::from_waker(&waker);
        assert!(session.poll_commit(&mut cx).is_pending());

        // lock_timeout and deadlock_timeout must NEVER cancel an in-flight off-thread commit.
        session.lock_timed_out();
        assert!(!session.check_deadlock());

        // Release the slow commit; finish_commit must emit Z('I') without 55P03.
        release_tx.send(()).unwrap();
        while session.poll_commit(&mut cx).is_pending() {
            wake_rx.recv_timeout(GUARD_TIMEOUT).unwrap();
        }
        let finished = session.finish_commit(&mut out).unwrap();
        assert_eq!(finished.next, Next::Continue);
        let all = parse_messages(&out);
        assert_insert_pipeline_reply(&all, 200, b'I');
    }

    // Durable reopen verifies all 200 rows committed cleanly.
    let (_db, conn) = open_pg_engine(&path);
    assert_eq!(
        query_engine_rows(&conn, "SELECT count(*) FROM events"),
        vec![vec![Value::from_i64(200)]]
    );

    // Off-thread commit failure after fused Sync surfaces ErrorResponse + Z('I') cleanly.
    let fail_committer = Committer::with_runner(4, |conn| {
        let _ = conn.execute("ROLLBACK");
        Err(LimboError::InternalError(
            "injected sync commit failure".to_owned(),
        ))
    });
    let mut fail_session = make_session_with_committer(&conn, None, Some(fail_committer), 1006);
    let mut prep = parse_msg(
        "ins2",
        "INSERT INTO events (id, payload) VALUES ($1, $2)",
        &[],
    );
    prep.extend(sync_msg());
    let msgs = drive(&mut fail_session, &prep);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'1', b'Z']
    );

    let mut pipe = bind_text("", "ins2", &[Some("999"), Some("fail")]);
    pipe.extend(execute_msg("", 0));
    pipe.extend(sync_msg());
    let mut held = pipe;
    let mut out = Vec::new();
    loop {
        let step = fail_session.step(&held, roles(), &mut out).unwrap();
        held.drain(..step.consumed);
        match step.next {
            Next::Continue => {}
            Next::WaitCommit => break,
            other => panic!("expected WaitCommit, got {other:?}"),
        }
    }
    let (wake_tx, wake_rx) = mpsc::channel();
    let waker = Waker::from(Arc::new(NotifyWaker(wake_tx)));
    let mut cx = Context::from_waker(&waker);
    while fail_session.poll_commit(&mut cx).is_pending() {
        wake_rx.recv_timeout(GUARD_TIMEOUT).unwrap();
    }
    let done = fail_session.finish_commit(&mut out).unwrap();
    assert_eq!(done.next, Next::Continue);
    let msgs = parse_messages(&out);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'E', b'Z']
    );
    assert_eq!(msgs[3], (b'Z', b"I".to_vec()));
}

/// AC-T1.3.1, T-PG.10.2, T-PG.14.1, T-PG.15.1: Concurrent `RowTaken` lock wait during fused batch
/// flush suspends cleanly (`Next::Wait`) without losing buffered rows or duplicating
/// `BindComplete`, and resumes cleanly on holder rollback, holder commit (`23505`), or
/// `lock_timeout` (`55P03`) with zero leaked budget bytes.
#[test]
fn fused_flush_suspends_and_resumes_cleanly_on_row_lock_wait() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lock_wait_pipe.db");
    let (db, conn_a) = open_pg_engine(&path);
    conn_a
        .execute("CREATE TABLE lock_rows (k integer primary key, v text)")
        .unwrap();
    let conn_b = db
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();

    let budget_b = Budget::new(Box::new(FixedLimit(4 * 1024 * 1024)));
    let mut sa = make_session(&conn_a, None, 2001);
    let mut sb = make_session(&conn_b, Some(Arc::clone(&budget_b)), 2002);

    let mut prep = parse_msg("ins", "INSERT INTO lock_rows (k, v) VALUES ($1, $2)", &[]);
    prep.extend(sync_msg());
    let prep_msgs = drive(&mut sb, &prep);
    assert_eq!(
        prep_msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'1', b'Z'],
        "unexpected Parse replies: {prep_msgs:?}"
    );
    let held_after_prep = budget_b.held(Use::Sessions);

    // Case A: Holder A holds uncommitted key 2; B pipelines [1, 2, 3] + Sync -> waits on key 2;
    // A rolls back -> B resumes and commits all 3 rows with exact wire framing (no duplicate '2').
    let hold_a = drive(
        &mut sa,
        &query_msg("BEGIN; INSERT INTO lock_rows (k, v) VALUES (2, 'a')"),
    );
    assert_eq!(
        hold_a.last().unwrap(),
        &(b'Z', b"T".to_vec()),
        "expected holder A in open tx, got {hold_a:?}"
    );

    let mut pipe = Vec::new();
    pipe.extend(bind_text("", "ins", &[Some("1"), Some("b1")]));
    pipe.extend(execute_msg("", 0));
    pipe.extend(bind_text("", "ins", &[Some("2"), Some("b2")]));
    pipe.extend(execute_msg("", 0));
    pipe.extend(bind_text("", "ins", &[Some("3"), Some("b3")]));
    pipe.extend(execute_msg("", 0));
    pipe.extend(sync_msg());

    let mut out = Vec::new();
    let mut held = pipe;
    loop {
        let step = sb.step(&held, roles(), &mut out).unwrap();
        held.drain(..step.consumed);
        match step.next {
            Next::Continue => {}
            Next::Wait => break,
            other => panic!("expected Wait on contended row 2, got {other:?}"),
        }
    }
    assert!(held.is_empty(), "Sync was consumed before waiting");
    let before_resume = parse_messages(&out);
    // Row 0 succeeded (2 + C), row 1 emitted BindComplete (2) and paused waiting for A!
    assert_eq!(
        before_resume.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'2']
    );

    // A rolls back -> B resumes and finishes row 1 (C only, no duplicate '2') + row 2 (2 + C) + Z('I').
    drive(&mut sa, &query_msg("ROLLBACK"));
    let mut cx = Context::from_waker(std::task::Waker::noop());
    assert_eq!(sb.poll_wait(&mut cx), Poll::Ready(()));
    let resumed = sb.resume(&mut out).unwrap();
    assert_eq!(resumed.next, Next::Continue);
    let all = parse_messages(&out);
    assert_insert_pipeline_reply(&all, 3, b'I');
    assert_eq!(budget_b.held(Use::Sessions), held_after_prep);
    assert_eq!(
        query_engine_rows(&conn_a, "SELECT k, v FROM lock_rows ORDER BY k"),
        vec![
            vec![Value::from_i64(1), Value::build_text("b1".to_owned())],
            vec![Value::from_i64(2), Value::build_text("b2".to_owned())],
            vec![Value::from_i64(3), Value::build_text("b3".to_owned())],
        ]
    );

    // Case B: Holder A holds uncommitted key 20; B pipelines [10, 20, 30] + Flush -> waits;
    // A commits -> B resumes -> row 1 fails 23505, returns Next::Flush, skips trailing messages.
    assert_eq!(
        drive(
            &mut sa,
            &query_msg("BEGIN; INSERT INTO lock_rows (k, v) VALUES (20, 'a20')")
        )
        .last()
        .unwrap(),
        &(b'Z', b"T".to_vec())
    );
    let mut flush_pipe = Vec::new();
    flush_pipe.extend(bind_text("", "ins", &[Some("10"), Some("b10")]));
    flush_pipe.extend(execute_msg("", 0));
    flush_pipe.extend(bind_text("", "ins", &[Some("20"), Some("b20")]));
    flush_pipe.extend(execute_msg("", 0));
    flush_pipe.extend(bind_text("", "ins", &[Some("30"), Some("b30")]));
    flush_pipe.extend(execute_msg("", 0));
    flush_pipe.extend(flush_msg());

    out.clear();
    held = flush_pipe;
    loop {
        let step = sb.step(&held, roles(), &mut out).unwrap();
        held.drain(..step.consumed);
        match step.next {
            Next::Continue => {}
            Next::Wait => break,
            other => panic!("expected Wait on Flush, got {other:?}"),
        }
    }
    drive(&mut sa, &query_msg("COMMIT"));
    assert_eq!(sb.poll_wait(&mut cx), Poll::Ready(()));
    let resumed = sb.resume(&mut out).unwrap();
    assert_eq!(resumed.next, Next::Flush);
    let after = parse_messages(&out);
    assert_eq!(
        after.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'2', b'E']
    );
    assert_eq!(error_field(&after[3].1, b'C').as_deref(), Some("23505"));
    // Finish with Sync to clear skip_to_sync and verify row 10 was rolled back.
    let sync_msgs = drive(&mut sb, &sync_msg());
    assert_eq!(sync_msgs, vec![(b'Z', b"I".to_vec())]);
    assert_eq!(budget_b.held(Use::Sessions), held_after_prep);
    assert_eq!(
        query_engine_rows(&conn_a, "SELECT k FROM lock_rows WHERE k >= 10 ORDER BY k"),
        vec![vec![Value::from_i64(20)]]
    );

    // Case C: lock_timeout (55P03) during fused replay wait aborts cleanly, rolls back row 0,
    // emits exact 2 + C + 2 + E(55P03) + Z('I'), and refunds all buffered fused bytes.
    assert_eq!(
        drive(
            &mut sa,
            &query_msg("BEGIN; INSERT INTO lock_rows (k, v) VALUES (50, 'a50')")
        )
        .last()
        .unwrap(),
        &(b'Z', b"T".to_vec())
    );
    let mut timeout_pipe = Vec::new();
    timeout_pipe.extend(bind_text("", "ins", &[Some("40"), Some("b40")]));
    timeout_pipe.extend(execute_msg("", 0));
    timeout_pipe.extend(bind_text("", "ins", &[Some("50"), Some("b50")]));
    timeout_pipe.extend(execute_msg("", 0));
    timeout_pipe.extend(bind_text("", "ins", &[Some("60"), Some("b60")]));
    timeout_pipe.extend(execute_msg("", 0));
    timeout_pipe.extend(sync_msg());

    out.clear();
    held = timeout_pipe;
    loop {
        let step = sb.step(&held, roles(), &mut out).unwrap();
        held.drain(..step.consumed);
        match step.next {
            Next::Continue => {}
            Next::Wait => break,
            other => panic!("expected Wait on contended row 50, got {other:?}"),
        }
    }
    sb.lock_timed_out();
    let resumed = sb.resume(&mut out).unwrap();
    assert_eq!(resumed.next, Next::Continue);
    let timed = parse_messages(&out);
    assert_eq!(
        timed.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'2', b'E', b'Z']
    );
    assert_eq!(error_field(&timed[3].1, b'C').as_deref(), Some("55P03"));
    assert_eq!(timed[4], (b'Z', b"I".to_vec()));
    assert_eq!(
        budget_b.held(Use::Sessions),
        held_after_prep,
        "lock_timeout during fused replay must refund all remaining fused row charges"
    );
    drive(&mut sa, &query_msg("ROLLBACK"));
    assert_eq!(
        query_engine_rows(&conn_a, "SELECT k FROM lock_rows WHERE k >= 40 ORDER BY k"),
        Vec::<Vec<Value>>::new()
    );
}

/// AC-T1.1.1, T-PG.11.1: `TRUNCATE p, c` (parent listed before child with live FK child rows)
/// succeeds with `CommandComplete("TRUNCATE TABLE")` and empties both tables on a default
/// `Executor`, whose foreign keys are enforced (`ExecuteTruncate` empties its list as one).
#[test]
fn truncate_parent_before_child_with_live_fk_rows_succeeds_on_default_executor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("truncate_fk.db");
    let (_db, conn) = open_pg_engine(&path);
    conn.execute("CREATE TABLE p (id integer primary key)")
        .unwrap();
    conn.execute("CREATE TABLE c (id integer primary key, pid integer references p(id))")
        .unwrap();
    conn.execute("INSERT INTO p VALUES (1)").unwrap();
    conn.execute("INSERT INTO c VALUES (10, 1)").unwrap();

    let mut session = make_session(&conn, None, 3001);

    let msgs = drive(&mut session, &query_msg("TRUNCATE p, c"));
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'C', b'Z'],
        "TRUNCATE p, c failed: {msgs:?}"
    );
    assert_eq!(command_tag(&msgs[0].1), "TRUNCATE TABLE");
    assert_eq!(msgs[1], (b'Z', b"I".to_vec()));
    assert!(
        conn.foreign_keys_enabled(),
        "Executor::new enforces foreign keys, as 19 always does"
    );
    assert_eq!(
        query_engine_rows(&conn, "SELECT count(*) FROM p"),
        vec![vec![Value::from_i64(0)]]
    );
    assert_eq!(
        query_engine_rows(&conn, "SELECT count(*) FROM c"),
        vec![vec![Value::from_i64(0)]]
    );

    // Re-seed and verify `TRUNCATE TABLE p, c` form identically.
    conn.execute("INSERT INTO p VALUES (2)").unwrap();
    conn.execute("INSERT INTO c VALUES (20, 2)").unwrap();
    let msgs = drive(&mut session, &query_msg("TRUNCATE TABLE p, c"));
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'C', b'Z'],
        "TRUNCATE TABLE p, c failed: {msgs:?}"
    );
    assert_eq!(command_tag(&msgs[0].1), "TRUNCATE TABLE");
    assert_eq!(
        query_engine_rows(&conn, "SELECT count(*) FROM p"),
        vec![vec![Value::from_i64(0)]]
    );
    assert_eq!(
        query_engine_rows(&conn, "SELECT count(*) FROM c"),
        vec![vec![Value::from_i64(0)]]
    );
}

/// AC-T1.1.1, AC-MB.1.2, T-PG.10.3: A 40-column table receiving a 2-column pipelined `INSERT`
/// under a tight `Memory::Budget` charges the full transient `Connection::bulk_insert_rows`
/// staging footprint per row (including table-width `Value` materialization, omitted `DEFAULT`
/// payload clones, `rowids`, and index sort vectors) so waves flush within budget and insert all
/// rows identically with zero leaked charges.
#[test]
fn wide_40_col_partial_insert_under_tight_budget_flushes_within_staging_budget() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wide40_budget.db");
    let (_db, conn) = open_pg_engine(&path);

    let default_text = "0123456789abcdef0123456789abcdef";
    let mut ddl = format!(
        "CREATE TABLE wide40 (id integer primary key, v integer, c02 text DEFAULT '{default_text}'"
    );
    for col in 3..40 {
        ddl.push_str(&format!(", c{col:02} text"));
    }
    ddl.push(')');
    conn.execute(&ddl).unwrap();
    conn.execute("CREATE INDEX idx_wide40_v ON wide40 (v)")
        .unwrap();
    conn.execute("CREATE INDEX idx_wide40_c02 ON wide40 (c02)")
        .unwrap();

    let budget_limit: u64 = 48 * 1024;
    let budget = Budget::new(Box::new(FixedLimit(budget_limit)));
    let mut session = make_session(&conn, Some(Arc::clone(&budget)), 3002);

    let mut prep = parse_msg("ins_w", "INSERT INTO wide40 (id, v) VALUES ($1, $2)", &[]);
    prep.extend(sync_msg());
    let msgs = drive(&mut session, &prep);
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'1', b'Z']
    );

    let held_before = budget.held(Use::Sessions);
    let remaining_budget = usize::try_from(budget_limit - held_before).unwrap();
    let row_count = 200usize;
    // Physical lower bound: `OpBulkInsertState::values` alone allocates `40 * size_of::<Value>()`
    // per row in each wave, so staying within `remaining_budget` requires at least this many waves.
    let min_materialized_bytes =
        row_count * (40 * std::mem::size_of::<Value>() + default_text.len());
    let min_waves = u64::try_from(min_materialized_bytes.div_ceil(remaining_budget)).unwrap();
    assert!(
        min_waves >= 3,
        "test setup must force multiple waves (min_waves={min_waves}, remaining={remaining_budget})"
    );

    let runs_before = conn.bulk_insert_fast_path_runs();
    let mut pipe = Vec::new();
    for i in 1..=row_count {
        let id = i.to_string();
        let v = (i * 10).to_string();
        pipe.extend(bind_text("", "ins_w", &[Some(&id), Some(&v)]));
        pipe.extend(execute_msg("", 0));
    }
    pipe.extend(sync_msg());

    let msgs = drive(&mut session, &pipe);
    assert_insert_pipeline_reply(&msgs, row_count, b'I');

    let waves = conn.bulk_insert_fast_path_runs() - runs_before;
    assert!(
        waves >= min_waves,
        "wide 40-col partial INSERT must flush across >= {min_waves} waves to stay within {remaining_budget} B budget, got {waves} wave(s)"
    );
    assert_eq!(
        budget.held(Use::Sessions),
        held_before,
        "all wide-table wave charges must be refunded cleanly after Sync"
    );

    let rows = query_engine_rows(&conn, "SELECT id, v, c02, c39 FROM wide40 ORDER BY id");
    assert_eq!(rows.len(), row_count);
    assert_eq!(
        rows[0],
        vec![
            Value::from_i64(1),
            Value::from_i64(10),
            Value::build_text(default_text.to_owned()),
            Value::Null,
        ]
    );
    assert_eq!(
        rows[row_count - 1],
        vec![
            Value::from_i64(i64::try_from(row_count).unwrap()),
            Value::from_i64(i64::try_from(row_count * 10).unwrap()),
            Value::build_text(default_text.to_owned()),
            Value::Null,
        ]
    );
}

/// AC-T1.1.1, T-PG.10.1, T-PG.14.1: If another connection runs DDL (adding a trigger, `CHECK`
/// constraint, or column/index) between deferred pipelined `Execute` and flush (`Sync`),
/// `flush_fused` re-checks `schema_version`, skips `bulk_insert_rows` against the stale plan,
/// and replays sequentially against the current schema so every new trigger/constraint is enforced.
#[test]
fn flush_rechecks_schema_version_and_enforces_concurrent_ddl_before_bulk_insert() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stale_ddl_flush.db");
    let (db, conn_a) = open_pg_engine(&path);
    let conn_b = db
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();

    // Case A: Concurrent `CREATE TRIGGER` added between deferred `Execute` and `Sync`.
    conn_a
        .execute("CREATE TABLE ddl_trig (id integer primary key, val integer)")
        .unwrap();
    conn_a
        .execute("CREATE TABLE ddl_audit (seen integer)")
        .unwrap();

    let mut session = make_session(&conn_a, None, 3003);
    let mut prep = parse_msg(
        "ins_trig",
        "INSERT INTO ddl_trig (id, val) VALUES ($1, $2)",
        &[],
    );
    prep.extend(sync_msg());
    assert_eq!(
        drive(&mut session, &prep)
            .iter()
            .map(|m| m.0)
            .collect::<Vec<_>>(),
        vec![b'1', b'Z']
    );

    // Defer 3 pipelined Executes WITHOUT Sync yet.
    let runs_before = conn_a.bulk_insert_fast_path_runs();
    let mut deferred = Vec::new();
    for i in 1..=3 {
        let s = i.to_string();
        let v = (i * 10).to_string();
        deferred.extend(bind_text("", "ins_trig", &[Some(&s), Some(&v)]));
        deferred.extend(execute_msg("", 0));
    }
    let pre_sync = drive(&mut session, &deferred);
    assert!(
        pre_sync.is_empty(),
        "pipelined Executes before Sync should stay deferred, got {pre_sync:?}"
    );

    // Concurrent connection B installs an AFTER INSERT trigger before Sync arrives!
    conn_b
        .execute(
            "CREATE TRIGGER tr_ddl_after AFTER INSERT ON ddl_trig BEGIN INSERT INTO ddl_audit VALUES (NEW.id); END",
        )
        .unwrap();

    let msgs = drive(&mut session, &sync_msg());
    assert_insert_pipeline_reply(&msgs, 3, b'I');
    assert_eq!(
        conn_a.bulk_insert_fast_path_runs(),
        runs_before,
        "stale schema_version at flush must bypass bulk_insert_rows and replay sequentially"
    );
    assert_eq!(
        query_engine_rows(&conn_b, "SELECT seen FROM ddl_audit ORDER BY seen"),
        vec![
            vec![Value::from_i64(1)],
            vec![Value::from_i64(2)],
            vec![Value::from_i64(3)],
        ],
        "concurrently added trigger must fire for every deferred row"
    );

    // Case B: Concurrent `CHECK` constraint added between deferred `Execute` and `Sync`.
    conn_a
        .execute("CREATE TABLE ddl_chk (id integer primary key, val integer)")
        .unwrap();
    let mut prep = parse_msg(
        "ins_chk",
        "INSERT INTO ddl_chk (id, val) VALUES ($1, $2)",
        &[],
    );
    prep.extend(sync_msg());
    assert_eq!(
        drive(&mut session, &prep)
            .iter()
            .map(|m| m.0)
            .collect::<Vec<_>>(),
        vec![b'1', b'Z']
    );

    let runs_before = conn_a.bulk_insert_fast_path_runs();
    let mut deferred = Vec::new();
    deferred.extend(bind_text("", "ins_chk", &[Some("1"), Some("10")]));
    deferred.extend(execute_msg("", 0));
    deferred.extend(bind_text("", "ins_chk", &[Some("2"), Some("-5")]));
    deferred.extend(execute_msg("", 0));
    assert!(drive(&mut session, &deferred).is_empty());

    // Connection B replaces `ddl_chk` with a CHECK(val > 0) table before Sync arrives!
    conn_b.execute("DROP TABLE ddl_chk").unwrap();
    conn_b
        .execute("CREATE TABLE ddl_chk (id integer primary key, val integer CHECK (val > 0))")
        .unwrap();

    let msgs = drive(&mut session, &sync_msg());
    assert_eq!(
        msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
        vec![b'2', b'C', b'2', b'E', b'Z']
    );
    assert_eq!(error_field(&msgs[3].1, b'C').as_deref(), Some("23514"));
    assert_eq!(msgs[4], (b'Z', b"I".to_vec()));
    assert_eq!(
        conn_a.bulk_insert_fast_path_runs(),
        runs_before,
        "stale schema_version at flush must bypass bulk_insert_rows"
    );
    assert_eq!(
        query_engine_rows(&conn_b, "SELECT count(*) FROM ddl_chk"),
        vec![vec![Value::from_i64(0)]],
        "implicit pipeline transaction must roll back row 0 when row 1 violates new CHECK"
    );

    // Case C: Concurrent `CREATE INDEX` between deferred `Execute` and `Sync` bumps
    // `schema_version` (invalidating the stale `FusedInsertPlan`'s `index_count`); `flush_fused`
    // must bypass `bulk_insert_rows` (zero fast-path runs) and replay sequentially so the new
    // index is maintained identically.
    conn_a
        .execute("CREATE TABLE ddl_col (id integer primary key, val integer)")
        .unwrap();
    let mut prep = parse_msg(
        "ins_col",
        "INSERT INTO ddl_col (id, val) VALUES ($1, $2)",
        &[],
    );
    prep.extend(sync_msg());
    assert_eq!(
        drive(&mut session, &prep)
            .iter()
            .map(|m| m.0)
            .collect::<Vec<_>>(),
        vec![b'1', b'Z']
    );

    let runs_before = conn_a.bulk_insert_fast_path_runs();
    let mut deferred = Vec::new();
    deferred.extend(bind_text("", "ins_col", &[Some("1"), Some("7")]));
    deferred.extend(execute_msg("", 0));
    deferred.extend(bind_text("", "ins_col", &[Some("2"), Some("8")]));
    deferred.extend(execute_msg("", 0));
    assert!(drive(&mut session, &deferred).is_empty());

    conn_b
        .execute("CREATE INDEX idx_ddl_col_val ON ddl_col (val)")
        .unwrap();

    let msgs = drive(&mut session, &sync_msg());
    assert_insert_pipeline_reply(&msgs, 2, b'I');
    assert_eq!(
        conn_a.bulk_insert_fast_path_runs(),
        runs_before,
        "concurrent CREATE INDEX must bypass stale FusedInsertPlan rather than calling bulk_insert_rows"
    );
    assert_eq!(
        query_engine_rows(
            &conn_b,
            "SELECT id, val FROM ddl_col WHERE val = 8 ORDER BY id"
        ),
        vec![vec![Value::from_i64(2), Value::from_i64(8)]]
    );
}

/// AC-T1.1.1, T-PG.10.1: If `start_command()` / `ensure_transaction()` fails while a `FusedBatch`
/// already holds completed deferred `(Bind + Execute)` rows, neither `extended_bind` nor
/// `flush_fused` silently swallows the earlier row's `BindComplete` (`2`) before emitting `E`.
#[test]
fn start_command_and_flush_transaction_failures_preserve_prior_deferred_replies() {
    // Case A: `start_command()` fails during `extended_bind` of row 1 after row 0 was deferred.
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("start_cmd_fail_bind.db");
        let (_db, conn) = open_pg_engine(&path);
        conn.execute("CREATE TABLE t (id integer primary key, val text)")
            .unwrap();
        let mut session = make_session(&conn, None, 3004);

        let mut prep = parse_msg("ins", "INSERT INTO t (id, val) VALUES ($1, $2)", &[]);
        prep.extend(sync_msg());
        assert_eq!(
            drive(&mut session, &prep)
                .iter()
                .map(|m| m.0)
                .collect::<Vec<_>>(),
            vec![b'1', b'Z']
        );

        // Defer row 0 (Bind_0 + Execute_0 -> Block::Started, pipelining == true, auto_commit == true).
        let mut row0 = bind_text("", "ins", &[Some("1"), Some("a")]);
        row0.extend(execute_msg("", 0));
        assert!(drive(&mut session, &row0).is_empty());

        // Close connection so row 1's `start_command()` -> `ensure_transaction()` (`BEGIN`) fails.
        conn.close().unwrap();

        let mut row1_and_sync = bind_text("", "ins", &[Some("2"), Some("b")]);
        row1_and_sync.extend(execute_msg("", 0));
        row1_and_sync.extend(sync_msg());
        let msgs = drive(&mut session, &row1_and_sync);
        assert_eq!(
            msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
            vec![b'2', b'E', b'Z'],
            "row 0's BindComplete must be emitted before ErrorResponse when start_command fails, got {msgs:?}"
        );
        assert_eq!(msgs[2], (b'Z', b"I".to_vec()));
    }

    // Case B: `ensure_transaction()` fails inside `flush_fused` at `Sync` after row 0 was deferred.
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("start_cmd_fail_sync.db");
        let (_db, conn) = open_pg_engine(&path);
        conn.execute("CREATE TABLE t (id integer primary key, val text)")
            .unwrap();
        let mut session = make_session(&conn, None, 3005);

        let mut prep = parse_msg("ins", "INSERT INTO t (id, val) VALUES ($1, $2)", &[]);
        prep.extend(sync_msg());
        assert_eq!(
            drive(&mut session, &prep)
                .iter()
                .map(|m| m.0)
                .collect::<Vec<_>>(),
            vec![b'1', b'Z']
        );

        let mut row0 = bind_text("", "ins", &[Some("1"), Some("a")]);
        row0.extend(execute_msg("", 0));
        assert!(drive(&mut session, &row0).is_empty());

        conn.close().unwrap();

        let msgs = drive(&mut session, &sync_msg());
        assert_eq!(
            msgs.iter().map(|m| m.0).collect::<Vec<_>>(),
            vec![b'2', b'E', b'Z'],
            "row 0's BindComplete must be emitted before ErrorResponse when flush_fused transaction start fails, got {msgs:?}"
        );
        assert_eq!(msgs[2], (b'Z', b"I".to_vec()));
    }
}
