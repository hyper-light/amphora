//! Behavioral verification for PG-BIG-10B:
//! - Compile-time `Send` proofs for PostgreSQL [`Session`] and [`Executor`] (zero `unsafe`).
//! - State-driven idle-migration gate ([`Session::can_migrate`] / [`Statements::can_migrate`])
//!   returning `false` in every non-idle phase/activity/transaction/portal/batch/fence state and
//!   `true` once cleanly idle.
//! - End-to-end cross-thread handoff (`std::thread::spawn` + `mpsc::channel`) preserving prepared
//!   statements, cached analyses/templates/compiled plans, wire results, and exact `Budget`
//!   (`Use::Sessions`) lease accounting (`AC-MB.1.1`, `AC-MB.1.2`) with zero leaked bytes.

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

use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::thread;

use amphora::memory::{Budget, Reading, Readings, Use};
use amphora::postgres::execute::{Database, Executor, SessionRole, system_clock};
use amphora::postgres::extended::{Message, Paired};
use amphora::postgres::scram::{self, ScramSecret};
use amphora::postgres::session::{
    Config, Copy as PgCopy, Flow, Next, Role, Roles, Seed, Session, Statements, TxStatus,
    WaitLimits,
};
use amphora::postgres::wire::{PROTOCOL_3_2, PgError};
use amphora_engine::storage::versioned::switch::DurableFence;
use amphora_engine::{ConnectOpts, Database as EngineDb, OpenOptions, PlatformIO, PostgresDialect};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

const PASSWORD: &str = "migration-pass";
const SALT: [u8; 16] = *b"0123456789abcdef";

struct StaticBudget(u64);

impl Readings for StaticBudget {
    fn read(&self) -> Reading {
        Reading {
            limit: Some(self.0),
            resident: None,
        }
    }
}

fn make_budget(limit: u64) -> Arc<Budget> {
    Budget::new(Box::new(StaticBudget(limit)))
}

struct TestRoles {
    secret: ScramSecret,
}

impl Roles for TestRoles {
    fn role(&self, user: &str) -> Option<Role> {
        (user == "ada").then(|| Role {
            secret: self.secret.clone(),
            superuser: true,
        })
    }
}

fn roles() -> &'static TestRoles {
    static ROLES: OnceLock<TestRoles> = OnceLock::new();
    ROLES.get_or_init(|| TestRoles {
        secret: ScramSecret::derive(PASSWORD.as_bytes(), &SALT, scram::DEFAULT_ITERATIONS).unwrap(),
    })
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

fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&u32::try_from(body.len() + 4).unwrap().to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn startup_packet() -> Vec<u8> {
    let mut body = PROTOCOL_3_2.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0ada\0database\0ada\0\0");
    let mut pkt = u32::try_from(body.len() + 4)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    pkt.extend_from_slice(&body);
    pkt
}

fn parse_msg(name: &str, sql: &str, param_oids: &[u32]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    body.extend_from_slice(&u16::try_from(param_oids.len()).unwrap().to_be_bytes());
    for oid in param_oids {
        body.extend_from_slice(&oid.to_be_bytes());
    }
    frame(b'P', &body)
}

fn bind_msg(portal: &str, statement: &str, params: &[Option<&[u8]>]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(portal.as_bytes());
    body.push(0);
    body.extend_from_slice(statement.as_bytes());
    body.push(0);
    // 0 parameter format codes (all text)
    body.extend_from_slice(&0i16.to_be_bytes());
    body.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
    for p in params {
        match p {
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                body.extend_from_slice(&i32::try_from(bytes.len()).unwrap().to_be_bytes());
                body.extend_from_slice(bytes);
            }
        }
    }
    // 0 result format codes (all text)
    body.extend_from_slice(&0i16.to_be_bytes());
    frame(b'B', &body)
}

fn describe_msg(kind: u8, name: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(2 + name.len());
    body.push(kind);
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    frame(b'D', &body)
}

fn execute_msg(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut body = Vec::with_capacity(5 + portal.len());
    body.extend_from_slice(portal.as_bytes());
    body.push(0);
    body.extend_from_slice(&max_rows.to_be_bytes());
    frame(b'E', &body)
}

fn close_msg(kind: u8, name: &str) -> Vec<u8> {
    let mut body = Vec::with_capacity(2 + name.len());
    body.push(kind);
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    frame(b'C', &body)
}

fn sync_msg() -> Vec<u8> {
    frame(b'S', &[])
}

fn flush_msg() -> Vec<u8> {
    frame(b'H', &[])
}

fn query_msg(sql: &str) -> Vec<u8> {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    frame(b'Q', &body)
}

fn parse_frames(mut buf: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    while !buf.is_empty() {
        let tag = buf[0];
        let len = usize::try_from(u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]])).unwrap();
        let body = buf[5..1 + len].to_vec();
        out.push((tag, body));
        buf = &buf[1 + len..];
    }
    out
}

fn data_rows(wire_bytes: &[u8]) -> Vec<Vec<Option<String>>> {
    let mut rows = Vec::new();
    for (tag, body) in parse_frames(wire_bytes) {
        if tag != b'D' {
            continue;
        }
        let cols = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let mut at = 2;
        let mut row = Vec::with_capacity(cols);
        for _ in 0..cols {
            let len = i32::from_be_bytes([body[at], body[at + 1], body[at + 2], body[at + 3]]);
            at += 4;
            if len < 0 {
                row.push(None);
            } else {
                let n = usize::try_from(len).unwrap();
                row.push(Some(String::from_utf8(body[at..at + n].to_vec()).unwrap()));
                at += n;
            }
        }
        rows.push(row);
    }
    rows
}

fn error_codes(wire_bytes: &[u8]) -> Vec<String> {
    let mut codes = Vec::new();
    for (tag, body) in parse_frames(wire_bytes) {
        if tag != b'E' {
            continue;
        }
        let mut at = 0;
        while at < body.len() && body[at] != 0 {
            let field = body[at];
            at += 1;
            let end = body[at..].iter().position(|&b| b == 0).unwrap() + at;
            if field == b'C' {
                codes.push(String::from_utf8(body[at..end].to_vec()).unwrap());
            }
            at = end + 1;
        }
    }
    codes
}

fn drive_all(session: &mut Session, input: &[u8]) -> (Vec<u8>, Next) {
    let mut out = Vec::new();
    let mut at = 0;
    let mut last = Next::Continue;
    while at < input.len() {
        let step = session.step(&input[at..], roles(), &mut out).unwrap();
        assert!(step.consumed > 0, "expected progress on complete frame");
        at += step.consumed;
        last = step.next;
        if matches!(last, Next::Close) {
            break;
        }
    }
    (out, last)
}

fn authenticate_checking_gate(session: &mut Session) {
    assert!(!session.is_ready());
    assert!(!session.can_migrate(), "Opening must not be migratable");

    // 1. StartupMessage -> SaslInitial
    let startup = startup_packet();
    let mut out = Vec::new();
    let step = session.step(&startup, roles(), &mut out).unwrap();
    assert_eq!(step.consumed, startup.len());
    assert!(!session.is_ready());
    assert!(!session.can_migrate(), "SaslInitial must not be migratable");

    // 2. SASLInitialResponse -> SaslFinal
    let client_first_bare = "n=,r=rOprNGfwEbeRWgbNEkqO";
    let client_first = format!("n,,{client_first_bare}");
    let mut initial = scram::MECHANISM.as_bytes().to_vec();
    initial.push(0);
    initial.extend_from_slice(&i32::try_from(client_first.len()).unwrap().to_be_bytes());
    initial.extend_from_slice(client_first.as_bytes());
    let sasl_init = frame(b'p', &initial);
    out.clear();
    let step = session.step(&sasl_init, roles(), &mut out).unwrap();
    assert_eq!(step.consumed, sasl_init.len());
    assert!(!session.is_ready());
    assert!(!session.can_migrate(), "SaslFinal must not be migratable");

    let frames = parse_frames(&out);
    assert_eq!(frames[0].0, b'R');
    let server_first = String::from_utf8(frames[0].1[4..].to_vec()).unwrap();
    let attr = |prefix: &str| {
        server_first
            .split(',')
            .find_map(|part| part.strip_prefix(prefix))
            .unwrap()
            .to_owned()
    };
    let salted = salted_password(
        &scram::base64_decode(attr("s=").as_bytes()).unwrap(),
        attr("i=").parse().unwrap(),
    );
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
    let sasl_final = frame(
        b'p',
        format!("{without_proof},p={}", scram::base64_encode(&proof)).as_bytes(),
    );
    out.clear();
    let step = session.step(&sasl_final, roles(), &mut out).unwrap();
    assert_eq!(step.consumed, sasl_final.len());
    assert!(
        parse_frames(&out).iter().any(|(tag, _)| *tag == b'Z'),
        "SCRAM auth must complete with ReadyForQuery"
    );
    assert!(session.is_ready());
    assert!(
        session.can_migrate(),
        "Ready idle session must be migratable"
    );
}

fn new_session(open: amphora::postgres::session::Open) -> Session {
    Session::new(
        Config {
            tls: None,
            time_zone: "UTC".to_owned(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 101,
            cancel_key: [9; 32],
            scram_nonce: [11; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(open)
}

#[derive(Clone)]
struct SpyHandle(Arc<Mutex<Executor>>);

struct SpyStatements(SpyHandle);

impl Statements for SpyStatements {
    fn status(&self) -> TxStatus {
        self.0.0.lock().unwrap().status()
    }
    fn simple_query(&mut self, sql: &str, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.0.0.lock().unwrap().simple_query(sql, out)
    }
    fn poll_wait(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        self.0.0.lock().unwrap().poll_wait(cx)
    }
    fn wait_limits(&self) -> WaitLimits {
        self.0.0.lock().unwrap().wait_limits()
    }
    fn check_deadlock(&mut self) -> bool {
        self.0.0.lock().unwrap().check_deadlock()
    }
    fn lock_timed_out(&mut self) {
        self.0.0.lock().unwrap().lock_timed_out();
    }
    fn resume(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.0.0.lock().unwrap().resume(out)
    }
    fn poll_commit(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        self.0.0.lock().unwrap().poll_commit(cx)
    }
    fn finish_commit(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.0.0.lock().unwrap().finish_commit(out)
    }
    fn extended(&mut self, msg: Message<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.0.0.lock().unwrap().extended(msg, out)
    }
    fn bind_execute(
        &mut self,
        unit: Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Option<Flow>, PgError> {
        self.0.0.lock().unwrap().bind_execute(unit, out)
    }
    fn copy(&mut self, msg: PgCopy<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.0.0.lock().unwrap().copy(msg, out)
    }
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.0.0.lock().unwrap().flush(out)
    }
    fn sync(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.0.0.lock().unwrap().sync(out)
    }
    fn refuse(&mut self, error: &PgError, out: &mut Vec<u8>) -> Result<(), PgError> {
        self.0.0.lock().unwrap().refuse(error, out)
    }
    fn mark(&self) -> DurableFence {
        self.0.0.lock().unwrap().mark()
    }
    fn fence(&self, mark: DurableFence) -> Option<DurableFence> {
        self.0.0.lock().unwrap().fence(mark)
    }
    fn durable(&self) -> DurableFence {
        self.0.0.lock().unwrap().durable()
    }
    fn poll_durable(
        &mut self,
        fence: DurableFence,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), PgError>> {
        self.0.0.lock().unwrap().poll_durable(fence, cx)
    }
    fn park(&mut self) {
        self.0.0.lock().unwrap().park();
    }
    fn can_migrate(&self) -> bool {
        self.0.0.lock().unwrap().can_migrate()
    }
}

#[test]
fn session_and_executor_are_compile_time_send() {
    fn assert_send<T: Send>() {}
    assert_send::<Session>();
    assert_send::<Executor>();
}

#[test]
fn can_migrate_gates_and_cross_thread_handoff_preserve_prepared_statements_and_budget() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("migrate.db");
    let budget = make_budget(64 * 1024 * 1024);
    let db = Arc::new(
        Database::open(
            db_path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap(),
    );

    let (tx, rx) = mpsc::channel::<(Session, thread::ThreadId)>();
    let db_a = Arc::clone(&db);
    let budget_a = Arc::clone(&budget);
    let budget_a_check = Arc::clone(&budget);

    let thread_a = thread::spawn(move || {
        let mut session = new_session(Box::new(move |startup| {
            let exec = db_a
                .session(
                    SessionRole {
                        name: &startup.user,
                        superuser: true,
                    },
                    "UTC",
                    101,
                )?
                .charged_to(Arc::clone(&budget_a));
            Ok(Box::new(exec))
        }));

        // 1. Opening / SaslInitial / SaslFinal => false; Ready+Idle => true.
        authenticate_checking_gate(&mut session);

        // 2. Seed schema & rows via SimpleQuery => idle again => true.
        let (out, _) = drive_all(
            &mut session,
            &query_msg(
                "CREATE TABLE items (id int4 NOT NULL, label text, qty int4); \
                 ALTER TABLE items ADD PRIMARY KEY (id); \
                 INSERT INTO items VALUES (1, 'alpha', 10), (2, 'beta', 20);",
            ),
        );
        assert!(
            error_codes(&out).is_empty(),
            "setup errors: {:?}",
            error_codes(&out)
        );
        assert!(session.can_migrate());

        // 3. Explicit transaction (TxStatus::InTransaction) => false until COMMIT.
        drive_all(&mut session, &query_msg("BEGIN"));
        assert!(!session.can_migrate(), "InTransaction must block migration");
        drive_all(
            &mut session,
            &query_msg("UPDATE items SET qty = 11 WHERE id = 1"),
        );
        assert!(!session.can_migrate());
        drive_all(&mut session, &query_msg("COMMIT"));
        assert!(
            session.can_migrate(),
            "after COMMIT session must be migratable"
        );

        // 4. Failed transaction (TxStatus::Failed) => false until ROLLBACK.
        drive_all(&mut session, &query_msg("BEGIN"));
        let (out, _) = drive_all(
            &mut session,
            &query_msg("INSERT INTO items VALUES (1, 'dup', 0)"),
        );
        assert_eq!(error_codes(&out), vec!["23505"]);
        assert!(!session.can_migrate(), "Failed tx must block migration");
        drive_all(&mut session, &query_msg("ROLLBACK"));
        assert!(
            session.can_migrate(),
            "after ROLLBACK session must be migratable"
        );

        // 5. COPY IN => false until CopyDone.
        let (out, _) = drive_all(&mut session, &query_msg("COPY items FROM STDIN"));
        assert!(parse_frames(&out).iter().any(|(tag, _)| *tag == b'G'));
        assert!(!session.can_migrate(), "CopyIn must block migration");
        let mut copy_msgs = frame(b'd', b"3\tgamma\t30\n");
        copy_msgs.extend(frame(b'c', &[]));
        let (out, _) = drive_all(&mut session, &copy_msgs);
        assert!(error_codes(&out).is_empty());
        assert!(
            session.can_migrate(),
            "after CopyDone session must be migratable"
        );

        // 6. Open named portal (suspended multi-row fetch) => false until portal closed & tx ends.
        let mut parse_list = parse_msg(
            "list_items",
            "SELECT id, label, qty FROM items ORDER BY id",
            &[],
        );
        parse_list.extend(sync_msg());
        drive_all(&mut session, &parse_list);
        assert!(session.can_migrate());

        let mut open_portal = bind_msg("p1", "list_items", &[]);
        open_portal.extend(execute_msg("p1", 1));
        open_portal.extend(flush_msg());
        let (out, _) = drive_all(&mut session, &open_portal);
        assert!(
            parse_frames(&out).iter().any(|(tag, _)| *tag == b's'),
            "expected PortalSuspended"
        );
        assert!(
            !session.can_migrate(),
            "open named portal must block migration"
        );

        let mut close_portal = close_msg(b'P', "p1");
        close_portal.extend(sync_msg());
        drive_all(&mut session, &close_portal);
        assert!(
            session.can_migrate(),
            "after portal close + Sync session must be migratable"
        );

        // 7. skip_to_sync => false until Sync.
        let bad_bind = bind_msg("", "does_not_exist", &[]);
        let (out, _) = drive_all(&mut session, &bad_bind);
        assert!(!error_codes(&out).is_empty());
        assert!(!session.can_migrate(), "skip_to_sync must block migration");
        drive_all(&mut session, &sync_msg());
        assert!(session.can_migrate(), "Sync must clear skip_to_sync");

        // 8. Buffered FusedBatch INSERT (Bind + Execute without Sync/Flush) => false until Sync.
        let mut prep_ins = parse_msg("add_item", "INSERT INTO items VALUES ($1, $2, $3)", &[]);
        prep_ins.extend(sync_msg());
        drive_all(&mut session, &prep_ins);
        assert!(session.can_migrate());

        let mut fused_one = bind_msg("", "add_item", &[Some(b"4"), Some(b"delta"), Some(b"40")]);
        fused_one.extend(execute_msg("", 0));
        drive_all(&mut session, &fused_one);
        assert!(
            !session.can_migrate(),
            "buffered FusedBatch must block migration"
        );
        drive_all(&mut session, &sync_msg());
        assert!(
            session.can_migrate(),
            "after Sync flushing FusedBatch session must be migratable"
        );

        // 9. Prepare named SELECT and UPDATE, warm them on Thread A, verify results.
        let mut prep = parse_msg(
            "get_item",
            "SELECT id, label, qty FROM items WHERE id = $1",
            &[],
        );
        prep.extend(parse_msg(
            "bump_item",
            "UPDATE items SET qty = qty + $2 WHERE id = $1",
            &[],
        ));
        prep.extend(sync_msg());
        let (out, _) = drive_all(&mut session, &prep);
        assert!(error_codes(&out).is_empty());

        let mut warm = bind_msg("", "get_item", &[Some(b"1")]);
        warm.extend(describe_msg(b'P', ""));
        warm.extend(execute_msg("", 0));
        warm.extend(bind_msg("", "bump_item", &[Some(b"1"), Some(b"5")]));
        warm.extend(execute_msg("", 0));
        warm.extend(bind_msg("", "get_item", &[Some(b"1")]));
        warm.extend(execute_msg("", 0));
        warm.extend(sync_msg());
        let (out, _) = drive_all(&mut session, &warm);
        assert!(error_codes(&out).is_empty());
        assert_eq!(
            data_rows(&out),
            vec![
                vec![Some("1".into()), Some("alpha".into()), Some("11".into())],
                vec![Some("1".into()), Some("alpha".into()), Some("16".into())],
            ]
        );
        assert!(session.can_migrate());
        assert!(
            budget_a_check.held(Use::Sessions) > 0,
            "prepared statements must hold live session budget bytes before migration"
        );

        // 10. Physically move the live Session over an mpsc channel to Thread B!
        tx.send((session, thread::current().id())).unwrap();
    });

    let thread_b = thread::spawn(move || {
        let (mut session, tid_a) = rx.recv().unwrap();
        assert_ne!(
            thread::current().id(),
            tid_a,
            "Session must actually execute on a distinct OS thread"
        );
        assert!(
            session.can_migrate(),
            "migrated Session must arrive cleanly idle"
        );

        // Execute ALREADY-PREPARED SELECT, INSERT, and UPDATE on Thread B!
        let mut run_b = bind_msg("", "get_item", &[Some(b"1")]);
        run_b.extend(describe_msg(b'P', ""));
        run_b.extend(execute_msg("", 0));
        run_b.extend(bind_msg(
            "",
            "add_item",
            &[Some(b"5"), Some(b"epsilon"), Some(b"50")],
        ));
        run_b.extend(execute_msg("", 0));
        run_b.extend(bind_msg("", "bump_item", &[Some(b"5"), Some(b"7")]));
        run_b.extend(execute_msg("", 0));
        run_b.extend(bind_msg("", "get_item", &[Some(b"5")]));
        run_b.extend(execute_msg("", 0));
        run_b.extend(sync_msg());
        let (out, _) = drive_all(&mut session, &run_b);
        assert!(
            error_codes(&out).is_empty(),
            "Thread B errors: {:?}",
            error_codes(&out)
        );
        assert_eq!(
            data_rows(&out),
            vec![
                vec![Some("1".into()), Some("alpha".into()), Some("16".into())],
                vec![Some("5".into()), Some("epsilon".into()), Some("57".into())],
            ]
        );
        assert!(session.can_migrate());

        // Run an explicit transaction on Thread B using pre-prepared statements.
        drive_all(&mut session, &query_msg("BEGIN"));
        assert!(!session.can_migrate());
        let mut in_tx = bind_msg("", "bump_item", &[Some(b"2"), Some(b"100")]);
        in_tx.extend(execute_msg("", 0));
        in_tx.extend(bind_msg("", "get_item", &[Some(b"2")]));
        in_tx.extend(execute_msg("", 0));
        in_tx.extend(sync_msg());
        let (out, _) = drive_all(&mut session, &in_tx);
        assert!(error_codes(&out).is_empty());
        assert_eq!(
            data_rows(&out),
            vec![vec![
                Some("2".into()),
                Some("beta".into()),
                Some("120".into())
            ]]
        );
        assert!(!session.can_migrate(), "still inside explicit transaction");
        drive_all(&mut session, &query_msg("COMMIT"));
        assert!(session.can_migrate());

        // Close statements, terminate, and drop Session on Thread B.
        let mut close_all = close_msg(b'S', "get_item");
        close_all.extend(close_msg(b'S', "add_item"));
        close_all.extend(close_msg(b'S', "bump_item"));
        close_all.extend(close_msg(b'S', "list_items"));
        close_all.extend(sync_msg());
        drive_all(&mut session, &close_all);
        let (_, next) = drive_all(&mut session, &frame(b'X', &[]));
        assert_eq!(next, Next::Close);
        assert!(
            !session.can_migrate(),
            "Closed session must not be migratable"
        );
        drop(session);
    });

    thread_a.join().unwrap();
    thread_b.join().unwrap();

    assert_eq!(
        budget.held(Use::Sessions),
        0,
        "all leased session bytes must return to 0 after cross-thread handoff and drop"
    );
}

#[test]
fn cross_thread_handoff_reuses_cached_templates_with_zero_reanalysis_or_relowering() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("plan_reuse.db");
    let budget = make_budget(64 * 1024 * 1024);
    let db = Arc::new(
        Database::open(
            db_path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap(),
    );

    let exec = db
        .session(
            SessionRole {
                name: "ada",
                superuser: true,
            },
            "UTC",
            202,
        )
        .unwrap()
        .charged_to(Arc::clone(&budget));
    let spy = SpyHandle(Arc::new(Mutex::new(exec)));
    let spy_open = spy.clone();

    let (tx, rx) = mpsc::channel::<Session>();
    let spy_a = spy.clone();
    let thread_a = thread::spawn(move || {
        let mut session = new_session(Box::new(move |_| Ok(Box::new(SpyStatements(spy_open)))));
        authenticate_checking_gate(&mut session);
        let (out, _) = drive_all(
            &mut session,
            &query_msg(
                "CREATE TABLE kv (k int4 NOT NULL, v int4); \
                 ALTER TABLE kv ADD PRIMARY KEY (k); \
                 INSERT INTO kv VALUES (1, 100), (2, 200);",
            ),
        );
        assert!(
            error_codes(&out).is_empty(),
            "kv setup errors: {:?}",
            error_codes(&out)
        );
        let mut prep = parse_msg("sel", "SELECT k, v FROM kv WHERE k = $1", &[]);
        prep.extend(parse_msg(
            "upd",
            "UPDATE kv SET v = v + $2 WHERE k = $1",
            &[],
        ));
        prep.extend(sync_msg());
        drive_all(&mut session, &prep);

        // Warm both statements on Thread A.
        let mut warm = bind_msg("", "sel", &[Some(b"1")]);
        warm.extend(describe_msg(b'P', ""));
        warm.extend(execute_msg("", 0));
        warm.extend(bind_msg("", "upd", &[Some(b"1"), Some(b"5")]));
        warm.extend(execute_msg("", 0));
        warm.extend(sync_msg());
        let (out, _) = drive_all(&mut session, &warm);
        assert_eq!(
            data_rows(&out),
            vec![vec![Some("1".into()), Some("100".into())]]
        );
        assert!(session.can_migrate());

        let before = {
            let ex = spy_a.0.lock().unwrap();
            (
                ex.analyses(),
                ex.lowerings(),
                ex.compiles(),
                ex.row_desc_encodes(),
            )
        };
        tx.send(session).unwrap();
        before
    });

    let spy_b = spy.clone();
    let thread_b = thread::spawn(move || {
        let mut session = rx.recv().unwrap();
        assert!(session.can_migrate());

        let mut work = bind_msg("", "upd", &[Some(b"1"), Some(b"10")]);
        work.extend(execute_msg("", 0));
        work.extend(bind_msg("", "sel", &[Some(b"1")]));
        work.extend(describe_msg(b'P', ""));
        work.extend(execute_msg("", 0));
        work.extend(bind_msg("", "sel", &[Some(b"2")]));
        work.extend(execute_msg("", 0));
        work.extend(sync_msg());
        let (out, _) = drive_all(&mut session, &work);
        assert!(error_codes(&out).is_empty());
        assert_eq!(
            data_rows(&out),
            vec![
                vec![Some("1".into()), Some("115".into())],
                vec![Some("2".into()), Some("200".into())],
            ]
        );
        let after = {
            let ex = spy_b.0.lock().unwrap();
            (
                ex.analyses(),
                ex.lowerings(),
                ex.compiles(),
                ex.row_desc_encodes(),
            )
        };
        drop(session);
        after
    });

    let before = thread_a.join().unwrap();
    let after = thread_b.join().unwrap();
    assert_eq!(
        after, before,
        "executing already-prepared SELECT/UPDATE after cross-thread migration must do 0 re-analyses, 0 lowerings, 0 compiles, and 0 RowDescription re-encodes"
    );
    drop(spy);
    assert_eq!(budget.held(Use::Sessions), 0);
}

#[test]
fn unsettled_durable_fence_blocks_migration_until_settled_and_oom_migrates_cleanly() {
    // Part 1: Unsettled durable fence on a deferred-sync Versioned connection.
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("deferred.db");
    let budget = make_budget(64 * 1024 * 1024);
    let engine = EngineDb::open(
        Arc::new(PlatformIO::new().unwrap()),
        db_path.to_str().unwrap(),
        OpenOptions::new(Arc::new(PostgresDialect::new()))
            .with_versioned_storage()
            .with_memory(amphora_engine::storage::versioned::memory::machine()),
    )
    .unwrap();
    let conn = engine
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();
    conn.set_versioned_deferred_sync(true);
    let storage = conn.versioned_storage().expect("versioned storage");

    let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
    let exec = Executor::new(Arc::clone(&conn), "ada", zone, Box::new(system_clock))
        .charged_to(Arc::clone(&budget));
    let mut session = new_session(Box::new(move |_| Ok(Box::new(exec))));
    authenticate_checking_gate(&mut session);

    let (out, _) = drive_all(
        &mut session,
        &query_msg("CREATE TABLE t (id int4 NOT NULL, v int4); ALTER TABLE t ADD PRIMARY KEY (id)"),
    );
    assert!(
        error_codes(&out).is_empty(),
        "t setup errors: {:?}",
        error_codes(&out)
    );
    struct ThreadWaker(thread::Thread);
    impl std::task::Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }

    let wait_durable =
        |session: &mut Session, storage: &amphora_engine::storage::versioned::switch::Storage| {
            let waker = std::task::Waker::from(Arc::new(ThreadWaker(thread::current())));
            let mut cx = std::task::Context::from_waker(&waker);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while let Some(fence) = session.fence(DurableFence::ZERO) {
                storage.kick_durable_flusher();
                match session.poll_durable(fence, &mut cx) {
                    std::task::Poll::Ready(res) => {
                        res.unwrap();
                        break;
                    }
                    std::task::Poll::Pending => {
                        let rem = deadline.saturating_duration_since(std::time::Instant::now());
                        assert!(!rem.is_zero(), "durable fence failed to settle within 5s");
                        thread::park_timeout(rem);
                    }
                }
            }
        };
    wait_durable(&mut session, &storage);
    assert!(session.can_migrate());

    let mark = session.mark();
    let (out, _) = drive_all(&mut session, &query_msg("INSERT INTO t VALUES (1, 42)"));
    assert!(error_codes(&out).is_empty());
    if let Some(fence) = session.fence(mark)
        && session.durable() < fence
    {
        assert!(
            !session.can_migrate(),
            "unsettled durable fence must block migration until durable() catches up"
        );
    }
    wait_durable(&mut session, &storage);
    assert!(
        session.can_migrate(),
        "once durable fence settles, session must become migratable"
    );

    // Move session to another thread and read the committed row.
    let (tx, rx) = mpsc::channel();
    tx.send(session).unwrap();
    let rows = thread::spawn(move || {
        let mut session: Session = rx.recv().unwrap();
        assert!(session.can_migrate());
        let (out, _) = drive_all(&mut session, &query_msg("SELECT id, v FROM t"));
        drop(session);
        data_rows(&out)
    })
    .join()
    .unwrap();
    assert_eq!(rows, vec![vec![Some("1".into()), Some("42".into())]]);
    drop(storage);
    drop(conn);
    assert_eq!(budget.held(Use::Sessions), 0);

    // Part 2: Tight session budget OOM (53200) on Thread A followed by cross-thread migration.
    let tight_dir = tempfile::tempdir().unwrap();
    let tight_path = tight_dir.path().join("tight.db");
    let tight_budget = make_budget(512 * 1024);
    let tight_db = Arc::new(
        Database::open(
            tight_path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap(),
    );
    let tight_db_a = Arc::clone(&tight_db);
    let tight_budget_a = Arc::clone(&tight_budget);
    let mut session = new_session(Box::new(move |startup| {
        let exec = tight_db_a
            .session(
                SessionRole {
                    name: &startup.user,
                    superuser: true,
                },
                "UTC",
                303,
            )?
            .charged_to(Arc::clone(&tight_budget_a));
        Ok(Box::new(exec))
    }));
    authenticate_checking_gate(&mut session);

    // Hold almost the entire session budget in another category so Parse hits 53200 cleanly.
    let pin = tight_budget.take(Use::Caches, 500 * 1024).unwrap();
    let big_sql = format!("SELECT '{}'", "x".repeat(32 * 1024));
    let mut parse_oom = parse_msg("too_big", &big_sql, &[]);
    parse_oom.extend(sync_msg());
    let (out, _) = drive_all(&mut session, &parse_oom);
    assert_eq!(error_codes(&out), vec!["53200"]);
    assert!(session.can_migrate());
    drop(pin);

    let (tx, rx) = mpsc::channel();
    tx.send(session).unwrap();
    thread::spawn(move || {
        let mut session: Session = rx.recv().unwrap();
        assert!(session.can_migrate());
        let (out, _) = drive_all(&mut session, &query_msg("SELECT 7"));
        assert_eq!(data_rows(&out), vec![vec![Some("7".into())]]);
        drop(session);
    })
    .join()
    .unwrap();
    assert_eq!(
        tight_budget.held(Use::Sessions),
        0,
        "tight-budget OOM + cross-thread handoff must leak 0 session bytes"
    );
}
