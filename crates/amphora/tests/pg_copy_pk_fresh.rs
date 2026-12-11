//! Red-first behavioral, ACID, isolation, error-attribution, and work-bound tests for wiring
//! `FreshTreeBuilder` into PostgreSQL `COPY FROM STDIN` and `ALTER TABLE ... ADD PRIMARY KEY` /
//! `CREATE [UNIQUE] INDEX` (`PG-BIG-1-FRESH-COPY-PK`, `AC-NS.2.1`, `AC-MB.1.2`, `T-PG.11.1`).

#![cfg_attr(
    test,
    allow(
        unsafe_code,
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use amphora::memory::{Budget, Reading, Readings, Use};
use amphora::postgres::execute::{Database, Executor, SessionRole, system_clock};
use amphora::postgres::scram::{self, ScramSecret};
use amphora::postgres::session::{Config, Next, Role, Roles, Seed, Session};
use amphora::postgres::wire;
use amphora_engine::{
    ConnectOpts, Connection, DatabaseOpts, OpenOptions, PlatformIO, PostgresDialect,
};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

const PASSWORD: &str = "pencil";
const SALT: [u8; 16] = *b"0123456789abcdef";

fn db_slot() -> MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

struct CountingReadings {
    limit: u64,
    reads: Arc<AtomicU64>,
}

impl Readings for CountingReadings {
    fn read(&self) -> Reading {
        self.reads.fetch_add(1, Ordering::Relaxed);
        Reading {
            limit: Some(self.limit),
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

fn hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn salted_password() -> [u8; 32] {
    let mut block = SALT.to_vec();
    block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac(PASSWORD.as_bytes(), &block);
    let mut out = u;
    for _ in 1..scram::DEFAULT_ITERATIONS {
        u = hmac(PASSWORD.as_bytes(), &u);
        for (o, x) in out.iter_mut().zip(u) {
            *o ^= x;
        }
    }
    out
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

fn copy_data_msg(data: &[u8]) -> Vec<u8> {
    frontend(b'd', data)
}

fn copy_done_msg() -> Vec<u8> {
    frontend(b'c', b"")
}

fn copy_fail_msg(reason: &str) -> Vec<u8> {
    let mut body = reason.as_bytes().to_vec();
    body.push(0);
    frontend(b'f', &body)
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

fn messages(mut bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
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

fn command_tags(msgs: &[(u8, Vec<u8>)]) -> Vec<String> {
    msgs.iter()
        .filter(|(t, _)| *t == b'C')
        .map(|(_, b)| String::from_utf8(b.strip_suffix(b"\0").unwrap().to_vec()).unwrap())
        .collect()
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

fn drive(session: &mut Session, input: &[u8]) -> Vec<(u8, Vec<u8>)> {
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
                    return messages(&out);
                }
                let want = total - held.len();
                let end = (fed + want).min(input.len());
                held.extend_from_slice(&input[fed..end]);
                fed = end;
            }
            other => panic!("unexpected Next: {other:?}"),
        }
    }
}

fn scram_login(session: &mut Session) {
    let msgs = drive(session, &startup_packet());
    assert!(msgs.iter().any(|(t, _)| *t == b'R'));

    let client_nonce = "rOprNGfwEbeRWgbNEkqO";
    let bare = format!("n=ada,r={client_nonce}");
    let first = format!("n,,{bare}");
    let mut body = b"SCRAM-SHA-256\0".to_vec();
    body.extend_from_slice(&i32::try_from(first.len()).unwrap().to_be_bytes());
    body.extend_from_slice(first.as_bytes());
    let msgs = drive(session, &frontend(b'p', &body));
    let server_first = msgs
        .iter()
        .find(|(t, _)| *t == b'R')
        .map(|(_, b)| String::from_utf8(b[4..].to_vec()).unwrap())
        .unwrap();

    let mut server_nonce = "";
    for part in server_first.split(',') {
        if let Some(r) = part.strip_prefix("r=") {
            server_nonce = r;
        }
    }
    let without_proof = format!("c=biws,r={server_nonce}");
    let auth_msg = format!("{bare},{server_first},{without_proof}");
    let salted = salted_password();
    let client_key = hmac(&salted, b"Client Key");
    let stored_key: [u8; 32] = Sha256::digest(client_key).into();
    let client_sig = hmac(&stored_key, auth_msg.as_bytes());
    let mut proof = [0u8; 32];
    for i in 0..32 {
        proof[i] = client_key[i] ^ client_sig[i];
    }
    let client_final = format!("{without_proof},p={}", scram::base64_encode(&proof));
    let msgs = drive(session, &frontend(b'p', client_final.as_bytes()));
    assert_eq!(msgs.last().map(|(t, _)| *t), Some(b'Z'));
}

fn open_session_with_conn(
    path: &std::path::Path,
    budget: Option<Arc<Budget>>,
) -> (Arc<Connection>, Session) {
    let eng_db = amphora_engine::Database::open(
        Arc::new(PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(PostgresDialect::new()))
            .db_opts(DatabaseOpts::new().with_generated_columns(true)),
    )
    .unwrap();
    let conn = eng_db
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();
    let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
    let mut exec = Executor::new(Arc::clone(&conn), "ada", zone, Box::new(system_clock));
    if let Some(budget) = budget {
        exec = exec.charged_to(budget);
    }
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 42,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(exec))));
    scram_login(&mut session);
    (conn, session)
}

fn reopen_session(path: &std::path::Path) -> Session {
    let reopened = Database::open(
        path.to_str().unwrap(),
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    let exec = reopened
        .session(
            SessionRole {
                name: "ada",
                superuser: true,
            },
            "UTC",
            99,
        )
        .unwrap();
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [9; 32],
        },
        Seed {
            process_id: 99,
            cancel_key: [4; 32],
            scram_nonce: [6; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(exec))));
    scram_login(&mut session);
    session
}

fn one_row_per_msg(sql: &str, lines: impl IntoIterator<Item = String>) -> Vec<u8> {
    let mut wire = query_msg(sql);
    for line in lines {
        wire.extend(copy_data_msg(line.as_bytes()));
    }
    wire.extend(copy_done_msg());
    wire
}

/// `AC-MB.1.2`, `AC-NS.2.1`, `PG-BIG-1`: 2,000 one-row `CopyData` messages into a fresh table
/// must NOT re-read `Memory::Budget` syscalls on every row (O(log N) readings instead of O(N)),
/// must release 100% of `Use::Sessions` budget on completion, and must persist exact rows across
/// restart.
#[test]
fn copy_fresh_one_row_per_message_avoids_per_row_budget_syscalls_and_persists() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("copy_fresh_syscalls.db");
    let reads = Arc::new(AtomicU64::new(0));
    let budget = Budget::new(Box::new(CountingReadings {
        limit: 64 * 1024 * 1024,
        reads: Arc::clone(&reads),
    }));

    const ROWS: i64 = 2_000;
    {
        let (conn, mut session) = open_session_with_conn(&path, Some(Arc::clone(&budget)));
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg(
                    "CREATE TABLE pgbench_accounts (aid int NOT NULL, bid int, abalance int, filler char(84))"
                ),
            )),
            vec!["CREATE TABLE"]
        );
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("TRUNCATE TABLE pgbench_accounts"),
            )),
            vec!["TRUNCATE TABLE"]
        );

        let reads_before = reads.load(Ordering::Relaxed);
        let fast_before = conn.bulk_insert_fast_path_runs();
        let fresh_before = conn.total_fresh_tree_publishes();
        let filler = " ".repeat(84);
        let wire = one_row_per_msg(
            "COPY pgbench_accounts FROM STDIN WITH (FREEZE ON)",
            (1..=ROWS).map(|aid| format!("{aid}\t{}\t0\t{filler}\n", (aid - 1) / 200 + 1)),
        );
        let msgs = drive(&mut session, &wire);
        assert_eq!(command_tags(&msgs), vec![format!("COPY {ROWS}")]);
        let reads_during = reads.load(Ordering::Relaxed) - reads_before;
        assert!(
            reads_during <= 64,
            "2,000 one-row CopyData messages must make O(log N) budget readings, got {reads_during}"
        );
        assert!(
            conn.bulk_insert_fast_path_runs() > fast_before,
            "COPY FREEZE into fresh table must execute bulk fast path"
        );
        assert_eq!(budget.held(Use::Sessions), 0);

        // Same-transaction read-your-own-writes before COMMIT must see all 2,000 rows!
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT COUNT(*), MIN(aid), MAX(aid), SUM(aid) FROM pgbench_accounts"),
            )),
            vec![vec![
                Some(ROWS.to_string()),
                Some("1".into()),
                Some(ROWS.to_string()),
                Some((ROWS * (ROWS + 1) / 2).to_string()),
            ]]
        );
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("COMMIT"))),
            vec!["COMMIT"]
        );
        assert!(
            conn.total_fresh_tree_publishes() > fresh_before,
            "COPY FREEZE into fresh table must publish via FreshTreeBuilder"
        );

        let pk_fresh_before = conn.total_fresh_tree_publishes();
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("ALTER TABLE pgbench_accounts ADD PRIMARY KEY (aid)"),
            )),
            vec!["ALTER TABLE"]
        );
        assert!(
            conn.total_fresh_tree_publishes() > pk_fresh_before,
            "ADD PRIMARY KEY on presorted table must publish via FreshTreeBuilder"
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT aid, bid, abalance FROM pgbench_accounts WHERE aid = 1337"),
            )),
            vec![vec![
                Some("1337".into()),
                Some("7".into()),
                Some("0".into())
            ]]
        );
    }

    // Reopen from disk and verify full durability of both table and primary-key index.
    let mut session = reopen_session(&path);
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT COUNT(*), MIN(aid), MAX(aid), SUM(aid) FROM pgbench_accounts"),
        )),
        vec![vec![
            Some(ROWS.to_string()),
            Some("1".into()),
            Some(ROWS.to_string()),
            Some((ROWS * (ROWS + 1) / 2).to_string()),
        ]]
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT aid, bid, abalance FROM pgbench_accounts WHERE aid = 1337"),
        )),
        vec![vec![
            Some("1337".into()),
            Some("7".into()),
            Some("0".into())
        ]]
    );
}

/// `AC-NS.2.1`, `PG-BIG-1`: `ADD PRIMARY KEY` and `CREATE UNIQUE INDEX` build cleanly via
/// `FreshTreeBuilder` on both presorted and unsorted inputs, raise exact PG 19 `23505` on
/// duplicate keys leaving the table clean & readable, preserve `NULL != NULL` in `CREATE UNIQUE
/// INDEX`, and refuse `NULL` in `PRIMARY KEY`.
#[test]
fn add_primary_key_and_unique_index_semantics_duplicates_nulls_and_reopen() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pk_fresh_semantics.db");

    {
        let (conn, mut session) = open_session_with_conn(&path, None);

        // 1. Presorted table with duplicate key -> ADD PRIMARY KEY must raise exact 23505 and
        //    leave table intact without the broken PK.
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE TABLE dup_presorted (id int NOT NULL, v text)"),
            )),
            vec!["CREATE TABLE"]
        );
        let wire = one_row_per_msg(
            "COPY dup_presorted FROM STDIN",
            ["1\ta\n", "2\tb\n", "2\tc\n", "3\td\n"]
                .into_iter()
                .map(str::to_owned),
        );
        assert_eq!(command_tags(&drive(&mut session, &wire)), vec!["COPY 4"]);

        let err_msgs = drive(
            &mut session,
            &query_msg("ALTER TABLE dup_presorted ADD PRIMARY KEY (id)"),
        );
        let err = err_msgs
            .iter()
            .find(|(t, _)| *t == b'E')
            .expect("duplicate PK must error");
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23505"));
        // Table remains clean and readable with all 4 rows.
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT COUNT(*) FROM dup_presorted"),
            )),
            vec![vec![Some("4".into())]]
        );

        // 2. Unsorted (reverse + scrambled) table with duplicate -> exact 23505 via Sorter->FreshTree.
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE TABLE dup_unsorted (id int NOT NULL, v text)"),
            )),
            vec!["CREATE TABLE"]
        );
        let wire = one_row_per_msg(
            "COPY dup_unsorted FROM STDIN",
            ["50\ta\n", "10\tb\n", "30\tc\n", "10\td\n", "20\te\n"]
                .into_iter()
                .map(str::to_owned),
        );
        assert_eq!(command_tags(&drive(&mut session, &wire)), vec!["COPY 5"]);
        let err_msgs = drive(
            &mut session,
            &query_msg("ALTER TABLE dup_unsorted ADD PRIMARY KEY (id)"),
        );
        let err = err_msgs
            .iter()
            .find(|(t, _)| *t == b'E')
            .expect("unsorted duplicate PK must error");
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23505"));

        // 3. Unsorted unique table (500 rows scrambled) -> ADD PRIMARY KEY succeeds and point lookups match.
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE TABLE scrambled_pk (id int NOT NULL, v text)"),
            )),
            vec!["CREATE TABLE"]
        );
        let wire = one_row_per_msg(
            "COPY scrambled_pk FROM STDIN",
            (0..500i64).map(|i| {
                let id = ((i * 73) % 500) + 1;
                format!("{id}\trow_{id}\n")
            }),
        );
        let scrambled_copy_before = conn.total_fresh_tree_publishes();
        assert_eq!(command_tags(&drive(&mut session, &wire)), vec!["COPY 500"]);
        assert!(
            conn.total_fresh_tree_publishes() > scrambled_copy_before,
            "plain COPY into fresh table must publish via FreshTreeBuilder"
        );
        let scrambled_pk_before = conn.total_fresh_tree_publishes();
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("ALTER TABLE scrambled_pk ADD PRIMARY KEY (id)"),
            )),
            vec!["ALTER TABLE"]
        );
        assert!(
            conn.total_fresh_tree_publishes() > scrambled_pk_before,
            "ADD PRIMARY KEY on unsorted table must publish via Sorter -> FreshTreeBuilder"
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT id, v FROM scrambled_pk WHERE id = 257"),
            )),
            vec![vec![Some("257".into()), Some("row_257".into())]]
        );

        // 4. NULL uniqueness semantics: CREATE UNIQUE INDEX allows multiple NULLs (NULL != NULL),
        //    while ADD PRIMARY KEY refuses NULLs with 23502.
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE TABLE nullable_u (k int, v text)"),
            )),
            vec!["CREATE TABLE"]
        );
        let wire = one_row_per_msg(
            "COPY nullable_u FROM STDIN",
            ["\\N\tn1\n", "1\ta\n", "\\N\tn2\n", "2\tb\n", "\\N\tn3\n"]
                .into_iter()
                .map(str::to_owned),
        );
        assert_eq!(command_tags(&drive(&mut session, &wire)), vec!["COPY 5"]);
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE UNIQUE INDEX nullable_u_k_idx ON nullable_u (k)"),
            )),
            vec!["CREATE INDEX"]
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT COUNT(*) FROM nullable_u WHERE k IS NULL"),
            )),
            vec![vec![Some("3".into())]]
        );
        let pk_null_err = drive(
            &mut session,
            &query_msg("ALTER TABLE nullable_u ADD PRIMARY KEY (k)"),
        );
        let err = pk_null_err
            .iter()
            .find(|(t, _)| *t == b'E')
            .expect("PRIMARY KEY on column with NULLs must fail");
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23502"));
    }

    // Reopen from disk and confirm indexes & rows survive cleanly.
    let mut session = reopen_session(&path);
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT id, v FROM scrambled_pk WHERE id = 42"),
        )),
        vec![vec![Some("42".into()), Some("row_42".into())]]
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT COUNT(*) FROM nullable_u WHERE k IS NULL"),
        )),
        vec![vec![Some("3".into())]]
    );
}

/// `AC-NS.2.1`, `PG-BIG-1`: `COPY` mid-stream error attribution (exact PG 19 `CONTEXT` line),
/// `CopyFail` rollback, explicit-transaction `COPY` (including >2 KiB overflow values) +
/// subsequent `SELECT` + `INSERT` + `COMMIT` / `ROLLBACK`, and clean fallback on live non-empty
/// tables / tables with indexes.
#[test]
fn copy_fresh_errors_explicit_txn_mutations_and_fallbacks() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("copy_fresh_edges.db");

    {
        let (conn, mut session) = open_session_with_conn(&path, None);

        // 1. Mid-stream parse error at line 500 behind 499 valid rows: exact PG 19 CONTEXT line
        //    and atomic rollback (0 rows visible).
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE TABLE bad_mid (id int NOT NULL, v text)"),
            )),
            vec!["CREATE TABLE"]
        );
        let wire = one_row_per_msg(
            "COPY bad_mid FROM STDIN",
            (1..=600).map(|i| {
                if i == 500 {
                    "not_an_int\toops\n".to_owned()
                } else {
                    format!("{i}\trow_{i}\n")
                }
            }),
        );
        let msgs = drive(&mut session, &wire);
        let err = msgs
            .iter()
            .find(|(t, _)| *t == b'E')
            .expect("bad int at line 500 must error");
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("22P02"));
        let ctx = error_field(&err.1, b'W').unwrap_or_default();
        assert!(
            ctx.contains("COPY bad_mid, line 500"),
            "expected line 500 in CONTEXT, got: {ctx}"
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT COUNT(*) FROM bad_mid"),
            )),
            vec![vec![Some("0".into())]]
        );

        // 2. Explicit transaction: COPY (including >2 KiB overflow row!) -> SELECT -> INSERT ->
        //    COMMIT preserves COPY + subsequent DML cleanly; explicit BEGIN -> COPY -> ROLLBACK
        //    discards all rows atomically!
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE TABLE explicit_flow (id int NOT NULL, v text)"),
            )),
            vec!["CREATE TABLE"]
        );
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        let big_val = "x".repeat(5_000);
        let wire = one_row_per_msg(
            "COPY explicit_flow FROM STDIN",
            (1..=100).map(|i| {
                if i == 50 {
                    format!("{i}\t{big_val}\n")
                } else {
                    format!("{i}\tcopied_{i}\n")
                }
            }),
        );
        assert_eq!(command_tags(&drive(&mut session, &wire)), vec!["COPY 100"]);
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT COUNT(*), MAX(v) FROM explicit_flow WHERE id = 50"),
            )),
            vec![vec![Some("1".into()), Some(big_val)]]
        );
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("INSERT INTO explicit_flow VALUES (101, 'after_copy')"),
            )),
            vec!["INSERT 0 1"]
        );
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("COMMIT"))),
            vec!["COMMIT"]
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT COUNT(*), MAX(id) FROM explicit_flow"),
            )),
            vec![vec![Some("101".into()), Some("101".into())]]
        );

        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE TABLE rolled_back_copy (id int NOT NULL, v text)"),
            )),
            vec!["CREATE TABLE"]
        );
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        let rb_wire = one_row_per_msg(
            "COPY rolled_back_copy FROM STDIN",
            (1..=50).map(|i| format!("{i}\tdiscard_{i}\n")),
        );
        assert_eq!(
            command_tags(&drive(&mut session, &rb_wire)),
            vec!["COPY 50"]
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT COUNT(*) FROM rolled_back_copy"),
            )),
            vec![vec![Some("50".into())]]
        );
        let rb_before = conn.total_fresh_tree_publishes();
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("ROLLBACK"))),
            vec!["ROLLBACK"]
        );
        assert_eq!(
            conn.total_fresh_tree_publishes(),
            rb_before,
            "rolled-back fresh COPY must not publish any root"
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT COUNT(*) FROM rolled_back_copy"),
            )),
            vec![vec![Some("0".into())]]
        );

        // 3. CopyFail mid-stream rolls back cleanly (0 rows).
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE TABLE fail_abort (id int, v text)"),
            )),
            vec!["CREATE TABLE"]
        );
        let mut fail_wire = query_msg("COPY fail_abort FROM STDIN");
        fail_wire.extend(copy_data_msg(b"1\tone\n"));
        fail_wire.extend(copy_data_msg(b"2\ttwo\n"));
        fail_wire.extend(copy_fail_msg("client cancelled"));
        let msgs = drive(&mut session, &fail_wire);
        let err = msgs
            .iter()
            .find(|(t, _)| *t == b'E')
            .expect("CopyFail must error");
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("57014"));
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT COUNT(*) FROM fail_abort"),
            )),
            vec![vec![Some("0".into())]]
        );

        // 4. Fallback on live non-empty table & table with secondary index.
        let append_wire = one_row_per_msg(
            "COPY explicit_flow FROM STDIN",
            (200..=210).map(|i| format!("{i}\tlive_{i}\n")),
        );
        assert_eq!(
            command_tags(&drive(&mut session, &append_wire)),
            vec!["COPY 11"]
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT COUNT(*) FROM explicit_flow"),
            )),
            vec![vec![Some("112".into())]]
        );

        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE TABLE indexed_t (id int NOT NULL, v text)"),
            )),
            vec!["CREATE TABLE"]
        );
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE INDEX indexed_t_v ON indexed_t (v)"),
            )),
            vec!["CREATE INDEX"]
        );
        let idx_wire = one_row_per_msg(
            "COPY indexed_t FROM STDIN",
            (1..=50).map(|i| format!("{i}\tval_{i}\n")),
        );
        assert_eq!(
            command_tags(&drive(&mut session, &idx_wire)),
            vec!["COPY 50"]
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT id FROM indexed_t WHERE v = 'val_25'"),
            )),
            vec![vec![Some("25".into())]]
        );
    }

    // Reopen from disk and confirm everything persisted cleanly.
    let mut session = reopen_session(&path);
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT COUNT(*), MAX(id) FROM explicit_flow"),
        )),
        vec![vec![Some("112".into()), Some("210".into())]]
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT id FROM indexed_t WHERE v = 'val_25'"),
        )),
        vec![vec![Some("25".into())]]
    );
}

/// What one `COPY <table> FROM STDIN` of `chunks`, a `CopyData` message each, did: its command tag or
/// its error's SQLSTATE, message and CONTEXT, and the rows the table then holds.
#[derive(Debug, PartialEq, Eq)]
struct Copied {
    tag: Option<String>,
    error: Option<(String, String, String)>,
    rows: Vec<Vec<Option<String>>>,
}

fn copy_into(session: &mut Session, columns: &str, chunks: &[&[u8]]) -> Copied {
    drive(session, &query_msg("DROP TABLE IF EXISTS en"));
    assert_eq!(
        command_tags(&drive(
            session,
            &query_msg(&format!("CREATE TABLE en ({columns})"))
        )),
        vec!["CREATE TABLE"]
    );
    let mut wire = query_msg("COPY en FROM STDIN");
    for chunk in chunks {
        wire.extend(copy_data_msg(chunk));
    }
    wire.extend(copy_done_msg());
    let msgs = drive(session, &wire);
    let error = msgs.iter().find(|(t, _)| *t == b'E').map(|(_, body)| {
        let field = |code| error_field(body, code).unwrap_or_default();
        (field(b'C'), field(b'M'), field(b'W'))
    });
    Copied {
        tag: command_tags(&msgs).pop(),
        error,
        rows: data_rows(&drive(session, &query_msg("SELECT * FROM en"))),
    }
}

fn stored(rows: &[&[&str]]) -> Copied {
    Copied {
        tag: Some(format!("COPY {}", rows.len())),
        error: None,
        rows: rows
            .iter()
            .map(|row| row.iter().map(|v| Some((*v).to_owned())).collect())
            .collect(),
    }
}

fn refused(message: &str, context: &str) -> Copied {
    Copied {
        tag: None,
        error: Some(("22P04".into(), message.into(), context.into())),
        rows: Vec::new(),
    }
}

/// A name, a table's columns, the bytes copied into it, and the rows it then holds.
type Stored<'a> = (&'a str, &'a str, &'a [u8], &'a [&'a [&'a str]]);

/// `T-PG.11.1`: copies text-format values that hold a backslash before a line feed into a fresh table,
/// whole and cut after every byte into two messages. PostgreSQL 19's COPY page, "Text Format": a
/// backslash before a newline is that newline as data, and two backslashes are one. Expects the rows
/// PostgreSQL 19 stores, however the bytes are cut.
#[test]
fn copy_text_backslash_before_newline_is_data_however_the_bytes_are_cut() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let (_conn, mut session) = open_session_with_conn(&dir.path().join("copy_escaped.db"), None);
    let cases: [Stored<'_>; 7] = [
        (
            "one backslash",
            "s text",
            b"first\\\nsecond\n",
            &[&["first\nsecond"]],
        ),
        (
            "two backslashes",
            "s text",
            b"a\\\\\nb\n",
            &[&["a\\"], &["b"]],
        ),
        (
            "three backslashes",
            "s text",
            b"a\\\\\\\nb\n",
            &[&["a\\\nb"]],
        ),
        (
            "between plain lines",
            "a int, s text",
            b"1\tx\n2\ty\\\n3\\tz\n4\tw\n",
            &[&["1", "x"], &["2", "y\n3\tz"], &["4", "w"]],
        ),
        (
            "in the first column",
            "s text, u text",
            b"k\\\nl\tv\nm\tn\n",
            &[&["k\nl", "v"], &["m", "n"]],
        ),
        (
            "two in one value",
            "a int, s text",
            b"1\tp\\\nq\\\nr\n2\ts\n",
            &[&["1", "p\nq\nr"], &["2", "s"]],
        ),
        (
            "nothing after the end marker",
            "a int, s text",
            b"1\tx\n\\.\n2\ty\n",
            &[&["1", "x"]],
        ),
    ];
    for (name, columns, data, rows) in cases {
        assert_eq!(
            copy_into(&mut session, columns, &[data]),
            stored(rows),
            "{name}, whole"
        );
        for cut in 1..data.len() {
            let (head, tail) = data.split_at(cut);
            assert_eq!(
                copy_into(&mut session, columns, &[head, tail]),
                stored(rows),
                "{name}, cut after byte {cut}"
            );
        }
    }
}

/// `T-PG.11.1`: copies lines that end differently from the first into a fresh table, whole and cut after
/// every byte. PostgreSQL 19 takes how the first line ends for the rest (`CopyReadLineText`,
/// `copyfromparse.c`) and refuses another end 22P04; every line alike is taken, each way of ending one.
/// Expects its message and its line, and no row kept.
#[test]
fn copy_text_lines_that_end_differently_are_refused_22p04() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let (_conn, mut session) = open_session_with_conn(&dir.path().join("copy_mixed_eol.db"), None);
    let columns = "a int, s text";
    let carriage_return = "literal carriage return found in data";
    let newline = "literal newline found in data";
    let two: &[&[&str]] = &[&["1", "x"], &["2", "y"]];
    let cases: [(&str, &[u8], Copied); 8] = [
        (
            "LF then CRLF",
            b"1\tx\n2\ty\r\n",
            refused(carriage_return, "COPY en, line 2"),
        ),
        (
            "LF LF CRLF",
            b"1\tx\n2\ty\n3\tz\r\n",
            refused(carriage_return, "COPY en, line 3"),
        ),
        (
            "LF then CR",
            b"1\tx\n2\ty\r3\tz\n",
            refused(carriage_return, "COPY en, line 2"),
        ),
        (
            "CRLF then LF",
            b"1\tx\r\n2\ty\n",
            refused(newline, "COPY en, line 2"),
        ),
        (
            "CR then LF",
            b"1\tx\r2\ty\n",
            refused(newline, "COPY en, line 2"),
        ),
        ("all LF", b"1\tx\n2\ty\n", stored(two)),
        ("all CRLF", b"1\tx\r\n2\ty\r\n", stored(two)),
        (
            "an escaped CR is data",
            b"1\tx\n2\ty\\\rz\n",
            stored(&[&["1", "x"], &["2", "y\rz"]]),
        ),
    ];
    for (name, data, expected) in cases {
        assert_eq!(
            copy_into(&mut session, columns, &[data]),
            expected,
            "{name}, whole"
        );
        for cut in 1..data.len() {
            let (head, tail) = data.split_at(cut);
            assert_eq!(
                copy_into(&mut session, columns, &[head, tail]),
                expected,
                "{name}, cut after byte {cut}"
            );
        }
    }
}

fn open_session_on(db: &Database, pid: i32) -> Session {
    let exec = db
        .session(
            SessionRole {
                name: "ada",
                superuser: true,
            },
            "UTC",
            pid,
        )
        .unwrap();
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: pid,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(exec))));
    scram_login(&mut session);
    session
}

fn error_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
    msgs.iter()
        .find(|(t, _)| *t == b'E')
        .and_then(|(_, body)| error_field(body, b'C'))
}

fn assert_index_matches_table(session: &mut Session, table: &str, expected_rows: usize) {
    let scan = data_rows(&drive(
        session,
        &query_msg(&format!("SELECT n, s FROM {table}")),
    ));
    let cnt: usize = data_rows(&drive(
        session,
        &query_msg(&format!("SELECT count(*) FROM {table}")),
    ))[0][0]
        .as_deref()
        .unwrap()
        .parse()
        .unwrap();
    let mut keys = std::collections::BTreeSet::new();
    for row in &scan {
        if let Some(s) = row[1].as_deref() {
            keys.insert(s.to_owned());
        }
    }
    let mut indexed_total = 0usize;
    for s in &keys {
        indexed_total += data_rows(&drive(
            session,
            &query_msg(&format!("SELECT n FROM {table} WHERE s = '{s}'")),
        ))
        .len();
    }
    assert_eq!(scan.len(), expected_rows, "{table}: table scan row count");
    assert_eq!(cnt, scan.len(), "{table}: count(*) diverged from scan");
    assert_eq!(
        indexed_total,
        scan.len(),
        "{table}: indexed lookup missed rows from table scan"
    );
}

/// Regression (`AC-NS.2.1`, `T-PG.11.1`, `B1b`): an open `COPY FROM STDIN` (empty table,
/// populated table, mid-stream partial CopyData, `BEGIN; COPY` before CopyData, and `BEGIN; COPY`
/// finished before `CREATE INDEX` commits) must refuse `40001` on concurrent `CREATE INDEX` and
/// never leave unindexed rows, including after reopening from disk.
#[test]
fn b1b_open_copy_refused_on_concurrent_create_index_and_survives_reopen() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("b1b_open_copy_index.db");
    let rows: Vec<u8> = (1..=30)
        .map(|n| format!("{n}\tk{}\n", n % 3))
        .collect::<String>()
        .into_bytes();

    {
        let db = Database::open(
            db_path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let mut a = open_session_on(&db, 101);
        let mut b = open_session_on(&db, 102);

        // Case 1 & 2: COPY open waiting for data (empty table and seeded table).
        for (table, idx, seeded) in [("t0", "i0", false), ("t1", "i1", true)] {
            assert_eq!(
                command_tags(&drive(
                    &mut a,
                    &query_msg(&format!("CREATE TABLE {table}(n bigint, s text)"))
                )),
                vec!["CREATE TABLE"]
            );
            if seeded {
                assert_eq!(
                    command_tags(&drive(
                        &mut a,
                        &query_msg(&format!(
                            "INSERT INTO {table} VALUES (1000, 'old'), (1001, 'old')"
                        ))
                    )),
                    vec!["INSERT 0 2"]
                );
            }
            let start = drive(&mut a, &query_msg(&format!("COPY {table} FROM STDIN")));
            assert!(start.iter().any(|(t, _)| *t == b'G'), "{table}: CopyIn");
            assert_eq!(
                command_tags(&drive(
                    &mut b,
                    &query_msg(&format!("CREATE INDEX {idx} ON {table}(s)"))
                )),
                vec!["CREATE INDEX"]
            );
            let mut tail = copy_data_msg(&rows);
            tail.extend(copy_done_msg());
            let finish = drive(&mut a, &tail);
            assert_eq!(
                error_code(&finish).as_deref(),
                Some("40001"),
                "{table}: open COPY must be refused 40001 after concurrent CREATE INDEX"
            );
            assert_index_matches_table(&mut b, table, if seeded { 2 } else { 0 });
        }

        // Case 3: COPY partly received before CREATE INDEX commits.
        assert_eq!(
            command_tags(&drive(
                &mut a,
                &query_msg("CREATE TABLE t2(n bigint, s text)")
            )),
            vec!["CREATE TABLE"]
        );
        assert_eq!(
            command_tags(&drive(
                &mut a,
                &query_msg("INSERT INTO t2 VALUES (1000, 'old')")
            )),
            vec!["INSERT 0 1"]
        );
        assert!(
            drive(&mut a, &query_msg("COPY t2 FROM STDIN"))
                .iter()
                .any(|(t, _)| *t == b'G')
        );
        let part = drive(&mut a, &copy_data_msg(&rows[..60]));
        assert!(error_code(&part).is_none());
        assert_eq!(
            command_tags(&drive(&mut b, &query_msg("CREATE INDEX i2 ON t2(s)"))),
            vec!["CREATE INDEX"]
        );
        let mut rest = copy_data_msg(&rows[60..]);
        rest.extend(copy_done_msg());
        let finish = drive(&mut a, &rest);
        assert_eq!(error_code(&finish).as_deref(), Some("40001"));
        assert_index_matches_table(&mut b, "t2", 1);

        // Case 4: BEGIN; COPY open before CREATE INDEX.
        assert_eq!(
            command_tags(&drive(
                &mut a,
                &query_msg("CREATE TABLE t3(n bigint, s text)")
            )),
            vec!["CREATE TABLE"]
        );
        assert_eq!(
            command_tags(&drive(
                &mut a,
                &query_msg("INSERT INTO t3 VALUES (1000, 'old')")
            )),
            vec!["INSERT 0 1"]
        );
        assert_eq!(
            command_tags(&drive(&mut a, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        assert!(
            drive(&mut a, &query_msg("COPY t3 FROM STDIN"))
                .iter()
                .any(|(t, _)| *t == b'G')
        );
        assert_eq!(
            command_tags(&drive(&mut b, &query_msg("CREATE INDEX i3 ON t3(s)"))),
            vec!["CREATE INDEX"]
        );
        let mut tail = copy_data_msg(&rows);
        tail.extend(copy_done_msg());
        let finish = drive(&mut a, &tail);
        let commit = drive(&mut a, &query_msg("COMMIT"));
        assert!(
            error_code(&finish).as_deref() == Some("40001")
                || error_code(&commit).as_deref() == Some("40001"),
            "BEGIN; COPY must refuse 40001 on concurrent CREATE INDEX: finish={finish:?} commit={commit:?}"
        );
        assert_index_matches_table(&mut b, "t3", 1);

        // Case 5: BEGIN; COPY finishes staging (empty staged-fresh & seeded live-wave) BEFORE
        // CREATE INDEX commits, then COMMIT runs after CREATE INDEX commits.
        for (table, idx, seeded) in [("t4", "i4", false), ("t5", "i5", true)] {
            assert_eq!(
                command_tags(&drive(
                    &mut a,
                    &query_msg(&format!("CREATE TABLE {table}(n bigint, s text)"))
                )),
                vec!["CREATE TABLE"]
            );
            if seeded {
                assert_eq!(
                    command_tags(&drive(
                        &mut a,
                        &query_msg(&format!("INSERT INTO {table} VALUES (1000, 'old')"))
                    )),
                    vec!["INSERT 0 1"]
                );
            }
            assert_eq!(
                command_tags(&drive(&mut a, &query_msg("BEGIN"))),
                vec!["BEGIN"]
            );
            let mut wire = query_msg(&format!("COPY {table} FROM STDIN"));
            wire.extend(copy_data_msg(&rows));
            wire.extend(copy_done_msg());
            assert_eq!(command_tags(&drive(&mut a, &wire)), vec!["COPY 30"]);
            assert_eq!(
                command_tags(&drive(
                    &mut b,
                    &query_msg(&format!("CREATE INDEX {idx} ON {table}(s)"))
                )),
                vec!["CREATE INDEX"]
            );
            let commit = drive(&mut a, &query_msg("COMMIT"));
            assert_eq!(
                error_code(&commit).as_deref(),
                Some("40001"),
                "{table}: COMMIT after staged COPY beside CREATE INDEX must refuse 40001"
            );
            assert_index_matches_table(&mut b, table, if seeded { 1 } else { 0 });
        }
    }

    let mut reopened = reopen_session(&db_path);
    for (table, expected) in [
        ("t0", 0),
        ("t1", 2),
        ("t2", 1),
        ("t3", 1),
        ("t4", 0),
        ("t5", 1),
    ] {
        assert_index_matches_table(&mut reopened, table, expected);
    }
}

/// Regression (`AC-NS.2.1`, `T-PG.11.1`, `B1b`): an open `COPY FROM STDIN` must never bypass a
/// concurrent `ALTER TABLE ... ADD PRIMARY KEY`, `CREATE UNIQUE INDEX`, or second `CREATE INDEX`,
/// leaving zero duplicate or NULL primary keys across reopen.
#[test]
fn b1b_open_copy_never_bypasses_concurrent_primary_key_or_unique_index() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("b1b_copy_pk_bypass.db");

    {
        let db = Database::open(
            db_path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let mut a = open_session_on(&db, 111);
        let mut b = open_session_on(&db, 112);

        for (table, ddl) in [
            ("kpk", "ALTER TABLE kpk ADD PRIMARY KEY (n)"),
            ("kuq", "CREATE UNIQUE INDEX ux_kuq ON kuq(n)"),
        ] {
            assert_eq!(
                command_tags(&drive(
                    &mut a,
                    &query_msg(&format!("CREATE TABLE {table}(n bigint, s text)"))
                )),
                vec!["CREATE TABLE"]
            );
            assert_eq!(
                command_tags(&drive(
                    &mut a,
                    &query_msg(&format!("INSERT INTO {table} VALUES (1, 'first')"))
                )),
                vec!["INSERT 0 1"]
            );
            assert!(
                drive(&mut a, &query_msg(&format!("COPY {table} FROM STDIN")))
                    .iter()
                    .any(|(t, _)| *t == b'G')
            );
            assert!(error_code(&drive(&mut b, &query_msg(ddl))).is_none());
            let mut tail = copy_data_msg(b"1\tsecond\n1\tthird\n\\N\tnullkey\n");
            tail.extend(copy_done_msg());
            let finish = drive(&mut a, &tail);
            assert_eq!(
                error_code(&finish).as_deref(),
                Some("40001"),
                "{table}: open COPY must be refused 40001 after concurrent {ddl}"
            );
            let stored = data_rows(&drive(
                &mut b,
                &query_msg(&format!("SELECT n, s FROM {table}")),
            ));
            assert_eq!(
                stored,
                vec![vec![Some("1".into()), Some("first".into())]],
                "{table}: must hold zero duplicates and zero NULL keys"
            );
        }

        // Second index beside an existing first index while COPY waits.
        assert_eq!(
            command_tags(&drive(
                &mut a,
                &query_msg("CREATE TABLE two(n bigint, s text)")
            )),
            vec!["CREATE TABLE"]
        );
        assert_eq!(
            command_tags(&drive(&mut a, &query_msg("CREATE INDEX two_s ON two(s)"))),
            vec!["CREATE INDEX"]
        );
        assert_eq!(
            command_tags(&drive(
                &mut a,
                &query_msg("INSERT INTO two VALUES (1, 'old')")
            )),
            vec!["INSERT 0 1"]
        );
        assert!(
            drive(&mut a, &query_msg("COPY two FROM STDIN"))
                .iter()
                .any(|(t, _)| *t == b'G')
        );
        assert_eq!(
            command_tags(&drive(&mut b, &query_msg("CREATE INDEX two_n ON two(n)"))),
            vec!["CREATE INDEX"]
        );
        let mut tail = copy_data_msg(b"2\tb\n3\tc\n");
        tail.extend(copy_done_msg());
        let finish = drive(&mut a, &tail);
        let expected_keys: &[i64] = if error_code(&finish).is_some() {
            &[1]
        } else {
            &[1, 2, 3]
        };
        for &k in expected_keys {
            let found = data_rows(&drive(
                &mut b,
                &query_msg(&format!("SELECT n, s FROM two WHERE n = {k}")),
            ));
            assert_eq!(found.len(), 1, "two: key {k} missing from new index two_n");
        }
    }

    let mut reopened = reopen_session(&db_path);
    for table in ["kpk", "kuq"] {
        let stored = data_rows(&drive(
            &mut reopened,
            &query_msg(&format!("SELECT n, s FROM {table}")),
        ));
        assert_eq!(stored, vec![vec![Some("1".into()), Some("first".into())]]);
    }
    let two_rows = data_rows(&drive(&mut reopened, &query_msg("SELECT n FROM two")));
    for row in &two_rows {
        let n = row[0].as_deref().unwrap();
        let by_idx = data_rows(&drive(
            &mut reopened,
            &query_msg(&format!("SELECT n FROM two WHERE n = {n}")),
        ));
        assert_eq!(by_idx.len(), 1, "reopened two: key {n} missing from index");
    }
}

/// Regression (`AC-NS.2.1`, `B1a`): concurrent single-row `INSERT`s during `CREATE INDEX` and
/// `ALTER TABLE ... ADD PRIMARY KEY`, as well as `BEGIN; CREATE INDEX ...; SELECT 1; COMMIT;` in
/// `READ COMMITTED`, must never commit an index missing acknowledged rows (verified across reopen).
#[test]
fn b1a_concurrent_inserts_during_create_index_and_add_primary_key_never_drop_rows() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("b1a_ddl_inserts.db");

    {
        let db = Arc::new(
            Database::open(
                db_path.to_str().unwrap(),
                amphora_engine::storage::versioned::memory::machine(),
            )
            .unwrap(),
        );
        let mut a = open_session_on(&db, 121);
        let mut b = open_session_on(&db, 122);

        // Deterministic READ COMMITTED explicit block: CREATE INDEX followed by SELECT 1 must
        // keep precision validation pinned at CREATE INDEX's snapshot so a concurrent INSERT
        // committed before SELECT 1 refuses COMMIT with 40001.
        assert_eq!(
            command_tags(&drive(
                &mut a,
                &query_msg("CREATE TABLE rc_ddl(n bigint, s text)")
            )),
            vec!["CREATE TABLE"]
        );
        assert_eq!(
            command_tags(&drive(
                &mut a,
                &query_msg("INSERT INTO rc_ddl VALUES (1, 'a'), (2, 'b')")
            )),
            vec!["INSERT 0 2"]
        );
        assert_eq!(
            command_tags(&drive(&mut a, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        assert_eq!(
            command_tags(&drive(
                &mut a,
                &query_msg("CREATE INDEX rc_ddl_s ON rc_ddl(s)")
            )),
            vec!["CREATE INDEX"]
        );
        assert_eq!(
            command_tags(&drive(
                &mut b,
                &query_msg("INSERT INTO rc_ddl VALUES (3, 'concurrent')")
            )),
            vec!["INSERT 0 1"]
        );
        assert_eq!(
            data_rows(&drive(&mut a, &query_msg("SELECT 1"))),
            vec![vec![Some("1".into())]]
        );
        let commit = drive(&mut a, &query_msg("COMMIT"));
        assert_eq!(
            error_code(&commit).as_deref(),
            Some("40001"),
            "COMMIT of READ COMMITTED CREATE INDEX beside concurrent INSERT must refuse 40001"
        );
        assert_eq!(
            data_rows(&drive(
                &mut b,
                &query_msg("SELECT n FROM rc_ddl WHERE s = 'concurrent'")
            )),
            vec![vec![Some("3".into())]]
        );

        // Multi-threaded B1a race: standalone CREATE INDEX and ADD PRIMARY KEY over a seeded
        // table while a concurrent thread issues autocommit single-row INSERTs.
        for (table, ddl, base_rows) in [
            (
                "big_idx",
                "CREATE INDEX big_idx_s ON big_idx(s)",
                20_000usize,
            ),
            (
                "big_pk",
                "ALTER TABLE big_pk ADD PRIMARY KEY (n)",
                20_000usize,
            ),
        ] {
            assert_eq!(
                command_tags(&drive(
                    &mut a,
                    &query_msg(&format!("CREATE TABLE {table}(n bigint, s text)"))
                )),
                vec!["CREATE TABLE"]
            );
            let payload: Vec<u8> = (0..base_rows)
                .map(|i| format!("{i}\tk{}\n", (i * 7919) % 100003))
                .collect::<String>()
                .into_bytes();
            let mut copy = query_msg(&format!("COPY {table} FROM STDIN"));
            copy.extend(copy_data_msg(&payload));
            copy.extend(copy_done_msg());
            assert_eq!(
                command_tags(&drive(&mut a, &copy)),
                vec![format!("COPY {base_rows}")]
            );

            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let stop_w = Arc::clone(&stop);
            let db_w = Arc::clone(&db);
            let table_name = table.to_owned();
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let barrier_w = Arc::clone(&barrier);

            let writer = std::thread::spawn(move || {
                let mut w = open_session_on(&db_w, 125);
                let mut acked = Vec::new();
                barrier_w.wait();
                for i in 1..=200usize {
                    if stop_w.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    let id = 1_000_000 + i;
                    let sql = format!("INSERT INTO {table_name} VALUES ({id}, 'late{i}')");
                    let res = drive(&mut w, &query_msg(&sql));
                    if error_code(&res).is_none() {
                        acked.push((id, format!("late{i}")));
                    }
                }
                acked
            });

            barrier.wait();
            let ddl_res = drive(&mut a, &query_msg(ddl));
            stop.store(true, std::sync::atomic::Ordering::Release);
            let acked = writer.join().unwrap();

            if let Some(code) = error_code(&ddl_res) {
                assert_eq!(
                    code, "40001",
                    "{table}: DDL refusal must be 40001, got {ddl_res:?}"
                );
            }
            let cnt: usize = data_rows(&drive(
                &mut b,
                &query_msg(&format!("SELECT count(*) FROM {table}")),
            ))[0][0]
                .as_deref()
                .unwrap()
                .parse()
                .unwrap();
            assert_eq!(
                cnt,
                base_rows + acked.len(),
                "{table}: count(*) diverged from base + acknowledged INSERTs"
            );
            for (id, tag) in &acked {
                let by_s = data_rows(&drive(
                    &mut b,
                    &query_msg(&format!("SELECT n FROM {table} WHERE s = '{tag}'")),
                ));
                assert_eq!(
                    by_s,
                    vec![vec![Some(id.to_string())]],
                    "{table}: acknowledged row ({id}, {tag}) missing via s lookup"
                );
                let by_n = data_rows(&drive(
                    &mut b,
                    &query_msg(&format!("SELECT s FROM {table} WHERE n = {id}")),
                ));
                assert_eq!(
                    by_n,
                    vec![vec![Some(tag.clone())]],
                    "{table}: acknowledged row ({id}, {tag}) missing via n lookup"
                );
            }
        }
    }

    let mut reopened = reopen_session(&db_path);
    for table in ["big_idx", "big_pk"] {
        let cnt: usize = data_rows(&drive(
            &mut reopened,
            &query_msg(&format!("SELECT count(*) FROM {table}")),
        ))[0][0]
            .as_deref()
            .unwrap()
            .parse()
            .unwrap();
        let scan_cnt = data_rows(&drive(
            &mut reopened,
            &query_msg(&format!("SELECT n FROM {table}")),
        ))
        .len();
        assert_eq!(cnt, scan_cnt, "reopened {table}: count(*) != table scan");
    }
}
