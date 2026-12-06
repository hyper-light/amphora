//! End-to-end PostgreSQL COPY FROM STDIN across text, CSV, and binary formats, Memory::Budget-bounded
//! streaming waves, COPY FREEZE, CopyFail rollback, constraint attribution (23505/23502/23514),
//! extended protocol COPY, and hostile binary/CSV payloads over the wire protocol.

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

use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use amphora::memory::{Budget, Reading, Readings, Use};
use amphora::postgres::execute::{Database, Executor, SessionRole, system_clock};
use amphora::postgres::scram::{self, ScramSecret};
use amphora::postgres::session::{Config, Next, Role, Roles, Seed, Session};
use amphora::postgres::wire;
use amphora_engine::storage::machine_profile::MachineProfile;
use amphora_engine::storage::versioned::page::PAGE_SIZE;
use amphora_engine::{
    ConnectOpts, Connection, DatabaseOpts, OpenOptions, PlatformIO, PostgresDialect,
};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

const PASSWORD: &str = "pencil";
const SALT: [u8; 16] = *b"0123456789abcdef";
const BINARY_SIG: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

/// Serializes versioned database opens within this binary so parallel test threads never exceed
/// macOS default `ulimit -n 256` across multi-lane redo files.
fn db_slot() -> MutexGuard<'static, ()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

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
                    return messages(&out);
                }
                let want = match pace {
                    Pace::Frames => total - held.len(),
                    Pace::Bytes => 1,
                };
                let end = (fed + want).min(input.len());
                held.extend_from_slice(&input[fed..end]);
                fed = end;
            }
            other => panic!("unexpected Next: {other:?}"),
        }
    }
}

fn drive(session: &mut Session, input: &[u8]) -> Vec<(u8, Vec<u8>)> {
    drive_paced(session, input, Pace::Frames)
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

fn open_session(budget: Option<Arc<Budget>>) -> (tempfile::TempDir, Session) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("copy_bulk.db");
    let database = Database::open(
        path.to_str().unwrap(),
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    let executor = database
        .session(
            SessionRole {
                name: "ada",
                superuser: true,
            },
            "UTC",
            101,
        )
        .unwrap();
    let executor = match budget {
        Some(budget) => executor.charged_to(budget),
        None => executor,
    };
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 101,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(executor))));
    scram_login(&mut session);
    (dir, session)
}

fn encode_binary_copy(ext: &[u8], tuples: &[Vec<Option<Vec<u8>>>]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(BINARY_SIG);
    out.extend_from_slice(&0u32.to_be_bytes());
    out.extend_from_slice(&u32::try_from(ext.len()).unwrap().to_be_bytes());
    out.extend_from_slice(ext);
    for tuple in tuples {
        out.extend_from_slice(&i16::try_from(tuple.len()).unwrap().to_be_bytes());
        for field in tuple {
            match field {
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(bytes) => {
                    out.extend_from_slice(&i32::try_from(bytes.len()).unwrap().to_be_bytes());
                    out.extend_from_slice(bytes);
                }
            }
        }
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out
}

fn run_copy_chunked(
    session: &mut Session,
    sql: &str,
    payload: &[u8],
    chunk_size: usize,
) -> Vec<(u8, Vec<u8>)> {
    let mut stream = query_msg(sql);
    for chunk in payload.chunks(chunk_size.max(1)) {
        stream.extend(copy_data_msg(chunk));
    }
    stream.extend(copy_done_msg());
    drive(session, &stream)
}

#[test]
fn copy_text_custom_delimiter_null_and_header_end_to_end() {
    let _guard = db_slot();
    let (_dir, mut session) = open_session(None);
    let msgs = drive(&mut session, &query_msg("CREATE TABLE t (a int, b text)"));
    assert_eq!(command_tags(&msgs), vec!["CREATE TABLE"]);

    // Custom delimiter '|', custom NULL 'NULL', HEADER skip, escaped delimiter & escaped NULL text.
    let payload = b"col_a|col_b\n1|hello\\|world\n2|NULL\n3|\\NULL\n";
    let msgs = run_copy_chunked(
        &mut session,
        "COPY t FROM STDIN WITH (FORMAT text, DELIMITER '|', NULL 'NULL', HEADER true)",
        payload,
        1,
    );
    let copy_in = msgs.iter().find(|(t, _)| *t == b'G').unwrap();
    assert_eq!(copy_in.1, vec![0, 0, 2, 0, 0, 0, 0]);
    assert_eq!(command_tags(&msgs), vec!["COPY 3"]);

    // HEADER match success.
    let msgs = run_copy_chunked(
        &mut session,
        "COPY t (b, a) FROM STDIN WITH (FORMAT text, DELIMITER ':', HEADER match)",
        b"b:a\nmatched:4\n",
        3,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 1"]);

    // HEADER match mismatch fails with 22P04 and leaves table unchanged.
    let msgs = run_copy_chunked(
        &mut session,
        "COPY t (a, b) FROM STDIN WITH (FORMAT text, DELIMITER ':', HEADER match)",
        b"wrong:b\n5:nope\n",
        64,
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("22P04"));
    assert!(
        error_field(&err.1, b'W')
            .unwrap()
            .contains("COPY t, line 1")
    );

    let msgs = drive(
        &mut session,
        &query_msg("SELECT a, b FROM t ORDER BY a ASC LIMIT 100"),
    );
    assert_eq!(
        data_rows(&msgs),
        vec![
            vec![Some("1".into()), Some("hello|world".into())],
            vec![Some("2".into()), None],
            vec![Some("3".into()), Some("NULL".into())],
            vec![Some("4".into()), Some("matched".into())],
        ]
    );
}

#[test]
fn copy_csv_quoted_escapes_embedded_newlines_crlf_header_and_null_semantics() {
    let _guard = db_slot();
    let (_dir, mut session) = open_session(None);
    let msgs = drive(
        &mut session,
        &query_msg("CREATE TABLE items (id int, note text)"),
    );
    assert_eq!(command_tags(&msgs), vec!["CREATE TABLE"]);

    // Standard CSV with HEADER match, quoted commas, doubled quotes, embedded LF & CRLF,
    // unquoted empty -> NULL vs quoted empty "" -> empty string, and CRLF line endings.
    let csv = concat!(
        "id,note\r\n",
        "1,\"alpha, \"\"beta\"\"\"\r\n",
        "2,\"line1\nline2\r\nline3\"\r\n",
        "3,\r\n",
        "4,\"\"\r\n",
        "5,a\\.\r\n",
        "6,\\.b\r\n",
        "7,\"\\.\"\r\n",
    );
    let msgs = run_copy_chunked(
        &mut session,
        "COPY items FROM STDIN WITH (FORMAT csv, HEADER match)",
        csv.as_bytes(),
        1,
    );
    let copy_in = msgs.iter().find(|(t, _)| *t == b'G').unwrap();
    assert_eq!(copy_in.1, vec![0, 0, 2, 0, 0, 0, 0]);
    assert_eq!(command_tags(&msgs), vec!["COPY 7"]);

    // Custom DELIMITER ';', QUOTE '\'', ESCAPE '\\', NULL 'NA'.
    let custom = "8;NA\n9;'NA'\n10;'it\\'s\\\\ok'\n";
    let msgs = run_copy_chunked(
        &mut session,
        "COPY items FROM STDIN WITH (FORMAT csv, DELIMITER ';', QUOTE '''', ESCAPE '\\', NULL 'NA')",
        custom.as_bytes(),
        2,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 3"]);

    let msgs = drive(
        &mut session,
        &query_msg("SELECT id, note FROM items ORDER BY id ASC LIMIT 100"),
    );
    assert_eq!(
        data_rows(&msgs),
        vec![
            vec![Some("1".into()), Some("alpha, \"beta\"".into())],
            vec![Some("2".into()), Some("line1\nline2\r\nline3".into())],
            vec![Some("3".into()), None],
            vec![Some("4".into()), Some("".into())],
            vec![Some("5".into()), Some("a\\.".into())],
            vec![Some("6".into()), Some("\\.b".into())],
            vec![Some("7".into()), Some("\\.".into())],
            vec![Some("8".into()), None],
            vec![Some("9".into()), Some("NA".into())],
            vec![Some("10".into()), Some("it's\\ok".into())],
        ]
    );
}

#[test]
fn copy_binary_round_trip_all_supported_types_and_one_byte_chunks() {
    let _guard = db_slot();
    let (_dir, mut session) = open_session(None);
    let msgs = drive(
        &mut session,
        &query_msg(
            "CREATE TABLE bin_t (a int, b int8, c text, d char(5), e timestamp, f timestamptz)",
        ),
    );
    assert_eq!(command_tags(&msgs), vec!["CREATE TABLE"]);

    // Timestamp 0 = 2000-01-01 00:00:00 (UTC); 86_400_000_000 = 2000-01-02 00:00:00.
    let tuples = vec![
        vec![
            Some(42i32.to_be_bytes().to_vec()),
            Some((-9_000_000_000i64).to_be_bytes().to_vec()),
            Some(b"hello \xc3\xa9".to_vec()),
            Some(b"ab".to_vec()),
            Some(0i64.to_be_bytes().to_vec()),
            Some(86_400_000_000i64.to_be_bytes().to_vec()),
        ],
        vec![
            Some(i32::MIN.to_be_bytes().to_vec()),
            None,
            None,
            Some(b"12345  ".to_vec()),
            None,
            None,
        ],
    ];
    let binary_payload = encode_binary_copy(b"ext-header-bytes-1234", &tuples);

    // Feed 1 byte per CopyData message AND 1 byte per wire step.
    let mut wire_bytes = query_msg("COPY bin_t FROM STDIN WITH (FORMAT binary)");
    for byte in &binary_payload {
        wire_bytes.extend(copy_data_msg(std::slice::from_ref(byte)));
    }
    wire_bytes.extend(copy_done_msg());
    let msgs = drive_paced(&mut session, &wire_bytes, Pace::Bytes);

    let copy_in = msgs.iter().find(|(t, _)| *t == b'G').unwrap();
    // Overall format = 1 (binary), 6 columns, each format = 1 (binary).
    assert_eq!(copy_in.1, vec![1, 0, 6, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1, 0, 1]);
    assert_eq!(command_tags(&msgs), vec!["COPY 2"]);

    let msgs = drive(
        &mut session,
        &query_msg("SELECT a, b, c, d, e, f FROM bin_t ORDER BY a ASC LIMIT 100"),
    );
    assert_eq!(
        data_rows(&msgs),
        vec![
            vec![
                Some(i32::MIN.to_string()),
                None,
                None,
                Some("12345".into()),
                None,
                None,
            ],
            vec![
                Some("42".into()),
                Some("-9000000000".into()),
                Some("hello \u{00e9}".into()),
                Some("ab   ".into()),
                Some("2000-01-01 00:00:00".into()),
                Some("2000-01-02 00:00:00+00".into()),
            ],
        ]
    );
}

#[test]
fn copy_tight_memory_budget_streams_multiple_waves_and_releases_charges() {
    let _guard = db_slot();
    // Tight 24 KiB session budget.
    let budget = Budget::new(Box::new(FixedLimit(24 * 1024)));
    let (_dir, mut session) = open_session(Some(Arc::clone(&budget)));
    let msgs = drive(
        &mut session,
        &query_msg("CREATE TABLE waves (id int, pad text)"),
    );
    assert_eq!(command_tags(&msgs), vec!["CREATE TABLE"]);

    // 1. Single CopyData message (~13 KiB raw, >70 KiB decoded Vec<Option<Value>>) forces
    //    multiple mid-chunk wave flushes and immediate charge releases inside one CopyData frame.
    let mut single_chunk = String::new();
    for i in 1..=600 {
        single_chunk.push_str(&format!("{i},row_{i:04}_payload\n"));
    }
    assert!(single_chunk.len() < 16 * 1024);
    let msgs = run_copy_chunked(
        &mut session,
        "COPY waves FROM STDIN WITH (FORMAT csv)",
        single_chunk.as_bytes(),
        single_chunk.len(),
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 600"]);
    assert_eq!(
        budget.held(Use::Sessions),
        0,
        "all COPY wave and input charges must be released after CopyDone"
    );

    // 2. Multi-chunk CSV stream (>120 KiB cumulative) exceeds the 24 KiB budget by 5x.
    let mut stream = query_msg("COPY waves FROM STDIN WITH (FORMAT csv)");
    for batch in 0..30 {
        let mut chunk = String::new();
        for j in 0..50 {
            let id = 601 + batch * 50 + j;
            chunk.push_str(&format!("{id},{}\n", "x".repeat(60)));
        }
        stream.extend(copy_data_msg(chunk.as_bytes()));
    }
    stream.extend(copy_done_msg());
    let msgs = drive(&mut session, &stream);
    assert_eq!(command_tags(&msgs), vec!["COPY 1500"]);
    assert_eq!(budget.held(Use::Sessions), 0);

    // 3. Multi-chunk BINARY stream (>40 KiB cumulative) within the same 24 KiB budget.
    let bin_tuples: Vec<Vec<Option<Vec<u8>>>> = (2101..=2600)
        .map(|i: i32| {
            vec![
                Some(i.to_be_bytes().to_vec()),
                Some("b".repeat(64).into_bytes()),
            ]
        })
        .collect();
    let bin_payload = encode_binary_copy(b"", &bin_tuples);
    assert!(bin_payload.len() > 36 * 1024);
    let msgs = run_copy_chunked(
        &mut session,
        "COPY waves FROM STDIN WITH (FORMAT binary)",
        &bin_payload,
        4096,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 500"]);
    assert_eq!(budget.held(Use::Sessions), 0);

    let msgs = drive(&mut session, &query_msg("SELECT count(*) FROM waves"));
    assert_eq!(data_rows(&msgs), vec![vec![Some("2600".into())]]);

    // 4. Impossible budget (16 bytes) refuses cleanly with 53200 and leaves zero held charges.
    let tiny = Budget::new(Box::new(FixedLimit(16)));
    let (_dir2, mut tiny_session) = open_session(Some(Arc::clone(&tiny)));
    let msgs = drive(
        &mut tiny_session,
        &query_msg("CREATE TABLE tiny (id int, s text)"),
    );
    assert_eq!(command_tags(&msgs), vec!["CREATE TABLE"]);
    let msgs = run_copy_chunked(
        &mut tiny_session,
        "COPY tiny FROM STDIN WITH (FORMAT csv)",
        b"1,this_exceeds_sixteen_bytes\n",
        64,
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("53200"));
    assert_eq!(tiny.held(Use::Sessions), 0);
}

#[test]
fn copy_freeze_allow_and_deny_across_formats() {
    let _guard = db_slot();
    let (_dir, mut session) = open_session(None);
    let msgs = drive(
        &mut session,
        &query_msg("CREATE TABLE frz (id int, b text)"),
    );
    assert_eq!(command_tags(&msgs), vec!["CREATE TABLE"]);

    // Outside transaction -> 55000.
    let msgs = drive(
        &mut session,
        &query_msg("COPY frz FROM STDIN WITH (FORMAT csv, FREEZE on)"),
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("55000"));

    // Inside BEGIN on existing untouched table -> 55000.
    drive(&mut session, &query_msg("BEGIN"));
    let msgs = drive(
        &mut session,
        &query_msg("COPY frz FROM STDIN WITH (FORMAT binary, FREEZE on)"),
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("55000"));
    drive(&mut session, &query_msg("ROLLBACK"));

    // Inside BEGIN with a suspended ready portal -> 25000.
    drive(&mut session, &query_msg("BEGIN"));
    drive(&mut session, &query_msg("TRUNCATE frz"));
    let mut suspended = Vec::new();
    let parse = b"p1\0SELECT n FROM generate_series(1, 2) AS n\0\0\0".to_vec();
    suspended.extend(frontend(b'P', &parse));
    let bind = b"c1\0p1\0\0\0\0\0\0\0".to_vec();
    suspended.extend(frontend(b'B', &bind));
    let mut exec = b"c1\0".to_vec();
    exec.extend_from_slice(&1i32.to_be_bytes());
    suspended.extend(frontend(b'E', &exec));
    suspended.extend(frontend(b'S', b""));
    let msgs = drive(&mut session, &suspended);
    assert!(msgs.iter().any(|(t, _)| *t == b's'));

    let msgs = drive(
        &mut session,
        &query_msg("COPY frz FROM STDIN WITH (FORMAT csv, FREEZE on)"),
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("25000"));
    drive(&mut session, &query_msg("ROLLBACK"));

    // Inside BEGIN after TRUNCATE -> succeeds for both CSV and BINARY.
    drive(&mut session, &query_msg("BEGIN"));
    drive(&mut session, &query_msg("TRUNCATE frz"));
    let msgs = run_copy_chunked(
        &mut session,
        "COPY frz FROM STDIN WITH (FORMAT csv, FREEZE on)",
        b"1,csv_frozen\n",
        64,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 1"]);
    let bin = encode_binary_copy(
        b"",
        &[vec![
            Some(2i32.to_be_bytes().to_vec()),
            Some(b"bin_frozen".to_vec()),
        ]],
    );
    let msgs = run_copy_chunked(
        &mut session,
        "COPY frz FROM STDIN WITH (FORMAT binary, FREEZE on)",
        &bin,
        64,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 1"]);
    drive(&mut session, &query_msg("COMMIT"));

    let msgs = drive(
        &mut session,
        &query_msg("SELECT id, b FROM frz ORDER BY id ASC LIMIT 100"),
    );
    assert_eq!(
        data_rows(&msgs),
        vec![
            vec![Some("1".into()), Some("csv_frozen".into())],
            vec![Some("2".into()), Some("bin_frozen".into())],
        ]
    );
}

#[test]
fn copy_fail_mid_stream_before_and_after_flushed_waves_rolls_back_cleanly() {
    let _guard = db_slot();
    let budget = Budget::new(Box::new(FixedLimit(16 * 1024)));
    let (_dir, mut session) = open_session(Some(Arc::clone(&budget)));
    let msgs = drive(
        &mut session,
        &query_msg("CREATE TABLE cf (id int, val text)"),
    );
    assert_eq!(command_tags(&msgs), vec!["CREATE TABLE"]);

    // 1. CopyFail before any data.
    let mut s = query_msg("COPY cf FROM STDIN WITH (FORMAT csv)");
    s.extend(copy_fail_msg("aborted early"));
    let msgs = drive(&mut session, &s);
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("57014"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY cf, line 1")
    );

    // 2. CopyFail after multiple waves already flushed in own transaction -> 0 rows visible.
    let mut s = query_msg("COPY cf FROM STDIN WITH (FORMAT csv)");
    for batch in 0..8 {
        let mut chunk = String::new();
        for j in 0..40 {
            let id = batch * 40 + j + 1;
            chunk.push_str(&format!("{id},{}\n", "v".repeat(48)));
        }
        s.extend(copy_data_msg(chunk.as_bytes()));
    }
    s.extend(copy_fail_msg("client crash"));
    let msgs = drive(&mut session, &s);
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("57014"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY cf, line 321")
    );
    assert_eq!(budget.held(Use::Sessions), 0);

    let msgs = drive(&mut session, &query_msg("SELECT count(*) FROM cf"));
    assert_eq!(data_rows(&msgs), vec![vec![Some("0".into())]]);

    // 3. CopyFail inside explicit BEGIN aborts transaction block until ROLLBACK.
    drive(&mut session, &query_msg("BEGIN"));
    let ins = drive(
        &mut session,
        &query_msg("INSERT INTO cf (id, val) VALUES (1, 'prior')"),
    );
    assert_eq!(command_tags(&ins), vec!["INSERT 0 1"]);
    let mut s = query_msg("COPY cf FROM STDIN WITH (FORMAT csv)");
    s.extend(copy_data_msg(b"2,wave1\n3,wave1\n"));
    s.extend(copy_fail_msg("mid-tx fail"));
    let msgs = drive(&mut session, &s);
    assert_eq!(
        error_field(&msgs.iter().find(|(t, _)| *t == b'E').unwrap().1, b'C').as_deref(),
        Some("57014")
    );
    assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'E']));
    drive(&mut session, &query_msg("ROLLBACK"));

    let msgs = drive(&mut session, &query_msg("SELECT count(*) FROM cf"));
    assert_eq!(data_rows(&msgs), vec![vec![Some("0".into())]]);
}

#[test]
fn copy_constraint_violations_mid_stream_report_exact_sqlstate_context_and_rollback() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("constraints.db");

    // Pre-create a table with CHECK constraint via engine PostgresDialect so we verify 23514.
    {
        let eng = amphora_engine::Database::open_file(
            Arc::new(PlatformIO::new().unwrap()),
            path.to_str().unwrap(),
            Arc::new(PostgresDialect::new()),
        )
        .unwrap();
        let conn = eng
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap();
        conn.execute("CREATE TABLE checked_t (id int NOT NULL, amount int CHECK (amount > 0))")
            .unwrap();
    }

    let database = Database::open(
        path.to_str().unwrap(),
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    let budget = Budget::new(Box::new(FixedLimit(16 * 1024)));
    let executor = database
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
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 202,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(executor))));
    scram_login(&mut session);

    drive(
        &mut session,
        &query_msg("ALTER TABLE checked_t ADD PRIMARY KEY (id)"),
    );

    // 1. UNIQUE violation (23505) mid-stream across chunks -> rolls back wave 1 too.
    let mut s = query_msg("COPY checked_t FROM STDIN WITH (FORMAT csv)");
    s.extend(copy_data_msg(b"1,10\n2,20\n"));
    s.extend(copy_data_msg(b"3,30\n1,40\n"));
    s.extend(copy_done_msg());
    let msgs = drive(&mut session, &s);
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23505"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY checked_t, line 4")
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM checked_t")
        )),
        vec![vec![Some("0".into())]]
    );

    // 2. NOT NULL violation (23502) in CSV and BINARY -> rolls back cleanly.
    let msgs = run_copy_chunked(
        &mut session,
        "COPY checked_t FROM STDIN WITH (FORMAT csv)",
        b"1,10\n,20\n",
        64,
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23502"));
    assert!(
        error_field(&err.1, b'W')
            .unwrap()
            .contains("COPY checked_t, line 2")
    );

    let bin_null = encode_binary_copy(
        b"",
        &[
            vec![
                Some(1i32.to_be_bytes().to_vec()),
                Some(10i32.to_be_bytes().to_vec()),
            ],
            vec![None, Some(20i32.to_be_bytes().to_vec())],
        ],
    );
    let msgs = run_copy_chunked(
        &mut session,
        "COPY checked_t FROM STDIN WITH (FORMAT binary)",
        &bin_null,
        64,
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23502"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY checked_t, line 2")
    );

    // 3. CHECK violation (23514) mid-stream -> rolls back wave 1 too.
    let mut s = query_msg("COPY checked_t FROM STDIN WITH (FORMAT csv)");
    s.extend(copy_data_msg(b"1,10\n2,20\n"));
    s.extend(copy_data_msg(b"3,-5\n"));
    s.extend(copy_done_msg());
    let msgs = drive(&mut session, &s);
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23514"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY checked_t, line 3")
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM checked_t")
        )),
        vec![vec![Some("0".into())]]
    );
    assert_eq!(budget.held(Use::Sessions), 0);
}

#[test]
fn copy_hostile_binary_and_csv_over_wire_return_error_and_keep_session_clean() {
    let _guard = db_slot();
    let (_dir, mut session) = open_session(None);
    let msgs = drive(&mut session, &query_msg("CREATE TABLE h (a int, b text)"));
    assert_eq!(command_tags(&msgs), vec!["CREATE TABLE"]);

    let mut bad_sig = BINARY_SIG.to_vec();
    bad_sig[0] = b'X';
    bad_sig.extend_from_slice(&0u32.to_be_bytes());
    bad_sig.extend_from_slice(&0u32.to_be_bytes());

    let mut crit_flag = BINARY_SIG.to_vec();
    crit_flag.extend_from_slice(&0x0001_0000u32.to_be_bytes());
    crit_flag.extend_from_slice(&0u32.to_be_bytes());

    let mut u32max_ext = BINARY_SIG.to_vec();
    u32max_ext.extend_from_slice(&0u32.to_be_bytes());
    u32max_ext.extend_from_slice(&u32::MAX.to_be_bytes());
    u32max_ext.extend_from_slice(b"short");

    let mut wrong_cols = BINARY_SIG.to_vec();
    wrong_cols.extend_from_slice(&0u32.to_be_bytes());
    wrong_cols.extend_from_slice(&0u32.to_be_bytes());
    wrong_cols.extend_from_slice(&3i16.to_be_bytes());

    let mut neg_field_len = BINARY_SIG.to_vec();
    neg_field_len.extend_from_slice(&0u32.to_be_bytes());
    neg_field_len.extend_from_slice(&0u32.to_be_bytes());
    neg_field_len.extend_from_slice(&2i16.to_be_bytes());
    neg_field_len.extend_from_slice(&(-2i32).to_be_bytes());

    let mut huge_field_len = BINARY_SIG.to_vec();
    huge_field_len.extend_from_slice(&0u32.to_be_bytes());
    huge_field_len.extend_from_slice(&0u32.to_be_bytes());
    huge_field_len.extend_from_slice(&2i16.to_be_bytes());
    huge_field_len.extend_from_slice(&i32::MAX.to_be_bytes());

    let mut incomplete_header = BINARY_SIG.to_vec();
    incomplete_header.extend_from_slice(&[0u8; 3]);

    let mut incomplete_field_len = BINARY_SIG.to_vec();
    incomplete_field_len.extend_from_slice(&0u32.to_be_bytes());
    incomplete_field_len.extend_from_slice(&0u32.to_be_bytes());
    incomplete_field_len.extend_from_slice(&2i16.to_be_bytes());
    incomplete_field_len.extend_from_slice(&[0x00, 0x00, 0x00]);

    let mut incomplete_field_val = BINARY_SIG.to_vec();
    incomplete_field_val.extend_from_slice(&0u32.to_be_bytes());
    incomplete_field_val.extend_from_slice(&0u32.to_be_bytes());
    incomplete_field_val.extend_from_slice(&2i16.to_be_bytes());
    incomplete_field_val.extend_from_slice(&4i32.to_be_bytes());
    incomplete_field_val.extend_from_slice(&[0x00, 0x00, 0x00]);

    let mut trailing_after_trailer = encode_binary_copy(b"", &[]);
    trailing_after_trailer.push(0x42);

    let mut extra_int4_byte = BINARY_SIG.to_vec();
    extra_int4_byte.extend_from_slice(&0u32.to_be_bytes());
    extra_int4_byte.extend_from_slice(&0u32.to_be_bytes());
    extra_int4_byte.extend_from_slice(&2i16.to_be_bytes());
    extra_int4_byte.extend_from_slice(&5i32.to_be_bytes());
    extra_int4_byte.extend_from_slice(&[0, 0, 0, 1, 9]);
    extra_int4_byte.extend_from_slice(&(-1i32).to_be_bytes());
    extra_int4_byte.extend_from_slice(&(-1i16).to_be_bytes());

    let binary_cases: &[(&str, Vec<u8>, &str)] = &[
        ("bad signature", bad_sig, "22P04"),
        ("incomplete header", incomplete_header, "22P04"),
        ("critical flag", crit_flag, "22P04"),
        ("u32::MAX ext len", u32max_ext, "22P04"),
        ("wrong column count", wrong_cols, "22P04"),
        ("field_len == -2", neg_field_len, "22P04"),
        ("field_len == i32::MAX", huge_field_len, "22P04"),
        ("incomplete field length", incomplete_field_len, "22P04"),
        ("incomplete field value", incomplete_field_val, "22P04"),
        ("trailing after -1", trailing_after_trailer, "22P04"),
        ("5-byte int4", extra_int4_byte, "22P03"),
    ];

    for (label, payload, expected_state) in binary_cases {
        let msgs = run_copy_chunked(
            &mut session,
            "COPY h FROM STDIN WITH (FORMAT binary)",
            payload,
            7,
        );
        let err = msgs
            .iter()
            .find(|(t, _)| *t == b'E')
            .unwrap_or_else(|| panic!("{label}: expected ErrorResponse, got {msgs:?}"));
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some(*expected_state),
            "{label}: unexpected SQLSTATE"
        );
        assert_eq!(
            msgs.last().unwrap(),
            &(b'Z', vec![b'I']),
            "{label}: session must return ReadyForQuery Idle"
        );
    }

    // Hostile CSV cases + invalid option combinations.
    let csv_cases: &[(&str, &[u8], &str)] = &[
        ("unterminated quote", b"1,\"unterminated\n", "22P04"),
        ("extra column", b"1,ok,extra\n", "22P04"),
        ("missing column", b"1\n", "22P04"),
        ("bad int4", b"not_int,ok\n", "22P02"),
        ("invalid utf8", b"1,\xff\n", "22021"),
    ];
    for (label, payload, expected_state) in csv_cases {
        let msgs = run_copy_chunked(
            &mut session,
            "COPY h FROM STDIN WITH (FORMAT csv)",
            payload,
            3,
        );
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some(*expected_state),
            "{label}"
        );
        assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
    }

    let bad_options = [
        (
            "COPY h FROM STDIN WITH (FORMAT binary, DELIMITER ',')",
            "42601",
        ),
        ("COPY h FROM STDIN WITH (FORMAT binary, NULL 'x')", "42601"),
        (
            "COPY h FROM STDIN WITH (FORMAT binary, HEADER true)",
            "0A000",
        ),
        ("COPY h FROM STDIN WITH (FORMAT text, QUOTE '\"')", "0A000"),
        ("COPY h FROM STDIN WITH (FORMAT text, ESCAPE '\\')", "0A000"),
        (
            "COPY h FROM STDIN WITH (FORMAT csv, DELIMITER ',', QUOTE ',')",
            "22023",
        ),
        (
            "COPY h FROM STDIN WITH (FORMAT csv, DELIMITER 'ab')",
            "0A000",
        ),
        (
            "COPY h FROM STDIN WITH (FORMAT csv, FORCE_NULL 'a')",
            "0A000",
        ),
    ];
    for (sql, expected_state) in bad_options {
        let msgs = drive(&mut session, &query_msg(sql));
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some(expected_state),
            "{sql}"
        );
        assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
    }

    // Session remains healthy and table remains empty.
    let msgs = drive(&mut session, &query_msg("SELECT count(*) FROM h"));
    assert_eq!(data_rows(&msgs), vec![vec![Some("0".into())]]);
}

#[test]
fn copy_csv_and_binary_over_extended_protocol_with_byte_pacing() {
    let _guard = db_slot();
    let budget = Budget::new(Box::new(FixedLimit(32 * 1024)));
    let (_dir, mut session) = open_session(Some(Arc::clone(&budget)));
    let msgs = drive(
        &mut session,
        &query_msg("CREATE TABLE ext_t (id int, b text)"),
    );
    assert_eq!(command_tags(&msgs), vec!["CREATE TABLE"]);

    // Extended protocol CSV COPY (Parse + Bind + Execute + CopyData + Flush + CopyData + CopyDone + Sync).
    let mut wire_csv = Vec::new();
    let mut parse = b"\0COPY ext_t FROM STDIN WITH (FORMAT csv, HEADER true)\0\0\0".to_vec();
    wire_csv.extend(frontend(b'P', &parse));
    parse.clear();
    wire_csv.extend(frontend(b'B', b"\0\0\0\0\0\0\0\0"));
    let mut exec = b"\0".to_vec();
    exec.extend_from_slice(&0i32.to_be_bytes());
    wire_csv.extend(frontend(b'E', &exec));
    wire_csv.extend(copy_data_msg(b"id,b\n1,\"hello, csv\"\n"));
    wire_csv.extend(frontend(b'H', b""));
    wire_csv.extend(copy_data_msg(b"2,\"second\nrow\"\n"));
    wire_csv.extend(copy_done_msg());
    wire_csv.extend(frontend(b'S', b""));

    let msgs = drive_paced(&mut session, &wire_csv, Pace::Bytes);
    let copy_in = msgs.iter().find(|(t, _)| *t == b'G').unwrap();
    assert_eq!(copy_in.1, vec![0, 0, 2, 0, 0, 0, 0]);
    assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
    assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));

    // Extended protocol BINARY COPY.
    let mut wire_bin = Vec::new();
    wire_bin.extend(frontend(
        b'P',
        b"\0COPY ext_t FROM STDIN WITH (FORMAT binary)\0\0\0",
    ));
    wire_bin.extend(frontend(b'B', b"\0\0\0\0\0\0\0\0"));
    wire_bin.extend(frontend(b'E', &exec));
    let payload = encode_binary_copy(
        b"ext",
        &[vec![
            Some(3i32.to_be_bytes().to_vec()),
            Some(b"from_binary".to_vec()),
        ]],
    );
    for chunk in payload.chunks(3) {
        wire_bin.extend(copy_data_msg(chunk));
    }
    wire_bin.extend(copy_done_msg());
    // Close the unnamed prepared statement so only COPY leaks could remain in Use::Sessions.
    wire_bin.extend(frontend(b'C', b"S\0"));
    wire_bin.extend(frontend(b'S', b""));

    let msgs = drive_paced(&mut session, &wire_bin, Pace::Bytes);
    let copy_in = msgs.iter().find(|(t, _)| *t == b'G').unwrap();
    assert_eq!(copy_in.1, vec![1, 0, 2, 0, 1, 0, 1]);
    assert_eq!(command_tags(&msgs), vec!["COPY 1"]);
    assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
    assert_eq!(budget.held(Use::Sessions), 0);

    let msgs = drive(
        &mut session,
        &query_msg("SELECT id, b FROM ext_t ORDER BY id ASC LIMIT 100"),
    );
    assert_eq!(
        data_rows(&msgs),
        vec![
            vec![Some("1".into()), Some("hello, csv".into())],
            vec![Some("2".into()), Some("second\nrow".into())],
            vec![Some("3".into()), Some("from_binary".into())],
        ]
    );
}

#[test]
fn copy_pg19_csv_contract_marker_quoted_segments_mixed_eol_physical_line_and_text_delimiter() {
    let _guard = db_slot();
    let (_dir, mut session) = open_session(None);

    // 1. CSV `\.` is literal data, not EOF, under both 1-byte and full-buffer chunks.
    for (suffix, chunk_size) in [("one", 1usize), ("full", 4096usize)] {
        let tbl = format!("review_marker_{suffix}");
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg(&format!("CREATE TABLE {tbl} (v text)")),
            )),
            vec!["CREATE TABLE"]
        );
        let msgs = run_copy_chunked(
            &mut session,
            &format!("COPY {tbl} FROM STDIN WITH (FORMAT csv)"),
            b"before\n\\.\nafter\n",
            chunk_size,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 3"], "chunk={chunk_size}");
        let rows = data_rows(&drive(
            &mut session,
            &query_msg(&format!("SELECT v FROM {tbl}")),
        ));
        assert_eq!(
            rows,
            vec![
                vec![Some("before".into())],
                vec![Some("\\.".into())],
                vec![Some("after".into())],
            ],
            "chunk={chunk_size}"
        );
    }

    // 2. CSV quoted segments inside unquoted text and surrounding whitespace.
    for (suffix, chunk_size) in [("one", 1usize), ("full", 4096usize)] {
        let tbl = format!("review_quoted_{suffix}");
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg(&format!("CREATE TABLE {tbl} (v text)")),
            )),
            vec!["CREATE TABLE"]
        );
        let msgs = run_copy_chunked(
            &mut session,
            &format!("COPY {tbl} FROM STDIN WITH (FORMAT csv)"),
            b"pre\"mid,part\"post\n \"north\" \n",
            chunk_size,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 2"], "chunk={chunk_size}");
        let rows = data_rows(&drive(
            &mut session,
            &query_msg(&format!("SELECT v FROM {tbl}")),
        ));
        assert_eq!(
            rows,
            vec![
                vec![Some("premid,partpost".into())],
                vec![Some(" north ".into())],
            ],
            "chunk={chunk_size}"
        );
    }

    // 3. CSV rejects mixed unquoted line endings with 22P04 and commits zero rows.
    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("CREATE TABLE review_mixed_eol (v text)"),
        )),
        vec!["CREATE TABLE"]
    );
    for payload in [
        &b"first\r\nsecond\n"[..],
        &b"first\nsecond\r\n"[..],
        &b"first\r\nsecond\r"[..],
    ] {
        for chunk_size in [1, payload.len()] {
            let msgs = run_copy_chunked(
                &mut session,
                "COPY review_mixed_eol FROM STDIN WITH (FORMAT csv)",
                payload,
                chunk_size,
            );
            let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
            assert_eq!(
                error_field(&err.1, b'C').as_deref(),
                Some("22P04"),
                "payload={payload:?} chunk={chunk_size}"
            );
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
        }
    }
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM review_mixed_eol"),
        )),
        vec![vec![Some("0".into())]]
    );

    // 4. CSV CONTEXT line numbers track physical lines across embedded newlines.
    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("CREATE TABLE review_physical_line (v text, n int)"),
        )),
        vec!["CREATE TABLE"]
    );
    let phys_payload = b"v,n\n\"north\nsouth\",1\ninvalid,word\n";
    for chunk_size in [1, phys_payload.len()] {
        let msgs = run_copy_chunked(
            &mut session,
            "COPY review_physical_line FROM STDIN WITH (FORMAT csv, HEADER MATCH)",
            phys_payload,
            chunk_size,
        );
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some("22P02"),
            "chunk={chunk_size}"
        );
        assert_eq!(
            error_field(&err.1, b'W').as_deref(),
            Some("COPY review_physical_line, line 4, column n: \"word\""),
            "chunk={chunk_size}"
        );
    }
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM review_physical_line"),
        )),
        vec![vec![Some("0".into())]]
    );

    // 5. Text DELIMITER rejects lowercase/digit/backslash/dot with 22023; CSV accepts them.
    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("CREATE TABLE review_delim (v text)"),
        )),
        vec!["CREATE TABLE"]
    );
    for ch in ['a', 'z', '0', '9', '\\', '.'] {
        let msgs = drive(
            &mut session,
            &query_msg(&format!(
                "COPY review_delim FROM STDIN WITH (FORMAT text, DELIMITER '{ch}')"
            )),
        );
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("22023"), "{ch}");
        assert_eq!(
            error_field(&err.1, b'M').as_deref(),
            Some(format!("COPY delimiter cannot be \"{ch}\"").as_str()),
            "{ch}"
        );
    }
    let msgs = run_copy_chunked(
        &mut session,
        "COPY review_delim FROM STDIN WITH (FORMAT csv, DELIMITER 'a')",
        b"ok\n",
        1,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 1"]);

    // 6. Unquoted FORMAT CSV folds to lowercase and succeeds; quoted FORMAT 'CSV' refuses 22023.
    let msgs = run_copy_chunked(
        &mut session,
        "COPY review_delim FROM STDIN WITH (FORMAT CSV)",
        b"upper_unquoted\n",
        1,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 1"]);
    let msgs = drive(
        &mut session,
        &query_msg("COPY review_delim FROM STDIN WITH (FORMAT 'CSV')"),
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("22023"));
    assert_eq!(
        error_field(&err.1, b'M').as_deref(),
        Some("COPY format \"CSV\" not recognized")
    );
}

#[test]
fn copy_omitted_column_defaults_apply_in_text_csv_and_binary() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("defaults.db");

    {
        let eng = amphora_engine::Database::open_file(
            Arc::new(PlatformIO::new().unwrap()),
            path.to_str().unwrap(),
            Arc::new(PostgresDialect::new()),
        )
        .unwrap();
        let conn = eng
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap();
        conn.execute("CREATE TABLE def_t (v text, n int DEFAULT 7)")
            .unwrap();
        conn.execute("CREATE TABLE def_nn (v text, n int NOT NULL DEFAULT 7)")
            .unwrap();
    }

    let database = Database::open(
        path.to_str().unwrap(),
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    let executor = database
        .session(
            SessionRole {
                name: "ada",
                superuser: true,
            },
            "UTC",
            303,
        )
        .unwrap();
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 303,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(executor))));
    scram_login(&mut session);

    let bin_hello = encode_binary_copy(b"", &[vec![Some(b"bin_one".to_vec())]]);
    let bin_full = encode_binary_copy(b"", &[vec![Some(b"bin_full".to_vec())]]);

    for tbl in ["def_t", "def_nn"] {
        assert_eq!(
            command_tags(&run_copy_chunked(
                &mut session,
                &format!("COPY {tbl} (v) FROM STDIN WITH (FORMAT text)"),
                b"text_one\n",
                1,
            )),
            vec!["COPY 1"],
            "{tbl} text 1B"
        );
        assert_eq!(
            command_tags(&run_copy_chunked(
                &mut session,
                &format!("COPY {tbl} (v) FROM STDIN WITH (FORMAT text)"),
                b"text_full\n",
                64,
            )),
            vec!["COPY 1"],
            "{tbl} text full"
        );
        assert_eq!(
            command_tags(&run_copy_chunked(
                &mut session,
                &format!("COPY {tbl} (v) FROM STDIN WITH (FORMAT csv)"),
                b"csv_one\n",
                1,
            )),
            vec!["COPY 1"],
            "{tbl} csv 1B"
        );
        assert_eq!(
            command_tags(&run_copy_chunked(
                &mut session,
                &format!("COPY {tbl} (v) FROM STDIN WITH (FORMAT csv)"),
                b"csv_full\n",
                64,
            )),
            vec!["COPY 1"],
            "{tbl} csv full"
        );
        assert_eq!(
            command_tags(&run_copy_chunked(
                &mut session,
                &format!("COPY {tbl} (v) FROM STDIN WITH (FORMAT binary)"),
                &bin_hello,
                1,
            )),
            vec!["COPY 1"],
            "{tbl} binary 1B"
        );
        assert_eq!(
            command_tags(&run_copy_chunked(
                &mut session,
                &format!("COPY {tbl} (v) FROM STDIN WITH (FORMAT binary)"),
                &bin_full,
                bin_full.len(),
            )),
            vec!["COPY 1"],
            "{tbl} binary full"
        );

        let rows = data_rows(&drive(
            &mut session,
            &query_msg(&format!("SELECT v, n FROM {tbl} ORDER BY v ASC LIMIT 100")),
        ));
        assert_eq!(
            rows,
            vec![
                vec![Some("bin_full".into()), Some("7".into())],
                vec![Some("bin_one".into()), Some("7".into())],
                vec![Some("csv_full".into()), Some("7".into())],
                vec![Some("csv_one".into()), Some("7".into())],
                vec![Some("text_full".into()), Some("7".into())],
                vec![Some("text_one".into()), Some("7".into())],
            ],
            "{tbl}"
        );
    }

    // Explicitly supplying NULL for a NOT NULL DEFAULT column must still fail 23502.
    let msgs = run_copy_chunked(
        &mut session,
        "COPY def_nn (v, n) FROM STDIN WITH (FORMAT csv)",
        b"explicit_null,\n",
        1,
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23502"));
}

#[test]
fn copy_pg19_r3_contract_error_ordering_binary_eof_empty_match_options_and_newline_escape() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r3_contract.db");

    {
        let eng = amphora_engine::Database::open_file(
            Arc::new(PlatformIO::new().unwrap()),
            path.to_str().unwrap(),
            Arc::new(PostgresDialect::new()),
        )
        .unwrap();
        let conn = eng
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap();
        conn.execute("CREATE TABLE first_chk (v int CHECK (v > 0))")
            .unwrap();
        conn.execute("CREATE TABLE pk_order (v int PRIMARY KEY)")
            .unwrap();
    }

    let database = Database::open(
        path.to_str().unwrap(),
        amphora_engine::storage::versioned::memory::machine(),
    )
    .unwrap();
    let executor = database
        .session(
            SessionRole {
                name: "ada",
                superuser: true,
            },
            "UTC",
            404,
        )
        .unwrap();
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 404,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(executor))));
    scram_login(&mut session);

    // 1. first_check & first_check_text: earlier buffered row CHECK/UNIQUE violation always wins
    //    before a later row's parse error, identically in 1-byte and full-buffer chunking.
    for (fmt, payload) in [("csv", &b"-1\nword\n"[..]), ("text", &b"-1\nword\n"[..])] {
        for chunk_size in [1, payload.len()] {
            let msgs = run_copy_chunked(
                &mut session,
                &format!("COPY first_chk FROM STDIN WITH (FORMAT {fmt})"),
                payload,
                chunk_size,
            );
            let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
            assert_eq!(
                error_field(&err.1, b'C').as_deref(),
                Some("23514"),
                "first_check fmt={fmt} chunk={chunk_size}"
            );
            assert_eq!(
                error_field(&err.1, b'W').as_deref(),
                Some("COPY first_chk, line 1"),
                "first_check fmt={fmt} chunk={chunk_size}"
            );
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
        }
    }
    let multi_payload = b"2\n-1\nword\n";
    for chunk_size in [1, multi_payload.len()] {
        let msgs = run_copy_chunked(
            &mut session,
            "COPY first_chk FROM STDIN WITH (FORMAT csv)",
            multi_payload,
            chunk_size,
        );
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some("23514"),
            "row2 check before row3 parse chunk={chunk_size}"
        );
        assert_eq!(
            error_field(&err.1, b'W').as_deref(),
            Some("COPY first_chk, line 2"),
            "row2 check context chunk={chunk_size}"
        );
    }
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM first_chk")
        )),
        vec![vec![Some("0".into())]]
    );

    let pk_payload = b"1\n1\nword\n";
    for chunk_size in [1, pk_payload.len()] {
        let msgs = run_copy_chunked(
            &mut session,
            "COPY pk_order FROM STDIN WITH (FORMAT text)",
            pk_payload,
            chunk_size,
        );
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some("23505"),
            "duplicate before parse chunk={chunk_size}"
        );
        assert_eq!(
            error_field(&err.1, b'W').as_deref(),
            Some("COPY pk_order, line 2"),
            "duplicate before parse context chunk={chunk_size}"
        );
    }
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM pk_order")
        )),
        vec![vec![Some("0".into())]]
    );

    // 2. eof-between-rows & empty-binary-stream (plus complete-binary and truncated/trailing controls).
    let mut bin_header = BINARY_SIG.to_vec();
    bin_header.extend_from_slice(&0u32.to_be_bytes());
    bin_header.extend_from_slice(&0u32.to_be_bytes());
    let one_int: &[u8] = &[0x00, 0x01, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x07];
    let trailer: &[u8] = &[0xff, 0xff];

    let mut eof_between = bin_header.clone();
    eof_between.extend_from_slice(one_int);
    let mut complete_bin = eof_between.clone();
    complete_bin.extend_from_slice(trailer);

    for (suffix, chunk_size) in [("one", 1usize), ("full", 4096usize)] {
        let t_empty = format!("bin_empty_{suffix}");
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg(&format!("CREATE TABLE {t_empty} (v int)")),
            )),
            vec!["CREATE TABLE"]
        );
        let msgs = run_copy_chunked(
            &mut session,
            &format!("COPY {t_empty} FROM STDIN WITH (FORMAT binary)"),
            &bin_header,
            chunk_size,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 0"], "empty-binary {suffix}");
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg(&format!("SELECT v FROM {t_empty}"))
            )),
            Vec::<Vec<Option<String>>>::new()
        );

        let t_between = format!("bin_between_{suffix}");
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg(&format!("CREATE TABLE {t_between} (v int)")),
            )),
            vec!["CREATE TABLE"]
        );
        let msgs = run_copy_chunked(
            &mut session,
            &format!("COPY {t_between} FROM STDIN WITH (FORMAT binary)"),
            &eof_between,
            chunk_size,
        );
        assert_eq!(
            command_tags(&msgs),
            vec!["COPY 1"],
            "eof-between-rows {suffix}"
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg(&format!("SELECT v FROM {t_between}")),
            )),
            vec![vec![Some("7".into())]]
        );

        let t_complete = format!("bin_complete_{suffix}");
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg(&format!("CREATE TABLE {t_complete} (v int)")),
            )),
            vec!["CREATE TABLE"]
        );
        let msgs = run_copy_chunked(
            &mut session,
            &format!("COPY {t_complete} FROM STDIN WITH (FORMAT binary)"),
            &complete_bin,
            chunk_size,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 1"], "complete {suffix}");
    }

    // 1-byte EOF at TupleCount returns COPY 1 (PG19 CopyFromBinaryOneRow), while incomplete
    // header/field-length/field-value and trailing bytes after \xff\xff still fail 22P04.
    let mut short_count_row = eof_between;
    short_count_row.push(0xff);
    for (suffix, chunk_size) in [("one", 1usize), ("full", short_count_row.len())] {
        let t_short = format!("bin_short_{suffix}");
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg(&format!("CREATE TABLE {t_short} (v int)")),
            )),
            vec!["CREATE TABLE"]
        );
        let msgs = run_copy_chunked(
            &mut session,
            &format!("COPY {t_short} FROM STDIN WITH (FORMAT binary)"),
            &short_count_row,
            chunk_size,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 1"], "short-count {suffix}");
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg(&format!("SELECT v FROM {t_short}")),
            )),
            vec![vec![Some("7".into())]]
        );
    }

    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("CREATE TABLE bin_bad (v int)"),
        )),
        vec!["CREATE TABLE"]
    );
    let incomplete_hdr = bin_header[..14].to_vec();
    let mut incomplete_flen = bin_header.clone();
    incomplete_flen.extend_from_slice(&one_int[..5]);
    let mut incomplete_fval = bin_header;
    incomplete_fval.extend_from_slice(&one_int[..one_int.len() - 1]);
    let mut trailing_after_eof = complete_bin;
    trailing_after_eof.push(0x00);
    for (label, payload) in [
        ("incomplete header", incomplete_hdr),
        ("incomplete field length", incomplete_flen),
        ("incomplete field value", incomplete_fval),
        ("after trailer", trailing_after_eof),
    ] {
        for chunk_size in [1, payload.len()] {
            let msgs = run_copy_chunked(
                &mut session,
                "COPY bin_bad FROM STDIN WITH (FORMAT binary)",
                &payload,
                chunk_size,
            );
            let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
            assert_eq!(
                error_field(&err.1, b'C').as_deref(),
                Some("22P04"),
                "{label} chunk={chunk_size}"
            );
        }
    }
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM bin_bad")
        )),
        vec![vec![Some("0".into())]]
    );

    // 3. empty-match-csv & empty-match-text fail 22P04; empty-skip & header-only return COPY 0.
    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("CREATE TABLE hdr_t (v int, n int)"),
        )),
        vec!["CREATE TABLE"]
    );
    for fmt in ["csv", "text"] {
        let sql = format!("COPY hdr_t FROM STDIN WITH (FORMAT {fmt}, HEADER MATCH)");
        for send_empty_frame in [false, true] {
            let mut stream = query_msg(&sql);
            if send_empty_frame {
                stream.extend(copy_data_msg(b""));
            }
            stream.extend(copy_done_msg());
            let msgs = drive(&mut session, &stream);
            let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
            assert_eq!(
                error_field(&err.1, b'C').as_deref(),
                Some("22P04"),
                "empty-match-{fmt} empty_frame={send_empty_frame}"
            );
            assert_eq!(
                error_field(&err.1, b'W').as_deref(),
                Some("COPY hdr_t, line 1")
            );
        }
    }
    for chunk_size in [1, 16] {
        let msgs = run_copy_chunked(
            &mut session,
            "COPY hdr_t FROM STDIN WITH (FORMAT csv, HEADER true)",
            b"",
            chunk_size,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 0"]);

        let msgs = run_copy_chunked(
            &mut session,
            "COPY hdr_t FROM STDIN WITH (FORMAT csv, HEADER MATCH)",
            b"v,n\n",
            chunk_size,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 0"]);
    }
    let msgs = run_copy_chunked(
        &mut session,
        "COPY hdr_t FROM STDIN WITH (FORMAT csv, HEADER '2')",
        b"h1,h2\nh3,h4\n7,8\n",
        1,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 1"]);
    assert_eq!(
        data_rows(&drive(&mut session, &query_msg("SELECT v, n FROM hdr_t"))),
        vec![vec![Some("7".into()), Some("8".into())]]
    );

    // 4, 5, 7. binary-delimiter (42601), binary-null (42601), null-newline (22023),
    //          quoted-header-negative (22023).
    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("CREATE TABLE opt_t (v int)"),
        )),
        vec!["CREATE TABLE"]
    );
    let option_cases = [
        (
            "COPY opt_t FROM STDIN WITH (FORMAT binary, DELIMITER '|')",
            "42601",
        ),
        (
            "COPY opt_t FROM STDIN WITH (FORMAT binary, NULL 'NA')",
            "42601",
        ),
        (
            r"COPY opt_t FROM STDIN WITH (FORMAT csv, NULL E'\n')",
            "22023",
        ),
        (
            r"COPY opt_t FROM STDIN WITH (FORMAT text, NULL E'\r')",
            "22023",
        ),
        (
            "COPY opt_t FROM STDIN WITH (FORMAT csv, HEADER '-1')",
            "22023",
        ),
        (
            "COPY opt_t FROM STDIN WITH (FORMAT csv, HEADER ' -1 ')",
            "22023",
        ),
        (
            "COPY opt_t FROM STDIN WITH (FORMAT csv, HEADER '2.5')",
            "42601",
        ),
        (
            "COPY opt_t FROM STDIN WITH (FORMAT binary, HEADER '2')",
            "0A000",
        ),
    ];
    for (sql, expected_state) in option_cases {
        let msgs = drive(&mut session, &query_msg(sql));
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some(expected_state),
            "{sql}"
        );
        assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
    }

    // 6. escape-newline: ESCAPE E'\n' and ESCAPE E'\r' work for unquoted and quoted CSV values
    //    in both 1-byte and full-buffer chunking.
    for (suffix, chunk_size) in [("one", 1usize), ("full", 4096usize)] {
        let tbl = format!("esc_int_{suffix}");
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg(&format!("CREATE TABLE {tbl} (v int)")),
            )),
            vec!["CREATE TABLE"]
        );
        let msgs = run_copy_chunked(
            &mut session,
            &format!(r"COPY {tbl} FROM STDIN WITH (FORMAT csv, ESCAPE E'\n')"),
            b"7\n",
            chunk_size,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 1"], "escape-nl {suffix}");
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg(&format!("SELECT v FROM {tbl}"))
            )),
            vec![vec![Some("7".into())]]
        );

        let txt = format!("esc_txt_{suffix}");
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg(&format!("CREATE TABLE {txt} (v text)")),
            )),
            vec!["CREATE TABLE"]
        );
        let msgs = run_copy_chunked(
            &mut session,
            &format!(r"COPY {txt} FROM STDIN WITH (FORMAT csv, ESCAPE E'\n')"),
            b"\"a\n\"b\"\n",
            chunk_size,
        );
        assert_eq!(
            command_tags(&msgs),
            vec!["COPY 1"],
            "escape-nl quoted {suffix}"
        );
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg(&format!("SELECT v FROM {txt}"))
            )),
            vec![vec![Some("a\"b".into())]]
        );
    }
}

#[test]
fn copy_pg19_r4_quote_eol_header_skip_open_quote_short_count_eof_and_binary_default() {
    let _guard = db_slot();
    let budget = Budget::new(Box::new(FixedLimit(32 * 1024)));
    let (_dir, mut session) = open_session(Some(Arc::clone(&budget)));

    // 1. quote-is-cr and quote-is-lf fail 22P04 with 0 rows committed across 1B and full chunks.
    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("CREATE TABLE r4_quote_bad (v text)"),
        )),
        vec!["CREATE TABLE"]
    );
    for (opts, payloads) in [
        (
            r"FORMAT csv, QUOTE E'\r'",
            [&b"one\rtwo"[..], &b"one\r\ntwo\r\n"[..]],
        ),
        (
            r"FORMAT csv, QUOTE E'\n'",
            [&b"one\ntwo"[..], &b"one\ntwo\n"[..]],
        ),
    ] {
        for payload in payloads {
            for chunk_size in [1, payload.len()] {
                let msgs = run_copy_chunked(
                    &mut session,
                    &format!("COPY r4_quote_bad FROM STDIN WITH ({opts})"),
                    payload,
                    chunk_size,
                );
                let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap_or_else(|| {
                    panic!("opts={opts} payload={payload:?} chunk={chunk_size}: {msgs:?}")
                });
                assert_eq!(
                    error_field(&err.1, b'C').as_deref(),
                    Some("22P04"),
                    "opts={opts} payload={payload:?} chunk={chunk_size}"
                );
                assert_eq!(
                    error_field(&err.1, b'M').as_deref(),
                    Some("unterminated CSV quoted field"),
                    "opts={opts} payload={payload:?} chunk={chunk_size}"
                );
                assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
                assert_eq!(budget.held(Use::Sessions), 0);
            }
        }
    }
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM r4_quote_bad")
        )),
        vec![vec![Some("0".into())]]
    );

    // Positive controls: QUOTE E'\n' with CRLF records and QUOTE E'\r' with LF records succeed.
    for (name, opts, payload) in [
        (
            "lf_crlf",
            r"FORMAT csv, QUOTE E'\n'",
            &b"one\r\ntwo\r\n"[..],
        ),
        ("cr_lf", r"FORMAT csv, QUOTE E'\r'", &b"one\ntwo\n"[..]),
    ] {
        for (suffix, chunk_size) in [("one", 1usize), ("full", payload.len())] {
            let tbl = format!("r4_qok_{name}_{suffix}");
            assert_eq!(
                command_tags(&drive(
                    &mut session,
                    &query_msg(&format!("CREATE TABLE {tbl} (v text)")),
                )),
                vec!["CREATE TABLE"]
            );
            let msgs = run_copy_chunked(
                &mut session,
                &format!("COPY {tbl} FROM STDIN WITH ({opts})"),
                payload,
                chunk_size,
            );
            assert_eq!(command_tags(&msgs), vec!["COPY 2"], "{tbl}");
            assert_eq!(
                data_rows(&drive(
                    &mut session,
                    &query_msg(&format!("SELECT v FROM {tbl}"))
                )),
                vec![vec![Some("one".into())], vec![Some("two".into())]],
                "{tbl}"
            );
            assert_eq!(budget.held(Use::Sessions), 0);
        }
    }

    // 2. header-skip-open-quote: HEADER true / HEADER N returns COPY 0 on open quote at EOF;
    //    HEADER MATCH and post-header data lines still fail 22P04; physical lines stay exact.
    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("CREATE TABLE r4_hdr (v int)"),
        )),
        vec!["CREATE TABLE"]
    );
    for (opts, payload) in [
        ("FORMAT csv, HEADER true", &b"\"unclosed"[..]),
        ("FORMAT csv, HEADER true", &b"heading \"draft"[..]),
        ("FORMAT csv, HEADER '2'", &b"h1\nh2 \"draft"[..]),
        ("FORMAT csv, HEADER '3'", &b"h1 \"open"[..]),
    ] {
        for chunk_size in [1, payload.len()] {
            let msgs = run_copy_chunked(
                &mut session,
                &format!("COPY r4_hdr FROM STDIN WITH ({opts})"),
                payload,
                chunk_size,
            );
            assert_eq!(
                command_tags(&msgs),
                vec!["COPY 0"],
                "opts={opts} payload={payload:?} chunk={chunk_size}: {msgs:?}"
            );
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
            assert_eq!(budget.held(Use::Sessions), 0);
        }
    }
    for (opts, payload) in [
        ("FORMAT csv, HEADER MATCH", &b"\"unclosed"[..]),
        ("FORMAT csv, HEADER true", &b"h1\n\"unclosed"[..]),
    ] {
        for chunk_size in [1, payload.len()] {
            let msgs = run_copy_chunked(
                &mut session,
                &format!("COPY r4_hdr FROM STDIN WITH ({opts})"),
                payload,
                chunk_size,
            );
            let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
            assert_eq!(
                error_field(&err.1, b'C').as_deref(),
                Some("22P04"),
                "opts={opts} payload={payload:?} chunk={chunk_size}"
            );
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
        }
    }
    for chunk_size in [1, 32] {
        let msgs = run_copy_chunked(
            &mut session,
            "COPY r4_hdr FROM STDIN WITH (FORMAT csv, HEADER '2')",
            b"header\n\"two\nlines\"\nbad\n",
            chunk_size,
        );
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("22P02"));
        assert_eq!(
            error_field(&err.1, b'W').as_deref(),
            Some("COPY r4_hdr, line 4, column v: \"bad\"")
        );
    }
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM r4_hdr")
        )),
        vec![vec![Some("0".into())]]
    );

    // 3. short-count-at-eof: 1-byte EOF at binary TupleCount returns COPY 1 (or COPY 0 after header),
    //    while incomplete header/field-length/field-value and trailing after trailer still fail 22P04.
    let mut bin_header = BINARY_SIG.to_vec();
    bin_header.extend_from_slice(&0u32.to_be_bytes());
    bin_header.extend_from_slice(&0u32.to_be_bytes());
    let one_int: &[u8] = &[0x00, 0x01, 0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x00, 0x07];
    let trailer: &[u8] = &[0xff, 0xff];

    let mut short_after_row = bin_header.clone();
    short_after_row.extend_from_slice(one_int);
    short_after_row.push(0xff);

    let mut short_after_hdr = bin_header.clone();
    short_after_hdr.push(0x00);

    for (suffix, chunk_size) in [("one", 1usize), ("full", short_after_row.len())] {
        let tbl = format!("r4_bin_short_{suffix}");
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg(&format!("CREATE TABLE {tbl} (v int)")),
            )),
            vec!["CREATE TABLE"]
        );
        let msgs = run_copy_chunked(
            &mut session,
            &format!("COPY {tbl} FROM STDIN WITH (FORMAT binary)"),
            &short_after_row,
            chunk_size,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 1"], "{tbl}: {msgs:?}");
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg(&format!("SELECT v FROM {tbl}"))
            )),
            vec![vec![Some("7".into())]],
            "{tbl}"
        );
        assert_eq!(budget.held(Use::Sessions), 0);

        let msgs = run_copy_chunked(
            &mut session,
            &format!("COPY {tbl} FROM STDIN WITH (FORMAT binary)"),
            &short_after_hdr,
            chunk_size,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 0"], "{tbl} hdr-short");
        assert_eq!(budget.held(Use::Sessions), 0);
    }

    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("CREATE TABLE r4_bin_bad (v int)"),
        )),
        vec!["CREATE TABLE"]
    );
    let incomplete_header = bin_header[..14].to_vec();
    let mut incomplete_field_len = bin_header.clone();
    incomplete_field_len.extend_from_slice(&one_int[..5]);
    let mut incomplete_field_val = bin_header.clone();
    incomplete_field_val.extend_from_slice(&one_int[..one_int.len() - 1]);
    let mut byte_after_trailer = bin_header;
    byte_after_trailer.extend_from_slice(one_int);
    byte_after_trailer.extend_from_slice(trailer);
    byte_after_trailer.push(b'a');
    for (label, payload) in [
        ("incomplete-header", incomplete_header),
        ("incomplete-field-length", incomplete_field_len),
        ("incomplete-field-value", incomplete_field_val),
        ("byte-after-trailer", byte_after_trailer),
    ] {
        for chunk_size in [1, payload.len()] {
            let msgs = run_copy_chunked(
                &mut session,
                "COPY r4_bin_bad FROM STDIN WITH (FORMAT binary)",
                &payload,
                chunk_size,
            );
            let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
            assert_eq!(
                error_field(&err.1, b'C').as_deref(),
                Some("22P04"),
                "{label} chunk={chunk_size}"
            );
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
            assert_eq!(budget.held(Use::Sessions), 0);
        }
    }
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM r4_bin_bad")
        )),
        vec![vec![Some("0".into())]]
    );

    // 4. binary-default-option: FORMAT binary + DEFAULT returns 42601; non-binary DEFAULT returns 0A000.
    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("CREATE TABLE r4_opt (v int)"),
        )),
        vec!["CREATE TABLE"]
    );
    for (sql, expected_state) in [
        (
            "COPY r4_opt FROM STDIN WITH (FORMAT binary, DEFAULT 'D')",
            "42601",
        ),
        (
            "COPY r4_opt FROM STDIN WITH (DEFAULT 'D', FORMAT binary)",
            "42601",
        ),
        (
            "COPY r4_opt FROM STDIN WITH (FORMAT csv, DEFAULT 'D')",
            "0A000",
        ),
        (
            "COPY r4_opt FROM STDIN WITH (FORMAT text, DEFAULT 'D')",
            "0A000",
        ),
        (
            "COPY r4_opt FROM STDIN WITH (FORMAT csv, FORCE_NULL (v), DEFAULT 'D')",
            "0A000",
        ),
    ] {
        let msgs = drive(&mut session, &query_msg(sql));
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some(expected_state),
            "{sql}"
        );
        assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
    }
}

fn open_session_with_conn(
    path: &std::path::Path,
    budget: Option<Arc<Budget>>,
    foreign_keys: bool,
) -> (Arc<Connection>, Session) {
    let eng = amphora_engine::Database::open(
        Arc::new(PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(PostgresDialect::new()))
            .db_opts(DatabaseOpts::new().with_generated_columns(true)),
    )
    .unwrap();
    let conn = eng
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();
    if foreign_keys {
        conn.set_foreign_keys_enabled(true);
    }
    let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
    let executor = Executor::new(Arc::clone(&conn), "ada", zone, Box::new(system_clock));
    let executor = match budget {
        Some(budget) => executor.charged_to(budget),
        None => executor,
    };
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 505,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(executor))));
    scram_login(&mut session);
    (conn, session)
}

/// Requirement citations: `AC-T1.1.1`, `T-PG.11.1`.
#[test]
fn copy_bulk_fast_path_runs_for_text_csv_binary_and_persists_across_reopen() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bulk_fast_path.db");

    {
        let (conn, mut session) = open_session_with_conn(&path, None, false);

        // Plain eligible table created via PG wire protocol.
        let create_msgs = drive(
            &mut session,
            &query_msg("CREATE TABLE bulk_plain (id int, note text, n int8)"),
        );
        assert_eq!(
            command_tags(&create_msgs),
            vec!["CREATE TABLE"],
            "create_msgs={create_msgs:?}"
        );

        // Inline PG PRIMARY KEY + secondary UNIQUE + CHECK table (eligible on PostgresDialect).
        conn.execute(
            "CREATE TABLE bulk_pk (id int PRIMARY KEY, code text UNIQUE, amount int CHECK (amount > 0))",
        )
        .unwrap();

        // 1. TEXT COPY on bulk_plain (reordered columns, custom delimiter, NULL).
        let before = conn.bulk_insert_fast_path_runs();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY bulk_plain (note, id, n) FROM STDIN WITH (FORMAT text, DELIMITER '|', NULL 'NIL')",
            b"alpha|1|100\nbeta|2|NIL\ngamma|3|-50\n",
            4096,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 3"]);
        assert!(
            conn.bulk_insert_fast_path_runs() > before,
            "TEXT COPY must execute Connection::bulk_insert_rows fast path"
        );

        // 2. CSV COPY on bulk_plain (HEADER match, quoted comma, embedded newline).
        let before = conn.bulk_insert_fast_path_runs();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY bulk_plain FROM STDIN WITH (FORMAT csv, HEADER match)",
            b"id,note,n\n4,\"delta, one\",400\n5,\"eps\nilon\",500\n",
            4096,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
        assert!(
            conn.bulk_insert_fast_path_runs() > before,
            "CSV COPY must execute Connection::bulk_insert_rows fast path"
        );

        // 3. BINARY COPY on bulk_plain.
        let before = conn.bulk_insert_fast_path_runs();
        let bin_plain = encode_binary_copy(
            b"",
            &[
                vec![
                    Some(6i32.to_be_bytes().to_vec()),
                    Some(b"zeta".to_vec()),
                    Some(600i64.to_be_bytes().to_vec()),
                ],
                vec![Some(7i32.to_be_bytes().to_vec()), None, None],
            ],
        );
        let msgs = run_copy_chunked(
            &mut session,
            "COPY bulk_plain FROM STDIN WITH (FORMAT binary)",
            &bin_plain,
            4096,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
        assert!(
            conn.bulk_insert_fast_path_runs() > before,
            "BINARY COPY must execute Connection::bulk_insert_rows fast path"
        );

        // 4. TEXT, CSV, BINARY on bulk_pk (rowid-alias PK + secondary UNIQUE + CHECK).
        let before = conn.bulk_insert_fast_path_runs();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY bulk_pk FROM STDIN WITH (FORMAT text)",
            b"10\tc10\t100\n20\tc20\t200\n",
            4096,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
        assert!(
            conn.bulk_insert_fast_path_runs() > before,
            "TEXT COPY on PK+UNIQUE+CHECK table must execute fast path"
        );

        let before = conn.bulk_insert_fast_path_runs();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY bulk_pk FROM STDIN WITH (FORMAT csv)",
            b"30,c30,300\n40,c40,400\n",
            4096,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
        assert!(
            conn.bulk_insert_fast_path_runs() > before,
            "CSV COPY on PK+UNIQUE+CHECK table must execute fast path"
        );

        let before = conn.bulk_insert_fast_path_runs();
        let bin_pk = encode_binary_copy(
            b"",
            &[
                vec![
                    Some(50i32.to_be_bytes().to_vec()),
                    Some(b"c50".to_vec()),
                    Some(500i32.to_be_bytes().to_vec()),
                ],
                vec![
                    Some(60i32.to_be_bytes().to_vec()),
                    Some(b"c60".to_vec()),
                    Some(600i32.to_be_bytes().to_vec()),
                ],
            ],
        );
        let msgs = run_copy_chunked(
            &mut session,
            "COPY bulk_pk FROM STDIN WITH (FORMAT binary)",
            &bin_pk,
            4096,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
        assert!(
            conn.bulk_insert_fast_path_runs() > before,
            "BINARY COPY on PK+UNIQUE+CHECK table must execute fast path"
        );
    }

    // Reopen fresh from disk via Database::open to verify full durability across reopen.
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
            506,
        )
        .unwrap();
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 506,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(exec))));
    scram_login(&mut session);

    let plain_rows = data_rows(&drive(
        &mut session,
        &query_msg("SELECT id, note, n FROM bulk_plain ORDER BY id ASC LIMIT 100"),
    ));
    assert_eq!(
        plain_rows,
        vec![
            vec![Some("1".into()), Some("alpha".into()), Some("100".into())],
            vec![Some("2".into()), Some("beta".into()), None],
            vec![Some("3".into()), Some("gamma".into()), Some("-50".into())],
            vec![
                Some("4".into()),
                Some("delta, one".into()),
                Some("400".into())
            ],
            vec![
                Some("5".into()),
                Some("eps\nilon".into()),
                Some("500".into())
            ],
            vec![Some("6".into()), Some("zeta".into()), Some("600".into())],
            vec![Some("7".into()), None, None],
        ]
    );

    let pk_rows = data_rows(&drive(
        &mut session,
        &query_msg("SELECT id, code, amount FROM bulk_pk ORDER BY id ASC LIMIT 100"),
    ));
    assert_eq!(
        pk_rows,
        vec![
            vec![Some("10".into()), Some("c10".into()), Some("100".into())],
            vec![Some("20".into()), Some("c20".into()), Some("200".into())],
            vec![Some("30".into()), Some("c30".into()), Some("300".into())],
            vec![Some("40".into()), Some("c40".into()), Some("400".into())],
            vec![Some("50".into()), Some("c50".into()), Some("500".into())],
            vec![Some("60".into()), Some("c60".into()), Some("600".into())],
        ]
    );
}

/// Requirement citations: `AC-T1.1.1`, `AC-MB.1.2`, `T-PG.11.1`.
#[test]
fn copy_bulk_mid_wave_errors_exact_context_sqlstate_autocommit_and_explicit_begin() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bulk_errors.db");
    let budget = Budget::new(Box::new(FixedLimit(64 * 1024)));
    let (conn, mut session) = open_session_with_conn(&path, Some(Arc::clone(&budget)), true);

    conn.execute("CREATE TABLE parent_t (id int PRIMARY KEY)")
        .unwrap();
    conn.execute("INSERT INTO parent_t VALUES (1), (2), (3)")
        .unwrap();
    conn.execute(
        "CREATE TABLE child_fk (id int, pid int REFERENCES parent_t(id), amount int CHECK (amount > 0))",
    )
    .unwrap();
    conn.execute(
        "CREATE TABLE pk_t (id int PRIMARY KEY, u text UNIQUE, amount int CHECK (amount > 0))",
    )
    .unwrap();
    conn.execute("CREATE TABLE nn_def_t (id int, req int NOT NULL DEFAULT NULL)")
        .unwrap();
    conn.execute("CREATE TABLE conv_t (id int CHECK (id > 0), amt numeric)")
        .unwrap();
    conn.execute("CREATE TABLE arr_conv_t (id int CHECK (id > 0), tags _bpchar)")
        .unwrap();

    // Positive control: child_fk uses bulk_insert_rows fast path under FkCheckMode::PostBatch.
    let before_fk = conn.bulk_insert_fast_path_runs();
    let msgs = run_copy_chunked(
        &mut session,
        "COPY child_fk FROM STDIN WITH (FORMAT csv)",
        b"1,1,10\n2,2,20\n",
        4096,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
    assert!(
        conn.bulk_insert_fast_path_runs() > before_fk,
        "child FK table must execute bulk_insert_rows fast path under PostBatch"
    );
    assert_eq!(budget.held(Use::Sessions), 0);

    // 1. Mid-wave 23505 (UNIQUE) on fast-path pk_t in autocommit: waves span CopyData messages
    //    (RES-SCALE10 L2), so both messages' 5 rows are one wave. Its bulk insert refuses line 4's
    //    duplicate atomically, so no fast-path run completes; the row-by-row replay names line 4.
    let before = conn.bulk_insert_fast_path_runs();
    let mut s = query_msg("COPY pk_t FROM STDIN WITH (FORMAT csv)");
    s.extend(copy_data_msg(b"1,u1,10\n2,u2,20\n"));
    s.extend(copy_data_msg(b"3,u3,30\n1,u4,40\n4,u5,50\n"));
    s.extend(copy_done_msg());
    let msgs = drive(&mut session, &s);
    assert_eq!(conn.bulk_insert_fast_path_runs(), before);
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23505"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY pk_t, line 4")
    );
    assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
    assert_eq!(budget.held(Use::Sessions), 0);
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM pk_t")
        )),
        vec![vec![Some("0".into())]]
    );

    // 1b. Mid-wave 23505 inside explicit BEGIN colliding with prior INSERT -> exact context,
    //     25P02 on next command, and full rollback of prior INSERT + wave 1.
    drive(&mut session, &query_msg("BEGIN"));
    assert_eq!(
        command_tags(&drive(
            &mut session,
            &query_msg("INSERT INTO pk_t (id, u, amount) VALUES (99, 'prior', 5)"),
        )),
        vec!["INSERT 0 1"]
    );
    let mut s = query_msg("COPY pk_t FROM STDIN WITH (FORMAT csv)");
    s.extend(copy_data_msg(b"1,u1,10\n2,u2,20\n"));
    s.extend(copy_data_msg(b"3,u3,30\n99,u99,40\n"));
    s.extend(copy_done_msg());
    let msgs = drive(&mut session, &s);
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23505"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY pk_t, line 4")
    );
    assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'E']));
    let aborted = drive(&mut session, &query_msg("SELECT 1"));
    let abort_err = aborted.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&abort_err.1, b'C').as_deref(), Some("25P02"));
    drive(&mut session, &query_msg("ROLLBACK"));
    assert_eq!(budget.held(Use::Sessions), 0);
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM pk_t")
        )),
        vec![vec![Some("0".into())]]
    );

    // 1c. Cross-wave 23505 in autocommit: 8,192 distinct rows stage past the 64 KiB budget, so
    //     wave 1 flushes on the fast path before the last of them; line 8,193 repeats wave 1's
    //     first key from a later wave. The autocommit rolls back every flushed wave.
    let before_1c = conn.bulk_insert_fast_path_runs();
    let mut payload = Vec::new();
    for id in 1..=8192_u32 {
        payload.extend_from_slice(format!("{id},u{id},{id}\n").as_bytes());
    }
    payload.extend_from_slice(b"1,dup1,1\n");
    let msgs = run_copy_chunked(
        &mut session,
        "COPY pk_t FROM STDIN WITH (FORMAT csv)",
        &payload,
        4096,
    );
    assert!(
        conn.bulk_insert_fast_path_runs() > before_1c,
        "wave 1 must complete a fast-path run before the colliding wave"
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23505"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY pk_t, line 8193")
    );
    assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
    assert_eq!(budget.held(Use::Sessions), 0);
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM pk_t")
        )),
        vec![vec![Some("0".into())]]
    );

    // 2. Mid-wave 23502 (NOT NULL) caught inside engine bulk_insert_rows (omitted NOT NULL
    //    DEFAULT NULL) in both autocommit and explicit BEGIN.
    let msgs = run_copy_chunked(
        &mut session,
        "COPY nn_def_t (id) FROM STDIN WITH (FORMAT csv)",
        b"1\n2\n",
        4096,
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23502"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY nn_def_t, line 1")
    );
    assert_eq!(budget.held(Use::Sessions), 0);

    drive(&mut session, &query_msg("BEGIN"));
    drive(
        &mut session,
        &query_msg("INSERT INTO nn_def_t (id, req) VALUES (10, 100)"),
    );
    let msgs = run_copy_chunked(
        &mut session,
        "COPY nn_def_t (id) FROM STDIN WITH (FORMAT csv)",
        b"1\n2\n",
        4096,
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23502"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY nn_def_t, line 1")
    );
    assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'E']));
    let aborted = drive(&mut session, &query_msg("SELECT 1"));
    assert_eq!(
        error_field(&aborted.iter().find(|(t, _)| *t == b'E').unwrap().1, b'C').as_deref(),
        Some("25P02")
    );
    drive(&mut session, &query_msg("ROLLBACK"));
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM nn_def_t")
        )),
        vec![vec![Some("0".into())]]
    );

    // 3. Mid-wave 23514 (CHECK) on fast-path pk_t in both autocommit and explicit BEGIN.
    for explicit in [false, true] {
        if explicit {
            drive(&mut session, &query_msg("BEGIN"));
            drive(
                &mut session,
                &query_msg("INSERT INTO pk_t (id, u, amount) VALUES (50, 'seed', 5)"),
            );
        }
        let mut s = query_msg("COPY pk_t FROM STDIN WITH (FORMAT csv)");
        s.extend(copy_data_msg(b"1,a1,10\n2,a2,20\n"));
        s.extend(copy_data_msg(b"3,a3,30\n4,a4,-7\n5,a5,50\n"));
        s.extend(copy_done_msg());
        let msgs = drive(&mut session, &s);
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23514"));
        assert_eq!(
            error_field(&err.1, b'W').as_deref(),
            Some("COPY pk_t, line 4")
        );
        if explicit {
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'E']));
            let aborted = drive(&mut session, &query_msg("SELECT 1"));
            assert_eq!(
                error_field(&aborted.iter().find(|(t, _)| *t == b'E').unwrap().1, b'C').as_deref(),
                Some("25P02")
            );
            drive(&mut session, &query_msg("ROLLBACK"));
        } else {
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
        }
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT count(*) FROM pk_t")
            )),
            vec![vec![Some("0".into())]]
        );
    }

    // 4. Mid-wave 23503 (FK) on fast-path child_fk in both autocommit and explicit BEGIN.
    for explicit in [false, true] {
        if explicit {
            drive(&mut session, &query_msg("BEGIN"));
            drive(
                &mut session,
                &query_msg("INSERT INTO child_fk (id, pid, amount) VALUES (90, 1, 5)"),
            );
        }
        let mut s = query_msg("COPY child_fk FROM STDIN WITH (FORMAT csv)");
        s.extend(copy_data_msg(b"10,1,10\n11,2,20\n"));
        s.extend(copy_data_msg(b"12,999,30\n13,3,40\n"));
        s.extend(copy_done_msg());
        let msgs = drive(&mut session, &s);
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some("23503"),
            "explicit={explicit}"
        );
        assert_eq!(
            error_field(&err.1, b'W').as_deref(),
            Some("COPY child_fk, line 3"),
            "explicit={explicit}"
        );
        if explicit {
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'E']));
            let aborted = drive(&mut session, &query_msg("SELECT 1"));
            assert_eq!(
                error_field(&aborted.iter().find(|(t, _)| *t == b'E').unwrap().1, b'C').as_deref(),
                Some("25P02")
            );
            drive(&mut session, &query_msg("ROLLBACK"));
        } else {
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
        }
        assert_eq!(budget.held(Use::Sessions), 0);
        // Only the original 2 committed positive-control rows remain.
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT count(*) FROM child_fk")
            )),
            vec![vec![Some("2".into())]]
        );
    }

    // 5. Row-1 constraint error BEFORE Row-2 `to_engine` type-conversion error (numeric -> 0A000)
    //    in one CopyData frame (both autocommit and explicit BEGIN).
    for explicit in [false, true] {
        if explicit {
            drive(&mut session, &query_msg("BEGIN"));
            assert_eq!(
                command_tags(&drive(
                    &mut session,
                    &query_msg("INSERT INTO conv_t (id) VALUES (1)"),
                )),
                vec!["INSERT 0 1"]
            );
        }
        let msgs = run_copy_chunked(
            &mut session,
            "COPY conv_t FROM STDIN WITH (FORMAT text)",
            b"-5\t\\N\n10\t1.23\n",
            4096,
        );
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some("23514"),
            "row 1 CHECK must fire before row 2 to_engine conversion error (explicit={explicit})"
        );
        assert_eq!(
            error_field(&err.1, b'W').as_deref(),
            Some("COPY conv_t, line 1")
        );
        if explicit {
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'E']));
            let aborted = drive(&mut session, &query_msg("SELECT 1"));
            assert_eq!(
                error_field(&aborted.iter().find(|(t, _)| *t == b'E').unwrap().1, b'C').as_deref(),
                Some("25P02")
            );
            drive(&mut session, &query_msg("ROLLBACK"));
        }
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT count(*) FROM conv_t")
            )),
            vec![vec![Some("0".into())]]
        );
    }

    // 5b. Positive control: valid Row 1 + Row 2 input conversion error fails with 0A000 at
    //     line 2, column amt and rolls back Row 1.
    let msgs = run_copy_chunked(
        &mut session,
        "COPY conv_t FROM STDIN WITH (FORMAT text)",
        b"5\t\\N\n10\t1.23\n",
        4096,
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("0A000"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY conv_t, line 2, column amt: \"1.23\"")
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM conv_t")
        )),
        vec![vec![Some("0".into())]]
    );

    // 5c. True `to_engine` conversion error (`bpchar[]` parses cleanly in `pg-analysis::input`
    //     then fails inside `to_engine`): Row-1 CHECK still beats Row-2 `to_engine` error, and
    //     valid Row 1 + Row-2 `to_engine` error reports `COPY arr_conv_t, line 2` and rolls back.
    for explicit in [false, true] {
        if explicit {
            drive(&mut session, &query_msg("BEGIN"));
            assert_eq!(
                command_tags(&drive(
                    &mut session,
                    &query_msg("INSERT INTO arr_conv_t (id) VALUES (1)"),
                )),
                vec!["INSERT 0 1"]
            );
        }
        let msgs = run_copy_chunked(
            &mut session,
            "COPY arr_conv_t FROM STDIN WITH (FORMAT text)",
            b"-5\t\\N\n10\t{ab}\n",
            4096,
        );
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some("23514"),
            "row 1 CHECK must beat row 2 to_engine error (explicit={explicit})"
        );
        assert_eq!(
            error_field(&err.1, b'W').as_deref(),
            Some("COPY arr_conv_t, line 1")
        );
        if explicit {
            assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'E']));
            let aborted = drive(&mut session, &query_msg("SELECT 1"));
            assert_eq!(
                error_field(&aborted.iter().find(|(t, _)| *t == b'E').unwrap().1, b'C').as_deref(),
                Some("25P02")
            );
            drive(&mut session, &query_msg("ROLLBACK"));
        }
        assert_eq!(budget.held(Use::Sessions), 0);
    }
    let msgs = run_copy_chunked(
        &mut session,
        "COPY arr_conv_t FROM STDIN WITH (FORMAT text)",
        b"5\t\\N\n10\t{ab}\n",
        4096,
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("0A000"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY arr_conv_t, line 2")
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM arr_conv_t")
        )),
        vec![vec![Some("0".into())]]
    );

    // 5d. Explicit BEGIN: Row-1 UNIQUE dup against prior INSERT beats Row-2 parse error (22P02).
    drive(&mut session, &query_msg("BEGIN"));
    drive(
        &mut session,
        &query_msg("INSERT INTO pk_t (id, u, amount) VALUES (7, 'orig', 5)"),
    );
    let msgs = run_copy_chunked(
        &mut session,
        "COPY pk_t FROM STDIN WITH (FORMAT csv)",
        b"7,dup,5\nnot_an_int,bad,5\n",
        4096,
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23505"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY pk_t, line 1")
    );
    assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'E']));
    drive(&mut session, &query_msg("ROLLBACK"));
    assert_eq!(budget.held(Use::Sessions), 0);

    // 6. Explicit BEGIN + INSERT + fast-path COPY + SELECT visible in-tx, rolled back cleanly on ROLLBACK.
    drive(&mut session, &query_msg("BEGIN"));
    drive(
        &mut session,
        &query_msg("INSERT INTO pk_t (id, u, amount) VALUES (1, 'a', 10)"),
    );
    let before = conn.bulk_insert_fast_path_runs();
    let msgs = run_copy_chunked(
        &mut session,
        "COPY pk_t FROM STDIN WITH (FORMAT csv)",
        b"2,b,20\n3,c,30\n",
        4096,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
    assert!(conn.bulk_insert_fast_path_runs() > before);
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM pk_t")
        )),
        vec![vec![Some("3".into())]]
    );
    drive(&mut session, &query_msg("ROLLBACK"));
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM pk_t")
        )),
        vec![vec![Some("0".into())]]
    );
}

/// Requirement citations: `AC-T1.1.1`, `T-PG.11.1`.
#[test]
fn copy_ineligible_tables_fall_back_to_copy_insert_cleanly() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ineligible.db");
    let (conn, mut session) = open_session_with_conn(&path, None, true);

    // 1. Triggers (AFTER INSERT audit + BEFORE INSERT RAISE(IGNORE)).
    conn.execute("CREATE TABLE trig_t (id int, val text)")
        .unwrap();
    conn.execute("CREATE TABLE trig_audit (copied_id int)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER skip_neg BEFORE INSERT ON trig_t WHEN NEW.id < 0 BEGIN SELECT RAISE(IGNORE); END",
    )
    .unwrap();
    conn.execute(
        "CREATE TRIGGER log_ins AFTER INSERT ON trig_t BEGIN INSERT INTO trig_audit VALUES (NEW.id); END",
    )
    .unwrap();

    let runs_before = conn.bulk_insert_fast_path_runs();
    let msgs = run_copy_chunked(
        &mut session,
        "COPY trig_t FROM STDIN WITH (FORMAT csv)",
        b"1,ok1\n-5,skipped\n2,ok2\n",
        4096,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
    assert_eq!(
        conn.bulk_insert_fast_path_runs(),
        runs_before,
        "trigger table must fall back to copy_insert"
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT id, val FROM trig_t ORDER BY id ASC LIMIT 10")
        )),
        vec![
            vec![Some("1".into()), Some("ok1".into())],
            vec![Some("2".into()), Some("ok2".into())],
        ]
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT copied_id FROM trig_audit ORDER BY copied_id ASC LIMIT 10")
        )),
        vec![vec![Some("1".into())], vec![Some("2".into())]]
    );

    // 2. GENERATED ALWAYS AS (...) VIRTUAL column.
    conn.execute("CREATE TABLE gen_t (a int, b int GENERATED ALWAYS AS (a * 2) VIRTUAL)")
        .unwrap();
    let runs_before = conn.bulk_insert_fast_path_runs();
    let msgs = run_copy_chunked(
        &mut session,
        "COPY gen_t (a) FROM STDIN WITH (FORMAT csv)",
        b"1\n2\n3\n",
        4096,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 3"]);
    assert_eq!(
        conn.bulk_insert_fast_path_runs(),
        runs_before,
        "GENERATED column table must fall back to copy_insert"
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT a, b FROM gen_t ORDER BY a ASC LIMIT 10")
        )),
        vec![
            vec![Some("1".into()), Some("2".into())],
            vec![Some("2".into()), Some("4".into())],
            vec![Some("3".into()), Some("6".into())],
        ]
    );

    // 3. ON CONFLICT IGNORE clause on PK.
    conn.execute("CREATE TABLE ign_t (id int PRIMARY KEY ON CONFLICT IGNORE, val text)")
        .unwrap();
    let runs_before = conn.bulk_insert_fast_path_runs();
    let msgs = run_copy_chunked(
        &mut session,
        "COPY ign_t FROM STDIN WITH (FORMAT csv)",
        b"1,first\n1,ignored\n2,second\n",
        4096,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
    assert_eq!(
        conn.bulk_insert_fast_path_runs(),
        runs_before,
        "ON CONFLICT IGNORE table must fall back to copy_insert"
    );
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT id, val FROM ign_t ORDER BY id ASC LIMIT 10")
        )),
        vec![
            vec![Some("1".into()), Some("first".into())],
            vec![Some("2".into()), Some("second".into())],
        ]
    );

    // 4. Self-referencing FK table falls back cleanly and enforces 23503.
    conn.execute("CREATE TABLE self_fk (id int PRIMARY KEY, parent_id int REFERENCES self_fk(id))")
        .unwrap();
    let runs_before = conn.bulk_insert_fast_path_runs();
    let msgs = run_copy_chunked(
        &mut session,
        "COPY self_fk FROM STDIN WITH (FORMAT csv)",
        b"1,\n2,1\n",
        4096,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
    assert_eq!(
        conn.bulk_insert_fast_path_runs(),
        runs_before,
        "self-referencing FK table must fall back to copy_insert"
    );
    let bad_fk = run_copy_chunked(
        &mut session,
        "COPY self_fk FROM STDIN WITH (FORMAT csv)",
        b"3,999\n",
        4096,
    );
    let err = bad_fk.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23503"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY self_fk, line 1")
    );

    // 5. Custom schema-qualified COPY is cleanly refused (0A000) without touching bulk fast path.
    let runs_before = conn.bulk_insert_fast_path_runs();
    let msgs = drive(
        &mut session,
        &query_msg("COPY custom_schema.trig_t FROM STDIN WITH (FORMAT csv)"),
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("0A000"));
    assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
    assert_eq!(conn.bulk_insert_fast_path_runs(), runs_before);
}

/// Requirement citations: `AC-T1.1.1`, `AC-MB.1.2`, `T-PG.11.1`.
#[test]
fn copy_tight_memory_budget_multi_wave_bulk_insert_and_zero_leaks() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tight_bulk_budget.db");
    // Tight 24 KiB session budget forces multiple mid-chunk waves.
    let budget = Budget::new(Box::new(FixedLimit(24 * 1024)));
    let (conn, mut session) = open_session_with_conn(&path, Some(Arc::clone(&budget)), false);

    conn.execute("CREATE TABLE mb_waves (id int, pad text, amount int CHECK (amount > 0))")
        .unwrap();

    // 1. Single CopyData frame (600 CSV rows, ~14 KiB raw) forces >= 3 bulk_insert_rows waves.
    let mut csv_chunk = String::new();
    for i in 1..=600 {
        csv_chunk.push_str(&format!("{i},row_{i:04}_payload,10\n"));
    }
    assert!(csv_chunk.len() < 16 * 1024);
    let before = conn.bulk_insert_fast_path_runs();
    let msgs = run_copy_chunked(
        &mut session,
        "COPY mb_waves FROM STDIN WITH (FORMAT csv)",
        csv_chunk.as_bytes(),
        csv_chunk.len(),
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 600"]);
    let runs_after_csv = conn.bulk_insert_fast_path_runs();
    assert!(
        runs_after_csv >= before + 3,
        "tight budget must force multiple bulk_insert_rows waves (before={before}, after={runs_after_csv})"
    );
    assert_eq!(budget.held(Use::Sessions), 0);

    // 2. Single CopyData frame (400 TEXT rows) forces >= 3 bulk_insert_rows waves.
    let mut text_chunk = String::new();
    for i in 601..=1000 {
        text_chunk.push_str(&format!("{i}\ttxt_{i:04}_payload\t20\n"));
    }
    assert!(text_chunk.len() < 16 * 1024);
    let before = conn.bulk_insert_fast_path_runs();
    let msgs = run_copy_chunked(
        &mut session,
        "COPY mb_waves FROM STDIN WITH (FORMAT text)",
        text_chunk.as_bytes(),
        text_chunk.len(),
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 400"]);
    assert!(
        conn.bulk_insert_fast_path_runs() >= before + 3,
        "tight budget must force multiple bulk_insert_rows TEXT waves"
    );
    assert_eq!(budget.held(Use::Sessions), 0);

    // 3. Multi-wave BINARY COPY under tight budget.
    let bin_tuples: Vec<Vec<Option<Vec<u8>>>> = (1001..=1300)
        .map(|i: i32| {
            vec![
                Some(i.to_be_bytes().to_vec()),
                Some(format!("bin_{i:04}_payload").into_bytes()),
                Some(30i32.to_be_bytes().to_vec()),
            ]
        })
        .collect();
    let bin_payload = encode_binary_copy(b"", &bin_tuples);
    let before = conn.bulk_insert_fast_path_runs();
    let msgs = run_copy_chunked(
        &mut session,
        "COPY mb_waves FROM STDIN WITH (FORMAT binary)",
        &bin_payload,
        8192,
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 300"]);
    assert!(
        conn.bulk_insert_fast_path_runs() >= before + 3,
        "tight budget must force multiple bulk_insert_rows BINARY waves"
    );
    assert_eq!(budget.held(Use::Sessions), 0);

    // 4. Multi-wave CopyFail releases all charges and rolls back all waves.
    let mut fail_stream = query_msg("COPY mb_waves FROM STDIN WITH (FORMAT csv)");
    fail_stream.extend(copy_data_msg(csv_chunk.as_bytes()));
    fail_stream.extend(copy_fail_msg("abort after bulk waves"));
    let msgs = drive(&mut session, &fail_stream);
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("57014"));
    assert_eq!(budget.held(Use::Sessions), 0);

    // 5. Multi-wave mid-stream CHECK violation rolls back earlier bulk waves & leaks 0 bytes.
    let mut bad_chunk = String::new();
    for i in 1..=350 {
        let amt = if i == 300 { -1 } else { 5 };
        bad_chunk.push_str(&format!("{i},chk_{i:04}_payload,{amt}\n"));
    }
    let msgs = run_copy_chunked(
        &mut session,
        "COPY mb_waves FROM STDIN WITH (FORMAT csv)",
        bad_chunk.as_bytes(),
        bad_chunk.len(),
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23514"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY mb_waves, line 300")
    );
    assert_eq!(budget.held(Use::Sessions), 0);

    // 6. Single huge row whose buffered + direct_flat > remaining budget while buffered <= budget
    //    succeeds cleanly via single-row copy_insert with zero leaked budget bytes.
    let huge_pad = "H".repeat(9 * 1024);
    let huge_row = format!("9999,{huge_pad},1\n");
    let msgs = run_copy_chunked(
        &mut session,
        "COPY mb_waves FROM STDIN WITH (FORMAT csv)",
        huge_row.as_bytes(),
        huge_row.len(),
    );
    assert_eq!(command_tags(&msgs), vec!["COPY 1"]);
    assert_eq!(budget.held(Use::Sessions), 0);

    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM mb_waves")
        )),
        vec![vec![Some("1301".into())]]
    );
}

/// Requirement citations: `AC-T1.1.1`, `T-PG.11.1`.
#[test]
fn copy_freeze_executes_bulk_insert_fast_path_and_persists_across_reopen() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("freeze_bulk.db");

    {
        let (conn, mut session) = open_session_with_conn(&path, None, false);

        // Create and load with FREEZE in TEXT, CSV, and BINARY in the creating transaction.
        drive(&mut session, &query_msg("BEGIN"));
        assert_eq!(
            command_tags(&drive(
                &mut session,
                &query_msg("CREATE TABLE frz_bulk (id int, note text)"),
            )),
            vec!["CREATE TABLE"]
        );

        let before = conn.bulk_insert_fast_path_runs();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY frz_bulk FROM STDIN WITH (FORMAT text, FREEZE on)",
            b"1\ttext_frz\n2\ttext_frz2\n",
            4096,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
        assert!(
            conn.bulk_insert_fast_path_runs() > before,
            "COPY FREEZE TEXT must execute bulk_insert_rows fast path"
        );

        let before = conn.bulk_insert_fast_path_runs();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY frz_bulk FROM STDIN WITH (FORMAT csv, FREEZE on)",
            b"3,csv_frz\n4,csv_frz2\n",
            4096,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
        assert!(
            conn.bulk_insert_fast_path_runs() > before,
            "COPY FREEZE CSV must execute bulk_insert_rows fast path"
        );

        let before = conn.bulk_insert_fast_path_runs();
        let bin = encode_binary_copy(
            b"",
            &[vec![
                Some(5i32.to_be_bytes().to_vec()),
                Some(b"bin_frz".to_vec()),
            ]],
        );
        let msgs = run_copy_chunked(
            &mut session,
            "COPY frz_bulk FROM STDIN WITH (FORMAT binary, FREEZE on)",
            &bin,
            4096,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 1"]);
        assert!(
            conn.bulk_insert_fast_path_runs() > before,
            "COPY FREEZE BINARY must execute bulk_insert_rows fast path"
        );
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("COMMIT"))),
            vec!["COMMIT"]
        );
    }

    // Reopen fresh from disk and verify all frozen rows persisted durably.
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
            507,
        )
        .unwrap();
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 507,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(exec))));
    scram_login(&mut session);

    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT id, note FROM frz_bulk ORDER BY id ASC LIMIT 100"),
        )),
        vec![
            vec![Some("1".into()), Some("text_frz".into())],
            vec![Some("2".into()), Some("text_frz2".into())],
            vec![Some("3".into()), Some("csv_frz".into())],
            vec![Some("4".into()), Some("csv_frz2".into())],
            vec![Some("5".into()), Some("bin_frz".into())],
        ]
    );
}

mod counting_alloc {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    pub struct Counting;

    static CUR: AtomicUsize = AtomicUsize::new(0);
    static PEAK: AtomicUsize = AtomicUsize::new(0);

    fn grow(n: usize) {
        let cur = CUR.fetch_add(n, Relaxed) + n;
        PEAK.fetch_max(cur, Relaxed);
    }

    // SAFETY: delegates every allocation call directly to `System` with the caller's layout and
    // updates only lock-free atomic counters, never allocating or panicking.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            // SAFETY: caller upholds `GlobalAlloc::alloc`'s layout preconditions.
            let ptr = unsafe { System.alloc(layout) };
            if !ptr.is_null() {
                grow(layout.size());
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            // SAFETY: `ptr` was allocated by `System` with `layout`.
            unsafe { System.dealloc(ptr, layout) };
            CUR.fetch_sub(layout.size(), Relaxed);
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            // SAFETY: `ptr` was allocated by `System` with `layout`, and `new_size` is valid.
            let next = unsafe { System.realloc(ptr, layout, new_size) };
            if !next.is_null() {
                if new_size >= layout.size() {
                    grow(new_size - layout.size());
                } else {
                    CUR.fetch_sub(layout.size() - new_size, Relaxed);
                }
            }
            next
        }
    }

    #[global_allocator]
    static ALLOC: Counting = Counting;

    pub fn reset_peak() -> usize {
        let cur = CUR.load(Relaxed);
        PEAK.store(cur, Relaxed);
        cur
    }

    pub fn peak() -> usize {
        PEAK.load(Relaxed)
    }

    pub fn cur() -> usize {
        CUR.load(Relaxed)
    }
}

fn build_copy_stream(sql: &str, payload: &[u8], chunk_size: usize) -> Vec<u8> {
    let mut stream = query_msg(sql);
    for chunk in payload.chunks(chunk_size.max(1)) {
        stream.extend(copy_data_msg(chunk));
    }
    stream.extend(copy_done_msg());
    stream
}

/// Requirement citations: `AC-T1.1.1`, `AC-MB.1.2`, `T-PG.11.1`.
#[test]
fn copy_bulk_wide_table_and_indexed_defaults_stay_within_memory_budget() {
    let _guard = db_slot();

    // 1. Wide 40-column table, COPY supplies only 2 columns (60,000 rows, 4 MiB session budget),
    //    matching `repro_budget_overshoot.sh` (`m5`). Both the end-to-end wire helper measurement
    //    and a pure server-side measurement (pre-built wire stream) must keep peak transient heap
    //    strictly within the session Memory::Budget while still executing the bulk fast path.
    {
        let dir = tempfile::tempdir().unwrap();
        let limit: u64 = 4 * 1024 * 1024;
        let budget = Budget::new(Box::new(FixedLimit(limit)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join("wide_budget.db"),
            Some(Arc::clone(&budget)),
            false,
        );
        let cols: Vec<String> = (0..40).map(|i| format!("c{i} int")).collect();
        conn.execute(format!("CREATE TABLE w ({})", cols.join(", ")))
            .unwrap();

        let n = 60_000usize;
        let mut payload = Vec::new();
        for i in 0..n {
            payload.extend_from_slice(format!("{i}\t{}\n", i * 7).as_bytes());
        }

        let before_runs = conn.bulk_insert_fast_path_runs();
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        let base = counting_alloc::reset_peak();
        let msgs = run_copy_chunked(&mut session, "COPY w (c0, c1) FROM STDIN", &payload, 65_536);
        let peak_growth = counting_alloc::peak().saturating_sub(base);
        let retained_after = counting_alloc::cur().saturating_sub(base);
        let transient = peak_growth.saturating_sub(retained_after);
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("COMMIT"))),
            vec!["COMMIT"]
        );

        let fast_runs = conn.bulk_insert_fast_path_runs() - before_runs;
        assert_eq!(command_tags(&msgs), vec![format!("COPY {n}")]);
        assert!(
            fast_runs > 0,
            "wide-table COPY under 4 MiB budget must still use bulk_insert_rows fast path"
        );
        assert!(
            u64::try_from(transient).unwrap() <= limit,
            "wide-table COPY transient heap ({transient} B) exceeded session budget ({limit} B), fast_runs={fast_runs}"
        );
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(
            data_rows(&drive(&mut session, &query_msg("SELECT count(*) FROM w"))),
            vec![vec![Some("60000".into())]]
        );
        let bounds = conn
            .prepare("SELECT count(*), min(c0), max(c0), max(c1) FROM w")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            bounds,
            vec![vec![
                amphora_engine::Value::from_i64(60_000),
                amphora_engine::Value::from_i64(0),
                amphora_engine::Value::from_i64(59_999),
                amphora_engine::Value::from_i64(419_993),
            ]]
        );
    }

    // 2. Indexed table with explicit rowid-alias PK (`raw_rowids`) + 2 secondary indexes +
    //    omitted constant `DEFAULT` text payloads (2 * 512 B per row) under a tight 512 KiB
    //    budget, pre-building the wire stream before measuring so pure server transient heap is
    //    asserted strictly <= budget.
    {
        let dir = tempfile::tempdir().unwrap();
        let limit: u64 = 512 * 1024;
        let budget = Budget::new(Box::new(FixedLimit(limit)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join("idx_def_budget.db"),
            Some(Arc::clone(&budget)),
            false,
        );
        let def_a = "a".repeat(512);
        let def_b = "b".repeat(512);
        let mut cols = vec![
            "id int PRIMARY KEY".to_owned(),
            "k1 int".to_owned(),
            "k2 int".to_owned(),
            format!("pad1 text DEFAULT '{def_a}'"),
            format!("pad2 text DEFAULT '{def_b}'"),
        ];
        for i in 5..16 {
            cols.push(format!("c{i} int"));
        }
        conn.execute(format!("CREATE TABLE idx_def ({})", cols.join(", ")))
            .unwrap();
        conn.execute("CREATE INDEX idx_def_k1 ON idx_def (k1)")
            .unwrap();
        conn.execute("CREATE INDEX idx_def_k2 ON idx_def (k2)")
            .unwrap();

        let n = 3_000usize;
        let mut payload = Vec::new();
        for i in 1..=n {
            payload.extend_from_slice(format!("{i}\t{}\t{}\n", i * 3, i * 11).as_bytes());
        }
        let wire_stream =
            build_copy_stream("COPY idx_def (id, k1, k2) FROM STDIN", &payload, 16_384);

        let before_runs = conn.bulk_insert_fast_path_runs();
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        let base = counting_alloc::reset_peak();
        let msgs = drive(&mut session, &wire_stream);
        let peak_growth = counting_alloc::peak().saturating_sub(base);
        let retained_after = counting_alloc::cur().saturating_sub(base);
        let transient = peak_growth.saturating_sub(retained_after);
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("COMMIT"))),
            vec!["COMMIT"]
        );

        let fast_runs = conn.bulk_insert_fast_path_runs() - before_runs;
        assert_eq!(command_tags(&msgs), vec![format!("COPY {n}")]);
        assert!(
            fast_runs >= 5,
            "indexed + omitted-default COPY under 512 KiB budget must stream multiple fast-path waves (got {fast_runs})"
        );
        assert!(
            u64::try_from(transient).unwrap() <= limit,
            "indexed + omitted-default COPY transient heap ({transient} B) exceeded session budget ({limit} B), fast_runs={fast_runs}"
        );
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT count(*) FROM idx_def"),
            )),
            vec![vec![Some("3000".into())]]
        );
        let def_check = conn
            .prepare("SELECT count(*), min(length(pad1)), max(length(pad2)) FROM idx_def")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            def_check,
            vec![vec![
                amphora_engine::Value::from_i64(3_000),
                amphora_engine::Value::from_i64(512),
                amphora_engine::Value::from_i64(512),
            ]]
        );
    }

    // 3. Omitted volatile default (`DEFAULT (random())`) fails closed directly to prepared
    //    `copy_insert` without entering `bulk_insert_rows` and evaluates per row.
    {
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(Box::new(FixedLimit(64 * 1024)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join("vol_def.db"),
            Some(Arc::clone(&budget)),
            false,
        );
        conn.execute("CREATE TABLE vol_def (k int, r float8 DEFAULT (random()))")
            .unwrap();
        let before_runs = conn.bulk_insert_fast_path_runs();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY vol_def (k) FROM STDIN",
            b"1\n2\n3\n4\n5\n6\n7\n8\n",
            4096,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 8"]);
        assert_eq!(conn.bulk_insert_fast_path_runs(), before_runs);
        assert_eq!(budget.held(Use::Sessions), 0);
        let distinct_rows = conn
            .prepare("SELECT count(DISTINCT r), count(*) FROM vol_def")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            distinct_rows,
            vec![vec![
                amphora_engine::Value::from_i64(8),
                amphora_engine::Value::from_i64(8),
            ]]
        );
    }

    // 4. Single row on a wide table under a tight budget where the buffered row fits but the full
    //    bulk staging footprint exceeds the budget falls back cleanly to single-row `copy_insert`
    //    without 53200 and releases all charges.
    {
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(Box::new(FixedLimit(2048)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join("single_fallback.db"),
            Some(Arc::clone(&budget)),
            false,
        );
        let cols: Vec<String> = (0..40).map(|i| format!("c{i} int")).collect();
        conn.execute(format!("CREATE TABLE narrow_budget ({})", cols.join(", ")))
            .unwrap();
        let before_runs = conn.bulk_insert_fast_path_runs();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY narrow_budget (c0, c1) FROM STDIN",
            b"1\t10\n2\t20\n",
            64,
        );
        assert_eq!(command_tags(&msgs), vec!["COPY 2"]);
        assert_eq!(
            conn.bulk_insert_fast_path_runs(),
            before_runs,
            "2 KiB budget cannot fit 40-col bulk staging; must fall back to single-row copy_insert"
        );
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT count(*) FROM narrow_budget"),
            )),
            vec![vec![Some("2".into())]]
        );
    }
}

/// Regression for R2 P2 (`AC-T1.1.1`, `AC-MB.1.2`, `T-PG.11.1`):
/// Do: run `COPY FROM STDIN` on tables with function-call `CHECK` constraints rejected by
/// `analyze_eligibility` (N2: 8 int cols, 100,000 rows / 800,000 cells, 32 MiB budget, 1 MiB
/// CopyData chunks; N1: 2 int cols, 60,000 rows, 4 MiB budget, 1 MiB chunks inside `BEGIN`),
/// plus a compilable `CHECK (c0 >= 0)` positive control and a function-`CHECK` violation check.
/// Expect: COPY routes straight to `copy_insert` (`fast_path_runs == 0`), N2 succeeds with
/// `COPY 100000` (never hitting `?250000`), N1 stays within `<= 1.0x` session budget with zero
/// leaked charges, function-`CHECK` violations report `23514` at the exact failing line, and
/// compilable `CHECK` tables stay on the fast path within budget.
#[test]
fn copy_function_check_fallback_large_wave_succeeds_and_stays_within_budget() {
    let _guard = db_slot();

    // 1. N2 mirror: 8 int cols + `CHECK (abs(c0) >= 0)`, 100,000 rows (800,000 cells),
    //    32 MiB budget, 1 MiB CopyData chunks (each chunk > 250,000 cells).
    {
        let dir = tempfile::tempdir().unwrap();
        let limit: u64 = 32 * 1024 * 1024;
        let budget = Budget::new(Box::new(FixedLimit(limit)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join("n2_fn_check.db"),
            Some(Arc::clone(&budget)),
            false,
        );
        conn.execute(
            "CREATE TABLE n2 (c0 int, c1 int, c2 int, c3 int, c4 int, c5 int, c6 int, c7 int, CHECK (abs(c0) >= 0))",
        )
        .unwrap();

        let n = 100_000usize;
        let mut payload = Vec::with_capacity(n * 16);
        for i in 0..n {
            let d = i % 10;
            payload
                .extend_from_slice(format!("{d}\t{d}\t{d}\t{d}\t{d}\t{d}\t{d}\t{d}\n").as_bytes());
        }

        let before_runs = conn.bulk_insert_fast_path_runs();
        let msgs = run_copy_chunked(&mut session, "COPY n2 FROM STDIN", &payload, 1024 * 1024);
        let errs: Vec<_> = msgs
            .iter()
            .filter(|(t, _)| *t == b'E')
            .map(|(_, b)| {
                (
                    error_field(b, b'C'),
                    error_field(b, b'M'),
                    error_field(b, b'W'),
                )
            })
            .collect();
        assert!(
            errs.is_empty(),
            "N2 COPY must succeed without errors: {errs:?}"
        );
        assert_eq!(command_tags(&msgs), vec![format!("COPY {n}")]);
        assert_eq!(
            conn.bulk_insert_fast_path_runs() - before_runs,
            0,
            "function-CHECK table is ineligible for bulk fast path"
        );
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(
            data_rows(&drive(&mut session, &query_msg("SELECT count(*) FROM n2"))),
            vec![vec![Some("100000".into())]]
        );
    }

    // 2. N1 mirror: 2 int cols + `CHECK (abs(c0) >= 0)`, 60,000 rows, 4 MiB session budget,
    //    1 MiB CopyData chunks inside explicit `BEGIN ... COMMIT`.
    {
        let dir = tempfile::tempdir().unwrap();
        let limit: u64 = 4 * 1024 * 1024;
        let budget = Budget::new(Box::new(FixedLimit(limit)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join("n1_fn_check.db"),
            Some(Arc::clone(&budget)),
            false,
        );
        conn.execute("CREATE TABLE n1 (c0 int, c1 int, CHECK (abs(c0) >= 0))")
            .unwrap();

        let n = 60_000usize;
        let mut payload = Vec::new();
        for i in 0..n {
            payload.extend_from_slice(format!("{i}\t{}\n", i * 7).as_bytes());
        }

        let before_runs = conn.bulk_insert_fast_path_runs();
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        let base = counting_alloc::reset_peak();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY n1 (c0, c1) FROM STDIN",
            &payload,
            1024 * 1024,
        );
        let peak_growth = counting_alloc::peak().saturating_sub(base);
        let retained_after = counting_alloc::cur().saturating_sub(base);
        let transient = peak_growth.saturating_sub(retained_after);
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("COMMIT"))),
            vec!["COMMIT"]
        );

        assert_eq!(command_tags(&msgs), vec![format!("COPY {n}")]);
        assert_eq!(
            conn.bulk_insert_fast_path_runs() - before_runs,
            0,
            "function-CHECK table must bypass bulk_insert_rows"
        );
        assert!(
            u64::try_from(transient).unwrap() <= limit,
            "N1 function-CHECK COPY transient heap ({transient} B) exceeded session budget ({limit} B)"
        );
        assert_eq!(budget.held(Use::Sessions), 0);
        let bounds = conn
            .prepare("SELECT count(*), min(c0), max(c0), max(c1) FROM n1")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            bounds,
            vec![vec![
                amphora_engine::Value::from_i64(60_000),
                amphora_engine::Value::from_i64(0),
                amphora_engine::Value::from_i64(59_999),
                amphora_engine::Value::from_i64(419_993),
            ]]
        );
    }

    // 3. Function-CHECK violation still reports exact 23514 + `COPY <tbl>, line <N>` and rolls back.
    {
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(Box::new(FixedLimit(64 * 1024)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join("fn_check_err.db"),
            Some(Arc::clone(&budget)),
            false,
        );
        conn.execute("CREATE TABLE n_err (c0 int, CHECK (abs(c0) < 10))")
            .unwrap();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY n_err FROM STDIN",
            b"1\n-5\n-12\n3\n",
            4096,
        );
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23514"));
        assert_eq!(
            error_field(&err.1, b'W').as_deref(),
            Some("COPY n_err, line 3")
        );
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg("SELECT count(*) FROM n_err")
            )),
            vec![vec![Some("0".into())]]
        );
    }

    // 4. Positive control: compilable `CHECK (c0 >= 0)` stays on the bulk fast path within budget.
    {
        let dir = tempfile::tempdir().unwrap();
        let limit: u64 = 4 * 1024 * 1024;
        let budget = Budget::new(Box::new(FixedLimit(limit)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join("n_cmp_check.db"),
            Some(Arc::clone(&budget)),
            false,
        );
        conn.execute("CREATE TABLE n_cmp (c0 int, c1 int, CHECK (c0 >= 0))")
            .unwrap();

        let n = 20_000usize;
        let mut payload = Vec::new();
        for i in 0..n {
            payload.extend_from_slice(format!("{i}\t{}\n", i * 7).as_bytes());
        }

        let before_runs = conn.bulk_insert_fast_path_runs();
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        let base = counting_alloc::reset_peak();
        let msgs = run_copy_chunked(
            &mut session,
            "COPY n_cmp (c0, c1) FROM STDIN",
            &payload,
            1024 * 1024,
        );
        let peak_growth = counting_alloc::peak().saturating_sub(base);
        let retained_after = counting_alloc::cur().saturating_sub(base);
        let transient = peak_growth.saturating_sub(retained_after);
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("COMMIT"))),
            vec!["COMMIT"]
        );

        assert_eq!(command_tags(&msgs), vec![format!("COPY {n}")]);
        assert!(
            conn.bulk_insert_fast_path_runs() > before_runs,
            "compilable CHECK table must remain on bulk_insert_rows fast path"
        );
        assert!(
            u64::try_from(transient).unwrap() <= limit,
            "compilable CHECK COPY transient heap ({transient} B) exceeded session budget ({limit} B)"
        );
        assert_eq!(budget.held(Use::Sessions), 0);
    }
}

/// Regression for R2 P2 defense-in-depth (`AC-T1.1.1`, `T-PG.11.1`):
/// Do: call `Connection::bulk_insert_rows` directly on an ineligible function-CHECK table with
/// 8 cols × 40,000 rows = 320,000 cells (> parser's `?250000` variable cap), both succeeding and
/// failing a mid-batch constraint in chunk 2 under autocommit and explicit `BEGIN`.
/// Expect: `bulk_insert_rows_fallback` chunks cleanly under `?250000`, preserves exact
/// `rows_inserted`, `last_insert_rowid`, `changes()`, and `total_changes()`, and rolls back every
/// prior chunk atomically on mid-batch failure.
#[test]
fn bulk_insert_rows_fallback_chunks_over_variable_cap_and_rolls_back_atomically() {
    use amphora_engine::{BulkInsertOpts, FkCheckMode, LimboError, Value as EngineValue};

    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fallback_chunking.db");
    let eng = amphora_engine::Database::open_file(
        Arc::new(PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        Arc::new(PostgresDialect::new()),
    )
    .unwrap();
    let conn = eng
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();

    conn.execute(
        "CREATE TABLE fb_big (c0 int, c1 int, c2 int, c3 int, c4 int, c5 int, c6 int, c7 int, CHECK (abs(c0) < 1000000))",
    )
    .unwrap();
    conn.execute("CREATE TABLE fb_elig (c0 int, CHECK (c0 >= 0))")
        .unwrap();
    conn.execute("CREATE TABLE fb_auto_uniq (c0 int UNIQUE)")
        .unwrap();
    conn.execute("CREATE TABLE fb_pk_uniq (id int PRIMARY KEY, u int UNIQUE)")
        .unwrap();

    // Verify `can_bulk_insert_rows` single source of truth matches engine eligibility.
    assert!(
        !conn
            .can_bulk_insert_rows(
                "fb_big",
                None,
                BulkInsertOpts {
                    fk_check_mode: FkCheckMode::PostBatch,
                },
            )
            .unwrap()
    );
    assert!(
        conn.can_bulk_insert_rows(
            "fb_elig",
            None,
            BulkInsertOpts {
                fk_check_mode: FkCheckMode::PostBatch,
            },
        )
        .unwrap()
    );
    assert!(
        !conn
            .can_bulk_insert_rows(
                "fb_auto_uniq",
                None,
                BulkInsertOpts {
                    fk_check_mode: FkCheckMode::PostBatch,
                },
            )
            .unwrap()
    );
    assert!(
        conn.can_bulk_insert_rows(
            "fb_pk_uniq",
            None,
            BulkInsertOpts {
                fk_check_mode: FkCheckMode::PostBatch,
            },
        )
        .unwrap()
    );
    assert!(
        conn.can_bulk_insert_rows(
            "does_not_exist",
            None,
            BulkInsertOpts {
                fk_check_mode: FkCheckMode::PostBatch,
            },
        )
        .is_err()
    );

    conn.execute("INSERT INTO fb_big VALUES (0, 0, 0, 0, 0, 0, 0, 0)")
        .unwrap();
    let seed_rowid = conn.last_insert_rowid();
    let total_before = conn.total_changes();
    assert_eq!(conn.changes(), 1);

    let n: usize = 40_000;
    let rows: Vec<[EngineValue; 8]> = (0..n)
        .map(|i| {
            let v = i64::try_from(i).unwrap();
            [
                EngineValue::from_i64(v),
                EngineValue::from_i64(v + 1),
                EngineValue::from_i64(v + 2),
                EngineValue::from_i64(v + 3),
                EngineValue::from_i64(v + 4),
                EngineValue::from_i64(v + 5),
                EngineValue::from_i64(v + 6),
                EngineValue::from_i64(v + 7),
            ]
        })
        .collect();

    // 1. Autocommit batch > 250,000 cells (320,000 cells -> 2 chunks: 31,250 + 8,750).
    let out = conn
        .bulk_insert_rows(
            "fb_big",
            None,
            &rows,
            BulkInsertOpts {
                fk_check_mode: FkCheckMode::PostBatch,
            },
        )
        .unwrap();
    assert!(!out.used_fast_path);
    assert_eq!(out.rows_inserted, u64::try_from(n).unwrap());
    assert_eq!(conn.changes(), i64::try_from(n).unwrap());
    assert_eq!(
        conn.total_changes(),
        total_before + i64::try_from(n).unwrap()
    );
    assert_eq!(out.last_insert_rowid, Some(conn.last_insert_rowid()));
    assert!(conn.last_insert_rowid() > seed_rowid);
    assert!(conn.get_auto_commit());
    assert_eq!(
        conn.prepare("SELECT count(*), min(c0), max(c0) FROM fb_big")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![
            EngineValue::from_i64(40_001),
            EngineValue::from_i64(0),
            EngineValue::from_i64(39_999),
        ]]
    );

    // 2. Mid-batch CHECK failure in chunk 2 (row 35,000 > 31,250) rolls back chunk 1 atomically
    //    in both autocommit and explicit BEGIN (preserving prior in-tx writes).
    let mut bad_rows = rows;
    bad_rows[35_000][0] = EngineValue::from_i64(1_000_000);

    // 2a. Autocommit rollback.
    let total_before_auto_fail = conn.total_changes();
    let err = conn
        .bulk_insert_rows(
            "fb_big",
            None,
            &bad_rows,
            BulkInsertOpts {
                fk_check_mode: FkCheckMode::PostBatch,
            },
        )
        .unwrap_err();
    assert!(
        matches!(err, LimboError::Constraint(_)),
        "expected Constraint error, got {err:?}"
    );
    assert!(conn.get_auto_commit());
    assert_eq!(conn.changes(), 0);
    assert_eq!(conn.total_changes(), total_before_auto_fail);
    assert_eq!(
        conn.prepare("SELECT count(*) FROM fb_big")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![EngineValue::from_i64(40_001)]]
    );

    // 2b. Explicit BEGIN rollback via savepoint: chunk 1 undone, prior tx row preserved.
    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO fb_big VALUES (42, 0, 0, 0, 0, 0, 0, 0)")
        .unwrap();
    let total_before_tx_fail = conn.total_changes();
    let err = conn
        .bulk_insert_rows(
            "fb_big",
            None,
            &bad_rows,
            BulkInsertOpts {
                fk_check_mode: FkCheckMode::PostBatch,
            },
        )
        .unwrap_err();
    assert!(
        matches!(err, LimboError::Constraint(_)),
        "expected Constraint error inside BEGIN, got {err:?}"
    );
    assert!(!conn.get_auto_commit());
    assert_eq!(conn.changes(), 0);
    assert_eq!(conn.total_changes(), total_before_tx_fail);
    assert_eq!(
        conn.prepare("SELECT count(*) FROM fb_big")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![EngineValue::from_i64(40_002)]]
    );
    conn.execute("COMMIT").unwrap();
    assert_eq!(
        conn.prepare("SELECT count(*) FROM fb_big")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![EngineValue::from_i64(40_002)]]
    );
}

/// Regression for R3 P2 (`AC-T1.1.1`, `AC-MB.1.2`, `T-PG.11.1`):
/// Do: stream wide (`1.2 MB`) rows through bulk-ineligible COPY paths (`UNIQUE` with auto rowid,
/// in text and CSV, and `CHECK (length(a) >= 0)`) under a `4 MiB` session `Memory::Budget` (single-row and
/// multi-row 256 KiB chunks), plus oversized rows (`2.5 MB` and indexed `1.2 MB` text) and
/// mid-stream CHECK / `CopyFail` aborts.
/// Expect: fitting wide rows complete within `<= 1.0x` session budget with exact data integrity
/// and zero leaked charges; unbudgetable rows fail closed with typed SQLSTATE `53200` and zero
/// leaked budget charge; mid-stream CHECK (`23514`) and `CopyFail` (`57014`) report exact line
/// context and roll back cleanly with zero leaked charges.
#[test]
fn copy_streaming_wide_row_stays_within_budget_and_rejects_oversized_rows() {
    let _guard = db_slot();
    let limit: u64 = 4 * 1024 * 1024;
    let wide_len: usize = 1_200_000;

    // 1. Single 1.2 MB wide row on both `UNIQUE` and `CHECK (length(a) >= 0)` streaming tables, in
    //    text and CSV, measured end-to-end through `run_copy_chunked` (matching
    //    `repro_streaming_wide_row_budget.sh`).
    for (name, ddl, copy, delimiter) in [
        (
            "stream_uniq",
            "CREATE TABLE w (k int UNIQUE, a text)",
            "COPY w (k, a) FROM STDIN",
            b'\t',
        ),
        (
            "stream_chk",
            "CREATE TABLE w (k int, a text, CHECK (length(a) >= 0))",
            "COPY w (k, a) FROM STDIN",
            b'\t',
        ),
        (
            "stream_csv",
            "CREATE TABLE w (k int UNIQUE, a text)",
            "COPY w (k, a) FROM STDIN WITH (FORMAT csv)",
            b',',
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(Box::new(FixedLimit(limit)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join(format!("{name}.db")),
            Some(Arc::clone(&budget)),
            false,
        );
        conn.execute(ddl).unwrap();

        let mut payload = Vec::with_capacity(wide_len + 8);
        payload.push(b'7');
        payload.push(delimiter);
        payload.extend(std::iter::repeat_n(b'x', wide_len));
        payload.push(b'\n');

        let before_runs = conn.bulk_insert_fast_path_runs();
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        let base = counting_alloc::reset_peak();
        let msgs = run_copy_chunked(&mut session, copy, &payload, 256 * 1024);
        let peak_growth = counting_alloc::peak().saturating_sub(base);
        let retained_after = counting_alloc::cur().saturating_sub(base);
        let transient = peak_growth.saturating_sub(retained_after);
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("COMMIT"))),
            vec!["COMMIT"]
        );

        assert_eq!(command_tags(&msgs), vec!["COPY 1"], "case {name}");
        assert_eq!(
            conn.bulk_insert_fast_path_runs() - before_runs,
            0,
            "case {name} must execute on streaming single-row path"
        );
        assert!(
            u64::try_from(transient).unwrap() <= limit,
            "case {name}: transient heap ({transient} B) exceeded session budget ({limit} B)"
        );
        assert_eq!(budget.held(Use::Sessions), 0, "case {name}");
        assert_eq!(
            conn.prepare("SELECT k, length(a), substr(a, 1, 4), substr(a, -4, 4) FROM w")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![
                amphora_engine::Value::from_i64(7),
                amphora_engine::Value::from_i64(i64::try_from(wide_len).unwrap()),
                amphora_engine::Value::build_text("xxxx"),
                amphora_engine::Value::build_text("xxxx"),
            ]],
            "case {name}"
        );
    }

    // 2. Multi-row (3 x 1.2 MB) streaming COPY across 256 KiB CopyData chunks (where rows end
    //    mid-chunk) stays strictly within budget with pre-built wire stream and preserves all rows.
    {
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(Box::new(FixedLimit(limit)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join("stream_multi_wide.db"),
            Some(Arc::clone(&budget)),
            false,
        );
        conn.execute("CREATE TABLE w (k int UNIQUE, a text)")
            .unwrap();

        let mut payload = Vec::with_capacity(3 * (wide_len + 8));
        for r in 0..3usize {
            payload.extend_from_slice(format!("{r}\t").as_bytes());
            payload.extend(std::iter::repeat_n(
                b'a' + u8::try_from(r).unwrap(),
                wide_len,
            ));
            payload.push(b'\n');
        }
        let wire_stream = build_copy_stream("COPY w (k, a) FROM STDIN", &payload, 256 * 1024);

        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("BEGIN"))),
            vec!["BEGIN"]
        );
        let base = counting_alloc::reset_peak();
        let msgs = drive(&mut session, &wire_stream);
        let peak_growth = counting_alloc::peak().saturating_sub(base);
        let retained_after = counting_alloc::cur().saturating_sub(base);
        let transient = peak_growth.saturating_sub(retained_after);
        assert_eq!(
            command_tags(&drive(&mut session, &query_msg("COMMIT"))),
            vec!["COMMIT"]
        );

        assert_eq!(command_tags(&msgs), vec!["COPY 3"]);
        assert!(
            u64::try_from(transient).unwrap() <= limit,
            "3-row streaming wide-row server transient heap ({transient} B) exceeded budget ({limit} B)"
        );
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(
            conn.prepare("SELECT k, length(a), substr(a, 1, 2) FROM w ORDER BY k ASC")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![
                vec![
                    amphora_engine::Value::from_i64(0),
                    amphora_engine::Value::from_i64(i64::try_from(wide_len).unwrap()),
                    amphora_engine::Value::build_text("aa"),
                ],
                vec![
                    amphora_engine::Value::from_i64(1),
                    amphora_engine::Value::from_i64(i64::try_from(wide_len).unwrap()),
                    amphora_engine::Value::build_text("bb"),
                ],
                vec![
                    amphora_engine::Value::from_i64(2),
                    amphora_engine::Value::from_i64(i64::try_from(wide_len).unwrap()),
                    amphora_engine::Value::build_text("cc"),
                ],
            ]
        );
    }

    // 3. Oversized wide rows whose live staging exceeds `Memory::Budget` fail closed with typed
    //    SQLSTATE `53200` and zero leaked budget charge across streaming, indexed-text streaming,
    //    and bulk-eligible fallback tables.
    for (name, ddl, row_len) in [
        (
            "oversize_stream",
            "CREATE TABLE w (k int UNIQUE, a text)",
            2_500_000usize,
        ),
        (
            "oversize_idx_text",
            "CREATE TABLE w (k int, a text UNIQUE)",
            1_200_000usize,
        ),
        (
            "oversize_bulk_fallback",
            "CREATE TABLE w (k int, a text)",
            2_500_000usize,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(Box::new(FixedLimit(limit)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join(format!("{name}.db")),
            Some(Arc::clone(&budget)),
            false,
        );
        conn.execute(ddl).unwrap();

        let mut payload = Vec::with_capacity(row_len + 8);
        payload.extend_from_slice(b"1\t");
        payload.extend(std::iter::repeat_n(b'z', row_len));
        payload.push(b'\n');

        let msgs = run_copy_chunked(
            &mut session,
            "COPY w (k, a) FROM STDIN",
            &payload,
            256 * 1024,
        );
        assert!(
            command_tags(&msgs).is_empty(),
            "case {name} must refuse oversized row"
        );
        let err = msgs
            .iter()
            .find(|(t, _)| *t == b'E')
            .expect("expected ErrorResponse");
        assert_eq!(
            error_field(&err.1, b'C').as_deref(),
            Some("53200"),
            "case {name} must return SQLSTATE 53200"
        );
        assert_eq!(
            budget.held(Use::Sessions),
            0,
            "case {name} must leak zero budget charges on 53200"
        );
        assert_eq!(
            data_rows(&drive(&mut session, &query_msg("SELECT count(*) FROM w"))),
            vec![vec![Some("0".into())]],
            "case {name} must leave table empty after refusal"
        );
    }

    // 4. Mid-stream CHECK failure (`23514`) and `CopyFail` (`57014`) on streaming wide rows
    //    preserve exact PG 19 line attribution, roll back atomically, and leak zero budget charge.
    {
        let dir = tempfile::tempdir().unwrap();
        let budget = Budget::new(Box::new(FixedLimit(limit)));
        let (conn, mut session) = open_session_with_conn(
            &dir.path().join("stream_wide_errors.db"),
            Some(Arc::clone(&budget)),
            false,
        );
        conn.execute("CREATE TABLE w (k int, a text, CHECK (length(a) > 10))")
            .unwrap();

        let mut bad_payload = Vec::with_capacity(wide_len + 32);
        bad_payload.extend_from_slice(b"1\t");
        bad_payload.extend(std::iter::repeat_n(b'q', wide_len));
        bad_payload.push(b'\n');
        bad_payload.extend_from_slice(b"2\tshort\n");
        let msgs = run_copy_chunked(
            &mut session,
            "COPY w (k, a) FROM STDIN",
            &bad_payload,
            256 * 1024,
        );
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23514"));
        assert_eq!(error_field(&err.1, b'W').as_deref(), Some("COPY w, line 2"));
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(
            data_rows(&drive(&mut session, &query_msg("SELECT count(*) FROM w"))),
            vec![vec![Some("0".into())]]
        );

        let mut fail_stream = query_msg("COPY w (k, a) FROM STDIN");
        let mut row1 = Vec::with_capacity(wide_len + 8);
        row1.extend_from_slice(b"1\t");
        row1.extend(std::iter::repeat_n(b'p', wide_len));
        row1.push(b'\n');
        for chunk in row1.chunks(256 * 1024) {
            fail_stream.extend(copy_data_msg(chunk));
        }
        fail_stream.extend(copy_fail_msg("wide abort"));
        let msgs = drive(&mut session, &fail_stream);
        let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
        assert_eq!(error_field(&err.1, b'C').as_deref(), Some("57014"));
        assert_eq!(error_field(&err.1, b'W').as_deref(), Some("COPY w, line 2"));
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(
            data_rows(&drive(&mut session, &query_msg("SELECT count(*) FROM w"))),
            vec![vec![Some("0".into())]]
        );
    }
}

/// One CopyData message per row, as pgbench's `PQputline` sends `COPY ... FROM STDIN` data
/// (REL_19_0 `pgbench.c:5068-5075`, `fe-exec.c:2750`).
fn one_row_per_message(sql: &str, lines: impl Iterator<Item = String>) -> Vec<u8> {
    let mut stream = query_msg(sql);
    for line in lines {
        stream.extend(copy_data_msg(line.as_bytes()));
    }
    stream.extend(copy_done_msg());
    stream
}

/// AC-T1.1.1, T-PG.10.1, AC-MB.1.2 (RES-SCALE10-AND-PG19-GAPS §1.5 L2): a COPY of 2,000 one-row
/// CopyData messages runs no more bulk-insert waves than the same rows sent in one message (a wave
/// spans messages, never one program per row), inserts every row, names the line of a row refused
/// mid-stream exactly as 19 does, drops the buffered rows on CopyFail, and holds no budget after.
#[test]
fn copy_one_row_per_copydata_message_runs_waves_spanning_messages() {
    const ROWS: u64 = 2_000;
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("one_row_messages.db");
    let engine = amphora_engine::Database::open_file(
        Arc::new(PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        Arc::new(PostgresDialect::new()),
    )
    .unwrap();
    let conn = engine
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();
    let budget = Budget::new(Box::new(FixedLimit(64 << 20)));
    let executor = Executor::new(
        Arc::clone(&conn),
        "ada",
        amphora_pg_analysis::tz::time_zone("UTC").unwrap(),
        Box::new(system_clock),
    )
    .charged_to(Arc::clone(&budget));
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 303,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(executor))));
    scram_login(&mut session);
    for ddl in [
        "CREATE TABLE framed_whole (id int, note text)",
        "CREATE TABLE framed (id int, note text)",
        "CREATE TABLE framed_pk (id int NOT NULL, note text)",
    ] {
        let msgs = drive(&mut session, &query_msg(ddl));
        assert_eq!(
            command_tags(&msgs),
            vec!["CREATE TABLE".to_owned()],
            "{ddl}"
        );
    }
    let msgs = drive(
        &mut session,
        &query_msg("ALTER TABLE framed_pk ADD PRIMARY KEY (id)"),
    );
    assert_eq!(command_tags(&msgs), vec!["ALTER TABLE".to_owned()]);
    let line = |i: u64| format!("{i}\tnote {i}\n");

    // The same rows in one CopyData message: the waves the rows themselves need.
    let before = conn.bulk_insert_fast_path_runs();
    let mut whole = query_msg("COPY framed_whole FROM STDIN");
    whole.extend(copy_data_msg(
        (1..=ROWS).map(line).collect::<String>().as_bytes(),
    ));
    whole.extend(copy_done_msg());
    let msgs = drive(&mut session, &whole);
    assert_eq!(command_tags(&msgs), vec![format!("COPY {ROWS}")]);
    let whole_runs = conn.bulk_insert_fast_path_runs() - before;
    assert_eq!(budget.held(Use::Sessions), 0);

    // One row per CopyData message.
    let before = conn.bulk_insert_fast_path_runs();
    let msgs = drive(
        &mut session,
        &one_row_per_message("COPY framed FROM STDIN", (1..=ROWS).map(line)),
    );
    assert_eq!(command_tags(&msgs), vec![format!("COPY {ROWS}")]);
    let framed_runs = conn.bulk_insert_fast_path_runs() - before;
    assert_eq!(budget.held(Use::Sessions), 0);
    assert!(whole_runs >= 1, "the bulk path ran for one message");
    assert!(
        (1..ROWS).contains(&framed_runs) && framed_runs <= whole_runs + 1,
        "{ROWS} one-row messages ran {framed_runs} bulk waves; the same rows in one message ran \
         {whole_runs}"
    );
    let every: Vec<Vec<Option<String>>> = (1..=ROWS)
        .map(|i| vec![Some(i.to_string()), Some(format!("note {i}"))])
        .collect();
    for table in ["framed", "framed_whole"] {
        assert_eq!(
            data_rows(&drive(
                &mut session,
                &query_msg(&format!("SELECT id, note FROM {table} ORDER BY id"))
            )),
            every,
            "{table}"
        );
    }
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT note FROM framed WHERE id = 1234")
        )),
        vec![vec![Some("note 1234".into())]]
    );

    // A duplicate key at line 1500 behind 1,499 buffered one-row messages: 23505 at its own line.
    let dup = |i: u64| if i == 1_500 { line(7) } else { line(i) };
    let msgs = drive(
        &mut session,
        &one_row_per_message("COPY framed_pk FROM STDIN", (1..=ROWS).map(dup)),
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("23505"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY framed_pk, line 1500")
    );
    assert_eq!(msgs.last().unwrap(), &(b'Z', vec![b'I']));
    assert_eq!(budget.held(Use::Sessions), 0);

    // A row that does not parse at line 1234: 22P02 at its own line and column.
    let bad = |i: u64| {
        if i == 1_234 {
            "word\tx\n".to_owned()
        } else {
            line(i)
        }
    };
    let msgs = drive(
        &mut session,
        &one_row_per_message("COPY framed_pk FROM STDIN", (1..=ROWS).map(bad)),
    );
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("22P02"));
    assert_eq!(
        error_field(&err.1, b'W').as_deref(),
        Some("COPY framed_pk, line 1234, column id: \"word\"")
    );
    assert_eq!(budget.held(Use::Sessions), 0);

    // CopyFail after 1,000 buffered one-row messages drops them all.
    let mut failed = query_msg("COPY framed_pk FROM STDIN");
    for i in 1..=1_000 {
        failed.extend(copy_data_msg(line(i).as_bytes()));
    }
    failed.extend(copy_fail_msg("client gave up"));
    let msgs = drive(&mut session, &failed);
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert_eq!(error_field(&err.1, b'C').as_deref(), Some("57014"));
    assert_eq!(budget.held(Use::Sessions), 0);
    assert_eq!(
        data_rows(&drive(
            &mut session,
            &query_msg("SELECT count(*) FROM framed_pk")
        )),
        vec![vec![Some("0".into())]]
    );
}

/// A session on `conn` whose executor charges `budget`, as a server gives each client one.
fn session_on(conn: &Arc<Connection>, budget: &Arc<Budget>, process_id: i32) -> Session {
    let executor = Executor::new(
        Arc::clone(conn),
        "ada",
        amphora_pg_analysis::tz::time_zone("UTC").unwrap(),
        Box::new(system_clock),
    )
    .charged_to(Arc::clone(budget));
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(executor))));
    scram_login(&mut session);
    session
}

/// Two connections to one fresh database at `path`.
fn two_connections(path: &std::path::Path) -> (Arc<Connection>, Arc<Connection>) {
    let engine = amphora_engine::Database::open_file(
        Arc::new(PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        Arc::new(PostgresDialect::new()),
    )
    .unwrap();
    let connect = || {
        engine
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap()
    };
    (connect(), connect())
}

fn sqlstates(msgs: &[(u8, Vec<u8>)]) -> Vec<String> {
    msgs.iter()
        .filter(|(tag, _)| *tag == b'E')
        .map(|(_, body)| error_field(body, b'C').unwrap_or_default())
        .collect()
}

/// AC-MB.1.2, T-PG.11.1 (REV-W3-COPY-L2-GEMINI P2 #1): a COPY into a table whose UNIQUE key keeps
/// it off the bulk path streams each row alone and holds no budget between CopyData messages, so
/// another session's COPY of a wide row fits in the budget the two share.
#[test]
fn copy_streaming_row_by_row_holds_no_budget_between_copydata_messages() {
    let _guard = db_slot();
    let dir = tempfile::tempdir().unwrap();
    let (conn1, conn2) = two_connections(&dir.path().join("streamed.db"));
    for ddl in [
        "CREATE TABLE streamed (k int UNIQUE, a text)",
        "CREATE TABLE beside (k int UNIQUE, a text)",
    ] {
        conn1.execute(ddl).unwrap();
    }
    let budget = Budget::new(Box::new(FixedLimit(350 * 1024)));
    let mut s1 = session_on(&conn1, &budget, 601);
    let mut s2 = session_on(&conn2, &budget, 602);

    let mut start = query_msg("COPY streamed FROM STDIN");
    start.extend(copy_data_msg(
        format!("1\t{}\n", "x".repeat(100_000)).as_bytes(),
    ));
    let msgs = drive(&mut s1, &start);
    assert!(sqlstates(&msgs).is_empty(), "{:?}", sqlstates(&msgs));
    assert_eq!(budget.held(Use::Sessions), 0, "after a wide row's message");
    let msgs = drive(&mut s1, &copy_data_msg(b"2\tok\n"));
    assert!(sqlstates(&msgs).is_empty(), "{:?}", sqlstates(&msgs));
    assert_eq!(
        budget.held(Use::Sessions),
        0,
        "after a narrow row's message"
    );

    let mut beside = query_msg("COPY beside FROM STDIN");
    beside.extend(copy_data_msg(
        format!("10\t{}\n", "y".repeat(90_000)).as_bytes(),
    ));
    beside.extend(copy_done_msg());
    let msgs = drive(&mut s2, &beside);
    assert_eq!(sqlstates(&msgs), Vec::<String>::new());
    assert_eq!(command_tags(&msgs), vec!["COPY 1".to_owned()]);

    let msgs = drive(&mut s1, &copy_done_msg());
    assert_eq!(command_tags(&msgs), vec!["COPY 2".to_owned()]);
    assert_eq!(budget.held(Use::Sessions), 0);
    let msgs = drive(&mut s1, &query_msg("SELECT k, a FROM streamed ORDER BY k"));
    assert!(sqlstates(&msgs).is_empty(), "{:?}", sqlstates(&msgs));
    assert_eq!(
        data_rows(&msgs),
        vec![
            vec![Some("1".into()), Some("x".repeat(100_000))],
            vec![Some("2".into()), Some("ok".into())],
        ]
    );
    let msgs = drive(&mut s1, &query_msg("SELECT k, a FROM beside"));
    assert!(sqlstates(&msgs).is_empty(), "{:?}", sqlstates(&msgs));
    assert_eq!(
        data_rows(&msgs),
        vec![vec![Some("10".into()), Some("y".repeat(90_000))]]
    );
}

/// AC-MB.1.2, T-PG.11.1 (REV-W3-COPY-L2-GEMINI P2 #2): a bulk wave's charge grows geometrically but
/// never past its cap (one core's L2, else its L1d, else a page): from its first row until its first
/// wave flushes, a COPY of one row per CopyData message holds at most its first row's charge plus
/// that cap, so another session's COPY of a row as wide as the cap fits in a budget of the two.
#[test]
fn copy_bulk_wave_charge_never_grows_past_the_wave_cap() {
    let _guard = db_slot();
    let machine = MachineProfile::current().unwrap();
    let wave_cap = machine
        .l2_bytes
        .or(machine.l1d_bytes)
        .map_or(PAGE_SIZE, std::num::NonZero::get);
    let cap = u64::try_from(wave_cap).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (conn1, conn2) = two_connections(&dir.path().join("wave_cap.db"));
    for ddl in [
        "CREATE TABLE waves (id int NOT NULL, pad text)",
        "CREATE TABLE wide (id int NOT NULL, pad text)",
    ] {
        conn1.execute(ddl).unwrap();
    }
    let pad = "p".repeat(1_000);
    let line = |i: u64| format!("{i}\t{pad}\n");

    // Alone, with room to spare: its charge after the first row, its most before the first wave
    // flushes, and the row whose message flushes it.
    let roomy = Budget::new(Box::new(FixedLimit(cap * 16)));
    let mut s1 = session_on(&conn1, &roomy, 701);
    let msgs = drive(&mut s1, &query_msg("COPY waves FROM STDIN"));
    assert!(sqlstates(&msgs).is_empty(), "{:?}", sqlstates(&msgs));
    let before = conn1.bulk_insert_fast_path_runs();
    drive(&mut s1, &copy_data_msg(line(1).as_bytes()));
    let first_held = roomy.held(Use::Sessions);
    let mut most = first_held;
    let mut flushed_at = None;
    for i in 2..=cap {
        let msgs = drive(&mut s1, &copy_data_msg(line(i).as_bytes()));
        assert!(
            sqlstates(&msgs).is_empty(),
            "row {i}: {:?}",
            sqlstates(&msgs)
        );
        if conn1.bulk_insert_fast_path_runs() > before {
            flushed_at = Some(i);
            break;
        }
        most = most.max(roomy.held(Use::Sessions));
    }
    let flushed_at = flushed_at.expect("the first wave flushes within the cap's bytes of rows");
    assert!(
        most <= first_held + cap,
        "a wave held {most} B, past its first row's {first_held} B plus the {cap} B wave cap"
    );
    let msgs = drive(&mut s1, &copy_done_msg());
    assert_eq!(command_tags(&msgs), vec![format!("COPY {flushed_at}")]);
    assert_eq!(roomy.held(Use::Sessions), 0);

    // What a COPY of one row as wide as the cap holds once its row is in its wave.
    let wide_row = format!("1\t{}\n", "w".repeat(wave_cap));
    let alone = Budget::new(Box::new(FixedLimit(cap * 16)));
    let mut s2 = session_on(&conn2, &alone, 702);
    let mut open = query_msg("COPY wide FROM STDIN");
    open.extend(copy_data_msg(wide_row.as_bytes()));
    let msgs = drive(&mut s2, &open);
    assert!(sqlstates(&msgs).is_empty(), "{:?}", sqlstates(&msgs));
    let wide_need = alone.held(Use::Sessions);
    let msgs = drive(&mut s2, &copy_done_msg());
    assert_eq!(command_tags(&msgs), vec!["COPY 1".to_owned()]);
    assert_eq!(alone.held(Use::Sessions), 0);

    // Both in a budget of the two, the wide one beside the first wave at its fullest.
    let shared = Budget::new(Box::new(FixedLimit(first_held * 2 + cap + wide_need)));
    let mut s1 = session_on(&conn1, &shared, 703);
    let mut s2 = session_on(&conn2, &shared, 704);
    let mut stream = query_msg("COPY waves FROM STDIN");
    for i in 1..flushed_at {
        stream.extend(copy_data_msg(line(i).as_bytes()));
    }
    let msgs = drive(&mut s1, &stream);
    assert!(sqlstates(&msgs).is_empty(), "{:?}", sqlstates(&msgs));
    let mut beside = query_msg("COPY wide FROM STDIN");
    beside.extend(copy_data_msg(wide_row.as_bytes()));
    beside.extend(copy_done_msg());
    let msgs = drive(&mut s2, &beside);
    assert_eq!(sqlstates(&msgs), Vec::<String>::new());
    assert_eq!(command_tags(&msgs), vec!["COPY 1".to_owned()]);
    let msgs = drive(&mut s1, &copy_done_msg());
    assert_eq!(
        command_tags(&msgs),
        vec![format!("COPY {}", flushed_at - 1)]
    );
    assert_eq!(shared.held(Use::Sessions), 0);
    for (table, rows) in [("waves", flushed_at * 2 - 1), ("wide", 2)] {
        assert_eq!(
            data_rows(&drive(
                &mut s1,
                &query_msg(&format!("SELECT count(*) FROM {table}"))
            )),
            vec![vec![Some(rows.to_string())]],
            "{table}"
        );
    }
}
