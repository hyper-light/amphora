//! End-to-end PostgreSQL COPY FROM STDIN across text, CSV, and binary formats, Memory::Budget-bounded
//! streaming waves, COPY FREEZE, CopyFail rollback, constraint attribution (23505/23502/23514),
//! extended protocol COPY, and hostile binary/CSV payloads over the wire protocol.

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

use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use amphora::memory::{Budget, Reading, Readings, Use};
use amphora::postgres::execute::{Database, SessionRole};
use amphora::postgres::scram::{self, ScramSecret};
use amphora::postgres::session::{Config, Next, Role, Roles, Seed, Session};
use amphora::postgres::wire;
use amphora_engine::{ConnectOpts, PlatformIO, PostgresDialect};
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
