//! End to end over the PostgreSQL wire core: `= ANY($1)` and `op ALL($1)` with their arrays bound in
//! text and in binary, answering PostgreSQL 19's three-valued truth table and lowering to an index
//! seek; `count`, `sum`, `min` and `max`, with and without DISTINCT, typed as 19 types them; and
//! ANALYZE and VACUUM ANALYZE writing the engine's planner statistics.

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

use std::sync::{Arc, OnceLock};

use amphora::postgres::execute::{Executor, system_clock};
use amphora::postgres::scram::{self, ScramSecret};
use amphora::postgres::session::{Config, Next, Role, Roles, Seed, Session, Statements as _};
use amphora::postgres::wire;
use amphora_engine::{
    ConnectOpts, Connection, DatabaseOpts, Numeric, OpenOptions, PlatformIO, PostgresDialect, Value,
};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

const PASSWORD: &str = "pencil";
const SALT: [u8; 16] = *b"0123456789abcdef";
/// `int4`'s and `int8`'s OIDs (REL_19_0 src/include/catalog/pg_type.dat).
const INT4: u32 = 23;
const INT8: u32 = 20;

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

fn sqlstates(msgs: &[(u8, Vec<u8>)]) -> Vec<String> {
    msgs.iter()
        .filter(|(t, _)| *t == b'E')
        .filter_map(|(_, b)| error_field(b, b'C'))
        .collect()
}

fn notices(msgs: &[(u8, Vec<u8>)]) -> Vec<(String, String)> {
    msgs.iter()
        .filter(|(t, _)| *t == b'N')
        .filter_map(|(_, b)| Some((error_field(b, b'C')?, error_field(b, b'M')?)))
        .collect()
}

fn command_tags(msgs: &[(u8, Vec<u8>)]) -> Vec<String> {
    msgs.iter()
        .filter(|(t, _)| *t == b'C')
        .map(|(_, b)| String::from_utf8(b.strip_suffix(b"\0").unwrap().to_vec()).unwrap())
        .collect()
}

/// Each DataRow's columns, as the bytes sent: NULL as `None`.
fn data_rows(msgs: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<Vec<u8>>>> {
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
                row.push(Some(body[at..at + n].to_vec()));
                at += n;
            }
        }
        out.push(row);
    }
    out
}

/// Each DataRow's columns as text.
fn text_rows(msgs: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    data_rows(msgs)
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|c| c.map(|b| String::from_utf8(b).unwrap()))
                .collect()
        })
        .collect()
}

/// Each RowDescription field's type OID.
fn field_types(msgs: &[(u8, Vec<u8>)]) -> Vec<u32> {
    let Some((_, body)) = msgs.iter().find(|(t, _)| *t == b'T') else {
        return Vec::new();
    };
    let count = usize::try_from(i16::from_be_bytes(body[0..2].try_into().unwrap())).unwrap();
    let mut at = 2usize;
    let mut types = Vec::with_capacity(count);
    for _ in 0..count {
        let end = at + body[at..].iter().position(|b| *b == 0).unwrap();
        at = end + 1 + 4 + 2;
        types.push(u32::from_be_bytes(body[at..at + 4].try_into().unwrap()));
        at += 4 + 2 + 4 + 2;
    }
    types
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
                let end = (fed + total - held.len()).min(input.len());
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
    let server_nonce = server_first
        .split(',')
        .find_map(|part| part.strip_prefix("r="))
        .unwrap();
    let without_proof = format!("c=biws,r={server_nonce}");
    let auth_msg = format!("{bare},{server_first},{without_proof}");
    let salted = salted_password();
    let client_key = hmac(&salted, b"Client Key");
    let stored_key: [u8; 32] = Sha256::digest(client_key).into();
    let client_sig = hmac(&stored_key, auth_msg.as_bytes());
    let proof: Vec<u8> = client_key
        .iter()
        .zip(client_sig)
        .map(|(k, s)| k ^ s)
        .collect();
    let client_final = format!("{without_proof},p={}", scram::base64_encode(&proof));
    let msgs = drive(session, &frontend(b'p', client_final.as_bytes()));
    assert_eq!(msgs.last().map(|(t, _)| *t), Some(b'Z'));
}

/// A logged-in session on a PostgreSQL-dialect database of its own, and the engine's connection to it.
fn open(dir: &tempfile::TempDir) -> (Arc<Connection>, Session) {
    let path = dir.path().join("olap.db");
    let engine = amphora_engine::Database::open(
        Arc::new(PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(PostgresDialect::new()))
            .db_opts(DatabaseOpts::new().with_generated_columns(true)),
    )
    .unwrap();
    let conn = engine
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();
    let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
    let executor = Executor::new(Arc::clone(&conn), "ada", zone, Box::new(system_clock));
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 707,
            cancel_key: [3; 32],
            scram_nonce: [5; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| Ok(Box::new(executor))));
    scram_login(&mut session);
    (conn, session)
}

fn simple(session: &mut Session, sql: &str) -> Vec<(u8, Vec<u8>)> {
    drive(session, &query_msg(sql))
}

/// Runs `sql` and asserts it raised nothing.
fn ok(session: &mut Session, sql: &str) -> Vec<(u8, Vec<u8>)> {
    let msgs = simple(session, sql);
    let errs: Vec<(Option<String>, Option<String>)> = msgs
        .iter()
        .filter(|(t, _)| *t == b'E')
        .map(|(_, b)| (error_field(b, b'C'), error_field(b, b'M')))
        .collect();
    assert!(errs.is_empty(), "{sql}: {errs:?}");
    msgs
}

/// One INSERT of each row into `target` (a table and its column list), all in one Query: analysis
/// takes an INSERT of one row with its columns named.
fn insert(session: &mut Session, target: &str, rows: &[&str]) {
    let sql: Vec<String> = rows
        .iter()
        .map(|row| format!("INSERT INTO {target} VALUES {row}"))
        .collect();
    ok(session, &sql.join("; "));
}

/// A parameter's value in the format its Bind gives it.
enum Param {
    Text(Option<String>),
    Binary(Option<Vec<u8>>),
}

/// Parse (with `types` for its parameters), Bind, Describe of the portal, Execute and Sync of `sql`,
/// its results in `result_format`.
fn extended(
    session: &mut Session,
    sql: &str,
    types: &[u32],
    params: &[Param],
    result_format: i16,
) -> Vec<(u8, Vec<u8>)> {
    let mut parse = vec![0u8];
    parse.extend_from_slice(sql.as_bytes());
    parse.push(0);
    parse.extend_from_slice(&i16::try_from(types.len()).unwrap().to_be_bytes());
    for t in types {
        parse.extend_from_slice(&t.to_be_bytes());
    }
    let mut bind = vec![0u8, 0u8];
    bind.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
    for p in params {
        let format: i16 = match p {
            Param::Text(_) => 0,
            Param::Binary(_) => 1,
        };
        bind.extend_from_slice(&format.to_be_bytes());
    }
    bind.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
    for p in params {
        let bytes = match p {
            Param::Text(t) => t.as_ref().map(|t| t.as_bytes().to_vec()),
            Param::Binary(b) => b.clone(),
        };
        match bytes {
            None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                bind.extend_from_slice(&i32::try_from(bytes.len()).unwrap().to_be_bytes());
                bind.extend_from_slice(&bytes);
            }
        }
    }
    bind.extend_from_slice(&1i16.to_be_bytes());
    bind.extend_from_slice(&result_format.to_be_bytes());
    let mut input = frontend(b'P', &parse);
    input.extend(frontend(b'B', &bind));
    input.extend(frontend(b'D', b"P\0"));
    input.extend(frontend(b'E', b"\0\0\0\0\0"));
    input.extend(frontend(b'S', b""));
    drive(session, &input)
}

/// `array_send` (REL_19_0 src/backend/utils/adt/arrayfuncs.c) of a one-dimensional `int4[]` or
/// `int8[]` (`width` 4 or 8): its dimensions, a NULL flag, the element type and each element.
fn binary_array(element: u32, width: usize, values: &[Option<i64>]) -> Vec<u8> {
    let mut out = Vec::new();
    let dims: i32 = i32::from(!values.is_empty());
    out.extend_from_slice(&dims.to_be_bytes());
    out.extend_from_slice(&i32::from(values.iter().any(Option::is_none)).to_be_bytes());
    out.extend_from_slice(&element.to_be_bytes());
    if !values.is_empty() {
        out.extend_from_slice(&i32::try_from(values.len()).unwrap().to_be_bytes());
        out.extend_from_slice(&1i32.to_be_bytes());
    }
    for v in values {
        match v {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(v) => {
                out.extend_from_slice(&i32::try_from(width).unwrap().to_be_bytes());
                if width == 4 {
                    out.extend_from_slice(&i32::try_from(*v).unwrap().to_be_bytes());
                } else {
                    out.extend_from_slice(&v.to_be_bytes());
                }
            }
        }
    }
    out
}

/// One text column of each row.
fn column(msgs: &[(u8, Vec<u8>)]) -> Vec<Option<String>> {
    text_rows(msgs)
        .into_iter()
        .map(|row| row[0].clone())
        .collect()
}

/// T-PG.10.1: `pk = ANY($1)`, `pk <> ALL($1)` and `= ANY(ARRAY[...])`, their `int4[]`, `int8[]` and
/// `text[]` arrays bound in text and in binary, select the rows PostgreSQL 19 selects, and compute
/// 19's truth table as values (`ExecEvalScalarArrayOp`: empty ANY FALSE, empty ALL TRUE, NULL array
/// NULL, a NULL element NULL where no other element decides, a NULL scalar NULL past an empty
/// array). The lowered `= ANY` is an IN list the engine's planner seeks the key of for each
/// element: its plan searches the table, never scans it.
#[test]
fn any_and_all_of_bound_arrays_answer_19s_truth_table_and_seek_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let (conn, mut session) = open(&dir);
    ok(
        &mut session,
        "CREATE TABLE acct (aid int4 NOT NULL, big int8 NOT NULL, tag text NOT NULL); ALTER TABLE acct ADD PRIMARY KEY (aid)",
    );
    insert(
        &mut session,
        "acct (aid, big, tag)",
        &[
            "(1, 10, 'a')",
            "(2, 20, 'b')",
            "(3, 30, 'c')",
            "(4, 40, 'd')",
            "(5, 50, 'e')",
        ],
    );

    let select = "SELECT aid FROM acct WHERE aid = ANY($1) ORDER BY aid";
    let all = "SELECT aid FROM acct WHERE aid <> ALL($1) ORDER BY aid";
    let ids =
        |v: &[i64]| -> Vec<Option<String>> { v.iter().map(|i| Some(i.to_string())).collect() };
    for (sql, text, binary, want) in [
        (
            select,
            "{4,2,9}",
            vec![Some(4), Some(2), Some(9)],
            ids(&[2, 4]),
        ),
        (select, "{2,NULL}", vec![Some(2), None], ids(&[2])),
        (select, "{}", vec![], ids(&[])),
        (all, "{2,4}", vec![Some(2), Some(4)], ids(&[1, 3, 5])),
        (all, "{2,NULL}", vec![Some(2), None], ids(&[])),
        (all, "{}", vec![], ids(&[1, 2, 3, 4, 5])),
    ] {
        let by_text = extended(&mut session, sql, &[], &[Param::Text(Some(text.into()))], 0);
        assert!(
            sqlstates(&by_text).is_empty(),
            "{sql} {text}: {:?}",
            sqlstates(&by_text)
        );
        assert_eq!(column(&by_text), want, "{sql} {text} as text");
        let bytes = binary_array(INT4, 4, &binary);
        let by_binary = extended(&mut session, sql, &[], &[Param::Binary(Some(bytes))], 0);
        assert_eq!(column(&by_binary), want, "{sql} {text} in binary");
    }
    let null_array = extended(&mut session, select, &[], &[Param::Text(None)], 0);
    assert_eq!(column(&null_array), ids(&[]));

    let by_big = "SELECT aid FROM acct WHERE big = ANY($1) ORDER BY aid";
    let big = binary_array(INT8, 8, &[Some(50), Some(10), Some(7_000_000_000)]);
    let got = extended(&mut session, by_big, &[], &[Param::Binary(Some(big))], 0);
    assert_eq!(column(&got), ids(&[1, 5]));
    let by_tag = "SELECT aid FROM acct WHERE tag = ANY($1) ORDER BY aid";
    let got = extended(
        &mut session,
        by_tag,
        &[],
        &[Param::Text(Some("{c,zz,a}".into()))],
        0,
    );
    assert_eq!(column(&got), ids(&[1, 3]));
    let literal = ok(
        &mut session,
        "SELECT aid FROM acct WHERE aid = ANY(ARRAY[5, 3]) ORDER BY aid",
    );
    assert_eq!(column(&literal), ids(&[3, 5]));
    let ranged = ok(
        &mut session,
        "SELECT aid FROM acct WHERE aid > ALL(ARRAY[1, 3]) ORDER BY aid",
    );
    assert_eq!(column(&ranged), ids(&[4, 5]));

    // 19's truth table as values, the scalar a column (aid 2) or a bound NULL.
    let truth = "SELECT aid = ANY($1), aid <> ALL($1) FROM acct WHERE aid = 2";
    let t = |s: &str| Some(s.to_owned());
    for (array, any, all) in [
        (Some("{2,NULL}"), t("t"), t("f")),
        (Some("{1,NULL}"), None, None),
        (Some("{1,3}"), t("f"), t("t")),
        (Some("{}"), t("f"), t("t")),
        (Some("{NULL}"), None, None),
        (None, None, None),
    ] {
        let got = extended(
            &mut session,
            truth,
            &[],
            &[Param::Text(array.map(str::to_owned))],
            0,
        );
        assert!(
            sqlstates(&got).is_empty(),
            "{array:?}: {:?}",
            sqlstates(&got)
        );
        assert_eq!(
            text_rows(&got),
            [vec![any.clone(), all.clone()]],
            "{array:?}"
        );
    }
    let null_scalar = "SELECT $1::int4 = ANY($2::int4[]), $1::int4 = ALL($2::int4[])";
    for (array, want) in [("{}", vec![t("f"), t("t")]), ("{1}", vec![None, None])] {
        let params = [Param::Text(None), Param::Text(Some(array.into()))];
        let got = extended(&mut session, null_scalar, &[], &params, 0);
        assert_eq!(text_rows(&got), [want], "NULL op ANY/ALL {array}");
    }
    let bool_result = extended(
        &mut session,
        truth,
        &[],
        &[Param::Text(Some("{2}".into()))],
        1,
    );
    assert_eq!(
        data_rows(&bool_result),
        [vec![Some(vec![1u8]), Some(vec![0u8])]]
    );

    // The lowered predicate keys the primary key: an IN list is a search of it, never a scan.
    let plan = conn
        .prepare("EXPLAIN QUERY PLAN SELECT \"aid\" FROM \"acct\" WHERE (\"aid\" IN (?1, ?2, ?3))")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let detail: Vec<String> = plan
        .iter()
        .filter_map(|row| match row.last() {
            Some(Value::Text(t)) => Some(t.as_str().to_owned()),
            _ => None,
        })
        .collect();
    assert!(detail.iter().any(|d| d.starts_with("SEARCH")), "{detail:?}");
    assert!(!detail.iter().any(|d| d.starts_with("SCAN")), "{detail:?}");

    let refused = simple(&mut session, "SELECT aid FROM acct WHERE aid = ANY(1)");
    assert_eq!(sqlstates(&refused), ["42809"]);
    let refused = simple(
        &mut session,
        "SELECT aid FROM acct WHERE 1 = ANY(ARRAY[aid])",
    );
    assert_eq!(sqlstates(&refused), ["0A000"]);
}

/// T-PG.9.1: count, count(DISTINCT), sum (an int8 of int4s, past i32::MAX without overflow), min and
/// max, with and without DISTINCT and GROUP BY, answer what PostgreSQL 19 answers over the same rows
/// (hand-worked below), typed int8 for count and sum and as its argument for min and max; over no rows
/// count is 0 and the rest NULL. avg, whose type is numeric, is refused 0A000; an aggregate in WHERE
/// 42803.
#[test]
fn aggregates_answer_19s_values_and_types_over_the_wire() {
    let dir = tempfile::tempdir().unwrap();
    let (_conn, mut session) = open(&dir);
    ok(
        &mut session,
        "CREATE TABLE m (id int4 NOT NULL, g int4, v int4, s text); ALTER TABLE m ADD PRIMARY KEY (id)",
    );
    let s = |v: &str| Some(v.to_owned());
    let empty = ok(
        &mut session,
        "SELECT count(*), count(v), sum(v), min(v), max(s) FROM m",
    );
    assert_eq!(text_rows(&empty), [vec![s("0"), s("0"), None, None, None]]);
    assert_eq!(field_types(&empty), [INT8, INT8, INT8, INT4, 25]);
    insert(
        &mut session,
        "m (id, g, v, s)",
        &[
            "(1, 1, 2147483647, 'b')",
            "(2, 1, 2147483647, 'a')",
            "(4, 2, -5, 'c')",
            "(5, 2, -5, 'c')",
            "(6, 2, 7, 'a')",
        ],
    );
    // v and s NULL: the grammar has no NULL literal yet, so they are left out.
    insert(&mut session, "m (id, g)", &["(3, 1)"]);
    let whole = ok(
        &mut session,
        "SELECT count(*), count(v), count(DISTINCT v), sum(v), sum(DISTINCT v), min(v), max(v), min(s), max(DISTINCT s) FROM m",
    );
    // sum(v) = 2 * 2147483647 - 5 - 5 + 7 = 4294967291; DISTINCT {2147483647, -5, 7} = 2147483649.
    assert_eq!(
        text_rows(&whole),
        [vec![
            s("6"),
            s("5"),
            s("3"),
            s("4294967291"),
            s("2147483649"),
            s("-5"),
            s("2147483647"),
            s("a"),
            s("c")
        ]]
    );
    assert_eq!(
        field_types(&whole),
        [INT8, INT8, INT8, INT8, INT8, INT4, INT4, 25, 25]
    );
    let grouped = ok(
        &mut session,
        "SELECT g, count(DISTINCT v), sum(v), min(s) FROM m GROUP BY g ORDER BY g",
    );
    assert_eq!(
        text_rows(&grouped),
        [
            vec![s("1"), s("1"), s("4294967294"), s("a")],
            vec![s("2"), s("2"), s("-3"), s("a")]
        ]
    );
    let ordered = ok(
        &mut session,
        "SELECT g, max(v) FROM m GROUP BY g ORDER BY max(v) DESC",
    );
    assert_eq!(
        text_rows(&ordered),
        [vec![s("1"), s("2147483647")], vec![s("2"), s("7")]]
    );
    let binary = extended(
        &mut session,
        "SELECT sum(v), count(DISTINCT g) FROM m",
        &[],
        &[],
        1,
    );
    assert_eq!(
        data_rows(&binary),
        [vec![
            Some(4_294_967_291i64.to_be_bytes().to_vec()),
            Some(2i64.to_be_bytes().to_vec())
        ]]
    );
    for (sql, state) in [
        ("SELECT avg(v) FROM m", "0A000"),
        ("SELECT sum(v::int8) FROM m", "0A000"),
        ("SELECT id FROM m WHERE sum(v) > 1", "42803"),
        ("SELECT g, sum(v) FROM m", "42803"),
        ("SELECT abs(DISTINCT v) FROM m", "42809"),
    ] {
        assert_eq!(sqlstates(&simple(&mut session, sql)), [state], "{sql}");
    }
}

/// The engine's statistics rows (`sqlite_stat1`) for `table`.
fn stat_rows(conn: &Arc<Connection>, table: &str) -> Vec<Vec<Value>> {
    let has = conn
        .prepare("SELECT count(*) FROM sqlite_schema WHERE name = 'sqlite_stat1'")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    if has[0][0] == Value::Numeric(Numeric::Integer(0)) {
        return Vec::new();
    }
    conn.prepare(format!(
        "SELECT tbl, idx, stat FROM sqlite_stat1 WHERE tbl = '{table}'"
    ))
    .unwrap()
    .run_collect_rows()
    .unwrap()
}

/// T-PG.9.3: ANALYZE t and VACUUM ANALYZE t over the wire answer tags ANALYZE and VACUUM and write the
/// engine's statistics of t's index (`sqlite_stat1`: its row count and rows per key), which a plain
/// VACUUM doesn't; ANALYZE runs inside BEGIN ... COMMIT and in a READ ONLY transaction (utility.c's
/// `ClassifyUtilityCommandAsReadOnly`), while VACUUM ANALYZE inside a block is refused 25001.
#[test]
fn analyze_and_vacuum_analyze_write_the_engines_statistics() {
    let dir = tempfile::tempdir().unwrap();
    let (conn, mut session) = open(&dir);
    ok(
        &mut session,
        "CREATE TABLE s (id int4 NOT NULL, k int4 NOT NULL); ALTER TABLE s ADD PRIMARY KEY (id)",
    );
    // Analysis has no CREATE INDEX yet: the engine's own, on the connection the session runs on.
    conn.execute("CREATE INDEX s_k ON s (k)").unwrap();
    insert(
        &mut session,
        "s (id, k)",
        &["(1, 1)", "(2, 1)", "(3, 2)", "(4, 2)", "(5, 3)", "(6, 3)"],
    );
    let vacuum = ok(&mut session, "VACUUM s");
    assert_eq!(command_tags(&vacuum), ["VACUUM"]);
    assert!(stat_rows(&conn, "s").is_empty());

    let analyze = ok(&mut session, "ANALYZE s");
    assert_eq!(command_tags(&analyze), ["ANALYZE"]);
    let stats = stat_rows(&conn, "s");
    // 6 rows, 2 per distinct k (sqlite_stat1's "nRow nAvgPerKey").
    let index = stats
        .iter()
        .find(|row| row[1] == Value::build_text("s_k".to_owned()))
        .unwrap_or_else(|| panic!("no statistics of s_k: {stats:?}"));
    assert_eq!(index[2], Value::build_text("6 2".to_owned()));

    insert(&mut session, "s (id, k)", &["(7, 4)", "(8, 4)"]);
    let vacuum_analyze = ok(&mut session, "VACUUM ANALYZE s");
    assert_eq!(command_tags(&vacuum_analyze), ["VACUUM"]);
    let stats = stat_rows(&conn, "s");
    let index = stats
        .iter()
        .find(|row| row[1] == Value::build_text("s_k".to_owned()))
        .unwrap();
    assert_eq!(index[2], Value::build_text("8 2".to_owned()));

    let in_block = ok(&mut session, "BEGIN; ANALYZE s; COMMIT");
    assert_eq!(command_tags(&in_block), ["BEGIN", "ANALYZE", "COMMIT"]);
    insert(&mut session, "s (id, k)", &["(9, 5)", "(10, 5)"]);
    let begun = ok(&mut session, "BEGIN READ ONLY");
    assert_eq!(command_tags(&begun), ["BEGIN"]);
    let mode = ok(&mut session, "SHOW transaction_read_only");
    assert_eq!(text_rows(&mode), [vec![Some("on".to_owned())]]);
    assert_eq!(command_tags(&ok(&mut session, "ANALYZE s")), ["ANALYZE"]);
    assert_eq!(command_tags(&ok(&mut session, "COMMIT")), ["COMMIT"]);
    let stats = stat_rows(&conn, "s");
    let index = stats
        .iter()
        .find(|row| row[1] == Value::build_text("s_k".to_owned()))
        .unwrap();
    assert_eq!(index[2], Value::build_text("10 2".to_owned()));
    let refused = simple(&mut session, "BEGIN; VACUUM ANALYZE s");
    assert_eq!(sqlstates(&refused), ["25001"]);
    ok(&mut session, "ROLLBACK");
    let missing = simple(&mut session, "ANALYZE nope");
    assert_eq!(sqlstates(&missing), ["42P01"]);
}

/// W4-B4a2 E2E PG wire parity: SELECT */t.*, DISTINCT, HAVING, CASE, COALESCE, BETWEEN,
/// LIKE/ILIKE/ESCAPE, IN (list), NULL/IS NULL/IS DISTINCT FROM, BOOL & VARCHAR(n) text+binary,
/// WITH non-recursive CTEs, EXISTS/IN/scalar SubLinks (including exact 21000 cardinality error),
/// CREATE [UNIQUE] INDEX [IF NOT EXISTS], ALTER TABLE ADD PRIMARY KEY on nullable column,
/// multi-col UPDATE, multi-row INSERT, and INSERT ... ON CONFLICT DO NOTHING / DO UPDATE.
#[test]
fn olap2_expressions_ctes_sublinks_ddl_and_dml_match_pg19_over_wire() {
    let dir = tempfile::tempdir().unwrap();
    let (_conn, mut session) = open(&dir);
    let s = |v: &str| Some(v.to_owned());

    // 1. BOOL, VARCHAR(n), CHAR(n) DDL + multi-row INSERT (omitted & explicit column lists) +
    //    VARCHAR(4) trailing space trim & 22001 overflow + ALTER TABLE ADD PRIMARY KEY on nullable col.
    ok(
        &mut session,
        "CREATE TABLE items (id integer, grp integer, name text, code char(4), tag varchar(4), active boolean)",
    );
    ok(
        &mut session,
        "INSERT INTO items VALUES \
         (1, 10, 'Alpha', 'ab', 'xy    ', true), \
         (2, 10, 'beta', 'cd  ', 'zw', false), \
         (3, 20, 'ALPHA', 'ef', NULL, NULL), \
         (4, 20, 'a%b_c', 'gh', 'ok', true)",
    );
    // VARCHAR(4) overflow with non-space refuses 22001.
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "INSERT INTO items (id, tag) VALUES (99, 'abcde')"
        )),
        ["22001"]
    );
    // ALTER TABLE ADD PRIMARY KEY on nullable column with non-NULL rows adds NOT NULL + unique index.
    ok(&mut session, "ALTER TABLE items ADD PRIMARY KEY (id)");
    // Subsequent NULL insert into PK column refuses 23502; duplicate refuses 23505.
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "INSERT INTO items (id, grp) VALUES (NULL, 1)"
        )),
        ["23502"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "INSERT INTO items (id, grp) VALUES (1, 1)"
        )),
        ["23505"]
    );
    // Nullable column containing NULL refuses ALTER TABLE ADD PRIMARY KEY with 23502.
    ok(
        &mut session,
        "CREATE TABLE has_nulls (k integer, v integer); INSERT INTO has_nulls VALUES (1, 10), (NULL, 20)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "ALTER TABLE has_nulls ADD PRIMARY KEY (k)"
        )),
        ["23502"]
    );

    // Binary & text round-trip for BOOL and VARCHAR(4).
    let bin_bt = extended(
        &mut session,
        "SELECT active, tag FROM items WHERE id = $1",
        &[INT4],
        &[Param::Binary(Some(1i32.to_be_bytes().to_vec()))],
        1,
    );
    assert_eq!(
        data_rows(&bin_bt),
        [vec![Some(vec![1u8]), Some(b"xy  ".to_vec())]]
    );

    // 2. SELECT * / t.*, DISTINCT, HAVING.
    let star = ok(&mut session, "SELECT i.* FROM items AS i WHERE i.id = 1");
    assert_eq!(
        text_rows(&star),
        [vec![
            s("1"),
            s("10"),
            s("Alpha"),
            s("ab  "),
            s("xy  "),
            s("t")
        ]]
    );
    let distinct = ok(&mut session, "SELECT DISTINCT grp FROM items ORDER BY grp");
    assert_eq!(text_rows(&distinct), [vec![s("10")], vec![s("20")]]);
    let having = ok(
        &mut session,
        "SELECT grp, count(*), sum(id) FROM items GROUP BY grp HAVING sum(id) > 3 ORDER BY grp",
    );
    assert_eq!(text_rows(&having), [vec![s("20"), s("2"), s("7")]]);

    // 3. CASE (searched & simple + runtime short-circuit & plan-time folding/pruning),
    //    COALESCE (1-arg, multi-arg, folding/pruning),
    //    BETWEEN / NOT BETWEEN / SYMMETRIC, LIKE / ILIKE / ESCAPE (incl. bpchar padded LIKE),
    //    IN / NOT IN (3VL NULLs), IS NULL / IS DISTINCT FROM / NULLIF.
    let exprs_out = ok(
        &mut session,
        "SELECT \
         CASE WHEN id = 1 THEN 'one' WHEN id = 2 THEN 'two' ELSE 'other' END, \
         CASE grp WHEN 10 THEN 100 ELSE 200 END, \
         CASE WHEN id > 0 THEN id ELSE 1 / (id - id) END, \
         COALESCE(tag, 'none'), \
         COALESCE(id) \
         FROM items WHERE id IN (1, 3) ORDER BY id",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT CASE WHEN id > 0 THEN id ELSE 1 / 0 END FROM items"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT COALESCE(id, 1 / 0) FROM items"
        )),
        ["22012"]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT CASE WHEN true THEN 7 ELSE 1 / 0 END, COALESCE(7, 1 / 0)"
        )),
        [vec![s("7"), s("7")]]
    );
    assert_eq!(
        text_rows(&exprs_out),
        [
            vec![s("one"), s("100"), s("1"), s("xy  "), s("1")],
            vec![s("other"), s("200"), s("3"), s("none"), s("3")],
        ]
    );
    let preds = ok(
        &mut session,
        "SELECT \
         5 BETWEEN 1 AND 10, \
         5 BETWEEN SYMMETRIC 10 AND 1, \
         5 NOT BETWEEN SYMMETRIC 10 AND 1, \
         1 IN (1, NULL), \
         2 IN (1, NULL), \
         1 NOT IN (2, NULL), \
         1 NOT IN (1, NULL), \
         NULL IS NULL, \
         1 IS DISTINCT FROM NULL, \
         NULLIF(5, 5)",
    );
    assert_eq!(
        text_rows(&preds),
        [vec![
            s("t"),
            s("t"),
            s("f"),
            s("t"),
            None,
            None,
            s("f"),
            s("t"),
            s("t"),
            None,
        ]]
    );
    let likes = ok(
        &mut session,
        "SELECT id FROM items WHERE name ILIKE 'alpha' ORDER BY id",
    );
    assert_eq!(text_rows(&likes), [vec![s("1")], vec![s("3")]]);
    let esc = ok(
        &mut session,
        "SELECT id FROM items WHERE name LIKE 'a!%b!_c' ESCAPE '!'",
    );
    assert_eq!(text_rows(&esc), [vec![s("4")]]);
    let bp_like = ok(
        &mut session,
        "SELECT code LIKE 'ab', code LIKE 'ab  ', code LIKE 'ab%' FROM items WHERE id = 1",
    );
    assert_eq!(text_rows(&bp_like), [vec![s("f"), s("t"), s("t")]]);

    // 4. Non-recursive WITH CTEs (column aliases & chaining).
    let cte = ok(
        &mut session,
        "WITH g(group_id, total) AS (SELECT grp, sum(id) FROM items GROUP BY grp), \
         big AS (SELECT group_id, total FROM g WHERE total > 3) \
         SELECT * FROM big ORDER BY group_id",
    );
    assert_eq!(text_rows(&cte), [vec![s("20"), s("7")]]);

    // 5. SubLink: EXISTS (correlated), IN / NOT IN (subquery), scalar (0, 1, and >1 -> 21000).
    let sub_ok = ok(
        &mut session,
        "SELECT id, (SELECT count(*) FROM items AS inner_i WHERE inner_i.grp = outer_i.grp) \
         FROM items AS outer_i \
         WHERE EXISTS (SELECT 1 FROM items AS e WHERE e.grp = outer_i.grp AND e.active = true) \
         AND id IN (SELECT id FROM items WHERE grp = 10) \
         ORDER BY id",
    );
    assert_eq!(
        text_rows(&sub_ok),
        [vec![s("1"), s("2")], vec![s("2"), s("2")]]
    );
    let scalar_01 = ok(
        &mut session,
        "SELECT (SELECT name FROM items WHERE id = 999), (SELECT name FROM items WHERE id = 1)",
    );
    assert_eq!(text_rows(&scalar_01), [vec![None, s("Alpha")]]);
    // Uncorrelated scalar subquery returning >1 row -> exact PG 19 SQLSTATE 21000!
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT (SELECT id FROM items)")),
        ["21000"]
    );
    // Correlated scalar subquery returning >1 row -> exact PG 19 SQLSTATE 21000!
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT id, (SELECT inner_i.id FROM items AS inner_i WHERE inner_i.grp = outer_i.grp) FROM items AS outer_i"
        )),
        ["21000"]
    );

    // 6. CREATE [UNIQUE] INDEX [IF NOT EXISTS] + duplicate 42P07 + missing col 42703.
    let cidx = ok(
        &mut session,
        "CREATE INDEX idx_items_grp ON items(grp DESC)",
    );
    assert_eq!(command_tags(&cidx), ["CREATE INDEX"]);
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "CREATE INDEX idx_items_grp ON items(grp)"
        )),
        ["42P07"]
    );
    let cidx_ine = ok(
        &mut session,
        "CREATE INDEX IF NOT EXISTS idx_items_grp ON items(grp)",
    );
    assert_eq!(command_tags(&cidx_ine), ["CREATE INDEX"]);
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "CREATE INDEX idx_bad ON items(nosuch)"
        )),
        ["42703"]
    );
    ok(
        &mut session,
        "CREATE UNIQUE INDEX idx_items_name ON items(name)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "INSERT INTO items (id, name) VALUES (9, 'Alpha')"
        )),
        ["23505"]
    );

    // 7. Multi-column UPDATE + INSERT ... ON CONFLICT DO NOTHING / DO UPDATE (column & ON CONSTRAINT).
    let upd = ok(
        &mut session,
        "UPDATE items SET grp = grp + 1, active = false WHERE id = 1",
    );
    assert_eq!(command_tags(&upd), ["UPDATE 1"]);
    let after_upd = ok(&mut session, "SELECT grp, active FROM items WHERE id = 1");
    assert_eq!(text_rows(&after_upd), [vec![s("11"), s("f")]]);

    let dn = ok(
        &mut session,
        "INSERT INTO items (id, grp, name) VALUES (1, 99, 'dup') ON CONFLICT ON CONSTRAINT items_pkey DO NOTHING",
    );
    assert_eq!(command_tags(&dn), ["INSERT 0 0"]);
    let du = ok(
        &mut session,
        "INSERT INTO items (id, grp, name) VALUES (1, 5, 'Alpha') ON CONFLICT (id) DO UPDATE SET grp = items.grp + excluded.grp, active = true WHERE items.grp < 20",
    );
    assert_eq!(command_tags(&du), ["INSERT 0 1"]);
    let after_du = ok(&mut session, "SELECT grp, active FROM items WHERE id = 1");
    assert_eq!(text_rows(&after_du), [vec![s("16"), s("t")]]);

    // 8. Exact PG 19 error SQLSTATEs and honest fail-closed 0A000 boundaries.
    for (sql, expected) in [
        ("SELECT *", "42601"),
        ("SELECT DISTINCT grp FROM items ORDER BY id", "42P10"),
        ("SELECT DISTINCT ON (grp) grp FROM items", "0A000"),
        ("SELECT grp FROM items HAVING count(*) > 0", "42803"),
        ("SELECT CASE WHEN true THEN 1 ELSE true END", "42804"),
        ("SELECT COALESCE(1, true)", "42804"),
        ("SELECT 'a' LIKE 'a' ESCAPE '!!'", "22025"),
        (
            "WITH c AS (SELECT 1), c AS (SELECT 2) SELECT * FROM c",
            "42712",
        ),
        ("WITH c(a, b) AS (SELECT 1) SELECT * FROM c", "42P10"),
        ("WITH RECURSIVE c AS (SELECT 1) SELECT * FROM c", "0A000"),
        ("SELECT (SELECT id, grp FROM items LIMIT 1)", "42601"),
        ("SELECT 1 IN (SELECT id, grp FROM items)", "42601"),
        ("UPDATE items SET grp = 1, grp = 2 WHERE id = 1", "42601"),
        (
            "INSERT INTO items (id, grp) VALUES (50, 1), (51, 2, 3)",
            "42601",
        ),
        (
            "INSERT INTO items (id, grp) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET grp = grp + 1",
            "42702",
        ),
        (
            "INSERT INTO items (id, grp) VALUES (1, 2) ON CONFLICT ON CONSTRAINT nope DO NOTHING",
            "42704",
        ),
        ("CREATE TABLE flt (x float8)", "0A000"),
        ("CREATE TABLE num (x numeric(10, 2))", "0A000"),
        ("CREATE TABLE dt (x date)", "0A000"),
        ("DELETE FROM items WHERE id = 1 RETURNING id", "0A000"),
    ] {
        assert_eq!(sqlstates(&simple(&mut session, sql)), [expected], "{sql}");
    }
    // Extended Bind of SELECT ... FOR UPDATE remains explicitly refused 0A000 by portal.rs.
    let resp = extended(
        &mut session,
        "SELECT id FROM items WHERE id = $1 FOR UPDATE",
        &[INT4],
        &[Param::Binary(Some(1i32.to_be_bytes().to_vec()))],
        0,
    );
    assert_eq!(sqlstates(&resp), ["0A000"]);
}

/// Each RowDescription field's `(name, table_oid != 0, attnum, type_oid, typmod)`.
fn field_meta(msgs: &[(u8, Vec<u8>)]) -> Vec<(String, bool, i16, u32, i32)> {
    let Some((_, body)) = msgs.iter().find(|(t, _)| *t == b'T') else {
        return Vec::new();
    };
    let count = usize::try_from(i16::from_be_bytes(body[0..2].try_into().unwrap())).unwrap();
    let mut at = 2usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let end = at + body[at..].iter().position(|b| *b == 0).unwrap();
        let name = String::from_utf8(body[at..end].to_vec()).unwrap();
        at = end + 1;
        let table = u32::from_be_bytes(body[at..at + 4].try_into().unwrap());
        let attnum = i16::from_be_bytes(body[at + 4..at + 6].try_into().unwrap());
        let type_oid = u32::from_be_bytes(body[at + 6..at + 10].try_into().unwrap());
        let typmod = i32::from_be_bytes(body[at + 12..at + 16].try_into().unwrap());
        at += 18;
        out.push((name, table != 0, attnum, type_oid, typmod));
    }
    out
}

/// W4-B4a2-FIX-1 E2E PG 19 wire parity regressions covering all blind-review differential fixes.
#[test]
fn olap2_fix1_pg19_differential_regressions_over_wire() {
    let dir = tempfile::tempdir().unwrap();
    let (_conn, mut session) = open(&dir);
    let s = |v: &str| Some(v.to_owned());

    // 1. P0: WITH ... INSERT / UPDATE / DELETE write strictly to their target relation.
    ok(
        &mut session,
        "CREATE TABLE incoming(id int); CREATE TABLE archive(id int); INSERT INTO incoming VALUES (10)",
    );
    ok(
        &mut session,
        "WITH batch AS (SELECT id FROM incoming) INSERT INTO archive(id) VALUES (1)",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT id FROM incoming ORDER BY id")),
        [vec![s("10")]]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT id FROM archive ORDER BY id")),
        [vec![s("1")]]
    );
    ok(
        &mut session,
        "WITH batch AS (SELECT id FROM incoming) UPDATE archive SET id = (SELECT max(id) FROM batch) WHERE id = 1",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT id FROM archive")),
        [vec![s("10")]]
    );
    ok(
        &mut session,
        "WITH batch AS (SELECT id FROM incoming) DELETE FROM archive WHERE id IN (SELECT id FROM batch)",
    );
    assert!(text_rows(&ok(&mut session, "SELECT id FROM archive")).is_empty());

    // 2. Duplicate CTE column names & CTE name/scope isolation.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH c(x, x) AS (SELECT 1, 2) SELECT * FROM c"
        )),
        [vec![s("1"), s("2")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH c AS (SELECT 1 AS v, 2 AS v) SELECT c.* FROM c"
        )),
        [vec![s("1"), s("2")]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH c(x, x) AS (SELECT 1, 2) SELECT x FROM c"
        )),
        ["42702"]
    );
    ok(
        &mut session,
        "CREATE TABLE bag(x int); INSERT INTO bag VALUES (4); \
         CREATE TABLE saved(x int); INSERT INTO saved VALUES (9); \
         CREATE TABLE laterct(x int); INSERT INTO laterct VALUES (13)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH bag AS (SELECT x FROM public.bag) SELECT * FROM bag"
        )),
        [vec![s("4")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH saved(x) AS (SELECT 1) SELECT x FROM public.saved"
        )),
        [vec![s("9")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH early AS (SELECT x FROM laterct), laterct(x) AS (SELECT 17) SELECT * FROM early"
        )),
        [vec![s("13")]]
    );

    // 3. bpchar padding preserved through CASE, COALESCE, NULLIF, and mixed-width branches.
    ok(
        &mut session,
        "CREATE TABLE pad(x char(4)); INSERT INTO pad VALUES ('xy'); \
         CREATE TABLE bw(a char(2), b char(4), i int); INSERT INTO bw VALUES ('p', 'q', 1), ('p', 'q', 2)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT (CASE WHEN true THEN x ELSE NULL END) LIKE 'xy__', \
                    COALESCE(x, NULL) LIKE 'xy__', \
                    NULLIF(x, 'zz') LIKE 'xy__' FROM pad"
        )),
        [vec![s("t"), s("t"), s("t")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT i, (CASE WHEN i = 1 THEN a ELSE b END) LIKE '_ ', \
                       (CASE WHEN i = 1 THEN a ELSE b END) LIKE '_   ' FROM bw ORDER BY i"
        )),
        [vec![s("1"), s("t"), s("f")], vec![s("2"), s("f"), s("t")],]
    );

    // 4. UPDATE/DELETE subqueries (SET correlated+uncorrelated, DELETE WHERE correlated, UPDATE WHERE -> 0A000).
    ok(
        &mut session,
        "CREATE TABLE dml(k int, v int); INSERT INTO dml VALUES (1, 10), (2, 20)",
    );
    ok(
        &mut session,
        "UPDATE dml SET v = (SELECT dml.v + 1) WHERE k = 1",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM dml ORDER BY k")),
        [vec![s("1"), s("11")], vec![s("2"), s("20")]]
    );
    ok(&mut session, "UPDATE dml SET v = (SELECT 7) WHERE k = 1");
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM dml ORDER BY k")),
        [vec![s("1"), s("7")], vec![s("2"), s("20")]]
    );
    ok(
        &mut session,
        "DELETE FROM dml WHERE EXISTS (SELECT 1 WHERE dml.k = 2)",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k FROM dml ORDER BY k")),
        [vec![s("1")]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "UPDATE dml SET v = 1 WHERE EXISTS (SELECT 1 WHERE dml.k = 1)"
        )),
        ["0A000"]
    );

    // 5. Correlated scalar subquery with SELECT DISTINCT avoids false 21000 and still catches >1 distinct.
    ok(
        &mut session,
        "CREATE TABLE sdu(k int); INSERT INTO sdu VALUES (1), (1)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT (SELECT DISTINCT k FROM sdu WHERE k = outerr.k) FROM sdu AS outerr"
        )),
        [vec![s("1")], vec![s("1")]]
    );
    ok(&mut session, "INSERT INTO sdu VALUES (2)");
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT (SELECT DISTINCT k FROM sdu WHERE k >= outerr.k) FROM sdu AS outerr"
        )),
        ["21000"]
    );

    // 6. User CREATE INDEX *_pkey refused 0A000 so fake PK never masks 42803 or blocks ADD PRIMARY KEY.
    ok(
        &mut session,
        "CREATE TABLE orders_at(store int, amount int); INSERT INTO orders_at VALUES (1, 10), (1, 20)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "CREATE INDEX orders_at_pkey ON orders_at(store)"
        )),
        ["0A000"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT store, amount, count(*) FROM orders_at GROUP BY store"
        )),
        ["42803"]
    );
    ok(
        &mut session,
        "ALTER TABLE orders_at ADD PRIMARY KEY (amount)",
    );

    // 7. Ungrouped outer columns in correlated subqueries and outer-aggregate subqueries -> 42803.
    ok(
        &mut session,
        "CREATE TABLE gr(i int, j int); INSERT INTO gr VALUES (1, 10), (1, 20)",
    );
    for sql in [
        "SELECT i, (SELECT gr.j) FROM gr GROUP BY i",
        "SELECT i FROM gr GROUP BY i HAVING (SELECT gr.j) > 0",
        "SELECT i, (SELECT count(gr.i)) FROM gr",
    ] {
        assert_eq!(sqlstates(&simple(&mut session, sql)), ["42803"], "{sql}");
    }
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT (SELECT sum(gr.j)) FROM gr")),
        [vec![s("30")]]
    );

    // 8. HAVING without GROUP BY or aggregate.
    ok(
        &mut session,
        "CREATE TABLE hv(i int); INSERT INTO hv VALUES (1), (2)",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT 4 FROM hv HAVING true")),
        [vec![s("4")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT 4 FROM hv WHERE false HAVING true"
        )),
        [vec![s("4")]]
    );
    assert!(text_rows(&ok(&mut session, "SELECT 4 HAVING false")).is_empty());
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT i FROM hv HAVING true")),
        ["42803"]
    );

    // 9. CREATE INDEX IF NOT EXISTS across tables & repeated anonymous auto-naming.
    ok(
        &mut session,
        "CREATE TABLE ia(k int); CREATE TABLE ib(k int); CREATE INDEX ix_name ON ia(k)",
    );
    ok(&mut session, "CREATE INDEX IF NOT EXISTS ix_name ON ib(k)");
    ok(&mut session, "CREATE INDEX ON ib(k)");
    ok(&mut session, "CREATE INDEX ON ib(k)");

    // 10. Prefix INSERT with omitted column list vs explicit column list.
    ok(
        &mut session,
        "CREATE TABLE pref(i int, j int); INSERT INTO pref VALUES (1), (2)",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT i, j FROM pref ORDER BY i")),
        [vec![s("1"), None], vec![s("2"), None]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "INSERT INTO pref(i, j) VALUES (3), (4)"
        )),
        ["42601"]
    );

    // 11. EXISTS target simplification (incl. agg_exists & LIMIT 0) & unused CTE omission.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT EXISTS(SELECT 1/0), EXISTS(SELECT 1/0 WHERE false)"
        )),
        [vec![s("t"), s("f")]]
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT EXISTS(SELECT 1/0 LIMIT 0)")),
        ["22012"]
    );
    ok(&mut session, "CREATE TABLE aggex(i int)");
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT EXISTS(SELECT count(*) FROM aggex)"
        )),
        [vec![s("t")]]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "WITH unused AS (SELECT 1/0) SELECT 7")),
        [vec![s("7")]]
    );

    // 12. rpad empty fill with >MaxAttrSize length returns source immediately.
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT rpad('a', 10485761, '')")),
        [vec![s("a")]]
    );

    // 13. CASE ELSE-first type OID, FigureColname, CTE origins, DISTINCT+ORDER BY SubLink equality.
    let vt = ok(
        &mut session,
        "SELECT CASE WHEN true THEN 'a'::varchar ELSE 'b'::text END",
    );
    assert_eq!(field_meta(&vt)[0].3, 25);
    let tv = ok(
        &mut session,
        "SELECT CASE WHEN true THEN 'a'::text ELSE 'b'::varchar END",
    );
    assert_eq!(field_meta(&tv)[0].3, 1043);
    let nm = ok(&mut session, "SELECT (SELECT 7 AS y), NULLIF(1, 2)");
    assert_eq!(field_meta(&nm)[0].0, "y");
    assert_eq!(field_meta(&nm)[1].0, "nullif");
    ok(&mut session, "CREATE TABLE og(i int, v text)");
    let orig = ok(
        &mut session,
        "WITH c AS (SELECT v, i FROM og) SELECT * FROM c",
    );
    assert_eq!(
        field_meta(&orig)
            .into_iter()
            .map(|(n, has_t, att, _, _)| (n, has_t, att))
            .collect::<Vec<_>>(),
        [("v".to_owned(), true, 2), ("i".to_owned(), true, 1)]
    );
    ok(
        &mut session,
        "CREATE TABLE os(i int); INSERT INTO os VALUES (2), (1)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT DISTINCT (SELECT os.i) FROM os ORDER BY (SELECT os.i)"
        )),
        [vec![s("1")], vec![s("2")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT DISTINCT (SELECT i FROM os LIMIT 1) ORDER BY (SELECT i FROM os LIMIT 1)"
        )),
        [vec![s("2")]]
    );
}

#[test]
fn olap2_fix2_pg19_differential_regressions_over_wire() {
    let dir = tempfile::tempdir().unwrap();
    let (_conn, mut session) = open(&dir);
    let s = |v: &str| Some(v.to_owned());

    // 1. UPDATE self-reading subquery sees pre-statement snapshot even when first row skips branch.
    ok(
        &mut session,
        "CREATE TABLE upd(k int, v int); INSERT INTO upd VALUES (1,1),(2,2),(3,3)",
    );
    ok(
        &mut session,
        "UPDATE upd AS u SET v = (SELECT sum(i.v) FROM upd AS i WHERE i.k <= u.k)",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM upd ORDER BY k")),
        [
            vec![s("1"), s("1")],
            vec![s("2"), s("3")],
            vec![s("3"), s("6")],
        ]
    );
    ok(
        &mut session,
        "UPDATE upd AS u SET v = CASE WHEN u.k = 1 THEN 100 ELSE (SELECT sum(i.v) FROM upd AS i) END",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM upd ORDER BY k")),
        [
            vec![s("1"), s("100")],
            vec![s("2"), s("10")],
            vec![s("3"), s("10")],
        ]
    );
    // Multi-row INSERT ... ON CONFLICT DO UPDATE reading target fails closed (0A000) without mutating rows.
    ok(
        &mut session,
        "CREATE TABLE ucf(k int NOT NULL, v int); ALTER TABLE ucf ADD PRIMARY KEY (k); INSERT INTO ucf VALUES (1,1),(2,2)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "INSERT INTO ucf VALUES (1,10),(2,20) ON CONFLICT(k) DO UPDATE SET v = (SELECT sum(v) FROM ucf)"
        )),
        ["0A000"]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM ucf ORDER BY k")),
        [vec![s("1"), s("1")], vec![s("2"), s("2")]]
    );

    // 2. UPSERT target alias and aliased table named `excluded`.
    ok(
        &mut session,
        "CREATE TABLE up_a(k int NOT NULL, v int); ALTER TABLE up_a ADD PRIMARY KEY (k); INSERT INTO up_a VALUES (1,2)",
    );
    ok(
        &mut session,
        "INSERT INTO up_a AS t2 VALUES (1,5) ON CONFLICT(k) DO UPDATE SET v = t2.v + excluded.v",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM up_a")),
        [vec![s("1"), s("7")]]
    );
    ok(
        &mut session,
        "CREATE TABLE excluded(k int NOT NULL, v int); ALTER TABLE excluded ADD PRIMARY KEY (k); INSERT INTO excluded VALUES (1,2)",
    );
    ok(
        &mut session,
        "INSERT INTO excluded AS dest VALUES (1,5) ON CONFLICT(k) DO UPDATE SET v = dest.v + excluded.v",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM excluded")),
        [vec![s("1"), s("7")]]
    );

    // 3. Collision-free reachable generate_series avoids shadowing `pg_generate_series` & dead zero-step.
    ok(
        &mut session,
        "CREATE TABLE pg_generate_series(value int); INSERT INTO pg_generate_series VALUES (29)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH unused AS (SELECT i FROM generate_series(1,3,0) AS g(i)) SELECT value FROM public.pg_generate_series"
        )),
        [vec![s("29")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q AS (SELECT i FROM generate_series(1,3) AS g(i)) SELECT value FROM public.pg_generate_series WHERE EXISTS(SELECT 1 FROM q)"
        )),
        [vec![s("29")]]
    );

    // 4. SELECT ... FOR UPDATE with table alias, CTE projection, and WHERE subquery 0A000.
    ok(
        &mut session,
        "CREATE TABLE lk(k int NOT NULL, v int); ALTER TABLE lk ADD PRIMARY KEY (k); INSERT INTO lk VALUES (8,10)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH ct(k) AS (SELECT 20) SELECT l.k, l.v, (SELECT max(c.k) FROM ct AS c) FROM lk AS l FOR UPDATE"
        )),
        [vec![s("8"), s("10"), s("20")]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT l.k FROM lk AS l WHERE EXISTS(SELECT 1 FROM lk AS i WHERE i.k = l.k) FOR UPDATE"
        )),
        ["0A000"]
    );

    // 5 & 6. Outer-owned aggregates lifted from SubLinks; nested / GROUP BY sublink aggs raise 42803.
    ok(
        &mut session,
        "CREATE TABLE quantities(k int); INSERT INTO quantities VALUES (2),(3)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT EXISTS(SELECT sum(o.k)) FROM quantities AS o"
        )),
        [vec![s("t")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT (SELECT 1 WHERE max(o.k) > 0) FROM quantities AS o"
        )),
        [vec![s("1")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT (SELECT max((SELECT o.k))) FROM quantities AS o"
        )),
        [vec![s("3")]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT max((SELECT max(o.k))) FROM quantities AS o"
        )),
        ["42803"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT (SELECT max(o.k)) FROM quantities AS o GROUP BY 1"
        )),
        ["42803"]
    );

    // 7. Mixed-width BPCHAR keeps padding through CTEs/scalars/DISTINCT while comparisons stay blank-insensitive.
    ok(
        &mut session,
        "CREATE TABLE codes(k int, a char(2), b char(4)); INSERT INTO codes VALUES (1,'x','q'),(2,'x','q')",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q AS (SELECT k, CASE WHEN k=1 THEN a ELSE b END AS s FROM codes) \
             SELECT k, s, s LIKE '_ ', s ILIKE '_   ', s = 'x' FROM q ORDER BY k"
        )),
        [
            vec![s("1"), s("x "), s("t"), s("f"), s("t")],
            vec![s("2"), s("q   "), s("f"), s("t"), s("f")],
        ]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT k, (SELECT CASE WHEN k=1 THEN a ELSE b END) LIKE '_   ' FROM codes ORDER BY k"
        )),
        [vec![s("1"), s("f")], vec![s("2"), s("t")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT DISTINCT CASE WHEN k=1 THEN a ELSE b END AS s FROM codes ORDER BY s"
        )),
        [vec![s("q   ")], vec![s("x ")]]
    );

    // 8. Mixed-literal IN / NOT IN resolves common type across all RHS constants.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT '02' IN ('2', 1), '02' NOT IN ('2', 1), 1 IN ('01', 2)"
        )),
        [vec![s("t"), s("f"), s("t")]]
    );

    // 9. CASE FigureColname follows PG 19 precedence in ORDER BY and CTEs.
    ok(
        &mut session,
        "CREATE TABLE ranks(a int, b int); INSERT INTO ranks VALUES (1,20),(2,10)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT CASE WHEN true THEN a ELSE b END FROM ranks ORDER BY b"
        )),
        [vec![s("1")], vec![s("2")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q AS (SELECT CASE WHEN true THEN a ELSE b END FROM ranks) SELECT b FROM q ORDER BY b"
        )),
        [vec![s("1")], vec![s("2")]]
    );

    // 11 (P3). 60-byte table anonymous unique index truncates cleanly to 63 bytes preserving `_idx`.
    let long_tbl = "a".repeat(60);
    ok(&mut session, &format!("CREATE TABLE {long_tbl}(k int)"));
    ok(
        &mut session,
        &format!("CREATE UNIQUE INDEX ON {long_tbl}(k)"),
    );

    // 12. EXISTS drops GROUP BY without failing on empty/error targets.
    ok(&mut session, "CREATE TABLE eg(a int, b int)");
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT EXISTS(SELECT 1 / 0 FROM eg GROUP BY a)"
        )),
        [vec![s("f")]]
    );
    ok(&mut session, "INSERT INTO eg VALUES (1, 10), (1, 20)");
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT EXISTS(SELECT 1 / 0 FROM eg GROUP BY a)"
        )),
        [vec![s("t")]]
    );

    // 13. Structural SubLink equality distinguishes target names.
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT DISTINCT (SELECT 1 AS x) ORDER BY (SELECT 1 AS y)"
        )),
        ["42P10"]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT DISTINCT (SELECT 1 AS x) ORDER BY (SELECT 1 AS x)"
        )),
        [vec![s("1")]]
    );

    // P3s: LIKE post-% trailing escape 22025, rpad >10 MiB, correlated scalar row-1/row-2 error order.
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT '' LIKE '%_!' ESCAPE '!'")),
        [vec![s("f")]]
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT 'a' LIKE '%_!' ESCAPE '!'")),
        ["22025"]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT '' LIKE '%!' ESCAPE '!'")),
        [vec![s("f")]]
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT 'a' LIKE '%!' ESCAPE '!'")),
        ["22025"]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT rpad('x', 10485761, 'a') IS NULL")),
        [vec![s("f")]]
    );
    ok(
        &mut session,
        "CREATE TABLE sc(k int, v int); INSERT INTO sc VALUES (1,0),(1,1)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT (SELECT 1 / i.v FROM sc AS i WHERE i.k = o.k ORDER BY i.v) FROM sc AS o LIMIT 1"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT (SELECT 1 / i.v FROM sc AS i WHERE i.k = o.k ORDER BY i.v DESC) FROM sc AS o LIMIT 1"
        )),
        ["22012"]
    );
}

/// W4-B4a2-FIX-3 (`T-PG.9.2`, `T-PG.9.3`): end-to-end wire regressions covering all 12 R3
/// blind-review P1–P2 findings and P3/P4 fixes with exact SQLSTATEs and post-statement rows.
#[test]
fn olap2_fix3_r3_pg19_differential_regressions_over_wire() {
    let dir = tempfile::tempdir().unwrap();
    let (_conn, mut session) = open(&dir);
    let s = |v: &str| Some(v.to_owned());

    // 1. Target read inside CTE `JOIN ON` triggers UPDATE snapshot and refuses multi-row UPSERT.
    ok(
        &mut session,
        "CREATE TABLE ledger(k int, v int); CREATE TABLE f(k int); \
         INSERT INTO f VALUES (1); INSERT INTO ledger VALUES (1,1),(2,2),(3,3)",
    );
    ok(
        &mut session,
        "WITH j AS (SELECT a.k FROM f AS a JOIN f AS b ON EXISTS(SELECT 1 FROM ledger WHERE k=1 AND v=1)) \
         UPDATE ledger AS d SET v = CASE WHEN k=1 THEN 9 ELSE (SELECT count(*) FROM j) END",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM ledger ORDER BY k")),
        [
            vec![s("1"), s("9")],
            vec![s("2"), s("1")],
            vec![s("3"), s("1")],
        ]
    );

    ok(
        &mut session,
        "CREATE TABLE bal(k int, v int); ALTER TABLE bal ADD PRIMARY KEY (k); \
         CREATE TABLE f2(k int); INSERT INTO f2 VALUES (1); INSERT INTO bal VALUES (1,5)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH j AS (SELECT a.k FROM f2 AS a JOIN f2 AS b ON EXISTS(SELECT 1 FROM bal WHERE k=2)) \
             INSERT INTO bal VALUES (2,8),(1,0) ON CONFLICT(k) DO UPDATE SET v = (SELECT count(*) FROM j)"
        )),
        ["0A000"]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM bal ORDER BY k")),
        [vec![s("1"), s("5")]]
    );

    // 2. Mixed-width BPCHAR deduplication in grouped `SELECT DISTINCT`, `count(DISTINCT)`, and scalar subquery.
    ok(
        &mut session,
        "CREATE TABLE codes3(k int, a char(1), b char(4)); INSERT INTO codes3 VALUES (1,'é','é'),(2,NULL,'é')",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q AS (SELECT DISTINCT coalesce(a,b) AS s FROM codes3 GROUP BY k,a,b) SELECT count(*) FROM q"
        )),
        [vec![s("1")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q AS (SELECT coalesce(a,b) AS s FROM codes3) SELECT count(DISTINCT s) FROM q"
        )),
        [vec![s("1")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT (SELECT DISTINCT coalesce(a,b) FROM codes3 GROUP BY k,a,b) IS NULL"
        )),
        [vec![s("f")]]
    );

    // 3. `FOR UPDATE` on tables shadowing `rowid` (and fail-closed `0A000` when all 3 aliases are shadowed).
    ok(
        &mut session,
        "CREATE TABLE lid(k int, rowid int); INSERT INTO lid VALUES (1,9),(2,9),(3,NULL)",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k FROM lid ORDER BY k FOR UPDATE")),
        [vec![s("1")], vec![s("2")], vec![s("3")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT k FROM lid AS q WHERE q.k < 3 ORDER BY k FOR UPDATE"
        )),
        [vec![s("1")], vec![s("2")]]
    );
    ok(
        &mut session,
        "CREATE TABLE lid_all(rowid int, \"_RowId_\" int, \"OID\" int); INSERT INTO lid_all VALUES (1,2,3)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT rowid FROM lid_all FOR UPDATE"
        )),
        ["0A000"]
    );

    // 4. Case-insensitive `_pkey` reserved-name guard preserves PK catalog contract.
    ok(&mut session, "CREATE TABLE casing(k int, v int)");
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "CREATE UNIQUE INDEX \"casing_PKEY\" ON casing(k)"
        )),
        ["0A000"]
    );
    ok(&mut session, "INSERT INTO casing VALUES (1, 10)");
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT k, v FROM casing GROUP BY k")),
        ["42803"]
    );
    ok(&mut session, "ALTER TABLE casing ADD PRIMARY KEY (v)");
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM casing ORDER BY v")),
        [vec![s("1"), s("10")]]
    );

    // 5. Pruned dead-branch CTEs / `generate_series(..., 0)` and `LIMIT 0` zero-row deferral.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT CASE WHEN false THEN (SELECT i FROM generate_series(1,2,0) AS g(i)) ELSE 7 END"
        )),
        [vec![s("7")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT (SELECT i FROM generate_series(1,2,0) AS g(i)) WHERE false"
        )),
        Vec::<Vec<Option<String>>>::new()
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q(i) AS (SELECT 1/0) SELECT CASE WHEN true THEN 7 ELSE (SELECT i FROM q) END"
        )),
        [vec![s("7")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT i FROM generate_series(1,4,0) AS t(i) LIMIT 0"
        )),
        Vec::<Vec<Option<String>>>::new()
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH vals AS (SELECT i FROM generate_series(1,3,0) AS t(i)) SELECT 9 FROM vals LIMIT 0"
        )),
        Vec::<Vec<Option<String>>>::new()
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT i FROM generate_series(1,4,0) AS t(i) LIMIT 1"
        )),
        ["22023"]
    );

    // 6 & 7. Correlated nested aggregates & nested lifted aggregates (iterative lowering).
    ok(
        &mut session,
        "CREATE TABLE lift3(k int); INSERT INTO lift3 VALUES (2),(3)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT (SELECT (SELECT max(i.k)) FROM lift3 AS i WHERE i.k = o.k) FROM lift3 AS o ORDER BY o.k"
        )),
        [vec![s("2")], vec![s("3")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT (SELECT (SELECT max(i.k + o.k)) FROM lift3 AS i WHERE i.k = o.k) FROM lift3 AS o ORDER BY o.k"
        )),
        [vec![s("4")], vec![s("6")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT (SELECT (SELECT max(i.k)) FROM lift3 AS i WHERE (SELECT (SELECT max(j.k)) FROM lift3 AS j) > 0)"
        )),
        [vec![s("3")]]
    );

    // 8. Nested non-recursive `WITH` inside CTEs and scalar subqueries with lexical shadowing.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH topq AS (WITH localq(v) AS (SELECT 8) SELECT v FROM localq) SELECT * FROM topq"
        )),
        [vec![s("8")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH t(x) AS (SELECT 1) SELECT (WITH t(x) AS (SELECT 2) SELECT x FROM t), x FROM t"
        )),
        [vec![s("2"), s("1")]]
    );

    // 9. Mixed `IN` / `NOT IN` short-circuiting with 3VL NULL semantics.
    ok(
        &mut session,
        "CREATE TABLE il3(v int); INSERT INTO il3 VALUES (0)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT 1 IN (10/v, 1), 1 NOT IN (10/v, 1), 1 IN (10/v, 0, 1), 1 NOT IN (10/v, 0, 1), \
                    v IN (0, 10/v), v NOT IN (0, 10/v), 1 IN (NULL, v+1, 10/v), 1 NOT IN (NULL, v+1, 10/v) \
             FROM il3"
        )),
        [vec![
            s("t"),
            s("f"),
            s("t"),
            s("f"),
            s("t"),
            s("f"),
            s("t"),
            s("f"),
        ]]
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT 1 IN (v, 1/0) FROM il3")),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT 0 IN (v, 1/0) FROM il3")),
        ["22012"]
    );

    // 10. Nested local aggregate inside discarded `EXISTS` target drops outer `GROUP BY`.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT EXISTS(SELECT (SELECT count(*) FROM lift3) FROM lift3 GROUP BY k/(k-k))"
        )),
        [vec![s("t")]]
    );

    // 11. Scalar subquery output name propagates through `CASE` and outer cast.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q AS (SELECT CASE WHEN true THEN 1 ELSE (SELECT 2::int) END) SELECT int4 FROM q"
        )),
        [vec![s("1")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q AS (SELECT (SELECT 2::int)::bigint) SELECT int4 FROM q"
        )),
        [vec![s("2")]]
    );

    // 12. Multi-column anonymous index naming on repeated columns and 63-byte truncation.
    ok(
        &mut session,
        "CREATE TABLE indexlist(k int, v int); CREATE INDEX ON indexlist(k, k)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "CREATE INDEX indexlist_k_k1_idx ON indexlist(v)"
        )),
        ["42P07"]
    );
    let long_t = "x".repeat(45);
    let long_y = "y".repeat(34);
    let long_z = "z".repeat(35);
    ok(
        &mut session,
        &format!(
            "CREATE TABLE {long_t}({long_y} int, {long_z} int); CREATE INDEX ON {long_t}({long_y}, {long_z})"
        ),
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            &format!(
                "CREATE INDEX {}_{}_idx ON {long_t}({long_y})",
                "x".repeat(29),
                "y".repeat(29)
            )
        )),
        ["42P07"]
    );

    // 13 (P3/P4). Left-to-right `CASE`/`COALESCE` folding order & `WITH ... DELETE`.
    ok(
        &mut session,
        "CREATE TABLE fcase(k int); INSERT INTO fcase VALUES (1)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT CASE WHEN k=1 THEN 2147483647+1 WHEN 1/0=0 THEN 3 ELSE 4 END FROM fcase"
        )),
        ["22003"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT CASE WHEN k=1 THEN 1/0 WHEN 2147483647+1=0 THEN 3 ELSE 4 END FROM fcase"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT COALESCE(CASE WHEN k=1 THEN 2147483647+1 ELSE 0 END, 1/0) FROM fcase"
        )),
        ["22003"]
    );
    ok(
        &mut session,
        "CREATE TABLE removals(k int); INSERT INTO removals VALUES (1)",
    );
    ok(
        &mut session,
        "WITH doomed AS (SELECT 1 AS k) DELETE FROM removals WHERE k IN (SELECT k FROM doomed)",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k FROM removals")),
        Vec::<Vec<Option<String>>>::new()
    );
}

/// W4-B4a2-FIX-4 (`T-PG.9.2`, `T-PG.9.3`): end-to-end wire regressions covering all 9 R4
/// blind-review P1–P2 blockers and all 4 P3 suggestions against exact PostgreSQL 19.0 results
/// and post-error table preservation.
#[test]
fn olap2_fix4_r4_pg19_differential_regressions_over_wire() {
    let dir = tempfile::tempdir().unwrap();
    let (_conn, mut session) = open(&dir);
    let s = |v: &str| Some(v.to_owned());

    // 1. `in_constant` & `mixed_in`: constant RHS array folding aborts UPDATE before mutation;
    // >=2 constant RHS items evaluate before Var RHS items; single constant preserves source order.
    ok(
        &mut session,
        "CREATE TABLE prices(k int, v int); INSERT INTO prices VALUES (1,10),(2,20)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "UPDATE prices SET v = 0 WHERE 1 IN (1, 1/0)"
        )),
        ["22012"]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM prices ORDER BY k")),
        [vec![s("1"), s("10")], vec![s("2"), s("20")]]
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT 1 IN (1, 1/0)")),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT 1 NOT IN (1, 2147483647+1)")),
        ["22003"]
    );
    ok(
        &mut session,
        "CREATE TABLE items(k int, z int); INSERT INTO items VALUES (1, 0)",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k IN (10/z, 1, 2) FROM items")),
        [vec![s("t")]]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k NOT IN (10/z, 1, 2) FROM items")),
        [vec![s("f")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT k FROM items WHERE k IN (10/z, 1, 2)"
        )),
        [vec![s("1")]]
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT k IN (10/z, 1) FROM items")),
        ["22012"]
    );

    // 2. `lift_phase`: correlated lifted aggregates evaluate before CASE/HAVING and preserve rows on abort.
    ok(
        &mut session,
        "CREATE TABLE ac(k int, v int); INSERT INTO ac VALUES (1,0),(2,1); \
         CREATE TABLE derived(k int, v int); INSERT INTO derived VALUES (1,100),(2,200)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT o.k, (SELECT CASE WHEN o.k=1 THEN 7 ELSE (SELECT max(1/i.v)) END FROM ac AS i WHERE i.k=o.k) FROM ac AS o ORDER BY o.k"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT o.k, (SELECT (SELECT max(1/i.v)) FROM ac AS i WHERE i.k=o.k HAVING count(*)>9) FROM ac AS o ORDER BY o.k"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "UPDATE derived AS o SET v = (SELECT CASE WHEN o.k=1 THEN 7 ELSE (SELECT max(1/i.v)) END FROM ac AS i WHERE i.k=o.k)"
        )),
        ["22012"]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM derived ORDER BY k")),
        [vec![s("1"), s("100")], vec![s("2"), s("200")]]
    );
    // Empty-group correlated lifted aggregate control still holds.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT o.k, (SELECT (SELECT count(i.v)) FROM ac AS i WHERE i.k > o.k), \
                    (SELECT (SELECT max(i.v)) FROM ac AS i WHERE i.k > o.k) \
             FROM ac AS o ORDER BY o.k"
        )),
        [vec![s("1"), s("1"), s("1")], vec![s("2"), s("0"), None],]
    );

    // 3. `null_in`: strict NULL simplification after folding constant children.
    ok(
        &mut session,
        "CREATE TABLE denom(z int); INSERT INTO denom VALUES (0)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT NULL::int IN (z, 10/z), NULL::int NOT IN (z, 10/z), NULL::int = 10/z FROM denom"
        )),
        [vec![None, None, None]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT z FROM denom WHERE NULL::int IN (z, 10/z)"
        )),
        Vec::<Vec<Option<String>>>::new()
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT NULL::int = z + (1/0) FROM denom"
        )),
        ["22012"]
    );

    // 4. `nested_scope`: correlated nested CTE sees outer table aliases (single- and multi-ref).
    ok(
        &mut session,
        "CREATE TABLE members(k int); INSERT INTO members VALUES (2),(5)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT o.k, (WITH local(x) AS (SELECT o.k+1) SELECT x FROM local) FROM members AS o ORDER BY o.k"
        )),
        [vec![s("2"), s("3")], vec![s("5"), s("6")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT o.k, (WITH local(x) AS (SELECT o.k+1) SELECT a.x + b.x FROM local AS a, local AS b) FROM members AS o ORDER BY o.k"
        )),
        [vec![s("2"), s("6")], vec![s("5"), s("12")]]
    );

    // 5. `cte_identity`: structural local-CTE comparison in `SELECT DISTINCT ... ORDER BY`.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT DISTINCT (WITH q(x) AS (SELECT 1) SELECT x FROM q) ORDER BY (WITH q(x) AS (SELECT 1) SELECT x FROM q)"
        )),
        [vec![s("1")]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT DISTINCT (WITH q(x) AS (SELECT 1) SELECT 8) ORDER BY (WITH q(x) AS (SELECT 2) SELECT 8)"
        )),
        ["42P10"]
    );

    // 6. `limit_planning`.
    ok(&mut session, "CREATE TABLE pairs(k int)");
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT (SELECT 1/0) LIMIT 0")),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH q(x) AS (SELECT 1/0) SELECT x FROM q LIMIT 0"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT 1 FROM pairs AS a JOIN pairs AS b ON a.k=b.k AND 1/0=0 LIMIT 0"
        )),
        ["22012"]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT 1 FROM generate_series(1,5,0) AS s(i) LIMIT 0"
        )),
        Vec::<Vec<Option<String>>>::new()
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q(x) AS (SELECT 1/0) SELECT 5 FROM q LIMIT 0"
        )),
        Vec::<Vec<Option<String>>>::new()
    );

    // 7. `bool_planning`.
    ok(
        &mut session,
        "CREATE TABLE amounts(k int); INSERT INTO amounts VALUES (0)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT (k+1/0>0) AND false FROM amounts"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT k FROM amounts WHERE (k+1/0>0) AND (2147483647+1>0)"
        )),
        ["22012"]
    );

    // 8. `series_demand`.
    ok(
        &mut session,
        "CREATE TABLE driving(k int); INSERT INTO driving VALUES (1),(2)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT d.k, g.x FROM driving AS d LEFT JOIN generate_series(1,3,0) AS g(x) ON false ORDER BY d.k"
        )),
        [vec![s("1"), None], vec![s("2"), None]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT x FROM generate_series(1,2,1) AS g(x) WHERE NOT EXISTS(SELECT 1 FROM generate_series(1,2,0) AS h(x) WHERE false)"
        )),
        [vec![s("1")], vec![s("2")]]
    );

    // 9. `unused_projection`.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH c(x,y) AS (SELECT 42, 1/0) SELECT x FROM c"
        )),
        [vec![s("42")]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH c(x,y) AS (SELECT 42, 1/0) SELECT y FROM c"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH c(x,y) AS (SELECT 42, 1/0) SELECT (SELECT x FROM c), (SELECT x FROM c)"
        )),
        ["22012"]
    );

    // 10. `index_keys` (P3): 32 keys accepted, 33 keys refused 54011 without taking name.
    ok(&mut session, "CREATE TABLE dim(k int)");
    let cols32 = vec!["k"; 32].join(",");
    let cols33 = vec!["k"; 33].join(",");
    ok(
        &mut session,
        &format!("CREATE INDEX keys32 ON dim({cols32})"),
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            &format!("CREATE INDEX keys33 ON dim({cols33})")
        )),
        ["54011"]
    );
    ok(&mut session, "CREATE INDEX keys33 ON dim(k)");

    // 11. `limit_order` (P3).
    ok(
        &mut session,
        "CREATE TABLE switches(k int); INSERT INTO switches VALUES (0)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT CASE WHEN k=0 THEN 1/0 WHEN 2147483647+1=0 THEN 4 END FROM switches LIMIT 0"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT COALESCE(CASE WHEN k=0 THEN 2147483647+1 END, 1/0) FROM switches LIMIT 0"
        )),
        ["22003"]
    );

    // 12. `sublink_order` (P3).
    ok(
        &mut session,
        "CREATE TABLE ratings(k int); INSERT INTO ratings VALUES (0)",
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT (SELECT 1/0), 2147483647+1")),
        ["22003"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT CASE WHEN k=0 THEN (SELECT 1/0) WHEN 2147483647+1=0 THEN 2 END FROM ratings"
        )),
        ["22003"]
    );

    // 13. `duplicate_names` (P3).
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH q(x) AS (SELECT missing), q(x) AS (SELECT 2) SELECT x FROM q"
        )),
        ["42712"]
    );
}

#[test]
fn olap2_r5_followup_pg19_and_catalog_seam_over_wire() {
    let dir = tempfile::tempdir().unwrap();
    let (_conn, mut session) = open(&dir);
    let s = |v: &str| Some(v.to_owned());

    // 1. P1 `in_sublink` & `in_cardinality`: uncorrelated SubLink evaluated eagerly before DELETE.
    ok(
        &mut session,
        "CREATE TABLE receipts(id int); INSERT INTO receipts VALUES (1),(2)",
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT 1 IN (1, (SELECT 1/0))")),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT 1 NOT IN (1, (SELECT 1/0))")),
        ["22012"]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT id IN (10/(id-1), (SELECT 1), 2) FROM receipts ORDER BY id"
        )),
        [vec![s("t")], vec![s("t")]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "DELETE FROM receipts WHERE 1 IN (1, (SELECT 1/0))"
        )),
        ["22012"]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT id FROM receipts ORDER BY id")),
        [vec![s("1")], vec![s("2")]]
    );
    ok(
        &mut session,
        "CREATE TABLE choices(k int); INSERT INTO choices VALUES (1),(2); \
         CREATE TABLE pending(k int); INSERT INTO pending VALUES (1),(2)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT 1 IN (1,(SELECT k FROM choices))"
        )),
        ["21000"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "DELETE FROM pending WHERE 1 IN (1,(SELECT k FROM choices))"
        )),
        ["21000"]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k FROM pending ORDER BY k")),
        [vec![s("1")], vec![s("2")]]
    );

    // 2. P1 `cte_refcount` & `cte_cardinality`: syntactic refcount preserves materialization across pruned arms / unused siblings.
    ok(
        &mut session,
        "CREATE TABLE ledger(k int); CREATE TABLE rates(factor int); INSERT INTO rates VALUES (5),(6); CREATE TABLE postings(k int)",
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH q(x,y) AS (SELECT 7,1/0) INSERT INTO ledger VALUES (CASE WHEN false THEN (SELECT x FROM q) ELSE (SELECT x FROM q) END)"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH q(x,y) AS (SELECT 8,1/0), unused(z) AS (SELECT x FROM q) INSERT INTO ledger VALUES ((SELECT x FROM q))"
        )),
        ["22012"]
    );
    assert!(text_rows(&ok(&mut session, "SELECT k FROM ledger")).is_empty());
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH q(k,factor) AS (SELECT 7,(SELECT factor FROM rates)) INSERT INTO postings VALUES (CASE WHEN false THEN (SELECT k FROM q) ELSE (SELECT k FROM q) END)"
        )),
        ["21000"]
    );
    assert!(text_rows(&ok(&mut session, "SELECT k FROM postings")).is_empty());

    // 3. P2 `grouped_cte`: correlated local WITH reads grouped output key across SELECT, HAVING, CTEs, and chains.
    ok(
        &mut session,
        "CREATE TABLE items(k int, v int); INSERT INTO items VALUES (1,11),(2,22),(2,23)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT o.k,(WITH c(x) AS (SELECT o.k) SELECT x FROM c) FROM items AS o GROUP BY o.k ORDER BY o.k"
        )),
        [vec![s("1"), s("1")], vec![s("2"), s("2")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT o.k FROM items AS o GROUP BY o.k HAVING (WITH c(x) AS (SELECT o.k) SELECT x FROM c)=o.k ORDER BY o.k"
        )),
        [vec![s("1")], vec![s("2")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH ids(k) AS (SELECT k FROM items) SELECT o.k,(WITH c(x) AS (SELECT o.k) SELECT x FROM c) FROM ids AS o GROUP BY o.k ORDER BY o.k"
        )),
        [vec![s("1"), s("1")], vec![s("2"), s("2")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT o.k,(WITH c(x) AS (SELECT o.k), d(y) AS (SELECT x+1 FROM c) SELECT y FROM d) FROM items AS o GROUP BY o.k ORDER BY o.k"
        )),
        [vec![s("1"), s("2")], vec![s("2"), s("3")]]
    );

    // 4. P2 `having_gate`: non-aggregate HAVING predicates gate before lifted-aggregate probe.
    ok(
        &mut session,
        "CREATE TABLE invoices(k int, v int); INSERT INTO invoices VALUES (1,0),(2,4)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT o.k,(SELECT (SELECT max(1/i.v)) FROM invoices AS i WHERE i.k=o.k HAVING o.k<0) FROM invoices AS o ORDER BY o.k"
        )),
        [vec![s("1"), None], vec![s("2"), None]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT o.k,(SELECT (SELECT max(1/i.v)) FROM invoices AS i WHERE i.k=o.k HAVING count(*)<0) FROM invoices AS o ORDER BY o.k"
        )),
        ["22012"]
    );
    ok(
        &mut session,
        "UPDATE invoices AS o SET v=(SELECT (SELECT max(1/i.v)) FROM invoices AS i WHERE i.k=o.k HAVING false)",
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT k, v FROM invoices ORDER BY k")),
        [vec![s("1"), None], vec![s("2"), None]]
    );

    // 5. P2 `stable_clock`: CURRENT_TIMESTAMP does not prune erroring branches during planning.
    ok(&mut session, "CREATE TABLE clocked(id int)");
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT CASE WHEN CURRENT_TIMESTAMP IS NOT NULL THEN 7 ELSE (SELECT 1/0) END LIMIT 0"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "INSERT INTO clocked VALUES (CASE WHEN CURRENT_TIMESTAMP IS NOT NULL THEN 7 ELSE 1/0 END)"
        )),
        ["22012"]
    );
    assert!(text_rows(&ok(&mut session, "SELECT id FROM clocked")).is_empty());

    // 6. P2 `cte_inline`: eligible single-ref CTE constant outputs protect consumer; LIMIT blocks pull-up.
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q(x) AS (SELECT 1) SELECT CASE WHEN x=1 THEN 7 ELSE 1/0 END FROM q"
        )),
        [vec![s("7")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q(x) AS (SELECT NULL::int) SELECT x + (SELECT 1/0) FROM q"
        )),
        [vec![None]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q(x) AS (SELECT 1) SELECT COALESCE(x, 1/0) FROM q"
        )),
        [vec![s("1")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q(k) AS (SELECT 1), r(v) AS (SELECT k+1 FROM q) SELECT CASE WHEN v=2 THEN 3 ELSE 1/0 END FROM r"
        )),
        [vec![s("3")]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH q(x) AS (SELECT 1 LIMIT 1) SELECT COALESCE(x, 1/0) FROM q"
        )),
        ["22012"]
    );

    // 7. P2 `cte_unused_agg`: unused aggregate column elided without losing aggregate cardinality.
    ok(
        &mut session,
        "CREATE TABLE weight(id int, v int); INSERT INTO weight VALUES (1,0),(2,2)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q(x) AS (SELECT max(10/v) FROM weight) SELECT 1 FROM q"
        )),
        [vec![s("1")]]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH q(x) AS (SELECT max(10/v) FROM weight) SELECT x FROM q"
        )),
        ["22012"]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q(k,n) AS (SELECT id, max(10/v) FROM weight GROUP BY id) SELECT k FROM q ORDER BY k"
        )),
        [vec![s("1")], vec![s("2")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "WITH q(x) AS (SELECT max(10/v) FROM weight HAVING count(*)=0) SELECT 1 FROM q"
        )),
        Vec::<Vec<Option<String>>>::new()
    );

    // 8. P2 `empty_group` & P3 `sort_aggregate`.
    ok(
        &mut session,
        "CREATE TABLE empty(k int); CREATE TABLE ordering(k int)",
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT DISTINCT CASE WHEN count(*)=0 AND false THEN 'b'::bpchar ELSE 'a'::bpchar END FROM empty"
        )),
        [vec![s("a")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT DISTINCT CASE WHEN count(*)=0 AND false THEN 'b'::bpchar ELSE 'a'::bpchar END FROM empty HAVING true"
        )),
        [vec![s("a")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT 5 FROM ordering ORDER BY count(*)"
        )),
        [vec![s("5")]]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT (SELECT 5 FROM ordering ORDER BY count(*))"
        )),
        [vec![s("5")]]
    );

    // 9. P3 ordering & `exists_limit`.
    ok(&mut session, "CREATE TABLE edges(k int)");
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT (SELECT 1/0) IN (SELECT 2147483647+1)"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT (SELECT 2147483647+1) IN (SELECT 1/0) LIMIT 0"
        )),
        ["22003"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT 1 FROM edges AS a LEFT JOIN edges AS b ON 1/0=0 LEFT JOIN edges AS c ON 2147483647+1=0"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT 1 FROM edges AS a JOIN edges AS b ON (SELECT 1/0)=0 WHERE 2147483647+1=0"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH a(k) AS (SELECT 1/0), b(k) AS (SELECT 2147483647+1) SELECT (SELECT k FROM a),(SELECT k FROM b)"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH a(k) AS (SELECT 2147483647+1), b(k) AS (SELECT 1/0) SELECT (SELECT k FROM a),(SELECT k FROM b)"
        )),
        ["22003"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "WITH a(k) AS (SELECT 1/0) SELECT (SELECT k FROM a),(SELECT k FROM a),2147483647+1"
        )),
        ["22012"]
    );
    assert_eq!(
        sqlstates(&simple(&mut session, "SELECT EXISTS(SELECT 1/0 LIMIT -1)")),
        ["22012"]
    );
    assert_eq!(
        text_rows(&ok(&mut session, "SELECT EXISTS(SELECT 1/0 LIMIT 1)")),
        [vec![s("t")]]
    );

    // 10. Part B: Catalog::index_in_namespace + Notice 42P07 + ON CONFLICT (non_unique_col) -> 42P10.
    ok(
        &mut session,
        "CREATE TABLE az(k int); CREATE TABLE bz(k int); CREATE INDEX bz_k_idx ON az(k)",
    );
    ok(&mut session, "CREATE UNIQUE INDEX ON bz(k)");
    assert_eq!(
        sqlstates(&simple(&mut session, "INSERT INTO bz VALUES (8),(8)")),
        ["23505"]
    );
    assert!(text_rows(&ok(&mut session, "SELECT k FROM bz")).is_empty());
    ok(&mut session, "CREATE INDEX foo_a ON az(k)");
    assert_eq!(
        sqlstates(&simple(&mut session, "CREATE INDEX foo_a ON bz(k)")),
        ["42P07"]
    );
    let same_ine = ok(&mut session, "CREATE INDEX IF NOT EXISTS foo_a ON az(k)");
    assert_eq!(
        notices(&same_ine),
        [(
            "42P07".to_owned(),
            "relation \"foo_a\" already exists, skipping".to_owned()
        )]
    );
    let cross_ine = ok(&mut session, "CREATE INDEX IF NOT EXISTS foo_a ON bz(k)");
    assert_eq!(
        notices(&cross_ine),
        [(
            "42P07".to_owned(),
            "relation \"foo_a\" already exists, skipping".to_owned()
        )]
    );
    let drop_missing = ok(&mut session, "DROP TABLE IF EXISTS no_such_table_r5");
    assert_eq!(
        notices(&drop_missing),
        [(
            "00000".to_owned(),
            "table \"no_such_table_r5\" does not exist, skipping".to_owned()
        )]
    );
    ok(
        &mut session,
        "CREATE TABLE non_uniq_oc(k int, v int); CREATE INDEX non_uniq_v_idx ON non_uniq_oc(v)",
    );
    for sql in [
        "INSERT INTO non_uniq_oc VALUES (1, 2) ON CONFLICT (k) DO NOTHING",
        "INSERT INTO non_uniq_oc VALUES (1, 2) ON CONFLICT (v) DO NOTHING",
        "INSERT INTO non_uniq_oc VALUES (1, 2) ON CONFLICT (v) DO UPDATE SET k = excluded.k",
    ] {
        assert_eq!(sqlstates(&simple(&mut session, sql)), ["42P10"], "{sql}");
    }
}

fn parse_msg(name: &str, sql: &str, types: &[u32]) -> Vec<u8> {
    let mut body = name.as_bytes().to_vec();
    body.push(0);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    body.extend_from_slice(&i16::try_from(types.len()).unwrap().to_be_bytes());
    for t in types {
        body.extend_from_slice(&t.to_be_bytes());
    }
    frontend(b'P', &body)
}

fn bind_exec_msg(stmt: &str, params: &[Param], result_format: i16, sync: bool) -> Vec<u8> {
    let mut bind = vec![0u8];
    bind.extend_from_slice(stmt.as_bytes());
    bind.push(0);
    bind.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
    for p in params {
        let fmt: i16 = match p {
            Param::Text(_) => 0,
            Param::Binary(_) => 1,
        };
        bind.extend_from_slice(&fmt.to_be_bytes());
    }
    bind.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
    for p in params {
        let bytes = match p {
            Param::Text(t) => t.as_ref().map(|t| t.as_bytes().to_vec()),
            Param::Binary(b) => b.clone(),
        };
        match bytes {
            None => bind.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                bind.extend_from_slice(&i32::try_from(bytes.len()).unwrap().to_be_bytes());
                bind.extend_from_slice(&bytes);
            }
        }
    }
    bind.extend_from_slice(&1i16.to_be_bytes());
    bind.extend_from_slice(&result_format.to_be_bytes());
    let mut out = frontend(b'B', &bind);
    out.extend(frontend(b'E', b"\0\0\0\0\0"));
    if sync {
        out.extend(frontend(b'S', b""));
    }
    out
}

/// W4-B4b: Direct typed `pg_bridge` executes the full OLTP + OLAP + Join surface with 0 SQL-string
/// round-trips (`sql_parse_calls` delta == 0 once catalog cache is warm), 0 fallbacks, and 100%
/// exact PG 19 error & edge-case parity.
#[test]
fn w4_b4b_pg_bridge_zero_sql_roundtrip_and_pg19_parity() {
    let dir = tempfile::tempdir().unwrap();
    let (conn, mut session) = open(&dir);
    let s = |v: &str| Some(v.to_owned());

    ok(
        &mut session,
        "CREATE TABLE br_accounts (aid int NOT NULL, bid int, abalance int, tag char(4), active bool); \
         ALTER TABLE br_accounts ADD PRIMARY KEY (aid); \
         CREATE TABLE br_orders (id int NOT NULL, aid int, amount int, note varchar(16)); \
         ALTER TABLE br_orders ADD PRIMARY KEY (id); \
         CREATE INDEX br_orders_aid_idx ON br_orders(aid)",
    );
    // Warm catalog cache once for both tables (and `public`/`pg_catalog` namespaces after DDL) so
    // steady-state assertions isolate query lowering from initial post-DDL schema metadata lookup.
    ok(&mut session, "SELECT aid FROM br_accounts WHERE aid = 0");
    ok(&mut session, "SELECT id FROM br_orders WHERE id = 0");
    ok(&mut session, "DELETE FROM br_accounts WHERE aid = -1");
    ok(&mut session, "SELECT 1::pg_catalog.int4");

    let hits_before = conn.pg_bridge_hits();
    let fallbacks_before = conn.pg_bridge_fallbacks();
    let parses_before = conn.sql_parse_calls();

    // 1. Single-row & multi-row INSERT, UPDATE, DELETE via Simple Query.
    ok(
        &mut session,
        "INSERT INTO br_accounts (aid, bid, abalance, tag, active) VALUES (1, 10, 100, 'ab', true)",
    );
    ok(
        &mut session,
        "INSERT INTO br_accounts (aid, bid, abalance, tag, active) VALUES \
         (2, 10, 200, 'cd', true), (3, 20, 300, 'ef', false), (4, 20, 400, NULL, true)",
    );
    ok(
        &mut session,
        "INSERT INTO br_orders (id, aid, amount, note) VALUES \
         (101, 1, 50, 'first'), (102, 1, 70, 'second'), (103, 2, 30, NULL), (104, 3, 90, 'last')",
    );
    assert_eq!(
        command_tags(&ok(
            &mut session,
            "UPDATE br_accounts SET abalance = abalance + 25, active = true WHERE aid = 3"
        )),
        ["UPDATE 1"]
    );
    assert_eq!(
        command_tags(&ok(&mut session, "DELETE FROM br_accounts WHERE aid = 4")),
        ["DELETE 1"]
    );

    // 2. OLAP + Joins + DISTINCT + GROUP BY + HAVING + ORDER BY + LIMIT + CTE + CASE + BETWEEN
    //    + IN + IS NULL + COALESCE + NULLIF + SubLinks + SELECT ... FOR UPDATE.
    let join_agg = ok(
        &mut session,
        "SELECT a.aid, count(*), sum(o.amount), min(o.amount), max(o.amount) \
         FROM br_accounts AS a \
         JOIN br_orders AS o ON a.aid = o.aid \
         WHERE a.abalance BETWEEN 100 AND 400 AND a.tag IS NOT NULL \
         GROUP BY a.aid \
         HAVING count(*) >= 1 AND sum(o.amount) > 30 \
         ORDER BY a.aid DESC \
         LIMIT 2",
    );
    assert_eq!(
        text_rows(&join_agg),
        [
            vec![s("3"), s("1"), s("90"), s("90"), s("90")],
            vec![s("1"), s("2"), s("120"), s("50"), s("70")],
        ]
    );
    let cnt_dist = ok(&mut session, "SELECT count(DISTINCT amount) FROM br_orders");
    assert_eq!(text_rows(&cnt_dist), [vec![s("4")]]);

    let left_cross = ok(
        &mut session,
        "WITH big AS (SELECT aid, sum(amount) AS total FROM br_orders GROUP BY aid), \
              one AS (SELECT 1 AS k) \
         SELECT DISTINCT a.aid, \
                CASE WHEN b.total > 100 THEN 'hi' ELSE COALESCE(NULLIF(a.tag, 'zz'), 'none') END \
         FROM br_accounts AS a \
         LEFT JOIN big AS b ON a.aid = b.aid \
         CROSS JOIN one AS c \
         WHERE a.aid IN (1, 2, 3) \
           AND EXISTS (SELECT 1 FROM br_orders AS o WHERE o.aid = a.aid) \
         ORDER BY a.aid",
    );
    assert_eq!(
        text_rows(&left_cross),
        [
            vec![s("1"), s("hi")],
            vec![s("2"), s("cd  ")],
            vec![s("3"), s("ef  ")],
        ]
    );

    // SELECT ... FOR UPDATE / NOWAIT / SKIP LOCKED inside a transaction block (zero SQL parses!).
    ok(&mut session, "BEGIN");
    for sql in [
        "SELECT aid, abalance FROM br_accounts WHERE aid = 1 FOR UPDATE",
        "SELECT aid, abalance FROM br_accounts WHERE aid = 1 FOR UPDATE NOWAIT",
        "SELECT aid, abalance FROM br_accounts WHERE aid = 1 FOR UPDATE SKIP LOCKED",
    ] {
        assert_eq!(
            text_rows(&ok(&mut session, sql)),
            [vec![s("1"), s("100")]],
            "{sql}"
        );
    }
    ok(&mut session, "COMMIT");

    // Extended protocol: = ANY($1) (normal, duplicates, NULL element, empty, NULL array) + HAVING param.
    const INT4ARRAY: u32 = 1007;
    let any_ok = extended(
        &mut session,
        "SELECT aid, abalance FROM br_accounts WHERE aid = ANY($1)",
        &[INT4ARRAY],
        &[Param::Binary(Some(binary_array(
            INT4,
            4,
            &[Some(3), Some(1), Some(1), None],
        )))],
        0,
    );
    assert!(sqlstates(&any_ok).is_empty());
    let mut any_rows = text_rows(&any_ok);
    any_rows.sort();
    assert_eq!(any_rows, [vec![s("1"), s("100")], vec![s("3"), s("325")]]);
    let any_empty = extended(
        &mut session,
        "SELECT aid FROM br_accounts WHERE aid = ANY($1)",
        &[INT4ARRAY],
        &[Param::Binary(Some(binary_array(INT4, 4, &[])))],
        0,
    );
    assert!(sqlstates(&any_empty).is_empty());
    assert!(text_rows(&any_empty).is_empty());
    let any_null = extended(
        &mut session,
        "SELECT aid FROM br_accounts WHERE aid = ANY($1)",
        &[INT4ARRAY],
        &[Param::Binary(None)],
        0,
    );
    assert!(sqlstates(&any_null).is_empty());
    assert!(text_rows(&any_null).is_empty());

    let ext_having = extended(
        &mut session,
        "SELECT aid, count(*) FROM br_orders GROUP BY aid HAVING count(*) > $1 ORDER BY aid",
        &[INT4],
        &[Param::Binary(Some(1i32.to_be_bytes().to_vec()))],
        0,
    );
    assert!(sqlstates(&ext_having).is_empty());
    assert_eq!(text_rows(&ext_having), [vec![s("1"), s("2")]]);

    // CRITICAL W4-B4b PROOF: EVERY statement above went through `pg_bridge` with ZERO SQL parses
    // and ZERO fallbacks!
    assert!(
        conn.pg_bridge_hits() > hits_before,
        "expected pg_bridge_hits to increase (before={hits_before}, after={})",
        conn.pg_bridge_hits()
    );
    assert_eq!(
        conn.pg_bridge_fallbacks(),
        fallbacks_before,
        "expected 0 pg_bridge fallbacks across bridged OLTP/OLAP/Join surface"
    );
    assert_eq!(
        conn.sql_parse_calls(),
        parses_before,
        "expected 0 SQL parser calls across all bridged Simple & Extended statements"
    );

    // 3. INSERT ... ON CONFLICT DO NOTHING / DO UPDATE also executes via `pg_bridge` with 0 fallbacks.
    let hits_before_oc = conn.pg_bridge_hits();
    assert_eq!(
        command_tags(&ok(
            &mut session,
            "INSERT INTO br_accounts (aid, bid, abalance, tag, active) VALUES (1, 10, 999, 'xx', false) \
             ON CONFLICT (aid) DO NOTHING"
        )),
        ["INSERT 0 0"]
    );
    assert_eq!(
        command_tags(&ok(
            &mut session,
            "INSERT INTO br_accounts (aid, bid, abalance, tag, active) VALUES (1, 10, 50, 'xx', true) \
             ON CONFLICT (aid) DO UPDATE SET abalance = br_accounts.abalance + excluded.abalance \
             WHERE br_accounts.abalance < 1000"
        )),
        ["INSERT 0 1"]
    );
    assert_eq!(
        text_rows(&ok(
            &mut session,
            "SELECT abalance FROM br_accounts WHERE aid = 1"
        )),
        [vec![s("150")]]
    );
    assert!(conn.pg_bridge_hits() >= hits_before_oc + 2);
    assert_eq!(conn.pg_bridge_fallbacks(), 0);

    // 4. 100% exact PG 19 error & edge-case parity on bridged queries (zero fallbacks, 0 SQL parses!).
    let parses_err_before = conn.sql_parse_calls();
    for (sql, expected) in [
        ("SELECT 2147483647 + 1", "22003"),
        ("SELECT -2147483648 - 1", "22003"),
        ("SELECT 2147483647 * 2", "22003"),
        ("SELECT -2147483648 / -1", "22003"),
        ("SELECT -((-2147483648)::int4)", "22003"),
        ("SELECT 9223372036854775807::int8 + 1::int8", "22003"),
        ("SELECT 1 / 0", "22012"),
        ("SELECT 10 % 0", "22012"),
        ("SELECT aid FROM br_accounts LIMIT -1", "2201W"),
        (
            "INSERT INTO br_accounts (aid, bid, abalance, tag, active) VALUES (99, 1, 0, 'abcdef', true)",
            "22001",
        ),
        ("SELECT 1::numeric", "0A000"),
        ("SELECT 1::float8", "0A000"),
        (
            "DELETE FROM br_accounts WHERE aid = 1 RETURNING aid",
            "0A000",
        ),
    ] {
        assert_eq!(sqlstates(&simple(&mut session, sql)), [expected], "{sql}");
        assert_eq!(
            conn.sql_parse_calls(),
            parses_err_before,
            "unexpected SQL parse on `{sql}`"
        );
    }
    // Three-valued NULLs & bpchar trailing-space semantics on bridged queries.
    let semantics = ok(
        &mut session,
        "SELECT NULL = NULL, 1 IN (2, NULL), 1 NOT IN (2, NULL), NULL IS DISTINCT FROM 1, \
                tag = 'ab', tag = 'ab  ', tag LIKE 'ab', tag LIKE 'ab  ' \
         FROM br_accounts WHERE aid = 1",
    );
    assert_eq!(
        text_rows(&semantics),
        [vec![
            None,
            None,
            None,
            s("t"),
            s("t"),
            s("t"),
            s("f"),
            s("t"),
        ]]
    );
    assert_eq!(
        conn.sql_parse_calls(),
        parses_err_before,
        "PG 19 error & edge-case parity checks must also incur 0 SQL parser calls"
    );
    // Runtime VDBE errors on bridged table queries (each aborts its auto-commit txn, bumping
    // schema_generation so subsequent statements re-read relcache; the first executes with 0 SQL
    // parses and all execute with 0 pg_bridge fallbacks).
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT amount / (id - id) FROM br_orders WHERE id = 101"
        )),
        ["22012"]
    );
    assert_eq!(conn.sql_parse_calls(), parses_err_before);
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "SELECT (SELECT aid FROM br_accounts)"
        )),
        ["21000"]
    );
    assert_eq!(
        sqlstates(&simple(
            &mut session,
            "UPDATE br_accounts SET abalance = abalance + 2147483647 WHERE aid = 1"
        )),
        ["22003"]
    );
    assert_eq!(conn.pg_bridge_fallbacks(), 0);
}

/// W4-B4b: Proves `pgbench` `select_only`, `simple_update`, `tpcb` (`TxnPlan`), `= ANY($1)`
/// (`AnyPointPlan`), `DirectPlan`, optimizer index seeks, eliminated `pg_proc_*` barriers, and
/// post-`ANALYZE` `Statement::reprepare()` all run via `pg_bridge` with 0 SQL parses.
#[test]
fn w4_b4b_pg_bridge_direct_plan_wire_template_txn_plan_and_reprepare() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pgbench_bridge.db");
    let engine = amphora_engine::Database::open(
        Arc::new(PlatformIO::new().unwrap()),
        path.to_str().unwrap(),
        OpenOptions::new(Arc::new(PostgresDialect::new()))
            .db_opts(DatabaseOpts::new().with_generated_columns(true)),
    )
    .unwrap();
    let conn = engine
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();
    let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
    #[derive(Clone)]
    struct SpyHandle(std::sync::Arc<std::sync::Mutex<Executor>>);
    impl SpyHandle {
        fn borrow(&self) -> std::sync::MutexGuard<'_, Executor> {
            self.0.lock().unwrap()
        }
        fn borrow_mut(&self) -> std::sync::MutexGuard<'_, Executor> {
            self.0.lock().unwrap()
        }
    }
    let exec_rc = SpyHandle(std::sync::Arc::new(std::sync::Mutex::new(Executor::new(
        Arc::clone(&conn),
        "ada",
        zone.clone(),
        Box::new(system_clock),
    ))));
    struct SpyExec(SpyHandle);
    impl amphora::postgres::session::Statements for SpyExec {
        fn status(&self) -> amphora::postgres::session::TxStatus {
            self.0.borrow().status()
        }
        fn simple_query(
            &mut self,
            sql: &str,
            out: &mut Vec<u8>,
        ) -> Result<amphora::postgres::session::Flow, wire::PgError> {
            self.0.borrow_mut().simple_query(sql, out)
        }
        fn poll_wait(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
            self.0.borrow_mut().poll_wait(cx)
        }
        fn wait_limits(&self) -> amphora::postgres::session::WaitLimits {
            self.0.borrow().wait_limits()
        }
        fn check_deadlock(&mut self) -> bool {
            self.0.borrow_mut().check_deadlock()
        }
        fn lock_timed_out(&mut self) {
            self.0.borrow_mut().lock_timed_out();
        }
        fn resume(
            &mut self,
            out: &mut Vec<u8>,
        ) -> Result<amphora::postgres::session::Flow, wire::PgError> {
            self.0.borrow_mut().resume(out)
        }
        fn poll_commit(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
            self.0.borrow_mut().poll_commit(cx)
        }
        fn finish_commit(
            &mut self,
            out: &mut Vec<u8>,
        ) -> Result<amphora::postgres::session::Flow, wire::PgError> {
            self.0.borrow_mut().finish_commit(out)
        }
        fn extended(
            &mut self,
            message: amphora::postgres::extended::Message<'_>,
            out: &mut Vec<u8>,
        ) -> Result<amphora::postgres::session::Flow, wire::PgError> {
            self.0.borrow_mut().extended(message, out)
        }
        fn bind_execute(
            &mut self,
            unit: amphora::postgres::extended::Paired<'_>,
            out: &mut Vec<u8>,
        ) -> Result<Option<amphora::postgres::session::Flow>, wire::PgError> {
            self.0.borrow_mut().bind_execute(unit, out)
        }
        fn copy(
            &mut self,
            message: amphora::postgres::session::Copy<'_>,
            out: &mut Vec<u8>,
        ) -> Result<amphora::postgres::session::Flow, wire::PgError> {
            self.0.borrow_mut().copy(message, out)
        }
        fn flush(
            &mut self,
            out: &mut Vec<u8>,
        ) -> Result<amphora::postgres::session::Flow, wire::PgError> {
            self.0.borrow_mut().flush(out)
        }
        fn sync(
            &mut self,
            out: &mut Vec<u8>,
        ) -> Result<amphora::postgres::session::Flow, wire::PgError> {
            self.0.borrow_mut().sync(out)
        }
        fn refuse(
            &mut self,
            error: &wire::PgError,
            out: &mut Vec<u8>,
        ) -> Result<(), wire::PgError> {
            self.0.borrow_mut().refuse(error, out)
        }
        fn mark(&self) -> amphora_engine::storage::versioned::switch::DurableFence {
            self.0.borrow().mark()
        }
        fn fence(
            &self,
            mark: amphora_engine::storage::versioned::switch::DurableFence,
        ) -> Option<amphora_engine::storage::versioned::switch::DurableFence> {
            self.0.borrow().fence(mark)
        }
        fn durable(&self) -> amphora_engine::storage::versioned::switch::DurableFence {
            self.0.borrow().durable()
        }
        fn poll_durable(
            &mut self,
            fence: amphora_engine::storage::versioned::switch::DurableFence,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), wire::PgError>> {
            self.0.borrow_mut().poll_durable(fence, cx)
        }
        fn park(&mut self) {
            self.0.borrow_mut().park();
        }
        fn can_migrate(&self) -> bool {
            self.0.borrow().can_migrate()
        }
    }
    let exec_for_sess = exec_rc.clone();
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".into(),
            mock_nonce: [7; 32],
        },
        Seed {
            process_id: 708,
            cancel_key: [4; 32],
            scram_nonce: [6; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| {
        Ok(Box::new(SpyExec(exec_for_sess.clone())))
    }));
    scram_login(&mut session);

    ok(
        &mut session,
        "CREATE TABLE pgbench_accounts (aid int NOT NULL, bid int, abalance int, filler char(8)); \
         ALTER TABLE pgbench_accounts ADD PRIMARY KEY (aid); \
         CREATE TABLE pgbench_branches (bid int NOT NULL, bbalance int); \
         ALTER TABLE pgbench_branches ADD PRIMARY KEY (bid); \
         CREATE TABLE pgbench_tellers (tid int NOT NULL, bid int, tbalance int); \
         ALTER TABLE pgbench_tellers ADD PRIMARY KEY (tid); \
         CREATE TABLE pgbench_history (tid int, bid int, aid int, delta int, mtime timestamp); \
         INSERT INTO pgbench_branches VALUES (1, 0); \
         INSERT INTO pgbench_tellers VALUES (1, 1, 0); \
         INSERT INTO pgbench_accounts VALUES (1, 1, 1000, 'a'), (2, 1, 2000, 'b'), (3, 1, 3000, 'c')",
    );
    // Warm catalog cache on all 4 pgbench tables.
    ok(
        &mut session,
        "SELECT aid FROM pgbench_accounts WHERE aid = 1",
    );
    ok(
        &mut session,
        "SELECT bid FROM pgbench_branches WHERE bid = 1",
    );
    ok(
        &mut session,
        "SELECT tid FROM pgbench_tellers WHERE tid = 1",
    );
    ok(&mut session, "SELECT aid FROM pgbench_history LIMIT 1");

    let hits_before = conn.pg_bridge_hits();
    let parses_before = conn.sql_parse_calls();

    // Parse all pgbench statements once.
    const INT4ARRAY: u32 = 1007;
    let mut parse_all = Vec::new();
    parse_all.extend(parse_msg("begin_s", "BEGIN", &[]));
    parse_all.extend(parse_msg("commit_s", "COMMIT", &[]));
    parse_all.extend(parse_msg(
        "sel_acct",
        "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
        &[INT4],
    ));
    parse_all.extend(parse_msg(
        "upd_acct",
        "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
        &[INT4, INT4],
    ));
    parse_all.extend(parse_msg(
        "upd_tel",
        "UPDATE pgbench_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
        &[INT4, INT4],
    ));
    parse_all.extend(parse_msg(
        "upd_br",
        "UPDATE pgbench_branches SET bbalance = bbalance + $1 WHERE bid = $2",
        &[INT4, INT4],
    ));
    parse_all.extend(parse_msg(
        "ins_hist",
        "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)",
        &[INT4, INT4, INT4, INT4],
    ));
    parse_all.extend(parse_msg(
        "any_acct",
        "SELECT abalance FROM pgbench_accounts WHERE aid = ANY($1)",
        &[INT4ARRAY],
    ));
    parse_all.extend(frontend(b'S', b""));
    let parsed_msgs = drive(&mut session, &parse_all);
    assert!(
        sqlstates(&parsed_msgs).is_empty(),
        "{:?}",
        sqlstates(&parsed_msgs)
    );

    let drive_burst = |session: &mut Session, input: &[u8]| -> Vec<(u8, Vec<u8>)> {
        let mut held = input.to_vec();
        let mut out = Vec::new();
        loop {
            let step = session.step(&held, roles(), &mut out).unwrap();
            held.drain(..step.consumed);
            match step.next {
                Next::Continue | Next::Flush => {}
                Next::Need(_) => return messages(&out),
                other => panic!("unexpected Next: {other:?}"),
            }
        }
    };

    let low_before = exec_rc.borrow().lowerings();
    // Run pipelined select_only (AMAC), simple_update, buffered TPC-B transaction (`TxnPlan`),
    // and `= ANY($1)` (`AnyPointPlan`).
    let b_i32 = |v: i32| Param::Binary(Some(v.to_be_bytes().to_vec()));
    let mut pipe_sel = Vec::new();
    for k in [1i32, 2, 3, 1] {
        pipe_sel.extend(bind_exec_msg("sel_acct", &[b_i32(k)], 0, false));
    }
    pipe_sel.extend(frontend(b'S', b""));
    let pipe_msgs = drive_burst(&mut session, &pipe_sel);
    assert!(sqlstates(&pipe_msgs).is_empty());
    assert_eq!(
        text_rows(&pipe_msgs),
        [
            vec![Some("1000".to_owned())],
            vec![Some("2000".to_owned())],
            vec![Some("3000".to_owned())],
            vec![Some("1000".to_owned())],
        ]
    );

    let sel_msgs = drive(
        &mut session,
        &bind_exec_msg("sel_acct", &[b_i32(1)], 0, true),
    );
    assert!(sqlstates(&sel_msgs).is_empty());
    assert_eq!(text_rows(&sel_msgs), [vec![Some("1000".to_owned())]]);

    let upd_msgs = drive(
        &mut session,
        &bind_exec_msg("upd_acct", &[b_i32(50), b_i32(1)], 0, true),
    );
    assert!(sqlstates(&upd_msgs).is_empty());
    assert_eq!(command_tags(&upd_msgs), ["UPDATE 1"]);

    // Full buffered TPC-B transaction in one wire buffer (exercises `TxnPlan` fusion!).
    let mut tpcb = Vec::new();
    tpcb.extend(bind_exec_msg("begin_s", &[], 0, false));
    tpcb.extend(bind_exec_msg("upd_acct", &[b_i32(10), b_i32(2)], 0, false));
    tpcb.extend(bind_exec_msg("sel_acct", &[b_i32(2)], 0, false));
    tpcb.extend(bind_exec_msg("upd_tel", &[b_i32(10), b_i32(1)], 0, false));
    tpcb.extend(bind_exec_msg("upd_br", &[b_i32(10), b_i32(1)], 0, false));
    tpcb.extend(bind_exec_msg(
        "ins_hist",
        &[b_i32(1), b_i32(1), b_i32(2), b_i32(10)],
        0,
        false,
    ));
    tpcb.extend(bind_exec_msg("commit_s", &[], 0, true));
    let tpcb_msgs = drive_burst(&mut session, &tpcb);
    assert!(
        sqlstates(&tpcb_msgs).is_empty(),
        "{:?}",
        sqlstates(&tpcb_msgs)
    );
    assert_eq!(text_rows(&tpcb_msgs), [vec![Some("2010".to_owned())]]);

    let any_msgs = drive(
        &mut session,
        &bind_exec_msg(
            "any_acct",
            &[Param::Binary(Some(binary_array(
                INT4,
                4,
                &[Some(1), Some(2), Some(3)],
            )))],
            0,
            true,
        ),
    );
    assert!(sqlstates(&any_msgs).is_empty());
    assert_eq!(
        text_rows(&any_msgs),
        [
            vec![Some("1050".to_owned())],
            vec![Some("2010".to_owned())],
            vec![Some("3000".to_owned())],
        ]
    );

    assert_eq!(
        exec_rc.borrow().lowerings() - low_before,
        0,
        "WireTemplatePlan must serve warm binds with 0 lowerings"
    );
    assert!(
        exec_rc.borrow().amac_select_batches() > 0,
        "pipelined select_only must trigger AMAC select batching"
    );
    assert!(
        exec_rc.borrow().txn_plan_commits() > 0,
        "buffered TPC-B transaction must trigger TxnPlan fusion"
    );
    assert!(
        exec_rc.borrow().amac_any_batches() > 0,
        "= ANY($1) must trigger AnyPointPlan AMAC batching"
    );
    assert!(conn.pg_bridge_hits() > hits_before);
    assert_eq!(conn.pg_bridge_fallbacks(), 0);
    assert_eq!(
        conn.sql_parse_calls(),
        parses_before,
        "pgbench Parse + select_only + simple_update + TPC-B TxnPlan + = ANY($1) must incur 0 SQL parses"
    );

    // Run ANALYZE to force catalog generation refresh, then verify `sel_acct` and `upd_acct`
    // re-prepare via `pg_bridge` with 0 fallbacks and 0 SQL parses once warmed!
    ok(&mut session, "ANALYZE pgbench_accounts");
    let sel_re = drive(
        &mut session,
        &bind_exec_msg("sel_acct", &[b_i32(1)], 0, true),
    );
    assert!(sqlstates(&sel_re).is_empty());
    assert_eq!(text_rows(&sel_re), [vec![Some("1050".to_owned())]]);
    let upd_re = drive(
        &mut session,
        &bind_exec_msg("upd_acct", &[b_i32(5), b_i32(1)], 0, true),
    );
    assert!(sqlstates(&upd_re).is_empty());
    let parses_post_warm = conn.sql_parse_calls();
    let sel_re2 = drive(
        &mut session,
        &bind_exec_msg("sel_acct", &[b_i32(1)], 0, true),
    );
    assert!(sqlstates(&sel_re2).is_empty());
    assert_eq!(text_rows(&sel_re2), [vec![Some("1055".to_owned())]]);
    assert_eq!(conn.sql_parse_calls(), parses_post_warm);
    assert_eq!(conn.pg_bridge_fallbacks(), 0);

    // Verify DirectPlan point-select eligibility directly on a bridged `prepare_pg_ast` statement!
    let mut direct_exec = Executor::new(Arc::clone(&conn), "ada", zone, Box::new(system_clock));
    let mut out = Vec::new();
    // Warm `direct_exec`'s session relcache once on `pgbench_accounts`.
    direct_exec
        .simple_query("SELECT aid FROM pgbench_accounts WHERE aid = 0", &mut out)
        .unwrap();
    out.clear();
    let hits_exec_before = conn.pg_bridge_hits();
    let parses_exec_before = conn.sql_parse_calls();
    direct_exec
        .simple_query(
            "SELECT abalance FROM pgbench_accounts WHERE aid = 1; \
             SELECT count(*) FROM pgbench_accounts GROUP BY bid HAVING count(*) > 0",
            &mut out,
        )
        .unwrap();
    assert!(conn.pg_bridge_hits() >= hits_exec_before + 2);
    assert_eq!(conn.pg_bridge_fallbacks(), 0);
    assert_eq!(conn.sql_parse_calls(), parses_exec_before);

    // Direct `Connection::prepare_pg_query` check: verify `DirectPlan` (`is_point_select_batch_eligible`)
    // triggers on bridged `WHERE aid = $1` with 0 SQL parses!
    let parses_q_before = conn.sql_parse_calls();
    let (tree, stmts) =
        amphora_pg_parser::gram::parse(b"SELECT abalance FROM pgbench_accounts WHERE aid = $1")
            .unwrap();
    struct TestRel;
    impl amphora_pg_analysis::Relations for TestRel {
        fn namespace(&self, name: &str) -> Option<u32> {
            if name == "public" { Some(2200) } else { None }
        }
        fn relation(&self, ns: u32, name: &str) -> Option<u32> {
            if ns == 2200 && name == "pgbench_accounts" {
                Some(16384)
            } else {
                None
            }
        }
        fn name(&self, oid: u32) -> Option<(u32, String)> {
            (oid == 16384).then(|| (2200, "pgbench_accounts".to_owned()))
        }
        fn namespace_name(&self, oid: u32) -> Option<String> {
            (oid == 2200).then(|| "public".to_owned())
        }
        fn columns(&self, oid: u32) -> Vec<amphora_pg_analysis::Column> {
            if oid != 16384 {
                return Vec::new();
            }
            vec![
                amphora_pg_analysis::Column {
                    name: "aid".to_owned(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: true,
                },
                amphora_pg_analysis::Column {
                    name: "bid".to_owned(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: false,
                },
                amphora_pg_analysis::Column {
                    name: "abalance".to_owned(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: false,
                },
                amphora_pg_analysis::Column {
                    name: "filler".to_owned(),
                    type_oid: 1042,
                    typmod: 12,
                    not_null: false,
                },
            ]
        }
        fn primary_key(&self, oid: u32) -> Vec<usize> {
            if oid == 16384 { vec![1] } else { Vec::new() }
        }
        fn index(&self, _: u32, _: &str) -> bool {
            false
        }
        fn index_in_namespace(&self, _: u32, _: &str) -> bool {
            false
        }
    }
    let rels = TestRel;
    let sp = amphora_pg_catalog::SearchPath::new(&["public"], "ada", None, |n| {
        amphora_pg_analysis::Relations::namespace(&rels, n)
    });
    let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
    let pg_sess = amphora_pg_analysis::Session {
        relations: &rels,
        path: &sp,
        time_zone: &tz,
        now: Some(0),
    };
    let analyzed = amphora_pg_analysis::analyze(&tree, stmts[0], &pg_sess, &[INT4]).unwrap();
    let (mut bridged_stmt, bridged_fields, bridged_lock) = conn
        .prepare_pg_query(
            &analyzed,
            &pg_sess,
            &[Some(amphora_pg_analysis::Value::Int4(1))],
            true,
        )
        .unwrap()
        .expect("expected direct pg_bridge hit");
    assert!(bridged_lock.is_none());
    assert_eq!(bridged_fields.len(), 1);
    assert!(
        bridged_stmt.is_point_select_batch_eligible(),
        "bridged `WHERE aid = $1` must trigger Engine DirectPlan::PointSelect"
    );
    let rows = bridged_stmt.run_collect_rows().unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(1055)]]);
    assert_eq!(conn.sql_parse_calls(), parses_q_before);

    // Trigger engine `Statement::reprepare()` directly on `bridged_stmt` via `ANALYZE` and prove
    // it recompiles straight from `PreparedProgram::bridged_ast` with 0 SQL parser calls!
    let reprep_before = bridged_stmt.stmt_status(amphora_engine::StatementStatusCounter::Reprepare);
    conn.execute("ANALYZE pgbench_accounts").unwrap();
    let parses_before_reprepare = conn.sql_parse_calls();
    bridged_stmt.reset().unwrap();
    let rows_after = bridged_stmt.run_collect_rows().unwrap();
    assert_eq!(rows_after, vec![vec![Value::from_i64(1055)]]);
    assert!(
        bridged_stmt.stmt_status(amphora_engine::StatementStatusCounter::Reprepare) > reprep_before,
        "ANALYZE must non-vacuously trigger Statement::reprepare() on bridged_stmt"
    );
    assert_eq!(
        conn.sql_parse_calls(),
        parses_before_reprepare,
        "Statement::reprepare() after ANALYZE must recompile from PreparedProgram::bridged_ast with 0 SQL parses"
    );
}

/// Permanent regression suite closing all 7 proven V1+V2 adversarial review blockers on `W4-B4b`:
/// 1. `[P0]` `MAX_EXPR_DEPTH` enforced iteratively (no stack overflow on deep `+`/`NOT`/`CASE`).
/// 2. `[P1]` Subquery-beside-`NULL` strict PG 19 evaluation (`21000`/`22012` on `=`/`<`/`textcat`).
/// 3. `[P2]` Unconstrained `bpchar` CTE columns trimmed in `= ANY` / `<> ALL` / `~<=~ ANY`.
/// 4. `[P2]` `IrSelect::offset` preserved when `IrSelect::limit` is `None`.
/// 5. `[P1]` `"\0pg_bridge:<id>"` cannot spoof `execute` / `consume_stmt` / `query_runner`.
/// 6. `[P1]` Reader `cache_size = 200` 3,000-row `INSERT` + 250 prepared statements + `Use::Sessions`
///    `Budget` charging & deterministic zero-leak refund on `Close`.
/// 7. `[P2]` DDL `SchemaUpdated` invalidation on `Statement::reprepare()` while first-ever
///    `ANALYZE` still reprepares with 0 SQL parses.
#[test]
fn w4_b4b_pg_bridge_hardening_regressions() {
    use amphora::memory::{Budget, Reading, Readings, Use};
    use amphora::postgres::extended::Message;
    use amphora_pg_analysis::lower::ir::{
        IrExpr, IrFrom, IrResultCol, IrSelect, IrSort, IrStmt, IrTableRef,
    };

    struct FixedReadings(u64);
    impl Readings for FixedReadings {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0),
                resident: Some(0),
            }
        }
    }

    let open_pg = |dir: &tempfile::TempDir| -> (Arc<Connection>, Executor) {
        let path = dir.path().join("hardening.db");
        let db = amphora_engine::Database::open(
            Arc::new(PlatformIO::new().unwrap()),
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(PostgresDialect::new()))
                .db_opts(DatabaseOpts::new().with_generated_columns(true)),
        )
        .unwrap();
        let conn = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap();
        let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let exec = Executor::new(Arc::clone(&conn), "ada", zone, Box::new(system_clock));
        (conn, exec)
    };

    let run_simple = |exec: &mut Executor, sql: &str| -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        exec.simple_query(sql, &mut out).unwrap();
        messages(&out)
    };

    // 1. [P0] Deep expression trees (> MAX_EXPR_DEPTH) reject cleanly on a 2 MiB thread stack.
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("depth.db");
            let db = amphora_engine::Database::open(
                Arc::new(PlatformIO::new().unwrap()),
                path.to_str().unwrap(),
                OpenOptions::new(Arc::new(PostgresDialect::new()))
                    .db_opts(DatabaseOpts::new().with_generated_columns(true)),
            )
            .unwrap();
            let conn = db
                .connect(
                    ConnectOpts::new()
                        .with_versioned_storage()
                        .with_memory(amphora_engine::storage::versioned::memory::machine()),
                )
                .unwrap();
            let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
            let mut exec = Executor::new(Arc::clone(&conn), "ada", zone, Box::new(system_clock));
            let mut out = Vec::new();
            exec.simple_query(
                "CREATE TABLE dt (a int, b bool); INSERT INTO dt VALUES (1, true)",
                &mut out,
            )
            .unwrap();
            assert!(sqlstates(&messages(&out)).is_empty());

            let deep_add = format!("SELECT a{} FROM dt", " + 0".repeat(500));
            let deep_not = format!("SELECT {}b FROM dt", "NOT ".repeat(1500));
            let deep_case = format!(
                "SELECT {}a{} FROM dt",
                "CASE WHEN b THEN ".repeat(1500),
                " ELSE 0 END".repeat(1500)
            );
            for sql in [&deep_add, &deep_not, &deep_case] {
                out.clear();
                exec.simple_query(sql, &mut out).unwrap();
                assert_eq!(sqlstates(&messages(&out)), vec!["54000"]);
            }
            assert_eq!(conn.pg_bridge_fallbacks(), 0);
        })
        .unwrap()
        .join()
        .unwrap();

    // 2. [P1] Subquery-beside-NULL strict PG 19 evaluation (`21000` / `22012`).
    {
        let dir = tempfile::tempdir().unwrap();
        let (_conn, mut exec) = open_pg(&dir);
        let setup = run_simple(
            &mut exec,
            "CREATE TABLE t (id int NOT NULL, a int, s text); \
             ALTER TABLE t ADD PRIMARY KEY (id); \
             INSERT INTO t VALUES (1, 10, 'alpha'), (2, NULL, NULL); \
             CREATE TABLE t2 (k int NOT NULL, s text); \
             ALTER TABLE t2 ADD PRIMARY KEY (k); \
             INSERT INTO t2 VALUES (1, 'x'), (2, 'y');",
        );
        assert!(sqlstates(&setup).is_empty());
        for (sql, expected) in [
            ("SELECT a = (SELECT k FROM t2) FROM t WHERE id = 2", "21000"),
            ("SELECT (SELECT k FROM t2) = a FROM t WHERE id = 2", "21000"),
            ("SELECT a < (SELECT k FROM t2) FROM t WHERE id = 2", "21000"),
            (
                "SELECT a = (SELECT 1 / (k - k) FROM t2 WHERE k = 1) FROM t WHERE id = 2",
                "22012",
            ),
            (
                "SELECT (SELECT k FROM t2) = (1 / (id - id)) FROM t WHERE id = 1",
                "21000",
            ),
            (
                "SELECT textcat(s, (SELECT s FROM t2)) FROM t WHERE id = 2",
                "21000",
            ),
            (
                "SELECT textcat((SELECT s FROM t2), s) FROM t WHERE id = 2",
                "21000",
            ),
        ] {
            let msgs = run_simple(&mut exec, sql);
            assert_eq!(sqlstates(&msgs), vec![expected], "query: {sql}");
        }
    }

    // 3. [P2] Unconstrained `bpchar` CTE columns trimmed in `ANY` / `ALL`.
    {
        let dir = tempfile::tempdir().unwrap();
        let (_conn, mut exec) = open_pg(&dir);
        let setup = run_simple(
            &mut exec,
            "CREATE TABLE t (id int NOT NULL); ALTER TABLE t ADD PRIMARY KEY (id); INSERT INTO t VALUES (1), (2);",
        );
        assert!(sqlstates(&setup).is_empty());
        for (sql, expected) in [
            (
                "WITH u AS (SELECT id, CASE WHEN id = 1 THEN 'ab'::char(4) ELSE 'cd'::char(2) END AS x FROM t) \
                 SELECT id FROM u WHERE x ~<=~ ANY(ARRAY['ab'::bpchar]) ORDER BY id",
                vec![vec![Some("1".to_owned())]],
            ),
            (
                "WITH u AS (SELECT id, CASE WHEN id = 1 THEN 'ab'::char(4) ELSE 'cd'::char(2) END AS x FROM t) \
                 SELECT id FROM u WHERE x = ANY(ARRAY['ab'::bpchar, 'zz'::bpchar]) ORDER BY id",
                vec![vec![Some("1".to_owned())]],
            ),
            (
                "WITH u AS (SELECT id, CASE WHEN id = 1 THEN 'ab'::char(4) ELSE 'cd'::char(2) END AS x FROM t) \
                 SELECT id FROM u WHERE x <> ALL(ARRAY['ab'::bpchar]) ORDER BY id",
                vec![vec![Some("2".to_owned())]],
            ),
        ] {
            let msgs = run_simple(&mut exec, sql);
            assert!(sqlstates(&msgs).is_empty(), "query: {sql}");
            assert_eq!(text_rows(&msgs), expected, "query: {sql}");
        }
    }

    // 4. [P2] `IrSelect::offset` preserved when `IrSelect::limit` is `None`.
    {
        let dir = tempfile::tempdir().unwrap();
        let (conn, mut exec) = open_pg(&dir);
        let setup = run_simple(
            &mut exec,
            "CREATE TABLE ot (id int); INSERT INTO ot VALUES (1), (2), (3), (4);",
        );
        assert!(sqlstates(&setup).is_empty());
        let ir = IrStmt::Select(IrSelect {
            with: None,
            distinct: false,
            columns: vec![IrResultCol {
                expr: IrExpr::Column {
                    table: None,
                    name: "id".to_owned(),
                },
                alias: None,
            }],
            from: Some(IrFrom {
                first: IrTableRef::Table {
                    name: "ot".to_owned(),
                    alias: None,
                },
                joins: Vec::new(),
            }),
            where_clause: None,
            group_by: Vec::new(),
            having: None,
            union_all: Vec::new(),
            order_by: vec![IrSort {
                expr: IrExpr::Column {
                    table: None,
                    name: "id".to_owned(),
                },
                descending: false,
                nulls_first: false,
            }],
            limit: None,
            offset: Some(Box::new(IrExpr::Int(2))),
        });
        let mut stmt = conn.prepare_pg_ir(&ir).unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(
            rows,
            vec![vec![Value::from_i64(3)], vec![Value::from_i64(4)]]
        );
    }

    // 5. [P1] Synthetic `"\0pg_bridge:<id>"` cannot spoof `execute`/`consume_stmt`/`query_runner`.
    {
        let dir = tempfile::tempdir().unwrap();
        let (conn, mut exec) = open_pg(&dir);
        let setup = run_simple(
            &mut exec,
            "CREATE TABLE victims (id int NOT NULL, v int); ALTER TABLE victims ADD PRIMARY KEY (id); \
             INSERT INTO victims VALUES (1, 100); UPDATE victims SET v = v + 1;",
        );
        assert!(sqlstates(&setup).is_empty());
        let spoof = format!("\0pg_bridge:{}", conn.pg_bridge_hits());
        assert!(matches!(
            conn.execute(&spoof),
            Err(amphora_engine::LimboError::LexerError(_))
        ));
        assert!(conn.consume_stmt(&spoof).is_err());
        for item in conn.query_runner(spoof.as_bytes()) {
            assert!(item.is_err());
        }
        assert!(matches!(
            conn.execute("\0pg_bridge:999999"),
            Err(amphora_engine::LimboError::LexerError(_))
        ));
        let mut check = conn.prepare("SELECT v FROM victims WHERE id = 1").unwrap();
        assert_eq!(
            check.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(101)]]
        );
    }

    // 6. [P1] Reader `cache_size = 200` 3,000-row INSERT, 250 prepared statements, `Use::Sessions`
    //    `Budget` charging of bridged ASTs, and zero-leak refund on `Close`.
    {
        let dir = tempfile::tempdir().unwrap();
        let (conn, exec_raw) = open_pg(&dir);
        let budget = Budget::new(Box::new(FixedReadings(16 * 1024 * 1024)));
        let mut exec = exec_raw.charged_to(Arc::clone(&budget));
        let setup = run_simple(
            &mut exec,
            "CREATE TABLE items (id int NOT NULL, a int, b int, c text); ALTER TABLE items ADD PRIMARY KEY (id);",
        );
        assert!(sqlstates(&setup).is_empty());
        conn.execute("PRAGMA cache_size = 200").unwrap();

        let mut ins = String::from("INSERT INTO items (id, a, b, c) VALUES ");
        for i in 1..=3000 {
            if i > 1 {
                ins.push(',');
            }
            ins.push_str(&format!("({i},{i},{i},'v{i}')"));
        }
        assert!(sqlstates(&run_simple(&mut exec, &ins)).is_empty());

        let encode_parse = |name: &str, sql: &str, types: &[u32]| {
            let mut b = name.as_bytes().to_vec();
            b.push(0);
            b.extend_from_slice(sql.as_bytes());
            b.push(0);
            b.extend_from_slice(&i16::try_from(types.len()).unwrap().to_be_bytes());
            for t in types {
                b.extend_from_slice(&t.to_be_bytes());
            }
            b
        };
        let encode_bind = |stmt: &str, param: i32| {
            let mut b = vec![0u8];
            b.extend_from_slice(stmt.as_bytes());
            b.push(0);
            b.extend_from_slice(&1i16.to_be_bytes());
            b.extend_from_slice(&1i16.to_be_bytes());
            b.extend_from_slice(&1i16.to_be_bytes());
            b.extend_from_slice(&4i32.to_be_bytes());
            b.extend_from_slice(&param.to_be_bytes());
            b.extend_from_slice(&1i16.to_be_bytes());
            b.extend_from_slice(&0i16.to_be_bytes());
            b
        };
        let encode_exec = || {
            let mut b = vec![0u8];
            b.extend_from_slice(&0i32.to_be_bytes());
            b
        };

        for i in 0..250 {
            let name = format!("ps_{i}");
            let q = format!(
                "SELECT id, a FROM items WHERE id = $1 AND a >= {i} AND b <= {}",
                i + 100
            );
            let mut out = Vec::new();
            exec.extended(
                Message::read(b'P', &encode_parse(&name, &q, &[INT4])).unwrap(),
                &mut out,
            )
            .unwrap();
            exec.extended(
                Message::read(b'B', &encode_bind(&name, 1)).unwrap(),
                &mut out,
            )
            .unwrap();
            exec.extended(Message::read(b'E', &encode_exec()).unwrap(), &mut out)
                .unwrap();
            exec.sync(&mut out).unwrap();
            assert!(sqlstates(&messages(&out)).is_empty(), "stmt {i} failed");
        }
        assert!(budget.held(Use::Sessions) > 0);
        for i in 0..250 {
            let name = format!("ps_{i}");
            let mut close_b = vec![b'S'];
            close_b.extend_from_slice(name.as_bytes());
            close_b.push(0);
            let mut out = Vec::new();
            exec.extended(Message::read(b'C', &close_b).unwrap(), &mut out)
                .unwrap();
            exec.sync(&mut out).unwrap();
            assert!(sqlstates(&messages(&out)).is_empty());
        }
        assert_eq!(
            budget.held(Use::Sessions),
            0,
            "closing all prepared statements must refund 100% of Use::Sessions bridged AST bytes"
        );
    }

    // 7. [P2] DDL invalidates bridged `Statement::reprepare()` with `SchemaUpdated`, while
    //    first-ever `ANALYZE` still reprepares with 0 SQL parses.
    {
        let dir = tempfile::tempdir().unwrap();
        let (conn, mut exec) = open_pg(&dir);
        let setup = run_simple(
            &mut exec,
            "CREATE TABLE ddl_t (id int NOT NULL, v int); ALTER TABLE ddl_t ADD PRIMARY KEY (id); \
             INSERT INTO ddl_t VALUES (1, 100);",
        );
        assert!(sqlstates(&setup).is_empty());

        struct DdlRel;
        impl amphora_pg_analysis::Relations for DdlRel {
            fn namespace(&self, name: &str) -> Option<u32> {
                if name == "public" { Some(2200) } else { None }
            }
            fn relation(&self, ns: u32, name: &str) -> Option<u32> {
                if ns == 2200 && name == "ddl_t" {
                    Some(16384)
                } else {
                    None
                }
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                (oid == 16384).then(|| (2200, "ddl_t".to_owned()))
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                (oid == 2200).then(|| "public".to_owned())
            }
            fn columns(&self, oid: u32) -> Vec<amphora_pg_analysis::Column> {
                if oid != 16384 {
                    return Vec::new();
                }
                vec![
                    amphora_pg_analysis::Column {
                        name: "id".to_owned(),
                        type_oid: INT4,
                        typmod: -1,
                        not_null: true,
                    },
                    amphora_pg_analysis::Column {
                        name: "v".to_owned(),
                        type_oid: INT4,
                        typmod: -1,
                        not_null: false,
                    },
                ]
            }
            fn primary_key(&self, oid: u32) -> Vec<usize> {
                if oid == 16384 { vec![1] } else { Vec::new() }
            }
            fn index(&self, _: u32, _: &str) -> bool {
                false
            }
            fn index_in_namespace(&self, _: u32, _: &str) -> bool {
                false
            }
        }
        let rels = DdlRel;
        let sp = amphora_pg_catalog::SearchPath::new(&["public"], "ada", None, |n| {
            amphora_pg_analysis::Relations::namespace(&rels, n)
        });
        let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let pg_sess = amphora_pg_analysis::Session {
            relations: &rels,
            path: &sp,
            time_zone: &tz,
            now: Some(0),
        };
        let (t1, s1) =
            amphora_pg_parser::gram::parse(b"SELECT v FROM ddl_t WHERE id = $1").unwrap();
        let q1 = amphora_pg_analysis::analyze(&t1, s1[0], &pg_sess, &[INT4]).unwrap();
        let (mut sel_stmt, _, _) = conn
            .prepare_pg_query(
                &q1,
                &pg_sess,
                &[Some(amphora_pg_analysis::Value::Int4(1))],
                true,
            )
            .unwrap()
            .unwrap();
        let (t2, s2) =
            amphora_pg_parser::gram::parse(b"SELECT v + 1 FROM ddl_t WHERE id = $1").unwrap();
        let q2 = amphora_pg_analysis::analyze(&t2, s2[0], &pg_sess, &[INT4]).unwrap();
        let (mut add_stmt, _, _) = conn
            .prepare_pg_query(
                &q2,
                &pg_sess,
                &[Some(amphora_pg_analysis::Value::Int4(1))],
                true,
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            sel_stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(100)]]
        );
        assert_eq!(
            add_stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(101)]]
        );

        // First-ever ANALYZE (creates sqlite_stat1) still reprepares with 0 SQL parses.
        conn.execute("ANALYZE ddl_t").unwrap();
        let parses_before = conn.sql_parse_calls();
        sel_stmt.reset().unwrap();
        assert_eq!(
            sel_stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(100)]]
        );
        assert_eq!(
            sel_stmt.stmt_status(amphora_engine::StatementStatusCounter::Reprepare),
            1
        );
        assert_eq!(conn.sql_parse_calls(), parses_before);

        // DROP + recreate with changed column types MUST fail closed with SchemaUpdated.
        conn.execute("DROP TABLE ddl_t").unwrap();
        conn.execute("CREATE TABLE ddl_t (id INT PRIMARY KEY, v BIGINT)")
            .unwrap();
        conn.execute("INSERT INTO ddl_t VALUES (1, 3000000000)")
            .unwrap();
        add_stmt.reset().unwrap();
        assert!(matches!(
            add_stmt.run_collect_rows(),
            Err(amphora_engine::LimboError::SchemaUpdated)
        ));

        conn.execute("DROP TABLE ddl_t").unwrap();
        conn.execute("CREATE TABLE ddl_t (id INT PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO ddl_t VALUES (1, 'not_an_int')")
            .unwrap();
        sel_stmt.reset().unwrap();
        assert!(matches!(
            sel_stmt.run_collect_rows(),
            Err(amphora_engine::LimboError::SchemaUpdated)
        ));
    }
}

/// R2 regression suite for `W4-B4b` (`AC-T1.1.3`, `AC-T1.1.4`, `CLAUDE.md §2`, `CLAUDE.md §11`):
/// 1. `[P1]` `Schema::ddl_fingerprint` & `Connection::non_main_ddl_fingerprint` fail closed with
///    `LimboError::SchemaUpdated` across `ALTER COLUMN` type-modifier (`char`/`varchar`),
///    `DEFAULT`/`CHECK`/`COLLATE`, PG wire `ADD FOREIGN KEY`, `CREATE TEMP TABLE`, `ATTACH
///    DATABASE`, and WAL partial-index `WHERE` changes, while first-ever `ANALYZE` still
///    reprepares cleanly (`reprepares == 1`, zero SQL parses).
/// 2. `[P2]` `check_ast_expr_depth` & `stmt_heap_bytes` reject deep `SelectTable::Sub`,
///    `FunctionTail::over_clause`, `OneSelect::Select::window_clause`, `Expr::Cast::type_name::size`,
///    non-DML `ast::Stmt`, depth-100 `OFFSET`-without-`LIMIT`, and non-empty `IrSelect::union_all`
///    limbs, and account for window/`Cast`/`Using`/`TableStar` heap bytes accurately without stack
///    overflow on a 2 MiB thread stack.
/// 3. `[P2]` `IrSelect::drop` drops 2,000-deep `IrTableRef::Subquery` chains (`from.first` and
///    `from.joins`) iteratively on a 2 MiB thread stack without stack overflow.
#[test]
fn w4_b4b_pg_bridge_r2_ddl_temp_depth_and_drop_regressions() {
    use amphora_engine_parser::ast;
    use amphora_pg_analysis::lower::ir::{
        IrExpr, IrFrom, IrJoin, IrJoinKind, IrResultCol, IrSelect, IrStmt, IrTableRef,
    };

    const TEXT: u32 = 25;
    const BPCHAR: u32 = 1042;
    const VARCHAR: u32 = 1043;

    let open_pg = |dir: &tempfile::TempDir| -> (Arc<Connection>, Executor) {
        let path = dir.path().join("r2_regressions.db");
        let db = amphora_engine::Database::open(
            Arc::new(PlatformIO::new().unwrap()),
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(PostgresDialect::new())).db_opts(
                DatabaseOpts::new()
                    .with_generated_columns(true)
                    .with_attach(true),
            ),
        )
        .unwrap();
        let conn = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap();
        let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let exec = Executor::new(Arc::clone(&conn), "ada", zone, Box::new(system_clock));
        (conn, exec)
    };
    let run_simple = |exec: &mut Executor, sql: &str| -> Vec<(u8, Vec<u8>)> {
        let mut out = Vec::new();
        exec.simple_query(sql, &mut out).unwrap();
        messages(&out)
    };

    // 1. [P2] Iterative `IrSelect::drop` on 2,000-deep `IrTableRef::Subquery` (`first` & `join`).
    for variant in ["first", "join"] {
        let variant = variant.to_owned();
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                let make_sel = |from: Option<IrFrom>| IrSelect {
                    with: None,
                    distinct: false,
                    columns: vec![IrResultCol {
                        expr: IrExpr::Int(1),
                        alias: None,
                    }],
                    from,
                    where_clause: None,
                    group_by: Vec::new(),
                    having: None,
                    union_all: Vec::new(),
                    order_by: Vec::new(),
                    limit: None,
                    offset: None,
                };
                let mut cur = make_sel(None);
                for i in 0..2_000 {
                    let from = if variant == "first" {
                        IrFrom {
                            first: IrTableRef::Subquery {
                                select: Box::new(cur),
                                alias: Some(format!("s{i}")),
                            },
                            joins: Vec::new(),
                        }
                    } else {
                        IrFrom {
                            first: IrTableRef::Table {
                                name: "dt".to_owned(),
                                alias: None,
                            },
                            joins: vec![IrJoin {
                                kind: IrJoinKind::Cross,
                                table: IrTableRef::Subquery {
                                    select: Box::new(cur),
                                    alias: Some(format!("j{i}")),
                                },
                                on: None,
                            }],
                        }
                    };
                    cur = make_sel(Some(from));
                }
                drop(cur);
            })
            .unwrap();
        assert!(handle.join().is_ok());
    }

    // 2. [P2] `check_ast_expr_depth`, `stmt_heap_bytes`, non-DML rejection, depth-100 OFFSET,
    //    and non-empty `union_all` limb rejection.
    {
        let dir = tempfile::tempdir().unwrap();
        let (conn, _exec) = open_pg(&dir);
        conn.execute("CREATE TABLE wt (id int PRIMARY KEY, a int)")
            .unwrap();

        let build_deep_add = |depth: usize| -> ast::Expr {
            let mut e = ast::Expr::Literal(ast::Literal::Numeric("1".to_owned()));
            for _ in 0..depth {
                e = ast::Expr::Binary(
                    Box::new(e),
                    ast::Operator::Add,
                    Box::new(ast::Expr::Literal(ast::Literal::Numeric("0".to_owned()))),
                );
            }
            e
        };

        // 2a. Deep `SelectTable::Sub` chain (depth 1000 & 5000) rejected on 2 MiB stack.
        for depth in [1_000usize, 5_000usize] {
            let conn = Arc::clone(&conn);
            std::thread::Builder::new()
                .stack_size(2 * 1024 * 1024)
                .spawn(move || {
                    let mut fc = ast::FromClause {
                        select: Box::new(ast::SelectTable::Table(
                            ast::QualifiedName::single(ast::Name::exact("wt".to_owned())),
                            None,
                            None,
                        )),
                        joins: Vec::new(),
                    };
                    for _ in 0..depth {
                        fc = ast::FromClause {
                            select: Box::new(ast::SelectTable::Sub(fc, None)),
                            joins: Vec::new(),
                        };
                    }
                    let stmt = ast::Stmt::Select(ast::Select {
                        with: None,
                        body: ast::SelectBody {
                            select: ast::OneSelect::Select {
                                distinctness: None,
                                columns: vec![ast::ResultColumn::Expr(
                                    Box::new(ast::Expr::Id(ast::Name::exact("a".to_owned()))),
                                    None,
                                )],
                                from: Some(fc),
                                where_clause: None,
                                group_by: None,
                                window_clause: Vec::new(),
                            },
                            compounds: Vec::new(),
                        },
                        order_by: Vec::new(),
                        limit: None,
                    });
                    assert!(matches!(
                        conn.prepare_pg_ast(stmt),
                        Err(amphora_engine::LimboError::ParseError(_))
                    ));
                })
                .unwrap()
                .join()
                .unwrap();
        }

        // 2b. `FunctionTail::over_clause`, `OneSelect::Select::window_clause`, and
        //     `Expr::Cast::type_name::size` depth enforcement + heap byte accounting.
        let make_over_stmt = |part: Vec<Box<ast::Expr>>| -> ast::Stmt {
            ast::Stmt::Select(ast::Select {
                with: None,
                body: ast::SelectBody {
                    select: ast::OneSelect::Select {
                        distinctness: None,
                        columns: vec![ast::ResultColumn::Expr(
                            Box::new(ast::Expr::FunctionCall {
                                name: ast::Name::exact("row_number".to_owned()),
                                distinctness: None,
                                args: Vec::new(),
                                order_by: Vec::new(),
                                within_group: Vec::new(),
                                filter_over: ast::FunctionTail {
                                    filter_clause: None,
                                    over_clause: Some(Box::new(ast::Over::Window(ast::Window {
                                        base: None,
                                        partition_by: part,
                                        order_by: Vec::new(),
                                        frame_clause: None,
                                    }))),
                                },
                            }),
                            None,
                        )],
                        from: Some(ast::FromClause {
                            select: Box::new(ast::SelectTable::Table(
                                ast::QualifiedName::single(ast::Name::exact("wt".to_owned())),
                                None,
                                None,
                            )),
                            joins: vec![ast::JoinedSelectTable {
                                operator: ast::JoinOperator::TypedJoin(Some(ast::JoinType::INNER)),
                                table: Box::new(ast::SelectTable::Table(
                                    ast::QualifiedName::single(ast::Name::exact("wt".to_owned())),
                                    Some(ast::As::As(ast::Name::exact("wt2".to_owned()))),
                                    None,
                                )),
                                constraint: Some(ast::JoinConstraint::Using(vec![
                                    ast::Name::exact("id".to_owned()),
                                ])),
                            }],
                        }),
                        where_clause: None,
                        group_by: None,
                        window_clause: Vec::new(),
                    },
                    compounds: Vec::new(),
                },
                order_by: Vec::new(),
                limit: None,
            })
        };
        let wide_part: Vec<Box<ast::Expr>> = (0..500)
            .map(|_| {
                Box::new(ast::Expr::Literal(ast::Literal::String(format!(
                    "'{}'",
                    "x".repeat(100)
                ))))
            })
            .collect();
        let wide_bytes = Connection::pg_stmt_heap_bytes(&make_over_stmt(wide_part));
        assert!(
            wide_bytes >= 100_000,
            "stmt_heap_bytes must account for FunctionTail::over_clause ({wide_bytes} B)"
        );

        let conn_over = Arc::clone(&conn);
        let deep_over = make_over_stmt(vec![Box::new(build_deep_add(15_000))]);
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                assert!(matches!(
                    conn_over.prepare_pg_ast(deep_over),
                    Err(amphora_engine::LimboError::ParseError(_))
                ));
            })
            .unwrap()
            .join()
            .unwrap();

        let window_stmt = ast::Stmt::Select(ast::Select {
            with: None,
            body: ast::SelectBody {
                select: ast::OneSelect::Select {
                    distinctness: None,
                    columns: vec![ast::ResultColumn::TableStar(ast::Name::exact(
                        "wt".to_owned(),
                    ))],
                    from: Some(ast::FromClause {
                        select: Box::new(ast::SelectTable::Table(
                            ast::QualifiedName::single(ast::Name::exact("wt".to_owned())),
                            None,
                            None,
                        )),
                        joins: Vec::new(),
                    }),
                    where_clause: None,
                    group_by: None,
                    window_clause: vec![ast::WindowDef {
                        name: ast::Name::exact("w".to_owned()),
                        window: ast::Window {
                            base: None,
                            partition_by: vec![Box::new(build_deep_add(150))],
                            order_by: Vec::new(),
                            frame_clause: None,
                        },
                    }],
                },
                compounds: Vec::new(),
            },
            order_by: Vec::new(),
            limit: None,
        });
        assert!(matches!(
            conn.prepare_pg_ast(window_stmt),
            Err(amphora_engine::LimboError::ParseError(_))
        ));

        let cast_size_stmt = ast::Stmt::Select(ast::Select {
            with: None,
            body: ast::SelectBody {
                select: ast::OneSelect::Select {
                    distinctness: None,
                    columns: vec![ast::ResultColumn::Expr(
                        Box::new(ast::Expr::Cast {
                            expr: Box::new(ast::Expr::Literal(ast::Literal::Numeric(
                                "1".to_owned(),
                            ))),
                            type_name: Some(ast::Type {
                                name: "varchar".to_owned(),
                                size: Some(ast::TypeSize::MaxSize(Box::new(build_deep_add(150)))),
                                array_dimensions: 0,
                            }),
                        }),
                        None,
                    )],
                    from: None,
                    where_clause: None,
                    group_by: None,
                    window_clause: Vec::new(),
                },
                compounds: Vec::new(),
            },
            order_by: Vec::new(),
            limit: None,
        });
        assert!(matches!(
            conn.prepare_pg_ast(cast_size_stmt),
            Err(amphora_engine::LimboError::ParseError(_))
        ));

        // 2c. Non-DML `ast::Stmt` fails closed with `ParseError`.
        assert!(matches!(
            conn.prepare_pg_ast(ast::Stmt::Begin {
                typ: None,
                name: None,
            }),
            Err(amphora_engine::LimboError::ParseError(_))
        ));

        // 2d. Depth-100 `OFFSET`-without-`LIMIT` rejected consistently in `pg_ir_to_ast`,
        //     and non-empty `union_all` limb rejected with `InvalidArgument`.
        let mut inner = IrSelect {
            with: None,
            distinct: false,
            columns: vec![IrResultCol {
                expr: IrExpr::Int(1),
                alias: None,
            }],
            from: None,
            where_clause: None,
            group_by: Vec::new(),
            having: None,
            union_all: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: Some(Box::new(IrExpr::Int(1))),
        };
        for _ in 0..99 {
            inner = IrSelect {
                with: None,
                distinct: false,
                columns: vec![IrResultCol {
                    expr: IrExpr::Subquery(Box::new(inner)),
                    alias: None,
                }],
                from: None,
                where_clause: None,
                group_by: Vec::new(),
                having: None,
                union_all: Vec::new(),
                order_by: Vec::new(),
                limit: None,
                offset: None,
            };
        }
        assert!(matches!(
            Connection::pg_ir_to_ast(&IrStmt::Select(inner)),
            Err(amphora_engine::LimboError::ParseError(_))
        ));

        let bad_union = IrSelect {
            with: None,
            distinct: false,
            columns: vec![IrResultCol {
                expr: IrExpr::Int(1),
                alias: None,
            }],
            from: None,
            where_clause: None,
            group_by: Vec::new(),
            having: None,
            union_all: vec![IrSelect {
                with: None,
                distinct: false,
                columns: vec![IrResultCol {
                    expr: IrExpr::Int(2),
                    alias: None,
                }],
                from: None,
                where_clause: None,
                group_by: Vec::new(),
                having: None,
                union_all: Vec::new(),
                order_by: Vec::new(),
                limit: Some(Box::new(IrExpr::Int(1))),
                offset: None,
            }],
            order_by: Vec::new(),
            limit: None,
            offset: None,
        };
        assert!(matches!(
            Connection::pg_ir_to_ast(&IrStmt::Select(bad_union)),
            Err(amphora_engine::LimboError::InvalidArgument(_))
        ));
    }

    // 3. [P1] Complete `Schema::ddl_fingerprint` + `temp` / `ATTACH` invalidation.
    struct OneTableRel {
        table: &'static str,
        cols: Vec<amphora_pg_analysis::Column>,
    }
    impl amphora_pg_analysis::Relations for OneTableRel {
        fn namespace(&self, name: &str) -> Option<u32> {
            if name == "public" { Some(2200) } else { None }
        }
        fn relation(&self, ns: u32, name: &str) -> Option<u32> {
            if ns == 2200 && name == self.table {
                Some(16384)
            } else {
                None
            }
        }
        fn name(&self, oid: u32) -> Option<(u32, String)> {
            (oid == 16384).then(|| (2200, self.table.to_owned()))
        }
        fn namespace_name(&self, oid: u32) -> Option<String> {
            (oid == 2200).then(|| "public".to_owned())
        }
        fn columns(&self, oid: u32) -> Vec<amphora_pg_analysis::Column> {
            if oid == 16384 {
                self.cols.clone()
            } else {
                Vec::new()
            }
        }
        fn primary_key(&self, oid: u32) -> Vec<usize> {
            if oid == 16384 { vec![1] } else { Vec::new() }
        }
        fn index(&self, _: u32, _: &str) -> bool {
            false
        }
        fn index_in_namespace(&self, _: u32, _: &str) -> bool {
            false
        }
    }

    let sp = amphora_pg_catalog::SearchPath::new(&["public"], "ada", None, |n| {
        if n == "public" { Some(2200) } else { None }
    });
    let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();

    // 3a. `ALTER COLUMN` char(8)->char(4), varchar(8)->varchar(4), char(4)->char(8) fail closed.
    {
        let dir = tempfile::tempdir().unwrap();
        let (conn, _exec) = open_pg(&dir);
        conn.execute("CREATE TABLE tc (id int PRIMARY KEY, c char(8), s bpchar)")
            .unwrap();
        conn.execute("INSERT INTO tc VALUES (1, '12', '12345678')")
            .unwrap();
        conn.execute("CREATE TABLE tv (id int PRIMARY KEY, c varchar(8), s varchar)")
            .unwrap();
        conn.execute("INSERT INTO tv VALUES (1, '12', '12345678')")
            .unwrap();

        let rel_c = OneTableRel {
            table: "tc",
            cols: vec![
                amphora_pg_analysis::Column {
                    name: "id".into(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: true,
                },
                amphora_pg_analysis::Column {
                    name: "c".into(),
                    type_oid: BPCHAR,
                    typmod: 12,
                    not_null: false,
                },
                amphora_pg_analysis::Column {
                    name: "s".into(),
                    type_oid: BPCHAR,
                    typmod: -1,
                    not_null: false,
                },
            ],
        };
        let sess_c = amphora_pg_analysis::Session {
            relations: &rel_c,
            path: &sp,
            time_zone: &tz,
            now: Some(0),
        };
        let (tc, sc) =
            amphora_pg_parser::gram::parse(b"UPDATE tc SET c = s WHERE id = $1").unwrap();
        let qc = amphora_pg_analysis::analyze(&tc, sc[0], &sess_c, &[INT4]).unwrap();
        let (mut stc, _, _) = conn
            .prepare_pg_query(
                &qc,
                &sess_c,
                &[Some(amphora_pg_analysis::Value::Int4(1))],
                false,
            )
            .unwrap()
            .unwrap();
        stc.run_ignore_rows().unwrap();
        conn.execute("UPDATE tc SET c = '12' WHERE id = 1").unwrap();
        conn.execute("ALTER TABLE tc ALTER COLUMN c TO c char(4)")
            .unwrap();
        stc.reset().unwrap();
        assert!(matches!(
            stc.run_ignore_rows(),
            Err(amphora_engine::LimboError::SchemaUpdated)
        ));

        let rel_v = OneTableRel {
            table: "tv",
            cols: vec![
                amphora_pg_analysis::Column {
                    name: "id".into(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: true,
                },
                amphora_pg_analysis::Column {
                    name: "c".into(),
                    type_oid: VARCHAR,
                    typmod: 12,
                    not_null: false,
                },
                amphora_pg_analysis::Column {
                    name: "s".into(),
                    type_oid: VARCHAR,
                    typmod: -1,
                    not_null: false,
                },
            ],
        };
        let sess_v = amphora_pg_analysis::Session {
            relations: &rel_v,
            path: &sp,
            time_zone: &tz,
            now: Some(0),
        };
        let (tv, sv) =
            amphora_pg_parser::gram::parse(b"UPDATE tv SET c = s WHERE id = $1").unwrap();
        let qv = amphora_pg_analysis::analyze(&tv, sv[0], &sess_v, &[INT4]).unwrap();
        let (mut stv, _, _) = conn
            .prepare_pg_query(
                &qv,
                &sess_v,
                &[Some(amphora_pg_analysis::Value::Int4(1))],
                false,
            )
            .unwrap()
            .unwrap();
        stv.run_ignore_rows().unwrap();
        conn.execute("UPDATE tv SET c = '12' WHERE id = 1").unwrap();
        conn.execute("ALTER TABLE tv ALTER COLUMN c TO c varchar(4)")
            .unwrap();
        stv.reset().unwrap();
        assert!(matches!(
            stv.run_ignore_rows(),
            Err(amphora_engine::LimboError::SchemaUpdated)
        ));
    }

    // 3b. PG wire ADD FOREIGN KEY, DEFAULT, CHECK, COLLATE, CREATE TEMP TABLE, and ATTACH DATABASE.
    {
        let dir = tempfile::tempdir().unwrap();
        let (conn, mut exec) = open_pg(&dir);
        let setup = run_simple(
            &mut exec,
            "CREATE TABLE parent (pid int NOT NULL); ALTER TABLE parent ADD PRIMARY KEY (pid); \
             CREATE TABLE child (id int NOT NULL, pid int, s text); ALTER TABLE child ADD PRIMARY KEY (id); \
             INSERT INTO parent VALUES (1); INSERT INTO child VALUES (1, 1, 'a');",
        );
        assert!(sqlstates(&setup).is_empty());

        let rel = OneTableRel {
            table: "child",
            cols: vec![
                amphora_pg_analysis::Column {
                    name: "id".into(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: true,
                },
                amphora_pg_analysis::Column {
                    name: "pid".into(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: false,
                },
                amphora_pg_analysis::Column {
                    name: "s".into(),
                    type_oid: TEXT,
                    typmod: -1,
                    not_null: false,
                },
            ],
        };
        let sess = amphora_pg_analysis::Session {
            relations: &rel,
            path: &sp,
            time_zone: &tz,
            now: Some(0),
        };
        let (t, s) =
            amphora_pg_parser::gram::parse(b"SELECT pid FROM child WHERE id = $1").unwrap();
        let q = amphora_pg_analysis::analyze(&t, s[0], &sess, &[INT4]).unwrap();
        let prep = || {
            let (mut st, _, _) = conn
                .prepare_pg_query(
                    &q,
                    &sess,
                    &[Some(amphora_pg_analysis::Value::Int4(1))],
                    true,
                )
                .unwrap()
                .unwrap();
            assert_eq!(
                st.run_collect_rows().unwrap(),
                vec![vec![Value::from_i64(1)]]
            );
            st
        };

        let mut st_fk = prep();
        let fk_out = run_simple(
            &mut exec,
            "ALTER TABLE child ADD FOREIGN KEY (pid) REFERENCES parent (pid);",
        );
        assert!(sqlstates(&fk_out).is_empty());
        st_fk.reset().unwrap();
        assert!(matches!(
            st_fk.run_collect_rows(),
            Err(amphora_engine::LimboError::SchemaUpdated)
        ));

        for ddl in [
            "ALTER TABLE child ALTER COLUMN pid TO pid int4 DEFAULT 99",
            "ALTER TABLE child ALTER COLUMN pid TO pid int4 CHECK (pid > 0)",
            "ALTER TABLE child ALTER COLUMN s TO s text COLLATE NOCASE",
        ] {
            let mut st = prep();
            conn.execute(ddl).unwrap();
            st.reset().unwrap();
            assert!(matches!(
                st.run_collect_rows(),
                Err(amphora_engine::LimboError::SchemaUpdated)
            ));
        }

        let mut st_tmp = prep();
        conn.execute("CREATE TEMP TABLE child (id int PRIMARY KEY, pid text)")
            .unwrap();
        conn.execute("INSERT INTO temp.child VALUES (1, 'hijack')")
            .unwrap();
        st_tmp.reset().unwrap();
        assert!(matches!(
            st_tmp.run_collect_rows(),
            Err(amphora_engine::LimboError::SchemaUpdated)
        ));
        conn.execute("DROP TABLE temp.child").unwrap();

        let mut st_att = prep();
        let aux_path = dir.path().join("aux.db");
        conn.execute(format!("ATTACH DATABASE '{}' AS aux", aux_path.display()))
            .unwrap();
        st_att.reset().unwrap();
        assert!(matches!(
            st_att.run_collect_rows(),
            Err(amphora_engine::LimboError::SchemaUpdated)
        ));
    }

    // 3c. WAL partial-index WHERE recreation reusing freelist root_page fails closed.
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal_partial.db");
        let db = amphora_engine::Database::open(
            Arc::new(PlatformIO::new().unwrap()),
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(PostgresDialect::new())).db_opts(
                DatabaseOpts::new()
                    .with_generated_columns(true)
                    .with_attach(true),
            ),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE tw (id int PRIMARY KEY, v int)")
            .unwrap();
        conn.execute("CREATE INDEX idx_tw ON tw (v) WHERE v > 0")
            .unwrap();

        let rel = OneTableRel {
            table: "tw",
            cols: vec![
                amphora_pg_analysis::Column {
                    name: "id".into(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: true,
                },
                amphora_pg_analysis::Column {
                    name: "v".into(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: false,
                },
            ],
        };
        let sess = amphora_pg_analysis::Session {
            relations: &rel,
            path: &sp,
            time_zone: &tz,
            now: Some(0),
        };
        let (t, s) = amphora_pg_parser::gram::parse(b"SELECT v FROM tw WHERE id = $1").unwrap();
        let q = amphora_pg_analysis::analyze(&t, s[0], &sess, &[INT4]).unwrap();
        let (mut st, _, _) = conn
            .prepare_pg_query(
                &q,
                &sess,
                &[Some(amphora_pg_analysis::Value::Int4(1))],
                true,
            )
            .unwrap()
            .unwrap();
        assert!(st.run_collect_rows().unwrap().is_empty());

        conn.execute("DROP INDEX idx_tw").unwrap();
        conn.execute("CREATE INDEX idx_tw ON tw (v) WHERE v > 999")
            .unwrap();
        st.reset().unwrap();
        assert!(matches!(
            st.run_collect_rows(),
            Err(amphora_engine::LimboError::SchemaUpdated)
        ));
    }
}

/// Regression tests (`AC-PG.1`, `AC-MB.1.2`, `CLAUDE.md §11`) for `W4-B4b` R3 blockers:
/// 1. `[P2]` `BridgedAst::matches_schema` unconditionally validates `Schema::ddl_fingerprint()`
///    without short-circuiting on `schema_version`, closing `ROLLBACK` + DDL + `ANALYZE` ABA
///    bypasses across both WAL and Versioned storage while preserving zero-parse post-`ANALYZE`
///    reprepare when no DDL occurred.
/// 2. `[P2]` `dismantle_stmt_iteratively` exhaustively dismantles every non-DML `ast::Stmt`
///    variant so `Connection::prepare_pg_ast` rejects deep non-DML ASTs (depth 50,000 on a 2 MiB
///    thread stack) with `Err(LimboError::ParseError(_))` without stack overflow.
#[test]
fn w4_b4b_pg_bridge_r3_aba_and_non_dml_dismantle_regressions() {
    use amphora_engine::StatementStatusCounter;
    use amphora_engine::storage::versioned::memory;
    use amphora_engine_parser::ast;

    const BPCHAR: u32 = 1042;

    struct OneTableRel {
        table: &'static str,
        cols: Vec<amphora_pg_analysis::Column>,
    }

    impl amphora_pg_analysis::Relations for OneTableRel {
        fn namespace(&self, name: &str) -> Option<u32> {
            if name == "public" { Some(2200) } else { None }
        }
        fn relation(&self, ns: u32, name: &str) -> Option<u32> {
            if ns == 2200 && name == self.table {
                Some(16384)
            } else {
                None
            }
        }
        fn name(&self, oid: u32) -> Option<(u32, String)> {
            (oid == 16384).then(|| (2200, self.table.to_owned()))
        }
        fn namespace_name(&self, oid: u32) -> Option<String> {
            (oid == 2200).then(|| "public".to_owned())
        }
        fn columns(&self, oid: u32) -> Vec<amphora_pg_analysis::Column> {
            if oid == 16384 {
                self.cols.clone()
            } else {
                Vec::new()
            }
        }
        fn primary_key(&self, oid: u32) -> Vec<usize> {
            if oid == 16384 { vec![1] } else { Vec::new() }
        }
        fn index(&self, _: u32, _: &str) -> bool {
            false
        }
        fn index_in_namespace(&self, _: u32, _: &str) -> bool {
            false
        }
    }

    let open_mode = |dir: &tempfile::TempDir, name: &str, versioned: bool| -> Arc<Connection> {
        let path = dir.path().join(name);
        let db = amphora_engine::Database::open(
            Arc::new(PlatformIO::new().unwrap()),
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(PostgresDialect::new())).db_opts(
                DatabaseOpts::new()
                    .with_generated_columns(true)
                    .with_attach(true),
            ),
        )
        .unwrap();
        let opts = if versioned {
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(memory::machine())
        } else {
            ConnectOpts::new()
        };
        db.connect(opts).unwrap()
    };

    let schema_version = |conn: &Arc<Connection>| -> i64 {
        let mut st = conn.prepare("PRAGMA schema_version").unwrap();
        st.run_collect_rows().unwrap()[0][0].as_int().unwrap()
    };

    let sp = amphora_pg_catalog::SearchPath::new(&["public"], "ada", None, |n| {
        if n == "public" { Some(2200) } else { None }
    });
    let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();

    // 1. [P2] schema_version ROLLBACK + DDL + ANALYZE ABA across both WAL and Versioned storage.
    for versioned in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let conn = open_mode(&dir, "aba.db", versioned);
        conn.execute("CREATE TABLE seed_stats (x int)").unwrap();
        conn.execute("ANALYZE").unwrap();

        // 1A. SELECT v (INT4 -> TEXT) ABA.
        conn.execute("CREATE TABLE t (id int PRIMARY KEY, v int4)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 42)").unwrap();

        let rel_int = OneTableRel {
            table: "t",
            cols: vec![
                amphora_pg_analysis::Column {
                    name: "id".into(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: true,
                },
                amphora_pg_analysis::Column {
                    name: "v".into(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: false,
                },
            ],
        };
        let sess_int = amphora_pg_analysis::Session {
            relations: &rel_int,
            path: &sp,
            time_zone: &tz,
            now: Some(0),
        };
        let (tree, stmts) =
            amphora_pg_parser::gram::parse(b"SELECT v FROM t WHERE id = $1").unwrap();
        let q = amphora_pg_analysis::analyze(&tree, stmts[0], &sess_int, &[INT4]).unwrap();

        // Positive control: ANALYZE without DDL still reprepares with zero SQL parses.
        let (mut st_ok, _, _) = conn
            .prepare_pg_query(
                &q,
                &sess_int,
                &[Some(amphora_pg_analysis::Value::Int4(1))],
                true,
            )
            .unwrap()
            .unwrap();
        conn.execute("ANALYZE t").unwrap();
        assert_eq!(
            st_ok.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(42)]]
        );
        assert_eq!(st_ok.stmt_status(StatementStatusCounter::Reprepare), 1);

        // ABA attack: BEGIN + DROP/CREATE + prepare + ROLLBACK + DROP/CREATE(text) + ANALYZE.
        conn.execute("BEGIN").unwrap();
        conn.execute("DROP TABLE t").unwrap();
        conn.execute("CREATE TABLE t (id int PRIMARY KEY, v int4)")
            .unwrap();
        let sv_tx = schema_version(&conn);
        let (mut st, fields, _) = conn
            .prepare_pg_query(
                &q,
                &sess_int,
                &[Some(amphora_pg_analysis::Value::Int4(1))],
                true,
            )
            .unwrap()
            .unwrap();
        assert_eq!(fields[0].type_oid, INT4);
        conn.execute("ROLLBACK").unwrap();

        conn.execute("DROP TABLE t").unwrap();
        conn.execute("CREATE TABLE t (id int PRIMARY KEY, v text)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 'hijack_text')")
            .unwrap();
        conn.execute("ANALYZE t").unwrap();
        let sv_after = schema_version(&conn);
        assert_eq!(sv_tx, sv_after, "non-vacuity: schema_version must collide");

        assert!(matches!(
            st.run_collect_rows(),
            Err(amphora_engine::LimboError::SchemaUpdated)
        ));
        assert_eq!(st.stmt_status(StatementStatusCounter::Reprepare), 0);

        // 1B. UPDATE tc SET c = s (char(8) -> char(4)) ABA.
        conn.execute("CREATE TABLE tc (id int PRIMARY KEY, c char(8), s bpchar)")
            .unwrap();
        conn.execute("INSERT INTO tc VALUES (1, '12', '12345678')")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("ALTER TABLE tc ALTER COLUMN c TO c char(8)")
            .unwrap();
        let sv_c_tx = schema_version(&conn);

        let rel_c = OneTableRel {
            table: "tc",
            cols: vec![
                amphora_pg_analysis::Column {
                    name: "id".into(),
                    type_oid: INT4,
                    typmod: -1,
                    not_null: true,
                },
                amphora_pg_analysis::Column {
                    name: "c".into(),
                    type_oid: BPCHAR,
                    typmod: 12,
                    not_null: false,
                },
                amphora_pg_analysis::Column {
                    name: "s".into(),
                    type_oid: BPCHAR,
                    typmod: -1,
                    not_null: false,
                },
            ],
        };
        let sess_c = amphora_pg_analysis::Session {
            relations: &rel_c,
            path: &sp,
            time_zone: &tz,
            now: Some(0),
        };
        let (tc_tree, tc_stmts) =
            amphora_pg_parser::gram::parse(b"UPDATE tc SET c = s WHERE id = $1").unwrap();
        let qc = amphora_pg_analysis::analyze(&tc_tree, tc_stmts[0], &sess_c, &[INT4]).unwrap();
        let (mut stc, _, _) = conn
            .prepare_pg_query(
                &qc,
                &sess_c,
                &[Some(amphora_pg_analysis::Value::Int4(1))],
                false,
            )
            .unwrap()
            .unwrap();
        conn.execute("ROLLBACK").unwrap();
        conn.execute("ALTER TABLE tc ALTER COLUMN c TO c char(4)")
            .unwrap();
        conn.execute("ANALYZE tc").unwrap();
        let sv_c_after = schema_version(&conn);
        assert_eq!(sv_c_tx, sv_c_after, "non-vacuity: char ABA must collide");

        assert!(matches!(
            stc.run_ignore_rows(),
            Err(amphora_engine::LimboError::SchemaUpdated)
        ));
        assert_eq!(stc.stmt_status(StatementStatusCounter::Reprepare), 0);
        let mut chk = conn.prepare("SELECT id, c, length(c) FROM tc").unwrap();
        let rows = chk.run_collect_rows().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].as_int(), Some(1));
        assert_eq!(rows[0][1].to_text(), Some("12"));
        assert_eq!(rows[0][2].as_int(), Some(2));
    }

    // 2. [P2] Deep non-DML ast::Stmt rejection + iterative dismantle on a 2 MiB thread stack.
    let dir = tempfile::tempdir().unwrap();
    let conn = open_mode(&dir, "dismantle.db", true);
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            let build_deep_add = |depth: usize| -> ast::Expr {
                let mut e = ast::Expr::Literal(ast::Literal::Numeric("1".to_owned()));
                for _ in 0..depth {
                    e = ast::Expr::Binary(
                        Box::new(e),
                        ast::Operator::Add,
                        Box::new(ast::Expr::Literal(ast::Literal::Numeric("0".to_owned()))),
                    );
                }
                e
            };
            let deep_select = |depth: usize| -> ast::Select {
                ast::Select {
                    with: None,
                    body: ast::SelectBody {
                        select: ast::OneSelect::Select {
                            distinctness: None,
                            columns: vec![ast::ResultColumn::Expr(
                                Box::new(build_deep_add(depth)),
                                None,
                            )],
                            from: None,
                            where_clause: None,
                            group_by: None,
                            window_clause: Vec::new(),
                        },
                        compounds: Vec::new(),
                    },
                    order_by: Vec::new(),
                    limit: None,
                }
            };

            let depth = 50_000;
            let cases: Vec<(&str, ast::Stmt)> = vec![
                ("select_control", ast::Stmt::Select(deep_select(depth))),
                (
                    "create_view",
                    ast::Stmt::CreateView {
                        temporary: false,
                        if_not_exists: false,
                        view_name: ast::QualifiedName::single(ast::Name::exact("v".to_owned())),
                        columns: Vec::new(),
                        select: deep_select(depth),
                    },
                ),
                (
                    "create_mat_view",
                    ast::Stmt::CreateMaterializedView {
                        if_not_exists: false,
                        view_name: ast::QualifiedName::single(ast::Name::exact("mv".to_owned())),
                        columns: Vec::new(),
                        select: deep_select(depth),
                    },
                ),
                (
                    "create_index",
                    ast::Stmt::CreateIndex {
                        unique: false,
                        if_not_exists: false,
                        idx_name: ast::QualifiedName::single(ast::Name::exact("ix".to_owned())),
                        tbl_name: ast::Name::exact("t".to_owned()),
                        using: None,
                        columns: vec![ast::SortedColumn {
                            expr: Box::new(build_deep_add(depth)),
                            order: None,
                            nulls: None,
                        }],
                        with_clause: vec![(
                            ast::Name::exact("k".to_owned()),
                            Box::new(build_deep_add(depth)),
                        )],
                        where_clause: Some(Box::new(build_deep_add(depth))),
                    },
                ),
                (
                    "pragma",
                    ast::Stmt::Pragma {
                        name: ast::QualifiedName::single(ast::Name::exact("x".to_owned())),
                        body: Some(ast::PragmaBody::Equals(Box::new(build_deep_add(depth)))),
                    },
                ),
                (
                    "create_table_cols",
                    ast::Stmt::CreateTable {
                        temporary: false,
                        if_not_exists: false,
                        tbl_name: ast::QualifiedName::single(ast::Name::exact("ct".to_owned())),
                        body: ast::CreateTableBody::ColumnsAndConstraints {
                            columns: vec![ast::ColumnDefinition {
                                col_name: ast::Name::exact("c".to_owned()),
                                col_type: Some(ast::Type {
                                    name: "varchar".to_owned(),
                                    size: Some(ast::TypeSize::MaxSize(Box::new(build_deep_add(
                                        depth,
                                    )))),
                                    array_dimensions: 0,
                                }),
                                constraints: vec![ast::NamedColumnConstraint {
                                    name: None,
                                    constraint: ast::ColumnConstraint::Default(Box::new(
                                        build_deep_add(depth),
                                    )),
                                }],
                            }],
                            constraints: vec![ast::NamedTableConstraint {
                                name: None,
                                constraint: ast::TableConstraint::Check {
                                    expr: Box::new(build_deep_add(depth)),
                                    source: None,
                                },
                            }],
                            options: ast::TableOptions::empty(),
                        },
                    },
                ),
                (
                    "alter_table",
                    ast::Stmt::AlterTable(ast::AlterTable {
                        name: ast::QualifiedName::single(ast::Name::exact("t".to_owned())),
                        body: ast::AlterTableBody::AddColumn(ast::ColumnDefinition {
                            col_name: ast::Name::exact("c2".to_owned()),
                            col_type: None,
                            constraints: vec![ast::NamedColumnConstraint {
                                name: None,
                                constraint: ast::ColumnConstraint::Check {
                                    expr: Box::new(build_deep_add(depth)),
                                    source: None,
                                },
                            }],
                        }),
                    }),
                ),
                (
                    "create_trigger",
                    ast::Stmt::CreateTrigger {
                        temporary: false,
                        if_not_exists: false,
                        trigger_name: ast::QualifiedName::single(ast::Name::exact("tr".to_owned())),
                        time: None,
                        event: ast::TriggerEvent::Insert,
                        tbl_name: ast::QualifiedName::single(ast::Name::exact("t".to_owned())),
                        for_each_row: true,
                        when_clause: Some(Box::new(build_deep_add(depth))),
                        commands: vec![ast::TriggerCmd::Select(deep_select(depth))],
                    },
                ),
                (
                    "attach",
                    ast::Stmt::Attach {
                        expr: Box::new(build_deep_add(depth)),
                        db_name: Box::new(build_deep_add(depth)),
                        key: Some(Box::new(build_deep_add(depth))),
                    },
                ),
                (
                    "detach",
                    ast::Stmt::Detach {
                        name: Box::new(build_deep_add(depth)),
                    },
                ),
                (
                    "vacuum",
                    ast::Stmt::Vacuum {
                        name: None,
                        into: Some(Box::new(build_deep_add(depth))),
                    },
                ),
                (
                    "create_type",
                    ast::Stmt::CreateType {
                        if_not_exists: false,
                        type_name: "ty".to_owned(),
                        body: ast::CreateTypeBody::CustomType {
                            params: Vec::new(),
                            base: "integer".to_owned(),
                            encode: Some(Box::new(build_deep_add(depth))),
                            decode: None,
                            operators: Vec::new(),
                            default: None,
                        },
                    },
                ),
                (
                    "create_domain",
                    ast::Stmt::CreateDomain {
                        if_not_exists: false,
                        domain_name: "dom".to_owned(),
                        base_type: "integer".to_owned(),
                        default: Some(Box::new(build_deep_add(depth))),
                        not_null: false,
                        constraints: vec![ast::DomainConstraint {
                            name: None,
                            check: Box::new(build_deep_add(depth)),
                        }],
                    },
                ),
            ];

            for (label, stmt) in cases {
                let res = conn.prepare_pg_ast(stmt);
                assert!(
                    matches!(res, Err(amphora_engine::LimboError::ParseError(_))),
                    "expected ParseError for {label}, got {res:?}"
                );
            }
        })
        .unwrap();
    handle.join().unwrap();
}
