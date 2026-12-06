//! The PostgreSQL front end's per-message work (docs/design/postgres.md; PostgreSQL 19
//! `src/backend/tcop/postgres.c`, `src/backend/utils/cache/plancache.c`): what a session does
//! once per statement rather than once per message, and the defaults a session starts with.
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

use std::path::Path;
use std::sync::Arc;

use amphora::memory::{Budget, Reading, Readings, Use};
use amphora::postgres::execute::{self, Executor};
use amphora::postgres::extended::Message;
use amphora::postgres::session::Statements;
use amphora_engine::{ConnectOpts, Connection, PlatformIO, PostgresDialect, Value};

fn open_pg_engine(path: &Path) -> (Arc<amphora_engine::Database>, Arc<Connection>) {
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

fn executor(conn: &Arc<Connection>) -> Executor {
    let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
    Executor::new(
        Arc::clone(conn),
        "ada",
        zone,
        Box::new(execute::system_clock),
    )
}

/// The SQLSTATE of each ErrorResponse (`E`) in `out`, in order (protocol-message-formats.html).
fn sqlstates(out: &[u8]) -> Vec<String> {
    let mut codes = Vec::new();
    let mut at = 0;
    while at + 5 <= out.len() {
        let kind = out[at];
        let len = u32::from_be_bytes(out[at + 1..at + 5].try_into().unwrap()) as usize;
        let body = &out[at + 5..at + 1 + len];
        if kind == b'E' {
            let mut field = 0;
            while field < body.len() && body[field] != 0 {
                let end = field + 1 + body[field + 1..].iter().position(|b| *b == 0).unwrap();
                if body[field] == b'C' {
                    codes.push(String::from_utf8(body[field + 1..end].to_vec()).unwrap());
                }
                field = end + 1;
            }
        }
        at += 1 + len;
    }
    codes
}

/// A simple Query's SQLSTATEs, whether the session answers its refusal or returns it.
fn run(executor: &mut Executor, sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    match executor.simple_query(sql, &mut out) {
        Ok(_) => sqlstates(&out),
        Err(error) => vec![error.code.code().to_owned()],
    }
}

/// AC-PG.9.3 (foreign keys are enforced from a session's start, as 19's always are:
/// `RI_FKey_check`, src/backend/utils/adt/ri_triggers.c, refused `foreign_key_violation` `23503`).
/// Do: on an engine connection whose foreign keys were never turned on, make `p` and `c`
/// referencing it, then make an Executor over that connection and add a row of `c` naming no row
/// of `p`. Expect: `23503` and no row added. Do: add the row of `p`, then the row of `c`. Expect:
/// both added.
#[test]
fn an_executor_enforces_foreign_keys_from_its_start_23503() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("fk.db"));
    conn.execute("CREATE TABLE p (id integer primary key)")
        .unwrap();
    conn.execute("CREATE TABLE c (pid integer references p(id))")
        .unwrap();
    let mut session = executor(&conn);
    assert_eq!(
        run(&mut session, "INSERT INTO c (pid) VALUES (1)"),
        vec!["23503".to_owned()],
        "an orphan row of c"
    );
    assert_eq!(run(&mut session, "SELECT pid FROM c"), Vec::<String>::new());
    assert_eq!(
        conn.prepare("SELECT count(*) FROM c")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(0)]],
        "the refused row was not added"
    );
    assert_eq!(
        run(&mut session, "INSERT INTO p (id) VALUES (1)"),
        Vec::<String>::new()
    );
    assert_eq!(
        run(&mut session, "INSERT INTO c (pid) VALUES (1)"),
        Vec::<String>::new()
    );
}

fn cstring(body: &mut Vec<u8>, text: &str) {
    body.extend_from_slice(text.as_bytes());
    body.push(0);
}

/// One extended-protocol message to `executor`, its answer added to `out`: the SQLSTATE of its
/// refusal, whether returned or answered as an ErrorResponse.
fn send(executor: &mut Executor, tag: u8, body: &[u8], out: &mut Vec<u8>) -> Option<String> {
    let message = Message::read(tag, body).unwrap();
    let start = out.len();
    match executor.extended(message, out) {
        Err(error) => Some(error.code.code().to_owned()),
        Ok(_) => sqlstates(&out[start..]).into_iter().next(),
    }
}

/// Parse of `sql` as statement `name`, its parameters' types left to analysis.
fn parse(executor: &mut Executor, name: &str, sql: &str) -> Option<String> {
    parse_typed(executor, name, sql, &[])
}

/// Parse of `sql` as statement `name`, the client giving its parameters' type OIDs.
fn parse_typed(executor: &mut Executor, name: &str, sql: &str, types: &[u32]) -> Option<String> {
    let mut body = Vec::new();
    cstring(&mut body, name);
    cstring(&mut body, sql);
    body.extend_from_slice(&i16::try_from(types.len()).unwrap().to_be_bytes());
    for type_oid in types {
        body.extend_from_slice(&type_oid.to_be_bytes());
    }
    send(executor, b'P', &body, &mut Vec::new())
}

/// Bind of statement `name` to the unnamed portal over text `params`, Execute of all its rows and
/// Sync: the first column of each DataRow, or the SQLSTATE the Bind or Execute refused.
fn bind_execute(
    executor: &mut Executor,
    name: &str,
    params: &[&str],
) -> Result<Vec<String>, String> {
    let mut body = Vec::new();
    cstring(&mut body, "");
    cstring(&mut body, name);
    body.extend_from_slice(&0i16.to_be_bytes());
    body.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
    for param in params {
        body.extend_from_slice(&i32::try_from(param.len()).unwrap().to_be_bytes());
        body.extend_from_slice(param.as_bytes());
    }
    body.extend_from_slice(&0i16.to_be_bytes());
    let mut out = Vec::new();
    let refused = send(executor, b'B', &body, &mut out).or_else(|| {
        let mut body = Vec::new();
        cstring(&mut body, "");
        body.extend_from_slice(&0i32.to_be_bytes());
        send(executor, b'E', &body, &mut out)
    });
    executor.sync(&mut Vec::new()).unwrap();
    if let Some(code) = refused {
        return Err(code);
    }
    if let Some(code) = sqlstates(&out).into_iter().next() {
        return Err(code);
    }
    let mut values = Vec::new();
    let mut at = 0;
    while at + 5 <= out.len() {
        let len = u32::from_be_bytes(out[at + 1..at + 5].try_into().unwrap()) as usize;
        if out[at] == b'D' {
            let size = i32::from_be_bytes(out[at + 7..at + 11].try_into().unwrap());
            let start = at + 11;
            values.push(
                String::from_utf8(out[start..start + usize::try_from(size).unwrap()].to_vec())
                    .unwrap(),
            );
        }
        at += 1 + len;
    }
    Ok(values)
}

/// T-PG.10.1 (a prepared statement's Binds reuse one analysis while the schema stands, and make it
/// again once the schema changed, as 19's `RevalidateCachedQuery` does,
/// src/backend/utils/cache/plancache.c). Do: Parse `SELECT v FROM t WHERE k = $1`, its parameter's
/// type left to analysis, then Bind, Execute and Sync it 16 times over different keys. Expect:
/// each answers its key's row, and the 15 Binds after the first made no analysis. Do: make another
/// table, then Bind it twice. Expect: the right rows, and exactly one more analysis. Do: replace
/// `t` with one whose `v` is text. Expect: its Bind refused `0A000` (cached plan must not change
/// result type), never the old analysis's rows.
#[test]
fn a_prepared_statement_is_analyzed_once_per_schema() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("analyzed.db"));
    let mut session = executor(&conn);
    conn.execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    for k in 0..16 {
        conn.execute(format!("INSERT INTO t VALUES ({k}, {})", k * 10))
            .unwrap();
    }
    assert_eq!(
        parse(&mut session, "s", "SELECT v FROM t WHERE k = $1"),
        None
    );
    assert_eq!(
        bind_execute(&mut session, "s", &["0"]),
        Ok(vec!["0".to_owned()])
    );
    let parsed = session.analyses();
    assert!(parsed >= 1, "the statement was analyzed");
    for k in 1..16 {
        assert_eq!(
            bind_execute(&mut session, "s", &[&k.to_string()]),
            Ok(vec![(k * 10).to_string()])
        );
    }
    assert_eq!(
        session.analyses(),
        parsed,
        "15 more Binds reused the first one's analysis"
    );

    conn.execute("CREATE TABLE other (x integer)").unwrap();
    assert_eq!(
        bind_execute(&mut session, "s", &["3"]),
        Ok(vec!["30".to_owned()])
    );
    assert_eq!(
        bind_execute(&mut session, "s", &["4"]),
        Ok(vec!["40".to_owned()])
    );
    assert_eq!(
        session.analyses(),
        parsed + 1,
        "the schema changed once: one more analysis"
    );

    conn.execute("DROP TABLE t").unwrap();
    conn.execute("CREATE TABLE t (k integer primary key, v text)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (3, 'three')").unwrap();
    assert_eq!(
        bind_execute(&mut session, "s", &["3"]),
        Err("0A000".to_owned())
    );
}

/// T-PG.10.1 (as above, where the client gives the parameters' types, `int4` being OID 23 in
/// src/include/catalog/pg_type.dat): the Parse's analysis is the one its Binds use. Do: Parse
/// `SELECT v FROM t WHERE k = $1` with `$1` typed `int4`, then Bind, Execute and Sync it 16 times.
/// Expect: each answers its key's row, and no Bind made an analysis.
#[test]
fn a_typed_parse_analysis_serves_every_bind() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("typed.db"));
    let mut session = executor(&conn);
    conn.execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    for k in 0..16 {
        conn.execute(format!("INSERT INTO t VALUES ({k}, {})", k * 10))
            .unwrap();
    }
    assert_eq!(
        parse_typed(&mut session, "s", "SELECT v FROM t WHERE k = $1", &[23]),
        None
    );
    let parsed = session.analyses();
    assert!(parsed >= 1, "the Parse analyzed its statement");
    for k in 0..16 {
        assert_eq!(
            bind_execute(&mut session, "s", &[&k.to_string()]),
            Ok(vec![(k * 10).to_string()])
        );
    }
    assert_eq!(session.analyses(), parsed, "no Bind made an analysis");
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

/// AC-MB.1.2 (what a session holds is charged while it holds it and given back when it lets go,
/// refused `out_of_memory` `53200` where there is no room): a prepared statement's kept analysis
/// is charged with the statement. Do: under a budget of one byte, Parse a statement. Expect:
/// `53200` and nothing held. Do: under an ample budget, Parse it, Bind, Execute and Sync it 8
/// times, then Close it. Expect: the right row each time, more held while the statement stands,
/// and the sessions' share back to what it held before the Parse once it is closed.
#[test]
fn a_kept_analysis_is_charged_with_its_statement_53200() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("budget.db"));
    conn.execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();

    let tight = Budget::new(Box::new(FixedLimit(1)));
    let mut session = executor(&conn).charged_to(Arc::clone(&tight));
    assert_eq!(
        parse(&mut session, "s", "SELECT v FROM t WHERE k = $1"),
        Some("53200".to_owned())
    );
    session.sync(&mut Vec::new()).unwrap();
    assert_eq!(tight.held(Use::Sessions), 0);
    drop(session);

    let ample = Budget::new(Box::new(FixedLimit(64 * 1024 * 1024)));
    let mut session = executor(&conn).charged_to(Arc::clone(&ample));
    let before = ample.held(Use::Sessions);
    assert_eq!(
        parse(&mut session, "s", "SELECT v FROM t WHERE k = $1"),
        None
    );
    let parsed = ample.held(Use::Sessions);
    assert!(parsed > before, "the statement is charged while it stands");
    for _ in 0..8 {
        assert_eq!(
            bind_execute(&mut session, "s", &["1"]),
            Ok(vec!["10".to_owned()])
        );
        assert_eq!(
            ample.held(Use::Sessions),
            parsed,
            "a Bind keeps nothing past its Sync"
        );
    }
    let mut close = vec![b'S'];
    cstring(&mut close, "s");
    assert_eq!(send(&mut session, b'C', &close, &mut Vec::new()), None);
    session.sync(&mut Vec::new()).unwrap();
    assert_eq!(
        ample.held(Use::Sessions),
        before,
        "nothing held once it is closed"
    );

    // The same statement with its parameter's type given keeps its Parse's analysis; one whose
    // type analysis infers keeps its first Bind's. Each is charged the same, at its Parse.
    let untyped = ample.held(Use::Sessions);
    assert_eq!(
        parse(&mut session, "u", "SELECT v FROM t WHERE k = $1"),
        None
    );
    let untyped = ample.held(Use::Sessions) - untyped;
    let typed = ample.held(Use::Sessions);
    assert_eq!(
        parse_typed(&mut session, "g", "SELECT v FROM t WHERE k = $1", &[23]),
        None
    );
    let typed = ample.held(Use::Sessions) - typed;
    assert_eq!(
        untyped, typed,
        "a kept analysis is charged whether its Parse or its first Bind keeps it"
    );
}
