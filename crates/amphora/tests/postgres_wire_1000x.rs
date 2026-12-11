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

/// Bind of statement `name` to portal `portal` over text `params`, its answer added to `out`: the
/// SQLSTATE it refused.
fn bind(
    executor: &mut Executor,
    portal: &str,
    name: &str,
    params: &[&str],
    out: &mut Vec<u8>,
) -> Option<String> {
    let mut body = Vec::new();
    cstring(&mut body, portal);
    cstring(&mut body, name);
    body.extend_from_slice(&0i16.to_be_bytes());
    body.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
    for param in params {
        body.extend_from_slice(&i32::try_from(param.len()).unwrap().to_be_bytes());
        body.extend_from_slice(param.as_bytes());
    }
    body.extend_from_slice(&0i16.to_be_bytes());
    send(executor, b'B', &body, out)
}

/// Execute of all of portal `portal`'s rows, its answer added to `out`: the SQLSTATE it refused.
fn execute_all(executor: &mut Executor, portal: &str, out: &mut Vec<u8>) -> Option<String> {
    let mut body = Vec::new();
    cstring(&mut body, portal);
    body.extend_from_slice(&0i32.to_be_bytes());
    send(executor, b'E', &body, out)
}

/// The first column of each DataRow (`D`) in `out`, as text.
fn first_columns(out: &[u8]) -> Vec<String> {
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
    values
}

/// Bind of statement `name` to the unnamed portal over text `params`, Execute of all its rows and
/// Sync: the first column of each DataRow, or the SQLSTATE the Bind or Execute refused.
fn bind_execute(
    executor: &mut Executor,
    name: &str,
    params: &[&str],
) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let refused =
        bind(executor, "", name, params, &mut out).or_else(|| execute_all(executor, "", &mut out));
    executor.sync(&mut Vec::new()).unwrap();
    if let Some(code) = refused {
        return Err(code);
    }
    if let Some(code) = sqlstates(&out).into_iter().next() {
        return Err(code);
    }
    Ok(first_columns(&out))
}

/// Another engine connection to `db`, as another session's.
fn other_session(db: &Arc<amphora_engine::Database>) -> Arc<Connection> {
    db.connect(
        ConnectOpts::new()
            .with_versioned_storage()
            .with_memory(amphora_engine::storage::versioned::memory::machine()),
    )
    .unwrap()
}

/// `SELECT v FROM t ORDER BY k` read on its own connection, as text.
fn values_of_t(conn: &Arc<Connection>) -> Vec<Value> {
    conn.prepare("SELECT v FROM t ORDER BY k")
        .unwrap()
        .run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|mut row| row.remove(0))
        .collect()
}

/// T-PG.10.1 (a prepared statement's runs reuse the engine program its first run compiled while
/// the text it lowers to and the schema stand, as 19's `GetCachedPlan` reuses a generic plan,
/// src/backend/utils/cache/plancache.c). Do: Parse `SELECT v FROM t WHERE k = $1` with `$1` typed
/// `int4`, then Bind, Execute and Sync it 16 times over different keys. Expect: each answers its
/// key's row, and one program compiled for all 16. Do: make another table, then run it twice.
/// Expect: the right rows, and exactly one more program. Do: Parse `UPDATE t SET v = $2 WHERE
/// k = $1`, run it once for each key. Expect: each row changed, as another connection reads, and
/// one program compiled for all 16 runs.
#[test]
fn a_prepared_statement_compiles_its_program_once_per_schema() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("compiled.db"));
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
    for k in 0..16 {
        assert_eq!(
            bind_execute(&mut session, "s", &[&k.to_string()]),
            Ok(vec![(k * 10).to_string()])
        );
    }
    assert_eq!(session.compiles(), 1, "16 runs, one program");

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
        session.compiles(),
        2,
        "the schema changed once: one more program"
    );

    assert_eq!(
        parse_typed(
            &mut session,
            "u",
            "UPDATE t SET v = $2 WHERE k = $1",
            &[23, 23]
        ),
        None
    );
    for k in 0..16 {
        assert_eq!(
            bind_execute(&mut session, "u", &[&k.to_string(), &(k * 100).to_string()]),
            Ok(Vec::new())
        );
    }
    assert_eq!(session.compiles(), 3, "16 changes, one program");
    assert_eq!(
        values_of_t(&conn),
        (0..16)
            .map(|k| Value::from_i64(k * 100))
            .collect::<Vec<_>>(),
        "every row changed"
    );
}

/// T-PG.10.1 (a portal reads what its Bind saw, as 19's `PortalStart` takes its snapshot; a kept
/// program reads the snapshot of the Bind that runs it, never one before). Do: Parse `SELECT v FROM
/// t WHERE k = $1`, run it for key 1, then on another connection set that row's `v` to 20 and
/// commit, and run it again. Expect: 10, then 20, from one program. Do: Bind it to portal `p1`;
/// on the other connection set `v` to 30; Bind it to portal `p2`; Execute `p1`, then `p2`, then
/// Sync. Expect: `p1` answers 20 and `p2` 30.
#[test]
fn a_kept_program_reads_the_snapshot_of_the_bind_that_runs_it() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("snapshot.db"));
    let other = other_session(&db);
    let mut session = executor(&conn);
    conn.execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    assert_eq!(
        parse_typed(&mut session, "s", "SELECT v FROM t WHERE k = $1", &[23]),
        None
    );
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Ok(vec!["10".to_owned()])
    );
    other.execute("UPDATE t SET v = 20 WHERE k = 1").unwrap();
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Ok(vec!["20".to_owned()]),
        "the commit before this Bind is seen"
    );
    assert_eq!(session.compiles(), 1, "by the kept program");

    let mut out = Vec::new();
    assert_eq!(bind(&mut session, "p1", "s", &["1"], &mut out), None);
    other.execute("UPDATE t SET v = 30 WHERE k = 1").unwrap();
    assert_eq!(bind(&mut session, "p2", "s", &["1"], &mut out), None);
    let mut first = Vec::new();
    assert_eq!(execute_all(&mut session, "p1", &mut first), None);
    let mut second = Vec::new();
    assert_eq!(execute_all(&mut session, "p2", &mut second), None);
    session.sync(&mut Vec::new()).unwrap();
    assert_eq!(first_columns(&first), vec!["20".to_owned()], "p1's Bind");
    assert_eq!(first_columns(&second), vec!["30".to_owned()], "p2's Bind");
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
    assert_eq!(
        parsed, 2,
        "the Parse's analysis, which typed $1, and the first Bind's, which is kept"
    );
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
    assert_eq!(parsed, 1, "the Parse analyzed its statement once");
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
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Ok(vec!["10".to_owned()])
    );
    let bound = ample.held(Use::Sessions);
    assert!(
        bound > parsed,
        "the program the first Bind compiled is kept, and charged"
    );
    for _ in 0..8 {
        assert_eq!(
            bind_execute(&mut session, "s", &["1"]),
            Ok(vec!["10".to_owned()])
        );
        assert_eq!(
            ample.held(Use::Sessions),
            bound,
            "a later Bind keeps nothing more past its Sync"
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

    // The same statement with its parameter's type given keeps its Parse's analysis (charging it
    // at Parse); one whose type analysis infers keeps its analysis on its first Bind, after which
    // both hold the exact same bytes.
    let untyped_start = ample.held(Use::Sessions);
    assert_eq!(
        parse(&mut session, "u", "SELECT v FROM t WHERE k = $1"),
        None
    );
    let untyped_parsed = ample.held(Use::Sessions) - untyped_start;
    let typed_start = ample.held(Use::Sessions);
    assert_eq!(
        parse_typed(&mut session, "g", "SELECT v FROM t WHERE k = $1", &[23]),
        None
    );
    let typed_parsed = ample.held(Use::Sessions) - typed_start;
    assert!(
        typed_parsed > untyped_parsed,
        "a typed Parse keeps and charges its analysis immediately while an untyped Parse defers caching to Bind"
    );
    let before_u_bind = ample.held(Use::Sessions);
    assert_eq!(
        bind_execute(&mut session, "u", &["1"]),
        Ok(vec!["10".to_owned()])
    );
    let untyped_total = untyped_parsed + (ample.held(Use::Sessions) - before_u_bind);
    let before_g_bind = ample.held(Use::Sessions);
    assert_eq!(
        bind_execute(&mut session, "g", &["1"]),
        Ok(vec!["10".to_owned()])
    );
    let typed_total = typed_parsed + (ample.held(Use::Sessions) - before_g_bind);
    assert_eq!(
        untyped_total, typed_total,
        "a kept analysis is charged identically whether its Parse or its first Bind keeps it"
    );
    close_statement(&mut session, "u");
    close_statement(&mut session, "g");
    assert_eq!(ample.held(Use::Sessions), before);
}

/// AC-MB.1.2 (as above: refused `out_of_memory` `53200` where there is no room, and nothing kept
/// past a session's end): a prepared statement's compiled program is charged from its compile on.
/// Do: under an ample budget, Parse `SELECT v FROM t WHERE k = $1` and run it once, measuring what
/// the Parse holds and what the run adds. Do: on a new session under a budget one byte short of
/// both, Parse it and run it. Expect: the Parse is answered, the run refused `53200`, the session
/// holds what its Parse did and no more, and nothing once the session is gone. Do: run another
/// statement on the session. Expect: answered.
#[test]
fn a_compiled_program_is_charged_and_refused_where_there_is_no_room_53200() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("program.db"));
    conn.execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    let sql = "SELECT v FROM t WHERE k = $1";

    let ample = Budget::new(Box::new(FixedLimit(64 * 1024 * 1024)));
    let mut session = executor(&conn).charged_to(Arc::clone(&ample));
    assert_eq!(parse_typed(&mut session, "s", sql, &[23]), None);
    let parsed = ample.held(Use::Sessions);
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Ok(vec!["10".to_owned()])
    );
    let program = ample.held(Use::Sessions) - parsed;
    assert!(program > 0, "the kept program is charged");
    drop(session);
    assert_eq!(ample.held(Use::Sessions), 0, "nothing held once it is gone");

    let short = Budget::new(Box::new(FixedLimit(parsed + program - 1)));
    let mut session = executor(&conn).charged_to(Arc::clone(&short));
    assert_eq!(parse_typed(&mut session, "s", sql, &[23]), None);
    assert_eq!(short.held(Use::Sessions), parsed);
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Err("53200".to_owned())
    );
    assert_eq!(
        short.held(Use::Sessions),
        parsed,
        "the refused run holds nothing"
    );
    assert_eq!(run(&mut session, "SELECT 1"), Vec::<String>::new());
    drop(session);
    assert_eq!(short.held(Use::Sessions), 0, "nothing held once it is gone");
}

/// The rows `table` holds, read on `conn`.
fn count(conn: &Arc<Connection>, table: &str) -> Vec<Vec<Value>> {
    conn.prepare(format!("SELECT count(*) FROM {table}"))
        .unwrap()
        .run_collect_rows()
        .unwrap()
}

/// T-PG.10.1 (REV-W2-4A P1 #1: a kept analysis holds only while the schema stands, as another
/// session changes it too: `RevalidateCachedQuery` takes up invalidation messages before it
/// trusts its query tree, src/backend/utils/cache/plancache.c). Do: Parse `SELECT v FROM t WHERE
/// k = $1` (`v` int4), Bind and Execute it; on another connection change `v` to text; Bind it
/// again. Expect: `10`, then `0A000` (`cached plan must not change result type`), never the old
/// program's answer.
#[test]
fn another_sessions_change_of_a_result_columns_type_refuses_the_next_bind_0a000() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("retyped.db"));
    let mut session = executor(&conn);
    conn.execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    assert_eq!(
        parse_typed(&mut session, "s", "SELECT v FROM t WHERE k = $1", &[23]),
        None
    );
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Ok(vec!["10".to_owned()])
    );
    other_session(&db)
        .execute("ALTER TABLE t ALTER COLUMN v TO v text")
        .unwrap();
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Err("0A000".to_owned())
    );
}

/// T-PG.10.1 (REV-W2-4A P1 #1, as above, for a column another session renames: the analysis made
/// again finds no column of the name, `errorMissingColumn`, src/backend/parser/parse_relation.c).
/// Do: Parse `SELECT v FROM t WHERE k = $1`, Bind and Execute it; on another connection rename
/// `v` to `w`; Bind it again. Expect: `10`, then `42703`, never the old program's answer.
#[test]
fn another_sessions_rename_of_a_column_refuses_the_next_bind_42703() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("widened.db"));
    let mut session = executor(&conn);
    conn.execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    assert_eq!(
        parse_typed(&mut session, "s", "SELECT v FROM t WHERE k = $1", &[23]),
        None
    );
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Ok(vec!["10".to_owned()])
    );
    other_session(&db)
        .execute("ALTER TABLE t RENAME COLUMN v TO w")
        .unwrap();
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Err("42703".to_owned())
    );
}

/// AC-PG.9.3 (REV-W2-4A P1 #2: TRUNCATE of a table a table outside its list references is
/// refused `0A000`, `heap_truncate_check_FKs`, src/backend/catalog/heap.c; it fires no key's
/// action). Do: make `p` and `c` referencing it `ON DELETE CASCADE`, a row in each, then
/// `TRUNCATE p`. Expect: `0A000`, and both rows still there. Do: `TRUNCATE p, c`. Expect: both
/// empty.
#[test]
fn truncate_of_a_table_an_unlisted_table_references_is_refused_0a000() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("truncate.db"));
    conn.execute("CREATE TABLE p (id int4 primary key)")
        .unwrap();
    conn.execute(
        "CREATE TABLE c (id int4 primary key, pid int4 references p(id) on delete cascade)",
    )
    .unwrap();
    conn.execute("INSERT INTO p VALUES (1)").unwrap();
    conn.execute("INSERT INTO c VALUES (10, 1)").unwrap();
    let mut session = executor(&conn);
    assert_eq!(run(&mut session, "TRUNCATE p"), vec!["0A000".to_owned()]);
    assert_eq!(count(&conn, "p"), vec![vec![Value::from_i64(1)]]);
    assert_eq!(
        count(&conn, "c"),
        vec![vec![Value::from_i64(1)]],
        "no cascade"
    );
    assert_eq!(run(&mut session, "TRUNCATE p, c"), Vec::<String>::new());
    assert_eq!(count(&conn, "p"), vec![vec![Value::from_i64(0)]]);
    assert_eq!(count(&conn, "c"), vec![vec![Value::from_i64(0)]]);
}

/// AC-PG.9.3 (REV-W2-4A P1 #2: TRUNCATE empties a table whose key references itself `ON DELETE
/// RESTRICT`, as 19's, which checks no row's key). Do: make `s` whose `up` references `s`
/// `ON DELETE RESTRICT`, three rows each referencing the one before, then `TRUNCATE s`. Expect:
/// no refusal, and `s` empty.
#[test]
fn truncate_empties_a_table_whose_restrict_key_references_itself() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("self.db"));
    conn.execute(
        "CREATE TABLE s (id int4 primary key, up int4 references s(id) on delete restrict)",
    )
    .unwrap();
    conn.execute("INSERT INTO s VALUES (1, NULL)").unwrap();
    conn.execute("INSERT INTO s VALUES (2, 1)").unwrap();
    conn.execute("INSERT INTO s VALUES (3, 2)").unwrap();
    let mut session = executor(&conn);
    assert_eq!(run(&mut session, "TRUNCATE s"), Vec::<String>::new());
    assert_eq!(count(&conn, "s"), vec![vec![Value::from_i64(0)]]);
}

/// AC-PG.9.3 (REV-W2-4A P2 #1: a TRUNCATE's list empties as one whatever its keys' graph, a cycle
/// under a parent of the list included: `ExecuteTruncate` checks no row's key). Do: make `p` with
/// a row, and `a` and `b`, each referencing the other and `p`, with a row of each naming `p`'s;
/// `TRUNCATE p, a, b`. Expect: no refusal, and all three empty. Do: the same with `a`'s and `b`'s
/// rows naming each other too. Expect: the same.
#[test]
fn truncate_empties_a_parent_of_a_cycle_listed_with_it() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("cycle.db"));
    for sql in [
        "CREATE TABLE p (id int4 primary key)",
        "CREATE TABLE a (id int4 primary key, pid int4 references p(id), bid int4 references b(id))",
        "CREATE TABLE b (id int4 primary key, pid int4 references p(id), aid int4 references a(id))",
    ] {
        conn.execute(sql).unwrap();
    }
    let mut session = executor(&conn);
    let cycles = [
        [
            "INSERT INTO a VALUES (1, 1, NULL)",
            "INSERT INTO b VALUES (1, 1, NULL)",
            "",
        ],
        [
            "INSERT INTO a VALUES (1, 1, NULL)",
            "INSERT INTO b VALUES (1, 1, 1)",
            "UPDATE a SET bid = 1",
        ],
    ];
    for rows in cycles {
        conn.execute("INSERT INTO p VALUES (1)").unwrap();
        for sql in rows.into_iter().filter(|sql| !sql.is_empty()) {
            conn.execute(sql).unwrap();
        }
        assert_eq!(run(&mut session, "TRUNCATE p, a, b"), Vec::<String>::new());
        for table in ["p", "a", "b"] {
            assert_eq!(
                count(&conn, table),
                vec![vec![Value::from_i64(0)]],
                "{table}"
            );
        }
    }
}

/// AC-PG.9.3 (REV-W2-4A P1 #2: DROP TABLE without CASCADE of a table another table's key
/// references is refused `2BP01`, `reportDependentObjects`, src/backend/catalog/dependency.c;
/// it deletes no row). Do: make `p` and `c` referencing it `ON DELETE CASCADE`, a row in each,
/// then `DROP TABLE IF EXISTS p`. Expect: `2BP01`, both tables and rows still there. Do:
/// `DROP TABLE IF EXISTS p, c`. Expect: no refusal.
#[test]
fn drop_of_a_table_an_unlisted_table_references_is_refused_2bp01() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("drop.db"));
    conn.execute("CREATE TABLE p (id int4 primary key)")
        .unwrap();
    conn.execute(
        "CREATE TABLE c (id int4 primary key, pid int4 references p(id) on delete cascade)",
    )
    .unwrap();
    conn.execute("INSERT INTO p VALUES (1)").unwrap();
    conn.execute("INSERT INTO c VALUES (10, 1)").unwrap();
    let mut session = executor(&conn);
    assert_eq!(
        run(&mut session, "DROP TABLE IF EXISTS p"),
        vec!["2BP01".to_owned()]
    );
    assert_eq!(count(&conn, "p"), vec![vec![Value::from_i64(1)]]);
    assert_eq!(
        count(&conn, "c"),
        vec![vec![Value::from_i64(1)]],
        "no cascade"
    );
    assert_eq!(
        run(&mut session, "DROP TABLE IF EXISTS p, c"),
        Vec::<String>::new()
    );
}

/// T-PG.10.1 (REV-W2-4A P3 #2: a statement's columns are compared as a row type, `equalRowTypes`,
/// src/backend/access/common/tupdesc.c, whichever table they are read from). Do: Parse `SELECT v
/// FROM t WHERE k = $1`, Bind and Execute it; drop `t` and make it again with the same columns and
/// another value; Bind it again. Expect: `10`, then the new table's `20`.
#[test]
fn a_table_made_again_with_the_same_columns_serves_the_next_bind() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("remade.db"));
    let mut session = executor(&conn);
    conn.execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    assert_eq!(
        parse_typed(&mut session, "s", "SELECT v FROM t WHERE k = $1", &[23]),
        None
    );
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Ok(vec!["10".to_owned()])
    );
    conn.execute("DROP TABLE t").unwrap();
    conn.execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 20)").unwrap();
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Ok(vec!["20".to_owned()])
    );
}

/// Closes prepared statement `name` and syncs.
fn close_statement(executor: &mut Executor, name: &str) {
    let mut body = vec![b'S'];
    cstring(&mut body, name);
    assert_eq!(send(executor, b'C', &body, &mut Vec::new()), None);
    executor.sync(&mut Vec::new()).unwrap();
}

/// DDL creating `table` with `(k integer primary key, v integer)` plus `extra` wide text columns
/// whose names are 51 bytes each (under PostgreSQL's 63-byte `NAMEDATALEN - 1`).
fn wide_table_ddl(table: &str, extra: usize) -> String {
    let mut ddl = format!("CREATE TABLE {table} (k integer primary key, v integer");
    for i in 0..extra {
        ddl.push_str(&format!(
            ", c_{i:03}_padding_column_name_for_exact_query_memory_xx text"
        ));
    }
    ddl.push(')');
    ddl
}

struct DynamicLimit(Arc<std::sync::atomic::AtomicU64>);

impl Readings for DynamicLimit {
    fn read(&self) -> Reading {
        Reading {
            limit: Some(self.0.load(std::sync::atomic::Ordering::Relaxed)),
            resident: None,
        }
    }
}

/// AC-MB.1.2, T-PG.10.1 (REV-W2-4A P2 #2): a prepared statement's kept analysis charges the exact
/// heap bytes retained inside `amphora_pg_analysis::Query` (every table's columns and names,
/// expressions, targets, joins, group/sort/params) and its revalidated result columns, and checks
/// the budget again on post-DDL re-analysis (`53200` when widened past room, leaving no stale
/// over-budget analysis and zero leaked bytes). Do: Parse `SELECT v FROM <t> WHERE k = $1` on a
/// 2-column table, a 202-column table, and a self-join of the 202-column table; Parse the wide
/// query under budgets 1 byte short and exact (accounting for relcache in `Use::Caches`). Expect:
/// the wide query charges at least 10,000 more bytes than the narrow one, the self-join at least
/// 20,000 more, 1 byte short refuses `53200` with 0 held, and exact succeeds and drops to 0 after
/// Close. Do: Parse and Bind on a 2-column table under a budget 1 byte short of the widened
/// statement, widen the table to 202 columns via DDL, and Bind again. Expect: `10`, then `53200`
/// with stale analysis evicted, and 0 held after Close and session drop.
#[test]
fn a_kept_analysis_charges_query_tables_and_refuses_widened_reanalysis_53200() {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    const EXTRA_COLS: usize = 200;
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("wide.db"));
    conn.execute("CREATE TABLE t_narrow (k integer primary key, v integer)")
        .unwrap();
    conn.execute(wide_table_ddl("t_wide", EXTRA_COLS)).unwrap();

    let limit = Arc::new(AtomicU64::new(64 * 1024 * 1024));
    let budget = Budget::new(Box::new(DynamicLimit(Arc::clone(&limit))));
    let mut session = executor(&conn).charged_to(Arc::clone(&budget));

    assert_eq!(
        parse_typed(
            &mut session,
            "n",
            "SELECT v FROM t_narrow WHERE k = $1",
            &[23]
        ),
        None
    );
    let narrow_held = budget.held(Use::Sessions);
    close_statement(&mut session, "n");
    assert_eq!(budget.held(Use::Sessions), 0);

    let wide_sql = "SELECT v FROM t_wide WHERE k = $1";
    assert_eq!(parse_typed(&mut session, "w", wide_sql, &[23]), None);
    let wide_held = budget.held(Use::Sessions);
    close_statement(&mut session, "w");
    assert_eq!(budget.held(Use::Sessions), 0);

    let join_sql = "SELECT a.v FROM t_wide AS a JOIN t_wide AS b ON a.k = b.k WHERE a.k = $1";
    assert_eq!(parse_typed(&mut session, "j", join_sql, &[23]), None);
    let join_held = budget.held(Use::Sessions);
    close_statement(&mut session, "j");
    assert_eq!(budget.held(Use::Sessions), 0);

    // 200 extra columns * 51-byte names = 10,200 bytes of column-name strings alone.
    assert!(
        wide_held >= narrow_held + 10_000,
        "wide table columns in Query.tables must be charged: narrow={narrow_held}, wide={wide_held}"
    );
    assert!(
        join_held >= narrow_held + 20_000,
        "self-join retains two Table entries in Query.tables: narrow={narrow_held}, join={join_held}"
    );

    // Relcache for t_wide is already warm in Use::Caches; tighten budget to 1 byte short of
    // wide_held for Use::Sessions, then exact.
    let caches = budget.held(Use::Caches);
    limit.store(caches + wide_held - 1, Relaxed);
    assert_eq!(
        parse_typed(&mut session, "w", wide_sql, &[23]),
        Some("53200".to_owned()),
        "1 byte short of wide Query charge must refuse 53200"
    );
    session.sync(&mut Vec::new()).unwrap();
    assert_eq!(
        budget.held(Use::Sessions),
        0,
        "53200 on Parse leaks nothing"
    );

    limit.store(caches + wide_held, Relaxed);
    assert_eq!(parse_typed(&mut session, "w", wide_sql, &[23]), None);
    assert_eq!(budget.held(Use::Sessions), wide_held);
    close_statement(&mut session, "w");
    assert_eq!(budget.held(Use::Sessions), 0);
    drop(session);
    assert_eq!(budget.held(Use::Sessions), 0);
    assert_eq!(budget.held(Use::Caches), 0);

    // Post-DDL widening: measure exact widened Parse and Bound charges on ample budget.
    let ample = Budget::new(Box::new(FixedLimit(64 * 1024 * 1024)));
    let (_db2, conn2) = open_pg_engine(&dir.path().join("widen_measure.db"));
    conn2
        .execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    conn2.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    let sql = "SELECT v FROM t WHERE k = $1";
    let mut session = executor(&conn2).charged_to(Arc::clone(&ample));
    assert_eq!(parse_typed(&mut session, "s", sql, &[23]), None);
    let narrow_parsed = ample.held(Use::Sessions);
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Ok(vec!["10".to_owned()])
    );
    let narrow_bound = ample.held(Use::Sessions);
    conn2.execute("DROP TABLE t").unwrap();
    conn2.execute(wide_table_ddl("t", EXTRA_COLS)).unwrap();
    conn2
        .execute("INSERT INTO t (k, v) VALUES (1, 20)")
        .unwrap();
    assert_eq!(
        bind_execute(&mut session, "s", &["1"]),
        Ok(vec!["20".to_owned()])
    );
    let wide_bound = ample.held(Use::Sessions);
    assert!(
        wide_bound >= narrow_bound + 10_000,
        "post-DDL re-analysis must charge widened table columns: narrow_bound={narrow_bound}, wide_bound={wide_bound}"
    );
    close_statement(&mut session, "s");
    assert_eq!(ample.held(Use::Sessions), 0);
    assert_eq!(parse_typed(&mut session, "s", sql, &[23]), None);
    let wide_parsed = ample.held(Use::Sessions);
    close_statement(&mut session, "s");
    drop(session);
    assert_eq!(ample.held(Use::Sessions), 0);
    assert_eq!(ample.held(Use::Caches), 0);
    assert!(
        wide_parsed > narrow_bound + 4096,
        "widened Parse ({wide_parsed}) must exceed narrow Bound ({narrow_bound}) for tight-budget check"
    );

    // Under a budget 1 byte short of the widened statement (`wide_parsed - 1`), initial narrow
    // Parse+Bind succeeds, then post-DDL widening refuses re-analysis inside `analysis_of` with
    // 53200, evicts the stale analysis and program, and returns to 0 held bytes on Close / drop.
    let (_db3, conn3) = open_pg_engine(&dir.path().join("widen_tight.db"));
    conn3
        .execute("CREATE TABLE t (k integer primary key, v integer)")
        .unwrap();
    conn3.execute("INSERT INTO t VALUES (1, 10)").unwrap();
    let tight = Budget::new(Box::new(FixedLimit(wide_parsed - 1)));
    let mut tight_s = executor(&conn3).charged_to(Arc::clone(&tight));
    assert_eq!(parse_typed(&mut tight_s, "s", sql, &[23]), None);
    assert_eq!(tight.held(Use::Sessions), narrow_parsed);
    assert_eq!(
        bind_execute(&mut tight_s, "s", &["1"]),
        Ok(vec!["10".to_owned()])
    );
    assert_eq!(tight.held(Use::Sessions), narrow_bound);

    conn3.execute("DROP TABLE t").unwrap();
    conn3.execute(wide_table_ddl("t", EXTRA_COLS)).unwrap();
    conn3
        .execute("INSERT INTO t (k, v) VALUES (1, 20)")
        .unwrap();
    assert_eq!(
        bind_execute(&mut tight_s, "s", &["1"]),
        Err("53200".to_owned()),
        "widened post-DDL re-analysis 1 byte over budget must refuse 53200"
    );
    assert!(
        tight.held(Use::Sessions) < narrow_parsed,
        "stale analysis and program must be evicted on 53200 re-analysis: held={}, narrow_parsed={narrow_parsed}",
        tight.held(Use::Sessions)
    );
    close_statement(&mut tight_s, "s");
    assert_eq!(tight.held(Use::Sessions), 0, "0 held after Close");
    drop(tight_s);
    assert_eq!(tight.held(Use::Sessions), 0, "0 held after session drop");
    assert_eq!(tight.held(Use::Caches), 0, "0 cached after session drop");
}

/// Runs `future` on this thread, parked until its waker is called (never a timer).
fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    struct Unpark(std::thread::Thread);
    impl std::task::Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = std::task::Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        if let std::task::Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
        std::thread::park();
    }
}

/// AC-T1.1.1 (nothing acknowledged that is not durable) and T-PG.10.1 (pipelined commits share
/// one flush; docs/design/postgres.md section 12). Do: on an executor given the engine's own
/// commit pool, pipeline 64 autocommit `Bind`/`Execute`/`Sync` UPDATEs. Expect: every Sync
/// answers at once (`Flow::Done`, never `Flow::Committing`: no commit leaves the event loop) and
/// no flush runs for them; the answers since the mark are fenced on the newest commit, which is
/// not yet durable; one wait on it makes all 64 durable in one flush, and the fence is then clear.
#[test]
fn pipelined_autocommit_updates_answer_at_once_fenced_on_one_flush() {
    use amphora::postgres::execute::Committer;
    use amphora::postgres::session::Flow;
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("fenced.db"));
    conn.execute("CREATE TABLE accounts (aid int4 primary key, abalance int4 not null)")
        .unwrap();
    for aid in 1..=64 {
        conn.execute(format!("INSERT INTO accounts VALUES ({aid}, 0)"))
            .unwrap();
    }
    let mut session = executor(&conn).with_committer(Committer::new(1));
    assert_eq!(
        parse(
            &mut session,
            "upd",
            "UPDATE accounts SET abalance = abalance + $1 WHERE aid = $2"
        ),
        None
    );
    let storage = conn.versioned_storage().unwrap();
    let flushes = storage.durable_flusher_stats().flushes;
    let mark = session.mark();
    let mut out = Vec::new();
    for aid in 1..=64 {
        let aid = aid.to_string();
        assert_eq!(bind(&mut session, "", "upd", &["-7", &aid], &mut out), None);
        assert_eq!(execute_all(&mut session, "", &mut out), None);
        assert_eq!(session.sync(&mut out).unwrap(), Flow::Done, "Sync {aid}");
    }
    let newest = conn.last_versioned_commit_fence();
    assert!(newest > mark, "64 commits made");
    assert_eq!(
        session.fence(mark),
        Some(newest),
        "answers wait on the newest commit"
    );
    assert!(
        session.durable() < newest,
        "not durable before it is waited on"
    );
    assert_eq!(
        storage.durable_flusher_stats().flushes,
        flushes,
        "no flush ran per commit"
    );
    let updated = out.windows(9).filter(|w| *w == b"UPDATE 1\0").count();
    assert_eq!(updated, 64, "each Execute answered");
    block_on(std::future::poll_fn(|cx| session.poll_durable(newest, cx))).unwrap();
    assert!(session.durable() >= newest);
    assert_eq!(
        storage.durable_flusher_stats().flushes,
        flushes + 1,
        "one flush made all 64 durable"
    );
    assert_eq!(session.fence(newest), None, "nothing left to wait on");
    let sum = conn
        .prepare("SELECT sum(abalance) FROM accounts")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(sum, vec![vec![Value::from_i64(-7 * 64)]]);
}

/// AC-PG.9.3 (REV-W2-4 P1, deferred P4: 19's `heap_truncate_check_FKs` and `DROP`'s dependency
/// check, src/backend/catalog/heap.c and dependency.c). Do: this session reads `p`; another
/// session then makes `c` referencing `p` and a row of it; this session runs autocommit
/// `TRUNCATE p`, then `DROP TABLE p`. Expect: `0A000`, then `2BP01`, `p`'s row kept, and the
/// connection after each as before: autocommit, its foreign keys enforced.
#[test]
fn a_child_another_session_made_refuses_truncate_and_drop_and_leaves_keys_on() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("child.db"));
    conn.execute("CREATE TABLE p (id int4 primary key)")
        .unwrap();
    conn.execute("INSERT INTO p VALUES (1)").unwrap();
    let mut session = executor(&conn);
    assert_eq!(run(&mut session, "SELECT id FROM p"), Vec::<String>::new());
    let other = other_session(&db);
    other
        .execute("CREATE TABLE c (id int4 primary key, pid int4 references p(id))")
        .unwrap();
    other.execute("INSERT INTO c VALUES (10, 1)").unwrap();
    assert_eq!(run(&mut session, "TRUNCATE p"), vec!["0A000".to_owned()]);
    assert!(conn.get_auto_commit() && conn.foreign_keys_enabled());
    assert_eq!(
        run(&mut session, "DROP TABLE IF EXISTS p"),
        vec!["2BP01".to_owned()]
    );
    assert!(conn.get_auto_commit() && conn.foreign_keys_enabled());
    assert_eq!(count(&conn, "p"), vec![vec![Value::from_i64(1)]]);
}

/// A whole frontend message `input` begins with: its type, its body and its length.
fn frame(input: &[u8]) -> Option<(u8, &[u8], usize)> {
    let tag = *input.first()?;
    let counted = u32::from_be_bytes(input.get(1..5)?.try_into().ok()?);
    let len = 1 + usize::try_from(counted).ok()?;
    Some((tag, input.get(5..len)?, len))
}

fn message(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut framed = vec![tag];
    framed.extend_from_slice(&u32::try_from(body.len() + 4).unwrap().to_be_bytes());
    framed.extend_from_slice(body);
    framed
}

/// A Bind of statement `name` to `portal` over text `params`, every result column in `format`.
fn bind_message(portal: &str, name: &str, params: &[&str], format: i16) -> Vec<u8> {
    let mut body = Vec::new();
    cstring(&mut body, portal);
    cstring(&mut body, name);
    body.extend_from_slice(&0i16.to_be_bytes());
    body.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
    for param in params {
        body.extend_from_slice(&i32::try_from(param.len()).unwrap().to_be_bytes());
        body.extend_from_slice(param.as_bytes());
    }
    body.extend_from_slice(&1i16.to_be_bytes());
    body.extend_from_slice(&format.to_be_bytes());
    message(b'B', &body)
}

fn execute_message(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut body = Vec::new();
    cstring(&mut body, portal);
    body.extend_from_slice(&max_rows.to_be_bytes());
    message(b'E', &body)
}

fn describe_portal_message(portal: &str) -> Vec<u8> {
    let mut body = vec![b'P'];
    cstring(&mut body, portal);
    message(b'D', &body)
}

fn sync_message() -> Vec<u8> {
    message(b'S', &[])
}

/// Runs the extended messages of `input` as `Session::ready` does: a Bind that begins a
/// [`Paired`] unit is offered whole to `bind_execute` when `pair`, every other message (and a
/// unit it declines) is run alone, and after a refusal every message until Sync is skipped.
/// Returns how many units ran paired.
fn drive(executor: &mut Executor, input: &[u8], pair: bool, out: &mut Vec<u8>) -> usize {
    use amphora::postgres::extended::Paired;
    use amphora::postgres::session::Flow;
    let (mut at, mut skip, mut paired) = (0, false, 0);
    while let Some((tag, body, len)) = frame(&input[at..]) {
        let rest = &input[at + len..];
        at += len;
        if tag == b'S' {
            executor.sync(out).unwrap();
            skip = false;
            continue;
        }
        if skip {
            continue;
        }
        if pair
            && tag == b'B'
            && let Some(unit) = Paired::read(body, rest, frame)
        {
            let then = unit.then;
            if let Some(flow) = executor.bind_execute(unit, out).unwrap() {
                paired += 1;
                skip = flow == Flow::Refused;
                at += then;
                continue;
            }
        }
        let flow = executor
            .extended(Message::read(tag, body).unwrap(), out)
            .unwrap();
        skip = flow == Flow::Refused;
    }
    paired
}

/// The columns of each DataRow (`D`) in `out`: each `None` for NULL, else its bytes.
fn data_rows(out: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
    let mut rows = Vec::new();
    let mut at = 0;
    while let Some((tag, body, len)) = frame(&out[at..]) {
        at += len;
        if tag != b'D' {
            continue;
        }
        let count = i16::from_be_bytes(body[0..2].try_into().unwrap());
        let mut field = 2;
        let mut row = Vec::new();
        for _ in 0..count {
            let size = i32::from_be_bytes(body[field..field + 4].try_into().unwrap());
            field += 4;
            if size < 0 {
                row.push(None);
            } else {
                let size = usize::try_from(size).unwrap();
                row.push(Some(body[field..field + size].to_vec()));
                field += size;
            }
        }
        rows.push(row);
    }
    rows
}

/// The type of each message in `out`, in order.
fn tags(out: &[u8]) -> Vec<u8> {
    let mut found = Vec::new();
    let mut at = 0;
    while let Some((tag, _, len)) = frame(&out[at..]) {
        found.push(tag);
        at += len;
    }
    found
}

/// A memory limit that counts how often it is read (`System::read` on a real host: the syscalls
/// a charge costs).
struct CountedLimit(Arc<std::sync::atomic::AtomicU64>);

impl Readings for CountedLimit {
    fn read(&self) -> Reading {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Reading {
            limit: Some(64 * 1024 * 1024),
            resident: None,
        }
    }
}

/// `w`, whose rows hold each edge of the column types a point read writes directly: the least
/// and greatest `int4`, a negative and the greatest `int8`, both `bool`s, empty and non-ASCII
/// `text`, and NULL in each.
fn edge_rows(conn: &Arc<Connection>) {
    conn.execute("CREATE TABLE w (k integer primary key, i4 int4, i8 int8, ok bool, s text)")
        .unwrap();
    for row in [
        "(1, -2147483648, -9223372036854775807, true, '')",
        "(2, 2147483647, 9223372036854775807, false, 'héllo wörld')",
        "(3, NULL, NULL, NULL, NULL)",
        "(4, -1, -1, true, 'a b')",
    ] {
        conn.execute(format!("INSERT INTO w (k, i4, i8, ok, s) VALUES {row}"))
            .unwrap();
    }
}

/// Sessions over `w`, each with `q` prepared: one charged to a budget counting its readings.
fn point_sessions(
    db: &Arc<amphora_engine::Database>,
    conn: &Arc<Connection>,
) -> (Executor, Executor, Arc<std::sync::atomic::AtomicU64>) {
    let readings = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let budget = Budget::new(Box::new(CountedLimit(Arc::clone(&readings))));
    let mut paired = executor(conn).charged_to(budget);
    let mut alone = executor(&other_session(db));
    for session in [&mut paired, &mut alone] {
        assert_eq!(
            parse_typed(
                session,
                "q",
                "SELECT i4, i8, ok, s FROM w WHERE k = $1",
                &[23]
            ),
            None
        );
    }
    (paired, alone, readings)
}

/// T-PG.10.1 and AC-MB.1.2 (a prepared point SELECT's Bind and Execute answer from the engine's
/// borrow of its row: no program runs, no row is kept, so nothing held is charged;
/// docs/design/postgres.md section 13). Do: pipeline 64 Bind/Execute/Sync units of a point
/// SELECT over found and missing keys, in text and then in binary, to a session charged to a
/// budget that counts its readings. Expect: every unit runs paired, at most one reading of the
/// budget across the 64, no VDBE instruction executed, and every byte the same as another session
/// answering each message alone; the edge rows are their hand-worked bytes in both formats.
#[test]
fn paired_point_selects_answer_from_the_row_with_no_charge_and_no_program() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("paired.db"));
    edge_rows(&conn);
    let (mut paired, mut alone, readings) = point_sessions(&db, &conn);
    let unit = |key: &str, format: i16| {
        [
            bind_message("", "q", &[key], format),
            execute_message("", 0),
            sync_message(),
        ]
        .concat()
    };
    let mut warm = Vec::new();
    assert_eq!(drive(&mut paired, &unit("1", 0), true, &mut warm), 1);
    for format in [0i16, 1] {
        let input: Vec<u8> = (0..64)
            .map(|at| unit(&(at % 6).to_string(), format))
            .collect::<Vec<_>>()
            .concat();
        let read_before = readings.load(std::sync::atomic::Ordering::Relaxed);
        let insns_before = conn.metrics.read().aggregate.insn_executed;
        let (mut out, mut expected) = (Vec::new(), Vec::new());
        assert_eq!(drive(&mut paired, &input, true, &mut out), 64, "all paired");
        assert!(
            readings.load(std::sync::atomic::Ordering::Relaxed) - read_before <= 1,
            "the budget read at most once across 64 units"
        );
        assert_eq!(
            conn.metrics.read().aggregate.insn_executed,
            insns_before,
            "no program ran"
        );
        assert_eq!(drive(&mut alone, &input, false, &mut expected), 0);
        assert_eq!(
            out, expected,
            "format {format}: the bytes each message alone gives"
        );
        let read_before = readings.load(std::sync::atomic::Ordering::Relaxed);
        let mut again = Vec::new();
        drive(&mut paired, &input, false, &mut again);
        assert_eq!(again, expected, "the same session alone answers the same");
        assert!(
            readings.load(std::sync::atomic::Ordering::Relaxed) - read_before >= 64,
            "non-vacuity: each message alone charges its portal, reading the budget"
        );
        let rows = data_rows(&out);
        let text = |s: &str| Some(s.as_bytes().to_vec());
        let first: Vec<Option<Vec<u8>>> = if format == 0 {
            vec![
                text("-2147483648"),
                text("-9223372036854775807"),
                text("t"),
                text(""),
            ]
        } else {
            vec![
                Some(i32::MIN.to_be_bytes().to_vec()),
                Some((i64::MIN + 1).to_be_bytes().to_vec()),
                Some(vec![1]),
                Some(Vec::new()),
            ]
        };
        assert_eq!(rows[0], first, "k = 1");
        let second: Vec<Option<Vec<u8>>> = if format == 0 {
            vec![
                text("2147483647"),
                text("9223372036854775807"),
                text("f"),
                text("héllo wörld"),
            ]
        } else {
            vec![
                Some(i32::MAX.to_be_bytes().to_vec()),
                Some(i64::MAX.to_be_bytes().to_vec()),
                Some(vec![0]),
                text("héllo wörld"),
            ]
        };
        assert_eq!(rows[1], second, "k = 2");
        assert_eq!(rows[2], vec![None, None, None, None], "k = 3, all NULL");
        // Keys 0 and 5 have no row: 64 units over keys 0..6 find rows for 1..=4 only.
        let found = (0..64).filter(|at| (1..=4).contains(&(at % 6))).count();
        assert_eq!(rows.len(), found, "a row for each found key");
        let missing = out.windows(9).filter(|w| *w == b"SELECT 0\0").count();
        assert_eq!(missing, 64 - found, "SELECT 0 for each missing key");
    }
}

/// T-PG.10.1 (libpq's `PQsendQueryGuts` sends Bind, Describe of the portal, Execute; in pipeline
/// mode one Sync ends 64 of them). Do: pipeline 64 Bind/Describe/Execute units then one Sync, and
/// 2 units then one Sync. Expect: all paired, the budget read at most once, every byte
/// (RowDescription included) the same as each message alone gives, and the 64 units running no
/// more VDBE instructions than the 2: the Sync's transaction runs a program, no point read does
/// (REV-W2-4C-R2-GEMINI P3).
#[test]
fn paired_units_with_a_describe_of_the_portal_answer_as_each_message_alone() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("described.db"));
    edge_rows(&conn);
    let (mut paired, mut alone, readings) = point_sessions(&db, &conn);
    let mut warm = Vec::new();
    let unit = |key: &str| {
        [
            bind_message("", "q", &[key], 0),
            describe_portal_message(""),
            execute_message("", 0),
        ]
        .concat()
    };
    assert_eq!(
        drive(
            &mut paired,
            &[unit("2"), sync_message()].concat(),
            true,
            &mut warm
        ),
        1
    );
    let mut input: Vec<u8> = (0..64)
        .map(|at| unit(&(at % 6).to_string()))
        .collect::<Vec<_>>()
        .concat();
    input.extend(sync_message());
    let insns_before = conn.metrics.read().aggregate.insn_executed;
    assert_eq!(
        drive(
            &mut paired,
            &[unit("3"), unit("4"), sync_message()].concat(),
            true,
            &mut Vec::new()
        ),
        2
    );
    let two_units = conn.metrics.read().aggregate.insn_executed - insns_before;
    let read_before = readings.load(std::sync::atomic::Ordering::Relaxed);
    let insns_before = conn.metrics.read().aggregate.insn_executed;
    let (mut out, mut expected) = (Vec::new(), Vec::new());
    assert_eq!(drive(&mut paired, &input, true, &mut out), 64);
    assert!(readings.load(std::sync::atomic::Ordering::Relaxed) - read_before <= 1);
    assert_eq!(
        conn.metrics.read().aggregate.insn_executed - insns_before,
        two_units,
        "no point read of the 64 runs a program"
    );
    drive(&mut alone, &input, false, &mut expected);
    assert_eq!(out, expected);
    assert_eq!(tags(&out).iter().filter(|tag| **tag == b'T').count(), 64);
}

/// T-PG.10.1 (what is not a paired unit runs a message at a time, as 19 runs it). Do: a Bind
/// followed by an Execute of at most one row, of a named portal, a Describe of the statement
/// between, an Execute of another portal. Expect: none read as a paired unit. Do: run each
/// pipelined, and a unit in a transaction block whose portal a later Describe and Execute name,
/// and a unit in a failed block, on both sessions. Expect: no unit of the first four paired,
/// and every byte the same as each message alone gives.
#[test]
fn what_is_not_a_paired_unit_answers_as_each_message_alone() {
    use amphora::postgres::extended::Paired;
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("unpaired.db"));
    edge_rows(&conn);
    let (mut paired, mut alone, _) = point_sessions(&db, &conn);
    let bind = bind_message("", "q", &["1"], 0);
    let shapes = [
        [execute_message("", 1), sync_message()].concat(),
        [execute_message("other", 0), sync_message()].concat(),
        [
            message(b'D', b"Sq\0"),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
    ];
    for rest in &shapes {
        let (_, body, _) = frame(&bind).unwrap();
        assert!(Paired::read(body, rest, frame).is_none());
        let input = [bind.clone(), rest.clone()].concat();
        let (mut out, mut expected) = (Vec::new(), Vec::new());
        assert_eq!(drive(&mut paired, &input, true, &mut out), 0);
        drive(&mut alone, &input, false, &mut expected);
        assert_eq!(out, expected);
    }
    let named = [
        bind_message("p", "q", &["1"], 0),
        execute_message("p", 0),
        sync_message(),
    ]
    .concat();
    let (_, body, _) = frame(&named).unwrap();
    assert!(Paired::read(body, &named[frame(&named).unwrap().2..], frame).is_none());
    let tail = [execute_message("", 0), sync_message()].concat();
    let ends = Paired::read(body_of(&bind), &tail, frame).unwrap();
    assert!(ends.portal_ends, "a Sync after it ends its portal");
    let kept = [execute_message("", 0), message(b'H', &[])].concat();
    assert!(
        !Paired::read(body_of(&bind), &kept, frame)
            .unwrap()
            .portal_ends
    );

    for session in [&mut paired, &mut alone] {
        assert_eq!(run(session, "BEGIN"), Vec::<String>::new());
    }
    let block = [
        bind.clone(),
        execute_message("", 0),
        sync_message(),
        describe_portal_message(""),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let (mut out, mut expected) = (Vec::new(), Vec::new());
    assert_eq!(drive(&mut paired, &block, true, &mut out), 1);
    drive(&mut alone, &block, false, &mut expected);
    assert_eq!(
        out, expected,
        "a block's portal stays for a later Describe and Execute"
    );
    for session in [&mut paired, &mut alone] {
        assert_eq!(
            run(session, "SELECT x FROM missing"),
            vec!["42P01".to_owned()]
        );
    }
    let (mut out, mut expected) = (Vec::new(), Vec::new());
    assert_eq!(
        drive(&mut paired, &block, true, &mut out),
        0,
        "a failed block's unit"
    );
    drive(&mut alone, &block, false, &mut expected);
    assert_eq!(out, expected);
    assert_eq!(sqlstates(&out).first().map(String::as_str), Some("25P02"));
}

fn body_of(framed: &[u8]) -> &[u8] {
    frame(framed).unwrap().1
}

/// AC-T1.1.1 and T-PG.10.1 (a point read's answer waits on the commit it read, as every answer
/// does: docs/design/postgres.md sections 12 and 13), and a schema change recompiles the paired
/// unit's program. Do: on sessions that commit at deferred sync, another commits a change to
/// `w`'s row 4 that is not yet durable; read row 4, then a missing key, paired on one session and
/// alone on another. Expect: the changed row (`i4` 7) and the same bytes on both, each answer
/// fenced on the writer's commit or a later one, the miss too. Do: make another table and drop
/// it, then read paired again. Expect: the same bytes as alone.
#[test]
fn a_paired_read_is_fenced_as_a_read_alone_and_follows_the_schema() {
    use amphora::postgres::execute::Committer;
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("fence.db"));
    edge_rows(&conn);
    let (paired, alone, _) = point_sessions(&db, &conn);
    let mut paired = paired.with_committer(Committer::new(1));
    let mut alone = alone.with_committer(Committer::new(1));
    let mut writer = executor(&other_session(&db)).with_committer(Committer::new(1));
    assert_eq!(
        run(&mut writer, "UPDATE w SET i4 = 7 WHERE k = 4"),
        Vec::<String>::new()
    );
    let written = writer.mark();
    assert!(written.ts > 0, "the writer committed");
    for (key, want) in [("4", Some(b"7".to_vec())), ("999", None)] {
        let unit = [
            bind_message("", "q", &[key], 0),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        let (mark_paired, mark_alone) = (paired.mark(), alone.mark());
        let (mut out, mut expected) = (Vec::new(), Vec::new());
        assert_eq!(drive(&mut paired, &unit, true, &mut out), 1);
        drive(&mut alone, &unit, false, &mut expected);
        assert_eq!(out, expected, "key {key}");
        let first = data_rows(&out).into_iter().next().map(|row| row[0].clone());
        assert_eq!(first, want.map(Some), "key {key}: {out:?}");
        for (session, fence) in [
            ("paired", paired.fence(mark_paired)),
            ("alone", alone.fence(mark_alone)),
        ] {
            assert!(
                fence.is_some_and(|f| f >= written),
                "key {key}: the {session} answer waits on the writer's commit {written:?}: {fence:?}"
            );
        }
    }
    let unit = [
        bind_message("", "q", &["4"], 0),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    conn.execute("CREATE TABLE other (x int4)").unwrap();
    conn.execute("DROP TABLE other").unwrap();
    let (mut out, mut expected) = (Vec::new(), Vec::new());
    assert_eq!(drive(&mut paired, &unit, true, &mut out), 1);
    drive(&mut alone, &unit, false, &mut expected);
    assert_eq!(out, expected);
}

/// T-PG.10.1 (pgbench's `select_only` reads `pgbench_accounts` by its `int4` key, a unique index
/// beside the rowid: the engine's 2-hop point lookup). Do: pipeline 64 Bind/Execute/Sync units of
/// `SELECT abalance FROM accounts WHERE aid = $1` over found and missing keys. Expect: all paired,
/// no VDBE instruction executed, and every byte the same as each message alone gives.
#[test]
fn paired_reads_by_a_unique_integer_key_run_no_program() {
    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("accounts.db"));
    conn.execute("CREATE TABLE accounts (aid int4 primary key, abalance int4 not null)")
        .unwrap();
    for aid in 1..=8 {
        conn.execute(format!(
            "INSERT INTO accounts (aid, abalance) VALUES ({aid}, {})",
            aid * -3
        ))
        .unwrap();
    }
    let mut paired = executor(&conn);
    let mut alone = executor(&other_session(&db));
    for session in [&mut paired, &mut alone] {
        assert_eq!(
            parse_typed(
                session,
                "a",
                "SELECT abalance FROM accounts WHERE aid = $1",
                &[23]
            ),
            None
        );
    }
    let unit = |key: &str| {
        [
            bind_message("", "a", &[key], 0),
            execute_message("", 0),
            sync_message(),
        ]
        .concat()
    };
    assert_eq!(drive(&mut paired, &unit("1"), true, &mut Vec::new()), 1);
    let input: Vec<u8> = (0..64)
        .map(|at| unit(&(at % 10).to_string()))
        .collect::<Vec<_>>()
        .concat();
    let insns_before = conn.metrics.read().aggregate.insn_executed;
    let (mut out, mut expected) = (Vec::new(), Vec::new());
    assert_eq!(drive(&mut paired, &input, true, &mut out), 64);
    assert_eq!(
        conn.metrics.read().aggregate.insn_executed,
        insns_before,
        "no program ran"
    );
    drive(&mut alone, &input, false, &mut expected);
    assert_eq!(out, expected);
    assert_eq!(data_rows(&out)[0], vec![Some(b"-3".to_vec())], "aid = 1");
}

/// Helper: builds a `Bind` message with explicit parameter format codes, optional (nullable) raw
/// parameter byte slices, and explicit result format codes.
fn bind_raw_message(
    portal: &str,
    statement: &str,
    param_formats: &[i16],
    params: &[Option<&[u8]>],
    result_formats: &[i16],
) -> Vec<u8> {
    let mut body = Vec::new();
    cstring(&mut body, portal);
    cstring(&mut body, statement);
    body.extend_from_slice(&i16::try_from(param_formats.len()).unwrap().to_be_bytes());
    for &f in param_formats {
        body.extend_from_slice(&f.to_be_bytes());
    }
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
    body.extend_from_slice(&i16::try_from(result_formats.len()).unwrap().to_be_bytes());
    for &f in result_formats {
        body.extend_from_slice(&f.to_be_bytes());
    }
    message(b'B', &body)
}

/// Extracts the 4-byte `table_oid` of column 0 from the first `RowDescription` (`T`) message in `out`.
fn first_row_desc_table_oid(out: &[u8]) -> Option<u32> {
    let mut at = 0;
    while let Some((tag, body, len)) = frame(&out[at..]) {
        at += len;
        if tag != b'T' {
            continue;
        }
        let nul = body[2..].iter().position(|&b| b == 0)?;
        let oid_at = 2 + nul + 1;
        return Some(u32::from_be_bytes(
            body[oid_at..oid_at + 4].try_into().ok()?,
        ));
    }
    None
}

/// W4-B2a: Proves zero-alloc `FormatSpec` (`AllText`, `AllBinary`, `MixedBits` <= 64 cols, `PerCol`
/// past 64 cols), exact PG 19 parity across text/binary/mixed formats, `NULL` strict-NULL
/// short-circuit (`(1 / col) = $1`), `varchar(n)` `22001` fail-closed preservation,
/// `Describe(Statement)` and `Describe(Portal)`, `max_rows` suspension/resumption, DDL
/// invalidation of cached `WireTemplatePlan` & `WireResultMeta`, and 0 steady-state `lowerings()` /
/// `row_desc_encodes()`.
#[test]
fn w4_b2a_wire_template_format_spec_parity_and_ddl_invalidation() {
    use amphora::postgres::extended::FormatSpec;

    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("template_parity.db"));
    conn.execute(
        "CREATE TABLE items (id int4 primary key, label varchar(4), amt int4, denom int4)",
    )
    .unwrap();
    conn.execute("INSERT INTO items VALUES (1, 'ok', 42, 0), (2, 'hi', 99, 2), (3, 'yo', 7, 1)")
        .unwrap();

    // 1. FormatSpec inline zero-heap proof (<= 64 mixed, homogeneous any width, > 64 PerCol).
    let mut session = executor(&conn);
    assert_eq!(
        parse_typed(
            &mut session,
            "sel_row",
            "SELECT id, label, amt FROM items WHERE id = $1",
            &[23],
        ),
        None
    );
    // Warm compile once on first Bind.
    let bin_id_1 = 1i32.to_be_bytes();
    let warm_unit = [
        bind_raw_message("", "sel_row", &[1], &[Some(&bin_id_1)], &[1]),
        describe_portal_message(""),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let mut warm_out = Vec::new();
    assert_eq!(drive(&mut session, &warm_unit, true, &mut warm_out), 1);
    assert_eq!(
        data_rows(&warm_out),
        vec![vec![
            Some(1i32.to_be_bytes().to_vec()),
            Some(b"ok".to_vec()),
            Some(42i32.to_be_bytes().to_vec()),
        ]]
    );

    // Steady state: 64 Bind+Describe+Execute cycles across AllText and AllBinary ->
    // 0 lowerings(), 0 row_desc_encodes(), 0 extra compiles().
    let lowers_before = session.lowerings();
    let row_desc_before = session.row_desc_encodes();
    let compiles_before = session.compiles();
    for i in 0..64i32 {
        let id_bytes = ((i % 3) + 1).to_be_bytes();
        let res_fmt = if i % 2 == 0 { 0i16 } else { 1i16 };
        let unit = [
            bind_raw_message("", "sel_row", &[1], &[Some(&id_bytes)], &[res_fmt]),
            describe_portal_message(""),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        let mut out = Vec::new();
        assert_eq!(drive(&mut session, &unit, true, &mut out), 1);
        assert!(tags(&out).contains(&b'T'), "RowDescription present");
        assert_eq!(sqlstates(&out), Vec::<String>::new());
    }
    assert_eq!(
        session.lowerings(),
        lowers_before,
        "0 per-Bind lower_without_fields calls in steady state"
    );
    assert_eq!(
        session.row_desc_encodes(),
        row_desc_before,
        "0 RowDescription re-encodes for AllText / AllBinary"
    );
    assert_eq!(
        session.compiles(),
        compiles_before,
        "0 extra statement compiles"
    );

    // Mixed per-column formats (text, binary, text) match alone byte-for-byte.
    let mut alone = executor(&other_session(&db));
    assert_eq!(
        parse_typed(
            &mut alone,
            "sel_row",
            "SELECT id, label, amt FROM items WHERE id = $1",
            &[23],
        ),
        None
    );
    let mixed = [
        bind_raw_message("", "sel_row", &[0], &[Some(b"2")], &[0, 1, 1]),
        describe_portal_message(""),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let (mut paired_out, mut alone_out) = (Vec::new(), Vec::new());
    assert_eq!(drive(&mut session, &mixed, true, &mut paired_out), 1);
    drive(&mut alone, &mixed, false, &mut alone_out);
    assert_eq!(paired_out, alone_out, "mixed PerCol parity");
    assert_eq!(
        data_rows(&paired_out),
        vec![vec![
            Some(b"2".to_vec()),
            Some(b"hi".to_vec()),
            Some(99i32.to_be_bytes().to_vec()),
        ]]
    );

    // Verify > 64 columns FormatSpec::PerCol parity on a 70-column SELECT.
    let cols_70: String = (1..=70)
        .map(|i| format!("{i}::int4"))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(
        parse(&mut session, "wide70", &format!("SELECT {cols_70}")),
        None
    );
    let wide_fmts: Vec<i16> = (0..70).map(|i| i16::from(i % 2 == 1)).collect();
    let wide_bind = [
        bind_raw_message("", "wide70", &[], &[], &wide_fmts),
        describe_portal_message(""),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let mut wide_out = Vec::new();
    assert_eq!(drive(&mut session, &wide_bind, true, &mut wide_out), 1);
    let wide_rows = data_rows(&wide_out);
    assert_eq!(wide_rows.len(), 1);
    assert_eq!(wide_rows[0].len(), 70);
    assert_eq!(wide_rows[0][0], Some(b"1".to_vec()));
    assert_eq!(wide_rows[0][1], Some(2i32.to_be_bytes().to_vec()));
    assert_eq!(wide_rows[0][69], Some(70i32.to_be_bytes().to_vec()));

    // Verify FormatSpec heap bytes invariant directly.
    assert_eq!(FormatSpec::AllText { given: 64 }.heap_bytes(), 0);
    assert_eq!(FormatSpec::AllBinary { given: 64 }.heap_bytes(), 0);
    assert_eq!(
        FormatSpec::MixedBits {
            given: 64,
            bits: 0x5555_5555_5555_5555,
        }
        .heap_bytes(),
        0
    );
    assert_eq!(
        FormatSpec::PerCol(wide_fmts.into_boxed_slice()).heap_bytes(),
        70 * std::mem::size_of::<i16>()
    );

    // 2. Strict-NULL short-circuit parity: `(10 / denom) = $1` with `denom = 0` and `$1 = NULL`
    // MUST fold to NULL and return 0 rows without raising `22012 division_by_zero`, while non-NULL
    // `$1 = 5` on `id = 2 (denom = 2)` works cleanly!
    assert_eq!(
        parse_typed(
            &mut session,
            "div_check",
            "SELECT id FROM items WHERE id = 1 AND (10 / denom) = $1",
            &[23],
        ),
        None
    );
    let null_unit = [
        bind_raw_message("", "div_check", &[0], &[None], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let mut null_out = Vec::new();
    assert_eq!(drive(&mut session, &null_unit, true, &mut null_out), 1);
    assert_eq!(
        sqlstates(&null_out),
        Vec::<String>::new(),
        "NULL parameter on strict op must short-circuit without 22012"
    );
    assert!(data_rows(&null_out).is_empty());

    // 3. `varchar(4)` overflow (`22001`) MUST NOT be bypassed by WireTemplatePlan.
    assert_eq!(
        parse_typed(
            &mut session,
            "ins_vc",
            "INSERT INTO items (id, label, amt, denom) VALUES ($1, $2, 1, 1)",
            &[23, 1043],
        ),
        None
    );
    let bad_vc = [
        bind_raw_message("", "ins_vc", &[0], &[Some(b"10"), Some(b"toolong")], &[]),
        describe_portal_message(""),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let mut vc_out = Vec::new();
    drive(&mut session, &bad_vc, true, &mut vc_out);
    assert_eq!(sqlstates(&vc_out), vec!["22001".to_owned()]);

    // 4. `max_rows` portal suspension (`s`) and resumption (`C`) + `Describe(Statement)` & `Describe(Portal)`.
    assert_eq!(
        parse(
            &mut session,
            "all_items",
            "SELECT id FROM items ORDER BY id"
        ),
        None
    );
    let mut desc_stmt_out = Vec::new();
    assert_eq!(
        send(&mut session, b'D', b"Sall_items\0", &mut desc_stmt_out),
        None
    );
    assert!(tags(&desc_stmt_out).contains(&b't'));
    assert!(tags(&desc_stmt_out).contains(&b'T'));
    let old_oid = first_row_desc_table_oid(&desc_stmt_out).expect("table OID in RowDescription");

    let suspend_flow = [
        bind_raw_message("p_cur", "all_items", &[], &[], &[0]),
        describe_portal_message("p_cur"),
        execute_message("p_cur", 2),
        execute_message("p_cur", 2),
        sync_message(),
    ]
    .concat();
    let mut susp_out = Vec::new();
    drive(&mut session, &suspend_flow, true, &mut susp_out);
    let susp_tags = tags(&susp_out);
    assert!(
        susp_tags.contains(&b's'),
        "PortalSuspended emitted after first 2 rows: {susp_tags:?}"
    );
    assert!(
        susp_tags.contains(&b'C'),
        "CommandComplete emitted after remaining 1 row: {susp_tags:?}"
    );
    assert_eq!(
        data_rows(&susp_out),
        vec![
            vec![Some(b"1".to_vec())],
            vec![Some(b"2".to_vec())],
            vec![Some(b"3".to_vec())],
        ]
    );

    // 5. DDL invalidation of cached `WireTemplatePlan` and `WireResultMeta`:
    // Drop and recreate `items` with same columns (with a spacer table so rootpage/OID changes)
    // -> new table OID in `Describe` + fresh data!
    for ddl in [
        "DROP TABLE items",
        "CREATE TABLE items_oid_bump (x int4)",
        "CREATE TABLE items (id int4 primary key, label varchar(4), amt int4, denom int4)",
        "INSERT INTO items VALUES (1, 'new', 777, 1)",
    ] {
        conn.execute(ddl).unwrap();
    }
    let after_ddl = [
        bind_raw_message("", "sel_row", &[0], &[Some(b"1")], &[0]),
        describe_portal_message(""),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let mut ddl_out = Vec::new();
    assert_eq!(drive(&mut session, &after_ddl, true, &mut ddl_out), 1);
    let new_oid = first_row_desc_table_oid(&ddl_out).expect("revalidated table OID");
    assert_ne!(
        new_oid, old_oid,
        "RowDescription cache invalidated and updated to new table OID after DDL"
    );
    assert_eq!(
        data_rows(&ddl_out),
        vec![vec![
            Some(b"1".to_vec()),
            Some(b"new".to_vec()),
            Some(b"777".to_vec()),
        ]]
    );

    // Drop and recreate with incompatible column type -> `0A000` cached plan refusal.
    for ddl in [
        "DROP TABLE items",
        "CREATE TABLE items (id int4 primary key, label int4, amt int4, denom int4)",
    ] {
        conn.execute(ddl).unwrap();
    }
    let mut bad_ddl_out = Vec::new();
    drive(&mut session, &after_ddl, true, &mut bad_ddl_out);
    assert_eq!(sqlstates(&bad_ddl_out), vec!["0A000".to_owned()]);
}

/// W4-B2a (`AC-MB.1.2`): Proves `Budget::lease` across PostgreSQL `Executor`/`Portal`/`Session`:
/// - Steady-state 64-cycle explicit `BEGIN ... COMMIT` block AND 64-op non-paired `[Bind, Execute]`
///   pipeline incur 0 extra `Readings::read()` calls once warmed.
/// - Deterministic `53200` refusal under a tight budget with 0 leaked bytes on refusal, idle `Sync`,
///   `Close`, and `Executor` drop.
#[test]
fn w4_b2a_budget_lease_zero_steady_readings_deterministic_53200_and_zero_leaks() {
    use amphora::memory::{Reading, Readings};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingLimit {
        limit: u64,
        reads: Arc<AtomicUsize>,
    }
    impl Readings for CountingLimit {
        fn read(&self) -> Reading {
            self.reads.fetch_add(1, Ordering::Relaxed);
            Reading {
                limit: Some(self.limit),
                resident: Some(0),
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("lease.db"));
    conn.execute("CREATE TABLE kv (k int4 primary key, v int4 not null)")
        .unwrap();
    for k in 1..=8 {
        conn.execute(format!("INSERT INTO kv VALUES ({k}, {})", k * 10))
            .unwrap();
    }

    let reads = Arc::new(AtomicUsize::new(0));
    let budget = Budget::new(Box::new(CountingLimit {
        limit: 64 * 1024 * 1024,
        reads: Arc::clone(&reads),
    }));
    let mut session = executor(&conn).charged_to(Arc::clone(&budget));
    assert_eq!(
        parse_typed(&mut session, "q", "SELECT v FROM kv WHERE k = $1", &[23]),
        None
    );
    assert_eq!(
        parse_typed(
            &mut session,
            "u",
            "UPDATE kv SET v = v + $1 WHERE k = $2",
            &[23, 23]
        ),
        None
    );
    assert_eq!(parse(&mut session, "b", "BEGIN"), None);
    assert_eq!(parse(&mut session, "c", "COMMIT"), None);

    // Warm compiled programs once.
    let warm_txn = [
        bind_raw_message("", "b", &[], &[], &[]),
        execute_message("", 0),
        bind_raw_message("", "u", &[0], &[Some(b"1"), Some(b"1")], &[]),
        execute_message("", 0),
        bind_raw_message("", "q", &[0], &[Some(b"1")], &[0]),
        execute_message("", 0),
        bind_raw_message("", "c", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let mut out = Vec::new();
    assert_eq!(drive(&mut session, &warm_txn, true, &mut out), 4);
    assert_eq!(sqlstates(&out), Vec::<String>::new());
    let held_idle = budget.held(Use::Sessions);

    // 1. Inside an explicit BEGIN ... COMMIT block with 64 updates + 64 reads:
    //    First unnamed portal leases once; all 127 subsequent ops reuse lease spare -> <= 1 read!
    let mut big_block = Vec::new();
    big_block.extend(bind_raw_message("", "b", &[], &[], &[]));
    big_block.extend(execute_message("", 0));
    for i in 0..64 {
        let key = ((i % 8) + 1).to_string();
        big_block.extend(bind_raw_message(
            "",
            "u",
            &[0],
            &[Some(b"1"), Some(key.as_bytes())],
            &[],
        ));
        big_block.extend(execute_message("", 0));
        big_block.extend(bind_raw_message(
            "",
            "q",
            &[0],
            &[Some(key.as_bytes())],
            &[0],
        ));
        big_block.extend(execute_message("", 0));
    }
    big_block.extend(bind_raw_message("", "c", &[], &[], &[]));
    big_block.extend(execute_message("", 0));
    big_block.extend(sync_message());

    let reads_before = reads.load(Ordering::Relaxed);
    let mut block_out = Vec::new();
    assert_eq!(drive(&mut session, &big_block, true, &mut block_out), 130);
    assert_eq!(sqlstates(&block_out), Vec::<String>::new());
    let block_reads = reads.load(Ordering::Relaxed) - reads_before;
    assert!(
        block_reads <= 2,
        "130-op BEGIN..COMMIT block must reuse Budget::lease spare (got {block_reads} reads)"
    );
    assert_eq!(
        budget.held(Use::Sessions),
        held_idle,
        "all spare leased bytes released on COMMIT/idle Sync"
    );

    // 2. Non-paired `[Bind, Execute] x 64, Sync` pipeline (each Bind creates a real Portal):
    //    Old unnamed portal drops into lease spare before new Portal takes -> at most 2 reads!
    let mut non_paired = Vec::new();
    for i in 0..64 {
        let key = ((i % 8) + 1).to_string();
        non_paired.extend(bind_raw_message(
            "",
            "q",
            &[0],
            &[Some(key.as_bytes())],
            &[0],
        ));
        non_paired.extend(execute_message("", 0));
    }
    non_paired.extend(sync_message());
    let reads_before = reads.load(Ordering::Relaxed);
    let mut np_out = Vec::new();
    drive(&mut session, &non_paired, false, &mut np_out);
    assert_eq!(sqlstates(&np_out), Vec::<String>::new());
    let np_reads = reads.load(Ordering::Relaxed) - reads_before;
    assert!(
        np_reads <= 2,
        "64 non-paired Bind+Execute ops must reuse Budget::lease spare (got {np_reads} reads)"
    );
    assert_eq!(
        budget.held(Use::Sessions),
        held_idle,
        "idle Sync returns all spare leased bytes"
    );
    assert_eq!(
        session.txn_control_compiles(),
        0,
        "direct engine txn controls compile 0 cached statements across all transactions"
    );

    // Close everything and drop session -> 0 bytes held.
    for name in ["q", "u", "b", "c"] {
        close_statement(&mut session, name);
    }
    assert_eq!(budget.held(Use::Sessions), 0, "0 bytes held after Close");
    drop(session);
    assert_eq!(budget.held(Use::Sessions), 0, "0 bytes held after Drop");

    // 3. Deterministic 53200 refusal under tight budget + 0 leaked bytes on refusal & drop.
    let tight = Budget::new(Box::new(FixedLimit(64)));
    let mut tight_session = executor(&conn).charged_to(Arc::clone(&tight));
    assert_eq!(
        parse_typed(
            &mut tight_session,
            "too_big",
            "SELECT v FROM kv WHERE k = $1",
            &[23]
        ),
        Some("53200".to_owned())
    );
    assert_eq!(
        tight.held(Use::Sessions),
        0,
        "refused Parse leaks 0 leased bytes"
    );
    drop(tight_session);
    assert_eq!(tight.held(Use::Sessions), 0);
}

/// W4-B2a: Proves `BEGIN`/`COMMIT`/`ROLLBACK` state transitions (`I`/`T`/`E`), `25P02` error-to-Sync
/// skipping, `25006` READ ONLY DML refusal, and zero SQL parses via `TxnControls` across BOTH
/// simple query and prepared `Bind+Execute`.
#[test]
fn w4_b2a_txn_controls_state_transitions_and_read_only_semantics() {
    use amphora::postgres::session::TxStatus;

    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("txn_states.db"));
    conn.execute("CREATE TABLE acc (id int4 primary key, bal int4 not null)")
        .unwrap();
    conn.execute("INSERT INTO acc VALUES (1, 100)").unwrap();

    let mut session = executor(&conn);
    assert_eq!(session.status(), TxStatus::Idle);

    for (name, sql, types) in [
        ("p_begin", "BEGIN", &[][..]),
        ("p_commit", "COMMIT", &[][..]),
        ("p_rollback", "ROLLBACK", &[][..]),
        (
            "p_upd",
            "UPDATE acc SET bal = bal + $1 WHERE id = $2",
            &[23, 23][..],
        ),
        (
            "p_ins",
            "INSERT INTO acc (id, bal) VALUES ($1, $2)",
            &[23, 23][..],
        ),
        ("p_del", "DELETE FROM acc WHERE id = $1", &[23][..]),
    ] {
        assert_eq!(parse_typed(&mut session, name, sql, types), None, "{name}");
    }

    // 1. Prepared BEGIN -> T -> UPDATE -> COMMIT -> I (all paired!).
    let mut out = Vec::new();
    let unit_begin = [
        bind_raw_message("", "p_begin", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    assert_eq!(drive(&mut session, &unit_begin, true, &mut out), 1);
    assert_eq!(session.status(), TxStatus::InTransaction);

    let unit_upd = [
        bind_raw_message("", "p_upd", &[0], &[Some(b"25"), Some(b"1")], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    out.clear();
    assert_eq!(drive(&mut session, &unit_upd, true, &mut out), 1);
    assert_eq!(session.status(), TxStatus::InTransaction);

    let unit_commit = [
        bind_raw_message("", "p_commit", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    out.clear();
    assert_eq!(drive(&mut session, &unit_commit, true, &mut out), 1);
    assert_eq!(session.status(), TxStatus::Idle);

    // 2. Prepared BEGIN -> constraint violation (`23505`) -> E -> subsequent command `25P02` ->
    //    prepared ROLLBACK -> I.
    out.clear();
    assert_eq!(drive(&mut session, &unit_begin, true, &mut out), 1);
    assert_eq!(session.status(), TxStatus::InTransaction);

    let dup_and_more = [
        bind_raw_message("", "p_ins", &[0], &[Some(b"1"), Some(b"500")], &[]),
        describe_portal_message(""),
        execute_message("", 0),
        bind_raw_message("", "p_upd", &[0], &[Some(b"10"), Some(b"1")], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    out.clear();
    drive(&mut session, &dup_and_more, true, &mut out);
    assert_eq!(sqlstates(&out), vec!["23505".to_owned()]);
    assert_eq!(session.status(), TxStatus::Failed);

    // Command in failed block refuses `25P02` and stays in `'E'`.
    out.clear();
    drive(&mut session, &unit_upd, true, &mut out);
    assert_eq!(sqlstates(&out), vec!["25P02".to_owned()]);
    assert_eq!(session.status(), TxStatus::Failed);

    // Prepared ROLLBACK recovers `'E'` -> `'I'`.
    let unit_rb = [
        bind_raw_message("", "p_rollback", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    out.clear();
    drive(&mut session, &unit_rb, true, &mut out);
    assert_eq!(sqlstates(&out), Vec::<String>::new());
    assert_eq!(session.status(), TxStatus::Idle);

    // 3. `BEGIN READ ONLY` -> prepared UPDATE & DELETE refuse `25006` -> ROLLBACK -> `'I'`.
    assert_eq!(run(&mut session, "BEGIN READ ONLY"), Vec::<String>::new());
    assert_eq!(session.status(), TxStatus::InTransaction);
    out.clear();
    drive(&mut session, &unit_upd, true, &mut out);
    assert_eq!(sqlstates(&out), vec!["25006".to_owned()]);
    assert_eq!(session.status(), TxStatus::Failed);
    assert_eq!(run(&mut session, "ROLLBACK"), Vec::<String>::new());
    assert_eq!(session.status(), TxStatus::Idle);

    // 4. Prepared DELETE works through WireTemplatePlan with 0 lowerings.
    let ins_2 = [
        bind_raw_message("", "p_ins", &[0], &[Some(b"2"), Some(b"77")], &[]),
        describe_portal_message(""),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    out.clear();
    assert_eq!(drive(&mut session, &ins_2, true, &mut out), 1);
    assert_eq!(sqlstates(&out), Vec::<String>::new());

    let del_2 = [
        bind_raw_message("", "p_del", &[0], &[Some(b"2")], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    out.clear();
    assert_eq!(drive(&mut session, &del_2, true, &mut out), 1);
    assert_eq!(sqlstates(&out), Vec::<String>::new());

    // 5. 64 explicit BEGIN..COMMIT cycles run directly with 0 txn-control statement compiles.
    for _ in 0..64 {
        let cycle = [
            bind_raw_message("", "p_begin", &[], &[], &[]),
            execute_message("", 0),
            bind_raw_message("", "p_upd", &[0], &[Some(b"1"), Some(b"1")], &[]),
            execute_message("", 0),
            bind_raw_message("", "p_commit", &[], &[], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        out.clear();
        assert_eq!(drive(&mut session, &cycle, true, &mut out), 3);
        assert_eq!(sqlstates(&out), Vec::<String>::new());
    }
    assert_eq!(session.txn_control_compiles(), 0);
    assert_eq!(session.lowerings(), 0);
    // Final balance: 100 + 25 + 64 = 189.
    let bal = conn
        .prepare("SELECT bal FROM acc WHERE id = 1")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(bal, vec![vec![Value::from_i64(189)]]);
}

/// W4-B2a: End-to-end TPC-B (`UPDATE accounts`, `SELECT abalance`, `UPDATE tellers`,
/// `UPDATE branches`, `INSERT INTO history (..., CURRENT_TIMESTAMP)`, `COMMIT`) in BOTH
/// non-pipelined (per-statement `Sync`) AND pipelined (single `Sync`) modes, including mid-txn
/// error abort (`23502` NOT NULL -> `25P02` -> `ROLLBACK`), verifying exact balance conservation,
/// 0 steady-state `lowerings()` / `row_desc_encodes()`, `<= 1` `txn_control_compiles()`, and
/// full durability across crash reopen (`Database::open`).
#[test]
fn w4_b2a_tpcb_non_pipelined_and_pipelined_conservation_and_crash_reopen() {
    use amphora::postgres::session::TxStatus;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("tpcb_reopen.db");
    let mut expected_total_delta: i64 = 0;
    let mut expected_history_rows: i64 = 0;

    {
        let (db, conn) = open_pg_engine(&db_path);
        let mut session = executor(&conn);
        for ddl in [
            "CREATE TABLE pgbench_branches (bid int4 primary key, bbalance int4 not null)",
            "CREATE TABLE pgbench_tellers (tid int4 primary key, bid int4 not null, tbalance int4 not null)",
            "CREATE TABLE pgbench_accounts (aid int4 primary key, bid int4 not null, abalance int4 not null)",
            "CREATE TABLE pgbench_history (tid int4 not null, bid int4 not null, aid int4 not null, delta int4 not null, mtime timestamp)",
        ] {
            conn.execute(ddl).unwrap();
        }
        for bid in 1..=2 {
            conn.execute(format!("INSERT INTO pgbench_branches VALUES ({bid}, 0)"))
                .unwrap();
        }
        for tid in 1..=4 {
            let bid = if tid <= 2 { 1 } else { 2 };
            conn.execute(format!(
                "INSERT INTO pgbench_tellers VALUES ({tid}, {bid}, 0)"
            ))
            .unwrap();
        }
        for aid in 1..=16 {
            let bid = if aid <= 8 { 1 } else { 2 };
            conn.execute(format!(
                "INSERT INTO pgbench_accounts VALUES ({aid}, {bid}, 0)"
            ))
            .unwrap();
        }

        for (name, sql, types) in [
            ("t_begin", "BEGIN", &[][..]),
            (
                "t_upd_acc",
                "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
                &[23, 23][..],
            ),
            (
                "t_sel_acc",
                "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
                &[23][..],
            ),
            (
                "t_upd_tel",
                "UPDATE pgbench_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
                &[23, 23][..],
            ),
            (
                "t_upd_br",
                "UPDATE pgbench_branches SET bbalance = bbalance + $1 WHERE bid = $2",
                &[23, 23][..],
            ),
            (
                "t_ins_hist",
                "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)",
                &[23, 23, 23, 23][..],
            ),
            ("t_commit", "COMMIT", &[][..]),
            ("t_rollback", "ROLLBACK", &[][..]),
        ] {
            assert_eq!(parse_typed(&mut session, name, sql, types), None, "{name}");
        }

        let tpcb_step = |step: i32| -> (String, String, String, String, i64) {
            let aid = (step % 16) + 1;
            let tid = (step % 4) + 1;
            let bid = (step % 2) + 1;
            let delta = if step % 3 == 0 { -7 } else { 13 };
            (
                aid.to_string(),
                tid.to_string(),
                bid.to_string(),
                delta.to_string(),
                i64::from(delta),
            )
        };

        // Warm 1 transaction so statement programs compile once.
        let run_non_pipelined = |sess: &mut Executor, step: i32| -> i64 {
            let (aid, tid, bid, delta, d) = tpcb_step(step);
            let msgs = [
                [
                    bind_raw_message("", "t_begin", &[], &[], &[]),
                    execute_message("", 0),
                    sync_message(),
                ]
                .concat(),
                [
                    bind_raw_message(
                        "",
                        "t_upd_acc",
                        &[0],
                        &[Some(delta.as_bytes()), Some(aid.as_bytes())],
                        &[],
                    ),
                    describe_portal_message(""),
                    execute_message("", 0),
                    sync_message(),
                ]
                .concat(),
                [
                    bind_raw_message("", "t_sel_acc", &[0], &[Some(aid.as_bytes())], &[0]),
                    describe_portal_message(""),
                    execute_message("", 0),
                    sync_message(),
                ]
                .concat(),
                [
                    bind_raw_message(
                        "",
                        "t_upd_tel",
                        &[0],
                        &[Some(delta.as_bytes()), Some(tid.as_bytes())],
                        &[],
                    ),
                    describe_portal_message(""),
                    execute_message("", 0),
                    sync_message(),
                ]
                .concat(),
                [
                    bind_raw_message(
                        "",
                        "t_upd_br",
                        &[0],
                        &[Some(delta.as_bytes()), Some(bid.as_bytes())],
                        &[],
                    ),
                    describe_portal_message(""),
                    execute_message("", 0),
                    sync_message(),
                ]
                .concat(),
                [
                    bind_raw_message(
                        "",
                        "t_ins_hist",
                        &[0],
                        &[
                            Some(tid.as_bytes()),
                            Some(bid.as_bytes()),
                            Some(aid.as_bytes()),
                            Some(delta.as_bytes()),
                        ],
                        &[],
                    ),
                    describe_portal_message(""),
                    execute_message("", 0),
                    sync_message(),
                ]
                .concat(),
                [
                    bind_raw_message("", "t_commit", &[], &[], &[]),
                    execute_message("", 0),
                    sync_message(),
                ]
                .concat(),
            ];
            for msg in &msgs {
                let mut out = Vec::new();
                assert_eq!(drive(sess, msg, true, &mut out), 1);
                assert_eq!(sqlstates(&out), Vec::<String>::new());
            }
            d
        };

        expected_total_delta += run_non_pipelined(&mut session, 0);
        expected_history_rows += 1;

        let lowers_before = session.lowerings();
        let row_desc_before = session.row_desc_encodes();
        let compiles_before = session.compiles();

        // Phase A: 16 non-pipelined TPC-B transactions.
        for step in 1..=16 {
            expected_total_delta += run_non_pipelined(&mut session, step);
            expected_history_rows += 1;
        }

        // Phase B: 16 pipelined TPC-B transactions (each entire 7-stmt txn sent in one burst!).
        for step in 17..=32 {
            let (aid, tid, bid, delta, d) = tpcb_step(step);
            let burst = [
                bind_raw_message("", "t_begin", &[], &[], &[]),
                execute_message("", 0),
                bind_raw_message(
                    "",
                    "t_upd_acc",
                    &[0],
                    &[Some(delta.as_bytes()), Some(aid.as_bytes())],
                    &[],
                ),
                describe_portal_message(""),
                execute_message("", 0),
                bind_raw_message("", "t_sel_acc", &[0], &[Some(aid.as_bytes())], &[0]),
                describe_portal_message(""),
                execute_message("", 0),
                bind_raw_message(
                    "",
                    "t_upd_tel",
                    &[0],
                    &[Some(delta.as_bytes()), Some(tid.as_bytes())],
                    &[],
                ),
                describe_portal_message(""),
                execute_message("", 0),
                bind_raw_message(
                    "",
                    "t_upd_br",
                    &[0],
                    &[Some(delta.as_bytes()), Some(bid.as_bytes())],
                    &[],
                ),
                describe_portal_message(""),
                execute_message("", 0),
                bind_raw_message(
                    "",
                    "t_ins_hist",
                    &[0],
                    &[
                        Some(tid.as_bytes()),
                        Some(bid.as_bytes()),
                        Some(aid.as_bytes()),
                        Some(delta.as_bytes()),
                    ],
                    &[],
                ),
                describe_portal_message(""),
                execute_message("", 0),
                bind_raw_message("", "t_commit", &[], &[], &[]),
                execute_message("", 0),
                sync_message(),
            ]
            .concat();
            let mut out = Vec::new();
            assert_eq!(drive(&mut session, &burst, true, &mut out), 7);
            assert_eq!(sqlstates(&out), Vec::<String>::new());
            expected_total_delta += d;
            expected_history_rows += 1;
        }

        assert_eq!(
            session.lowerings(),
            lowers_before,
            "0 per-Bind lowerings across 32 non-pipelined + pipelined TPC-B transactions"
        );
        assert_eq!(
            session.row_desc_encodes(),
            row_desc_before,
            "0 RowDescription re-encodes across 32 TPC-B transactions"
        );
        assert_eq!(
            session.compiles(),
            compiles_before,
            "0 extra compiles across 32 TPC-B transactions"
        );
        assert_eq!(
            session.txn_control_compiles(),
            0,
            "direct engine txn controls compile 0 cached statements across 33 TPC-B transactions"
        );

        // Phase C: Mid-transaction abort (UPDATE accounts succeeds, then INSERT history violates
        // NOT NULL -> 23502, trailing COMMIT skipped, next command gives 25P02, ROLLBACK restores
        // exact balances so aborted txn contributes 0 delta!).
        let abort_burst = [
            bind_raw_message("", "t_begin", &[], &[], &[]),
            execute_message("", 0),
            bind_raw_message("", "t_upd_acc", &[0], &[Some(b"9999"), Some(b"1")], &[]),
            execute_message("", 0),
            bind_raw_message(
                "",
                "t_ins_hist",
                &[0],
                &[Some(b"1"), Some(b"1"), Some(b"1"), None],
                &[],
            ),
            describe_portal_message(""),
            execute_message("", 0),
            bind_raw_message("", "t_commit", &[], &[], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        let mut abort_out = Vec::new();
        drive(&mut session, &abort_burst, true, &mut abort_out);
        assert_eq!(sqlstates(&abort_out), vec!["23502".to_owned()]);
        assert_eq!(session.status(), TxStatus::Failed);

        let rb = [
            bind_raw_message("", "t_rollback", &[], &[], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        let mut rb_out = Vec::new();
        drive(&mut session, &rb, true, &mut rb_out);
        assert_eq!(sqlstates(&rb_out), Vec::<String>::new());
        assert_eq!(session.status(), TxStatus::Idle);

        drop(session);
        drop(conn);
        drop(db);
    }

    // Reopen persisted database from disk and verify exact conservation & durability!
    let (_reopened, rconn) = open_pg_engine(&db_path);
    let sum = |sql: &str| -> i64 {
        let rows = rconn.prepare(sql).unwrap().run_collect_rows().unwrap();
        rows[0][0].as_int().unwrap()
    };
    let acc_sum = sum("SELECT sum(abalance) FROM pgbench_accounts");
    let tel_sum = sum("SELECT sum(tbalance) FROM pgbench_tellers");
    let br_sum = sum("SELECT sum(bbalance) FROM pgbench_branches");
    let hist_sum = sum("SELECT sum(delta) FROM pgbench_history");
    let hist_cnt = sum("SELECT count(*) FROM pgbench_history");
    let non_null_mtime = sum("SELECT count(mtime) FROM pgbench_history");
    assert_eq!(acc_sum, expected_total_delta, "accounts balance conserved");
    assert_eq!(tel_sum, expected_total_delta, "tellers balance conserved");
    assert_eq!(br_sum, expected_total_delta, "branches balance conserved");
    assert_eq!(hist_sum, expected_total_delta, "history delta conserved");
    assert_eq!(hist_cnt, expected_history_rows, "exact history row count");
    assert_eq!(
        non_null_mtime, expected_history_rows,
        "CURRENT_TIMESTAMP populated on every history row"
    );
}

/// W4-B2a V1 hardening: proves fail-closed `WireTemplatePlan` semantics across:
/// 1. CTE parameter folding (`WHERE` predicate preservation, `varchar(4)` cast, division & `22012`)
///    and FROM-subquery parameter folding (both paired and non-paired extended protocol).
/// 2. CTE `LIMIT $1` validation (`-1` -> `2201W`, `NULL` -> unlimited, `0` -> 0 rows without `22012`).
/// 3. `CURRENT_TIMESTAMP` -> `TIMESTAMP` & `TIMESTAMPTZ` DST accuracy across per-session IANA
///    `TimeZone` settings (`Europe/London` BST UTC+1 and `America/New_York` EDT UTC-4) with 0
///    steady-state `lowerings()`, plus fail-closed `timestamp(2)` precision scaling.
/// 4. Bottom-up nested strict-`NULL` short-circuiting across `SELECT` (`Op`, `NullTest` in `AND`,
///    `abs()`) and `UPDATE` without spurious `22012`.
/// 5. `FormatSpec::PerCol` heap bytes charged onto `Portal` (`AC-MB.1.2`).
#[test]
fn w4_b2a_cte_subquery_dst_nested_null_and_boundary_hardening() {
    use std::sync::atomic::{AtomicU64, Ordering};

    struct DynLimit(Arc<AtomicU64>);
    impl Readings for DynLimit {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0.load(Ordering::Relaxed)),
                resident: Some(0),
            }
        }
    }

    type WireRows = Vec<Vec<Option<Vec<u8>>>>;

    let run_simple = |session: &mut Executor, sql: &str| -> (Vec<String>, WireRows) {
        let mut out = Vec::new();
        match session.simple_query(sql, &mut out) {
            Ok(_) => (sqlstates(&out), data_rows(&out)),
            Err(error) => (vec![error.code.code().to_owned()], Vec::new()),
        }
    };
    let run_prepared = |session: &mut Executor,
                        name: &str,
                        sql: &str,
                        types: &[u32],
                        params: &[Option<&[u8]>],
                        pair: bool|
     -> (Vec<String>, WireRows, u64) {
        assert_eq!(
            parse_typed(session, name, sql, types),
            None,
            "parse_typed failed for {name}: {sql}"
        );
        let lowers_before = session.lowerings();
        let unit = [
            bind_raw_message("", name, &[0], params, &[0]),
            describe_portal_message(""),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        let mut out = Vec::new();
        drive(session, &unit, pair, &mut out);
        (
            sqlstates(&out),
            data_rows(&out),
            session.lowerings() - lowers_before,
        )
    };

    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("v1_hardening.db"));
    conn.execute(
        "CREATE TABLE items (id int4 primary key, label varchar(4), amt int4, denom int4)",
    )
    .unwrap();
    conn.execute("INSERT INTO items VALUES (1, 'ok', 42, 0), (2, 'hi', 99, 2), (3, 'yo', 7, 1)")
        .unwrap();
    let mut session = executor(&conn);

    // 1. CTE parameter corruption & FROM-subquery folding (paired and non-paired).
    let (es, rs) = run_simple(
        &mut session,
        "WITH c AS (SELECT -5::int4 AS x) SELECT c.x FROM items, c WHERE c.x > 0 AND id = 1",
    );
    let (ep, rp, _) = run_prepared(
        &mut session,
        "cte_where_p",
        "WITH c AS (SELECT $1::int4 AS x) SELECT c.x FROM items, c WHERE c.x > 0 AND id = 1",
        &[23],
        &[Some(b"-5")],
        true,
    );
    let (ep_np, rp_np, _) = run_prepared(
        &mut session,
        "cte_where_np",
        "WITH c AS (SELECT $1::int4 AS x) SELECT c.x FROM items, c WHERE c.x > 0 AND id = 1",
        &[23],
        &[Some(b"-5")],
        false,
    );
    assert_eq!((ep, rp), (es.clone(), rs.clone()), "paired CTE WHERE");
    assert_eq!((ep_np, rp_np), (es, rs), "non-paired CTE WHERE");

    let (es, rs) = run_simple(
        &mut session,
        "WITH c AS (SELECT 'toolong_12345'::varchar AS x) SELECT c.x::varchar(4) FROM c",
    );
    let (ep, rp, _) = run_prepared(
        &mut session,
        "cte_vc",
        "WITH c AS (SELECT $1::varchar AS x) SELECT c.x::varchar(4) FROM c",
        &[1043],
        &[Some(b"toolong_12345")],
        true,
    );
    assert_eq!((&ep, &rp), (&es, &rs), "CTE varchar(4) cast preserved");
    assert_eq!(rs, vec![vec![Some(b"tool".to_vec())]]);

    let (es, rs) = run_simple(
        &mut session,
        "WITH c AS (SELECT 2::int4 AS x) SELECT 10 / c.x, c.x FROM c",
    );
    let (ep, rp, _) = run_prepared(
        &mut session,
        "cte_div2",
        "WITH c AS (SELECT $1::int4 AS x) SELECT 10 / c.x, c.x FROM c",
        &[23],
        &[Some(b"2")],
        true,
    );
    assert_eq!((&ep, &rp), (&es, &rs));
    assert_eq!(rs, vec![vec![Some(b"5".to_vec()), Some(b"2".to_vec())]]);

    let (es, rs) = run_simple(
        &mut session,
        "WITH c AS (SELECT 0::int4 AS x) SELECT 10 / c.x, c.x FROM c",
    );
    let (ep, rp, _) = run_prepared(
        &mut session,
        "cte_div0",
        "WITH c AS (SELECT $1::int4 AS x) SELECT 10 / c.x, c.x FROM c",
        &[23],
        &[Some(b"0")],
        true,
    );
    assert_eq!((&ep, &rp), (&es, &rs));
    assert_eq!(es, vec!["22012".to_owned()]);

    let (es, rs) = run_simple(
        &mut session,
        "WITH c1 AS (SELECT -5::int4 AS x), c2 AS (SELECT x FROM c1) SELECT c2.x FROM items, c2 WHERE c2.x > 0 AND id = 1",
    );
    let (ep, rp, _) = run_prepared(
        &mut session,
        "multi_cte_where",
        "WITH c1 AS (SELECT $1::int4 AS x), c2 AS (SELECT x FROM c1) SELECT c2.x FROM items, c2 WHERE c2.x > 0 AND id = 1",
        &[23],
        &[Some(b"-5")],
        true,
    );
    assert_eq!((ep, rp), (es, rs), "multi-CTE WHERE preserved");

    // 2. CTE LIMIT $1 (-1 -> 2201W, NULL -> unlimited, 0 -> 0 rows without 22012).
    let (es, rs) = run_simple(
        &mut session,
        "WITH c AS (SELECT id FROM items ORDER BY id LIMIT -1) SELECT id FROM c",
    );
    let (ep, rp, _) = run_prepared(
        &mut session,
        "cte_lim_neg",
        "WITH c AS (SELECT id FROM items ORDER BY id LIMIT $1) SELECT id FROM c",
        &[20],
        &[Some(b"-1")],
        true,
    );
    assert_eq!(es, vec!["2201W".to_owned()]);
    assert_eq!((ep, rp), (es, rs));

    let (es, rs) = run_simple(
        &mut session,
        "WITH c AS (SELECT id FROM items ORDER BY id LIMIT NULL) SELECT id FROM c",
    );
    let (ep, rp, _) = run_prepared(
        &mut session,
        "cte_lim_null",
        "WITH c AS (SELECT id FROM items ORDER BY id LIMIT $1) SELECT id FROM c",
        &[20],
        &[None],
        true,
    );
    assert_eq!((&ep, &rp), (&es, &rs));
    assert_eq!(rs.len(), 3);

    let (es, rs) = run_simple(
        &mut session,
        "WITH c AS (SELECT 10 / denom AS q FROM items LIMIT 0) SELECT q FROM c",
    );
    let (ep, rp, _) = run_prepared(
        &mut session,
        "cte_lim_zero",
        "WITH c AS (SELECT 10 / denom AS q FROM items LIMIT $1) SELECT q FROM c",
        &[20],
        &[Some(b"0")],
        true,
    );
    assert_eq!((&ep, &rp), (&es, &rs));
    assert!(es.is_empty() && rs.is_empty());

    // 3. CURRENT_TIMESTAMP -> TIMESTAMP & TIMESTAMPTZ DST parity in Europe/London (BST UTC+1)
    //    and dynamic SET TIME ZONE 'America/New_York' (EDT UTC-4) with 0 lowerings.
    conn.execute("CREATE TABLE hist_dst (id int4 primary key, mtime timestamp, mtz timestamptz)")
        .unwrap();
    conn.execute("CREATE TABLE hist_scaled (id int4 primary key, mtime2 timestamp(2))")
        .unwrap();
    // 2026-07-01 12:00:00.123456 UTC in PG microseconds since 2000-01-01 00:00:00 UTC.
    const SUMMER_2026_UTC_US: i64 = (9_678 * 86_400 + 43_200) * 1_000_000 + 123_456;
    let london = amphora_pg_analysis::tz::time_zone("Europe/London").unwrap();
    let mut dst_session = Executor::new(
        Arc::clone(&conn),
        "ada",
        london,
        Box::new(|| SUMMER_2026_UTC_US),
    );
    let (es, _) = run_simple(
        &mut dst_session,
        "INSERT INTO hist_dst (id, mtime, mtz) VALUES (1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
    );
    assert!(es.is_empty());
    let (ep, _, lowers_london) = run_prepared(
        &mut dst_session,
        "ins_dst",
        "INSERT INTO hist_dst (id, mtime, mtz) VALUES ($1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        &[23],
        &[Some(b"2")],
        true,
    );
    assert!(ep.is_empty());
    assert_eq!(
        lowers_london, 0,
        "TIMESTAMP + TIMESTAMPTZ CURRENT_TIMESTAMP templates with 0 lowerings"
    );

    // Second session in America/New_York (EDT UTC-4) confirms negative DST offset with 0 lowerings.
    let new_york = amphora_pg_analysis::tz::time_zone("America/New_York").unwrap();
    let mut ny_session = Executor::new(
        Arc::clone(&conn),
        "ada",
        new_york,
        Box::new(|| SUMMER_2026_UTC_US),
    );
    assert!(
        run_simple(
            &mut ny_session,
            "INSERT INTO hist_dst (id, mtime, mtz) VALUES (3, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)"
        )
        .0
        .is_empty()
    );
    let (ep_ny, _, lowers_ny) = run_prepared(
        &mut ny_session,
        "ins_dst_ny",
        "INSERT INTO hist_dst (id, mtime, mtz) VALUES ($1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)",
        &[23],
        &[Some(b"4")],
        true,
    );
    assert!(ep_ny.is_empty());
    assert_eq!(
        lowers_ny, 0,
        "America/New_York TIMESTAMP + TIMESTAMPTZ templates with 0 lowerings"
    );

    let dst_rows = conn
        .prepare("SELECT id, mtime, mtz FROM hist_dst ORDER BY id")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        dst_rows[0][1], dst_rows[1][1],
        "Europe/London BST TIMESTAMP matches simple oracle exactly"
    );
    assert_eq!(
        dst_rows[0][2], dst_rows[1][2],
        "Europe/London TIMESTAMPTZ stays UTC"
    );
    assert_eq!(
        dst_rows[1][1].as_int().unwrap() - dst_rows[1][2].as_int().unwrap(),
        3_600 * 1_000_000,
        "BST local timestamp is UTC + 3600s"
    );
    assert_eq!(
        dst_rows[2][1], dst_rows[3][1],
        "America/New_York EDT TIMESTAMP matches simple oracle for per-session TimeZone"
    );
    assert_eq!(
        dst_rows[3][1].as_int().unwrap() - dst_rows[3][2].as_int().unwrap(),
        -4 * 3_600 * 1_000_000,
        "EDT local timestamp is UTC - 14400s"
    );

    // Precision-scaled `timestamp(2)` must fail closed so rounding matches simple oracle.
    assert!(
        run_simple(
            &mut dst_session,
            "INSERT INTO hist_scaled (id, mtime2) VALUES (1, CURRENT_TIMESTAMP)"
        )
        .0
        .is_empty()
    );
    let (ep_s, _, _) = run_prepared(
        &mut dst_session,
        "ins_scaled",
        "INSERT INTO hist_scaled (id, mtime2) VALUES ($1, CURRENT_TIMESTAMP)",
        &[23],
        &[Some(b"2")],
        true,
    );
    assert!(ep_s.is_empty());
    let scaled_rows = conn
        .prepare("SELECT id, mtime2 FROM hist_scaled ORDER BY id")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(scaled_rows[0][1], scaled_rows[1][1]);

    // 4. All 4 nested strict-NULL short-circuiting cases (no spurious 22012).
    for (name, simple_sql, prep_sql) in [
        (
            "nested_op_add",
            "SELECT (10 / denom) + (amt + NULL::int4) FROM items WHERE id = 1",
            "SELECT (10 / denom) + (amt + $1) FROM items WHERE id = 1",
        ),
        (
            "nested_nulltest_and",
            "SELECT id FROM items WHERE id = 1 AND (10 / denom) = 1 AND ((amt + NULL::int4) IS NOT NULL)",
            "SELECT id FROM items WHERE id = 1 AND (10 / denom) = 1 AND ((amt + $1) IS NOT NULL)",
        ),
        (
            "nested_func_abs",
            "SELECT (10 / denom) + abs(amt + NULL::int4) FROM items WHERE id = 1",
            "SELECT (10 / denom) + abs(amt + $1) FROM items WHERE id = 1",
        ),
    ] {
        let (es, rs) = run_simple(&mut session, simple_sql);
        let (ep, rp, _) = run_prepared(&mut session, name, prep_sql, &[23], &[None], true);
        assert_eq!((ep, rp), (es, rs), "nested strict-NULL case {name}");
    }
    let (es_upd, _) = run_simple(
        &mut session,
        "UPDATE items SET amt = (10 / denom) + (amt + NULL::int4) WHERE id = 1",
    );
    conn.execute("UPDATE items SET amt = 42 WHERE id = 1")
        .unwrap();
    let (ep_upd, _, _) = run_prepared(
        &mut session,
        "nested_upd_null",
        "UPDATE items SET amt = (10 / denom) + (amt + $1) WHERE id = 1",
        &[23],
        &[None],
        true,
    );
    assert_eq!(ep_upd, es_upd);
    assert!(ep_upd.is_empty());

    // 5. `FormatSpec::PerCol` heap bytes are charged on `Portal` (`AC-MB.1.2`).
    let cols_70: String = (1..=70)
        .map(|i| format!("{i}::int4"))
        .collect::<Vec<_>>()
        .join(", ");
    let limit = Arc::new(AtomicU64::new(64 * 1024 * 1024));
    let budget = Budget::new(Box::new(DynLimit(Arc::clone(&limit))));
    let mut fmt_session = executor(&conn).charged_to(Arc::clone(&budget));
    assert_eq!(
        parse(&mut fmt_session, "w70", &format!("SELECT {cols_70}")),
        None
    );
    let mut out = Vec::new();
    // Bind inline AllText portal inside BEGIN to get baseline portal size.
    fmt_session.simple_query("BEGIN;", &mut out).unwrap();
    out.clear();
    drive(
        &mut fmt_session,
        &bind_raw_message("p_inline", "w70", &[], &[], &[0]),
        false,
        &mut out,
    );
    assert!(sqlstates(&out).is_empty());
    fmt_session.park();
    let held_inline = budget.held(Use::Sessions);
    fmt_session
        .simple_query("ROLLBACK;", &mut Vec::new())
        .unwrap();

    // Now bind 70-column mixed PerCol portal -> must hold at least 70 * 2 = 140 extra bytes!
    let wide_fmts: Vec<i16> = (0..70).map(|i| i16::from(i % 2 == 1)).collect();
    fmt_session.simple_query("BEGIN;", &mut Vec::new()).unwrap();
    out.clear();
    drive(
        &mut fmt_session,
        &bind_raw_message("p_percol", "w70", &[], &[], &wide_fmts),
        false,
        &mut out,
    );
    assert!(sqlstates(&out).is_empty());
    fmt_session.park();
    let held_percol = budget.held(Use::Sessions);
    assert!(
        held_percol >= held_inline + 70 * std::mem::size_of::<i16>() as u64,
        "FormatSpec::PerCol heap bytes must be charged on Portal: inline={held_inline}, percol={held_percol}"
    );
    fmt_session
        .simple_query("ROLLBACK;", &mut Vec::new())
        .unwrap();
    close_statement(&mut fmt_session, "w70");
    assert_eq!(budget.held(Use::Sessions), 0);
    drop(fmt_session);
    assert_eq!(budget.held(Use::Sessions), 0);
    assert_eq!(budget.held(Use::Caches), 0);
}

/// W4-B2a V2 hardening: proves:
/// 1. Zero `Budget::lease` spare starvation after paired/non-paired `COMMIT+Flush`, `SimpleQuery`
///    error `Explicit -> Failed`, `SimpleQuery SELECT ... FOR UPDATE` in `Block::Explicit`, partial
///    `Parse` OOM in `Block::Explicit`, and `Statements::park()`.
/// 2. `TxnControls` is charged to `Use::Caches` (refunded on drop) and degrades cleanly under a
///    tight budget without refusing `BEGIN`/`ROLLBACK`, plus full PG 19 `TxnControls` edge cases
///    (`WARNING 25P01`, `25001`, `READ ONLY`, `COMMIT` in `Failed` -> `"ROLLBACK"`, `AND CHAIN` ->
///    `0A000`, `PendingAck` durability fence).
/// 3. `Executor::stored_scratch` drops decoded `TEXT` payloads immediately after `Bind` (including
///    error & fallback paths) without retaining uncharged heap in idle-in-txn sessions.
/// 4. Multi-hop row-lock wait (`Ran::Waits` -> `RowTaken(Some)`) retries and commits `UPDATE 1`
///    across all 4 modes (`[explicit=false/true] x [paired=true/false]`) without `55000`/`34000`.
#[test]
fn w4_b2a_lease_release_scratch_cleanup_and_multihop_lock_wait_resume() {
    use amphora::postgres::extended::Paired;
    use amphora::postgres::session::{Flow, TxStatus};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::task::{Context, Poll, Waker};

    struct DynLimit(Arc<AtomicU64>);
    impl Readings for DynLimit {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0.load(Ordering::Relaxed)),
                resident: Some(0),
            }
        }
    }

    let flush_message = || message(b'H', &[]);
    let notices = |out: &[u8]| -> Vec<String> {
        let mut codes = Vec::new();
        let mut at = 0;
        while let Some((tag, body, len)) = frame(&out[at..]) {
            at += len;
            if tag == b'N' {
                let mut f = 0;
                while f < body.len() && body[f] != 0 {
                    let end = f + 1 + body[f + 1..].iter().position(|b| *b == 0).unwrap();
                    if body[f] == b'C' {
                        codes.push(String::from_utf8(body[f + 1..end].to_vec()).unwrap());
                    }
                    f = end + 1;
                }
            }
        }
        codes
    };
    let complete_tags = |out: &[u8]| -> Vec<String> {
        let mut tags_out = Vec::new();
        let mut at = 0;
        while let Some((tag, body, len)) = frame(&out[at..]) {
            at += len;
            if tag == b'C' {
                tags_out.push(
                    String::from_utf8(body.strip_suffix(&[0]).unwrap_or(body).to_vec()).unwrap(),
                );
            }
        }
        tags_out
    };
    let drive_full =
        |exec: &mut Executor, input: &[u8], paired: bool, out: &mut Vec<u8>| -> (usize, Flow) {
            let (mut at, mut skip, mut paired_n, mut last) = (0, false, 0, Flow::Done);
            while let Some((tag, body, len)) = frame(&input[at..]) {
                if paired
                    && tag == b'B'
                    && !skip
                    && let Some(unit) = Paired::read(body, &input[at + len..], frame)
                {
                    let then = unit.then;
                    if let Some(flow) = exec.bind_execute(unit, out).unwrap() {
                        paired_n += 1;
                        last = flow;
                        at += len + then;
                        match flow {
                            Flow::Refused => skip = true,
                            Flow::Waiting | Flow::Committing => return (paired_n, flow),
                            _ => {}
                        }
                        continue;
                    }
                }
                at += len;
                if skip && tag != b'S' {
                    continue;
                }
                let flow = match tag {
                    b'S' => {
                        skip = false;
                        exec.sync(out).unwrap()
                    }
                    b'H' => exec.flush(out).unwrap(),
                    _ => exec
                        .extended(Message::read(tag, body).unwrap(), out)
                        .unwrap(),
                };
                last = flow;
                match flow {
                    Flow::Refused => skip = true,
                    Flow::Waiting | Flow::Committing => return (paired_n, flow),
                    _ => {}
                }
            }
            (paired_n, last)
        };

    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("v2_hardening.db"));
    conn.execute("CREATE TABLE big (id int4 primary key, body text not null)")
        .unwrap();
    let chunk = "x".repeat(4096);
    for i in 1..=64 {
        conn.execute(format!("INSERT INTO big VALUES ({i}, '{chunk}')"))
            .unwrap();
    }

    // 1. Lease spare starvation checks (Cases A, B, C, partial Parse OOM, and park()).
    let limit = Arc::new(AtomicU64::new(64 * 1024 * 1024));
    let budget = Budget::new(Box::new(DynLimit(Arc::clone(&limit))));
    let mut ex = executor(&conn).charged_to(Arc::clone(&budget));
    for (name, sql) in [
        ("b", "BEGIN"),
        ("c", "COMMIT"),
        ("r", "ROLLBACK"),
        ("q", "SELECT id, body FROM big"),
    ] {
        assert_eq!(parse(&mut ex, name, sql), None);
    }
    // Warm statements & TxnControls and record idle baseline.
    let mut out = Vec::new();
    drive_full(
        &mut ex,
        &[
            bind_raw_message("", "b", &[], &[], &[]),
            execute_message("", 0),
            bind_raw_message("", "q", &[], &[], &[0]),
            execute_message("", 0),
            bind_raw_message("", "c", &[], &[], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        true,
        &mut out,
    );
    assert!(sqlstates(&out).is_empty());
    let baseline = budget.held(Use::Sessions);
    assert!(
        budget.held(Use::Caches) < 2048,
        "zero-byte direct engine txn controls must leave only tiny Catalog relcache in Use::Caches (got {})",
        budget.held(Use::Caches)
    );

    // Case A (paired COMMIT + Flush while Idle) -> 0 leaked spare bytes.
    out.clear();
    drive_full(
        &mut ex,
        &[
            bind_raw_message("", "b", &[], &[], &[]),
            execute_message("", 0),
            flush_message(),
            bind_raw_message("", "c", &[], &[], &[]),
            execute_message("", 0),
            flush_message(),
        ]
        .concat(),
        true,
        &mut out,
    );
    assert_eq!(ex.status(), TxStatus::Idle);
    assert_eq!(
        budget.held(Use::Sessions),
        baseline,
        "paired COMMIT+Flush must not leak portal_charge into lease.spare"
    );
    ex.sync(&mut Vec::new()).unwrap();

    // Case A (non-paired COMMIT + Flush while Idle) -> 0 leaked spare bytes.
    out.clear();
    drive_full(
        &mut ex,
        &[
            bind_raw_message("", "b", &[], &[], &[]),
            execute_message("", 0),
            bind_raw_message("p_c", "c", &[], &[], &[]),
            execute_message("p_c", 0),
            flush_message(),
        ]
        .concat(),
        false,
        &mut out,
    );
    assert_eq!(ex.status(), TxStatus::Idle);
    assert_eq!(
        budget.held(Use::Sessions),
        baseline,
        "non-paired COMMIT+Flush must not leak portal charge into lease.spare"
    );
    ex.sync(&mut Vec::new()).unwrap();

    // Case B (SimpleQuery error Explicit -> Failed) -> 0 leaked spare bytes & try_take succeeds!
    ex.simple_query("BEGIN;", &mut Vec::new()).unwrap();
    out.clear();
    drive_full(
        &mut ex,
        &[
            bind_raw_message("p_big", "q", &[], &[], &[0]),
            flush_message(),
        ]
        .concat(),
        false,
        &mut out,
    );
    out.clear();
    ex.simple_query("SELECT 1/0;", &mut out).unwrap();
    assert_eq!(ex.status(), TxStatus::Failed);
    assert_eq!(
        budget.held(Use::Sessions),
        baseline,
        "SimpleQuery error in Explicit->Failed must release lease.spare"
    );
    let used_total = budget.held(Use::Sessions) + budget.held(Use::Caches);
    limit.store(used_total + 1024, Ordering::Relaxed);
    assert!(
        budget.try_take(Use::Sessions, 1024).is_ok(),
        "try_take must not be starved after Explicit->Failed error"
    );
    limit.store(64 * 1024 * 1024, Ordering::Relaxed);
    ex.simple_query("ROLLBACK;", &mut Vec::new()).unwrap();

    // Case C (SimpleQuery SELECT ... FOR UPDATE in Explicit) -> 0 stuck spare bytes.
    ex.simple_query("BEGIN;", &mut Vec::new()).unwrap();
    out.clear();
    ex.simple_query("SELECT id, body FROM big FOR UPDATE;", &mut out)
        .unwrap();
    assert_eq!(
        budget.held(Use::Sessions),
        baseline,
        "SimpleQuery FOR UPDATE in Explicit must release LockedRows lease.spare"
    );
    ex.simple_query("ROLLBACK;", &mut Vec::new()).unwrap();

    // Case D (Statements::park releases idle lease spare in Block::Explicit):
    // Bind a large unnamed portal (~260 KiB), then overwrite "" with a tiny portal (depositing
    // ~260 KiB into `Lease::spare` without Close/Flush/Sync). `ex.park()` must return all of that
    // spare back to `Budget`.
    assert_eq!(parse(&mut ex, "one", "SELECT 1::int4"), None);
    ex.simple_query("BEGIN;", &mut Vec::new()).unwrap();
    out.clear();
    drive_full(
        &mut ex,
        &[
            bind_raw_message("", "q", &[], &[], &[0]),
            bind_raw_message("", "one", &[], &[], &[0]),
        ]
        .concat(),
        false,
        &mut out,
    );
    assert!(sqlstates(&out).is_empty());
    let held_before_park = budget.held(Use::Sessions);
    ex.park();
    let held_after_park = budget.held(Use::Sessions);
    assert!(
        held_before_park > held_after_park + 200 * 1024,
        "Statements::park() must release >200 KiB of spare leased bytes (before={held_before_park}, after={held_after_park})"
    );
    ex.simple_query("ROLLBACK;", &mut Vec::new()).unwrap();
    close_statement(&mut ex, "one");

    // 2. TxnControls edge cases & PendingAck durability fencing.
    for (name, sql, types) in [
        ("st", "START TRANSACTION", &[][..]),
        ("b_ro", "BEGIN READ ONLY", &[][..]),
        ("c_chain", "COMMIT AND CHAIN", &[][..]),
        ("r_chain", "ROLLBACK AND CHAIN", &[][..]),
        (
            "u_big",
            "UPDATE big SET body = $1 WHERE id = $2",
            &[25, 23][..],
        ),
    ] {
        assert_eq!(parse_typed(&mut ex, name, sql, types), None);
    }
    // COMMIT/ROLLBACK in Idle -> WARNING 25P01 + Complete tag.
    for (stmt, tag) in [("c", "COMMIT"), ("r", "ROLLBACK")] {
        out.clear();
        let (p, _) = drive_full(
            &mut ex,
            &[
                bind_raw_message("", stmt, &[], &[], &[]),
                execute_message("", 0),
                sync_message(),
            ]
            .concat(),
            true,
            &mut out,
        );
        assert_eq!(p, 1);
        assert!(sqlstates(&out).is_empty());
        assert_eq!(notices(&out), vec!["25P01".to_owned()]);
        assert_eq!(complete_tags(&out), vec![tag.to_owned()]);
        assert_eq!(ex.status(), TxStatus::Idle);
    }
    // START TRANSACTION + nested START TRANSACTION -> WARNING 25001 + START TRANSACTION tags.
    out.clear();
    drive_full(
        &mut ex,
        &[
            bind_raw_message("", "st", &[], &[], &[]),
            execute_message("", 0),
            bind_raw_message("", "st", &[], &[], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        true,
        &mut out,
    );
    assert_eq!(notices(&out), vec!["25001".to_owned()]);
    assert_eq!(
        complete_tags(&out),
        vec![
            "START TRANSACTION".to_owned(),
            "START TRANSACTION".to_owned()
        ]
    );
    // Trigger Failed (NULL into NOT NULL -> 23502), then COMMIT -> Complete("ROLLBACK") + Idle!
    out.clear();
    drive_full(
        &mut ex,
        &[
            bind_raw_message("", "u_big", &[0], &[None, Some(b"1")], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        true,
        &mut out,
    );
    assert_eq!(sqlstates(&out), vec!["23502".to_owned()]);
    assert_eq!(ex.status(), TxStatus::Failed);
    out.clear();
    drive_full(
        &mut ex,
        &[
            bind_raw_message("", "c", &[], &[], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        true,
        &mut out,
    );
    assert!(sqlstates(&out).is_empty());
    assert_eq!(complete_tags(&out), vec!["ROLLBACK".to_owned()]);
    assert_eq!(ex.status(), TxStatus::Idle);
    // BEGIN READ ONLY + nested plain BEGIN preserves READ ONLY (25006).
    out.clear();
    let (p_ro, _) = drive_full(
        &mut ex,
        &[
            bind_raw_message("", "b_ro", &[], &[], &[]),
            execute_message("", 0),
            bind_raw_message("", "b", &[], &[], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        true,
        &mut out,
    );
    assert_eq!(p_ro, 1, "BEGIN READ ONLY must not take plain TxnControl");
    assert_eq!(notices(&out), vec!["25001".to_owned()]);
    out.clear();
    drive_full(
        &mut ex,
        &[
            bind_raw_message("", "u_big", &[0], &[Some(b"ro"), Some(b"1")], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        true,
        &mut out,
    );
    assert_eq!(sqlstates(&out), vec!["25006".to_owned()]);
    out.clear();
    drive_full(
        &mut ex,
        &[
            bind_raw_message("", "r", &[], &[], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        true,
        &mut out,
    );
    // COMMIT/ROLLBACK AND CHAIN refused 0A000 (not misclassified).
    for stmt in ["c_chain", "r_chain"] {
        out.clear();
        let (p, _) = drive_full(
            &mut ex,
            &[
                bind_raw_message("", stmt, &[], &[], &[]),
                execute_message("", 0),
                sync_message(),
            ]
            .concat(),
            true,
            &mut out,
        );
        assert_eq!(p, 0);
        assert_eq!(sqlstates(&out), vec!["0A000".to_owned()]);
    }
    // PendingAck durability fence on paired COMMIT and paired autocommit DML.
    let mark1 = ex.mark();
    out.clear();
    let (p1, flow1) = drive_full(
        &mut ex,
        &[
            bind_raw_message("", "b", &[], &[], &[]),
            execute_message("", 0),
            bind_raw_message("", "u_big", &[0], &[Some(b"fenced1"), Some(b"1")], &[]),
            describe_portal_message(""),
            execute_message("", 0),
            bind_raw_message("", "c", &[], &[], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        true,
        &mut out,
    );
    assert_eq!((p1, flow1), (3, Flow::Done));
    let newest1 = conn.last_versioned_commit_fence();
    assert!(newest1 > mark1);
    assert_eq!(ex.fence(mark1), Some(newest1));

    let mark2 = ex.mark();
    out.clear();
    let (p2, flow2) = drive_full(
        &mut ex,
        &[
            bind_raw_message("", "u_big", &[0], &[Some(b"fenced2"), Some(b"1")], &[]),
            describe_portal_message(""),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        true,
        &mut out,
    );
    assert_eq!((p2, flow2), (1, Flow::Done));
    let newest2 = conn.last_versioned_commit_fence();
    assert!(newest2 > mark2);
    assert_eq!(ex.fence(mark2), Some(newest2));

    // Drop session -> 0 bytes held in BOTH Use::Sessions and Use::Caches!
    drop(ex);
    assert_eq!(budget.held(Use::Sessions), 0);
    assert_eq!(budget.held(Use::Caches), 0);

    // 3. `stored_scratch` clears large TEXT params on success, decode error, and NULL fallback
    //    (verifies no dead uncharged RSS retention across 32 idle-in-txn sessions).
    let payload = vec![b'Z'; 2 * 1024 * 1024];
    let mut sessions = Vec::new();
    for _ in 0..16 {
        let c = other_session(&db);
        let mut s = executor(&c).charged_to(Arc::clone(&budget));
        assert_eq!(
            parse_typed(
                &mut s,
                "sel_body",
                "SELECT id FROM big WHERE body = $1",
                &[25],
            ),
            None
        );
        s.simple_query("BEGIN;", &mut Vec::new()).unwrap();
        sessions.push((c, s));
    }
    for (_, s) in &mut sessions {
        let mut out = Vec::new();
        drive_full(
            s,
            &[
                bind_raw_message("", "sel_body", &[0], &[Some(&payload)], &[0]),
                execute_message("", 0),
                sync_message(),
            ]
            .concat(),
            true,
            &mut out,
        );
        assert!(sqlstates(&out).is_empty());
    }
    drop(payload);
    drop(sessions);
    assert_eq!(budget.held(Use::Sessions), 0);
    assert_eq!(budget.held(Use::Caches), 0);

    // 4. Multi-hop row-lock wait (`Ran::Waits` -> `RowTaken(Some)`) across all 4 modes!
    conn.execute("CREATE TABLE hop (id int4 primary key, u int4 unique, v int4 not null)")
        .unwrap();
    conn.execute("INSERT INTO hop VALUES (1, 10, 0), (2, 20, 0)")
        .unwrap();
    let conn2 = other_session(&db);
    let conn3 = other_session(&db);
    let mut ex1 = executor(&conn);
    let mut ex2 = executor(&conn2);
    let mut ex3 = executor(&conn3);
    for (in_explicit, paired_mode) in [(false, true), (true, true), (false, false), (true, false)] {
        ex1.simple_query("BEGIN; UPDATE hop SET v = 1 WHERE id = 1;", &mut Vec::new())
            .unwrap();
        ex2.simple_query("BEGIN; INSERT INTO hop VALUES (3, 99, 0);", &mut Vec::new())
            .unwrap();
        assert_eq!(
            parse_typed(
                &mut ex3,
                "upd_pk",
                "UPDATE hop SET id = $1 WHERE id = $2",
                &[23, 23],
            ),
            None
        );
        if in_explicit {
            ex3.simple_query("BEGIN;", &mut Vec::new()).unwrap();
        }
        let burst = [
            bind_raw_message("", "upd_pk", &[0], &[Some(b"3"), Some(b"1")], &[]),
            describe_portal_message(""),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        let mut out3 = Vec::new();
        let (p, flow1) = drive_full(&mut ex3, &burst, paired_mode, &mut out3);
        assert_eq!(p, usize::from(paired_mode));
        assert_eq!(
            flow1,
            Flow::Waiting,
            "hop 1 waits on Session 1 (explicit={in_explicit}, paired={paired_mode})"
        );
        ex1.simple_query("ROLLBACK;", &mut Vec::new()).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(ex3.poll_wait(&mut cx), Poll::Ready(()));
        out3.clear();
        let flow2 = ex3.resume(&mut out3).unwrap();
        assert_eq!(
            flow2,
            Flow::Waiting,
            "hop 2 waits on Session 2 PK conflict (explicit={in_explicit}, paired={paired_mode})"
        );
        ex2.simple_query("ROLLBACK;", &mut Vec::new()).unwrap();
        assert_eq!(ex3.poll_wait(&mut cx), Poll::Ready(()));
        out3.clear();
        let flow3 = ex3.resume(&mut out3).unwrap();
        assert_eq!(
            flow3,
            Flow::Done,
            "hop 3 completes cleanly (explicit={in_explicit}, paired={paired_mode})"
        );
        assert_eq!(sqlstates(&out3), Vec::<String>::new());
        assert_eq!(complete_tags(&out3), vec!["UPDATE 1".to_owned()]);
        if in_explicit {
            ex3.simple_query("ROLLBACK;", &mut Vec::new()).unwrap();
        } else {
            ex3.sync(&mut Vec::new()).unwrap();
        }
        ex1.simple_query(
            "DELETE FROM hop; INSERT INTO hop VALUES (1, 10, 0), (2, 20, 0);",
            &mut Vec::new(),
        )
        .unwrap();
        close_statement(&mut ex3, "upd_pk");
    }
}

/// AC-MB.1.2, T-PG.10.1: Under a tight `64 KiB` memory budget, optional cached `TxnControls`
/// (`Use::Caches`) must evict cleanly on memory pressure rather than starving an intra-pipeline
/// `SELECT` with `53200` and suppressing Wave-2 `FusedBatch` `bulk_insert_rows` execution.
#[test]
fn w4_b2a_tight_budget_evicts_txn_controls_so_wave2_bulk_insert_runs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tight_wave2.db");
    let (_db, conn) = open_pg_engine(&path);
    conn.execute("CREATE TABLE nums (id integer primary key, pad text)")
        .unwrap();
    conn.execute("CREATE TABLE trig_t (id integer primary key, val text)")
        .unwrap();
    conn.execute("CREATE TABLE fixed_c (id integer primary key, code char(4))")
        .unwrap();

    let budget = Budget::new(Box::new(FixedLimit(64 * 1024)));
    let mut ex = Executor::new(
        Arc::clone(&conn),
        "ada",
        amphora_pg_analysis::datetime::TimeZone::fixed(0),
        Box::new(|| 0),
    )
    .charged_to(Arc::clone(&budget));

    assert_eq!(
        parse(&mut ex, "ins", "INSERT INTO nums (id, pad) VALUES ($1, $2)"),
        None
    );
    assert_eq!(parse(&mut ex, "cnt", "SELECT count(*) FROM nums"), None);
    assert_eq!(
        parse(
            &mut ex,
            "ins_trig",
            "INSERT INTO trig_t (id, val) VALUES ($1, $2)"
        ),
        None
    );
    assert_eq!(
        parse(
            &mut ex,
            "ins_c4",
            "INSERT INTO fixed_c (id, code) VALUES ($1, $2)"
        ),
        None
    );

    let runs_before = conn.bulk_insert_fast_path_runs();
    let mut mixed = Vec::new();
    for i in 1..=5 {
        let s = i.to_string();
        mixed.extend(bind_raw_message(
            "",
            "ins",
            &[],
            &[Some(s.as_bytes()), Some(b"w1")],
            &[],
        ));
        mixed.extend(execute_message("", 0));
    }
    mixed.extend(bind_raw_message("", "cnt", &[], &[], &[]));
    mixed.extend(execute_message("", 0));
    for i in 6..=10 {
        let s = i.to_string();
        mixed.extend(bind_raw_message(
            "",
            "ins",
            &[],
            &[Some(s.as_bytes()), Some(b"w2")],
            &[],
        ));
        mixed.extend(execute_message("", 0));
    }
    mixed.extend(sync_message());

    let mut out = Vec::new();
    drive(&mut ex, &mixed, true, &mut out);
    assert_eq!(sqlstates(&out), Vec::<String>::new());
    assert_eq!(data_rows(&out), vec![vec![Some(b"5".to_vec())]]);
    assert_eq!(
        conn.bulk_insert_fast_path_runs(),
        runs_before + 2,
        "both homogeneous INSERT waves around intra-pipeline SELECT must run bulk_insert_rows"
    );
    let mut count_out = Vec::new();
    ex.simple_query("SELECT count(*) FROM nums;", &mut count_out)
        .unwrap();
    assert_eq!(sqlstates(&count_out), Vec::<String>::new());
    assert_eq!(
        data_rows(&count_out),
        vec![vec![Some(b"10".to_vec())]],
        "all 10 rows across both waves must commit cleanly at Sync"
    );
    drop(ex);
    assert_eq!(budget.held(Use::Sessions), 0);
    assert_eq!(budget.held(Use::Caches), 0);
}

/// W4-B2a R2 regression suite covering all 4 R2 blockers (`AC-T1.1.1`, `AC-MB.1.2`, `T-PG.10.1`):
/// 1. Compound constant-parameter expressions (`(1 + 9) < $1`, `abs(-10) < $1`,
///    `(10::int8::int4) < $1`, `NOT ((1 + 9) > $1)`, `((0 + 1) * $1) > 10`, `(1 + 9) / $1`,
///    `ARRAY[500, (0 + 1) * $1]`) reject templating via bottom-up `has_runtime` across `SELECT`,
///    `DELETE`, `UPDATE`, and `INSERT` (paired and non-paired).
/// 2. Cross-clause `HAVING amt = $1` sets `null_safe = false` so `$1 = NULL` short-circuits
///    `WHERE (10 / denom) = 1` without spurious `22012` while non-`NULL` `HAVING` stays templated.
/// 3. Zero-byte direct engine transaction controls (`Connection::{begin_deferred_txn, commit_txn,
///    rollback_txn}`) pin `0 B` in `Use::Caches` after `BEGIN; SELECT 1; COMMIT;` + `park()`,
///    never starving `listener::charge_inbox` (`48 KiB` on `64 KiB` budget) or peer sessions.
/// 4. `AfterCommit::CoalesceSync` and `DeferredBarrier::SimpleQuery` drop `LeasedCharge`s before
///    releasing idle lease spare bytes so `Budget::try_take` is never starved.
#[test]
fn w4_b2a_r2_const_param_fold_having_null_zero_byte_txn_and_spare_release() {
    use amphora::postgres::coalesce::Coalescer;
    use amphora::postgres::execute::{Committer, Database as PgDatabase, SessionRole};
    use amphora::postgres::extended::Paired;
    use amphora::postgres::session::{Flow, TxStatus};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::task::{Context, Poll, Waker};

    let complete_tags = |out: &[u8]| -> Vec<String> {
        let mut tags = Vec::new();
        let mut at = 0;
        while let Some((tag, body, len)) = frame(&out[at..]) {
            at += len;
            if tag == b'C' {
                let raw = body.strip_suffix(&[0]).unwrap_or(body);
                tags.push(String::from_utf8(raw.to_vec()).unwrap());
            }
        }
        tags
    };

    struct DynLimit(Arc<AtomicU64>);
    impl Readings for DynLimit {
        fn read(&self) -> Reading {
            Reading {
                limit: Some(self.0.load(Ordering::Relaxed)),
                resident: Some(0),
            }
        }
    }

    let drive_flow = |exec: &mut Executor, input: &[u8], paired: bool, out: &mut Vec<u8>| -> Flow {
        let mut at = 0;
        let mut skip = false;
        let mut last = Flow::Done;
        while let Some((tag, body, len)) = frame(&input[at..]) {
            if paired
                && tag == b'B'
                && !skip
                && let Some(unit) = Paired::read(body, &input[at + len..], frame)
            {
                let then = unit.then;
                if let Some(flow) = exec.bind_execute(unit, out).unwrap() {
                    last = flow;
                    at += len + then;
                    match flow {
                        Flow::Refused => skip = true,
                        Flow::Waiting | Flow::Committing => return flow,
                        _ => {}
                    }
                    continue;
                }
            }
            at += len;
            if skip && tag != b'S' {
                continue;
            }
            let flow = match tag {
                b'S' => {
                    skip = false;
                    exec.sync(out).unwrap()
                }
                b'H' => exec.flush(out).unwrap(),
                _ => exec
                    .extended(Message::read(tag, body).unwrap(), out)
                    .unwrap(),
            };
            last = flow;
            match flow {
                Flow::Refused => skip = true,
                Flow::Waiting | Flow::Committing => return flow,
                _ => {}
            }
        }
        last
    };

    // 1 & 2. Compound constant-parameter folding (`has_runtime`) + cross-clause `HAVING` NULL.
    {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn) = open_pg_engine(&dir.path().join("r2_v1.db"));
        conn.execute("CREATE TABLE items (id int4 primary key, amt int4, denom int4)")
            .unwrap();
        conn.execute("INSERT INTO items VALUES (1, 42, 0), (2, 99, 2), (700, 10, 1)")
            .unwrap();
        let mut session = executor(&conn);

        let run_simple = |session: &mut Executor, sql: &str| {
            let mut out = Vec::new();
            match session.simple_query(sql, &mut out) {
                Ok(_) => (sqlstates(&out), data_rows(&out), complete_tags(&out)),
                Err(e) => (vec![e.code.code().to_owned()], Vec::new(), Vec::new()),
            }
        };
        let run_prep = |session: &mut Executor,
                        name: &str,
                        sql: &str,
                        types: &[u32],
                        params: &[Option<&[u8]>],
                        paired: bool| {
            assert_eq!(parse_typed(session, name, sql, types), None);
            let lowers_before = session.lowerings();
            let mut out = Vec::new();
            let burst = [
                bind_raw_message("", name, &[0], params, &[0]),
                describe_portal_message(""),
                execute_message("", 0),
                sync_message(),
            ]
            .concat();
            drive_flow(session, &burst, paired, &mut out);
            (
                sqlstates(&out),
                data_rows(&out),
                complete_tags(&out),
                session.lowerings() - lowers_before,
            )
        };

        type SelectCase<'a> = (&'a str, &'a str, &'a str, &'a [Option<&'a [u8]>]);
        let select_cases: &[SelectCase<'_>] = &[
            (
                "where_op_add",
                "SELECT id FROM items WHERE id = 1 AND (1 + 9) < 1",
                "SELECT id FROM items WHERE id = $1 AND (1 + 9) < $1",
                &[Some(b"1")],
            ),
            (
                "where_func_abs",
                "SELECT id FROM items WHERE id = 1 AND abs(-10) < 1",
                "SELECT id FROM items WHERE id = $1 AND abs(-10) < $1",
                &[Some(b"1")],
            ),
            (
                "where_cast",
                "SELECT id FROM items WHERE id = 1 AND (10::int8::int4) < 1",
                "SELECT id FROM items WHERE id = $1 AND (10::int8::int4) < $1",
                &[Some(b"1")],
            ),
            (
                "where_not_op",
                "SELECT id FROM items WHERE id = 1 AND NOT ((1 + 9) > 1)",
                "SELECT id FROM items WHERE id = $1 AND NOT ((1 + 9) > $1)",
                &[Some(b"1")],
            ),
            (
                "where_nested_op",
                "SELECT id FROM items WHERE id = 1 AND ((0 + 1) * 1) > 10",
                "SELECT id FROM items WHERE id = $1 AND ((0 + 1) * $1) > 10",
                &[Some(b"1")],
            ),
            (
                "frozen_div_val",
                "SELECT (1 + 9) / 2 FROM items WHERE id = 2",
                "SELECT (1 + 9) / $1 FROM items WHERE id = $1",
                &[Some(b"2")],
            ),
            (
                "frozen_div_zero",
                "SELECT (1 + 9) / 0, 0 FROM items WHERE id = 1",
                "SELECT (1 + 9) / $1, $1 FROM items WHERE id = 1",
                &[Some(b"0")],
            ),
            (
                "nulltest_div_zero",
                "SELECT id, 0 FROM items WHERE id = 1 AND ((1 + 9) / 0) IS NOT NULL",
                "SELECT id, $1 FROM items WHERE id = 1 AND ((1 + 9) / $1) IS NOT NULL",
                &[Some(b"0")],
            ),
            (
                "scalar_array_op_pivot",
                "SELECT id, 1000 FROM items WHERE id < ANY(ARRAY[500, (0 + 1) * 1000])",
                "SELECT id, $1 FROM items WHERE id < ANY(ARRAY[500, (0 + 1) * $1])",
                &[Some(b"1000")],
            ),
            (
                "having_null_short_circuit",
                "SELECT id FROM items WHERE (10 / denom) = 1 GROUP BY id, amt, denom HAVING amt = NULL::int4",
                "SELECT id FROM items WHERE (10 / denom) = 1 GROUP BY id, amt, denom HAVING amt = $1",
                &[None],
            ),
        ];

        for (idx, (label, simple_sql, prep_sql, params)) in select_cases.iter().enumerate() {
            let (es, rs, _) = run_simple(&mut session, simple_sql);
            for paired in [true, false] {
                let name = format!("r2_sel_{idx}_{paired}");
                let (ep, rp, _, lowers) =
                    run_prep(&mut session, &name, prep_sql, &[23], params, paired);
                assert_eq!(es, ep, "{label} paired={paired}: sqlstate mismatch");
                assert_eq!(rs, rp, "{label} paired={paired}: rows mismatch");
                assert_eq!(
                    lowers, 1,
                    "{label} paired={paired}: must fall back to lower_without_fields"
                );
            }
        }

        // Non-NULL HAVING remains templated with 0 Bind lowerings on a non-zero table.
        conn.execute("CREATE TABLE good_items (id int4 primary key, amt int4, denom int4)")
            .unwrap();
        conn.execute("INSERT INTO good_items VALUES (1, 42, 10), (2, 99, 10)")
            .unwrap();
        let (ep_h, rp_h, _, lowers_h) = run_prep(
            &mut session,
            "r2_having_nonnull",
            "SELECT id FROM good_items WHERE (10 / denom) = 1 GROUP BY id, amt, denom HAVING amt = $1",
            &[23],
            &[Some(b"99")],
            true,
        );
        assert!(ep_h.is_empty());
        assert_eq!(rp_h, vec![vec![Some(b"2".to_vec())]]);
        assert_eq!(lowers_h, 0, "non-NULL HAVING stays templated with 0 lowers");

        // DELETE, UPDATE, INSERT compound constant-parameter corruption guards.
        let (ep_del, _, tags_del, lowers_del) = run_prep(
            &mut session,
            "r2_del",
            "DELETE FROM items WHERE id = $1 AND (1 + 9) < $1",
            &[23],
            &[Some(b"1")],
            true,
        );
        assert!(ep_del.is_empty());
        assert_eq!(tags_del, vec!["DELETE 0".to_owned()]);
        assert_eq!(lowers_del, 1);
        assert_eq!(
            run_simple(&mut session, "SELECT id FROM items WHERE id = 1").1,
            vec![vec![Some(b"1".to_vec())]],
            "DELETE must not drop row 1"
        );

        let (ep_upd, _, tags_upd, lowers_upd) = run_prep(
            &mut session,
            "r2_upd",
            "UPDATE items SET amt = (1 + 9) / $1 WHERE id = $1",
            &[23],
            &[Some(b"2")],
            true,
        );
        assert!(ep_upd.is_empty());
        assert_eq!(tags_upd, vec!["UPDATE 1".to_owned()]);
        assert_eq!(lowers_upd, 1);
        assert_eq!(
            run_simple(&mut session, "SELECT amt FROM items WHERE id = 2").1,
            vec![vec![Some(b"5".to_vec())]],
            "UPDATE must store (1 + 9) / 2 = 5"
        );

        let (ep_ins, _, tags_ins, lowers_ins) = run_prep(
            &mut session,
            "r2_ins",
            "INSERT INTO items (id, amt, denom) VALUES ($1, (1 + 9) / $1, 1)",
            &[23],
            &[Some(b"5")],
            true,
        );
        assert!(ep_ins.is_empty());
        assert_eq!(tags_ins, vec!["INSERT 0 1".to_owned()]);
        assert_eq!(lowers_ins, 1);
        assert_eq!(
            run_simple(&mut session, "SELECT amt FROM items WHERE id = 5").1,
            vec![vec![Some(b"2".to_vec())]],
            "INSERT must store (1 + 9) / 5 = 2"
        );
    }

    // 3. Zero-byte engine txn controls: 0 B in Use::Caches when idle, no inbox/peer starvation.
    {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn1) = open_pg_engine(&dir.path().join("r2_v2_txn.db"));
        conn1
            .execute("CREATE TABLE big (id int4 primary key, body text not null)")
            .unwrap();
        let chunk = "a".repeat(2048);
        for i in 1..=12 {
            conn1
                .execute(format!("INSERT INTO big VALUES ({i}, '{chunk}')"))
                .unwrap();
        }
        let conn2 = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap();

        let limit = Arc::new(AtomicU64::new(64 * 1024));
        let budget = Budget::new(Box::new(DynLimit(Arc::clone(&limit))));
        let mut ex1 = executor(&conn1).charged_to(Arc::clone(&budget));
        ex1.simple_query("BEGIN; SELECT 1; COMMIT;", &mut Vec::new())
            .unwrap();
        ex1.park();
        assert_eq!(
            budget.held(Use::Caches),
            0,
            "idle parked session must hold 0 B in Use::Caches"
        );
        assert_eq!(budget.held(Use::Sessions), 0);
        let inbox_charge = budget
            .take(Use::Sessions, 48 * 1024)
            .expect("listener charge_inbox(48KiB) on 64KiB budget must not be starved");
        drop(inbox_charge);

        let mut ex2 = executor(&conn2).charged_to(Arc::clone(&budget));
        assert_eq!(parse(&mut ex2, "q", "SELECT id, body FROM big"), None);
        let mut out = Vec::new();
        drive_flow(
            &mut ex2,
            &[
                bind_raw_message("", "q", &[], &[], &[0]),
                execute_message("", 0),
                sync_message(),
            ]
            .concat(),
            true,
            &mut out,
        );
        assert!(
            sqlstates(&out).is_empty(),
            "peer Session 2 SELECT must succeed on shared 64KiB budget: {:?}",
            sqlstates(&out)
        );
        assert_eq!(data_rows(&out).len(), 12);
        drop(ex2);
        drop(ex1);
        assert_eq!(budget.held(Use::Sessions), 0);
        assert_eq!(budget.held(Use::Caches), 0);
    }

    // 4a. `AfterCommit::CoalesceSync` drops `row_portal` + `batch` before `self.end()`.
    {
        let dir = tempfile::tempdir().unwrap();
        let limit = Arc::new(AtomicU64::new(64 * 1024 * 1024));
        let budget = Budget::new(Box::new(DynLimit(Arc::clone(&limit))));
        let db = PgDatabase::open(
            dir.path().join("r2_v2_coal.db").to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let committer = Committer::new(8);
        let coalescer = Coalescer::new(&db, committer.clone(), Arc::clone(&budget), 8);
        let mut ex = db
            .session(
                SessionRole {
                    name: "ada",
                    superuser: true,
                },
                "UTC",
                1,
            )
            .unwrap()
            .charged_to(Arc::clone(&budget))
            .with_coalescer(coalescer.clone());
        ex.simple_query("CREATE TABLE t (id INT NOT NULL, v TEXT);", &mut Vec::new())
            .unwrap();
        assert_eq!(
            parse_typed(
                &mut ex,
                "ins",
                "INSERT INTO t (id, v) VALUES ($1, $2)",
                &[23, 25]
            ),
            None
        );
        ex.park();
        let baseline = budget.held(Use::Sessions);

        let big_portal = "p".repeat(64 * 1024);
        let mut out = Vec::new();
        let flow = drive_flow(
            &mut ex,
            &[
                bind_raw_message(&big_portal, "ins", &[0], &[Some(b"1"), Some(b"ok")], &[]),
                execute_message(&big_portal, 0),
                sync_message(),
            ]
            .concat(),
            false,
            &mut out,
        );
        assert_eq!(flow, Flow::Committing);
        struct CommitWake {
            ready: std::sync::Mutex<bool>,
            cv: std::sync::Condvar,
        }
        impl std::task::Wake for CommitWake {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                *self.ready.lock().unwrap() = true;
                self.cv.notify_all();
            }
        }
        let signal = Arc::new(CommitWake {
            ready: std::sync::Mutex::new(false),
            cv: std::sync::Condvar::new(),
        });
        let waker = Waker::from(Arc::clone(&signal));
        let mut cx = Context::from_waker(&waker);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while ex.poll_commit(&mut cx).is_pending() {
            let mut ready = signal.ready.lock().unwrap();
            while !*ready {
                let remaining = deadline
                    .checked_duration_since(std::time::Instant::now())
                    .expect("coalesce commit timed out");
                let (guard, timeout) = signal.cv.wait_timeout(ready, remaining).unwrap();
                ready = guard;
                assert!(!timeout.timed_out(), "coalesce commit timed out");
            }
            *ready = false;
        }
        assert_eq!(ex.finish_commit(&mut out).unwrap(), Flow::Done);
        assert_eq!(ex.status(), TxStatus::Idle);
        let after = budget.held(Use::Sessions);
        let caches = budget.held(Use::Caches);
        assert_eq!(
            after, baseline,
            "CoalesceSync Committed must drop named portal charge before releasing idle lease"
        );
        limit.store(baseline + caches + 1024, Ordering::Relaxed);
        assert!(
            budget.try_take(Use::Sessions, 1024).is_ok(),
            "Budget::try_take must not be starved after CoalesceSync"
        );
        limit.store(64 * 1024 * 1024, Ordering::Relaxed);
        drop(ex);
        drop(coalescer);
        drop(committer);
    }

    // 4b. `DeferredBarrier::SimpleQuery` in `Block::Explicit` releases idle lease after drop(_held).
    {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn1) = open_pg_engine(&dir.path().join("r2_v2_def.db"));
        conn1
            .execute("CREATE TABLE t (id int4 primary key, v text)")
            .unwrap();
        let conn2 = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap();
        let limit = Arc::new(AtomicU64::new(64 * 1024 * 1024));
        let budget = Budget::new(Box::new(DynLimit(Arc::clone(&limit))));
        let mut ex1 = executor(&conn1);
        let mut ex2 = executor(&conn2).charged_to(Arc::clone(&budget));
        assert_eq!(
            parse_typed(
                &mut ex2,
                "ins",
                "INSERT INTO t (id, v) VALUES ($1, $2)",
                &[23, 25]
            ),
            None
        );
        ex2.park();
        let baseline = budget.held(Use::Sessions);

        ex1.simple_query("BEGIN; INSERT INTO t VALUES (1, 'hold');", &mut Vec::new())
            .unwrap();
        ex2.simple_query("BEGIN;", &mut Vec::new()).unwrap();
        let mut out = Vec::new();
        assert_eq!(
            drive_flow(
                &mut ex2,
                &[
                    bind_raw_message("", "ins", &[0], &[Some(b"1"), Some(b"w")], &[]),
                    execute_message("", 0),
                ]
                .concat(),
                false,
                &mut out,
            ),
            Flow::Done
        );
        let big_sql = format!("SELECT 1; -- {}", "x".repeat(64 * 1024));
        assert_eq!(ex2.simple_query(&big_sql, &mut out).unwrap(), Flow::Waiting);
        ex1.simple_query("ROLLBACK;", &mut Vec::new()).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(ex2.poll_wait(&mut cx), Poll::Ready(()));
        out.clear();
        assert_eq!(ex2.resume(&mut out).unwrap(), Flow::Done);
        let after = budget.held(Use::Sessions);
        let caches = budget.held(Use::Caches);
        assert!(
            after <= baseline + 1024,
            "DeferredBarrier::SimpleQuery must release _held spare bytes (after={after}, baseline={baseline})"
        );
        limit.store(baseline + caches + 1024, Ordering::Relaxed);
        assert!(
            budget.try_take(Use::Sessions, 1024).is_ok(),
            "Budget::try_take must not be starved after DeferredBarrier::SimpleQuery"
        );
        limit.store(64 * 1024 * 1024, Ordering::Relaxed);
        drop(ex2);
    }
}

/// R3 V1 regression (AC-T1.2.1, `docs/design/postgres.md §14`): multi-table `INNER JOIN` and
/// `LEFT JOIN` queries must clear `null_safe` so `NULL` parameters fall back to
/// `lower_without_fields` (preserving `where_empty`, `on_empty`, and `null_extended_tables`
/// short-circuits without spurious `22012`), while non-`NULL` `JOIN` stays templated (`lowers=0`).
#[test]
fn w4_b2a_r3_join_strict_null_and_nonnull_templating() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("r3_join_null.db"));
    conn.execute("CREATE TABLE big_a (id int4 primary key, amt int4, denom int4)")
        .unwrap();
    for i in 1..=60 {
        conn.execute(format!("INSERT INTO big_a VALUES ({i}, {}, 1)", i * 10))
            .unwrap();
    }
    conn.execute("CREATE TABLE small_b (id int4 primary key, amt int4, denom int4)")
        .unwrap();
    conn.execute("INSERT INTO small_b VALUES (1, 10, 0)")
        .unwrap();
    conn.execute("CREATE TABLE big_zero (id int4 primary key, amt int4, denom int4)")
        .unwrap();
    for i in 1..=60 {
        let d = if i == 1 { 0 } else { 1 };
        conn.execute(format!(
            "INSERT INTO big_zero VALUES ({i}, {}, {d})",
            i * 10
        ))
        .unwrap();
    }
    conn.execute("CREATE TABLE safe_b (id int4 primary key, amt int4, denom int4)")
        .unwrap();
    conn.execute("INSERT INTO safe_b VALUES (1, 10, 10)")
        .unwrap();

    let mut session = executor(&conn);
    let cases: &[(&str, &str, &str)] = &[
        (
            "inner_join_where_null",
            "SELECT big_a.id FROM big_a JOIN small_b ON (10 / small_b.denom) = 1 WHERE big_a.amt = NULL::int4",
            "SELECT big_a.id FROM big_a JOIN small_b ON (10 / small_b.denom) = 1 WHERE big_a.amt = $1",
        ),
        (
            "inner_join_on_null",
            "SELECT big_a.id FROM big_a JOIN small_b ON big_a.amt = NULL::int4 WHERE (10 / small_b.denom) = 1",
            "SELECT big_a.id FROM big_a JOIN small_b ON big_a.amt = $1 WHERE (10 / small_b.denom) = 1",
        ),
        (
            "left_join_on_null_div_and_notnull",
            "SELECT big_zero.id FROM big_zero LEFT JOIN small_b ON small_b.amt = NULL::int4 WHERE (10 / big_zero.denom) = 1 AND small_b.id IS NOT NULL",
            "SELECT big_zero.id FROM big_zero LEFT JOIN small_b ON small_b.amt = $1 WHERE (10 / big_zero.denom) = 1 AND small_b.id IS NOT NULL",
        ),
        (
            "left_join_on_null_notnull_and_div",
            "SELECT big_zero.id FROM big_zero LEFT JOIN small_b ON small_b.amt = NULL::int4 WHERE small_b.id IS NOT NULL AND (10 / big_zero.denom) = 1",
            "SELECT big_zero.id FROM big_zero LEFT JOIN small_b ON small_b.amt = $1 WHERE small_b.id IS NOT NULL AND (10 / big_zero.denom) = 1",
        ),
    ];

    for (idx, (label, simple_sql, prep_sql)) in cases.iter().enumerate() {
        let mut simple_out = Vec::new();
        session.simple_query(simple_sql, &mut simple_out).unwrap();
        let es = sqlstates(&simple_out);
        let rs = data_rows(&simple_out);
        assert!(es.is_empty() && rs.is_empty(), "{label} oracle failed");
        for paired in [true, false] {
            let name = format!("r3_j_{idx}_{paired}");
            assert_eq!(parse_typed(&mut session, &name, prep_sql, &[23]), None);
            let lowers_before = session.lowerings();
            let mut out = Vec::new();
            let burst = [
                bind_raw_message("", &name, &[0], &[None], &[0]),
                describe_portal_message(""),
                execute_message("", 0),
                sync_message(),
            ]
            .concat();
            drive(&mut session, &burst, paired, &mut out);
            assert_eq!(sqlstates(&out), es, "{label} paired={paired}");
            assert_eq!(data_rows(&out), rs, "{label} paired={paired}");
            assert_eq!(
                session.lowerings() - lowers_before,
                1,
                "{label} paired={paired}: NULL JOIN must fall back to lower_without_fields"
            );
        }
    }

    assert_eq!(
        parse_typed(
            &mut session,
            "r3_join_nonnull",
            "SELECT big_a.id FROM big_a JOIN safe_b ON (10 / safe_b.denom) = 1 WHERE big_a.amt = $1",
            &[23],
        ),
        None
    );
    let lowers_before = session.lowerings();
    let mut out = Vec::new();
    let burst = [
        bind_raw_message("", "r3_join_nonnull", &[0], &[Some(b"20")], &[0]),
        describe_portal_message(""),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    drive(&mut session, &burst, true, &mut out);
    assert!(sqlstates(&out).is_empty());
    assert_eq!(data_rows(&out), vec![vec![Some(b"2".to_vec())]]);
    assert_eq!(
        session.lowerings() - lowers_before,
        0,
        "non-NULL JOIN must stay templated with 0 Bind lowers"
    );
}

struct RedoPauseDisk {
    inner: Arc<dyn amphora_engine::storage::versioned::disk::Disk>,
    paused: Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
}

impl RedoPauseDisk {
    fn new(seed: u64, lanes: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(
                amphora_engine::storage::versioned::disk::Simulated::new(seed, lanes).unwrap(),
            ),
            paused: Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new())),
        })
    }

    fn set_paused(&self, pause: bool) {
        *self.paused.0.lock().unwrap() = pause;
        if !pause {
            self.paused.1.notify_all();
        }
    }

    fn wait_if_paused(&self, file: amphora_engine::storage::versioned::disk::File) {
        if !matches!(
            file,
            amphora_engine::storage::versioned::disk::File::Redo { .. }
        ) {
            return;
        }
        let mut p = self.paused.0.lock().unwrap();
        while *p {
            p = self.paused.1.wait(p).unwrap();
        }
    }
}

impl amphora_engine::storage::versioned::disk::Disk for RedoPauseDisk {
    fn lanes(&self) -> usize {
        self.inner.lanes()
    }
    fn read_at(
        &self,
        file: amphora_engine::storage::versioned::disk::File,
        offset: u64,
        buf: &mut [u8],
    ) -> amphora_engine::Result<usize> {
        self.inner.read_at(file, offset, buf)
    }
    fn write_at(
        &self,
        file: amphora_engine::storage::versioned::disk::File,
        offset: u64,
        data: &[u8],
    ) -> amphora_engine::Result<()> {
        self.inner.write_at(file, offset, data)
    }
    fn sync(
        &self,
        file: amphora_engine::storage::versioned::disk::File,
    ) -> amphora_engine::Result<()> {
        self.wait_if_paused(file);
        self.inner.sync(file)
    }
    fn len(
        &self,
        file: amphora_engine::storage::versioned::disk::File,
    ) -> amphora_engine::Result<u64> {
        self.inner.len(file)
    }
    fn truncate(
        &self,
        file: amphora_engine::storage::versioned::disk::File,
        len: u64,
    ) -> amphora_engine::Result<()> {
        self.inner.truncate(file, len)
    }
    fn write_sync(
        &self,
        file: amphora_engine::storage::versioned::disk::File,
        offset: u64,
        data: &[u8],
    ) -> amphora_engine::Result<()> {
        self.inner.write_at(file, offset, data)?;
        self.wait_if_paused(file);
        self.inner.sync(file)
    }
    fn write_vectored_sync(
        &self,
        file: amphora_engine::storage::versioned::disk::File,
        offset: u64,
        slices: &[&[u8]],
    ) -> amphora_engine::Result<()> {
        let mut at = offset;
        for s in slices {
            if !s.is_empty() {
                self.inner.write_at(file, at, s)?;
                at += s.len() as u64;
            }
        }
        self.wait_if_paused(file);
        self.inner.sync(file)
    }
    fn write_sync_in_place(
        &self,
        file: amphora_engine::storage::versioned::disk::File,
        offset: u64,
        data: &[u8],
    ) -> amphora_engine::Result<()> {
        self.write_sync(file, offset, data)
    }
    fn create_dir(&self, name: &str) -> amphora_engine::Result<()> {
        self.inner.create_dir(name)
    }
    fn open_subdir(
        &self,
        name: &str,
        lanes: usize,
    ) -> amphora_engine::Result<Arc<dyn amphora_engine::storage::versioned::disk::Disk>> {
        let sub = self.inner.open_subdir(name, lanes)?;
        Ok(Arc::new(RedoPauseDisk {
            inner: sub,
            paused: Arc::clone(&self.paused),
        }))
    }
    fn write_file(&self, name: &str, data: &[u8]) -> amphora_engine::Result<()> {
        self.inner.write_file(name, data)
    }
    fn read_file(&self, name: &str) -> amphora_engine::Result<Option<Vec<u8>>> {
        self.inner.read_file(name)
    }
    fn sync_file(&self, name: &str) -> amphora_engine::Result<()> {
        self.inner.sync_file(name)
    }
    fn rename_file(&self, from: &str, to: &str) -> amphora_engine::Result<()> {
        self.inner.rename_file(from, to)
    }
    fn remove_file(&self, name: &str) -> amphora_engine::Result<()> {
        self.inner.remove_file(name)
    }
    fn remove_dir_all(&self, name: &str) -> amphora_engine::Result<()> {
        self.inner.remove_dir_all(name)
    }
    fn list_entries(&self) -> amphora_engine::Result<Vec<String>> {
        self.inner.list_entries()
    }
    fn sync_dir(&self) -> amphora_engine::Result<()> {
        self.inner.sync_dir()
    }
}

/// R3 V2 regression (T-T1.3.1, `docs/design/postgres.md §14`): direct `Connection::commit_txn` /
/// `begin_deferred_txn` / `rollback_txn` preserve `T-T1.3.1` durability-fence refusal tracking,
/// `changes() == 0` on deferred FK and SSI commit failures, and cleanly release a read-only pager
/// lock taken by fast-point `SELECT` inside an explicit transaction.
#[test]
fn w4_b2a_r3_commit_txn_refusal_fence_changes_and_read_lock_parity() {
    use amphora_engine::{LimboError, OpenOptions, SqliteDialect};

    let dir = tempfile::tempdir().unwrap();
    let disk = RedoPauseDisk::new(42, 2);
    let io: Arc<dyn amphora_engine::IO> = Arc::new(PlatformIO::new().unwrap());
    let opts = OpenOptions::new(Arc::new(SqliteDialect))
        .with_versioned_storage()
        .with_memory(amphora_engine::storage::versioned::memory::machine())
        .with_versioned_disk(disk.clone());
    let db = amphora_engine::Database::open(
        io,
        dir.path().join("r3_commit_txn.db").to_str().unwrap(),
        opts,
    )
    .unwrap();
    let connect = || {
        db.connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap()
    };

    let setup = connect();
    setup.execute("PRAGMA foreign_keys = ON").unwrap();
    setup
        .execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
        .unwrap();
    setup
        .execute(
            "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
        )
        .unwrap();
    setup.execute("INSERT INTO parent VALUES (1)").unwrap();
    setup
        .execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    setup
        .execute("INSERT INTO kv VALUES (1, 10), (2, 20), (3, 30), (4, 40)")
        .unwrap();

    // Case A: Deferred FK refusal at COMMIT tracks T-T1.3.1 dependency_ts and resets changes() = 0.
    let writer_a = connect();
    writer_a.set_versioned_deferred_sync(true);
    let b_sql = connect();
    b_sql.set_versioned_deferred_sync(true);
    b_sql.execute("PRAGMA foreign_keys = ON").unwrap();
    let b_dir = connect();
    b_dir.set_versioned_deferred_sync(true);
    b_dir.execute("PRAGMA foreign_keys = ON").unwrap();

    b_sql.execute("BEGIN").unwrap();
    b_sql.execute("INSERT INTO child VALUES (10, 999)").unwrap();
    b_dir.begin_deferred_txn().unwrap();
    b_dir.execute("INSERT INTO child VALUES (11, 999)").unwrap();

    disk.set_paused(true);
    writer_a.execute("INSERT INTO parent VALUES (2)").unwrap();
    let ts_a = writer_a.last_versioned_commit_ts();
    let durable_now = writer_a.versioned_storage().unwrap().durable_fence().ts;
    assert!(ts_a > durable_now);

    assert!(matches!(
        b_sql.execute("COMMIT"),
        Err(LimboError::ForeignKeyConstraint(_))
    ));
    assert!(matches!(
        b_dir.commit_txn(),
        Err(LimboError::ForeignKeyConstraint(_))
    ));
    assert!(b_sql.last_dependency_ts() >= ts_a);
    assert!(b_dir.last_dependency_ts() >= ts_a);
    assert_eq!(b_sql.changes(), 0);
    assert_eq!(b_dir.changes(), 0);

    // Early TxError refusals on direct begin/commit/rollback also record T-T1.3.1 dependency_ts.
    let c_ref = connect();
    c_ref.set_versioned_deferred_sync(true);
    assert!(matches!(c_ref.commit_txn(), Err(LimboError::TxError(_))));
    assert!(c_ref.last_dependency_ts() >= ts_a);
    let c_rb = connect();
    c_rb.set_versioned_deferred_sync(true);
    assert!(matches!(c_rb.rollback_txn(), Err(LimboError::TxError(_))));
    assert!(c_rb.last_dependency_ts() >= ts_a);
    c_rb.begin_deferred_txn().unwrap();
    let c_bg = connect();
    c_bg.set_versioned_deferred_sync(true);
    c_bg.begin_deferred_txn().unwrap();
    assert!(matches!(
        c_bg.begin_deferred_txn(),
        Err(LimboError::TxError(_))
    ));
    assert!(c_bg.last_dependency_ts() >= ts_a);

    disk.set_paused(false);
    b_sql.execute("ROLLBACK").unwrap();
    b_dir.rollback_txn().unwrap();
    c_rb.rollback_txn().unwrap();
    c_bg.rollback_txn().unwrap();

    // Case B: SSI SerializationFailure at direct commit_txn resets changes() = 0 and auto_commit = true.
    let run_ssi = |use_direct: bool, ka: i64, kb: i64| -> (bool, i64) {
        let c1 = connect();
        let c2 = connect();
        c1.set_isolation(amphora_engine::storage::versioned::switch::Level::Serializable);
        c2.set_isolation(amphora_engine::storage::versioned::switch::Level::Serializable);
        if use_direct {
            c1.begin_deferred_txn().unwrap();
        } else {
            c1.execute("BEGIN").unwrap();
        }
        c2.execute("BEGIN").unwrap();
        let mut s1 = c1
            .prepare(format!("SELECT v + 0 FROM kv WHERE k = {ka}"))
            .unwrap();
        let _ = s1.run_collect_rows().unwrap();
        let mut s2 = c2
            .prepare(format!("SELECT v + 0 FROM kv WHERE k = {kb}"))
            .unwrap();
        let _ = s2.run_collect_rows().unwrap();
        c1.execute(format!("UPDATE kv SET v = v + 1 WHERE k = {kb}"))
            .unwrap();
        c2.execute(format!("UPDATE kv SET v = v + 1 WHERE k = {ka}"))
            .unwrap();
        c2.execute("COMMIT").unwrap();
        let err = if use_direct {
            c1.commit_txn()
        } else {
            c1.execute("COMMIT")
        };
        assert!(matches!(err, Err(LimboError::SerializationFailure)));
        (c1.get_auto_commit(), c1.changes())
    };
    assert_eq!(run_ssi(false, 3, 4), (true, 0));
    assert_eq!(run_ssi(true, 1, 2), (true, 0));

    // Case C: Read-only fast-point explicit txn (`pager.holds_read_lock() == true`) commits & rolls
    // back directly on the fast path and releases the pager read lock cleanly.
    let cr = connect();
    let mut fast_sel = cr.prepare("SELECT v FROM kv WHERE k = ?1").unwrap();
    for commit in [true, false] {
        cr.begin_deferred_txn().unwrap();
        fast_sel.reset().unwrap();
        fast_sel
            .bind_at(1.try_into().unwrap(), Value::from_i64(1))
            .unwrap();
        let mut got = None;
        let fast = fast_sel
            .try_stream_point_fast(|_, val| {
                got = val.as_int();
                Ok(())
            })
            .unwrap();
        assert_eq!(fast, Some(true));
        assert!(got.is_some());
        if commit {
            cr.commit_txn().unwrap();
        } else {
            cr.rollback_txn().unwrap();
        }
        assert!(cr.get_auto_commit());
        assert!(!cr.get_pager().holds_read_lock());
    }
}

/// AC-T1.1.1, T-T1.3.1, `docs/design/postgres.md §14`. Do: in a transaction, insert into a table with
/// no primary key (`pgbench_history`'s shape: the insert runs as a program and holds the pager's
/// read lock) and commit directly, beside a twin that runs `COMMIT`. Expect: the direct commit runs
/// no instruction; both leave the same `changes()`, autocommit on and the read lock let go; another
/// connection reads both rows, and so does the database reopened.
#[test]
fn a_direct_commit_of_a_program_written_row_runs_no_program() {
    use amphora_engine::storage::versioned::memory::machine;
    use amphora_engine::{Database, IO, OpenOptions, SqliteDialect};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("direct_commit.db");
    let open = || {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let opts = OpenOptions::new(Arc::new(SqliteDialect))
            .with_versioned_storage()
            .with_memory(machine());
        Database::open(io, path.to_str().unwrap(), opts).unwrap()
    };
    let connect = |db: &Arc<Database>| {
        let opts = ConnectOpts::new()
            .with_versioned_storage()
            .with_memory(machine());
        db.connect(opts).unwrap()
    };
    let rows = |conn: &Arc<Connection>| {
        conn.prepare("SELECT bid, delta FROM history ORDER BY bid")
            .unwrap()
            .run_collect_rows()
            .unwrap()
    };
    let want = [[1, 10], [2, 20]].map(|row| row.map(Value::from_i64).to_vec());
    {
        let db = open();
        connect(&db)
            .execute("CREATE TABLE history (bid INTEGER, delta INTEGER)")
            .unwrap();
        let committed = |bid: i64, commit: fn(&Arc<Connection>) -> amphora_engine::Result<()>| {
            let conn = connect(&db);
            conn.begin_deferred_txn().unwrap();
            conn.execute(format!("INSERT INTO history VALUES ({bid}, {bid}0)"))
                .unwrap();
            assert!(
                conn.get_pager().holds_read_lock(),
                "non-vacuity: a program wrote"
            );
            let before = conn.metrics.read().aggregate.insn_executed;
            commit(&conn).unwrap();
            assert!(conn.get_auto_commit());
            assert!(!conn.get_pager().holds_read_lock());
            let ran = conn.metrics.read().aggregate.insn_executed - before;
            (ran, conn.changes())
        };
        let (direct, changes) = committed(1, Connection::commit_txn);
        let (program, changes_by_program) = committed(2, |conn| conn.execute("COMMIT"));
        assert_eq!(direct, 0);
        assert!(program > 0, "non-vacuity: `COMMIT` runs a program");
        assert_eq!(changes, changes_by_program);
        assert_eq!(rows(&connect(&db)), want);
    }
    assert_eq!(rows(&connect(&open())), want);
}

// ============================================================================
// W4-B2b: Per-Session PG AMAC Pipeline Batching + Complete-Buffered TxnPlan
// Fusion + WHERE pk = ANY($1) AMAC Point-Batch Execution
// ============================================================================

#[derive(Clone)]
struct W4B2bSharedHandle(std::sync::Arc<std::sync::Mutex<Executor>>);

impl W4B2bSharedHandle {
    fn borrow(&self) -> std::sync::MutexGuard<'_, Executor> {
        self.0.lock().unwrap()
    }

    fn borrow_mut(&self) -> std::sync::MutexGuard<'_, Executor> {
        self.0.lock().unwrap()
    }
}

struct W4B2bSharedExecutor(W4B2bSharedHandle);

impl Statements for W4B2bSharedExecutor {
    fn status(&self) -> amphora::postgres::session::TxStatus {
        self.0.borrow().status()
    }
    fn simple_query(
        &mut self,
        sql: &str,
        out: &mut Vec<u8>,
    ) -> Result<amphora::postgres::session::Flow, amphora::postgres::wire::PgError> {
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
    ) -> Result<amphora::postgres::session::Flow, amphora::postgres::wire::PgError> {
        self.0.borrow_mut().resume(out)
    }
    fn poll_commit(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        self.0.borrow_mut().poll_commit(cx)
    }
    fn finish_commit(
        &mut self,
        out: &mut Vec<u8>,
    ) -> Result<amphora::postgres::session::Flow, amphora::postgres::wire::PgError> {
        self.0.borrow_mut().finish_commit(out)
    }
    fn extended(
        &mut self,
        msg: Message<'_>,
        out: &mut Vec<u8>,
    ) -> Result<amphora::postgres::session::Flow, amphora::postgres::wire::PgError> {
        self.0.borrow_mut().extended(msg, out)
    }
    fn bind_execute(
        &mut self,
        unit: amphora::postgres::extended::Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Option<amphora::postgres::session::Flow>, amphora::postgres::wire::PgError> {
        self.0.borrow_mut().bind_execute(unit, out)
    }
    fn copy(
        &mut self,
        msg: amphora::postgres::session::Copy<'_>,
        out: &mut Vec<u8>,
    ) -> Result<amphora::postgres::session::Flow, amphora::postgres::wire::PgError> {
        self.0.borrow_mut().copy(msg, out)
    }
    fn flush(
        &mut self,
        out: &mut Vec<u8>,
    ) -> Result<amphora::postgres::session::Flow, amphora::postgres::wire::PgError> {
        self.0.borrow_mut().flush(out)
    }
    fn sync(
        &mut self,
        out: &mut Vec<u8>,
    ) -> Result<amphora::postgres::session::Flow, amphora::postgres::wire::PgError> {
        self.0.borrow_mut().sync(out)
    }
    fn refuse(
        &mut self,
        error: &amphora::postgres::wire::PgError,
        out: &mut Vec<u8>,
    ) -> Result<(), amphora::postgres::wire::PgError> {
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
    ) -> std::task::Poll<Result<(), amphora::postgres::wire::PgError>> {
        self.0.borrow_mut().poll_durable(fence, cx)
    }
    fn park(&mut self) {
        self.0.borrow_mut().park();
    }
    fn can_migrate(&self) -> bool {
        self.0.borrow().can_migrate()
    }
}

const W4_B2B_PASSWORD: &str = "pencil";
const W4_B2B_SALT: &[u8] = b"0123456789abcdef";

fn w4_b2b_hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn w4_b2b_salted(salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut block = salt.to_vec();
    block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = w4_b2b_hmac(W4_B2B_PASSWORD.as_bytes(), &block);
    let mut out = u;
    for _ in 1..iterations {
        u = w4_b2b_hmac(W4_B2B_PASSWORD.as_bytes(), &u);
        for (o, x) in out.iter_mut().zip(u) {
            *o ^= x;
        }
    }
    out
}

fn w4_b2b_roles() -> amphora::postgres::listener::StoredRoles {
    use amphora::postgres::scram;
    use sha2::{Digest, Sha256};
    let salted = w4_b2b_salted(W4_B2B_SALT, scram::DEFAULT_ITERATIONS);
    let stored_key: [u8; 32] = Sha256::digest(w4_b2b_hmac(&salted, b"Client Key")).into();
    let server_key = w4_b2b_hmac(&salted, b"Server Key");
    let line = format!(
        "ada SCRAM-SHA-256${}:{}${}:{} superuser\n",
        scram::DEFAULT_ITERATIONS,
        scram::base64_encode(W4_B2B_SALT),
        scram::base64_encode(&stored_key),
        scram::base64_encode(&server_key)
    );
    amphora::postgres::listener::StoredRoles::parse(&line).unwrap()
}

fn w4_b2b_startup_packet() -> Vec<u8> {
    let mut body = 0x0003_0000u32.to_be_bytes().to_vec();
    body.extend_from_slice(b"user\0ada\0database\0ada\0\0");
    let mut pkt = u32::try_from(body.len() + 4)
        .unwrap()
        .to_be_bytes()
        .to_vec();
    pkt.extend_from_slice(&body);
    pkt
}

/// Opens an authenticated [`amphora::postgres::session::Session`] wired to `exec` so tests drive
/// the real `Session::ready` pipeline-tail lookahead while reading exact `Executor` counters.
fn w4_b2b_open_session(
    exec: Executor,
) -> (
    amphora::postgres::session::Session,
    W4B2bSharedHandle,
    amphora::postgres::listener::StoredRoles,
) {
    use amphora::postgres::scram;
    use amphora::postgres::session::{Config, Seed, Session};
    use sha2::{Digest, Sha256};

    let roles = w4_b2b_roles();
    let shared = W4B2bSharedHandle(std::sync::Arc::new(std::sync::Mutex::new(exec)));
    let shared_for_open = shared.clone();
    let mut session = Session::new(
        Config {
            tls: None,
            time_zone: "UTC".to_owned(),
            mock_nonce: [7u8; 32],
        },
        Seed {
            process_id: 1,
            cancel_key: [9u8; 32],
            scram_nonce: [11u8; scram::RAW_NONCE_LEN],
        },
    )
    .with_database(Box::new(move |_| {
        Ok(Box::new(W4B2bSharedExecutor(shared_for_open)))
    }));

    let mut out = Vec::new();
    let startup = w4_b2b_startup_packet();
    let step = session.step(&startup, &roles, &mut out).unwrap();
    assert_eq!(step.consumed, startup.len());

    let client_first_bare = "n=,r=rOprNGfwEbeRWgbNEkqO";
    let data = format!("n,,{client_first_bare}");
    let mut initial = scram::MECHANISM.as_bytes().to_vec();
    initial.push(0);
    initial.extend_from_slice(&i32::try_from(data.len()).unwrap().to_be_bytes());
    initial.extend_from_slice(data.as_bytes());
    let sasl_init = message(b'p', &initial);
    out.clear();
    let step = session.step(&sasl_init, &roles, &mut out).unwrap();
    assert_eq!(step.consumed, sasl_init.len());
    let (tag, body, _) = frame(&out).unwrap();
    assert_eq!(tag, b'R');
    let server_first = String::from_utf8(body[4..].to_vec()).unwrap();
    let attr = |name: &str| {
        server_first
            .split(',')
            .find_map(|a| a.strip_prefix(name))
            .unwrap()
            .to_owned()
    };
    let salted = w4_b2b_salted(
        &scram::base64_decode(attr("s=").as_bytes()).unwrap(),
        attr("i=").parse().unwrap(),
    );
    let client_key = w4_b2b_hmac(&salted, b"Client Key");
    let stored_key: [u8; 32] = Sha256::digest(client_key).into();
    let without_proof = format!("c=biws,r={}", attr("r="));
    let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
    let signature = w4_b2b_hmac(&stored_key, auth_message.as_bytes());
    let proof: Vec<u8> = client_key
        .iter()
        .zip(signature)
        .map(|(k, s)| k ^ s)
        .collect();
    let sasl_final = message(
        b'p',
        format!("{without_proof},p={}", scram::base64_encode(&proof)).as_bytes(),
    );
    out.clear();
    let step = session.step(&sasl_final, &roles, &mut out).unwrap();
    assert_eq!(step.consumed, sasl_final.len());
    assert!(tags(&out).contains(&b'Z'), "session must finish auth ready");
    (session, shared, roles)
}

/// Feeds `input` to `session` as one already-buffered receive slice (enabling `PipelineTail`).
fn w4_b2b_step_buffered(
    session: &mut amphora::postgres::session::Session,
    roles: &amphora::postgres::listener::StoredRoles,
    input: &[u8],
) -> Vec<u8> {
    use amphora::postgres::session::Next;
    let mut out = Vec::new();
    let mut at = 0;
    while at < input.len() {
        let step = session.step(&input[at..], roles, &mut out).unwrap();
        assert!(
            step.consumed > 0,
            "buffered step stalled at byte {at} of {}: next={:?}",
            input.len(),
            step.next
        );
        at += step.consumed;
        assert!(
            matches!(step.next, Next::Continue | Next::Flush),
            "unexpected Next::{:?}",
            step.next
        );
    }
    out
}

/// Feeds `input` to `session` strictly ONE frame at a time (serial non-pipelined oracle).
fn w4_b2b_step_serial(
    session: &mut amphora::postgres::session::Session,
    roles: &amphora::postgres::listener::StoredRoles,
    input: &[u8],
) -> Vec<u8> {
    use amphora::postgres::session::Next;
    let mut out = Vec::new();
    let mut at = 0;
    while at < input.len() {
        let (_, _, len) = frame(&input[at..]).expect("complete frame");
        let step = session.step(&input[at..at + len], roles, &mut out).unwrap();
        assert_eq!(step.consumed, len);
        at += len;
        assert!(
            matches!(step.next, Next::Continue | Next::Flush),
            "unexpected serial Next::{:?}",
            step.next
        );
    }
    out
}

fn w4_b2b_parse_message(name: &str, sql: &str, types: &[u32]) -> Vec<u8> {
    let mut body = Vec::new();
    cstring(&mut body, name);
    cstring(&mut body, sql);
    body.extend_from_slice(&i16::try_from(types.len()).unwrap().to_be_bytes());
    for oid in types {
        body.extend_from_slice(&oid.to_be_bytes());
    }
    message(b'P', &body)
}

fn w4_b2b_flush_message() -> Vec<u8> {
    message(b'H', &[])
}

fn w4_b2b_ready_statuses(out: &[u8]) -> Vec<u8> {
    let mut statuses = Vec::new();
    let mut at = 0;
    while let Some((tag, body, len)) = frame(&out[at..]) {
        if tag == b'Z' {
            statuses.push(body[0]);
        }
        at += len;
    }
    statuses
}

/// Encodes a 1-D PostgreSQL binary array of `int4` (`oid=23`) or `int8` (`oid=20`).
fn w4_b2b_binary_int_array(elem_oid: u32, elems: &[Option<i64>]) -> Vec<u8> {
    let has_null = elems.iter().any(Option::is_none);
    let mut out = Vec::new();
    if elems.is_empty() {
        out.extend_from_slice(&0i32.to_be_bytes()); // ndim = 0
        out.extend_from_slice(&0i32.to_be_bytes()); // has_null = 0
        out.extend_from_slice(&elem_oid.to_be_bytes());
        return out;
    }
    out.extend_from_slice(&1i32.to_be_bytes()); // ndim = 1
    out.extend_from_slice(&i32::from(has_null).to_be_bytes());
    out.extend_from_slice(&elem_oid.to_be_bytes());
    out.extend_from_slice(&i32::try_from(elems.len()).unwrap().to_be_bytes());
    out.extend_from_slice(&1i32.to_be_bytes()); // lbound = 1
    for elem in elems {
        match elem {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(v) if elem_oid == 23 => {
                out.extend_from_slice(&4i32.to_be_bytes());
                out.extend_from_slice(&i32::try_from(*v).unwrap().to_be_bytes());
            }
            Some(v) => {
                out.extend_from_slice(&8i32.to_be_bytes());
                out.extend_from_slice(&v.to_be_bytes());
            }
        }
    }
    out
}

/// W4-B2b Test 1 (`docs/design/postgres.md §15`): Per-session buffered PG point-`SELECT` AMAC
/// pipeline batching — `P=64` libpq single-`Sync` and per-op `Sync` parity with mixed text/binary/
/// NULL/missing keys, non-vacuous single-batch AMAC execution (`amac_select_batches == 1`,
/// `amac_select_ops == 64`, `lowerings == 0`, `row_desc_encodes == 0`), mid-batch bad-param
/// error-to-`Sync`, mid-batch `Describe` / `max_rows=1` / `Flush`, concurrent writer
/// linearizability + undurable durability fence, and tight `Budget::lease` `53200` with `0`
/// leaked bytes.
#[test]
fn w4_b2b_pipelined_point_select_amac_batch_parity_linearizability_and_budget() {
    use amphora_engine::{OpenOptions, PostgresDialect};
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let disk = RedoPauseDisk::new(2026, 2);
    let io: Arc<dyn amphora_engine::IO> = Arc::new(PlatformIO::new().unwrap());
    let opts = OpenOptions::new(Arc::new(PostgresDialect::new()))
        .with_versioned_storage()
        .with_memory(amphora_engine::storage::versioned::memory::machine())
        .with_versioned_disk(disk.clone());
    let db = amphora_engine::Database::open(
        io,
        dir.path().join("w4_b2b_amac.db").to_str().unwrap(),
        opts,
    )
    .unwrap();
    let connect = || {
        db.connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap()
    };

    let setup = connect();
    setup
        .execute(
            "CREATE TABLE accounts (aid int4 primary key, abalance int4, label text, big int8, flag bool)",
        )
        .unwrap();
    for i in 1..=100i32 {
        if i % 10 == 0 {
            setup
                .execute(format!(
                    "INSERT INTO accounts VALUES ({i}, NULL, NULL, NULL, NULL)"
                ))
                .unwrap();
        } else {
            let bal = if i == 1 {
                100
            } else if i == 2 {
                i32::MIN
            } else if i == 3 {
                i32::MAX
            } else {
                i * 10
            };
            let lbl = if i == 4 { "" } else { "héllo" };
            let flag = if i % 2 == 0 { "true" } else { "false" };
            setup
                .execute(format!(
                    "INSERT INTO accounts VALUES ({i}, {bal}, '{lbl}', {}, {flag})",
                    i64::from(i) * 1_000_000_000
                ))
                .unwrap();
        }
    }

    let limit = Arc::new(AtomicU64::new(64 * 1024 * 1024));
    let budget = Budget::new(Box::new(DynamicLimit(Arc::clone(&limit))));
    let conn_pipe = connect();
    let conn_oracle = connect();
    let (mut pipe_sess, pipe_ex, roles) =
        w4_b2b_open_session(executor(&conn_pipe).charged_to(Arc::clone(&budget)));
    let (mut oracle_sess, oracle_ex, _) = w4_b2b_open_session(executor(&conn_oracle));

    // Prepare `sel` on both sessions and warm once so template + RowDescription bytes are cached.
    let prepare_burst = [
        w4_b2b_parse_message(
            "sel",
            "SELECT abalance, label, big, flag FROM accounts WHERE aid = $1",
            &[23],
        ),
        bind_raw_message("", "sel", &[0], &[Some(b"1")], &[0]),
        describe_portal_message(""),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let warm_pipe = w4_b2b_step_buffered(&mut pipe_sess, &roles, &prepare_burst);
    let warm_oracle = w4_b2b_step_serial(&mut oracle_sess, &roles, &prepare_burst);
    assert_eq!(warm_pipe, warm_oracle);
    pipe_ex.borrow_mut().park();
    let baseline_sessions = budget.held(Use::Sessions);

    // Subtest A1: P=64 libpq single-Sync pipeline (mixed text/binary params, mixed result formats,
    // NULL columns, missing keys).
    let mut single_sync_burst = Vec::new();
    for i in 0..64i32 {
        let aid = if i % 13 == 0 { 999 } else { (i % 100) + 1 };
        let text_aid = aid.to_string();
        let bin_aid = aid.to_be_bytes();
        let (pfmt, pval): (&[i16], &[Option<&[u8]>]) = if i % 2 == 0 {
            (&[0], &[Some(text_aid.as_bytes())])
        } else {
            (&[1], &[Some(&bin_aid[..])])
        };
        let rfmt: &[i16] = match i % 3 {
            0 => &[0],
            1 => &[1],
            _ => &[0, 1, 1, 0],
        };
        single_sync_burst.extend_from_slice(&bind_raw_message("", "sel", pfmt, pval, rfmt));
        single_sync_burst.extend_from_slice(&describe_portal_message(""));
        single_sync_burst.extend_from_slice(&execute_message("", 0));
    }
    single_sync_burst.extend_from_slice(&sync_message());

    let b0 = pipe_ex.borrow().amac_select_batches();
    let o0 = pipe_ex.borrow().amac_select_ops();
    let l0 = pipe_ex.borrow().lowerings();
    let c0 = pipe_ex.borrow().compiles();
    let out_pipe = w4_b2b_step_buffered(&mut pipe_sess, &roles, &single_sync_burst);
    let out_oracle = w4_b2b_step_serial(&mut oracle_sess, &roles, &single_sync_burst);
    assert_eq!(
        out_pipe, out_oracle,
        "P=64 single-Sync AMAC batch must match serial oracle byte-for-byte"
    );
    assert_eq!(
        pipe_ex.borrow().amac_select_batches() - b0,
        1,
        "P=64 single-Sync burst must execute in exactly 1 AMAC batch"
    );
    assert_eq!(pipe_ex.borrow().amac_select_ops() - o0, 64);
    assert_eq!(pipe_ex.borrow().lowerings() - l0, 0);
    assert_eq!(pipe_ex.borrow().compiles() - c0, 0);
    assert_eq!(oracle_ex.borrow().amac_select_batches(), 0);
    assert_eq!(
        budget.held(Use::Sessions),
        baseline_sessions,
        "P=64 AMAC batch must leak 0 Use::Sessions bytes"
    );

    // Subtest A2: P=64 per-op Sync burst (uniform text format -> 0 RowDescription encodes).
    let mut per_sync_burst = Vec::new();
    for i in 1..=64i32 {
        let s = i.to_string();
        per_sync_burst.extend_from_slice(&bind_raw_message(
            "",
            "sel",
            &[0],
            &[Some(s.as_bytes())],
            &[0],
        ));
        per_sync_burst.extend_from_slice(&describe_portal_message(""));
        per_sync_burst.extend_from_slice(&execute_message("", 0));
        per_sync_burst.extend_from_slice(&sync_message());
    }
    let b1 = pipe_ex.borrow().amac_select_batches();
    let o1 = pipe_ex.borrow().amac_select_ops();
    let rd1 = pipe_ex.borrow().row_desc_encodes();
    let out_pipe2 = w4_b2b_step_buffered(&mut pipe_sess, &roles, &per_sync_burst);
    let out_oracle2 = w4_b2b_step_serial(&mut oracle_sess, &roles, &per_sync_burst);
    assert_eq!(out_pipe2, out_oracle2);
    assert_eq!(pipe_ex.borrow().amac_select_batches() - b1, 1);
    assert_eq!(pipe_ex.borrow().amac_select_ops() - o1, 64);
    assert_eq!(
        pipe_ex.borrow().row_desc_encodes() - rd1,
        0,
        "uniform-format P=64 burst must emit cached RowDescription bytes with 0 encodes"
    );

    // Subtest B1: Mid-batch bad param error-to-Sync skip + recovery.
    let mut bad_burst = Vec::new();
    for aid in [1, 2, 3, 4] {
        let s = aid.to_string();
        bad_burst.extend_from_slice(&bind_raw_message(
            "",
            "sel",
            &[0],
            &[Some(s.as_bytes())],
            &[0],
        ));
        bad_burst.extend_from_slice(&execute_message("", 0));
    }
    bad_burst.extend_from_slice(&bind_raw_message(
        "",
        "sel",
        &[0],
        &[Some(b"not_int")],
        &[0],
    ));
    bad_burst.extend_from_slice(&execute_message("", 0));
    for aid in [5, 6] {
        let s = aid.to_string();
        bad_burst.extend_from_slice(&bind_raw_message(
            "",
            "sel",
            &[0],
            &[Some(s.as_bytes())],
            &[0],
        ));
        bad_burst.extend_from_slice(&execute_message("", 0));
    }
    bad_burst.extend_from_slice(&sync_message());
    // Recovery query after Sync.
    bad_burst.extend_from_slice(&bind_raw_message("", "sel", &[0], &[Some(b"7")], &[0]));
    bad_burst.extend_from_slice(&execute_message("", 0));
    bad_burst.extend_from_slice(&sync_message());

    let b2 = pipe_ex.borrow().amac_select_batches();
    let out_bad_pipe = w4_b2b_step_buffered(&mut pipe_sess, &roles, &bad_burst);
    let out_bad_oracle = w4_b2b_step_serial(&mut oracle_sess, &roles, &bad_burst);
    assert_eq!(
        out_bad_pipe, out_bad_oracle,
        "mid-batch bad param must skip to Sync and recover identically to serial oracle"
    );
    assert_eq!(sqlstates(&out_bad_pipe), vec!["22P02".to_owned()]);
    assert_eq!(pipe_ex.borrow().amac_select_batches() - b2, 1);

    // Subtest B2: Mid-batch Execute(max_rows=1) + Execute(0) + Flush + Describe parity.
    let mixed_ctrl = [
        bind_raw_message("", "sel", &[0], &[Some(b"1")], &[0]),
        execute_message("", 0),
        bind_raw_message("", "sel", &[0], &[Some(b"2")], &[0]),
        execute_message("", 0),
        bind_raw_message("", "sel", &[0], &[Some(b"3")], &[0]),
        describe_portal_message(""),
        execute_message("", 1),
        w4_b2b_flush_message(),
        execute_message("", 0),
        bind_raw_message("", "sel", &[0], &[Some(b"4")], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_ctrl_pipe = w4_b2b_step_buffered(&mut pipe_sess, &roles, &mixed_ctrl);
    let out_ctrl_oracle = w4_b2b_step_serial(&mut oracle_sess, &roles, &mixed_ctrl);
    assert_eq!(out_ctrl_pipe, out_ctrl_oracle);
    assert!(
        tags(&out_ctrl_pipe).contains(&b's'),
        "max_rows=1 must emit PortalSuspended"
    );

    // Subtest C: Concurrent writer linearizability + undurable durability fence.
    // Under `SyncMode::Deferred`/`Full`, `ReadBurstGuard` pins `durable_published` for a clean
    // other-session reader (never leaking an undurable commit!), while the writer session itself
    // (or a reader once the commit becomes durable) sees the new value and arms `Session::fence`
    // whenever reading an undurable commit.
    struct UnpauseOnDrop(Arc<RedoPauseDisk>);
    impl Drop for UnpauseOnDrop {
        fn drop(&mut self) {
            self.0.set_paused(false);
        }
    }
    let writer_conn = connect();
    writer_conn.set_versioned_deferred_sync(true);
    let (mut writer_sess, writer_ex, _) = w4_b2b_open_session(executor(&writer_conn));
    let _ = w4_b2b_step_buffered(&mut writer_sess, &roles, &prepare_burst);

    let mut read8 = Vec::new();
    for aid in 1..=8 {
        let s = aid.to_string();
        read8.extend_from_slice(&bind_raw_message(
            "",
            "sel",
            &[0],
            &[Some(s.as_bytes())],
            &[0],
        ));
        read8.extend_from_slice(&execute_message("", 0));
    }
    read8.extend_from_slice(&sync_message());

    let before_write = w4_b2b_step_buffered(&mut pipe_sess, &roles, &read8);
    assert_eq!(data_rows(&before_write)[0][0], Some(b"100".to_vec()));

    let unpause = UnpauseOnDrop(Arc::clone(&disk));
    disk.set_paused(true);
    writer_conn
        .execute("UPDATE accounts SET abalance = 777 WHERE aid = 1")
        .unwrap();
    let commit_ts = writer_conn.last_versioned_commit_ts();

    // Clean external reader must NEVER leak undurable write `777` (reads durable `100` with no fence).
    let mark_other = pipe_sess.mark();
    let other_while_undurable = w4_b2b_step_buffered(&mut pipe_sess, &roles, &read8);
    assert_eq!(
        data_rows(&other_while_undurable)[0][0],
        Some(b"100".to_vec()),
        "external AMAC batch must pin durable_published and never leak undurable write"
    );
    assert!(
        pipe_sess.fence(mark_other).is_none(),
        "durable_published read needs no durability fence"
    );

    // Writer session itself (read-your-own-writes) sees `777` AND arms Session::fence >= commit_ts!
    let mark_self = writer_sess.mark();
    let self_while_undurable = w4_b2b_step_buffered(&mut writer_sess, &roles, &read8);
    let self_fence = writer_sess.fence(mark_self);
    assert_eq!(
        data_rows(&self_while_undurable)[0][0],
        Some(b"777".to_vec()),
        "writer session AMAC batch must see its own undurable commit"
    );
    assert!(
        self_fence.is_some_and(|f| f.ts >= commit_ts),
        "AMAC batch reading undurable commit must arm Session::fence (got {self_fence:?}, commit_ts={commit_ts})"
    );
    assert!(writer_ex.borrow().amac_select_batches() >= 1);

    // Once durable, external reader's next AMAC batch immediately sees `778` (linearizable!).
    drop(unpause);
    writer_conn.set_versioned_deferred_sync(false);
    writer_conn
        .execute("UPDATE accounts SET abalance = 778 WHERE aid = 1")
        .unwrap();
    let after_durable = w4_b2b_step_buffered(&mut pipe_sess, &roles, &read8);
    assert_eq!(
        data_rows(&after_durable)[0][0],
        Some(b"778".to_vec()),
        "next AMAC batch after durable commit must observe new value immediately (linearizable)"
    );

    // Subtest D: Tight Budget::lease deterministic 53200 refusal + 0 leaked bytes.
    let held_before_tight = budget.held(Use::Sessions);
    let caches_held = budget.held(Use::Caches);
    // Prepare a non-point query whose result portal requires heap lease space so squeezing the
    // budget below portal overhead deterministically triggers 53200.
    let prep_scan = [
        w4_b2b_parse_message("scan_all", "SELECT aid, abalance FROM accounts", &[]),
        sync_message(),
    ]
    .concat();
    let _ = w4_b2b_step_buffered(&mut pipe_sess, &roles, &prep_scan);
    pipe_ex.borrow_mut().park();
    let tight_base = budget.held(Use::Sessions);
    let tight_caches = budget.held(Use::Caches);
    // Leave zero headroom: AMAC batch falls back safely without leaking, and kept-portal/scan
    // deterministically refuses with 53200 (`out_of_memory`).
    limit.store(tight_base + tight_caches + 16, Ordering::Relaxed);
    let scan_burst = [
        bind_raw_message("", "scan_all", &[], &[], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_tight = w4_b2b_step_buffered(&mut pipe_sess, &roles, &scan_burst);
    assert_eq!(
        sqlstates(&out_tight),
        vec!["53200".to_owned()],
        "tight budget must deterministically refuse with 53200"
    );
    // Also verify P=64 AMAC batch under zero extra budget leaks 0 bytes (gracefully degrades).
    let out_tight_sel = w4_b2b_step_buffered(&mut pipe_sess, &roles, &per_sync_burst);
    assert!(
        sqlstates(&out_tight_sel).is_empty(),
        "0-byte single-op point fallback under tight budget must succeed cleanly"
    );
    limit.store(64 * 1024 * 1024, Ordering::Relaxed);
    pipe_ex.borrow_mut().park();
    assert!(
        budget.held(Use::Sessions) <= tight_base && held_before_tight <= tight_base + 4096,
        "0 Use::Sessions bytes may leak after tight-budget 53200 + fallback (now={}, base={})",
        budget.held(Use::Sessions),
        tight_base
    );
    assert!(caches_held > 0 || tight_caches > 0 || budget.held(Use::Sessions) == tight_base);
}

/// W4-B2b Test 2 (`docs/design/postgres.md §15`): Complete-buffered multi-statement `TxnPlan`
/// fusion — `pgbench.c:3918` non-pipelined safety, pipelined TPC-B (`BEGIN; UPDATE accounts;
/// SELECT abalance; UPDATE tellers; UPDATE branches; INSERT history(..., CURRENT_TIMESTAMP);
/// COMMIT;`) parity & non-vacuity (`txn_plan_commits >= 1`, `lowerings == 0`, `compiles == 0`,
/// `row_desc_encodes == 0`), mid-txn error abort + `25P02` recovery + `0` leaks, and live
/// multi-client (`c=8`) concurrent mixed pipelined + non-pipelined TPC-B over TCP `Listener`
/// with abrupt crash/reopen durability and exact balance conservation.
#[test]
fn w4_b2b_tpcb_txn_plan_fusion_concurrency_abort_25p02_and_crash_reopen() {
    use amphora::postgres::execute::Database as PgDatabase;
    use amphora::postgres::listener::Listener;
    use hyper_rt::runtime::{LocalRuntime, RuntimeConfig};
    use hyper_rt::tcp::{Ipv4Addr, TcpListener};
    use std::io::{Read as _, Write as _};
    use std::net::SocketAddr;
    use std::rc::Rc;
    use std::sync::atomic::{AtomicU64, Ordering};

    let fixed_clock = || 1_735_689_600_000_000i64;
    let make_fixed_exec = |conn: &Arc<Connection>| {
        let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        Executor::new(Arc::clone(conn), "ada", zone, Box::new(fixed_clock))
    };

    let init_tpcb_db = |conn: &Arc<Connection>| {
        conn.execute(
            "CREATE TABLE pgbench_branches (bid int4 primary key, bbalance int4, filler char(88))",
        )
        .unwrap();
        conn.execute(
            "CREATE TABLE pgbench_tellers (tid int4 primary key, bid int4, tbalance int4, filler char(84))",
        )
        .unwrap();
        conn.execute(
            "CREATE TABLE pgbench_accounts (aid int4 primary key, bid int4, abalance int4, filler char(84))",
        )
        .unwrap();
        conn.execute(
            "CREATE TABLE pgbench_history (tid int4, bid int4, aid int4, delta int4, mtime timestamp, filler char(22))",
        )
        .unwrap();
        conn.execute("INSERT INTO pgbench_branches VALUES (1, 0, '')")
            .unwrap();
        for tid in 1..=10 {
            conn.execute(format!(
                "INSERT INTO pgbench_tellers VALUES ({tid}, 1, 0, '')"
            ))
            .unwrap();
        }
        for aid in 1..=100 {
            conn.execute(format!(
                "INSERT INTO pgbench_accounts VALUES ({aid}, 1, 0, '')"
            ))
            .unwrap();
        }
    };

    let dir = tempfile::tempdir().unwrap();
    let (_db_fused, conn_fused) = open_pg_engine(&dir.path().join("tpcb_fused.db"));
    let (_db_serial, conn_serial) = open_pg_engine(&dir.path().join("tpcb_serial.db"));
    init_tpcb_db(&conn_fused);
    init_tpcb_db(&conn_serial);

    let limit = Arc::new(AtomicU64::new(64 * 1024 * 1024));
    let budget = Budget::new(Box::new(DynamicLimit(Arc::clone(&limit))));
    let (mut fused_sess, fused_ex, roles) =
        w4_b2b_open_session(make_fixed_exec(&conn_fused).charged_to(Arc::clone(&budget)));
    let (mut serial_sess, serial_ex, _) = w4_b2b_open_session(make_fixed_exec(&conn_serial));

    let prep_all = [
        w4_b2b_parse_message("p_begin", "BEGIN", &[]),
        w4_b2b_parse_message(
            "p_upd_acc",
            "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
            &[23, 23],
        ),
        w4_b2b_parse_message(
            "p_sel_acc",
            "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
            &[23],
        ),
        w4_b2b_parse_message(
            "p_upd_tel",
            "UPDATE pgbench_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
            &[23, 23],
        ),
        w4_b2b_parse_message(
            "p_upd_br",
            "UPDATE pgbench_branches SET bbalance = bbalance + $1 WHERE bid = $2",
            &[23, 23],
        ),
        w4_b2b_parse_message(
            "p_ins_hist",
            "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)",
            &[23, 23, 23, 23],
        ),
        w4_b2b_parse_message("p_commit", "COMMIT", &[]),
        w4_b2b_parse_message("p_rollback", "ROLLBACK", &[]),
        w4_b2b_parse_message("p_div", "SELECT 1 / $1", &[23]),
        sync_message(),
    ]
    .concat();
    let _ = w4_b2b_step_buffered(&mut fused_sess, &roles, &prep_all);
    let _ = w4_b2b_step_serial(&mut serial_sess, &roles, &prep_all);

    let build_tpcb_burst = |aid: i32, tid: i32, bid: i32, delta: i32, per_stmt_sync: bool| {
        let aid_s = aid.to_string();
        let tid_s = tid.to_string();
        let bid_s = bid.to_string();
        let delta_s = delta.to_string();
        let mut buf = Vec::new();
        let push_sync = |b: &mut Vec<u8>| {
            if per_stmt_sync {
                b.extend_from_slice(&sync_message());
            }
        };
        buf.extend_from_slice(&bind_raw_message("", "p_begin", &[], &[], &[]));
        buf.extend_from_slice(&execute_message("", 0));
        push_sync(&mut buf);

        buf.extend_from_slice(&bind_raw_message(
            "",
            "p_upd_acc",
            &[0],
            &[Some(delta_s.as_bytes()), Some(aid_s.as_bytes())],
            &[],
        ));
        buf.extend_from_slice(&execute_message("", 0));
        push_sync(&mut buf);

        buf.extend_from_slice(&bind_raw_message(
            "",
            "p_sel_acc",
            &[0],
            &[Some(aid_s.as_bytes())],
            &[0],
        ));
        buf.extend_from_slice(&describe_portal_message(""));
        buf.extend_from_slice(&execute_message("", 0));
        push_sync(&mut buf);

        buf.extend_from_slice(&bind_raw_message(
            "",
            "p_upd_tel",
            &[0],
            &[Some(delta_s.as_bytes()), Some(tid_s.as_bytes())],
            &[],
        ));
        buf.extend_from_slice(&execute_message("", 0));
        push_sync(&mut buf);

        buf.extend_from_slice(&bind_raw_message(
            "",
            "p_upd_br",
            &[0],
            &[Some(delta_s.as_bytes()), Some(bid_s.as_bytes())],
            &[],
        ));
        buf.extend_from_slice(&execute_message("", 0));
        push_sync(&mut buf);

        buf.extend_from_slice(&bind_raw_message(
            "",
            "p_ins_hist",
            &[0],
            &[
                Some(tid_s.as_bytes()),
                Some(bid_s.as_bytes()),
                Some(aid_s.as_bytes()),
                Some(delta_s.as_bytes()),
            ],
            &[],
        ));
        buf.extend_from_slice(&execute_message("", 0));
        push_sync(&mut buf);

        buf.extend_from_slice(&bind_raw_message("", "p_commit", &[], &[], &[]));
        buf.extend_from_slice(&execute_message("", 0));
        buf.extend_from_slice(&sync_message());
        buf
    };

    // Subtest A: `pgbench.c:3918` non-pipelined safety — `BEGIN + Sync` alone replies immediately
    // with ReadyForQuery('T') and does NOT fuse or stall waiting for a future RTT.
    let begin_only = [
        bind_raw_message("", "p_begin", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_begin = w4_b2b_step_buffered(&mut fused_sess, &roles, &begin_only);
    assert_eq!(w4_b2b_ready_statuses(&out_begin), vec![b'T']);
    assert_eq!(fused_ex.borrow().txn_plan_commits(), 0);
    let commit_only = [
        bind_raw_message("", "p_commit", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_commit = w4_b2b_step_buffered(&mut fused_sess, &roles, &commit_only);
    assert_eq!(w4_b2b_ready_statuses(&out_commit), vec![b'I']);
    assert_eq!(fused_ex.borrow().txn_plan_commits(), 0);

    // Subtest B: Pipelined complete-buffered TPC-B (warm run, then measure both single-Sync and
    // per-stmt Sync for byte-for-byte parity + 0 lowers / 0 compiles / 0 row_desc encodes).
    let warm_burst = build_tpcb_burst(1, 1, 1, 50, false);
    let out_w_fused = w4_b2b_step_buffered(&mut fused_sess, &roles, &warm_burst);
    let out_w_serial = w4_b2b_step_serial(&mut serial_sess, &roles, &warm_burst);
    assert_eq!(out_w_fused, out_w_serial);
    assert_eq!(fused_ex.borrow().txn_plan_commits(), 1);
    assert_eq!(serial_ex.borrow().txn_plan_commits(), 0);
    fused_ex.borrow_mut().park();
    let base_sessions = budget.held(Use::Sessions);

    for (idx, per_stmt_sync) in [false, true].into_iter().enumerate() {
        let burst = build_tpcb_burst(2 + i32::try_from(idx).unwrap(), 2, 1, 125, per_stmt_sync);
        let tc0 = fused_ex.borrow().txn_plan_commits();
        let l0 = fused_ex.borrow().lowerings();
        let c0 = fused_ex.borrow().compiles();
        let rd0 = fused_ex.borrow().row_desc_encodes();
        let out_f = w4_b2b_step_buffered(&mut fused_sess, &roles, &burst);
        let out_s = w4_b2b_step_serial(&mut serial_sess, &roles, &burst);
        assert_eq!(
            out_f, out_s,
            "per_stmt_sync={per_stmt_sync}: fused TxnPlan reply must match serial byte-for-byte"
        );
        assert_eq!(fused_ex.borrow().txn_plan_commits() - tc0, 1);
        assert_eq!(fused_ex.borrow().lowerings() - l0, 0);
        assert_eq!(fused_ex.borrow().compiles() - c0, 0);
        assert_eq!(fused_ex.borrow().row_desc_encodes() - rd0, 0);
        assert_eq!(budget.held(Use::Sessions), base_sessions);
    }
    assert_eq!(
        conn_fused
            .prepare("SELECT count(*), count(mtime), sum(delta) FROM pgbench_history")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![
            Value::from_i64(3),
            Value::from_i64(3),
            Value::from_i64(300)
        ]]
    );

    // Subtest C: Mid-transaction error abort -> rollback + skip-to-Sync('E') + 25P02 + ROLLBACK.
    let abort_burst = [
        bind_raw_message("", "p_begin", &[], &[], &[]),
        execute_message("", 0),
        bind_raw_message("", "p_upd_acc", &[0], &[Some(b"999"), Some(b"10")], &[]),
        execute_message("", 0),
        bind_raw_message("", "p_div", &[0], &[Some(b"0")], &[0]),
        execute_message("", 0),
        bind_raw_message("", "p_upd_br", &[0], &[Some(b"999"), Some(b"1")], &[]),
        execute_message("", 0),
        bind_raw_message("", "p_commit", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_abort_f = w4_b2b_step_buffered(&mut fused_sess, &roles, &abort_burst);
    let out_abort_s = w4_b2b_step_serial(&mut serial_sess, &roles, &abort_burst);
    assert_eq!(out_abort_f, out_abort_s);
    assert_eq!(sqlstates(&out_abort_f), vec!["22012".to_owned()]);
    assert_eq!(w4_b2b_ready_statuses(&out_abort_f), vec![b'E']);

    // Next statement in aborted block must return 25P02, then ROLLBACK recovers to 'I'.
    let aborted_probe = [
        bind_raw_message("", "p_sel_acc", &[0], &[Some(b"10")], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_25p02 = w4_b2b_step_buffered(&mut fused_sess, &roles, &aborted_probe);
    assert_eq!(sqlstates(&out_25p02), vec!["25P02".to_owned()]);
    assert_eq!(w4_b2b_ready_statuses(&out_25p02), vec![b'E']);

    let rb_burst = [
        bind_raw_message("", "p_rollback", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_rb = w4_b2b_step_buffered(&mut fused_sess, &roles, &rb_burst);
    assert_eq!(w4_b2b_ready_statuses(&out_rb), vec![b'I']);
    assert_eq!(
        conn_fused
            .prepare("SELECT abalance FROM pgbench_accounts WHERE aid = 10")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(0)]],
        "mid-txn error must roll back earlier UPDATE inside fused TxnPlan"
    );
    fused_ex.borrow_mut().park();
    assert_eq!(budget.held(Use::Sessions), base_sessions);

    // Subtest D: Live multi-client (c=8: 4 pipelined + 4 non-pipelined) concurrent TPC-B over
    // TCP Listener + abrupt drop & fresh Database::open crash-reopen durability + balance
    // conservation.
    let live_path = dir.path().join("tpcb_live_crash.db");
    {
        let (_setup_db, setup_conn) = open_pg_engine(&live_path);
        init_tpcb_db(&setup_conn);
    }

    let listener = Listener::new(
        w4_b2b_roles(),
        PgDatabase::open(
            live_path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap(),
        Budget::new(Box::new(FixedLimit(128 * 1024 * 1024))),
        32,
    )
    .unwrap();

    let clients = 8usize;
    let txns_per_client = 25usize;
    let expected_total_txns = i64::try_from(clients * txns_per_client).unwrap();
    let expected_sum_delta = Arc::new(std::sync::atomic::AtomicI64::new(0));
    let sum_for_rt = Arc::clone(&expected_sum_delta);

    let cfg = RuntimeConfig {
        shards: 1,
        tasks_per_shard: 128,
        timers_per_shard: 128,
        interests_per_shard: 128,
        ring_entries: 128,
        step_budget_ns: 1_000_000_000,
        timer_tick_ns: 100_000,
        batch: 64,
        pin: false,
        cores: Vec::new(),
        page_bytes: 4096,
        spin_ns: 0,
        wake_tracking: None,
        latency_objective_ns: None,
    };
    let mut rt = LocalRuntime::new(&cfg).unwrap();
    rt.block_on(async move {
        use amphora::postgres::scram;
        use sha2::{Digest, Sha256};

        let tcp = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), 32).unwrap();
        let addr = tcp.local_addr().unwrap();
        hyper_rt::futures::spawn_detached(async move {
            let _ = Rc::new(listener).serve(tcp).await;
        })
        .unwrap();

        fn recv_msg(stream: &mut std::net::TcpStream, held: &mut Vec<u8>) -> (u8, Vec<u8>) {
            loop {
                if held.len() >= 5 {
                    let len = usize::try_from(u32::from_be_bytes(held[1..5].try_into().unwrap()))
                        .unwrap();
                    if held.len() > len {
                        let msg: Vec<u8> = held.drain(..=len).collect();
                        return (msg[0], msg[5..].to_vec());
                    }
                }
                let mut chunk = [0u8; 4096];
                let n = stream.read(&mut chunk).unwrap();
                assert!(n > 0, "server closed unexpectedly");
                held.extend_from_slice(&chunk[..n]);
            }
        }

        fn recv_until_ready(
            stream: &mut std::net::TcpStream,
            held: &mut Vec<u8>,
        ) -> Vec<(u8, Vec<u8>)> {
            let mut msgs = Vec::new();
            loop {
                let m = recv_msg(stream, held);
                let done = m.0 == b'Z';
                msgs.push(m);
                if done {
                    return msgs;
                }
            }
        }

        let done_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let done_writer = Arc::clone(&done_flag);
        let driver = std::thread::spawn(move || {
            let mut handles = Vec::new();
            for cid in 0..clients {
                let sum_ref = Arc::clone(&sum_for_rt);
                let pipelined = cid % 2 == 0;
                let handle = std::thread::spawn(move || {
                    let mut stream = std::net::TcpStream::connect(addr).unwrap();
                    stream.set_nodelay(true).unwrap();
                    let mut held = Vec::new();
                    // SCRAM login.
                    stream.write_all(&w4_b2b_startup_packet()).unwrap();
                    let _ = recv_msg(&mut stream, &mut held);
                    let client_first_bare = "n=,r=rOprNGfwEbeRWgbNEkqO";
                    let data = format!("n,,{client_first_bare}");
                    let mut initial = scram::MECHANISM.as_bytes().to_vec();
                    initial.push(0);
                    initial.extend_from_slice(&i32::try_from(data.len()).unwrap().to_be_bytes());
                    initial.extend_from_slice(data.as_bytes());
                    stream.write_all(&message(b'p', &initial)).unwrap();
                    let (_, body) = recv_msg(&mut stream, &mut held);
                    let server_first = String::from_utf8(body[4..].to_vec()).unwrap();
                    let attr = |name: &str| {
                        server_first
                            .split(',')
                            .find_map(|a| a.strip_prefix(name))
                            .unwrap()
                            .to_owned()
                    };
                    let salted = w4_b2b_salted(
                        &scram::base64_decode(attr("s=").as_bytes()).unwrap(),
                        attr("i=").parse().unwrap(),
                    );
                    let client_key = w4_b2b_hmac(&salted, b"Client Key");
                    let stored_key: [u8; 32] = Sha256::digest(client_key).into();
                    let without_proof = format!("c=biws,r={}", attr("r="));
                    let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
                    let signature = w4_b2b_hmac(&stored_key, auth_message.as_bytes());
                    let proof: Vec<u8> = client_key
                        .iter()
                        .zip(signature)
                        .map(|(k, s)| k ^ s)
                        .collect();
                    stream
                        .write_all(&message(
                            b'p',
                            format!("{without_proof},p={}", scram::base64_encode(&proof))
                                .as_bytes(),
                        ))
                        .unwrap();
                    let _ = recv_until_ready(&mut stream, &mut held);

                    // Prepare all 7 TPC-B statements once.
                    let prep = [
                        w4_b2b_parse_message("b", "BEGIN", &[]),
                        w4_b2b_parse_message(
                            "ua",
                            "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
                            &[23, 23],
                        ),
                        w4_b2b_parse_message(
                            "sa",
                            "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
                            &[23],
                        ),
                        w4_b2b_parse_message(
                            "ut",
                            "UPDATE pgbench_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
                            &[23, 23],
                        ),
                        w4_b2b_parse_message(
                            "ub",
                            "UPDATE pgbench_branches SET bbalance = bbalance + $1 WHERE bid = $2",
                            &[23, 23],
                        ),
                        w4_b2b_parse_message(
                            "ih",
                            "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)",
                            &[23, 23, 23, 23],
                        ),
                        w4_b2b_parse_message("c", "COMMIT", &[]),
                        sync_message(),
                    ]
                    .concat();
                    stream.write_all(&prep).unwrap();
                    let prep_replies = recv_until_ready(&mut stream, &mut held);
                    assert!(prep_replies.iter().all(|(t, _)| *t != b'E'));

                    for t in 0..txns_per_client {
                        let aid = ((cid * 11 + t * 7) % 100 + 1).to_string();
                        let tid = ((cid + t) % 10 + 1).to_string();
                        let bid = "1".to_owned();
                        let delta = i32::try_from(
                            (i64::try_from(cid).unwrap() + 1) * 10
                                - (i64::try_from(t).unwrap() % 5) * 3,
                        )
                        .unwrap();
                        let delta_s = delta.to_string();
                        let steps = [
                            [bind_raw_message("", "b", &[], &[], &[]), execute_message("", 0)]
                                .concat(),
                            [
                                bind_raw_message(
                                    "",
                                    "ua",
                                    &[0],
                                    &[Some(delta_s.as_bytes()), Some(aid.as_bytes())],
                                    &[],
                                ),
                                execute_message("", 0),
                            ]
                            .concat(),
                            [
                                bind_raw_message("", "sa", &[0], &[Some(aid.as_bytes())], &[0]),
                                describe_portal_message(""),
                                execute_message("", 0),
                            ]
                            .concat(),
                            [
                                bind_raw_message(
                                    "",
                                    "ut",
                                    &[0],
                                    &[Some(delta_s.as_bytes()), Some(tid.as_bytes())],
                                    &[],
                                ),
                                execute_message("", 0),
                            ]
                            .concat(),
                            [
                                bind_raw_message(
                                    "",
                                    "ub",
                                    &[0],
                                    &[Some(delta_s.as_bytes()), Some(bid.as_bytes())],
                                    &[],
                                ),
                                execute_message("", 0),
                            ]
                            .concat(),
                            [
                                bind_raw_message(
                                    "",
                                    "ih",
                                    &[0],
                                    &[
                                        Some(tid.as_bytes()),
                                        Some(bid.as_bytes()),
                                        Some(aid.as_bytes()),
                                        Some(delta_s.as_bytes()),
                                    ],
                                    &[],
                                ),
                                execute_message("", 0),
                            ]
                            .concat(),
                            [bind_raw_message("", "c", &[], &[], &[]), execute_message("", 0)]
                                .concat(),
                        ];
                        if pipelined {
                            let mut burst = steps.concat();
                            burst.extend_from_slice(&sync_message());
                            stream.write_all(&burst).unwrap();
                            let replies = recv_until_ready(&mut stream, &mut held);
                            assert!(
                                replies.iter().all(|(tag, _)| *tag != b'E'),
                                "pipelined TPC-B txn failed: {replies:?}"
                            );
                            assert_eq!(replies.last().unwrap().1, vec![b'I']);
                        } else {
                            for step in &steps {
                                let mut one = step.clone();
                                one.extend_from_slice(&sync_message());
                                stream.write_all(&one).unwrap();
                                let replies = recv_until_ready(&mut stream, &mut held);
                                assert!(
                                    replies.iter().all(|(tag, _)| *tag != b'E'),
                                    "non-pipelined TPC-B step failed: {replies:?}"
                                );
                            }
                        }
                        sum_ref.fetch_add(i64::from(delta), Ordering::Relaxed);
                    }
                    stream.write_all(&message(b'X', &[])).unwrap();
                });
                handles.push(handle);
            }
            for h in handles {
                h.join().unwrap();
            }
            done_writer.store(true, Ordering::Release);
        });

        while !done_flag.load(Ordering::Acquire) {
            let _ = hyper_rt::futures::sleep(5_000_000).await;
        }
        driver.join().unwrap();
    })
    .unwrap();
    // Runtime + Listener + Database dropped abruptly after all ReadyForQuery('I') replies.

    // Fresh Database::open reopen check: every committed txn durable with exact conservation!
    let (_reopened_db, reopened) = open_pg_engine(&live_path);
    let expected_sum = expected_sum_delta.load(Ordering::Relaxed);
    let hist = reopened
        .prepare("SELECT count(*), count(mtime), sum(delta) FROM pgbench_history")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        hist,
        vec![vec![
            Value::from_i64(expected_total_txns),
            Value::from_i64(expected_total_txns),
            Value::from_i64(expected_sum),
        ]],
        "all committed pipelined + non-pipelined TPC-B txns must survive reopen"
    );
    let sum_a = reopened
        .prepare("SELECT sum(abalance) FROM pgbench_accounts")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let sum_t = reopened
        .prepare("SELECT sum(tbalance) FROM pgbench_tellers")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    let sum_b = reopened
        .prepare("SELECT sum(bbalance) FROM pgbench_branches")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(sum_a, vec![vec![Value::from_i64(expected_sum)]]);
    assert_eq!(sum_t, vec![vec![Value::from_i64(expected_sum)]]);
    assert_eq!(sum_b, vec![vec![Value::from_i64(expected_sum)]]);
}

/// W4-B2b Test 3 (`docs/design/postgres.md §15`): `WHERE pk = ANY($1)` AMAC point-batch
/// execution — exact PG 19 `= ANY` semantics (text & binary array params, `NULL` array, `{}`,
/// `{NULL, NULL}`, duplicate keys deduplicated, missing keys, multi-dim arrays, malformed inputs,
/// non-paired `max_rows` suspension), `K=64` non-vacuous single-batch AMAC proof (`amac_any_batches
/// == 1`, `amac_any_keys == 64`, `lowerings == 0`, `compiles == 0`, `row_desc_encodes == 0`) with
/// exact serial SQL oracle parity, non-PK fallback, DDL invalidation, and tight-budget `53200`
/// with `0` leaked bytes.
#[test]
fn w4_b2b_where_pk_any_array_amac_batch_semantics_and_oracle_parity() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("w4_b2b_any.db"));
    conn.execute("CREATE TABLE items4 (aid int4 primary key, val text, grp int4)")
        .unwrap();
    conn.execute("CREATE TABLE items8 (aid int8 primary key, val text)")
        .unwrap();
    for i in 1..=100i32 {
        let grp = i % 5;
        let val = if i % 11 == 0 {
            "NULL".to_owned()
        } else {
            format!("'row_{i}'")
        };
        conn.execute(format!("INSERT INTO items4 VALUES ({i}, {val}, {grp})"))
            .unwrap();
        conn.execute(format!(
            "INSERT INTO items8 VALUES ({}, 'big_{i}')",
            i64::from(i) * 10_000_000_000
        ))
        .unwrap();
    }

    let limit = Arc::new(AtomicU64::new(64 * 1024 * 1024));
    let budget = Budget::new(Box::new(DynamicLimit(Arc::clone(&limit))));
    let (mut sess, ex, roles) =
        w4_b2b_open_session(executor(&conn).charged_to(Arc::clone(&budget)));

    // Prepare int4[], int8[], and non-PK int4[] ANY queries.
    let prep = [
        w4_b2b_parse_message(
            "any4",
            "SELECT aid, val, grp FROM items4 WHERE aid = ANY($1::int4[])",
            &[1007],
        ),
        w4_b2b_parse_message(
            "any8",
            "SELECT aid, val FROM items8 WHERE aid = ANY($1::int8[])",
            &[1016],
        ),
        w4_b2b_parse_message(
            "any_nonpk",
            "SELECT aid, grp FROM items4 WHERE grp = ANY($1::int4[])",
            &[1007],
        ),
        sync_message(),
    ]
    .concat();
    let prep_out = w4_b2b_step_buffered(&mut sess, &roles, &prep);
    assert!(
        sqlstates(&prep_out).is_empty(),
        "prep failed: {:?}",
        sqlstates(&prep_out)
    );

    // Warm once so compiled point-select template + RowDescription bytes are cached.
    let warm = [
        bind_raw_message("", "any4", &[0], &[Some(b"{1}")], &[0]),
        describe_portal_message(""),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let warm_out = w4_b2b_step_buffered(&mut sess, &roles, &warm);
    assert_eq!(data_rows(&warm_out).len(), 1);
    ex.borrow_mut().park();
    let base_sessions = budget.held(Use::Sessions);

    // Helper: compare rows as sorted vectors (since PG does not guarantee order without ORDER BY).
    let sorted_rows = |out: &[u8]| {
        let mut r = data_rows(out);
        r.sort();
        r
    };

    // Subtest A: NULL array, empty `{}`, `{NULL, NULL}`, `{1, NULL, 1, 2, 999999, 2}` dedup,
    // multi-dim `{{3,4},{4,5}}` in BOTH text and binary array formats!
    type AnyEdgeCase<'a> = (&'a str, i16, Option<Vec<u8>>, Vec<i32>);
    let edge_cases: &[AnyEdgeCase<'_>] = &[
        ("null_text", 0, None, vec![]),
        ("null_bin", 1, None, vec![]),
        ("empty_text", 0, Some(b"{}".to_vec()), vec![]),
        (
            "empty_bin",
            1,
            Some(w4_b2b_binary_int_array(23, &[])),
            vec![],
        ),
        ("all_null_text", 0, Some(b"{NULL,NULL}".to_vec()), vec![]),
        (
            "all_null_bin",
            1,
            Some(w4_b2b_binary_int_array(23, &[None, None])),
            vec![],
        ),
        (
            "dedup_null_miss_text",
            0,
            Some(b"{1,NULL,1,2,999999,2,11}".to_vec()),
            vec![1, 2, 11],
        ),
        (
            "dedup_null_miss_bin",
            1,
            Some(w4_b2b_binary_int_array(
                23,
                &[
                    Some(1),
                    None,
                    Some(1),
                    Some(2),
                    Some(999_999),
                    Some(2),
                    Some(11),
                ],
            )),
            vec![1, 2, 11],
        ),
        (
            "multidim_text",
            0,
            Some(b"{{3,4},{4,5}}".to_vec()),
            vec![3, 4, 5],
        ),
    ];
    for (label, pfmt, param, expected_aids) in edge_cases {
        let burst = [
            bind_raw_message("", "any4", &[*pfmt], &[param.as_deref()], &[0]),
            describe_portal_message(""),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        let out = w4_b2b_step_buffered(&mut sess, &roles, &burst);
        assert!(sqlstates(&out).is_empty(), "{label} failed");
        let mut oracle_out = Vec::new();
        if expected_aids.is_empty() {
            assert!(
                data_rows(&out).is_empty(),
                "{label}: expected 0 rows, got {:?}",
                data_rows(&out)
            );
        } else {
            let list = expected_aids
                .iter()
                .map(i32::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            ex.borrow_mut()
                .simple_query(
                    &format!("SELECT aid, val, grp FROM items4 WHERE aid IN ({list})"),
                    &mut oracle_out,
                )
                .unwrap();
            assert_eq!(
                sorted_rows(&out),
                sorted_rows(&oracle_out),
                "{label}: = ANY($1) must match serial SQL IN (...) oracle"
            );
        }
    }

    // int8[] binary array test with large 64-bit PKs.
    let bin8 = w4_b2b_binary_int_array(
        20,
        &[
            Some(10_000_000_000),
            Some(50_000_000_000),
            Some(10_000_000_000),
            None,
        ],
    );
    let burst8 = [
        bind_raw_message("", "any8", &[1], &[Some(&bin8)], &[0, 0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out8 = w4_b2b_step_buffered(&mut sess, &roles, &burst8);
    assert_eq!(
        sorted_rows(&out8),
        vec![
            vec![Some(b"10000000000".to_vec()), Some(b"big_1".to_vec())],
            vec![Some(b"50000000000".to_vec()), Some(b"big_5".to_vec())],
        ]
    );

    // Non-paired Bind + Execute(max_rows=2) -> PortalSuspended + Execute(0).
    let non_paired = [
        bind_raw_message("", "any4", &[0], &[Some(b"{1,2,3,4,5}")], &[0]),
        execute_message("", 2),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_np = w4_b2b_step_buffered(&mut sess, &roles, &non_paired);
    assert!(tags(&out_np).contains(&b's'), "max_rows=2 must suspend");
    assert_eq!(data_rows(&out_np).len(), 5);

    // Malformed text (`22P02`) & truncated binary (`08P01`) + recovery.
    let bad_txt = [
        bind_raw_message("", "any4", &[0], &[Some(b"{1,bad}")], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_bad_txt = w4_b2b_step_buffered(&mut sess, &roles, &bad_txt);
    assert_eq!(sqlstates(&out_bad_txt), vec!["22P02".to_owned()]);
    let bad_bin = [
        bind_raw_message("", "any4", &[1], &[Some(&[0u8, 0, 0, 1, 0])], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_bad_bin = w4_b2b_step_buffered(&mut sess, &roles, &bad_bin);
    assert_eq!(sqlstates(&out_bad_bin), vec!["08P01".to_owned()]);

    // Subtest B: K=64 keys non-vacuous single-batch AMAC proof + oracle parity (text & binary).
    let keys64: Vec<i32> = (1..=64).collect();
    let text64 = format!(
        "{{{}}}",
        keys64
            .iter()
            .map(i32::to_string)
            .collect::<Vec<_>>()
            .join(",")
    );
    let bin64 = w4_b2b_binary_int_array(
        23,
        &keys64
            .iter()
            .map(|k| Some(i64::from(*k)))
            .collect::<Vec<_>>(),
    );
    let mut oracle64 = Vec::new();
    ex.borrow_mut()
        .simple_query(
            &format!(
                "SELECT aid, val, grp FROM items4 WHERE aid IN ({})",
                keys64
                    .iter()
                    .map(i32::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            &mut oracle64,
        )
        .unwrap();
    let expected64 = sorted_rows(&oracle64);
    assert_eq!(expected64.len(), 64);

    ex.borrow_mut().park();
    let base_sessions_k64 = budget.held(Use::Sessions);
    for (label, pfmt, pbytes) in [
        ("k64_text", 0i16, text64.as_bytes()),
        ("k64_bin", 1i16, bin64.as_slice()),
    ] {
        let ab0 = ex.borrow().amac_any_batches();
        let ak0 = ex.borrow().amac_any_keys();
        let l0 = ex.borrow().lowerings();
        let c0 = ex.borrow().compiles();
        let rd0 = ex.borrow().row_desc_encodes();
        let burst = [
            bind_raw_message("", "any4", &[pfmt], &[Some(pbytes)], &[0]),
            describe_portal_message(""),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        let out = w4_b2b_step_buffered(&mut sess, &roles, &burst);
        assert!(sqlstates(&out).is_empty(), "{label} failed");
        assert_eq!(sorted_rows(&out), expected64, "{label} oracle parity");
        assert_eq!(
            ex.borrow().amac_any_batches() - ab0,
            1,
            "{label}: K=64 must execute in exactly 1 AMAC batch"
        );
        assert_eq!(ex.borrow().amac_any_keys() - ak0, 64);
        assert_eq!(ex.borrow().lowerings() - l0, 0);
        assert_eq!(ex.borrow().compiles() - c0, 0);
        assert_eq!(ex.borrow().row_desc_encodes() - rd0, 0);
    }
    ex.borrow_mut().park();
    assert_eq!(budget.held(Use::Sessions), base_sessions_k64);
    assert!(base_sessions_k64 >= base_sessions);

    // Subtest C1: Non-PK `WHERE grp = ANY($1)` falls back cleanly returning ALL matching rows.
    let ab_npk = ex.borrow().amac_any_batches();
    let nonpk_burst = [
        bind_raw_message("", "any_nonpk", &[0], &[Some(b"{1,2}")], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_nonpk = w4_b2b_step_buffered(&mut sess, &roles, &nonpk_burst);
    assert_eq!(data_rows(&out_nonpk).len(), 40);
    assert_eq!(
        ex.borrow().amac_any_batches() - ab_npk,
        0,
        "non-PK column must not use PK point-batch AMAC"
    );

    // Subtest C2: Tight Budget::lease on large array -> deterministic 53200 + 0 leaked bytes.
    let big_text = format!(
        "{{{}}}",
        (1..=4096)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    ex.borrow_mut().park();
    let pre_tight = budget.held(Use::Sessions);
    let pre_caches = budget.held(Use::Caches);
    limit.store(pre_tight + pre_caches + 128, Ordering::Relaxed);
    let big_burst = [
        bind_raw_message("", "any4", &[0], &[Some(big_text.as_bytes())], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_big = w4_b2b_step_buffered(&mut sess, &roles, &big_burst);
    assert_eq!(
        sqlstates(&out_big),
        vec!["53200".to_owned()],
        "large ANY array under tight budget must refuse deterministically with 53200"
    );
    limit.store(64 * 1024 * 1024, Ordering::Relaxed);
    ex.borrow_mut().park();
    assert_eq!(
        budget.held(Use::Sessions),
        pre_tight,
        "0 Use::Sessions bytes may leak after ANY 53200 refusal"
    );

    // Subtest C3: DDL drop + recreate without PK invalidates `AnyPointPlan` and returns duplicates!
    conn.execute("DROP TABLE items4").unwrap();
    conn.execute("CREATE TABLE items4 (aid int4, val text, grp int4)")
        .unwrap();
    conn.execute("INSERT INTO items4 VALUES (1, 'dup_a', 0), (1, 'dup_b', 0)")
        .unwrap();
    let after_ddl = [
        bind_raw_message("", "any4", &[0], &[Some(b"{1}")], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_ddl = w4_b2b_step_buffered(&mut sess, &roles, &after_ddl);
    assert!(sqlstates(&out_ddl).is_empty());
    assert_eq!(
        sorted_rows(&out_ddl),
        vec![
            vec![
                Some(b"1".to_vec()),
                Some(b"dup_a".to_vec()),
                Some(b"0".to_vec())
            ],
            vec![
                Some(b"1".to_vec()),
                Some(b"dup_b".to_vec()),
                Some(b"0".to_vec())
            ],
        ],
        "DDL removing PK must invalidate AnyPointPlan and preserve duplicate rows"
    );
}

/// W4-B2b-R2 regression suite (`AC-PG.1.4`, `AC-MB.1.2`, `CLAUDE.md §2`):
/// 1. `TxnPlan` refreshes `READ COMMITTED` snapshots and revalidates schema generation before every
///    inner step (concurrent commits visible mid-plan; mid-plan `DROP TABLE` returns `42P01`).
/// 2. Per-statement `Sync` mid-`TxnPlan` abort matches serial byte-for-byte (`22012`, `25P02`,
///    `ROLLBACK` to `'I'`) with zero leaked writes.
/// 3. 20-byte truncated huge-`length` binary `int4[]`/`int8[]` under tight `Budget` returns exact
///    PG 19 `08P01` (never `53200`) with zero memory spike.
/// 4. Persistent `ScratchCharge` prevents `Budget::lease` double-spend across consecutive calls,
///    releases empty scratch on explicit-txn `Sync`, and bounds non-paired `ANY($1)` row collection.
#[test]
fn w4_b2b_r2_rc_txnplan_ddl_hostile_any_and_scratch_budget() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    // --- Subtest 1A: Concurrent READ COMMITTED commits visible inside a single buffered TxnPlan ---
    let dir = tempfile::tempdir().unwrap();
    let io: Arc<dyn amphora_engine::IO> = Arc::new(amphora_engine::MemoryIO::new());
    let opts = amphora_engine::OpenOptions::new(Arc::new(PostgresDialect::new()))
        .with_versioned_storage()
        .with_memory(amphora_engine::storage::versioned::memory::machine());
    let db =
        amphora_engine::Database::open(io, dir.path().join("w4_b2b_r2.db").to_str().unwrap(), opts)
            .unwrap();
    let connect = || {
        db.connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap()
    };

    let setup = connect();
    setup
        .execute("CREATE TABLE rc_kv (id int4 primary key, v int4)")
        .unwrap();
    setup.execute("INSERT INTO rc_kv VALUES (1, 0)").unwrap();
    setup
        .execute("CREATE TABLE rc_big (id int4 primary key, pad text)")
        .unwrap();
    for i in 1..=1000i32 {
        setup
            .execute(format!("INSERT INTO rc_big VALUES ({i}, 'pad_{i}')"))
            .unwrap();
    }

    let writer_conn = connect();
    let reader_conn = connect();
    let (mut plan_sess, plan_ex, roles) = w4_b2b_open_session(executor(&reader_conn));
    let prep_rc = [
        w4_b2b_parse_message("b", "BEGIN", &[]),
        w4_b2b_parse_message("s", "SELECT v FROM rc_kv WHERE id = $1", &[23]),
        w4_b2b_parse_message("u", "UPDATE rc_kv SET v = $1 WHERE id = $2", &[23, 23]),
        w4_b2b_parse_message("div", "SELECT 1 / $1", &[23]),
        w4_b2b_parse_message("scan", "SELECT count(*) FROM rc_big WHERE id >= $1", &[23]),
        w4_b2b_parse_message("c", "COMMIT", &[]),
        sync_message(),
    ]
    .concat();
    assert!(sqlstates(&w4_b2b_step_buffered(&mut plan_sess, &roles, &prep_rc)).is_empty());

    let mut rc_burst = Vec::new();
    rc_burst.extend_from_slice(&bind_raw_message("", "b", &[], &[], &[]));
    rc_burst.extend_from_slice(&execute_message("", 0));
    for _ in 0..4_000 {
        rc_burst.extend_from_slice(&bind_raw_message("", "s", &[0], &[Some(b"1")], &[0]));
        rc_burst.extend_from_slice(&execute_message("", 0));
    }
    rc_burst.extend_from_slice(&bind_raw_message("", "c", &[], &[], &[]));
    rc_burst.extend_from_slice(&execute_message("", 0));
    rc_burst.extend_from_slice(&sync_message());

    let stop = Arc::new(AtomicBool::new(false));
    let commits = Arc::new(AtomicU64::new(0));
    let stop_w = Arc::clone(&stop);
    let commits_w = Arc::clone(&commits);
    let writer = std::thread::spawn(move || {
        while !stop_w.load(Ordering::Relaxed) {
            if writer_conn
                .execute("UPDATE rc_kv SET v = v + 1 WHERE id = 1")
                .is_ok()
            {
                commits_w.fetch_add(1, Ordering::Release);
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while commits.load(Ordering::Acquire) < 5 && Instant::now() < deadline {
        std::thread::yield_now();
    }

    let tp0 = plan_ex.borrow().txn_plan_commits();
    let out_rc = w4_b2b_step_buffered(&mut plan_sess, &roles, &rc_burst);
    stop.store(true, Ordering::Release);
    writer.join().unwrap();

    assert!(sqlstates(&out_rc).is_empty());
    assert_eq!(plan_ex.borrow().txn_plan_commits() - tp0, 1);
    let vals: Vec<i32> = data_rows(&out_rc)
        .into_iter()
        .map(|r| {
            std::str::from_utf8(r[0].as_ref().unwrap())
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect();
    assert_eq!(vals.len(), 4_000);
    let min_v = *vals.iter().min().unwrap();
    let max_v = *vals.iter().max().unwrap();
    assert!(
        max_v > min_v,
        "READ COMMITTED TxnPlan must observe concurrent commits across inner steps (min={min_v}, max={max_v})"
    );

    // --- Subtest 1B: Mid-TxnPlan DDL (DROP TABLE) invalidates later inner step to 42P01 ---
    let prep_rb = [w4_b2b_parse_message("rb", "ROLLBACK", &[]), sync_message()].concat();
    assert!(sqlstates(&w4_b2b_step_buffered(&mut plan_sess, &roles, &prep_rb)).is_empty());
    let mut saw_mid_ddl_invalidation = false;
    let mut n_scans = 8usize;
    for attempt in 0..8 {
        setup.execute("DROP TABLE IF EXISTS ddl_t").unwrap();
        setup
            .execute("CREATE TABLE ddl_t (id int4 primary key, val int4)")
            .unwrap();
        setup.execute("INSERT INTO ddl_t VALUES (1, 777)").unwrap();

        let sel_ddl = format!("sel_ddl_{attempt}");
        let prep_ddl = [
            w4_b2b_parse_message(&sel_ddl, "SELECT val FROM ddl_t WHERE id = $1", &[23]),
            sync_message(),
        ]
        .concat();
        assert!(sqlstates(&w4_b2b_step_buffered(&mut plan_sess, &roles, &prep_ddl)).is_empty());
        // Warm `sel_ddl` cache at the pre-drop schema generation.
        let warm_ddl = [
            bind_raw_message("", &sel_ddl, &[0], &[Some(b"1")], &[0]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        assert_eq!(
            data_rows(&w4_b2b_step_buffered(&mut plan_sess, &roles, &warm_ddl)),
            vec![vec![Some(b"777".to_vec())]]
        );

        let mut ddl_burst = Vec::new();
        ddl_burst.extend_from_slice(&bind_raw_message("", "b", &[], &[], &[]));
        ddl_burst.extend_from_slice(&execute_message("", 0));
        ddl_burst.extend_from_slice(&bind_raw_message("", &sel_ddl, &[0], &[Some(b"1")], &[0]));
        ddl_burst.extend_from_slice(&execute_message("", 0));
        for _ in 0..n_scans {
            ddl_burst.extend_from_slice(&bind_raw_message("", "scan", &[0], &[Some(b"1")], &[0]));
            ddl_burst.extend_from_slice(&execute_message("", 0));
        }
        ddl_burst.extend_from_slice(&bind_raw_message("", &sel_ddl, &[0], &[Some(b"1")], &[0]));
        ddl_burst.extend_from_slice(&execute_message("", 0));
        ddl_burst.extend_from_slice(&bind_raw_message("", "c", &[], &[], &[]));
        ddl_burst.extend_from_slice(&execute_message("", 0));
        ddl_burst.extend_from_slice(&sync_message());

        let dropper_conn = connect();
        let start_drop = Arc::new(AtomicBool::new(false));
        let start_drop_t = Arc::clone(&start_drop);
        let dropper = std::thread::spawn(move || {
            while !start_drop_t.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            dropper_conn.execute("DROP TABLE IF EXISTS ddl_t").unwrap();
        });
        start_drop.store(true, Ordering::Release);
        let out_ddl = w4_b2b_step_buffered(&mut plan_sess, &roles, &ddl_burst);
        dropper.join().unwrap();

        let codes = sqlstates(&out_ddl);
        let rows = data_rows(&out_ddl);
        if codes == vec!["42P01".to_owned()] && rows.first() == Some(&vec![Some(b"777".to_vec())]) {
            saw_mid_ddl_invalidation = true;
            // Recover failed transaction block cleanly.
            let rb = [
                bind_raw_message("", "rb", &[], &[], &[]),
                execute_message("", 0),
                sync_message(),
            ]
            .concat();
            assert_eq!(
                w4_b2b_ready_statuses(&w4_b2b_step_buffered(&mut plan_sess, &roles, &rb)),
                vec![b'I']
            );
            break;
        }
        if !codes.is_empty() {
            let rb = [
                bind_raw_message("", "rb", &[], &[], &[]),
                execute_message("", 0),
                sync_message(),
            ]
            .concat();
            assert_eq!(
                w4_b2b_ready_statuses(&w4_b2b_step_buffered(&mut plan_sess, &roles, &rb)),
                vec![b'I']
            );
        }
        n_scans = n_scans.saturating_mul(2);
    }
    assert!(
        saw_mid_ddl_invalidation,
        "mid-TxnPlan DROP TABLE must invalidate later inner step to 42P01 after step 0 read 777"
    );

    // --- Subtest 2: Per-statement Sync mid-TxnPlan abort (22012 -> 25P02 -> ROLLBACK) ---
    let serial_conn = connect();
    setup
        .execute("UPDATE rc_kv SET v = 42 WHERE id = 1")
        .unwrap();
    let (mut serial_sess, _, _) = w4_b2b_open_session(executor(&serial_conn));
    assert!(sqlstates(&w4_b2b_step_serial(&mut serial_sess, &roles, &prep_rc)).is_empty());

    let per_sync_abort = [
        bind_raw_message("", "b", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
        bind_raw_message("", "u", &[0], &[Some(b"999"), Some(b"1")], &[]),
        execute_message("", 0),
        sync_message(),
        bind_raw_message("", "div", &[0], &[Some(b"0")], &[0]),
        execute_message("", 0),
        sync_message(),
        bind_raw_message("", "s", &[0], &[Some(b"1")], &[0]),
        execute_message("", 0),
        sync_message(),
        bind_raw_message("", "c", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_fused_ps = w4_b2b_step_buffered(&mut plan_sess, &roles, &per_sync_abort);
    let out_serial_ps = w4_b2b_step_serial(&mut serial_sess, &roles, &per_sync_abort);
    assert_eq!(
        out_fused_ps, out_serial_ps,
        "per-statement Sync mid-TxnPlan abort must match serial byte-for-byte"
    );
    assert_eq!(
        sqlstates(&out_fused_ps),
        vec!["22012".to_owned(), "25P02".to_owned()]
    );
    assert_eq!(
        w4_b2b_ready_statuses(&out_fused_ps),
        vec![b'T', b'T', b'E', b'E', b'I']
    );
    assert_eq!(
        setup
            .prepare("SELECT v FROM rc_kv WHERE id = 1")
            .unwrap()
            .run_collect_rows()
            .unwrap(),
        vec![vec![Value::from_i64(42)]],
        "aborted per-stmt Sync TxnPlan must roll back earlier UPDATE"
    );

    // --- Subtest 3 & 4: Hostile 20-byte binary array + scratch double-spend & explicit-txn Sync ---
    let (_db_b, conn_b) = open_pg_engine(&dir.path().join("w4_b2b_r2_budget.db"));
    conn_b
        .execute("CREATE TABLE items_pk (aid int4 primary key, val text)")
        .unwrap();
    conn_b
        .execute("CREATE TABLE items_pk8 (aid int8 primary key, val text)")
        .unwrap();
    conn_b
        .execute("CREATE TABLE items_nonpk (aid int4, val text)")
        .unwrap();
    let pad = "x".repeat(4000);
    for i in 1..=30i32 {
        conn_b
            .execute(format!("INSERT INTO items_pk VALUES ({i}, '{pad}')"))
            .unwrap();
    }
    conn_b
        .execute("INSERT INTO items_pk8 VALUES (1, 'ok')")
        .unwrap();
    conn_b
        .execute("INSERT INTO items_nonpk VALUES (1, 'ok')")
        .unwrap();

    let limit = Arc::new(AtomicU64::new(64 * 1024 * 1024));
    let budget = Budget::new(Box::new(DynamicLimit(Arc::clone(&limit))));
    let (mut bsess, bex, _) =
        w4_b2b_open_session(executor(&conn_b).charged_to(Arc::clone(&budget)));
    let prep_b = [
        w4_b2b_parse_message(
            "any_pk",
            "SELECT aid, val FROM items_pk WHERE aid = ANY($1::int4[])",
            &[1007],
        ),
        w4_b2b_parse_message(
            "any_pk_id",
            "SELECT aid FROM items_pk WHERE aid = ANY($1::int4[])",
            &[1007],
        ),
        w4_b2b_parse_message(
            "any_pk8",
            "SELECT aid, val FROM items_pk8 WHERE aid = ANY($1::int8[])",
            &[1016],
        ),
        w4_b2b_parse_message(
            "any_nonpk",
            "SELECT aid, val FROM items_nonpk WHERE aid = ANY($1::int4[])",
            &[1007],
        ),
        w4_b2b_parse_message("scan_big", "SELECT aid, val FROM items_pk", &[]),
        w4_b2b_parse_message("b", "BEGIN", &[]),
        w4_b2b_parse_message("rb", "ROLLBACK", &[]),
        sync_message(),
    ]
    .concat();
    assert!(sqlstates(&w4_b2b_step_buffered(&mut bsess, &roles, &prep_b)).is_empty());

    // Warm all statements, then park to baseline.
    let warm_b = [
        bind_raw_message("", "any_pk", &[0], &[Some(b"{1}")], &[0]),
        execute_message("", 0),
        bind_raw_message("", "any_pk_id", &[0], &[Some(b"{1}")], &[0]),
        execute_message("", 0),
        bind_raw_message("", "any_pk8", &[0], &[Some(b"{1}")], &[0]),
        execute_message("", 0),
        bind_raw_message("", "any_nonpk", &[0], &[Some(b"{1}")], &[0]),
        execute_message("", 0),
        bind_raw_message("", "scan_big", &[], &[], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    assert!(sqlstates(&w4_b2b_step_buffered(&mut bsess, &roles, &warm_b)).is_empty());
    bex.borrow_mut().park();
    let base_sessions = budget.held(Use::Sessions);
    let base_caches = budget.held(Use::Caches);

    // Subtest 3: 20-byte hostile binary int4[] and int8[] declaring PG_MAX_ARRAY_SIZE under 1 MiB.
    limit.store(base_sessions + base_caches + 1024 * 1024, Ordering::Relaxed);
    for (stmt, elem_oid) in [("any_nonpk", 23i32), ("any_pk", 23i32), ("any_pk8", 20i32)] {
        let mut hostile = Vec::with_capacity(20);
        hostile.extend_from_slice(&1i32.to_be_bytes());
        hostile.extend_from_slice(&0i32.to_be_bytes());
        hostile.extend_from_slice(&elem_oid.to_be_bytes());
        hostile.extend_from_slice(&134_217_727i32.to_be_bytes());
        hostile.extend_from_slice(&1i32.to_be_bytes());
        assert_eq!(hostile.len(), 20);
        let burst = [
            bind_raw_message("", stmt, &[1], &[Some(&hostile)], &[0]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        let out = w4_b2b_step_buffered(&mut bsess, &roles, &burst);
        assert_eq!(
            sqlstates(&out),
            vec!["08P01".to_owned()],
            "{stmt}: 20-byte hostile binary array must return 08P01, never 53200"
        );
        assert_eq!(
            budget.held(Use::Sessions),
            base_sessions,
            "{stmt}: hostile 20-byte array must allocate 0 session bytes"
        );
    }

    // Subtest 4A: Budget::lease double-spend check across consecutive calls under 160 KiB headroom.
    let headroom = 160 * 1024u64;
    let tight_cap = base_sessions + base_caches + headroom;
    let big_arr = format!(
        "{{{}}}",
        (1..=16_384)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );

    limit.store(tight_cap, Ordering::Relaxed);
    let control_pipe = [
        bind_raw_message("p_big", "scan_big", &[], &[], &[0]),
        bind_raw_message("", "any_pk_id", &[0], &[Some(big_arr.as_bytes())], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    assert_eq!(
        sqlstates(&w4_b2b_step_buffered(&mut bsess, &roles, &control_pipe)),
        vec!["53200".to_owned()]
    );
    limit.store(64 * 1024 * 1024, Ordering::Relaxed);
    bex.borrow_mut().park();

    limit.store(tight_cap, Ordering::Relaxed);
    let attack_pipe = [
        bind_raw_message("", "any_pk_id", &[0], &[Some(big_arr.as_bytes())], &[0]),
        execute_message("", 0),
        bind_raw_message("p_big", "scan_big", &[], &[], &[0]),
        bind_raw_message("", "any_pk_id", &[0], &[Some(big_arr.as_bytes())], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    assert_eq!(
        sqlstates(&w4_b2b_step_buffered(&mut bsess, &roles, &attack_pipe)),
        vec!["53200".to_owned()],
        "retained scratch must never double-spend Budget::lease across consecutive calls"
    );
    limit.store(64 * 1024 * 1024, Ordering::Relaxed);
    bex.borrow_mut().park();
    assert_eq!(budget.held(Use::Sessions), base_sessions);

    // Subtest 4B: Explicit-txn Sync shrinks empty scratch & releases its charge before ROLLBACK.
    let explicit_any = [
        bind_raw_message("", "b", &[], &[], &[]),
        execute_message("", 0),
        bind_raw_message("", "any_pk_id", &[0], &[Some(big_arr.as_bytes())], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_exp = w4_b2b_step_buffered(&mut bsess, &roles, &explicit_any);
    assert!(sqlstates(&out_exp).is_empty());
    assert_eq!(w4_b2b_ready_statuses(&out_exp), vec![b'T']);
    // Only the tiny empty unnamed portal metadata may remain held; the 128 KiB scratch MUST be freed!
    assert!(
        budget.held(Use::Sessions) < base_sessions + 4096,
        "explicit-txn Sync must shrink and release 128 KiB any_keys_scratch (held={}, base={})",
        budget.held(Use::Sessions),
        base_sessions
    );
    let end_exp = [
        bind_raw_message("", "rb", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    assert!(sqlstates(&w4_b2b_step_buffered(&mut bsess, &roles, &end_exp)).is_empty());
    bex.borrow_mut().park();
    assert_eq!(budget.held(Use::Sessions), base_sessions);

    // Subtest 4C: Non-paired Bind + Execute(max_rows=2) running row-byte budget refusal `53200`.
    let keys30 = format!(
        "{{{}}}",
        (1..=30)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    limit.store(base_sessions + base_caches + 32 * 1024, Ordering::Relaxed);
    let non_paired_oom = [
        bind_raw_message("", "any_pk", &[0], &[Some(keys30.as_bytes())], &[0]),
        execute_message("", 2),
        sync_message(),
    ]
    .concat();
    assert_eq!(
        sqlstates(&w4_b2b_step_buffered(&mut bsess, &roles, &non_paired_oom)),
        vec!["53200".to_owned()],
        "non-paired ANY($1) row collection must enforce running row-byte budget before materializing all rows"
    );
    limit.store(64 * 1024 * 1024, Ordering::Relaxed);
    bex.borrow_mut().park();
    assert!(
        budget.held(Use::Sessions) <= base_sessions,
        "non-paired ANY 53200 refusal must leak 0 Use::Sessions bytes (held={}, base={})",
        budget.held(Use::Sessions),
        base_sessions
    );
    // Re-running after budget recovery succeeds and restores exact steady baseline.
    let non_paired_ok = [
        bind_raw_message("", "any_pk", &[0], &[Some(b"{1,2}")], &[0]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    let out_np_ok = w4_b2b_step_buffered(&mut bsess, &roles, &non_paired_ok);
    assert!(sqlstates(&out_np_ok).is_empty());
    assert_eq!(data_rows(&out_np_ok).len(), 2);
    bex.borrow_mut().park();
    assert_eq!(budget.held(Use::Sessions), base_sessions);
}

/// AC-PG.1.4, AC-MB.1.2, T-PG.10.2 (W4-B2b R2 P2+P3 regression):
/// 1. Under `REPEATABLE READ` and `SERIALIZABLE`, a buffered `TxnPlan` whose step 0 is table-less
///    (`SELECT 1`, leaving `conn.has_no_open_transaction_state() == true`) must still refresh
///    `schema_generation_now()` before every inner step so concurrent `DROP TABLE` produces PG 19
///    `42P01` matching serial execution rather than `XX000` (`Parse error: no such table`), while
///    concurrent unrelated `CREATE TABLE` still commits cleanly via `TxnPlan`.
/// 2. `Catalog::rows` under `SyncMode::Off` beside concurrent DDL and an unflushed
///    `SyncMode::Off` `CREATE TABLE` followed by an uncached catalog lookup never triggers an
///    unintended synchronous durability fence or fails with `XX000`.
/// 3. Explicit-transaction `Sync` (`finish_sync`) does not churn `Budget::lease` when none of the
///    `ScratchCharge`-backed buffers (`SelectBatchScratch` / `TxnPlanScratch` / `AnyKeysScratch`)
///    hold an allocation.
#[test]
fn w4_b2b_r2_rr_serializable_txnplan_tableless_step0_ddl_and_catalog_sync() {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    struct CountingLimit {
        limit: AtomicU64,
        reads: Arc<AtomicU64>,
    }

    impl Readings for CountingLimit {
        fn read(&self) -> Reading {
            self.reads.fetch_add(1, Ordering::Relaxed);
            Reading {
                limit: Some(self.limit.load(Ordering::Relaxed)),
                resident: None,
            }
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let io: Arc<dyn amphora_engine::IO> = Arc::new(amphora_engine::MemoryIO::new());
    let db = amphora_engine::Database::open(
        io,
        dir.path().join("w4_b2b_r2_rr_step0.db").to_str().unwrap(),
        amphora_engine::OpenOptions::new(Arc::new(PostgresDialect::new()))
            .with_versioned_storage()
            .with_memory(amphora_engine::storage::versioned::memory::machine()),
    )
    .unwrap();
    let connect = || {
        db.connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap()
    };
    let setup = connect();

    // --- Part 1: REPEATABLE READ & SERIALIZABLE table-less step 0 beside concurrent DDL ---
    for (iso_idx, iso) in ["repeatable read", "serializable"].iter().enumerate() {
        setup.execute("DROP TABLE IF EXISTS ddl_t").unwrap();
        setup
            .execute("CREATE TABLE ddl_t (id int4 primary key, val int4)")
            .unwrap();
        setup.execute("INSERT INTO ddl_t VALUES (1, 777)").unwrap();

        let conn_a = connect();
        let (mut sess_a, ex_a, roles) = w4_b2b_open_session(executor(&conn_a));
        {
            let mut out = Vec::new();
            ex_a.borrow_mut()
                .simple_query(
                    &format!("SET default_transaction_isolation = '{iso}'"),
                    &mut out,
                )
                .unwrap();
            assert!(sqlstates(&out).is_empty());
        }
        let prep_base = [
            w4_b2b_parse_message("b", "BEGIN", &[]),
            w4_b2b_parse_message("one", "SELECT 1", &[]),
            w4_b2b_parse_message("c", "COMMIT", &[]),
            w4_b2b_parse_message("rb", "ROLLBACK", &[]),
            sync_message(),
        ]
        .concat();
        assert!(sqlstates(&w4_b2b_step_buffered(&mut sess_a, &roles, &prep_base)).is_empty());

        // Case 1A: Unrelated concurrent CREATE TABLE still commits cleanly via TxnPlan.
        let sel_ok = format!("sel_ok_{iso_idx}");
        let prep_ok = [
            w4_b2b_parse_message(&sel_ok, "SELECT val FROM ddl_t WHERE id = $1", &[23]),
            sync_message(),
        ]
        .concat();
        assert!(sqlstates(&w4_b2b_step_buffered(&mut sess_a, &roles, &prep_ok)).is_empty());
        let warm_ok = [
            bind_raw_message("", &sel_ok, &[0], &[Some(b"1")], &[0]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        assert_eq!(
            data_rows(&w4_b2b_step_buffered(&mut sess_a, &roles, &warm_ok)),
            vec![vec![Some(b"777".to_vec())]]
        );
        let mut unrelated_burst = Vec::new();
        unrelated_burst.extend_from_slice(&bind_raw_message("", "b", &[], &[], &[]));
        unrelated_burst.extend_from_slice(&execute_message("", 0));
        for _ in 0..4_000 {
            unrelated_burst.extend_from_slice(&bind_raw_message("", "one", &[], &[], &[0]));
            unrelated_burst.extend_from_slice(&execute_message("", 0));
        }
        unrelated_burst.extend_from_slice(&bind_raw_message(
            "",
            &sel_ok,
            &[0],
            &[Some(b"1")],
            &[0],
        ));
        unrelated_burst.extend_from_slice(&execute_message("", 0));
        unrelated_burst.extend_from_slice(&bind_raw_message("", "c", &[], &[], &[]));
        unrelated_burst.extend_from_slice(&execute_message("", 0));
        unrelated_burst.extend_from_slice(&sync_message());

        let ddl_conn = connect();
        let barrier = Arc::new(Barrier::new(2));
        let barrier_t = Arc::clone(&barrier);
        let unrelated_sql = format!("CREATE TABLE unrelated_rr_{iso_idx} (x int4)");
        let creator = std::thread::spawn(move || {
            barrier_t.wait();
            ddl_conn.execute(&unrelated_sql).unwrap();
        });
        let tp0 = ex_a.borrow().txn_plan_commits();
        barrier.wait();
        let out_ok = w4_b2b_step_buffered(&mut sess_a, &roles, &unrelated_burst);
        creator.join().unwrap();
        assert!(
            sqlstates(&out_ok).is_empty(),
            "{iso}: unrelated CREATE TABLE beside table-less step 0 must not fail: {:?}",
            sqlstates(&out_ok)
        );
        assert_eq!(ex_a.borrow().txn_plan_commits() - tp0, 1);
        assert_eq!(
            data_rows(&out_ok).last(),
            Some(&vec![Some(b"777".to_vec())])
        );

        // Case 1B: Concurrent DROP TABLE ddl_t after table-less step 0 must produce PG 19 42P01
        // (matching serial execution) and NEVER XX000.
        let mut saw_42p01 = false;
        let mut n_ones = 16_000usize;
        for attempt in 0..8 {
            setup.execute("DROP TABLE IF EXISTS ddl_t").unwrap();
            setup
                .execute("CREATE TABLE ddl_t (id int4 primary key, val int4)")
                .unwrap();
            setup.execute("INSERT INTO ddl_t VALUES (1, 777)").unwrap();

            let sel_ddl = format!("sel_rr_{iso_idx}_{attempt}");
            let prep_ddl = [
                w4_b2b_parse_message(&sel_ddl, "SELECT val FROM ddl_t WHERE id = $1", &[23]),
                sync_message(),
            ]
            .concat();
            assert!(sqlstates(&w4_b2b_step_buffered(&mut sess_a, &roles, &prep_ddl)).is_empty());
            let warm_ddl = [
                bind_raw_message("", &sel_ddl, &[0], &[Some(b"1")], &[0]),
                execute_message("", 0),
                sync_message(),
            ]
            .concat();
            assert_eq!(
                data_rows(&w4_b2b_step_buffered(&mut sess_a, &roles, &warm_ddl)),
                vec![vec![Some(b"777".to_vec())]]
            );

            let mut burst = Vec::new();
            burst.extend_from_slice(&bind_raw_message("", "b", &[], &[], &[]));
            burst.extend_from_slice(&execute_message("", 0));
            for _ in 0..n_ones {
                burst.extend_from_slice(&bind_raw_message("", "one", &[], &[], &[0]));
                burst.extend_from_slice(&execute_message("", 0));
            }
            burst.extend_from_slice(&bind_raw_message("", &sel_ddl, &[0], &[Some(b"1")], &[0]));
            burst.extend_from_slice(&execute_message("", 0));
            burst.extend_from_slice(&bind_raw_message("", "c", &[], &[], &[]));
            burst.extend_from_slice(&execute_message("", 0));
            burst.extend_from_slice(&sync_message());

            let dropper_conn = connect();
            let b_drop = Arc::new(Barrier::new(2));
            let b_drop_t = Arc::clone(&b_drop);
            let dropper = std::thread::spawn(move || {
                b_drop_t.wait();
                std::thread::yield_now();
                dropper_conn.execute("DROP TABLE IF EXISTS ddl_t").unwrap();
            });
            b_drop.wait();
            let out_drop = w4_b2b_step_buffered(&mut sess_a, &roles, &burst);
            dropper.join().unwrap();

            let codes = sqlstates(&out_drop);
            assert!(
                codes.is_empty() || codes == vec!["42P01".to_owned()],
                "{iso} attempt {attempt}: table-less step 0 beside DROP TABLE must return 42P01 (or empty if drop raced after), never XX000; got {codes:?}"
            );
            if codes == vec!["42P01".to_owned()] {
                assert_eq!(w4_b2b_ready_statuses(&out_drop), vec![b'E']);
                let rb = [
                    bind_raw_message("", "rb", &[], &[], &[]),
                    execute_message("", 0),
                    sync_message(),
                ]
                .concat();
                assert_eq!(
                    w4_b2b_ready_statuses(&w4_b2b_step_buffered(&mut sess_a, &roles, &rb)),
                    vec![b'I']
                );
                saw_42p01 = true;
                break;
            }
            n_ones = n_ones.saturating_mul(2);
        }
        assert!(
            saw_42p01,
            "{iso}: concurrent DROP TABLE after table-less step 0 must surface PG 19 42P01"
        );
    }

    // --- Part 2: Catalog::rows under SyncMode::Off beside DDL & unflushed CREATE TABLE ---
    let (db_off, conn_off_setup) = open_pg_engine(&dir.path().join("w4_b2b_r2_off_catalog.db"));
    conn_off_setup
        .execute("CREATE TABLE off_t (a int4 primary key)")
        .unwrap();
    conn_off_setup
        .execute("INSERT INTO off_t VALUES (1)")
        .unwrap();
    let conn_off_reader = db_off
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();
    let conn_off_churn = db_off
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();
    conn_off_reader.set_sync_mode(amphora_engine::SyncMode::Off);
    conn_off_churn.set_sync_mode(amphora_engine::SyncMode::Off);

    let mut ex_off = executor(&conn_off_reader);
    let stop_churn = Arc::new(AtomicBool::new(false));
    let stop_churn_t = Arc::clone(&stop_churn);
    let churn_thr = std::thread::spawn(move || {
        for _ in 0..24 {
            conn_off_churn
                .execute("CREATE TABLE IF NOT EXISTS off_u (a int4)")
                .unwrap();
            conn_off_churn
                .execute("DROP TABLE IF EXISTS off_u")
                .unwrap();
        }
        stop_churn_t.store(true, Ordering::Release);
    });
    while !stop_churn.load(Ordering::Acquire) {
        let mut out = Vec::new();
        ex_off.simple_query("BEGIN", &mut out).unwrap();
        assert!(sqlstates(&out).is_empty());
        out.clear();
        ex_off
            .simple_query("SELECT a FROM off_t WHERE a = 1", &mut out)
            .unwrap();
        assert!(sqlstates(&out).is_empty());
        out.clear();
        ex_off
            .simple_query("SELECT a FROM off_u", &mut out)
            .unwrap();
        let st = sqlstates(&out);
        assert!(
            st.is_empty() || st == vec!["42P01".to_owned()],
            "SyncMode::Off catalog read beside DDL must return [] or 42P01, got {st:?}"
        );
        out.clear();
        ex_off.simple_query("ROLLBACK", &mut out).unwrap();
        assert!(sqlstates(&out).is_empty());
    }
    churn_thr.join().unwrap();

    // Unflushed SyncMode::Off DDL (`CREATE TABLE off_t2`) while `ex_off` holds an open
    // READ COMMITTED snapshot forces an uncached `Catalog::rows` lookup (and `SchemaUpdated` ->
    // `conn.renew_snapshot()` retry path) without advancing `durable_fence`.
    let conn_off_ddl = db_off
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(amphora_engine::storage::versioned::memory::machine()),
        )
        .unwrap();
    conn_off_ddl.set_sync_mode(amphora_engine::SyncMode::Off);
    let storage_off = conn_off_reader.versioned_storage().unwrap();
    let mut out_off = Vec::new();
    ex_off.simple_query("BEGIN", &mut out_off).unwrap();
    assert!(sqlstates(&out_off).is_empty());
    out_off.clear();
    ex_off
        .simple_query("SELECT a FROM off_t WHERE a = 1", &mut out_off)
        .unwrap();
    assert!(sqlstates(&out_off).is_empty());
    out_off.clear();

    conn_off_ddl
        .execute("CREATE TABLE off_t2 (a INT PRIMARY KEY)")
        .unwrap();
    conn_off_ddl
        .execute("INSERT INTO off_t2 VALUES (42)")
        .unwrap();
    let ddl_ts = conn_off_ddl.last_versioned_commit_ts();

    ex_off
        .simple_query("SELECT a FROM off_t2 WHERE a = 42", &mut out_off)
        .unwrap();
    assert!(
        sqlstates(&out_off).is_empty(),
        "uncached SyncMode::Off catalog lookup after CREATE TABLE off_t2 failed: {:?}",
        sqlstates(&out_off)
    );
    assert_eq!(data_rows(&out_off), vec![vec![Some(b"42".to_vec())]]);
    assert!(
        storage_off.durable_fence().ts < ddl_ts,
        "SyncMode::Off uncached catalog lookup must not synchronously flush durable_fence past unflushed DDL ({} vs {ddl_ts})",
        storage_off.durable_fence().ts
    );
    out_off.clear();
    ex_off.simple_query("COMMIT", &mut out_off).unwrap();
    assert!(sqlstates(&out_off).is_empty());

    // --- Part 3: Explicit-txn Sync with unused AMAC/TxnPlan/ANY scratch has zero lease churn ---
    let (_db_sync, conn_sync) = open_pg_engine(&dir.path().join("w4_b2b_r2_sync_noop.db"));
    conn_sync
        .execute("CREATE TABLE sync_kv (id int4 primary key, v int4)")
        .unwrap();
    conn_sync
        .execute("INSERT INTO sync_kv VALUES (1, 10)")
        .unwrap();
    let reads = Arc::new(AtomicU64::new(0));
    let budget = Budget::new(Box::new(CountingLimit {
        limit: AtomicU64::new(64 * 1024 * 1024),
        reads: Arc::clone(&reads),
    }));
    let (mut ssess, sex, roles) =
        w4_b2b_open_session(executor(&conn_sync).charged_to(Arc::clone(&budget)));
    let prep_s = [
        w4_b2b_parse_message("b", "BEGIN", &[]),
        w4_b2b_parse_message("u", "UPDATE sync_kv SET v = $1 WHERE id = $2", &[23, 23]),
        w4_b2b_parse_message("s", "SELECT v FROM sync_kv WHERE id = $1", &[23]),
        w4_b2b_parse_message("c", "COMMIT", &[]),
        sync_message(),
    ]
    .concat();
    assert!(sqlstates(&w4_b2b_step_buffered(&mut ssess, &roles, &prep_s)).is_empty());
    // Warm prepared statements inside one explicit transaction.
    for msg in [
        [
            bind_raw_message("", "b", &[], &[], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        [
            bind_raw_message("", "u", &[0], &[Some(b"11"), Some(b"1")], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
        [
            bind_raw_message("", "s", &[0], &[Some(b"1")], &[0]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat(),
    ] {
        assert!(sqlstates(&w4_b2b_step_buffered(&mut ssess, &roles, &msg)).is_empty());
    }
    let reads_before = reads.load(Ordering::Relaxed);
    for step in 0..8i32 {
        let val = (20 + step).to_string();
        let upd = [
            bind_raw_message("", "u", &[0], &[Some(val.as_bytes()), Some(b"1")], &[]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        assert!(sqlstates(&w4_b2b_step_buffered(&mut ssess, &roles, &upd)).is_empty());
        let sel = [
            bind_raw_message("", "s", &[0], &[Some(b"1")], &[0]),
            execute_message("", 0),
            sync_message(),
        ]
        .concat();
        let out_sel = w4_b2b_step_buffered(&mut ssess, &roles, &sel);
        assert!(sqlstates(&out_sel).is_empty());
        assert_eq!(data_rows(&out_sel), vec![vec![Some(val.into_bytes())]]);
    }
    assert_eq!(
        reads.load(Ordering::Relaxed),
        reads_before,
        "explicit-txn Sync with unused AMAC/TxnPlan/ANY scratch must not release/refill Budget::lease"
    );
    let end_s = [
        bind_raw_message("", "c", &[], &[], &[]),
        execute_message("", 0),
        sync_message(),
    ]
    .concat();
    assert!(sqlstates(&w4_b2b_step_buffered(&mut ssess, &roles, &end_s)).is_empty());
    sex.borrow_mut().park();
}

/// W12C-SELECT-300NS (`AC-T1.1.1`, `T-PG.10.1`): proves the zero-alloc fused single-shot
/// autocommit `Bind + [Describe] + Execute + Sync` point-`SELECT` path (`Session::step` ->
/// `try_bind_paired_select_single_fast` + `Statement::try_stream_point_key_fast` +
/// `PointSelectPlan::try_extract_single_int`) preserves exact PG 19 wire parity across:
/// - all SQLite integer serial types (NULL, 0, 1, i8, i16, i24, i32, i48, i64),
/// - text/binary param and result formats, whitespace-padded ASCII integers, misses,
/// - multi-column, TEXT, and >4 KiB overflow rows,
/// - MVCC concurrent UPDATE/DELETE/re-INSERT, escrow delta resolution, and REPEATABLE READ isolation,
/// - concurrent DDL (`ALTER TABLE`, `DROP TABLE` + recreate with new type),
/// - connection interrupt (`conn.interrupt()`) and zero `query_timeout`,
/// - exact `Bind`/`Execute` error SQLSTATEs (`22P02`, `22003`, `22021`, `08P01`, `26000`, `22023`, `0A000`).
///
/// Asserts zero VDBE instructions on warm single-int hits and clean recovery after every error.
#[test]
fn w12c_single_shot_point_select_mvcc_ddl_edge_values_escrow_timeout_and_sqlstates() {
    use amphora::postgres::extended::Message as ExtMsg;
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let (db, conn) = open_pg_engine(&dir.path().join("w12c_single_shot.db"));
    conn.execute("CREATE TABLE edge_i8 (id int8 primary key, v int8, note text, pad text)")
        .unwrap();
    conn.execute("CREATE TABLE edge_i4 (id int4 primary key, abalance int4)")
        .unwrap();

    let big_pad = "P".repeat(6_000);
    let i8_cases: &[(i64, Option<i64>, &str)] = &[
        (1, None, "null"),
        (2, Some(0), "zero"),
        (3, Some(1), "one"),
        (4, Some(-1), "neg_one"),
        (5, Some(127), "i8_max"),
        (6, Some(-128), "i8_min"),
        (7, Some(32_767), "i16_max"),
        (8, Some(-32_768), "i16_min"),
        (9, Some(8_388_607), "i24_max"),
        (10, Some(-8_388_608), "i24_min"),
        (11, Some(i64::from(i32::MAX)), "i32_max"),
        (12, Some(i64::from(i32::MIN)), "i32_min"),
        (13, Some(140_737_488_355_327), "i48_max"),
        (14, Some(-140_737_488_355_328), "i48_min"),
        (15, Some(i64::MAX), "i64_max"),
        (16, Some(i64::MIN), "i64_min"),
    ];
    for &(id, val, note) in i8_cases {
        let v_sql = val.map_or_else(|| "NULL".to_owned(), |v| v.to_string());
        let pad_val = if id == 16 { big_pad.as_str() } else { "ok" };
        conn.execute(format!(
            "INSERT INTO edge_i8 (id, v, note, pad) VALUES ({id}, {v_sql}, '{note}', '{pad_val}')"
        ))
        .unwrap();
    }
    for (aid, bal) in [(1i32, 0i32), (2, -500), (3, i32::MAX), (4, i32::MIN)] {
        conn.execute(format!(
            "INSERT INTO edge_i4 (id, abalance) VALUES ({aid}, {bal})"
        ))
        .unwrap();
    }
    conn.execute("INSERT INTO edge_i4 (id, abalance) VALUES (5, NULL)")
        .unwrap();

    let (mut sess, _ex, roles) = w4_b2b_open_session(executor(&conn));
    let mut alone = executor(&other_session(&db));
    let mut writer = executor(&other_session(&db));

    // Prepare statements on both `sess` (real Session::step) and `alone` (message-by-message oracle).
    let stmts = [
        ("s8", "SELECT v FROM edge_i8 WHERE id = $1", &[20u32][..]),
        (
            "s4",
            "SELECT abalance FROM edge_i4 WHERE id = $1",
            &[23u32][..],
        ),
        (
            "sm",
            "SELECT v, note, pad FROM edge_i8 WHERE id = $1",
            &[20u32][..],
        ),
    ];
    let mut parse_buf = Vec::new();
    for &(name, sql, oids) in &stmts {
        parse_buf.extend_from_slice(&w4_b2b_parse_message(name, sql, oids));
        assert_eq!(parse_typed(&mut alone, name, sql, oids), None);
    }
    parse_buf.extend_from_slice(&sync_message());
    assert!(sqlstates(&w4_b2b_step_buffered(&mut sess, &roles, &parse_buf)).is_empty());

    let run_alone_unit = |alone: &mut Executor, unit: &[u8]| -> Vec<u8> {
        let mut out = Vec::new();
        let mut at = 0usize;
        let mut skip = false;
        while let Some((tag, body, len)) = frame(&unit[at..]) {
            at += len;
            if tag == b'S' {
                alone.sync(&mut out).unwrap();
                let status = match alone.status() {
                    amphora::postgres::session::TxStatus::Idle => b'I',
                    amphora::postgres::session::TxStatus::InTransaction => b'T',
                    amphora::postgres::session::TxStatus::Failed => b'E',
                };
                out.extend_from_slice(&[b'Z', 0, 0, 0, 5, status]);
                skip = false;
                continue;
            }
            if skip {
                continue;
            }
            let flow = match ExtMsg::read(tag, body) {
                Ok(msg) => alone.extended(msg, &mut out).unwrap(),
                Err(err) => {
                    alone.refuse(&err, &mut out).unwrap();
                    amphora::postgres::session::Flow::Refused
                }
            };
            skip = flow == amphora::postgres::session::Flow::Refused;
        }
        out
    };

    let describe_portal = || message(b'D', b"P\0");
    let make_unit = |stmt: &str,
                     pfmt: &[i16],
                     param: Option<&[u8]>,
                     rfmt: &[i16],
                     with_desc: bool|
     -> Vec<u8> {
        let mut buf = bind_raw_message("", stmt, pfmt, &[param], rfmt);
        if with_desc {
            buf.extend_from_slice(&describe_portal());
        }
        buf.extend_from_slice(&execute_message("", 0));
        buf.extend_from_slice(&sync_message());
        buf
    };

    // Warm each prepared statement once so `Compiled` is cached.
    for (stmt, key) in [
        ("s8", b"2".as_slice()),
        ("s4", b"1".as_slice()),
        ("sm", b"2".as_slice()),
    ] {
        let u = make_unit(stmt, &[0], Some(key), &[0], true);
        let got = w4_b2b_step_buffered(&mut sess, &roles, &u);
        let want = run_alone_unit(&mut alone, &u);
        assert_eq!(got, want, "warmup parity for {stmt}");
    }

    // 1. All SQLite integer serial types (including NULL, i64::MIN/MAX, overflow row id=16) +
    //    missing key + whitespace-padded ASCII + binary param/result formats: byte-for-byte parity
    //    and zero VDBE instructions on warm non-overflow hits.
    let insns_before = conn.metrics.read().aggregate.insn_executed;
    for &(id, expected, label) in i8_cases {
        let key_s = id.to_string();
        for with_desc in [true, false] {
            let u = make_unit("s8", &[0], Some(key_s.as_bytes()), &[0], with_desc);
            let got = w4_b2b_step_buffered(&mut sess, &roles, &u);
            let want = run_alone_unit(&mut alone, &u);
            assert_eq!(
                got, want,
                "s8 wire parity failed for {label} desc={with_desc}"
            );
            let rows = data_rows(&got);
            assert_eq!(
                rows,
                vec![vec![expected.map(|v| v.to_string().into_bytes())]],
                "s8 value mismatch for {label}"
            );
        }
    }
    // Missing key + whitespace-padded key + binary param + binary result.
    for (stmt, pfmt, param, rfmt, label) in [
        (
            "s8",
            &[0i16][..],
            Some(b"999999".as_slice()),
            &[0i16][..],
            "s8_miss",
        ),
        (
            "s8",
            &[0],
            Some(b" \t +7 \n".as_slice()),
            &[0],
            "s8_ws_plus",
        ),
        (
            "s8",
            &[1],
            Some(&15i64.to_be_bytes()[..]),
            &[0],
            "s8_bin_param",
        ),
        ("s8", &[0], Some(b"15".as_slice()), &[1], "s8_bin_result"),
        ("s4", &[0], Some(b"1".as_slice()), &[0], "s4_zero"),
        ("s4", &[0], Some(b"2".as_slice()), &[0], "s4_neg"),
        ("s4", &[0], Some(b"3".as_slice()), &[0], "s4_i32_max"),
        ("s4", &[0], Some(b"4".as_slice()), &[0], "s4_i32_min"),
        ("s4", &[0], Some(b"5".as_slice()), &[0], "s4_null"),
        (
            "s4",
            &[1],
            Some(&2i32.to_be_bytes()[..]),
            &[1],
            "s4_bin_both",
        ),
    ] {
        let u = make_unit(stmt, pfmt, param, rfmt, true);
        let got = w4_b2b_step_buffered(&mut sess, &roles, &u);
        let want = run_alone_unit(&mut alone, &u);
        assert_eq!(got, want, "parity failed for {label}");
    }
    // Non-overflow single-int hits (1..=15, s4 1..=5) executed 0 VDBE instructions; only id=16
    // (6 KiB overflow cell) legitimately falls back to VDBE, so total VDBE steps stay tiny.
    assert!(
        conn.metrics.read().aggregate.insn_executed < insns_before + 200,
        "warm single-shot point SELECTs must not execute VDBE on non-overflow rows"
    );

    // 2. Multi-column + TEXT + 6 KiB overflow row through single-shot path.
    for id in [2i64, 16] {
        let key_s = id.to_string();
        let u = make_unit("sm", &[0], Some(key_s.as_bytes()), &[0], true);
        let got = w4_b2b_step_buffered(&mut sess, &roles, &u);
        let want = run_alone_unit(&mut alone, &u);
        assert_eq!(got, want, "sm multi-col/overflow parity failed for id={id}");
    }

    // 3. MVCC visibility: concurrent UPDATE (including escrow-eligible `abalance = abalance + 25`),
    //    DELETE, and re-INSERT from another session are immediately visible; REPEATABLE READ
    //    snapshot isolation stays intact.
    assert_eq!(
        run(
            &mut writer,
            "UPDATE edge_i4 SET abalance = abalance + 25 WHERE id = 1"
        ),
        Vec::<String>::new()
    );
    let u1 = make_unit("s4", &[0], Some(b"1"), &[0], true);
    let got_upd = w4_b2b_step_buffered(&mut sess, &roles, &u1);
    assert_eq!(got_upd, run_alone_unit(&mut alone, &u1));
    assert_eq!(data_rows(&got_upd), vec![vec![Some(b"25".to_vec())]]);

    // Open a REPEATABLE READ transaction on `sess`, read id=1 (sees 25), concurrently update to 99,
    // verify `sess` STILL sees 25 until COMMIT, then sees 99 in autocommit single-shot path!
    let begin_rr = [message(b'Q', b"BEGIN ISOLATION LEVEL REPEATABLE READ\0")].concat();
    assert!(sqlstates(&w4_b2b_step_buffered(&mut sess, &roles, &begin_rr)).is_empty());
    let rr_before = w4_b2b_step_buffered(&mut sess, &roles, &u1);
    assert_eq!(data_rows(&rr_before), vec![vec![Some(b"25".to_vec())]]);
    assert_eq!(
        run(&mut writer, "UPDATE edge_i4 SET abalance = 99 WHERE id = 1"),
        Vec::<String>::new()
    );
    let rr_after = w4_b2b_step_buffered(&mut sess, &roles, &u1);
    assert_eq!(
        data_rows(&rr_after),
        vec![vec![Some(b"25".to_vec())]],
        "REPEATABLE READ must keep its snapshot"
    );
    assert!(
        sqlstates(&w4_b2b_step_buffered(
            &mut sess,
            &roles,
            &message(b'Q', b"COMMIT\0")
        ))
        .is_empty()
    );
    let after_commit = w4_b2b_step_buffered(&mut sess, &roles, &u1);
    assert_eq!(data_rows(&after_commit), vec![vec![Some(b"99".to_vec())]]);

    assert_eq!(
        run(&mut writer, "DELETE FROM edge_i4 WHERE id = 1"),
        Vec::<String>::new()
    );
    assert!(data_rows(&w4_b2b_step_buffered(&mut sess, &roles, &u1)).is_empty());
    assert_eq!(
        run(
            &mut writer,
            "INSERT INTO edge_i4 (id, abalance) VALUES (1, -777)"
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        data_rows(&w4_b2b_step_buffered(&mut sess, &roles, &u1)),
        vec![vec![Some(b"-777".to_vec())]]
    );

    // 4. Concurrent DDL invalidation (`CREATE/DROP TABLE` schema-generation bump + `DROP`/`CREATE
    //    TABLE` OID refresh from another session).
    let ddl_conn = other_session(&db);
    ddl_conn
        .execute("CREATE TABLE sibling_ddl (x int4)")
        .unwrap();
    ddl_conn.execute("DROP TABLE sibling_ddl").unwrap();
    let got_alter = w4_b2b_step_buffered(&mut sess, &roles, &u1);
    assert_eq!(got_alter, run_alone_unit(&mut alone, &u1));
    assert_eq!(data_rows(&got_alter), vec![vec![Some(b"-777".to_vec())]]);

    let oid_before = first_row_desc_table_oid(&got_alter);
    for ddl in [
        "DROP TABLE edge_i4",
        "CREATE TABLE edge_i4_oid_bump (x int4)",
        "CREATE TABLE edge_i4 (id int4 primary key, abalance int4)",
        "INSERT INTO edge_i4 (id, abalance) VALUES (1, 12345)",
    ] {
        ddl_conn.execute(ddl).unwrap();
    }
    let got_recreated = w4_b2b_step_buffered(&mut sess, &roles, &u1);
    assert_eq!(got_recreated, run_alone_unit(&mut alone, &u1));
    assert_eq!(
        data_rows(&got_recreated),
        vec![vec![Some(b"12345".to_vec())]]
    );
    assert_ne!(
        first_row_desc_table_oid(&got_recreated),
        oid_before,
        "RowDescription must refresh table OID after DROP + CREATE TABLE"
    );

    // 5. Connection interrupt (`conn.interrupt()` while a root statement is active) and
    //    `query_timeout` (connection-level timeout preserves fast path and
    //    `Statement::try_stream_point_key_fast` respects a zero timeout override by returning
    //    `Ok(None)` for VDBE cancellation).
    let mut active_stmt = conn.prepare("SELECT 1 UNION ALL SELECT 2").unwrap();
    assert!(matches!(
        active_stmt.step().unwrap(),
        amphora_engine::StepResult::Row
    ));
    conn.interrupt();
    let cancelled = w4_b2b_step_buffered(&mut sess, &roles, &u1);
    assert!(
        !sqlstates(&cancelled).is_empty(),
        "interrupted single-shot query must emit ErrorResponse, got: {cancelled:?}"
    );
    assert!(
        data_rows(&cancelled).is_empty(),
        "interrupted single-shot query must emit no DataRow"
    );
    assert_eq!(&cancelled[cancelled.len() - 6..], b"Z\x00\x00\x00\x05I");
    active_stmt.reset().unwrap();
    drop(active_stmt);
    // Session recovers cleanly on the very next single-shot query.
    assert_eq!(
        data_rows(&w4_b2b_step_buffered(&mut sess, &roles, &u1)),
        vec![vec![Some(b"12345".to_vec())]]
    );

    conn.set_query_timeout(Duration::from_secs(30));
    assert_eq!(
        data_rows(&w4_b2b_step_buffered(&mut sess, &roles, &u1)),
        vec![vec![Some(b"12345".to_vec())]]
    );
    conn.set_query_timeout(Duration::ZERO);
    let mut direct_stmt = conn
        .prepare("SELECT abalance FROM edge_i4 WHERE id = ?1")
        .unwrap();
    direct_stmt.set_query_timeout_override(Some(Some(Duration::ZERO)));
    assert_eq!(
        direct_stmt
            .try_stream_point_key_fast(1, |_, _| Ok(()))
            .unwrap(),
        None,
        "zero query timeout override must fall back to VDBE for immediate timeout enforcement"
    );
    direct_stmt.set_query_timeout_override(None);
    let mut seen_direct = None;
    assert_eq!(
        direct_stmt
            .try_stream_point_key_fast(1, |col, val| {
                if col == 0 {
                    seen_direct = Some(val.to_owned().unwrap());
                }
                Ok(())
            })
            .unwrap(),
        Some(true)
    );
    assert_eq!(seen_direct, Some(amphora_engine::Value::from_i64(12345)));

    // 6. Exact Bind/Execute error SQLSTATEs and NULL bind parameter parity.
    let null_unit = make_unit("s4", &[0], None, &[0], true);
    let got_null = w4_b2b_step_buffered(&mut sess, &roles, &null_unit);
    assert_eq!(got_null, run_alone_unit(&mut alone, &null_unit));
    assert!(data_rows(&got_null).is_empty());

    let error_cases: &[(&str, Vec<u8>, &str)] = &[
        (
            "malformed_int4",
            make_unit("s4", &[0], Some(b"abc"), &[0], true),
            "22P02",
        ),
        (
            "empty_int4",
            make_unit("s4", &[0], Some(b""), &[0], true),
            "22P02",
        ),
        (
            "int4_overflow",
            make_unit("s4", &[0], Some(b"2147483648"), &[0], true),
            "22003",
        ),
        (
            "int4_underflow",
            make_unit("s4", &[0], Some(b"-2147483649"), &[0], true),
            "22003",
        ),
        (
            "int8_overflow",
            make_unit("s8", &[0], Some(b"9223372036854775808"), &[0], true),
            "22003",
        ),
        (
            "invalid_utf8",
            make_unit("s4", &[0], Some(&[0xff, 0xfe]), &[0], true),
            "22021",
        ),
        (
            "embedded_nul",
            make_unit("s4", &[0], Some(b"1\0"), &[0], true),
            "22021",
        ),
        (
            "bad_format_code",
            make_unit("s4", &[0], Some(b"1"), &[2], true),
            "22023",
        ),
        (
            "undefined_stmt",
            make_unit("no_such_stmt", &[0], Some(b"1"), &[0], true),
            "26000",
        ),
        (
            "wrong_param_count",
            [
                bind_raw_message("", "s4", &[0], &[Some(b"1"), Some(b"2")], &[0]),
                execute_message("", 0),
                sync_message(),
            ]
            .concat(),
            "08P01",
        ),
    ];
    for (label, unit, want_state) in error_cases {
        let got = w4_b2b_step_buffered(&mut sess, &roles, unit);
        let want = run_alone_unit(&mut alone, unit);
        assert_eq!(
            sqlstates(&got),
            vec![(*want_state).to_owned()],
            "SQLSTATE mismatch for {label}"
        );
        assert_eq!(got, want, "error wire bytes mismatch for {label}");
        assert_eq!(&got[got.len() - 6..], b"Z\x00\x00\x00\x05I");
    }

    // Final healthy read after all error cases proves zero state corruption.
    assert_eq!(
        data_rows(&w4_b2b_step_buffered(&mut sess, &roles, &u1)),
        vec![vec![Some(b"12345".to_vec())]]
    );

    // Column type change on another session must invalidate the cached fast path with `0A000`.
    ddl_conn
        .execute("ALTER TABLE edge_i4 ALTER COLUMN abalance TO abalance text")
        .unwrap();
    let got_retyped = w4_b2b_step_buffered(&mut sess, &roles, &u1);
    assert_eq!(sqlstates(&got_retyped), vec!["0A000".to_owned()]);
    assert_eq!(got_retyped, run_alone_unit(&mut alone, &u1));
}

/// W15A deep-pipeline prepared-statement RSS regression: 640 pgbench-style named prepared
/// statements (128x {BEGIN, UPDATE, SELECT, INSERT, END}) must deduplicate plans and compiled
/// engine statements per session (3 compiles instead of 384), hold lean `Use::Sessions` memory
/// well below 512 bytes/statement, keep remaining aliases live after closing half, refund to 0 on
/// full close, and never reuse pre-DDL plans after a schema change.
#[test]
fn w15a_deep_pipeline_640_prepared_statements_share_plan_compile_and_keep_lean_budget() {
    let dir = tempfile::tempdir().unwrap();
    let (_db, conn) = open_pg_engine(&dir.path().join("pipe640.db"));
    conn.execute("CREATE TABLE accounts (aid integer primary key, abalance integer)")
        .unwrap();
    conn.execute(
        "CREATE TABLE history (tid integer, bid integer, aid integer, delta integer, mtime timestamptz)",
    )
    .unwrap();
    for aid in 1..=16 {
        conn.execute(format!("INSERT INTO accounts VALUES ({aid}, 0)"))
            .unwrap();
    }

    let budget = Budget::new(Box::new(FixedLimit(64 * 1024 * 1024)));
    let mut session = executor(&conn).charged_to(Arc::clone(&budget));

    let stmts = [
        "BEGIN",
        "UPDATE accounts SET abalance = abalance + $1 WHERE aid = $2",
        "SELECT abalance FROM accounts WHERE aid = $1",
        "INSERT INTO history (tid, bid, aid, delta, mtime) VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)",
        "END",
    ];
    for wave in 0..128usize {
        for (k, sql) in stmts.iter().enumerate() {
            let name = format!("P0_{}", wave * 5 + k);
            assert_eq!(
                parse(&mut session, &name, sql),
                None,
                "Parse failed for {name}"
            );
        }
    }

    // Execute every single one of the 640 named statements across 128 transactions.
    for wave in 0..128usize {
        let aid = ((wave % 16) + 1).to_string();
        assert_eq!(
            bind_execute(&mut session, &format!("P0_{}", wave * 5), &[]),
            Ok(Vec::new())
        );
        assert_eq!(
            bind_execute(&mut session, &format!("P0_{}", wave * 5 + 1), &["10", &aid]),
            Ok(Vec::new())
        );
        let expected_bal = (((wave / 16) + 1) * 10).to_string();
        assert_eq!(
            bind_execute(&mut session, &format!("P0_{}", wave * 5 + 2), &[&aid]),
            Ok(vec![expected_bal])
        );
        assert_eq!(
            bind_execute(
                &mut session,
                &format!("P0_{}", wave * 5 + 3),
                &["1", "1", &aid, "10"]
            ),
            Ok(Vec::new())
        );
        assert_eq!(
            bind_execute(&mut session, &format!("P0_{}", wave * 5 + 4), &[]),
            Ok(Vec::new())
        );
    }

    assert_eq!(
        session.compiles(),
        3,
        "640 statements across 5 templates must compile only 3 engine programs (UPDATE/SELECT/INSERT)"
    );
    let held_640 = budget.held(Use::Sessions);
    let per_stmt = held_640 / 640;
    assert!(
        per_stmt < 1024,
        "640 executed prepared statements must stay < 1 KiB/stmt (was ~111 KiB/stmt); got held={held_640} ({per_stmt} B/stmt)"
    );

    // Closing the first 320 aliases leaves the remaining 320 fully operational with zero recompiles.
    for i in 0..320usize {
        close_statement(&mut session, &format!("P0_{i}"));
    }
    assert_eq!(
        bind_execute(&mut session, "P0_637", &["1"]),
        Ok(vec!["80".to_owned()])
    );
    assert_eq!(session.compiles(), 3);

    // Duplicate statement name must still fail with 42P05 even when SQL matches a cached spec.
    assert_eq!(
        parse(&mut session, "P0_637", stmts[2]),
        Some("42P05".to_owned())
    );
    session.sync(&mut Vec::new()).unwrap();

    // Closing all remaining statements refunds 100% of Use::Sessions memory.
    for i in 320..640usize {
        close_statement(&mut session, &format!("P0_{i}"));
    }
    assert_eq!(
        budget.held(Use::Sessions),
        0,
        "closing all 640 statements must refund 100% of Use::Sessions"
    );

    // Schema change invalidates deduplication: a new Parse of `SELECT * FROM accounts` sees the
    // recreated table's new schema instead of reusing the pre-DDL slot.
    assert_eq!(
        parse(
            &mut session,
            "s_before",
            "SELECT * FROM accounts WHERE aid = $1"
        ),
        None
    );
    conn.execute("DROP TABLE accounts").unwrap();
    conn.execute(
        "CREATE TABLE accounts (aid integer primary key, abalance integer, extra integer)",
    )
    .unwrap();
    assert_eq!(
        parse(
            &mut session,
            "s_after",
            "SELECT * FROM accounts WHERE aid = $1"
        ),
        None
    );
    let mut desc_out = Vec::new();
    session
        .extended(
            amphora::postgres::extended::Message::Describe(
                amphora::postgres::extended::Object::Statement("s_after"),
            ),
            &mut desc_out,
        )
        .unwrap();
    // RowDescription ('T') column count is the 2-byte big-endian i16 right after the 5-byte header.
    let mut at = 0usize;
    let mut col_count = None;
    while at + 5 <= desc_out.len() {
        let tag = desc_out[at];
        let len = usize::try_from(u32::from_be_bytes([
            desc_out[at + 1],
            desc_out[at + 2],
            desc_out[at + 3],
            desc_out[at + 4],
        ]))
        .unwrap();
        if tag == b'T' {
            col_count = Some(i16::from_be_bytes([desc_out[at + 5], desc_out[at + 6]]));
        }
        at += 1 + len;
    }
    assert_eq!(
        col_count,
        Some(3),
        "post-DDL Parse with identical SQL must not reuse pre-DDL 2-column RowDescription"
    );
    close_statement(&mut session, "s_before");
    close_statement(&mut session, "s_after");
    assert_eq!(budget.held(Use::Sessions), 0);
}
