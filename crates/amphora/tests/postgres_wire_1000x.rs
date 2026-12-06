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
    let newest = conn.last_versioned_commit_ts();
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
