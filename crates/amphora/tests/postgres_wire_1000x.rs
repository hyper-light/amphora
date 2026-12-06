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

use amphora::postgres::execute::{self, Executor};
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
