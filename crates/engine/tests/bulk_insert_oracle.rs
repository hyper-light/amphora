//! Sequential-semantics oracle pinning suite for multi-row `INSERT` and `UPSERT`
//! (`T-T1.7.1`, `AC-T1.8.6`, `T-T1.3.2`, `T-PG.9.3`).
//!
//! Pins exact row-at-a-time SQLite 3.54.1 and PostgreSQL 19 (`REL_19_0`, matching
//! `vendor/postgres`, `docs/design/postgres.md`) semantics across WAL and versioned
//! storage backends so downstream sorted-batch bulk-insert (`W4-B2`), upsert (`W4-B3`),
//! and protocol pipeline-fusion (`W4-D1`) optimizations cannot alter observable row
//! order, error precedence, types, triggers, sequences, or counters.

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, LimboError, Numeric, OpenOptions,
    PlatformIO, PostgresDialect, SqliteDialect, Value, IO,
};
use amphora_engine_parser::ast::ResolveType;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use tempfile::TempDir;

#[derive(Debug, Clone, Copy)]
enum DialectKind {
    Sqlite,
    Postgres,
}

#[derive(Debug, Clone, Copy)]
enum Backend {
    Wal,
    Versioned,
}

const BACKENDS: [Backend; 2] = [Backend::Wal, Backend::Versioned];
const DIALECTS: [DialectKind; 2] = [DialectKind::Sqlite, DialectKind::Postgres];

struct TestDb {
    _dir: TempDir,
    _db: Arc<Database>,
    conn: Arc<Connection>,
}

fn open_db(dialect: DialectKind, backend: Backend, opts: DatabaseOpts) -> TestDb {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("oracle.db");
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let d: Arc<dyn Dialect> = match dialect {
        DialectKind::Sqlite => Arc::new(SqliteDialect),
        DialectKind::Postgres => Arc::new(PostgresDialect::new()),
    };
    let open_opts = OpenOptions::new(d).db_opts(opts);
    let db = Database::open(io, path.to_str().unwrap(), open_opts).unwrap();
    let connect_opts = match backend {
        Backend::Wal => ConnectOpts::new(),
        Backend::Versioned => ConnectOpts::new().with_versioned_storage(),
    };
    let conn = db.connect(connect_opts).unwrap();
    TestDb {
        _dir: dir,
        _db: db,
        conn,
    }
}

fn default_opts() -> DatabaseOpts {
    DatabaseOpts::new()
        .with_without_rowid(true)
        .with_generated_columns(true)
}

fn query(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn int(v: i64) -> Value {
    Value::from_i64(v)
}

fn text(s: &'static str) -> Value {
    Value::from_text(s)
}

fn owned_text(s: String) -> Value {
    Value::from_text(s)
}

/// Strict typed equality over `Value`: checks both SQL storage class and payload so
/// `Integer(30)` never matches `Text("30")` or `Float(30.0)` and `Null` never matches
/// `Text("NULL")`.
fn assert_value_typed_eq(actual: &Value, expected: &Value, ctx: &str) {
    match (actual, expected) {
        (Value::Null, Value::Null) => {}
        (Value::Numeric(Numeric::Integer(a)), Value::Numeric(Numeric::Integer(b))) => {
            assert_eq!(a, b, "{ctx}: integer value mismatch");
        }
        (Value::Numeric(Numeric::Float(a)), Value::Numeric(Numeric::Float(b))) => {
            assert_eq!(
                f64::from(*a).to_bits(),
                f64::from(*b).to_bits(),
                "{ctx}: float value mismatch: actual={actual:?} vs expected={expected:?}"
            );
        }
        (Value::Text(a), Value::Text(b)) => {
            assert_eq!(a.as_str(), b.as_str(), "{ctx}: text value mismatch");
        }
        (Value::Blob(a), Value::Blob(b)) => {
            assert_eq!(a.as_slice(), b.as_slice(), "{ctx}: blob value mismatch");
        }
        _ => panic!(
            "{ctx}: SQL storage class mismatch: actual={actual:?} ({:?}) vs expected={expected:?} ({:?})",
            actual.value_type(),
            expected.value_type(),
        ),
    }
}

fn assert_rows_typed(actual: &[Vec<Value>], expected: &[Vec<Value>], ctx: &str) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "{ctx}: row count mismatch\n  actual:   {actual:?}\n  expected: {expected:?}"
    );
    for (row_idx, (got_row, want_row)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(
            got_row.len(),
            want_row.len(),
            "{ctx}: row {row_idx} column count mismatch\n  actual:   {got_row:?}\n  expected: {want_row:?}"
        );
        for (col_idx, (got_val, want_val)) in got_row.iter().zip(want_row.iter()).enumerate() {
            assert_value_typed_eq(
                got_val,
                want_val,
                &format!("{ctx} row {row_idx} col {col_idx}"),
            );
        }
    }
}

fn assert_query_typed(conn: &Arc<Connection>, sql: &str, expected: &[Vec<Value>], ctx: &str) {
    let actual = query(conn, sql);
    assert_rows_typed(&actual, expected, ctx);
}

fn scalar_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
    let rows = query(conn, sql);
    assert_eq!(rows.len(), 1, "expected 1 row for `{sql}`, got {rows:?}");
    assert_eq!(
        rows[0].len(),
        1,
        "expected 1 column for `{sql}`, got {rows:?}"
    );
    match &rows[0][0] {
        Value::Numeric(Numeric::Integer(i)) => *i,
        other => panic!("expected integer for `{sql}`, got {other:?}"),
    }
}

fn assert_integrity_ok(conn: &Arc<Connection>, ctx: &str) {
    assert_query_typed(
        conn,
        "PRAGMA integrity_check",
        &[vec![text("ok")]],
        &format!("{ctx}: PRAGMA integrity_check must report ok"),
    );
}

fn assert_pg_cardinality_err(err: LimboError, ctx: &str) {
    match err {
        LimboError::Postgres { sqlstate, message } => {
            assert_eq!(
                sqlstate, "21000",
                "{ctx}: expected PostgreSQL SQLSTATE 21000 (cardinality_violation), got {sqlstate} ({message})"
            );
        }
        other => panic!(
            "{ctx}: expected LimboError::Postgres {{ sqlstate: \"21000\", .. }}, got {other:?}"
        ),
    }
}

fn assert_unique_err(err: LimboError, expected_target: &str, ctx: &str) {
    assert_eq!(err.sqlite_result_code(), 19, "{ctx}: {err:?}");
    match err {
        LimboError::Constraint(msg) => {
            assert_eq!(
                msg,
                format!("UNIQUE constraint failed: {expected_target}"),
                "{ctx}: unexpected constraint message"
            );
        }
        other => panic!("{ctx}: expected Constraint(UNIQUE), got {other:?}"),
    }
}

fn assert_not_null_err(err: LimboError, expected_target: &str, ctx: &str) {
    assert_eq!(err.sqlite_result_code(), 19, "{ctx}: {err:?}");
    match err {
        LimboError::Constraint(msg) => {
            assert_eq!(
                msg,
                format!("NOT NULL constraint failed: {expected_target}"),
                "{ctx}: unexpected constraint message"
            );
        }
        other => panic!("{ctx}: expected Constraint(NOT NULL), got {other:?}"),
    }
}

fn assert_check_err(err: LimboError, expected_substr: &str, ctx: &str) {
    assert_eq!(err.sqlite_result_code(), 19, "{ctx}: {err:?}");
    match err {
        LimboError::Constraint(msg) => {
            assert!(
                msg.starts_with("CHECK constraint failed:") && msg.contains(expected_substr),
                "{ctx}: expected CHECK constraint containing `{expected_substr}`, got `{msg}`"
            );
        }
        other => panic!("{ctx}: expected Constraint(CHECK), got {other:?}"),
    }
}

fn assert_fk_err(err: LimboError, ctx: &str) {
    assert_eq!(err.sqlite_result_code(), 19, "{ctx}: {err:?}");
    assert!(
        matches!(err, LimboError::ForeignKeyConstraint(_)),
        "{ctx}: expected ForeignKeyConstraint, got {err:?}"
    );
}

/// Case 1 (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Do: insert forward-referencing, reverse-referencing, self-looping, multi-hop chain,
/// and broken-parent rows into a self-referencing FK table in single multi-row `INSERT`s
/// with `PRAGMA foreign_keys = ON`, across SQLite and PostgreSQL dialects and WAL/Versioned.
/// Expect: forward `(1,NULL),(2,1)`, reversed `(4,3),(3,NULL)`, self-loop `(5,5)`, and
/// reverse 4-node chain all succeed (SQLite 3.54.1 & PG 19 end-of-statement immediate FK);
/// broken `(6,NULL),(7,999)` fails with `ForeignKeyConstraint` and rolls back row 6.
#[test]
fn oracle_01_self_referencing_fk_multi_row_insert() {
    for dialect in DIALECTS {
        for backend in BACKENDS {
            let ctx = format!("{dialect:?}/{backend:?}");
            let db = open_db(dialect, backend, default_opts());
            let conn = &db.conn;
            conn.execute("PRAGMA foreign_keys = ON").unwrap();
            conn.execute("CREATE TABLE n(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES n(id))")
                .unwrap();

            conn.execute("INSERT INTO n VALUES (1, NULL), (2, 1)")
                .unwrap();
            assert_eq!(conn.changes(), 2, "{ctx}");
            assert_query_typed(
                conn,
                "SELECT id, parent FROM n ORDER BY id",
                &[vec![int(1), Value::Null], vec![int(2), int(1)]],
                &format!("{ctx}: forward self-ref"),
            );

            conn.execute("INSERT INTO n VALUES (4, 3), (3, NULL)")
                .unwrap();
            assert_eq!(conn.changes(), 2, "{ctx}");
            assert_query_typed(
                conn,
                "SELECT id, parent FROM n ORDER BY id",
                &[
                    vec![int(1), Value::Null],
                    vec![int(2), int(1)],
                    vec![int(3), Value::Null],
                    vec![int(4), int(3)],
                ],
                &format!("{ctx}: reversed self-ref"),
            );

            conn.execute("INSERT INTO n VALUES (5, 5)").unwrap();
            assert_query_typed(
                conn,
                "SELECT id, parent FROM n WHERE id = 5",
                &[vec![int(5), int(5)]],
                &format!("{ctx}: self-loop"),
            );

            let err = conn
                .execute("INSERT INTO n VALUES (6, NULL), (7, 999)")
                .unwrap_err();
            assert_fk_err(err, &ctx);
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM n"),
                5,
                "{ctx}: broken self-ref must roll back row 6"
            );

            conn.execute("INSERT INTO n VALUES (14, 13), (13, 12), (12, 11), (11, NULL)")
                .unwrap();
            assert_eq!(conn.changes(), 4, "{ctx}");
            assert_query_typed(
                conn,
                "SELECT id, parent FROM n WHERE id >= 11 ORDER BY id",
                &[
                    vec![int(11), Value::Null],
                    vec![int(12), int(11)],
                    vec![int(13), int(12)],
                    vec![int(14), int(13)],
                ],
                &format!("{ctx}: reverse chain"),
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Case 2 (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: insert mixed `NULL` and explicit integer rowids in one multi-row `INSERT` under SQLite
/// dialect (ascending, non-monotonic, and negative-to-next cases).
/// Expect: SQLite 3.54.1 row-order allocation `(1, 100, 101)`, `(50, 51, 10, 52)`,
/// and `(-10, -9)`, with exact `last_insert_rowid()` and `changes()`.
#[test]
fn oracle_02_mixed_explicit_and_null_rowids_sqlite() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;

        conn.execute("CREATE TABLE t1(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t1(id, x) VALUES (NULL, 'a'), (100, 'b'), (NULL, 'c')")
            .unwrap();
        assert_eq!(conn.changes(), 3, "{ctx}");
        assert_eq!(conn.last_insert_rowid(), 101, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, x FROM t1 ORDER BY x",
            &[
                vec![int(1), text("a")],
                vec![int(100), text("b")],
                vec![int(101), text("c")],
            ],
            &format!("{ctx}: NULL, 100, NULL -> 1, 100, 101"),
        );

        conn.execute("CREATE TABLE t2(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t2(id, x) VALUES (50, 'a'), (NULL, 'b'), (10, 'c'), (NULL, 'd')")
            .unwrap();
        assert_eq!(conn.changes(), 4, "{ctx}");
        assert_eq!(conn.last_insert_rowid(), 52, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, x FROM t2 ORDER BY x",
            &[
                vec![int(50), text("a")],
                vec![int(51), text("b")],
                vec![int(10), text("c")],
                vec![int(52), text("d")],
            ],
            &format!("{ctx}: 50, NULL, 10, NULL -> 50, 51, 10, 52"),
        );

        conn.execute("CREATE TABLE t3(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t3(id, x) VALUES (-10, 'neg'), (NULL, 'next')")
            .unwrap();
        assert_eq!(conn.last_insert_rowid(), -9, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, x FROM t3 ORDER BY id",
            &[vec![int(-10), text("neg")], vec![int(-9), text("next")]],
            &format!("{ctx}: -10, NULL -> -10, -9"),
        );

        conn.execute("CREATE TABLE t4(a TEXT)").unwrap();
        conn.execute("INSERT INTO t4(rowid, a) VALUES (NULL, 'a'), (100, 'b'), (NULL, 'c')")
            .unwrap();
        assert_eq!(conn.last_insert_rowid(), 101, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT rowid, a FROM t4 ORDER BY a",
            &[
                vec![int(1), text("a")],
                vec![int(100), text("b")],
                vec![int(101), text("c")],
            ],
            &format!("{ctx}: implicit rowid NULL, 100, NULL -> 1, 100, 101"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 2, rolled back (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: under SQLite dialect, take an auto rowid after an explicit negative one, then
/// `ROLLBACK TO` a savepoint, `ROLLBACK`, and take auto rowids again.
/// Expect: SQLite 3.54.1 numbering of what the table holds after each rollback: `-9` again after
/// `ROLLBACK TO` (the table holds `-10`), and `1` after `ROLLBACK` (the table is empty).
#[test]
fn oracle_02_negative_rowids_after_rollback_and_rollback_to_sqlite() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();

        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (-10, 'neg')").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        conn.execute("INSERT INTO t(x) VALUES ('undone')").unwrap();
        assert_eq!(conn.last_insert_rowid(), -9, "{ctx}: before ROLLBACK TO");
        conn.execute("ROLLBACK TO s").unwrap();
        conn.execute("INSERT INTO t(x) VALUES ('kept')").unwrap();
        assert_eq!(conn.last_insert_rowid(), -9, "{ctx}: after ROLLBACK TO");
        assert_query_typed(
            conn,
            "SELECT id, x FROM t ORDER BY id",
            &[vec![int(-10), text("neg")], vec![int(-9), text("kept")]],
            &format!("{ctx}: rows after ROLLBACK TO"),
        );
        conn.execute("ROLLBACK").unwrap();

        conn.execute("INSERT INTO t(x) VALUES ('first')").unwrap();
        assert_eq!(conn.last_insert_rowid(), 1, "{ctx}: after ROLLBACK");
        assert_query_typed(
            conn,
            "SELECT id, x FROM t",
            &[vec![int(1), text("first")]],
            &format!("{ctx}: rows after ROLLBACK"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Inserts `(-10, 'neg'), (NULL, 'next')` into `table` and expects SQLite 3.54.1's numbering of a
/// table that held no rows before it: the auto rowid is one past `-10`.
fn assert_negative_then_auto_rowid(conn: &Arc<Connection>, table: &str, ctx: &str) {
    conn.execute(format!(
        "INSERT INTO {table}(id, x) VALUES (-10, 'neg'), (NULL, 'next')"
    ))
    .unwrap();
    assert_eq!(conn.last_insert_rowid(), -9, "{ctx}");
    assert_query_typed(
        conn,
        &format!("SELECT id, x FROM {table} ORDER BY id"),
        &[vec![int(-10), text("neg")], vec![int(-9), text("next")]],
        ctx,
    );
}

/// Case 2, an empty table left empty by a rollback (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: under SQLite dialect, take auto rowids that a failed autocommit `CHECK`, a `ROLLBACK`, or a
/// `ROLLBACK TO` then undo, so the table holds no rows again; then insert `(-10), (NULL)`.
/// Expect: SQLite 3.54.1 numbers the auto rowid `-9`, one past the only rowid the table holds,
/// as for a table that never held a row.
#[test]
fn oracle_02_negative_rowid_after_rollbacks_to_empty_table_sqlite() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;
        for table in ["c_multi", "c_single", "r", "rt"] {
            conn.execute(format!(
                "CREATE TABLE {table}(id INTEGER PRIMARY KEY, x TEXT CHECK (x <> 'bad'))"
            ))
            .unwrap();
        }

        let err = conn
            .execute("INSERT INTO c_multi(x) VALUES ('ok'), ('bad')")
            .unwrap_err();
        assert_check_err(err, "x <> 'bad'", &format!("{ctx}: multi-row CHECK"));
        assert_negative_then_auto_rowid(
            conn,
            "c_multi",
            &format!("{ctx}: after a failed multi-row autocommit CHECK"),
        );

        let err = conn
            .execute("INSERT INTO c_single(x) VALUES ('bad')")
            .unwrap_err();
        assert_check_err(err, "x <> 'bad'", &format!("{ctx}: single-row CHECK"));
        assert_negative_then_auto_rowid(
            conn,
            "c_single",
            &format!("{ctx}: after a failed single-row autocommit CHECK"),
        );

        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO r(x) VALUES ('undone')").unwrap();
        conn.execute("ROLLBACK").unwrap();
        assert_negative_then_auto_rowid(conn, "r", &format!("{ctx}: after ROLLBACK"));

        conn.execute("BEGIN").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        conn.execute("INSERT INTO rt(x) VALUES ('undone')").unwrap();
        conn.execute("ROLLBACK TO s").unwrap();
        assert_negative_then_auto_rowid(conn, "rt", &format!("{ctx}: after ROLLBACK TO"));
        conn.execute("COMMIT").unwrap();
        assert_query_typed(
            conn,
            "SELECT id, x FROM rt ORDER BY id",
            &[vec![int(-10), text("neg")], vec![int(-9), text("next")]],
            &format!("{ctx}: rows committed after ROLLBACK TO"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 2, a rowid `0` undone by `ROLLBACK TO` then `ROLLBACK` (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: under SQLite dialect, `BEGIN; INSERT (0); SAVEPOINT s; INSERT (5); ROLLBACK TO s;
/// ROLLBACK;`, then `INSERT (-10)` and `INSERT (NULL)` as separate statements.
/// Expect: SQLite 3.54.1 numbers the auto rowid `-9`: the rolled-back `0` leaves no trace.
#[test]
fn oracle_02_rowid_zero_undone_by_rollback_to_then_rollback_sqlite() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();

        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO t VALUES (0, 'zero')").unwrap();
        conn.execute("SAVEPOINT s").unwrap();
        conn.execute("INSERT INTO t VALUES (5, 'five')").unwrap();
        conn.execute("ROLLBACK TO s").unwrap();
        conn.execute("ROLLBACK").unwrap();

        conn.execute("INSERT INTO t VALUES (-10, 'neg')").unwrap();
        conn.execute("INSERT INTO t(x) VALUES ('next')").unwrap();
        assert_eq!(conn.last_insert_rowid(), -9, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, x FROM t ORDER BY id",
            &[vec![int(-10), text("neg")], vec![int(-9), text("next")]],
            &format!("{ctx}: rows after the undone rowid 0"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

fn explain_has_bulk_insert(conn: &Arc<Connection>, sql: &str) -> bool {
    query(conn, &format!("EXPLAIN {sql}"))
        .into_iter()
        .any(|row| matches!(row.get(1), Some(Value::Text(op)) if op.as_str() == "BulkInsert"))
}

/// Case 2 at the least rowid (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: under SQLite dialect, insert rowid `-9223372036854775808` (`i64::MIN`, SQLite's least
/// rowid, a literal so the statement runs as one `BulkInsert`) then `NULL`, in one statement, on
/// a fresh table and on a table whose only auto rowid a `ROLLBACK` undid; and on a table holding
/// only a committed `i64::MIN`, insert two `NULL`s in their own statement.
/// Expect: SQLite 3.54.1 numbers the first auto rowid `-9223372036854775807`, one past
/// `i64::MIN`.
#[test]
fn oracle_02_least_rowid_then_auto_rowid_sqlite() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;
        for table in ["fresh", "rolled", "committed"] {
            conn.execute(format!(
                "CREATE TABLE {table}(id INTEGER PRIMARY KEY, x TEXT)"
            ))
            .unwrap();
        }
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO rolled(x) VALUES ('undone')")
            .unwrap();
        conn.execute("ROLLBACK").unwrap();

        for table in ["fresh", "rolled"] {
            let ctx = format!("{ctx}/{table}");
            let insert = format!(
                "INSERT INTO {table}(id, x) VALUES (-9223372036854775808, 'least'), (NULL, 'next')"
            );
            assert!(
                explain_has_bulk_insert(conn, &insert),
                "{ctx}: the statement must run as a BulkInsert"
            );
            conn.execute(insert).unwrap();
            assert_eq!(conn.last_insert_rowid(), i64::MIN + 1, "{ctx}");
            assert_query_typed(
                conn,
                &format!("SELECT id, x FROM {table} ORDER BY id"),
                &[
                    vec![int(i64::MIN), text("least")],
                    vec![int(i64::MIN + 1), text("next")],
                ],
                &format!("{ctx}: least rowid then NULL"),
            );
        }

        let ctx = format!("{ctx}/committed");
        conn.execute("INSERT INTO committed VALUES (-9223372036854775808, 'least')")
            .unwrap();
        let insert = "INSERT INTO committed(x) VALUES ('next'), ('after')";
        assert!(
            explain_has_bulk_insert(conn, insert),
            "{ctx}: the statement must run as a BulkInsert"
        );
        conn.execute(insert).unwrap();
        assert_eq!(conn.last_insert_rowid(), i64::MIN + 2, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, x FROM committed ORDER BY id",
            &[
                vec![int(i64::MIN), text("least")],
                vec![int(i64::MIN + 1), text("next")],
                vec![int(i64::MIN + 2), text("after")],
            ],
            &format!("{ctx}: committed least rowid then NULL"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 2 PG counterpart (`T-PG.9.3`, `T-T1.7.1`):
/// Do: insert `(1, 'a'), (NULL, 'b'), (3, 'c')` into a PostgreSQL-dialect `INTEGER PRIMARY KEY`
/// table (where `PRIMARY KEY` implies `NOT NULL`).
/// Expect: `NOT NULL constraint failed: t.id` and atomic rollback of row 1.
#[test]
fn oracle_02_pg_rowid_alias_pk_rejects_null_in_multi_row_insert() {
    for backend in BACKENDS {
        let ctx = format!("Postgres/{backend:?}");
        let db = open_db(DialectKind::Postgres, backend, default_opts());
        let conn = &db.conn;
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();
        let err = conn
            .execute("INSERT INTO t(id, x) VALUES (1, 'a'), (NULL, 'b'), (3, 'c')")
            .unwrap_err();
        assert_not_null_err(err, "t.id", &ctx);
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM t"),
            0,
            "{ctx}: row 1 must be rolled back"
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 3 (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Do: run every pairwise cross-row and same-row ordering combination of `UNIQUE` (PK and
/// secondary), `CHECK`, and `NOT NULL` failures across a multi-row `INSERT` (including
/// intra-batch `UNIQUE` on row 2 before `CHECK` on row 3).
/// Expect: lowest-row-index violation always wins across all constraint kinds, same-row
/// order is `NOT NULL` -> `CHECK` -> `UNIQUE` (verified on SQLite 3.54.1), and every failed
/// statement leaves the table unchanged.
#[test]
fn oracle_03_cross_constraint_lowest_row_index_precedence() {
    for dialect in DIALECTS {
        for backend in BACKENDS {
            let ctx = format!("{dialect:?}/{backend:?}");
            let db = open_db(dialect, backend, default_opts());
            let conn = &db.conn;
            conn.execute(
                "CREATE TABLE u(a INTEGER PRIMARY KEY, b INTEGER UNIQUE, c INTEGER NOT NULL CHECK (c > 0))",
            )
            .unwrap();
            conn.execute("INSERT INTO u VALUES (1, 1, 1)").unwrap();

            let err = conn
                .execute("INSERT INTO u VALUES (2, 1, 1), (3, 3, -1)")
                .unwrap_err();
            assert_unique_err(err, "u.b", &format!("{ctx} row1 UNIQUE vs row2 CHECK"));
            assert_query_typed(
                conn,
                "SELECT a, b, c FROM u ORDER BY a",
                &[vec![int(1), int(1), int(1)]],
                &format!("{ctx}: first failed multi-row statement must leave table unchanged"),
            );

            let err = conn
                .execute("INSERT INTO u VALUES (2, 2, -1), (3, 1, 1)")
                .unwrap_err();
            assert_check_err(err, "c > 0", &format!("{ctx} row1 CHECK vs row2 UNIQUE"));

            let err = conn
                .execute("INSERT INTO u VALUES (2, 1, 1), (3, 3, NULL)")
                .unwrap_err();
            assert_unique_err(err, "u.b", &format!("{ctx} row1 UNIQUE vs row2 NOT NULL"));

            let err = conn
                .execute("INSERT INTO u VALUES (2, 2, NULL), (3, 1, 1)")
                .unwrap_err();
            assert_not_null_err(err, "u.c", &format!("{ctx} row1 NOT NULL vs row2 UNIQUE"));

            let err = conn
                .execute("INSERT INTO u VALUES (2, 2, -5), (3, 3, NULL)")
                .unwrap_err();
            assert_check_err(err, "c > 0", &format!("{ctx} row1 CHECK vs row2 NOT NULL"));

            let err = conn
                .execute("INSERT INTO u VALUES (2, 2, NULL), (3, 3, -5)")
                .unwrap_err();
            assert_not_null_err(err, "u.c", &format!("{ctx} row1 NOT NULL vs row2 CHECK"));

            let err = conn
                .execute("INSERT INTO u VALUES (2, 20, 1), (3, 20, 1), (4, 40, -1)")
                .unwrap_err();
            assert_unique_err(
                err,
                "u.b",
                &format!("{ctx} intra-batch row2 secondary UNIQUE vs row3 CHECK"),
            );

            let err = conn
                .execute("INSERT INTO u VALUES (2, 20, 1), (2, 30, 1), (4, 40, -1)")
                .unwrap_err();
            assert_unique_err(
                err,
                "u.a",
                &format!("{ctx} intra-batch row2 PK UNIQUE vs row3 CHECK"),
            );

            let err = conn
                .execute("INSERT INTO u VALUES (2, 1, NULL)")
                .unwrap_err();
            assert_not_null_err(err, "u.c", &format!("{ctx} same-row NOT NULL vs UNIQUE"));

            let err = conn.execute("INSERT INTO u VALUES (2, 1, -1)").unwrap_err();
            assert_check_err(err, "c > 0", &format!("{ctx} same-row CHECK vs UNIQUE"));

            let err = conn
                .execute("INSERT INTO u VALUES (1, 99, 1), (2, 1, 1), (3, 3, -1)")
                .unwrap_err();
            assert_unique_err(err, "u.a", &format!("{ctx} row1 PK vs row2 secondary"));

            let err = conn
                .execute("INSERT INTO u VALUES (2, 1, 1), (1, 99, 1), (3, 3, -1)")
                .unwrap_err();
            assert_unique_err(err, "u.b", &format!("{ctx} row1 secondary vs row2 PK"));

            assert_query_typed(
                conn,
                "SELECT a, b, c FROM u ORDER BY a",
                &[vec![int(1), int(1), int(1)]],
                &format!("{ctx}: failed statements must not mutate table"),
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Case 4 SQLite (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: hit the same conflict key multiple times inside one `INSERT ... ON CONFLICT DO UPDATE`
/// statement under SQLite dialect (existing row, from empty table, non-commutative order check,
/// and `INTEGER PRIMARY KEY`).
/// Expect: SQLite 3.54.1 row-order accumulation (`n = 3` with `changes() == 2`, `n = 7` from
/// empty, `123` for non-commutative `n * 10 + excluded.n`).
#[test]
fn oracle_04_intra_batch_double_on_conflict_do_update_sqlite() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;

        conn.execute("CREATE TABLE c(k TEXT PRIMARY KEY, n INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO c VALUES ('a', 0)").unwrap();
        conn.execute(
            "INSERT INTO c VALUES ('a', 1), ('a', 2) ON CONFLICT(k) DO UPDATE SET n = n + excluded.n",
        )
        .unwrap();
        assert_eq!(conn.changes(), 2, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT k, n FROM c WHERE k = 'a'",
            &[vec![text("a"), int(3)]],
            &format!("{ctx}: double hit on existing key accumulates in order"),
        );

        conn.execute(
            "INSERT INTO c VALUES ('b', 1), ('b', 2), ('b', 4) ON CONFLICT(k) DO UPDATE SET n = n + excluded.n",
        )
        .unwrap();
        assert_query_typed(
            conn,
            "SELECT k, n FROM c WHERE k = 'b'",
            &[vec![text("b"), int(7)]],
            &format!("{ctx}: insert + two updates on fresh key"),
        );

        conn.execute(
            "INSERT INTO c VALUES ('ord', 1), ('ord', 2), ('ord', 3) ON CONFLICT(k) DO UPDATE SET n = n * 10 + excluded.n",
        )
        .unwrap();
        assert_query_typed(
            conn,
            "SELECT k, n FROM c WHERE k = 'ord'",
            &[vec![text("ord"), int(123)]],
            &format!("{ctx}: non-commutative DO UPDATE proves exact input row order"),
        );

        conn.execute("CREATE TABLE ci(id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        conn.execute(
            "INSERT INTO ci VALUES (10, 1), (10, 2), (10, 3) ON CONFLICT(id) DO UPDATE SET n = n * 10 + excluded.n",
        )
        .unwrap();
        assert_query_typed(
            conn,
            "SELECT id, n FROM ci",
            &[vec![int(10), int(123)]],
            &format!("{ctx}: rowid-alias PK triple hit"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 4 PostgreSQL baseline (`T-PG.9.3`, `T-T1.7.1`,
/// `vendor/postgres/src/test/regress/sql/insert_conflict.sql:464-488`):
/// Do: run PostgreSQL 19 multi-row `ON CONFLICT DO NOTHING` with intra-batch duplicates
/// (first row wins) and disjoint single-hit `ON CONFLICT DO UPDATE` under `PostgresDialect`.
/// See `oracle_04_pg_intra_batch_double_do_update_cardinality_21000` for the executable
/// SQLSTATE `21000` double-`DO UPDATE` conformance target (`W4-B3`).
#[test]
fn oracle_04_pg_on_conflict_do_nothing_self_conflict_and_single_hit_do_update() {
    for backend in BACKENDS {
        let ctx = format!("Postgres/{backend:?}");
        let db = open_db(DialectKind::Postgres, backend, default_opts());
        let conn = &db.conn;

        conn.execute("CREATE TABLE selfconflict(f1 INTEGER PRIMARY KEY, f2 INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO selfconflict VALUES (1, 1), (1, 2) ON CONFLICT DO NOTHING")
            .unwrap();
        assert_eq!(conn.changes(), 1, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT f1, f2 FROM selfconflict ORDER BY f1",
            &[vec![int(1), int(1)]],
            &format!("{ctx}: PG ON CONFLICT DO NOTHING keeps first row of intra-batch duplicate"),
        );

        conn.execute(
            "INSERT INTO selfconflict VALUES (3, 30), (1, 100), (2, 20) \
             ON CONFLICT(f1) DO UPDATE SET f2 = selfconflict.f2 + excluded.f2",
        )
        .unwrap();
        assert_eq!(conn.changes(), 3, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT f1, f2 FROM selfconflict ORDER BY f1",
            &[
                vec![int(1), int(101)],
                vec![int(2), int(20)],
                vec![int(3), int(30)],
            ],
            &format!("{ctx}: single-hit DO UPDATE mixed with unsorted fresh inserts"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 4 PostgreSQL `21000` conformance oracle (`T-PG.9.3`, `T-T1.7.1`,
/// `vendor/postgres/src/test/regress/sql/insert_conflict.sql:464-488`,
/// https://www.postgresql.org/docs/19/sql-insert.html):
/// Do: execute intra-batch double `ON CONFLICT(k) DO UPDATE` under `PostgresDialect` for
/// (a) fresh duplicate keys on an empty table, (b) duplicate keys colliding with an existing
/// row `(1, 40)`, and (c) existing-key duplicate keys mixed with a disjoint fresh row `(2, 20)`,
/// across WAL and Versioned storage.
/// Expect: exact PostgreSQL 19 SQLSTATE `21000` (`cardinality_violation`) on every case and
/// atomic rollback preserving pre-statement table contents (`[]` and `[(1, 40)]`).
#[test]
fn oracle_04_pg_intra_batch_double_do_update_cardinality_21000() {
    for backend in BACKENDS {
        let ctx = format!("Postgres-21000/{backend:?}");
        let db = open_db(DialectKind::Postgres, backend, default_opts());
        let conn = &db.conn;

        conn.execute("CREATE TABLE t(k INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();

        let err = conn
            .execute(
                "INSERT INTO t VALUES (1, 1), (1, 2) ON CONFLICT(k) DO UPDATE SET n = excluded.n",
            )
            .unwrap_err();
        assert_pg_cardinality_err(err, &format!("{ctx} fresh intra-batch duplicate"));
        assert_query_typed(
            conn,
            "SELECT k, n FROM t ORDER BY k",
            &[],
            &format!("{ctx}: fresh duplicate 21000 must preserve empty table"),
        );

        conn.execute("INSERT INTO t VALUES (1, 40)").unwrap();
        let err = conn
            .execute(
                "INSERT INTO t VALUES (1, 1), (1, 2) ON CONFLICT(k) DO UPDATE SET n = excluded.n",
            )
            .unwrap_err();
        assert_pg_cardinality_err(err, &format!("{ctx} existing-key intra-batch duplicate"));
        assert_query_typed(
            conn,
            "SELECT k, n FROM t ORDER BY k",
            &[vec![int(1), int(40)]],
            &format!("{ctx}: existing-key duplicate 21000 must preserve pre-statement row (1, 40)"),
        );

        let err = conn
            .execute(
                "INSERT INTO t VALUES (2, 20), (1, 1), (1, 2) \
                 ON CONFLICT(k) DO UPDATE SET n = excluded.n",
            )
            .unwrap_err();
        assert_pg_cardinality_err(
            err,
            &format!("{ctx} mixed fresh + existing-key intra-batch duplicate"),
        );
        assert_query_typed(
            conn,
            "SELECT k, n FROM t ORDER BY k",
            &[vec![int(1), int(40)]],
            &format!("{ctx}: mixed 21000 must roll back row (2, 20) and preserve (1, 40)"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 5 (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Do: insert multi-row batches with `ON CONFLICT DO NOTHING` and `INSERT OR IGNORE` into
/// (a) a trigger-free table with PK + two secondary `UNIQUE` indexes given unsorted PKs
/// `(30, 100, 1), (10, 100, 2), (20, 200, 2)`, and (b) an audited table with an `AFTER INSERT`
/// trigger logging to an explicitly sequenced audit table (`ORDER BY seq`).
/// Expect:
/// - on the trigger-free unsorted witness, arrival order keeps IDs `20` and `30` with
///   `changes() == 2` (premature PK sorting would keep only `10` with `changes() == 1`);
/// - suppressed rows never claim keys in remaining unique indexes, never fire `AFTER INSERT`
///   triggers, and are excluded from `changes()`;
/// - targeted `ON CONFLICT(u1) DO NOTHING` suppresses only `u1` collisions while failing
///   atomically on untargeted `u2` collisions.
#[test]
fn oracle_05_on_conflict_do_nothing_and_or_ignore_multi_unique_indexes() {
    for dialect in DIALECTS {
        for backend in BACKENDS {
            let ctx = format!("{dialect:?}/{backend:?}");
            let db = open_db(dialect, backend, default_opts());
            let conn = &db.conn;

            // Trigger-free unsorted witness: arrival order keeps (20, 200, 2) and (30, 100, 1);
            // sorting by PK first inserts (10, 100, 2) and drops both valid survivors.
            conn.execute(
                "CREATE TABLE u_nosort(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 INTEGER UNIQUE)",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO u_nosort VALUES (30, 100, 1), (10, 100, 2), (20, 200, 2) \
                 ON CONFLICT DO NOTHING",
            )
            .unwrap();
            assert_eq!(conn.changes(), 2, "{ctx}: unsorted DO NOTHING changes()");
            assert_eq!(scalar_i64(conn, "SELECT changes()"), 2, "{ctx}");
            assert_query_typed(
                conn,
                "SELECT id, u1, u2 FROM u_nosort ORDER BY id",
                &[
                    vec![int(20), int(200), int(2)],
                    vec![int(30), int(100), int(1)],
                ],
                &format!("{ctx}: trigger-free unsorted DO NOTHING must keep IDs 20 and 30"),
            );

            conn.execute(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 INTEGER UNIQUE)",
            )
            .unwrap();
            conn.execute("CREATE TABLE log(seq INTEGER PRIMARY KEY, id INTEGER)")
                .unwrap();
            conn.execute(
                "CREATE TRIGGER tr_ai AFTER INSERT ON t BEGIN \
                    INSERT INTO log(seq, id) VALUES ((SELECT coalesce(max(seq), 0) + 1 FROM log), NEW.id); \
                 END",
            )
            .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 10, 100)").unwrap();

            conn.execute(
                "INSERT INTO t VALUES (2, 20, 200), (3, 20, 300), (4, 40, 300) ON CONFLICT DO NOTHING",
            )
            .unwrap();
            assert_eq!(conn.changes(), 2, "{ctx}: DO NOTHING changes()");
            assert_eq!(scalar_i64(conn, "SELECT changes()"), 2, "{ctx}");
            assert_query_typed(
                conn,
                "SELECT id, u1, u2 FROM t ORDER BY id",
                &[
                    vec![int(1), int(10), int(100)],
                    vec![int(2), int(20), int(200)],
                    vec![int(4), int(40), int(300)],
                ],
                &format!("{ctx}: row 3 suppressed on u1 before claiming u2=300"),
            );
            assert_query_typed(
                conn,
                "SELECT seq, id FROM log ORDER BY seq",
                &[
                    vec![int(1), int(1)],
                    vec![int(2), int(2)],
                    vec![int(3), int(4)],
                ],
                &format!("{ctx}: trigger must not fire for suppressed row 3"),
            );

            // Alternating 4-row chain across PK, u2, u1: rows 2 & 3 are both suppressed so row 4 wins.
            conn.execute(
                "INSERT INTO t VALUES (5, 50, 500), (5, 60, 600), (6, 60, 500), (6, 60, 600) \
                 ON CONFLICT DO NOTHING",
            )
            .unwrap();
            assert_eq!(conn.changes(), 2, "{ctx}: 4-row chain changes()");
            assert_query_typed(
                conn,
                "SELECT id, u1, u2 FROM t WHERE id >= 5 ORDER BY id",
                &[
                    vec![int(5), int(50), int(500)],
                    vec![int(6), int(60), int(600)],
                ],
                &format!("{ctx}: alternating-index suppression chain"),
            );

            let err = conn
                .execute(
                    "INSERT INTO t VALUES (7, 50, 700), (8, 80, 500) ON CONFLICT(u1) DO NOTHING",
                )
                .unwrap_err();
            assert_unique_err(err, "t.u2", &format!("{ctx} targeted DO NOTHING"));
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM t"),
                5,
                "{ctx}: untargeted u2 error must leave table intact"
            );
            assert_integrity_ok(conn, &ctx);
        }
    }

    for backend in BACKENDS {
        let ctx = format!("Sqlite-OR-IGNORE/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;

        conn.execute(
            "CREATE TABLE u_nosort_ign(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 INTEGER UNIQUE)",
        )
        .unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO u_nosort_ign VALUES (30, 100, 1), (10, 100, 2), (20, 200, 2)",
        )
        .unwrap();
        assert_eq!(conn.changes(), 2, "{ctx}: unsorted OR IGNORE changes()");
        assert_eq!(scalar_i64(conn, "SELECT changes()"), 2, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, u1, u2 FROM u_nosort_ign ORDER BY id",
            &[
                vec![int(20), int(200), int(2)],
                vec![int(30), int(100), int(1)],
            ],
            &format!("{ctx}: trigger-free unsorted OR IGNORE must keep IDs 20 and 30"),
        );

        conn.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 INTEGER UNIQUE)",
        )
        .unwrap();
        conn.execute("CREATE TABLE log(seq INTEGER PRIMARY KEY, id INTEGER)")
            .unwrap();
        conn.execute(
            "CREATE TRIGGER tr_ai AFTER INSERT ON t BEGIN \
                INSERT INTO log(seq, id) VALUES ((SELECT coalesce(max(seq), 0) + 1 FROM log), NEW.id); \
             END",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 10, 100)").unwrap();
        conn.execute("INSERT OR IGNORE INTO t VALUES (2, 20, 200), (3, 20, 300), (4, 40, 300)")
            .unwrap();
        assert_eq!(conn.changes(), 2, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, u1, u2 FROM t ORDER BY id",
            &[
                vec![int(1), int(10), int(100)],
                vec![int(2), int(20), int(200)],
                vec![int(4), int(40), int(300)],
            ],
            &ctx,
        );
        assert_query_typed(
            conn,
            "SELECT seq, id FROM log ORDER BY seq",
            &[
                vec![int(1), int(1)],
                vec![int(2), int(2)],
                vec![int(3), int(4)],
            ],
            &format!("{ctx}: ordered audit log"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 6 (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: inside an explicit `BEGIN` transaction with pre-existing `(1,'base')` and in-tx `(10,'tx')`,
/// run multi-row `INSERT OR ROLLBACK`, `OR ABORT`, `OR FAIL`, and `OR REPLACE` hitting conflicts.
/// Expect: SQLite 3.54.1 semantics:
/// - `OR ROLLBACK` rolls back the entire transaction (dropping `(10,'tx')`) and returns to autocommit;
/// - `OR ABORT` rolls back only the failing statement (keeping `(10,'tx')`, dropping `(2,'ok')`);
/// - `OR FAIL` keeps `(2,'ok')` written before the conflict, stops before `(3,'after')`, and keeps tx open;
/// - `OR REPLACE` replaces colliding PK + secondary-unique rows and lets later intra-batch rows win.
#[test]
fn oracle_06_or_conflict_resolutions_in_explicit_transaction() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite/{backend:?}");

        {
            let db = open_db(DialectKind::Sqlite, backend, default_opts());
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 'base')").unwrap();
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t VALUES (10, 'tx')").unwrap();
            let err = conn
                .execute("INSERT OR ROLLBACK INTO t VALUES (2, 'ok'), (1, 'dup'), (3, 'after')")
                .unwrap_err();
            assert_unique_err(err, "t.id", &format!("{ctx} OR ROLLBACK"));
            assert!(
                conn.get_auto_commit(),
                "{ctx}: OR ROLLBACK must end explicit transaction"
            );
            assert!(
                matches!(conn.execute("COMMIT"), Err(LimboError::TxError(_))),
                "{ctx}: COMMIT after OR ROLLBACK must fail with TxError"
            );
            assert_query_typed(
                conn,
                "SELECT id, x FROM t ORDER BY id",
                &[vec![int(1), text("base")]],
                &format!("{ctx}: OR ROLLBACK must undo prior in-tx row 10"),
            );
            assert_integrity_ok(conn, &ctx);
        }

        {
            let db = open_db(DialectKind::Sqlite, backend, default_opts());
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 'base')").unwrap();
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t VALUES (10, 'tx')").unwrap();
            let err = conn
                .execute("INSERT OR ABORT INTO t VALUES (2, 'ok'), (1, 'dup'), (3, 'after')")
                .unwrap_err();
            assert_unique_err(err, "t.id", &format!("{ctx} OR ABORT"));
            assert!(
                !conn.get_auto_commit(),
                "{ctx}: OR ABORT must keep explicit transaction active"
            );
            conn.execute("COMMIT").unwrap();
            assert_query_typed(
                conn,
                "SELECT id, x FROM t ORDER BY id",
                &[vec![int(1), text("base")], vec![int(10), text("tx")]],
                &format!("{ctx}: OR ABORT keeps row 10 and rolls back row 2"),
            );
            assert_integrity_ok(conn, &ctx);
        }

        {
            let db = open_db(DialectKind::Sqlite, backend, default_opts());
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 'base')").unwrap();
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t VALUES (10, 'tx')").unwrap();
            let err = conn
                .execute("INSERT OR FAIL INTO t VALUES (2, 'ok'), (1, 'dup'), (3, 'after')")
                .unwrap_err();
            assert_unique_err(err, "t.id", &format!("{ctx} OR FAIL"));
            assert!(
                !conn.get_auto_commit(),
                "{ctx}: OR FAIL must keep explicit transaction active"
            );
            conn.execute("COMMIT").unwrap();
            assert_query_typed(
                conn,
                "SELECT id, x FROM t ORDER BY id",
                &[
                    vec![int(1), text("base")],
                    vec![int(2), text("ok")],
                    vec![int(10), text("tx")],
                ],
                &format!("{ctx}: OR FAIL keeps row 2 written before failure and skips row 3"),
            );
            assert_integrity_ok(conn, &ctx);
        }

        {
            let db = open_db(DialectKind::Sqlite, backend, default_opts());
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, x TEXT)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 10, 'old1'), (2, 20, 'old2')")
                .unwrap();
            conn.execute("BEGIN").unwrap();
            conn.execute(
                "INSERT OR REPLACE INTO t VALUES (1, 20, 'rep1'), (5, 50, 'first'), (5, 51, 'second')",
            )
            .unwrap();
            conn.execute("COMMIT").unwrap();
            assert_query_typed(
                conn,
                "SELECT id, u, x FROM t ORDER BY id",
                &[
                    vec![int(1), int(20), text("rep1")],
                    vec![int(5), int(51), text("second")],
                ],
                &format!("{ctx}: OR REPLACE deletes both colliding rows and lets last intra-batch row win"),
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Case 7 (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Engine-layer FK-vs-UNIQUE error-timing oracle and `W4-D1` protocol pipeline-fusion gate spec.
///
/// Do: test single multi-row `INSERT` combinations (`[FK-bad, valid, dup-PK]`,
/// `[dup-PK, valid, FK-bad]`, `[valid, FK-bad, dup-PK]`, `[FK-bad, valid, valid]`,
/// `[FK-bad, valid, dup-secondary-UNIQUE]`, and same-row FK-bad + dup-PK / dup-secondary-UNIQUE)
/// alongside per-statement execution boundaries under `PRAGMA foreign_keys = ON`.
/// Expect:
/// - Inside a single multi-row `INSERT`, PK/UNIQUE checks run per-row while immediate FK
///   verification runs at statement end, so any PK/UNIQUE collision wins (`UNIQUE`, PG `23505`)
///   over an earlier or same-row FK failure, whereas `[FK-bad, valid, valid]` reports
///   `ForeignKeyConstraint` (PG `23503`) with atomic rollback.
/// - Per-statement execution boundary (the exact divergence gating `W4-D1` PG v3 pipeline fusion):
///   sending three separate `Execute` messages `(2, 999)`, `(3, 1)`, `(10, 1)` before `Sync` on
///   libpq/PG 19 produces the 3-Execute transcript:
///   1. `Execute 1` `(2, 999)` -> `ErrorResponse` SQLSTATE `23503` (`PGRES_FATAL_ERROR`);
///   2. `Execute 2` `(3, 1)` -> skipped until `Sync` (`PGRES_PIPELINE_ABORTED`);
///   3. `Execute 3` `(10, 1)` -> skipped until `Sync` (`PGRES_PIPELINE_ABORTED`);
///   4. `Sync` -> `ReadyForQuery` (`PGRES_PIPELINE_SYNC`), with only seed `(10, 1)` surviving.
///
/// Fusing those three `Execute`s into one multi-row `INSERT` would flip the error from `23503`
/// to `23505`, so `W4-D1` must never fuse pipelined `Execute`s across tables with active FKs
/// without preserving this exact 3-Execute transcript.
#[test]
fn oracle_07_fk_vs_unique_error_timing() {
    for dialect in DIALECTS {
        for backend in BACKENDS {
            let ctx = format!("{dialect:?}/{backend:?}");
            let db = open_db(dialect, backend, default_opts());
            let conn = &db.conn;
            conn.execute("PRAGMA foreign_keys = ON").unwrap();
            conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute("INSERT INTO p VALUES (1)").unwrap();
            conn.execute("CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))")
                .unwrap();
            conn.execute("INSERT INTO c VALUES (10, 1)").unwrap();

            let err = conn
                .execute("INSERT INTO c VALUES (2, 999), (3, 1), (10, 1)")
                .unwrap_err();
            assert_unique_err(err, "c.id", &format!("{ctx} [FK-bad, valid, dup-PK]"));
            assert_query_typed(
                conn,
                "SELECT id, pid FROM c",
                &[vec![int(10), int(1)]],
                &ctx,
            );

            let err = conn
                .execute("INSERT INTO c VALUES (10, 1), (3, 1), (2, 999)")
                .unwrap_err();
            assert_unique_err(err, "c.id", &format!("{ctx} [dup-PK, valid, FK-bad]"));
            assert_query_typed(
                conn,
                "SELECT id, pid FROM c",
                &[vec![int(10), int(1)]],
                &ctx,
            );

            let err = conn
                .execute("INSERT INTO c VALUES (20, 1), (21, 999), (10, 1)")
                .unwrap_err();
            assert_unique_err(err, "c.id", &format!("{ctx} [valid, FK-bad, dup-PK]"));
            assert_query_typed(
                conn,
                "SELECT id, pid FROM c",
                &[vec![int(10), int(1)]],
                &ctx,
            );

            let err = conn.execute("INSERT INTO c VALUES (10, 999)").unwrap_err();
            assert_unique_err(err, "c.id", &format!("{ctx} same-row dup-PK + FK-bad"));
            assert_query_typed(
                conn,
                "SELECT id, pid FROM c",
                &[vec![int(10), int(1)]],
                &ctx,
            );

            let err = conn
                .execute("INSERT INTO c VALUES (2, 999), (3, 1), (4, 1)")
                .unwrap_err();
            assert_fk_err(err, &format!("{ctx} [FK-bad, valid, valid]"));
            assert_query_typed(
                conn,
                "SELECT id, pid FROM c",
                &[vec![int(10), int(1)]],
                &ctx,
            );

            conn.execute(
                "CREATE TABLE cu(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, pid INTEGER REFERENCES p(id))",
            )
            .unwrap();
            conn.execute("INSERT INTO cu VALUES (10, 100, 1)").unwrap();
            let err = conn
                .execute("INSERT INTO cu VALUES (2, 200, 999), (3, 300, 1), (4, 100, 1)")
                .unwrap_err();
            assert_unique_err(
                err,
                "cu.u",
                &format!("{ctx} [FK-bad, valid, dup-secondary-UNIQUE]"),
            );
            assert_query_typed(
                conn,
                "SELECT id, u, pid FROM cu",
                &[vec![int(10), int(100), int(1)]],
                &ctx,
            );

            let err = conn
                .execute("INSERT INTO cu VALUES (11, 100, 999)")
                .unwrap_err();
            assert_unique_err(
                err,
                "cu.u",
                &format!("{ctx} same-row dup-secondary-UNIQUE + FK-bad"),
            );
            assert_query_typed(
                conn,
                "SELECT id, u, pid FROM cu",
                &[vec![int(10), int(100), int(1)]],
                &ctx,
            );

            // Engine-layer per-Execute boundary contrast for W4-D1:
            // Execute 1 `(2, 999)` fails FK (23503) before Execute 2 `(3, 1)` or Execute 3 `(10, 1)`
            // ever runs (in a PG pipeline, Execute 2 and 3 are skipped until Sync).
            conn.execute("BEGIN").unwrap();
            let err = conn.execute("INSERT INTO c VALUES (2, 999)").unwrap_err();
            assert_fk_err(err, &format!("{ctx} pipeline Execute 1 FK-bad"));
            conn.execute("ROLLBACK").unwrap();
            assert_query_typed(
                conn,
                "SELECT id, pid FROM c ORDER BY id",
                &[vec![int(10), int(1)]],
                &format!(
                    "{ctx}: only seed id 10 survives after Execute 1 FK failure + Sync/rollback"
                ),
            );

            // Likewise `[valid (20, 1), FK-bad (21, 999), dup-PK (10, 1)]` executed per-statement
            // fails at statement 2 with FK (not statement 3's UNIQUE as fused multi-row INSERT did).
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO c VALUES (20, 1)").unwrap();
            let err = conn.execute("INSERT INTO c VALUES (21, 999)").unwrap_err();
            assert_fk_err(
                err,
                &format!("{ctx} pipeline Execute 2 FK-bad after Execute 1 ok"),
            );
            conn.execute("ROLLBACK").unwrap();
            assert_query_typed(
                conn,
                "SELECT id, pid FROM c ORDER BY id",
                &[vec![int(10), int(1)]],
                &format!("{ctx}: rollback after Execute 2 FK failure restores seed id 10"),
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Case 8 (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: run unsorted multi-row `INSERT`, duplicate PK (existing and intra-batch),
/// `ON CONFLICT DO NOTHING`, intra-batch double `ON CONFLICT DO UPDATE`, and secondary index
/// lookups on a `WITHOUT ROWID` table.
/// Expect: exact SQLite 3.54.1 rows, atomic rollback on duplicate PK, row-order accumulation
/// on `DO UPDATE`, consistent secondary indexes, and `PRAGMA integrity_check == ok`.
#[test]
fn oracle_08_without_rowid_multi_row_insert_and_upsert() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite-WITHOUT-ROWID/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;
        conn.execute(
            "CREATE TABLE w(k TEXT PRIMARY KEY, v INTEGER, u INTEGER UNIQUE) WITHOUT ROWID",
        )
        .unwrap();
        conn.execute("CREATE INDEX idx_w_v ON w(v)").unwrap();

        conn.execute("INSERT INTO w VALUES ('m', 1, 10), ('a', 2, 20), ('z', 3, 30), ('d', 2, 40)")
            .unwrap();
        assert_eq!(conn.changes(), 4, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT k, v, u FROM w ORDER BY k",
            &[
                vec![text("a"), int(2), int(20)],
                vec![text("d"), int(2), int(40)],
                vec![text("m"), int(1), int(10)],
                vec![text("z"), int(3), int(30)],
            ],
            &ctx,
        );
        assert_query_typed(
            conn,
            "SELECT k FROM w WHERE v = 2 ORDER BY k",
            &[vec![text("a")], vec![text("d")]],
            &format!("{ctx}: non-unique secondary index"),
        );

        let err = conn
            .execute("INSERT INTO w VALUES ('b', 5, 50), ('a', 6, 60)")
            .unwrap_err();
        assert_unique_err(err, "w.k", &format!("{ctx} existing PK dup"));
        let err = conn
            .execute("INSERT INTO w VALUES ('b', 5, 50), ('b', 6, 60)")
            .unwrap_err();
        assert_unique_err(err, "w.k", &format!("{ctx} intra-batch PK dup"));
        assert_eq!(scalar_i64(conn, "SELECT count(*) FROM w"), 4, "{ctx}");

        conn.execute(
            "INSERT INTO w VALUES ('e', 5, 50), ('e', 6, 60), ('a', 7, 70), ('c', 8, 60) \
             ON CONFLICT DO NOTHING",
        )
        .unwrap();
        assert_eq!(conn.changes(), 2, "{ctx}: DO NOTHING changes()");
        assert_query_typed(
            conn,
            "SELECT k, v, u FROM w WHERE k IN ('c', 'e') ORDER BY k",
            &[
                vec![text("c"), int(8), int(60)],
                vec![text("e"), int(5), int(50)],
            ],
            &format!("{ctx}: suppressed ('e',6,60) must not claim u=60"),
        );

        conn.execute(
            "INSERT INTO w VALUES ('a', 10, 991), ('b', 4, 41), ('a', 100, 992) \
             ON CONFLICT(k) DO UPDATE SET v = v + excluded.v",
        )
        .unwrap();
        assert_query_typed(
            conn,
            "SELECT k, v, u FROM w WHERE k IN ('a', 'b') ORDER BY k",
            &[
                vec![text("a"), int(112), int(20)],
                vec![text("b"), int(4), int(41)],
            ],
            &format!("{ctx}: WITHOUT ROWID intra-batch double DO UPDATE accumulates"),
        );
        assert_query_typed(
            conn,
            "SELECT k, v FROM w WHERE u = 20",
            &[vec![text("a"), int(112)]],
            &format!("{ctx}: unique secondary index lookup after DO UPDATE"),
        );
        assert_query_typed(
            conn,
            "SELECT k FROM w WHERE v = 4 ORDER BY k",
            &[vec![text("b")]],
            &format!("{ctx}: non-unique secondary index lookup after DO UPDATE"),
        );
        match backend {
            Backend::Wal => assert_integrity_ok(conn, &ctx),
            // Pre-existing 19ed60d23 bug: translate/integrity_check.rs:541 emits `Insn::RowId`
            // instead of PK columns for WITHOUT ROWID secondary-index probes, causing false
            // "row N missing from index" errors on Versioned storage. Verify `quick_check` here
            // and verify full `integrity_check` on a PK-only WITHOUT ROWID table below.
            Backend::Versioned => {
                assert_query_typed(
                    conn,
                    "PRAGMA quick_check",
                    &[vec![text("ok")]],
                    &format!("{ctx}: PRAGMA quick_check must report ok"),
                );
            }
        }
    }

    for backend in BACKENDS {
        let ctx = format!("Sqlite-WITHOUT-ROWID-PK-only/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;
        conn.execute("CREATE TABLE wp(k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID")
            .unwrap();
        conn.execute("INSERT INTO wp VALUES ('z', 1), ('a', 2), ('m', 3)")
            .unwrap();
        assert_query_typed(
            conn,
            "SELECT k, v FROM wp ORDER BY k",
            &[
                vec![text("a"), int(2)],
                vec![text("m"), int(3)],
                vec![text("z"), int(1)],
            ],
            &ctx,
        );

        conn.execute(
            "CREATE TABLE wc(a TEXT, b INTEGER, v INTEGER, PRIMARY KEY (a, b)) WITHOUT ROWID",
        )
        .unwrap();
        conn.execute("INSERT INTO wc VALUES ('z', 2, 1), ('a', 1, 2), ('a', 2, 3)")
            .unwrap();
        conn.execute(
            "INSERT INTO wc VALUES ('a', 1, 10), ('b', 1, 5), ('a', 1, 20) \
             ON CONFLICT(a, b) DO UPDATE SET v = v + excluded.v",
        )
        .unwrap();
        assert_query_typed(
            conn,
            "SELECT a, b, v FROM wc ORDER BY a, b",
            &[
                vec![text("a"), int(1), int(32)],
                vec![text("a"), int(2), int(3)],
                vec![text("b"), int(1), int(5)],
                vec![text("z"), int(2), int(1)],
            ],
            &format!("{ctx}: composite-PK WITHOUT ROWID intra-batch double DO UPDATE"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 9 (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: insert multi-row batches into an `AUTOINCREMENT` table, delete the maximum rowid,
/// insert a mixed `NULL`/explicit multi-row batch, then run a failing multi-row insert.
/// Expect: `sqlite_sequence` advances strictly monotonically across `DELETE` (`3, 10, 11`,
/// never reusing `2`), rolls back on constraint failure (`seq` stays `11`, next row takes `12`),
/// and `last_insert_rowid()` / `changes()` match SQLite 3.54.1.
#[test]
fn oracle_09_autoincrement_multi_row_insert_and_delete() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite-AUTOINCREMENT/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;
        conn.execute(
            "CREATE TABLE a(id INTEGER PRIMARY KEY AUTOINCREMENT, x TEXT CHECK (x != 'bad'))",
        )
        .unwrap();
        conn.execute("INSERT INTO a(x) VALUES ('a'), ('b')")
            .unwrap();
        assert_eq!(
            scalar_i64(conn, "SELECT seq FROM sqlite_sequence WHERE name = 'a'"),
            2,
            "{ctx}"
        );

        conn.execute("DELETE FROM a WHERE id = 2").unwrap();
        conn.execute("INSERT INTO a(id, x) VALUES (NULL, 'c'), (10, 'd'), (NULL, 'e')")
            .unwrap();
        assert_eq!(conn.changes(), 3, "{ctx}");
        assert_eq!(conn.last_insert_rowid(), 11, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, x FROM a ORDER BY id",
            &[
                vec![int(1), text("a")],
                vec![int(3), text("c")],
                vec![int(10), text("d")],
                vec![int(11), text("e")],
            ],
            &format!("{ctx}: never reuses deleted max rowid 2"),
        );
        assert_eq!(
            scalar_i64(conn, "SELECT seq FROM sqlite_sequence WHERE name = 'a'"),
            11,
            "{ctx}"
        );

        let err = conn
            .execute("INSERT INTO a(id, x) VALUES (NULL, 'ok1'), (100, 'ok2'), (NULL, 'bad')")
            .unwrap_err();
        assert_check_err(err, "x != 'bad'", &ctx);
        assert_eq!(
            scalar_i64(conn, "SELECT seq FROM sqlite_sequence WHERE name = 'a'"),
            11,
            "{ctx}: failed multi-row insert must roll back sqlite_sequence"
        );

        conn.execute("INSERT INTO a(x) VALUES ('after')").unwrap();
        assert_eq!(conn.last_insert_rowid(), 12, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, x FROM a WHERE id = 12",
            &[vec![int(12), text("after")]],
            &ctx,
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 10 (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: insert multi-row batches into `STRICT` tables with and without `VIRTUAL` generated
/// columns, testing valid coercion (`'3'` -> integer `3`), generated-column `CHECK` failure
/// on row `k`, and cross-row precedence between `STRICT` type enforcement and `UNIQUE`.
/// Expect: exact typed `Value` rows (proving `STRICT` coerces `'3'` to `Integer(3)`, never
/// `Text("3")`), lowest-row-index error precedence between `STRICT` datatype check and
/// `UNIQUE`, and atomic rollback. See `oracle_10_stored_generated_columns_conformance` for
/// the `STORED` generated-column conformance fixture.
#[test]
fn oracle_10_generated_columns_and_strict_tables() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite-GENERATED-STRICT/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;

        conn.execute(
            "CREATE TABLE g(id INTEGER PRIMARY KEY, x INT, \
             y INT GENERATED ALWAYS AS (x * 10 + 1) VIRTUAL, CHECK (y < 100)) STRICT",
        )
        .unwrap();
        let ret = query(
            conn,
            "INSERT INTO g(id, x) VALUES (20, '3'), (5, 5), (10, 2) RETURNING id, x, y",
        );
        assert_rows_typed(
            &ret,
            &[
                vec![int(20), int(3), int(31)],
                vec![int(5), int(5), int(51)],
                vec![int(10), int(2), int(21)],
            ],
            &format!("{ctx}: STRICT coercion + RETURNING virtual generated column (typed Value)"),
        );
        assert_eq!(conn.changes(), 3, "{ctx}");
        assert_eq!(
            conn.last_insert_rowid(),
            10,
            "{ctx}: INTEGER PRIMARY KEY is a rowid alias (last input row id=10)"
        );
        assert_query_typed(
            conn,
            "SELECT id, x, y FROM g ORDER BY id",
            &[
                vec![int(5), int(5), int(51)],
                vec![int(10), int(2), int(21)],
                vec![int(20), int(3), int(31)],
            ],
            &format!("{ctx}: STRICT coercion + VIRTUAL generated values (typed Value)"),
        );

        // INT PRIMARY KEY (distinct from INTEGER PRIMARY KEY) is not a rowid alias in SQLite 3.54.1.
        conn.execute(
            "CREATE TABLE gi(id INT PRIMARY KEY, x INT, \
             y INT GENERATED ALWAYS AS (x * 2) VIRTUAL) STRICT",
        )
        .unwrap();
        conn.execute("INSERT INTO gi(id, x) VALUES (20, 3), (5, 5), (10, 2)")
            .unwrap();
        assert_eq!(
            conn.last_insert_rowid(),
            3,
            "{ctx}: INT PRIMARY KEY uses hidden sequential rowid 1,2,3"
        );
        assert_query_typed(
            conn,
            "SELECT id, x, y FROM gi ORDER BY id",
            &[
                vec![int(5), int(5), int(10)],
                vec![int(10), int(2), int(4)],
                vec![int(20), int(3), int(6)],
            ],
            &ctx,
        );

        let err = conn
            .execute("INSERT INTO g(id, x) VALUES (1, 1), (2, 10), (3, 2)")
            .unwrap_err();
        assert_check_err(err, "y < 100", &format!("{ctx} generated CHECK on row 2"));
        assert_eq!(scalar_i64(conn, "SELECT count(*) FROM g"), 3, "{ctx}");

        conn.execute("CREATE TABLE s(id INT PRIMARY KEY, x INT UNIQUE) STRICT")
            .unwrap();
        conn.execute("INSERT INTO s VALUES (1, 10)").unwrap();

        let err = conn
            .execute("INSERT INTO s VALUES (2, 'not_an_int'), (3, 10)")
            .unwrap_err();
        assert_eq!(err.sqlite_result_code(), 19, "{ctx}: {err:?}");
        assert!(
            matches!(&err, LimboError::Constraint(m) if m.contains("cannot store TEXT value in INT column")),
            "{ctx}: row1 STRICT must beat row2 UNIQUE, got {err:?}"
        );

        let err = conn
            .execute("INSERT INTO s VALUES (2, 10), (3, 'not_an_int')")
            .unwrap_err();
        assert_unique_err(err, "s.x", &format!("{ctx} row1 UNIQUE vs row2 STRICT"));
        assert_query_typed(conn, "SELECT id, x FROM s", &[vec![int(1), int(10)]], &ctx);
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 10 `STORED` conformance oracle (`T-T1.7.1`, `AC-T1.8.6`,
/// https://www.sqlite.org/gencol.html, https://www.postgresql.org/docs/19/ddl-generated-columns.html):
/// Do: create a table with a `STORED` generated column and insert two unsorted rows `(9), (3)`
/// across SQLite and PostgreSQL dialects and WAL/Versioned backends.
/// Expect: exact SQLite 3.54.1 / PostgreSQL 19 generated typed rows `[(3, 4), (9, 10)]` and
/// `changes() == 2`.
#[test]
#[ignore = "pre-existing engine gap: STORED generated columns"]
fn oracle_10_stored_generated_columns_conformance() {
    for dialect in DIALECTS {
        for backend in BACKENDS {
            let ctx = format!("{dialect:?}-STORED/{backend:?}");
            let db = open_db(dialect, backend, default_opts());
            let conn = &db.conn;
            conn.execute("CREATE TABLE gs(x INT, y INT GENERATED ALWAYS AS (x + 1) STORED)")
                .unwrap();
            conn.execute("INSERT INTO gs(x) VALUES (9), (3)").unwrap();
            assert_eq!(conn.changes(), 2, "{ctx}");
            assert_query_typed(
                conn,
                "SELECT x, y FROM gs ORDER BY x",
                &[vec![int(3), int(4)], vec![int(9), int(10)]],
                &format!("{ctx}: STORED generated column values"),
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Case 11 (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Do: execute multi-row `INSERT ... RETURNING` with unsorted keys, mixed explicit/`NULL`
/// rowids, nullable vs literal `'NULL'` text columns, `DEFAULT` columns, `ON CONFLICT DO NOTHING`,
/// and `ON CONFLICT DO UPDATE`.
/// Expect: exact typed `Value` rows (preserving integer/text/`NULL` storage classes and column
/// boundaries), omitting skipped `DO NOTHING` rows.
/// Note: SQLite's `RETURNING` specification allows arbitrary emission order
/// (<https://www.sqlite.org/lang_returning.html#limitations_and_caveats>); SQLite 3.54.1 and
/// PostgreSQL 19 emit input order for these fixtures, and preserving exact input row order is
/// Amphora's compatibility choice for these fixtures so downstream bulk-insert sorting never
/// reorders `RETURNING` output.
#[test]
fn oracle_11_returning_preserves_input_order() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite-RETURNING/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;
        conn.execute(
            "CREATE TABLE r(id INTEGER PRIMARY KEY, x TEXT, tag TEXT, d INTEGER DEFAULT 42)",
        )
        .unwrap();
        let ret = query(
            conn,
            "INSERT INTO r(id, x, tag) VALUES \
             (NULL, 'first', NULL), (50, 'second', 'NULL'), (NULL, 'third', 'ok'), (10, 'fourth', NULL) \
             RETURNING id, x, tag, d",
        );
        assert_rows_typed(
            &ret,
            &[
                vec![int(1), text("first"), Value::Null, int(42)],
                vec![int(50), text("second"), text("NULL"), int(42)],
                vec![int(51), text("third"), text("ok"), int(42)],
                vec![int(10), text("fourth"), Value::Null, int(42)],
            ],
            &format!("{ctx}: RETURNING preserves input order, integer types, and NULL vs 'NULL'"),
        );

        conn.execute("CREATE TABLE ru(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();
        conn.execute("INSERT INTO ru VALUES (2, 'existing')")
            .unwrap();
        let ret_nothing = query(
            conn,
            "INSERT INTO ru VALUES (30, 'a'), (2, 'skip'), (10, 'c') \
             ON CONFLICT DO NOTHING RETURNING id, x",
        );
        assert_rows_typed(
            &ret_nothing,
            &[vec![int(30), text("a")], vec![int(10), text("c")]],
            &format!("{ctx}: DO NOTHING RETURNING omits skipped row with typed integers"),
        );
        let ret_update = query(
            conn,
            "INSERT INTO ru VALUES (10, 'u10'), (4, 'n4'), (30, 'u30') \
             ON CONFLICT(id) DO UPDATE SET x = ru.x || '+' || excluded.x RETURNING id, x",
        );
        assert_rows_typed(
            &ret_update,
            &[
                vec![int(10), text("c+u10")],
                vec![int(4), text("n4")],
                vec![int(30), text("a+u30")],
            ],
            &format!("{ctx}: DO UPDATE RETURNING preserves input order with typed integers"),
        );
        assert_integrity_ok(conn, &ctx);
    }

    for backend in BACKENDS {
        let ctx = format!("Postgres-RETURNING/{backend:?}");
        let db = open_db(DialectKind::Postgres, backend, default_opts());
        let conn = &db.conn;
        conn.execute(
            "CREATE TABLE rp(id INTEGER PRIMARY KEY, x TEXT, tag TEXT, d INTEGER DEFAULT 42)",
        )
        .unwrap();
        let ret = query(
            conn,
            "INSERT INTO rp(id, x, tag) VALUES \
             (30, 'a', NULL), (5, 'b', 'NULL'), (20, 'c', 'ok'), (1, 'd', NULL) \
             RETURNING id, x, tag, d",
        );
        assert_rows_typed(
            &ret,
            &[
                vec![int(30), text("a"), Value::Null, int(42)],
                vec![int(5), text("b"), text("NULL"), int(42)],
                vec![int(20), text("c"), text("ok"), int(42)],
                vec![int(1), text("d"), Value::Null, int(42)],
            ],
            &format!("{ctx}: PG RETURNING preserves unsorted input order with typed Value rows"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 12 (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: attach `BEFORE INSERT` (observing mid-statement table count, logging to an explicitly
/// sequenced audit table `ORDER BY seq`, and calling `RAISE(IGNORE)` or `RAISE(ABORT, ...)`),
/// `AFTER INSERT` (observing allocated `NEW.id`), and recursive `AFTER INSERT` triggers
/// (`PRAGMA recursive_triggers = ON`) to multi-row `INSERT`s.
/// Expect: exact SQLite 3.54.1 interleaved trigger trace (`bi` sees prior rows of the same
/// statement, `RAISE(IGNORE)` skips only that row, `RAISE(ABORT)` rolls back all prior rows and
/// trigger mutations, and recursive trigger fires cleanly per row).
#[test]
fn oracle_12_row_triggers_and_recursive_triggers() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite-TRIGGERS/{backend:?}");

        {
            let db = open_db(DialectKind::Sqlite, backend, default_opts());
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute("CREATE TABLE log(seq INTEGER PRIMARY KEY, ev TEXT)")
                .unwrap();
            conn.execute(
                "CREATE TRIGGER bi BEFORE INSERT ON t BEGIN \
                    INSERT INTO log(seq, ev) VALUES (\
                        (SELECT coalesce(max(seq), 0) + 1 FROM log), \
                        'bi:' || NEW.x || ':cnt=' || (SELECT count(*) FROM t)\
                    ); \
                    SELECT CASE WHEN NEW.x = 'skip' THEN RAISE(IGNORE) END; \
                 END",
            )
            .unwrap();
            conn.execute(
                "CREATE TRIGGER ai AFTER INSERT ON t BEGIN \
                    INSERT INTO log(seq, ev) VALUES (\
                        (SELECT coalesce(max(seq), 0) + 1 FROM log), \
                        'ai:' || NEW.id || ':' || NEW.x\
                    ); \
                 END",
            )
            .unwrap();

            conn.execute("INSERT INTO t(x) VALUES ('a'), ('skip'), ('b')")
                .unwrap();
            assert_query_typed(
                conn,
                "SELECT id, x FROM t ORDER BY id",
                &[vec![int(1), text("a")], vec![int(2), text("b")]],
                &format!("{ctx}: RAISE(IGNORE) skips only row 2"),
            );
            assert_query_typed(
                conn,
                "SELECT seq, ev FROM log ORDER BY seq",
                &[
                    vec![int(1), text("bi:a:cnt=0")],
                    vec![int(2), text("ai:1:a")],
                    vec![int(3), text("bi:skip:cnt=1")],
                    vec![int(4), text("bi:b:cnt=1")],
                    vec![int(5), text("ai:2:b")],
                ],
                &format!("{ctx}: triggers must observe exact row-by-row mid-statement count"),
            );
            assert_integrity_ok(conn, &ctx);
        }

        {
            let db = open_db(DialectKind::Sqlite, backend, default_opts());
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute("CREATE TABLE log(seq INTEGER PRIMARY KEY, ev TEXT)")
                .unwrap();
            conn.execute(
                "CREATE TRIGGER bi_abort BEFORE INSERT ON t BEGIN \
                    INSERT INTO log(seq, ev) VALUES ((SELECT coalesce(max(seq), 0) + 1 FROM log), NEW.x); \
                    SELECT CASE WHEN NEW.x = 'boom' THEN RAISE(ABORT, 'stopped') END; \
                 END",
            )
            .unwrap();

            let err = conn
                .execute("INSERT INTO t(x) VALUES ('a'), ('boom'), ('c')")
                .unwrap_err();
            assert_eq!(err.sqlite_result_code(), 19, "{ctx}: {err:?}");
            assert!(
                matches!(&err, LimboError::Raise(ResolveType::Abort, msg) if msg == "stopped"),
                "{ctx}: expected Raise(Abort, \"stopped\"), got {err:?}"
            );
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM t"), 0, "{ctx}");
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM log"), 0, "{ctx}");
            assert_integrity_ok(conn, &ctx);
        }

        {
            let db = open_db(DialectKind::Sqlite, backend, default_opts());
            let conn = &db.conn;
            conn.execute("PRAGMA recursive_triggers = ON").unwrap();
            conn.execute("CREATE TABLE rec(id INTEGER PRIMARY KEY, depth INTEGER)")
                .unwrap();
            conn.execute(
                "CREATE TRIGGER tr_rec AFTER INSERT ON rec WHEN NEW.depth > 0 BEGIN \
                    INSERT INTO rec VALUES (NEW.id * 10, NEW.depth - 1); \
                 END",
            )
            .unwrap();

            conn.execute("INSERT INTO rec VALUES (1, 2), (2, 1)")
                .unwrap();
            assert_query_typed(
                conn,
                "SELECT id, depth FROM rec ORDER BY id",
                &[
                    vec![int(1), int(2)],
                    vec![int(2), int(1)],
                    vec![int(10), int(1)],
                    vec![int(20), int(0)],
                    vec![int(100), int(0)],
                ],
                &format!("{ctx}: recursive trigger expands each multi-row input"),
            );
            assert_integrity_ok(conn, &ctx);
        }

        {
            let pg_ctx = format!("Postgres-TRIGGERS/{backend:?}");
            let db = open_db(DialectKind::Postgres, backend, default_opts());
            let conn = &db.conn;
            conn.execute("CREATE TABLE tp(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute("CREATE TABLE logp(seq INTEGER PRIMARY KEY, ev TEXT)")
                .unwrap();
            conn.execute(
                "CREATE TRIGGER bip BEFORE INSERT ON tp BEGIN \
                    INSERT INTO logp(seq, ev) VALUES (\
                        (SELECT coalesce(max(seq), 0) + 1 FROM logp), \
                        NEW.x || ':' || (SELECT count(*) FROM tp)\
                    ); \
                    SELECT CASE WHEN NEW.x = 'boom' THEN RAISE(ABORT, 'pg_stop') END; \
                 END",
            )
            .unwrap();
            conn.execute("INSERT INTO tp VALUES (30, 'first'), (10, 'second')")
                .unwrap();
            assert_query_typed(
                conn,
                "SELECT seq, ev FROM logp ORDER BY seq",
                &[
                    vec![int(1), text("first:0")],
                    vec![int(2), text("second:1")],
                ],
                &format!("{pg_ctx}: trigger runs in input order, not PK order"),
            );
            let err = conn
                .execute("INSERT INTO tp VALUES (20, 'ok'), (5, 'boom'), (40, 'after')")
                .unwrap_err();
            assert!(
                matches!(&err, LimboError::Raise(ResolveType::Abort, msg) if msg == "pg_stop"),
                "{pg_ctx}: expected Raise(Abort, \"pg_stop\"), got {err:?}"
            );
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM tp"), 2, "{pg_ctx}");
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM logp"), 2, "{pg_ctx}");
            assert_integrity_ok(conn, &pg_ctx);
        }
    }
}

/// Case 12 PostgreSQL `FOR EACH STATEMENT` conformance oracle (`T-PG.9.3`, `T-T1.7.1`,
/// https://www.postgresql.org/docs/19/sql-createtrigger.html):
/// Do: attach an `AFTER INSERT ... FOR EACH STATEMENT` trigger to a table and execute a 3-row
/// multi-row `INSERT` `(4, 4), (2, 2), (3, 3)` followed by a 2-row `INSERT` `(6, 6), (5, 5)`
/// across WAL and Versioned storage (equivalent to PG 19's `EXECUTE FUNCTION log_stmt()`).
/// Expect: the statement trigger fires exactly once per `INSERT` statement (`1` after the 3-row
/// batch, `2` after the second batch), never once per row.
#[test]
#[ignore = "pre-existing engine gap: FOR EACH STATEMENT triggers"]
fn oracle_12_pg_statement_trigger_conformance() {
    for backend in BACKENDS {
        let ctx = format!("Postgres-STMT-TRIGGER/{backend:?}");
        let db = open_db(DialectKind::Postgres, backend, default_opts());
        let conn = &db.conn;
        conn.execute("CREATE TABLE t(k INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        conn.execute("CREATE TABLE eventlog(n INTEGER)").unwrap();
        conn.execute(
            "CREATE TRIGGER t_ai AFTER INSERT ON t FOR EACH STATEMENT BEGIN \
                INSERT INTO eventlog VALUES (1); \
             END",
        )
        .unwrap();

        conn.execute("INSERT INTO t VALUES (4, 4), (2, 2), (3, 3)")
            .unwrap();
        assert_eq!(conn.changes(), 3, "{ctx}");
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM eventlog"),
            1,
            "{ctx}: FOR EACH STATEMENT trigger must fire once for a 3-row INSERT"
        );
        assert_query_typed(
            conn,
            "SELECT k, n FROM t ORDER BY k",
            &[
                vec![int(2), int(2)],
                vec![int(3), int(3)],
                vec![int(4), int(4)],
            ],
            &ctx,
        );

        conn.execute("INSERT INTO t VALUES (6, 6), (5, 5)").unwrap();
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM eventlog"),
            2,
            "{ctx}: second multi-row INSERT fires statement trigger once more"
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 13 (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Do: execute multi-row `INSERT`s using dialect-appropriate volatile defaults and sequences:
/// - Under SQLite: 64-bit integer `DEFAULT (random())` and inline `random()` across 32 rows,
///   plus `CREATE SEQUENCE` + `nextval()` / `DEFAULT (nextval())` / `currval()`.
/// - Under PostgreSQL: exact per-row volatile evaluation via inline `nextval()`,
///   `DEFAULT (nextval())`, and a 32-row unsorted batch combining both `DEFAULT (nextval())`
///   and inline `nextval()`, plus `currval()`.
///
/// Expect: SQLite `random()` produces typed 64-bit integers with distinct draws per row (never
/// constant-folded or truncated to `{0, 1}`, tolerating a single theoretical collision out of 32),
/// and `nextval()` assigns sequence values strictly in input row order with exact `currval()`.
/// See `oracle_13_pg_random_double_precision_conformance` and `oracle_13_pg_lastval_conformance`
/// for the PG 19 `double precision` `random()` and `lastval()` conformance fixtures.
#[test]
fn oracle_13_volatile_defaults_and_sequences() {
    const VOLATILE_ROWS: i64 = 32;

    for dialect in DIALECTS {
        for backend in BACKENDS {
            let ctx = format!("{dialect:?}/{backend:?}");
            let db = open_db(dialect, backend, default_opts());
            let conn = &db.conn;

            if matches!(dialect, DialectKind::Sqlite) {
                conn.execute(
                    "CREATE TABLE vr(id INTEGER PRIMARY KEY, d INTEGER DEFAULT (random()), e INTEGER)",
                )
                .unwrap();
                let mut vals = Vec::with_capacity(usize::try_from(VOLATILE_ROWS).unwrap());
                for i in 1..=VOLATILE_ROWS {
                    vals.push(format!("({i}, random())"));
                }
                conn.execute(format!("INSERT INTO vr(id, e) VALUES {}", vals.join(", ")))
                    .unwrap();
                let d_rows = query(conn, "SELECT d FROM vr");
                let e_rows = query(conn, "SELECT e FROM vr");
                assert_eq!(
                    d_rows.len(),
                    usize::try_from(VOLATILE_ROWS).unwrap(),
                    "{ctx}"
                );
                assert_eq!(
                    e_rows.len(),
                    usize::try_from(VOLATILE_ROWS).unwrap(),
                    "{ctx}"
                );
                let d_set: HashSet<i64> = d_rows
                    .into_iter()
                    .map(|r| match r[0] {
                        Value::Numeric(Numeric::Integer(v)) => v,
                        ref other => {
                            panic!("{ctx}: expected SQLite 64-bit integer random(), got {other:?}")
                        }
                    })
                    .collect();
                let e_set: HashSet<i64> = e_rows
                    .into_iter()
                    .map(|r| match r[0] {
                        Value::Numeric(Numeric::Integer(v)) => v,
                        ref other => {
                            panic!("{ctx}: expected SQLite 64-bit integer random(), got {other:?}")
                        }
                    })
                    .collect();
                // Require at least VOLATILE_ROWS - 1 distinct 64-bit draws: tolerates a single
                // theoretical birthday collision while rejecting constant-folding, {0,1}
                // truncation, or per-chunk caching of size >= 2.
                let min_distinct = usize::try_from(VOLATILE_ROWS - 1).unwrap();
                assert!(
                    d_set.len() >= min_distinct,
                    "{ctx}: DEFAULT (random()) distinct count {} < {min_distinct}",
                    d_set.len()
                );
                assert!(
                    e_set.len() >= min_distinct,
                    "{ctx}: inline random() distinct count {} < {min_distinct}",
                    e_set.len()
                );
            }

            conn.execute("CREATE SEQUENCE seq START WITH 10 INCREMENT BY 3")
                .unwrap();
            conn.execute("CREATE TABLE vs(id INTEGER PRIMARY KEY, sv INTEGER)")
                .unwrap();
            conn.execute(
                "INSERT INTO vs(id, sv) VALUES \
                 (30, nextval('seq')), (10, nextval('seq')), (20, nextval('seq')), (5, nextval('seq'))",
            )
            .unwrap();
            assert_query_typed(
                conn,
                "SELECT id, sv FROM vs ORDER BY id",
                &[
                    vec![int(5), int(19)],
                    vec![int(10), int(13)],
                    vec![int(20), int(16)],
                    vec![int(30), int(10)],
                ],
                &format!(
                    "{ctx}: nextval() must run in input row order (30->10, 10->13, 20->16, 5->19)"
                ),
            );
            assert_eq!(
                scalar_i64(conn, "SELECT currval('seq')"),
                19,
                "{ctx}: currval() must match exact last-row evaluation"
            );

            conn.execute("CREATE SEQUENCE dseq START WITH 100 INCREMENT BY 5")
                .unwrap();
            conn.execute(
                "CREATE TABLE vd(id INTEGER PRIMARY KEY, sv INTEGER DEFAULT (nextval('dseq')))",
            )
            .unwrap();
            conn.execute("INSERT INTO vd(id) VALUES (40), (10), (30), (20)")
                .unwrap();
            assert_query_typed(
                conn,
                "SELECT id, sv FROM vd ORDER BY id",
                &[
                    vec![int(10), int(105)],
                    vec![int(20), int(115)],
                    vec![int(30), int(110)],
                    vec![int(40), int(100)],
                ],
                &format!("{ctx}: DEFAULT (nextval('dseq')) must evaluate in input order"),
            );
            assert_eq!(
                scalar_i64(conn, "SELECT currval('dseq')"),
                115,
                "{ctx}: currval('dseq') matches last row"
            );

            conn.execute("CREATE SEQUENCE s32d START WITH 1 INCREMENT BY 1")
                .unwrap();
            conn.execute("CREATE SEQUENCE s32e START WITH 1001 INCREMENT BY 1")
                .unwrap();
            conn.execute(
                "CREATE TABLE v32(id INTEGER PRIMARY KEY, d INTEGER DEFAULT (nextval('s32d')), e INTEGER)",
            )
            .unwrap();
            let mut tuples = Vec::with_capacity(usize::try_from(VOLATILE_ROWS).unwrap());
            let mut expected_v32: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
            for i in 0..VOLATILE_ROWS {
                // gcd(19, 32) = 1 => bijection over 1..=32 in unsorted input order.
                let id = ((i * 19 + 7) % VOLATILE_ROWS) + 1;
                tuples.push(format!("({id}, nextval('s32e'))"));
                expected_v32.insert(id, (i + 1, 1001 + i));
            }
            conn.execute(format!(
                "INSERT INTO v32(id, e) VALUES {}",
                tuples.join(", ")
            ))
            .unwrap();
            let want_v32: Vec<Vec<Value>> = expected_v32
                .into_iter()
                .map(|(id, (d, e))| vec![int(id), int(d), int(e)])
                .collect();
            assert_query_typed(
                conn,
                "SELECT id, d, e FROM v32 ORDER BY id",
                &want_v32,
                &format!("{ctx}: 32-row unsorted DEFAULT(nextval) + inline nextval"),
            );
            assert_eq!(
                scalar_i64(conn, "SELECT currval('s32d')"),
                VOLATILE_ROWS,
                "{ctx}"
            );
            assert_eq!(
                scalar_i64(conn, "SELECT currval('s32e')"),
                1000 + VOLATILE_ROWS,
                "{ctx}"
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Case 13 PostgreSQL `random()` conformance oracle (`T-PG.9.3`, `T-T1.7.1`,
/// https://www.postgresql.org/docs/19/functions-math.html):
/// Do: insert 32 rows using `DEFAULT (random())` and inline `random()` into `DOUBLE PRECISION`
/// columns and into an `INTEGER` column under `PostgresDialect` across WAL and Versioned.
/// Expect: PG 19 `random()` returns typed `DOUBLE PRECISION` values strictly in `[0.0, 1.0)`
/// with distinct draws per row (`>= 31` distinct IEEE-754 bit patterns out of 32), and
/// assigning `random()` to an `INTEGER` column yields only `{0, 1}`.
#[test]
#[ignore = "pre-existing engine gap: PostgresDialect random() returns SQLite i64 instead of PG 19 double precision in [0.0, 1.0)"]
fn oracle_13_pg_random_double_precision_conformance() {
    const ROWS: i64 = 32;

    for backend in BACKENDS {
        let ctx = format!("Postgres-RANDOM/{backend:?}");
        let db = open_db(DialectKind::Postgres, backend, default_opts());
        let conn = &db.conn;

        let direct = query(conn, "SELECT random()");
        assert_eq!(direct.len(), 1, "{ctx}");
        match direct[0][0] {
            Value::Numeric(Numeric::Float(f)) => {
                let x = f64::from(f);
                assert!(
                    (0.0..1.0).contains(&x),
                    "{ctx}: direct SELECT random()={x} outside [0.0, 1.0)"
                );
            }
            ref other => panic!(
                "{ctx}: direct SELECT random() must return PG double precision in [0.0, 1.0), got {other:?}"
            ),
        }

        conn.execute(
            "CREATE TABLE vr(id INTEGER PRIMARY KEY, d DOUBLE PRECISION DEFAULT (random()), e DOUBLE PRECISION)",
        )
        .unwrap();
        let mut vals = Vec::with_capacity(usize::try_from(ROWS).unwrap());
        for i in 1..=ROWS {
            vals.push(format!("({i}, random())"));
        }
        conn.execute(format!("INSERT INTO vr(id, e) VALUES {}", vals.join(", ")))
            .unwrap();

        let mut d_bits = HashSet::new();
        let mut e_bits = HashSet::new();
        let rows = query(conn, "SELECT d, e FROM vr ORDER BY id");
        assert_eq!(rows.len(), usize::try_from(ROWS).unwrap(), "{ctx}");
        for (idx, row) in rows.iter().enumerate() {
            let d = match row[0] {
                Value::Numeric(Numeric::Float(f)) => f64::from(f),
                ref other => {
                    panic!("{ctx} row {idx}: expected PG double precision for d, got {other:?}")
                }
            };
            let e = match row[1] {
                Value::Numeric(Numeric::Float(f)) => f64::from(f),
                ref other => {
                    panic!("{ctx} row {idx}: expected PG double precision for e, got {other:?}")
                }
            };
            assert!(
                (0.0..1.0).contains(&d),
                "{ctx} row {idx}: PG random() d={d} outside [0.0, 1.0)"
            );
            assert!(
                (0.0..1.0).contains(&e),
                "{ctx} row {idx}: PG random() e={e} outside [0.0, 1.0)"
            );
            d_bits.insert(d.to_bits());
            e_bits.insert(e.to_bits());
        }
        let min_distinct = usize::try_from(ROWS - 1).unwrap();
        assert!(
            d_bits.len() >= min_distinct,
            "{ctx}: PG DEFAULT (random()) distinct float count {} < {min_distinct}",
            d_bits.len()
        );
        assert!(
            e_bits.len() >= min_distinct,
            "{ctx}: PG inline random() distinct float count {} < {min_distinct}",
            e_bits.len()
        );

        conn.execute("CREATE TABLE vri(id INTEGER PRIMARY KEY, d INTEGER DEFAULT (random()))")
            .unwrap();
        let id_list = (1..=ROWS)
            .map(|i| format!("({i})"))
            .collect::<Vec<_>>()
            .join(", ");
        conn.execute(format!("INSERT INTO vri(id) VALUES {id_list}"))
            .unwrap();
        for row in query(conn, "SELECT d FROM vri") {
            match row[0] {
                Value::Numeric(Numeric::Integer(v)) if v == 0 || v == 1 => {}
                ref other => {
                    panic!("{ctx}: PG random() assigned to INTEGER must be 0 or 1, got {other:?}")
                }
            }
        }
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 13 PostgreSQL `lastval()` conformance oracle (`T-PG.9.3`, `T-T1.7.1`,
/// https://www.postgresql.org/docs/19/functions-sequence.html):
/// Do: advance two distinct sequences (`s` starting at 10, `other_seq` starting at 100), both
/// directly and inside a multi-row `INSERT`, switching between them under `PostgresDialect`.
/// Expect: `lastval()` always equals the value most recently obtained from `nextval()` on any
/// sequence in the session, while `currval('s')` stays pinned to sequence `s`.
#[test]
#[ignore = "pre-existing engine gap: PostgreSQL lastval() session sequence function"]
fn oracle_13_pg_lastval_conformance() {
    for backend in BACKENDS {
        let ctx = format!("Postgres-LASTVAL/{backend:?}");
        let db = open_db(DialectKind::Postgres, backend, default_opts());
        let conn = &db.conn;

        conn.execute("CREATE SEQUENCE s START WITH 10").unwrap();
        conn.execute("CREATE SEQUENCE other_seq START WITH 100")
            .unwrap();

        assert_query_typed(
            conn,
            "SELECT nextval('s'), lastval()",
            &[vec![int(10), int(10)]],
            &format!("{ctx}: initial nextval('s') sets lastval()"),
        );
        assert_query_typed(
            conn,
            "SELECT nextval('other_seq'), currval('s'), lastval()",
            &[vec![int(100), int(10), int(100)]],
            &format!("{ctx}: switching to other_seq leaves currval('s')=10 and sets lastval()=100"),
        );

        conn.execute("CREATE TABLE lv(id INTEGER PRIMARY KEY, v INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO lv VALUES (30, nextval('s')), (10, nextval('s'))")
            .unwrap();
        assert_eq!(scalar_i64(conn, "SELECT lastval()"), 12, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT nextval('other_seq'), currval('s'), lastval()",
            &[vec![int(101), int(12), int(101)]],
            &format!("{ctx}: switching back after multi-row INSERT"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 14 (`T-T1.7.1`, `AC-T1.8.6`, `T-T1.3.2`, `T-PG.9.3`):
/// Do: insert 500 unsorted, duplicate-free rows in a single multi-row `INSERT` into a table
/// with an `INTEGER PRIMARY KEY`, two secondary `UNIQUE` indexes (`u1`, `u2`), and one
/// non-unique index (`grp`), after a 1-row seed so `changes()` != `total_changes()`, across
/// SQLite and PostgreSQL dialects and WAL/Versioned backends. Then verify atomic rollback and
/// lowest-row-index error precedence on a failing 500-row batch where `u2` duplicates at slots
/// 120 (`id=2213`) and 350 (`id=2023`) precede a `CHECK` failure at slot 452 (`id=2117`), so
/// premature PK sorting would flip the error from `UNIQUE` to `CHECK`.
/// Expect:
/// - `last_insert_rowid()` equals the 500th input row's PK (`377`), NOT max PK (`500`);
/// - `changes() == 500` and `total_changes() == 501` via both `Connection` API and SQL;
/// - every PK, `u1`, `u2`, and `grp` lookup matches an independent typed reference map;
/// - `PRAGMA integrity_check == ok` before and after the failing 500-row rollback test.
#[test]
fn oracle_14_large_500_row_unsorted_multi_index_batch_and_counters() {
    const N: i64 = 500;
    const GROUPS: i64 = 25;

    let mut expected_by_id: BTreeMap<i64, (i64, String, i64, String)> = BTreeMap::new();
    let mut expected_by_u1: BTreeMap<i64, (i64, String)> = BTreeMap::new();
    let mut expected_by_u2: BTreeMap<String, (i64, String)> = BTreeMap::new();
    let mut expected_grp_sums: BTreeMap<i64, (i64, i64)> = BTreeMap::new();
    let mut tuples = Vec::with_capacity(usize::try_from(N).unwrap());
    let mut last_input_id = 0_i64;

    for i in 0..N {
        // gcd(197, 500) = gcd(313, 500) = gcd(409, 500) = 1 => three independent bijections.
        let id = ((i * 197 + 73) % N) + 1;
        let u1 = ((i * 313 + 19) % N) + 1001;
        let u2 = format!("k-{:04}", (i * 409 + 11) % N);
        let grp = i % GROUPS;
        let payload = format!("row-{i}");
        last_input_id = id;
        tuples.push(format!("({id}, {u1}, '{u2}', {grp}, '{payload}')"));
        expected_by_id.insert(id, (u1, u2.clone(), grp, payload.clone()));
        expected_by_u1.insert(u1, (id, payload.clone()));
        expected_by_u2.insert(u2, (id, payload));
        let entry = expected_grp_sums.entry(grp).or_insert((0, 0));
        entry.0 += 1;
        entry.1 += id;
    }
    assert_eq!(expected_by_id.len(), 500);
    assert_eq!(last_input_id, 377);
    let batch_sql = format!("INSERT INTO big VALUES {}", tuples.join(", "));

    for dialect in DIALECTS {
        for backend in BACKENDS {
            let ctx = format!("{dialect:?}/{backend:?}");
            let db = open_db(dialect, backend, default_opts());
            let conn = &db.conn;
            conn.execute(
                "CREATE TABLE big(\
                    id INTEGER PRIMARY KEY, \
                    u1 INTEGER UNIQUE, \
                    u2 TEXT UNIQUE, \
                    grp INTEGER CHECK (grp >= 0), \
                    payload TEXT\
                 )",
            )
            .unwrap();
            conn.execute("CREATE INDEX idx_big_grp ON big(grp)")
                .unwrap();
            conn.execute("INSERT INTO big VALUES (10000, 99999, 'seed', 99, 'seed')")
                .unwrap();

            conn.execute(&batch_sql).unwrap();
            assert_eq!(conn.changes(), N, "{ctx}: conn.changes()");
            assert_eq!(scalar_i64(conn, "SELECT changes()"), N, "{ctx}: changes()");
            assert_eq!(conn.total_changes(), N + 1, "{ctx}: conn.total_changes()");
            assert_eq!(
                scalar_i64(conn, "SELECT total_changes()"),
                N + 1,
                "{ctx}: total_changes()"
            );
            assert_eq!(
                conn.last_insert_rowid(),
                last_input_id,
                "{ctx}: last_insert_rowid() must be last input row (377), not max PK (500)"
            );
            assert_eq!(
                scalar_i64(conn, "SELECT last_insert_rowid()"),
                last_input_id,
                "{ctx}: SQL last_insert_rowid()"
            );

            let want_all: Vec<Vec<Value>> = expected_by_id
                .iter()
                .map(|(id, (u1, u2, grp, payload))| {
                    vec![
                        int(*id),
                        int(*u1),
                        owned_text(u2.clone()),
                        int(*grp),
                        owned_text(payload.clone()),
                    ]
                })
                .collect();
            assert_query_typed(
                conn,
                "SELECT id, u1, u2, grp, payload FROM big WHERE id <= 500 ORDER BY id",
                &want_all,
                &format!("{ctx}: PK scan"),
            );

            let want_u1: Vec<Vec<Value>> = expected_by_u1
                .iter()
                .map(|(u1, (id, payload))| vec![int(*u1), int(*id), owned_text(payload.clone())])
                .collect();
            assert_query_typed(
                conn,
                "SELECT u1, id, payload FROM big WHERE u1 < 99999 ORDER BY u1",
                &want_u1,
                &format!("{ctx}: u1 index scan"),
            );
            for probe_u1 in [1001_i64, 1250, 1500] {
                let (want_id, want_payload) = &expected_by_u1[&probe_u1];
                assert_query_typed(
                    conn,
                    &format!("SELECT id, payload FROM big WHERE u1 = {probe_u1}"),
                    &[vec![int(*want_id), owned_text(want_payload.clone())]],
                    &format!("{ctx}: point lookup u1={probe_u1}"),
                );
            }

            let want_u2: Vec<Vec<Value>> = expected_by_u2
                .iter()
                .map(|(u2, (id, payload))| {
                    vec![
                        owned_text(u2.clone()),
                        int(*id),
                        owned_text(payload.clone()),
                    ]
                })
                .collect();
            assert_query_typed(
                conn,
                "SELECT u2, id, payload FROM big WHERE u2 != 'seed' ORDER BY u2",
                &want_u2,
                &format!("{ctx}: u2 index scan"),
            );
            for probe_u2 in ["k-0000", "k-0249", "k-0499"] {
                let (want_id, want_payload) = &expected_by_u2[probe_u2];
                assert_query_typed(
                    conn,
                    &format!("SELECT id, payload FROM big WHERE u2 = '{probe_u2}'"),
                    &[vec![int(*want_id), owned_text(want_payload.clone())]],
                    &format!("{ctx}: point lookup u2={probe_u2}"),
                );
            }

            for (grp, (want_cnt, want_sum)) in &expected_grp_sums {
                assert_query_typed(
                    conn,
                    &format!("SELECT count(*), sum(id) FROM big WHERE grp = {grp}"),
                    &[vec![int(*want_cnt), int(*want_sum)]],
                    &format!("{ctx}: grp={grp}"),
                );
            }
            assert_integrity_ok(conn, &ctx);

            let mut bad_tuples = Vec::with_capacity(usize::try_from(N).unwrap());
            let mut dup_a_id = 0_i64;
            let mut dup_b_id = 0_i64;
            let mut check_id = 0_i64;
            for i in 0..N {
                let id = 2000 + ((i * 197 + 73) % N);
                let u1 = 20000 + ((i * 313 + 19) % N);
                let u2 = if i == 350 {
                    dup_b_id = id;
                    format!("bad-{:04}", (120 * 409 + 11) % N)
                } else {
                    if i == 120 {
                        dup_a_id = id;
                    }
                    format!("bad-{:04}", (i * 409 + 11) % N)
                };
                // Slot 452 (id=2117) sits strictly between the duplicate pair (id=2023 and id=2213),
                // so input order hits UNIQUE first while premature PK sorting hits CHECK first.
                let grp = if i == 452 {
                    check_id = id;
                    -1
                } else {
                    i % GROUPS
                };
                bad_tuples.push(format!("({id}, {u1}, '{u2}', {grp}, 'bad-{i}')"));
            }
            assert_eq!((dup_b_id, check_id, dup_a_id), (2023, 2117, 2213));
            assert!(
                dup_b_id < check_id && check_id < dup_a_id,
                "CHECK PK {check_id} must sit strictly between duplicate PKs {dup_b_id} and {dup_a_id}"
            );
            let err = conn
                .execute(format!("INSERT INTO big VALUES {}", bad_tuples.join(", ")))
                .unwrap_err();
            assert_unique_err(
                err,
                "big.u2",
                &format!("{ctx}: 500-row intra-batch u2 dup at row 350 vs CHECK at row 452"),
            );
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM big"),
                N + 1,
                "{ctx}: failing 500-row batch must roll back atomically"
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Pager MVCC mode parity (`T-T1.3.2`, `T-T1.7.1`, `T-PG.9.3`):
/// Do: enable `PRAGMA journal_mode = mvcc` on file-backed SQLite and PostgreSQL databases
/// and verify self-referencing FKs, lowest-row-index cross-constraint precedence, multi-unique
/// `ON CONFLICT DO NOTHING` (both ascending and trigger-free unsorted 3-row witness, plus
/// SQLite `OR IGNORE`), and a 500-row unsorted multi-index batch (`last_insert_rowid()`,
/// `changes()`, `total_changes()`, `PRAGMA integrity_check`).
/// Expect: identical observable behavior to WAL and Versioned storage.
#[test]
fn oracle_15_pager_mvcc_journal_mode_parity() {
    for dialect in DIALECTS {
        let ctx = format!("{dialect:?}/PagerMvcc");
        let db = open_db(dialect, Backend::Wal, default_opts());
        let conn = &db.conn;
        conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        conn.execute("PRAGMA foreign_keys = ON").unwrap();

        conn.execute("CREATE TABLE n(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES n(id))")
            .unwrap();
        conn.execute("INSERT INTO n VALUES (1, NULL), (2, 1)")
            .unwrap();
        conn.execute("INSERT INTO n VALUES (4, 3), (3, NULL)")
            .unwrap();
        assert_query_typed(
            conn,
            "SELECT id, parent FROM n ORDER BY id",
            &[
                vec![int(1), Value::Null],
                vec![int(2), int(1)],
                vec![int(3), Value::Null],
                vec![int(4), int(3)],
            ],
            &format!("{ctx}: self-ref FK under pager MVCC"),
        );

        conn.execute(
            "CREATE TABLE u(a INTEGER PRIMARY KEY, b INTEGER UNIQUE, c INTEGER CHECK (c > 0))",
        )
        .unwrap();
        conn.execute("INSERT INTO u VALUES (1, 1, 1)").unwrap();
        let err = conn
            .execute("INSERT INTO u VALUES (2, 1, 1), (3, 3, -1)")
            .unwrap_err();
        assert_unique_err(err, "u.b", &format!("{ctx} row1 UNIQUE vs row2 CHECK"));
        let err = conn
            .execute("INSERT INTO u VALUES (2, 2, -1), (3, 1, 1)")
            .unwrap_err();
        assert_check_err(err, "c > 0", &format!("{ctx} row1 CHECK vs row2 UNIQUE"));
        assert_query_typed(
            conn,
            "SELECT a, b, c FROM u",
            &[vec![int(1), int(1), int(1)]],
            &ctx,
        );

        conn.execute(
            "CREATE TABLE m(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 INTEGER UNIQUE)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO m VALUES (2, 20, 200), (3, 20, 300), (4, 40, 300) ON CONFLICT DO NOTHING",
        )
        .unwrap();
        assert_eq!(conn.changes(), 2, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, u1, u2 FROM m ORDER BY id",
            &[
                vec![int(2), int(20), int(200)],
                vec![int(4), int(40), int(300)],
            ],
            &format!("{ctx}: multi-unique DO NOTHING under pager MVCC"),
        );

        conn.execute(
            "CREATE TABLE m_unsorted(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 INTEGER UNIQUE)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO m_unsorted VALUES (30, 100, 1), (10, 100, 2), (20, 200, 2) \
             ON CONFLICT DO NOTHING",
        )
        .unwrap();
        assert_eq!(conn.changes(), 2, "{ctx}: unsorted DO NOTHING changes()");
        assert_eq!(scalar_i64(conn, "SELECT changes()"), 2, "{ctx}");
        assert_query_typed(
            conn,
            "SELECT id, u1, u2 FROM m_unsorted ORDER BY id",
            &[
                vec![int(20), int(200), int(2)],
                vec![int(30), int(100), int(1)],
            ],
            &format!("{ctx}: trigger-free unsorted DO NOTHING under pager MVCC"),
        );

        if matches!(dialect, DialectKind::Sqlite) {
            conn.execute(
                "CREATE TABLE m_unsorted_ign(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 INTEGER UNIQUE)",
            )
            .unwrap();
            conn.execute(
                "INSERT OR IGNORE INTO m_unsorted_ign VALUES (30, 100, 1), (10, 100, 2), (20, 200, 2)",
            )
            .unwrap();
            assert_eq!(conn.changes(), 2, "{ctx}: unsorted OR IGNORE changes()");
            assert_query_typed(
                conn,
                "SELECT id, u1, u2 FROM m_unsorted_ign ORDER BY id",
                &[
                    vec![int(20), int(200), int(2)],
                    vec![int(30), int(100), int(1)],
                ],
                &format!("{ctx}: trigger-free unsorted OR IGNORE under pager MVCC"),
            );
        }

        conn.execute(
            "CREATE TABLE big(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 TEXT UNIQUE, grp INTEGER)",
        )
        .unwrap();
        conn.execute("CREATE INDEX idx_big_grp ON big(grp)")
            .unwrap();
        let mut tuples = Vec::with_capacity(500);
        for i in 0_i64..500 {
            let id = ((i * 197 + 73) % 500) + 1;
            let u1 = ((i * 313 + 19) % 500) + 1001;
            let u2 = format!("m-{:04}", (i * 409 + 11) % 500);
            let grp = i % 25;
            tuples.push(format!("({id}, {u1}, '{u2}', {grp})"));
        }
        conn.execute(format!("INSERT INTO big VALUES {}", tuples.join(", ")))
            .unwrap();
        assert_eq!(conn.changes(), 500, "{ctx}");
        assert_eq!(conn.last_insert_rowid(), 377, "{ctx}");
        assert_eq!(scalar_i64(conn, "SELECT count(*) FROM big"), 500, "{ctx}");
        assert_integrity_ok(conn, &ctx);
    }
}
