//! Sequential-semantics oracle pinning suite for multi-row `INSERT` and `UPSERT`
//! (`T-T1.7.1`, `AC-T1.8.6`, `T-T1.3.2`, `T-PG.9.3`).
//!
//! Pins exact row-at-a-time SQLite 3.54.1 (verified against live `sqlite3 3.54.1`)
//! and PostgreSQL 16.14/19.0 (`vendor/postgres/src/test/regress/sql/insert_conflict.sql`,
//! `docs/design/postgres.md`) semantics across WAL and versioned storage backends so
//! downstream sorted-batch bulk-insert (`W4-B2`) and upsert (`W4-B3`) optimizations
//! cannot alter observable row order, error precedence, triggers, sequences, or counters.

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

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_owned(),
        Value::Numeric(Numeric::Integer(i)) => i.to_string(),
        Value::Numeric(Numeric::Float(f)) => format!("{}", f64::from(*f)),
        Value::Text(t) => t.as_str().to_owned(),
        Value::Blob(b) => format!(
            "x'{}'",
            b.iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        ),
    }
}

fn rows_pipe(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    query(conn, sql)
        .into_iter()
        .map(|row| row.iter().map(cell).collect::<Vec<_>>().join("|"))
        .collect()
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
    assert_eq!(
        rows_pipe(conn, "PRAGMA integrity_check"),
        vec!["ok".to_owned()],
        "{ctx}: PRAGMA integrity_check must report ok"
    );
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
/// reverse 4-node chain all succeed (SQLite 3.54.1 & PG16 end-of-statement immediate FK);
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
            assert_eq!(
                rows_pipe(conn, "SELECT id, parent FROM n ORDER BY id"),
                vec!["1|NULL", "2|1"],
                "{ctx}: forward self-ref"
            );

            conn.execute("INSERT INTO n VALUES (4, 3), (3, NULL)")
                .unwrap();
            assert_eq!(conn.changes(), 2, "{ctx}");
            assert_eq!(
                rows_pipe(conn, "SELECT id, parent FROM n ORDER BY id"),
                vec!["1|NULL", "2|1", "3|NULL", "4|3"],
                "{ctx}: reversed self-ref"
            );

            conn.execute("INSERT INTO n VALUES (5, 5)").unwrap();
            assert_eq!(
                rows_pipe(conn, "SELECT id, parent FROM n WHERE id = 5"),
                vec!["5|5"],
                "{ctx}: self-loop"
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
            assert_eq!(
                rows_pipe(conn, "SELECT id, parent FROM n WHERE id >= 11 ORDER BY id"),
                vec!["11|NULL", "12|11", "13|12", "14|13"],
                "{ctx}: reverse chain"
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
        assert_eq!(
            rows_pipe(conn, "SELECT id, x FROM t1 ORDER BY x"),
            vec!["1|a", "100|b", "101|c"],
            "{ctx}: NULL, 100, NULL -> 1, 100, 101"
        );

        conn.execute("CREATE TABLE t2(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t2(id, x) VALUES (50, 'a'), (NULL, 'b'), (10, 'c'), (NULL, 'd')")
            .unwrap();
        assert_eq!(conn.changes(), 4, "{ctx}");
        assert_eq!(conn.last_insert_rowid(), 52, "{ctx}");
        assert_eq!(
            rows_pipe(conn, "SELECT id, x FROM t2 ORDER BY x"),
            vec!["50|a", "51|b", "10|c", "52|d"],
            "{ctx}: 50, NULL, 10, NULL -> 50, 51, 10, 52"
        );

        conn.execute("CREATE TABLE t3(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t3(id, x) VALUES (-10, 'neg'), (NULL, 'next')")
            .unwrap();
        assert_eq!(conn.last_insert_rowid(), -9, "{ctx}");
        assert_eq!(
            rows_pipe(conn, "SELECT id, x FROM t3 ORDER BY id"),
            vec!["-10|neg", "-9|next"],
            "{ctx}: -10, NULL -> -10, -9"
        );

        conn.execute("CREATE TABLE t4(a TEXT)").unwrap();
        conn.execute("INSERT INTO t4(rowid, a) VALUES (NULL, 'a'), (100, 'b'), (NULL, 'c')")
            .unwrap();
        assert_eq!(conn.last_insert_rowid(), 101, "{ctx}");
        assert_eq!(
            rows_pipe(conn, "SELECT rowid, a FROM t4 ORDER BY a"),
            vec!["1|a", "100|b", "101|c"],
            "{ctx}: implicit rowid NULL, 100, NULL -> 1, 100, 101"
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
            assert_eq!(
                rows_pipe(conn, "SELECT a, b, c FROM u ORDER BY a"),
                vec!["1|1|1"],
                "{ctx}: first failed multi-row statement must leave table unchanged"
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

            assert_eq!(
                rows_pipe(conn, "SELECT a, b, c FROM u ORDER BY a"),
                vec!["1|1|1"],
                "{ctx}: failed statements must not mutate table"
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
        assert_eq!(
            rows_pipe(conn, "SELECT k, n FROM c WHERE k = 'a'"),
            vec!["a|3"],
            "{ctx}: double hit on existing key accumulates in order"
        );

        conn.execute(
            "INSERT INTO c VALUES ('b', 1), ('b', 2), ('b', 4) ON CONFLICT(k) DO UPDATE SET n = n + excluded.n",
        )
        .unwrap();
        assert_eq!(
            rows_pipe(conn, "SELECT k, n FROM c WHERE k = 'b'"),
            vec!["b|7"],
            "{ctx}: insert + two updates on fresh key"
        );

        conn.execute(
            "INSERT INTO c VALUES ('ord', 1), ('ord', 2), ('ord', 3) ON CONFLICT(k) DO UPDATE SET n = n * 10 + excluded.n",
        )
        .unwrap();
        assert_eq!(
            rows_pipe(conn, "SELECT k, n FROM c WHERE k = 'ord'"),
            vec!["ord|123"],
            "{ctx}: non-commutative DO UPDATE proves exact input row order"
        );

        conn.execute("CREATE TABLE ci(id INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        conn.execute(
            "INSERT INTO ci VALUES (10, 1), (10, 2), (10, 3) ON CONFLICT(id) DO UPDATE SET n = n * 10 + excluded.n",
        )
        .unwrap();
        assert_eq!(
            rows_pipe(conn, "SELECT id, n FROM ci"),
            vec!["10|123"],
            "{ctx}: rowid-alias PK triple hit"
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 4 PostgreSQL baseline (`T-PG.9.3`, `T-T1.7.1`,
/// `vendor/postgres/src/test/regress/sql/insert_conflict.sql:464-488`):
/// Do: run PostgreSQL-valid multi-row `ON CONFLICT DO NOTHING` with intra-batch duplicates
/// (allowed in PG16/19, first row wins) and disjoint single-hit `ON CONFLICT DO UPDATE`
/// under `PostgresDialect`.
/// Note: enforcing PG16 SQLSTATE `21000` ("ON CONFLICT DO UPDATE command cannot affect row
/// a second time") on intra-batch double `DO UPDATE` is a pre-existing `19ed60d23` engine gap
/// tracked for `W4-B3` (this baseline suite does not assert broken SQLite accumulation for PG).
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
        assert_eq!(
            rows_pipe(conn, "SELECT f1, f2 FROM selfconflict ORDER BY f1"),
            vec!["1|1"],
            "{ctx}: PG ON CONFLICT DO NOTHING keeps first row of intra-batch duplicate"
        );

        conn.execute(
            "INSERT INTO selfconflict VALUES (3, 30), (1, 100), (2, 20) \
             ON CONFLICT(f1) DO UPDATE SET f2 = selfconflict.f2 + excluded.f2",
        )
        .unwrap();
        assert_eq!(conn.changes(), 3, "{ctx}");
        assert_eq!(
            rows_pipe(conn, "SELECT f1, f2 FROM selfconflict ORDER BY f1"),
            vec!["1|101", "2|20", "3|30"],
            "{ctx}: single-hit DO UPDATE mixed with unsorted fresh inserts"
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 5 (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Do: insert multi-row batches with `ON CONFLICT DO NOTHING` and `INSERT OR IGNORE` into a
/// table with PK + two secondary `UNIQUE` indexes and an `AFTER INSERT` audit trigger, where
/// an earlier intra-batch conflict on one unique index suppresses a row before it can claim
/// keys in the remaining unique indexes.
/// Expect: suppressed rows never block later rows on other unique indexes, never fire
/// `AFTER INSERT` triggers, and are excluded from `changes()`. Targeted `ON CONFLICT(u1) DO NOTHING`
/// suppresses only `u1` collisions while failing atomically on untargeted `u2` collisions.
#[test]
fn oracle_05_on_conflict_do_nothing_and_or_ignore_multi_unique_indexes() {
    for dialect in DIALECTS {
        for backend in BACKENDS {
            let ctx = format!("{dialect:?}/{backend:?}");
            let db = open_db(dialect, backend, default_opts());
            let conn = &db.conn;
            conn.execute(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 INTEGER UNIQUE)",
            )
            .unwrap();
            conn.execute("CREATE TABLE log(id INTEGER)").unwrap();
            conn.execute(
                "CREATE TRIGGER tr_ai AFTER INSERT ON t BEGIN INSERT INTO log VALUES (NEW.id); END",
            )
            .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 10, 100)").unwrap();

            conn.execute(
                "INSERT INTO t VALUES (2, 20, 200), (3, 20, 300), (4, 40, 300) ON CONFLICT DO NOTHING",
            )
            .unwrap();
            assert_eq!(conn.changes(), 2, "{ctx}: DO NOTHING changes()");
            assert_eq!(scalar_i64(conn, "SELECT changes()"), 2, "{ctx}");
            assert_eq!(
                rows_pipe(conn, "SELECT id, u1, u2 FROM t ORDER BY id"),
                vec!["1|10|100", "2|20|200", "4|40|300"],
                "{ctx}: row 3 suppressed on u1 before claiming u2=300"
            );
            assert_eq!(
                rows_pipe(conn, "SELECT id FROM log"),
                vec!["1", "2", "4"],
                "{ctx}: trigger must not fire for suppressed row 3"
            );

            // Alternating 4-row chain across PK, u2, u1: rows 2 & 3 are both suppressed so row 4 wins.
            conn.execute(
                "INSERT INTO t VALUES (5, 50, 500), (5, 60, 600), (6, 60, 500), (6, 60, 600) \
                 ON CONFLICT DO NOTHING",
            )
            .unwrap();
            assert_eq!(conn.changes(), 2, "{ctx}: 4-row chain changes()");
            assert_eq!(
                rows_pipe(conn, "SELECT id, u1, u2 FROM t WHERE id >= 5 ORDER BY id"),
                vec!["5|50|500", "6|60|600"],
                "{ctx}: alternating-index suppression chain"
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
            "CREATE TABLE t(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 INTEGER UNIQUE)",
        )
        .unwrap();
        conn.execute("CREATE TABLE log(id INTEGER)").unwrap();
        conn.execute(
            "CREATE TRIGGER tr_ai AFTER INSERT ON t BEGIN INSERT INTO log VALUES (NEW.id); END",
        )
        .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 10, 100)").unwrap();
        conn.execute("INSERT OR IGNORE INTO t VALUES (2, 20, 200), (3, 20, 300), (4, 40, 300)")
            .unwrap();
        assert_eq!(conn.changes(), 2, "{ctx}");
        assert_eq!(
            rows_pipe(conn, "SELECT id, u1, u2 FROM t ORDER BY id"),
            vec!["1|10|100", "2|20|200", "4|40|300"],
            "{ctx}"
        );
        assert_eq!(rows_pipe(conn, "SELECT id FROM log"), vec!["1", "2", "4"]);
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
            assert_eq!(
                rows_pipe(conn, "SELECT id, x FROM t ORDER BY id"),
                vec!["1|base"],
                "{ctx}: OR ROLLBACK must undo prior in-tx row 10"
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
            assert_eq!(
                rows_pipe(conn, "SELECT id, x FROM t ORDER BY id"),
                vec!["1|base", "10|tx"],
                "{ctx}: OR ABORT keeps row 10 and rolls back row 2"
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
            assert_eq!(
                rows_pipe(conn, "SELECT id, x FROM t ORDER BY id"),
                vec!["1|base", "2|ok", "10|tx"],
                "{ctx}: OR FAIL keeps row 2 written before failure and skips row 3"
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
            assert_eq!(
                rows_pipe(conn, "SELECT id, u, x FROM t ORDER BY id"),
                vec!["1|20|rep1", "5|51|second"],
                "{ctx}: OR REPLACE deletes both colliding rows and lets last intra-batch row win"
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Case 7 (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Do: test `[FK-bad, valid, dup-PK]`, `[dup-PK, valid, FK-bad]`, and `[FK-bad, valid, valid]`
/// under `PRAGMA foreign_keys = ON` in both SQLite and PostgreSQL dialects, plus separate-statement
/// execution modeling PostgreSQL per-`Execute` pipeline attribution.
/// Expect: inside one multi-row `INSERT`, immediate FK verification runs at statement end while
/// PK/UNIQUE checks run per-row, so both `[FK-bad, valid, dup-PK]` and `[dup-PK, valid, FK-bad]`
/// report `UNIQUE constraint failed: c.id`, whereas `[FK-bad, valid, valid]` (and standalone
/// `[FK-bad]` before `[dup-PK]`) reports `ForeignKeyConstraint`, always rolling back atomically.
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
            assert_eq!(rows_pipe(conn, "SELECT id, pid FROM c"), vec!["10|1"]);

            let err = conn
                .execute("INSERT INTO c VALUES (10, 1), (3, 1), (2, 999)")
                .unwrap_err();
            assert_unique_err(err, "c.id", &format!("{ctx} [dup-PK, valid, FK-bad]"));
            assert_eq!(rows_pipe(conn, "SELECT id, pid FROM c"), vec!["10|1"]);

            let err = conn
                .execute("INSERT INTO c VALUES (2, 999), (3, 1), (4, 1)")
                .unwrap_err();
            assert_fk_err(err, &format!("{ctx} [FK-bad, valid, valid]"));
            assert_eq!(rows_pipe(conn, "SELECT id, pid FROM c"), vec!["10|1"]);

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
            assert_eq!(
                rows_pipe(conn, "SELECT id, u, pid FROM cu"),
                vec!["10|100|1"]
            );

            // Separate statements (PG per-Execute timing): first statement fails FK before dup-PK runs.
            let err = conn.execute("INSERT INTO c VALUES (2, 999)").unwrap_err();
            assert_fk_err(err, &format!("{ctx} standalone FK-bad"));
            assert_eq!(rows_pipe(conn, "SELECT id, pid FROM c"), vec!["10|1"]);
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
        assert_eq!(
            rows_pipe(conn, "SELECT k, v, u FROM w ORDER BY k"),
            vec!["a|2|20", "d|2|40", "m|1|10", "z|3|30"],
            "{ctx}"
        );
        assert_eq!(
            rows_pipe(conn, "SELECT k FROM w WHERE v = 2 ORDER BY k"),
            vec!["a", "d"],
            "{ctx}: non-unique secondary index"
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
        assert_eq!(
            rows_pipe(
                conn,
                "SELECT k, v, u FROM w WHERE k IN ('c', 'e') ORDER BY k"
            ),
            vec!["c|8|60", "e|5|50"],
            "{ctx}: suppressed ('e',6,60) must not claim u=60"
        );

        conn.execute(
            "INSERT INTO w VALUES ('a', 10, 991), ('b', 4, 41), ('a', 100, 992) \
             ON CONFLICT(k) DO UPDATE SET v = v + excluded.v",
        )
        .unwrap();
        assert_eq!(
            rows_pipe(
                conn,
                "SELECT k, v, u FROM w WHERE k IN ('a', 'b') ORDER BY k"
            ),
            vec!["a|112|20", "b|4|41"],
            "{ctx}: WITHOUT ROWID intra-batch double DO UPDATE accumulates"
        );
        assert_eq!(
            rows_pipe(conn, "SELECT k, v FROM w WHERE u = 20"),
            vec!["a|112"],
            "{ctx}: unique secondary index lookup after DO UPDATE"
        );
        assert_eq!(
            rows_pipe(conn, "SELECT k FROM w WHERE v = 4 ORDER BY k"),
            vec!["b"],
            "{ctx}: non-unique secondary index lookup after DO UPDATE"
        );
        match backend {
            Backend::Wal => assert_integrity_ok(conn, &ctx),
            // Pre-existing 19ed60d23 bug: translate/integrity_check.rs:541 emits `Insn::RowId`
            // instead of PK columns for WITHOUT ROWID secondary-index probes, causing false
            // "row N missing from index" errors on Versioned storage. Verify `quick_check` here
            // and verify full `integrity_check` on a PK-only WITHOUT ROWID table below.
            Backend::Versioned => {
                assert_eq!(
                    rows_pipe(conn, "PRAGMA quick_check"),
                    vec!["ok".to_owned()],
                    "{ctx}: PRAGMA quick_check must report ok"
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
        assert_eq!(
            rows_pipe(conn, "SELECT k, v FROM wp ORDER BY k"),
            vec!["a|2", "m|3", "z|1"],
            "{ctx}"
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
        assert_eq!(
            rows_pipe(conn, "SELECT a, b, v FROM wc ORDER BY a, b"),
            vec!["a|1|32", "a|2|3", "b|1|5", "z|2|1"],
            "{ctx}: composite-PK WITHOUT ROWID intra-batch double DO UPDATE"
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
        assert_eq!(
            rows_pipe(conn, "SELECT id, x FROM a ORDER BY id"),
            vec!["1|a", "3|c", "10|d", "11|e"],
            "{ctx}: never reuses deleted max rowid 2"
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
        assert_eq!(
            rows_pipe(conn, "SELECT id, x FROM a WHERE id = 12"),
            vec!["12|after"],
            "{ctx}"
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 10 (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: insert multi-row batches into `STRICT` tables with and without `VIRTUAL` generated
/// columns, testing valid coercion (`'3'` -> `3`), generated-column `CHECK` failure on row `k`,
/// cross-row precedence between `STRICT` type enforcement and `UNIQUE`, and `STORED` column
/// parse refusal at baseline `19ed60d23`.
/// Expect: exact SQLite 3.54.1 generated values, lowest-row-index error precedence between
/// `STRICT` datatype check and `UNIQUE`, atomic rollback, and typed `ParseError` for `STORED`.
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
        let ret = rows_pipe(
            conn,
            "INSERT INTO g(id, x) VALUES (20, '3'), (5, 5), (10, 2) RETURNING id, x, y",
        );
        assert_eq!(
            ret,
            vec!["20|3|31", "5|5|51", "10|2|21"],
            "{ctx}: RETURNING virtual generated column preserves input order"
        );
        assert_eq!(conn.changes(), 3, "{ctx}");
        assert_eq!(
            conn.last_insert_rowid(),
            10,
            "{ctx}: INTEGER PRIMARY KEY is a rowid alias (last input row id=10)"
        );
        assert_eq!(
            rows_pipe(conn, "SELECT id, x, y FROM g ORDER BY id"),
            vec!["5|5|51", "10|2|21", "20|3|31"],
            "{ctx}: STRICT coercion + VIRTUAL generated values"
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
        assert_eq!(
            rows_pipe(conn, "SELECT id, x, y FROM gi ORDER BY id"),
            vec!["5|5|10", "10|2|4", "20|3|6"],
            "{ctx}"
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
        assert_eq!(rows_pipe(conn, "SELECT id, x FROM s"), vec!["1|10"]);

        // Baseline 19ed60d23 refuses STORED generated columns cleanly with ParseError.
        let err = conn
            .execute("CREATE TABLE gs(x INT, y INT GENERATED ALWAYS AS (x + 1) STORED)")
            .unwrap_err();
        assert!(
            matches!(err, LimboError::ParseError(_)),
            "{ctx}: STORED refusal must be typed ParseError, got {err:?}"
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 11 (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Do: execute multi-row `INSERT ... RETURNING` with unsorted keys, mixed explicit/`NULL`
/// rowids, `DEFAULT` columns, `ON CONFLICT DO NOTHING`, and `ON CONFLICT DO UPDATE`.
/// Expect: `RETURNING` emits rows in exact input order (never sorted by PK), omits skipped
/// `DO NOTHING` rows, and emits updated/inserted `DO UPDATE` rows in exact input order.
#[test]
fn oracle_11_returning_preserves_input_order() {
    for backend in BACKENDS {
        let ctx = format!("Sqlite-RETURNING/{backend:?}");
        let db = open_db(DialectKind::Sqlite, backend, default_opts());
        let conn = &db.conn;
        conn.execute("CREATE TABLE r(id INTEGER PRIMARY KEY, x TEXT, d INTEGER DEFAULT 42)")
            .unwrap();
        let ret = rows_pipe(
            conn,
            "INSERT INTO r(id, x) VALUES (NULL, 'first'), (50, 'second'), (NULL, 'third'), (10, 'fourth') \
             RETURNING id, x, d",
        );
        assert_eq!(
            ret,
            vec!["1|first|42", "50|second|42", "51|third|42", "10|fourth|42"],
            "{ctx}: RETURNING must preserve input order with allocated rowids and defaults"
        );

        conn.execute("CREATE TABLE ru(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();
        conn.execute("INSERT INTO ru VALUES (2, 'existing')")
            .unwrap();
        let ret_nothing = rows_pipe(
            conn,
            "INSERT INTO ru VALUES (30, 'a'), (2, 'skip'), (10, 'c') \
             ON CONFLICT DO NOTHING RETURNING id, x",
        );
        assert_eq!(
            ret_nothing,
            vec!["30|a", "10|c"],
            "{ctx}: DO NOTHING RETURNING omits skipped row and keeps input order"
        );
        let ret_update = rows_pipe(
            conn,
            "INSERT INTO ru VALUES (10, 'u10'), (4, 'n4'), (30, 'u30') \
             ON CONFLICT(id) DO UPDATE SET x = ru.x || '+' || excluded.x RETURNING id, x",
        );
        assert_eq!(
            ret_update,
            vec!["10|c+u10", "4|n4", "30|a+u30"],
            "{ctx}: DO UPDATE RETURNING preserves input order"
        );
        assert_integrity_ok(conn, &ctx);
    }

    for backend in BACKENDS {
        let ctx = format!("Postgres-RETURNING/{backend:?}");
        let db = open_db(DialectKind::Postgres, backend, default_opts());
        let conn = &db.conn;
        conn.execute("CREATE TABLE rp(id INTEGER PRIMARY KEY, x TEXT, d INTEGER DEFAULT 42)")
            .unwrap();
        let ret = rows_pipe(
            conn,
            "INSERT INTO rp(id, x) VALUES (30, 'a'), (5, 'b'), (20, 'c'), (1, 'd') \
             RETURNING id, x, d",
        );
        assert_eq!(
            ret,
            vec!["30|a|42", "5|b|42", "20|c|42", "1|d|42"],
            "{ctx}: PG RETURNING must preserve unsorted input order"
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Case 12 (`T-T1.7.1`, `AC-T1.8.6`):
/// Do: attach `BEFORE INSERT` (observing mid-statement table count, logging, and calling
/// `RAISE(IGNORE)` or `RAISE(ABORT, ...)`), `AFTER INSERT` (observing allocated `NEW.id`),
/// and recursive `AFTER INSERT` triggers (`PRAGMA recursive_triggers = ON`) to multi-row `INSERT`s.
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
            conn.execute("CREATE TABLE log(ev TEXT)").unwrap();
            conn.execute(
                "CREATE TRIGGER bi BEFORE INSERT ON t BEGIN \
                    INSERT INTO log VALUES ('bi:' || NEW.x || ':cnt=' || (SELECT count(*) FROM t)); \
                    SELECT CASE WHEN NEW.x = 'skip' THEN RAISE(IGNORE) END; \
                 END",
            )
            .unwrap();
            conn.execute(
                "CREATE TRIGGER ai AFTER INSERT ON t BEGIN \
                    INSERT INTO log VALUES ('ai:' || NEW.id || ':' || NEW.x); \
                 END",
            )
            .unwrap();

            conn.execute("INSERT INTO t(x) VALUES ('a'), ('skip'), ('b')")
                .unwrap();
            assert_eq!(
                rows_pipe(conn, "SELECT id, x FROM t ORDER BY id"),
                vec!["1|a", "2|b"],
                "{ctx}: RAISE(IGNORE) skips only row 2"
            );
            assert_eq!(
                rows_pipe(conn, "SELECT ev FROM log"),
                vec![
                    "bi:a:cnt=0",
                    "ai:1:a",
                    "bi:skip:cnt=1",
                    "bi:b:cnt=1",
                    "ai:2:b",
                ],
                "{ctx}: triggers must observe exact row-by-row mid-statement count"
            );
            assert_integrity_ok(conn, &ctx);
        }

        {
            let db = open_db(DialectKind::Sqlite, backend, default_opts());
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute("CREATE TABLE log(ev TEXT)").unwrap();
            conn.execute(
                "CREATE TRIGGER bi_abort BEFORE INSERT ON t BEGIN \
                    INSERT INTO log VALUES (NEW.x); \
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
            assert_eq!(
                rows_pipe(conn, "SELECT id, depth FROM rec ORDER BY id"),
                vec!["1|2", "2|1", "10|1", "20|0", "100|0"],
                "{ctx}: recursive trigger expands each multi-row input"
            );
            assert_integrity_ok(conn, &ctx);
        }

        {
            let pg_ctx = format!("Postgres-TRIGGERS/{backend:?}");
            let db = open_db(DialectKind::Postgres, backend, default_opts());
            let conn = &db.conn;
            conn.execute("CREATE TABLE tp(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute("CREATE TABLE logp(ev TEXT)").unwrap();
            conn.execute(
                "CREATE TRIGGER bip BEFORE INSERT ON tp BEGIN \
                    INSERT INTO logp VALUES (NEW.x || ':' || (SELECT count(*) FROM tp)); \
                    SELECT CASE WHEN NEW.x = 'boom' THEN RAISE(ABORT, 'pg_stop') END; \
                 END",
            )
            .unwrap();
            conn.execute("INSERT INTO tp VALUES (30, 'first'), (10, 'second')")
                .unwrap();
            assert_eq!(
                rows_pipe(conn, "SELECT ev FROM logp"),
                vec!["first:0", "second:1"],
                "{pg_ctx}: trigger runs in input order, not PK order"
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

/// Case 13 (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Do: execute multi-row `INSERT`s using volatile `DEFAULT (random())`, inline `random()`,
/// and `CREATE SEQUENCE` + `nextval(...)` with unsorted PKs across SQLite and PostgreSQL
/// dialects.
/// Expect: `random()` evaluates freshly per row (32 distinct values, never constant-folded),
/// `nextval()` assigns sequence values strictly in input row order (not PK-sorted order),
/// and `currval()` equals the exact last-row evaluation.
#[test]
fn oracle_13_volatile_defaults_and_sequences() {
    for dialect in DIALECTS {
        for backend in BACKENDS {
            let ctx = format!("{dialect:?}/{backend:?}");
            let db = open_db(dialect, backend, default_opts());
            let conn = &db.conn;

            conn.execute(
                "CREATE TABLE vr(id INTEGER PRIMARY KEY, d INTEGER DEFAULT (random()), e INTEGER)",
            )
            .unwrap();
            let mut vals = Vec::with_capacity(32);
            for i in 1..=32 {
                vals.push(format!("({i}, random())"));
            }
            conn.execute(format!("INSERT INTO vr(id, e) VALUES {}", vals.join(", ")))
                .unwrap();
            let d_set: HashSet<i64> = query(conn, "SELECT d FROM vr")
                .into_iter()
                .map(|r| match r[0] {
                    Value::Numeric(Numeric::Integer(v)) => v,
                    ref other => panic!("{ctx}: expected integer random(), got {other:?}"),
                })
                .collect();
            let e_set: HashSet<i64> = query(conn, "SELECT e FROM vr")
                .into_iter()
                .map(|r| match r[0] {
                    Value::Numeric(Numeric::Integer(v)) => v,
                    ref other => panic!("{ctx}: expected integer random(), got {other:?}"),
                })
                .collect();
            assert_eq!(
                d_set.len(),
                32,
                "{ctx}: DEFAULT (random()) must evaluate distinctly per row"
            );
            assert_eq!(
                e_set.len(),
                32,
                "{ctx}: inline random() must evaluate distinctly per row"
            );

            conn.execute("CREATE SEQUENCE seq START WITH 10 INCREMENT BY 3")
                .unwrap();
            conn.execute("CREATE TABLE vs(id INTEGER PRIMARY KEY, sv INTEGER)")
                .unwrap();
            conn.execute(
                "INSERT INTO vs(id, sv) VALUES \
                 (30, nextval('seq')), (10, nextval('seq')), (20, nextval('seq')), (5, nextval('seq'))",
            )
            .unwrap();
            assert_eq!(
                rows_pipe(conn, "SELECT id, sv FROM vs ORDER BY id"),
                vec!["5|19", "10|13", "20|16", "30|10"],
                "{ctx}: nextval() must run in input row order (30->10, 10->13, 20->16, 5->19)"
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
            assert_eq!(
                rows_pipe(conn, "SELECT id, sv FROM vd ORDER BY id"),
                vec!["10|105", "20|115", "30|110", "40|100"],
                "{ctx}: DEFAULT (nextval('dseq')) must evaluate in input order"
            );
            assert_eq!(
                scalar_i64(conn, "SELECT currval('dseq')"),
                115,
                "{ctx}: currval('dseq') matches last row"
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Case 14 (`T-T1.7.1`, `AC-T1.8.6`, `T-T1.3.2`, `T-PG.9.3`):
/// Do: insert 500 unsorted, duplicate-free rows in a single multi-row `INSERT` into a table
/// with an `INTEGER PRIMARY KEY`, two secondary `UNIQUE` indexes (`u1`, `u2`), and one
/// non-unique index (`grp`), after a 1-row seed so `changes()` != `total_changes()`, across
/// SQLite and PostgreSQL dialects and WAL/Versioned backends. Then verify atomic rollback and
/// lowest-row-index error precedence on a failing 500-row batch.
/// Expect:
/// - `last_insert_rowid()` equals the 500th input row's PK (`377`), NOT max PK (`500`);
/// - `changes() == 500` and `total_changes() == 501` via both `Connection` API and SQL;
/// - every PK, `u1`, `u2`, and `grp` lookup matches an independent reference map;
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

            let got_all = rows_pipe(
                conn,
                "SELECT id, u1, u2, grp, payload FROM big WHERE id <= 500 ORDER BY id",
            );
            let want_all: Vec<String> = expected_by_id
                .iter()
                .map(|(id, (u1, u2, grp, payload))| format!("{id}|{u1}|{u2}|{grp}|{payload}"))
                .collect();
            assert_eq!(got_all, want_all, "{ctx}: PK scan");

            let got_u1 = rows_pipe(
                conn,
                "SELECT u1, id, payload FROM big WHERE u1 < 99999 ORDER BY u1",
            );
            let want_u1: Vec<String> = expected_by_u1
                .iter()
                .map(|(u1, (id, payload))| format!("{u1}|{id}|{payload}"))
                .collect();
            assert_eq!(got_u1, want_u1, "{ctx}: u1 index scan");
            for probe_u1 in [1001_i64, 1250, 1500] {
                let (want_id, want_payload) = &expected_by_u1[&probe_u1];
                assert_eq!(
                    rows_pipe(
                        conn,
                        &format!("SELECT id, payload FROM big WHERE u1 = {probe_u1}")
                    ),
                    vec![format!("{want_id}|{want_payload}")],
                    "{ctx}: point lookup u1={probe_u1}"
                );
            }

            let got_u2 = rows_pipe(
                conn,
                "SELECT u2, id, payload FROM big WHERE u2 != 'seed' ORDER BY u2",
            );
            let want_u2: Vec<String> = expected_by_u2
                .iter()
                .map(|(u2, (id, payload))| format!("{u2}|{id}|{payload}"))
                .collect();
            assert_eq!(got_u2, want_u2, "{ctx}: u2 index scan");
            for probe_u2 in ["k-0000", "k-0249", "k-0499"] {
                let (want_id, want_payload) = &expected_by_u2[probe_u2];
                assert_eq!(
                    rows_pipe(
                        conn,
                        &format!("SELECT id, payload FROM big WHERE u2 = '{probe_u2}'")
                    ),
                    vec![format!("{want_id}|{want_payload}")],
                    "{ctx}: point lookup u2={probe_u2}"
                );
            }

            for (grp, (want_cnt, want_sum)) in &expected_grp_sums {
                assert_eq!(
                    rows_pipe(
                        conn,
                        &format!("SELECT count(*), sum(id) FROM big WHERE grp = {grp}")
                    ),
                    vec![format!("{want_cnt}|{want_sum}")],
                    "{ctx}: grp={grp}"
                );
            }
            assert_integrity_ok(conn, &ctx);

            let mut bad_tuples = Vec::with_capacity(usize::try_from(N).unwrap());
            for i in 0..N {
                let id = 2000 + ((i * 197 + 73) % N);
                let u1 = 20000 + ((i * 313 + 19) % N);
                let u2 = if i == 350 {
                    format!("bad-{:04}", (120 * 409 + 11) % N)
                } else {
                    format!("bad-{:04}", (i * 409 + 11) % N)
                };
                let grp = if i == 450 { -1 } else { i % GROUPS };
                bad_tuples.push(format!("({id}, {u1}, '{u2}', {grp}, 'bad-{i}')"));
            }
            let err = conn
                .execute(format!("INSERT INTO big VALUES {}", bad_tuples.join(", ")))
                .unwrap_err();
            assert_unique_err(
                err,
                "big.u2",
                &format!("{ctx}: 500-row intra-batch u2 dup at row 350 vs CHECK at row 450"),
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
/// `ON CONFLICT DO NOTHING`, and a 500-row unsorted multi-index batch (`last_insert_rowid()`,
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
        assert_eq!(
            rows_pipe(conn, "SELECT id, parent FROM n ORDER BY id"),
            vec!["1|NULL", "2|1", "3|NULL", "4|3"],
            "{ctx}: self-ref FK under pager MVCC"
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
        assert_eq!(rows_pipe(conn, "SELECT a, b, c FROM u"), vec!["1|1|1"]);

        conn.execute(
            "CREATE TABLE m(id INTEGER PRIMARY KEY, u1 INTEGER UNIQUE, u2 INTEGER UNIQUE)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO m VALUES (2, 20, 200), (3, 20, 300), (4, 40, 300) ON CONFLICT DO NOTHING",
        )
        .unwrap();
        assert_eq!(conn.changes(), 2, "{ctx}");
        assert_eq!(
            rows_pipe(conn, "SELECT id, u1, u2 FROM m ORDER BY id"),
            vec!["2|20|200", "4|40|300"],
            "{ctx}: multi-unique DO NOTHING under pager MVCC"
        );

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
