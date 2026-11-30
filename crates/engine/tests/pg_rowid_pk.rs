//! PostgreSQL integer primary key `rowid` alias tests (`docs/design/postgres.md`,
//! T-PG.9.3, CP-T1.12, AC-T1.12.1, T-T1.12.1, AC-T1.8.6, T-T1.7.1).
//!
//! Verifies that newly created PostgreSQL tables with a single-column ascending
//! signed integer primary key (`BIGINT`/`INT8`, `INTEGER`/`INT`/`INT4`,
//! `SMALLINT`/`INT2`) use `ColDefFlags::RowIdAlias` with zero `sqlite_autoindex`,
//! while preserving PostgreSQL `NOT NULL` semantics, SQLite dialect parity,
//! `ALTER COLUMN` key/index integrity, and backward compatibility with legacy
//! on-disk PostgreSQL databases.

use amphora_engine::dialect::POSTGRES_TABLE_SQL_PREFIX;
use amphora_engine::schema::BTreeTable;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, LimboError, MemoryIO, Numeric,
    OpenOptions, PlatformIO, PostgresDialect, SqliteDialect, Value, IO,
};
use std::sync::Arc;

fn open_pg_mem() -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(PostgresDialect::new())).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_pg_file(path: &str) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file(io, path, Arc::new(PostgresDialect::new())).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_pg_file_with_without_rowid(path: &str) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        io,
        path,
        OpenOptions::new(Arc::new(PostgresDialect::new()))
            .db_opts(DatabaseOpts::new().with_without_rowid(true)),
    )
    .unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_sqlite_mem() -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_sqlite_file(path: &str) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open_file(io, path, Arc::new(SqliteDialect)).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn query(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn explain_plan_details(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    query(conn, &format!("EXPLAIN QUERY PLAN {sql}"))
        .into_iter()
        .map(|row| match row.last() {
            Some(Value::Text(t)) => t.as_str().to_string(),
            other => panic!("expected text detail in EXPLAIN QUERY PLAN, got {other:?}"),
        })
        .collect()
}

fn table_indexes(conn: &Arc<Connection>, tbl: &str) -> Vec<String> {
    query(
        conn,
        &format!("SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = '{tbl}'"),
    )
    .into_iter()
    .map(|row| match &row[0] {
        Value::Text(t) => t.as_str().to_string(),
        other => panic!("expected text index name, got {other:?}"),
    })
    .collect()
}

fn int_val(v: &Value) -> i64 {
    match v {
        Value::Numeric(Numeric::Integer(i)) => *i,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn text_val(v: &Value) -> String {
    match v {
        Value::Text(t) => t.as_str().to_string(),
        other => panic!("expected text, got {other:?}"),
    }
}

fn assert_not_null_err(err: LimboError, expected_col: &str) {
    match err {
        LimboError::Constraint(msg) => {
            assert_eq!(
                msg,
                format!("NOT NULL constraint failed: {expected_col}"),
                "expected NOT NULL constraint on {expected_col}, got: {msg}"
            );
        }
        other => panic!("expected LimboError::Constraint(NOT NULL ...), got {other:?}"),
    }
}

fn assert_unique_err(err: LimboError, expected_col: &str) {
    match err {
        LimboError::Constraint(msg) => {
            assert_eq!(
                msg,
                format!("UNIQUE constraint failed: {expected_col}"),
                "expected UNIQUE constraint on {expected_col}, got: {msg}"
            );
        }
        other => panic!("expected LimboError::Constraint(UNIQUE ...), got {other:?}"),
    }
}

fn assert_check_err(err: LimboError, expected_expr: &str) {
    match err {
        LimboError::Constraint(msg) => {
            assert_eq!(
                msg,
                format!("CHECK constraint failed: {expected_expr}"),
                "expected CHECK constraint on {expected_expr}, got: {msg}"
            );
        }
        other => panic!("expected LimboError::Constraint(CHECK ...), got {other:?}"),
    }
}

fn assert_datatype_mismatch_err(err: LimboError) {
    match err {
        LimboError::Constraint(msg) => {
            assert_eq!(
                msg, "datatype mismatch",
                "expected Constraint(datatype mismatch), got: {msg}"
            );
        }
        other => panic!("expected LimboError::Constraint(\"datatype mismatch\"), got {other:?}"),
    }
}

fn assert_parse_err(err: LimboError, expected_msg: &str) {
    match err {
        LimboError::ParseError(msg) => {
            assert_eq!(msg, expected_msg, "unexpected ParseError message");
        }
        other => panic!("expected LimboError::ParseError({expected_msg:?}), got {other:?}"),
    }
}

fn assert_parser_custom_err(err: LimboError, expected_msg: &str) {
    match err {
        LimboError::LexerError(inner) => match *inner {
            amphora_engine_parser::error::Error::Custom(msg) => {
                assert_eq!(msg, expected_msg, "unexpected parser Custom error message");
            }
            other => {
                panic!("expected parser Error::Custom({expected_msg:?}), got LexerError({other:?})")
            }
        },
        other => {
            panic!("expected LimboError::LexerError(Custom({expected_msg:?})), got {other:?}")
        }
    }
}

/// Do: create PG tables with every signed integer PK spelling (inline and table-level,
/// plain and explicit ASC) in both WAL/pager and versioned storage, then check
/// `sqlite_schema` and `EXPLAIN QUERY PLAN` for point lookup, LIKE+ORDER BY+LIMIT,
/// BETWEEN+ORDER BY, and ORDER BY DESC LIMIT (T-PG.9.3, T-T1.7.1).
/// Expect: zero `sqlite_autoindex`, `SEARCH ... USING INTEGER PRIMARY KEY (rowid=?)`,
/// sequential `SCAN` without temp B-tree sort, and persistence across reopen.
#[test]
fn pg_integer_pk_types_use_rowid_alias_and_zero_autoindex() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("pg_pk_types.db");
    let path_str = path.to_str().unwrap();

    let cases = [
        (
            "t_bigint",
            "id BIGINT PRIMARY KEY, price DOUBLE PRECISION NOT NULL, body TEXT NOT NULL",
        ),
        (
            "t_int8",
            "id INT8 PRIMARY KEY, price DOUBLE PRECISION NOT NULL, body TEXT NOT NULL",
        ),
        (
            "t_int4",
            "id INT4 PRIMARY KEY, price DOUBLE PRECISION NOT NULL, body TEXT NOT NULL",
        ),
        (
            "t_int",
            "id INT PRIMARY KEY, price DOUBLE PRECISION NOT NULL, body TEXT NOT NULL",
        ),
        (
            "t_integer",
            "id INTEGER PRIMARY KEY, price DOUBLE PRECISION NOT NULL, body TEXT NOT NULL",
        ),
        (
            "t_int2",
            "id INT2 PRIMARY KEY, price DOUBLE PRECISION NOT NULL, body TEXT NOT NULL",
        ),
        (
            "t_smallint",
            "id SMALLINT PRIMARY KEY, price DOUBLE PRECISION NOT NULL, body TEXT NOT NULL",
        ),
        (
            "t_tbl_bigint",
            "id BIGINT, price DOUBLE PRECISION NOT NULL, body TEXT NOT NULL, PRIMARY KEY (id)",
        ),
        (
            "t_tbl_asc",
            "id INT4, price DOUBLE PRECISION NOT NULL, body TEXT NOT NULL, PRIMARY KEY (id ASC)",
        ),
        (
            "t_col_asc",
            "id SMALLINT PRIMARY KEY ASC, price DOUBLE PRECISION NOT NULL, body TEXT NOT NULL",
        ),
    ];

    {
        let (_db, conn) = open_pg_file(path_str);
        for (tbl, cols) in &cases {
            conn.execute(format!("CREATE TABLE {tbl} ({cols})"))
                .unwrap();
            assert_eq!(
                table_indexes(&conn, tbl),
                Vec::<String>::new(),
                "{tbl} must not create a redundant sqlite_autoindex"
            );

            for id in 1..=30 {
                conn.execute(format!(
                    "INSERT INTO {tbl} VALUES ({id}, {id}.5, 'row-{id}-alpha')"
                ))
                .unwrap();
            }

            let eq_plan =
                explain_plan_details(&conn, &format!("SELECT id, price FROM {tbl} WHERE id = 15"));
            assert!(
                eq_plan.iter().any(|line| line
                    .contains(&format!("SEARCH {tbl} USING INTEGER PRIMARY KEY (rowid=?)"))),
                "{tbl} point lookup must use INTEGER PRIMARY KEY: {eq_plan:?}"
            );

            let like_order_plan = explain_plan_details(
                &conn,
                &format!("SELECT id FROM {tbl} WHERE body LIKE '%alpha%' ORDER BY id LIMIT 20"),
            );
            assert!(
                like_order_plan
                    .iter()
                    .any(|line| line.contains(&format!("SCAN {tbl}"))),
                "{tbl} LIKE+ORDER BY id LIMIT 20 must scan table directly: {like_order_plan:?}"
            );
            assert!(
                like_order_plan
                    .iter()
                    .all(|line| !line.contains("sqlite_autoindex") && !line.contains("TEMP B-TREE")),
                "{tbl} LIKE+ORDER BY id LIMIT 20 must not use autoindex or temp B-tree: {like_order_plan:?}"
            );

            let between_plan = explain_plan_details(
                &conn,
                &format!("SELECT id, price FROM {tbl} WHERE id BETWEEN 5 AND 10 ORDER BY id"),
            );
            assert!(
                between_plan
                    .iter()
                    .any(|line| line.contains(&format!("SEARCH {tbl} USING INTEGER PRIMARY KEY"))),
                "{tbl} BETWEEN must search INTEGER PRIMARY KEY: {between_plan:?}"
            );
            assert!(
                between_plan
                    .iter()
                    .all(|line| !line.contains("TEMP B-TREE")),
                "{tbl} BETWEEN ORDER BY id must not use temp B-tree: {between_plan:?}"
            );

            let desc_plan = explain_plan_details(
                &conn,
                &format!("SELECT id FROM {tbl} ORDER BY id DESC LIMIT 5"),
            );
            assert!(
                desc_plan
                    .iter()
                    .any(|line| line.contains(&format!("SCAN {tbl}"))),
                "{tbl} ORDER BY id DESC LIMIT 5 must scan table: {desc_plan:?}"
            );
            assert!(
                desc_plan.iter().all(|line| !line.contains("TEMP B-TREE")),
                "{tbl} ORDER BY id DESC LIMIT 5 must not use temp B-tree: {desc_plan:?}"
            );

            let top3: Vec<i64> = query(
                &conn,
                &format!("SELECT id FROM {tbl} WHERE body LIKE '%alpha%' ORDER BY id LIMIT 3"),
            )
            .into_iter()
            .map(|r| int_val(&r[0]))
            .collect();
            assert_eq!(top3, vec![1, 2, 3], "{tbl} rows mismatch");
        }
        conn.close().unwrap();
    }

    // Reopen from disk and verify schema + plans + rows survive reopen identically.
    let (db, conn) = open_pg_file(path_str);
    for (tbl, _) in &cases {
        assert_eq!(
            table_indexes(&conn, tbl),
            Vec::<String>::new(),
            "{tbl} must still have zero autoindexes after reopen"
        );
        let eq_plan =
            explain_plan_details(&conn, &format!("SELECT id, price FROM {tbl} WHERE id = 15"));
        assert!(
            eq_plan
                .iter()
                .any(|line| line
                    .contains(&format!("SEARCH {tbl} USING INTEGER PRIMARY KEY (rowid=?)"))),
            "{tbl} after reopen must use INTEGER PRIMARY KEY: {eq_plan:?}"
        );
        let got = query(&conn, &format!("SELECT id FROM {tbl} WHERE id = 15"));
        assert_eq!(got, vec![vec![Value::from_i64(15)]]);
    }
    conn.close().unwrap();
    drop(db);

    // Also verify on versioned storage.
    let vs_dir = tempfile::TempDir::new().unwrap();
    let vs_path = vs_dir.path().join("pg_pk_vs.db");
    let vs_io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let vs_db = Database::open_file(
        vs_io,
        vs_path.to_str().unwrap(),
        Arc::new(PostgresDialect::new()),
    )
    .unwrap();
    let vs_conn = vs_db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    vs_conn
        .execute("CREATE TABLE items (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    assert_eq!(table_indexes(&vs_conn, "items"), Vec::<String>::new());
    vs_conn
        .execute("INSERT INTO items VALUES (10, 'x'), (20, 'y'), (30, 'z')")
        .unwrap();
    let vs_plan = explain_plan_details(&vs_conn, "SELECT id, body FROM items WHERE id = 20");
    assert!(
        vs_plan
            .iter()
            .any(|l| l.contains("SEARCH items USING INTEGER PRIMARY KEY (rowid=?)")),
        "versioned storage point lookup must use INTEGER PRIMARY KEY: {vs_plan:?}"
    );
    assert_eq!(
        query(&vs_conn, "SELECT id, body FROM items WHERE id = 20"),
        vec![vec![
            Value::from_i64(20),
            Value::build_text("y".to_string())
        ]]
    );
}

/// Do: create PG tables whose primary keys must NOT become rowid aliases (composite,
/// column-level DESC, table-level DESC on BIGINT and INTEGER, TEXT PK, WITHOUT ROWID)
/// plus a table with both integer PK and a separate UNIQUE column (T-PG.9.3, T-T1.7.1).
/// Expect: composite, DESC, and TEXT PKs retain `sqlite_autoindex`; PK + separate UNIQUE
/// creates only the UNIQUE autoindex while keeping PK as rowid alias.
#[test]
fn pg_non_qualifying_pks_keep_autoindex_and_separate_unique_works() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("pg_non_alias.db");
    let path_str = path.to_str().unwrap();

    {
        let (_db, conn) = open_pg_file_with_without_rowid(path_str);
        conn.execute("CREATE TABLE t_comp (a BIGINT, b BIGINT, v TEXT, PRIMARY KEY (a, b))")
            .unwrap();
        conn.execute("CREATE TABLE t_desc_col (id BIGINT PRIMARY KEY DESC, v TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE t_desc_tbl (id BIGINT, v TEXT, PRIMARY KEY (id DESC))")
            .unwrap();
        conn.execute("CREATE TABLE t_int_desc_tbl (id INTEGER, v TEXT, PRIMARY KEY (id DESC))")
            .unwrap();
        conn.execute("CREATE TABLE t_text (id TEXT PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE t_wr (id BIGINT PRIMARY KEY, v TEXT) WITHOUT ROWID")
            .unwrap();
        conn.execute("CREATE TABLE t_pk_uniq (id BIGINT PRIMARY KEY, code TEXT UNIQUE, v TEXT)")
            .unwrap();

        for indexed_tbl in [
            "t_comp",
            "t_desc_col",
            "t_desc_tbl",
            "t_int_desc_tbl",
            "t_text",
        ] {
            assert_eq!(
                table_indexes(&conn, indexed_tbl),
                vec![format!("sqlite_autoindex_{indexed_tbl}_1")],
                "{indexed_tbl} must still have sqlite_autoindex"
            );
        }
        assert_eq!(table_indexes(&conn, "t_wr"), Vec::<String>::new());
        assert_eq!(
            table_indexes(&conn, "t_pk_uniq"),
            vec!["sqlite_autoindex_t_pk_uniq_1".to_string()],
            "t_pk_uniq must have only the UNIQUE autoindex for code"
        );

        conn.execute("INSERT INTO t_pk_uniq VALUES (10, 'c1', 'a'), (20, 'c2', 'b')")
            .unwrap();
        assert_unique_err(
            conn.execute("INSERT INTO t_pk_uniq VALUES (10, 'c3', 'c')")
                .unwrap_err(),
            "t_pk_uniq.id",
        );
        assert_unique_err(
            conn.execute("INSERT INTO t_pk_uniq VALUES (30, 'c1', 'c')")
                .unwrap_err(),
            "t_pk_uniq.code",
        );
        let pk_plan = explain_plan_details(&conn, "SELECT v FROM t_pk_uniq WHERE id = 10");
        assert!(
            pk_plan
                .iter()
                .any(|l| l.contains("SEARCH t_pk_uniq USING INTEGER PRIMARY KEY (rowid=?)")),
            "t_pk_uniq PK lookup must use INTEGER PRIMARY KEY: {pk_plan:?}"
        );
        let uniq_plan = explain_plan_details(&conn, "SELECT v FROM t_pk_uniq WHERE code = 'c1'");
        assert!(
            uniq_plan
                .iter()
                .any(|l| l.contains("sqlite_autoindex_t_pk_uniq_1")),
            "t_pk_uniq UNIQUE lookup must use sqlite_autoindex_t_pk_uniq_1: {uniq_plan:?}"
        );

        // Non-rowid-alias PG PKs must also enforce NOT NULL.
        assert_not_null_err(
            conn.execute("INSERT INTO t_text VALUES (NULL, 'x')")
                .unwrap_err(),
            "t_text.id",
        );
        assert_not_null_err(
            conn.execute("INSERT INTO t_comp VALUES (1, NULL, 'x')")
                .unwrap_err(),
            "t_comp.b",
        );
        assert_not_null_err(
            conn.execute("INSERT INTO t_desc_tbl VALUES (NULL, 'x')")
                .unwrap_err(),
            "t_desc_tbl.id",
        );
        conn.close().unwrap();
    }

    // Reopen from disk and verify t_int_desc_tbl and t_pk_uniq reload cleanly with identical plans.
    let (_db, conn) = open_pg_file_with_without_rowid(path_str);
    assert_eq!(
        table_indexes(&conn, "t_int_desc_tbl"),
        vec!["sqlite_autoindex_t_int_desc_tbl_1".to_string()]
    );
    assert_eq!(
        table_indexes(&conn, "t_pk_uniq"),
        vec!["sqlite_autoindex_t_pk_uniq_1".to_string()]
    );
    assert_eq!(
        query(&conn, "SELECT id, code, v FROM t_pk_uniq ORDER BY id"),
        vec![
            vec![
                Value::from_i64(10),
                Value::build_text("c1".to_string()),
                Value::build_text("a".to_string()),
            ],
            vec![
                Value::from_i64(20),
                Value::build_text("c2".to_string()),
                Value::build_text("b".to_string()),
            ],
        ]
    );
}

/// Do: attempt NULL inserts, omitted-PK inserts, DEFAULT VALUES, INSERT...SELECT with NULL,
/// multi-row INSERT with NULL, UPSERT DO NOTHING/DO UPDATE with NULL, and UPDATE SET id = NULL
/// across PG integer PK types (with and without triggers and DEFAULTs) (T-PG.9.3, T-T1.7.1).
/// Expect: every NULL PK write fails with `NOT NULL constraint failed: <table>.<col>`
/// (never auto-assigning a rowid and never raising `datatype mismatch`), multi-row aborts
/// roll back earlier rows atomically, DEFAULT on omitted PK works, and tables without a PK
/// still auto-assign internal rowids.
#[test]
fn pg_rowid_pk_enforces_not_null_on_insert_upsert_and_update() {
    let (_db, conn) = open_pg_mem();

    for ty in [
        "BIGINT", "INT8", "INTEGER", "INT", "INT4", "SMALLINT", "INT2",
    ] {
        let tbl = format!("nn_{}", ty.to_ascii_lowercase());
        conn.execute(format!(
            "CREATE TABLE {tbl} (id {ty} PRIMARY KEY, name TEXT)"
        ))
        .unwrap();

        // Explicit NULL in single-row VALUES.
        assert_not_null_err(
            conn.execute(format!("INSERT INTO {tbl} VALUES (NULL, 'a')"))
                .unwrap_err(),
            &format!("{tbl}.id"),
        );
        assert_not_null_err(
            conn.execute(format!("INSERT INTO {tbl} (id, name) VALUES (NULL, 'a')"))
                .unwrap_err(),
            &format!("{tbl}.id"),
        );

        // Omitted PK column without DEFAULT.
        assert_not_null_err(
            conn.execute(format!("INSERT INTO {tbl} (name) VALUES ('a')"))
                .unwrap_err(),
            &format!("{tbl}.id"),
        );

        // DEFAULT VALUES without DEFAULT.
        assert_not_null_err(
            conn.execute(format!("INSERT INTO {tbl} DEFAULT VALUES"))
                .unwrap_err(),
            &format!("{tbl}.id"),
        );

        // NULL with ON CONFLICT DO NOTHING must still fail with NOT NULL.
        assert_not_null_err(
            conn.execute(format!(
                "INSERT INTO {tbl} VALUES (NULL, 'a') ON CONFLICT (id) DO NOTHING"
            ))
            .unwrap_err(),
            &format!("{tbl}.id"),
        );

        // Multi-row VALUES with NULL on second row must fail AND roll back row 1.
        assert_not_null_err(
            conn.execute(format!("INSERT INTO {tbl} VALUES (1, 'ok'), (NULL, 'bad')"))
                .unwrap_err(),
            &format!("{tbl}.id"),
        );
        assert_eq!(
            query(&conn, &format!("SELECT COUNT(*) FROM {tbl}")),
            vec![vec![Value::from_i64(0)]],
            "{tbl} multi-row NOT NULL failure must roll back earlier rows"
        );

        // INSERT ... SELECT with NULL in a later row must fail AND roll back earlier rows.
        assert_not_null_err(
            conn.execute(format!(
                "INSERT INTO {tbl} (id, name) SELECT 1, 'ok' UNION ALL SELECT NULL, 'bad'"
            ))
            .unwrap_err(),
            &format!("{tbl}.id"),
        );
        assert_eq!(
            query(&conn, &format!("SELECT COUNT(*) FROM {tbl}")),
            vec![vec![Value::from_i64(0)]],
            "{tbl} INSERT...SELECT NOT NULL failure must roll back earlier rows"
        );

        // Insert a valid row, then test UPDATE SET id = NULL and UPSERT DO UPDATE SET id = NULL.
        conn.execute(format!("INSERT INTO {tbl} VALUES (1, 'orig')"))
            .unwrap();
        assert_not_null_err(
            conn.execute(format!("UPDATE {tbl} SET id = NULL WHERE id = 1"))
                .unwrap_err(),
            &format!("{tbl}.id"),
        );
        assert_not_null_err(
            conn.execute(format!(
                "INSERT INTO {tbl} VALUES (1, 'new') ON CONFLICT (id) DO UPDATE SET id = NULL"
            ))
            .unwrap_err(),
            &format!("{tbl}.id"),
        );
        assert_eq!(
            query(&conn, &format!("SELECT id, name FROM {tbl}")),
            vec![vec![
                Value::from_i64(1),
                Value::build_text("orig".to_string())
            ]]
        );
    }

    // PK with DEFAULT: omitted PK evaluates DEFAULT; explicit NULL still fails NOT NULL;
    // colliding DEFAULT fails UNIQUE.
    conn.execute("CREATE TABLE t_def (id BIGINT PRIMARY KEY DEFAULT 42, name TEXT)")
        .unwrap();
    conn.execute("INSERT INTO t_def (name) VALUES ('first')")
        .unwrap();
    assert_eq!(
        query(&conn, "SELECT id, name FROM t_def"),
        vec![vec![
            Value::from_i64(42),
            Value::build_text("first".to_string())
        ]]
    );
    assert_unique_err(
        conn.execute("INSERT INTO t_def (name) VALUES ('second')")
            .unwrap_err(),
        "t_def.id",
    );
    assert_not_null_err(
        conn.execute("INSERT INTO t_def (id, name) VALUES (NULL, 'third')")
            .unwrap_err(),
        "t_def.id",
    );

    // PK with DEFAULT NULL: omitted PK and DEFAULT VALUES both fail NOT NULL.
    conn.execute("CREATE TABLE t_def_null (id BIGINT PRIMARY KEY DEFAULT NULL, name TEXT)")
        .unwrap();
    assert_not_null_err(
        conn.execute("INSERT INTO t_def_null (name) VALUES ('x')")
            .unwrap_err(),
        "t_def_null.id",
    );
    assert_not_null_err(
        conn.execute("INSERT INTO t_def_null DEFAULT VALUES")
            .unwrap_err(),
        "t_def_null.id",
    );

    // BEFORE UPDATE trigger on a PG rowid-alias PK table: valid PK update succeeds,
    // NULL PK update still fails with NOT NULL (not datatype mismatch).
    conn.execute("CREATE TABLE t_trig_log (msg TEXT)").unwrap();
    conn.execute("CREATE TABLE t_trig (id BIGINT PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_bu BEFORE UPDATE ON t_trig BEGIN \
         INSERT INTO t_trig_log VALUES ('bu'); END",
    )
    .unwrap();
    conn.execute("INSERT INTO t_trig VALUES (1, 'a')").unwrap();
    conn.execute("UPDATE t_trig SET id = 99 WHERE id = 1")
        .unwrap();
    assert_eq!(
        query(&conn, "SELECT id, name FROM t_trig"),
        vec![vec![
            Value::from_i64(99),
            Value::build_text("a".to_string())
        ]]
    );
    assert_not_null_err(
        conn.execute("UPDATE t_trig SET id = NULL WHERE id = 99")
            .unwrap_err(),
        "t_trig.id",
    );

    // Table without a PK still auto-generates internal rowids.
    conn.execute("CREATE TABLE no_pk (x BIGINT)").unwrap();
    conn.execute("INSERT INTO no_pk VALUES (10), (20)").unwrap();
    assert_eq!(
        query(&conn, "SELECT x FROM no_pk ORDER BY x"),
        vec![vec![Value::from_i64(10)], vec![Value::from_i64(20)]]
    );

    // Explicit `rowid` alias writes, CHECK constraints, BEFORE INSERT triggers, and non-integer errors.
    conn.execute("CREATE TABLE t_chk (id BIGINT PRIMARY KEY CHECK (id > 0), name TEXT)")
        .unwrap();
    assert_not_null_err(
        conn.execute("INSERT INTO t_chk (rowid, name) VALUES (NULL, 'a')")
            .unwrap_err(),
        "t_chk.id",
    );
    assert_check_err(
        conn.execute("INSERT INTO t_chk VALUES (0, 'zero')")
            .unwrap_err(),
        "id > 0",
    );
    assert_datatype_mismatch_err(
        conn.execute("INSERT INTO t_chk VALUES ('not-int', 'bad')")
            .unwrap_err(),
    );
    conn.execute("INSERT INTO t_chk VALUES (1, 'a'), (2, 'b')")
        .unwrap();
    assert_not_null_err(
        conn.execute("UPDATE t_chk SET rowid = NULL WHERE id = 1")
            .unwrap_err(),
        "t_chk.id",
    );
    assert_check_err(
        conn.execute("UPDATE t_chk SET id = -5 WHERE id = 1")
            .unwrap_err(),
        "id > 0",
    );
    assert_datatype_mismatch_err(
        conn.execute("UPDATE t_chk SET id = 'not-int' WHERE id = 1")
            .unwrap_err(),
    );
    assert_check_err(
        conn.execute("INSERT INTO t_chk VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET id = -5")
            .unwrap_err(),
        "id > 0",
    );
    assert_datatype_mismatch_err(
        conn.execute(
            "INSERT INTO t_chk VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET id = 'not-int'",
        )
        .unwrap_err(),
    );

    // Multi-row PK shift preserves all rows cleanly.
    conn.execute("UPDATE t_chk SET id = id + 10").unwrap();
    assert_eq!(
        query(&conn, "SELECT id, name FROM t_chk ORDER BY id"),
        vec![
            vec![Value::from_i64(11), Value::build_text("a".to_string())],
            vec![Value::from_i64(12), Value::build_text("b".to_string())],
        ]
    );

    // BEFORE INSERT trigger: NULL PK still fails NOT NULL and rolls back trigger side effects.
    conn.execute("CREATE TABLE t_bi_log (seen BIGINT)").unwrap();
    conn.execute("CREATE TABLE t_bi (id BIGINT PRIMARY KEY, name TEXT)")
        .unwrap();
    conn.execute(
        "CREATE TRIGGER tr_bi BEFORE INSERT ON t_bi BEGIN \
         INSERT INTO t_bi_log VALUES (NEW.id); END",
    )
    .unwrap();
    assert_not_null_err(
        conn.execute("INSERT INTO t_bi VALUES (NULL, 'bad')")
            .unwrap_err(),
        "t_bi.id",
    );
    assert_eq!(
        query(&conn, "SELECT COUNT(*) FROM t_bi_log"),
        vec![vec![Value::from_i64(0)]],
        "aborted BEFORE INSERT must roll back trigger write"
    );
    conn.execute("INSERT INTO t_bi VALUES (7, 'good')").unwrap();
    assert_eq!(
        query(&conn, "SELECT seen FROM t_bi_log"),
        vec![vec![Value::from_i64(7)]]
    );

    // Mixed-case / quoted PG integer spellings alias rowid; OID PK stays autoindexed.
    conn.execute("CREATE TABLE t_quoted (id \"int8\" PRIMARY KEY, v TEXT)")
        .unwrap();
    assert_eq!(table_indexes(&conn, "t_quoted"), Vec::<String>::new());
    conn.execute("CREATE TABLE t_oid (id OID PRIMARY KEY, v TEXT)")
        .unwrap();
    assert_eq!(
        table_indexes(&conn, "t_oid"),
        vec!["sqlite_autoindex_t_oid_1".to_string()]
    );
}

/// Do: exercise full DML, integer boundaries (i16/i32/i64 extremes), duplicate PK errors,
/// PK UPDATE (with secondary indexes, RETURNING, ON CONFLICT, and foreign keys), DELETE,
/// CREATE INDEX + ANALYZE, ALTER TABLE RENAME/RENAME COLUMN + reopen, and pg_class/pg_attribute
/// (T-PG.9.3, T-PG.12.1, T-T1.7.1).
/// Expect: exact PostgreSQL-compatible behavior across all operations.
#[test]
fn pg_rowid_pk_dml_boundaries_fk_rename_and_catalog_parity() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("pg_dml.db");
    let path_str = path.to_str().unwrap();

    let orig_oid = {
        let (_db, conn) = open_pg_file(path_str);
        conn.execute("PRAGMA foreign_keys = ON").unwrap();

        // Integer boundaries: i16, i32, i64 extremes.
        conn.execute("CREATE TABLE t2 (id SMALLINT PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE t4 (id INT4 PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE t8 (id BIGINT PRIMARY KEY, v TEXT)")
            .unwrap();

        conn.execute(format!(
            "INSERT INTO t2 VALUES ({}, 'min'), (0, 'zero'), ({}, 'max')",
            i16::MIN,
            i16::MAX
        ))
        .unwrap();
        conn.execute(format!(
            "INSERT INTO t4 VALUES ({}, 'min'), (0, 'zero'), ({}, 'max')",
            i32::MIN,
            i32::MAX
        ))
        .unwrap();
        conn.execute(format!(
            "INSERT INTO t8 VALUES ({}, 'min'), (0, 'zero'), ({}, 'max')",
            i64::MIN,
            i64::MAX
        ))
        .unwrap();

        assert_eq!(
            query(&conn, "SELECT id FROM t2 ORDER BY id"),
            vec![
                vec![Value::from_i64(i64::from(i16::MIN))],
                vec![Value::from_i64(0)],
                vec![Value::from_i64(i64::from(i16::MAX))],
            ]
        );
        assert_eq!(
            query(&conn, "SELECT id FROM t4 ORDER BY id"),
            vec![
                vec![Value::from_i64(i64::from(i32::MIN))],
                vec![Value::from_i64(0)],
                vec![Value::from_i64(i64::from(i32::MAX))],
            ]
        );
        assert_eq!(
            query(&conn, "SELECT id FROM t8 ORDER BY id"),
            vec![
                vec![Value::from_i64(i64::MIN)],
                vec![Value::from_i64(0)],
                vec![Value::from_i64(i64::MAX)],
            ]
        );

        // Parent/child FK, secondary index, ANALYZE, UPDATE PK, RETURNING, ON CONFLICT, DELETE.
        conn.execute("CREATE TABLE parents (id BIGINT PRIMARY KEY, name TEXT NOT NULL)")
            .unwrap();
        conn.execute("CREATE INDEX parents_name ON parents (name)")
            .unwrap();
        conn.execute(
            "CREATE TABLE children (cid INT4 PRIMARY KEY, pid BIGINT NOT NULL REFERENCES parents(id))",
        )
        .unwrap();

        conn.execute("INSERT INTO parents VALUES (10, 'alice'), (20, 'bob')")
            .unwrap();
        conn.execute("ANALYZE").unwrap();

        // Duplicate PK on INSERT.
        assert_unique_err(
            conn.execute("INSERT INTO parents VALUES (10, 'dup')")
                .unwrap_err(),
            "parents.id",
        );

        // FK check on child INSERT.
        assert!(
            conn.execute("INSERT INTO children VALUES (1, 999)")
                .is_err(),
            "FK must reject missing parent id"
        );
        conn.execute("INSERT INTO children VALUES (1, 10)").unwrap();

        // FK check blocks deleting or moving referenced parent PK.
        assert!(
            conn.execute("DELETE FROM parents WHERE id = 10").is_err(),
            "FK must block deleting referenced parent"
        );
        assert!(
            conn.execute("UPDATE parents SET id = 11 WHERE id = 10")
                .is_err(),
            "FK must block moving referenced parent PK"
        );

        // UPDATE unreferenced parent PK with RETURNING + secondary index consistency.
        let ret = query(
            &conn,
            "UPDATE parents SET id = 25, name = 'bobby' WHERE id = 20 RETURNING id, name",
        );
        assert_eq!(
            ret,
            vec![vec![
                Value::from_i64(25),
                Value::build_text("bobby".to_string())
            ]]
        );
        assert_eq!(
            query(&conn, "SELECT id FROM parents WHERE name = 'bobby'"),
            vec![vec![Value::from_i64(25)]]
        );
        assert_eq!(
            query(&conn, "SELECT id FROM parents WHERE name = 'bob'"),
            Vec::<Vec<Value>>::new()
        );

        // UPDATE colliding with another PK fails UNIQUE.
        assert_unique_err(
            conn.execute("UPDATE parents SET id = 10 WHERE id = 25")
                .unwrap_err(),
            "parents.id",
        );

        // ON CONFLICT (id) DO UPDATE updating value and moving PK.
        conn.execute(
            "INSERT INTO parents VALUES (25, 'robert') ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name",
        )
        .unwrap();
        assert_eq!(
            query(&conn, "SELECT id, name FROM parents WHERE id = 25"),
            vec![vec![
                Value::from_i64(25),
                Value::build_text("robert".to_string())
            ]]
        );
        conn.execute(
            "INSERT INTO parents VALUES (25, 'ignored') ON CONFLICT (id) DO UPDATE SET id = 30",
        )
        .unwrap();
        assert_eq!(
            query(&conn, "SELECT id, name FROM parents WHERE id = 30"),
            vec![vec![
                Value::from_i64(30),
                Value::build_text("robert".to_string())
            ]]
        );

        // DELETE child then parent succeeds.
        conn.execute("DELETE FROM children WHERE cid = 1").unwrap();
        conn.execute("DELETE FROM parents WHERE id = 10").unwrap();
        assert_eq!(
            query(&conn, "SELECT id, name FROM parents ORDER BY id"),
            vec![vec![
                Value::from_i64(30),
                Value::build_text("robert".to_string())
            ]]
        );

        // pg_class & pg_attribute catalog parity for BIGINT / INT4 / SMALLINT PKs.
        let pg_class_row = query(
            &conn,
            "SELECT oid, relhasindex, relnatts FROM pg_class WHERE relname = 'parents'",
        );
        assert_eq!(pg_class_row.len(), 1);
        let parents_oid = int_val(&pg_class_row[0][0]);
        assert_eq!(
            int_val(&pg_class_row[0][1]),
            1,
            "relhasindex must be 1 for PK table"
        );
        assert_eq!(int_val(&pg_class_row[0][2]), 2, "relnatts must be 2");

        // Also check a PK table with ZERO secondary indexes still reports relhasindex = 1.
        let t8_class = query(
            &conn,
            "SELECT oid, relhasindex FROM pg_class WHERE relname = 't8'",
        );
        assert_eq!(int_val(&t8_class[0][1]), 1, "t8 relhasindex must be 1");
        let t8_oid = int_val(&t8_class[0][0]);
        let t8_att = query(
            &conn,
            &format!(
                "SELECT attname, atttypid, attnotnull, attlen FROM pg_attribute \
                 WHERE attrelid = {t8_oid} AND attnum = 1"
            ),
        );
        assert_eq!(
            t8_att,
            vec![vec![
                Value::build_text("id".to_string()),
                Value::from_i64(20),
                Value::from_i64(1),
                Value::from_i64(8),
            ]]
        );

        // ALTER TABLE RENAME TABLE + RENAME COLUMN preserves rowid-alias layout and OID.
        conn.execute("ALTER TABLE t8 RENAME TO t8_renamed").unwrap();
        conn.execute("ALTER TABLE t8_renamed RENAME COLUMN id TO item_id")
            .unwrap();
        let renamed_oid = int_val(
            &query(
                &conn,
                "SELECT oid FROM pg_class WHERE relname = 't8_renamed'",
            )[0][0],
        );
        assert_eq!(renamed_oid, t8_oid);
        conn.close().unwrap();
        let _ = parents_oid;
        t8_oid
    };

    // Reopen from disk after rename and verify layout, OID, and data.
    let (_db, conn) = open_pg_file(path_str);
    assert_eq!(table_indexes(&conn, "t8_renamed"), Vec::<String>::new());
    let plan = explain_plan_details(&conn, "SELECT item_id, v FROM t8_renamed WHERE item_id = 0");
    assert!(
        plan.iter()
            .any(|l| l.contains("SEARCH t8_renamed USING INTEGER PRIMARY KEY (rowid=?)")),
        "renamed table after reopen must still use INTEGER PRIMARY KEY: {plan:?}"
    );
    assert_eq!(
        query(&conn, "SELECT item_id, v FROM t8_renamed ORDER BY item_id"),
        vec![
            vec![
                Value::from_i64(i64::MIN),
                Value::build_text("min".to_string())
            ],
            vec![Value::from_i64(0), Value::build_text("zero".to_string())],
            vec![
                Value::from_i64(i64::MAX),
                Value::build_text("max".to_string())
            ],
        ]
    );
    assert_eq!(
        int_val(
            &query(
                &conn,
                "SELECT oid FROM pg_class WHERE relname = 't8_renamed'",
            )[0][0]
        ),
        orig_oid
    );
}

/// Do: create `BIGINT PRIMARY KEY` and `INTEGER PRIMARY KEY` tables under `SqliteDialect`,
/// and attempt to open a newly created PostgreSQL `BIGINT PRIMARY KEY` file under `SqliteDialect`
/// (AC-T1.8.6, T-T1.7.1).
/// Expect: SQLite `BIGINT PRIMARY KEY` keeps `sqlite_autoindex` and accepts text/real/NULL;
/// SQLite `INTEGER PRIMARY KEY` keeps NULL auto-rowid and `datatype mismatch` on UPDATE NULL;
/// opening a PG DB under `SqliteDialect` fails closed.
#[test]
fn sqlite_dialect_semantics_stay_unchanged() {
    let (_db, conn) = open_sqlite_mem();

    conn.execute("CREATE TABLE s_big (id BIGINT PRIMARY KEY, v TEXT)")
        .unwrap();
    assert_eq!(
        table_indexes(&conn, "s_big"),
        vec!["sqlite_autoindex_s_big_1".to_string()],
        "SQLite BIGINT PRIMARY KEY must keep sqlite_autoindex"
    );
    conn.execute("INSERT INTO s_big VALUES ('text-pk', 'a'), (1.5, 'b'), (NULL, 'c')")
        .unwrap();
    assert_eq!(
        query(&conn, "SELECT COUNT(*) FROM s_big"),
        vec![vec![Value::from_i64(3)]]
    );

    conn.execute("CREATE TABLE s_int (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    conn.execute("INSERT INTO s_int VALUES (NULL, 'a')")
        .unwrap();
    conn.execute("INSERT INTO s_int (v) VALUES ('b')").unwrap();
    assert_eq!(
        query(&conn, "SELECT id, v FROM s_int ORDER BY id"),
        vec![
            vec![Value::from_i64(1), Value::build_text("a".to_string())],
            vec![Value::from_i64(2), Value::build_text("b".to_string())],
        ]
    );
    let upd_err = conn
        .execute("UPDATE s_int SET id = NULL WHERE id = 1")
        .unwrap_err();
    assert_datatype_mismatch_err(upd_err);

    // Opening a new PG DB file under SqliteDialect must still fail closed.
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("pg_rejected_by_sqlite.db");
    let path_str = path.to_str().unwrap();
    {
        let (_pg_db, pg_conn) = open_pg_file(path_str);
        pg_conn
            .execute("CREATE TABLE items (id BIGINT PRIMARY KEY, v TEXT)")
            .unwrap();
        pg_conn.close().unwrap();
    }
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let err = match Database::open_file(io, path_str, Arc::new(SqliteDialect)) {
        Ok(_) => panic!("SqliteDialect must refuse a PostgresDialect database"),
        Err(err) => err,
    };
    assert!(
        matches!(err, LimboError::Corrupt(_)),
        "expected Corrupt when opening PG DB with SqliteDialect, got: {err:?}"
    );
}

/// A dialect that reproduces pre-commit `origin/main` (`4626d053e`) PostgreSQL table
/// storage: `/* turso_frontend:postgres */ /* pg_class.oid <oid> */ CREATE TABLE ...`
/// with SQLite-style `sqlite_autoindex_<table>_1` for `BIGINT PRIMARY KEY`.
struct LegacyPostgresDialect {
    inner: PostgresDialect,
    next_oid: std::sync::atomic::AtomicU32,
}

impl LegacyPostgresDialect {
    fn new() -> Self {
        Self {
            inner: PostgresDialect::new(),
            next_oid: std::sync::atomic::AtomicU32::new(16384),
        }
    }
}

impl Dialect for LegacyPostgresDialect {
    fn name(&self) -> &'static str {
        "postgres"
    }

    fn parse(
        &self,
        sql: &str,
    ) -> amphora_engine::Result<(Option<amphora_engine_parser::ast::Cmd>, usize)> {
        self.inner.parse(sql)
    }

    fn parse_table_sql(&self, sql: &str, root_page: i64) -> amphora_engine::Result<BTreeTable> {
        let def = sql
            .strip_prefix(POSTGRES_TABLE_SQL_PREFIX)
            .and_then(|rest| rest.split_once(" */ ").map(|(_, def)| def))
            .unwrap_or(sql);
        BTreeTable::from_sql(def, root_page)
    }

    fn parse_table_sql_ast(
        &self,
        sql: &str,
    ) -> amphora_engine::Result<amphora_engine_parser::ast::Stmt> {
        self.inner.parse_table_sql_ast(sql)
    }

    fn table_sql_for_replay(&self, sql: &str) -> amphora_engine::Result<String> {
        self.inner.table_sql_for_replay(sql)
    }

    fn format_table_sql(
        &self,
        input: &str,
        tbl_name: &amphora_engine_parser::ast::QualifiedName,
        body: &amphora_engine_parser::ast::CreateTableBody,
    ) -> amphora_engine::Result<String> {
        self.inner.format_table_sql(input, tbl_name, body)
    }

    fn format_created_table_sql(
        &self,
        _conn: &Arc<Connection>,
        _input: &str,
        tbl_name: &amphora_engine_parser::ast::QualifiedName,
        body: &amphora_engine_parser::ast::CreateTableBody,
    ) -> amphora_engine::Result<String> {
        let oid = self
            .next_oid
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(format!(
            "{POSTGRES_TABLE_SQL_PREFIX}/* pg_class.oid {oid} */ CREATE TABLE {} {body}",
            tbl_name.name.as_ident()
        ))
    }

    fn register_catalog(
        &self,
        schema: &mut amphora_engine::schema::Schema,
        enable_custom_types: bool,
    ) -> amphora_engine::Result<()> {
        self.inner.register_catalog(schema, enable_custom_types)
    }

    fn resolve_function(
        &self,
        name: &str,
        arg_count: usize,
    ) -> amphora_engine::Result<Option<amphora_engine::Func>> {
        self.inner.resolve_function(name, arg_count)
    }
}

/// Do: create an on-disk PostgreSQL database using the legacy pre-commit layout
/// (`CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)` + `sqlite_autoindex_t_1`
/// holding a pre-existing NULL PK row, `CREATE TABLE li (id INTEGER PRIMARY KEY, name TEXT)`,
/// plus a table with both legacy PK and UNIQUE autoindexes) with rows where `id != rowid`
/// (`id = 1000, 5000`), then reopen with current `PostgresDialect`
/// (AC-T1.12.1, T-PG.9.3, T-T1.7.1).
/// Expect: `PRAGMA integrity_check` passes (`ok`) on the reopened DB (restored-backup contract);
/// legacy untagged `li` preserves omitted-PK and NULL-PK auto-rowid; legacy untagged `t` reads
/// exact stored PK values (`NULL, 1000, 5000`, not rowids), enforces duplicate PK checks, and
/// survives `ALTER TABLE RENAME` + reopen without gaining `; pk=pg`; newly created tables in
/// the same DB (`t_new`, `t_new_int`) get `; pk=pg`, use `RowIdAlias`, and enforce `NOT NULL`
/// (`23502`) both in-session and after reopen.
#[test]
fn pg_legacy_on_disk_bigint_pk_stays_backward_compatible() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("legacy_pg.db");
    let path_str = path.to_str().unwrap();

    {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open_file(io, path_str, Arc::new(LegacyPostgresDialect::new())).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE li (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE t_uniq (id BIGINT PRIMARY KEY, code TEXT UNIQUE, name TEXT)")
            .unwrap();
        assert_eq!(
            table_indexes(&conn, "t"),
            vec!["sqlite_autoindex_t_1".to_string()]
        );
        assert_eq!(table_indexes(&conn, "li"), Vec::<String>::new());
        assert_eq!(
            table_indexes(&conn, "t_uniq"),
            vec![
                "sqlite_autoindex_t_uniq_1".to_string(),
                "sqlite_autoindex_t_uniq_2".to_string(),
            ]
        );
        conn.execute("INSERT INTO t VALUES (1000, 'alice'), (5000, 'bob'), (NULL, 'legacy-null')")
            .unwrap();
        conn.execute("INSERT INTO li VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        conn.execute("INSERT INTO t_uniq VALUES (1000, 'k1', 'alice'), (5000, 'k2', 'bob')")
            .unwrap();
        conn.close().unwrap();
    }

    // Reopen with current PostgresDialect.
    {
        let (_db, conn) = open_pg_file(path_str);

        // Restored backups (crates/amphora/src/backup/check.rs) run PRAGMA integrity_check;
        // legacy untagged tables with pre-existing NULL PK rows must pass cleanly.
        assert_eq!(
            query(&conn, "PRAGMA integrity_check"),
            vec![vec![Value::build_text("ok".to_string())]],
            "PRAGMA integrity_check must pass on legacy untagged PG tables"
        );

        assert_eq!(
            table_indexes(&conn, "t"),
            vec!["sqlite_autoindex_t_1".to_string()]
        );
        assert_eq!(
            query(&conn, "SELECT id, name FROM t ORDER BY id"),
            vec![
                vec![Value::Null, Value::build_text("legacy-null".to_string())],
                vec![
                    Value::from_i64(1000),
                    Value::build_text("alice".to_string())
                ],
                vec![Value::from_i64(5000), Value::build_text("bob".to_string())],
            ]
        );
        assert_eq!(
            query(&conn, "SELECT id, name FROM t WHERE id = 5000"),
            vec![vec![
                Value::from_i64(5000),
                Value::build_text("bob".to_string())
            ]]
        );
        assert_eq!(
            query(&conn, "SELECT id, code, name FROM t_uniq ORDER BY id"),
            vec![
                vec![
                    Value::from_i64(1000),
                    Value::build_text("k1".to_string()),
                    Value::build_text("alice".to_string()),
                ],
                vec![
                    Value::from_i64(5000),
                    Value::build_text("k2".to_string()),
                    Value::build_text("bob".to_string()),
                ],
            ]
        );

        // Legacy untagged INTEGER PRIMARY KEY preserves omitted-PK and NULL-PK auto-rowid.
        conn.execute("INSERT INTO li (name) VALUES ('auto3')")
            .unwrap();
        conn.execute("INSERT INTO li VALUES (NULL, 'auto4')")
            .unwrap();
        assert_eq!(
            query(&conn, "SELECT id, name FROM li ORDER BY id"),
            vec![
                vec![Value::from_i64(1), Value::build_text("one".to_string())],
                vec![Value::from_i64(2), Value::build_text("two".to_string())],
                vec![Value::from_i64(3), Value::build_text("auto3".to_string())],
                vec![Value::from_i64(4), Value::build_text("auto4".to_string())],
            ]
        );

        // Mutations on legacy BIGINT PK table: insert, duplicate, update, delete.
        conn.execute("INSERT INTO t VALUES (3000, 'carol')")
            .unwrap();
        assert_unique_err(
            conn.execute("INSERT INTO t VALUES (1000, 'dup')")
                .unwrap_err(),
            "t.id",
        );
        conn.execute("UPDATE t SET name = 'robert' WHERE id = 5000")
            .unwrap();
        conn.execute("UPDATE t SET id = 6000 WHERE id = 5000")
            .unwrap();
        conn.execute("DELETE FROM t WHERE id = 1000").unwrap();
        assert_eq!(
            query(&conn, "SELECT id, name FROM t ORDER BY id"),
            vec![
                vec![Value::Null, Value::build_text("legacy-null".to_string())],
                vec![
                    Value::from_i64(3000),
                    Value::build_text("carol".to_string())
                ],
                vec![
                    Value::from_i64(6000),
                    Value::build_text("robert".to_string())
                ],
            ]
        );

        // Legacy untagged INTEGER PRIMARY KEY: ALTER COLUMN changing away from exact INTEGER
        // must be refused (PostgresLegacy would lose RowIdAlias on reopen), while keeping exact
        // INTEGER preserves rowid values and legacy layout.
        assert_parse_err(
            conn.execute("ALTER TABLE li ALTER COLUMN id TO id int4 NOT NULL")
                .unwrap_err(),
            "cannot alter type of PRIMARY KEY column \"id\"",
        );
        conn.execute("ALTER TABLE li ALTER COLUMN id TO id INTEGER CHECK (id > 0)")
            .unwrap();
        assert_eq!(
            query(&conn, "SELECT id FROM li ORDER BY id"),
            vec![
                vec![Value::from_i64(1)],
                vec![Value::from_i64(2)],
                vec![Value::from_i64(3)],
                vec![Value::from_i64(4)],
            ]
        );
        // Legacy untagged BIGINT PK refuses type change to INTEGER (would flip RowIdAlias on reopen).
        assert_parse_err(
            conn.execute("ALTER TABLE t ALTER COLUMN id TO id INTEGER")
                .unwrap_err(),
            "cannot alter type of PRIMARY KEY column \"id\"",
        );

        // Renaming a legacy table must preserve legacy layout across reopen.
        conn.execute("ALTER TABLE t RENAME TO t_legacy").unwrap();

        // Newly created tables in the same DB use PrimaryKeyLayout::Postgres (`; pk=pg`),
        // alias rowid with zero autoindex, and enforce NOT NULL (`23502`).
        conn.execute("CREATE TABLE t_new (id BIGINT PRIMARY KEY, name TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE t_new_int (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        assert_eq!(table_indexes(&conn, "t_new"), Vec::<String>::new());
        assert_eq!(table_indexes(&conn, "t_new_int"), Vec::<String>::new());
        conn.execute("INSERT INTO t_new VALUES (9000, 'new-row')")
            .unwrap();
        assert_not_null_err(
            conn.execute("INSERT INTO t_new VALUES (NULL, 'bad')")
                .unwrap_err(),
            "t_new.id",
        );
        assert_not_null_err(
            conn.execute("INSERT INTO t_new_int (name) VALUES ('bad')")
                .unwrap_err(),
            "t_new_int.id",
        );
        let new_plan = explain_plan_details(&conn, "SELECT id, name FROM t_new WHERE id = 9000");
        assert!(
            new_plan
                .iter()
                .any(|l| l.contains("SEARCH t_new USING INTEGER PRIMARY KEY (rowid=?)")),
            "new table in reopened DB must use INTEGER PRIMARY KEY: {new_plan:?}"
        );
        conn.close().unwrap();
    }

    // Reopen again after renaming legacy table + creating new tables.
    let (_db, conn) = open_pg_file(path_str);
    assert_eq!(
        query(&conn, "PRAGMA integrity_check"),
        vec![vec![Value::build_text("ok".to_string())]]
    );
    assert_eq!(
        query(&conn, "SELECT id, name FROM t_legacy ORDER BY id"),
        vec![
            vec![Value::Null, Value::build_text("legacy-null".to_string())],
            vec![
                Value::from_i64(3000),
                Value::build_text("carol".to_string())
            ],
            vec![
                Value::from_i64(6000),
                Value::build_text("robert".to_string())
            ],
        ]
    );
    assert_eq!(table_indexes(&conn, "t_new"), Vec::<String>::new());
    assert_eq!(
        query(&conn, "SELECT id, name FROM t_new WHERE id = 9000"),
        vec![vec![
            Value::from_i64(9000),
            Value::build_text("new-row".to_string())
        ]]
    );
    // New INTEGER PRIMARY KEY table still enforces NOT NULL after reopen.
    assert_not_null_err(
        conn.execute("INSERT INTO t_new_int (name) VALUES ('still-bad')")
            .unwrap_err(),
        "t_new_int.id",
    );
    // Legacy INTEGER PRIMARY KEY table still auto-generates rowids after reopen.
    conn.execute("INSERT INTO li (name) VALUES ('auto5')")
        .unwrap();
    assert_eq!(
        query(&conn, "SELECT id FROM li WHERE name = 'auto5'"),
        vec![vec![Value::from_i64(5)]]
    );
    let legacy_sql = text_val(
        &query(
            &conn,
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 't_legacy'",
        )[0][0],
    );
    assert!(
        !legacy_sql.contains("pk=pg"),
        "renamed legacy table must not gain pk=pg tag: {legacy_sql}"
    );
    let new_int_sql = text_val(
        &query(
            &conn,
            "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 't_new_int'",
        )[0][0],
    );
    assert!(
        new_int_sql.contains("pk=pg"),
        "new INTEGER PRIMARY KEY table must carry pk=pg tag so reopen keeps NOT NULL: {new_int_sql}"
    );
}

/// Do: run `ALTER TABLE ... ALTER COLUMN` on PostgreSQL signed-integer PK tables
/// (repro shapes `g8 bigint CHECK (id > 0)`, `g4 int4 CHECK (id > 0)`, `g2 smallint CHECK (id > 0)`,
/// `n4 int4 NOT NULL`, online-schema-change inline `PRIMARY KEY` + rollback, table-level
/// `PRIMARY KEY (id)`, `DEFAULT`, synonym + rename, non-rowid-alias `TEXT PRIMARY KEY`,
/// failing `CHECK` rollback, and incompatible type/PK refusals) across BOTH WAL and MVCC,
/// verifying both in-session and after reopen from disk (AC-T1.12.1, T-T1.12.1, T-PG.9.3, T-T1.7.1).
/// Expect: compatible `ALTER COLUMN` preserves `PRIMARY KEY`, `RowIdAlias`, `NOT NULL` (`23502`),
/// exact rowid PK values `[1, 2]` (never `NULL`), and `INTEGER PRIMARY KEY (rowid=?)` plans in
/// session and after reopen; failing `CHECK` rolls back cleanly; incompatible type/PK rewrites
/// fail with typed `ParseError` without corrupting data or schema.
#[test]
fn pg_alter_column_on_pk_preserves_rowid_alias_values_and_refuses_incompatible_changes() {
    for use_mvcc in [false, true] {
        let mode = if use_mvcc { "mvcc" } else { "wal" };
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join(format!("pg_alter_pk_{mode}.db"));
        let path_str = path.to_str().unwrap();

        {
            let (_db, conn) = open_pg_file(path_str);
            if use_mvcc {
                conn.execute("PRAGMA journal_mode = mvcc").unwrap();
            }

            // Exact repro shapes: inline PK omitted from ALTER COLUMN definition.
            for (tbl, ty, alter) in [
                ("g8", "bigint", "CHECK (id > 0)"),
                ("g4", "int4", "CHECK (id > 0)"),
                ("g2", "smallint", "CHECK (id > 0)"),
                ("n4", "int4", "NOT NULL"),
            ] {
                conn.execute(format!("CREATE TABLE {tbl} (id {ty} PRIMARY KEY, v text)"))
                    .unwrap();
                conn.execute(format!("INSERT INTO {tbl} VALUES (1, 'a'), (2, 'b')"))
                    .unwrap();
                conn.execute(format!(
                    "ALTER TABLE {tbl} ALTER COLUMN id TO id {ty} {alter}"
                ))
                .unwrap();

                assert_eq!(
                    query(&conn, &format!("SELECT id FROM {tbl} ORDER BY v")),
                    vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]],
                    "{mode}/{tbl}: PK values must stay [1, 2] in session after ALTER COLUMN"
                );
                assert_eq!(
                    table_indexes(&conn, tbl),
                    Vec::<String>::new(),
                    "{mode}/{tbl}: must keep zero sqlite_autoindex after ALTER COLUMN"
                );
                let plan =
                    explain_plan_details(&conn, &format!("SELECT id FROM {tbl} WHERE id = 2"));
                assert!(
                    plan.iter().any(|l| l
                        .contains(&format!("SEARCH {tbl} USING INTEGER PRIMARY KEY (rowid=?)"))),
                    "{mode}/{tbl}: must keep INTEGER PRIMARY KEY plan in session: {plan:?}"
                );
                assert_not_null_err(
                    conn.execute(format!("INSERT INTO {tbl} VALUES (NULL, 'null')"))
                        .unwrap_err(),
                    &format!("{tbl}.id"),
                );
                assert_not_null_err(
                    conn.execute(format!("UPDATE {tbl} SET id = NULL WHERE id = 1"))
                        .unwrap_err(),
                    &format!("{tbl}.id"),
                );
                assert_unique_err(
                    conn.execute(format!("INSERT INTO {tbl} VALUES (1, 'dup')"))
                        .unwrap_err(),
                    &format!("{tbl}.id"),
                );
                if alter.contains("CHECK") {
                    assert_check_err(
                        conn.execute(format!("INSERT INTO {tbl} VALUES (0, 'zero')"))
                            .unwrap_err(),
                        "id > 0",
                    );
                }
            }

            // Add CHECK constraint then remove it via ALTER COLUMN (rollback shape) on inline PK.
            conn.execute("CREATE TABLE o4 (id int4 PRIMARY KEY, v text)")
                .unwrap();
            conn.execute("INSERT INTO o4 VALUES (1, 'a'), (2, 'b')")
                .unwrap();
            conn.execute("ALTER TABLE o4 ALTER COLUMN id TO id int4 CHECK (id > 0)")
                .unwrap();
            assert_eq!(
                query(&conn, "SELECT id FROM o4 ORDER BY v"),
                vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
            );
            assert_check_err(
                conn.execute("INSERT INTO o4 VALUES (-1, 'neg')")
                    .unwrap_err(),
                "id > 0",
            );
            conn.execute("ALTER TABLE o4 ALTER COLUMN id TO id int4")
                .unwrap();
            assert_eq!(
                query(&conn, "SELECT id FROM o4 ORDER BY v"),
                vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
            );
            assert_not_null_err(
                conn.execute("INSERT INTO o4 VALUES (NULL, 'bad')")
                    .unwrap_err(),
                "o4.id",
            );

            // Table-level PRIMARY KEY (id): must preserve PK without duplicating inline PRIMARY KEY.
            conn.execute("CREATE TABLE gt8 (id bigint, v text, PRIMARY KEY (id))")
                .unwrap();
            conn.execute("INSERT INTO gt8 VALUES (1, 'a'), (2, 'b')")
                .unwrap();
            conn.execute("ALTER TABLE gt8 ALTER COLUMN id TO id bigint CHECK (id > 0)")
                .unwrap();
            assert_eq!(
                query(&conn, "SELECT id FROM gt8 ORDER BY v"),
                vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
            );
            assert_not_null_err(
                conn.execute("INSERT INTO gt8 VALUES (NULL, 'bad')")
                    .unwrap_err(),
                "gt8.id",
            );
            // Adding duplicate inline PRIMARY KEY on a table-level PK must be refused.
            assert_parser_custom_err(
                conn.execute(
                    "ALTER TABLE gt8 ALTER COLUMN id TO id bigint PRIMARY KEY CHECK (id > 0)",
                )
                .unwrap_err(),
                "Cannot add a PRIMARY KEY column in ALTER TABLE statement",
            );

            // Adding DEFAULT on PK column via ALTER COLUMN.
            conn.execute("CREATE TABLE d8 (id bigint PRIMARY KEY, v text)")
                .unwrap();
            conn.execute("INSERT INTO d8 VALUES (1, 'a')").unwrap();
            conn.execute("ALTER TABLE d8 ALTER COLUMN id TO id bigint DEFAULT 99")
                .unwrap();
            conn.execute("INSERT INTO d8 (v) VALUES ('def')").unwrap();
            assert_eq!(
                query(&conn, "SELECT id, v FROM d8 ORDER BY id"),
                vec![
                    vec![Value::from_i64(1), Value::build_text("a".to_string())],
                    vec![Value::from_i64(99), Value::build_text("def".to_string())],
                ]
            );

            // Same-OID synonym (bigint -> int8) + rename via ALTER COLUMN.
            conn.execute("CREATE TABLE s8 (id bigint PRIMARY KEY, v text)")
                .unwrap();
            conn.execute("INSERT INTO s8 VALUES (1, 'a'), (2, 'b')")
                .unwrap();
            conn.execute("ALTER TABLE s8 ALTER COLUMN id TO pk_id int8 CHECK (pk_id > 0)")
                .unwrap();
            assert_eq!(
                query(&conn, "SELECT pk_id FROM s8 ORDER BY v"),
                vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
            );

            // Non-rowid-alias PG PK (TEXT PRIMARY KEY) keeps PK & autoindex on compatible ALTER.
            conn.execute("CREATE TABLE t_txt (id text PRIMARY KEY, v text)")
                .unwrap();
            conn.execute("INSERT INTO t_txt VALUES ('k1', 'a'), ('k2', 'b')")
                .unwrap();
            conn.execute("ALTER TABLE t_txt ALTER COLUMN id TO id text CHECK (length(id) > 0)")
                .unwrap();
            assert_eq!(
                query(&conn, "SELECT id FROM t_txt ORDER BY id"),
                vec![
                    vec![Value::build_text("k1".to_string())],
                    vec![Value::build_text("k2".to_string())],
                ]
            );
            assert_not_null_err(
                conn.execute("INSERT INTO t_txt VALUES (NULL, 'bad')")
                    .unwrap_err(),
                "t_txt.id",
            );
            assert_unique_err(
                conn.execute("INSERT INTO t_txt VALUES ('k1', 'dup')")
                    .unwrap_err(),
                "t_txt.id",
            );

            // Existing row violating new CHECK must fail ALTER COLUMN and roll back cleanly.
            conn.execute("CREATE TABLE bad_chk (id bigint PRIMARY KEY, v text)")
                .unwrap();
            conn.execute("INSERT INTO bad_chk VALUES (-5, 'neg'), (2, 'pos')")
                .unwrap();
            let chk_err = conn
                .execute("ALTER TABLE bad_chk ALTER COLUMN id TO id bigint CHECK (id > 0)")
                .unwrap_err();
            assert_check_err(chk_err, "id > 0");
            assert_eq!(
                query(&conn, "SELECT id FROM bad_chk ORDER BY id"),
                vec![vec![Value::from_i64(-5)], vec![Value::from_i64(2)]]
            );
            conn.execute("INSERT INTO bad_chk VALUES (-1, 'still-ok')")
                .unwrap();

            // Incompatible type changes, NULL, generated, and changing non-rowid PK type must fail with ParseError.
            for (bad_sql, expected_msg) in [
                (
                    "ALTER TABLE g8 ALTER COLUMN id TO id text",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE g8 ALTER COLUMN id TO id numeric",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE g8 ALTER COLUMN id TO id float8",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE g8 ALTER COLUMN id TO id smallint",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE g8 ALTER COLUMN id TO id int4",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE g8 ALTER COLUMN id TO id bigint NULL",
                    "PRIMARY KEY column \"id\" cannot be NULL",
                ),
                (
                    "ALTER TABLE g8 ALTER COLUMN id TO id bigint GENERATED ALWAYS AS (1) VIRTUAL",
                    "PRIMARY KEY column \"id\" cannot be a generated column",
                ),
                (
                    "ALTER TABLE t_txt ALTER COLUMN id TO id bigint",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
            ] {
                assert_parse_err(conn.execute(bad_sql).unwrap_err(), expected_msg);
            }
            // PRIMARY KEY syntax in ALTER COLUMN is refused by the parser.
            for bad_pk_sql in [
                "ALTER TABLE g8 ALTER COLUMN id TO id bigint PRIMARY KEY DESC",
                "ALTER TABLE g8 ALTER COLUMN v TO v text PRIMARY KEY",
            ] {
                assert_parser_custom_err(
                    conn.execute(bad_pk_sql).unwrap_err(),
                    "Cannot add a PRIMARY KEY column in ALTER TABLE statement",
                );
            }

            assert_eq!(
                query(&conn, "SELECT id FROM g8 ORDER BY v"),
                vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
            );
            assert_eq!(
                query(&conn, "PRAGMA integrity_check"),
                vec![vec![Value::build_text("ok".to_string())]]
            );
            conn.close().unwrap();
        }

        // Reopen from disk and verify every altered table's PK values, plans, and constraints survive.
        let (_db, conn) = open_pg_file(path_str);
        assert_eq!(
            query(&conn, "PRAGMA integrity_check"),
            vec![vec![Value::build_text("ok".to_string())]],
            "{mode}: PRAGMA integrity_check after reopen"
        );
        for tbl in ["g8", "g4", "g2", "n4", "o4", "gt8"] {
            assert_eq!(
                query(&conn, &format!("SELECT id FROM {tbl} ORDER BY v")),
                vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]],
                "{mode}/{tbl}: PK values must stay [1, 2] after reopen"
            );
            assert_eq!(
                table_indexes(&conn, tbl),
                Vec::<String>::new(),
                "{mode}/{tbl}: must have zero autoindexes after reopen"
            );
            let plan = explain_plan_details(&conn, &format!("SELECT id FROM {tbl} WHERE id = 2"));
            assert!(
                plan.iter()
                    .any(|l| l
                        .contains(&format!("SEARCH {tbl} USING INTEGER PRIMARY KEY (rowid=?)"))),
                "{mode}/{tbl}: must keep INTEGER PRIMARY KEY plan after reopen: {plan:?}"
            );
            assert_not_null_err(
                conn.execute(format!("INSERT INTO {tbl} VALUES (NULL, 'after-reopen')"))
                    .unwrap_err(),
                &format!("{tbl}.id"),
            );
            assert_not_null_err(
                conn.execute(format!("UPDATE {tbl} SET id = NULL WHERE id = 1"))
                    .unwrap_err(),
                &format!("{tbl}.id"),
            );
            assert_unique_err(
                conn.execute(format!("INSERT INTO {tbl} VALUES (1, 'dup-after-reopen')"))
                    .unwrap_err(),
                &format!("{tbl}.id"),
            );
        }
        for tbl in ["g8", "g4", "g2", "gt8"] {
            assert_check_err(
                conn.execute(format!("INSERT INTO {tbl} VALUES (0, 'zero-reopen')"))
                    .unwrap_err(),
                "id > 0",
            );
        }
        assert_eq!(
            query(&conn, "SELECT pk_id FROM s8 ORDER BY v"),
            vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
        );
        assert_eq!(
            query(&conn, "SELECT id, v FROM d8 ORDER BY id"),
            vec![
                vec![Value::from_i64(1), Value::build_text("a".to_string())],
                vec![Value::from_i64(99), Value::build_text("def".to_string())],
            ]
        );
        assert_eq!(
            query(&conn, "SELECT id FROM t_txt ORDER BY id"),
            vec![
                vec![Value::build_text("k1".to_string())],
                vec![Value::build_text("k2".to_string())],
            ]
        );
        assert_eq!(
            query(&conn, "SELECT id FROM bad_chk ORDER BY id"),
            vec![
                vec![Value::from_i64(-5)],
                vec![Value::from_i64(-1)],
                vec![Value::from_i64(2)],
            ]
        );
    }
}

/// Do: attempt `ALTER TABLE ... ALTER COLUMN` that changes collation on `PRIMARY KEY` and
/// `UNIQUE` columns (inline, table-level, composite, post-rename, default vs explicit `BINARY`,
/// and `COLLATE NOCASE` -> omitted/`BINARY`/`RTRIM`), and compatible `ALTER COLUMN` that preserves
/// effective collation, across both PostgreSQL and SQLite dialects and WAL/MVCC modes, then
/// reopen and run `PRAGMA integrity_check` (AC-T1.12.1, T-T1.12.1, AC-T1.8.6, T-PG.9.3, T-T1.7.1).
/// Expect: every collation-changing rewrite fails with exact `LimboError::ParseError` without
/// leaving stale `sqlite_autoindex` entries; same-collation rewrites (including omitted vs
/// `COLLATE BINARY` and matching `COLLATE NOCASE`) succeed and pass `PRAGMA integrity_check`
/// across reopen.
#[test]
fn pg_and_sqlite_alter_column_refuses_pk_and_unique_collation_changes() {
    for use_mvcc in [false, true] {
        let mode = if use_mvcc { "mvcc" } else { "wal" };
        let dir = tempfile::TempDir::new().unwrap();

        // PostgreSQL dialect
        let pg_path = dir.path().join(format!("pg_collate_{mode}.db"));
        let pg_path_str = pg_path.to_str().unwrap();
        {
            let (_db, conn) = open_pg_file(pg_path_str);
            if use_mvcc {
                conn.execute("PRAGMA journal_mode = mvcc").unwrap();
            }

            conn.execute("CREATE TABLE tc (id text PRIMARY KEY, v text)")
                .unwrap();
            conn.execute("INSERT INTO tc VALUES ('a', '1'), ('A', '2'), ('b', '3')")
                .unwrap();
            assert_parse_err(
                conn.execute("ALTER TABLE tc ALTER COLUMN id TO id text COLLATE NOCASE")
                    .unwrap_err(),
                "cannot alter collation of PRIMARY KEY column \"id\"",
            );
            assert_eq!(
                query(&conn, "SELECT v FROM tc WHERE id = 'a'"),
                vec![vec![Value::build_text("1".to_string())]],
                "{mode}/pg: BINARY PK lookup for 'a' must match only row 1"
            );
            // Equivalent BINARY collation (case-insensitive) stays allowed.
            conn.execute(
                "ALTER TABLE tc ALTER COLUMN id TO id text COLLATE BINARY CHECK (length(id) > 0)",
            )
            .unwrap();
            conn.execute(
                "ALTER TABLE tc ALTER COLUMN id TO id text COLLATE binary CHECK (length(id) > 0)",
            )
            .unwrap();
            conn.execute("ALTER TABLE tc ALTER COLUMN id TO id text CHECK (length(id) > 0)")
                .unwrap();

            // Explicit COLLATE NOCASE PK: omitting or changing collation must fail; keeping it succeeds.
            conn.execute("CREATE TABLE tc_nc (id text COLLATE NOCASE PRIMARY KEY, v text)")
                .unwrap();
            conn.execute("INSERT INTO tc_nc VALUES ('a', '1'), ('b', '2')")
                .unwrap();
            for bad_sql in [
                "ALTER TABLE tc_nc ALTER COLUMN id TO id text COLLATE RTRIM",
                "ALTER TABLE tc_nc ALTER COLUMN id TO id text COLLATE BINARY",
                "ALTER TABLE tc_nc ALTER COLUMN id TO id text CHECK (length(id) > 0)",
            ] {
                assert_parse_err(
                    conn.execute(bad_sql).unwrap_err(),
                    "cannot alter collation of PRIMARY KEY column \"id\"",
                );
            }
            conn.execute(
                "ALTER TABLE tc_nc ALTER COLUMN id TO id text COLLATE NOCASE CHECK (length(id) > 0)",
            )
            .unwrap();
            assert_unique_err(
                conn.execute("INSERT INTO tc_nc VALUES ('A', 'dup')")
                    .unwrap_err(),
                "tc_nc.id",
            );

            // Table-level PK, inline UNIQUE, table-level UNIQUE, composite UNIQUE.
            conn.execute("CREATE TABLE tc_tbl (id text, v text, PRIMARY KEY (id))")
                .unwrap();
            conn.execute("CREATE TABLE tu (id bigint PRIMARY KEY, code text UNIQUE)")
                .unwrap();
            conn.execute("INSERT INTO tu VALUES (1, 'a'), (2, 'A')")
                .unwrap();
            conn.execute("CREATE TABLE tu_tbl (id bigint PRIMARY KEY, code text, UNIQUE (code))")
                .unwrap();
            conn.execute("INSERT INTO tu_tbl VALUES (1, 'a'), (2, 'A')")
                .unwrap();
            conn.execute(
                "CREATE TABLE tu_comp (id bigint PRIMARY KEY, a text, b text, UNIQUE (a, b))",
            )
            .unwrap();
            for (bad_sql, expected_msg) in [
                (
                    "ALTER TABLE tc_tbl ALTER COLUMN id TO id text COLLATE NOCASE",
                    "cannot alter collation of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE tu ALTER COLUMN code TO code text COLLATE NOCASE",
                    "cannot alter collation of UNIQUE column \"code\"",
                ),
                (
                    "ALTER TABLE tu_tbl ALTER COLUMN code TO code text COLLATE NOCASE",
                    "cannot alter collation of UNIQUE column \"code\"",
                ),
                (
                    "ALTER TABLE tu_comp ALTER COLUMN a TO a text COLLATE NOCASE",
                    "cannot alter collation of UNIQUE column \"a\"",
                ),
            ] {
                assert_parse_err(conn.execute(bad_sql).unwrap_err(), expected_msg);
            }

            // Renaming a key column must not defeat the collation guard.
            conn.execute("ALTER TABLE tu_tbl RENAME COLUMN code TO code2")
                .unwrap();
            assert_parse_err(
                conn.execute("ALTER TABLE tu_tbl ALTER COLUMN code2 TO code2 text COLLATE NOCASE")
                    .unwrap_err(),
                "cannot alter collation of UNIQUE column \"code2\"",
            );
            conn.execute("ALTER TABLE tu RENAME COLUMN code TO code2")
                .unwrap();
            assert_parse_err(
                conn.execute("ALTER TABLE tu ALTER COLUMN code2 TO code2 text COLLATE NOCASE")
                    .unwrap_err(),
                "cannot alter collation of UNIQUE column \"code2\"",
            );
            assert_eq!(
                query(&conn, "PRAGMA integrity_check"),
                vec![vec![Value::build_text("ok".to_string())]]
            );
            conn.close().unwrap();
        }
        {
            let (_db, conn) = open_pg_file(pg_path_str);
            assert_eq!(
                query(&conn, "PRAGMA integrity_check"),
                vec![vec![Value::build_text("ok".to_string())]],
                "{mode}/pg: PRAGMA integrity_check after reopen"
            );
            assert_eq!(
                query(&conn, "SELECT v FROM tc WHERE id = 'a'"),
                vec![vec![Value::build_text("1".to_string())]]
            );
            assert_unique_err(
                conn.execute("INSERT INTO tc_nc VALUES ('A', 'dup-reopen')")
                    .unwrap_err(),
                "tc_nc.id",
            );
            conn.close().unwrap();
        }

        // SQLite dialect
        let sq_path = dir.path().join(format!("sq_collate_{mode}.db"));
        let sq_path_str = sq_path.to_str().unwrap();
        {
            let (_db, conn) = open_sqlite_file(sq_path_str);
            if use_mvcc {
                conn.execute("PRAGMA journal_mode = mvcc").unwrap();
            }
            conn.execute("CREATE TABLE stc (id TEXT PRIMARY KEY, v TEXT)")
                .unwrap();
            conn.execute("INSERT INTO stc VALUES ('a', '1'), ('A', '2'), ('b', '3')")
                .unwrap();
            assert_parse_err(
                conn.execute("ALTER TABLE stc ALTER COLUMN id TO id TEXT COLLATE NOCASE")
                    .unwrap_err(),
                "cannot alter collation of PRIMARY KEY column \"id\"",
            );
            conn.execute(
                "ALTER TABLE stc ALTER COLUMN id TO id TEXT COLLATE BINARY CHECK (length(id) > 0)",
            )
            .unwrap();

            conn.execute("CREATE TABLE stu (id INTEGER PRIMARY KEY, code TEXT UNIQUE)")
                .unwrap();
            conn.execute("INSERT INTO stu VALUES (1, 'a'), (2, 'A')")
                .unwrap();
            assert_parse_err(
                conn.execute("ALTER TABLE stu ALTER COLUMN code TO code TEXT COLLATE NOCASE")
                    .unwrap_err(),
                "cannot alter collation of UNIQUE column \"code\"",
            );
            conn.close().unwrap();
        }
        {
            let (_db, conn) = open_sqlite_file(sq_path_str);
            assert_eq!(
                query(&conn, "PRAGMA integrity_check"),
                vec![vec![Value::build_text("ok".to_string())]],
                "{mode}/sqlite: PRAGMA integrity_check after reopen"
            );
            assert_eq!(
                query(&conn, "SELECT v FROM stc WHERE id = 'a'"),
                vec![vec![Value::build_text("1".to_string())]]
            );
        }
    }
}

/// Do: run `ALTER TABLE ... ALTER COLUMN` on PostgreSQL `UNIQUE` columns (standalone inline
/// `UNIQUE`, `UNIQUE ON CONFLICT REPLACE`, inline `UNIQUE` on PK-less table, combined inline
/// `PRIMARY KEY UNIQUE`, table-level `UNIQUE (code)`, composite `UNIQUE (a, b)`, rename + `CHECK`,
/// and adding `NOT NULL`) as well as incompatible PK-type/generated/collation/UNIQUE-syntax
/// refusals across WAL and MVCC, then reopen and run `PRAGMA integrity_check`
/// (AC-T1.12.1, T-T1.12.1, T-PG.9.3, T-T1.7.1).
/// Expect: inline `UNIQUE` constraints (including `ON CONFLICT REPLACE`) are preserved verbatim
/// without duplicating table-level `UNIQUE` constraints, reopen never hits orphaned-autoindex
/// assertion, `PRAGMA integrity_check` stays `"ok"`, uniqueness and new constraints hold
/// in-session and after reopen, and incompatible rewrites fail with exact typed errors.
#[test]
fn pg_alter_column_preserves_unique_and_refuses_incompatible_changes() {
    for use_mvcc in [false, true] {
        let mode = if use_mvcc { "mvcc" } else { "wal" };
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join(format!("pg_alter_unique_{mode}.db"));
        let path_str = path.to_str().unwrap();

        {
            let (_db, conn) = open_pg_file(path_str);
            if use_mvcc {
                conn.execute("PRAGMA journal_mode = mvcc").unwrap();
            }

            // Standalone inline UNIQUE on a PK table.
            conn.execute("CREATE TABLE u_inline (id bigint PRIMARY KEY, code text UNIQUE, v text)")
                .unwrap();
            conn.execute("INSERT INTO u_inline VALUES (1, 'k1', 'a'), (2, 'k2', 'b')")
                .unwrap();
            conn.execute(
                "ALTER TABLE u_inline ALTER COLUMN code TO code text CHECK (length(code) > 0)",
            )
            .unwrap();
            assert_unique_err(
                conn.execute("INSERT INTO u_inline VALUES (3, 'k1', 'dup')")
                    .unwrap_err(),
                "u_inline.code",
            );
            assert_check_err(
                conn.execute("INSERT INTO u_inline VALUES (3, '', 'empty')")
                    .unwrap_err(),
                "length(code) > 0",
            );
            // Standalone UNIQUE allows NULLs.
            conn.execute("INSERT INTO u_inline VALUES (3, NULL, 'null-ok')")
                .unwrap();

            // Inline UNIQUE ON CONFLICT REPLACE survives ALTER COLUMN verbatim.
            conn.execute(
                "CREATE TABLE u_rep (id bigint PRIMARY KEY, code text UNIQUE ON CONFLICT REPLACE)",
            )
            .unwrap();
            conn.execute("INSERT INTO u_rep VALUES (1, 'k1'), (2, 'k2')")
                .unwrap();
            conn.execute(
                "ALTER TABLE u_rep ALTER COLUMN code TO code text CHECK (length(code) > 0)",
            )
            .unwrap();
            conn.execute("INSERT INTO u_rep VALUES (3, 'k1')").unwrap();
            assert_eq!(
                query(&conn, "SELECT id, code FROM u_rep ORDER BY id"),
                vec![
                    vec![Value::from_i64(2), Value::build_text("k2".to_string())],
                    vec![Value::from_i64(3), Value::build_text("k1".to_string())],
                ]
            );

            // Adding NOT NULL on an inline UNIQUE column.
            conn.execute("CREATE TABLE u_nn (id bigint PRIMARY KEY, code text UNIQUE)")
                .unwrap();
            conn.execute("INSERT INTO u_nn VALUES (1, 'k1')").unwrap();
            conn.execute("ALTER TABLE u_nn ALTER COLUMN code TO code text NOT NULL")
                .unwrap();
            assert_not_null_err(
                conn.execute("INSERT INTO u_nn VALUES (2, NULL)")
                    .unwrap_err(),
                "u_nn.code",
            );
            assert_unique_err(
                conn.execute("INSERT INTO u_nn VALUES (2, 'k1')")
                    .unwrap_err(),
                "u_nn.code",
            );

            // Renaming an inline UNIQUE column with a CHECK.
            conn.execute("CREATE TABLE u_ren (id bigint PRIMARY KEY, code text UNIQUE)")
                .unwrap();
            conn.execute("INSERT INTO u_ren VALUES (1, 'k1')").unwrap();
            conn.execute("ALTER TABLE u_ren ALTER COLUMN code TO sku text CHECK (length(sku) > 0)")
                .unwrap();
            assert_unique_err(
                conn.execute("INSERT INTO u_ren VALUES (2, 'k1')")
                    .unwrap_err(),
                "u_ren.sku",
            );

            // Standalone inline UNIQUE on a table without a PRIMARY KEY (PostgresLegacy layout).
            conn.execute("CREATE TABLE u_nopk (code text UNIQUE, v text)")
                .unwrap();
            conn.execute("INSERT INTO u_nopk VALUES ('k1', 'a'), ('k2', 'b')")
                .unwrap();
            conn.execute(
                "ALTER TABLE u_nopk ALTER COLUMN code TO code text CHECK (length(code) > 0)",
            )
            .unwrap();
            assert_unique_err(
                conn.execute("INSERT INTO u_nopk VALUES ('k1', 'dup')")
                    .unwrap_err(),
                "u_nopk.code",
            );
            assert_parse_err(
                conn.execute("ALTER TABLE u_nopk ALTER COLUMN code TO code text COLLATE NOCASE")
                    .unwrap_err(),
                "cannot alter collation of UNIQUE column \"code\"",
            );

            // Combined inline `PRIMARY KEY UNIQUE` on a rowid-alias PK keeps its UNIQUE autoindex.
            conn.execute("CREATE TABLE u_pkuq (id bigint PRIMARY KEY UNIQUE, v text)")
                .unwrap();
            conn.execute("INSERT INTO u_pkuq VALUES (1, 'a'), (2, 'b')")
                .unwrap();
            assert_eq!(table_indexes(&conn, "u_pkuq").len(), 1);
            conn.execute("ALTER TABLE u_pkuq ALTER COLUMN id TO id bigint CHECK (id > 0)")
                .unwrap();
            assert_eq!(
                query(&conn, "SELECT id FROM u_pkuq ORDER BY v"),
                vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
            );
            assert_not_null_err(
                conn.execute("INSERT INTO u_pkuq VALUES (NULL, 'null')")
                    .unwrap_err(),
                "u_pkuq.id",
            );
            assert_unique_err(
                conn.execute("INSERT INTO u_pkuq VALUES (1, 'dup')")
                    .unwrap_err(),
                "u_pkuq.id",
            );

            // Table-level UNIQUE (code) must NOT duplicate an inline UNIQUE.
            conn.execute("CREATE TABLE u_tbl (id bigint PRIMARY KEY, code text, UNIQUE (code))")
                .unwrap();
            conn.execute("INSERT INTO u_tbl VALUES (1, 'k1'), (2, 'k2')")
                .unwrap();
            conn.execute(
                "ALTER TABLE u_tbl ALTER COLUMN code TO code text CHECK (length(code) > 0)",
            )
            .unwrap();
            let u_tbl_sql = text_val(
                &query(
                    &conn,
                    "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 'u_tbl'",
                )[0][0],
            );
            assert_eq!(
                u_tbl_sql.to_ascii_uppercase().matches("UNIQUE").count(),
                1,
                "{mode}: table-level UNIQUE must not be duplicated inline: {u_tbl_sql}"
            );
            assert_unique_err(
                conn.execute("INSERT INTO u_tbl VALUES (3, 'k1')")
                    .unwrap_err(),
                "u_tbl.code",
            );

            // Composite table-level UNIQUE (a, b).
            conn.execute(
                "CREATE TABLE u_comp (id bigint PRIMARY KEY, a text, b text, UNIQUE (a, b))",
            )
            .unwrap();
            conn.execute("INSERT INTO u_comp VALUES (1, 'x', '1')")
                .unwrap();
            conn.execute("ALTER TABLE u_comp ALTER COLUMN a TO a text CHECK (length(a) > 0)")
                .unwrap();
            assert_unique_err(
                conn.execute("INSERT INTO u_comp VALUES (2, 'x', '1')")
                    .unwrap_err(),
                "u_comp.a, u_comp.b",
            );

            // Incompatible generated, PK-type, and explicit UNIQUE syntax changes must be refused.
            for (bad_sql, expected_msg) in [
                (
                    "ALTER TABLE u_inline ALTER COLUMN code TO code text GENERATED ALWAYS AS ('x') VIRTUAL",
                    "UNIQUE column \"code\" cannot be a generated column",
                ),
                (
                    "ALTER TABLE u_pkuq ALTER COLUMN id TO id int4",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
            ] {
                assert_parse_err(conn.execute(bad_sql).unwrap_err(), expected_msg);
            }
            for bad_uq_sql in [
                "ALTER TABLE u_inline ALTER COLUMN code TO code text UNIQUE",
                "ALTER TABLE u_inline ALTER COLUMN v TO v text UNIQUE",
                "ALTER TABLE u_tbl ALTER COLUMN code TO code text UNIQUE",
            ] {
                assert_parser_custom_err(
                    conn.execute(bad_uq_sql).unwrap_err(),
                    "Cannot add a UNIQUE column in ALTER TABLE statement",
                );
            }

            assert_eq!(
                query(&conn, "PRAGMA integrity_check"),
                vec![vec![Value::build_text("ok".to_string())]]
            );
            conn.close().unwrap();
        }

        // Reopen from disk: previously panicked at schema.rs:2136 on orphaned sqlite_autoindex.
        let (_db, conn) = open_pg_file(path_str);
        assert_eq!(
            query(&conn, "PRAGMA integrity_check"),
            vec![vec![Value::build_text("ok".to_string())]],
            "{mode}: PRAGMA integrity_check after reopen"
        );
        assert_eq!(table_indexes(&conn, "u_inline").len(), 1);
        assert_eq!(table_indexes(&conn, "u_rep").len(), 1);
        assert_eq!(table_indexes(&conn, "u_nn").len(), 1);
        assert_eq!(table_indexes(&conn, "u_ren").len(), 1);
        assert_eq!(table_indexes(&conn, "u_nopk").len(), 1);
        assert_eq!(table_indexes(&conn, "u_pkuq").len(), 1);
        assert_eq!(table_indexes(&conn, "u_tbl").len(), 1);
        assert_eq!(table_indexes(&conn, "u_comp").len(), 1);
        conn.execute("INSERT INTO u_rep VALUES (4, 'k2')").unwrap();
        assert_eq!(
            query(&conn, "SELECT id, code FROM u_rep ORDER BY id"),
            vec![
                vec![Value::from_i64(3), Value::build_text("k1".to_string())],
                vec![Value::from_i64(4), Value::build_text("k2".to_string())],
            ]
        );

        assert_unique_err(
            conn.execute("INSERT INTO u_inline VALUES (4, 'k1', 'dup-reopen')")
                .unwrap_err(),
            "u_inline.code",
        );
        assert_unique_err(
            conn.execute("INSERT INTO u_nn VALUES (3, 'k1')")
                .unwrap_err(),
            "u_nn.code",
        );
        assert_not_null_err(
            conn.execute("INSERT INTO u_nn VALUES (3, NULL)")
                .unwrap_err(),
            "u_nn.code",
        );
        assert_unique_err(
            conn.execute("INSERT INTO u_ren VALUES (3, 'k1')")
                .unwrap_err(),
            "u_ren.sku",
        );
        assert_unique_err(
            conn.execute("INSERT INTO u_nopk VALUES ('k1', 'dup-reopen')")
                .unwrap_err(),
            "u_nopk.code",
        );
        assert_eq!(
            query(&conn, "SELECT id FROM u_pkuq ORDER BY v"),
            vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
        );
        assert_unique_err(
            conn.execute("INSERT INTO u_pkuq VALUES (1, 'dup-reopen')")
                .unwrap_err(),
            "u_pkuq.id",
        );
        assert_not_null_err(
            conn.execute("INSERT INTO u_pkuq VALUES (NULL, 'null-reopen')")
                .unwrap_err(),
            "u_pkuq.id",
        );
        assert_unique_err(
            conn.execute("INSERT INTO u_tbl VALUES (4, 'k1')")
                .unwrap_err(),
            "u_tbl.code",
        );
        assert_unique_err(
            conn.execute("INSERT INTO u_comp VALUES (3, 'x', '1')")
                .unwrap_err(),
            "u_comp.a, u_comp.b",
        );
    }
}

/// Do: run `ALTER TABLE ... ALTER COLUMN` on `SqliteDialect` tables with `INTEGER PRIMARY KEY`,
/// `BIGINT PRIMARY KEY`, `TEXT PRIMARY KEY`, inline `UNIQUE`, combined `INTEGER PRIMARY KEY UNIQUE`,
/// and table-level `UNIQUE (code)` across WAL and MVCC, then reopen and verify `PRAGMA integrity_check`
/// (AC-T1.12.1, T-T1.12.1, AC-T1.8.6, T-T1.7.1).
/// Expect: SQLite keeps `INTEGER PRIMARY KEY` auto-rowid (NULL assigns next rowid) and `BIGINT
/// PRIMARY KEY` autoindex unchanged, while `ALTER COLUMN` preserves PK/UNIQUE constraints across
/// reopen and refuses incompatible PK type, collation, and generated rewrites with exact `ParseError`s.
#[test]
fn sqlite_alter_column_on_pk_and_unique_preserves_constraints_and_layout() {
    for use_mvcc in [false, true] {
        let mode = if use_mvcc { "mvcc" } else { "wal" };
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join(format!("sqlite_alter_pk_uq_{mode}.db"));
        let path_str = path.to_str().unwrap();

        {
            let (_db, conn) = open_sqlite_file(path_str);
            if use_mvcc {
                conn.execute("PRAGMA journal_mode = mvcc").unwrap();
            }

            // INTEGER PRIMARY KEY keeps RowIdAlias, zero autoindex, and NULL auto-rowid.
            conn.execute("CREATE TABLE si (id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            conn.execute("INSERT INTO si VALUES (1, 'a'), (2, 'b')")
                .unwrap();
            conn.execute("ALTER TABLE si ALTER COLUMN id TO id INTEGER CHECK (id > 0)")
                .unwrap();
            assert_eq!(table_indexes(&conn, "si"), Vec::<String>::new());
            conn.execute("INSERT INTO si VALUES (NULL, 'auto')")
                .unwrap();
            assert_eq!(
                query(&conn, "SELECT id, v FROM si ORDER BY id"),
                vec![
                    vec![Value::from_i64(1), Value::build_text("a".to_string())],
                    vec![Value::from_i64(2), Value::build_text("b".to_string())],
                    vec![Value::from_i64(3), Value::build_text("auto".to_string())],
                ]
            );

            // BIGINT PRIMARY KEY keeps sqlite_autoindex in SQLite dialect.
            conn.execute("CREATE TABLE sb (id BIGINT PRIMARY KEY, v TEXT)")
                .unwrap();
            conn.execute("INSERT INTO sb VALUES (1, 'a'), (2, 'b')")
                .unwrap();
            assert_eq!(table_indexes(&conn, "sb").len(), 1);
            conn.execute("ALTER TABLE sb ALTER COLUMN id TO id BIGINT CHECK (id > 0)")
                .unwrap();
            assert_eq!(table_indexes(&conn, "sb").len(), 1);
            assert_unique_err(
                conn.execute("INSERT INTO sb VALUES (1, 'dup')")
                    .unwrap_err(),
                "sb.id",
            );

            // Inline UNIQUE, combined INTEGER PRIMARY KEY UNIQUE, and table-level UNIQUE.
            conn.execute("CREATE TABLE su (id INTEGER PRIMARY KEY, code TEXT UNIQUE, v TEXT)")
                .unwrap();
            conn.execute("INSERT INTO su VALUES (1, 'k1', 'a')")
                .unwrap();
            conn.execute("ALTER TABLE su ALTER COLUMN code TO code TEXT CHECK (length(code) > 0)")
                .unwrap();
            assert_unique_err(
                conn.execute("INSERT INTO su VALUES (2, 'k1', 'dup')")
                    .unwrap_err(),
                "su.code",
            );

            conn.execute("CREATE TABLE supk (id INTEGER PRIMARY KEY UNIQUE, v TEXT)")
                .unwrap();
            conn.execute("INSERT INTO supk VALUES (1, 'a'), (2, 'b')")
                .unwrap();
            assert_eq!(table_indexes(&conn, "supk").len(), 1);
            conn.execute("ALTER TABLE supk ALTER COLUMN id TO id INTEGER CHECK (id > 0)")
                .unwrap();

            conn.execute("CREATE TABLE sut (id INTEGER PRIMARY KEY, code TEXT, UNIQUE (code))")
                .unwrap();
            conn.execute("INSERT INTO sut VALUES (1, 'k1')").unwrap();
            conn.execute("ALTER TABLE sut ALTER COLUMN code TO code TEXT CHECK (length(code) > 0)")
                .unwrap();
            let sut_sql = text_val(
                &query(
                    &conn,
                    "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 'sut'",
                )[0][0],
            );
            assert_eq!(
                sut_sql.to_ascii_uppercase().matches("UNIQUE").count(),
                1,
                "{mode}/sqlite: table-level UNIQUE must not be duplicated inline: {sut_sql}"
            );

            // Incompatible PK-type, collation, and generated rewrites refused in SQLite dialect too.
            for (bad_sql, expected_msg) in [
                (
                    "ALTER TABLE si ALTER COLUMN id TO id BIGINT",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE si ALTER COLUMN id TO id INT",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE si ALTER COLUMN id TO id TEXT",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE si ALTER COLUMN id TO id INTEGER COLLATE NOCASE",
                    "cannot alter collation of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE si ALTER COLUMN id TO id INTEGER GENERATED ALWAYS AS (1) VIRTUAL",
                    "PRIMARY KEY column \"id\" cannot be a generated column",
                ),
                (
                    "ALTER TABLE sb ALTER COLUMN id TO id INTEGER",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE sb ALTER COLUMN id TO id TEXT",
                    "cannot alter type of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE sb ALTER COLUMN id TO id BIGINT COLLATE NOCASE",
                    "cannot alter collation of PRIMARY KEY column \"id\"",
                ),
                (
                    "ALTER TABLE su ALTER COLUMN code TO code TEXT COLLATE NOCASE",
                    "cannot alter collation of UNIQUE column \"code\"",
                ),
                (
                    "ALTER TABLE su ALTER COLUMN code TO code TEXT GENERATED ALWAYS AS ('x') VIRTUAL",
                    "UNIQUE column \"code\" cannot be a generated column",
                ),
            ] {
                assert_parse_err(conn.execute(bad_sql).unwrap_err(), expected_msg);
            }

            conn.close().unwrap();
        }

        let (_db, conn) = open_sqlite_file(path_str);
        assert_eq!(
            query(&conn, "PRAGMA integrity_check"),
            vec![vec![Value::build_text("ok".to_string())]],
            "{mode}/sqlite: PRAGMA integrity_check after reopen"
        );
        conn.execute("INSERT INTO si VALUES (NULL, 'auto-reopen')")
            .unwrap();
        assert_eq!(
            query(&conn, "SELECT id FROM si ORDER BY id"),
            vec![
                vec![Value::from_i64(1)],
                vec![Value::from_i64(2)],
                vec![Value::from_i64(3)],
                vec![Value::from_i64(4)],
            ]
        );
        assert_eq!(table_indexes(&conn, "sb").len(), 1);
        assert_eq!(table_indexes(&conn, "su").len(), 1);
        assert_eq!(table_indexes(&conn, "supk").len(), 1);
        assert_eq!(table_indexes(&conn, "sut").len(), 1);
        assert_unique_err(
            conn.execute("INSERT INTO sb VALUES (1, 'dup-reopen')")
                .unwrap_err(),
            "sb.id",
        );
        assert_unique_err(
            conn.execute("INSERT INTO su VALUES (3, 'k1', 'dup-reopen')")
                .unwrap_err(),
            "su.code",
        );
        assert_unique_err(
            conn.execute("INSERT INTO sut VALUES (2, 'k1')")
                .unwrap_err(),
            "sut.code",
        );
    }
}

/// Do: alter the declared type of non-PK `UNIQUE` columns (table-level, inline, and composite)
/// under both `SqliteDialect` (`TEXT -> INTEGER`) and `PostgresDialect` (`text -> bigint`,
/// `text -> varchar(10)`), including post-conversion duplicate collisions (`'1'`/`'01'`) and
/// MVCC index-rebuild refusal, then reopen from disk and run `PRAGMA integrity_check`
/// (AC-T1.12.1, T-T1.12.1, AC-T1.8.6, T-PG.9.3, T-T1.7.1).
/// Expect: WAL-mode type changes on non-PK `UNIQUE` columns coerce existing values, rebuild the
/// `sqlite_autoindex`, enforce uniqueness (rejecting post-conversion collisions with rollback),
/// preserve inline/table-level `UNIQUE` across reopen, and pass `PRAGMA integrity_check = ok`;
/// affinity-preserving `text -> varchar(10)` succeeds in both WAL and MVCC, while MVCC
/// index-rebuilding affinity changes fail closed with the typed MVCC `ParseError`.
#[test]
fn pg_and_sqlite_alter_column_type_change_on_non_pk_unique_rebuilds_index() {
    let dir = tempfile::TempDir::new().unwrap();

    // SQLite dialect (WAL): table-level UNIQUE, inline UNIQUE, and conversion collision rollback.
    let sq_path = dir.path().join("sqlite_unique_type.db");
    let sq_path_str = sq_path.to_str().unwrap();
    {
        let (_db, conn) = open_sqlite_file(sq_path_str);

        conn.execute("CREATE TABLE ut (id INTEGER PRIMARY KEY, code TEXT, UNIQUE (code))")
            .unwrap();
        conn.execute("INSERT INTO ut VALUES (1, '10'), (2, '20')")
            .unwrap();
        conn.execute("ALTER TABLE ut ALTER COLUMN code TO code INTEGER")
            .unwrap();
        assert_eq!(
            query(&conn, "SELECT id, code, typeof(code) FROM ut ORDER BY id"),
            vec![
                vec![
                    Value::from_i64(1),
                    Value::from_i64(10),
                    Value::build_text("integer".to_string()),
                ],
                vec![
                    Value::from_i64(2),
                    Value::from_i64(20),
                    Value::build_text("integer".to_string()),
                ],
            ]
        );
        assert_unique_err(
            conn.execute("INSERT INTO ut VALUES (3, 10)").unwrap_err(),
            "ut.code",
        );

        conn.execute("CREATE TABLE ui (id INTEGER PRIMARY KEY, code TEXT UNIQUE)")
            .unwrap();
        conn.execute("INSERT INTO ui VALUES (1, '10'), (2, '20')")
            .unwrap();
        conn.execute("ALTER TABLE ui ALTER COLUMN code TO code INTEGER")
            .unwrap();
        assert_eq!(
            query(&conn, "SELECT id, code, typeof(code) FROM ui ORDER BY id"),
            vec![
                vec![
                    Value::from_i64(1),
                    Value::from_i64(10),
                    Value::build_text("integer".to_string()),
                ],
                vec![
                    Value::from_i64(2),
                    Value::from_i64(20),
                    Value::build_text("integer".to_string()),
                ],
            ]
        );
        assert_unique_err(
            conn.execute("INSERT INTO ui VALUES (3, 10)").unwrap_err(),
            "ui.code",
        );

        // Conversion collision: '1' and '01' both coerce to integer 1 -> UNIQUE failure + rollback.
        conn.execute("CREATE TABLE uc (id INTEGER PRIMARY KEY, code TEXT, UNIQUE (code))")
            .unwrap();
        conn.execute("INSERT INTO uc VALUES (1, '1'), (2, '01')")
            .unwrap();
        assert_unique_err(
            conn.execute("ALTER TABLE uc ALTER COLUMN code TO code INTEGER")
                .unwrap_err(),
            "uc.code",
        );
        assert_eq!(
            query(&conn, "SELECT id, code, typeof(code) FROM uc ORDER BY id"),
            vec![
                vec![
                    Value::from_i64(1),
                    Value::build_text("1".to_string()),
                    Value::build_text("text".to_string()),
                ],
                vec![
                    Value::from_i64(2),
                    Value::build_text("01".to_string()),
                    Value::build_text("text".to_string()),
                ],
            ]
        );
        assert_eq!(
            query(&conn, "PRAGMA integrity_check"),
            vec![vec![Value::build_text("ok".to_string())]]
        );
        conn.close().unwrap();
    }
    {
        let (_db, conn) = open_sqlite_file(sq_path_str);
        assert_eq!(
            query(&conn, "PRAGMA integrity_check"),
            vec![vec![Value::build_text("ok".to_string())]]
        );
        assert_eq!(table_indexes(&conn, "ut").len(), 1);
        assert_eq!(table_indexes(&conn, "ui").len(), 1);
        assert_eq!(table_indexes(&conn, "uc").len(), 1);
        assert_unique_err(
            conn.execute("INSERT INTO ut VALUES (3, 10)").unwrap_err(),
            "ut.code",
        );
        assert_unique_err(
            conn.execute("INSERT INTO ui VALUES (3, 20)").unwrap_err(),
            "ui.code",
        );
        assert_eq!(
            query(&conn, "SELECT id, code FROM uc ORDER BY id"),
            vec![
                vec![Value::from_i64(1), Value::build_text("1".to_string())],
                vec![Value::from_i64(2), Value::build_text("01".to_string())],
            ]
        );
        conn.close().unwrap();
    }

    // PostgreSQL dialect (WAL): table-level UNIQUE, inline UNIQUE, composite UNIQUE,
    // text -> bigint, text -> varchar(10), and conversion collision rollback.
    let pg_path = dir.path().join("pg_unique_type.db");
    let pg_path_str = pg_path.to_str().unwrap();
    {
        let (_db, conn) = open_pg_file(pg_path_str);

        conn.execute("CREATE TABLE pt_int (id bigint PRIMARY KEY, code text, UNIQUE (code))")
            .unwrap();
        conn.execute("INSERT INTO pt_int VALUES (1, '10'), (2, '20')")
            .unwrap();
        conn.execute("ALTER TABLE pt_int ALTER COLUMN code TO code bigint")
            .unwrap();
        assert_eq!(
            query(&conn, "SELECT id, code FROM pt_int ORDER BY id"),
            vec![
                vec![Value::from_i64(1), Value::from_i64(10)],
                vec![Value::from_i64(2), Value::from_i64(20)],
            ]
        );
        assert_unique_err(
            conn.execute("INSERT INTO pt_int VALUES (3, 10)")
                .unwrap_err(),
            "pt_int.code",
        );

        conn.execute("CREATE TABLE pt_vc (id bigint PRIMARY KEY, code text, UNIQUE (code))")
            .unwrap();
        conn.execute("INSERT INTO pt_vc VALUES (1, 'a'), (2, 'b')")
            .unwrap();
        conn.execute("ALTER TABLE pt_vc ALTER COLUMN code TO code varchar(10)")
            .unwrap();
        assert_unique_err(
            conn.execute("INSERT INTO pt_vc VALUES (3, 'a')")
                .unwrap_err(),
            "pt_vc.code",
        );

        conn.execute("CREATE TABLE pi_int (id bigint PRIMARY KEY, code text UNIQUE)")
            .unwrap();
        conn.execute("INSERT INTO pi_int VALUES (1, '10'), (2, '20')")
            .unwrap();
        conn.execute("ALTER TABLE pi_int ALTER COLUMN code TO code bigint")
            .unwrap();
        assert_eq!(
            query(&conn, "SELECT id, code FROM pi_int ORDER BY id"),
            vec![
                vec![Value::from_i64(1), Value::from_i64(10)],
                vec![Value::from_i64(2), Value::from_i64(20)],
            ]
        );
        assert_unique_err(
            conn.execute("INSERT INTO pi_int VALUES (3, 10)")
                .unwrap_err(),
            "pi_int.code",
        );

        conn.execute("CREATE TABLE pi_vc (id bigint PRIMARY KEY, code text UNIQUE)")
            .unwrap();
        conn.execute("INSERT INTO pi_vc VALUES (1, 'a'), (2, 'b')")
            .unwrap();
        conn.execute("ALTER TABLE pi_vc ALTER COLUMN code TO code varchar(10)")
            .unwrap();
        assert_unique_err(
            conn.execute("INSERT INTO pi_vc VALUES (3, 'a')")
                .unwrap_err(),
            "pi_vc.code",
        );

        conn.execute("CREATE TABLE pc_int (id bigint PRIMARY KEY, a text, b text, UNIQUE (a, b))")
            .unwrap();
        conn.execute("INSERT INTO pc_int VALUES (1, '10', 'x'), (2, '20', 'x')")
            .unwrap();
        conn.execute("ALTER TABLE pc_int ALTER COLUMN a TO a bigint")
            .unwrap();
        assert_unique_err(
            conn.execute("INSERT INTO pc_int VALUES (3, 10, 'x')")
                .unwrap_err(),
            "pc_int.a, pc_int.b",
        );

        // Conversion collision on both table-level and inline UNIQUE.
        conn.execute("CREATE TABLE pcoll_tbl (id bigint PRIMARY KEY, code text, UNIQUE (code))")
            .unwrap();
        conn.execute("INSERT INTO pcoll_tbl VALUES (1, '1'), (2, '01')")
            .unwrap();
        assert_unique_err(
            conn.execute("ALTER TABLE pcoll_tbl ALTER COLUMN code TO code bigint")
                .unwrap_err(),
            "pcoll_tbl.code",
        );
        assert_eq!(
            query(&conn, "SELECT id, code FROM pcoll_tbl ORDER BY id"),
            vec![
                vec![Value::from_i64(1), Value::build_text("1".to_string())],
                vec![Value::from_i64(2), Value::build_text("01".to_string())],
            ]
        );

        conn.execute("CREATE TABLE pcoll_inl (id bigint PRIMARY KEY, code text UNIQUE)")
            .unwrap();
        conn.execute("INSERT INTO pcoll_inl VALUES (1, '1'), (2, '01')")
            .unwrap();
        assert_unique_err(
            conn.execute("ALTER TABLE pcoll_inl ALTER COLUMN code TO code bigint")
                .unwrap_err(),
            "pcoll_inl.code",
        );
        assert_eq!(
            query(&conn, "SELECT id, code FROM pcoll_inl ORDER BY id"),
            vec![
                vec![Value::from_i64(1), Value::build_text("1".to_string())],
                vec![Value::from_i64(2), Value::build_text("01".to_string())],
            ]
        );
        assert_eq!(
            query(&conn, "PRAGMA integrity_check"),
            vec![vec![Value::build_text("ok".to_string())]]
        );
        conn.close().unwrap();
    }
    {
        let (_db, conn) = open_pg_file(pg_path_str);
        assert_eq!(
            query(&conn, "PRAGMA integrity_check"),
            vec![vec![Value::build_text("ok".to_string())]]
        );
        for tbl in [
            "pt_int",
            "pt_vc",
            "pi_int",
            "pi_vc",
            "pc_int",
            "pcoll_tbl",
            "pcoll_inl",
        ] {
            assert_eq!(table_indexes(&conn, tbl).len(), 1, "{tbl} autoindex count");
        }
        assert_unique_err(
            conn.execute("INSERT INTO pt_int VALUES (3, 10)")
                .unwrap_err(),
            "pt_int.code",
        );
        assert_unique_err(
            conn.execute("INSERT INTO pt_vc VALUES (3, 'a')")
                .unwrap_err(),
            "pt_vc.code",
        );
        assert_unique_err(
            conn.execute("INSERT INTO pi_int VALUES (3, 20)")
                .unwrap_err(),
            "pi_int.code",
        );
        assert_unique_err(
            conn.execute("INSERT INTO pi_vc VALUES (3, 'b')")
                .unwrap_err(),
            "pi_vc.code",
        );
        assert_unique_err(
            conn.execute("INSERT INTO pc_int VALUES (3, 20, 'x')")
                .unwrap_err(),
            "pc_int.a, pc_int.b",
        );
        conn.close().unwrap();
    }

    // PostgreSQL MVCC: affinity-preserving text -> varchar(10) succeeds; affinity-changing
    // text -> bigint fails closed with the typed MVCC index-rebuild ParseError.
    let mvcc_path = dir.path().join("pg_unique_type_mvcc.db");
    let mvcc_path_str = mvcc_path.to_str().unwrap();
    {
        let (_db, conn) = open_pg_file(mvcc_path_str);
        conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        conn.execute("CREATE TABLE pm (id bigint PRIMARY KEY, code text UNIQUE)")
            .unwrap();
        conn.execute("INSERT INTO pm VALUES (1, '10'), (2, '20')")
            .unwrap();
        conn.execute("ALTER TABLE pm ALTER COLUMN code TO code varchar(10)")
            .unwrap();
        assert_parse_err(
            conn.execute("ALTER TABLE pm ALTER COLUMN code TO code bigint")
                .unwrap_err(),
            "cannot ALTER COLUMN \"code\": rebuilding affected indexes is not supported in MVCC mode",
        );
        assert_unique_err(
            conn.execute("INSERT INTO pm VALUES (3, '10')").unwrap_err(),
            "pm.code",
        );
        conn.close().unwrap();
    }
    {
        let (_db, conn) = open_pg_file(mvcc_path_str);
        assert_eq!(
            query(&conn, "PRAGMA integrity_check"),
            vec![vec![Value::build_text("ok".to_string())]]
        );
        assert_unique_err(
            conn.execute("INSERT INTO pm VALUES (3, '10')").unwrap_err(),
            "pm.code",
        );
    }
}

/// Do: test `ALTER COLUMN` collation changes on columns covered by explicit `CREATE INDEX`,
/// `CREATE UNIQUE INDEX`, explicit-`COLLATE` index overrides, expression indexes, partial-index
/// `WHERE` clauses, indexes on dependent virtual generated columns, unrelated indexes, and
/// post-rename indexed columns across both `PostgresDialect` and `SqliteDialect` and WAL/MVCC,
/// then reopen and run `PRAGMA integrity_check`
/// (AC-T1.12.1, T-T1.12.1, AC-T1.8.6, T-PG.9.3, T-T1.7.1).
/// Expect: collation changes affecting any explicit index that inherits the column's collation
/// (or any expression, partial-index `WHERE`, or dependent generated-column index) fail closed
/// with `LimboError::ParseError` naming the column and index, leaving data and indexes intact
/// (`PRAGMA integrity_check = ok`); restating the same effective collation, altering a column
/// whose index overrides collation explicitly, or altering an unindexed column succeeds and
/// passes `PRAGMA integrity_check = ok` across reopen.
#[test]
fn pg_and_sqlite_alter_column_collation_on_explicit_indexes() {
    for use_mvcc in [false, true] {
        let mode = if use_mvcc { "mvcc" } else { "wal" };
        for is_pg in [true, false] {
            let dialect_name = if is_pg { "pg" } else { "sqlite" };
            let dir = tempfile::TempDir::new().unwrap();
            let path = dir
                .path()
                .join(format!("explicit_idx_collate_{dialect_name}_{mode}.db"));
            let path_str = path.to_str().unwrap();

            let open_conn = |p: &str| {
                let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
                let dialect: Arc<dyn Dialect> = if is_pg {
                    Arc::new(PostgresDialect::new())
                } else {
                    Arc::new(SqliteDialect)
                };
                let db = Database::open(
                    io,
                    p,
                    OpenOptions::new(dialect)
                        .db_opts(DatabaseOpts::new().with_generated_columns(true)),
                )
                .unwrap();
                let conn = db.connect(ConnectOpts::new()).unwrap();
                (db, conn)
            };
            let pk_type = if is_pg { "bigint" } else { "INTEGER" };

            {
                let (_db, conn) = open_conn(path_str);
                if use_mvcc {
                    conn.execute("PRAGMA journal_mode = mvcc").unwrap();
                }

                // 1. Explicit CREATE INDEX and CREATE UNIQUE INDEX on implicit-BINARY column.
                for (tbl, idx_sql) in [
                    ("t_idx", "CREATE INDEX ic ON t_idx(c)"),
                    ("t_uidx", "CREATE UNIQUE INDEX iuc ON t_uidx(c)"),
                ] {
                    let idx_name = if tbl == "t_idx" { "ic" } else { "iuc" };
                    conn.execute(format!(
                        "CREATE TABLE {tbl} (id {pk_type} PRIMARY KEY, c text)"
                    ))
                    .unwrap();
                    conn.execute(idx_sql).unwrap();
                    conn.execute(format!(
                        "INSERT INTO {tbl} VALUES (1, 'a'), (2, 'B'), (3, 'A'), (4, 'b')"
                    ))
                    .unwrap();

                    assert_parse_err(
                        conn.execute(format!(
                            "ALTER TABLE {tbl} ALTER COLUMN c TO c text COLLATE NOCASE"
                        ))
                        .unwrap_err(),
                        &format!(
                            "cannot alter collation of indexed column \"c\": referenced by index \"{idx_name}\""
                        ),
                    );
                    // Combined affinity + collation change must also be refused.
                    assert_parse_err(
                        conn.execute(format!(
                            "ALTER TABLE {tbl} ALTER COLUMN c TO c numeric COLLATE NOCASE"
                        ))
                        .unwrap_err(),
                        &format!(
                            "cannot alter collation of indexed column \"c\": referenced by index \"{idx_name}\""
                        ),
                    );
                    assert_eq!(
                        query(&conn, &format!("SELECT id FROM {tbl} WHERE c = 'a'")),
                        vec![vec![Value::from_i64(1)]],
                        "{dialect_name}/{mode}/{tbl}: BINARY index lookup stays intact"
                    );
                    // Restating the same effective collation (BINARY / binary / omitted) succeeds.
                    conn.execute(format!(
                        "ALTER TABLE {tbl} ALTER COLUMN c TO c text COLLATE BINARY"
                    ))
                    .unwrap();
                    conn.execute(format!(
                        "ALTER TABLE {tbl} ALTER COLUMN c TO c text COLLATE binary"
                    ))
                    .unwrap();
                    conn.execute(format!(
                        "ALTER TABLE {tbl} ALTER COLUMN c TO c text CHECK (length(c) > 0)"
                    ))
                    .unwrap();
                }

                // 2. Explicit COLLATE NOCASE column with inherited index: changing away fails;
                // restating nocase succeeds.
                conn.execute(format!(
                    "CREATE TABLE t_nc (id {pk_type} PRIMARY KEY, c text COLLATE NOCASE)"
                ))
                .unwrap();
                conn.execute("CREATE INDEX inc ON t_nc(c)").unwrap();
                conn.execute("INSERT INTO t_nc VALUES (1, 'a'), (2, 'b')")
                    .unwrap();
                for bad_sql in [
                    "ALTER TABLE t_nc ALTER COLUMN c TO c text",
                    "ALTER TABLE t_nc ALTER COLUMN c TO c text COLLATE BINARY",
                    "ALTER TABLE t_nc ALTER COLUMN c TO c text COLLATE RTRIM",
                ] {
                    assert_parse_err(
                        conn.execute(bad_sql).unwrap_err(),
                        "cannot alter collation of indexed column \"c\": referenced by index \"inc\"",
                    );
                }
                conn.execute("ALTER TABLE t_nc ALTER COLUMN c TO c text COLLATE nocase")
                    .unwrap();

                // 3. Explicit COLLATE BINARY column with inherited index: changing to NOCASE fails.
                conn.execute(format!(
                    "CREATE TABLE t_bin (id {pk_type} PRIMARY KEY, c text COLLATE BINARY)"
                ))
                .unwrap();
                conn.execute("CREATE UNIQUE INDEX ibin ON t_bin(c)")
                    .unwrap();
                conn.execute("INSERT INTO t_bin VALUES (1, 'a'), (2, 'A')")
                    .unwrap();
                assert_parse_err(
                    conn.execute("ALTER TABLE t_bin ALTER COLUMN c TO c text COLLATE NOCASE")
                        .unwrap_err(),
                    "cannot alter collation of indexed column \"c\": referenced by index \"ibin\"",
                );

                // 4. Explicit COLLATE override on index column is unaffected by table column collation change.
                conn.execute(format!(
                    "CREATE TABLE t_ovr (id {pk_type} PRIMARY KEY, c text)"
                ))
                .unwrap();
                conn.execute("CREATE UNIQUE INDEX ic_ovr ON t_ovr(c COLLATE BINARY)")
                    .unwrap();
                conn.execute("INSERT INTO t_ovr VALUES (1, 'a'), (2, 'B'), (3, 'A'), (4, 'b')")
                    .unwrap();
                conn.execute("ALTER TABLE t_ovr ALTER COLUMN c TO c text COLLATE NOCASE")
                    .unwrap();
                assert_eq!(
                    query(&conn, "SELECT id FROM t_ovr WHERE c = 'a' ORDER BY id"),
                    vec![vec![Value::from_i64(1)], vec![Value::from_i64(3)]],
                    "{dialect_name}/{mode}: NOCASE column lookup after override-index ALTER"
                );
                assert_eq!(
                    query(
                        &conn,
                        "SELECT id FROM t_ovr WHERE c COLLATE BINARY = 'a' ORDER BY id"
                    ),
                    vec![vec![Value::from_i64(1)]],
                    "{dialect_name}/{mode}: explicit BINARY index still matches only 'a'"
                );

                conn.execute(format!(
                    "CREATE TABLE t_ovr_nc (id {pk_type} PRIMARY KEY, c text COLLATE NOCASE)"
                ))
                .unwrap();
                conn.execute("CREATE INDEX inc_ovr ON t_ovr_nc(c COLLATE BINARY)")
                    .unwrap();
                conn.execute("INSERT INTO t_ovr_nc VALUES (1, 'a'), (2, 'A')")
                    .unwrap();
                conn.execute("ALTER TABLE t_ovr_nc ALTER COLUMN c TO c text COLLATE RTRIM")
                    .unwrap();

                // Explicit COLLATE NOCASE override on implicit-BINARY column also stays unaffected.
                conn.execute(format!(
                    "CREATE TABLE t_ovr_to_nc (id {pk_type} PRIMARY KEY, c text)"
                ))
                .unwrap();
                conn.execute("CREATE INDEX ic_ovr_nc ON t_ovr_to_nc(c COLLATE NOCASE)")
                    .unwrap();
                conn.execute("INSERT INTO t_ovr_to_nc VALUES (1, 'a'), (2, 'A')")
                    .unwrap();
                conn.execute("ALTER TABLE t_ovr_to_nc ALTER COLUMN c TO c text COLLATE NOCASE")
                    .unwrap();

                // Composite explicit index where c is a non-leading column fails closed.
                conn.execute(format!(
                    "CREATE TABLE t_comp_idx (id {pk_type} PRIMARY KEY, v text, c text)"
                ))
                .unwrap();
                conn.execute("CREATE INDEX icomp ON t_comp_idx(v, c)")
                    .unwrap();
                conn.execute("INSERT INTO t_comp_idx VALUES (1, 'x', 'a'), (2, 'x', 'A')")
                    .unwrap();
                assert_parse_err(
                    conn.execute("ALTER TABLE t_comp_idx ALTER COLUMN c TO c text COLLATE NOCASE")
                        .unwrap_err(),
                    "cannot alter collation of indexed column \"c\": referenced by index \"icomp\"",
                );

                // 5. Expression index referencing c fails closed.
                conn.execute(format!(
                    "CREATE TABLE t_expr (id {pk_type} PRIMARY KEY, c text)"
                ))
                .unwrap();
                conn.execute("CREATE INDEX ie ON t_expr((c = 'a'))")
                    .unwrap();
                conn.execute("INSERT INTO t_expr VALUES (1, 'a'), (2, 'A')")
                    .unwrap();
                assert_parse_err(
                    conn.execute("ALTER TABLE t_expr ALTER COLUMN c TO c text COLLATE NOCASE")
                        .unwrap_err(),
                    "cannot alter collation of indexed column \"c\": referenced by index \"ie\"",
                );

                // 6. Partial index WHERE clause referencing c fails closed.
                conn.execute(format!(
                    "CREATE TABLE t_part (id {pk_type} PRIMARY KEY, c text, v text)"
                ))
                .unwrap();
                conn.execute("CREATE INDEX ip ON t_part(v) WHERE c = 'a'")
                    .unwrap();
                conn.execute("INSERT INTO t_part VALUES (1, 'a', 'x'), (2, 'A', 'y')")
                    .unwrap();
                assert_parse_err(
                    conn.execute("ALTER TABLE t_part ALTER COLUMN c TO c text COLLATE NOCASE")
                        .unwrap_err(),
                    "cannot alter collation of indexed column \"c\": referenced by index \"ip\"",
                );

                // 7. Index on a dependent virtual generated column fails closed.
                conn.execute(format!(
                    "CREATE TABLE t_gen (id {pk_type} PRIMARY KEY, c text, g {pk_type} GENERATED ALWAYS AS (c = 'a') VIRTUAL)"
                ))
                .unwrap();
                conn.execute("CREATE INDEX ig ON t_gen(g)").unwrap();
                conn.execute("INSERT INTO t_gen (id, c) VALUES (1, 'a'), (2, 'A')")
                    .unwrap();
                assert_parse_err(
                    conn.execute("ALTER TABLE t_gen ALTER COLUMN c TO c text COLLATE NOCASE")
                        .unwrap_err(),
                    "cannot alter collation of indexed column \"c\": referenced by index \"ig\"",
                );

                // 8. Unrelated index on another column does not block altering c's collation.
                conn.execute(format!(
                    "CREATE TABLE t_other (id {pk_type} PRIMARY KEY, c text, v text)"
                ))
                .unwrap();
                conn.execute("CREATE INDEX iv ON t_other(v)").unwrap();
                conn.execute("INSERT INTO t_other VALUES (1, 'a', 'x'), (2, 'A', 'y')")
                    .unwrap();
                conn.execute("ALTER TABLE t_other ALTER COLUMN c TO c text COLLATE NOCASE")
                    .unwrap();

                // 9. Renaming an explicitly indexed column preserves the collation guard.
                conn.execute(format!(
                    "CREATE TABLE t_ren (id {pk_type} PRIMARY KEY, c text)"
                ))
                .unwrap();
                conn.execute("CREATE INDEX iren ON t_ren(c)").unwrap();
                conn.execute("INSERT INTO t_ren VALUES (1, 'a'), (2, 'A')")
                    .unwrap();
                conn.execute("ALTER TABLE t_ren RENAME COLUMN c TO c2")
                    .unwrap();
                assert_parse_err(
                    conn.execute("ALTER TABLE t_ren ALTER COLUMN c2 TO c2 text COLLATE NOCASE")
                        .unwrap_err(),
                    "cannot alter collation of indexed column \"c2\": referenced by index \"iren\"",
                );

                assert_eq!(
                    query(&conn, "PRAGMA integrity_check"),
                    vec![vec![Value::build_text("ok".to_string())]]
                );
                conn.close().unwrap();
            }

            // Reopen from disk and verify integrity and post-reopen behavior.
            let (_db, conn) = open_conn(path_str);
            assert_eq!(
                query(&conn, "PRAGMA integrity_check"),
                vec![vec![Value::build_text("ok".to_string())]],
                "{dialect_name}/{mode}: PRAGMA integrity_check after reopen"
            );
            assert_eq!(
                query(&conn, "SELECT id FROM t_idx WHERE c = 'a' ORDER BY id"),
                vec![vec![Value::from_i64(1)]]
            );
            assert_eq!(
                query(&conn, "SELECT id FROM t_uidx WHERE c = 'a' ORDER BY id"),
                vec![vec![Value::from_i64(1)]]
            );
            assert_eq!(
                query(&conn, "SELECT id FROM t_ovr WHERE c = 'a' ORDER BY id"),
                vec![vec![Value::from_i64(1)], vec![Value::from_i64(3)]]
            );
            assert_eq!(
                query(
                    &conn,
                    "SELECT id FROM t_ovr WHERE c COLLATE BINARY = 'a' ORDER BY id"
                ),
                vec![vec![Value::from_i64(1)]]
            );
            assert_eq!(
                query(&conn, "SELECT id FROM t_other WHERE c = 'a' ORDER BY id"),
                vec![vec![Value::from_i64(1)], vec![Value::from_i64(2)]]
            );
        }
    }
}
