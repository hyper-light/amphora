//! Comprehensive ACID, fast-path, fallback, and multi-dialect conformance suite for the
//! synchronous sorted-batch bulk-insert engine (`crates/engine/storage/bulk_insert.rs`, `W4-B2`,
//! `T-T1.7.1`, `AC-T1.8.6`, `T-T1.3.2`, `T-PG.9.3`).

use amphora_engine::{
    BulkInsertOpts, ConnectOpts, Connection, Database, DatabaseOpts, Dialect, FkCheckMode,
    LimboError, Numeric, OpenOptions, PlatformIO, PostgresDialect, SqliteDialect, Value, IO,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use tempfile::TempDir;

#[derive(Debug, Clone, Copy)]
enum DialectKind {
    Sqlite,
    Postgres,
}

#[derive(Debug, Clone, Copy)]
enum StorageMode {
    Wal,
    PagerMvcc,
    Versioned,
}

const DIALECTS: [DialectKind; 2] = [DialectKind::Sqlite, DialectKind::Postgres];
const STORAGE_MODES: [StorageMode; 3] = [
    StorageMode::Wal,
    StorageMode::PagerMvcc,
    StorageMode::Versioned,
];

struct TestDb {
    dir: TempDir,
    db_path: String,
    dialect: DialectKind,
    mode: StorageMode,
    _db: Arc<Database>,
    conn: Arc<Connection>,
}

fn default_db_opts() -> DatabaseOpts {
    DatabaseOpts::new()
        .with_without_rowid(true)
        .with_generated_columns(true)
}

fn open_db(dialect: DialectKind, mode: StorageMode) -> TestDb {
    let dir = TempDir::new().unwrap();
    let db_path = dir
        .path()
        .join("bulk_acid.db")
        .to_str()
        .unwrap()
        .to_string();
    let (db, conn) = open_existing(&db_path, dialect, mode, true);
    TestDb {
        dir,
        db_path,
        dialect,
        mode,
        _db: db,
        conn,
    }
}

fn open_existing(
    db_path: &str,
    dialect: DialectKind,
    mode: StorageMode,
    init_journal: bool,
) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let d: Arc<dyn Dialect> = match dialect {
        DialectKind::Sqlite => Arc::new(SqliteDialect),
        DialectKind::Postgres => Arc::new(PostgresDialect::new()),
    };
    let open_opts = OpenOptions::new(d).db_opts(default_db_opts());
    let db = Database::open(io, db_path, open_opts).unwrap();
    let connect_opts = match mode {
        StorageMode::Wal | StorageMode::PagerMvcc => ConnectOpts::new(),
        StorageMode::Versioned => ConnectOpts::new().with_versioned_storage(),
    };
    let conn = db.connect(connect_opts).unwrap();
    if init_journal && matches!(mode, StorageMode::PagerMvcc) {
        conn.execute("PRAGMA journal_mode = mvcc").unwrap();
    }
    (db, conn)
}

fn query(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

fn scalar_i64(conn: &Arc<Connection>, sql: &str) -> i64 {
    let rows = query(conn, sql);
    assert_eq!(rows.len(), 1, "expected 1 row for `{sql}`, got {rows:?}");
    match &rows[0][0] {
        Value::Numeric(Numeric::Integer(v)) => *v,
        other => panic!("expected integer for `{sql}`, got {other:?}"),
    }
}

fn int(v: i64) -> Value {
    Value::from_i64(v)
}

fn float(v: f64) -> Value {
    Value::from_f64(v)
}

fn text(s: impl Into<String>) -> Value {
    Value::from_text(s.into())
}

fn assert_value_typed_eq(actual: &Value, expected: &Value, ctx: &str) {
    match (actual, expected) {
        (Value::Null, Value::Null) => {}
        (Value::Numeric(Numeric::Integer(a)), Value::Numeric(Numeric::Integer(b))) => {
            assert_eq!(a, b, "{ctx}: integer mismatch");
        }
        (Value::Numeric(Numeric::Float(a)), Value::Numeric(Numeric::Float(b))) => {
            assert_eq!(
                f64::from(*a).to_bits(),
                f64::from(*b).to_bits(),
                "{ctx}: float mismatch"
            );
        }
        (Value::Text(a), Value::Text(b)) => {
            assert_eq!(a.as_str(), b.as_str(), "{ctx}: text mismatch");
        }
        (Value::Blob(a), Value::Blob(b)) => {
            assert_eq!(a.as_slice(), b.as_slice(), "{ctx}: blob mismatch");
        }
        _ => panic!("{ctx}: storage class mismatch: actual={actual:?} vs expected={expected:?}"),
    }
}

fn assert_rows_typed(actual: &[Vec<Value>], expected: &[Vec<Value>], ctx: &str) {
    assert_eq!(actual.len(), expected.len(), "{ctx}: row count mismatch");
    for (r, (got, want)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(
            got.len(),
            want.len(),
            "{ctx} row {r}: column count mismatch"
        );
        for (c, (gv, wv)) in got.iter().zip(want.iter()).enumerate() {
            assert_value_typed_eq(gv, wv, &format!("{ctx} row {r} col {c}"));
        }
    }
}

fn assert_integrity_ok(conn: &Arc<Connection>, ctx: &str) {
    assert_rows_typed(
        &query(conn, "PRAGMA integrity_check"),
        &[vec![text("ok")]],
        &format!("{ctx}: PRAGMA integrity_check"),
    );
}

fn explain_has_bulk_insert(conn: &Arc<Connection>, sql: &str) -> bool {
    query(conn, &format!("EXPLAIN {sql}"))
        .into_iter()
        .any(|row| matches!(row.get(1), Some(Value::Text(op)) if op.as_str() == "BulkInsert"))
}

fn assert_unique_err(err: LimboError, expected_target: &str, ctx: &str) {
    assert_eq!(err.sqlite_result_code(), 19, "{ctx}: {err:?}");
    match err {
        LimboError::Constraint(msg) => {
            assert_eq!(
                msg,
                format!("UNIQUE constraint failed: {expected_target}"),
                "{ctx}: unexpected UNIQUE message"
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
                "{ctx}: unexpected NOT NULL message"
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
                "{ctx}: expected CHECK containing `{expected_substr}`, got `{msg}`"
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

/// Deterministic dataset of `n` unsorted rows across 3 secondary indexes (bijections via coprime
/// strides) plus a pure-Rust reference oracle.
struct UnsortedBatchFixture {
    rows: Vec<Vec<Value>>,
    sql_tuples: String,
    last_arrival_id: i64,
    by_id: BTreeMap<i64, (i64, String, i64, i64, String)>,
    by_u1: BTreeMap<i64, (i64, String)>,
    by_u2_lower: BTreeMap<String, (i64, String)>,
    grp_sums: BTreeMap<i64, (i64, i64)>,
}

fn build_unsorted_fixture(n: i64, id_offset: i64, prefix: &str) -> UnsortedBatchFixture {
    const GROUPS: i64 = 25;
    // Choose strides coprime with both 500, 1000, and 2000 (odd and not divisible by 5).
    const STRIDE_ID: i64 = 197;
    const STRIDE_U1: i64 = 313;
    const STRIDE_U2: i64 = 409;

    let mut rows = Vec::with_capacity(usize::try_from(n).unwrap());
    let mut tuples = Vec::with_capacity(usize::try_from(n).unwrap());
    let mut by_id = BTreeMap::new();
    let mut by_u1 = BTreeMap::new();
    let mut by_u2_lower = BTreeMap::new();
    let mut grp_sums = BTreeMap::new();
    let mut last_arrival_id = 0_i64;

    for i in 0..n {
        let id = id_offset + ((i * STRIDE_ID + 73) % n) + 1;
        let u1 = id_offset * 10 + ((i * STRIDE_U1 + 19) % n) + 1;
        let u2_idx = (i * STRIDE_U2 + 11) % n;
        let u2 = if i % 2 == 0 {
            format!("{prefix}-{u2_idx:04}")
        } else {
            format!("{}-{u2_idx:04}", prefix.to_ascii_uppercase())
        };
        let grp = i % GROUPS;
        let score = (i * 37) % 1001;
        let payload = format!("p-{prefix}-{i}");
        last_arrival_id = id;

        tuples.push(format!("({id}, {u1}, '{u2}', {grp}, {score}, '{payload}')"));
        rows.push(vec![
            int(id),
            int(u1),
            text(u2.clone()),
            int(grp),
            int(score),
            text(payload.clone()),
        ]);
        by_id.insert(id, (u1, u2.clone(), grp, score, payload.clone()));
        by_u1.insert(u1, (id, payload.clone()));
        by_u2_lower.insert(u2.to_ascii_lowercase(), (id, payload));
        let entry = grp_sums.entry(grp).or_insert((0, 0));
        entry.0 += 1;
        entry.1 += id;
    }

    assert_eq!(by_id.len(), usize::try_from(n).unwrap());
    assert_eq!(by_u1.len(), usize::try_from(n).unwrap());
    assert_eq!(by_u2_lower.len(), usize::try_from(n).unwrap());

    UnsortedBatchFixture {
        rows,
        sql_tuples: tuples.join(", "),
        last_arrival_id,
        by_id,
        by_u1,
        by_u2_lower,
        grp_sums,
    }
}

/// Do: run large unsorted SQL multi-row `INSERT ... VALUES` (500–2,000 rows across 3 secondary
/// indexes including `COLLATE NOCASE` + `DESC` + composite non-unique index + `CHECK`) and
/// prepared bound-parameter re-execution across SQLite 3.54.1 and PostgreSQL 19 dialects and WAL,
/// Pager MVCC, and Versioned storage.
/// Expect: `EXPLAIN` emits `BulkInsert`, `conn.bulk_insert_fast_path_runs()` increments on every
/// batch, rows/indexes match independent oracle byte-for-byte, `last_insert_rowid()` equals the
/// last arrival row (never max PK), `changes()`/`total_changes()` match, and `integrity_check` is
/// `ok` (`T-T1.7.1`, `AC-T1.8.6`, `T-T1.3.2`, `T-PG.9.3`).
#[test]
fn sql_bulk_insert_unsorted_multi_index_all_modes_and_dialects() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let n = match mode {
                StorageMode::Wal => 2000,
                StorageMode::Versioned => 1000,
                StorageMode::PagerMvcc => 500,
            };
            let ctx = format!("{dialect:?}/{mode:?}/n={n}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;

            conn.execute(
                "CREATE TABLE items(\
                    id INTEGER PRIMARY KEY, \
                    u1 INTEGER UNIQUE, \
                    u2 TEXT COLLATE NOCASE UNIQUE, \
                    grp INTEGER CHECK (grp >= 0), \
                    score INTEGER CHECK (score >= 0 AND score <= 1000), \
                    payload TEXT\
                 )",
            )
            .unwrap();
            conn.execute("CREATE INDEX idx_items_grp_score ON items(grp, score DESC)")
                .unwrap();

            // Seed 1 row so changes() != total_changes().
            conn.execute("INSERT INTO items VALUES (999999, 9999999, 'seed', 99, 100, 'seed')")
                .unwrap();
            let total_before = conn.total_changes();
            assert_eq!(conn.changes(), 1, "{ctx}: seed insert changes()");

            let fixture = build_unsorted_fixture(n, 0, "k");
            let sql = format!("INSERT INTO items VALUES {}", fixture.sql_tuples);
            assert!(
                explain_has_bulk_insert(conn, &sql),
                "{ctx}: EXPLAIN must show BulkInsert"
            );

            let runs_before = conn.bulk_insert_fast_path_runs();
            conn.execute(&sql).unwrap();
            assert_eq!(
                conn.bulk_insert_fast_path_runs(),
                runs_before + 1,
                "{ctx}: fast-path counter must increment by 1"
            );

            assert_eq!(conn.changes(), n, "{ctx}: conn.changes()");
            assert_eq!(
                scalar_i64(conn, "SELECT changes()"),
                n,
                "{ctx}: SQL changes()"
            );
            assert_eq!(
                conn.total_changes(),
                total_before + n,
                "{ctx}: conn.total_changes()"
            );
            assert_eq!(
                scalar_i64(conn, "SELECT total_changes()"),
                total_before + n,
                "{ctx}: SQL total_changes()"
            );
            assert_eq!(
                conn.last_insert_rowid(),
                fixture.last_arrival_id,
                "{ctx}: last_insert_rowid() must equal last arrival row"
            );
            assert_eq!(
                scalar_i64(conn, "SELECT last_insert_rowid()"),
                fixture.last_arrival_id,
                "{ctx}: SQL last_insert_rowid()"
            );

            let want_all: Vec<Vec<Value>> = fixture
                .by_id
                .iter()
                .map(|(id, (u1, u2, grp, score, payload))| {
                    vec![
                        int(*id),
                        int(*u1),
                        text(u2.clone()),
                        int(*grp),
                        int(*score),
                        text(payload.clone()),
                    ]
                })
                .collect();
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id, u1, u2, grp, score, payload FROM items WHERE id <= 2000 ORDER BY id",
                ),
                &want_all,
                &format!("{ctx}: full PK scan"),
            );

            let want_u1: Vec<Vec<Value>> = fixture
                .by_u1
                .iter()
                .map(|(u1, (id, payload))| vec![int(*u1), int(*id), text(payload.clone())])
                .collect();
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT u1, id, payload FROM items WHERE u1 < 9999999 ORDER BY u1",
                ),
                &want_u1,
                &format!("{ctx}: u1 unique index scan"),
            );

            for probe_idx in [0_i64, n / 2, n - 1] {
                let probe_key = format!("k-{probe_idx:04}");
                let (want_id, want_payload) = &fixture.by_u2_lower[&probe_key];
                assert_rows_typed(
                    &query(
                        conn,
                        &format!("SELECT id, payload FROM items WHERE u2 = '{probe_key}'"),
                    ),
                    &[vec![int(*want_id), text(want_payload.clone())]],
                    &format!("{ctx}: COLLATE NOCASE u2 lookup {probe_key}"),
                );
            }

            for (grp, (want_cnt, want_sum)) in &fixture.grp_sums {
                assert_rows_typed(
                    &query(
                        conn,
                        &format!("SELECT count(*), sum(id) FROM items WHERE grp = {grp}"),
                    ),
                    &[vec![int(*want_cnt), int(*want_sum)]],
                    &format!("{ctx}: composite grp={grp}"),
                );
            }

            // Prepared bound-parameter multi-row INSERT executed twice with different bindings.
            let param_sql = "INSERT INTO items VALUES (?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?)";
            assert!(
                explain_has_bulk_insert(conn, param_sql),
                "{ctx}: parameterized multi-row VALUES must use BulkInsert"
            );
            let mut stmt = conn.prepare(param_sql).unwrap();
            let before_param_runs = conn.bulk_insert_fast_path_runs();
            for wave in 0_i64..2 {
                stmt.reset().unwrap();
                let base_id = 500_000 + wave * 10;
                // Deliberately reversed PK order inside each 2-row wave.
                let vals = [
                    int(base_id + 2),
                    int(base_id + 200),
                    text(format!("param-{wave}-b")),
                    int(5),
                    int(700),
                    text("pb"),
                    int(base_id + 1),
                    int(base_id + 100),
                    text(format!("param-{wave}-a")),
                    int(5),
                    int(300),
                    text("pa"),
                ];
                for (i, v) in vals.into_iter().enumerate() {
                    stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                        .unwrap();
                }
                stmt.run_ignore_rows().unwrap();
                assert_eq!(conn.changes(), 2, "{ctx} wave {wave}");
                assert_eq!(
                    conn.last_insert_rowid(),
                    base_id + 1,
                    "{ctx} wave {wave}: last arrival row"
                );
            }
            assert_eq!(
                conn.bulk_insert_fast_path_runs(),
                before_param_runs + 2,
                "{ctx}: prepared BulkInsert must reuse cleanly across resets"
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Do: inspect `EXPLAIN` and `bulk_insert_fast_path_runs()` across eligible multi-row `INSERT`s
/// and every ineligible statement/schema class.
/// Expect: eligible shapes emit `BulkInsert` and increment the counter; every ineligible shape
/// fails closed (zero `BulkInsert` opcodes, counter unchanged) while preserving exact SQL results.
#[test]
fn sql_bulk_insert_fail_closed_guard_verification() {
    for dialect in DIALECTS {
        let ctx = format!("{dialect:?}");
        let db = open_db(dialect, StorageMode::Wal);
        let conn = &db.conn;
        conn.execute("PRAGMA foreign_keys = ON").unwrap();

        // Eligible base table with CHECK + UNIQUE + non-unique index.
        conn.execute(
            "CREATE TABLE ok_t(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, c INTEGER NOT NULL CHECK (c > 0))",
        )
        .unwrap();
        conn.execute("CREATE INDEX idx_ok_c ON ok_t(c)").unwrap();
        assert!(
            explain_has_bulk_insert(conn, "INSERT INTO ok_t VALUES (2, 20, 1), (1, 10, 2)"),
            "{ctx}: plain multi-row INSERT must take BulkInsert"
        );
        assert!(
            explain_has_bulk_insert(
                conn,
                "INSERT OR ABORT INTO ok_t VALUES (2, 20, 1), (1, 10, 2)"
            ),
            "{ctx}: explicit OR ABORT must take BulkInsert"
        );
        // Single-row INSERT does not use BulkInsert.
        assert!(
            !explain_has_bulk_insert(conn, "INSERT INTO ok_t VALUES (1, 10, 1)"),
            "{ctx}: single-row INSERT must stay on regular path"
        );
        // Non-ABORT conflict overrides fail closed.
        if matches!(dialect, DialectKind::Sqlite) {
            for kw in ["IGNORE", "REPLACE", "FAIL", "ROLLBACK"] {
                let sql = format!("INSERT OR {kw} INTO ok_t VALUES (2, 20, 1), (1, 10, 2)");
                assert!(
                    !explain_has_bulk_insert(conn, &sql),
                    "{ctx}: OR {kw} must fail closed"
                );
            }
        }
        // UPSERT and RETURNING fail closed.
        assert!(
            !explain_has_bulk_insert(
                conn,
                "INSERT INTO ok_t VALUES (2, 20, 1), (1, 10, 2) ON CONFLICT DO NOTHING"
            ),
            "{ctx}: UPSERT must fail closed"
        );
        assert!(
            !explain_has_bulk_insert(
                conn,
                "INSERT INTO ok_t VALUES (2, 20, 1), (1, 10, 2) RETURNING id"
            ),
            "{ctx}: RETURNING must fail closed"
        );

        // Non-self-referencing child FK IS eligible; self-referencing FK fails closed.
        conn.execute("CREATE TABLE parent_p(id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute(
            "CREATE TABLE child_c(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent_p(id))",
        )
        .unwrap();
        assert!(
            explain_has_bulk_insert(conn, "INSERT INTO child_c VALUES (2, 1), (1, 1)"),
            "{ctx}: non-self-ref child FK must take BulkInsert"
        );
        assert!(
            !explain_has_bulk_insert(conn, "INSERT INTO parent_p VALUES (2), (1)"),
            "{ctx}: parent table referenced by child FK must fail closed"
        );
        conn.execute(
            "CREATE TABLE self_fk(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES self_fk(id))",
        )
        .unwrap();
        assert!(
            !explain_has_bulk_insert(conn, "INSERT INTO self_fk VALUES (2, 1), (1, NULL)"),
            "{ctx}: self-referencing FK must fail closed"
        );

        // Triggers fail closed.
        conn.execute("CREATE TABLE trig_t(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();
        conn.execute("CREATE TABLE trig_log(x TEXT)").unwrap();
        conn.execute("CREATE TRIGGER tr_ins AFTER INSERT ON trig_t BEGIN INSERT INTO trig_log VALUES (NEW.x); END")
            .unwrap();
        assert!(
            !explain_has_bulk_insert(conn, "INSERT INTO trig_t VALUES (1, 'a'), (2, 'b')"),
            "{ctx}: triggered table must fail closed"
        );

        // Partial and expression indexes fail closed.
        conn.execute("CREATE TABLE part_t(id INTEGER PRIMARY KEY, x INTEGER)")
            .unwrap();
        conn.execute("CREATE INDEX idx_part ON part_t(x) WHERE x > 0")
            .unwrap();
        assert!(
            !explain_has_bulk_insert(conn, "INSERT INTO part_t VALUES (1, 1), (2, -1)"),
            "{ctx}: partial index must fail closed"
        );
        conn.execute("CREATE TABLE expr_t(id INTEGER PRIMARY KEY, x TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX idx_expr ON expr_t(lower(x))")
            .unwrap();
        assert!(
            !explain_has_bulk_insert(conn, "INSERT INTO expr_t VALUES (1, 'A'), (2, 'B')"),
            "{ctx}: expression index must fail closed"
        );

        // Volatile defaults and expressions fail closed.
        conn.execute("CREATE SEQUENCE s_guard START WITH 1")
            .unwrap();
        conn.execute(
            "CREATE TABLE vol_def(id INTEGER PRIMARY KEY, sv INTEGER DEFAULT (nextval('s_guard')))",
        )
        .unwrap();
        assert!(
            !explain_has_bulk_insert(conn, "INSERT INTO vol_def(id) VALUES (2), (1)"),
            "{ctx}: volatile DEFAULT(nextval) must fail closed"
        );
        assert!(
            !explain_has_bulk_insert(
                conn,
                "INSERT INTO ok_t VALUES (1, 10, nextval('s_guard')), (2, 20, nextval('s_guard'))"
            ),
            "{ctx}: inline nextval() must fail closed"
        );
        conn.execute(
            "CREATE TABLE vol_ts(id INTEGER PRIMARY KEY, ts TEXT DEFAULT CURRENT_TIMESTAMP)",
        )
        .unwrap();
        assert!(
            !explain_has_bulk_insert(conn, "INSERT INTO vol_ts(id) VALUES (1), (2)"),
            "{ctx}: DEFAULT CURRENT_TIMESTAMP must fail closed"
        );

        // Complex CHECK using SQL function fails closed cleanly.
        conn.execute("CREATE TABLE fn_chk(id INTEGER PRIMARY KEY, x TEXT CHECK (length(x) > 0))")
            .unwrap();
        assert!(
            !explain_has_bulk_insert(conn, "INSERT INTO fn_chk VALUES (1, 'a'), (2, 'b')"),
            "{ctx}: function-based CHECK must fail closed"
        );

        // SQLite-specific ineligible table features.
        if matches!(dialect, DialectKind::Sqlite) {
            conn.execute("CREATE TABLE wr(k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID")
                .unwrap();
            assert!(!explain_has_bulk_insert(
                conn,
                "INSERT INTO wr VALUES ('b', 1), ('a', 2)"
            ));
            conn.execute("CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, x TEXT)")
                .unwrap();
            assert!(!explain_has_bulk_insert(
                conn,
                "INSERT INTO ai(x) VALUES ('a'), ('b')"
            ));
            conn.execute("CREATE TABLE st(id INTEGER PRIMARY KEY, x INT) STRICT")
                .unwrap();
            assert!(!explain_has_bulk_insert(
                conn,
                "INSERT INTO st VALUES (1, 10), (2, 20)"
            ));
            conn.execute(
                "CREATE TABLE gc(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x * 2) VIRTUAL)",
            )
            .unwrap();
            assert!(!explain_has_bulk_insert(
                conn,
                "INSERT INTO gc(id, x) VALUES (1, 10), (2, 20)"
            ));
            // Mixed explicit + NULL rowids under SQLite WAL take BulkInsert.
            conn.execute("CREATE TABLE mix_rid(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            assert!(
                explain_has_bulk_insert(
                    conn,
                    "INSERT INTO mix_rid(id, x) VALUES (NULL, 'a'), (100, 'b'), (NULL, 'c')"
                ),
                "SQLite WAL mixed explicit+NULL rowids must take BulkInsert"
            );
        }
        assert_integrity_ok(conn, &ctx);
    }
}

/// Do: exercise `Connection::bulk_insert_rows` directly on eligible tables (1,000 unsorted rows
/// with 3 secondary indexes, reordered column lists, default columns, nullable `UNIQUE` keys,
/// affinity coercion, PG `INTEGER PRIMARY KEY` NULL rejection, empty batch, and disk reopen
/// durability) across SQLite 3.54.1 and PostgreSQL 19 dialects and WAL, MVCC, and Versioned.
/// Expect: `outcome.used_fast_path == true`, exact typed rows/indexes/counters, reopen durability,
/// and `PRAGMA integrity_check == ok`.
#[test]
fn api_bulk_insert_rows_fast_path_all_modes_and_reopen_durability() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let n = match mode {
                StorageMode::PagerMvcc => 500,
                StorageMode::Wal | StorageMode::Versioned => 1000,
            };
            let ctx = format!("{dialect:?}/{mode:?}/n={n}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;

            conn.execute(
                "CREATE TABLE items(\
                    id INTEGER PRIMARY KEY, \
                    u1 INTEGER UNIQUE, \
                    u2 TEXT COLLATE NOCASE UNIQUE, \
                    grp INTEGER CHECK (grp >= 0), \
                    score INTEGER CHECK (score >= 0 AND score <= 1000), \
                    payload TEXT DEFAULT 'def'\
                 )",
            )
            .unwrap();
            conn.execute("CREATE INDEX idx_items_grp_score ON items(grp, score DESC)")
                .unwrap();

            // Empty batch returns 0 rows and reports fast-path eligibility.
            let empty: &[Vec<Value>] = &[];
            let empty_out = conn
                .bulk_insert_rows("items", None, empty, BulkInsertOpts::default())
                .unwrap();
            assert_eq!(empty_out.rows_inserted, 0, "{ctx}");
            assert_eq!(empty_out.last_insert_rowid, None, "{ctx}");
            assert!(empty_out.used_fast_path, "{ctx}");

            // Unsorted batch via &[Vec<Value>].
            let fixture = build_unsorted_fixture(n, 0, "api");
            let runs_before = conn.bulk_insert_fast_path_runs();
            let out = conn
                .bulk_insert_rows("items", None, &fixture.rows, BulkInsertOpts::default())
                .unwrap();
            assert!(out.used_fast_path, "{ctx}");
            assert_eq!(out.rows_inserted, u64::try_from(n).unwrap(), "{ctx}");
            assert_eq!(
                out.last_insert_rowid,
                Some(fixture.last_arrival_id),
                "{ctx}"
            );
            assert_eq!(conn.changes(), n, "{ctx}");
            assert_eq!(conn.last_insert_rowid(), fixture.last_arrival_id, "{ctx}");
            assert_eq!(conn.bulk_insert_fast_path_runs(), runs_before + 1, "{ctx}");

            // Reordered explicit columns omitting `payload` (uses constant DEFAULT 'def'),
            // plus nullable UNIQUE values (multiple NULLs allowed!) and affinity coercion.
            let extra_row_0 = [int(50_002), text("500020"), Value::Null, int(3), int(50)];
            let extra_row_1 = [int(50_001), Value::Null, Value::Null, int(4), int(60)];
            let extra_rows: [&[Value]; 2] = [&extra_row_0, &extra_row_1];
            let extra_out = conn
                .bulk_insert_rows(
                    "items",
                    Some(&["id", "u1", "u2", "grp", "score"]),
                    &extra_rows,
                    BulkInsertOpts::default(),
                )
                .unwrap();
            assert!(extra_out.used_fast_path, "{ctx}");
            assert_eq!(extra_out.rows_inserted, 2, "{ctx}");
            assert_eq!(extra_out.last_insert_rowid, Some(50_001), "{ctx}");
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id, u1, u2, grp, score, payload FROM items WHERE id >= 50000 ORDER BY id",
                ),
                &[
                    vec![int(50_001), Value::Null, Value::Null, int(4), int(60), text("def")],
                    vec![int(50_002), int(500020), Value::Null, int(3), int(50), text("def")],
                ],
                &format!("{ctx}: reordered cols + affinity + nullable UNIQUE + constant DEFAULT"),
            );

            // COLLATE NOCASE duplicate must be rejected and leave row count unchanged.
            let nocase_dup = vec![vec![
                int(60_001),
                int(600_001),
                text("API-0000"),
                int(1),
                int(10),
                text("dup"),
            ]];
            let err = conn
                .bulk_insert_rows("items", None, &nocase_dup, BulkInsertOpts::default())
                .unwrap_err();
            assert_unique_err(err, "items.u2", &format!("{ctx}: NOCASE duplicate"));

            // PG dialect INTEGER PRIMARY KEY rejects NULL with NOT NULL constraint error.
            if matches!(dialect, DialectKind::Postgres) {
                let pg_null_pk = vec![
                    vec![
                        int(70_001),
                        int(700_001),
                        text("pg-ok"),
                        int(1),
                        int(1),
                        text("x"),
                    ],
                    vec![
                        Value::Null,
                        int(700_002),
                        text("pg-null"),
                        int(1),
                        int(1),
                        text("y"),
                    ],
                ];
                let err = conn
                    .bulk_insert_rows("items", None, &pg_null_pk, BulkInsertOpts::default())
                    .unwrap_err();
                assert_not_null_err(err, "items.id", &format!("{ctx}: PG NULL PK"));
                assert_eq!(
                    scalar_i64(conn, "SELECT count(*) FROM items WHERE id = 70001"),
                    0,
                    "{ctx}: PG NULL PK failure must roll back row 0"
                );
            }

            // Affinity coercion check (REAL & TEXT).
            conn.execute("CREATE TABLE aff(id INTEGER PRIMARY KEY, r REAL, t TEXT)")
                .unwrap();
            let aff_rows = vec![
                vec![int(2), int(5), int(99)],
                vec![int(1), text("3.25"), float(1.5)],
            ];
            let aff_out = conn
                .bulk_insert_rows("aff", None, &aff_rows, BulkInsertOpts::default())
                .unwrap();
            assert!(aff_out.used_fast_path, "{ctx}");
            assert_rows_typed(
                &query(conn, "SELECT id, r, t FROM aff ORDER BY id"),
                &[
                    vec![int(1), float(3.25), text("1.5")],
                    vec![int(2), float(5.0), text("99")],
                ],
                &format!("{ctx}: affinity conversion parity"),
            );

            assert_integrity_ok(conn, &ctx);

            // Reopen durability check on WAL and Versioned.
            if matches!(mode, StorageMode::Wal | StorageMode::Versioned) {
                let path = db.db_path.clone();
                let d_kind = db.dialect;
                let s_mode = db.mode;
                let _keep_dir = db.dir;
                drop(db.conn);
                drop(db._db);

                let (_db2, conn2) = open_existing(&path, d_kind, s_mode, false);
                assert_eq!(
                    scalar_i64(&conn2, "SELECT count(*) FROM items"),
                    n + 2,
                    "{ctx}: reopen row count"
                );
                assert_integrity_ok(&conn2, &format!("{ctx}: reopen"));
            }
        }
    }
}

/// Do: call `Connection::bulk_insert_rows` on ineligible tables (triggers, `AUTOINCREMENT`,
/// `GENERATED`, `WITHOUT ROWID`, `STRICT`, partial index, expression index, self-referencing FK),
/// verifying both happy paths and atomic mid-batch rollback (autocommit and inside `BEGIN`).
/// Expect: `outcome.used_fast_path == false`, exact ACID results, zero partial rows on failure,
/// and `PRAGMA integrity_check == ok`.
#[test]
fn api_bulk_insert_rows_fallback_ineligible_tables_acid() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;
            conn.execute("PRAGMA foreign_keys = ON").unwrap();

            // 1. Triggered table with RAISE(IGNORE) and mid-batch RAISE(ABORT) rollback.
            conn.execute("CREATE TABLE tr_t(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute("CREATE TABLE tr_log(seq INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute(
                "CREATE TRIGGER tr_bi BEFORE INSERT ON tr_t BEGIN \
                    SELECT CASE WHEN NEW.x = 'skip' THEN RAISE(IGNORE) END; \
                    SELECT CASE WHEN NEW.x = 'boom' THEN RAISE(ABORT, 'aborted') END; \
                    INSERT INTO tr_log VALUES ((SELECT coalesce(max(seq), 0) + 1 FROM tr_log), NEW.x); \
                 END",
            )
            .unwrap();
            let out = conn
                .bulk_insert_rows(
                    "tr_t",
                    None,
                    &[
                        vec![int(30), text("a")],
                        vec![int(10), text("skip")],
                        vec![int(20), text("b")],
                    ],
                    BulkInsertOpts::default(),
                )
                .unwrap();
            assert!(!out.used_fast_path, "{ctx}: triggered fallback");
            assert_eq!(out.rows_inserted, 2, "{ctx}");
            assert_rows_typed(
                &query(conn, "SELECT id, x FROM tr_t ORDER BY id"),
                &[vec![int(20), text("b")], vec![int(30), text("a")]],
                &format!("{ctx}: triggered insert"),
            );
            // Rollback inside explicit BEGIN keeps prior in-tx row.
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO tr_t VALUES (5, 'tx')").unwrap();
            let err = conn
                .bulk_insert_rows(
                    "tr_t",
                    None,
                    &[vec![int(40), text("ok")], vec![int(41), text("boom")]],
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PerRow,
                    },
                )
                .unwrap_err();
            assert!(
                matches!(err, LimboError::Raise(_, ref m) if m == "aborted"),
                "{ctx}: expected RAISE(ABORT), got {err:?}"
            );
            conn.execute("COMMIT").unwrap();
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM tr_t WHERE id >= 40"),
                0,
                "{ctx}: failed PerRow fallback must roll back batch"
            );
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM tr_t WHERE id = 5"),
                1,
                "{ctx}: prior explicit-tx row must survive"
            );

            // 2. Partial index & expression index.
            conn.execute("CREATE TABLE part_t(id INTEGER PRIMARY KEY, u TEXT, active INTEGER)")
                .unwrap();
            conn.execute("CREATE UNIQUE INDEX idx_part_u ON part_t(u) WHERE active = 1")
                .unwrap();
            let part_out = conn
                .bulk_insert_rows(
                    "part_t",
                    None,
                    &[
                        vec![int(1), text("dup"), int(0)],
                        vec![int(2), text("dup"), int(0)],
                        vec![int(3), text("dup"), int(1)],
                    ],
                    BulkInsertOpts::default(),
                )
                .unwrap();
            assert!(!part_out.used_fast_path, "{ctx}: partial index fallback");
            assert_eq!(part_out.rows_inserted, 3, "{ctx}");

            conn.execute("CREATE TABLE expr_t(id INTEGER PRIMARY KEY, email TEXT)")
                .unwrap();
            conn.execute("CREATE UNIQUE INDEX idx_expr_email ON expr_t(lower(email))")
                .unwrap();
            let expr_out = conn
                .bulk_insert_rows(
                    "expr_t",
                    None,
                    &[vec![int(2), text("Alice@X")], vec![int(1), text("Bob@X")]],
                    BulkInsertOpts::default(),
                )
                .unwrap();
            assert!(!expr_out.used_fast_path, "{ctx}: expression index fallback");
            assert_eq!(expr_out.rows_inserted, 2, "{ctx}");
            let err = conn
                .bulk_insert_rows(
                    "expr_t",
                    None,
                    &[vec![int(3), text("carol@x")], vec![int(4), text("alice@x")]],
                    BulkInsertOpts::default(),
                )
                .unwrap_err();
            assert_eq!(err.sqlite_result_code(), 19, "{ctx}: {err:?}");
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM expr_t"),
                2,
                "{ctx}: expression index dup rollback"
            );

            // 3. Self-referencing FK in PostBatch fallback succeeds on reversed parent order.
            conn.execute(
                "CREATE TABLE node(id INTEGER PRIMARY KEY, parent INTEGER REFERENCES node(id))",
            )
            .unwrap();
            let fk_out = conn
                .bulk_insert_rows(
                    "node",
                    None,
                    &[vec![int(4), int(3)], vec![int(3), Value::Null]],
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PostBatch,
                    },
                )
                .unwrap();
            assert!(!fk_out.used_fast_path, "{ctx}: self-ref FK fallback");
            assert_eq!(fk_out.rows_inserted, 2, "{ctx}");

            // 4. SQLite-specific fallback tables: AUTOINCREMENT, GENERATED, STRICT, WITHOUT ROWID.
            if matches!(dialect, DialectKind::Sqlite) {
                conn.execute("CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, x TEXT)")
                    .unwrap();
                let ai_out = conn
                    .bulk_insert_rows(
                        "ai",
                        Some(&["x"]),
                        &[vec![text("first")], vec![text("second")]],
                        BulkInsertOpts::default(),
                    )
                    .unwrap();
                assert!(!ai_out.used_fast_path, "{ctx}: AUTOINCREMENT fallback");
                assert_eq!(ai_out.last_insert_rowid, Some(2), "{ctx}");

                conn.execute(
                    "CREATE TABLE g(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x * 10) VIRTUAL) STRICT",
                )
                .unwrap();
                let g_out = conn
                    .bulk_insert_rows(
                        "g",
                        Some(&["id", "x"]),
                        &[vec![int(20), text("3")], vec![int(10), int(5)]],
                        BulkInsertOpts::default(),
                    )
                    .unwrap();
                assert!(!g_out.used_fast_path, "{ctx}: STRICT+GENERATED fallback");
                assert_rows_typed(
                    &query(conn, "SELECT id, x, y FROM g ORDER BY id"),
                    &[
                        vec![int(10), int(5), int(50)],
                        vec![int(20), int(3), int(30)],
                    ],
                    &format!("{ctx}: STRICT+GENERATED"),
                );

                // WITHOUT ROWID is supported on WAL and Versioned (refused by MVCC).
                if !matches!(mode, StorageMode::PagerMvcc) {
                    conn.execute("CREATE TABLE wr(k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID")
                        .unwrap();
                    let wr_out = conn
                        .bulk_insert_rows(
                            "wr",
                            None,
                            &[vec![text("z"), int(1)], vec![text("a"), int(2)]],
                            BulkInsertOpts::default(),
                        )
                        .unwrap();
                    assert!(!wr_out.used_fast_path, "{ctx}: WITHOUT ROWID fallback");
                    assert_eq!(wr_out.rows_inserted, 2, "{ctx}");
                    assert_eq!(wr_out.last_insert_rowid, None, "{ctx}");
                }
            }

            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Do: test `FkCheckMode::PostBatch` vs `FkCheckMode::PerRow` in `Connection::bulk_insert_rows`
/// across both rowid-parent and unique-index-parent foreign keys, SQLite 3.54.1 and PostgreSQL 19,
/// and WAL, MVCC, and Versioned storage.
/// Expect:
/// - `[FK-bad, valid, dup-PK]` reports `UNIQUE` under `PostBatch` and `ForeignKeyConstraint`
///   under `PerRow` (matching `W4-D1` PG v3 pipeline fusion semantics);
/// - same-row `[dup-PK + FK-bad]` reports `UNIQUE` under both modes;
/// - `[FK-bad, CHECK-bad]` reports `CHECK` under `PostBatch` and `ForeignKeyConstraint` under
///   `PerRow`;
/// - every failed batch rolls back atomically with zero surviving rows.
#[test]
fn api_bulk_insert_rows_fk_check_mode_per_row_vs_post_batch() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;
            conn.execute("PRAGMA foreign_keys = ON").unwrap();

            conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY, code TEXT UNIQUE)")
                .unwrap();
            conn.execute("INSERT INTO p VALUES (1, 'ok')").unwrap();
            conn.execute(
                "CREATE TABLE c(\
                    id INTEGER PRIMARY KEY, \
                    u INTEGER UNIQUE, \
                    pid INTEGER REFERENCES p(id) CHECK (pid > 0), \
                    pcode TEXT REFERENCES p(code)\
                 )",
            )
            .unwrap();
            conn.execute("INSERT INTO c VALUES (10, 100, 1, 'ok')")
                .unwrap();

            // Case A: [FK-bad (row 0), valid (row 1), dup-PK (row 2)].
            let batch_pk = vec![
                vec![int(2), int(200), int(999), text("ok")],
                vec![int(3), int(300), int(1), text("ok")],
                vec![int(10), int(400), int(1), text("ok")],
            ];
            let err_post = conn
                .bulk_insert_rows(
                    "c",
                    None,
                    &batch_pk,
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PostBatch,
                    },
                )
                .unwrap_err();
            assert_unique_err(
                err_post,
                "c.id",
                &format!("{ctx} PostBatch [FK-bad, valid, dup-PK]"),
            );

            let err_per_row = conn
                .bulk_insert_rows(
                    "c",
                    None,
                    &batch_pk,
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PerRow,
                    },
                )
                .unwrap_err();
            assert_fk_err(
                err_per_row,
                &format!("{ctx} PerRow [FK-bad, valid, dup-PK]"),
            );

            // Case B: [FK-bad on unique-index parent (row 0), valid (row 1), dup-secondary-UNIQUE (row 2)].
            let batch_sec = vec![
                vec![int(2), int(200), int(1), text("missing")],
                vec![int(3), int(300), int(1), text("ok")],
                vec![int(4), int(100), int(1), text("ok")],
            ];
            let err_post = conn
                .bulk_insert_rows(
                    "c",
                    None,
                    &batch_sec,
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PostBatch,
                    },
                )
                .unwrap_err();
            assert_unique_err(
                err_post,
                "c.u",
                &format!("{ctx} PostBatch [idx-FK-bad, valid, dup-u]"),
            );

            let err_per_row = conn
                .bulk_insert_rows(
                    "c",
                    None,
                    &batch_sec,
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PerRow,
                    },
                )
                .unwrap_err();
            assert_fk_err(
                err_per_row,
                &format!("{ctx} PerRow [idx-FK-bad, valid, dup-u]"),
            );

            // Case C: Same-row [dup-PK + FK-bad] -> UNIQUE wins in BOTH modes.
            let same_row = vec![vec![int(10), int(900), int(999), text("ok")]];
            for fk_mode in [FkCheckMode::PostBatch, FkCheckMode::PerRow] {
                let err = conn
                    .bulk_insert_rows(
                        "c",
                        None,
                        &same_row,
                        BulkInsertOpts {
                            fk_check_mode: fk_mode,
                        },
                    )
                    .unwrap_err();
                assert_unique_err(err, "c.id", &format!("{ctx} {fk_mode:?} same-row PK+FK"));
            }

            // Case D: [FK-bad (row 0), CHECK-bad (row 1)] -> CHECK in PostBatch, FK in PerRow.
            let fk_vs_check = vec![
                vec![int(2), int(200), int(999), text("ok")],
                vec![int(3), int(300), int(-5), text("ok")],
            ];
            let err_post = conn
                .bulk_insert_rows(
                    "c",
                    None,
                    &fk_vs_check,
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PostBatch,
                    },
                )
                .unwrap_err();
            assert_check_err(
                err_post,
                "pid > 0",
                &format!("{ctx} PostBatch [FK-bad, CHECK-bad]"),
            );

            let err_per_row = conn
                .bulk_insert_rows(
                    "c",
                    None,
                    &fk_vs_check,
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PerRow,
                    },
                )
                .unwrap_err();
            assert_fk_err(err_per_row, &format!("{ctx} PerRow [FK-bad, CHECK-bad]"));

            // Valid batch (including NULL FK column matching vacuously) succeeds on fast path.
            let valid = vec![
                vec![int(30), int(300), Value::Null, Value::Null],
                vec![int(20), int(200), int(1), text("ok")],
            ];
            let out = conn
                .bulk_insert_rows(
                    "c",
                    None,
                    &valid,
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PerRow,
                    },
                )
                .unwrap();
            assert!(out.used_fast_path, "{ctx}");
            assert_eq!(out.rows_inserted, 2, "{ctx}");
            assert_eq!(out.last_insert_rowid, Some(20), "{ctx}");
            assert_rows_typed(
                &query(conn, "SELECT id, u, pid, pcode FROM c ORDER BY id"),
                &[
                    vec![int(10), int(100), int(1), text("ok")],
                    vec![int(20), int(200), int(1), text("ok")],
                    vec![int(30), int(300), Value::Null, Value::Null],
                ],
                &format!("{ctx}: valid FK rows after failed batches"),
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Do: trigger every cross-index, cross-row, and same-row conflict ordering where sorted B-tree
/// apply hits a later-arrival-index row before an earlier-arrival-index violation, both in
/// autocommit mode and inside an explicit `BEGIN ... COMMIT` transaction across WAL, MVCC, and
/// Versioned storage and both SQLite 3.54.1 and PostgreSQL 19 dialects.
/// Expect: lowest-row-index violation ALWAYS wins (`NOT NULL < CHECK < PK < u1 < u2`), zero
/// partial batch rows survive rollback, prior in-tx rows remain intact, and `integrity_check` is
/// `ok`.
#[test]
fn api_bulk_insert_rows_mid_batch_rollback_and_lowest_row_index_precedence() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;

            conn.execute(
                "CREATE TABLE m(\
                    id INTEGER PRIMARY KEY, \
                    u1 INTEGER UNIQUE, \
                    u2 TEXT UNIQUE, \
                    c INTEGER NOT NULL CHECK (c > 0)\
                 )",
            )
            .unwrap();
            conn.execute("INSERT INTO m VALUES (10, 100, 's10', 1)")
                .unwrap();

            // Start an explicit transaction with an existing in-tx row that must survive rollbacks.
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO m VALUES (50, 500, 's50', 1)")
                .unwrap();

            // 1. Row 0 hits existing u2 ('s10') with larger PK=200; Row 1 hits existing PK=10
            // (so sorted ApplyTable encounters row 1 FIRST, yet row 0's u2 MUST win!).
            let err = conn
                .bulk_insert_rows(
                    "m",
                    None,
                    &[
                        vec![int(200), int(2000), text("s10"), int(1)],
                        vec![int(10), int(1000), text("ok1"), int(1)],
                        vec![int(5), int(50), text("ok0"), int(1)],
                    ],
                    BulkInsertOpts::default(),
                )
                .unwrap_err();
            assert_unique_err(
                err,
                "m.u2",
                &format!("{ctx}: row 0 secondary u2 must beat sorted-earlier row 1 PK"),
            );

            // 2. Row 0 hits existing u1 (500, written in-tx!); Row 1 hits existing u2 ('s10').
            // Because schema.get_indices stores indexes newest-first (SQLite pTab->pIndex order),
            // ApplyIndex visits u2 BEFORE u1 — yet row 0's u1 MUST win and undo partial writes!
            let err = conn
                .bulk_insert_rows(
                    "m",
                    None,
                    &[
                        vec![int(201), int(500), text("ok_u2"), int(1)],
                        vec![int(202), int(2002), text("s10"), int(1)],
                    ],
                    BulkInsertOpts::default(),
                )
                .unwrap_err();
            assert_unique_err(
                err,
                "m.u1",
                &format!("{ctx}: row 0 u1 must beat index-order-earlier row 1 u2"),
            );

            // 3. Existing-tree conflict at row 0 (u1=100) vs intra-batch dup at row 1 & 2 (u2='dup')
            // vs CHECK failure at row 3 -> row 0's u1 MUST win!
            let err = conn
                .bulk_insert_rows(
                    "m",
                    None,
                    &[
                        vec![int(300), int(100), text("x0"), int(1)],
                        vec![int(301), int(3010), text("dup"), int(1)],
                        vec![int(302), int(3020), text("dup"), int(1)],
                        vec![int(303), int(3030), text("x3"), int(-9)],
                    ],
                    BulkInsertOpts::default(),
                )
                .unwrap_err();
            assert_unique_err(
                err,
                "m.u1",
                &format!("{ctx}: row 0 existing u1 must beat row 2 intra-batch u2 & row 3 CHECK"),
            );

            // 4. Same-row precedence: NOT NULL < CHECK < PK < secondary indexes in SQLite's
            // newest-first pTab->pIndex order (u2 before u1), verified against VDBE single-row
            // INSERT on the same row.
            let err = conn
                .bulk_insert_rows(
                    "m",
                    None,
                    &[vec![int(10), int(100), text("s10"), Value::Null]],
                    BulkInsertOpts::default(),
                )
                .unwrap_err();
            assert_not_null_err(err, "m.c", &format!("{ctx}: same-row NOT NULL"));

            let err = conn
                .bulk_insert_rows(
                    "m",
                    None,
                    &[vec![int(10), int(100), text("s10"), int(-1)]],
                    BulkInsertOpts::default(),
                )
                .unwrap_err();
            assert_check_err(err, "c > 0", &format!("{ctx}: same-row CHECK"));

            let err = conn
                .bulk_insert_rows(
                    "m",
                    None,
                    &[vec![int(10), int(100), text("s10"), int(1)]],
                    BulkInsertOpts::default(),
                )
                .unwrap_err();
            assert_unique_err(err, "m.id", &format!("{ctx}: same-row PK beats u2 & u1"));

            let vdbe_err = conn
                .execute("INSERT INTO m VALUES (999, 100, 's10', 1)")
                .unwrap_err();
            let bulk_err = conn
                .bulk_insert_rows(
                    "m",
                    None,
                    &[vec![int(999), int(100), text("s10"), int(1)]],
                    BulkInsertOpts::default(),
                )
                .unwrap_err();
            assert_eq!(
                bulk_err.to_string(),
                vdbe_err.to_string(),
                "{ctx}: same-row secondary index precedence must match VDBE"
            );
            assert_unique_err(
                bulk_err,
                "m.u2",
                &format!("{ctx}: same-row newest-first u2 beats u1"),
            );

            // Commit the outer explicit transaction: seed (10) and in-tx (50) survive; ZERO failed
            // batch rows survive!
            conn.execute("COMMIT").unwrap();
            assert_rows_typed(
                &query(conn, "SELECT id, u1, u2, c FROM m ORDER BY id"),
                &[
                    vec![int(10), int(100), text("s10"), int(1)],
                    vec![int(50), int(500), text("s50"), int(1)],
                ],
                &format!("{ctx}: explicit tx rollback isolation"),
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}
