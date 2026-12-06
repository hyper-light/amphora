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
            // Under SQLite + PagerMvcc, `items` has a nullable INTEGER PRIMARY KEY plus secondary
            // UNIQUE indexes (`u1`, `u2`), so a bound parameter in the rowid slot must fail closed
            // to standard VDBE (preventing trailing MVCC rowid leaks or mixed explicit/NULL skew).
            // WAL, Versioned, and PostgreSQL (NOT NULL PK) keep the BulkInsert fast path.
            let param_sql = "INSERT INTO items VALUES (?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?)";
            let expect_items_param_bulk =
                !(matches!(dialect, DialectKind::Sqlite) && matches!(mode, StorageMode::PagerMvcc));
            if expect_items_param_bulk {
                assert!(
                    explain_has_bulk_insert(conn, param_sql),
                    "{ctx}: parameterized multi-row VALUES must use BulkInsert"
                );
            } else {
                assert!(
                    !explain_has_bulk_insert(conn, param_sql),
                    "{ctx}: MVCC nullable-PK + UNIQUE parameterized VALUES must fall back cleanly"
                );
            }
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
            let expected_param_runs = if expect_items_param_bulk {
                before_param_runs + 2
            } else {
                before_param_runs
            };
            assert_eq!(
                conn.bulk_insert_fast_path_runs(),
                expected_param_runs,
                "{ctx}: prepared parameterized INSERT fast-path count"
            );
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id, u1, u2, grp, score, payload FROM items WHERE id >= 500000 AND id < 999999 ORDER BY id",
                ),
                &[
                    vec![int(500_001), int(500_100), text("param-0-a"), int(5), int(300), text("pa")],
                    vec![int(500_002), int(500_200), text("param-0-b"), int(5), int(700), text("pb")],
                    vec![int(500_011), int(500_110), text("param-1-a"), int(5), int(300), text("pa")],
                    vec![int(500_012), int(500_210), text("param-1-b"), int(5), int(700), text("pb")],
                ],
                &format!("{ctx}: parameterized items rows"),
            );

            // Positive parameterized BulkInsert verification across all modes (including PagerMvcc)
            // on a table without secondary UNIQUE indexes (and omitted nullable PK on SQLite).
            conn.execute("CREATE TABLE param_auto(grp INTEGER, payload TEXT)")
                .unwrap();
            conn.execute("CREATE INDEX idx_param_auto_grp ON param_auto(grp)")
                .unwrap();
            let auto_param_sql = "INSERT INTO param_auto VALUES (?, ?), (?, ?)";
            assert!(
                explain_has_bulk_insert(conn, auto_param_sql),
                "{ctx}: parameterized auto-rowid table without UNIQUE must use BulkInsert"
            );
            let mut auto_stmt = conn.prepare(auto_param_sql).unwrap();
            let before_auto_runs = conn.bulk_insert_fast_path_runs();
            for wave in 0_i64..2 {
                auto_stmt.reset().unwrap();
                let vals = [
                    int(wave * 10 + 1),
                    text(format!("a-{wave}-0")),
                    int(wave * 10 + 2),
                    text(format!("a-{wave}-1")),
                ];
                for (i, v) in vals.into_iter().enumerate() {
                    auto_stmt
                        .bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                        .unwrap();
                }
                auto_stmt.run_ignore_rows().unwrap();
                assert_eq!(conn.changes(), 2, "{ctx} param_auto wave {wave}");
                assert_eq!(
                    conn.last_insert_rowid(),
                    wave * 2 + 2,
                    "{ctx} param_auto wave {wave}: last_insert_rowid"
                );
            }
            assert_eq!(
                conn.bulk_insert_fast_path_runs(),
                before_auto_runs + 2,
                "{ctx}: param_auto prepared BulkInsert must run twice across resets"
            );
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT rowid, grp, payload FROM param_auto ORDER BY rowid",
                ),
                &[
                    vec![int(1), int(1), text("a-0-0")],
                    vec![int(2), int(2), text("a-0-1")],
                    vec![int(3), int(11), text("a-1-0")],
                    vec![int(4), int(12), text("a-1-1")],
                ],
                &format!("{ctx}: param_auto rows"),
            );

            if matches!(dialect, DialectKind::Sqlite) {
                conn.execute(
                    "CREATE TABLE param_omitted_pk(id INTEGER PRIMARY KEY, grp INTEGER, payload TEXT)",
                )
                .unwrap();
                let omitted_sql =
                    "INSERT INTO param_omitted_pk(grp, payload) VALUES (?, ?), (?, ?)";
                assert!(
                    explain_has_bulk_insert(conn, omitted_sql),
                    "{ctx}: omitted-PK parameterized INSERT without UNIQUE must use BulkInsert"
                );
                let mut omitted_stmt = conn.prepare(omitted_sql).unwrap();
                let before_omitted_runs = conn.bulk_insert_fast_path_runs();
                for wave in 0_i64..2 {
                    omitted_stmt.reset().unwrap();
                    let vals = [
                        int(wave * 10 + 1),
                        text(format!("o-{wave}-0")),
                        int(wave * 10 + 2),
                        text(format!("o-{wave}-1")),
                    ];
                    for (i, v) in vals.into_iter().enumerate() {
                        omitted_stmt
                            .bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                            .unwrap();
                    }
                    omitted_stmt.run_ignore_rows().unwrap();
                    assert_eq!(conn.changes(), 2, "{ctx} param_omitted_pk wave {wave}");
                }
                assert_eq!(
                    conn.bulk_insert_fast_path_runs(),
                    before_omitted_runs + 2,
                    "{ctx}: param_omitted_pk BulkInsert must run twice across resets"
                );
                assert_rows_typed(
                    &query(
                        conn,
                        "SELECT id, grp, payload FROM param_omitted_pk ORDER BY id",
                    ),
                    &[
                        vec![int(1), int(1), text("o-0-0")],
                        vec![int(2), int(2), text("o-0-1")],
                        vec![int(3), int(11), text("o-1-0")],
                        vec![int(4), int(12), text("o-1-1")],
                    ],
                    &format!("{ctx}: param_omitted_pk rows"),
                );
            }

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
        // Eligible conflict policies take BulkInsert; ineligible overrides fail closed.
        if matches!(dialect, DialectKind::Sqlite) {
            assert!(
                explain_has_bulk_insert(
                    conn,
                    "INSERT OR IGNORE INTO ok_t VALUES (2, 20, 1), (1, 10, 2)"
                ),
                "{ctx}: OR IGNORE must take BulkInsert"
            );
            for kw in ["REPLACE", "FAIL", "ROLLBACK"] {
                let sql = format!("INSERT OR {kw} INTO ok_t VALUES (2, 20, 1), (1, 10, 2)");
                assert!(
                    !explain_has_bulk_insert(conn, &sql),
                    "{ctx}: OR {kw} on multi-unique ok_t must fail closed"
                );
            }
        }
        // Eligible ON CONFLICT DO NOTHING takes BulkInsert; DO UPDATE WHERE and RETURNING fail closed.
        assert!(
            explain_has_bulk_insert(
                conn,
                "INSERT INTO ok_t VALUES (2, 20, 1), (1, 10, 2) ON CONFLICT DO NOTHING"
            ),
            "{ctx}: ON CONFLICT DO NOTHING must take BulkInsert"
        );
        assert!(
            !explain_has_bulk_insert(
                conn,
                "INSERT INTO ok_t VALUES (2, 20, 1), (1, 10, 2) ON CONFLICT(id) DO UPDATE SET c = excluded.c WHERE ok_t.c < excluded.c"
            ),
            "{ctx}: DO UPDATE WHERE must fail closed"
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

            // Empty batch executes no program: returns 0 rows and `used_fast_path == false`.
            let empty_runs_before = conn.bulk_insert_fast_path_runs();
            let empty: &[Vec<Value>] = &[];
            let empty_out = conn
                .bulk_insert_rows("items", None, empty, BulkInsertOpts::default())
                .unwrap();
            assert_eq!(empty_out.rows_inserted, 0, "{ctx}");
            assert_eq!(empty_out.last_insert_rowid, None, "{ctx}");
            assert!(!empty_out.used_fast_path, "{ctx}");
            assert_eq!(
                conn.bulk_insert_fast_path_runs(),
                empty_runs_before,
                "{ctx}"
            );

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

/// Do: exercise `Connection::bulk_insert_rows` fallback on tables with `ON CONFLICT ROLLBACK`,
/// `ON CONFLICT FAIL`, `ON CONFLICT IGNORE`, `ON CONFLICT REPLACE`, and trigger `RAISE(ROLLBACK)`
/// in both autocommit mode and caller-owned explicit `BEGIN ... COMMIT` transactions across
/// WAL, Pager MVCC, and Versioned storage (including reopen durability).
/// Expect:
/// - `ON CONFLICT ROLLBACK` and trigger `RAISE(ROLLBACK)` NEVER roll back a caller-owned outer
///   transaction; marker rows survive, `get_auto_commit()` stays `false`, and `COMMIT` succeeds;
/// - `ON CONFLICT FAIL` rolls back the entire failed batch atomically in both autocommit and outer
///   transaction modes (zero partial rows survive even across reopen);
/// - `ON CONFLICT IGNORE` and `ON CONFLICT REPLACE` continue to preserve their DDL semantics.
#[test]
fn r2_fallback_conflict_rollback_and_fail_preserve_atomicity_and_outer_tx() {
    for mode in STORAGE_MODES {
        let ctx = format!("Sqlite/{mode:?}");
        let mut db = open_db(DialectKind::Sqlite, mode);

        {
            let conn = &db.conn;

            // 1. ON CONFLICT ROLLBACK inside caller-owned transaction (PerRow and PostBatch).
            conn.execute(
                "CREATE TABLE t_rb(id INTEGER PRIMARY KEY, k TEXT UNIQUE ON CONFLICT ROLLBACK)",
            )
            .unwrap();
            conn.execute("INSERT INTO t_rb VALUES (10, 'base')")
                .unwrap();

            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t_rb VALUES (13, 'marker')")
                .unwrap();
            for fk_check_mode in [FkCheckMode::PerRow, FkCheckMode::PostBatch] {
                let err = conn
                    .bulk_insert_rows(
                        "t_rb",
                        None,
                        &[vec![int(11), text("one")], vec![int(12), text("base")]],
                        BulkInsertOpts { fk_check_mode },
                    )
                    .unwrap_err();
                assert_unique_err(
                    err,
                    "t_rb.k",
                    &format!("{ctx}/{fk_check_mode:?}: outer-rollback"),
                );
                assert!(
                    !conn.get_auto_commit(),
                    "{ctx}/{fk_check_mode:?}: outer tx must stay active"
                );
                assert_eq!(
                    scalar_i64(conn, "SELECT count(*) FROM t_rb WHERE id = 11"),
                    0,
                    "{ctx}/{fk_check_mode:?}: failed batch row 11 must be rolled back"
                );
                assert_eq!(
                    scalar_i64(conn, "SELECT count(*) FROM t_rb WHERE id = 13"),
                    1,
                    "{ctx}/{fk_check_mode:?}: caller marker row 13 must survive"
                );
            }
            // Non-conflicting batch on ON CONFLICT ROLLBACK table still succeeds inside BEGIN.
            let ok_out = conn
                .bulk_insert_rows(
                    "t_rb",
                    None,
                    &[vec![int(14), text("good1")], vec![int(15), text("good2")]],
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PerRow,
                    },
                )
                .unwrap();
            assert!(!ok_out.used_fast_path, "{ctx}");
            assert_eq!(ok_out.rows_inserted, 2, "{ctx}");
            conn.execute("COMMIT").unwrap();
            assert!(conn.get_auto_commit(), "{ctx}: post-COMMIT autocommit");

            // 1b. ON CONFLICT ROLLBACK under autocommit also rolls back atomically.
            for fk_check_mode in [FkCheckMode::PerRow, FkCheckMode::PostBatch] {
                let err = conn
                    .bulk_insert_rows(
                        "t_rb",
                        None,
                        &[vec![int(16), text("auto_rb")], vec![int(17), text("base")]],
                        BulkInsertOpts { fk_check_mode },
                    )
                    .unwrap_err();
                assert_unique_err(
                    err,
                    "t_rb.k",
                    &format!("{ctx}/{fk_check_mode:?}: autocommit-rollback"),
                );
                assert!(
                    conn.get_auto_commit(),
                    "{ctx}/{fk_check_mode:?}: autocommit stays true after ON CONFLICT ROLLBACK"
                );
                assert_eq!(
                    scalar_i64(conn, "SELECT count(*) FROM t_rb WHERE id = 16"),
                    0,
                    "{ctx}/{fk_check_mode:?}: row 16 rolled back under autocommit"
                );
            }

            // 2. Trigger RAISE(ROLLBACK) inside caller-owned transaction.
            conn.execute("CREATE TABLE t_trb(id INTEGER PRIMARY KEY, x TEXT)")
                .unwrap();
            conn.execute(
                "CREATE TRIGGER tr_rb BEFORE INSERT ON t_trb \
                 WHEN NEW.x = 'boom' BEGIN SELECT RAISE(ROLLBACK, 'trig_rb'); END",
            )
            .unwrap();
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t_trb VALUES (1, 'marker')")
                .unwrap();
            let err = conn
                .bulk_insert_rows(
                    "t_trb",
                    None,
                    &[vec![int(2), text("ok")], vec![int(3), text("boom")]],
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PerRow,
                    },
                )
                .unwrap_err();
            assert!(
                matches!(err, LimboError::Raise(_, ref m) if m == "trig_rb"),
                "{ctx}: expected trigger RAISE(ROLLBACK), got {err:?}"
            );
            assert!(
                !conn.get_auto_commit(),
                "{ctx}: trigger RAISE(ROLLBACK) must not roll back caller outer tx"
            );
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM t_trb WHERE id = 2"),
                0,
                "{ctx}"
            );
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM t_trb WHERE id = 1"),
                1,
                "{ctx}"
            );
            conn.execute("COMMIT").unwrap();

            // 3. ON CONFLICT FAIL under autocommit (PostBatch and PerRow).
            conn.execute(
                "CREATE TABLE t_fail(id INTEGER PRIMARY KEY, k TEXT UNIQUE ON CONFLICT FAIL)",
            )
            .unwrap();
            conn.execute("INSERT INTO t_fail VALUES (10, 'base')")
                .unwrap();
            for fk_check_mode in [FkCheckMode::PostBatch, FkCheckMode::PerRow] {
                let err = conn
                    .bulk_insert_rows(
                        "t_fail",
                        None,
                        &[vec![int(11), text("one")], vec![int(12), text("base")]],
                        BulkInsertOpts { fk_check_mode },
                    )
                    .unwrap_err();
                assert_unique_err(
                    err,
                    "t_fail.k",
                    &format!("{ctx}/{fk_check_mode:?}: autocommit-fail"),
                );
                assert!(
                    conn.get_auto_commit(),
                    "{ctx}/{fk_check_mode:?}: autocommit must remain true"
                );
                assert_eq!(
                    scalar_i64(conn, "SELECT count(*) FROM t_fail WHERE id = 11"),
                    0,
                    "{ctx}/{fk_check_mode:?}: row 11 must not persist on FAIL"
                );
            }

            // 4. ON CONFLICT FAIL inside caller-owned transaction (PostBatch and PerRow).
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t_fail VALUES (13, 'marker')")
                .unwrap();
            for fk_check_mode in [FkCheckMode::PostBatch, FkCheckMode::PerRow] {
                let err = conn
                    .bulk_insert_rows(
                        "t_fail",
                        None,
                        &[vec![int(11), text("one")], vec![int(12), text("base")]],
                        BulkInsertOpts { fk_check_mode },
                    )
                    .unwrap_err();
                assert_unique_err(
                    err,
                    "t_fail.k",
                    &format!("{ctx}/{fk_check_mode:?}: outer-fail"),
                );
                assert!(
                    !conn.get_auto_commit(),
                    "{ctx}/{fk_check_mode:?}: outer tx stays open"
                );
                assert_eq!(
                    scalar_i64(conn, "SELECT count(*) FROM t_fail WHERE id = 11"),
                    0,
                    "{ctx}/{fk_check_mode:?}: failed row 11 rolled back to savepoint"
                );
                assert_eq!(
                    scalar_i64(conn, "SELECT count(*) FROM t_fail WHERE id = 13"),
                    1,
                    "{ctx}/{fk_check_mode:?}: marker row 13 survives"
                );
            }
            conn.execute("COMMIT").unwrap();

            // 5. Preserve existing ON CONFLICT IGNORE and ON CONFLICT REPLACE semantics.
            conn.execute(
                "CREATE TABLE t_ign(id INTEGER PRIMARY KEY, k TEXT UNIQUE ON CONFLICT IGNORE)",
            )
            .unwrap();
            conn.execute("INSERT INTO t_ign VALUES (10, 'base')")
                .unwrap();
            let ign_out = conn
                .bulk_insert_rows(
                    "t_ign",
                    None,
                    &[vec![int(11), text("one")], vec![int(12), text("base")]],
                    BulkInsertOpts::default(),
                )
                .unwrap();
            assert!(!ign_out.used_fast_path, "{ctx}");
            assert_eq!(
                ign_out.rows_inserted, 1,
                "{ctx}: ON CONFLICT IGNORE inserts 1 row"
            );

            conn.execute(
                "CREATE TABLE t_rep(id INTEGER PRIMARY KEY, k TEXT UNIQUE ON CONFLICT REPLACE)",
            )
            .unwrap();
            conn.execute("INSERT INTO t_rep VALUES (10, 'base')")
                .unwrap();
            let rep_out = conn
                .bulk_insert_rows(
                    "t_rep",
                    None,
                    &[vec![int(11), text("one")], vec![int(12), text("base")]],
                    BulkInsertOpts::default(),
                )
                .unwrap();
            assert!(!rep_out.used_fast_path, "{ctx}");
            assert_eq!(
                rep_out.rows_inserted, 2,
                "{ctx}: ON CONFLICT REPLACE inserts 2 rows"
            );

            assert_integrity_ok(conn, &ctx);
        }

        // Reopen database and verify durability + zero partial rows survived.
        let path = db.db_path.clone();
        drop(db.conn);
        drop(db._db);
        let (_reopened_db, rconn) = open_existing(&path, DialectKind::Sqlite, mode, false);
        assert_rows_typed(
            &query(&rconn, "SELECT id, k FROM t_rb ORDER BY id"),
            &[
                vec![int(10), text("base")],
                vec![int(13), text("marker")],
                vec![int(14), text("good1")],
                vec![int(15), text("good2")],
            ],
            &format!("{ctx}: t_rb after reopen"),
        );
        assert_rows_typed(
            &query(&rconn, "SELECT id, x FROM t_trb ORDER BY id"),
            &[vec![int(1), text("marker")]],
            &format!("{ctx}: t_trb after reopen"),
        );
        assert_rows_typed(
            &query(&rconn, "SELECT id, k FROM t_fail ORDER BY id"),
            &[vec![int(10), text("base")], vec![int(13), text("marker")]],
            &format!("{ctx}: t_fail after reopen"),
        );
        assert_rows_typed(
            &query(&rconn, "SELECT id, k FROM t_ign ORDER BY id"),
            &[vec![int(10), text("base")], vec![int(11), text("one")]],
            &format!("{ctx}: t_ign after reopen"),
        );
        assert_rows_typed(
            &query(&rconn, "SELECT id, k FROM t_rep ORDER BY id"),
            &[vec![int(11), text("one")], vec![int(12), text("base")]],
            &format!("{ctx}: t_rep after reopen"),
        );
        assert_integrity_ok(&rconn, &format!("{ctx}: reopened"));
        db._db = _reopened_db;
        db.conn = rconn;
    }
}

/// Do: insert rows with missing deferred foreign-key parents under autocommit via both `PerRow`
/// and `PostBatch` fallback (AUTOINCREMENT table) and fast path across WAL, Pager MVCC, and
/// Versioned storage, then insert the missing parents and reopen the database.
/// Expect: `ForeignKeyConstraint` error, `get_auto_commit() == true` (API's owned transaction is
/// rolled back, never leaked open), and 0 child rows visible before and after reopen.
#[test]
fn r2_fallback_deferred_fk_commit_failure_rolls_back_owned_tx_and_reopen() {
    for mode in STORAGE_MODES {
        let ctx = format!("Sqlite/{mode:?}");
        let mut db = open_db(DialectKind::Sqlite, mode);

        {
            let conn = &db.conn;
            conn.execute("PRAGMA foreign_keys = ON").unwrap();
            conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute(
                "CREATE TABLE c(id INTEGER PRIMARY KEY AUTOINCREMENT, \
                 pid INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)",
            )
            .unwrap();
            conn.execute(
                "CREATE TABLE c_fast(id INTEGER PRIMARY KEY, \
                 pid INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)",
            )
            .unwrap();

            for fk_check_mode in [FkCheckMode::PerRow, FkCheckMode::PostBatch] {
                let err = conn
                    .bulk_insert_rows(
                        "c",
                        Some(&["pid"]),
                        &[vec![int(1)], vec![int(2)]],
                        BulkInsertOpts { fk_check_mode },
                    )
                    .unwrap_err();
                assert_fk_err(
                    err,
                    &format!("{ctx}/{fk_check_mode:?}: deferred FK fallback"),
                );
                assert!(
                    conn.get_auto_commit(),
                    "{ctx}/{fk_check_mode:?}: autocommit must be restored after COMMIT failure"
                );
                assert_eq!(
                    scalar_i64(conn, "SELECT count(*) FROM c"),
                    0,
                    "{ctx}/{fk_check_mode:?}: 0 children immediately after failure"
                );
            }

            // Fast-path deferred FK under autocommit also rolls back cleanly.
            let err = conn
                .bulk_insert_rows(
                    "c_fast",
                    None,
                    &[vec![int(1), int(1)], vec![int(2), int(2)]],
                    BulkInsertOpts::default(),
                )
                .unwrap_err();
            assert_fk_err(err, &format!("{ctx}: deferred FK fast path"));
            assert!(
                conn.get_auto_commit(),
                "{ctx}: fast-path autocommit restored"
            );
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM c_fast"), 0, "{ctx}");

            // Inserting parents later must NOT materialize previously rolled-back children.
            conn.execute("INSERT INTO p VALUES (1), (2)").unwrap();
            assert!(
                conn.get_auto_commit(),
                "{ctx}: post-parent-insert autocommit"
            );
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM c"), 0, "{ctx}");
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM c_fast"), 0, "{ctx}");
            assert_integrity_ok(conn, &ctx);
        }

        let path = db.db_path.clone();
        drop(db.conn);
        drop(db._db);
        let (_reopened_db, rconn) = open_existing(&path, DialectKind::Sqlite, mode, false);
        assert_eq!(
            scalar_i64(&rconn, "SELECT count(*) FROM c"),
            0,
            "{ctx}: 0 children after reopen"
        );
        assert_eq!(
            scalar_i64(&rconn, "SELECT count(*) FROM c_fast"),
            0,
            "{ctx}: 0 fast-path children after reopen"
        );
        assert_integrity_ok(&rconn, &format!("{ctx}: reopened"));
        db._db = _reopened_db;
        db.conn = rconn;
    }
}

/// Do: verify SQLite 3.54.1 `CHECK` truth-testing (`IS TRUE`, `IS NOT TRUE`, `IS FALSE`,
/// `IS NOT FALSE`, `IS +TRUE`) and unary `+` column-collation preservation (`CHECK(+x = 'alpha')`)
/// on the `Insn::BulkInsert` fast path across WAL, Pager MVCC, and Versioned storage.
/// Expect: exact SQLite 3.54.1 acceptance/rejection semantics and zero partial rows on failure.
#[test]
fn r2_check_boolean_truth_predicates_and_unary_plus_collation() {
    for mode in STORAGE_MODES {
        let ctx = format!("Sqlite/{mode:?}");
        let db = open_db(DialectKind::Sqlite, mode);
        let conn = &db.conn;

        // 1. CHECK(v IS TRUE): non-zero numbers pass, 0 and NULL fail.
        conn.execute("CREATE TABLE t_true(v INTEGER CHECK(v IS TRUE))")
            .unwrap();
        assert!(
            explain_has_bulk_insert(conn, "INSERT INTO t_true VALUES (2), (3)"),
            "{ctx}: IS TRUE stays on BulkInsert"
        );
        conn.execute("INSERT INTO t_true VALUES (2), (3)").unwrap();
        assert_eq!(scalar_i64(conn, "SELECT count(*) FROM t_true"), 2, "{ctx}");
        let err = conn
            .execute("INSERT INTO t_true VALUES (4), (0)")
            .unwrap_err();
        assert_check_err(err, "v IS TRUE", &format!("{ctx}: 0 fails IS TRUE"));
        let err = conn
            .execute("INSERT INTO t_true VALUES (4), (NULL)")
            .unwrap_err();
        assert_check_err(err, "v IS TRUE", &format!("{ctx}: NULL fails IS TRUE"));
        assert_eq!(scalar_i64(conn, "SELECT count(*) FROM t_true"), 2, "{ctx}");

        // 2. CHECK(v IS NOT TRUE): 2 and 3 fail, 0 and NULL pass.
        conn.execute("CREATE TABLE t_not_true(v INTEGER CHECK(v IS NOT TRUE))")
            .unwrap();
        assert!(
            explain_has_bulk_insert(conn, "INSERT INTO t_not_true VALUES (2), (3)"),
            "{ctx}: IS NOT TRUE stays on BulkInsert"
        );
        let err = conn
            .execute("INSERT INTO t_not_true VALUES (2), (3)")
            .unwrap_err();
        assert_check_err(err, "v IS NOT TRUE", &format!("{ctx}: 2 fails IS NOT TRUE"));
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM t_not_true"),
            0,
            "{ctx}"
        );
        conn.execute("INSERT INTO t_not_true VALUES (0), (NULL)")
            .unwrap();
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM t_not_true"),
            2,
            "{ctx}"
        );

        // 3. CHECK(v IS FALSE) and CHECK(v IS NOT FALSE).
        conn.execute("CREATE TABLE t_false(v INTEGER CHECK(v IS FALSE))")
            .unwrap();
        conn.execute("INSERT INTO t_false VALUES (0), (0)").unwrap();
        let err = conn
            .execute("INSERT INTO t_false VALUES (0), (2)")
            .unwrap_err();
        assert_check_err(err, "v IS FALSE", &format!("{ctx}: 2 fails IS FALSE"));
        let err = conn
            .execute("INSERT INTO t_false VALUES (0), (NULL)")
            .unwrap_err();
        assert_check_err(err, "v IS FALSE", &format!("{ctx}: NULL fails IS FALSE"));

        conn.execute("CREATE TABLE t_not_false(v INTEGER CHECK(v IS NOT FALSE))")
            .unwrap();
        conn.execute("INSERT INTO t_not_false VALUES (2), (NULL)")
            .unwrap();
        let err = conn
            .execute("INSERT INTO t_not_false VALUES (2), (0)")
            .unwrap_err();
        assert_check_err(
            err,
            "v IS NOT FALSE",
            &format!("{ctx}: 0 fails IS NOT FALSE"),
        );

        // 4. Unary + blocks truth-test keyword (`v IS +TRUE` compares equal to 1).
        conn.execute("CREATE TABLE t_plus_true(v INTEGER CHECK(v IS +TRUE))")
            .unwrap();
        let err = conn
            .execute("INSERT INTO t_plus_true VALUES (1), (2)")
            .unwrap_err();
        assert_check_err(err, "v IS +TRUE", &format!("{ctx}: 2 fails IS +TRUE"));
        conn.execute("INSERT INTO t_plus_true VALUES (1), (1)")
            .unwrap();
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM t_plus_true"),
            2,
            "{ctx}"
        );

        // 5. Unary + preserves column collation (`CHECK(+x = 'alpha')`).
        conn.execute("CREATE TABLE nc(x TEXT COLLATE NOCASE CHECK(+x = 'alpha'))")
            .unwrap();
        assert!(
            explain_has_bulk_insert(conn, "INSERT INTO nc VALUES ('ALPHA'), ('Alpha')"),
            "{ctx}: unary + NOCASE stays on BulkInsert"
        );
        conn.execute("INSERT INTO nc VALUES ('ALPHA'), ('Alpha')")
            .unwrap();
        assert_eq!(scalar_i64(conn, "SELECT count(*) FROM nc"), 2, "{ctx}");
        let err = conn
            .execute("INSERT INTO nc VALUES ('ALPHA'), ('beta')")
            .unwrap_err();
        assert_check_err(
            err,
            "+x = 'alpha'",
            &format!("{ctx}: beta fails +x = 'alpha'"),
        );
        assert_eq!(scalar_i64(conn, "SELECT count(*) FROM nc"), 2, "{ctx}");

        assert_integrity_ok(conn, &ctx);
    }
}

/// Do: verify omitted `INTEGER PRIMARY KEY DEFAULT 99` auto-rowid allocation in SQLite 3.54.1
/// (vs PostgreSQL 19 honoring `DEFAULT 99`), failed-batch `last_insert_rowid()` publication in
/// arrival order across PK/CHECK/FK failures, and 17-index derived cursor capacity across WAL,
/// Pager MVCC, and Versioned storage.
/// Expect: SQLite generates rowids `[1, 2]`, PostgreSQL rejects duplicate `99`, failed batches
/// publish the exact last pre-failure arrival rowid, and 17-index bulk inserts succeed cleanly.
#[test]
fn r2_omitted_pk_default_failed_last_insert_rowid_and_many_index_capacity() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;

            // 1. Omitted INTEGER PRIMARY KEY DEFAULT 99.
            conn.execute("CREATE TABLE dpk(id INTEGER PRIMARY KEY DEFAULT 99, label TEXT)")
                .unwrap();
            assert!(
                explain_has_bulk_insert(conn, "INSERT INTO dpk(label) VALUES ('a'), ('b')"),
                "{ctx}: default-pk takes BulkInsert"
            );
            match dialect {
                DialectKind::Sqlite => {
                    conn.execute("INSERT INTO dpk(label) VALUES ('a'), ('b')")
                        .unwrap();
                    assert_rows_typed(
                        &query(conn, "SELECT id FROM dpk ORDER BY id"),
                        &[vec![int(1)], vec![int(2)]],
                        &format!("{ctx}: SQLite ignores DEFAULT 99 on omitted INTEGER PRIMARY KEY"),
                    );
                    conn.execute(
                        "CREATE TABLE dpk_nn(id INTEGER PRIMARY KEY NOT NULL DEFAULT 99, label TEXT)",
                    )
                    .unwrap();
                    conn.execute("INSERT INTO dpk_nn(label) VALUES ('a'), ('b')")
                        .unwrap();
                    assert_rows_typed(
                        &query(conn, "SELECT id FROM dpk_nn ORDER BY id"),
                        &[vec![int(1)], vec![int(2)]],
                        &format!("{ctx}: SQLite NOT NULL DEFAULT 99 still auto-generates"),
                    );
                }
                DialectKind::Postgres => {
                    let err = conn
                        .execute("INSERT INTO dpk(label) VALUES ('a'), ('b')")
                        .unwrap_err();
                    assert_unique_err(err, "dpk.id", &format!("{ctx}: PG honors PK DEFAULT 99"));
                    assert_eq!(scalar_i64(conn, "SELECT count(*) FROM dpk"), 0, "{ctx}");
                }
            }

            // 2. Aborted batch exposes last successful arrival-order rowid.
            conn.execute("CREATE TABLE last_t(id INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute("INSERT INTO last_t VALUES (10)").unwrap();
            assert_eq!(conn.last_insert_rowid(), 10, "{ctx}");
            let err = conn
                .execute("INSERT INTO last_t VALUES (20), (10)")
                .unwrap_err();
            assert_unique_err(err, "last_t.id", &format!("{ctx}: (20),(10) dup"));
            assert_eq!(conn.changes(), 0, "{ctx}");
            assert_eq!(
                conn.last_insert_rowid(),
                20,
                "{ctx}: aborted (20),(10) must expose last_insert_rowid == 20"
            );
            assert_rows_typed(
                &query(conn, "SELECT id FROM last_t ORDER BY id"),
                &[vec![int(10)]],
                &format!("{ctx}: only seed 10 survives"),
            );

            // Unsorted 3-row batch where sorted apply hits row 2 (10) first: row 1 (30) wins!
            let err = conn
                .execute("INSERT INTO last_t VALUES (50), (30), (10)")
                .unwrap_err();
            assert_unique_err(err, "last_t.id", &format!("{ctx}: (50),(30),(10) dup"));
            assert_eq!(
                conn.last_insert_rowid(),
                30,
                "{ctx}: aborted (50),(30),(10) must expose last_insert_rowid == 30"
            );

            // Row 0 failure leaves last_insert_rowid unchanged (30).
            let err = conn
                .execute("INSERT INTO last_t VALUES (10), (60)")
                .unwrap_err();
            assert_unique_err(err, "last_t.id", &format!("{ctx}: (10),(60) row 0 dup"));
            assert_eq!(
                conn.last_insert_rowid(),
                30,
                "{ctx}: row 0 failure must not advance last_insert_rowid"
            );

            // Stage-1 CHECK failure at row 1 exposes row 0's rowid.
            conn.execute("CREATE TABLE last_chk(id INTEGER PRIMARY KEY, x INTEGER CHECK(x > 0))")
                .unwrap();
            conn.execute("INSERT INTO last_chk VALUES (10, 1)").unwrap();
            let err = conn
                .execute("INSERT INTO last_chk VALUES (25, 1), (35, -1)")
                .unwrap_err();
            assert_check_err(err, "x > 0", &format!("{ctx}: CHECK at row 1"));
            assert_eq!(
                conn.last_insert_rowid(),
                25,
                "{ctx}: CHECK failure at row 1 must expose row 0 rowid 25"
            );

            // Immediate FK failure last_insert_rowid under PostBatch vs PerRow.
            conn.execute("PRAGMA foreign_keys = ON").unwrap();
            conn.execute("CREATE TABLE fp(id INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute("INSERT INTO fp VALUES (1)").unwrap();
            conn.execute("CREATE TABLE fc(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES fp(id))")
                .unwrap();
            conn.execute("INSERT INTO fc VALUES (10, 1)").unwrap();
            let err = conn
                .bulk_insert_rows(
                    "fc",
                    None,
                    &[vec![int(20), int(999)], vec![int(30), int(1)]],
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PostBatch,
                    },
                )
                .unwrap_err();
            assert_fk_err(err, &format!("{ctx}: PostBatch FK failure"));
            assert_eq!(
                conn.last_insert_rowid(),
                30,
                "{ctx}: PostBatch FK failure must expose last batch rowid 30"
            );
            let err = conn
                .bulk_insert_rows(
                    "fc",
                    None,
                    &[vec![int(40), int(1)], vec![int(50), int(999)]],
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PerRow,
                    },
                )
                .unwrap_err();
            assert_fk_err(err, &format!("{ctx}: PerRow FK failure at row 1"));
            assert_eq!(
                conn.last_insert_rowid(),
                40,
                "{ctx}: PerRow FK failure at row 1 must expose row 0 rowid 40"
            );
            let err = conn
                .bulk_insert_rows(
                    "fc",
                    None,
                    &[vec![int(60), int(999)], vec![int(70), int(1)]],
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PerRow,
                    },
                )
                .unwrap_err();
            assert_fk_err(err, &format!("{ctx}: PerRow FK failure at row 0"));
            assert_eq!(
                conn.last_insert_rowid(),
                40,
                "{ctx}: PerRow FK failure at row 0 must leave last_insert_rowid at 40"
            );

            // 3. 17-index table exercises derived cursor capacity (18 write cursors).
            conn.execute("CREATE TABLE wide_idx(id INTEGER PRIMARY KEY, v INTEGER)")
                .unwrap();
            for i in 0..17 {
                conn.execute(format!("CREATE INDEX idx_wide_{i} ON wide_idx(v)"))
                    .unwrap();
            }
            let out = conn
                .bulk_insert_rows(
                    "wide_idx",
                    None,
                    &[vec![int(2), int(3)], vec![int(1), int(4)]],
                    BulkInsertOpts::default(),
                )
                .unwrap();
            assert!(out.used_fast_path, "{ctx}: 17-index table uses fast path");
            assert_eq!(out.rows_inserted, 2, "{ctx}");
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM wide_idx"),
                2,
                "{ctx}"
            );

            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Do: insert 4 seed rows, run `ANALYZE`, prepare a `SELECT`, and insert 36 more rows via SQL
/// `BulkInsert`, eligible `Connection::bulk_insert_rows` (`used_fast_path == true`), and fallback
/// `Connection::bulk_insert_rows` (`used_fast_path == false`, both `PostBatch` and `PerRow`),
/// plus rolled-back failing batches across WAL, PagerMvcc, and Versioned storage.
/// Expect: failed/rolled-back batches leave `changes_since_analyze("t") == 0`; successful batches
/// bump `changes_since_analyze("t") == 36` in one fold, trigger prepared-statement reprepare, and
/// update `EXPLAIN QUERY PLAN FORMAT=JSON` `output_rows` from `4` to `40`.
#[test]
fn r3_bulk_insert_updates_changes_since_analyze_and_planner_estimates() {
    #[derive(Clone, Copy, Debug)]
    enum Case {
        SqlBulk,
        ApiFastPath,
        ApiFallbackPostBatch,
        ApiFallbackPerRow,
    }

    for mode in STORAGE_MODES {
        for case in [
            Case::SqlBulk,
            Case::ApiFastPath,
            Case::ApiFallbackPostBatch,
            Case::ApiFallbackPerRow,
        ] {
            let ctx = format!("{mode:?}/{case:?}");
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;

            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INT)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3), (4, 4)")
                .unwrap();
            conn.execute("ANALYZE").unwrap();
            if matches!(case, Case::ApiFallbackPostBatch | Case::ApiFallbackPerRow) {
                conn.execute("CREATE INDEX p ON t(v) WHERE v > 0").unwrap();
            }
            assert_eq!(conn.changes_since_analyze("t"), 0, "{ctx}: post-ANALYZE");

            let mut sel = conn.prepare("SELECT count(*) FROM t WHERE v > 0").unwrap();
            let init_q = sel.run_collect_rows().unwrap();
            assert_rows_typed(&init_q, &[vec![int(4)]], &format!("{ctx}: initial count"));
            sel.reset().unwrap();

            // Rolled-back failing batch (row 0 valid, row 1 collides on PK 1) must NOT bump
            // `changes_since_analyze("t")`.
            let bad_batch = vec![[int(500), int(500)], [int(1), int(1)]];
            match case {
                Case::SqlBulk => {
                    let err = conn
                        .execute("INSERT INTO t VALUES (500, 500), (1, 1)")
                        .unwrap_err();
                    assert_unique_err(err, "t.id", &format!("{ctx}: bad sql batch"));
                }
                Case::ApiFastPath | Case::ApiFallbackPostBatch => {
                    let err = conn
                        .bulk_insert_rows("t", None, &bad_batch, BulkInsertOpts::default())
                        .unwrap_err();
                    assert_unique_err(err, "t.id", &format!("{ctx}: bad api postbatch"));
                }
                Case::ApiFallbackPerRow => {
                    let err = conn
                        .bulk_insert_rows(
                            "t",
                            None,
                            &bad_batch,
                            BulkInsertOpts {
                                fk_check_mode: FkCheckMode::PerRow,
                            },
                        )
                        .unwrap_err();
                    assert_unique_err(err, "t.id", &format!("{ctx}: bad api perrow"));
                }
            }
            assert_eq!(
                conn.changes_since_analyze("t"),
                0,
                "{ctx}: rolled-back batch must not bump changes_since_analyze"
            );

            let folds_before = conn.row_change_folds();
            let batch: Vec<[Value; 2]> = (5_i64..=40).map(|i| [int(i), int(i)]).collect();
            match case {
                Case::SqlBulk => {
                    let values: Vec<String> = (5_i64..=40).map(|i| format!("({i},{i})")).collect();
                    let sql = format!("INSERT INTO t VALUES {}", values.join(","));
                    assert!(
                        explain_has_bulk_insert(conn, &sql),
                        "{ctx}: SQL INSERT must emit BulkInsert"
                    );
                    conn.execute(&sql).unwrap();
                }
                Case::ApiFastPath => {
                    let out = conn
                        .bulk_insert_rows("t", None, &batch, BulkInsertOpts::default())
                        .unwrap();
                    assert!(out.used_fast_path, "{ctx}");
                    assert_eq!(out.rows_inserted, 36, "{ctx}");
                }
                Case::ApiFallbackPostBatch => {
                    let out = conn
                        .bulk_insert_rows("t", None, &batch, BulkInsertOpts::default())
                        .unwrap();
                    assert!(!out.used_fast_path, "{ctx}");
                    assert_eq!(out.rows_inserted, 36, "{ctx}");
                }
                Case::ApiFallbackPerRow => {
                    let out = conn
                        .bulk_insert_rows(
                            "t",
                            None,
                            &batch,
                            BulkInsertOpts {
                                fk_check_mode: FkCheckMode::PerRow,
                            },
                        )
                        .unwrap();
                    assert!(!out.used_fast_path, "{ctx}");
                    assert_eq!(out.rows_inserted, 36, "{ctx}");
                }
            }

            assert_eq!(
                conn.changes_since_analyze("t"),
                36,
                "{ctx}: changes_since_analyze must reflect 36 inserted rows"
            );
            assert_eq!(
                conn.row_change_folds(),
                folds_before + 1,
                "{ctx}: batch must fold row changes once"
            );

            let q = sel.run_collect_rows().unwrap();
            assert_rows_typed(&q, &[vec![int(40)]], &format!("{ctx}: count after insert"));
            assert!(
                sel.metrics().reprepares >= 1,
                "{ctx}: prepared SELECT must reprepare after table moved from 4 to 40 rows, got {}",
                sel.metrics().reprepares
            );

            let plan_rows = query(conn, "EXPLAIN QUERY PLAN FORMAT=JSON SELECT id FROM t");
            let plan_json = match &plan_rows[0][0] {
                Value::Text(t) => t.as_str().to_string(),
                other => panic!("{ctx}: expected JSON plan text, got {other:?}"),
            };
            assert!(
                plan_json.contains("\"output_rows\":40"),
                "{ctx}: planner JSON must estimate output_rows:40, got {plan_json}"
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Do: fail auto-rowid multi-row `INSERT` and `Connection::bulk_insert_rows` batches at row 0 and
/// row 1 (`NOT NULL`, `CHECK`, `UNIQUE`, and `PerRow` `FK`) with trailing unvisited rows across
/// WAL, PagerMvcc, and Versioned storage and SQLite 3.54.1 / PostgreSQL 19 dialects.
/// Expect: subsequent auto-rowid `INSERT` allocates the EXACT same next `rowid` as an equivalent
/// single-row / prefix-only failure — trailing unvisited rows NEVER consume MVCC or dialect rowids.
#[test]
fn r3_mvcc_and_all_modes_abort_does_not_burn_trailing_auto_rowids() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");

            // 1. NOT NULL failure at row 0: single-row vs 3-row SQL BulkInsert vs 3-row API.
            let run_nn = |kind: &str| -> i64 {
                let db = open_db(dialect, mode);
                let conn = &db.conn;
                conn.execute("CREATE TABLE t(v INTEGER NOT NULL)").unwrap();
                conn.execute("INSERT INTO t VALUES (11)").unwrap();
                match kind {
                    "single" => {
                        let err = conn.execute("INSERT INTO t VALUES (NULL)").unwrap_err();
                        assert_not_null_err(err, "t.v", &format!("{ctx}/{kind}"));
                    }
                    "sql_row0" => {
                        let sql = "INSERT INTO t VALUES (NULL), (13), (14)";
                        assert!(
                            explain_has_bulk_insert(conn, sql),
                            "{ctx}/{kind}: NOT NULL table keeps BulkInsert fast path"
                        );
                        let err = conn.execute(sql).unwrap_err();
                        assert_not_null_err(err, "t.v", &format!("{ctx}/{kind}"));
                    }
                    "api_row0" => {
                        let err = conn
                            .bulk_insert_rows(
                                "t",
                                None,
                                &[[Value::Null], [int(13)], [int(14)]],
                                BulkInsertOpts::default(),
                            )
                            .unwrap_err();
                        assert_not_null_err(err, "t.v", &format!("{ctx}/{kind}"));
                    }
                    "prefix_row1" => {
                        conn.execute("BEGIN").unwrap();
                        conn.execute("INSERT INTO t VALUES (12)").unwrap();
                        let err = conn.execute("INSERT INTO t VALUES (NULL)").unwrap_err();
                        assert_not_null_err(err, "t.v", &format!("{ctx}/{kind}"));
                        conn.execute("ROLLBACK").unwrap();
                    }
                    "sql_row1" => {
                        let sql = "INSERT INTO t VALUES (12), (NULL), (14)";
                        assert!(
                            explain_has_bulk_insert(conn, sql),
                            "{ctx}/{kind}: NOT NULL table keeps BulkInsert fast path"
                        );
                        let err = conn.execute(sql).unwrap_err();
                        assert_not_null_err(err, "t.v", &format!("{ctx}/{kind}"));
                    }
                    "api_row1" => {
                        let err = conn
                            .bulk_insert_rows(
                                "t",
                                None,
                                &[[int(12)], [Value::Null], [int(14)]],
                                BulkInsertOpts::default(),
                            )
                            .unwrap_err();
                        assert_not_null_err(err, "t.v", &format!("{ctx}/{kind}"));
                    }
                    _ => unreachable!(),
                }
                conn.execute("INSERT INTO t VALUES (15)").unwrap();
                scalar_i64(conn, "SELECT rowid FROM t WHERE v = 15")
            };

            let single_nn = run_nn("single");
            assert_eq!(
                run_nn("sql_row0"),
                single_nn,
                "{ctx}: SQL row-0 NOT NULL must match single-row next rowid"
            );
            assert_eq!(
                run_nn("api_row0"),
                single_nn,
                "{ctx}: API row-0 NOT NULL must match single-row next rowid"
            );
            let prefix_row1_nn = run_nn("prefix_row1");
            assert_eq!(
                run_nn("sql_row1"),
                prefix_row1_nn,
                "{ctx}: SQL row-1 NOT NULL must match 2-row prefix next rowid"
            );
            assert_eq!(
                run_nn("api_row1"),
                prefix_row1_nn,
                "{ctx}: API row-1 NOT NULL must match 2-row prefix next rowid"
            );
            if matches!(mode, StorageMode::PagerMvcc) {
                assert_eq!(single_nn, 3, "{ctx}: MVCC row-0 NOT NULL next rowid");
                assert_eq!(prefix_row1_nn, 4, "{ctx}: MVCC row-1 NOT NULL next rowid");
            }

            // 2. CHECK failure at row 0: single-row vs 3-row SQL BulkInsert.
            let run_chk = |multi: bool| -> i64 {
                let db = open_db(dialect, mode);
                let conn = &db.conn;
                conn.execute("CREATE TABLE c(v INTEGER CHECK (v > 0))")
                    .unwrap();
                conn.execute("INSERT INTO c VALUES (11)").unwrap();
                let sql = if multi {
                    "INSERT INTO c VALUES (-1), (13), (14)"
                } else {
                    "INSERT INTO c VALUES (-1)"
                };
                if multi {
                    assert!(
                        explain_has_bulk_insert(conn, sql),
                        "{ctx}: CHECK table keeps BulkInsert fast path"
                    );
                }
                let err = conn.execute(sql).unwrap_err();
                assert_check_err(err, "v > 0", &format!("{ctx}/chk multi={multi}"));
                conn.execute("INSERT INTO c VALUES (15)").unwrap();
                scalar_i64(conn, "SELECT rowid FROM c WHERE v = 15")
            };
            assert_eq!(
                run_chk(true),
                run_chk(false),
                "{ctx}: row-0 CHECK failure must not burn trailing auto rowids"
            );

            // 3. Secondary UNIQUE failure at row 0 (existing conflict) and row 1 (intra-batch).
            let run_uniq = |kind: &str| -> i64 {
                let db = open_db(dialect, mode);
                let conn = &db.conn;
                conn.execute("CREATE TABLE u(k INTEGER UNIQUE, v INTEGER)")
                    .unwrap();
                conn.execute("INSERT INTO u VALUES (10, 1)").unwrap();
                match kind {
                    "single_r0" => {
                        let err = conn.execute("INSERT INTO u VALUES (10, 2)").unwrap_err();
                        assert_unique_err(err, "u.k", &format!("{ctx}/{kind}"));
                    }
                    "sql_r0" => {
                        let err = conn
                            .execute("INSERT INTO u VALUES (10, 2), (20, 3), (30, 4)")
                            .unwrap_err();
                        assert_unique_err(err, "u.k", &format!("{ctx}/{kind}"));
                    }
                    "api_r0" => {
                        let err = conn
                            .bulk_insert_rows(
                                "u",
                                None,
                                &[[int(10), int(2)], [int(20), int(3)], [int(30), int(4)]],
                                BulkInsertOpts::default(),
                            )
                            .unwrap_err();
                        assert_unique_err(err, "u.k", &format!("{ctx}/{kind}"));
                    }
                    "prefix_r1" => {
                        conn.execute("BEGIN").unwrap();
                        conn.execute("INSERT INTO u VALUES (20, 2)").unwrap();
                        let err = conn.execute("INSERT INTO u VALUES (20, 3)").unwrap_err();
                        assert_unique_err(err, "u.k", &format!("{ctx}/{kind}"));
                        conn.execute("ROLLBACK").unwrap();
                    }
                    "sql_r1" => {
                        let err = conn
                            .execute("INSERT INTO u VALUES (20, 2), (20, 3), (30, 4)")
                            .unwrap_err();
                        assert_unique_err(err, "u.k", &format!("{ctx}/{kind}"));
                    }
                    _ => unreachable!(),
                }
                conn.execute("INSERT INTO u VALUES (40, 5)").unwrap();
                scalar_i64(conn, "SELECT rowid FROM u WHERE k = 40")
            };
            let single_u = run_uniq("single_r0");
            assert_eq!(
                run_uniq("sql_r0"),
                single_u,
                "{ctx}: SQL row-0 UNIQUE must not burn trailing auto rowids"
            );
            assert_eq!(
                run_uniq("api_r0"),
                single_u,
                "{ctx}: API row-0 UNIQUE must not burn trailing auto rowids"
            );
            assert_eq!(
                run_uniq("sql_r1"),
                run_uniq("prefix_r1"),
                "{ctx}: SQL row-1 intra-batch UNIQUE must not burn trailing auto rowids"
            );

            // 4. PerRow FK failure at row 0 with auto rowids must not burn trailing rowids.
            let run_fk_per_row = |single: bool| -> i64 {
                let db = open_db(dialect, mode);
                let conn = &db.conn;
                conn.execute("PRAGMA foreign_keys = ON").unwrap();
                conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)")
                    .unwrap();
                conn.execute("INSERT INTO p VALUES (1)").unwrap();
                conn.execute("CREATE TABLE c(pid INTEGER REFERENCES p(id))")
                    .unwrap();
                conn.execute("INSERT INTO c VALUES (1)").unwrap();
                let batch: Vec<[Value; 1]> = if single {
                    vec![[int(99)]]
                } else {
                    vec![[int(99)], [int(1)], [int(1)]]
                };
                let err = conn
                    .bulk_insert_rows(
                        "c",
                        None,
                        &batch,
                        BulkInsertOpts {
                            fk_check_mode: FkCheckMode::PerRow,
                        },
                    )
                    .unwrap_err();
                assert_fk_err(err, &format!("{ctx}/fk single={single}"));
                conn.execute("INSERT INTO c VALUES (1)").unwrap();
                scalar_i64(conn, "SELECT max(rowid) FROM c")
            };
            assert_eq!(
                run_fk_per_row(false),
                run_fk_per_row(true),
                "{ctx}: PerRow FK failure at row 0 must not burn trailing auto rowids"
            );
        }
    }
}

/// Do: fail `Connection::bulk_insert_rows` with immediate FK violations (`PerRow` and `PostBatch`),
/// deferred FK failure at autocommit `COMMIT`, and `ON CONFLICT FAIL` rollback on both eligible
/// and fallback tables across WAL, PagerMvcc, and Versioned storage and both dialects.
/// Expect: eligible and fallback paths leave identical `changes() == 0`, identical unchanged
/// `total_changes()` (zero rolled-back rows counted, matching SQLite 3.54.1), identical
/// `last_insert_rowid()`, identical `get_auto_commit()`, and zero partial rows.
#[test]
fn r3_api_bulk_insert_fallback_and_fast_path_match_total_changes_on_fk_rollback() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            for fk_mode in [FkCheckMode::PerRow, FkCheckMode::PostBatch] {
                for in_explicit_tx in [false, true] {
                    let ctx = format!("{dialect:?}/{mode:?}/{fk_mode:?}/tx={in_explicit_tx}");
                    let run = |fallback: bool| -> (i64, i64, i64, bool) {
                        let db = open_db(dialect, mode);
                        let conn = &db.conn;
                        conn.execute("PRAGMA foreign_keys = ON").unwrap();
                        conn.execute("CREATE TABLE p(id INTEGER PRIMARY KEY)")
                            .unwrap();
                        conn.execute("INSERT INTO p VALUES (1)").unwrap();
                        conn.execute(
                            "CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))",
                        )
                        .unwrap();
                        if fallback {
                            conn.execute("CREATE INDEX c_positive ON c(pid) WHERE pid > 0")
                                .unwrap();
                        }
                        conn.execute("INSERT INTO c VALUES (9, 1)").unwrap();
                        let total_before = conn.total_changes();
                        if in_explicit_tx {
                            conn.execute("BEGIN").unwrap();
                        }

                        let err = conn
                            .bulk_insert_rows(
                                "c",
                                None,
                                &[[int(20), int(1)], [int(21), int(99)]],
                                BulkInsertOpts {
                                    fk_check_mode: fk_mode,
                                },
                            )
                            .unwrap_err();
                        assert_fk_err(err, &format!("{ctx} fallback={fallback}"));

                        let state = (
                            conn.changes(),
                            conn.total_changes() - total_before,
                            conn.last_insert_rowid(),
                            conn.get_auto_commit(),
                        );
                        if in_explicit_tx {
                            conn.execute("COMMIT").unwrap();
                        }
                        assert_rows_typed(
                            &query(conn, "SELECT id, pid FROM c ORDER BY id"),
                            &[vec![int(9), int(1)]],
                            &format!("{ctx} fallback={fallback}: rolled back rows"),
                        );
                        assert_integrity_ok(conn, &ctx);
                        state
                    };

                    let eligible = run(false);
                    let fallback = run(true);
                    assert_eq!(
                        eligible, fallback,
                        "{ctx}: eligible vs fallback (changes, delta_total_changes, last_rowid, autocommit)"
                    );
                    assert_eq!(eligible.0, 0, "{ctx}: changes must be 0");
                    assert_eq!(
                        eligible.1, 0,
                        "{ctx}: rolled-back batch must add 0 to total_changes()"
                    );
                    let expected_last = match fk_mode {
                        FkCheckMode::PerRow => 20,
                        FkCheckMode::PostBatch => 21,
                    };
                    assert_eq!(eligible.2, expected_last, "{ctx}: last_insert_rowid");
                    assert_eq!(eligible.3, !in_explicit_tx, "{ctx}: autocommit preserved");
                }
            }

            // Deferred FK failure at autocommit COMMIT: eligible and fallback must both leave
            // total_changes() unchanged.
            let run_deferred = |fallback: bool| -> (i64, i64) {
                let db = open_db(dialect, mode);
                let conn = &db.conn;
                conn.execute("PRAGMA foreign_keys = ON").unwrap();
                conn.execute("CREATE TABLE dp(id INTEGER PRIMARY KEY)")
                    .unwrap();
                conn.execute("INSERT INTO dp VALUES (1)").unwrap();
                conn.execute(
                    "CREATE TABLE dc(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES dp(id) DEFERRABLE INITIALLY DEFERRED)",
                )
                .unwrap();
                if fallback {
                    conn.execute("CREATE INDEX dc_pos ON dc(pid) WHERE pid > 0")
                        .unwrap();
                }
                let total_before = conn.total_changes();
                let err = conn
                    .bulk_insert_rows(
                        "dc",
                        None,
                        &[[int(10), int(1)], [int(11), int(99)]],
                        BulkInsertOpts::default(),
                    )
                    .unwrap_err();
                assert_fk_err(err, &format!("{dialect:?}/{mode:?}/deferred fb={fallback}"));
                assert_eq!(scalar_i64(conn, "SELECT count(*) FROM dc"), 0);
                (conn.changes(), conn.total_changes() - total_before)
            };
            let def_el = run_deferred(false);
            let def_fb = run_deferred(true);
            assert_eq!(def_el, (0, 0), "{dialect:?}/{mode:?}: deferred eligible");
            assert_eq!(def_fb, (0, 0), "{dialect:?}/{mode:?}: deferred fallback");

            // ON CONFLICT FAIL fallback rollback (SQLite dialect): total_changes() must stay unchanged.
            if matches!(dialect, DialectKind::Sqlite) {
                let db = open_db(dialect, mode);
                let conn = &db.conn;
                conn.execute(
                    "CREATE TABLE f(id INTEGER PRIMARY KEY, v INTEGER NOT NULL ON CONFLICT FAIL)",
                )
                .unwrap();
                conn.execute("INSERT INTO f VALUES (1, 10)").unwrap();
                let total_before = conn.total_changes();
                let err = conn
                    .bulk_insert_rows(
                        "f",
                        None,
                        &[[int(2), int(20)], [int(3), Value::Null]],
                        BulkInsertOpts::default(),
                    )
                    .unwrap_err();
                assert_not_null_err(
                    err,
                    "f.v",
                    &format!("{dialect:?}/{mode:?}/on_conflict_fail"),
                );
                assert_eq!(conn.changes(), 0);
                assert_eq!(conn.total_changes(), total_before);
                assert_eq!(scalar_i64(conn, "SELECT count(*) FROM f"), 1);
            }
        }
    }
}

/// Do: execute multi-row `INSERT` statements containing nested unary signs, parenthesized unary
/// operators, hex overflow literals (`-0x8000000000000000`, `-(-0x8000000000000000)`), and
/// `i64::MIN`-boundary decimal literals (`-(+9223372036854775808)`, `-(-(-9223372036854775808))`,
/// `(+(-(+9223372036854775808)))`, `-(0x8000000000000000)`), plus valid direct literals and
/// hex-overflow `CHECK` constraints across WAL, PagerMvcc, and Versioned storage.
/// Expect: every multi-row `INSERT` matches single-row standard VDBE error/value/type 100%,
/// nested/overflow forms never bypass `ParseError("hex literal too big")` or change `real`/`integer`
/// storage class, while direct positive controls stay on `BulkInsert` with exact values.
#[test]
fn r3_nested_unary_signed_and_hex_boundary_literals_match_standard_vdbe() {
    for mode in STORAGE_MODES {
        let ctx = format!("{mode:?}");
        let db = open_db(DialectKind::Sqlite, mode);
        let conn = &db.conn;
        conn.execute("CREATE TABLE t(v)").unwrap();

        // 1. Hex overflow literals MUST fail at prepare/execute with ParseError and insert 0 rows.
        for expr in ["-0x8000000000000000", "-(-0x8000000000000000)"] {
            let sql = format!("INSERT INTO t VALUES ({expr}), (0)");
            let err = conn.execute(&sql).unwrap_err();
            match err {
                LimboError::ParseError(msg) => assert!(
                    msg.contains("hex literal too big"),
                    "{ctx} `{expr}`: expected hex literal too big, got {msg}"
                ),
                other => panic!("{ctx} `{expr}`: expected ParseError, got {other:?}"),
            }
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM t"),
                0,
                "{ctx} `{expr}`: must insert 0 rows"
            );
        }

        // 2. Hex overflow inside a CHECK constraint must also fail closed to ParseError.
        conn.execute("CREATE TABLE chk_hex(v INTEGER CHECK (v > -0x8000000000000000))")
            .unwrap();
        let err = conn
            .execute("INSERT INTO chk_hex VALUES (1), (2)")
            .unwrap_err();
        match err {
            LimboError::ParseError(msg) => assert!(
                msg.contains("hex literal too big"),
                "{ctx} CHECK hex overflow: got {msg}"
            ),
            other => panic!("{ctx} CHECK hex overflow: expected ParseError, got {other:?}"),
        }
        assert_eq!(scalar_i64(conn, "SELECT count(*) FROM chk_hex"), 0, "{ctx}");
        conn.execute("DROP TABLE chk_hex").unwrap();

        // 3. Nested unary / parenthesized boundary expressions MUST produce identical value and
        // `typeof(v)` as single-row standard VDBE (`translate/expr/translator.rs`).
        let boundary_exprs = [
            "-(+9223372036854775808)",
            "-(-(-9223372036854775808))",
            "(+(-(+9223372036854775808)))",
            "-(9223372036854775808)",
            "-(0x8000000000000000)",
            "-(+0x8000000000000000)",
        ];
        for expr in boundary_exprs {
            conn.execute("DELETE FROM t").unwrap();
            conn.execute(format!("INSERT INTO t VALUES ({expr})"))
                .unwrap();
            let single = query(conn, "SELECT typeof(v), v FROM t");

            conn.execute("DELETE FROM t").unwrap();
            conn.execute(format!("INSERT INTO t VALUES ({expr}), (0)"))
                .unwrap();
            let multi = query(conn, "SELECT typeof(v), v FROM t ORDER BY rowid LIMIT 1");

            assert_rows_typed(
                &multi,
                &single,
                &format!("{ctx} `{expr}`: multi-row must match single-row standard VDBE"),
            );
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM t"),
                2,
                "{ctx} `{expr}`: both rows inserted"
            );
        }

        // 4. Positive controls: direct signed/hex boundary literals stay on BulkInsert fast path
        // and preserve exact integer storage class and values.
        conn.execute("DELETE FROM t").unwrap();
        let pos_sql = "INSERT INTO t VALUES \
            (-9223372036854775808), \
            (-1), \
            (+1), \
            (0x7fffffffffffffff), \
            (-0x7fffffffffffffff), \
            (0x8000000000000000)";
        assert!(
            explain_has_bulk_insert(conn, pos_sql),
            "{ctx}: direct signed/hex boundary literals must stay on BulkInsert"
        );
        conn.execute(pos_sql).unwrap();
        assert_rows_typed(
            &query(conn, "SELECT typeof(v), v FROM t ORDER BY rowid"),
            &[
                vec![text("integer"), int(i64::MIN)],
                vec![text("integer"), int(-1)],
                vec![text("integer"), int(1)],
                vec![text("integer"), int(i64::MAX)],
                vec![text("integer"), int(-i64::MAX)],
                vec![text("integer"), int(i64::MIN)],
            ],
            &format!("{ctx}: positive control literals"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// Do: execute parameterized multi-row SQL `INSERT INTO t VALUES (?, ?), (?, ?), (?, ?)` and
/// `INSERT INTO t_exp(rowid, v) VALUES (?, ?), (?, ?), (?, ?)` with bound `NULL` rowids hitting a
/// secondary `UNIQUE` conflict at row 0 and at row 1 across WAL, PagerMvcc, and Versioned storage.
/// Expect: subsequent auto-rowid insertion receives the exact same rowid as the single-row /
/// 2-row-prefix VDBE oracle (`3` on row-0 conflict and `4` on row-1 conflict under PagerMvcc; `2`
/// under WAL and Versioned), with zero trailing unvisited MVCC rowids consumed (`T-T1.7.1`,
/// `AC-T1.8.6`).
#[test]
fn r4_bound_null_rowid_unique_conflict_does_not_burn_mvcc_rowids() {
    for mode in STORAGE_MODES {
        let ctx = format!("Sqlite/{mode:?}");

        let run_pk_alias = |kind: &str| -> i64 {
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER UNIQUE)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 100)").unwrap();
            match kind {
                "oracle_r0" => {
                    let err = conn
                        .execute("INSERT INTO t VALUES (NULL, 100)")
                        .unwrap_err();
                    assert_unique_err(err, "t.v", &format!("{ctx}/{kind}"));
                }
                "oracle_r1" => {
                    conn.execute("BEGIN").unwrap();
                    conn.execute("INSERT INTO t VALUES (NULL, 5)").unwrap();
                    let err = conn
                        .execute("INSERT INTO t VALUES (NULL, 100)")
                        .unwrap_err();
                    assert_unique_err(err, "t.v", &format!("{ctx}/{kind}"));
                    conn.execute("ROLLBACK").unwrap();
                }
                "bind_r0" | "bind_r1" => {
                    let sql = "INSERT INTO t VALUES (?, ?), (?, ?), (?, ?)";
                    let mut stmt = conn.prepare(sql).unwrap();
                    let vals = if kind == "bind_r0" {
                        [
                            Value::Null,
                            int(100),
                            Value::Null,
                            int(5),
                            Value::Null,
                            int(6),
                        ]
                    } else {
                        [
                            Value::Null,
                            int(5),
                            Value::Null,
                            int(100),
                            Value::Null,
                            int(6),
                        ]
                    };
                    for (i, v) in vals.into_iter().enumerate() {
                        stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                            .unwrap();
                    }
                    let err = stmt.run_ignore_rows().unwrap_err();
                    assert_unique_err(err, "t.v", &format!("{ctx}/{kind}"));
                }
                _ => unreachable!(),
            }
            conn.execute("INSERT INTO t(v) VALUES (7)").unwrap();
            let next_id = scalar_i64(conn, "SELECT id FROM t WHERE v = 7");
            assert_rows_typed(
                &query(conn, "SELECT id, v FROM t ORDER BY id"),
                &[vec![int(1), int(100)], vec![int(next_id), int(7)]],
                &format!("{ctx}/{kind}: surviving rows"),
            );
            assert_integrity_ok(conn, &format!("{ctx}/{kind}"));
            next_id
        };

        let oracle_r0 = run_pk_alias("oracle_r0");
        let bind_r0 = run_pk_alias("bind_r0");
        assert_eq!(
            bind_r0, oracle_r0,
            "{ctx}: bound-NULL row-0 UNIQUE conflict must match VDBE oracle"
        );

        let oracle_r1 = run_pk_alias("oracle_r1");
        let bind_r1 = run_pk_alias("bind_r1");
        assert_eq!(
            bind_r1, oracle_r1,
            "{ctx}: bound-NULL row-1 UNIQUE conflict must match VDBE oracle"
        );

        match mode {
            StorageMode::PagerMvcc => {
                assert_eq!(bind_r0, 3, "{ctx}: MVCC row-0 conflict next rowid");
                assert_eq!(bind_r1, 4, "{ctx}: MVCC row-1 conflict next rowid");
            }
            StorageMode::Wal | StorageMode::Versioned => {
                assert_eq!(bind_r0, 2, "{ctx}: WAL/Versioned row-0 conflict next rowid");
                assert_eq!(bind_r1, 2, "{ctx}: WAL/Versioned row-1 conflict next rowid");
            }
        }

        // Also cover explicit `rowid` column on a table without an INTEGER PRIMARY KEY alias.
        let run_explicit_rowid_col = |kind: &str| -> i64 {
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute("CREATE TABLE t_exp(v INTEGER UNIQUE)")
                .unwrap();
            conn.execute("INSERT INTO t_exp(rowid, v) VALUES (1, 100)")
                .unwrap();
            let sql = "INSERT INTO t_exp(rowid, v) VALUES (?, ?), (?, ?), (?, ?)";
            let mut stmt = conn.prepare(sql).unwrap();
            let vals = if kind == "bind_r0" {
                [
                    Value::Null,
                    int(100),
                    Value::Null,
                    int(5),
                    Value::Null,
                    int(6),
                ]
            } else {
                [
                    Value::Null,
                    int(5),
                    Value::Null,
                    int(100),
                    Value::Null,
                    int(6),
                ]
            };
            for (i, v) in vals.into_iter().enumerate() {
                stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                    .unwrap();
            }
            let err = stmt.run_ignore_rows().unwrap_err();
            assert_unique_err(err, "t_exp.v", &format!("{ctx}/explicit_rowid/{kind}"));
            conn.execute("INSERT INTO t_exp(v) VALUES (7)").unwrap();
            let next_id = scalar_i64(conn, "SELECT rowid FROM t_exp WHERE v = 7");
            assert_integrity_ok(conn, &format!("{ctx}/explicit_rowid/{kind}"));
            next_id
        };

        assert_eq!(
            run_explicit_rowid_col("bind_r0"),
            oracle_r0,
            "{ctx}: explicit rowid col bound-NULL row-0 conflict"
        );
        assert_eq!(
            run_explicit_rowid_col("bind_r1"),
            oracle_r1,
            "{ctx}: explicit rowid col bound-NULL row-1 conflict"
        );
    }
}

/// Do: call `Connection::bulk_insert_rows` with default `FkCheckMode::PostBatch` and explicit
/// `Value::Null` rowids hitting a secondary `UNIQUE` conflict at row 0 and at row 1 across WAL,
/// PagerMvcc, and Versioned storage (both rowid-alias PK tables and explicit `rowid` column).
/// Expect: PostBatch fallback never re-enters a leaking bulk path; subsequent auto-rowid insert
/// matches the VDBE oracle (`3` on row-0 conflict and `4` on row-1 conflict under PagerMvcc; `2`
/// under WAL and Versioned) (`T-T1.7.1`, `AC-T1.8.6`).
#[test]
fn r4_api_bulk_insert_postbatch_explicit_null_rowid_unique_conflict() {
    for mode in STORAGE_MODES {
        let ctx = format!("Sqlite/{mode:?}");
        let expected_r0 = match mode {
            StorageMode::PagerMvcc => 3,
            StorageMode::Wal | StorageMode::Versioned => 2,
        };
        let expected_r1 = match mode {
            StorageMode::PagerMvcc => 4,
            StorageMode::Wal | StorageMode::Versioned => 2,
        };

        for (label, rows, want) in [
            (
                "row0",
                [
                    [Value::Null, int(100)],
                    [Value::Null, int(5)],
                    [Value::Null, int(6)],
                ],
                expected_r0,
            ),
            (
                "row1",
                [
                    [Value::Null, int(5)],
                    [Value::Null, int(100)],
                    [Value::Null, int(6)],
                ],
                expected_r1,
            ),
        ] {
            // 1. INTEGER PRIMARY KEY rowid alias with explicit Value::Null rowids.
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER UNIQUE)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 100)").unwrap();
            let err = conn
                .bulk_insert_rows("t", None, &rows, BulkInsertOpts::default())
                .unwrap_err();
            assert_unique_err(err, "t.v", &format!("{ctx}/pk/{label}"));
            conn.execute("INSERT INTO t(v) VALUES (7)").unwrap();
            let got = scalar_i64(conn, "SELECT id FROM t WHERE v = 7");
            assert_eq!(
                got, want,
                "{ctx}/pk/{label}: PostBatch explicit-NULL next auto rowid"
            );
            assert_integrity_ok(conn, &format!("{ctx}/pk/{label}"));

            // 2. Explicit `rowid` column on non-PK table with Value::Null rowids.
            let db_exp = open_db(DialectKind::Sqlite, mode);
            let conn_exp = &db_exp.conn;
            conn_exp
                .execute("CREATE TABLE t_exp(v INTEGER UNIQUE)")
                .unwrap();
            conn_exp
                .execute("INSERT INTO t_exp(rowid, v) VALUES (1, 100)")
                .unwrap();
            let err = conn_exp
                .bulk_insert_rows(
                    "t_exp",
                    Some(&["rowid", "v"]),
                    &rows,
                    BulkInsertOpts::default(),
                )
                .unwrap_err();
            assert_unique_err(err, "t_exp.v", &format!("{ctx}/rowid/{label}"));
            conn_exp.execute("INSERT INTO t_exp(v) VALUES (7)").unwrap();
            let got_exp = scalar_i64(conn_exp, "SELECT rowid FROM t_exp WHERE v = 7");
            assert_eq!(
                got_exp, want,
                "{ctx}/rowid/{label}: PostBatch explicit-rowid NULL next auto rowid"
            );
            assert_integrity_ok(conn_exp, &format!("{ctx}/rowid/{label}"));
        }
    }
}

/// Do: insert into a table with an omitted `INTEGER PRIMARY KEY` column (`INSERT INTO t(u) VALUES
/// ...`, both literal and bound parameters, plus `Connection::bulk_insert_rows` `PostBatch`) where
/// `u` is `UNIQUE`, hitting conflicts at row 0 and row 1 across WAL, PagerMvcc, and Versioned.
/// Expect: subsequent auto-rowid insert matches the VDBE oracle (`3` on row-0 conflict and `4` on
/// row-1 conflict under PagerMvcc; `2` under WAL and Versioned) (`T-T1.7.1`, `AC-T1.8.6`).
#[test]
fn r4_omitted_integer_pk_unique_conflict_does_not_burn_mvcc_rowids() {
    for mode in STORAGE_MODES {
        let ctx = format!("Sqlite/{mode:?}");
        let expected_r0 = match mode {
            StorageMode::PagerMvcc => 3,
            StorageMode::Wal | StorageMode::Versioned => 2,
        };
        let expected_r1 = match mode {
            StorageMode::PagerMvcc => 4,
            StorageMode::Wal | StorageMode::Versioned => 2,
        };

        let run = |kind: &str| -> i64 {
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, u INTEGER UNIQUE)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 100)").unwrap();
            match kind {
                "sql_lit_r0" => {
                    let err = conn
                        .execute("INSERT INTO t(u) VALUES (100), (5), (6)")
                        .unwrap_err();
                    assert_unique_err(err, "t.u", &format!("{ctx}/{kind}"));
                }
                "sql_lit_r1" => {
                    let err = conn
                        .execute("INSERT INTO t(u) VALUES (5), (100), (6)")
                        .unwrap_err();
                    assert_unique_err(err, "t.u", &format!("{ctx}/{kind}"));
                }
                "sql_bind_r0" | "sql_bind_r1" => {
                    let mut stmt = conn
                        .prepare("INSERT INTO t(u) VALUES (?), (?), (?)")
                        .unwrap();
                    let vals = if kind == "sql_bind_r0" {
                        [int(100), int(5), int(6)]
                    } else {
                        [int(5), int(100), int(6)]
                    };
                    for (i, v) in vals.into_iter().enumerate() {
                        stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                            .unwrap();
                    }
                    let err = stmt.run_ignore_rows().unwrap_err();
                    assert_unique_err(err, "t.u", &format!("{ctx}/{kind}"));
                }
                "api_post_r0" => {
                    let err = conn
                        .bulk_insert_rows(
                            "t",
                            Some(&["u"]),
                            &[[int(100)], [int(5)], [int(6)]],
                            BulkInsertOpts::default(),
                        )
                        .unwrap_err();
                    assert_unique_err(err, "t.u", &format!("{ctx}/{kind}"));
                }
                "api_post_r1" => {
                    let err = conn
                        .bulk_insert_rows(
                            "t",
                            Some(&["u"]),
                            &[[int(5)], [int(100)], [int(6)]],
                            BulkInsertOpts::default(),
                        )
                        .unwrap_err();
                    assert_unique_err(err, "t.u", &format!("{ctx}/{kind}"));
                }
                _ => unreachable!(),
            }
            conn.execute("INSERT INTO t(u) VALUES (7)").unwrap();
            let next_id = scalar_i64(conn, "SELECT id FROM t WHERE u = 7");
            assert_integrity_ok(conn, &format!("{ctx}/{kind}"));
            next_id
        };

        assert_eq!(run("sql_lit_r0"), expected_r0, "{ctx}: omitted PK lit r0");
        assert_eq!(run("sql_lit_r1"), expected_r1, "{ctx}: omitted PK lit r1");
        assert_eq!(run("sql_bind_r0"), expected_r0, "{ctx}: omitted PK bind r0");
        assert_eq!(run("sql_bind_r1"), expected_r1, "{ctx}: omitted PK bind r1");
        assert_eq!(run("api_post_r0"), expected_r0, "{ctx}: omitted PK api r0");
        assert_eq!(run("api_post_r1"), expected_r1, "{ctx}: omitted PK api r1");
    }
}

/// Do: execute parameterized multi-row SQL `INSERT INTO t VALUES (?, ?), (?, ?)` and
/// `Connection::bulk_insert_rows` `PostBatch` mixing explicit and `NULL` rowids on a table WITHOUT
/// secondary `UNIQUE` indexes across WAL, PagerMvcc, and Versioned storage.
/// Expect: `(1, 10), (NULL, 20)` succeeds as `[(1, 10), (2, 20)]`, `(100, 10), (NULL, 20)` assigns
/// `[(100, 10), (101, 20)]`, and a row-0 PK conflict followed by bound `NULL` rowids never burns
/// trailing MVCC auto rowids (`T-T1.7.1`, `AC-T1.8.6`).
#[test]
fn r4_mvcc_bound_and_postbatch_mixed_explicit_and_null_rowids_match_vdbe() {
    for mode in STORAGE_MODES {
        let ctx = format!("Sqlite/{mode:?}");

        // 1. SQL bound (1, 10), (NULL, 20) on empty table must not fail with spurious UNIQUE.
        {
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
                .unwrap();
            let mut stmt = conn.prepare("INSERT INTO t VALUES (?, ?), (?, ?)").unwrap();
            for (i, v) in [int(1), int(10), Value::Null, int(20)]
                .into_iter()
                .enumerate()
            {
                stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                    .unwrap();
            }
            stmt.run_ignore_rows().unwrap();
            assert_rows_typed(
                &query(conn, "SELECT id, v FROM t ORDER BY id"),
                &[vec![int(1), int(10)], vec![int(2), int(20)]],
                &format!("{ctx}: bound (1,10),(NULL,20)"),
            );
            assert_integrity_ok(conn, &format!("{ctx}: bound (1,10),(NULL,20)"));
        }

        // 2. SQL bound (100, 10), (NULL, 20) on empty table must assign 101 (not 1).
        {
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
                .unwrap();
            let mut stmt = conn.prepare("INSERT INTO t VALUES (?, ?), (?, ?)").unwrap();
            for (i, v) in [int(100), int(10), Value::Null, int(20)]
                .into_iter()
                .enumerate()
            {
                stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                    .unwrap();
            }
            stmt.run_ignore_rows().unwrap();
            assert_rows_typed(
                &query(conn, "SELECT id, v FROM t ORDER BY id"),
                &[vec![int(100), int(10)], vec![int(101), int(20)]],
                &format!("{ctx}: bound (100,10),(NULL,20)"),
            );
            assert_integrity_ok(conn, &format!("{ctx}: bound (100,10),(NULL,20)"));
        }

        // 3. API PostBatch fallback with mixed explicit + NULL rowids must not re-enter BulkInsert.
        for (explicit_id, want_auto_id) in [(1_i64, 2_i64), (100_i64, 101_i64)] {
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
                .unwrap();
            let out = conn
                .bulk_insert_rows(
                    "t",
                    None,
                    &[[int(explicit_id), int(10)], [Value::Null, int(20)]],
                    BulkInsertOpts::default(),
                )
                .unwrap();
            assert_eq!(out.rows_inserted, 2, "{ctx}: api mixed {explicit_id}");
            assert_eq!(
                out.last_insert_rowid,
                Some(want_auto_id),
                "{ctx}: api mixed {explicit_id} last_insert_rowid"
            );
            assert_rows_typed(
                &query(conn, "SELECT id, v FROM t ORDER BY id"),
                &[
                    vec![int(explicit_id), int(10)],
                    vec![int(want_auto_id), int(20)],
                ],
                &format!("{ctx}: api mixed ({explicit_id},10),(NULL,20)"),
            );
            assert_integrity_ok(conn, &format!("{ctx}: api mixed {explicit_id}"));
        }

        // 4. SQL bound PK conflict at row 0 followed by bound NULL rowids must not burn MVCC rowids.
        {
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
                .unwrap();
            conn.execute("INSERT INTO t VALUES (10, 1)").unwrap();
            let mut stmt = conn
                .prepare("INSERT INTO t VALUES (?, ?), (?, ?), (?, ?)")
                .unwrap();
            for (i, v) in [int(10), int(2), Value::Null, int(3), Value::Null, int(4)]
                .into_iter()
                .enumerate()
            {
                stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                    .unwrap();
            }
            let err = stmt.run_ignore_rows().unwrap_err();
            assert_unique_err(err, "t.id", &format!("{ctx}: bound PK conflict + NULL"));
            conn.execute("INSERT INTO t(v) VALUES (9)").unwrap();
            let next_id = scalar_i64(conn, "SELECT id FROM t WHERE v = 9");
            assert_eq!(
                next_id, 11,
                "{ctx}: row-0 PK conflict + trailing bound NULL must not burn rowids"
            );
            assert_integrity_ok(conn, &format!("{ctx}: bound PK conflict + NULL"));
        }
    }
}

/// Do: insert `[(100, 1), (NULL, 2)]` into `t(rowid, v)` on `DialectKind::Postgres` +
/// `StorageMode::Versioned` via SQL literal multi-row `INSERT`, bound SQL (`?` and `$1..$4`), and
/// `Connection::bulk_insert_rows` in both `FkCheckMode::PostBatch` and `FkCheckMode::PerRow`, then
/// follow with 99 plain `INSERT INTO t(v)` rows and compare against standard row-by-row SQL.
/// Expect: every path assigns `[(100, 1), (101, 2)]` with `last_insert_rowid() == 101`, API paths
/// fail closed (`used_fast_path == false`), subsequent plain inserts start at `102` without
/// overwriting `(100, 1)` (`count(*) == 101`), and pure-explicit / pure-auto positive controls
/// retain the fast path (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`).
#[test]
fn r5_pg_versioned_mixed_explicit_and_null_rowid_sql_and_api() {
    let run_case = |kind: &str| -> (Vec<Vec<Value>>, i64, i64, Vec<Vec<Value>>) {
        let db = open_db(DialectKind::Postgres, StorageMode::Versioned);
        let conn = &db.conn;
        conn.execute("CREATE TABLE t(v INTEGER)").unwrap();

        match kind {
            "oracle_row_by_row" => {
                conn.execute("INSERT INTO t(rowid, v) VALUES (100, 1)")
                    .unwrap();
                conn.execute("INSERT INTO t(rowid, v) VALUES (NULL, 2)")
                    .unwrap();
            }
            "sql_literal" => {
                let sql = "INSERT INTO t(rowid, v) VALUES (100, 1), (NULL, 2)";
                assert!(
                    !explain_has_bulk_insert(conn, sql),
                    "pg/versioned sql_literal mixed explicit+NULL must fail closed"
                );
                conn.execute(sql).unwrap();
                assert_eq!(conn.changes(), 2, "pg/versioned sql_literal changes");
            }
            "sql_bound_qmark" => {
                let sql = "INSERT INTO t(rowid, v) VALUES (?, ?), (?, ?)";
                assert!(
                    !explain_has_bulk_insert(conn, sql),
                    "pg/versioned sql_bound_qmark nullable rowid must fail closed"
                );
                let mut stmt = conn.prepare(sql).unwrap();
                for (i, v) in [int(100), int(1), Value::Null, int(2)]
                    .into_iter()
                    .enumerate()
                {
                    stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                        .unwrap();
                }
                stmt.run_ignore_rows().unwrap();
                assert_eq!(conn.changes(), 2, "pg/versioned sql_bound_qmark changes");
            }
            "sql_bound_dollar" => {
                let sql = "INSERT INTO t(rowid, v) VALUES ($1, $2), ($3, $4)";
                assert!(
                    !explain_has_bulk_insert(conn, sql),
                    "pg/versioned sql_bound_dollar nullable rowid must fail closed"
                );
                let mut stmt = conn.prepare(sql).unwrap();
                for (i, v) in [int(100), int(1), Value::Null, int(2)]
                    .into_iter()
                    .enumerate()
                {
                    stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                        .unwrap();
                }
                stmt.run_ignore_rows().unwrap();
                assert_eq!(conn.changes(), 2, "pg/versioned sql_bound_dollar changes");
            }
            "api_post_batch" | "api_per_row" => {
                let fk_check_mode = if kind == "api_post_batch" {
                    FkCheckMode::PostBatch
                } else {
                    FkCheckMode::PerRow
                };
                let out = conn
                    .bulk_insert_rows(
                        "t",
                        Some(&["rowid", "v"]),
                        &[[int(100), int(1)], [Value::Null, int(2)]],
                        BulkInsertOpts { fk_check_mode },
                    )
                    .unwrap();
                assert_eq!(out.rows_inserted, 2, "pg/versioned {kind}: rows_inserted");
                assert_eq!(
                    out.last_insert_rowid,
                    Some(101),
                    "pg/versioned {kind}: outcome last_insert_rowid"
                );
                assert!(
                    !out.used_fast_path,
                    "pg/versioned {kind}: mixed explicit+NULL must fail closed"
                );
                assert_eq!(conn.changes(), 2, "pg/versioned {kind}: changes");
            }
            _ => unreachable!(),
        }

        let last_rowid = conn.last_insert_rowid();
        let initial_rows = query(conn, "SELECT rowid, v FROM t ORDER BY v");

        // Follow with 99 plain inserts: if NULL had wrongly gotten rowid 1, rowid 100 would be
        // silently overwritten during these inserts and count(*) would drop from 101 to 100.
        conn.execute("BEGIN").unwrap();
        for n in 1_i64..=99 {
            conn.execute(format!("INSERT INTO t(v) VALUES ({})", 1000 + n))
                .unwrap();
        }
        conn.execute("COMMIT").unwrap();

        let total_count = scalar_i64(conn, "SELECT count(*) FROM t");
        let after_bounds = query(conn, "SELECT min(rowid), max(rowid) FROM t WHERE v >= 1001");
        assert_rows_typed(
            &query(conn, "SELECT rowid, v FROM t WHERE rowid = 100"),
            &[vec![int(100), int(1)]],
            &format!("pg/versioned {kind}: explicit rowid 100 must survive 99 plain inserts"),
        );
        assert_integrity_ok(conn, &format!("pg/versioned {kind}"));
        (initial_rows, last_rowid, total_count, after_bounds)
    };

    let expected_rows = vec![vec![int(100), int(1)], vec![int(101), int(2)]];
    let expected_bounds = vec![vec![int(102), int(200)]];
    let oracle = run_case("oracle_row_by_row");
    assert_rows_typed(
        &oracle.0,
        &expected_rows,
        "pg/versioned oracle initial rows",
    );
    assert_eq!(oracle.1, 101, "pg/versioned oracle last_insert_rowid");
    assert_eq!(oracle.2, 101, "pg/versioned oracle total count");
    assert_rows_typed(&oracle.3, &expected_bounds, "pg/versioned oracle bounds");

    for kind in [
        "sql_literal",
        "sql_bound_qmark",
        "sql_bound_dollar",
        "api_post_batch",
        "api_per_row",
    ] {
        let got = run_case(kind);
        assert_rows_typed(
            &got.0,
            &oracle.0,
            &format!("pg/versioned {kind}: initial rows parity with oracle"),
        );
        assert_eq!(
            got.1, oracle.1,
            "pg/versioned {kind}: last_insert_rowid parity with oracle"
        );
        assert_eq!(
            got.2, oracle.2,
            "pg/versioned {kind}: post-99-inserts count parity with oracle"
        );
        assert_rows_typed(
            &got.3,
            &oracle.3,
            &format!("pg/versioned {kind}: follow-up rowid bounds parity with oracle"),
        );
    }

    // Positive controls on PG + Versioned: pure-explicit and pure-auto batches without UNIQUE
    // indexes stay on the bulk fast path in both FK modes.
    for fk_check_mode in [FkCheckMode::PostBatch, FkCheckMode::PerRow] {
        let db = open_db(DialectKind::Postgres, StorageMode::Versioned);
        let conn = &db.conn;
        conn.execute("CREATE TABLE pos_exp(v INTEGER)").unwrap();
        let out_exp = conn
            .bulk_insert_rows(
                "pos_exp",
                Some(&["rowid", "v"]),
                &[[int(20), int(1)], [int(10), int(2)]],
                BulkInsertOpts { fk_check_mode },
            )
            .unwrap();
        assert!(
            out_exp.used_fast_path,
            "pg/versioned {fk_check_mode:?}: pure explicit rowid batch keeps fast path"
        );
        assert_eq!(out_exp.last_insert_rowid, Some(10));

        conn.execute("CREATE TABLE pos_auto(v INTEGER)").unwrap();
        let out_auto = conn
            .bulk_insert_rows(
                "pos_auto",
                Some(&["rowid", "v"]),
                &[[Value::Null, int(1)], [Value::Null, int(2)]],
                BulkInsertOpts { fk_check_mode },
            )
            .unwrap();
        assert!(
            out_auto.used_fast_path,
            "pg/versioned {fk_check_mode:?}: pure NULL rowid batch without UNIQUE keeps fast path"
        );
        assert_eq!(out_auto.last_insert_rowid, Some(2));
        assert_rows_typed(
            &query(conn, "SELECT rowid, v FROM pos_auto ORDER BY rowid"),
            &[vec![int(1), int(1)], vec![int(2), int(2)]],
            &format!("pg/versioned {fk_check_mode:?}: pos_auto rows"),
        );
        assert_integrity_ok(conn, &format!("pg/versioned {fk_check_mode:?}: pos"));
    }
}

/// Do: on `DialectKind::Postgres` + `StorageMode::Versioned`, seed `t(v INTEGER)` with 3 rows
/// (rowids `1..=3`), close and reopen the database so the in-memory PG rowid counter is empty, then
/// insert `[(100, 10), (NULL, 20)]` via row-by-row SQL, multi-row SQL literal, bound SQL, and API
/// `bulk_insert_rows` (`PostBatch` and `PerRow`), followed by 96 plain inserts.
/// Expect: every path assigns rowid `101` (never `4`) with `last_insert_rowid() == 101`, preserves
/// `(100, 10)` across all 96 follow-up inserts (`count(*) == 101`), and matches the standard
/// row-by-row SQL oracle (`T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`).
#[test]
fn r5_pg_versioned_reopen_mixed_explicit_and_null_rowid() {
    let run_reopen_case = |kind: &str| -> (Vec<Vec<Value>>, i64, i64, Vec<Vec<Value>>) {
        let db = open_db(DialectKind::Postgres, StorageMode::Versioned);
        {
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(v INTEGER)").unwrap();
            conn.execute("INSERT INTO t(v) VALUES (1001), (1002), (1003)")
                .unwrap();
            assert_rows_typed(
                &query(conn, "SELECT rowid, v FROM t ORDER BY rowid"),
                &[
                    vec![int(1), int(1001)],
                    vec![int(2), int(1002)],
                    vec![int(3), int(1003)],
                ],
                &format!("pg/versioned reopen {kind}: seeded rows"),
            );
        }

        let path = db.db_path.clone();
        let _keep_dir = db.dir;
        drop(db.conn);
        drop(db._db);

        let (_db2, conn2) =
            open_existing(&path, DialectKind::Postgres, StorageMode::Versioned, false);

        match kind {
            "oracle_row_by_row" => {
                conn2
                    .execute("INSERT INTO t(rowid, v) VALUES (100, 10)")
                    .unwrap();
                conn2
                    .execute("INSERT INTO t(rowid, v) VALUES (NULL, 20)")
                    .unwrap();
            }
            "sql_literal" => {
                conn2
                    .execute("INSERT INTO t(rowid, v) VALUES (100, 10), (NULL, 20)")
                    .unwrap();
            }
            "sql_bound" => {
                let mut stmt = conn2
                    .prepare("INSERT INTO t(rowid, v) VALUES (?, ?), (?, ?)")
                    .unwrap();
                for (i, v) in [int(100), int(10), Value::Null, int(20)]
                    .into_iter()
                    .enumerate()
                {
                    stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v)
                        .unwrap();
                }
                stmt.run_ignore_rows().unwrap();
            }
            "api_post_batch" | "api_per_row" => {
                let fk_check_mode = if kind == "api_post_batch" {
                    FkCheckMode::PostBatch
                } else {
                    FkCheckMode::PerRow
                };
                let out = conn2
                    .bulk_insert_rows(
                        "t",
                        Some(&["rowid", "v"]),
                        &[[int(100), int(10)], [Value::Null, int(20)]],
                        BulkInsertOpts { fk_check_mode },
                    )
                    .unwrap();
                assert_eq!(out.rows_inserted, 2, "pg/versioned reopen {kind}: rows");
                assert_eq!(
                    out.last_insert_rowid,
                    Some(101),
                    "pg/versioned reopen {kind}: outcome last_insert_rowid"
                );
                assert!(
                    !out.used_fast_path,
                    "pg/versioned reopen {kind}: mixed explicit+NULL must fail closed"
                );
            }
            _ => unreachable!(),
        }

        let last_rowid = conn2.last_insert_rowid();
        let after_batch = query(&conn2, "SELECT rowid, v FROM t ORDER BY rowid");

        conn2.execute("BEGIN").unwrap();
        for n in 1_i64..=96 {
            conn2
                .execute(format!("INSERT INTO t(v) VALUES ({})", 2000 + n))
                .unwrap();
        }
        conn2.execute("COMMIT").unwrap();

        let total_count = scalar_i64(&conn2, "SELECT count(*) FROM t");
        let follow_bounds = query(
            &conn2,
            "SELECT min(rowid), max(rowid) FROM t WHERE v >= 2001",
        );
        assert_rows_typed(
            &query(&conn2, "SELECT rowid, v FROM t WHERE rowid = 100"),
            &[vec![int(100), int(10)]],
            &format!(
                "pg/versioned reopen {kind}: explicit rowid 100 must survive 96 plain inserts"
            ),
        );
        assert_integrity_ok(&conn2, &format!("pg/versioned reopen {kind}"));
        (after_batch, last_rowid, total_count, follow_bounds)
    };

    let expected_after_batch = vec![
        vec![int(1), int(1001)],
        vec![int(2), int(1002)],
        vec![int(3), int(1003)],
        vec![int(100), int(10)],
        vec![int(101), int(20)],
    ];
    let expected_bounds = vec![vec![int(102), int(197)]];
    let oracle = run_reopen_case("oracle_row_by_row");
    assert_rows_typed(
        &oracle.0,
        &expected_after_batch,
        "pg/versioned reopen oracle rows",
    );
    assert_eq!(
        oracle.1, 101,
        "pg/versioned reopen oracle last_insert_rowid"
    );
    assert_eq!(oracle.2, 101, "pg/versioned reopen oracle count");
    assert_rows_typed(
        &oracle.3,
        &expected_bounds,
        "pg/versioned reopen oracle bounds",
    );

    for kind in ["sql_literal", "sql_bound", "api_post_batch", "api_per_row"] {
        let got = run_reopen_case(kind);
        assert_rows_typed(
            &got.0,
            &oracle.0,
            &format!("pg/versioned reopen {kind}: rows parity with oracle"),
        );
        assert_eq!(
            got.1, oracle.1,
            "pg/versioned reopen {kind}: last_insert_rowid parity with oracle"
        );
        assert_eq!(
            got.2, oracle.2,
            "pg/versioned reopen {kind}: count parity with oracle"
        );
        assert_rows_typed(
            &got.3,
            &oracle.3,
            &format!("pg/versioned reopen {kind}: bounds parity with oracle"),
        );
    }
}

/// Every row of `t(id, k, v)` in `id` order.
fn l3_rows(conn: &Arc<Connection>) -> Vec<Vec<Value>> {
    query(conn, "SELECT id, k, v FROM t ORDER BY id")
}

/// The row `l3_rows` reads back for `id`, worked by hand: `k = id * 10`, `v = 'v<id>'`.
fn l3_row(id: i64) -> Vec<Value> {
    vec![int(id), int(id * 10), text(format!("v{id}"))]
}

fn assert_constraint(err: LimboError, ctx: &str) {
    assert_eq!(err.sqlite_result_code(), 19, "{ctx}: {err:?}");
    assert!(
        matches!(err, LimboError::Constraint(_)),
        "{ctx}: expected Constraint, got {err:?}"
    );
}

/// `L3` (RES-SCALE10 §1.5, `T-T1.7.1`, `AC-T1.8.6`): do 500 `bulk_insert_rows` waves and then
/// 500 `bulk_insert_flat_values` waves into one table on one connection, expect exactly one
/// compiled bulk-insert program for all 1,000 waves, 1,000 fast-path runs, and every row exactly
/// as a row-by-row insert would leave it, across both dialects and all storage modes, and after
/// reopening.
#[test]
fn l3_one_program_serves_a_thousand_waves_of_rows_and_flat_values() {
    const WAVES: i64 = 500;
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;
            conn.execute(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT NOT NULL)",
            )
            .unwrap();
            assert_eq!(conn.bulk_insert_program_builds(), 0, "{ctx}");
            let runs_before = conn.bulk_insert_fast_path_runs();

            // Each wave carries two rows, the larger id first, so every wave is sorted.
            let mut expected = Vec::new();
            for wave in 0..WAVES {
                let (lo, hi) = (wave * 2 + 1, wave * 2 + 2);
                let rows = [l3_row(hi), l3_row(lo)];
                let out = conn
                    .bulk_insert_rows("t", None, &rows, BulkInsertOpts::default())
                    .unwrap();
                assert!(out.used_fast_path, "{ctx} wave {wave}");
                assert_eq!(out.rows_inserted, 2, "{ctx} wave {wave}");
                assert_eq!(out.last_insert_rowid, Some(lo), "{ctx} wave {wave}");
                expected.push(l3_row(lo));
                expected.push(l3_row(hi));
            }
            assert_eq!(conn.bulk_insert_program_builds(), 1, "{ctx}: rows waves");

            for wave in WAVES..WAVES * 2 {
                let (lo, hi) = (wave * 2 + 1, wave * 2 + 2);
                let values: Vec<Value> = l3_row(hi).into_iter().chain(l3_row(lo)).collect();
                let out = conn
                    .bulk_insert_flat_values("t", None, 3, values, BulkInsertOpts::default())
                    .unwrap();
                assert!(out.used_fast_path, "{ctx} flat wave {wave}");
                assert_eq!(out.rows_inserted, 2, "{ctx} flat wave {wave}");
                assert_eq!(out.last_insert_rowid, Some(lo), "{ctx} flat wave {wave}");
                expected.push(l3_row(lo));
                expected.push(l3_row(hi));
            }
            assert_eq!(
                conn.bulk_insert_program_builds(),
                1,
                "{ctx}: 1,000 waves compile one program"
            );
            assert_eq!(
                conn.bulk_insert_fast_path_runs(),
                runs_before + 2 * u64::try_from(WAVES).unwrap(),
                "{ctx}"
            );
            assert_rows_typed(&l3_rows(conn), &expected, &ctx);
            assert_integrity_ok(conn, &ctx);

            let TestDb {
                dir,
                db_path,
                _db,
                conn,
                ..
            } = db;
            drop(conn);
            drop(_db);
            let (_db2, conn2) = open_existing(&db_path, dialect, mode, false);
            assert_rows_typed(&l3_rows(&conn2), &expected, &format!("{ctx} reopen"));
            drop(dir);
        }
    }
}

/// `L3` (`T-T1.7.1`): a flat batch whose width is zero, is not the table's, or does not fill whole
/// rows is refused with a typed error before anything is written.
#[test]
fn l3_flat_values_refuse_rows_of_the_wrong_width() {
    let db = open_db(DialectKind::Sqlite, StorageMode::Wal);
    let conn = &db.conn;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT NOT NULL)")
        .unwrap();
    for (width, values, ctx) in [
        (0, vec![int(1)], "zero width"),
        (2, vec![int(1), int(10)], "narrower than the table"),
        (
            3,
            vec![int(1), int(10), text("v1"), int(2)],
            "partial last row",
        ),
    ] {
        let err = conn
            .bulk_insert_flat_values("t", None, width, values, BulkInsertOpts::default())
            .unwrap_err();
        assert!(matches!(err, LimboError::ParseError(_)), "{ctx}: {err:?}");
    }
    assert_eq!(scalar_i64(conn, "SELECT count(*) FROM t"), 0);
}

/// `L3` (`T-T1.7.1`, `AC-T1.8.6`): change what the kept program was compiled from between waves
/// (`PRAGMA foreign_keys`, `ALTER TABLE ADD COLUMN`, `CREATE INDEX`, `CREATE TRIGGER`,
/// `DROP TRIGGER`, `DROP TABLE` and create again), expect the next wave to compile again and to
/// behave exactly as the changed schema requires: a foreign key or unique index it enforces, a
/// trigger that makes the table ineligible and fires on the fallback, and nothing compiled for an
/// ineligible table.
#[test]
fn l3_schema_and_pragma_changes_compile_the_kept_program_again() {
    for mode in STORAGE_MODES {
        let ctx = format!("{mode:?}");
        let db = open_db(DialectKind::Sqlite, mode);
        let conn = &db.conn;
        conn.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("INSERT INTO parent VALUES (1)").unwrap();
        conn.execute(
            "CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id), a INTEGER)",
        )
        .unwrap();
        conn.execute("CREATE TABLE log(id INTEGER)").unwrap();
        conn.execute("PRAGMA foreign_keys = OFF").unwrap();
        let wave = |rows: &[Vec<Value>]| {
            conn.bulk_insert_rows("child", None, rows, BulkInsertOpts::default())
        };
        let count = |sql: &str| scalar_i64(conn, sql);

        // A missing parent is accepted while foreign keys are off, by one program.
        assert!(
            wave(&[vec![int(1), int(99), int(1)]])
                .unwrap()
                .used_fast_path,
            "{ctx}"
        );
        assert!(
            wave(&[vec![int(2), int(99), int(2)]])
                .unwrap()
                .used_fast_path,
            "{ctx}"
        );
        assert_eq!(conn.bulk_insert_program_builds(), 1, "{ctx}");

        conn.execute("PRAGMA foreign_keys = ON").unwrap();
        assert_fk_err(
            wave(&[vec![int(3), int(99), int(3)]]).unwrap_err(),
            &format!("{ctx}: foreign keys on"),
        );
        assert_eq!(conn.bulk_insert_program_builds(), 2, "{ctx}");
        assert!(
            wave(&[vec![int(3), int(1), int(3)]])
                .unwrap()
                .used_fast_path,
            "{ctx}"
        );
        assert_eq!(conn.bulk_insert_program_builds(), 2, "{ctx}");

        conn.execute("PRAGMA foreign_keys = OFF").unwrap();
        assert!(
            wave(&[vec![int(4), int(99), int(4)]])
                .unwrap()
                .used_fast_path,
            "{ctx}"
        );
        assert_eq!(conn.bulk_insert_program_builds(), 3, "{ctx}");
        assert_eq!(count("SELECT count(*) FROM child"), 4, "{ctx}");

        conn.execute("ALTER TABLE child ADD COLUMN extra TEXT DEFAULT 'x'")
            .unwrap();
        let err = wave(&[vec![int(5), int(1), int(5)]]).unwrap_err();
        assert!(matches!(err, LimboError::ParseError(_)), "{ctx}: {err:?}");
        assert!(
            wave(&[vec![int(5), int(1), int(5), text("e5")]])
                .unwrap()
                .used_fast_path
        );
        assert_eq!(conn.bulk_insert_program_builds(), 4, "{ctx}");
        assert_rows_typed(
            &query(
                conn,
                "SELECT id, extra FROM child WHERE id >= 4 ORDER BY id",
            ),
            &[vec![int(4), text("x")], vec![int(5), text("e5")]],
            &format!("{ctx}: added column"),
        );

        conn.execute("CREATE UNIQUE INDEX child_a ON child(a)")
            .unwrap();
        assert_unique_err(
            wave(&[vec![int(6), int(1), int(5), text("e6")]]).unwrap_err(),
            "child.a",
            &format!("{ctx}: unique index"),
        );
        assert_eq!(conn.bulk_insert_program_builds(), 5, "{ctx}");
        assert_eq!(count("SELECT count(*) FROM child"), 5, "{ctx}");

        conn.execute(
            "CREATE TRIGGER child_log AFTER INSERT ON child BEGIN INSERT INTO log VALUES (new.id); END",
        )
        .unwrap();
        let out = wave(&[vec![int(7), int(1), int(7), text("e7")]]).unwrap();
        assert!(
            !out.used_fast_path,
            "{ctx}: a trigger makes the table ineligible"
        );
        assert_eq!(out.rows_inserted, 1, "{ctx}");
        assert_eq!(
            count("SELECT count(*) FROM log WHERE id = 7"),
            1,
            "{ctx}: trigger fired"
        );
        assert_eq!(
            conn.bulk_insert_program_builds(),
            5,
            "{ctx}: nothing compiled"
        );

        conn.execute("DROP TRIGGER child_log").unwrap();
        assert!(
            wave(&[vec![int(8), int(1), int(8), text("e8")]])
                .unwrap()
                .used_fast_path
        );
        assert_eq!(
            count("SELECT count(*) FROM log"),
            1,
            "{ctx}: no trigger fired"
        );
        assert_eq!(conn.bulk_insert_program_builds(), 6, "{ctx}");

        conn.execute("DROP TABLE child").unwrap();
        conn.execute("CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER, a INTEGER UNIQUE)")
            .unwrap();
        assert!(
            wave(&[vec![int(9), int(1), int(9)]])
                .unwrap()
                .used_fast_path,
            "{ctx}"
        );
        assert_eq!(conn.bulk_insert_program_builds(), 7, "{ctx}");
        assert_rows_typed(
            &query(conn, "SELECT id, pid, a FROM child ORDER BY id"),
            &[vec![int(9), int(1), int(9)]],
            &format!("{ctx}: recreated table"),
        );
        assert_integrity_ok(conn, &ctx);
    }
}

/// `L3` (`T-T1.7.1`, `AC-T1.8.6`): fail waves on `UNIQUE`, `NOT NULL` and `CHECK`, roll a wave
/// back to a `SAVEPOINT`, and roll back an explicit transaction, all on one kept program; expect
/// each failed or rolled-back wave to leave no row, each later wave to insert exactly its own rows,
/// no recompilation but the one a savepoint rollback asks of every prepared program, and the same
/// rows after reopening, across both dialects and all storage modes.
#[test]
fn l3_failed_and_rolled_back_waves_leave_no_rows_for_the_next_wave() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;
            conn.execute(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT NOT NULL CHECK (v <> 'bad'))",
            )
            .unwrap();
            let rows_wave = |ids: &[i64]| {
                let rows: Vec<Vec<Value>> = ids.iter().map(|id| l3_row(*id)).collect();
                conn.bulk_insert_rows("t", None, &rows, BulkInsertOpts::default())
            };

            rows_wave(&[2, 1]).unwrap();
            let duplicate_k = [l3_row(4), vec![int(3), int(10), text("v3")]];
            assert_constraint(
                conn.bulk_insert_rows("t", None, &duplicate_k, BulkInsertOpts::default())
                    .unwrap_err(),
                &format!("{ctx}: unique"),
            );
            let null_v = [l3_row(4), vec![int(3), int(30), Value::Null]];
            assert_constraint(
                conn.bulk_insert_rows("t", None, &null_v, BulkInsertOpts::default())
                    .unwrap_err(),
                &format!("{ctx}: not null"),
            );
            let bad_v = [l3_row(4), vec![int(3), int(30), text("bad")]];
            assert_constraint(
                conn.bulk_insert_rows("t", None, &bad_v, BulkInsertOpts::default())
                    .unwrap_err(),
                &format!("{ctx}: check"),
            );
            let flat_duplicate: Vec<Value> = l3_row(4)
                .into_iter()
                .chain([int(3), int(20), text("v3")])
                .collect();
            assert_constraint(
                conn.bulk_insert_flat_values(
                    "t",
                    None,
                    3,
                    flat_duplicate,
                    BulkInsertOpts::default(),
                )
                .unwrap_err(),
                &format!("{ctx}: flat unique"),
            );
            assert_rows_typed(&l3_rows(conn), &[l3_row(1), l3_row(2)], &ctx);

            let out = rows_wave(&[4, 3]).unwrap();
            assert_eq!(out.rows_inserted, 2, "{ctx}");
            assert_rows_typed(
                &l3_rows(conn),
                &[l3_row(1), l3_row(2), l3_row(3), l3_row(4)],
                &format!("{ctx}: the wave after failures inserts its own rows"),
            );
            assert_eq!(
                conn.bulk_insert_program_builds(),
                1,
                "{ctx}: failed waves keep the program"
            );

            conn.execute("BEGIN").unwrap();
            rows_wave(&[5, 6]).unwrap();
            conn.execute("SAVEPOINT s").unwrap();
            rows_wave(&[7, 8]).unwrap();
            assert_eq!(
                conn.bulk_insert_program_builds(),
                1,
                "{ctx}: in a savepoint"
            );
            // A savepoint rollback restores the schema snapshot and bumps the prepare-context
            // generation (`vdbe/execute.rs`, `op_savepoint`), so every prepared program, this one
            // included, compiles again once.
            conn.execute("ROLLBACK TO SAVEPOINT s").unwrap();
            conn.execute("RELEASE SAVEPOINT s").unwrap();
            rows_wave(&[9]).unwrap();
            conn.execute("COMMIT").unwrap();
            assert_eq!(
                conn.bulk_insert_program_builds(),
                2,
                "{ctx}: after ROLLBACK TO"
            );

            conn.execute("BEGIN").unwrap();
            rows_wave(&[10]).unwrap();
            conn.execute("ROLLBACK").unwrap();
            rows_wave(&[11]).unwrap();

            let expected: Vec<Vec<Value>> =
                [1, 2, 3, 4, 5, 6, 9, 11].into_iter().map(l3_row).collect();
            assert_rows_typed(&l3_rows(conn), &expected, &format!("{ctx}: transactions"));
            assert_eq!(
                conn.bulk_insert_program_builds(),
                2,
                "{ctx}: ROLLBACK and later waves keep the program"
            );
            assert_integrity_ok(conn, &ctx);

            let TestDb {
                dir,
                db_path,
                _db,
                conn,
                ..
            } = db;
            drop(conn);
            drop(_db);
            let (_db2, conn2) = open_existing(&db_path, dialect, mode, false);
            assert_rows_typed(&l3_rows(&conn2), &expected, &format!("{ctx} reopen"));
            drop(dir);
        }
    }
}

fn connect_like(db: &TestDb) -> Arc<Connection> {
    let opts = match db.mode {
        StorageMode::Wal | StorageMode::PagerMvcc => ConnectOpts::new(),
        StorageMode::Versioned => ConnectOpts::new().with_versioned_storage(),
    };
    db._db.connect(opts).unwrap()
}

/// `L3` (REV-W3-BULK-L3-GEMINI P2 #2, `T-T1.7.1`, `AC-T1.8.6`): after another connection runs
/// unrelated DDL (`CREATE TABLE`) between waves, do `bulk_insert_rows` and
/// `bulk_insert_flat_values` waves on the first connection; expect every wave to insert exactly
/// its rows on the fast path with no `InternalError`, and a duplicate key after more DDL to fail
/// with the `UNIQUE` error on `t.k`, in WAL, MVCC and versioned storage.
#[test]
fn l3_another_connections_ddl_never_breaks_the_kept_program() {
    for mode in STORAGE_MODES {
        let ctx = format!("{mode:?}");
        let db = open_db(DialectKind::Sqlite, mode);
        let conn = &db.conn;
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT NOT NULL)")
            .unwrap();
        let other = connect_like(&db);

        let out = conn
            .bulk_insert_rows("t", None, &[l3_row(1)], BulkInsertOpts::default())
            .unwrap();
        assert!(out.used_fast_path, "{ctx}: first wave");

        other
            .execute("CREATE TABLE unrelated_a(x INTEGER)")
            .unwrap();
        let out = conn
            .bulk_insert_rows("t", None, &[l3_row(2)], BulkInsertOpts::default())
            .unwrap_or_else(|e| panic!("{ctx}: rows wave after DDL: {e:?}"));
        assert!(out.used_fast_path, "{ctx}: rows wave after DDL");
        assert_eq!(out.rows_inserted, 1, "{ctx}");

        other
            .execute("CREATE TABLE unrelated_b(x INTEGER)")
            .unwrap();
        let out = conn
            .bulk_insert_flat_values("t", None, 3, l3_row(3), BulkInsertOpts::default())
            .unwrap_or_else(|e| panic!("{ctx}: flat wave after DDL: {e:?}"));
        assert!(out.used_fast_path, "{ctx}: flat wave after DDL");
        assert_eq!(out.last_insert_rowid, Some(3), "{ctx}");

        let out = conn
            .bulk_insert_rows("t", None, &[l3_row(4)], BulkInsertOpts::default())
            .unwrap();
        assert!(out.used_fast_path, "{ctx}: wave with no DDL before it");

        other
            .execute("CREATE TABLE unrelated_c(x INTEGER)")
            .unwrap();
        let duplicate_k = vec![int(5), int(10), text("dup")];
        assert_unique_err(
            conn.bulk_insert_rows("t", None, &[duplicate_k], BulkInsertOpts::default())
                .unwrap_err(),
            "t.k",
            &format!("{ctx}: duplicate k after DDL"),
        );
        other
            .execute("CREATE TABLE unrelated_d(x INTEGER)")
            .unwrap();
        let duplicate_flat = vec![int(6), int(20), text("dup")];
        assert_unique_err(
            conn.bulk_insert_flat_values("t", None, 3, duplicate_flat, BulkInsertOpts::default())
                .unwrap_err(),
            "t.k",
            &format!("{ctx}: duplicate flat k after DDL"),
        );

        let expected: Vec<Vec<Value>> = (1..=4).map(l3_row).collect();
        assert_rows_typed(&l3_rows(conn), &expected, &ctx);
        assert_rows_typed(&l3_rows(&other), &expected, &format!("{ctx}: other"));
        assert_integrity_ok(conn, &ctx);
    }
}

/// `L3` (REV-W3-BULK-L3-GEMINI P4 #1, `T-T1.7.1`): on a backend whose rowids are allocated
/// outside the rollback boundary (MVCC, PostgreSQL on versioned storage), insert into a table with
/// automatic rowids and a `UNIQUE` column, on which every batch must fail closed; expect the rows
/// inserted by the fallback and no fast-path program compiled, while the same table in WAL mode
/// runs the fast path on one program.
#[test]
fn l3_a_table_that_always_falls_back_compiles_no_program() {
    for (dialect, mode, always_falls_back) in [
        (DialectKind::Sqlite, StorageMode::PagerMvcc, true),
        (DialectKind::Postgres, StorageMode::Versioned, true),
        (DialectKind::Sqlite, StorageMode::Wal, false),
    ] {
        let ctx = format!("{dialect:?}/{mode:?}");
        let db = open_db(dialect, mode);
        let conn = &db.conn;
        conn.execute("CREATE TABLE auto_t(k INTEGER UNIQUE, v TEXT)")
            .unwrap();
        for wave in 0..3_i64 {
            let rows = [
                vec![int(wave * 2), text("a")],
                vec![int(wave * 2 + 1), text("b")],
            ];
            let out = conn
                .bulk_insert_rows("auto_t", None, &rows, BulkInsertOpts::default())
                .unwrap();
            assert_eq!(out.rows_inserted, 2, "{ctx} wave {wave}");
            assert_eq!(out.used_fast_path, !always_falls_back, "{ctx} wave {wave}");
        }
        assert_eq!(
            conn.bulk_insert_program_builds(),
            u64::from(!always_falls_back),
            "{ctx}"
        );
        assert_eq!(scalar_i64(conn, "SELECT count(*) FROM auto_t"), 6, "{ctx}");
        assert_eq!(
            scalar_i64(conn, "SELECT count(DISTINCT k) FROM auto_t"),
            6,
            "{ctx}"
        );
    }
}

/// `L3` (REV-W3-BULK-L3-GEMINI P4 #2, `T-T1.7.1`, `AC-T1.8.6`): create a TEMP table that shadows
/// `main.t`, then drop it, then put a TEMP trigger on `main.t` and drop it; expect each wave to
/// land in the table the unqualified name resolves to at that moment, the trigger to fire on the
/// waves it exists for and not after, and each change to compile the program again.
#[test]
fn l3_temp_tables_and_triggers_redirect_the_kept_program() {
    let db = open_db(DialectKind::Sqlite, StorageMode::Wal);
    let conn = &db.conn;
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT NOT NULL)")
        .unwrap();
    let wave = |id: i64| {
        conn.bulk_insert_rows("t", None, &[l3_row(id)], BulkInsertOpts::default())
            .unwrap()
    };
    let count = |sql: &str| scalar_i64(conn, sql);

    assert!(wave(1).used_fast_path);
    assert_eq!(conn.bulk_insert_program_builds(), 1);

    conn.execute("CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT NOT NULL)")
        .unwrap();
    assert!(wave(2).used_fast_path);
    assert_eq!(
        count("SELECT count(*) FROM temp.t"),
        1,
        "shadowed into temp.t"
    );
    assert_eq!(count("SELECT count(*) FROM main.t"), 1, "main.t untouched");
    assert_eq!(conn.bulk_insert_program_builds(), 2);

    conn.execute("DROP TABLE temp.t").unwrap();
    assert!(wave(3).used_fast_path);
    assert_eq!(count("SELECT count(*) FROM main.t"), 2, "main.t again");
    assert_eq!(conn.bulk_insert_program_builds(), 3);

    conn.execute("CREATE TEMP TABLE log(id INTEGER)").unwrap();
    conn.execute(
        "CREATE TEMP TRIGGER t_log AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.id); END",
    )
    .unwrap();
    let out = wave(4);
    assert!(
        !out.used_fast_path,
        "a TEMP trigger makes main.t ineligible"
    );
    assert_eq!(
        count("SELECT count(*) FROM temp.log WHERE id = 4"),
        1,
        "trigger fired"
    );

    conn.execute("DROP TRIGGER t_log").unwrap();
    assert!(wave(5).used_fast_path);
    assert_eq!(
        count("SELECT count(*) FROM temp.log"),
        1,
        "no trigger after the drop"
    );
    assert_eq!(count("SELECT count(*) FROM main.t"), 4);
    assert_rows_typed(
        &query(conn, "SELECT id, k, v FROM main.t ORDER BY id"),
        &[l3_row(1), l3_row(3), l3_row(4), l3_row(5)],
        "main.t rows",
    );
    assert_integrity_ok(conn, "temp");
}

/// `L3` (REV-W3-BULK-L3-GEMINI P4 #2, `T-T1.7.1`): run fast-path, failed and fallback waves on a
/// connection, then drop it; expect nothing it keeps (its bulk-insert program among them) to hold
/// the connection alive, in every storage mode.
#[test]
fn l3_a_connection_with_a_kept_program_is_dropped_with_its_last_handle() {
    for mode in STORAGE_MODES {
        let ctx = format!("{mode:?}");
        let db = open_db(DialectKind::Sqlite, mode);
        db.conn
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT NOT NULL)")
            .unwrap();
        let conn = connect_like(&db);
        assert!(
            conn.bulk_insert_rows("t", None, &[l3_row(1)], BulkInsertOpts::default())
                .unwrap()
                .used_fast_path,
            "{ctx}"
        );
        assert!(conn
            .bulk_insert_flat_values("t", None, 3, l3_row(1), BulkInsertOpts::default())
            .is_err());
        assert!(
            conn.bulk_insert_flat_values("t", None, 3, l3_row(2), BulkInsertOpts::default())
                .unwrap()
                .used_fast_path,
            "{ctx}"
        );
        assert_eq!(conn.bulk_insert_program_builds(), 1, "{ctx}");
        let weak = Arc::downgrade(&conn);
        drop(conn);
        assert!(
            weak.upgrade().is_none(),
            "{ctx}: connection outlived its last handle"
        );
        assert_eq!(scalar_i64(&db.conn, "SELECT count(*) FROM t"), 2, "{ctx}");
    }
}
