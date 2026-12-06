//! Conformance, ACID, fast-path, and differential oracle suite for sorted-batch bulk upsert
//! (`INSERT OR IGNORE`, `ON CONFLICT DO NOTHING`, `ON CONFLICT(<target>) DO NOTHING`,
//! `ON CONFLICT(<target>) DO UPDATE`, `INSERT OR REPLACE`) and PostgreSQL 19 SQLSTATE `21000`
//! (`cardinality_violation`) enforcement across both `Insn::BulkInsert` and standard VDBE
//! (`W4-B3`, `T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`).

use amphora_engine::io::{FileId, FileSyncType};
use amphora_engine::{
    Buffer, Clock, Completion, ConnectOpts, Connection, Database, DatabaseOpts, Dialect, File,
    LimboError, MemoryIO, MonotonicInstant, Numeric, OpenFlags, OpenOptions, PlatformIO,
    PostgresDialect, SqliteDialect, StepResult, Value, WallClockInstant, IO,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;

struct CountingAlloc;

thread_local! {
    static ALLOC_COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOC_COUNT: Cell<u64> = const { Cell::new(0) };
    static ALLOC_BYTES: Cell<u64> = const { Cell::new(0) };
    static DEALLOC_BYTES: Cell<u64> = const { Cell::new(0) };
    static LIVE_BYTES: Cell<i64> = const { Cell::new(0) };
    static PEAK_LIVE_BYTES: Cell<i64> = const { Cell::new(0) };
}

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOC_COUNTING.try_with(|on| {
            if on.get() {
                let sz = layout.size() as u64;
                let _ = ALLOC_COUNT.try_with(|n| n.set(n.get() + 1));
                let _ = ALLOC_BYTES.try_with(|b| b.set(b.get() + sz));
                let _ = LIVE_BYTES.try_with(|live| {
                    let next = live.get() + sz as i64;
                    live.set(next);
                    let _ = PEAK_LIVE_BYTES.try_with(|peak| {
                        if next > peak.get() {
                            peak.set(next);
                        }
                    });
                });
            }
        });
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let _ = ALLOC_COUNTING.try_with(|on| {
            if on.get() {
                let sz = layout.size() as u64;
                let _ = DEALLOC_BYTES.try_with(|b| b.set(b.get() + sz));
                let _ = LIVE_BYTES.try_with(|live| live.set(live.get() - sz as i64));
            }
        });
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = ALLOC_COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOC_COUNT.try_with(|n| n.set(n.get() + 1));
                let _ = ALLOC_BYTES.try_with(|b| b.set(b.get() + new_size as u64));
                let _ = LIVE_BYTES.try_with(|live| {
                    let next = live.get() + new_size as i64 - layout.size() as i64;
                    live.set(next);
                    let _ = PEAK_LIVE_BYTES.try_with(|peak| {
                        if next > peak.get() {
                            peak.set(next);
                        }
                    });
                });
            }
        });
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

fn count_thread_allocs<T>(work: impl FnOnce() -> T) -> (T, u64, u64) {
    ALLOC_COUNT.with(|n| n.set(0));
    ALLOC_BYTES.with(|b| b.set(0));
    DEALLOC_BYTES.with(|b| b.set(0));
    LIVE_BYTES.with(|l| l.set(0));
    PEAK_LIVE_BYTES.with(|p| p.set(0));
    ALLOC_COUNTING.with(|on| on.set(true));
    let out = work();
    ALLOC_COUNTING.with(|on| on.set(false));
    let count = ALLOC_COUNT.with(Cell::get);
    let bytes = ALLOC_BYTES.with(Cell::get);
    (out, count, bytes)
}

fn count_thread_peak_live_bytes<T>(work: impl FnOnce() -> T) -> (T, u64) {
    ALLOC_COUNT.with(|n| n.set(0));
    ALLOC_BYTES.with(|b| b.set(0));
    DEALLOC_BYTES.with(|b| b.set(0));
    LIVE_BYTES.with(|l| l.set(0));
    PEAK_LIVE_BYTES.with(|p| p.set(0));
    ALLOC_COUNTING.with(|on| on.set(true));
    let out = work();
    ALLOC_COUNTING.with(|on| on.set(false));
    let peak = PEAK_LIVE_BYTES.with(Cell::get).max(0) as u64;
    (out, peak)
}

fn count_thread_dealloc_bytes<T>(work: impl FnOnce() -> T) -> (T, u64) {
    ALLOC_COUNT.with(|n| n.set(0));
    ALLOC_BYTES.with(|b| b.set(0));
    DEALLOC_BYTES.with(|b| b.set(0));
    ALLOC_COUNTING.with(|on| on.set(true));
    let out = work();
    ALLOC_COUNTING.with(|on| on.set(false));
    let dealloc = DEALLOC_BYTES.with(Cell::get);
    (out, dealloc)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DialectKind {
    Sqlite,
    Postgres,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    _dir: TempDir,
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

fn open_db(dialect: DialectKind, mode: StorageMode) -> TestDb {
    let dir = TempDir::new().unwrap();
    let db_path = dir
        .path()
        .join("bulk_upsert.db")
        .to_str()
        .unwrap()
        .to_string();
    let (db, conn) = open_existing(&db_path, dialect, mode, true);
    TestDb {
        _dir: dir,
        db_path,
        dialect,
        mode,
        _db: db,
        conn,
    }
}

impl TestDb {
    fn reopen(self) -> Self {
        let TestDb {
            _dir,
            db_path,
            dialect,
            mode,
            _db,
            conn,
        } = self;
        drop(conn);
        drop(_db);
        let (db, conn) = open_existing(&db_path, dialect, mode, false);
        TestDb {
            _dir,
            db_path,
            dialect,
            mode,
            _db: db,
            conn,
        }
    }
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
    assert_eq!(
        actual.len(),
        expected.len(),
        "{ctx}: row count mismatch (actual={actual:?}, expected={expected:?})"
    );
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

fn assert_pg_21000(err: LimboError, ctx: &str) {
    match err {
        LimboError::Postgres { sqlstate, message } => {
            assert_eq!(
                sqlstate, "21000",
                "{ctx}: expected SQLSTATE 21000, got {sqlstate} ({message})"
            );
            assert!(
                message.contains("cannot affect row a second time"),
                "{ctx}: unexpected 21000 message: {message}"
            );
        }
        other => panic!("{ctx}: expected LimboError::Postgres(21000), got {other:?}"),
    }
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
                "{ctx}: expected CHECK error containing `{expected_substr}`, got `{msg}`"
            );
        }
        other => panic!("{ctx}: expected Constraint(CHECK), got {other:?}"),
    }
}

fn assert_datatype_mismatch(err: LimboError, ctx: &str) {
    match err {
        LimboError::Constraint(msg) => {
            assert_eq!(msg, "datatype mismatch", "{ctx}: unexpected message");
        }
        other => panic!("{ctx}: expected datatype mismatch, got {other:?}"),
    }
}

/// Executes `sql` on an eligible table (`fast_conn`) and an identically seeded table forced onto
/// standard VDBE via a no-op `AFTER INSERT` trigger (`ref_conn`), asserting fast-path non-vacuity
/// and exact parity of rows, `changes()`, `total_changes()`, `last_insert_rowid()`, and integrity.
fn assert_differential_ok(
    fast_conn: &Arc<Connection>,
    ref_conn: &Arc<Connection>,
    sql: &str,
    verify_sql: &str,
    expect_fast_path: bool,
    ctx: &str,
) {
    let fast_runs_before = fast_conn.bulk_insert_fast_path_runs();
    let ref_runs_before = ref_conn.bulk_insert_fast_path_runs();
    assert_eq!(
        explain_has_bulk_insert(fast_conn, sql),
        expect_fast_path,
        "{ctx}: EXPLAIN BulkInsert mismatch for `{sql}`"
    );
    assert!(
        !explain_has_bulk_insert(ref_conn, sql),
        "{ctx}: reference triggered table must stay on standard VDBE for `{sql}`"
    );

    fast_conn.execute(sql).unwrap();
    ref_conn.execute(sql).unwrap();

    let expected_fast_runs = if expect_fast_path {
        fast_runs_before + 1
    } else {
        fast_runs_before
    };
    assert_eq!(
        fast_conn.bulk_insert_fast_path_runs(),
        expected_fast_runs,
        "{ctx}: fast-path counter mismatch for `{sql}`"
    );
    assert_eq!(
        ref_conn.bulk_insert_fast_path_runs(),
        ref_runs_before,
        "{ctx}: reference counter must not increment for `{sql}`"
    );

    assert_eq!(
        fast_conn.changes(),
        ref_conn.changes(),
        "{ctx}: changes() mismatch for `{sql}`"
    );
    assert_eq!(
        scalar_i64(fast_conn, "SELECT changes()"),
        scalar_i64(ref_conn, "SELECT changes()"),
        "{ctx}: SQL changes() mismatch for `{sql}`"
    );
    assert_eq!(
        fast_conn.total_changes(),
        ref_conn.total_changes(),
        "{ctx}: total_changes() mismatch for `{sql}`"
    );
    assert_eq!(
        fast_conn.last_insert_rowid(),
        ref_conn.last_insert_rowid(),
        "{ctx}: last_insert_rowid() mismatch for `{sql}`"
    );

    let fast_rows = query(fast_conn, verify_sql);
    let ref_rows = query(ref_conn, verify_sql);
    assert_rows_typed(&fast_rows, &ref_rows, &format!("{ctx}: rows after `{sql}`"));
    assert_integrity_ok(fast_conn, ctx);
    assert_integrity_ok(ref_conn, ctx);
}

/// Do: execute eligible `INSERT OR IGNORE`, `ON CONFLICT DO NOTHING`,
/// `ON CONFLICT(<target>) DO NOTHING`, `ON CONFLICT(<target>) DO UPDATE`, and `INSERT OR REPLACE`
/// batches across SQLite 3.54.1 and PostgreSQL 19 on WAL, Pager MVCC, and Versioned storage, then
/// reopen each database from disk.
/// Expect: every eligible batch emits `BulkInsert`, increments `bulk_insert_fast_path_runs()`,
/// produces exact final rows and counters, passes `PRAGMA integrity_check`, and survives reopen.
#[test]
fn fast_path_executes_for_all_eligible_conflict_modes_and_survives_reopen() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;

            conn.execute(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, v TEXT, score INTEGER)",
            )
            .unwrap();
            conn.execute("CREATE INDEX idx_t_score ON t(score)")
                .unwrap();

            let mut expected_runs = 0u64;

            // 1. Plain seed via BulkInsert.
            conn.execute("INSERT INTO t VALUES (10, 100, 'init10', 1), (20, 200, 'init20', 2)")
                .unwrap();
            expected_runs += 1;
            assert_eq!(conn.bulk_insert_fast_path_runs(), expected_runs, "{ctx}");

            // 2. Untargeted ON CONFLICT DO NOTHING.
            let sql_dn = "INSERT INTO t VALUES (30, 100, 'skip_u', 9), (10, 300, 'skip_pk', 9), (25, 250, 'ok25', 5) ON CONFLICT DO NOTHING";
            assert!(explain_has_bulk_insert(conn, sql_dn), "{ctx}: DO NOTHING");
            conn.execute(sql_dn).unwrap();
            expected_runs += 1;
            assert_eq!(conn.bulk_insert_fast_path_runs(), expected_runs, "{ctx}");
            assert_eq!(conn.changes(), 1, "{ctx}: DO NOTHING changes");
            assert_eq!(conn.last_insert_rowid(), 25, "{ctx}: DO NOTHING last_rowid");

            // 3. Targeted ON CONFLICT(u) DO NOTHING.
            let sql_tdn = "INSERT INTO t VALUES (40, 250, 'skip_u250', 9), (15, 150, 'ok15', 3) ON CONFLICT(u) DO NOTHING";
            assert!(
                explain_has_bulk_insert(conn, sql_tdn),
                "{ctx}: targeted DO NOTHING"
            );
            conn.execute(sql_tdn).unwrap();
            expected_runs += 1;
            assert_eq!(conn.bulk_insert_fast_path_runs(), expected_runs, "{ctx}");
            assert_eq!(conn.changes(), 1, "{ctx}: targeted DO NOTHING changes");
            assert_eq!(conn.last_insert_rowid(), 15, "{ctx}");

            // 4. Targeted ON CONFLICT(id) DO UPDATE updating both indexed (`score`) & non-indexed (`v`).
            let sql_du_pk = "INSERT INTO t VALUES (20, 999, 'upd20', 50), (5, 50, 'new5', 7), (10, 888, 'upd10', 40) ON CONFLICT(id) DO UPDATE SET v = t.v || ':' || excluded.v, score = t.score + excluded.score";
            assert!(
                explain_has_bulk_insert(conn, sql_du_pk),
                "{ctx}: PK DO UPDATE"
            );
            conn.execute(sql_du_pk).unwrap();
            expected_runs += 1;
            assert_eq!(conn.bulk_insert_fast_path_runs(), expected_runs, "{ctx}");
            assert_eq!(conn.changes(), 3, "{ctx}: PK DO UPDATE changes");
            // Row (5, 50, ...) was the last INSERTed row; (10, ...) was an UPDATE.
            assert_eq!(
                conn.last_insert_rowid(),
                5,
                "{ctx}: PK DO UPDATE last_rowid"
            );

            // 5. Targeted ON CONFLICT(u) DO UPDATE (secondary unique index target).
            let sql_du_u = "INSERT INTO t VALUES (99, 150, 'u_upd15', 10), (35, 350, 'new35', 8) ON CONFLICT(u) DO UPDATE SET v = excluded.v, score = t.score + excluded.score";
            assert!(
                explain_has_bulk_insert(conn, sql_du_u),
                "{ctx}: secondary UNIQUE DO UPDATE"
            );
            conn.execute(sql_du_u).unwrap();
            expected_runs += 1;
            assert_eq!(conn.bulk_insert_fast_path_runs(), expected_runs, "{ctx}");
            assert_eq!(conn.changes(), 2, "{ctx}");
            assert_eq!(conn.last_insert_rowid(), 35, "{ctx}");

            // 6. SQLite-only OR IGNORE and OR REPLACE (PK-only + non-unique index).
            if matches!(dialect, DialectKind::Sqlite) {
                let sql_ign =
                    "INSERT OR IGNORE INTO t VALUES (10, 999, 'skip', 1), (45, 450, 'ok45', 4)";
                assert!(explain_has_bulk_insert(conn, sql_ign), "{ctx}: OR IGNORE");
                conn.execute(sql_ign).unwrap();
                expected_runs += 1;
                assert_eq!(conn.bulk_insert_fast_path_runs(), expected_runs, "{ctx}");
                assert_eq!(conn.changes(), 1, "{ctx}");

                conn.execute("CREATE TABLE rep(id INTEGER PRIMARY KEY, tag TEXT, score INTEGER)")
                    .unwrap();
                conn.execute("CREATE INDEX idx_rep_score ON rep(score)")
                    .unwrap();
                conn.execute("INSERT INTO rep VALUES (1, 'old1', 10), (2, 'old2', 20)")
                    .unwrap();
                expected_runs += 1;

                let sql_rep = "INSERT OR REPLACE INTO rep VALUES (2, 'new2', 200), (3, 'new3', 30), (1, 'new1', 100)";
                assert!(explain_has_bulk_insert(conn, sql_rep), "{ctx}: OR REPLACE");
                conn.execute(sql_rep).unwrap();
                expected_runs += 1;
                assert_eq!(conn.bulk_insert_fast_path_runs(), expected_runs, "{ctx}");
                assert_eq!(conn.changes(), 3, "{ctx}: OR REPLACE changes");
                assert_eq!(conn.last_insert_rowid(), 1, "{ctx}: OR REPLACE last_rowid");
            }

            let expected_t = if matches!(dialect, DialectKind::Sqlite) {
                vec![
                    vec![int(5), int(50), text("new5"), int(7)],
                    vec![int(10), int(100), text("init10:upd10"), int(41)],
                    vec![int(15), int(150), text("u_upd15"), int(13)],
                    vec![int(20), int(200), text("init20:upd20"), int(52)],
                    vec![int(25), int(250), text("ok25"), int(5)],
                    vec![int(35), int(350), text("new35"), int(8)],
                    vec![int(45), int(450), text("ok45"), int(4)],
                ]
            } else {
                vec![
                    vec![int(5), int(50), text("new5"), int(7)],
                    vec![int(10), int(100), text("init10:upd10"), int(41)],
                    vec![int(15), int(150), text("u_upd15"), int(13)],
                    vec![int(20), int(200), text("init20:upd20"), int(52)],
                    vec![int(25), int(250), text("ok25"), int(5)],
                    vec![int(35), int(350), text("new35"), int(8)],
                ]
            };

            assert_rows_typed(
                &query(conn, "SELECT id, u, v, score FROM t ORDER BY id"),
                &expected_t,
                &format!("{ctx}: pre-reopen t"),
            );
            // Verify non-unique index on `score` reflects updated entries cleanly.
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id, score FROM t WHERE score >= 40 ORDER BY score, id",
                ),
                &[vec![int(10), int(41)], vec![int(20), int(52)]],
                &format!("{ctx}: updated index lookup"),
            );
            assert_integrity_ok(conn, &format!("{ctx} pre-reopen"));

            // Reopen durability check.
            let reopened = db.reopen();
            assert_rows_typed(
                &query(&reopened.conn, "SELECT id, u, v, score FROM t ORDER BY id"),
                &expected_t,
                &format!("{ctx}: post-reopen t"),
            );
            if matches!(dialect, DialectKind::Sqlite) {
                assert_rows_typed(
                    &query(
                        &reopened.conn,
                        "SELECT id, tag, score FROM rep ORDER BY score",
                    ),
                    &[
                        vec![int(3), text("new3"), int(30)],
                        vec![int(1), text("new1"), int(100)],
                        vec![int(2), text("new2"), int(200)],
                    ],
                    &format!("{ctx}: post-reopen rep index order"),
                );
            }
            assert_integrity_ok(&reopened.conn, &format!("{ctx} post-reopen"));
        }
    }
}

/// Do: run differential comparisons of unsorted multi-unique `ON CONFLICT DO NOTHING` and
/// `INSERT OR IGNORE` batches (chains, collations, NULL distinctness, numeric equivalence,
/// all-suppressed batches, and auto-rowid preservation) between `BulkInsert` and standard VDBE.
/// Expect: identical rows, `changes()`, `total_changes()`, `last_insert_rowid()`, and integrity.
#[test]
fn differential_unsorted_multi_unique_do_nothing_and_or_ignore_vs_standard_vdbe() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");
            let fast = open_db(dialect, mode);
            let refdb = open_db(dialect, mode);

            let ddl = [
                "CREATE TABLE u(id INTEGER PRIMARY KEY, u1 TEXT COLLATE NOCASE UNIQUE, u2 INTEGER UNIQUE, u3 REAL UNIQUE)",
                "CREATE INDEX idx_u_u2 ON u(u2)",
            ];
            for sql in ddl {
                fast.conn.execute(sql).unwrap();
                refdb.conn.execute(sql).unwrap();
            }
            refdb
                .conn
                .execute("CREATE TRIGGER ref_noop AFTER INSERT ON u BEGIN SELECT 1; END")
                .unwrap();

            let verify = "SELECT id, u1, u2, u3 FROM u ORDER BY id";

            // Unsorted PK + NOCASE collision + chained suppression:
            // Row 0 (30, 'Alpha', 1, 1.0) survives.
            // Row 1 (10, 'ALPHA', 2, 2.0) suppressed on NOCASE u1 -> must NOT claim u2=2 or u3=2.0!
            // Row 2 (20, 'beta', 2, 2.0) survives because row 1 was suppressed!
            // Row 3 (25, 'gamma', 3, 2) suppressed because 2 == 2.0 in u3!
            // Row 4 (40, NULL, NULL, NULL) survives (NULLs distinct).
            // Row 5 (5, NULL, NULL, NULL) survives (NULLs distinct).
            assert_differential_ok(
                &fast.conn,
                &refdb.conn,
                "INSERT INTO u VALUES \
                 (30, 'Alpha', 1, 1.0), \
                 (10, 'ALPHA', 2, 2.0), \
                 (20, 'beta', 2, 2.0), \
                 (25, 'gamma', 3, 2), \
                 (40, NULL, NULL, NULL), \
                 (5, NULL, NULL, NULL) \
                 ON CONFLICT DO NOTHING",
                verify,
                true,
                &format!("{ctx} unsorted multi-unique"),
            );

            // All-suppressed batch: changes() == 0, last_insert_rowid() unchanged.
            assert_differential_ok(
                &fast.conn,
                &refdb.conn,
                "INSERT INTO u VALUES (30, 'z1', 91, 91.0), (99, 'alpha', 92, 92.0) ON CONFLICT DO NOTHING",
                verify,
                true,
                &format!("{ctx} all-suppressed"),
            );
            assert_eq!(fast.conn.changes(), 0, "{ctx}");
            assert_eq!(fast.conn.last_insert_rowid(), 5, "{ctx}");

            // Alternating 4-row chain colliding with disk & intra-batch keys.
            assert_differential_ok(
                &fast.conn,
                &refdb.conn,
                "INSERT INTO u VALUES \
                 (50, 'c1', 50, 50.0), \
                 (50, 'c2', 60, 60.0), \
                 (60, 'c2', 50, 70.0), \
                 (60, 'c2', 60, 60.0) \
                 ON CONFLICT DO NOTHING",
                verify,
                true,
                &format!("{ctx} 4-row chain"),
            );

            // Targeted ON CONFLICT(u1) DO NOTHING where a row collides on BOTH u1 (target) and u2 (untargeted):
            // targeted u1 is checked first so the row is suppressed, NOT aborted!
            assert_differential_ok(
                &fast.conn,
                &refdb.conn,
                "INSERT INTO u VALUES (70, 'ALPHA', 1, 1.0), (71, 'delta', 71, 71.0) ON CONFLICT(u1) DO NOTHING",
                verify,
                true,
                &format!("{ctx} targeted suppresses even when untargeted also collides"),
            );

            // SQLite OR IGNORE differential with NOT NULL, CHECK, and mixed explicit/NULL rowids.
            if matches!(dialect, DialectKind::Sqlite) {
                let fast_a = open_db(dialect, mode);
                let ref_a = open_db(dialect, mode);
                let ddl_a = "CREATE TABLE ign(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, x INTEGER NOT NULL, y INTEGER CHECK(y > 0))";
                fast_a.conn.execute(ddl_a).unwrap();
                ref_a.conn.execute(ddl_a).unwrap();
                ref_a
                    .conn
                    .execute("CREATE TRIGGER ref_ign AFTER INSERT ON ign BEGIN SELECT 1; END")
                    .unwrap();
                fast_a
                    .conn
                    .execute("INSERT INTO ign VALUES (10, 100, 1, 1)")
                    .unwrap();
                ref_a
                    .conn
                    .execute("INSERT INTO ign VALUES (10, 100, 1, 1)")
                    .unwrap();

                let expect_auto_fast = !matches!(mode, StorageMode::PagerMvcc);
                assert_differential_ok(
                    &fast_a.conn,
                    &ref_a.conn,
                    "INSERT OR IGNORE INTO ign(id, u, x, y) VALUES \
                     (NULL, 101, NULL, 1), \
                     (NULL, 102, 1, -5), \
                     (15, 100, 1, 1), \
                     (NULL, 103, 1, 2), \
                     (NULL, 103, 1, 3), \
                     (NULL, 104, 1, 4)",
                    "SELECT id, u, x, y FROM ign ORDER BY id",
                    expect_auto_fast,
                    &format!("{ctx} OR IGNORE auto-rowid + NOT NULL + CHECK + UNIQUE"),
                );
            }
        }
    }
}

/// Do: verify targeted `ON CONFLICT(target) DO NOTHING` aborts atomically on untargeted UNIQUE
/// collisions, `NOT NULL`, `CHECK`, and `datatype mismatch`, whereas `INSERT OR IGNORE` suppresses
/// `NOT NULL` and `CHECK` while still aborting on `datatype mismatch` and `FOREIGN KEY`.
/// Expect: exact error classification, lowest-arrival-index error, and atomic rollback in both
/// autocommit and explicit `BEGIN ... COMMIT` transactions.
#[test]
fn targeted_do_nothing_and_or_ignore_error_precedence_and_atomicity() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;
            conn.execute("PRAGMA foreign_keys = ON").unwrap();
            conn.execute("CREATE TABLE parent(pid INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute("INSERT INTO parent VALUES (1)").unwrap();
            conn.execute(
                "CREATE TABLE t(\
                    id INTEGER PRIMARY KEY, \
                    u1 INTEGER UNIQUE, \
                    u2 INTEGER UNIQUE, \
                    nn INTEGER NOT NULL, \
                    ck INTEGER CHECK(ck > 0), \
                    pid INTEGER REFERENCES parent(pid)\
                )",
            )
            .unwrap();
            conn.execute("INSERT INTO t VALUES (1, 10, 100, 1, 1, 1)")
                .unwrap();

            // Untargeted u2 collision under ON CONFLICT(u1) DO NOTHING aborts atomically.
            let sql_untargeted = "INSERT INTO t VALUES (2, 10, 200, 1, 1, 1), (3, 30, 300, 1, 1, 1), (4, 40, 100, 1, 1, 1) ON CONFLICT(u1) DO NOTHING";
            assert!(explain_has_bulk_insert(conn, sql_untargeted), "{ctx}");
            let err = conn.execute(sql_untargeted).unwrap_err();
            assert_unique_err(err, "t.u2", &format!("{ctx} untargeted u2"));
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM t"), 1, "{ctx}");

            // Untargeted PK collision under ON CONFLICT(u1) DO NOTHING aborts atomically.
            let err = conn
                .execute(
                    "INSERT INTO t VALUES (5, 50, 500, 1, 1, 1), (1, 60, 600, 1, 1, 1) ON CONFLICT(u1) DO NOTHING",
                )
                .unwrap_err();
            assert_unique_err(err, "t.id", &format!("{ctx} untargeted PK"));
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM t"), 1, "{ctx}");

            // ON CONFLICT DO NOTHING does NOT suppress NOT NULL or CHECK.
            let err = conn
                .execute(
                    "INSERT INTO t VALUES (5, 50, 500, 1, 1, 1), (6, 60, 600, NULL, 1, 1) ON CONFLICT DO NOTHING",
                )
                .unwrap_err();
            assert_not_null_err(err, "t.nn", &format!("{ctx} DO NOTHING NOT NULL"));
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM t"), 1, "{ctx}");

            let err = conn
                .execute(
                    "INSERT INTO t VALUES (5, 50, 500, 1, 1, 1), (6, 60, 600, 1, -1, 1) ON CONFLICT DO NOTHING",
                )
                .unwrap_err();
            assert_check_err(err, "ck > 0", &format!("{ctx} DO NOTHING CHECK"));
            assert_eq!(scalar_i64(conn, "SELECT count(*) FROM t"), 1, "{ctx}");

            // Explicit transaction savepoint rollback preserves earlier rows in the same tx.
            conn.execute("BEGIN").unwrap();
            conn.execute("INSERT INTO t VALUES (2, 20, 200, 1, 1, 1)")
                .unwrap();
            let err = conn
                .execute(
                    "INSERT INTO t VALUES (3, 30, 300, 1, 1, 1), (4, 40, 200, 1, 1, 1) ON CONFLICT(u1) DO NOTHING",
                )
                .unwrap_err();
            assert_unique_err(err, "t.u2", &format!("{ctx} tx savepoint"));
            conn.execute("COMMIT").unwrap();
            assert_rows_typed(
                &query(conn, "SELECT id, u1, u2 FROM t ORDER BY id"),
                &[
                    vec![int(1), int(10), int(100)],
                    vec![int(2), int(20), int(200)],
                ],
                &format!("{ctx}: tx savepoint keeps row 2, rolls back row 3"),
            );

            if matches!(dialect, DialectKind::Sqlite) {
                // OR IGNORE still aborts on datatype mismatch and FK failure!
                let sql_dt = "INSERT OR IGNORE INTO t VALUES (3, 30, 300, 1, 1, 1), ('bad_int', 40, 400, 1, 1, 1)";
                assert!(explain_has_bulk_insert(conn, sql_dt), "{ctx}");
                let err = conn.execute(sql_dt).unwrap_err();
                assert_datatype_mismatch(err, &format!("{ctx} OR IGNORE datatype mismatch"));
                assert_eq!(scalar_i64(conn, "SELECT count(*) FROM t"), 2, "{ctx}");

                let sql_fk =
                    "INSERT OR IGNORE INTO t VALUES (3, 30, 300, 1, 1, 1), (4, 40, 400, 1, 1, 999)";
                assert!(explain_has_bulk_insert(conn, sql_fk), "{ctx}");
                let err = conn.execute(sql_fk).unwrap_err();
                assert!(
                    matches!(err, LimboError::ForeignKeyConstraint(_)),
                    "{ctx}: OR IGNORE must still fail FK, got {err:?}"
                );
                assert_eq!(scalar_i64(conn, "SELECT count(*) FROM t"), 2, "{ctx}");
            }
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Do: test `ON CONFLICT(<target>) DO UPDATE` updating indexed and non-indexed columns, key swaps,
/// storage-class changes (`1` -> `1.0`), bound parameters in both `VALUES` and `SET` across
/// `Statement::reset()`, table aliases, post-update `NOT NULL` / `CHECK` / `FK` failures, and
/// `ALTER TABLE ADD COLUMN ... DEFAULT` short disk rows.
/// Expect: fast path runs and produces exact differential parity with standard VDBE.
#[test]
fn do_update_indexed_columns_params_alias_checks_fks_and_short_records() {
    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");
            let fast = open_db(dialect, mode);
            let refdb = open_db(dialect, mode);

            for conn in [&fast.conn, &refdb.conn] {
                conn.execute("PRAGMA foreign_keys = ON").unwrap();
                conn.execute("CREATE TABLE p(pid INTEGER PRIMARY KEY)")
                    .unwrap();
                conn.execute("INSERT INTO p VALUES (1), (2)").unwrap();
                if dialect == DialectKind::Sqlite {
                    conn.execute(
                        "CREATE TABLE items(\
                            id INTEGER PRIMARY KEY, \
                            tag TEXT NOT NULL, \
                            grp INTEGER, \
                            qty INTEGER NOT NULL CHECK(qty >= 0), \
                            pid INTEGER REFERENCES p(pid)\
                        )",
                    )
                    .unwrap();
                    conn.execute("CREATE INDEX idx_items_grp ON items(grp)")
                        .unwrap();
                    conn.execute("CREATE INDEX idx_items_tag ON items(tag)")
                        .unwrap();
                    conn.execute(
                        "INSERT INTO items VALUES (1, 'a', 10, 5, 1), (2, 'b', 20, 10, 1)",
                    )
                    .unwrap();
                    // Add column with constant default so rows 1 & 2 have short on-disk records.
                    conn.execute("ALTER TABLE items ADD COLUMN note TEXT DEFAULT 'def'")
                        .unwrap();
                } else {
                    conn.execute(
                        "CREATE TABLE items(\
                            id INTEGER PRIMARY KEY, \
                            tag TEXT NOT NULL, \
                            grp INTEGER, \
                            qty INTEGER NOT NULL CHECK(qty >= 0), \
                            pid INTEGER REFERENCES p(pid), \
                            note TEXT DEFAULT 'def'\
                        )",
                    )
                    .unwrap();
                    conn.execute("CREATE INDEX idx_items_grp ON items(grp)")
                        .unwrap();
                    conn.execute("CREATE INDEX idx_items_tag ON items(tag)")
                        .unwrap();
                    conn.execute(
                        "INSERT INTO items(id, tag, grp, qty, pid) VALUES (1, 'a', 10, 5, 1), (2, 'b', 20, 10, 1)",
                    )
                    .unwrap();
                }
            }
            refdb
                .conn
                .execute("CREATE TRIGGER ref_it AFTER INSERT ON items BEGIN SELECT 1; END")
                .unwrap();

            let verify = "SELECT id, tag, grp, qty, pid, note FROM items ORDER BY id";

            // Swap `grp` values (10 <-> 20), update `tag`, read short-record `note` via alias,
            // and insert fresh row 3 in one unsorted batch.
            assert_differential_ok(
                &fast.conn,
                &refdb.conn,
                "INSERT INTO items AS it(id, tag, grp, qty, pid, note) VALUES \
                 (2, 'b2', 10, 3, 2, 'n2'), \
                 (3, 'c', 30, 7, 2, 'n3'), \
                 (1, 'a2', 20, 4, 2, 'n1') \
                 ON CONFLICT(id) DO UPDATE SET \
                 tag = excluded.tag, \
                 grp = excluded.grp, \
                 qty = it.qty + excluded.qty, \
                 pid = excluded.pid, \
                 note = it.note || '+' || excluded.note",
                verify,
                true,
                &format!("{ctx} swap indexed cols + alias + short record"),
            );

            // Verify both non-unique secondary indexes return exact rows!
            assert_rows_typed(
                &query(
                    &fast.conn,
                    "SELECT id FROM items WHERE grp = 10 ORDER BY id",
                ),
                &[vec![int(2)]],
                &format!("{ctx}: idx_items_grp=10"),
            );
            assert_rows_typed(
                &query(
                    &fast.conn,
                    "SELECT id FROM items WHERE grp = 20 ORDER BY id",
                ),
                &[vec![int(1)]],
                &format!("{ctx}: idx_items_grp=20"),
            );
            assert_rows_typed(
                &query(&fast.conn, "SELECT id FROM items WHERE tag = 'a'"),
                &[],
                &format!("{ctx}: stale index key 'a' removed"),
            );

            // Parameterized DO UPDATE with bound variables in both VALUES and SET across reset().
            // Explicit non-null PKs take BulkInsert across all dialects and storage modes.
            let param_fixed_pk_sql = "INSERT INTO items(id, tag, grp, qty, pid, note) VALUES (1, ?1, ?2, ?3, ?4, ?5), (4, ?6, ?7, ?8, ?9, ?10) ON CONFLICT(id) DO UPDATE SET qty = items.qty + ?11, note = ?12";
            assert!(
                explain_has_bulk_insert(&fast.conn, param_fixed_pk_sql),
                "{ctx}: parameterized DO UPDATE (explicit PK) must take BulkInsert"
            );
            let mut fast_fixed = fast.conn.prepare(param_fixed_pk_sql).unwrap();
            let mut ref_fixed = refdb.conn.prepare(param_fixed_pk_sql).unwrap();
            for (bonus, label) in [(100i64, "r1"), (50i64, "r2")] {
                let runs_before = fast.conn.bulk_insert_fast_path_runs();
                let params = [
                    text("x"),
                    int(20),
                    int(1),
                    int(1),
                    text("x"),
                    text(label),
                    int(40),
                    int(2),
                    int(1),
                    text(label),
                    int(bonus),
                    text(label),
                ];
                for stmt in [&mut fast_fixed, &mut ref_fixed] {
                    stmt.reset().unwrap();
                    for (i, v) in params.iter().enumerate() {
                        stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                            .unwrap();
                    }
                    stmt.run_ignore_rows().unwrap();
                }
                assert_eq!(
                    fast.conn.bulk_insert_fast_path_runs(),
                    runs_before + 1,
                    "{ctx}: parameterized DO UPDATE run {label}"
                );
                assert_rows_typed(
                    &query(&fast.conn, verify),
                    &query(&refdb.conn, verify),
                    &format!("{ctx}: parameterized DO UPDATE {label}"),
                );
            }

            // Parameterized PK in DO UPDATE: takes BulkInsert on WAL, SQLite Versioned, and
            // Postgres (where INTEGER PRIMARY KEY forbids NULL), and fails closed on SQLite
            // PagerMvcc where a bound NULL could trigger non-transactional MVCC rowid allocation.
            let param_pk_sql = "INSERT INTO items(id, tag, grp, qty, pid, note) VALUES (?1, ?2, ?3, ?4, ?5, ?6), (?7, ?8, ?9, ?10, ?11, ?12) ON CONFLICT(id) DO UPDATE SET qty = items.qty + ?13, note = ?14";
            let expect_fast_param_pk =
                dialect == DialectKind::Postgres || mode != StorageMode::PagerMvcc;
            assert_eq!(
                explain_has_bulk_insert(&fast.conn, param_pk_sql),
                expect_fast_param_pk,
                "{ctx}: parameterized-PK DO UPDATE BulkInsert eligibility mismatch"
            );
            let mut fast_stmt = fast.conn.prepare(param_pk_sql).unwrap();
            let mut ref_stmt = refdb.conn.prepare(param_pk_sql).unwrap();
            let runs_before = fast.conn.bulk_insert_fast_path_runs();
            let params = [
                int(1),
                text("x"),
                int(20),
                int(1),
                int(1),
                text("x"),
                int(5),
                text("r3"),
                int(40),
                int(2),
                int(1),
                text("r3"),
                int(25),
                text("r3"),
            ];
            for stmt in [&mut fast_stmt, &mut ref_stmt] {
                stmt.reset().unwrap();
                for (i, v) in params.iter().enumerate() {
                    stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                        .unwrap();
                }
                stmt.run_ignore_rows().unwrap();
            }
            assert_eq!(
                fast.conn.bulk_insert_fast_path_runs(),
                runs_before + u64::from(expect_fast_param_pk),
                "{ctx}: parameterized-PK DO UPDATE fast-path counter"
            );
            assert_rows_typed(
                &query(&fast.conn, verify),
                &query(&refdb.conn, verify),
                &format!("{ctx}: parameterized-PK DO UPDATE"),
            );

            // Post-update CHECK failure rolls back atomically.
            let before_rows = query(&fast.conn, verify);
            let err = fast
                .conn
                .execute(
                    "INSERT INTO items(id, tag, grp, qty, pid, note) VALUES \
                     (6, 'ok6', 60, 1, 1, 'ok'), \
                     (2, 'bad', 10, 999, 1, 'bad') \
                     ON CONFLICT(id) DO UPDATE SET qty = items.qty - excluded.qty",
                )
                .unwrap_err();
            assert_check_err(err, "qty >= 0", &format!("{ctx} post-update CHECK"));
            assert_rows_typed(
                &query(&fast.conn, verify),
                &before_rows,
                &format!("{ctx}: post-update CHECK rollback"),
            );

            // Post-update NOT NULL failure rolls back atomically.
            let err = fast
                .conn
                .execute(
                    "INSERT INTO items(id, tag, grp, qty, pid, note) VALUES \
                     (6, 'ok6', 60, 1, 1, 'ok'), \
                     (2, 'ok', 10, 1, 1, 'ok') \
                     ON CONFLICT(id) DO UPDATE SET tag = NULL",
                )
                .unwrap_err();
            assert_not_null_err(err, "items.tag", &format!("{ctx} post-update NOT NULL"));
            assert_rows_typed(
                &query(&fast.conn, verify),
                &before_rows,
                &format!("{ctx}: post-update NOT NULL rollback"),
            );

            // Post-update immediate FK failure rolls back atomically.
            let err = fast
                .conn
                .execute(
                    "INSERT INTO items(id, tag, grp, qty, pid, note) VALUES \
                     (6, 'ok6', 60, 1, 1, 'ok'), \
                     (2, 'ok', 10, 1, 2, 'ok') \
                     ON CONFLICT(id) DO UPDATE SET pid = 999",
                )
                .unwrap_err();
            assert!(
                matches!(err, LimboError::ForeignKeyConstraint(_)),
                "{ctx}: expected post-update FK failure, got {err:?}"
            );
            assert_rows_typed(
                &query(&fast.conn, verify),
                &before_rows,
                &format!("{ctx}: post-update FK rollback"),
            );

            assert_integrity_ok(&fast.conn, &ctx);
        }
    }
}

/// Do: exhaustively verify PostgreSQL 19 SQLSTATE `21000` (`cardinality_violation`) on intra-batch
/// double `ON CONFLICT ... DO UPDATE` across BOTH the `BulkInsert` fast path AND every standard
/// VDBE fallback (`INSERT ... SELECT`, triggers, `RETURNING`, `DO UPDATE WHERE`, composite PK,
/// secondary `UNIQUE`, rowid-changing `SET`, no-op `DO UPDATE`, and prepared statement reuse)
/// across WAL, Pager MVCC, and Versioned storage.
/// Expect: exact `LimboError::Postgres { sqlstate: "21000", .. }` + atomic rollback on every
/// double-affect case, and exact PG 19 `WHERE` semantics when the first row is skipped by `WHERE`.
#[test]
fn pg_21000_cardinality_violation_fast_path_and_standard_vdbe_all_modes() {
    for mode in STORAGE_MODES {
        let ctx = format!("PG-21000/{mode:?}");
        let db = open_db(DialectKind::Postgres, mode);
        let conn = &db.conn;

        // --- A. Fast path: rowid-alias PK + secondary UNIQUE ---
        conn.execute("CREATE TABLE fp(id INTEGER PRIMARY KEY, u TEXT UNIQUE, n INTEGER NOT NULL)")
            .unwrap();

        // A1. Fresh duplicate on PK (fast path).
        let sql_pk_dup = "INSERT INTO fp VALUES (1, 'a', 1), (1, 'b', 2) ON CONFLICT(id) DO UPDATE SET n = excluded.n";
        assert!(explain_has_bulk_insert(conn, sql_pk_dup), "{ctx}: A1");
        let err = conn.execute(sql_pk_dup).unwrap_err();
        assert_pg_21000(err, &format!("{ctx} A1 fresh PK dup"));
        assert_eq!(conn.changes(), 0, "{ctx} A1 changes");
        assert_rows_typed(&query(conn, "SELECT * FROM fp"), &[], &format!("{ctx} A1"));

        // A2. Fresh duplicate on secondary UNIQUE (fast path).
        let sql_u_dup = "INSERT INTO fp VALUES (1, 'dup', 1), (2, 'dup', 2) ON CONFLICT(u) DO UPDATE SET n = excluded.n";
        assert!(explain_has_bulk_insert(conn, sql_u_dup), "{ctx}: A2");
        let err = conn.execute(sql_u_dup).unwrap_err();
        assert_pg_21000(err, &format!("{ctx} A2 fresh secondary UNIQUE dup"));
        assert_rows_typed(&query(conn, "SELECT * FROM fp"), &[], &format!("{ctx} A2"));

        // A3. NULL distinctness on secondary UNIQUE target does NOT trigger 21000!
        let runs_before = conn.bulk_insert_fast_path_runs();
        conn.execute(
            "INSERT INTO fp VALUES (1, NULL, 10), (2, NULL, 20) ON CONFLICT(u) DO UPDATE SET n = excluded.n",
        )
        .unwrap();
        assert_eq!(
            conn.bulk_insert_fast_path_runs(),
            runs_before + 1,
            "{ctx} A3"
        );
        assert_eq!(conn.changes(), 2, "{ctx} A3");

        // Seed (10, 'k10', 40) and test existing-row duplicate + explicit tx savepoint rollback.
        conn.execute("INSERT INTO fp VALUES (10, 'k10', 40)")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        conn.execute("INSERT INTO fp VALUES (11, 'k11', 50)")
            .unwrap();
        let err = conn
            .execute(
                "INSERT INTO fp VALUES (12, 'k12', 60), (10, 'x', 1), (10, 'y', 2) \
                 ON CONFLICT(id) DO UPDATE SET n = excluded.n",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} A4 tx savepoint"));
        conn.execute("COMMIT").unwrap();
        assert_rows_typed(
            &query(conn, "SELECT id, u, n FROM fp WHERE id >= 10 ORDER BY id"),
            &[
                vec![int(10), text("k10"), int(40)],
                vec![int(11), text("k11"), int(50)],
            ],
            &format!("{ctx}: A4 savepoint preserves row 11, rolls back row 12 and keeps (10, 40)"),
        );

        // A5. Stage 1 NOT NULL precedence vs 21000:
        // Row 1 fails NOT NULL before ON CONFLICT runs -> NOT NULL wins!
        let err = conn
            .execute(
                "INSERT INTO fp VALUES (10, 'x', 1), (10, 'y', NULL) ON CONFLICT(id) DO UPDATE SET n = excluded.n",
            )
            .unwrap_err();
        assert_not_null_err(err, "fp.n", &format!("{ctx} A5 row1 NOT NULL beats 21000"));
        // Row 1 hits 21000 before Row 2 fails NOT NULL -> 21000 wins!
        let err = conn
            .execute(
                "INSERT INTO fp VALUES (10, 'x', 1), (10, 'y', 2), (20, 'z', NULL) ON CONFLICT(id) DO UPDATE SET n = excluded.n",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} A5 row1 21000 beats row2 NOT NULL"));

        // --- B. Standard VDBE fallbacks ---
        // B1. INSERT ... SELECT ... ON CONFLICT DO UPDATE (never BulkInsert).
        conn.execute("CREATE TABLE src(k INTEGER, v INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO src VALUES (10, 1), (10, 2)")
            .unwrap();
        let sql_sel = "INSERT INTO fp(id, u, n) SELECT k, 's', v FROM src ON CONFLICT(id) DO UPDATE SET n = excluded.n";
        assert!(!explain_has_bulk_insert(conn, sql_sel), "{ctx}: B1");
        let err = conn.execute(sql_sel).unwrap_err();
        assert_pg_21000(err, &format!("{ctx} B1 INSERT SELECT"));
        assert_eq!(
            scalar_i64(conn, "SELECT n FROM fp WHERE id = 10"),
            40,
            "{ctx} B1"
        );

        // B2. RETURNING fallback with duplicate.
        let sql_ret = "INSERT INTO fp VALUES (30, 'r1', 1), (30, 'r2', 2) ON CONFLICT(id) DO UPDATE SET n = excluded.n RETURNING id";
        assert!(!explain_has_bulk_insert(conn, sql_ret), "{ctx}: B2");
        let err = conn
            .prepare(sql_ret)
            .unwrap()
            .run_collect_rows()
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} B2 RETURNING"));
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM fp WHERE id = 30"),
            0,
            "{ctx} B2"
        );

        // B3. Triggered table fallback.
        conn.execute("CREATE TABLE trig_pg(k INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        conn.execute("CREATE TABLE trig_pg_log(k INTEGER)").unwrap();
        conn.execute(
            "CREATE TRIGGER tr_pg_ai AFTER INSERT ON trig_pg BEGIN INSERT INTO trig_pg_log VALUES (NEW.k); END",
        )
        .unwrap();
        let err = conn
            .execute(
                "INSERT INTO trig_pg VALUES (1, 1), (1, 2) ON CONFLICT(k) DO UPDATE SET n = excluded.n",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} B3 triggered table"));
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM trig_pg"),
            0,
            "{ctx} B3"
        );
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM trig_pg_log"),
            0,
            "{ctx} B3 log rollback"
        );

        // B4. Composite PRIMARY KEY(a, b).
        conn.execute("CREATE TABLE comp(a INTEGER, b INTEGER, n INTEGER, PRIMARY KEY(a, b))")
            .unwrap();
        let err = conn
            .execute(
                "INSERT INTO comp VALUES (1, 2, 10), (1, 2, 20) ON CONFLICT(a, b) DO UPDATE SET n = excluded.n",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} B4 composite PK fresh"));
        assert_eq!(scalar_i64(conn, "SELECT count(*) FROM comp"), 0, "{ctx} B4");
        conn.execute("INSERT INTO comp VALUES (1, 2, 10)").unwrap();
        let err = conn
            .execute(
                "INSERT INTO comp VALUES (1, 2, 20), (1, 2, 30) ON CONFLICT(a, b) DO UPDATE SET n = excluded.n",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} B4 composite PK existing"));
        assert_eq!(
            scalar_i64(conn, "SELECT n FROM comp WHERE a = 1 AND b = 2"),
            10,
            "{ctx} B4"
        );

        // B5. DO UPDATE WHERE: all 4 PG 19 ExecOnConflictUpdate subcases!
        conn.execute("CREATE TABLE wh(k INTEGER PRIMARY KEY, n INTEGER)")
            .unwrap();
        // Subcase 1: empty table + WHERE false -> row 0 inserted, row 1 checks TM_SelfModified BEFORE WHERE -> 21000!
        let err = conn
            .execute(
                "INSERT INTO wh VALUES (1, 1), (1, 2) ON CONFLICT(k) DO UPDATE SET n = excluded.n WHERE false",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} B5-1 empty + WHERE false"));
        assert_rows_typed(
            &query(conn, "SELECT * FROM wh"),
            &[],
            &format!("{ctx} B5-1"),
        );

        conn.execute("INSERT INTO wh VALUES (1, 40)").unwrap();
        // Subcase 2: existing row + both skipped by WHERE false -> OK, 0 changes!
        conn.execute(
            "INSERT INTO wh VALUES (1, 1), (1, 2) ON CONFLICT(k) DO UPDATE SET n = excluded.n WHERE false",
        )
        .unwrap();
        assert_eq!(conn.changes(), 0, "{ctx} B5-2");
        assert_rows_typed(
            &query(conn, "SELECT k, n FROM wh"),
            &[vec![int(1), int(40)]],
            &format!("{ctx} B5-2"),
        );

        // Subcase 3: existing row + row 0 updates (WHERE true), row 1 WHERE false -> 21000!
        let err = conn
            .execute(
                "INSERT INTO wh VALUES (1, 1), (1, 2) ON CONFLICT(k) DO UPDATE SET n = excluded.n WHERE excluded.n = 1",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} B5-3 row0 updates, row1 WHERE false"));
        assert_rows_typed(
            &query(conn, "SELECT k, n FROM wh"),
            &[vec![int(1), int(40)]],
            &format!("{ctx} B5-3 rollback"),
        );

        // Subcase 4: existing row + row 0 skipped (WHERE false), row 1 updates (WHERE true) -> OK!
        conn.execute(
            "INSERT INTO wh VALUES (1, 2), (1, 1) ON CONFLICT(k) DO UPDATE SET n = excluded.n WHERE excluded.n = 1",
        )
        .unwrap();
        assert_eq!(conn.changes(), 1, "{ctx} B5-4");
        assert_rows_typed(
            &query(conn, "SELECT k, n FROM wh"),
            &[vec![int(1), int(1)]],
            &format!("{ctx} B5-4"),
        );

        // B6. No-op DO UPDATE (setting same value) still marks row affected -> second hit raises 21000!
        let err = conn
            .execute(
                "INSERT INTO wh VALUES (1, 1), (1, 9) ON CONFLICT(k) DO UPDATE SET n = excluded.n",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} B6 no-op DO UPDATE"));

        // B7. SET moving rowid-alias PK from 1 -> 2 followed by (2, 30) in same command -> 21000!
        let err = conn
            .execute(
                "INSERT INTO wh VALUES (1, 20), (2, 30) ON CONFLICT(k) DO UPDATE SET k = 2, n = excluded.n",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} B7 PK-moving DO UPDATE"));
        assert_rows_typed(
            &query(conn, "SELECT k, n FROM wh"),
            &[vec![int(1), int(1)]],
            &format!("{ctx} B7 rollback"),
        );

        // B8. Prepared statement reuse after 21000 clears per-execution tracking state!
        let mut stmt = conn
            .prepare(
                "INSERT INTO wh VALUES (?1, ?2), (?3, ?4) ON CONFLICT(k) DO UPDATE SET n = excluded.n WHERE true",
            )
            .unwrap();
        for (i, v) in [int(1), int(10), int(1), int(20)].iter().enumerate() {
            stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                .unwrap();
        }
        let err = stmt.run_ignore_rows().unwrap_err();
        assert_pg_21000(err, &format!("{ctx} B8 first run 21000"));
        stmt.reset().unwrap();
        for (i, v) in [int(1), int(10), int(2), int(20)].iter().enumerate() {
            stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                .unwrap();
        }
        stmt.run_ignore_rows().unwrap();
        assert_rows_typed(
            &query(conn, "SELECT k, n FROM wh ORDER BY k"),
            &[vec![int(1), int(10)], vec![int(2), int(20)]],
            &format!("{ctx} B8 second run after reset succeeds"),
        );

        assert_integrity_ok(conn, &ctx);
    }
}

/// Do: verify SQLite 3.54.1 intra-batch multi-hit `DO UPDATE` accumulation on the fast path,
/// mid-accumulation post-update `CHECK` rollback, `INSERT OR REPLACE` differential parity
/// (including `NOT NULL DEFAULT` substitution and storage-class index updates), and fail-closed
/// guards on ineligible upsert shapes.
/// Expect: exact SQLite 3.54.1 parity and integrity across WAL, Pager MVCC, and Versioned.
#[test]
fn sqlite_do_update_accumulation_or_replace_and_fail_closed_guards() {
    for mode in STORAGE_MODES {
        let ctx = format!("Sqlite/{mode:?}");
        let fast = open_db(DialectKind::Sqlite, mode);
        let refdb = open_db(DialectKind::Sqlite, mode);

        for conn in [&fast.conn, &refdb.conn] {
            conn.execute(
                "CREATE TABLE acc(id INTEGER PRIMARY KEY, n INTEGER CHECK(n < 500), tag TEXT)",
            )
            .unwrap();
            conn.execute("CREATE INDEX idx_acc_n ON acc(n)").unwrap();
        }
        refdb
            .conn
            .execute("CREATE TRIGGER ref_acc AFTER INSERT ON acc BEGIN SELECT 1; END")
            .unwrap();

        let verify_acc = "SELECT id, n, tag FROM acc ORDER BY id";

        // Triple hit on fresh key + double hit on existing key in one unsorted batch.
        assert_differential_ok(
            &fast.conn,
            &refdb.conn,
            "INSERT INTO acc VALUES (10, 1, 'a'), (5, 2, 'x'), (10, 2, 'b'), (10, 3, 'c'), (5, 4, 'y') \
             ON CONFLICT(id) DO UPDATE SET n = n * 10 + excluded.n, tag = tag || excluded.tag",
            verify_acc,
            true,
            &format!("{ctx} multi-hit accumulation"),
        );
        assert_rows_typed(
            &query(&fast.conn, verify_acc),
            &[
                vec![int(5), int(24), text("xy")],
                vec![int(10), int(123), text("abc")],
            ],
            &format!("{ctx}: exact non-commutative accumulation"),
        );

        // Mid-accumulation CHECK failure: hit 1 raises n to 600 (>= 500) even though hit 2 would
        // subtract 400 -> must abort at hit 1!
        let before = query(&fast.conn, verify_acc);
        let err = fast
            .conn
            .execute(
                "INSERT INTO acc VALUES (10, 500, 'u1'), (10, -400, 'u2') \
                 ON CONFLICT(id) DO UPDATE SET n = n + excluded.n",
            )
            .unwrap_err();
        assert_check_err(err, "n < 500", &format!("{ctx} mid-accumulation CHECK"));
        assert_rows_typed(
            &query(&fast.conn, verify_acc),
            &before,
            &format!("{ctx}: mid-accumulation rollback"),
        );

        // INSERT OR REPLACE differential (including NOT NULL DEFAULT substitution & float/int change).
        for conn in [&fast.conn, &refdb.conn] {
            conn.execute(
                "CREATE TABLE rep(id INTEGER PRIMARY KEY, x INTEGER NOT NULL DEFAULT 7, val REAL)",
            )
            .unwrap();
            conn.execute("CREATE INDEX idx_rep_val ON rep(val)")
                .unwrap();
            conn.execute("INSERT INTO rep VALUES (1, 10, 1), (2, 20, 2.5)")
                .unwrap();
        }
        refdb
            .conn
            .execute("CREATE TRIGGER ref_rep AFTER INSERT ON rep BEGIN SELECT 1; END")
            .unwrap();

        assert_differential_ok(
            &fast.conn,
            &refdb.conn,
            "INSERT OR REPLACE INTO rep VALUES (1, NULL, 1.0), (3, 30, 3.0), (1, 99, 9.5)",
            "SELECT id, x, val FROM rep ORDER BY id",
            true,
            &format!("{ctx} OR REPLACE differential"),
        );
        assert_rows_typed(
            &query(&fast.conn, "SELECT id, val FROM rep ORDER BY val"),
            &[
                vec![int(2), float(2.5)],
                vec![int(3), float(3.0)],
                vec![int(1), float(9.5)],
            ],
            &format!("{ctx}: OR REPLACE secondary index clean"),
        );

        // Fail-closed guards for ineligible upsert shapes.
        let conn = &fast.conn;
        conn.execute("CREATE TABLE mu(id INTEGER PRIMARY KEY, u INTEGER UNIQUE, v INTEGER)")
            .unwrap();
        assert!(
            !explain_has_bulk_insert(
                conn,
                "INSERT INTO mu VALUES (1, 10, 1), (2, 20, 2) ON CONFLICT(id) DO UPDATE SET u = excluded.u"
            ),
            "{ctx}: DO UPDATE modifying UNIQUE column must fail closed"
        );
        assert!(
            !explain_has_bulk_insert(
                conn,
                "INSERT INTO mu VALUES (1, 10, 1), (2, 20, 2) ON CONFLICT(u) DO UPDATE SET id = excluded.id"
            ),
            "{ctx}: DO UPDATE modifying rowid-alias PK must fail closed"
        );
        assert!(
            !explain_has_bulk_insert(
                conn,
                "INSERT OR IGNORE INTO mu VALUES (1, 10, 1), (2, 20, 2) ON CONFLICT(u) DO UPDATE SET v = excluded.v"
            ),
            "{ctx}: mixed OR IGNORE + DO UPDATE must fail closed"
        );
        assert!(
            !explain_has_bulk_insert(
                conn,
                "INSERT INTO mu VALUES (1, 10, 1), (2, 20, 2) ON CONFLICT(id) DO NOTHING ON CONFLICT(u) DO UPDATE SET v = excluded.v"
            ),
            "{ctx}: chained multi-clause upsert must fail closed"
        );
        assert!(
            !explain_has_bulk_insert(
                conn,
                "INSERT INTO mu VALUES (1, 10, 1), (2, 20, 2) ON CONFLICT(id) DO UPDATE SET v = abs(excluded.v)"
            ),
            "{ctx}: DO UPDATE with SQL function call must fail closed"
        );

        assert_integrity_ok(conn, &ctx);
    }
}

fn lcg_next(seed: &mut u64) -> u64 {
    *seed = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *seed >> 33
}

/// Executes `sql` on `fast_conn` and `ref_conn`, asserting identical `Ok`/`Err` outcome,
/// `changes()`, `total_changes()`, `last_insert_rowid()`, final rows, and `PRAGMA integrity_check`.
fn assert_differential_outcome(
    fast_conn: &Arc<Connection>,
    ref_conn: &Arc<Connection>,
    sql: &str,
    verify_sql: &str,
    expect_fast_path: bool,
    ctx: &str,
) {
    assert_eq!(
        explain_has_bulk_insert(fast_conn, sql),
        expect_fast_path,
        "{ctx}: EXPLAIN BulkInsert mismatch"
    );
    assert!(
        !explain_has_bulk_insert(ref_conn, sql),
        "{ctx}: reference triggered table must stay on standard VDBE"
    );

    let fast_res = fast_conn.execute(sql);
    let ref_res = ref_conn.execute(sql);
    match (&fast_res, &ref_res) {
        (Ok(()), Ok(())) => {}
        (Err(fe), Err(re)) => {
            assert_eq!(
                format!("{fe:?}"),
                format!("{re:?}"),
                "{ctx}: error mismatch between fast path and standard VDBE"
            );
        }
        _ => panic!("{ctx}: outcome mismatch: fast={fast_res:?} vs ref={ref_res:?}"),
    }

    assert_eq!(
        fast_conn.changes(),
        ref_conn.changes(),
        "{ctx}: changes() mismatch"
    );
    assert_eq!(
        fast_conn.total_changes(),
        ref_conn.total_changes(),
        "{ctx}: total_changes() mismatch"
    );
    assert_eq!(
        fast_conn.last_insert_rowid(),
        ref_conn.last_insert_rowid(),
        "{ctx}: last_insert_rowid() mismatch"
    );

    let fast_rows = query(fast_conn, verify_sql);
    let ref_rows = query(ref_conn, verify_sql);
    assert_rows_typed(&fast_rows, &ref_rows, &format!("{ctx}: final rows"));
    assert_integrity_ok(fast_conn, &format!("{ctx} fast"));
    assert_integrity_ok(ref_conn, &format!("{ctx} ref"));
}

/// Do: seed 2,000 rows into a multi-page B-tree table with a `UNIQUE` text index and a composite
/// `DESC` secondary index, then execute four 3,000-row `OR IGNORE` / `ON CONFLICT DO NOTHING`
/// batches across SQLite and PostgreSQL dialects on WAL, Pager MVCC, and Versioned storage.
/// Expect: fast path matches triggered standard VDBE bit-for-bit on outcomes, counters, rows, and
/// `PRAGMA integrity_check == ok` with zero duplicate `UNIQUE` entries (P0 `BIG1`, `AC-T1.8.6`).
#[test]
fn big1_multi_page_or_ignore_and_do_nothing_parity_and_integrity() {
    let mut seed = 0x5eed_04b3u64;
    let seed_rows: Vec<String> = (1..=2000u64)
        .map(|i| format!("({}, 'k{}', {}, {})", i * 2, i * 3, i % 17, i))
        .collect();
    let setup_insert = format!("INSERT INTO t VALUES {}", seed_rows.join(", "));

    let mut mk_batch = |n: usize, with_null_k: bool| -> String {
        let mut rows = Vec::with_capacity(n);
        for _ in 0..n {
            let id = lcg_next(&mut seed) % 6000 + 1;
            let k = lcg_next(&mut seed) % 7000;
            let kv = if with_null_k && k.is_multiple_of(13) {
                "NULL".to_string()
            } else {
                format!("'k{k}'")
            };
            rows.push(format!(
                "({id}, {kv}, {}, {})",
                lcg_next(&mut seed) % 50,
                lcg_next(&mut seed) % 1000
            ));
        }
        rows.join(", ")
    };

    let b1 = mk_batch(3000, true);
    let b2 = mk_batch(3000, true);
    let b3 = mk_batch(3000, false);
    let b4 = mk_batch(3000, true);
    let stmts = [
        format!("INSERT OR IGNORE INTO t VALUES {b1}"),
        format!("INSERT INTO t VALUES {b2} ON CONFLICT DO NOTHING"),
        format!("INSERT INTO t VALUES {b3} ON CONFLICT(k) DO NOTHING"),
        format!("INSERT INTO t VALUES {b4} ON CONFLICT(id) DO NOTHING"),
    ];
    let verify = "SELECT count(*), sum(id), sum(v), sum(g), group_concat(k) \
                  FROM (SELECT * FROM t ORDER BY id)";

    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("BIG1/{dialect:?}/{mode:?}");
            let fast = open_db(dialect, mode);
            let refdb = open_db(dialect, mode);

            for conn in [&fast.conn, &refdb.conn] {
                conn.execute(
                    "CREATE TABLE t(id BIGINT PRIMARY KEY, k TEXT UNIQUE, g BIGINT, v BIGINT)",
                )
                .unwrap();
                conn.execute("CREATE INDEX tg ON t(g, v DESC)").unwrap();
                conn.execute(&setup_insert).unwrap();
            }
            refdb
                .conn
                .execute("CREATE TRIGGER ref_noop AFTER INSERT ON t BEGIN SELECT 1; END")
                .unwrap();

            // On SQLite, `BIGINT PRIMARY KEY` is a non-rowid PK (hidden auto-rowid), so PagerMvcc
            // fails closed for conflict policies whose rowid allocator is non-transactional.
            let expect_fast = !(dialect == DialectKind::Sqlite && mode == StorageMode::PagerMvcc);
            for (i, sql) in stmts.iter().enumerate() {
                assert_differential_outcome(
                    &fast.conn,
                    &refdb.conn,
                    sql,
                    verify,
                    expect_fast,
                    &format!("{ctx} batch {i}"),
                );
            }
        }
    }
}

/// Do: seed 2,500 rows into a multi-page table with a secondary index `tg(g)`, then execute a
/// 4,000-row `ON CONFLICT(id) DO UPDATE` batch (with intra-batch duplicates and indexed-column
/// updates) followed by a 4,000-row `INSERT OR REPLACE` batch across SQLite and PostgreSQL
/// dialects on WAL, Pager MVCC, and Versioned storage.
/// Expect: fast path matches triggered standard VDBE on outcomes (`Ok` on SQLite, `21000` on PG
/// for `DO UPDATE`), counters, rows, index ordering, and `PRAGMA integrity_check == ok`
/// (P1 `BIG2`, `AC-T1.8.6`).
#[test]
fn big2_multi_page_do_update_and_or_replace_parity_and_integrity() {
    let mut seed = 0x5eed_04b3u64;
    // Advance seed identically to diff_big.rs after BIG1's 4 x 3000 x 4 LCG draws.
    for _ in 0..(4 * 3000 * 4) {
        lcg_next(&mut seed);
    }
    let mut rows = Vec::with_capacity(4000);
    for _ in 0..4000 {
        let id = lcg_next(&mut seed) % 5000 + 1;
        rows.push(format!(
            "({id}, {}, {})",
            lcg_next(&mut seed) % 50,
            lcg_next(&mut seed) % 1000
        ));
    }
    let acc = rows.join(", ");
    let seed2: Vec<String> = (1..=2500u64)
        .map(|i| format!("({}, {}, {})", i * 2, i % 7, i))
        .collect();
    let setup_insert = format!("INSERT INTO t VALUES {}", seed2.join(", "));
    let stmts = [
        format!(
            "INSERT INTO t VALUES {acc} \
             ON CONFLICT(id) DO UPDATE SET v = v * 3 + excluded.v, g = excluded.g"
        ),
        format!("INSERT OR REPLACE INTO t VALUES {acc}"),
    ];
    let verify = "SELECT count(*), sum(id), sum(v), sum(g), \
                  group_concat(id || ':' || v || ':' || g) \
                  FROM (SELECT * FROM t ORDER BY id)";

    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("BIG2/{dialect:?}/{mode:?}");
            let fast = open_db(dialect, mode);
            let refdb = open_db(dialect, mode);

            for conn in [&fast.conn, &refdb.conn] {
                conn.execute("CREATE TABLE t(id BIGINT PRIMARY KEY, g BIGINT, v BIGINT)")
                    .unwrap();
                conn.execute("CREATE INDEX tg ON t(g)").unwrap();
                conn.execute(&setup_insert).unwrap();
            }
            refdb
                .conn
                .execute("CREATE TRIGGER ref_noop AFTER INSERT ON t BEGIN SELECT 1; END")
                .unwrap();

            for (i, sql) in stmts.iter().enumerate() {
                // Batch 0 (DO UPDATE): fast path on all modes except SQLite+PagerMvcc (auto-rowid
                // conflict fallback). Batch 1 (OR REPLACE on `BIGINT PRIMARY KEY`): fails closed
                // on SQLite (unique autoindex) and PG (`forbids_null_rowid_alias`); SQLite
                // `INTEGER PRIMARY KEY` OR REPLACE fast path is covered by `BIG2-IPK` below.
                let expect_fast = !matches!(
                    (dialect, mode, i),
                    (DialectKind::Sqlite, StorageMode::PagerMvcc, 0) | (_, _, 1)
                );
                assert_differential_outcome(
                    &fast.conn,
                    &refdb.conn,
                    sql,
                    verify,
                    expect_fast,
                    &format!("{ctx} batch {i}"),
                );
            }
            assert_rows_typed(
                &query(&fast.conn, "SELECT id, g FROM t ORDER BY g, id"),
                &query(&refdb.conn, "SELECT id, g FROM t ORDER BY g, id"),
                &format!("{ctx}: secondary index scan parity"),
            );
        }
    }

    // Also cover SQLite `INTEGER PRIMARY KEY` (rowid alias) so SQLite `OR REPLACE` exercises the
    // multi-page WAL fast path with secondary index deletes (`tg(g)` interior cells).
    let fast = open_db(DialectKind::Sqlite, StorageMode::Wal);
    let refdb = open_db(DialectKind::Sqlite, StorageMode::Wal);
    for conn in [&fast.conn, &refdb.conn] {
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, g BIGINT, v BIGINT)")
            .unwrap();
        conn.execute("CREATE INDEX tg ON t(g)").unwrap();
        conn.execute(&setup_insert).unwrap();
    }
    refdb
        .conn
        .execute("CREATE TRIGGER ref_noop AFTER INSERT ON t BEGIN SELECT 1; END")
        .unwrap();
    for (i, sql) in stmts.iter().enumerate() {
        assert_differential_outcome(
            &fast.conn,
            &refdb.conn,
            sql,
            verify,
            true,
            &format!("BIG2-IPK/Sqlite/Wal batch {i}"),
        );
    }
    assert_rows_typed(
        &query(&fast.conn, "SELECT id, g FROM t ORDER BY g, id"),
        &query(&refdb.conn, "SELECT id, g FROM t ORDER BY g, id"),
        "BIG2-IPK/Sqlite/Wal: secondary index scan parity",
    );
}

/// Do: on a multi-page WAL database where `0x02` index interior pages hold real keys, run:
/// (1) plain multi-row `INSERT` colliding with interior-page `UNIQUE` keys,
/// (2) `ON CONFLICT(k) DO UPDATE` hitting every seeded `UNIQUE` key including interior-page keys,
/// (3) bulk `INSERT` and `INSERT OR IGNORE` referencing every parent `UNIQUE` key via `FOREIGN KEY`.
/// Expect: every `SeekResult::TryAdvance` on an interior index cell is resolved cleanly: plain
/// `INSERT` rejects duplicates, `DO UPDATE` updates existing rows with zero duplicates, and child
/// `FOREIGN KEY` checks accept every existing parent key (`AC-T1.8.6`, `T-T1.7.1`).
#[test]
fn multi_page_wal_interior_index_keys_plain_insert_do_update_and_fk() {
    let seed_rows: Vec<String> = (1..=1200i64)
        .map(|i| format!("({i}, 'key_{i:06}_padding_to_force_multi_page_btree_splits', {i})"))
        .collect();
    let setup_insert = format!("INSERT INTO parent VALUES {}", seed_rows.join(", "));

    for dialect in DIALECTS {
        let ctx = format!("interior-keys/{dialect:?}/Wal");
        let fast = open_db(dialect, StorageMode::Wal);
        let refdb = open_db(dialect, StorageMode::Wal);

        for conn in [&fast.conn, &refdb.conn] {
            conn.execute("PRAGMA foreign_keys = ON").unwrap();
            conn.execute(
                "CREATE TABLE parent(id BIGINT PRIMARY KEY, k TEXT UNIQUE NOT NULL, v BIGINT)",
            )
            .unwrap();
            conn.execute(&setup_insert).unwrap();
        }
        refdb
            .conn
            .execute("CREATE TRIGGER ref_p AFTER INSERT ON parent BEGIN SELECT 1; END")
            .unwrap();

        // 1. Plain multi-row INSERT colliding with every 5th key (guaranteed to hit 0x02 interior cells).
        let dup_batch: Vec<String> = (1..=1200i64)
            .step_by(5)
            .map(|i| {
                format!(
                    "({}, 'key_{i:06}_padding_to_force_multi_page_btree_splits', 999)",
                    10_000 + i
                )
            })
            .collect();
        let plain_dup_sql = format!("INSERT INTO parent VALUES {}", dup_batch.join(", "));
        assert_differential_outcome(
            &fast.conn,
            &refdb.conn,
            &plain_dup_sql,
            "SELECT count(*), sum(v) FROM parent",
            true,
            &format!("{ctx} plain duplicate"),
        );
        // Probe single-key collisions across every 17th key on both fast and ref so a single
        // interior-page key cannot hide behind an earlier leaf-page collision in the same batch.
        for i in (1..=1200i64).step_by(17) {
            let probe_sql = format!(
                "INSERT INTO parent VALUES \
                 (20001, 'fresh_unique_a_{i}', 1), \
                 (20002, 'key_{i:06}_padding_to_force_multi_page_btree_splits', 2)"
            );
            assert!(
                explain_has_bulk_insert(&fast.conn, &probe_sql),
                "{ctx} plain probe {i} must use BulkInsert"
            );
            let err = fast.conn.execute(&probe_sql).unwrap_err();
            assert_unique_err(err, "parent.k", &format!("{ctx} plain interior key {i}"));
            let ref_err = refdb.conn.execute(&probe_sql).unwrap_err();
            assert_unique_err(ref_err, "parent.k", &format!("{ctx} ref interior key {i}"));
        }
        assert_integrity_ok(&fast.conn, &format!("{ctx} after plain probes"));

        // 2. DO UPDATE targeting unique index `k` across all 1,200 seeded keys (unique keys only,
        //    so valid on both SQLite and PG without 21000).
        let upsert_batch: Vec<String> = (1..=1200i64)
            .map(|i| {
                format!(
                    "({}, 'key_{i:06}_padding_to_force_multi_page_btree_splits', 10)",
                    30_000 + i
                )
            })
            .collect();
        let upsert_sql = format!(
            "INSERT INTO parent VALUES {} ON CONFLICT(k) DO UPDATE SET v = v + excluded.v",
            upsert_batch.join(", ")
        );
        assert_differential_outcome(
            &fast.conn,
            &refdb.conn,
            &upsert_sql,
            "SELECT count(*), sum(id), sum(v) FROM parent",
            true,
            &format!("{ctx} DO UPDATE unique target"),
        );

        // 3. Bulk INSERT and OR IGNORE referencing EVERY parent unique key via FOREIGN KEY
        //    (guaranteed to probe every 0x02 interior cell of parent's unique index).
        for conn in [&fast.conn, &refdb.conn] {
            conn.execute(
                "CREATE TABLE child(id BIGINT PRIMARY KEY, pk TEXT REFERENCES parent(k), n BIGINT)",
            )
            .unwrap();
        }
        refdb
            .conn
            .execute("CREATE TRIGGER ref_c AFTER INSERT ON child BEGIN SELECT 1; END")
            .unwrap();
        let fk_batch: Vec<String> = (1..=1200i64)
            .map(|i| format!("({i}, 'key_{i:06}_padding_to_force_multi_page_btree_splits', {i})"))
            .collect();
        let fk_plain_sql = format!("INSERT INTO child VALUES {}", fk_batch.join(", "));
        assert_differential_outcome(
            &fast.conn,
            &refdb.conn,
            &fk_plain_sql,
            "SELECT count(*), sum(id), sum(n) FROM child",
            true,
            &format!("{ctx} plain FK"),
        );
        let fk_ignore_batch: Vec<String> = (1..=1200i64)
            .map(|i| {
                format!(
                    "({}, 'key_{i:06}_padding_to_force_multi_page_btree_splits', {i})",
                    5000 + i
                )
            })
            .collect();
        let fk_ignore_sql = format!(
            "INSERT OR IGNORE INTO child VALUES {}",
            fk_ignore_batch.join(", ")
        );
        assert_differential_outcome(
            &fast.conn,
            &refdb.conn,
            &fk_ignore_sql,
            "SELECT count(*), sum(id), sum(n) FROM child",
            true,
            &format!("{ctx} OR IGNORE FK"),
        );
    }
}

/// Do: under `PostgresDialect` across WAL and Versioned storage (`WITHOUT ROWID` is unsupported on
/// Pager MVCC), execute `INSERT ... ON CONFLICT DO UPDATE` statements on `WITHOUT ROWID` tables covering intra-batch
/// fresh-row duplicates, disk-row double updates, `WHERE false` -> `WHERE true`, fresh row then
/// `WHERE false`, `COLLATE NOCASE` composite PK collisions, PK-moving `DO UPDATE`, and prepared
/// statement reuse.
/// Expect: every intra-statement second modification raises exact SQLSTATE `21000` with
/// `changes() == 0` and atomic rollback; `WHERE false` on a disk row does not poison a later
/// `WHERE true` update; prepared statement reuse after `reset()` succeeds (`T-PG.9.3`, P4).
#[test]
fn pg_without_rowid_do_update_raises_21000_and_rolls_back() {
    for mode in [StorageMode::Wal, StorageMode::Versioned] {
        let ctx = format!("pg-without-rowid-21000/{mode:?}");
        let db = open_db(DialectKind::Postgres, mode);
        let conn = &db.conn;

        // 1. Text PK: fresh-row duplicate in one statement -> 21000 + atomic rollback.
        conn.execute("CREATE TABLE t(k TEXT PRIMARY KEY, v BIGINT) WITHOUT ROWID")
            .unwrap();
        let err = conn
            .execute(
                "INSERT INTO t VALUES ('a', 1), ('a', 2) \
                 ON CONFLICT(k) DO UPDATE SET v = excluded.v",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} fresh-row duplicate"));
        assert_eq!(conn.changes(), 0, "{ctx}: changes() after fresh-row 21000");
        assert_rows_typed(
            &query(conn, "SELECT k, v FROM t ORDER BY k"),
            &[],
            &format!("{ctx}: fresh-row rollback"),
        );

        // 2. Disk row: WHERE false then WHERE true succeeds (1 change).
        conn.execute("INSERT INTO t VALUES ('a', 10)").unwrap();
        conn.execute(
            "INSERT INTO t VALUES ('a', 1), ('a', 2) \
             ON CONFLICT(k) DO UPDATE SET v = excluded.v WHERE excluded.v = 2",
        )
        .unwrap();
        assert_eq!(conn.changes(), 1, "{ctx}: WHERE false then WHERE true");
        assert_rows_typed(
            &query(conn, "SELECT k, v FROM t ORDER BY k"),
            &[vec![text("a"), int(2)]],
            &format!("{ctx}: WHERE false then WHERE true rows"),
        );

        // 3. Disk row updated twice -> 21000 + rollback to pre-statement state ('a', 2).
        let err = conn
            .execute(
                "INSERT INTO t VALUES ('b', 5), ('a', 20), ('a', 30) \
                 ON CONFLICT(k) DO UPDATE SET v = excluded.v",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} disk row hit twice"));
        assert_eq!(conn.changes(), 0, "{ctx}: changes() after disk-row 21000");
        assert_rows_typed(
            &query(conn, "SELECT k, v FROM t ORDER BY k"),
            &[vec![text("a"), int(2)]],
            &format!("{ctx}: disk-row rollback"),
        );

        // 4. Fresh row then WHERE false -> 21000 (TM_SelfModified checked before WHERE).
        let err = conn
            .execute(
                "INSERT INTO t VALUES ('c', 1), ('c', 2) \
                 ON CONFLICT(k) DO UPDATE SET v = excluded.v WHERE false",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} fresh row then WHERE false"));
        assert_eq!(
            conn.changes(),
            0,
            "{ctx}: changes() after WHERE false 21000"
        );
        assert_rows_typed(
            &query(conn, "SELECT k, v FROM t ORDER BY k"),
            &[vec![text("a"), int(2)]],
            &format!("{ctx}: fresh row WHERE false rollback"),
        );

        // 5. PK-moving DO UPDATE then hitting moved row -> 21000 + rollback.
        let err = conn
            .execute(
                "INSERT INTO t VALUES ('a', 1), ('a_moved', 2) \
                 ON CONFLICT(k) DO UPDATE SET k = t.k || '_moved'",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} PK-moving DO UPDATE"));
        assert_eq!(conn.changes(), 0, "{ctx}: changes() after PK-moving 21000");
        assert_rows_typed(
            &query(conn, "SELECT k, v FROM t ORDER BY k"),
            &[vec![text("a"), int(2)]],
            &format!("{ctx}: PK-moving rollback"),
        );

        // 6. Composite PK with COLLATE NOCASE ('a' and 'A' are the same PK) -> 21000 + rollback.
        conn.execute(
            "CREATE TABLE nc(k TEXT COLLATE NOCASE, n BIGINT, v BIGINT, PRIMARY KEY(k, n)) \
             WITHOUT ROWID",
        )
        .unwrap();
        let err = conn
            .execute(
                "INSERT INTO nc VALUES ('abc', 1, 10), ('ABC', 1, 20) \
                 ON CONFLICT(k, n) DO UPDATE SET v = excluded.v",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} composite NOCASE PK"));
        assert_rows_typed(
            &query(conn, "SELECT k, n, v FROM nc ORDER BY k, n"),
            &[],
            &format!("{ctx}: composite NOCASE rollback"),
        );

        // 6b. Secondary UNIQUE target on a WITHOUT ROWID table: two rows with distinct PKs colliding
        //     on secondary UNIQUE column `u` must raise 21000 and roll back atomically.
        conn.execute(
            "CREATE TABLE su(k TEXT PRIMARY KEY, u TEXT COLLATE RTRIM UNIQUE, v BIGINT) \
             WITHOUT ROWID",
        )
        .unwrap();
        let err = conn
            .execute(
                "INSERT INTO su VALUES ('k1', 'tag', 1), ('k2', 'tag  ', 2) \
                 ON CONFLICT(u) DO UPDATE SET v = excluded.v",
            )
            .unwrap_err();
        assert_pg_21000(err, &format!("{ctx} secondary UNIQUE target"));
        assert_eq!(
            conn.changes(),
            0,
            "{ctx}: changes() after secondary UNIQUE 21000"
        );
        assert_rows_typed(
            &query(conn, "SELECT k, u, v FROM su ORDER BY k"),
            &[],
            &format!("{ctx}: secondary UNIQUE rollback"),
        );

        // 7. Re-running a prepared WITHOUT ROWID DO UPDATE statement across executions must not
        //    leak affected keys from the prior execution.
        let mut stmt = conn
            .prepare(
                "INSERT INTO t VALUES ('a', 50), ('z', 60) \
                 ON CONFLICT(k) DO UPDATE SET v = t.v + excluded.v",
            )
            .unwrap();
        stmt.run_collect_rows().unwrap();
        stmt.reset().unwrap();
        stmt.run_collect_rows().unwrap();
        assert_rows_typed(
            &query(conn, "SELECT k, v FROM t ORDER BY k"),
            &[vec![text("a"), int(102)], vec![text("z"), int(120)]],
            &format!("{ctx}: prepared statement reuse"),
        );

        assert_integrity_ok(conn, &ctx);
    }
}

fn explain_has_pg_upsert_rowid(conn: &Arc<Connection>, sql: &str) -> bool {
    query(conn, &format!("EXPLAIN {sql}"))
        .into_iter()
        .any(|row| matches!(row.get(1), Some(Value::Text(op)) if op.as_str() == "PgUpsertRowid"))
}

fn run_stmt_seeks(conn: &Arc<Connection>, sql: &str) -> (u64, u64) {
    let mut stmt = conn.prepare(sql).unwrap();
    stmt.run_ignore_rows().unwrap();
    let m = stmt.metrics();
    (m.btree_table_seeks, m.btree_index_seeks)
}

/// Do: execute K0-style composite-PK (`PRIMARY KEY(k1, k2)`) and explicit-PK + secondary `UNIQUE`
/// `ON CONFLICT DO UPDATE`, `ON CONFLICT DO NOTHING`, and `INSERT OR IGNORE` batches (plus plain
/// `Abort` with a non-unique secondary index) across SQLite 3.54.1 and PostgreSQL 19 on WAL,
/// Pager MVCC, and Versioned storage, recording `stmt.metrics()`.
/// Expect: 0%-conflict batches stay within exact single-pass seek bounds (`btree_index_seeks <= N`,
/// `btree_table_seeks <= N` with zero double-seeks), 100%-PK-conflict batches perform zero wasted
/// secondary `UNIQUE` probes (`btree_index_seeks == 0`), mixed 50%-conflict K0 batches produce
/// exact final rows, and `PRAGMA integrity_check == ok` (`W4-B3`, `AC-T1.8.6`, `T-T1.7.1`).
#[test]
fn k0_composite_pk_and_unique_upsert_single_pass_seek_bounds_and_parity() {
    const K0_N: usize = 64;
    const UQ_N: usize = 40;

    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("seek-bounds/{dialect:?}/{mode:?}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;

            // --- Part A: K0 composite-PK (auto-rowid + single UNIQUE autoindex) ---
            conn.execute(
                "CREATE TABLE kv(\
                    k1 TEXT NOT NULL, \
                    k2 TEXT NOT NULL, \
                    v INTEGER NOT NULL, \
                    PRIMARY KEY(k1, k2)\
                )",
            )
            .unwrap();

            // Auto-rowid conflict fast path runs on WAL (SQLite & PG) and SQLite Versioned;
            // non-transactional rowid backends (PagerMvcc, PG Versioned) fail closed by design.
            let expect_k0_fast = !(mode == StorageMode::PagerMvcc
                || (dialect == DialectKind::Postgres && mode == StorageMode::Versioned));

            let mut expected_kv: std::collections::BTreeMap<(String, String), i64> =
                std::collections::BTreeMap::new();

            // A1. 0%-conflict unsorted K0 ON CONFLICT(k1, k2) DO UPDATE.
            let k0_du_rows: Vec<String> = (0..K0_N)
                .map(|i| {
                    let j = (i * 29 + 7) % K0_N;
                    let k1 = format!("s{:03}", j / 4);
                    let k2 = format!("m{:03}", j);
                    let val = (j as i64) * 10 + 1;
                    expected_kv.insert((k1.clone(), k2.clone()), val);
                    format!("('{k1}', '{k2}', {val})")
                })
                .collect();
            let sql_k0_du = format!(
                "INSERT INTO kv(k1, k2, v) VALUES {} \
                 ON CONFLICT(k1, k2) DO UPDATE SET v = excluded.v",
                k0_du_rows.join(", ")
            );
            assert_eq!(
                explain_has_bulk_insert(conn, &sql_k0_du),
                expect_k0_fast,
                "{ctx}: K0 DO UPDATE fast-path eligibility"
            );
            let runs_before = conn.bulk_insert_fast_path_runs();
            let (du_table_seeks, du_index_seeks) = run_stmt_seeks(conn, &sql_k0_du);
            assert_eq!(
                conn.bulk_insert_fast_path_runs(),
                runs_before + u64::from(expect_k0_fast),
                "{ctx}: K0 DO UPDATE fast-path counter"
            );
            if expect_k0_fast {
                assert!(
                    du_index_seeks <= K0_N as u64,
                    "{ctx}: K0 DO UPDATE 0%-conflict double-seeked index: {du_index_seeks} > {K0_N}"
                );
                assert!(
                    du_table_seeks <= K0_N as u64,
                    "{ctx}: K0 DO UPDATE 0%-conflict double-seeked table: {du_table_seeks} > {K0_N}"
                );
                assert_eq!(
                    du_index_seeks, K0_N as u64,
                    "{ctx}: K0 DO UPDATE index seeks"
                );
                assert_eq!(
                    du_table_seeks, K0_N as u64,
                    "{ctx}: K0 DO UPDATE table seeks"
                );
            }

            // A2. 0%-conflict unsorted K0 ON CONFLICT(k1, k2) DO NOTHING.
            let k0_dn_rows: Vec<String> = (0..K0_N)
                .map(|i| {
                    let j = (i * 37 + 13) % K0_N;
                    let k1 = format!("dn{:03}", j / 4);
                    let k2 = format!("m{:03}", j);
                    let val = (j as i64) * 10 + 2;
                    expected_kv.insert((k1.clone(), k2.clone()), val);
                    format!("('{k1}', '{k2}', {val})")
                })
                .collect();
            let sql_k0_dn = format!(
                "INSERT INTO kv(k1, k2, v) VALUES {} ON CONFLICT(k1, k2) DO NOTHING",
                k0_dn_rows.join(", ")
            );
            assert_eq!(
                explain_has_bulk_insert(conn, &sql_k0_dn),
                expect_k0_fast,
                "{ctx}: K0 DO NOTHING fast-path eligibility"
            );
            let (dn_table_seeks, dn_index_seeks) = run_stmt_seeks(conn, &sql_k0_dn);
            if expect_k0_fast {
                assert_eq!(
                    dn_index_seeks, K0_N as u64,
                    "{ctx}: K0 DO NOTHING index seeks"
                );
                assert_eq!(
                    dn_table_seeks, K0_N as u64,
                    "{ctx}: K0 DO NOTHING table seeks"
                );
            }

            // A3. SQLite 0%-conflict unsorted K0 INSERT OR IGNORE.
            if dialect == DialectKind::Sqlite {
                let k0_ign_rows: Vec<String> = (0..K0_N)
                    .map(|i| {
                        let j = (i * 41 + 5) % K0_N;
                        let k1 = format!("ig{:03}", j / 4);
                        let k2 = format!("m{:03}", j);
                        let val = (j as i64) * 10 + 3;
                        expected_kv.insert((k1.clone(), k2.clone()), val);
                        format!("('{k1}', '{k2}', {val})")
                    })
                    .collect();
                let sql_k0_ign = format!(
                    "INSERT OR IGNORE INTO kv(k1, k2, v) VALUES {}",
                    k0_ign_rows.join(", ")
                );
                assert_eq!(
                    explain_has_bulk_insert(conn, &sql_k0_ign),
                    expect_k0_fast,
                    "{ctx}: K0 OR IGNORE fast-path eligibility"
                );
                let (ign_table_seeks, ign_index_seeks) = run_stmt_seeks(conn, &sql_k0_ign);
                if expect_k0_fast {
                    assert_eq!(
                        ign_index_seeks, K0_N as u64,
                        "{ctx}: K0 OR IGNORE index seeks"
                    );
                    assert_eq!(
                        ign_table_seeks, K0_N as u64,
                        "{ctx}: K0 OR IGNORE table seeks"
                    );
                }
            }

            // A4. Mixed 50%-conflict unsorted K0 DO UPDATE exercising K0 fixups & merged table pass.
            let mut k0_mix_rows = Vec::with_capacity(K0_N);
            for i in 0..K0_N {
                if i % 2 == 0 {
                    // Collides with A1 key j = i.
                    let k1 = format!("s{:03}", i / 4);
                    let k2 = format!("m{:03}", i);
                    let delta = 100 + i as i64;
                    let entry = expected_kv.entry((k1.clone(), k2.clone())).or_insert(0);
                    *entry += delta;
                    k0_mix_rows.push(format!("('{k1}', '{k2}', {delta})"));
                } else {
                    let k1 = format!("mix{:03}", i / 4);
                    let k2 = format!("m{:03}", i);
                    let val = 500 + i as i64;
                    expected_kv.insert((k1.clone(), k2.clone()), val);
                    k0_mix_rows.push(format!("('{k1}', '{k2}', {val})"));
                }
            }
            // Reverse arrival order so fresh keys appear before and after disk hits in key order.
            k0_mix_rows.reverse();
            let sql_k0_mix = format!(
                "INSERT INTO kv(k1, k2, v) VALUES {} \
                 ON CONFLICT(k1, k2) DO UPDATE SET v = kv.v + excluded.v",
                k0_mix_rows.join(", ")
            );
            conn.execute(&sql_k0_mix).unwrap();
            assert_eq!(
                conn.changes(),
                K0_N as i64,
                "{ctx}: K0 50%-conflict changes"
            );

            let expected_kv_rows: Vec<Vec<Value>> = expected_kv
                .into_iter()
                .map(|((k1, k2), v)| vec![text(k1), text(k2), int(v)])
                .collect();
            assert_rows_typed(
                &query(conn, "SELECT k1, k2, v FROM kv ORDER BY k1, k2"),
                &expected_kv_rows,
                &format!("{ctx}: K0 final rows"),
            );

            // --- Part B: Explicit PK + secondary UNIQUE (BulkInsert on ALL 6 dialect x mode combos) ---
            conn.execute(
                "CREATE TABLE uq(\
                    id INTEGER PRIMARY KEY, \
                    u TEXT UNIQUE NOT NULL, \
                    v INTEGER NOT NULL\
                )",
            )
            .unwrap();
            let mut expected_uq: std::collections::BTreeMap<i64, (String, i64)> =
                std::collections::BTreeMap::new();

            // B1. Path 2b: 0%-conflict ON CONFLICT(u) DO UPDATE (single seek per row on u and table).
            let b1_rows: Vec<String> = (0..UQ_N)
                .map(|i| {
                    let j = (i * 17 + 3) % UQ_N;
                    let id = (j as i64) + 1;
                    let u = format!("u_{j:03}");
                    let v = id * 10;
                    expected_uq.insert(id, (u.clone(), v));
                    format!("({id}, '{u}', {v})")
                })
                .collect();
            let sql_b1 = format!(
                "INSERT INTO uq(id, u, v) VALUES {} ON CONFLICT(u) DO UPDATE SET v = excluded.v",
                b1_rows.join(", ")
            );
            assert!(
                explain_has_bulk_insert(conn, &sql_b1),
                "{ctx}: B1 BulkInsert"
            );
            let (b1_table_seeks, b1_index_seeks) = run_stmt_seeks(conn, &sql_b1);
            assert_eq!(b1_index_seeks, UQ_N as u64, "{ctx}: B1 index seeks");
            assert_eq!(b1_table_seeks, UQ_N as u64, "{ctx}: B1 table seeks");

            // B2. Path 1: 0%-conflict ON CONFLICT(id) DO UPDATE.
            let b2_rows: Vec<String> = (0..UQ_N)
                .map(|i| {
                    let j = (i * 19 + 5) % UQ_N;
                    let id = (UQ_N as i64) + (j as i64) + 1;
                    let u = format!("u_{id:03}");
                    let v = id * 10;
                    expected_uq.insert(id, (u.clone(), v));
                    format!("({id}, '{u}', {v})")
                })
                .collect();
            let sql_b2 = format!(
                "INSERT INTO uq(id, u, v) VALUES {} \
                 ON CONFLICT(id) DO UPDATE SET v = uq.v + excluded.v",
                b2_rows.join(", ")
            );
            assert!(
                explain_has_bulk_insert(conn, &sql_b2),
                "{ctx}: B2 BulkInsert"
            );
            let (b2_table_seeks, b2_index_seeks) = run_stmt_seeks(conn, &sql_b2);
            assert_eq!(b2_table_seeks, UQ_N as u64, "{ctx}: B2 table seeks");
            assert_eq!(b2_index_seeks, UQ_N as u64, "{ctx}: B2 index seeks");

            // B3. Path 1: 100%-PK-conflict ON CONFLICT(id) DO UPDATE -> ZERO wasted secondary UNIQUE probes!
            let b3_rows: Vec<String> = (0..UQ_N)
                .map(|i| {
                    let j = (i * 23 + 1) % UQ_N;
                    let id = (j as i64) + 1;
                    if let Some(entry) = expected_uq.get_mut(&id) {
                        entry.1 += 5;
                    }
                    format!("({id}, 'unused_{id:03}', 5)")
                })
                .collect();
            let sql_b3 = format!(
                "INSERT INTO uq(id, u, v) VALUES {} \
                 ON CONFLICT(id) DO UPDATE SET v = uq.v + excluded.v",
                b3_rows.join(", ")
            );
            assert!(
                explain_has_bulk_insert(conn, &sql_b3),
                "{ctx}: B3 BulkInsert"
            );
            let (b3_table_seeks, b3_index_seeks) = run_stmt_seeks(conn, &sql_b3);
            assert_eq!(b3_table_seeks, UQ_N as u64, "{ctx}: B3 table seeks");
            assert_eq!(
                b3_index_seeks, 0,
                "{ctx}: B3 100%-PK-conflict must perform zero secondary UNIQUE probes"
            );

            // B4. Path 3: 0%-conflict untargeted ON CONFLICT DO NOTHING (zero double-seeks).
            let b4_rows: Vec<String> = (0..UQ_N)
                .map(|i| {
                    let j = (i * 13 + 7) % UQ_N;
                    let id = (2 * UQ_N as i64) + (j as i64) + 1;
                    let u = format!("u_{id:03}");
                    let v = id * 10;
                    expected_uq.insert(id, (u.clone(), v));
                    format!("({id}, '{u}', {v})")
                })
                .collect();
            let sql_b4 = format!(
                "INSERT INTO uq(id, u, v) VALUES {} ON CONFLICT DO NOTHING",
                b4_rows.join(", ")
            );
            assert!(
                explain_has_bulk_insert(conn, &sql_b4),
                "{ctx}: B4 BulkInsert"
            );
            let (b4_table_seeks, b4_index_seeks) = run_stmt_seeks(conn, &sql_b4);
            assert_eq!(b4_table_seeks, UQ_N as u64, "{ctx}: B4 table seeks");
            assert_eq!(b4_index_seeks, UQ_N as u64, "{ctx}: B4 index seeks");

            // B5. Path 3: 100%-PK-conflict ON CONFLICT DO NOTHING -> ZERO secondary UNIQUE probes!
            let b5_rows: Vec<String> = (1..=(UQ_N as i64))
                .map(|id| format!("({id}, 'skip_u_{id:03}', 999)"))
                .collect();
            let sql_b5 = format!(
                "INSERT INTO uq(id, u, v) VALUES {} ON CONFLICT DO NOTHING",
                b5_rows.join(", ")
            );
            assert!(
                explain_has_bulk_insert(conn, &sql_b5),
                "{ctx}: B5 BulkInsert"
            );
            let (b5_table_seeks, b5_index_seeks) = run_stmt_seeks(conn, &sql_b5);
            assert_eq!(b5_table_seeks, UQ_N as u64, "{ctx}: B5 table seeks");
            assert_eq!(
                b5_index_seeks, 0,
                "{ctx}: B5 100%-PK-conflict DO NOTHING must perform zero secondary UNIQUE probes"
            );

            // B6. SQLite Path 3: 0%-conflict INSERT OR IGNORE (zero double-seeks).
            if dialect == DialectKind::Sqlite {
                let b6_rows: Vec<String> = (0..UQ_N)
                    .map(|i| {
                        let id = (3 * UQ_N as i64) + (i as i64) + 1;
                        let u = format!("u_{id:03}");
                        let v = id * 10;
                        expected_uq.insert(id, (u.clone(), v));
                        format!("({id}, '{u}', {v})")
                    })
                    .collect();
                let sql_b6 = format!(
                    "INSERT OR IGNORE INTO uq(id, u, v) VALUES {}",
                    b6_rows.join(", ")
                );
                assert!(
                    explain_has_bulk_insert(conn, &sql_b6),
                    "{ctx}: B6 BulkInsert"
                );
                let (b6_table_seeks, b6_index_seeks) = run_stmt_seeks(conn, &sql_b6);
                assert_eq!(b6_table_seeks, UQ_N as u64, "{ctx}: B6 table seeks");
                assert_eq!(b6_index_seeks, UQ_N as u64, "{ctx}: B6 index seeks");
            }

            let expected_uq_rows: Vec<Vec<Value>> = expected_uq
                .into_iter()
                .map(|(id, (u, v))| vec![int(id), text(u), int(v)])
                .collect();
            assert_rows_typed(
                &query(conn, "SELECT id, u, v FROM uq ORDER BY id"),
                &expected_uq_rows,
                &format!("{ctx}: uq final rows"),
            );

            // --- Part C: Plain Abort with non-unique secondary index ---
            conn.execute("CREATE TABLE nu(id INTEGER PRIMARY KEY, g INTEGER NOT NULL)")
                .unwrap();
            conn.execute("CREATE INDEX idx_nu_g ON nu(g)").unwrap();
            let nu_rows: Vec<String> = (0..UQ_N)
                .map(|i| format!("({}, {})", (i * 11 % UQ_N) + 1, i % 7))
                .collect();
            let sql_nu = format!("INSERT INTO nu(id, g) VALUES {}", nu_rows.join(", "));
            assert!(
                explain_has_bulk_insert(conn, &sql_nu),
                "{ctx}: plain Abort BulkInsert"
            );
            let (nu_table_seeks, nu_index_seeks) = run_stmt_seeks(conn, &sql_nu);
            assert_eq!(
                nu_table_seeks, UQ_N as u64,
                "{ctx}: plain Abort table seeks"
            );
            assert_eq!(
                nu_index_seeks, UQ_N as u64,
                "{ctx}: plain Abort index seeks"
            );

            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Do: repeatedly execute prepared `BulkInsert` upsert statements via `Statement::reset()` +
/// re-binding across 0%-conflict, 50%-conflict, 100%-conflict, post-update `CHECK` error,
/// untargeted `UNIQUE` error, PG `21000` / SQLite intra-batch accumulation, explicit `BEGIN ...
/// ROLLBACK`, varying batch sizes (`2`, `4`, `12` rows), and K0 composite-PK fixup/clean cycles
/// across SQLite 3.54.1 and PostgreSQL 19 on WAL, Pager MVCC, and Versioned storage.
/// Expect: scratch buffers reuse cleanly with zero stale state, error, counter, or index leakage
/// across executions (`W4-B3`, `AC-T1.8.6`, `T-T1.7.1`, `T-PG.9.3`).
#[test]
fn prepared_bulk_upsert_scratch_reuse_across_resets_batch_sizes_and_rollbacks() {
    let bind_all = |stmt: &mut amphora_engine::Statement, vals: &[Value]| {
        stmt.reset().unwrap();
        for (i, v) in vals.iter().enumerate() {
            stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                .unwrap();
        }
    };

    for dialect in DIALECTS {
        for mode in STORAGE_MODES {
            let ctx = format!("scratch-reuse/{dialect:?}/{mode:?}");
            let db = open_db(dialect, mode);
            let conn = &db.conn;

            conn.execute(
                "CREATE TABLE s(\
                    id INTEGER PRIMARY KEY, \
                    u TEXT UNIQUE NOT NULL, \
                    grp INTEGER NOT NULL, \
                    qty INTEGER NOT NULL CHECK(qty >= 0)\
                )",
            )
            .unwrap();
            conn.execute("CREATE INDEX idx_s_grp ON s(grp)").unwrap();

            // 1. 4-row parameterized DO UPDATE statement (BulkInsert on WAL, Versioned, PG MVCC).
            let sql_4 = "INSERT INTO s(id, u, grp, qty) VALUES \
                         (?1, ?2, ?3, ?4), (?5, ?6, ?7, ?8), (?9, ?10, ?11, ?12), (?13, ?14, ?15, ?16) \
                         ON CONFLICT(id) DO UPDATE SET grp = excluded.grp, qty = s.qty + excluded.qty";
            let expect_fast_param_pk =
                dialect == DialectKind::Postgres || mode != StorageMode::PagerMvcc;
            assert_eq!(
                explain_has_bulk_insert(conn, sql_4),
                expect_fast_param_pk,
                "{ctx}: 4-row param PK BulkInsert eligibility"
            );
            let mut stmt4 = conn.prepare(sql_4).unwrap();

            // Run 1: 0%-conflict fresh batch (4 rows).
            bind_all(
                &mut stmt4,
                &[
                    int(10),
                    text("u10"),
                    int(1),
                    int(10),
                    int(40),
                    text("u40"),
                    int(4),
                    int(40),
                    int(20),
                    text("u20"),
                    int(2),
                    int(20),
                    int(30),
                    text("u30"),
                    int(3),
                    int(30),
                ],
            );
            stmt4.run_ignore_rows().unwrap();
            assert_eq!(conn.changes(), 4, "{ctx}: run 1 changes");
            assert_eq!(conn.last_insert_rowid(), 30, "{ctx}: run 1 last_rowid");

            // Run 2: 50%-conflict batch (2 updates changing indexed `grp` + 2 fresh rows, unsorted).
            bind_all(
                &mut stmt4,
                &[
                    int(20),
                    text("unused20"),
                    int(200),
                    int(5),
                    int(60),
                    text("u60"),
                    int(6),
                    int(60),
                    int(10),
                    text("unused10"),
                    int(100),
                    int(7),
                    int(50),
                    text("u50"),
                    int(5),
                    int(50),
                ],
            );
            stmt4.run_ignore_rows().unwrap();
            assert_eq!(conn.changes(), 4, "{ctx}: run 2 changes");
            assert_eq!(conn.last_insert_rowid(), 50, "{ctx}: run 2 last_rowid");

            // Run 3: 100%-conflict batch (4 disk updates -> last_insert_rowid must NOT change!).
            bind_all(
                &mut stmt4,
                &[
                    int(40),
                    text("x40"),
                    int(400),
                    int(1),
                    int(30),
                    text("x30"),
                    int(300),
                    int(2),
                    int(20),
                    text("x20"),
                    int(201),
                    int(3),
                    int(10),
                    text("x10"),
                    int(101),
                    int(4),
                ],
            );
            stmt4.run_ignore_rows().unwrap();
            assert_eq!(conn.changes(), 4, "{ctx}: run 3 changes");
            assert_eq!(
                conn.last_insert_rowid(),
                50,
                "{ctx}: run 3 100%-update must not leak stale fresh rowid"
            );

            let snapshot_after_run3 = query(conn, "SELECT id, u, grp, qty FROM s ORDER BY id");

            // Run 4: post-update CHECK failure on row 2 after fresh row 0 and updated row 1 -> rollback!
            bind_all(
                &mut stmt4,
                &[
                    int(70),
                    text("u70"),
                    int(7),
                    int(70),
                    int(10),
                    text("x10b"),
                    int(102),
                    int(1),
                    int(20),
                    text("x20b"),
                    int(202),
                    int(-1000),
                    int(80),
                    text("u80"),
                    int(8),
                    int(80),
                ],
            );
            let err = stmt4.run_ignore_rows().unwrap_err();
            assert_check_err(err, "qty >= 0", &format!("{ctx}: run 4 post-update CHECK"));
            assert_rows_typed(
                &query(conn, "SELECT id, u, grp, qty FROM s ORDER BY id"),
                &snapshot_after_run3,
                &format!("{ctx}: run 4 rollback"),
            );

            // Run 5: untargeted UNIQUE(u) collision on fresh row 3 -> rollback!
            bind_all(
                &mut stmt4,
                &[
                    int(70),
                    text("u70"),
                    int(7),
                    int(70),
                    int(10),
                    text("x10c"),
                    int(103),
                    int(1),
                    int(71),
                    text("u71"),
                    int(7),
                    int(71),
                    int(72),
                    text("u60"),
                    int(7),
                    int(72),
                ],
            );
            let err = stmt4.run_ignore_rows().unwrap_err();
            assert_unique_err(err, "s.u", &format!("{ctx}: run 5 untargeted UNIQUE"));
            assert_rows_typed(
                &query(conn, "SELECT id, u, grp, qty FROM s ORDER BY id"),
                &snapshot_after_run3,
                &format!("{ctx}: run 5 rollback"),
            );

            // Run 6: intra-batch duplicate PK (PG 21000 rollback vs SQLite accumulation).
            bind_all(
                &mut stmt4,
                &[
                    int(75),
                    text("u75"),
                    int(75),
                    int(1),
                    int(10),
                    text("x10d"),
                    int(104),
                    int(2),
                    int(10),
                    text("x10e"),
                    int(105),
                    int(3),
                    int(76),
                    text("u76"),
                    int(76),
                    int(4),
                ],
            );
            if dialect == DialectKind::Postgres {
                let err = stmt4.run_ignore_rows().unwrap_err();
                assert_pg_21000(err, &format!("{ctx}: run 6 PG 21000"));
                assert_eq!(conn.changes(), 0, "{ctx}: run 6 PG changes");
                assert_rows_typed(
                    &query(conn, "SELECT id, u, grp, qty FROM s ORDER BY id"),
                    &snapshot_after_run3,
                    &format!("{ctx}: run 6 PG rollback"),
                );
            } else {
                stmt4.run_ignore_rows().unwrap();
                assert_eq!(conn.changes(), 4, "{ctx}: run 6 SQLite changes");
            }

            // Run 7: explicit BEGIN + execute + ROLLBACK must not poison next autocommit run.
            let snapshot_before_tx = query(conn, "SELECT id, u, grp, qty FROM s ORDER BY id");
            conn.execute("BEGIN").unwrap();
            bind_all(
                &mut stmt4,
                &[
                    int(81),
                    text("u81"),
                    int(81),
                    int(1),
                    int(82),
                    text("u82"),
                    int(82),
                    int(2),
                    int(83),
                    text("u83"),
                    int(83),
                    int(3),
                    int(84),
                    text("u84"),
                    int(84),
                    int(4),
                ],
            );
            stmt4.run_ignore_rows().unwrap();
            conn.execute("ROLLBACK").unwrap();
            assert_rows_typed(
                &query(conn, "SELECT id, u, grp, qty FROM s ORDER BY id"),
                &snapshot_before_tx,
                &format!("{ctx}: run 7 explicit ROLLBACK"),
            );

            // Run 8: re-run exact same fresh bindings after all prior errors & ROLLBACK!
            bind_all(
                &mut stmt4,
                &[
                    int(81),
                    text("u81"),
                    int(81),
                    int(1),
                    int(82),
                    text("u82"),
                    int(82),
                    int(2),
                    int(83),
                    text("u83"),
                    int(83),
                    int(3),
                    int(84),
                    text("u84"),
                    int(84),
                    int(4),
                ],
            );
            stmt4.run_ignore_rows().unwrap();
            assert_eq!(
                conn.changes(),
                4,
                "{ctx}: run 8 post-rollback fresh changes"
            );
            assert_eq!(conn.last_insert_rowid(), 84, "{ctx}: run 8 last_rowid");

            // 2. Fixed-PK parameterized statement (guaranteed BulkInsert on ALL 6 dialect x mode combos)
            //    with varying batch sizes (2-row DO NOTHING and 12-row DO UPDATE).
            let sql_2_dn = "INSERT INTO s(id, u, grp, qty) VALUES \
                            (901, ?1, ?2, ?3), (902, ?4, ?5, ?6) ON CONFLICT DO NOTHING";
            assert!(
                explain_has_bulk_insert(conn, sql_2_dn),
                "{ctx}: 2-row DO NOTHING BulkInsert"
            );
            let mut stmt2 = conn.prepare(sql_2_dn).unwrap();
            // 2a: 1 suppressed on u + 1 fresh.
            bind_all(
                &mut stmt2,
                &[text("u10"), int(9), int(1), text("u902"), int(9), int(2)],
            );
            stmt2.run_ignore_rows().unwrap();
            assert_eq!(conn.changes(), 1, "{ctx}: 2-row partial suppress");
            assert_eq!(
                conn.last_insert_rowid(),
                902,
                "{ctx}: 2-row partial last_rowid"
            );
            // 2b: both suppressed (PK 902 + u10) -> changes == 0, last_rowid unchanged.
            bind_all(
                &mut stmt2,
                &[text("u10"), int(9), int(1), text("u902b"), int(9), int(2)],
            );
            stmt2.run_ignore_rows().unwrap();
            assert_eq!(conn.changes(), 0, "{ctx}: 2-row all suppressed");
            assert_eq!(
                conn.last_insert_rowid(),
                902,
                "{ctx}: 2-row all suppressed last_rowid"
            );
            // 2c: row 901 now fresh with distinct u901, row 902 still suppressed on PK.
            bind_all(
                &mut stmt2,
                &[text("u901"), int(9), int(1), text("u902c"), int(9), int(2)],
            );
            stmt2.run_ignore_rows().unwrap();
            assert_eq!(conn.changes(), 1, "{ctx}: 2-row reuse fresh 901");
            assert_eq!(
                conn.last_insert_rowid(),
                901,
                "{ctx}: 2-row reuse last_rowid 901"
            );

            // 12-row fixed-PK DO UPDATE reused twice (first all fresh, second all update).
            let tuples_12: Vec<String> = (0..12)
                .map(|i| {
                    format!(
                        "({}, ?{}, ?{}, ?{})",
                        1000 + i,
                        i * 3 + 1,
                        i * 3 + 2,
                        i * 3 + 3
                    )
                })
                .collect();
            let sql_12 = format!(
                "INSERT INTO s(id, u, grp, qty) VALUES {} \
                 ON CONFLICT(id) DO UPDATE SET grp = excluded.grp, qty = s.qty + excluded.qty",
                tuples_12.join(", ")
            );
            assert!(
                explain_has_bulk_insert(conn, &sql_12),
                "{ctx}: 12-row DO UPDATE BulkInsert"
            );
            let mut stmt12 = conn.prepare(&sql_12).unwrap();
            let p12_a: Vec<Value> = (0..12i64)
                .flat_map(|i| [text(format!("u1000_{i}")), int(500 + i), int(10 + i)])
                .collect();
            bind_all(&mut stmt12, &p12_a);
            stmt12.run_ignore_rows().unwrap();
            assert_eq!(conn.changes(), 12, "{ctx}: 12-row run 1");
            let p12_b: Vec<Value> = (0..12i64)
                .flat_map(|i| [text(format!("unused_{i}")), int(600 + i), int(5)])
                .collect();
            bind_all(&mut stmt12, &p12_b);
            stmt12.run_ignore_rows().unwrap();
            assert_eq!(conn.changes(), 12, "{ctx}: 12-row run 2");
            assert_eq!(
                scalar_i64(
                    conn,
                    "SELECT sum(qty) FROM s WHERE id >= 1000 AND id < 1012"
                ),
                (0..12i64).map(|i| 15 + i).sum::<i64>(),
                "{ctx}: 12-row sum after reuse"
            );

            // 3. K0 composite-PK prepared statement reuse across 0% -> 50% fixup -> CHECK error -> 0%.
            conn.execute(
                "CREATE TABLE k0s(\
                    k1 TEXT NOT NULL, \
                    k2 TEXT NOT NULL, \
                    v INTEGER NOT NULL CHECK(v >= 0), \
                    PRIMARY KEY(k1, k2)\
                )",
            )
            .unwrap();
            let expect_k0_fast = !(mode == StorageMode::PagerMvcc
                || (dialect == DialectKind::Postgres && mode == StorageMode::Versioned));
            let sql_k0 = "INSERT INTO k0s(k1, k2, v) VALUES \
                          (?1, ?2, ?3), (?4, ?5, ?6), (?7, ?8, ?9), (?10, ?11, ?12) \
                          ON CONFLICT(k1, k2) DO UPDATE SET v = k0s.v + excluded.v";
            assert_eq!(
                explain_has_bulk_insert(conn, sql_k0),
                expect_k0_fast,
                "{ctx}: K0 prepared eligibility"
            );
            let mut stmt_k0 = conn.prepare(sql_k0).unwrap();
            // K0 Run 1: 0% conflict.
            bind_all(
                &mut stmt_k0,
                &[
                    text("b"),
                    text("2"),
                    int(20),
                    text("a"),
                    text("1"),
                    int(10),
                    text("d"),
                    text("4"),
                    int(40),
                    text("c"),
                    text("3"),
                    int(30),
                ],
            );
            stmt_k0.run_ignore_rows().unwrap();
            if expect_k0_fast {
                assert_eq!(
                    stmt_k0.metrics().btree_index_seeks,
                    4,
                    "{ctx}: K0 reuse run 1 seeks"
                );
            }
            // K0 Run 2: 50% conflict (triggers K0 fixup deletes/inserts + merged table pass).
            bind_all(
                &mut stmt_k0,
                &[
                    text("e"),
                    text("5"),
                    int(50),
                    text("b"),
                    text("2"),
                    int(2),
                    text("a"),
                    text("0"),
                    int(5),
                    text("d"),
                    text("4"),
                    int(4),
                ],
            );
            stmt_k0.run_ignore_rows().unwrap();
            // K0 Run 3: CHECK error rollback.
            bind_all(
                &mut stmt_k0,
                &[
                    text("z"),
                    text("9"),
                    int(90),
                    text("b"),
                    text("2"),
                    int(-999),
                    text("y"),
                    text("8"),
                    int(80),
                    text("x"),
                    text("7"),
                    int(70),
                ],
            );
            let err = stmt_k0.run_ignore_rows().unwrap_err();
            assert_check_err(err, "v >= 0", &format!("{ctx}: K0 reuse CHECK error"));
            // K0 Run 4: 0% conflict again -> must NOT leak k0_hit_count/k0_fixup state from Run 2/3!
            let k0_before_run4 = stmt_k0.metrics();
            bind_all(
                &mut stmt_k0,
                &[
                    text("m"),
                    text("1"),
                    int(100),
                    text("n"),
                    text("2"),
                    int(200),
                    text("o"),
                    text("3"),
                    int(300),
                    text("p"),
                    text("4"),
                    int(400),
                ],
            );
            stmt_k0.run_ignore_rows().unwrap();
            if expect_k0_fast {
                let k0_after_run4 = stmt_k0.metrics();
                assert_eq!(
                    k0_after_run4.btree_index_seeks - k0_before_run4.btree_index_seeks,
                    4,
                    "{ctx}: K0 reuse run 4 must return to single-pass 0%-conflict seeks"
                );
                assert_eq!(
                    k0_after_run4.btree_table_seeks - k0_before_run4.btree_table_seeks,
                    4,
                    "{ctx}: K0 reuse run 4 table seeks"
                );
            }
            assert_rows_typed(
                &query(conn, "SELECT k1, k2, v FROM k0s ORDER BY k1, k2"),
                &[
                    vec![text("a"), text("0"), int(5)],
                    vec![text("a"), text("1"), int(10)],
                    vec![text("b"), text("2"), int(22)],
                    vec![text("c"), text("3"), int(30)],
                    vec![text("d"), text("4"), int(44)],
                    vec![text("e"), text("5"), int(50)],
                    vec![text("m"), text("1"), int(100)],
                    vec![text("n"), text("2"), int(200)],
                    vec![text("o"), text("3"), int(300)],
                    vec![text("p"), text("4"), int(400)],
                ],
                &format!("{ctx}: K0 reuse final rows"),
            );

            // Verify secondary index `idx_s_grp` agrees with table rows after all updates & rollbacks.
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id, grp FROM s WHERE grp >= 100 ORDER BY grp, id",
                ),
                &query(
                    conn,
                    "SELECT id, grp FROM s WHERE +grp >= 100 ORDER BY +grp, id",
                ),
                &format!("{ctx}: idx_s_grp parity"),
            );
            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Do: under `PostgresDialect` across WAL, Pager MVCC, and Versioned storage, inspect `EXPLAIN`
/// and execute single-row vs multi-row `INSERT ... ON CONFLICT DO UPDATE` statements on both rowid
/// tables and `WITHOUT ROWID` tables (including `BINARY`, `NOCASE`, `RTRIM`, and ICU locale
/// collations, plus prepared-statement reuse after `21000`).
/// Expect: single-row PG `INSERT ... VALUES (...) ON CONFLICT DO UPDATE` emits zero
/// `PgUpsertRowid` opcodes while executing accurately, whereas multi-row PG `21000` remains 100%
/// strictly enforced with atomic rollback on both rowid and `WITHOUT ROWID` tables (`W4-B3`,
/// `T-PG.9.3`).
#[test]
fn pg_single_row_do_update_omits_pg_upsert_rowid_while_multi_row_21000_enforced() {
    for mode in STORAGE_MODES {
        let ctx = format!("pg-1row-guard/{mode:?}");
        let db = open_db(DialectKind::Postgres, mode);
        let conn = &db.conn;

        // --- A. Rowid tables ---
        conn.execute(
            "CREATE TABLE r(\
                id INTEGER PRIMARY KEY DEFAULT 1, \
                u TEXT UNIQUE, \
                v BIGINT NOT NULL DEFAULT 0\
            )",
        )
        .unwrap();
        conn.execute(
            "CREATE TABLE rc(\
                a BIGINT NOT NULL, \
                b BIGINT NOT NULL, \
                v BIGINT NOT NULL, \
                PRIMARY KEY(a, b)\
            )",
        )
        .unwrap();

        let single_rowid_sqls = [
            "INSERT INTO r(id, u, v) VALUES (1, 'a', 10) ON CONFLICT(id) DO UPDATE SET v = r.v + excluded.v",
            "INSERT INTO r(id, u, v) VALUES (1, 'a', 10) ON CONFLICT(id) DO UPDATE SET v = r.v + excluded.v WHERE r.v < 100",
            "INSERT INTO r(id, u, v) VALUES (2, 'a', 10) ON CONFLICT(u) DO UPDATE SET v = r.v + excluded.v",
            "INSERT INTO r(u) VALUES ('a') ON CONFLICT(id) DO UPDATE SET v = r.v + 5",
            "INSERT INTO rc(a, b, v) VALUES (1, 2, 10) ON CONFLICT(a, b) DO UPDATE SET v = rc.v + excluded.v",
        ];
        for sql in single_rowid_sqls {
            assert!(
                !explain_has_pg_upsert_rowid(conn, sql),
                "{ctx}: single-row PG DO UPDATE must emit zero PgUpsertRowid: `{sql}`"
            );
            assert!(
                !explain_has_bulk_insert(conn, sql),
                "{ctx}: single-row PG DO UPDATE must not emit BulkInsert: `{sql}`"
            );
        }

        // Execute single-row insert then single-row conflict update on both rowid tables.
        conn.execute(single_rowid_sqls[0]).unwrap();
        assert_eq!(conn.changes(), 1, "{ctx}: 1-row insert changes");
        conn.execute(single_rowid_sqls[0]).unwrap();
        assert_eq!(conn.changes(), 1, "{ctx}: 1-row update changes");
        conn.execute(single_rowid_sqls[3]).unwrap();
        assert_rows_typed(
            &query(conn, "SELECT id, u, v FROM r ORDER BY id"),
            &[vec![int(1), text("a"), int(25)]],
            &format!("{ctx}: single-row r final"),
        );

        conn.execute(single_rowid_sqls[4]).unwrap();
        conn.execute(single_rowid_sqls[4]).unwrap();
        assert_rows_typed(
            &query(conn, "SELECT a, b, v FROM rc ORDER BY a, b"),
            &[vec![int(1), int(2), int(20)]],
            &format!("{ctx}: single-row rc final"),
        );

        // Multi-row standard VDBE fallback (DO UPDATE WHERE) MUST emit PgUpsertRowid & raise 21000!
        let multi_where_sql = "INSERT INTO r(id, u, v) VALUES (10, 'x', 1), (10, 'y', 2) \
                               ON CONFLICT(id) DO UPDATE SET v = excluded.v WHERE true";
        assert!(
            explain_has_pg_upsert_rowid(conn, multi_where_sql),
            "{ctx}: multi-row VDBE DO UPDATE must emit PgUpsertRowid"
        );
        let err = conn.execute(multi_where_sql).unwrap_err();
        assert_pg_21000(err, &format!("{ctx}: multi-row VDBE 21000"));
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM r WHERE id = 10"),
            0,
            "{ctx}"
        );

        // Multi-row BulkInsert fast path MUST also raise 21000 and roll back atomically!
        let multi_bulk_sql = "INSERT INTO r(id, u, v) VALUES (10, 'x', 1), (10, 'y', 2) \
                              ON CONFLICT(id) DO UPDATE SET v = excluded.v";
        assert!(
            explain_has_bulk_insert(conn, multi_bulk_sql),
            "{ctx}: multi-row BulkInsert DO UPDATE"
        );
        let err = conn.execute(multi_bulk_sql).unwrap_err();
        assert_pg_21000(err, &format!("{ctx}: multi-row BulkInsert 21000"));
        assert_eq!(
            scalar_i64(conn, "SELECT count(*) FROM r WHERE id = 10"),
            0,
            "{ctx}"
        );

        // --- B. WITHOUT ROWID tables (WAL & Versioned; PagerMvcc does not support WITHOUT ROWID) ---
        if mode != StorageMode::PagerMvcc {
            conn.execute(
                "CREATE TABLE wr_nc(\
                    k TEXT COLLATE NOCASE, \
                    n BIGINT, \
                    v BIGINT, \
                    PRIMARY KEY(k, n)\
                ) WITHOUT ROWID",
            )
            .unwrap();
            conn.execute(
                "CREATE TABLE wr_rt(\
                    k TEXT COLLATE RTRIM PRIMARY KEY, \
                    v BIGINT\
                ) WITHOUT ROWID",
            )
            .unwrap();
            conn.execute(
                "CREATE TABLE wr_loc(\
                    k TEXT COLLATE \"en-US\" PRIMARY KEY, \
                    v BIGINT\
                ) WITHOUT ROWID",
            )
            .unwrap();

            // Single-row WITHOUT ROWID DO UPDATE emits ZERO PgUpsertRowid!
            let wr_1row_nc = "INSERT INTO wr_nc(k, n, v) VALUES ('Alpha', 1, 10) \
                              ON CONFLICT(k, n) DO UPDATE SET v = wr_nc.v + excluded.v";
            let wr_1row_loc = "INSERT INTO wr_loc(k, v) VALUES ('Cafe', 10) \
                               ON CONFLICT(k) DO UPDATE SET v = wr_loc.v + excluded.v";
            assert!(
                !explain_has_pg_upsert_rowid(conn, wr_1row_nc),
                "{ctx}: single-row WITHOUT ROWID NOCASE must omit PgUpsertRowid"
            );
            assert!(
                !explain_has_pg_upsert_rowid(conn, wr_1row_loc),
                "{ctx}: single-row WITHOUT ROWID locale collation must omit PgUpsertRowid"
            );
            conn.execute(wr_1row_nc).unwrap();
            conn.execute(
                "INSERT INTO wr_nc(k, n, v) VALUES ('ALPHA', 1, 5) \
                 ON CONFLICT(k, n) DO UPDATE SET v = wr_nc.v + excluded.v",
            )
            .unwrap();
            assert_rows_typed(
                &query(conn, "SELECT k, n, v FROM wr_nc"),
                &[vec![text("Alpha"), int(1), int(15)]],
                &format!("{ctx}: single-row WITHOUT ROWID NOCASE update"),
            );

            // Multi-row WITHOUT ROWID DO UPDATE MUST emit PgUpsertRowid and enforce 21000 across
            // NOCASE, RTRIM, and ICU locale collations (NFC vs NFD canonical equivalence)!
            let wr_multi_nc = "INSERT INTO wr_nc(k, n, v) VALUES ('Beta', 2, 1), ('BETA', 2, 2) \
                               ON CONFLICT(k, n) DO UPDATE SET v = excluded.v";
            assert!(
                explain_has_pg_upsert_rowid(conn, wr_multi_nc),
                "{ctx}: multi-row WITHOUT ROWID NOCASE must emit PgUpsertRowid"
            );
            let err = conn.execute(wr_multi_nc).unwrap_err();
            assert_pg_21000(err, &format!("{ctx}: WITHOUT ROWID NOCASE 21000"));
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM wr_nc"),
                1,
                "{ctx}: NOCASE rollback"
            );

            let wr_multi_rt = "INSERT INTO wr_rt(k, v) VALUES ('pad', 1), ('pad   ', 2) \
                               ON CONFLICT(k) DO UPDATE SET v = excluded.v";
            assert!(
                explain_has_pg_upsert_rowid(conn, wr_multi_rt),
                "{ctx}: multi-row WITHOUT ROWID RTRIM must emit PgUpsertRowid"
            );
            let err = conn.execute(wr_multi_rt).unwrap_err();
            assert_pg_21000(err, &format!("{ctx}: WITHOUT ROWID RTRIM 21000"));
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM wr_rt"),
                0,
                "{ctx}: RTRIM rollback"
            );

            // Byte-distinct NFC (`caf\u{00e9}`) and NFD (`cafe\u{0301}`) compare equal under ICU
            // locale collation `"en-US"`, exercising `CollationSeq::Locale` in `PgUpsertWithoutRowidTracker`.
            let wr_multi_loc =
                "INSERT INTO wr_loc(k, v) VALUES ('caf\u{00e9}', 1), ('cafe\u{0301}', 2) \
                                ON CONFLICT(k) DO UPDATE SET v = excluded.v";
            assert!(
                explain_has_pg_upsert_rowid(conn, wr_multi_loc),
                "{ctx}: multi-row WITHOUT ROWID locale collation must emit PgUpsertRowid"
            );
            let err = conn.execute(wr_multi_loc).unwrap_err();
            assert_pg_21000(err, &format!("{ctx}: WITHOUT ROWID locale collation 21000"));
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM wr_loc"),
                0,
                "{ctx}: locale collation rollback"
            );

            // Prepared WITHOUT ROWID multi-row reuse after 21000 clears flat key arena cleanly!
            let mut wr_stmt = conn
                .prepare(
                    "INSERT INTO wr_loc(k, v) VALUES (?1, ?2), (?3, ?4) \
                     ON CONFLICT(k) DO UPDATE SET v = wr_loc.v + excluded.v",
                )
                .unwrap();
            for (i, v) in [
                text("r\u{00e9}sum\u{00e9}"),
                int(10),
                text("re\u{0301}sume\u{0301}"),
                int(20),
            ]
            .iter()
            .enumerate()
            {
                wr_stmt
                    .bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                    .unwrap();
            }
            let err = wr_stmt.run_ignore_rows().unwrap_err();
            assert_pg_21000(err, &format!("{ctx}: prepared WITHOUT ROWID locale 21000"));

            wr_stmt.reset().unwrap();
            for (i, v) in [
                text("r\u{00e9}sum\u{00e9}"),
                int(10),
                text("world"),
                int(20),
            ]
            .iter()
            .enumerate()
            {
                wr_stmt
                    .bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                    .unwrap();
            }
            wr_stmt.run_ignore_rows().unwrap();
            assert_rows_typed(
                &query(conn, "SELECT k, v FROM wr_loc ORDER BY k"),
                &[
                    vec![text("r\u{00e9}sum\u{00e9}"), int(10)],
                    vec![text("world"), int(20)],
                ],
                &format!("{ctx}: prepared WITHOUT ROWID locale reuse after 21000"),
            );
        }

        assert_integrity_ok(conn, &ctx);
    }
}

/// Deterministic counting-allocator regression guard (`W4-B3` R4, `T-T1.7.1`, `AC-T1.8.6`):
/// on warmed 100-row 50%-conflict batches across `DO UPDATE`, `DO NOTHING`, and `OR IGNORE`,
/// `Insn::BulkInsert` must make strictly fewer execution heap allocations and allocate strictly
/// fewer bytes than the ordinary VDBE fallback (`+?` on first placeholder) on the exact same
/// binary, while producing identical row count, `SUM(v)`, secondary-index tag histogram, and
/// `PRAGMA integrity_check = ok`.
#[test]
fn w4b3_r4_bulk_upsert_allocates_strictly_less_than_vdbe_across_all_three_modes() {
    if amphora_engine::storage::versioned::switch::asked() {
        return;
    }
    const SEED_ROWS: i64 = 2_000;
    const BATCH_SIZE: i64 = 100;
    const WARMUP_BATCHES: usize = 2;
    const TOTAL_BATCHES: usize = (SEED_ROWS / (BATCH_SIZE / 2)) as usize; // 40 batches: each seed key hit once
    const MEASURED_BATCHES: usize = TOTAL_BATCHES - WARMUP_BATCHES;

    #[derive(Debug)]
    struct ArmOutcome {
        measured_allocs: u64,
        measured_bytes: u64,
        rows: i64,
        sum_v: i64,
        tag_hist: Vec<Vec<Value>>,
    }

    let run_arm = |mode: &str, force_vdbe_fallback: bool| -> ArmOutcome {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join(format!("{mode}.db"));
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let dialect: Arc<dyn Dialect> = Arc::new(SqliteDialect);
        let opts = OpenOptions::new(dialect).db_opts(DatabaseOpts::new());
        let db = Database::open(io, db_path.to_str().unwrap(), opts).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        conn.execute("PRAGMA journal_mode = WAL").unwrap();
        conn.execute("PRAGMA synchronous = FULL").unwrap();
        conn.execute(
            "CREATE TABLE items (
                id INTEGER PRIMARY KEY,
                k INTEGER NOT NULL UNIQUE,
                v INTEGER NOT NULL,
                tag TEXT NOT NULL
            )",
        )
        .unwrap();
        conn.execute("CREATE INDEX idx_items_tag ON items(tag)")
            .unwrap();

        conn.execute("BEGIN").unwrap();
        for base in (0..SEED_ROWS).step_by(500) {
            let mut sql = String::from("INSERT INTO items(id, k, v, tag) VALUES ");
            for i in base..(base + 500).min(SEED_ROWS) {
                if i > base {
                    sql.push(',');
                }
                let tag_bucket = i % 64;
                sql.push_str(&format!("({i}, {}, {}, 't{tag_bucket:02}')", i * 2, i));
            }
            conn.execute(&sql).unwrap();
        }
        conn.execute("COMMIT").unwrap();

        let mut placeholders = String::with_capacity(BATCH_SIZE as usize * 10);
        for r in 0..BATCH_SIZE {
            if r > 0 {
                placeholders.push(',');
            }
            placeholders.push_str("(?,?,?,?)");
        }
        let mut sql = match mode {
            "do_update" => format!(
                "INSERT INTO items(id, k, v, tag) VALUES {placeholders} \
                 ON CONFLICT(id) DO UPDATE SET v = excluded.v, tag = excluded.tag"
            ),
            "do_nothing" => format!(
                "INSERT INTO items(id, k, v, tag) VALUES {placeholders} ON CONFLICT DO NOTHING"
            ),
            "or_ignore" => {
                format!("INSERT OR IGNORE INTO items(id, k, v, tag) VALUES {placeholders}")
            }
            other => panic!("unknown mode {other}"),
        };
        if force_vdbe_fallback {
            sql = sql.replacen("(?,?,?,?)", "(+?,?,?,?)", 1);
            assert!(
                !explain_has_bulk_insert(&conn, &sql),
                "{mode}: fallback control must not select BulkInsert"
            );
        } else {
            assert!(
                explain_has_bulk_insert(&conn, &sql),
                "{mode}: bulk arm must select BulkInsert"
            );
        }

        let mut stmt = conn.prepare(&sql).unwrap();
        let fast_before = conn.bulk_insert_fast_path_runs();
        let mut conflict_cursor: i64 = 0;
        let mut next_new_id: i64 = SEED_ROWS;
        let mut measured_allocs: u64 = 0;
        let mut measured_bytes: u64 = 0;

        for batch in 0..TOTAL_BATCHES {
            stmt.reset().unwrap();
            let mut param_idx = 1usize;
            for j in 0..BATCH_SIZE {
                let (id, k, v, tag) = if j % 2 == 0 {
                    let cid = (conflict_cursor * 7919) % SEED_ROWS;
                    conflict_cursor += 1;
                    (
                        cid,
                        cid * 2,
                        cid + 100 + (conflict_cursor % 1000),
                        format!("u{:02}", conflict_cursor % 64),
                    )
                } else {
                    let nid = next_new_id;
                    next_new_id += 1;
                    (nid, nid * 2, nid, format!("n{:02}", nid % 64))
                };
                stmt.bind_at(std::num::NonZero::new(param_idx).unwrap(), int(id))
                    .unwrap();
                stmt.bind_at(std::num::NonZero::new(param_idx + 1).unwrap(), int(k))
                    .unwrap();
                stmt.bind_at(std::num::NonZero::new(param_idx + 2).unwrap(), int(v))
                    .unwrap();
                stmt.bind_at(std::num::NonZero::new(param_idx + 3).unwrap(), text(&tag))
                    .unwrap();
                param_idx += 4;
            }
            let (res, allocs, bytes) = count_thread_allocs(|| stmt.run_ignore_rows());
            res.unwrap();
            if batch >= WARMUP_BATCHES {
                measured_allocs += allocs;
                measured_bytes += bytes;
            }
        }

        let fast_runs = conn.bulk_insert_fast_path_runs() - fast_before;
        let expected_fast = if force_vdbe_fallback {
            0
        } else {
            TOTAL_BATCHES as u64
        };
        assert_eq!(
            fast_runs, expected_fast,
            "{mode} fallback={force_vdbe_fallback}: fast_path_runs mismatch"
        );
        drop(stmt);

        let expected_rows = SEED_ROWS + (TOTAL_BATCHES as i64) * (BATCH_SIZE / 2);
        let expected_sum = expected_rows * (expected_rows - 1) / 2
            + if mode == "do_update" {
                (0..SEED_ROWS).map(|k| 100 + ((k + 1) % 1000)).sum::<i64>()
            } else {
                0
            };

        let check_rows = query(&conn, "SELECT COUNT(*), SUM(v) FROM items");
        let rows = match &check_rows[0][0] {
            Value::Numeric(Numeric::Integer(n)) => *n,
            other => panic!("unexpected row count {other:?}"),
        };
        let sum_v = match &check_rows[0][1] {
            Value::Numeric(Numeric::Integer(n)) => *n,
            other => panic!("unexpected sum(v) {other:?}"),
        };
        assert_eq!(rows, expected_rows, "{mode}: row count mismatch");
        assert_eq!(sum_v, expected_sum, "{mode}: analytical SUM(v) mismatch");
        assert_integrity_ok(&conn, &format!("{mode} fallback={force_vdbe_fallback}"));

        let tag_hist = query(
            &conn,
            "SELECT tag, COUNT(*) FROM items GROUP BY tag ORDER BY tag",
        );

        ArmOutcome {
            measured_allocs,
            measured_bytes,
            rows,
            sum_v,
            tag_hist,
        }
    };

    let mut failures = Vec::new();
    for mode in ["do_update", "do_nothing", "or_ignore"] {
        let bulk = run_arm(mode, false);
        let vdbe = run_arm(mode, true);
        assert_eq!(bulk.rows, vdbe.rows, "{mode}: bulk vs vdbe row parity");
        assert_eq!(bulk.sum_v, vdbe.sum_v, "{mode}: bulk vs vdbe SUM(v) parity");
        assert_rows_typed(
            &bulk.tag_hist,
            &vdbe.tag_hist,
            &format!("{mode}: bulk vs vdbe secondary index tag histogram parity"),
        );

        let bulk_per_batch = bulk.measured_allocs as f64 / MEASURED_BATCHES as f64;
        let vdbe_per_batch = vdbe.measured_allocs as f64 / MEASURED_BATCHES as f64;
        let bulk_bytes_per_batch = bulk.measured_bytes as f64 / MEASURED_BATCHES as f64;
        let vdbe_bytes_per_batch = vdbe.measured_bytes as f64 / MEASURED_BATCHES as f64;
        eprintln!(
            "w4b3_r4_alloc {mode}: bulk={:.1} allocs/batch ({:.0} B/batch) vs vdbe={:.1} allocs/batch ({:.0} B/batch) | total {} vs {} allocs, {} vs {} B",
            bulk_per_batch,
            bulk_bytes_per_batch,
            vdbe_per_batch,
            vdbe_bytes_per_batch,
            bulk.measured_allocs,
            vdbe.measured_allocs,
            bulk.measured_bytes,
            vdbe.measured_bytes,
        );
        if bulk.measured_allocs >= vdbe.measured_allocs {
            failures.push(format!(
                "{mode}: alloc count regression bulk={} [{:.1}/batch] >= vdbe={} [{:.1}/batch]",
                bulk.measured_allocs, bulk_per_batch, vdbe.measured_allocs, vdbe_per_batch
            ));
        }
        if bulk.measured_bytes >= vdbe.measured_bytes {
            failures.push(format!(
                "{mode}: alloc bytes regression bulk={} B [{:.0}/batch] >= vdbe={} B [{:.0}/batch]",
                bulk.measured_bytes,
                bulk_bytes_per_batch,
                vdbe.measured_bytes,
                vdbe_bytes_per_batch
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "BulkInsert must allocate strictly less than VDBE fallback across all three modes:\n{}",
        failures.join("\n")
    );
}

/// Edge-case conformance for R4 fixes (`W4-B3` R4, `T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// 1. Simultaneous RHS evaluation (`SET a = b, b = a`), untouched TEXT/BLOB column retention,
///    unsettled-affinity coercion in single-op `SET`, `ALTER TABLE ADD COLUMN ... DEFAULT` short
///    disk rows, repeated same-PK runs (`SQLite` fold vs `PG 21000`), post-error prepared reuse,
///    immediate child FKs on updated disk rows, and `OR REPLACE` with secondary indexes.
/// 2. Unpacked `seek_unpacked_values` over composite `COLLATE NOCASE` / `DESC` keys and wide
///    `> 16`-column indexes spilling `UnpackedKeyBuf` past `STACK_ALLOC_KEY_VALS_MAX`, across
///    `WAL`, `PagerMvcc`, and `Versioned`.
/// 3. Strictly-increasing UNIQUE fast path vs adjacent ties, disordered non-adjacent duplicates,
///    NULLs, and `COLLATE NOCASE` arrival-order suppression.
#[test]
fn w4b3_r4_conflict_scratch_unpacked_probe_and_monotonic_unique_edge_cases() {
    for &dialect in &DIALECTS {
        for &mode in &STORAGE_MODES {
            let db = open_db(dialect, mode);
            let conn = &db.conn;
            let ctx = format!("{dialect:?}/{mode:?}");

            // 1a. Simultaneous RHS swap (`SET a = b, b = a`) + untouched BLOB/TEXT + short disk row
            //     after ALTER TABLE ADD COLUMN DEFAULT (SQLite) + prepared reuse across batches/errors.
            match dialect {
                DialectKind::Sqlite => {
                    conn.execute(
                        "CREATE TABLE swap_t (
                            id INTEGER PRIMARY KEY,
                            a TEXT NOT NULL,
                            b TEXT NOT NULL,
                            keep_txt TEXT NOT NULL,
                            keep_blob BLOB NOT NULL,
                            chk INTEGER NOT NULL CHECK (chk >= 0)
                        )",
                    )
                    .unwrap();
                }
                DialectKind::Postgres => {
                    conn.execute(
                        "CREATE TABLE swap_t (
                            id INTEGER PRIMARY KEY,
                            a TEXT NOT NULL,
                            b TEXT NOT NULL,
                            keep_txt TEXT NOT NULL,
                            keep_blob BYTEA NOT NULL,
                            chk INTEGER NOT NULL CHECK (chk >= 0),
                            extra TEXT NOT NULL DEFAULT 'def_extra'
                        )",
                    )
                    .unwrap();
                }
            }
            let swap_idx_sql = match dialect {
                DialectKind::Sqlite => {
                    "CREATE INDEX idx_swap_ab ON swap_t(a COLLATE NOCASE, b DESC)"
                }
                DialectKind::Postgres => "CREATE INDEX idx_swap_ab ON swap_t(a, b DESC)",
            };
            conn.execute(swap_idx_sql).unwrap();
            let mut seed_swap = conn
                .prepare(
                    "INSERT INTO swap_t(id, a, b, keep_txt, keep_blob, chk) \
                     VALUES (?,?,?,?,?,?), (?,?,?,?,?,?)",
                )
                .unwrap();
            for (row_off, (id, a, b, kt, kb, chk)) in [
                (
                    1i64,
                    "alpha",
                    "beta",
                    "keep1",
                    &b"\xDE\xAD\xBE\xEF"[..],
                    10i64,
                ),
                (
                    2i64,
                    "gamma",
                    "delta",
                    "keep2",
                    &b"\xCA\xFE\xBA\xBE"[..],
                    20i64,
                ),
            ]
            .into_iter()
            .enumerate()
            {
                let base = row_off * 6;
                seed_swap
                    .bind_at(std::num::NonZero::new(base + 1).unwrap(), int(id))
                    .unwrap();
                seed_swap
                    .bind_at(std::num::NonZero::new(base + 2).unwrap(), text(a))
                    .unwrap();
                seed_swap
                    .bind_at(std::num::NonZero::new(base + 3).unwrap(), text(b))
                    .unwrap();
                seed_swap
                    .bind_at(std::num::NonZero::new(base + 4).unwrap(), text(kt))
                    .unwrap();
                seed_swap
                    .bind_at(
                        std::num::NonZero::new(base + 5).unwrap(),
                        Value::from_blob(kb.to_vec()),
                    )
                    .unwrap();
                seed_swap
                    .bind_at(std::num::NonZero::new(base + 6).unwrap(), int(chk))
                    .unwrap();
            }
            seed_swap.run_ignore_rows().unwrap();
            drop(seed_swap);
            if dialect == DialectKind::Sqlite {
                conn.execute(
                    "ALTER TABLE swap_t ADD COLUMN extra TEXT NOT NULL DEFAULT 'def_extra'",
                )
                .unwrap();
            }
            conn.execute("CREATE INDEX idx_swap_extra ON swap_t(extra)")
                .unwrap();

            let swap_sql = "INSERT INTO swap_t(id, a, b, keep_txt, keep_blob, chk, extra) \
                            VALUES (?,?,?,?,?,?,?), (?,?,?,?,?,?,?) \
                            ON CONFLICT(id) DO UPDATE SET \
                                a = swap_t.b, \
                                b = swap_t.a, \
                                chk = excluded.chk, \
                                extra = excluded.extra";
            // Bound `?` in a nullable SQLite rowid slot intentionally fails closed on PagerMvcc
            // (non-transactional rowid allocator); all other dialect/mode pairs execute BulkInsert.
            let expect_param_rowid_bulk =
                !(dialect == DialectKind::Sqlite && mode == StorageMode::PagerMvcc);
            assert_eq!(
                explain_has_bulk_insert(conn, swap_sql),
                expect_param_rowid_bulk,
                "{ctx}: swap_sql BulkInsert eligibility"
            );
            let mut stmt = conn.prepare(swap_sql).unwrap();

            // Batch 1: hit short disk row 1 (swaps a<->b, updates extra), insert fresh row 3.
            let bind_two =
                |s: &mut amphora_engine::Statement,
                 r1: (i64, &str, &str, &str, &[u8], i64, &str),
                 r2: (i64, &str, &str, &str, &[u8], i64, &str)| {
                    s.reset().unwrap();
                    for (row_off, r) in [r1, r2].iter().enumerate() {
                        let base = row_off * 7;
                        s.bind_at(std::num::NonZero::new(base + 1).unwrap(), int(r.0))
                            .unwrap();
                        s.bind_at(std::num::NonZero::new(base + 2).unwrap(), text(r.1))
                            .unwrap();
                        s.bind_at(std::num::NonZero::new(base + 3).unwrap(), text(r.2))
                            .unwrap();
                        s.bind_at(std::num::NonZero::new(base + 4).unwrap(), text(r.3))
                            .unwrap();
                        s.bind_at(
                            std::num::NonZero::new(base + 5).unwrap(),
                            Value::from_blob(r.4.to_vec()),
                        )
                        .unwrap();
                        s.bind_at(std::num::NonZero::new(base + 6).unwrap(), int(r.5))
                            .unwrap();
                        s.bind_at(std::num::NonZero::new(base + 7).unwrap(), text(r.6))
                            .unwrap();
                    }
                };

            bind_two(
                &mut stmt,
                (1, "ignored_a", "ignored_b", "x", b"\x00", 11, "e1"),
                (3, "eps", "zeta", "keep3", b"\x11\x22", 30, "e3"),
            );
            stmt.run_ignore_rows().unwrap();

            // Batch 2: fail CHECK constraint on row 2 -> must rollback cleanly and leave statement reusable.
            bind_two(
                &mut stmt,
                (2, "x", "y", "z", b"\x00", -5, "bad"),
                (4, "eta", "theta", "keep4", b"\x33", 40, "e4"),
            );
            let err = stmt.run_ignore_rows().unwrap_err();
            assert!(
                matches!(err, LimboError::Constraint(_)),
                "{ctx}: expected CHECK constraint failure, got {err:?}"
            );

            // Batch 3: reuse prepared statement after error; swap row 1 back and swap row 2 once.
            bind_two(
                &mut stmt,
                (1, "x", "y", "z", b"\x00", 12, "e1b"),
                (2, "x", "y", "z", b"\x00", 22, "e2"),
            );
            stmt.run_ignore_rows().unwrap();
            drop(stmt);

            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id, a, b, keep_txt, keep_blob, chk, extra FROM swap_t ORDER BY id",
                ),
                &[
                    vec![
                        int(1),
                        text("alpha"),
                        text("beta"),
                        text("keep1"),
                        Value::from_blob(vec![0xDE, 0xAD, 0xBE, 0xEF]),
                        int(12),
                        text("e1b"),
                    ],
                    vec![
                        int(2),
                        text("delta"),
                        text("gamma"),
                        text("keep2"),
                        Value::from_blob(vec![0xCA, 0xFE, 0xBA, 0xBE]),
                        int(22),
                        text("e2"),
                    ],
                    vec![
                        int(3),
                        text("eps"),
                        text("zeta"),
                        text("keep3"),
                        Value::from_blob(vec![0x11, 0x22]),
                        int(30),
                        text("e3"),
                    ],
                ],
                &format!("{ctx}: swap_t final rows"),
            );
            // Verify secondary index lookups find updated keys and no ghost old keys remain.
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id FROM swap_t WHERE extra = 'def_extra' ORDER BY id",
                ),
                &[],
                &format!("{ctx}: old default extra index entry deleted"),
            );
            assert_rows_typed(
                &query(conn, "SELECT id FROM swap_t WHERE extra = 'e1b'"),
                &[vec![int(1)]],
                &format!("{ctx}: updated extra index entry visible"),
            );
            let swapped_lookup = match dialect {
                DialectKind::Sqlite => "SELECT id FROM swap_t WHERE a = 'DELTA' COLLATE NOCASE",
                DialectKind::Postgres => "SELECT id FROM swap_t WHERE a = 'delta'",
            };
            assert_rows_typed(
                &query(conn, swapped_lookup),
                &[vec![int(2)]],
                &format!("{ctx}: swapped index key visible"),
            );

            // 1b. Immediate child FK on updated disk row (tracked projection must retain FK column).
            conn.execute("PRAGMA foreign_keys = ON").unwrap();
            conn.execute("CREATE TABLE fk_p (pid TEXT PRIMARY KEY)")
                .unwrap();
            conn.execute("INSERT INTO fk_p VALUES ('p1'), ('p2')")
                .unwrap();
            conn.execute(
                "CREATE TABLE fk_c (id INTEGER PRIMARY KEY, pid TEXT REFERENCES fk_p(pid), v INT)",
            )
            .unwrap();
            conn.execute("INSERT INTO fk_c VALUES (1, 'p1', 10)")
                .unwrap();
            let fk_ok = "INSERT INTO fk_c(id, pid, v) VALUES (1, 'p2', 11), (2, 'p1', 20) \
                         ON CONFLICT(id) DO UPDATE SET pid = excluded.pid, v = excluded.v";
            assert!(explain_has_bulk_insert(conn, fk_ok), "{ctx}: fk_ok bulk");
            conn.execute(fk_ok).unwrap();
            let fk_bad = "INSERT INTO fk_c(id, pid, v) VALUES (1, 'missing', 12), (3, 'p1', 30) \
                          ON CONFLICT(id) DO UPDATE SET pid = excluded.pid, v = excluded.v";
            assert!(explain_has_bulk_insert(conn, fk_bad), "{ctx}: fk_bad bulk");
            let fk_err = conn.execute(fk_bad).unwrap_err();
            assert!(
                matches!(fk_err, LimboError::ForeignKeyConstraint(_)),
                "{ctx}: expected immediate FK failure on updated disk row, got {fk_err:?}"
            );
            assert_rows_typed(
                &query(conn, "SELECT id, pid, v FROM fk_c ORDER BY id"),
                &[
                    vec![int(1), text("p2"), int(11)],
                    vec![int(2), text("p1"), int(20)],
                ],
                &format!("{ctx}: fk_c rolled back cleanly"),
            );
            conn.execute("PRAGMA foreign_keys = OFF").unwrap();

            // 2. Wide 18-column UNIQUE index (> STACK_ALLOC_KEY_VALS_MAX = 16) exercising
            //    UnpackedKeyBuf heap-spill path for UNIQUE probes and old-key deletes.
            let col_defs = (0..18)
                .map(|i| format!("c{i} INTEGER NOT NULL"))
                .collect::<Vec<_>>()
                .join(", ");
            let col_names = (0..18)
                .map(|i| format!("c{i}"))
                .collect::<Vec<_>>()
                .join(", ");
            conn.execute(format!(
                "CREATE TABLE wide_u (id INTEGER PRIMARY KEY, {col_defs}, tag TEXT NOT NULL)"
            ))
            .unwrap();
            conn.execute(format!(
                "CREATE UNIQUE INDEX idx_wide_u ON wide_u({col_names})"
            ))
            .unwrap();
            conn.execute(format!(
                "CREATE INDEX idx_wide_nonu ON wide_u({col_names}, tag)"
            ))
            .unwrap();
            let wide_vals = |id: i64, seed: i64, tag: &str| {
                let cols = (0..18)
                    .map(|i| (seed + i).to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("({id}, {cols}, '{tag}')")
            };
            conn.execute(format!(
                "INSERT INTO wide_u(id, {col_names}, tag) VALUES {}, {}",
                wide_vals(1, 100, "old1"),
                wide_vals(2, 200, "old2"),
            ))
            .unwrap();
            let wide_upsert = format!(
                "INSERT INTO wide_u(id, {col_names}, tag) VALUES {}, {}, {} \
                 ON CONFLICT(id) DO UPDATE SET tag = excluded.tag",
                wide_vals(1, 100, "new1"),
                wide_vals(3, 300, "new3"),
                wide_vals(4, 400, "new4"),
            );
            assert!(
                explain_has_bulk_insert(conn, &wide_upsert),
                "{ctx}: wide_upsert must use BulkInsert"
            );
            conn.execute(&wide_upsert).unwrap();
            // Duplicate on 18-column UNIQUE key must be caught by unpacked spill probe!
            let wide_dup = format!(
                "INSERT INTO wide_u(id, {col_names}, tag) VALUES {}, {} \
                 ON CONFLICT DO NOTHING",
                wide_vals(5, 300, "dup_of_3"),
                wide_vals(6, 500, "fresh_6"),
            );
            assert!(
                explain_has_bulk_insert(conn, &wide_dup),
                "{ctx}: wide_dup must use BulkInsert"
            );
            conn.execute(&wide_dup).unwrap();
            assert_rows_typed(
                &query(conn, "SELECT id, tag FROM wide_u ORDER BY id"),
                &[
                    vec![int(1), text("new1")],
                    vec![int(2), text("old2")],
                    vec![int(3), text("new3")],
                    vec![int(4), text("new4")],
                    vec![int(6), text("fresh_6")],
                ],
                &format!("{ctx}: wide 18-column index upsert & probe"),
            );

            // 3. Monotonic UNIQUE fast path vs adjacent ties, disordered duplicates, NULLs, and
            //    collation-aware arrival-order suppression under DO NOTHING / OR IGNORE.
            let mono_ddl = match dialect {
                DialectKind::Sqlite => {
                    "CREATE TABLE mono_u (
                        id INTEGER PRIMARY KEY,
                        k TEXT UNIQUE COLLATE NOCASE,
                        v INTEGER NOT NULL
                    )"
                }
                DialectKind::Postgres => {
                    "CREATE TABLE mono_u (
                        id INTEGER PRIMARY KEY,
                        k TEXT UNIQUE,
                        v INTEGER NOT NULL
                    )"
                }
            };
            conn.execute(mono_ddl).unwrap();
            // 3a. Strictly increasing PK and strictly increasing k (with NULL mixed in):
            let mono_inc = "INSERT INTO mono_u(id, k, v) VALUES \
                            (1, 'a', 1), (2, NULL, 2), (3, 'b', 3), (4, 'c', 4) \
                            ON CONFLICT DO NOTHING";
            assert!(explain_has_bulk_insert(conn, mono_inc), "{ctx}: mono_inc");
            conn.execute(mono_inc).unwrap();

            // 3b. Disordered non-adjacent duplicate (row 0 vs row 2): arrival order MUST keep
            //     row 0 (id=20, v=200) and suppress row 2 (id=10, v=100) even though id=10 < id=20!
            let (k_first, k_dup) = match dialect {
                DialectKind::Sqlite => ("D", "d"),
                DialectKind::Postgres => ("d", "d"),
            };
            let mono_disordered_tie = format!(
                "INSERT INTO mono_u(id, k, v) VALUES \
                 (20, '{k_first}', 200), (15, 'e', 150), (10, '{k_dup}', 100), (5, NULL, 50) \
                 ON CONFLICT DO NOTHING"
            );
            assert!(
                explain_has_bulk_insert(conn, &mono_disordered_tie),
                "{ctx}: mono_disordered_tie"
            );
            conn.execute(&mono_disordered_tie).unwrap();

            // 3c. Adjacent tie after PK sort ('f' vs 'F') under OR IGNORE: arrival order MUST keep
            //     first arriving row (id=30, v=300) and suppress id=25.
            if dialect == DialectKind::Sqlite {
                let mono_adj_tie = "INSERT OR IGNORE INTO mono_u(id, k, v) VALUES \
                                    (30, 'f', 300), (25, 'F', 250), (28, 'g', 280)";
                assert!(
                    explain_has_bulk_insert(conn, mono_adj_tie),
                    "{ctx}: mono_adj_tie"
                );
                conn.execute(mono_adj_tie).unwrap();
            }

            let mut expected_mono = vec![
                vec![int(1), text("a"), int(1)],
                vec![int(2), Value::Null, int(2)],
                vec![int(3), text("b"), int(3)],
                vec![int(4), text("c"), int(4)],
                vec![int(5), Value::Null, int(50)],
                vec![int(15), text("e"), int(150)],
                vec![int(20), text(k_first), int(200)],
            ];
            if dialect == DialectKind::Sqlite {
                expected_mono.push(vec![int(28), text("g"), int(280)]);
                expected_mono.push(vec![int(30), text("f"), int(300)]);
            }
            assert_rows_typed(
                &query(conn, "SELECT id, k, v FROM mono_u ORDER BY id"),
                &expected_mono,
                &format!("{ctx}: monotonic vs disordered/tie UNIQUE suppression"),
            );

            assert_integrity_ok(conn, &ctx);
        }
    }
}

/// Deterministic in-memory `IO` that defers every read/write/sync/truncate completion until the
/// next `IO::step()`, forcing `StepResult::IO` yields on every storage I/O without requiring an
/// optional cargo feature.
struct DeferredMemoryIO {
    clock: MemoryIO,
    files: Mutex<HashMap<String, (FileId, Arc<DeferredMemoryFile>)>>,
    pending: Arc<Mutex<VecDeque<(Completion, i32)>>>,
}

struct DeferredMemoryFile {
    data: Mutex<Vec<u8>>,
    pending: Arc<Mutex<VecDeque<(Completion, i32)>>>,
}

impl DeferredMemoryIO {
    fn new() -> Self {
        Self {
            clock: MemoryIO::new(),
            files: Mutex::new(HashMap::new()),
            pending: Arc::new(Mutex::new(VecDeque::new())),
        }
    }
}

impl Clock for DeferredMemoryIO {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        self.clock.current_time_monotonic()
    }

    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.clock.current_time_wall_clock()
    }
}

impl IO for DeferredMemoryIO {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        _direct: bool,
    ) -> amphora_engine::Result<Arc<dyn File>> {
        let mut files = self.files.lock().unwrap();
        if let Some((_, f)) = files.get(path) {
            return Ok(f.clone());
        }
        if !flags.contains(OpenFlags::Create) {
            return Err(amphora_engine::CompletionError::IOError(
                std::io::ErrorKind::NotFound,
                "open",
            )
            .into());
        }
        let id = FileId::from_path_hash(path);
        let file = Arc::new(DeferredMemoryFile {
            data: Mutex::new(Vec::new()),
            pending: self.pending.clone(),
        });
        files.insert(path.to_string(), (id, file.clone()));
        Ok(file)
    }

    fn remove_file(&self, path: &str) -> amphora_engine::Result<()> {
        self.files.lock().unwrap().remove(path);
        Ok(())
    }

    fn file_id(&self, path: &str) -> amphora_engine::Result<FileId> {
        self.files
            .lock()
            .unwrap()
            .get(path)
            .map(|(id, _)| *id)
            .ok_or_else(|| {
                amphora_engine::CompletionError::IOError(std::io::ErrorKind::NotFound, "file_id")
                    .into()
            })
    }

    fn supports_shared_wal_coordination(&self) -> bool {
        false
    }

    fn step(&self) -> amphora_engine::Result<()> {
        let drained = {
            let mut q = self.pending.lock().unwrap();
            std::mem::take(&mut *q)
        };
        for (c, res) in drained {
            c.complete(res);
        }
        Ok(())
    }
}

impl File for DeferredMemoryFile {
    fn lock_file(&self, _exclusive: bool) -> amphora_engine::Result<()> {
        Ok(())
    }

    fn unlock_file(&self) -> amphora_engine::Result<()> {
        Ok(())
    }

    fn pread(&self, pos: u64, c: Completion) -> amphora_engine::Result<Completion> {
        let data = self.data.lock().unwrap();
        let buf = c.as_read().buf();
        let slice = buf.as_mut_slice();
        let start = pos as usize;
        let n = if start >= data.len() {
            0
        } else {
            let avail = (data.len() - start).min(slice.len());
            slice[..avail].copy_from_slice(&data[start..start + avail]);
            avail
        };
        self.pending
            .lock()
            .unwrap()
            .push_back((c.clone(), n as i32));
        Ok(c)
    }

    fn pwrite(
        &self,
        pos: u64,
        buffer: Arc<Buffer>,
        c: Completion,
    ) -> amphora_engine::Result<Completion> {
        let mut data = self.data.lock().unwrap();
        let start = pos as usize;
        let src = buffer.as_slice();
        let end = start + src.len();
        if data.len() < end {
            data.resize(end, 0);
        }
        data[start..end].copy_from_slice(src);
        self.pending
            .lock()
            .unwrap()
            .push_back((c.clone(), src.len() as i32));
        Ok(c)
    }

    fn pwritev(
        &self,
        pos: u64,
        buffers: Vec<Arc<Buffer>>,
        c: Completion,
    ) -> amphora_engine::Result<Completion> {
        let mut data = self.data.lock().unwrap();
        let mut offset = pos as usize;
        let mut total = 0usize;
        for b in &buffers {
            let src = b.as_slice();
            let end = offset + src.len();
            if data.len() < end {
                data.resize(end, 0);
            }
            data[offset..end].copy_from_slice(src);
            offset = end;
            total += src.len();
        }
        self.pending
            .lock()
            .unwrap()
            .push_back((c.clone(), total as i32));
        Ok(c)
    }

    fn sync(&self, c: Completion, _sync_type: FileSyncType) -> amphora_engine::Result<Completion> {
        self.pending.lock().unwrap().push_back((c.clone(), 0));
        Ok(c)
    }

    fn size(&self) -> amphora_engine::Result<u64> {
        Ok(self.data.lock().unwrap().len() as u64)
    }

    fn truncate(&self, len: u64, c: Completion) -> amphora_engine::Result<Completion> {
        self.data.lock().unwrap().resize(len as usize, 0);
        self.pending.lock().unwrap().push_back((c.clone(), 0));
        Ok(c)
    }
}

/// Blocker #1 regression (`W4-B3` R5, `T-T1.7.1`, `AC-T1.8.6`):
/// Path 2b (`run_sorted_merged_table`) must not record `prev_fresh_table_rowid` before
/// `table_cursor.seek()` finishes yielding `StepResult::IO`, so cold-cache deferred I/O yields
/// on `ON CONFLICT(u) DO UPDATE` / `DO NOTHING` never abort valid batches with spurious
/// `UNIQUE constraint failed: t.id`, while genuine duplicate explicit PKs still fail.
#[test]
fn w4b3_r5_path2b_sorted_merged_table_survives_deferred_io_yields() {
    struct CaseOutcome {
        res: Result<u64, LimboError>,
        yields: usize,
        table_rows: Vec<Vec<Value>>,
        idx_rows: Vec<Vec<Value>>,
    }

    let run_case = |defer: bool, mode: &str, with_dup_pk: bool| -> CaseOutcome {
        let io: Arc<dyn IO> = if defer {
            Arc::new(DeferredMemoryIO::new())
        } else {
            Arc::new(MemoryIO::new())
        };
        let db_name = format!("path2b_{defer}_{mode}_{with_dup_pk}.db");
        let db = Database::open(
            io.clone(),
            &db_name,
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("PRAGMA cache_size = 2").unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, u TEXT UNIQUE, v TEXT NOT NULL)")
            .unwrap();
        // Seed enough wide rows across multiple B-tree leaves so cold seeks yield `StepResult::IO`.
        let seed_vals = (0..80)
            .map(|n| {
                format!(
                    "({}, 'u-{:04}', '{:04}{}')",
                    n * 4 + 1,
                    n,
                    n,
                    "x".repeat(220)
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        conn.execute(format!("INSERT INTO t(id, u, v) VALUES {seed_vals}"))
            .unwrap();
        drop(conn);
        drop(db);

        // Reopen on the same `IO`: warm cache (`yields == 0`) for the reference oracle vs cold
        // 2-page cache + deferred I/O for the yield-resumption arm.
        let db = Database::open(
            io.clone(),
            &db_name,
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        if defer {
            conn.execute("PRAGMA cache_size = 2").unwrap();
        }

        let mut rows = Vec::new();
        for n in 0..40 {
            if n % 2 == 0 {
                // Fresh explicit PK + fresh `u` interleaved across the whole keyspace.
                rows.push(format!(
                    "({}, 'new-{:04}', 'fresh-{:04}{}')",
                    n * 8 + 2,
                    n,
                    n,
                    "y".repeat(180)
                ));
            } else {
                // Existing `u` hitting disk row (exercises Path 2b merged fresh + disk update).
                rows.push(format!(
                    "({}, 'u-{:04}', 'upd-{:04}{}')",
                    n * 8 + 3,
                    n,
                    n,
                    "z".repeat(180)
                ));
            }
        }
        if with_dup_pk {
            // Genuine duplicate explicit PK (`id = 2`) in the same batch must still abort.
            rows.push(format!("(2, 'dup-pk-u', 'dup{}')", "w".repeat(120)));
        }
        let sql = match mode {
            "do_update" => format!(
                "INSERT INTO t(id, u, v) VALUES {} ON CONFLICT(u) DO UPDATE SET v = excluded.v",
                rows.join(", ")
            ),
            "do_nothing" => format!(
                "INSERT INTO t(id, u, v) VALUES {} ON CONFLICT(u) DO NOTHING",
                rows.join(", ")
            ),
            other => panic!("unexpected mode {other}"),
        };
        assert!(
            explain_has_bulk_insert(&conn, &sql),
            "Path 2b {mode} must select BulkInsert"
        );

        let mut stmt = conn.prepare(&sql).unwrap();
        let mut yields = 0usize;
        let step_res = loop {
            match stmt.step() {
                Ok(StepResult::Done) => break Ok(stmt.metrics().rows_written),
                Ok(StepResult::IO) => {
                    yields += 1;
                    io.step().unwrap();
                }
                Ok(StepResult::Yield) => io.step().unwrap(),
                Ok(other) => panic!("unexpected step result {other:?}"),
                Err(e) => break Err(e),
            }
        };
        drop(stmt);
        let table_rows = query(&conn, "SELECT id, u, v FROM t ORDER BY id");
        let idx_rows = query(
            &conn,
            "SELECT u, id FROM t INDEXED BY sqlite_autoindex_t_1 ORDER BY u",
        );
        assert_integrity_ok(
            &conn,
            &format!("path2b defer={defer} mode={mode} dup={with_dup_pk}"),
        );
        CaseOutcome {
            res: step_res,
            yields,
            table_rows,
            idx_rows,
        }
    };

    for mode in ["do_update", "do_nothing"] {
        let reference = run_case(false, mode, false);
        let deferred = run_case(true, mode, false);
        assert!(
            deferred.yields > 0,
            "path2b {mode}: DeferredMemoryIO must actually yield I/O"
        );
        let ref_writes = reference.res.unwrap();
        let def_writes = deferred.res.unwrap_or_else(|e| {
            panic!(
                "path2b {mode} spuriously failed under deferred I/O ({} yields): {e:?}",
                deferred.yields
            )
        });
        assert_eq!(def_writes, ref_writes, "path2b {mode}: rows_written parity");
        assert_rows_typed(
            &deferred.table_rows,
            &reference.table_rows,
            &format!("path2b {mode}: table parity"),
        );
        assert_rows_typed(
            &deferred.idx_rows,
            &reference.idx_rows,
            &format!("path2b {mode}: unique index parity"),
        );

        // Negative control: genuine duplicate explicit PK still fails with `t.id` UNIQUE error.
        let ref_dup = run_case(false, mode, true);
        let def_dup = run_case(true, mode, true);
        assert!(def_dup.yields > 0, "path2b {mode} dup: must yield I/O");
        assert_unique_err(
            ref_dup.res.unwrap_err(),
            "t.id",
            &format!("path2b {mode} ref dup"),
        );
        assert_unique_err(
            def_dup.res.unwrap_err(),
            "t.id",
            &format!("path2b {mode} def dup"),
        );
        assert_rows_typed(
            &def_dup.table_rows,
            &ref_dup.table_rows,
            &format!("path2b {mode}: dup rollback parity"),
        );
    }
}

/// Blocker #2 regression (`W4-B3` R5, `T-T1.7.1`, `AC-T1.8.6`):
/// Path 3 (`RowByRowStep::InsertUnique`) must persist `u_pos` after queuing NULL-keyed UNIQUE
/// index entries before `cursor.insert()` yields `StepResult::IO`, preventing duplicate
/// `(NULL, rowid)` writes into the earlier UNIQUE index on resume.
#[test]
fn w4b3_r5_path3_insert_unique_null_resume_no_duplicate_index_writes() {
    struct NullResumeOutcome {
        writes: u64,
        yields: usize,
        null_scan: Vec<Vec<Value>>,
        rows: Vec<Vec<Value>>,
        check: Vec<Vec<Value>>,
    }

    let run_case = |defer: bool, reverse: bool, policy: &str| -> NullResumeOutcome {
        let io: Arc<dyn IO> = if defer {
            Arc::new(DeferredMemoryIO::new())
        } else {
            Arc::new(MemoryIO::new())
        };
        let db_name = format!("null_resume_{defer}_{reverse}_{policy}.db");
        let db = Database::open(
            io.clone(),
            &db_name,
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("PRAGMA cache_size = 2").unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT)")
            .unwrap();
        let mut defs = [
            "CREATE UNIQUE INDEX ia ON t(a)",
            "CREATE UNIQUE INDEX ib ON t(b)",
        ];
        if reverse {
            defs.reverse();
        }
        for ddl in defs {
            conn.execute(ddl).unwrap();
        }
        let count = 80usize;
        let width = 300usize;
        let seed = (0..count)
            .map(|n| {
                format!(
                    "({}, 'seed-{n}', '{:04}{}')",
                    2 * n + 1,
                    2 * n,
                    "v".repeat(width)
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        conn.execute(format!("INSERT INTO t VALUES {seed}"))
            .unwrap();
        drop(conn);
        drop(db);

        let db = Database::open(
            io.clone(),
            &db_name,
            OpenOptions::new(Arc::new(SqliteDialect)),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        if defer {
            conn.execute("PRAGMA cache_size = 2").unwrap();
        }
        let vals = (0..count)
            .map(|n| {
                format!(
                    "({}, NULL, '{:04}{}')",
                    2 * n + 2,
                    2 * n + 1,
                    "v".repeat(width)
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let sql = match policy {
            "or_ignore" => format!("INSERT OR IGNORE INTO t VALUES {vals}"),
            "do_nothing" => format!("INSERT INTO t VALUES {vals} ON CONFLICT DO NOTHING"),
            other => panic!("unexpected policy {other}"),
        };
        assert!(
            explain_has_bulk_insert(&conn, &sql),
            "null_resume {policy} reverse={reverse} must select BulkInsert"
        );
        let mut stmt = conn.prepare(&sql).unwrap();
        let mut yields = 0usize;
        loop {
            match stmt.step().unwrap() {
                StepResult::Done => break,
                StepResult::IO => {
                    yields += 1;
                    io.step().unwrap();
                }
                StepResult::Yield => io.step().unwrap(),
                other => panic!("unexpected step result {other:?}"),
            }
        }
        let writes = stmt.metrics().rows_written;
        drop(stmt);
        let null_scan = query(
            &conn,
            "SELECT count(*) FROM t INDEXED BY ia WHERE a IS NULL",
        );
        let rows = query(&conn, "SELECT id, a, length(b) FROM t ORDER BY id");
        let check = query(&conn, "PRAGMA integrity_check");
        NullResumeOutcome {
            writes,
            yields,
            null_scan,
            rows,
            check,
        }
    };

    for policy in ["or_ignore", "do_nothing"] {
        for reverse in [false, true] {
            let reference = run_case(false, reverse, policy);
            let deferred = run_case(true, reverse, policy);
            assert!(
                deferred.yields > 0,
                "null_resume {policy} reverse={reverse}: must yield I/O"
            );
            assert_eq!(
                deferred.writes, reference.writes,
                "null_resume {policy} reverse={reverse}: rows_written diverged under {} I/O yields",
                deferred.yields
            );
            assert_rows_typed(
                &deferred.null_scan,
                &reference.null_scan,
                &format!("null_resume {policy} reverse={reverse}: NULL index count parity"),
            );
            assert_rows_typed(
                &deferred.rows,
                &reference.rows,
                &format!("null_resume {policy} reverse={reverse}: table row parity"),
            );
            assert_rows_typed(
                &deferred.check,
                &reference.check,
                &format!("null_resume {policy} reverse={reverse}: integrity_check"),
            );
            assert_eq!(deferred.check, vec![vec![text("ok")]]);
        }
    }
}

/// Blocker #3 regression (`W4-B3` R5/R6, `T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`):
/// Target-table vs `excluded` pseudo-table namespace resolution in `ON CONFLICT ... DO UPDATE SET`
/// must match each dialect's contract identically across `BulkInsert` and standard VDBE:
/// - SQLite 3.54.1: ASCII case-insensitive; target table or alias named `excluded`/`"Excluded"`
///   shadows the `excluded` pseudo-table (`excluded.v` reads existing row `10` -> `11`).
/// - PostgreSQL 19 (`REL_19_0` `insert_conflict.out:673-692`, `scanNameSpaceForRefname`):
///   quoted `"Excluded"` preserves case (distinct from `excluded`, so `excluded.v` reads proposed
///   row `20` -> `21`, while `"Excluded".v` reads existing `10` -> `11`); lowercase/unquoted
///   `excluded` or `AS excluded` collides with the `excluded` pseudo-table and raises SQLSTATE
///   `42P09` (`table reference "excluded" is ambiguous`) leaving existing rows untouched.
#[test]
fn w4b3_r5_table_named_excluded_do_update_matches_standard_vdbe() {
    let assert_pg_42p09 = |err: LimboError, label: &str| match err {
        LimboError::Postgres { sqlstate, message } => {
            assert_eq!(
                sqlstate, "42P09",
                "{label}: expected SQLSTATE 42P09, got {sqlstate} ({message})"
            );
            assert!(
                message.contains("ambiguous"),
                "{label}: expected ambiguous table reference message, got {message}"
            );
        }
        other => panic!("{label}: expected LimboError::Postgres(42P09), got {other:?}"),
    };

    for &dialect in &DIALECTS {
        for &mode in &STORAGE_MODES {
            let ctx = format!("{dialect:?}/{mode:?}");

            let run_ok_parity = |setup: &[&str],
                                 sql: &str,
                                 verify_sql: &str,
                                 expect_bulk: bool,
                                 expected_rows: &[Vec<Value>],
                                 label: &str| {
                let db_fast = open_db(dialect, mode);
                let db_ref = open_db(dialect, mode);
                for s in setup {
                    db_fast.conn.execute(*s).unwrap();
                    db_ref.conn.execute(*s).unwrap();
                }
                assert_eq!(
                    explain_has_bulk_insert(&db_fast.conn, sql),
                    expect_bulk,
                    "{ctx}/{label}: BulkInsert eligibility mismatch"
                );
                // Non-constant function call disables BulkInsert so `db_ref` runs standard VDBE.
                let ref_sql = sql.replacen("(1, 20)", "(1, coalesce(20, 20))", 1);
                assert!(
                    !explain_has_bulk_insert(&db_ref.conn, &ref_sql),
                    "{ctx}/{label}: reference SQL must stay on standard VDBE"
                );
                db_fast.conn.execute(sql).unwrap();
                db_ref.conn.execute(&ref_sql).unwrap();
                let fast_rows = query(&db_fast.conn, verify_sql);
                let ref_rows = query(&db_ref.conn, verify_sql);
                assert_rows_typed(
                    &fast_rows,
                    &ref_rows,
                    &format!("{ctx}/{label}: fast vs vdbe"),
                );
                assert_rows_typed(
                    &fast_rows,
                    expected_rows,
                    &format!("{ctx}/{label}: expected rows"),
                );
                assert_integrity_ok(&db_fast.conn, &format!("{ctx}/{label}"));
            };

            let run_pg_ambiguous = |setup: &[&str], sql: &str, verify_sql: &str, label: &str| {
                let db_fast = open_db(dialect, mode);
                let db_ref = open_db(dialect, mode);
                for s in setup {
                    db_fast.conn.execute(*s).unwrap();
                    db_ref.conn.execute(*s).unwrap();
                }
                let ref_sql = sql.replacen("(1, 20)", "(1, coalesce(20, 20))", 1);
                assert_pg_42p09(
                    db_fast.conn.execute(sql).unwrap_err(),
                    &format!("{ctx}/{label} fast"),
                );
                assert_pg_42p09(
                    db_ref.conn.execute(&ref_sql).unwrap_err(),
                    &format!("{ctx}/{label} vdbe"),
                );
                let expected = &[vec![int(1), int(10)]];
                assert_rows_typed(
                    &query(&db_fast.conn, verify_sql),
                    expected,
                    &format!("{ctx}/{label}: fast rows unchanged"),
                );
                assert_rows_typed(
                    &query(&db_ref.conn, verify_sql),
                    expected,
                    &format!("{ctx}/{label}: vdbe rows unchanged"),
                );
                assert_integrity_ok(&db_fast.conn, &format!("{ctx}/{label}"));
            };

            // Case A: unaliased lowercase table `excluded`.
            let case_a_setup = &[
                "CREATE TABLE excluded(id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO excluded VALUES (1, 10)",
            ];
            let case_a_sql = "INSERT INTO excluded VALUES (1, 20), (2, 30) \
                              ON CONFLICT(id) DO UPDATE SET v = excluded.v + 1";
            let case_a_verify = "SELECT id, v FROM excluded ORDER BY id";
            match dialect {
                DialectKind::Sqlite => run_ok_parity(
                    case_a_setup,
                    case_a_sql,
                    case_a_verify,
                    false,
                    &[vec![int(1), int(11)], vec![int(2), int(30)]],
                    "unaliased_excluded",
                ),
                DialectKind::Postgres => {
                    run_pg_ambiguous(
                        case_a_setup,
                        case_a_sql,
                        case_a_verify,
                        "unaliased_excluded",
                    );
                }
            }

            // Case B: mixed-case quoted `"Excluded"` unaliased target table.
            let case_b_setup = &[
                "CREATE TABLE \"Excluded\"(id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO \"Excluded\" VALUES (1, 10)",
            ];
            let case_b_sql = "INSERT INTO \"Excluded\" VALUES (1, 20), (2, 30) \
                              ON CONFLICT(id) DO UPDATE SET v = excluded.v + 1";
            let case_b_verify = "SELECT id, v FROM \"Excluded\" ORDER BY id";
            let case_b_expected = match dialect {
                DialectKind::Sqlite => &[vec![int(1), int(11)], vec![int(2), int(30)]],
                DialectKind::Postgres => &[vec![int(1), int(21)], vec![int(2), int(30)]],
            };
            // PostgreSQL 19 reads `"Excluded"` apart from `excluded`, so `Insn::BulkInsert` takes
            // it (`W4-B3` R8); SQLite 3.54.1 reads them as one, so it stays on standard VDBE.
            run_ok_parity(
                case_b_setup,
                case_b_sql,
                case_b_verify,
                dialect == DialectKind::Postgres,
                case_b_expected,
                "quoted_mixed_case_Excluded",
            );

            // Case B2 (PG): on quoted `"Excluded"`, `"Excluded".v` reads target (10) while
            // `excluded.v` reads proposed (20) -> 30, unquoted `CREATE TABLE Excluded` folds
            // to lowercase `excluded` -> 42P09, and an uncommitted `BEGIN; CREATE TABLE "Excluded"`
            // inside an explicit transaction still preserves quoted case without closing the txn.
            if dialect == DialectKind::Postgres {
                run_ok_parity(
                    case_b_setup,
                    "INSERT INTO \"Excluded\" VALUES (1, 20), (2, 30) \
                     ON CONFLICT(id) DO UPDATE SET v = \"Excluded\".v + excluded.v",
                    case_b_verify,
                    true,
                    &[vec![int(1), int(30)], vec![int(2), int(30)]],
                    "quoted_Excluded_plus_excluded",
                );
                run_pg_ambiguous(
                    &[
                        "CREATE TABLE Excluded(id INTEGER PRIMARY KEY, v INTEGER)",
                        "INSERT INTO Excluded VALUES (1, 10)",
                    ],
                    "INSERT INTO Excluded VALUES (1, 20), (2, 30) \
                     ON CONFLICT(id) DO UPDATE SET v = excluded.v + 1",
                    "SELECT id, v FROM Excluded ORDER BY id",
                    "unquoted_mixed_case_Excluded",
                );
                // Explicit transaction: uncommitted `CREATE TABLE "Excluded"` must stay visible
                // and keep the explicit transaction open (`!get_auto_commit()`).
                let db_tx = open_db(dialect, mode);
                db_tx.conn.execute("BEGIN").unwrap();
                db_tx
                    .conn
                    .execute("CREATE TABLE \"Excluded\"(id INTEGER PRIMARY KEY, v INTEGER)")
                    .unwrap();
                db_tx
                    .conn
                    .execute("INSERT INTO \"Excluded\" VALUES (1, 10)")
                    .unwrap();
                db_tx
                    .conn
                    .execute(
                        "INSERT INTO \"Excluded\" VALUES (1, 20), (2, 30) \
                         ON CONFLICT(id) DO UPDATE SET v = excluded.v + 1",
                    )
                    .unwrap();
                assert!(
                    !db_tx.conn.get_auto_commit(),
                    "{ctx}/pg_tx_quoted_Excluded: explicit transaction must stay open"
                );
                db_tx.conn.execute("COMMIT").unwrap();
                assert_rows_typed(
                    &query(&db_tx.conn, case_b_verify),
                    &[vec![int(1), int(21)], vec![int(2), int(30)]],
                    &format!("{ctx}/pg_tx_quoted_Excluded"),
                );
                // Correlated subquery inside DO UPDATE follows the same PG 19 rules.
                let db_sub = open_db(dialect, mode);
                for s in case_b_setup {
                    db_sub.conn.execute(*s).unwrap();
                }
                db_sub
                    .conn
                    .execute(
                        "INSERT INTO \"Excluded\" VALUES (1, 20), (2, 30) \
                         ON CONFLICT(id) DO UPDATE SET v = (SELECT excluded.v + 1)",
                    )
                    .unwrap();
                assert_rows_typed(
                    &query(&db_sub.conn, case_b_verify),
                    &[vec![int(1), int(21)], vec![int(2), int(30)]],
                    &format!("{ctx}/pg_subquery_quoted_Excluded"),
                );
                let db_sub_amb = open_db(dialect, mode);
                for s in case_a_setup {
                    db_sub_amb.conn.execute(*s).unwrap();
                }
                assert_pg_42p09(
                    db_sub_amb
                        .conn
                        .execute(
                            "INSERT INTO excluded VALUES (1, 20), (2, 30) \
                             ON CONFLICT(id) DO UPDATE SET v = (SELECT excluded.v + 1)",
                        )
                        .unwrap_err(),
                    &format!("{ctx}/pg_subquery_unaliased_excluded"),
                );
            }

            // Case C: table named `excluded` WITH explicit alias `AS tgt` -> alias replaces table
            // name in DO UPDATE scope, so `excluded.v` reads incoming (20) and `tgt.v` reads existing (10).
            run_ok_parity(
                &[
                    "CREATE TABLE excluded(id INTEGER PRIMARY KEY, v INTEGER)",
                    "INSERT INTO excluded VALUES (1, 10)",
                ],
                "INSERT INTO excluded AS tgt VALUES (1, 20), (2, 30) \
                 ON CONFLICT(id) DO UPDATE SET v = tgt.v + excluded.v",
                "SELECT id, v FROM excluded ORDER BY id",
                true,
                &[vec![int(1), int(30)], vec![int(2), int(30)]],
                "aliased_excluded_as_tgt",
            );

            // Case D: ordinary table aliased `AS excluded`.
            let case_d_setup = &[
                "CREATE TABLE normal_t(id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO normal_t VALUES (1, 10)",
            ];
            let case_d_sql = "INSERT INTO normal_t AS excluded VALUES (1, 20), (2, 30) \
                              ON CONFLICT(id) DO UPDATE SET v = excluded.v + 1";
            let case_d_verify = "SELECT id, v FROM normal_t ORDER BY id";
            match dialect {
                DialectKind::Sqlite => run_ok_parity(
                    case_d_setup,
                    case_d_sql,
                    case_d_verify,
                    false,
                    &[vec![int(1), int(11)], vec![int(2), int(30)]],
                    "normal_t_as_excluded",
                ),
                DialectKind::Postgres => {
                    run_pg_ambiguous(
                        case_d_setup,
                        case_d_sql,
                        case_d_verify,
                        "normal_t_as_excluded",
                    );
                }
            }

            // Case E: ordinary table aliased `AS "Excluded"` (PG keeps quoted case on BulkInsert;
            // SQLite treats it case-insensitively as shadowing `excluded`).
            let case_e_sql = "INSERT INTO normal_t AS \"Excluded\" VALUES (1, 20), (2, 30) \
                              ON CONFLICT(id) DO UPDATE SET v = excluded.v + 1";
            match dialect {
                DialectKind::Sqlite => run_ok_parity(
                    case_d_setup,
                    case_e_sql,
                    case_d_verify,
                    false,
                    &[vec![int(1), int(11)], vec![int(2), int(30)]],
                    "normal_t_as_quoted_Excluded",
                ),
                DialectKind::Postgres => run_ok_parity(
                    case_d_setup,
                    case_e_sql,
                    case_d_verify,
                    true,
                    &[vec![int(1), int(21)], vec![int(2), int(30)]],
                    "normal_t_as_quoted_Excluded",
                ),
            }
        }
    }
}

/// Blocker #4 regression (`W4-B3` R5, `T-T1.7.1`, `AC-T1.8.6`):
/// `INSERT OR REPLACE` must update `last_insert_rowid()` when an earlier row in the batch replaces
/// an existing disk row and a later row aborts (CHECK/NOT NULL), both with and without earlier
/// fresh inserts, with and without secondary indexes, and across Path 1 (sorted PK) and Path 3
/// (auto-rowid `RowByRow`).
#[test]
fn w4b3_r5_or_replace_partial_abort_updates_last_insert_rowid() {
    for &mode in &STORAGE_MODES {
        for with_index in [true, false] {
            let ctx = format!("Sqlite/{mode:?}/idx={with_index}");
            let setup = |conn: &Arc<Connection>| {
                conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INT CHECK(v > 0))")
                    .unwrap();
                if with_index {
                    conn.execute("CREATE INDEX iv ON t(v)").unwrap();
                }
                conn.execute("INSERT INTO t VALUES (5, 1), (8, 1)").unwrap();
                assert_eq!(scalar_i64(conn, "SELECT last_insert_rowid()"), 8);
            };

            let cases = [
                // Case A: disk-replace row 0 (`id=5`), then abort row 1 (`v=0`).
                (
                    "disk_replace_then_abort",
                    "INSERT OR REPLACE INTO t VALUES (5, 2), (15, 0)",
                    5i64,
                ),
                // Case B: fresh insert row 0 (`id=2`), disk-replace row 1 (`id=5`), then abort row 2.
                (
                    "fresh_then_disk_replace_then_abort",
                    "INSERT OR REPLACE INTO t VALUES (2, 1), (5, 2), (15, 0)",
                    5i64,
                ),
                // Case C: Path 3 auto-rowid fresh insert row 0 (`id=9`), disk-replace row 1 (`id=5`), then abort.
                (
                    "auto_fresh_then_disk_replace_then_abort",
                    "INSERT OR REPLACE INTO t VALUES (NULL, 1), (5, 2), (15, 0)",
                    5i64,
                ),
            ];

            for (label, sql, expected_last_rowid) in cases {
                let db_bulk = open_db(DialectKind::Sqlite, mode);
                setup(&db_bulk.conn);
                let expect_bulk = !(label.starts_with("auto_") && mode == StorageMode::PagerMvcc);
                if expect_bulk {
                    assert!(
                        explain_has_bulk_insert(&db_bulk.conn, sql),
                        "{ctx}/{label}: expected BulkInsert"
                    );
                }
                let err_bulk = db_bulk.conn.execute(sql).unwrap_err();
                assert_check_err(err_bulk, "v > 0", &format!("{ctx}/{label} bulk"));

                let bulk_meta = query(&db_bulk.conn, "SELECT changes(), last_insert_rowid()");
                let bulk_rows = query(&db_bulk.conn, "SELECT id, v FROM t ORDER BY id");
                assert_rows_typed(
                    &bulk_meta,
                    &[vec![int(0), int(expected_last_rowid)]],
                    &format!("{ctx}/{label}: bulk changes()/last_insert_rowid()"),
                );
                assert_rows_typed(
                    &bulk_rows,
                    &[vec![int(5), int(1)], vec![int(8), int(1)]],
                    &format!("{ctx}/{label}: bulk rollback rows"),
                );
                assert_integrity_ok(&db_bulk.conn, &format!("{ctx}/{label} bulk"));

                // Differential parity against standard VDBE (`coalesce` disables BulkInsert).
                let fallback_sql = sql.replacen("(5, 2)", "(5, coalesce(2, 2))", 1);
                let db_vdbe = open_db(DialectKind::Sqlite, mode);
                setup(&db_vdbe.conn);
                assert!(
                    !explain_has_bulk_insert(&db_vdbe.conn, &fallback_sql),
                    "{ctx}/{label}: fallback must not use BulkInsert"
                );
                let err_vdbe = db_vdbe.conn.execute(&fallback_sql).unwrap_err();
                assert_check_err(err_vdbe, "v > 0", &format!("{ctx}/{label} vdbe"));
                let vdbe_meta = query(&db_vdbe.conn, "SELECT changes(), last_insert_rowid()");
                assert_rows_typed(
                    &bulk_meta,
                    &vdbe_meta,
                    &format!("{ctx}/{label}: bulk vs vdbe last_insert_rowid parity"),
                );
            }
        }
    }
}

/// Blocker #5 regression (`W4-B3` R5, `T-T1.7.1`, `AC-T1.8.6`):
/// 1. Repeated intra-batch `DO UPDATE` folding on the same row must compact `SlabBytes` in
///    `O(live_bytes)` instead of appending `O(N * payload)` copies (both `SET v = t.v` self-copy
///    and distinct large `TEXT`/`BLOB` overwrites across Path 1 and Path 3).
/// 2. Calling `Statement::reset()` must release oversized (`> os_page_size()`) scratch buffers so
///    an idle prepared statement retains `O(1)` bytes relative to empty payloads (matching Lens B's
///    `retention.py` oracle) and remains cleanly reusable afterwards.
#[test]
fn w4b3_r5_slab_compaction_and_reset_bounds_memory_retention() {
    const PAYLOAD: usize = 32_768;

    #[derive(Clone, Copy)]
    enum Variant {
        SelfCopyDisk,
        Path1Distinct,
        Path3Distinct,
    }

    let measure = |count: usize, size: usize, variant: Variant| -> (u64, u64) {
        let db = open_db(DialectKind::Sqlite, StorageMode::Wal);
        let conn = &db.conn;
        conn.execute(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, keep_b BLOB NOT NULL, v TEXT NOT NULL, tag TEXT NOT NULL)",
        )
        .unwrap();
        conn.execute("CREATE INDEX idx_t_tag ON t(tag)").unwrap();
        let mut seed = conn
            .prepare("INSERT INTO t(id, keep_b, v, tag) VALUES (1, ?, ?, ?)")
            .unwrap();
        seed.bind_at(
            std::num::NonZero::new(1).unwrap(),
            Value::from_blob(vec![b'K'; size]),
        )
        .unwrap();
        seed.bind_at(std::num::NonZero::new(2).unwrap(), text("s".repeat(size)))
            .unwrap();
        seed.bind_at(std::num::NonZero::new(3).unwrap(), text("t".repeat(size)))
            .unwrap();
        seed.run_ignore_rows().unwrap();
        drop(seed);

        let path3 = matches!(variant, Variant::Path3Distinct);
        let mut row_tuples = Vec::with_capacity(count + usize::from(path3));
        if path3 {
            // Leading NULL rowid triggers Path 3 (`RowByRow`) so `ConflictTrackedSlab::update_live_*`
            // is also exercised across `count` updates to disk row 1.
            row_tuples.push("(NULL, X'', '', 'auto')".to_string());
        }
        for i in 0..count {
            match variant {
                Variant::SelfCopyDisk => {
                    // Use `?1` bound to `""` so the statement uses `BulkBatchSource::Template`
                    // (reusable scratch across `Statement::reset()`), matching `retention.py`.
                    row_tuples.push(format!("(1, X'', ?1, 'tag{i}')"));
                }
                Variant::Path1Distinct | Variant::Path3Distinct => {
                    // Alternate 4 reusable bound parameters (`?1..?4`) across all `count` rows so
                    // every update overwrites with a DISTINCT `size`-byte payload while bound
                    // parameter storage remains O(1) across `count = 2` vs `count = 64`.
                    if i % 2 == 0 {
                        row_tuples.push("(1, X'', ?1, ?2)".to_string());
                    } else {
                        row_tuples.push("(1, X'', ?3, ?4)".to_string());
                    }
                }
            }
        }
        let values_clause = row_tuples.join(", ");
        let sql = match variant {
            Variant::SelfCopyDisk => format!(
                "INSERT INTO t(id, keep_b, v, tag) VALUES {values_clause} \
                 ON CONFLICT(id) DO UPDATE SET v = t.v, tag = excluded.tag"
            ),
            Variant::Path1Distinct | Variant::Path3Distinct => format!(
                "INSERT INTO t(id, keep_b, v, tag) VALUES {values_clause} \
                 ON CONFLICT(id) DO UPDATE SET v = excluded.v, tag = excluded.tag"
            ),
        };
        assert!(
            explain_has_bulk_insert(conn, &sql),
            "retention count={count} size={size}: must use BulkInsert"
        );

        let mut stmt = conn.prepare(&sql).unwrap();
        match variant {
            Variant::SelfCopyDisk => {
                stmt.bind_at(std::num::NonZero::new(1).unwrap(), text(""))
                    .unwrap();
            }
            Variant::Path1Distinct | Variant::Path3Distinct => {
                stmt.bind_at(std::num::NonZero::new(1).unwrap(), text("a".repeat(size)))
                    .unwrap();
                stmt.bind_at(std::num::NonZero::new(2).unwrap(), text("A".repeat(size)))
                    .unwrap();
                stmt.bind_at(std::num::NonZero::new(3).unwrap(), text("b".repeat(size)))
                    .unwrap();
                stmt.bind_at(std::num::NonZero::new(4).unwrap(), text("B".repeat(size)))
                    .unwrap();
            }
        }

        let (run_res, _allocs, run_bytes) = count_thread_allocs(|| stmt.run_ignore_rows());
        run_res.unwrap();
        stmt.reset().unwrap();
        stmt.clear_bindings();
        let ((), drop_releases) = count_thread_dealloc_bytes(|| drop(stmt));

        let (expected_v, expected_tag) = match variant {
            Variant::SelfCopyDisk => ("s".repeat(size), format!("tag{}", count - 1)),
            Variant::Path1Distinct | Variant::Path3Distinct => {
                if (count - 1).is_multiple_of(2) {
                    ("a".repeat(size), "A".repeat(size))
                } else {
                    ("b".repeat(size), "B".repeat(size))
                }
            }
        };
        assert_rows_typed(
            &query(conn, "SELECT keep_b, v, tag FROM t WHERE id = 1"),
            &[vec![
                Value::from_blob(vec![b'K'; size]),
                text(&expected_v),
                text(&expected_tag),
            ]],
            &format!("retention final row count={count} size={size}"),
        );
        assert_integrity_ok(conn, &format!("retention count={count}"));
        (drop_releases, run_bytes)
    };

    for (label, variant) in [
        ("self_copy_disk", Variant::SelfCopyDisk),
        ("path1_distinct", Variant::Path1Distinct),
        ("path3_distinct", Variant::Path3Distinct),
    ] {
        let (rel2_big, run2_big) = measure(2, PAYLOAD, variant);
        let (rel2_zero, run2_zero) = measure(2, 0, variant);
        let (rel64_big, run64_big) = measure(64, PAYLOAD, variant);
        let (rel64_zero, run64_zero) = measure(64, 0, variant);
        let cost2 = rel2_big.saturating_sub(rel2_zero);
        let cost64 = rel64_big.saturating_sub(rel64_zero);
        let growth = cost64.saturating_sub(cost2);
        // After Statement::reset(), retained scratch bytes must stay O(1) relative to empty rows.
        assert!(
            growth < PAYLOAD as u64,
            "{label}: retained bytes grew by {growth} B (cost2={cost2}, cost64={cost64}) across 64 vs 2 updates"
        );
        // For SelfCopyDisk (`SET v = t.v`), input rows carry 0 bytes of `v`; total allocations
        // during execution must also stay far below 64 * PAYLOAD (no O(N) disk-payload copy loop).
        if matches!(variant, Variant::SelfCopyDisk) {
            let run_extra_64 = run64_big.saturating_sub(run64_zero);
            let run_extra_2 = run2_big.saturating_sub(run2_zero);
            assert!(
                run_extra_64.saturating_sub(run_extra_2) < (16 * PAYLOAD) as u64,
                "{label}: in-batch allocations scaled with repeat count ({run_extra_2} B -> {run_extra_64} B)"
            );
        }
    }
}

/// P3/P4 regression (`W4-B3` R5/R6, `T-T1.7.1`, `AC-T1.8.6`):
/// On `BulkInsert`, columnless `CHECK (0)` refuses the statement during insert-time validation
/// (and is retained in `affected_checks`), while a rowid-only `CHECK (id > 0)` on an untouched
/// rowid is skipped during `DO UPDATE` on another column, matching SQLite 3.54.1 and standard VDBE.
#[test]
fn w4b3_r5_do_update_columnless_check_and_rowid_check_parity() {
    let db = open_db(DialectKind::Sqlite, StorageMode::Wal);
    let conn = &db.conn;
    conn.execute("CREATE TABLE t_const(id INTEGER PRIMARY KEY, a INT, CHECK(0))")
        .unwrap();
    conn.execute("PRAGMA ignore_check_constraints = ON")
        .unwrap();
    conn.execute("INSERT INTO t_const VALUES (1, 10)").unwrap();
    conn.execute("PRAGMA ignore_check_constraints = OFF")
        .unwrap();
    let const_sql =
        "INSERT INTO t_const VALUES (1, 20), (2, 30) ON CONFLICT(id) DO UPDATE SET a = excluded.a";
    assert!(
        explain_has_bulk_insert(conn, const_sql),
        "t_const must use BulkInsert"
    );
    let err = conn.execute(const_sql).unwrap_err();
    assert_check_err(err, "0", "columnless CHECK(0) on DO UPDATE");

    conn.execute("CREATE TABLE t_rid(id INTEGER PRIMARY KEY, u INT UNIQUE, a INT, CHECK(id > 0))")
        .unwrap();
    conn.execute("PRAGMA ignore_check_constraints = ON")
        .unwrap();
    conn.execute("INSERT INTO t_rid VALUES (-1, 42, 10)")
        .unwrap();
    conn.execute("PRAGMA ignore_check_constraints = OFF")
        .unwrap();
    let sql = "INSERT INTO t_rid VALUES (1, 42, 20), (2, 43, 30) \
               ON CONFLICT(u) DO UPDATE SET a = excluded.a";
    assert!(
        explain_has_bulk_insert(conn, sql),
        "t_rid must use BulkInsert"
    );
    conn.execute(sql).unwrap();
    assert_rows_typed(
        &query(conn, "SELECT id, u, a FROM t_rid ORDER BY id"),
        &[
            vec![int(-1), int(42), int(20)],
            vec![int(2), int(43), int(30)],
        ],
        "rowid-only CHECK(id > 0) skipped when DO UPDATE does not change id",
    );
}

/// P1 regression (`W4-B3` R6, `T-T1.7.1`, `AC-T1.8.6`):
/// Updating a non-empty `TEXT` or `BLOB` column in `DO UPDATE` must never corrupt an untouched
/// sibling empty `''` / `X''` column into `NULL` (including across multi-byte UTF-8 boundaries,
/// `NOT NULL` + indexed columns, single-hit, multi-hit, Path 3 `ConflictTrackedSlab`, and reopen).
#[test]
fn w4b3_r6_slab_empty_text_and_blob_preserved_on_do_update() {
    for &mode in &STORAGE_MODES {
        let ctx = format!("Sqlite/{mode:?}");

        // 1. Untouched `''` (`TEXT NOT NULL` + indexed) after non-empty `a`:
        //    single-hit shrink (`'xy'`), multi-byte UTF-8 boundary (`'ééé'`, byte offset 5 mid-codepoint),
        //    and multi-hit same-key `DO UPDATE`.
        {
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT NOT NULL)")
                .unwrap();
            conn.execute("CREATE INDEX ib ON t(b)").unwrap();
            conn.execute("INSERT INTO t VALUES (1, 'hello', ''), (2, 'world', '')")
                .unwrap();

            let single_sql = "INSERT INTO t VALUES (1, 'xy', 'zz'), (2, 'ééé', 'qq') \
                              ON CONFLICT(id) DO UPDATE SET a = excluded.a";
            assert!(
                explain_has_bulk_insert(conn, single_sql),
                "{ctx}/text_single: must use BulkInsert"
            );
            conn.execute(single_sql).unwrap();

            let expected_single = vec![
                vec![int(1), text("text"), text("'xy'"), text("text"), text("''")],
                vec![
                    int(2),
                    text("text"),
                    text("'ééé'"),
                    text("text"),
                    text("''"),
                ],
            ];
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id, typeof(a), quote(a), typeof(b), quote(b) FROM t ORDER BY id",
                ),
                &expected_single,
                &format!("{ctx}/text_single: rows"),
            );
            assert_eq!(
                scalar_i64(conn, "SELECT count(*) FROM t INDEXED BY ib WHERE b = ''"),
                2,
                "{ctx}/text_single: index count"
            );
            assert_integrity_ok(conn, &format!("{ctx}/text_single"));

            // Multi-hit same-key `DO UPDATE` transitioning through UTF-8 and short strings.
            let multi_sql =
                "INSERT INTO t VALUES (1, 'ééé', 'z1'), (1, 'p', 'z2'), (1, 'r', 'z3') \
                             ON CONFLICT(id) DO UPDATE SET a = excluded.a";
            assert!(
                explain_has_bulk_insert(conn, multi_sql),
                "{ctx}/text_multi: must use BulkInsert"
            );
            conn.execute(multi_sql).unwrap();
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id, typeof(a), quote(a), typeof(b), quote(b) FROM t ORDER BY id",
                ),
                &[
                    vec![int(1), text("text"), text("'r'"), text("text"), text("''")],
                    vec![
                        int(2),
                        text("text"),
                        text("'ééé'"),
                        text("text"),
                        text("''"),
                    ],
                ],
                &format!("{ctx}/text_multi: rows"),
            );
            assert_integrity_ok(conn, &format!("{ctx}/text_multi"));

            // Verify persistence across reopen (keep `_dir` alive while reopening the file).
            let TestDb {
                _dir: _keep_dir,
                db_path,
                _db,
                conn,
                ..
            } = db;
            drop(conn);
            drop(_db);
            let (_reopened_db, reopened_conn) =
                open_existing(&db_path, DialectKind::Sqlite, mode, false);
            assert_rows_typed(
                &query(
                    &reopened_conn,
                    "SELECT id, typeof(b), quote(b) FROM t ORDER BY id",
                ),
                &[
                    vec![int(1), text("text"), text("''")],
                    vec![int(2), text("text"), text("''")],
                ],
                &format!("{ctx}/text_reopen"),
            );
            assert_integrity_ok(&reopened_conn, &format!("{ctx}/text_reopen"));
        }

        // 2. Untouched `X''` (`BLOB NOT NULL` + indexed) after non-empty `a`:
        //    single-hit and multi-hit `DO UPDATE`.
        {
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute("CREATE TABLE tb(id INTEGER PRIMARY KEY, a BLOB, b BLOB NOT NULL)")
                .unwrap();
            conn.execute("CREATE INDEX ib_blob ON tb(b)").unwrap();
            conn.execute("INSERT INTO tb VALUES (1, X'0102030405', X''), (2, X'0607080910', X'')")
                .unwrap();

            let single_sql = "INSERT INTO tb VALUES (1, X'01', X'02'), (2, X'03', X'04') \
                              ON CONFLICT(id) DO UPDATE SET a = excluded.a";
            assert!(
                explain_has_bulk_insert(conn, single_sql),
                "{ctx}/blob_single: must use BulkInsert"
            );
            conn.execute(single_sql).unwrap();
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id, typeof(a), quote(a), typeof(b), quote(b) FROM tb ORDER BY id",
                ),
                &[
                    vec![
                        int(1),
                        text("blob"),
                        text("X'01'"),
                        text("blob"),
                        text("X''"),
                    ],
                    vec![
                        int(2),
                        text("blob"),
                        text("X'03'"),
                        text("blob"),
                        text("X''"),
                    ],
                ],
                &format!("{ctx}/blob_single"),
            );
            assert_eq!(
                scalar_i64(
                    conn,
                    "SELECT count(*) FROM tb INDEXED BY ib_blob WHERE b = X''"
                ),
                2,
                "{ctx}/blob_single: index count"
            );
            assert_integrity_ok(conn, &format!("{ctx}/blob_single"));

            let multi_sql = "INSERT INTO tb VALUES (1, X'AABBCC', X'11'), (1, X'DD', X'22'), (1, X'EE', X'33') \
                             ON CONFLICT(id) DO UPDATE SET a = excluded.a";
            assert!(
                explain_has_bulk_insert(conn, multi_sql),
                "{ctx}/blob_multi: must use BulkInsert"
            );
            conn.execute(multi_sql).unwrap();
            assert_rows_typed(
                &query(conn, "SELECT id, typeof(b), quote(b) FROM tb ORDER BY id"),
                &[
                    vec![int(1), text("blob"), text("X''")],
                    vec![int(2), text("blob"), text("X''")],
                ],
                &format!("{ctx}/blob_multi"),
            );
            assert_integrity_ok(conn, &format!("{ctx}/blob_multi"));
        }

        // 3. Path 3 (`ConflictTrackedSlab`) sequence mixing `''`, `X''`, non-empty, and `NULL`
        //    with indexed columns and multi-hit updates so `tracked.old_vals` and `live_vals`
        //    both exercise `''`/`X''` across compaction/retirement.
        {
            let db = open_db(DialectKind::Sqlite, mode);
            let conn = &db.conn;
            conn.execute(
                "CREATE TABLE tp3(id INTEGER PRIMARY KEY, a TEXT, b TEXT NOT NULL, c BLOB, d BLOB NOT NULL)",
            )
            .unwrap();
            conn.execute("CREATE INDEX idx_tp3_a ON tp3(a)").unwrap();
            conn.execute("CREATE INDEX idx_tp3_b ON tp3(b)").unwrap();
            conn.execute("CREATE INDEX idx_tp3_c ON tp3(c)").unwrap();
            conn.execute("CREATE INDEX idx_tp3_d ON tp3(d)").unwrap();
            conn.execute(
                "INSERT INTO tp3 VALUES \
                 (1, 'hello', '', X'0102030405', X''), \
                 (2, 'world', '', X'060708090A', X'')",
            )
            .unwrap();

            // Leading NULL auto-rowid forces Path 3 (`RowByRow` + `ConflictTrackedSlab`).
            let p3_sql = "INSERT INTO tp3 VALUES \
                          (NULL, 'fresh', '', X'FF', X''), \
                          (1, NULL, 'ign1', NULL, X'AA'), \
                          (1, 'ééé', 'ign2', X'01', X'BB'), \
                          (2, NULL, 'ign3', NULL, X'CC'), \
                          (2, '', 'ign4', X'', X'DD') \
                          ON CONFLICT(id) DO UPDATE SET a = excluded.a, c = excluded.c";
            if mode != StorageMode::PagerMvcc {
                assert!(
                    explain_has_bulk_insert(conn, p3_sql),
                    "{ctx}/path3_empty: must use BulkInsert"
                );
            }
            conn.execute(p3_sql).unwrap();
            assert_rows_typed(
                &query(
                    conn,
                    "SELECT id, typeof(a), quote(a), typeof(b), quote(b), typeof(c), quote(c), typeof(d), quote(d) \
                     FROM tp3 ORDER BY id",
                ),
                &[
                    vec![
                        int(1),
                        text("text"),
                        text("'ééé'"),
                        text("text"),
                        text("''"),
                        text("blob"),
                        text("X'01'"),
                        text("blob"),
                        text("X''"),
                    ],
                    vec![
                        int(2),
                        text("text"),
                        text("''"),
                        text("text"),
                        text("''"),
                        text("blob"),
                        text("X''"),
                        text("blob"),
                        text("X''"),
                    ],
                    vec![
                        int(3),
                        text("text"),
                        text("'fresh'"),
                        text("text"),
                        text("''"),
                        text("blob"),
                        text("X'FF'"),
                        text("blob"),
                        text("X''"),
                    ],
                ],
                &format!("{ctx}/path3_empty"),
            );
            assert_integrity_ok(conn, &format!("{ctx}/path3_empty"));
        }
    }
}

/// P2 regression (`W4-B3` R6, `T-T1.7.1`, `AC-T1.8.6`):
/// In Path 3 (`ConflictTrackedSlab::push_from_slabs`), alternating `(i, ?1), (i, NULL)` across
/// distinct disk rows must compact dead bytes retired by `update_live_slot(..., Null)` before
/// interning the next row's payload, keeping `tracked.bytes` bounded by `O(live_bytes)` (`2x`)
/// instead of growing `O(K * P)`.
#[test]
fn w4b3_r6_path3_tracked_slab_compacts_on_push_after_null_retire() {
    const PAYLOAD: usize = 32_768;

    let measure_peak_live = |distinct_rows: usize, payload_len: usize| -> u64 {
        let db = open_db(DialectKind::Sqlite, StorageMode::Wal);
        let conn = &db.conn;
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("CREATE INDEX idx_t_v ON t(v)").unwrap();
        let seed_rows = (0..=distinct_rows)
            .map(|i| format!("({i}, NULL)"))
            .collect::<Vec<_>>()
            .join(", ");
        conn.execute(format!("INSERT INTO t VALUES {seed_rows}"))
            .unwrap();

        // Leading `(NULL, NULL)` triggers Path 3 (`RowByRow` + `ConflictTrackedSlab`).
        // Row 0 stays live with `PAYLOAD` bytes (`'' || ?1`), keeping `live_text_bytes > 0`
        // while rows `1..=distinct_rows` each transition `NULL -> ?1 -> NULL` via `push_from_slabs`
        // followed by `update_live_slot(..., Null)`. Input tuples carry 0 payload bytes (`''`/`NULL`).
        let mut tuples = Vec::with_capacity(2 + distinct_rows * 2);
        tuples.push("(NULL, NULL)".to_string());
        tuples.push("(0, '')".to_string());
        for i in 1..=distinct_rows {
            tuples.push(format!("({i}, '')"));
            tuples.push(format!("({i}, NULL)"));
        }
        let sql = format!(
            "INSERT INTO t(id, v) VALUES {} ON CONFLICT(id) DO UPDATE SET v = excluded.v || ?1",
            tuples.join(", ")
        );
        assert!(
            explain_has_bulk_insert(conn, &sql),
            "path3_push_compact K={distinct_rows}: must use BulkInsert"
        );
        let mut stmt = conn.prepare(&sql).unwrap();
        stmt.bind_at(
            std::num::NonZero::new(1).unwrap(),
            text("x".repeat(payload_len)),
        )
        .unwrap();
        let (run_res, peak_live) = count_thread_peak_live_bytes(|| stmt.run_ignore_rows());
        run_res.unwrap();
        drop(stmt);

        assert_eq!(
            scalar_i64(conn, "SELECT length(v) FROM t WHERE id = 0"),
            payload_len as i64,
            "row 0 live payload preserved"
        );
        assert_eq!(
            scalar_i64(
                conn,
                &format!(
                    "SELECT count(*) FROM t WHERE id >= 1 AND id <= {distinct_rows} AND v IS NOT NULL"
                )
            ),
            0,
            "all alternating rows 1..={distinct_rows} ended at NULL"
        );
        assert_integrity_ok(conn, &format!("path3_push_compact K={distinct_rows}"));
        peak_live
    };

    let peak2_big = measure_peak_live(2, PAYLOAD);
    let peak2_zero = measure_peak_live(2, 0);
    let peak64_big = measure_peak_live(64, PAYLOAD);
    let peak64_zero = measure_peak_live(64, 0);
    let extra2 = peak2_big.saturating_sub(peak2_zero);
    let extra64 = peak64_big.saturating_sub(peak64_zero);
    let growth = extra64.saturating_sub(extra2);
    // Live text in `tracked` is at most 2 * PAYLOAD (row 0 live + 1 active row); with 2x
    // compaction before intern in `push_from_slabs`, peak live heap growth across 64 vs 2
    // distinct alternating rows must stay bounded by O(PAYLOAD), never O(64 * PAYLOAD) (~2-4 MiB).
    assert!(
        growth < (16 * PAYLOAD) as u64,
        "Path 3 tracked slab peak live bytes grew linearly across 64 vs 2 distinct alternating \
         (i,?1),(i,NULL) rows: extra2={extra2} B, extra64={extra64} B, growth={growth} B (limit {} B)",
        16 * PAYLOAD
    );
}

/// One `ON CONFLICT(id) DO UPDATE SET v = {set}` on `INSERT INTO {target}`, after `setup` creates
/// `table` and seeds `(1, 10)`.
#[derive(Clone, Copy)]
struct R7Case<'a> {
    setup: &'a [&'a str],
    table: &'a str,
    target: &'a str,
    set: &'a str,
    want: R7Outcome,
}

/// What one `ON CONFLICT(id) DO UPDATE` does to a table seeded with `(1, 10)`.
#[derive(Debug, Clone, Copy)]
enum R7Outcome {
    /// Row 1 ends with `v` equal to this.
    Updated(i64),
    /// SQLSTATE `42P09`: the target is itself named `excluded`.
    Ambiguous,
    /// A qualifier that names neither row: `LimboError::ParseError`.
    NoSuchColumn,
}

/// Do: on a fresh database, run `setup` (which creates `table` and seeds `(1, 10)`), then
/// `INSERT INTO {target} VALUES {rows} ON CONFLICT(id) DO UPDATE SET v = {set}` once with one row
/// (standard VDBE) and once, on another fresh database, with `(1, 20), (2, 30)` (multi-row, the
/// `Insn::BulkInsert` path where eligible). Expect: `want` for row 1, row 2 inserted as `30`, and
/// nothing changed on refusal.
fn r7_check_upsert(dialect: DialectKind, mode: StorageMode, case: R7Case<'_>, ctx: &str) {
    let R7Case {
        setup,
        table,
        target,
        set,
        want,
    } = case;
    for (rows, expect_second) in [("(1, 20)", false), ("(1, 20), (2, 30)", true)] {
        let db = open_db(dialect, mode);
        for s in setup {
            db.conn.execute(*s).unwrap();
        }
        let sql =
            format!("INSERT INTO {target} VALUES {rows} ON CONFLICT(id) DO UPDATE SET v = {set}");
        let ctx = format!("{ctx} [{dialect:?}/{mode:?}] {sql}");
        let verify = format!("SELECT id, v FROM {table} ORDER BY id");
        match (want, db.conn.execute(&sql)) {
            (R7Outcome::Updated(v), Ok(_)) => {
                let mut expected = vec![vec![int(1), int(v)]];
                if expect_second {
                    expected.push(vec![int(2), int(30)]);
                }
                assert_rows_typed(&query(&db.conn, &verify), &expected, &ctx);
            }
            (R7Outcome::Ambiguous, Err(LimboError::Postgres { sqlstate, .. })) => {
                assert_eq!(sqlstate, "42P09", "{ctx}");
                assert_rows_typed(&query(&db.conn, &verify), &[vec![int(1), int(10)]], &ctx);
            }
            (R7Outcome::NoSuchColumn, Err(LimboError::ParseError(_))) => {
                assert_rows_typed(&query(&db.conn, &verify), &[vec![int(1), int(10)]], &ctx);
            }
            (want, got) => panic!("{ctx}: expected {want:?}, got {got:?}"),
        }
        assert_integrity_ok(&db.conn, &ctx);
    }
}

const R7_T: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
    "INSERT INTO t VALUES (1, 10)",
];

/// Bug families 1 and 3 (`W4-B3` R7, `T-T1.7.1`, `AC-T1.8.6`, `T-PG.9.3`): a DO UPDATE reads its
/// target by an alias folded the way the dialect folds identifiers, and a schema-qualified
/// reference names only the target in its own schema.
/// Do: run aliased and schema-qualified DO UPDATEs, one row and several, in every storage mode.
/// Expect: PostgreSQL 19's results (live `REL_19_0` oracle, `namespaces.py`/`pg-alias-case.py`):
/// unquoted `AS Tgt` folds to `tgt`, `AS "Tgt"` keeps its case, `AS EXCLUDED` is 42P09, an alias
/// or `excluded` takes no schema and a wrong schema names nothing; SQLite 3.54.1's (live
/// `sqlite3` 3.54.1): case-insensitive, an alias shadows `excluded`, `main.<alias>` is the target.
#[test]
fn w4b3_r7_alias_folding_and_schema_qualified_refs_match_each_dialect() {
    use R7Outcome::{Ambiguous, NoSuchColumn, Updated};
    let pg: &[(&str, &str, R7Outcome)] = &[
        ("t AS Tgt", "Tgt.v + excluded.v", Updated(30)),
        ("t AS TGT", "tgt.v + excluded.v", Updated(30)),
        (
            "t AS Dest",
            "excluded.v WHERE dest.v < excluded.v",
            Updated(20),
        ),
        ("t AS \"Tgt\"", "\"Tgt\".v + excluded.v", Updated(30)),
        ("t AS \"Tgt\"", "Tgt.v + excluded.v", NoSuchColumn),
        ("t AS dst", "t.v + excluded.v", NoSuchColumn),
        ("t AS EXCLUDED", "excluded.v", Ambiguous),
        (
            "t AS \"Excluded\"",
            "excluded.v WHERE \"Excluded\".v < excluded.v",
            Updated(20),
        ),
        ("t", "public.t.v + excluded.v", Updated(30)),
        ("t", "elsewhere.t.v + 1", NoSuchColumn),
        ("t", "public.excluded.v + 1", NoSuchColumn),
        ("t AS dst", "public.dst.v + 1", NoSuchColumn),
    ];
    let sqlite: &[(&str, &str, R7Outcome)] = &[
        ("t AS Tgt", "tgt.v + excluded.v", Updated(30)),
        ("t AS \"Tgt\"", "Tgt.v + excluded.v", Updated(30)),
        ("t AS dst", "t.v + excluded.v", NoSuchColumn),
        ("t AS EXCLUDED", "excluded.v", Updated(10)),
        ("t", "MAIN.T.v + 1", Updated(11)),
        ("t", "elsewhere.t.v + 1", NoSuchColumn),
        ("t", "temp.t.v + 1", NoSuchColumn),
        ("t", "main.excluded.v + 1", NoSuchColumn),
        ("t AS dst", "main.dst.v + 1", Updated(11)),
        ("t AS dst", "main.t.v + 1", NoSuchColumn),
    ];
    for &mode in &STORAGE_MODES {
        for (dialect, cases) in [(DialectKind::Postgres, pg), (DialectKind::Sqlite, sqlite)] {
            for &(target, set, want) in cases {
                let case = R7Case {
                    setup: R7_T,
                    table: "t",
                    target,
                    set,
                    want,
                };
                r7_check_upsert(dialect, mode, case, "r7 alias/schema");
            }
        }
    }
    let db = open_db(DialectKind::Postgres, StorageMode::Wal);
    for s in R7_T {
        db.conn.execute(*s).unwrap();
    }
    assert!(
        explain_has_bulk_insert(
            &db.conn,
            "INSERT INTO t AS Tgt VALUES (1, 20), (2, 30) \
             ON CONFLICT(id) DO UPDATE SET v = Tgt.v + excluded.v",
        ),
        "a folded alias keeps the multi-row DO UPDATE on Insn::BulkInsert"
    );
}

/// Bug family 2 (`W4-B3` R7, `T-T1.7.1`, `T-PG.9.3`): PostgreSQL 19 reads a table by the name it
/// was declared with, quoted or folded, in every UPSERT path.
/// Do: under PostgreSQL, DO UPDATE on `CREATE TABLE "Camel"`, on `WITHOUT ROWID` tables named and
/// aliased every way `excluded` can be spelled, and on a table renamed to `"Excluded"` (before and
/// after reopening the database).
/// Expect: `"Camel".v` reads the target (on `Insn::BulkInsert`) while `camel.v` and `"camel".v`
/// name nothing; `excluded`/`AS excluded`/`AS EXCLUDED` are 42P09 and `"Excluded"`/`AS
/// "Excluded"`/`AS Tgt` read their rows; a table renamed to `"Excluded"` keeps its case, so
/// `excluded.v` is the row to insert (`21`), not 42P09.
#[test]
fn w4b3_r7_pg_declared_table_names_in_rowid_without_rowid_and_renamed_tables() {
    use R7Outcome::{Ambiguous, NoSuchColumn, Updated};
    let pg = DialectKind::Postgres;
    let camel = &[
        "CREATE TABLE \"Camel\"(id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO \"Camel\" VALUES (1, 10)",
    ];
    for &mode in &STORAGE_MODES {
        for (set, want) in [
            ("\"Camel\".v + excluded.v", Updated(30)),
            ("camel.v + excluded.v", NoSuchColumn),
            ("\"camel\".v + excluded.v", NoSuchColumn),
            ("public.\"Camel\".v + excluded.v", Updated(30)),
        ] {
            let case = R7Case {
                setup: camel,
                table: "\"Camel\"",
                target: "\"Camel\"",
                set,
                want,
            };
            r7_check_upsert(pg, mode, case, "r7 camel");
        }
    }
    let db = open_db(pg, StorageMode::Wal);
    for s in camel {
        db.conn.execute(*s).unwrap();
    }
    assert!(
        explain_has_bulk_insert(
            &db.conn,
            "INSERT INTO \"Camel\" VALUES (1, 20), (2, 30) \
             ON CONFLICT(id) DO UPDATE SET v = \"Camel\".v + excluded.v",
        ),
        "the declared name keeps the multi-row DO UPDATE on Insn::BulkInsert"
    );

    for mode in [StorageMode::Wal, StorageMode::Versioned] {
        for (name, target, set, want) in [
            ("excluded", "excluded", "excluded.v", Ambiguous),
            (
                "\"Excluded\"",
                "\"Excluded\"",
                "excluded.v + 1",
                Updated(21),
            ),
            (
                "\"Excluded\"",
                "\"Excluded\"",
                "\"Excluded\".v + 1",
                Updated(11),
            ),
            ("w", "w AS excluded", "excluded.v", Ambiguous),
            ("w", "w AS EXCLUDED", "excluded.v", Ambiguous),
            (
                "w",
                "w AS \"Excluded\"",
                "\"Excluded\".v + excluded.v",
                Updated(30),
            ),
            ("w", "w AS Tgt", "tgt.v + excluded.v", Updated(30)),
            ("w", "w AS Tgt", "w.v + excluded.v", NoSuchColumn),
            ("w", "w", "public.w.v + excluded.v", Updated(30)),
        ] {
            let create =
                format!("CREATE TABLE {name}(id INTEGER PRIMARY KEY, v INTEGER) WITHOUT ROWID");
            let seed = format!("INSERT INTO {name} VALUES (1, 10)");
            let case = R7Case {
                setup: &[&create, &seed],
                table: name,
                target,
                set,
                want,
            };
            r7_check_upsert(pg, mode, case, "r7 without rowid");
        }
    }

    for &mode in &STORAGE_MODES {
        let ctx = format!("r7 rename [{mode:?}]");
        let db = open_db(pg, mode);
        for s in R7_T {
            db.conn.execute(*s).unwrap();
        }
        db.conn
            .execute("ALTER TABLE t RENAME TO \"Excluded\"")
            .unwrap();
        db.conn
            .execute(
                "INSERT INTO \"Excluded\" VALUES (1, 20) \
                 ON CONFLICT(id) DO UPDATE SET v = excluded.v + 1",
            )
            .unwrap();
        assert_rows_typed(
            &query(&db.conn, "SELECT id, v FROM \"Excluded\""),
            &[vec![int(1), int(21)]],
            &ctx,
        );
        let TestDb {
            _dir,
            db_path,
            _db,
            conn,
            ..
        } = db;
        drop(conn);
        drop(_db);
        let (_db, conn) = open_existing(&db_path, pg, mode, false);
        conn.execute(
            "INSERT INTO \"Excluded\" VALUES (1, 40), (2, 30) \
             ON CONFLICT(id) DO UPDATE SET v = excluded.v + 1",
        )
        .unwrap();
        assert_rows_typed(
            &query(&conn, "SELECT id, v FROM \"Excluded\" ORDER BY id"),
            &[vec![int(1), int(41)], vec![int(2), int(30)]],
            &format!("{ctx} reopened"),
        );
        drop(_dir);

        let folded = open_db(pg, mode);
        for s in R7_T {
            folded.conn.execute(*s).unwrap();
        }
        folded
            .conn
            .execute("ALTER TABLE t RENAME TO Excluded")
            .unwrap();
        match folded.conn.execute(
            "INSERT INTO excluded VALUES (1, 50) ON CONFLICT(id) DO UPDATE SET v = excluded.v",
        ) {
            Err(LimboError::Postgres { sqlstate, .. }) => assert_eq!(sqlstate, "42P09", "{ctx}"),
            other => panic!("{ctx}: an unquoted rename folds to excluded, got {other:?}"),
        }
    }
}

/// Bug family 4 (`W4-B3` R7, `T-T1.7.1`, `T-PG.9.3`): a DO UPDATE's subqueries read the target
/// by the same names its expressions do.
/// Do: DO UPDATE whose SET or WHERE holds correlated scalar subqueries, `EXISTS` and a derived
/// table over a compound `UNION ALL`, under both dialects.
/// Expect: PostgreSQL 19 refuses a misspelled target in a subquery (`camel` for `"Camel"`,
/// `"EXCLUDED"` for `"Excluded"`, `"Excluded"` for `excluded`) unless the subquery's own FROM
/// names it, while SQLite reads it case-insensitively; `excluded.v` reads the row to insert in
/// every arm.
#[test]
fn w4b3_r7_do_update_subqueries_resolve_names_like_the_dialect() {
    use R7Outcome::{Ambiguous, NoSuchColumn, Updated};
    let named = |name: &str| {
        [
            format!("CREATE TABLE {name}(id INTEGER PRIMARY KEY, v INTEGER)"),
            format!("INSERT INTO {name} VALUES (1, 10)"),
            "CREATE TABLE aux(v INTEGER)".to_string(),
            "INSERT INTO aux VALUES (7)".to_string(),
        ]
    };
    let cases: &[(DialectKind, &str, &str, R7Outcome)] = &[
        (
            DialectKind::Postgres,
            "\"Camel\"",
            "(SELECT camel.v + excluded.v)",
            NoSuchColumn,
        ),
        (
            DialectKind::Postgres,
            "\"Camel\"",
            "(SELECT \"Camel\".v + excluded.v)",
            Updated(30),
        ),
        (
            DialectKind::Postgres,
            "\"Camel\"",
            "(SELECT camel.v FROM aux AS camel)",
            Updated(7),
        ),
        (
            DialectKind::Postgres,
            "\"Excluded\"",
            "(SELECT \"EXCLUDED\".v)",
            NoSuchColumn,
        ),
        (
            DialectKind::Postgres,
            "\"Excluded\"",
            "(SELECT \"Excluded\".v + excluded.v)",
            Updated(30),
        ),
        (
            DialectKind::Postgres,
            "excluded",
            "(SELECT \"Excluded\".v)",
            NoSuchColumn,
        ),
        (
            DialectKind::Postgres,
            "excluded",
            "(SELECT excluded.v)",
            Ambiguous,
        ),
        (
            DialectKind::Postgres,
            "excluded",
            "(SELECT excluded.v FROM aux AS excluded)",
            Updated(7),
        ),
        (
            DialectKind::Postgres,
            "t",
            "(SELECT max(x) FROM (SELECT excluded.v AS x UNION ALL SELECT 0))",
            Updated(20),
        ),
        (
            DialectKind::Postgres,
            "\"Camel\"",
            "excluded.v WHERE EXISTS (SELECT 1 WHERE camel.v < excluded.v)",
            NoSuchColumn,
        ),
        (
            DialectKind::Sqlite,
            "\"Camel\"",
            "(SELECT camel.v + excluded.v)",
            Updated(30),
        ),
        (
            DialectKind::Sqlite,
            "t",
            "(SELECT max(x) FROM (SELECT excluded.v AS x UNION ALL SELECT 0))",
            Updated(20),
        ),
    ];
    for &mode in &STORAGE_MODES {
        for &(dialect, name, set, want) in cases {
            let setup = named(name);
            let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
            let case = R7Case {
                setup: &setup,
                table: name,
                target: name,
                set,
                want,
            };
            r7_check_upsert(dialect, mode, case, "r7 subqueries");
        }
    }
}

/// Blockers B1-B3 (`W4-B3` R8, `T-T1.7.1`, `T-PG.9.3`): a qualifier in a DO UPDATE's subquery
/// names the table of the innermost SELECT whose own FROM names it, and else a row of the DO
/// UPDATE, schema-qualified or not.
/// Do: DO UPDATE whose SET reads, from a subquery, the target by `schema.name`, a FROM alias that
/// differs from the target only in case, derived tables, CTEs, compound arms and parenthesized
/// joins, one row and several, in every storage mode.
/// Expect: SQLite 3.54.1's results (live `sqlite3` 3.54.1, `local-from.py`, `dq-diff.py`) and
/// PostgreSQL 19's (live `REL_19_0`, `pg-scope.py`, `edges.py subquery`): `main.dst.v` and
/// `public."Camel".v` read the target; `main.camel.v` and `main.excluded.v` name nothing;
/// `"Camel".v` beside `FROM aux AS camel` reads the target under PostgreSQL; a FROM's own
/// `excluded` hides the row to insert only in its own arm or CTE.
#[test]
fn w4b3_r8_subquery_qualifiers_resolve_at_the_innermost_from_that_names_them() {
    use R7Outcome::{NoSuchColumn, Updated};
    let named = |name: &str| {
        [
            format!("CREATE TABLE {name}(id INTEGER PRIMARY KEY, v INTEGER)"),
            format!("INSERT INTO {name} VALUES (1, 10)"),
            "CREATE TABLE aux(v INTEGER)".to_string(),
            "INSERT INTO aux VALUES (7)".to_string(),
            "CREATE TABLE other(w INTEGER)".to_string(),
            "INSERT INTO other VALUES (1)".to_string(),
        ]
    };
    let sqlite = DialectKind::Sqlite;
    let pg = DialectKind::Postgres;
    let cases: &[(DialectKind, &str, &str, &str, R7Outcome)] = &[
        (
            sqlite,
            "t",
            "t AS dst",
            "(SELECT main.dst.v + excluded.v)",
            Updated(30),
        ),
        (sqlite, "t", "t", "(SELECT main.excluded.v)", NoSuchColumn),
        (
            sqlite,
            "t",
            "t",
            "(SELECT excluded.v FROM (aux AS excluded JOIN other))",
            Updated(7),
        ),
        (
            sqlite,
            "t",
            "t",
            "(SELECT max(x) FROM (SELECT excluded.v AS x UNION ALL SELECT v FROM aux AS excluded))",
            Updated(20),
        ),
        (
            sqlite,
            "t",
            "t",
            "(WITH c AS (SELECT excluded.v AS x) SELECT x FROM c AS excluded)",
            Updated(20),
        ),
        (
            sqlite,
            "t",
            "t",
            "(WITH c AS (SELECT excluded.v FROM aux AS excluded) SELECT v FROM c)",
            Updated(7),
        ),
        (
            pg,
            "\"Camel\"",
            "\"Camel\"",
            "(SELECT public.\"Camel\".v + excluded.v)",
            Updated(30),
        ),
        (
            pg,
            "\"Camel\"",
            "\"Camel\"",
            "(SELECT main.camel.v)",
            NoSuchColumn,
        ),
        (
            pg,
            "\"Camel\"",
            "\"Camel\"",
            "(SELECT \"Camel\".v FROM aux AS camel)",
            Updated(10),
        ),
        (
            pg,
            "t",
            "t AS \"Tgt\"",
            "(SELECT \"Tgt\".v FROM aux AS tgt)",
            Updated(10),
        ),
        (
            pg,
            "\"Camel\"",
            "\"Camel\"",
            "(SELECT x FROM (SELECT camel.v AS x FROM aux AS camel) AS d)",
            Updated(7),
        ),
        (
            pg,
            "\"Camel\"",
            "\"Camel\"",
            "(WITH data AS (SELECT camel.v AS x FROM aux AS camel) SELECT x FROM data)",
            Updated(7),
        ),
        (
            pg,
            "\"Camel\"",
            "\"Camel\"",
            "(SELECT camel.v + excluded.v FROM aux AS excluded)",
            NoSuchColumn,
        ),
        (
            pg,
            "\"Camel\"",
            "\"Camel\"",
            "(SELECT camel.v FROM (aux AS camel JOIN other))",
            Updated(7),
        ),
    ];
    for &mode in &STORAGE_MODES {
        for &(dialect, table, target, set, want) in cases {
            let setup = named(table);
            let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
            let case = R7Case {
                setup: &setup,
                table,
                target,
                set,
                want,
            };
            r7_check_upsert(dialect, mode, case, "r8 subquery scopes");
        }
    }
}

/// Blocker B1 (`W4-B3` R8, `T-T1.7.1`): a subquery's `main.t.v` never reads a temporary `t`
/// that is the target.
/// Do: `main.t(id, a, v)` beside `temp.t(id, v, a)` seeded `(1, 10, 999)`; DO UPDATE on `temp.t`
/// with `SET v = (SELECT main.t.v)`, and with the top-level `SET v = main.t.v`, in every mode.
/// Expect: SQLite 3.54.1's `no such column: main.t.v` both times, `temp.t` still `(1, 10, 999)`.
#[test]
fn w4b3_r8_subquery_schema_qualifier_never_reads_a_same_named_target_elsewhere() {
    for &mode in &STORAGE_MODES {
        let db = open_db(DialectKind::Sqlite, mode);
        for s in [
            "CREATE TABLE main.t(id INTEGER PRIMARY KEY, a INTEGER, v INTEGER)",
            "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INTEGER, a INTEGER)",
            "INSERT INTO temp.t VALUES (1, 10, 999)",
        ] {
            db.conn.execute(s).unwrap();
        }
        for set in ["(SELECT main.t.v)", "main.t.v"] {
            let sql = format!(
                "INSERT INTO temp.t VALUES (1, 20, 0) ON CONFLICT(id) DO UPDATE SET v = {set}"
            );
            let ctx = format!("[{mode:?}] {sql}");
            match db.conn.execute(&sql) {
                Err(LimboError::ParseError(msg)) => {
                    assert_eq!(msg, "no such column: main.t.v", "{ctx}")
                }
                other => panic!("{ctx}: expected no such column, got {other:?}"),
            }
            assert_rows_typed(
                &query(&db.conn, "SELECT id, v, a FROM temp.t"),
                &[vec![int(1), int(10), int(999)]],
                &ctx,
            );
        }
    }
}

/// Blocker B5 and the polish items (`W4-B3` R8, `T-T1.7.1`, `T-PG.9.3`): PostgreSQL 19 names a
/// temporary target's schema `pg_temp`, and a table whose own name is `"Excluded"` does not
/// collide with `excluded`.
/// Do: DO UPDATE on a temporary `t` by `pg_temp.t.v` and `public.t.v`, at the top and in a
/// subquery; EXPLAIN a multi-row DO UPDATE on an unaliased `"Excluded"`; refuse a wrong schema
/// under SQLite.
/// Expect: `pg_temp.t.v` reads the target (on `Insn::BulkInsert` at the top), `public.t.v` names
/// nothing; `"Excluded"` keeps `Insn::BulkInsert`; SQLite 3.54.1's refusals name what was
/// written, schema and all (`no such column: temp.t.v`, `main.t.nope`, `t.nope` from a subquery).
#[test]
fn w4b3_r8_pg_temp_schema_unaliased_excluded_table_and_schema_in_refusals() {
    use R7Outcome::{NoSuchColumn, Updated};
    let temp: &[&str] = &[
        "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO t VALUES (1, 10)",
    ];
    let cases: &[(&[&str], &str, R7Outcome)] = &[
        (temp, "pg_temp.t.v + excluded.v", Updated(30)),
        (temp, "(SELECT pg_temp.t.v) + excluded.v", Updated(30)),
        (temp, "public.t.v + excluded.v", NoSuchColumn),
        (temp, "(SELECT public.t.v) + excluded.v", NoSuchColumn),
        (R7_T, "pg_temp.t.v + excluded.v", NoSuchColumn),
    ];
    for &mode in &STORAGE_MODES {
        for &(setup, set, want) in cases {
            let case = R7Case {
                setup,
                table: "t",
                target: "t",
                set,
                want,
            };
            r7_check_upsert(DialectKind::Postgres, mode, case, "r8 pg_temp");
        }
    }
    let db = open_db(DialectKind::Postgres, StorageMode::Wal);
    for s in temp {
        db.conn.execute(*s).unwrap();
    }
    assert!(
        explain_has_bulk_insert(
            &db.conn,
            "INSERT INTO t VALUES (1, 20), (2, 30) \
             ON CONFLICT(id) DO UPDATE SET v = pg_temp.t.v + excluded.v",
        ),
        "pg_temp.t.v keeps the multi-row DO UPDATE on Insn::BulkInsert"
    );
    for s in [
        "CREATE TABLE \"Excluded\"(id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO \"Excluded\" VALUES (1, 10)",
    ] {
        db.conn.execute(s).unwrap();
    }
    let excluded_table = "INSERT INTO \"Excluded\" VALUES (1, 20), (2, 30) \
                          ON CONFLICT(id) DO UPDATE SET v = \"Excluded\".v + excluded.v";
    assert!(
        explain_has_bulk_insert(&db.conn, excluded_table),
        "an unaliased \"Excluded\" keeps the multi-row DO UPDATE on Insn::BulkInsert"
    );
    db.conn.execute(excluded_table).unwrap();
    assert_rows_typed(
        &query(&db.conn, "SELECT id, v FROM \"Excluded\" ORDER BY id"),
        &[vec![int(1), int(30)], vec![int(2), int(30)]],
        "unaliased \"Excluded\"",
    );
    let db = open_db(DialectKind::Sqlite, StorageMode::Wal);
    for s in R7_T {
        db.conn.execute(*s).unwrap();
    }
    for (set, message) in [
        ("temp.t.v + 1", "no such column: temp.t.v"),
        ("(SELECT t.nope)", "no such column: t.nope"),
        ("(SELECT main.t.nope)", "no such column: main.t.nope"),
    ] {
        let sql = format!("INSERT INTO t VALUES (1, 20) ON CONFLICT(id) DO UPDATE SET v = {set}");
        match db.conn.execute(&sql) {
            Err(LimboError::ParseError(msg)) => assert_eq!(msg, message, "{sql}"),
            other => panic!("{sql}: expected no such column, got {other:?}"),
        }
    }
    assert_rows_typed(
        &query(&db.conn, "SELECT id, v FROM t"),
        &[vec![int(1), int(10)]],
        "refusals change nothing",
    );
}

/// Blocker B4 (`W4-B3` R8, `T-T1.7.1`, `T-PG.9.3`): PostgreSQL 19 folds an unquoted table name
/// before anything quotes it, and keeps a quoted one's case.
/// Do: under PostgreSQL, create tables named `KEY`, `Camel$line`, `Café` unquoted and quoted,
/// rowid and WITHOUT ROWID, then DO UPDATE each by its folded and its quoted spelling, before
/// and after reopening the database, in every storage mode.
/// Expect: an unquoted name is read as `"key"`, `"camel$line"`, `"café"` (PostgreSQL 19
/// `downcase_identifier` folds ASCII only); a quoted one only as written.
#[test]
fn w4b3_r8_pg_unquoted_table_names_fold_before_quoting_across_reopen() {
    let names: &[(&str, &str, &str)] = &[
        ("KEY", "\"key\"", "\"KEY\""),
        ("Camel$line", "\"camel$line\"", "\"Camel$line\""),
        ("Café", "\"café\"", "\"Café\""),
        ("\"KEY\"", "\"KEY\"", "\"key\""),
        ("\"Camel$line\"", "\"Camel$line\"", "\"camel$line\""),
        ("\"Café\"", "\"Café\"", "\"café\""),
    ];
    for &mode in &STORAGE_MODES {
        // MVCC refuses WITHOUT ROWID tables (`WITHOUT ROWID tables are not supported in MVCC mode`).
        let layouts: &[&str] = match mode {
            StorageMode::PagerMvcc => &[""],
            StorageMode::Wal | StorageMode::Versioned => &["", " WITHOUT ROWID"],
        };
        for &without in layouts {
            for &(declared, reads, misreads) in names {
                let mut db = open_db(DialectKind::Postgres, mode);
                db.conn
                    .execute(format!(
                        "CREATE TABLE {declared}(id INTEGER PRIMARY KEY, v INTEGER){without}"
                    ))
                    .unwrap();
                db.conn
                    .execute(format!("INSERT INTO {declared} VALUES (1, 10)"))
                    .unwrap();
                for (round, want) in [("fresh", 30), ("reopened", 50)] {
                    let ctx = format!("[{mode:?}{without}] {declared} {round}");
                    let ok = format!(
                        "INSERT INTO {reads} VALUES (1, 20) \
                         ON CONFLICT(id) DO UPDATE SET v = {reads}.v + excluded.v"
                    );
                    db.conn
                        .execute(&ok)
                        .unwrap_or_else(|e| panic!("{ctx}: {ok}: {e:?}"));
                    let verify = format!("SELECT id, v FROM {reads} ORDER BY id");
                    assert_rows_typed(&query(&db.conn, &verify), &[vec![int(1), int(want)]], &ctx);
                    let bad = format!(
                        "INSERT INTO {reads} VALUES (1, 20) \
                         ON CONFLICT(id) DO UPDATE SET v = {misreads}.v + excluded.v"
                    );
                    match db.conn.execute(&bad) {
                        Err(LimboError::ParseError(_)) => {}
                        got => panic!("{ctx}: {bad}: expected no such column, got {got:?}"),
                    }
                    assert_integrity_ok(&db.conn, &ctx);
                    db = db.reopen();
                }
            }
        }
    }
}

/// Blocker B6 (`W4-B3` R8, `T-T1.7.1`, `T-PG.9.3`): PostgreSQL 19 reads an attached database by
/// the name ATTACH gave it, folded or quoted.
/// Do: under PostgreSQL, attach a database `AS "AuxData"` and another `AS Aux`, create `"Camel"`
/// in each, and DO UPDATE each by its schema spelled every way, in every storage mode.
/// Expect: `"AuxData"."Camel".v` reads the target (on `Insn::BulkInsert`) and `auxdata."Camel".v`
/// names nothing; `aux.t.v` and `Aux.t.v` read the target and `"Aux".t.v` names nothing.
#[test]
fn w4b3_r8_pg_attached_schema_names_keep_their_declared_case() {
    for &mode in &STORAGE_MODES {
        let dir = TempDir::new().unwrap();
        let main_path = dir.path().join("main.db");
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let open_opts = OpenOptions::new(Arc::new(PostgresDialect::new()))
            .db_opts(default_db_opts().with_attach(true));
        let db = Database::open(io, main_path.to_str().unwrap(), open_opts).unwrap();
        let connect_opts = match mode {
            StorageMode::Wal | StorageMode::PagerMvcc => ConnectOpts::new(),
            StorageMode::Versioned => ConnectOpts::new().with_versioned_storage(),
        };
        let conn = db.connect(connect_opts).unwrap();
        if matches!(mode, StorageMode::PagerMvcc) {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        let mixed = dir.path().join("mixed.db");
        let plain = dir.path().join("plain.db");
        for s in [
            format!("ATTACH DATABASE '{}' AS \"AuxData\"", mixed.display()),
            format!("ATTACH DATABASE '{}' AS Aux", plain.display()),
        ] {
            conn.execute(&s).unwrap();
        }
        let cases: &[(&str, &str, bool)] = &[
            ("\"AuxData\".\"Camel\"", "\"AuxData\".\"Camel\".v", true),
            ("\"AuxData\".\"Camel\"", "auxdata.\"Camel\".v", false),
            ("aux.t", "aux.t.v", true),
            ("aux.t", "Aux.t.v", true),
            ("aux.t", "\"Aux\".t.v", false),
        ];
        for &(target, read, valid) in cases {
            let ctx = format!("[{mode:?}] {target} by {read}");
            for s in [
                format!("DROP TABLE IF EXISTS {target}"),
                format!("CREATE TABLE {target}(id INTEGER PRIMARY KEY, v INTEGER)"),
                format!("INSERT INTO {target} VALUES (1, 10)"),
            ] {
                conn.execute(&s)
                    .unwrap_or_else(|e| panic!("{ctx}: {s}: {e:?}"));
            }
            let sql = format!(
                "INSERT INTO {target} VALUES (1, 20), (2, 30) \
                 ON CONFLICT(id) DO UPDATE SET v = {read} + excluded.v"
            );
            if valid {
                assert!(
                    explain_has_bulk_insert(&conn, &sql),
                    "{ctx}: Insn::BulkInsert"
                );
            }
            let got = conn.execute(&sql);
            let verify = format!("SELECT id, v FROM {target} ORDER BY id");
            match (valid, got) {
                (true, Ok(_)) => assert_rows_typed(
                    &query(&conn, &verify),
                    &[vec![int(1), int(30)], vec![int(2), int(30)]],
                    &ctx,
                ),
                (false, Err(LimboError::ParseError(_))) => {
                    assert_rows_typed(&query(&conn, &verify), &[vec![int(1), int(10)]], &ctx)
                }
                (valid, got) => panic!("{ctx}: expected valid={valid}, got {got:?}"),
            }
        }
    }
}

/// Blockers B1, B3 and B5 and the column-name polish (`W4-B3` R9, `T-T1.7.1`, `T-PG.9.3`): a
/// parenthesized join is a FROM of its own, an IN's left side holds subqueries of its own, a
/// LATERAL derived table sees only the tables before it, and LIMIT and OFFSET see no name.
/// Do: on `t(id, v)` seeded `(1, 10)` beside `aux(v)` and `other(w)` seeded `100`, DO UPDATE with
/// each subquery below, one row and several, in every storage mode.
/// Expect: SQLite 3.54.1's results (live `sqlite3` 3.54.1, `scope.py`, `repro-inselect-lhs.sh`)
/// and PostgreSQL 19's (`criteria.py`, LATERAL scope): an aliased join's ON reads its own
/// `excluded` (100), `(SELECT excluded.v) IN (SELECT 20)` is 1, `SELECT d.v FROM (SELECT
/// excluded.v) AS d` reads 20, `LIMIT excluded.v` and `LIMIT (SELECT excluded.v)` name nothing.
#[test]
fn w4b3_r9_subquery_from_sources_in_operands_lateral_and_limit_scopes() {
    use R7Outcome::{NoSuchColumn, Updated};
    let named = |name: &str| {
        [
            format!("CREATE TABLE {name}(id INTEGER PRIMARY KEY, v INTEGER)"),
            format!("INSERT INTO {name} VALUES (1, 10)"),
            "CREATE TABLE aux(v INTEGER)".to_string(),
            "INSERT INTO aux VALUES (100)".to_string(),
            "CREATE TABLE other(w INTEGER)".to_string(),
            "INSERT INTO other VALUES (100)".to_string(),
        ]
    };
    let sqlite = DialectKind::Sqlite;
    let pg = DialectKind::Postgres;
    let cases: &[(DialectKind, &str, &str, R7Outcome)] = &[
        (
            sqlite,
            "t",
            "(SELECT sub.v FROM (aux AS excluded JOIN other ON excluded.v = other.w) AS sub)",
            Updated(100),
        ),
        (
            sqlite,
            "t",
            "(SELECT excluded.v FROM (aux AS excluded JOIN other ON other.w = 100) AS sub)",
            Updated(100),
        ),
        (
            sqlite,
            "t",
            "(SELECT j.v FROM (aux AS a JOIN other ON other.w = a.v) AS j)",
            Updated(100),
        ),
        (
            sqlite,
            "t",
            "(SELECT main.t.v FROM (SELECT 99 AS a, 88 AS b) AS t)",
            Updated(10),
        ),
        (
            sqlite,
            "t",
            "(WITH t(v) AS (VALUES(7)) SELECT main.t.v FROM t)",
            Updated(10),
        ),
        (sqlite, "t", "(SELECT main.t.v FROM aux AS t)", Updated(100)),
        (
            sqlite,
            "t",
            "(SELECT d.v FROM (SELECT excluded.v) AS d)",
            Updated(20),
        ),
        (
            sqlite,
            "t",
            "(WITH c AS (SELECT excluded.v) SELECT c.v FROM c)",
            Updated(20),
        ),
        (
            sqlite,
            "t",
            "((SELECT excluded.v) IN (SELECT 20))",
            Updated(1),
        ),
        (sqlite, "t", "((SELECT t.v) IN (SELECT 10))", Updated(1)),
        (
            sqlite,
            "t",
            "((SELECT main.t.v) NOT IN (SELECT 0))",
            Updated(1),
        ),
        (
            sqlite,
            "t",
            "((SELECT excluded.v + t.v) IN (SELECT excluded.v + t.v))",
            Updated(1),
        ),
        (
            sqlite,
            "t",
            "5 WHERE (SELECT excluded.v) IN (SELECT 20)",
            Updated(5),
        ),
        (
            sqlite,
            "t",
            "(SELECT v FROM aux LIMIT excluded.v)",
            NoSuchColumn,
        ),
        (
            sqlite,
            "t",
            "(SELECT v FROM aux LIMIT 1 OFFSET (excluded.v - 20))",
            NoSuchColumn,
        ),
        (
            sqlite,
            "t",
            "(SELECT v FROM aux LIMIT (SELECT excluded.v))",
            NoSuchColumn,
        ),
        (
            pg,
            "\"Camel\"",
            "(SELECT public.\"Camel\".v FROM aux AS \"Camel\")",
            Updated(10),
        ),
        (
            pg,
            "\"Camel\"",
            "(SELECT public.\"Camel\".v FROM (SELECT 7 AS v) AS \"Camel\")",
            Updated(10),
        ),
        (
            pg,
            "t",
            "(SELECT x FROM aux AS a, LATERAL (SELECT excluded.v AS x) AS excluded)",
            Updated(20),
        ),
        (
            pg,
            "t",
            "(SELECT x FROM aux AS a, LATERAL (SELECT excluded.v AS x) AS d, aux AS excluded)",
            Updated(20),
        ),
        (
            pg,
            "t",
            "(SELECT x FROM aux AS a, LATERAL (SELECT a.v AS x) AS d)",
            Updated(100),
        ),
    ];
    for &mode in &STORAGE_MODES {
        for &(dialect, table, set, want) in cases {
            let setup = named(table);
            let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
            let case = R7Case {
                setup: &setup,
                table,
                target: table,
                set,
                want,
            };
            r7_check_upsert(dialect, mode, case, "r9 subquery scopes");
        }
    }
}

/// Blocker B2 (`W4-B3` R9, `T-T1.7.1`): `schema.t.col` in a DO UPDATE's subquery reads a FROM's
/// `t` only where that table lives in `schema`; a temporary `t` hides `main.t` from `FROM t`.
/// Do: `main.t(id, a, v)` beside `temp.t`, DO UPDATE on each by a schema-qualified reference
/// whose FROM names a same-named table of the other database, one row and several, in every
/// storage mode.
/// Expect: SQLite 3.54.1's results (live `sqlite3` 3.54.1, `qualification.py`): `main.t.v FROM t`
/// reads the target (10), `main.t.v + t.v FROM t` is 17, `temp.t.v FROM t` reads `temp.t` (7);
/// on `temp.t`, `temp.t.v FROM aux AS t` and `temp.t.v FROM main.t` read the target (10).
#[test]
fn w4b3_r9_schema_qualified_subquery_refs_follow_the_database_of_the_from_table() {
    use R7Outcome::Updated;
    let main_target: &[&str] = &[
        "CREATE TABLE main.t(id INTEGER PRIMARY KEY, a INTEGER, v INTEGER)",
        "INSERT INTO main.t VALUES (1, 900, 10)",
        "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INTEGER, a INTEGER)",
        "INSERT INTO temp.t VALUES (1, 7, 500)",
    ];
    let temp_target: &[&str] = &[
        "CREATE TABLE main.t(id INTEGER PRIMARY KEY, a INTEGER, v INTEGER)",
        "INSERT INTO main.t VALUES (1, 900, 88)",
        "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO temp.t VALUES (1, 10)",
        "CREATE TABLE aux(v INTEGER)",
        "INSERT INTO aux VALUES (88)",
    ];
    let cases: &[(&[&str], &str, &str, &str, R7Outcome)] = &[
        (
            main_target,
            "main.t",
            "main.t(id, v)",
            "(SELECT main.t.v FROM t)",
            Updated(10),
        ),
        (
            main_target,
            "main.t",
            "main.t(id, v)",
            "(SELECT main.t.v + t.v FROM t)",
            Updated(17),
        ),
        (
            main_target,
            "main.t",
            "main.t(id, v)",
            "(SELECT temp.t.v FROM t)",
            Updated(7),
        ),
        (
            temp_target,
            "temp.t",
            "temp.t",
            "(SELECT temp.t.v FROM aux AS t)",
            Updated(10),
        ),
        (
            temp_target,
            "temp.t",
            "temp.t",
            "(SELECT temp.t.v FROM main.t)",
            Updated(10),
        ),
    ];
    for &mode in &STORAGE_MODES {
        for &(setup, table, target, set, want) in cases {
            let case = R7Case {
                setup,
                table,
                target,
                set,
                want,
            };
            r7_check_upsert(DialectKind::Sqlite, mode, case, "r9 schema of a FROM table");
        }
    }
}

/// Blocker B5 and the error-text polish (`W4-B3` R9, `T-T1.7.1`): a refusal names what the
/// statement wrote, never the name a DO UPDATE's subqueries read the target by.
/// Do: DO UPDATE with `(SELECT v FROM aux LIMIT t.v)`, and with a schema-qualified column the
/// target lacks, under SQLite and PostgreSQL, in every storage mode.
/// Expect: SQLite 3.54.1's `no such column: t.v` and `no such column: main.Camel.NoSuch` (live
/// `sqlite3` 3.54.1); PostgreSQL's refusal names `public.Camel.NoSuch`; nothing changed.
#[test]
fn w4b3_r9_refusals_name_what_the_statement_wrote() {
    for &mode in &STORAGE_MODES {
        let cases: &[(DialectKind, &str, &str, &str)] = &[
            (
                DialectKind::Sqlite,
                "t",
                "(SELECT v FROM aux LIMIT t.v)",
                "no such column: t.v",
            ),
            (
                DialectKind::Sqlite,
                "\"Camel\"",
                "main.\"Camel\".\"NoSuch\"",
                "no such column: main.Camel.NoSuch",
            ),
            (
                DialectKind::Postgres,
                "\"Camel\"",
                "public.\"Camel\".\"NoSuch\"",
                "public.Camel.NoSuch",
            ),
        ];
        for &(dialect, table, set, want) in cases {
            let db = open_db(dialect, mode);
            for s in [
                format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY, v INTEGER)"),
                format!("INSERT INTO {table} VALUES (1, 10)"),
                "CREATE TABLE aux(v INTEGER)".to_string(),
                "INSERT INTO aux VALUES (7)".to_string(),
            ] {
                db.conn.execute(&s).unwrap();
            }
            let sql = format!(
                "INSERT INTO {table} VALUES (1, 20) ON CONFLICT(id) DO UPDATE SET v = {set}"
            );
            let ctx = format!("[{dialect:?}/{mode:?}] {sql}");
            match (dialect, db.conn.execute(&sql)) {
                (DialectKind::Sqlite, Err(LimboError::ParseError(msg))) => {
                    assert_eq!(msg, want, "{ctx}")
                }
                (DialectKind::Postgres, Err(err)) => {
                    let msg = err.to_string();
                    assert!(msg.contains(want), "{ctx}: {msg}");
                    assert!(!msg.contains("upsert target"), "{ctx}: {msg}");
                }
                (_, other) => panic!("{ctx}: expected a refusal, got {other:?}"),
            }
            assert_rows_typed(
                &query(&db.conn, &format!("SELECT id, v FROM {table}")),
                &[vec![int(1), int(10)]],
                &ctx,
            );
        }
    }
}

/// Blocker B4 (`W4-B3` R9, `T-T1.7.1`): a database attached under a name in any case detaches by
/// that name in any case, and `PRAGMA database_list` lists it as ATTACH named it.
/// Do: ATTACH a file `AS 'AuxData'`, list databases, DETACH `'AuxData'`; ATTACH it `AS "AuxData"`
/// and DETACH `'auxdata'`; DETACH `'MAIN'`, in every storage mode.
/// Expect: SQLite 3.54.1's results (live `sqlite3` 3.54.1, `repro-detach-literal.sh`): the list
/// shows `AuxData`, both DETACHes succeed and leave only `main`, and `MAIN` is refused.
#[test]
fn w4b3_r9_detach_folds_names_and_database_list_keeps_the_declared_one() {
    for &mode in &STORAGE_MODES {
        let dir = TempDir::new().unwrap();
        let main_path = dir.path().join("main.db");
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let open_opts =
            OpenOptions::new(Arc::new(SqliteDialect)).db_opts(default_db_opts().with_attach(true));
        let db = Database::open(io, main_path.to_str().unwrap(), open_opts).unwrap();
        let connect_opts = match mode {
            StorageMode::Wal | StorageMode::PagerMvcc => ConnectOpts::new(),
            StorageMode::Versioned => ConnectOpts::new().with_versioned_storage(),
        };
        let conn = db.connect(connect_opts).unwrap();
        if matches!(mode, StorageMode::PagerMvcc) {
            conn.execute("PRAGMA journal_mode = mvcc").unwrap();
        }
        let aux = dir.path().join("aux.db");
        let names = |conn: &Arc<Connection>| -> Vec<Value> {
            query(conn, "PRAGMA database_list")
                .into_iter()
                .filter_map(|row| row.into_iter().nth(1))
                .collect()
        };
        let ctx = format!("[{mode:?}]");
        conn.execute(format!("ATTACH '{}' AS 'AuxData'", aux.display()))
            .unwrap();
        assert_eq!(names(&conn), vec![text("main"), text("AuxData")], "{ctx}");
        conn.execute("DETACH 'AuxData'")
            .unwrap_or_else(|e| panic!("{ctx}: DETACH 'AuxData': {e:?}"));
        assert_eq!(names(&conn), vec![text("main")], "{ctx}");
        let spellings = ["\"AuxData\"", "AuxData", "[AuxData]", "`AuxData`"];
        for (index, spelling) in spellings.into_iter().enumerate() {
            let fresh = dir.path().join(format!("aux-{index}.db"));
            conn.execute(format!("ATTACH '{}' AS {spelling}", fresh.display()))
                .unwrap();
            assert_eq!(
                names(&conn),
                vec![text("main"), text("AuxData")],
                "{ctx}: ATTACH AS {spelling}"
            );
            conn.execute("CREATE TABLE auxdata.x(a INT)").unwrap();
            assert_eq!(
                query(
                    &conn,
                    "SELECT schema, name FROM pragma_table_list WHERE name = 'x'"
                ),
                vec![vec![text("AuxData"), text("x")]],
                "{ctx}: PRAGMA table_list after ATTACH AS {spelling}"
            );
            conn.execute("DETACH 'auxdata'")
                .unwrap_or_else(|e| panic!("{ctx}: DETACH 'auxdata': {e:?}"));
            assert_eq!(names(&conn), vec![text("main")], "{ctx}");
        }
        assert!(
            matches!(
                conn.execute("DETACH 'MAIN'"),
                Err(LimboError::InvalidArgument(_))
            ),
            "{ctx}: DETACH 'MAIN'"
        );
        // SQLite 3.54.1 (`detachFunc`): `temp` before anything opens it is no database at all.
        match conn.execute("DETACH 'Temp'") {
            Err(LimboError::InvalidArgument(message)) => {
                assert!(message.starts_with("no such database"), "{ctx}: {message}")
            }
            got => panic!("{ctx}: DETACH 'Temp' before temp opens: {got:?}"),
        }
        // Once open, it is one no DETACH removes (live `sqlite3` 3.54.1: "cannot detach database
        // Temp").
        conn.execute("CREATE TEMP TABLE scratch(a INT)").unwrap();
        match conn.execute("DETACH 'Temp'") {
            Err(LimboError::InvalidArgument(message)) => {
                assert!(message.starts_with("cannot detach"), "{ctx}: {message}")
            }
            got => panic!("{ctx}: DETACH 'Temp' after temp opens: {got:?}"),
        }
        // PostgreSQL 19 keeps a quoted name's case and folds a bare one.
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let pg_path = dir.path().join("pg.db");
        let open_opts = OpenOptions::new(Arc::new(PostgresDialect::new()))
            .db_opts(default_db_opts().with_attach(true));
        let pg_db = Database::open(io, pg_path.to_str().unwrap(), open_opts).unwrap();
        let pg = pg_db
            .connect(match mode {
                StorageMode::Wal | StorageMode::PagerMvcc => ConnectOpts::new(),
                StorageMode::Versioned => ConnectOpts::new().with_versioned_storage(),
            })
            .unwrap();
        for (index, (spelling, declared)) in [("\"AuxData\"", "AuxData"), ("AuxData", "auxdata")]
            .into_iter()
            .enumerate()
        {
            let fresh = dir.path().join(format!("pg-aux-{index}.db"));
            pg.execute(format!("ATTACH '{}' AS {spelling}", fresh.display()))
                .unwrap();
            assert_eq!(
                names(&pg),
                vec![text("main"), text(declared)],
                "{ctx}: PostgreSQL ATTACH AS {spelling}"
            );
            pg.execute(format!("DETACH {spelling}"))
                .unwrap_or_else(|e| panic!("{ctx}: PostgreSQL DETACH {spelling}: {e:?}"));
            assert_eq!(names(&pg), vec![text("main")], "{ctx}");
        }
    }
}

/// Blockers B1-B6 (`W4-B3` R10, `T-T1.7.1`, `T-PG.9.3`): a DO UPDATE's subquery reads its FROM as
/// the planner does. Parentheses with no alias around the leading table are dropped, keeping the
/// alias within; a table-valued function lives in `main` under SQLite; an alias of a
/// parenthesized join hides its tables under PostgreSQL, whose ON sees only the join it ends,
/// whose LIMIT and OFFSET read the row to insert, and whose CTE sees only the CTEs before it.
/// Do: on `t(id, v)` seeded `(1, 10)` beside `aux(v)` and `other(w)` seeded `100`, DO UPDATE with
/// each subquery below, one row and several, in every storage mode.
/// Expect: SQLite 3.54.1's results (live `sqlite3` 3.54.1, `paren-leading-alias.sh`,
/// `verify.py`) and PostgreSQL 19's (`verify_pg.py`: `join-alias` 20, `limit-excluded` and
/// `limit-nested` 77 on `src`; live PostgreSQL 19.0, `pg-on-scope.py`: an ON before a later
/// `excluded` or past a comma reads the row to insert, 1, and the R9 oracle's B4 100). Refused,
/// never written from the wrong row: an ON naming a table to its right, which the planner binds
/// before that table joins, and `public.t` read under a CTE `t` defined after it, which the
/// planner's binding can't name.
#[test]
fn w4b3_r10_leading_groups_table_functions_and_pg_join_limit_and_cte_scopes() {
    use R7Outcome::{NoSuchColumn, Updated};
    let setup: &[&str] = &[
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO t VALUES (1, 10)",
        "CREATE TABLE aux(v INTEGER)",
        "INSERT INTO aux VALUES (100)",
        "CREATE TABLE other(w INTEGER)",
        "INSERT INTO other VALUES (100)",
    ];
    let sqlite = DialectKind::Sqlite;
    let pg = DialectKind::Postgres;
    let cases: &[(DialectKind, &str, R7Outcome)] = &[
        (
            sqlite,
            "(SELECT excluded.v FROM (aux AS excluded))",
            Updated(100),
        ),
        (
            sqlite,
            "(SELECT excluded.v FROM ((aux AS excluded)))",
            Updated(100),
        ),
        (
            sqlite,
            "(SELECT excluded.v FROM (aux AS excluded) JOIN other ON 1)",
            Updated(100),
        ),
        (sqlite, "(SELECT t.v FROM (aux AS t))", Updated(100)),
        (
            sqlite,
            "(SELECT excluded.value FROM (json_each('[7]') AS excluded))",
            Updated(7),
        ),
        (
            sqlite,
            "(SELECT excluded.v FROM ((SELECT 5 AS v) AS excluded))",
            Updated(5),
        ),
        (
            sqlite,
            "(SELECT excluded.v FROM other JOIN (aux AS excluded))",
            Updated(20),
        ),
        (
            sqlite,
            "(SELECT count(*) FROM (aux JOIN other ON excluded.v = 77) CROSS JOIN aux AS excluded)",
            NoSuchColumn,
        ),
        (
            sqlite,
            "(SELECT main.t.value FROM json_each('[81]') AS t)",
            Updated(81),
        ),
        (
            sqlite,
            "(SELECT main.t.value FROM generate_series(81, 81) AS t)",
            Updated(81),
        ),
        (
            sqlite,
            "(SELECT temp.t.value FROM json_each('[81]') AS t)",
            NoSuchColumn,
        ),
        (
            pg,
            "(SELECT excluded.v FROM (aux AS excluded JOIN other ON true) AS j)",
            Updated(20),
        ),
        (pg, "(SELECT v FROM aux LIMIT excluded.v)", Updated(100)),
        (
            pg,
            "(SELECT v FROM aux LIMIT (SELECT excluded.v))",
            Updated(100),
        ),
        (
            pg,
            "(SELECT v FROM aux LIMIT 1 OFFSET (excluded.v - 20))",
            Updated(100),
        ),
        (
            pg,
            "(SELECT a.v FROM aux AS a JOIN other ON other.w = excluded.v + 80 \
             JOIN aux AS excluded ON excluded.v = a.v)",
            Updated(100),
        ),
        (
            pg,
            "(SELECT count(*) FROM aux AS excluded, other JOIN aux AS a ON excluded.v = 20)",
            Updated(1),
        ),
        (
            pg,
            "(SELECT count(*) FROM (aux JOIN other ON excluded.v = 20) \
             CROSS JOIN aux AS excluded)",
            Updated(1),
        ),
        (
            pg,
            "(WITH c AS (SELECT public.t.v FROM t WHERE id = 1), t(id, v) AS (VALUES (1, 81)) \
             SELECT v FROM c)",
            NoSuchColumn,
        ),
    ];
    for &mode in &STORAGE_MODES {
        for &(dialect, set, want) in cases {
            let case = R7Case {
                setup,
                table: "t",
                target: "t",
                set,
                want,
            };
            r7_check_upsert(dialect, mode, case, "r10 subquery scopes");
        }
    }
}

/// Blockers B3 and B5 (`W4-B3` R10, `T-T1.7.1`, `T-PG.9.3`): the statement's own WITH names a
/// FROM's table before any stored one, and a target named in a PostgreSQL LIMIT, which the
/// planner binds with no table in scope, is refused by the name the statement wrote.
/// Do: on `t(id, v)` seeded `(1, 10)`, `WITH t(id,v) AS (VALUES(1,81)) INSERT ... SET v = (SELECT
/// main.t.v FROM t)` and `WITH c(v) AS (VALUES(7)) INSERT INTO t AS c ... SET v = (SELECT
/// main.c.v FROM c)` under SQLite, and `SET v = (SELECT v FROM aux LIMIT t.v)` under PostgreSQL,
/// in every storage mode.
/// Expect: SQLite 3.54.1's 10 for both (`verify.py statement-cte`, the R9 oracle's B2-case2);
/// the LIMIT refused with a ParseError naming `t.v`, `t` unchanged.
#[test]
fn w4b3_r10_statement_ctes_and_pg_limit_target_refusal() {
    for &mode in &STORAGE_MODES {
        for statement in [
            "WITH t(id, v) AS (VALUES (1, 81)) INSERT INTO t VALUES (1, 20) \
             ON CONFLICT(id) DO UPDATE SET v = (SELECT main.t.v FROM t)",
            "WITH c(v) AS (VALUES (7)) INSERT INTO t AS c VALUES (1, 20) \
             ON CONFLICT(id) DO UPDATE SET v = (SELECT main.c.v FROM c)",
        ] {
            let db = open_db(DialectKind::Sqlite, mode);
            db.conn
                .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)")
                .unwrap();
            db.conn.execute("INSERT INTO t VALUES (1, 10)").unwrap();
            let ctx = format!("[{mode:?}] {statement}");
            db.conn
                .execute(statement)
                .unwrap_or_else(|e| panic!("{ctx}: {e:?}"));
            assert_rows_typed(
                &query(&db.conn, "SELECT id, v FROM main.t"),
                &[vec![int(1), int(10)]],
                &ctx,
            );
        }
        let db = open_db(DialectKind::Postgres, mode);
        for s in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
            "INSERT INTO t VALUES (1, 10)",
            "CREATE TABLE aux(v INTEGER)",
            "INSERT INTO aux VALUES (100)",
        ] {
            db.conn.execute(s).unwrap();
        }
        let statement =
            "INSERT INTO t VALUES (1, 20) ON CONFLICT(id) DO UPDATE SET v = (SELECT v FROM aux LIMIT t.v)";
        match db.conn.execute(statement) {
            Err(LimboError::ParseError(message)) => {
                assert!(message.contains("t.v"), "[{mode:?}] {message}");
                assert!(!message.contains('\u{1}'), "[{mode:?}] {message:?}");
            }
            got => panic!("[{mode:?}] {statement}: {got:?}"),
        }
        assert_rows_typed(
            &query(&db.conn, "SELECT id, v FROM t"),
            &[vec![int(1), int(10)]],
            &format!("[{mode:?}] LIMIT t.v"),
        );
    }
}

/// Blockers B1, B3 and C1-C3 (`W4-B3` R11, `T-T1.7.1`, `T-PG.9.3`): a table-valued function
/// named without a schema is `main`'s though a temp table exists; a parenthesized join within
/// two sets of parentheses is a SELECT of its own; a PostgreSQL LIMIT names its own SELECT's
/// FROM, which it may not read; a LATERAL derived table within a parenthesized join names the
/// tables before that join; a PostgreSQL function's arguments see only the tables before it.
/// Do: on `t(id, v)` seeded `(1, 10)` beside `aux(v)` and `other(w)` seeded `100` (and a temp
/// table `dummy` for the functions), DO UPDATE with each subquery below, one row and several,
/// in every storage mode.
/// Expect: SQLite 3.54.1's results (live `sqlite3` 3.54.1, `oracle-sqlite-3.54.1.log`): 81, 81,
/// `temp.t.value` refused, `temp.json_each` 2, both grouped joins 1. PostgreSQL 19.0's (live,
/// the R10 review's `limit-scope`, `grouped-lateral` and `function-args` cases): LIMIT and OFFSET
/// naming the SELECT's own `aux AS excluded` refused, `t` unchanged; a grouped derived table
/// that is not LATERAL reads the row to insert (20); `generate_series(1, excluded.v)` before
/// `aux AS excluded` reads the row to insert (20). A grouped LATERAL naming `aux AS excluded`,
/// which PostgreSQL 19.0 reads (100), is refused, never read from the row to insert: the
/// planner binds a parenthesized join's LATERAL with its own tables alone, as a plain SELECT
/// shows (`planner-grouped-lateral.log`).
#[test]
fn w4b3_r11_grouped_joins_functions_and_pg_limit_and_lateral_scopes() {
    use R7Outcome::{NoSuchColumn, Updated};
    let setup: &[&str] = &[
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO t VALUES (1, 10)",
        "CREATE TABLE aux(v INTEGER)",
        "INSERT INTO aux VALUES (100)",
        "CREATE TABLE other(w INTEGER)",
        "INSERT INTO other VALUES (100)",
    ];
    let with_temp: &[&str] = &[
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO t VALUES (1, 10)",
        "CREATE TEMP TABLE dummy(x)",
    ];
    let sqlite = DialectKind::Sqlite;
    let pg = DialectKind::Postgres;
    let cases: &[(DialectKind, &[&str], &str, R7Outcome)] = &[
        (
            sqlite,
            with_temp,
            "(SELECT main.t.value FROM json_each('[81]') AS t)",
            Updated(81),
        ),
        (
            sqlite,
            with_temp,
            "(SELECT main.t.value FROM generate_series(81, 81) AS t)",
            Updated(81),
        ),
        (
            sqlite,
            with_temp,
            "(SELECT temp.t.value FROM json_each('[81]') AS t)",
            NoSuchColumn,
        ),
        (
            sqlite,
            with_temp,
            "(SELECT count(*) FROM temp.json_each('[1, 2]'))",
            Updated(2),
        ),
        (
            sqlite,
            setup,
            "(SELECT count(*) FROM aux AS excluded JOIN ((other JOIN aux AS a ON excluded.v = 20)))",
            Updated(1),
        ),
        (
            sqlite,
            setup,
            "(SELECT count(*) FROM ((other JOIN aux AS a ON excluded.v = 20)) AS j, aux AS excluded)",
            Updated(1),
        ),
        (
            pg,
            setup,
            "(SELECT v FROM aux AS excluded LIMIT excluded.v)",
            NoSuchColumn,
        ),
        (
            pg,
            setup,
            "(SELECT v FROM aux AS excluded LIMIT 1 OFFSET excluded.v - 20)",
            NoSuchColumn,
        ),
        (
            pg,
            setup,
            "(SELECT v FROM aux AS excluded LIMIT (SELECT excluded.v))",
            NoSuchColumn,
        ),
        (
            pg,
            setup,
            "(SELECT g.z FROM aux AS excluded, \
             (other JOIN LATERAL (SELECT excluded.v AS z) AS q ON true) AS g)",
            NoSuchColumn,
        ),
        (
            pg,
            setup,
            "(SELECT g.z FROM aux AS excluded \
             JOIN (other JOIN LATERAL (SELECT excluded.v AS z) AS q ON true) AS g ON true)",
            NoSuchColumn,
        ),
        (
            pg,
            setup,
            "(SELECT g.z FROM aux AS excluded, \
             (other JOIN (SELECT excluded.v AS z) AS q ON true) AS g)",
            Updated(20),
        ),
        (
            pg,
            setup,
            "(SELECT count(*) FROM generate_series(1, excluded.v) AS s, aux AS excluded)",
            Updated(20),
        ),
    ];
    for &mode in &STORAGE_MODES {
        for &(dialect, setup, set, want) in cases {
            let case = R7Case {
                setup,
                table: "t",
                target: "t",
                set,
                want,
            };
            r7_check_upsert(dialect, mode, case, "r11 subquery scopes");
        }
    }
}

/// Blockers B1 and B2 (`W4-B3` R11, `T-T1.7.1`, `T-PG.9.3`): with the target a temp table,
/// `temp.t` never names a table-valued function aliased `t`, which is `main`'s; under
/// PostgreSQL the statement's CTE `"Camel"` keeps its case, so a FROM naming it reads the CTE
/// and a schema-qualified `"Camel"` the target.
/// Do: on a temp `t(id, value)` seeded `(1, 10)`, `SET value = (SELECT temp.t.value FROM
/// json_each('[81]') AS t)`; on `"Camel"(id, v)` seeded `(1, 10)`, `WITH "Camel"(id, v) AS
/// (VALUES (1, 81)) INSERT ... SET v = (SELECT {schema}."Camel".v FROM "Camel")` for `main` and
/// `public`; one row and several, in every storage mode.
/// Expect: SQLite 3.54.1's 10 (live `sqlite3` 3.54.1); the target's 10 for both schemas, never
/// the CTE's 81 (the R10 review's B2 oracle); row 2 inserted as 30.
#[test]
fn w4b3_r11_temp_target_function_and_pg_quoted_statement_cte() {
    for &mode in &STORAGE_MODES {
        for (rows, second) in [("(1, 20)", false), ("(1, 20), (2, 30)", true)] {
            let mut want = vec![vec![int(1), int(10)]];
            if second {
                want.push(vec![int(2), int(30)]);
            }
            let db = open_db(DialectKind::Sqlite, mode);
            for s in [
                "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, value INTEGER)",
                "INSERT INTO t VALUES (1, 10)",
            ] {
                db.conn.execute(s).unwrap();
            }
            let sql = format!(
                "INSERT INTO t VALUES {rows} ON CONFLICT(id) DO UPDATE \
                 SET value = (SELECT temp.t.value FROM json_each('[81]') AS t)"
            );
            let ctx = format!("[{mode:?}] {sql}");
            db.conn
                .execute(&sql)
                .unwrap_or_else(|e| panic!("{ctx}: {e:?}"));
            assert_rows_typed(
                &query(&db.conn, "SELECT id, value FROM temp.t ORDER BY id"),
                &want,
                &ctx,
            );
            for schema in ["main", "public"] {
                let db = open_db(DialectKind::Postgres, mode);
                for s in [
                    "CREATE TABLE \"Camel\"(id INTEGER PRIMARY KEY, v INTEGER)",
                    "INSERT INTO \"Camel\" VALUES (1, 10)",
                ] {
                    db.conn.execute(s).unwrap();
                }
                let sql = format!(
                    "WITH \"Camel\"(id, v) AS (VALUES (1, 81)) INSERT INTO \"Camel\" VALUES {rows} \
                     ON CONFLICT(id) DO UPDATE SET v = (SELECT {schema}.\"Camel\".v FROM \"Camel\")"
                );
                let ctx = format!("[{mode:?}] {sql}");
                db.conn
                    .execute(&sql)
                    .unwrap_or_else(|e| panic!("{ctx}: {e:?}"));
                assert_rows_typed(
                    &query(&db.conn, "SELECT id, v FROM \"Camel\" ORDER BY id"),
                    &want,
                    &ctx,
                );
            }
        }
    }
}

/// Peak and final thread-live heap bytes, relative to the start, while `work` runs.
fn count_thread_peak_and_end_live_bytes<T>(work: impl FnOnce() -> T) -> (T, i64, i64) {
    ALLOC_COUNT.with(|n| n.set(0));
    ALLOC_BYTES.with(|b| b.set(0));
    DEALLOC_BYTES.with(|b| b.set(0));
    LIVE_BYTES.with(|l| l.set(0));
    PEAK_LIVE_BYTES.with(|p| p.set(0));
    ALLOC_COUNTING.with(|on| on.set(true));
    let out = work();
    ALLOC_COUNTING.with(|on| on.set(false));
    (
        out,
        PEAK_LIVE_BYTES.with(Cell::get),
        LIVE_BYTES.with(Cell::get),
    )
}

/// `AC-T1.1.1`, `AC-MB.1.2` (wide-row `COPY` within its memory budget): a sorted fresh batch of
/// `rows` rows, each with a `pad`-byte text that fits a leaf cell, put by `bulk_insert_rows` on the
/// versioned storage inside an open transaction. Returns the statement's transient heap: its
/// peak less what it kept.
fn versioned_leaf_batch_transient_bytes(rows: i64, pad: usize) -> i64 {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open(io, ":memory:", OpenOptions::new(Arc::new(SqliteDialect))).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.execute("CREATE TABLE wide (id INTEGER PRIMARY KEY, pad TEXT NOT NULL)")
        .unwrap();
    let text = "p".repeat(pad);
    let batch: Vec<Vec<Value>> = (1..=rows)
        .map(|id| vec![Value::from_i64(id), Value::build_text(text.clone())])
        .collect();
    conn.execute("BEGIN").unwrap();
    let (out, peak, kept) = count_thread_peak_and_end_live_bytes(|| {
        conn.bulk_insert_rows(
            "wide",
            None,
            &batch,
            amphora_engine::BulkInsertOpts::default(),
        )
        .unwrap()
    });
    conn.execute("COMMIT").unwrap();
    assert!(out.used_fast_path, "the batch must run the bulk fast path");
    assert_eq!(out.rows_inserted, u64::try_from(rows).unwrap());
    let count = conn
        .prepare("SELECT count(*), sum(length(pad)) FROM wide")
        .unwrap()
        .run_collect_rows()
        .unwrap();
    assert_eq!(
        count,
        vec![vec![
            Value::from_i64(rows),
            Value::from_i64(rows * i64::try_from(pad).unwrap()),
        ]]
    );
    peak - kept
}

/// `AC-T1.1.1`, `AC-MB.1.2`: the leaf-batched sorted insert on the versioned storage holds its
/// records a leaf page at a time, never a second copy of the whole batch's payloads: doubling the
/// batch grows the statement's transient heap by less than two payload copies per added row (the
/// one staged copy of each row's values `bulk_insert_rows` clones, plus their slots).
#[test]
fn versioned_leaf_batch_transient_heap_grows_by_one_payload_copy_per_row() {
    const PAD: usize = 600;
    const ROWS: i64 = 512;
    let once = versioned_leaf_batch_transient_bytes(ROWS, PAD);
    let twice = versioned_leaf_batch_transient_bytes(2 * ROWS, PAD);
    let per_row = (twice - once) / ROWS;
    println!(
        "leaf batch transient: {ROWS} rows {once} B, {} rows {twice} B, {per_row} B/row",
        2 * ROWS
    );
    assert!(
        per_row < 2 * i64::try_from(PAD).unwrap(),
        "transient heap grew {per_row} B per {PAD} B row ({once} B -> {twice} B)"
    );
}

/// A versioned-storage SQLite database with an empty `wide (id INTEGER PRIMARY KEY, pad TEXT)`.
fn versioned_wide_table() -> Arc<Connection> {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open(io, ":memory:", OpenOptions::new(Arc::new(SqliteDialect))).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.execute("CREATE TABLE wide (id INTEGER PRIMARY KEY, pad TEXT NOT NULL)")
        .unwrap();
    conn
}

fn wide_rows(conn: &Arc<Connection>) -> Vec<Vec<Value>> {
    conn.prepare("SELECT id, length(pad) FROM wide ORDER BY id")
        .unwrap()
        .run_collect_rows()
        .unwrap()
}

/// `rows` rows `(id, pad)` with ids `first..first + rows` and a `pad`-byte text each.
fn padded_rows(first: i64, rows: i64, pad: usize) -> Vec<Vec<Value>> {
    let text = "p".repeat(pad);
    (first..first + rows)
        .map(|id| vec![Value::from_i64(id), Value::build_text(text.clone())])
        .collect()
}

/// The transient heap (peak less kept) of a sorted fresh batch of 31 narrow rows and, in the
/// middle of them, one row of a `wide`-byte text, put by `bulk_insert_rows` on the versioned
/// storage inside an open transaction.
fn versioned_wide_row_transient_bytes(wide: usize) -> i64 {
    const NARROW: usize = 64;
    let conn = versioned_wide_table();
    let mut batch = padded_rows(1, 32, NARROW);
    batch[15][1] = Value::build_text("w".repeat(wide));
    conn.execute("BEGIN").unwrap();
    let (out, peak, kept) = count_thread_peak_and_end_live_bytes(|| {
        conn.bulk_insert_rows(
            "wide",
            None,
            &batch,
            amphora_engine::BulkInsertOpts::default(),
        )
        .unwrap()
    });
    conn.execute("COMMIT").unwrap();
    assert!(out.used_fast_path, "the batch must run the bulk fast path");
    assert_eq!(out.rows_inserted, 32);
    let mut expected: Vec<Vec<Value>> = (1..=32)
        .map(|id| vec![Value::from_i64(id), Value::from_i64(NARROW as i64)])
        .collect();
    expected[15][1] = Value::from_i64(i64::try_from(wide).unwrap());
    assert_eq!(wide_rows(&conn), expected);
    peak - kept
}

/// `AC-T1.1.1`, `AC-MB.1.2`: a row wider than a leaf page goes into the versioned tree straight from
/// its record, never copied into the leaf batch's chunk scratch, which stays one leaf page: widening
/// the one wide row of a batch by `EXTRA` bytes grows the statement's transient heap by its staged
/// copy of the row's values and its record (two copies), not by a third.
#[test]
fn versioned_leaf_batch_wide_row_goes_in_from_its_record() {
    const WIDE: usize = 8 * 4096;
    const EXTRA: usize = 8 * 4096;
    let base = versioned_wide_row_transient_bytes(WIDE);
    let widened = versioned_wide_row_transient_bytes(WIDE + EXTRA);
    let copies = (widened - base) as f64 / EXTRA as f64;
    println!(
        "wide row transient: {WIDE} B {base} B, {} B {widened} B, {copies:.2} copies",
        WIDE + EXTRA
    );
    assert!(
        copies < 2.5,
        "a wide row's {EXTRA} added bytes cost {copies:.2} copies ({base} B -> {widened} B)"
    );
}

/// `AC-T1.1.1` (bulk insert atomicity): a fresh batch whose leaf-page chunks went in before a chunk
/// past the first meets a row already in the table refuses the statement with the `UNIQUE`
/// conflict and leaves none of its rows, in autocommit and inside a savepoint, whose transaction's
/// earlier rows stay.
#[test]
fn versioned_leaf_batch_conflict_past_the_first_chunk_leaves_no_row() {
    const PAD: usize = 200;
    let conn = versioned_wide_table();
    conn.execute("INSERT INTO wide VALUES (150, 'held')")
        .unwrap();
    let batch = padded_rows(1, 300, PAD);
    let err = conn
        .bulk_insert_rows(
            "wide",
            None,
            &batch,
            amphora_engine::BulkInsertOpts::default(),
        )
        .unwrap_err();
    assert!(matches!(err, LimboError::Constraint(_)), "{err:?}");
    assert_eq!(
        wide_rows(&conn),
        vec![vec![Value::from_i64(150), Value::from_i64(4)]]
    );

    conn.execute("BEGIN").unwrap();
    conn.execute("INSERT INTO wide VALUES (1000, 'kept')")
        .unwrap();
    conn.execute("SAVEPOINT s").unwrap();
    let err = conn
        .bulk_insert_rows(
            "wide",
            None,
            &batch,
            amphora_engine::BulkInsertOpts::default(),
        )
        .unwrap_err();
    assert!(matches!(err, LimboError::Constraint(_)), "{err:?}");
    let held = vec![
        vec![Value::from_i64(150), Value::from_i64(4)],
        vec![Value::from_i64(1000), Value::from_i64(4)],
    ];
    assert_eq!(wide_rows(&conn), held);
    conn.execute("ROLLBACK TO s").unwrap();
    conn.execute("RELEASE s").unwrap();
    conn.execute("COMMIT").unwrap();
    assert_eq!(wide_rows(&conn), held);

    let out = conn
        .bulk_insert_rows(
            "wide",
            None,
            &padded_rows(2000, 300, PAD),
            amphora_engine::BulkInsertOpts::default(),
        )
        .unwrap();
    assert!(out.used_fast_path, "the batch must run the bulk fast path");
    assert_eq!(out.rows_inserted, 300);
}

/// `AC-T1.1.1` (interrupt): an interrupt pending on the connection while a multi-chunk fresh batch
/// runs refuses it with `Interrupt` and leaves none of its rows; the connection then inserts again.
#[test]
fn versioned_leaf_batch_interrupted_leaves_no_row() {
    let conn = versioned_wide_table();
    conn.execute("INSERT INTO wide VALUES (5000, 'held')")
        .unwrap();
    let mut active = conn.prepare("SELECT id FROM wide").unwrap();
    assert!(matches!(active.step().unwrap(), StepResult::Row));
    conn.interrupt();
    let err = conn
        .bulk_insert_rows(
            "wide",
            None,
            &padded_rows(1, 300, 200),
            amphora_engine::BulkInsertOpts::default(),
        )
        .unwrap_err();
    assert!(matches!(err, LimboError::Interrupt), "{err:?}");
    drop(active);
    assert_eq!(
        wide_rows(&conn),
        vec![vec![Value::from_i64(5000), Value::from_i64(4)]]
    );
    let out = conn
        .bulk_insert_rows(
            "wide",
            None,
            &padded_rows(1, 300, 200),
            amphora_engine::BulkInsertOpts::default(),
        )
        .unwrap();
    assert_eq!(out.rows_inserted, 300);
}
