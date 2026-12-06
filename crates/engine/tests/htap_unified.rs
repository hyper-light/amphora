//! Unified HTAP integration tests covering:
//! 1. Versioned B-link morsel-parallel row-table scans & aggregations on both SQLite and
//!    PostgreSQL dialects with MVCC snapshot isolation, own-txn visibility, empty tables, NULLs,
//!    mixed types, deletes/updates, overflow payloads, and concurrent writers.
//! 2. Dialect-agnostic PG & SQLite columnar granule zone-map skipping (`CopyCounts.skipped_granules`),
//!    PG SQLSTATE `22003` overflow parity, and NULL parity.
//! 3. Multi-table joins involving `COLUMNAR` tables under both SQLite and PostgreSQL dialects.
//! 4. Cost-based `AccessMethodParams::ColumnarScan` selection vs point seeks across both dialects.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::morsel::ParallelMode;
use amphora_engine::{
    ConnectOpts, Connection, Database, Dialect, LimboError, MemoryIO, Numeric, PostgresDialect,
    SqliteDialect, Value, IO,
};
use std::num::NonZero;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EngineDialect {
    Sqlite,
    Postgres,
}

impl EngineDialect {
    fn make(self) -> Arc<dyn Dialect> {
        match self {
            Self::Sqlite => Arc::new(SqliteDialect),
            Self::Postgres => Arc::new(PostgresDialect::new()),
        }
    }

    fn int_type(self) -> &'static str {
        match self {
            Self::Sqlite => "INTEGER",
            Self::Postgres => "BIGINT",
        }
    }

    fn real_type(self) -> &'static str {
        match self {
            Self::Sqlite => "REAL",
            Self::Postgres => "DOUBLE PRECISION",
        }
    }
}

fn open_versioned(dialect: EngineDialect) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", dialect.make()).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (db, conn)
}

#[derive(Debug, PartialEq, Eq)]
enum ExactCell {
    Null,
    Int(i64),
    FloatBits(u64),
    Text(String),
    Blob(Vec<u8>),
}

impl From<&Value> for ExactCell {
    fn from(v: &Value) -> Self {
        match v {
            Value::Null => Self::Null,
            Value::Numeric(Numeric::Integer(i)) => Self::Int(*i),
            Value::Numeric(Numeric::Float(f)) => Self::FloatBits(f64::from(*f).to_bits()),
            Value::Text(t) => Self::Text(t.as_str().to_owned()),
            Value::Blob(b) => Self::Blob(b.clone()),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ExactErr {
    IntegerOverflow,
    Pg22003,
    Other(String),
}

fn classify_err(err: LimboError) -> ExactErr {
    match err {
        LimboError::IntegerOverflow => ExactErr::IntegerOverflow,
        LimboError::Postgres {
            sqlstate: "22003", ..
        } => ExactErr::Pg22003,
        other => ExactErr::Other(format!("{other:?}")),
    }
}

fn query_exact(
    conn: &Arc<Connection>,
    sql: &str,
    params: &[Value],
) -> Result<Vec<Vec<ExactCell>>, ExactErr> {
    let mut stmt = conn.prepare(sql).map_err(classify_err)?;
    for (idx, param) in params.iter().enumerate() {
        stmt.bind_at(NonZero::new(idx + 1).unwrap(), param.clone())
            .map_err(classify_err)?;
    }
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().map(ExactCell::from).collect());
        Ok(())
    })
    .map_err(classify_err)?;
    Ok(rows)
}

fn query_rows_read(conn: &Arc<Connection>, sql: &str) -> u64 {
    let mut stmt = conn.prepare(sql).unwrap();
    stmt.run_with_row_callback(|_| Ok(())).unwrap();
    stmt.metrics().rows_read
}

fn explain_plan_text(conn: &Arc<Connection>, sql: &str) -> String {
    let rows = query_exact(conn, &format!("EXPLAIN QUERY PLAN {sql}"), &[]).unwrap();
    format!("{rows:?}")
}

fn has_morsel_aggregate(conn: &Arc<Connection>, sql: &str) -> bool {
    let mut stmt = conn.prepare(format!("EXPLAIN {sql}")).unwrap();
    let mut found = false;
    stmt.run_with_row_callback(|row| {
        if row
            .get_values()
            .any(|v| matches!(v, Value::Text(t) if t.as_str() == "MorselAggregate"))
        {
            found = true;
        }
        Ok(())
    })
    .unwrap();
    found
}

/// Versioned row-table scan & aggregation with `ParallelMode::On` executes across multiple
/// B-link key-range morsels (`morsel_body_rows() > 0`) on BOTH SQLite and PostgreSQL dialects
/// and matches single-threaded VDBE oracle bit-for-bit across empty tables, NULLs, mixed types,
/// wide overflow rows, deletes/updates, own-txn uncommitted writes, and concurrent writers.
#[test]
fn versioned_row_table_morsel_parallel_sqlite_and_postgres_oracle_parity() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_type();
        let real_ty = dialect.real_type();

        let (db_par, par) = open_versioned(dialect);
        let (_db_ser, ser) = open_versioned(dialect);
        par.set_parallel_mode(ParallelMode::On);
        ser.set_parallel_mode(ParallelMode::Off);

        let ddl = format!(
            "CREATE TABLE t (id {int_ty} PRIMARY KEY, g {int_ty}, v {int_ty}, r {real_ty}, s TEXT)"
        );
        for c in [&par, &ser] {
            c.execute(&ddl).unwrap();
        }

        let queries: [&str; 6] = [
            "SELECT SUM(v), COUNT(*), COUNT(v), MIN(v), MAX(v) FROM t",
            "SELECT g, COUNT(*), SUM(v), MIN(v), MAX(v) FROM t GROUP BY g ORDER BY g",
            "SELECT SUM(v), COUNT(*), MIN(v), MAX(v) FROM t WHERE id BETWEEN 500 AND 4500 AND g >= 2",
            "SELECT g, COUNT(*), SUM(v) FROM t WHERE v IS NOT NULL AND v > 100 GROUP BY g ORDER BY g",
            "SELECT id, g, v FROM t WHERE g = 3 AND v > 800 ORDER BY id",
            "SELECT SUM(r), AVG(r), COUNT(r) FROM t WHERE r IS NOT NULL",
        ];

        // 1. Empty table parity.
        for sql in &queries {
            assert_eq!(
                query_exact(&par, sql, &[]),
                query_exact(&ser, sql, &[]),
                "{dialect:?} empty table mismatch: {sql}"
            );
        }

        // 2. Populate 6,000 rows spanning many B-link leaves + NULLs + wide overflow rows.
        let wide_pad = "x".repeat(6000);
        let fill_sql = "INSERT INTO t SELECT value, \
            CASE WHEN value % 19 = 0 THEN NULL ELSE value % 13 END, \
            CASE WHEN value % 11 = 0 THEN NULL ELSE ((value * 37) % 1000) - 250 END, \
            CASE WHEN value % 17 = 0 THEN NULL ELSE (value % 97) * 0.125 END, \
            CASE WHEN value % 23 = 0 THEN NULL ELSE 'row_' || (value % 29) END \
            FROM generate_series(1, 6000)";
        for c in [&par, &ser] {
            c.execute(fill_sql).unwrap();
            c.execute(format!(
                "INSERT INTO t VALUES (7001, 1, 12345, 2.5, '{wide_pad}'), \
                 (7002, NULL, NULL, NULL, NULL), \
                 (-5, 0, -999999, -0.5, 'neg')"
            ))
            .unwrap();
        }

        // Mixed-type edge values on SQLite (dynamic typing).
        if dialect == EngineDialect::Sqlite {
            for c in [&par, &ser] {
                c.execute(
                    "INSERT INTO t VALUES (7100, 4, '42', 1, 'mixed_text'), \
                     (7101, 4, 3.5, 2.25, X'010203')",
                )
                .unwrap();
            }
        }

        let before_body = par.morsel_body_rows();
        for sql in &queries {
            assert_eq!(
                query_exact(&par, sql, &[]),
                query_exact(&ser, sql, &[]),
                "{dialect:?} populated mismatch: {sql}"
            );
        }
        let after_body = par.morsel_body_rows();
        assert!(
            after_body > before_body,
            "{dialect:?} versioned row-table parallel scan/agg must execute via morsels (morsel_body_rows: before={before_body}, after={after_body})"
        );

        // 3. Updates and deletes (MVCC undo versions + tombstones).
        let mutations = [
            "UPDATE t SET v = v + 17, g = 5 WHERE id % 7 = 0",
            "DELETE FROM t WHERE id % 9 = 0",
            "UPDATE t SET v = NULL WHERE id BETWEEN 1000 AND 1200",
            "INSERT INTO t VALUES (8001, 6, 424242, 7.5, 'after_dml')",
        ];
        for m in mutations {
            par.execute(m).unwrap();
            ser.execute(m).unwrap();
        }
        let before_dml = par.morsel_body_rows();
        for sql in &queries {
            assert_eq!(
                query_exact(&par, sql, &[]),
                query_exact(&ser, sql, &[]),
                "{dialect:?} post-DML mismatch: {sql}"
            );
        }
        assert!(
            par.morsel_body_rows() > before_dml,
            "{dialect:?} post-DML versioned queries must still run via morsels"
        );

        // 4. Own-transaction uncommitted writes visibility inside explicit BEGIN.
        for c in [&par, &ser] {
            c.execute("BEGIN").unwrap();
            c.execute("INSERT INTO t VALUES (9001, 2, 77777, 1.5, 'uncommitted')")
                .unwrap();
            c.execute("UPDATE t SET v = 999 WHERE id = 10").unwrap();
            c.execute("DELETE FROM t WHERE id = 20").unwrap();
        }
        for sql in &queries {
            assert_eq!(
                query_exact(&par, sql, &[]),
                query_exact(&ser, sql, &[]),
                "{dialect:?} uncommitted own-txn writes mismatch: {sql}"
            );
        }
        for c in [&par, &ser] {
            c.execute("ROLLBACK").unwrap();
        }

        // 5. MVCC snapshot isolation under concurrent writer thread.
        let writer = db_par
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        par.execute("BEGIN").unwrap();
        let snap_sql = "SELECT g, COUNT(*), SUM(v) FROM t GROUP BY g ORDER BY g";
        let snap_agg_sql = "SELECT SUM(v), COUNT(*), MIN(v), MAX(v) FROM t";
        let before_snap = (
            query_exact(&par, snap_sql, &[]).unwrap(),
            query_exact(&par, snap_agg_sql, &[]).unwrap(),
        );
        assert_eq!(before_snap.0, query_exact(&ser, snap_sql, &[]).unwrap());
        assert_eq!(before_snap.1, query_exact(&ser, snap_agg_sql, &[]).unwrap());

        let writer_handle = std::thread::spawn(move || {
            for batch in 0..5i64 {
                let base = 20_000 + batch * 100;
                writer
                    .execute(format!(
                        "INSERT INTO t SELECT value, value % 13, 500, 1.0, 'w' \
                         FROM generate_series({}, {})",
                        base,
                        base + 99
                    ))
                    .unwrap();
                writer
                    .execute(format!(
                        "UPDATE t SET v = v + 1000 WHERE id BETWEEN {} AND {}",
                        1 + batch * 50,
                        50 + batch * 50
                    ))
                    .unwrap();
                writer
                    .execute(format!(
                        "DELETE FROM t WHERE id BETWEEN {} AND {}",
                        2000 + batch * 20,
                        2010 + batch * 20
                    ))
                    .unwrap();
            }
        });

        // Reader runs repeated parallel morsel queries while writer mutates concurrently.
        let morsel_before_iso = par.morsel_body_rows();
        for _ in 0..8 {
            assert_eq!(
                query_exact(&par, snap_sql, &[]).unwrap(),
                before_snap.0,
                "{dialect:?} MVCC snapshot isolation violated on grouped morsel query"
            );
            assert_eq!(
                query_exact(&par, snap_agg_sql, &[]).unwrap(),
                before_snap.1,
                "{dialect:?} MVCC snapshot isolation violated on ungrouped morsel query"
            );
        }
        assert!(
            par.morsel_body_rows() > morsel_before_iso,
            "{dialect:?} snapshot reader must execute via morsels"
        );
        writer_handle.join().unwrap();

        // Still sees old snapshot before COMMIT.
        assert_eq!(query_exact(&par, snap_agg_sql, &[]).unwrap(), before_snap.1);
        par.execute("COMMIT").unwrap();

        // After COMMIT, sees all committed writer mutations and matches serial oracle on same DB.
        let checker = db_par
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        checker.set_parallel_mode(ParallelMode::Off);
        let after_par = query_exact(&par, snap_agg_sql, &[]).unwrap();
        let after_ser = query_exact(&checker, snap_agg_sql, &[]).unwrap();
        assert_eq!(after_par, after_ser);
        assert_ne!(after_par, before_snap.1);
    }
}

/// Parallel `SUM` on both SQLite and PostgreSQL dialects reads each row exactly once (never
/// scanning the table twice via fused-pipeline fallback) on both versioned and pager-backed
/// storage.
#[test]
fn parallel_sum_single_pass_rows_read_sqlite_and_postgres_versioned_and_pager() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_type();
        for use_versioned in [true, false] {
            let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", dialect.make()).unwrap();
            let opts = if use_versioned {
                ConnectOpts::new().with_versioned_storage()
            } else {
                ConnectOpts::new()
            };
            let conn = db.connect(opts).unwrap();
            conn.execute(format!(
                "CREATE TABLE t (id {int_ty} PRIMARY KEY, v {int_ty})"
            ))
            .unwrap();
            conn.execute(
                "INSERT INTO t SELECT value, (value % 100) - 25 FROM generate_series(1, 5000)",
            )
            .unwrap();
            conn.set_parallel_mode(ParallelMode::On);

            for sql in [
                "SELECT SUM(v) FROM t",
                "SELECT SUM(v), COUNT(*) FROM t",
                "SELECT SUM(v), MIN(v), MAX(v), COUNT(*) FROM t",
            ] {
                assert!(
                    has_morsel_aggregate(&conn, sql),
                    "{dialect:?} versioned={use_versioned} must emit MorselAggregate for {sql}"
                );
                let before = conn.morsel_body_rows();
                let got = query_exact(&conn, sql, &[]).unwrap();
                let delta = conn.morsel_body_rows() - before;
                assert_eq!(
                    delta, 5000,
                    "{dialect:?} versioned={use_versioned} {sql} must read 5,000 rows in one pass (got {delta})"
                );
                // Independent arithmetic oracle: sum_{i=0..99} (i - 25) = 2450, * 50 = 122500.
                assert_eq!(
                    got[0][0],
                    ExactCell::Int(122_500),
                    "{dialect:?} versioned={use_versioned} {sql} unexpected sum"
                );
            }
        }
    }
}

/// PostgreSQL dialect `SELECT SUM(v), COUNT(*), MIN(v), MAX(v) FROM col_tbl WHERE k BETWEEN ? AND ?`
/// takes the columnar granule zone-map skipping path (`copy_counts().copy > 0` and
/// `copy_counts().skipped_granules > 0`), with NULL parity and consistent SQLSTATE `22003`
/// integer-sum overflow refusal across serial, morsel, and columnar paths (noting PostgreSQL 19
/// widens `sum(bigint)` to `numeric`).
#[test]
fn postgres_columnar_zone_map_skipping_consistent_22003_overflow_and_null_parity() {
    let (_db_col, col) = open_versioned(EngineDialect::Postgres);
    let (_db_row, row) = open_versioned(EngineDialect::Postgres);

    let ddl = "CREATE TABLE col_tbl (id BIGINT PRIMARY KEY, k BIGINT, v BIGINT, pad TEXT)";
    col.execute(format!("{ddl} COLUMNAR")).unwrap();
    row.execute(ddl).unwrap();

    // Insert 5,000 rows sorted by k so each granule covers a tight [min(k), max(k)] range,
    // plus an all-NULL range (k in 6000..6200) and an i64-overflow range (k in 7000..7010).
    let fill = "INSERT INTO col_tbl SELECT value, value, \
        CASE WHEN value % 13 = 0 THEN NULL ELSE (value * 17) % 10000 END, \
        'payload_' || (value % 50) \
        FROM generate_series(1, 5000)";
    let nulls = "INSERT INTO col_tbl SELECT value, value, NULL, 'null_zone' \
                 FROM generate_series(6000, 6199)";
    let ovf = "INSERT INTO col_tbl VALUES \
               (7001, 7001, 9223372036854775807, 'max'), \
               (7002, 7002, 1, 'plus1')";
    for c in [&col, &row] {
        c.execute(fill).unwrap();
        c.execute(nulls).unwrap();
        c.execute(ovf).unwrap();
    }

    let sql = "SELECT SUM(v), COUNT(*), MIN(v), MAX(v) FROM col_tbl WHERE k BETWEEN ? AND ?";
    assert!(
        has_morsel_aggregate(&col, sql),
        "PG COLUMNAR range aggregate must emit MorselAggregate"
    );

    let storage = col.versioned_storage().unwrap();
    // Run across narrow ranges (rent -> buy -> rebuild -> zone-map skipped columnar reads).
    let ranges: [(i64, i64); 6] = [
        (100, 300),
        (500, 700),
        (1000, 1200),
        (2500, 2600),
        (6000, 6199), // all NULLs
        (9000, 9500), // empty range
    ];
    for round in 0..4 {
        for &(lo, hi) in &ranges {
            let params = [Value::from_i64(lo), Value::from_i64(hi)];
            let got = query_exact(&col, sql, &params);
            let want = query_exact(&row, sql, &params);
            assert_eq!(
                got, want,
                "PG columnar parity failed round {round} [{lo}..={hi}]"
            );
        }
    }

    let counts = storage.copy_counts();
    assert!(
        counts.copy > 0,
        "PG dialect query must execute on columnar copy: {counts:?}"
    );
    assert!(
        counts.skipped_granules > 0,
        "PG dialect BETWEEN query must skip granules via zone maps: {counts:?}"
    );

    // Explicit NULL range & empty range assertions against known independent oracle values.
    assert_eq!(
        query_exact(&col, sql, &[Value::from_i64(6000), Value::from_i64(6199)]),
        Ok(vec![vec![
            ExactCell::Null,
            ExactCell::Int(200),
            ExactCell::Null,
            ExactCell::Null,
        ]])
    );
    assert_eq!(
        query_exact(&col, sql, &[Value::from_i64(9000), Value::from_i64(9500)]),
        Ok(vec![vec![
            ExactCell::Null,
            ExactCell::Int(0),
            ExactCell::Null,
            ExactCell::Null,
        ]])
    );

    // Consistent PG SQLSTATE 22003 overflow refusal across serial, morsel, and columnar paths
    // (PostgreSQL 19 widens `sum(bigint)` to `numeric`; Amphora refuses past `i64::MAX` consistently).
    let ovf_params = [Value::from_i64(7001), Value::from_i64(7002)];
    let col_ovf = query_exact(&col, sql, &ovf_params);
    let row_ovf = query_exact(&row, sql, &ovf_params);
    row.set_parallel_mode(ParallelMode::On);
    let morsel_ovf = query_exact(&row, sql, &ovf_params);
    assert_eq!(
        row_ovf,
        Err(ExactErr::Pg22003),
        "PG serial VDBE SUM overflow must return SQLSTATE 22003"
    );
    assert_eq!(
        morsel_ovf,
        Err(ExactErr::Pg22003),
        "PG morsel parallel SUM overflow must consistently return SQLSTATE 22003"
    );
    assert_eq!(
        col_ovf,
        Err(ExactErr::Pg22003),
        "PG columnar copy SUM overflow must consistently return SQLSTATE 22003"
    );
}

/// Multi-table joins involving a `COLUMNAR` table work cleanly under BOTH PG and SQLite
/// (both `ParallelMode::Off` and `ParallelMode::On`), matching non-columnar VDBE oracle
/// bit-for-bit, while parallel joins execute across versioned B-link morsels (`morsel_body_rows > 0`).
#[test]
fn multi_table_join_involving_columnar_table_sqlite_and_postgres() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_type();
        let (_db_col, col) = open_versioned(dialect);
        let (_db_ref, oracle) = open_versioned(dialect);

        let fact_ddl = format!(
            "CREATE TABLE fact (id {int_ty} PRIMARY KEY, dim_key {int_ty}, k {int_ty}, v {int_ty})"
        );
        let dim_ddl = format!(
            "CREATE TABLE dim (id {int_ty} PRIMARY KEY, dim_key {int_ty}, grp {int_ty}, label TEXT)"
        );

        col.execute(format!("{fact_ddl} COLUMNAR")).unwrap();
        col.execute(&dim_ddl).unwrap();
        oracle.execute(&fact_ddl).unwrap();
        oracle.execute(&dim_ddl).unwrap();

        let fill_dim = "INSERT INTO dim SELECT value, value, value % 5, 'd_' || value \
                        FROM generate_series(1, 50)";
        let fill_fact = "INSERT INTO fact SELECT value, (value % 55) + 1, value % 200, \
                         CASE WHEN value % 17 = 0 THEN NULL ELSE (value * 13) % 500 END \
                         FROM generate_series(1, 4000)";
        for c in [&col, &oracle] {
            c.execute(fill_dim).unwrap();
            c.execute(fill_fact).unwrap();
            c.execute("ANALYZE").unwrap();
        }

        let join_queries = [
            "SELECT d.grp, COUNT(*), SUM(f.v), MIN(f.v), MAX(f.v) \
             FROM fact f JOIN dim d ON f.dim_key = d.dim_key \
             WHERE f.k BETWEEN 20 AND 120 \
             GROUP BY d.grp ORDER BY d.grp",
            "SELECT d.label, COUNT(f.v), SUM(f.v) \
             FROM fact f LEFT JOIN dim d ON f.dim_key = d.dim_key \
             WHERE f.id BETWEEN 1 AND 2000 \
             GROUP BY d.label ORDER BY d.label",
            "SELECT f.id, d.label, f.v \
             FROM fact f JOIN dim d ON f.dim_key = d.dim_key \
             WHERE d.grp = 2 AND f.v > 450 \
             ORDER BY f.id",
        ];

        // First with parallel_mode Off (serial fallback / columnar single-table).
        col.set_parallel_mode(ParallelMode::Off);
        oracle.set_parallel_mode(ParallelMode::Off);
        for sql in &join_queries {
            assert_eq!(
                query_exact(&col, sql, &[]),
                query_exact(&oracle, sql, &[]),
                "{dialect:?} serial join with COLUMNAR table mismatch: {sql}"
            );
        }

        // Now with parallel_mode On (versioned B-link morsel parallel join).
        col.set_parallel_mode(ParallelMode::On);
        let before_body = col.morsel_body_rows();
        for sql in &join_queries {
            assert_eq!(
                query_exact(&col, sql, &[]),
                query_exact(&oracle, sql, &[]),
                "{dialect:?} parallel join with COLUMNAR table mismatch: {sql}"
            );
        }
        assert!(
            col.morsel_body_rows() > before_body,
            "{dialect:?} parallel join involving COLUMNAR table must execute via versioned morsels"
        );

        // Single-table analytic query on `fact` still uses the columnar copy even with parallel_mode On.
        let single_sql = "SELECT SUM(v), COUNT(*) FROM fact WHERE k BETWEEN 10 AND 50";
        let want_single = query_exact(&oracle, single_sql, &[]);
        for _ in 0..4 {
            assert_eq!(query_exact(&col, single_sql, &[]), want_single);
        }
        let counts = col.versioned_storage().unwrap().copy_counts();
        assert!(
            counts.copy > 0,
            "{dialect:?} single-table query on COLUMNAR fact must still use columnar copy with parallel_mode=On: {counts:?}"
        );
    }
}

/// On an unclustered indexed `COLUMNAR` table (`k = id % 50`, where every granule holds `k = 37`),
/// non-aggregate lookups MUST stay on `SEARCH w USING INDEX idx_w_k` reading 100 rows (never 5,000)
/// both BEFORE and AFTER the column copy is built and hot, and selective aggregates with no copy
/// built MUST also use the index instead of an unbuilt-copy discount.
#[test]
fn unclustered_columnar_index_seeks_and_absent_copy_never_full_scan() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_type();
        let (_db_col, col) = open_versioned(dialect);
        let (_db_row, row) = open_versioned(dialect);

        let ddl = format!(
            "CREATE TABLE w (id {int_ty} PRIMARY KEY, k {int_ty}, v {int_ty}, \
             c1 TEXT, c2 TEXT, c3 TEXT, c4 TEXT, c5 TEXT, c6 TEXT, c7 TEXT, c8 TEXT, c9 TEXT)"
        );
        col.execute(format!("{ddl} COLUMNAR")).unwrap();
        row.execute(&ddl).unwrap();

        let fill = "INSERT INTO w SELECT value, value % 50, value * 3, \
                    'aaaaaaaaaa', 'bbbbbbbbbb', 'cccccccccc', 'dddddddddd', 'eeeeeeeeee', \
                    'ffffffffff', 'gggggggggg', 'hhhhhhhhhh', 'iiiiiiiiii' \
                    FROM generate_series(1, 5000)";
        for c in [&col, &row] {
            c.execute(fill).unwrap();
            c.execute("CREATE INDEX idx_w_k ON w (k)").unwrap();
            c.execute("ANALYZE").unwrap();
        }

        let lookup_sql = "SELECT id, v FROM w WHERE k = 37";
        let agg_sql = "SELECT SUM(v), COUNT(*) FROM w WHERE k = 37";

        // 1. Before any column copy exists: BOTH non-aggregate lookup and selective aggregate
        //    must pick `idx_w_k` (zero unbuilt-copy discount).
        assert!(
            explain_plan_text(&col, lookup_sql).contains("idx_w_k"),
            "{dialect:?} non-aggregate on unclustered COLUMNAR table (no copy) lost idx_w_k: {}",
            explain_plan_text(&col, lookup_sql)
        );
        assert!(
            explain_plan_text(&col, agg_sql).contains("idx_w_k"),
            "{dialect:?} selective aggregate with no copy built must pick idx_w_k: {}",
            explain_plan_text(&col, agg_sql)
        );
        assert_eq!(
            query_rows_read(&col, lookup_sql),
            100,
            "{dialect:?} non-aggregate (no copy) must read 100 indexed rows, not 5,000"
        );
        assert_eq!(
            query_rows_read(&col, lookup_sql),
            query_rows_read(&row, lookup_sql)
        );
        assert_eq!(
            query_exact(&col, lookup_sql, &[]),
            query_exact(&row, lookup_sql, &[])
        );

        // 2. Build and heat the column copy via whole-table aggregates.
        for _ in 0..8 {
            let _ =
                query_exact(&col, "SELECT SUM(v), COUNT(*), MIN(v), MAX(v) FROM w", &[]).unwrap();
        }
        let counts = col.versioned_storage().unwrap().copy_counts();
        assert!(
            counts.kept >= 1 && counts.copy > 0,
            "{dialect:?} column copy must be built and hot: {counts:?}"
        );

        // 3. Steady state (copy built & hot): non-aggregate lookup MUST STILL pick `idx_w_k` and
        //    read exactly 100 rows (never 5,000).
        let hot_plan = explain_plan_text(&col, lookup_sql);
        assert!(
            hot_plan.contains("idx_w_k"),
            "{dialect:?} non-aggregate with hot copy lost idx_w_k: {hot_plan}"
        );
        assert_eq!(
            query_rows_read(&col, lookup_sql),
            100,
            "{dialect:?} non-aggregate with hot copy must read 100 rows, not 5,000"
        );
        assert_eq!(
            query_exact(&col, lookup_sql, &[]),
            query_exact(&row, lookup_sql, &[])
        );
    }
}

/// Cost-based `AccessMethodParams::ColumnarScan` lets BOTH SQLite and PostgreSQL pick columnar
/// granule scans for filtered range aggregates on a clustered `COLUMNAR` table once an exact copy
/// with real multi-granule zone maps exists, while keeping unbuilt-copy queries, point lookups,
/// and non-aggregate lookups on row/index seeks.
#[test]
fn columnar_scan_access_method_chosen_by_cost_on_pg_and_sqlite() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_type();
        let (_db_col, col) = open_versioned(dialect);
        let (_db_row, row) = open_versioned(dialect);

        let ddl = format!(
            "CREATE TABLE wide_col (id {int_ty} PRIMARY KEY, k {int_ty}, v {int_ty}, \
             c1 TEXT, c2 TEXT, c3 TEXT, c4 TEXT, c5 TEXT, c6 TEXT, c7 TEXT, c8 TEXT, c9 TEXT)"
        );
        col.execute(format!("{ddl} COLUMNAR")).unwrap();
        row.execute(&ddl).unwrap();

        // 50 contiguous zones of 100 rows each (k in 0..=49, 2% selectivity):
        // - Non-COLUMNAR `row` prefers `idx_wide_k` (100 seeks << 5,000 full 12-column row scan).
        // - `COLUMNAR` `col` starts on `idx_wide_k` before any copy exists; once the copy is built
        //   and refined to multiple granules, real zone-map summaries prove non-matching granules
        //   are skipped, so `ColumnarScan` beats non-covering `idx_wide_k` on BOTH SQLite and PG.
        let fill = "INSERT INTO wide_col SELECT value, (value - 1) / 100, value * 3, \
                    'aaaaaaaaaa', 'bbbbbbbbbb', 'cccccccccc', 'dddddddddd', 'eeeeeeeeee', \
                    'ffffffffff', 'gggggggggg', 'hhhhhhhhhh', 'iiiiiiiiii' \
                    FROM generate_series(1, 5000)";
        for c in [&col, &row] {
            c.execute(fill).unwrap();
            c.execute("CREATE INDEX idx_wide_k ON wide_col (k)")
                .unwrap();
            c.execute("ANALYZE").unwrap();
        }

        // Point lookup on PK must stay on row B-tree seek (no MorselAggregate).
        let point_sql = "SELECT v FROM wide_col WHERE id = 2500";
        assert!(
            !has_morsel_aggregate(&col, point_sql),
            "{dialect:?} {point_sql}"
        );
        assert_eq!(
            query_exact(&col, point_sql, &[]),
            query_exact(&row, point_sql, &[])
        );

        let wide_sql = "SELECT SUM(v), COUNT(*), MIN(v), MAX(v) FROM wide_col WHERE k = 37";
        let row_eqp = explain_plan_text(&row, wide_sql);
        assert!(
            row_eqp.contains("idx_wide_k"),
            "{dialect:?} row-table control should pick idx_wide_k: {row_eqp}"
        );
        // Before copy is built, selective aggregate uses `idx_wide_k` (no unbuilt-copy discount).
        assert!(
            explain_plan_text(&col, wide_sql).contains("idx_wide_k"),
            "{dialect:?} before copy exists, selective aggregate must pick idx_wide_k"
        );

        // Warm and refine the copy via whole-table & wide-range (50%) aggregates so real
        // multi-granule zone-map summaries exist on `k`.
        for _ in 0..3 {
            let _ = query_exact(&col, "SELECT SUM(v), COUNT(*) FROM wide_col", &[]).unwrap();
        }
        for _ in 0..3 {
            let _ = query_exact(
                &col,
                "SELECT SUM(v), COUNT(*) FROM wide_col WHERE k >= 25",
                &[],
            )
            .unwrap();
        }

        // Now with an exact copy & real zone maps, selective aggregate picks ColumnarScan cleanly.
        assert!(
            has_morsel_aggregate(&col, wide_sql),
            "{dialect:?} clustered COLUMNAR table with hot copy must pick ColumnarScan (MorselAggregate) over non-covering idx_wide_k"
        );
        let want = query_exact(&row, wide_sql, &[]);
        let before_counts = col.versioned_storage().unwrap().copy_counts();
        for _ in 0..4 {
            assert_eq!(
                query_exact(&col, wide_sql, &[]),
                want,
                "{dialect:?} wide range columnar cost-selected query mismatch"
            );
        }
        let after_counts = col.versioned_storage().unwrap().copy_counts();
        assert!(
            after_counts.copy > before_counts.copy,
            "{dialect:?} optimizer must execute wide_sql on columnar copy: before={before_counts:?}, after={after_counts:?}"
        );
        assert!(
            after_counts.skipped_granules > before_counts.skipped_granules,
            "{dialect:?} ColumnarScan must skip granules via real zone maps: before={before_counts:?}, after={after_counts:?}"
        );

        // Even with hot clustered copy, non-aggregate lookup and PK point lookup stay on seeks.
        let non_agg_sql = "SELECT id, v FROM wide_col WHERE k = 37";
        assert!(
            explain_plan_text(&col, non_agg_sql).contains("idx_wide_k"),
            "{dialect:?} non-aggregate lookup on clustered COLUMNAR must stay on idx_wide_k"
        );
        assert_eq!(query_rows_read(&col, non_agg_sql), 100);
        assert!(!has_morsel_aggregate(&col, point_sql));
        assert_eq!(query_rows_read(&col, point_sql), 1);
    }
}
