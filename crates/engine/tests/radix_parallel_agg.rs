//! SWARM-W4-A2 (`QT.6`, `CS.4`): Integration tests for:
//! 1. High-cardinality (100,000+ groups) single- and multi-column radix-partitioned parallel
//!    `GROUP BY` (`INT`, `REAL`, `TEXT`, `NULL`, mixed `INT`/`REAL`, earliest representative key)
//!    with non-vacuous `radix_combine_stats()` proof across > 1 worker.
//! 2. Lifted `Affinity::Real` parallel/columnar support (`COUNT`/`MIN`/`MAX`/`SUM`/`AVG`,
//!    `GROUP BY`, `>`/`<`/`=`/`BETWEEN` float/int predicates, `-0.0`/`0.0`, `NULL`, mixed cells)
//!    across SQLite (`RealSums::Exact` and `RealSums::Serial`) and PostgreSQL dialects.
//! 3. Morsel parallel bounded Top-N heaps (`ORDER BY ... LIMIT k [OFFSET m]`, `ASC`/`DESC`,
//!    `NULLS FIRST`/`NULLS LAST`, `REAL`, ties, `LIMIT 0`, large `OFFSET`, empty/1-row tables)
//!    with non-vacuous `top_n_stats()` and `morsel_body_rows()` proof.
//! 4. Tight `MemoryBudget` refusal on both high-cardinality `GROUP BY` and bounded Top-N with
//!    `0` leaked bytes (`budget.used() == 0`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::morsel::{
    execute_at, radix_combine_stats, Aggregate, Degree, MemoryBudget, MorselError, ParallelMode,
    ScanAggregate,
};
use amphora_engine::morsel_scan::{top_n_stats, TopNHeap};
use amphora_engine::{
    ConnectOpts, Connection, Database, MemoryIO, Numeric, PostgresDialect, RealSums, SqliteDialect,
    Value, IO,
};
use std::num::NonZeroUsize;
use std::sync::Arc;

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Clone)]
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

fn open_sqlite_pager() -> Arc<Connection> {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    db.connect(ConnectOpts::new()).unwrap()
}

fn open_sqlite_versioned() -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (db, conn)
}

fn open_pg_versioned() -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(PostgresDialect::new())).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (db, conn)
}

fn query_exact(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<ExactCell>> {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(row.get_values().map(ExactCell::from).collect());
        Ok(())
    })
    .unwrap();
    out
}

fn explains_morsel(conn: &Arc<Connection>, sql: &str) -> bool {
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

fn set_stated_cores(conn: &Arc<Connection>, cores: usize) {
    conn.set_parallel_mode(ParallelMode::On);
    conn.set_parallel_cores(NonZeroUsize::new(cores));
}

fn sorted_exact(rows: Vec<Vec<Value>>) -> Vec<Vec<ExactCell>> {
    let mut out: Vec<Vec<ExactCell>> = rows
        .iter()
        .map(|r| r.iter().map(ExactCell::from).collect())
        .collect();
    out.sort();
    out
}

#[test]
fn high_cardinality_100k_radix_parallel_group_by_single_and_multi_col() {
    // Part A: Direct ScanAggregate over 105,000+ distinct groups (130,000 rows) covering
    // single-column INT and multi-column (INT/REAL mixed, TEXT, NULL, -0.0/0.0, earliest key).
    let total_rows = 130_000usize;
    let distinct_groups = 105_000usize;
    let mut rows = Vec::with_capacity(total_rows);
    for i in 0..total_rows {
        let g = i % distinct_groups;
        // Alternate Integer vs Float representations for keys that repeat (g < 25_000):
        // first occurrence (i == g) is the canonical earliest representative key.
        let key_num = if g == 0 {
            Value::Null
        } else if g == 1 {
            // Earliest is -0.0, second is +0.0 -> earliest representative (-0.0) must win!
            if i == g {
                Value::from_f64(-0.0)
            } else {
                Value::from_f64(0.0)
            }
        } else if g == 2 {
            // Earliest is integer 1, second is real 1.0 -> earliest representative (Int(1)) must win!
            if i == g {
                Value::from_i64(1)
            } else {
                Value::from_f64(1.0)
            }
        } else if g == 3 {
            // Earliest is real 2.0, second is integer 2 -> earliest representative (Float(2.0)) must win!
            if i == g {
                Value::from_f64(2.0)
            } else {
                Value::from_i64(2)
            }
        } else if i >= distinct_groups && g.is_multiple_of(2) {
            Value::from_f64(g as f64)
        } else {
            Value::from_i64(g as i64)
        };
        let key_txt = if g.is_multiple_of(97) {
            Value::Null
        } else {
            Value::build_text(format!("k{:06}", g))
        };
        let metric = Value::from_f64((i % 100) as f64 * 0.25);
        rows.push(vec![key_num, key_txt, metric]);
    }

    let aggs = [
        Aggregate::CountStar,
        Aggregate::Sum(2),
        Aggregate::Min(2),
        Aggregate::Max(2),
    ];

    // Single-column 105,000-group test.
    let single_gb = [0usize];
    let single_pipe = ScanAggregate {
        rows: &rows,
        filter: &[],
        group_by: &single_gb,
        aggregates: &aggs,
        sums: RealSums::Exact,
    };
    let budget = MemoryBudget::new(usize::MAX);
    let (serial_single, _) = execute_at(&single_pipe, 0, Degree::Serial, None, &budget).unwrap();
    let expected_single = sorted_exact(single_pipe.finish_unordered(serial_single).unwrap());
    assert_eq!(expected_single.len(), distinct_groups);

    let before_stats = radix_combine_stats();
    for workers in [2usize, 4, 8] {
        let deg = Degree::Parallel {
            workers: NonZeroUsize::new(workers).unwrap(),
            morsel_rows: NonZeroUsize::new(4096).unwrap(),
        };
        let (par_partial, _) = execute_at(&single_pipe, 0, deg, None, &budget).unwrap();
        let actual = sorted_exact(single_pipe.finish_unordered(par_partial).unwrap());
        assert_eq!(
            actual, expected_single,
            "105k single-column radix GROUP BY mismatch at {workers} workers"
        );
    }
    let after_stats = radix_combine_stats();
    assert!(
        after_stats.parallel_combines >= before_stats.parallel_combines + 3,
        "expected non-vacuous parallel radix combines across 2/4/8 workers: before={before_stats:?} after={after_stats:?}"
    );
    assert!(
        after_stats.partitions_combined >= before_stats.partitions_combined + 12,
        "expected multiple disjoint radix partitions combined: before={before_stats:?} after={after_stats:?}"
    );
    assert!(
        after_stats.max_workers_seen >= 8,
        "expected max_workers_seen >= 8, got {after_stats:?}"
    );
    assert!(
        after_stats.l2_spills > before_stats.l2_spills,
        "expected 105k groups to spill Phase-1 L2 pre-agg into radix partitions: before={before_stats:?} after={after_stats:?}"
    );

    // Multi-column (numeric + text/NULL) 105,000-group test.
    let multi_gb = [0usize, 1usize];
    let multi_pipe = ScanAggregate {
        rows: &rows,
        filter: &[],
        group_by: &multi_gb,
        aggregates: &aggs,
        sums: RealSums::Exact,
    };
    let (serial_multi, _) = execute_at(&multi_pipe, 0, Degree::Serial, None, &budget).unwrap();
    let expected_multi = sorted_exact(multi_pipe.finish_unordered(serial_multi).unwrap());
    assert_eq!(expected_multi.len(), distinct_groups);

    let before_multi = radix_combine_stats();
    let (par_multi, _) = execute_at(
        &multi_pipe,
        0,
        Degree::Parallel {
            workers: NonZeroUsize::new(4).unwrap(),
            morsel_rows: NonZeroUsize::new(4096).unwrap(),
        },
        None,
        &budget,
    )
    .unwrap();
    let actual_multi = sorted_exact(multi_pipe.finish_unordered(par_multi).unwrap());
    let after_multi = radix_combine_stats();
    assert_eq!(
        actual_multi, expected_multi,
        "105k multi-column radix GROUP BY mismatch"
    );
    assert!(
        after_multi.parallel_combines > before_multi.parallel_combines,
        "multi-col 105k GROUP BY did not use parallel radix combine"
    );

    // Part B: End-to-end SQL 102,000-group single- and multi-column GROUP BY vs serial VDBE oracle.
    let conn = open_sqlite_pager();
    // Give the statement enough memory budget (64 MiB) to hold 102,000+ groups in parallel.
    conn.execute("PRAGMA cache_size = -65536").unwrap();
    conn.execute("CREATE TABLE hc (id INTEGER PRIMARY KEY, g1 INTEGER, g2 TEXT, v REAL)")
        .unwrap();
    conn.execute(
        "INSERT INTO hc SELECT value, \
         CASE WHEN value % 102000 = 0 THEN NULL ELSE value % 102000 END, \
         CASE WHEN value % 102000 = 1 THEN NULL ELSE 'g' || (value % 102000) END, \
         (value % 37) * 0.5 \
         FROM generate_series(1, 115000)",
    )
    .unwrap();
    conn.set_real_sums(RealSums::Exact);

    for sql in [
        "SELECT g1, COUNT(*), SUM(v), MIN(v), MAX(v) FROM hc GROUP BY g1 ORDER BY g1",
        "SELECT g1, g2, COUNT(*), SUM(v) FROM hc GROUP BY g1, g2 ORDER BY g1, g2",
    ] {
        conn.set_parallel_mode(ParallelMode::Off);
        let serial = query_exact(&conn, sql);
        assert_eq!(serial.len(), 102_000, "expected 102k groups for {sql}");

        set_stated_cores(&conn, 4);
        let before_body = conn.morsel_body_rows();
        let before_radix = radix_combine_stats();
        let parallel = query_exact(&conn, sql);
        let after_body = conn.morsel_body_rows();
        let after_radix = radix_combine_stats();

        assert_eq!(parallel, serial, "SQL 102k GROUP BY parity mismatch: {sql}");
        assert!(
            after_body > before_body,
            "SQL 102k GROUP BY did not run on morsels: {sql}"
        );
        assert!(
            after_radix.parallel_combines > before_radix.parallel_combines,
            "SQL 102k GROUP BY did not invoke parallel radix combine: before={before_radix:?} after={after_radix:?}"
        );
    }
}

#[test]
fn real_aggregates_group_by_and_predicates_run_parallel_and_columnar() {
    let (_db, conn) = open_sqlite_versioned();
    conn.execute("CREATE TABLE r_col (id INTEGER PRIMARY KEY, g REAL, v REAL, tag TEXT) COLUMNAR")
        .unwrap();
    // Second columnar table with purely numeric/NULL REAL values so columnar SUM(v)/AVG(v) also run on copy.
    conn.execute("CREATE TABLE r_num (id INTEGER PRIMARY KEY, g REAL, v REAL) COLUMNAR")
        .unwrap();

    let pager_conn = open_sqlite_pager();
    pager_conn
        .execute("CREATE TABLE r_col (id INTEGER PRIMARY KEY, g REAL, v REAL, tag TEXT)")
        .unwrap();
    pager_conn
        .execute("CREATE TABLE r_num (id INTEGER PRIMARY KEY, g REAL, v REAL)")
        .unwrap();

    let vals = [
        "NULL",
        "-0.0",
        "0.0",
        "1",
        "1.0",
        "-2.5",
        "2.5",
        "3.75",
        "10.25",
        "-100.5",
        "1e20",
        "'not_num'",
    ];
    let num_vals = [
        "NULL", "-0.0", "0.0", "1", "1.0", "-2.5", "2.5", "3.75", "10.25", "-100.5", "1e12",
    ];
    for c in [&conn, &pager_conn] {
        c.execute("BEGIN").unwrap();
        for i in 1..=3200usize {
            let g = vals[i % (vals.len() - 1)];
            let v = vals[(i * 7 + 3) % vals.len()];
            let tag = format!("k{}", i % 16);
            c.execute(format!(
                "INSERT INTO r_col(id, g, v, tag) VALUES ({i}, {g}, {v}, '{tag}')"
            ))
            .unwrap();
            let ng = num_vals[i % num_vals.len()];
            let nv = num_vals[(i * 5 + 1) % num_vals.len()];
            c.execute(format!(
                "INSERT INTO r_num(id, g, v) VALUES ({i}, {ng}, {nv})"
            ))
            .unwrap();
        }
        c.execute("COMMIT").unwrap();
    }

    // Warm BOTH tables with a full row-decoding aggregate (RowsKind::Full) so rent -> buy ->
    // rows_cost measurement completes before asserting copy_counts().copy > before.
    for _ in 0..3 {
        let _ = query_exact(&conn, "SELECT COUNT(g) FROM r_col");
        let _ = query_exact(&conn, "SELECT COUNT(g) FROM r_num");
    }

    let r_col_queries = [
        "SELECT COUNT(v), MIN(v), MAX(v) FROM r_col",
        "SELECT g, COUNT(*), COUNT(v), MIN(v), MAX(v) FROM r_col GROUP BY g ORDER BY g",
        "SELECT COUNT(*), MIN(v), MAX(v) FROM r_col WHERE v > 1.5",
        "SELECT COUNT(*), COUNT(v) FROM r_col WHERE v <= -0.0",
        "SELECT COUNT(*), MIN(v), MAX(v) FROM r_col WHERE v BETWEEN -2.5 AND 3.75",
        "SELECT COUNT(*) FROM r_col WHERE v = 1",
        "SELECT COUNT(*) FROM r_col WHERE g IS NULL",
        "SELECT g, COUNT(*), SUM(v), AVG(v) FROM r_col WHERE v >= -2.5 AND v <= 10.25 GROUP BY g ORDER BY g",
    ];

    let r_num_queries = [
        "SELECT COUNT(v), MIN(v), MAX(v), SUM(v), AVG(v) FROM r_num",
        "SELECT g, COUNT(*), COUNT(v), MIN(v), MAX(v), SUM(v), AVG(v) FROM r_num GROUP BY g ORDER BY g",
        "SELECT COUNT(*), SUM(v), AVG(v) FROM r_num WHERE v BETWEEN -2.5 AND 10.25",
    ];

    let storage = conn.versioned_storage().unwrap();
    for sums_mode in [RealSums::Exact, RealSums::Serial] {
        conn.set_real_sums(sums_mode);
        pager_conn.set_real_sums(sums_mode);

        for sql in r_col_queries {
            assert!(
                explains_morsel(&conn, sql),
                "expected MorselAggregate for REAL query: {sql}"
            );
            pager_conn.set_parallel_mode(ParallelMode::Off);
            let oracle = query_exact(&pager_conn, sql);

            // Pager parallel morsel parity (under RealSums::Exact all queries run in parallel;
            // under RealSums::Serial non-SUM/AVG queries still run in parallel, SUM/AVG match KBN).
            set_stated_cores(&pager_conn, 4);
            let before_body = pager_conn.morsel_body_rows();
            let par_rows = query_exact(&pager_conn, sql);
            let after_body = pager_conn.morsel_body_rows();
            assert_eq!(
                par_rows, oracle,
                "pager parallel mismatch ({sums_mode:?}) for: {sql}"
            );
            if matches!(sums_mode, RealSums::Exact)
                || (!sql.contains("SUM(v)") && !sql.contains("AVG(v)"))
            {
                assert!(
                    after_body > before_body,
                    "expected non-vacuous parallel execution ({sums_mode:?}) for: {sql}"
                );
            }

            // Columnar copy parity + non-vacuous copy proof (no Skip::Body!).
            let before_counts = storage.copy_counts();
            let col_rows = query_exact(&conn, sql);
            let after_counts = storage.copy_counts();
            assert_eq!(
                col_rows, oracle,
                "columnar mismatch ({sums_mode:?}) for: {sql}"
            );
            assert_eq!(
                after_counts.skipped_body, before_counts.skipped_body,
                "REAL query hit Skip::Body on columnar copy: {sql}"
            );
            if !sql.contains("SUM(v)") && !sql.contains("AVG(v)") {
                assert!(
                    after_counts.copy > before_counts.copy,
                    "columnar copy did not answer REAL query ({sums_mode:?}): {sql} (before={before_counts:?}, after={after_counts:?})"
                );
            }
        }

        for sql in r_num_queries {
            assert!(
                explains_morsel(&conn, sql),
                "expected MorselAggregate for numeric REAL query: {sql}"
            );
            pager_conn.set_parallel_mode(ParallelMode::Off);
            let oracle = query_exact(&pager_conn, sql);

            set_stated_cores(&pager_conn, 4);
            let par_rows = query_exact(&pager_conn, sql);
            assert_eq!(
                par_rows, oracle,
                "pager parallel mismatch ({sums_mode:?}) for: {sql}"
            );

            let before_counts = storage.copy_counts();
            let col_rows = query_exact(&conn, sql);
            let after_counts = storage.copy_counts();
            assert_eq!(
                col_rows, oracle,
                "columnar numeric REAL mismatch ({sums_mode:?}) for: {sql}"
            );
            assert!(
                after_counts.copy > before_counts.copy,
                "columnar copy did not answer numeric REAL SUM/AVG query ({sums_mode:?}): {sql}"
            );
        }
    }

    // PostgreSQL dialect parity on DOUBLE PRECISION with parallel morsels.
    let (_pg_db, pg) = open_pg_versioned();
    pg.execute("CREATE TABLE r_pg (id BIGINT PRIMARY KEY, g DOUBLE PRECISION, v DOUBLE PRECISION)")
        .unwrap();
    pg.execute("BEGIN").unwrap();
    for i in 1..=2400i64 {
        let g = (i % 13) as f64 * 0.5 - 3.0;
        let v = if i % 9 == 0 {
            "NULL".to_string()
        } else {
            format!("{}", (i % 41) as f64 * 0.25 - 5.0)
        };
        pg.execute(format!("INSERT INTO r_pg VALUES ({i}, {g}, {v})"))
            .unwrap();
    }
    pg.execute("COMMIT").unwrap();
    pg.set_real_sums(RealSums::Exact);
    for sql in [
        "SELECT COUNT(v), MIN(v), MAX(v), SUM(v), AVG(v) FROM r_pg WHERE v > -1.5",
        "SELECT g, COUNT(*), COUNT(v), MIN(v), MAX(v), SUM(v), AVG(v) FROM r_pg WHERE v BETWEEN -2.5 AND 3.5 GROUP BY g ORDER BY g",
    ] {
        pg.set_parallel_mode(ParallelMode::Off);
        let serial = query_exact(&pg, sql);
        set_stated_cores(&pg, 4);
        let before = pg.morsel_body_rows();
        let parallel = query_exact(&pg, sql);
        let after = pg.morsel_body_rows();
        assert_eq!(parallel, serial, "PG REAL parallel mismatch: {sql}");
        assert!(
            after > before,
            "PG REAL query did not execute in parallel: {sql}"
        );
    }
}

#[test]
fn parallel_top_n_order_by_limit_offset_nulls_and_ties_match_serial_oracle() {
    let conn = open_sqlite_pager();
    conn.execute("CREATE TABLE topn (id INTEGER PRIMARY KEY, a INTEGER, r REAL, s TEXT, pad TEXT)")
        .unwrap();
    let pad = "p".repeat(128);
    conn.execute(format!(
        "INSERT INTO topn SELECT value, \
         CASE WHEN value % 11 = 0 THEN NULL ELSE ((value * 37) % 50) - 25 END, \
         CASE WHEN value % 13 = 0 THEN NULL ELSE (((value * 19) % 80) - 40) * 0.25 END, \
         CASE WHEN value % 17 = 0 THEN NULL ELSE printf('t%02d', (value * 13) % 23) END, \
         '{pad}' \
         FROM generate_series(1, 12000)"
    ))
    .unwrap();

    // (sql, limit_plus_offset)
    let queries: [(&str, u64); 9] = [
        // Ties on `a` without `id` in ORDER BY (must break ties by rowid identically to serial VDBE).
        ("SELECT a, id, s FROM topn ORDER BY a LIMIT 25", 25),
        (
            "SELECT a, id, s FROM topn ORDER BY a DESC LIMIT 25 OFFSET 10",
            35,
        ),
        // Explicit NULLS FIRST / NULLS LAST in ASC and DESC.
        (
            "SELECT a, id FROM topn ORDER BY a ASC NULLS LAST LIMIT 30 OFFSET 5",
            35,
        ),
        (
            "SELECT a, id FROM topn ORDER BY a DESC NULLS FIRST LIMIT 30 OFFSET 5",
            35,
        ),
        ("SELECT a, id FROM topn ORDER BY a DESC NULLS LAST LIMIT 20", 20),
        (
            "SELECT a, id FROM topn ORDER BY a ASC NULLS FIRST LIMIT 20 OFFSET 15",
            35,
        ),
        // REAL ordering + NULLS + ties + filter.
        (
            "SELECT r, id, a FROM topn ORDER BY r ASC NULLS LAST, a DESC NULLS FIRST LIMIT 40 OFFSET 7",
            47,
        ),
        (
            "SELECT r, id FROM topn WHERE a IS NOT NULL ORDER BY r DESC NULLS LAST LIMIT 25 OFFSET 12",
            37,
        ),
        // Multi-column TEXT + INT + OFFSET past many rows.
        (
            "SELECT s, a, id FROM topn ORDER BY s ASC NULLS LAST, a DESC NULLS LAST LIMIT 35 OFFSET 50",
            85,
        ),
    ];

    let mut parallel_top_n_hits = 0u64;
    for (sql, bound) in queries {
        conn.set_parallel_mode(ParallelMode::Off);
        let serial = query_exact(&conn, sql);
        for cores in [2usize, 4, 8] {
            set_stated_cores(&conn, cores);
            let before_body = conn.morsel_body_rows();
            let before_top = top_n_stats();
            let parallel = query_exact(&conn, sql);
            let after_body = conn.morsel_body_rows();
            let after_top = top_n_stats();

            assert_eq!(
                parallel, serial,
                "Top-N mismatch for `{sql}` at {cores} cores"
            );
            assert!(
                after_body > before_body,
                "Top-N query `{sql}` at {cores} cores did not run on morsels"
            );
            assert!(
                after_top.rows_pruned > before_top.rows_pruned,
                "Top-N query `{sql}` at {cores} cores did not prune rows in O(1): before={before_top:?} after={after_top:?}"
            );
            let merged = after_top
                .candidates_merged
                .saturating_sub(before_top.candidates_merged);
            assert!(
                merged <= (cores as u64) * bound,
                "Top-N merged {merged} candidates, exceeding bounded workers*limit ({} * {bound}) for `{sql}`",
                cores
            );
            if after_top.parallel_runs > before_top.parallel_runs {
                parallel_top_n_hits += 1;
            }
        }
    }
    assert!(
        parallel_top_n_hits > 0,
        "expected non-vacuous parallel Top-N runs across >= 2 workers"
    );

    // Edge cases: LIMIT 0, OFFSET beyond table size, empty table, single-row table.
    conn.execute("CREATE TABLE topn_empty (id INTEGER PRIMARY KEY, a INTEGER)")
        .unwrap();
    conn.execute("CREATE TABLE topn_one (id INTEGER PRIMARY KEY, a INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO topn_one VALUES (1, 42)").unwrap();
    for sql in [
        "SELECT a, id FROM topn ORDER BY a LIMIT 0",
        "SELECT a, id FROM topn ORDER BY a LIMIT 10 OFFSET 20000",
        "SELECT a, id FROM topn_empty ORDER BY a LIMIT 10",
        "SELECT a, id FROM topn_one ORDER BY a LIMIT 10",
        "SELECT a, id FROM topn_one ORDER BY a LIMIT 10 OFFSET 1",
    ] {
        conn.set_parallel_mode(ParallelMode::Off);
        let serial = query_exact(&conn, sql);
        set_stated_cores(&conn, 4);
        let parallel = query_exact(&conn, sql);
        assert_eq!(parallel, serial, "Top-N edge case mismatch for `{sql}`");
    }
}

#[test]
fn tight_memory_budget_refusal_leaks_zero_bytes_group_by_and_top_n() {
    // Part A: High-cardinality GROUP BY refusal in Phase 1 (4 KiB) and mid-fill/combine (48 KiB)
    // across 1, 2, 4, and 8 workers must leak 0 bytes.
    let rows: Vec<Vec<Value>> = (0..5_000i64)
        .map(|i| {
            vec![
                Value::from_i64(i),
                Value::build_text(format!("group_key_payload_{i:06}")),
                Value::from_f64(i as f64 * 0.5),
            ]
        })
        .collect();
    let group_by = [0, 1];
    let aggregates = [Aggregate::CountStar, Aggregate::Sum(2)];
    let pipeline = ScanAggregate {
        rows: &rows,
        filter: &[],
        group_by: &group_by,
        aggregates: &aggregates,
        sums: RealSums::Exact,
    };

    for tight_limit in [4096usize, 49_152] {
        for workers in [1usize, 2, 4, 8] {
            let budget = MemoryBudget::new(tight_limit);
            let degree = if workers == 1 {
                Degree::Serial
            } else {
                Degree::Parallel {
                    workers: NonZeroUsize::new(workers).unwrap(),
                    morsel_rows: NonZeroUsize::new(64).unwrap(),
                }
            };
            let res = execute_at(&pipeline, 0, degree, None, &budget);
            assert!(
                matches!(res, Err(MorselError::MemoryBudget { .. })),
                "expected MemoryBudget refusal at limit={tight_limit}, workers={workers}, got: {res:?}"
            );
            assert_eq!(
                budget.used(),
                0,
                "GROUP BY MemoryBudget leaked {} bytes on refusal at limit={tight_limit}, workers={workers}",
                budget.used()
            );
        }
    }

    // Part B: Bounded TopNHeap tight MemoryBudget refusal + eviction refund + merge eviction refund.
    let keys = vec![(0usize, TopNHeap::binary_key(false))];

    // B1: Tight budget refuses insertion and refunds cleanly to 0 bytes across multi-worker heaps.
    for tight_limit in [0usize, 128, 1024] {
        let budget = MemoryBudget::new(tight_limit);
        let mut heaps: Vec<TopNHeap> = (0..4).map(|_| TopNHeap::new(50)).collect();
        let mut refused = false;
        'outer: for i in 0..200i64 {
            let row = vec![
                Value::from_i64(200 - i),
                Value::build_text(format!("payload_{i:06}_padding_for_charge")),
            ];
            let w = (i as usize) % heaps.len();
            if let Err(err) = heaps[w].offer(&keys, &row, (0, i as usize, 0), &budget) {
                assert!(
                    matches!(err, MorselError::MemoryBudget { .. }),
                    "unexpected TopNHeap error: {err:?}"
                );
                refused = true;
                break 'outer;
            }
        }
        assert!(
            refused,
            "expected TopNHeap MemoryBudget refusal at limit={tight_limit}"
        );
        for h in heaps {
            h.refund(&budget);
        }
        assert_eq!(
            budget.used(),
            0,
            "TopNHeap leaked {} bytes on refusal at limit={tight_limit}",
            budget.used()
        );
    }

    // B2: Evicting a larger payload for a smaller payload immediately refunds delta bytes, and
    // merge_all immediately refunds evicted worker candidates.
    let budget = MemoryBudget::new(1024 * 1024);
    let mut h1 = TopNHeap::new(2);
    let mut h2 = TopNHeap::new(2);
    let big = vec![Value::from_i64(100), Value::build_text("x".repeat(2048))];
    let big2 = vec![Value::from_i64(90), Value::build_text("y".repeat(2048))];
    let small = vec![Value::from_i64(1), Value::build_text("z")];
    h1.offer(&keys, &big, (0, 1, 0), &budget).unwrap();
    h1.offer(&keys, &big2, (0, 2, 0), &budget).unwrap();
    let used_before_evict = budget.used();
    assert!(used_before_evict >= 4096);
    // Replacing key=100 (2048-byte text) with key=1 (1-byte text) must refund ~2047 bytes immediately.
    h1.offer(&keys, &small, (0, 3, 0), &budget).unwrap();
    assert!(
        budget.used() + 2000 < used_before_evict,
        "TopNHeap eviction did not immediately refund bytes: before={used_before_evict} after={}",
        budget.used()
    );
    h2.offer(
        &keys,
        &[Value::from_i64(2), Value::build_text("a")],
        (0, 4, 0),
        &budget,
    )
    .unwrap();
    h2.offer(
        &keys,
        &[Value::from_i64(50), Value::build_text("w".repeat(1024))],
        (0, 5, 0),
        &budget,
    )
    .unwrap();
    let used_before_merge = budget.used();
    let merged = TopNHeap::merge_all(vec![h1, h2], &keys, 2, &budget).unwrap();
    assert!(
        budget.used() + 3000 < used_before_merge,
        "TopNHeap::merge_all did not immediately refund evicted worker candidates: before={used_before_merge} after={}",
        budget.used()
    );
    assert_eq!(merged.charged(), budget.used());
    merged.refund(&budget);
    assert_eq!(budget.used(), 0);

    // Part C: SQL end-to-end tight PRAGMA cache_size = 1 (4 KiB budget) on both high-card GROUP BY
    // and Top-N still produces exact results cleanly without panic/hang.
    let conn = open_sqlite_pager();
    conn.execute("CREATE TABLE tiny_b (id INTEGER PRIMARY KEY, k TEXT, v INTEGER)")
        .unwrap();
    conn.execute(
        "INSERT INTO tiny_b SELECT value, printf('long_payload_key_%06d_%s', value, 'aaaaaaaaaaaa'), value % 97 \
         FROM generate_series(1, 2000)",
    )
    .unwrap();
    conn.execute("PRAGMA cache_size = 1").unwrap();
    for sql in [
        "SELECT k, COUNT(*) FROM tiny_b GROUP BY k ORDER BY k LIMIT 20",
        "SELECT v, k, id FROM tiny_b ORDER BY v DESC, id ASC LIMIT 50 OFFSET 10",
    ] {
        conn.set_parallel_mode(ParallelMode::Off);
        let serial = query_exact(&conn, sql);
        set_stated_cores(&conn, 4);
        let parallel = query_exact(&conn, sql);
        assert_eq!(
            parallel, serial,
            "tight PRAGMA cache_size parity mismatch: {sql}"
        );
    }
}
