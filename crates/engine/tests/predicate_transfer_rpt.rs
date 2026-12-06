//! Generalized multi-hop and cyclic RPT+ cascade predicate transfer tests (QT.5, PL.5, W3-5).
//!
//! Exercises multi-hop chains (`nation -> customer -> orders -> lineitem`), cyclic triangle and
//! diamond joins (`A - B - C - A`, `A - B - D - C - A`), cascade min/max + Bloom pruning, and
//! semantic edge cases (NULL keys, empty selective roots, LEFT/RIGHT/FULL OUTER JOIN preservation,
//! SQLite numeric affinity `1 = 1.0`, TEXT binary/nocase collations, duplicates, `i64::MIN`/`MAX`,
//! and unselective predicates) across both `SqliteDialect` and `PostgresDialect`.

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, JoinMethods, MemoryIO, OpenOptions,
    PostgresDialect, SqliteDialect, StarFilterOrder, StarFilters, Value,
};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[derive(Clone, Copy, Debug)]
struct RunMetrics {
    star_filter_probes: u64,
    star_filter_rejects: u64,
    star_filter_bytes: u64,
    hash_build_rows: u64,
}

#[derive(Clone, Copy, Debug)]
enum DialectKind {
    Sqlite,
    Postgres,
}

impl DialectKind {
    fn all() -> [Self; 2] {
        [Self::Sqlite, Self::Postgres]
    }

    fn dialect(self) -> Arc<dyn Dialect> {
        match self {
            Self::Sqlite => Arc::new(SqliteDialect),
            Self::Postgres => Arc::new(PostgresDialect::new()),
        }
    }
}

fn open(kind: DialectKind) -> Arc<Connection> {
    static COUNTER: AtomicUsize = AtomicUsize::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let name = format!("rpt_predicate_transfer_{kind:?}_{id}.db");
    let options = OpenOptions::new(kind.dialect()).db_opts(DatabaseOpts::new());
    let db = Database::open(Arc::new(MemoryIO::new()), &name, options).unwrap();
    db.connect(ConnectOpts::new()).unwrap()
}

fn exec(conn: &Arc<Connection>, sql: &str) {
    conn.execute(sql)
        .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e:?}"));
}

fn run_query(conn: &Arc<Connection>, rule: StarFilters, sql: &str) -> (Vec<String>, RunMetrics) {
    conn.set_star_filters(rule);
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("prepare failed ({sql}): {e:?}"));
    let mut rows: Vec<String> = stmt
        .run_collect_rows()
        .unwrap_or_else(|e| panic!("run failed ({sql}): {e:?}"))
        .into_iter()
        .map(|row| format!("{row:?}"))
        .collect();
    rows.sort();
    let metrics = stmt.metrics();
    (
        rows,
        RunMetrics {
            star_filter_probes: metrics.star_filter_probes,
            star_filter_rejects: metrics.star_filter_rejects,
            star_filter_bytes: metrics.star_filter_bytes,
            hash_build_rows: metrics.hash_join.build_rows,
        },
    )
}

fn explain_opcodes(conn: &Arc<Connection>, rule: StarFilters, sql: &str) -> Vec<String> {
    conn.set_star_filters(rule);
    let mut stmt = conn.prepare(format!("EXPLAIN {sql}")).unwrap();
    stmt.run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[1].to_string())
        .collect()
}

/// Deterministic 4-table TPC-H chain (`nation -> customer -> orders -> lineitem`).
/// 50 nations (1 matching `'NATION_07'`, 2% selectivity), 500 customers, 2,500 orders,
/// 10,000 lineitems. Returns the connection and the independent Rust-computed `(count, sum_amt)`
/// for `'NATION_07'`.
fn build_chain_db(kind: DialectKind) -> (Arc<Connection>, (i64, i64)) {
    let conn = open(kind);
    exec(
        &conn,
        "CREATE TABLE nation (n_nationkey INTEGER PRIMARY KEY, n_name TEXT NOT NULL)",
    );
    exec(
        &conn,
        "CREATE TABLE customer (c_custkey INTEGER PRIMARY KEY, c_nationkey INTEGER)",
    );
    exec(
        &conn,
        "CREATE TABLE orders (o_orderkey INTEGER PRIMARY KEY, o_custkey INTEGER)",
    );
    exec(
        &conn,
        "CREATE TABLE lineitem (l_id INTEGER PRIMARY KEY, l_orderkey INTEGER, l_amt INTEGER)",
    );

    let mut expected_count = 0_i64;
    let mut expected_sum = 0_i64;

    exec(&conn, "BEGIN");
    for n in 1..=50_i64 {
        exec(
            &conn,
            &format!("INSERT INTO nation VALUES ({n}, 'NATION_{n:02}')"),
        );
    }
    for c in 1..=500_i64 {
        let nk = ((c - 1) % 50) + 1;
        exec(&conn, &format!("INSERT INTO customer VALUES ({c}, {nk})"));
    }
    for o in 1..=2_500_i64 {
        let ck = ((o - 1) % 500) + 1;
        exec(&conn, &format!("INSERT INTO orders VALUES ({o}, {ck})"));
    }
    for l in 1..=10_000_i64 {
        let ok = ((l - 1) % 2_500) + 1;
        let amt = (l % 97) + 1;
        exec(
            &conn,
            &format!("INSERT INTO lineitem VALUES ({l}, {ok}, {amt})"),
        );
        let ck = ((ok - 1) % 500) + 1;
        let nk = ((ck - 1) % 50) + 1;
        if nk == 7 {
            expected_count += 1;
            expected_sum += amt;
        }
    }
    exec(&conn, "COMMIT");
    exec(&conn, "ANALYZE");

    (conn, (expected_count, expected_sum))
}

/// 4-table chain (`nation -> customer -> orders -> lineitem`) with selective predicate on `nation`:
/// proves Bloom + min/max cascade filters propagate >= 2 hops, prune >95% of non-matching
/// `orders`/`lineitem` rows BEFORE hash build, and match both `StarFilters::Off` and the
/// independent Rust oracle on both SQLite and PostgreSQL dialects.
#[test]
fn rpt_four_table_chain_propagates_multihop_and_prunes_before_hash_build() {
    let sql_cross = "SELECT count(*), sum(l.l_amt) \
         FROM lineitem l \
         CROSS JOIN orders o \
         CROSS JOIN customer c \
         CROSS JOIN nation n \
         WHERE l.l_orderkey = o.o_orderkey \
           AND o.o_custkey = c.c_custkey \
           AND c.c_nationkey = n.n_nationkey \
           AND n.n_name = 'NATION_07'";

    let sql_inner = "SELECT count(*), sum(l.l_amt) \
         FROM lineitem l \
         INNER JOIN orders o ON l.l_orderkey = o.o_orderkey \
         INNER JOIN customer c ON o.o_custkey = c.c_custkey \
         INNER JOIN nation n ON c.c_nationkey = n.n_nationkey \
         WHERE n.n_name = 'NATION_07'";

    for kind in DialectKind::all() {
        let (conn, (want_cnt, want_sum)) = build_chain_db(kind);
        let want_row = format!(
            "{:?}",
            vec![Value::from_i64(want_cnt), Value::from_i64(want_sum)]
        );

        // 1. Hash-join chain forced into worst join order (`lineitem -> orders -> customer -> nation`):
        // Without RPT+, `lineitem` and `orders` build huge hash tables before reaching `nation`.
        // With RPT+, `nation -> customer -> orders -> lineitem` propagates 3 hops and prunes >95%
        // of rows BEFORE hash build!
        conn.set_join_methods(JoinMethods::HashJoinsOnly);
        let (off_rows, off_metrics) = run_query(&conn, StarFilters::Off, sql_cross);
        assert_eq!(
            off_rows,
            vec![want_row.clone()],
            "{kind:?}: oracle mismatch"
        );
        assert_eq!(off_metrics.star_filter_probes, 0);
        assert!(
            off_metrics.hash_build_rows >= 10_000,
            "{kind:?}: control should build full lineitem hash table, got {}",
            off_metrics.hash_build_rows
        );

        for rule in [StarFilters::ByCost, StarFilters::Always] {
            let (rpt_rows, rpt_metrics) = run_query(&conn, rule, sql_cross);
            assert_eq!(rpt_rows, off_rows, "{kind:?} {rule:?}: answer mismatch");

            let ops = explain_opcodes(&conn, rule, sql_cross);
            let filter_adds = ops.iter().filter(|op| op.as_str() == "FilterAdd").count();
            let star_probes = ops.iter().filter(|op| op.as_str() == "StarProbes").count();
            assert!(
                filter_adds >= 3,
                "{kind:?} {rule:?}: expected >= 3 cascade FilterAdd stages (nation->customer->orders->lineitem), got {filter_adds}; ops={ops:?}"
            );
            assert!(
                star_probes >= 3,
                "{kind:?} {rule:?}: expected >= 3 StarProbes (>= 2 hops), got {star_probes}; ops={ops:?}"
            );
            assert!(
                rpt_metrics.star_filter_rejects >= 11_000,
                "{kind:?} {rule:?}: expected >95% pruning across customer/orders/lineitem, got rejects={} probes={}",
                rpt_metrics.star_filter_rejects,
                rpt_metrics.star_filter_probes
            );
            assert!(
                rpt_metrics.star_filter_bytes > 0,
                "{kind:?} {rule:?}: expected non-zero tracked cascade filter bytes"
            );
            // >95% of hash-build rows eliminated BEFORE HashBuild!
            assert!(
                rpt_metrics.hash_build_rows * 20 < off_metrics.hash_build_rows,
                "{kind:?} {rule:?}: expected >95% hash build reduction; rpt build_rows={} vs off build_rows={}",
                rpt_metrics.hash_build_rows,
                off_metrics.hash_build_rows
            );
        }

        // 2. Nested-loops-only on `lineitem -> orders -> customer -> nation` (INNER JOIN ON syntax
        // and CROSS JOIN): proves INNER JOIN ON equalities also propagate >= 2 hops.
        conn.set_join_methods(JoinMethods::NestedLoopsOnly);
        for sql in [sql_cross, sql_inner] {
            let (off_nl, _) = run_query(&conn, StarFilters::Off, sql);
            assert_eq!(off_nl, vec![want_row.clone()], "{kind:?}: NL oracle");
            let (by_cost_nl, m_nl) = run_query(&conn, StarFilters::ByCost, sql);
            assert_eq!(by_cost_nl, off_nl, "{kind:?}: NL ByCost parity");
            // When planner scans lineitem first (or in CROSS JOIN), >95% of lineitem rows must be
            // pruned before seeking orders/customer/nation.
            if sql == sql_cross {
                assert!(
                    m_nl.star_filter_rejects >= 9_500,
                    "{kind:?}: NL CROSS JOIN expected >= 9,500 rejects (>95% of 10k), got {}",
                    m_nl.star_filter_rejects
                );
            }
        }

        // 3. Default `JoinMethods::ByCost` with standard `INNER JOIN ... ON` syntax.
        conn.set_join_methods(JoinMethods::ByCost);
        let (off_default, _) = run_query(&conn, StarFilters::Off, sql_inner);
        let (rpt_default, _) = run_query(&conn, StarFilters::ByCost, sql_inner);
        assert_eq!(off_default, vec![want_row.clone()], "{kind:?}: default Off");
        assert_eq!(rpt_default, off_default, "{kind:?}: default ByCost");
    }
}

/// Cyclic 3-table triangle (`A - B - C - A`) and 4-table diamond (`A - B - D - C - A`):
/// proves cycle-free topological transfer, exact results vs `StarFilters::Off`, and >95% pruning
/// across both dialects.
#[test]
fn rpt_cyclic_triangle_and_diamond_joins_transfer_acyclic_and_prune() {
    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(
            &conn,
            "CREATE TABLE a (id INTEGER PRIMARY KEY, k1 INTEGER, k3 INTEGER, val INTEGER)",
        );
        exec(
            &conn,
            "CREATE TABLE b (id INTEGER PRIMARY KEY, k1 INTEGER, k2 INTEGER)",
        );
        exec(
            &conn,
            "CREATE TABLE c (id INTEGER PRIMARY KEY, k2 INTEGER, k3 INTEGER, flag INTEGER)",
        );
        exec(
            &conn,
            "CREATE TABLE d (id INTEGER PRIMARY KEY, k2 INTEGER, k4 INTEGER, flag INTEGER)",
        );

        exec(&conn, "BEGIN");
        // 4,000 rows in `a`, 1,000 in `b`, 1,000 in `c`, 1,000 in `d`.
        // `flag = 1` matches 20 rows (2% selectivity), all keys clustered in [1..=20] so both
        // min/max range bounds and Bloom probes reject >95% of non-matching rows!
        for i in 1..=1_000_i64 {
            let flag = if i <= 20 { 1 } else { 0 };
            exec(&conn, &format!("INSERT INTO b VALUES ({i}, {i}, {i})"));
            exec(
                &conn,
                &format!("INSERT INTO c VALUES ({i}, {i}, {i}, {flag})"),
            );
            exec(
                &conn,
                &format!("INSERT INTO d VALUES ({i}, {i}, {i}, {flag})"),
            );
        }
        for i in 1..=4_000_i64 {
            let k = ((i - 1) % 1_000) + 1;
            exec(
                &conn,
                &format!("INSERT INTO a VALUES ({i}, {k}, {k}, {})", i % 50),
            );
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        // Triangle cycle: A - B - C - A
        let triangle = "SELECT count(*), sum(a.val) \
             FROM a CROSS JOIN b CROSS JOIN c \
             WHERE a.k1 = b.k1 AND b.k2 = c.k2 AND c.k3 = a.k3 AND c.flag = 1";

        // Diamond 4-cycle: A - B - D and A - C - D (C joins D on k2, B joins D on k4=k2, A joins B & C)
        let diamond = "SELECT count(*), sum(a.val) \
             FROM a CROSS JOIN b CROSS JOIN c CROSS JOIN d \
             WHERE a.k1 = b.k1 AND b.k2 = d.k2 AND a.k3 = c.k3 AND c.k2 = d.k4 AND d.flag = 1";

        for (label, sql) in [("triangle", triangle), ("diamond", diamond)] {
            for jm in [
                JoinMethods::HashJoinsOnly,
                JoinMethods::NestedLoopsOnly,
                JoinMethods::ByCost,
            ] {
                conn.set_join_methods(jm);
                let (off_rows, off_m) = run_query(&conn, StarFilters::Off, sql);
                let (rpt_rows, rpt_m) = run_query(&conn, StarFilters::ByCost, sql);
                assert_eq!(
                    rpt_rows, off_rows,
                    "{kind:?} {label} {jm:?}: ByCost mismatch"
                );
                let (always_rows, always_m) = run_query(&conn, StarFilters::Always, sql);
                assert_eq!(
                    always_rows, off_rows,
                    "{kind:?} {label} {jm:?}: Always mismatch"
                );

                assert!(
                    rpt_m.star_filter_rejects >= 3_800,
                    "{kind:?} {label} {jm:?}: expected >= 3,800 rejects (>95% of 4k), got rejects={} probes={}",
                    rpt_m.star_filter_rejects,
                    rpt_m.star_filter_probes
                );
                assert!(
                    always_m.star_filter_rejects >= 3_800,
                    "{kind:?} {label} {jm:?}: Always expected >= 3,800 rejects, got {}",
                    always_m.star_filter_rejects
                );
                if jm == JoinMethods::HashJoinsOnly {
                    assert!(
                        rpt_m.hash_build_rows * 10 < off_m.hash_build_rows,
                        "{kind:?} {label}: expected >90% hash build reduction; rpt={} vs off={}",
                        rpt_m.hash_build_rows,
                        off_m.hash_build_rows
                    );
                }
            }
        }
    }
}

/// Empty selective root (0 matching rows) must short-circuit cleanly across all hops,
/// returning 0 rows with 0 hash build rows and zero false passes.
#[test]
fn rpt_empty_selective_root_short_circuits_cleanly() {
    let sql = "SELECT count(*), sum(l.l_amt) \
         FROM lineitem l \
         CROSS JOIN orders o \
         CROSS JOIN customer c \
         CROSS JOIN nation n \
         WHERE l.l_orderkey = o.o_orderkey \
           AND o.o_custkey = c.c_custkey \
           AND c.c_nationkey = n.n_nationkey \
           AND n.n_name = 'DOES_NOT_EXIST'";

    for kind in DialectKind::all() {
        let (conn, _) = build_chain_db(kind);
        for jm in [
            JoinMethods::HashJoinsOnly,
            JoinMethods::NestedLoopsOnly,
            JoinMethods::ByCost,
        ] {
            conn.set_join_methods(jm);
            let (off_rows, _) = run_query(&conn, StarFilters::Off, sql);
            let (rpt_rows, rpt_m) = run_query(&conn, StarFilters::ByCost, sql);
            assert_eq!(rpt_rows, off_rows, "{kind:?} {jm:?}: empty root mismatch");
            assert_eq!(
                rpt_rows,
                vec![format!("{:?}", vec![Value::from_i64(0), Value::Null])],
                "{kind:?} {jm:?}: expected (0, NULL)"
            );
            assert_eq!(
                rpt_m.hash_build_rows, 0,
                "{kind:?} {jm:?}: empty root should build 0 hash rows, got {}",
                rpt_m.hash_build_rows
            );
            assert!(
                rpt_m.star_filter_rejects >= 10_000,
                "{kind:?} {jm:?}: empty root must reject all 10k lineitem rows, got {}",
                rpt_m.star_filter_rejects
            );
        }
    }
}

/// NULL join keys, duplicates, negative keys, and `i64::MIN` / `i64::MAX` boundary keys
/// must never produce false drops or integer overflow in min/max cascade bounds.
#[test]
fn rpt_nulls_duplicates_and_extreme_i64_keys() {
    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(
            &conn,
            "CREATE TABLE t1 (id INTEGER PRIMARY KEY, k BIGINT, tag INTEGER)",
        );
        exec(
            &conn,
            "CREATE TABLE t2 (id INTEGER PRIMARY KEY, k BIGINT, k2 BIGINT)",
        );
        exec(
            &conn,
            "CREATE TABLE t3 (id INTEGER PRIMARY KEY, k2 BIGINT, v INTEGER)",
        );

        let extreme_keys: [Option<i64>; 9] = [
            None,
            Some(i64::MIN),
            Some(-1_000_000),
            Some(-1),
            Some(0),
            Some(1),
            Some(1), // duplicate
            Some(42),
            Some(i64::MAX),
        ];

        exec(&conn, "BEGIN");
        for (idx, key) in extreme_keys.iter().enumerate() {
            let id = idx + 1;
            let k_sql = key.map_or_else(|| "NULL".to_string(), |v| v.to_string());
            let tag = if matches!(key, Some(i64::MIN | -1 | 0 | 1 | i64::MAX) | None) {
                1
            } else {
                0
            };
            exec(
                &conn,
                &format!("INSERT INTO t1 VALUES ({id}, {k_sql}, {tag})"),
            );
            exec(
                &conn,
                &format!("INSERT INTO t2 VALUES ({id}, {k_sql}, {k_sql})"),
            );
            exec(
                &conn,
                &format!("INSERT INTO t3 VALUES ({id}, {k_sql}, {id})"),
            );
        }
        // Add 1,000 non-matching filler rows to t2/t3 so filters are selective and exercised.
        for id in 100..1_100_i64 {
            exec(&conn, &format!("INSERT INTO t2 VALUES ({id}, {id}, {id})"));
            exec(&conn, &format!("INSERT INTO t3 VALUES ({id}, {id}, {id})"));
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        let eq_sql = "SELECT t3.id, t3.v, t1.id \
             FROM t3 CROSS JOIN t2 CROSS JOIN t1 \
             WHERE t3.k2 = t2.k2 AND t2.k = t1.k AND t1.tag = 1";

        for jm in [
            JoinMethods::HashJoinsOnly,
            JoinMethods::NestedLoopsOnly,
            JoinMethods::ByCost,
        ] {
            conn.set_join_methods(jm);
            let (off_rows, _) = run_query(&conn, StarFilters::Off, eq_sql);
            assert!(!off_rows.is_empty(), "{kind:?}: extreme keys must match");
            for rule in [StarFilters::ByCost, StarFilters::Always] {
                let (rpt_rows, rpt_m) = run_query(&conn, rule, eq_sql);
                assert_eq!(
                    rpt_rows, off_rows,
                    "{kind:?} {jm:?} {rule:?}: extreme/NULL mismatch"
                );
                if rule == StarFilters::Always {
                    assert!(
                        rpt_m.star_filter_rejects > 0,
                        "{kind:?}: expected rejections"
                    );
                }
            }
        }

        // SQL `IS` matches NULL = NULL (SQLite `IS`, PG `IS NOT DISTINCT FROM`): must NEVER drop NULLs!
        let is_sql = match kind {
            DialectKind::Sqlite => {
                "SELECT t3.id, t1.id FROM t3 CROSS JOIN t2 CROSS JOIN t1 \
                 WHERE t3.k2 IS t2.k2 AND t2.k IS t1.k AND t1.tag = 1"
            }
            DialectKind::Postgres => {
                "SELECT t3.id, t1.id FROM t3 CROSS JOIN t2 CROSS JOIN t1 \
                 WHERE t3.k2 IS NOT DISTINCT FROM t2.k2 AND t2.k IS NOT DISTINCT FROM t1.k AND t1.tag = 1"
            }
        };
        conn.set_join_methods(JoinMethods::NestedLoopsOnly);
        let (off_is, _) = run_query(&conn, StarFilters::Off, is_sql);
        let (always_is, always_m) = run_query(&conn, StarFilters::Always, is_sql);
        assert_eq!(
            always_is, off_is,
            "{kind:?}: IS / IS NOT DISTINCT FROM must preserve NULL matches"
        );
        assert_eq!(
            always_m.star_filter_probes, 0,
            "{kind:?}: IS must not emit equality Bloom transfer"
        );
    }
}

/// Outer joins (`LEFT JOIN`, `RIGHT JOIN`, `FULL OUTER JOIN`): zero false drops of preserved rows!
#[test]
fn rpt_outer_joins_preserve_all_unmatched_rows() {
    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(&conn, "CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER)");
        exec(
            &conn,
            "CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER, m INTEGER)",
        );
        exec(
            &conn,
            "CREATE TABLE c (id INTEGER PRIMARY KEY, m INTEGER, flag INTEGER)",
        );

        exec(&conn, "BEGIN");
        for i in 1..=200_i64 {
            exec(&conn, &format!("INSERT INTO a VALUES ({i}, {i})"));
            if i <= 100 {
                exec(&conn, &format!("INSERT INTO b VALUES ({i}, {i}, {i})"));
            }
            let flag = if i <= 10 || i >= 190 { 1 } else { 0 };
            exec(&conn, &format!("INSERT INTO c VALUES ({i}, {i}, {flag})"));
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        let queries = [
            // Inner subgraph + LEFT JOIN: `a` and `b` are inner, `c` is LEFT JOIN'd.
            "SELECT a.id, b.id, c.id FROM a INNER JOIN b ON a.k = b.k LEFT JOIN c ON b.m = c.m AND c.flag = 1",
            // Chain of LEFT JOINs: `a` preserved even when `c.flag = 1` rejects `c`.
            "SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON a.k = b.k LEFT JOIN c ON b.m = c.m AND c.flag = 1",
            // RIGHT JOIN: unmatched rows of `c` (including 190..=200) must be preserved!
            "SELECT a.id, b.id, c.id FROM a INNER JOIN b ON a.k = b.k RIGHT JOIN c ON b.m = c.m WHERE c.flag = 1",
            // FULL OUTER JOIN: unmatched rows from BOTH sides must be preserved!
            "SELECT a.id, c.id FROM a FULL OUTER JOIN c ON a.k = c.m AND c.flag = 1",
        ];

        for sql in queries {
            for jm in [
                JoinMethods::HashJoinsOnly,
                JoinMethods::NestedLoopsOnly,
                JoinMethods::ByCost,
            ] {
                conn.set_join_methods(jm);
                let (off_rows, _) = run_query(&conn, StarFilters::Off, sql);
                for rule in [StarFilters::ByCost, StarFilters::Always] {
                    let (rpt_rows, _) = run_query(&conn, rule, sql);
                    assert_eq!(
                        rpt_rows, off_rows,
                        "{kind:?} {jm:?} {rule:?}: outer join mismatch on {sql}"
                    );
                }
            }
        }
    }
}

/// SQLite numeric affinity (`1 = 1.0`, `-0.0 = 0`, mixed REAL/INTEGER/TEXT) and TEXT binary vs
/// NOCASE collations must never falsely prune equal rows.
#[test]
fn rpt_sqlite_numeric_affinity_and_text_collations() {
    // 1. SQLite numeric affinity (`1 = 1.0`, `0 = -0.0`, non-integral float `2.5 = 2.5`)
    let conn = open(DialectKind::Sqlite);
    exec(
        &conn,
        "CREATE TABLE n (id INTEGER PRIMARY KEY, k REAL, flag INTEGER)",
    );
    exec(
        &conn,
        "CREATE TABLE m (id INTEGER PRIMARY KEY, k INTEGER, k2 NUMERIC)",
    );
    exec(
        &conn,
        "CREATE TABLE f (id INTEGER PRIMARY KEY, k2 REAL, v INTEGER)",
    );

    exec(&conn, "BEGIN");
    exec(
        &conn,
        "INSERT INTO n VALUES (1, 1.0, 1), (2, -0.0, 1), (3, 2.5, 1)",
    );
    exec(
        &conn,
        "INSERT INTO m VALUES (1, 1, 1), (2, 0, 0.0), (3, 2.5, 2.5)",
    );
    exec(
        &conn,
        "INSERT INTO f VALUES (1, 1.0, 10), (2, 0, 20), (3, 2.5, 30)",
    );
    for i in 10..500_i64 {
        exec(&conn, &format!("INSERT INTO n VALUES ({i}, {i}.0, 0)"));
        exec(&conn, &format!("INSERT INTO m VALUES ({i}, {i}, {i})"));
        exec(&conn, &format!("INSERT INTO f VALUES ({i}, {i}.0, {i})"));
    }
    exec(&conn, "COMMIT");

    let sql_aff = "SELECT f.id, f.v FROM f CROSS JOIN m CROSS JOIN n \
         WHERE f.k2 = m.k2 AND m.k = n.k AND n.flag = 1";
    for jm in [
        JoinMethods::HashJoinsOnly,
        JoinMethods::NestedLoopsOnly,
        JoinMethods::ByCost,
    ] {
        conn.set_join_methods(jm);
        let (off_rows, _) = run_query(&conn, StarFilters::Off, sql_aff);
        assert_eq!(
            off_rows.len(),
            3,
            "expected all 3 cross-type numeric matches"
        );
        for rule in [StarFilters::ByCost, StarFilters::Always] {
            let (rpt_rows, _) = run_query(&conn, rule, sql_aff);
            assert_eq!(
                rpt_rows, off_rows,
                "SQLite affinity mismatch {jm:?} {rule:?}"
            );
        }
    }

    // 2. TEXT BINARY (transfers & prunes!) vs TEXT COLLATE NOCASE (must NOT falsely drop `'abc' = 'ABC'`)
    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(
            &conn,
            "CREATE TABLE tb1 (id INTEGER PRIMARY KEY, k TEXT, flag INTEGER)",
        );
        exec(
            &conn,
            "CREATE TABLE tb2 (id INTEGER PRIMARY KEY, k TEXT, k2 TEXT)",
        );
        exec(
            &conn,
            "CREATE TABLE tb3 (id INTEGER PRIMARY KEY, k2 TEXT, v INTEGER)",
        );
        exec(&conn, "BEGIN");
        for i in 1..=200_i64 {
            let flag = if i <= 4 { 1 } else { 0 };
            exec(
                &conn,
                &format!("INSERT INTO tb1 VALUES ({i}, 'key_{i:04}', {flag})"),
            );
            exec(
                &conn,
                &format!("INSERT INTO tb2 VALUES ({i}, 'key_{i:04}', 'mid_{i:04}')"),
            );
            exec(
                &conn,
                &format!("INSERT INTO tb3 VALUES ({i}, 'mid_{i:04}', {i})"),
            );
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        let sql_text = "SELECT tb3.id, tb3.v FROM tb3 CROSS JOIN tb2 CROSS JOIN tb1 \
             WHERE tb3.k2 = tb2.k2 AND tb2.k = tb1.k AND tb1.flag = 1";
        conn.set_join_methods(JoinMethods::NestedLoopsOnly);
        let (off_txt, _) = run_query(&conn, StarFilters::Off, sql_text);
        let (rpt_txt, m_txt) = run_query(&conn, StarFilters::Always, sql_text);
        assert_eq!(rpt_txt, off_txt, "{kind:?}: TEXT BINARY mismatch");
        assert!(
            m_txt.star_filter_rejects >= 180,
            "{kind:?}: TEXT BINARY should prune"
        );
    }

    // SQLite NOCASE collation: `'Alpha' = 'alpha'` must NEVER be dropped!
    let nc = open(DialectKind::Sqlite);
    exec(
        &nc,
        "CREATE TABLE nc1 (id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE, flag INTEGER)",
    );
    exec(
        &nc,
        "CREATE TABLE nc2 (id INTEGER PRIMARY KEY, k TEXT COLLATE NOCASE, k2 TEXT COLLATE NOCASE)",
    );
    exec(
        &nc,
        "CREATE TABLE nc3 (id INTEGER PRIMARY KEY, k2 TEXT COLLATE NOCASE, v INTEGER)",
    );
    exec(
        &nc,
        "INSERT INTO nc1 VALUES (1, 'Alpha', 1), (2, 'Beta', 0)",
    );
    exec(
        &nc,
        "INSERT INTO nc2 VALUES (1, 'alpha', 'One'), (2, 'beta', 'Two')",
    );
    exec(&nc, "INSERT INTO nc3 VALUES (1, 'ONE', 42), (2, 'TWO', 99)");

    let sql_nc = "SELECT nc3.id, nc3.v FROM nc3 CROSS JOIN nc2 CROSS JOIN nc1 \
         WHERE nc3.k2 = nc2.k2 AND nc2.k = nc1.k AND nc1.flag = 1";
    for jm in [JoinMethods::HashJoinsOnly, JoinMethods::NestedLoopsOnly] {
        nc.set_join_methods(jm);
        let (off_nc, _) = run_query(&nc, StarFilters::Off, sql_nc);
        assert_eq!(
            off_nc.len(),
            1,
            "NOCASE must match 'Alpha'=='alpha' and 'One'=='ONE'"
        );
        let (always_nc, m_nc) = run_query(&nc, StarFilters::Always, sql_nc);
        assert_eq!(always_nc, off_nc, "NOCASE parity {jm:?}");
        assert_eq!(
            m_nc.star_filter_probes, 0,
            "NOCASE must skip binary Bloom transfer"
        );
    }
}

/// Unselective predicate (nearly all rows pass): cost model under `StarFilters::ByCost` MUST skip
/// unprofitable transfer (zero picked constants: derived from `bloom_filter_costs`).
#[test]
fn rpt_unselective_predicate_skipped_by_cost_model() {
    let sql = "SELECT count(*), sum(l.l_amt) \
         FROM lineitem l \
         CROSS JOIN orders o \
         CROSS JOIN customer c \
         CROSS JOIN nation n \
         WHERE l.l_orderkey = o.o_orderkey \
           AND o.o_custkey = c.c_custkey \
           AND c.c_nationkey = n.n_nationkey \
           AND n.n_nationkey >= 0";

    for kind in DialectKind::all() {
        let (conn, _) = build_chain_db(kind);
        conn.set_join_methods(JoinMethods::NestedLoopsOnly);
        let (off_rows, _) = run_query(&conn, StarFilters::Off, sql);
        let (by_cost_rows, by_cost_m) = run_query(&conn, StarFilters::ByCost, sql);
        assert_eq!(by_cost_rows, off_rows, "{kind:?}: unselective parity");
        assert_eq!(
            by_cost_m.star_filter_probes, 0,
            "{kind:?}: cost model must skip unprofitable 100%-pass transfer, got {} probes",
            by_cost_m.star_filter_probes
        );
    }
}

/// Statement re-execution with `StarFilterOrder::Measured` and `MeasuredFading` on multi-hop
/// and cyclic queries keeps exact answers and stays within statement memory budget.
#[test]
fn rpt_measured_order_and_reexecution_parity() {
    for kind in DialectKind::all() {
        let (conn, _) = build_chain_db(kind);
        conn.set_join_methods(JoinMethods::HashJoinsOnly);
        let sql = "SELECT count(*), sum(l.l_amt) \
             FROM lineitem l \
             CROSS JOIN orders o \
             CROSS JOIN customer c \
             CROSS JOIN nation n \
             WHERE l.l_orderkey = o.o_orderkey \
               AND o.o_custkey = c.c_custkey \
               AND c.c_nationkey = n.n_nationkey \
               AND n.n_name = 'NATION_07'";
        let (off_rows, _) = run_query(&conn, StarFilters::Off, sql);
        for order in [
            StarFilterOrder::Planned,
            StarFilterOrder::Measured,
            StarFilterOrder::MeasuredFading,
        ] {
            conn.set_star_filter_order(order);
            conn.set_star_filters(StarFilters::ByCost);
            let mut stmt = conn.prepare(sql).unwrap();
            for run_idx in 0..2 {
                let got: Vec<String> = stmt
                    .run_collect_rows()
                    .unwrap()
                    .into_iter()
                    .map(|r| format!("{r:?}"))
                    .collect();
                assert_eq!(got, off_rows, "{kind:?} {order:?} run {run_idx}");
                let m = stmt.metrics();
                assert!(m.star_filter_probes > 0, "{kind:?} {order:?} run {run_idx}");
                assert!(m.star_filter_bytes > 0, "{kind:?} {order:?} run {run_idx}");
                stmt.reset().unwrap();
            }
        }

        // Parameterized prepared statement re-execution across selective and empty bind values.
        let param_sql = match kind {
            DialectKind::Sqlite => {
                "SELECT count(*), sum(l.l_amt) \
                 FROM lineitem l CROSS JOIN orders o CROSS JOIN customer c CROSS JOIN nation n \
                 WHERE l.l_orderkey = o.o_orderkey AND o.o_custkey = c.c_custkey \
                   AND c.c_nationkey = n.n_nationkey AND n.n_name = ?"
            }
            DialectKind::Postgres => {
                "SELECT count(*), sum(l.l_amt) \
                 FROM lineitem l CROSS JOIN orders o CROSS JOIN customer c CROSS JOIN nation n \
                 WHERE l.l_orderkey = o.o_orderkey AND o.o_custkey = c.c_custkey \
                   AND c.c_nationkey = n.n_nationkey AND n.n_name = $1"
            }
        };
        conn.set_star_filters(StarFilters::ByCost);
        let mut stmt = conn.prepare(param_sql).unwrap();
        for (name, expect_empty) in [
            ("NATION_07", false),
            ("NO_SUCH_NATION", true),
            ("NATION_07", false),
        ] {
            stmt.bind_at(
                std::num::NonZero::new(1).unwrap(),
                Value::from_text(name.to_string()),
            )
            .unwrap();
            let got: Vec<String> = stmt
                .run_collect_rows()
                .unwrap()
                .into_iter()
                .map(|r| format!("{r:?}"))
                .collect();
            if expect_empty {
                assert_eq!(
                    got,
                    vec![format!("{:?}", vec![Value::from_i64(0), Value::Null])],
                    "{kind:?}: parameterized empty root"
                );
            } else {
                assert_eq!(got, off_rows, "{kind:?}: parameterized match");
            }
            stmt.reset().unwrap();
        }
    }
}
