//! Diamond-Hardened `Lookup`/`Expand` + Free Join Lazy `COLT` multi-way WCOJ proof suite (W3-6A).
//!
//! Covers both `SqliteDialect` and `PostgresDialect`:
//! 1. Skewed-graph triangle count & row parity with `>= 20x` work reduction vs binary join.
//! 2. Skewed 4-cycle / cyclic n:m diamond & 6-edge 4-clique ($K_4$) AGM-bounded execution.
//! 3. Acyclic n:m diamond hoisted `HashLookup` before `HashExpand`.
//! 4. Adversarial SQL edge cases: NULL join & COLT keys, mixed INT/REAL (`10 == 10.0`,
//!    `0 == -0.0`, precision-boundary `i64`), `NOCASE` vs `BINARY` collations, multiset
//!    duplicate multiplicity, self-joins with residual predicates (`a.src < b.src AND b.src < c.src`),
//!    `GROUP BY` / `ORDER BY`, `LEFT JOIN` mixed with inner triangle, empty tables, and
//!    prepared-statement re-execution.
//! 5. Tight `statement_memory` budget spill fallback with zero leaks and exact parity.

use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, Dialect, JoinMethods, LimboError, MemoryIO,
    OpenOptions, PostgresDialect, SqliteDialect, Value,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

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
    let name = format!("diamond_colt_{kind:?}_{id}.db");
    let options = OpenOptions::new(kind.dialect()).db_opts(DatabaseOpts::new());
    let db = Database::open(Arc::new(MemoryIO::new()), &name, options).unwrap();
    db.connect(ConnectOpts::new()).unwrap()
}

fn exec(conn: &Arc<Connection>, sql: &str) {
    conn.execute(sql)
        .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e:?}"));
}

#[derive(Clone, Copy, Debug)]
struct WorkSnapshot {
    vm_steps: u64,
    build_rows: u64,
    spill_bytes: u64,
}

fn run_query(
    conn: &Arc<Connection>,
    jm: JoinMethods,
    sql: &str,
) -> (Vec<Vec<Value>>, WorkSnapshot) {
    conn.set_join_methods(jm);
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("prepare failed ({sql}): {e:?}"));
    let rows = stmt
        .run_collect_rows()
        .unwrap_or_else(|e| panic!("run failed ({sql}): {e:?}"));
    let m = stmt.metrics();
    (
        rows,
        WorkSnapshot {
            vm_steps: m.vm_steps,
            build_rows: m.hash_join.build_rows,
            spill_bytes: m.hash_join.spill_bytes_written,
        },
    )
}

fn sorted_rows(mut rows: Vec<Vec<Value>>) -> Vec<String> {
    let mut out: Vec<String> = rows.drain(..).map(|r| format!("{r:?}")).collect();
    out.sort();
    out
}

fn explain_opcodes(conn: &Arc<Connection>, jm: JoinMethods, sql: &str) -> Vec<String> {
    conn.set_join_methods(jm);
    let mut stmt = conn
        .prepare(format!("EXPLAIN {sql}"))
        .unwrap_or_else(|e| panic!("EXPLAIN failed ({sql}): {e:?}"));
    stmt.run_collect_rows()
        .unwrap()
        .into_iter()
        .map(|row| row[1].to_string())
        .collect()
}

/// Independent Rust triangle oracle over edge list `(src, dst, weight)`.
fn oracle_triangles(edges: &[(i64, i64, i64)]) -> (i64, i64, Vec<(i64, i64, i64)>) {
    let mut out_adj: HashMap<i64, Vec<(i64, i64)>> = HashMap::new();
    for &(s, d, w) in edges {
        out_adj.entry(s).or_default().push((d, w));
    }
    let mut count = 0_i64;
    let mut sum_w = 0_i64;
    let mut triples = Vec::new();
    for &(u, v, w1) in edges {
        if let Some(vs) = out_adj.get(&v) {
            for &(x, w2) in vs {
                if let Some(xs) = out_adj.get(&x) {
                    for &(back, w3) in xs {
                        if back == u {
                            count += 1;
                            sum_w += w1 + w2 + w3;
                            triples.push((u, v, x));
                        }
                    }
                }
            }
        }
    }
    triples.sort_unstable();
    (count, sum_w, triples)
}

/// 1. Skewed star-plus-clique + dual-hub bipartite triangle join:
///    - Hub 0 has 400 in-edges + 400 out-edges = 160,000 binary wedges with 0 triangles.
///    - Connected hubs (50 -> 51): 300 edges from 51 + 300 edges into 50 sharing only 5 vertices
///      (90,000 binary wedges -> 5 triangles, exercising Lazy COLT sub-index intersection!).
///    - 6-vertex directed clique (1..=6): 6 * 5 * 4 = 120 directed triangles.
///
///    Asserts 100% exact count, sum, and ordered row parity vs both independent Rust oracle
///    and forced binary join, proves non-vacuous `HashLookup`/`HashColtIntersect`/`HashColtNext`,
///    and proves `>= 20x` intermediate work reduction!
#[test]
fn diamond_colt_skewed_triangle_parity_and_work_reduction() {
    let mut edges: Vec<(i64, i64, i64)> = Vec::new();
    // Star hub 0: 400 incoming + 400 outgoing (160,000 dead wedges).
    for i in 1_001..=1_400_i64 {
        edges.push((i, 0, i % 13));
    }
    for i in 2_001..=2_400_i64 {
        edges.push((0, i, i % 17));
    }
    // Dual-hub pair (50 -> 51): 300 outgoing from 51 & 300 incoming to 50 overlapping on 5 nodes.
    edges.push((50, 51, 7));
    for v in 3_001..=3_300_i64 {
        edges.push((51, v, v % 11));
    }
    for v in 3_296..=3_595_i64 {
        edges.push((v, 50, v % 19));
    }
    // 6-vertex directed clique (120 directed triangles).
    for u in 1..=6_i64 {
        for v in 1..=6_i64 {
            if u != v {
                edges.push((u, v, u * 10 + v));
            }
        }
    }

    let (want_cnt, want_sum, want_triples) = oracle_triangles(&edges);
    assert_eq!(
        want_cnt, 135,
        "expected 120 clique + 15 (5 x 3 rotations) dual-hub triangles"
    );

    let count_sql = "SELECT count(*), sum(a.w + b.w + c.w) \
         FROM e a \
         JOIN e b ON a.dst = b.src \
         JOIN e c ON b.dst = c.src AND c.dst = a.src";

    let rows_sql = "SELECT a.src, b.src, c.src \
         FROM e a \
         JOIN e b ON a.dst = b.src \
         JOIN e c ON b.dst = c.src AND c.dst = a.src \
         ORDER BY a.src, b.src, c.src";

    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(
            &conn,
            "CREATE TABLE e (src INTEGER, dst INTEGER, w INTEGER)",
        );
        exec(&conn, "BEGIN");
        for &(s, d, w) in &edges {
            exec(&conn, &format!("INSERT INTO e VALUES ({s}, {d}, {w})"));
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        // Forced binary baseline (MergeJoinsOnly runs standard binary materialized hash/merge tree).
        let (bin_rows, bin_work) = run_query(&conn, JoinMethods::MergeJoinsOnly, count_sql);
        assert_eq!(
            bin_rows,
            vec![vec![Value::from_i64(want_cnt), Value::from_i64(want_sum)]],
            "{kind:?}: binary baseline oracle mismatch"
        );
        assert!(
            bin_work.build_rows >= 150_000 || bin_work.vm_steps >= 500_000,
            "{kind:?}: binary baseline should experience wedge blow-up, got {bin_work:?}"
        );

        // Assert Diamond/COLT opcodes and work reduction deterministically under HashJoinsOnly
        // (independent of host-load wall-clock CostModelParams calibration), while verifying full
        // exact-row parity under BOTH HashJoinsOnly and ByCost.
        let ops = explain_opcodes(&conn, JoinMethods::HashJoinsOnly, count_sql);
        assert!(
            ops.iter().any(|op| op == "HashLookup"),
            "{kind:?}: expected HashLookup in EXPLAIN, got {ops:?}"
        );
        assert!(
            ops.iter().any(|op| op == "HashColtIntersect"),
            "{kind:?}: expected HashColtIntersect in EXPLAIN, got {ops:?}"
        );
        assert!(
            ops.iter().any(|op| op == "HashColtNext"),
            "{kind:?}: expected HashColtNext in EXPLAIN, got {ops:?}"
        );

        let (colt_rows, colt_work) = run_query(&conn, JoinMethods::HashJoinsOnly, count_sql);
        assert_eq!(
            colt_rows, bin_rows,
            "{kind:?} HashJoinsOnly: triangle count/sum parity mismatch"
        );
        // Prove >= 20x reduction in VDBE work and linear-only hash build size (2 * |E|,
        // avoiding the 160,000-row binary wedge blow-up).
        eprintln!(
            "[diamond_colt][triangle][{kind:?}][HashJoinsOnly] colt_steps={} bin_steps={} ratio={:.1}x colt_build_rows={}",
            colt_work.vm_steps,
            bin_work.vm_steps,
            bin_work.vm_steps as f64 / colt_work.vm_steps.max(1) as f64,
            colt_work.build_rows,
        );
        assert!(
            colt_work.vm_steps * 20 <= bin_work.vm_steps,
            "{kind:?}: expected >=20x vm_steps reduction; colt={colt_work:?} vs binary={bin_work:?}"
        );
        assert_eq!(
            colt_work.build_rows,
            (edges.len() * 2) as u64,
            "{kind:?}: expected strictly linear 2*|E| build rows; colt={colt_work:?}"
        );
        assert!(
            colt_work.build_rows * 20 <= 160_000,
            "{kind:?}: expected >=20x build_rows below 160k binary wedges; colt={colt_work:?}"
        );

        let want_triple_rows: Vec<Vec<Value>> = want_triples
            .iter()
            .map(|&(u, v, x)| vec![Value::from_i64(u), Value::from_i64(v), Value::from_i64(x)])
            .collect();
        for jm in [JoinMethods::HashJoinsOnly, JoinMethods::ByCost] {
            let (rows_jm, _) = run_query(&conn, jm, count_sql);
            assert_eq!(
                rows_jm, bin_rows,
                "{kind:?} {jm:?}: triangle count/sum parity mismatch"
            );
            let (got_triples, _) = run_query(&conn, jm, rows_sql);
            assert_eq!(
                got_triples, want_triple_rows,
                "{kind:?} {jm:?}: ordered triangle rows mismatch"
            );
        }
    }
}

/// 2A. Skewed 4-cycle / cyclic n:m diamond (`A ⋈ B ⋈ C ⋈ D`):
///     `a.k1 = b.k1 AND b.k2 = c.k2 AND c.k3 = d.k3 AND d.k4 = a.k4` with a semijoin-consistent
///     symmetric dual-hub construction so RPT+ prunes 0 rows and every binary join order hits a
///     160,000-row hub wedge (`k2 = 0` or `k4 = 0`), while `HashColtIntersect(c, d)` picks the
///     1-row bucket as driver and probes the 400-row bucket's Lazy COLT sub-index in O(1).
#[test]
fn diamond_colt_four_cycle_diamond_parity_and_work_reduction() {
    let mut a_rows: Vec<(i64, i64, i64)> = Vec::new();
    let mut b_rows: Vec<(i64, i64, i64)> = Vec::new();
    let mut c_rows: Vec<(i64, i64, i64)> = Vec::new();
    let mut d_rows: Vec<(i64, i64, i64)> = Vec::new();

    // Semijoin-consistent dual-hub 4-cycle (400 x 400 = 160,000 dead wedges on BOTH k2=0 & k4=0):
    // - Half 1: a=(i, 0), b=(i, 10000+i), c=(10000+i, 50000+i), d=(60000+i, 0)
    // - Half 2: a=(20000+i, 30000+i), b=(20000+i, 0), c=(0, 60000+i), d=(50000+i, 30000+i)
    // Every single join key set matches 100% across neighbors (0 rows pruned by RPT+) and forms
    // 0 false 4-cycles, yet every left-deep binary order explodes on k2=0 or k4=0.
    for i in 1..=400_i64 {
        a_rows.push((i, 0, i % 7));
        b_rows.push((i, 10_000 + i, i % 5));
        c_rows.push((10_000 + i, 50_000 + i, i % 3));
        d_rows.push((60_000 + i, 0, i % 11));

        a_rows.push((20_000 + i, 30_000 + i, i % 7));
        b_rows.push((20_000 + i, 0, i % 5));
        c_rows.push((0, 60_000 + i, i % 3));
        d_rows.push((50_000 + i, 30_000 + i, i % 11));
    }
    // Small 4-cycle core: 10 matching cycles with n:m fanout (2 rows per key in c & d so
    // HashColtIntersect(c, d) exercises n:m multiplicity in both arms while 1:1 edge a-b expands first).
    for k in 100_001..=100_010_i64 {
        a_rows.push((k, k, k % 13));
        b_rows.push((k, k + 100, 2));
        c_rows.push((k + 100, k + 200, 4));
        c_rows.push((k + 100, k + 200, 5));
        d_rows.push((k + 200, k, 6));
        d_rows.push((k + 200, k, 7));
    }

    // Independent Rust hash-indexed oracle.
    let mut b_by_k1: HashMap<i64, Vec<(i64, i64)>> = HashMap::new();
    for &(k1, k2, v) in &b_rows {
        b_by_k1.entry(k1).or_default().push((k2, v));
    }
    let mut c_by_k2: HashMap<i64, Vec<(i64, i64)>> = HashMap::new();
    for &(k2, k3, v) in &c_rows {
        c_by_k2.entry(k2).or_default().push((k3, v));
    }
    let mut d_by_k3_k4: HashMap<(i64, i64), Vec<i64>> = HashMap::new();
    for &(k3, k4, v) in &d_rows {
        d_by_k3_k4.entry((k3, k4)).or_default().push(v);
    }
    let mut want_cnt = 0_i64;
    let mut want_sum = 0_i64;
    for &(ak1, ak4, av) in &a_rows {
        if let Some(bs) = b_by_k1.get(&ak1) {
            for &(bk2, bv) in bs {
                if let Some(cs) = c_by_k2.get(&bk2) {
                    for &(ck3, cv) in cs {
                        if let Some(dvs) = d_by_k3_k4.get(&(ck3, ak4)) {
                            for &dv in dvs {
                                want_cnt += 1;
                                want_sum += av + bv + cv + dv;
                            }
                        }
                    }
                }
            }
        }
    }
    assert_eq!(want_cnt, 40, "expected 10 * 2 * 2 = 40 diamond matches");

    let sql = "SELECT count(*), sum(a.v + b.v + c.v + d.v) \
         FROM a \
         JOIN b ON a.k1 = b.k1 \
         JOIN c ON b.k2 = c.k2 \
         JOIN d ON c.k3 = d.k3 AND d.k4 = a.k4";

    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(&conn, "CREATE TABLE a (k1 INTEGER, k4 INTEGER, v INTEGER)");
        exec(&conn, "CREATE TABLE b (k1 INTEGER, k2 INTEGER, v INTEGER)");
        exec(&conn, "CREATE TABLE c (k2 INTEGER, k3 INTEGER, v INTEGER)");
        exec(&conn, "CREATE TABLE d (k3 INTEGER, k4 INTEGER, v INTEGER)");
        exec(&conn, "BEGIN");
        for &(k1, k4, v) in &a_rows {
            exec(&conn, &format!("INSERT INTO a VALUES ({k1}, {k4}, {v})"));
        }
        for &(k1, k2, v) in &b_rows {
            exec(&conn, &format!("INSERT INTO b VALUES ({k1}, {k2}, {v})"));
        }
        for &(k2, k3, v) in &c_rows {
            exec(&conn, &format!("INSERT INTO c VALUES ({k2}, {k3}, {v})"));
        }
        for &(k3, k4, v) in &d_rows {
            exec(&conn, &format!("INSERT INTO d VALUES ({k3}, {k4}, {v})"));
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        let (bin_rows, bin_work) = run_query(&conn, JoinMethods::MergeJoinsOnly, sql);
        assert_eq!(
            bin_rows,
            vec![vec![Value::from_i64(want_cnt), Value::from_i64(want_sum)]],
            "{kind:?}: 4-cycle binary baseline mismatch"
        );

        // Assert Diamond/COLT opcodes and work reduction deterministically under HashJoinsOnly
        // (ByCost depends on wall-clock-calibrated CostModelParams which can pick autoindexes under
        // CPU load), while verifying exact row parity under BOTH HashJoinsOnly and ByCost.
        let ops = explain_opcodes(&conn, JoinMethods::HashJoinsOnly, sql);
        assert!(
            ops.iter().any(|op| op == "HashLookup")
                && ops.iter().any(|op| op == "HashExpand")
                && ops.iter().any(|op| op == "HashColtIntersect")
                && ops.iter().any(|op| op == "HashColtNext"),
            "{kind:?}: expected Lookup+Expand+ColtIntersect+ColtNext in 4-cycle EXPLAIN, got {ops:?}"
        );

        let (colt_rows, colt_work) = run_query(&conn, JoinMethods::HashJoinsOnly, sql);
        eprintln!(
            "[diamond_colt][4-cycle][{kind:?}][HashJoinsOnly] colt_steps={} bin_steps={} ratio={:.1}x colt_build={} bin_build={}",
            colt_work.vm_steps,
            bin_work.vm_steps,
            bin_work.vm_steps as f64 / colt_work.vm_steps.max(1) as f64,
            colt_work.build_rows,
            bin_work.build_rows,
        );
        assert_eq!(
            colt_rows, bin_rows,
            "{kind:?} HashJoinsOnly: 4-cycle parity mismatch"
        );
        assert!(
            colt_work.vm_steps * 20 <= bin_work.vm_steps,
            "{kind:?}: expected >=20x vm_steps reduction on 4-cycle; colt={colt_work:?} vs binary={bin_work:?}"
        );

        let (by_cost_rows, _) = run_query(&conn, JoinMethods::ByCost, sql);
        assert_eq!(
            by_cost_rows, bin_rows,
            "{kind:?} ByCost: 4-cycle parity mismatch"
        );
    }
}

/// 2B. 6-edge 4-clique ($K_4$) on a skewed star-plus-clique graph:
///     Verifies 2-stage multi-way Lazy `COLT` (2-way on $v_2$, 3-way on $v_3$) with 4 hoisted
///     `HashLookup`s and exact parity against independent Rust oracle + binary join.
#[test]
fn diamond_colt_four_clique_multiway_colt_and_parity() {
    let mut edges: Vec<(i64, i64)> = Vec::new();
    // Skewed star around hub 0: 150 in + 150 out (22,500 dead wedges).
    for i in 100..250_i64 {
        edges.push((i, 0));
    }
    for i in 300..450_i64 {
        edges.push((0, i));
    }
    // 5-vertex directed clique (1..=5): 5 * 4 * 3 * 2 = 120 ordered 4-cliques!
    for u in 1..=5_i64 {
        for v in 1..=5_i64 {
            if u != v {
                edges.push((u, v));
            }
        }
    }

    let sql = "SELECT count(*) \
         FROM e ab \
         JOIN e bc ON ab.dst = bc.src \
         JOIN e ac ON ab.src = ac.src AND bc.dst = ac.dst \
         JOIN e cd ON bc.dst = cd.src \
         JOIN e da ON cd.dst = da.src AND da.dst = ab.src \
         JOIN e bd ON ab.dst = bd.src AND cd.dst = bd.dst";

    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(&conn, "CREATE TABLE e (src INTEGER, dst INTEGER)");
        exec(&conn, "BEGIN");
        for &(s, d) in &edges {
            exec(&conn, &format!("INSERT INTO e VALUES ({s}, {d})"));
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        let (bin_rows, bin_work) = run_query(&conn, JoinMethods::MergeJoinsOnly, sql);
        assert_eq!(bin_rows, vec![vec![Value::from_i64(120)]]);

        let ops = explain_opcodes(&conn, JoinMethods::HashJoinsOnly, sql);
        let colt_count = ops
            .iter()
            .filter(|op| op.as_str() == "HashColtIntersect")
            .count();
        assert!(
            colt_count >= 2,
            "{kind:?}: expected >=2 HashColtIntersect stages for K4, got {colt_count}; ops={ops:?}"
        );
        let (colt_rows, colt_work) = run_query(&conn, JoinMethods::HashJoinsOnly, sql);
        eprintln!(
            "[diamond_colt][4-clique][{kind:?}][HashJoinsOnly] colt_steps={} bin_steps={} ratio={:.1}x",
            colt_work.vm_steps,
            bin_work.vm_steps,
            bin_work.vm_steps as f64 / colt_work.vm_steps.max(1) as f64,
        );
        assert_eq!(
            colt_rows, bin_rows,
            "{kind:?} HashJoinsOnly: K4 parity mismatch"
        );
        assert!(
            colt_work.vm_steps * 20 <= bin_work.vm_steps,
            "{kind:?}: expected >=20x vm_steps reduction on K4; colt={colt_work:?} vs binary={bin_work:?}"
        );
        let (by_cost_rows, _) = run_query(&conn, JoinMethods::ByCost, sql);
        assert_eq!(
            by_cost_rows, bin_rows,
            "{kind:?} ByCost: K4 parity mismatch"
        );
    }
}

/// 3. Acyclic n:m diamond / multi-branch join (`a ⋈ b ⋈ c`):
///    Symmetric dual-hub over disjoint halves of `a`: Half 1 hits 400 x 400 = 160,000 `a ⋈ b`
///    wedges while missing `c`; Half 2 hits 400 x 400 = 160,000 `a ⋈ c` wedges while missing `b`.
///    Every binary join order hits 160,000 wedges, whereas hoisted `HashLookup(b)` + `HashLookup(c)`
///    reject both dead halves in O(1) BEFORE any `HashExpand` runs!
#[test]
fn diamond_colt_acyclic_nm_diamond_defers_expand_until_lookups_pass() {
    let sql = "SELECT count(*), sum(a.v + b.v + c.v) \
         FROM a \
         JOIN b ON a.k1 = b.k1 \
         JOIN c ON a.k2 = c.k2";

    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(&conn, "CREATE TABLE a (k1 INTEGER, k2 INTEGER, v INTEGER)");
        exec(&conn, "CREATE TABLE b (k1 INTEGER, v INTEGER)");
        exec(&conn, "CREATE TABLE c (k2 INTEGER, v INTEGER)");
        exec(&conn, "BEGIN");
        // Half 1: k1=0 explodes against b (400 x 400) but k2 misses c.
        // Half 2: k2=0 explodes against c (400 x 400) but k1 misses b.
        // Pad b & c with equal distinct-key counts so all 3 tables have symmetric sizes & NDVs.
        for i in 1..=400_i64 {
            exec(
                &conn,
                &format!("INSERT INTO a VALUES (0, {}, 1)", 10_000 + i),
            );
            exec(
                &conn,
                &format!("INSERT INTO a VALUES ({}, 0, 1)", 20_000 + i),
            );
            exec(&conn, "INSERT INTO b VALUES (0, 1)");
            exec(&conn, &format!("INSERT INTO b VALUES ({}, 1)", 30_000 + i));
            exec(&conn, "INSERT INTO c VALUES (0, 1)");
            exec(&conn, &format!("INSERT INTO c VALUES ({}, 1)", 40_000 + i));
        }
        // Matching core: 4 keys, each x 2 in b x 2 in c = 16 matches.
        for k in 1..=4_i64 {
            exec(&conn, &format!("INSERT INTO a VALUES ({k}, {k}, {k})"));
            exec(&conn, &format!("INSERT INTO b VALUES ({k}, 1)"));
            exec(&conn, &format!("INSERT INTO b VALUES ({k}, 1)"));
            exec(&conn, &format!("INSERT INTO c VALUES ({k}, 10)"));
            exec(&conn, &format!("INSERT INTO c VALUES ({k}, 10)"));
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        // Independent oracle: 4 matching a rows (v = 1+2+3+4 = 10), each x 2 b rows (v=1) x 2 c rows (v=10).
        // Total rows = 16; sum = 4*(1+2+3+4) + 16*(1+10) = 40 + 176 = 216.
        let expected = vec![vec![Value::from_i64(16), Value::from_i64(216)]];

        let (bin_rows, bin_work) = run_query(&conn, JoinMethods::MergeJoinsOnly, sql);
        assert_eq!(
            bin_rows, expected,
            "{kind:?}: acyclic diamond oracle mismatch"
        );

        let ops = explain_opcodes(&conn, JoinMethods::HashJoinsOnly, sql);
        assert!(
            ops.iter().filter(|op| op.as_str() == "HashLookup").count() >= 2
                && ops.iter().filter(|op| op.as_str() == "HashExpand").count() >= 2,
            "{kind:?}: expected hoisted HashLookup + HashExpand on acyclic n:m diamond, got {ops:?}"
        );
        let (diam_rows, diam_work) = run_query(&conn, JoinMethods::HashJoinsOnly, sql);
        eprintln!(
            "[diamond_colt][acyclic-diamond][{kind:?}][HashJoinsOnly] diam_steps={} bin_steps={} ratio={:.1}x",
            diam_work.vm_steps,
            bin_work.vm_steps,
            bin_work.vm_steps as f64 / diam_work.vm_steps.max(1) as f64,
        );
        assert_eq!(
            diam_rows, expected,
            "{kind:?}: acyclic diamond parity mismatch"
        );
        assert!(
            diam_work.vm_steps * 20 <= bin_work.vm_steps,
            "{kind:?}: expected >=20x vm_steps reduction on acyclic diamond; diam={diam_work:?} vs binary={bin_work:?}"
        );
    }
}

/// 4. Adversarial SQL semantics across BOTH SQLite 3.54.1 and PostgreSQL 19.0:
///    - NULL join keys & NULL COLT intersection keys (NULL != NULL)
///    - Mixed INT/REAL equivalence (`10 == 10.0`, `0 == -0.0`, large i64 precision boundary)
///    - `NOCASE` vs `BINARY` collations on lookup AND COLT keys
///    - Multiset duplicate edge multiplicity preservation
///    - Self-joins with residual non-equi predicates (`a.src < b.src AND b.src < c.src`) + GROUP BY
///    - `LEFT JOIN` mixed with inner triangle
///    - Empty tables & prepared-statement re-execution
#[test]
fn diamond_colt_adversarial_sql_semantics_both_dialects() {
    for kind in DialectKind::all() {
        // 4A. NULLs, duplicates, self-join residuals, GROUP BY, ORDER BY, LEFT JOIN, re-exec.
        let conn = open(kind);
        exec(
            &conn,
            "CREATE TABLE e (id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER, tag TEXT)",
        );
        exec(&conn, "CREATE TABLE meta (v INTEGER, label TEXT)");
        exec(&conn, "BEGIN");
        // NULLs in src and dst must NEVER form triangles!
        exec(&conn, "INSERT INTO e VALUES (1, NULL, NULL, 'nn')");
        exec(&conn, "INSERT INTO e VALUES (2, 1, NULL, '1n')");
        exec(&conn, "INSERT INTO e VALUES (3, NULL, 1, 'n1')");
        exec(&conn, "INSERT INTO e VALUES (4, NULL, 2, 'n2')");
        exec(&conn, "INSERT INTO e VALUES (5, 2, NULL, '2n')");
        // Duplicate edges on triangle (1 -> 2 -> 3 -> 1): 2 copies of (1,2), 3 copies of (2,3), 4 copies of (3,1)
        // => 2 * 3 * 4 = 24 ordered triangles starting at (1,2)!
        exec(&conn, "INSERT INTO e VALUES (10, 1, 2, 'a1')");
        exec(&conn, "INSERT INTO e VALUES (11, 1, 2, 'a2')");
        exec(&conn, "INSERT INTO e VALUES (12, 2, 3, 'b1')");
        exec(&conn, "INSERT INTO e VALUES (13, 2, 3, 'b2')");
        exec(&conn, "INSERT INTO e VALUES (14, 2, 3, 'b3')");
        exec(&conn, "INSERT INTO e VALUES (15, 3, 1, 'c1')");
        exec(&conn, "INSERT INTO e VALUES (16, 3, 1, 'c2')");
        exec(&conn, "INSERT INTO e VALUES (17, 3, 1, 'c3')");
        exec(&conn, "INSERT INTO e VALUES (18, 3, 1, 'c4')");
        // Second triangle (10 -> 20 -> 30 -> 10) with no meta match for 10 (tests LEFT JOIN NULL pad).
        exec(&conn, "INSERT INTO e VALUES (20, 10, 20, 'x')");
        exec(&conn, "INSERT INTO e VALUES (21, 20, 30, 'y')");
        exec(&conn, "INSERT INTO e VALUES (22, 30, 10, 'z')");
        // Meta has entry for 1 only (so 20, 30, 10 get NULL label on LEFT JOIN).
        exec(&conn, "INSERT INTO meta VALUES (1, 'one')");
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        let queries = [
            // Full multiset multiplicity + payload preservation
            "SELECT a.id, b.id, c.id FROM e a JOIN e b ON a.dst = b.src JOIN e c ON b.dst = c.src AND c.dst = a.src",
            // Residual non-equi predicates (canonical oriented triangles: a.src < b.src AND b.src < c.src)
            "SELECT a.src, b.src, c.src, count(*) FROM e a JOIN e b ON a.dst = b.src JOIN e c ON b.dst = c.src AND c.dst = a.src WHERE a.src < b.src AND b.src < c.src GROUP BY a.src, b.src, c.src ORDER BY a.src",
            // LEFT JOIN mixed with inner triangle!
            "SELECT a.src, b.src, c.src, m.label FROM e a JOIN e b ON a.dst = b.src JOIN e c ON b.dst = c.src AND c.dst = a.src LEFT JOIN meta m ON m.v = c.dst WHERE a.src < b.src AND b.src < c.src ORDER BY a.src, a.id, b.id, c.id",
        ];

        for sql in queries {
            let (oracle, _) = run_query(&conn, JoinMethods::NestedLoopsOnly, sql);
            let ops = explain_opcodes(&conn, JoinMethods::HashJoinsOnly, sql);
            assert!(
                ops.iter().any(|op| op == "HashColtIntersect"),
                "{kind:?}: expected HashColtIntersect for ({sql}), got {ops:?}"
            );
            for jm in [JoinMethods::HashJoinsOnly, JoinMethods::ByCost] {
                let (got, _) = run_query(&conn, jm, sql);
                assert_eq!(
                    sorted_rows(got),
                    sorted_rows(oracle.clone()),
                    "{kind:?} {jm:?}: parity mismatch for ({sql})"
                );
            }
        }

        // Exact count check on canonical residual query: 24 for (1,2,3) + 1 for (10,20,30) = 25!
        let canon_sql = "SELECT count(*) FROM e a JOIN e b ON a.dst = b.src JOIN e c ON b.dst = c.src AND c.dst = a.src WHERE a.src < b.src AND b.src < c.src";
        let (cnt_rows, _) = run_query(&conn, JoinMethods::ByCost, canon_sql);
        assert_eq!(cnt_rows, vec![vec![Value::from_i64(25)]]);

        // Prepared statement re-execution after INSERT sees new triangle cleanly.
        conn.set_join_methods(JoinMethods::ByCost);
        let mut stmt = conn.prepare(canon_sql).unwrap();
        let r1 = stmt.run_collect_rows().unwrap();
        assert_eq!(r1, vec![vec![Value::from_i64(25)]]);
        exec(
            &conn,
            "INSERT INTO e VALUES (30, 100, 200, 'p'), (31, 200, 300, 'q'), (32, 300, 100, 'r')",
        );
        stmt.reset().unwrap();
        let r2 = stmt.run_collect_rows().unwrap();
        assert_eq!(r2, vec![vec![Value::from_i64(26)]]);

        // 4B. Mixed INT/REAL equivalence (10 == 10.0, 0 == -0.0, precision boundary 2^53+1 != 2^53).
        let num_conn = open(kind);
        exec(&num_conn, "CREATE TABLE n1 (k1 REAL, k2 REAL)");
        exec(&num_conn, "CREATE TABLE n2 (k2 INTEGER, k3 REAL)");
        exec(&num_conn, "CREATE TABLE n3 (k3 INTEGER, k1 INTEGER)");
        exec(&num_conn, "INSERT INTO n1 VALUES (10.0, 20.0), (-0.0, 5.0)");
        exec(&num_conn, "INSERT INTO n2 VALUES (20, 30.0), (5, 0.0)");
        exec(&num_conn, "INSERT INTO n3 VALUES (30, 10), (0, 0)");
        // Precision boundary: 9007199254740993 != 9007199254740992 (only distinct in INTEGER domain).
        exec(&num_conn, "CREATE TABLE big1 (a INTEGER, b INTEGER)");
        exec(&num_conn, "CREATE TABLE big2 (b INTEGER, c INTEGER)");
        exec(&num_conn, "CREATE TABLE big3 (c INTEGER, a INTEGER)");
        exec(&num_conn, "INSERT INTO big1 VALUES (1, 9007199254740993)");
        exec(
            &num_conn,
            "INSERT INTO big2 VALUES (9007199254740993, 9007199254740992)",
        );
        exec(&num_conn, "INSERT INTO big3 VALUES (9007199254740993, 1)");

        let num_sql = "SELECT n1.k1, n2.k2, n3.k3 FROM n1 JOIN n2 ON n1.k2 = n2.k2 JOIN n3 ON n2.k3 = n3.k3 AND n3.k1 = n1.k1";
        let (num_oracle, _) = run_query(&num_conn, JoinMethods::NestedLoopsOnly, num_sql);
        let (num_colt, _) = run_query(&num_conn, JoinMethods::ByCost, num_sql);
        assert_eq!(
            num_colt.len(),
            2,
            "{kind:?}: expected both (10,20,30) and (-0.0,5,0)"
        );
        assert_eq!(sorted_rows(num_colt), sorted_rows(num_oracle));

        let big_sql = "SELECT count(*) FROM big1 JOIN big2 ON big1.b = big2.b JOIN big3 ON big2.c = big3.c AND big3.a = big1.a";
        let (big_colt, _) = run_query(&num_conn, JoinMethods::ByCost, big_sql);
        assert_eq!(
            big_colt,
            vec![vec![Value::from_i64(0)]],
            "{kind:?}: 2^53+1 must never match 2^53 in COLT"
        );

        // 4C. NOCASE vs BINARY collations on both lookup and COLT intersection keys.
        let txt_conn = open(kind);
        exec(
            &txt_conn,
            "CREATE TABLE t1 (x TEXT COLLATE NOCASE, y TEXT COLLATE NOCASE)",
        );
        exec(
            &txt_conn,
            "CREATE TABLE t2 (y TEXT COLLATE NOCASE, z TEXT COLLATE NOCASE)",
        );
        exec(
            &txt_conn,
            "CREATE TABLE t3 (z TEXT COLLATE NOCASE, x TEXT COLLATE NOCASE)",
        );
        exec(
            &txt_conn,
            "INSERT INTO t1 VALUES ('Alpha', 'Beta'), ('Gamma', 'Delta')",
        );
        exec(
            &txt_conn,
            "INSERT INTO t2 VALUES ('beta', 'OMEGA'), ('DELTA', 'sigma')",
        );
        exec(
            &txt_conn,
            "INSERT INTO t3 VALUES ('omega', 'ALPHA'), ('SIGMA', 'gamma')",
        );

        let nocase_sql =
            "SELECT count(*) FROM t1 JOIN t2 ON t1.y = t2.y JOIN t3 ON t2.z = t3.z AND t3.x = t1.x";
        let (nc_oracle, _) = run_query(&txt_conn, JoinMethods::NestedLoopsOnly, nocase_sql);
        let (nc_colt, _) = run_query(&txt_conn, JoinMethods::ByCost, nocase_sql);
        assert_eq!(nc_colt, vec![vec![Value::from_i64(2)]]);
        assert_eq!(nc_colt, nc_oracle, "{kind:?}: NOCASE parity mismatch");

        exec(
            &txt_conn,
            "CREATE TABLE b1 (x TEXT COLLATE BINARY, y TEXT COLLATE BINARY)",
        );
        exec(
            &txt_conn,
            "CREATE TABLE b2 (y TEXT COLLATE BINARY, z TEXT COLLATE BINARY)",
        );
        exec(
            &txt_conn,
            "CREATE TABLE b3 (z TEXT COLLATE BINARY, x TEXT COLLATE BINARY)",
        );
        exec(
            &txt_conn,
            "INSERT INTO b1 VALUES ('Alpha', 'Beta'), ('Exact', 'Match')",
        );
        exec(
            &txt_conn,
            "INSERT INTO b2 VALUES ('beta', 'OMEGA'), ('Match', 'Key')",
        );
        exec(
            &txt_conn,
            "INSERT INTO b3 VALUES ('omega', 'ALPHA'), ('Key', 'Exact')",
        );

        let bin_sql =
            "SELECT count(*) FROM b1 JOIN b2 ON b1.y = b2.y JOIN b3 ON b2.z = b3.z AND b3.x = b1.x";
        let (bi_oracle, _) = run_query(&txt_conn, JoinMethods::NestedLoopsOnly, bin_sql);
        let (bi_colt, _) = run_query(&txt_conn, JoinMethods::ByCost, bin_sql);
        assert_eq!(bi_colt, vec![vec![Value::from_i64(1)]]);
        assert_eq!(bi_colt, bi_oracle, "{kind:?}: BINARY parity mismatch");

        // 4D. Empty tables (empty driving / empty build table).
        let empty_conn = open(kind);
        exec(&empty_conn, "CREATE TABLE ea (x INTEGER, y INTEGER)");
        exec(&empty_conn, "CREATE TABLE eb (y INTEGER, z INTEGER)");
        exec(&empty_conn, "CREATE TABLE ec (z INTEGER, x INTEGER)");
        exec(&empty_conn, "INSERT INTO eb VALUES (1, 2)");
        exec(&empty_conn, "INSERT INTO ec VALUES (2, 1)");
        let empty_sql = "SELECT count(*), sum(ea.x) FROM ea JOIN eb ON ea.y = eb.y JOIN ec ON eb.z = ec.z AND ec.x = ea.x";
        let (er1, _) = run_query(&empty_conn, JoinMethods::ByCost, empty_sql);
        assert_eq!(er1, vec![vec![Value::from_i64(0), Value::Null]]);
        exec(&empty_conn, "INSERT INTO ea VALUES (1, 1)");
        exec(&empty_conn, "DELETE FROM ec");
        let (er2, _) = run_query(&empty_conn, JoinMethods::ByCost, empty_sql);
        assert_eq!(er2, vec![vec![Value::from_i64(0), Value::Null]]);
    }
}

/// 5. Tight `statement_memory` budget spill fallback:
///    Forces hash tables in a multi-way cyclic triangle join to spill to disk under
///    `PRAGMA temp_store = FILE` + tiny `PRAGMA cache_size`, asserting non-zero spill bytes,
///    zero errors/leaks, and 100% exact parity with unrestricted in-memory execution.
#[test]
fn diamond_colt_tight_statement_memory_budget_spills_cleanly() {
    // Project `pad` from all 3 tables so the 2 KiB payload enters both build hash tables and
    // exceeds `table_share(MINIMUM_PAGE_CACHE_SIZE_IN_PAGES * 4096, 2) = 409,600 B`, proving real spill.
    let sql = "SELECT count(*), sum(a.w + b.w + c.w), sum(length(a.pad) + length(b.pad) + length(c.pad)) \
         FROM e a \
         JOIN e b ON a.dst = b.src \
         JOIN e c ON b.dst = c.src AND c.dst = a.src";

    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(
            &conn,
            "CREATE TABLE e (src INTEGER, dst INTEGER, w INTEGER, pad TEXT)",
        );
        let pad_len: i64 = 2048;
        let pad = "x".repeat(pad_len as usize);
        let mut edges = Vec::new();
        exec(&conn, "BEGIN");
        for i in 1..=200_i64 {
            let (s, d, w) = (i + 1_000, 0, i % 9);
            edges.push((s, d, w));
            exec(
                &conn,
                &format!("INSERT INTO e VALUES ({s}, {d}, {w}, '{pad}')"),
            );
        }
        for i in 1..=200_i64 {
            let (s, d, w) = (0, i + 2_000, i % 7);
            edges.push((s, d, w));
            exec(
                &conn,
                &format!("INSERT INTO e VALUES ({s}, {d}, {w}, '{pad}')"),
            );
        }
        for u in 1..=6_i64 {
            for v in 1..=6_i64 {
                if u != v {
                    let w = u + v;
                    edges.push((u, v, w));
                    exec(
                        &conn,
                        &format!("INSERT INTO e VALUES ({u}, {v}, {w}, '{pad}')"),
                    );
                }
            }
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        let (want_cnt, want_sum, _) = oracle_triangles(&edges);
        let expected = vec![vec![
            Value::from_i64(want_cnt),
            Value::from_i64(want_sum),
            Value::from_i64(want_cnt * 3 * pad_len),
        ]];

        // Minimum page cache (200 pages = 800 KiB -> 400 KiB per build table) with file spilling.
        exec(&conn, "PRAGMA temp_store = FILE");
        exec(&conn, "PRAGMA cache_size = 200");

        let ops = explain_opcodes(&conn, JoinMethods::HashJoinsOnly, sql);
        assert!(
            ops.iter().any(|op| op == "HashLookup")
                && ops.iter().any(|op| op == "HashColtIntersect"),
            "{kind:?}: expected Diamond/COLT opcodes under tight memory, got {ops:?}"
        );

        let (rows, work) = run_query(&conn, JoinMethods::HashJoinsOnly, sql);
        assert_eq!(rows, expected, "{kind:?}: spilled COLT parity mismatch");
        assert!(
            work.spill_bytes > 0,
            "{kind:?}: expected non-zero spill bytes under minimum cache_size, got {work:?}"
        );
        // Repeat run on the same connection to confirm zero leaked temp/memory state, plus ByCost parity.
        let (rows_again, _) = run_query(&conn, JoinMethods::HashJoinsOnly, sql);
        assert_eq!(
            rows_again, expected,
            "{kind:?}: repeat spilled run mismatch"
        );
        let (by_cost_rows, _) = run_query(&conn, JoinMethods::ByCost, sql);
        assert_eq!(
            by_cost_rows, expected,
            "{kind:?}: ByCost parity mismatch under tight memory"
        );
    }
}

/// 6. Regression test (P1 #1 / `t_pl_8_2`): Diamond join nested inside an outer loop must keep
///    all Diamond build hash tables open across every outer row instead of closing `build_tables[1..]`
///    at the end of the first outer iteration.
#[test]
fn diamond_colt_nested_inside_outer_loop_preserves_all_outer_iterations() {
    let sql = "SELECT a.id, b.id, c.id, p.id, p.w \
         FROM a \
         JOIN b ON b.x > a.x \
         JOIN c ON c.y = b.y \
         JOIN p ON p.z = c.z \
         WHERE a.x + c.z < 7 AND b.id <> p.w";

    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(&conn, "CREATE TABLE a (id INTEGER PRIMARY KEY, x INTEGER)");
        exec(
            &conn,
            "CREATE TABLE b (id INTEGER PRIMARY KEY, x INTEGER, y INTEGER, qid INTEGER)",
        );
        exec(
            &conn,
            "CREATE TABLE c (id INTEGER PRIMARY KEY, y INTEGER, z INTEGER)",
        );
        exec(
            &conn,
            "CREATE TABLE p (id INTEGER PRIMARY KEY, z INTEGER, w INTEGER)",
        );
        exec(&conn, "BEGIN");
        for id in 1..=6_i64 {
            exec(&conn, &format!("INSERT INTO a VALUES ({id}, {id})"));
        }
        for id in 1..=12_i64 {
            exec(
                &conn,
                &format!(
                    "INSERT INTO b VALUES ({id}, {}, {}, {})",
                    id % 5,
                    id % 3,
                    id % 4 + 1
                ),
            );
        }
        for id in 1..=15_i64 {
            exec(
                &conn,
                &format!("INSERT INTO c VALUES ({id}, {}, {})", id % 3, id % 4),
            );
        }
        for id in 1..=20_i64 {
            exec(
                &conn,
                &format!("INSERT INTO p VALUES ({id}, {}, {id})", id % 4),
            );
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");

        let (oracle, _) = run_query(&conn, JoinMethods::NestedLoopsOnly, sql);
        assert!(
            oracle.iter().any(|r| r[0] == Value::from_i64(2))
                && oracle.iter().any(|r| r[0] == Value::from_i64(3)),
            "{kind:?}: fixture must produce rows for a.id = 2 and a.id = 3"
        );

        let ops = explain_opcodes(&conn, JoinMethods::HashJoinsOnly, sql);
        assert!(
            ops.iter().any(|op| op == "HashLookup") && ops.iter().any(|op| op == "HashExpand"),
            "{kind:?}: expected Diamond Lookup/Expand nested inside outer loop `a`, got {ops:?}"
        );

        for jm in [JoinMethods::HashJoinsOnly, JoinMethods::ByCost] {
            let (got, _) = run_query(&conn, jm, sql);
            assert_eq!(
                sorted_rows(got),
                sorted_rows(oracle.clone()),
                "{kind:?} {jm:?}: outer-loop-nested Diamond dropped later outer iterations"
            );
        }
    }
}

/// 7. Regression test (P1 #2 / `planner::every_order_of_an_inner_join_gets_one_estimate`):
///    A Diamond component `{x2, x3, x4}` captured in the materialization prefix of a downstream
///    materialized hash join (`x0` building on `x1`) must include its entire `build_group` in
///    `included_tables` / payload / consumed-term pruning so prepare never panics on
///    `Cursor not found` and execution answers identically to nested loops (even when projecting
///    or filtering columns from every Diamond build table).
#[test]
fn diamond_colt_in_downstream_materialized_hash_prefix_prepares_and_answers_cleanly() {
    let queries = [
        // Exact panicking query captured from `planner::every_order_of_an_inner_join_gets_one_estimate`.
        "SELECT x0.a FROM t3 AS x0, t1 AS x1, t4 AS x2, t5 AS x3, t2 AS x4 \
         WHERE x1.c = x0.c AND x2.a < x1.a AND x3.a = x2.c AND x4.b = x3.b \
           AND x3.c > 0 AND x3.c < 15 AND x2.c = 2 AND x4.c < 19",
        // Variant projecting columns from every table including the second Diamond build table `x4`.
        "SELECT x0.a, x1.a, x2.a, x3.a, x4.a, x4.c \
         FROM t3 AS x0, t1 AS x1, t4 AS x2, t5 AS x3, t2 AS x4 \
         WHERE x1.c = x0.c AND x2.a < x1.a AND x3.a = x2.c AND x4.b = x3.b \
           AND x3.c > 0 AND x3.c < 15 AND x2.c = 2 AND x4.c < 19",
        // Variant with a cross-table residual predicate tying `x4` to downstream probe `x0`.
        "SELECT x0.a, x4.a \
         FROM t3 AS x0, t1 AS x1, t4 AS x2, t5 AS x3, t2 AS x4 \
         WHERE x1.c = x0.c AND x2.a < x1.a AND x3.a = x2.c AND x4.b = x3.b \
           AND x3.c > 0 AND x3.c < 15 AND x2.c = 2 AND x4.c < 19 AND x4.c <> x0.c",
    ];

    for kind in DialectKind::all() {
        let conn = open(kind);
        for t in 0..6_i64 {
            let key = if t % 2 == 0 {
                "INTEGER PRIMARY KEY"
            } else {
                "INTEGER"
            };
            exec(
                &conn,
                &format!("CREATE TABLE t{t} (a {key}, b INTEGER, c INTEGER)"),
            );
            exec(&conn, "BEGIN");
            for i in 1..=60_i64 {
                exec(
                    &conn,
                    &format!("INSERT INTO t{t} VALUES ({i}, {}, {})", i % (7 + t), i % 13),
                );
            }
            exec(&conn, "COMMIT");
            if t % 3 != 2 {
                exec(&conn, &format!("CREATE INDEX t{t}_b ON t{t} (b)"));
            }
            if t == 1 {
                exec(&conn, "CREATE INDEX t1_bc ON t1 (b, c)");
            }
        }
        exec(&conn, "ANALYZE");

        for sql in queries {
            let (oracle, _) = run_query(&conn, JoinMethods::NestedLoopsOnly, sql);
            assert!(
                !oracle.is_empty(),
                "{kind:?}: fixture must be non-empty for {sql}"
            );
            let ops = explain_opcodes(&conn, JoinMethods::HashJoinsOnly, sql);
            assert!(
                ops.iter().any(|op| op == "HashLookup"),
                "{kind:?}: expected Diamond HashLookup inside materialized prefix for {sql}, got {ops:?}"
            );
            for jm in [JoinMethods::HashJoinsOnly, JoinMethods::ByCost] {
                let (got, _) = run_query(&conn, jm, sql);
                assert_eq!(
                    sorted_rows(got),
                    sorted_rows(oracle.clone()),
                    "{kind:?} {jm:?}: parity mismatch for {sql}"
                );
            }
        }
    }
}

/// 8. Interrupt responsiveness under tight-budget linear-fallback COLT scan (`CLAUDE.md §2`):
///    Forces `ensure_colt_index` to refuse sub-indexing so `HashColtNext` must scan `D * P`
///    pairs linearly with zero matches, then asserts `Connection::interrupt()` fires promptly
///    mid-instruction rather than waiting for the full `O(D * P)` scan to complete.
#[test]
fn diamond_colt_linear_fallback_honors_connection_interrupt_promptly() {
    // 1 driving row in `a`, 300 rows in `b` & `c` with 1.5 KiB payloads so `b` and `c` hit the
    // 400 KiB per-table share (`cache_size = 200`), forcing linear fallback over 300 x 300 = 90,000
    // non-matching pairs inside a single `HashColtNext` instruction.
    let sql = "SELECT count(*), sum(length(b.pad) + length(c.pad)) \
         FROM a \
         JOIN b ON a.k1 = b.k1 \
         JOIN c ON a.k2 = c.k2 AND b.x = c.x";

    for kind in DialectKind::all() {
        let conn = open(kind);
        exec(&conn, "CREATE TABLE a (k1 INTEGER, k2 INTEGER)");
        exec(&conn, "CREATE TABLE b (k1 INTEGER, x INTEGER, pad TEXT)");
        exec(&conn, "CREATE TABLE c (k2 INTEGER, x INTEGER, pad TEXT)");
        let pad = "p".repeat(1500);
        exec(&conn, "BEGIN");
        exec(&conn, "INSERT INTO a VALUES (0, 0)");
        for i in 1..=300_i64 {
            exec(
                &conn,
                &format!("INSERT INTO b VALUES (0, {}, '{pad}')", 1_000 + i),
            );
            exec(
                &conn,
                &format!("INSERT INTO c VALUES (0, {}, '{pad}')", 2_000 + i),
            );
        }
        exec(&conn, "COMMIT");
        exec(&conn, "ANALYZE");
        exec(&conn, "PRAGMA temp_store = FILE");
        exec(&conn, "PRAGMA cache_size = 200");

        let ops = explain_opcodes(&conn, JoinMethods::HashJoinsOnly, sql);
        assert!(
            ops.iter().any(|op| op == "HashColtIntersect")
                && ops.iter().any(|op| op == "HashColtNext"),
            "{kind:?}: expected HashColtIntersect + HashColtNext, got {ops:?}"
        );

        let (full_rows, full_work) = run_query(&conn, JoinMethods::HashJoinsOnly, sql);
        assert_eq!(full_rows, vec![vec![Value::from_i64(0), Value::Null]]);
        assert!(
            full_work.vm_steps >= 80_000,
            "{kind:?}: expected tight-budget linear COLT fallback to charge ~90k probes, got {full_work:?}"
        );

        // Fire `conn.interrupt()` from a non-aborting progress handler after build completes
        // (~10k steps) and well before the 90k linear COLT scan finishes.
        let callbacks = Arc::new(AtomicUsize::new(0));
        let callbacks_cb = Arc::clone(&callbacks);
        let conn_cb = Arc::clone(&conn);
        let trigger_at = (full_work.vm_steps / (4 * 64)).max(1) as usize;
        conn.set_progress_handler(
            64,
            Some(Box::new(move || {
                let n = callbacks_cb.fetch_add(1, Ordering::Relaxed) + 1;
                if n >= trigger_at {
                    conn_cb.interrupt();
                }
                false
            })),
        );

        conn.set_join_methods(JoinMethods::HashJoinsOnly);
        let mut stmt = conn.prepare(sql).unwrap();
        let res = stmt.run_collect_rows();
        let interrupted_steps = stmt.metrics().vm_steps;
        conn.set_progress_handler(0, None);

        assert!(
            matches!(res, Err(LimboError::Interrupt)),
            "{kind:?}: expected LimboError::Interrupt during linear COLT scan, got {res:?}"
        );
        assert!(
            interrupted_steps < full_work.vm_steps / 2,
            "{kind:?}: interrupt fired too late ({interrupted_steps} steps vs full {})",
            full_work.vm_steps
        );

        // Connection must remain healthy and answer cleanly after clearing interrupt.
        let (after_rows, _) = run_query(&conn, JoinMethods::HashJoinsOnly, sql);
        assert_eq!(after_rows, full_rows);
    }
}
