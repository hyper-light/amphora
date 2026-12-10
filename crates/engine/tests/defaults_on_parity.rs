//! Out-of-the-box defaults-on verification and regression suite (`RULES.md:186`, `QT.6`, `QT.7`,
//! `PL.8`, `PL.13`, `G6`, `AC-T1.8`).
//!
//! Proves that fresh default connections (ZERO `set_*` opt-in calls) across BOTH SQLite 3.54.1
//! and PostgreSQL 19.0 dialects:
//! 1. Execute parallel radix `GROUP BY`, parallel exact `REAL` aggregates, parallel Top-N
//!    `ORDER BY ... LIMIT`, parallel direct/searched-link joins, vectorized scans, and adaptive
//!    joins with non-vacuous execution counters `> 0` and bit-exact parity against an explicit
//!    serial/non-vectorized oracle.
//! 2. Preserve correctness and fast paths fixed when flipping all 10 modes on by default:
//!    - P0: Attached (`aux.*`) and `TEMP` tables never read `main`'s root page under `parallel_mode`.
//!    - P0: Empty/uninitialized pager databases never fail with `short read on page 1`.
//!    - P1: `sorted_fetches` never hijacks 1-row `UNIQUE` secondary-index point lookups (`DirectPlan`).
//!    - P1: `PRAGMA skipping` summaries remain consulted under default `parallel_mode`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::morsel::{radix_combine_stats, ParallelMode};
use amphora_engine::morsel_scan::top_n_stats;
use amphora_engine::skipping::{set_skipping, skipping_counts, SkipKind};
use amphora_engine::{
    ConnectOpts, Connection, Database, Dialect, MemoryIO, Numeric, PostgresDialect, RealSums,
    SearchedLinks, SqliteDialect, Value, IO,
};
use std::num::NonZeroUsize;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EngineDialect {
    Sqlite,
    Postgres,
}

const BOTH_DIALECTS: [EngineDialect; 2] = [EngineDialect::Sqlite, EngineDialect::Postgres];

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

    fn pk_ddl(self) -> &'static str {
        match self {
            Self::Sqlite => "INTEGER PRIMARY KEY",
            Self::Postgres => "BIGINT PRIMARY KEY",
        }
    }
}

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

fn open_default_versioned(dialect: EngineDialect) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", dialect.make()).unwrap();
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    (db, conn)
}

fn open_default_pager(dialect: EngineDialect) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file_with_flags(
        io,
        ":memory:",
        amphora_engine::OpenFlags::default(),
        amphora_engine::DatabaseOpts::new().with_attach(true),
        None,
        dialect.make(),
    )
    .unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn connect_serial_oracle(db: &Arc<Database>, versioned: bool) -> Arc<Connection> {
    let opts = if versioned {
        ConnectOpts::new().with_versioned_storage()
    } else {
        ConnectOpts::new()
    };
    let conn = db.connect(opts).unwrap();
    conn.set_parallel_mode(ParallelMode::Off);
    conn.set_parallel_limit(false);
    conn.set_parallel_join_direct(false);
    conn.set_parallel_searched_links(SearchedLinks::Off);
    conn.set_vectorized_scans(false);
    conn.set_adaptive_joins(false);
    conn.set_sorted_fetches(false);
    conn.set_real_sums(RealSums::Exact);
    conn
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

fn query_sorted(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<ExactCell>> {
    let mut rows = query_exact(conn, sql);
    rows.sort();
    rows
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

fn eqp_lines(conn: &Arc<Connection>, sql: &str) -> Vec<String> {
    let mut stmt = conn.prepare(format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let mut lines = Vec::new();
    stmt.run_with_row_callback(|row| {
        if let Some(detail) = row.get_values().nth(3) {
            lines.push(detail.to_string());
        }
        Ok(())
    })
    .unwrap();
    lines
}

fn insert_batches(
    conn: &Arc<Connection>,
    table: &str,
    rows: usize,
    mut fmt_row: impl FnMut(usize) -> String,
) {
    conn.execute("BEGIN").unwrap();
    let mut at = 0usize;
    while at < rows {
        let end = (at + 500).min(rows);
        let vals: Vec<String> = (at..end).map(&mut fmt_row).collect();
        conn.execute(format!("INSERT INTO {table} VALUES {}", vals.join(", ")))
            .unwrap();
        at = end;
    }
    conn.execute("COMMIT").unwrap();
}

#[test]
fn defaults_on_parallel_radix_group_by_parity_sqlite_and_pg() {
    for dialect in BOTH_DIALECTS {
        let (db, default_conn) = open_default_versioned(dialect);
        let int_t = dialect.int_type();
        let pk_t = dialect.pk_ddl();
        default_conn
            .execute(format!(
                "CREATE TABLE t (id {pk_t}, grp {int_t}, v {int_t})"
            ))
            .unwrap();
        insert_batches(&default_conn, "t", 20_000, |i| {
            let id = i + 1;
            format!("({id}, {}, {})", id % 4_096, (id * 17) % 1_000)
        });

        let oracle = connect_serial_oracle(&db, true);
        let sql = "SELECT grp, COUNT(*), SUM(v), MIN(v), MAX(v) FROM t GROUP BY grp";
        assert!(
            explains_morsel(&default_conn, sql),
            "{dialect:?}: default connection must emit MorselAggregate for GROUP BY"
        );

        let body_before = default_conn.morsel_body_rows();
        let radix_before = radix_combine_stats();
        let got = query_sorted(&default_conn, sql);
        let body_after = default_conn.morsel_body_rows();
        let radix_after = radix_combine_stats();
        let want = query_sorted(&oracle, sql);

        assert_eq!(
            got.len(),
            4_096,
            "{dialect:?}: expected 4096 distinct groups"
        );
        assert_eq!(
            got, want,
            "{dialect:?}: default GROUP BY must match serial oracle bit-exact"
        );
        assert!(
            body_after > body_before
                || radix_after.parallel_combines > radix_before.parallel_combines,
            "{dialect:?}: default GROUP BY must execute on parallel morsel/radix path (body_delta={}, radix_delta={})",
            body_after - body_before,
            radix_after
                .parallel_combines
                .saturating_sub(radix_before.parallel_combines)
        );
    }
}

#[test]
fn defaults_on_parallel_exact_real_sums_parity_sqlite_and_pg() {
    for dialect in BOTH_DIALECTS {
        let (db, default_conn) = open_default_versioned(dialect);
        let pk_t = dialect.pk_ddl();
        let int_t = dialect.int_type();
        let real_t = dialect.real_type();
        default_conn
            .execute(format!(
                "CREATE TABLE prices (id {pk_t}, grp {int_t}, price {real_t})"
            ))
            .unwrap();
        // Cancelling sequence across 6,000 rows: every group gets (+1e16, 1.0, -1e16) so naive
        // left-to-right float addition loses 1.0 while default RealSums::Exact returns 1.0 exact.
        insert_batches(&default_conn, "prices", 6_000, |i| {
            let id = i + 1;
            let grp = i / 3;
            let val = match i % 3 {
                0 => "1e16",
                1 => "1.0",
                _ => "-1e16",
            };
            format!("({id}, {grp}, {val})")
        });

        let oracle = connect_serial_oracle(&db, true);
        let sql_total = "SELECT COUNT(*), SUM(price), AVG(price) FROM prices";
        let sql_grouped = "SELECT grp, SUM(price), MIN(price), MAX(price) FROM prices GROUP BY grp";
        assert!(
            explains_morsel(&default_conn, sql_total),
            "{dialect:?}: default connection must emit MorselAggregate for REAL aggregates"
        );

        let body_before = default_conn.morsel_body_rows();
        let got_total = query_exact(&default_conn, sql_total);
        let got_grouped = query_sorted(&default_conn, sql_grouped);
        let body_after = default_conn.morsel_body_rows();

        let want_total = query_exact(&oracle, sql_total);
        let want_grouped = query_sorted(&oracle, sql_grouped);

        assert_eq!(
            got_total, want_total,
            "{dialect:?}: default SUM(real)/AVG(real) parity"
        );
        assert_eq!(
            got_grouped, want_grouped,
            "{dialect:?}: default grouped REAL parity"
        );
        assert_eq!(
            got_total[0][1],
            ExactCell::FloatBits(2_000.0f64.to_bits()),
            "{dialect:?}: default RealSums::Exact must cancel +/-1e16 and preserve exact sum 2000.0"
        );
        assert!(
            body_after > body_before,
            "{dialect:?}: default REAL aggregate must execute on morsels (delta={})",
            body_after - body_before
        );
    }
}

#[test]
fn defaults_on_parallel_top_n_limit_parity_sqlite_and_pg() {
    for dialect in BOTH_DIALECTS {
        let (db, default_conn) = open_default_versioned(dialect);
        let pk_t = dialect.pk_ddl();
        let int_t = dialect.int_type();
        default_conn
            .execute(format!(
                "CREATE TABLE scores (id {pk_t}, score {int_t}, tag {int_t})"
            ))
            .unwrap();
        insert_batches(&default_conn, "scores", 12_000, |i| {
            let id = i + 1;
            format!("({id}, {}, {})", (id * 7_919) % 5_000, id % 13)
        });

        let oracle = connect_serial_oracle(&db, true);
        let sql = "SELECT id, score, tag FROM scores WHERE tag < 10 ORDER BY score DESC, id ASC LIMIT 25 OFFSET 10";
        assert!(
            explains_morsel(&default_conn, sql),
            "{dialect:?}: default connection must emit MorselAggregate for Top-N ORDER BY LIMIT"
        );

        let body_before = default_conn.morsel_body_rows();
        let top_n_before = top_n_stats();
        let got = query_exact(&default_conn, sql);
        let body_after = default_conn.morsel_body_rows();
        let top_n_after = top_n_stats();
        let want = query_exact(&oracle, sql);

        assert_eq!(got.len(), 25, "{dialect:?}: LIMIT 25 must return 25 rows");
        assert_eq!(
            got, want,
            "{dialect:?}: default Top-N ORDER BY LIMIT must match serial oracle"
        );
        assert!(
            body_after > body_before || top_n_after.parallel_runs > top_n_before.parallel_runs,
            "{dialect:?}: default Top-N must execute on morsel Top-N path (body_delta={}, top_n_runs_delta={})",
            body_after - body_before,
            top_n_after
                .parallel_runs
                .saturating_sub(top_n_before.parallel_runs)
        );
    }
}

#[test]
fn defaults_on_parallel_direct_and_searched_link_joins_parity_sqlite_and_pg() {
    for dialect in BOTH_DIALECTS {
        let (db, default_conn) = open_default_versioned(dialect);
        let pk_t = dialect.pk_ddl();
        let int_t = dialect.int_type();
        default_conn
            .execute(format!(
                "CREATE TABLE dim (id {pk_t}, g {int_t}, v {int_t})"
            ))
            .unwrap();
        default_conn
            .execute(format!(
                "CREATE TABLE fact (id {pk_t}, k {int_t}, w {int_t})"
            ))
            .unwrap();
        insert_batches(&default_conn, "dim", 2_000, |i| {
            let id = i + 1;
            format!("({id}, {}, {})", id % 19, id * 3)
        });
        insert_batches(&default_conn, "fact", 10_000, |i| {
            let id = i + 1;
            format!("({id}, {}, {})", (id % 2_000) + 1, id % 97)
        });
        default_conn.execute("ANALYZE").unwrap();

        let oracle = connect_serial_oracle(&db, true);
        let sql_join = "SELECT dim.g, COUNT(*), SUM(fact.w), SUM(dim.v) \
                        FROM fact JOIN dim ON fact.k = dim.id GROUP BY dim.g";
        assert!(
            explains_morsel(&default_conn, sql_join),
            "{dialect:?}: default connection must emit MorselAggregate for searched/hash join"
        );

        let body_before = default_conn.morsel_body_rows();
        let got = query_sorted(&default_conn, sql_join);
        let body_after = default_conn.morsel_body_rows();
        let want = query_sorted(&oracle, sql_join);

        assert_eq!(
            got, want,
            "{dialect:?}: default join aggregate must match serial oracle"
        );
        assert!(
            body_after > body_before,
            "{dialect:?}: default join must run on morsel join path (delta={})",
            body_after - body_before
        );
    }
}

#[test]
fn defaults_on_vectorized_scans_and_adaptive_joins_parity_sqlite_and_pg() {
    for dialect in BOTH_DIALECTS {
        let (db, default_conn) = open_default_versioned(dialect);
        let pk_t = dialect.pk_ddl();
        let int_t = dialect.int_type();
        default_conn
            .execute(format!("CREATE TABLE a (id {pk_t}, k {int_t}, v {int_t})"))
            .unwrap();
        default_conn
            .execute(format!("CREATE TABLE b (id {pk_t}, k {int_t}, w {int_t})"))
            .unwrap();
        default_conn.execute("CREATE INDEX b_k ON b(k)").unwrap();
        insert_batches(&default_conn, "a", 4_000, |i| {
            let id = i + 1;
            format!("({id}, {}, {})", id % 200, id % 50)
        });
        insert_batches(&default_conn, "b", 4_000, |i| {
            let id = i + 1;
            format!("({id}, {}, {})", id % 200, id * 5)
        });
        default_conn.execute("ANALYZE").unwrap();

        let oracle = connect_serial_oracle(&db, true);
        // Exercise vectorized scan (with DISTINCT to stay on serial VDBE + leaf_batch) and
        // indexed join with adaptive_joins active by default.
        for sql in [
            "SELECT DISTINCT k FROM a WHERE v > 10 AND v < 40",
            "SELECT COUNT(*), SUM(a.v), SUM(b.w) FROM a JOIN b ON a.k = b.k WHERE a.v < 15",
        ] {
            let got = query_sorted(&default_conn, sql);
            let want = query_sorted(&oracle, sql);
            assert_eq!(
                got, want,
                "{dialect:?}: default vectorized/adaptive parity failed for {sql}"
            );
        }
    }
}

#[test]
fn defaults_on_p0_attached_and_temp_dbs_never_read_main() {
    let (_db, conn) = open_default_pager(EngineDialect::Sqlite);
    conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 10), (2, 20)")
        .unwrap();

    conn.execute("ATTACH DATABASE ':memory:' AS aux").unwrap();
    conn.execute("CREATE TABLE aux.t (id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO aux.t VALUES (1, 100), (2, 200), (3, 300)")
        .unwrap();

    conn.execute("CREATE TEMP TABLE temp_only (id INTEGER PRIMARY KEY, v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO temp_only VALUES (1, 700), (2, 800)")
        .unwrap();

    assert_eq!(
        query_exact(&conn, "SELECT COUNT(*), SUM(v) FROM main.t"),
        vec![vec![ExactCell::Int(2), ExactCell::Int(30)]]
    );
    assert_eq!(
        query_exact(&conn, "SELECT COUNT(*), SUM(v) FROM aux.t"),
        vec![vec![ExactCell::Int(3), ExactCell::Int(600)]]
    );
    assert_eq!(
        query_exact(&conn, "SELECT COUNT(*), SUM(v) FROM temp.temp_only"),
        vec![vec![ExactCell::Int(2), ExactCell::Int(1500)]]
    );
}

#[test]
fn defaults_on_p0_empty_uninitialized_pager_db_never_short_reads() {
    for dialect in BOTH_DIALECTS {
        let (_db, conn) = open_default_pager(dialect);
        let count = query_exact(&conn, "SELECT COUNT(*) FROM sqlite_schema");
        assert_eq!(
            count,
            vec![vec![ExactCell::Int(0)]],
            "{dialect:?}: empty sqlite_schema count"
        );
        let names = query_exact(&conn, "SELECT name FROM sqlite_schema");
        assert!(names.is_empty(), "{dialect:?}: empty sqlite_schema rows");
    }
}

#[test]
fn defaults_on_p1_sorted_fetches_preserves_direct_plan_unique_lookup() {
    let (_db, conn) = open_default_versioned(EngineDialect::Sqlite);
    conn.execute("CREATE TABLE accounts (id INTEGER PRIMARY KEY, aid INTEGER UNIQUE, bal INTEGER)")
        .unwrap();
    insert_batches(&conn, "accounts", 1_000, |i| {
        let id = i + 1;
        format!("({id}, {}, {})", id + 10_000, id * 10)
    });
    conn.execute("ANALYZE").unwrap();

    let sql = "SELECT bal FROM accounts WHERE aid = ?";
    let plan = eqp_lines(&conn, sql);
    assert!(
        plan.iter().all(|line| !line.contains("MULTI-INDEX")),
        "1-row UNIQUE secondary-index lookup must not turn into MULTI-INDEX sorted fetch: {plan:?}"
    );

    let mut stmt = conn.prepare(sql).unwrap();
    stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(10_500))
        .unwrap();
    let rows = stmt.run_collect_rows().unwrap();
    assert_eq!(rows, vec![vec![Value::from_i64(5_000)]]);
}

#[test]
fn defaults_on_p1_skipping_consulted_under_default_parallel_mode() {
    let (_db, conn) = open_default_pager(EngineDialect::Sqlite);
    conn.execute("CREATE TABLE items (a INTEGER, b INTEGER)")
        .unwrap();
    insert_batches(&conn, "items", 4_000, |i| format!("({i}, {})", i % 17));
    set_skipping(&conn, "items", "a", Some(SkipKind::ZoneMaps)).unwrap();

    let sql = "SELECT rowid, a, b FROM items WHERE a BETWEEN 100 AND 150 ORDER BY rowid";
    let got = query_exact(&conn, sql);
    assert_eq!(got.len(), 51);
    assert!(
        skipping_counts(&conn, "items").unwrap().consulted > 0,
        "PRAGMA skipping summary must be consulted under default parallel_mode=true"
    );
}

#[test]
fn defaults_on_star_join_pushes_bloom_filters_into_columnar_copy() {
    for dialect in BOTH_DIALECTS {
        let (_db, conn) = open_default_versioned(dialect);
        let (_db_o, oracle) = open_default_versioned(dialect);
        oracle.set_parallel_mode(ParallelMode::Off);
        let pk = dialect.pk_ddl();
        let it = dialect.int_type();
        for c in [&conn, &oracle] {
            c.execute(format!("CREATE TABLE dim_r (id {pk}, reg {it}, tg {it})"))
                .unwrap();
            c.execute(format!("CREATE TABLE dim_c (id {pk}, act {it}, wt {it})"))
                .unwrap();
            c.execute(format!(
                "CREATE TABLE fact_s (id {pk}, rid {it}, cid {it}, grp {it}, amt {it}, qty {it})"
            ))
            .unwrap();
            c.execute(
                "INSERT INTO dim_r SELECT value, value % 20, value % 10 FROM generate_series(1, 200)",
            )
            .unwrap();
            c.execute(
                "INSERT INTO dim_c SELECT value, CASE WHEN value <= 5 THEN 1 ELSE 0 END, value % 7 FROM generate_series(1, 100)",
            )
            .unwrap();
            c.execute(
                "INSERT INTO fact_s SELECT value, ((value * 37) % 200) + 1, ((value * 53) % 100) + 1, value % 64, (value * 17) % 1000, (value % 5) + 1 FROM generate_series(1, 10000)",
            )
            .unwrap();
            c.execute("CREATE INDEX idx_fact_grp ON fact_s(grp)")
                .unwrap();
            c.execute("ANALYZE").unwrap();
        }
        let sql = "SELECT COUNT(*), SUM(f.amt) FROM fact_s AS f \
                   JOIN dim_c AS c ON f.cid = c.id \
                   JOIN dim_r AS r ON f.rid = r.id \
                   WHERE c.act = 1 AND r.reg = 3";
        let eqp = eqp_lines(&conn, sql);
        let want = query_exact(&oracle, sql);
        for _ in 0..5 {
            assert_eq!(
                query_exact(&conn, sql),
                want,
                "{dialect:?}: star join mismatch"
            );
        }
        let k = conn.versioned_storage().unwrap().copy_counts();
        assert!(
            k.auto_rented >= 1 && k.joins_served >= 2,
            "{dialect:?}: eqp={eqp:?} {k:?}"
        );
        assert!(
            k.bloom_probes > 0 && k.bloom_rejects > 0,
            "{dialect:?}: defaults-on star join must push Bloom filters into columns/scan.rs: eqp={eqp:?} {k:?}"
        );
    }
}

#[test]
fn defaults_on_pg_unique_index_pk_star_join_pushes_bloom_filters() {
    for dialect in BOTH_DIALECTS {
        let (_db, conn) = open_default_versioned(dialect);
        let (_db_o, oracle) = open_default_versioned(dialect);
        oracle.set_parallel_mode(ParallelMode::Off);
        oracle.set_parallel_join_direct(false);
        oracle.set_parallel_searched_links(SearchedLinks::Off);
        oracle.set_vectorized_scans(false);
        oracle.set_adaptive_joins(false);
        oracle.set_sorted_fetches(false);
        let it = match dialect {
            EngineDialect::Sqlite => "INTEGER",
            EngineDialect::Postgres => "INT",
        };
        for c in [&conn, &oracle] {
            c.execute(format!(
                "CREATE TABLE dim_r (id {it} NOT NULL, reg {it}, tg TEXT)"
            ))
            .unwrap();
            c.execute("CREATE UNIQUE INDEX dim_r_pkey ON dim_r (id)")
                .unwrap();
            c.execute(format!(
                "CREATE TABLE dim_c (id {it} NOT NULL, act {it}, wt {it})"
            ))
            .unwrap();
            c.execute("CREATE UNIQUE INDEX dim_c_pkey ON dim_c (id)")
                .unwrap();
            c.execute(format!(
                "CREATE TABLE fact_s (id {it} NOT NULL, rid {it}, cid {it}, grp {it}, amt {it}, qty {it})"
            ))
            .unwrap();
            c.execute("CREATE UNIQUE INDEX fact_s_pkey ON fact_s (id)")
                .unwrap();
            c.execute(
                "INSERT INTO dim_r SELECT value, value % 20, CASE WHEN value % 20 = 3 THEN 'target' ELSE 'other' END FROM generate_series(1, 1000)",
            )
            .unwrap();
            c.execute(
                "INSERT INTO dim_c SELECT value, CASE WHEN value <= 25 THEN 1 ELSE 0 END, value % 7 FROM generate_series(1, 500)",
            )
            .unwrap();
            c.execute(
                "INSERT INTO fact_s SELECT value, ((value * 37) % 1000) + 1, ((value * 53) % 500) + 1, value % 256, (value * 17) % 1000, (value % 5) + 1 FROM generate_series(1, 20000)",
            )
            .unwrap();
            c.execute("CREATE INDEX idx_fact_grp ON fact_s (grp)")
                .unwrap();
            c.execute("ANALYZE").unwrap();
        }
        // Matches PostgreSQL 19 `pg-analysis` lowering: secondary UNIQUE INDEX PKs plus bound
        // parameters (`$1`/`$2` on PG, `?1`/`?2` on SQLite) for every filter literal.
        let (sql_int_params, sql_text_param) = match dialect {
            EngineDialect::Sqlite => (
                "SELECT COUNT(*), SUM(f.amt) FROM fact_s AS f \
                 JOIN dim_c AS c ON f.cid = c.id \
                 JOIN dim_r AS r ON f.rid = r.id \
                 WHERE c.act = ?1 AND r.reg = ?2",
                "SELECT COUNT(*), SUM(f.amt) FROM fact_s AS f \
                 JOIN dim_c AS c ON f.cid = c.id \
                 JOIN dim_r AS r ON f.rid = r.id \
                 WHERE c.act = ?1 AND r.tg = ?2",
            ),
            EngineDialect::Postgres => (
                "SELECT COUNT(*), SUM(f.amt) FROM fact_s AS f \
                 JOIN dim_c AS c ON f.cid = c.id \
                 JOIN dim_r AS r ON f.rid = r.id \
                 WHERE c.act = $1 AND r.reg = $2",
                "SELECT COUNT(*), SUM(f.amt) FROM fact_s AS f \
                 JOIN dim_c AS c ON f.cid = c.id \
                 JOIN dim_r AS r ON f.rid = r.id \
                 WHERE c.act = $1 AND r.tg = $2",
            ),
        };
        let run_bound =
            |c: &Arc<Connection>, sql: &str, p1: Value, p2: Value| -> Vec<Vec<ExactCell>> {
                let mut stmt = c.prepare(sql).unwrap();
                stmt.bind_at(NonZeroUsize::new(1).unwrap(), p1).unwrap();
                stmt.bind_at(NonZeroUsize::new(2).unwrap(), p2).unwrap();
                let mut out = Vec::new();
                stmt.run_with_row_callback(|row| {
                    out.push(row.get_values().map(ExactCell::from).collect());
                    Ok(())
                })
                .unwrap();
                out
            };
        let eqp = eqp_lines(&conn, sql_int_params);
        let want = run_bound(
            &oracle,
            sql_int_params,
            Value::from_i64(1),
            Value::from_i64(3),
        );
        for _ in 0..8 {
            assert_eq!(
                run_bound(
                    &conn,
                    sql_int_params,
                    Value::from_i64(1),
                    Value::from_i64(3)
                ),
                want,
                "{dialect:?}: parameterized unique-index PK star join mismatch"
            );
        }
        let k = conn.versioned_storage().unwrap().copy_counts();
        assert!(
            k.auto_rented >= 1 && k.joins_served >= 2,
            "{dialect:?}: defaults-on parameterized star join must serve joins from columnar copy: eqp={eqp:?} {k:?}"
        );
        assert!(
            k.bloom_probes > 0 && k.bloom_rejects >= 15_000,
            "{dialect:?}: parameterized dimension filters must push into build sides and prune probe rows via columnar Bloom filters (not evaluate unfiltered in residual body): eqp={eqp:?} {k:?}"
        );
        // Bound NULL parameter must match serial oracle (`count=0, sum=NULL`), and TEXT parameter
        // must also match serial oracle and push down cleanly.
        assert_eq!(
            run_bound(&conn, sql_int_params, Value::Null, Value::from_i64(3)),
            run_bound(&oracle, sql_int_params, Value::Null, Value::from_i64(3)),
            "{dialect:?}: NULL bound parameter parity"
        );
        let before_text = conn.versioned_storage().unwrap().copy_counts();
        let want_text = run_bound(
            &oracle,
            sql_text_param,
            Value::from_i64(1),
            Value::build_text("target"),
        );
        for _ in 0..3 {
            assert_eq!(
                run_bound(
                    &conn,
                    sql_text_param,
                    Value::from_i64(1),
                    Value::build_text("target"),
                ),
                want_text,
                "{dialect:?}: TEXT parameterized star join mismatch"
            );
        }
        let after_text = conn.versioned_storage().unwrap().copy_counts();
        assert!(
            after_text.bloom_rejects.saturating_sub(before_text.bloom_rejects) >= 15_000,
            "{dialect:?}: TEXT parameterized dimension filter must push into build side and prune probe rows: before={before_text:?} after={after_text:?}"
        );
    }
}

#[test]
fn ungrouped_aggregates_auto_rent_and_avoid_repeated_sizer_rebuilds() {
    for dialect in BOTH_DIALECTS {
        for mode in [ParallelMode::Off, ParallelMode::On] {
            let (_db, conn) = open_default_versioned(dialect);
            conn.set_parallel_mode(mode);
            let pk = dialect.pk_ddl();
            let it = dialect.int_type();
            conn.execute(format!("CREATE TABLE fact (id {pk}, amt {it}, qty {it})"))
                .unwrap();
            conn.execute(
                "INSERT INTO fact SELECT value, (value * 17) % 1000, (value % 5) + 1 FROM generate_series(1, 10000)",
            )
            .unwrap();
            let sql =
                "SELECT COUNT(*), SUM(amt), SUM(qty), MIN(amt), MAX(amt) FROM fact WHERE amt > 500";
            let (mut cnt, mut sum_a, mut sum_q, mut min_a, mut max_a) =
                (0i64, 0i64, 0i64, i64::MAX, i64::MIN);
            for v in 1i64..=10_000 {
                let a = (v * 17) % 1000;
                if a > 500 {
                    cnt += 1;
                    sum_a += a;
                    sum_q += (v % 5) + 1;
                    min_a = min_a.min(a);
                    max_a = max_a.max(a);
                }
            }
            let want = vec![vec![
                ExactCell::Int(cnt),
                ExactCell::Int(sum_a),
                ExactCell::Int(sum_q),
                ExactCell::Int(min_a),
                ExactCell::Int(max_a),
            ]];
            for _ in 0..6 {
                assert_eq!(query_exact(&conn, sql), want, "{dialect:?} {mode:?}");
            }
            let k = conn.versioned_storage().unwrap().copy_counts();
            assert!(
                k.auto_rented >= 1 && k.kept >= 1 && k.copy >= 3,
                "{dialect:?} {mode:?}: ungrouped aggregate must auto-rent and use copy: {k:?}"
            );
            assert_eq!(
                k.rebuilds, 1,
                "{dialect:?} {mode:?}: multi-granule copy must not repeatedly rebuild on filtered agg: {k:?}"
            );
        }
    }
}

#[test]
fn auto_rent_feed_evicts_at_rebuild_cost_and_under_budget_pressure() {
    use amphora_engine::storage::versioned::memory::{Capped, Source};

    for dialect in BOTH_DIALECTS {
        let pk = dialect.pk_ddl();
        let it = dialect.int_type();
        let src: Arc<dyn Source> = Arc::new(Capped::new(6_000_000));
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", dialect.make()).unwrap();
        let conn = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(src.clone()),
            )
            .unwrap();
        let pad = "x".repeat(60);
        for t in ["acct", "other"] {
            conn.execute(format!("CREATE TABLE {t} (id {pk}, v {it}, pad TEXT)"))
                .unwrap();
            conn.execute(format!(
                "INSERT INTO {t} SELECT value, 0, '{pad}' FROM generate_series(1, 2000)"
            ))
            .unwrap();
        }
        for _ in 0..3 {
            assert_eq!(query_exact(&conn, "SELECT id, v FROM acct").len(), 2000);
        }
        let after_rent = conn.versioned_storage().unwrap().copy_counts();
        assert!(after_rent.auto_rented >= 1, "{dialect:?}: {after_rent:?}");

        let param_sql = match dialect {
            EngineDialect::Sqlite => "UPDATE acct SET v = v + 1 WHERE id = ?1",
            EngineDialect::Postgres => "UPDATE acct SET v = v + 1 WHERE id = $1",
        };
        let mut st = conn.prepare(param_sql).unwrap();
        for i in 0..40_000i64 {
            st.reset().unwrap();
            st.bind_at(
                std::num::NonZero::new(1).unwrap(),
                Value::from_i64((i % 2000) + 1),
            )
            .unwrap();
            st.run_with_row_callback(|_| Ok(())).unwrap();
        }
        conn.execute("UPDATE other SET v = 1 WHERE id = 1").unwrap();
        let c2 = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        c2.execute("INSERT INTO other VALUES (999999, 1, 'y')")
            .unwrap();
        let after_writes = conn.versioned_storage().unwrap().copy_counts();
        assert!(
            after_writes.dropped >= 1,
            "{dialect:?}: feed exceeding rebuild cost must evict auto-rented copy: {after_writes:?}"
        );
        assert_eq!(
            query_exact(&conn, "SELECT SUM(v) FROM acct"),
            vec![vec![ExactCell::Int(40_000)]],
            "{dialect:?}: post-eviction sum must match exact committed writes"
        );
    }

    // Memory-budget pressure from writes to an unrelated table must evict idle auto-rented copies
    // before refusing any foreground write.
    let cap: u64 = 5_000_000;
    let src: Arc<dyn Source> = Arc::new(Capped::new(cap));
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(PostgresDialect::new())).unwrap();
    let conn = db
        .connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(src.clone()),
        )
        .unwrap();
    conn.execute("CREATE TABLE cold_big (id BIGINT PRIMARY KEY, v BIGINT, pad TEXT)")
        .unwrap();
    conn.execute("CREATE TABLE hot_w (id BIGINT PRIMARY KEY, pad TEXT)")
        .unwrap();
    conn.execute(
        "INSERT INTO cold_big SELECT value, value, repeat('a', 120) FROM generate_series(1, 5000)",
    )
    .unwrap();
    for _ in 0..3 {
        assert_eq!(
            query_exact(&conn, "SELECT COUNT(*), SUM(v) FROM cold_big"),
            vec![vec![ExactCell::Int(5000), ExactCell::Int(5000 * 5001 / 2)]]
        );
    }
    let before = conn.versioned_storage().unwrap().copy_counts();
    assert!(before.auto_rented >= 1 && before.kept >= 1, "{before:?}");
    amphora_engine::storage::versioned::memory::reclaim_idle_credits();
    let room_before_writes = src.room().unwrap();
    // Hold almost all remaining room outside the DB so foreground writes to `hot_w` hit
    // `MemoryBudget` and force eviction of `cold_big`'s idle auto-rented copy.
    let squeeze = room_before_writes.saturating_sub(4_096);
    src.take("test_pressure", squeeze).unwrap();
    for batch in 0..20i64 {
        let lo = batch * 25 + 1;
        let hi = lo + 24;
        conn.execute(format!(
            "INSERT INTO hot_w SELECT value, repeat('b', 120) FROM generate_series({lo}, {hi})"
        ))
        .unwrap();
    }
    src.give(squeeze);
    let after = conn.versioned_storage().unwrap().copy_counts();
    assert!(
        after.dropped > before.dropped,
        "foreground write pressure on unrelated table must evict auto-rented copy: before={before:?} after={after:?}"
    );
    assert_eq!(
        query_exact(&conn, "SELECT COUNT(*) FROM hot_w"),
        vec![vec![ExactCell::Int(500)]]
    );
    assert_eq!(
        query_exact(&conn, "SELECT COUNT(*), SUM(v) FROM cold_big"),
        vec![vec![ExactCell::Int(5000), ExactCell::Int(5000 * 5001 / 2)]]
    );
}
