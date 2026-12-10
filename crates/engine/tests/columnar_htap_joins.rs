//! Comprehensive HTAP columnar integration suite (`W4-B6a`):
//! 1. Budget-bounded 2-competitive auto-renting on plain non-`COLUMNAR` tables (both SQLite 3.54.1
//!    and PostgreSQL 19.0), eviction under tight `MemoryBudget`, zero leaked budget bytes, and zero
//!    auto-renting on pure OLTP point lookups.
//! 2. Lifted `Skip::Rows` and `Skip::Body` barriers (projected row streams, ORDER BY/LIMIT,
//!    expressions/CASE/aggregates) with non-vacuous counters and bit-exact row-store VDBE parity.
//! 3. Lifted `Skip::Join` + `RPT+` semi-join Bloom pushdown directly into `columns/scan.rs` across
//!    2-way, 3-way star, and 3-way chain joins (NULLs, duplicates, integer/float coercion, empty
//!    build sides, skewed keys, composite keys) under both `ParallelMode::Off` and `ParallelMode::On`.
//! 4. Lifted `Skip::Transaction` via uncommitted write-set overlays (`INSERT`/`UPDATE`/`DELETE`,
//!    `SAVEPOINT`/`ROLLBACK TO`/`ROLLBACK`/`COMMIT`) with bit-exact parity and strict MVCC snapshot
//!    isolation on concurrent readers.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::morsel::ParallelMode;
use amphora_engine::storage::versioned::columns::BLOCKS;
use amphora_engine::storage::versioned::memory::{Capped, Source};
use amphora_engine::storage::versioned::switch::Level;
use amphora_engine::{
    BudgetFull, ConnectOpts, Connection, Database, DatabaseOpts, Dialect, LimboError, MemoryIO,
    Numeric, OpenFlags, PostgresDialect, SqliteDialect, StarFilters, StepResult, Value, IO,
};
use std::num::NonZero;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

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

    fn int_ty(self) -> &'static str {
        match self {
            Self::Sqlite => "INTEGER",
            Self::Postgres => "BIGINT",
        }
    }

    fn real_ty(self) -> &'static str {
        match self {
            Self::Sqlite => "REAL",
            Self::Postgres => "DOUBLE PRECISION",
        }
    }
}

/// Memory source that refuses columnar block allocations so differential row-store oracles can
/// NEVER auto-rent or read a columnar copy (`oracle.copy_counts().copy == 0`).
struct RefusesBlocks {
    live: AtomicU64,
}

impl RefusesBlocks {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            live: AtomicU64::new(0),
        })
    }
}

impl Source for RefusesBlocks {
    fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
        if what == BLOCKS {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what,
                asked: bytes,
                held: 0,
                limit: 0,
            })));
        }
        self.live.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn give(&self, bytes: u64) {
        self.live.fetch_sub(bytes, Ordering::Relaxed);
    }

    fn room(&self) -> amphora_engine::Result<u64> {
        Ok(u64::MAX)
    }
}

/// Tracking capped source for verifying bounded memory eviction and zero leaked bytes on drop.
struct TrackedCapped {
    inner: Capped,
    live: AtomicU64,
    peak: AtomicU64,
    block_refusals: AtomicU64,
}

impl TrackedCapped {
    fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            inner: Capped::new(limit),
            live: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            block_refusals: AtomicU64::new(0),
        })
    }

    fn live(&self) -> u64 {
        self.live.load(Ordering::SeqCst)
    }

    fn peak(&self) -> u64 {
        self.peak.load(Ordering::SeqCst)
    }
}

impl Source for TrackedCapped {
    fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
        match self.inner.take(what, bytes) {
            Ok(()) => {
                let now = self.live.fetch_add(bytes, Ordering::SeqCst) + bytes;
                self.peak.fetch_max(now, Ordering::SeqCst);
                Ok(())
            }
            Err(err) => {
                if what == BLOCKS {
                    self.block_refusals.fetch_add(1, Ordering::SeqCst);
                }
                Err(err)
            }
        }
    }

    fn give(&self, bytes: u64) {
        self.inner.give(bytes);
        self.live.fetch_sub(bytes, Ordering::SeqCst);
    }

    fn room(&self) -> amphora_engine::Result<u64> {
        self.inner.room()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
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

fn open_db(
    dialect: EngineDialect,
    room: Option<Arc<dyn Source>>,
) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", dialect.make()).unwrap();
    let opts = ConnectOpts::new().with_versioned_storage();
    let opts = match room {
        Some(r) => opts.with_memory(r),
        None => opts,
    };
    let conn = db.connect(opts).unwrap();
    (db, conn)
}

fn open_pair(
    dialect: EngineDialect,
) -> (
    Arc<Database>,
    Arc<Connection>,
    Arc<Database>,
    Arc<Connection>,
) {
    let (db_htap, htap) = open_db(dialect, None);
    let (db_oracle, oracle) = open_db(dialect, Some(RefusesBlocks::new()));
    (db_htap, htap, db_oracle, oracle)
}

fn query_rows(conn: &Arc<Connection>, sql: &str) -> Vec<Vec<ExactCell>> {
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
    let mut rows = query_rows(conn, sql);
    rows.sort();
    rows
}

fn assert_oracle_never_copied(oracle: &Arc<Connection>, ctx: &str) {
    let c = oracle.versioned_storage().unwrap().copy_counts();
    assert_eq!(
        c.copy, 0,
        "{ctx}: row-store oracle must not read a copy: {c:?}"
    );
}

/// Plain non-`COLUMNAR` tables auto-rent columnar copies under bounded `MemoryBudget`,
/// evict cleanly under tight pressure without OOM or stale reads, release all budget bytes on
/// drop, and never auto-rent on pure OLTP PK point lookups.
#[test]
fn auto_rent_plain_tables_under_memory_budget_eviction_and_oltp_isolation() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_ty();
        let real_ty = dialect.real_ty();

        // A. Pure OLTP point lookups on a plain table must NEVER auto-rent a copy.
        {
            let (_db, conn) = open_db(dialect, None);
            conn.execute(format!(
                "CREATE TABLE oltp (id {int_ty} PRIMARY KEY, v {int_ty})"
            ))
            .unwrap();
            conn.execute("INSERT INTO oltp SELECT value, value * 3 FROM generate_series(1, 500)")
                .unwrap();
            for id in 1..=50 {
                let got = query_rows(&conn, &format!("SELECT v FROM oltp WHERE id = {id}"));
                assert_eq!(got, vec![vec![ExactCell::Int(id * 3)]]);
            }
            let counts = conn.versioned_storage().unwrap().copy_counts();
            assert_eq!(
                counts.auto_rented, 0,
                "{dialect:?}: pure OLTP point lookups must not auto-rent: {counts:?}"
            );
            assert_eq!(
                counts.kept, 0,
                "{dialect:?}: pure OLTP point lookups must keep 0 copies: {counts:?}"
            );
        }

        // B. Plain non-COLUMNAR table auto-rents under both ParallelMode::Off and On.
        for mode in [ParallelMode::Off, ParallelMode::On] {
            let (_db_h, htap, _db_o, oracle) = open_pair(dialect);
            htap.set_parallel_mode(mode);
            oracle.set_parallel_mode(ParallelMode::Off);
            let ddl = format!(
                "CREATE TABLE plain_t (id {int_ty} PRIMARY KEY, g {int_ty}, v {int_ty}, r {real_ty})"
            );
            htap.execute(&ddl).unwrap();
            oracle.execute(&ddl).unwrap();
            let fill = "INSERT INTO plain_t SELECT value, value % 11, (value * 17) % 1000, \
                (value % 97) * 0.5 FROM generate_series(1, 2000)";
            htap.execute(fill).unwrap();
            oracle.execute(fill).unwrap();

            let q = "SELECT g, COUNT(*), SUM(v), SUM(r) FROM plain_t WHERE v >= 100 GROUP BY g ORDER BY g";
            let want = query_rows(&oracle, q);
            for run in 0..8 {
                let got = query_rows(&htap, q);
                assert_eq!(got, want, "{dialect:?} {mode:?} run {run}");
            }
            let counts = htap.versioned_storage().unwrap().copy_counts();
            assert!(
                counts.auto_rented > 0 && counts.kept >= 1 && counts.copy > 0,
                "{dialect:?} {mode:?}: plain non-COLUMNAR table must auto-rent and serve from copy: {counts:?}"
            );
            assert_oracle_never_copied(&oracle, "auto-rent plain");
        }

        // C. Tight MemoryBudget forces clean eviction without OOM, stale data, or leaked bytes.
        let cap_bytes: u64 = 1_500_000;
        let tracked = TrackedCapped::new(cap_bytes);
        {
            let (_db_h, htap) = open_db(dialect, Some(tracked.clone()));
            let (_db_o, oracle) = open_db(dialect, Some(RefusesBlocks::new()));
            let ddl = |name: &str| {
                format!(
                    "CREATE TABLE {name} (id {int_ty} PRIMARY KEY, g {int_ty}, v {int_ty}, txt TEXT)"
                )
            };
            for tbl in ["t1", "t2", "t3"] {
                htap.execute(ddl(tbl)).unwrap();
                oracle.execute(ddl(tbl)).unwrap();
                let fill = format!(
                    "INSERT INTO {tbl} SELECT value, value % 8, value * 5, \
                     'payload-row-' || value FROM generate_series(1, 1500)"
                );
                htap.execute(&fill).unwrap();
                oracle.execute(&fill).unwrap();
            }
            for round in 0..4 {
                for tbl in ["t1", "t2", "t3"] {
                    let q = format!("SELECT g, COUNT(*), SUM(v) FROM {tbl} GROUP BY g ORDER BY g");
                    let want = query_rows(&oracle, &q);
                    assert_eq!(
                        query_rows(&htap, &q),
                        want,
                        "{dialect:?} tight-budget {tbl} round {round}"
                    );
                }
                // Mutate a table between rounds to verify zero stale reads under pressure.
                let upd = format!("UPDATE t1 SET v = v + 1 WHERE id <= {}", (round + 1) * 20);
                htap.execute(&upd).unwrap();
                oracle.execute(&upd).unwrap();
            }
            assert!(
                tracked.peak() <= cap_bytes,
                "{dialect:?}: peak {} exceeded cap {cap_bytes}",
                tracked.peak()
            );
            let c = htap.versioned_storage().unwrap().copy_counts();
            assert!(
                c.kept > 0 || c.dropped > 0,
                "{dialect:?}: tight-budget run must attempt rent/eviction: {c:?}"
            );
            assert_oracle_never_copied(&oracle, "tight-budget");
        }
        assert_eq!(
            tracked.live(),
            0,
            "{dialect:?}: MemoryBudget must release all bytes after Database drop"
        );
    }
}

/// Lifted `Skip::Rows` and `Skip::Body`: projected row streams, ORDER BY/LIMIT, and
/// general expression/CASE aggregates served directly from columnar copies with bit-exact parity.
#[test]
fn lifted_skip_rows_and_body_with_differential_parity() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_ty();
        let real_ty = dialect.real_ty();
        for mode in [ParallelMode::On, ParallelMode::Off] {
            let (_db_h, htap, _db_o, oracle) = open_pair(dialect);
            htap.set_parallel_mode(mode);
            oracle.set_parallel_mode(ParallelMode::Off);

            let ddl = format!(
                "CREATE TABLE items (id {int_ty} PRIMARY KEY, g {int_ty}, k {int_ty}, \
                 v {int_ty}, r {real_ty}, flag {int_ty})"
            );
            htap.execute(&ddl).unwrap();
            oracle.execute(&ddl).unwrap();

            let fill = "INSERT INTO items SELECT value, value % 9, (value * 13) % 500, \
                CASE WHEN value % 15 = 0 THEN NULL ELSE ((value * 29) % 400) - 200 END, \
                CASE WHEN value % 19 = 0 THEN NULL ELSE ((value % 80) * 0.25) - 5.0 END, \
                value % 2 FROM generate_series(1, 2000)";
            htap.execute(fill).unwrap();
            oracle.execute(fill).unwrap();

            let queries = [
                // Projected rows + ORDER BY + LIMIT (exercises Skip::Rows lift).
                "SELECT id, k, v, r FROM items WHERE k >= 100 AND k <= 220 ORDER BY v DESC, id ASC LIMIT 30",
                // Projected rows without LIMIT (exercises Skip::Rows lift).
                "SELECT id, g, v FROM items WHERE k BETWEEN 5 AND 15 ORDER BY id",
                // Projected rows with LIMIT 0 and empty filter.
                "SELECT id, v FROM items WHERE k > 9999 ORDER BY id LIMIT 10",
                "SELECT id, v FROM items ORDER BY id LIMIT 0",
                // General expression/CASE body aggregate (exercises Skip::Body lift).
                "SELECT g, COUNT(*), SUM(CASE WHEN flag = 1 THEN v * 3 + 7 ELSE COALESCE(v, 0) - 5 END) \
                 FROM items WHERE k >= 20 GROUP BY g ORDER BY g",
                // Expression body with NULLS LAST / NULLS FIRST ordering.
                "SELECT g, COUNT(*), SUM(CASE WHEN r > 0.0 THEN r ELSE 0.0 END), MAX(v + k) \
                 FROM items GROUP BY g ORDER BY g DESC NULLS LAST",
            ];

            for q in queries {
                let want = query_rows(&oracle, q);
                // Warm auto-rent then verify repeated copy-served execution.
                for run in 0..6 {
                    let got = query_rows(&htap, q);
                    assert_eq!(got, want, "{dialect:?} {mode:?} run {run}: {q}");
                }
            }

            let c = htap.versioned_storage().unwrap().copy_counts();
            assert!(
                c.copy > 0 && c.auto_rented > 0,
                "{dialect:?} {mode:?}: expected auto-rented copy reads: {c:?}"
            );
            assert_eq!(
                c.skipped_rows, 0,
                "{dialect:?} {mode:?}: Skip::Rows must be lifted: {c:?}"
            );
            assert_eq!(
                c.skipped_body, 0,
                "{dialect:?} {mode:?}: Skip::Body must be lifted: {c:?}"
            );
            assert!(
                c.rows_served > 0,
                "{dialect:?} {mode:?}: expected rows_served > 0: {c:?}"
            );
            if mode == ParallelMode::On {
                assert!(
                    c.body_served > 0,
                    "{dialect:?} {mode:?}: expected body_served > 0: {c:?}"
                );
            }
            assert_oracle_never_copied(&oracle, "rows_and_body");
        }
    }
}

/// Multi-way joins (2-way, 3-way star, 3-way chain) + `RPT+` semi-join Bloom pushdown directly
/// into `columns/scan.rs` across NULLs, duplicates, type coercions, empty build sides, skewed
/// keys, and composite keys — proving rejections happen inside columnar scan before materialization.
#[test]
fn multiway_joins_and_rpt_bloom_pushdown_in_columnar_scan() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_ty();
        let real_ty = dialect.real_ty();
        for mode in [ParallelMode::Off, ParallelMode::On] {
            let (_db_h, htap, _db_o, oracle) = open_pair(dialect);
            htap.set_parallel_mode(mode);
            htap.set_star_filters(StarFilters::Always);
            oracle.set_parallel_mode(ParallelMode::Off);
            oracle.set_star_filters(StarFilters::Off);

            let ddls = [
                format!(
                    "CREATE TABLE fact (id {int_ty} PRIMARY KEY, k1 {int_ty}, k2 {int_ty}, \
                     ck1 {int_ty}, ck2 {int_ty}, kf {real_ty}, val {int_ty})"
                ),
                format!(
                    "CREATE TABLE d1 (id {int_ty} PRIMARY KEY, k1 {int_ty}, tag {int_ty}, w {int_ty})"
                ),
                format!(
                    "CREATE TABLE d2 (id {int_ty} PRIMARY KEY, k2 {int_ty}, tier {int_ty}, w {int_ty})"
                ),
                format!(
                    "CREATE TABLE chain_mid (id {int_ty} PRIMARY KEY, k1 {int_ty}, mid_k {int_ty}, w {int_ty})"
                ),
                format!(
                    "CREATE TABLE chain_top (id {int_ty} PRIMARY KEY, mid_k {int_ty}, active {int_ty})"
                ),
                format!(
                    "CREATE TABLE d_comp (id {int_ty} PRIMARY KEY, ck1 {int_ty}, ck2 {int_ty}, bonus {int_ty})"
                ),
            ];
            for ddl in &ddls {
                htap.execute(ddl).unwrap();
                oracle.execute(ddl).unwrap();
            }

            // Populate fact with skewed keys, NULL keys, duplicates, and wide numeric range.
            let fills = [
                "INSERT INTO fact SELECT value, \
                    CASE WHEN value % 20 = 0 THEN NULL WHEN value % 7 = 0 THEN 42 ELSE (value % 500) + 1 END, \
                    CASE WHEN value % 23 = 0 THEN NULL ELSE (value % 400) + 1 END, \
                    (value % 50) + 1, (value % 20) + 1, \
                    CASE WHEN value % 11 = 0 THEN NULL ELSE CAST((value % 100) + 1 AS DOUBLE PRECISION) END, \
                    (value * 7) % 1000 \
                 FROM generate_series(1, 3000)",
                // Selective d1 (includes NULLs + duplicates on k1 = 42).
                "INSERT INTO d1 SELECT value, \
                    CASE WHEN value % 10 = 0 THEN NULL WHEN value <= 3 THEN 42 ELSE value END, \
                    value % 5, value * 2 FROM generate_series(1, 200)",
                // Selective d2.
                "INSERT INTO d2 SELECT value, \
                    CASE WHEN value % 12 = 0 THEN NULL ELSE value END, \
                    value % 8, value * 3 FROM generate_series(1, 200)",
                // Chain mid & top for 3-way chain join.
                "INSERT INTO chain_mid SELECT value, value, (value % 40) + 1, value + 10 \
                 FROM generate_series(1, 120)",
                "INSERT INTO chain_top SELECT value, value, value % 4 FROM generate_series(1, 40)",
                // Composite-key dimension table.
                "INSERT INTO d_comp SELECT value, (value % 10) + 1, (value % 5) + 1, value * 5 \
                 FROM generate_series(1, 25)",
            ];
            let sqlite_fills: Vec<String> = fills
                .iter()
                .map(|s| {
                    if dialect == EngineDialect::Sqlite {
                        s.replace("DOUBLE PRECISION", "REAL")
                    } else {
                        (*s).to_owned()
                    }
                })
                .collect();
            for sql in &sqlite_fills {
                htap.execute(sql).unwrap();
                oracle.execute(sql).unwrap();
            }

            // Warm auto-rent on plain tables via full scans before measuring join Bloom pushdown.
            for tbl in ["fact", "d1", "d2", "chain_mid", "chain_top", "d_comp"] {
                let warm = format!("SELECT COUNT(*) FROM {tbl}");
                for _ in 0..4 {
                    assert_eq!(query_rows(&htap, &warm), query_rows(&oracle, &warm));
                }
            }

            let join_queries: Vec<(&str, &str)> = vec![
                // 2-way selective join with NULLs and duplicates on both sides.
                (
                    "2way_selective",
                    "SELECT COUNT(*), SUM(fact.val), SUM(d1.w) \
                     FROM fact JOIN d1 ON fact.k1 = d1.k1 WHERE d1.tag = 1",
                ),
                // 3-way star join (selective d1 + d2 pushed into fact).
                (
                    "3way_star",
                    "SELECT d1.tag, COUNT(*), SUM(fact.val + d1.w + d2.w) \
                     FROM fact JOIN d1 ON fact.k1 = d1.k1 JOIN d2 ON fact.k2 = d2.k2 \
                     WHERE d1.tag < 2 AND d2.tier = 0 GROUP BY d1.tag ORDER BY d1.tag",
                ),
                // 3-way chain join (fact -> chain_mid -> chain_top).
                (
                    "3way_chain",
                    "SELECT COUNT(*), SUM(fact.val), SUM(chain_mid.w) \
                     FROM fact JOIN chain_mid ON fact.k1 = chain_mid.k1 \
                     JOIN chain_top ON chain_mid.mid_k = chain_top.mid_k \
                     WHERE chain_top.active = 0",
                ),
                // Composite multi-column equi-join keys.
                (
                    "composite_key",
                    "SELECT COUNT(*), SUM(fact.val + d_comp.bonus) \
                     FROM fact JOIN d_comp ON fact.ck1 = d_comp.ck1 AND fact.ck2 = d_comp.ck2 \
                     WHERE d_comp.bonus <= 60",
                ),
                // Empty build side (whole-granule Bloom exclusion via Store::NoKeys!).
                (
                    "empty_build",
                    "SELECT COUNT(*), SUM(fact.val) \
                     FROM fact JOIN d1 ON fact.k1 = d1.k1 WHERE d1.tag = 999",
                ),
                // Disjoint numeric range on build side (whole-granule Bloom range skip!).
                (
                    "disjoint_range",
                    "SELECT COUNT(*), SUM(fact.val) \
                     FROM fact JOIN d1 ON fact.k1 = d1.k1 WHERE d1.k1 > 10000",
                ),
                // Projected join row output with ORDER BY + LIMIT.
                (
                    "join_rows_projected",
                    "SELECT fact.id, fact.k1, d1.w FROM fact JOIN d1 ON fact.k1 = d1.k1 \
                     WHERE d1.tag = 2 ORDER BY fact.id LIMIT 40",
                ),
            ];

            let before = htap.versioned_storage().unwrap().copy_counts();
            for (name, sql) in &join_queries {
                let want = query_sorted(&oracle, sql);
                for run in 0..3 {
                    let got = query_sorted(&htap, sql);
                    assert_eq!(got, want, "{dialect:?} {mode:?} {name} run {run}");
                }
            }

            // SQLite integer/float join coercion check (`10` == `10.0`).
            if dialect == EngineDialect::Sqlite {
                let coerce_sql = "SELECT COUNT(*), SUM(fact.val) \
                    FROM fact JOIN d1 ON fact.kf = d1.k1 WHERE d1.tag = 1";
                let want = query_rows(&oracle, coerce_sql);
                for run in 0..3 {
                    assert_eq!(
                        query_rows(&htap, coerce_sql),
                        want,
                        "sqlite {mode:?} int_float_coercion run {run}"
                    );
                }
            }

            let after = htap.versioned_storage().unwrap().copy_counts();
            assert_eq!(
                after.skipped_join, before.skipped_join,
                "{dialect:?} {mode:?}: Skip::Join must be lifted on eligible OLAP joins: {after:?}"
            );
            assert!(
                after.joins_served > before.joins_served,
                "{dialect:?} {mode:?}: joins_served must grow: before={before:?} after={after:?}"
            );
            assert!(
                after.bloom_probes > before.bloom_probes,
                "{dialect:?} {mode:?}: RPT+ Bloom probes must execute inside columns/scan.rs: {after:?}"
            );
            assert!(
                after.bloom_rejects > before.bloom_rejects,
                "{dialect:?} {mode:?}: RPT+ Bloom rejects must prune rows inside columns/scan.rs: {after:?}"
            );
            assert!(
                after.bloom_skipped_granules > before.bloom_skipped_granules,
                "{dialect:?} {mode:?}: empty/disjoint build must skip whole granules via BloomPushdown::excludes: {after:?}"
            );
            assert_oracle_never_copied(&oracle, "multiway_joins");
        }
    }
}

/// Lifted `Skip::Transaction`: read-your-own-writes `INSERT`/`UPDATE`/`DELETE` +
/// `SAVEPOINT`/`ROLLBACK TO`/`ROLLBACK`/`COMMIT` inside active transactions, verified bit-for-bit
/// against row-store VDBE AND verified for strict MVCC isolation on a concurrent reader snapshot.
#[test]
fn lifted_skip_transaction_overlay_savepoints_and_mvcc_isolation() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_ty();
        let (db_h, htap, _db_o, oracle) = open_pair(dialect);
        let concurrent_reader = db_h
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();

        let ddl = format!(
            "CREATE TABLE ledger (id {int_ty} PRIMARY KEY, acct {int_ty}, amt {int_ty}, note TEXT)"
        );
        htap.execute(&ddl).unwrap();
        oracle.execute(&ddl).unwrap();
        let fill = "INSERT INTO ledger SELECT value, value % 10, value * 10, 'init' \
                    FROM generate_series(1, 1000)";
        htap.execute(fill).unwrap();
        oracle.execute(fill).unwrap();

        let agg_q = "SELECT acct, COUNT(*), SUM(amt), MIN(amt), MAX(amt) \
                     FROM ledger WHERE amt >= 0 GROUP BY acct ORDER BY acct";
        let rows_q = "SELECT id, acct, amt, note FROM ledger \
                      WHERE id IN (1, 5, 10, 500, 1001, 1002, 1003) ORDER BY id";

        // Warm auto-rented copy on plain table before transaction.
        let baseline_agg = query_rows(&oracle, agg_q);
        let baseline_rows = query_rows(&oracle, rows_q);
        for _ in 0..5 {
            assert_eq!(query_rows(&htap, agg_q), baseline_agg);
            assert_eq!(query_rows(&htap, rows_q), baseline_rows);
        }
        assert!(
            htap.versioned_storage().unwrap().copy_counts().kept >= 1,
            "{dialect:?}: copy must be resident before transaction overlay test"
        );

        let before = htap.versioned_storage().unwrap().copy_counts();

        // Active transaction with INSERT, UPDATE, DELETE, SAVEPOINT, ROLLBACK TO, ROLLBACK.
        for c in [&htap, &oracle] {
            c.execute("BEGIN").unwrap();
            c.execute(
                "INSERT INTO ledger VALUES (1001, 3, 7777, 'ins1'), (1002, 4, NULL, 'ins_null')",
            )
            .unwrap();
            c.execute("UPDATE ledger SET amt = 9999, note = 'upd1' WHERE id = 5")
                .unwrap();
            c.execute("DELETE FROM ledger WHERE id = 10").unwrap();
        }
        assert_eq!(
            query_rows(&htap, agg_q),
            query_rows(&oracle, agg_q),
            "{dialect:?}: uncommitted agg mismatch"
        );
        assert_eq!(
            query_rows(&htap, rows_q),
            query_rows(&oracle, rows_q),
            "{dialect:?}: uncommitted rows mismatch"
        );
        // Concurrent reader must see ZERO uncommitted writes (strict MVCC snapshot isolation!).
        assert_eq!(
            query_rows(&concurrent_reader, agg_q),
            baseline_agg,
            "{dialect:?}: concurrent reader saw uncommitted writes!"
        );
        assert_eq!(
            query_rows(&concurrent_reader, rows_q),
            baseline_rows,
            "{dialect:?}: concurrent reader saw uncommitted rows!"
        );

        // Savepoint + more writes + ROLLBACK TO savepoint.
        for c in [&htap, &oracle] {
            c.execute("SAVEPOINT sp1").unwrap();
            c.execute("INSERT INTO ledger VALUES (1003, 9, 5555, 'sp_ins')")
                .unwrap();
            c.execute("UPDATE ledger SET amt = 1, note = 'sp_upd' WHERE id = 500")
                .unwrap();
            c.execute("DELETE FROM ledger WHERE id = 1").unwrap();
        }
        assert_eq!(
            query_rows(&htap, agg_q),
            query_rows(&oracle, agg_q),
            "{dialect:?}: savepoint active agg mismatch"
        );
        assert_eq!(
            query_rows(&htap, rows_q),
            query_rows(&oracle, rows_q),
            "{dialect:?}: savepoint active rows mismatch"
        );

        for c in [&htap, &oracle] {
            c.execute("ROLLBACK TO sp1").unwrap();
            c.execute("RELEASE sp1").unwrap();
        }
        assert_eq!(
            query_rows(&htap, agg_q),
            query_rows(&oracle, agg_q),
            "{dialect:?}: post-ROLLBACK TO sp1 agg mismatch"
        );
        assert_eq!(
            query_rows(&htap, rows_q),
            query_rows(&oracle, rows_q),
            "{dialect:?}: post-ROLLBACK TO sp1 rows mismatch"
        );

        // Full ROLLBACK returns cleanly to baseline.
        for c in [&htap, &oracle] {
            c.execute("ROLLBACK").unwrap();
        }
        assert_eq!(query_rows(&htap, agg_q), baseline_agg);
        assert_eq!(query_rows(&htap, rows_q), baseline_rows);

        // Second transaction with COMMIT makes overlay writes durable & visible to both readers.
        for c in [&htap, &oracle] {
            c.execute("BEGIN").unwrap();
            c.execute("INSERT INTO ledger VALUES (1001, 3, 8888, 'committed_ins')")
                .unwrap();
            c.execute("UPDATE ledger SET amt = 1234, note = 'committed_upd' WHERE id = 5")
                .unwrap();
            c.execute("DELETE FROM ledger WHERE id = 10").unwrap();
        }
        assert_eq!(query_rows(&htap, agg_q), query_rows(&oracle, agg_q));
        for c in [&htap, &oracle] {
            c.execute("COMMIT").unwrap();
        }
        let committed_agg = query_rows(&oracle, agg_q);
        let committed_rows = query_rows(&oracle, rows_q);
        assert_eq!(query_rows(&htap, agg_q), committed_agg);
        assert_eq!(query_rows(&htap, rows_q), committed_rows);
        assert_eq!(query_rows(&concurrent_reader, agg_q), committed_agg);
        assert_eq!(query_rows(&concurrent_reader, rows_q), committed_rows);

        let after = htap.versioned_storage().unwrap().copy_counts();
        assert_eq!(
            after.skipped_transaction, before.skipped_transaction,
            "{dialect:?}: Skip::Transaction must be lifted: {after:?}"
        );
        assert!(
            after.txn_overlays > before.txn_overlays,
            "{dialect:?}: txn_overlays counter must advance on active-txn copy reads: {after:?}"
        );
        assert!(
            after.copy > before.copy,
            "{dialect:?}: active-txn reads must be answered by columnar copy: {after:?}"
        );
        assert_oracle_never_copied(&oracle, "txn_overlay");
    }
}

struct SwitchableColSource {
    inner: Capped,
    fail_col: AtomicBool,
    col_refusals: AtomicU64,
}

impl SwitchableColSource {
    fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            inner: Capped::new(limit),
            fail_col: AtomicBool::new(false),
            col_refusals: AtomicU64::new(0),
        })
    }
}

impl Source for SwitchableColSource {
    fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
        if self.fail_col.load(Ordering::SeqCst) && (what == BLOCKS || what == "column copy queue") {
            self.col_refusals.fetch_add(1, Ordering::SeqCst);
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what,
                asked: bytes,
                held: 0,
                limit: 0,
            })));
        }
        self.inner.take(what, bytes)
    }

    fn give(&self, bytes: u64) {
        self.inner.give(bytes);
    }

    fn room(&self) -> amphora_engine::Result<u64> {
        if self.fail_col.load(Ordering::SeqCst) {
            return Ok(0);
        }
        self.inner.room()
    }
}

fn param_placeholder(dialect: EngineDialect, idx: usize) -> String {
    match dialect {
        EngineDialect::Sqlite => format!("?{idx}"),
        EngineDialect::Postgres => format!("${idx}"),
    }
}

fn promote_account_escrow(db: &Arc<Database>, dialect: EngineDialect, row_id: i64) {
    let sql = format!(
        "UPDATE accounts SET bal = bal + {} WHERE id = {}",
        param_placeholder(dialect, 1),
        param_placeholder(dialect, 2)
    );
    let barrier = Arc::new(Barrier::new(2));
    let (db1, db2) = (Arc::clone(db), Arc::clone(db));
    let (b1, b2) = (Arc::clone(&barrier), Arc::clone(&barrier));
    let (sql1, sql2) = (sql.clone(), sql.clone());
    let t1 = std::thread::spawn(move || {
        let c = db1
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let _ = query_rows(&c, "SELECT bal FROM accounts WHERE id = 1");
        c.execute("BEGIN").unwrap();
        let mut s = c.prepare(&sql1).unwrap();
        s.bind_at(NonZero::new(1).unwrap(), Value::from_i64(10))
            .unwrap();
        s.bind_at(NonZero::new(2).unwrap(), Value::from_i64(row_id))
            .unwrap();
        s.run_with_row_callback(|_| Ok(())).unwrap();
        b1.wait();
        b1.wait();
        c.execute("COMMIT").unwrap();
    });
    let t2 = std::thread::spawn(move || {
        let c = db2
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let _ = query_rows(&c, "SELECT bal FROM accounts WHERE id = 1");
        b2.wait();
        let mut s = c.prepare(&sql2).unwrap();
        s.bind_at(NonZero::new(1).unwrap(), Value::from_i64(1))
            .unwrap();
        s.bind_at(NonZero::new(2).unwrap(), Value::from_i64(row_id))
            .unwrap();
        assert!(s.run_with_row_callback(|_| Ok(())).is_err());
        b2.wait();
    });
    t1.join().unwrap();
    t2.join().unwrap();
    let v = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let _ = query_rows(&v, "SELECT bal FROM accounts WHERE id = 1");
    let before = v.versioned_storage().unwrap().escrow_direct_hits();
    let mut s = v.prepare(&sql).unwrap();
    s.bind_at(NonZero::new(1).unwrap(), Value::from_i64(5))
        .unwrap();
    s.bind_at(NonZero::new(2).unwrap(), Value::from_i64(row_id))
        .unwrap();
    s.run_with_row_callback(|_| Ok(())).unwrap();
    assert!(v.versioned_storage().unwrap().escrow_direct_hits() > before);
}

/// Regression test for V1 #1 + `direct_plan_oltp`: pure read-only `SELECT`s and an escrow-holding
/// writer's own `SELECT`s on a plain table with active escrow never fail with `WriteWriteConflict`
/// and never quiesce the active escrow tree.
#[test]
fn w4_b6a_fix_escrow_auto_rent_never_conflicts_or_quiesces() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        for mode in [ParallelMode::Off, ParallelMode::On] {
            let (db, setup) = open_db(dialect, None);
            let int_ty = dialect.int_ty();
            setup
                .execute(format!(
                    "CREATE TABLE accounts (id {int_ty} PRIMARY KEY, bal {int_ty})"
                ))
                .unwrap();
            setup
                .execute("INSERT INTO accounts SELECT value, 1000 FROM generate_series(1, 200)")
                .unwrap();
            promote_account_escrow(&db, dialect, 1);

            let writer = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            let reader = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            reader.set_parallel_mode(mode);

            let _ = query_rows(&writer, "SELECT bal FROM accounts WHERE id = 1");
            writer.execute("BEGIN").unwrap();
            let upd = format!(
                "UPDATE accounts SET bal = bal + {} WHERE id = {}",
                param_placeholder(dialect, 1),
                param_placeholder(dialect, 2)
            );
            let mut s = writer.prepare(&upd).unwrap();
            s.bind_at(NonZero::new(1).unwrap(), Value::from_i64(7))
                .unwrap();
            s.bind_at(NonZero::new(2).unwrap(), Value::from_i64(1))
                .unwrap();
            s.run_with_row_callback(|_| Ok(())).unwrap();

            for _ in 0..3 {
                let got = query_rows(&reader, "SELECT COUNT(*), SUM(bal) FROM accounts");
                assert_eq!(got[0][0], ExactCell::Int(200));
            }
            if mode == ParallelMode::Off {
                for _ in 0..3 {
                    let got = query_rows(&writer, "SELECT id, bal FROM accounts");
                    assert_eq!(got.len(), 200);
                }
            }
            writer.execute("ROLLBACK").unwrap();

            // Active escrow remained intact and unquiesced.
            let hits_before = reader.versioned_storage().unwrap().escrow_direct_hits();
            let mut s2 = reader.prepare(&upd).unwrap();
            s2.bind_at(NonZero::new(1).unwrap(), Value::from_i64(2))
                .unwrap();
            s2.bind_at(NonZero::new(2).unwrap(), Value::from_i64(1))
                .unwrap();
            s2.run_with_row_callback(|_| Ok(())).unwrap();
            assert_eq!(
                reader.versioned_storage().unwrap().escrow_direct_hits(),
                hits_before + 1,
                "{dialect:?} {mode:?}: read-only SELECT must never quiesce escrow"
            );
        }
    }
}

/// Regression test for unanimous V1 #2 + V2 #2: `ColumnarCursorWalk::Scanning` records its SSI
/// read span eagerly in `try_open` so early `Statement` drop and `Statement::reset()` both reject
/// `SERIALIZABLE` write skew identically to the row-store oracle.
#[test]
fn w4_b6a_fix_columnar_walk_early_drop_and_reset_preserve_ssi() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_ty();
        for use_reset in [false, true] {
            let run = |refuse_blocks: bool| -> (bool, u64) {
                let src = refuse_blocks.then(|| RefusesBlocks::new() as Arc<dyn Source>);
                let (db, setup) = open_db(dialect, src.clone());
                setup.set_parallel_mode(ParallelMode::Off);
                setup
                    .execute(format!(
                        "CREATE TABLE doctors (id {int_ty} PRIMARY KEY, on_call {int_ty})"
                    ))
                    .unwrap();
                setup
                    .execute("INSERT INTO doctors VALUES (1, 1), (2, 1), (3, 0)")
                    .unwrap();
                for _ in 0..4 {
                    let _ = query_rows(&setup, "SELECT id, on_call FROM doctors");
                }
                let copy_count = setup.versioned_storage().unwrap().copy_counts().copy;

                let make_conn = || {
                    let mut opts = ConnectOpts::new().with_versioned_storage();
                    if let Some(s) = &src {
                        opts = opts.with_memory(Arc::clone(s));
                    }
                    let c = db.connect(opts).unwrap();
                    c.set_isolation(Level::Serializable);
                    c.set_parallel_mode(ParallelMode::Off);
                    c
                };
                let t1 = make_conn();
                let t2 = make_conn();
                t1.execute("BEGIN").unwrap();
                t2.execute("BEGIN").unwrap();

                for t in [&t1, &t2] {
                    let mut stmt = t
                        .prepare("SELECT id, on_call FROM doctors WHERE on_call = 1")
                        .unwrap();
                    assert!(matches!(stmt.step().unwrap(), StepResult::Row));
                    assert!(matches!(stmt.step().unwrap(), StepResult::Row));
                    if use_reset {
                        stmt.reset().unwrap();
                    }
                }
                t1.execute("UPDATE doctors SET on_call = 0 WHERE id = 1")
                    .unwrap();
                let c1 = t1.execute("COMMIT");
                t2.execute("UPDATE doctors SET on_call = 0 WHERE id = 2")
                    .unwrap();
                let c2 = t2.execute("COMMIT");
                (c1.is_ok() && c2.is_ok(), copy_count)
            };
            let (oracle_both_ok, oracle_copy) = run(true);
            let (htap_both_ok, htap_copy) = run(false);
            assert_eq!(oracle_copy, 0);
            assert!(htap_copy > 0);
            assert!(
                !oracle_both_ok,
                "{dialect:?} reset={use_reset}: oracle must reject write skew"
            );
            assert!(
                !htap_both_ok,
                "{dialect:?} reset={use_reset}: ColumnarCursorWalk must reject write skew"
            );
        }
    }
}

/// Regression test for V2 #1 (`RIGHT JOIN` unmatched rows via `Gosub`) and V2 #3 (`VIRTUAL`
/// generated column preceding `INTEGER PRIMARY KEY` and `REAL` columns).
#[test]
fn w4_b6a_fix_right_join_gosub_and_virtual_generated_column_parity() {
    // 1. 3-table RIGHT JOIN unmatched rows (Gosub body_label outside loop): non-PK cols intact.
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_ty();
        for mode in [ParallelMode::Off, ParallelMode::On] {
            let (_db_h, htap, _db_o, oracle) = open_pair(dialect);
            htap.set_parallel_mode(mode);
            oracle.set_parallel_mode(ParallelMode::Off);
            for c in [&htap, &oracle] {
                c.execute(format!("CREATE TABLE c (id {int_ty} PRIMARY KEY, cv TEXT)"))
                    .unwrap();
                c.execute(format!(
                    "CREATE TABLE a (id {int_ty} PRIMARY KEY, k {int_ty}, av TEXT)"
                ))
                .unwrap();
                c.execute(format!(
                    "CREATE TABLE b (id {int_ty} PRIMARY KEY, bv TEXT, bw {int_ty})"
                ))
                .unwrap();
                c.execute("INSERT INTO c VALUES (1, 'c1'), (2, 'c2')")
                    .unwrap();
                c.execute("INSERT INTO a VALUES (1, 10, 'a1'), (2, 20, 'a2')")
                    .unwrap();
                c.execute(
                    "INSERT INTO b SELECT value, 'b_' || value, value * 100 FROM generate_series(1, 500)",
                )
                .unwrap();
                c.execute("ANALYZE").unwrap();
            }
            for tbl in ["c", "a", "b"] {
                let q = format!("SELECT id FROM {tbl}");
                for _ in 0..4 {
                    let _ = query_rows(&htap, &q);
                    let _ = query_rows(&oracle, &q);
                }
            }
            for q in [
                "SELECT c.id, a.id, b.id, b.bv, b.bw FROM c JOIN a ON c.id = a.id RIGHT JOIN b ON a.k = b.id ORDER BY b.id LIMIT 15",
                "SELECT DISTINCT c.id, a.id, b.id, b.bv, b.bw FROM c JOIN a ON c.id = a.id RIGHT JOIN b ON a.k = b.id ORDER BY b.id LIMIT 15",
            ] {
                assert_eq!(
                    query_rows(&htap, q),
                    query_rows(&oracle, q),
                    "{dialect:?} {mode:?}: RIGHT JOIN mismatch: {q}"
                );
            }
            assert_oracle_never_copied(&oracle, "right_join_gosub");
        }
    }

    // 2. VIRTUAL generated column preceding INTEGER PRIMARY KEY and REAL column.
    let open_gen = |refuse_blocks: bool| -> (Arc<Database>, Arc<Connection>) {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file_with_flags(
            io,
            ":memory:",
            OpenFlags::default(),
            DatabaseOpts::new().with_generated_columns(true),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let mut opts = ConnectOpts::new().with_versioned_storage();
        if refuse_blocks {
            opts = opts.with_memory(RefusesBlocks::new());
        }
        let c = db.connect(opts).unwrap();
        c.set_parallel_mode(ParallelMode::Off);
        (db, c)
    };
    let (_db1, htap) = open_gen(false);
    let (_db2, oracle) = open_gen(true);
    for c in [&htap, &oracle] {
        c.execute(
            "CREATE TABLE g (a INTEGER, v INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL, id INTEGER PRIMARY KEY, r REAL, s TEXT)",
        )
        .unwrap();
        c.execute(
            "INSERT INTO g (a, id, r, s) SELECT value, value + 1000, value * 1.5, 'txt_' || value FROM generate_series(1, 200)",
        )
        .unwrap();
    }
    for _ in 0..4 {
        let _ = query_rows(&htap, "SELECT a, id, r, s FROM g");
        let _ = query_rows(&oracle, "SELECT a, id, r, s FROM g");
    }
    let q = "SELECT a, v, id, r, s FROM g ORDER BY id LIMIT 5";
    assert_eq!(query_rows(&htap, q), query_rows(&oracle, q));
    assert_oracle_never_copied(&oracle, "virtual_generated");
}

/// Regression test for V1 #3 (`load_join_build_rows` upkeeps newly bought build copies and evicts
/// via `copies.let_go` on `catch_up()` `MemoryBudget` refusal) and V1 #4 + V2 #4 (`read_join`
/// iterative `O(depth)` cursor stack + tight-budget decline + `LIMIT 0`).
#[test]
fn w4_b6a_fix_join_build_eviction_upkeep_and_iterative_stack_budget() {
    // 1. Join-only build table runs upkeep so bought copy builds its generation.
    {
        let (_db_h, htap, _db_o, oracle) = open_pair(EngineDialect::Sqlite);
        htap.set_parallel_mode(ParallelMode::On);
        oracle.set_parallel_mode(ParallelMode::Off);
        for c in [&htap, &oracle] {
            c.execute("CREATE TABLE dim_build (id INTEGER PRIMARY KEY, k INTEGER, w INTEGER)")
                .unwrap();
            c.execute("CREATE TABLE fact (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)")
                .unwrap();
            c.execute(
                "INSERT INTO dim_build SELECT value, value, value * 2 FROM generate_series(1, 50)",
            )
            .unwrap();
            c.execute(
                "INSERT INTO fact SELECT value, (value % 50) + 1, value FROM generate_series(1, 500)",
            )
            .unwrap();
        }
        for _ in 0..4 {
            let _ = query_rows(&htap, "SELECT SUM(w) FROM dim_build");
        }
        let before = htap.versioned_storage().unwrap().copy_counts();
        let q = "SELECT COUNT(*), SUM(fact.v + dim_build.w) FROM dim_build JOIN fact ON dim_build.k = fact.k";
        let want = query_rows(&oracle, q);
        for _ in 0..5 {
            assert_eq!(query_rows(&htap, q), want);
        }
        let after = htap.versioned_storage().unwrap().copy_counts();
        assert!(
            after.kept == before.kept || after.build_rows > before.build_rows,
            "newly bought join build copy must run upkeep: before={before:?} after={after:?}"
        );
    }

    // 2. Build-side `catch_up()` MemoryBudget refusal evicts cleanly via `copies.let_go`.
    {
        let src = SwitchableColSource::new(64 * 1024 * 1024);
        let (_db, htap) = open_db(EngineDialect::Sqlite, Some(src.clone()));
        let (_db_o, oracle) = open_db(EngineDialect::Sqlite, Some(RefusesBlocks::new()));
        htap.set_parallel_mode(ParallelMode::On);
        oracle.set_parallel_mode(ParallelMode::Off);
        for c in [&htap, &oracle] {
            c.execute("CREATE TABLE dim_build (id INTEGER PRIMARY KEY, k INTEGER, w INTEGER)")
                .unwrap();
            c.execute("CREATE TABLE fact (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)")
                .unwrap();
            c.execute(
                "INSERT INTO dim_build SELECT value, value, value * 2 FROM generate_series(1, 50)",
            )
            .unwrap();
            c.execute(
                "INSERT INTO fact SELECT value, (value % 50) + 1, value FROM generate_series(1, 500)",
            )
            .unwrap();
        }
        for _ in 0..4 {
            let _ = query_rows(&htap, "SELECT SUM(v) FROM fact");
            let _ = query_rows(&htap, "SELECT SUM(w) FROM dim_build");
        }
        for c in [&htap, &oracle] {
            c.execute("UPDATE fact SET v = v + 1 WHERE id <= 25")
                .unwrap();
        }
        src.fail_col.store(true, Ordering::SeqCst);
        let before = htap.versioned_storage().unwrap().copy_counts();
        let q = "SELECT COUNT(*), SUM(fact.v + dim_build.w) FROM dim_build JOIN fact ON dim_build.k = fact.k";
        assert_eq!(query_rows(&htap, q), query_rows(&oracle, q));
        let after = htap.versioned_storage().unwrap().copy_counts();
        assert!(
            src.col_refusals.load(Ordering::SeqCst) > 0 && after.dropped > before.dropped,
            "build-side catch_up() refusal must call copies.let_go: before={before:?} after={after:?}"
        );
    }

    // 3. Multi-way many-to-many join uses O(depth) iterative cursor stack (no 60 MiB batch
    //    blow-up under 1 MiB budget) and cleanly declines when build tables exceed tight budget.
    {
        let (_db_h, htap, _db_o, oracle) = open_pair(EngineDialect::Sqlite);
        htap.set_parallel_mode(ParallelMode::On);
        oracle.set_parallel_mode(ParallelMode::Off);
        let pad = "x".repeat(512);
        for c in [&htap, &oracle] {
            c.execute("CREATE TABLE f (id INTEGER PRIMARY KEY, k INTEGER, pad TEXT)")
                .unwrap();
            c.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER, pad TEXT)")
                .unwrap();
            c.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER, pad TEXT)")
                .unwrap();
            c.execute(format!("INSERT INTO f VALUES (1, 1, '{pad}')"))
                .unwrap();
            c.execute(format!(
                "INSERT INTO a SELECT value, 1, '{pad}' FROM generate_series(1, 200)"
            ))
            .unwrap();
            c.execute(format!(
                "INSERT INTO b SELECT value, 1, '{pad}' FROM generate_series(1, 200)"
            ))
            .unwrap();
            c.execute("ANALYZE").unwrap();
        }
        for tbl in ["f", "a", "b"] {
            for _ in 0..4 {
                let _ = query_rows(&htap, &format!("SELECT SUM(k) FROM {tbl}"));
            }
        }
        let q = "SELECT COUNT(*) FROM f JOIN a ON f.k = a.k JOIN b ON f.k = b.k";
        let want = query_rows(&oracle, q);
        assert_eq!(want, vec![vec![ExactCell::Int(40_000)]]);

        // Under 1 MiB budget, O(depth) cursor stack fits easily (~250 KiB build + 32 B stack).
        htap.execute("PRAGMA cache_size = -1024").unwrap();
        let before_1m = htap.versioned_storage().unwrap().copy_counts();
        assert_eq!(query_rows(&htap, q), want);
        let after_1m = htap.versioned_storage().unwrap().copy_counts();
        assert!(
            after_1m.joins_served > before_1m.joins_served,
            "O(depth) cursor stack fits cleanly in 1 MiB budget: before={before_1m:?} after={after_1m:?}"
        );

        // Under minimum statement cache (800 KiB floor), expand BOTH `a` and `b` past 800 KiB
        // (~1.1 MiB each) so every join order has at least one oversized build table and
        // `read_join` declines cleanly to fallback without OOM while matching the row-store oracle.
        let big_pad = "x".repeat(4096);
        for c in [&htap, &oracle] {
            c.execute(format!(
                "INSERT INTO a SELECT value, 1, '{big_pad}' FROM generate_series(201, 450)"
            ))
            .unwrap();
            c.execute(format!(
                "INSERT INTO b SELECT value, 1, '{big_pad}' FROM generate_series(201, 450)"
            ))
            .unwrap();
        }
        let want_big = query_rows(&oracle, q);
        assert_eq!(want_big, vec![vec![ExactCell::Int(202_500)]]);
        htap.execute("PRAGMA cache_size = -128").unwrap();
        let before_tight = htap.versioned_storage().unwrap().copy_counts();
        assert_eq!(query_rows(&htap, q), want_big);
        let after_tight = htap.versioned_storage().unwrap().copy_counts();
        assert_eq!(
            after_tight.joins_served, before_tight.joins_served,
            "read_join must decline when build tables exceed tight statement budget"
        );

        // LIMIT 0 short-circuits without pushing rows.
        htap.execute("PRAGMA cache_size = -2048").unwrap();
        assert!(query_rows(&htap, "SELECT id, pad FROM a LIMIT 0").is_empty());
    }
}
