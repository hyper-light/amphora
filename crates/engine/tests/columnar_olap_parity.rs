//! Lane C3 (AC-T1.8): the Suite's five OLAP statements on a versioned storage's `COLUMNAR` table
//! answer bit for bit as SQLite's serial loop on the same rows undeclared, under the default
//! `RealSums::Serial`: REAL sums rounded by SQLite's compensated summation in row order, through
//! edge values (-0.0, f64::MAX, Inf + -Inf, subnormals, 2^53 + 1, i64's ends), NULLs, mixed
//! integers and REALs, empty, single-row and inverted ranges, writes between statements, and a
//! transaction's snapshot read while another connection writes. Whether the copy answered each
//! statement is asserted in-crate (`columns_sql.rs`, `c3_*`), where its counts are visible.

use amphora_engine::storage::versioned::columns::BLOCKS;
use amphora_engine::storage::versioned::memory::{Capped, Source};
use amphora_engine::{
    BudgetFull, ConnectOpts, Connection, Database, MemoryIO, Numeric, PostgresDialect, RealSums,
    SqliteDialect, Value,
};
use amphora_engine::{LimboError, IO};
use std::num::NonZero;
use std::sync::Arc;

struct RowOnlySource(Arc<Capped>);

impl Source for RowOnlySource {
    fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
        if what == BLOCKS {
            return Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what,
                asked: bytes,
                held: 0,
                limit: 0,
            })));
        }
        self.0.take(what, bytes)
    }

    fn give(&self, bytes: u64) {
        self.0.give(bytes);
    }

    fn room(&self) -> amphora_engine::Result<u64> {
        self.0.room()
    }
}

fn row_only_opts() -> ConnectOpts {
    ConnectOpts::new()
        .with_versioned_storage()
        .with_memory(Arc::new(RowOnlySource(Arc::new(Capped::new(u64::MAX / 2)))))
}

const ITEMS: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, price REAL, \
                     qty INTEGER, flag INTEGER, created INTEGER)";

/// The Suite's five OLAP statements on SQLite (bench/src/suite.rs).
const SUITE: [&str; 5] = [
    "SELECT COUNT(*) FROM items",
    "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp",
    "SELECT SUM(CASE WHEN flag THEN price ELSE 0 END), SUM(CASE WHEN qty > 50 THEN 1 ELSE 0 END) \
     FROM items WHERE id BETWEEN ? AND ?",
    "SELECT SUM(price), AVG(qty), MIN(created), MAX(created) FROM items WHERE id BETWEEN ? AND ?",
    "SELECT grp, COUNT(*), SUM(price) FROM items WHERE id BETWEEN ? AND ? GROUP BY grp",
];

/// Ranges: the whole table, a cancelling run, the infinities, one row, none, inverted.
const RANGES: [(i64, i64); 8] = [
    (i64::MIN, i64::MAX),
    (1, 3),
    (1, 2_000),
    (2_001, 2_020),
    (2_005, 2_005),
    (2_007, 2_008),
    (9_000, 9_999),
    (500, 100),
];

fn open(declared: bool) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let opts = if declared {
        ConnectOpts::new().with_versioned_storage()
    } else {
        row_only_opts()
    };
    let conn = db.connect(opts).unwrap();
    let ddl = if declared {
        format!("{ITEMS} COLUMNAR")
    } else {
        ITEMS.to_string()
    };
    conn.execute(ddl).unwrap();
    fill(&conn);
    (db, conn)
}

/// 2000 rows of cents and tenths, a KBN cancellation (1e16, 1.0, -1e16), then edge values.
fn fill(conn: &Arc<Connection>) {
    conn.execute(
        "INSERT INTO items SELECT value, value % 7, (value % 997) * 0.01 + 0.1, value % 100, \
         value % 2, 1700000000 + value * 7 FROM generate_series(4, 2000)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO items VALUES (1, 0, 1e16, 60, 1, 1), (2, 0, 1.0, 61, 1, 2), \
         (3, 0, -1e16, 62, 1, 3), \
         (2001, 8, -0.0, 51, 1, 10), (2002, 8, 1.7976931348623157e308, 52, 1, 11), \
         (2003, 8, 1.7976931348623157e308, 53, 0, 12), (2004, 8, -1.7976931348623157e308, 54, 1, 13), \
         (2005, 9, 4.9406564584124654e-324, 9007199254740993, 1, 14), \
         (2006, 9, 9007199254740993, 9223372036854775807, 1, 15), \
         (2007, 10, 9e999, 9223372036854775807, 1, 16), (2008, 10, -9e999, -9223372036854775808, 1, 17), \
         (2009, 11, NULL, NULL, NULL, NULL), (2010, 11, 2, 50, 2, 18), (2011, 11, 0.5, 49, 0, 19), \
         (2012, NULL, 3.25, 7, -1, 20), (2013, 12, -0.0, 0, 0, 21), (2014, 12, 0.1, 1, 1, 22), \
         (2015, 12, 0.2, 2, 1, 23), (2016, 12, 0.3, 3, 1, 24)",
    )
    .unwrap();
}

/// A statement's rows, each value as its type and bits (a REAL by `f64::to_bits`, so -0.0 and
/// 0.0 differ), or its error's kind.
fn answer(conn: &Arc<Connection>, sql: &str, params: &[i64]) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(kind)?;
    for (i, p) in params.iter().enumerate() {
        stmt.bind_at(NonZero::new(i + 1).unwrap(), Value::from_i64(*p))
            .map_err(kind)?;
    }
    let mut out = Vec::new();
    stmt.run_with_row_callback(|row| {
        out.push(row.get_values().map(bits).collect());
        Ok(())
    })
    .map_err(kind)?;
    Ok(out)
}

fn kind(e: LimboError) -> String {
    match e {
        LimboError::IntegerOverflow => "IntegerOverflow".into(),
        other => format!("{other:?}"),
    }
}

fn bits(v: &Value) -> String {
    match v {
        Value::Numeric(Numeric::Float(f)) => format!("r{:016x}", f64::from(*f).to_bits()),
        Value::Numeric(Numeric::Integer(i)) => format!("i{i}"),
        other => format!("{other:?}"),
    }
}

/// Every Suite statement over every range, several times (the copy is rented, bought, then
/// read), on both connections.
fn agree(on: &Arc<Connection>, off: &Arc<Connection>, round: &str) {
    for sql in SUITE {
        let ranges: Vec<Vec<i64>> = if sql.contains('?') {
            RANGES.iter().map(|(a, b)| vec![*a, *b]).collect()
        } else {
            vec![vec![]]
        };
        for params in &ranges {
            let want = answer(off, sql, params);
            for run in 0..3 {
                assert_eq!(
                    answer(on, sql, params),
                    want,
                    "{round}, run {run}: {sql} {params:?}"
                );
            }
        }
    }
}

/// AC-T1.8 (lane C3). Do: the five statements over every range on `COLUMNAR` and undeclared
/// copies of the edge-value rows, then after an update, a delete and inserts (mixed INTEGER and
/// REAL prices, a NULL). Expect: every answer bit for bit the serial loop's, errors alike.
#[test]
fn c3_suite_olap_statements_answer_bit_for_bit_as_the_serial_loop() {
    let (_a, on) = open(true);
    let (_b, off) = open(false);
    agree(&on, &off, "fresh");
    for w in [
        "UPDATE items SET price = price * 3 + 0.01 WHERE id % 13 = 0",
        "DELETE FROM items WHERE id % 17 = 0",
        "INSERT INTO items VALUES (5000, 3, 7, 70, 1, 5), (5001, 3, NULL, 71, 1, 6), \
         (5002, 4, 2.5, 72, 0, 7)",
    ] {
        on.execute(w).unwrap();
        off.execute(w).unwrap();
        agree(&on, &off, w);
    }
}

/// AC-T1.8 (lane C3). Do: an integer total that overflows midway in rowid order, through a
/// CASE's integer result, ending back in range. Expect: SQLite's integer overflow on both.
#[test]
fn c3_a_case_sum_overflowing_midway_is_sqlites_error() {
    let (_a, on) = open(true);
    let (_b, off) = open(false);
    let sql = "SELECT SUM(CASE WHEN flag THEN qty ELSE 0 END) FROM items WHERE id BETWEEN ? AND ?";
    for c in [&on, &off] {
        c.execute(
            "INSERT INTO items VALUES (7001, 1, 1.0, 9223372036854775807, 1, 1), \
             (7002, 1, 1.0, 1, 1, 1), (7003, 1, 1.0, -9223372036854775807, 1, 1)",
        )
        .unwrap();
    }
    let want = answer(&off, sql, &[7001, 7003]);
    assert_eq!(want, Err("IntegerOverflow".to_string()));
    for _ in 0..3 {
        assert_eq!(answer(&on, sql, &[7001, 7003]), want);
    }
}

/// AC-T1.8 (lane C3, AC-CB.4.7). Do: a read-only transaction's statements on the `COLUMNAR`
/// table before and after another connection's update, delete and insert. Expect: the
/// transaction's answers are the table at its snapshot (the undeclared table's before the
/// writes), bit for bit; after COMMIT, the writes'.
#[test]
fn c3_a_snapshot_reads_its_own_table_while_another_connection_writes() {
    let (db, reader) = open(true);
    let writer = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    let (_b, off) = open(false);
    agree(&reader, &off, "before");
    reader.execute("BEGIN").unwrap();
    let [_, groups, _, sums, ranged] = SUITE;
    let whole = [i64::MIN, i64::MAX];
    let then = [
        answer(&reader, groups, &[]),
        answer(&reader, sums, &whole),
        answer(&reader, ranged, &whole),
    ];
    for w in [
        "UPDATE items SET price = price + 0.25 WHERE grp = 3",
        "DELETE FROM items WHERE grp = 4",
        "INSERT INTO items VALUES (8000, 3, 1e300, 1, 1, 1)",
    ] {
        writer.execute(w).unwrap();
    }
    for _ in 0..3 {
        let now = [
            answer(&reader, groups, &[]),
            answer(&reader, sums, &whole),
            answer(&reader, ranged, &whole),
        ];
        assert_eq!(now, then);
    }
    assert_eq!(then[0], answer(&off, groups, &[]));
    assert_eq!(then[1], answer(&off, sums, &whole));
    reader.execute("COMMIT").unwrap();
    assert_ne!(answer(&reader, sums, &whole), then[1]);
    assert_eq!(answer(&reader, sums, &whole), answer(&writer, sums, &whole));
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

/// AC-T1.8 (lane C3): exact Suite `items` schema WITH all four secondary indexes + `ANALYZE`.
/// Do: run `SELECT COUNT(*) FROM items` on a `COLUMNAR` table with the Suite's secondary indexes,
/// then test a partial index and PostgreSQL dialect. Expect: `EXPLAIN` emits `MorselAggregate` for
/// unfiltered `COUNT(*)` with non-partial secondary indexes and matches the undeclared table across
/// writes; a partial-index query and PostgreSQL dialect stay declined from `SimpleAggregate::Count`.
#[test]
fn c3_indexed_suite_table_count_emits_morsel_and_declines_partial_and_pg() {
    let ddl = "CREATE TABLE items (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, \
               grp INTEGER NOT NULL, owner INTEGER NOT NULL, price REAL NOT NULL, \
               qty INTEGER NOT NULL, flag INTEGER NOT NULL, created INTEGER NOT NULL, \
               name TEXT NOT NULL, body TEXT NOT NULL, data BLOB NOT NULL, \
               doc TEXT NOT NULL, note TEXT)";
    let make = |declared: bool| {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute(if declared {
            format!("{ddl} COLUMNAR")
        } else {
            ddl.to_string()
        })
        .unwrap();
        conn.execute(
            "INSERT INTO items SELECT value, value % 1000, value % 10, value % 50, \
             (value % 997) * 0.01 + 0.1, value % 100, value % 2, 1700000000 + value * 7, \
             'n' || value, 'body' || value, X'0102', '{\"a\":1}', NULL FROM generate_series(1, 3000)",
        )
        .unwrap();
        for stmt in [
            "CREATE INDEX items_k ON items (k)",
            "CREATE INDEX items_name ON items (name)",
            "CREATE INDEX items_grp_created ON items (grp, created)",
            "CREATE INDEX items_owner ON items (owner)",
            "ANALYZE",
        ] {
            conn.execute(stmt).unwrap();
        }
        (db, conn)
    };
    let (_a, on) = make(true);
    let (_b, off) = make(false);

    let count_sql = "SELECT COUNT(*) FROM items";
    assert!(
        has_morsel_aggregate(&on, count_sql),
        "table_count must emit MorselAggregate even with Suite secondary indexes"
    );
    let want = answer(&off, count_sql, &[]);
    assert_eq!(want, Ok(vec![vec!["i3000".to_string()]]));
    for run in 0..4 {
        assert_eq!(answer(&on, count_sql, &[]), want, "run {run}");
    }

    // Mutations keep counts exact across secondary indexes and column copy.
    for w in [
        "DELETE FROM items WHERE id <= 25",
        "INSERT INTO items VALUES (4001, 1, 1, 1, 1.5, 10, 1, 1700000001, 'n', 'b', X'01', '{}', NULL)",
    ] {
        on.execute(w).unwrap();
        off.execute(w).unwrap();
        assert_eq!(answer(&on, count_sql, &[]), answer(&off, count_sql, &[]), "{w}");
    }

    // Partial index: filtered COUNT(*) must stay exact and never miscount as whole-table count.
    for c in [&on, &off] {
        c.execute("CREATE INDEX items_flag_part ON items (owner) WHERE flag = 1")
            .unwrap();
        c.execute("ANALYZE").unwrap();
    }
    let part_sql = "SELECT COUNT(*) FROM items WHERE flag = 1";
    let want_part = answer(&off, part_sql, &[]);
    for run in 0..3 {
        assert_eq!(answer(&on, part_sql, &[]), want_part, "partial run {run}");
    }

    // PostgreSQL dialect must never emit MorselAggregate, even with secondary indexes.
    let pg_io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let pg_db = Database::open_file(pg_io, ":memory:", Arc::new(PostgresDialect::new())).unwrap();
    let pg = pg_db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    pg.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, owner BIGINT NOT NULL)")
        .unwrap();
    pg.execute("INSERT INTO items VALUES (1, 1), (2, 1), (3, 2)")
        .unwrap();
    pg.execute("CREATE INDEX items_owner ON items (owner)")
        .unwrap();
    pg.execute("ANALYZE").unwrap();
    assert!(!has_morsel_aggregate(&pg, count_sql));
    assert_eq!(
        answer(&pg, count_sql, &[]),
        Ok(vec![vec!["i3".to_string()]])
    );
}

/// AC-T1.8 (lane C3): under `RealSums::Exact`, combining `SUM(CASE ...)` with `AVG(int)` where
/// the integer sum exceeds `i64::MAX` must match the undeclared row store bit for bit and never
/// raise `LimboError::IntegerOverflow`, along with standalone `AVG(int)` and `-0.0`/`Inf` edges.
#[test]
fn c3_exact_sumcase_and_avg_large_int_parity() {
    let open_exact = |declared: bool| {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.set_real_sums(RealSums::Exact);
        let ddl = "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, price REAL, \
                   qty INTEGER, flag INTEGER)";
        conn.execute(if declared {
            format!("{ddl} COLUMNAR")
        } else {
            ddl.to_string()
        })
        .unwrap();
        conn.execute(
            "INSERT INTO items VALUES \
             (1, 1, -0.0, 5000000000000000000, 1), \
             (2, 1, 0.0, 5000000000000000000, 1), \
             (3, 3, 9e999, 1, 1), \
             (4, 3, -9e999, 1, 1)",
        )
        .unwrap();
        conn.execute("INSERT INTO items SELECT value, 2, 0.1, 1, 0 FROM generate_series(10, 3000)")
            .unwrap();
        (db, conn)
    };
    let (_a, on) = open_exact(true);
    let (_b, off) = open_exact(false);

    for sql in [
        "SELECT grp, SUM(CASE WHEN flag THEN 1 ELSE 0 END), AVG(qty) FROM items GROUP BY grp ORDER BY grp",
        "SELECT grp, SUM(CASE WHEN flag THEN price ELSE 0 END), AVG(price) FROM items GROUP BY grp ORDER BY grp",
        "SELECT grp, AVG(qty) FROM items GROUP BY grp ORDER BY grp",
        "SELECT AVG(qty) FROM items",
    ] {
        let want = answer(&off, sql, &[]);
        assert!(want.is_ok(), "{sql}: unexpected undeclared err {want:?}");
        for run in 0..4 {
            assert_eq!(answer(&on, sql, &[]), want, "{sql} run {run}");
        }
    }
}

/// AC-T1.8 (lane C3): midway and final `i64` integer overflow in `SUM(CASE ...)` and pure-int
/// `SUM(qty)` under both `RealSums::Exact` and `RealSums::Serial` must return typed
/// `LimboError::IntegerOverflow` (never `Ok` and never `InternalError`), clear on a `REAL`, and
/// never false-positive when row order keeps every prefix inside `i64`.
#[test]
fn c3_exact_and_serial_sum_midway_and_final_overflow_parity() {
    let make = |mode: RealSums, declared: bool, extra_sql: &str| {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.set_real_sums(mode);
        let ddl = "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, price REAL, \
                   qty INTEGER, flag INTEGER)";
        conn.execute(if declared {
            format!("{ddl} COLUMNAR")
        } else {
            ddl.to_string()
        })
        .unwrap();
        conn.execute("INSERT INTO items SELECT value, 2, 0.1, 1, 0 FROM generate_series(10, 3000)")
            .unwrap();
        conn.execute(extra_sql).unwrap();
        if declared {
            for _ in 0..3 {
                let _ = answer(
                    &conn,
                    "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp",
                    &[],
                );
            }
        }
        (db, conn)
    };

    let midway_rows = "INSERT INTO items VALUES \
                       (1, 1, 1.0, 9223372036854775807, 1), \
                       (2, 1, 1.0, 1, 1), \
                       (3, 1, 1.0, -9223372036854775807, 1)";
    let final_rows = "INSERT INTO items VALUES \
                      (1, 1, 1.0, 9223372036854775807, 1), \
                      (2, 1, 1.0, 1, 1)";
    let cleared_rows = "INSERT INTO items VALUES \
                        (1, 1, 1.0, 9223372036854775807, 1), \
                        (2, 1, 1.0, 1, 1), \
                        (3, 1, 1.0, -9223372036854775807, 1), \
                        (4, 1, 1.0, 0.5, 1)";
    let safe_order_rows = "INSERT INTO items VALUES \
                           (1, 1, 1.0, -5000, 1), \
                           (2, 1, 1.0, 9223372036854775807, 1), \
                           (3, 1, 1.0, 1, 1)";

    let queries = [
        "SELECT SUM(CASE WHEN flag THEN qty ELSE 0 END) FROM items",
        "SELECT grp, SUM(CASE WHEN flag THEN qty ELSE 0 END) FROM items GROUP BY grp ORDER BY grp",
        "SELECT SUM(qty) FROM items",
        "SELECT grp, SUM(qty) FROM items GROUP BY grp ORDER BY grp",
    ];

    for mode in [RealSums::Exact, RealSums::Serial] {
        for (label, rows_sql, expect_overflow) in [
            ("midway", midway_rows, true),
            ("final", final_rows, true),
            ("cleared_by_real", cleared_rows, false),
            ("safe_order", safe_order_rows, false),
        ] {
            let (_a, on) = make(mode, true, rows_sql);
            let (_b, off) = make(mode, false, rows_sql);
            for sql in queries {
                let want = answer(&off, sql, &[]);
                if expect_overflow {
                    assert_eq!(
                        want,
                        Err("IntegerOverflow".to_string()),
                        "{mode:?} {label} {sql}: undeclared must report IntegerOverflow"
                    );
                } else {
                    assert!(
                        want.is_ok(),
                        "{mode:?} {label} {sql}: undeclared must succeed, got {want:?}"
                    );
                }
                for run in 0..3 {
                    assert_eq!(
                        answer(&on, sql, &[]),
                        want,
                        "{mode:?} {label} {sql} run {run}"
                    );
                }
            }
        }
    }
}

/// AC-T1.8 (W2): end-to-end SQLite parity for typed `Int` group keys with extreme `i64::MIN` /
/// `i64::MAX` spans, `NULL` group keys, mixed `Int`/`Real` equal group keys (`1` vs `1.0`), and
/// boundary-granule `BETWEEN` ranges under both `RealSums::Serial` and `RealSums::Exact`.
#[test]
fn w2_typed_int_groups_extremes_nulls_mixed_and_ranges_parity() {
    let make = |mode: RealSums, declared: bool| {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.set_real_sums(mode);
        let ddl = "CREATE TABLE items (id INTEGER PRIMARY KEY, grp, price REAL, \
                   qty INTEGER, flag INTEGER, created INTEGER)";
        conn.execute(if declared {
            format!("{ddl} COLUMNAR")
        } else {
            ddl.to_string()
        })
        .unwrap();
        conn.execute(
            "INSERT INTO items SELECT value, value % 50, (value % 997) * 0.01 + 0.1, \
             value % 100, value % 2, 1700000000 + value * 3 FROM generate_series(1, 2000)",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO items VALUES \
             (2001, -9223372036854775808, 1.25, 10, 1, 1), \
             (2002, 9223372036854775807, 2.5, 20, 0, 2), \
             (2003, NULL, 3.75, 30, 1, 3), \
             (2004, -9223372036854775808, -0.0, 40, 1, 4), \
             (2005, 9223372036854775807, 0.1, 50, 1, 5), \
             (2006, 1.0, 4.5, 60, 1, 6), \
             (2007, 1, 5.5, 70, 0, 7)",
        )
        .unwrap();
        (db, conn)
    };

    let queries: [(&str, Vec<i64>); 6] = [
        ("SELECT COUNT(*) FROM items", vec![]),
        (
            "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp ORDER BY grp",
            vec![],
        ),
        (
            "SELECT grp, COUNT(*), SUM(price) FROM items WHERE id BETWEEN ? AND ? GROUP BY grp ORDER BY grp",
            vec![1990, 2007],
        ),
        (
            "SELECT SUM(price), AVG(qty), MIN(created), MAX(created) FROM items WHERE id BETWEEN ? AND ?",
            vec![500, 1499],
        ),
        (
            "SELECT SUM(CASE WHEN flag THEN price ELSE 0 END), SUM(CASE WHEN qty > 50 THEN 1 ELSE 0 END) \
             FROM items WHERE id BETWEEN ? AND ?",
            vec![1995, 2007],
        ),
        (
            "SELECT grp, COUNT(*), SUM(price) FROM items WHERE id BETWEEN ? AND ? GROUP BY grp ORDER BY grp",
            vec![2006, 2007],
        ),
    ];

    for mode in [RealSums::Serial, RealSums::Exact] {
        let (_a, on) = make(mode, true);
        let (_b, off) = make(mode, false);
        for (sql, params) in &queries {
            let want = answer(&off, sql, params);
            assert!(want.is_ok(), "{mode:?} {sql}: {want:?}");
            for run in 0..4 {
                assert_eq!(
                    answer(&on, sql, params),
                    want,
                    "{mode:?} run {run}: {sql} {params:?}"
                );
            }
        }
    }
}
