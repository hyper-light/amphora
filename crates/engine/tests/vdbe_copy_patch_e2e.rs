//! Live end-to-end Tier-1 copy-and-patch JIT integration & differential parity suite
//! (CONCURRENCY_DESIGN_PT2.md §9.1: S9.1.1, S9.1.2, S9.1.3, plus prepared OLTP repeat promotion
//! and bounded arena eviction).
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

use amphora_engine::copy_patch::{Executor, Isa, TierPolicy};
use amphora_engine::io::{FileId, FileSyncType};
use amphora_engine::jit_mem::{CodeArenaError, ExecPolicy};
use amphora_engine::morsel::ParallelMode;
use amphora_engine::{
    Buffer, Clock, Completion, ConnectOpts, Connection, Database, File, LimboError, MemoryIO,
    MonotonicInstant, Numeric, OpenFlags, OpenOptions, PostgresDialect, SqliteDialect, Statement,
    StatementStatusCounter, StepResult, Value, WallClockInstant, IO,
};
use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
enum ExactValue {
    Null,
    Int(i64),
    FloatBits(u64),
    Text(String),
    Blob(Vec<u8>),
}

impl From<&Value> for ExactValue {
    fn from(v: &Value) -> Self {
        match v {
            Value::Null => ExactValue::Null,
            Value::Numeric(Numeric::Integer(i)) => ExactValue::Int(*i),
            Value::Numeric(Numeric::Float(f)) => ExactValue::FloatBits(f64::from(*f).to_bits()),
            Value::Text(t) => ExactValue::Text(t.as_str().to_owned()),
            Value::Blob(b) => ExactValue::Blob(b.to_vec()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ExactError {
    IntegerOverflow,
    Postgres { sqlstate: &'static str },
    Other(String),
}

impl From<LimboError> for ExactError {
    fn from(e: LimboError) -> Self {
        match e {
            LimboError::IntegerOverflow => ExactError::IntegerOverflow,
            LimboError::Postgres { sqlstate, .. } => ExactError::Postgres { sqlstate },
            other => ExactError::Other(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct StreamResult {
    rows: Vec<Vec<ExactValue>>,
    error: Option<ExactError>,
}

fn open_sqlite_mem() -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open(io, ":memory:", OpenOptions::new(Arc::new(SqliteDialect))).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn open_postgres_mem() -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open(
        io,
        ":memory:",
        OpenOptions::new(Arc::new(PostgresDialect::new())),
    )
    .unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    (db, conn)
}

fn exec_all(conn: &Arc<Connection>, sql: &str) {
    conn.execute(sql).unwrap();
}

fn run_stmt_stream_counting_io(stmt: &mut Statement) -> (StreamResult, usize) {
    let mut rows = Vec::new();
    let mut io_suspends = 0usize;
    loop {
        match stmt.step() {
            Ok(StepResult::Row) => {
                let row = stmt.row().expect("StepResult::Row must carry a row");
                let values: Vec<ExactValue> = row.get_values().map(ExactValue::from).collect();
                rows.push(values);
            }
            Ok(StepResult::Done) => {
                return (StreamResult { rows, error: None }, io_suspends);
            }
            Ok(StepResult::IO) => {
                io_suspends += 1;
                stmt._io().step().unwrap();
            }
            Ok(StepResult::Yield) => {}
            Ok(other) => panic!("unexpected step result: {other:?}"),
            Err(err) => {
                return (
                    StreamResult {
                        rows,
                        error: Some(ExactError::from(err)),
                    },
                    io_suspends,
                );
            }
        }
    }
}

fn run_stmt_stream(stmt: &mut Statement) -> StreamResult {
    run_stmt_stream_counting_io(stmt).0
}

fn query_stream_counting_io(conn: &Arc<Connection>, sql: &str) -> (StreamResult, usize) {
    let mut stmt = match conn.prepare(sql) {
        Ok(stmt) => stmt,
        Err(err) => {
            return (
                StreamResult {
                    rows: Vec::new(),
                    error: Some(ExactError::from(err)),
                },
                0,
            );
        }
    };
    run_stmt_stream_counting_io(&mut stmt)
}

fn query_stream(conn: &Arc<Connection>, sql: &str) -> StreamResult {
    query_stream_counting_io(conn, sql).0
}

/// Rewrites a single-table `SELECT ... FROM t [WHERE cond]` into an equivalent rowid-seek query
/// (`WHERE id > -100000 [AND (cond)]`) that plans `SeekGT` instead of `Rewind`, bypassing the
/// Rewind JIT hook so it serves as an independent plain-VDBE oracle.
fn plain_vdbe_oracle_sql(sql: &str) -> String {
    if let Some((head, tail)) = sql.split_once(" WHERE ") {
        format!("{head} WHERE id > -100000 AND ({tail})")
    } else {
        format!("{sql} WHERE id > -100000")
    }
}

fn pg_proc_name(src: &str, arity: usize) -> String {
    let proc = amphora_pg_catalog::procs_named(src)
        .find(|p| p.src == src && p.args.len() == arity)
        .unwrap_or_else(|| panic!("missing pg_proc {src}/{arity}"));
    format!("pg_proc_{}", proc.oid)
}

fn seed_sqlite_corpus(conn: &Arc<Connection>) {
    exec_all(
        conn,
        "CREATE TABLE nums (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER)",
    );
    exec_all(
        conn,
        "INSERT INTO nums VALUES
            (1, 10, 3, 1),
            (2, -25, 5, 2),
            (3, 0, 7, 0),
            (4, 100, -4, 3),
            (5, NULL, 9, 1),
            (6, 42, NULL, 2),
            (7, NULL, NULL, NULL),
            (8, 9223372036854775807, 1, 1),
            (9, -9223372036854775808, 1, 2),
            (10, -9223372036854775808, -1, 3),
            (11, 50, 0, 4),
            (12, -1, 0, 5),
            (13, 3037000500, 3037000500, 6)",
    );
    exec_all(
        conn,
        "CREATE TABLE tame_nums (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
    );
    exec_all(
        conn,
        "INSERT INTO tame_nums VALUES
            (1, 15, 4),
            (2, -8, 12),
            (3, 42, 7),
            (4, NULL, 3),
            (5, 100, 20),
            (6, 5, NULL),
            (7, -30, -5),
            (8, 25, 10)",
    );
    exec_all(
        conn,
        "CREATE TABLE reals (id INTEGER PRIMARY KEY, x REAL, y REAL)",
    );
    exec_all(
        conn,
        "INSERT INTO reals VALUES
            (1, 1.5, 0.25),
            (2, -0.0, -0.0),
            (3, 0.0, -0.0),
            (4, 1.0, 0.0),
            (5, 1e308, 10.0),
            (6, -1e308, 10.0),
            (7, 9e999, -9e999),
            (8, NULL, 2.5),
            (9, 3.5, NULL),
            (10, 1e-308, 1e308),
            (11, -12.75, 4.5),
            (12, -1.0, 0.0)",
    );
    exec_all(
        conn,
        "CREATE TABLE empty_t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
    );
    exec_all(
        conn,
        "CREATE TABLE all_null (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
    );
    exec_all(
        conn,
        "INSERT INTO all_null VALUES (1, NULL, NULL), (2, NULL, NULL), (3, NULL, NULL)",
    );
    exec_all(
        conn,
        "CREATE TABLE sum_ovf (id INTEGER PRIMARY KEY, a INTEGER)",
    );
    exec_all(
        conn,
        "INSERT INTO sum_ovf VALUES (1, 9223372036854775807), (2, 10)",
    );
    exec_all(
        conn,
        "CREATE TABLE mixed_dyn (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
    );
    exec_all(
        conn,
        "INSERT INTO mixed_dyn VALUES (1, 10, 2), (2, 20, 3), (3, 'hello', 4), (4, 30, 5)",
    );
}

/// S9.1.1 (SQLite): live SQL differential parity between forced Tier-0 and forced Tier-1 across
/// arithmetic, comparisons, compound AND/OR, SUM/COUNT/MIN/MAX, NULLs, signed i64::MIN/MAX
/// overflow, div-by-zero, negative zero, Inf/NaN floats, empty tables, all-NULL columns, and
/// dynamic-type bailout, across both serial VDBE and MorselAggregate paths.
#[test]
fn s9_1_1_sqlite_differential_tier0_vs_tier1_parity() {
    let (db0, conn0) = open_sqlite_mem();
    let (db1, conn1) = open_sqlite_mem();
    seed_sqlite_corpus(&conn0);
    seed_sqlite_corpus(&conn1);

    db0.set_jit_tier_policy(TierPolicy::ForceTier0);
    db1.set_jit_tier_policy(TierPolicy::ForceTier1);

    let queries = [
        // Integer arithmetic (+, -, *, /, unary -) including overflow promotion & div-by-zero
        "SELECT a + b, a - b, a * b, a / b, -a FROM nums",
        "SELECT a + b, a - b, a * b, a / b, -a FROM tame_nums",
        // Integer comparisons (=, !=, <, <=, >, >=) as projected values and filters
        "SELECT a = b, a != b, a < b, a <= b, a > b, a >= b FROM nums",
        "SELECT a, b FROM nums WHERE a > 0 AND b != 0",
        "SELECT a, b FROM nums WHERE a > 10 OR b < 0",
        "SELECT a, b FROM nums WHERE (a > 0 AND b <= 5) OR (a < -10 AND c >= 2)",
        "SELECT a, b FROM nums WHERE (a > 10 OR b > 5) AND c != 0",
        "SELECT a + b FROM tame_nums WHERE a >= 5 AND b <= 20",
        "SELECT a * 2 - b FROM tame_nums WHERE a > 10 OR b < 0",
        // Real arithmetic & comparisons (including -0.0, 1.0/0.0 -> NULL, 1e308*10 -> Inf, Inf + -Inf -> NULL)
        "SELECT x + y, x - y, x * y, x / y FROM reals",
        "SELECT x = y, x != y, x < y, x <= y, x > y, x >= y FROM reals",
        "SELECT x + y FROM reals WHERE x > 0.0 AND y > 0.0",
        "SELECT x - y FROM reals WHERE x < 0.0 OR y > 5.0",
        // Aggregates: SUM, COUNT(*), COUNT(a), MIN(a), MAX(a)
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM tame_nums",
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM tame_nums WHERE a > 0 AND b <= 20",
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM tame_nums WHERE a > 20 OR b < 0",
        "SELECT SUM(a + b), COUNT(*), MIN(a), MAX(b) FROM tame_nums WHERE a > 0",
        // Empty table & all-NULL column
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM empty_t",
        "SELECT a + b FROM empty_t WHERE a > 0",
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM all_null",
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM all_null WHERE a > 0",
        // SQLite SUM integer overflow
        "SELECT SUM(a) FROM sum_ovf",
        // Dynamic-type bailout (TEXT in INTEGER column)
        "SELECT a + b FROM mixed_dyn WHERE b > 0",
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM mixed_dyn WHERE b > 0",
    ];

    let mut off_t1 = 0u64;
    let mut on_t1 = 0u64;
    for parallel in [ParallelMode::Off, ParallelMode::On] {
        conn0.set_parallel_mode(parallel);
        conn1.set_parallel_mode(parallel);
        let before = db1.jit_stats();
        for sql in &queries {
            let oracle_sql = plain_vdbe_oracle_sql(sql);
            conn0.set_parallel_mode(ParallelMode::Off);
            let oracle_before = db0.jit_stats();
            let r_plain = query_stream(&conn0, &oracle_sql);
            let oracle_after = db0.jit_stats();
            assert_eq!(
                (oracle_after.tier0_execs + oracle_after.tier1_execs)
                    - (oracle_before.tier0_execs + oracle_before.tier1_execs),
                0,
                "plain-VDBE oracle must bypass JIT for: {oracle_sql}"
            );
            conn0.set_parallel_mode(parallel);

            let r0 = query_stream(&conn0, sql);
            let r1 = query_stream(&conn1, sql);
            assert_eq!(
                r0, r_plain,
                "SQLite Tier-0 vs plain-VDBE mismatch (parallel={parallel:?}) for: {sql}"
            );
            assert_eq!(
                r1, r_plain,
                "SQLite Tier-1 vs plain-VDBE mismatch (parallel={parallel:?}) for: {sql}"
            );
        }
        let delta = db1
            .jit_stats()
            .tier1_execs
            .saturating_sub(before.tier1_execs);
        match parallel {
            ParallelMode::Off => off_t1 = delta,
            ParallelMode::On => on_t1 = delta,
        }
    }

    // Verify expected SQLite edge semantics explicitly against independent hand-computed values
    let ovf = query_stream(&conn1, "SELECT SUM(a) FROM sum_ovf");
    assert_eq!(ovf.error, Some(ExactError::IntegerOverflow));

    let neg_zero = query_stream(&conn1, "SELECT x * y FROM reals WHERE x < 0.0 AND y = 0.0");
    assert_eq!(
        neg_zero,
        query_stream(&conn0, "SELECT x * y FROM reals WHERE x < 0.0 AND y = 0.0")
    );
    assert_eq!(
        neg_zero.rows,
        vec![vec![ExactValue::FloatBits((-0.0f64).to_bits())]]
    );

    let div_zero = query_stream(&conn1, "SELECT a / b FROM nums WHERE id = 11");
    assert_eq!(div_zero.rows, vec![vec![ExactValue::Null]]);

    let s0 = db0.jit_stats();
    let s1 = db1.jit_stats();
    println!("S9.1.1 SQLite stats: tier0={s0:?}, tier1={s1:?}, off_t1={off_t1}, on_t1={on_t1}");
    assert_eq!(s0.tier1_execs, 0, "ForceTier0 must never execute Tier 1");
    assert_eq!(s0.tier1_compiled, 0, "ForceTier0 must never compile Tier 1");
    assert!(s0.tier0_execs > 0, "ForceTier0 must execute Tier 0 batches");
    if Isa::native().is_some() {
        assert!(off_t1 > 0, "SQLite VDBE path must execute Tier-1 stencils");
        assert!(
            on_t1 > 0,
            "SQLite MorselAggregate path must execute Tier-1 stencils"
        );
        assert!(
            s1.tier1_execs > 0,
            "ForceTier1 must execute Tier-1 stencils on native ISA, got {s1:?}"
        );
        assert!(
            s1.tier1_compiled > 0,
            "ForceTier1 must compile Tier-1 stencils on native ISA, got {s1:?}"
        );
    }
}

/// S9.1.1 (PostgreSQL 19): live SQL differential parity between forced Tier-0 and forced Tier-1
/// including lowered PG 19 `int8` arithmetic (`pg_proc_*`: `int8pl`, `int8mi`, `int8mul`,
/// `int8div`, `int8um`, `int8eq..int8ge`), exact SQLSTATE `22003` (bigint out of range) and
/// `22012` (division by zero), streaming error after valid rows, filtered-out div-by-zero
/// short-circuiting, compound AND/OR, aggregates, empty tables, and all-NULL columns.
#[test]
fn s9_1_1_postgres19_differential_tier0_vs_tier1_parity() {
    let (db0, conn0) = open_postgres_mem();
    let (db1, conn1) = open_postgres_mem();

    let setup = |conn: &Arc<Connection>| {
        exec_all(
            conn,
            "CREATE TABLE pg_tame (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
        );
        exec_all(
            conn,
            "INSERT INTO pg_tame VALUES
                (1, 10, 3),
                (2, -25, 5),
                (3, 100, -4),
                (4, NULL, 9),
                (5, 42, NULL),
                (6, NULL, NULL),
                (7, 0, 7),
                (8, -12, -3)",
        );
        exec_all(
            conn,
            "CREATE TABLE pg_div0 (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
        );
        exec_all(
            conn,
            "INSERT INTO pg_div0 VALUES (1, 10, 2), (2, 20, 0), (3, 30, 5)",
        );
        exec_all(
            conn,
            "CREATE TABLE pg_ovf_add (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
        );
        exec_all(
            conn,
            "INSERT INTO pg_ovf_add VALUES (1, 10, 2), (2, 9223372036854775807, 1)",
        );
        exec_all(
            conn,
            "CREATE TABLE pg_ovf_sub (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
        );
        exec_all(
            conn,
            "INSERT INTO pg_ovf_sub VALUES (1, -9223372036854775808, 1)",
        );
        exec_all(
            conn,
            "CREATE TABLE pg_ovf_mul (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
        );
        exec_all(
            conn,
            "INSERT INTO pg_ovf_mul VALUES (1, 3037000500, 3037000500)",
        );
        exec_all(
            conn,
            "CREATE TABLE pg_ovf_div (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
        );
        exec_all(
            conn,
            "INSERT INTO pg_ovf_div VALUES (1, -9223372036854775808, -1)",
        );
        exec_all(
            conn,
            "CREATE TABLE pg_ovf_neg (id BIGINT PRIMARY KEY, a BIGINT)",
        );
        exec_all(
            conn,
            "INSERT INTO pg_ovf_neg VALUES (1, 5), (2, -9223372036854775808)",
        );
        exec_all(
            conn,
            "CREATE TABLE pg_reals (id BIGINT PRIMARY KEY, x DOUBLE PRECISION, y DOUBLE PRECISION)",
        );
        exec_all(
            conn,
            "INSERT INTO pg_reals VALUES
                (1, 1.5, 0.25),
                (2, -0.0, -0.0),
                (3, 12.5, -3.5),
                (4, NULL, 1.0),
                (5, 2.0, NULL)",
        );
        exec_all(
            conn,
            "CREATE TABLE pg_empty (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
        );
        exec_all(
            conn,
            "CREATE TABLE pg_nulls (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)",
        );
        exec_all(
            conn,
            "INSERT INTO pg_nulls VALUES (1, NULL, NULL), (2, NULL, NULL)",
        );
    };

    setup(&conn0);
    setup(&conn1);
    db0.set_jit_tier_policy(TierPolicy::ForceTier0);
    db1.set_jit_tier_policy(TierPolicy::ForceTier1);

    let int8pl = pg_proc_name("int8pl", 2);
    let int8mi = pg_proc_name("int8mi", 2);
    let int8mul = pg_proc_name("int8mul", 2);
    let int8div = pg_proc_name("int8div", 2);
    let int8um = pg_proc_name("int8um", 1);
    let int8eq = pg_proc_name("int8eq", 2);
    let int8ne = pg_proc_name("int8ne", 2);
    let int8lt = pg_proc_name("int8lt", 2);
    let int8le = pg_proc_name("int8le", 2);
    let int8gt = pg_proc_name("int8gt", 2);
    let int8ge = pg_proc_name("int8ge", 2);

    let queries = [
        format!(
            "SELECT {int8pl}(a, b), {int8mi}(a, b), {int8mul}(a, b), {int8div}(a, b), {int8um}(a) FROM pg_tame"
        ),
        format!(
            "SELECT {int8eq}(a, b), {int8ne}(a, b), {int8lt}(a, b), {int8le}(a, b), {int8gt}(a, b), {int8ge}(a, b) FROM pg_tame"
        ),
        format!(
            "SELECT {int8pl}(a, b) FROM pg_tame WHERE a > 0 AND b != 0"
        ),
        format!(
            "SELECT {int8mi}(a, b) FROM pg_tame WHERE a > 10 OR b < 0"
        ),
        // Filtered-out division by zero must NOT fault!
        format!("SELECT {int8div}(a, b) FROM pg_div0 WHERE b != 0"),
        // Unfiltered division by zero must yield row 1 ([5]) then raise SQLSTATE 22012!
        format!("SELECT {int8div}(a, b) FROM pg_div0"),
        // Overflow cases must raise exact SQLSTATE 22003 (and yield preceding valid rows first)!
        format!("SELECT {int8pl}(a, b) FROM pg_ovf_add"),
        format!("SELECT {int8mi}(a, b) FROM pg_ovf_sub"),
        format!("SELECT {int8mul}(a, b) FROM pg_ovf_mul"),
        format!("SELECT {int8div}(a, b) FROM pg_ovf_div"),
        format!("SELECT {int8um}(a) FROM pg_ovf_neg"),
        // Aggregates + real arithmetic + empty + all-NULL
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM pg_tame WHERE a > -20 AND b <= 10"
            .to_string(),
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM pg_tame WHERE a > 20 OR b < 0"
            .to_string(),
        "SELECT x + y, x - y, x * y, x / y FROM pg_reals WHERE x >= 0.0 OR y < 0.0".to_string(),
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM pg_empty".to_string(),
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM pg_nulls".to_string(),
    ];

    for sql in &queries {
        let oracle_sql = plain_vdbe_oracle_sql(sql);
        let oracle_before = db0.jit_stats();
        let r_plain = query_stream(&conn0, &oracle_sql);
        let oracle_after = db0.jit_stats();
        assert_eq!(
            (oracle_after.tier0_execs + oracle_after.tier1_execs)
                - (oracle_before.tier0_execs + oracle_before.tier1_execs),
            0,
            "PG19 plain-VDBE oracle must bypass JIT for: {oracle_sql}"
        );
        let r0 = query_stream(&conn0, sql);
        let r1 = query_stream(&conn1, sql);
        assert_eq!(
            r0, r_plain,
            "PostgreSQL 19 Tier-0 vs plain-VDBE mismatch for: {sql}"
        );
        assert_eq!(
            r1, r_plain,
            "PostgreSQL 19 Tier-1 vs plain-VDBE mismatch for: {sql}"
        );
    }

    // Independently verify exact SQLSTATEs and streaming row-before-error fidelity on Tier 1
    let div0_res = query_stream(&conn1, &format!("SELECT {int8div}(a, b) FROM pg_div0"));
    assert_eq!(div0_res.rows, vec![vec![ExactValue::Int(5)]]);
    assert_eq!(
        div0_res.error,
        Some(ExactError::Postgres { sqlstate: "22012" })
    );

    let div0_guarded = query_stream(
        &conn1,
        &format!("SELECT {int8div}(a, b) FROM pg_div0 WHERE b != 0"),
    );
    assert_eq!(div0_guarded.error, None);
    assert_eq!(
        div0_guarded.rows,
        vec![vec![ExactValue::Int(5)], vec![ExactValue::Int(6)]]
    );

    let ovf_add_res = query_stream(&conn1, &format!("SELECT {int8pl}(a, b) FROM pg_ovf_add"));
    assert_eq!(ovf_add_res.rows, vec![vec![ExactValue::Int(12)]]);
    assert_eq!(
        ovf_add_res.error,
        Some(ExactError::Postgres { sqlstate: "22003" })
    );

    let ovf_neg_res = query_stream(&conn1, &format!("SELECT {int8um}(a) FROM pg_ovf_neg"));
    assert_eq!(ovf_neg_res.rows, vec![vec![ExactValue::Int(-5)]]);
    assert_eq!(
        ovf_neg_res.error,
        Some(ExactError::Postgres { sqlstate: "22003" })
    );

    let s0 = db0.jit_stats();
    let s1 = db1.jit_stats();
    println!("S9.1.1 PG19 stats: tier0={s0:?}, tier1={s1:?}");
    assert_eq!(s0.tier1_execs, 0);
    assert_eq!(s0.tier1_compiled, 0);
    if Isa::native().is_some() {
        assert!(
            s1.tier1_execs > 0,
            "PG ForceTier1 must execute Tier-1 stencils, got {s1:?}"
        );
        assert!(
            s1.tier1_compiled > 0,
            "PG ForceTier1 must compile Tier-1 stencils, got {s1:?}"
        );
    }
}

/// S9.1.2: a single large live SQL scan starts on Tier 0, crosses `should_promote_to_stencil`
/// mid-scan, and finishes on Tier 1 (`tier0_execs > 0 && tier1_execs > 0` within the SAME query)
/// with bit-identical output vs forced Tier 0 — verified on BOTH VDBE (`ParallelMode::Off`) and
/// `MorselAggregate` (`ParallelMode::On`) paths.
#[test]
fn s9_1_2_mid_scan_ski_rental_promotion_vdbe_and_morsel() {
    const ROWS: i64 = 50_000;
    let populate = |conn: &Arc<Connection>| {
        exec_all(
            conn,
            "CREATE TABLE big (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        );
        exec_all(conn, "BEGIN");
        let mut ins = conn.prepare("INSERT INTO big VALUES (?1, ?2, ?3)").unwrap();
        for i in 0..ROWS {
            ins.reset().unwrap();
            let a = (i * 7919) % 1000 - 300;
            let b = i % 13;
            ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            if i % 97 == 0 {
                ins.bind_at(NonZeroUsize::new(2).unwrap(), Value::Null)
                    .unwrap();
            } else {
                ins.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(a))
                    .unwrap();
            }
            ins.bind_at(NonZeroUsize::new(3).unwrap(), Value::from_i64(b))
                .unwrap();
            assert_eq!(run_stmt_stream(&mut ins).error, None);
        }
        exec_all(conn, "COMMIT");
    };

    let sql = "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM big WHERE a > 100 AND b <= 7";

    // Oracle under ForceTier0
    let (db_oracle, conn_oracle) = open_sqlite_mem();
    populate(&conn_oracle);
    db_oracle.set_jit_tier_policy(TierPolicy::ForceTier0);
    let expected = query_stream(&conn_oracle, sql);
    assert_eq!(expected.error, None);
    assert_eq!(expected.rows.len(), 1);

    for parallel in [ParallelMode::Off, ParallelMode::On] {
        let (db, conn) = open_sqlite_mem();
        populate(&conn);
        conn.set_parallel_mode(parallel);
        assert_eq!(db.jit_tier_policy(), TierPolicy::Adaptive);

        let before = db.jit_stats();
        let got = query_stream(&conn, sql);
        let after = db.jit_stats();

        assert_eq!(
            got, expected,
            "mid-scan promotion mismatch (parallel={parallel:?})"
        );
        let d_t0 = after.tier0_execs.saturating_sub(before.tier0_execs);
        let d_t1 = after.tier1_execs.saturating_sub(before.tier1_execs);
        let d_comp = after.tier1_compiled.saturating_sub(before.tier1_compiled);
        println!(
            "S9.1.2 mid-scan (parallel={parallel:?}): d_t0={d_t0}, d_t1={d_t1}, d_comp={d_comp}"
        );
        assert!(
            d_t0 > 0,
            "S9.1.2 scan must begin on Tier 0 (parallel={parallel:?}): before={before:?}, after={after:?}"
        );
        if Isa::native().is_some() {
            assert!(
                d_t1 > 0 && d_comp > 0,
                "S9.1.2 scan must promote mid-scan to Tier 1 within the same query (parallel={parallel:?}): before={before:?}, after={after:?}"
            );
        }
    }

    // Ad-hoc 1-row query on a fresh Adaptive DB must stay on Tier 0 and never stitch.
    let (db_tiny, conn_tiny) = open_sqlite_mem();
    exec_all(
        &conn_tiny,
        "CREATE TABLE tiny (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
    );
    exec_all(&conn_tiny, "INSERT INTO tiny VALUES (1, 200, 3)");
    let tiny_res = query_stream(
        &conn_tiny,
        "SELECT SUM(a), COUNT(*) FROM tiny WHERE a > 100 AND b <= 7",
    );
    assert_eq!(
        tiny_res.rows,
        vec![vec![ExactValue::Int(200), ExactValue::Int(1)]]
    );
    let tiny_stats = db_tiny.jit_stats();
    assert_eq!(tiny_stats.tier1_compiled, 0);
    assert_eq!(tiny_stats.tier1_execs, 0);
}

/// S9.1.3: running live SQL queries against a `Database` whose `CodeArena` denies executable
/// mappings (`ExecPolicy::NoExecSandbox` / simulated `EACCES`) produces zero panics, bit-identical
/// results to forced Tier-0, `tier1_execs == 0`, `tier1_compiled == 0`, and `tier0_fallbacks > 0`.
#[test]
fn s9_1_3_exec_denied_sandbox_falls_back_to_tier0_with_zero_panics() {
    let (db_ref, conn_ref) = open_sqlite_mem();
    let (db_deny, conn_deny) = open_sqlite_mem();
    seed_sqlite_corpus(&conn_ref);
    seed_sqlite_corpus(&conn_deny);

    db_ref.set_jit_tier_policy(TierPolicy::ForceTier0);
    let denied_exec = Arc::new(Executor::new(
        Executor::default_arena_budget_bytes(),
        ExecPolicy::NoExecSandbox,
    ));
    assert_eq!(
        denied_exec.arena_error(),
        Some(CodeArenaError::ExecDenied { os_error: None })
    );
    denied_exec.set_tier_policy(TierPolicy::ForceTier1);
    db_deny.set_jit_executor(denied_exec);

    let sqls = [
        "SELECT a + b, a - b, a * b, a / b, -a FROM tame_nums WHERE a > 0",
        "SELECT SUM(a), COUNT(*), COUNT(a), MIN(a), MAX(a) FROM tame_nums WHERE a > 0 AND b <= 20",
        "SELECT x + y, x * y FROM reals WHERE x > 0.0",
    ];
    for parallel in [ParallelMode::Off, ParallelMode::On] {
        conn_ref.set_parallel_mode(parallel);
        conn_deny.set_parallel_mode(parallel);
        for sql in &sqls {
            assert_eq!(
                query_stream(&conn_deny, sql),
                query_stream(&conn_ref, sql),
                "S9.1.3 fallback mismatch (parallel={parallel:?}): {sql}"
            );
        }
    }

    let stats = db_deny.jit_stats();
    println!("S9.1.3 denied sandbox stats: {stats:?}");
    assert_eq!(stats.tier1_execs, 0, "denied sandbox must never run Tier 1");
    assert_eq!(
        stats.tier1_compiled, 0,
        "denied sandbox must never compile Tier 1"
    );
    assert!(
        stats.tier0_fallbacks > 0,
        "denied sandbox must record Tier-0 fallbacks: {stats:?}"
    );
}

/// Prepared OLTP repeat-execution promotion: preparing a parameterized query once and executing it
/// repeatedly across varying bound parameters promotes it via ski-rental to Tier 1 and reuses the
/// compiled stencil with identical results vs forced Tier 0.
#[test]
fn prepared_oltp_repeat_execution_promotes_to_tier1_with_bound_params() {
    let setup = |conn: &Arc<Connection>| {
        exec_all(
            conn,
            "CREATE TABLE oltp (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        );
        exec_all(conn, "BEGIN");
        let mut ins = conn
            .prepare("INSERT INTO oltp VALUES (?1, ?2, ?3)")
            .unwrap();
        for i in 0..256i64 {
            ins.reset().unwrap();
            ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(i * 3 - 100))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(3).unwrap(), Value::from_i64(i % 29))
                .unwrap();
            assert_eq!(run_stmt_stream(&mut ins).error, None);
        }
        exec_all(conn, "COMMIT");
    };

    let (db_oracle, conn_oracle) = open_sqlite_mem();
    let (db_live, conn_live) = open_sqlite_mem();
    setup(&conn_oracle);
    setup(&conn_live);
    db_oracle.set_jit_tier_policy(TierPolicy::ForceTier0);
    assert_eq!(db_live.jit_tier_policy(), TierPolicy::Adaptive);

    let sql = "SELECT a + b * 2 FROM oltp WHERE a > ?1 AND b <= ?2";
    let mut stmt_oracle = conn_oracle.prepare(sql).unwrap();
    let mut stmt_live = conn_live.prepare(sql).unwrap();

    let mut promoted_round = None;
    let mut compiled_at_promotion = 0u64;
    for round in 0..400i64 {
        let lo = (round % 50) * 5 - 50;
        let hi = 10 + (round % 19);
        for stmt in [&mut stmt_oracle, &mut stmt_live] {
            stmt.reset().unwrap();
            stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(lo))
                .unwrap();
            stmt.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(hi))
                .unwrap();
        }
        let expected = run_stmt_stream(&mut stmt_oracle);
        let got = run_stmt_stream(&mut stmt_live);
        assert_eq!(got, expected, "OLTP mismatch at round {round}");

        let stats = db_live.jit_stats();
        if round == 0 {
            assert_eq!(
                stats.tier1_execs, 0,
                "first small OLTP run should stay on Tier 0"
            );
            assert!(stats.tier0_execs > 0);
        }
        if promoted_round.is_none() && stats.tier1_execs > 0 {
            promoted_round = Some(round);
            compiled_at_promotion = stats.tier1_compiled;
        }
    }

    let final_stats = db_live.jit_stats();
    println!("Prepared OLTP stats: promoted_round={promoted_round:?}, stats={final_stats:?}");
    if Isa::native().is_some() {
        let round = promoted_round.expect("prepared OLTP query never promoted to Tier 1");
        assert!(round >= 1, "promotion happened before round 1");
        assert!(
            final_stats.tier1_execs > 10,
            "promoted prepared statement must keep executing on Tier 1: {final_stats:?}"
        );
        assert_eq!(
            final_stats.tier1_compiled, compiled_at_promotion,
            "promoted prepared statement must reuse its compiled stencil without recompiling every run: {final_stats:?}"
        );
    }
}

/// Bounded arena eviction under live SQL: alternating two distinct compiled queries through a
/// single-slot `CodeArena` evicts cleanly without stale-code execution and returns exact results.
#[test]
fn bounded_arena_eviction_and_recompilation_under_live_sql() {
    let (db_ref, conn_ref) = open_sqlite_mem();
    let (db_small, conn_small) = open_sqlite_mem();
    seed_sqlite_corpus(&conn_ref);
    seed_sqlite_corpus(&conn_small);

    db_ref.set_jit_tier_policy(TierPolicy::ForceTier0);
    let slot_bytes = match Executor::new(1, ExecPolicy::Os).arena_error() {
        Some(CodeArenaError::BudgetTooSmall { slot_bytes, .. }) => slot_bytes,
        other => panic!("expected BudgetTooSmall for 1-byte arena, got {other:?}"),
    };
    let small_exec = Arc::new(Executor::new(slot_bytes, ExecPolicy::Os));
    small_exec.set_tier_policy(TierPolicy::ForceTier1);
    db_small.set_jit_executor(small_exec);

    let q1 = "SELECT a + b FROM tame_nums WHERE a > 0";
    let q2 = "SELECT a * b - 7 FROM tame_nums WHERE b > 0";
    let exp1 = query_stream(&conn_ref, q1);
    let exp2 = query_stream(&conn_ref, q2);

    let mut s1 = conn_small.prepare(q1).unwrap();
    let mut s2 = conn_small.prepare(q2).unwrap();
    for _ in 0..8 {
        s1.reset().unwrap();
        assert_eq!(run_stmt_stream(&mut s1), exp1);
        s2.reset().unwrap();
        assert_eq!(run_stmt_stream(&mut s2), exp2);
    }

    let stats = db_small.jit_stats();
    println!("Bounded eviction stats: {stats:?}");
    if Isa::native().is_some() {
        assert!(
            stats.evictions > 0,
            "1-slot arena alternating 2 queries must evict: {stats:?}"
        );
        assert!(
            stats.tier1_execs >= 16,
            "both queries must run on Tier 1: {stats:?}"
        );
    }
}

/// Deterministic in-memory `IO` that defers every read/write/sync/truncate completion until the
/// next `IO::step()`, forcing genuine `StepResult::IO` yields to the caller on cold-cache misses.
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

/// Regression test for FusedAgg SUM overflow handoff during cold-cache overflow-page I/O
/// suspension (ReadingCurrentRow / AdvancingNextRow) under both inline-completed (`MemoryIO`) and
/// genuinely deferred async (`DeferredMemoryIO`, `StepResult::IO` > 0) I/O. Verifies exact
/// `COUNT = 400` and bit-identical `SUM` across an independent plain-VDBE oracle
/// (`WHERE id > -100000`, `jit_execs == 0`), `ForceTier0`, `ForceTier1`, and default `Adaptive`.
#[test]
fn fused_agg_sum_overflow_across_cold_cache_io_matches_plain_vdbe() {
    let seed_big = |conn: &Arc<Connection>, variant: &str| {
        exec_all(
            conn,
            "CREATE TABLE big (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)",
        );
        let mut ins = conn.prepare("INSERT INTO big VALUES (?1, ?2, ?3)").unwrap();
        let pad = "x".repeat(9000);
        for i in 1..=400i64 {
            let v = match (variant, i) {
                ("ovf_then_real", 3) => Value::from_i64(i64::MAX),
                ("ovf_then_real", 390) => Value::from_f64(0.5),
                ("ovf_then_real", _) => Value::from_i64(1),
                ("ovf_all_int", 3) => Value::from_i64(i64::MAX),
                ("ovf_all_int", _) => Value::from_i64(1),
                ("ovf_then_cancel", 3) => Value::from_i64(i64::MAX),
                ("ovf_then_cancel", 4) => Value::from_i64(1),
                ("ovf_then_cancel", 390) => Value::from_i64(-10),
                ("ovf_then_cancel", _) => Value::from_i64(0),
                ("sub_then_add_in_range", 3) => Value::from_i64(i64::MAX),
                ("sub_then_add_in_range", 4) => Value::from_i64(-10),
                ("sub_then_add_in_range", 390) => Value::from_i64(1),
                ("sub_then_add_in_range", _) => Value::from_i64(0),
                _ => unreachable!("unknown variant"),
            };
            ins.reset().unwrap();
            ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(2).unwrap(), v).unwrap();
            ins.bind_at(NonZeroUsize::new(3).unwrap(), Value::from_text(pad.clone()))
                .unwrap();
            assert_eq!(run_stmt_stream(&mut ins).error, None);
        }
        let cs = query_stream(conn, "PRAGMA cache_size = 10");
        assert_eq!(cs.error, None);
    };

    let queries = [
        "SELECT SUM(v), COUNT(v), COUNT(*), MIN(v), MAX(v) FROM big",
        "SELECT SUM(v), COUNT(v) FROM big",
        "SELECT SUM(v) FROM big",
    ];

    for deferred_io in [false, true] {
        for variant in [
            "ovf_then_real",
            "ovf_all_int",
            "ovf_then_cancel",
            "sub_then_add_in_range",
        ] {
            let io: Arc<dyn IO> = if deferred_io {
                Arc::new(DeferredMemoryIO::new())
            } else {
                Arc::new(MemoryIO::new())
            };
            let db_path = format!("cold_cache_{deferred_io}_{variant}.db");
            let db =
                Database::open(io, &db_path, OpenOptions::new(Arc::new(SqliteDialect))).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            seed_big(&conn, variant);

            for sql in &queries {
                let oracle_sql = plain_vdbe_oracle_sql(sql);
                conn.set_parallel_mode(ParallelMode::Off);
                db.set_jit_tier_policy(TierPolicy::ForceTier1);
                let s_before_oracle = db.jit_stats();
                let (plain, plain_io) = query_stream_counting_io(&conn, &oracle_sql);
                let s_after_oracle = db.jit_stats();
                assert_eq!(
                    (s_after_oracle.tier0_execs + s_after_oracle.tier1_execs)
                        - (s_before_oracle.tier0_execs + s_before_oracle.tier1_execs),
                    0,
                    "plain-VDBE oracle must not invoke JIT (deferred={deferred_io}, {variant}, {oracle_sql})"
                );
                if deferred_io {
                    assert!(
                        plain_io > 0,
                        "deferred cold-cache scan must yield StepResult::IO ({variant}, {oracle_sql})"
                    );
                }

                // Independently verify hand-computed SQLite semantics on the oracle too.
                match variant {
                    "ovf_then_real" => {
                        assert_eq!(plain.error, None, "{variant}: {sql}");
                        assert_eq!(plain.rows.len(), 1);
                        if *sql == queries[0] {
                            assert_eq!(
                                plain.rows[0],
                                vec![
                                    ExactValue::FloatBits(9.223372036854776e18f64.to_bits()),
                                    ExactValue::Int(400),
                                    ExactValue::Int(400),
                                    ExactValue::FloatBits(0.5f64.to_bits()),
                                    ExactValue::Int(i64::MAX),
                                ]
                            );
                        } else if *sql == queries[1] {
                            assert_eq!(
                                plain.rows[0],
                                vec![
                                    ExactValue::FloatBits(9.223372036854776e18f64.to_bits()),
                                    ExactValue::Int(400),
                                ]
                            );
                        }
                    }
                    "ovf_all_int" | "ovf_then_cancel" => {
                        assert_eq!(
                            plain.error,
                            Some(ExactError::IntegerOverflow),
                            "{variant}: {sql}"
                        );
                    }
                    "sub_then_add_in_range" => {
                        assert_eq!(plain.error, None, "{variant}: {sql}");
                        assert_eq!(plain.rows.len(), 1);
                        assert_eq!(plain.rows[0][0], ExactValue::Int(i64::MAX - 9));
                        if sql.contains("COUNT(v)") {
                            assert_eq!(plain.rows[0][1], ExactValue::Int(400));
                        }
                    }
                    _ => unreachable!(),
                }

                for parallel in [ParallelMode::Off, ParallelMode::On] {
                    conn.set_parallel_mode(parallel);
                    for policy in [
                        TierPolicy::ForceTier0,
                        TierPolicy::ForceTier1,
                        TierPolicy::Adaptive,
                    ] {
                        db.set_jit_tier_policy(policy);
                        let s0 = db.jit_stats();
                        let (got, io_count) = query_stream_counting_io(&conn, sql);
                        let s1 = db.jit_stats();
                        let jit_delta = (s1.tier0_execs + s1.tier1_execs)
                            .saturating_sub(s0.tier0_execs + s0.tier1_execs);
                        if deferred_io && parallel == ParallelMode::Off {
                            assert!(
                                io_count > 0,
                                "deferred VDBE JIT scan must yield StepResult::IO ({variant}, {parallel:?}, {policy:?}, {sql})"
                            );
                        }
                        assert!(
                            jit_delta > 0,
                            "JIT must engage before handoff (deferred={deferred_io}, {variant}, {parallel:?}, {policy:?}, {sql})"
                        );
                        assert_eq!(
                            got, plain,
                            "cold-cache overflow mismatch (deferred={deferred_io}, {variant}, parallel={parallel:?}, policy={policy:?}): {sql}"
                        );
                    }
                }
            }
        }
    }
}

/// Parallel morsel SUM with intermediate i64 overflow that cancels back into range (`[MAX, 1, -10]`)
/// must match serial SQLite (`IntegerOverflow`), while `[MAX, -10, 1]` must return `Int(MAX - 9)`,
/// across both `ParallelMode::Off` and `ParallelMode::On` and all JIT policies.
#[test]
fn morsel_sum_intermediate_overflow_matches_plain_vdbe() {
    let (db, conn) = open_sqlite_mem();
    exec_all(
        &conn,
        "CREATE TABLE ovf_cancel (id INTEGER PRIMARY KEY, v INTEGER)",
    );
    exec_all(
        &conn,
        "CREATE TABLE in_range (id INTEGER PRIMARY KEY, v INTEGER)",
    );
    exec_all(&conn, "BEGIN");
    let mut ins_ovf = conn
        .prepare("INSERT INTO ovf_cancel VALUES (?1, ?2)")
        .unwrap();
    let mut ins_ok = conn
        .prepare("INSERT INTO in_range VALUES (?1, ?2)")
        .unwrap();
    for i in 1..=3000i64 {
        let v_ovf = match i {
            10 => i64::MAX,
            11 => 1,
            12 => -10,
            _ => 0,
        };
        let v_ok = match i {
            10 => i64::MAX,
            11 => -10,
            12 => 1,
            _ => 0,
        };
        for (stmt, val) in [(&mut ins_ovf, v_ovf), (&mut ins_ok, v_ok)] {
            stmt.reset().unwrap();
            stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            stmt.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(val))
                .unwrap();
            assert_eq!(run_stmt_stream(stmt).error, None);
        }
    }
    exec_all(&conn, "COMMIT");

    for (sql, expected) in [
        (
            "SELECT SUM(v) FROM ovf_cancel",
            StreamResult {
                rows: vec![],
                error: Some(ExactError::IntegerOverflow),
            },
        ),
        (
            "SELECT SUM(v) FROM in_range",
            StreamResult {
                rows: vec![vec![ExactValue::Int(i64::MAX - 9)]],
                error: None,
            },
        ),
    ] {
        conn.set_parallel_mode(ParallelMode::Off);
        let plain = query_stream(&conn, &plain_vdbe_oracle_sql(sql));
        assert_eq!(plain, expected, "plain VDBE oracle mismatch for {sql}");

        for parallel in [ParallelMode::Off, ParallelMode::On] {
            conn.set_parallel_mode(parallel);
            for policy in [
                TierPolicy::ForceTier0,
                TierPolicy::ForceTier1,
                TierPolicy::Adaptive,
            ] {
                db.set_jit_tier_policy(policy);
                let got = query_stream(&conn, sql);
                assert_eq!(
                    got, plain,
                    "morsel/JIT mismatch (parallel={parallel:?}, policy={policy:?}) for {sql}"
                );
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum InterruptibleOutcome {
    Rows(Vec<Vec<ExactValue>>),
    Interrupted,
    Error(ExactError),
}

fn run_stmt_interruptible(stmt: &mut Statement) -> InterruptibleOutcome {
    let mut rows = Vec::new();
    loop {
        match stmt.step() {
            Ok(StepResult::Row) => {
                let row = stmt.row().expect("StepResult::Row must carry a row");
                rows.push(row.get_values().map(ExactValue::from).collect());
            }
            Ok(StepResult::Done) => return InterruptibleOutcome::Rows(rows),
            Ok(StepResult::IO) => stmt._io().step().unwrap(),
            Ok(StepResult::Yield) => {}
            Ok(StepResult::Interrupt) => return InterruptibleOutcome::Interrupted,
            Ok(other) => panic!("unexpected step result: {other:?}"),
            Err(err) => return InterruptibleOutcome::Error(ExactError::from(err)),
        }
    }
}

fn run_sql_interruptible(conn: &Arc<Connection>, sql: &str) -> InterruptibleOutcome {
    let mut stmt = conn.prepare(sql).unwrap();
    run_stmt_interruptible(&mut stmt)
}

fn seed_interrupt_table(conn: &Arc<Connection>, n: i64) {
    exec_all(conn, "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)");
    exec_all(conn, "BEGIN");
    let mut ins = conn.prepare("INSERT INTO t VALUES (?1, ?2)").unwrap();
    for i in 1..=n {
        ins.reset().unwrap();
        ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
            .unwrap();
        ins.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(i % 7))
            .unwrap();
        assert_eq!(run_stmt_stream(&mut ins).error, None);
    }
    exec_all(conn, "COMMIT");
}

/// Deterministic monotonic clock over `MemoryIO`: advances by `step_nanos` on every
/// `current_time_monotonic` read so timeout tests never depend on wall-clock speed.
struct SteppingClockMemoryIO {
    inner: MemoryIO,
    now_nanos: AtomicU64,
    step_nanos: AtomicU64,
}

impl SteppingClockMemoryIO {
    fn new() -> Self {
        Self {
            inner: MemoryIO::new(),
            now_nanos: AtomicU64::new(0),
            step_nanos: AtomicU64::new(0),
        }
    }

    fn arm_step(&self, step_nanos: u64) {
        self.now_nanos.store(0, Ordering::SeqCst);
        self.step_nanos.store(step_nanos, Ordering::SeqCst);
    }

    fn freeze(&self) {
        self.step_nanos.store(0, Ordering::SeqCst);
    }
}

impl Clock for SteppingClockMemoryIO {
    fn current_time_monotonic(&self) -> MonotonicInstant {
        let step = self.step_nanos.load(Ordering::SeqCst);
        let cur = self.now_nanos.fetch_add(step, Ordering::SeqCst);
        MonotonicInstant::from_nanos(u128::from(cur))
    }

    fn current_time_wall_clock(&self) -> WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

impl IO for SteppingClockMemoryIO {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> amphora_engine::Result<Arc<dyn File>> {
        self.inner.open_file(path, flags, direct)
    }

    fn remove_file(&self, path: &str) -> amphora_engine::Result<()> {
        self.inner.remove_file(path)
    }

    fn file_id(&self, path: &str) -> amphora_engine::Result<FileId> {
        self.inner.file_id(path)
    }

    fn supports_shared_wal_coordination(&self) -> bool {
        self.inner.supports_shared_wal_coordination()
    }

    fn step(&self) -> amphora_engine::Result<()> {
        self.inner.step()
    }
}

/// Do: run FusedAgg, ExprAgg, filtered COUNT, and Project JIT scans under `ForceTier0`,
/// `ForceTier1`, and `Adaptive` with progress handlers at small (`ops = 100`), multi-fire
/// (`interrupt on 5th call`), large (`ops = 10_000 > MAX_CHECK_INTERVAL`), observational
/// (non-interrupting), and across prepared `Statement::reset()`.
/// Expect: every interrupting handler returns `StepResult::Interrupt` matching the plain-VDBE
/// oracle (`jit_execs == 0`) with exact call counts, `tier1_execs > 0` under `ForceTier1`, and
/// observational runs produce identical answers with `VmStep` reflecting scanned rows.
/// Serves: `CLAUDE.md` §2/§3 (bounded loops, no silently dropped cancellation), `T-T1.3.2`.
#[test]
fn jit_scans_honor_progress_handler_interrupt_and_cadence() {
    let (db, conn) = open_sqlite_mem();
    let n = 20_000i64;
    seed_interrupt_table(&conn, n);
    conn.set_parallel_mode(ParallelMode::Off);

    let cases = [
        ("fused_agg", "SELECT SUM(a) FROM t"),
        ("expr_agg", "SELECT SUM(a + 1) FROM t"),
        ("filtered_count", "SELECT COUNT(*) FROM t WHERE a = 3"),
        ("project_no_match", "SELECT id FROM t WHERE a = 100"),
        ("project_all_match", "SELECT id FROM t WHERE a >= 0"),
    ];

    for (label, sql) in cases {
        let oracle_sql = plain_vdbe_oracle_sql(sql);
        db.set_jit_tier_policy(TierPolicy::ForceTier1);
        let warm_oracle = run_sql_interruptible(&conn, &oracle_sql);
        assert!(
            matches!(warm_oracle, InterruptibleOutcome::Rows(_)),
            "oracle warm run failed for {label}: {warm_oracle:?}"
        );

        // Plain-VDBE oracle must interrupt on ops=100 without invoking JIT.
        let oracle_calls = Arc::new(AtomicU64::new(0));
        let f = Arc::clone(&oracle_calls);
        conn.set_progress_handler(
            100,
            Some(Box::new(move || {
                f.fetch_add(1, Ordering::SeqCst);
                true
            })),
        );
        let s0 = db.jit_stats();
        let oracle_got = run_sql_interruptible(&conn, &oracle_sql);
        let s1 = db.jit_stats();
        conn.set_progress_handler(0, None);
        assert_eq!(
            oracle_got,
            InterruptibleOutcome::Interrupted,
            "oracle {label}"
        );
        assert_eq!(
            oracle_calls.load(Ordering::SeqCst),
            1,
            "oracle calls {label}"
        );
        assert_eq!(
            (s1.tier0_execs + s1.tier1_execs) - (s0.tier0_execs + s0.tier1_execs),
            0,
            "oracle must not invoke JIT ({label})"
        );

        for policy in [
            TierPolicy::ForceTier0,
            TierPolicy::ForceTier1,
            TierPolicy::Adaptive,
        ] {
            db.set_jit_tier_policy(policy);
            // Warm cache/kernel without handler.
            let warm = run_sql_interruptible(&conn, sql);
            assert_eq!(warm, warm_oracle, "warm parity ({label}, {policy:?})");

            // 1. Small interval (ops = 100 < L1 batch), interrupt on 1st callback.
            let calls = Arc::new(AtomicU64::new(0));
            let f = Arc::clone(&calls);
            conn.set_progress_handler(
                100,
                Some(Box::new(move || {
                    f.fetch_add(1, Ordering::SeqCst);
                    true
                })),
            );
            let s0 = db.jit_stats();
            let got = run_sql_interruptible(&conn, sql);
            let s1 = db.jit_stats();
            conn.set_progress_handler(0, None);
            let jit_delta = (s1.tier0_execs + s1.tier1_execs) - (s0.tier0_execs + s0.tier1_execs);
            let tier1_delta = s1.tier1_execs - s0.tier1_execs;
            assert_eq!(
                got,
                InterruptibleOutcome::Interrupted,
                "ops=100 interrupt missed ({label}, {policy:?})"
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "ops=100 handler must fire once ({label}, {policy:?})"
            );
            assert!(jit_delta > 0, "JIT must run ({label}, {policy:?})");
            if policy == TierPolicy::ForceTier1 {
                assert!(tier1_delta > 0, "Tier-1 must run ({label})");
            }

            // 2. Multi-fire cadence: ops = 100, interrupt on 5th callback (proves step cadence
            // tracks ops even when L1 batch_rows * loop_insns >> ops).
            let calls = Arc::new(AtomicU64::new(0));
            let f = Arc::clone(&calls);
            conn.set_progress_handler(
                100,
                Some(Box::new(move || f.fetch_add(1, Ordering::SeqCst) + 1 >= 5)),
            );
            let got = run_sql_interruptible(&conn, sql);
            conn.set_progress_handler(0, None);
            assert_eq!(
                got,
                InterruptibleOutcome::Interrupted,
                "5th-callback interrupt missed ({label}, {policy:?})"
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                5,
                "must fire exactly 5 times before interrupting ({label}, {policy:?})"
            );

            // 3. Large interval (ops = 10_000 > MAX_CHECK_INTERVAL = 256): proves
            // `last_checked_vm_steps` never misses crossed multiples on large batches.
            let calls = Arc::new(AtomicU64::new(0));
            let f = Arc::clone(&calls);
            conn.set_progress_handler(
                10_000,
                Some(Box::new(move || {
                    f.fetch_add(1, Ordering::SeqCst);
                    true
                })),
            );
            let got = run_sql_interruptible(&conn, sql);
            conn.set_progress_handler(0, None);
            assert_eq!(
                got,
                InterruptibleOutcome::Interrupted,
                "ops=10_000 interrupt missed ({label}, {policy:?})"
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "ops=10_000 handler must fire once ({label}, {policy:?})"
            );

            // 4. Observational handler (never interrupts) + VmStep accounting + prepared reset().
            let mut stmt = conn.prepare(sql).unwrap();
            let calls = Arc::new(AtomicU64::new(0));
            let f = Arc::clone(&calls);
            conn.set_progress_handler(
                500,
                Some(Box::new(move || {
                    f.fetch_add(1, Ordering::SeqCst);
                    false
                })),
            );
            let obs = run_stmt_interruptible(&mut stmt);
            let vm_steps = stmt.stmt_status(StatementStatusCounter::VmStep);
            assert_eq!(
                obs, warm_oracle,
                "observational parity ({label}, {policy:?})"
            );
            assert!(
                calls.load(Ordering::SeqCst) >= 50,
                "observational progress handler must fire proportionally ({label}, {policy:?}, calls={})",
                calls.load(Ordering::SeqCst)
            );
            assert!(
                vm_steps >= n as u64,
                "VmStep must reflect scanned rows ({label}, {policy:?}, vm_steps={vm_steps})"
            );

            // Re-run the same prepared statement after reset() with an interrupting handler.
            stmt.reset().unwrap();
            let reset_calls = Arc::new(AtomicU64::new(0));
            let f = Arc::clone(&reset_calls);
            conn.set_progress_handler(
                100,
                Some(Box::new(move || {
                    f.fetch_add(1, Ordering::SeqCst);
                    true
                })),
            );
            let after_reset = run_stmt_interruptible(&mut stmt);
            conn.set_progress_handler(0, None);
            assert_eq!(
                after_reset,
                InterruptibleOutcome::Interrupted,
                "interrupt after Statement::reset() missed ({label}, {policy:?})"
            );
            assert_eq!(reset_calls.load(Ordering::SeqCst), 1);
        }
    }
}

/// Do: trigger `Connection::interrupt()` mid-scan across FusedAgg, ExprAgg, and Project JIT scans
/// (both via a non-interrupting callback setting `conn.interrupt()` and directly after yielding
/// row 1 of a `Project` scan with no progress handler installed) across `ForceTier0`, `ForceTier1`,
/// and `Adaptive`.
/// Expect: every scan terminates with `StepResult::Interrupt` promptly rather than scanning to EOF.
/// Serves: `CLAUDE.md` §2/§3 (bounded loops, no silently dropped cancellation), `T-T1.3.2`.
#[test]
fn jit_scans_honor_connection_interrupt() {
    let (db, conn) = open_sqlite_mem();
    seed_interrupt_table(&conn, 20_000);
    conn.set_parallel_mode(ParallelMode::Off);

    for (label, sql) in [
        ("fused_agg", "SELECT SUM(a) FROM t"),
        ("expr_agg", "SELECT SUM(a + 1) FROM t"),
        ("project_no_match", "SELECT id FROM t WHERE a = 100"),
    ] {
        for policy in [
            TierPolicy::ForceTier0,
            TierPolicy::ForceTier1,
            TierPolicy::Adaptive,
        ] {
            db.set_jit_tier_policy(policy);
            let conn_clone = Arc::clone(&conn);
            let fired = Arc::new(AtomicU64::new(0));
            let f = Arc::clone(&fired);
            // Return `false` from the progress handler itself so interruption MUST come from
            // `conn.interrupt()` being honored on the next batch yield.
            conn.set_progress_handler(
                100,
                Some(Box::new(move || {
                    if f.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                        conn_clone.interrupt();
                    }
                    false
                })),
            );
            let s0 = db.jit_stats();
            let got = run_sql_interruptible(&conn, sql);
            let s1 = db.jit_stats();
            conn.set_progress_handler(0, None);
            let jit_delta = (s1.tier0_execs + s1.tier1_execs) - (s0.tier0_execs + s0.tier1_execs);
            let tier1_delta = s1.tier1_execs - s0.tier1_execs;
            assert_eq!(
                got,
                InterruptibleOutcome::Interrupted,
                "conn.interrupt() ignored ({label}, {policy:?})"
            );
            assert!(jit_delta > 0, "JIT must run ({label}, {policy:?})");
            if policy == TierPolicy::ForceTier1 {
                assert!(tier1_delta > 0, "Tier-1 must run ({label})");
            }
        }
    }

    // Streaming `Project` scan with NO progress handler: call `conn.interrupt()` right after Row 1.
    for policy in [
        TierPolicy::ForceTier0,
        TierPolicy::ForceTier1,
        TierPolicy::Adaptive,
    ] {
        db.set_jit_tier_policy(policy);
        let mut stmt = conn.prepare("SELECT id FROM t WHERE a >= 0").unwrap();
        let first = loop {
            match stmt.step().unwrap() {
                StepResult::IO => stmt._io().step().unwrap(),
                StepResult::Yield => {}
                other => break other,
            }
        };
        assert!(
            matches!(first, StepResult::Row),
            "expected first row ({policy:?})"
        );
        conn.interrupt();
        let mut extra_rows = 0usize;
        let stopped = loop {
            match stmt.step().unwrap() {
                StepResult::Row => extra_rows += 1,
                StepResult::IO => stmt._io().step().unwrap(),
                StepResult::Yield => {}
                StepResult::Interrupt => break true,
                StepResult::Done => break false,
                other => panic!("unexpected step {other:?}"),
            }
        };
        assert!(
            stopped,
            "conn.interrupt() after Row 1 was ignored ({policy:?})"
        );
        assert!(
            extra_rows <= 256,
            "buffered Project rows overshot check interval ({policy:?}): {extra_rows}"
        );
    }
}

/// Do: drive FusedAgg, ExprAgg, and Project JIT scans against a deterministic stepping monotonic
/// clock (`SteppingClockMemoryIO`) with `set_query_timeout(2ms)` so the deadline expires right
/// after Batch 1 completes, across `ForceTier0`, `ForceTier1`, and `Adaptive` plus plain-VDBE
/// oracle.
/// Expect: every scan returns `StepResult::Interrupt` deterministically after JIT executes Batch 1
/// (`jit_delta > 0`, `tier1_delta > 0` under `ForceTier1`).
/// Serves: `CLAUDE.md` §2/§3/§4 (deadline-bounded loops, deterministic tests), `T-T1.3.2`.
#[test]
fn jit_scans_honor_query_timeout_deterministically() {
    let clock_io = Arc::new(SteppingClockMemoryIO::new());
    let io: Arc<dyn IO> = clock_io.clone();
    let db = Database::open(io, ":memory:", OpenOptions::new(Arc::new(SqliteDialect))).unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    seed_interrupt_table(&conn, 20_000);
    conn.set_parallel_mode(ParallelMode::Off);

    for (label, sql) in [
        ("fused_agg", "SELECT SUM(a) FROM t"),
        ("expr_agg", "SELECT SUM(a + 1) FROM t"),
        ("project_no_match", "SELECT id FROM t WHERE a = 100"),
    ] {
        // Plain-VDBE oracle interrupts deterministically with the same stepping clock.
        let oracle_sql = plain_vdbe_oracle_sql(sql);
        db.set_jit_tier_policy(TierPolicy::ForceTier1);
        clock_io.freeze();
        conn.set_query_timeout(Duration::from_millis(2));
        let mut oracle_stmt = conn.prepare(&oracle_sql).unwrap();
        clock_io.arm_step(1_000_000);
        let s0 = db.jit_stats();
        let oracle_got = run_stmt_interruptible(&mut oracle_stmt);
        let s1 = db.jit_stats();
        clock_io.freeze();
        conn.set_query_timeout(Duration::ZERO);
        assert_eq!(
            oracle_got,
            InterruptibleOutcome::Interrupted,
            "oracle {label}"
        );
        assert_eq!(
            (s1.tier0_execs + s1.tier1_execs) - (s0.tier0_execs + s0.tier1_execs),
            0,
            "oracle must not invoke JIT ({label})"
        );

        for policy in [
            TierPolicy::ForceTier0,
            TierPolicy::ForceTier1,
            TierPolicy::Adaptive,
        ] {
            db.set_jit_tier_policy(policy);
            clock_io.freeze();
            // Warm without timeout so JIT state is ready.
            let warm = run_sql_interruptible(&conn, sql);
            assert!(
                matches!(warm, InterruptibleOutcome::Rows(_)),
                "warm {label}"
            );

            conn.set_query_timeout(Duration::from_millis(2));
            let mut stmt = conn.prepare(sql).unwrap();
            // Read 1 (arm): 0ms -> deadline=2ms; Read 2 (Init): 1ms < 2ms -> enters JIT;
            // Read 3 (post-Batch-1 periodic_checks): 2ms >= 2ms -> Interrupt!
            clock_io.arm_step(1_000_000);
            let s0 = db.jit_stats();
            let got = run_stmt_interruptible(&mut stmt);
            let s1 = db.jit_stats();
            clock_io.freeze();
            conn.set_query_timeout(Duration::ZERO);

            let jit_delta = (s1.tier0_execs + s1.tier1_execs) - (s0.tier0_execs + s0.tier1_execs);
            let tier1_delta = s1.tier1_execs - s0.tier1_execs;
            assert_eq!(
                got,
                InterruptibleOutcome::Interrupted,
                "query_timeout ignored ({label}, {policy:?})"
            );
            assert!(
                jit_delta > 0,
                "JIT must execute Batch 1 before timeout interrupt ({label}, {policy:?})"
            );
            if policy == TierPolicy::ForceTier1 {
                assert!(
                    tier1_delta > 0,
                    "Tier-1 must execute Batch 1 before timeout interrupt ({label})"
                );
            }
        }
    }
}

fn query_stream_bound(conn: &Arc<Connection>, sql: &str, params: &[Value]) -> StreamResult {
    let mut stmt = match conn.prepare(sql) {
        Ok(stmt) => stmt,
        Err(err) => {
            return StreamResult {
                rows: Vec::new(),
                error: Some(ExactError::from(err)),
            };
        }
    };
    for (idx, val) in params.iter().enumerate() {
        stmt.bind_at(NonZeroUsize::new(idx + 1).unwrap(), val.clone())
            .unwrap();
    }
    run_stmt_stream(&mut stmt)
}

fn seed_real_precision_table(conn: &Arc<Connection>, create_sql: &str) {
    exec_all(conn, create_sql);
    let rows: &[(i64, i64, Value)] = &[
        (1, 1, Value::from_f64(-9_223_372_036_854_777_856.0)), // next_down(-2^63)
        (2, 2, Value::from_f64(-9_223_372_036_854_775_808.0)), // -2^63 (exact i64::MIN)
        (3, 3, Value::from_f64(-9_007_199_254_740_994.0)),     // -(2^53 + 2)
        (4, 4, Value::from_f64(-9_007_199_254_740_992.0)),     // -2^53
        (5, 5, Value::from_f64(-9_007_199_254_740_991.0)),     // -(2^53 - 1)
        (6, 6, Value::from_f64(-0.0)),
        (7, 7, Value::from_f64(0.0)),
        (8, 8, Value::from_f64(1.5)),
        (9, 9, Value::from_f64(9_007_199_254_740_991.0)), // 2^53 - 1
        (10, 10, Value::from_f64(9_007_199_254_740_992.0)), // 2^53
        (11, 11, Value::from_f64(9_007_199_254_740_994.0)), // 2^53 + 2
        (12, 12, Value::from_f64(9_223_372_036_854_774_784.0)), // 2^63 - 1024 (max exact i64)
        (13, 13, Value::from_f64(9_223_372_036_854_775_808.0)), // +2^63 (> i64::MAX)
        (14, 14, Value::Null),
    ];
    let mut stmt = conn
        .prepare("INSERT INTO real_prec VALUES ($1, $2, $3)")
        .unwrap();
    for (id, q, p) in rows {
        stmt.reset().unwrap();
        stmt.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(*id))
            .unwrap();
        stmt.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(*q))
            .unwrap();
        stmt.bind_at(NonZeroUsize::new(3).unwrap(), p.clone())
            .unwrap();
        let res = run_stmt_stream(&mut stmt);
        assert_eq!(res.error, None, "insert row {id} failed");
    }
}

/// Do: compare a `REAL` column against exact and inexact 64-bit integer operands (`2^53`,
/// `2^53 + 1`, `-(2^53 + 1)`, `i64::MAX`, `i64::MIN`, `i64::MIN + 1`, `2^63 - 1024`,
/// `2^63 - 1023`) across `<`, `<=`, `=`, `>`, `>=`, `!=`, reversed operands, `BETWEEN`, `IN`,
/// projected comparisons, arithmetic, aggregates, literals, and prepared-statement rebinding under
/// SQLite `ForceTier1`, `Adaptive` (default), and `ForceTier0`.
/// Expect: every answer matches the plain-VDBE oracle (`jit_delta == 0`) and hand-worked exact
/// integer-vs-real counts; exact operands (`2^53`, `-2^53`, `i64::MIN`) still execute on Tier 1.
/// Serves: `CLAUDE.md` §4/§6, `T-T1.3.2`.
#[test]
fn sqlite_real_vs_inexact_int_precision_parity_tier1_and_default() {
    let (db, conn) = open_sqlite_mem();
    conn.set_parallel_mode(ParallelMode::Off);
    seed_real_precision_table(
        &conn,
        "CREATE TABLE real_prec (id INTEGER PRIMARY KEY, q INTEGER, p REAL)",
    );
    // Also store integers directly through REAL affinity (whole-number integer storage).
    exec_all(
        &conn,
        "INSERT INTO real_prec VALUES (15, 15, 9007199254740993), (16, 16, 9223372036854775807), (17, 17, -9223372036854775808)",
    );

    let boundary_ints: &[i64] = &[
        9_007_199_254_740_992,     // 2^53 (exact)
        9_007_199_254_740_993,     // 2^53 + 1 (inexact)
        -9_007_199_254_740_992,    // -2^53 (exact)
        -9_007_199_254_740_993,    // -(2^53 + 1) (inexact)
        i64::MAX,                  // 2^63 - 1 (inexact)
        i64::MIN,                  // -2^63 (exact)
        i64::MIN + 1,              // -2^63 + 1 (inexact)
        9_223_372_036_854_774_784, // 2^63 - 1024 (exact)
        9_223_372_036_854_774_785, // 2^63 - 1023 (inexact)
    ];
    let ops = ["<", "<=", "=", ">", ">=", "!="];

    for op in ops {
        let param_queries = [
            format!("SELECT COUNT(*) FROM real_prec WHERE p {op} ?"),
            format!("SELECT COUNT(*) FROM real_prec WHERE ? {op} p"),
            format!("SELECT id FROM real_prec WHERE p {op} ?"),
            format!("SELECT p {op} ? FROM real_prec"),
            format!("SELECT SUM(q), COUNT(*), MIN(q), MAX(q) FROM real_prec WHERE p {op} ?"),
        ];
        for sql in &param_queries {
            let oracle_sql = plain_vdbe_oracle_sql(sql);
            for &bound in boundary_ints {
                let params = [Value::from_i64(bound)];
                db.set_jit_tier_policy(TierPolicy::ForceTier1);
                let ob = db.jit_stats();
                let expected = query_stream_bound(&conn, &oracle_sql, &params);
                let oa = db.jit_stats();
                assert_eq!(
                    (oa.tier0_execs + oa.tier1_execs) - (ob.tier0_execs + ob.tier1_execs),
                    0,
                    "oracle must bypass JIT: {oracle_sql}"
                );
                assert_eq!(expected.error, None, "oracle error for {sql} [{bound}]");

                for policy in [
                    TierPolicy::ForceTier1,
                    TierPolicy::Adaptive,
                    TierPolicy::ForceTier0,
                ] {
                    db.set_jit_tier_policy(policy);
                    let got = query_stream_bound(&conn, sql, &params);
                    assert_eq!(
                        got, expected,
                        "SQLite {policy:?} mismatch for `{sql}` with param {bound}"
                    );
                }
            }
        }

        // Literal constants (both in-loop `ConstInt` and hoisted `InvariantReg`).
        for &lit in &[
            9_007_199_254_740_992i64,
            9_007_199_254_740_993,
            -9_007_199_254_740_993,
            i64::MAX,
            i64::MIN,
        ] {
            let sql = format!("SELECT COUNT(*) FROM real_prec WHERE p {op} {lit}");
            let oracle_sql = plain_vdbe_oracle_sql(&sql);
            let expected = query_stream(&conn, &oracle_sql);
            for policy in [TierPolicy::ForceTier1, TierPolicy::Adaptive] {
                db.set_jit_tier_policy(policy);
                let got = query_stream(&conn, &sql);
                assert_eq!(
                    got, expected,
                    "SQLite literal {policy:?} mismatch for `{sql}`"
                );
            }
        }
    }

    // BETWEEN, IN, and REAL + ? arithmetic with inexact/exact integer params.
    let compound_cases: &[(&str, Vec<Value>)] = &[
        (
            "SELECT COUNT(*) FROM real_prec WHERE p BETWEEN ? AND ?",
            vec![
                Value::from_i64(9_007_199_254_740_992),
                Value::from_i64(9_007_199_254_740_993),
            ],
        ),
        (
            "SELECT COUNT(*) FROM real_prec WHERE p BETWEEN ? AND ?",
            vec![
                Value::from_i64(-9_007_199_254_740_993),
                Value::from_i64(9_007_199_254_740_993),
            ],
        ),
        (
            "SELECT COUNT(*) FROM real_prec WHERE p IN (?, ?)",
            vec![
                Value::from_i64(9_007_199_254_740_993),
                Value::from_i64(i64::MAX),
            ],
        ),
        (
            "SELECT COUNT(*) FROM real_prec WHERE p IN (?, ?)",
            vec![
                Value::from_i64(9_007_199_254_740_992),
                Value::from_i64(i64::MIN),
            ],
        ),
        (
            "SELECT p + ? FROM real_prec",
            vec![Value::from_i64(9_007_199_254_740_993)],
        ),
        (
            "SELECT p + ? FROM real_prec",
            vec![Value::from_i64(9_007_199_254_740_992)],
        ),
    ];
    for (sql, params) in compound_cases {
        let oracle_sql = plain_vdbe_oracle_sql(sql);
        let expected = query_stream_bound(&conn, &oracle_sql, params);
        for policy in [TierPolicy::ForceTier1, TierPolicy::Adaptive] {
            db.set_jit_tier_policy(policy);
            let got = query_stream_bound(&conn, sql, params);
            assert_eq!(got, expected, "SQLite compound {policy:?} mismatch: {sql}");
        }
    }

    // Hand-worked exact counts on `real_prec` (16 non-NULL rows:
    //   p < 2^53: ids 1..9, 17 -> 10 rows;
    //   p == 2^53: ids 10, 15 -> 2 rows;
    //   p == 2^53+2: id 11 -> 1 row;
    //   p == 2^63-1024: id 12 -> 1 row;
    //   p == +2^63: ids 13, 16 -> 2 rows).
    db.set_jit_tier_policy(TierPolicy::ForceTier1);
    assert_eq!(
        query_stream_bound(
            &conn,
            "SELECT COUNT(*) FROM real_prec WHERE p < ?",
            &[Value::from_i64(9_007_199_254_740_992)]
        )
        .rows,
        vec![vec![ExactValue::Int(10)]]
    );
    assert_eq!(
        query_stream_bound(
            &conn,
            "SELECT COUNT(*) FROM real_prec WHERE p < ?",
            &[Value::from_i64(9_007_199_254_740_993)]
        )
        .rows,
        vec![vec![ExactValue::Int(12)]]
    );
    assert_eq!(
        query_stream_bound(
            &conn,
            "SELECT COUNT(*) FROM real_prec WHERE p = ?",
            &[Value::from_i64(9_007_199_254_740_993)]
        )
        .rows,
        vec![vec![ExactValue::Int(0)]]
    );
    assert_eq!(
        query_stream_bound(
            &conn,
            "SELECT COUNT(*) FROM real_prec WHERE p = ?",
            &[Value::from_i64(i64::MAX)]
        )
        .rows,
        vec![vec![ExactValue::Int(0)]]
    );
    assert_eq!(
        query_stream_bound(
            &conn,
            "SELECT COUNT(*) FROM real_prec WHERE p < ?",
            &[Value::from_i64(i64::MAX)]
        )
        .rows,
        vec![vec![ExactValue::Int(14)]]
    );
    assert_eq!(
        query_stream_bound(
            &conn,
            "SELECT COUNT(*) FROM real_prec WHERE p = ?",
            &[Value::from_i64(i64::MIN)]
        )
        .rows,
        vec![vec![ExactValue::Int(2)]]
    );

    // Reusing one prepared statement across exact -> inexact -> exact -> inexact bindings must
    // preserve exact answers and still run Tier-1 on exact bindings.
    db.set_jit_tier_policy(TierPolicy::ForceTier1);
    let mut reused_lt = conn
        .prepare("SELECT COUNT(*) FROM real_prec WHERE p < ?")
        .unwrap();
    // Exact counts for `p < ?`:
    //   2^53: ids 1..9, 17 = 10
    //   2^53 + 1: ids 1..10, 15, 17 = 12
    //   i64::MIN (-2^63): id 1 = 1
    //   i64::MAX (2^63 - 1): ids 1..12, 15, 17 = 14
    //   -(2^53 + 1): ids 1, 2, 3, 17 = 4
    //   -2^53: ids 1, 2, 3, 17 = 4
    let rebind_lt: &[(i64, i64, bool)] = &[
        (9_007_199_254_740_992, 10, true),
        (9_007_199_254_740_993, 12, false),
        (i64::MIN, 1, true),
        (i64::MAX, 14, false),
        (-9_007_199_254_740_993, 4, false),
        (-9_007_199_254_740_992, 4, true),
    ];
    for &(param, expected_count, expect_tier1) in rebind_lt {
        reused_lt.reset().unwrap();
        reused_lt
            .bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(param))
            .unwrap();
        let before = db.jit_stats();
        let got = run_stmt_stream(&mut reused_lt);
        let after = db.jit_stats();
        assert_eq!(got.error, None);
        assert_eq!(
            got.rows,
            vec![vec![ExactValue::Int(expected_count)]],
            "rebound `<` statement mismatch for {param}"
        );
        if expect_tier1 && Isa::native().is_some() {
            assert!(
                after.tier1_execs > before.tier1_execs,
                "exact integer param {param} must still execute on Tier 1"
            );
        }
    }

    // Reusing `p <= ?` distinguishes `-2^53` (5 rows: ids 1, 2, 3, 4, 17) from `-(2^53 + 1)`
    // (4 rows: ids 1, 2, 3, 17) and `2^53` (12 rows) from `2^53 + 1` (12 rows).
    let mut reused_le = conn
        .prepare("SELECT COUNT(*) FROM real_prec WHERE p <= ?")
        .unwrap();
    let rebind_le: &[(i64, i64, bool)] = &[
        (-9_007_199_254_740_992, 5, true),
        (-9_007_199_254_740_993, 4, false),
        (i64::MIN, 3, true),
        (i64::MAX, 14, false),
    ];
    for &(param, expected_count, expect_tier1) in rebind_le {
        reused_le.reset().unwrap();
        reused_le
            .bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(param))
            .unwrap();
        let before = db.jit_stats();
        let got = run_stmt_stream(&mut reused_le);
        let after = db.jit_stats();
        assert_eq!(got.error, None);
        assert_eq!(
            got.rows,
            vec![vec![ExactValue::Int(expected_count)]],
            "rebound `<=` statement mismatch for {param}"
        );
        if expect_tier1 && Isa::native().is_some() {
            assert!(
                after.tier1_execs > before.tier1_execs,
                "exact integer param {param} must still execute on Tier 1 (`<=`)"
            );
        }
    }
}

/// Do: compare a PostgreSQL `DOUBLE PRECISION` column against exact and inexact 64-bit integer
/// parameters (`2^53`, `2^53 + 1`, `-(2^53 + 1)`, `i64::MAX`, `i64::MIN`) across `<`, `<=`, `=`,
/// `>`, `>=`, `!=`, reversed operands, `BETWEEN`, `IN`, literals, projected comparisons,
/// aggregates, and reused prepared statements under `ForceTier1` and `Adaptive` (default).
/// Expect: every answer matches the plain-VDBE oracle (`jit_delta == 0`), and exact integer
/// parameters still execute on Tier 1.
/// Serves: `CLAUDE.md` §4/§6, `T-T1.3.2`.
#[test]
fn postgres_real_vs_inexact_int_precision_parity_tier1_and_default() {
    let (db, conn) = open_postgres_mem();
    conn.set_parallel_mode(ParallelMode::Off);
    seed_real_precision_table(
        &conn,
        "CREATE TABLE real_prec (id BIGINT PRIMARY KEY, q BIGINT, p DOUBLE PRECISION)",
    );

    let boundary_ints: &[i64] = &[
        9_007_199_254_740_992,
        9_007_199_254_740_993,
        -9_007_199_254_740_992,
        -9_007_199_254_740_993,
        i64::MAX,
        i64::MIN,
        i64::MIN + 1,
    ];
    let ops = ["<", "<=", "=", ">", ">=", "!="];

    for op in ops {
        let queries = [
            format!("SELECT COUNT(*) FROM real_prec WHERE p {op} $1"),
            format!("SELECT COUNT(*) FROM real_prec WHERE $1 {op} p"),
            format!("SELECT id FROM real_prec WHERE p {op} $1"),
            format!("SELECT p {op} $1 FROM real_prec"),
            format!("SELECT SUM(q), COUNT(*), MIN(q), MAX(q) FROM real_prec WHERE p {op} $1"),
        ];
        for sql in &queries {
            let oracle_sql = plain_vdbe_oracle_sql(sql);
            for &bound in boundary_ints {
                let params = [Value::from_i64(bound)];
                db.set_jit_tier_policy(TierPolicy::ForceTier1);
                let ob = db.jit_stats();
                let expected = query_stream_bound(&conn, &oracle_sql, &params);
                let oa = db.jit_stats();
                assert_eq!(
                    (oa.tier0_execs + oa.tier1_execs) - (ob.tier0_execs + ob.tier1_execs),
                    0,
                    "PG oracle must bypass JIT: {oracle_sql}"
                );
                assert_eq!(expected.error, None, "PG oracle error for {sql} [{bound}]");

                for policy in [TierPolicy::ForceTier1, TierPolicy::Adaptive] {
                    db.set_jit_tier_policy(policy);
                    let got = query_stream_bound(&conn, sql, &params);
                    assert_eq!(
                        got, expected,
                        "PG {policy:?} mismatch for `{sql}` with param {bound}"
                    );
                }
            }
        }

        for &lit in &[
            9_007_199_254_740_992i64,
            9_007_199_254_740_993,
            -9_007_199_254_740_993,
            i64::MAX,
            i64::MIN,
        ] {
            let sql = format!("SELECT COUNT(*) FROM real_prec WHERE p {op} {lit}");
            let oracle_sql = plain_vdbe_oracle_sql(&sql);
            let expected = query_stream(&conn, &oracle_sql);
            for policy in [TierPolicy::ForceTier1, TierPolicy::Adaptive] {
                db.set_jit_tier_policy(policy);
                let got = query_stream(&conn, &sql);
                assert_eq!(got, expected, "PG literal {policy:?} mismatch for `{sql}`");
            }
        }
    }

    // BETWEEN and IN with boundary integer params in PG dialect.
    for (sql, params) in [
        (
            "SELECT COUNT(*) FROM real_prec WHERE p BETWEEN $1 AND $2",
            vec![
                Value::from_i64(9_007_199_254_740_992),
                Value::from_i64(9_007_199_254_740_993),
            ],
        ),
        (
            "SELECT COUNT(*) FROM real_prec WHERE p IN ($1, $2)",
            vec![
                Value::from_i64(9_007_199_254_740_993),
                Value::from_i64(i64::MAX),
            ],
        ),
    ] {
        let oracle_sql = plain_vdbe_oracle_sql(sql);
        let expected = query_stream_bound(&conn, &oracle_sql, &params);
        for policy in [TierPolicy::ForceTier1, TierPolicy::Adaptive] {
            db.set_jit_tier_policy(policy);
            let got = query_stream_bound(&conn, sql, &params);
            assert_eq!(got, expected, "PG compound {policy:?} mismatch: {sql}");
        }
    }

    // Reused prepared statement across exact & inexact bindings in PG dialect, confirming Tier 1
    // still executes for exact integers (`2^53`, `-2^53`, `i64::MIN`).
    db.set_jit_tier_policy(TierPolicy::ForceTier1);
    let sql = "SELECT COUNT(*) FROM real_prec WHERE p < $1";
    let oracle_sql = plain_vdbe_oracle_sql(sql);
    let mut reused = conn.prepare(sql).unwrap();
    for &(bound, expect_tier1) in &[
        (9_007_199_254_740_992, true),
        (9_007_199_254_740_993, false),
        (i64::MIN, true),
        (i64::MAX, false),
        (-9_007_199_254_740_993, false),
        (-9_007_199_254_740_992, true),
    ] {
        let expected = query_stream_bound(&conn, &oracle_sql, &[Value::from_i64(bound)]);
        reused.reset().unwrap();
        reused
            .bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(bound))
            .unwrap();
        let before = db.jit_stats();
        let got = run_stmt_stream(&mut reused);
        let after = db.jit_stats();
        assert_eq!(
            got, expected,
            "PG reused statement mismatch for param {bound}"
        );
        if expect_tier1 && Isa::native().is_some() {
            assert!(
                after.tier1_execs > before.tier1_execs,
                "PG exact integer param {bound} must still execute on Tier 1"
            );
        }
    }
}

/// Steps `sql` on `conn` until it has yielded `want` rows (or ended), then drops it: a consumer
/// that stops early, as a portal's row count or `FOR UPDATE ... SKIP LOCKED` does.
fn first_rows(conn: &Arc<Connection>, sql: &str, want: usize) -> Vec<Vec<ExactValue>> {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut rows = Vec::new();
    while rows.len() < want {
        match stmt.step().unwrap() {
            StepResult::Row => rows.push(
                stmt.row()
                    .unwrap()
                    .get_values()
                    .map(ExactValue::from)
                    .collect(),
            ),
            StepResult::IO => stmt._io().step().unwrap(),
            StepResult::Done => break,
            StepResult::Yield => {}
            other => panic!("unexpected step result: {other:?}"),
        }
    }
    rows
}

/// Kernel batches the database's JIT ran, on either tier.
fn jit_batches(db: &Arc<Database>) -> u64 {
    let stats = db.jit_stats();
    stats.tier0_execs + stats.tier1_execs
}

/// A versioned-storage SQLite database of `rows` unclaimed `jobs` (`worker = 0`) and one `flag`
/// row, and the single-threaded connection that made them.
fn versioned_jobs_db(rows: i64) -> (Arc<Database>, Arc<Connection>) {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = Database::open(io, ":memory:", OpenOptions::new(Arc::new(SqliteDialect))).unwrap();
    let admin = versioned_conn(&db);
    exec_all(
        &admin,
        "CREATE TABLE jobs (id INTEGER PRIMARY KEY, worker INTEGER NOT NULL)",
    );
    exec_all(
        &admin,
        "CREATE TABLE flag (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
    );
    exec_all(&admin, "INSERT INTO flag VALUES (1, 0)");
    exec_all(&admin, "BEGIN");
    let mut ins = admin.prepare("INSERT INTO jobs VALUES (?1, 0)").unwrap();
    for id in 1..=rows {
        ins.reset().unwrap();
        ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(id))
            .unwrap();
        assert_eq!(run_stmt_stream(&mut ins).error, None);
    }
    drop(ins);
    exec_all(&admin, "COMMIT");
    (db, admin)
}

fn versioned_conn(db: &Arc<Database>) -> Arc<Connection> {
    let conn = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    conn.set_parallel_mode(ParallelMode::Off);
    conn
}

/// CC-2.INT-PARSER / Item 2.2 (`AC-T1.1.1`), the SSI minimal-scan witness: a projection over a
/// cursor that keeps its reads for its transaction's validation runs on the interpreter, which
/// yields each row with its cursor on that row, so a SERIALIZABLE transaction whose consumer stops
/// after one row keeps no read of the rows after it (neither the next row nor one a JIT batch would
/// have read ahead to), and a concurrent SERIALIZABLE writer of such a row that read what the first
/// then writes forms no write-skew cycle with it: both commit (PostgreSQL SSI, Ports & Grittner,
/// VLDB 2012). The control, a consumer that does visit the written row, is refused, so the witness
/// is not vacuous. A SERIALIZABLE aggregate over the same table still runs in JIT batches.
#[test]
fn serializable_projection_stopped_after_a_row_keeps_no_read_past_it() {
    use amphora_engine::storage::versioned::switch::Level;
    const ROWS: i64 = 4096;
    let (db, admin) = versioned_jobs_db(ROWS);

    // `taken` rows claimed by a SERIALIZABLE claimer; a SERIALIZABLE writer reads `flag`, sets
    // `worker = 9` on row `written` and commits; the claimer then writes `flag` and commits.
    let claim = |taken: usize, written: i64, flag_v: i64| {
        let claimer = versioned_conn(&db);
        let writer = versioned_conn(&db);
        claimer.set_isolation(Level::Serializable);
        writer.set_isolation(Level::Serializable);
        exec_all(&claimer, "BEGIN");
        exec_all(&writer, "BEGIN");
        let before = jit_batches(&db);
        let claimed = first_rows(&claimer, "SELECT id FROM jobs WHERE worker = 0", taken);
        assert_eq!(
            jit_batches(&db),
            before,
            "the claimer's projection keeps its reads, so the interpreter runs it"
        );
        assert_eq!(
            query_stream(&writer, "SELECT v FROM flag WHERE id = 1").rows,
            vec![vec![ExactValue::Int(flag_v)]]
        );
        exec_all(
            &writer,
            &format!("UPDATE jobs SET worker = 9 WHERE id = {written}"),
        );
        exec_all(&writer, "COMMIT");
        exec_all(
            &claimer,
            &format!("UPDATE flag SET v = {} WHERE id = 1", flag_v + 1),
        );
        (claimed, claimer.execute("COMMIT"))
    };

    let (claimed, committed) = claim(1, 2, 0);
    assert_eq!(claimed, vec![vec![ExactValue::Int(1)]]);
    assert!(
        committed.is_ok(),
        "a claimer that stopped at row 1 read no later row: {committed:?}"
    );

    let (claimed, committed) = claim(1, 250, 1);
    assert_eq!(claimed, vec![vec![ExactValue::Int(1)]]);
    assert!(
        committed.is_ok(),
        "a claimer that stopped at row 1 read nothing ahead, not row 250: {committed:?}"
    );

    let (claimed, committed) = claim(2, 3, 2);
    assert_eq!(
        claimed,
        vec![vec![ExactValue::Int(1)], vec![ExactValue::Int(3)]]
    );
    assert!(
        matches!(committed, Err(LimboError::SerializationFailure)),
        "a claimer that visited row 3 must be refused: {committed:?}"
    );

    assert_eq!(
        query_stream(&admin, "SELECT id FROM jobs WHERE worker = 9").rows,
        vec![
            vec![ExactValue::Int(2)],
            vec![ExactValue::Int(3)],
            vec![ExactValue::Int(250)]
        ]
    );

    let serializable = versioned_conn(&db);
    serializable.set_isolation(Level::Serializable);
    exec_all(&serializable, "BEGIN");
    let before = jit_batches(&db);
    assert_eq!(
        query_stream(&serializable, "SELECT COUNT(*) FROM jobs WHERE worker = 0").rows,
        vec![vec![ExactValue::Int(ROWS - 3)]]
    );
    let aggregated = jit_batches(&db) - before;
    exec_all(&serializable, "COMMIT");
    assert!(
        aggregated > 0 && aggregated < ROWS as u64,
        "a SERIALIZABLE full-scan aggregate runs in JIT batches: {aggregated}"
    );
}

/// CC-2.INT-PARSER / Item 2.2 (`AC-T1.1.1`): a projection whose cursor keeps no reads for its
/// transaction's validation (a clean autocommit read's snapshot, READ COMMITTED's and REPEATABLE
/// READ's snapshot-validated transactions) yields every row from whole L1 batches, never one batch
/// per row (`WHERE worker = 0` holds for every row; a bare column list does not enter the JIT). One batch per row runs `ROWS` batches; an L1 batch holds at least 16 rows of a plan of
/// up to 28 nine-byte slots in the smallest cache `Executor::l1_batch_rows` sizes by (a 4 KiB
/// page), so whole batches run fewer than `ROWS / 16`.
#[test]
fn projection_whose_cursor_keeps_no_reads_runs_whole_l1_batches() {
    use amphora_engine::storage::versioned::switch::Level;
    const ROWS: i64 = 4096;
    let (db, admin) = versioned_jobs_db(ROWS);
    let every_id: Vec<Vec<ExactValue>> = (1..=ROWS).map(|id| vec![ExactValue::Int(id)]).collect();
    let whole_batches = |what: &str, batches: u64| {
        assert!(
            batches > 0 && batches < (ROWS / 16) as u64,
            "{what}: a full-table projection of {ROWS} rows ran {batches} JIT batches"
        );
    };

    let before = jit_batches(&db);
    assert_eq!(
        query_stream(&admin, "SELECT id FROM jobs WHERE worker = 0").rows,
        every_id
    );
    whole_batches("autocommit", jit_batches(&db) - before);

    for level in [Level::ReadCommitted, Level::RepeatableRead] {
        let conn = versioned_conn(&db);
        conn.set_isolation(level);
        exec_all(&conn, "BEGIN");
        let before = jit_batches(&db);
        assert_eq!(
            query_stream(&conn, "SELECT id FROM jobs WHERE worker = 0").rows,
            every_id
        );
        let batches = jit_batches(&db) - before;
        exec_all(&conn, "COMMIT");
        whole_batches(&format!("{level:?}"), batches);
    }
}
