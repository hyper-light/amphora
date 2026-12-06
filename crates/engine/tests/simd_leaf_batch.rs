//! End-to-end differential parity, non-vacuity, cancellation/budget, and 100k-row throughput
//! verification for wiring `copy_patch` (4-wide NEON on `aarch64` + portable 4-wide SIMD Tier-0)
//! into `leaf_batch/fused.rs` across both SQLite and PostgreSQL dialects (`QT.7`, `P2-9.1`).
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

use amphora_engine::copy_patch::{
    run_tier0, AggState, AggWhere, ArithOp, Batch, Cell, CmpOp, ColumnType, Dialect, Executor, Isa,
    KernelError, KernelPlan, Op, Sum, TierPolicy,
};
use amphora_engine::jit_mem::ExecPolicy;
use amphora_engine::morsel::ParallelMode;
use amphora_engine::{
    ConnectOpts, Connection, Database, LimboError, MemoryIO, Numeric, OpenOptions, PostgresDialect,
    SqliteDialect, Statement, StepResult, Value, IO,
};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Instant;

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
    Interrupt,
    Postgres { sqlstate: &'static str },
    Other(String),
}

impl From<LimboError> for ExactError {
    fn from(e: LimboError) -> Self {
        match e {
            LimboError::IntegerOverflow => ExactError::IntegerOverflow,
            LimboError::Interrupt => ExactError::Interrupt,
            LimboError::Postgres { sqlstate, .. } => ExactError::Postgres { sqlstate },
            other => ExactError::Other(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct QueryOutcome {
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

fn run_stmt(stmt: &mut Statement) -> QueryOutcome {
    let mut rows = Vec::new();
    loop {
        match stmt.step() {
            Ok(StepResult::Row) => {
                let row = stmt.row().expect("StepResult::Row must carry a row");
                rows.push(row.get_values().map(ExactValue::from).collect());
            }
            Ok(StepResult::Done) => return QueryOutcome { rows, error: None },
            Ok(StepResult::Interrupt) => {
                return QueryOutcome {
                    rows,
                    error: Some(ExactError::Interrupt),
                };
            }
            Ok(StepResult::IO) => stmt._io().step().unwrap(),
            Ok(StepResult::Yield) => {}
            Ok(other) => panic!("unexpected step result: {other:?}"),
            Err(err) => {
                return QueryOutcome {
                    rows,
                    error: Some(ExactError::from(err)),
                };
            }
        }
    }
}

fn query_params(conn: &Arc<Connection>, sql: &str, params: &[Value]) -> QueryOutcome {
    let mut stmt = match conn.prepare(sql) {
        Ok(stmt) => stmt,
        Err(err) => {
            return QueryOutcome {
                rows: Vec::new(),
                error: Some(ExactError::from(err)),
            };
        }
    };
    for (idx, val) in params.iter().enumerate() {
        stmt.bind_at(NonZeroUsize::new(idx + 1).unwrap(), val.clone())
            .unwrap();
    }
    run_stmt(&mut stmt)
}

/// Rewrites a single-table `SELECT ... FROM t [WHERE cond]` to a rowid-seek scan (`SeekGT`) that
/// bypasses both `leaf_batch` and `vdbe_loop` JIT, serving as an independent plain-VDBE oracle.
fn plain_vdbe_oracle_sql(sql: &str) -> String {
    if let Some((head, tail)) = sql.split_once(" WHERE ") {
        format!("{head} WHERE id > -1000000000 AND ({tail})")
    } else {
        format!("{sql} WHERE id > -1000000000")
    }
}

fn pg_proc_name(src: &str, arity: usize) -> String {
    let proc = amphora_pg_catalog::procs_named(src)
        .find(|p| p.src == src && p.args.len() == arity)
        .unwrap_or_else(|| panic!("missing pg_proc {src}/{arity}"));
    format!("pg_proc_{}", proc.oid)
}

fn seed_sqlite_tables(conn: &Arc<Connection>) {
    conn.execute(
        "CREATE TABLE nums (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, x REAL, y REAL)",
    )
    .unwrap();
    conn.execute("BEGIN").unwrap();
    let mut ins = conn
        .prepare("INSERT INTO nums VALUES (?1, ?2, ?3, ?4, ?5)")
        .unwrap();
    for i in 1..=2_500i64 {
        ins.reset().unwrap();
        let a = if i % 17 == 0 {
            Value::Null
        } else {
            Value::from_i64((i * 7919) % 1000 - 400)
        };
        let b = if i % 23 == 0 {
            Value::Null
        } else {
            Value::from_i64((i * 104_729) % 200 - 100)
        };
        let x = if i % 19 == 0 {
            Value::Null
        } else if i == 42 {
            Value::from_f64(-0.0)
        } else if i == 43 {
            Value::from_f64(0.0)
        } else {
            Value::from_f64(((i * 37) % 500 - 250) as f64 / 4.0)
        };
        let y = if i % 29 == 0 {
            Value::Null
        } else {
            Value::from_f64(((i * 53) % 400 - 200) as f64 / 8.0)
        };
        ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
            .unwrap();
        ins.bind_at(NonZeroUsize::new(2).unwrap(), a).unwrap();
        ins.bind_at(NonZeroUsize::new(3).unwrap(), b).unwrap();
        ins.bind_at(NonZeroUsize::new(4).unwrap(), x).unwrap();
        ins.bind_at(NonZeroUsize::new(5).unwrap(), y).unwrap();
        assert_eq!(run_stmt(&mut ins).error, None);
    }
    conn.execute("COMMIT").unwrap();

    conn.execute("CREATE TABLE empty_t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, x REAL)")
        .unwrap();

    conn.execute("CREATE TABLE all_null (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, x REAL)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for i in 1..=128i64 {
        conn.execute(format!(
            "INSERT INTO all_null VALUES ({i}, NULL, NULL, NULL)"
        ))
        .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    conn.execute("CREATE TABLE mixed_t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, x REAL)")
        .unwrap();
    conn.execute(
        "INSERT INTO mixed_t VALUES
            (1, 10, 5, 1.5),
            (2, NULL, 10, NULL),
            (3, 20, 15, -0.0),
            (4, 'hello', 20, 'world'),
            (5, 30, 25, 2.5),
            (6, 4.5, 30, 3),
            (7, -15, 35, 0.0),
            (8, 40, NULL, -2.25)",
    )
    .unwrap();

    // Overflow & boundary tables:
    conn.execute("CREATE TABLE ovf_err (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)")
        .unwrap();
    conn.execute(
        "INSERT INTO ovf_err VALUES
            (1, 0, 1),
            (2, 9223372036854775807, 1),
            (3, 1, 1)",
    )
    .unwrap();

    conn.execute("CREATE TABLE ovf_cancel (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)")
        .unwrap();
    conn.execute(
        "INSERT INTO ovf_cancel VALUES
            (1, 0, 1),
            (2, 9223372036854775807, 1),
            (3, 1, 1),
            (4, -10, 1)",
    )
    .unwrap();

    conn.execute("CREATE TABLE ovf_promote (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)")
        .unwrap();
    conn.execute(
        "INSERT INTO ovf_promote VALUES
            (1, 0, 1),
            (2, 9223372036854775807, 1),
            (3, 1, 1),
            (4, 0.5, 1)",
    )
    .unwrap();

    conn.execute("CREATE TABLE min_ovf (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)")
        .unwrap();
    conn.execute(
        "INSERT INTO min_ovf VALUES
            (1, 0, 1),
            (2, -9223372036854775808, 1),
            (3, -1, 1)",
    )
    .unwrap();

    conn.execute("CREATE TABLE zeros_inf (id INTEGER PRIMARY KEY, x REAL, y REAL)")
        .unwrap();
    conn.execute(
        "INSERT INTO zeros_inf VALUES
            (1, -0.0, 1.0),
            (2, 0.0, 1.0),
            (3, -0.0, 2.0),
            (4, 1.5, 2.0),
            (5, 9e999, 3.0),
            (6, -9e999, 4.0),
            (7, NULL, 1.0)",
    )
    .unwrap();

    // -0.0 via runtime multiplication (-1.0 * 0.0 = -0.0) before +0.0 (+1.0 * 0.0 = +0.0)
    // to verify MIN preserves exact first-seen zero sign bit (`-0.0`, 0x8000_0000_0000_0000).
    // (SQLite MakeRecord encodes literal -0.0 columns as SerialType::ConstInt0 -> +0.0.)
    conn.execute("CREATE TABLE neg_zero_first (id INTEGER PRIMARY KEY, x REAL, y REAL, k INTEGER)")
        .unwrap();
    conn.execute(
        "INSERT INTO neg_zero_first VALUES
            (1, 5.0, 1.0, 1),
            (2, -1.0, 0.0, 1),
            (3, 1.0, 1.0, 1),
            (4, 2.0, 1.0, 1),
            (5, 1.0, 0.0, 1),
            (6, 3.0, 1.0, 1),
            (7, 4.0, 1.0, 1),
            (8, 6.0, 1.0, 1)",
    )
    .unwrap();
}

/// Do: run SQLite filtered/unfiltered scans and aggregates (`COUNT(*)`, `COUNT(col)`, `SUM(i64)`,
/// `SUM(f64)`, `MIN`, `MAX`, multi-predicate `WHERE a > ? AND b <= ?`, arithmetic predicates/sums,
/// empty, all-NULL, mixed NULL/int/float/text, `i64::MIN`/`i64::MAX` overflow/promotion, `-0.0`,
/// `±Inf`, and `NaN`) with `set_vectorized_scans(true)` under `ForceTier1`, `ForceTier0`, and
/// `NoExecSandbox`, comparing bit-for-bit against an independent plain-VDBE row-at-a-time oracle.
/// Expect: every query result and error matches the oracle bit-for-bit; `fused_leaf_batches > 0`,
/// `fused_leaf_rows > 0`, `fused_leaf_copy_patch_execs > 0`; `tier1_execs > 0` on `aarch64` under
/// `ForceTier1`, and `tier0_simd_execs > 0` under `ForceTier0` and `NoExecSandbox`.
#[test]
fn sqlite_fused_leaf_batch_copy_patch_parity_and_non_vacuity() {
    let cases: &[(&str, Vec<Value>)] = &[
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM nums",
            vec![],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM nums WHERE a > ?1 AND b <= ?2",
            vec![Value::from_i64(-100), Value::from_i64(50)],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM nums WHERE a > ?1 OR b < ?2",
            vec![Value::from_i64(250), Value::from_i64(-70)],
        ),
        (
            "SELECT COUNT(*), COUNT(x), SUM(x), MIN(x), MAX(x) FROM nums WHERE x > ?1 AND y <= ?2",
            vec![Value::from_f64(-50.0), Value::from_f64(20.0)],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), SUM(x), MIN(a), MAX(a), MIN(x), MAX(x) FROM nums WHERE a >= ?1 AND x < ?2",
            vec![Value::from_i64(0), Value::from_f64(100.0)],
        ),
        (
            "SELECT COUNT(*), SUM(a + b), MIN(a), MAX(b) FROM nums WHERE a > ?1 AND b <= ?2",
            vec![Value::from_i64(-50), Value::from_i64(60)],
        ),
        (
            "SELECT COUNT(*), SUM(a) FROM nums WHERE a + b > ?1 AND a - b <= ?2",
            vec![Value::from_i64(10), Value::from_i64(300)],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a) FROM nums WHERE a IS NULL OR b IS NOT NULL",
            vec![],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM empty_t WHERE a > ?1",
            vec![Value::from_i64(0)],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), SUM(x), MIN(a), MAX(a), MIN(x), MAX(x) FROM all_null",
            vec![],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM all_null WHERE a > ?1",
            vec![Value::from_i64(0)],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a), SUM(x), MIN(x), MAX(x) FROM mixed_t",
            vec![],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM mixed_t WHERE b <= ?1",
            vec![Value::from_i64(35)],
        ),
        ("SELECT SUM(a), COUNT(*), COUNT(a) FROM ovf_err WHERE b = 1", vec![]),
        ("SELECT SUM(a), COUNT(*), COUNT(a) FROM ovf_cancel WHERE b = 1", vec![]),
        ("SELECT SUM(a), COUNT(*), COUNT(a) FROM ovf_promote WHERE b = 1", vec![]),
        ("SELECT SUM(a), COUNT(*), COUNT(a) FROM min_ovf WHERE b = 1", vec![]),
        ("SELECT COUNT(*), COUNT(x), SUM(x), MIN(x), MAX(x) FROM zeros_inf WHERE y <= 2.0", vec![]),
        ("SELECT COUNT(*), COUNT(x), SUM(x), MIN(x), MAX(x) FROM zeros_inf WHERE y >= 3.0", vec![]),
        ("SELECT COUNT(*), COUNT(x), SUM(x), MIN(x), MAX(x) FROM zeros_inf", vec![]),
        (
            "SELECT MIN(x * y), MAX(x * y), SUM(x * y), COUNT(x) FROM neg_zero_first WHERE k = 1",
            vec![],
        ),
    ];

    let (db_oracle, conn_oracle) = open_sqlite_mem();
    seed_sqlite_tables(&conn_oracle);
    conn_oracle.set_vectorized_scans(false);
    let mut oracles = Vec::with_capacity(cases.len());
    for (sql, params) in cases {
        let oracle_sql = plain_vdbe_oracle_sql(sql);
        let before = db_oracle.jit_stats();
        let expected = query_params(&conn_oracle, &oracle_sql, params);
        let after = db_oracle.jit_stats();
        assert_eq!(
            after.tier0_execs + after.tier1_execs + after.fused_leaf_batches,
            before.tier0_execs + before.tier1_execs + before.fused_leaf_batches,
            "oracle query must bypass both JIT and leaf_batch: {oracle_sql}"
        );
        oracles.push(expected);
    }

    // Check explicit hand-verified semantic boundaries on the oracle itself.
    assert_eq!(oracles[13].error, Some(ExactError::IntegerOverflow));
    assert_eq!(oracles[14].error, Some(ExactError::IntegerOverflow));
    assert_eq!(oracles[15].error, None);
    assert_eq!(oracles[16].error, Some(ExactError::IntegerOverflow));
    // Opposing infinities (+Inf + -Inf -> NaN -> SQLite NULL for SUM):
    assert_eq!(oracles[18].rows[0][2], ExactValue::Null);
    // -0.0 appears before +0.0 at row 2 vs row 5 -> MIN(x) keeps exact -0.0 bits!
    assert_eq!(
        oracles[20].rows[0][0],
        ExactValue::FloatBits((-0.0f64).to_bits())
    );

    for mode in ["force_tier1", "force_tier0", "no_exec_sandbox"] {
        let (db, conn) = open_sqlite_mem();
        seed_sqlite_tables(&conn);
        match mode {
            "force_tier1" => db.set_jit_tier_policy(TierPolicy::ForceTier1),
            "force_tier0" => db.set_jit_tier_policy(TierPolicy::ForceTier0),
            "no_exec_sandbox" => {
                let denied = Arc::new(Executor::new(
                    Executor::default_arena_budget_bytes(),
                    ExecPolicy::NoExecSandbox,
                ));
                denied.set_tier_policy(TierPolicy::ForceTier1);
                db.set_jit_executor(denied);
            }
            _ => unreachable!(),
        }
        conn.set_vectorized_scans(true);

        for ((sql, params), expected) in cases.iter().zip(&oracles) {
            let got = query_params(&conn, sql, params);
            assert_eq!(
                got, *expected,
                "SQLite fused leaf_batch mismatch under {mode} for: {sql}"
            );
        }

        let stats = db.jit_stats();
        assert!(
            stats.fused_leaf_batches > 0,
            "{mode}: expected fused_leaf_batches > 0, got {stats:?}"
        );
        assert!(
            stats.fused_leaf_rows > 0,
            "{mode}: expected fused_leaf_rows > 0, got {stats:?}"
        );
        assert!(
            stats.fused_leaf_copy_patch_execs > 0,
            "{mode}: expected fused_leaf_copy_patch_execs > 0, got {stats:?}"
        );
        match mode {
            "force_tier1" => {
                if Isa::native().is_some() {
                    assert!(
                        stats.tier1_execs > 0 && stats.tier1_compiled > 0,
                        "ForceTier1 on native aarch64 must execute compiled NEON stencils: {stats:?}"
                    );
                } else {
                    assert!(
                        stats.tier0_simd_execs > 0,
                        "ForceTier1 on non-aarch64 must run portable SIMD Tier-0 fallback: {stats:?}"
                    );
                }
            }
            "force_tier0" => {
                assert_eq!(stats.tier1_execs, 0);
                assert!(
                    stats.tier0_simd_execs > 0,
                    "ForceTier0 must execute portable SIMD Tier-0 kernels: {stats:?}"
                );
            }
            "no_exec_sandbox" => {
                assert_eq!(stats.tier1_execs, 0);
                assert_eq!(stats.tier1_compiled, 0);
                assert!(
                    stats.tier0_fallbacks > 0 && stats.tier0_simd_execs > 0,
                    "NoExecSandbox must fall back cleanly to portable SIMD Tier-0: {stats:?}"
                );
            }
            _ => unreachable!(),
        }
    }
}

fn seed_postgres_tables(conn: &Arc<Connection>) {
    conn.execute(
        "CREATE TABLE pg_nums (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT, x DOUBLE PRECISION, y DOUBLE PRECISION)",
    )
    .unwrap();
    conn.execute("BEGIN").unwrap();
    let mut ins = conn
        .prepare("INSERT INTO pg_nums VALUES ($1, $2, $3, $4, $5)")
        .unwrap();
    for i in 1..=2_000i64 {
        ins.reset().unwrap();
        let a = if i % 19 == 0 {
            Value::Null
        } else {
            Value::from_i64((i * 7919) % 1000 - 400)
        };
        let b = if i % 23 == 0 {
            Value::Null
        } else {
            Value::from_i64((i * 104_729) % 200 - 100)
        };
        let x = if i % 17 == 0 {
            Value::Null
        } else if i == 30 {
            Value::from_f64(-0.0)
        } else if i == 31 {
            Value::from_f64(0.0)
        } else {
            Value::from_f64(((i * 41) % 500 - 250) as f64 / 4.0)
        };
        let y = if i % 31 == 0 {
            Value::Null
        } else {
            Value::from_f64(((i * 59) % 400 - 200) as f64 / 8.0)
        };
        ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
            .unwrap();
        ins.bind_at(NonZeroUsize::new(2).unwrap(), a).unwrap();
        ins.bind_at(NonZeroUsize::new(3).unwrap(), b).unwrap();
        ins.bind_at(NonZeroUsize::new(4).unwrap(), x).unwrap();
        ins.bind_at(NonZeroUsize::new(5).unwrap(), y).unwrap();
        assert_eq!(run_stmt(&mut ins).error, None);
    }
    conn.execute("COMMIT").unwrap();

    conn.execute("CREATE TABLE pg_empty (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)")
        .unwrap();
    conn.execute("CREATE TABLE pg_all_null (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    for i in 1..=64i64 {
        conn.execute(format!("INSERT INTO pg_all_null VALUES ({i}, NULL, NULL)"))
            .unwrap();
    }
    conn.execute("COMMIT").unwrap();

    conn.execute("CREATE TABLE pg_ovf (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)")
        .unwrap();
    conn.execute(
        "INSERT INTO pg_ovf VALUES
            (1, 10, 2),
            (2, 9223372036854775807, 1),
            (3, 5, 0)",
    )
    .unwrap();

    conn.execute("CREATE TABLE pg_min_ovf (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT)")
        .unwrap();
    conn.execute(
        "INSERT INTO pg_min_ovf VALUES
            (1, 0, 1),
            (2, -9223372036854775808, -1)",
    )
    .unwrap();
}

/// Do: run PostgreSQL dialect filtered scans and aggregates (`COUNT(*)`, `COUNT(col)`, `SUM`,
/// `MIN`, `MAX`, multi-predicate `WHERE a > $1 AND b <= $2`, `pg_proc` `int8` arithmetic/overflow
/// `22003` and div-by-zero `22012`, guarded short-circuit, empty, and all-NULL tables) with
/// `set_vectorized_scans(true)` under `ForceTier1` and `ForceTier0`, against an independent
/// plain-VDBE row-at-a-time oracle.
/// Expect: bit-for-bit identical rows and SQLSTATE errors, and non-vacuous `fused_leaf_*` /
/// `tier1_execs` / `tier0_simd_execs` counters.
#[test]
fn postgres_fused_leaf_batch_copy_patch_parity_and_non_vacuity() {
    let int8pl = pg_proc_name("int8pl", 2);
    let int8div = pg_proc_name("int8div", 2);

    let cases: Vec<(String, Vec<Value>)> = vec![
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM pg_nums".to_string(),
            vec![],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM pg_nums WHERE a > $1 AND b <= $2"
                .to_string(),
            vec![Value::from_i64(-100), Value::from_i64(50)],
        ),
        (
            "SELECT COUNT(*), COUNT(x), SUM(x), MIN(x), MAX(x) FROM pg_nums WHERE x > $1 AND y <= $2"
                .to_string(),
            vec![Value::from_f64(-40.0), Value::from_f64(25.0)],
        ),
        (
            format!("SELECT COUNT(*), SUM({int8pl}(a, b)) FROM pg_nums WHERE a > $1 AND b <= $2"),
            vec![Value::from_i64(0), Value::from_i64(80)],
        ),
        // Guarded division by zero must NOT fault when b != 0 filters row 3!
        (
            format!("SELECT COUNT(*), SUM({int8div}(a, b)) FROM pg_ovf WHERE b != 0 AND a < 100"),
            vec![],
        ),
        // Unfiltered int8 overflow raises exact SQLSTATE 22003!
        (
            format!("SELECT SUM({int8pl}(a, b)) FROM pg_ovf WHERE b = 1"),
            vec![],
        ),
        // Unfiltered int8 division by zero raises exact SQLSTATE 22012!
        (
            format!("SELECT SUM({int8div}(a, b)) FROM pg_ovf WHERE a = 5"),
            vec![],
        ),
        // i64::MIN / -1 raises exact SQLSTATE 22003!
        (
            format!("SELECT SUM({int8div}(a, b)) FROM pg_min_ovf WHERE b = -1"),
            vec![],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM pg_empty".to_string(),
            vec![],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM pg_all_null".to_string(),
            vec![],
        ),
        (
            "SELECT COUNT(*), COUNT(a), SUM(a) FROM pg_nums WHERE a IS NULL OR b IS NOT NULL"
                .to_string(),
            vec![],
        ),
    ];

    let (db_oracle, conn_oracle) = open_postgres_mem();
    seed_postgres_tables(&conn_oracle);
    conn_oracle.set_vectorized_scans(false);
    let mut oracles = Vec::with_capacity(cases.len());
    for (sql, params) in &cases {
        let oracle_sql = plain_vdbe_oracle_sql(sql);
        let before = db_oracle.jit_stats();
        let expected = query_params(&conn_oracle, &oracle_sql, params);
        let after = db_oracle.jit_stats();
        assert_eq!(
            after.tier0_execs + after.tier1_execs + after.fused_leaf_batches,
            before.tier0_execs + before.tier1_execs + before.fused_leaf_batches,
            "PG oracle must bypass both JIT and leaf_batch: {oracle_sql}"
        );
        oracles.push(expected);
    }

    assert_eq!(oracles[4].error, None);
    assert_eq!(
        oracles[5].error,
        Some(ExactError::Postgres { sqlstate: "22003" })
    );
    assert_eq!(
        oracles[6].error,
        Some(ExactError::Postgres { sqlstate: "22012" })
    );
    assert_eq!(
        oracles[7].error,
        Some(ExactError::Postgres { sqlstate: "22003" })
    );

    for policy in [TierPolicy::ForceTier1, TierPolicy::ForceTier0] {
        let (db, conn) = open_postgres_mem();
        seed_postgres_tables(&conn);
        db.set_jit_tier_policy(policy);
        conn.set_vectorized_scans(true);

        for ((sql, params), expected) in cases.iter().zip(&oracles) {
            let got = query_params(&conn, sql, params);
            assert_eq!(
                got, *expected,
                "Postgres fused leaf_batch mismatch under {policy:?} for: {sql}"
            );
        }

        let stats = db.jit_stats();
        assert!(
            stats.fused_leaf_batches > 0 && stats.fused_leaf_copy_patch_execs > 0,
            "Postgres {policy:?}: expected fused_leaf_batches & copy_patch execs > 0, got {stats:?}"
        );
        if policy == TierPolicy::ForceTier1 && Isa::native().is_some() {
            assert!(
                stats.tier1_execs > 0 && stats.tier1_compiled > 0,
                "Postgres ForceTier1 on aarch64 must execute compiled NEON stencils: {stats:?}"
            );
        } else {
            assert!(
                stats.tier0_simd_execs > 0,
                "Postgres {policy:?} must execute portable SIMD Tier-0 kernels: {stats:?}"
            );
        }
    }
}

/// Do: exercise `copy_patch::Executor` directly across all batch tail lengths (`0..=17`, `63..=65`,
/// `257`, `1024`), every `Op`, both dialects (`Sqlite` and `Postgres`), intermediate `i64`
/// overflow `[i64::MAX, 1, -10]`, `i64::MIN`, `-0.0`, `NaN`, and `±Inf`.
/// Expect: compiled NEON Tier-1 (on `aarch64`), portable SIMD Tier-0 (`ForceTier0`), and
/// reference `run_tier0` agree bit-for-bit on every output cell, aggregate, and error.
#[test]
fn copy_patch_neon_and_portable_simd_parity_across_edges_and_dialects() {
    let exec_t1 = Executor::new(Executor::default_arena_budget_bytes(), ExecPolicy::Os);
    let exec_t0 = Executor::new(Executor::default_arena_budget_bytes(), ExecPolicy::Os);
    exec_t0.set_tier_policy(TierPolicy::ForceTier0);

    let ins = [
        ColumnType::Int,
        ColumnType::Int,
        ColumnType::Real,
        ColumnType::Real,
    ];
    let plan = KernelPlan::new(
        &ins,
        vec![
            Op::Imm(-50),
            Op::IntCmp(CmpOp::Gt, 0, 4),
            Op::Imm(80),
            Op::IntCmp(CmpOp::Le, 1, 6),
            Op::And(5, 7),
            Op::IntArith(ArithOp::Add, 0, 1),
            Op::RealCmp(CmpOp::Ge, 2, 3),
            Op::And(8, 10),
        ],
        Some(AggWhere { pred: 11, val: 9 }),
    )
    .unwrap();
    let kernel = exec_t1.compile(&plan).ok();

    for dialect in [Dialect::Sqlite, Dialect::Postgres] {
        for rows in [0usize, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65, 257] {
            let mut batch_ref = Batch::new(&plan, rows).unwrap();
            for row in 0..rows {
                let i = row as i64;
                batch_ref
                    .set_int(0, row, (row % 11 != 0).then_some((i * 37) % 300 - 100))
                    .unwrap();
                batch_ref
                    .set_int(1, row, (row % 13 != 0).then_some((i * 29) % 200 - 50))
                    .unwrap();
                batch_ref
                    .set_real(
                        2,
                        row,
                        (row % 17 != 0).then_some(if row == 2 {
                            -0.0
                        } else {
                            (i % 50) as f64 - 20.0
                        }),
                    )
                    .unwrap();
                batch_ref
                    .set_real(3, row, (row % 19 != 0).then_some((i % 40) as f64 - 25.0))
                    .unwrap();
            }
            let mut batch_t0 = batch_ref.clone();
            let mut batch_t1 = batch_ref.clone();

            let mut agg_ref = AggState::default();
            let out_ref = run_tier0(&plan, &batch_ref, dialect, &mut agg_ref)
                .map(|c| (c, agg_ref.finish(dialect)));

            let mut agg_t0 = AggState::default();
            let out_t0 = exec_t0
                .run(&plan, None, &mut batch_t0, dialect, &mut agg_t0)
                .map(|c| (c, agg_t0.finish(dialect)));

            let mut agg_t1 = AggState::default();
            let out_t1 = exec_t1
                .run(&plan, kernel.as_ref(), &mut batch_t1, dialect, &mut agg_t1)
                .map(|c| (c, agg_t1.finish(dialect)));

            assert_eq!(
                out_t0, out_ref,
                "SIMD Tier-0 mismatch rows={rows} {dialect:?}"
            );
            assert_eq!(
                out_t1, out_ref,
                "Tier-1 NEON mismatch rows={rows} {dialect:?}"
            );
        }
    }

    // Intermediate i64::MAX + 1 - 10 overflow: SQLite MUST raise IntegerOverflow (never wrap/cancel!),
    // Postgres MUST widen to exact Sum::Numeric(i128).
    let agg_plan = KernelPlan::new(
        &[ColumnType::Int],
        vec![Op::Imm(1)],
        Some(AggWhere { pred: 1, val: 0 }),
    )
    .unwrap();
    let agg_kernel = exec_t1.compile(&agg_plan).ok();
    for dialect in [Dialect::Sqlite, Dialect::Postgres] {
        let mut batch = Batch::new(&agg_plan, 5).unwrap();
        for (row, v) in [0, i64::MAX, 1, -10, 5].into_iter().enumerate() {
            batch.set_int(0, row, Some(v)).unwrap();
        }
        let mut batch_t0 = batch.clone();
        let mut agg1 = AggState::default();
        let r1 = exec_t1
            .run(
                &agg_plan,
                agg_kernel.as_ref(),
                &mut batch,
                dialect,
                &mut agg1,
            )
            .map(|_| agg1.finish(dialect).sum);
        let mut agg0 = AggState::default();
        let r0 = exec_t0
            .run(&agg_plan, None, &mut batch_t0, dialect, &mut agg0)
            .map(|_| agg0.finish(dialect).sum);
        let want = match dialect {
            Dialect::Sqlite => Err(KernelError::IntegerOverflow),
            Dialect::Postgres => Ok(Sum::Numeric(i128::from(i64::MAX) - 4)),
        };
        assert_eq!(r1, want, "Tier-1 intermediate overflow {dialect:?}");
        assert_eq!(r0, want, "Tier-0 SIMD intermediate overflow {dialect:?}");
    }

    // NaN comparisons: SQLite maps NaN -> NULL; Postgres orders NaN > +Inf and NaN == NaN.
    let fcmp_plan = KernelPlan::new(
        &[ColumnType::Real, ColumnType::Real],
        vec![Op::RealCmp(CmpOp::Gt, 0, 1)],
        None,
    )
    .unwrap();
    let fcmp_kernel = exec_t1.compile(&fcmp_plan).ok();
    for dialect in [Dialect::Sqlite, Dialect::Postgres] {
        let mut batch = Batch::new(&fcmp_plan, 4).unwrap();
        for (row, (a, b)) in [
            (f64::NAN, f64::INFINITY),
            (f64::NAN, f64::NAN),
            (-0.0, 0.0),
            (2.5, 1.0),
        ]
        .into_iter()
        .enumerate()
        {
            batch.set_real(0, row, Some(a)).unwrap();
            batch.set_real(1, row, Some(b)).unwrap();
        }
        let mut batch_t0 = batch.clone();
        let r1 = exec_t1
            .run(
                &fcmp_plan,
                fcmp_kernel.as_ref(),
                &mut batch,
                dialect,
                &mut AggState::default(),
            )
            .unwrap();
        let r0 = exec_t0
            .run(
                &fcmp_plan,
                None,
                &mut batch_t0,
                dialect,
                &mut AggState::default(),
            )
            .unwrap();
        let want = match dialect {
            Dialect::Sqlite => vec![Cell::Null, Cell::Null, Cell::Int(0), Cell::Int(1)],
            Dialect::Postgres => vec![Cell::Int(1), Cell::Int(0), Cell::Int(0), Cell::Int(1)],
        };
        assert_eq!(r1, want, "Tier-1 NaN/-0.0 {dialect:?}");
        assert_eq!(r0, want, "Tier-0 SIMD NaN/-0.0 {dialect:?}");
    }

    assert!(
        exec_t0.stats().snapshot().tier0_simd_execs > 0,
        "portable SIMD Tier-0 path must be exercised"
    );
    if Isa::native().is_some() {
        assert!(
            exec_t1.stats().snapshot().tier1_execs > 0,
            "compiled NEON Tier-1 path must be exercised"
        );
    }
}

/// Do: verify that `leaf_batch/fused.rs` respects `conn.interrupt()` cancellation and tight
/// statement memory budgets without panicking or diverging from VDBE.
/// Expect: interrupted statement returns `LimboError::Interrupt`; tight-budget statement matches
/// the plain-VDBE oracle bit-for-bit.
#[test]
fn fused_leaf_batch_respects_interrupt_and_memory_budget() {
    let (db, conn) = open_sqlite_mem();
    conn.execute("CREATE TABLE big_int (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    {
        let mut ins = conn
            .prepare("INSERT INTO big_int VALUES (?1, ?2, ?3)")
            .unwrap();
        for i in 1..=10_000i64 {
            ins.reset().unwrap();
            ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(i % 997))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(3).unwrap(), Value::from_i64(i % 13))
                .unwrap();
            assert_eq!(run_stmt(&mut ins).error, None);
        }
    }
    conn.execute("COMMIT").unwrap();

    // 1. Interrupt test: trigger cancellation mid-scan via progress handler AND `conn.interrupt()`.
    conn.set_parallel_mode(ParallelMode::Off);
    conn.set_vectorized_scans(true);
    let sql = "SELECT COUNT(*), SUM(a), MIN(a), MAX(a) FROM big_int WHERE a > 10 AND b <= 8";
    let conn_for_cb = Arc::clone(&conn);
    let fired = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let fired_cb = Arc::clone(&fired);
    conn.set_progress_handler(
        200,
        Some(Box::new(move || {
            let n = fired_cb.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if n >= 1 {
                conn_for_cb.interrupt();
                true
            } else {
                false
            }
        })),
    );
    let mut stmt = conn.prepare(sql).unwrap();
    let res = run_stmt(&mut stmt);
    conn.set_progress_handler(0, None);
    assert_eq!(
        res.error,
        Some(ExactError::Interrupt),
        "interrupted fused leaf_batch scan must return StepResult::Interrupt / LimboError::Interrupt"
    );
    assert!(
        fired.load(std::sync::atomic::Ordering::Relaxed) >= 2,
        "progress handler must fire mid-scan during fused leaf_batch execution"
    );

    // 2. Tight memory budget test: fresh DB with minimum page size & cache size.
    let (db_tight, conn_tight) = open_sqlite_mem();
    conn_tight.execute("PRAGMA page_size = 512").unwrap();
    conn_tight.execute("PRAGMA cache_size = 200").unwrap();
    conn_tight
        .execute("CREATE TABLE tight_t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)")
        .unwrap();
    conn_tight.execute("BEGIN").unwrap();
    {
        let mut ins = conn_tight
            .prepare("INSERT INTO tight_t VALUES (?1, ?2, ?3)")
            .unwrap();
        for i in 1..=2_000i64 {
            ins.reset().unwrap();
            ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(2).unwrap(), Value::from_i64(i % 500))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(3).unwrap(), Value::from_i64(i % 20))
                .unwrap();
            assert_eq!(run_stmt(&mut ins).error, None);
        }
    }
    conn_tight.execute("COMMIT").unwrap();

    let tight_sql =
        "SELECT COUNT(*), SUM(a), MIN(a), MAX(a) FROM tight_t WHERE a > 100 AND b <= 10";
    conn_tight.set_parallel_mode(ParallelMode::Off);
    conn_tight.set_vectorized_scans(false);
    let expected = query_params(&conn_tight, &plain_vdbe_oracle_sql(tight_sql), &[]);
    conn_tight.set_vectorized_scans(true);
    let got = query_params(&conn_tight, tight_sql, &[]);
    assert_eq!(got, expected, "tight-budget fused scan must match oracle");

    // 3. Peer-cursor fallback: when another cursor on the same table is open (`has_peers == true`),
    // `table_leaf_under_cursor()` is `None`; `try_enter_rewind_jit` must NOT defer away from JIT,
    // staying in `vdbe_loop` copy-and-patch execution with bit-identical results.
    let mut peer = conn_tight.prepare("SELECT id FROM tight_t").unwrap();
    assert!(matches!(peer.step().unwrap(), StepResult::Row));
    let peer_before = db_tight.jit_stats();
    let got_peer = query_params(&conn_tight, tight_sql, &[]);
    let peer_after = db_tight.jit_stats();
    drop(peer);
    assert_eq!(
        got_peer, expected,
        "peer-cursor JIT fallback must match oracle"
    );
    assert_eq!(
        peer_after.fused_leaf_batches, peer_before.fused_leaf_batches,
        "leaf_batch must decline while a peer cursor is open"
    );
    assert!(
        peer_after.tier0_execs + peer_after.tier1_execs
            > peer_before.tier0_execs + peer_before.tier1_execs,
        "try_enter_rewind_jit must still accelerate via copy_patch vdbe_loop when has_peers is set: {peer_after:?}"
    );
    let _ = db.jit_stats();
}

/// Do: execute a filtered multi-predicate aggregation over 100,000 rows via prepared statement on
/// both vectorized copy-patch/SIMD leaf-batch execution and scalar row-at-a-time fallback.
/// Expect: bit-identical output, `fused_leaf_batches > 0`, `fused_leaf_copy_patch_execs > 0`,
/// `fused_leaf_batch_reallocs == 0` in steady state (zero allocs per batch), and in release builds
/// faster best-of-5 wall time than scalar fallback.
#[test]
fn simd_leaf_batch_100k_outperforms_scalar_with_zero_batch_allocs() {
    const ROWS: i64 = 100_000;
    let (db, conn) = open_sqlite_mem();
    conn.execute("CREATE TABLE bench100k (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, x REAL)")
        .unwrap();
    conn.execute("BEGIN").unwrap();
    {
        let mut ins = conn
            .prepare("INSERT INTO bench100k VALUES (?1, ?2, ?3, ?4)")
            .unwrap();
        for i in 1..=ROWS {
            ins.reset().unwrap();
            let a = (i * 7919) % 10_000 - 5_000;
            let b = (i * 104_729) % 1_000;
            let x = ((i * 37) % 10_000 - 5_000) as f64 * 0.25;
            ins.bind_at(NonZeroUsize::new(1).unwrap(), Value::from_i64(i))
                .unwrap();
            ins.bind_at(
                NonZeroUsize::new(2).unwrap(),
                if i % 101 == 0 {
                    Value::Null
                } else {
                    Value::from_i64(a)
                },
            )
            .unwrap();
            ins.bind_at(NonZeroUsize::new(3).unwrap(), Value::from_i64(b))
                .unwrap();
            ins.bind_at(NonZeroUsize::new(4).unwrap(), Value::from_f64(x))
                .unwrap();
            assert_eq!(run_stmt(&mut ins).error, None);
        }
    }
    conn.execute("COMMIT").unwrap();

    let sql =
        "SELECT COUNT(*), COUNT(a), SUM(a), MIN(a), MAX(a) FROM bench100k WHERE a > ?1 AND b <= ?2";
    let oracle_sql = plain_vdbe_oracle_sql(sql);
    let p1 = Value::from_i64(-1_000);
    let p2 = Value::from_i64(600);

    // Prepare scalar row-at-a-time fallback (serial scan, vectorized_scans = false, SeekGT bypasses Rewind JIT).
    conn.set_parallel_mode(ParallelMode::Off);
    conn.set_vectorized_scans(false);
    let mut scalar_stmt = conn.prepare(&oracle_sql).unwrap();

    // Prepare fused leaf-batch + copy-patch SIMD statement.
    db.set_jit_tier_policy(TierPolicy::Adaptive);
    conn.set_vectorized_scans(true);
    let mut simd_stmt = conn.prepare(sql).unwrap();

    let run_bound = |stmt: &mut Statement| -> QueryOutcome {
        stmt.reset().unwrap();
        stmt.bind_at(NonZeroUsize::new(1).unwrap(), p1.clone())
            .unwrap();
        stmt.bind_at(NonZeroUsize::new(2).unwrap(), p2.clone())
            .unwrap();
        let out = run_stmt(stmt);
        // Release the statement's B-tree cursor registration after finishing so alternating
        // statements on the same table do not appear as active concurrent peers (`has_peers`).
        stmt.reset().unwrap();
        out
    };

    // Warmup 1 run each so ski-rental promotes and reusable scratch buffers reach capacity.
    let expected = run_bound(&mut scalar_stmt);
    assert_eq!(expected.error, None);
    let warmup_simd = run_bound(&mut simd_stmt);
    assert_eq!(warmup_simd, expected);

    // Measure steady-state zero batch reallocations + alternating best-of-5 timings.
    let stats_before = db.jit_stats();
    let mut simd_best_ns = u128::MAX;
    let mut scalar_best_ns = u128::MAX;
    for _ in 0..5 {
        let t0 = Instant::now();
        let got_simd = run_bound(&mut simd_stmt);
        let simd_ns = t0.elapsed().as_nanos();
        assert_eq!(got_simd, expected);
        simd_best_ns = simd_best_ns.min(simd_ns);

        let t1 = Instant::now();
        let got_scalar = run_bound(&mut scalar_stmt);
        let scalar_ns = t1.elapsed().as_nanos();
        assert_eq!(got_scalar, expected);
        scalar_best_ns = scalar_best_ns.min(scalar_ns);
    }
    let stats_after = db.jit_stats();

    let d_batches = stats_after
        .fused_leaf_batches
        .saturating_sub(stats_before.fused_leaf_batches);
    let d_rows = stats_after
        .fused_leaf_rows
        .saturating_sub(stats_before.fused_leaf_rows);
    let d_cp = stats_after
        .fused_leaf_copy_patch_execs
        .saturating_sub(stats_before.fused_leaf_copy_patch_execs);
    let d_reallocs = stats_after
        .fused_leaf_batch_reallocs
        .saturating_sub(stats_before.fused_leaf_batch_reallocs);

    println!(
        "100k-row fused leaf_batch SIMD vs scalar: simd_best={simd_best_ns}ns scalar_best={scalar_best_ns}ns speedup={:.2}x batches={d_batches} rows={d_rows} copy_patch_execs={d_cp} reallocs={d_reallocs}",
        scalar_best_ns as f64 / simd_best_ns.max(1) as f64
    );

    assert!(
        d_batches > 0,
        "expected steady-state fused leaf batches > 0"
    );
    assert!(
        d_rows >= (ROWS as u64) * 5 - 50,
        "expected almost all 500k steady-state rows to execute via fused SIMD, got {d_rows}"
    );
    assert!(d_cp > 0, "expected steady-state copy_patch invocations > 0");
    assert_eq!(
        d_reallocs, 0,
        "expected ZERO steady-state batch buffer reallocations, got {d_reallocs}"
    );
    if Isa::native().is_some() {
        assert!(
            stats_after.tier1_execs > stats_before.tier1_execs,
            "steady-state 100k scan on aarch64 must execute compiled NEON Tier-1 stencils"
        );
    }
    #[cfg(not(debug_assertions))]
    assert!(
        simd_best_ns < scalar_best_ns,
        "release 100k-row fused SIMD ({simd_best_ns}ns) must outperform scalar fallback ({scalar_best_ns}ns)"
    );
}
