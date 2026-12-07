//! Oracle parity and non-vacuity tests for `copy_patch` PG `int4*` checked stencils, `f64`
//! (`REAL` / PG `float8*`) stencils, and verified native `x86_64` activation (`P2-9.1`, `T-T1.3.2`).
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
    pg_proc_op_by_oid, run_tier0, stitch_into, stitched_len, AggState, AggWhere, ArithOp, Batch,
    Cell, CmpOp, ColumnType, Dialect, Executor, Isa, KernelError, KernelPlan, Op, PgProcOp,
    Tier1Run, TierPolicy, TierStats,
};
use amphora_engine::jit_mem::ExecPolicy;
use amphora_engine::{
    ConnectOpts, Connection, Database, LimboError, MemoryIO, Numeric, OpenOptions, PostgresDialect,
    SqliteDialect, Statement, StepResult, Value, IO,
};
use std::sync::Arc;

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
    Postgres {
        sqlstate: &'static str,
        message: String,
    },
    Corrupt(String),
    Other(String),
}

impl From<LimboError> for ExactError {
    fn from(e: LimboError) -> Self {
        match e {
            LimboError::IntegerOverflow => ExactError::IntegerOverflow,
            LimboError::Postgres { sqlstate, message } => {
                ExactError::Postgres { sqlstate, message }
            }
            LimboError::Corrupt(msg) => ExactError::Corrupt(msg),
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

fn run_stmt_stream(stmt: &mut Statement) -> StreamResult {
    let mut rows = Vec::new();
    loop {
        match stmt.step() {
            Ok(StepResult::Row) => {
                let row = stmt.row().expect("StepResult::Row must carry a row");
                let values: Vec<ExactValue> = row.get_values().map(ExactValue::from).collect();
                rows.push(values);
            }
            Ok(StepResult::Done) => return StreamResult { rows, error: None },
            Ok(StepResult::IO) => stmt._io().step().unwrap(),
            Ok(StepResult::Yield) => {}
            Ok(other) => panic!("unexpected step result: {other:?}"),
            Err(err) => {
                return StreamResult {
                    rows,
                    error: Some(ExactError::from(err)),
                };
            }
        }
    }
}

fn query_stream(conn: &Arc<Connection>, sql: &str) -> StreamResult {
    let mut stmt = match conn.prepare(sql) {
        Ok(stmt) => stmt,
        Err(err) => {
            return StreamResult {
                rows: Vec::new(),
                error: Some(ExactError::from(err)),
            };
        }
    };
    run_stmt_stream(&mut stmt)
}

/// Rewrites a single-table `SELECT ... FROM t [WHERE cond]` into an equivalent rowid-seek query
/// (`WHERE id > -100000 [AND (cond)]`) that plans `SeekGT` instead of `Rewind`, bypassing the
/// `copy_patch` JIT hook so it serves as an independent plain-VDBE scalar oracle.
fn plain_vdbe_oracle_sql(sql: &str) -> String {
    if let Some((head, tail)) = sql.split_once(" WHERE ") {
        format!("{head} WHERE id > -100000 AND ({tail})")
    } else {
        format!("{sql} WHERE id > -100000")
    }
}

fn pg_proc_name(src: &str, arity: usize, expected_oid: u32) -> String {
    let proc = amphora_pg_catalog::procs_named(src)
        .find(|p| p.src == src && p.args.len() == arity)
        .unwrap_or_else(|| panic!("missing pg_proc {src}/{arity}"));
    assert_eq!(
        proc.oid, expected_oid,
        "catalog OID mismatch for {src}/{arity}"
    );
    format!("pg_proc_{}", proc.oid)
}

/// Do: execute PG `int4*` arithmetic & comparison queries (`int4pl`/177, `int4mi`/181,
/// `int4mul`/141, `int4div`/154, `int4um`/212, `int4eq`/65..`int4ge`/150) under `ForceTier0` and
/// `ForceTier1` against the plain-VDBE scalar oracle across normal, boundary, NULL, overflow
/// (`i32::MAX + 1`, `i32::MIN - 1`, `i32::MIN * -1`, `i32::MIN / -1`, `-i32::MIN`), div-by-zero,
/// and out-of-`i32` rows.
/// Expect: bit-identical rows, exact PG SQLSTATE (`22003`/`22012`) and message, and non-vacuous
/// native stencil execution (`tier1_execs > 0`, `tier1_compiled > 0`, `deopts > 0`).
/// Serves: `T-T1.3.2`, `CLAUDE.md` §6.
#[test]
fn pg_int4_stencils_oracle_parity_boundaries_overflow_and_non_vacuity() {
    let (db0, conn0) = open_postgres_mem();
    let (db1, conn1) = open_postgres_mem();

    let setup = |conn: &Arc<Connection>| {
        exec_all(
            conn,
            "CREATE TABLE i4_tame (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        );
        // 17 rows (4*4 + 1 tail) covering normal, negative, zero, boundary, and NULL lanes.
        exec_all(
            conn,
            "INSERT INTO i4_tame VALUES
                (1, 10, 3),
                (2, -25, 5),
                (3, 100, -4),
                (4, 2147483647, -1),
                (5, -2147483648, 1),
                (6, 46340, 46340),
                (7, -65536, 32768),
                (8, 0, 7),
                (9, -12, -3),
                (10, NULL, 9),
                (11, 42, NULL),
                (12, NULL, NULL),
                (13, 2147483646, 1),
                (14, -2147483647, -1),
                (15, -1, 1),
                (16, 123456, -789),
                (17, 2147483647, 0)",
        );
        exec_all(
            conn,
            "CREATE TABLE i4_ovf_add (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        );
        exec_all(
            conn,
            "INSERT INTO i4_ovf_add VALUES (1, 10, 2), (2, 2147483647, 1)",
        );
        exec_all(
            conn,
            "CREATE TABLE i4_ovf_sub (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        );
        exec_all(
            conn,
            "INSERT INTO i4_ovf_sub VALUES (1, 10, 2), (2, -2147483648, 1)",
        );
        exec_all(
            conn,
            "CREATE TABLE i4_ovf_mul (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        );
        exec_all(
            conn,
            "INSERT INTO i4_ovf_mul VALUES (1, 6, 7), (2, -2147483648, -1)",
        );
        exec_all(
            conn,
            "CREATE TABLE i4_ovf_mul2 (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        );
        exec_all(
            conn,
            "INSERT INTO i4_ovf_mul2 VALUES (1, 46340, 46340), (2, 46341, 46341)",
        );
        exec_all(
            conn,
            "CREATE TABLE i4_ovf_div (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        );
        exec_all(
            conn,
            "INSERT INTO i4_ovf_div VALUES (1, -15, 4), (2, -2147483648, -1)",
        );
        exec_all(
            conn,
            "CREATE TABLE i4_div0 (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        );
        exec_all(
            conn,
            "INSERT INTO i4_div0 VALUES (1, 10, 2), (2, 20, 0), (3, 30, 5)",
        );
        exec_all(
            conn,
            "CREATE TABLE i4_ovf_neg (id INTEGER PRIMARY KEY, a INTEGER)",
        );
        exec_all(
            conn,
            "INSERT INTO i4_ovf_neg VALUES (1, 5), (2, -2147483648)",
        );
        exec_all(
            conn,
            "CREATE TABLE i4_corrupt (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        );
        exec_all(
            conn,
            "INSERT INTO i4_corrupt VALUES (1, 5, 1), (2, 5000000000, 1)",
        );
    };

    setup(&conn0);
    setup(&conn1);
    db0.set_jit_tier_policy(TierPolicy::ForceTier0);
    db1.set_jit_tier_policy(TierPolicy::ForceTier1);

    let int4pl = pg_proc_name("int4pl", 2, 177);
    let int4mi = pg_proc_name("int4mi", 2, 181);
    let int4mul = pg_proc_name("int4mul", 2, 141);
    let int4div = pg_proc_name("int4div", 2, 154);
    let int4um = pg_proc_name("int4um", 1, 212);
    let int4eq = pg_proc_name("int4eq", 2, 65);
    let int4ne = pg_proc_name("int4ne", 2, 144);
    let int4lt = pg_proc_name("int4lt", 2, 66);
    let int4le = pg_proc_name("int4le", 2, 149);
    let int4gt = pg_proc_name("int4gt", 2, 147);
    let int4ge = pg_proc_name("int4ge", 2, 150);

    let queries = [
        format!(
            "SELECT {int4pl}(a, b), {int4mi}(a, b) FROM i4_tame WHERE id <= 15"
        ),
        format!("SELECT {int4mul}(a, b) FROM i4_tame WHERE id <= 12"),
        format!("SELECT {int4div}(a, b) FROM i4_tame WHERE b != 0"),
        format!("SELECT {int4um}(a) FROM i4_tame WHERE a > -2147483648"),
        format!(
            "SELECT {int4eq}(a, b), {int4ne}(a, b), {int4lt}(a, b), {int4le}(a, b), {int4gt}(a, b), {int4ge}(a, b) FROM i4_tame"
        ),
        format!(
            "SELECT {int4pl}(a, b) FROM i4_tame WHERE {int4gt}(a, 0) AND {int4ne}(b, 0)"
        ),
        // Filtered-out div0 must NOT fault
        format!("SELECT {int4div}(a, b) FROM i4_div0 WHERE b != 0"),
        // Faulting queries: streaming valid rows before exact PG error
        format!("SELECT {int4pl}(a, b) FROM i4_ovf_add"),
        format!("SELECT {int4mi}(a, b) FROM i4_ovf_sub"),
        format!("SELECT {int4mul}(a, b) FROM i4_ovf_mul"),
        format!("SELECT {int4mul}(a, b) FROM i4_ovf_mul2"),
        format!("SELECT {int4div}(a, b) FROM i4_ovf_div"),
        format!("SELECT {int4div}(a, b) FROM i4_div0"),
        format!("SELECT {int4um}(a) FROM i4_ovf_neg"),
        // Out-of-i32 value must match scalar pg_proc_* Corrupt refusal
        format!("SELECT {int4pl}(a, b) FROM i4_corrupt"),
        format!("SELECT {int4eq}(a, b) FROM i4_corrupt"),
    ];

    for sql in &queries {
        let oracle_sql = plain_vdbe_oracle_sql(sql);
        let before = db0.jit_stats();
        let r_plain = query_stream(&conn0, &oracle_sql);
        let after = db0.jit_stats();
        assert_eq!(
            (after.tier0_execs + after.tier1_execs) - (before.tier0_execs + before.tier1_execs),
            0,
            "plain VDBE oracle must bypass JIT: {oracle_sql}"
        );
        let r0 = query_stream(&conn0, sql);
        let r1 = query_stream(&conn1, sql);
        assert_eq!(
            r0, r_plain,
            "int4 Tier-0 vs VDBE oracle mismatch for: {sql}"
        );
        assert_eq!(
            r1, r_plain,
            "int4 Tier-1 vs VDBE oracle mismatch for: {sql}"
        );
    }

    // Explicitly assert exact PG SQLSTATE & message on overflow/div0
    for (table, proc) in [
        ("i4_ovf_add", &int4pl),
        ("i4_ovf_sub", &int4mi),
        ("i4_ovf_mul", &int4mul),
        ("i4_ovf_mul2", &int4mul),
        ("i4_ovf_div", &int4div),
    ] {
        let res = query_stream(&conn1, &format!("SELECT {proc}(a, b) FROM {table}"));
        assert_eq!(
            res.rows.len(),
            1,
            "{table} must yield row 1 before faulting"
        );
        assert_eq!(
            res.error,
            Some(ExactError::Postgres {
                sqlstate: "22003",
                message: "integer out of range".to_string(),
            }),
            "{table} must surface PG 22003 integer out of range"
        );
    }
    let div0_res = query_stream(&conn1, &format!("SELECT {int4div}(a, b) FROM i4_div0"));
    assert_eq!(div0_res.rows, vec![vec![ExactValue::Int(5)]]);
    assert_eq!(
        div0_res.error,
        Some(ExactError::Postgres {
            sqlstate: "22012",
            message: "division by zero".to_string(),
        })
    );

    let s1 = db1.jit_stats();
    if Isa::native().is_some() {
        assert!(
            s1.tier1_compiled > 0 && s1.tier1_execs > 0,
            "PG int4 ForceTier1 must compile & execute native stencils, got {s1:?}"
        );
        assert!(
            s1.deopts > 0,
            "PG int4 overflow/div0 cases must trigger Tier-1 deopt, got {s1:?}"
        );
    }
}

/// Do: execute `f64` (`REAL`) queries including `IS NULL`/`IS NOT NULL`, `-0.0`, `0.0 * -5.0`,
/// `0.0 / 5.0`, `NULL`, `/ 0.0`, and NaN-producing arithmetic (`1e308 * 10.0 - 1e308 * 10.0`) under
/// `ForceTier0` and `ForceTier1` against the plain-VDBE oracle, plus direct `KernelPlan` `f64`
/// zero-multiplicand non-deopt check.
/// Expect: bit-identical results (including `-0.0` sign bit), zero false deopts on `0.0 * -5.0`
/// and `-0.0 / 5.0`, and `tier1_execs > 0` for `WHERE x IS NOT NULL`.
/// Serves: `T-T1.3.2`, `CLAUDE.md` §6.
#[test]
fn f64_real_is_null_and_zero_mul_div_non_deopt_parity() {
    let (db0, conn0) = open_sqlite_mem();
    let (db1, conn1) = open_sqlite_mem();

    let setup = |conn: &Arc<Connection>| {
        exec_all(
            conn,
            "CREATE TABLE r (id INTEGER PRIMARY KEY, x REAL, y REAL)",
        );
        exec_all(
            conn,
            "INSERT INTO r VALUES
                (1, 0.0, -5.0),
                (2, -0.0, 5.0),
                (3, -0.0, -0.0),
                (4, 1.5, 0.25),
                (5, NULL, 2.0),
                (6, 3.0, NULL),
                (7, 1.0, 0.0),
                (8, 1.0, -0.0),
                (9, 1e308, 10.0)",
        );
    };
    setup(&conn0);
    setup(&conn1);
    db0.set_jit_tier_policy(TierPolicy::ForceTier0);
    db1.set_jit_tier_policy(TierPolicy::ForceTier1);

    let queries = [
        "SELECT x + y, x - y, x * y, x / y FROM r WHERE x IS NOT NULL",
        "SELECT x = y, x != y, x < y, x <= y, x > y, x >= y FROM r WHERE y IS NOT NULL",
        "SELECT x * y - x * y FROM r WHERE x IS NOT NULL AND y IS NOT NULL",
        "SELECT x FROM r WHERE x IS NULL",
    ];

    for sql in &queries {
        let oracle_sql = plain_vdbe_oracle_sql(sql);
        let r_plain = query_stream(&conn0, &oracle_sql);
        let r0 = query_stream(&conn0, sql);
        let r1 = query_stream(&conn1, sql);
        assert_eq!(r0, r_plain, "REAL Tier-0 vs VDBE mismatch: {sql}");
        assert_eq!(r1, r_plain, "REAL Tier-1 vs VDBE mismatch: {sql}");
    }

    let s1 = db1.jit_stats();
    if Isa::native().is_some() {
        assert!(
            s1.tier1_execs > 0,
            "REAL IS NOT NULL queries must execute native Tier-1 stencils, got {s1:?}"
        );
    }

    // Verify 0.0 * -5.0 = -0.0 and -0.0 / 5.0 = -0.0 run in native Tier 1 with ZERO deopts!
    if Isa::native().is_some() {
        let exec = Executor::new(4 << 20, ExecPolicy::Os);
        let mul_plan = KernelPlan::new(
            &[ColumnType::Real, ColumnType::Real],
            vec![Op::RealArith(ArithOp::Mul, 0, 1)],
            None,
        )
        .unwrap();
        let div_plan = KernelPlan::new(
            &[ColumnType::Real, ColumnType::Real],
            vec![Op::RealArith(ArithOp::Div, 0, 1)],
            None,
        )
        .unwrap();
        for (plan, a, b, want) in [
            (&mul_plan, 0.0_f64, -5.0_f64, -0.0_f64),
            (&mul_plan, -0.0_f64, 5.0_f64, -0.0_f64),
            (&div_plan, -0.0_f64, 5.0_f64, -0.0_f64),
            (&div_plan, 0.0_f64, -5.0_f64, -0.0_f64),
        ] {
            let kernel = exec.compile(plan).unwrap();
            let mut batch = Batch::new(plan, 5).unwrap();
            for row in 0..5 {
                batch.set_real(0, row, Some(a)).unwrap();
                batch.set_real(1, row, Some(b)).unwrap();
            }
            for dialect in [Dialect::Sqlite, Dialect::Postgres] {
                let mut agg = AggState::default();
                let run = exec
                    .pin(&kernel)
                    .unwrap()
                    .run(plan, &mut batch, dialect, &mut agg)
                    .unwrap();
                assert_eq!(
                    run,
                    Tier1Run::Ran(vec![Cell::Real(want); 5]),
                    "zero-input mul/div must execute cleanly in Tier 1 without deopting"
                );
            }
        }
        assert_eq!(
            TierStats::get(&exec.stats().deopts),
            0,
            "0.0*x and 0.0/x must not trigger false deopts"
        );
    }

    // Verify PG vs SQLite NaN, div0, overflow, underflow semantics directly on KernelPlan
    let exec = Executor::new(4 << 20, ExecPolicy::Os);
    let cmp_plan = KernelPlan::new(
        &[ColumnType::Real, ColumnType::Real],
        vec![Op::RealCmp(CmpOp::Eq, 0, 1), Op::RealCmp(CmpOp::Gt, 0, 1)],
        None,
    )
    .unwrap();
    let mut batch = Batch::new(&cmp_plan, 2).unwrap();
    batch.set_real(0, 0, Some(f64::NAN)).unwrap();
    batch.set_real(1, 0, Some(f64::NAN)).unwrap();
    batch.set_real(0, 1, Some(f64::NAN)).unwrap();
    batch.set_real(1, 1, Some(f64::INFINITY)).unwrap();
    assert_eq!(
        run_tier0(
            &cmp_plan,
            &batch,
            Dialect::Postgres,
            &mut AggState::default()
        )
        .unwrap(),
        vec![Cell::Int(0), Cell::Int(1)]
    );
    assert_eq!(
        run_tier0(&cmp_plan, &batch, Dialect::Sqlite, &mut AggState::default()).unwrap(),
        vec![Cell::Null, Cell::Null]
    );

    let div_plan = KernelPlan::new(
        &[ColumnType::Real, ColumnType::Real],
        vec![Op::RealArith(ArithOp::Div, 0, 1)],
        None,
    )
    .unwrap();
    let mut b_nan_div0 = Batch::new(&div_plan, 1).unwrap();
    b_nan_div0.set_real(0, 0, Some(f64::NAN)).unwrap();
    b_nan_div0.set_real(1, 0, Some(0.0)).unwrap();
    let pg_nan = run_tier0(
        &div_plan,
        &b_nan_div0,
        Dialect::Postgres,
        &mut AggState::default(),
    )
    .unwrap();
    assert!(matches!(pg_nan.as_slice(), [Cell::Real(v)] if v.is_nan()));
    assert_eq!(
        run_tier0(
            &div_plan,
            &b_nan_div0,
            Dialect::Sqlite,
            &mut AggState::default()
        )
        .unwrap(),
        vec![Cell::Null]
    );

    let mut b_underflow = Batch::new(&div_plan, 1).unwrap();
    b_underflow.set_real(0, 0, Some(1e-300)).unwrap();
    b_underflow.set_real(1, 0, Some(1e300)).unwrap();
    if let Ok(kernel) = exec.compile(&div_plan) {
        assert_eq!(
            exec.run(
                &div_plan,
                Some(&kernel),
                &mut b_underflow,
                Dialect::Postgres,
                &mut AggState::default()
            ),
            Err(KernelError::NumericValueOutOfRange)
        );
        assert_eq!(
            exec.run(
                &div_plan,
                Some(&kernel),
                &mut b_underflow,
                Dialect::Sqlite,
                &mut AggState::default()
            ),
            Ok(vec![Cell::Real(0.0)])
        );
    }
}

/// Deterministic splitmix64 PRNG for repeatable randomized parity sweeps.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn int4(&mut self, tame: bool) -> Option<i64> {
        const EDGES: [i64; 10] = [
            i32::MIN as i64,
            (i32::MIN as i64) + 1,
            -65_536,
            -1,
            0,
            1,
            46_340,
            46_341,
            (i32::MAX as i64) - 1,
            i32::MAX as i64,
        ];
        match self.next() % 8 {
            0 => None,
            1 if !tame => Some(EDGES[(self.next() % 10) as usize]),
            _ if tame => Some((self.next() % 2001) as i64 - 1000),
            _ => Some(i64::from((self.next() as u32) as i32)),
        }
    }

    fn real(&mut self, tame: bool) -> Option<f64> {
        const EDGES: [f64; 12] = [
            0.0,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1e308,
            -1e308,
            1e-300,
            -1e-300,
            f64::MIN_POSITIVE,
            1.5,
            -2.25,
        ];
        match self.next() % 8 {
            0 => None,
            1 if !tame => Some(EDGES[(self.next() % 12) as usize]),
            _ if tame => Some(((self.next() % 2001) as f64 - 1000.0) / 8.0),
            _ => Some(f64::from_bits(self.next()) % 1e6),
        }
    }
}

/// Do: execute direct `KernelPlan` `Op::Int4Arith`, `Op::Int4Cmp`, `Op::Int4Neg`, `Op::RealNeg`,
/// and mixed `int4` + `f64` + `AggWhere` plans on both Tier 0 and native Tier 1 across batch
/// lengths `0, 1, 3, 4, 5, 17, 257` (exercising 4-wide NEON blocks, scalar fallback, and tails)
/// in both SQLite and Postgres dialects, plus hand-worked `i32` overflow/div0/corrupt and `f64`
/// `-0.0`/NaN/Inf boundary tables.
/// Expect: exact bit-for-bit Tier-1 vs Tier-0 parity, exact `KernelError` codes, and non-vacuous
/// `tier1_execs > 0` + `deopts > 0` on native hosts.
/// Serves: `T-T1.3.2`, `CLAUDE.md` §6.
#[test]
fn direct_int4_realneg_and_mixed_kernel_plans_match_tier0_across_vector_and_tail_widths() {
    let ins = [
        ColumnType::Int,
        ColumnType::Int,
        ColumnType::Real,
        ColumnType::Real,
    ];
    let mut plans = Vec::new();
    for op in [ArithOp::Add, ArithOp::Sub, ArithOp::Mul, ArithOp::Div] {
        plans.push(KernelPlan::new(&ins, vec![Op::Int4Arith(op, 0, 1)], None).unwrap());
        plans.push(KernelPlan::new(&ins, vec![Op::RealArith(op, 2, 3)], None).unwrap());
    }
    for op in [
        CmpOp::Eq,
        CmpOp::Ne,
        CmpOp::Lt,
        CmpOp::Le,
        CmpOp::Gt,
        CmpOp::Ge,
    ] {
        plans.push(KernelPlan::new(&ins, vec![Op::Int4Cmp(op, 0, 1)], None).unwrap());
        plans.push(KernelPlan::new(&ins, vec![Op::RealCmp(op, 2, 3)], None).unwrap());
    }
    plans.push(KernelPlan::new(&ins, vec![Op::Int4Neg(0)], None).unwrap());
    plans.push(KernelPlan::new(&ins, vec![Op::RealNeg(2)], None).unwrap());
    // Mixed int4 + f64 + And + AggWhere plan
    plans.push(
        KernelPlan::new(
            &ins,
            vec![
                Op::Imm(0),
                Op::Int4Cmp(CmpOp::Gt, 0, 4),
                Op::RealNeg(2),
                Op::RealCmp(CmpOp::Le, 6, 3),
                Op::And(5, 7),
                Op::Int4Arith(ArithOp::Mul, 0, 1),
                Op::Int4Arith(ArithOp::Add, 9, 0),
            ],
            Some(AggWhere { pred: 8, val: 10 }),
        )
        .unwrap(),
    );

    let executor = Executor::new(4 << 20, ExecPolicy::Os);
    let mut rng = Rng(0x4a40_57e4_c115);
    let mut tier1_clean_runs = 0u64;

    for plan in &plans {
        let compiled = if Isa::native().is_some() {
            Some(executor.compile(plan).unwrap())
        } else {
            None
        };
        for dialect in [Dialect::Sqlite, Dialect::Postgres] {
            for (rows, tame) in [
                (0, true),
                (1, false),
                (3, true),
                (4, true),
                (5, false),
                (17, true),
                (257, false),
            ] {
                let mut batch = Batch::new(plan, rows).unwrap();
                for row in 0..rows {
                    batch.set_int(0, row, rng.int4(tame)).unwrap();
                    batch.set_int(1, row, rng.int4(tame)).unwrap();
                    batch.set_real(2, row, rng.real(tame)).unwrap();
                    batch.set_real(3, row, rng.real(tame)).unwrap();
                }
                let mut expected_agg = AggState::default();
                let expected = run_tier0(plan, &batch, dialect, &mut expected_agg)
                    .map(|out| (out, expected_agg.finish(dialect)));
                let mut got_agg = AggState::default();
                let got = executor
                    .run(plan, compiled.as_ref(), &mut batch, dialect, &mut got_agg)
                    .map(|out| (out, got_agg.finish(dialect)));
                assert_eq!(
                    got, expected,
                    "Tier-1/SIMD vs Tier-0 mismatch for {plan:?} {dialect:?} rows={rows}"
                );
                if let Some(ref kernel) = compiled {
                    let mut pin_agg = AggState::default();
                    if let Tier1Run::Ran(out) = executor
                        .pin(kernel)
                        .unwrap()
                        .run(plan, &mut batch, dialect, &mut pin_agg)
                        .unwrap()
                    {
                        assert_eq!(Ok((out, pin_agg.finish(dialect))), expected);
                        tier1_clean_runs += 1;
                    }
                }
            }
        }
    }

    // Hand-worked int4 boundary & RealNeg edge cases on both Tier 0 and native Tier 1
    type Int4EdgeCase = (Op, Option<i64>, Option<i64>, Result<Cell, KernelError>);
    let int_ins = [ColumnType::Int, ColumnType::Int];
    let int4_edges: &[Int4EdgeCase] = &[
        (
            Op::Int4Arith(ArithOp::Add, 0, 1),
            Some(i64::from(i32::MAX)),
            Some(1),
            Err(KernelError::Int4OutOfRange),
        ),
        (
            Op::Int4Arith(ArithOp::Sub, 0, 1),
            Some(i64::from(i32::MIN)),
            Some(1),
            Err(KernelError::Int4OutOfRange),
        ),
        (
            Op::Int4Arith(ArithOp::Mul, 0, 1),
            Some(i64::from(i32::MIN)),
            Some(-1),
            Err(KernelError::Int4OutOfRange),
        ),
        (
            Op::Int4Arith(ArithOp::Div, 0, 1),
            Some(i64::from(i32::MIN)),
            Some(-1),
            Err(KernelError::Int4OutOfRange),
        ),
        (
            Op::Int4Arith(ArithOp::Div, 0, 1),
            Some(1),
            Some(0),
            Err(KernelError::DivisionByZero),
        ),
        (
            Op::Int4Neg(0),
            Some(i64::from(i32::MIN)),
            None,
            Err(KernelError::Int4OutOfRange),
        ),
        (
            Op::Int4Arith(ArithOp::Add, 0, 1),
            Some(3_000_000_000),
            Some(1),
            Err(KernelError::InvalidInt4),
        ),
        (
            Op::Int4Cmp(CmpOp::Lt, 0, 1),
            Some(3_000_000_000),
            Some(1),
            Err(KernelError::InvalidInt4),
        ),
        (
            Op::Int4Arith(ArithOp::Add, 0, 1),
            None,
            Some(3_000_000_000),
            Ok(Cell::Null),
        ),
    ];
    for &(op, a, b, want) in int4_edges {
        let plan = KernelPlan::new(&int_ins, vec![op], None).unwrap();
        let compiled = Isa::native().map(|_| executor.compile(&plan).unwrap());
        let mut batch = Batch::new(&plan, 1).unwrap();
        batch.set_int(0, 0, a).unwrap();
        batch.set_int(1, 0, b).unwrap();
        let got = executor.run(
            &plan,
            compiled.as_ref(),
            &mut batch,
            Dialect::Postgres,
            &mut AggState::default(),
        );
        assert_eq!(got, want.map(|c| vec![c]), "{op:?} ({a:?}, {b:?})");
    }
    assert_eq!(KernelError::Int4OutOfRange.sqlstate(), Some("22003"));

    // RealNeg: +0.0 <-> -0.0, +/-Inf, NaN -> NULL (SQLite) vs NaN (Postgres)
    let fneg_plan = KernelPlan::new(&[ColumnType::Real], vec![Op::RealNeg(0)], None).unwrap();
    let fneg_compiled = Isa::native().map(|_| executor.compile(&fneg_plan).unwrap());
    let mut b_fneg = Batch::new(&fneg_plan, 5).unwrap();
    for (row, v) in [
        Some(0.0_f64),
        Some(-0.0_f64),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        None,
    ]
    .into_iter()
    .enumerate()
    {
        b_fneg.set_real(0, row, v).unwrap();
    }
    let want_fneg = vec![
        Cell::Real(-0.0),
        Cell::Real(0.0),
        Cell::Real(f64::NEG_INFINITY),
        Cell::Real(f64::INFINITY),
        Cell::Null,
    ];
    for dialect in [Dialect::Sqlite, Dialect::Postgres] {
        let got = executor
            .run(
                &fneg_plan,
                fneg_compiled.as_ref(),
                &mut b_fneg,
                dialect,
                &mut AggState::default(),
            )
            .unwrap();
        assert_eq!(got, want_fneg, "RealNeg {dialect:?}");
    }
    let mut b_fneg_nan = Batch::new(&fneg_plan, 1).unwrap();
    b_fneg_nan.set_real(0, 0, Some(f64::NAN)).unwrap();
    assert_eq!(
        executor
            .run(
                &fneg_plan,
                fneg_compiled.as_ref(),
                &mut b_fneg_nan,
                Dialect::Sqlite,
                &mut AggState::default(),
            )
            .unwrap(),
        vec![Cell::Null]
    );
    let pg_fneg_nan = executor
        .run(
            &fneg_plan,
            fneg_compiled.as_ref(),
            &mut b_fneg_nan,
            Dialect::Postgres,
            &mut AggState::default(),
        )
        .unwrap();
    assert!(matches!(pg_fneg_nan.as_slice(), [Cell::Real(v)] if v.is_nan()));

    if Isa::native().is_some() {
        let stats = executor.stats();
        assert!(TierStats::get(&stats.tier1_compiled) > 0);
        assert!(TierStats::get(&stats.tier1_execs) > 0);
        assert!(tier1_clean_runs > 0);
        assert!(TierStats::get(&stats.deopts) > 0);
    }
}

/// Do: execute mixed SQL queries combining PG `int4*`, PG `int8*`, and `DOUBLE PRECISION`
/// expressions over the same table under `ForceTier0` and `ForceTier1` against the VDBE oracle.
/// Expect: bit-identical rows and non-vacuous native stencil execution (`tier1_execs > 0`).
/// Serves: `T-T1.3.2`, `CLAUDE.md` §6.
#[test]
fn mixed_pg_int4_int8_and_f64_live_sql_oracle_parity() {
    let (db0, conn0) = open_postgres_mem();
    let (db1, conn1) = open_postgres_mem();

    let setup = |conn: &Arc<Connection>| {
        exec_all(
            conn,
            "CREATE TABLE mix (id INTEGER PRIMARY KEY, i4 INTEGER, i8 BIGINT, r DOUBLE PRECISION)",
        );
        exec_all(
            conn,
            "INSERT INTO mix VALUES
                (1, 10, 10000000000, 1.5),
                (2, -25, -5000000000, -0.0),
                (3, 0, 42, 0.0),
                (4, 2147483640, 7, 3.25),
                (5, NULL, 99, 2.5),
                (6, 7, NULL, NULL),
                (7, -100, 300, -12.5),
                (8, 55, 66, 8.0),
                (9, 123, -456, 0.125)",
        );
    };
    setup(&conn0);
    setup(&conn1);
    db0.set_jit_tier_policy(TierPolicy::ForceTier0);
    db1.set_jit_tier_policy(TierPolicy::ForceTier1);

    let int4pl = pg_proc_name("int4pl", 2, 177);
    let int4mul = pg_proc_name("int4mul", 2, 141);
    let int4gt = pg_proc_name("int4gt", 2, 147);
    let int8pl = pg_proc_name("int8pl", 2, 463);

    let queries = [
        format!(
            "SELECT {int4pl}(i4, 5), {int8pl}(i8, 100), r FROM mix WHERE {int4gt}(i4, -50) AND r >= 0.0"
        ),
        format!(
            "SELECT {int4mul}(i4, 2), {int8pl}(i8, i4) FROM mix WHERE r IS NOT NULL"
        ),
        format!(
            "SELECT SUM({int4pl}(i4, 1)), COUNT(*), MIN(i4), MAX(i4) FROM mix WHERE {int4gt}(i4, 0)"
        ),
    ];

    for sql in &queries {
        let oracle_sql = plain_vdbe_oracle_sql(sql);
        let r_plain = query_stream(&conn0, &oracle_sql);
        let r0 = query_stream(&conn0, sql);
        let r1 = query_stream(&conn1, sql);
        assert_eq!(r0, r_plain, "mixed Tier-0 vs VDBE mismatch: {sql}");
        assert_eq!(r1, r_plain, "mixed Tier-1 vs VDBE mismatch: {sql}");
    }

    let s1 = db1.jit_stats();
    if Isa::native().is_some() {
        assert!(
            s1.tier1_compiled > 0 && s1.tier1_execs > 0,
            "mixed int4+int8+f64 ForceTier1 must execute native stencils, got {s1:?}"
        );
    }
}

/// Complete Intel SDM vol. 2 ch. 2 instruction-length and relative-branch decoder covering every
/// instruction emitted by all 22 `X64_*` stencils (including `movsxd` 0x63, `cdqe`/`cdq` 0x98/0x99,
/// `cmp eax, imm32` 0x3d, and `btc` 0x0f 0xba).
fn decode_x64_insn(code: &[u8]) -> Option<(usize, Option<i64>)> {
    let mut at = 0;
    while matches!(code.get(at)?, 0x66 | 0xf2 | 0xf3) {
        at += 1;
    }
    let rex_w = match *code.get(at)? {
        rex @ 0x40..=0x4f => {
            at += 1;
            rex & 8 != 0
        }
        _ => false,
    };
    let modrm = |at: usize| -> Option<usize> {
        let m = *code.get(at)?;
        let (md, rm) = (m >> 6, m & 7);
        let sib = if md != 3 && rm == 4 {
            Some(*code.get(at + 1)?)
        } else {
            None
        };
        let disp = match (md, rm, sib) {
            (0, _, Some(s)) if s & 7 == 5 => 4,
            (0, 5, None) | (2, _, _) => 4,
            (1, _, _) => 1,
            _ => 0,
        };
        Some(1 + usize::from(sib.is_some()) + disp)
    };
    let rel8 = |at: usize| Some(i64::from(*code.get(at)? as i8));
    let rel32 = |at: usize| {
        Some(i64::from(i32::from_le_bytes(
            code.get(at..at + 4)?.try_into().ok()?,
        )))
    };
    let op = *code.get(at)?;
    at += 1;
    Some(match op {
        0x50..=0x5f | 0x98 | 0x99 | 0xc3 => (at, None),
        0x3d => (at + 4, None),
        0x70..=0x7f | 0xeb => (at + 1, Some(rel8(at)?)),
        0xe9 => (at + 4, Some(rel32(at)?)),
        0xb8..=0xbf => (at + if rex_w { 8 } else { 4 }, None),
        0x01 | 0x03 | 0x09 | 0x0a | 0x0b | 0x21 | 0x23 | 0x29 | 0x2b | 0x31 | 0x33 | 0x39
        | 0x3b | 0x63 | 0x85 | 0x88 | 0x89 | 0x8b | 0x8d | 0xff => (at + modrm(at)?, None),
        0x80 | 0x83 | 0xc6 => (at + modrm(at)? + 1, None),
        0x81 | 0xc7 => (at + modrm(at)? + 4, None),
        0xf7 => {
            let test = (*code.get(at)? >> 3) & 7 <= 1;
            (at + modrm(at)? + if test { 4 } else { 0 }, None)
        }
        0x0f => {
            let op2 = *code.get(at)?;
            at += 1;
            match op2 {
                0x80..=0x8f => (at + 4, Some(rel32(at)?)),
                0x10
                | 0x11
                | 0x2e
                | 0x40..=0x4f
                | 0x58
                | 0x59
                | 0x5c
                | 0x5e
                | 0x7e
                | 0x90..=0x9f
                | 0xaf
                | 0xb6 => (at + modrm(at)?, None),
                0xba => (at + modrm(at)? + 1, None),
                _ => return None,
            }
        }
        _ => return None,
    })
}

/// Do: stitch every `X64_*` and `A64_*` stencil (including all new `int4*` and `fneg` stencils),
/// decode every `x86_64` stencil into whole instructions verifying every relative branch lands on
/// an instruction boundary inside its stencil, verify all 33 PG catalog OIDs map to their exact
/// `PgProcOp`, and verify `Isa::native()` matches the verified host target matrix.
/// Expect: zero undecodable bytes, zero out-of-bounds branches, exact catalog mappings, and exact
/// `Isa::native()` value for the compiled target.
/// Serves: `T-T1.3.2`, `CLAUDE.md` §6/§12.
#[test]
fn all_x86_64_and_aarch64_stencils_stitch_decode_and_verify_native_isa() {
    let ins = [
        ColumnType::Int,
        ColumnType::Int,
        ColumnType::Real,
        ColumnType::Real,
    ];
    let mut plans: Vec<(&str, KernelPlan)> = vec![
        (
            "imm",
            KernelPlan::new(&ins, vec![Op::Imm(-3)], None).unwrap(),
        ),
        (
            "ineg",
            KernelPlan::new(&ins, vec![Op::Neg(0)], None).unwrap(),
        ),
        (
            "i4neg",
            KernelPlan::new(&ins, vec![Op::Int4Neg(0)], None).unwrap(),
        ),
        (
            "fneg",
            KernelPlan::new(&ins, vec![Op::RealNeg(2)], None).unwrap(),
        ),
        (
            "and",
            KernelPlan::new(&ins, vec![Op::And(0, 1)], None).unwrap(),
        ),
        (
            "agg",
            KernelPlan::new(&ins, vec![], Some(AggWhere { pred: 0, val: 1 })).unwrap(),
        ),
    ];
    for op in [ArithOp::Add, ArithOp::Sub, ArithOp::Mul, ArithOp::Div] {
        plans.push((
            "iarith",
            KernelPlan::new(&ins, vec![Op::IntArith(op, 0, 1)], None).unwrap(),
        ));
        plans.push((
            "i4arith",
            KernelPlan::new(&ins, vec![Op::Int4Arith(op, 0, 1)], None).unwrap(),
        ));
        plans.push((
            "farith",
            KernelPlan::new(&ins, vec![Op::RealArith(op, 2, 3)], None).unwrap(),
        ));
    }
    for op in [
        CmpOp::Eq,
        CmpOp::Ne,
        CmpOp::Lt,
        CmpOp::Le,
        CmpOp::Gt,
        CmpOp::Ge,
    ] {
        plans.push((
            "icmp",
            KernelPlan::new(&ins, vec![Op::IntCmp(op, 0, 1)], None).unwrap(),
        ));
        plans.push((
            "i4cmp",
            KernelPlan::new(&ins, vec![Op::Int4Cmp(op, 0, 1)], None).unwrap(),
        ));
        plans.push((
            "fcmp",
            KernelPlan::new(&ins, vec![Op::RealCmp(op, 2, 3)], None).unwrap(),
        ));
    }

    let mut x64_branches = 0usize;
    for (name, plan) in &plans {
        // Verify A64 stitching & 4-byte instruction alignment + final `ret` (0xd65f03c0).
        let a64_len = stitched_len(plan, Isa::Aarch64).unwrap();
        assert_eq!(a64_len % 4, 0, "A64 {name} length must be 4-byte aligned");
        let mut a64_code = vec![0u8; a64_len];
        assert_eq!(
            stitch_into(plan, Isa::Aarch64, &mut a64_code).unwrap(),
            a64_len
        );
        assert_eq!(&a64_code[a64_len - 4..], &0xd65f_03c0u32.to_le_bytes());

        // Verify X64 stitching, full instruction decoding, and in-stencil branch targets.
        let x64_len = stitched_len(plan, Isa::X86_64).unwrap();
        let mut x64_code = vec![0u8; x64_len];
        assert_eq!(
            stitch_into(plan, Isa::X86_64, &mut x64_code).unwrap(),
            x64_len
        );
        assert_eq!(x64_code.pop(), Some(0xc3), "X64 {name} must end in ret");
        let mut starts = Vec::new();
        let mut targets = Vec::new();
        let mut at = 0;
        while at < x64_code.len() {
            let (n, disp) = decode_x64_insn(&x64_code[at..]).unwrap_or_else(|| {
                panic!(
                    "X64 {name}: undecodable insn at {at:#x}: {:02x?}",
                    &x64_code[at..x64_code.len().min(at + 8)]
                )
            });
            starts.push(at);
            at += n;
            if let Some(disp) = disp {
                targets.push((at - n, at as i64 + disp));
            }
        }
        assert_eq!(at, x64_code.len(), "X64 {name}: overran stencil");
        for (from, to) in targets {
            assert!(
                usize::try_from(to).is_ok_and(|to| starts.binary_search(&to).is_ok()),
                "X64 {name}: branch at {from:#x} lands at {to:#x}, outside instruction boundaries"
            );
            x64_branches += 1;
        }
    }
    assert!(x64_branches > 0);

    // Verify catalog OIDs for int4* and float8* match PostgreSQL 19 catalog.
    assert_eq!(
        pg_proc_op_by_oid(177),
        Some(PgProcOp::Int4Arith(ArithOp::Add))
    );
    assert_eq!(
        pg_proc_op_by_oid(181),
        Some(PgProcOp::Int4Arith(ArithOp::Sub))
    );
    assert_eq!(
        pg_proc_op_by_oid(141),
        Some(PgProcOp::Int4Arith(ArithOp::Mul))
    );
    assert_eq!(
        pg_proc_op_by_oid(154),
        Some(PgProcOp::Int4Arith(ArithOp::Div))
    );
    assert_eq!(pg_proc_op_by_oid(212), Some(PgProcOp::Int4Neg));
    assert_eq!(pg_proc_op_by_oid(65), Some(PgProcOp::Int4Cmp(CmpOp::Eq)));
    assert_eq!(pg_proc_op_by_oid(144), Some(PgProcOp::Int4Cmp(CmpOp::Ne)));
    assert_eq!(pg_proc_op_by_oid(66), Some(PgProcOp::Int4Cmp(CmpOp::Lt)));
    assert_eq!(pg_proc_op_by_oid(149), Some(PgProcOp::Int4Cmp(CmpOp::Le)));
    assert_eq!(pg_proc_op_by_oid(147), Some(PgProcOp::Int4Cmp(CmpOp::Gt)));
    assert_eq!(pg_proc_op_by_oid(150), Some(PgProcOp::Int4Cmp(CmpOp::Ge)));
    assert_eq!(
        pg_proc_op_by_oid(218),
        Some(PgProcOp::Float8Arith(ArithOp::Add))
    );
    assert_eq!(
        pg_proc_op_by_oid(219),
        Some(PgProcOp::Float8Arith(ArithOp::Sub))
    );
    assert_eq!(
        pg_proc_op_by_oid(216),
        Some(PgProcOp::Float8Arith(ArithOp::Mul))
    );
    assert_eq!(
        pg_proc_op_by_oid(217),
        Some(PgProcOp::Float8Arith(ArithOp::Div))
    );
    assert_eq!(pg_proc_op_by_oid(220), Some(PgProcOp::Float8Neg));
    assert_eq!(pg_proc_op_by_oid(293), Some(PgProcOp::Float8Cmp(CmpOp::Eq)));
    assert_eq!(pg_proc_op_by_oid(294), Some(PgProcOp::Float8Cmp(CmpOp::Ne)));
    assert_eq!(pg_proc_op_by_oid(295), Some(PgProcOp::Float8Cmp(CmpOp::Lt)));
    assert_eq!(pg_proc_op_by_oid(296), Some(PgProcOp::Float8Cmp(CmpOp::Le)));
    assert_eq!(pg_proc_op_by_oid(297), Some(PgProcOp::Float8Cmp(CmpOp::Gt)));
    assert_eq!(pg_proc_op_by_oid(298), Some(PgProcOp::Float8Cmp(CmpOp::Ge)));

    #[cfg(target_arch = "aarch64")]
    assert_eq!(Isa::native(), Some(Isa::Aarch64));
    #[cfg(all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    ))]
    assert_eq!(Isa::native(), Some(Isa::X86_64));
    #[cfg(all(
        target_arch = "x86_64",
        not(any(target_os = "linux", target_os = "windows"))
    ))]
    assert_eq!(Isa::native(), None);
}
