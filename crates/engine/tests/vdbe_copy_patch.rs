//! P2-9.1 tiered execution (CONCURRENCY_DESIGN_PT2.md item 9.1): S9.1.1 to S9.1.4.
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
    run_tier0, stitch_into, stitched_len, AggState, AggValues, AggWhere, ArithOp, Batch, Cell,
    CmpOp, ColumnType, Dialect, Executor, Isa, KernelError, KernelPlan, Op, TierStats,
};
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
use amphora_engine::copy_patch::{CompiledKernel, PlanError, Sum, Tier1Run};
use amphora_engine::jit_mem::{CodeArenaError, ExecPolicy};
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// S9.1.4's code budget: 4 MiB (design item 9.1).
const ARENA_BUDGET: usize = 4 << 20;

const DIALECTS: [Dialect; 2] = [Dialect::Sqlite, Dialect::Postgres];

/// splitmix64 (Steele, Lea & Flood, OOPSLA 2014): a seeded, replayable stream.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn int(&mut self, tame: bool) -> Option<i64> {
        const EDGES: [i64; 8] = [i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX, 2];
        match self.next() % 8 {
            0 => None,
            1 if !tame => Some(EDGES[(self.next() % 8) as usize]),
            _ if tame => Some((self.next() % 2001) as i64 - 1000),
            _ => Some(self.next() as i64),
        }
    }

    fn real(&mut self, tame: bool) -> Option<f64> {
        const EDGES: [f64; 10] = [
            0.0,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1e308,
            -1e308,
            f64::MIN_POSITIVE,
            5e-324,
            1.5,
        ];
        match self.next() % 8 {
            0 => None,
            1 if !tame => Some(EDGES[(self.next() % 10) as usize]),
            _ if tame => Some(((self.next() % 2001) as f64 - 1000.0) / 8.0 + 0.25),
            _ => Some(f64::from_bits(self.next()) % 1e6),
        }
    }
}

fn int_pair() -> [ColumnType; 4] {
    [
        ColumnType::Int,
        ColumnType::Int,
        ColumnType::Real,
        ColumnType::Real,
    ]
}

fn fill(plan: &KernelPlan, rows: usize, rng: &mut Rng, tame: bool) -> Batch {
    let mut batch = Batch::new(plan, rows).unwrap();
    for row in 0..rows {
        batch.set_int(0, row, rng.int(tame)).unwrap();
        batch.set_int(1, row, rng.int(tame)).unwrap();
        batch.set_real(2, row, rng.real(tame)).unwrap();
        batch.set_real(3, row, rng.real(tame)).unwrap();
    }
    batch
}

type Outcome = Result<(Vec<Cell>, AggValues), KernelError>;

/// An operation, its operands, and the SQLite then PostgreSQL result.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
type IntCase = (Op, Option<i64>, Option<i64>, Expected, Expected);
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
type RealCase = (ArithOp, f64, f64, Expected, Expected);
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
type Expected = Result<Cell, KernelError>;

fn tier0(plan: &KernelPlan, batch: &Batch, dialect: Dialect) -> Outcome {
    let mut agg = AggState::default();
    let out = run_tier0(plan, batch, dialect, &mut agg)?;
    Ok((out, agg.finish(dialect)))
}

fn corpus() -> Vec<KernelPlan> {
    let ins = int_pair();
    let mut plans = Vec::new();
    for op in [ArithOp::Add, ArithOp::Sub, ArithOp::Mul, ArithOp::Div] {
        plans.push(KernelPlan::new(&ins, vec![Op::IntArith(op, 0, 1)], None).unwrap());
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
        plans.push(KernelPlan::new(&ins, vec![Op::IntCmp(op, 0, 1)], None).unwrap());
        plans.push(KernelPlan::new(&ins, vec![Op::RealCmp(op, 2, 3)], None).unwrap());
    }
    plans.push(KernelPlan::new(&ins, vec![Op::Neg(0)], None).unwrap());
    plans.push(
        KernelPlan::new(
            &ins,
            vec![
                Op::Imm(-200),
                Op::IntCmp(CmpOp::Gt, 0, 4),
                Op::RealCmp(CmpOp::Le, 2, 3),
                Op::And(5, 6),
                Op::IntArith(ArithOp::Mul, 0, 1),
                Op::IntArith(ArithOp::Add, 8, 4),
            ],
            Some(AggWhere { pred: 7, val: 9 }),
        )
        .unwrap(),
    );
    plans.push(
        KernelPlan::new(
            &ins,
            vec![Op::IntCmp(CmpOp::Ne, 1, 0)],
            Some(AggWhere { pred: 4, val: 0 }),
        )
        .unwrap(),
    );
    plans
}

/// S9.1.1: every corpus plan, in both dialects, on edge-heavy and tame batches, gives Tier 1
/// (with its deopts) exactly Tier 0's rows, NULLs, aggregates and errors.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
#[test]
fn s9_1_1_tier1_matches_tier0_on_the_expression_filter_and_aggregate_corpus() {
    let executor = Executor::new(ARENA_BUDGET, ExecPolicy::Os);
    assert_eq!(executor.arena_error(), None);
    let mut rng = Rng(0x5eed_0091);
    let mut ran = 0u64;
    for plan in corpus() {
        let kernel = executor.compile(&plan).unwrap();
        for dialect in DIALECTS {
            for (rows, tame) in [
                (0, true),
                (1, false),
                (64, true),
                (257, false),
                (1024, true),
            ] {
                let mut batch = fill(&plan, rows, &mut rng, tame);
                let expected = tier0(&plan, &batch, dialect);
                let mut agg = AggState::default();
                let got = executor
                    .run(&plan, Some(&kernel), &mut batch, dialect, &mut agg)
                    .map(|out| (out, agg.finish(dialect)));
                assert_eq!(got, expected, "{plan:?} {dialect:?} rows={rows}");
                let mut agg = AggState::default();
                if let Tier1Run::Ran(out) = executor
                    .pin(&kernel)
                    .unwrap()
                    .run(&plan, &mut batch, dialect, &mut agg)
                    .unwrap()
                {
                    assert_eq!(Ok((out, agg.finish(dialect))), expected);
                    ran += 1;
                }
            }
        }
    }
    let stats = executor.stats();
    assert!(TierStats::get(&stats.tier1_compiled) > 0);
    assert!(TierStats::get(&stats.tier1_execs) > 0);
    assert!(ran > 0, "no Tier-1 run finished without a deopt");
    assert!(
        TierStats::get(&stats.deopts) > 0,
        "the edge batches never deopted"
    );
}

/// S9.1.1: hand-computed dialect results, on both tiers.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
#[test]
fn s9_1_1_overflow_division_and_null_semantics_per_dialect() {
    let executor = Executor::new(ARENA_BUDGET, ExecPolicy::Os);
    let ins = [ColumnType::Int, ColumnType::Int];
    let reals = [ColumnType::Real, ColumnType::Real];
    let promoted = Cell::Real(9_223_372_036_854_775_808.0);
    let int_cases: [IntCase; 7] = [
        (
            Op::IntArith(ArithOp::Add, 0, 1),
            Some(i64::MAX),
            Some(1),
            Ok(promoted),
            Err(KernelError::NumericValueOutOfRange),
        ),
        (
            Op::IntArith(ArithOp::Sub, 0, 1),
            Some(i64::MIN),
            Some(1),
            Ok(Cell::Real(-9_223_372_036_854_775_808.0)),
            Err(KernelError::NumericValueOutOfRange),
        ),
        (
            Op::IntArith(ArithOp::Div, 0, 1),
            Some(1),
            Some(0),
            Ok(Cell::Null),
            Err(KernelError::DivisionByZero),
        ),
        (
            Op::IntArith(ArithOp::Div, 0, 1),
            Some(i64::MIN),
            Some(-1),
            Ok(promoted),
            Err(KernelError::NumericValueOutOfRange),
        ),
        (
            Op::IntArith(ArithOp::Add, 0, 1),
            None,
            Some(i64::MAX),
            Ok(Cell::Null),
            Ok(Cell::Null),
        ),
        (
            Op::Neg(0),
            Some(i64::MIN),
            None,
            Ok(promoted),
            Err(KernelError::NumericValueOutOfRange),
        ),
        (
            Op::IntArith(ArithOp::Add, 0, 1),
            Some(2),
            Some(3),
            Ok(Cell::Int(5)),
            Ok(Cell::Int(5)),
        ),
    ];
    for (op, a, b, sqlite, postgres) in int_cases {
        let plan = KernelPlan::new(&ins, vec![op], None).unwrap();
        let kernel = executor.compile(&plan).unwrap();
        for (dialect, want) in [(Dialect::Sqlite, sqlite), (Dialect::Postgres, postgres)] {
            let mut batch = Batch::new(&plan, 1).unwrap();
            batch.set_int(0, 0, a).unwrap();
            batch.set_int(1, 0, b).unwrap();
            let mut agg = AggState::default();
            let got = executor.run(&plan, Some(&kernel), &mut batch, dialect, &mut agg);
            assert_eq!(got, want.map(|cell| vec![cell]), "{op:?} {dialect:?}");
        }
    }
    assert_eq!(
        KernelError::NumericValueOutOfRange.sqlstate(),
        Some("22003")
    );
    assert_eq!(KernelError::DivisionByZero.sqlstate(), Some("22012"));
    let real_cases: [RealCase; 4] = [
        (
            ArithOp::Div,
            1.0,
            0.0,
            Ok(Cell::Null),
            Err(KernelError::DivisionByZero),
        ),
        (
            ArithOp::Mul,
            1e308,
            10.0,
            Ok(Cell::Real(f64::INFINITY)),
            Err(KernelError::NumericValueOutOfRange),
        ),
        (
            ArithOp::Add,
            -0.0,
            -0.0,
            Ok(Cell::Real(-0.0)),
            Ok(Cell::Real(-0.0)),
        ),
        (
            ArithOp::Sub,
            1.5,
            0.25,
            Ok(Cell::Real(1.25)),
            Ok(Cell::Real(1.25)),
        ),
    ];
    for (op, a, b, sqlite, postgres) in real_cases {
        let plan = KernelPlan::new(&reals, vec![Op::RealArith(op, 0, 1)], None).unwrap();
        let kernel = executor.compile(&plan).unwrap();
        for (dialect, want) in [(Dialect::Sqlite, sqlite), (Dialect::Postgres, postgres)] {
            let mut batch = Batch::new(&plan, 1).unwrap();
            batch.set_real(0, 0, Some(a)).unwrap();
            batch.set_real(1, 0, Some(b)).unwrap();
            let mut agg = AggState::default();
            let got = executor.run(&plan, Some(&kernel), &mut batch, dialect, &mut agg);
            assert_eq!(
                got,
                want.map(|cell| vec![cell]),
                "{op:?} {a} {b} {dialect:?}"
            );
        }
    }
}

/// S9.1.1: SQLite `sum()` raises "integer overflow"; PostgreSQL `sum(int8)` is an exact numeric.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
#[test]
fn s9_1_1_sum_overflow_errors_on_sqlite_and_widens_on_postgres() {
    let executor = Executor::new(ARENA_BUDGET, ExecPolicy::Os);
    let plan = KernelPlan::new(
        &[ColumnType::Int],
        vec![Op::Imm(1)],
        Some(AggWhere { pred: 1, val: 0 }),
    )
    .unwrap();
    let kernel = executor.compile(&plan).unwrap();
    for dialect in DIALECTS {
        let mut batch = Batch::new(&plan, 3).unwrap();
        for (row, v) in [i64::MAX, 1, -5].into_iter().enumerate() {
            batch.set_int(0, row, Some(v)).unwrap();
        }
        let mut agg = AggState::default();
        let got = executor
            .run(&plan, Some(&kernel), &mut batch, dialect, &mut agg)
            .map(|_| agg.finish(dialect).sum);
        let want = match dialect {
            Dialect::Sqlite => Err(KernelError::IntegerOverflow),
            Dialect::Postgres => Ok(Sum::Numeric(i128::from(i64::MAX) - 4)),
        };
        assert_eq!(got, want, "{dialect:?}");
    }
}

/// S9.1.1: the stitcher's relocations, byte for byte, against the assembler listing: x86_64's
/// `movabs` immediate at stencil offset 0x24, slot at 0x0f, `setl` (0x9c) at the compare's 0x64;
/// aarch64's `movz`/`movk` chunks of the immediate at offset 0x1c.
#[test]
fn s9_1_1_x86_64_and_aarch64_relocations_patch_the_listed_bytes() {
    let ins = [ColumnType::Int, ColumnType::Int];
    let plan = KernelPlan::new(
        &ins,
        vec![Op::Imm(0x1122_3344_5566_7788), Op::IntCmp(CmpOp::Lt, 0, 2)],
        None,
    )
    .unwrap();
    let len = stitched_len(&plan, Isa::X86_64).unwrap();
    let mut code = vec![0u8; len];
    assert_eq!(stitch_into(&plan, Isa::X86_64, &mut code).unwrap(), len);
    assert_eq!(
        &code[0x22..0x2c],
        &[0x48, 0xb8, 0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11]
    );
    assert_eq!(&code[0x0e..0x13], &[0xb8, 0x02, 0x00, 0x00, 0x00]);
    let icmp = 0x49;
    assert_eq!(&code[icmp + 0x0f..icmp + 0x13], &[0x03, 0x00, 0x00, 0x00]);
    assert_eq!(&code[icmp + 0x23..icmp + 0x27], &[0x00, 0x00, 0x00, 0x00]);
    assert_eq!(&code[icmp + 0x37..icmp + 0x3b], &[0x02, 0x00, 0x00, 0x00]);
    assert_eq!(&code[icmp + 0x63..icmp + 0x66], &[0x0f, 0x9c, 0xc0]);
    assert_eq!(code[len - 1], 0xc3);

    let len = stitched_len(&plan, Isa::Aarch64).unwrap();
    let mut code = vec![0u8; len];
    stitch_into(&plan, Isa::Aarch64, &mut code).unwrap();
    assert_eq!(
        &code[0x1c..0x2c],
        &[
            0x0e, 0xf1, 0x8e, 0xd2, 0xce, 0xac, 0xaa, 0xf2, 0x8e, 0x68, 0xc6, 0xf2, 0x4e, 0x24,
            0xe2, 0xf2
        ]
    );
    assert_eq!(&code[0x0c..0x10], &0xd280_0045u32.to_le_bytes());
    assert_eq!(&code[len - 4..], &0xd65f_03c0u32.to_le_bytes());
}

fn scan_plan() -> KernelPlan {
    KernelPlan::new(
        &[ColumnType::Int, ColumnType::Int],
        vec![
            Op::Imm(100),
            Op::IntCmp(CmpOp::Gt, 0, 2),
            Op::Imm(7),
            Op::IntCmp(CmpOp::Le, 1, 4),
            Op::And(3, 5),
        ],
        Some(AggWhere { pred: 6, val: 0 }),
    )
    .unwrap()
}

fn scan_batches(plan: &KernelPlan, rows: usize, per_batch: usize) -> Vec<Batch> {
    let mut batches = Vec::new();
    let mut start = 0;
    while start < rows {
        let n = per_batch.min(rows - start);
        let mut batch = Batch::new(plan, n).unwrap();
        for row in 0..n {
            let i = (start + row) as i64;
            let x = (i * 7919) % 1000 - 300;
            batch.set_int(0, row, (i % 97 != 0).then_some(x)).unwrap();
            batch.set_int(1, row, Some(i % 13)).unwrap();
        }
        batches.push(batch);
        start += n;
    }
    batches
}

fn tier0_scan(plan: &KernelPlan, batches: &[Batch], dialect: Dialect) -> (Vec<Cell>, AggValues) {
    let mut agg = AggState::default();
    let mut column = Vec::new();
    for batch in batches {
        column.extend(run_tier0(plan, batch, dialect, &mut agg).unwrap());
    }
    (column, agg.finish(dialect))
}

/// S9.1.2: a 500k-row scan starts on Tier 0, is promoted mid-scan once its interpreted time
/// reaches the measured stitch time, and returns exactly Tier 0's rows and aggregates.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
#[test]
fn s9_1_2_a_long_scan_is_promoted_mid_scan_with_identical_output() {
    let plan = scan_plan();
    for dialect in DIALECTS {
        let executor = Executor::new(ARENA_BUDGET, ExecPolicy::Os);
        assert!(executor.measure_stitch(&plan).unwrap() > 0);
        let mut batches = scan_batches(&plan, 500_000, 1024);
        let expected = tier0_scan(&plan, &batches, dialect);
        let outcome = executor.run_scan(&plan, &mut batches, dialect).unwrap();
        let at = outcome.promoted_at.expect("the scan was never promoted");
        assert!(at >= 1 && at < batches.len(), "promoted at batch {at}");
        assert_eq!((outcome.column, outcome.agg), expected);
        assert!(TierStats::get(&executor.stats().tier1_execs) > 0);
        assert!(expected.1.count > 0);
    }
}

/// S9.1.3: a sandbox refusing executable memory leaves every plan on Tier 0, with no panic and
/// identical results.
#[test]
fn s9_1_3_exec_denied_falls_back_to_tier0_with_identical_results() {
    let plan = scan_plan();
    let executor = Executor::new(ARENA_BUDGET, ExecPolicy::NoExecSandbox);
    assert_eq!(
        executor.arena_error(),
        Some(CodeArenaError::ExecDenied { os_error: None })
    );
    assert_eq!(
        executor.compile(&plan),
        Err(CodeArenaError::ExecDenied { os_error: None })
    );
    for dialect in DIALECTS {
        let mut batches = scan_batches(&plan, 20_000, 1024);
        let expected = tier0_scan(&plan, &batches, dialect);
        let outcome = executor.run_scan(&plan, &mut batches, dialect).unwrap();
        assert_eq!((outcome.column, outcome.agg), expected);
        assert_eq!(outcome.promoted_at, None);
    }
    let stats = executor.stats();
    assert!(TierStats::get(&stats.tier0_fallbacks) > 0);
    assert_eq!(TierStats::get(&stats.tier1_execs), 0);
    assert_eq!(TierStats::get(&stats.tier1_compiled), 0);
    assert_eq!(
        Executor::new(1, ExecPolicy::Os)
            .arena_error()
            .map(|e| matches!(e, CodeArenaError::BudgetTooSmall { .. })),
        Some(true)
    );
}

/// S9.1.3: on targets without native stencil execution, `compile` and `measure_stitch` refuse with
/// `Unsupported` while `Executor::run` and `Executor::run_scan` run on Tier 0 with bit-identical
/// results.
#[cfg(not(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
)))]
#[test]
fn s9_1_3_non_aarch64_refuses_tier1_compile_and_falls_back_to_tier0() {
    assert_eq!(Isa::native(), None);
    let executor = Executor::new(ARENA_BUDGET, ExecPolicy::Os);
    let mut rng = Rng(0x5eed_0091);
    for plan in corpus() {
        assert_eq!(executor.compile(&plan), Err(CodeArenaError::Unsupported));
        assert_eq!(
            executor.measure_stitch(&plan),
            Err(CodeArenaError::Unsupported)
        );
        for dialect in DIALECTS {
            for (rows, tame) in [(0, true), (1, false), (64, true), (257, false)] {
                let mut batch = fill(&plan, rows, &mut rng, tame);
                let expected = tier0(&plan, &batch, dialect);
                let mut agg = AggState::default();
                let got = executor
                    .run(&plan, None, &mut batch, dialect, &mut agg)
                    .map(|out| (out, agg.finish(dialect)));
                assert_eq!(got, expected, "{plan:?} {dialect:?} rows={rows}");
            }
        }
    }
    let scan = scan_plan();
    assert_eq!(executor.compile(&scan), Err(CodeArenaError::Unsupported));
    assert_eq!(
        executor.measure_stitch(&scan),
        Err(CodeArenaError::Unsupported)
    );
    for dialect in DIALECTS {
        let mut batches = scan_batches(&scan, 20_000, 1024);
        let expected = tier0_scan(&scan, &batches, dialect);
        let outcome = executor.run_scan(&scan, &mut batches, dialect).unwrap();
        assert_eq!(outcome.promoted_at, None, "{dialect:?}");
        assert_eq!((outcome.column, outcome.agg), expected, "{dialect:?}");
    }
    let stats = executor.stats();
    assert!(TierStats::get(&stats.tier0_fallbacks) > 0);
    assert_eq!(TierStats::get(&stats.tier1_compiled), 0);
    assert_eq!(TierStats::get(&stats.tier1_execs), 0);
}

#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
fn plus_plan(k: i64) -> KernelPlan {
    KernelPlan::new(
        &[ColumnType::Int],
        vec![Op::Imm(k), Op::IntArith(ArithOp::Add, 0, 1)],
        None,
    )
    .unwrap()
}

#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
fn plus_batch(plan: &KernelPlan) -> Batch {
    let mut batch = Batch::new(plan, 4).unwrap();
    for (row, v) in [Some(1), Some(2), None, Some(-5)].into_iter().enumerate() {
        batch.set_int(0, row, v).unwrap();
    }
    batch
}

#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
fn plus_expected(k: i64) -> Vec<Cell> {
    vec![
        Cell::Int(1 + k),
        Cell::Int(2 + k),
        Cell::Null,
        Cell::Int(-5 + k),
    ]
}

/// S9.1.4: 50,000 distinct plans through a 4 MiB arena while readers hold older kernels pinned:
/// every plan returns its own patched immediate (no stale instruction cache), pinned kernels keep
/// running exactly (no reuse under a running reader), and evicted tickets are refused as stale.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
#[test]
fn s9_1_4_fifty_thousand_plans_evict_under_pins_without_stale_code() {
    const PLANS: i64 = 50_000;
    const READERS: i64 = 3;
    let executor = Executor::new(ARENA_BUDGET, ExecPolicy::Os);
    let first = executor.compile(&plus_plan(-1)).unwrap();
    let stop = AtomicBool::new(false);
    let mismatches = AtomicU64::new(0);
    let reader_runs = AtomicU64::new(0);
    let pinned: Vec<_> = (0..READERS)
        .map(|r| {
            let k = -1_000_000 - r;
            let plan = plus_plan(k);
            (executor.compile(&plan).unwrap(), plan, k)
        })
        .collect();
    let ready = std::sync::Barrier::new(READERS as usize + 1);
    std::thread::scope(|scope| {
        for (kernel, plan, k) in &pinned {
            let (executor, stop, mismatches, reader_runs, ready) =
                (&executor, &stop, &mismatches, &reader_runs, &ready);
            scope.spawn(move || {
                let guard = executor.pin(kernel).unwrap();
                ready.wait();
                let mut batch = plus_batch(plan);
                loop {
                    let mut agg = AggState::default();
                    match guard.run(plan, &mut batch, Dialect::Postgres, &mut agg) {
                        Ok(Tier1Run::Ran(out)) if out == plus_expected(*k) => {}
                        _ => {
                            mismatches.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    reader_runs.fetch_add(1, Ordering::Relaxed);
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                }
            });
        }
        ready.wait();
        for i in 0..PLANS {
            let k = i * 1_000_003;
            let plan = plus_plan(k);
            let kernel = executor.compile(&plan).unwrap();
            let mut batch = plus_batch(&plan);
            let mut agg = AggState::default();
            let out = executor
                .pin(&kernel)
                .unwrap()
                .run(&plan, &mut batch, Dialect::Sqlite, &mut agg)
                .unwrap();
            assert_eq!(out, Tier1Run::Ran(plus_expected(k)), "plan {i}");
        }
        stop.store(true, Ordering::Release);
    });
    assert_eq!(mismatches.load(Ordering::Relaxed), 0);
    assert!(reader_runs.load(Ordering::Relaxed) >= READERS as u64);
    let stats = executor.stats();
    assert!(TierStats::get(&stats.evictions) >= PLANS as u64 - 1024);
    assert_eq!(
        executor.pin(&first).err(),
        Some(CodeArenaError::Stale),
        "an evicted ticket still pinned"
    );
}

/// S9.1.4: a one-slot arena refuses a stitch with `AllSlotsPinned` while its kernel runs, and
/// evicts it (refusing the old ticket as stale) once the pin is gone.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
#[test]
fn s9_1_4_a_pinned_slot_is_never_evicted_and_a_full_arena_refuses() {
    let slot_bytes = match Executor::new(1, ExecPolicy::Os).arena_error() {
        Some(CodeArenaError::BudgetTooSmall { slot_bytes, .. }) => slot_bytes,
        other => panic!("a 1-byte budget gave {other:?}"),
    };
    let executor = Executor::new(slot_bytes, ExecPolicy::Os);
    let (old_plan, new_plan) = (plus_plan(11), plus_plan(22));
    let old = executor.compile(&old_plan).unwrap();
    let pinned = executor.pin(&old).unwrap();
    assert_eq!(
        executor.compile(&new_plan),
        Err(CodeArenaError::AllSlotsPinned { slots: 1 })
    );
    let mut batch = plus_batch(&old_plan);
    let mut agg = AggState::default();
    assert_eq!(
        pinned
            .run(&old_plan, &mut batch, Dialect::Sqlite, &mut agg)
            .unwrap(),
        Tier1Run::Ran(plus_expected(11))
    );
    drop(pinned);
    let new = executor.compile(&new_plan).unwrap();
    assert_eq!(executor.pin(&old).err(), Some(CodeArenaError::Stale));
    let mut batch = plus_batch(&new_plan);
    assert_eq!(
        executor
            .pin(&new)
            .unwrap()
            .run(&new_plan, &mut batch, Dialect::Sqlite, &mut agg)
            .unwrap(),
        Tier1Run::Ran(plus_expected(22))
    );
    assert_eq!(TierStats::get(&executor.stats().evictions), 1);
}

/// Intel SDM vol. 2 ch. 2 lengths of the instructions `x64.s` assembles, and each relative
/// branch's displacement; `None` for any other opcode, so a stencil using one fails here until
/// the decoder learns it.
fn x64_insn(code: &[u8]) -> Option<(usize, Option<i64>)> {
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
        0x50..=0x5f | 0x99 | 0xc3 => (at, None),
        0x70..=0x7f | 0xeb => (at + 1, Some(rel8(at)?)),
        0xe9 => (at + 4, Some(rel32(at)?)),
        0xb8..=0xbf => (at + if rex_w { 8 } else { 4 }, None),
        0x01 | 0x03 | 0x09 | 0x0a | 0x0b | 0x21 | 0x23 | 0x29 | 0x2b | 0x31 | 0x33 | 0x39
        | 0x3b | 0x85 | 0x88 | 0x89 | 0x8b | 0x8d | 0xff => (at + modrm(at)?, None),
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

/// S9.1.1: every x86_64 stencil decodes into whole instructions, and every relative branch in it
/// (`7x`/`eb` rel8, `0f 8x`/`e9` rel32) lands on one of its own instruction boundaries; a stencil
/// is copied without a linker, so an unresolved relocation's displacement would jump into the
/// middle of an instruction or out of the stencil.
#[test]
fn s9_1_1_every_x86_64_branch_lands_on_an_instruction_boundary_inside_its_stencil() {
    let ins = int_pair();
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
            "fcmp",
            KernelPlan::new(&ins, vec![Op::RealCmp(op, 2, 3)], None).unwrap(),
        ));
    }
    let mut branches = 0;
    for (name, plan) in &plans {
        let len = stitched_len(plan, Isa::X86_64).unwrap();
        let mut code = vec![0u8; len];
        stitch_into(plan, Isa::X86_64, &mut code).unwrap();
        assert_eq!(code.pop(), Some(0xc3), "{name}: the program ends in ret");
        let mut starts = Vec::new();
        let mut targets = Vec::new();
        let mut at = 0;
        while at < code.len() {
            let (n, disp) = x64_insn(&code[at..])
                .unwrap_or_else(|| panic!("{name}: undecodable instruction at {at:#x}"));
            starts.push(at);
            at += n;
            if let Some(disp) = disp {
                targets.push((at - n, at as i64 + disp));
            }
        }
        assert_eq!(
            at,
            code.len(),
            "{name}: the last instruction overruns the stencil"
        );
        for (from, to) in targets {
            assert!(
                usize::try_from(to).is_ok_and(|to| starts.binary_search(&to).is_ok()),
                "{name}: the branch at {from:#x} lands at {to:#x}, not on an instruction of the \
                 {}-byte stencil",
                code.len()
            );
            branches += 1;
        }
    }
    assert!(branches > 0, "no branch was checked");
}

/// SQLite's exact comparison of an integer with a real (vdbe.c `sqlite3IntFloatCompare`): the
/// reals here are integer results SQLite promoted on overflow, so `IntCmp` meets them.
fn sqlite_int_real(ops: Vec<Op>, inputs: [i64; 4]) -> Cell {
    let plan = KernelPlan::new(&[ColumnType::Int; 4], ops, None).unwrap();
    let mut batch = Batch::new(&plan, 1).unwrap();
    for (slot, v) in inputs.into_iter().enumerate() {
        batch.set_int(slot as u16, 0, Some(v)).unwrap();
    }
    let out = run_tier0(&plan, &batch, Dialect::Sqlite, &mut AggState::default()).unwrap();
    out[0]
}

/// S9.1.1: `0 = 0.0` and `0 = -0.0` are true, and `-9223372036854775807 > -9223372036854775808.0`
/// is true, where the real is `i64::MIN - 1` promoted by SQLite.
#[test]
fn s9_1_1_sqlite_compares_integers_with_reals_exactly() {
    // `i64::MAX + 1` and `i64::MIN - 1` promote to `2^63` and `-2^63`; times 0 they are `±0.0`.
    let int_zero_vs = |a: i64, promote: ArithOp| {
        sqlite_int_real(
            vec![
                Op::IntArith(promote, 0, 1),
                Op::IntArith(ArithOp::Mul, 4, 2),
                Op::IntCmp(CmpOp::Eq, 3, 5),
            ],
            [a, 1, 0, 0],
        )
    };
    assert_eq!(int_zero_vs(i64::MAX, ArithOp::Add), Cell::Int(1), "0 = 0.0");
    assert_eq!(
        int_zero_vs(i64::MIN, ArithOp::Sub),
        Cell::Int(1),
        "0 = -0.0"
    );
    let min_real = |op: CmpOp, int: i64| {
        sqlite_int_real(
            vec![Op::IntArith(ArithOp::Sub, 0, 1), Op::IntCmp(op, 3, 4)],
            [i64::MIN, 1, 0, int],
        )
    };
    assert_eq!(min_real(CmpOp::Gt, i64::MIN + 1), Cell::Int(1));
    assert_eq!(min_real(CmpOp::Eq, i64::MIN + 1), Cell::Int(0));
    assert_eq!(min_real(CmpOp::Gt, i64::MIN + 512), Cell::Int(1));
    assert_eq!(min_real(CmpOp::Eq, i64::MIN), Cell::Int(1));
    assert_eq!(min_real(CmpOp::Lt, i64::MIN), Cell::Int(0));

    // `i64::MAX + 1` promotes to `+2^63` (`9223372036854775808.0`), which `i64::MAX as f64` rounds
    // up to; exact comparison must still order `i64::MAX < +2^63`.
    let max_real = |op: CmpOp, int: i64| {
        sqlite_int_real(
            vec![Op::IntArith(ArithOp::Add, 0, 1), Op::IntCmp(op, 3, 4)],
            [i64::MAX, 1, 0, int],
        )
    };
    assert_eq!(max_real(CmpOp::Lt, i64::MAX), Cell::Int(1));
    assert_eq!(max_real(CmpOp::Eq, i64::MAX), Cell::Int(0));
    assert_eq!(max_real(CmpOp::Gt, i64::MAX), Cell::Int(0));
    assert_eq!(max_real(CmpOp::Le, i64::MAX), Cell::Int(1));
    assert_eq!(max_real(CmpOp::Ge, i64::MAX), Cell::Int(0));
    assert_eq!(max_real(CmpOp::Lt, i64::MAX - 512), Cell::Int(1));
    assert_eq!(
        sqlite_int_real(
            vec![
                Op::IntArith(ArithOp::Add, 0, 1),
                Op::IntCmp(CmpOp::Gt, 4, 3)
            ],
            [i64::MAX, 1, 0, i64::MAX],
        ),
        Cell::Int(1),
        "+2^63 > i64::MAX"
    );
    assert_eq!(
        sqlite_int_real(
            vec![
                Op::IntArith(ArithOp::Add, 0, 1),
                Op::IntCmp(CmpOp::Eq, 4, 3)
            ],
            [i64::MAX, 1, 0, i64::MAX],
        ),
        Cell::Int(0),
        "+2^63 = i64::MAX"
    );

    // Squaring `+2^63` five times overflows `f64` to `+Inf` (slot 9); negating yields `-Inf`
    // (slot 10); `+Inf + (-Inf)` yields NaN, which SQLite maps to `NULL` (slot 11).
    let inf_nan_cmp = |cmp: Op, int: i64| {
        sqlite_int_real(
            vec![
                Op::IntArith(ArithOp::Add, 0, 1),
                Op::IntArith(ArithOp::Mul, 4, 4),
                Op::IntArith(ArithOp::Mul, 5, 5),
                Op::IntArith(ArithOp::Mul, 6, 6),
                Op::IntArith(ArithOp::Mul, 7, 7),
                Op::IntArith(ArithOp::Mul, 8, 8),
                Op::Neg(9),
                Op::IntArith(ArithOp::Add, 9, 10),
                cmp,
            ],
            [i64::MAX, 1, 0, int],
        )
    };
    assert_eq!(
        inf_nan_cmp(Op::IntCmp(CmpOp::Lt, 3, 9), i64::MAX),
        Cell::Int(1),
        "i64::MAX < +Inf"
    );
    assert_eq!(
        inf_nan_cmp(Op::IntCmp(CmpOp::Eq, 3, 9), i64::MAX),
        Cell::Int(0),
        "i64::MAX = +Inf"
    );
    assert_eq!(
        inf_nan_cmp(Op::IntCmp(CmpOp::Gt, 9, 3), i64::MAX),
        Cell::Int(1),
        "+Inf > i64::MAX"
    );
    assert_eq!(
        inf_nan_cmp(Op::IntCmp(CmpOp::Gt, 3, 10), i64::MIN),
        Cell::Int(1),
        "i64::MIN > -Inf"
    );
    assert_eq!(
        inf_nan_cmp(Op::IntCmp(CmpOp::Eq, 3, 10), i64::MIN),
        Cell::Int(0),
        "i64::MIN = -Inf"
    );
    assert_eq!(
        inf_nan_cmp(Op::IntCmp(CmpOp::Lt, 10, 3), i64::MIN),
        Cell::Int(1),
        "-Inf < i64::MIN"
    );
    for op in [CmpOp::Eq, CmpOp::Ne, CmpOp::Lt, CmpOp::Gt] {
        assert_eq!(
            inf_nan_cmp(Op::IntCmp(op, 3, 11), 0),
            Cell::Null,
            "0 {op:?} NaN (SQLite NULL)"
        );
        assert_eq!(
            inf_nan_cmp(Op::IntCmp(op, 11, 3), 0),
            Cell::Null,
            "NaN {op:?} 0 (SQLite NULL)"
        );
    }
}

/// S9.1.1: SQLite `max()` over `-9223372036854775808.0` then `-9223372036854775807` is the
/// integer, the larger value; `min()` is the real.
#[test]
fn s9_1_1_sqlite_max_orders_an_integer_above_the_real_just_below_it() {
    let plan = KernelPlan::new(
        &[ColumnType::Int, ColumnType::Int],
        vec![Op::IntArith(ArithOp::Sub, 0, 1), Op::Imm(1)],
        Some(AggWhere { pred: 3, val: 2 }),
    )
    .unwrap();
    let mut batch = Batch::new(&plan, 2).unwrap();
    for (row, a) in [i64::MIN, i64::MIN + 2].into_iter().enumerate() {
        batch.set_int(0, row, Some(a)).unwrap();
        batch.set_int(1, row, Some(1)).unwrap();
    }
    let mut agg = AggState::default();
    run_tier0(&plan, &batch, Dialect::Sqlite, &mut agg).unwrap();
    let got = agg.finish(Dialect::Sqlite);
    assert_eq!(got.max, Cell::Int(i64::MIN + 1));
    assert_eq!(got.min, Cell::Real(-9_223_372_036_854_775_808.0));
}

/// S9.1.2: a one-row ad-hoc scan on an executor that has never stitched interprets its batch and
/// compiles nothing: no stitch cost has been measured, so nothing has been paid for yet.
#[test]
fn s9_1_2_a_one_row_ad_hoc_scan_on_a_fresh_executor_never_stitches() {
    let plan = scan_plan();
    for dialect in DIALECTS {
        let executor = Executor::new(ARENA_BUDGET, ExecPolicy::Os);
        let mut batches = scan_batches(&plan, 1, 1024);
        let expected = tier0_scan(&plan, &batches, dialect);
        let outcome = executor.run_scan(&plan, &mut batches, dialect).unwrap();
        assert_eq!(outcome.promoted_at, None, "{dialect:?}");
        assert_eq!((outcome.column, outcome.agg), expected);
        assert_eq!(TierStats::get(&executor.stats().tier1_compiled), 0);
        assert_eq!(TierStats::get(&executor.stats().tier1_execs), 0);
    }
}

/// S9.1.1: a batch made for a plan with other slot types is refused on both tiers instead of
/// reading an integer's bits as a real.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
#[test]
fn s9_1_1_a_batch_made_for_another_plan_is_refused_on_both_tiers() {
    let int_plan = KernelPlan::new(
        &[ColumnType::Int, ColumnType::Int],
        vec![Op::IntArith(ArithOp::Add, 0, 1)],
        None,
    )
    .unwrap();
    let real_plan = KernelPlan::new(
        &[ColumnType::Real, ColumnType::Real],
        vec![Op::RealArith(ArithOp::Add, 0, 1)],
        None,
    )
    .unwrap();
    let mut int_batch = Batch::new(&int_plan, 1).unwrap();
    int_batch.set_int(0, 0, Some(1)).unwrap();
    int_batch.set_int(1, 0, Some(2)).unwrap();
    let got = run_tier0(
        &real_plan,
        &int_batch,
        Dialect::Sqlite,
        &mut AggState::default(),
    );
    assert_eq!(got, Err(KernelError::Plan(PlanError::BatchMismatch)));
    let executor = Executor::new(ARENA_BUDGET, ExecPolicy::Os);
    let kernel = executor.compile(&real_plan).unwrap();
    let pinned = executor.pin(&kernel).unwrap();
    let got = pinned.run(
        &real_plan,
        &mut int_batch,
        Dialect::Sqlite,
        &mut AggState::default(),
    );
    assert_eq!(got, Err(CodeArenaError::WrongPlan));
    drop(pinned);
    let got = executor.run(
        &real_plan,
        Some(&kernel),
        &mut int_batch,
        Dialect::Sqlite,
        &mut AggState::default(),
    );
    assert_eq!(got, Err(KernelError::Plan(PlanError::BatchMismatch)));
}

/// S9.1.1: a kernel compiled for one plan, handed to `run` with another, is not run: `run`
/// answers from Tier 0 and `PinnedKernel::run` refuses it.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
#[test]
fn s9_1_1_a_kernel_compiled_for_another_plan_is_never_run() {
    let ins = [ColumnType::Int, ColumnType::Int];
    let add = KernelPlan::new(&ins, vec![Op::IntArith(ArithOp::Add, 0, 1)], None).unwrap();
    let sub = KernelPlan::new(&ins, vec![Op::IntArith(ArithOp::Sub, 0, 1)], None).unwrap();
    let executor = Executor::new(ARENA_BUDGET, ExecPolicy::Os);
    let add_kernel = executor.compile(&add).unwrap();
    let mut batch = Batch::new(&sub, 1).unwrap();
    batch.set_int(0, 0, Some(10)).unwrap();
    batch.set_int(1, 0, Some(3)).unwrap();
    let got = executor.run(
        &sub,
        Some(&add_kernel),
        &mut batch,
        Dialect::Sqlite,
        &mut AggState::default(),
    );
    assert_eq!(got, Ok(vec![Cell::Int(7)]));
    assert_eq!(TierStats::get(&executor.stats().tier0_fallbacks), 1);
    let got = executor.pin(&add_kernel).unwrap().run(
        &sub,
        &mut batch,
        Dialect::Sqlite,
        &mut AggState::default(),
    );
    assert_eq!(got, Err(CodeArenaError::WrongPlan));
}

/// S9.1.4: a kernel compiled by one executor is refused as stale by another, whose arena may
/// hold other code at the same slot and generation.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
#[test]
fn s9_1_4_a_kernel_from_another_executor_is_refused_as_stale() {
    let ins = [ColumnType::Int, ColumnType::Int];
    let add = KernelPlan::new(&ins, vec![Op::IntArith(ArithOp::Add, 0, 1)], None).unwrap();
    let sub = KernelPlan::new(&ins, vec![Op::IntArith(ArithOp::Sub, 0, 1)], None).unwrap();
    let (first, second) = (
        Executor::new(ARENA_BUDGET, ExecPolicy::Os),
        Executor::new(ARENA_BUDGET, ExecPolicy::Os),
    );
    let add_kernel = first.compile(&add).unwrap();
    second.compile(&sub).unwrap();
    assert_eq!(second.pin(&add_kernel).err(), Some(CodeArenaError::Stale));
    let mut batch = Batch::new(&add, 1).unwrap();
    batch.set_int(0, 0, Some(10)).unwrap();
    batch.set_int(1, 0, Some(3)).unwrap();
    let got = second.run(
        &add,
        Some(&add_kernel),
        &mut batch,
        Dialect::Sqlite,
        &mut AggState::default(),
    );
    assert_eq!(got, Ok(vec![Cell::Int(13)]));
}

/// S9.1.4: writers recycle the slots of a small arena as fast as they stitch while readers on
/// other threads pin and run each freshly written kernel: every run returns its own patched
/// immediate (the reader's instruction fetch sees the new bytes), or its ticket is refused as
/// stale because the slot moved on.
#[cfg(any(
    target_arch = "aarch64",
    all(
        target_arch = "x86_64",
        any(target_os = "linux", target_os = "windows")
    )
))]
#[test]
fn s9_1_4_readers_on_other_threads_run_freshly_recycled_slots_exactly() {
    const PAIRS: usize = 3;
    const PLANS_PER_WRITER: i64 = 4_000;
    let slot_bytes = match Executor::new(1, ExecPolicy::Os).arena_error() {
        Some(CodeArenaError::BudgetTooSmall { slot_bytes, .. }) => slot_bytes,
        other => panic!("a 1-byte budget gave {other:?}"),
    };
    let executor = Executor::new((2 * PAIRS + 1) * slot_bytes, ExecPolicy::Os);
    let (runs, stale, refused, mismatches) = (
        AtomicU64::new(0),
        AtomicU64::new(0),
        AtomicU64::new(0),
        AtomicU64::new(0),
    );
    std::thread::scope(|scope| {
        for writer in 0..PAIRS {
            let (send, receive) =
                std::sync::mpsc::sync_channel::<(CompiledKernel, KernelPlan, i64)>(0);
            let (executor, runs, stale, refused, mismatches) =
                (&executor, &runs, &stale, &refused, &mismatches);
            scope.spawn(move || {
                for (kernel, plan, k) in receive {
                    match executor.pin(&kernel) {
                        Ok(guard) => {
                            let mut batch = plus_batch(&plan);
                            let mut agg = AggState::default();
                            match guard.run(&plan, &mut batch, Dialect::Sqlite, &mut agg) {
                                Ok(Tier1Run::Ran(out)) if out == plus_expected(k) => {
                                    runs.fetch_add(1, Ordering::Relaxed);
                                }
                                _ => {
                                    mismatches.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                        Err(CodeArenaError::Stale) => {
                            stale.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(_) => {
                            mismatches.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            });
            scope.spawn(move || {
                for i in 0..PLANS_PER_WRITER {
                    let k = writer as i64 * 1_000_000_007 + i * 7;
                    let plan = plus_plan(k);
                    match executor.compile(&plan) {
                        Ok(kernel) => send.send((kernel, plan, k)).unwrap(),
                        Err(CodeArenaError::AllSlotsPinned { .. }) => {
                            refused.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => panic!("compile failed: {e:?}"),
                    }
                }
            });
        }
    });
    assert_eq!(mismatches.load(Ordering::Relaxed), 0);
    let ran = runs.load(Ordering::Relaxed);
    assert!(ran > 0, "no reader ran a fresh kernel");
    assert_eq!(
        ran + stale.load(Ordering::Relaxed) + refused.load(Ordering::Relaxed),
        (PAIRS as u64) * PLANS_PER_WRITER as u64
    );
}
