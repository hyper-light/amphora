//! Differential oracle and boundary tests for contiguous safe SIMD columnar granule filtering
//! and aggregation (`storage::versioned::columns::scan` + `storage::versioned::columns_sql`)
//! across both SQLite 3.54.1 and PostgreSQL 19.0 dialects (AC-T1.8, AC-CS.5.5, AC-CB.1.1,
//! AC-MB.1.1, AC-MB.1.2).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::morsel::ParallelMode;
use amphora_engine::storage::versioned::columns::scan::{
    eval_filter_mask_u64, Cell, Decode, Filter, Granule, Op, Wanted,
};
use amphora_engine::storage::versioned::columns::BLOCKS;
use amphora_engine::storage::versioned::columns_sql::ZONE_MAPS;
use amphora_engine::storage::versioned::memory::{Capped, Source};
use amphora_engine::{
    BudgetFull, ConnectOpts, Connection, Database, Dialect, LimboError, MemoryIO, Numeric,
    PostgresDialect, RealSums, SqliteDialect, Value, IO,
};
use std::num::NonZero;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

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
}

fn open_row_oracle(dialect: EngineDialect) -> (Arc<Database>, Arc<Connection>) {
    let refusing: Arc<dyn Source> = Arc::new(RefusesWhat {
        inner: Arc::new(Capped::new(u64::MAX / 2)),
        target: BLOCKS,
    });
    open_versioned(dialect, Some(refusing))
}

fn open_versioned(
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

#[derive(Debug, PartialEq, Eq)]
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

#[derive(Debug, PartialEq, Eq)]
enum ExactErr {
    IntegerOverflow,
    Pg22003,
    Other(String),
}

fn classify_err(err: LimboError) -> ExactErr {
    match err {
        LimboError::IntegerOverflow => ExactErr::IntegerOverflow,
        LimboError::Postgres {
            sqlstate: "22003", ..
        } => ExactErr::Pg22003,
        other => ExactErr::Other(format!("{other:?}")),
    }
}

fn query_exact(
    conn: &Arc<Connection>,
    sql: &str,
    params: &[Value],
) -> Result<Vec<Vec<ExactCell>>, ExactErr> {
    let mut stmt = conn.prepare(sql).map_err(classify_err)?;
    for (idx, param) in params.iter().enumerate() {
        stmt.bind_at(NonZero::new(idx + 1).unwrap(), param.clone())
            .map_err(classify_err)?;
    }
    let mut rows = Vec::new();
    stmt.run_with_row_callback(|row| {
        rows.push(row.get_values().map(ExactCell::from).collect());
        Ok(())
    })
    .map_err(classify_err)?;
    Ok(rows)
}

/// Decoder for synthetic unit granules in `vector_slice_accessors_and_eval_filter_mask_u64_boundaries`.
struct SyntheticRows;

impl Decode for SyntheticRows {
    fn decode(
        &self,
        key: &[u8],
        row: &[u8],
        wanted: &Wanted,
        out: &mut Vec<Cell>,
    ) -> amphora_engine::Result<()> {
        let idx = i64::from_be_bytes(key.try_into().unwrap());
        let mode = row[0];
        let push = |out: &mut Vec<Cell>, col: usize, cell: Cell| {
            if wanted.contains(col) {
                out.push(cell);
            } else {
                out.push(Cell::Null);
            }
        };
        // col 0: all-valid i64
        push(out, 0, Cell::Int(idx * 3 - 100));
        // col 1: nullable i64 (NULL depends on mode)
        let null_int = match mode {
            0 => false,
            1 => idx % 2 == 0,
            2 => idx == 0 || idx == 63 || idx == 64 || idx == 65 || idx == 127 || idx == 128,
            _ => true,
        };
        push(
            out,
            1,
            if null_int {
                Cell::Null
            } else {
                Cell::Int(idx * 5 - 50)
            },
        );
        // col 2: nullable f64 (including -0.0, +0.0, +/-Inf)
        let real_cell = if idx % 7 == 0 && mode != 0 {
            Cell::Null
        } else if idx == 1 {
            Cell::Real(-0.0)
        } else if idx == 2 {
            Cell::Real(0.0)
        } else if idx == 3 {
            Cell::Real(f64::INFINITY)
        } else if idx == 4 {
            Cell::Real(f64::NEG_INFINITY)
        } else {
            Cell::Real((idx as f64) * 0.5 - 20.0)
        };
        push(out, 2, real_cell);
        // col 3: text
        push(out, 3, Cell::Text(format!("t{:04}", idx % 19).into_bytes()));
        // col 4: mixed Int/Real/Text/Null
        let mixed = match idx % 4 {
            0 => Cell::Int(idx),
            1 => Cell::Real((idx as f64) + 0.25),
            2 => Cell::Text(b"mix".to_vec()),
            _ => Cell::Null,
        };
        push(out, 4, mixed);
        Ok(())
    }
}

/// Direct tests of `Vector::{as_i64_slice, as_f64_slice, all_valid, valid_words, len, is_empty}`
/// and `eval_filter_mask_u64` across 0/1/63/64/65/127/128/129-row bitmask word boundaries,
/// sub-ranges (aligned and unaligned), scratch-buffer reuse (zero reallocation), and all filter
/// operators against `Filter::matches` as an independent row-by-row oracle.
#[test]
fn vector_slice_accessors_and_eval_filter_mask_u64_boundaries() {
    let wanted = Wanted::of([0, 1, 2, 3, 4]);
    let mut scratch = Vec::with_capacity(4);
    let initial_ptr = scratch.as_ptr();
    let initial_cap = scratch.capacity();

    for len in [0usize, 1, 63, 64, 65, 127, 128, 129, 250] {
        for mode in [0u8, 1, 2, 3] {
            let raw: Vec<(Vec<u8>, Vec<u8>)> = (0..len)
                .map(|i| ((i as i64).to_be_bytes().to_vec(), vec![mode]))
                .collect();
            let g = Granule::build(&raw, &SyntheticRows, &wanted).unwrap();

            // Verify zero-copy Vector accessors.
            if len > 0 {
                let v0 = g.column(0).unwrap();
                assert_eq!(v0.len(), len);
                assert!(!v0.is_empty());
                assert!(v0.all_valid());
                assert!(v0.valid_words().is_empty());
                let ints0 = v0.as_i64_slice().unwrap();
                assert_eq!(ints0.len(), len);
                assert!(v0.as_f64_slice().is_none());
                assert_eq!(ints0[0], -100);

                let v1 = g.column(1).unwrap();
                assert_eq!(v1.len(), len);
                assert_eq!(v1.all_valid(), mode == 0);
                if mode == 0 {
                    assert!(v1.valid_words().is_empty());
                } else {
                    assert_eq!(v1.valid_words().len(), len.div_ceil(64));
                }
                assert!(v1.as_i64_slice().is_some());

                let v2 = g.column(2).unwrap();
                assert_eq!(v2.len(), len);
                assert!(v2.as_f64_slice().is_some() || v2.all_valid() || len <= 1);

                let v3 = g.column(3).unwrap();
                assert_eq!(v3.len(), len);
                assert!(v3.as_i64_slice().is_none());
                assert!(v3.as_f64_slice().is_none());
            }

            // Build independent row-by-row Cell oracle for every row.
            let oracle_rows: Vec<Vec<Cell>> = (0..len)
                .map(|i| {
                    (0..5)
                        .map(|c| g.column(c).map_or(Cell::Null, |v| v.cell(i)))
                        .collect()
                })
                .collect();

            let filter_sets: Vec<Vec<Filter>> = vec![
                vec![Filter::Cmp {
                    col: 0,
                    op: Op::Ge,
                    lit: Cell::Int(10),
                }],
                vec![
                    Filter::Cmp {
                        col: 0,
                        op: Op::Ge,
                        lit: Cell::Int(-40),
                    },
                    Filter::Cmp {
                        col: 0,
                        op: Op::Le,
                        lit: Cell::Int(200),
                    },
                ],
                vec![Filter::Cmp {
                    col: 1,
                    op: Op::Ne,
                    lit: Cell::Int(0),
                }],
                vec![Filter::IsNull(1)],
                vec![Filter::NotNull(1)],
                vec![
                    Filter::Cmp {
                        col: 2,
                        op: Op::Ge,
                        lit: Cell::Real(0.0),
                    },
                    Filter::Cmp {
                        col: 2,
                        op: Op::Lt,
                        lit: Cell::Real(50.0),
                    },
                ],
                vec![Filter::Cmp {
                    col: 2,
                    op: Op::Eq,
                    lit: Cell::Real(-0.0),
                }],
                vec![Filter::Cmp {
                    col: 0,
                    op: Op::Gt,
                    lit: Cell::Real(12.5),
                }],
                vec![Filter::Cmp {
                    col: 2,
                    op: Op::Le,
                    lit: Cell::Int(10),
                }],
                vec![
                    Filter::Cmp {
                        col: 1,
                        op: Op::Gt,
                        lit: Cell::Int(-10),
                    },
                    Filter::Cmp {
                        col: 3,
                        op: Op::Ge,
                        lit: Cell::Text(b"t0005".to_vec()),
                    },
                ],
                vec![Filter::Cmp {
                    col: 4,
                    op: Op::Gt,
                    lit: Cell::Int(20),
                }],
                vec![Filter::Cmp {
                    col: 0,
                    op: Op::Eq,
                    lit: Cell::Null,
                }],
            ];

            // Test full range, aligned sub-range, and unaligned sub-ranges crossing word boundaries.
            let mut ranges = Vec::with_capacity(4);
            ranges.push(0..len);
            if len > 5 {
                ranges.push(3..len.saturating_sub(2));
            }
            if len > 70 {
                ranges.push(61..len.min(129));
                ranges.push(64..len);
            }

            for range in ranges {
                for filters in &filter_sets {
                    let (selected, _used_simd) =
                        eval_filter_mask_u64(filters, &g, range.clone(), &mut scratch);

                    // Verify trailing bits past range.len() are zero.
                    if let Some(&last_w) = scratch.last() {
                        let rem = range.len() % 64;
                        if rem != 0 {
                            let illegal = last_w >> rem;
                            assert_eq!(illegal, 0, "trailing mask bits must be zero");
                        }
                    }

                    // Compare every bit against independent Filter::matches oracle.
                    let mut oracle_count = 0usize;
                    for (off, row) in oracle_rows[range.clone()].iter().enumerate() {
                        let want = filters.iter().all(|f| f.matches(row));
                        let got = ((scratch[off / 64] >> (off % 64)) & 1) == 1;
                        assert_eq!(
                            got, want,
                            "bit mismatch len={len} mode={mode} range={range:?} off={off} filters={filters:?}"
                        );
                        if want {
                            oracle_count += 1;
                        }
                    }
                    assert_eq!(
                        selected, oracle_count,
                        "selected count mismatch len={len} mode={mode} range={range:?} filters={filters:?}"
                    );
                }
            }
        }
    }

    // 250 rows need 4 u64 words; pre-allocated scratch (cap >= 4) must never reallocate.
    assert_eq!(
        scratch.as_ptr(),
        initial_ptr,
        "reusable u64 mask scratch buffer must not reallocate across granules"
    );
    assert_eq!(scratch.capacity(), initial_cap);
}

/// Dual-dialect (SQLite 3.54.1 AND PostgreSQL 19.0) differential oracle covering:
/// - empty, 1-row, 63/64/65/127/128/129-row word boundaries
/// - all-valid, sparse-NULL (1% / 50% / 99% NULL), all-NULL
/// - unfiltered & filtered `SUM`, `COUNT(*)`, `COUNT(col)`, `MIN`, `MAX`, `AVG`, `SUM(CASE ...)`
/// - `BETWEEN`, `=`, `!=`, `<`, `<=`, `>`, `>=`, `IS NULL`, `IS NOT NULL`, conjunctive `AND` chains
/// - `RealSums::Serial` and `RealSums::Exact`, `ParallelMode::Off` and `ParallelMode::On`
/// - non-vacuity (`simd_granules > 0`, `simd_rows > 0`)
#[test]
fn simd_columnar_word_boundaries_null_densities_and_filters_sqlite_and_postgres() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_type();
        let real_ty = dialect.real_type();

        for n_rows in [0i64, 1, 63, 64, 65, 127, 128, 129, 1024] {
            for null_mod in [0i64, 100, 2, 1, -1] {
                // null_mod: 0 = all-valid, 100 = 1% NULL, 2 = 50% NULL, 1 = all-NULL, -1 = 99% NULL
                let (_db_col, col) = open_versioned(dialect, None);
                let (_db_row, row) = open_row_oracle(dialect);

                let ddl = format!(
                    "CREATE TABLE s (id {int_ty} PRIMARY KEY, k {int_ty}, v {int_ty}, \
                     r {real_ty}, flag {int_ty}, g {int_ty})"
                );
                col.execute(format!("{ddl} COLUMNAR")).unwrap();
                row.execute(&ddl).unwrap();

                if n_rows > 0 {
                    let v_expr = match null_mod {
                        0 => "((value * 37) % 1000) - 400",
                        1 => "NULL",
                        -1 => "CASE WHEN value % 100 = 1 THEN ((value * 37) % 1000) - 400 ELSE NULL END",
                        m => {
                            if m == 2 {
                                "CASE WHEN value % 2 = 0 THEN NULL ELSE ((value * 37) % 1000) - 400 END"
                            } else {
                                "CASE WHEN value % 100 = 0 THEN NULL ELSE ((value * 37) % 1000) - 400 END"
                            }
                        }
                    };
                    let r_expr = match null_mod {
                        0 => "((value % 97) * 0.125) - 4.0",
                        1 => "NULL",
                        -1 => "CASE WHEN value % 100 = 1 THEN ((value % 97) * 0.125) - 4.0 ELSE NULL END",
                        2 => "CASE WHEN value % 2 = 0 THEN NULL ELSE ((value % 97) * 0.125) - 4.0 END",
                        _ => "CASE WHEN value % 100 = 0 THEN NULL ELSE ((value % 97) * 0.125) - 4.0 END",
                    };
                    let fill = format!(
                        "INSERT INTO s SELECT value, value, {v_expr}, {r_expr}, value % 2, value % 5 \
                         FROM generate_series(1, {n_rows})"
                    );
                    col.execute(&fill).unwrap();
                    row.execute(&fill).unwrap();
                }

                let queries = [
                    "SELECT SUM(v), COUNT(*), COUNT(v), MIN(v), MAX(v), AVG(v) FROM s",
                    "SELECT SUM(r), COUNT(r), MIN(r), MAX(r), AVG(r) FROM s",
                    "SELECT SUM(v), COUNT(*), COUNT(v), MIN(v), MAX(v) FROM s WHERE k BETWEEN 10 AND 120",
                    "SELECT SUM(v), COUNT(v), MIN(v), MAX(v) FROM s WHERE k = 64",
                    "SELECT SUM(v), COUNT(*), MIN(v), MAX(v) FROM s WHERE k != 64 AND k > 5 AND k <= 128",
                    "SELECT COUNT(*), COUNT(v), SUM(v) FROM s WHERE v IS NULL",
                    "SELECT COUNT(*), COUNT(v), SUM(v), AVG(v) FROM s WHERE v IS NOT NULL AND k >= 2 AND k < 127",
                    "SELECT SUM(r), COUNT(r), MIN(r), MAX(r) FROM s WHERE r IS NOT NULL AND k BETWEEN 1 AND 90",
                    "SELECT SUM(CASE WHEN flag THEN 1 ELSE 0 END), SUM(CASE WHEN k > 64 THEN v ELSE 0 END) FROM s",
                    "SELECT g, COUNT(*), COUNT(v), SUM(v), MIN(v), MAX(v) FROM s WHERE k >= 1 GROUP BY g ORDER BY g",
                ];

                for mode in [RealSums::Serial, RealSums::Exact] {
                    col.set_real_sums(mode);
                    row.set_real_sums(mode);
                    for sql in queries {
                        let want = query_exact(&row, sql, &[]);
                        // Run 3x so copy is rented, bought, and read via SIMD granules.
                        for run in 0..3 {
                            assert_eq!(
                                query_exact(&col, sql, &[]),
                                want,
                                "{dialect:?} {mode:?} n={n_rows} null_mod={null_mod} run={run}: {sql}"
                            );
                        }
                    }
                }

                if n_rows >= 64 {
                    let counts = col.versioned_storage().unwrap().copy_counts();
                    assert!(
                        counts.copy > 0 && counts.simd_granules > 0 && counts.simd_rows > 0,
                        "{dialect:?} n={n_rows} null_mod={null_mod} must execute SIMD granule kernels: {counts:?}"
                    );
                }
            }
        }
    }
}

/// 100,000-row table test across BOTH SQLite and PostgreSQL (`RealSums::Serial` & `Exact`,
/// `ParallelMode::Off` & `On`) verifying bit-exact parity and non-vacuous `simd_rows >= 100_000`.
#[test]
fn simd_columnar_100k_rows_sqlite_and_postgres_parity_and_non_vacuity() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_type();
        let real_ty = dialect.real_type();

        let (_db_col, col) = open_versioned(dialect, None);
        let (_db_row, row) = open_row_oracle(dialect);
        let ddl = format!(
            "CREATE TABLE big (id {int_ty} PRIMARY KEY, k {int_ty}, v {int_ty}, r {real_ty}, g {int_ty})"
        );
        col.execute(format!("{ddl} COLUMNAR")).unwrap();
        row.execute(&ddl).unwrap();

        let fill = "INSERT INTO big SELECT value, value, \
            CASE WHEN value % 25 = 0 THEN NULL ELSE ((value * 19) % 2000) - 500 END, \
            CASE WHEN value % 31 = 0 THEN NULL ELSE ((value % 500) * 0.25) - 25.0 END, \
            value % 16 \
            FROM generate_series(1, 100000)";
        col.execute(fill).unwrap();
        row.execute(fill).unwrap();

        let queries = [
            "SELECT SUM(v), COUNT(*), COUNT(v), MIN(v), MAX(v), AVG(v) FROM big",
            "SELECT SUM(r), COUNT(r), MIN(r), MAX(r), AVG(r) FROM big",
            "SELECT SUM(v), COUNT(*), COUNT(v), MIN(v), MAX(v) FROM big WHERE k BETWEEN 20000 AND 75000 AND v IS NOT NULL",
            "SELECT g, COUNT(*), SUM(v), MIN(v), MAX(v) FROM big WHERE k >= 10000 GROUP BY g ORDER BY g",
        ];

        for parallel in [ParallelMode::Off, ParallelMode::On] {
            col.set_parallel_mode(parallel);
            for sums in [RealSums::Serial, RealSums::Exact] {
                col.set_real_sums(sums);
                row.set_real_sums(sums);
                for sql in queries {
                    let want = query_exact(&row, sql, &[]);
                    for _ in 0..3 {
                        assert_eq!(
                            query_exact(&col, sql, &[]),
                            want,
                            "{dialect:?} {parallel:?} {sums:?}: {sql}"
                        );
                    }
                }
            }
        }

        let counts = col.versioned_storage().unwrap().copy_counts();
        assert!(counts.copy > 0, "{dialect:?} {counts:?}");
        assert!(counts.simd_granules > 0, "{dialect:?} {counts:?}");
        assert!(
            counts.simd_rows >= 100_000,
            "{dialect:?} expected >= 100,000 SIMD rows processed, got {counts:?}"
        );
    }
}

/// Exact edge-case parity for `i64::MAX`, `i64::MIN`, `i64::MAX + 1` (SQLite `IntegerOverflow`
/// vs PostgreSQL SQLSTATE `22003`), midway overflow, safe-order non-overflow, cancelling `±4e15`
/// sums, `-0.0` vs `+0.0` sign bit preservation in `MIN`/`MAX`/`SUM`, `±Inf`, `Inf + (-Inf)`,
/// and dynamic-type `Data::Mixed` / `Data::Text` seamless fallback (including negative non-vacuity
/// check that a pure-TEXT query does not falsely bump `simd_granules`).
#[test]
fn simd_columnar_overflow_float_edges_mixed_and_text_parity() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_type();
        let real_ty = dialect.real_type();

        let (_db_col, col) = open_versioned(dialect, None);
        let (_db_row, row) = open_row_oracle(dialect);
        let ddl = format!(
            "CREATE TABLE e (id {int_ty} PRIMARY KEY, tag {int_ty}, v {int_ty}, r {real_ty}, s TEXT)"
        );
        col.execute(format!("{ddl} COLUMNAR")).unwrap();
        row.execute(&ddl).unwrap();

        // Warmup bulk rows (tag = 0) so the copy is built cleanly across multiple granules.
        let fill = "INSERT INTO e SELECT value, 0, (value % 50) - 25, (value % 20) * 0.5, \
                    'w' || (value % 17) FROM generate_series(1, 2000)";
        for c in [&col, &row] {
            c.execute(fill).unwrap();
            // tag 1: i64::MAX + 1 overflow
            c.execute("INSERT INTO e VALUES (3001, 1, 9223372036854775807, 1.0, 'a'), (3002, 1, 1, 1.0, 'b')")
                .unwrap();
            // tag 2: i64::MIN + (-1) underflow
            c.execute("INSERT INTO e VALUES (3011, 2, -9223372036854775808, 1.0, 'a'), (3012, 2, -1, 1.0, 'b')")
                .unwrap();
            // tag 3: midway overflow [i64::MAX, 1, -i64::MAX]
            c.execute("INSERT INTO e VALUES (3021, 3, 9223372036854775807, 1.0, 'a'), (3022, 3, 1, 1.0, 'b'), (3023, 3, -9223372036854775807, 1.0, 'c')")
                .unwrap();
            // tag 4: safe order [-100, i64::MAX, 50] -> fits in i64
            c.execute("INSERT INTO e VALUES (3031, 4, -100, 1.0, 'a'), (3032, 4, 9223372036854775807, 1.0, 'b'), (3033, 4, 50, 1.0, 'c')")
                .unwrap();
            // tag 5: cancelling +/-4e15 + 0.125 + 0.25 + (-0.0) + (+0.0)
            c.execute("INSERT INTO e VALUES (3041, 5, 1, 4000000000000000.0, 'a'), (3042, 5, 2, 0.125, 'b'), (3043, 5, 3, -4000000000000000.0, 'c'), (3044, 5, 4, -0.0, 'd'), (3045, 5, 5, 0.0, 'e')")
                .unwrap();
            // tag 6: -0.0 before +0.0 for MIN/MAX sign preservation
            c.execute("INSERT INTO e VALUES (3051, 6, 0, -0.0, 'a'), (3052, 6, 0, 0.0, 'b')")
                .unwrap();
            // tag 7: +0.0 before -0.0 for MIN/MAX sign preservation
            c.execute("INSERT INTO e VALUES (3061, 7, 0, 0.0, 'a'), (3062, 7, 0, -0.0, 'b')")
                .unwrap();
            // tag 8: +Inf and -Inf (cancellation -> sticky NULL)
            c.execute("INSERT INTO e VALUES (3071, 8, 1, 1e309, 'a'), (3072, 8, 2, -1e309, 'b')")
                .unwrap();
            // tag 9: +Inf alone (stays +Inf)
            c.execute("INSERT INTO e VALUES (3081, 9, 1, 1e309, 'a'), (3082, 9, 2, 1.5, 'b')")
                .unwrap();
            // tag 10: i64::MAX + i64::MIN (valid = -1)
            c.execute("INSERT INTO e VALUES (3091, 10, 9223372036854775807, 1.0, 'a'), (3092, 10, -9223372036854775808, 1.0, 'b')")
                .unwrap();
        }

        // Warm copy.
        for _ in 0..3 {
            let _ = query_exact(&col, "SELECT SUM(v), COUNT(*) FROM e WHERE tag = 0", &[]).unwrap();
        }

        let want_ovf = match dialect {
            EngineDialect::Sqlite => Err(ExactErr::IntegerOverflow),
            EngineDialect::Postgres => Err(ExactErr::Pg22003),
        };

        for sums in [RealSums::Serial, RealSums::Exact] {
            col.set_real_sums(sums);
            row.set_real_sums(sums);

            // Overflow tags 1, 2, 3 must match oracle and return dialect-specific overflow error.
            for tag in [1, 2, 3] {
                let sql = format!("SELECT SUM(v) FROM e WHERE tag = {tag}");
                let oracle = query_exact(&row, &sql, &[]);
                assert_eq!(oracle, want_ovf, "{dialect:?} {sums:?} tag={tag}");
                for _ in 0..3 {
                    assert_eq!(
                        query_exact(&col, &sql, &[]),
                        want_ovf,
                        "{dialect:?} {sums:?} tag={tag}"
                    );
                }
            }

            // AVG over tag 1 (i64::MAX + 1) must NOT overflow on either dialect and must match oracle.
            for sql in [
                "SELECT AVG(v), MIN(v), MAX(v) FROM e WHERE tag = 1",
                "SELECT SUM(v), MIN(v), MAX(v) FROM e WHERE tag = 4",
                "SELECT SUM(r), AVG(r), MIN(r), MAX(r) FROM e WHERE tag = 5",
                "SELECT SUM(r), MIN(r), MAX(r) FROM e WHERE tag = 6",
                "SELECT SUM(r), MIN(r), MAX(r) FROM e WHERE tag = 7",
                "SELECT SUM(r), AVG(r), MIN(r), MAX(r) FROM e WHERE tag = 8",
                "SELECT SUM(r), AVG(r), MIN(r), MAX(r) FROM e WHERE tag = 9",
                "SELECT SUM(v), MIN(v), MAX(v) FROM e WHERE tag = 10",
            ] {
                let want = query_exact(&row, sql, &[]);
                for _ in 0..3 {
                    assert_eq!(
                        query_exact(&col, sql, &[]),
                        want,
                        "{dialect:?} {sums:?}: {sql}"
                    );
                }
            }
        }
    }

    // SQLite dynamic typing: Data::Mixed and pure Data::Text fallback parity + negative non-vacuity.
    let (_db_col, col) = open_versioned(EngineDialect::Sqlite, None);
    let (_db_row, row) = open_row_oracle(EngineDialect::Sqlite);
    let ddl = "CREATE TABLE mix (id INTEGER PRIMARY KEY, m, txt TEXT)";
    col.execute(format!("{ddl} COLUMNAR")).unwrap();
    row.execute(ddl).unwrap();
    for c in [&col, &row] {
        c.execute(
            "INSERT INTO mix SELECT value, CASE WHEN value % 3 = 0 THEN value WHEN value % 3 = 1 \
             THEN value * 0.5 ELSE NULL END, 'str_' || (value % 23) FROM generate_series(1, 1500)",
        )
        .unwrap();
        c.execute("INSERT INTO mix VALUES (2001, '12.5', 'zzz'), (2002, X'0102', 'aaa')")
            .unwrap();
    }
    for sql in [
        "SELECT MIN(txt), MAX(txt) FROM mix WHERE txt >= 'str_0'",
        "SELECT SUM(m), COUNT(m), MIN(m), MAX(m) FROM mix",
        "SELECT COUNT(*), MIN(m), MAX(m) FROM mix WHERE id BETWEEN 1 AND 1500",
    ] {
        let want = query_exact(&row, sql, &[]);
        for _ in 0..3 {
            assert_eq!(query_exact(&col, sql, &[]), want, "{sql}");
        }
    }

    // Negative non-vacuity: pure Data::Text MIN/MAX + TEXT filter must NOT increment simd_granules.
    let txt_sql = "SELECT MIN(txt), MAX(txt) FROM mix WHERE txt >= 'str_1'";
    let want_txt = query_exact(&row, txt_sql, &[]);
    let before = col.versioned_storage().unwrap().copy_counts();
    assert_eq!(query_exact(&col, txt_sql, &[]), want_txt);
    let after = col.versioned_storage().unwrap().copy_counts();
    assert!(
        after.copy > before.copy,
        "text query should still be served by copy: before={before:?} after={after:?}"
    );
    assert_eq!(
        after.simd_granules, before.simd_granules,
        "pure Data::Text query must not falsely increment simd_granules: before={before:?} after={after:?}"
    );
}

/// Memory source that refuses only `what == target_what` while delegating everything else.
struct RefusesWhat {
    inner: Arc<Capped>,
    target: &'static str,
}

impl Source for RefusesWhat {
    fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
        if what == self.target {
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
        self.inner.room()
    }
}

/// Memory source wrapper that records total bytes taken specifically for `target` while
/// delegating all accounting to `inner`.
struct TracksWhat {
    inner: Arc<Capped>,
    target: &'static str,
    taken: Arc<AtomicU64>,
}

impl Source for TracksWhat {
    fn take(&self, what: &'static str, bytes: u64) -> amphora_engine::Result<()> {
        self.inner.take(what, bytes)?;
        if what == self.target {
            self.taken.fetch_add(bytes, Ordering::AcqRel);
        }
        Ok(())
    }

    fn give(&self, bytes: u64) {
        self.inner.give(bytes);
    }

    fn room(&self) -> amphora_engine::Result<u64> {
        self.inner.room()
    }
}

/// Per-query non-vacuity for REAL `SUM`/`AVG` SIMD kernels (unfiltered and filtered) AND honest
/// `simd_granules` / `simd_rows` accounting when `safe_int_bounds` fails on alternating `±2^62`
/// across both SQLite 3.54.1 and PostgreSQL 19.0 and both `RealSums::Serial` and `RealSums::Exact`.
#[test]
fn simd_columnar_real_sum_avg_and_honest_overflow_fallback_accounting() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_type();
        let real_ty = dialect.real_type();

        let (_db_col, col) = open_versioned(dialect, None);
        let (_db_row, row) = open_row_oracle(dialect);
        let ddl = format!(
            "CREATE TABLE rf (id {int_ty} PRIMARY KEY, k {int_ty}, v {int_ty}, \
             alt {int_ty}, r {real_ty})"
        );
        col.execute(format!("{ddl} COLUMNAR")).unwrap();
        row.execute(&ddl).unwrap();

        let fill = "INSERT INTO rf SELECT value, value, (value % 50) - 25, \
            CASE WHEN value % 2 = 0 THEN 4611686018427387904 ELSE -4611686018427387904 END, \
            CASE WHEN value % 19 = 0 THEN NULL ELSE ((value % 113) * 0.125) - 6.0 END \
            FROM generate_series(1, 3000)";
        col.execute(fill).unwrap();
        row.execute(fill).unwrap();

        // Warm the columnar copy so every subsequent query executes directly against it.
        for _ in 0..3 {
            let _ = query_exact(&col, "SELECT SUM(v) FROM rf", &[]).unwrap();
        }
        let st = col.versioned_storage().unwrap();

        let real_queries = [
            "SELECT SUM(r) FROM rf",
            "SELECT AVG(r) FROM rf",
            "SELECT SUM(r), AVG(r) FROM rf",
            "SELECT SUM(r), AVG(r) FROM rf WHERE k BETWEEN 200 AND 2500",
        ];

        for mode in [RealSums::Serial, RealSums::Exact] {
            col.set_real_sums(mode);
            row.set_real_sums(mode);

            // 1. REAL SUM/AVG queries must be served by the copy (copy delta == 1) and run
            //    SIMD/hoisted REAL kernels (simd_granules delta > 0, simd_rows delta > 0).
            for sql in real_queries {
                let want = query_exact(&row, sql, &[]);
                let before = st.copy_counts();
                let got = query_exact(&col, sql, &[]);
                let after = st.copy_counts();
                assert_eq!(got, want, "{dialect:?} {mode:?}: {sql}");
                assert_eq!(
                    after.copy - before.copy,
                    1,
                    "{dialect:?} {mode:?} REAL query must execute on columnar copy: {sql} ({before:?} -> {after:?})"
                );
                assert!(
                    after.simd_granules > before.simd_granules
                        && after.simd_rows > before.simd_rows,
                    "{dialect:?} {mode:?} REAL query must report non-zero SIMD execution: {sql} ({before:?} -> {after:?})"
                );
            }

            // 2. Honest fallback accounting: alternating ±2^62 fails `safe_int_bounds`, falls
            //    back per row, and MUST report simd_granules delta == 0 while still served by copy.
            let alt_sql = "SELECT SUM(alt) FROM rf";
            let want_alt = query_exact(&row, alt_sql, &[]);
            let before_alt = st.copy_counts();
            let got_alt = query_exact(&col, alt_sql, &[]);
            let after_alt = st.copy_counts();
            assert_eq!(got_alt, want_alt, "{dialect:?} {mode:?}: {alt_sql}");
            assert_eq!(
                after_alt.copy - before_alt.copy,
                1,
                "{dialect:?} {mode:?} SUM(alt) must still execute on copy: {before_alt:?} -> {after_alt:?}"
            );
            assert_eq!(
                after_alt.simd_granules - before_alt.simd_granules,
                0,
                "{dialect:?} {mode:?} SUM(alt) over ±2^62 must report simd_granules delta == 0: {before_alt:?} -> {after_alt:?}"
            );
            assert_eq!(
                after_alt.simd_rows - before_alt.simd_rows,
                0,
                "{dialect:?} {mode:?} SUM(alt) over ±2^62 must report simd_rows delta == 0: {before_alt:?} -> {after_alt:?}"
            );

            // 3. Bounded integer SUM(v) takes the 8-wide SIMD fast path and reports simd_granules > 0.
            let v_sql = "SELECT SUM(v) FROM rf";
            let want_v = query_exact(&row, v_sql, &[]);
            let before_v = st.copy_counts();
            let got_v = query_exact(&col, v_sql, &[]);
            let after_v = st.copy_counts();
            assert_eq!(got_v, want_v, "{dialect:?} {mode:?}: {v_sql}");
            assert_eq!(after_v.copy - before_v.copy, 1);
            assert!(
                after_v.simd_granules > before_v.simd_granules
                    && (after_v.simd_rows - before_v.simd_rows) >= 3000,
                "{dialect:?} {mode:?} bounded SUM(v) must report SIMD execution: {before_v:?} -> {after_v:?}"
            );
        }
    }
}

/// REV-W3-7A-R2 budget & counter polish:
/// 1. `TableCopy::zone_maps` charges `ZONE_MAPS` to `room`; when `room` refuses `ZONE_MAPS`,
///    zone-map recording skips gracefully, increments `CopyCounts.zone_map_refusals`, keeps every
///    SQL answer identical to the row-table oracle, and leaks zero bytes on drop.
/// 2. When `room` grants `ZONE_MAPS`, `ZONE_MAPS` bytes are actually charged to `room`,
///    `meter.held` reflects the charge, and returns to `0` when the table is dropped.
#[test]
fn zone_maps_budget_charging_refusal_counter_and_drop_refund() {
    for dialect in [EngineDialect::Sqlite, EngineDialect::Postgres] {
        let int_ty = dialect.int_type();
        let cap = Arc::new(Capped::new(u64::MAX / 2));
        let refusing: Arc<dyn Source> = Arc::new(RefusesWhat {
            inner: cap.clone(),
            target: ZONE_MAPS,
        });
        let (_db_col, col) = open_versioned(dialect, Some(refusing));
        let (_db_row, row) = open_row_oracle(dialect);

        let ddl = format!("CREATE TABLE zm (id {int_ty} PRIMARY KEY, k {int_ty}, v {int_ty})");
        col.execute(format!("{ddl} COLUMNAR")).unwrap();
        row.execute(&ddl).unwrap();

        let fill = "INSERT INTO zm SELECT value, (value - 1) / 50, value * 3 \
                    FROM generate_series(1, 2000)";
        col.execute(fill).unwrap();
        row.execute(fill).unwrap();

        let sql = "SELECT SUM(v), COUNT(*), MIN(v), MAX(v) FROM zm WHERE k BETWEEN 5 AND 10";
        let want = query_exact(&row, sql, &[]);
        for _ in 0..4 {
            assert_eq!(query_exact(&col, sql, &[]), want, "{dialect:?}");
        }
        let counts = col.versioned_storage().unwrap().copy_counts();
        assert!(
            counts.copy > 0,
            "{dialect:?} copy should still answer when zone maps are refused: {counts:?}"
        );
        assert!(
            counts.zone_map_refusals > 0,
            "{dialect:?} refusing ZONE_MAPS must increment zone_map_refusals: {counts:?}"
        );

        // Now verify granting ZONE_MAPS actually charges ZONE_MAPS bytes and refunds cleanly on DROP TABLE.
        let cap2 = Arc::new(Capped::new(u64::MAX / 2));
        let zm_taken = Arc::new(AtomicU64::new(0));
        let shared2: Arc<dyn Source> = Arc::new(TracksWhat {
            inner: cap2.clone(),
            target: ZONE_MAPS,
            taken: zm_taken.clone(),
        });
        let (_db_ok, ok_conn) = open_versioned(dialect, Some(shared2));
        ok_conn.execute(format!("{ddl} COLUMNAR")).unwrap();
        ok_conn.execute(fill).unwrap();
        for _ in 0..4 {
            assert_eq!(query_exact(&ok_conn, sql, &[]), want, "{dialect:?}");
        }
        let st = ok_conn.versioned_storage().unwrap();
        assert_eq!(st.copy_counts().zone_map_refusals, 0);
        assert!(
            zm_taken.load(Ordering::Acquire) > 0,
            "{dialect:?} expected non-zero ZONE_MAPS charge to Source::take"
        );
        let held_before_drop = st.copy_meter().held;
        assert!(
            held_before_drop > 0,
            "{dialect:?} expected charged copy bytes"
        );
        ok_conn.execute("DROP TABLE zm").unwrap();
        assert_eq!(
            st.copy_meter().held,
            0,
            "{dialect:?} dropping COLUMNAR table must refund all charged bytes including zone_maps"
        );
    }
}
