//! Columnar Apache Arrow conformance suite (`CLAUDE.md §9`, `docs/design/columnar.md`).
//!
//! Includes both pure [`ArrowBatch`] boundary-validation cases ([`batch_cases`]) and live
//! [`ColumnarFixture`] / [`crate::arrow::ColumnarQueries`] round-trip cases ([`query_cases`]).

use std::time::{Duration, Instant};

use super::{Failure, Report, ensure, fine, refused, same};
use crate::arrow::{
    ArrowBatch, ArrowBatchBuilder, ArrowCell, ColumnBuffer, ColumnField, ColumnType,
    ColumnarFixture,
};
use crate::{RESULT_MAX, Refusal, SQL_MAX, TX_MAX, Value};

/// One pure [`ArrowBatch`] boundary validation or round-trip clause.
pub struct ArrowBatchCase {
    pub id: &'static str,
    pub says: &'static str,
    pub check: fn() -> Result<(), Failure>,
}

/// One [`ColumnarFixture`] / [`crate::arrow::ColumnarQueries`] contract clause.
pub struct ArrowQueryCase {
    pub id: &'static str,
    pub says: &'static str,
    pub check: fn(&dyn ColumnarFixture, Instant) -> Result<(), Failure>,
}

/// Runs pure [`ArrowBatch`] conformance cases.
pub fn run_batch(cases: &[ArrowBatchCase]) -> Report {
    let mut report = Report::default();
    for case in cases {
        match (case.check)() {
            Ok(()) => report.passed.push(case.id),
            Err(why) => report.failed.push((case.id, why)),
        }
    }
    report
}

/// Runs [`ColumnarFixture`] conformance cases against a fresh store of its own.
pub fn run_queries<C: ColumnarFixture>(
    cases: &[ArrowQueryCase],
    mut make: impl FnMut() -> Result<C, Refusal>,
    hang: Duration,
) -> Report {
    let mut report = Report::default();
    for case in cases {
        let outcome = match (make(), Instant::now().checked_add(hang)) {
            (Ok(store), Some(until)) => (case.check)(&store, until),
            (Err(e), _) => Err(format!("opening its store: {e}")),
            (_, None) => Err("its deadline is past the clock's range".into()),
        };
        match outcome {
            Ok(()) => report.passed.push(case.id),
            Err(why) => report.failed.push((case.id, why)),
        }
    }
    report
}

/// Builds a 10-row 5-type dataset crossing the 8-bit Arrow bitmap byte boundary with NULLs in
/// nullable columns and edge values in every type.
pub fn sample_all_types_batch() -> Result<ArrowBatch, Failure> {
    let fields = vec![
        fine("field id", ColumnField::new("id", ColumnType::Int64, false))?,
        fine(
            "field score",
            ColumnField::new("score", ColumnType::Float64, true),
        )?,
        fine(
            "field label",
            ColumnField::new("label", ColumnType::Utf8, true),
        )?,
        fine(
            "field raw",
            ColumnField::new("raw", ColumnType::Binary, true),
        )?,
        fine(
            "field flag",
            ColumnField::new("flag", ColumnType::Bool, true),
        )?,
    ];
    let mut builder = fine("builder", ArrowBatchBuilder::new(fields))?;
    let rows: Vec<Vec<ArrowCell>> = vec![
        vec![
            ArrowCell::Int64(i64::MIN),
            ArrowCell::Null,
            ArrowCell::Utf8(String::new()),
            ArrowCell::Binary(Vec::new()),
            ArrowCell::Bool(true),
        ],
        vec![
            ArrowCell::Int64(-1),
            ArrowCell::Float64(-0.5),
            ArrowCell::Utf8("alpha".into()),
            ArrowCell::Binary(vec![0, 1, 255]),
            ArrowCell::Bool(false),
        ],
        vec![
            ArrowCell::Int64(0),
            ArrowCell::Float64(0.0),
            ArrowCell::Null,
            ArrowCell::Binary(vec![0xde, 0xad, 0xbe, 0xef]),
            ArrowCell::Null,
        ],
        vec![
            ArrowCell::Int64(1),
            ArrowCell::Float64(1.25),
            ArrowCell::Utf8("h\u{e9}llo".into()),
            ArrowCell::Null,
            ArrowCell::Bool(true),
        ],
        vec![
            ArrowCell::Int64(2),
            ArrowCell::Float64(2.5),
            ArrowCell::Utf8("row-4".into()),
            ArrowCell::Binary(vec![4]),
            ArrowCell::Bool(false),
        ],
        vec![
            ArrowCell::Int64(3),
            ArrowCell::Float64(3.75),
            ArrowCell::Utf8("row-5".into()),
            ArrowCell::Binary(vec![5, 6]),
            ArrowCell::Bool(true),
        ],
        vec![
            ArrowCell::Int64(4),
            ArrowCell::Float64(4.0),
            ArrowCell::Utf8("row-6".into()),
            ArrowCell::Binary(vec![7]),
            ArrowCell::Bool(true),
        ],
        vec![
            ArrowCell::Int64(5),
            ArrowCell::Null,
            ArrowCell::Utf8("boundary-7".into()),
            ArrowCell::Binary(vec![0x7f, 0x80]),
            ArrowCell::Bool(false),
        ],
        vec![
            ArrowCell::Int64(6),
            ArrowCell::Float64(8.125),
            ArrowCell::Null,
            ArrowCell::Null,
            ArrowCell::Bool(true),
        ],
        vec![
            ArrowCell::Int64(i64::MAX),
            ArrowCell::Float64(9.5),
            ArrowCell::Utf8("byte1-row9".into()),
            ArrowCell::Binary(vec![9, 10, 11]),
            ArrowCell::Null,
        ],
    ];
    for row in &rows {
        fine("push_row", builder.push_row(row))?;
    }
    fine("finish batch", builder.finish())
}

fn assert_batches_cell_equal(got: &ArrowBatch, want: &ArrowBatch) -> Result<(), Failure> {
    fine("got.validate()", got.validate())?;
    same("fields", got.fields.clone(), want.fields.clone())?;
    same("row_count", got.row_count, want.row_count)?;
    for (col_idx, field) in want.fields.iter().enumerate() {
        for row_idx in 0..want.row_count {
            match field.ty {
                ColumnType::Int64 => same(
                    "i64 cell",
                    fine("got i64", got.get_i64(col_idx, row_idx))?,
                    fine("want i64", want.get_i64(col_idx, row_idx))?,
                )?,
                ColumnType::Float64 => same(
                    "f64 cell",
                    fine("got f64", got.get_f64(col_idx, row_idx))?,
                    fine("want f64", want.get_f64(col_idx, row_idx))?,
                )?,
                ColumnType::Utf8 => same(
                    "utf8 cell",
                    fine("got utf8", got.get_str(col_idx, row_idx))?,
                    fine("want utf8", want.get_str(col_idx, row_idx))?,
                )?,
                ColumnType::Binary => same(
                    "binary cell",
                    fine("got binary", got.get_binary(col_idx, row_idx))?,
                    fine("want binary", want.get_binary(col_idx, row_idx))?,
                )?,
                ColumnType::Bool => same(
                    "bool cell",
                    fine("got bool", got.get_bool(col_idx, row_idx))?,
                    fine("want bool", want.get_bool(col_idx, row_idx))?,
                )?,
            }
        }
    }
    Ok(())
}

fn ab1_all_types_and_slice() -> Result<(), Failure> {
    let batch = sample_all_types_batch()?;
    fine("validate 10-row batch", batch.validate())?;
    same("row_count", batch.row_count, 10)?;

    same(
        "row 0 id",
        fine("get_i64", batch.get_i64(0, 0))?,
        Some(i64::MIN),
    )?;
    same(
        "row 0 score null",
        fine("get_f64", batch.get_f64(1, 0))?,
        None,
    )?;
    same(
        "row 0 label empty",
        fine("get_str", batch.get_str(2, 0))?,
        Some(""),
    )?;
    same(
        "row 0 raw empty",
        fine("get_binary", batch.get_binary(3, 0))?,
        Some(&[][..]),
    )?;
    same(
        "row 0 flag true",
        fine("get_bool", batch.get_bool(4, 0))?,
        Some(true),
    )?;

    same(
        "row 8 score",
        fine("get_f64", batch.get_f64(1, 8))?,
        Some(8.125),
    )?;
    same(
        "row 8 label null",
        fine("get_str", batch.get_str(2, 8))?,
        None,
    )?;
    same(
        "row 8 raw null",
        fine("get_binary", batch.get_binary(3, 8))?,
        None,
    )?;
    same(
        "row 8 flag true",
        fine("get_bool", batch.get_bool(4, 8))?,
        Some(true),
    )?;

    same(
        "row 9 id",
        fine("get_i64", batch.get_i64(0, 9))?,
        Some(i64::MAX),
    )?;
    same(
        "row 9 label",
        fine("get_str", batch.get_str(2, 9))?,
        Some("byte1-row9"),
    )?;
    same(
        "row 9 flag null",
        fine("get_bool", batch.get_bool(4, 9))?,
        None,
    )?;

    let sub = fine("slice(3, 6)", batch.slice(3, 6))?;
    same("sliced row_count", sub.row_count, 6)?;
    same("sub[0] id", fine("get_i64", sub.get_i64(0, 0))?, Some(1))?;
    same(
        "sub[0] label",
        fine("get_str", sub.get_str(2, 0))?,
        Some("h\u{e9}llo"),
    )?;
    same(
        "sub[0] raw null",
        fine("get_binary", sub.get_binary(3, 0))?,
        None,
    )?;
    same(
        "sub[4] score null",
        fine("get_f64", sub.get_f64(1, 4))?,
        None,
    )?;
    same(
        "sub[5] flag true",
        fine("get_bool", sub.get_bool(4, 5))?,
        Some(true),
    )
}

fn ab2_empty_batch() -> Result<(), Failure> {
    let fields = vec![
        fine("f0", ColumnField::new("i", ColumnType::Int64, false))?,
        fine("f1", ColumnField::new("f", ColumnType::Float64, true))?,
        fine("f2", ColumnField::new("u", ColumnType::Utf8, true))?,
        fine("f3", ColumnField::new("b", ColumnType::Binary, true))?,
        fine("f4", ColumnField::new("p", ColumnType::Bool, false))?,
    ];
    let empty = fine("empty batch", ArrowBatch::empty(fields))?;
    same("empty row_count", empty.row_count, 0)?;
    let sliced = fine("slice empty", empty.slice(0, 0))?;
    same("empty slice equal", sliced, empty)
}

fn ab3_malformed_offsets() -> Result<(), Failure> {
    let utf8_field = fine("u", ColumnField::new("u", ColumnType::Utf8, true))?;
    let bin_field = fine("b", ColumnField::new("b", ColumnType::Binary, true))?;

    let malformed_cases = [
        ("empty offsets", vec![], Vec::new(), 0usize),
        ("wrong offset count", vec![0, 1], b"a".to_vec(), 2),
        ("negative offset", vec![-1, 1], b"a".to_vec(), 1),
        ("decreasing offsets", vec![0, 3, 2], b"abc".to_vec(), 2),
        ("offset past data", vec![0, 5], b"ab".to_vec(), 1),
        ("invalid utf8 bytes", vec![0, 2], vec![0xff, 0xfe], 1),
    ];

    for (label, offsets, data, row_count) in malformed_cases {
        let batch = ArrowBatch {
            fields: vec![utf8_field.clone()],
            row_count,
            columns: vec![ColumnBuffer::Utf8 { offsets, data }],
            null_bitmaps: vec![None],
        };
        let err = refused(label, batch.validate())?;
        ensure(matches!(err, Refusal::Invalid { .. }), || {
            format!("{label}: refused as {err:?}, not Invalid")
        })?;
    }

    let valid_binary = ArrowBatch {
        fields: vec![bin_field],
        row_count: 1,
        columns: vec![ColumnBuffer::Binary {
            offsets: vec![0, 2],
            data: vec![0xff, 0xfe],
        }],
        null_bitmaps: vec![None],
    };
    fine("non-utf8 bytes allowed in Binary", valid_binary.validate())
}

fn ab4_malformed_bitmaps_and_schema() -> Result<(), Failure> {
    let i_field = fine("i", ColumnField::new("i", ColumnType::Int64, false))?;
    let i_null = fine("in", ColumnField::new("in", ColumnType::Int64, true))?;
    let b_field = fine("b", ColumnField::new("b", ColumnType::Bool, true))?;

    let short_validity = ArrowBatch {
        fields: vec![i_null.clone()],
        row_count: 9,
        columns: vec![ColumnBuffer::Int64(vec![0; 9])],
        null_bitmaps: vec![Some(vec![0xff])],
    };
    let e1 = refused("truncated validity bitmap", short_validity.validate())?;
    ensure(matches!(e1, Refusal::Invalid { .. }), || {
        format!("truncated validity refused as {e1:?}, not Invalid")
    })?;

    let short_bool = ArrowBatch {
        fields: vec![b_field],
        row_count: 9,
        columns: vec![ColumnBuffer::Bool(vec![0xff])],
        null_bitmaps: vec![None],
    };
    let e2 = refused("truncated bool buffer", short_bool.validate())?;
    ensure(matches!(e2, Refusal::Invalid { .. }), || {
        format!("truncated bool refused as {e2:?}, not Invalid")
    })?;

    let non_nullable_null = ArrowBatch {
        fields: vec![i_field.clone()],
        row_count: 2,
        columns: vec![ColumnBuffer::Int64(vec![1, 2])],
        null_bitmaps: vec![Some(vec![0b0000_0001])],
    };
    let e3 = refused("null in non-nullable field", non_nullable_null.validate())?;
    ensure(matches!(e3, Refusal::Invalid { .. }), || {
        format!("non-nullable null refused as {e3:?}, not Invalid")
    })?;

    let type_mismatch = ArrowBatch {
        fields: vec![i_field.clone()],
        row_count: 1,
        columns: vec![ColumnBuffer::Float64(vec![1.0])],
        null_bitmaps: vec![None],
    };
    let e4 = refused("column type mismatch", type_mismatch.validate())?;
    ensure(matches!(e4, Refusal::Invalid { .. }), || {
        format!("type mismatch refused as {e4:?}, not Invalid")
    })?;

    let mismatched_lens = ArrowBatch {
        fields: vec![i_field.clone()],
        row_count: 1,
        columns: vec![ColumnBuffer::Int64(vec![1]), ColumnBuffer::Int64(vec![2])],
        null_bitmaps: vec![None],
    };
    let e5 = refused("mismatched columns len", mismatched_lens.validate())?;
    ensure(matches!(e5, Refusal::Invalid { .. }), || {
        format!("mismatched columns len refused as {e5:?}, not Invalid")
    })?;

    let bad_row_len = ArrowBatch {
        fields: vec![i_null],
        row_count: 3,
        columns: vec![ColumnBuffer::Int64(vec![1, 2])],
        null_bitmaps: vec![None],
    };
    let e6 = refused("column len != row_count", bad_row_len.validate())?;
    ensure(matches!(e6, Refusal::Invalid { .. }), || {
        format!("column len mismatch refused as {e6:?}, not Invalid")
    })?;

    let nul_field = ArrowBatch {
        fields: vec![ColumnField {
            name: "a\0b".into(),
            ty: ColumnType::Int64,
            nullable: false,
        }],
        row_count: 0,
        columns: vec![ColumnBuffer::Int64(Vec::new())],
        null_bitmaps: vec![None],
    };
    let e7 = refused("NUL in field name", nul_field.validate())?;
    ensure(matches!(e7, Refusal::Invalid { .. }), || {
        format!("NUL field name refused as {e7:?}, not Invalid")
    })
}

fn ab5_result_max_bound() -> Result<(), Failure> {
    let field = fine("blob", ColumnField::new("blob", ColumnType::Binary, false))?;
    let len_i32 =
        i32::try_from(RESULT_MAX).map_err(|_| "RESULT_MAX does not fit in i32".to_owned())?;
    let oversized = ArrowBatch {
        fields: vec![field],
        row_count: 1,
        columns: vec![ColumnBuffer::Binary {
            offsets: vec![0, len_i32],
            data: vec![0u8; RESULT_MAX],
        }],
        null_bitmaps: vec![None],
    };
    let err = refused("oversized arrow batch", oversized.validate())?;
    ensure(
        matches!(err, Refusal::TooLarge { limit, .. } if limit == RESULT_MAX),
        || format!("oversized batch refused as {err:?}, not TooLarge {{ limit: {RESULT_MAX} }}"),
    )?;

    let zero_col_ok = ArrowBatch {
        fields: Vec::new(),
        row_count: 10,
        columns: Vec::new(),
        null_bitmaps: Vec::new(),
    };
    fine("zero-column valid row_count", zero_col_ok.validate())?;

    if i64::try_from(usize::MAX).is_err() {
        let zero_col_huge = ArrowBatch {
            fields: Vec::new(),
            row_count: usize::MAX,
            columns: Vec::new(),
            null_bitmaps: Vec::new(),
        };
        let row_err = refused("zero-column row_count > i64::MAX", zero_col_huge.validate())?;
        ensure(matches!(row_err, Refusal::TooLarge { .. }), || {
            format!("zero-column row_count > i64::MAX refused as {row_err:?}, not TooLarge")
        })?;
    }
    Ok(())
}

fn aq1_round_trip_and_max_rows(c: &dyn ColumnarFixture, until: Instant) -> Result<(), Failure> {
    let expected = sample_all_types_batch()?;
    let (sql, params) = fine(
        "prepare_arrow_query",
        c.prepare_arrow_query(&expected, until),
    )?;

    let full = fine("query_arrow full", c.query_arrow(&sql, &params, 100, until))?;
    assert_batches_cell_equal(&full, &expected)?;

    let first_three = fine(
        "query_arrow max_rows=3",
        c.query_arrow(&sql, &params, 3, until),
    )?;
    let want_three = fine("expected.slice(0, 3)", expected.slice(0, 3))?;
    assert_batches_cell_equal(&first_three, &want_three)?;

    let first_nine = fine(
        "query_arrow max_rows=9",
        c.query_arrow(&sql, &params, 9, until),
    )?;
    let want_nine = fine("expected.slice(0, 9)", expected.slice(0, 9))?;
    assert_batches_cell_equal(&first_nine, &want_nine)
}

fn aq2_query_boundary_refusals(c: &dyn ColumnarFixture, until: Instant) -> Result<(), Failure> {
    let empty_sql = refused("empty SQL", c.query_arrow("   ", &[], 10, until))?;
    ensure(matches!(empty_sql, Refusal::Invalid { .. }), || {
        format!("empty SQL refused as {empty_sql:?}, not Invalid")
    })?;

    let huge_sql = "a".repeat(SQL_MAX.saturating_add(1));
    let long_sql = refused("oversized SQL", c.query_arrow(&huge_sql, &[], 10, until))?;
    ensure(matches!(long_sql, Refusal::TooLarge { .. }), || {
        format!("oversized SQL refused as {long_sql:?}, not TooLarge")
    })?;

    let many_params = vec![Value::Integer(1); TX_MAX.saturating_add(1)];
    let too_many = refused(
        "too many params",
        c.query_arrow("SELECT 1", &many_params, 10, until),
    )?;
    ensure(matches!(too_many, Refusal::TooLarge { .. }), || {
        format!("too many params refused as {too_many:?}, not TooLarge")
    })?;

    let zero_rows = refused("max_rows == 0", c.query_arrow("SELECT 1", &[], 0, until))?;
    ensure(matches!(zero_rows, Refusal::Invalid { .. }), || {
        format!("max_rows == 0 refused as {zero_rows:?}, not Invalid")
    })?;

    let expired = Instant::now();
    let timed_out = refused(
        "expired deadline",
        c.query_arrow("SELECT 1", &[], 10, expired),
    )?;
    ensure(matches!(timed_out, Refusal::Timeout), || {
        format!("expired deadline refused as {timed_out:?}, not Timeout")
    })
}

/// Complete pure [`ArrowBatch`] boundary validation & round-trip suite.
pub fn batch_cases() -> Vec<ArrowBatchCase> {
    vec![
        ArrowBatchCase {
            id: "ARROW-BATCH-1",
            says: "all 5 types and multi-byte NULL bitmaps round-trip accurately through builder, getters, and slice",
            check: ab1_all_types_and_slice,
        },
        ArrowBatchCase {
            id: "ARROW-BATCH-2",
            says: "zero-row batches across all 5 types validate and slice cleanly",
            check: ab2_empty_batch,
        },
        ArrowBatchCase {
            id: "ARROW-BATCH-3",
            says: "validate() rejects empty, mismatched, negative, decreasing, out-of-bounds offsets and invalid UTF-8",
            check: ab3_malformed_offsets,
        },
        ArrowBatchCase {
            id: "ARROW-BATCH-4",
            says: "validate() rejects truncated bitmaps, non-nullable nulls, type/length mismatches, and NUL field names",
            check: ab4_malformed_bitmaps_and_schema,
        },
        ArrowBatchCase {
            id: "ARROW-BATCH-5",
            says: "validate() rejects batches whose byte footprint exceeds RESULT_MAX with Refusal::TooLarge",
            check: ab5_result_max_bound,
        },
    ]
}

/// Complete reusable [`ColumnarFixture`] / [`crate::arrow::ColumnarQueries`] conformance suite.
pub fn query_cases() -> Vec<ArrowQueryCase> {
    vec![
        ArrowQueryCase {
            id: "ARROW-QUERY-1",
            says: "query_arrow round-trips all 5 types + NULL bitmaps identically and honors max_rows truncation",
            check: aq1_round_trip_and_max_rows,
        },
        ArrowQueryCase {
            id: "ARROW-QUERY-2",
            says: "query_arrow refuses empty/oversized SQL, oversized params, zero max_rows, and elapsed deadlines",
            check: aq2_query_boundary_refusals,
        },
    ]
}
