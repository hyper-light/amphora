//! Nullable columns and record batches through the Arrow C Data and C Stream interfaces
//! (docs/CONCURRENCY_DESIGN_PT2.md, Item 12.1, S12.1.2): a struct root (`+s`) with one child per
//! column, each child over its column's own buffers, validity bitmaps exported as buffer 0, and
//! every buffer freed once the consumer releases what it was handed. Engine-free, so it also runs
//! under Miri.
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

use std::sync::Arc;

use amphora_ffi::FfiErrorKind;
use amphora_ffi::arrow_c::{
    Column, DataType, FieldSpec, RecordBatch, export_array, export_record_batch,
    export_record_batch_stream, export_schema, export_stream,
};

/// `ARROW_FLAG_NULLABLE`, from the C Data Interface specification.
const NULLABLE: i64 = 2;

fn field(name: &str, data_type: DataType, nullable: bool) -> FieldSpec {
    FieldSpec::new(name, data_type, nullable).unwrap()
}

/// id (Int64, not null), name (Utf8, nullable), score (Float64, nullable).
fn people() -> Arc<[FieldSpec]> {
    Arc::from(vec![
        field("id", DataType::Int64, false),
        field("name", DataType::Utf8, true),
        field("score", DataType::Float64, true),
    ])
}

/// A nullable Int64 column [10, null, 30, null, 50]: bitmap 0b0001_0101. Expect the array's
/// buffer 0 to be the bitmap's own bytes, null_count 2, the values and bitmap readable after the
/// column is dropped, the schema flagged nullable, and both freed by `release`.
#[test]
fn a_nullable_column_exports_its_bitmap_zero_copy_with_its_null_count() {
    let values: Arc<[i64]> = Arc::from(vec![10i64, 0, 30, 0, 50]);
    let bitmap: Arc<[u8]> = Arc::from(vec![0b0001_0101u8]);
    let (values_watch, bitmap_watch) = (Arc::downgrade(&values), Arc::downgrade(&bitmap));
    let bitmap_at = bitmap.as_ptr();
    let column = Column::int64(values).with_validity(bitmap).unwrap();
    assert_eq!(column.null_count(), 2);

    let mut array = export_array(&column).unwrap();
    drop(column);
    assert_eq!(
        (array.len(), array.null_count(), array.n_buffers()),
        (5, 2, 2)
    );
    assert_eq!(
        array.buffer(0),
        Some(bitmap_at.cast()),
        "the bitmap was copied"
    );
    assert_eq!(array.validity(), Some(&[0b0001_0101u8][..]));
    assert_eq!(array.int64_values(), Some(&[10i64, 0, 30, 0, 50][..]));

    let schema = export_schema(&field("n", DataType::Int64, true));
    assert_eq!(schema.flags(), Some(NULLABLE));

    array.release();
    assert_eq!(values_watch.strong_count(), 0);
    assert_eq!(bitmap_watch.strong_count(), 0);
    assert!(array.validity().is_none());
}

/// A bitmap whose bits are all set for the column's values names no null: buffer 0 stays null and
/// null_count 0, and bits past the last value are not counted. A bitmap too short for its column
/// is refused `InvalidInput`.
#[test]
fn a_bitmap_without_nulls_exports_no_validity_and_a_short_one_is_refused() {
    let column = Column::float64(Arc::from(vec![1.0, 2.0, 3.0]))
        .with_validity(Arc::from(vec![0b0000_0111u8]))
        .unwrap();
    assert_eq!(column.null_count(), 0);
    let array = export_array(&column).unwrap();
    assert_eq!(array.buffer(0), Some(std::ptr::null()));
    assert_eq!(array.null_count(), 0);
    assert!(array.validity().is_none());

    let nine = Column::int64(Arc::from(vec![0i64; 9]));
    let error = nine
        .clone()
        .with_validity(Arc::from(vec![0xffu8]))
        .unwrap_err();
    assert_eq!(
        (error.kind, &error.sqlstate),
        (FfiErrorKind::InvalidInput, b"22023")
    );
    let nine = nine.with_validity(Arc::from(vec![0xffu8, 0b10])).unwrap();
    assert_eq!(
        nine.null_count(),
        1,
        "bit 8 is clear; bits 9.. are past the values"
    );
}

/// An all-valid bitmap attached with `with_validity` is dropped immediately rather than held alive
/// on the `Column` or in an exported array's private data.
#[test]
fn an_all_valid_bitmap_is_dropped_immediately_on_attach() {
    let bitmap: Arc<[u8]> = Arc::from(vec![0b0000_0111u8]);
    let watch = Arc::downgrade(&bitmap);
    let column = Column::float64(Arc::from(vec![1.0, 2.0, 3.0]))
        .with_validity(bitmap)
        .unwrap();
    assert_eq!(
        watch.strong_count(),
        0,
        "all-valid bitmap was kept alive on the Column"
    );
    let array = export_array(&column).unwrap();
    assert_eq!(array.buffer(0), Some(std::ptr::null()));
    assert_eq!(array.null_count(), 0);
    assert_eq!(
        watch.strong_count(),
        0,
        "all-valid bitmap was kept alive in ArrayPrivate"
    );

    let empty_bitmap: Arc<[u8]> = Arc::from(Vec::new());
    let empty_watch = Arc::downgrade(&empty_bitmap);
    let empty_col = Column::int64(Arc::from(Vec::new()))
        .with_validity(empty_bitmap)
        .unwrap();
    assert_eq!(empty_col.null_count(), 0);
    assert_eq!(
        empty_watch.strong_count(),
        0,
        "empty all-valid bitmap was kept alive on an empty Column"
    );
    drop(array);
}

/// A record batch of three columns, two of them holding nulls, as a schema and array pair. Expect
/// a struct root (`+s`, three children, one null validity buffer), each child schema with its
/// name, format and nullable flag, each child array over its column's own buffers, and every
/// buffer freed once both are released (array first, then schema).
#[test]
fn a_record_batch_exports_a_struct_root_with_one_zero_copy_child_per_column() {
    let ids: Arc<[i64]> = Arc::from(vec![1i64, 2, 3]);
    let offsets: Arc<[i32]> = Arc::from(vec![0, 3, 3, 6]);
    let bytes: Arc<[u8]> = Arc::from(b"annbob".to_vec());
    let names_valid: Arc<[u8]> = Arc::from(vec![0b101u8]);
    let scores: Arc<[f64]> = Arc::from(vec![0.5, 1.5, 2.5]);
    let (ids_watch, bytes_watch, valid_watch, scores_watch) = (
        Arc::downgrade(&ids),
        Arc::downgrade(&bytes),
        Arc::downgrade(&names_valid),
        Arc::downgrade(&scores),
    );
    let (ids_at, bytes_at, valid_at) = (ids.as_ptr(), bytes.as_ptr(), names_valid.as_ptr());
    let batch = RecordBatch::new(
        people(),
        vec![
            Column::int64(ids),
            Column::utf8(offsets, bytes)
                .unwrap()
                .with_validity(names_valid)
                .unwrap(),
            Column::float64(scores),
        ],
    )
    .unwrap();
    assert_eq!(batch.rows(), 3);

    let (mut schema, mut array) = export_record_batch(&batch).unwrap();
    drop(batch);
    assert_eq!(schema.format(), Some(c"+s"));
    assert_eq!(schema.n_children(), 3);
    let want = [
        (c"id", c"l", 0),
        (c"name", c"u", NULLABLE),
        (c"score", c"g", NULLABLE),
    ];
    for (index, (name, format, flags)) in want.into_iter().enumerate() {
        let child = schema.child(index).unwrap();
        assert_eq!(
            (child.name(), child.format(), child.flags()),
            (Some(name), Some(format), Some(flags))
        );
    }
    assert!(schema.child(3).is_none());

    assert_eq!((array.len(), array.null_count()), (3, 0));
    assert_eq!((array.n_buffers(), array.n_children()), (1, 3));
    assert_eq!(array.buffer(0), Some(std::ptr::null()));
    let id = array.child(0).unwrap();
    assert_eq!(id.buffer(1), Some(ids_at.cast()));
    assert_eq!(id.int64_values(), Some(&[1i64, 2, 3][..]));
    let name = array.child(1).unwrap();
    assert_eq!(name.null_count(), 1);
    assert_eq!(name.buffer(0), Some(valid_at.cast()));
    assert_eq!(name.buffer(2), Some(bytes_at.cast()));
    assert_eq!(name.var_values(), Some((&[0, 3, 3, 6][..], &b"annbob"[..])));
    assert_eq!(
        array.child(2).unwrap().float64_values(),
        Some(&[0.5, 1.5, 2.5][..])
    );
    assert!(array.child(3).is_none());
    assert!(
        array.int64_values().is_none(),
        "a struct array has no values of its own"
    );

    array.release();
    for (what, watch) in [
        ("ids", ids_watch.strong_count()),
        ("bytes", bytes_watch.strong_count()),
        ("bitmap", valid_watch.strong_count()),
        ("scores", scores_watch.strong_count()),
    ] {
        assert_eq!(
            watch, 0,
            "releasing the struct array left the {what} allocated"
        );
    }
    assert!(array.child(0).is_none());
    schema.release();
    assert!(schema.is_released() && schema.child(0).is_none());
}

/// A record batch is refused `InvalidInput` when its columns differ in length, when it has not one
/// column per field, when a column isn't of its field's type, and when a column holds nulls its
/// field doesn't allow.
#[test]
fn record_batches_that_break_their_schema_are_refused() {
    let ints = |values: &[i64]| Column::int64(Arc::from(values));
    let names = Column::utf8(Arc::from(vec![0, 1, 2]), Arc::from(b"ab".to_vec())).unwrap();
    let scores = Column::float64(Arc::from(vec![1.0, 2.0]));
    let cases = [
        vec![ints(&[1, 2, 3]), names.clone(), scores.clone()],
        vec![ints(&[1, 2]), names.clone()],
        vec![ints(&[1, 2]), names.clone(), ints(&[1, 2])],
        vec![
            ints(&[1, 2])
                .with_validity(Arc::from(vec![0b01u8]))
                .unwrap(),
            names.clone(),
            scores.clone(),
        ],
    ];
    for (index, columns) in cases.into_iter().enumerate() {
        let error = RecordBatch::new(people(), columns).unwrap_err();
        assert_eq!(error.kind, FfiErrorKind::InvalidInput, "case {index}");
    }
    let nullable_with_nulls = vec![
        ints(&[1, 2]),
        names,
        scores.with_validity(Arc::from(vec![0b10u8])).unwrap(),
    ];
    assert!(RecordBatch::new(people(), nullable_with_nulls).is_ok());
    let error = export_stream(
        field("n", DataType::Int64, false),
        vec![ints(&[1]).with_validity(Arc::from(vec![0u8])).unwrap()],
    )
    .unwrap_err();
    assert_eq!(
        error.kind,
        FfiErrorKind::InvalidInput,
        "a null in a non-nullable stream"
    );
}

/// A record batch stream of two batches: its schema is the struct root, `get_next` hands each
/// batch's struct array then the end, a batch under another schema is refused `InvalidInput` when
/// the stream is made, and every buffer is freed once the arrays and the stream are released.
#[test]
fn a_record_batch_stream_hands_out_struct_arrays_then_ends() {
    let schema = people();
    let first_ids: Arc<[i64]> = Arc::from(vec![1i64, 2]);
    let second_scores: Arc<[f64]> = Arc::from(vec![2.5]);
    let (ids_watch, scores_watch) = (Arc::downgrade(&first_ids), Arc::downgrade(&second_scores));
    let batch = |ids: Arc<[i64]>, scores: Arc<[f64]>| {
        let offsets: Arc<[i32]> = (0..=ids.len()).map(|_| 0).collect();
        RecordBatch::new(
            Arc::clone(&schema),
            vec![
                Column::int64(ids),
                Column::utf8(offsets, Arc::from(Vec::new())).unwrap(),
                Column::float64(scores),
            ],
        )
        .unwrap()
    };
    let first = batch(first_ids, Arc::from(vec![0.5, 1.5]));
    let second = batch(Arc::from(vec![3i64]), second_scores);

    let other: Arc<[FieldSpec]> = Arc::from(vec![field("id", DataType::Int64, false)]);
    let stray = RecordBatch::new(other, vec![Column::int64(Arc::from(vec![9i64]))]).unwrap();
    let error =
        export_record_batch_stream(Arc::clone(&schema), vec![first.clone(), stray]).unwrap_err();
    assert_eq!(error.kind, FfiErrorKind::InvalidInput);

    let mut stream = export_record_batch_stream(Arc::clone(&schema), vec![first, second]).unwrap();
    let root = stream.schema().unwrap();
    assert_eq!(root.format(), Some(c"+s"));
    assert_eq!(root.n_children(), 3);
    assert_eq!(root.child(1).unwrap().flags(), Some(NULLABLE));

    let mut one = stream.next_array().unwrap().unwrap();
    assert_eq!((one.len(), one.n_children()), (2, 3));
    assert_eq!(one.child(0).unwrap().int64_values(), Some(&[1i64, 2][..]));
    let two = stream.next_array().unwrap().unwrap();
    assert_eq!(two.len(), 1);
    assert_eq!(two.child(2).unwrap().float64_values(), Some(&[2.5][..]));
    assert!(stream.next_array().unwrap().is_none());

    stream.release();
    assert_eq!(stream.next_array().unwrap_err().kind, FfiErrorKind::Closed);
    assert_eq!(
        ids_watch.strong_count(),
        1,
        "the first array still holds its ids"
    );
    one.release();
    assert_eq!(ids_watch.strong_count(), 0);
    assert_eq!(
        scores_watch.strong_count(),
        1,
        "the second array still holds its scores"
    );
    drop(two);
    assert_eq!(scores_watch.strong_count(), 0);
    drop(root);
}
