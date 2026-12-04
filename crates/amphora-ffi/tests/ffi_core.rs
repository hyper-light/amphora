//! The FFI core's acceptance tests (docs/CONCURRENCY_DESIGN_PT2.md, Item 12.1): S12.1.1 handle
//! safety, S12.1.2 zero-copy Arrow lifetime, S12.1.3 the error matrix, and the row batch, wake
//! batcher and idle-lease criteria.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros,
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        clippy::cast_sign_loss
    )
)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use amphora_api::Refusal;
use amphora_engine::{BudgetFull, CompletionError, LimboError};
use amphora_ffi::arrow_c::{
    Column, DataType, FieldSpec, export_array, export_schema, export_stream,
};
use amphora_ffi::error::kind_of_sqlstate;
use amphora_ffi::handles::{
    Branch, Db, Handle, HandleBudget, HandleKind, HandleTable, Snapshot, Stmt, Txn, View,
};
use amphora_ffi::row_batch::{FfiRowBatch, FfiValue, ValueTag};
use amphora_ffi::wake::WakeBatcher;
use amphora_ffi::{FfiError, FfiErrorKind};

/// Counts the allocations a thread makes while it has counting on.
struct Counting;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static COUNT: Cell<u64> = const { Cell::new(0) };
}

#[expect(
    unsafe_code,
    reason = "a counting allocator proves the row batch reuse allocates nothing"
)]
// SAFETY: every call is passed to `System` unchanged; the thread-local counters are `const`
// initialized `Cell`s, so touching them allocates nothing and can't recurse into the allocator.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: the caller's contract for `alloc`, passed on.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: the caller's contract for `alloc_zeroed`, passed on (the system's zeroed pages,
        // which a large refused value is never copied out of).
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract for `dealloc`, passed on.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: the caller's contract for `realloc`, passed on.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn allocations(work: impl FnOnce()) -> u64 {
    COUNT.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    work();
    COUNTING.with(|on| on.set(false));
    COUNT.with(Cell::get)
}

fn budget(max_handles: u32, idle_lease_ns: Option<u64>) -> HandleBudget {
    HandleBudget {
        max_handles: NonZeroU32::new(max_handles).unwrap(),
        idle_lease_ns: idle_lease_ns.map(|ns| NonZeroU64::new(ns).unwrap()),
    }
}

/// A value that counts itself live, so a leak or a double drop shows in the count.
#[derive(Debug)]
struct Tracked(Arc<AtomicUsize>);

impl Tracked {
    fn new(live: &Arc<AtomicUsize>) -> Self {
        live.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(live))
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn assert_closed<T: std::fmt::Debug>(result: Result<T, FfiError>) {
    let error = result.expect_err("a stale handle was accepted");
    assert_eq!(error.kind, FfiErrorKind::Closed, "{error}");
    assert_eq!(&error.sqlstate, b"08003");
}

/// S12.1.1 for one kind: 16 threads race uses, closes and second closes of every handle. Expect
/// exactly one close per handle to succeed, every other close and every use after a close refused
/// `Closed`, no value leaked or dropped twice, and the old ids still refused after their slots
/// are issued again.
fn hammer<K: HandleKind>() {
    const HANDLES: u32 = 256;
    const THREADS: usize = 16;
    let live = Arc::new(AtomicUsize::new(0));
    let table = HandleTable::<K, Tracked>::new(budget(HANDLES, None));
    let handles: Vec<Handle<K>> = (0..HANDLES)
        .map(|_| table.insert(Tracked::new(&live), 0).unwrap())
        .collect();
    let closed_once = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let (table, handles, closed_once) = (&table, &handles, &closed_once);
            scope.spawn(move || {
                for step in 0..handles.len() {
                    let handle = handles[(step + thread * 7) % handles.len()];
                    match table.with(handle, 1, |value| Arc::strong_count(&value.0)) {
                        Ok(count) => assert!(count >= 1),
                        Err(error) => assert_eq!(error.kind, FfiErrorKind::Closed),
                    }
                    match table.close(handle) {
                        Ok(value) => {
                            closed_once.fetch_add(1, Ordering::SeqCst);
                            drop(value);
                        }
                        Err(error) => assert_eq!(error.kind, FfiErrorKind::Closed),
                    }
                    assert_closed(table.close(handle));
                    assert_closed(table.with(handle, 2, |_| ()));
                }
            });
        }
    });
    assert_eq!(closed_once.load(Ordering::SeqCst), HANDLES as usize);
    assert_eq!(live.load(Ordering::SeqCst), 0, "a closed value leaked");

    let reissued: Vec<Handle<K>> = (0..HANDLES)
        .map(|_| table.insert(Tracked::new(&live), 3).unwrap())
        .collect();
    for (old, new) in handles.iter().zip(&reissued) {
        assert_closed(table.with(*old, 4, |_| ()));
        assert_closed(table.close(*old));
        assert_ne!(old.id(), new.id());
    }
    let reissued_slots: std::collections::BTreeSet<u32> =
        reissued.iter().map(|h| h.id().slot()).collect();
    assert_eq!(
        reissued_slots.len(),
        HANDLES as usize,
        "closed slots are issued again"
    );
    for handle in reissued {
        drop(table.close(handle).unwrap());
    }
    assert_eq!(live.load(Ordering::SeqCst), 0);
}

#[test]
fn s12_1_1_concurrent_use_after_close_and_double_close_are_refused_closed_for_every_kind() {
    hammer::<Db>();
    hammer::<Txn>();
    hammer::<Stmt>();
    hammer::<Branch>();
    hammer::<View>();
    hammer::<Snapshot>();
}

/// 16 threads simultaneously cold-insert into a fresh `HandleTable` from behind a barrier,
/// hammering `bucket_init` across buckets `0..=11`. Every insert succeeds with a unique slot,
/// preserves its exact payload, fills the table to `max_handles`, and releases cleanly on close.
#[test]
fn s12_1_1_sixteen_threads_cold_inserting_exercise_bucket_init_without_races() {
    const THREADS: usize = 16;
    const PER_THREAD: usize = 128;
    const TOTAL: u32 = (THREADS * PER_THREAD) as u32;
    const ROUNDS: usize = 8;

    for round in 0..ROUNDS {
        let live = Arc::new(AtomicUsize::new(0));
        let table = HandleTable::<Stmt, (u64, Tracked)>::new(budget(TOTAL, None));
        let start = std::sync::Barrier::new(THREADS);

        let per_thread: Vec<Vec<(Handle<Stmt>, u64)>> = std::thread::scope(|scope| {
            let mut joins = Vec::with_capacity(THREADS);
            for thread in 0..THREADS {
                let (table, live, start) = (&table, &live, &start);
                joins.push(scope.spawn(move || {
                    let mut owned = Vec::with_capacity(PER_THREAD);
                    start.wait();
                    for seq in 0..PER_THREAD {
                        let tag = ((round as u64) << 32) | ((thread as u64) << 16) | (seq as u64);
                        let handle = table.insert((tag, Tracked::new(live)), seq as u64).unwrap();
                        owned.push((handle, tag));
                    }
                    owned
                }));
            }
            joins.into_iter().map(|j| j.join().unwrap()).collect()
        });

        let full = table
            .insert((u64::MAX, Tracked::new(&live)), 0)
            .unwrap_err();
        assert_eq!(full.kind, FfiErrorKind::MemoryBudget);
        assert_eq!(live.load(Ordering::SeqCst), TOTAL as usize);

        let mut seen_slots = std::collections::BTreeSet::new();
        for group in &per_thread {
            for &(handle, tag) in group {
                assert_eq!(handle.id().generation(), 1);
                assert!(
                    seen_slots.insert(handle.id().slot()),
                    "duplicate slot {} in round {round}",
                    handle.id().slot()
                );
                let got = table.with(handle, 0, |(stored, _)| *stored).unwrap();
                assert_eq!(got, tag);
            }
        }
        assert_eq!(seen_slots.len(), TOTAL as usize);
        assert_eq!(*seen_slots.first().unwrap(), 0);
        assert_eq!(*seen_slots.last().unwrap(), TOTAL - 1);

        std::thread::scope(|scope| {
            for group in per_thread {
                let table = &table;
                scope.spawn(move || {
                    for (handle, tag) in group {
                        let (stored, tracked) = table.close(handle).unwrap();
                        assert_eq!(stored, tag);
                        drop(tracked);
                    }
                });
            }
        });
        assert_eq!(live.load(Ordering::SeqCst), 0);
    }
}

/// S12.1.1: ids of the table's kind that were never issued (the next slot, the last slot an id
/// can name, generation 0) are refused `Closed`.
#[test]
fn s12_1_1_ids_never_issued_are_refused_closed() {
    let table = HandleTable::<Stmt, u8>::new(budget(8, None));
    let issued = table.insert(7, 0).unwrap();
    assert_eq!(table.with(issued, 0, |v| *v).unwrap(), 7);
    let stmt = |raw: u64| Handle::<Stmt>::try_from_raw(raw).unwrap();
    let tag = u64::from(Stmt::TAG) << 60;
    assert_closed(table.with(stmt(issued.id().raw() + 1), 0, |_| ()));
    assert_closed(table.with(stmt(tag | 0x0fff_ffff_ffff_ffff), 0, |_| ()));
    assert_closed(table.close(stmt(tag | u64::from(issued.id().slot()))));
    assert_eq!(issued.id().generation(), 1, "generation 0 is never issued");
    assert_eq!(issued.id().kind_tag(), Stmt::TAG);
}

/// A raw id tagged with another kind (a transaction handle passed as a statement), or with none
/// (the zero id, a forged all-ones id), is refused `InvalidInput` where it is parsed, before it
/// reaches a table; the id tagged with the right kind is accepted.
#[test]
fn ids_of_another_kind_are_refused_invalid_input_when_parsed() {
    let transactions = HandleTable::<Txn, u8>::new(budget(2, None));
    let statements = HandleTable::<Stmt, u8>::new(budget(2, None));
    let txn = transactions.insert(1, 0).unwrap();
    let stmt = statements.insert(2, 0).unwrap();
    for raw in [txn.id().raw(), 0, u64::MAX] {
        let error = Handle::<Stmt>::try_from_raw(raw).unwrap_err();
        assert_eq!(error.kind, FfiErrorKind::InvalidInput, "{raw:#x}");
        assert_eq!(&error.sqlstate, b"22023");
    }
    let parsed = Handle::<Stmt>::try_from_raw(stmt.id().raw()).unwrap();
    assert_eq!(statements.with(parsed, 0, |v| *v).unwrap(), 2);
    let parsed = Handle::<Txn>::try_from_raw(txn.id().raw()).unwrap();
    assert_eq!(transactions.with(parsed, 0, |v| *v).unwrap(), 1);
    let tags = [
        Db::TAG,
        Txn::TAG,
        Stmt::TAG,
        Branch::TAG,
        View::TAG,
        Snapshot::TAG,
    ];
    let distinct: std::collections::BTreeSet<u8> = tags.into_iter().collect();
    assert_eq!(distinct.len(), 6, "every kind has its own tag");
    assert!(tags.iter().all(|tag| (1..=15).contains(tag)));
}

/// A full table refuses the next handle `MemoryBudget` (53200) and takes it once one closes.
#[test]
fn a_full_table_refuses_memory_budget_until_a_handle_closes() {
    let table = HandleTable::<Txn, u32>::new(budget(4, None));
    let open: Vec<_> = (0..4).map(|i| table.insert(i, 0).unwrap()).collect();
    let refused = table.insert(4, 0).unwrap_err();
    assert_eq!(refused.kind, FfiErrorKind::MemoryBudget);
    assert_eq!(&refused.sqlstate, b"53200");
    assert_eq!(table.close(open[1]).unwrap(), 1);
    let again = table.insert(5, 0).unwrap();
    assert_eq!(again.id().slot(), open[1].id().slot());
    assert_eq!(again.id().generation(), open[1].id().generation() + 1);
    assert_eq!(table.with(again, 0, |v| *v).unwrap(), 5);
    assert_closed(table.with(open[1], 0, |_| ()));
}

/// Idle-lease reclamation (§13.1 risk 7): branch and snapshot handles unused for the lease are
/// reclaimed by `reap_expired`, handed back for release, and refused `Closed` after; a handle used
/// within the lease is kept, and a table without a lease reclaims nothing.
#[test]
fn idle_branch_and_snapshot_handles_are_reaped_after_their_lease_and_refused_closed() {
    fn reap<K: HandleKind>() {
        let live = Arc::new(AtomicUsize::new(0));
        let table = HandleTable::<K, Tracked>::new(budget(4, Some(100)));
        let forgotten = table.insert(Tracked::new(&live), 0).unwrap();
        let busy = table.insert(Tracked::new(&live), 0).unwrap();
        table.with(busy, 150, |_| ()).unwrap();

        assert_eq!(
            table.reap_expired(99, |_, _| panic!("reaped before the lease")),
            0
        );

        let mut reclaimed = Vec::new();
        let count = table.reap_expired(200, |handle, value| {
            reclaimed.push(handle);
            drop(value);
        });
        assert_eq!(count, 1);
        assert_eq!(reclaimed, vec![forgotten]);
        assert_eq!(
            live.load(Ordering::SeqCst),
            1,
            "the reaped value was released"
        );
        assert_closed(table.with(forgotten, 201, |_| ()));
        assert_closed(table.close(forgotten));
        table.with(busy, 201, |_| ()).unwrap();

        assert_eq!(table.reap_expired(301, |_, value| drop(value)), 1);
        assert_closed(table.with(busy, 302, |_| ()));
        assert_eq!(live.load(Ordering::SeqCst), 0);
    }
    reap::<Branch>();
    reap::<Snapshot>();

    let unleased = HandleTable::<Db, u8>::new(budget(2, None));
    let db = unleased.insert(1, 0).unwrap();
    assert_eq!(unleased.reap_expired(u64::MAX, |_, _| ()), 0);
    assert_eq!(unleased.with(db, u64::MAX, |v| *v).unwrap(), 1);
}

/// S12.1.2: a million-value column exported while its statement holds it. Expect the array's
/// value buffer to be the column's own allocation (no byte copied), the values readable through
/// the C struct after the statement is closed, and the allocation freed the moment the consumer
/// calls `release`.
#[test]
fn s12_1_2_arrow_export_is_zero_copy_and_outlives_its_closed_statement_until_release() {
    const VALUES: i64 = 1_000_000;
    let values: Arc<[i64]> = (0..VALUES).collect();
    let address = values.as_ptr();
    let watch = Arc::downgrade(&values);
    let statements = HandleTable::<Stmt, Column>::new(budget(1, None));
    let statement = statements.insert(Column::int64(values), 0).unwrap();

    let mut array = statements
        .with(statement, 1, |column| export_array(column))
        .unwrap()
        .unwrap();
    assert_eq!(
        array.buffer(1),
        Some(address.cast()),
        "the export copied the values"
    );
    assert_eq!(
        array.buffer(0),
        Some(std::ptr::null()),
        "no validity: no nulls"
    );
    assert_eq!(
        (array.len(), array.null_count(), array.n_buffers()),
        (VALUES, 0, 2)
    );
    assert_eq!(watch.strong_count(), 2);

    drop(statements.close(statement).unwrap());
    assert_closed(statements.with(statement, 2, |_| ()));
    assert_eq!(watch.strong_count(), 1, "only the array holds the values");

    let read = array.int64_values().unwrap();
    assert_eq!(read.as_ptr(), address);
    assert_eq!(read.len(), VALUES as usize);
    assert!(read.iter().zip(0..VALUES).all(|(read, want)| *read == want));

    array.release();
    assert!(array.is_released());
    assert_eq!(watch.strong_count(), 0, "release left the values allocated");
    assert!(watch.upgrade().is_none());
    assert!(array.int64_values().is_none());
    assert!(array.buffer(1).is_none());

    let schema = export_schema(&FieldSpec::new("id", DataType::Int64, false).unwrap());
    assert_eq!(schema.format(), Some(c"l"));
    assert_eq!(schema.name(), Some(c"id"));
    assert_eq!(schema.flags(), Some(0), "a non-nullable field");
}

/// S12.1.2 across threads: an array exported on one thread is read and released on another (as a
/// Python or Node consumer may). Expect the values intact there and the column freed by that
/// release.
#[test]
fn s12_1_2_an_array_released_on_another_thread_frees_its_column() {
    let values: Arc<[f64]> = Arc::from(vec![0.5, -1.25, 3.0]);
    let watch = Arc::downgrade(&values);
    let array = export_array(&Column::float64(values)).unwrap();
    assert_eq!(
        watch.strong_count(),
        1,
        "the array holds the only reference"
    );
    let read = std::thread::spawn(move || {
        let read = array.float64_values().unwrap().to_vec();
        drop(array);
        read
    })
    .join()
    .unwrap();
    assert_eq!(read, vec![0.5, -1.25, 3.0]);
    assert_eq!(watch.strong_count(), 0);
}

/// S12.1.2 for text through the stream interface: two chunks, then the end. Expect the chunks'
/// offsets and bytes at the columns' own addresses, the schema `u`, and every buffer freed once
/// the arrays and the stream are released, in any order.
#[test]
fn s12_1_2_utf8_stream_exports_each_chunk_zero_copy_then_ends() {
    let offsets: Arc<[i32]> = Arc::from(vec![0, 5, 5, 10]);
    let data: Arc<[u8]> = Arc::from(b"helloworld".to_vec());
    let (offsets_at, data_at) = (offsets.as_ptr(), data.as_ptr());
    let (offsets_watch, data_watch) = (Arc::downgrade(&offsets), Arc::downgrade(&data));
    let first = Column::utf8(offsets, data).unwrap();
    let second = Column::utf8(Arc::from(vec![0]), Arc::from(Vec::new())).unwrap();
    let field = FieldSpec::new("word", DataType::Utf8, false).unwrap();
    let mut stream = export_stream(field, vec![first, second]).unwrap();

    let schema = stream.schema().unwrap();
    assert_eq!(schema.format(), Some(c"u"));
    assert_eq!(schema.name(), Some(c"word"));

    let chunk = stream.next_array().unwrap().unwrap();
    let (read_offsets, read_data) = chunk.var_values().unwrap();
    assert_eq!(read_offsets, &[0, 5, 5, 10]);
    assert_eq!(read_data, b"helloworld");
    assert_eq!(chunk.buffer(1), Some(offsets_at.cast()));
    assert_eq!(chunk.buffer(2), Some(data_at.cast()));
    assert_eq!(chunk.len(), 3);

    let empty = stream.next_array().unwrap().unwrap();
    assert!(empty.is_empty());
    assert!(
        stream.next_array().unwrap().is_none(),
        "the stream ends after its chunks"
    );

    stream.release();
    assert!(stream.is_released());
    let released = stream.next_array().unwrap_err();
    assert_eq!(
        (released.kind, &released.sqlstate),
        (FfiErrorKind::Closed, b"08003")
    );
    assert_eq!(stream.schema().unwrap_err().kind, FfiErrorKind::Closed);
    assert_eq!(
        offsets_watch.strong_count(),
        1,
        "the exported chunk still holds its column"
    );
    drop(chunk);
    assert_eq!(offsets_watch.strong_count(), 0);
    assert_eq!(data_watch.strong_count(), 0);
}

/// Hostile variable-size columns are refused `InvalidInput` before any consumer can index them.
#[test]
fn variable_size_columns_with_bad_offsets_or_text_are_refused() {
    let data: Arc<[u8]> = Arc::from(b"abc".to_vec());
    let cases: [(&[i32], &[u8]); 6] = [
        (&[], b"abc"),
        (&[-1, 2], b"abc"),
        (&[0, 2, 1], b"abc"),
        (&[0, 4], b"abc"),
        (&[4], b"abc"),
        (&[0, 2], b"\xff\xfe"),
    ];
    for (offsets, bytes) in cases {
        let error = Column::utf8(Arc::from(offsets), Arc::from(bytes)).unwrap_err();
        assert_eq!(
            error.kind,
            FfiErrorKind::InvalidInput,
            "{offsets:?} {bytes:?}"
        );
        assert_eq!(&error.sqlstate, b"22023");
    }
    assert!(Column::binary(Arc::from(vec![0, 2]), Arc::from(b"\xff\xfe".to_vec())).is_ok());
    assert!(Column::utf8(Arc::from(vec![1, 3]), data).is_ok());
    let error = export_stream(
        FieldSpec::new("x", DataType::Int64, false).unwrap(),
        vec![Column::float64(Arc::from(vec![1.0]))],
    )
    .unwrap_err();
    assert_eq!(error.kind, FfiErrorKind::InvalidInput);
}

/// One row of a prepared point lookup, as the engine would hand it over.
fn point_row(batch: &mut FfiRowBatch) {
    batch
        .push_row(&[
            FfiValue::Int64(-42),
            FfiValue::Float64(2.5),
            FfiValue::Text("kiln"),
            FfiValue::Blob(&[0, 255, 7]),
            FfiValue::Numeric("-12.3400e-2"),
            FfiValue::Null,
        ])
        .unwrap();
}

fn read_row(batch: &FfiRowBatch, row: usize) -> [FfiValue<'_>; 6] {
    std::array::from_fn(|column| batch.get(row, column).unwrap())
}

/// The row batch round-trips every value kind, and a refilled batch allocates nothing: a prepared
/// point lookup's steady state, reset and refilled and read 1,000 times, makes 0 heap
/// allocations.
#[test]
fn row_batch_round_trips_every_kind_and_reuse_allocates_nothing() {
    let columns = NonZeroU32::new(6).unwrap();
    let mut batch = FfiRowBatch::new(columns, 1 << 16);
    point_row(&mut batch);
    assert_eq!(batch.rows(), 1);
    assert_eq!(
        read_row(&batch, 0),
        [
            FfiValue::Int64(-42),
            FfiValue::Float64(2.5),
            FfiValue::Text("kiln"),
            FfiValue::Blob(&[0, 255, 7]),
            FfiValue::Numeric("-12.3400e-2"),
            FfiValue::Null,
        ]
    );
    assert_eq!(
        batch.tags(),
        &[
            ValueTag::Int64 as u8,
            ValueTag::Float64 as u8,
            ValueTag::Text as u8,
            ValueTag::Blob as u8,
            ValueTag::Numeric as u8,
            ValueTag::Null as u8
        ]
    );
    assert_eq!(batch.ends(), &[8, 16, 20, 23, 34, 34]);
    assert_eq!(&batch.values()[..8], &(-42i64).to_le_bytes());

    let made = allocations(|| {
        for _ in 0..1_000 {
            batch.reset(columns);
            point_row(&mut batch);
            let row = read_row(&batch, 0);
            assert_eq!(row[2], FfiValue::Text("kiln"));
        }
    });
    assert_eq!(made, 0, "a refilled batch allocated");

    let fresh = allocations(|| {
        let mut other = FfiRowBatch::new(columns, 1 << 16);
        point_row(&mut other);
    });
    assert!(fresh > 0, "the counter sees a first fill's allocations");
}

/// A row past the batch's budget is refused `MemoryBudget` and leaves the batch as it was; a row
/// of the wrong width and numeric text that isn't a number are refused `InvalidInput`; a cell
/// outside the rows is refused.
#[test]
fn row_batch_refuses_rows_over_budget_bad_numeric_and_out_of_range_reads() {
    let columns = NonZeroU32::new(2).unwrap();
    let mut batch = FfiRowBatch::new(columns, 20);
    batch
        .push_row(&[FfiValue::Int64(1), FfiValue::Null])
        .unwrap();
    let held = batch.held_bytes();
    assert_eq!(held, 18);
    let refused = batch
        .push_row(&[FfiValue::Null, FfiValue::Text("x")])
        .unwrap_err();
    assert_eq!(refused.kind, FfiErrorKind::MemoryBudget);
    assert_eq!(&refused.sqlstate, b"53200");
    assert_eq!(batch.held_bytes(), held);
    assert_eq!(batch.tags().len(), 2);
    for width in [&[FfiValue::Null][..], &[FfiValue::Null; 3][..]] {
        let error = batch.push_row(width).unwrap_err();
        assert_eq!(error.kind, FfiErrorKind::InvalidInput);
    }
    assert_eq!(batch.rows(), 1);

    let mut numbers = FfiRowBatch::new(NonZeroU32::new(1).unwrap(), 1 << 10);
    for good in [
        "0",
        "-1.5",
        ".5",
        "5.",
        "+1e10",
        "1E-3",
        "NaN",
        "Infinity",
        "+Infinity",
        "-Infinity",
    ] {
        numbers.push_row(&[FfiValue::Numeric(good)]).unwrap();
    }
    for bad in ["", "-", ".", "1e", "1.2.3", "abc", "1 ", "e5", "--1", "nan"] {
        let error = numbers.push_row(&[FfiValue::Numeric(bad)]).unwrap_err();
        assert_eq!(error.kind, FfiErrorKind::InvalidInput, "{bad:?}");
    }

    for (row, column) in [(1, 0), (0, 2), (usize::MAX, usize::MAX)] {
        assert_eq!(
            batch.get(row, column).unwrap_err().kind,
            FfiErrorKind::InvalidInput
        );
    }
}

/// The three-column batch every mid-row refusal test starts from: one row, 25 bytes held.
fn one_row_batch(budget_bytes: usize) -> FfiRowBatch {
    let mut batch = FfiRowBatch::new(NonZeroU32::new(3).unwrap(), budget_bytes);
    batch
        .push_row(&[FfiValue::Int64(7), FfiValue::Text("ab"), FfiValue::Null])
        .unwrap();
    batch
}

/// What `one_row_batch` holds, written out by hand: tags, ends and bytes.
fn assert_holds_only_the_first_row(batch: &FfiRowBatch) {
    assert_eq!(batch.rows(), 1);
    assert_eq!(batch.tags(), &[1, 3, 0]);
    assert_eq!(batch.ends(), &[8, 10, 10]);
    assert_eq!(batch.values(), b"\x07\0\0\0\0\0\0\0ab");
    assert_eq!(batch.held_bytes(), 25);
}

/// The row pushed after a refused one lands in its own row, at columns 0..3.
fn assert_next_row_lands_whole(batch: &mut FfiRowBatch) {
    batch
        .push_row(&[FfiValue::Int64(9), FfiValue::Text("cd"), FfiValue::Null])
        .unwrap();
    assert_eq!(batch.rows(), 2);
    assert_eq!(batch.tags(), &[1, 3, 0, 1, 3, 0]);
    assert_eq!(batch.ends(), &[8, 10, 10, 18, 20, 20]);
    assert_eq!(batch.get(1, 0).unwrap(), FfiValue::Int64(9));
    assert_eq!(batch.get(1, 1).unwrap(), FfiValue::Text("cd"));
    assert_eq!(batch.get(1, 2).unwrap(), FfiValue::Null);
    assert_eq!(batch.tags().len(), batch.rows() * 3);
    assert_eq!(batch.ends().len(), batch.rows() * 3);
}

/// A row whose second cell is over the budget is refused `MemoryBudget` whole: its first cell,
/// which fit, is not kept, the batch holds exactly its one row, and the next row lands at its own
/// columns.
#[test]
fn a_row_refused_mid_row_for_memory_budget_keeps_none_of_its_cells() {
    let mut batch = one_row_batch(50);
    let long = "x".repeat(100);
    let error = batch
        .push_row(&[FfiValue::Int64(8), FfiValue::Text(&long), FfiValue::Null])
        .unwrap_err();
    assert_eq!(
        (error.kind, &error.sqlstate),
        (FfiErrorKind::MemoryBudget, b"53200")
    );
    assert_holds_only_the_first_row(&batch);
    assert_next_row_lands_whole(&mut batch);
}

/// A row whose last cell is numeric text that isn't a number is refused `InvalidInput` whole.
#[test]
fn a_row_refused_mid_row_for_bad_numeric_keeps_none_of_its_cells() {
    let mut batch = one_row_batch(1 << 10);
    let error = batch
        .push_row(&[
            FfiValue::Int64(8),
            FfiValue::Text("ok"),
            FfiValue::Numeric("12abc"),
        ])
        .unwrap_err();
    assert_eq!(
        (error.kind, &error.sqlstate),
        (FfiErrorKind::InvalidInput, b"22023")
    );
    assert_holds_only_the_first_row(&batch);
    assert_next_row_lands_whole(&mut batch);
}

/// A row whose last cell would end past the 4 GiB its 32-bit ends address is refused `TooLarge`
/// whole, naming the end it would have reached (10 + 2 * 2^31 bytes); its 2 GiB cells are never
/// copied. The cells borrow one zeroed allocation the system maps lazily.
#[test]
#[cfg(target_pointer_width = "64")]
fn a_row_refused_mid_row_for_32_bit_ends_keeps_none_of_its_cells() {
    let mut batch = one_row_batch(usize::MAX);
    let big = vec![0u8; 1 << 31];
    let error = batch
        .push_row(&[FfiValue::Blob(&big), FfiValue::Blob(&big), FfiValue::Null])
        .unwrap_err();
    assert_eq!(
        (error.kind, &error.sqlstate),
        (FfiErrorKind::TooLarge, b"54000")
    );
    let attempted = 10u64 + 2 * (1u64 << 31);
    assert!(
        error.message.contains(&attempted.to_string()),
        "{}",
        error.message
    );
    assert_holds_only_the_first_row(&batch);
    assert_next_row_lands_whole(&mut batch);
}

/// The wake batcher: 10,000 completions from 8 threads before the runtime drains wake it exactly
/// once, and the one drain takes all 10,000 ids; the next completion wakes it again. An id
/// completed twice before a drain is drained once; an id outside the capacity is refused.
#[test]
fn ten_thousand_completions_before_a_drain_wake_the_runtime_once_and_drain_together() {
    const IDS: u32 = 10_000;
    const THREADS: u32 = 8;
    let wakes = AtomicUsize::new(0);
    let batcher = WakeBatcher::new(NonZeroU32::new(IDS).unwrap(), || {
        wakes.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let batcher = &batcher;
            scope.spawn(move || {
                for id in (thread..IDS).step_by(THREADS as usize) {
                    batcher.complete(id).unwrap();
                }
            });
        }
    });
    assert_eq!(wakes.load(Ordering::SeqCst), 1);

    let mut drained = Vec::new();
    assert_eq!(batcher.drain(|id| drained.push(id)), IDS as usize);
    assert_eq!(drained, (0..IDS).collect::<Vec<_>>());
    assert_eq!(batcher.drain(|_| panic!("drained twice")), 0);

    batcher.complete(17).unwrap();
    batcher.complete(17).unwrap();
    assert_eq!(wakes.load(Ordering::SeqCst), 2);
    let mut again = Vec::new();
    assert_eq!(batcher.drain(|id| again.push(id)), 1);
    assert_eq!(again, vec![17]);

    let refused = batcher.complete(IDS).unwrap_err();
    assert_eq!(refused.kind, FfiErrorKind::InvalidInput);
    assert_eq!(wakes.load(Ordering::SeqCst), 2);
}

/// What the runtime's loop waits on: set by the wake callback, cleared by the loop before it
/// drains.
struct Woken {
    flag: std::sync::Mutex<bool>,
    ring: std::sync::Condvar,
}

/// Completions racing drains never strand an id. Four producers complete the even ids; the
/// runtime's loop drains only after a wake, and for each even id it takes completes the odd id
/// beside it from inside the drain, a completion landing in a word the drain has already
/// scanned. Expect every id taken exactly once by drains the wake callback alone set off, with no
/// drain after the loop ends: a drain that disarms after its scan instead of before strands the
/// last odd ids, no wake comes, and the loop's wait, bounded only to turn a hang into a failure,
/// fails the test.
#[test]
fn completions_racing_drains_are_each_drained_exactly_once() {
    const IDS: u32 = 4_096;
    const HANG: std::time::Duration = std::time::Duration::from_secs(60);
    let woken = Woken {
        flag: std::sync::Mutex::new(false),
        ring: std::sync::Condvar::new(),
    };
    let wakes = AtomicUsize::new(0);
    let batcher = WakeBatcher::new(NonZeroU32::new(IDS).unwrap(), || {
        wakes.fetch_add(1, Ordering::SeqCst);
        *woken.flag.lock().unwrap() = true;
        woken.ring.notify_one();
    })
    .unwrap();
    let taken: Vec<AtomicUsize> = (0..IDS).map(|_| AtomicUsize::new(0)).collect();
    let runtime = std::thread::scope(|scope| {
        for thread in 0..4u32 {
            let batcher = &batcher;
            scope.spawn(move || {
                for id in (thread * 2..IDS).step_by(8) {
                    batcher.complete(id).unwrap();
                }
            });
        }
        let (batcher, taken, woken) = (&batcher, &taken, &woken);
        scope
            .spawn(move || {
                let mut drained = 0usize;
                while drained < IDS as usize {
                    let flag = woken.flag.lock().unwrap();
                    let (mut flag, waited) = woken
                        .ring
                        .wait_timeout_while(flag, HANG, |woken| !*woken)
                        .unwrap();
                    if waited.timed_out() {
                        return Err(drained);
                    }
                    *flag = false;
                    drop(flag);
                    drained += batcher.drain(|id| {
                        taken[id as usize].fetch_add(1, Ordering::SeqCst);
                        if id % 2 == 0 {
                            batcher.complete(id + 1).unwrap();
                        }
                    });
                }
                Ok(drained)
            })
            .join()
            .unwrap()
    });
    assert_eq!(
        runtime,
        Ok(IDS as usize),
        "ids were stranded without a wake"
    );
    assert!(taken.iter().all(|n| n.load(Ordering::SeqCst) == 1));
    assert!(wakes.load(Ordering::SeqCst) >= 1);
}

/// S12.1.3: what each `Refusal` and `LimboError` must become, written out by hand from
/// errcodes.txt. The matches name every variant, so a new one fails to compile here until it has
/// a row.
fn refusal_row(refusal: &Refusal) -> (FfiErrorKind, &'static [u8; 5]) {
    use FfiErrorKind as K;
    match refusal {
        Refusal::Conflict { .. } => (K::Conflict, b"40001"),
        Refusal::TooLarge { .. } => (K::TooLarge, b"54000"),
        Refusal::Invalid { .. } => (K::InvalidInput, b"22023"),
        Refusal::Full { .. } => (K::StorageFull, b"53400"),
        Refusal::Compacted { .. } => (K::Compacted, b"72000"),
        Refusal::Ahead { .. } => (K::Ahead, b"55000"),
        Refusal::Timeout => (K::Timeout, b"57014"),
        Refusal::Unavailable(_) => (K::Unavailable, b"08006"),
        Refusal::UnknownOutcome => (K::UnknownOutcome, b"08007"),
        Refusal::NotLeader { .. } => (K::NotLeader, b"25006"),
        Refusal::Fenced(_) => (K::Fenced, b"25006"),
        Refusal::Serialization { .. } => (K::Serialization, b"40001"),
    }
}

fn limbo_row(error: &LimboError) -> (FfiErrorKind, &'static [u8; 5]) {
    use FfiErrorKind as K;
    match error {
        LimboError::Corrupt(_) | LimboError::NotADB => (K::Corrupt, b"XX001"),
        LimboError::InternalError(_)
        | LimboError::Page1NotAlloc
        | LimboError::RaiseIgnore
        | LimboError::CacheError(_) => (K::Internal, b"XX000"),
        LimboError::IoBackendUnavailable(_) => (K::Io, b"58000"),
        LimboError::SqlError(_) | LimboError::PlanningError(_) => (K::InvalidStatement, b"42000"),
        LimboError::Postgres { .. } => (K::Constraint, b"23505"),
        LimboError::DatabaseFull => (K::StorageFull, b"53100"),
        LimboError::SequenceExhausted { .. } => (K::TooLarge, b"2200H"),
        LimboError::ParseError(_) | LimboError::LexerError(_) => (K::InvalidStatement, b"42601"),
        LimboError::ConversionError(_) => (K::InvalidInput, b"22000"),
        LimboError::EnvVarError(_)
        | LimboError::InvalidModifier(_)
        | LimboError::InvalidArgument(_)
        | LimboError::InvalidFormatter(_)
        | LimboError::InvalidBlobSize(_) => (K::InvalidInput, b"22023"),
        LimboError::TxError(_) | LimboError::NoSuchTransactionID(_) => {
            (K::TransactionState, b"25000")
        }
        LimboError::CompletionError(_) => (K::Io, b"58030"),
        LimboError::LockingError(_) | LimboError::TableLocked | LimboError::Busy => {
            (K::Busy, b"55P03")
        }
        LimboError::ParseIntError(_) | LimboError::ParseFloatError(_) => {
            (K::InvalidInput, b"22P02")
        }
        LimboError::InvalidDate(_) | LimboError::InvalidTime(_) => (K::InvalidInput, b"22007"),
        LimboError::Constraint(_) => (K::Constraint, b"23505"),
        LimboError::ForeignKeyConstraint(_) => (K::Constraint, b"23503"),
        LimboError::Raise(..) => (K::Raised, b"P0001"),
        LimboError::ExtensionError(_) => (K::Internal, b"38000"),
        LimboError::IntegerOverflow => (K::InvalidInput, b"22003"),
        LimboError::TooBig | LimboError::TransactionPageLimit { .. } => (K::TooLarge, b"54000"),
        LimboError::ReadOnly => (K::ReadOnly, b"25006"),
        LimboError::StatementsInProgress(_) => (K::TransactionState, b"25001"),
        LimboError::Interrupt => (K::Interrupted, b"57014"),
        LimboError::BusySnapshot
        | LimboError::Conflict(_)
        | LimboError::SchemaConflict
        | LimboError::WriteWriteConflict
        | LimboError::RowTaken(_)
        | LimboError::SerializationFailure
        | LimboError::CommitDependencyAborted => (K::Serialization, b"40001"),
        LimboError::SnapshotTooOld => (K::SnapshotTooOld, b"72000"),
        LimboError::SchemaUpdated => (K::SchemaChanged, b"0A000"),
        LimboError::TxTerminated => (K::TransactionState, b"25P02"),
        LimboError::NullValue => (K::InvalidInput, b"22004"),
        LimboError::InvalidColumnType => (K::InvalidInput, b"42804"),
        LimboError::BlobHandleExpired => (K::Closed, b"55000"),
        LimboError::UnsupportedEncoding(_) => (K::Unsupported, b"0A000"),
        LimboError::CheckpointFailed(_) => (K::Io, b"58030"),
        LimboError::OutOfMemory | LimboError::MemoryBudget(_) => (K::MemoryBudget, b"53200"),
    }
}

fn s(text: &str) -> String {
    text.to_owned()
}

#[test]
fn s12_1_3_every_refusal_maps_to_its_kind_and_sqlstate() {
    use FfiErrorKind as K;
    let refusals = vec![
        Refusal::Conflict {
            family: s("jobs"),
            key: b"job/7".to_vec(),
            at: Some(3),
        },
        Refusal::TooLarge {
            what: s("value"),
            size: 9,
            limit: 8,
        },
        Refusal::Invalid {
            what: s("key"),
            why: s("empty"),
        },
        Refusal::Full { limit: 10 },
        Refusal::Compacted {
            asked: 1,
            horizon: 5,
        },
        Refusal::Ahead { asked: 9, head: 5 },
        Refusal::Timeout,
        Refusal::Unavailable(s("no quorum")),
        Refusal::UnknownOutcome,
        Refusal::NotLeader { leader: Some(2) },
        Refusal::Fenced(s("term 4")),
        Refusal::Serialization {
            what: s("read"),
            why: s("changed"),
        },
    ];
    assert_eq!(refusals.len(), 12, "one of each Refusal variant");
    for refusal in refusals {
        let (kind, code) = refusal_row(&refusal);
        let text = refusal.to_string();
        let conflict = matches!(refusal, Refusal::Conflict { .. });
        let error = FfiError::from(refusal);
        assert_eq!((error.kind, &error.sqlstate), (kind, code), "{text}");
        assert_eq!(error.message, text);
        assert_eq!(error.conflict_key.is_some(), conflict);
        if kind == K::UnknownOutcome {
            assert_eq!(kind_of_sqlstate(error.sqlstate), K::UnknownOutcome);
        }
    }
    let conflict = FfiError::from(Refusal::Conflict {
        family: s("jobs"),
        key: b"job/7".to_vec(),
        at: None,
    });
    assert_eq!(conflict.conflict_key.as_deref(), Some(&b"job/7"[..]));
}

#[test]
fn s12_1_3_every_limbo_error_maps_to_its_kind_and_sqlstate() {
    use amphora_engine_parser::ast::ResolveType;
    let lexer = amphora_engine_parser::error::Error::UnrecognizedToken {
        span: miette::SourceSpan::from((0usize, 1usize)),
        token_text: s("~"),
        offset: 0,
    };
    let errors = vec![
        LimboError::Corrupt(s("bad page")),
        LimboError::NotADB,
        LimboError::InternalError(s("x")),
        LimboError::IoBackendUnavailable(s("io_uring")),
        LimboError::SqlError(s("bad alter")),
        LimboError::Postgres {
            sqlstate: "23505",
            message: s("duplicate key"),
        },
        LimboError::DatabaseFull,
        LimboError::SequenceExhausted {
            name: s("s"),
            ascending: true,
        },
        LimboError::ParseError(s("near x")),
        LimboError::from(lexer),
        LimboError::ConversionError(s("x")),
        LimboError::EnvVarError(std::env::VarError::NotPresent),
        LimboError::TxError(s("x")),
        LimboError::CompletionError(CompletionError::ShortWrite),
        LimboError::LockingError(s("x")),
        LimboError::ParseIntError("x".parse::<i64>().unwrap_err()),
        LimboError::ParseFloatError("x".parse::<f64>().unwrap_err()),
        LimboError::InvalidDate(s("x")),
        LimboError::InvalidTime(s("x")),
        LimboError::InvalidModifier(s("x")),
        LimboError::InvalidArgument(s("x")),
        LimboError::InvalidFormatter(s("x")),
        LimboError::Constraint(s("UNIQUE constraint failed: t.a")),
        LimboError::ForeignKeyConstraint(s("FOREIGN KEY constraint failed")),
        LimboError::Raise(ResolveType::Abort, s("nope")),
        LimboError::RaiseIgnore,
        LimboError::ExtensionError(s("x")),
        LimboError::IntegerOverflow,
        LimboError::TooBig,
        LimboError::TransactionPageLimit {
            limit: 1,
            attempted: 2,
        },
        LimboError::TableLocked,
        LimboError::ReadOnly,
        LimboError::Busy,
        LimboError::StatementsInProgress("COMMIT"),
        LimboError::Interrupt,
        LimboError::BusySnapshot,
        LimboError::SnapshotTooOld,
        LimboError::Conflict(s("x")),
        LimboError::SchemaUpdated,
        LimboError::SchemaConflict,
        LimboError::Page1NotAlloc,
        LimboError::TxTerminated,
        LimboError::WriteWriteConflict,
        LimboError::RowTaken(Some(7)),
        LimboError::SerializationFailure,
        LimboError::CommitDependencyAborted,
        LimboError::NoSuchTransactionID(s("9")),
        LimboError::NullValue,
        LimboError::InvalidColumnType,
        LimboError::InvalidBlobSize(8),
        LimboError::BlobHandleExpired,
        LimboError::PlanningError(s("x")),
        LimboError::CheckpointFailed(s("x")),
        LimboError::UnsupportedEncoding(s("UTF-16")),
        LimboError::OutOfMemory,
        LimboError::MemoryBudget(Box::new(BudgetFull {
            what: "versions",
            asked: 1,
            held: 2,
            limit: 2,
        })),
    ];
    // Every variant but `CacheError`, whose payload type the engine keeps crate-private.
    assert_eq!(errors.len(), 56);
    for error in errors {
        let text = error.to_string();
        let (kind, code) = limbo_row(&error);
        let mapped = FfiError::from(error);
        assert_eq!((mapped.kind, &mapped.sqlstate), (kind, code), "{text}");
        assert_eq!(mapped.message, text);
        assert!(mapped.conflict_key.is_none());
    }
}

/// S12.1.3: constraint messages carry their exact SQLSTATE; completion failures split into
/// interrupted, corrupt, unsupported and I/O; the PostgreSQL dialect's own SQLSTATE is kept, with
/// its kind read from it, and a malformed one is refused as internal.
#[test]
fn s12_1_3_constraint_completion_and_postgres_sqlstates_are_exact() {
    let code = |error: LimboError| {
        let mapped = FfiError::from(error);
        (mapped.kind, mapped.sqlstate)
    };
    use FfiErrorKind as K;
    for (message, want) in [
        ("UNIQUE constraint failed: t.a", b"23505"),
        ("NOT NULL constraint failed: t.a", b"23502"),
        ("CHECK constraint failed: a > 0", b"23514"),
        ("FOREIGN KEY constraint failed", b"23503"),
        ("something else", b"23000"),
    ] {
        assert_eq!(
            code(LimboError::Constraint(s(message))),
            (K::Constraint, *want)
        );
    }
    for (completion, want) in [
        (CompletionError::Aborted, (K::Interrupted, *b"57014")),
        (
            CompletionError::SnapshotTooOld,
            (K::SnapshotTooOld, *b"72000"),
        ),
        (
            CompletionError::ChecksumNotEnabled,
            (K::Unsupported, *b"0A000"),
        ),
        (
            CompletionError::DecryptionError { page_idx: 1 },
            (K::Corrupt, *b"XX001"),
        ),
        (
            CompletionError::PageCodecError { page_idx: 1 },
            (K::Corrupt, *b"XX001"),
        ),
        (
            CompletionError::ChecksumMismatch {
                page_id: 1,
                expected: 2,
                actual: 3,
            },
            (K::Corrupt, *b"XX001"),
        ),
        (
            CompletionError::WalFramePageMismatch {
                frame_id: 1,
                expected: 2,
                actual: 3,
            },
            (K::Corrupt, *b"XX001"),
        ),
        (
            CompletionError::PackedRecordCorrupt {
                frame_id: 1,
                page_idx: 2,
            },
            (K::Corrupt, *b"XX001"),
        ),
        (
            CompletionError::IOError(std::io::ErrorKind::Other, "read"),
            (K::Io, *b"58030"),
        ),
        (CompletionError::UringIOError("uring"), (K::Io, *b"58030")),
        (CompletionError::ShortWrite, (K::Io, *b"58030")),
        (
            CompletionError::ShortRead {
                page_idx: 1,
                expected: 2,
                actual: 1,
            },
            (K::Io, *b"58030"),
        ),
        (
            CompletionError::ShortReadWalFrame {
                offset: 0,
                expected: 4096,
                actual: 128,
            },
            (K::Io, *b"58030"),
        ),
    ] {
        assert_eq!(
            code(LimboError::CompletionError(completion)),
            want,
            "{completion}"
        );
    }
    for (sqlstate, kind) in [
        ("40001", K::Serialization),
        ("40P01", K::Serialization),
        ("55P03", K::Busy),
        ("57014", K::Interrupted),
        ("53200", K::MemoryBudget),
        ("53100", K::StorageFull),
        ("54000", K::TooLarge),
        ("25006", K::ReadOnly),
        ("25P02", K::TransactionState),
        ("23502", K::Constraint),
        ("22P02", K::InvalidInput),
        ("42P01", K::InvalidStatement),
        ("0A000", K::Unsupported),
        ("08007", K::UnknownOutcome),
        ("08006", K::Unavailable),
        ("40002", K::Constraint),
        ("57P04", K::Unavailable),
        ("57P05", K::Timeout),
        ("25P03", K::Timeout),
        ("25P04", K::Timeout),
        ("40003", K::UnknownOutcome),
        ("XX001", K::Corrupt),
        ("XX000", K::Internal),
        ("P0001", K::Raised),
        ("72000", K::SnapshotTooOld),
        ("3B001", K::InvalidStatement),
    ] {
        let error = LimboError::Postgres {
            sqlstate,
            message: s("m"),
        };
        assert_eq!(
            code(error),
            (kind, *<&[u8; 5]>::try_from(sqlstate.as_bytes()).unwrap())
        );
    }
    for malformed in [
        "",
        "4000",
        "400011",
        "40o01",
        "4000\u{e9}",
        "00000",
        "01000",
        "01P01",
        "02000",
    ] {
        let error = LimboError::Postgres {
            sqlstate: malformed,
            message: s("m"),
        };
        assert_eq!(code(error), (K::Internal, *b"XX000"), "{malformed:?}");
    }
}
