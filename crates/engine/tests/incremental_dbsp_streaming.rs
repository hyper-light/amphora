use amphora_engine::dbsp::{
    decode_values, encode_borrowed_record_into, hash_borrowed_record, BorrowedVal, DbspEngine,
    FilterPredicate, Hash128, HashableRow, OrderDir, OrderKey, ProjectExpr, ProjectOp, StepOutcome,
    StreamAgg, StreamPlanBuilder, TableId, ViewStatus, ZSetDeltaSlab, DBSP_CIRCUIT_VERSION,
};
use amphora_engine::storage::versioned::commit_envelope::{
    EnvelopeOp, EnvelopeSlabPool, EnvelopeSlice,
};
use amphora_engine::storage::versioned::resolver::{BatchVisibility, CommitBatchHeader};
use amphora_engine::{
    ConnectOpts, Database, DatabaseOpts, LimboError, OpenOptions, PlatformIO, SqliteDialect, Value,
};
use rand::Rng;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

thread_local! {
    static THREAD_ALLOCS: Cell<usize> = const { Cell::new(0) };
}

struct ThreadCountingAlloc;

unsafe impl GlobalAlloc for ThreadCountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = THREAD_ALLOCS.try_with(|c| c.set(c.get().saturating_add(1)));
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let _ = THREAD_ALLOCS.try_with(|c| c.set(c.get().saturating_add(1)));
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = THREAD_ALLOCS.try_with(|c| c.set(c.get().saturating_add(1)));
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: ThreadCountingAlloc = ThreadCountingAlloc;

fn measure_allocs<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = THREAD_ALLOCS.with(Cell::get);
    let out = f();
    let after = THREAD_ALLOCS.with(Cell::get);
    (out, after.saturating_sub(before))
}

fn encode_val_row(vals: &[Value]) -> Vec<u8> {
    let borrowed: Vec<BorrowedVal<'_>> = vals.iter().map(BorrowedVal::from_value).collect();
    let mut buf = Vec::new();
    encode_borrowed_record_into(&borrowed, &mut buf).unwrap();
    buf
}

fn canonicalize_multiset(rows: BTreeMap<Vec<u8>, i64>) -> Vec<(Vec<u8>, i64)> {
    rows.into_iter().filter(|(_, w)| *w != 0).collect()
}

fn push_oracle_row(map: &mut BTreeMap<Vec<u8>, i64>, row: Vec<u8>, weight: i64) {
    let next = map.get(&row).copied().unwrap_or(0) + weight;
    if next == 0 {
        map.remove(&row);
    } else {
        map.insert(row, next);
    }
}

fn recompute_page_checksums(db_bytes: &mut [u8], modified_pages: &BTreeSet<usize>) {
    const PAGE_SIZE: usize = 4096;
    const CHECKSUM_SIZE: usize = 8;
    for &page_idx in modified_pages {
        let start = page_idx * PAGE_SIZE;
        let end = start + PAGE_SIZE;
        if end <= db_bytes.len() {
            let page = &mut db_bytes[start..end];
            let sum = twox_hash::XxHash3_64::oneshot(&page[..PAGE_SIZE - CHECKSUM_SIZE]);
            page[PAGE_SIZE - CHECKSUM_SIZE..].copy_from_slice(&sum.to_le_bytes());
        }
    }
}

fn replace_all_same_len(
    bytes: &mut [u8],
    needle: &[u8],
    replacement: &[u8],
) -> (usize, BTreeSet<usize>) {
    assert_eq!(needle.len(), replacement.len());
    const PAGE_SIZE: usize = 4096;
    let mut count = 0usize;
    let mut modified_pages = BTreeSet::new();
    let mut pos = 0usize;
    while pos + needle.len() <= bytes.len() {
        if &bytes[pos..pos + needle.len()] == needle {
            bytes[pos..pos + needle.len()].copy_from_slice(replacement);
            count += 1;
            let first_page = pos / PAGE_SIZE;
            let last_page = (pos + needle.len() - 1) / PAGE_SIZE;
            for p in first_page..=last_page {
                modified_pages.insert(p);
            }
            pos += needle.len();
        } else {
            pos += 1;
        }
    }
    (count, modified_pages)
}

#[test]
fn zero_alloc_hash_and_slab_reuse() {
    let blob_data = [0xDEu8, 0xAD, 0xBE, 0xEF, 0x00, 0x42];
    let borrowed_row = [
        BorrowedVal::Integer(42),
        BorrowedVal::from_f64(-0.0),
        BorrowedVal::Text("amphora-dbsp-stream"),
        BorrowedVal::Blob(&blob_data),
        BorrowedVal::Null,
    ];
    let borrowed_row_pos_zero = [
        BorrowedVal::Integer(42),
        BorrowedVal::from_f64(0.0),
        BorrowedVal::Text("amphora-dbsp-stream"),
        BorrowedVal::Blob(&blob_data),
        BorrowedVal::Null,
    ];

    let ((h_neg, h_pos), hash_allocs) = measure_allocs(|| {
        let mut a = 0u128;
        let mut b = 0u128;
        for _ in 0..1_000 {
            a = hash_borrowed_record(&borrowed_row);
            b = hash_borrowed_record(&borrowed_row_pos_zero);
        }
        (a, b)
    });
    assert_eq!(
        hash_allocs, 0,
        "hash_borrowed_record must perform 0 heap allocations"
    );
    assert_eq!(h_neg, h_pos, "-0.0 and +0.0 must hash identically");
    assert_ne!(h_neg, 0);

    // Distinct type tags and length framing prevent cross-field collisions.
    assert_ne!(
        hash_borrowed_record(&[BorrowedVal::Text("a"), BorrowedVal::Text("bc")]),
        hash_borrowed_record(&[BorrowedVal::Text("ab"), BorrowedVal::Text("c")]),
    );
    assert_ne!(
        hash_borrowed_record(&[BorrowedVal::Null]),
        hash_borrowed_record(&[BorrowedVal::Text("")]),
    );
    assert_ne!(
        hash_borrowed_record(&[BorrowedVal::Text("")]),
        hash_borrowed_record(&[BorrowedVal::Blob(&[])]),
    );

    // Hash128::hash_values, hash_str, and hash_rowid_and_values must also do 0 heap allocations.
    let owned_vals = vec![
        Value::from_i64(7),
        Value::from_f64(3.25),
        Value::build_text("alpha"),
        Value::from_slice(&blob_data).unwrap(),
        Value::Null,
    ];
    let ((hv, hs, hr), api_allocs) = measure_allocs(|| {
        let mut hv = Hash128::new(0, 0);
        let mut hs = Hash128::new(0, 0);
        let mut hr = Hash128::new(0, 0);
        for _ in 0..500 {
            hv = Hash128::hash_values(&owned_vals);
            hs = Hash128::hash_str("group_key_42");
            hr = Hash128::hash_rowid_and_values(99, &owned_vals);
        }
        (hv, hs, hr)
    });
    assert_eq!(
        api_allocs, 0,
        "Hash128 streaming APIs must perform 0 heap allocations"
    );
    assert_eq!(
        hr,
        HashableRow::new(99, owned_vals).cached_hash(),
        "HashableRow::cached_hash must agree with Hash128::hash_rowid_and_values"
    );
    assert_ne!(hv, hs);

    // Steady-state ZSetDeltaSlab step reuse: warm up once, then 1,000 steps with 0 heap allocations.
    let mut slab = ZSetDeltaSlab::with_capacity(4096, 64);
    let r1 = [BorrowedVal::Integer(1), BorrowedVal::Text("alice")];
    let r2 = [BorrowedVal::Integer(2), BorrowedVal::Text("bob")];
    let r3 = [BorrowedVal::Integer(3), BorrowedVal::Text("carol")];

    // Warm-up step
    slab.push_borrowed_record(&r1, 1).unwrap();
    slab.push_borrowed_record(&r2, 2).unwrap();
    slab.push_borrowed_record(&r1, -1).unwrap();
    slab.push_borrowed_record(&r3, 1).unwrap();
    slab.consolidate().unwrap();
    assert_eq!(slab.len(), 2);

    let (total_entries_seen, steady_allocs) = measure_allocs(|| {
        let mut seen = 0usize;
        for step in 0..1_000i64 {
            slab.clear();
            let a = [BorrowedVal::Integer(step), BorrowedVal::Text("alice")];
            let b = [BorrowedVal::Integer(step + 1), BorrowedVal::Text("bob")];
            let c = [BorrowedVal::Integer(step + 2), BorrowedVal::Text("carol")];
            slab.push_borrowed_record(&a, 1).unwrap();
            slab.push_borrowed_record(&b, 3).unwrap();
            slab.push_borrowed_record(&a, -1).unwrap(); // cancels to 0 -> dropped
            slab.push_borrowed_record(&b, -1).unwrap(); // coalesces to +2
            slab.push_borrowed_record(&c, -1).unwrap();
            slab.consolidate().unwrap();
            assert_eq!(slab.len(), 2);
            for (entry, _bytes) in slab.iter() {
                assert_ne!(entry.weight, 0);
                seen += 1;
            }
        }
        seen
    });
    assert_eq!(total_entries_seen, 2_000);
    assert_eq!(
        steady_allocs, 0,
        "steady-state ZSetDeltaSlab reuse (clear + push + consolidate + iter) must perform 0 heap allocations"
    );
}

#[test]
fn v1_persisted_circuit_migration_refusal_and_v2_roundtrip() {
    assert_eq!(DBSP_CIRCUIT_VERSION, 2);

    let dir = tempfile::tempdir().unwrap();
    let v2_path = dir.path().join("dbsp_v2.db");
    let v1_path = dir.path().join("dbsp_v1_fixture.db");
    let bad_path = dir.path().join("dbsp_bad_fixture.db");

    let io = Arc::new(PlatformIO::new().unwrap());
    let opts =
        OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new().with_views(true));

    // 1. Create a real persisted v2 materialized view database and checkpoint it into the main file.
    {
        let db = Database::open(io.clone(), v2_path.to_str().unwrap(), opts.clone()).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE sales (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER)")
            .unwrap();
        conn.execute(
            "INSERT INTO sales VALUES (1, 'east', 100), (2, 'east', 50), (3, 'west', 200)",
        )
        .unwrap();
        conn.execute(
            "CREATE MATERIALIZED VIEW mv_totals AS SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM sales GROUP BY region",
        )
        .unwrap();

        let mut stmt = conn
            .prepare("SELECT region, total, cnt FROM mv_totals ORDER BY region")
            .unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![
                vec![
                    Value::build_text("east"),
                    Value::from_i64(150),
                    Value::from_i64(2)
                ],
                vec![
                    Value::build_text("west"),
                    Value::from_i64(200),
                    Value::from_i64(1)
                ],
            ]
        );
        drop(stmt);
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();
    }

    // 2. Reopen unmodified v2 persisted DB: succeeds, preserves aggregates, and continues incremental upkeep.
    {
        let db = Database::open(io.clone(), v2_path.to_str().unwrap(), opts.clone()).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("INSERT INTO sales VALUES (4, 'east', 25)")
            .unwrap();
        conn.execute("DELETE FROM sales WHERE id = 2").unwrap();
        let mut stmt = conn
            .prepare("SELECT region, total, cnt FROM mv_totals ORDER BY region")
            .unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![
                vec![
                    Value::build_text("east"),
                    Value::from_i64(125),
                    Value::from_i64(2)
                ],
                vec![
                    Value::build_text("west"),
                    Value::from_i64(200),
                    Value::from_i64(1)
                ],
            ]
        );
        drop(stmt);
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();
    }

    // 3. Construct a real persisted v1 fixture by rewriting __turso_internal_dbsp_state_v2_ -> v1_
    //    and recomputing affected page XXH3-64 checksums so page I/O passes cleanly and schema load runs.
    let v2_bytes = std::fs::read(&v2_path).unwrap();
    let mut v1_bytes = v2_bytes.clone();
    let (replacements, modified_pages) = replace_all_same_len(
        &mut v1_bytes,
        b"__turso_internal_dbsp_state_v2_",
        b"__turso_internal_dbsp_state_v1_",
    );
    assert!(
        replacements >= 2,
        "expected >= 2 v2 DBSP state table occurrences in persisted schema, got {replacements}"
    );
    recompute_page_checksums(&mut v1_bytes, &modified_pages);
    std::fs::write(&v1_path, &v1_bytes).unwrap();

    let v1_res = Database::open(io.clone(), v1_path.to_str().unwrap(), opts.clone());
    match v1_res {
        Err(LimboError::Corrupt(msg)) => {
            assert!(
                msg.contains("mv_totals") && msg.contains('1') && msg.contains('2'),
                "expected Corrupt error naming view and v1->v2 mismatch, got: {msg}"
            );
        }
        Err(other) => panic!("expected typed LimboError::Corrupt on v1 fixture, got: {other:?}"),
        Ok(_) => panic!("v1 persisted materialized view MUST NOT silently open or drop the view"),
    }
    assert_eq!(
        std::fs::read(&v1_path).unwrap(),
        v1_bytes,
        "fail-closed v1 refusal must not mutate the persisted database file"
    );

    // 4. Construct a malformed version fixture (__turso_internal_dbsp_state_vX_) and verify fail-closed refusal.
    let mut bad_bytes = v2_bytes;
    let (bad_replacements, bad_pages) = replace_all_same_len(
        &mut bad_bytes,
        b"__turso_internal_dbsp_state_v2_",
        b"__turso_internal_dbsp_state_vX_",
    );
    assert!(bad_replacements >= 2);
    recompute_page_checksums(&mut bad_bytes, &bad_pages);
    std::fs::write(&bad_path, &bad_bytes).unwrap();

    let bad_res = Database::open(io, bad_path.to_str().unwrap(), opts);
    assert!(
        matches!(bad_res, Err(LimboError::Corrupt(_))),
        "malformed DBSP state table version must fail closed with LimboError::Corrupt"
    );
}

#[test]
fn s10_2_2_commit_envelope_only_ingestion_and_event_bell_push() {
    const TABLE_ITEMS: TableId = 101;
    let mut b = StreamPlanBuilder::new();
    let inp = b.input(TABLE_ITEMS);
    let filt = b
        .filter(
            inp,
            FilterPredicate::GreaterThan {
                column_idx: 1,
                value: Value::from_i64(0),
            },
        )
        .unwrap();
    let agg = b
        .aggregate(filt, vec![0], vec![StreamAgg::CountAll, StreamAgg::Sum(1)])
        .unwrap();
    let plan = b.build(agg).unwrap();

    let mut engine = DbspEngine::new();
    let sub = engine
        .register_view("positive_totals", plan, 1024 * 1024)
        .unwrap();
    assert_eq!(sub.epoch(), 0);
    assert_eq!(engine.view_delta_events(sub.view_id()), Some(0));

    let mut pool = EnvelopeSlabPool::new(64 * 1024, 4).unwrap();

    // 1,000 aborted CommitEnvelope batches + 100 in-flight CommitEnvelope batches must emit 0 deltas.
    for i in 0..1_000u64 {
        let key = i.to_le_bytes();
        let row = encode_val_row(&[Value::from_i64((i % 5) as i64), Value::from_i64(10)]);
        let ops = [EnvelopeOp::Put {
            tree: TABLE_ITEMS,
            key: &key,
            value: &row,
        }];
        let env = pool.encode(i + 1, i, &ops).unwrap();
        let slice = pool.slice(env).unwrap();

        let batch = CommitBatchHeader::new();
        batch.publish_aborted().unwrap();
        let outcome = engine.ingest_commit_envelope(&batch, slice).unwrap();
        assert!(matches!(
            outcome,
            StepOutcome::Ignored(BatchVisibility::Aborted)
        ));

        if i < 100 {
            let inflight = CommitBatchHeader::new();
            let outcome_in = engine.ingest_commit_envelope(&inflight, slice).unwrap();
            assert!(matches!(
                outcome_in,
                StepOutcome::Ignored(BatchVisibility::InFlight)
            ));
        }
        pool.mark_commit_ts(env, 0).unwrap();
        let _ = pool.reclaim_through(u64::MAX);
    }

    assert_eq!(
        sub.epoch(),
        0,
        "aborted and in-flight batches must produce 0 EventBell wakeups"
    );
    assert_eq!(
        engine.view_delta_events(sub.view_id()),
        Some(0),
        "aborted and in-flight batches must produce 0 delta events"
    );
    assert!(
        engine
            .view_materialized_rows(sub.view_id())
            .unwrap()
            .is_empty(),
        "aborted and in-flight batches must leave materialized state empty"
    );

    // Event-driven consumer wakeup over EventBell (0 polling, 0 sleep).
    let sub_bell = sub.bell_arc();
    let woken = Arc::new(AtomicBool::new(false));
    let observed_epoch = Arc::new(AtomicU64::new(0));
    let woken_bg = woken.clone();
    let obs_bg = observed_epoch.clone();
    let waiter = thread::spawn(move || {
        let ep = sub_bell
            .wait_until(0, Instant::now() + Duration::from_secs(5))
            .expect("EventBell must wake parked consumer on committed delta");
        obs_bg.store(ep, Ordering::Release);
        woken_bg.store(true, Ordering::Release);
    });

    // Wait until the waiter thread is genuinely parked on the bell.
    let deadline = Instant::now() + Duration::from_secs(2);
    while sub.bell().waiter_count() == 0 && Instant::now() < deadline {
        thread::yield_now();
    }
    assert!(!woken.load(Ordering::Acquire));

    // Commit batch 1: insert key 1 -> (grp=1, val=50) and key 2 -> (grp=1, val=-5, filtered out).
    let k1 = 1u64.to_le_bytes();
    let k2 = 2u64.to_le_bytes();
    let r1 = encode_val_row(&[Value::from_i64(1), Value::from_i64(50)]);
    let r2 = encode_val_row(&[Value::from_i64(1), Value::from_i64(-5)]);
    let ops1 = [
        EnvelopeOp::Put {
            tree: TABLE_ITEMS,
            key: &k1,
            value: &r1,
        },
        EnvelopeOp::Put {
            tree: TABLE_ITEMS,
            key: &k2,
            value: &r2,
        },
    ];
    let env1 = pool.encode(2001, 1, &ops1).unwrap();
    let slice1 = EnvelopeSlice::decode(pool.slice(env1).unwrap().as_bytes()).unwrap();
    let committed1 = CommitBatchHeader::new();
    committed1.publish_committed(100).unwrap();

    let out1 = engine.ingest_commit_envelope(&committed1, slice1).unwrap();
    assert!(matches!(
        out1,
        StepOutcome::Applied {
            commit_ts: 100,
            views_notified: 1,
            ref view_errors,
        } if view_errors.is_empty()
    ));

    waiter.join().unwrap();
    assert!(woken.load(Ordering::Acquire));
    assert_eq!(observed_epoch.load(Ordering::Acquire), 1);
    assert_eq!(engine.view_delta_events(sub.view_id()), Some(1));
    assert_eq!(
        engine.view_materialized_values(sub.view_id()).unwrap(),
        vec![(
            vec![Value::from_i64(1), Value::from_i64(1), Value::from_i64(50)],
            1
        )]
    );

    // Commit batch 2: update key 1 -> (grp=1, val=80) and remove key 2 -> only key 1's update changes output.
    let r1_updated = encode_val_row(&[Value::from_i64(1), Value::from_i64(80)]);
    let ops2 = [
        EnvelopeOp::Put {
            tree: TABLE_ITEMS,
            key: &k1,
            value: &r1_updated,
        },
        EnvelopeOp::Remove {
            tree: TABLE_ITEMS,
            key: &k2,
        },
    ];
    let env2 = pool.encode(2002, 100, &ops2).unwrap();
    let slice2 = pool.slice(env2).unwrap();
    let committed2 = CommitBatchHeader::new();
    committed2.publish_committed(200).unwrap();
    let out2 = engine.ingest_commit_envelope(&committed2, slice2).unwrap();
    assert!(matches!(
        out2,
        StepOutcome::Applied {
            commit_ts: 200,
            views_notified: 1,
            ref view_errors,
        } if view_errors.is_empty()
    ));
    assert_eq!(sub.epoch(), 2);
    assert_eq!(
        engine.view_materialized_values(sub.view_id()).unwrap(),
        vec![(
            vec![Value::from_i64(1), Value::from_i64(1), Value::from_i64(80)],
            1
        )]
    );

    // Commit batch 3: insert a filtered-out row -> 0 net view delta -> 0 EventBell wakeup!
    let k3 = 3u64.to_le_bytes();
    let r3 = encode_val_row(&[Value::from_i64(2), Value::from_i64(-99)]);
    let ops3 = [EnvelopeOp::Put {
        tree: TABLE_ITEMS,
        key: &k3,
        value: &r3,
    }];
    let env3 = pool.encode(2003, 200, &ops3).unwrap();
    let slice3 = pool.slice(env3).unwrap();
    let committed3 = CommitBatchHeader::new();
    committed3.publish_committed(300).unwrap();
    let out3 = engine.ingest_commit_envelope(&committed3, slice3).unwrap();
    assert!(matches!(
        out3,
        StepOutcome::Applied {
            commit_ts: 300,
            views_notified: 0,
            ref view_errors,
        } if view_errors.is_empty()
    ));
    assert_eq!(
        sub.epoch(),
        2,
        "no-op view batch must not spuriously ring EventBell"
    );
}

#[test]
fn s10_2_3_bounded_view_state_refusal_isolates_siblings() {
    const TABLE_A: TableId = 1;
    const TABLE_B: TableId = 2;

    let mut engine = DbspEngine::new();

    // Offending view: Cartesian inner join on k with tight 8 KiB budget.
    let mut b_cart = StreamPlanBuilder::new();
    let a1 = b_cart.input(TABLE_A);
    let b1 = b_cart.input(TABLE_B);
    let join = b_cart.inner_join(a1, b1, vec![0], vec![0]).unwrap();
    let sub_cart = engine
        .register_view("cartesian_join", b_cart.build(join).unwrap(), 8 * 1024)
        .unwrap();

    // Healthy sibling view: grouped aggregate over TABLE_A with 1 MiB budget.
    let mut b_sib = StreamPlanBuilder::new();
    let a2 = b_sib.input(TABLE_A);
    let agg = b_sib
        .aggregate(a2, vec![0], vec![StreamAgg::CountAll, StreamAgg::Sum(1)])
        .unwrap();
    let sub_sib = engine
        .register_view("sibling_agg", b_sib.build(agg).unwrap(), 1024 * 1024)
        .unwrap();

    // Small initial batch fits comfortably in both views.
    let mut da = ZSetDeltaSlab::new();
    let mut db = ZSetDeltaSlab::new();
    da.push_borrowed_record(&[BorrowedVal::Integer(1), BorrowedVal::Integer(10)], 1)
        .unwrap();
    db.push_borrowed_record(&[BorrowedVal::Integer(1), BorrowedVal::Integer(100)], 1)
        .unwrap();
    da.consolidate().unwrap();
    db.consolidate().unwrap();

    let c1 = CommitBatchHeader::new();
    c1.publish_committed(10).unwrap();
    let out1 = engine
        .step_committed_deltas(&c1, &[(TABLE_A, &da), (TABLE_B, &db)])
        .unwrap();
    assert!(matches!(
        out1,
        StepOutcome::Applied {
            commit_ts: 10,
            views_notified: 2,
            ref view_errors,
        } if view_errors.is_empty()
    ));
    assert_eq!(
        engine.view_status(sub_cart.view_id()),
        Some(ViewStatus::Active)
    );
    assert_eq!(
        engine.view_status(sub_sib.view_id()),
        Some(ViewStatus::Active)
    );
    assert_eq!(sub_cart.epoch(), 1);
    assert_eq!(sub_sib.epoch(), 1);

    // Runaway Cartesian batch: 150 rows in A x 150 rows in B all sharing k = 1 -> 22,500 joined rows >> 8 KiB.
    da.clear();
    db.clear();
    let mut expected_sum = 10i64;
    let mut expected_cnt = 1i64;
    for i in 1..=150i64 {
        da.push_borrowed_record(&[BorrowedVal::Integer(1), BorrowedVal::Integer(i)], 1)
            .unwrap();
        db.push_borrowed_record(&[BorrowedVal::Integer(1), BorrowedVal::Integer(i * 10)], 1)
            .unwrap();
        expected_sum += i;
        expected_cnt += 1;
    }
    da.consolidate().unwrap();
    db.consolidate().unwrap();

    let c2 = CommitBatchHeader::new();
    c2.publish_committed(20).unwrap();
    let out2 = engine
        .step_committed_deltas(&c2, &[(TABLE_A, &da), (TABLE_B, &db)])
        .unwrap();
    match out2 {
        StepOutcome::Applied {
            commit_ts,
            views_notified,
            view_errors,
        } => {
            assert_eq!(commit_ts, 20);
            assert_eq!(views_notified, 1, "only healthy sibling should be notified");
            assert_eq!(view_errors.len(), 1);
            assert_eq!(view_errors[0].0, sub_cart.view_id());
            assert!(
                matches!(view_errors[0].1, LimboError::MemoryBudget(_)),
                "expected typed LimboError::MemoryBudget, got {:?}",
                view_errors[0].1
            );
        }
        other => panic!("expected StepOutcome::Applied, got {other:?}"),
    }

    assert!(matches!(
        engine.view_status(sub_cart.view_id()),
        Some(ViewStatus::BudgetExceeded { .. })
    ));
    assert!(matches!(
        engine.view_materialized_rows(sub_cart.view_id()),
        Err(LimboError::MemoryBudget(_))
    ));
    assert_eq!(
        sub_cart.epoch(),
        1,
        "refused view must not ring EventBell on budget overflow"
    );

    // Sibling view remained 100% healthy and exact!
    assert_eq!(
        engine.view_status(sub_sib.view_id()),
        Some(ViewStatus::Active)
    );
    assert_eq!(sub_sib.epoch(), 2);
    assert_eq!(
        engine.view_materialized_values(sub_sib.view_id()).unwrap(),
        vec![(
            vec![
                Value::from_i64(1),
                Value::from_i64(expected_cnt),
                Value::from_i64(expected_sum),
            ],
            1
        )]
    );

    // 50 subsequent batches keep updating sibling uninterrupted while offending view stays refused.
    for step in 1..=50i64 {
        da.clear();
        da.push_borrowed_record(&[BorrowedVal::Integer(1), BorrowedVal::Integer(step)], 1)
            .unwrap();
        da.consolidate().unwrap();
        expected_sum += step;
        expected_cnt += 1;

        let hdr = CommitBatchHeader::new();
        hdr.publish_committed(20 + step as u64).unwrap();
        let out = engine
            .step_committed_deltas(&hdr, &[(TABLE_A, &da)])
            .unwrap();
        match out {
            StepOutcome::Applied {
                views_notified,
                view_errors,
                ..
            } => {
                assert_eq!(views_notified, 1);
                assert_eq!(view_errors.len(), 1);
                assert!(matches!(view_errors[0].1, LimboError::MemoryBudget(_)));
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
    }
    assert_eq!(sub_sib.epoch(), 52);
    assert_eq!(
        engine.view_materialized_values(sub_sib.view_id()).unwrap(),
        vec![(
            vec![
                Value::from_i64(1),
                Value::from_i64(expected_cnt),
                Value::from_i64(expected_sum),
            ],
            1
        )]
    );
}

// --- Independent Full-Recompute Oracle for S10.2.1 ---

#[derive(Default)]
struct OracleState {
    // users: [uid: Int|Null, region: Text|Null, tier: Int]
    users: BTreeMap<Vec<u8>, i64>,
    // orders: [oid: Int, uid: Int|Null, pid: Int|Null, amount: Int|Null]
    orders: BTreeMap<Vec<u8>, i64>,
    // products: [pid: Int|Null, category: Text, price: Int]
    products: BTreeMap<Vec<u8>, i64>,
    // extra_users: [uid: Int|Null, region: Text|Null]
    extra_users: BTreeMap<Vec<u8>, i64>,
    // seeds: [node: Int|Null]
    seeds: BTreeMap<Vec<u8>, i64>,
    // edges: [from: Int|Null, to: Int|Null]
    edges: BTreeMap<Vec<u8>, i64>,
}

fn decode_oracle(map: &BTreeMap<Vec<u8>, i64>) -> Vec<(Vec<Value>, i64)> {
    map.iter()
        .filter(|(_, &w)| w > 0)
        .map(|(k, &w)| (decode_values(k).unwrap(), w))
        .collect()
}

fn oracle_filter_project(state: &OracleState) -> Vec<(Vec<u8>, i64)> {
    // Filter orders where amount > 20 AND uid IS NOT NULL, Project [uid, amount + 10]
    let mut out = BTreeMap::new();
    for (vals, w) in decode_oracle(&state.orders) {
        let uid_ok = !matches!(vals[1], Value::Null);
        let amt_ok = match vals[3] {
            Value::Numeric(n) => n > amphora_engine::Numeric::Integer(20),
            _ => false,
        };
        if uid_ok && amt_ok {
            let amt_plus_10 = match vals[3] {
                Value::Numeric(amphora_engine::Numeric::Integer(x)) => Value::from_i64(x + 10),
                _ => Value::Null,
            };
            push_oracle_row(&mut out, encode_val_row(&[vals[1].clone(), amt_plus_10]), w);
        }
    }
    canonicalize_multiset(out)
}

fn sql_non_null_eq(a: &Value, b: &Value) -> bool {
    if matches!(a, Value::Null) || matches!(b, Value::Null) {
        return false;
    }
    a == b
}

fn oracle_inner_join_2way(state: &OracleState) -> Vec<(Vec<u8>, i64)> {
    let orders = decode_oracle(&state.orders);
    let users = decode_oracle(&state.users);
    let mut out = BTreeMap::new();
    for (o, ow) in &orders {
        for (u, uw) in &users {
            if sql_non_null_eq(&o[1], &u[0]) {
                let mut combined = o.clone();
                combined.extend(u.iter().cloned());
                push_oracle_row(&mut out, encode_val_row(&combined), ow * uw);
            }
        }
    }
    canonicalize_multiset(out)
}

fn oracle_inner_join_3way(state: &OracleState) -> Vec<(Vec<u8>, i64)> {
    let orders = decode_oracle(&state.orders);
    let users = decode_oracle(&state.users);
    let products = decode_oracle(&state.products);
    let mut users_by_id: BTreeMap<Vec<u8>, Vec<&(Vec<Value>, i64)>> = BTreeMap::new();
    for u in &users {
        if !matches!(u.0[0], Value::Null) {
            users_by_id
                .entry(encode_val_row(&[u.0[0].clone()]))
                .or_default()
                .push(u);
        }
    }
    let mut prods_by_id: BTreeMap<Vec<u8>, Vec<&(Vec<Value>, i64)>> = BTreeMap::new();
    for p in &products {
        if !matches!(p.0[0], Value::Null) {
            prods_by_id
                .entry(encode_val_row(&[p.0[0].clone()]))
                .or_default()
                .push(p);
        }
    }
    let mut out = BTreeMap::new();
    for (o, ow) in &orders {
        if matches!(o[1], Value::Null) || matches!(o[2], Value::Null) {
            continue;
        }
        let uk = encode_val_row(&[o[1].clone()]);
        let pk = encode_val_row(&[o[2].clone()]);
        if let (Some(us), Some(ps)) = (users_by_id.get(&uk), prods_by_id.get(&pk)) {
            for (u, uw) in us {
                for (p, pw) in ps {
                    let mut combined = o.clone();
                    combined.extend(u.iter().cloned());
                    combined.extend(p.iter().cloned());
                    push_oracle_row(&mut out, encode_val_row(&combined), ow * uw * pw);
                }
            }
        }
    }
    canonicalize_multiset(out)
}

fn oracle_left_join(state: &OracleState) -> Vec<(Vec<u8>, i64)> {
    // users LEFT JOIN orders ON users.uid = orders.uid
    let users = decode_oracle(&state.users);
    let orders = decode_oracle(&state.orders);
    let mut out = BTreeMap::new();
    for (u, uw) in &users {
        let mut matched = false;
        for (o, ow) in &orders {
            if sql_non_null_eq(&u[0], &o[1]) {
                matched = true;
                let mut combined = u.clone();
                combined.extend(o.iter().cloned());
                push_oracle_row(&mut out, encode_val_row(&combined), uw * ow);
            }
        }
        if !matched {
            let mut combined = u.clone();
            combined.extend([Value::Null, Value::Null, Value::Null, Value::Null]);
            push_oracle_row(&mut out, encode_val_row(&combined), *uw);
        }
    }
    canonicalize_multiset(out)
}

struct OracleGroupAcc {
    uid: Value,
    cnt_all: i64,
    cnt_col: i64,
    sum_i128: i128,
    sum_cnt: i64,
    min_v: Option<Value>,
    max_v: Option<Value>,
}

fn oracle_agg_grouped(state: &OracleState) -> Vec<(Vec<u8>, i64)> {
    // GROUP BY uid: COUNT(*), COUNT(amount), SUM(amount), MIN(amount), MAX(amount)
    let mut groups: BTreeMap<Vec<u8>, OracleGroupAcc> = BTreeMap::new();
    for (o, w) in decode_oracle(&state.orders) {
        let gkey = encode_val_row(&[o[1].clone()]);
        let entry = groups.entry(gkey).or_insert_with(|| OracleGroupAcc {
            uid: o[1].clone(),
            cnt_all: 0,
            cnt_col: 0,
            sum_i128: 0,
            sum_cnt: 0,
            min_v: None,
            max_v: None,
        });
        entry.cnt_all += w;
        if !matches!(o[3], Value::Null) {
            entry.cnt_col += w;
            if let Value::Numeric(amphora_engine::Numeric::Integer(x)) = o[3] {
                entry.sum_i128 += i128::from(x) * i128::from(w);
                entry.sum_cnt += w;
            }
            entry.min_v = Some(match entry.min_v.take() {
                None => o[3].clone(),
                Some(cur) => {
                    if o[3] < cur {
                        o[3].clone()
                    } else {
                        cur
                    }
                }
            });
            entry.max_v = Some(match entry.max_v.take() {
                None => o[3].clone(),
                Some(cur) => {
                    if o[3] > cur {
                        o[3].clone()
                    } else {
                        cur
                    }
                }
            });
        }
    }
    let mut out = BTreeMap::new();
    for (_, g) in groups {
        let sum_val = if g.sum_cnt == 0 {
            Value::Null
        } else {
            Value::from_i64(g.sum_i128 as i64)
        };
        let row = encode_val_row(&[
            g.uid,
            Value::from_i64(g.cnt_all),
            Value::from_i64(g.cnt_col),
            sum_val,
            g.min_v.unwrap_or(Value::Null),
            g.max_v.unwrap_or(Value::Null),
        ]);
        push_oracle_row(&mut out, row, 1);
    }
    canonicalize_multiset(out)
}

fn oracle_agg_global(state: &OracleState) -> Vec<(Vec<u8>, i64)> {
    let mut cnt_all = 0i64;
    let mut sum_i128 = 0i128;
    let mut sum_cnt = 0i64;
    let mut min_v: Option<Value> = None;
    let mut max_v: Option<Value> = None;
    for (o, w) in decode_oracle(&state.orders) {
        cnt_all += w;
        if !matches!(o[3], Value::Null) {
            if let Value::Numeric(amphora_engine::Numeric::Integer(x)) = o[3] {
                sum_i128 += i128::from(x) * i128::from(w);
                sum_cnt += w;
            }
            min_v = Some(match min_v.take() {
                None => o[3].clone(),
                Some(cur) => {
                    if o[3] < cur {
                        o[3].clone()
                    } else {
                        cur
                    }
                }
            });
            max_v = Some(match max_v.take() {
                None => o[3].clone(),
                Some(cur) => {
                    if o[3] > cur {
                        o[3].clone()
                    } else {
                        cur
                    }
                }
            });
        }
    }
    let sum_val = if sum_cnt == 0 {
        Value::Null
    } else {
        Value::from_i64(sum_i128 as i64)
    };
    vec![(
        encode_val_row(&[
            Value::from_i64(cnt_all),
            sum_val,
            min_v.unwrap_or(Value::Null),
            max_v.unwrap_or(Value::Null),
        ]),
        1,
    )]
}

fn oracle_agg_having(state: &OracleState) -> Vec<(Vec<u8>, i64)> {
    // From oracle_agg_grouped: HAVING cnt_all >= 2 AND sum >= 80
    oracle_agg_grouped(state)
        .into_iter()
        .filter(|(bytes, _)| {
            let vals = decode_values(bytes).unwrap();
            let cnt_ok =
                matches!(vals[1], Value::Numeric(n) if n >= amphora_engine::Numeric::Integer(2));
            let sum_ok =
                matches!(vals[3], Value::Numeric(n) if n >= amphora_engine::Numeric::Integer(80));
            cnt_ok && sum_ok
        })
        .collect()
}

fn oracle_distinct(state: &OracleState) -> Vec<(Vec<u8>, i64)> {
    let mut set = BTreeSet::new();
    for (u, _) in decode_oracle(&state.users) {
        set.insert(encode_val_row(&[u[0].clone(), u[1].clone()]));
    }
    set.into_iter().map(|k| (k, 1)).collect()
}

fn oracle_union(state: &OracleState, distinct: bool) -> Vec<(Vec<u8>, i64)> {
    let mut out = BTreeMap::new();
    for (u, w) in decode_oracle(&state.users) {
        push_oracle_row(&mut out, encode_val_row(&[u[0].clone(), u[1].clone()]), w);
    }
    for (e, w) in decode_oracle(&state.extra_users) {
        push_oracle_row(&mut out, encode_val_row(&[e[0].clone(), e[1].clone()]), w);
    }
    if distinct {
        out.into_iter()
            .filter(|(_, w)| *w > 0)
            .map(|(k, _)| (k, 1))
            .collect()
    } else {
        canonicalize_multiset(out)
    }
}

fn oracle_top_k(state: &OracleState, limit: usize) -> Vec<(Vec<u8>, i64)> {
    // Orders filtered by amount IS NOT NULL, ORDER BY amount DESC, oid ASC LIMIT limit
    let mut items: Vec<(Vec<Value>, Vec<u8>, i64)> = Vec::new();
    for (o, w) in decode_oracle(&state.orders) {
        if !matches!(o[3], Value::Null) {
            let bytes = encode_val_row(&o);
            items.push((o, bytes, w));
        }
    }
    items.sort_by(|a, b| {
        b.0[3]
            .cmp(&a.0[3])
            .then_with(|| a.0[0].cmp(&b.0[0]))
            .then_with(|| a.1.cmp(&b.1))
    });
    let mut out = BTreeMap::new();
    let mut remaining = limit as i64;
    for (_, bytes, w) in items {
        if remaining <= 0 {
            break;
        }
        let take = w.min(remaining);
        push_oracle_row(&mut out, bytes, take);
        remaining -= take;
    }
    canonicalize_multiset(out)
}

fn oracle_reachability(state: &OracleState, max_hops: Option<usize>) -> Vec<(Vec<u8>, i64)> {
    let mut adj: BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>> = BTreeMap::new();
    for (e, _) in decode_oracle(&state.edges) {
        if !matches!(e[0], Value::Null) && !matches!(e[1], Value::Null) {
            let u = encode_val_row(&[e[0].clone()]);
            let v = encode_val_row(&[e[1].clone()]);
            adj.entry(u).or_default().insert(v);
        }
    }
    let mut dist: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    let mut q: VecDeque<(Vec<u8>, usize)> = VecDeque::new();
    for (s, _) in decode_oracle(&state.seeds) {
        if !matches!(s[0], Value::Null) {
            let node = encode_val_row(&[s[0].clone()]);
            if !dist.contains_key(&node) {
                dist.insert(node.clone(), 0);
                q.push_back((node, 0));
            }
        }
    }
    while let Some((u, d)) = q.pop_front() {
        if max_hops.is_some_and(|h| d >= h) {
            continue;
        }
        if let Some(nbrs) = adj.get(&u) {
            for v in nbrs {
                if !dist.contains_key(v) {
                    dist.insert(v.clone(), d + 1);
                    q.push_back((v.clone(), d + 1));
                }
            }
        }
    }
    dist.into_keys().map(|k| (k, 1)).collect()
}

fn oracle_join_agg_having_topk(state: &OracleState, limit: usize) -> Vec<(Vec<u8>, i64)> {
    // (orders INNER JOIN users ON orders.uid = users.uid)
    //   -> GROUP BY region: COUNT(*), SUM(amount)
    //   -> HAVING SUM(amount) >= 50
    //   -> TopK(ORDER BY sum DESC, region ASC LIMIT limit)
    let orders = decode_oracle(&state.orders);
    let users = decode_oracle(&state.users);
    let mut groups: BTreeMap<Vec<u8>, (Value, i64, i128, i64)> = BTreeMap::new();
    for (o, ow) in &orders {
        for (u, uw) in &users {
            if sql_non_null_eq(&o[1], &u[0]) {
                let w = ow * uw;
                let gkey = encode_val_row(&[u[1].clone()]);
                let entry = groups
                    .entry(gkey)
                    .or_insert_with(|| (u[1].clone(), 0, 0, 0));
                entry.1 += w;
                if let Value::Numeric(amphora_engine::Numeric::Integer(x)) = o[3] {
                    entry.2 += i128::from(x) * i128::from(w);
                    entry.3 += w;
                }
            }
        }
    }
    let mut rows: Vec<(Vec<Value>, Vec<u8>)> = Vec::new();
    for (_, (region, cnt, sum_i128, sum_cnt)) in groups {
        if sum_cnt > 0 && sum_i128 >= 50 {
            let vals = vec![
                region,
                Value::from_i64(cnt),
                Value::from_i64(sum_i128 as i64),
            ];
            let bytes = encode_val_row(&vals);
            rows.push((vals, bytes));
        }
    }
    rows.sort_by(|a, b| {
        b.0[2]
            .cmp(&a.0[2])
            .then_with(|| a.0[0].cmp(&b.0[0]))
            .then_with(|| a.1.cmp(&b.1))
    });
    rows.truncate(limit);
    let mut out = BTreeMap::new();
    for (_, bytes) in rows {
        push_oracle_row(&mut out, bytes, 1);
    }
    canonicalize_multiset(out)
}

#[test]
fn s10_2_1_dbsp_vs_full_recompute_differential_oracle() {
    const T_USERS: TableId = 1;
    const T_ORDERS: TableId = 2;
    const T_PRODUCTS: TableId = 3;
    const T_EXTRA_USERS: TableId = 4;
    const T_SEEDS: TableId = 5;
    const T_EDGES: TableId = 6;
    const BUDGET: u64 = 32 * 1024 * 1024;

    let mut engine = DbspEngine::new();

    // View 1: Filter + Project
    let v_filter_project = {
        let mut b = StreamPlanBuilder::new();
        let o = b.input(T_ORDERS);
        let f = b
            .filter(
                o,
                FilterPredicate::And(
                    Box::new(FilterPredicate::IsNotNull { column_idx: 1 }),
                    Box::new(FilterPredicate::GreaterThan {
                        column_idx: 3,
                        value: Value::from_i64(20),
                    }),
                ),
            )
            .unwrap();
        let p = b
            .project(
                f,
                vec![
                    ProjectExpr::col(1),
                    ProjectExpr::from_ops(vec![
                        ProjectOp::Column(3),
                        ProjectOp::Literal(Value::from_i64(10)),
                        ProjectOp::Add,
                    ]),
                ],
            )
            .unwrap();
        engine
            .register_view("v_filter_project", b.build(p).unwrap(), BUDGET)
            .unwrap()
    };

    // View 2: 2-way InnerJoin
    let v_inner_2 = {
        let mut b = StreamPlanBuilder::new();
        let o = b.input(T_ORDERS);
        let u = b.input(T_USERS);
        let j = b.inner_join(o, u, vec![1], vec![0]).unwrap();
        engine
            .register_view("v_inner_2", b.build(j).unwrap(), BUDGET)
            .unwrap()
    };

    // View 3: 3-way InnerJoin
    let v_inner_3 = {
        let mut b = StreamPlanBuilder::new();
        let o = b.input(T_ORDERS);
        let u = b.input(T_USERS);
        let p = b.input(T_PRODUCTS);
        let j1 = b.inner_join(o, u, vec![1], vec![0]).unwrap();
        let j2 = b.inner_join(j1, p, vec![2], vec![0]).unwrap();
        engine
            .register_view("v_inner_3", b.build(j2).unwrap(), BUDGET)
            .unwrap()
    };

    // View 4: LeftJoin
    let v_left = {
        let mut b = StreamPlanBuilder::new();
        let u = b.input(T_USERS);
        let o = b.input(T_ORDERS);
        let lj = b.left_join(u, o, vec![0], vec![1], 4).unwrap();
        engine
            .register_view("v_left", b.build(lj).unwrap(), BUDGET)
            .unwrap()
    };

    // View 5: Grouped Aggregate (COUNT(*), COUNT(col), SUM, MIN, MAX)
    let v_agg_grouped = {
        let mut b = StreamPlanBuilder::new();
        let o = b.input(T_ORDERS);
        let a = b
            .aggregate(
                o,
                vec![1],
                vec![
                    StreamAgg::CountAll,
                    StreamAgg::CountCol(3),
                    StreamAgg::Sum(3),
                    StreamAgg::Min(3),
                    StreamAgg::Max(3),
                ],
            )
            .unwrap();
        engine
            .register_view("v_agg_grouped", b.build(a).unwrap(), BUDGET)
            .unwrap()
    };

    // View 6: Global Ungrouped Aggregate
    let v_agg_global = {
        let mut b = StreamPlanBuilder::new();
        let o = b.input(T_ORDERS);
        let a = b
            .aggregate(
                o,
                vec![],
                vec![
                    StreamAgg::CountAll,
                    StreamAgg::Sum(3),
                    StreamAgg::Min(3),
                    StreamAgg::Max(3),
                ],
            )
            .unwrap();
        engine
            .register_view("v_agg_global", b.build(a).unwrap(), BUDGET)
            .unwrap()
    };

    // View 7: Aggregate + Having
    let v_agg_having = {
        let mut b = StreamPlanBuilder::new();
        let o = b.input(T_ORDERS);
        let a = b
            .aggregate(
                o,
                vec![1],
                vec![
                    StreamAgg::CountAll,
                    StreamAgg::CountCol(3),
                    StreamAgg::Sum(3),
                    StreamAgg::Min(3),
                    StreamAgg::Max(3),
                ],
            )
            .unwrap();
        let h = b
            .having(
                a,
                FilterPredicate::And(
                    Box::new(FilterPredicate::GreaterThanOrEqual {
                        column_idx: 1,
                        value: Value::from_i64(2),
                    }),
                    Box::new(FilterPredicate::GreaterThanOrEqual {
                        column_idx: 3,
                        value: Value::from_i64(80),
                    }),
                ),
            )
            .unwrap();
        engine
            .register_view("v_agg_having", b.build(h).unwrap(), BUDGET)
            .unwrap()
    };

    // View 8: Project + Distinct
    let v_distinct = {
        let mut b = StreamPlanBuilder::new();
        let u = b.input(T_USERS);
        let p = b
            .project(u, vec![ProjectExpr::col(0), ProjectExpr::col(1)])
            .unwrap();
        let d = b.distinct(p).unwrap();
        engine
            .register_view("v_distinct", b.build(d).unwrap(), BUDGET)
            .unwrap()
    };

    // View 9: Union (DISTINCT)
    let v_union_distinct = {
        let mut b = StreamPlanBuilder::new();
        let u = b.input(T_USERS);
        let p = b
            .project(u, vec![ProjectExpr::col(0), ProjectExpr::col(1)])
            .unwrap();
        let e = b.input(T_EXTRA_USERS);
        let un = b.union(p, e, true).unwrap();
        engine
            .register_view("v_union_distinct", b.build(un).unwrap(), BUDGET)
            .unwrap()
    };

    // View 10: Union ALL
    let v_union_all = {
        let mut b = StreamPlanBuilder::new();
        let u = b.input(T_USERS);
        let p = b
            .project(u, vec![ProjectExpr::col(0), ProjectExpr::col(1)])
            .unwrap();
        let e = b.input(T_EXTRA_USERS);
        let un = b.union(p, e, false).unwrap();
        engine
            .register_view("v_union_all", b.build(un).unwrap(), BUDGET)
            .unwrap()
    };

    // View 11: Filter + TopK (LIMIT 7)
    let v_top_k = {
        let mut b = StreamPlanBuilder::new();
        let o = b.input(T_ORDERS);
        let f = b
            .filter(o, FilterPredicate::IsNotNull { column_idx: 3 })
            .unwrap();
        let tk = b
            .top_k(
                f,
                vec![
                    OrderKey {
                        col: 3,
                        dir: OrderDir::Desc,
                    },
                    OrderKey {
                        col: 0,
                        dir: OrderDir::Asc,
                    },
                ],
                7,
            )
            .unwrap();
        engine
            .register_view("v_top_k", b.build(tk).unwrap(), BUDGET)
            .unwrap()
    };

    // View 12: Iterative Reachability (unbounded transitive closure with cycles)
    let v_reach_all = {
        let mut b = StreamPlanBuilder::new();
        let s = b.input(T_SEEDS);
        let e = b.input(T_EDGES);
        let r = b.reachability(s, e, 0, 0, 1, None).unwrap();
        engine
            .register_view("v_reach_all", b.build(r).unwrap(), BUDGET)
            .unwrap()
    };

    // View 13: Iterative Reachability (bounded max_hops = 3 with cycles)
    let v_reach_3 = {
        let mut b = StreamPlanBuilder::new();
        let s = b.input(T_SEEDS);
        let e = b.input(T_EDGES);
        let r = b.reachability(s, e, 0, 0, 1, Some(3)).unwrap();
        engine
            .register_view("v_reach_3", b.build(r).unwrap(), BUDGET)
            .unwrap()
    };

    // View 14: Composed deep pipeline (InnerJoin -> Aggregate -> Having -> TopK)
    let v_composed = {
        let mut b = StreamPlanBuilder::new();
        let o = b.input(T_ORDERS);
        let u = b.input(T_USERS);
        let j = b.inner_join(o, u, vec![1], vec![0]).unwrap();
        // Joined cols: [0:oid, 1:o.uid, 2:pid, 3:amount, 4:u.uid, 5:region, 6:tier]
        let a = b
            .aggregate(j, vec![5], vec![StreamAgg::CountAll, StreamAgg::Sum(3)])
            .unwrap();
        let h = b
            .having(
                a,
                FilterPredicate::GreaterThanOrEqual {
                    column_idx: 2,
                    value: Value::from_i64(50),
                },
            )
            .unwrap();
        let tk = b
            .top_k(
                h,
                vec![
                    OrderKey {
                        col: 2,
                        dir: OrderDir::Desc,
                    },
                    OrderKey {
                        col: 0,
                        dir: OrderDir::Asc,
                    },
                ],
                3,
            )
            .unwrap();
        engine
            .register_view("v_composed", b.build(tk).unwrap(), BUDGET)
            .unwrap()
    };

    let mut oracle = OracleState::default();

    let assert_all_views_exact = |engine: &DbspEngine, oracle: &OracleState, batch_idx: usize| {
        assert_eq!(
            engine
                .view_materialized_rows(v_filter_project.view_id())
                .unwrap(),
            oracle_filter_project(oracle),
            "batch {batch_idx}: v_filter_project diverged"
        );
        assert_eq!(
            engine.view_materialized_rows(v_inner_2.view_id()).unwrap(),
            oracle_inner_join_2way(oracle),
            "batch {batch_idx}: v_inner_2 diverged"
        );
        assert_eq!(
            engine.view_materialized_rows(v_inner_3.view_id()).unwrap(),
            oracle_inner_join_3way(oracle),
            "batch {batch_idx}: v_inner_3 diverged"
        );
        assert_eq!(
            engine.view_materialized_rows(v_left.view_id()).unwrap(),
            oracle_left_join(oracle),
            "batch {batch_idx}: v_left diverged"
        );
        assert_eq!(
            engine
                .view_materialized_rows(v_agg_grouped.view_id())
                .unwrap(),
            oracle_agg_grouped(oracle),
            "batch {batch_idx}: v_agg_grouped diverged"
        );
        assert_eq!(
            engine
                .view_materialized_rows(v_agg_global.view_id())
                .unwrap(),
            oracle_agg_global(oracle),
            "batch {batch_idx}: v_agg_global diverged"
        );
        assert_eq!(
            engine
                .view_materialized_rows(v_agg_having.view_id())
                .unwrap(),
            oracle_agg_having(oracle),
            "batch {batch_idx}: v_agg_having diverged"
        );
        assert_eq!(
            engine.view_materialized_rows(v_distinct.view_id()).unwrap(),
            oracle_distinct(oracle),
            "batch {batch_idx}: v_distinct diverged"
        );
        assert_eq!(
            engine
                .view_materialized_rows(v_union_distinct.view_id())
                .unwrap(),
            oracle_union(oracle, true),
            "batch {batch_idx}: v_union_distinct diverged"
        );
        assert_eq!(
            engine
                .view_materialized_rows(v_union_all.view_id())
                .unwrap(),
            oracle_union(oracle, false),
            "batch {batch_idx}: v_union_all diverged"
        );
        assert_eq!(
            engine.view_materialized_rows(v_top_k.view_id()).unwrap(),
            oracle_top_k(oracle, 7),
            "batch {batch_idx}: v_top_k diverged"
        );
        assert_eq!(
            engine
                .view_materialized_rows(v_reach_all.view_id())
                .unwrap(),
            oracle_reachability(oracle, None),
            "batch {batch_idx}: v_reach_all diverged"
        );
        assert_eq!(
            engine.view_materialized_rows(v_reach_3.view_id()).unwrap(),
            oracle_reachability(oracle, Some(3)),
            "batch {batch_idx}: v_reach_3 diverged"
        );
        assert_eq!(
            engine.view_materialized_rows(v_composed.view_id()).unwrap(),
            oracle_join_agg_having_topk(oracle, 3),
            "batch {batch_idx}: v_composed diverged"
        );
    };

    // Initial empty-state check (including global aggregate empty-table row!).
    assert_all_views_exact(&engine, &oracle, 0);

    let mut rng = ChaCha8Rng::seed_from_u64(0xDB59_1021);
    let regions = ["east", "west", "north", "south", "eu"];
    let categories = ["books", "tools", "games"];

    // Track live row bags per table so deletes & updates pick valid existing rows (maintaining bag invariant >= 0).
    let mut live_users: Vec<Vec<u8>> = Vec::new();
    let mut live_orders: Vec<Vec<u8>> = Vec::new();
    let mut live_products: Vec<Vec<u8>> = Vec::new();
    let mut live_extra: Vec<Vec<u8>> = Vec::new();
    let mut live_seeds: Vec<Vec<u8>> = Vec::new();
    let mut live_edges: Vec<Vec<u8>> = Vec::new();

    let mut d_users = ZSetDeltaSlab::new();
    let mut d_orders = ZSetDeltaSlab::new();
    let mut d_products = ZSetDeltaSlab::new();
    let mut d_extra = ZSetDeltaSlab::new();
    let mut d_seeds = ZSetDeltaSlab::new();
    let mut d_edges = ZSetDeltaSlab::new();

    let mut next_oid = 1i64;
    let mut total_ops = 0usize;

    // 450 batches x ~48 ops/batch = 21,600+ random operations (inserts, updates, deletes, cancellations).
    for batch_idx in 1..=450usize {
        d_users.clear();
        d_orders.clear();
        d_products.clear();
        d_extra.clear();
        d_seeds.clear();
        d_edges.clear();

        let ops_in_batch = rng.random_range(35usize..=65usize);
        for _ in 0..ops_in_batch {
            total_ops += 1;
            let table_pick = rng.random_range(0u8..6u8);
            match table_pick {
                0 => {
                    // users
                    let action = rng.random_range(0u8..10u8);
                    if action < 5 || live_users.is_empty() {
                        let uid = if rng.random_range(0u8..8u8) == 0 {
                            Value::Null
                        } else {
                            Value::from_i64(rng.random_range(1i64..=12i64))
                        };
                        let reg = if rng.random_range(0u8..10u8) == 0 {
                            Value::Null
                        } else {
                            Value::build_text(regions[rng.random_range(0..regions.len())])
                        };
                        let tier = Value::from_i64(rng.random_range(1i64..=3i64));
                        let row = encode_val_row(&[uid, reg, tier]);
                        if action == 4 {
                            // Same-batch cancellation (+1 and -1).
                            d_users.push_raw(&row, 1).unwrap();
                            d_users.push_raw(&row, -1).unwrap();
                        } else {
                            d_users.push_raw(&row, 1).unwrap();
                            push_oracle_row(&mut oracle.users, row.clone(), 1);
                            live_users.push(row);
                        }
                    } else if action < 8 {
                        // Delete existing
                        let idx = rng.random_range(0..live_users.len());
                        let old = live_users.swap_remove(idx);
                        d_users.push_raw(&old, -1).unwrap();
                        push_oracle_row(&mut oracle.users, old, -1);
                    } else {
                        // Update existing (delete + insert)
                        let idx = rng.random_range(0..live_users.len());
                        let old = live_users.swap_remove(idx);
                        d_users.push_raw(&old, -1).unwrap();
                        push_oracle_row(&mut oracle.users, old, -1);
                        let uid = Value::from_i64(rng.random_range(1i64..=12i64));
                        let reg = Value::build_text(regions[rng.random_range(0..regions.len())]);
                        let tier = Value::from_i64(rng.random_range(1i64..=3i64));
                        let new_row = encode_val_row(&[uid, reg, tier]);
                        d_users.push_raw(&new_row, 1).unwrap();
                        push_oracle_row(&mut oracle.users, new_row.clone(), 1);
                        live_users.push(new_row);
                    }
                }
                1 => {
                    // orders
                    let action = rng.random_range(0u8..10u8);
                    if action < 5 || live_orders.is_empty() {
                        let oid = Value::from_i64(next_oid);
                        next_oid += 1;
                        let uid = if rng.random_range(0u8..8u8) == 0 {
                            Value::Null
                        } else {
                            Value::from_i64(rng.random_range(1i64..=12i64))
                        };
                        let pid = if rng.random_range(0u8..8u8) == 0 {
                            Value::Null
                        } else {
                            Value::from_i64(rng.random_range(1i64..=8i64))
                        };
                        let amt = if rng.random_range(0u8..6u8) == 0 {
                            Value::Null
                        } else {
                            Value::from_i64(rng.random_range(-10i64..=120i64))
                        };
                        let row = encode_val_row(&[oid, uid, pid, amt]);
                        if action == 4 {
                            d_orders.push_raw(&row, 1).unwrap();
                            d_orders.push_raw(&row, -1).unwrap();
                        } else {
                            d_orders.push_raw(&row, 1).unwrap();
                            push_oracle_row(&mut oracle.orders, row.clone(), 1);
                            live_orders.push(row);
                        }
                    } else if action < 8 {
                        let idx = rng.random_range(0..live_orders.len());
                        let old = live_orders.swap_remove(idx);
                        d_orders.push_raw(&old, -1).unwrap();
                        push_oracle_row(&mut oracle.orders, old, -1);
                    } else {
                        let idx = rng.random_range(0..live_orders.len());
                        let old = live_orders.swap_remove(idx);
                        let mut vals = decode_values(&old).unwrap();
                        d_orders.push_raw(&old, -1).unwrap();
                        push_oracle_row(&mut oracle.orders, old, -1);
                        vals[3] = if rng.random_range(0u8..5u8) == 0 {
                            Value::Null
                        } else {
                            Value::from_i64(rng.random_range(-5i64..=150i64))
                        };
                        let new_row = encode_val_row(&vals);
                        d_orders.push_raw(&new_row, 1).unwrap();
                        push_oracle_row(&mut oracle.orders, new_row.clone(), 1);
                        live_orders.push(new_row);
                    }
                }
                2 => {
                    // products
                    let action = rng.random_range(0u8..10u8);
                    if action < 6 || live_products.is_empty() {
                        let pid = if rng.random_range(0u8..10u8) == 0 {
                            Value::Null
                        } else {
                            Value::from_i64(rng.random_range(1i64..=8i64))
                        };
                        let cat =
                            Value::build_text(categories[rng.random_range(0..categories.len())]);
                        let price = Value::from_i64(rng.random_range(5i64..=50i64));
                        let row = encode_val_row(&[pid, cat, price]);
                        d_products.push_raw(&row, 1).unwrap();
                        push_oracle_row(&mut oracle.products, row.clone(), 1);
                        live_products.push(row);
                    } else {
                        let idx = rng.random_range(0..live_products.len());
                        let old = live_products.swap_remove(idx);
                        d_products.push_raw(&old, -1).unwrap();
                        push_oracle_row(&mut oracle.products, old, -1);
                    }
                }
                3 => {
                    // extra_users
                    let action = rng.random_range(0u8..10u8);
                    if action < 6 || live_extra.is_empty() {
                        let uid = if rng.random_range(0u8..8u8) == 0 {
                            Value::Null
                        } else {
                            Value::from_i64(rng.random_range(1i64..=12i64))
                        };
                        let reg = if rng.random_range(0u8..10u8) == 0 {
                            Value::Null
                        } else {
                            Value::build_text(regions[rng.random_range(0..regions.len())])
                        };
                        let row = encode_val_row(&[uid, reg]);
                        d_extra.push_raw(&row, 1).unwrap();
                        push_oracle_row(&mut oracle.extra_users, row.clone(), 1);
                        live_extra.push(row);
                    } else {
                        let idx = rng.random_range(0..live_extra.len());
                        let old = live_extra.swap_remove(idx);
                        d_extra.push_raw(&old, -1).unwrap();
                        push_oracle_row(&mut oracle.extra_users, old, -1);
                    }
                }
                4 => {
                    // reachability seeds (nodes 1..=16 + occasional NULL)
                    let action = rng.random_range(0u8..10u8);
                    if action < 5 || live_seeds.is_empty() {
                        let node = if rng.random_range(0u8..12u8) == 0 {
                            Value::Null
                        } else {
                            Value::from_i64(rng.random_range(1i64..=16i64))
                        };
                        let row = encode_val_row(&[node]);
                        d_seeds.push_raw(&row, 1).unwrap();
                        push_oracle_row(&mut oracle.seeds, row.clone(), 1);
                        live_seeds.push(row);
                    } else {
                        let idx = rng.random_range(0..live_seeds.len());
                        let old = live_seeds.swap_remove(idx);
                        d_seeds.push_raw(&old, -1).unwrap();
                        push_oracle_row(&mut oracle.seeds, old, -1);
                    }
                }
                _ => {
                    // reachability directed edges (rich cycles, self-loops, multi-edges, occasional NULL)
                    let action = rng.random_range(0u8..10u8);
                    if action < 5 || live_edges.is_empty() {
                        let u = if rng.random_range(0u8..16u8) == 0 {
                            Value::Null
                        } else {
                            Value::from_i64(rng.random_range(1i64..=16i64))
                        };
                        let v = if rng.random_range(0u8..16u8) == 0 {
                            Value::Null
                        } else {
                            Value::from_i64(rng.random_range(1i64..=16i64))
                        };
                        let row = encode_val_row(&[u, v]);
                        d_edges.push_raw(&row, 1).unwrap();
                        push_oracle_row(&mut oracle.edges, row.clone(), 1);
                        live_edges.push(row);
                    } else {
                        let idx = rng.random_range(0..live_edges.len());
                        let old = live_edges.swap_remove(idx);
                        d_edges.push_raw(&old, -1).unwrap();
                        push_oracle_row(&mut oracle.edges, old, -1);
                    }
                }
            }
        }

        // Periodically drain all orders / seeds to test empty-table & full-cycle-retraction edge cases!
        if batch_idx % 150 == 0 {
            for old in live_orders.drain(..) {
                d_orders.push_raw(&old, -1).unwrap();
                push_oracle_row(&mut oracle.orders, old, -1);
                total_ops += 1;
            }
            for old in live_seeds.drain(..) {
                d_seeds.push_raw(&old, -1).unwrap();
                push_oracle_row(&mut oracle.seeds, old, -1);
                total_ops += 1;
            }
        }

        d_users.consolidate().unwrap();
        d_orders.consolidate().unwrap();
        d_products.consolidate().unwrap();
        d_extra.consolidate().unwrap();
        d_seeds.consolidate().unwrap();
        d_edges.consolidate().unwrap();

        let hdr = CommitBatchHeader::new();
        hdr.publish_committed(batch_idx as u64).unwrap();
        let outcome = engine
            .step_committed_deltas(
                &hdr,
                &[
                    (T_USERS, &d_users),
                    (T_ORDERS, &d_orders),
                    (T_PRODUCTS, &d_products),
                    (T_EXTRA_USERS, &d_extra),
                    (T_SEEDS, &d_seeds),
                    (T_EDGES, &d_edges),
                ],
            )
            .unwrap();
        assert!(matches!(
            outcome,
            StepOutcome::Applied { ref view_errors, .. } if view_errors.is_empty()
        ));

        // Assert byte-exact equality against full-recompute oracle after EVERY batch!
        assert_all_views_exact(&engine, &oracle, batch_idx);
    }

    assert!(
        total_ops >= 20_000,
        "S10.2.1 requires >= 20,000 random ops, ran {total_ops}"
    );
    assert!(v_filter_project.epoch() > 0);
    assert!(v_inner_3.epoch() > 0);
    assert!(v_left.epoch() > 0);
    assert!(v_agg_grouped.epoch() > 0);
    assert!(v_agg_having.epoch() > 0);
    assert!(v_top_k.epoch() > 0);
    assert!(v_reach_all.epoch() > 0);
    assert!(v_reach_3.epoch() > 0);
    assert!(v_composed.epoch() > 0);
}

#[test]
fn float_sum_project_ops_and_lifecycle_edge_cases() {
    const T_METRICS: TableId = 77;
    const BUDGET: u64 = 1024 * 1024;
    let mut engine = DbspEngine::new();

    // Test Project ops (Sub, Mul, Div including /0 -> NULL, Neg, Coalesce) + float SUM/MIN/MAX.
    let sub_proj = {
        let mut b = StreamPlanBuilder::new();
        let inp = b.input(T_METRICS);
        let p = b
            .project(
                inp,
                vec![
                    ProjectExpr::col(0),
                    ProjectExpr::from_ops(vec![
                        ProjectOp::Column(1),
                        ProjectOp::Literal(Value::from_f64(0.5)),
                        ProjectOp::Sub,
                        ProjectOp::Neg,
                    ]),
                    ProjectExpr::from_ops(vec![
                        ProjectOp::Column(1),
                        ProjectOp::Literal(Value::from_i64(0)),
                        ProjectOp::Div,
                        ProjectOp::Literal(Value::from_i64(-1)),
                        ProjectOp::Coalesce,
                    ]),
                ],
            )
            .unwrap();
        engine
            .register_view("v_proj", b.build(p).unwrap(), BUDGET)
            .unwrap()
    };

    let sub_float_agg = {
        let mut b = StreamPlanBuilder::new();
        let inp = b.input(T_METRICS);
        let a = b
            .aggregate(
                inp,
                vec![0],
                vec![
                    StreamAgg::CountAll,
                    StreamAgg::Sum(1),
                    StreamAgg::Min(1),
                    StreamAgg::Max(1),
                ],
            )
            .unwrap();
        engine
            .register_view("v_float_agg", b.build(a).unwrap(), BUDGET)
            .unwrap()
    };

    let sub_topk_zero = {
        let mut b = StreamPlanBuilder::new();
        let inp = b.input(T_METRICS);
        let tk = b
            .top_k(
                inp,
                vec![OrderKey {
                    col: 1,
                    dir: OrderDir::Desc,
                }],
                0,
            )
            .unwrap();
        engine
            .register_view("v_topk_zero", b.build(tk).unwrap(), BUDGET)
            .unwrap()
    };

    assert_eq!(engine.view_name(sub_proj.view_id()), Some("v_proj"));

    let mut d = ZSetDeltaSlab::new();
    d.push_borrowed_record(&[BorrowedVal::Text("g1"), BorrowedVal::from_f64(1e16)], 1)
        .unwrap();
    d.push_borrowed_record(&[BorrowedVal::Text("g1"), BorrowedVal::from_f64(1.5)], 1)
        .unwrap();
    d.push_borrowed_record(&[BorrowedVal::Text("g1"), BorrowedVal::from_f64(-0.0)], 1)
        .unwrap();
    d.consolidate().unwrap();

    let c1 = CommitBatchHeader::new();
    c1.publish_committed(1).unwrap();
    let _ = engine
        .step_committed_deltas(&c1, &[(T_METRICS, &d)])
        .unwrap();

    // TopK(LIMIT 0) stays empty and does not ring its bell.
    assert!(engine
        .view_materialized_rows(sub_topk_zero.view_id())
        .unwrap()
        .is_empty());
    assert_eq!(sub_topk_zero.epoch(), 0);

    // Delete 1e16: float SUM must recover exact 1.5 with ZERO catastrophic cancellation drift!
    d.clear();
    d.push_borrowed_record(&[BorrowedVal::Text("g1"), BorrowedVal::from_f64(1e16)], -1)
        .unwrap();
    d.consolidate().unwrap();
    let c2 = CommitBatchHeader::new();
    c2.publish_committed(2).unwrap();
    let _ = engine
        .step_committed_deltas(&c2, &[(T_METRICS, &d)])
        .unwrap();

    assert_eq!(
        engine
            .view_materialized_values(sub_float_agg.view_id())
            .unwrap(),
        vec![(
            vec![
                Value::build_text("g1"),
                Value::from_i64(2),
                Value::from_f64(1.5),
                Value::from_f64(0.0),
                Value::from_f64(1.5),
            ],
            1
        )]
    );

    // Verify Project div-by-zero -> NULL -> Coalesce(-1) and -(1.5 - 0.5) = -1.0.
    let proj_rows = engine.view_materialized_values(sub_proj.view_id()).unwrap();
    assert!(proj_rows.contains(&(
        vec![
            Value::build_text("g1"),
            Value::from_f64(-1.0),
            Value::from_i64(-1),
        ],
        1
    )));

    // Verify clean unregistration.
    assert!(engine.unregister_view(sub_topk_zero.view_id()));
    assert!(!engine.unregister_view(sub_topk_zero.view_id()));
    assert_eq!(engine.view_status(sub_topk_zero.view_id()), None);
}
