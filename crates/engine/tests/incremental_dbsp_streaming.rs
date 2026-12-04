use amphora_engine::dbsp::{
    decode_values, encode_borrowed_record_into, hash_borrowed_record, BorrowedVal, DbspEngine,
    FilterPredicate, Hash128, HashableRow, OrderDir, OrderKey, ProjectExpr, ProjectOp, SnapshotRow,
    StepOutcome, StreamAgg, StreamPlanBuilder, TableId, TableSnapshot, ViewFault, ViewStatus,
    ZSetDeltaSlab, DBSP_CIRCUIT_VERSION,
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
    let v1_views_off_path = dir.path().join("dbsp_v1_views_off.db");
    let v1_views_on_path = dir.path().join("dbsp_v1_views_on.db");
    let bad_vx_path = dir.path().join("dbsp_bad_vx_fixture.db");
    let bad_v0_path = dir.path().join("dbsp_bad_v0_fixture.db");

    let io = Arc::new(PlatformIO::new().unwrap());
    let opts_on =
        OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new().with_views(true));
    let opts_off = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new());

    // 1. Create a real persisted v2 database with BOTH a plain non-MV table (`notes`) and a
    //    materialized view (`mv_totals` over `sales`), and checkpoint it into the main file.
    {
        let db = Database::open(io.clone(), v2_path.to_str().unwrap(), opts_on.clone()).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        conn.execute("INSERT INTO notes VALUES (1, 'plain table row')")
            .unwrap();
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
        let db = Database::open(io.clone(), v2_path.to_str().unwrap(), opts_on.clone()).unwrap();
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
    std::fs::write(&v1_views_off_path, &v1_bytes).unwrap();
    std::fs::write(&v1_views_on_path, &v1_bytes).unwrap();

    // 3a. With views OFF: Database::open succeeds, plain non-MV table `notes` is 100% readable &
    //     writable, while reading/updating through the incompatible v1 MV returns a typed ParseError.
    {
        let db = Database::open(io.clone(), v1_views_off_path.to_str().unwrap(), opts_off).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        let mut q = conn
            .prepare("SELECT id, body FROM notes ORDER BY id")
            .unwrap();
        assert_eq!(
            q.run_collect_rows().unwrap(),
            vec![vec![
                Value::from_i64(1),
                Value::build_text("plain table row")
            ]]
        );
        drop(q);
        conn.execute("INSERT INTO notes VALUES (2, 'written with views off')")
            .unwrap();
        conn.execute("UPDATE notes SET body = 'updated off' WHERE id = 2")
            .unwrap();
        let mut q2 = conn.prepare("SELECT body FROM notes WHERE id = 2").unwrap();
        assert_eq!(
            q2.run_collect_rows().unwrap(),
            vec![vec![Value::build_text("updated off")]]
        );
        drop(q2);

        let mv_sel = conn.prepare("SELECT * FROM mv_totals");
        assert!(
            matches!(mv_sel, Err(LimboError::ParseError(ref msg)) if msg.contains("mv_totals") && msg.contains('2') && msg.contains("DROP")),
            "SELECT on incompatible v1 view must return typed ParseError with DROP guidance, got: {mv_sel:?}"
        );
        let sales_ins = conn.execute("INSERT INTO sales VALUES (10, 'north', 1)");
        assert!(
            matches!(sales_ins, Err(LimboError::ParseError(ref msg)) if msg.contains("mv_totals") && msg.contains('2') && msg.contains("DROP")),
            "INSERT on base table of incompatible v1 view must fail with typed ParseError, got: {sales_ins:?}"
        );
        conn.close().unwrap();
    }

    // 3b. With views ON: Database::open succeeds, plain table `notes` is 100% readable & writable,
    //     v1 MV reads/base-table writes/duplicate CREATE are refused, and DROP VIEW + recreate
    //     cleanly recovers the view under v2 with clean PRAGMA integrity_check!
    {
        let db = Database::open(
            io.clone(),
            v1_views_on_path.to_str().unwrap(),
            opts_on.clone(),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        // Plain table works read + write.
        conn.execute("INSERT INTO notes VALUES (2, 'written with views on')")
            .unwrap();
        conn.execute("DELETE FROM notes WHERE id = 2").unwrap();
        let mut q = conn.prepare("SELECT body FROM notes").unwrap();
        assert_eq!(
            q.run_collect_rows().unwrap(),
            vec![vec![Value::build_text("plain table row")]]
        );
        drop(q);

        // Incompatible v1 view refuses SELECT and DML on its base table, and blocks duplicate CREATE.
        assert!(matches!(
            conn.prepare("SELECT * FROM mv_totals"),
            Err(LimboError::ParseError(ref msg)) if msg.contains("mv_totals") && msg.contains('2')
        ));
        assert!(matches!(
            conn.execute("INSERT INTO sales VALUES (10, 'north', 1)"),
            Err(LimboError::ParseError(ref msg)) if msg.contains("mv_totals") && msg.contains('2')
        ));
        assert!(matches!(
            conn.execute("UPDATE sales SET amount = 1 WHERE id = 1"),
            Err(LimboError::ParseError(ref msg)) if msg.contains("mv_totals") && msg.contains('2')
        ));
        assert!(matches!(
            conn.execute("DELETE FROM sales WHERE id = 1"),
            Err(LimboError::ParseError(ref msg)) if msg.contains("mv_totals") && msg.contains('2')
        ));
        assert!(matches!(
            conn.execute("CREATE MATERIALIZED VIEW mv_totals AS SELECT region, SUM(amount) FROM sales GROUP BY region"),
            Err(LimboError::ParseError(_))
        ));

        // DROP VIEW removes the view, its B-tree, and its stale _v1_ state table & index cleanly.
        conn.execute("DROP VIEW mv_totals").unwrap();

        let mut stale_q = conn
            .prepare("SELECT name FROM sqlite_schema WHERE name LIKE '%dbsp_state%'")
            .unwrap();
        assert!(
            stale_q.run_collect_rows().unwrap().is_empty(),
            "DROP VIEW must remove the stale _v1_ DBSP state table and index from sqlite_schema"
        );
        drop(stale_q);

        let mut ic = conn.prepare("PRAGMA integrity_check").unwrap();
        assert_eq!(
            ic.run_collect_rows().unwrap(),
            vec![vec![Value::build_text("ok")]],
            "PRAGMA integrity_check must pass after DROP VIEW of incompatible v1 view"
        );
        drop(ic);

        // Base table `sales` is immediately writable again, and recreating `mv_totals` succeeds under v2.
        conn.execute("INSERT INTO sales VALUES (5, 'north', 75)")
            .unwrap();
        conn.execute(
            "CREATE MATERIALIZED VIEW mv_totals AS SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM sales GROUP BY region",
        )
        .unwrap();

        let mut v2_state_q = conn
            .prepare(
                "SELECT type, name FROM sqlite_schema WHERE name LIKE '%dbsp_state%' ORDER BY type, name",
            )
            .unwrap();
        assert_eq!(
            v2_state_q.run_collect_rows().unwrap(),
            vec![
                vec![
                    Value::build_text("index"),
                    Value::build_text(
                        "sqlite_autoindex___turso_internal_dbsp_state_v2_mv_totals_1"
                    ),
                ],
                vec![
                    Value::build_text("table"),
                    Value::build_text("__turso_internal_dbsp_state_v2_mv_totals"),
                ],
            ]
        );
        drop(v2_state_q);

        let mut mv_q = conn
            .prepare("SELECT region, total, cnt FROM mv_totals ORDER BY region")
            .unwrap();
        assert_eq!(
            mv_q.run_collect_rows().unwrap(),
            vec![
                vec![
                    Value::build_text("east"),
                    Value::from_i64(125),
                    Value::from_i64(2)
                ],
                vec![
                    Value::build_text("north"),
                    Value::from_i64(75),
                    Value::from_i64(1)
                ],
                vec![
                    Value::build_text("west"),
                    Value::from_i64(200),
                    Value::from_i64(1)
                ],
            ]
        );
        drop(mv_q);
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();
    }

    // Reopen recovered v2 DB and confirm both integrity_check and recreated view stay clean.
    {
        let db = Database::open(
            io.clone(),
            v1_views_on_path.to_str().unwrap(),
            opts_on.clone(),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        let mut ic = conn.prepare("PRAGMA integrity_check").unwrap();
        assert_eq!(
            ic.run_collect_rows().unwrap(),
            vec![vec![Value::build_text("ok")]]
        );
        drop(ic);
        let mut mv_q = conn
            .prepare("SELECT region, total, cnt FROM mv_totals ORDER BY region")
            .unwrap();
        assert_eq!(mv_q.run_collect_rows().unwrap().len(), 3);
        drop(mv_q);
        conn.close().unwrap();
    }

    // 4. Genuinely malformed DBSP state table versions (_vX_ and _v0_) MUST still fail closed with Corrupt.
    for (bad_prefix, bad_path) in [
        (b"__turso_internal_dbsp_state_vX_".as_slice(), &bad_vx_path),
        (b"__turso_internal_dbsp_state_v0_".as_slice(), &bad_v0_path),
    ] {
        let mut bad_bytes = v2_bytes.clone();
        let (bad_replacements, bad_pages) = replace_all_same_len(
            &mut bad_bytes,
            b"__turso_internal_dbsp_state_v2_",
            bad_prefix,
        );
        assert!(bad_replacements >= 2);
        recompute_page_checksums(&mut bad_bytes, &bad_pages);
        std::fs::write(bad_path, &bad_bytes).unwrap();

        let bad_res = Database::open(io.clone(), bad_path.to_str().unwrap(), opts_on.clone());
        assert!(
            matches!(bad_res, Err(LimboError::Corrupt(_))),
            "malformed DBSP state table version must fail closed with LimboError::Corrupt, got: {bad_res:?}"
        );
        assert_eq!(
            std::fs::read(bad_path).unwrap(),
            bad_bytes,
            "fail-closed malformed refusal must not mutate the persisted database file"
        );
    }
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
    let mut v_late_agg_grouped: Option<amphora_engine::dbsp::ViewSubscription> = None;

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

        // Mid-stream late view registration at batch 100 hydrated from current base-table snapshot.
        if batch_idx == 100 {
            let owned_snap: Vec<(Vec<u8>, Vec<u8>)> = oracle
                .orders
                .iter()
                .enumerate()
                .flat_map(|(idx, (row_bytes, &w))| {
                    assert!(w > 0);
                    (0..w).map(move |dup| {
                        let key = format!("{idx}:{dup}").into_bytes();
                        (key, row_bytes.clone())
                    })
                })
                .collect();
            let snap_rows: Vec<SnapshotRow<'_>> = owned_snap
                .iter()
                .map(|(k, r)| SnapshotRow::new(k.as_slice(), r.as_slice()))
                .collect();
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
            let sub = engine
                .register_view_with_snapshot(
                    "v_late_agg_grouped",
                    b.build(a).unwrap(),
                    BUDGET,
                    &[TableSnapshot::new(T_ORDERS, &snap_rows)],
                )
                .unwrap();
            assert_eq!(
                engine.view_materialized_rows(sub.view_id()).unwrap(),
                oracle_agg_grouped(&oracle),
                "batch {batch_idx}: late view must match oracle immediately after snapshot registration"
            );
            v_late_agg_grouped = Some(sub);
        } else if let Some(ref late_sub) = v_late_agg_grouped {
            assert_eq!(
                engine.view_materialized_rows(late_sub.view_id()).unwrap(),
                oracle_agg_grouped(&oracle),
                "batch {batch_idx}: mid-stream late view diverged"
            );
        }
    }
    assert!(v_late_agg_grouped.as_ref().unwrap().epoch() > 0);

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

#[test]
fn f2_late_registered_view_hydrates_and_rejects_negative_weights() {
    const T: TableId = 7;
    const BUDGET: u64 = 1 << 20;
    let mut engine = DbspEngine::new();

    let v1 = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T);
        engine
            .register_view("v1_all", b.build(i).unwrap(), BUDGET)
            .unwrap()
    };

    let mut pool = EnvelopeSlabPool::new(64 * 1024, 4).unwrap();
    let k1 = 1u64.to_le_bytes();
    let r1 = encode_val_row(&[Value::from_i64(1), Value::build_text("a")]);
    let env1 = pool
        .encode(
            1,
            0,
            &[EnvelopeOp::Put {
                tree: T,
                key: &k1,
                value: &r1,
            }],
        )
        .unwrap();
    let h1 = CommitBatchHeader::new();
    h1.publish_committed(10).unwrap();
    let _ = engine
        .ingest_commit_envelope(&h1, pool.slice(env1).unwrap())
        .unwrap();

    // Register a late raw view, a late grouped aggregate, and a late global aggregate AFTER k1 exists.
    let v2 = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T);
        engine
            .register_view("v2_all_late", b.build(i).unwrap(), BUDGET)
            .unwrap()
    };
    let v2_global = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T);
        let a = b.aggregate(i, vec![], vec![StreamAgg::CountAll]).unwrap();
        engine
            .register_view("v2_global_late", b.build(a).unwrap(), BUDGET)
            .unwrap()
    };

    // Hydrated immediately before any post-registration commit arrives (epoch stays 0).
    assert_eq!(v2.epoch(), 0);
    assert_eq!(
        engine.view_materialized_values(v2.view_id()).unwrap(),
        vec![(vec![Value::from_i64(1), Value::build_text("a")], 1)]
    );
    assert_eq!(
        engine
            .view_materialized_values(v2_global.view_id())
            .unwrap(),
        vec![(vec![Value::from_i64(1)], 1)]
    );

    // Late registration whose hydrated rows exceed max_view_bytes must fail atomically with MemoryBudget.
    let tight_res = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T);
        engine.register_view("v_too_tight", b.build(i).unwrap(), 4)
    };
    assert!(
        matches!(tight_res, Err(LimboError::MemoryBudget(_))),
        "hydration exceeding ViewBudget must return LimboError::MemoryBudget, got: {tight_res:?}"
    );

    // UPDATE k1 -> (1, 'b'): v1 and late v2 must stay identical with zero negative weights.
    let r1b = encode_val_row(&[Value::from_i64(1), Value::build_text("b")]);
    let env2 = pool
        .encode(
            2,
            10,
            &[EnvelopeOp::Put {
                tree: T,
                key: &k1,
                value: &r1b,
            }],
        )
        .unwrap();
    let h2 = CommitBatchHeader::new();
    h2.publish_committed(20).unwrap();
    let out2 = engine
        .ingest_commit_envelope(&h2, pool.slice(env2).unwrap())
        .unwrap();
    assert!(matches!(
        out2,
        StepOutcome::Applied { ref view_errors, .. } if view_errors.is_empty()
    ));

    let v1_rows = engine.view_materialized_values(v1.view_id()).unwrap();
    let v2_rows = engine.view_materialized_values(v2.view_id()).unwrap();
    let expected = vec![(vec![Value::from_i64(1), Value::build_text("b")], 1)];
    assert_eq!(v1_rows, expected);
    assert_eq!(v2_rows, expected);
    assert!(v2_rows.iter().all(|(_, w)| *w > 0));
    assert_eq!(
        engine
            .view_materialized_values(v2_global.view_id())
            .unwrap(),
        vec![(vec![Value::from_i64(1)], 1)]
    );

    // DELETE k1: both views return to empty cleanly (global agg returns to [0]).
    let env3 = pool
        .encode(3, 20, &[EnvelopeOp::Remove { tree: T, key: &k1 }])
        .unwrap();
    let h3 = CommitBatchHeader::new();
    h3.publish_committed(30).unwrap();
    let _ = engine
        .ingest_commit_envelope(&h3, pool.slice(env3).unwrap())
        .unwrap();
    assert!(engine
        .view_materialized_values(v1.view_id())
        .unwrap()
        .is_empty());
    assert!(engine
        .view_materialized_values(v2.view_id())
        .unwrap()
        .is_empty());
    assert_eq!(
        engine
            .view_materialized_values(v2_global.view_id())
            .unwrap(),
        vec![(vec![Value::from_i64(0)], 1)]
    );

    // Guard invariant: a raw negative delta for an absent row must fail closed with Corrupt & fence view.
    let mut bad_engine = DbspEngine::new();
    let v_bad = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T);
        bad_engine
            .register_view("v_bad", b.build(i).unwrap(), BUDGET)
            .unwrap()
    };
    let mut neg_slab = ZSetDeltaSlab::new();
    neg_slab
        .push_values(&[Value::from_i64(99), Value::build_text("ghost")], -1)
        .unwrap();
    let h_neg = CommitBatchHeader::new();
    h_neg.publish_committed(1).unwrap();
    let out_neg = bad_engine
        .step_committed_deltas(&h_neg, &[(T, &neg_slab)])
        .unwrap();
    match out_neg {
        StepOutcome::Applied {
            views_notified,
            view_errors,
            ..
        } => {
            assert_eq!(views_notified, 0);
            assert_eq!(view_errors.len(), 1);
            assert!(matches!(view_errors[0].1, LimboError::Corrupt(_)));
        }
        other => panic!("expected Applied with Corrupt error, got {other:?}"),
    }
    assert_eq!(
        bad_engine.view_status(v_bad.view_id()),
        Some(ViewStatus::Faulted(ViewFault::Corrupt))
    );
    assert!(matches!(
        bad_engine.view_materialized_rows(v_bad.view_id()),
        Err(LimboError::Corrupt(_))
    ));
}

#[test]
fn f4_f5_f6_f7_f8_sql_oracle_numeric_eq_sum_overflow_budget_fencing_and_envelope_checks() {
    const BUDGET: u64 = 1 << 20;

    // Independent SQL oracle via live Amphora SQL engine (SqliteDialect).
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("sql_oracle.db");
    let io = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        io,
        db_path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();

    // --- F4a: DISTINCT over {0, 0.0, -0.0, 1, 1.0, 1.5, NULL} compared to real SQL + full retraction ---
    conn.execute("CREATE TABLE t_dist (x)").unwrap();
    conn.execute("INSERT INTO t_dist VALUES (0), (0.0), (-0.0), (1), (1.0), (1.5), (NULL), (NULL)")
        .unwrap();
    let mut sql_dist_stmt = conn.prepare("SELECT DISTINCT x FROM t_dist").unwrap();
    let sql_dist_rows = sql_dist_stmt.run_collect_rows().unwrap();
    drop(sql_dist_stmt);
    assert_eq!(sql_dist_rows.len(), 4);

    const T_DIST: TableId = 10;
    let mut e_dist = DbspEngine::new();
    let v_dist = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T_DIST);
        let d = b.distinct(i).unwrap();
        e_dist
            .register_view("v_dist", b.build(d).unwrap(), BUDGET)
            .unwrap()
    };
    let mut s_dist = ZSetDeltaSlab::new();
    for v in [
        Value::from_i64(0),
        Value::from_f64(0.0),
        Value::from_f64(-0.0),
        Value::from_i64(1),
        Value::from_f64(1.0),
        Value::from_f64(1.5),
        Value::Null,
        Value::Null,
    ] {
        s_dist.push_values(&[v], 1).unwrap();
    }
    s_dist.consolidate().unwrap();
    let hd1 = CommitBatchHeader::new();
    hd1.publish_committed(1).unwrap();
    let _ = e_dist
        .step_committed_deltas(&hd1, &[(T_DIST, &s_dist)])
        .unwrap();
    let dbsp_dist_rows = e_dist.view_materialized_values(v_dist.view_id()).unwrap();
    assert_eq!(
        dbsp_dist_rows.len(),
        sql_dist_rows.len(),
        "DBSP DISTINCT must match SQL oracle count on mixed int/float/NULL: {dbsp_dist_rows:?}"
    );
    // Retract Integer(0) only -> Float(0.0) and -0.0 remain, so 0 stays present (still 4 rows).
    s_dist.clear();
    s_dist.push_values(&[Value::from_i64(0)], -1).unwrap();
    let hd2 = CommitBatchHeader::new();
    hd2.publish_committed(2).unwrap();
    let _ = e_dist
        .step_committed_deltas(&hd2, &[(T_DIST, &s_dist)])
        .unwrap();
    assert_eq!(
        e_dist
            .view_materialized_values(v_dist.view_id())
            .unwrap()
            .len(),
        4
    );
    // Retract both Float(0.0) copies -> equivalence class count drops to 0, retracting representative cleanly.
    s_dist.clear();
    s_dist.push_values(&[Value::from_f64(0.0)], -2).unwrap();
    let hd3 = CommitBatchHeader::new();
    hd3.publish_committed(3).unwrap();
    let _ = e_dist
        .step_committed_deltas(&hd3, &[(T_DIST, &s_dist)])
        .unwrap();
    assert_eq!(
        e_dist
            .view_materialized_values(v_dist.view_id())
            .unwrap()
            .len(),
        3
    );

    // --- F4b: GROUP BY over mixed Integer / Real keys (0 == 0.0, 1 == 1.0) vs real SQL oracle ---
    conn.execute("CREATE TABLE t_grp (k, v INTEGER)").unwrap();
    conn.execute("INSERT INTO t_grp VALUES (0, 10), (0.0, 20), (1, 5), (1.0, 7)")
        .unwrap();
    let mut sql_grp_stmt = conn
        .prepare("SELECT k, COUNT(*), SUM(v) FROM t_grp GROUP BY k ORDER BY k")
        .unwrap();
    let sql_grp_rows = sql_grp_stmt.run_collect_rows().unwrap();
    drop(sql_grp_stmt);
    assert_eq!(
        sql_grp_rows,
        vec![
            vec![Value::from_i64(0), Value::from_i64(2), Value::from_i64(30)],
            vec![Value::from_i64(1), Value::from_i64(2), Value::from_i64(12)],
        ]
    );

    const T_GRP: TableId = 11;
    let mut e_grp = DbspEngine::new();
    let v_grp = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T_GRP);
        let a = b
            .aggregate(i, vec![0], vec![StreamAgg::CountAll, StreamAgg::Sum(1)])
            .unwrap();
        e_grp
            .register_view("v_grp", b.build(a).unwrap(), BUDGET)
            .unwrap()
    };
    let mut s_grp = ZSetDeltaSlab::new();
    for (k, v) in [
        (Value::from_i64(0), 10),
        (Value::from_f64(0.0), 20),
        (Value::from_i64(1), 5),
        (Value::from_f64(1.0), 7),
    ] {
        s_grp.push_values(&[k, Value::from_i64(v)], 1).unwrap();
    }
    let hg = CommitBatchHeader::new();
    hg.publish_committed(1).unwrap();
    let _ = e_grp
        .step_committed_deltas(&hg, &[(T_GRP, &s_grp)])
        .unwrap();
    let mut dbsp_grp: Vec<Vec<Value>> = e_grp
        .view_materialized_values(v_grp.view_id())
        .unwrap()
        .into_iter()
        .map(|(vals, w)| {
            assert_eq!(w, 1);
            vals
        })
        .collect();
    dbsp_grp.sort();
    assert_eq!(dbsp_grp, sql_grp_rows);

    // --- F4c: INNER JOIN and LEFT JOIN with l.k = 1 (INTEGER) and r.k = 1.0 (REAL) vs SQL oracle ---
    conn.execute("CREATE TABLE t_l (k, tag TEXT)").unwrap();
    conn.execute("CREATE TABLE t_r (k, tag TEXT)").unwrap();
    conn.execute("INSERT INTO t_l VALUES (1, 'left'), (2, 'unmatched')")
        .unwrap();
    conn.execute("INSERT INTO t_r VALUES (1.0, 'right')")
        .unwrap();
    let mut sql_ij = conn
        .prepare("SELECT t_l.k, t_l.tag, t_r.k, t_r.tag FROM t_l INNER JOIN t_r ON t_l.k = t_r.k")
        .unwrap();
    let sql_ij_rows = sql_ij.run_collect_rows().unwrap();
    drop(sql_ij);
    let mut sql_lj = conn
        .prepare("SELECT t_l.k, t_l.tag, t_r.k, t_r.tag FROM t_l LEFT JOIN t_r ON t_l.k = t_r.k ORDER BY t_l.k")
        .unwrap();
    let sql_lj_rows = sql_lj.run_collect_rows().unwrap();
    drop(sql_lj);
    assert_eq!(sql_ij_rows.len(), 1);
    assert_eq!(sql_lj_rows.len(), 2);

    const TL: TableId = 12;
    const TR: TableId = 13;
    let mut e_join = DbspEngine::new();
    let v_ij = {
        let mut b = StreamPlanBuilder::new();
        let il = b.input(TL);
        let ir = b.input(TR);
        let j = b.inner_join(il, ir, vec![0], vec![0]).unwrap();
        e_join
            .register_view("v_ij", b.build(j).unwrap(), BUDGET)
            .unwrap()
    };
    let v_lj = {
        let mut b = StreamPlanBuilder::new();
        let il = b.input(TL);
        let ir = b.input(TR);
        let j = b.left_join(il, ir, vec![0], vec![0], 2).unwrap();
        e_join
            .register_view("v_lj", b.build(j).unwrap(), BUDGET)
            .unwrap()
    };
    let mut sl = ZSetDeltaSlab::new();
    sl.push_values(&[Value::from_i64(1), Value::build_text("left")], 1)
        .unwrap();
    sl.push_values(&[Value::from_i64(2), Value::build_text("unmatched")], 1)
        .unwrap();
    let mut sr = ZSetDeltaSlab::new();
    sr.push_values(&[Value::from_f64(1.0), Value::build_text("right")], 1)
        .unwrap();
    let hj = CommitBatchHeader::new();
    hj.publish_committed(1).unwrap();
    let _ = e_join
        .step_committed_deltas(&hj, &[(TL, &sl), (TR, &sr)])
        .unwrap();
    let dbsp_ij: Vec<Vec<Value>> = e_join
        .view_materialized_values(v_ij.view_id())
        .unwrap()
        .into_iter()
        .map(|(vals, w)| {
            assert_eq!(w, 1);
            vals
        })
        .collect();
    let mut dbsp_lj: Vec<Vec<Value>> = e_join
        .view_materialized_values(v_lj.view_id())
        .unwrap()
        .into_iter()
        .map(|(vals, w)| {
            assert_eq!(w, 1);
            vals
        })
        .collect();
    dbsp_lj.sort();
    assert_eq!(dbsp_ij, sql_ij_rows);
    assert_eq!(dbsp_lj, sql_lj_rows);

    // --- F5 + F7: SUM integer overflow -> typed LimboError::IntegerOverflow + view fencing ---
    const T_OVF: TableId = 20;
    const T_OVF_R: TableId = 21;
    let mut e_ovf = DbspEngine::new();
    // Multi-operator view (InnerJoin -> Aggregate(SUM)) so join state mutates before SUM overflows.
    let v_ovf = {
        let mut b = StreamPlanBuilder::new();
        let il = b.input(T_OVF);
        let ir = b.input(T_OVF_R);
        let j = b.inner_join(il, ir, vec![0], vec![0]).unwrap();
        let a = b.aggregate(j, vec![], vec![StreamAgg::Sum(1)]).unwrap();
        e_ovf
            .register_view("v_join_sum_ovf", b.build(a).unwrap(), BUDGET)
            .unwrap()
    };
    let v_sib = {
        let mut b = StreamPlanBuilder::new();
        let il = b.input(T_OVF);
        let a = b.aggregate(il, vec![], vec![StreamAgg::CountAll]).unwrap();
        e_ovf
            .register_view("v_sibling_count", b.build(a).unwrap(), BUDGET)
            .unwrap()
    };
    let v_mixed = {
        let mut b = StreamPlanBuilder::new();
        let il = b.input(T_OVF);
        let a = b.aggregate(il, vec![], vec![StreamAgg::Sum(1)]).unwrap();
        e_ovf
            .register_view("v_mixed_float_sum", b.build(a).unwrap(), BUDGET)
            .unwrap()
    };
    let mut so_l = ZSetDeltaSlab::new();
    so_l.push_values(&[Value::from_i64(1), Value::from_i64(i64::MAX)], 1)
        .unwrap();
    so_l.push_values(&[Value::from_i64(1), Value::from_i64(1)], 1)
        .unwrap();
    let mut so_r = ZSetDeltaSlab::new();
    so_r.push_values(&[Value::from_i64(1)], 1).unwrap();
    let h_ovf = CommitBatchHeader::new();
    h_ovf.publish_committed(1).unwrap();
    let out_ovf = e_ovf
        .step_committed_deltas(&h_ovf, &[(T_OVF, &so_l), (T_OVF_R, &so_r)])
        .unwrap();
    match out_ovf {
        StepOutcome::Applied {
            views_notified,
            view_errors,
            ..
        } => {
            assert_eq!(views_notified, 1, "only healthy sibling should notify");
            assert_eq!(view_errors.len(), 2);
            for (_, err) in &view_errors {
                assert!(
                    matches!(err, LimboError::IntegerOverflow),
                    "SUM integer overflow must return LimboError::IntegerOverflow, got: {err:?}"
                );
            }
        }
        other => panic!("expected Applied, got {other:?}"),
    }
    // Faulted view is fenced out of Active, does not ring bell, and refuses reads & later steps.
    assert_eq!(
        e_ovf.view_status(v_ovf.view_id()),
        Some(ViewStatus::Faulted(ViewFault::IntegerOverflow))
    );
    assert_eq!(v_ovf.epoch(), 0);
    assert!(matches!(
        e_ovf.view_materialized_rows(v_ovf.view_id()),
        Err(LimboError::IntegerOverflow)
    ));
    assert!(matches!(
        e_ovf.view_last_delta(v_ovf.view_id()),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(
        e_ovf.view_status(v_mixed.view_id()),
        Some(ViewStatus::Faulted(ViewFault::IntegerOverflow))
    );
    // Healthy sibling stayed Active and exact!
    assert_eq!(e_ovf.view_status(v_sib.view_id()), Some(ViewStatus::Active));
    assert_eq!(
        e_ovf.view_materialized_values(v_sib.view_id()).unwrap(),
        vec![(vec![Value::from_i64(2)], 1)]
    );

    // Mixed int + float SUM ({i64::MAX, 1.0}) promotes to Float (matching SQLite).
    let mut e_mix = DbspEngine::new();
    let vm = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T_OVF);
        let a = b.aggregate(i, vec![], vec![StreamAgg::Sum(0)]).unwrap();
        e_mix
            .register_view("v_mix", b.build(a).unwrap(), BUDGET)
            .unwrap()
    };
    let mut s_mix = ZSetDeltaSlab::new();
    s_mix.push_values(&[Value::from_i64(i64::MAX)], 1).unwrap();
    s_mix.push_values(&[Value::from_f64(1.0)], 1).unwrap();
    let hm = CommitBatchHeader::new();
    hm.publish_committed(1).unwrap();
    let _ = e_mix
        .step_committed_deltas(&hm, &[(T_OVF, &s_mix)])
        .unwrap();
    assert_eq!(
        e_mix.view_materialized_values(vm.view_id()).unwrap(),
        vec![(vec![Value::from_f64((i64::MAX as f64) + 1.0)], 1)]
    );

    // --- F6 + F7 + F8: Bounded envelope_table_rows, atomic refusal, and header-envelope checks ---
    const T_ENV: TableId = 30;
    let k1 = 1u64.to_le_bytes();
    let k2 = 2u64.to_le_bytes();
    let r1 = encode_val_row(&[Value::from_i64(1), Value::build_text("alpha")]);
    let r2 = encode_val_row(&[Value::from_i64(2), Value::build_text("beta-overflow")]);
    // Exact byte budget allowing row 1, but refusing row 1 + row 2 together.
    let single_row_budget = (k1.len() + r1.len() + 16) as u64;
    let mut e_env = DbspEngine::with_envelope_budget(single_row_budget);
    assert_eq!(e_env.envelope_limit_bytes(), single_row_budget);
    let v_env = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T_ENV);
        e_env
            .register_view("v_env", b.build(i).unwrap(), BUDGET)
            .unwrap()
    };
    let mut pool = EnvelopeSlabPool::new(64 * 1024, 4).unwrap();

    // F8: Header-envelope mismatch (commit_ts <= snap_ts) must fail with InvalidArgument & 0 state mutation.
    let env_bad_ts = pool
        .encode(
            1,
            50,
            &[EnvelopeOp::Put {
                tree: T_ENV,
                key: &k1,
                value: &r1,
            }],
        )
        .unwrap();
    let h_bad_ts = CommitBatchHeader::new();
    h_bad_ts.publish_committed(50).unwrap();
    assert!(matches!(
        e_env.ingest_commit_envelope(&h_bad_ts, pool.slice(env_bad_ts).unwrap()),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(e_env.envelope_held_bytes(), 0);
    assert_eq!(v_env.epoch(), 0);

    // Valid commit 1 within envelope budget succeeds.
    let env_ok1 = pool
        .encode(
            2,
            10,
            &[EnvelopeOp::Put {
                tree: T_ENV,
                key: &k1,
                value: &r1,
            }],
        )
        .unwrap();
    let h_ok1 = CommitBatchHeader::new();
    h_ok1.publish_committed(20).unwrap();
    let _ = e_env
        .ingest_commit_envelope(&h_ok1, pool.slice(env_ok1).unwrap())
        .unwrap();
    assert_eq!(e_env.envelope_held_bytes(), single_row_budget);
    assert_eq!(v_env.epoch(), 1);

    // F8: Out-of-order commit_ts < last_commit_ts (15 < 20) refused with InvalidArgument.
    let env_ooo = pool
        .encode(
            3,
            10,
            &[EnvelopeOp::Remove {
                tree: T_ENV,
                key: &k1,
            }],
        )
        .unwrap();
    let h_ooo = CommitBatchHeader::new();
    h_ooo.publish_committed(15).unwrap();
    assert!(matches!(
        e_env.ingest_commit_envelope(&h_ooo, pool.slice(env_ooo).unwrap()),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(e_env.envelope_held_bytes(), single_row_budget);
    assert_eq!(v_env.epoch(), 1);

    // F6 + F7: Multi-op envelope whose 2nd op exceeds envelope_budget fails ATOMICALLY with MemoryBudget.
    let r1_small = encode_val_row(&[Value::from_i64(1), Value::build_text("a")]);
    let env_over = pool
        .encode(
            4,
            20,
            &[
                EnvelopeOp::Put {
                    tree: T_ENV,
                    key: &k1,
                    value: &r1_small,
                },
                EnvelopeOp::Put {
                    tree: T_ENV,
                    key: &k2,
                    value: &r2,
                },
            ],
        )
        .unwrap();
    let h_over = CommitBatchHeader::new();
    h_over.publish_committed(30).unwrap();
    assert!(matches!(
        e_env.ingest_commit_envelope(&h_over, pool.slice(env_over).unwrap()),
        Err(LimboError::MemoryBudget(_))
    ));
    // Atomicity check: neither op 1 nor op 2 mutated envelope_table_rows or the view!
    assert_eq!(e_env.envelope_held_bytes(), single_row_budget);
    assert_eq!(v_env.epoch(), 1);
    assert_eq!(
        e_env.view_materialized_values(v_env.view_id()).unwrap(),
        vec![(vec![Value::from_i64(1), Value::build_text("alpha")], 1)]
    );

    // Unregistering the sole watcher releases envelope_held_bytes back to 0.
    assert!(e_env.unregister_view(v_env.view_id()));
    assert_eq!(e_env.envelope_held_bytes(), 0);

    // --- F8: Streaming Filter SQL 3-valued NULL semantics vs real SQL oracle ---
    conn.execute("CREATE TABLE t_nulls (id INTEGER, v INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t_nulls VALUES (1, NULL), (2, 3), (3, 5), (4, 8)")
        .unwrap();
    let mut sql_ne = conn
        .prepare("SELECT id, v FROM t_nulls WHERE v != 5 ORDER BY id")
        .unwrap();
    let sql_ne_rows = sql_ne.run_collect_rows().unwrap();
    drop(sql_ne);
    let mut sql_lt = conn
        .prepare("SELECT id, v FROM t_nulls WHERE v < 5 ORDER BY id")
        .unwrap();
    let sql_lt_rows = sql_lt.run_collect_rows().unwrap();
    drop(sql_lt);
    assert_eq!(sql_ne_rows.len(), 2); // (2, 3) and (4, 8); (1, NULL) excluded!
    assert_eq!(sql_lt_rows.len(), 1); // (2, 3); (1, NULL) excluded!

    const T_NULLS: TableId = 40;
    let mut e_nulls = DbspEngine::new();
    let v_ne = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T_NULLS);
        let f = b
            .filter(
                i,
                FilterPredicate::NotEquals {
                    column_idx: 1,
                    value: Value::from_i64(5),
                },
            )
            .unwrap();
        e_nulls
            .register_view("v_ne", b.build(f).unwrap(), BUDGET)
            .unwrap()
    };
    let v_lt = {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T_NULLS);
        let f = b
            .filter(
                i,
                FilterPredicate::LessThan {
                    column_idx: 1,
                    value: Value::from_i64(5),
                },
            )
            .unwrap();
        e_nulls
            .register_view("v_lt", b.build(f).unwrap(), BUDGET)
            .unwrap()
    };
    let mut s_nulls = ZSetDeltaSlab::new();
    for (id, v) in [
        (1, Value::Null),
        (2, Value::from_i64(3)),
        (3, Value::from_i64(5)),
        (4, Value::from_i64(8)),
    ] {
        s_nulls.push_values(&[Value::from_i64(id), v], 1).unwrap();
    }
    let hn = CommitBatchHeader::new();
    hn.publish_committed(1).unwrap();
    let _ = e_nulls
        .step_committed_deltas(&hn, &[(T_NULLS, &s_nulls)])
        .unwrap();
    let mut dbsp_ne: Vec<Vec<Value>> = e_nulls
        .view_materialized_values(v_ne.view_id())
        .unwrap()
        .into_iter()
        .map(|(vals, _)| vals)
        .collect();
    dbsp_ne.sort();
    let mut dbsp_lt: Vec<Vec<Value>> = e_nulls
        .view_materialized_values(v_lt.view_id())
        .unwrap()
        .into_iter()
        .map(|(vals, _)| vals)
        .collect();
    dbsp_lt.sort();
    assert_eq!(dbsp_ne, sql_ne_rows);
    assert_eq!(dbsp_lt, sql_lt_rows);

    conn.close().unwrap();
}

#[test]
fn n1_incompatible_v1_view_blocks_create_table_drop_preserves_user_tables_and_rejects_leading_zero_v02(
) {
    let dir = tempfile::tempdir().unwrap();
    let v2_path = dir.path().join("n1_v2.db");
    let v1_path = dir.path().join("n1_v1.db");
    let v02_path = dir.path().join("n1_v02.db");

    let io = Arc::new(PlatformIO::new().unwrap());
    let opts_on =
        OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new().with_views(true));
    let opts_off = OpenOptions::new(Arc::new(SqliteDialect)).db_opts(DatabaseOpts::new());

    {
        let db = Database::open(io.clone(), v2_path.to_str().unwrap(), opts_on.clone()).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")
            .unwrap();
        conn.execute("INSERT INTO notes VALUES (1, 'alpha'), (2, 'beta')")
            .unwrap();
        conn.execute("CREATE TABLE sales (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER)")
            .unwrap();
        conn.execute("INSERT INTO sales VALUES (1, 'east', 100)")
            .unwrap();
        conn.execute(
            "CREATE MATERIALIZED VIEW mv_totals AS SELECT region, SUM(amount) AS total FROM sales GROUP BY region",
        )
        .unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();
    }

    let v2_bytes = std::fs::read(&v2_path).unwrap();

    // 1. Leading-zero version `_v02_` MUST fail closed with Corrupt on open (views ON and OFF).
    //    Build a DB with a plain 34-char table (no materialized view) and rewrite its name in
    //    sqlite_schema to `__turso_internal_dbsp_state_v02_mv` (34 bytes) so the ONLY possible
    //    failure is `parse_dbsp_state_table_name` rejecting the non-canonical leading zero.
    {
        const PLACEHOLDER: &str = "a234567890123456789012345678901234";
        const LEADING_ZERO: &str = "__turso_internal_dbsp_state_v02_mv";
        assert_eq!(PLACEHOLDER.len(), LEADING_ZERO.len());

        let seed_path = dir.path().join("n1_v02_seed.db");
        {
            let db =
                Database::open(io.clone(), seed_path.to_str().unwrap(), opts_on.clone()).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            conn.execute(format!(
                "CREATE TABLE {PLACEHOLDER} (id INTEGER PRIMARY KEY)"
            ))
            .unwrap();
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
            conn.close().unwrap();
        }
        let mut v02_bytes = std::fs::read(&seed_path).unwrap();
        let (replacements, pages) = replace_all_same_len(
            &mut v02_bytes,
            PLACEHOLDER.as_bytes(),
            LEADING_ZERO.as_bytes(),
        );
        assert!(
            replacements >= 2,
            "expected >= 2 placeholder occurrences for _v02_ rewrite, got {replacements}"
        );
        recompute_page_checksums(&mut v02_bytes, &pages);
        std::fs::write(&v02_path, &v02_bytes).unwrap();

        for (label, opts) in [("views=on", opts_on.clone()), ("views=off", opts_off)] {
            let res = Database::open(io.clone(), v02_path.to_str().unwrap(), opts);
            assert!(
                matches!(res, Err(LimboError::Corrupt(_))),
                "_v02_ leading-zero DBSP state table must fail closed with Corrupt ({label}), got: {res:?}"
            );
        }
        assert_eq!(
            std::fs::read(&v02_path).unwrap(),
            v02_bytes,
            "Corrupt refusal on _v02_ must not mutate database file"
        );
    }

    // 2. Incompatible v1 view MUST reserve its name in Schema::get_object_type so CREATE TABLE
    //    and CREATE INDEX are refused, and DROP VIEW never touches user tables.
    {
        let mut v1_bytes = v2_bytes;
        let (replacements, pages) = replace_all_same_len(
            &mut v1_bytes,
            b"__turso_internal_dbsp_state_v2_",
            b"__turso_internal_dbsp_state_v1_",
        );
        assert!(replacements >= 2);
        recompute_page_checksums(&mut v1_bytes, &pages);
        std::fs::write(&v1_path, &v1_bytes).unwrap();

        let db = Database::open(io.clone(), v1_path.to_str().unwrap(), opts_on.clone()).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        let create_tbl = conn.execute("CREATE TABLE mv_totals (a INTEGER)");
        assert!(
            matches!(create_tbl, Err(LimboError::ParseError(_))),
            "CREATE TABLE <incompatible v1 view> must be refused with ParseError, got: {create_tbl:?}"
        );
        let create_idx = conn.execute("CREATE INDEX mv_totals ON notes(body)");
        assert!(
            matches!(create_idx, Err(LimboError::ParseError(_))),
            "CREATE INDEX <incompatible v1 view> must be refused with ParseError, got: {create_idx:?}"
        );
        // IF NOT EXISTS is a safe no-op and must not create a colliding table.
        conn.execute("CREATE TABLE IF NOT EXISTS mv_totals (a INTEGER)")
            .unwrap();

        // Separate user table created alongside the v1 view survives DROP VIEW untouched.
        conn.execute("CREATE TABLE user_keep (k INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO user_keep VALUES (11, 'keep1'), (22, 'keep2')")
            .unwrap();

        conn.execute("DROP VIEW mv_totals").unwrap();

        let mut keep_q = conn
            .prepare("SELECT k, v FROM user_keep ORDER BY k")
            .unwrap();
        assert_eq!(
            keep_q.run_collect_rows().unwrap(),
            vec![
                vec![Value::from_i64(11), Value::build_text("keep1")],
                vec![Value::from_i64(22), Value::build_text("keep2")],
            ]
        );
        drop(keep_q);

        let mut notes_q = conn
            .prepare("SELECT id, body FROM notes ORDER BY id")
            .unwrap();
        assert_eq!(
            notes_q.run_collect_rows().unwrap(),
            vec![
                vec![Value::from_i64(1), Value::build_text("alpha")],
                vec![Value::from_i64(2), Value::build_text("beta")],
            ]
        );
        drop(notes_q);

        let mut ic = conn.prepare("PRAGMA integrity_check").unwrap();
        assert_eq!(
            ic.run_collect_rows().unwrap(),
            vec![vec![Value::build_text("ok")]]
        );
        drop(ic);
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();

        // Reopen and re-verify user tables and integrity_check stay clean.
        let db2 = Database::open(io, v1_path.to_str().unwrap(), opts_on).unwrap();
        let conn2 = db2.connect(ConnectOpts::new()).unwrap();
        let mut keep_q2 = conn2
            .prepare("SELECT k, v FROM user_keep ORDER BY k")
            .unwrap();
        assert_eq!(
            keep_q2.run_collect_rows().unwrap(),
            vec![
                vec![Value::from_i64(11), Value::build_text("keep1")],
                vec![Value::from_i64(22), Value::build_text("keep2")],
            ]
        );
        drop(keep_q2);
        let mut ic2 = conn2.prepare("PRAGMA integrity_check").unwrap();
        assert_eq!(
            ic2.run_collect_rows().unwrap(),
            vec![vec![Value::build_text("ok")]]
        );
        drop(ic2);
        conn2.close().unwrap();
    }
}

#[test]
fn n2_keyed_snapshot_envelope_retraction_reregister_fail_closed_and_strict_commit_ts() {
    const BUDGET: u64 = 1 << 20;
    let mut pool = EnvelopeSlabPool::new(64 * 1024, 8).unwrap();

    // --- S1: Keyed snapshot seeds envelope shadow image so UPDATE & DELETE retract cleanly ---
    {
        const T: TableId = 201;
        let k1 = 1u64.to_le_bytes();
        let k2 = 2u64.to_le_bytes();
        let r1a = encode_val_row(&[Value::from_i64(1), Value::build_text("a")]);
        let r1b = encode_val_row(&[Value::from_i64(1), Value::build_text("b")]);
        let r2 = encode_val_row(&[Value::from_i64(2), Value::build_text("c")]);
        let row1_bytes = (k1.len() + r1a.len() + 16) as u64;

        // Envelope budget enforcement during snapshot seeding must be atomic.
        let mut tight_env = DbspEngine::with_envelope_budget(row1_bytes - 1);
        let tight_res = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            tight_env.register_view_with_snapshot(
                "s1_over_env_budget",
                b.build(i).unwrap(),
                BUDGET,
                &[TableSnapshot::new(T, &[SnapshotRow::new(&k1, &r1a)])],
            )
        };
        assert!(
            matches!(tight_res, Err(LimboError::MemoryBudget(_))),
            "keyed snapshot exceeding envelope_budget must return MemoryBudget, got: {tight_res:?}"
        );
        assert_eq!(tight_env.envelope_held_bytes(), 0);

        let mut engine = DbspEngine::new();
        // Boundary checks: duplicate PK and unwatched table are refused with InvalidArgument.
        let dup_pk_res = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine.register_view_with_snapshot(
                "s1_dup_pk",
                b.build(i).unwrap(),
                BUDGET,
                &[TableSnapshot::new(
                    T,
                    &[SnapshotRow::new(&k1, &r1a), SnapshotRow::new(&k1, &r1b)],
                )],
            )
        };
        assert!(matches!(dup_pk_res, Err(LimboError::InvalidArgument(_))));
        assert_eq!(engine.envelope_held_bytes(), 0);

        let unwatched_res = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine.register_view_with_snapshot(
                "s1_unwatched",
                b.build(i).unwrap(),
                BUDGET,
                &[TableSnapshot::new(T + 99, &[SnapshotRow::new(&k1, &r1a)])],
            )
        };
        assert!(matches!(unwatched_res, Err(LimboError::InvalidArgument(_))));
        assert_eq!(engine.envelope_held_bytes(), 0);

        // Register view with keyed snapshot {k1 -> (1, 'a')}.
        let v = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine
                .register_view_with_snapshot(
                    "s1_snap",
                    b.build(i).unwrap(),
                    BUDGET,
                    &[TableSnapshot::new(T, &[SnapshotRow::new(&k1, &r1a)])],
                )
                .unwrap()
        };
        assert_eq!(engine.envelope_held_bytes(), row1_bytes);
        assert_eq!(
            engine.view_materialized_values(v.view_id()).unwrap(),
            vec![(vec![Value::from_i64(1), Value::build_text("a")], 1)]
        );

        // Conflicting snapshot on already-tracked table fails closed; matching snapshot succeeds without double-charge.
        let conflict_res = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine.register_view_with_snapshot(
                "s1_conflict",
                b.build(i).unwrap(),
                BUDGET,
                &[TableSnapshot::new(T, &[SnapshotRow::new(&k2, &r2)])],
            )
        };
        assert!(matches!(conflict_res, Err(LimboError::InvalidArgument(_))));
        assert_eq!(engine.envelope_held_bytes(), row1_bytes);

        let matching_v = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine
                .register_view_with_snapshot(
                    "s1_match",
                    b.build(i).unwrap(),
                    BUDGET,
                    &[TableSnapshot::new(T, &[SnapshotRow::new(&k1, &r1a)])],
                )
                .unwrap()
        };
        assert_eq!(engine.envelope_held_bytes(), row1_bytes);
        assert!(engine.unregister_view(matching_v.view_id()));
        assert_eq!(engine.envelope_held_bytes(), row1_bytes);

        // Envelope UPDATE k1 -> (1, 'b'): must retract (1, 'a') and leave ONLY (1, 'b') (0 ghosts!).
        let env_upd = pool
            .encode(
                2,
                5,
                &[EnvelopeOp::Put {
                    tree: T,
                    key: &k1,
                    value: &r1b,
                }],
            )
            .unwrap();
        let h_upd = CommitBatchHeader::new();
        h_upd.publish_committed(10).unwrap();
        let out_upd = engine
            .ingest_commit_envelope(&h_upd, pool.slice(env_upd).unwrap())
            .unwrap();
        assert!(matches!(
            out_upd,
            StepOutcome::Applied {
                commit_ts: 10,
                views_notified: 1,
                ref view_errors
            } if view_errors.is_empty()
        ));
        assert_eq!(engine.last_commit_ts(), Some(10));
        assert_eq!(
            engine.view_materialized_values(v.view_id()).unwrap(),
            vec![(vec![Value::from_i64(1), Value::build_text("b")], 1)]
        );

        // Envelope DELETE k1: must retract (1, 'b') and return to [] with 0 held envelope bytes!
        let env_del = pool
            .encode(3, 10, &[EnvelopeOp::Remove { tree: T, key: &k1 }])
            .unwrap();
        let h_del = CommitBatchHeader::new();
        h_del.publish_committed(20).unwrap();
        let out_del = engine
            .ingest_commit_envelope(&h_del, pool.slice(env_del).unwrap())
            .unwrap();
        assert!(matches!(
            out_del,
            StepOutcome::Applied {
                commit_ts: 20,
                views_notified: 1,
                ref view_errors
            } if view_errors.is_empty()
        ));
        assert_eq!(engine.view_status(v.view_id()), Some(ViewStatus::Active));
        assert!(engine
            .view_materialized_values(v.view_id())
            .unwrap()
            .is_empty());
        assert_eq!(engine.envelope_held_bytes(), 0);
    }

    // --- S2: Unregister last watcher -> register_view fails closed; keyed snapshot recovers ---
    {
        const T: TableId = 202;
        let mut engine = DbspEngine::new();
        let v1 = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine
                .register_view("s2_first", b.build(i).unwrap(), BUDGET)
                .unwrap()
        };
        let k1 = 1u64.to_le_bytes();
        let k2 = 2u64.to_le_bytes();
        let r1 = encode_val_row(&[Value::from_i64(1)]);
        let r2 = encode_val_row(&[Value::from_i64(2)]);

        let env1 = pool
            .encode(
                1,
                0,
                &[
                    EnvelopeOp::Put {
                        tree: T,
                        key: &k1,
                        value: &r1,
                    },
                    EnvelopeOp::Put {
                        tree: T,
                        key: &k2,
                        value: &r2,
                    },
                ],
            )
            .unwrap();
        let h1 = CommitBatchHeader::new();
        h1.publish_committed(10).unwrap();
        engine
            .ingest_commit_envelope(&h1, pool.slice(env1).unwrap())
            .unwrap();
        assert_eq!(engine.last_commit_ts(), Some(10));

        assert!(engine.unregister_view(v1.view_id()));
        assert_eq!(engine.envelope_held_bytes(), 0);

        // Snapshotless register_view after commits on an untracked table MUST fail closed.
        let rereg_err = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine.register_view("s2_reregistered", b.build(i).unwrap(), BUDGET)
        };
        assert!(
            matches!(rereg_err, Err(LimboError::InvalidArgument(ref msg)) if msg.contains("register_view_with_snapshot")),
            "register_view on untracked table after commits must fail closed with InvalidArgument, got: {rereg_err:?}"
        );
        assert_eq!(engine.envelope_held_bytes(), 0);

        // Re-registering with the keyed snapshot restores full tracking and exact retraction.
        let v2 = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine
                .register_view_with_snapshot(
                    "s2_reregistered_snap",
                    b.build(i).unwrap(),
                    BUDGET,
                    &[TableSnapshot::new(
                        T,
                        &[SnapshotRow::new(&k1, &r1), SnapshotRow::new(&k2, &r2)],
                    )],
                )
                .unwrap()
        };
        assert_eq!(
            engine.view_materialized_values(v2.view_id()).unwrap(),
            vec![(vec![Value::from_i64(1)], 1), (vec![Value::from_i64(2)], 1),]
        );
        assert!(engine.envelope_held_bytes() > 0);

        let env2 = pool
            .encode(2, 10, &[EnvelopeOp::Remove { tree: T, key: &k2 }])
            .unwrap();
        let h2 = CommitBatchHeader::new();
        h2.publish_committed(20).unwrap();
        engine
            .ingest_commit_envelope(&h2, pool.slice(env2).unwrap())
            .unwrap();
        assert_eq!(
            engine.view_materialized_values(v2.view_id()).unwrap(),
            vec![(vec![Value::from_i64(1)], 1)]
        );

        // Explicit empty snapshot for an untracked table after commits is accepted.
        assert!(engine.unregister_view(v2.view_id()));
        let v_empty = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine
                .register_view_with_snapshot(
                    "s2_empty_explicit",
                    b.build(i).unwrap(),
                    BUDGET,
                    &[TableSnapshot::new(T, &[])],
                )
                .unwrap()
        };
        assert!(engine
            .view_materialized_values(v_empty.view_id())
            .unwrap()
            .is_empty());
    }

    // --- Strict monotonic commit_ts (duplicate ts rejected) + unkeyed delta invalidation ---
    {
        const T: TableId = 203;
        let mut engine = DbspEngine::new();
        let v = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine
                .register_view("v_mono", b.build(i).unwrap(), BUDGET)
                .unwrap()
        };
        let mut slab = ZSetDeltaSlab::new();
        slab.push_values(&[Value::from_i64(7)], 1).unwrap();
        let h1 = CommitBatchHeader::new();
        h1.publish_committed(100).unwrap();
        engine.step_committed_deltas(&h1, &[(T, &slab)]).unwrap();
        assert_eq!(engine.last_commit_ts(), Some(100));

        // Duplicate commit_ts == 100 in step_committed_deltas MUST fail with InvalidArgument (no double-apply!).
        let h_dup = CommitBatchHeader::new();
        h_dup.publish_committed(100).unwrap();
        let dup_res = engine.step_committed_deltas(&h_dup, &[(T, &slab)]);
        assert!(
            matches!(dup_res, Err(LimboError::InvalidArgument(_))),
            "duplicate commit_ts in step_committed_deltas must be rejected with InvalidArgument, got: {dup_res:?}"
        );
        assert_eq!(
            engine.view_materialized_values(v.view_id()).unwrap(),
            vec![(vec![Value::from_i64(7)], 1)]
        );

        // After unkeyed step_committed_deltas on T, snapshotless register_view AND envelope ingestion fail closed.
        let unkeyed_reg = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine.register_view("v_unkeyed_late", b.build(i).unwrap(), BUDGET)
        };
        assert!(matches!(unkeyed_reg, Err(LimboError::InvalidArgument(_))));

        let k1 = 1u64.to_le_bytes();
        let r1 = encode_val_row(&[Value::from_i64(7)]);
        let env_bad = pool
            .encode(1, 50, &[EnvelopeOp::Remove { tree: T, key: &k1 }])
            .unwrap();
        let h2 = CommitBatchHeader::new();
        h2.publish_committed(200).unwrap();
        let env_unkeyed_res = engine.ingest_commit_envelope(&h2, pool.slice(env_bad).unwrap());
        assert!(
            matches!(env_unkeyed_res, Err(LimboError::InvalidArgument(_))),
            "ingest_commit_envelope on unkeyed-delta table must fail closed, got: {env_unkeyed_res:?}"
        );
        // Refusal did not advance last_commit_ts.
        assert_eq!(engine.last_commit_ts(), Some(100));

        // Re-seeding with a keyed snapshot restores envelope ingestion, and duplicate ts is rejected there too.
        let v_reseeded = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine
                .register_view_with_snapshot(
                    "v_reseeded",
                    b.build(i).unwrap(),
                    BUDGET,
                    &[TableSnapshot::new(T, &[SnapshotRow::new(&k1, &r1)])],
                )
                .unwrap()
        };
        let env_ok = pool
            .encode(2, 100, &[EnvelopeOp::Remove { tree: T, key: &k1 }])
            .unwrap();
        engine
            .ingest_commit_envelope(&h2, pool.slice(env_ok).unwrap())
            .unwrap();
        assert_eq!(engine.last_commit_ts(), Some(200));
        assert!(engine
            .view_materialized_values(v_reseeded.view_id())
            .unwrap()
            .is_empty());

        let h2_dup = CommitBatchHeader::new();
        h2_dup.publish_committed(200).unwrap();
        let env_dup = pool
            .encode(
                3,
                150,
                &[EnvelopeOp::Put {
                    tree: T,
                    key: &k1,
                    value: &r1,
                }],
            )
            .unwrap();
        assert!(matches!(
            engine.ingest_commit_envelope(&h2_dup, pool.slice(env_dup).unwrap()),
            Err(LimboError::InvalidArgument(_))
        ));
    }

    // --- Atomic envelope_budget refusal: last_commit_ts does NOT advance; retry at same ts succeeds ---
    {
        const T: TableId = 204;
        let k1 = 1u64.to_le_bytes();
        let k2 = 2u64.to_le_bytes();
        let r1 = encode_val_row(&[Value::from_i64(1), Value::build_text("x")]);
        let r2 = encode_val_row(&[Value::from_i64(2), Value::build_text("y")]);
        let one_row_budget = (k1.len() + r1.len() + 16) as u64;

        let mut engine = DbspEngine::with_envelope_budget(one_row_budget);
        let v = {
            let mut b = StreamPlanBuilder::new();
            let i = b.input(T);
            engine
                .register_view("v_atomic", b.build(i).unwrap(), BUDGET)
                .unwrap()
        };
        let env_over = pool
            .encode(
                1,
                0,
                &[
                    EnvelopeOp::Put {
                        tree: T,
                        key: &k1,
                        value: &r1,
                    },
                    EnvelopeOp::Put {
                        tree: T,
                        key: &k2,
                        value: &r2,
                    },
                ],
            )
            .unwrap();
        let h10 = CommitBatchHeader::new();
        h10.publish_committed(10).unwrap();
        assert!(matches!(
            engine.ingest_commit_envelope(&h10, pool.slice(env_over).unwrap()),
            Err(LimboError::MemoryBudget(_))
        ));
        assert_eq!(engine.last_commit_ts(), None);
        assert_eq!(engine.envelope_held_bytes(), 0);
        assert!(engine
            .view_materialized_values(v.view_id())
            .unwrap()
            .is_empty());

        // Retry a fitting envelope at the same commit_ts=10 succeeds and advances watermark.
        let env_fit = pool
            .encode(
                1,
                0,
                &[EnvelopeOp::Put {
                    tree: T,
                    key: &k1,
                    value: &r1,
                }],
            )
            .unwrap();
        engine
            .ingest_commit_envelope(&h10, pool.slice(env_fit).unwrap())
            .unwrap();
        assert_eq!(engine.last_commit_ts(), Some(10));
        assert_eq!(engine.envelope_held_bytes(), one_row_budget);
        assert_eq!(
            engine.view_materialized_values(v.view_id()).unwrap(),
            vec![(vec![Value::from_i64(1), Value::build_text("x")], 1)]
        );
    }
}

#[test]
fn n2_envelope_differential_midstream_snapshot_and_reregister_vs_sql_oracle() {
    const T_ITEMS: TableId = 301;
    const BUDGET: u64 = 1 << 20;

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("env_diff_oracle.db");
    let io = Arc::new(PlatformIO::new().unwrap());
    let db = Database::open(
        io,
        db_path.to_str().unwrap(),
        OpenOptions::new(Arc::new(SqliteDialect)),
    )
    .unwrap();
    let conn = db.connect(ConnectOpts::new()).unwrap();
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, grp TEXT, amt INTEGER)")
        .unwrap();

    let mut engine = DbspEngine::new();
    let mut pool = EnvelopeSlabPool::new(128 * 1024, 16).unwrap();

    // Seed initial pre-existing rows into SQL oracle and hydrate first view via keyed snapshot!
    let mut live: BTreeMap<i64, (&'static str, i64)> = BTreeMap::new();
    let groups = ["alpha", "beta", "gamma"];
    for id in 1..=6i64 {
        let grp = groups[(id as usize) % groups.len()];
        let amt = id * 10;
        conn.execute(format!("INSERT INTO items VALUES ({id}, '{grp}', {amt})"))
            .unwrap();
        live.insert(id, (grp, amt));
    }

    let build_agg_plan = || {
        let mut b = StreamPlanBuilder::new();
        let i = b.input(T_ITEMS);
        let a = b
            .aggregate(i, vec![1], vec![StreamAgg::CountAll, StreamAgg::Sum(2)])
            .unwrap();
        b.build(a).unwrap()
    };

    let make_owned_snap = |live: &BTreeMap<i64, (&'static str, i64)>| -> Vec<(Vec<u8>, Vec<u8>)> {
        live.iter()
            .map(|(&id, &(grp, amt))| {
                (
                    id.to_le_bytes().to_vec(),
                    encode_val_row(&[
                        Value::from_i64(id),
                        Value::build_text(grp),
                        Value::from_i64(amt),
                    ]),
                )
            })
            .collect()
    };

    let init_owned = make_owned_snap(&live);
    let init_rows: Vec<SnapshotRow<'_>> = init_owned
        .iter()
        .map(|(k, r)| SnapshotRow::new(k.as_slice(), r.as_slice()))
        .collect();
    let mut active_view = engine
        .register_view_with_snapshot(
            "v_env_agg_0",
            build_agg_plan(),
            BUDGET,
            &[TableSnapshot::new(T_ITEMS, &init_rows)],
        )
        .unwrap();

    let assert_matches_sql = |engine: &DbspEngine, view_id: u64, step: usize| {
        let mut stmt = conn
            .prepare("SELECT grp, COUNT(*), SUM(amt) FROM items GROUP BY grp ORDER BY grp")
            .unwrap();
        let expected = stmt.run_collect_rows().unwrap();
        let mut got: Vec<Vec<Value>> = engine
            .view_materialized_values(view_id)
            .unwrap()
            .into_iter()
            .map(|(vals, w)| {
                assert_eq!(w, 1, "step {step}: aggregate row multiplicity must be 1");
                vals
            })
            .collect();
        got.sort();
        assert_eq!(
            got, expected,
            "step {step}: envelope-fed DBSP view diverged from live SQL oracle"
        );
    };

    assert_matches_sql(&engine, active_view.view_id(), 0);

    let mut rng = ChaCha8Rng::seed_from_u64(0xE17E_2026);
    let mut ts = 10u64;
    for step in 1..=80usize {
        let id = rng.random_range(1i64..=12i64);
        let action = rng.random_range(0u8..3u8);
        let key = id.to_le_bytes();
        let env_handle = if action == 0 && live.contains_key(&id) {
            conn.execute(format!("DELETE FROM items WHERE id = {id}"))
                .unwrap();
            live.remove(&id);
            pool.encode(
                step as u64,
                ts - 5,
                &[EnvelopeOp::Remove {
                    tree: T_ITEMS,
                    key: &key,
                }],
            )
            .unwrap()
        } else {
            let grp = groups[rng.random_range(0..groups.len())];
            let amt = rng.random_range(-50i64..=150i64);
            if live.contains_key(&id) {
                conn.execute(format!(
                    "UPDATE items SET grp = '{grp}', amt = {amt} WHERE id = {id}"
                ))
                .unwrap();
            } else {
                conn.execute(format!("INSERT INTO items VALUES ({id}, '{grp}', {amt})"))
                    .unwrap();
            }
            live.insert(id, (grp, amt));
            let row = encode_val_row(&[
                Value::from_i64(id),
                Value::build_text(grp),
                Value::from_i64(amt),
            ]);
            pool.encode(
                step as u64,
                ts - 5,
                &[EnvelopeOp::Put {
                    tree: T_ITEMS,
                    key: &key,
                    value: &row,
                }],
            )
            .unwrap()
        };
        let hdr = CommitBatchHeader::new();
        hdr.publish_committed(ts).unwrap();
        let out = engine
            .ingest_commit_envelope(&hdr, pool.slice(env_handle).unwrap())
            .unwrap();
        assert!(matches!(
            out,
            StepOutcome::Applied { ref view_errors, .. } if view_errors.is_empty()
        ));
        assert_matches_sql(&engine, active_view.view_id(), step);

        // At steps 25 and 55, unregister sole watcher, verify snapshotless register_view refuses,
        // then re-register with keyed snapshot and keep verifying envelope UPDATE/DELETE!
        if step == 25 || step == 55 {
            assert!(engine.unregister_view(active_view.view_id()));
            assert_eq!(engine.envelope_held_bytes(), 0);
            assert!(matches!(
                engine.register_view("v_must_fail", build_agg_plan(), BUDGET),
                Err(LimboError::InvalidArgument(_))
            ));
            let owned = make_owned_snap(&live);
            let rows: Vec<SnapshotRow<'_>> = owned
                .iter()
                .map(|(k, r)| SnapshotRow::new(k.as_slice(), r.as_slice()))
                .collect();
            active_view = engine
                .register_view_with_snapshot(
                    format!("v_env_agg_{step}"),
                    build_agg_plan(),
                    BUDGET,
                    &[TableSnapshot::new(T_ITEMS, &rows)],
                )
                .unwrap();
            assert_matches_sql(&engine, active_view.view_id(), step);
        }
        ts += 10;
    }

    conn.close().unwrap();
}
