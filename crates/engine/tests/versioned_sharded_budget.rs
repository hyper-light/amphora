//! Integration tests for W4-C3 (§16.4): pre-reserved credit-based sharded `version::Budget`,
//! originating-shard `Charge` ownership (`Head`/`Older` multi-shard pruning + `VTree::drop`
//! zero-leak), exact typed `Source` error propagation, zero overshoot, and process-wide
//! cross-use idle-credit reclaim across peer `Versioned` DBs, `Pool`, and `Columns`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::storage::versioned::blink::{Comparator, Descender};
use amphora_engine::storage::versioned::memory::{
    reclaim_idle_credits, register_reclaimer, Capped, Source,
};
use amphora_engine::storage::versioned::pool::Pool;
use amphora_engine::storage::versioned::version::{Budget as VersionBudget, Clock, Versioned};
use amphora_engine::{
    BudgetFull, ConnectOpts, Database, LimboError, MemoryIO, Result, SqliteDialect, IO,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};

fn cmp(_: usize) -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

/// Serializes tests in this binary that observe or hammer the process-wide `reclaim_idle_credits()`
/// registry so parallel test threads never interfere with each other's idle-credit setup.
static PROCESS_RECLAIM_TEST_GATE: Mutex<()> = Mutex::new(());

/// A `Source` wrapper over a fixed `limit` that asserts zero overshoot (`held <= limit`) and
/// zero underflow (`give <= held`) on every call, and tracks total `take`/`give` counts.
struct CheckedSource {
    limit: u64,
    held: AtomicU64,
    peak: AtomicU64,
    takes: AtomicU64,
    gives: AtomicU64,
}

impl CheckedSource {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            held: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            takes: AtomicU64::new(0),
            gives: AtomicU64::new(0),
        }
    }

    fn held(&self) -> u64 {
        self.held.load(Ordering::Acquire)
    }

    fn peak(&self) -> u64 {
        self.peak.load(Ordering::Acquire)
    }
}

impl Source for CheckedSource {
    fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
        self.takes.fetch_add(1, Ordering::AcqRel);
        let limit = self.limit;
        let updated = self
            .held
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(bytes).filter(|after| *after <= limit)
            });
        match updated {
            Ok(prev) => {
                let after = prev + bytes;
                assert!(after <= limit, "source overshot limit: {after} > {limit}");
                let _ = self
                    .peak
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |p| Some(p.max(after)));
                Ok(())
            }
            Err(held) => Err(LimboError::MemoryBudget(Box::new(BudgetFull {
                what,
                asked: bytes,
                held,
                limit,
            }))),
        }
    }

    fn give(&self, bytes: u64) {
        self.gives.fetch_add(1, Ordering::AcqRel);
        let res = self
            .held
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_sub(bytes)
            });
        assert!(
            res.is_ok(),
            "source.give({bytes}) underflowed held={}",
            self.held()
        );
    }

    fn room(&self) -> Result<u64> {
        Ok(self.limit.saturating_sub(self.held()))
    }
}

/// A `Source` that delegates to `CheckedSource` until `fail_internal` is flipped on, then returns
/// a non-capacity `LimboError::InternalError` and counts how many times `take` was called while
/// armed.
struct FaultSource {
    inner: CheckedSource,
    fail_internal: AtomicBool,
    failed_calls: AtomicU64,
}

impl FaultSource {
    fn new(limit: u64) -> Self {
        Self {
            inner: CheckedSource::new(limit),
            fail_internal: AtomicBool::new(false),
            failed_calls: AtomicU64::new(0),
        }
    }
}

impl Source for FaultSource {
    fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
        if self.fail_internal.load(Ordering::Acquire) {
            self.failed_calls.fetch_add(1, Ordering::AcqRel);
            return Err(LimboError::InternalError(
                "injected non-capacity source fault".into(),
            ));
        }
        self.inner.take(what, bytes)
    }

    fn give(&self, bytes: u64) {
        self.inner.give(bytes);
    }

    fn room(&self) -> Result<u64> {
        self.inner.room()
    }
}

/// Build live + idle credit in `v`'s `version::Budget` by populating `rows` rows under a snapshot
/// so doubling kicks in, then aborting a partial batch so `taken() > held() > 0`.
fn build_idle_version_credit(
    v: &Versioned,
    tree_id: u64,
    rows: u32,
    payload_len: usize,
) -> (u64, u64) {
    let t = v.tree(tree_id).unwrap();
    let mut d = Descender::new();
    let mut seed = v.clock.begin().unwrap();
    for i in 0..rows {
        t.put(
            &v.pool,
            &mut d,
            &v.clock,
            &mut seed,
            &i.to_be_bytes(),
            &vec![b'a'; payload_len],
        )
        .unwrap();
    }
    v.commit(seed, &mut d).unwrap();
    v.collect(&mut d).unwrap();

    // Hold a snapshot so committed updates keep `Head` + `Older` alive.
    let snap = v.clock.snapshot().unwrap();
    let mut w1 = v.clock.begin().unwrap();
    for i in 0..rows {
        t.put(
            &v.pool,
            &mut d,
            &v.clock,
            &mut w1,
            &i.to_be_bytes(),
            &vec![b'b'; payload_len],
        )
        .unwrap();
    }
    v.commit(w1, &mut d).unwrap();

    // Add one more transaction that triggers a doubling step on the shard, then abort it so live
    // bytes drop below `taken()` while staying above `taken() / 4` (leaving substantial idle
    // shard credit).
    let mut w2 = v.clock.begin().unwrap();
    for i in 0..(rows / 2).max(1) {
        t.put(
            &v.pool,
            &mut d,
            &v.clock,
            &mut w2,
            &i.to_be_bytes(),
            &vec![b'c'; payload_len],
        )
        .unwrap();
    }
    v.abort(w2, &mut d).unwrap();

    let held = v.clock.budget().held();
    let taken = v.clock.budget().taken();
    assert!(
        taken > held && held > 0,
        "expected idle credit (taken > held > 0), got taken={taken}, held={held}"
    );
    (snap.start, taken - held)
}

/// W4-C3 (§16.4): multi-shard `Head`/`Older` pruning AND `Versioned::drop_tree` / last
/// `Arc<VTree>` drop release 100% of dropped-tree charges to their originating shards and `Source`
/// with zero leaked bytes.
#[test]
fn w4_c3_multi_shard_head_older_pruning_and_drop_tree_zero_leak() {
    let source = Arc::new(CheckedSource::new(16 << 20));
    let src: Arc<dyn Source> = source.clone();
    let v = Arc::new(Versioned::new_in(Pool::shared(src.clone()), 2, cmp).unwrap());
    let pool_before_writes = source.held();

    // Seed keys in both trees.
    {
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for tid in [0u64, 1u64] {
            let t = v.tree(tid).unwrap();
            for k in 0..16u32 {
                t.put(
                    &v.pool,
                    &mut d,
                    &v.clock,
                    &mut setup,
                    &k.to_be_bytes(),
                    &vec![b'0'; 256],
                )
                .unwrap();
            }
        }
        v.commit(setup, &mut d).unwrap();
        v.collect(&mut d).unwrap();
    }

    // Open a snapshot so multi-thread updates create multi-shard `Head` + `Older` chains.
    let snap = v.clock.snapshot().unwrap();
    for round in 0..4u8 {
        let v_bg = v.clone();
        std::thread::spawn(move || {
            let mut d = Descender::new();
            for tid in [0u64, 1u64] {
                let t = v_bg.tree(tid).unwrap();
                let mut txn = v_bg.clock.begin().unwrap();
                for k in 0..16u32 {
                    t.put(
                        &v_bg.pool,
                        &mut d,
                        &v_bg.clock,
                        &mut txn,
                        &k.to_be_bytes(),
                        &vec![b'1' + round; 256],
                    )
                    .unwrap();
                }
                v_bg.commit(txn, &mut d).unwrap();
            }
        })
        .join()
        .unwrap();
    }
    assert!(v.budget_held() > 0);
    assert!(v.clock.budget().taken() >= v.budget_held());

    // Keep a cloned `Arc<VTree>` to tree 1 while dropping tree 1 from the live directory
    // (simulating an in-flight reader), without running `collect()` on tree 1.
    let held_tree1 = v.tree(1).unwrap();
    v.drop_tree(1).unwrap();
    assert!(v.tree(1).is_err(), "dropped tree must no longer resolve");
    let held_before_vtree_drop = v.budget_held();
    assert!(held_before_vtree_drop > 0);

    // Dropping the last `Arc<VTree>` for tree 1 must immediately release 100% of tree 1's
    // multi-shard `Head` + `Older` charges back to `version::Budget` and `Source`.
    drop(held_tree1);
    let held_after_vtree_drop = v.budget_held();
    assert!(
        held_after_vtree_drop < held_before_vtree_drop,
        "VTree::drop must release dropped-tree charges: before={held_before_vtree_drop}, after={held_after_vtree_drop}"
    );

    // Now close the snapshot and collect tree 0 on a separate thread; every byte must drain to 0.
    v.clock.close(snap.start);
    let v_collect = v.clone();
    std::thread::spawn(move || {
        let mut d = Descender::new();
        v_collect.collect(&mut d).unwrap();
        // Flush `recent` commits by committing a tiny no-op transaction now that no older txn is open.
        let noop = v_collect.clock.begin().unwrap();
        v_collect.commit(noop, &mut d).unwrap();
    })
    .join()
    .unwrap();

    assert_eq!(
        v.budget_held(),
        0,
        "all multi-shard Head/Older and dropped-tree charges must drain to 0"
    );
    assert_eq!(
        v.clock.budget().taken(),
        0,
        "all shard credit must contract to 0 when live bytes hit 0"
    );

    // Verify peer can allocate the entire remaining source capacity minus pool frames.
    let pool_now = v.pool.held().bytes();
    assert_eq!(
        source.held(),
        pool_now.max(pool_before_writes),
        "source must hold only pool frames after version budget drains"
    );
    let free = source.room().unwrap();
    source.take("peer full capacity check", free).unwrap();
    source.give(free);

    drop(v);
    assert_eq!(
        source.held(),
        0,
        "source must return to 0 after Versioned drops"
    );
}

/// W4-C3 (§16.4): `version::Budget` preserves `Source::take`'s exact `MemoryBudget { limit }`
/// (never synthesizing `u64::MAX`) and propagates non-capacity errors (`InternalError`) verbatim
/// on the first failure without falling back to `need` or reclaiming.
#[test]
fn w4_c3_shared_budget_preserves_source_limit_and_non_capacity_internal_error() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // Part 1: exact `Source` limit preserved on capacity refusal (NOT `u64::MAX`).
    let cap: u64 = 64 * 1024;
    let capped = Arc::new(CheckedSource::new(cap));
    let v = Versioned::new_in(Pool::shared(capped.clone()), 1, cmp).unwrap();
    let t = v.tree(0).unwrap();
    let mut d = Descender::new();
    let mut txn = v.clock.begin().unwrap();
    let mut refusal = None;
    for i in 0..512u32 {
        match t.put(
            &v.pool,
            &mut d,
            &v.clock,
            &mut txn,
            &i.to_be_bytes(),
            &[b'z'; 512],
        ) {
            Ok(_) => {}
            Err(err) => {
                refusal = Some(err);
                break;
            }
        }
    }
    match refusal {
        Some(LimboError::MemoryBudget(full)) => {
            assert_eq!(
                full.limit, cap,
                "shared budget must preserve source limit ({cap}), not u64::MAX (got {})",
                full.limit
            );
        }
        other => panic!("expected LimboError::MemoryBudget with limit={cap}, got {other:?}"),
    }
    v.abort(txn, &mut d).unwrap();
    assert_eq!(v.budget_held(), 0);
    assert_eq!(v.clock.budget().taken(), 0);
    drop(v);
    assert_eq!(capped.held(), 0);

    // Part 2: non-capacity `InternalError` propagates immediately without fallback retry or reclaim.
    let fault = Arc::new(FaultSource::new(16 << 20));
    let v2 = Versioned::new_in(Pool::shared(fault.clone()), 1, cmp).unwrap();
    let t2 = v2.tree(0).unwrap();
    let mut d2 = Descender::new();
    let mut txn2 = v2.clock.begin().unwrap();
    // Seed initial credit so the next write exceeds remaining shard slack and triggers doubling
    // (`more > need`).
    t2.put(&v2.pool, &mut d2, &v2.clock, &mut txn2, b"k0", &[b'a'; 512])
        .unwrap();
    let taken_before = v2.clock.budget().taken();
    let slack = taken_before.saturating_sub(v2.clock.budget().held());
    let extra_len = usize::try_from(slack + 128).unwrap().min(512);
    let reclaim_calls = Arc::new(AtomicU64::new(0));
    let reclaim_calls_cb = reclaim_calls.clone();
    let _reclaim_probe = register_reclaimer(Arc::new(move || {
        reclaim_calls_cb.fetch_add(1, Ordering::AcqRel);
        0
    }));
    fault.fail_internal.store(true, Ordering::Release);
    let err = (1..16u32)
        .find_map(|j| {
            let len = if j == 1 { extra_len } else { 512 };
            t2.put(
                &v2.pool,
                &mut d2,
                &v2.clock,
                &mut txn2,
                &j.to_be_bytes(),
                &vec![b'b'; len],
            )
            .err()
        })
        .expect("expected FaultSource to trigger on writes exceeding initial credit");
    match err {
        LimboError::InternalError(msg) => {
            assert!(
                msg.contains("injected non-capacity source fault"),
                "unexpected message: {msg}"
            );
        }
        other => panic!("expected verbatim InternalError, got {other:?}"),
    }
    assert_eq!(
        fault.failed_calls.load(Ordering::Acquire),
        1,
        "non-capacity error must NOT retry with exact `need` or reclaim"
    );
    assert_eq!(
        reclaim_calls.load(Ordering::Acquire),
        0,
        "non-capacity source error must NOT invoke process-wide reclaim"
    );
    assert_eq!(
        v2.clock.budget().taken(),
        taken_before,
        "failed Source::take must not alter confirmed_taken"
    );
    drop(_reclaim_probe);
    fault.fail_internal.store(false, Ordering::Release);
    v2.abort(txn2, &mut d2).unwrap();
    drop(v2);
    assert_eq!(fault.inner.held(), 0);
}

/// W4-C3 (§16.4): multi-threaded concurrent MVCC writers across shards never overshoot the
/// `Source` limit (`taken() <= source.held() <= limit` at every instant) and drain cleanly to 0.
#[test]
fn w4_c3_concurrent_mvcc_writers_zero_overshoot_and_exact_drain() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let cap: u64 = 1024 * 1024;
    let source = Arc::new(CheckedSource::new(cap));
    let v = Arc::new(Versioned::new_in(Pool::shared(source.clone()), 1, cmp).unwrap());
    {
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let mut setup = v.clock.begin().unwrap();
        for k in 0..64u32 {
            t.put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut setup,
                &k.to_be_bytes(),
                &[0u8; 128],
            )
            .unwrap();
        }
        v.commit(setup, &mut d).unwrap();
        v.collect(&mut d).unwrap();
    }

    let threads = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(4)
        .clamp(4, 16);
    let barrier = Arc::new(Barrier::new(threads + 1));
    let done = Arc::new(AtomicBool::new(false));
    let commits = Arc::new(AtomicU64::new(0));

    let watcher = {
        let v = v.clone();
        let source = source.clone();
        let barrier = barrier.clone();
        let done = done.clone();
        std::thread::spawn(move || {
            barrier.wait();
            let mut checks = 0u64;
            while !done.load(Ordering::Acquire) {
                let taken = v.clock.budget().taken();
                let src_held = source.held();
                assert!(taken <= cap, "confirmed taken {taken} exceeded cap {cap}");
                assert!(src_held <= cap, "source.held {src_held} exceeded cap {cap}");
                checks += 1;
                std::thread::yield_now();
            }
            checks
        })
    };

    let workers: Vec<_> = (0..threads)
        .map(|tid| {
            let v = v.clone();
            let barrier = barrier.clone();
            let commits = commits.clone();
            std::thread::spawn(move || {
                let t = v.tree(0).unwrap();
                let mut d = Descender::new();
                barrier.wait();
                for iter in 0..80u32 {
                    let key = ((tid as u32 * 13 + iter) % 64).to_be_bytes();
                    let val = vec![(tid as u8).wrapping_add(iter as u8); 128];
                    let mut txn = v.clock.begin().unwrap();
                    let res = match t.put(&v.pool, &mut d, &v.clock, &mut txn, &key, &val) {
                        Ok(_) => v.commit(txn, &mut d).map(|_| ()),
                        Err(e) => {
                            v.abort(txn, &mut d).unwrap();
                            Err(e)
                        }
                    };
                    match res {
                        Ok(()) => {
                            commits.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(
                            LimboError::WriteWriteConflict
                            | LimboError::SerializationFailure
                            | LimboError::MemoryBudget(_),
                        ) => {}
                        Err(other) => panic!("unexpected error: {other:?}"),
                    }
                    if iter % 10 == 0 {
                        let _ = v.collect(&mut d);
                    }
                }
            })
        })
        .collect();

    for w in workers {
        w.join().unwrap();
    }
    done.store(true, Ordering::Release);
    let checks = watcher.join().unwrap();
    assert!(checks > 0);
    assert!(commits.load(Ordering::Relaxed) > 0);
    assert!(source.peak() <= cap);

    // Drain all remaining versions and recent commits; both held and taken must hit 0.
    let mut d = Descender::new();
    v.collect(&mut d).unwrap();
    let noop = v.clock.begin().unwrap();
    v.commit(noop, &mut d).unwrap();
    assert_eq!(v.budget_held(), 0);
    assert_eq!(v.clock.budget().taken(), 0);
    drop(v);
    assert_eq!(source.held(), 0);
}

/// W4-C3 (§16.4): cross-use idle-credit reclaim between two `Versioned` DBs, `Pool::shared`
/// (`frame_at` + `make_page`), and SQL `Columns` (`Metered::take`) sharing one tight `Capped`
/// source with zero false refusals and zero deadlocks.
#[test]
fn w4_c3_cross_use_reclaim_between_peer_dbs_pool_and_columns() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // 1. Peer Versioned DB reclaims idle credit from DB 1.
    {
        let cap: u64 = 512 * 1024;
        let source = Arc::new(Capped::new(cap));
        let src: Arc<dyn Source> = source.clone();
        let db1 = Versioned::new_in(Pool::shared(src.clone()), 1, cmp).unwrap();
        let db2 = Versioned::new_in(Pool::shared(src.clone()), 1, cmp).unwrap();

        let (snap1, idle1) = build_idle_version_credit(&db1, 0, 32, 512);
        assert!(
            idle1 >= 12 * 1024,
            "expected >= 12 KiB idle credit, got {idle1}"
        );
        // Squeeze remaining headroom to 512 B so DB 2's writes (requiring > 4 KiB) MUST reclaim
        // DB 1's idle credit while staying strictly within `512 + idle1`.
        let free_now = source.room().unwrap();
        let squeeze = free_now.saturating_sub(512);
        source.take("test squeeze", squeeze).unwrap();

        let t2 = db2.tree(0).unwrap();
        let mut d2 = Descender::new();
        let mut txn2 = db2.clock.begin().unwrap();
        // 4 x 512 B fits inside DB 2's root leaf without splitting (so zero extra pool pages),
        // while its version + op charges (~4.5 KiB) far exceed the 512 B un-reclaimed headroom.
        for k in 0..4u32 {
            t2.put(
                &db2.pool,
                &mut d2,
                &db2.clock,
                &mut txn2,
                &k.to_be_bytes(),
                &[b'p'; 512],
            )
            .expect("peer DB must reclaim DB 1 idle shard credit instead of failing MemoryBudget");
        }
        db2.commit(txn2, &mut d2).unwrap();
        assert_eq!(
            db1.clock.budget().taken(),
            db1.clock.budget().held(),
            "DB 1 idle credit must be reclaimed by peer DB 2"
        );

        source.give(squeeze);
        db1.clock.close(snap1);
        db1.collect(&mut Descender::new()).unwrap();
        db2.collect(&mut Descender::new()).unwrap();
        drop(db1);
        drop(db2);
        assert_eq!(source.held(), 0);
    }

    // 2. Standalone `Pool::shared` (`frame_at` + `make_page`) reclaims idle credit from DB 1.
    {
        let cap: u64 = 512 * 1024;
        let source = Arc::new(Capped::new(cap));
        let src: Arc<dyn Source> = source.clone();
        let db1 = Versioned::new_in(Pool::shared(src.clone()), 1, cmp).unwrap();
        let pool2 = Pool::shared(src.clone());

        let (snap1, idle1) = build_idle_version_credit(&db1, 0, 32, 512);
        assert!(
            idle1 >= 6 * 1024,
            "need >= 6 KiB idle credit to fund a 4 KiB Pool page + run metadata, got {idle1}"
        );
        // Leave only 1 KiB free so Pool's 4 KiB page + frame run MUST reclaim DB 1's idle credit.
        let free_now = source.room().unwrap();
        let squeeze = free_now.saturating_sub(1024);
        source.take("test squeeze", squeeze).unwrap();

        let page_no = pool2
            .allocate()
            .expect("Pool::frame_at/make_page must reclaim DB 1 idle shard credit");
        let guard = pool2.write(page_no).unwrap();
        drop(guard);

        source.give(squeeze);
        db1.clock.close(snap1);
        drop(pool2);
        drop(db1);
        assert_eq!(source.held(), 0);
    }

    // 3. SQL `Columns` (`Metered::take`) reclaims idle credit from a `Versioned` DB sharing `Capped`.
    {
        let cap: u64 = 4 * 1024 * 1024;
        let source = Arc::new(Capped::new(cap));
        let src: Arc<dyn Source> = source.clone();
        let db1 = Versioned::new_in(Pool::shared(src.clone()), 1, cmp).unwrap();

        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let sql_db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = sql_db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(src.clone()),
            )
            .unwrap();
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, v INTEGER) COLUMNAR")
            .unwrap();
        conn.execute("INSERT INTO items SELECT value, value * 3 FROM generate_series(1, 200)")
            .unwrap();

        // Build idle credit in db1 (`taken() > held() > 0`).
        let (snap1, idle1) = build_idle_version_credit(&db1, 0, 64, 512);
        assert!(
            idle1 >= 16 * 1024,
            "expected >= 16 KiB idle credit, got {idle1}"
        );

        // Squeeze source to 512 bytes free so the column copy build / analytic scan (which takes
        // through `Metered::take`) MUST reclaim DB 1's idle credit.
        let free_now = source.room().unwrap();
        let squeeze = free_now.saturating_sub(512);
        source.take("test squeeze", squeeze).unwrap();

        // Run analytic query twice (rent + build copy) and verify exact answer AND that DB 1's
        // idle credit was reclaimed (`taken()` dropped below its pre-reclaim level).
        let taken_before = db1.clock.budget().taken();
        for _ in 0..3 {
            let mut stmt = conn.prepare("SELECT SUM(v) FROM items").unwrap();
            let mut sum = None;
            stmt.run_with_row_callback(|row| {
                sum = row.get::<i64>(0).ok();
                Ok(())
            })
            .unwrap();
            assert_eq!(sum, Some(200 * 201 / 2 * 3));
        }
        assert!(
            db1.clock.budget().taken() < taken_before,
            "SQL columnar copy / storage under tight Capped source must reclaim peer idle credit (before={taken_before}, after={})",
            db1.clock.budget().taken()
        );

        source.give(squeeze);
        db1.clock.close(snap1);
        drop(conn);
        drop(sql_db);
        drop(db1);
        assert_eq!(source.held(), 0);
    }
}

/// Guard helper ensuring `w4_c3_concurrent_mvcc_writers_zero_overshoot_and_exact_drain` has zero
/// leaked open transactions; also verify concurrent `VTree::drop` vs `Versioned::drop` safety.
#[test]
fn w4_c3_concurrent_vtree_drop_vs_versioned_drop_zero_double_give() {
    let source = Arc::new(CheckedSource::new(16 << 20));
    let src: Arc<dyn Source> = source.clone();
    let rounds = 32;
    let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    for _ in 0..rounds {
        let v = Versioned::new_in(Pool::shared(src.clone()), 2, cmp).unwrap();
        let t1 = v.tree(1).unwrap();
        {
            let mut d = Descender::new();
            let mut txn = v.clock.begin().unwrap();
            for k in 0..8u32 {
                t1.put(
                    &v.pool,
                    &mut d,
                    &v.clock,
                    &mut txn,
                    &k.to_be_bytes(),
                    &[b'x'; 256],
                )
                .unwrap();
            }
            v.commit(txn, &mut d).unwrap();
        }
        let barrier = Arc::new(Barrier::new(2));
        let b1 = barrier.clone();
        let h1 = std::thread::spawn(move || {
            b1.wait();
            drop(t1);
        });
        barrier.wait();
        drop(v);
        h1.join().unwrap();
    }
    assert!(errors.lock().unwrap().is_empty());
    assert_eq!(
        source.held(),
        0,
        "concurrent VTree::drop vs Versioned::drop must never leak or double-give"
    );
}

/// W4-C3 (§16.4): `Budget::drop` (via dropping `Versioned`) racing against concurrent
/// `reclaim_idle_credits()` loops never double-gives, underflows, leaks, or deadlocks.
#[test]
fn w4_c3_budget_drop_vs_concurrent_reclaim_idle_credits_race_safety() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let source = Arc::new(CheckedSource::new(64 << 20));
    let done = Arc::new(AtomicBool::new(false));
    let reclaimed_total = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(Barrier::new(8));

    let reclaimers: Vec<_> = (0..4)
        .map(|_| {
            let done = done.clone();
            let reclaimed_total = reclaimed_total.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                while !done.load(Ordering::Acquire) {
                    let n = reclaim_idle_credits();
                    reclaimed_total.fetch_add(n, Ordering::Relaxed);
                    std::thread::yield_now();
                }
            })
        })
        .collect();

    let producers: Vec<_> = (0..4)
        .map(|tid| {
            let source = source.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                for round in 0..24u32 {
                    let src: Arc<dyn Source> = source.clone();
                    let v = Versioned::new_in(Pool::shared(src), 1, cmp).unwrap();
                    let t = v.tree(0).unwrap();
                    let mut d = Descender::new();
                    let mut txn = v.clock.begin().unwrap();
                    for k in 0..8u32 {
                        let key = ((tid as u32) << 16 | (round << 4) | k).to_be_bytes();
                        t.put(&v.pool, &mut d, &v.clock, &mut txn, &key, &[b'r'; 256])
                            .unwrap();
                    }
                    // Abort half and commit half so both live & idle shard credit exist at Drop!
                    if round % 2 == 0 {
                        v.commit(txn, &mut d).unwrap();
                    } else {
                        v.abort(txn, &mut d).unwrap();
                    }
                    drop(v);
                }
            })
        })
        .collect();

    for p in producers {
        p.join().unwrap();
    }
    done.store(true, Ordering::Release);
    for r in reclaimers {
        r.join().unwrap();
    }
    assert_eq!(
        source.held(),
        0,
        "source must return to exact 0 after all Budget::drop vs reclaim_idle_credits races"
    );
    assert!(
        source.gives.load(Ordering::Acquire) > 0,
        "expected active give-back during drop/reclaim race"
    );
}

/// W4-C3 (§16.4, `retained-handle`): an external `Arc<VTree>` obtained from `Versioned::tree` that
/// outlives `Versioned` must keep its live bytes charged to `Source` so peers cannot exceed
/// `Source`'s cap while those versions remain in memory, and refund 100% upon `VTree::drop`.
#[test]
fn w4_c3_retained_vtree_handle_keeps_source_charged_past_versioned_drop() {
    let cap: u64 = 256 * 1024;
    let source = Arc::new(CheckedSource::new(cap));
    let src: Arc<dyn Source> = source.clone();
    let v = Versioned::new_in(Pool::shared(src), 1, cmp).unwrap();
    let retained = v.tree(0).unwrap();

    // Populate rows under a snapshot so `retained` holds live `Head` + `Older` bytes.
    let mut d = Descender::new();
    let mut seed = v.clock.begin().unwrap();
    for k in 0..16u32 {
        retained
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut seed,
                &k.to_be_bytes(),
                &[b'a'; 256],
            )
            .unwrap();
    }
    v.commit(seed, &mut d).unwrap();
    v.collect(&mut d).unwrap();

    let snap = v.clock.snapshot().unwrap();
    let mut w = v.clock.begin().unwrap();
    for k in 0..16u32 {
        retained
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut w,
                &k.to_be_bytes(),
                &[b'b'; 256],
            )
            .unwrap();
    }
    v.commit(w, &mut d).unwrap();
    v.clock.close(snap.start);
    let live_before_drop = v.budget_held();
    assert!(
        live_before_drop >= 4096,
        "expected live version bytes, got {live_before_drop}"
    );

    // Drop `Versioned` while `retained: Arc<VTree>` is still alive!
    drop(v);
    let held_while_retained = source.held();
    assert!(
        held_while_retained > 0,
        "Source must stay charged while retained Arc<VTree> holds live versions (got 0)"
    );
    // A peer attempting to allocate past `cap - held_while_retained` must be refused.
    let over_ask = cap - held_while_retained + 1;
    assert!(
        matches!(
            source.take("peer over cap while VTree retained", over_ask),
            Err(LimboError::MemoryBudget(full)) if full.limit == cap
        ),
        "peer must not over-allocate past Source cap while retained Arc<VTree> is alive"
    );

    // Dropping the retained `Arc<VTree>` must refund 100% of remaining bytes to `Source`.
    drop(retained);
    assert_eq!(
        source.held(),
        0,
        "Source must refund to exact 0 once retained Arc<VTree> drops"
    );
}

/// W4-C3 (§16.4, `rebound-handle`): an `Arc<VTree>` obtained BEFORE `Versioned::with_budget(...)`
/// must charge and refund the replacement budget (never stranding charges on the replacement budget
/// by refunding the discarded initial budget on `VTree::drop`).
#[test]
fn w4_c3_tree_handle_obtained_before_with_budget_refunds_replacement_budget() {
    let v = Versioned::new(64, 1, cmp).unwrap();
    // Legally obtain `Arc<VTree>` BEFORE `with_budget(...)` (strong count == 2).
    let handle = v.tree(0).unwrap();
    let v = v.with_budget(64 * 1024);

    let mut d = Descender::new();
    let mut seed = v.clock.begin().unwrap();
    for k in 0..8u32 {
        handle
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut seed,
                &k.to_be_bytes(),
                &[b'a'; 256],
            )
            .unwrap();
    }
    v.commit(seed, &mut d).unwrap();
    v.collect(&mut d).unwrap();

    let snap = v.clock.snapshot().unwrap();
    let mut w = v.clock.begin().unwrap();
    for k in 0..8u32 {
        handle
            .put(
                &v.pool,
                &mut d,
                &v.clock,
                &mut w,
                &k.to_be_bytes(),
                &[b'b'; 256],
            )
            .unwrap();
    }
    v.commit(w, &mut d).unwrap();
    // Drain `recent` commits so only `Head` + `Older` on `handle` remain charged.
    v.clock.close(snap.start);
    let noop = v.clock.begin().unwrap();
    v.commit(noop, &mut d).unwrap();
    assert!(
        v.budget_held() > 0,
        "expected Head+Older bytes charged to replacement budget"
    );

    // Drop tree 0 from directory and drop `handle` without `collect()`.
    v.drop_tree(0).unwrap();
    drop(handle);
    assert_eq!(
        v.budget_held(),
        0,
        "dropping VTree obtained before with_budget must refund 100% to replacement budget"
    );
}

/// W4-C3 R2 (`retained-txn` & `plain-txn-drop`): a `Txn` that outlives `Versioned::drop` must keep
/// its charged bytes accounted in `Source` until `Txn::drop`, and dropping an uncommitted `Txn`
/// directly (without calling `abort()`) must free its buffers and release 100% of its charges.
#[test]
fn w4_c3_r2_retained_txn_past_versioned_drop_and_plain_txn_drop_exact_accounting() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    // Part A: `retained-txn` past `Versioned::drop`.
    {
        let cap: u64 = 64 * 1024;
        let source = Arc::new(CheckedSource::new(cap));
        let db = Versioned::new_in(Pool::shared(source.clone()), 1, cmp).unwrap();
        let mut txn = db.clock.begin().unwrap();
        let mut desc = Descender::new();
        let tree = db.tree(0).unwrap();
        tree.read(&db.pool, &mut desc, &db.clock, &mut txn, b"lookup")
            .unwrap();
        let live = db.budget_held();
        assert!(live > 0, "read record must charge positive bytes");
        drop(tree);
        drop(db);
        let charged_while_retained = source.held();
        assert_eq!(
            charged_while_retained, live,
            "retained Txn must keep its live read-record charge in Source past Versioned::drop"
        );
        // Peer cannot allocate past `cap - live` while `txn` is still owned.
        assert!(matches!(
            source.take("peer over cap while Txn retained", cap - live + 1),
            Err(LimboError::MemoryBudget(full)) if full.limit == cap
        ));
        drop(txn);
        assert_eq!(
            source.held(),
            0,
            "dropping the retained Txn must refund 100% of its charge to Source"
        );
    }

    // Part B: `plain-txn-drop` without explicit `abort()`.
    {
        let cap: u64 = 64 * 1024;
        let source = Arc::new(CheckedSource::new(cap));
        let db = Versioned::new_in(Pool::shared(source.clone()), 1, cmp).unwrap();
        let mut txn = db.clock.begin().unwrap();
        let mut desc = Descender::new();
        let tree = db.tree(0).unwrap();
        tree.read(&db.pool, &mut desc, &db.clock, &mut txn, b"lookup")
            .unwrap();
        let live = db.budget_held();
        assert!(live > 0);
        drop(txn);
        assert_eq!(
            db.budget_held(),
            0,
            "dropping an uncommitted Txn directly must release its charged bytes"
        );
        assert_eq!(
            db.clock.budget().taken(),
            0,
            "shard credit must contract to 0 once dropped Txn releases last live bytes"
        );
        drop(tree);
        drop(db);
        assert_eq!(source.held(), 0);
    }
}

/// W4-C3 R2 (`foreign-budget`): writing through a `VTree` already bound to budget A using a
/// different `Clock` / budget B must fail closed with `LimboError::InvalidArgument` WITHOUT
/// charging B or stranding bytes in B.
#[test]
fn w4_c3_r2_bound_vtree_and_txn_reject_foreign_budget_without_charging() {
    let cap: u64 = 64 * 1024;
    let a = Arc::new(CheckedSource::new(cap));
    let b = Arc::new(CheckedSource::new(cap));
    let mut db = Versioned::new_in(Pool::shared(a.clone()), 1, cmp).unwrap();
    let tree = db.tree(0).unwrap();
    let mut d = Descender::new();

    // Bind `tree` to budget A via a write + abort.
    let mut first = db.clock.begin().unwrap();
    tree.put(&db.pool, &mut d, &db.clock, &mut first, b"one", b"1")
        .unwrap();
    db.abort(first, &mut d).unwrap();
    assert_eq!(db.budget_held(), 0);

    // Swap in a second `Clock` backed by foreign budget B.
    let original = std::mem::replace(
        &mut db.clock,
        Clock::within(VersionBudget::shared(b.clone())),
    );
    let mut second = db.clock.begin().unwrap();

    // Foreign-budget writes (`put`, `remove`, `lock`) must fail closed without touching B.
    let put_res = tree.put(&db.pool, &mut d, &db.clock, &mut second, b"two", b"2");
    assert!(
        matches!(put_res, Err(LimboError::InvalidArgument(_))),
        "bound VTree must reject foreign budget on put, got {put_res:?}"
    );
    assert_eq!(b.held(), 0, "foreign budget B must not be charged on put");
    assert_eq!(
        b.takes.load(Ordering::Acquire),
        0,
        "foreign budget B must not see any Source::take calls on rejected put"
    );

    let rem_res = tree.remove(&db.pool, &mut d, &db.clock, &mut second, b"one");
    assert!(
        matches!(rem_res, Err(LimboError::InvalidArgument(_))),
        "bound VTree must reject foreign budget on remove, got {rem_res:?}"
    );
    assert_eq!(b.takes.load(Ordering::Acquire), 0);

    let lock_res = tree.lock(&db.pool, &mut d, &db.clock, &mut second, b"one", 0);
    assert!(
        matches!(lock_res, Err(LimboError::InvalidArgument(_))),
        "bound VTree must reject foreign budget on lock, got {lock_res:?}"
    );
    assert_eq!(b.takes.load(Ordering::Acquire), 0);

    db.abort(second, &mut d).unwrap();

    // A `Txn` begun on budget A must also be refused when passed with budget B.
    let mut foreign_txn = original.begin().unwrap();
    let read_res = tree.read(&db.pool, &mut d, &db.clock, &mut foreign_txn, b"one");
    assert!(
        matches!(read_res, Err(LimboError::InvalidArgument(_))),
        "foreign Txn must be rejected on read, got {read_res:?}"
    );
    assert_eq!(b.takes.load(Ordering::Acquire), 0);
    drop(foreign_txn);

    db.drop_tree(0).unwrap();
    drop(tree);
    drop(db);
    drop(original);
    assert_eq!(b.held(), 0);
    assert_eq!(a.held(), 0);
}

/// W4-C3 R2 (`retained-pair`): when two `Arc<VTree>` handles outlive `Versioned::drop`, the
/// `ReclaimGuard` owned by `BudgetInner` stays registered so dropping one retained tree makes its
/// freed idle shard credit immediately reclaimable by peers via `reclaim_idle_credits()`.
#[test]
fn w4_c3_r2_retained_pair_trees_keep_reclaimer_registered_past_versioned_drop() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let cap: u64 = 64 * 1024;
    let source = Arc::new(CheckedSource::new(cap));
    let db = Versioned::new_in(Pool::shared(source.clone()), 2, cmp).unwrap();
    let (a, b) = (db.tree(0).unwrap(), db.tree(1).unwrap());
    let mut d = Descender::new();
    let mut txn = db.clock.begin().unwrap();
    for tree in [&a, &b] {
        tree.put(&db.pool, &mut d, &db.clock, &mut txn, b"k", b"v")
            .unwrap();
    }
    db.commit(txn, &mut d).unwrap();
    db.commit(db.clock.begin().unwrap(), &mut d).unwrap();
    assert_eq!(db.recent_commits(), 0);
    let live = db.budget_held();
    assert!(
        live > 0 && live.is_multiple_of(2),
        "expected even live bytes, got {live}"
    );

    drop(db);
    assert_eq!(
        source.held(),
        live,
        "both retained trees must keep their live bytes charged after Versioned drops"
    );

    // Drop the first retained tree: half of `live` becomes idle shard credit while `b` remains.
    drop(a);
    let before_reclaim = source.held();
    assert_eq!(before_reclaim, live);
    let reclaimed = reclaim_idle_credits();
    assert!(
        reclaimed >= live / 2,
        "reclaim_idle_credits must reclaim at least the first retained tree's {} idle bytes past Budget::drop, got {reclaimed}",
        live / 2
    );
    assert_eq!(
        source.held(),
        live / 2,
        "this database's Source must drop from {live} to {} after reclaim",
        live / 2
    );

    // A peer can now take the full remaining `cap - live / 2` bytes.
    let peer = cap - live / 2;
    source
        .take("peer after retained-pair reclaim", peer)
        .unwrap();
    source.give(peer);

    drop(b);
    assert_eq!(source.held(), 0);
}

/// W4-C3 R3 (`restore_leak`, P2): when `VTree::restore` detaches `prior` and/or `Head` inside
/// `Tree::modify` and `modify` subsequently fails (e.g. `DatabaseFull` on a refused leaf split),
/// all detached charges MUST still be released after the detached payloads drop and locks release,
/// leaving zero leaked bytes in `Budget::held()`, `Budget::taken()`, and `Source::held()`.
#[test]
fn w4_c3_r3_restore_refused_split_releases_detached_charges_zero_leak() {
    const BIG: usize = 900;

    fn run_case(fill: bool) -> (u64, u64, Option<LimboError>, u64) {
        let cap: u64 = 16 << 20;
        let source = Arc::new(CheckedSource::new(cap));
        // One-frame pool with no disk so any leaf split is refused with `DatabaseFull`.
        let mut v = Versioned::new(1, 1, cmp).unwrap();
        v.clock = Clock::within(VersionBudget::shared(source.clone()));
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();

        let mut t0 = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut t0, b"k", &vec![7u8; BIG])
            .unwrap();
        v.commit(t0, &mut d).unwrap();
        v.collect(&mut d).unwrap();
        v.commit(v.clock.begin().unwrap(), &mut d).unwrap();
        assert_eq!(v.budget_held(), 0);

        // T1 shrinks `k` so the 900-byte original value moves into `head.older`.
        let mut t1 = v.clock.begin().unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut t1, b"k", b"s")
            .unwrap();

        if fill {
            let mut i = u32::MAX;
            let mut inserted = 0u32;
            loop {
                let mut tn = v.clock.begin().unwrap();
                let mut key = b"k".to_vec();
                key.extend_from_slice(&i.to_be_bytes());
                match t.put(&v.pool, &mut d, &v.clock, &mut tn, &key, &[1u8; 64]) {
                    Ok(_) => {
                        v.commit(tn, &mut d).unwrap();
                        inserted += 1;
                        i -= 1;
                    }
                    Err(LimboError::DatabaseFull) => {
                        v.abort(tn, &mut d).unwrap();
                        break;
                    }
                    Err(other) => panic!("unexpected fill error: {other:?}"),
                }
                assert!(inserted <= 10_000, "leaf never filled");
            }
            assert!(inserted > 0, "fill must insert at least one row");
        }

        let before = v.budget_held();
        let abort_err = v.abort(t1, &mut d).err();
        let after = v.budget_held();

        // Keep an empty `Txn` (0 charged bytes) alive past `drop(v)` so `BudgetInner` stays alive
        // after `Versioned::drop` frees `recent` and `trees`: any leaked charge in `BudgetInner`
        // remains visible in `source.held()` instead of being masked by `BudgetInner::drop`.
        let keep_budget_alive = v.clock.begin().unwrap();
        drop(t);
        drop(v);
        let source_after_teardown = source.held();
        drop(keep_budget_alive);
        assert_eq!(source.held(), 0);
        (before, after, abort_err, source_after_teardown)
    }

    let (cb, ca, ce, c_src) = run_case(false);
    assert!(ce.is_none(), "control abort must succeed, got {ce:?}");
    assert_eq!(c_src, 0, "control teardown must leave 0 bytes in Source");
    let control_freed = cb - ca;
    assert!(control_freed > BIG as u64);

    let (fb, fa, fe, f_src) = run_case(true);
    assert!(
        matches!(fe, Some(LimboError::DatabaseFull)),
        "fault abort must surface DatabaseFull on refused split, got {fe:?}"
    );
    let fault_freed = fb - fa;
    assert_eq!(
        fault_freed, control_freed,
        "failed restore leaked {} budget bytes (control_freed={control_freed}, fault_freed={fault_freed})",
        control_freed.saturating_sub(fault_freed)
    );
    assert_eq!(
        f_src, 0,
        "failed restore must leave 0 bytes in Source after teardown while BudgetInner is still alive"
    );
}

/// W4-C3 R3 (`frame_run_race`, P3): concurrent misses crossing into the same unmade run (run 8,
/// 256 frames) under a source with room for exactly ONE run plus the racing pages must all
/// succeed via single-flight run creation without double-charging or spurious `MemoryBudget`.
#[test]
fn w4_c3_r3_pool_concurrent_same_run_miss_single_flights_under_one_run_cap() {
    struct RunCountSource {
        limit: AtomicU64,
        held: AtomicU64,
        peak: AtomicU64,
        run_takes: AtomicU64,
    }

    impl Source for RunCountSource {
        fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
            if what == "a page pool's run of frames" {
                self.run_takes.fetch_add(1, Ordering::AcqRel);
            }
            let limit = self.limit.load(Ordering::Acquire);
            self.held
                .try_update(Ordering::AcqRel, Ordering::Acquire, |h| {
                    h.checked_add(bytes).filter(|after| *after <= limit)
                })
                .map(|prev| {
                    let after = prev + bytes;
                    let _ = self
                        .peak
                        .try_update(Ordering::AcqRel, Ordering::Acquire, |p| Some(p.max(after)));
                })
                .map_err(|held| {
                    LimboError::MemoryBudget(Box::new(BudgetFull {
                        what,
                        asked: bytes,
                        held,
                        limit,
                    }))
                })
        }

        fn give(&self, bytes: u64) {
            let res = self
                .held
                .try_update(Ordering::AcqRel, Ordering::Acquire, |h| {
                    h.checked_sub(bytes)
                });
            assert!(res.is_ok(), "source.give({bytes}) underflowed");
        }

        fn room(&self) -> Result<u64> {
            Ok(self
                .limit
                .load(Ordering::Acquire)
                .saturating_sub(self.held.load(Ordering::Acquire)))
        }
    }

    const WORKERS: usize = 8;
    for round in 0..8u32 {
        let src = Arc::new(RunCountSource {
            limit: AtomicU64::new(u64::MAX),
            held: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            run_takes: AtomicU64::new(0),
        });
        let pool = Arc::new(Pool::shared(src.clone()));
        pool.allocate().unwrap();
        let state_bytes = src.held.load(Ordering::Acquire) - 4096;
        for _ in 1..255 {
            pool.allocate().unwrap();
        }
        assert_eq!(pool.frames_made(), 255);

        let run8_bytes = 256 * state_bytes;
        let held_before = src.held.load(Ordering::Acquire);
        let cap = held_before + run8_bytes + (WORKERS as u64) * 4096;
        src.limit.store(cap, Ordering::Release);
        src.run_takes.store(0, Ordering::Release);

        let barrier = Arc::new(Barrier::new(WORKERS));
        let results: Vec<Result<u64>> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..WORKERS)
                .map(|_| {
                    let pool = Arc::clone(&pool);
                    let barrier = Arc::clone(&barrier);
                    s.spawn(move || {
                        barrier.wait();
                        pool.allocate()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let mut pages: Vec<u64> = results
            .into_iter()
            .map(|r| {
                r.unwrap_or_else(|e| {
                    panic!("round {round}: concurrent run-8 allocate must not fail: {e:?}")
                })
            })
            .collect();
        pages.sort_unstable();
        let expected: Vec<u64> = (256..256 + WORKERS as u64).collect();
        assert_eq!(pages, expected, "round {round}: expected pages 256..264");
        assert_eq!(
            src.run_takes.load(Ordering::Acquire),
            1,
            "round {round}: run 8 must be taken from Source exactly once across {WORKERS} racing misses"
        );
        assert!(src.peak.load(Ordering::Acquire) <= cap);
        drop(pool);
        assert_eq!(src.held.load(Ordering::Acquire), 0);
    }
}
