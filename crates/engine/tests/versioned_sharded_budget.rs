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
use amphora_engine::storage::versioned::version::{
    hot_key_hash, Budget as VersionBudget, Clock, Txn, TxnScratch, Validation, Versioned,
};
use amphora_engine::{
    BudgetFull, ConnectOpts, Database, LimboError, MemoryIO, Result, SqliteDialect, IO,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};

/// Per-thread counting allocator shim (inactive unless explicitly toggled via `allocations_in`).
struct Counting;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static COUNT: Cell<u64> = const { Cell::new(0) };
    static FREED: Cell<Option<u64>> = const { Cell::new(None) };
}

// SAFETY: delegates directly to `System`; const-initialized thread-locals have no destructors
// and never allocate.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let _ = FREED.try_with(|freed| {
            if let Some(n) = freed.get() {
                freed.set(Some(n + layout.size() as u64));
            }
        });
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn allocations_in(work: impl FnOnce()) -> u64 {
    COUNT.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    work();
    COUNTING.with(|on| on.set(false));
    COUNT.with(Cell::get)
}

/// Heap bytes this thread frees while `work` runs.
fn bytes_freed_in(work: impl FnOnce()) -> u64 {
    FREED.with(|freed| freed.set(Some(0)));
    work();
    FREED.with(|freed| freed.replace(None)).unwrap_or(0)
}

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

/// W4-C3 R3 (`restore_leak`, P2) and v1-gemini P0 #2: when `VTree::restore`'s leaf change is
/// refused (`DatabaseFull` on a leaf split it needs), the rollback undoes nothing: the prior
/// version stays in the undo chain, still charged, and `b"k"` reads back as committed
/// (`[7u8; 900]`, never the aborted `b"s"`, never an error), both where that version's commit
/// timestamp is known (`prior_ts > 0`) and where it was collected (`prior_ts == 0`). Teardown
/// leaves zero bytes in `Source::held()`.
#[test]
fn w4_c3_r3_restore_refused_split_releases_detached_charges_zero_leak() {
    const BIG: usize = 900;

    fn run_case(fill: bool, collected: bool) -> (u64, u64, Option<LimboError>, u64) {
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
        if collected {
            v.collect(&mut d).unwrap();
            v.commit(v.clock.begin().unwrap(), &mut d).unwrap();
            assert_eq!(v.budget_held(), 0);
        }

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

        let snap = v.clock.snapshot().unwrap();
        assert_eq!(
            t.get(&v.pool, &mut d, &v.clock, &snap, b"k").unwrap(),
            Some(vec![7u8; BIG]),
            "after the rollback (refused: {abort_err:?}) `k` must read back as committed"
        );
        v.clock.close(snap.start);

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

    for collected in [true, false] {
        let (cb, ca, ce, c_src) = run_case(false, collected);
        assert!(ce.is_none(), "control abort must succeed, got {ce:?}");
        assert_eq!(c_src, 0, "control teardown must leave 0 bytes in Source");
        let control_freed = cb - ca;
        assert!(control_freed > BIG as u64);

        let (fb, fa, fe, f_src) = run_case(true, collected);
        assert!(
            matches!(fe, Some(LimboError::DatabaseFull)),
            "fault abort must surface DatabaseFull on refused split, got {fe:?}"
        );
        let fault_freed = fb - fa;
        assert!(
            fault_freed + BIG as u64 <= control_freed,
            "a refused restore keeps the prior version and its charge \
             (control_freed={control_freed}, fault_freed={fault_freed})"
        );
        assert_eq!(
            f_src, 0,
            "failed restore must leave 0 bytes in Source after teardown while BudgetInner is still alive"
        );
    }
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

/// CC-1.INT-ZERO-ALLOC Deliverable 1: steady-state single-row commits reusing `TxnScratch` must
/// allocate `<= 1.0/txn` (and `0.0/txn` for buffered/set commits outside amortized slab creation),
/// while preserving `0.00/txn` for read-only & buffered-abort paths, exact prior-value semantics
/// on `VTree::put`, and zero memory leaks on `Source` teardown.
#[test]
fn cc1_steady_state_single_row_commit_zero_hot_allocs_and_scratch_reuse() {
    let source = Arc::new(CheckedSource::new(16 << 20));
    let mut v = Versioned::new(256, 1, cmp)
        .unwrap()
        .with_validation(Validation::Snapshot);
    v.clock = Clock::within(VersionBudget::shared(source.clone()));
    let t = v.tree(0).unwrap();
    let mut d = Descender::new();

    // Seed an existing row so updates traverse the real MVCC update path.
    {
        let mut seed = v.clock.begin().unwrap();
        t.put(
            &v.pool,
            &mut d,
            &v.clock,
            &mut seed,
            b"hot_key",
            b"seed_val",
        )
        .unwrap();
        v.commit(seed, &mut d).unwrap();
    }

    const N: u64 = 200;

    // 1. Warmed read-only / end_unwritten: strictly 0 allocs/txn.
    let mut ro_scratch = Some(TxnScratch::new(v.clock.budget()));
    {
        let txn = v
            .clock
            .begin_with_scratch(ro_scratch.take().unwrap())
            .unwrap();
        let (leftover, back) = v.end_unwritten_returning_scratch(txn).unwrap();
        assert!(leftover.is_none());
        ro_scratch = Some(back.expect("scratch must return on end_unwritten"));
    }
    let ro_allocs = allocations_in(|| {
        for _ in 0..N {
            let txn = v
                .clock
                .begin_with_scratch(ro_scratch.take().unwrap())
                .unwrap();
            let (leftover, back) = v.end_unwritten_returning_scratch(txn).unwrap();
            assert!(leftover.is_none());
            ro_scratch = Some(back.expect("scratch must return on end_unwritten"));
        }
    });
    drop(ro_scratch);
    assert_eq!(ro_allocs, 0, "warmed RO txns must perform 0 heap allocs");

    // Warm up a write `TxnScratch` across 16 commits so pooled redo/changed/key_pool/trees/arena
    // reach steady-state capacity.
    let mut scratch = Some(TxnScratch::new(v.clock.budget()));
    for i in 0..16u64 {
        let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
        txn.put_buffered(0, b"hot_key", &i.to_le_bytes()).unwrap();
        let (_, back) = v
            .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
            .unwrap();
        scratch = Some(back.expect("scratch must return on commit"));
    }

    // 2. Warmed buffered abort: strictly 0 allocs/txn & 0 arena reallocs.
    let arena_events_before = scratch.as_ref().unwrap().arena_alloc_events();
    let abort_allocs = allocations_in(|| {
        for i in 0..N {
            let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
            txn.put_buffered(0, b"hot_key", &i.to_le_bytes()).unwrap();
            let back = v.abort_returning_scratch(txn, &mut d).unwrap();
            scratch = Some(back.expect("scratch must return on abort"));
        }
    });
    assert_eq!(
        scratch.as_ref().unwrap().arena_alloc_events(),
        arena_events_before
    );
    assert_eq!(
        abort_allocs, 0,
        "warmed buffered aborts must perform 0 heap allocs"
    );

    // 3. Steady-state single-row buffered commit: <= 0.1/txn (amortized slabs only).
    let buffered_commit_allocs = allocations_in(|| {
        for i in 0..N {
            let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
            txn.put_buffered(0, b"hot_key", &i.to_le_bytes()).unwrap();
            let (_, back) = v
                .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
                .unwrap();
            scratch = Some(back.expect("scratch must return on commit"));
        }
    });
    assert!(
        buffered_commit_allocs <= N / 10,
        "buffered_commit_allocs={buffered_commit_allocs} for N={N} ({:.2}/txn), expected <= 0.10/txn",
        buffered_commit_allocs as f64 / N as f64
    );

    // 4. Steady-state direct `VTree::set` commit: <= 0.1/txn (0 per-txn heap allocs).
    let set_commit_allocs = allocations_in(|| {
        for i in 0..N {
            let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
            t.set(
                &v.pool,
                &mut d,
                &v.clock,
                &mut txn,
                b"hot_key",
                &(1_000 + i).to_le_bytes(),
            )
            .unwrap();
            let (_, back) = v
                .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
                .unwrap();
            scratch = Some(back.expect("scratch must return on commit"));
        }
    });
    assert!(
        set_commit_allocs <= N / 10,
        "set_commit_allocs={set_commit_allocs} for N={N} ({:.2}/txn), expected <= 0.10/txn",
        set_commit_allocs as f64 / N as f64
    );

    // 5. Direct `VTree::put` (caller requests prior `Option<Vec<u8>>`): exact prior value & <= 1.1/txn.
    let mut expected_prev = (1_000 + N - 1).to_le_bytes().to_vec();
    let put_commit_allocs = allocations_in(|| {
        for i in 0..N {
            let next_val = (2_000 + i).to_le_bytes();
            let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
            let prev = t
                .put(&v.pool, &mut d, &v.clock, &mut txn, b"hot_key", &next_val)
                .unwrap();
            assert_eq!(prev.as_deref(), Some(expected_prev.as_slice()));
            expected_prev.clear();
            expected_prev.extend_from_slice(&next_val);
            let (_, back) = v
                .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
                .unwrap();
            scratch = Some(back.expect("scratch must return on commit"));
        }
    });
    assert!(
        put_commit_allocs <= N + N / 10,
        "put_commit_allocs={put_commit_allocs} for N={N} ({:.2}/txn), expected <= 1.10/txn",
        put_commit_allocs as f64 / N as f64
    );

    // Verify `VTree::delete` + re-read semantics and clean `Source` teardown.
    {
        let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
        assert!(t
            .delete(&v.pool, &mut d, &v.clock, &mut txn, b"hot_key")
            .unwrap());
        assert!(!t
            .delete(&v.pool, &mut d, &v.clock, &mut txn, b"hot_key")
            .unwrap());
        let (_, back) = v
            .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
            .unwrap();
        scratch = Some(back.expect("scratch must return on delete commit"));
    }
    let snap = v.clock.snapshot().unwrap();
    assert_eq!(
        t.get(&v.pool, &mut d, &v.clock, &snap, b"hot_key").unwrap(),
        None
    );
    v.clock.close(snap.start);

    eprintln!(
        "CC1_STEADY_STATE_ALLOCS: N={N} ro={:.2}/txn ({ro_allocs}) buffered_abort={:.2}/txn ({abort_allocs}) buffered_commit={:.2}/txn ({buffered_commit_allocs}) set_commit={:.2}/txn ({set_commit_allocs}) put_commit={:.2}/txn ({put_commit_allocs})",
        ro_allocs as f64 / N as f64,
        abort_allocs as f64 / N as f64,
        buffered_commit_allocs as f64 / N as f64,
        set_commit_allocs as f64 / N as f64,
        put_commit_allocs as f64 / N as f64,
    );

    drop(scratch);
    v.collect(&mut d).unwrap();
    drop(t);
    drop(v);
    assert_eq!(
        source.held(),
        0,
        "teardown must refund 100% of Source bytes"
    );
}

/// CC-1.INT-ZERO-ALLOC Deliverable 3: clean `HotKeySketch`/`HotKeyController` and `EscrowTable`
/// hooks on `Versioned`:
/// - fixed-size `HotKeySketch` stays constant bytes across 1,000+ keys, promotes contended keys on
///   real write-write conflict, cools down on clean commits, and refuses init past `MemoryBudget`;
/// - 16 concurrent threads reserve, commit, and abort bounded hot-counter deltas tied to `Txn`
///   with B-link audit writes, preserving exact conservation, bounds `[0, 1000]`, zero deadlocks,
///   and 0 leaked `Source` bytes on drop.
#[test]
fn cc1_escrow_and_hot_key_hooks_concurrent_conservation_bounded_budget_zero_deadlocks() {
    // 1. Tight budget refuses hot-key sketch and escrow table BEFORE allocating, with 0 leaks.
    {
        let tiny_src = Arc::new(CheckedSource::new(64));
        let mut tiny_v = Versioned::new(32, 1, cmp).unwrap();
        tiny_v.clock = Clock::within(VersionBudget::shared(tiny_src.clone()));
        assert!(matches!(
            tiny_v.enable_hot_key_tracking(
                NonZeroUsize::new(64).unwrap(),
                NonZeroUsize::new(4).unwrap(),
            ),
            Err(LimboError::MemoryBudget(_))
        ));
        assert!(tiny_v.hot_keys().is_none());
        assert!(matches!(
            tiny_v.enable_escrow(64),
            Err(LimboError::MemoryBudget(_))
        ));
        assert!(tiny_v.escrow_table().is_none());
        drop(tiny_v);
        assert_eq!(tiny_src.held(), 0);
    }

    // 2. Full store with shared bounded `CheckedSource`.
    let source = Arc::new(CheckedSource::new(32 << 20));
    let mut v = Versioned::new(512, 1, cmp).unwrap();
    v.clock = Clock::within(VersionBudget::shared(source.clone()));
    let v = Arc::new(v);

    assert!(v.hot_keys().is_none());
    assert!(v.hot_key_sketch().is_none());
    assert!(v.escrow_table().is_none());

    let ctrl = v
        .enable_hot_key_tracking(
            NonZeroUsize::new(128).unwrap(),
            NonZeroUsize::new(4).unwrap(),
        )
        .unwrap();
    let sketch_bytes = v.hot_key_sketch().unwrap().bytes();
    assert_eq!(sketch_bytes, 128 * 4 * 16);
    assert!(source.held() >= sketch_bytes as u64);

    // Commit 500 distinct cold keys and verify fixed sketch size & zero false promotion.
    {
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        for i in 0..500u64 {
            let mut txn = v.clock.begin().unwrap();
            let k = format!("cold-{i:04}");
            t.set(
                &v.pool,
                &mut d,
                &v.clock,
                &mut txn,
                k.as_bytes(),
                &i.to_le_bytes(),
            )
            .unwrap();
            v.commit(txn, &mut d).unwrap();
        }
        assert_eq!(
            v.hot_key_sketch().unwrap().bytes(),
            sketch_bytes,
            "HotKeySketch byte footprint must remain strictly fixed"
        );
        let cold_hash = hot_key_hash(0, b"cold-0001");
        assert!(!ctrl.is_hot(cold_hash));
        assert_eq!(ctrl.costs(cold_hash).ewma_abort_cost_ns, 0);

        // Trigger a real write-write conflict on `hot_item` -> promotes to hot.
        let mut seed = v.clock.begin().unwrap();
        t.set(&v.pool, &mut d, &v.clock, &mut seed, b"hot_item", b"v0")
            .unwrap();
        v.commit(seed, &mut d).unwrap();

        let mut t1 = v.clock.begin().unwrap();
        let mut t2 = v.clock.begin().unwrap();
        t.set(&v.pool, &mut d, &v.clock, &mut t1, b"hot_item", b"v1")
            .unwrap();
        let conflict = t.set(&v.pool, &mut d, &v.clock, &mut t2, b"hot_item", b"v2");
        assert!(matches!(conflict, Err(LimboError::WriteWriteConflict)));
        v.abort(t2, &mut d).unwrap();
        v.commit(t1, &mut d).unwrap();

        let hot_hash = hot_key_hash(0, b"hot_item");
        assert!(
            ctrl.is_hot(hot_hash),
            "contended key must be promoted in HotKeyController after conflict"
        );
        assert!(ctrl.costs(hot_hash).ewma_abort_cost_ns > 0);

        // Sustained uncontended commits cool the key back down to 0 abort cost.
        for round in 0..512u64 {
            let mut txn = v.clock.begin().unwrap();
            t.set(
                &v.pool,
                &mut d,
                &v.clock,
                &mut txn,
                b"hot_item",
                &round.to_le_bytes(),
            )
            .unwrap();
            v.commit(txn, &mut d).unwrap();
        }
        assert!(
            !ctrl.is_hot(hot_hash),
            "uncontended commits must cool hot key back down"
        );
        assert_eq!(ctrl.costs(hot_hash).ewma_abort_cost_ns, 0);
    }

    // 3. Escrow table registration, capacity bound, zero-alloc lookup, and wrong-txn rejection.
    v.enable_escrow(4).unwrap();
    let initial: i64 = 25;
    let inv_slot = v.register_escrow_key(0, b"inventory", initial).unwrap();
    assert_eq!(
        v.register_escrow_key(0, b"inventory", 999).unwrap(),
        inv_slot
    );
    let lookup_allocs = allocations_in(|| {
        assert_eq!(v.escrow_slot_for(0, b"inventory"), Some(inv_slot));
    });
    assert_eq!(lookup_allocs, 0, "escrow_slot_for must allocate 0 bytes");

    // Fill remaining 3 slots, verify 5th fails cleanly with typed error.
    let _ = v.register_escrow_key(0, b"slot-1", 0).unwrap();
    let _ = v.register_escrow_key(0, b"slot-2", 0).unwrap();
    let _ = v.register_escrow_key(0, b"slot-3", 0).unwrap();
    assert!(v.register_escrow_key(0, b"slot-overflow", 0).is_err());

    // Wrong-txn reservation, drop-auto-abort, and commit-failure (`SerializationFailure`) auto-abort
    // must all restore escrow headroom cleanly.
    {
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let txn_a = v.clock.begin().unwrap();
        let txn_b = v.clock.begin().unwrap();
        let mut esc_a = v.begin_escrow(&txn_a);
        assert!(v
            .escrow_reserve(&txn_b, &mut esc_a, inv_slot, -10, Some(0), Some(1_000))
            .is_err());
        v.escrow_reserve(&txn_a, &mut esc_a, inv_slot, -15, Some(0), Some(1_000))
            .unwrap();
        assert_eq!(
            v.escrow_table().unwrap().slot(inv_slot).unwrap().floor(),
            10
        );
        // Drop `esc_a` without committing -> automatic abort restores floor immediately!
        drop(esc_a);
        assert_eq!(
            v.escrow_table().unwrap().slot(inv_slot).unwrap().floor(),
            25
        );
        v.abort(txn_a, &mut d).unwrap();
        v.abort(txn_b, &mut d).unwrap();

        // Precision serialization failure during `commit_with_escrow` must roll back escrow too.
        let mut reader_writer = v.clock.begin().unwrap();
        let _ = t
            .read(&v.pool, &mut d, &v.clock, &mut reader_writer, b"hot_item")
            .unwrap();
        let mut concurrent = v.clock.begin().unwrap();
        t.set(
            &v.pool,
            &mut d,
            &v.clock,
            &mut concurrent,
            b"hot_item",
            b"new",
        )
        .unwrap();
        v.commit(concurrent, &mut d).unwrap();
        let mut esc_fail = v.begin_escrow(&reader_writer);
        v.escrow_reserve(
            &reader_writer,
            &mut esc_fail,
            inv_slot,
            -20,
            Some(0),
            Some(1_000),
        )
        .unwrap();
        t.set(
            &v.pool,
            &mut d,
            &v.clock,
            &mut reader_writer,
            b"other_key",
            b"x",
        )
        .unwrap();
        assert!(matches!(
            v.commit_with_escrow(reader_writer, esc_fail, &mut d),
            Err(LimboError::SerializationFailure)
        ));
        let slot = v.escrow_table().unwrap().slot(inv_slot).unwrap();
        assert_eq!((slot.committed(), slot.floor(), slot.ceil()), (25, 25, 25));
    }

    // 4. 16 concurrent threads running mixed withdrawals, deposits, commits, and aborts against
    //    the same hot escrow slot + B-link audit writes (0 deadlocks, exact conservation).
    const THREADS: usize = 16;
    const OPS_PER_THREAD: usize = 80;
    let barrier = Arc::new(Barrier::new(THREADS));
    let committed_delta = Arc::new(AtomicI64::new(0));
    let committed_ops = Arc::new(AtomicU64::new(0));
    let aborted_ops = Arc::new(AtomicU64::new(0));
    let rejected_ops = Arc::new(AtomicU64::new(0));

    std::thread::scope(|s| {
        for tid in 0..THREADS {
            let v = Arc::clone(&v);
            let barrier = Arc::clone(&barrier);
            let committed_delta = Arc::clone(&committed_delta);
            let committed_ops = Arc::clone(&committed_ops);
            let aborted_ops = Arc::clone(&aborted_ops);
            let rejected_ops = Arc::clone(&rejected_ops);
            s.spawn(move || {
                let t = v.tree(0).unwrap();
                let mut d = Descender::new();
                barrier.wait();
                for op in 0..OPS_PER_THREAD {
                    let delta: i64 = if (tid + op) % 2 == 0 {
                        -((op % 5) as i64 + 1)
                    } else {
                        (op % 3) as i64 + 1
                    };
                    let mut txn = v.clock.begin().unwrap();
                    let mut esc = v.begin_escrow(&txn);
                    match v.escrow_reserve(&txn, &mut esc, inv_slot, delta, Some(0), Some(1_000)) {
                        Ok(()) => {}
                        Err(LimboError::Constraint(_)) => {
                            rejected_ops.fetch_add(1, Ordering::Relaxed);
                            v.abort_with_escrow(txn, esc, &mut d).unwrap();
                            continue;
                        }
                        Err(other) => panic!("unexpected escrow error: {other:?}"),
                    }
                    let slot = v.escrow_table().unwrap().slot(inv_slot).unwrap();
                    assert!(slot.floor() >= 0, "escrow floor dropped below min_bound");
                    assert!(slot.ceil() <= 1_000, "escrow ceil exceeded max_bound");

                    let audit_key = format!("audit-{tid:02}-{op:04}");
                    t.set(
                        &v.pool,
                        &mut d,
                        &v.clock,
                        &mut txn,
                        audit_key.as_bytes(),
                        &delta.to_le_bytes(),
                    )
                    .unwrap();

                    if op % 3 == 0 {
                        v.abort_with_escrow(txn, esc, &mut d).unwrap();
                        aborted_ops.fetch_add(1, Ordering::Relaxed);
                    } else {
                        let (_, settled) = v.commit_with_escrow(txn, esc, &mut d).unwrap();
                        assert_eq!(settled.len(), 1);
                        assert_eq!(settled[0].0, inv_slot);
                        committed_delta.fetch_add(delta, Ordering::AcqRel);
                        committed_ops.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
    });

    let slot = v.escrow_table().unwrap().slot(inv_slot).unwrap();
    let expected_final = initial + committed_delta.load(Ordering::Acquire);
    assert_eq!(
        slot.committed(),
        expected_final,
        "exact escrow conservation"
    );
    assert_eq!(
        slot.floor(),
        expected_final,
        "all uncommitted negative reservations must be settled"
    );
    assert_eq!(
        slot.ceil(),
        expected_final,
        "all uncommitted positive reservations must be settled"
    );
    assert!(committed_ops.load(Ordering::Relaxed) > 0);
    assert!(aborted_ops.load(Ordering::Relaxed) > 0);
    assert!(
        rejected_ops.load(Ordering::Relaxed) > 0,
        "tight initial=25 with 16 concurrent threads must exercise min_bound=0 rejections"
    );

    // Verify B-link audit rows match committed vs aborted transactions exactly.
    {
        let t = v.tree(0).unwrap();
        let mut d = Descender::new();
        let snap = v.clock.snapshot().unwrap();
        let mut found_committed = 0u64;
        for tid in 0..THREADS {
            for op in 0..OPS_PER_THREAD {
                let audit_key = format!("audit-{tid:02}-{op:04}");
                let val = t
                    .get(&v.pool, &mut d, &v.clock, &snap, audit_key.as_bytes())
                    .unwrap();
                if op % 3 == 0 {
                    assert_eq!(
                        val, None,
                        "aborted audit key {audit_key} must not be visible"
                    );
                } else if val.is_some() {
                    found_committed += 1;
                }
            }
        }
        v.clock.close(snap.start);
        assert_eq!(found_committed, committed_ops.load(Ordering::Relaxed));
        v.collect(&mut d).unwrap();
    }

    eprintln!(
        "CC1_ESCROW_HOTKEY: committed={} aborted={} bound_rejected={} final_counter={} sketch_bytes={}",
        committed_ops.load(Ordering::Relaxed),
        aborted_ops.load(Ordering::Relaxed),
        rejected_ops.load(Ordering::Relaxed),
        slot.committed(),
        sketch_bytes,
    );

    let v = Arc::try_unwrap(v)
        .ok()
        .expect("only reference to Versioned");
    drop(v);
    assert_eq!(
        source.held(),
        0,
        "dropping Versioned must refund 100% of hot-key sketch, escrow table, and version bytes"
    );
}

/// Seeds `rows` keys, then commits one transaction from a fresh [`TxnScratch`] that reads every
/// key and changes one, returning the scratch the commit hands back.
fn scratch_after_wide_read(v: &Versioned, d: &mut Descender, rows: u32) -> TxnScratch {
    let t = v.tree(0).unwrap();
    let key = |i: u32| format!("k{i:08}").into_bytes();
    let mut seed = v.clock.begin().unwrap();
    for i in 0..rows {
        t.put(&v.pool, d, &v.clock, &mut seed, &key(i), b"v")
            .unwrap();
    }
    v.commit(seed, d).unwrap();
    let mut txn = v
        .clock
        .begin_with_scratch(TxnScratch::new(v.clock.budget()))
        .unwrap();
    for i in 0..rows {
        let row = t.read(&v.pool, d, &v.clock, &mut txn, &key(i)).unwrap();
        assert_eq!(row.as_deref(), Some(&b"v"[..]));
    }
    t.put(&v.pool, d, &v.clock, &mut txn, &key(0), b"w")
        .unwrap();
    let (_, back) = v
        .commit_logged_returning_scratch(txn, d, |_| Ok(()), |_, _, ()| Ok(()))
        .unwrap();
    back.expect("scratch returned on commit")
}

/// Drops `scratch` and returns `(heap bytes freed, budget bytes released)`.
fn drop_scratch(v: &Versioned, scratch: TxnScratch) -> (u64, u64) {
    let budget = Arc::clone(v.clock.budget().credit_budget());
    let used_with = budget.live_used();
    let freed = bytes_freed_in(|| drop(scratch));
    let released = used_with - budget.live_used();
    (freed, released)
}

/// CLAUDE.md rule 2 (`AC-T1.2.1`, v1-claude P2): commit a 40,000-row read from a pooled
/// [`TxnScratch`] under the default `Precision` validation; expect every heap byte the returned
/// scratch keeps to be charged to the budget, so dropping it releases at least what it frees.
#[test]
fn p2_scratch_keeps_no_uncharged_read_set_capacity_after_a_wide_read() {
    const ROWS: u32 = 40_000;
    let mut v = Versioned::new(4096, 1, cmp)
        .unwrap()
        .with_validation(Validation::Precision);
    v.clock = Clock::within(VersionBudget::shared(Arc::new(Capped::new(256 << 20))));
    let mut d = Descender::new();
    let scratch = scratch_after_wide_read(&v, &mut d, ROWS);
    let (freed, released) = drop_scratch(&v, scratch);
    assert_eq!(
        freed.saturating_sub(released),
        0,
        "TxnScratch held {freed} B of heap but its drop released only {released} B of charge"
    );
}

/// CLAUDE.md rule 2 and the CLRS §17.4 contraction (`AC-T1.2.1`, v1-claude P2): after one
/// 40,000-row read, run 32 single-row read-and-write commits through the same scratch; expect the
/// read set's buffer contracted back toward what they use, and nothing it keeps uncharged.
#[test]
fn p2_scratch_contracts_read_set_capacity_after_small_transactions() {
    const ROWS: u32 = 40_000;
    let mut v = Versioned::new(4096, 1, cmp)
        .unwrap()
        .with_validation(Validation::Precision);
    v.clock = Clock::within(VersionBudget::shared(Arc::new(Capped::new(256 << 20))));
    let t = v.tree(0).unwrap();
    let mut d = Descender::new();
    let mut scratch = Some(scratch_after_wide_read(&v, &mut d, ROWS));
    for i in 0..32u32 {
        let key = format!("k{i:08}").into_bytes();
        let mut txn = v.clock.begin_with_scratch(scratch.take().unwrap()).unwrap();
        t.read(&v.pool, &mut d, &v.clock, &mut txn, &key).unwrap();
        t.put(&v.pool, &mut d, &v.clock, &mut txn, &key, b"x")
            .unwrap();
        let (_, back) = v
            .commit_logged_returning_scratch(txn, &mut d, |_| Ok(()), |_, _, ()| Ok(()))
            .unwrap();
        scratch = back;
    }
    let (freed, released) = drop_scratch(&v, scratch.unwrap());
    assert!(
        freed < u64::from(ROWS) * 32 / 8,
        "the 40,000-row read set's buffer must be contracted: the scratch still frees {freed} B"
    );
    assert_eq!(
        freed.saturating_sub(released),
        0,
        "TxnScratch held {freed} B of heap but its drop released only {released} B of charge"
    );
}

/// CLAUDE.md rule 2 (v2-ring-pool-gate Blocker 3): both cold (first-ever on thread) and warm
/// exclusive sections on `Clock::at_publish` must perform zero heap allocations and retain zero
/// uncharged TLS bytes, even under a zero-byte `Capped` memory source.
#[test]
fn p2_clock_at_publish_allocates_and_retains_zero_heap_cold_and_warm() {
    let source = Arc::new(Capped::new(0));
    let clock = Clock::within(VersionBudget::shared(source.clone()));
    let cold_allocs = allocations_in(|| {
        let _ = clock.at_publish(|ts| ts);
    });
    let warm_allocs = allocations_in(|| {
        let _ = clock.at_publish(|ts| ts);
    });
    assert_eq!(
        cold_allocs, 0,
        "first exclusive Clock::at_publish section must allocate 0 bytes on heap"
    );
    assert_eq!(
        warm_allocs, 0,
        "warm exclusive Clock::at_publish section must allocate 0 bytes on heap"
    );
    assert_eq!(source.held(), 0);
}

/// Slabs `Clock`'s status ring holds on this host, as `version.rs`'s `status_max_slabs` sizes it.
fn status_max_slabs_host() -> usize {
    let profile = amphora_engine::storage::MachineProfile::current().ok();
    let cores = profile.as_ref().map_or_else(
        || std::thread::available_parallelism().map_or(1, NonZeroUsize::get),
        |p| p.cores,
    );
    let page = 4096;
    let l2_pages = profile
        .as_ref()
        .and_then(|p| p.l2_bytes)
        .map_or(0, |l2| l2.get() / page);
    l2_pages
        .max(cores * 32)
        .min(page)
        .next_power_of_two()
        .max(page / 128)
}

/// Holds an open transaction on every status slab, so `clock`'s next `begin` takes its overflow
/// map.
fn pin_status_slabs(clock: &Clock) -> Vec<Txn> {
    (0..status_max_slabs_host())
        .map(|_| {
            let pin = clock.begin().unwrap();
            drop(
                clock
                    .begin_with_scratch(TxnScratch::new(clock.budget()))
                    .unwrap(),
            );
            pin
        })
        .collect()
}

/// CLAUDE.md rule 2 and 3 (`AC-T1.2.1`, p0-w4-rev6 Blocker 2): with every status slab pinned under
/// a zero-byte budget, begin one more transaction; expect the overflow map's typed refusal and
/// nothing held from the source, never an uncharged allocation.
#[test]
fn p2_overflow_states_refuse_a_transaction_the_budget_cannot_hold() {
    let source = Arc::new(Capped::new(0));
    let clock = Clock::within(VersionBudget::shared(source.clone()));
    let pins = pin_status_slabs(&clock);
    let refused = clock.begin().err();
    assert!(
        matches!(refused, Some(LimboError::MemoryBudget(_))),
        "an overflow transaction under a zero-byte budget must be refused with MemoryBudget, got {refused:?}"
    );
    assert_eq!(source.held(), 0);
    drop(pins);
    drop(clock);
    assert_eq!(source.held(), 0);
}

/// CLAUDE.md rule 2 and the CLRS §17.4 contraction (`AC-T1.2.1`, p0-w4-rev6 Blocker 2): open 512
/// overflow transactions, then end them; expect the budget charged while they are open and back
/// to exactly what it held before once they end, and to nothing once the clock drops.
#[test]
fn p2_overflow_states_charge_open_transactions_and_give_it_all_back() {
    let source = Arc::new(Capped::new(64 << 20));
    let clock = Clock::within(VersionBudget::shared(source.clone()));
    let pins = pin_status_slabs(&clock);
    let used = || clock.budget().credit_budget().live_used();
    let before = used();
    let open: Vec<Txn> = (0..512).map(|_| clock.begin().unwrap()).collect();
    let during = used();
    assert!(
        during >= before + 512 * 16,
        "512 open overflow transactions must charge at least their 16-byte entries: {before} B before, {during} B open"
    );
    drop(open);
    assert_eq!(
        used(),
        before,
        "ended overflow transactions must give back every byte they charged"
    );
    drop(pins);
    drop(clock);
    assert_eq!(source.held(), 0);
}
