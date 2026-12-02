//! Integration tests for W4-C3 (§16.4): cross-use idle-credit reclaim between
//! `amphora::memory::Budget` (`take` and `take_until` across all 5 `Use`s), `StorageMemory`, and
//! `amphora_engine::storage::versioned::version::Versioned` at tight memory caps.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora::memory::{Budget, Ending, Reading, Readings, StorageMemory, Use};
use amphora_api::Refusal;
use amphora_engine::storage::versioned::blink::{Comparator, Descender};
use amphora_engine::storage::versioned::memory::{Source, has_waiters, register_reclaimer};
use amphora_engine::storage::versioned::pool::Pool;
use amphora_engine::storage::versioned::version::Versioned;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Serializes tests in this integration binary that assert exact idle-credit balances or exercise
/// process-wide `RECLAIMERS` / `WAITING_COUNT` state so parallel `--test-threads` runs stay 100%
/// isolated and deterministic.
static PROCESS_RECLAIM_TEST_GATE: Mutex<()> = Mutex::new(());

fn cmp(_: usize) -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

#[derive(Clone)]
struct Fed(Arc<Mutex<Reading>>);

impl Fed {
    fn new(limit: u64) -> Self {
        Self(Arc::new(Mutex::new(Reading {
            limit: Some(limit),
            resident: Some(0),
        })))
    }
}

impl Readings for Fed {
    fn read(&self) -> Reading {
        *self.0.lock().unwrap()
    }
}

/// Populate `v` under a snapshot so `version::Budget` holds both live bytes and idle shard credit
/// (`taken() > held() > 0`). Returns `(snapshot_start, idle_bytes)`.
fn build_idle_credit(v: &Versioned, rows: u32, payload_len: usize) -> (u64, u64) {
    let t = v.tree(0).unwrap();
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

    // Trigger doubling on the shard and then abort so idle credit remains above the 1/4 shrink
    // threshold (`taken() > held() > 0`).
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
        "expected idle shard credit (taken > held > 0), got taken={taken}, held={held}"
    );
    (snap.start, taken - held)
}

/// W4-C3 (§16.4): `amphora::memory::Budget::take` across ALL five `Use` classes (`Queues`,
/// `Images`, `Caches`, `Chunks`, `Sessions`) reclaims idle `version::Budget` shard credit cleanly
/// at tight caps with zero false refusals.
#[test]
fn w4_c3_budget_take_reclaims_idle_version_credit_across_all_five_uses() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let cap: u64 = 512 * 1024;
    for used in [
        Use::Queues,
        Use::Images,
        Use::Caches,
        Use::Chunks,
        Use::Sessions,
    ] {
        let budget = Budget::new(Box::new(Fed::new(cap)));
        let source: Arc<dyn Source> = Arc::new(StorageMemory(Arc::clone(&budget)));
        let v = Versioned::new_in(Pool::shared(source), 1, cmp).unwrap();

        let (snap, idle) = build_idle_credit(&v, 24, 512);
        assert!(
            idle >= 4 * 1024,
            "expected >= 4 KiB idle credit, got {idle}"
        );

        let caches_before = budget.held(Use::Caches);
        let free_without_reclaim = cap - caches_before;
        // Request strictly more than currently free without reclaim, but fitting once idle credit
        // is returned to `Use::Caches`.
        let ask = free_without_reclaim + (idle / 2);
        assert!(
            ask <= cap - (caches_before - idle),
            "ask={ask} must fit after reclaiming {idle}"
        );

        let charge = budget.take(used, ask).unwrap_or_else(|e| {
            panic!("Budget::take({used:?}, {ask}) must reclaim idle credit, got {e:?}")
        });
        assert_eq!(charge.bytes(), ask);
        assert_eq!(
            v.clock.budget().taken(),
            v.clock.budget().held(),
            "idle shard credit must be reclaimed for {used:?}"
        );

        drop(charge);
        v.clock.close(snap);
        v.collect(&mut Descender::new()).unwrap();
        drop(v);
        assert_eq!(budget.held(Use::Caches), 0);
        assert_eq!(budget.held(used), 0);
    }
}

/// W4-C3 (§16.4): `amphora::memory::Budget::take_until` on `Use::Queues` and `Use::Chunks`
/// reclaims idle `version::Budget` shard credit immediately without parking or deadlocking on
/// `Waiters::told`, while preserving `Ending` and over-limit `TooLarge` semantics.
#[test]
fn w4_c3_budget_take_until_reclaims_idle_credit_without_parking_or_deadlock() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let cap: u64 = 512 * 1024;
    for used in [Use::Queues, Use::Chunks] {
        let budget = Budget::new(Box::new(Fed::new(cap)));
        let source: Arc<dyn Source> = Arc::new(StorageMemory(Arc::clone(&budget)));
        let v = Versioned::new_in(Pool::shared(source), 1, cmp).unwrap();

        let (snap, idle) = build_idle_credit(&v, 24, 512);
        let caches_before = budget.held(Use::Caches);
        let ask = (cap - caches_before) + (idle / 2);

        let mut waits = 0u32;
        let charge = budget
            .take_until(
                used,
                ask,
                Instant::now() + Duration::from_secs(5),
                &Ending::new(),
                || waits += 1,
            )
            .unwrap_or_else(|e| panic!("take_until({used:?}, {ask}) failed: {e:?}"));
        assert_eq!(charge.bytes(), ask);
        assert_eq!(
            waits, 0,
            "reclaiming idle shard credit must satisfy take_until without parking"
        );
        assert_eq!(v.clock.budget().taken(), v.clock.budget().held());
        drop(charge);

        // Over-limit request must still be refused immediately with `TooLarge`, zero waits.
        let mut over_waits = 0u32;
        let over = budget.take_until(
            used,
            cap + 1,
            Instant::now() + Duration::from_secs(5),
            &Ending::new(),
            || over_waits += 1,
        );
        assert!(
            matches!(over, Err(Refusal::TooLarge { .. })),
            "{:?}",
            over.err()
        );
        assert_eq!(over_waits, 0);

        v.clock.close(snap);
        drop(v);
        assert_eq!(budget.held(Use::Caches), 0);
        assert_eq!(budget.held(used), 0);
    }
}

/// W4-C3 (§16.4): concurrent cross-use pressure (`Use::Queues` + `Use::Chunks` `take`/`take_until`
/// alongside two `Versioned` DBs sharing one tight `StorageMemory`) stays deadlock-free with zero
/// leaked bytes.
#[test]
fn w4_c3_concurrent_cross_use_pressure_no_deadlock_or_leak() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let cap: u64 = 1024 * 1024;
    let budget = Budget::new(Box::new(Fed::new(cap)));
    let source: Arc<dyn Source> = Arc::new(StorageMemory(Arc::clone(&budget)));
    let db1 = Arc::new(Versioned::new_in(Pool::shared(source.clone()), 1, cmp).unwrap());
    let db2 = Arc::new(Versioned::new_in(Pool::shared(source), 1, cmp).unwrap());

    let deadline = Instant::now() + Duration::from_secs(10);
    std::thread::scope(|s| {
        for (idx, db) in [(0u32, db1.clone()), (1u32, db2.clone())] {
            s.spawn(move || {
                let t = db.tree(0).unwrap();
                let mut d = Descender::new();
                for iter in 0..32u32 {
                    let mut txn = db.clock.begin().unwrap();
                    let key = ((idx << 16) | (iter % 16)).to_be_bytes();
                    match t.put(&db.pool, &mut d, &db.clock, &mut txn, &key, &[b'w'; 512]) {
                        Ok(_) => {
                            let _ = db.commit(txn, &mut d);
                        }
                        Err(_) => {
                            let _ = db.abort(txn, &mut d);
                        }
                    }
                    if iter % 4 == 0 {
                        let _ = db.collect(&mut d);
                    }
                }
            });
        }
        for used in [Use::Queues, Use::Chunks] {
            let budget = Arc::clone(&budget);
            s.spawn(move || {
                for _ in 0..32 {
                    if let Ok(charge) = budget.take(used, 256 * 1024) {
                        std::thread::yield_now();
                        drop(charge);
                    }
                    if let Ok(charge) = budget.take_until(
                        used,
                        256 * 1024,
                        Instant::now() + Duration::from_millis(200),
                        &Ending::new(),
                        || {},
                    ) {
                        std::thread::yield_now();
                        drop(charge);
                    }
                }
            });
        }
    });
    assert!(
        Instant::now() < deadline,
        "concurrent cross-use pressure took too long (possible deadlock/livelock)"
    );
    db1.collect(&mut Descender::new()).unwrap();
    db2.collect(&mut Descender::new()).unwrap();
    drop(db1);
    drop(db2);
    for used in [
        Use::Queues,
        Use::Images,
        Use::Caches,
        Use::Chunks,
        Use::Sessions,
    ] {
        assert_eq!(budget.held(used), 0, "leaked bytes in {used:?}");
    }
}

/// W4-C3 (§16.4): `StorageMemory::take` reclaims idle credit for peer `Versioned` DBs sharing the
/// same `amphora::memory::Budget`, and concurrent cross-use pressure stays deadlock-free with zero
/// leaked bytes.
#[test]
fn w4_c3_storage_memory_cross_db_and_concurrent_cross_use_reclaim_no_deadlock() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let cap: u64 = 512 * 1024;
    let budget = Budget::new(Box::new(Fed::new(cap)));
    let source: Arc<dyn Source> = Arc::new(StorageMemory(Arc::clone(&budget)));
    let db1 = Arc::new(Versioned::new_in(Pool::shared(source.clone()), 1, cmp).unwrap());
    let db2 = Arc::new(Versioned::new_in(Pool::shared(source), 1, cmp).unwrap());

    let (snap1, idle1) = build_idle_credit(&db1, 24, 512);
    assert!(
        idle1 >= 8 * 1024,
        "expected >= 8 KiB idle credit, got {idle1}"
    );
    let caches_before = budget.held(Use::Caches);
    // Pin almost all un-reclaimed headroom in `Use::Queues` so DB 2 MUST reclaim DB 1's idle
    // credit through `StorageMemory::take` / peer `version::Budget::reserve_on`.
    let pin_bytes = (cap - caches_before).saturating_sub(256);
    let pin = budget.take(Use::Queues, pin_bytes).unwrap();

    let t2 = db2.tree(0).unwrap();
    let mut d2 = Descender::new();
    let mut txn2 = db2.clock.begin().unwrap();
    // 4 x 512 B fits in DB 2's root leaf without splitting while its version + op charges
    // (~4.5 KiB) far exceed the 256 B un-reclaimed headroom.
    for k in 0..4u32 {
        t2.put(
            &db2.pool,
            &mut d2,
            &db2.clock,
            &mut txn2,
            &k.to_be_bytes(),
            &[b'q'; 512],
        )
        .expect("DB 2 must reclaim DB 1 idle shard credit through StorageMemory");
    }
    db2.commit(txn2, &mut d2).unwrap();
    assert_eq!(
        db1.clock.budget().taken(),
        db1.clock.budget().held(),
        "DB 1 idle credit must be reclaimed through StorageMemory"
    );

    drop(pin);
    db1.clock.close(snap1);
    db1.collect(&mut Descender::new()).unwrap();
    db2.collect(&mut Descender::new()).unwrap();
    drop(db1);
    drop(db2);
    for used in [
        Use::Queues,
        Use::Images,
        Use::Caches,
        Use::Chunks,
        Use::Sessions,
    ] {
        assert_eq!(budget.held(used), 0, "leaked bytes in {used:?}");
    }
}

/// W4-C3 R2 (`retained-pair`): when two retained `Arc<VTree>` handles outlive `Versioned::drop`,
/// dropping one makes its freed shard credit immediately reclaimable by peer `Use`s on the shared
/// `amphora::memory::Budget` (no unregistered `ReclaimGuard`).
#[test]
fn w4_c3_r2_retained_pair_trees_reclaim_idle_credit_to_peer_use_past_versioned_drop() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let cap: u64 = 64 * 1024;
    let process = Budget::new(Box::new(Fed::new(cap)));
    let source: Arc<dyn Source> = Arc::new(StorageMemory(Arc::clone(&process)));
    let db = Versioned::new_in(Pool::shared(source), 2, cmp).unwrap();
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
    assert!(live > 0 && live.is_multiple_of(2));

    drop(db);
    assert_eq!(
        process.held(Use::Caches),
        live,
        "both retained trees must keep their live charges after Versioned drops"
    );

    drop(a);
    let request = cap - live / 2;
    let outcome = process.take(Use::Queues, request);
    assert!(
        outcome.is_ok(),
        "idle credit from dropped retained tree must be reclaimable by peer Use::Queues, got {:?}",
        outcome.as_ref().map(|c| c.bytes())
    );
    drop(outcome);
    drop(b);
    assert_eq!(process.held(Use::Caches), 0);
    assert_eq!(process.held(Use::Queues), 0);
}

/// W4-C3 R2 (`parked-waiter`): a `Budget::take_until` waiter that parks BEFORE `version::Budget`
/// releases bytes must wake immediately and receive the freed credit instead of timing out while
/// idle shard credit sits unreturned.
#[test]
fn w4_c3_r2_parked_take_until_waiter_wakes_when_version_budget_releases_credit() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert!(!has_waiters());
    let cap: u64 = 64 * 1024;
    let process = Budget::new(Box::new(Fed::new(cap)));
    let db = Versioned::new_in(
        Pool::shared(Arc::new(StorageMemory(Arc::clone(&process)))),
        1,
        cmp,
    )
    .unwrap();
    let tree = db.tree(0).unwrap();
    let mut d = Descender::new();
    let mut keep = db.clock.begin().unwrap();
    let mut release = db.clock.begin().unwrap();
    tree.read(&db.pool, &mut d, &db.clock, &mut keep, b"k")
        .unwrap();
    let one = db.budget_held();
    assert!(one > 0);
    tree.read(&db.pool, &mut d, &db.clock, &mut release, b"k")
        .unwrap();
    assert_eq!(db.budget_held(), 2 * one);

    let pin = process
        .take(Use::Sessions, cap - process.held(Use::Caches))
        .unwrap();
    let (ready, parked) = std::sync::mpsc::channel();
    let waiter_budget = Arc::clone(&process);
    let waiter = std::thread::spawn(move || {
        waiter_budget.take_until(
            Use::Queues,
            one,
            Instant::now() + Duration::from_secs(2),
            &Ending::new(),
            || {
                let _ = ready.send(());
            },
        )
    });
    // Wait strictly until the waiter has entered `Waiters::until` and parked.
    parked.recv_timeout(Duration::from_secs(5)).unwrap();

    // Release one txn's bytes on `version::Budget` (normally retained as idle credit above 1/4).
    db.abort(release, &mut d).unwrap();
    let outcome = waiter.join().unwrap();
    assert!(
        outcome.is_ok(),
        "parked take_until waiter must wake when version::Budget releases credit, got {:?}",
        outcome.as_ref().map(|c| c.bytes())
    );
    assert_eq!(outcome.as_ref().unwrap().bytes(), one);
    assert_eq!(
        db.clock.budget().taken(),
        db.budget_held(),
        "version::Budget must return released slack directly while a waiter is parked"
    );

    drop(outcome);
    drop(pin);
    db.abort(keep, &mut d).unwrap();
    drop(tree);
    drop(db);
    for used in [
        Use::Queues,
        Use::Images,
        Use::Caches,
        Use::Chunks,
        Use::Sessions,
    ] {
        assert_eq!(process.held(used), 0, "leaked bytes in {used:?}");
    }
    assert!(
        !has_waiters(),
        "waiter count must return to 0 after take_until completes"
    );
}

/// W4-C3 R2 (`parked-waiter` Dekker race): barrier-synchronized concurrent `Budget::take_until`
/// and `version::Budget::release_on` across 64 rounds must produce zero lost wakeups, zero
/// timeouts, zero leaks, and `has_waiters() == false` afterward.
#[test]
fn w4_c3_r2_concurrent_take_until_and_version_release_dekker_race_zero_lost_wakeups() {
    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    assert!(!has_waiters());
    let cap: u64 = 64 * 1024;
    let process = Budget::new(Box::new(Fed::new(cap)));
    let db = Versioned::new_in(
        Pool::shared(Arc::new(StorageMemory(Arc::clone(&process)))),
        1,
        cmp,
    )
    .unwrap();
    let tree = db.tree(0).unwrap();
    let mut d = Descender::new();

    for round in 0..64u32 {
        let mut keep = db.clock.begin().unwrap();
        let mut release = db.clock.begin().unwrap();
        tree.read(&db.pool, &mut d, &db.clock, &mut keep, b"k")
            .unwrap();
        let one = db.budget_held();
        assert!(one > 0);
        tree.read(&db.pool, &mut d, &db.clock, &mut release, b"k")
            .unwrap();
        assert_eq!(db.budget_held(), 2 * one);

        let pin = process
            .take(Use::Sessions, cap - process.held(Use::Caches))
            .unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let waiter_budget = Arc::clone(&process);
        let waiter_barrier = Arc::clone(&barrier);
        let waiter = std::thread::spawn(move || {
            waiter_barrier.wait();
            waiter_budget.take_until(
                Use::Queues,
                one,
                Instant::now() + Duration::from_secs(2),
                &Ending::new(),
                || {},
            )
        });
        barrier.wait();
        db.abort(release, &mut d).unwrap();
        let outcome = waiter.join().unwrap();
        assert!(
            outcome.is_ok(),
            "round {round}: concurrent take_until vs version::Budget release lost wakeup: {:?}",
            outcome.as_ref().map(|c| c.bytes())
        );
        assert_eq!(outcome.as_ref().unwrap().bytes(), one);
        drop(outcome);
        drop(pin);
        db.abort(keep, &mut d).unwrap();
    }

    drop(tree);
    drop(db);
    for used in [
        Use::Queues,
        Use::Images,
        Use::Caches,
        Use::Chunks,
        Use::Sessions,
    ] {
        assert_eq!(process.held(used), 0, "leaked bytes in {used:?}");
    }
    assert!(!has_waiters());
}

/// W4-C3 R3 (P4): `StorageMemory::take` already runs `reclaim_idle_credits()` on capacity refusal,
/// so `Pool::take_from_source` and `version::Budget::reserve_on` must NOT issue duplicate
/// process-wide global sweeps on top of `StorageMemory`.
#[test]
fn w4_c3_r3_storage_memory_refusal_avoids_redundant_global_reclaim_sweeps() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let _gate = PROCESS_RECLAIM_TEST_GATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let caller = std::thread::current().id();
    let sweeps = Arc::new(AtomicU64::new(0));
    let sweeps_cb = Arc::clone(&sweeps);
    let _probe = register_reclaimer(Arc::new(move || {
        if std::thread::current().id() == caller {
            sweeps_cb.fetch_add(1, Ordering::AcqRel);
        }
        0
    }));

    // Part A: refused `Pool::allocate` on full `StorageMemory` runs at most 1 global sweep (not 3).
    {
        let cap: u64 = 64 * 1024;
        let process = Budget::new(Box::new(Fed::new(cap)));
        let source: Arc<dyn Source> = Arc::new(StorageMemory(Arc::clone(&process)));
        assert!(source.reclaims_on_refusal());
        let pool = Pool::shared(source);
        let pin = process.take(Use::Sessions, cap).unwrap();

        sweeps.store(0, Ordering::Release);
        assert!(pool.allocate().is_err());
        assert_eq!(
            sweeps.load(Ordering::Acquire),
            1,
            "refused Pool::allocate on StorageMemory must run exactly 1 global reclaim sweep"
        );
        drop(pin);
        drop(pool);
        assert_eq!(process.held(Use::Caches), 0);
    }

    // Part B: refused `version::Budget::reserve_on` (`more == need`, fresh shard) runs exactly 1
    // global sweep (not 3), and with `more > need` runs at most 2 (zero Pass-2 duplicate sweeps).
    {
        let cap: u64 = 64 * 1024;
        let process = Budget::new(Box::new(Fed::new(cap)));
        let source: Arc<dyn Source> = Arc::new(StorageMemory(Arc::clone(&process)));
        let db = Versioned::new_in(Pool::shared(source), 1, cmp).unwrap();
        let tree = db.tree(0).unwrap();
        let mut d = Descender::new();
        let mut txn = db.clock.begin().unwrap();
        // Pin all remaining headroom in `Use::Sessions`.
        let pin = process
            .take(Use::Sessions, cap - process.held(Use::Caches))
            .unwrap();

        sweeps.store(0, Ordering::Release);
        assert!(
            tree.put(&db.pool, &mut d, &db.clock, &mut txn, b"k1", b"v1")
                .is_err()
        );
        assert_eq!(
            sweeps.load(Ordering::Acquire),
            1,
            "fresh-shard single reserve_on refusal (tree.put) on StorageMemory must run exactly 1 global sweep"
        );

        // `tree.read` tries point-read reservation then coarsens to a whole-tree `Span` (2
        // `reserve_on` calls), so it must run 1 sweep per `reserve_on` (2 total, not 6).
        sweeps.store(0, Ordering::Release);
        assert!(
            tree.read(&db.pool, &mut d, &db.clock, &mut txn, b"k1")
                .is_err()
        );
        assert_eq!(
            sweeps.load(Ordering::Acquire),
            2,
            "tree.read refusal (point + whole-tree coarsen) on StorageMemory must run 1 sweep per reserve_on"
        );
        drop(pin);

        // Seed shard credit so the next write past credit has `more > need`.
        tree.put(&db.pool, &mut d, &db.clock, &mut txn, b"k0", &[b'a'; 512])
            .unwrap();
        let pin2 = process
            .take(Use::Sessions, cap - process.held(Use::Caches))
            .unwrap();
        let slack = db.clock.budget().taken().saturating_sub(db.budget_held());
        let oversized = vec![b'b'; usize::try_from(slack + 64).unwrap().min(1024)];

        sweeps.store(0, Ordering::Release);
        assert!(
            tree.put(&db.pool, &mut d, &db.clock, &mut txn, b"k2", &oversized)
                .is_err()
        );
        let count = sweeps.load(Ordering::Acquire);
        assert!(
            (1..=2).contains(&count),
            "doubling reserve_on refusal on StorageMemory must run <= 2 global sweeps (got {count})"
        );

        drop(pin2);
        db.abort(txn, &mut d).unwrap();
        drop(tree);
        drop(db);
        assert_eq!(process.held(Use::Caches), 0);
    }
}
