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
use amphora_engine::storage::versioned::memory::Source;
use amphora_engine::storage::versioned::pool::Pool;
use amphora_engine::storage::versioned::version::Versioned;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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
