//! `docs/CONCURRENCY_DESIGN_PT2.md` Phase 6 Item 6.1 in the versioned storage (DAG
//! `P2-INT-STORAGE-B`): point lookups whose B-link descents interleave on one core's
//! `CoreCoroScheduler`, through the tree (`blink::Tree::read_many`) and the durable database
//! (`durable::Database::get_many`), checked against a `BTreeMap` oracle and against one lookup at a
//! time while other threads split the pages under them. Keys are composite, `(tenant_uuid,
//! order_ts, item_id)`, each part big-endian so byte order is the tuple's order.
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

use amphora_engine::storage::machine_profile::{DurabilityKind, MachineProfile};
use amphora_engine::storage::versioned::blink::{Comparator, Descender, Tree};
use amphora_engine::storage::versioned::coro_sched::{CoreCoroScheduler, ProbeSlot};
use amphora_engine::storage::versioned::disk::Simulated;
use amphora_engine::storage::versioned::durable::Database;
use amphora_engine::storage::versioned::page::MAX_CELL;
use amphora_engine::storage::versioned::pool::Pool;
use amphora_engine::LimboError;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread;

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

fn cmp() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

/// SplitMix64 (Steele, Lea & Flood, OOPSLA 2014): seeded, so every run replays.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// `(tenant_uuid, order_ts, item_id)`: a 16-byte tenant id drawn from `tenant`, then the order's
/// time and the item, big-endian.
fn key(tenant: u64, order_ts: u64, item_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(32);
    k.extend_from_slice(&mix(tenant).to_be_bytes());
    k.extend_from_slice(&mix(!tenant).to_be_bytes());
    k.extend_from_slice(&order_ts.to_be_bytes());
    k.extend_from_slice(&item_id.to_be_bytes());
    k
}

/// A value of 1 to `most` bytes drawn from `key` and `version`.
fn value(key: &[u8], version: u64, most: u64) -> Vec<u8> {
    let seed = key.iter().fold(version, |h, b| mix(h ^ u64::from(*b)));
    let len = usize::try_from(1 + seed % most).unwrap();
    (0..len)
        .map(|i| u8::try_from(mix(seed ^ i as u64) & 0xff).unwrap())
        .collect()
}

/// A scheduler of exactly `slots` slots: an L2 that holds that many.
fn scheduler(slots: usize) -> CoreCoroScheduler<usize> {
    let profile = MachineProfile {
        cores: 1,
        os_page_bytes: 4096,
        memory_limit_bytes: 1 << 30,
        l1d_bytes: NonZeroUsize::new(64 * 1024),
        l2_bytes: NonZeroUsize::new(slots * std::mem::size_of::<ProbeSlot<usize>>()),
        large_page_bytes: None,
        durability_kind: DurabilityKind::PosixFdatasync,
    };
    let sched = CoreCoroScheduler::new(&profile).unwrap();
    assert_eq!(sched.capacity(), slots);
    sched
}

fn never() -> bool {
    false
}

/// `tree.read_many` of `keys`, its answers by key's place.
fn read_many(
    tree: &Tree,
    pool: &Pool,
    d: &mut Descender,
    sched: &mut CoreCoroScheduler<usize>,
    keys: &[Vec<u8>],
) -> Vec<Option<Vec<u8>>> {
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let mut got = vec![None; keys.len()];
    let mut answered = vec![false; keys.len()];
    tree.read_many(pool, d, sched, &refs, &never, |i, cell| {
        assert!(!answered[i], "key {i} answered twice");
        answered[i] = true;
        got[i] = cell.map(|c| c.value.to_vec());
        Ok(())
    })
    .unwrap();
    assert!(answered.iter().all(|a| *a), "a key never answered");
    assert_eq!(sched.vacant(), sched.capacity(), "a slot left held");
    got
}

/// Do: fill a tree with even order times for four tenants, then, while three writers fill in the
/// odd ones (splitting the leaves under the probes), look batches of filled and never-written keys
/// up on a 64-slot scheduler and on a 4-slot one (more keys than slots: probes start as slots free
/// up). Expect: every batch answers each key once, as the oracle: the filled keys' values, the
/// never-written keys none; after the writers, a batch of every key is the oracle's and
/// `Tree::get`'s, key for key; batches of many keys dispatched among their probes.
#[test]
fn coro_probes_on_a_splitting_tree_match_a_sorted_map() {
    let pool = Pool::new(8192);
    let tree = Tree::create(&pool, cmp()).unwrap();
    let mut d = Descender::new();
    let mut oracle = Rows::new();
    for tenant in 0..4u64 {
        for ts in (0..600u64).step_by(2) {
            let k = key(tenant, ts, ts * 7);
            let v = value(&k, 0, 40);
            tree.put(&pool, &mut d, &k, &v).unwrap();
            oracle.insert(k, v);
        }
    }
    let filled: Vec<Vec<u8>> = oracle.keys().cloned().collect();
    let absent: Vec<Vec<u8>> = (0..200u64).map(|i| key(9, i, i)).collect();
    let mut wide = scheduler(64);
    let mut narrow = scheduler(4);
    let written: Vec<Rows> = thread::scope(|s| {
        let writers: Vec<_> = (0..3u64)
            .map(|w| {
                let (pool, tree) = (&pool, &tree);
                s.spawn(move || {
                    let mut d = Descender::new();
                    let mut rows = Rows::new();
                    for tenant in 0..4u64 {
                        for ts in (1..600u64).step_by(2).filter(|ts| ts % 3 == w) {
                            let k = key(tenant, ts, ts * 7);
                            let v = value(&k, 1, 40);
                            tree.put(pool, &mut d, &k, &v).unwrap();
                            rows.insert(k, v);
                        }
                    }
                    rows
                })
            })
            .collect();
        for round in 0..120usize {
            let mut batch: Vec<Vec<u8>> = (0..48usize)
                .map(|i| {
                    let at = usize::try_from(mix((round * 48 + i) as u64)).unwrap();
                    filled[at % filled.len()].clone()
                })
                .collect();
            batch.extend(absent.iter().skip(round % 100).take(8).cloned());
            let sched = if round % 2 == 0 {
                &mut wide
            } else {
                &mut narrow
            };
            let got = read_many(&tree, &pool, &mut d, sched, &batch);
            for (k, v) in batch.iter().zip(&got) {
                assert_eq!(v.as_ref(), oracle.get(k), "round {round}");
            }
        }
        writers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    for rows in written {
        oracle.extend(rows);
    }
    let mut every: Vec<Vec<u8>> = oracle.keys().cloned().collect();
    every.extend(absent.iter().cloned());
    for sched in [&mut wide, &mut narrow] {
        let got = read_many(&tree, &pool, &mut d, sched, &every);
        for (k, v) in every.iter().zip(&got) {
            assert_eq!(v.as_ref(), oracle.get(k));
            assert_eq!(*v, tree.get(&pool, &mut d, k).unwrap());
        }
    }
    assert!(wide.dispatch_count() > 0 && narrow.dispatch_count() > 0);
}

/// Do: look one key up at a time on a 64-slot scheduler, then a batch of keys on a one-slot
/// scheduler, over a tree of several levels. Expect: answers as `Tree::get`'s; every turn taken
/// straight through (the bypass of `active_k == 1`), none dispatched; then a batch of many keys on
/// the 64-slot scheduler dispatches.
#[test]
fn a_lone_probe_runs_straight_through_and_answers_as_get() {
    let pool = Pool::new(4096);
    let tree = Tree::create(&pool, cmp()).unwrap();
    let mut d = Descender::new();
    let keys: Vec<Vec<u8>> = (0..4000u64).map(|i| key(i % 3, i, i)).collect();
    for k in &keys {
        tree.put(&pool, &mut d, k, &value(k, 0, 60)).unwrap();
    }
    let mut sched = scheduler(64);
    for k in keys.iter().step_by(97) {
        let before = sched.direct_bypass_count();
        let got = read_many(&tree, &pool, &mut d, &mut sched, std::slice::from_ref(k));
        assert_eq!(got[0], tree.get(&pool, &mut d, k).unwrap());
        assert!(sched.direct_bypass_count() > before);
    }
    assert_eq!(sched.dispatch_count(), 0);
    let mut lone = scheduler(1);
    let batch: Vec<Vec<u8>> = keys.iter().step_by(13).cloned().collect();
    let got = read_many(&tree, &pool, &mut d, &mut lone, &batch);
    for (k, v) in batch.iter().zip(&got) {
        assert_eq!(*v, tree.get(&pool, &mut d, k).unwrap());
    }
    assert_eq!(lone.dispatch_count(), 0);
    assert!(lone.direct_bypass_count() >= batch.len() as u64);
    read_many(&tree, &pool, &mut d, &mut sched, &batch);
    assert!(sched.dispatch_count() > 0);
}

/// Do: ask a batch to stop before its first sweep, then after its third. Expect: each ends with
/// `Interrupt` (SQLite's `SQLITE_INTERRUPT`, PostgreSQL's `57014`), every slot free; the same
/// scheduler then answers a whole batch as `Tree::get`.
#[test]
fn an_interrupted_batch_ends_with_interrupt_and_frees_every_slot() {
    let pool = Pool::new(4096);
    let tree = Tree::create(&pool, cmp()).unwrap();
    let mut d = Descender::new();
    let keys: Vec<Vec<u8>> = (0..3000u64).map(|i| key(1, i, i)).collect();
    for k in &keys {
        tree.put(&pool, &mut d, k, &value(k, 0, 60)).unwrap();
    }
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let mut sched = scheduler(8);
    for stop_at in [0usize, 3] {
        let asked = Cell::new(0usize);
        let interrupted = || {
            let n = asked.get();
            asked.set(n + 1);
            n >= stop_at
        };
        let mut answered = 0usize;
        let err = tree
            .read_many(&pool, &mut d, &mut sched, &refs, &interrupted, |_, _| {
                answered += 1;
                Ok(())
            })
            .unwrap_err();
        assert!(matches!(err, LimboError::Interrupt), "{err:?}");
        assert!(answered < keys.len());
        assert_eq!(sched.vacant(), sched.capacity());
    }
    let got = read_many(&tree, &pool, &mut d, &mut sched, &keys);
    for (k, v) in keys.iter().zip(&got) {
        assert_eq!(*v, tree.get(&pool, &mut d, k).unwrap());
    }
}

/// Do: a step that refuses (the cell callback's error) partway through a batch; then a batch on a
/// scheduler holding a probe the batch didn't start. Expect: the first ends with the step's error,
/// every slot free, and the next batch answers in full; the last is refused as `Busy`, the other
/// probe left where it was.
#[test]
fn a_refused_step_ends_the_batch_with_its_error_and_frees_every_slot() {
    let pool = Pool::new(4096);
    let tree = Tree::create(&pool, cmp()).unwrap();
    let mut d = Descender::new();
    let keys: Vec<Vec<u8>> = (0..2000u64).map(|i| key(2, i, i)).collect();
    for k in &keys {
        tree.put(&pool, &mut d, k, &value(k, 0, 60)).unwrap();
    }
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let mut sched = scheduler(16);
    let mut calls = 0usize;
    let err = tree
        .read_many(&pool, &mut d, &mut sched, &refs, &never, |_, _| {
            calls += 1;
            if calls == 40 {
                return Err(LimboError::TooBig);
            }
            Ok(())
        })
        .unwrap_err();
    assert!(matches!(err, LimboError::TooBig), "{err:?}");
    assert_eq!(calls, 40);
    assert_eq!(sched.vacant(), sched.capacity());
    let got = read_many(&tree, &pool, &mut d, &mut sched, &keys);
    assert!(got.iter().all(Option::is_some));
    let foreign = sched.submit(0, tree.root(), 0).unwrap();
    let err = tree
        .read_many(&pool, &mut d, &mut sched, &refs, &never, |_, _| Ok(()))
        .unwrap_err();
    assert!(matches!(err, LimboError::Busy), "{err:?}");
    assert_eq!(sched.vacant(), sched.capacity() - 1);
    sched.cancel(foreign).unwrap();
}

const FRAMES: usize = 512;

/// Do: commit rows (some longer than a page, kept in overflow chunks, some removed), take a
/// snapshot, then, while three writers update those rows and add new ones (splitting their
/// leaves), read every key under the snapshot with `get_many`; then again under a snapshot taken
/// after the writers. Expect: the first answers as the oracle as of the first snapshot (old values,
/// removed rows absent, new rows absent) and as `Database::get` under it, key for key; the second
/// as the final oracle.
#[test]
fn get_many_on_a_database_matches_the_snapshot_oracle_with_overflow_rows_and_splits() {
    let disk = Arc::new(Simulated::new(7, 2).unwrap());
    let db = Database::open(disk, FRAMES, 1, cmp).unwrap();
    let lane = db.lane();
    let mut d = Descender::new();
    let mut before = Rows::new();
    let mut txn = db.begin().unwrap();
    for i in 0..900u64 {
        let k = key(i % 5, i, i * 3);
        let most = if i % 11 == 0 { 3 * MAX_CELL as u64 } else { 50 };
        let v = value(&k, 0, most);
        db.put(&mut d, &mut txn, 0, &k, &v).unwrap();
        before.insert(k, v);
    }
    db.commit(txn, &mut d, lane, false).unwrap();
    let mut txn = db.begin().unwrap();
    for i in (0..900u64).step_by(17) {
        let k = key(i % 5, i, i * 3);
        db.remove(&mut d, &mut txn, 0, &k).unwrap();
        before.remove(&k);
    }
    db.commit(txn, &mut d, lane, false).unwrap();
    assert!(before.values().any(|v| v.len() > MAX_CELL));
    let snap = db.snapshot().unwrap();
    let mut after = before.clone();
    let mut sched = scheduler(32);
    let mut every: Vec<Vec<u8>> = (0..900u64).map(|i| key(i % 5, i, i * 3)).collect();
    every.extend((0..300u64).map(|i| key(7, i, i)));
    let refs: Vec<&[u8]> = every.iter().map(Vec::as_slice).collect();
    let written: Vec<Rows> = thread::scope(|s| {
        let writers: Vec<_> = (0..3u64)
            .map(|w| {
                let db = &db;
                s.spawn(move || {
                    let lane = db.lane();
                    let mut d = Descender::new();
                    let mut rows = Rows::new();
                    for i in (0..300u64).filter(|i| i % 3 == w) {
                        let mut txn = db.begin().unwrap();
                        let new = key(7, i, i);
                        let v = value(&new, 1, 50);
                        db.put(&mut d, &mut txn, 0, &new, &v).unwrap();
                        rows.insert(new, v);
                        let old = key(i % 5, i, i * 3);
                        let v = value(&old, 2, 50);
                        db.put(&mut d, &mut txn, 0, &old, &v).unwrap();
                        rows.insert(old, v);
                        db.commit(txn, &mut d, lane, false).unwrap();
                    }
                    rows
                })
            })
            .collect();
        for _ in 0..20 {
            let got = db
                .get_many(&mut d, &mut sched, &snap, 0, &refs, &never)
                .unwrap();
            assert_eq!(sched.vacant(), sched.capacity());
            for (k, v) in every.iter().zip(&got) {
                assert_eq!(v.as_ref(), before.get(k));
            }
        }
        writers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    let got = db
        .get_many(&mut d, &mut sched, &snap, 0, &refs, &never)
        .unwrap();
    for (k, v) in every.iter().zip(&got) {
        assert_eq!(v.as_ref(), before.get(k));
        assert_eq!(*v, db.get(&mut d, &snap, 0, k).unwrap());
    }
    db.close_snapshot(snap);
    for rows in written {
        after.extend(rows);
    }
    let now = db.snapshot().unwrap();
    let got = db
        .get_many(&mut d, &mut sched, &now, 0, &refs, &never)
        .unwrap();
    for (k, v) in every.iter().zip(&got) {
        assert_eq!(v.as_ref(), after.get(k));
        assert_eq!(*v, db.get(&mut d, &now, 0, k).unwrap());
    }
    db.close_snapshot(now);
    assert!(sched.dispatch_count() > 0);
}

/// Do: commit more rows than the pool has frames, checkpointing as they go, then fail every disk
/// operation and read every key with `get_many` under a fresh descender. Expect: the batch ends
/// with the disk's refusal of a page it had to read in, as `Database::get` of the same keys does,
/// every slot of the scheduler free.
#[test]
fn a_failed_read_ends_the_batch_with_the_disk_refusal_and_frees_every_slot() {
    let disk = Arc::new(Simulated::new(11, 2).unwrap());
    let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
    let lane = db.lane();
    let mut d = Descender::new();
    let keys: Vec<Vec<u8>> = (0..6000u64).map(|i| key(i % 4, i, i)).collect();
    for chunk in keys.chunks(500) {
        let mut txn = db.begin().unwrap();
        for k in chunk {
            db.put(&mut d, &mut txn, 0, k, &value(k, 0, 60)).unwrap();
        }
        db.commit(txn, &mut d, lane, false).unwrap();
        db.checkpoint().unwrap();
    }
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let snap = db.snapshot().unwrap();
    let mut sched = scheduler(16);
    let asked = disk.operations();
    disk.crash_after(0);
    let err = db
        .get_many(&mut Descender::new(), &mut sched, &snap, 0, &refs, &never)
        .unwrap_err();
    assert!(matches!(err, LimboError::InternalError(_)), "{err:?}");
    assert!(disk.operations() > asked);
    assert_eq!(sched.vacant(), sched.capacity());
    let serial = keys
        .iter()
        .map(|k| db.get(&mut Descender::new(), &snap, 0, k))
        .find_map(Result::err);
    assert!(
        matches!(serial, Some(LimboError::InternalError(_))),
        "{serial:?}"
    );
    db.close_snapshot(snap);
}

/// Do: an empty batch, then batches on a tree that is one empty leaf, then on one leaf holding a
/// few keys. Expect: the empty batch calls nothing and leaves every slot free; on the empty leaf
/// every key has no cell; on the one leaf, the leaf's keys answer their values and the others none,
/// as `Tree::get` answers.
#[test]
fn a_batch_on_a_tree_that_is_one_leaf_answers_as_get() {
    let pool = Pool::new(64);
    let tree = Tree::create(&pool, cmp()).unwrap();
    let mut d = Descender::new();
    let mut sched = scheduler(8);
    let mut called = false;
    tree.read_many(&pool, &mut d, &mut sched, &[], &never, |_, _| {
        called = true;
        Ok(())
    })
    .unwrap();
    assert!(!called);
    assert_eq!(sched.vacant(), sched.capacity());
    let probes: Vec<Vec<u8>> = (0..20u64).map(|i| key(3, i, i)).collect();
    let got = read_many(&tree, &pool, &mut d, &mut sched, &probes);
    assert!(got.iter().all(Option::is_none));
    let mut oracle = Rows::new();
    for k in probes.iter().step_by(3) {
        let v = value(k, 0, 30);
        tree.put(&pool, &mut d, k, &v).unwrap();
        oracle.insert(k.clone(), v);
    }
    let got = read_many(&tree, &pool, &mut d, &mut sched, &probes);
    for (k, v) in probes.iter().zip(&got) {
        assert_eq!(v.as_ref(), oracle.get(k));
        assert_eq!(*v, tree.get(&pool, &mut d, k).unwrap());
    }
}
