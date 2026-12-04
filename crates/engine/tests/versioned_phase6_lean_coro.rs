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
use amphora_engine::storage::versioned::page::{self, MAX_CELL};
use amphora_engine::storage::versioned::pool::Pool;
use amphora_engine::LimboError;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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

/// A deterministic value of exact length `len` drawn from `key` and `version`.
fn sized_value(key: &[u8], version: u64, len: usize) -> Vec<u8> {
    let seed = key.iter().fold(version, |h, b| mix(h ^ u64::from(*b)));
    (0..len)
        .map(|i| u8::try_from(mix(seed ^ i as u64) & 0xff).unwrap())
        .collect()
}

/// A 950-byte key ordered by `n` (fits `MAX_CELL` with up to 60-byte values) so each 4 KiB
/// leaf and inner page holds only ~3 cells and splits rapidly.
fn wide_key(n: u64) -> Vec<u8> {
    let mut k = vec![0u8; 950];
    k[942..950].copy_from_slice(&n.to_be_bytes());
    k
}

/// Do: (A) on a height-2 spill-backed tree with 8 frames, park probe 1 on an evicted level-1
/// inner page while probe 0 reaches its leaf and splits that level-1 inner page past the initial
/// `pool.allocated()` round ceiling; (B) on a 1-leaf spill-backed tree with a 1-slot scheduler,
/// grow the tree to multi-level inside probe 0's callback before probe 1 is submitted.
/// Expect: (A) `read_many` recomputes its bound against live `pool.allocated()` and answers both
/// keys accurately instead of failing with `InternalError`; (B) probe 1 starts from the refreshed
/// root and completes in O(height) disk reads rather than scanning every leaf from the stale root.
#[test]
fn coro_probes_survive_mid_batch_splits_past_initial_allocated_and_refresh_root() {
    // Part A: in-flight probe parked at level 1 survives pool growth past initial rounds bound.
    let disk = Arc::new(Simulated::new(19, 2).unwrap());
    let pool = Pool::backed(8, disk, 0).unwrap();
    pool.set_read_ahead(false);
    let tree = Tree::create(&pool, cmp()).unwrap();
    let mut wd = Descender::new();
    let mut next_n = 0u64;
    let k_left = wide_key(0);
    let v_left = value(&k_left, 0, 40);
    tree.put(&pool, &mut wd, &k_left, &v_left).unwrap();
    next_n += 1;
    while page::level(&pool.read(tree.root()).unwrap()).unwrap() < 2 {
        let k = wide_key(next_n);
        let v = value(&k, 0, 40);
        tree.put(&pool, &mut wd, &k, &v).unwrap();
        next_n += 1;
    }
    let initial_allocated = pool.allocated();
    let target_n = next_n + 4_500;
    let k_right = wide_key(target_n);
    let v_right = value(&k_right, 1, 40);
    let root_id = tree.root();
    let (inner_left, inner_right) = {
        let r = pool.read(root_id).unwrap();
        let il = page::route(&r, &k_left, &|a, b| a.cmp(b)).unwrap();
        let ir = page::route(&r, &k_right, &|a, b| a.cmp(b)).unwrap();
        (il, ir)
    };
    assert_ne!(inner_left, inner_right);
    let leaf_left = {
        let r = pool.read(inner_left).unwrap();
        page::route(&r, &k_left, &|a, b| a.cmp(b)).unwrap()
    };
    // Evict `inner_right` while keeping `leaf_left`, `inner_left`, and `root_id` resident.
    for p in 1..=initial_allocated {
        if p != inner_right && p != root_id && p != inner_left && p != leaf_left {
            let _ = pool.read(p).unwrap();
        }
    }
    let _ = pool.read(leaf_left).unwrap();
    let _ = pool.read(inner_left).unwrap();
    let _ = pool.read(root_id).unwrap();
    assert_eq!(pool.version(inner_right).unwrap(), u64::MAX);
    assert_ne!(pool.version(root_id).unwrap(), u64::MAX);
    assert_ne!(pool.version(inner_left).unwrap(), u64::MAX);
    assert_ne!(pool.version(leaf_left).unwrap(), u64::MAX);

    let mut sched = scheduler(2);
    let mut rd = Descender::new();
    let refs = [k_left.as_slice(), k_right.as_slice()];
    let mut got: [Option<Vec<u8>>; 2] = [None, None];
    let mut grew_mid_batch = false;
    tree.read_many(&pool, &mut rd, &mut sched, &refs, &never, |i, cell| {
        got[i] = cell.map(|c| c.value.to_vec());
        if i == 0 && !grew_mid_batch {
            grew_mid_batch = true;
            let mut writer_d = Descender::new();
            for n in next_n..target_n {
                let k = wide_key(n);
                let v = value(&k, 1, 40);
                tree.put(&pool, &mut writer_d, &k, &v).unwrap();
            }
            tree.put(&pool, &mut writer_d, &k_right, &v_right).unwrap();
        }
        Ok(())
    })
    .unwrap();
    assert!(grew_mid_batch);
    assert!(pool.allocated() > initial_allocated + 1_000);
    assert_eq!(got[0].as_deref(), Some(v_left.as_slice()));
    assert_eq!(got[1].as_deref(), Some(v_right.as_slice()));
    assert_eq!(sched.vacant(), sched.capacity());

    // Part B: newly submitted probe after root splits starts from refreshed root (O(height) reads).
    let disk_b = Arc::new(Simulated::new(23, 2).unwrap());
    let pool_b = Pool::backed(8, disk_b.clone(), 0).unwrap();
    pool_b.set_read_ahead(false);
    let tree_b = Tree::create(&pool_b, cmp()).unwrap();
    let mut wd_b = Descender::new();
    let k0 = wide_key(0);
    let v0 = value(&k0, 0, 40);
    tree_b.put(&pool_b, &mut wd_b, &k0, &v0).unwrap();
    let k_last = wide_key(400);
    let v_last = value(&k_last, 2, 40);
    let mut sched_b = scheduler(1);
    let mut rd_b = Descender::new();
    let refs_b = [k0.as_slice(), k_last.as_slice()];
    let mut got_b: [Option<Vec<u8>>; 2] = [None, None];
    let mut ops_after_grow = 0u64;
    let initial_root_b = tree_b.root();
    tree_b
        .read_many(
            &pool_b,
            &mut rd_b,
            &mut sched_b,
            &refs_b,
            &never,
            |i, cell| {
                got_b[i] = cell.map(|c| c.value.to_vec());
                if i == 0 {
                    let mut writer_d = Descender::new();
                    for n in 1..400u64 {
                        let k = wide_key(n);
                        let v = value(&k, 2, 40);
                        tree_b.put(&pool_b, &mut writer_d, &k, &v).unwrap();
                    }
                    tree_b
                        .put(&pool_b, &mut writer_d, &k_last, &v_last)
                        .unwrap();
                    ops_after_grow = disk_b.operations();
                }
                Ok(())
            },
        )
        .unwrap();
    let probe1_ops = disk_b.operations() - ops_after_grow;
    assert_ne!(tree_b.root(), initial_root_b);
    assert_eq!(got_b[0].as_deref(), Some(v0.as_slice()));
    assert_eq!(got_b[1].as_deref(), Some(v_last.as_slice()));
    assert!(
        probe1_ops <= 16,
        "newly submitted probe should descend from refreshed root, not walk stale root leaves ({probe1_ops} disk ops)"
    );
    assert_eq!(sched_b.vacant(), sched_b.capacity());
}

/// Do: panic inside `f` (while another slot is parked on `WaitingIo`), inside `interrupted`, and
/// inside the tree's `Comparator` during `Tree::read_many`.
/// Expect: RAII cleanup frees and drains every scheduler slot on unwind so the same
/// `CoreCoroScheduler` stays reusable and answers a follow-up batch accurately.
#[test]
fn panicking_callback_comparator_or_interrupt_frees_all_slots_including_waiting_io() {
    // Case A: `f` panics while another probe is parked in `WaitingIo` on a spill-backed pool.
    let disk = Arc::new(Simulated::new(29, 2).unwrap());
    let pool = Pool::backed(8, disk, 0).unwrap();
    pool.set_read_ahead(false);
    let tree = Tree::create(&pool, cmp()).unwrap();
    let mut wd = Descender::new();
    let mut keys = Vec::new();
    for n in 0..40u64 {
        let k = wide_key(n);
        tree.put(&pool, &mut wd, &k, &value(&k, 0, 40)).unwrap();
        keys.push(k);
    }
    let root_id = tree.root();
    // Pick a key whose path includes an evicted page in the 8-frame pool, and keep `keys.last()`'s
    // path resident so slot 1 parks on `WaitingIo` before slot 0 reaches `f`.
    let (evicted_key_idx, evicted_page) = (0..keys.len() - 1)
        .find_map(|idx| {
            let mut p = root_id;
            loop {
                if pool.version(p).unwrap() == u64::MAX {
                    return Some((idx, p));
                }
                let r = pool.read(p).unwrap();
                if page::level(&r).unwrap() == 0 {
                    return None;
                }
                p = page::route(&r, &keys[idx], &|a, b| a.cmp(b)).unwrap();
            }
        })
        .expect("at least one earlier key's page must be evicted from the 8-frame pool");
    // Re-touch the path to `keys.last()` so slot 0 reaches `f` without parking.
    let mut p = root_id;
    loop {
        let r = pool.read(p).unwrap();
        if page::level(&r).unwrap() == 0 {
            break;
        }
        p = page::route(&r, keys.last().unwrap(), &|a, b| a.cmp(b)).unwrap();
    }
    let _ = pool.read(root_id).unwrap();
    assert_eq!(pool.version(evicted_page).unwrap(), u64::MAX);

    let mut sched = scheduler(8);
    let mut rd = Descender::new();
    let mut ordered_refs: Vec<&[u8]> = vec![
        keys.last().unwrap().as_slice(),
        keys[evicted_key_idx].as_slice(),
    ];
    for (idx, k) in keys.iter().enumerate() {
        if idx != keys.len() - 1 && idx != evicted_key_idx {
            ordered_refs.push(k.as_slice());
        }
    }
    let refs = ordered_refs;
    let panicked_f = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = tree.read_many(&pool, &mut rd, &mut sched, &refs, &never, |_, _| {
            panic!("boom in cell callback");
        });
    }));
    assert!(panicked_f.is_err());
    assert_eq!(sched.vacant(), sched.capacity());
    assert_eq!(sched.waiting(), 0);
    assert_eq!(sched.draining(), 0);
    let got = read_many(&tree, &pool, &mut rd, &mut sched, &keys);
    for (k, v) in keys.iter().zip(&got) {
        assert_eq!(*v, tree.get(&pool, &mut rd, k).unwrap());
    }

    // Case B: `interrupted` panics mid-batch (after sweep 0 has filled slots and parked reads).
    let calls = Cell::new(0usize);
    let panicked_int = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let interrupted = || {
            let n = calls.get();
            calls.set(n + 1);
            if n == 1 {
                panic!("boom in interrupted");
            }
            false
        };
        let _ = tree.read_many(&pool, &mut rd, &mut sched, &refs, &interrupted, |_, _| {
            Ok(())
        });
    }));
    assert!(panicked_int.is_err());
    assert_eq!(sched.vacant(), sched.capacity());
    assert_eq!(sched.waiting(), 0);
    assert_eq!(sched.draining(), 0);
    let got = read_many(&tree, &pool, &mut rd, &mut sched, &keys);
    assert_eq!(got.len(), keys.len());

    // Case C: `Tree`'s custom `Comparator` panics mid-batch while multiple slots are active.
    let arm_panic = Arc::new(AtomicBool::new(false));
    let arm_flag = Arc::clone(&arm_panic);
    let cmp_pool = Pool::new(256);
    let cmp_tree = Tree::create(
        &cmp_pool,
        Box::new(move |a: &[u8], b: &[u8]| {
            if arm_flag.load(Ordering::Relaxed) {
                panic!("boom in comparator");
            }
            a.cmp(b)
        }),
    )
    .unwrap();
    let mut cd = Descender::new();
    let cmp_keys: Vec<Vec<u8>> = (0..100u64).map(|i| key(1, i, i)).collect();
    for k in &cmp_keys {
        cmp_tree
            .put(&cmp_pool, &mut cd, k, &value(k, 0, 32))
            .unwrap();
    }
    let cmp_refs: Vec<&[u8]> = cmp_keys.iter().map(Vec::as_slice).collect();
    arm_panic.store(true, Ordering::Relaxed);
    let panicked_cmp = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = cmp_tree.read_many(&cmp_pool, &mut cd, &mut sched, &cmp_refs, &never, |_, _| {
            Ok(())
        });
    }));
    arm_panic.store(false, Ordering::Relaxed);
    assert!(panicked_cmp.is_err());
    assert_eq!(sched.vacant(), sched.capacity());
    assert_eq!(sched.waiting(), 0);
    assert_eq!(sched.draining(), 0);
    let got = read_many(&cmp_tree, &cmp_pool, &mut cd, &mut sched, &cmp_keys);
    for (k, v) in cmp_keys.iter().zip(&got) {
        assert_eq!(*v, cmp_tree.get(&cmp_pool, &mut cd, k).unwrap());
    }
}

/// Do: trigger `interrupted` after `read_many` finishes, during (A) `by_snapshot` resolution of
/// versioned cells, (B) the `join` pass over unversioned rows, and (C) inside multi-chunk overflow
/// reassembly of a single large row.
/// Expect: every phase honors `interrupted`, returns `LimboError::Interrupt`, and leaves every
/// scheduler slot free.
#[test]
fn get_many_honors_interrupt_during_snapshot_resolution_and_overflow_joins() {
    let disk = Arc::new(Simulated::new(31, 2).unwrap());
    let db = Database::open(disk, FRAMES, 1, cmp).unwrap();
    let lane = db.lane();
    let mut d = Descender::new();

    // Case A: interrupt during `by_snapshot` (50 versioned rows, 64-slot scheduler finishes
    // `read_many` in 1 sweep so `stop_at = 5` fires inside `by_snapshot`).
    let snap_keys: Vec<Vec<u8>> = (0..50u64).map(|i| key(1, i, i)).collect();
    let mut txn = db.begin().unwrap();
    for k in &snap_keys {
        db.put(&mut d, &mut txn, 0, k, &value(k, 0, 40)).unwrap();
    }
    db.commit(txn, &mut d, lane, false).unwrap();
    let old_snap = db.snapshot().unwrap();
    let mut txn = db.begin().unwrap();
    for k in &snap_keys {
        db.put(&mut d, &mut txn, 0, k, &value(k, 1, 40)).unwrap();
    }
    db.commit(txn, &mut d, lane, false).unwrap();

    let mut sched = scheduler(64);
    let snap_refs: Vec<&[u8]> = snap_keys.iter().map(Vec::as_slice).collect();
    let asked = Cell::new(0usize);
    let stop_at_5 = || {
        let n = asked.get();
        asked.set(n + 1);
        n >= 5
    };
    let err = db
        .get_many(&mut d, &mut sched, &old_snap, 0, &snap_refs, &stop_at_5)
        .unwrap_err();
    assert!(matches!(err, LimboError::Interrupt), "{err:?}");
    assert_eq!(sched.vacant(), sched.capacity());
    db.close_snapshot(old_snap);

    // Collect so committed rows become unversioned (`by_snapshot` empty).
    db.collect(&mut d).unwrap();
    let clean_snap = db.snapshot().unwrap();

    // Case B: interrupt during outer `join` loop over 50 unversioned rows.
    asked.set(0);
    let err = db
        .get_many(&mut d, &mut sched, &clean_snap, 0, &snap_refs, &stop_at_5)
        .unwrap_err();
    assert!(matches!(err, LimboError::Interrupt), "{err:?}");
    assert_eq!(sched.vacant(), sched.capacity());
    db.close_snapshot(clean_snap);

    // Case C: interrupt inside overflow chunk join of a single large unversioned row.
    let big_k = key(2, 0, 0);
    let big_v = sized_value(&big_k, 3, 15 * MAX_CELL);
    assert!(big_v.len() > 10 * MAX_CELL);
    let mut txn = db.begin().unwrap();
    db.put(&mut d, &mut txn, 0, &big_k, &big_v).unwrap();
    db.commit(txn, &mut d, lane, false).unwrap();
    db.collect(&mut d).unwrap();
    let ovf_snap = db.snapshot().unwrap();
    let ovf_refs = [big_k.as_slice()];
    asked.set(0);
    let err = db
        .get_many(&mut d, &mut sched, &ovf_snap, 0, &ovf_refs, &stop_at_5)
        .unwrap_err();
    assert!(matches!(err, LimboError::Interrupt), "{err:?}");
    assert_eq!(sched.vacant(), sched.capacity());
    db.close_snapshot(ovf_snap);
}

/// Do: evict the root page from a spill-backed pool, crash the disk so any read fails, and call
/// `Tree::read_many` with `interrupted` already returning `true`.
/// Expect: `read_many` checks `interrupted` before calling `d.image(pool, root)` and returns
/// `LimboError::Interrupt` with zero disk I/O.
#[test]
fn interrupted_before_start_returns_interrupt_without_reading_root() {
    let disk = Arc::new(Simulated::new(37, 2).unwrap());
    let pool = Pool::backed(8, disk.clone(), 0).unwrap();
    pool.set_read_ahead(false);
    let tree = Tree::create(&pool, cmp()).unwrap();
    let mut wd = Descender::new();
    let mut keys = Vec::new();
    for n in 0..30u64 {
        let k = wide_key(n);
        tree.put(&pool, &mut wd, &k, &value(&k, 0, 40)).unwrap();
        keys.push(k);
    }
    let root_id = tree.root();
    // Hold 8 other pages resident simultaneously to evict `root_id` from the 8-frame pool under
    // any scan-resistant eviction policy (including SIEVE/S3-FIFO).
    let pins: Vec<_> = (1..=pool.allocated())
        .filter(|&p| p != root_id)
        .take(8)
        .map(|p| pool.read(p).unwrap())
        .collect();
    assert_eq!(pins.len(), 8);
    drop(pins);
    assert_eq!(pool.version(root_id).unwrap(), u64::MAX);
    let ops_before = disk.operations();
    disk.crash_after(0);
    let mut sched = scheduler(8);
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let err = tree
        .read_many(
            &pool,
            &mut Descender::new(),
            &mut sched,
            &refs,
            &|| true,
            |_, _| Ok(()),
        )
        .unwrap_err();
    assert!(matches!(err, LimboError::Interrupt), "{err:?}");
    assert_eq!(disk.operations(), ops_before);
    assert_eq!(sched.vacant(), sched.capacity());
}

fn rev_cmp() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| b.cmp(a))
}

/// Do: pass batches containing repeated duplicate keys (present, absent, versioned, and overflow,
/// adjacent and scattered beyond the scheduler's slot capacity) to `Tree::read_many` and
/// `Database::get_many` on narrow and wide schedulers.
/// Expect: every duplicate occurrence is answered independently at its exact index and matches the
/// oracle and `get`.
#[test]
fn duplicate_keys_in_a_batch_each_answer_independently_in_tree_and_database() {
    let pool = Pool::new(2048);
    let tree = Tree::create(&pool, cmp()).unwrap();
    let mut d = Descender::new();
    let mut oracle = Rows::new();
    for i in 0..400u64 {
        let k = key(1, i, i * 5);
        let v = value(&k, 0, 48);
        tree.put(&pool, &mut d, &k, &v).unwrap();
        oracle.insert(k, v);
    }
    let present_a = key(1, 7, 35);
    let present_b = key(1, 250, 1250);
    let absent_a = key(9, 1, 1);
    let absent_b = key(9, 2, 2);
    let mut batch: Vec<Vec<u8>> = Vec::new();
    for rep in 0..12usize {
        batch.push(present_a.clone());
        batch.push(present_a.clone());
        batch.push(absent_a.clone());
        batch.push(present_b.clone());
        batch.push(absent_b.clone());
        batch.push(key(1, (rep * 19) as u64, (rep * 19 * 5) as u64));
    }
    assert!(batch.len() > 64);
    for slots in [4usize, 64] {
        let mut sched = scheduler(slots);
        let got = read_many(&tree, &pool, &mut d, &mut sched, &batch);
        for (k, v) in batch.iter().zip(&got) {
            assert_eq!(v.as_ref(), oracle.get(k));
            assert_eq!(*v, tree.get(&pool, &mut d, k).unwrap());
        }
    }

    // Database::get_many with duplicate normal, overflow, versioned, and absent keys.
    let disk = Arc::new(Simulated::new(41, 2).unwrap());
    let db = Database::open(disk, FRAMES, 1, cmp).unwrap();
    let lane = db.lane();
    let mut db_d = Descender::new();
    let k_norm = key(2, 1, 1);
    let v_norm = value(&k_norm, 0, 40);
    let k_ovf = key(2, 2, 2);
    let v_ovf = sized_value(&k_ovf, 0, 3 * MAX_CELL);
    assert!(v_ovf.len() > MAX_CELL);
    let k_ver = key(2, 3, 3);
    let v_ver_old = value(&k_ver, 0, 50);
    let v_ver_new = value(&k_ver, 9, 50);
    let k_abs = key(2, 99, 99);

    let mut txn = db.begin().unwrap();
    db.put(&mut db_d, &mut txn, 0, &k_norm, &v_norm).unwrap();
    db.put(&mut db_d, &mut txn, 0, &k_ovf, &v_ovf).unwrap();
    db.put(&mut db_d, &mut txn, 0, &k_ver, &v_ver_old).unwrap();
    db.commit(txn, &mut db_d, lane, false).unwrap();
    let snap = db.snapshot().unwrap();
    let mut txn = db.begin().unwrap();
    db.put(&mut db_d, &mut txn, 0, &k_ver, &v_ver_new).unwrap();
    db.commit(txn, &mut db_d, lane, false).unwrap();

    let mut db_batch: Vec<Vec<u8>> = Vec::new();
    for _ in 0..8 {
        db_batch.push(k_norm.clone());
        db_batch.push(k_ovf.clone());
        db_batch.push(k_ovf.clone());
        db_batch.push(k_ver.clone());
        db_batch.push(k_abs.clone());
        db_batch.push(k_ver.clone());
    }
    let db_refs: Vec<&[u8]> = db_batch.iter().map(Vec::as_slice).collect();
    for slots in [4usize, 64] {
        let mut sched = scheduler(slots);
        let got = db
            .get_many(&mut db_d, &mut sched, &snap, 0, &db_refs, &never)
            .unwrap();
        assert_eq!(sched.vacant(), sched.capacity());
        for (k, v) in db_batch.iter().zip(&got) {
            assert_eq!(*v, db.get(&mut db_d, &snap, 0, k).unwrap());
        }
    }
    db.close_snapshot(snap);
}

/// Do: populate a multi-level `Tree` and a `Database` (both default and newly created trees) with
/// a reverse custom `Comparator`, run interleaved `read_many` under concurrent writers and
/// `get_many` across snapshots and overflow rows.
/// Expect: every lookup matches the oracle and single-key `get` under reverse key ordering.
#[test]
fn reverse_custom_comparator_matches_oracle_under_concurrent_splits() {
    let pool = Pool::new(4096);
    let tree = Tree::create(&pool, rev_cmp()).unwrap();
    let mut d = Descender::new();
    let mut oracle = Rows::new();
    for i in (0..1200u64).step_by(2) {
        let k = key(i % 4, i, i * 3);
        let v = value(&k, 0, 48);
        tree.put(&pool, &mut d, &k, &v).unwrap();
        oracle.insert(k, v);
    }
    let filled: Vec<Vec<u8>> = oracle.keys().cloned().collect();
    let absent: Vec<Vec<u8>> = (0..100u64).map(|i| key(8, i, i)).collect();
    let mut wide = scheduler(32);
    let mut narrow = scheduler(4);
    let written: Vec<Rows> = thread::scope(|s| {
        let writers: Vec<_> = (0..2u64)
            .map(|w| {
                let (pool, tree) = (&pool, &tree);
                s.spawn(move || {
                    let mut wd = Descender::new();
                    let mut rows = Rows::new();
                    for i in (1..1200u64).step_by(2).filter(|i| (i / 2) % 2 == w) {
                        let k = key(i % 4, i, i * 3);
                        let v = value(&k, 1, 48);
                        tree.put(pool, &mut wd, &k, &v).unwrap();
                        rows.insert(k, v);
                    }
                    rows
                })
            })
            .collect();
        for round in 0..40usize {
            let mut batch: Vec<Vec<u8>> = (0..32usize)
                .map(|j| filled[(round * 32 + j) % filled.len()].clone())
                .collect();
            batch.extend(absent.iter().skip(round % 50).take(8).cloned());
            let sched = if round % 2 == 0 {
                &mut wide
            } else {
                &mut narrow
            };
            let got = read_many(&tree, &pool, &mut d, sched, &batch);
            for (k, v) in batch.iter().zip(&got) {
                assert_eq!(v.as_ref(), oracle.get(k));
            }
        }
        writers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    for rows in written {
        oracle.extend(rows);
    }
    let mut every: Vec<Vec<u8>> = oracle.keys().cloned().collect();
    every.extend(absent.iter().cloned());
    let got = read_many(&tree, &pool, &mut d, &mut wide, &every);
    for (k, v) in every.iter().zip(&got) {
        assert_eq!(v.as_ref(), oracle.get(k));
        assert_eq!(*v, tree.get(&pool, &mut d, k).unwrap());
    }
    assert!(wide.dispatch_count() > 0 && narrow.dispatch_count() > 0);

    // Database::get_many with reverse comparator on tree 0 and a dynamically created tree.
    let disk = Arc::new(Simulated::new(43, 2).unwrap());
    let db = Database::open(disk, FRAMES, 1, rev_cmp).unwrap();
    let lane = db.lane();
    let mut db_d = Descender::new();
    let extra_tree = db.make_tree(&mut db_d, rev_cmp()).unwrap();
    let mut db_oracle = Rows::new();
    let mut txn = db.begin().unwrap();
    for i in 0..200u64 {
        let k = key(i % 3, i, i);
        let most = if i % 19 == 0 {
            (2 * MAX_CELL) as u64
        } else {
            40
        };
        let v = value(&k, 0, most);
        db.put(&mut db_d, &mut txn, 0, &k, &v).unwrap();
        db.put(&mut db_d, &mut txn, extra_tree, &k, &v).unwrap();
        db_oracle.insert(k, v);
    }
    db.commit(txn, &mut db_d, lane, false).unwrap();
    let snap = db.snapshot().unwrap();
    let mut query: Vec<Vec<u8>> = db_oracle.keys().cloned().collect();
    query.extend((0..20u64).map(|i| key(9, i, i)));
    let refs: Vec<&[u8]> = query.iter().map(Vec::as_slice).collect();
    let mut sched = scheduler(16);
    for tree_id in [0, extra_tree] {
        let got = db
            .get_many(&mut db_d, &mut sched, &snap, tree_id, &refs, &never)
            .unwrap();
        assert_eq!(sched.vacant(), sched.capacity());
        for (k, v) in query.iter().zip(&got) {
            assert_eq!(v.as_ref(), db_oracle.get(k));
            assert_eq!(*v, db.get(&mut db_d, &snap, tree_id, k).unwrap());
        }
    }
    db.close_snapshot(snap);
}

/// Do: call `Database::get_many` on the internal overflow tree ID, a dropped user tree ID, and a
/// never-created tree ID (both non-empty and empty batches).
/// Expect: every call returns the same typed refusal as `Database::get` and leaves the scheduler
/// untouched and reusable for valid trees.
#[test]
fn get_many_refuses_dropped_overflow_and_nonexistent_trees_and_keeps_scheduler_free() {
    let disk = Arc::new(Simulated::new(47, 2).unwrap());
    let db = Database::open(disk, FRAMES, 1, cmp).unwrap();
    let lane = db.lane();
    let mut d = Descender::new();
    let k_ok = key(1, 1, 1);
    let v_ok = value(&k_ok, 0, 32);
    let dropped_tree = db.make_tree(&mut d, cmp()).unwrap();
    let mut txn = db.begin().unwrap();
    db.put(&mut d, &mut txn, 0, &k_ok, &v_ok).unwrap();
    db.put(&mut d, &mut txn, dropped_tree, &k_ok, &v_ok)
        .unwrap();
    db.commit(txn, &mut d, lane, false).unwrap();
    db.drop_tree(&mut d, dropped_tree).unwrap();

    let overflow_tree = 1u64;
    let nonexistent_tree = 999u64;
    let snap = db.snapshot().unwrap();
    let mut sched = scheduler(8);
    let refs = [k_ok.as_slice()];
    for bad_tree in [overflow_tree, dropped_tree, nonexistent_tree] {
        let single_err = db.get(&mut d, &snap, bad_tree, &k_ok).unwrap_err();
        assert!(
            matches!(single_err, LimboError::InternalError(_)),
            "{single_err:?}"
        );
        let batch_err = db
            .get_many(&mut d, &mut sched, &snap, bad_tree, &refs, &never)
            .unwrap_err();
        assert!(
            matches!(batch_err, LimboError::InternalError(_)),
            "{batch_err:?}"
        );
        assert_eq!(sched.vacant(), sched.capacity());
        let empty_err = db
            .get_many(&mut d, &mut sched, &snap, bad_tree, &[], &never)
            .unwrap_err();
        assert!(
            matches!(empty_err, LimboError::InternalError(_)),
            "{empty_err:?}"
        );
        assert_eq!(sched.vacant(), sched.capacity());
    }
    let got = db
        .get_many(&mut d, &mut sched, &snap, 0, &refs, &never)
        .unwrap();
    assert_eq!(got, vec![Some(v_ok)]);
    assert_eq!(sched.vacant(), sched.capacity());
    db.close_snapshot(snap);
}

/// Do: verify `Database::get_many` visibility against (A) open uncommitted writes, (B) aborted
/// writes, (C) tombstones evacuated from leaves into the graveyard by `Database::collect` (for
/// both normal and overflow rows), and (D) absent-key fast misses skipping the redundant second
/// B-link descent when `!needs_graveyard`.
/// Expect: every snapshot matches `Database::get` key for key, graveyard-evacuated tombstones stay
/// visible to pre-delete snapshots and absent to post-delete snapshots, and absent keys without a
/// graveyard take a single B-link descent per key.
#[test]
fn get_many_visibility_against_uncommitted_aborted_and_graveyard_evacuated_tombstones() {
    let disk = Arc::new(Simulated::new(53, 2).unwrap());
    let db = Database::open(disk, FRAMES, 1, cmp).unwrap();
    let lane = db.lane();
    let mut d = Descender::new();
    let mut sched = scheduler(16);

    let k_keep = key(1, 1, 1);
    let v_keep = value(&k_keep, 0, 40);
    let k_upd = key(1, 2, 2);
    let v_upd_orig = value(&k_upd, 0, 40);
    let v_upd_uncommitted = value(&k_upd, 9, 40);
    let k_ins_uncommitted = key(1, 3, 3);
    let v_ins_uncommitted = value(&k_ins_uncommitted, 9, 40);
    let k_del_gy = key(1, 4, 4);
    let v_del_gy = value(&k_del_gy, 0, 40);
    let k_ovf_gy = key(1, 5, 5);
    let v_ovf_gy = sized_value(&k_ovf_gy, 0, 3 * MAX_CELL);
    assert!(v_ovf_gy.len() > MAX_CELL);
    let k_never = key(1, 99, 99);

    let mut txn = db.begin().unwrap();
    db.put(&mut d, &mut txn, 0, &k_keep, &v_keep).unwrap();
    db.put(&mut d, &mut txn, 0, &k_upd, &v_upd_orig).unwrap();
    db.put(&mut d, &mut txn, 0, &k_del_gy, &v_del_gy).unwrap();
    db.put(&mut d, &mut txn, 0, &k_ovf_gy, &v_ovf_gy).unwrap();
    db.commit(txn, &mut d, lane, false).unwrap();

    // (A) Open uncommitted writes must be invisible to another snapshot.
    let mut open_txn = db.begin().unwrap();
    db.put(
        &mut d,
        &mut open_txn,
        0,
        &k_ins_uncommitted,
        &v_ins_uncommitted,
    )
    .unwrap();
    db.put(&mut d, &mut open_txn, 0, &k_upd, &v_upd_uncommitted)
        .unwrap();
    db.remove(&mut d, &mut open_txn, 0, &k_keep).unwrap();

    let all_keys = [
        k_keep.as_slice(),
        k_upd.as_slice(),
        k_ins_uncommitted.as_slice(),
        k_del_gy.as_slice(),
        k_ovf_gy.as_slice(),
        k_never.as_slice(),
    ];
    let snap_while_open = db.snapshot().unwrap();
    let got_open = db
        .get_many(&mut d, &mut sched, &snap_while_open, 0, &all_keys, &never)
        .unwrap();
    assert_eq!(got_open[0].as_deref(), Some(v_keep.as_slice()));
    assert_eq!(got_open[1].as_deref(), Some(v_upd_orig.as_slice()));
    assert_eq!(got_open[2], None);
    assert_eq!(got_open[3].as_deref(), Some(v_del_gy.as_slice()));
    assert_eq!(got_open[4].as_deref(), Some(v_ovf_gy.as_slice()));
    assert_eq!(got_open[5], None);
    for (k, v) in all_keys.iter().zip(&got_open) {
        assert_eq!(*v, db.get(&mut d, &snap_while_open, 0, k).unwrap());
    }

    // (B) Aborted writes stay invisible before and after abort.
    db.abort(open_txn, &mut d).unwrap();
    let snap_after_abort = db.snapshot().unwrap();
    for snap in [&snap_while_open, &snap_after_abort] {
        let got = db
            .get_many(&mut d, &mut sched, snap, 0, &all_keys, &never)
            .unwrap();
        assert_eq!(got[0].as_deref(), Some(v_keep.as_slice()));
        assert_eq!(got[1].as_deref(), Some(v_upd_orig.as_slice()));
        assert_eq!(got[2], None);
        for (k, v) in all_keys.iter().zip(&got) {
            assert_eq!(*v, db.get(&mut d, snap, 0, k).unwrap());
        }
    }
    db.close_snapshot(snap_while_open);
    db.close_snapshot(snap_after_abort);

    // (C) Graveyard-evacuated tombstones: keep `snap_pre_del` open while deleting and collecting so
    // `collect` evacuates the leaf tombstones into `GraveyardIndex`.
    let snap_pre_del = db.snapshot().unwrap();
    let mut del_txn = db.begin().unwrap();
    db.remove(&mut d, &mut del_txn, 0, &k_del_gy).unwrap();
    db.remove(&mut d, &mut del_txn, 0, &k_ovf_gy).unwrap();
    db.commit(del_txn, &mut d, lane, false).unwrap();
    let evacuated = db.collect(&mut d).unwrap();
    assert!(
        evacuated > 0,
        "collect must evacuate tombstones to graveyard while pre-delete snapshot is open"
    );

    let gy_keys = [
        k_del_gy.as_slice(),
        k_ovf_gy.as_slice(),
        k_keep.as_slice(),
        k_never.as_slice(),
    ];
    let got_pre = db
        .get_many(&mut d, &mut sched, &snap_pre_del, 0, &gy_keys, &never)
        .unwrap();
    assert_eq!(got_pre[0].as_deref(), Some(v_del_gy.as_slice()));
    assert_eq!(got_pre[1].as_deref(), Some(v_ovf_gy.as_slice()));
    assert_eq!(got_pre[2].as_deref(), Some(v_keep.as_slice()));
    assert_eq!(got_pre[3], None);
    for (k, v) in gy_keys.iter().zip(&got_pre) {
        assert_eq!(*v, db.get(&mut d, &snap_pre_del, 0, k).unwrap());
    }

    let snap_post_del = db.snapshot().unwrap();
    let got_post = db
        .get_many(&mut d, &mut sched, &snap_post_del, 0, &gy_keys, &never)
        .unwrap();
    assert_eq!(got_post[0], None);
    assert_eq!(got_post[1], None);
    assert_eq!(got_post[2].as_deref(), Some(v_keep.as_slice()));
    assert_eq!(got_post[3], None);
    for (k, v) in gy_keys.iter().zip(&got_post) {
        assert_eq!(*v, db.get(&mut d, &snap_post_del, 0, k).unwrap());
    }
    db.close_snapshot(snap_pre_del);
    db.close_snapshot(snap_post_del);

    // (D) P3 #5 fast-miss proof: absent keys without a needed graveyard perform one B-link descent
    // per key, not two (measured via comparator invocations).
    let cmp_calls = Arc::new(AtomicUsize::new(0));
    let cmp_counter = Arc::clone(&cmp_calls);
    let counting_cmp = move || -> Comparator {
        let counter = Arc::clone(&cmp_counter);
        Box::new(move |a: &[u8], b: &[u8]| {
            counter.fetch_add(1, Ordering::Relaxed);
            a.cmp(b)
        })
    };
    let disk_fast = Arc::new(Simulated::new(59, 2).unwrap());
    let db_fast = Database::open(disk_fast, FRAMES, 1, counting_cmp).unwrap();
    let lane_fast = db_fast.lane();
    let mut fd = Descender::new();
    let mut txn = db_fast.begin().unwrap();
    for i in 0..600u64 {
        let k = key(1, i * 2, i * 2);
        db_fast
            .put(&mut fd, &mut txn, 0, &k, &value(&k, 0, 32))
            .unwrap();
    }
    db_fast.commit(txn, &mut fd, lane_fast, false).unwrap();
    db_fast.collect(&mut fd).unwrap();
    let snap_fast = db_fast.snapshot().unwrap();
    let misses: Vec<Vec<u8>> = (0..40u64).map(|i| key(1, i * 2 + 1, i * 2 + 1)).collect();
    let miss_refs: Vec<&[u8]> = misses.iter().map(Vec::as_slice).collect();

    cmp_calls.store(0, Ordering::Relaxed);
    for k in &misses {
        assert_eq!(db_fast.get(&mut fd, &snap_fast, 0, k).unwrap(), None);
    }
    let single_descent_cmps = cmp_calls.load(Ordering::Relaxed);
    assert!(single_descent_cmps > 0);

    cmp_calls.store(0, Ordering::Relaxed);
    let got_misses = db_fast
        .get_many(&mut fd, &mut sched, &snap_fast, 0, &miss_refs, &never)
        .unwrap();
    let batch_cmps = cmp_calls.load(Ordering::Relaxed);
    assert!(got_misses.iter().all(Option::is_none));
    assert_eq!(
        batch_cmps, single_descent_cmps,
        "absent keys without a graveyard must not perform a second B-link descent"
    );
    assert_eq!(sched.vacant(), sched.capacity());
    db_fast.close_snapshot(snap_fast);
}
