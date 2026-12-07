//! Behavioral verification suite for Phase 1 Item 1.1 (`docs/CONCURRENCY_DESIGN.md`):
//! lockless epoch-pinned `TreeTable`, 128-byte aligned `WorkerSlot` watermarks & `EpochGuard`
//! (with EvalPlanQual secondary pin and cross-thread drop), and lock-free bounded `TxnStatusTable`.

use amphora_engine::storage::versioned::epoch_slots::{
    asymmetric_gc_barrier, gc_barrier_kind, EpochGuard, GcBarrierKind, TreeSlotState, TreeTable,
    TxnStatus, TxnStatusTable, WorkerSlot, WorkerTable, EPOCH_UNPINNED, STATUS_ABORTED,
    STATUS_EMPTY, STATUS_OPEN, STATUS_PENDING_BIT, TS_UNPINNED,
};
use amphora_engine::LimboError;
use std::collections::BTreeSet;
use std::mem::{align_of, size_of};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, RwLock};
use std::thread;

fn encode_version_value(key: usize, commit_ts: u64) -> u64 {
    ((key as u64) << 32) ^ commit_ts
}

/// Independent multi-version key store used strictly as an external oracle for S1.1.1 and EPQ
/// tests. All snapshot pinning, watermark computation, and pruning thresholds come exclusively
/// from `WorkerTable::gc_snapshot` and `EpochGuard`.
struct VersionedOracleStore {
    /// For each key: strictly ascending `(commit_ts, value)` versions. Version 0 exists at boot.
    keys: Vec<RwLock<Vec<(u64, u64)>>>,
}

impl VersionedOracleStore {
    fn new(key_count: usize) -> Self {
        let mut keys = Vec::with_capacity(key_count);
        for key in 0..key_count {
            keys.push(RwLock::new(vec![(0, encode_version_value(key, 0))]));
        }
        Self { keys }
    }

    fn write(&self, key: usize, commit_ts: u64) {
        let mut chain = self.keys[key].write().unwrap();
        let val = encode_version_value(key, commit_ts);
        // Versions may arrive out of commit_ts order from concurrent threads; keep sorted.
        match chain.binary_search_by_key(&commit_ts, |&(ts, _)| ts) {
            Ok(idx) => chain[idx] = (commit_ts, val),
            Err(idx) => chain.insert(idx, (commit_ts, val)),
        }
    }

    /// Reads the newest version committed at or before `snap_ts`. Returns `None` if GC pruned
    /// the needed version (which is a fatal watermark violation!).
    fn read_at(&self, key: usize, snap_ts: u64) -> Option<(u64, u64)> {
        let chain = self.keys[key].read().unwrap();
        let idx = chain.partition_point(|&(ts, _)| ts <= snap_ts);
        if idx == 0 {
            return None;
        }
        Some(chain[idx - 1])
    }

    /// Prunes every version strictly older than the newest version `<= low_watermark`.
    fn prune(&self, low_watermark: u64) -> usize {
        let mut pruned = 0usize;
        for lock in &self.keys {
            let mut chain = lock.write().unwrap();
            let idx = chain.partition_point(|&(ts, _)| ts <= low_watermark);
            if idx > 1 {
                let drop_count = idx - 1;
                chain.drain(0..drop_count);
                pruned += drop_count;
            }
        }
        pruned
    }

    /// Steam pruning: keeps, per key, each version some open start in `starts` reads, the newest
    /// version at or below `vis`, and every version above `vis`; drops the rest.
    fn prune_steam(&self, starts: &[u64], vis: u64) -> usize {
        let mut pruned = 0usize;
        for lock in &self.keys {
            let mut chain = lock.write().unwrap();
            let kept: Vec<(u64, u64)> = chain
                .iter()
                .enumerate()
                .filter(|&(i, &(ts, _))| {
                    let superseded_at = chain.get(i + 1).map_or(u64::MAX, |&(next, _)| next);
                    ts > vis
                        || superseded_at > vis
                        || starts.iter().any(|&s| ts <= s && s < superseded_at)
                })
                .map(|(_, &v)| v)
                .collect();
            pruned += chain.len() - kept.len();
            *chain = kept;
        }
        pruned
    }

    fn total_versions(&self) -> usize {
        self.keys
            .iter()
            .map(|lock| lock.read().unwrap().len())
            .sum()
    }
}

struct MockTree {
    id: u64,
    rows: Vec<u64>,
    backing_memory: Mutex<Option<Vec<u8>>>,
    reclaim_calls: AtomicUsize,
}

impl MockTree {
    fn new(id: u64, row_count: usize, backing_bytes: usize) -> Self {
        let rows = (0..row_count as u64).map(|r| id * 1000 + r).collect();
        Self {
            id,
            rows,
            backing_memory: Mutex::new(Some(vec![0xAB; backing_bytes])),
            reclaim_calls: AtomicUsize::new(0),
        }
    }

    fn expected_sum(id: u64, row_count: usize) -> u64 {
        let n = row_count as u64;
        n * (id * 1000) + (n * (n - 1)) / 2
    }

    fn scan_sum(&self) -> u64 {
        self.rows.iter().copied().sum()
    }

    fn free_backing(&self) {
        self.reclaim_calls.fetch_add(1, Ordering::AcqRel);
        let mut guard = self.backing_memory.lock().unwrap();
        let _ = guard.take();
    }

    fn backing_is_live(&self) -> bool {
        self.backing_memory.lock().unwrap().is_some()
    }
}

#[test]
fn layout_and_boundary_invariants() {
    assert_eq!(align_of::<WorkerSlot>(), 128);
    assert_eq!(size_of::<WorkerSlot>(), 128);
    assert_eq!(gc_barrier_kind(), GcBarrierKind::PortableSeqCst);
    asymmetric_gc_barrier();

    assert!(matches!(
        WorkerTable::new(0),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        TreeTable::<u64>::new(0),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        TxnStatusTable::new(0, 4),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        TxnStatusTable::new(4, 0),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        TxnStatusTable::new(usize::MAX, 2),
        Err(LimboError::IntegerOverflow)
    ));

    let workers = WorkerTable::new(4).unwrap();
    assert_eq!(workers.capacity(), 4);
    let slot0 = workers.slot(0).unwrap() as *const WorkerSlot as usize;
    let slot1 = workers.slot(1).unwrap() as *const WorkerSlot as usize;
    assert_eq!(slot1 - slot0, 128);
    assert!(workers.slot(4).is_none());

    // Overflow sentinel guards on visible timestamp.
    let overflow_visible = AtomicU64::new(TS_UNPINNED);
    let mut lease = workers.acquire().unwrap();
    assert!(matches!(
        lease.enter(&overflow_visible),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(
        workers.slot(lease.slot_index()).unwrap().active_snap_ts(),
        None
    );
    assert_eq!(
        workers.slot(lease.slot_index()).unwrap().active_epoch(),
        None
    );

    // Overflow sentinel guard on TreeTable::drop_tree.
    let trees = TreeTable::new(4).unwrap();
    trees.insert(1, 42u64).unwrap();
    assert!(matches!(
        trees.drop_tree(1, EPOCH_UNPINNED),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(trees.state(1), Some(TreeSlotState::Live));

    // Sentinel disjointness invariants on TxnStatusTable status words.
    assert_eq!(STATUS_OPEN, 0);
    assert_eq!(STATUS_ABORTED, u64::MAX);
    assert_eq!(STATUS_EMPTY, u64::MAX - 1);
}

#[test]
fn s1_1_1_concurrent_snapshot_vs_aggressive_gc() {
    const READERS: usize = 32;
    const WRITERS: usize = 32;
    const KEY_COUNT: usize = 100;
    const WRITES_PER_WRITER: usize = 40;
    const READS_PER_READER: usize = 80;

    let workers = WorkerTable::new(READERS + WRITERS).unwrap();
    let visible = AtomicU64::new(0);
    let next_commit = AtomicU64::new(1);
    let commit_publish_lock = Mutex::new(());
    let store = VersionedOracleStore::new(KEY_COUNT);

    let done_writers = AtomicUsize::new(0);
    let done_readers = AtomicUsize::new(0);
    let total_reads_verified = AtomicUsize::new(0);
    let total_pruned = AtomicUsize::new(0);
    let gc_sweeps = AtomicUsize::new(0);
    let start_barrier = Barrier::new(READERS + WRITERS + 1);

    thread::scope(|scope| {
        // 32 writers committing ordered timestamps across 100 keys.
        for w in 0..WRITERS {
            let workers = &workers;
            let visible = &visible;
            let next_commit = &next_commit;
            let commit_publish_lock = &commit_publish_lock;
            let store = &store;
            let done_writers = &done_writers;
            let start_barrier = &start_barrier;
            scope.spawn(move || {
                let mut lease = workers.acquire().unwrap();
                start_barrier.wait();
                for step in 0..WRITES_PER_WRITER {
                    let key = (w * 37 + step * 13) % KEY_COUNT;
                    lease.set_writing_gen((step as u64) + 1);
                    {
                        // Serialize visible publication with oracle insertion so any reader at
                        // `snap_ts` must see every version committed `<= snap_ts`.
                        let _pub_guard = commit_publish_lock.lock().unwrap();
                        let ts = next_commit.fetch_add(1, Ordering::AcqRel);
                        store.write(key, ts);
                        visible.store(ts, Ordering::Release);
                    }
                    lease.clear_writing_gen();
                    if step % 4 == 0 {
                        thread::yield_now();
                    }
                }
                done_writers.fetch_add(1, Ordering::AcqRel);
            });
        }

        // 32 readers continuously opening EpochGuards and verifying snapshot completeness.
        for r in 0..READERS {
            let workers = &workers;
            let visible = &visible;
            let store = &store;
            let done_readers = &done_readers;
            let total_reads_verified = &total_reads_verified;
            let start_barrier = &start_barrier;
            scope.spawn(move || {
                let mut lease = workers.acquire().unwrap();
                start_barrier.wait();
                for step in 0..READS_PER_READER {
                    let guard = lease.enter(visible).unwrap();
                    let snap_ts = guard.snap_ts();
                    for offset in 0..5 {
                        let key = (r * 17 + step * 7 + offset) % KEY_COUNT;
                        let found = store.read_at(key, snap_ts);
                        assert!(
                            found.is_some(),
                            "GC pruned version required by active reader snap_ts={snap_ts} on key={key}"
                        );
                        let (ver_ts, val) = found.unwrap();
                        assert!(ver_ts <= snap_ts);
                        assert_eq!(val, encode_version_value(key, ver_ts));
                        total_reads_verified.fetch_add(1, Ordering::Relaxed);
                    }
                    if step % 3 == 0 {
                        thread::yield_now();
                    }
                    drop(guard);
                }
                done_readers.fetch_add(1, Ordering::AcqRel);
            });
        }

        // Aggressive GC continuously sweeping `gc_snapshot` and pruning versions < low_watermark.
        {
            let workers = &workers;
            let visible = &visible;
            let store = &store;
            let done_writers = &done_writers;
            let done_readers = &done_readers;
            let total_pruned = &total_pruned;
            let gc_sweeps = &gc_sweeps;
            let start_barrier = &start_barrier;
            scope.spawn(move || {
                start_barrier.wait();
                while done_writers.load(Ordering::Acquire) < WRITERS
                    || done_readers.load(Ordering::Acquire) < READERS
                {
                    let wm = workers.gc_snapshot(visible);
                    assert!(wm.low_watermark <= wm.visible);
                    assert!(wm.min_active_epoch <= wm.global_epoch);
                    assert!(wm.active_workers <= READERS + WRITERS);
                    assert!(wm.active_guards <= READERS + WRITERS);
                    let pruned = store.prune(wm.low_watermark);
                    total_pruned.fetch_add(pruned, Ordering::Relaxed);
                    gc_sweeps.fetch_add(1, Ordering::Relaxed);
                    thread::yield_now();
                }
            });
        }
    });

    // Non-vacuity assertions: real commits, real reads, real GC pruning occurred.
    let final_visible = visible.load(Ordering::Acquire);
    assert_eq!(final_visible, (WRITERS * WRITES_PER_WRITER) as u64);
    assert_eq!(
        total_reads_verified.load(Ordering::Acquire),
        READERS * READS_PER_READER * 5
    );
    assert!(gc_sweeps.load(Ordering::Acquire) > 0);

    // Final GC after all readers exit must advance low_watermark to final_visible and bound memory
    // to exactly 1 version per key.
    let final_wm = workers.gc_snapshot(&visible);
    assert_eq!(final_wm.active_workers, 0);
    assert_eq!(final_wm.active_guards, 0);
    assert_eq!(final_wm.active_writers, 0);
    assert_eq!(final_wm.low_watermark, final_visible);
    let final_pruned = store.prune(final_wm.low_watermark);
    assert!(total_pruned.load(Ordering::Acquire) + final_pruned > 0);
    assert_eq!(store.total_versions(), KEY_COUNT);
}

/// S1.1.1 under Steam pruning: pin snapshots (read pins, txn pins and guards) while one
/// committer advances `visible` on every key in turn and a GC thread prunes to exactly the
/// versions `open_starts` names; expect every pinned reader to find the newest version at or
/// below its snapshot, never an older survivor or nothing.
#[test]
fn s1_1_1_steam_open_starts_never_prunes_a_version_a_pinned_snapshot_reads() {
    const READERS: usize = 6;
    const KEY_COUNT: usize = 8;
    const COMMITS: u64 = 20_000;
    const PINS_PER_READER: usize = 1_500;

    fn newest_at(key: usize, snap: u64) -> u64 {
        let back = (snap % KEY_COUNT as u64 + KEY_COUNT as u64 - key as u64) % KEY_COUNT as u64;
        snap.saturating_sub(back)
    }

    let workers = WorkerTable::new(READERS * 2).unwrap();
    let visible = AtomicU64::new(0);
    let store = VersionedOracleStore::new(KEY_COUNT);
    let readers_done = AtomicUsize::new(0);
    let reads_checked = AtomicUsize::new(0);
    let pruned = AtomicUsize::new(0);
    let start = Barrier::new(READERS + 2);

    thread::scope(|scope| {
        scope.spawn(|| {
            start.wait();
            for ts in 1..=COMMITS {
                store.write(ts as usize % KEY_COUNT, ts);
                visible.store(ts, Ordering::Release);
                if readers_done.load(Ordering::Acquire) == READERS {
                    break;
                }
            }
        });
        scope.spawn(|| {
            start.wait();
            while readers_done.load(Ordering::Acquire) < READERS {
                let (starts, vis) = workers.open_starts(&visible);
                pruned.fetch_add(store.prune_steam(&starts, vis), Ordering::Relaxed);
            }
        });
        for r in 0..READERS {
            let (workers, visible, store, start) = (&workers, &visible, &store, &start);
            let (readers_done, reads_checked) = (&readers_done, &reads_checked);
            scope.spawn(move || {
                struct DoneOnDrop<'a>(&'a AtomicUsize);
                impl Drop for DoneOnDrop<'_> {
                    fn drop(&mut self) {
                        self.0.fetch_add(1, Ordering::AcqRel);
                    }
                }
                let check = |snap: u64| {
                    for key in 0..KEY_COUNT {
                        let want = newest_at(key, snap);
                        assert_eq!(
                            store.read_at(key, snap),
                            Some((want, encode_version_value(key, want))),
                            "Steam GC pruned key={key}'s version for pinned snap={snap}"
                        );
                        reads_checked.fetch_add(1, Ordering::Relaxed);
                    }
                };
                let mut lease = workers.acquire().unwrap();
                start.wait();
                let _done = DoneOnDrop(readers_done);
                for step in 0..PINS_PER_READER {
                    match (r + step) % 3 {
                        0 => {
                            let snap = workers.pin_read_snapshot(visible).unwrap();
                            check(snap);
                            workers.close_read_snapshot(snap);
                        }
                        1 => {
                            let (slot, snap) = workers.pin_txn_snapshot(visible).unwrap();
                            check(snap);
                            let renewed = workers.renew_txn_snapshot(slot, visible).unwrap();
                            check(renewed);
                            workers.release_txn_slot(slot);
                        }
                        _ => {
                            let mut guard = lease.enter(visible).unwrap();
                            check(guard.snap_ts());
                            let epq = guard.pin_epq(visible).unwrap();
                            check(epq);
                            let renewed = guard.renew(visible).unwrap();
                            check(renewed);
                        }
                    }
                }
            });
        }
    });

    assert!(reads_checked.load(Ordering::Acquire) >= READERS * PINS_PER_READER * KEY_COUNT);
    assert!(
        pruned.load(Ordering::Acquire) > 0,
        "GC never pruned: the race was not exercised"
    );
}

/// S1.1.4 (v1-gemini P1 #3): commit ids `0..4095` of a 4,096-entry slab, then id 4,095 with
/// `commit_pending` (the committer still stamping its rows), and begin id 4,096 in the next slab
/// while a reader keeps resolving 4,095 and the begin path retires and reclaims slabs. Expect the
/// reader to see `Committed` throughout and the full slab to stay put until `release_committed`,
/// after which it retires and is reclaimed.
#[test]
fn s1_1_4_a_commit_still_stamping_keeps_its_full_status_slab_resolvable() {
    const SLAB: u64 = 4096;
    let table = TxnStatusTable::new(SLAB as usize, 2).unwrap();
    for id in 0..SLAB {
        table.begin(id).unwrap();
    }
    for id in 0..SLAB - 1 {
        table.commit(id, id + 1).unwrap();
    }
    table.commit_pending(SLAB - 1, SLAB).unwrap();

    let stamping = AtomicBool::new(true);
    let resolved = AtomicUsize::new(0);
    let start = Barrier::new(2);
    thread::scope(|scope| {
        scope.spawn(|| {
            start.wait();
            while stamping.load(Ordering::Acquire) {
                assert_eq!(table.resolve(SLAB - 1), TxnStatus::Committed(SLAB));
                resolved.fetch_add(1, Ordering::Relaxed);
            }
        });
        start.wait();
        table.begin(SLAB).unwrap();
        for epoch in 1..=8 {
            assert_eq!(table.retire_completed(epoch).unwrap(), 0);
            assert_eq!(table.reclaim(epoch + 1), 0);
        }
        while resolved.load(Ordering::Relaxed) == 0 {
            thread::yield_now();
        }
        stamping.store(false, Ordering::Release);
    });

    assert_eq!(table.resolve(SLAB - 1), TxnStatus::Committed(SLAB));
    table.release_committed(SLAB - 1).unwrap();
    assert_eq!(table.retire_completed(9).unwrap(), 1);
    assert_eq!(table.reclaim(10), 1);
    assert_eq!(table.resolve(SLAB - 1), TxnStatus::Unknown);
    assert_eq!(table.resolve(SLAB), TxnStatus::Open);
}

/// S1.1.4 (w2-seams P3 #2): in a 4-entry slab, commit id 0 with `commit_pending` and release it,
/// then release it again, and release an aborted id, an open one, one never begun and one
/// committed outright. Expect each of those refused (`Conflict`; `NoSuchTransactionID` for the id
/// never begun) with every status unchanged, a commit timestamp at `STATUS_PENDING_BIT` refused
/// (`IntegerOverflow`), and the slab kept while id 2 is open: it retires only once id 2 ends.
#[test]
fn s1_1_4_a_release_with_no_pending_commit_is_refused_and_keeps_the_slab() {
    let table = TxnStatusTable::new(4, 2).unwrap();
    for id in 0..3 {
        table.begin(id).unwrap();
    }
    table.commit_pending(0, 7).unwrap();
    assert_eq!(table.resolve(0), TxnStatus::Committed(7));
    table.release_committed(0).unwrap();
    assert_eq!(table.resolve(0), TxnStatus::Committed(7));

    assert!(matches!(
        table.release_committed(0),
        Err(LimboError::Conflict(_))
    ));
    table.abort(1).unwrap();
    assert!(matches!(
        table.release_committed(1),
        Err(LimboError::Conflict(_))
    ));
    assert!(matches!(
        table.release_committed(2),
        Err(LimboError::Conflict(_))
    ));
    assert!(matches!(
        table.release_committed(3),
        Err(LimboError::NoSuchTransactionID(_))
    ));
    table.begin(3).unwrap();
    table.commit(3, 9).unwrap();
    assert!(matches!(
        table.release_committed(3),
        Err(LimboError::Conflict(_))
    ));
    assert_eq!(table.resolve(0), TxnStatus::Committed(7));
    assert_eq!(table.resolve(1), TxnStatus::Aborted);
    assert_eq!(table.resolve(2), TxnStatus::Open);
    assert_eq!(table.resolve(3), TxnStatus::Committed(9));

    assert_eq!(table.retire_before(4, 1).unwrap(), 0);
    assert_eq!(table.reclaim(2), 0);
    assert_eq!(table.resolve(2), TxnStatus::Open);
    assert!(matches!(
        table.commit_pending(2, STATUS_PENDING_BIT),
        Err(LimboError::IntegerOverflow)
    ));
    assert!(matches!(
        table.commit(2, STATUS_PENDING_BIT),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(table.resolve(2), TxnStatus::Open);
    table.commit(2, 8).unwrap();
    assert_eq!(table.retire_completed(3).unwrap(), 1);
    assert_eq!(table.reclaim(4), 1);
    assert_eq!(table.resolve(0), TxnStatus::Unknown);
}

#[test]
fn s1_1_2_concurrent_drop_tree_while_16_readers_scan() {
    const READERS: usize = 16;
    const ROW_COUNT: usize = 256;
    const TARGET_TREE_ID: u64 = 1;
    const SURVIVOR_TREE_ID: u64 = 40;

    let workers = WorkerTable::new(READERS + 2).unwrap();
    let visible = AtomicU64::new(10);
    let trees = TreeTable::new(64).unwrap();
    assert_eq!(trees.capacity(), 64);

    // Insert target tree in bucket 0, then grow across multiple power-of-two segments (buckets 0..6)
    // and verify slot address stability (zero reallocation/moving of existing elements!).
    trees
        .insert(
            TARGET_TREE_ID,
            MockTree::new(TARGET_TREE_ID, ROW_COUNT, 4096),
        )
        .unwrap();
    let mut probe_lease = workers.acquire().unwrap();
    let addr_before = {
        let g = probe_lease.enter(&visible).unwrap();
        trees.get(TARGET_TREE_ID, &g).unwrap() as *const MockTree as usize
    };
    drop(probe_lease);

    for id in 2..=SURVIVOR_TREE_ID {
        trees.insert(id, MockTree::new(id, 32, 128)).unwrap();
    }
    let mut probe_lease = workers.acquire().unwrap();
    let addr_after = {
        let g = probe_lease.enter(&visible).unwrap();
        trees.get(TARGET_TREE_ID, &g).unwrap() as *const MockTree as usize
    };
    assert_eq!(
        addr_before, addr_after,
        "TreeTable segmented growth must never relocate existing slots"
    );
    drop(probe_lease);

    // Boundary checks on insert/allocate.
    assert!(matches!(
        trees.insert(0, MockTree::new(0, 1, 1)),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        trees.insert(65, MockTree::new(65, 1, 1)),
        Err(LimboError::DatabaseFull)
    ));
    assert!(matches!(
        trees.insert(TARGET_TREE_ID, MockTree::new(TARGET_TREE_ID, 1, 1)),
        Err(LimboError::Conflict(_))
    ));
    let allocated_id = trees.allocate(MockTree::new(41, 16, 64)).unwrap();
    assert_eq!(allocated_id, 41);

    // Coordinate 16 readers holding EpochGuards + borrowed `&MockTree` across concurrent drop.
    let readers_pinned = Barrier::new(READERS + 1);
    let drop_published = Barrier::new(READERS + 1);
    let readers_verified_reclaim_blocked = Barrier::new(READERS + 1);
    let expected_target_sum = MockTree::expected_sum(TARGET_TREE_ID, ROW_COUNT);
    let expected_survivor_sum = MockTree::expected_sum(SURVIVOR_TREE_ID, 32);

    let drop_epoch_observed = AtomicU64::new(EPOCH_UNPINNED);

    thread::scope(|scope| {
        for _ in 0..READERS {
            let workers = &workers;
            let visible = &visible;
            let trees = &trees;
            let readers_pinned = &readers_pinned;
            let drop_published = &drop_published;
            let readers_verified_reclaim_blocked = &readers_verified_reclaim_blocked;
            scope.spawn(move || {
                let mut lease = workers.acquire().unwrap();
                let guard = lease.enter(visible).unwrap();
                let target_ref = trees
                    .get(TARGET_TREE_ID, &guard)
                    .expect("pre-drop reader must see LIVE tree");
                // Signal DDL thread that all 16 readers hold borrowed `&MockTree`.
                readers_pinned.wait();
                // Wait until DDL thread drops the tree and bumps global epoch.
                drop_published.wait();

                // Older readers finish scanning cleanly with exact checksum and live backing.
                assert!(target_ref.backing_is_live());
                assert_eq!(target_ref.scan_sum(), expected_target_sum);

                // Survivor tree remains readable.
                let survivor_ref = trees.get(SURVIVOR_TREE_ID, &guard).unwrap();
                assert_eq!(survivor_ref.scan_sum(), expected_survivor_sum);

                // Keep EpochGuard pinned until DDL thread verifies reclamation is blocked.
                readers_verified_reclaim_blocked.wait();
                drop(guard);
            });
        }

        // DDL + GC thread.
        {
            let workers = &workers;
            let visible = &visible;
            let trees = &trees;
            let readers_pinned = &readers_pinned;
            let drop_published = &drop_published;
            let readers_verified_reclaim_blocked = &readers_verified_reclaim_blocked;
            let drop_epoch_observed = &drop_epoch_observed;
            scope.spawn(move || {
                readers_pinned.wait();

                // Drop target tree and advance global epoch atomically.
                let drop_ep = trees
                    .drop_tree_advancing(TARGET_TREE_ID, workers)
                    .unwrap()
                    .expect("LIVE tree must transition to DROPPED");
                drop_epoch_observed.store(drop_ep, Ordering::Release);
                assert_eq!(
                    trees.state(TARGET_TREE_ID),
                    Some(TreeSlotState::Dropped {
                        drop_epoch: drop_ep
                    })
                );
                assert_eq!(trees.pending_retired_count(), 1);
                // Dropping a second time is a no-op returning Ok(false) / Ok(None).
                assert!(!trees.drop_tree(TARGET_TREE_ID, drop_ep).unwrap());
                assert_eq!(
                    trees.drop_tree_advancing(TARGET_TREE_ID, workers).unwrap(),
                    None
                );

                drop_published.wait();

                // New lookup after drop MUST see None immediately.
                let mut post_drop_lease = workers.acquire().unwrap();
                let post_drop_guard = post_drop_lease.enter(visible).unwrap();
                assert!(post_drop_guard.epoch() > drop_ep);
                assert!(trees.get(TARGET_TREE_ID, &post_drop_guard).is_none());
                assert!(trees.get(SURVIVOR_TREE_ID, &post_drop_guard).is_some());
                drop(post_drop_guard);
                drop(post_drop_lease);

                // While the 16 pre-drop readers still hold EpochGuards, min_active_epoch <= drop_ep
                // and reclaim_retired_with MUST NOT reclaim the tree.
                let wm_during = workers.gc_snapshot(visible);
                assert!(wm_during.min_active_epoch <= drop_ep);
                let mut freed_early = 0usize;
                let reclaimed_early =
                    trees.reclaim_retired_with(wm_during.min_active_epoch, |_, tree| {
                        freed_early += 1;
                        tree.free_backing();
                    });
                assert!(reclaimed_early.is_empty());
                assert_eq!(freed_early, 0);
                assert_eq!(trees.pending_retired_count(), 1);

                // Release all 16 pre-drop readers to finish and drop their EpochGuards.
                readers_verified_reclaim_blocked.wait();
            });
        }
    });

    // After all 16 pre-drop readers dropped their EpochGuards, GC advances past drop_epoch and
    // frees backing memory exactly once.
    let drop_ep = drop_epoch_observed.load(Ordering::Acquire);
    let wm_after = workers.gc_snapshot(&visible);
    assert!(wm_after.min_active_epoch > drop_ep);

    let mut freed_ids = Vec::new();
    let reclaimed = trees.reclaim_retired_with(wm_after.min_active_epoch, |id, tree| {
        assert_eq!(tree.id, id);
        assert!(tree.backing_is_live());
        tree.free_backing();
        assert!(!tree.backing_is_live());
        assert_eq!(tree.reclaim_calls.load(Ordering::Acquire), 1);
        freed_ids.push(id);
    });
    assert_eq!(reclaimed, vec![TARGET_TREE_ID]);
    assert_eq!(freed_ids, vec![TARGET_TREE_ID]);
    assert_eq!(trees.state(TARGET_TREE_ID), Some(TreeSlotState::Reclaimed));
    assert_eq!(trees.pending_retired_count(), 0);

    // Subsequent reclaim is empty and idempotent.
    assert!(trees.reclaim_retired(wm_after.min_active_epoch).is_empty());

    // Explicit drop_tree(id, current_epoch) path also waits strictly for min_active_epoch > drop_epoch.
    let explicit_ep = workers.current_epoch();
    assert!(trees.drop_tree(SURVIVOR_TREE_ID, explicit_ep).unwrap());
    assert!(trees.reclaim_retired(explicit_ep).is_empty());
    let next_ep = workers.advance_epoch().unwrap();
    assert!(next_ep > explicit_ep);
    assert_eq!(trees.reclaim_retired(next_ep), vec![SURVIVOR_TREE_ID]);
}

#[test]
fn s1_1_3_worker_slot_exhaustion_boundedness_and_cross_thread_drop() {
    const CAP: usize = 8;
    let workers = WorkerTable::new(CAP).unwrap();
    let visible = AtomicU64::new(50);

    // Acquire all CAP slots and verify every slot index 0..CAP is handed out uniquely.
    let mut leases = Vec::new();
    let mut indices = BTreeSet::new();
    for _ in 0..CAP {
        let lease = workers.acquire().unwrap();
        assert!(indices.insert(lease.slot_index()));
        leases.push(lease);
    }
    assert_eq!(indices.len(), CAP);

    // Exceeding capacity returns typed LimboError::Busy (never panics, never grows unboundedly).
    assert!(matches!(workers.acquire(), Err(LimboError::Busy)));
    assert_eq!(workers.gc_snapshot(&visible).active_workers, CAP);

    // Move 2 leases AND an active EpochGuard to DIFFERENT OS threads to verify cross-thread Drop
    // uses `slot_index` cleanly without relying on `thread_local!`.
    let mut moved_lease_1 = leases.pop().unwrap();
    let mut moved_lease_2 = leases.pop().unwrap();
    let moved_slot_1 = moved_lease_1.slot_index();
    let moved_slot_2 = moved_lease_2.slot_index();
    moved_lease_1.set_writing_gen(77);
    assert_eq!(moved_lease_1.writing_gen(), 77);

    let guard_on_parent = EpochGuard::enter(&mut moved_lease_2, &visible).unwrap();
    assert_eq!(guard_on_parent.slot_index(), moved_slot_2);
    assert_eq!(guard_on_parent.snap_ts(), 50);

    let guard_pinned_barrier = Barrier::new(2);
    let drop_guard_barrier = Barrier::new(2);

    thread::scope(|scope| {
        // Thread B receives EpochGuard created on main thread and drops it on Thread B.
        let b1 = &guard_pinned_barrier;
        let b2 = &drop_guard_barrier;
        scope.spawn(move || {
            assert_eq!(guard_on_parent.slot_index(), moved_slot_2);
            assert_eq!(guard_on_parent.snap_ts(), 50);
            b1.wait();
            b2.wait();
            drop(guard_on_parent);
        });

        // Thread C receives moved_lease_1 (with writing_gen=77) and drops it on Thread C.
        scope.spawn(move || {
            assert_eq!(moved_lease_1.slot_index(), moved_slot_1);
            drop(moved_lease_1);
        });

        guard_pinned_barrier.wait();
        let wm_mid = workers.gc_snapshot(&visible);
        assert_eq!(wm_mid.active_guards, 1);
        assert_eq!(wm_mid.low_watermark, 50);
        drop_guard_barrier.wait();
    });

    // After Thread B dropped `guard_on_parent`, moved_lease_2's slot is unpinned; dropping
    // moved_lease_2 on yet another thread releases both slots completely.
    assert_eq!(workers.slot(moved_slot_2).unwrap().active_snap_ts(), None);
    assert_eq!(workers.slot(moved_slot_2).unwrap().active_epoch(), None);
    assert!(!workers.slot(moved_slot_1).unwrap().is_in_use());
    assert_eq!(workers.slot(moved_slot_1).unwrap().writing_gen(), 0);

    thread::scope(|scope| {
        scope.spawn(move || {
            drop(moved_lease_2);
        });
    });

    // Exactly 2 slots are now reusable; a 3rd acquire returns LimboError::Busy.
    let reused_a = workers.acquire().unwrap();
    let reused_b = workers.acquire().unwrap();
    assert!(matches!(workers.acquire(), Err(LimboError::Busy)));
    let reused_set: BTreeSet<usize> = [reused_a.slot_index(), reused_b.slot_index()]
        .into_iter()
        .collect();
    let freed_set: BTreeSet<usize> = [moved_slot_1, moved_slot_2].into_iter().collect();
    assert_eq!(reused_set, freed_set);

    drop(reused_a);
    drop(reused_b);
    drop(leases);
    let wm_empty = workers.gc_snapshot(&visible);
    assert_eq!(wm_empty.active_workers, 0);
    assert_eq!(wm_empty.active_guards, 0);
    assert_eq!(wm_empty.active_writers, 0);

    // High-contention boundedness: 24 threads competing for 8 slots.
    let successes = AtomicUsize::new(0);
    let busy_refusals = AtomicUsize::new(0);
    let start = Barrier::new(24);
    thread::scope(|scope| {
        for _ in 0..24 {
            let workers = &workers;
            let visible = &visible;
            let successes = &successes;
            let busy_refusals = &busy_refusals;
            let start = &start;
            scope.spawn(move || {
                start.wait();
                for _ in 0..64 {
                    match workers.acquire() {
                        Ok(mut lease) => {
                            let guard = lease.enter(visible).unwrap();
                            assert!(guard.slot_index() < CAP);
                            successes.fetch_add(1, Ordering::Relaxed);
                            thread::yield_now();
                            drop(guard);
                            drop(lease);
                        }
                        Err(LimboError::Busy) => {
                            busy_refusals.fetch_add(1, Ordering::Relaxed);
                            thread::yield_now();
                        }
                        Err(other) => panic!("unexpected error on acquire: {other:?}"),
                    }
                }
            });
        }
    });
    assert!(successes.load(Ordering::Acquire) > 0);
    assert!(busy_refusals.load(Ordering::Acquire) > 0);
    assert_eq!(workers.gc_snapshot(&visible).active_workers, 0);
}

#[test]
fn s1_1_4_deterministic_interleaving_gc_enter_txn_status_and_epq() {
    // Part A: Lockstep adversarial race between Writer advancing visible/epoch, Reader calling
    // EpochGuard::enter, and GC calling gc_snapshot(&visible). Every single round holds the
    // Reader's guard open across a verification barrier until GC finishes its scan, proving
    // `wm.low_watermark <= guard.snap_ts()` and `wm.min_active_epoch <= guard.epoch()` hold
    // 100% of the time with zero races.
    const ROUNDS: usize = 2_000;
    let workers = WorkerTable::new(4).unwrap();
    let visible = AtomicU64::new(0);
    let round_start = Barrier::new(3);
    let round_check = Barrier::new(3);
    let round_done = Barrier::new(3);
    let observed_snap_ts = AtomicU64::new(0);
    let observed_epoch = AtomicU64::new(0);
    let observed_wm_ts = AtomicU64::new(0);
    let observed_wm_ep = AtomicU64::new(0);

    thread::scope(|scope| {
        // Writer thread: bumps visible (and epoch every 4 rounds) right at barrier release.
        scope.spawn(|| {
            for r in 1..=ROUNDS {
                round_start.wait();
                visible.store(r as u64, Ordering::Release);
                if r % 4 == 0 {
                    let _ = workers.advance_epoch().unwrap();
                }
                round_check.wait();
                round_done.wait();
            }
        });

        // Reader thread: enters EpochGuard right at barrier release and holds it until check.
        scope.spawn(|| {
            let mut lease = workers.acquire().unwrap();
            for _ in 1..=ROUNDS {
                round_start.wait();
                let guard = lease.enter(&visible).unwrap();
                observed_snap_ts.store(guard.snap_ts(), Ordering::Release);
                observed_epoch.store(guard.epoch(), Ordering::Release);
                round_check.wait();
                let wm_ts = observed_wm_ts.load(Ordering::Acquire);
                let wm_ep = observed_wm_ep.load(Ordering::Acquire);
                assert!(
                    wm_ts <= guard.snap_ts(),
                    "watermark race: gc low_watermark={wm_ts} > active guard snap_ts={}",
                    guard.snap_ts()
                );
                assert!(
                    wm_ep <= guard.epoch(),
                    "epoch race: gc min_active_epoch={wm_ep} > active guard epoch={}",
                    guard.epoch()
                );
                drop(guard);
                round_done.wait();
            }
        });

        // GC thread: runs gc_snapshot(&visible) right at barrier release.
        scope.spawn(|| {
            for _ in 1..=ROUNDS {
                round_start.wait();
                let wm = workers.gc_snapshot(&visible);
                observed_wm_ts.store(wm.low_watermark, Ordering::Release);
                observed_wm_ep.store(wm.min_active_epoch, Ordering::Release);
                round_check.wait();
                let g_ts = observed_snap_ts.load(Ordering::Acquire);
                let g_ep = observed_epoch.load(Ordering::Acquire);
                assert!(wm.low_watermark <= g_ts);
                assert!(wm.min_active_epoch <= g_ep);
                round_done.wait();
            }
        });
    });

    // Part B: EvalPlanQual dual-pin watermark safety (`pin_epq`, `follow_epq`, `clear_epq`, `renew`).
    let epq_workers = WorkerTable::new(16).unwrap();
    let epq_visible = AtomicU64::new(10);
    let mut epq_lease = epq_workers.acquire().unwrap();
    let mut epq_guard = epq_lease.enter(&epq_visible).unwrap();
    assert_eq!(epq_guard.snap_ts(), 10);
    assert_eq!(epq_guard.epq_snap_ts(), None);

    epq_visible.store(25, Ordering::Release);
    let followed = epq_guard.follow_epq(&epq_visible).unwrap();
    assert_eq!(followed, 25);
    assert_eq!(epq_guard.snap_ts(), 25);
    assert_eq!(epq_guard.epq_snap_ts(), Some(10));
    assert_eq!(epq_workers.gc_snapshot(&epq_visible).low_watermark, 10);

    // Second follow_epq advances primary snap_ts again while keeping the statement's original
    // snapshot 10 protected in epq_snap_ts.
    epq_visible.store(30, Ordering::Release);
    assert_eq!(epq_guard.follow_epq(&epq_visible).unwrap(), 30);
    assert_eq!(epq_guard.snap_ts(), 30);
    assert_eq!(epq_guard.epq_snap_ts(), Some(10));
    assert_eq!(epq_workers.gc_snapshot(&epq_visible).low_watermark, 10);

    // Clearing EPQ releases the older statement snapshot so watermark advances to 30.
    epq_guard.clear_epq();
    assert_eq!(epq_guard.epq_snap_ts(), None);
    assert_eq!(epq_workers.gc_snapshot(&epq_visible).low_watermark, 30);

    // pin_epq pins a secondary timestamp while leaving snap_ts unchanged.
    epq_visible.store(40, Ordering::Release);
    assert_eq!(epq_guard.pin_epq(&epq_visible).unwrap(), 40);
    assert_eq!(epq_guard.snap_ts(), 30);
    assert_eq!(epq_guard.epq_snap_ts(), Some(40));
    assert_eq!(epq_workers.gc_snapshot(&epq_visible).low_watermark, 30);

    // renew advances snap_ts to visible and clears epq_snap_ts cleanly.
    epq_visible.store(50, Ordering::Release);
    assert_eq!(epq_guard.renew(&epq_visible).unwrap(), 50);
    assert_eq!(epq_guard.snap_ts(), 50);
    assert_eq!(epq_guard.epq_snap_ts(), None);
    assert_eq!(epq_workers.gc_snapshot(&epq_visible).low_watermark, 50);

    // Concurrent EPQ dual-pin vs aggressive GC stress: verify neither primary nor EPQ version is
    // ever pruned while pinned.
    drop(epq_guard);
    drop(epq_lease);
    let epq_store = VersionedOracleStore::new(16);
    let epq_vis = AtomicU64::new(0);
    let epq_pub_lock = Mutex::new(());
    let epq_done = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            for step in 1..=200u64 {
                let _g = epq_pub_lock.lock().unwrap();
                epq_store.write((step as usize) % 16, step);
                epq_vis.store(step, Ordering::Release);
                if step % 5 == 0 {
                    thread::yield_now();
                }
            }
            epq_done.store(true, Ordering::Release);
        });
        for tid in 0..8usize {
            let epq_workers = &epq_workers;
            let epq_vis = &epq_vis;
            let epq_store = &epq_store;
            scope.spawn(move || {
                let mut lease = epq_workers.acquire().unwrap();
                for step in 0..40usize {
                    let mut guard = lease.enter(epq_vis).unwrap();
                    let s_old = guard.snap_ts();
                    thread::yield_now();
                    let s_new = guard.follow_epq(epq_vis).unwrap();
                    assert!(s_new >= s_old);
                    let key = (tid + step) % 16;
                    let old_ver = epq_store.read_at(key, s_old);
                    let new_ver = epq_store.read_at(key, s_new);
                    assert!(
                        old_ver.is_some(),
                        "GC pruned EPQ older snapshot s_old={s_old}"
                    );
                    assert!(
                        new_ver.is_some(),
                        "GC pruned EPQ newer snapshot s_new={s_new}"
                    );
                    guard.clear_epq();
                }
            });
        }
        scope.spawn(|| {
            while !epq_done.load(Ordering::Acquire) {
                let wm = epq_workers.gc_snapshot(&epq_vis);
                let _ = epq_store.prune(wm.low_watermark);
                thread::yield_now();
            }
        });
    });

    // Part C: TxnStatusTable state machine, bounded refusal, epoch-gated reclamation & concurrency.
    let status = TxnStatusTable::new(4, 2).unwrap();
    assert_eq!(status.slab_len(), 4);
    assert_eq!(status.max_slabs(), 2);
    assert_eq!(status.capacity(), 8);

    // Unknown before begin.
    assert_eq!(status.resolve(0), TxnStatus::Unknown);
    assert!(matches!(
        status.commit(0, 1),
        Err(LimboError::NoSuchTransactionID(_))
    ));
    assert!(matches!(
        status.abort(0),
        Err(LimboError::NoSuchTransactionID(_))
    ));

    // Fill both slabs (txns 0..8) and check illegal transitions.
    for id in 0..8u64 {
        status.begin(id).unwrap();
        assert_eq!(status.resolve(id), TxnStatus::Open);
    }
    // Duplicate begin refused.
    assert!(matches!(status.begin(0), Err(LimboError::Conflict(_))));
    // 9th txn exceeds bounded ring capacity -> typed LimboError::Busy.
    assert!(matches!(status.begin(8), Err(LimboError::Busy)));
    assert_eq!(status.active_slabs(), 2);

    // Invalid commit timestamps refused without mutating Open state.
    assert!(matches!(
        status.commit(0, 0),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        status.commit(0, STATUS_EMPTY),
        Err(LimboError::IntegerOverflow)
    ));
    assert!(matches!(
        status.commit(0, STATUS_ABORTED),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(status.resolve(0), TxnStatus::Open);

    // Finalize all 4 txns in slab 0 (3 committed, 1 aborted).
    status.commit(0, 100).unwrap();
    status.commit(1, 101).unwrap();
    status.abort(2).unwrap();
    status.commit(3, 103).unwrap();
    assert_eq!(status.resolve(0), TxnStatus::Committed(100));
    assert_eq!(status.resolve(1), TxnStatus::Committed(101));
    assert_eq!(status.resolve(2), TxnStatus::Aborted);
    assert_eq!(status.resolve(3), TxnStatus::Committed(103));
    // Double commit / abort after commit / commit after abort refused.
    assert!(matches!(
        status.commit(0, 200),
        Err(LimboError::Conflict(_))
    ));
    assert!(matches!(status.abort(0), Err(LimboError::Conflict(_))));
    assert!(matches!(
        status.commit(2, 200),
        Err(LimboError::Conflict(_))
    ));
    assert!(matches!(status.abort(2), Err(LimboError::Conflict(_))));

    // Pin an EpochGuard before retiring slab 0: reclamation MUST wait until guard drops!
    let mut pin_lease = epq_workers.acquire().unwrap();
    let pin_guard = pin_lease.enter(&epq_vis).unwrap();
    let retire_ep = epq_workers.current_epoch();
    assert_eq!(status.retire_completed(retire_ep).unwrap(), 1);
    assert_eq!(status.retired_slabs(), 1);
    let _ = epq_workers.advance_epoch().unwrap();

    // While pin_guard is active, min_active_epoch <= retire_ep -> reclaim returns 0 and resolve_pinned
    // still observes exact committed/aborted statuses.
    let wm_pinned = epq_workers.gc_snapshot(&epq_vis);
    assert!(wm_pinned.min_active_epoch <= retire_ep);
    assert_eq!(status.reclaim(wm_pinned.min_active_epoch), 0);
    assert_eq!(
        status.resolve_pinned(0, &pin_guard),
        TxnStatus::Committed(100)
    );
    assert_eq!(status.resolve_pinned(2, &pin_guard), TxnStatus::Aborted);
    assert!(matches!(status.begin(8), Err(LimboError::Busy)));

    // Drop pre-retire guard -> reclaim frees slab 0 -> txn 8 succeeds while slab 1 stays intact!
    drop(pin_guard);
    drop(pin_lease);
    let wm_unpinned = epq_workers.gc_snapshot(&epq_vis);
    assert!(wm_unpinned.min_active_epoch > retire_ep);
    assert_eq!(status.reclaim(wm_unpinned.min_active_epoch), 1);
    assert_eq!(status.retired_slabs(), 0);
    assert_eq!(status.resolve(0), TxnStatus::Unknown);
    assert_eq!(status.resolve(4), TxnStatus::Open);

    status.begin(8).unwrap();
    assert_eq!(status.resolve(8), TxnStatus::Open);
    status.commit(8, 108).unwrap();
    assert_eq!(status.resolve(8), TxnStatus::Committed(108));

    // Sparse retire_before test: slab 1 still has open txns 4..8, so retire_before(8) skips it;
    // once 4..8 finalize, retire_before(8) retires slab 1 cleanly even if a slab was sparsely filled.
    let sparse = TxnStatusTable::new(4, 2).unwrap();
    sparse.begin(0).unwrap();
    sparse.begin(2).unwrap();
    sparse.commit(0, 10).unwrap();
    // Txn 2 still open -> retire_before(4) must NOT retire slab 0.
    assert_eq!(sparse.retire_before(4, 1).unwrap(), 0);
    sparse.abort(2).unwrap();
    // Now open_count == 0 -> retire_before(4) retires sparse slab 0 cleanly!
    assert_eq!(sparse.retire_before(4, 1).unwrap(), 1);
    assert_eq!(sparse.reclaim(1), 0);
    assert_eq!(sparse.reclaim(2), 1);
    sparse.begin(8).unwrap();
    assert_eq!(sparse.resolve(8), TxnStatus::Open);

    // Multi-thread concurrent TxnStatusTable stress with continuous epoch reclamation.
    const TXN_THREADS: usize = 8;
    const TXNS_PER_THREAD: usize = 64;
    let conc_workers = WorkerTable::new(TXN_THREADS + 2).unwrap();
    let conc_vis = AtomicU64::new(1);
    let conc_status = Arc::new(TxnStatusTable::new(16, 8).unwrap());
    let next_tid = AtomicU64::new(0);
    let finished_threads = AtomicUsize::new(0);

    thread::scope(|scope| {
        for _ in 0..TXN_THREADS {
            let conc_workers = &conc_workers;
            let conc_vis = &conc_vis;
            let conc_status = Arc::clone(&conc_status);
            let next_tid = &next_tid;
            let finished_threads = &finished_threads;
            scope.spawn(move || {
                let mut lease = conc_workers.acquire().unwrap();
                for _ in 0..TXNS_PER_THREAD {
                    let tid = next_tid.fetch_add(1, Ordering::AcqRel);
                    loop {
                        let guard = lease.enter(conc_vis).unwrap();
                        match conc_status.begin(tid) {
                            Ok(()) => {
                                assert_eq!(
                                    conc_status.resolve_pinned(tid, &guard),
                                    TxnStatus::Open
                                );
                                if tid.is_multiple_of(3) {
                                    conc_status.abort(tid).unwrap();
                                    assert_eq!(
                                        conc_status.resolve_pinned(tid, &guard),
                                        TxnStatus::Aborted
                                    );
                                } else {
                                    let ts = tid + 1;
                                    conc_status.commit(tid, ts).unwrap();
                                    assert_eq!(
                                        conc_status.resolve_pinned(tid, &guard),
                                        TxnStatus::Committed(ts)
                                    );
                                }
                                break;
                            }
                            Err(LimboError::Busy) => {
                                drop(guard);
                                thread::yield_now();
                            }
                            Err(other) => panic!("unexpected begin error: {other:?}"),
                        }
                    }
                }
                finished_threads.fetch_add(1, Ordering::AcqRel);
            });
        }

        // Concurrent GC advancing epochs and reclaiming completed slabs.
        {
            let conc_workers = &conc_workers;
            let conc_vis = &conc_vis;
            let conc_status = Arc::clone(&conc_status);
            let finished_threads = &finished_threads;
            scope.spawn(move || {
                while finished_threads.load(Ordering::Acquire) < TXN_THREADS {
                    let cur_ep = conc_workers.current_epoch();
                    let retired = conc_status.retire_completed(cur_ep).unwrap();
                    if retired > 0 {
                        let _ = conc_workers.advance_epoch().unwrap();
                    }
                    let wm = conc_workers.gc_snapshot(conc_vis);
                    let _ = conc_status.reclaim(wm.min_active_epoch);
                    thread::yield_now();
                }
            });
        }
    });

    // Final sweep reclaims all remaining completed slabs cleanly.
    let ep = conc_workers.current_epoch();
    let _ = conc_status.retire_completed(ep).unwrap();
    let _ = conc_workers.advance_epoch().unwrap();
    let final_wm = conc_workers.gc_snapshot(&conc_vis);
    let _ = conc_status.reclaim(final_wm.min_active_epoch);
    assert_eq!(conc_status.active_slabs(), 0);
    assert_eq!(conc_status.retired_slabs(), 0);
}

#[test]
fn s1_1_4_non_power_of_two_and_concurrent_multi_reclaimer_aba_stress() {
    // Minimal 1x1 bounded ring exercises exact boundary slab_len=1, max_slabs=1.
    let tiny = TxnStatusTable::new(1, 1).unwrap();
    assert_eq!(tiny.capacity(), 1);
    tiny.begin(0).unwrap();
    assert!(matches!(tiny.begin(1), Err(LimboError::Busy)));
    tiny.commit(0, 7).unwrap();
    assert_eq!(tiny.resolve(0), TxnStatus::Committed(7));
    assert_eq!(tiny.retire_completed(1).unwrap(), 1);
    assert_eq!(tiny.reclaim(1), 0);
    assert_eq!(tiny.reclaim(2), 1);
    tiny.begin(1).unwrap();
    assert_eq!(tiny.resolve(0), TxnStatus::Unknown);
    assert_eq!(tiny.resolve(1), TxnStatus::Open);

    // Non-power-of-two ring (slab_len=3, max_slabs=5) exercises checked_div/checked_rem paths.
    let odd = TxnStatusTable::new(3, 5).unwrap();
    assert_eq!(odd.capacity(), 15);
    for id in 0..15u64 {
        odd.begin(id).unwrap();
    }
    assert!(matches!(odd.begin(15), Err(LimboError::Busy)));
    for id in 0..3u64 {
        odd.commit(id, id + 10).unwrap();
    }
    assert_eq!(odd.retire_completed(5).unwrap(), 1);
    assert_eq!(odd.reclaim(6), 1);
    for id in 15..18u64 {
        odd.begin(id).unwrap();
        assert_eq!(odd.resolve(id), TxnStatus::Open);
    }
    assert!(matches!(odd.begin(18), Err(LimboError::Busy)));

    // Multi-reclaimer ABA stress on a tiny 2x2 ring (4 concurrent GC threads racing retire+reclaim
    // against 6 transaction threads).
    const WORKER_THREADS: usize = 6;
    const GC_THREADS: usize = 4;
    const TXNS_PER_WORKER: usize = 48;

    let workers = WorkerTable::new(WORKER_THREADS + 2).unwrap();
    let visible = AtomicU64::new(1);
    let table = Arc::new(TxnStatusTable::new(2, 2).unwrap());
    let next_tid = AtomicU64::new(0);
    let done_workers = AtomicUsize::new(0);
    let total_completed = AtomicUsize::new(0);
    let total_reclaimed = AtomicUsize::new(0);

    thread::scope(|scope| {
        for _ in 0..WORKER_THREADS {
            let workers = &workers;
            let visible = &visible;
            let table = Arc::clone(&table);
            let next_tid = &next_tid;
            let done_workers = &done_workers;
            let total_completed = &total_completed;
            scope.spawn(move || {
                let mut lease = workers.acquire().unwrap();
                for _ in 0..TXNS_PER_WORKER {
                    let tid = next_tid.fetch_add(1, Ordering::AcqRel);
                    loop {
                        let guard = lease.enter(visible).unwrap();
                        match table.begin(tid) {
                            Ok(()) => {
                                assert_eq!(table.resolve_pinned(tid, &guard), TxnStatus::Open);
                                if tid.is_multiple_of(2) {
                                    let ts = tid + 1;
                                    table.commit(tid, ts).unwrap();
                                    assert_eq!(
                                        table.resolve_pinned(tid, &guard),
                                        TxnStatus::Committed(ts)
                                    );
                                } else {
                                    table.abort(tid).unwrap();
                                    assert_eq!(
                                        table.resolve_pinned(tid, &guard),
                                        TxnStatus::Aborted
                                    );
                                }
                                total_completed.fetch_add(1, Ordering::Relaxed);
                                break;
                            }
                            Err(LimboError::Busy) => {
                                drop(guard);
                                thread::yield_now();
                            }
                            Err(other) => panic!("unexpected begin error: {other:?}"),
                        }
                    }
                }
                done_workers.fetch_add(1, Ordering::AcqRel);
            });
        }

        for _ in 0..GC_THREADS {
            let workers = &workers;
            let visible = &visible;
            let table = Arc::clone(&table);
            let done_workers = &done_workers;
            let total_reclaimed = &total_reclaimed;
            scope.spawn(move || {
                while done_workers.load(Ordering::Acquire) < WORKER_THREADS {
                    let cur_ep = workers.current_epoch();
                    let retired = table.retire_completed(cur_ep).unwrap();
                    if retired > 0 {
                        let _ = workers.advance_epoch().unwrap();
                    }
                    let wm = workers.gc_snapshot(visible);
                    let r = table.reclaim(wm.min_active_epoch);
                    total_reclaimed.fetch_add(r, Ordering::Relaxed);
                    thread::yield_now();
                }
            });
        }
    });

    assert_eq!(
        total_completed.load(Ordering::Acquire),
        WORKER_THREADS * TXNS_PER_WORKER
    );
    let ep = workers.current_epoch();
    let _ = table.retire_completed(ep).unwrap();
    let _ = workers.advance_epoch().unwrap();
    let final_wm = workers.gc_snapshot(&visible);
    let final_r = table.reclaim(final_wm.min_active_epoch);
    assert!(total_reclaimed.load(Ordering::Acquire) + final_r > 0);
    assert_eq!(table.active_slabs(), 0);
    assert_eq!(table.retired_slabs(), 0);
}

#[test]
fn s1_1_2_concurrent_allocate_drop_and_multi_reclaimer_once_guarantee() {
    const TOTAL_TREES: usize = 64;
    let workers = WorkerTable::new(16).unwrap();
    let visible = AtomicU64::new(1);
    let trees = TreeTable::new(TOTAL_TREES).unwrap();

    // Concurrently allocate all TOTAL_TREES slots from 8 threads.
    let allocated_ids = Mutex::new(Vec::new());
    thread::scope(|scope| {
        for _ in 0..8 {
            let trees = &trees;
            let allocated_ids = &allocated_ids;
            scope.spawn(move || {
                for _ in 0..(TOTAL_TREES / 8) {
                    let id = trees.allocate(MockTree::new(0, 8, 64)).unwrap();
                    allocated_ids.lock().unwrap().push(id);
                }
            });
        }
    });
    let ids = allocated_ids.into_inner().unwrap();
    let unique: BTreeSet<u64> = ids.iter().copied().collect();
    assert_eq!(unique.len(), TOTAL_TREES);
    assert!(matches!(
        trees.allocate(MockTree::new(0, 1, 1)),
        Err(LimboError::DatabaseFull)
    ));

    // Drop every tree via drop_tree_advancing while 4 concurrent GC reclaimers race to reclaim.
    let reclaimed_all = Mutex::new(Vec::new());
    let done_dropping = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            for id in 1..=(TOTAL_TREES as u64) {
                let drop_ep = trees.drop_tree_advancing(id, &workers).unwrap();
                assert!(drop_ep.is_some());
            }
            done_dropping.store(true, Ordering::Release);
        });
        for _ in 0..4 {
            let workers = &workers;
            let visible = &visible;
            let trees = &trees;
            let reclaimed_all = &reclaimed_all;
            let done_dropping = &done_dropping;
            scope.spawn(move || {
                while !done_dropping.load(Ordering::Acquire) || trees.pending_retired_count() > 0 {
                    let wm = workers.gc_snapshot(visible);
                    let batch = trees.reclaim_retired_with(wm.min_active_epoch, |_, tree| {
                        tree.free_backing();
                    });
                    if !batch.is_empty() {
                        reclaimed_all.lock().unwrap().extend(batch);
                    }
                    thread::yield_now();
                }
            });
        }
    });

    let reclaimed_ids = reclaimed_all.into_inner().unwrap();
    let reclaimed_set: BTreeSet<u64> = reclaimed_ids.iter().copied().collect();
    assert_eq!(reclaimed_ids.len(), TOTAL_TREES);
    assert_eq!(reclaimed_set.len(), TOTAL_TREES);
    assert_eq!(trees.pending_retired_count(), 0);
    for id in 1..=(TOTAL_TREES as u64) {
        assert_eq!(trees.state(id), Some(TreeSlotState::Reclaimed));
    }
}

#[test]
fn epq_overflow_error_preserves_existing_pins_and_writing_gen_tracking() {
    let workers = WorkerTable::new(4).unwrap();
    let visible = AtomicU64::new(12);
    let mut lease = workers.acquire().unwrap();
    let mut guard = lease.enter(&visible).unwrap();

    guard.set_writing_gen(0b1010);
    assert_eq!(guard.writing_gen(), 0b1010);
    let wm_writing = workers.gc_snapshot(&visible);
    assert_eq!(wm_writing.active_writers, 1);
    assert_eq!(wm_writing.active_guards, 1);
    assert_eq!(wm_writing.low_watermark, 12);

    // Overflow on visible must return IntegerOverflow while preserving existing pins untouched.
    let overflow_vis = AtomicU64::new(TS_UNPINNED);
    assert!(matches!(
        guard.pin_epq(&overflow_vis),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(guard.snap_ts(), 12);
    assert_eq!(guard.epq_snap_ts(), None);

    assert!(matches!(
        guard.follow_epq(&overflow_vis),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(guard.snap_ts(), 12);
    assert_eq!(guard.epq_snap_ts(), None);

    assert!(matches!(
        guard.renew(&overflow_vis),
        Err(LimboError::IntegerOverflow)
    ));
    assert_eq!(guard.snap_ts(), 12);
    assert_eq!(guard.epq_snap_ts(), None);
    assert_eq!(workers.gc_snapshot(&visible).low_watermark, 12);

    guard.clear_writing_gen();
    assert_eq!(guard.writing_gen(), 0);
    assert_eq!(workers.gc_snapshot(&visible).active_writers, 0);
}

/// S1.1.4 (w3-seams P2 #2): `resolve_pinned` must re-verify `slab_id` after loading the status
/// cell so a slab recycled mid-read returns `TxnStatus::Unknown` and never returns a newer
/// transaction's status for an older `txn_id`.
#[test]
fn w3_seams_resolve_pinned_returns_unknown_when_slab_recycles_mid_read() {
    let table = Arc::new(TxnStatusTable::new(1, 1).unwrap());
    let reader_workers = WorkerTable::new(4).unwrap();
    let visible = AtomicU64::new(1);
    let current_id = AtomicU64::new(0);
    let done = AtomicBool::new(false);
    let start = Barrier::new(3);

    const ROUNDS: u64 = 40_000;
    thread::scope(|scope| {
        for _ in 0..2 {
            let table = Arc::clone(&table);
            let reader_workers = &reader_workers;
            let visible = &visible;
            let current_id = &current_id;
            let done = &done;
            let start = &start;
            scope.spawn(move || {
                let mut lease = reader_workers.acquire().unwrap();
                let guard = lease.enter(visible).unwrap();
                start.wait();
                while !done.load(Ordering::Acquire) {
                    let id = current_id.load(Ordering::Acquire);
                    let status = table.resolve_pinned(id, &guard);
                    if id.is_multiple_of(2) {
                        let valid = match status {
                            TxnStatus::Unknown | TxnStatus::Open => true,
                            TxnStatus::Committed(ts) => ts == id + 1,
                            TxnStatus::Aborted => false,
                        };
                        assert!(
                            valid,
                            "even txn {id} observed recycled slab status {status:?}"
                        );
                    } else {
                        assert!(
                            matches!(
                                status,
                                TxnStatus::Unknown | TxnStatus::Open | TxnStatus::Aborted
                            ),
                            "odd txn {id} observed recycled slab status {status:?}"
                        );
                    }
                }
            });
        }

        start.wait();
        for id in 0..ROUNDS {
            current_id.store(id, Ordering::Release);
            table.begin(id).unwrap();
            if id.is_multiple_of(2) {
                table.commit(id, id + 1).unwrap();
            } else {
                table.abort(id).unwrap();
            }
            assert_eq!(table.retire_completed(1).unwrap(), 1);
            assert_eq!(table.reclaim(2), 1);
        }
        done.store(true, Ordering::Release);
    });
}

/// S1.1.4 (w3-seams P2 #2 + P3 #1): `retire_completed_advancing` atomically seals the slab and
/// advances `WorkerTable`'s global epoch so a slab visible to an active `EpochGuard` is never
/// recycled (even if the epoch had already moved before retirement), AND concurrent ABA callers
/// racing `release_committed` / `commit` / `abort` against rapid 1x1 slab recycling never corrupt
/// newer transactions' status words or `open_count`.
#[test]
fn w3_seams_retire_completed_advancing_protects_active_guards_and_dekker_pin_prevents_aba() {
    // Part 1: `retire_completed_advancing` never recycles a slab visible to an active `EpochGuard`,
    // even when other epoch advances occurred before retirement.
    let workers = WorkerTable::new(4).unwrap();
    let visible = AtomicU64::new(1);
    let table = TxnStatusTable::new(4, 2).unwrap();

    for id in 0..4u64 {
        table.begin(id).unwrap();
        table.commit(id, id + 10).unwrap();
    }
    // Simulate a prior unrelated epoch advance (1 -> 2), then a reader pins at epoch 2.
    let _ = workers.advance_epoch().unwrap();
    let mut lease = workers.acquire().unwrap();
    let guard = lease.enter(&visible).unwrap();
    let pinned_ep = guard.epoch();

    assert_eq!(table.retire_completed_advancing(&workers).unwrap(), 1);
    assert!(
        workers.current_epoch() > pinned_ep,
        "retire_completed_advancing must advance global epoch strictly past active guard"
    );

    let wm_pinned = workers.gc_snapshot(&visible);
    assert_eq!(
        table.reclaim(wm_pinned.min_active_epoch),
        0,
        "reclaim must not recycle a slab retired via retire_completed_advancing while guard is active"
    );
    assert_eq!(table.resolve_pinned(0, &guard), TxnStatus::Committed(10));
    assert_eq!(table.resolve_pinned(3, &guard), TxnStatus::Committed(13));

    drop(guard);
    drop(lease);
    let wm_free = workers.gc_snapshot(&visible);
    assert_eq!(table.reclaim(wm_free.min_active_epoch), 1);
    assert_eq!(table.resolve(0), TxnStatus::Unknown);
    assert_eq!(table.active_slabs(), 0);
    assert_eq!(table.retired_slabs(), 0);

    // Part 2 (P3 #1): Concurrent ABA stress on a 1x1 ring where stray threads hammer
    // `release_committed`, `commit`, and `abort` on older IDs while live transactions cycle
    // `begin -> commit_pending -> release_committed` alongside `retire_completed_advancing` +
    // `reclaim`.
    let aba_workers = WorkerTable::new(8).unwrap();
    let aba_vis = AtomicU64::new(1);
    let aba_table = Arc::new(TxnStatusTable::new(1, 1).unwrap());
    let latest_id = AtomicU64::new(0);
    let finished = AtomicBool::new(false);
    let start = Barrier::new(5);

    const ABA_ROUNDS: u64 = 4_000;
    thread::scope(|scope| {
        // 2 adversarial threads hammering stale IDs with release_committed / commit / abort.
        for t_idx in 0..2u64 {
            let aba_table = Arc::clone(&aba_table);
            let latest_id = &latest_id;
            let finished = &finished;
            let start = &start;
            scope.spawn(move || {
                start.wait();
                while !finished.load(Ordering::Acquire) {
                    let cur = latest_id.load(Ordering::Acquire);
                    if let Some(old) = cur.checked_sub(1 + t_idx) {
                        let _ = aba_table.release_committed(old);
                        let _ = aba_table.commit(old, old + 1);
                        let _ = aba_table.abort(old);
                    }
                }
            });
        }

        // 2 GC threads racing retire_completed_advancing + reclaim.
        for _ in 0..2 {
            let aba_workers = &aba_workers;
            let aba_vis = &aba_vis;
            let aba_table = Arc::clone(&aba_table);
            let finished = &finished;
            let start = &start;
            scope.spawn(move || {
                start.wait();
                while !finished.load(Ordering::Acquire) {
                    let _ = aba_table.retire_completed_advancing(aba_workers);
                    let wm = aba_workers.gc_snapshot(aba_vis);
                    let _ = aba_table.reclaim(wm.min_active_epoch);
                }
            });
        }

        // Owner thread cycling valid txns through commit_pending -> release_committed.
        start.wait();
        for id in 0..ABA_ROUNDS {
            loop {
                match aba_table.begin(id) {
                    Ok(()) => break,
                    Err(LimboError::Busy) => {
                        let _ = aba_table.retire_completed_advancing(&aba_workers);
                        let wm = aba_workers.gc_snapshot(&aba_vis);
                        let _ = aba_table.reclaim(wm.min_active_epoch);
                    }
                    Err(other) => panic!("unexpected begin({id}) error: {other:?}"),
                }
            }
            latest_id.store(id, Ordering::Release);
            let ts = id + 100;
            aba_table
                .commit_pending(id, ts)
                .unwrap_or_else(|e| panic!("commit_pending({id}) failed under ABA stress: {e:?}"));
            assert_eq!(aba_table.resolve(id), TxnStatus::Committed(ts));
            aba_table.release_committed(id).unwrap_or_else(|e| {
                panic!("release_committed({id}) failed under ABA stress: {e:?}")
            });
        }
        finished.store(true, Ordering::Release);
    });

    let _ = aba_table.retire_completed_advancing(&aba_workers).unwrap();
    let wm = aba_workers.gc_snapshot(&aba_vis);
    let _ = aba_table.reclaim(wm.min_active_epoch);
    assert_eq!(aba_table.active_slabs(), 0);
    assert_eq!(aba_table.retired_slabs(), 0);
}

/// AC-T1.3.6 (rev6-v2 Blocker 3): as many threads as a `WorkerTable` has slots, each holding at
/// most one lease at a time, churn `acquire` leases, then `pin_txn_snapshot` leases. At every
/// instant at least one slot is free to the thread asking, so expect zero `Busy`; with every slot
/// held by another lease, expect `Busy`.
#[test]
fn rev6_exact_capacity_churn_never_refuses_a_free_slot() {
    const CAP: usize = 4;
    const ITERS: usize = 200_000;
    let workers = WorkerTable::new(CAP).unwrap();
    let visible = AtomicU64::new(1);
    for pin_txn in [false, true] {
        let busy = AtomicUsize::new(0);
        let start = Barrier::new(CAP);
        thread::scope(|scope| {
            for _ in 0..CAP {
                let (workers, visible, busy, start) = (&workers, &visible, &busy, &start);
                scope.spawn(move || {
                    start.wait();
                    for _ in 0..ITERS {
                        let got = if pin_txn {
                            workers
                                .pin_txn_snapshot(visible)
                                .map(|(slot, _)| workers.release_txn_slot(slot))
                        } else {
                            workers.acquire().map(drop)
                        };
                        match got {
                            Ok(()) => {}
                            Err(LimboError::Busy) => {
                                busy.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(e) => panic!("unexpected error: {e:?}"),
                        }
                    }
                });
            }
        });
        assert_eq!(
            busy.load(Ordering::Relaxed),
            0,
            "a free slot was refused (pin_txn={pin_txn})"
        );
    }

    let held: Vec<_> = (0..CAP).map(|_| workers.acquire().unwrap()).collect();
    assert!(matches!(workers.acquire(), Err(LimboError::Busy)));
    drop(held);
    assert!(workers.acquire().is_ok());
}

#[test]
fn worker_table_set_slot_writing_gen_and_has_active_writers() {
    let workers = WorkerTable::new(4).unwrap();
    let visible = AtomicU64::new(1);
    assert!(!workers.has_active_writers());

    let (s0, _) = workers.pin_txn_snapshot(&visible).unwrap();
    let (s1, _) = workers.pin_txn_snapshot(&visible).unwrap();
    assert!(!workers.has_active_writers());

    workers.set_slot_writing_gen(s0, 1);
    assert!(workers.has_active_writers());
    assert_eq!(workers.slot(s0).unwrap().writing_gen(), 1);
    assert_eq!(workers.slot(s1).unwrap().writing_gen(), 0);

    workers.set_slot_writing_gen(s1, 1);
    assert!(workers.has_active_writers());

    workers.set_slot_writing_gen(s0, 0);
    assert!(
        workers.has_active_writers(),
        "s1 still holds non-zero writing_gen"
    );

    // Releasing s1 clears its `writing_gen` atomically before returning the slot to the pool.
    workers.release_txn_slot(s1);
    assert!(!workers.has_active_writers());
    assert_eq!(workers.slot(s1).unwrap().writing_gen(), 0);

    workers.release_txn_slot(s0);
    // Out-of-bounds slot index is a safe no-op.
    workers.set_slot_writing_gen(999_999, 1);
    assert!(!workers.has_active_writers());

    // Concurrent toggle stress across all 4 slots.
    let start = Barrier::new(5);
    let finished_writers = AtomicUsize::new(0);
    thread::scope(|scope| {
        for _ in 0..4 {
            let (workers, visible, start, finished_writers) =
                (&workers, &visible, &start, &finished_writers);
            scope.spawn(move || {
                start.wait();
                for _ in 0..5_000 {
                    let (slot, _) = workers.pin_txn_snapshot(visible).unwrap();
                    workers.set_slot_writing_gen(slot, 1);
                    workers.set_slot_writing_gen(slot, 0);
                    workers.set_slot_writing_gen(slot, 1);
                    workers.release_txn_slot(slot);
                }
                finished_writers.fetch_add(1, Ordering::Release);
            });
        }
        let (workers, start, finished_writers) = (&workers, &start, &finished_writers);
        scope.spawn(move || {
            start.wait();
            let mut polls = 0usize;
            while finished_writers.load(Ordering::Acquire) < 4 {
                let _ = workers.has_active_writers();
                polls = polls.saturating_add(1);
                if polls.is_multiple_of(64) {
                    thread::yield_now();
                }
            }
        });
    });
    assert!(!workers.has_active_writers());
}

#[test]
fn epoch_guard_owned_drop_clears_writing_gen() {
    let workers = WorkerTable::new(4).unwrap();
    let visible = AtomicU64::new(1);
    assert!(!workers.has_active_writers());

    let slot_idx = {
        let mut guard = workers.enter_reclaim_epoch().unwrap();
        let idx = guard.slot_index();
        guard.set_writing_gen(1);
        assert!(workers.has_active_writers());
        assert_eq!(workers.gc_snapshot(&visible).active_writers, 1);
        idx
    };

    assert!(
        !workers.has_active_writers(),
        "dropping an owned EpochGuard must clear writing_gen before releasing the slot"
    );
    let gc = workers.gc_snapshot(&visible);
    assert_eq!(gc.active_writers, 0);
    assert_eq!(gc.active_workers, 0);
    assert_eq!(workers.slot(slot_idx).unwrap().writing_gen(), 0);

    // Re-acquiring a slot after owned EpochGuard drop sees a clean zero writing_gen.
    let reused = workers.enter_reclaim_epoch().unwrap();
    assert_eq!(reused.writing_gen(), 0);
    assert!(!workers.has_active_writers());
}
