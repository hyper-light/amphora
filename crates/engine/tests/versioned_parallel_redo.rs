//! W4-C2a behavioral suite for sparse prefix-safe parallel redo lanes
//! (`docs/design/engine.md §16.2`; `CP-T1.3`, `T-T1.3.1`, `T-T1.4.1`, `AC-T1.3.6`, `CLAUDE.md §1, §2`).

use amphora_engine::storage::versioned::{
    blink::{Comparator, Descender},
    disk::{Disk, File, Simulated},
    durable::Database,
    redo::{self, LaneId, Op, PreparedFrame, Redo},
};
use amphora_engine::{
    ConnectOpts, Database as SqlDatabase, LimboError, MemoryIO, Result, SqliteDialect, Value, IO,
};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread::ThreadId;

fn cmp() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
}

fn push_ops(redo: &Redo, lane: LaneId, ts: u64, ops: &[Op]) -> Result<()> {
    let op_count = u32::try_from(ops.len()).unwrap();
    let mut payload = Vec::new();
    for op in ops {
        redo::encode_op_into(&mut payload, op)?;
    }
    let frame = PreparedFrame::prepare_raw(&payload, op_count)?;
    let ready = redo.ready_framed(lane, ts, &frame, &payload)?;
    redo.push_framed(ready)
}

fn put_op(key: &[u8], value: &[u8]) -> Op {
    Op::Put {
        tree: 0,
        key: key.to_vec(),
        value: value.to_vec(),
    }
}

fn read_all_rows(db: &Database, tree: u64) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut d = Descender::new();
    let snap = db.snapshot().unwrap();
    let rows = db
        .scan(&mut d, &snap, tree, None, usize::MAX)
        .unwrap()
        .into_iter()
        .collect();
    db.close_snapshot(snap);
    rows
}

fn held_timestamps(disk: &dyn Disk, lane: usize, turn: usize) -> Vec<u64> {
    redo::read(disk)
        .unwrap()
        .into_iter()
        .find(|f| f.lane == lane && f.turn == turn)
        .map(|f| {
            let file = File::Redo { lane, turn };
            let len = usize::try_from(disk.len(file).unwrap()).unwrap();
            let mut buf = vec![0u8; len];
            let n = disk.read_at(file, 0, &mut buf).unwrap();
            buf.truncate(n);
            let (recs, _) = redo::decode_all(&buf).unwrap();
            assert_eq!(recs.is_empty(), f.is_empty());
            recs.into_iter().map(|r| r.ts).collect()
        })
        .unwrap_or_default()
}

/// Counting wrapper over `Simulated` tracking per-lane `write_sync` and `sync` calls.
struct LaneTrackingDisk {
    inner: Simulated,
    lane_syncs: Vec<AtomicU64>,
    total_syncs: AtomicU64,
}

impl LaneTrackingDisk {
    fn new(lanes: usize) -> Self {
        Self {
            inner: Simulated::new(11, lanes).unwrap(),
            lane_syncs: (0..lanes).map(|_| AtomicU64::new(0)).collect(),
            total_syncs: AtomicU64::new(0),
        }
    }

    fn lane_syncs(&self, lane: usize) -> u64 {
        self.lane_syncs[lane].load(Ordering::Acquire)
    }

    fn total_syncs(&self) -> u64 {
        self.total_syncs.load(Ordering::Acquire)
    }
}

impl Disk for LaneTrackingDisk {
    fn lanes(&self) -> usize {
        self.inner.lanes()
    }

    fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.inner.read_at(file, offset, buf)
    }

    fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.inner.write_at(file, offset, data)
    }

    fn sync(&self, file: File) -> Result<()> {
        if let File::Redo { lane, .. } = file {
            self.lane_syncs[lane].fetch_add(1, Ordering::AcqRel);
        }
        self.total_syncs.fetch_add(1, Ordering::AcqRel);
        self.inner.sync(file)
    }

    fn len(&self, file: File) -> Result<u64> {
        self.inner.len(file)
    }

    fn truncate(&self, file: File, len: u64) -> Result<()> {
        self.inner.truncate(file, len)
    }
}

/// Barrier-synchronized disk proving true concurrent `write_sync` across dirty lanes, with
/// optional fault injection on a chosen lane.
struct ParallelBarrierDisk {
    inner: Simulated,
    barrier: Barrier,
    fail_lane: Option<usize>,
    fail_armed: AtomicBool,
    sync_threads: Mutex<Vec<(usize, ThreadId)>>,
    lane_syncs: Vec<AtomicU64>,
    completed_calls: AtomicUsize,
}

impl ParallelBarrierDisk {
    fn new(lanes: usize, expected_parallel: usize, fail_lane: Option<usize>) -> Self {
        Self {
            inner: Simulated::new(19, lanes).unwrap(),
            barrier: Barrier::new(expected_parallel),
            fail_lane,
            fail_armed: AtomicBool::new(fail_lane.is_some()),
            sync_threads: Mutex::new(Vec::new()),
            lane_syncs: (0..lanes).map(|_| AtomicU64::new(0)).collect(),
            completed_calls: AtomicUsize::new(0),
        }
    }
}

impl Disk for ParallelBarrierDisk {
    fn lanes(&self) -> usize {
        self.inner.lanes()
    }

    fn read_at(&self, file: File, offset: u64, buf: &mut [u8]) -> Result<usize> {
        self.inner.read_at(file, offset, buf)
    }

    fn write_at(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        self.inner.write_at(file, offset, data)
    }

    fn sync(&self, file: File) -> Result<()> {
        self.inner.sync(file)
    }

    fn len(&self, file: File) -> Result<u64> {
        self.inner.len(file)
    }

    fn truncate(&self, file: File, len: u64) -> Result<()> {
        self.inner.truncate(file, len)
    }

    fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        if let File::Redo { lane, .. } = file {
            self.lane_syncs[lane].fetch_add(1, Ordering::AcqRel);
            self.sync_threads
                .lock()
                .unwrap()
                .push((lane, std::thread::current().id()));
            // All `expected_parallel` dirty lanes MUST reach this barrier concurrently.
            // Serial execution deadlocks immediately.
            self.barrier.wait();
            if self.fail_lane == Some(lane) && self.fail_armed.load(Ordering::Acquire) {
                self.completed_calls.fetch_add(1, Ordering::AcqRel);
                return Err(LimboError::InternalError(format!(
                    "injected I/O failure on lane {lane}"
                )));
            }
            let res = self.inner.write_sync(file, offset, data);
            self.completed_calls.fetch_add(1, Ordering::AcqRel);
            return res;
        }
        self.inner.write_sync(file, offset, data)
    }
}

/// Do: construct `Redo` and configure `routing_lanes`/`cut` with invalid boundary arguments.
/// Expect: typed `LimboError::InvalidArgument` refusals (`docs/design/engine.md §16.2`).
#[test]
fn w4_c2a_constructor_and_boundary_validation_reject_invalid_inputs() {
    assert!(matches!(
        Redo::new(vec![], 0, 0, 0),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        Redo::new(vec![[0, 0]], 2, 0, 0),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        Redo::new(vec![[0, 0]; 2], 0, 5, 4),
        Err(LimboError::InvalidArgument(_))
    ));

    let disk = LaneTrackingDisk::new(4);
    let redo = Redo::new(vec![[0, 0]; 4], 0, 3, 4).unwrap();
    assert_eq!(redo.lane_count(), 4);
    assert_eq!(redo.routing_lanes(), 4);
    assert_eq!(redo.checkpoint_durable(), 3);
    assert_eq!(redo.durable(), 4);

    assert!(matches!(
        redo.set_routing_lanes(0),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        redo.set_routing_lanes(5),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        redo.cut(&disk, 2, 4),
        Err(LimboError::InvalidArgument(_))
    ));
}

/// Do: on an 8-lane `Redo`, push commits only to lane 0, sync lane 0, then push future commits on
/// lanes 1 and 2 and sync an older timestamp on lane 0.
/// Expect: clean lanes perform 0 disk syncs across all three skip rules (`durable >= ts`,
/// `last_pushed_ts <= durable`, `dirty_since_ts > ts`), and `Redo::durable()` is exact at each step.
#[test]
fn w4_c2a_clean_lanes_skip_with_zero_io_and_exact_durable_prefix() {
    let disk = LaneTrackingDisk::new(8);
    let redo = Redo::new(vec![[0, 0]; 8], 0, 0, 0).unwrap();
    let lanes: Vec<LaneId> = (0..8).map(|_| redo.lane()).collect();

    for ts in 1..=5 {
        push_ops(&redo, lanes[0], ts, &[put_op(&[ts as u8], b"v")]).unwrap();
    }
    assert_eq!(redo.durable(), 0);

    // Only lane 0 is dirty: lanes 1..7 skip cleanly with 0 I/O.
    redo.sync(&disk, lanes[0], 5).unwrap();
    assert_eq!(redo.durable(), 5);
    assert_eq!(disk.lane_syncs(0), 1);
    for l in 1..8 {
        assert_eq!(disk.lane_syncs(l), 0, "untouched lane {l} must not flush");
    }
    assert_eq!(redo.counters().flushes, 1);
    assert_eq!(redo.counters().records, 5);

    // Repeated sync / sync_all through 5 perform 0 additional disk I/O.
    redo.sync(&disk, lanes[0], 5).unwrap();
    redo.sync_all(&disk, 5).unwrap();
    assert_eq!(disk.total_syncs(), 1);

    // Push ts=6 on lane 0, ts=7 on lane 1, ts=8 on lane 2.
    push_ops(&redo, lanes[0], 6, &[put_op(b"k6", b"v6")]).unwrap();
    push_ops(&redo, lanes[1], 7, &[put_op(b"k7", b"v7")]).unwrap();
    push_ops(&redo, lanes[2], 8, &[put_op(b"k8", b"v8")]).unwrap();
    assert_eq!(redo.durable(), 5);

    // Sync ts=6 on lane 0: lane 1 (dirty_since_ts=7 > 6) and lane 2 (dirty_since_ts=8 > 6) skip!
    redo.sync(&disk, lanes[0], 6).unwrap();
    assert_eq!(redo.durable(), 6);
    assert_eq!(disk.lane_syncs(0), 2);
    assert_eq!(disk.lane_syncs(1), 0);
    assert_eq!(disk.lane_syncs(2), 0);

    // Sync ts=7 on lane 1: lane 0 already durable through >= 7 and clean, lane 2 dirty_since_ts=8 > 7.
    redo.sync(&disk, lanes[1], 7).unwrap();
    assert_eq!(redo.durable(), 7);
    assert_eq!(disk.lane_syncs(0), 2);
    assert_eq!(disk.lane_syncs(1), 1);
    assert_eq!(disk.lane_syncs(2), 0);

    // Sync ts=8 on lane 2: only lane 2 flushes; lanes 3..7 still untouched (0 syncs).
    redo.sync(&disk, lanes[2], 8).unwrap();
    assert_eq!(redo.durable(), 8);
    assert_eq!(disk.lane_syncs(2), 1);
    for l in 3..8 {
        assert_eq!(disk.lane_syncs(l), 0);
    }
}

/// Do: dirty 3 of 6 lanes behind a `Barrier::new(3)` inside `Disk::write_sync` and call
/// `Redo::sync` (and again via `Redo::sync_all`).
/// Expect: all 3 dirty lanes flush strictly in parallel (caller flushes `own_lane` inline), clean
/// lanes perform 0 syncs, and `Redo::durable()` advances to `ts` once all 3 join.
#[test]
fn w4_c2a_parallel_dirty_lane_flush_runs_concurrently_and_joins_all() {
    let disk = ParallelBarrierDisk::new(6, 3, None);
    let redo = Redo::new(vec![[0, 0]; 6], 0, 0, 0).unwrap();
    let lanes: Vec<LaneId> = (0..6).map(|_| redo.lane()).collect();

    push_ops(&redo, lanes[0], 1, &[put_op(b"a", b"1")]).unwrap();
    push_ops(&redo, lanes[1], 2, &[put_op(b"b", b"2")]).unwrap();
    push_ops(&redo, lanes[2], 3, &[put_op(b"c", b"3")]).unwrap();

    let caller_tid = std::thread::current().id();
    redo.sync(&disk, lanes[1], 3).unwrap();
    assert_eq!(redo.durable(), 3);
    assert_eq!(disk.completed_calls.load(Ordering::Acquire), 3);

    // Verify own_lane (lane 1) ran on caller's thread and lanes 0, 2 ran on distinct helper threads.
    let recorded = disk.sync_threads.lock().unwrap().clone();
    assert_eq!(recorded.len(), 3);
    let own_entry = recorded.iter().find(|(l, _)| *l == 1).unwrap();
    assert_eq!(
        own_entry.1, caller_tid,
        "own_lane must flush inline on caller thread"
    );
    for &(lane, tid) in &recorded {
        if lane != 1 {
            assert_ne!(
                tid, caller_tid,
                "other dirty lane {lane} must flush on scoped worker thread"
            );
        }
    }
    for l in 3..6 {
        assert_eq!(
            disk.lane_syncs[l].load(Ordering::Acquire),
            0,
            "clean lane {l} must not flush"
        );
    }

    // Verify `sync_all` also flushes 3 dirty lanes in parallel via `Barrier::new(3)`.
    disk.sync_threads.lock().unwrap().clear();
    push_ops(&redo, lanes[3], 4, &[put_op(b"d", b"4")]).unwrap();
    push_ops(&redo, lanes[4], 5, &[put_op(b"e", b"5")]).unwrap();
    push_ops(&redo, lanes[5], 6, &[put_op(b"f", b"6")]).unwrap();
    redo.sync_all(&disk, 6).unwrap();
    assert_eq!(redo.durable(), 6);
    assert_eq!(disk.completed_calls.load(Ordering::Acquire), 6);
    assert_eq!(disk.sync_threads.lock().unwrap().len(), 3);
}

/// Do: fail `write_sync` on one of 3 parallel dirty lanes (once on the oldest commit's lane, and
/// once on the newest commit's lane).
/// Expect: `Redo::sync` joins all parallel flush threads, poisons the log, returns the I/O error,
/// refuses subsequent appends/syncs, and never advances `Redo::durable()` past the failed commit.
#[test]
fn w4_c2a_parallel_flush_failure_poisons_log_and_never_acknowledges_gap() {
    // Case 1: oldest commit (ts=1 on lane 0) fails while lanes 1 and 2 succeed.
    {
        let disk = ParallelBarrierDisk::new(4, 3, Some(0));
        let redo = Redo::new(vec![[0, 0]; 4], 0, 0, 0).unwrap();
        let lanes: Vec<LaneId> = (0..4).map(|_| redo.lane()).collect();
        push_ops(&redo, lanes[0], 1, &[put_op(b"k1", b"v1")]).unwrap();
        push_ops(&redo, lanes[1], 2, &[put_op(b"k2", b"v2")]).unwrap();
        push_ops(&redo, lanes[2], 3, &[put_op(b"k3", b"v3")]).unwrap();

        let err = redo.sync(&disk, lanes[2], 3);
        assert!(matches!(err, Err(LimboError::InternalError(_))));
        assert_eq!(
            disk.completed_calls.load(Ordering::Acquire),
            3,
            "all parallel flush threads must join before returning"
        );
        assert!(redo.usable().is_err(), "failed lane flush must poison redo");
        assert_eq!(
            redo.durable(),
            0,
            "durable() must never pass failed commit ts=1"
        );
        assert!(push_ops(&redo, lanes[0], 4, &[put_op(b"k4", b"v4")]).is_err());
        assert!(redo.sync(&disk, lanes[1], 2).is_err());
    }

    // Case 2: newest commit (ts=3 on lane 2) fails while lanes 0 (ts=1) and 1 (ts=2) succeed.
    {
        let disk = ParallelBarrierDisk::new(4, 3, Some(2));
        let redo = Redo::new(vec![[0, 0]; 4], 0, 0, 0).unwrap();
        let lanes: Vec<LaneId> = (0..4).map(|_| redo.lane()).collect();
        push_ops(&redo, lanes[0], 1, &[put_op(b"k1", b"v1")]).unwrap();
        push_ops(&redo, lanes[1], 2, &[put_op(b"k2", b"v2")]).unwrap();
        push_ops(&redo, lanes[2], 3, &[put_op(b"k3", b"v3")]).unwrap();

        let err = redo.sync(&disk, lanes[0], 3);
        assert!(matches!(err, Err(LimboError::InternalError(_))));
        assert_eq!(disk.completed_calls.load(Ordering::Acquire), 3);
        assert!(redo.usable().is_err());
        assert!(
            redo.durable() < 3,
            "durable() ({}) must remain strictly below failed ts=3",
            redo.durable()
        );
    }
}

/// Do: simulate refused-and-retried checkpoints and mixed-turn pending buffers where
/// `first_ts <= covered < last_ts` (`docs/design/engine.md §16.2` lines 815-832).
/// Expect: `Redo::cut` walks `MAGIC_V2` headers when needed, clears `dirty_since_ts` to `u64::MAX`
/// when fully covered or to exact next undurable `ts` when partially covered, skips covered syncs
/// with 0 I/O, and reports exact `Redo::durable()` and `Redo::checkpoint_durable()`.
#[test]
fn w4_c2a_refused_retried_checkpoint_and_mixed_turn_earliest_undurable() {
    // Scenario A (`engine.md:832` exact scenario):
    // Turn 0 has commit 1, checkpoint 1 switches 0 -> 1 and refuses, commit 2 lands in turn 1
    // (unsynced: pending = [[], [2]] after flush of 1), retry checkpoint 2 covers 2 and cuts turn 0.
    {
        let disk = LaneTrackingDisk::new(3);
        let redo = Redo::new(vec![[0, 0]; 3], 0, 0, 0).unwrap();
        let l0 = redo.lane();

        push_ops(&redo, l0, 1, &[put_op(b"a", b"1")]).unwrap();
        redo.sync(&disk, l0, 1).unwrap();
        assert_eq!(disk.lane_syncs(0), 1);

        // Checkpoint 1 switches 0 -> 1 and is refused before cut.
        assert_eq!(redo.switch(1).unwrap(), 0);
        // Commit 2 lands in turn 1 without being flushed yet (`pending = [[], [2]]`).
        push_ops(&redo, l0, 2, &[put_op(b"b", b"2")]).unwrap();
        assert_eq!(redo.durable(), 1);

        // Retry checkpoint 2 sees held(0) > 0, returns 0 without switching turn, and cuts turn 0
        // covering ts = 2.
        assert_eq!(redo.switch(2).unwrap(), 0);
        let syncs_before_cut = disk.total_syncs();
        redo.cut(&disk, 0, 2).unwrap();
        assert_eq!(redo.checkpoint_durable(), 2);
        assert_eq!(redo.durable(), 2);

        // `sync(2)` must skip cleanly with ZERO disk syncs!
        let syncs_after_cut = disk.total_syncs();
        assert_eq!(
            syncs_after_cut, syncs_before_cut,
            "cut(0, 2) takes no barrier"
        );
        redo.sync(&disk, l0, 2).unwrap();
        assert_eq!(
            disk.total_syncs(),
            syncs_after_cut,
            "sync(2) after cut(0, 2) must skip with 0 I/O"
        );

        // Subsequent commit ts = 3 on turn 1 resets first_ts cleanly from 0 -> 3.
        push_ops(&redo, l0, 3, &[put_op(b"c", b"3")]).unwrap();
        assert_eq!(redo.durable(), 2);
        redo.sync(&disk, l0, 3).unwrap();
        assert_eq!(redo.durable(), 3);
        assert_eq!(held_timestamps(&disk, 0, 1), vec![2, 3]);
    }

    // Scenario B (mixed-turn `first_ts <= covered < last_ts` header walk):
    // Turn 1 holds [2, 3, 4] with different payload sizes; cut(0, 2) walks headers -> dirty_since_ts=3;
    // cut(0, 3) walks again -> dirty_since_ts=4; sync(3) skips with 0 I/O; sync(4) flushes lane 0 only.
    {
        let disk = LaneTrackingDisk::new(2);
        let redo = Redo::new(vec![[0, 0]; 2], 0, 0, 0).unwrap();
        let l0 = redo.lane();
        let l1 = redo.lane();

        push_ops(&redo, l0, 1, &[put_op(b"k1", b"1")]).unwrap();
        assert_eq!(redo.switch(1).unwrap(), 0);
        push_ops(&redo, l0, 2, &[put_op(b"k2", &[b'x'; 17])]).unwrap();
        push_ops(&redo, l0, 3, &[put_op(b"k3", &[b'y'; 129])]).unwrap();
        push_ops(&redo, l0, 4, &[put_op(b"k4", &[b'z'; 5])]).unwrap();
        push_ops(&redo, l1, 5, &[put_op(b"k5", b"5")]).unwrap();
        assert_eq!(redo.durable(), 0);

        redo.cut(&disk, 0, 2).unwrap();
        assert_eq!(redo.checkpoint_durable(), 2);
        assert_eq!(redo.durable(), 2);

        let syncs_after_cut2 = disk.total_syncs();
        redo.sync(&disk, l0, 2).unwrap();
        assert_eq!(
            disk.total_syncs(),
            syncs_after_cut2,
            "sync(2) must skip when earliest undurable is 3"
        );

        // Cover ts = 3 too (mixed turn now advances first_ts from 3 -> 4).
        redo.cut(&disk, 0, 3).unwrap();
        assert_eq!(redo.checkpoint_durable(), 3);
        assert_eq!(redo.durable(), 3);

        let syncs_after_cut3 = disk.total_syncs();
        redo.sync(&disk, l0, 3).unwrap();
        assert_eq!(
            disk.total_syncs(),
            syncs_after_cut3,
            "sync(3) must skip when earliest undurable is 4"
        );

        // Sync ts = 4 flushes lane 0 only (lane 1 holds ts = 5 > 4 -> skipped!).
        let l1_before = disk.lane_syncs(1);
        redo.sync(&disk, l0, 4).unwrap();
        assert_eq!(redo.durable(), 4);
        assert_eq!(
            disk.lane_syncs(1),
            l1_before,
            "lane 1 holding ts=5 > 4 must skip"
        );

        // Sync ts = 5 flushes lane 1 and advances durable() to 5.
        redo.sync(&disk, l1, 5).unwrap();
        assert_eq!(redo.durable(), 5);
    }
}

/// Do: recover a `Database` with checkpoint `stamp.ts = 3` and synced redo through
/// `replay.newest = 4`, commit non-durably, sync, checkpoint, and reopen after a power cut.
/// Expect: reopened `checkpoint_durable() == 3` and `durable() == 4`; non-durable commit 5 keeps
/// `durable() == 4` until synced; subsequent checkpoint advances both watermarks to 5 and survives
/// power-cut reopen identically (`docs/design/engine.md §16.2`).
#[test]
fn w4_c2a_database_recovery_watermarks_and_checkpoint_advance() {
    let disk = Arc::new(Simulated::new(23, 4).unwrap());
    let mut d = Descender::new();
    {
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        let lane = db.lane();
        for i in 1u8..=3 {
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, &[i], &[i; 8]).unwrap();
            assert_eq!(db.commit(tx, &mut d, lane, true).unwrap(), u64::from(i));
        }
        assert_eq!(db.checkpoint().unwrap(), 3);
        assert_eq!(db.checkpoint_durable(), 3);
        assert_eq!(db.durable(), 3);

        // Commit 4 is durable in redo only (no checkpoint after it).
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, &[4], &[4; 8]).unwrap();
        assert_eq!(db.commit(tx, &mut d, lane, true).unwrap(), 4);
        assert_eq!(db.checkpoint_durable(), 3);
        assert_eq!(db.durable(), 4);
    }

    // Reopen: `stamp.ts = 3`, `replay.newest = 4`.
    {
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        assert_eq!(
            db.checkpoint_durable(),
            3,
            "checkpoint_durable must reflect File::Data stamp.ts (3), not replay.newest (4)"
        );
        assert_eq!(
            db.durable(),
            4,
            "durable() must report combined synced prefix (4)"
        );

        // Non-durable commit 5 must NOT regress durable() to 3 or prematurely advance it to 5.
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, &[5], &[5; 8]).unwrap();
        let (ts, _) = db.commit_routed(tx, &mut d, false).unwrap();
        assert_eq!(ts, 5);
        assert_eq!(db.durable(), 4);
        assert_eq!(db.checkpoint_durable(), 3);

        assert_eq!(db.sync().unwrap(), 5);
        assert_eq!(db.durable(), 5);
        assert_eq!(db.checkpoint_durable(), 3);

        assert_eq!(db.checkpoint().unwrap(), 5);
        assert_eq!(db.checkpoint_durable(), 5);
        assert_eq!(db.durable(), 5);
    }

    disk.power_cut().unwrap();
    let reopened = Database::open(disk, 64, 1, cmp).unwrap();
    let rows = read_all_rows(&reopened, 0);
    for i in 1u8..=5 {
        assert_eq!(rows.get(&vec![i]), Some(&vec![i; 8]));
    }
    assert_eq!(reopened.checkpoint_durable(), 5);
    assert_eq!(reopened.durable(), 5);
}

/// Do: route commits via `commit_routed` across `routing_lanes` = 1..=4 (including 2 concurrent
/// writers on sparse thread slots) and also issue explicit fixed-lane `Database::commit` calls.
/// Expect: routed commits stripe strictly by `ts % routing_lanes` with zero skew and zero leaks
/// outside `0..routing_lanes`, while explicit fixed-lane commits keep exact lane determinism.
#[test]
fn w4_c2a_balanced_timestamp_routing_and_fixed_lane_determinism() {
    // Part 1: 2 concurrent writers on a 4-lane DB with `routing_lanes = 2` stripe evenly across
    // lanes 0 and 1 (never collapsing onto lane 0 and never touching lanes 2..3).
    {
        let disk = Arc::new(LaneTrackingDisk::new(4));
        let db = Arc::new(Database::open(disk.clone(), 128, 1, cmp).unwrap());
        assert_eq!(db.lane_count(), 4);
        assert_eq!(db.routing_lanes(), 4);
        db.set_routing_lanes(2).unwrap();
        assert_eq!(db.routing_lanes(), 2);

        let start = Arc::new(Barrier::new(2));
        let observed = Arc::new(Mutex::new(Vec::<(u64, usize)>::new()));
        let mut handles = Vec::new();
        for writer in 0..2u8 {
            let (db, start, observed) = (db.clone(), start.clone(), observed.clone());
            handles.push(std::thread::spawn(move || {
                let mut d = Descender::new();
                start.wait();
                for i in 0..20u8 {
                    let mut tx = db.begin().unwrap();
                    db.put(&mut d, &mut tx, 0, &[writer, i], &[writer, i])
                        .unwrap();
                    let (ts, lane) = db.commit_routed(tx, &mut d, true).unwrap();
                    assert_eq!(
                        lane.index(),
                        usize::try_from(ts % 2).unwrap(),
                        "routed lane must equal ts % routing_lanes"
                    );
                    observed.lock().unwrap().push((ts, lane.index()));
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let obs = observed.lock().unwrap();
        assert_eq!(obs.len(), 40);
        let on_lane0 = obs.iter().filter(|(_, l)| *l == 0).count();
        let on_lane1 = obs.iter().filter(|(_, l)| *l == 1).count();
        assert_eq!(on_lane0, 20, "exact 50/50 stripe onto lane 0");
        assert_eq!(on_lane1, 20, "exact 50/50 stripe onto lane 1");
        assert_eq!(disk.lane_syncs(2), 0, "inactive lane 2 must stay untouched");
        assert_eq!(disk.lane_syncs(3), 0, "inactive lane 3 must stay untouched");
        assert!(held_timestamps(&*disk, 2, 0).is_empty());
        assert!(held_timestamps(&*disk, 3, 0).is_empty());
    }

    // Part 2: routing_lanes = 1 collapses all routed commits onto lane 0; explicit fixed-lane
    // commits stay strictly on their chosen lane even when routing_lanes == 4.
    {
        let disk = Arc::new(LaneTrackingDisk::new(4));
        let db = Database::open(disk.clone(), 128, 1, cmp).unwrap();
        let mut d = Descender::new();

        db.set_routing_lanes(1).unwrap();
        for i in 0..6u8 {
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, &[0, i], b"r1").unwrap();
            let (_, lane) = db.commit_routed(tx, &mut d, true).unwrap();
            assert_eq!(lane.index(), 0);
        }
        for l in 1..4 {
            assert_eq!(disk.lane_syncs(l), 0);
        }

        // Fixed-lane determinism: pick lane 2 explicitly while routing_lanes == 4.
        db.set_routing_lanes(4).unwrap();
        let _l0 = db.lane();
        let _l1 = db.lane();
        let fixed_l2 = db.lane();
        assert_eq!(fixed_l2.index(), 2);
        let l0_syncs_before = disk.lane_syncs(0);
        for i in 0..5u8 {
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, &[2, i], b"fixed").unwrap();
            db.commit(tx, &mut d, fixed_l2, true).unwrap();
        }
        assert_eq!(
            disk.lane_syncs(0),
            l0_syncs_before,
            "fixed-lane commits on lane 2 must not flush clean lane 0"
        );
        assert_eq!(disk.lane_syncs(1), 0);
        assert_eq!(disk.lane_syncs(3), 0);
        assert_eq!(disk.lane_syncs(2), 5);
        assert_eq!(held_timestamps(&*disk, 2, 0).len(), 5);
    }
}

/// Do: exercise the SQL versioned storage path (`Switch::end` -> `commit_with_routed`) with both
/// single-writer and concurrent multi-writer SQL connections.
/// Expect: single-writer commits flush cleanly and multi-writer SQL commits all persist accurately.
#[test]
fn w4_c2a_sql_versioned_switch_uses_routed_parallel_redo() {
    let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
    let db = SqlDatabase::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
    let setup = db
        .connect(ConnectOpts::new().with_versioned_storage())
        .unwrap();
    setup
        .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, w INTEGER, v INTEGER)")
        .unwrap();

    // Single-writer sanity check.
    for i in 1..=10 {
        setup
            .execute(format!("INSERT INTO items VALUES ({i}, 0, {})", i * 10))
            .unwrap();
    }

    // 4 concurrent SQL writers inserting disjoint primary keys (retrying OCC SerializationFailure
    // on shared-leaf key-range validation as standard serializable SQL clients do).
    let barrier = Arc::new(Barrier::new(4));
    let mut handles = Vec::new();
    for w in 1..=4i64 {
        let (db, barrier) = (db.clone(), barrier.clone());
        handles.push(std::thread::spawn(move || {
            let conn = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            barrier.wait();
            for j in 1..=25i64 {
                let id = w * 1000 + j;
                let sql = format!("INSERT INTO items VALUES ({id}, {w}, {j})");
                loop {
                    match conn.execute(&sql) {
                        Ok(()) => break,
                        Err(LimboError::SerializationFailure | LimboError::WriteWriteConflict) => {
                            if !conn.get_auto_commit() {
                                conn.execute("ROLLBACK").unwrap();
                            }
                        }
                        Err(e) => panic!("unexpected SQL error for writer {w} step {j}: {e:?}"),
                    }
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let mut stmt = setup.prepare("SELECT count(*), sum(v) FROM items").unwrap();
    let rows = stmt.run_collect_rows().unwrap();
    let expected_sum = (1..=10i64).map(|i| i * 10).sum::<i64>() + 4 * (1..=25i64).sum::<i64>();
    assert_eq!(
        rows,
        vec![vec![Value::from_i64(110), Value::from_i64(expected_sum)]]
    );
}

/// Do: verify the 2-lane prefix power-cut falsifier (`engine.md:880`) and run 8 concurrent writers
/// across 4 and 8 lanes with interleaved checkpoints followed by simulated power-cut reopen
/// (`T-T1.3.1`, `T-T1.4.1`, `AC-T1.3.6`).
/// Expect: ts=101 on lane 1 is never acknowledged before ts=100 on lane 0 is durable, every
/// acknowledged commit survives power-cut reopen with zero gaps and zero lost writes.
#[test]
fn w4_c2a_prefix_power_cut_and_eight_writer_concurrent_stress() {
    // Falsifier check: 2-lane unsynced commit ts=1 on lane 0 + durable commit ts=2 on lane 1.
    // Acknowledging ts=2 MUST flush lane 0 too so power-cut recovery keeps BOTH {1, 2}.
    {
        let disk = Arc::new(Simulated::new(37, 2).unwrap());
        let db = Database::open(disk.clone(), 64, 1, cmp).unwrap();
        let mut d = Descender::new();
        let l0 = db.lane();
        let l1 = db.lane();

        let mut tx1 = db.begin().unwrap();
        db.put(&mut d, &mut tx1, 0, b"first", b"100").unwrap();
        assert_eq!(db.commit(tx1, &mut d, l0, false).unwrap(), 1);
        assert_eq!(db.durable(), 0);

        let mut tx2 = db.begin().unwrap();
        db.put(&mut d, &mut tx2, 0, b"second", b"101").unwrap();
        assert_eq!(db.commit(tx2, &mut d, l1, true).unwrap(), 2);
        assert_eq!(db.durable(), 2);

        drop(db);
        disk.power_cut().unwrap();
        let reopened = Database::open(disk, 64, 1, cmp).unwrap();
        let rows = read_all_rows(&reopened, 0);
        assert_eq!(rows.get(b"first".as_slice()), Some(&b"100".to_vec()));
        assert_eq!(rows.get(b"second".as_slice()), Some(&b"101".to_vec()));
        assert_eq!(reopened.durable(), 2);
    }

    // 8 concurrent writers across 4 lanes and 8 lanes with interleaved checkpoints + power-cut reopen.
    for lanes in [4usize, 8usize] {
        let disk = Arc::new(Simulated::new(100 + lanes as u64, lanes).unwrap());
        let db = Arc::new(Database::open(disk.clone(), 256, 1, cmp).unwrap());
        let acked = Arc::new(Mutex::new(BTreeMap::<Vec<u8>, Vec<u8>>::new()));
        let done_writers = Arc::new(AtomicUsize::new(0));
        let start = Arc::new(Barrier::new(9));

        let mut handles = Vec::new();
        for writer in 0..8u8 {
            let (db, acked, done_writers, start) = (
                db.clone(),
                acked.clone(),
                done_writers.clone(),
                start.clone(),
            );
            handles.push(std::thread::spawn(move || {
                let mut d = Descender::new();
                start.wait();
                for step in 0..30u8 {
                    let key = vec![writer, step];
                    let val = vec![writer.wrapping_add(1), step, lanes as u8];
                    let mut tx = db.begin().unwrap();
                    db.put(&mut d, &mut tx, 0, &key, &val).unwrap();
                    let (ts, _) = db.commit_routed(tx, &mut d, true).unwrap();
                    assert!(
                        db.durable() >= ts,
                        "durable() ({}) must cover acknowledged ts ({ts})",
                        db.durable()
                    );
                    acked.lock().unwrap().insert(key, val);
                }
                done_writers.fetch_add(1, Ordering::Release);
            }));
        }

        // Concurrent checkpointer interleaved with all 8 writers.
        let ck_db = db.clone();
        let ck_done = done_writers.clone();
        let ck_start = start.clone();
        let ck_handle = std::thread::spawn(move || {
            let mut checkpoints = 0u64;
            ck_start.wait();
            while ck_done.load(Ordering::Acquire) < 8 {
                ck_db.checkpoint().unwrap();
                checkpoints += 1;
                std::thread::yield_now();
            }
            checkpoints
        });

        for h in handles {
            h.join().unwrap();
        }
        let checkpoints = ck_handle.join().unwrap();
        assert!(
            checkpoints >= 1,
            "interleaved checkpointer must run at least once"
        );
        let expected_durable = db.durable();
        assert_eq!(expected_durable, 8 * 30);

        // Simulate abrupt power cut and reopen from durable disk state only.
        drop(db);
        disk.power_cut().unwrap();
        let reopened = Database::open(disk, 256, 1, cmp).unwrap();
        assert_eq!(reopened.durable(), expected_durable);
        let got = read_all_rows(&reopened, 0);
        let expected = acked.lock().unwrap().clone();
        assert_eq!(
            got, expected,
            "every acknowledged commit across {lanes} lanes must survive power-cut reopen"
        );
    }
}

/// Do: open a fresh 8-lane `Redo` log, run idle read/flush/switch/cut operations, write to one
/// lane, then race 16 threads on a `Barrier` into a previously uninitialized lane and replay from
/// disk; also run a 16-writer cold-open `Database` power-cut reopen (`BUG-CP25-3a`, `T-T1.3.1`).
/// Expect: zero stripe arrays allocated at open or during idle flush/cut/switch, only written
/// lanes allocate stripes, concurrent first-write initialization loses zero commits and passes
/// exact checksum/prefix replay and power-cut recovery.
#[test]
fn cp25_3a_redo_lazy_stripes_zero_idle_allocation_and_concurrent_first_write_race() {
    // Part A: zero eager allocation on idle lanes across open, durable, logged, sync, switch, cut.
    {
        let disk = Simulated::new(41, 8).unwrap();
        let redo = Redo::new(vec![[0, 0]; 8], 0, 0, 0).unwrap();
        assert_eq!(
            redo.allocated_stripe_lanes(),
            0,
            "fresh Redo must allocate zero stripe arrays before the first write"
        );
        assert_eq!(redo.durable(), 0);
        assert_eq!(redo.logged(), 0);
        redo.sync_all(&disk, 0).unwrap();
        let switched = redo.switch(0).unwrap();
        redo.cut(&disk, switched, 0).unwrap();
        assert_eq!(
            redo.allocated_stripe_lanes(),
            0,
            "idle durable/logged/sync/switch/cut must not allocate lane stripes"
        );

        let lanes: Vec<LaneId> = (0..8).map(|_| redo.lane()).collect();
        push_ops(&redo, lanes[3], 1, &[put_op(b"solo", b"v1")]).unwrap();
        assert_eq!(
            redo.allocated_stripe_lanes(),
            1,
            "writing lane 3 must initialize only lane 3"
        );
        redo.sync(&disk, lanes[3], 1).unwrap();
        assert_eq!(redo.durable(), 1);
        assert_eq!(
            redo.allocated_stripe_lanes(),
            1,
            "flushing lane 3 must leave all other 7 idle lanes unallocated"
        );
    }

    // Part B: 16 threads racing on first write to the exact same previously uninitialized lane.
    {
        const THREADS: usize = 16;
        let disk = Arc::new(Simulated::new(43, 8).unwrap());
        let redo = Arc::new(Redo::new(vec![[0, 0]; 8], 0, 0, 0).unwrap());
        assert_eq!(redo.allocated_stripe_lanes(), 0);

        let barrier = Arc::new(Barrier::new(THREADS));
        let lanes: Vec<LaneId> = (0..8).map(|_| redo.lane()).collect();
        let target_lane = lanes[4];
        let handles: Vec<_> = (0..THREADS)
            .map(|i| {
                let redo = redo.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let ts = u64::try_from(i + 1).unwrap();
                    let key = format!("race-k-{i:02}").into_bytes();
                    let val = format!("race-v-{i:02}").into_bytes();
                    barrier.wait();
                    push_ops(&redo, target_lane, ts, &[put_op(&key, &val)]).unwrap();
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(
            redo.allocated_stripe_lanes(),
            1,
            "16 concurrent first writers to lane 4 must initialize only lane 4"
        );
        redo.sync_all(&*disk, u64::try_from(THREADS).unwrap())
            .unwrap();
        assert_eq!(redo.durable(), u64::try_from(THREADS).unwrap());
        assert_eq!(redo.allocated_stripe_lanes(), 1);

        let replay = redo::merge(redo::read(&*disk).unwrap(), 8, 0).unwrap();
        assert_eq!(replay.newest, u64::try_from(THREADS).unwrap());
        let got_ts: Vec<u64> = replay.records.iter().map(|r| r.ts).collect();
        let want_ts: Vec<u64> = (1..=u64::try_from(THREADS).unwrap()).collect();
        assert_eq!(got_ts, want_ts);
        assert_eq!(held_timestamps(&*disk, 4, 0), want_ts);
        for other in (0..8).filter(|&l| l != 4) {
            assert!(
                held_timestamps(&*disk, other, 0).is_empty(),
                "untouched lane {other} must hold zero records"
            );
        }
    }

    // Part C: 16 concurrent writers racing on a cold-open 8-lane Database + power-cut reopen.
    {
        const THREADS: usize = 16;
        const ROWS_PER_THREAD: usize = 16;
        let disk = Arc::new(Simulated::new(47, 8).unwrap());
        let db = Arc::new(Database::open(disk.clone(), 256, 1, cmp).unwrap());
        let barrier = Arc::new(Barrier::new(THREADS));
        let acked = Arc::new(Mutex::new(BTreeMap::<Vec<u8>, Vec<u8>>::new()));
        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                let db = db.clone();
                let barrier = barrier.clone();
                let acked = acked.clone();
                std::thread::spawn(move || {
                    let mut d = Descender::new();
                    barrier.wait();
                    for r in 0..ROWS_PER_THREAD {
                        let key = format!("db-t{t:02}-r{r:02}").into_bytes();
                        let val = format!("val-{t:02}-{r:02}").into_bytes();
                        let mut tx = db.begin().unwrap();
                        db.put(&mut d, &mut tx, 0, &key, &val).unwrap();
                        let (ts, _) = db.commit_routed(tx, &mut d, true).unwrap();
                        assert!(db.durable() >= ts);
                        acked.lock().unwrap().insert(key, val);
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let expected_total = u64::try_from(THREADS * ROWS_PER_THREAD).unwrap();
        assert_eq!(db.durable(), expected_total);
        drop(db);
        disk.power_cut().unwrap();
        let reopened = Database::open(disk, 256, 1, cmp).unwrap();
        assert_eq!(reopened.durable(), expected_total);
        assert_eq!(read_all_rows(&reopened, 0), *acked.lock().unwrap());
    }
}
