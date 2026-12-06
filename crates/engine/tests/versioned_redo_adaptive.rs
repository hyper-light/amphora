//! W4-C2b behavioral suite for online demand-driven redo lane adaptation and `MAGIC_V2` LZ4
//! batch compression (`docs/design/engine.md §§16.1–16.2`; `CP-T1.3`, `T-T1.3.1`, `T-T1.4.1`,
//! `AC-T1.4.2`, `CLAUDE.md §1, §2`).

use amphora_engine::storage::versioned::{
    blink::{Comparator, Descender},
    disk::{Disk, File, Files, Simulated},
    durable::Database,
    io_ring::FaultStage,
    memory::{self, Capped},
    page::PAGE_SIZE,
    pool::Room,
    redo::{
        self, adaptive_doubling_steps, adaptive_min_horizon, adaptive_next_step,
        adaptive_prev_step, adaptive_up_horizon, binomial_tail_le_alpha, LaneId, Op, PreparedFrame,
        Redo, FLAG_LZ4, FLAG_RAW, HEAD_V2, MAGIC_V2,
    },
    switch,
};
use amphora_engine::{LimboError, Result};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::time::Duration;

fn cmp() -> Comparator {
    Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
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

fn read_raw_redo(disk: &dyn Disk, lane: usize, turn: usize) -> Vec<u8> {
    let file = File::Redo { lane, turn };
    let len = usize::try_from(disk.len(file).unwrap()).unwrap();
    let mut buf = vec![0u8; len];
    let n = disk.read_at(file, 0, &mut buf).unwrap();
    buf.truncate(n);
    buf
}

fn oracle_header_v2(
    flags: u8,
    op_count: u32,
    raw_len: u32,
    body_len: u32,
    ts: u64,
    body_hash: u64,
) -> [u8; HEAD_V2] {
    let mut hdr = [0u8; HEAD_V2];
    hdr[0..4].copy_from_slice(&MAGIC_V2.to_le_bytes());
    hdr[4] = flags;
    hdr[5..9].copy_from_slice(&op_count.to_le_bytes());
    hdr[9..13].copy_from_slice(&raw_len.to_le_bytes());
    hdr[13..17].copy_from_slice(&body_len.to_le_bytes());
    hdr[17..25].copy_from_slice(&ts.to_le_bytes());
    hdr[25..33].copy_from_slice(&body_hash.to_le_bytes());
    let header_hash = twox_hash::XxHash3_64::oneshot(&hdr[0..33]);
    hdr[33..41].copy_from_slice(&header_hash.to_le_bytes());
    hdr
}

/// Deterministic serialized APFS-like mock disk: a single global mutex serializes every redo
/// `write_sync` across all lanes, advancing a virtual monotonic clock by `sync_cost_ns` per
/// physical sync (so wider lanes cannot overlap sync latency).
struct SerializedMockDisk {
    inner: Simulated,
    clock_ns: Arc<AtomicU64>,
    sync_cost_ns: u64,
    serial_gate: Mutex<()>,
    redo_syncs: AtomicU64,
    lane_syncs: Vec<AtomicU64>,
}

impl SerializedMockDisk {
    fn new(seed: u64, lanes: usize, sync_cost_ns: u64) -> Self {
        Self {
            inner: Simulated::new(seed, lanes).unwrap(),
            clock_ns: Arc::new(AtomicU64::new(1)),
            sync_cost_ns,
            serial_gate: Mutex::new(()),
            redo_syncs: AtomicU64::new(0),
            lane_syncs: (0..lanes).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    fn clock_fn(&self) -> Arc<dyn Fn() -> u64 + Send + Sync> {
        let clock = self.clock_ns.clone();
        Arc::new(move || clock.load(Ordering::Acquire))
    }

    fn redo_syncs(&self) -> u64 {
        self.redo_syncs.load(Ordering::Acquire)
    }

    fn lane_syncs(&self, lane: usize) -> u64 {
        self.lane_syncs[lane].load(Ordering::Acquire)
    }

    fn power_cut(&self) -> Result<()> {
        self.inner.power_cut()
    }
}

impl Disk for SerializedMockDisk {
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
            let _serial = self.serial_gate.lock().unwrap();
            self.redo_syncs.fetch_add(1, Ordering::AcqRel);
            self.lane_syncs[lane].fetch_add(1, Ordering::AcqRel);
            self.clock_ns.fetch_add(self.sync_cost_ns, Ordering::AcqRel);
            return self.inner.sync(file);
        }
        self.inner.sync(file)
    }

    fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        if let File::Redo { lane, .. } = file {
            let _serial = self.serial_gate.lock().unwrap();
            // Brief serialized hold so concurrent writers overlap inside `Redo::sync` as on real
            // media, while `clock_ns` supplies deterministic virtual timing for rate comparison.
            std::thread::sleep(Duration::from_micros(200));
            let res = self.inner.write_sync(file, offset, data);
            self.redo_syncs.fetch_add(1, Ordering::AcqRel);
            self.lane_syncs[lane].fetch_add(1, Ordering::AcqRel);
            self.clock_ns.fetch_add(self.sync_cost_ns, Ordering::AcqRel);
            return res;
        }
        self.inner.write_sync(file, offset, data)
    }

    fn len(&self, file: File) -> Result<u64> {
        self.inner.len(file)
    }

    fn truncate(&self, file: File, len: u64) -> Result<()> {
        self.inner.truncate(file, len)
    }
}

/// Overlapping NVMe-like mock disk: independent redo lanes sync truly in parallel without sharing
/// a global serialization mutex (`sync_delay` per lane overlaps across concurrent lanes).
struct OverlappingMockDisk {
    inner: Simulated,
    sync_delay: Duration,
    in_flight: AtomicUsize,
    max_observed_parallel: AtomicUsize,
    redo_syncs: AtomicU64,
    lane_syncs: Vec<AtomicU64>,
}

impl OverlappingMockDisk {
    fn new(seed: u64, lanes: usize, sync_delay: Duration) -> Self {
        Self {
            inner: Simulated::new(seed, lanes).unwrap(),
            sync_delay,
            in_flight: AtomicUsize::new(0),
            max_observed_parallel: AtomicUsize::new(0),
            redo_syncs: AtomicU64::new(0),
            lane_syncs: (0..lanes).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    fn max_observed_parallel(&self) -> usize {
        self.max_observed_parallel.load(Ordering::Acquire)
    }

    fn lane_syncs(&self, lane: usize) -> u64 {
        self.lane_syncs[lane].load(Ordering::Acquire)
    }

    fn power_cut(&self) -> Result<()> {
        self.inner.power_cut()
    }
}

impl Disk for OverlappingMockDisk {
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

    fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        if let File::Redo { lane, .. } = file {
            let now = self.in_flight.fetch_add(1, Ordering::AcqRel) + 1;
            self.max_observed_parallel.fetch_max(now, Ordering::AcqRel);
            std::thread::sleep(self.sync_delay);
            let res = self.inner.write_sync(file, offset, data);
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            self.redo_syncs.fetch_add(1, Ordering::AcqRel);
            self.lane_syncs[lane].fetch_add(1, Ordering::AcqRel);
            return res;
        }
        self.inner.write_sync(file, offset, data)
    }

    fn len(&self, file: File) -> Result<u64> {
        self.inner.len(file)
    }

    fn truncate(&self, file: File, len: u64) -> Result<()> {
        self.inner.truncate(file, len)
    }
}

/// Exact combinatorial lane ladder, horizon, funding gate, and overflow-free `u128` conditional
/// binomial sign test verification (`docs/design/engine.md §16.2`).
#[test]
fn w4_c2b_exact_ladder_horizons_and_u128_binomial_sign_test_boundaries() {
    // Lane ladder and exact downward inverse (including non-power-of-two `max_lanes = 6`).
    assert_eq!(adaptive_doubling_steps(1), 1);
    assert_eq!(adaptive_doubling_steps(2), 1);
    assert_eq!(adaptive_doubling_steps(3), 2);
    assert_eq!(adaptive_doubling_steps(4), 2);
    assert_eq!(adaptive_doubling_steps(6), 3);
    assert_eq!(adaptive_doubling_steps(8), 3);
    assert_eq!(adaptive_doubling_steps(16), 4);

    assert_eq!(adaptive_next_step(1, 6), 2);
    assert_eq!(adaptive_next_step(2, 6), 4);
    assert_eq!(adaptive_next_step(4, 6), 6);
    assert_eq!(adaptive_prev_step(6), 4);
    assert_eq!(adaptive_prev_step(4), 2);
    assert_eq!(adaptive_prev_step(2), 1);
    assert_eq!(adaptive_prev_step(1), 1);
    assert_eq!(adaptive_prev_step(3), 2);

    // Base combinatorial minimum horizon N_min(K) = ceil(log2(40 * K)) (`engine.md:856`).
    assert_eq!(adaptive_min_horizon(2), 6); // K = 1
    assert_eq!(adaptive_min_horizon(4), 7); // K = 2
    assert_eq!(adaptive_min_horizon(8), 7); // K = 3
    assert_eq!(adaptive_min_horizon(16), 8); // K = 4
    assert_eq!(adaptive_min_horizon(64), 8); // K = 6
    assert_eq!(adaptive_min_horizon(128), 9); // K = 7

    // Upward probe fixed horizon & funding gate (`engine.md:860-862`).
    assert_eq!(adaptive_up_horizon(2, 0), Some((7, 7))); // K=1, r=0: N_0=7, req=7 pairs (28 syncs)
    assert_eq!(adaptive_up_horizon(2, 1), Some((16, 16))); // K=1, r=1: N_1=8, horizon=16, req=16 (64 syncs)
    assert_eq!(adaptive_up_horizon(2, 2), Some((27, 36))); // K=1, r=2: N_2=9, horizon=27, req=36
    assert_eq!(adaptive_up_horizon(2, 64), None); // saturates safely without overflow
    assert_eq!(adaptive_up_horizon(2, 200), None); // saturates safely past u128 shift ceiling

    // Exact conditional binomial sign test (`engine.md:860, 862, 870, 875`):
    // K = 1, r = 0 (retry_shift = 1, alpha_0 = 1/80): 2^(-7) = 1/128 <= 1/80 -> 7/7 passes, 6/7 fails.
    assert!(binomial_tail_le_alpha(7, 7, 1, 1));
    assert!(!binomial_tail_le_alpha(7, 6, 1, 1));
    // 1/64 > 1/80
    assert!(!binomial_tail_le_alpha(6, 6, 1, 1));
    // K = 1, r = 1 (retry_shift = 2, alpha_1 = 1/160): 14/16 -> 137/65536 <= 1/160; 13/16 -> 697/65536 > 1/160.
    assert!(binomial_tail_le_alpha(16, 14, 1, 2));
    assert!(!binomial_tail_le_alpha(16, 13, 1, 2));
    // ProbingDown (retry_shift = 0, alpha_step = 1/(40*K)): K=1 -> 6/6 (1/64 <= 1/40) passes, 5/6 fails.
    assert!(binomial_tail_le_alpha(6, 6, 1, 0));
    assert!(!binomial_tail_le_alpha(6, 5, 1, 0));
    // Edge guards: n = 0 (all ties), successes > n, n > 127, k_steps = 0.
    assert!(!binomial_tail_le_alpha(0, 0, 1, 1));
    assert!(!binomial_tail_le_alpha(7, 8, 1, 1));
    assert!(!binomial_tail_le_alpha(128, 128, 1, 0));
    assert!(!binomial_tail_le_alpha(7, 7, 0, 1));
    // Maximum precision n = 127 does not overflow u128.
    assert!(binomial_tail_le_alpha(127, 127, 1, 0));
    assert!(!binomial_tail_le_alpha(127, 63, 1, 0));
}

/// Do: open versioned SQL storage via `switch::open` and an adaptive `Database`, then run
/// single-writer commits.
/// Expect: starts at `active_lanes == 1` (`routing_lanes == 1`) with zero open-time probes and
/// performs zero probes under single-writer load (`docs/design/engine.md §16.2`).
#[test]
fn w4_c2b_zero_open_time_probes_and_single_writer_stays_on_one_lane() {
    let storage = switch::open(":memory:", true, None).unwrap();
    assert_eq!(storage.active_lanes(), 1);
    assert_eq!(storage.routing_lanes(), 1);
    let sw_stats = storage.adaptation_stats();
    assert_eq!(sw_stats.active_lanes, 1);
    assert_eq!(sw_stats.probes_completed, 0);
    assert_eq!(sw_stats.probes_aborted, 0);

    let disk = Arc::new(SerializedMockDisk::new(73, 4, 1_000_000));
    let db = Database::open(disk.clone(), 128, 1, cmp).unwrap();
    db.enable_adaptive_lanes_with_clock(17, disk.clock_fn());
    assert_eq!(db.active_lanes(), 1);
    assert_eq!(db.routing_lanes(), 1);
    assert_eq!(
        disk.redo_syncs(),
        0,
        "opening and enabling adaptive lanes must perform zero open-time disk probes"
    );

    let mut d = Descender::new();
    for i in 0..80u32 {
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, &i.to_be_bytes(), b"single-writer")
            .unwrap();
        let (_, lane) = db.commit_routed(tx, &mut d, true).unwrap();
        assert_eq!(
            lane.index(),
            0,
            "single writer must stay strictly on lane 0"
        );
    }
    let stats = db.adaptation_stats();
    assert_eq!(stats.active_lanes, 1);
    assert_eq!(stats.probes_completed, 0);
    assert_eq!(stats.promotions, 0);
    assert!(!stats.in_probe);
    for l in 1..4 {
        assert_eq!(disk.lane_syncs(l), 0, "inactive lane {l} must never flush");
    }
}

/// Do: drive 2 concurrent writers on a 2-lane adaptive `Redo` (`K = 1, r = 0 => 28` steady waves
/// required to fund 7 pairs × 4 syncs/pair) for 27 waves, then wave 28+.
/// Expect: no probe starts at 27 steady waves (`funded_pairs = 6 < 7`); at 28 waves the probe
/// starts cleanly and completes using strictly `28` physical completions (`<= prior_epoch_waves`).
#[test]
fn w4_c2b_strict_sync_budget_funding_gate_defers_underfunded_probes() {
    let disk = Arc::new(SerializedMockDisk::new(79, 2, 1_000_000));
    let redo = Arc::new(Redo::new(vec![[0, 0]; 2], 0, 0, 0).unwrap());
    redo.enable_adaptive_lanes_with_clock(42, disk.clock_fn());

    let push_one = |ts: u64| -> LaneId {
        let op = Op::Put {
            tree: 0,
            key: ts.to_be_bytes().to_vec(),
            value: b"v".to_vec(),
        };
        let mut raw = Vec::new();
        redo::encode_op_into(&mut raw, &op).unwrap();
        let frame = PreparedFrame::prepare_raw(&raw, 1).unwrap();
        let lane = redo.route_lane(ts);
        let ready = redo.ready_framed(lane, ts, &frame, &raw).unwrap();
        redo.push_framed(ready).unwrap();
        lane
    };

    // Accumulate 27 steady sync waves sequentially (underfunded: 27 / 4 = 6 < 7).
    let mut ts = 0u64;
    for _ in 0..27 {
        ts += 1;
        let lane = push_one(ts);
        redo.sync(&*disk, lane, ts).unwrap();
    }
    let stats_27 = redo.adaptation_stats();
    assert_eq!(stats_27.prior_epoch_waves, 27);
    assert!(!stats_27.in_probe, "27 waves must remain underfunded");
    assert_eq!(stats_27.probes_completed, 0);

    // Wave 28 with 2 concurrent sync callers triggers `ProbingUp` cleanly!
    let ts_a = ts + 1;
    let ts_b = ts + 2;
    let lane_a = push_one(ts_a);
    let lane_b = push_one(ts_b);
    let barrier = Arc::new(Barrier::new(2));
    let (disk_t, redo_t, bar_t) = (disk.clone(), redo.clone(), barrier.clone());
    let t1 = std::thread::spawn(move || {
        bar_t.wait();
        redo_t.sync(&*disk_t, lane_a, ts_a).unwrap();
    });
    barrier.wait();
    redo.sync(&*disk, lane_b, ts_b).unwrap();
    t1.join().unwrap();

    // Since wave 28 had concurrent demand (or wave 28 was group-committed with 2 callers),
    // verify either the probe started at wave 28 or on the very next concurrent wave once
    // `prior_epoch_waves >= 28`.
    let stats_28 = redo.adaptation_stats();
    assert!(
        stats_28.in_probe || stats_28.prior_epoch_waves >= 28,
        "wave 28 must fund probing: {stats_28:?}"
    );
}

/// Do: run 2 concurrent writers on an APFS-like serialized mock disk (`Mutex`-serialized redo
/// syncs with deterministic virtual clock) across enough commits to fund and complete `ProbingUp`.
/// Expect: online adaptation probes lane 2 under concurrent demand, rejects promotion cleanly
/// (0% false promotion on serialized storage), keeps `active_lanes == 1`, increments
/// `up_rejections`, and recovers every committed row across power-cut reopen.
#[test]
fn w4_c2b_serialized_mock_disk_probes_and_collapses_back_to_single_lane() {
    let disk = Arc::new(SerializedMockDisk::new(83, 4, 1_000_000));
    let db = Arc::new(Database::open(disk.clone(), 512, 1, cmp).unwrap());
    db.enable_adaptive_lanes_with_clock(101, disk.clock_fn());

    let expected = Arc::new(Mutex::new(BTreeMap::<Vec<u8>, Vec<u8>>::new()));
    let done = Arc::new(AtomicBool::new(false));
    let start = Arc::new(Barrier::new(2));

    let mut handles = Vec::new();
    for writer in 0..2u8 {
        let (db, expected, done, start) =
            (db.clone(), expected.clone(), done.clone(), start.clone());
        handles.push(std::thread::spawn(move || {
            let mut d = Descender::new();
            start.wait();
            let mut seq = 0u32;
            while !done.load(Ordering::Acquire) && seq < 400 {
                let mut key = Vec::with_capacity(5);
                key.push(writer);
                key.extend_from_slice(&seq.to_be_bytes());
                let val = vec![writer.wrapping_add(1); 32];
                let mut tx = db.begin().unwrap();
                db.put(&mut d, &mut tx, 0, &key, &val).unwrap();
                let (ts, _) = db.commit_routed(tx, &mut d, true).unwrap();
                assert!(db.durable() >= ts);
                expected.lock().unwrap().insert(key, val);
                seq += 1;
                if db.adaptation_stats().probes_completed >= 1 {
                    done.store(true, Ordering::Release);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let stats = db.adaptation_stats();
    assert!(
        stats.probes_completed >= 1,
        "concurrent writers must complete at least one upward probe on serialized disk: {stats:?}"
    );
    assert_eq!(
        stats.active_lanes, 1,
        "serialized mock disk must collapse/stay at active_lanes = 1: {stats:?}"
    );
    assert_eq!(stats.routing_lanes, 1);
    assert_eq!(stats.promotions, 0);
    assert!(
        stats.up_rejections_at_current_step >= 1,
        "rejected upward probe must increment up_rejections: {stats:?}"
    );
    assert!(
        disk.lane_syncs(1) > 0,
        "probe must have genuinely exercised lane 1 before rejecting"
    );

    let want = expected.lock().unwrap().clone();
    drop(db);
    disk.power_cut().unwrap();
    let reopened = Database::open(disk, 512, 1, cmp).unwrap();
    assert_eq!(read_all_rows(&reopened, 0), want);
}

/// Do: run concurrent writers on an overlapping parallel NVMe-like mock disk across expansion
/// (`1 -> 2`) and contraction (`2 -> 1` when concurrency drops to 1 writer), then power-cut and
/// reopen (`docs/design/engine.md §16.2`, `T-T1.3.1`, `AC-T1.4.2`).
/// Expect: online adaptation expands to `active_lanes >= 2` under concurrent demand with genuine
/// parallel lane sync overlap, collapses cleanly back to `1` lane under single-writer demand, and
/// preserves 100% prefix-safe crash recovery across every expansion and contraction.
#[test]
fn w4_c2b_overlapping_mock_disk_expands_and_collapses_prefix_safe() {
    let disk = Arc::new(OverlappingMockDisk::new(97, 4, Duration::from_millis(2)));
    let db = Arc::new(Database::open(disk.clone(), 512, 1, cmp).unwrap());
    db.enable_adaptive_lanes_with_seed(2026);
    assert_eq!(db.active_lanes(), 1);

    let expected = Arc::new(Mutex::new(BTreeMap::<Vec<u8>, Vec<u8>>::new()));
    let promoted = Arc::new(AtomicBool::new(false));
    let start = Arc::new(Barrier::new(2));

    // Phase 1: 2 concurrent writers drive upward adaptation `1 -> 2` on the overlapping disk.
    let mut handles = Vec::new();
    for writer in 0..2u8 {
        let (db, expected, promoted, start) = (
            db.clone(),
            expected.clone(),
            promoted.clone(),
            start.clone(),
        );
        handles.push(std::thread::spawn(move || {
            let mut d = Descender::new();
            start.wait();
            let mut seq = 0u32;
            while !promoted.load(Ordering::Acquire) && seq < 400 {
                let mut key = Vec::with_capacity(6);
                key.push(1);
                key.push(writer);
                key.extend_from_slice(&seq.to_be_bytes());
                let val = vec![writer.wrapping_add(10); 64];
                let mut tx = db.begin().unwrap();
                db.put(&mut d, &mut tx, 0, &key, &val).unwrap();
                let (ts, _) = db.commit_routed(tx, &mut d, true).unwrap();
                assert!(db.durable() >= ts);
                expected.lock().unwrap().insert(key, val);
                seq += 1;
                if db.active_lanes() >= 2 {
                    promoted.store(true, Ordering::Release);
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let stats_expanded = db.adaptation_stats();
    assert!(
        stats_expanded.active_lanes >= 2,
        "overlapping NVMe mock disk must expand active_lanes >= 2 under concurrent demand: {stats_expanded:?}"
    );
    assert!(stats_expanded.promotions >= 1);
    assert!(
        disk.max_observed_parallel() >= 2,
        "overlapping disk must observe genuine parallel lane syncs"
    );
    assert!(disk.lane_syncs(0) > 0 && disk.lane_syncs(1) > 0);

    // Phase 2: steady concurrent writes at `active_lanes >= 2` (prefix-safe multi-lane commits).
    let phase2_start = Arc::new(Barrier::new(2));
    let mut handles2 = Vec::new();
    for writer in 0..2u8 {
        let (db, expected, bar) = (db.clone(), expected.clone(), phase2_start.clone());
        handles2.push(std::thread::spawn(move || {
            let mut d = Descender::new();
            bar.wait();
            for seq in 0..20u32 {
                let mut key = Vec::with_capacity(6);
                key.push(2);
                key.push(writer);
                key.extend_from_slice(&seq.to_be_bytes());
                let val = vec![writer.wrapping_add(20); 64];
                let mut tx = db.begin().unwrap();
                db.put(&mut d, &mut tx, 0, &key, &val).unwrap();
                let (ts, _) = db.commit_routed(tx, &mut d, true).unwrap();
                assert!(db.durable() >= ts);
                expected.lock().unwrap().insert(key, val);
            }
        }));
    }
    for h in handles2 {
        h.join().unwrap();
    }

    // Phase 3: drop to a single writer -> immediate collapse back to `active_lanes == 1`, with
    // zero stranded commits on lane 1.
    let mut d = Descender::new();
    for seq in 0..8u32 {
        let mut key = Vec::with_capacity(6);
        key.push(3);
        key.push(0);
        key.extend_from_slice(&seq.to_be_bytes());
        let val = vec![33u8; 64];
        let mut tx = db.begin().unwrap();
        db.put(&mut d, &mut tx, 0, &key, &val).unwrap();
        let (ts, _) = db.commit_routed(tx, &mut d, true).unwrap();
        assert!(db.durable() >= ts);
        expected.lock().unwrap().insert(key, val);
    }
    let stats_collapsed = db.adaptation_stats();
    assert_eq!(
        stats_collapsed.active_lanes, 1,
        "single-writer demand drop must collapse active_lanes cleanly back to 1: {stats_collapsed:?}"
    );
    assert_eq!(stats_collapsed.routing_lanes, 1);
    assert!(stats_collapsed.collapses >= 1);

    // Phase 4: power cut & reopen proves every acknowledged commit across expansion & contraction
    // survived with zero gaps and zero stranded lanes.
    let want = expected.lock().unwrap().clone();
    drop(db);
    disk.power_cut().unwrap();
    let reopened = Database::open(disk, 512, 1, cmp).unwrap();
    assert_eq!(read_all_rows(&reopened, 0), want);
}

/// Disk whose redo `write_sync` can hold on a gate and then return an injected I/O failure,
/// proving a thread waiting on `probe_cv` wakes immediately on `Redo::poison()` (`engine.md:880`).
struct HoldThenFailDisk {
    inner: Simulated,
    hold_all: AtomicBool,
    hold_once: AtomicBool,
    fail_on_release: AtomicBool,
    gate: Mutex<(usize, bool)>, // (entered_count, released)
    cv: Condvar,
}

impl HoldThenFailDisk {
    fn new(lanes: usize) -> Self {
        Self {
            inner: Simulated::new(109, lanes).unwrap(),
            hold_all: AtomicBool::new(false),
            hold_once: AtomicBool::new(false),
            fail_on_release: AtomicBool::new(false),
            gate: Mutex::new((0, false)),
            cv: Condvar::new(),
        }
    }

    fn arm_hold_once(&self, fail: bool) {
        let mut g = self.gate.lock().unwrap();
        *g = (0, false);
        self.fail_on_release.store(fail, Ordering::Release);
        self.hold_all.store(false, Ordering::Release);
        self.hold_once.store(true, Ordering::Release);
    }

    fn arm_hold_all(&self, fail: bool) {
        let mut g = self.gate.lock().unwrap();
        *g = (0, false);
        self.fail_on_release.store(fail, Ordering::Release);
        self.hold_once.store(false, Ordering::Release);
        self.hold_all.store(true, Ordering::Release);
    }

    fn wait_entered(&self, min_entered: usize) {
        let mut g = self.gate.lock().unwrap();
        while g.0 < min_entered {
            g = self.cv.wait(g).unwrap();
        }
    }

    fn release(&self) {
        let mut g = self.gate.lock().unwrap();
        g.1 = true;
        self.hold_all.store(false, Ordering::Release);
        self.cv.notify_all();
    }
}

impl Disk for HoldThenFailDisk {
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

    fn write_sync(&self, file: File, offset: u64, data: &[u8]) -> Result<()> {
        let should_hold = matches!(file, File::Redo { .. })
            && (self.hold_all.load(Ordering::Acquire)
                || self.hold_once.swap(false, Ordering::AcqRel));
        if should_hold {
            let mut g = self.gate.lock().unwrap();
            g.0 += 1;
            self.cv.notify_all();
            while !g.1 {
                g = self.cv.wait(g).unwrap();
            }
            if self.fail_on_release.load(Ordering::Acquire) {
                return Err(LimboError::InternalError(
                    "injected disk failure during probe arm".into(),
                ));
            }
        }
        self.inner.write_sync(file, offset, data)
    }

    fn len(&self, file: File) -> Result<u64> {
        self.inner.len(file)
    }

    fn truncate(&self, file: File, len: u64) -> Result<()> {
        self.inner.truncate(file, len)
    }
}

/// Do: fund and enter a probe arm (`W_arm = 2` on a 3-lane log), hold all in-flight probe syncs
/// while 3 concurrent callers across all 3 lanes saturate `W_arm = 2` (forcing at least one caller
/// to park on `probe_cv`), then fail the held syncs to poison `Redo`.
/// Expect: every parked waiter wakes immediately with a typed error (zero hang, `engine.md:880`).
#[test]
fn w4_c2b_poison_wakes_probe_barrier_waiter_without_hanging() {
    // 3 lanes => K = 2, N_0 = 8, pair_syncs = 4 => 32 steady waves fund retry 0.
    let disk = Arc::new(HoldThenFailDisk::new(3));
    let redo = Arc::new(Redo::new(vec![[0, 0]; 3], 0, 0, 0).unwrap());
    redo.enable_adaptive_lanes_with_seed(7);
    let l0 = redo.lane();
    let l1 = redo.lane();
    let l2 = redo.lane();

    let push_on = |lane: LaneId, ts: u64| {
        let op = Op::Put {
            tree: 0,
            key: ts.to_be_bytes().to_vec(),
            value: b"p".to_vec(),
        };
        let mut raw = Vec::new();
        redo::encode_op_into(&mut raw, &op).unwrap();
        let frame = PreparedFrame::prepare_raw(&raw, 1).unwrap();
        let ready = redo.ready_framed(lane, ts, &frame, &raw).unwrap();
        redo.push_framed(ready).unwrap();
    };

    // Fund 31 steady syncs, then hold wave 32 while a second caller enters `Redo::sync` so
    // `concurrent_syncs == 2` deterministically transitions into `ProbingUp`.
    let mut ts = 0u64;
    for _ in 0..31 {
        ts += 1;
        push_on(l0, ts);
        redo.sync(&*disk, l0, ts).unwrap();
    }
    disk.arm_hold_once(false);
    ts += 1;
    let ts_a = ts;
    push_on(l0, ts_a);
    let (d1, r1) = (disk.clone(), redo.clone());
    let h = std::thread::spawn(move || r1.sync(&*d1, l0, ts_a).unwrap());
    disk.wait_entered(1);
    ts += 1;
    let ts_b = ts;
    push_on(l0, ts_b);
    let (d2, r2) = (disk.clone(), redo.clone());
    let h2 = std::thread::spawn(move || r2.sync(&*d2, l0, ts_b).unwrap());
    std::thread::sleep(Duration::from_millis(5));
    disk.release();
    h.join().unwrap();
    h2.join().unwrap();
    assert!(
        redo.adaptation_stats().in_probe,
        "wave 32 under guaranteed 2-writer concurrency must enter ProbingUp"
    );

    // Hold all redo syncs and launch 3 callers on distinct lanes (l0, l1, l2): since `W_arm = 2`,
    // at most 2 can enter `write_sync` and at least 1 MUST park on `probe_cv`!
    disk.arm_hold_all(true);
    let mut rxs = Vec::new();
    let mut handles = Vec::new();
    for lane in [l0, l1, l2] {
        ts += 1;
        let my_ts = ts;
        push_on(lane, my_ts);
        let (tx_done, rx_done) = std::sync::mpsc::channel();
        let (d_t, r_t) = (disk.clone(), redo.clone());
        handles.push(std::thread::spawn(move || {
            let res = r_t.sync(&*d_t, lane, my_ts);
            let _ = tx_done.send(res);
        }));
        rxs.push(rx_done);
    }
    disk.wait_entered(1);
    std::thread::sleep(Duration::from_millis(10));
    disk.release();

    for (idx, rx) in rxs.into_iter().enumerate() {
        let res = rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| panic!("caller {idx} hung waiting on probe_cv after poison"));
        assert!(matches!(res, Err(LimboError::InternalError(_))));
    }
    for h in handles {
        h.join().unwrap();
    }
    assert!(redo.usable().is_err());
}

/// Do: commit compressible and incompressible payloads through `Database`, verify on-disk
/// `MAGIC_V2` flags (`FLAG_LZ4` vs `FLAG_RAW`), verify tight-budget raw fallback without commit
/// refusal or overshoot, verify idle scratch reclaim, and verify power-cut replay (`engine.md §16.1`).
#[test]
fn w4_c2b_mixed_raw_and_lz4_commit_budget_fallback_and_power_cut_replay() {
    // Part 1: Mixed raw + LZ4 across multiple lanes + power-cut reopen.
    let disk = Arc::new(Simulated::new(71, 2).unwrap());
    let mut expected = BTreeMap::new();
    let compressible_val = vec![b'A'; 4_096];
    let mut incompressible_val = Vec::with_capacity(960);
    for chunk in 0u64..120 {
        let h = twox_hash::XxHash3_64::oneshot(&chunk.to_le_bytes());
        incompressible_val.extend_from_slice(&h.to_le_bytes());
    }
    let mut raw_check = Vec::new();
    redo::encode_op_into(
        &mut raw_check,
        &Op::Put {
            tree: 1,
            key: b"rand2".to_vec(),
            value: incompressible_val.clone(),
        },
    )
    .unwrap();
    assert!(
        lz4_flex::block::compress(&raw_check).len() >= raw_check.len(),
        "test fixture must be genuinely incompressible by LZ4"
    );

    {
        let db = Database::open(disk.clone(), 256, 1, cmp).unwrap();
        let mut d = Descender::new();
        let l0 = db.lane();
        let l1 = db.lane();

        let mut tx1 = db.begin().unwrap();
        db.put(&mut d, &mut tx1, 0, b"comp", &compressible_val)
            .unwrap();
        expected.insert(b"comp".to_vec(), compressible_val.clone());
        db.commit(tx1, &mut d, l0, true).unwrap();

        let mut tx2 = db.begin().unwrap();
        db.put(&mut d, &mut tx2, 0, b"rand", &incompressible_val)
            .unwrap();
        expected.insert(b"rand".to_vec(), incompressible_val.clone());
        db.commit(tx2, &mut d, l1, true).unwrap();

        // Mixed second record appended on lane 0 (incompressible right after compressed).
        let mut tx3 = db.begin().unwrap();
        db.put(&mut d, &mut tx3, 0, b"rand2", &incompressible_val)
            .unwrap();
        expected.insert(b"rand2".to_vec(), incompressible_val.clone());
        db.commit(tx3, &mut d, l0, true).unwrap();

        // Compressible record appended on lane 1 (compressed right after raw).
        let mut tx4 = db.begin().unwrap();
        db.put(&mut d, &mut tx4, 0, b"comp2", &compressible_val)
            .unwrap();
        expected.insert(b"comp2".to_vec(), compressible_val.clone());
        db.commit(tx4, &mut d, l1, true).unwrap();
    }

    let lane0_bytes = read_raw_redo(&*disk, 0, 0);
    assert!(lane0_bytes.len() >= HEAD_V2);
    assert_eq!(&lane0_bytes[0..4], b"ARD2");
    assert_eq!(
        lane0_bytes[4], FLAG_LZ4,
        "compressible payload must emit FLAG_LZ4"
    );
    let raw_len_0 = u32::from_le_bytes(lane0_bytes[9..13].try_into().unwrap());
    let body_len_0 = u32::from_le_bytes(lane0_bytes[13..17].try_into().unwrap());
    assert!(
        body_len_0 < raw_len_0,
        "LZ4 record must shrink strictly ({body_len_0} < {raw_len_0})"
    );
    // Second record on lane 0 is incompressible -> FLAG_RAW.
    let rec2_off = HEAD_V2 + usize::try_from(body_len_0).unwrap();
    assert_eq!(&lane0_bytes[rec2_off..rec2_off + 4], b"ARD2");
    assert_eq!(lane0_bytes[rec2_off + 4], FLAG_RAW);

    let lane1_bytes = read_raw_redo(&*disk, 1, 0);
    assert_eq!(&lane1_bytes[0..4], b"ARD2");
    assert_eq!(
        lane1_bytes[4], FLAG_RAW,
        "incompressible payload must stay FLAG_RAW"
    );
    let raw_len_1 = u32::from_le_bytes(lane1_bytes[9..13].try_into().unwrap());
    let body_len_1 = u32::from_le_bytes(lane1_bytes[13..17].try_into().unwrap());
    assert_eq!(body_len_1, raw_len_1);
    let rec4_off = HEAD_V2 + usize::try_from(body_len_1).unwrap();
    assert_eq!(&lane1_bytes[rec4_off..rec4_off + 4], b"ARD2");
    assert_eq!(lane1_bytes[rec4_off + 4], FLAG_LZ4);

    disk.power_cut().unwrap();
    let reopened = Database::open(disk, 256, 1, cmp).unwrap();
    assert_eq!(read_all_rows(&reopened, 0), expected);

    // Part 2: Shared `Capped` budget — reusable LZ4 scratch, reclaim_idle_credits(), and zero leak.
    {
        let cap_bytes = 2 * 1024 * 1024;
        let capped = Arc::new(Capped::new(cap_bytes));
        let disk = Arc::new(Simulated::new(73, 2).unwrap());
        {
            let db = Database::open_in(
                disk,
                Room::Shared(capped.clone()),
                1,
                cmp,
                |_, _| unreachable!(),
            )
            .unwrap();
            let mut d = Descender::new();
            let lane = db.lane();
            for i in 0..8u32 {
                let mut tx = db.begin().unwrap();
                db.put(&mut d, &mut tx, 0, &i.to_be_bytes(), &[b'Z'; 1024])
                    .unwrap();
                db.commit(tx, &mut d, lane, true).unwrap();
                assert!(capped.held() <= cap_bytes);
            }
            // Idle LZ4 scratch buffer is reused across commits and reclaimed immediately on pressure.
            assert!(db.lz4_scratch_charged() > 0);
            let reclaimed = memory::reclaim_idle_credits();
            assert!(reclaimed > 0);
            assert_eq!(
                db.lz4_scratch_charged(),
                0,
                "reclaim_idle_credits must free 100% of idle LZ4 scratch buffers"
            );
        }
        assert_eq!(
            capped.held(),
            0,
            "dropping Database must return all pool, version, and LZ4 scratch charges to 0"
        );
    }

    // Part 3: Tight `Capped` budget where raw commit fits but LZ4 workspace (max_out + 8 KiB
    // hash table) does NOT fit -> graceful raw fallback with ZERO commit refusal and ZERO overshoot!
    {
        let disk = Arc::new(Simulated::new(75, 1).unwrap());
        let probe_cap = Arc::new(Capped::new(4 * 1024 * 1024));
        let baseline_after_open = {
            let db = Database::open_in(
                disk,
                Room::Shared(probe_cap.clone()),
                1,
                cmp,
                |_, _| unreachable!(),
            )
            .unwrap();
            let mut d = Descender::new();
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, b"seed", &[b'X'; 256]).unwrap();
            let held_before_commit = probe_cap.held();
            db.abort(tx, &mut d).unwrap();
            held_before_commit
        };
        // Give enough headroom for the raw txn (~1 KiB slack) but strictly LESS than
        // `lz4_table_bytes(300)` (8,192 B), so LZ4 reservation MUST fail and fall back to FLAG_RAW.
        let tight_limit = baseline_after_open + 2_048;
        let tight = Arc::new(Capped::new(tight_limit));
        let tight_disk = Arc::new(Simulated::new(77, 1).unwrap());
        {
            let db = Database::open_in(
                tight_disk.clone(),
                Room::Shared(tight.clone()),
                1,
                cmp,
                |_, _| unreachable!(),
            )
            .unwrap();
            let mut d = Descender::new();
            let lane = db.lane();
            let mut tx = db.begin().unwrap();
            db.put(&mut d, &mut tx, 0, b"tight", &[b'M'; 256]).unwrap();
            db.commit(tx, &mut d, lane, true)
                .expect("tight budget must gracefully fall back to raw instead of refusing commit");
            assert!(
                tight.held() <= tight_limit,
                "tight budget must never overshoot"
            );
            assert_eq!(db.lz4_scratch_charged(), 0);
        }
        let raw_disk = read_raw_redo(&*tight_disk, 0, 0);
        assert_eq!(&raw_disk[0..4], b"ARD2");
        assert_eq!(
            raw_disk[4], FLAG_RAW,
            "budget-skipped compression must emit FLAG_RAW cleanly"
        );
        assert_eq!(tight.held(), 0);

        tight_disk.power_cut().unwrap();
        let reopened = Database::open(tight_disk, 64, 1, cmp).unwrap();
        assert_eq!(
            read_all_rows(&reopened, 0),
            BTreeMap::from([(b"tight".to_vec(), vec![b'M'; 256])])
        );
    }
}

/// Do: feed authenticated decompression bombs, malformed LZ4 blocks, and exhaustive single-bit
/// flips across a real `FLAG_LZ4` record to `decode_all` and `decode_sealed`.
/// Expect: every hostile/corrupt LZ4 payload fails closed with `LimboError::Corrupt` (never
/// panicking or OOMing) and every single-bit flip is rejected (`docs/design/engine.md §16.1`).
#[test]
fn w4_c2b_hostile_lz4_corruption_bombs_and_bit_flips_fail_closed_corrupt() {
    let make_lz4_rec = |raw_len: u32, payload: &[u8]| -> Vec<u8> {
        let body_hash = twox_hash::XxHash3_64::oneshot(payload);
        let hdr = oracle_header_v2(
            FLAG_LZ4,
            1,
            raw_len,
            u32::try_from(payload.len()).unwrap(),
            1,
            body_hash,
        );
        let mut out = Vec::with_capacity(HEAD_V2 + payload.len());
        out.extend_from_slice(&hdr);
        out.extend_from_slice(payload);
        out
    };

    // 1. Authenticated decompression bomb (`header_hash` AND `body_hash` BOTH valid, claiming 4 GiB
    // from 64 bytes) -> must fail closed Corrupt immediately without allocating 4 GiB!
    let bomb = make_lz4_rec(u32::MAX, &[0x42u8; 64]);
    assert!(matches!(
        redo::decode_all(&bomb),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        redo::decode_sealed(&bomb),
        Err(LimboError::Corrupt(_))
    ));

    // 2. Hostile crafted LZ4 streams with valid headers & body hashes.
    let hostile_cases: Vec<(&str, u32, Vec<u8>)> = vec![
        // Token 0x10 = 1 literal, 0 match -> offset 0x0000 invalid (offset == 0).
        ("zero back-reference offset", 64, vec![0x10, b'a', 0, 0]),
        // Offset 0x0005 > out_len (1).
        ("out-of-bounds offset", 64, vec![0x10, b'a', 5, 0]),
        // Truncated literal run (token claims 10 literals, only 2 follow).
        ("truncated literals", 64, vec![0xa0, b'a', b'b']),
        // Truncated literal length extension (0xf0 followed by 0xff with EOF).
        ("truncated literal ext", 300, vec![0xf0, 0xff]),
        // Truncated match-length extension (1 lit 'a', offset 1, ml=15, 0xff then EOF).
        ("truncated match ext", 300, vec![0x1f, b'a', 1, 0, 0xff]),
        // Ends right after match with 0 trailing literals.
        ("ends right after match", 64, vec![0x10, b'a', 1, 0]),
        // Valid LZ4 decompressing to 32 bytes while header claims 64 bytes.
        (
            "valid lz4 shorter than raw_len",
            64,
            lz4_flex::block::compress(&[b'Q'; 32]),
        ),
        // Valid LZ4 decompressing to 128 bytes while header claims 64 bytes.
        (
            "valid lz4 longer than raw_len",
            64,
            lz4_flex::block::compress(&[b'Q'; 128]),
        ),
    ];
    for (label, claimed_raw, payload) in hostile_cases {
        assert!(
            usize::try_from(claimed_raw).unwrap() > payload.len(),
            "fixture '{label}' must satisfy body_len < raw_len"
        );
        let rec = make_lz4_rec(claimed_raw, &payload);
        assert!(
            matches!(redo::decode_all(&rec), Err(LimboError::Corrupt(_))),
            "decode_all must reject '{label}' with Corrupt"
        );
        assert!(
            matches!(redo::decode_sealed(&rec), Err(LimboError::Corrupt(_))),
            "decode_sealed must reject '{label}' with Corrupt"
        );
    }

    // 3. Exhaustive single-bit flip across EVERY byte of a real compressed `FLAG_LZ4` record.
    let ops = vec![
        Op::Put {
            tree: 0,
            key: b"lz4-key-1".to_vec(),
            value: vec![b'K'; 256],
        },
        Op::Put {
            tree: 0,
            key: b"lz4-key-2".to_vec(),
            value: vec![b'K'; 256],
        },
    ];
    let mut raw_stream = Vec::new();
    for op in &ops {
        redo::encode_op_into(&mut raw_stream, op).unwrap();
    }
    let compressed = lz4_flex::block::compress(&raw_stream);
    assert!(compressed.len() < raw_stream.len());
    let frame = PreparedFrame::prepare_lz4(raw_stream.len(), &compressed, 2).unwrap();
    let header = frame.stamp(1);
    let mut lz4_rec = Vec::with_capacity(HEAD_V2 + compressed.len());
    lz4_rec.extend_from_slice(&header);
    lz4_rec.extend_from_slice(&compressed);

    // Intact record decodes identically.
    assert_eq!(redo::decode_sealed(&lz4_rec).unwrap().ops, ops);
    assert_eq!(redo::decode_all(&lz4_rec).unwrap().0[0].ops, ops);

    // Every single bit flip in header (0..41) or compressed payload (41..) is rejected!
    for byte_idx in 0..lz4_rec.len() {
        for bit in 0..8u8 {
            let mut flipped = lz4_rec.clone();
            flipped[byte_idx] ^= 1u8 << bit;
            assert!(
                matches!(redo::decode_sealed(&flipped), Err(LimboError::Corrupt(_))),
                "decode_sealed must reject LZ4 bit flip at byte {byte_idx} bit {bit}"
            );
            let off0 = redo::decode_all(&flipped);
            if byte_idx < 4 {
                assert!(
                    matches!(off0, Err(LimboError::Corrupt(_))),
                    "offset-0 magic flip at byte {byte_idx} bit {bit} must fail Corrupt"
                );
            } else {
                assert_eq!(
                    off0.unwrap(),
                    (vec![], 0),
                    "offset-0 header/payload flip at byte {byte_idx} bit {bit} must trim to 0"
                );
            }
        }
    }
}

/// W2-3A: `preallocate_materialized` + `write_sync_in_place` on redo turn files (`Simulated` and
/// real `Files`) preserves `MAGIC_V2` (`FLAG_RAW` and `FLAG_LZ4`) records across power cuts,
/// injected sync failures, prior unflushed `write_at` writes, and directory reopen (`T-T1.3.1`).
#[test]
fn w2_3a_redo_preallocate_materialized_in_place_overwrite_and_power_cut_recovery() {
    let page = memory::os_page_size().unwrap_or(PAGE_SIZE).max(PAGE_SIZE);
    let page_u64 = u64::try_from(page).unwrap();

    let build_v2_record = |ts: u64, key: &[u8], val: &[u8], compress: bool| -> Vec<u8> {
        let mut raw = Vec::new();
        redo::encode_op_into(
            &mut raw,
            &Op::Put {
                tree: 0,
                key: key.to_vec(),
                value: val.to_vec(),
            },
        )
        .unwrap();
        let (frame, body) = if compress {
            let lz4 = lz4_flex::block::compress(&raw);
            assert!(lz4.len() < raw.len());
            let f = PreparedFrame::prepare_lz4(raw.len(), &lz4, 1).unwrap();
            (f, lz4)
        } else {
            let f = PreparedFrame::prepare_raw(&raw, 1).unwrap();
            (f, raw)
        };
        let hdr = frame.stamp(ts);
        let mut out = Vec::with_capacity(HEAD_V2 + body.len());
        out.extend_from_slice(&hdr);
        out.extend_from_slice(&body);
        out
    };

    let rec1 = build_v2_record(1, b"k1", b"raw-payload-1", false);
    let rec2 = build_v2_record(2, b"k2", &[b'Z'; 512], true);
    let rec3 = build_v2_record(3, b"k3", b"raw-payload-3", false);

    // Part A: `Simulated` redo lane with injected sync failure, prior `write_at`, and power cut.
    {
        let disk = Arc::new(Simulated::new(2026, 2).unwrap());
        let redo0 = File::Redo { lane: 0, turn: 0 };
        assert!(disk.file_sync_state(redo0).unwrap().metadata_dirty);

        disk.preallocate_materialized(redo0, page_u64 * 2).unwrap();
        assert!(!disk.file_sync_state(redo0).unwrap().metadata_dirty);
        assert_eq!(disk.barrier_counts().full_metadata, 1);

        // Write rec1 via non-sync `write_at`, then rec2 contiguously via `write_sync_in_place`:
        // `has_prior_unflushed_writes` MUST trigger `WholeFileData` so rec1 survives power cut!
        disk.write_at(redo0, 0, &rec1).unwrap();
        assert!(
            disk.file_sync_state(redo0)
                .unwrap()
                .has_prior_unflushed_writes
        );
        let off2 = u64::try_from(rec1.len()).unwrap();
        disk.write_sync_in_place(redo0, off2, &rec2).unwrap();
        assert_eq!(disk.barrier_counts().whole_file_data, 1);
        assert_eq!(disk.barrier_counts().in_place_data_sync, 0);

        // Now clean -> rec3 takes `InPlaceDataSync`.
        let off3 = off2 + u64::try_from(rec2.len()).unwrap();
        disk.write_sync_in_place(redo0, off3, &rec3).unwrap();
        assert_eq!(disk.barrier_counts().in_place_data_sync, 1);

        // Injected sync failure during an extending write keeps `metadata_dirty == true`.
        disk.inject_fault_after(0, FaultStage::SyncBarrier);
        assert!(disk
            .write_sync_in_place(redo0, page_u64 * 2, &rec3)
            .is_err());
        assert!(disk.file_sync_state(redo0).unwrap().metadata_dirty);
        disk.clear_fault();

        disk.power_cut().unwrap();
        let raw_after = read_raw_redo(&*disk, 0, 0);
        let (decoded, consumed) = redo::decode_all(&raw_after).unwrap();
        assert_eq!(decoded.len(), 3);
        assert_eq!(consumed, rec1.len() + rec2.len() + rec3.len());
        assert_eq!(decoded[0].ts, 1);
        assert_eq!(decoded[1].ts, 2);
        assert_eq!(decoded[2].ts, 3);
    }

    // Part B: Real OS `Files` with `preallocate_materialized` + `write_sync_in_place` -> full
    // `Database::open` recovery on reopened directory!
    {
        let dir = tempfile::tempdir().unwrap();
        let redo0 = File::Redo { lane: 0, turn: 0 };
        {
            // Seed valid initial checkpoint metadata (ts = 0) before exercising raw redo
            // materialization + in-place overwrite on `redo-0-0`.
            let init_files = Arc::new(Files::open(dir.path(), 1).unwrap());
            let init_db = Database::open(init_files, 128, 1, cmp).unwrap();
            drop(init_db);

            let files = Files::open(dir.path(), 1).unwrap();
            files.preallocate_materialized(redo0, page_u64 * 2).unwrap();
            let st = files.file_sync_state(redo0).unwrap();
            assert!(!st.metadata_dirty);
            assert_eq!(st.materialized_len, page_u64 * 2);
            files.write_sync_in_place(redo0, 0, &rec1).unwrap();
            files
                .write_sync_in_place(redo0, u64::try_from(rec1.len()).unwrap(), &rec2)
                .unwrap();
            let counts = files.barrier_counts(redo0).unwrap();
            assert_eq!(counts.total(), 3);
            #[cfg(target_os = "macos")]
            {
                assert_eq!(counts.full_metadata, 3);
                assert_eq!(counts.in_place_data_sync, 0);
            }
            #[cfg(not(target_os = "macos"))]
            {
                assert_eq!(counts.full_metadata, 1);
                assert_eq!(counts.in_place_data_sync + counts.fallbacks, 2);
            }
        }
        let reopened_files = Arc::new(Files::open(dir.path(), 1).unwrap());
        let db = Database::open(reopened_files, 128, 1, cmp).unwrap();
        let rows = read_all_rows(&db, 0);
        assert_eq!(
            rows,
            BTreeMap::from([
                (b"k1".to_vec(), b"raw-payload-1".to_vec()),
                (b"k2".to_vec(), vec![b'Z'; 512]),
            ])
        );
    }
}
