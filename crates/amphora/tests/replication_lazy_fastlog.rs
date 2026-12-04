//! Behavioral tests for Phase 8 Items 8.1 & 8.2 (`docs/CONCURRENCY_DESIGN_PT2.md` §8):
//! - `S8.1.1`: `LazyOrderLoglet` strict linearizability across 10,000 events, 8 shards,
//!   concurrent readers from 3 replicas, and seeded replica kills.
//! - `S8.1.2`: Drain-rate-bounded automatic sealing caps unordered backlog with zero readers.
//! - `S8.2.1`: `ShmBoundedClock`, `SimulatedBoundedClock`, `HuygensClock`, and `LocalHlcClock`
//!   monotonicity under `+500 ms` clock jumps, backward corrections, `DISRUPTED` status, and
//!   expired leases.
//! - `S8.2.2`: `FastPathLoglet` 1-RTT leaderless commits under periodic 100-150 ms packet-drop
//!   blips with 0 leader elections + 2-RTT conflict resolution fallback.
//! - `S8.2.3`: Live `VirtualLogChain` hot-swap `Eager -> FastPathLoglet -> LazyOrderLoglet ->
//!   Eager` under continuous appends with 0 dropped writes and 0 duplicates.
//! - `shm_clock`: Lock-free seqlock `read_interval()` consistency under concurrent writer threads,
//!   OS `mmap` read-only mapping, missing/truncated/stalled fallback, and 0 heap allocations.

#![cfg_attr(
    test,
    allow(
        unsafe_code,
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::indexing_slicing,
        clippy::arithmetic_side_effects,
        clippy::disallowed_macros
    )
)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use amphora::replication::bounded_clock::{
    BoundedClock, HuygensClock, LocalHlcClock, PeerProbeSample, ShmBoundedClock,
    SimulatedBoundedClock, TimeInterval,
};
use amphora::replication::fast_path_log::{
    CommitPath, FastPathConfig, FastPathLoglet, LinkFault, ProposalId,
};
use amphora::replication::lazy_log::{LazyLogConfig, LazyOrderLoglet, LogOrderingMode};
use amphora_engine::LimboError;
use amphora_engine::storage::versioned::disk::Simulated;
use amphora_engine::storage::versioned::resolver::EventBell;
use amphora_engine::storage::versioned::shm_clock::{
    SHM_CLOCK_CELL_BYTES, STATUS_SYNCHRONIZED, ShmClockCell, ShmClockMap, ShmClockStatus,
};
use amphora_engine::storage::versioned::virtual_log::{
    LogPos, Loglet, VirtualLog, VirtualLogChain,
};

struct CountingAlloc;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
}

// SAFETY: delegates all allocations directly to `System`; const-initialized thread-locals have no
// destructors and never allocate.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOCS.try_with(|n| n.set(n.get().saturating_add(1)));
            }
        });
        // SAFETY: forwards caller's valid layout contract unchanged to `System`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` was returned by `System::alloc` with `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

fn count_thread_allocs<T>(f: impl FnOnce() -> T) -> (T, u64) {
    ALLOCS.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    let out = f();
    COUNTING.with(|on| on.set(false));
    let allocs = ALLOCS.with(Cell::get);
    (out, allocs)
}

/// Deterministic xorshift64* PRNG for repeatable fault and schedule seeds.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

fn hang_guard() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

#[test]
fn shm_clock_seqlock_concurrent_writers_mmap_and_zero_allocs() {
    assert_eq!(std::mem::size_of::<ShmClockCell>(), SHM_CLOCK_CELL_BYTES);
    assert_eq!(std::mem::align_of::<ShmClockCell>(), SHM_CLOCK_CELL_BYTES);

    // 1. Concurrent writer threads + lock-free reader zero-tear & zero-alloc verification.
    let cell = Arc::new(ShmClockCell::new_local(
        1_000_000_000,
        1_000_050_000,
        1_010_050_000,
        ShmClockStatus::Synchronized,
    ));
    let done = Arc::new(AtomicBool::new(false));
    let published = Arc::new(AtomicU64::new(0));
    let start = Arc::new(Barrier::new(4));

    std::thread::scope(|s| {
        for w in 0..2u64 {
            let cell = Arc::clone(&cell);
            let done = Arc::clone(&done);
            let published = Arc::clone(&published);
            let start = Arc::clone(&start);
            s.spawn(move || {
                start.wait();
                for step in 1..=20_000u64 {
                    let base = 2_000_000_000u64 + (step * 1000) + (w * 100);
                    let earliest = base;
                    let latest = base + 50_000;
                    let lease = latest + 10_000_000;
                    if cell
                        .publish(earliest, latest, lease, ShmClockStatus::Synchronized)
                        .is_ok()
                    {
                        published.fetch_add(1, Ordering::Relaxed);
                    }
                }
                done.store(true, Ordering::Release);
            });
        }

        let readers: Vec<_> = (0..2)
            .map(|_| {
                let cell = Arc::clone(&cell);
                let done = Arc::clone(&done);
                let start = Arc::clone(&start);
                s.spawn(move || {
                    start.wait();
                    let mut sync_reads = 0u64;
                    let mut last_earliest = 0u64;
                    let mut transitions = 0u64;
                    let (_, allocs) = count_thread_allocs(|| {
                        let mut i = 0u64;
                        while i < 50_000 || (!done.load(Ordering::Acquire) && i < 200_000) {
                            let sample = cell.read_interval();
                            if sample.status == ShmClockStatus::Synchronized {
                                assert_eq!(
                                    sample.latest_ns.checked_sub(sample.earliest_ns),
                                    Some(50_000),
                                    "torn seqlock interval observed: {sample:?}"
                                );
                                assert_eq!(
                                    sample.lease_expiry_ns.checked_sub(sample.latest_ns),
                                    Some(10_000_000),
                                    "torn seqlock lease observed: {sample:?}"
                                );
                                sync_reads += 1;
                                if sample.earliest_ns != last_earliest {
                                    last_earliest = sample.earliest_ns;
                                    transitions += 1;
                                }
                            }
                            i += 1;
                        }
                    });
                    assert_eq!(
                        allocs, 0,
                        "ShmClockCell::read_interval must allocate 0 bytes"
                    );
                    let final_sample = cell.read_interval();
                    assert_eq!(final_sample.status, ShmClockStatus::Synchronized);
                    assert_eq!(final_sample.latest_ns - final_sample.earliest_ns, 50_000);
                    assert!(
                        transitions >= 1,
                        "reader must observe synchronized snapshots"
                    );
                    sync_reads
                })
            })
            .collect();

        let total_sync: u64 = readers.into_iter().map(|h| h.join().unwrap()).sum();
        assert!(
            total_sync > 1000,
            "non-vacuity: expected synchronized reads"
        );
        assert!(
            published.load(Ordering::Acquire) > 1000,
            "non-vacuity: expected concurrent publishes"
        );
    });

    // 2. Real OS read-only mmap round-trip with 0 allocations on read_interval().
    let dir = tempfile::tempdir().unwrap();
    let shm_path = dir.path().join("clockbound.shm");
    let raw = ShmClockCell::encode_bytes(
        42,
        5_000_000_000,
        5_000_040_000,
        5_020_040_000,
        STATUS_SYNCHRONIZED,
    );
    std::fs::write(&shm_path, raw).unwrap();

    let map = ShmClockMap::open_readonly(&shm_path);
    assert!(map.is_mapped(), "valid 64B shm file must OS-mmap read-only");
    let (sample, allocs) = count_thread_allocs(|| map.read_interval());
    assert_eq!(
        allocs, 0,
        "ShmClockMap::read_interval must allocate 0 bytes"
    );
    assert_eq!(sample.status, ShmClockStatus::Synchronized);
    assert_eq!(sample.seq, 42);
    assert_eq!(sample.earliest_ns, 5_000_000_000);
    assert_eq!(sample.latest_ns, 5_000_040_000);
    assert_eq!(sample.lease_expiry_ns, 5_020_040_000);

    // 3. Missing file and truncated file fall back safely without panicking.
    let missing = dir.path().join("does-not-exist.shm");
    assert!(ShmClockMap::try_open_readonly(&missing).is_err());
    let fallback_missing = ShmClockMap::open_readonly(&missing);
    assert!(!fallback_missing.is_mapped());
    assert_eq!(
        fallback_missing.read_interval().status,
        ShmClockStatus::Disrupted
    );

    let trunc_path = dir.path().join("truncated.shm");
    std::fs::write(&trunc_path, [0u8; 16]).unwrap();
    assert!(ShmClockMap::try_open_readonly(&trunc_path).is_err());
    let fallback_trunc = ShmClockMap::open_readonly(&trunc_path);
    assert!(!fallback_trunc.is_mapped());
    assert_eq!(
        fallback_trunc.read_interval().status,
        ShmClockStatus::Disrupted
    );

    // 4. Stalled odd sequence (crashed external writer daemon) terminates cleanly as Disrupted.
    let stalled_path = dir.path().join("stalled.shm");
    let stalled_raw = ShmClockCell::encode_bytes(
        7, // odd = writer crashed mid-update
        9_000_000_000,
        9_000_010_000,
        9_010_010_000,
        STATUS_SYNCHRONIZED,
    );
    std::fs::write(&stalled_path, stalled_raw).unwrap();
    let stalled_map = ShmClockMap::open_readonly(&stalled_path);
    assert!(stalled_map.is_mapped());
    let (stalled_sample, stalled_allocs) = count_thread_allocs(|| stalled_map.read_interval());
    assert_eq!(stalled_allocs, 0);
    assert_eq!(stalled_sample.status, ShmClockStatus::Disrupted);
}

#[test]
fn s8_2_1_clock_step_and_disrupted_lease_safety() {
    // 1. SimulatedBoundedClock backed by real ShmClockCell + ShmBoundedClock.
    let clock = Arc::new(
        SimulatedBoundedClock::new(10_000_000_000, 50_000, 10_000_000)
            .expect("valid simulated clock"),
    );

    let (b0, allocs0) = count_thread_allocs(|| clock.now_bounds());
    assert_eq!(allocs0, 0, "now_bounds must allocate 0 bytes");
    assert_eq!(b0.uncertainty_ns(), 50_000);
    assert!(!clock.is_disrupted());

    clock.advance_ns(1_000_000); // +1 ms healthy advance within 10 ms lease
    let b1 = clock.now_bounds();
    assert!(b0.strictly_before(b1));
    assert_eq!(b1.uncertainty_ns(), 50_000);
    assert!(!clock.is_disrupted());

    // Inject sudden +500 ms forward clock jump!
    let mut prev_ts = clock.next_monotonic_ts();
    clock.inject_clock_jump_ns(500_000_000);
    let jumped = clock.now_bounds();
    assert!(
        clock.detected_steps() >= 1,
        "forward +500 ms jump must be detected"
    );
    assert!(
        clock.is_disrupted(),
        "clock must mark disrupted / widened on sudden +500 ms jump"
    );
    assert!(
        jumped.uncertainty_ns() >= 500_000_000,
        "uncertainty must widen to cover +500 ms step; got {} ns",
        jumped.uncertainty_ns()
    );
    assert!(
        jumped.latest_ns >= prev_ts,
        "latest_ns must remain monotonic on forward jump"
    );

    let ts_after_fwd = clock.next_monotonic_ts();
    assert!(ts_after_fwd > prev_ts);
    prev_ts = ts_after_fwd;

    // Inject sudden -500 ms backward step (NTP step-back): HLC floor MUST prevent regression!
    clock.inject_clock_jump_ns(-500_000_000);
    let after_back = clock.now_bounds();
    assert!(
        after_back.latest_ns >= prev_ts,
        "backward step must never regress latest_ns"
    );
    assert!(after_back.uncertainty_ns() >= 500_000_000);
    let ts_after_back = clock.next_monotonic_ts();
    assert!(ts_after_back > prev_ts);
    prev_ts = ts_after_back;

    // Inject DISRUPTED status and expired lease: commits must stay strictly monotonic.
    clock.set_disrupted(true);
    for _ in 0..200 {
        let (interval, allocs) = count_thread_allocs(|| clock.now_bounds());
        assert_eq!(allocs, 0);
        assert!(clock.is_disrupted());
        assert!(interval.latest_ns >= prev_ts);
        let ts = clock.next_monotonic_ts();
        assert!(
            ts > prev_ts,
            "DISRUPTED clock must preserve strictly monotonic timestamps"
        );
        prev_ts = ts;
    }

    clock.set_disrupted(false);
    clock.expire_lease();
    for _ in 0..200 {
        let interval = clock.now_bounds();
        assert!(
            clock.is_disrupted(),
            "expired lease must keep clock in disrupted/HLC fallback"
        );
        assert!(interval.latest_ns >= prev_ts);
        let ts = clock.next_monotonic_ts();
        assert!(
            ts > prev_ts,
            "expired lease must preserve strictly monotonic timestamps"
        );
        prev_ts = ts;
    }

    // Drive real FastPathLoglet commits across +500 ms jump, -500 ms step, DISRUPTED, and expired lease.
    let log_clock =
        Arc::new(SimulatedBoundedClock::new(20_000_000_000, 40_000, 10_000_000).unwrap());
    let fast = FastPathLoglet::new(
        FastPathConfig {
            replica_count: 3,
            local_replica: 1,
            memory_budget_bytes: 16 << 20,
            max_in_flight_proposals: 64,
        },
        Arc::clone(&log_clock) as Arc<dyn BoundedClock>,
    )
    .unwrap();

    let mut commit_timestamps = Vec::new();
    for i in 0..100u64 {
        match i {
            20 => log_clock.inject_clock_jump_ns(500_000_000),
            40 => log_clock.inject_clock_jump_ns(-500_000_000),
            60 => log_clock.set_disrupted(true),
            80 => {
                log_clock.set_disrupted(false);
                log_clock.expire_lease();
            }
            _ => log_clock.advance_ns(500_000),
        }
        let receipt = fast
            .append_from_replica(
                1 + (i % 3),
                Some(b"shared-key"),
                format!("v-{i}").as_bytes(),
            )
            .unwrap();
        commit_timestamps.push(receipt.commit_ts_ns);
    }
    assert!(
        commit_timestamps.windows(2).all(|w| w[0] < w[1]),
        "0 out-of-order commits allowed across clock steps & DISRUPTED leases"
    );

    // 2. Direct ShmBoundedClock from ShmClockCell verifies direct zero-alloc path too.
    let raw_cell = Arc::new(ShmClockCell::new_local(
        30_000_000_000,
        30_000_020_000,
        30_010_020_000,
        ShmClockStatus::Synchronized,
    ));
    let shm_clock = ShmBoundedClock::from_cell(Arc::clone(&raw_cell));
    let (direct_b, direct_allocs) = count_thread_allocs(|| shm_clock.now_bounds());
    assert_eq!(direct_allocs, 0);
    assert_eq!(
        direct_b,
        TimeInterval::new(30_000_000_000, 30_000_020_000).unwrap()
    );

    // 3. HuygensClock software peer-probe outlier rejection and monotonic floor.
    let huygens = HuygensClock::new(1_000_000_000, 9).unwrap();
    // 5 clean probes: peer is +200_000 ns ahead of local, RTT = 20_000 ns (half_rtt = 10_000 ns).
    for k in 0..5u64 {
        let t1 = 1_000_000_000 + k * 100_000;
        let sample = PeerProbeSample::new(t1, t1 + 210_000, t1 + 210_000, t1 + 20_000).unwrap();
        huygens.record_probe(sample).unwrap();
    }
    // 4 heavy queueing outlier probes: asymmetric +50 ms queueing delay on forward leg!
    let mut last_cal = None;
    for k in 0..4u64 {
        let t1 = 1_001_000_000 + k * 100_000;
        let sample =
            PeerProbeSample::new(t1, t1 + 50_210_000, t1 + 50_210_000, t1 + 50_020_000).unwrap();
        last_cal = Some(huygens.record_probe(sample).unwrap());
    }
    let cal = last_cal.unwrap();
    assert!(
        cal.rejected_outliers >= 4,
        "Huygens must reject high-RTT queueing outliers; got {cal:?}"
    );
    assert!(
        (cal.offset_ns - 200_000).abs() <= 15_000,
        "calibrated offset must resist +50 ms queueing outliers; got {cal:?}"
    );
    assert!(
        cal.uncertainty_ns <= 25_000,
        "uncertainty must stay tight after outlier rejection; got {cal:?}"
    );
    let (h_bounds, h_allocs) = count_thread_allocs(|| huygens.now_bounds());
    assert_eq!(
        h_allocs, 0,
        "HuygensClock::now_bounds must allocate 0 bytes"
    );
    assert!(h_bounds.earliest_ns <= h_bounds.latest_ns);

    // 4. LocalHlcClock pure fallback (epsilon == 0 locally, strictly monotonic).
    let local = LocalHlcClock::new(500);
    let (l0, l_allocs) = count_thread_allocs(|| local.now_bounds());
    assert_eq!(l_allocs, 0);
    assert_eq!(l0.uncertainty_ns(), 0);
    assert_eq!(local.advance_ns(100).unwrap(), 500); // backward physical time must not regress
    let t1 = local.next_monotonic_ts();
    let t2 = local.next_monotonic_ts();
    assert!(t1 >= 500 && t2 > t1);
}

#[test]
fn s8_1_1_lazy_log_linearizability_across_concurrent_readers_and_replica_kills() {
    const TOTAL_EVENTS: usize = 10_000;
    const SHARDS: u16 = 8;
    const REPLICAS_PER_SHARD: usize = 3;
    const WRITER_THREADS: usize = 4;
    const EVENTS_PER_WRITER: usize = TOTAL_EVENTS / WRITER_THREADS;

    let log = Arc::new(
        LazyOrderLoglet::new(LazyLogConfig {
            mode: LogOrderingMode::LazyOnRead,
            shard_count: SHARDS,
            replicas_per_shard: REPLICAS_PER_SHARD,
            memory_budget_bytes: 64 << 20,
            target_seal_ns: 50_000_000,
            initial_seal_bytes_per_sec: None,
        })
        .unwrap(),
    );

    let done_writing = Arc::new(AtomicBool::new(false));
    let observed_by_readers = Arc::new(AtomicU64::new(0));
    let kill_progress = Arc::new(AtomicU64::new(0));

    let acked_payloads: BTreeSet<Vec<u8>> = std::thread::scope(|s| {
        // 1. Spawn 4 concurrent writers ingesting 10,000 events across 8 shards.
        let writer_handles: Vec<_> = (0..WRITER_THREADS)
            .map(|w| {
                let log = Arc::clone(&log);
                let kill_progress = Arc::clone(&kill_progress);
                s.spawn(move || {
                    let mut rng = Rng::new(0x8110_0000 + (w as u64) + 1);
                    let mut local_acked = Vec::with_capacity(EVENTS_PER_WRITER);
                    for i in 0..EVENTS_PER_WRITER {
                        let shard = u16::try_from(rng.next_u64() % u64::from(SHARDS)).unwrap();
                        let hlc = ((i as u64) + 1) * 16 + (w as u64) + 1;
                        let payload = format!("w{w}-i{i:04}-s{shard}").into_bytes();
                        let ticket = log.append_unordered(shard, &payload, hlc).unwrap();
                        assert_eq!(ticket.shard, shard);
                        assert!(ticket.local_seq >= 1);
                        local_acked.push(payload);
                        kill_progress.fetch_add(1, Ordering::Relaxed);
                    }
                    local_acked
                })
            })
            .collect();

        // 2. Nemesis thread: kill exactly 1 replica per shard at seeded steps while writers run.
        let nemesis_log = Arc::clone(&log);
        let nemesis_progress = Arc::clone(&kill_progress);
        let nemesis_done = Arc::clone(&done_writing);
        let nemesis = s.spawn(move || {
            let mut rng = Rng::new(0xDEAD_BEEF_8110);
            let mut killed_shards = 0u16;
            for shard in 0..SHARDS {
                let trigger_at = u64::from(shard + 1) * 900;
                while nemesis_progress.load(Ordering::Relaxed) < trigger_at
                    && !nemesis_done.load(Ordering::Acquire)
                {
                    std::thread::yield_now();
                }
                let victim = usize::try_from(rng.next_u64() % (REPLICAS_PER_SHARD as u64)).unwrap();
                nemesis_log.kill_shard_replica(shard, victim).unwrap();
                assert_eq!(
                    nemesis_log.surviving_replicas_for_shard(shard).unwrap(),
                    REPLICAS_PER_SHARD - 1
                );
                killed_shards += 1;
            }
            killed_shards
        });

        // 3. Concurrently fire readers from all 3 cluster replicas, checking prefix agreement.
        let reader_handles: Vec<_> = (0..REPLICAS_PER_SHARD)
            .map(|replica_id| {
                let log = Arc::clone(&log);
                let done = Arc::clone(&done_writing);
                let obs = Arc::clone(&observed_by_readers);
                s.spawn(move || {
                    let mut last_seen_len = 0usize;
                    let mut prefix_snapshots = Vec::new();
                    while !done.load(Ordering::Acquire) {
                        let recs = log.read_from_replica(replica_id, LogPos(0)).unwrap();
                        assert!(
                            recs.len() >= last_seen_len,
                            "replica {replica_id} log shrank: {} < {last_seen_len}",
                            recs.len()
                        );
                        last_seen_len = recs.len();
                        if !recs.is_empty() {
                            obs.fetch_add(1, Ordering::Relaxed);
                            if prefix_snapshots.len() < 4 {
                                prefix_snapshots.push(recs.len());
                            }
                        }
                        if last_seen_len >= TOTAL_EVENTS {
                            break;
                        }
                    }
                    prefix_snapshots
                })
            })
            .collect();

        let mut all_acked = BTreeSet::new();
        for h in writer_handles {
            for p in h.join().unwrap() {
                assert!(all_acked.insert(p), "duplicate test payload generated");
            }
        }
        done_writing.store(true, Ordering::Release);

        let killed = nemesis.join().unwrap();
        assert_eq!(killed, SHARDS, "must kill 1 replica in every shard");

        for h in reader_handles {
            let _ = h.join().unwrap();
        }
        all_acked
    });

    assert_eq!(acked_payloads.len(), TOTAL_EVENTS);
    assert!(
        observed_by_readers.load(Ordering::Acquire) > 0,
        "non-vacuity: concurrent readers must have observed live seals"
    );

    // Final linearizability check across all 3 cluster replicas: ONE identical total order.
    let r0 = log.read_from_replica(0, LogPos(0)).unwrap();
    let r1 = log.read_from_replica(1, LogPos(0)).unwrap();
    let r2 = log.read_from_replica(2, LogPos(0)).unwrap();

    assert_eq!(r0.len(), TOTAL_EVENTS);
    assert_eq!(r0, r1, "replica 0 and replica 1 diverged!");
    assert_eq!(r1, r2, "replica 1 and replica 2 diverged!");

    let positions: Vec<u64> = r0.iter().map(|r| r.pos.0).collect();
    assert_eq!(
        positions,
        (1..=(TOTAL_EVENTS as u64)).collect::<Vec<_>>(),
        "global positions must be contiguous 1..=10_000"
    );
    assert!(
        r0.windows(2).all(|w| w[0].hlc_ts < w[1].hlc_ts),
        "ordered total log must have strictly increasing HLC timestamps"
    );

    let observed_set: BTreeSet<Vec<u8>> = r0.iter().map(|r| r.payload.clone()).collect();
    assert_eq!(
        observed_set, acked_payloads,
        "every acknowledged event must appear exactly once with 0 losses"
    );

    // Killing a second replica on shard 0 loses shard quorum -> writes must fail typed, never drop.
    for victim in 0..REPLICAS_PER_SHARD {
        let _ = log.kill_shard_replica(0, victim);
        if log.surviving_replicas_for_shard(0).unwrap() < 2 {
            break;
        }
    }
    let quorum_loss_err = log.append_unordered(0, b"no-quorum", 999_999_999);
    assert!(
        matches!(quorum_loss_err, Err(LimboError::Busy)),
        "quorum loss must refuse typed Busy, got {quorum_loss_err:?}"
    );
}

#[test]
fn s8_1_2_bounded_auto_seal_prevents_backlog_cliff() {
    // Tight drain-rate budget: target seal latency 1 ms at 8 MB/s -> max_unordered_bytes = 8_000 B.
    let target_seal_ns = 1_000_000u64;
    let initial_bw = 8_000_000u64; // 8 MB/s
    let memory_budget = 64 << 20;
    let entry_payload = vec![b'x'; 256];

    let log = LazyOrderLoglet::new(LazyLogConfig {
        mode: LogOrderingMode::LazyOnRead,
        shard_count: 8,
        replicas_per_shard: 3,
        memory_budget_bytes: memory_budget,
        target_seal_ns,
        initial_seal_bytes_per_sec: Some(initial_bw),
    })
    .unwrap();

    // Derived initial bound: 8_000_000 * 1_000_000 / 1_000_000_000 = 8_000 bytes.
    assert_eq!(log.max_unordered_bytes(), 8_000);

    // Feed a deterministic measured seal bandwidth of 8 MB/s after seals so host CPU speed cannot
    // hide the drain bound. Also test tight memory_budget cap separately below.
    let burst_count = 2_000u64;
    for i in 0..burst_count {
        let shard = u16::try_from(i % 8).unwrap();
        log.append_unordered(shard, &entry_payload, i + 1).unwrap();
        // Keep simulated slow-disk bandwidth observation in play so auto-seal bound stays tight.
        log.observe_seal_bandwidth(8_000, 1_000_000);
    }

    let before_read = log.stats();
    assert!(
        before_read.auto_seals >= 10,
        "non-vacuity: auto-sealing must fire repeatedly during burst with 0 readers; stats={before_read:?}"
    );
    assert!(
        before_read.unordered_bytes <= before_read.max_unordered_bytes + 512,
        "unordered backlog must stay bounded before first read; stats={before_read:?}"
    );
    assert!(
        before_read.ordered_frontier > 0,
        "auto-sealing must advance ordered_frontier before any reader arrives"
    );

    // Immediate read must seal only the small bounded tail, never the entire 512 KiB burst!
    let records = log.read_durable(LogPos(0)).unwrap();
    assert_eq!(records.len(), usize::try_from(burst_count).unwrap());

    let after_read = log.stats();
    assert_eq!(after_read.unordered_bytes, 0);
    assert_eq!(after_read.ordered_frontier, burst_count);
    assert!(
        after_read.last_seal_bytes <= before_read.max_unordered_bytes + 512,
        "immediate read must seal only bounded tail, not full burst; last_seal_bytes={}, bound={}",
        after_read.last_seal_bytes,
        before_read.max_unordered_bytes
    );

    // Verify dynamic tightening: when seal bandwidth drops 4x (to 2 MB/s), max_unordered_bytes
    // shrinks 4x automatically without any picked constants.
    for _ in 0..32 {
        log.observe_seal_bandwidth(2_000, 1_000_000);
    }
    assert!(
        log.max_unordered_bytes() < 4_000,
        "slower seal bandwidth must tighten max_unordered_bytes; got {}",
        log.max_unordered_bytes()
    );
}

#[test]
fn s8_2_2_fast_path_blip_immunity_1rtt_and_2rtt_conflict_fallback() {
    let clock = Arc::new(SimulatedBoundedClock::new(1_000_000_000, 50_000, 50_000_000).unwrap());
    let fast = FastPathLoglet::new(
        FastPathConfig {
            replica_count: 3,
            local_replica: 1,
            memory_budget_bytes: 32 << 20,
            max_in_flight_proposals: 64,
        },
        Arc::clone(&clock) as Arc<dyn BoundedClock>,
    )
    .unwrap();

    assert_eq!(fast.replica_count(), 3);
    assert_eq!(fast.quorum_size(), 2);

    // Periodic 100-150 ms packet-drop blips rotating across all 3 regions (1=EU, 2=US, 3=AP).
    let mut expected_payloads = Vec::new();
    let blip_durations_ns = [100_000_000u64, 125_000_000, 150_000_000];

    for round in 0..3u64 {
        let blipped = (round % 3) + 1;
        let duration = blip_durations_ns[usize::try_from(round).unwrap()];
        let until_ns = fast.inject_replica_blip(blipped, duration).unwrap();
        assert_eq!(
            fast.link_fault(blipped).unwrap(),
            LinkFault::PacketDrop { until_ns }
        );

        // Blipped replica cannot form quorum itself -> typed Busy, 0 leader elections!
        let blipped_err = fast.append_from_replica(blipped, None, b"cannot-reach-quorum");
        assert!(
            matches!(blipped_err, Err(LimboError::Busy)),
            "blipped replica must fail typed Busy, got {blipped_err:?}"
        );

        // Both healthy regions commit unconflicted writes in 1 logical quorum RTT with 0 elections.
        for step in 0..20u64 {
            clock.advance_ns(2_000_000); // +2 ms (still well inside 100-150 ms blip)
            let healthy_regions: Vec<u64> = (1..=3).filter(|&r| r != blipped).collect();
            let origin = healthy_regions[usize::try_from(step % 2).unwrap()];
            let key = format!("r{round}-s{step}-k{origin}");
            let payload = format!("unconflicted-{round}-{step}-from-{origin}").into_bytes();
            let receipt = fast
                .append_from_replica(origin, Some(key.as_bytes()), &payload)
                .unwrap();
            assert_eq!(
                receipt.round_trips, 1,
                "unconflicted write from region {origin} during blip on {blipped} must commit in 1 RTT"
            );
            assert_eq!(receipt.path, CommitPath::FastPathOneRtt);
            assert_eq!(receipt.origin_replica, origin);
            expected_payloads.push(payload);
        }

        // Advance past the 100-150 ms blip -> Autobahn dissemination lanes catch up automatically.
        clock.advance_ns(duration);
        let synced = fast.sync_all_healthy_replicas().unwrap();
        assert!(
            synced > 0,
            "non-vacuity: recovered replica {blipped} must catch up missed lane entries"
        );
        assert_eq!(fast.link_fault(blipped).unwrap(), LinkFault::Healthy);

        let r1 = fast.read_replica_durable(1, LogPos(0)).unwrap();
        let r2 = fast.read_replica_durable(2, LogPos(0)).unwrap();
        let r3 = fast.read_replica_durable(3, LogPos(0)).unwrap();
        assert_eq!(r1, r2);
        assert_eq!(r2, r3);
    }

    // Concurrent conflicting writes on the SAME key from EU (1) and US (2) trigger 2-RTT fallback.
    clock.advance_ns(1_000_000);
    let p_eu = fast
        .propose_from_replica(1, Some(b"hot-account"), b"eu-debit-10")
        .unwrap();
    let p_us = fast
        .propose_from_replica(2, Some(b"hot-account"), b"us-debit-20")
        .unwrap();
    let r_eu = fast.commit_proposal(p_eu).unwrap();
    let r_us = fast.commit_proposal(p_us).unwrap();
    assert_eq!(r_eu.round_trips, 1);
    assert_eq!(
        r_us.round_trips, 2,
        "concurrent key conflict must fall back to 2-RTT Accept"
    );
    assert_eq!(r_us.path, CommitPath::SlowPathTwoRtt);
    expected_payloads.push(b"eu-debit-10".to_vec());
    expected_payloads.push(b"us-debit-20".to_vec());

    // Subsequent unconflicted write immediately returns to 1-RTT fast path.
    clock.advance_ns(1_000_000);
    let after_conflict = fast
        .append_from_replica(3, Some(b"cold-account"), b"ap-write")
        .unwrap();
    assert_eq!(after_conflict.round_trips, 1);
    assert_eq!(after_conflict.path, CommitPath::FastPathOneRtt);
    expected_payloads.push(b"ap-write".to_vec());

    let metrics = fast.metrics();
    assert_eq!(
        metrics.leader_elections, 0,
        "FastPathLoglet must incur 0 leader elections across all blips"
    );
    assert!(
        metrics.dropped_packets > 0,
        "non-vacuity: blips dropped packets"
    );
    assert!(
        metrics.lane_catchups > 0,
        "non-vacuity: Autobahn lane catchups ran"
    );
    assert!(metrics.fast_path_commits >= 62);
    assert!(metrics.slow_path_commits >= 1);

    let r1 = fast.read_replica_durable(1, LogPos(0)).unwrap();
    let r2 = fast.read_replica_durable(2, LogPos(0)).unwrap();
    let r3 = fast.read_replica_durable(3, LogPos(0)).unwrap();
    assert_eq!(r1, r2);
    assert_eq!(r2, r3);
    let got_payloads: Vec<Vec<u8>> = r1.iter().map(|r| r.payload.clone()).collect();
    assert_eq!(got_payloads, expected_payloads);
    assert!(r1.windows(2).all(|w| w[0].hlc_ts < w[1].hlc_ts));
}

#[test]
fn s8_2_3_live_virtual_log_hot_swap_under_continuous_appends() {
    // Live VirtualLogChain hot-swap:
    //   0: Eager engine Loglet (on Simulated disk)
    //   1: FastPathLoglet (1-RTT leaderless)
    //   2: LazyOrderLoglet (LazyOnRead 4-shard)
    //   3: Eager LazyOrderLoglet (Eager)
    let disk = Simulated::new(0x823, 1).unwrap();
    let eager_start = Loglet::open(&disk, 0, 16 << 20).unwrap();

    let clock = Arc::new(SimulatedBoundedClock::new(100_000_000, 20_000, 10_000_000).unwrap());
    let fast_loglet = FastPathLoglet::new(
        FastPathConfig {
            replica_count: 3,
            local_replica: 1,
            memory_budget_bytes: 16 << 20,
            max_in_flight_proposals: 64,
        },
        Arc::clone(&clock) as Arc<dyn BoundedClock>,
    )
    .unwrap();

    let lazy_loglet = LazyOrderLoglet::new(LazyLogConfig {
        mode: LogOrderingMode::LazyOnRead,
        shard_count: 4,
        replicas_per_shard: 3,
        memory_budget_bytes: 16 << 20,
        target_seal_ns: 10_000_000,
        initial_seal_bytes_per_sec: None,
    })
    .unwrap();

    let eager_end = LazyOrderLoglet::new(LazyLogConfig {
        mode: LogOrderingMode::Eager,
        shard_count: 4,
        replicas_per_shard: 3,
        memory_budget_bytes: 16 << 20,
        target_seal_ns: 10_000_000,
        initial_seal_bytes_per_sec: None,
    })
    .unwrap();

    let chain = VirtualLogChain::new(&eager_start, 4).unwrap();
    let written_count = AtomicU64::new(0);
    let swap_stage = AtomicU64::new(0);
    let progress_bell = EventBell::new();
    let hlc_gen = AtomicU64::new(1000);
    let stop = AtomicBool::new(false);

    let (expected, boundaries): (BTreeMap<u64, Vec<u8>>, [LogPos; 3]) = std::thread::scope(|s| {
        // Continuous writer appending monotonically stamped payloads across every live hot-swap.
        // Stage fences keep each reconfigure racing concurrently with 40 in-flight appends while
        // preventing fast scheduling from finishing all 400 appends before a swap runs.
        let writer = s.spawn(|| {
            let mut map = BTreeMap::new();
            for seq in 1..=400u64 {
                let required_stage = match seq {
                    121..=220 => 1,
                    221..=320 => 2,
                    321..=400 => 3,
                    _ => 0,
                };
                while swap_stage.load(Ordering::Acquire) < required_stage {
                    let epoch = progress_bell.epoch();
                    if swap_stage.load(Ordering::Acquire) >= required_stage {
                        break;
                    }
                    let _ = progress_bell.wait_until(epoch, hang_guard());
                }
                let payload = format!("hot-swap-entry-{seq:04}").into_bytes();
                let hlc = hlc_gen.fetch_add(10, Ordering::SeqCst);
                let ticket = chain.append(&payload, hlc).unwrap();
                let pos = chain.await_durable(ticket, hang_guard()).unwrap();
                assert!(
                    map.insert(pos.0, payload).is_none(),
                    "duplicate LogPos assigned across hot-swap: {pos:?}"
                );
                written_count.store(seq, Ordering::Release);
                let _ = progress_bell.ring_all();
            }
            stop.store(true, Ordering::Release);
            let _ = progress_bell.ring_all();
            map
        });

        let wait_written = |target: u64| {
            while written_count.load(Ordering::Acquire) < target && !stop.load(Ordering::Acquire) {
                let epoch = progress_bell.epoch();
                if written_count.load(Ordering::Acquire) >= target || stop.load(Ordering::Acquire) {
                    break;
                }
                let _ = progress_bell.wait_until(epoch, hang_guard());
            }
        };

        // Swap 1: Eager -> FastPathLoglet
        wait_written(80);
        let l1 = chain.reconfigure(&fast_loglet).unwrap();
        swap_stage.store(1, Ordering::Release);
        let _ = progress_bell.ring_all();

        // Swap 2: FastPathLoglet -> LazyOrderLoglet (LazyOnRead)
        wait_written(180);
        let l2 = chain.reconfigure(&lazy_loglet).unwrap();
        swap_stage.store(2, Ordering::Release);
        let _ = progress_bell.ring_all();

        // Swap 3: LazyOrderLoglet -> Eager
        wait_written(280);
        let l3 = chain.reconfigure(&eager_end).unwrap();
        swap_stage.store(3, Ordering::Release);
        let _ = progress_bell.ring_all();

        let map = writer.join().unwrap();
        (map, [l1, l2, l3])
    });

    assert_eq!(expected.len(), 400);
    assert!(boundaries[0].0 > 0, "swap 1 must occur mid-stream");
    assert!(boundaries[1].0 > boundaries[0].0, "swap 2 must advance log");
    assert!(boundaries[2].0 > boundaries[1].0, "swap 3 must advance log");

    // Sealed earlier loglets refuse late appends with ReadOnly.
    assert!(matches!(
        eager_start.append(b"late", 999_999_999),
        Err(LimboError::ReadOnly)
    ));
    assert!(matches!(
        fast_loglet.append(b"late", 999_999_999),
        Err(LimboError::ReadOnly)
    ));
    assert!(matches!(
        lazy_loglet.append(b"late", 999_999_999),
        Err(LimboError::ReadOnly)
    ));

    // Read the entire unified VirtualLogChain from position 0: 0 drops, 0 duplicates!
    let all_records = chain.read_durable(LogPos(0)).unwrap();
    assert_eq!(all_records.len(), 400);
    for (idx, rec) in all_records.iter().enumerate() {
        let pos = (idx as u64) + 1;
        assert_eq!(rec.pos, LogPos(pos));
        assert_eq!(
            expected.get(&pos).map(Vec::as_slice),
            Some(rec.payload.as_slice()),
            "payload mismatch at global pos {pos}"
        );
    }
    assert!(all_records.windows(2).all(|w| w[0].hlc_ts < w[1].hlc_ts));

    // Verify every replica of FastPathLoglet and LazyOrderLoglet agrees 100% identically!
    let fp_r1 = fast_loglet.read_replica_durable(1, LogPos(0)).unwrap();
    let fp_r2 = fast_loglet.read_replica_durable(2, LogPos(0)).unwrap();
    let fp_r3 = fast_loglet.read_replica_durable(3, LogPos(0)).unwrap();
    assert_eq!(fp_r1, fp_r2);
    assert_eq!(fp_r2, fp_r3);
    assert_eq!(
        fp_r1.len(),
        usize::try_from(boundaries[1].0 - boundaries[0].0).unwrap()
    );

    let lz_r0 = lazy_loglet.read_from_replica(0, LogPos(0)).unwrap();
    let lz_r1 = lazy_loglet.read_from_replica(1, LogPos(0)).unwrap();
    let lz_r2 = lazy_loglet.read_from_replica(2, LogPos(0)).unwrap();
    assert_eq!(lz_r0, lz_r1);
    assert_eq!(lz_r1, lz_r2);
    assert_eq!(
        lz_r0.len(),
        usize::try_from(boundaries[2].0 - boundaries[1].0).unwrap()
    );

    // Compaction fence verification across the chained loglets.
    assert!(
        matches!(
            chain.compact_through(LogPos(10)),
            Err(LimboError::InvalidArgument(_))
        ),
        "compaction past materialized fence must be refused"
    );
    chain.note_materialized(LogPos(200));
    chain.compact_through(LogPos(200)).unwrap();
    assert_eq!(chain.durable_pos(), LogPos(400));
    assert!(chain.last_hlc().unwrap() >= 4000);
}

#[test]
fn lazy_and_fastpath_bounds_conflicts_and_compaction_recovery() {
    // 1. LazyOrderLoglet cross-shard conflict key triggers immediate lazy-seal barrier.
    let lazy = LazyOrderLoglet::new(LazyLogConfig {
        mode: LogOrderingMode::LazyOnRead,
        shard_count: 4,
        replicas_per_shard: 3,
        memory_budget_bytes: 1024,
        target_seal_ns: 10_000_000,
        initial_seal_bytes_per_sec: None,
    })
    .unwrap();
    let t1 = lazy
        .append_unordered_keyed(0, Some(b"acct:42"), &[b'a'; 256], 10)
        .unwrap();
    assert_eq!(t1.shard, 0);
    assert_eq!(lazy.ordered_frontier(), LogPos(0));

    let t2 = lazy
        .append_unordered_keyed(1, Some(b"acct:42"), &[b'b'; 256], 20)
        .unwrap();
    assert_eq!(t2.shard, 1);
    assert!(
        lazy.ordered_frontier().0 >= 1,
        "cross-shard conflict key must trigger lazy-seal barrier"
    );

    // Fill remaining memory budget and assert typed MemoryBudget refusal, then compact to recover.
    let _ = lazy.seal_barrier().unwrap();
    lazy.append_unordered(2, &[b'c'; 512], 30).unwrap();
    let over = lazy.append_unordered(3, &[b'd'; 256], 40);
    assert!(
        matches!(over, Err(LimboError::MemoryBudget(_))),
        "exceeding memory_budget_bytes must refuse typed MemoryBudget; got {over:?}"
    );
    let sealed_pos = lazy.seal_barrier().unwrap();
    // Compaction past materialized fence is refused; materializing and compacting frees room.
    assert!(matches!(
        lazy.compact_through(sealed_pos),
        Err(LimboError::InvalidArgument(_))
    ));
    lazy.note_materialized(sealed_pos);
    lazy.compact_through(sealed_pos).unwrap();
    lazy.append_unordered(3, &[b'd'; 256], 40)
        .expect("compaction must free budget for new appends");

    // 2. FastPathLoglet: reverse-order conflict commit, in-flight bound, budget bound, lane seqs.
    let clock = Arc::new(SimulatedBoundedClock::new(50_000_000, 10_000, 10_000_000).unwrap());
    let fast = FastPathLoglet::new(
        FastPathConfig {
            replica_count: 3,
            local_replica: 1,
            memory_budget_bytes: 512,
            max_in_flight_proposals: 2,
        },
        Arc::clone(&clock) as Arc<dyn BoundedClock>,
    )
    .unwrap();

    let p1 = fast
        .propose_from_replica(1, Some(b"k-rev"), &[1u8; 128])
        .unwrap();
    let p2 = fast
        .propose_from_replica(2, Some(b"k-rev"), &[2u8; 128])
        .unwrap();
    // Exceeding max_in_flight_proposals (2) must return typed Busy.
    assert!(matches!(
        fast.propose_from_replica(3, Some(b"k-other"), &[3u8; 64]),
        Err(LimboError::Busy)
    ));
    // Commit in reverse order (p2 first, then p1): BOTH must observe conflict and use 2-RTT!
    let r2 = fast.commit_proposal(p2).unwrap();
    let r1 = fast.commit_proposal(p1).unwrap();
    assert_eq!(r2.path, CommitPath::SlowPathTwoRtt);
    assert_eq!(r1.path, CommitPath::SlowPathTwoRtt);
    assert!(r1.commit_ts_ns > r2.commit_ts_ns);
    assert!(fast.replica_lane_seq(1).unwrap() >= 1);
    assert!(fast.replica_lane_seq(2).unwrap() >= 1);

    // Budget exhaustion -> typed MemoryBudget, then compaction frees room.
    let too_big = fast.append_from_replica(3, Some(b"k-big"), &[9u8; 300]);
    assert!(matches!(too_big, Err(LimboError::MemoryBudget(_))));
    fast.note_materialized(r1.pos);
    fast.compact_through(r1.pos).unwrap();
    clock.advance_ns(1_000_000);
    let recovered = fast
        .append_from_replica(3, Some(b"k-big"), &[9u8; 300])
        .expect("compaction must free fast-path memory budget");
    assert_eq!(recovered.round_trips, 1);

    // 3. ShmBoundedClock::open_readonly safe fallback on missing shm file.
    let dir = tempfile::tempdir().unwrap();
    let missing_clock = ShmBoundedClock::open_readonly(&dir.path().join("absent.shm"));
    let i0 = missing_clock.now_bounds();
    let i1 = missing_clock.now_bounds();
    assert!(missing_clock.is_disrupted());
    assert!(i1.latest_ns > i0.latest_ns);
}

/// Requirement: S8.1.1 / AC-T1.8.5 / AC-T1.8.6.
/// Do: issue non-rising `VirtualLog::append`, out-of-order `append_unordered`, and multi-shard
/// `VirtualLog::append` across interleaved seals on `LazyOrderLoglet` (`LazyOnRead`).
/// Expect: non-rising `VirtualLog::append` is refused with `InvalidArgument` without durable
/// mutation, `append_unordered` seals in real-time ingest order, and every `LogPos` ticket names
/// its own payload.
#[test]
fn r1_lazy_on_read_real_time_order_ticket_positions_and_rising_hlc() {
    // 1. VirtualLog::append in LazyOnRead enforces strictly rising hlc_ts (matching virtual_log.rs
    //    and Eager mode) and refuses non-rising timestamps without mutating durable state.
    let log = LazyOrderLoglet::new(LazyLogConfig {
        mode: LogOrderingMode::LazyOnRead,
        shard_count: 2,
        replicas_per_shard: 3,
        memory_budget_bytes: 1 << 20,
        target_seal_ns: 1_000_000,
        initial_seal_bytes_per_sec: None,
    })
    .unwrap();
    let t_w2 = log.append(b"W2", 101).unwrap();
    let p_w2 = log.await_durable(t_w2, hang_guard()).unwrap();
    assert_eq!(p_w2, LogPos(1));

    let non_rising = log.append(b"W1", 100);
    assert!(
        matches!(non_rising, Err(LimboError::InvalidArgument(_))),
        "LazyOnRead VirtualLog::append must refuse non-rising HLC; got {non_rising:?}"
    );
    assert_eq!(log.durable_pos(), LogPos(1));

    let t_w3 = log.append(b"W3", 102).unwrap();
    let p_w3 = log.await_durable(t_w3, hang_guard()).unwrap();
    assert_eq!(p_w3, LogPos(2));

    let recs = log.read_durable(LogPos(0)).unwrap();
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].pos, p_w2);
    assert_eq!(recs[0].payload, b"W2");
    assert_eq!(recs[1].pos, p_w3);
    assert_eq!(recs[1].payload, b"W3");
    assert!(recs[0].hlc_ts < recs[1].hlc_ts);

    // 2. append_unordered across shards with out-of-order HLCs still seals in real-time ingest
    //    (durable_seq) order so a write that completed first is NEVER ordered after a later write.
    let unordered = LazyOrderLoglet::new(LazyLogConfig {
        mode: LogOrderingMode::LazyOnRead,
        shard_count: 2,
        replicas_per_shard: 3,
        memory_budget_bytes: 1 << 20,
        target_seal_ns: 1_000_000,
        initial_seal_bytes_per_sec: None,
    })
    .unwrap();
    unordered.append_unordered(0, b"W2", 101).unwrap();
    unordered.append_unordered(1, b"W1", 100).unwrap();
    let sealed = unordered.read_durable(LogPos(0)).unwrap();
    assert_eq!(sealed.len(), 2);
    assert_eq!(sealed[0].pos, LogPos(1));
    assert_eq!(sealed[0].payload, b"W2");
    assert_eq!(sealed[1].pos, LogPos(2));
    assert_eq!(sealed[1].payload, b"W1");
    assert!(
        sealed[0].hlc_ts < sealed[1].hlc_ts,
        "sealed HLC timestamps must stay strictly rising: {sealed:?}"
    );

    // 3. Multi-shard VirtualLog::append across interleaved seals: every returned LogPos ticket
    //    must always point to its exact own payload.
    let multi = LazyOrderLoglet::new(LazyLogConfig {
        mode: LogOrderingMode::LazyOnRead,
        shard_count: 4,
        replicas_per_shard: 3,
        memory_budget_bytes: 1 << 20,
        target_seal_ns: 1_000_000,
        initial_seal_bytes_per_sec: None,
    })
    .unwrap();
    let mut ticket_map = BTreeMap::new();
    for seq in 1..=64u64 {
        let payload = format!("ticket-owned-{seq:03}").into_bytes();
        let ticket = multi.append(&payload, seq * 10).unwrap();
        let pos = multi.await_durable(ticket, hang_guard()).unwrap();
        assert_eq!(pos, LogPos(seq));
        assert!(ticket_map.insert(pos.0, payload).is_none());
        if seq % 11 == 0 {
            let _ = multi.seal_barrier().unwrap();
        }
    }
    let all = multi.read_durable(LogPos(0)).unwrap();
    assert_eq!(all.len(), 64);
    for rec in all {
        assert_eq!(
            ticket_map.get(&rec.pos.0).map(Vec::as_slice),
            Some(rec.payload.as_slice()),
            "ticket position {:?} held wrong record",
            rec.pos
        );
    }
}

/// Requirement: S8.1.1 / S8.1.2 / AC-T1.8.5.
/// Do: kill a majority on shard 1, then append in `Eager` mode and in `LazyOnRead` auto-seal mode.
/// Expect: `Eager` refuses atomically with `Busy` and 0 durable/HLC mutation (safe to retry);
/// `LazyOnRead` returns the durable shard-0 ticket instead of reporting auto-seal `Busy` as a
/// write refusal.
#[test]
fn r2_eager_quorum_loss_refuses_atomically_without_durable_leak() {
    let eager = LazyOrderLoglet::new(LazyLogConfig {
        mode: LogOrderingMode::Eager,
        shard_count: 2,
        replicas_per_shard: 3,
        memory_budget_bytes: 1 << 20,
        target_seal_ns: 1_000_000,
        initial_seal_bytes_per_sec: None,
    })
    .unwrap();
    eager.kill_shard_replica(1, 0).unwrap();
    eager.kill_shard_replica(1, 1).unwrap();

    let before = eager.durable_pos();
    let first = eager.append(b"X", 10);
    assert!(
        matches!(first, Err(LimboError::Busy)),
        "Eager append with a quorum-less shard must return Busy; got {first:?}"
    );
    assert_eq!(
        eager.durable_pos(),
        before,
        "refused Eager append must NOT advance durable_pos"
    );
    assert_eq!(eager.stats().unordered_entries, 0);
    assert_eq!(eager.last_hlc().unwrap(), 0);

    // Retrying with the exact same HLC must also fail cleanly with Busy (not InvalidArgument).
    let retry = eager.append(b"X", 10);
    assert!(
        matches!(retry, Err(LimboError::Busy)),
        "retry after atomic Busy refusal must also see Busy; got {retry:?}"
    );
    assert_eq!(eager.durable_pos(), before);
    assert_eq!(eager.stats().unordered_entries, 0);

    // In LazyOnRead mode, if auto-seal hits Busy on another shard AFTER shard 0 durably ingested,
    // the caller must still receive its durable ticket (never a false refusal that invites retry).
    let lazy = LazyOrderLoglet::new(LazyLogConfig {
        mode: LogOrderingMode::LazyOnRead,
        shard_count: 2,
        replicas_per_shard: 3,
        memory_budget_bytes: 1024,
        target_seal_ns: 1_000,
        initial_seal_bytes_per_sec: Some(1_000_000), // max_unordered_bytes = 1
    })
    .unwrap();
    lazy.kill_shard_replica(1, 0).unwrap();
    lazy.kill_shard_replica(1, 1).unwrap();
    let ticket = lazy.append_unordered(0, b"durable-on-s0", 10).unwrap();
    assert_eq!(ticket.shard, 0);
    assert_eq!(lazy.durable_pos(), LogPos(1));
    assert!(matches!(lazy.seal_barrier(), Err(LimboError::Busy)));
}

/// Requirement: S8.2.1 / AC-T1.10.W2.
/// Do: publish a healthy refresh followed by a +500 ms jump between two `ShmBoundedClock` polls.
/// Expect: the multi-publication jump is detected (`detected_steps >= 1`, `is_disrupted()`),
/// `earliest_ns` stays conservatively widened across repeated polls, and recovers on the next
/// in-lease refresh.
#[test]
fn r3_shm_clock_detects_multi_publication_forward_step_past_lease() {
    const MS: u64 = 1_000_000;
    const BASE: u64 = 1_000_000_000_000;
    const HALF_EPS: u64 = 50_000;
    const LEASE: u64 = 100 * MS;

    let publish = |cell: &ShmClockCell, t: u64| {
        cell.publish(
            t - HALF_EPS,
            t + HALF_EPS,
            t + HALF_EPS + LEASE,
            ShmClockStatus::Synchronized,
        )
        .unwrap();
    };

    let cell = Arc::new(ShmClockCell::new_local(
        BASE - HALF_EPS,
        BASE + HALF_EPS,
        BASE + HALF_EPS + LEASE,
        ShmClockStatus::Synchronized,
    ));
    let clock = ShmBoundedClock::from_cell(Arc::clone(&cell));
    let b0 = clock.now_bounds();
    assert_eq!(b0.earliest_ns, BASE - HALF_EPS);
    assert_eq!(clock.detected_steps(), 0);
    assert!(!clock.is_disrupted());

    // Multiple healthy publications within the prior lease horizon must NOT trigger a false step.
    publish(&cell, BASE + 10 * MS);
    publish(&cell, BASE + 20 * MS);
    let b_ok = clock.now_bounds();
    assert_eq!(clock.detected_steps(), 0);
    assert!(!clock.is_disrupted());
    assert_eq!(b_ok.earliest_ns, BASE + 20 * MS - HALF_EPS);

    // One healthy refresh + one +500 ms jump between polls (seq advances by +4) MUST be caught.
    let t1 = BASE + 30 * MS;
    publish(&cell, t1);
    let t2 = t1 + 500 * MS;
    publish(&cell, t2);
    let jumped = clock.now_bounds();
    assert!(
        clock.detected_steps() >= 1,
        "multi-publication +500 ms step must be detected"
    );
    assert!(clock.is_disrupted());
    assert!(
        jumped.earliest_ns <= b_ok.earliest_ns,
        "earliest_ns must remain conservatively widened; got {}",
        jumped.earliest_ns
    );
    assert!(jumped.uncertainty_ns() >= 500 * MS);

    // Next healthy refresh within the new lease restores tight uncertainty.
    publish(&cell, t2 + 10 * MS);
    let recovered = clock.now_bounds();
    assert!(!clock.is_disrupted());
    assert_eq!(recovered.uncertainty_ns(), 2 * HALF_EPS);
}

/// Requirement: S8.2.1 / AC-T1.10.W2.
/// Do: drive 16 concurrent `HuygensClock::record_probe` writers alongside 4 lock-free readers.
/// Expect: readers observe monotonic, non-inverted intervals and 0 quiescent seqlock fallbacks.
#[test]
fn r4_huygens_concurrent_record_probe_preserves_seqlock_integrity() {
    const BASE: u64 = 1_000_000_000_000;
    let clock = Arc::new(HuygensClock::new(BASE, 8).unwrap());
    let mk = |t: u64| PeerProbeSample::new(t, t + 1_000, t + 1_500, t + 3_000).unwrap();
    clock.record_probe(mk(BASE)).unwrap();
    assert!(clock.now_bounds().earliest_ns > 0);

    let writers = 16usize;
    let readers = 4usize;
    let iters = 10_000u64;
    let barrier = Arc::new(Barrier::new(writers + readers));
    let done = Arc::new(AtomicBool::new(false));

    std::thread::scope(|s| {
        let mut wh = Vec::with_capacity(writers);
        for i in 0..writers {
            let c = Arc::clone(&clock);
            let b = Arc::clone(&barrier);
            wh.push(s.spawn(move || {
                b.wait();
                for k in 0..iters {
                    let t = BASE + k * 10_000 + (i as u64);
                    c.record_probe(mk(t)).unwrap();
                }
            }));
        }
        let mut rh = Vec::with_capacity(readers);
        for _ in 0..readers {
            let c = Arc::clone(&clock);
            let b = Arc::clone(&barrier);
            let d = Arc::clone(&done);
            rh.push(s.spawn(move || {
                b.wait();
                let mut prev_latest = 0u64;
                while !d.load(Ordering::Acquire) {
                    let iv = c.now_bounds();
                    assert!(iv.earliest_ns <= iv.latest_ns);
                    assert!(iv.latest_ns >= prev_latest);
                    prev_latest = iv.latest_ns;
                }
            }));
        }
        for h in wh {
            h.join().unwrap();
        }
        done.store(true, Ordering::Release);
        for h in rh {
            h.join().unwrap();
        }
    });

    clock.record_probe(mk(BASE + iters * 10_000 + 1)).unwrap();
    for _ in 0..1_000 {
        let iv = clock.now_bounds();
        assert!(
            iv.earliest_ns > 0,
            "calibration seqlock fell back to earliest=0 after concurrent record_probe: {iv:?}"
        );
    }
}

/// Requirement: S8.2.1 / AC-T1.10.W2 / AC-T1.10.W5.
/// Do: pass timestamps above the POSIX `i64::MAX` horizon into `observe_ns`, `observe_remote_ns`,
/// `LocalHlcClock::advance_ns`, and `HuygensClock::advance_local_ns`, plus exhaust `u64::MAX` via
/// `try_next_monotonic_ts`.
/// Expect: out-of-horizon inputs are refused with descriptive `InvalidArgument` (zero silent drops),
/// clocks continue advancing strictly monotonically, and an already-`u64::MAX` floor returns
/// `IntegerOverflow` on `try_next_monotonic_ts`.
#[test]
fn r6_hlc_guards_u64_max_without_freezing() {
    const BASE: u64 = 1_000_000_000_000;
    let assert_horizon_refused = |res: Result<u64, LimboError>, label: &str| {
        assert!(
            matches!(
                res,
                Err(LimboError::InvalidArgument(ref msg))
                    if msg.contains("horizon") && msg.contains("exceeds")
            ),
            "{label}: expected descriptive InvalidArgument mentioning horizon; got {res:?}"
        );
    };

    let local = LocalHlcClock::new(BASE);
    let a = local.next_monotonic_ts();
    assert_horizon_refused(local.observe_ns(u64::MAX), "LocalHlcClock::observe_ns(MAX)");
    assert_horizon_refused(
        local.observe_ns(u64::MAX - 1),
        "LocalHlcClock::observe_ns(MAX-1)",
    );
    assert_horizon_refused(local.advance_ns(u64::MAX), "LocalHlcClock::advance_ns(MAX)");
    let b = local.next_monotonic_ts();
    let d = local.next_monotonic_ts();
    assert!(
        a < b && b < d,
        "LocalHlcClock must remain strictly increasing after refused u64::MAX inputs: a={a} b={b} d={d}"
    );
    assert_eq!(local.observe_ns(BASE + 10_000).unwrap(), BASE + 10_000);
    assert_eq!(local.advance_ns(BASE + 20_000).unwrap(), BASE + 20_000);
    assert!(local.try_next_monotonic_ts().unwrap() > BASE + 20_000);
    assert!(matches!(
        LocalHlcClock::new(u64::MAX).try_next_monotonic_ts(),
        Err(LimboError::IntegerOverflow)
    ));

    let cell = Arc::new(ShmClockCell::new_local(
        BASE - 50_000,
        BASE + 50_000,
        BASE + 100_050_000,
        ShmClockStatus::Synchronized,
    ));
    let shm = ShmBoundedClock::from_cell(cell);
    let sa = shm.next_monotonic_ts();
    assert_horizon_refused(
        shm.observe_remote_ns(u64::MAX),
        "ShmBoundedClock::observe_remote_ns(MAX)",
    );
    let sb = shm.next_monotonic_ts();
    let sd = shm.next_monotonic_ts();
    assert!(
        sa < sb && sb < sd,
        "ShmBoundedClock must remain strictly increasing after observe_remote_ns(u64::MAX)"
    );

    let huygens = HuygensClock::new(BASE, 4).unwrap();
    let ha = huygens.next_monotonic_ts();
    assert_horizon_refused(
        huygens.observe_remote_ns(u64::MAX),
        "HuygensClock::observe_remote_ns(MAX)",
    );
    assert_horizon_refused(
        huygens.advance_local_ns(u64::MAX),
        "HuygensClock::advance_local_ns(MAX)",
    );
    assert_eq!(
        huygens.advance_local_ns(BASE + 20_000).unwrap(),
        BASE + 20_000
    );
    let hb = huygens.next_monotonic_ts();
    let hd = huygens.next_monotonic_ts();
    assert!(
        ha < hb && hb < hd,
        "HuygensClock must remain strictly increasing after refused u64::MAX inputs"
    );

    let sim = SimulatedBoundedClock::new(BASE, 20_000, 10_000_000).unwrap();
    let ma = sim.next_monotonic_ts();
    assert_horizon_refused(
        sim.observe_remote_ns(u64::MAX),
        "SimulatedBoundedClock::observe_remote_ns(MAX)",
    );
    let mb = sim.next_monotonic_ts();
    let md = sim.next_monotonic_ts();
    assert!(ma < mb && mb < md);
}

/// Requirement: S8.2.2 / S8.2.3 / AC-T1.8.M1.
/// Do: seal a `FastPathLoglet` with an in-flight proposal and attempt to commit it.
/// Expect: unknown proposals while open return `InvalidArgument`; committing after
/// `seal_for_reconfig` returns `ReadOnly`.
#[test]
fn p5_fast_path_commit_proposal_after_seal_returns_read_only() {
    let clock = Arc::new(SimulatedBoundedClock::new(10_000_000, 10_000, 10_000_000).unwrap());
    let fast = FastPathLoglet::new(
        FastPathConfig {
            replica_count: 3,
            local_replica: 1,
            memory_budget_bytes: 1 << 20,
            max_in_flight_proposals: 16,
        },
        Arc::clone(&clock) as Arc<dyn BoundedClock>,
    )
    .unwrap();

    // Unknown proposal while open still returns InvalidArgument.
    let unknown = fast.commit_proposal(ProposalId(999));
    assert!(
        matches!(unknown, Err(LimboError::InvalidArgument(_))),
        "unknown proposal on open loglet must return InvalidArgument; got {unknown:?}"
    );

    let pending = fast
        .propose_from_replica(1, Some(b"k"), b"in-flight-payload")
        .unwrap();
    let sealed_at = fast.seal_for_reconfig().unwrap();
    assert_eq!(sealed_at, LogPos(0));

    let after_seal = fast.commit_proposal(pending);
    assert!(
        matches!(after_seal, Err(LimboError::ReadOnly)),
        "commit_proposal after seal_for_reconfig must return ReadOnly; got {after_seal:?}"
    );
}

/// Requirement: S8.1.1 / AC-T1.8.5 / AC-T1.8.6 (VirtualLog strict-rising HLC contract).
/// Do: run concurrent `VirtualLog::append` writers across multiple shards in `LazyOnRead` mode
/// (2 writers x 100k sparse HLCs on 2 shards, 8 writers x 40k dense HLCs on 8 shards, and 4
/// writers x 5k under active concurrent auto-sealing).
/// Expect: 0 accepted `(hlc_ts, pos)` inversions, 0 ticket mismatches, and 0 HLC rewrites on seal
/// (`record.hlc_ts == payload's appended hlc` verbatim for every accepted append).
#[test]
fn w2_r1d_lazy_on_read_concurrent_strict_rising_preserves_hlc_order() {
    let run_case = |label: &str,
                    mode: LogOrderingMode,
                    shards: u16,
                    threads: usize,
                    per_thread: u64,
                    hlc_step: u64,
                    initial_bps: Option<u64>,
                    target_seal_ns: u64,
                    require_auto_seals: bool| {
        let log = Arc::new(
            LazyOrderLoglet::new(LazyLogConfig {
                mode,
                shard_count: shards,
                replicas_per_shard: 3,
                memory_budget_bytes: 1 << 30,
                target_seal_ns,
                initial_seal_bytes_per_sec: initial_bps,
            })
            .unwrap(),
        );
        let ctr = Arc::new(AtomicU64::new(0));
        let refused = Arc::new(AtomicU64::new(0));
        let barrier = Arc::new(Barrier::new(threads));

        let accepted: Vec<(u64, u64)> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..threads)
                .map(|_| {
                    let log = Arc::clone(&log);
                    let ctr = Arc::clone(&ctr);
                    let refused = Arc::clone(&refused);
                    let barrier = Arc::clone(&barrier);
                    s.spawn(move || {
                        let mut mine = Vec::with_capacity(usize::try_from(per_thread).unwrap());
                        barrier.wait();
                        for _ in 0..per_thread {
                            let h = ctr.fetch_add(hlc_step, Ordering::AcqRel) + hlc_step;
                            match log.append(&h.to_le_bytes(), h) {
                                Ok(ticket) => mine.push((ticket.pos().0, h)),
                                Err(LimboError::InvalidArgument(_)) => {
                                    refused.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(err) => panic!("{label}: unexpected append error {err:?}"),
                            }
                        }
                        mine
                    })
                })
                .collect();

            let mut all = Vec::new();
            for h in handles {
                all.extend(h.join().unwrap());
            }
            all
        });

        let recs = log.read_durable(LogPos(0)).unwrap();
        assert!(
            !recs.is_empty(),
            "{label}: non-vacuity: expected accepted records"
        );
        assert_eq!(
            recs.len(),
            accepted.len(),
            "{label}: sealed record count must equal accepted append count"
        );
        if require_auto_seals {
            assert!(
                log.stats().auto_seals > 0,
                "{label}: non-vacuity: expected concurrent auto-seals; stats={:?}",
                log.stats()
            );
        }

        let mut max_appended = 0u64;
        let mut inversions = 0u64;
        let mut rewritten = 0u64;
        let mut prev_pos = 0u64;
        let mut by_pos = BTreeMap::new();
        for rec in &recs {
            assert_eq!(
                rec.pos.0,
                prev_pos + 1,
                "{label}: log positions must remain contiguous"
            );
            prev_pos = rec.pos.0;
            let appended_hlc = u64::from_le_bytes(rec.payload.as_slice().try_into().unwrap());
            if appended_hlc <= max_appended {
                inversions += 1;
            }
            if rec.hlc_ts != appended_hlc {
                rewritten += 1;
            }
            max_appended = max_appended.max(appended_hlc);
            assert!(
                by_pos.insert(rec.pos.0, appended_hlc).is_none(),
                "{label}: duplicate sealed position {:?}",
                rec.pos
            );
        }

        let mut ticket_mismatch = 0u64;
        for (pos, hlc) in &accepted {
            if by_pos.get(pos) != Some(hlc) {
                ticket_mismatch += 1;
            }
        }

        assert_eq!(
            ticket_mismatch, 0,
            "{label}: ticket positions pointed to another writer's record"
        );
        assert_eq!(
            inversions,
            0,
            "{label}: accepted out-of-order (hlc_ts, pos) inversions (refused={})",
            refused.load(Ordering::Relaxed)
        );
        assert_eq!(
            rewritten, 0,
            "{label}: seal silently rewrote accepted VirtualLog::append hlc_ts"
        );
        assert_eq!(
            log.last_hlc().unwrap(),
            max_appended,
            "{label}: last_hlc must match final sealed record's exact hlc_ts"
        );
    };

    // 1. Exact Wave-2 w2_r1d sparse-HLC 2-writer / 2-shard repro (LazyOnRead + Eager control).
    run_case(
        "lazy-2w-2s-sparse",
        LogOrderingMode::LazyOnRead,
        2,
        2,
        100_000,
        1_000,
        None,
        1_000_000_000,
        false,
    );
    run_case(
        "eager-2w-2s-sparse-control",
        LogOrderingMode::Eager,
        2,
        2,
        25_000,
        1_000,
        None,
        1_000_000_000,
        false,
    );

    // 2. Exact Wave-2 w2_r1c dense-HLC 8-writer / 8-shard repro (LazyOnRead).
    run_case(
        "lazy-8w-8s-dense",
        LogOrderingMode::LazyOnRead,
        8,
        8,
        40_000,
        1,
        None,
        1_000_000_000,
        false,
    );

    // 3. Concurrent StrictRising writers racing with tight drain-rate auto-seals.
    run_case(
        "lazy-4w-4s-concurrent-autoseal",
        LogOrderingMode::LazyOnRead,
        4,
        4,
        5_000,
        10,
        Some(1_000_000),
        1_000_000, // max_unordered_bytes = 1_000 B -> frequent live auto-seals
        true,
    );
}

/// Requirement: S8.2.1 / AC-T1.10.W2.
/// Do: let a `ShmBoundedClock` reader stay idle across 3 healthy 60 ms daemon refreshes (100 ms
/// lease), recover with an in-lease refresh, and then publish a +500 ms jump after one healthy
/// refresh; also verify `SimulatedBoundedClock::lease_gap_widenings()`.
/// Expect: the idle-reader gap widens uncertainty safely (`is_disrupted()`) while incrementing
/// `lease_gap_widenings()` without inflating `detected_steps()`; the +500 ms multi-publication
/// jump increments `detected_steps()` without inflating `lease_gap_widenings()`.
#[test]
fn w2_r3_idle_reader_separates_lease_gap_widenings_from_detected_steps() {
    const MS: u64 = 1_000_000;
    const BASE: u64 = 1_000_000_000_000;
    const HALF_EPS: u64 = 50_000;
    const LEASE: u64 = 100 * MS;

    let publish = |cell: &ShmClockCell, t: u64| {
        cell.publish(
            t - HALF_EPS,
            t + HALF_EPS,
            t + HALF_EPS + LEASE,
            ShmClockStatus::Synchronized,
        )
        .unwrap();
    };

    let cell = Arc::new(ShmClockCell::new_local(
        BASE - HALF_EPS,
        BASE + HALF_EPS,
        BASE + HALF_EPS + LEASE,
        ShmClockStatus::Synchronized,
    ));
    let clock = ShmBoundedClock::from_cell(Arc::clone(&cell));
    let b0 = clock.now_bounds();
    assert_eq!(clock.detected_steps(), 0);
    assert_eq!(clock.lease_gap_widenings(), 0);
    assert!(!clock.is_disrupted());

    // Daemon refreshes 3x every 60 ms (well inside its 100 ms lease) while reader is idle.
    let mut t = BASE;
    for _ in 0..3 {
        t += 60 * MS;
        publish(&cell, t);
    }
    let after_idle = clock.now_bounds();
    assert!(
        clock.is_disrupted(),
        "idle poll past prior lease must widen safely"
    );
    assert_eq!(
        after_idle.earliest_ns, b0.earliest_ns,
        "earliest_ns must remain pinned back to prior safe bound across lease gap"
    );
    assert!(after_idle.uncertainty_ns() >= 180 * MS);
    assert_eq!(
        clock.detected_steps(),
        0,
        "healthy idle reader must not inflate detected_steps"
    );
    assert_eq!(
        clock.lease_gap_widenings(),
        1,
        "idle reader lease gap must be recorded in lease_gap_widenings"
    );

    // Next in-lease refresh recovers tight uncertainty without bumping either counter.
    t += 60 * MS;
    publish(&cell, t);
    let recovered = clock.now_bounds();
    assert!(!clock.is_disrupted());
    assert_eq!(recovered.uncertainty_ns(), 2 * HALF_EPS);
    assert_eq!(clock.detected_steps(), 0);
    assert_eq!(clock.lease_gap_widenings(), 1);

    // Now inject one healthy refresh + one +500 ms jump between polls: proven anomalous step!
    let t_before_jump = t + 10 * MS;
    publish(&cell, t_before_jump);
    let t_jumped = t_before_jump + 500 * MS;
    publish(&cell, t_jumped);
    let jumped = clock.now_bounds();
    let jumped_again = clock.now_bounds();
    assert!(clock.is_disrupted());
    assert!(jumped.earliest_ns <= recovered.earliest_ns);
    assert!(jumped_again.earliest_ns <= recovered.earliest_ns);
    assert_eq!(
        clock.detected_steps(),
        1,
        "multi-publication +500 ms step exceeding lease chain must increment detected_steps"
    );
    assert_eq!(
        clock.lease_gap_widenings(),
        1,
        "proven clock step must not be miscounted as a lease_gap_widening"
    );

    // Verify SimulatedBoundedClock forwards lease_gap_widenings cleanly across healthy refreshes.
    let sim = SimulatedBoundedClock::new(BASE, 2 * HALF_EPS, LEASE).unwrap();
    let _ = sim.now_bounds();
    for _ in 0..3 {
        sim.advance_ns(60 * MS);
    }
    let _ = sim.now_bounds();
    assert_eq!(sim.detected_steps(), 0);
    assert_eq!(sim.lease_gap_widenings(), 1);
}

struct MixedOutcome {
    strict_accepted: u64,
    strict_refused: u64,
    unordered: u64,
    records: usize,
    auto_seals: u64,
    strict_rewritten: u64,
    ticket_mismatch: u64,
    first_rewrite: Option<String>,
}

fn encode_mixed_payload(tag: u8, hlc: u64) -> [u8; 9] {
    let mut out = [0u8; 9];
    out[0] = tag;
    out[1..9].copy_from_slice(&hlc.to_le_bytes());
    out
}

fn decode_mixed_payload(payload: &[u8]) -> (u8, u64) {
    (
        payload[0],
        u64::from_le_bytes(payload[1..9].try_into().unwrap()),
    )
}

fn run_mixed_unordered_and_strict(
    mode: LogOrderingMode,
    unordered_threads: usize,
    strict_threads: usize,
    per_strict: u64,
    autoseal: bool,
) -> MixedOutcome {
    let shards = 4u16;
    let log = Arc::new(
        LazyOrderLoglet::new(LazyLogConfig {
            mode,
            shard_count: shards,
            replicas_per_shard: 3,
            memory_budget_bytes: 1 << 30,
            target_seal_ns: if autoseal { 1_000_000 } else { 1_000_000_000 },
            initial_seal_bytes_per_sec: if autoseal { Some(1_000_000) } else { None },
        })
        .unwrap(),
    );
    let stop = Arc::new(AtomicBool::new(false));
    let refused = Arc::new(AtomicU64::new(0));
    let strict_done = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(Barrier::new(unordered_threads + strict_threads));

    let (unordered, accepted) = std::thread::scope(|s| {
        let unordered_handles: Vec<_> = (0..unordered_threads)
            .map(|u| {
                let log = Arc::clone(&log);
                let stop = Arc::clone(&stop);
                let barrier = Arc::clone(&barrier);
                s.spawn(move || {
                    barrier.wait();
                    let shard = u16::try_from(u % usize::from(shards)).unwrap();
                    let body = encode_mixed_payload(b'U', 1);
                    let mut n = 0u64;
                    while !stop.load(Ordering::Acquire) && n < per_strict * 2 {
                        log.append_unordered(shard, &body, 1).unwrap();
                        n += 1;
                    }
                    n
                })
            })
            .collect();

        let strict_handles: Vec<_> = (0..strict_threads)
            .map(|_| {
                let log = Arc::clone(&log);
                let refused = Arc::clone(&refused);
                let stop = Arc::clone(&stop);
                let strict_done = Arc::clone(&strict_done);
                let barrier = Arc::clone(&barrier);
                s.spawn(move || {
                    let mut mine = Vec::with_capacity(usize::try_from(per_strict).unwrap());
                    barrier.wait();
                    for _ in 0..per_strict {
                        let h = log.last_hlc().unwrap() + 1;
                        let body = encode_mixed_payload(b'S', h);
                        match log.append(&body, h) {
                            Ok(ticket) => mine.push((ticket.pos().0, h)),
                            Err(LimboError::InvalidArgument(_)) => {
                                refused.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(err) => panic!("unexpected strict append error {err:?}"),
                        }
                    }
                    if strict_done.fetch_add(1, Ordering::AcqRel) + 1
                        == u64::try_from(strict_threads).unwrap()
                    {
                        stop.store(true, Ordering::Release);
                    }
                    mine
                })
            })
            .collect();

        let mut total_unordered = 0u64;
        for h in unordered_handles {
            total_unordered += h.join().unwrap();
        }
        let mut all_accepted = Vec::new();
        for h in strict_handles {
            all_accepted.extend(h.join().unwrap());
        }
        (total_unordered, all_accepted)
    });

    let recs = log.read_durable(LogPos(0)).unwrap();
    let mut prev_pos = 0u64;
    let mut prev_hlc = 0u64;
    let mut by_pos = BTreeMap::new();
    for (idx, rec) in recs.iter().enumerate() {
        assert_eq!(
            rec.pos.0,
            prev_pos + 1,
            "sealed log positions must remain contiguous"
        );
        assert!(
            rec.hlc_ts > prev_hlc,
            "sealed HLC timestamps must stay strictly rising: pos {} has {} <= {}",
            rec.pos.0,
            rec.hlc_ts,
            prev_hlc
        );
        prev_pos = rec.pos.0;
        prev_hlc = rec.hlc_ts;
        assert!(
            by_pos.insert(rec.pos.0, idx).is_none(),
            "duplicate sealed position {:?}",
            rec.pos
        );
    }
    assert_eq!(
        log.last_hlc().unwrap(),
        prev_hlc,
        "last_hlc must equal the final sealed record's HLC"
    );

    let mut strict_rewritten = 0u64;
    let mut ticket_mismatch = 0u64;
    let mut first_rewrite = None;
    for (pos, appended_hlc) in &accepted {
        let Some(&idx) = by_pos.get(pos) else {
            ticket_mismatch += 1;
            continue;
        };
        let rec = &recs[idx];
        let (tag, payload_hlc) = decode_mixed_payload(&rec.payload);
        if tag != b'S' || payload_hlc != *appended_hlc {
            ticket_mismatch += 1;
            continue;
        }
        if rec.hlc_ts != payload_hlc {
            strict_rewritten += 1;
            if first_rewrite.is_none() {
                let lo = idx.saturating_sub(3);
                let ctx: Vec<String> = recs[lo..=idx]
                    .iter()
                    .map(|x| {
                        let (t, a) = decode_mixed_payload(&x.payload);
                        format!(
                            "(pos {}, {}, appended {}, recorded {})",
                            x.pos.0, t as char, a, x.hlc_ts
                        )
                    })
                    .collect();
                first_rewrite = Some(ctx.join(" -> "));
            }
        }
    }

    MixedOutcome {
        strict_accepted: u64::try_from(accepted.len()).unwrap(),
        strict_refused: refused.load(Ordering::Relaxed),
        unordered,
        records: recs.len(),
        auto_seals: log.stats().auto_seals,
        strict_rewritten,
        ticket_mismatch,
        first_rewrite,
    }
}

/// Requirement: S8.1.1 / AC-T1.8.5 / AC-T1.8.6 (mixed unordered + VirtualLog strict-rising HLC contract).
/// Do: run 2 concurrent `append_unordered` writers (lagging HLC=1) alongside 2 concurrent
/// `VirtualLog::append` writers stamping `last_hlc() + 1` across 4 shards in `LazyOnRead` mode,
/// plus an `Eager` control.
/// Expect: every accepted `VirtualLog::append` preserves its exact `hlc_ts` verbatim through the
/// seal (`strict_rewritten == 0`), 0 ticket mismatches, and contiguous strictly rising sealed HLCs.
#[test]
fn w3_r1_mixed_unordered_strict_hlc_rewritten() {
    let lazy = run_mixed_unordered_and_strict(LogOrderingMode::LazyOnRead, 2, 2, 100_000, false);
    assert!(
        lazy.strict_accepted > 0,
        "non-vacuity: expected accepted strict appends (refused={})",
        lazy.strict_refused
    );
    assert!(
        lazy.unordered > 0,
        "non-vacuity: expected concurrent unordered appends"
    );
    assert_eq!(
        u64::try_from(lazy.records).unwrap(),
        lazy.strict_accepted + lazy.unordered,
        "sealed record count must equal strict_accepted + unordered"
    );
    assert_eq!(
        lazy.ticket_mismatch, 0,
        "ticket positions pointed to another record"
    );
    assert_eq!(
        lazy.strict_rewritten, 0,
        "accepted VirtualLog::append hlc_ts silently rewritten by seal; first={:?}",
        lazy.first_rewrite
    );

    let eager = run_mixed_unordered_and_strict(LogOrderingMode::Eager, 2, 2, 10_000, false);
    assert!(eager.strict_accepted > 0 && eager.unordered > 0);
    assert_eq!(eager.ticket_mismatch, 0);
    assert_eq!(eager.strict_rewritten, 0);
}

/// Requirement: S8.1.1 / S8.1.2 / AC-T1.8.5 / AC-T1.8.6 (mixed unordered + strict HLC under live auto-seals).
/// Do: run 2 concurrent `append_unordered` writers alongside 2 concurrent `VirtualLog::append`
/// writers stamping `last_hlc() + 1` across 4 shards in `LazyOnRead` mode with tight drain-rate
/// auto-sealing (`1 MB/s` seed x `1 ms` target -> frequent live auto-seals).
/// Expect: live auto-seals fire (`auto_seals > 0`), 0 ticket mismatches, and 0 accepted
/// `VirtualLog::append` HLC rewrites across every seal boundary.
#[test]
fn w3_r1b_mixed_with_live_autoseals_hlc_rewritten() {
    let lazy = run_mixed_unordered_and_strict(LogOrderingMode::LazyOnRead, 2, 2, 50_000, true);
    assert!(
        lazy.strict_accepted > 0,
        "non-vacuity: expected accepted strict appends (refused={})",
        lazy.strict_refused
    );
    assert!(
        lazy.unordered > 0,
        "non-vacuity: expected concurrent unordered appends"
    );
    assert!(
        lazy.auto_seals > 0,
        "non-vacuity: expected concurrent auto-seals during mixed ingest"
    );
    assert_eq!(
        u64::try_from(lazy.records).unwrap(),
        lazy.strict_accepted + lazy.unordered,
        "sealed record count must equal strict_accepted + unordered"
    );
    assert_eq!(
        lazy.ticket_mismatch, 0,
        "ticket positions pointed to another record"
    );
    assert_eq!(
        lazy.strict_rewritten, 0,
        "accepted VirtualLog::append hlc_ts silently rewritten under live auto-seals; first={:?}",
        lazy.first_rewrite
    );
}
