//! End-to-end integration tests for Phase 8 live wiring (`docs/CONCURRENCY_DESIGN_PT2.md` §8):
//! - Live `SwappableVirtualLog` + `CommitPipeline` lossless hot-swap across
//!   `HyperRaftLoglet -> LazyOrderLoglet -> FastPathLoglet` under continuous concurrent writes.
//! - Live `BoundedClock` (`SimulatedBoundedClock`, `HuygensClock`, `LocalHlcClock`) wired into
//!   `Detock` (`Rfc6298OwdEstimator`, `RegionalLog`, `DetockReplica`) across normal causal waits,
//!   `+500 ms` clock jumps, and `DISRUPTED` fallback.
//! - Live `BoundedClock` wired into `Adjudicator` 2PC (`Cluster::begin_bounded`,
//!   `finish_bounded`, `read_bounded`) across synchronized commit-wait, read uncertainty restarts,
//!   `+500 ms` / `-500 ms` clock steps, `DISRUPTED` status, and expired leases.
//! - `LazyOrderLoglet` linearizability regression: `durable_pos() == N` is never visible before
//!   `read_durable(N - 1)` and `read_from_replica(r, N - 1)` return record `N`.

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

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use amphora::replication::bounded_clock::{
    BoundedClock, HuygensClock, LocalHlcClock, PeerProbeSample, SimulatedBoundedClock, TimeInterval,
};
use amphora::replication::fast_path_log::{FastPathConfig, FastPathLoglet};
use amphora::replication::lazy_log::{LazyLogConfig, LazyOrderLoglet, LogOrderingMode};
use amphora::replication::virtual_log_raft::{
    CommitPipeline, GroupSettings, LogletKind, RaftLogGroup, ReplicatedLoglet, SwappableVirtualLog,
};
use amphora::xgroup::adjudicator_2pc::{
    BoundedRead, ClockReading, Cluster, CommitOrdering, Limits, Outcome, Step,
};
use amphora::xgroup::detock_scc::{
    Delivery, DetockError, DetockReplica, Piece, RegionIx, RegionSet, RegionalLog, ReplicaLimits,
    Rfc6298OwdEstimator, TxnMeta,
};
use amphora_api::replication::Durability;
use amphora_engine::LimboError;
use amphora_engine::storage::versioned::commit_envelope::{EnvelopeOp, EnvelopeSlabPool};
use amphora_engine::storage::versioned::log_overlay::{
    KeyPartitionedMaterializer, MaterializeTarget, OverlayHit,
};
use amphora_engine::storage::versioned::resolver::{BatchVisibility, CommitBatchHeader, EventBell};
use amphora_engine::storage::versioned::virtual_log::{LogPos, LogTicket, VirtualLog};
use hyper_block::buf::Alignment;
use hyper_block::sim::SimDevice;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn now_us() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap()
}

fn raft_settings() -> GroupSettings {
    GroupSettings {
        durability: Durability::Persisted,
        tick: Duration::from_millis(10),
        memory_bytes: 32 << 20,
        message_bytes: 1 << 20,
        tail_bytes: 32 << 20,
        log: hyper_log::Config {
            segment_bytes: 4 << 20,
            max_segments: 8,
            max_groups: 1,
            group_entries: 65_536,
            group_bytes: 16 << 20,
            group_cache: 4 << 20,
            queue_submissions: 16,
            waits: hyper_log::Waits::Never,
        },
    }
}

struct LiveRaft {
    group: RaftLogGroup,
    _devices: Vec<SimDevice>,
}

fn start_raft(seed: u64) -> LiveRaft {
    let align = Alignment::new(4096).unwrap();
    let sector = Alignment::new(512).unwrap();
    let devices: Vec<SimDevice> = (0..3)
        .map(|i| SimDevice::new(align, sector, seed * 16 + i, 2).unwrap())
        .collect();
    let files = devices.iter().map(|d| d.handle().unwrap()).collect();
    LiveRaft {
        group: RaftLogGroup::start(files, raft_settings()).unwrap(),
        _devices: devices,
    }
}

type RowMap = BTreeMap<(u64, Vec<u8>), Option<Vec<u8>>>;

#[derive(Default)]
struct MemoryTarget {
    rows: Mutex<RowMap>,
}

impl MaterializeTarget for MemoryTarget {
    fn apply(&self, op: EnvelopeOp<'_>, _commit_ts: u64) -> amphora_engine::Result<()> {
        match op {
            EnvelopeOp::Put { tree, key, value } => {
                self.rows
                    .lock()
                    .unwrap()
                    .insert((tree, key.to_vec()), Some(value.to_vec()));
            }
            EnvelopeOp::Remove { tree, key } => {
                self.rows.lock().unwrap().insert((tree, key.to_vec()), None);
            }
            EnvelopeOp::Header { .. } | EnvelopeOp::EscrowAdd { .. } => {}
        }
        Ok(())
    }
}

fn encode_put_envelope(txn_id: u64, key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut pool = EnvelopeSlabPool::new(1 << 12, 1).unwrap();
    let handle = pool
        .encode(
            txn_id,
            txn_id,
            &[EnvelopeOp::Put {
                tree: 1,
                key,
                value,
            }],
        )
        .unwrap();
    pool.slice(handle).unwrap().as_bytes().to_vec()
}

#[test]
fn phase8_live_hotswap_hyperraft_to_lazy_to_fastpath_under_continuous_writes() {
    let raft = start_raft(81);
    let leader_id = raft.group.wait_leader(0, deadline()).unwrap();
    let raft_loglet = raft.group.loglet(leader_id).unwrap();

    let swappable = SwappableVirtualLog::new(ReplicatedLoglet::from(raft_loglet), 4).unwrap();
    assert_eq!(swappable.active_kind().unwrap(), LogletKind::HyperRaft);

    let pipeline = Arc::new(CommitPipeline::new(swappable.clone(), 64 << 20));
    let total_commits = 180u64;
    let first_swap_trigger = 40u64;
    let second_swap_trigger = 110u64;

    let progress = Arc::new(AtomicU64::new(0));
    let progress_bell = Arc::new(EventBell::new());

    let writer_pipe = Arc::clone(&pipeline);
    let writer_progress = Arc::clone(&progress);
    let writer_bell = Arc::clone(&progress_bell);

    let committed_records = std::thread::scope(|scope| {
        let writer = scope.spawn(move || {
            let mut committed = Vec::with_capacity(usize::try_from(total_commits).unwrap());
            let base_us = now_us();
            for seq in 1..=total_commits {
                let key = format!("row-{seq:04}");
                let val = format!("val-{seq:04}");
                let env = encode_put_envelope(seq, key.as_bytes(), val.as_bytes());
                let batch = CommitBatchHeader::new();
                let res = writer_pipe
                    .replicate(&env, base_us + seq, deadline(), &batch)
                    .unwrap();
                assert!(res.indexed, "commit {seq} must be indexed into overlay");
                assert_eq!(
                    batch.visibility(),
                    BatchVisibility::Committed(res.hlc),
                    "commit {seq} batch header must publish committed HLC"
                );
                committed.push((seq, key.into_bytes(), val.into_bytes(), res));
                writer_progress.store(seq, Ordering::Release);
                let _ = writer_bell.ring_all();
            }
            committed
        });

        let wait_for = |target: u64| {
            loop {
                let epoch = progress_bell.epoch();
                if progress.load(Ordering::Acquire) >= target {
                    return;
                }
                assert!(
                    progress_bell.wait_until(epoch, deadline()).is_some(),
                    "timed out waiting for commit {target}"
                );
            }
        };

        // Swap 1: live HyperRaftLoglet -> LazyOrderLoglet mid-stream.
        wait_for(first_swap_trigger);
        let lazy = Arc::new(
            LazyOrderLoglet::new(LazyLogConfig {
                mode: LogOrderingMode::LazyOnRead,
                shard_count: 4,
                replicas_per_shard: 3,
                memory_budget_bytes: 32 << 20,
                target_seal_ns: 25_000_000,
                initial_seal_bytes_per_sec: Some(16 << 20),
            })
            .unwrap(),
        );
        let swap1 = swappable.hot_swap(ReplicatedLoglet::from(lazy)).unwrap();
        assert_eq!(swap1.from_kind, LogletKind::HyperRaft);
        assert_eq!(swap1.to_kind, LogletKind::LazyOrder);
        assert!(swap1.sealed_at.0 >= first_swap_trigger);
        assert_eq!(swap1.next_base.0, swap1.sealed_at.0 + 1);
        assert_eq!(swappable.active_kind().unwrap(), LogletKind::LazyOrder);

        // Swap 2: live LazyOrderLoglet -> FastPathLoglet mid-stream.
        wait_for(second_swap_trigger);
        let fp_clock = Arc::new(
            SimulatedBoundedClock::new(1_700_000_000_000_000_000, 250_000, 5_000_000).unwrap(),
        );
        let fast_path = Arc::new(
            FastPathLoglet::new(
                FastPathConfig {
                    replica_count: 3,
                    local_replica: 1,
                    memory_budget_bytes: 32 << 20,
                    max_in_flight_proposals: 64,
                },
                fp_clock,
            )
            .unwrap(),
        );
        let swap2 = swappable
            .hot_swap(ReplicatedLoglet::from(fast_path))
            .unwrap();
        assert_eq!(swap2.from_kind, LogletKind::LazyOrder);
        assert_eq!(swap2.to_kind, LogletKind::FastPath);
        assert!(swap2.sealed_at.0 >= second_swap_trigger);
        assert!(swap2.sealed_at.0 > swap1.sealed_at.0);
        assert_eq!(swap2.next_base.0, swap2.sealed_at.0 + 1);
        assert_eq!(swappable.active_kind().unwrap(), LogletKind::FastPath);

        writer.join().unwrap()
    });

    assert_eq!(
        committed_records.len(),
        usize::try_from(total_commits).unwrap()
    );
    assert_eq!(swappable.durable_pos(), LogPos(total_commits));
    assert_eq!(swappable.segment_count(), 3);
    assert_eq!(swappable.swap_history().unwrap().len(), 2);

    // Every global position 1..=total_commits must be contiguous, unique, and strictly rising in HLC.
    let mut prev_hlc = 0u64;
    for (idx, (seq, key, val, res)) in committed_records.iter().enumerate() {
        let expected_pos = u64::try_from(idx + 1).unwrap();
        assert_eq!(
            res.pos,
            LogPos(expected_pos),
            "position gap/duplicate at {seq}"
        );
        assert!(
            res.hlc > prev_hlc,
            "HLC must stay strictly rising across hot-swaps: {} <= {prev_hlc}",
            res.hlc
        );
        prev_hlc = res.hlc;
        assert_eq!(
            pipeline.get_as_of(1, key, res.hlc).unwrap(),
            OverlayHit::Put(val.clone()),
            "overlay must serve commit {seq} at its committed HLC"
        );
    }

    // `read_durable(0)` must stream every record across all 3 segments in exact global order.
    let all_durable = swappable.read_durable(LogPos(0)).unwrap();
    assert_eq!(all_durable.len(), usize::try_from(total_commits).unwrap());
    for (i, rec) in all_durable.iter().enumerate() {
        assert_eq!(rec.pos, LogPos(u64::try_from(i + 1).unwrap()));
        assert_eq!(rec.hlc_ts, committed_records[i].3.hlc);
    }

    // Compaction fence must reject compaction past materialized before materialization runs.
    assert!(matches!(
        swappable.compact_through(LogPos(1)),
        Err(LimboError::InvalidArgument(_))
    ));

    // Materialize the entire multi-segment stream through KeyPartitionedMaterializer.
    let target = MemoryTarget::default();
    let mut materializer = KeyPartitionedMaterializer::new(4, LogPos(0)).unwrap();
    let materialized = pipeline
        .materialize(&mut materializer, &target, &[])
        .unwrap()
        .expect("materializer must drain all 3 hot-swapped segments");
    assert_eq!(materialized.pos, LogPos(total_commits));
    assert_eq!(swappable.materialized_pos(), LogPos(total_commits));

    let rows = target.rows.lock().unwrap();
    assert_eq!(rows.len(), usize::try_from(total_commits).unwrap());
    for (_, key, val, _) in &committed_records {
        assert_eq!(rows.get(&(1, key.clone())), Some(&Some(val.clone())));
    }
    drop(rows);

    // Compaction through all 3 segments now succeeds cleanly.
    swappable.compact_through(LogPos(total_commits)).unwrap();
    assert!(swappable.read_durable(LogPos(0)).unwrap().is_empty());

    // Final seal closes the swappable log cleanly and refuses further appends.
    assert_eq!(
        swappable.seal_for_reconfig().unwrap(),
        LogPos(total_commits)
    );
    assert!(matches!(
        swappable.append(&encode_put_envelope(999, b"after", b"seal"), prev_hlc + 1),
        Err(LimboError::ReadOnly)
    ));
}

#[test]
fn phase8_bounded_clock_feeds_detock_causal_wait_disrupted_fallback_and_clock_jump() {
    let us = RegionIx::new(0).unwrap();
    let eu = RegionIx::new(1).unwrap();
    let ap = RegionIx::new(2).unwrap();
    let us_eu = RegionSet::of(&[us, eu]);
    let all_regions = RegionSet::of(&[us, eu, ap]);

    // 1. Live SimulatedBoundedClock + HuygensClock + LocalHlcClock feeding Detock OWD & stamping.
    let sim_clock = SimulatedBoundedClock::new(10_000_000_000, 1_000_000, 50_000_000).unwrap();
    let huygens = HuygensClock::new(10_000_000_000, 8).unwrap();
    huygens
        .record_probe(
            PeerProbeSample::new(
                10_000_000_000,
                10_000_500_000,
                10_000_510_000,
                10_001_000_000,
            )
            .unwrap(),
        )
        .unwrap();
    let local_hlc = LocalHlcClock::new(10_000_000_000);

    let mut owd = Rfc6298OwdEstimator::new(3).unwrap();
    let sent = sim_clock.now_bounds();
    // Simulate a 20 ms cross-region flight time between US and EU (observed with uncertainty).
    let recv =
        TimeInterval::new(sent.earliest_ns + 20_000_000, sent.latest_ns + 20_000_000).unwrap();
    let sample_us_eu = owd.observe_bounded(us, eu, sent, recv).unwrap();
    assert!(sample_us_eu >= 20_000_000);
    owd.observe_bounded(eu, us, sent, recv).unwrap();
    owd.observe_bounded(us, ap, sent, recv).unwrap();
    owd.observe_bounded(ap, us, sent, recv).unwrap();

    // Stamp transactions across all three BoundedClock implementations.
    let t1 = TxnMeta::stamp_bounded(1, us, us_eu, &owd, &sim_clock).unwrap();
    let t2 = TxnMeta::stamp_bounded(2, eu, us_eu, &owd, &huygens).unwrap();
    let t3 = TxnMeta::stamp_bounded(3, ap, all_regions, &owd, &local_hlc).unwrap();
    assert!(t1.opportunistic_ts > sent.latest_ns);
    assert!(t2.opportunistic_ts >= huygens.now_bounds().latest_ns);
    assert!(t3.opportunistic_ts >= local_hlc.now_bounds().latest_ns);

    // 2. Causal wait in RegionalLog: held until `earliest_ns >= opportunistic_ts`.
    let mut us_log = RegionalLog::new(us, 32);
    let mut eu_log = RegionalLog::new(eu, 32);
    us_log
        .receive(Piece {
            txn: t1,
            keys: vec![10].into_boxed_slice(),
        })
        .unwrap();
    eu_log
        .receive(Piece {
            txn: t1,
            keys: vec![20].into_boxed_slice(),
        })
        .unwrap();

    let wait_before = us_log.causal_wait_ns(&sim_clock);
    assert!(
        wait_before > 0,
        "piece stamped with lookahead must require positive causal wait before closing"
    );
    let empty_us = us_log.close_bounded(&sim_clock);
    assert!(
        empty_us.pieces.is_empty(),
        "close_bounded must hold piece while earliest_ns < opportunistic_ts"
    );

    // Advance simulated bounded clock in healthy in-lease increments past opportunistic_ts.
    while us_log.causal_wait_ns(&sim_clock) > 0 {
        sim_clock.advance_ns(10_000_000);
    }
    let b_us = us_log.close_bounded(&sim_clock);
    let b_eu = eu_log.close_bounded(&sim_clock);
    assert_eq!(b_us.pieces.len(), 1);
    assert_eq!(b_eu.pieces.len(), 1);

    let limits = ReplicaLimits {
        pending_txns: 64,
        held_batches: 32,
    };
    let mut r_us = DetockReplica::new(3, limits).unwrap();
    let mut r_eu = DetockReplica::new(3, limits).unwrap();
    assert_eq!(r_us.deliver(empty_us.clone()).unwrap(), Delivery::Applied);
    assert_eq!(r_eu.deliver(empty_us).unwrap(), Delivery::Applied);
    assert_eq!(r_us.deliver(b_us.clone()).unwrap(), Delivery::Applied);
    assert_eq!(r_us.deliver(b_eu.clone()).unwrap(), Delivery::Applied);
    assert_eq!(r_eu.deliver(b_eu).unwrap(), Delivery::Applied);
    assert_eq!(r_eu.deliver(b_us).unwrap(), Delivery::Applied);

    let mut ready_us = Vec::new();
    let mut ready_eu = Vec::new();
    r_us.run_ready(&mut ready_us).unwrap();
    r_eu.run_ready(&mut ready_eu).unwrap();
    assert_eq!(ready_us.len(), 1);
    assert_eq!(ready_us[0].meta, ready_eu[0].meta);
    let mut k_us = ready_us[0].keys.clone();
    let mut k_eu = ready_eu[0].keys.clone();
    k_us.sort_unstable();
    k_eu.sort_unstable();
    assert_eq!(k_us, k_eu);
    assert_eq!(r_us.counts().cycles_broken, 0);

    // 3. Inject a +500 ms forward clock jump while a multi-home transaction waits on EU's piece:
    //    `stragglers_bounded` must produce ZERO false straggler timeouts because `earliest_ns`
    //    stays pinned when ShmBoundedClock detects the step past its lease horizon!
    let t_jump = TxnMeta::stamp_bounded(100, us, us_eu, &owd, &sim_clock).unwrap();
    us_log
        .receive(Piece {
            txn: t_jump,
            keys: vec![77].into_boxed_slice(),
        })
        .unwrap();
    // Advance clock just enough to close US's piece, deliver only US's batch so EU is still missing.
    while us_log.causal_wait_ns(&sim_clock) > 0 {
        sim_clock.advance_ns(10_000_000);
    }
    let only_us = us_log.close_bounded(&sim_clock);
    assert_eq!(r_us.deliver(only_us.clone()).unwrap(), Delivery::Applied);
    assert_eq!(r_eu.deliver(only_us).unwrap(), Delivery::Applied);

    // Now inject +500 ms clock jump!
    sim_clock.inject_clock_jump_ns(500_000_000);
    let jump_bounds = sim_clock.now_bounds();
    assert!(sim_clock.is_disrupted());
    assert!(jump_bounds.uncertainty_ns() >= 500_000_000);

    let mut straggler_errs: Vec<DetockError> = Vec::new();
    let straggling = r_us.stragglers_bounded(&sim_clock, us, &owd, &mut straggler_errs);
    assert!(
        straggling.is_empty() && straggler_errs.is_empty(),
        "+500 ms jump must not trigger false straggler timeouts via stragglers_bounded: {straggler_errs:?}"
    );

    // 4. DISRUPTED fallback: while disrupted, two conflicting transactions stamped during
    //    disruption still close promptly via `close_bounded_with_fallback(..., disrupted = true)`
    //    and converge to identical abort-free execution order across replicas even with cycles!
    sim_clock.set_disrupted(true);
    let _ = sim_clock.now_bounds();
    assert!(sim_clock.is_disrupted());

    let t_cyc_a = TxnMeta::stamp_bounded(201, us, us_eu, &owd, &sim_clock).unwrap();
    let t_cyc_b = TxnMeta::stamp_bounded(202, eu, us_eu, &owd, &sim_clock).unwrap();

    // Deliver t_jump's EU piece + cyclic pair (US orders A before B; EU orders B before A).
    eu_log
        .receive(Piece {
            txn: t_jump,
            keys: vec![88].into_boxed_slice(),
        })
        .unwrap();
    let eu_jump_batch = eu_log.close_bounded_with_fallback(&sim_clock, sim_clock.is_disrupted());
    assert_eq!(eu_jump_batch.pieces.len(), 1);
    r_us.deliver(eu_jump_batch.clone()).unwrap();
    r_eu.deliver(eu_jump_batch).unwrap();

    // Force an inversion across US and EU logs while clock is DISRUPTED.
    us_log
        .receive(Piece {
            txn: t_cyc_a,
            keys: vec![500].into_boxed_slice(),
        })
        .unwrap();
    let us_b1 = us_log.close_bounded_with_fallback(&sim_clock, true);
    us_log
        .receive(Piece {
            txn: t_cyc_b,
            keys: vec![500].into_boxed_slice(),
        })
        .unwrap();
    let us_b2 = us_log.close_bounded_with_fallback(&sim_clock, true);

    eu_log
        .receive(Piece {
            txn: t_cyc_b,
            keys: vec![600].into_boxed_slice(),
        })
        .unwrap();
    let eu_b1 = eu_log.close_bounded_with_fallback(&sim_clock, true);
    eu_log
        .receive(Piece {
            txn: t_cyc_a,
            keys: vec![600].into_boxed_slice(),
        })
        .unwrap();
    let eu_b2 = eu_log.close_bounded_with_fallback(&sim_clock, true);

    // Interleave deliveries oppositely across the two replicas.
    for b in [us_b1.clone(), us_b2.clone(), eu_b1.clone(), eu_b2.clone()] {
        r_us.deliver(b).unwrap();
    }
    for b in [eu_b1, us_b1, eu_b2, us_b2] {
        r_eu.deliver(b).unwrap();
    }

    r_us.run_ready(&mut ready_us).unwrap();
    r_eu.run_ready(&mut ready_eu).unwrap();
    assert_eq!(
        ready_us.len(),
        3,
        "t_jump + cyclic pair must all execute abort-free"
    );
    let metas_us: Vec<_> = ready_us.iter().map(|r| r.meta).collect();
    let metas_eu: Vec<_> = ready_eu.iter().map(|r| r.meta).collect();
    assert_eq!(
        metas_us, metas_eu,
        "all replicas must linearize cycles identically under DISRUPTED fallback"
    );
    for (a, b) in ready_us.iter().zip(&ready_eu) {
        let mut ka = a.keys.clone();
        let mut kb = b.keys.clone();
        ka.sort_unstable();
        kb.sort_unstable();
        assert_eq!(ka, kb);
    }
    assert!(r_us.counts().cycles_broken >= 1);
    assert_eq!(r_us.counts().cycles_broken, r_eu.counts().cycles_broken);
}

#[test]
fn phase8_bounded_clock_feeds_adjudicator_2pc_ordering_uncertainty_and_disrupted_fallback() {
    let sim_clock = SimulatedBoundedClock::new(100_000_000_000, 2_000_000, 100_000_000).unwrap();
    let mut cluster = Cluster::new(Limits {
        groups: 16,
        intents_per_group: 64,
        records_per_group: 64,
        in_flight: 32,
    });

    // 1. Healthy synchronized 2PC transaction across groups 1 and 2.
    let r1 = ClockReading::from_simulated(&sim_clock);
    assert!(!r1.disrupted);
    let mut txn1 = cluster.begin_bounded(1, 1, r1).unwrap();
    assert_eq!(cluster.write(&mut txn1, 1, 10, 1001).unwrap(), Step::Done);
    assert_eq!(cluster.write(&mut txn1, 2, 20, 2002).unwrap(), Step::Done);
    assert_eq!(cluster.stage(&txn1, &[]).unwrap(), Step::Done);

    sim_clock.advance_ns(5_000_000);
    let c1_reading = ClockReading::from_simulated(&sim_clock);
    let c1 = cluster.finish_bounded(&txn1, c1_reading).unwrap();
    assert_eq!(c1.ordering, CommitOrdering::BoundedClock);
    assert_eq!(c1.commit_wait_ns, c1_reading.bounds.uncertainty_ns());
    assert!(c1.commit_wait_ns > 0);
    let Outcome::Committed(ts1) = c1.outcome else {
        panic!("expected committed outcome for txn1");
    };
    assert_eq!(cluster.last_commit_ts(), ts1);

    // 2. Read uncertainty check: reading immediately within the overlapping uncertainty window
    //    returns `BoundedRead::Uncertain`, forcing a read restart; advancing clock past `ts1`
    //    returns `BoundedRead::Certain`.
    let uncertain = cluster.read_bounded(1, 10, c1_reading).unwrap();
    assert_eq!(
        uncertain,
        BoundedRead::Uncertain {
            value: 1001,
            committed_ts: ts1,
            restart_ts: ts1,
        }
    );
    assert_eq!(cluster.counts().uncertainty_restarts, 1);

    sim_clock.advance_ns(10_000_000);
    let clear_reading = ClockReading::from_simulated(&sim_clock);
    assert!(clear_reading.bounds.earliest_ns >= ts1);
    let certain = cluster.read_bounded(1, 10, clear_reading).unwrap();
    assert_eq!(
        certain,
        BoundedRead::Certain {
            value: Some(1001),
            committed_ts: Some(ts1),
        }
    );

    // 3. Inject +500 ms forward clock jump -> DisruptedHlcFallback, strictly monotonic commit ts!
    sim_clock.inject_clock_jump_ns(500_000_000);
    let jump_reading = ClockReading::from_simulated(&sim_clock);
    assert!(jump_reading.disrupted);
    let mut txn2 = cluster.begin_bounded(2, 1, jump_reading).unwrap();
    assert_eq!(cluster.write(&mut txn2, 1, 10, 1002).unwrap(), Step::Done);
    assert_eq!(cluster.stage(&txn2, &[]).unwrap(), Step::Done);
    let c2 = cluster.finish_bounded(&txn2, jump_reading).unwrap();
    assert_eq!(c2.ordering, CommitOrdering::DisruptedHlcFallback);
    assert_eq!(c2.commit_wait_ns, 0);
    let Outcome::Committed(ts2) = c2.outcome else {
        panic!("expected committed outcome for txn2");
    };
    assert!(
        ts2 > ts1,
        "commit ts must remain strictly monotonic across +500 ms jump"
    );

    // 4. Inject -500 ms backward step -> DisruptedHlcFallback, STILL strictly monotonic!
    sim_clock.inject_clock_jump_ns(-500_000_000);
    let back_reading = ClockReading::from_simulated(&sim_clock);
    assert!(back_reading.disrupted);
    let mut txn3 = cluster.begin_bounded(3, 2, back_reading).unwrap();
    assert_eq!(cluster.write(&mut txn3, 2, 20, 2003).unwrap(), Step::Done);
    assert_eq!(cluster.stage(&txn3, &[]).unwrap(), Step::Done);
    let c3 = cluster.finish_bounded(&txn3, back_reading).unwrap();
    assert_eq!(c3.ordering, CommitOrdering::DisruptedHlcFallback);
    let Outcome::Committed(ts3) = c3.outcome else {
        panic!("expected committed outcome for txn3");
    };
    assert!(
        ts3 > ts2,
        "commit ts must never regress across -500 ms backward step ({ts3} <= {ts2})"
    );

    // 5. Explicit DISRUPTED status and expired lease -> DisruptedHlcFallback on commits & reads.
    sim_clock.set_disrupted(true);
    let disrupted_reading = ClockReading::from_simulated(&sim_clock);
    assert!(disrupted_reading.disrupted);
    let mut txn4 = cluster.begin_bounded(4, 3, disrupted_reading).unwrap();
    assert_eq!(cluster.write(&mut txn4, 3, 30, 3004).unwrap(), Step::Done);
    assert_eq!(cluster.stage(&txn4, &[]).unwrap(), Step::Done);
    let c4 = cluster.finish_bounded(&txn4, disrupted_reading).unwrap();
    assert_eq!(c4.ordering, CommitOrdering::DisruptedHlcFallback);
    let Outcome::Committed(ts4) = c4.outcome else {
        panic!("expected committed outcome for txn4");
    };
    assert!(ts4 > ts3);
    assert_eq!(
        cluster.read_bounded(3, 30, disrupted_reading).unwrap(),
        BoundedRead::DisruptedFallback {
            value: Some(3004),
            committed_ts: Some(ts4),
        }
    );

    // 6. Expired lease triggers fallback even when status returns to Synchronized.
    sim_clock.set_disrupted(false);
    sim_clock.expire_lease();
    let expired_reading = ClockReading::from_simulated(&sim_clock);
    assert!(expired_reading.disrupted);
    let mut txn5 = cluster.begin_bounded(5, 3, expired_reading).unwrap();
    assert_eq!(cluster.write(&mut txn5, 3, 31, 3005).unwrap(), Step::Done);
    assert_eq!(cluster.stage(&txn5, &[]).unwrap(), Step::Done);
    let c5 = cluster.finish_bounded(&txn5, expired_reading).unwrap();
    assert_eq!(c5.ordering, CommitOrdering::DisruptedHlcFallback);
    let Outcome::Committed(ts5) = c5.outcome else {
        panic!("expected committed outcome for txn5");
    };
    assert!(ts5 > ts4);

    // 7. Recover clock past the highest HLC floor and confirm BoundedClock resumes cleanly.
    //    Renew lease and jump past the earlier +500 ms jump so new healthy bounds exceed ts5.
    sim_clock.renew_lease(100_000_000);
    sim_clock.inject_clock_jump_ns(600_000_000);
    let _ = sim_clock.now_bounds();
    // Second consecutive in-lease publication clears the transient step disruption flag.
    sim_clock.advance_ns(5_000_000);
    let recovered = ClockReading::from_simulated(&sim_clock);
    assert!(
        !recovered.disrupted,
        "clock should stabilize after consecutive in-lease refresh"
    );
    let mut txn6 = cluster.begin_bounded(6, 4, recovered).unwrap();
    assert_eq!(cluster.write(&mut txn6, 4, 40, 4006).unwrap(), Step::Done);
    assert_eq!(cluster.stage(&txn6, &[]).unwrap(), Step::Done);
    let c6 = cluster.finish_bounded(&txn6, recovered).unwrap();
    assert_eq!(c6.ordering, CommitOrdering::BoundedClock);
    let Outcome::Committed(ts6) = c6.outcome else {
        panic!("expected committed outcome for txn6");
    };
    assert!(ts6 > ts5);

    let counts = cluster.counts();
    assert_eq!(counts.bounded_commits, 2);
    assert_eq!(counts.disrupted_fallbacks, 4);
    assert_eq!(counts.uncertainty_restarts, 1);
}

#[test]
fn phase8_lazy_log_durable_pos_read_durable_linearizability() {
    let log = Arc::new(
        LazyOrderLoglet::new(LazyLogConfig {
            mode: LogOrderingMode::LazyOnRead,
            shard_count: 8,
            replicas_per_shard: 3,
            memory_budget_bytes: 64 << 20,
            target_seal_ns: 100_000_000,
            initial_seal_bytes_per_sec: Some(32 << 20),
        })
        .unwrap(),
    );

    let writers = 4usize;
    let per_writer = 600u64;
    let total = u64::try_from(writers).unwrap() * per_writer;
    let done = Arc::new(AtomicBool::new(false));
    let start = Arc::new(Barrier::new(writers + 2));

    let checks = std::thread::scope(|scope| {
        let writer_handles: Vec<_> = (0..writers)
            .map(|w| {
                let log = Arc::clone(&log);
                let start = Arc::clone(&start);
                scope.spawn(move || {
                    start.wait();
                    for i in 0..per_writer {
                        let shard = u16::try_from((w + usize::try_from(i).unwrap()) % 8).unwrap();
                        let payload = format!("w{w}-i{i}").into_bytes();
                        let hlc = (i + 1) * 16 + u64::try_from(w).unwrap();
                        log.append_unordered(shard, &payload, hlc).unwrap();
                    }
                })
            })
            .collect();

        let r_durable = {
            let log = Arc::clone(&log);
            let done = Arc::clone(&done);
            let start = Arc::clone(&start);
            scope.spawn(move || {
                start.wait();
                let mut observed_checks = 0u64;
                loop {
                    let d = log.durable_pos();
                    if d.0 > 0 {
                        let tail = log.read_durable(LogPos(d.0 - 1)).unwrap();
                        assert!(
                            tail.iter().any(|r| r.pos == d),
                            "linearizability violation: durable_pos()={:?} missing from read_durable({:?})",
                            d,
                            LogPos(d.0 - 1)
                        );
                        observed_checks += 1;
                    }
                    if d.0 >= total && done.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::yield_now();
                }
                observed_checks
            })
        };

        let r_replica = {
            let log = Arc::clone(&log);
            let done = Arc::clone(&done);
            let start = Arc::clone(&start);
            scope.spawn(move || {
                start.wait();
                let mut observed_checks = 0u64;
                let mut replica = 0usize;
                loop {
                    let d = log.durable_pos();
                    if d.0 > 0 {
                        let tail = log.read_from_replica(replica % 3, LogPos(d.0 - 1)).unwrap();
                        assert!(
                            tail.iter().any(|r| r.pos == d),
                            "linearizability violation: durable_pos()={:?} missing from read_from_replica({}, {:?})",
                            d,
                            replica % 3,
                            LogPos(d.0 - 1)
                        );
                        replica += 1;
                        observed_checks += 1;
                    }
                    if d.0 >= total && done.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::yield_now();
                }
                observed_checks
            })
        };

        for handle in writer_handles {
            handle.join().unwrap();
        }
        done.store(true, Ordering::Release);
        (r_durable.join().unwrap(), r_replica.join().unwrap())
    });

    assert!(checks.0 > 0 && checks.1 > 0);
    assert_eq!(log.durable_pos(), LogPos(total));
    let final_records = log.read_durable(LogPos(0)).unwrap();
    assert_eq!(final_records.len(), usize::try_from(total).unwrap());
}

fn make_lazy_loglet() -> Arc<LazyOrderLoglet> {
    Arc::new(
        LazyOrderLoglet::new(LazyLogConfig {
            mode: LogOrderingMode::LazyOnRead,
            shard_count: 4,
            replicas_per_shard: 3,
            memory_budget_bytes: 32 << 20,
            target_seal_ns: 25_000_000,
            initial_seal_bytes_per_sec: Some(16 << 20),
        })
        .unwrap(),
    )
}

fn make_fastpath_loglet() -> Arc<FastPathLoglet> {
    let clock = Arc::new(
        SimulatedBoundedClock::new(1_700_000_000_000_000_000, 250_000, 5_000_000).unwrap(),
    );
    Arc::new(
        FastPathLoglet::new(
            FastPathConfig {
                replica_count: 3,
                local_replica: 1,
                memory_budget_bytes: 32 << 20,
                max_in_flight_proposals: 64,
            },
            clock,
        )
        .unwrap(),
    )
}

/// P3 regression: a waiter parked on `SwappableVirtualLog::wait_durable_past` or `await_durable`
/// across a `hot_swap` away from `LazyOrderLoglet` or `FastPathLoglet` must wake immediately when
/// the successor commits (`< 50 ms` after durability, not stalling to the 3 s deadline).
#[test]
fn p3_hot_swap_from_lazy_and_fastpath_wakes_wait_durable_past_and_await_durable_immediately() {
    type LogletFactory = fn() -> ReplicatedLoglet;
    let scenarios: [(&str, LogletFactory, LogletFactory); 2] = [
        (
            "LazyOrder -> LazyOrder",
            || ReplicatedLoglet::from(make_lazy_loglet()),
            || ReplicatedLoglet::from(make_lazy_loglet()),
        ),
        (
            "FastPath -> FastPath",
            || ReplicatedLoglet::from(make_fastpath_loglet()),
            || ReplicatedLoglet::from(make_fastpath_loglet()),
        ),
    ];

    for (label, mk_first, mk_next) in scenarios {
        // 1. Direct loglet seal wakes blocked `await_durable` with `Err(LimboError::ReadOnly)`.
        {
            let seg = mk_first();
            let t1 = seg.append(b"one", 1).unwrap();
            let p1 = seg
                .await_durable(t1, Instant::now() + Duration::from_secs(5))
                .unwrap();
            assert_eq!(p1, LogPos(1));

            let entered = Arc::new(Barrier::new(2));
            let wait_seg = seg.clone();
            let wait_entered = Arc::clone(&entered);
            let waiter = std::thread::spawn(move || {
                wait_entered.wait();
                let started = Instant::now();
                let res = wait_seg.await_durable(
                    LogTicket::new(LogPos(2)),
                    Instant::now() + Duration::from_secs(3),
                );
                (res, started.elapsed())
            });
            entered.wait();
            let park_deadline = Instant::now() + Duration::from_secs(5);
            while seg.durable_waiter_count() == 0 {
                assert!(
                    Instant::now() < park_deadline,
                    "{label} direct seal waiter did not park on durable_bell"
                );
                std::thread::yield_now();
            }

            let seal_at = Instant::now();
            assert_eq!(seg.seal_for_reconfig().unwrap(), LogPos(1));
            let (res, elapsed) = waiter.join().unwrap();
            let after_seal = seal_at.elapsed();
            assert!(
                matches!(res, Err(LimboError::ReadOnly)),
                "{label} direct seal must wake await_durable(2) with ReadOnly, got {res:?} after {elapsed:?}"
            );
            assert!(
                after_seal < Duration::from_millis(50),
                "{label} direct seal wake took {after_seal:?} (>= 50 ms)"
            );
        }

        // 2. `SwappableVirtualLog::wait_durable_past` follows hot_swap immediately.
        {
            let log = SwappableVirtualLog::new(mk_first(), 4).unwrap();
            let t1 = log.append(b"one", 1).unwrap();
            let p1 = log
                .await_durable(t1, Instant::now() + Duration::from_secs(5))
                .unwrap();
            assert_eq!(p1, LogPos(1));

            let entered = Arc::new(Barrier::new(2));
            let waiter_log = log.clone();
            let waiter_entered = Arc::clone(&entered);
            let waiter = std::thread::spawn(move || {
                waiter_entered.wait();
                let started = Instant::now();
                let res = waiter_log.wait_durable_past(p1, Instant::now() + Duration::from_secs(3));
                (res, started.elapsed())
            });
            entered.wait();
            let park_deadline = Instant::now() + Duration::from_secs(5);
            while log.active_durable_waiter_count() == 0 {
                assert!(
                    Instant::now() < park_deadline,
                    "{label} wait_durable_past waiter did not park on active durable_bell"
                );
                std::thread::yield_now();
            }

            let swap = log.hot_swap(mk_next()).unwrap();
            assert_eq!(swap.sealed_at, LogPos(1));
            assert_eq!(swap.next_base, LogPos(2));

            let t2 = log.append(b"two", 2).unwrap();
            let p2 = log
                .await_durable(t2, Instant::now() + Duration::from_secs(5))
                .unwrap();
            let durable_at = Instant::now();
            assert_eq!(p2, LogPos(2));

            let (res, elapsed) = waiter.join().unwrap();
            let after_durable = durable_at.elapsed();
            assert_eq!(
                res.unwrap(),
                LogPos(2),
                "{label} wait_durable_past must follow hot_swap and return pos 2"
            );
            assert!(
                after_durable < Duration::from_millis(50),
                "{label} wait_durable_past woke {after_durable:?} after record 2 durable (total {elapsed:?})"
            );
        }

        // 3. `SwappableVirtualLog::await_durable` follows hot_swap seamlessly for future global pos.
        {
            let log = SwappableVirtualLog::new(mk_first(), 4).unwrap();
            let t1 = log.append(b"one", 1).unwrap();
            let p1 = log
                .await_durable(t1, Instant::now() + Duration::from_secs(5))
                .unwrap();
            assert_eq!(p1, LogPos(1));

            let entered = Arc::new(Barrier::new(2));
            let waiter_log = log.clone();
            let waiter_entered = Arc::clone(&entered);
            let waiter = std::thread::spawn(move || {
                waiter_entered.wait();
                let started = Instant::now();
                let res = waiter_log.await_durable(
                    LogTicket::new(LogPos(2)),
                    Instant::now() + Duration::from_secs(3),
                );
                (res, started.elapsed())
            });
            entered.wait();
            let park_deadline = Instant::now() + Duration::from_secs(5);
            while log.active_durable_waiter_count() == 0 {
                assert!(
                    Instant::now() < park_deadline,
                    "{label} await_durable waiter did not park on active durable_bell"
                );
                std::thread::yield_now();
            }

            let _ = log.hot_swap(mk_next()).unwrap();
            let t2 = log.append(b"two", 2).unwrap();
            let p2 = log
                .await_durable(t2, Instant::now() + Duration::from_secs(5))
                .unwrap();
            let durable_at = Instant::now();
            assert_eq!(p2, LogPos(2));

            let (res, elapsed) = waiter.join().unwrap();
            let after_durable = durable_at.elapsed();
            assert_eq!(
                res.unwrap(),
                LogPos(2),
                "{label} await_durable must follow hot_swap and return pos 2"
            );
            assert!(
                after_durable < Duration::from_millis(50),
                "{label} await_durable woke {after_durable:?} after record 2 durable (total {elapsed:?})"
            );
        }
    }
}
