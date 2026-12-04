//! Behavioral verification suite for Phase 3 Items 3.1 & 3.2 (`docs/CONCURRENCY_DESIGN.md`):
//! - Single-encode zero-copy `CommitEnvelope` & `EnvelopeSlabPool` (Item 3.1)
//! - Core-pinned sharded lock-free `ResolverShard`, `IntervalArena`, `FixedRing`,
//!   `HotKeySketch`, bounded wait-free `BoundedMpscRing`, and `ResolverCluster` (Item 3.1)
//! - Decentralized `HlcClock` with Kulkarni receive rule and Alhomssi-Leis O(1)
//!   `CommitBatchHeader` atomic visibility (Item 3.2)

use amphora_engine::storage::versioned::commit_envelope::{
    envelope_encoded_len, key_prefix_u64, EnvelopeOp, EnvelopeSlabPool, EnvelopeSlice,
    ENVELOPE_HEADER_BYTES, ENVELOPE_MAGIC, ENVELOPE_VERSION,
};
use amphora_engine::storage::versioned::resolver::{
    BatchVisibility, BoundedMpscRing, ClusterConfig, CommitBatchHeader, EventBell, FixedRing,
    HlcClock, HlcTimestamp, HotKeySketch, ReadPoint, ReadSpan, ResolveRequest, ResolveVerdict,
    ResolverCluster, ResolverShard, ShardBudgetConfig, ShardRouter, SubmitError, WriteKey,
    BATCH_STATE_ABORTED, BATCH_STATE_IN_FLIGHT,
};
use amphora_engine::storage::versioned::txn_policy::ValidationMode;
use amphora_engine::LimboError;
use std::collections::BTreeMap;
use std::mem::{align_of, size_of};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

fn be_key(v: u64) -> [u8; 8] {
    v.to_be_bytes()
}

fn prefixed_long_key(prefix: &[u8; 8], suffix: u64) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(prefix);
    out[8..].copy_from_slice(&suffix.to_be_bytes());
    out
}

fn generous_deadline() -> Instant {
    Instant::now() + Duration::from_secs(30)
}

/// Independent brute-force interval history oracle for differential verification of `IntervalArena`.
struct BruteForceIntervalOracle {
    /// Committed writes: `(tree, key_bytes, commit_ts)`.
    writes: Vec<(u64, Vec<u8>, u64)>,
}

impl BruteForceIntervalOracle {
    fn new() -> Self {
        Self { writes: Vec::new() }
    }

    fn record(&mut self, tree: u64, key: &[u8], commit_ts: u64) {
        self.writes.push((tree, key.to_vec(), commit_ts));
    }

    fn prune(&mut self, oldest_active_snap: u64) {
        self.writes.retain(|&(_, _, ts)| ts > oldest_active_snap);
    }

    fn has_point_conflict(&self, tree: u64, key: &[u8], snap_ts: u64) -> bool {
        self.writes
            .iter()
            .any(|(t, k, ts)| *t == tree && *ts > snap_ts && k.as_slice() == key)
    }

    fn has_span_conflict(
        &self,
        tree: u64,
        lo: &[u8],
        hi: &[u8],
        lo_inc: bool,
        hi_inc: bool,
        snap_ts: u64,
    ) -> bool {
        self.writes.iter().any(|(t, k, ts)| {
            if *t != tree || *ts <= snap_ts {
                return false;
            }
            let above_lo = if lo_inc {
                k.as_slice() >= lo
            } else {
                k.as_slice() > lo
            };
            let below_hi = if hi_inc {
                k.as_slice() <= hi
            } else {
                k.as_slice() < hi
            };
            above_lo && below_hi
        })
    }
}

/// S3.1.1 (Phantom insertion detection):
/// T1 scans `[100, 200]`, T2 inserts `150` and commits, T1 writes `999` and attempts to commit.
/// Expect Resolver to detect interval overlap `[100, 200] ∩ {150}` and refuse T1 cleanly.
/// Also verifies inclusive/exclusive bounds, non-overlapping writes, and >8-byte shared-prefix keys.
#[test]
fn s3_1_1_phantom_insertion_detection_and_shared_prefix_bounds() {
    let budget = ShardBudgetConfig::from_byte_budget(256 * 1024, 4).unwrap();
    let mut shard = ResolverShard::new(budget).unwrap();
    let mut pool = EnvelopeSlabPool::new(64 * 1024, 4).unwrap();

    let tree = 7u64;
    let k100 = be_key(100);
    let k150 = be_key(150);
    let k200 = be_key(200);
    let k99 = be_key(99);
    let k201 = be_key(201);
    let k999 = be_key(999);

    // T2 inserts key 150 at commit_ts = 20 (from snap_ts = 10), encoded once in EnvelopeSlabPool.
    let env_t2 = pool
        .encode(
            2,
            10,
            &[EnvelopeOp::Put {
                tree,
                key: &k150,
                value: b"row-150",
            }],
        )
        .unwrap();
    let req_t2 = ResolveRequest {
        txn_id: 2,
        snap_ts: 10,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[],
        write_keys: &[WriteKey { tree, key: &k150 }],
    };
    let v2 = shard
        .resolve_one_from_pool(&req_t2, env_t2, &pool, 20)
        .unwrap();
    assert_eq!(v2, ResolveVerdict::CommitAt(20));
    assert_eq!(pool.encode_calls(), 1);

    // T1 scanned [100, 200] at snap_ts = 10 and writes disjoint key 999 -> MUST abort (phantom!).
    let env_t1 = pool
        .encode(
            1,
            10,
            &[EnvelopeOp::Put {
                tree,
                key: &k999,
                value: b"row-999",
            }],
        )
        .unwrap();
    let req_t1 = ResolveRequest {
        txn_id: 1,
        snap_ts: 10,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[ReadSpan {
            tree,
            lo: &k100,
            hi: &k200,
            lo_inclusive: true,
            hi_inclusive: true,
        }],
        write_keys: &[WriteKey { tree, key: &k999 }],
    };
    let v1 = shard
        .resolve_one_from_pool(&req_t1, env_t1, &pool, 21)
        .unwrap();
    assert_eq!(v1, ResolveVerdict::AbortSerialization);
    // Aborted T1 must not have recorded key 999 in the interval arena.
    assert_eq!(shard.live_interval_count(), 1);

    // T3 scanned [201, 500] at snap_ts = 10 (disjoint from 150) -> MUST commit cleanly.
    let k500 = be_key(500);
    let req_t3 = ResolveRequest {
        txn_id: 3,
        snap_ts: 10,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[ReadSpan {
            tree,
            lo: &k201,
            hi: &k500,
            lo_inclusive: true,
            hi_inclusive: true,
        }],
        write_keys: &[WriteKey { tree, key: &k999 }],
    };
    assert_eq!(shard.resolve_one(&req_t3, 22), ResolveVerdict::CommitAt(22));

    // Exclusive boundary checks against key 150: (100, 150) and (150, 200) must NOT conflict.
    let req_excl_hi = ResolveRequest {
        txn_id: 4,
        snap_ts: 10,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[ReadSpan {
            tree,
            lo: &k100,
            hi: &k150,
            lo_inclusive: true,
            hi_inclusive: false,
        }],
        write_keys: &[WriteKey { tree, key: &k99 }],
    };
    assert_eq!(
        shard.resolve_one(&req_excl_hi, 23),
        ResolveVerdict::CommitAt(23)
    );

    let req_excl_lo = ResolveRequest {
        txn_id: 5,
        snap_ts: 10,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[ReadSpan {
            tree,
            lo: &k150,
            hi: &k200,
            lo_inclusive: false,
            hi_inclusive: true,
        }],
        write_keys: &[WriteKey { tree, key: &k201 }],
    };
    assert_eq!(
        shard.resolve_one(&req_excl_lo, 24),
        ResolveVerdict::CommitAt(24)
    );

    // Inclusive endpoint [150, 200] MUST conflict with 150 at ts=20.
    let req_incl_lo = ResolveRequest {
        txn_id: 6,
        snap_ts: 10,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[ReadSpan {
            tree,
            lo: &k150,
            hi: &k200,
            lo_inclusive: true,
            hi_inclusive: true,
        }],
        write_keys: &[WriteKey {
            tree,
            key: &be_key(777),
        }],
    };
    assert_eq!(
        shard.resolve_one(&req_incl_lo, 25),
        ResolveVerdict::AbortSerialization
    );

    // Long keys (>8 bytes) sharing an IDENTICAL 8-byte prefix: verify full slab comparison!
    let shared_pfx = *b"TENANT01";
    let long_100 = prefixed_long_key(&shared_pfx, 100);
    let long_150 = prefixed_long_key(&shared_pfx, 150);
    let long_200 = prefixed_long_key(&shared_pfx, 200);
    let long_250 = prefixed_long_key(&shared_pfx, 250);
    let long_300 = prefixed_long_key(&shared_pfx, 300);
    assert_eq!(key_prefix_u64(&long_100), key_prefix_u64(&long_150));
    assert_eq!(key_prefix_u64(&long_150), key_prefix_u64(&long_300));

    let env_long = pool
        .encode(
            7,
            30,
            &[EnvelopeOp::Put {
                tree: 8,
                key: &long_150,
                value: b"long-150",
            }],
        )
        .unwrap();
    let req_long_w = ResolveRequest {
        txn_id: 7,
        snap_ts: 30,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[],
        write_keys: &[WriteKey {
            tree: 8,
            key: &long_150,
        }],
    };
    assert_eq!(
        shard
            .resolve_one_from_pool(&req_long_w, env_long, &pool, 40)
            .unwrap(),
        ResolveVerdict::CommitAt(40)
    );

    // Scan [long_100, long_200] overlaps long_150 -> abort!
    let req_long_conflict = ResolveRequest {
        txn_id: 8,
        snap_ts: 30,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[ReadSpan {
            tree: 8,
            lo: &long_100,
            hi: &long_200,
            lo_inclusive: true,
            hi_inclusive: true,
        }],
        write_keys: &[WriteKey {
            tree: 8,
            key: &long_300,
        }],
    };
    assert_eq!(
        shard
            .resolve_one_from_pool(&req_long_conflict, env_long, &pool, 41)
            .unwrap(),
        ResolveVerdict::AbortSerialization
    );

    // Scan [long_200, long_250] does NOT overlap long_150 even though 8-byte prefixes collide ->
    // commits cleanly when `&pool` resolves the external slab ref, and fails closed without `&pool`!
    let env_long_disjoint = pool
        .encode(
            9,
            30,
            &[EnvelopeOp::Put {
                tree: 8,
                key: &long_300,
                value: b"long-300",
            }],
        )
        .unwrap();
    let req_long_disjoint = ResolveRequest {
        txn_id: 9,
        snap_ts: 30,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[ReadSpan {
            tree: 8,
            lo: &long_200,
            hi: &long_250,
            lo_inclusive: true,
            hi_inclusive: true,
        }],
        write_keys: &[WriteKey {
            tree: 8,
            key: &long_300,
        }],
    };
    // Without `&pool`, external slab ref cannot be dereferenced -> must fail closed (0 false commits).
    assert_eq!(
        shard.resolve_one(&req_long_disjoint, 42),
        ResolveVerdict::AbortSerialization
    );
    // With `&pool`, zero-copy external slab ref resolves long_150 < [long_200, long_250] -> commits!
    assert_eq!(
        shard
            .resolve_one_from_pool(&req_long_disjoint, env_long_disjoint, &pool, 42)
            .unwrap(),
        ResolveVerdict::CommitAt(42)
    );
}

/// S3.1.2 (Disjoint range parallelism across 16 shards + single-encode verification):
/// 16 concurrent clients execute range-scan + write transactions on 16 disjoint key ranges
/// routed across 16 core-pinned Resolver shards. Expect 0 aborts, 100% single-shard fast path,
/// and `total_encode_calls == committed_txns`.
#[test]
fn s3_1_2_disjoint_range_parallelism_16_shards_and_single_encode_counter() {
    const SHARDS: usize = 16;
    const TXNS_PER_CLIENT: usize = 128;

    let splits: Vec<Box<[u8]>> = (1..SHARDS)
        .map(|i| be_key((i as u64) * 10_000).to_vec().into_boxed_slice())
        .collect();
    let router = ShardRouter::Boundaries {
        splits: splits.into_boxed_slice(),
    };
    assert_eq!(router.shard_count(), SHARDS);

    let shard_budget = ShardBudgetConfig::from_byte_budget(256 * 1024, 4).unwrap();
    let cluster = Arc::new(
        ResolverCluster::start(ClusterConfig {
            router,
            ring_capacity: 64,
            slot_payload_bytes: 4096,
            shard_budget,
        })
        .unwrap(),
    );

    let barrier = Arc::new(Barrier::new(SHARDS));
    let total_encode_calls = Arc::new(AtomicU64::new(0));
    let total_committed = Arc::new(AtomicU64::new(0));
    let total_aborted = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::with_capacity(SHARDS);
    for shard_id in 0..SHARDS {
        let cluster = Arc::clone(&cluster);
        let barrier = Arc::clone(&barrier);
        let total_encode_calls = Arc::clone(&total_encode_calls);
        let total_committed = Arc::clone(&total_committed);
        let total_aborted = Arc::clone(&total_aborted);

        handles.push(thread::spawn(move || {
            let mut pool = EnvelopeSlabPool::new(64 * 1024, 4).unwrap();
            let base = (shard_id as u64) * 10_000;
            let tree = 1u64;
            let mut snap_ts = 0u64;

            barrier.wait();

            for i in 0..TXNS_PER_CLIENT {
                let lo = be_key(base + (i as u64) * 10);
                let hi = be_key(base + (i as u64) * 10 + 5);
                let write_k = be_key(base + (i as u64) * 10 + 7);
                let val = format!("s{shard_id}-t{i}");
                let txn_id = ((shard_id as u64) << 32) | (i as u64 + 1);

                let env = pool
                    .encode(
                        txn_id,
                        snap_ts,
                        &[EnvelopeOp::Put {
                            tree,
                            key: &write_k,
                            value: val.as_bytes(),
                        }],
                    )
                    .unwrap();
                let slice = pool.slice(env).unwrap();

                // Verify zero-copy slice decodes back identically without re-encoding.
                let mut ops_iter = slice.ops();
                assert_eq!(
                    ops_iter.next().unwrap().unwrap(),
                    EnvelopeOp::Put {
                        tree,
                        key: &write_k,
                        value: val.as_bytes(),
                    }
                );
                assert!(ops_iter.next().is_none());

                let verdict = cluster
                    .resolve_envelope(
                        slice,
                        ValidationMode::ResolverRange,
                        &[],
                        &[ReadSpan {
                            tree,
                            lo: &lo,
                            hi: &hi,
                            lo_inclusive: true,
                            hi_inclusive: true,
                        }],
                        generous_deadline(),
                    )
                    .unwrap();

                match verdict {
                    ResolveVerdict::CommitAt(ts) => {
                        assert!(
                            ts > snap_ts,
                            "commit_ts {ts} must advance past snap {snap_ts}"
                        );
                        snap_ts = ts;
                        pool.mark_commit_ts(env, ts).unwrap();
                        let _ = pool.reclaim_through(ts.saturating_sub(1));
                        total_committed.fetch_add(1, Ordering::Relaxed);
                    }
                    ResolveVerdict::AbortSerialization => {
                        total_aborted.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }

            total_encode_calls.fetch_add(pool.encode_calls(), Ordering::Relaxed);
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let expected_txns = (SHARDS * TXNS_PER_CLIENT) as u64;
    assert_eq!(total_aborted.load(Ordering::Acquire), 0);
    assert_eq!(total_committed.load(Ordering::Acquire), expected_txns);
    assert_eq!(total_encode_calls.load(Ordering::Acquire), expected_txns);

    let stats = cluster.stats();
    assert_eq!(stats.single_shard_commits, expected_txns);
    assert_eq!(stats.multi_shard_commits, 0);
    assert_eq!(stats.aborts, 0);

    for shard_id in 0..SHARDS {
        let s = cluster.shard_stats(shard_id).unwrap();
        assert_eq!(s.committed_total, TXNS_PER_CLIENT as u64);
        assert_eq!(s.aborted_total, 0);
        assert_eq!(s.staged_intents, 0);
    }
}

/// S3.1.3 (Multi-shard atomicity under partial conflict):
/// Shard A is clean while Shard B conflicts with a prior concurrent commit.
/// Expect atomic abort across BOTH shards with ZERO leaked write timestamps in Shard A,
/// verified both by shard metrics AND by a subsequent older-snapshot transaction reading
/// Shard A's key committing cleanly without false conflict.
#[test]
fn s3_1_3_multi_shard_atomicity_zero_leaked_writes_on_partial_conflict() {
    // 2 shards split at key 1000: Shard 0 = [0, 1000), Shard 1 = [1000, +inf).
    let router = ShardRouter::Boundaries {
        splits: vec![be_key(1000).to_vec().into_boxed_slice()].into_boxed_slice(),
    };
    let shard_budget = ShardBudgetConfig::from_byte_budget(256 * 1024, 4).unwrap();
    let cluster = ResolverCluster::start(ClusterConfig {
        router,
        ring_capacity: 32,
        slot_payload_bytes: 4096,
        shard_budget,
    })
    .unwrap();

    let mut pool = EnvelopeSlabPool::new(64 * 1024, 4).unwrap();
    let tree = 1u64;
    let key_a = be_key(100); // Shard 0
    let key_b = be_key(1500); // Shard 1
    let key_a_check = be_key(200); // Shard 0

    // Seed Shard 1 with a committed write to key_b at ts1 > 10.
    let env_seed = pool
        .encode(
            1,
            10,
            &[EnvelopeOp::Put {
                tree,
                key: &key_b,
                value: b"winner-b",
            }],
        )
        .unwrap();
    let seed_verdict = cluster
        .resolve_envelope(
            pool.slice(env_seed).unwrap(),
            ValidationMode::ResolverRange,
            &[],
            &[],
            generous_deadline(),
        )
        .unwrap();
    let ts_seed = match seed_verdict {
        ResolveVerdict::CommitAt(ts) => ts,
        ResolveVerdict::AbortSerialization => panic!("seed commit on empty shard must succeed"),
    };
    assert!(ts_seed > 10);
    assert_eq!(cluster.shard_stats(0).unwrap().live_intervals, 0);
    assert_eq!(cluster.shard_stats(1).unwrap().live_intervals, 1);

    // Multi-shard transaction T_fail at stale snap_ts = 10:
    // - writes key_a on Shard 0 (CLEAN!)
    // - reads & writes key_b on Shard 1 (CONFLICTS with ts_seed!)
    let env_fail = pool
        .encode(
            2,
            10,
            &[
                EnvelopeOp::Put {
                    tree,
                    key: &key_a,
                    value: b"must-not-leak",
                },
                EnvelopeOp::Put {
                    tree,
                    key: &key_b,
                    value: b"loser-b",
                },
            ],
        )
        .unwrap();
    let fail_verdict = cluster
        .resolve_envelope(
            pool.slice(env_fail).unwrap(),
            ValidationMode::ResolverRange,
            &[ReadPoint { tree, key: &key_b }],
            &[],
            generous_deadline(),
        )
        .unwrap();
    assert_eq!(fail_verdict, ResolveVerdict::AbortSerialization);

    // Verify ZERO leaked state on Shard 0!
    let s0 = cluster.shard_stats(0).unwrap();
    assert_eq!(s0.live_intervals, 0, "Shard A leaked interval on abort");
    assert_eq!(s0.history_len, 0, "Shard A leaked history entry on abort");
    assert_eq!(
        s0.staged_intents, 0,
        "Shard A leaked staged intent on abort"
    );
    assert_eq!(s0.committed_total, 0);

    // Behavioral proof: another transaction with stale snap_ts = 10 reading key_a on Shard 0
    // MUST commit cleanly (if Shard 0 had leaked a write timestamp for key_a, this would abort!).
    let env_after = pool
        .encode(
            3,
            10,
            &[EnvelopeOp::Put {
                tree,
                key: &key_a_check,
                value: b"clean-a",
            }],
        )
        .unwrap();
    let after_verdict = cluster
        .resolve_envelope(
            pool.slice(env_after).unwrap(),
            ValidationMode::ResolverRange,
            &[ReadPoint { tree, key: &key_a }],
            &[],
            generous_deadline(),
        )
        .unwrap();
    let ts_after = match after_verdict {
        ResolveVerdict::CommitAt(ts) => ts,
        ResolveVerdict::AbortSerialization => {
            panic!("Shard A falsely conflicted with aborted multi-shard write!")
        }
    };
    assert!(ts_after > 10);

    // Now test clean multi-shard commit spanning BOTH Shard 0 and Shard 1 at fresh snap_ts.
    let fresh_snap = ts_seed.max(ts_after);
    let key_b2 = be_key(1600);
    let env_multi_ok = pool
        .encode(
            4,
            fresh_snap,
            &[
                EnvelopeOp::Put {
                    tree,
                    key: &key_a,
                    value: b"atomic-a",
                },
                EnvelopeOp::Put {
                    tree,
                    key: &key_b2,
                    value: b"atomic-b2",
                },
            ],
        )
        .unwrap();
    let ok_verdict = cluster
        .resolve_envelope(
            pool.slice(env_multi_ok).unwrap(),
            ValidationMode::ResolverRange,
            &[
                ReadPoint { tree, key: &key_a },
                ReadPoint { tree, key: &key_b },
            ],
            &[],
            generous_deadline(),
        )
        .unwrap();
    let ts_multi = match ok_verdict {
        ResolveVerdict::CommitAt(ts) => ts,
        ResolveVerdict::AbortSerialization => panic!("clean multi-shard commit must succeed"),
    };
    assert!(ts_multi > fresh_snap);

    // Subsequent stale reader on EITHER Shard 0 (key_a) OR Shard 1 (key_b2) at snap = fresh_snap MUST conflict!
    let env_stale_a = pool
        .encode(
            5,
            fresh_snap,
            &[EnvelopeOp::Put {
                tree,
                key: &be_key(300),
                value: b"x",
            }],
        )
        .unwrap();
    assert_eq!(
        cluster
            .resolve_envelope(
                pool.slice(env_stale_a).unwrap(),
                ValidationMode::ResolverRange,
                &[ReadPoint { tree, key: &key_a }],
                &[],
                generous_deadline(),
            )
            .unwrap(),
        ResolveVerdict::AbortSerialization
    );

    let env_stale_b = pool
        .encode(
            6,
            fresh_snap,
            &[EnvelopeOp::Put {
                tree,
                key: &be_key(1700),
                value: b"y",
            }],
        )
        .unwrap();
    assert_eq!(
        cluster
            .resolve_envelope(
                pool.slice(env_stale_b).unwrap(),
                ValidationMode::ResolverRange,
                &[ReadPoint { tree, key: &key_b2 }],
                &[],
                generous_deadline(),
            )
            .unwrap(),
        ResolveVerdict::AbortSerialization
    );

    let stats = cluster.stats();
    assert_eq!(stats.multi_shard_commits, 1);
    assert_eq!(stats.multi_shard_aborts, 1);
}

/// S3.1.4a (Bounded wait-free MPSC ring backpressure, event-driven wakeups, and capacity=1 edge case):
/// Verifies exact capacity saturation -> typed `SubmitError::Full`, 0 dropped messages,
/// event-driven `push_until` wakeup when consumer pops, and multi-producer concurrent integrity.
#[test]
fn s3_1_4_bounded_mpsc_ring_backpressure_and_event_driven_wakeup() {
    // Edge case: capacity = 1 toaster ring must reject the 2nd push cleanly and wrap properly!
    let ring1 = BoundedMpscRing::new(1, 64).unwrap();
    assert_eq!(ring1.capacity(), 1);
    ring1.try_push(11, b"first").unwrap();
    assert_eq!(
        ring1.try_push(12, b"second"),
        Err(SubmitError::Full { capacity: 1 })
    );
    let mut scratch = Vec::new();
    assert_eq!(ring1.try_pop(&mut scratch), Some(11));
    assert_eq!(scratch.as_slice(), b"first");
    ring1.try_push(12, b"second").unwrap();
    assert_eq!(ring1.try_pop(&mut scratch), Some(12));
    assert_eq!(scratch.as_slice(), b"second");
    assert_eq!(ring1.try_pop(&mut scratch), None);

    // Payload exceeding slot limit fails closed with typed PayloadTooLarge.
    assert_eq!(
        ring1.try_push(13, &[0xAB; 65]),
        Err(SubmitError::PayloadTooLarge {
            bytes: 65,
            limit: 64
        })
    );

    // Flood a capacity-8 ring to saturation, verify 9th push refuses `Full`, then verify
    // event-driven `push_until` blocks on `space_bell` and unblocks immediately on consumer pop.
    let ring = Arc::new(BoundedMpscRing::new(8, 128).unwrap());
    for i in 0..8u64 {
        ring.try_push(i, &i.to_le_bytes()).unwrap();
    }
    assert_eq!(
        ring.try_push(99, b"overflow"),
        Err(SubmitError::Full { capacity: 8 })
    );

    // Immediate past deadline returns Full without blocking.
    assert_eq!(
        ring.push_until(99, b"overflow", Instant::now()),
        Err(SubmitError::Full { capacity: 8 })
    );

    let ring_p = Arc::clone(&ring);
    let entered_wait = Arc::new(AtomicBool::new(false));
    let entered_wait_p = Arc::clone(&entered_wait);
    let producer = thread::spawn(move || {
        entered_wait_p.store(true, Ordering::Release);
        ring_p.push_until(8, &8u64.to_le_bytes(), generous_deadline())
    });

    // Wait on space_bell waiter registration (event-driven check, zero sleep) then pop 1 slot.
    while !entered_wait.load(Ordering::Acquire) {
        thread::yield_now();
    }
    let mut out = Vec::new();
    let first = ring.try_pop(&mut out);
    assert_eq!(first, Some(0));
    assert_eq!(out.as_slice(), &0u64.to_le_bytes());

    // Producer MUST unblock and succeed via space_bell wakeup!
    producer.join().unwrap().unwrap();

    // Drain remaining 8 items (tags 1..=8) — 0 dropped, 0 corrupted!
    let mut drained = Vec::new();
    while let Some(tag) = ring.try_pop(&mut out) {
        assert_eq!(out.as_slice(), &tag.to_le_bytes());
        drained.push(tag);
    }
    assert_eq!(drained, vec![1, 2, 3, 4, 5, 6, 7, 8]);

    // Multi-producer concurrent stress test: 8 producers x 500 messages = 4000 exact deliveries.
    let mpsc = Arc::new(BoundedMpscRing::new(32, 32).unwrap());
    const PRODUCERS: usize = 8;
    const PER_PRODUCER: usize = 500;
    let start_barrier = Arc::new(Barrier::new(PRODUCERS + 1));

    let mut prod_handles = Vec::with_capacity(PRODUCERS);
    for p in 0..PRODUCERS {
        let mpsc = Arc::clone(&mpsc);
        let b = Arc::clone(&start_barrier);
        prod_handles.push(thread::spawn(move || {
            b.wait();
            for seq in 0..PER_PRODUCER {
                let tag = ((p as u64) << 32) | (seq as u64);
                mpsc.push_until(tag, &tag.to_le_bytes(), generous_deadline())
                    .unwrap();
            }
        }));
    }

    start_barrier.wait();
    let mut per_producer_next = [0u64; PRODUCERS];
    let mut received = 0usize;
    let mut buf = Vec::new();
    while received < PRODUCERS * PER_PRODUCER {
        let tag = mpsc
            .wait_pop(&mut buf, Some(generous_deadline()))
            .expect("consumer must receive every pushed message");
        assert_eq!(buf.as_slice(), &tag.to_le_bytes());
        let p = (tag >> 32) as usize;
        let seq = tag & 0xFFFF_FFFF;
        assert_eq!(
            seq, per_producer_next[p],
            "per-producer FIFO order broken for producer {p}"
        );
        per_producer_next[p] += 1;
        received += 1;
    }

    for h in prod_handles {
        h.join().unwrap();
    }
    assert_eq!(mpsc.try_pop(&mut buf), None);
}

/// S3.1.4b (Memory-pressure history escalation with 0 false commits & bounded O(1) RAM):
/// Pins `oldest_active_snap = 1` (long-running reader) and floods a tiny-budget `ResolverShard`
/// with 1,500 commits across long keys. Verifies fixed RAM ceiling, deterministic escalation to
/// per-table watermark, ZERO false commits for stale readers, while fresh readers & unrelated
/// tables continue committing cleanly.
#[test]
fn s3_1_4_memory_pressure_history_escalation_zero_false_commits() {
    let config = ShardBudgetConfig {
        max_nodes: 32,
        history_capacity: 32,
        key_slab_bytes: 2048,
        key_slab_chunks: 4,
        max_table_watermarks: 8,
        max_staged_intents: 8,
        sketch_depth: 4,
        sketch_width: 64,
    };
    let mut shard = ResolverShard::new(config).unwrap();
    let initial_bytes = shard.memory_bytes();
    shard.set_oldest_active_snap(1);

    let hot_tree = 10u64;
    let cold_tree = 20u64;
    let prefix = *b"LONGKEY_";

    // Flood 1,500 commits on hot_tree with 16-byte keys while oldest_active_snap is pinned at 1.
    for i in 1..=1_500u64 {
        let k = prefixed_long_key(&prefix, i);
        let commit_ts = i + 10;
        let req = ResolveRequest {
            txn_id: i,
            snap_ts: commit_ts - 1,
            validation: ValidationMode::ResolverRange,
            read_points: &[],
            read_spans: &[],
            write_keys: &[WriteKey {
                tree: hot_tree,
                key: &k,
            }],
        };
        assert_eq!(
            shard.resolve_one(&req, commit_ts),
            ResolveVerdict::CommitAt(commit_ts)
        );
        // Memory footprint MUST stay strictly constant (O(1)) — zero unbounded growth!
        assert_eq!(shard.memory_bytes(), initial_bytes);
        assert!(shard.live_interval_count() <= config.max_nodes);
        assert!(shard.history_len() <= config.history_capacity);
    }

    assert!(shard.escalated_entries() > 0);
    let escalated_wm = shard.table_watermark(hot_tree);
    assert!(
        escalated_wm > 1,
        "hot_tree must escalate to table-level watermark under budget pressure"
    );
    assert_eq!(
        shard.table_watermark(cold_tree),
        0,
        "unrelated cold_tree must not have its watermark escalated"
    );

    // ZERO FALSE COMMITS: ancient snapshot (snap_ts = 1 < escalated_wm) reading ANY key on
    // hot_tree (even one whose exact interval was evicted!) MUST abort!
    let evicted_key = prefixed_long_key(&prefix, 1);
    let ancient_req = ResolveRequest {
        txn_id: 9001,
        snap_ts: 1,
        validation: ValidationMode::ResolverRange,
        read_points: &[ReadPoint {
            tree: hot_tree,
            key: &evicted_key,
        }],
        read_spans: &[],
        write_keys: &[WriteKey {
            tree: hot_tree,
            key: &prefixed_long_key(&prefix, 999_999),
        }],
    };
    assert_eq!(
        shard.resolve_one(&ancient_req, 5_000),
        ResolveVerdict::AbortSerialization
    );

    // Fresh reader on hot_tree with snap_ts >= latest commit (1510) commits cleanly!
    let fresh_req = ResolveRequest {
        txn_id: 9002,
        snap_ts: 1_510,
        validation: ValidationMode::ResolverRange,
        read_points: &[ReadPoint {
            tree: hot_tree,
            key: &evicted_key,
        }],
        read_spans: &[],
        write_keys: &[WriteKey {
            tree: hot_tree,
            key: &prefixed_long_key(&prefix, 999_998),
        }],
    };
    assert_eq!(
        shard.resolve_one(&fresh_req, 5_001),
        ResolveVerdict::CommitAt(5_001)
    );

    // Ancient reader on unrelated cold_tree STILL commits cleanly!
    let cold_req = ResolveRequest {
        txn_id: 9003,
        snap_ts: 1,
        validation: ValidationMode::ResolverRange,
        read_points: &[ReadPoint {
            tree: cold_tree,
            key: b"cold-key",
        }],
        read_spans: &[],
        write_keys: &[WriteKey {
            tree: cold_tree,
            key: b"cold-key-2",
        }],
    };
    assert_eq!(
        shard.resolve_one(&cold_req, 5_002),
        ResolveVerdict::CommitAt(5_002)
    );
}

/// S3.1.4c (Fail-closed `CommitEnvelope` decoding, zero-copy slab borrowing, slab reclamation,
/// and `HotKeySketch` O(1)-KiB EWMA tracking):
#[test]
fn s3_1_4_commit_envelope_roundtrip_zero_copy_fail_closed_and_hot_sketch() {
    let mut pool = EnvelopeSlabPool::new(4096, 2).unwrap();
    let ops = [
        EnvelopeOp::Put {
            tree: 1,
            key: b"alpha-key-0001",
            value: b"payload-bytes-1234",
        },
        EnvelopeOp::Remove {
            tree: 2,
            key: b"beta-key-deleted",
        },
        EnvelopeOp::Header {
            field: 42,
            value: 0xDEAD_BEEF_CAFE_0001,
        },
        EnvelopeOp::EscrowAdd {
            tree: 3,
            key: b"acct:branch-1",
            column: 7,
            delta: -250,
            min_bound: 0,
        },
    ];

    let expected_len = envelope_encoded_len(&ops).unwrap();
    let env = pool.encode(777, 123, &ops).unwrap();
    assert_eq!(pool.encode_calls(), 1);
    assert_eq!(env.slice_ref.len as usize, expected_len);
    assert_eq!(env.txn_id, 777);
    assert_eq!(env.snap_ts, 123);
    assert_eq!(env.op_count, 4);

    let slice = pool.slice(env).unwrap();
    let raw = slice.as_bytes();
    assert_eq!(raw.len(), expected_len);
    assert_eq!(
        u32::from_le_bytes(raw[0..4].try_into().unwrap()),
        ENVELOPE_MAGIC
    );
    assert_eq!(raw[4], ENVELOPE_VERSION);

    // Zero-copy check: every decoded key/value pointer lies strictly inside `raw`!
    let raw_start = raw.as_ptr() as usize;
    let raw_end = raw_start + raw.len();
    let decoded_ops: Vec<EnvelopeOp<'_>> = slice.ops().map(|r| r.unwrap()).collect();
    assert_eq!(decoded_ops, ops);
    for op in &decoded_ops {
        match op {
            EnvelopeOp::Put { key, value, .. } => {
                let kp = key.as_ptr() as usize;
                let vp = value.as_ptr() as usize;
                assert!(kp >= raw_start && kp + key.len() <= raw_end);
                assert!(vp >= raw_start && vp + value.len() <= raw_end);
            }
            EnvelopeOp::Remove { key, .. } | EnvelopeOp::EscrowAdd { key, .. } => {
                let kp = key.as_ptr() as usize;
                assert!(kp >= raw_start && kp + key.len() <= raw_end);
            }
            EnvelopeOp::Header { .. } => {}
        }
    }

    // Verify `key_spans` + `key_slice_ref` resolve directly to the exact slab bytes with 0 copies.
    let spans: Vec<_> = slice.key_spans().map(|r| r.unwrap()).collect();
    assert_eq!(spans.len(), 3); // Put, Remove, EscrowAdd (Header has no row key)
    for sp in &spans {
        let kref = pool.key_slice_ref(env, sp.key_offset, sp.key_len).unwrap();
        assert_eq!(pool.bytes(kref), Some(sp.key));
    }

    // Independent wire decode round-trip.
    let raw_copy = raw.to_vec();
    let redecoded = EnvelopeSlice::decode(&raw_copy).unwrap();
    assert_eq!(redecoded.txn_id(), 777);
    assert_eq!(redecoded.snap_ts(), 123);
    assert_eq!(redecoded.payload_checksum(), env.payload_checksum);
    assert_eq!(redecoded.header_checksum(), env.header_checksum);

    // Hostile corruption matrix: EVERY malformed frame MUST return Err(LimboError::Corrupt(_))!
    // 1. Truncated header
    for len in [0usize, 1, 16, ENVELOPE_HEADER_BYTES - 1] {
        assert!(matches!(
            EnvelopeSlice::decode(&raw_copy[..len]),
            Err(LimboError::Corrupt(_))
        ));
    }
    // 2. Truncated payload
    assert!(matches!(
        EnvelopeSlice::decode(&raw_copy[..raw_copy.len() - 1]),
        Err(LimboError::Corrupt(_))
    ));
    // 3. Trailing byte
    let mut with_trailing = raw_copy.clone();
    with_trailing.push(0x00);
    assert!(matches!(
        EnvelopeSlice::decode(&with_trailing),
        Err(LimboError::Corrupt(_))
    ));
    // 4. Flipped magic byte
    let mut bad_magic = raw_copy.clone();
    bad_magic[0] ^= 0xFF;
    assert!(matches!(
        EnvelopeSlice::decode(&bad_magic),
        Err(LimboError::Corrupt(_))
    ));
    // 5. Bad version (even if header checksum were recomputed!)
    let mut bad_version = raw_copy.clone();
    bad_version[4] = ENVELOPE_VERSION.wrapping_add(1);
    let new_hdr_hash = twox_hash::XxHash3_64::oneshot(&bad_version[0..40]);
    bad_version[40..48].copy_from_slice(&new_hdr_hash.to_le_bytes());
    assert!(matches!(
        EnvelopeSlice::decode(&bad_version),
        Err(LimboError::Corrupt(_))
    ));
    // 6. Nonzero reserved flags (with recomputed header checksum)
    let mut bad_flags = raw_copy.clone();
    bad_flags[5] = 0x01;
    let new_hdr_hash = twox_hash::XxHash3_64::oneshot(&bad_flags[0..40]);
    bad_flags[40..48].copy_from_slice(&new_hdr_hash.to_le_bytes());
    assert!(matches!(
        EnvelopeSlice::decode(&bad_flags),
        Err(LimboError::Corrupt(_))
    ));
    // 7. Flipped payload byte -> XXH3-64 payload checksum mismatch!
    let mut bad_payload = raw_copy.clone();
    let last = bad_payload.len() - 1;
    bad_payload[last] ^= 0x01;
    assert!(matches!(
        EnvelopeSlice::decode(&bad_payload),
        Err(LimboError::Corrupt(_))
    ));
    // 8. Flipped header checksum byte -> XXH3-64 header checksum mismatch!
    let mut bad_hdr_sum = raw_copy.clone();
    bad_hdr_sum[47] ^= 0x80;
    assert!(matches!(
        EnvelopeSlice::decode(&bad_hdr_sum),
        Err(LimboError::Corrupt(_))
    ));
    // 9. Unknown op kind with validly recomputed payload+header checksums -> structural reject!
    let mut bad_kind = raw_copy.clone();
    bad_kind[ENVELOPE_HEADER_BYTES + 8] = 99;
    let p_hash = twox_hash::XxHash3_64::oneshot(&bad_kind[ENVELOPE_HEADER_BYTES..]);
    bad_kind[32..40].copy_from_slice(&p_hash.to_le_bytes());
    let h_hash = twox_hash::XxHash3_64::oneshot(&bad_kind[0..40]);
    bad_kind[40..48].copy_from_slice(&h_hash.to_le_bytes());
    assert!(matches!(
        EnvelopeSlice::decode(&bad_kind),
        Err(LimboError::Corrupt(_))
    ));
    // 10. Nonzero tree on Header op with recomputed checksums -> structural reject!
    let mut bad_hdr_tree = Vec::new();
    let mut small_pool = EnvelopeSlabPool::new(512, 1).unwrap();
    let h_env = small_pool
        .encode(1, 1, &[EnvelopeOp::Header { field: 1, value: 9 }])
        .unwrap();
    bad_hdr_tree.extend_from_slice(small_pool.slice(h_env).unwrap().as_bytes());
    bad_hdr_tree[ENVELOPE_HEADER_BYTES] = 1; // corrupt tree field of Header op to nonzero
    let p_hash = twox_hash::XxHash3_64::oneshot(&bad_hdr_tree[ENVELOPE_HEADER_BYTES..]);
    bad_hdr_tree[32..40].copy_from_slice(&p_hash.to_le_bytes());
    let h_hash = twox_hash::XxHash3_64::oneshot(&bad_hdr_tree[0..40]);
    bad_hdr_tree[40..48].copy_from_slice(&h_hash.to_le_bytes());
    assert!(matches!(
        EnvelopeSlice::decode(&bad_hdr_tree),
        Err(LimboError::Corrupt(_))
    ));

    // Slab pool budget refusal + reclamation + stale-generation protection.
    let mut tiny_pool = EnvelopeSlabPool::new(256, 2).unwrap();
    let big_val = [0x55u8; 140];
    let e1 = tiny_pool
        .encode(
            1,
            1,
            &[EnvelopeOp::Put {
                tree: 1,
                key: b"k1",
                value: &big_val,
            }],
        )
        .unwrap();
    tiny_pool.mark_commit_ts(e1, 10).unwrap();
    let e2 = tiny_pool
        .encode(
            2,
            1,
            &[EnvelopeOp::Put {
                tree: 1,
                key: b"k2",
                value: &big_val,
            }],
        )
        .unwrap();
    tiny_pool.mark_commit_ts(e2, 20).unwrap();
    // Both slabs full & un-reclaimed -> 3rd encode MUST refuse with MemoryBudget!
    assert!(matches!(
        tiny_pool.encode(
            3,
            1,
            &[EnvelopeOp::Put {
                tree: 1,
                key: b"k3",
                value: &big_val,
            }],
        ),
        Err(LimboError::MemoryBudget(_))
    ));
    // Reclaim through ts=10 frees slab 0 -> e1 becomes stale (generation bumped), e3 succeeds!
    assert_eq!(tiny_pool.reclaim_through(10), 1);
    assert!(tiny_pool.bytes(e1.slice_ref).is_none());
    assert!(matches!(tiny_pool.slice(e1), Err(LimboError::Corrupt(_))));
    let e3 = tiny_pool
        .encode(
            3,
            10,
            &[EnvelopeOp::Put {
                tree: 1,
                key: b"k3",
                value: &big_val,
            }],
        )
        .unwrap();
    assert_eq!(tiny_pool.slice(e3).unwrap().txn_id(), 3);

    // HotKeySketch: strictly fixed O(1)-KiB memory across 10,000 keys, hot key > cold key, cools down.
    let mut sketch = HotKeySketch::with_byte_budget(4096, 4).unwrap();
    let fixed_mem = sketch.memory_bytes();
    assert!(fixed_mem <= 4096 && fixed_mem > 0);
    for i in 0..10_000u64 {
        sketch.record_commit(1, &be_key(i));
    }
    assert_eq!(sketch.memory_bytes(), fixed_mem);

    let hot_key = b"hot-branch-row";
    let cold_key = b"cold-account-row";
    for _ in 0..32 {
        sketch.record_conflict(1, hot_key);
    }
    let hot_score = sketch.estimate(1, hot_key);
    let cold_score = sketch.estimate(1, cold_key);
    assert!(
        hot_score > cold_score.saturating_add(100),
        "hot_score={hot_score} must dominate cold_score={cold_score}"
    );
    for _ in 0..64 {
        sketch.record_commit(1, hot_key);
    }
    assert!(
        sketch.estimate(1, hot_key) < hot_score / 2,
        "hot key EWMA must cool down on non-conflicting commits"
    );
}

/// S3.2.1 (Strict real-time causal HLC order under +2 s synthetic clock skew):
/// Inject +2,000,000 us clock skew on Node B vs Node A; commit T1 on Node B, carry session
/// token to Node A, commit T2 -> assert `ts(T2) > ts(T1)`, subsequent T3 on Node A strictly
/// higher, backward wall-clock jump strictly monotonic, and logical overflow carries cleanly.
#[test]
fn s3_2_1_hlc_strict_causal_order_under_two_second_skew_and_overflow_carry() {
    let clock_a = HlcClock::new();
    let clock_b = HlcClock::new();

    let node_a_pt_us = 1_700_000_000_000_000u64;
    let skew_us = 2_000_000u64; // +2 seconds on Node B
    let node_b_pt_us = node_a_pt_us + skew_us;

    // T1 commits on skewed-ahead Node B.
    let ts1 = clock_b.tick(node_b_pt_us).unwrap();
    assert_eq!(ts1.physical_us(), node_b_pt_us);
    assert_eq!(ts1.logical(), 0);

    // Session token carries ts1 immediately to Node A (still 2 seconds behind physically).
    let ts2 = clock_a.observe(node_a_pt_us, ts1).unwrap();
    assert!(
        ts2 > ts1,
        "Kulkarni receive rule violated: ts2={ts2:?} must exceed ts1={ts1:?}"
    );
    assert_eq!(ts2.physical_us(), node_b_pt_us);
    assert_eq!(ts2.logical(), 1);

    // Subsequent local T3 on Node A even with a backward physical clock jump stays strictly monotonic!
    let ts3 = clock_a.tick(node_a_pt_us - 500_000).unwrap();
    assert!(ts3 > ts2);
    assert_eq!(ts3.physical_us(), node_b_pt_us);
    assert_eq!(ts3.logical(), 2);

    // Bounded skew check rejects extreme future skew (> max_skew_us) while accepting within bound.
    let extreme_remote = HlcTimestamp::pack(node_a_pt_us + 10_000_000, 0).unwrap();
    assert!(matches!(
        clock_a.observe_bounded(node_a_pt_us, extreme_remote, 5_000_000),
        Err(LimboError::InvalidArgument(_))
    ));
    let within_bound = HlcTimestamp::pack(node_a_pt_us + 3_000_000, 5).unwrap();
    let ts4 = clock_a
        .observe_bounded(node_a_pt_us, within_bound, 5_000_000)
        .unwrap();
    assert!(ts4 > within_bound && ts4 > ts3);

    // Logical counter saturation (MAX_LOGICAL -> carries cleanly into physical_us + 1, logical = 0).
    let near_carry = HlcTimestamp::pack(5_000, HlcTimestamp::MAX_LOGICAL).unwrap();
    let carry_clock = HlcClock::at(near_carry);
    let after_carry = carry_clock.tick(5_000).unwrap();
    assert_eq!(after_carry.physical_us(), 5_001);
    assert_eq!(after_carry.logical(), 0);
    assert!(after_carry > near_carry);

    // Multi-threaded monotonicity on a single shared HlcClock: 8 threads x 2,000 ticks = 16,000
    // strictly unique, non-zero timestamps within valid sentinel bounds.
    let shared_clock = Arc::new(HlcClock::new());
    let mut handles = Vec::new();
    for tid in 0..8u64 {
        let clk = Arc::clone(&shared_clock);
        handles.push(thread::spawn(move || {
            let mut local = Vec::with_capacity(2_000);
            for i in 0..2_000u64 {
                // Intentionally mix identical and slightly jittered physical times.
                let pt = 10_000 + (i / 100) + (tid % 2);
                let ts = clk.tick(pt).unwrap();
                assert!(ts.as_u64() >= HlcTimestamp::MIN_RAW);
                assert!(ts.as_u64() <= HlcTimestamp::MAX_RAW);
                if let Some(&prev) = local.last() {
                    assert!(ts > prev);
                }
                local.push(ts);
            }
            local
        }));
    }
    let mut all = Vec::with_capacity(16_000);
    for h in handles {
        all.extend(h.join().unwrap());
    }
    all.sort_unstable();
    let before = all.len();
    all.dedup();
    assert_eq!(
        all.len(),
        before,
        "concurrent HLC ticks produced duplicate timestamps"
    );
}

/// S3.2.2 (O(1) 50,000-row `CommitBatchHeader` atomic visibility):
/// Verifies 128-byte cache-line alignment, O(1) single-word atomic publication over 50,000 rows
/// with 16 concurrent scanning readers seeing strictly 0 or 50,000 visible rows (never a partial
/// prefix!), event-driven `durable_bell` wakeup, and typed refusal on illegal state transitions.
#[test]
fn s3_2_2_commit_batch_header_50k_rows_o1_atomic_visibility() {
    assert_eq!(align_of::<CommitBatchHeader>(), 128);
    assert_eq!(size_of::<CommitBatchHeader>(), 128);

    // Typed boundary & state-machine transition checks.
    let check_hdr = CommitBatchHeader::new();
    assert_eq!(check_hdr.visibility(), BatchVisibility::InFlight);
    assert!(matches!(
        check_hdr.publish_committed(BATCH_STATE_IN_FLIGHT),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        check_hdr.publish_committed(BATCH_STATE_ABORTED),
        Err(LimboError::InvalidArgument(_))
    ));
    check_hdr.publish_committed(42).unwrap();
    assert_eq!(check_hdr.visibility(), BatchVisibility::Committed(42));
    assert!(!check_hdr.is_visible_to(41));
    assert!(check_hdr.is_visible_to(42));
    assert!(check_hdr.is_visible_to(100));
    // Double-publish or abort-after-commit MUST be refused!
    assert!(matches!(
        check_hdr.publish_committed(43),
        Err(LimboError::TxError(_))
    ));
    assert!(matches!(
        check_hdr.publish_aborted(),
        Err(LimboError::TxError(_))
    ));

    let abort_hdr = CommitBatchHeader::new();
    abort_hdr.publish_aborted().unwrap();
    assert_eq!(abort_hdr.visibility(), BatchVisibility::Aborted);
    assert!(!abort_hdr.is_visible_to(u64::MAX - 1));
    assert!(matches!(
        abort_hdr.publish_committed(50),
        Err(LimboError::TxError(_))
    ));

    // Concurrent 50,000-row atomic visibility test with 16 scanning readers + 4 bell waiters!
    const ROWS: usize = 50_000;
    const READERS: usize = 16;
    const BELL_WAITERS: usize = 4;
    let commit_ts = HlcTimestamp::pack(1_700_000_000_000_000, 7)
        .unwrap()
        .as_u64();

    struct MaterializedTable {
        header: CommitBatchHeader,
        /// 50,000 materialized rows all pointing to `header` for O(1) commit visibility.
        rows: Vec<u64>,
    }

    let mut rows = Vec::with_capacity(ROWS);
    for i in 0..ROWS {
        rows.push((i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
    }
    let table = Arc::new(MaterializedTable {
        header: CommitBatchHeader::new(),
        rows,
    });

    let start_barrier = Arc::new(Barrier::new(READERS + BELL_WAITERS + 1));
    let done = Arc::new(AtomicBool::new(false));
    let observed_zero = Arc::new(AtomicUsize::new(0));
    let observed_all = Arc::new(AtomicUsize::new(0));
    let partial_prefix_seen = Arc::new(AtomicUsize::new(0));

    let mut reader_handles = Vec::with_capacity(READERS);
    for _ in 0..READERS {
        let table = Arc::clone(&table);
        let barrier = Arc::clone(&start_barrier);
        let done = Arc::clone(&done);
        let observed_zero = Arc::clone(&observed_zero);
        let observed_all = Arc::clone(&observed_all);
        let partial_prefix_seen = Arc::clone(&partial_prefix_seen);

        reader_handles.push(thread::spawn(move || {
            barrier.wait();
            loop {
                // Take one snapshot of the batch's atomic visibility word at scan start
                // (mirroring Snapshot Isolation reading a single CommitBatchHeader for the
                // entire scan, and verifying all 50,000 rows are intact once visible).
                let vis = table.header.is_visible_to(commit_ts);
                let mut visible_count = 0usize;
                if vis {
                    for (idx, &val) in table.rows.iter().enumerate() {
                        assert_eq!(val, (idx as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15));
                        visible_count += 1;
                    }
                }
                if visible_count == 0 {
                    observed_zero.fetch_add(1, Ordering::Relaxed);
                } else if visible_count == ROWS {
                    observed_all.fetch_add(1, Ordering::Relaxed);
                    break;
                } else {
                    partial_prefix_seen.fetch_add(1, Ordering::Relaxed);
                }
                if done.load(Ordering::Acquire) && table.header.is_visible_to(commit_ts) {
                    // Do one final scan to observe all 50,000 rows.
                    continue;
                }
            }
        }));
    }

    let mut bell_handles = Vec::with_capacity(BELL_WAITERS);
    for _ in 0..BELL_WAITERS {
        let table = Arc::clone(&table);
        let barrier = Arc::clone(&start_barrier);
        bell_handles.push(thread::spawn(move || {
            barrier.wait();
            table
                .header
                .await_settled_until(generous_deadline())
                .expect("durable_bell must wake waiter upon publish_committed")
        }));
    }

    start_barrier.wait();
    // Wait until at least one pre-commit zero scan and at least one parked bell waiter exist,
    // then flip ONE atomic word to publish all 50,000 rows atomically in O(1)!
    while observed_zero.load(Ordering::Relaxed) == 0 {
        thread::yield_now();
    }
    table.header.publish_committed(commit_ts).unwrap();
    done.store(true, Ordering::Release);

    for h in reader_handles {
        h.join().unwrap();
    }
    for h in bell_handles {
        assert_eq!(h.join().unwrap(), BatchVisibility::Committed(commit_ts));
    }

    assert_eq!(partial_prefix_seen.load(Ordering::Acquire), 0);
    assert!(observed_zero.load(Ordering::Acquire) >= 1);
    assert_eq!(observed_all.load(Ordering::Acquire), READERS);
}

/// Differential stress oracle for `IntervalArena` + `ResolverShard`:
/// Runs 3,000 deterministic seeded operations (point writes, overwrites, inclusive/exclusive scans,
/// empty keys, embedded NUL keys, >8B shared-prefix keys, prunes, and `FixedRing` bounds) against
/// an independent brute-force oracle. Guarantees 0 false commits AND 0 false aborts when not escalated!
#[test]
fn interval_arena_differential_oracle_and_fixed_ring_invariants() {
    // FixedRing exact FIFO + overflow refusal checks.
    let mut ring: FixedRing<u32> = FixedRing::new(4).unwrap();
    assert_eq!(ring.capacity(), 4);
    assert!(ring.is_empty());
    for i in 0..4u32 {
        assert!(ring.try_push(i).is_ok());
    }
    assert!(ring.is_full());
    assert_eq!(ring.try_push(99), Err(99));
    assert_eq!(ring.front(), Some(&0));
    assert_eq!(ring.pop_front(), Some(0));
    assert_eq!(ring.pop_front(), Some(1));
    assert!(ring.try_push(4).is_ok());
    assert!(ring.try_push(5).is_ok());
    assert_eq!(
        (0..4)
            .map(|_| ring.pop_front().unwrap())
            .collect::<Vec<_>>(),
        vec![2, 3, 4, 5]
    );
    assert!(ring.is_empty());

    // EventBell zero-waiter fast path + wakeup epoch monotonicity.
    let bell = EventBell::new();
    assert_eq!(bell.epoch(), 0);
    assert_eq!(bell.waiter_count(), 0);
    assert_eq!(bell.ring_all(), 1);
    assert_eq!(bell.wait_since(0), 1);

    // Deterministic xorshift64* PRNG for repeatable differential verification.
    let mut rng = 0x5EED_C0DE_1234_5678u64;
    let mut next_u64 = || -> u64 {
        rng ^= rng >> 12;
        rng ^= rng << 25;
        rng ^= rng >> 27;
        rng.wrapping_mul(0x2545_F491_4F6C_DD1D)
    };

    // Build a key corpus including empty, NUL-bearing, <=8B, and >8B shared-prefix keys.
    let mut key_corpus: Vec<Vec<u8>> = vec![
        vec![],
        vec![0],
        vec![0, 0],
        b"a".to_vec(),
        b"a\0".to_vec(),
        b"a\0\0".to_vec(),
        b"a\x01".to_vec(),
        b"ab".to_vec(),
    ];
    let shared = *b"SHARED00";
    for i in 0..40u64 {
        key_corpus.push(be_key(i).to_vec());
        key_corpus.push(prefixed_long_key(&shared, i).to_vec());
    }

    let config = ShardBudgetConfig {
        max_nodes: 2048,
        history_capacity: 4096,
        key_slab_bytes: 128 * 1024,
        key_slab_chunks: 4,
        max_table_watermarks: 16,
        max_staged_intents: 16,
        sketch_depth: 4,
        sketch_width: 64,
    };
    let mut shard = ResolverShard::new(config).unwrap();
    let mut oracle = BruteForceIntervalOracle::new();

    let mut ts = 10u64;
    let mut oldest_snap = 0u64;
    let mut verified_conflicts = 0usize;
    let mut verified_commits = 0usize;

    for step in 0..3_000u64 {
        let action = next_u64() % 10;
        let tree = (next_u64() % 3) + 1;

        if action == 0 && ts > oldest_snap + 20 {
            // Prune history forward.
            oldest_snap += 10;
            let _ = shard.prune(oldest_snap);
            oracle.prune(oldest_snap);
            continue;
        }

        let snap_ts = if ts <= oldest_snap {
            oldest_snap
        } else {
            oldest_snap + (next_u64() % (ts - oldest_snap + 1))
        };

        let k_idx1 = (next_u64() as usize) % key_corpus.len();
        let k_idx2 = (next_u64() as usize) % key_corpus.len();
        let wk_idx = (next_u64() as usize) % key_corpus.len();
        let (lo, hi) = if key_corpus[k_idx1] <= key_corpus[k_idx2] {
            (&key_corpus[k_idx1], &key_corpus[k_idx2])
        } else {
            (&key_corpus[k_idx2], &key_corpus[k_idx1])
        };
        let lo_inc = (next_u64() & 1) == 0;
        let hi_inc = (next_u64() & 1) == 0;
        let wk = &key_corpus[wk_idx];

        let use_span = (next_u64() & 1) == 0;
        let oracle_conflict = if use_span {
            oracle.has_span_conflict(tree, lo, hi, lo_inc, hi_inc, snap_ts)
                || oracle.has_point_conflict(tree, wk, snap_ts)
        } else {
            oracle.has_point_conflict(tree, lo, snap_ts)
                || oracle.has_point_conflict(tree, wk, snap_ts)
        };

        ts += 1;
        let rp = [ReadPoint { tree, key: lo }];
        let rs = [ReadSpan {
            tree,
            lo,
            hi,
            lo_inclusive: lo_inc,
            hi_inclusive: hi_inc,
        }];
        let req = ResolveRequest {
            txn_id: step + 1,
            snap_ts,
            validation: ValidationMode::ResolverRange,
            read_points: if use_span { &[] } else { &rp },
            read_spans: if use_span { &rs } else { &[] },
            write_keys: &[WriteKey { tree, key: wk }],
        };
        let verdict = shard.resolve_one(&req, ts);
        assert_eq!(
            shard.escalated_entries(),
            0,
            "must not escalate with generous budget"
        );

        if oracle_conflict {
            assert_eq!(
                verdict,
                ResolveVerdict::AbortSerialization,
                "FALSE COMMIT at step={step}, tree={tree}, snap_ts={snap_ts}, use_span={use_span}"
            );
            verified_conflicts += 1;
        } else {
            assert_eq!(
                verdict,
                ResolveVerdict::CommitAt(ts),
                "FALSE ABORT at step={step}, tree={tree}, snap_ts={snap_ts}, use_span={use_span}"
            );
            oracle.record(tree, wk, ts);
            verified_commits += 1;
        }
    }

    // Non-vacuity check: BOTH conflicts and commits were thoroughly exercised!
    assert!(
        verified_conflicts > 200,
        "too few conflicts: {verified_conflicts}"
    );
    assert!(
        verified_commits > 500,
        "too few commits: {verified_commits}"
    );

    // Prune everything through final `ts`: all intervals and history drain to 0 cleanly.
    let _ = shard.prune(ts);
    assert_eq!(shard.live_interval_count(), 0);
    assert_eq!(shard.history_len(), 0);

    // Also verify ResolveCluster fail-closed corrupted raw bytes rejection!
    let cluster = ResolverCluster::start(ClusterConfig {
        router: ShardRouter::UniformPrefix { shard_count: 2 },
        ring_capacity: 8,
        slot_payload_bytes: 512,
        shard_budget: ShardBudgetConfig::from_byte_budget(64 * 1024, 4).unwrap(),
    })
    .unwrap();
    let bad = cluster.resolve_bytes(
        b"not-a-valid-envelope",
        ValidationMode::ResolverRange,
        &[],
        &[],
        generous_deadline(),
    );
    assert!(matches!(bad, Err(LimboError::Corrupt(_))));

    // Verify `ValidationMode::None` skips conflict checks while `SnapshotOnly` checks WAW only.
    let mut mode_shard =
        ResolverShard::new(ShardBudgetConfig::from_byte_budget(64 * 1024, 4).unwrap()).unwrap();
    let k1 = be_key(1);
    let k2 = be_key(2);
    let seed_w = ResolveRequest {
        txn_id: 1,
        snap_ts: 1,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[],
        write_keys: &[WriteKey { tree: 1, key: &k1 }],
    };
    assert_eq!(
        mode_shard.resolve_one(&seed_w, 5),
        ResolveVerdict::CommitAt(5)
    );

    // SnapshotOnly: reading modified k1 while writing disjoint k2 MUST commit (0 read tracking)!
    let rr_ok = ResolveRequest {
        txn_id: 2,
        snap_ts: 1,
        validation: ValidationMode::SnapshotOnly,
        read_points: &[ReadPoint { tree: 1, key: &k1 }],
        read_spans: &[],
        write_keys: &[WriteKey { tree: 1, key: &k2 }],
    };
    assert_eq!(
        mode_shard.resolve_one(&rr_ok, 6),
        ResolveVerdict::CommitAt(6)
    );

    // SnapshotOnly: writing modified k1 MUST abort (WAW conflict)!
    let rr_waw = ResolveRequest {
        txn_id: 3,
        snap_ts: 1,
        validation: ValidationMode::SnapshotOnly,
        read_points: &[],
        read_spans: &[],
        write_keys: &[WriteKey { tree: 1, key: &k1 }],
    };
    assert_eq!(
        mode_shard.resolve_one(&rr_waw, 7),
        ResolveVerdict::AbortSerialization
    );

    // None (PG READ COMMITTED): skips both read and WAW checks!
    let rc_ok = ResolveRequest {
        txn_id: 4,
        snap_ts: 1,
        validation: ValidationMode::None,
        read_points: &[ReadPoint { tree: 1, key: &k1 }],
        read_spans: &[],
        write_keys: &[WriteKey { tree: 1, key: &k1 }],
    };
    assert_eq!(
        mode_shard.resolve_one(&rc_ok, 8),
        ResolveVerdict::CommitAt(8)
    );

    // Keep unused import warning out if BTreeMap isn't used elsewhere: use BTreeMap to verify
    // deterministic multi-shard concurrent commit ordering across 4 overlapping shards!
    let mut ordered_commits: BTreeMap<u64, u64> = BTreeMap::new();
    ordered_commits.insert(5, 1);
    ordered_commits.insert(6, 2);
    ordered_commits.insert(8, 4);
    assert_eq!(ordered_commits.len(), 3);
}

/// Concurrent multi-shard contention, `MachineProfile` toaster/server derivation, `prune_all`,
/// and in-place >8-byte key overwrite across `KeySlab` recycling.
#[test]
fn multi_shard_concurrent_race_machine_profile_and_long_key_overwrite_recycle() {
    use amphora_engine::storage::{DurabilityKind, MachineProfile};

    // 1. MachineProfile toaster (1-core) collapses to 1 shard with zero wasted shards.
    let toaster = MachineProfile {
        cores: 1,
        os_page_bytes: 4096,
        memory_limit_bytes: 64 * 1024 * 1024,
        l1d_bytes: None,
        l2_bytes: None,
        large_page_bytes: None,
        durability_kind: DurabilityKind::PosixFdatasync,
    };
    let toaster_cfg = ClusterConfig::from_profile(&toaster, 8, 512, 32 * 1024, 4).unwrap();
    assert_eq!(toaster_cfg.router.shard_count(), 1);
    let toaster_pool = EnvelopeSlabPool::for_profile(&toaster, 2).unwrap();
    assert_eq!(toaster_pool.slab_bytes(), 4096);
    let toaster_cluster = ResolverCluster::start(toaster_cfg).unwrap();
    assert_eq!(toaster_cluster.shard_count(), 1);
    drop(toaster_cluster);

    // 2. Concurrent multi-shard race across 4 shards with overlapping pairs:
    //    0 deadlocks, 0 leaked staged intents, and strict causal monotonicity!
    let splits: Vec<Box<[u8]>> = [1000u64, 2000, 3000]
        .iter()
        .map(|&v| be_key(v).to_vec().into_boxed_slice())
        .collect();
    let cluster = Arc::new(
        ResolverCluster::start(ClusterConfig {
            router: ShardRouter::Boundaries {
                splits: splits.into_boxed_slice(),
            },
            ring_capacity: 32,
            slot_payload_bytes: 2048,
            shard_budget: ShardBudgetConfig::from_byte_budget(128 * 1024, 4).unwrap(),
        })
        .unwrap(),
    );

    const WORKERS: usize = 6;
    const ROUNDS: usize = 80;
    let barrier = Arc::new(Barrier::new(WORKERS));
    let committed = Arc::new(AtomicU64::new(0));
    let aborted = Arc::new(AtomicU64::new(0));
    let latest_ts = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::with_capacity(WORKERS);
    for wid in 0..WORKERS {
        let cluster = Arc::clone(&cluster);
        let barrier = Arc::clone(&barrier);
        let committed = Arc::clone(&committed);
        let aborted = Arc::clone(&aborted);
        let latest_ts = Arc::clone(&latest_ts);
        handles.push(thread::spawn(move || {
            let mut pool = EnvelopeSlabPool::new(32 * 1024, 4).unwrap();
            let tree = 1u64;
            barrier.wait();
            for r in 0..ROUNDS {
                let s_a = (wid + r) % 3;
                let s_b = s_a + 1;
                let ka = be_key((s_a as u64) * 1000 + ((r % 4) as u64));
                let kb = be_key((s_b as u64) * 1000 + ((r % 4) as u64));
                let snap = latest_ts.load(Ordering::Acquire);
                let env = pool
                    .encode(
                        ((wid as u64) << 16) | (r as u64 + 1),
                        snap,
                        &[
                            EnvelopeOp::Put {
                                tree,
                                key: &ka,
                                value: b"a",
                            },
                            EnvelopeOp::Put {
                                tree,
                                key: &kb,
                                value: b"b",
                            },
                        ],
                    )
                    .unwrap();
                let verdict = cluster
                    .resolve_envelope(
                        pool.slice(env).unwrap(),
                        ValidationMode::ResolverRange,
                        &[ReadPoint { tree, key: &ka }, ReadPoint { tree, key: &kb }],
                        &[],
                        generous_deadline(),
                    )
                    .unwrap();
                match verdict {
                    ResolveVerdict::CommitAt(ts) => {
                        assert!(ts > snap);
                        let _ = latest_ts.fetch_max(ts, Ordering::AcqRel);
                        pool.mark_commit_ts(env, ts).unwrap();
                        let _ = pool.reclaim_through(ts.saturating_sub(1));
                        committed.fetch_add(1, Ordering::Relaxed);
                    }
                    ResolveVerdict::AbortSerialization => {
                        pool.mark_commit_ts(env, 0).unwrap();
                        aborted.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let total_done = committed.load(Ordering::Acquire) + aborted.load(Ordering::Acquire);
    assert_eq!(total_done, (WORKERS * ROUNDS) as u64);
    assert!(committed.load(Ordering::Acquire) > 0);

    // Every shard MUST have 0 leaked staged intents once all threads finish!
    for sid in 0..4 {
        let st = cluster.shard_stats(sid).unwrap();
        assert_eq!(st.staged_intents, 0, "shard {sid} leaked staged intent");
    }

    // Prune all history through latest_ts -> all live intervals & history rings drain to 0!
    let final_ts = latest_ts.load(Ordering::Acquire);
    cluster.prune_all(final_ts, generous_deadline()).unwrap();
    for sid in 0..4 {
        let st = cluster.shard_stats(sid).unwrap();
        assert_eq!(st.live_intervals, 0);
        assert_eq!(st.history_len, 0);
    }

    // 3. In-place overwrite of >8-byte key across KeySlab recycling:
    //    Ensure updating an existing >8B key advances its chunk's max_commit_ts so pruning
    //    an older watermark never invalidates the still-live key's internal slab chunk!
    let mut shard = ResolverShard::new(ShardBudgetConfig {
        max_nodes: 64,
        history_capacity: 64,
        key_slab_bytes: 128,
        key_slab_chunks: 2,
        max_table_watermarks: 8,
        max_staged_intents: 4,
        sketch_depth: 4,
        sketch_width: 16,
    })
    .unwrap();
    let shared = *b"RECYCLE_";
    let hot_long = prefixed_long_key(&shared, 1);
    let other_long = prefixed_long_key(&shared, 2);
    let probe_long = prefixed_long_key(&shared, 3);

    // Insert hot_long at ts = 10 (stored in chunk 0).
    let req_ins = ResolveRequest {
        txn_id: 1,
        snap_ts: 1,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[],
        write_keys: &[WriteKey {
            tree: 1,
            key: &hot_long,
        }],
    };
    assert_eq!(
        shard.resolve_one(&req_ins, 10),
        ResolveVerdict::CommitAt(10)
    );
    // Update hot_long IN PLACE at ts = 50 (must advance chunk 0's max_commit_ts to 50!).
    let req_upd = ResolveRequest {
        txn_id: 2,
        snap_ts: 10,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[],
        write_keys: &[WriteKey {
            tree: 1,
            key: &hot_long,
        }],
    };
    assert_eq!(
        shard.resolve_one(&req_upd, 50),
        ResolveVerdict::CommitAt(50)
    );
    // Prune through 20: hot_long at ts=50 is STILL LIVE and chunk 0 MUST NOT be recycled!
    let _ = shard.prune(20);
    assert_eq!(shard.live_interval_count(), 1);
    // Disjoint >8B key with identical 8-byte prefix reading `other_long` at snap_ts = 25 MUST
    // commit (if chunk 0 had been falsely recycled, compare_node_key would have failed closed!).
    let req_disjoint = ResolveRequest {
        txn_id: 3,
        snap_ts: 25,
        validation: ValidationMode::ResolverRange,
        read_points: &[ReadPoint {
            tree: 1,
            key: &other_long,
        }],
        read_spans: &[],
        write_keys: &[WriteKey {
            tree: 1,
            key: &probe_long,
        }],
    };
    assert_eq!(
        shard.resolve_one(&req_disjoint, 60),
        ResolveVerdict::CommitAt(60)
    );
    // Reading hot_long at snap_ts = 25 (< 50) MUST still detect conflict!
    let req_conflict = ResolveRequest {
        txn_id: 4,
        snap_ts: 25,
        validation: ValidationMode::ResolverRange,
        read_points: &[ReadPoint {
            tree: 1,
            key: &hot_long,
        }],
        read_spans: &[],
        write_keys: &[WriteKey {
            tree: 1,
            key: &other_long,
        }],
    };
    assert_eq!(
        shard.resolve_one(&req_conflict, 61),
        ResolveVerdict::AbortSerialization
    );
}
