//! Detock's multi-region lane and the Adjudicators' interactive lane (CP-T1.10, CP-T1.11; the
//! concurrency design's Phase 4 Items 4.3 and 4.4).
//!
//! - S4.3.1 (AC-T1.11.4): 500 circular US/EU pairs, logs inverted by WAN jitter: every
//!   transaction runs, none aborts, and US, EU and AP replicas end bit-identical to an oracle.
//! - S4.3.2 (AC-T1.11.3, T-T1.11.1): AP cut off: US-only, EU-only and `{US, EU}` transactions
//!   run the moment their pieces arrive; healed, the AP ones drain once each.
//! - S4.3.3: a 50,000-node cycle and a 50,000-node path on a 256 KiB thread stack.
//! - S4.4.1 (T-T1.10.1): the coordinator killed at every step of 50 transactions in 1,000 and
//!   100,000 groups: each ends committed or aborted everywhere, and recovery touches only their
//!   groups, the same count at either size.
//! - S4.4.2 (AC-T1.10.5): a long 5-group transaction under a storm of short 2-group ones on its
//!   keys commits with no restart, and every short one commits too.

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

use std::collections::{BTreeMap, BTreeSet};

use amphora::xgroup::adjudicator_2pc::{
    AdjudicatorError, AnchorRecord, Cluster, GroupId, Limits, Outcome, Probes, Step, Txn,
};
use amphora::xgroup::detock_scc::{
    Delivery, DepGraph, DetockError, DetockReplica, IterativeSccScratch, Key, LogBatch, Piece,
    Ready, RegionIx, RegionSet, RegionalLog, ReplicaLimits, Rfc6298OwdEstimator, TieKey, TxnMeta,
};

/// splitmix64 (Steele, Lea & Flood, OOPSLA 2014): seeded, so every run replays.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn region(index: u32) -> RegionIx {
    RegionIx::new(index).unwrap()
}

/// An order-sensitive fold: two replicas agree on a key's value only if they applied its writers
/// in the same order.
fn fold(state: u64, txn: u64) -> u64 {
    state
        .wrapping_mul(0x0000_0100_0000_01b3)
        .wrapping_add(txn)
        .rotate_left(7)
}

fn apply(state: &mut BTreeMap<Key, u64>, ready: &[Ready]) {
    for txn in ready {
        for key in &txn.keys {
            let value = state.entry(*key).or_insert(0);
            *value = fold(*value, txn.meta.id);
        }
    }
}

fn replica_limits() -> ReplicaLimits {
    ReplicaLimits {
        pending_txns: 4096,
        held_batches: 4096,
    }
}

fn single_home(id: u64, ts: u64, log: RegionIx) -> TxnMeta {
    TxnMeta {
        id,
        origin: log,
        opportunistic_ts: ts,
        homes: RegionSet::of(&[log]),
    }
}

fn ran(out: &[Ready]) -> Vec<u64> {
    out.iter().map(|txn| txn.meta.id).collect()
}

/// AC-T1.11.3 (a batch acknowledged `Held` is never dropped): with room for one pending
/// transaction, deliver log A's batch 1, then batch 0 that fills the gap. Expect batch 0
/// `Applied` (it was taken: sent again it is a duplicate), batch 1 still held (sent again, a
/// duplicate, not a refusal), and batch 1's transaction run on the call after batch 0's frees
/// the room.
#[test]
fn ac_t1_11_3_a_held_batch_the_replica_has_no_room_for_stays_held_until_room_frees() {
    let a = region(0);
    let mut replica = DetockReplica::new(
        2,
        ReplicaLimits {
            pending_txns: 1,
            held_batches: 4,
        },
    )
    .unwrap();
    let piece = |id, key| Piece {
        txn: single_home(id, id, a),
        keys: vec![key].into(),
    };
    let b0 = LogBatch {
        log: a,
        seq: 0,
        pieces: vec![piece(1, 1)],
    };
    let b1 = LogBatch {
        log: a,
        seq: 1,
        pieces: vec![piece(2, 2)],
    };
    assert_eq!(replica.deliver(b1.clone()), Ok(Delivery::Held));
    assert_eq!(replica.deliver(b0.clone()), Ok(Delivery::Applied));
    assert_eq!(replica.pending(), 1);
    assert_eq!(replica.deliver(b0), Ok(Delivery::Duplicate));
    assert_eq!(replica.deliver(b1), Ok(Delivery::Duplicate));
    let mut out = Vec::new();
    replica.run_ready(&mut out).unwrap();
    assert_eq!(ran(&out), vec![1]);
    assert_eq!(replica.pending(), 1, "batch 1 taken once room freed");
    replica.run_ready(&mut out).unwrap();
    assert_eq!(ran(&out), vec![2]);
    let b2 = LogBatch {
        log: a,
        seq: 2,
        pieces: vec![piece(3, 3)],
    };
    assert_eq!(
        replica.deliver(b2),
        Ok(Delivery::Applied),
        "the log moved on"
    );
}

/// AC-T1.11.3 (a piece sent again never wedges its log): log A logs transaction 7's piece,
/// closes, and is sent it again; then logs an unrelated single-home transaction 8. Expect the
/// re-send refused as a duplicate, every batch of log A applied, and transaction 8 run. A
/// single-home transaction run and then sent again is refused too, leaving nothing pending.
#[test]
fn ac_t1_11_3_a_piece_sent_again_after_its_batch_closed_is_refused_and_the_log_applies_on() {
    let (a, b) = (region(0), region(1));
    let meta = TxnMeta {
        id: 7,
        origin: a,
        opportunistic_ts: 5,
        homes: RegionSet::of(&[a, b]),
    };
    let mut log_a = RegionalLog::new(a, 16);
    log_a
        .receive(Piece {
            txn: meta,
            keys: vec![1].into(),
        })
        .unwrap();
    let batch0 = log_a.close(5);
    assert_eq!(
        log_a.receive(Piece {
            txn: meta,
            keys: vec![1].into(),
        }),
        Err(DetockError::DuplicatePiece { txn: 7, log: 0 })
    );
    let batch1 = log_a.close(6);
    log_a
        .receive(Piece {
            txn: single_home(8, 7, a),
            keys: vec![2].into(),
        })
        .unwrap();
    let batch2 = log_a.close(7);
    let mut replica = DetockReplica::new(2, replica_limits()).unwrap();
    assert_eq!(replica.deliver(batch0), Ok(Delivery::Applied));
    assert_eq!(replica.deliver(batch1.clone()), Ok(Delivery::Applied));
    assert_eq!(replica.deliver(batch1), Ok(Delivery::Duplicate));
    assert_eq!(replica.deliver(batch2), Ok(Delivery::Applied));
    let mut out = Vec::new();
    replica.run_ready(&mut out).unwrap();
    assert_eq!(ran(&out), vec![8]);

    let ran_once = single_home(9, 8, a);
    log_a
        .receive(Piece {
            txn: ran_once,
            keys: vec![3].into(),
        })
        .unwrap();
    assert_eq!(replica.deliver(log_a.close(8)), Ok(Delivery::Applied));
    replica.run_ready(&mut out).unwrap();
    assert_eq!(ran(&out), vec![9]);
    assert_eq!(
        log_a.receive(Piece {
            txn: ran_once,
            keys: vec![3].into(),
        }),
        Err(DetockError::DuplicatePiece { txn: 9, log: 0 })
    );
    assert_eq!(replica.deliver(log_a.close(9)), Ok(Delivery::Applied));
    replica.run_ready(&mut out).unwrap();
    assert_eq!(ran(&out), Vec::<u64>::new());
    assert_eq!(replica.pending(), 1, "only transaction 7, waiting on log B");
}

/// AC-T1.11.3 (the log's memory of what it logged is bounded): do log txns 1, 2 and later 3 in a
/// log holding 1 piece back, re-sending pieces after each. Expect a re-send of the last logged
/// transaction refused `DuplicatePiece`, re-stamped or not, and a piece of one logged before it
/// taken like any late piece, never refused for its timestamp.
#[test]
fn ac_t1_11_3_a_regional_log_knows_again_only_its_last_limit_pieces() {
    let a = region(0);
    let mut log = RegionalLog::new(a, 1);
    for id in [1u64, 2] {
        log.receive(Piece {
            txn: single_home(id, id, a),
            keys: vec![id].into(),
        })
        .unwrap();
        log.close(id);
    }
    assert_eq!(
        log.receive(Piece {
            txn: single_home(2, 2, a),
            keys: vec![2].into(),
        }),
        Err(DetockError::DuplicatePiece { txn: 2, log: 0 })
    );
    assert_eq!(
        log.receive(Piece {
            txn: single_home(2, 9, a),
            keys: vec![2].into(),
        }),
        Err(DetockError::DuplicatePiece { txn: 2, log: 0 }),
        "re-stamped"
    );
    assert_eq!(
        log.receive(Piece {
            txn: single_home(1, 1, a),
            keys: vec![1].into(),
        }),
        Ok(())
    );
    assert_eq!(log.close(2).pieces, vec![piece(single_home(1, 1, a), 1)]);
    assert_eq!(
        log.receive(Piece {
            txn: single_home(3, 3, a),
            keys: vec![3].into(),
        }),
        Ok(())
    );
    log.close(3);
    assert_eq!(
        log.receive(Piece {
            txn: single_home(3, 3, a),
            keys: vec![3].into(),
        }),
        Err(DetockError::DuplicatePiece { txn: 3, log: 0 })
    );
    assert_eq!(
        log.receive(Piece {
            txn: single_home(2, 2, a),
            keys: vec![2].into(),
        }),
        Ok(())
    );
}

/// AC-T1.11.3 (w2-v34 P2): do run single-home txn 1, log `limit` (=1) other piece, then re-send
/// txn 1's piece, which the log no longer knows and takes. Expect the replica to skip the repeat
/// and txn 1 executed exactly once.
#[test]
fn ac_t1_11_3_resend_past_limit_window_never_executes_single_home_txn_twice() {
    let a = region(0);
    let mut log = RegionalLog::new(a, 1);
    let mut replica = DetockReplica::new(1, replica_limits()).unwrap();
    let mut out = Vec::new();
    let mut executed_1 = 0usize;
    let t1 = single_home(1, 1, a);
    log.receive(Piece {
        txn: t1,
        keys: vec![10].into(),
    })
    .unwrap();
    assert_eq!(replica.deliver(log.close(1)), Ok(Delivery::Applied));
    replica.run_ready(&mut out).unwrap();
    executed_1 += out.iter().filter(|r| r.meta.id == 1).count();
    log.receive(Piece {
        txn: single_home(2, 2, a),
        keys: vec![20].into(),
    })
    .unwrap();
    assert_eq!(replica.deliver(log.close(2)), Ok(Delivery::Applied));
    replica.run_ready(&mut out).unwrap();
    let resend = log.receive(Piece {
        txn: t1,
        keys: vec![10].into(),
    });
    assert_eq!(resend, Ok(()));
    let skipped = replica.counts().duplicates_ignored;
    assert_eq!(
        replica.deliver(log.close(3)),
        Ok(Delivery::Applied),
        "the batch repeating txn 1's piece applies"
    );
    assert_eq!(replica.counts().duplicates_ignored, skipped + 1);
    replica.run_ready(&mut out).unwrap();
    executed_1 += out.iter().filter(|r| r.meta.id == 1).count();
    assert_eq!(
        executed_1, 1,
        "txn 1 executed {executed_1} times: a re-sent piece ran it again"
    );
}

/// AC-T1.11.3 (w2-v34 P2): do log multi-home txn 7 (homes a, b; b's piece not yet arrived), log
/// 1 other piece past `limit` (=1), re-send txn 7's piece to log a, which the log no longer knows
/// and takes, then log single-home txn 9. Expect the replica to skip the repeat, the log to keep
/// applying, and txn 9 to run.
#[test]
fn ac_t1_11_3_resend_past_limit_window_of_pending_multi_home_txn_never_wedges_log() {
    let (a, b) = (region(0), region(1));
    let t7 = TxnMeta {
        id: 7,
        origin: a,
        opportunistic_ts: 5,
        homes: RegionSet::of(&[a, b]),
    };
    let mut log = RegionalLog::new(a, 1);
    let mut replica = DetockReplica::new(2, replica_limits()).unwrap();
    let mut out = Vec::new();
    log.receive(Piece {
        txn: t7,
        keys: vec![1].into(),
    })
    .unwrap();
    let b0 = log.close(5);
    log.receive(Piece {
        txn: single_home(8, 6, a),
        keys: vec![2].into(),
    })
    .unwrap();
    let b1 = log.close(6);
    let resend = log.receive(Piece {
        txn: t7,
        keys: vec![1].into(),
    });
    assert_eq!(resend, Ok(()));
    let b2 = log.close(7);
    assert_eq!(b2.pieces, vec![piece(t7, 1)]);
    log.receive(Piece {
        txn: single_home(9, 8, a),
        keys: vec![3].into(),
    })
    .unwrap();
    let b3 = log.close(8);
    assert_eq!(replica.deliver(b0), Ok(Delivery::Applied));
    assert_eq!(replica.deliver(b1), Ok(Delivery::Applied));
    assert_eq!(replica.deliver(b2.clone()), Ok(Delivery::Applied));
    assert_eq!(replica.deliver(b2), Ok(Delivery::Duplicate));
    assert_eq!(replica.deliver(b3), Ok(Delivery::Applied));
    let mut ran9 = false;
    for _ in 0..3 {
        replica.run_ready(&mut out).unwrap();
        ran9 |= out.iter().any(|r| r.meta.id == 9);
    }
    assert!(ran9, "log a wedged: txn 9 never ran");
    assert_eq!(replica.pending(), 1, "only txn 7 stays waiting on log b");
}

/// AC-T1.11.3 (w2-v34 P2 replica defense): do deliver directly to `DetockReplica` a batch
/// repeating `(t7, a)` with matching metadata and keys after another writer touched key 1, then
/// a conflicting repeat, and a repeat of an already-executed single-home transaction. Expect
/// matching repeats to skip idempotently without wedging, duplicating keys, inventing a reverse
/// dependency edge, or re-executing, and conflicting repeats to return typed errors.
#[test]
fn ac_t1_11_3_replica_skips_matching_repeat_of_pending_or_executed_piece_and_rejects_conflicts() {
    let (a, b) = (region(0), region(1));
    let t7 = TxnMeta {
        id: 7,
        origin: a,
        opportunistic_ts: 5,
        homes: RegionSet::of(&[a, b]),
    };
    let t8 = single_home(8, 6, a);
    let t9 = single_home(9, 7, a);
    let mut replica = DetockReplica::new(2, replica_limits()).unwrap();
    let mut out = Vec::new();
    // Batch 0: t7 writes key 1 on log a (pending, waiting on b).
    assert_eq!(
        replica.deliver(LogBatch {
            log: a,
            seq: 0,
            pieces: vec![Piece {
                txn: t7,
                keys: vec![1].into(),
            }],
        }),
        Ok(Delivery::Applied)
    );
    // Batch 1: t8 also writes key 1 on log a (depends on t7) and t9 writes disjoint key 3.
    assert_eq!(
        replica.deliver(LogBatch {
            log: a,
            seq: 1,
            pieces: vec![
                Piece {
                    txn: t8,
                    keys: vec![1].into(),
                },
                Piece {
                    txn: t9,
                    keys: vec![3].into(),
                },
            ],
        }),
        Ok(Delivery::Applied)
    );
    replica.run_ready(&mut out).unwrap();
    assert_eq!(ran(&out), vec![9], "t9 ran; t7 and t8 wait on b");
    // Conflicting repeat of pending (t7, a) with different keys is refused without advancing seq.
    assert_eq!(
        replica.deliver(LogBatch {
            log: a,
            seq: 2,
            pieces: vec![Piece {
                txn: t7,
                keys: vec![99].into(),
            }],
        }),
        Err(DetockError::DuplicatePiece { txn: 7, log: 0 })
    );
    // Conflicting repeat of pending (t7, a) with different metadata is refused as Mismatch.
    let mut bad_meta = t7;
    bad_meta.opportunistic_ts = 999;
    assert_eq!(
        replica.deliver(LogBatch {
            log: a,
            seq: 2,
            pieces: vec![Piece {
                txn: bad_meta,
                keys: vec![1].into(),
            }],
        }),
        Err(DetockError::Mismatch { txn: 7 })
    );
    // Matching repeat of pending (t7, a) + matching repeat of already-executed t9 skip cleanly.
    let dup_before = replica.counts().duplicates_ignored;
    assert_eq!(
        replica.deliver(LogBatch {
            log: a,
            seq: 2,
            pieces: vec![
                Piece {
                    txn: t7,
                    keys: vec![1].into(),
                },
                Piece {
                    txn: t9,
                    keys: vec![3].into(),
                },
            ],
        }),
        Ok(Delivery::Applied)
    );
    assert_eq!(replica.counts().duplicates_ignored, dup_before + 2);
    replica.run_ready(&mut out).unwrap();
    assert!(out.is_empty(), "already-executed t9 must not run twice");
    // Conflicting repeat of already-executed t9 with different metadata is refused as Mismatch.
    let mut bad_t9 = t9;
    bad_t9.opportunistic_ts = 999;
    assert_eq!(
        replica.deliver(LogBatch {
            log: a,
            seq: 3,
            pieces: vec![Piece {
                txn: bad_t9,
                keys: vec![3].into(),
            }],
        }),
        Err(DetockError::Mismatch { txn: 9 })
    );
    // Deliver log b's piece of t7: t7 runs BEFORE t8 (no bogus 8 -> 7 cycle!) with key [1, 2].
    assert_eq!(
        replica.deliver(LogBatch {
            log: b,
            seq: 0,
            pieces: vec![Piece {
                txn: t7,
                keys: vec![2].into(),
            }],
        }),
        Ok(Delivery::Applied)
    );
    replica.run_ready(&mut out).unwrap();
    assert_eq!(ran(&out), vec![7, 8], "t7 must precede t8 without a cycle");
    assert_eq!(replica.counts().cycles_broken, 0);
    assert_eq!(
        out[0].keys,
        vec![1, 2],
        "skipped duplicate must not double t7's keys"
    );
    assert_eq!(replica.pending(), 0);
}

/// AC-T1.11.3 (w3-v34 P2): do log multi-home txn 7 (homes a, b; ts 5) in log a and single-home
/// txn 8 after it on the same key; log b, holding 2 pieces back, logs single-home txns at ts 10,
/// 11 and 12 before txn 7's piece reaches it late. Expect log b to take the late piece and refuse
/// its retry `DuplicatePiece`, the replica to run 1, 2, 3, then 7 before 8, each once, nothing
/// left pending, no region straggling, and a new transaction homed in b admitted.
#[test]
fn late_piece_of_multi_home_txn_is_logged_and_runs() {
    let (a, b) = (region(0), region(1));
    let mut log_a = RegionalLog::new(a, 2);
    let mut log_b = RegionalLog::new(b, 2);
    let t7 = TxnMeta {
        id: 7,
        origin: a,
        opportunistic_ts: 5,
        homes: RegionSet::of(&[a, b]),
    };
    log_a.receive(piece(t7, 1)).unwrap();
    let mut batches = vec![log_a.close(5)];
    log_a.receive(piece(single_home(8, 6, a), 1)).unwrap();
    batches.push(log_a.close(6));
    for (id, ts) in [(1, 10), (2, 11), (3, 12)] {
        log_b
            .receive(piece(single_home(id, ts, b), 100 + id))
            .unwrap();
        batches.push(log_b.close(ts));
    }
    assert_eq!(
        log_b.receive(piece(t7, 50)),
        Ok(()),
        "a late piece is logged"
    );
    assert_eq!(
        log_b.receive(piece(t7, 50)),
        Err(DetockError::DuplicatePiece { txn: 7, log: 1 })
    );
    let late = log_b.close(13);
    assert_eq!(late.pieces, vec![piece(t7, 50)]);
    batches.push(late);
    let mut replica = DetockReplica::new(2, replica_limits()).unwrap();
    let mut out = Vec::new();
    let mut ran_ids = Vec::new();
    for batch in batches {
        assert_eq!(replica.deliver(batch), Ok(Delivery::Applied));
        replica.run_ready(&mut out).unwrap();
        ran_ids.extend(ran(&out));
    }
    assert_eq!(ran_ids, vec![1, 2, 3, 7, 8]);
    assert_eq!(replica.pending(), 0);
    let mut owd = Rfc6298OwdEstimator::new(2).unwrap();
    owd.observe(b, a, 1).unwrap();
    let mut refused = Vec::new();
    let straggling = replica.stragglers(1_000, a, &owd, &mut refused);
    assert_eq!(straggling, RegionSet::default());
    assert!(refused.is_empty());
    assert_eq!(single_home(99, 1_001, b).admit(straggling), Ok(()));
}

/// AC-T1.11.3 (w3-v34 P2, P3): do send multi-home txn 7's piece (ts 5) to log b, then a retry
/// re-stamped to ts 20 while the first is held and again once its batch closed, then log txn 9.
/// Expect both retries refused `DuplicatePiece` by transaction id, txn 7 logged once, every batch
/// applied at the replica, and txns 7 and 9 run once each.
#[test]
fn restamped_retry_rejected_while_held_or_remembered_and_never_wedges() {
    let (a, b) = (region(0), region(1));
    let mut log_a = RegionalLog::new(a, 2);
    let mut log_b = RegionalLog::new(b, 2);
    let t7 = TxnMeta {
        id: 7,
        origin: a,
        opportunistic_ts: 5,
        homes: RegionSet::of(&[a, b]),
    };
    let restamped = TxnMeta {
        opportunistic_ts: 20,
        ..t7
    };
    let refused = Err(DetockError::DuplicatePiece { txn: 7, log: 1 });
    log_a.receive(piece(t7, 1)).unwrap();
    log_b.receive(piece(t7, 50)).unwrap();
    assert_eq!(log_b.receive(piece(restamped, 50)), refused, "while held");
    let b0 = log_b.close(5);
    assert_eq!(b0.pieces, vec![piece(t7, 50)]);
    assert_eq!(log_b.receive(piece(restamped, 50)), refused, "once logged");
    let t9 = single_home(9, 21, b);
    log_b.receive(piece(t9, 109)).unwrap();
    let b1 = log_b.close(21);
    assert_eq!(b1.pieces, vec![piece(t9, 109)]);
    let mut replica = DetockReplica::new(2, replica_limits()).unwrap();
    let mut out = Vec::new();
    let mut ran_ids = Vec::new();
    for batch in [log_a.close(5), b0, b1] {
        assert_eq!(replica.deliver(batch), Ok(Delivery::Applied));
        replica.run_ready(&mut out).unwrap();
        ran_ids.extend(ran(&out));
    }
    assert_eq!(ran_ids, vec![7, 9]);
    assert_eq!(replica.pending(), 0);
}

/// AC-T1.11.3 (w3-v34 P3: one effect on every replica): log a's batch 1 repeats txn 1 of its
/// batch 0, re-stamped or exact; log b's batch 0 runs txn 2. Do deliver them, with room for one
/// pending transaction, in both interleavings of log b, and on one log with and without a
/// `run_ready` between log a's batches. Expect every replica to refuse the re-stamped repeat
/// `Mismatch`, skip the exact one, and run txn 1 exactly once.
#[test]
fn replica_interleaving_and_run_ready_timing_never_diverge() {
    let (a, b) = (region(0), region(1));
    let t1 = single_home(1, 1, a);
    let batch = |log, seq, meta, key| LogBatch {
        log,
        seq,
        pieces: vec![piece(meta, key)],
    };
    let a0 = batch(a, 0, t1, 10);
    let b0 = batch(b, 0, single_home(2, 2, b), 20);
    let restamped = batch(a, 1, single_home(1, 9, a), 10);
    let exact = batch(a, 1, t1, 10);
    for (repeat, expected) in [
        (restamped, Err(DetockError::Mismatch { txn: 1 })),
        (exact, Ok(Delivery::Applied)),
    ] {
        for order in [
            [a0.clone(), repeat.clone(), b0.clone()],
            [a0.clone(), b0.clone(), repeat.clone()],
        ] {
            let limits = ReplicaLimits {
                pending_txns: 1,
                held_batches: 4,
            };
            let mut replica = DetockReplica::new(2, limits).unwrap();
            let mut out = Vec::new();
            let mut ran_ids = Vec::new();
            for next in order {
                let is_repeat = next.log == a && next.seq == 1;
                let delivered = replica.deliver(next);
                if is_repeat {
                    assert_eq!(delivered, expected, "the repeat, interleaved");
                } else {
                    assert_eq!(delivered, Ok(Delivery::Applied));
                }
                replica.run_ready(&mut out).unwrap();
                ran_ids.extend(ran(&out));
            }
            ran_ids.sort_unstable();
            assert_eq!(ran_ids, vec![1, 2], "each ran once");
        }
        for run_between in [false, true] {
            let mut replica = DetockReplica::new(1, replica_limits()).unwrap();
            let mut out = Vec::new();
            let mut ran_ids = Vec::new();
            assert_eq!(replica.deliver(a0.clone()), Ok(Delivery::Applied));
            if run_between {
                replica.run_ready(&mut out).unwrap();
                ran_ids.extend(ran(&out));
            }
            assert_eq!(
                replica.deliver(repeat.clone()),
                expected,
                "the repeat, run_between {run_between}"
            );
            replica.run_ready(&mut out).unwrap();
            ran_ids.extend(ran(&out));
            assert_eq!(ran_ids, vec![1], "txn 1 ran once");
        }
    }
}

/// AC-T1.11.3 (w3-v34 P4): do run single-home txn 1 (log a) and multi-home txn 7 (logs a, b),
/// then deliver repeats of their pieces with the same metadata but other keys, then with the same
/// keys. Expect each conflicting repeat refused `DuplicatePiece` though its transaction already
/// ran, the exact repeats skipped, and nothing run twice.
#[test]
fn executed_repeat_with_different_keys_returns_duplicate_piece() {
    let (a, b) = (region(0), region(1));
    let t1 = single_home(1, 1, a);
    let t7 = TxnMeta {
        id: 7,
        origin: a,
        opportunistic_ts: 2,
        homes: RegionSet::of(&[a, b]),
    };
    let mut replica = DetockReplica::new(2, replica_limits()).unwrap();
    let mut out = Vec::new();
    let mut ran_ids = Vec::new();
    for batch in [
        LogBatch {
            log: a,
            seq: 0,
            pieces: vec![piece(t1, 10), piece(t7, 11)],
        },
        LogBatch {
            log: b,
            seq: 0,
            pieces: vec![piece(t7, 12)],
        },
    ] {
        assert_eq!(replica.deliver(batch), Ok(Delivery::Applied));
        replica.run_ready(&mut out).unwrap();
        ran_ids.extend(ran(&out));
    }
    assert_eq!(ran_ids, vec![1, 7]);
    let repeat = |log, meta, key| LogBatch {
        log,
        seq: 1,
        pieces: vec![piece(meta, key)],
    };
    assert_eq!(
        replica.deliver(repeat(a, t1, 99)),
        Err(DetockError::DuplicatePiece { txn: 1, log: 0 })
    );
    assert_eq!(
        replica.deliver(repeat(b, t7, 99)),
        Err(DetockError::DuplicatePiece { txn: 7, log: 1 })
    );
    let skipped = replica.counts().duplicates_ignored;
    assert_eq!(replica.deliver(repeat(a, t1, 10)), Ok(Delivery::Applied));
    assert_eq!(replica.deliver(repeat(b, t7, 12)), Ok(Delivery::Applied));
    assert_eq!(replica.counts().duplicates_ignored, skipped + 2);
    replica.run_ready(&mut out).unwrap();
    assert!(out.is_empty(), "nothing runs twice");
    assert_eq!(replica.counts().executed, 2);
}

/// AC-T1.11.3 (w4-detock P2): with `RegionalLog` limit 2 and replica `pending_txns` 3, execute
/// multi-home `t1(ts=10)`, leave multi-home `t2(ts=11)` and `t3(ts=12)` pending on log `b`, then
/// deliver a batch `[t4(ts=5), repeat t1(ts=10)]` on log `a`. Expect `t4` not to evict `t1` from
/// `seen_by_log[a]` mid-batch: `pending` stays `<= 3`, `t1` is skipped as a duplicate, and log
/// `b`'s completing batch applies without `Full` deadlock so `pending` drains to `0`.
#[test]
fn mid_batch_seen_eviction_never_overflows_pending_or_deadlocks() {
    let (a, b) = (region(0), region(1));
    let homes = RegionSet::of(&[a, b]);
    let multi = |id, ts| TxnMeta {
        id,
        origin: a,
        opportunistic_ts: ts,
        homes,
    };
    let t1 = multi(1, 10);
    let t2 = multi(2, 11);
    let t3 = multi(3, 12);
    let t4 = multi(4, 5);

    let mut log_a = RegionalLog::new(a, 2);
    let mut log_b = RegionalLog::new(b, 4);
    let limits = ReplicaLimits {
        pending_txns: 3,
        held_batches: 4,
    };
    let mut replica = DetockReplica::new(2, limits).unwrap();
    let mut out = Vec::new();
    let mut ran_ids = Vec::new();

    log_a.receive(piece(t1, 101)).unwrap();
    log_b.receive(piece(t1, 201)).unwrap();
    assert_eq!(replica.deliver(log_a.close(10)), Ok(Delivery::Applied));
    assert_eq!(replica.deliver(log_b.close(10)), Ok(Delivery::Applied));
    replica.run_ready(&mut out).unwrap();
    ran_ids.extend(ran(&out));
    assert_eq!(ran_ids, vec![1]);
    assert_eq!(replica.pending(), 0);

    for (txn, ka, kb, ts) in [(t2, 102, 202, 11), (t3, 103, 203, 12)] {
        log_a.receive(piece(txn, ka)).unwrap();
        log_b.receive(piece(txn, kb)).unwrap();
        assert_eq!(replica.deliver(log_a.close(ts)), Ok(Delivery::Applied));
        replica.run_ready(&mut out).unwrap();
        assert!(out.is_empty());
    }
    assert_eq!(replica.pending(), 2);

    assert_eq!(log_a.receive(piece(t4, 104)), Ok(()));
    assert_eq!(log_a.receive(piece(t1, 101)), Ok(()));
    let a3 = log_a.close(13);
    assert_eq!(
        a3.pieces,
        vec![piece(t4, 104), piece(t1, 101)],
        "non-vacuous: late t4 precedes repeat t1 in the same batch"
    );
    log_b.receive(piece(t4, 204)).unwrap();
    let b1 = log_b.close(13);

    assert_eq!(replica.deliver(a3), Ok(Delivery::Applied));
    assert!(
        replica.pending() <= limits.pending_txns,
        "pending {} exceeded limit {}",
        replica.pending(),
        limits.pending_txns
    );
    assert_eq!(replica.pending(), 3);
    assert_eq!(replica.counts().duplicates_ignored, 1);

    assert_eq!(
        replica.deliver(b1),
        Ok(Delivery::Applied),
        "completing batch must apply without Full deadlock"
    );
    replica.run_ready(&mut out).unwrap();
    ran_ids.extend(ran(&out));
    ran_ids.sort_unstable();
    assert_eq!(ran_ids, vec![1, 2, 3, 4], "each txn runs exactly once");
    assert_eq!(replica.counts().executed, 4);
    assert_eq!(replica.pending(), 0);
}

/// AC-T1.11.3 (w4-detock P2): with `RegionalLog` limit 2 and replica `pending_txns` 3, execute
/// single-home `t1(ts=10)`, `t2(ts=11)`, `t3(ts=12)`, then deliver `[t4(ts=5), repeat t1(ts=10)]`
/// (followed by `[t5(ts=4), repeat t2(ts=11)]` to check reusable scratch clearing). Expect `t1`
/// and `t2` each executed once, `duplicates_ignored == 1` after the first repeat batch and `2`
/// after the second, and `pending == 0`.
#[test]
fn mid_batch_seen_eviction_never_double_executes_single_home_txn() {
    let a = region(0);
    let t1 = single_home(1, 10, a);
    let t2 = single_home(2, 11, a);
    let t3 = single_home(3, 12, a);
    let t4 = single_home(4, 5, a);
    let t5 = single_home(5, 4, a);

    let mut log_a = RegionalLog::new(a, 2);
    let limits = ReplicaLimits {
        pending_txns: 3,
        held_batches: 4,
    };
    let mut replica = DetockReplica::new(1, limits).unwrap();
    let mut out = Vec::new();
    let mut ran_ids = Vec::new();

    for (txn, key, ts) in [(t1, 101, 10), (t2, 102, 11), (t3, 103, 12)] {
        log_a.receive(piece(txn, key)).unwrap();
        assert_eq!(replica.deliver(log_a.close(ts)), Ok(Delivery::Applied));
        replica.run_ready(&mut out).unwrap();
        ran_ids.extend(ran(&out));
    }
    assert_eq!(ran_ids, vec![1, 2, 3]);
    assert_eq!(replica.pending(), 0);

    assert_eq!(log_a.receive(piece(t4, 104)), Ok(()));
    assert_eq!(log_a.receive(piece(t1, 101)), Ok(()));
    let b3 = log_a.close(13);
    assert_eq!(
        b3.pieces,
        vec![piece(t4, 104), piece(t1, 101)],
        "non-vacuous: late t4 precedes repeat t1 in batch 3"
    );
    assert_eq!(replica.deliver(b3), Ok(Delivery::Applied));
    assert_eq!(replica.counts().duplicates_ignored, 1);
    assert_eq!(replica.pending(), 1);
    replica.run_ready(&mut out).unwrap();
    assert_eq!(ran(&out), vec![4], "repeat t1 must not execute twice");
    ran_ids.extend(ran(&out));
    assert_eq!(ran_ids.iter().filter(|&&id| id == 1).count(), 1);
    assert_eq!(replica.counts().executed, 4);
    assert_eq!(replica.pending(), 0);

    assert_eq!(log_a.receive(piece(t5, 105)), Ok(()));
    assert_eq!(log_a.receive(piece(t2, 102)), Ok(()));
    let b4 = log_a.close(14);
    assert_eq!(
        b4.pieces,
        vec![piece(t5, 105), piece(t2, 102)],
        "non-vacuous: late t5 precedes repeat t2 in batch 4"
    );
    assert_eq!(replica.deliver(b4), Ok(Delivery::Applied));
    assert_eq!(replica.counts().duplicates_ignored, 2);
    assert_eq!(replica.pending(), 1);
    replica.run_ready(&mut out).unwrap();
    assert_eq!(ran(&out), vec![5], "repeat t2 must not execute twice");
    ran_ids.extend(ran(&out));
    assert_eq!(ran_ids, vec![1, 2, 3, 4, 5]);
    assert_eq!(replica.counts().executed, 5);
    assert_eq!(replica.pending(), 0);
}

/// AC-T1.11.3 (w4-detock P2): two replicas `R1` and `R2` (`pending_txns == 3`) receive the same
/// logs in different interleavings: on `R1`, multi-home `t1(ts=10)` already ran before log `a`'s
/// `[t4(ts=5), repeat t1(ts=10)]` batch arrives, while on `R2`, `t1` is still pending on log `b`
/// when that batch arrives. Expect both replicas to produce identical final key state, counts,
/// and executed sets with `pending == 0`.
#[test]
fn mid_batch_seen_eviction_keeps_multi_home_replicas_identical() {
    let (a, b) = (region(0), region(1));
    let homes = RegionSet::of(&[a, b]);
    let t1 = TxnMeta {
        id: 1,
        origin: a,
        opportunistic_ts: 10,
        homes,
    };
    let t2 = single_home(2, 11, a);
    let t3 = single_home(3, 12, a);
    let t4 = TxnMeta {
        id: 4,
        origin: a,
        opportunistic_ts: 5,
        homes,
    };
    let t5 = single_home(5, 14, a);

    let mut log_a = RegionalLog::new(a, 2);
    let mut log_b = RegionalLog::new(b, 4);

    log_a.receive(piece(t1, 1)).unwrap();
    let a0 = log_a.close(10);
    log_a.receive(piece(t2, 20)).unwrap();
    let a1 = log_a.close(11);
    log_a.receive(piece(t3, 30)).unwrap();
    let a2 = log_a.close(12);
    assert_eq!(log_a.receive(piece(t4, 1)), Ok(()));
    assert_eq!(log_a.receive(piece(t1, 1)), Ok(()));
    let a3 = log_a.close(13);
    assert_eq!(
        a3.pieces,
        vec![piece(t4, 1), piece(t1, 1)],
        "non-vacuous: late t4 precedes repeat t1 in a3"
    );
    log_a.receive(piece(t5, 1)).unwrap();
    let a4 = log_a.close(14);

    log_b.receive(piece(t1, 2)).unwrap();
    let b0 = log_b.close(10);
    log_b.receive(piece(t4, 2)).unwrap();
    let b1 = log_b.close(10);

    let limits = ReplicaLimits {
        pending_txns: 3,
        held_batches: 4,
    };
    let run_order = |batches: [LogBatch; 7]| {
        let mut replica = DetockReplica::new(2, limits).unwrap();
        let mut state = BTreeMap::new();
        let mut ready = Vec::new();
        let mut ran_ids = Vec::new();
        for batch in batches {
            assert_eq!(replica.deliver(batch), Ok(Delivery::Applied));
            assert!(replica.pending() <= limits.pending_txns);
            replica.run_ready(&mut ready).unwrap();
            apply(&mut state, &ready);
            ran_ids.extend(ran(&ready));
        }
        (replica, state, ran_ids)
    };

    let (r1, state1, mut ran1) = run_order([
        a0.clone(),
        b0.clone(),
        a1.clone(),
        a2.clone(),
        a3.clone(),
        b1.clone(),
        a4.clone(),
    ]);
    let (r2, state2, mut ran2) = run_order([a0, a1, a2, a3, b0, b1, a4]);

    let expected = BTreeMap::from([
        (1, fold(fold(fold(0, 1), 4), 5)),
        (2, fold(fold(0, 1), 4)),
        (20, fold(0, 2)),
        (30, fold(0, 3)),
    ]);

    assert_eq!(r1.pending(), 0, "R1 must drain all pending txns");
    assert_eq!(r2.pending(), 0, "R2 must drain all pending txns");
    assert_eq!(state1, expected, "R1 final state matches oracle");
    assert_eq!(state2, expected, "R2 final state matches oracle");
    assert_eq!(state1, state2, "R1 and R2 final states must be identical");
    assert_eq!(r1.counts(), r2.counts());
    assert_eq!(r1.counts().executed, 5);
    assert_eq!(r1.counts().duplicates_ignored, 1);
    ran1.sort_unstable();
    ran2.sort_unstable();
    assert_eq!(ran1, vec![1, 2, 3, 4, 5]);
    assert_eq!(ran2, vec![1, 2, 3, 4, 5]);
}

#[test]
fn rfc6298_owd_matches_hand_worked_samples_and_single_home_needs_no_lookahead() {
    let (us, eu, ap) = (region(0), region(1), region(2));
    let mut est = Rfc6298OwdEstimator::new(3).unwrap();
    assert_eq!(est.learned_owd(us, eu), None);
    est.observe(us, eu, 100).unwrap();
    // First sample: mean 100, deviation 50 -> 100 + 4 * 50.
    assert_eq!(est.learned_owd(us, eu), Some(300));
    est.observe(us, eu, 140).unwrap();
    // deviation 50 - 12 + 40/4 = 48; mean 100 - 12 + 140/8 = 105 -> 105 + 4 * 48.
    assert_eq!(est.learned_owd(us, eu), Some(297));
    assert_eq!(est.learned_owd(eu, us), None, "pairs are directed");
    let all = RegionSet::of(&[us, eu, ap]);
    assert_eq!(est.opportunistic_ts(1_000, us, all), Ok(1_297));
    assert_eq!(
        est.opportunistic_ts(1_000, us, RegionSet::of(&[us])),
        Ok(1_000),
        "a single-home transaction waits on no remote region"
    );
    assert!(matches!(
        est.opportunistic_ts(u64::MAX, us, all),
        Err(DetockError::ClockOverflow { .. })
    ));
    assert!(matches!(
        est.observe(us, region(3), 1),
        Err(DetockError::NoSuchRegion { .. })
    ));
    assert!(RegionIx::new(RegionSet::CAPACITY).is_err());
}

#[test]
fn linearize_orders_components_topologically_and_cycles_by_tie_key() {
    let key = |ts: u64, id: u64| TieKey {
        opportunistic_ts: ts,
        origin: region(0),
        txn_id: id,
    };
    let keys = [
        key(5, 0),
        key(3, 1),
        key(1, 2),
        key(2, 3),
        key(0, 4),
        key(9, 5),
    ];
    let mut edges = vec![(0, 1), (1, 0), (1, 2), (2, 3), (3, 2), (5, 0)];
    let mut graph = DepGraph::default();
    graph.rebuild(&keys, &mut edges).unwrap();
    let mut scratch = IterativeSccScratch::default();
    let mut order = Vec::new();
    scratch.linearize_abort_free(&graph, &mut order).unwrap();
    let at = |node: u32| order.iter().position(|&n| n == node).unwrap();
    assert_eq!(order.len(), 6);
    assert!(at(5) < at(1), "5 -> {{0, 1}}");
    assert!(
        at(1) < at(0),
        "cycle {{0, 1}} broken by tie key: ts 3 before ts 5"
    );
    assert!(at(0) < at(2), "{{0, 1}} -> {{2, 3}}");
    assert!(
        at(2) < at(3),
        "cycle {{2, 3}} broken by tie key: ts 1 before ts 2"
    );
    assert_eq!(scratch.components().count(), 4);
    assert_eq!(
        scratch.components().filter(|c| c.len() > 1).count(),
        2,
        "two cycles"
    );
    let mut bad = vec![(0, 6)];
    assert!(matches!(
        graph.rebuild(&keys, &mut bad),
        Err(DetockError::EdgeOutOfRange { .. })
    ));
    assert_eq!(
        graph.node_count(),
        0,
        "a refused rebuild leaves the graph empty"
    );
}

/// The WAN's base one-way delay between two regions, in clock ticks.
fn base(from: RegionIx, to: RegionIx) -> u64 {
    match (from.get(), to.get()) {
        (a, b) if a == b => 0,
        (0, 1) | (1, 0) => 40_000,
        _ => 70_000,
    }
}

const TICK: u64 = 1_000;

/// Turns piece arrivals into each region's batches: a log holding `limit` pieces back closes a
/// batch every `TICK`. Also returns how many pieces reached their log after more than `limit`
/// pieces with a later tie key were logged there: late past the log's memory of what it logged.
fn close_logs(
    regions: &[RegionIx],
    mut arrivals: Vec<(u64, Piece)>,
    limit: usize,
) -> (Vec<(u64, LogBatch)>, usize) {
    arrivals.sort_by_key(|(at, piece)| (*at, piece.txn.id));
    let end = arrivals
        .iter()
        .map(|(at, piece)| (*at).max(piece.txn.opportunistic_ts))
        .max()
        .unwrap_or(0)
        + 2 * TICK;
    let mut logs: Vec<RegionalLog> = regions
        .iter()
        .map(|&r| RegionalLog::new(r, limit))
        .collect();
    let mut logged: Vec<Vec<TieKey>> = vec![Vec::new(); regions.len()];
    let mut past_memory = 0;
    let mut batches = Vec::new();
    let mut next = 0;
    let mut now = 0;
    while now <= end {
        while next < arrivals.len() && arrivals[next].0 <= now {
            let piece = arrivals[next].1.clone();
            let log = regions
                .iter()
                .position(|&r| piece.txn.homes.contains(r) && r == home_of(&piece))
                .unwrap();
            let key = piece.txn.tie_key();
            if logged[log].iter().filter(|&&later| later > key).count() > limit {
                past_memory += 1;
            }
            logs[log].receive(piece).unwrap();
            next += 1;
        }
        for (log, keys) in logs.iter_mut().zip(&mut logged) {
            let batch = log.close(now);
            keys.extend(batch.pieces.iter().map(|piece| piece.txn.tie_key()));
            batches.push((now, batch));
        }
        now += TICK;
    }
    assert_eq!(next, arrivals.len());
    (batches, past_memory)
}

/// The region a piece's keys are homed in: tests encode it in the key's low bits.
fn home_of(piece: &Piece) -> RegionIx {
    region(u32::try_from(piece.keys[0] % 4).unwrap())
}

/// A key homed in `home`.
fn key_in(home: RegionIx, n: u64) -> Key {
    n * 4 + u64::from(home.get())
}

/// Delivers every batch to a replica in WAN arrival order, jittered and with some batches sent
/// twice, running whatever is ready after each delivery.
fn replay(
    at: RegionIx,
    batches: &[(u64, LogBatch)],
    rng: &mut Rng,
) -> (DetockReplica, BTreeMap<Key, u64>, Vec<u64>) {
    let mut events: Vec<(u64, u64, LogBatch)> = Vec::new();
    for (closed, batch) in batches {
        let delay = base(batch.log, at) + rng.below(4 * TICK);
        events.push((closed + delay, rng.next(), batch.clone()));
        if rng.below(8) == 0 {
            events.push((
                closed + delay + rng.below(8 * TICK),
                rng.next(),
                batch.clone(),
            ));
        }
    }
    events.sort_by_key(|(when, tiebreak, _)| (*when, *tiebreak));
    let mut replica = DetockReplica::new(3, replica_limits()).unwrap();
    let mut state = BTreeMap::new();
    let mut ran = Vec::new();
    let mut ready = Vec::new();
    for (_, _, batch) in events {
        replica.deliver(batch).unwrap();
        replica.run_ready(&mut ready).unwrap();
        ran.extend(ready.iter().map(|r| r.meta.id));
        apply(&mut state, &ready);
    }
    (replica, state, ran)
}

/// S4.3.1: do 500 circular US/EU pairs with a fifth inverted by WAN jitter, through logs holding
/// 32 pieces back, far fewer than each logs, so inverted pieces arrive late past what their log
/// remembers; expect every late piece logged, every transaction to run once with no abort, each
/// inverted pair to be one broken cycle, and every replica to end equal to an oracle that orders
/// each pair by its tie key.
#[test]
fn s4_3_1_cross_region_deadlock_storm_commits_all_and_replicas_agree_bit_for_bit() {
    let (us, eu, ap) = (region(0), region(1), region(2));
    let regions = [us, eu, ap];
    let mut rng = Rng(0x5eed_4331);
    let mut est = Rfc6298OwdEstimator::new(3).unwrap();
    for _ in 0..32 {
        for &from in &regions {
            for &to in &regions {
                if from != to {
                    est.observe(from, to, base(from, to) + rng.below(2 * TICK))
                        .unwrap();
                }
            }
        }
    }
    let homes = RegionSet::of(&[us, eu]);
    let mut arrivals = Vec::new();
    let mut expected: BTreeMap<Key, u64> = BTreeMap::new();
    let mut inverted = 0u64;
    for pair in 0..500u64 {
        let submitted = pair * 5 * TICK;
        let (a, b) = (key_in(us, pair), key_in(eu, pair));
        let t1 = TxnMeta {
            id: 2 * pair,
            origin: us,
            opportunistic_ts: est.opportunistic_ts(submitted, us, homes).unwrap(),
            homes,
        };
        let t2 = TxnMeta {
            id: 2 * pair + 1,
            origin: eu,
            opportunistic_ts: est.opportunistic_ts(submitted, eu, homes).unwrap(),
            homes,
        };
        let invert = rng.below(5) == 0;
        inverted += u64::from(invert);
        for (meta, origin) in [(t1, us), (t2, eu)] {
            for (to, key) in [(us, a), (eu, b)] {
                // Within the learned bound (trained on jitter up to 2 * TICK) unless inverted.
                let mut delay = if to == origin {
                    0
                } else {
                    base(origin, to) + rng.below(TICK)
                };
                if invert && to != origin {
                    delay += 3 * base(origin, to);
                }
                arrivals.push((
                    submitted + delay,
                    Piece {
                        txn: meta,
                        keys: Box::new([key]),
                    },
                ));
            }
        }
        let (first, second) = if t1.tie_key() < t2.tie_key() {
            (t1.id, t2.id)
        } else {
            (t2.id, t1.id)
        };
        for key in [a, b] {
            expected.insert(key, fold(fold(0, first), second));
        }
    }
    assert!(inverted > 50, "non-vacuous: {inverted} pairs inverted");
    let limit = 32;
    let pieces = arrivals.len();
    assert!(limit < pieces / regions.len(), "a log logs past its limit");
    let (batches, past_memory) = close_logs(&regions, arrivals, limit);
    assert!(
        past_memory > 0,
        "non-vacuous: {past_memory} pieces arrived past their log's memory"
    );
    for at in regions {
        let (replica, state, ran) = replay(at, &batches, &mut rng);
        let counts = replica.counts();
        assert_eq!(replica.pending(), 0, "{at:?}: nothing left waiting");
        assert_eq!(
            counts.executed, 1_000,
            "{at:?}: every transaction committed"
        );
        assert_eq!(
            ran.iter().copied().collect::<BTreeSet<_>>().len(),
            1_000,
            "{at:?}: each ran once"
        );
        assert_eq!(
            counts.cycles_broken, inverted,
            "{at:?}: each inverted pair is one cycle broken without an abort"
        );
        assert!(
            counts.duplicates_ignored > 0,
            "{at:?}: redelivery exercised"
        );
        assert_eq!(state, expected, "{at:?}: final state matches the oracle");
    }
}

fn piece(meta: TxnMeta, key: Key) -> Piece {
    Piece {
        txn: meta,
        keys: Box::new([key]),
    }
}

/// S4.3.2: cut AP off with `{US, AP}` and `{EU, AP}` transactions in flight; do 50 US-only (on
/// one hot key), 50 EU-only and 50 `{US, EU}` transactions logged after them; expect each to run
/// in the very delivery that completes it. Heal AP and redeliver everything: expect the AP ones
/// to drain once each and all three replicas to agree.
#[test]
fn s4_3_2_single_region_and_unaffected_multi_home_never_wait_on_a_partitioned_region() {
    let (us, eu, ap) = (region(0), region(1), region(2));
    let mut logs = [
        RegionalLog::new(us, 1024),
        RegionalLog::new(eu, 1024),
        RegionalLog::new(ap, 1024),
    ];
    let mut id = 0u64;
    let mut meta = |origin: RegionIx, homes: &[RegionIx], ts: u64| {
        id += 1;
        TxnMeta {
            id,
            origin,
            opportunistic_ts: ts,
            homes: RegionSet::of(homes),
        }
    };
    let mut ap_bound = BTreeSet::new();
    for j in 0..10u64 {
        let x = meta(us, &[us, ap], 1);
        logs[0].receive(piece(x, key_in(us, 1_000 + j))).unwrap();
        logs[2].receive(piece(x, key_in(ap, 1_000 + j))).unwrap();
        let y = meta(eu, &[eu, ap], 1);
        logs[1].receive(piece(y, key_in(eu, 1_000 + j))).unwrap();
        logs[2].receive(piece(y, key_in(ap, 2_000 + j))).unwrap();
        ap_bound.extend([x.id, y.id]);
    }
    let mut first: Vec<LogBatch> = logs.iter_mut().map(|log| log.close(1)).collect();
    let ap_batch = first.pop().unwrap();
    let mut later: Vec<Vec<LogBatch>> = vec![Vec::new(), Vec::new()];
    let mut unaffected = BTreeSet::new();
    for k in 0..50u64 {
        let ts = 2 + k;
        let u = meta(us, &[us], ts);
        let hot = Piece {
            txn: u,
            keys: Box::new([key_in(us, 0), key_in(us, 100 + k)]),
        };
        logs[0].receive(hot).unwrap();
        let e = meta(eu, &[eu], ts);
        logs[1].receive(piece(e, key_in(eu, 100 + k))).unwrap();
        let m = meta(us, &[us, eu], ts);
        logs[0].receive(piece(m, key_in(us, 500 + k))).unwrap();
        logs[1].receive(piece(m, key_in(eu, 500 + k))).unwrap();
        unaffected.extend([u.id, e.id, m.id]);
        later[0].push(logs[0].close(ts));
        later[1].push(logs[1].close(ts));
    }
    let mut stream: Vec<LogBatch> = first;
    for (us_batch, eu_batch) in later[0].iter().zip(&later[1]) {
        stream.push(us_batch.clone());
        stream.push(eu_batch.clone());
    }
    let mut states = Vec::new();
    for at in [us, eu] {
        let mut replica = DetockReplica::new(3, replica_limits()).unwrap();
        let mut state = BTreeMap::new();
        let mut ran: BTreeMap<u64, usize> = BTreeMap::new();
        let mut arrived: BTreeMap<u64, RegionSet> = BTreeMap::new();
        let mut ready = Vec::new();
        for batch in &stream {
            for p in &batch.pieces {
                let seen = arrived.entry(p.txn.id).or_default();
                *seen = seen.with(batch.log);
            }
            replica.deliver(batch.clone()).unwrap();
            replica.run_ready(&mut ready).unwrap();
            apply(&mut state, &ready);
            for r in &ready {
                *ran.entry(r.meta.id).or_default() += 1;
            }
            for (txn, seen) in &arrived {
                if unaffected.contains(txn) && *seen == meta_homes(&stream, *txn) {
                    assert!(
                        ran.contains_key(txn),
                        "{at:?}: transaction {txn} has every piece but stalled behind AP"
                    );
                }
            }
        }
        assert_eq!(
            ran.keys().copied().collect::<BTreeSet<_>>(),
            unaffected,
            "{at:?}: everything not touching AP ran, nothing touching AP did"
        );
        assert_eq!(replica.pending(), ap_bound.len());
        // Healed: AP's log arrives twice, and every other batch is sent again.
        for batch in [&ap_batch, &ap_batch].into_iter().chain(&stream) {
            replica.deliver(batch.clone()).unwrap();
            replica.run_ready(&mut ready).unwrap();
            apply(&mut state, &ready);
            for r in &ready {
                *ran.entry(r.meta.id).or_default() += 1;
            }
        }
        assert_eq!(replica.pending(), 0, "{at:?}: the AP transactions drained");
        assert!(ran.values().all(|&n| n == 1), "{at:?}: none ran twice");
        assert_eq!(ran.len(), unaffected.len() + ap_bound.len());
        assert!(replica.counts().duplicates_ignored > stream.len() as u64);
        states.push(state);
    }
    let mut far = DetockReplica::new(3, replica_limits()).unwrap();
    let mut state = BTreeMap::new();
    let mut ready = Vec::new();
    for batch in std::iter::once(&ap_batch).chain(&stream) {
        far.deliver(batch.clone()).unwrap();
        far.run_ready(&mut ready).unwrap();
        apply(&mut state, &ready);
    }
    assert_eq!(far.pending(), 0);
    states.push(state);
    assert_eq!(states[0], states[1], "US and EU agree");
    assert_eq!(states[0], states[2], "AP catches up to the same state");
}

/// Risk 5(c) (AC-T1.11.3): cut AP off with three `{US, AP}` transactions logged at opportunistic
/// timestamp 1, the US replica having learned AP -> US from one 100-tick sample (RFC 6298's first
/// sample: 100 + 4 × 50, so the deadline is 1 + 300 = 301). Expect nothing refused at clock 301;
/// at 302 each `{US, AP}` one refused `Unavailable` on AP and still pending; the US-only and
/// `{US, EU}` ones run and never refused; a new `{US, AP}` one refused before any log takes it
/// while `{US}` and `{US, EU}` ones are admitted; no sample, no refusal; and, AP healed, the three
/// run once each and nothing is refused.
#[test]
fn risk_5c_a_straggler_past_its_learned_deadline_is_refused_and_reachable_ones_are_untouched() {
    let (us, eu, ap) = (region(0), region(1), region(2));
    let mut est = Rfc6298OwdEstimator::new(3).unwrap();
    est.observe(ap, us, 100).unwrap();
    est.observe(eu, us, 40).unwrap();
    let mut logs = [
        RegionalLog::new(us, 64),
        RegionalLog::new(eu, 64),
        RegionalLog::new(ap, 64),
    ];
    let meta = |id: u64, origin: RegionIx, homes: &[RegionIx]| TxnMeta {
        id,
        origin,
        opportunistic_ts: 1,
        homes: RegionSet::of(homes),
    };
    for id in 1..=3u64 {
        let stuck = meta(id, us, &[us, ap]);
        logs[0].receive(piece(stuck, key_in(us, 10 + id))).unwrap();
        logs[2].receive(piece(stuck, key_in(ap, 10 + id))).unwrap();
    }
    logs[0]
        .receive(piece(meta(4, us, &[us]), key_in(us, 20)))
        .unwrap();
    let pair = meta(5, us, &[us, eu]);
    logs[0].receive(piece(pair, key_in(us, 21))).unwrap();
    logs[1].receive(piece(pair, key_in(eu, 21))).unwrap();
    let batches: Vec<LogBatch> = logs.iter_mut().map(|log| log.close(1)).collect();
    let mut replica = DetockReplica::new(3, replica_limits()).unwrap();
    let mut ready = Vec::new();
    let mut ran = BTreeSet::new();
    for batch in &batches[..2] {
        replica.deliver(batch.clone()).unwrap();
        replica.run_ready(&mut ready).unwrap();
        ran.extend(ready.iter().map(|r| r.meta.id));
    }
    assert_eq!(
        ran,
        BTreeSet::from([4, 5]),
        "the reachable transactions ran"
    );
    let mut refused = Vec::new();
    assert_eq!(
        replica.stragglers(301, us, &est, &mut refused),
        RegionSet::default()
    );
    assert!(refused.is_empty(), "nothing is refused at the deadline");
    let straggling = replica.stragglers(302, us, &est, &mut refused);
    assert_eq!(straggling, RegionSet::of(&[ap]));
    let on_ap = |txn: u64| DetockError::Unavailable {
        txn,
        regions: RegionSet::of(&[ap]),
    };
    assert_eq!(refused, vec![on_ap(1), on_ap(2), on_ap(3)]);
    assert_eq!(
        replica.pending(),
        3,
        "refused to their clients, still pending"
    );
    assert_eq!(meta(6, us, &[us, ap]).admit(straggling), Err(on_ap(6)));
    assert_eq!(meta(7, us, &[us]).admit(straggling), Ok(()));
    assert_eq!(meta(8, eu, &[us, eu]).admit(straggling), Ok(()));
    let blind = Rfc6298OwdEstimator::new(3).unwrap();
    assert_eq!(
        replica.stragglers(u64::MAX, us, &blind, &mut refused),
        RegionSet::default()
    );
    assert!(refused.is_empty(), "no sample, no deadline");
    replica.deliver(batches[2].clone()).unwrap();
    replica.run_ready(&mut ready).unwrap();
    assert_eq!(
        ready.iter().map(|r| r.meta.id).collect::<BTreeSet<_>>(),
        BTreeSet::from([1, 2, 3]),
        "healed, the waiting ones run"
    );
    assert_eq!(replica.pending(), 0);
    assert_eq!(
        replica.stragglers(u64::MAX, us, &est, &mut refused),
        RegionSet::default()
    );
    assert!(refused.is_empty());
}

/// The homes a transaction declares, from any of its pieces in the stream.
fn meta_homes(stream: &[LogBatch], txn: u64) -> RegionSet {
    stream
        .iter()
        .flat_map(|b| &b.pieces)
        .find(|p| p.txn.id == txn)
        .map(|p| p.txn.homes)
        .unwrap()
}

/// S4.3.3: do a 50,000-node single cycle and a 50,000-node path on a 256 KiB thread; expect no
/// stack overflow, the cycle in tie-key order (an independent sort), the path in path order, and
/// no buffer growth once warm.
#[test]
fn s4_3_3_deep_cycle_and_path_linearize_on_a_256_kib_stack_without_growth() {
    let worker = std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(|| {
            let n = 50_000u32;
            let ts = |i: u32| u64::from(i.wrapping_mul(7_919) % n) / 3;
            let keys: Vec<TieKey> = (0..n)
                .map(|i| TieKey {
                    opportunistic_ts: ts(i),
                    origin: region(i % 3),
                    txn_id: u64::from(i),
                })
                .collect();
            let mut graph = DepGraph::default();
            let mut scratch = IterativeSccScratch::default();
            let mut order = Vec::new();
            // Warm on the path: the deepest walk and the most components.
            let mut path: Vec<(u32, u32)> = (0..n - 1).map(|i| (i, i + 1)).collect();
            graph.rebuild(&keys, &mut path).unwrap();
            scratch.linearize_abort_free(&graph, &mut order).unwrap();
            assert_eq!(
                order,
                (0..n).collect::<Vec<_>>(),
                "a path runs in path order"
            );
            assert_eq!(scratch.components().count(), 50_000);
            let reserved = scratch.reserved_bytes();
            let (ptr, cap) = (order.as_ptr(), order.capacity());

            let mut cycle: Vec<(u32, u32)> = (0..n).map(|i| (i, (i + 1) % n)).collect();
            graph.rebuild(&keys, &mut cycle).unwrap();
            scratch.linearize_abort_free(&graph, &mut order).unwrap();
            let mut expected: Vec<u32> = (0..n).collect();
            expected.sort_by_key(|&i| (ts(i), i % 3, i));
            assert_eq!(order, expected, "one cycle, broken by tie key alone");
            assert_eq!(scratch.components().count(), 1);
            assert_eq!(scratch.reserved_bytes(), reserved, "warm: no growth");
            assert_eq!((order.as_ptr(), order.capacity()), (ptr, cap));

            scratch.linearize_abort_free(&graph, &mut order).unwrap();
            assert_eq!(order, expected, "the same order again");
            assert_eq!(scratch.reserved_bytes(), reserved, "warm: no growth");
            assert_eq!((order.as_ptr(), order.capacity()), (ptr, cap));
        })
        .unwrap();
    worker.join().unwrap();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kill {
    AfterBegin,
    AfterOneIntent,
    AfterAllIntents,
    StagedWithLastWriteInFlight,
    Staged,
    CommittedUnresolved,
    PartlyResolved,
}

const KILLS: [Kill; 7] = [
    Kill::AfterBegin,
    Kill::AfterOneIntent,
    Kill::AfterAllIntents,
    Kill::StagedWithLastWriteInFlight,
    Kill::Staged,
    Kill::CommittedUnresolved,
    Kill::PartlyResolved,
];

/// A planned write: its group, key and value.
type Write = (GroupId, u64, u64);

struct Drill {
    outcomes: BTreeMap<u128, Outcome>,
    recovery: Probes,
    sweep: Probes,
    touched: BTreeSet<GroupId>,
    materialized: usize,
}

/// Runs 50 transactions of 2 to 5 groups each to `kill`, kills the coordinator, recovers, and
/// reads every key they meant to write. The groups are drawn below 1,000 whatever the cluster's
/// size, so two sizes run the very same transactions.
fn drill(groups: u64, kill: Kill) -> Drill {
    let mut cluster = Cluster::new(Limits {
        groups,
        intents_per_group: 64,
        records_per_group: 64,
        in_flight: 64,
    });
    let mut rng = Rng(0xd1_2111);
    let mut plans: Vec<(Txn, Vec<Write>)> = Vec::new();
    let mut touched = BTreeSet::new();
    for t in 0..50u64 {
        let width = 2 + rng.below(4);
        let mut chosen = BTreeSet::new();
        while (chosen.len() as u64) < width {
            chosen.insert(rng.below(1_000));
        }
        let writes: Vec<Write> = chosen
            .iter()
            .enumerate()
            .map(|(j, &g)| (g, t * 8 + j as u64, t * 100 + j as u64 + 1))
            .collect();
        touched.extend(chosen.iter().copied());
        let anchor = writes[0].0;
        let mut txn = cluster
            .begin(u128::from(t) + 1, anchor, t, 1_000 + t)
            .unwrap();
        let land = match kill {
            Kill::AfterBegin => 0,
            Kill::AfterOneIntent => 1,
            Kill::StagedWithLastWriteInFlight => writes.len() - 1,
            _ => writes.len(),
        };
        for &(g, key, value) in &writes[..land] {
            assert_eq!(cluster.write(&mut txn, g, key, value), Ok(Step::Done));
        }
        match kill {
            Kill::StagedWithLastWriteInFlight => {
                let (g, key, _) = writes[writes.len() - 1];
                assert_eq!(cluster.stage(&txn, &[(g, key)]), Ok(Step::Done));
            }
            Kill::Staged => assert_eq!(cluster.stage(&txn, &[]), Ok(Step::Done)),
            Kill::CommittedUnresolved | Kill::PartlyResolved => {
                assert_eq!(cluster.stage(&txn, &[]), Ok(Step::Done));
                assert_eq!(cluster.commit(&txn), Ok(Outcome::Committed(1_000 + t)));
                if kill == Kill::PartlyResolved {
                    cluster.resolve(&txn, anchor).unwrap();
                }
            }
            _ => {}
        }
        plans.push((txn, writes));
    }
    cluster.take_probes();
    let outcomes: BTreeMap<u128, Outcome> =
        cluster.recover_in_flight().unwrap().into_iter().collect();
    let recovery = cluster.take_probes();
    for (txn, writes) in &plans {
        let outcome = outcomes[&txn.header().txn_id];
        for &(g, key, value) in writes {
            let read = cluster.read(g, key).unwrap();
            match outcome {
                Outcome::Committed(_) => {
                    assert_eq!(read, Some(value), "{kill:?}: committed everywhere")
                }
                Outcome::Aborted => assert_eq!(read, None, "{kill:?}: aborted everywhere"),
            }
        }
    }
    let sweep = cluster.take_probes();
    for &g in &touched {
        assert_eq!(
            cluster.intents_at(g),
            0,
            "{kill:?}: group {g} holds no intent"
        );
    }
    if kill == Kill::StagedWithLastWriteInFlight {
        for (txn, writes) in &plans {
            let &(g, key, value) = writes.last().unwrap();
            let mut late = txn.clone();
            assert_eq!(
                cluster.write(&mut late, g, key, value),
                Ok(Step::Prevented),
                "the dead coordinator's late write is refused for good"
            );
            assert_eq!(cluster.read(g, key).unwrap(), None);
        }
    }
    for (txn, writes) in &plans {
        let record = cluster.record(txn.header().txn_id, writes[0].0);
        let expected = match outcomes[&txn.header().txn_id] {
            Outcome::Committed(hlc) => AnchorRecord::Committed(hlc),
            Outcome::Aborted => AnchorRecord::Aborted,
        };
        assert_eq!(
            record,
            Some(expected),
            "{kill:?}: the anchor holds the decision"
        );
    }
    Drill {
        outcomes,
        recovery,
        sweep,
        touched,
        materialized: cluster.groups_materialized(),
    }
}

/// S4.4.1: kill the coordinator at every step of 50 transactions in 1,000 and in 100,000 groups;
/// expect each to end committed or aborted everywhere (committed exactly when its staging round
/// completed), recovery to touch only those transactions' groups, one anchor each when nothing
/// staged, and the very same touches at both sizes.
#[test]
fn s4_4_1_recovery_touches_only_in_flight_groups_and_is_flat_in_group_count() {
    for kill in KILLS {
        let small = drill(1_000, kill);
        let large = drill(100_000, kill);
        assert_eq!(small.outcomes.len(), 50);
        let committed = matches!(
            kill,
            Kill::Staged | Kill::CommittedUnresolved | Kill::PartlyResolved
        );
        for (txn, outcome) in &large.outcomes {
            let hlc = 1_000 + u64::try_from(*txn).unwrap() - 1;
            let expected = if committed {
                Outcome::Committed(hlc)
            } else {
                Outcome::Aborted
            };
            assert_eq!(*outcome, expected, "{kill:?}: transaction {txn}");
        }
        for drill in [&small, &large] {
            assert!(drill.recovery.groups.is_subset(&drill.touched), "{kill:?}");
            assert!(drill.sweep.groups.is_subset(&drill.touched), "{kill:?}");
            assert!(drill.materialized <= drill.touched.len(), "{kill:?}");
        }
        if !matches!(kill, Kill::StagedWithLastWriteInFlight | Kill::Staged) {
            assert_eq!(
                large.recovery.touches, 50,
                "{kill:?}: one anchor per in-flight transaction"
            );
        }
        assert_eq!(
            small.recovery, large.recovery,
            "{kill:?}: flat in group count"
        );
        assert_eq!(small.sweep, large.sweep, "{kill:?}: flat in group count");
    }
}

#[test]
fn an_unknown_group_and_full_tables_are_refused_by_name() {
    let mut cluster = Cluster::new(Limits {
        groups: 4,
        intents_per_group: 1,
        records_per_group: 1,
        in_flight: 2,
    });
    assert!(matches!(
        cluster.begin(1, 4, 0, 0),
        Err(AdjudicatorError::NoSuchGroup {
            group: 4,
            groups: 4
        })
    ));
    let mut a = cluster.begin(1, 0, 0, 0).unwrap();
    assert!(matches!(
        cluster.begin(2, 0, 0, 0),
        Err(AdjudicatorError::Full { group: 0, .. })
    ));
    assert_eq!(cluster.write(&mut a, 1, 7, 1), Ok(Step::Done));
    assert!(matches!(
        cluster.write(&mut a, 1, 8, 1),
        Err(AdjudicatorError::Full { group: 1, .. })
    ));
    let _b = cluster.begin(2, 2, 0, 0).unwrap();
    assert!(matches!(
        cluster.begin(3, 3, 0, 0),
        Err(AdjudicatorError::TooManyInFlight { limit: 2 })
    ));
    assert_eq!(cluster.stage(&a, &[]), Ok(Step::Done));
    assert!(matches!(
        cluster.abort(&a),
        Err(AdjudicatorError::Staging { .. })
    ));
}

/// What one transaction of the reclamation run does before it ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    Commit,
    ClientAbort,
    /// A younger one holds a key the older needs: wounded, it aborts and its writes go.
    Wounded,
    /// The coordinator dies with every intent down and no staging: recovery aborts it.
    CrashUnstaged,
    /// The coordinator dies staged with its last write still in flight: recovery aborts it and
    /// marks the write's group, so the write landing late is refused.
    CrashLastWriteInFlight,
    /// The coordinator dies staged with every intent down: recovery commits it.
    CrashStaged,
}

/// T-T1.10.1 (anchor and prevention-mark reclamation): do 5,000 cross-group transactions over 8
/// groups that keep only 16 records each, ending by commit, client abort, wound, and three kinds
/// of coordinator crash with late writes; expect no refusal at all (none `Full`), every key to
/// read as an oracle of the committed writes says after each transaction, no late write ever to
/// land, no intent left behind, and the early transactions' records gone (reclaimed).
#[test]
fn t_t1_10_1_decided_records_are_reclaimed_so_5000_transactions_fit_16_record_tables() {
    let groups = 8u64;
    let mut cluster = Cluster::new(Limits {
        groups,
        intents_per_group: 64,
        records_per_group: 16,
        in_flight: 4,
    });
    let mut rng = Rng(0x5000_0016);
    let mut oracle: BTreeMap<(GroupId, u64), u64> = BTreeMap::new();
    let mut anchors: BTreeMap<u128, GroupId> = BTreeMap::new();
    let mut seen: BTreeMap<String, u64> = BTreeMap::new();
    let mut next_id = 0u128;
    let mut fresh = || {
        next_id += 1;
        next_id
    };
    for t in 0..5_000u64 {
        let fate = match rng.below(12) {
            0 => Fate::ClientAbort,
            1 => Fate::Wounded,
            2 => Fate::CrashUnstaged,
            3 => Fate::CrashLastWriteInFlight,
            4 => Fate::CrashStaged,
            _ => Fate::Commit,
        };
        let mut chosen = BTreeSet::new();
        let width = 2 + rng.below(2);
        while (chosen.len() as u64) < width {
            chosen.insert(rng.below(groups));
        }
        let writes: Vec<Write> = chosen
            .iter()
            .map(|&g| (g, rng.below(4), t * 10 + g + 1))
            .collect();
        let anchor = writes[0].0;
        let id = fresh();
        anchors.insert(id, anchor);
        let mut txn = cluster.begin(id, anchor, t * 2 + 1, t).unwrap();
        let land = if fate == Fate::CrashLastWriteInFlight {
            writes.len() - 1
        } else {
            writes.len()
        };
        for &(g, key, value) in &writes[..land] {
            assert_eq!(cluster.write(&mut txn, g, key, value), Ok(Step::Done));
        }
        let committed = match fate {
            Fate::Commit => {
                assert_eq!(cluster.stage(&txn, &[]), Ok(Step::Done));
                assert_eq!(cluster.finish(&txn), Ok(Outcome::Committed(t)));
                true
            }
            Fate::ClientAbort => {
                assert_eq!(cluster.abort(&txn), Ok(Outcome::Aborted));
                false
            }
            Fate::Wounded => {
                // An older transaction (a lower priority stamp) wants the first key.
                let older = fresh();
                anchors.insert(older, anchor);
                let mut elder = cluster.begin(older, anchor, t * 2, t).unwrap();
                let (g, key, value) = writes[0];
                assert_eq!(cluster.write(&mut elder, g, key, value + 7), Ok(Step::Done));
                assert_eq!(cluster.stage(&txn, &[]), Ok(Step::Wounded));
                assert_eq!(cluster.abort(&txn), Ok(Outcome::Aborted));
                assert_eq!(cluster.stage(&elder, &[]), Ok(Step::Done));
                assert_eq!(cluster.finish(&elder), Ok(Outcome::Committed(t)));
                oracle.insert((g, key), value + 7);
                false
            }
            Fate::CrashUnstaged => {
                assert_eq!(
                    cluster.recover_in_flight(),
                    Ok(vec![(id, Outcome::Aborted)])
                );
                false
            }
            Fate::CrashLastWriteInFlight => {
                let (g, key, _) = writes[writes.len() - 1];
                assert_eq!(cluster.stage(&txn, &[(g, key)]), Ok(Step::Done));
                assert_eq!(
                    cluster.recover_in_flight(),
                    Ok(vec![(id, Outcome::Aborted)])
                );
                false
            }
            Fate::CrashStaged => {
                assert_eq!(cluster.stage(&txn, &[]), Ok(Step::Done));
                assert_eq!(
                    cluster.recover_in_flight(),
                    Ok(vec![(id, Outcome::Committed(t))])
                );
                true
            }
        };
        *seen.entry(format!("{fate:?}")).or_default() += 1;
        if committed {
            for &(g, key, value) in &writes {
                oracle.insert((g, key), value);
            }
        }
        if matches!(fate, Fate::CrashUnstaged | Fate::CrashLastWriteInFlight) {
            // The dead coordinator's writes land late: none may ever be read.
            for &(g, key, value) in &writes {
                let mut late = txn.clone();
                let step = cluster.write(&mut late, g, key, value + 1_000_000).unwrap();
                assert!(
                    matches!(step, Step::Done | Step::Prevented),
                    "{fate:?}: {step:?}"
                );
            }
        }
        for &(g, key, _) in &writes {
            assert_eq!(
                cluster.read(g, key).unwrap(),
                oracle.get(&(g, key)).copied(),
                "transaction {t} ({fate:?}): group {g} key {key}"
            );
        }
        for g in 0..groups {
            for key in 0..4 {
                if cluster.intents_at(g) == 0 {
                    break;
                }
                cluster.read(g, key).unwrap();
            }
            assert_eq!(cluster.intents_at(g), 0, "transaction {t}: group {g}");
        }
    }
    for fate in [
        "Commit",
        "ClientAbort",
        "Wounded",
        "CrashUnstaged",
        "CrashLastWriteInFlight",
        "CrashStaged",
    ] {
        assert!(
            seen.get(fate).copied().unwrap_or(0) > 100,
            "non-vacuous: {seen:?}"
        );
    }
    let kept = anchors
        .iter()
        .filter(|&(&id, &anchor)| cluster.record(id, anchor).is_some())
        .count();
    assert!(
        kept <= 16 * 8,
        "each group keeps at most its 16 records: {kept} kept"
    );
    assert!(
        anchors.len() > 5_000,
        "non-vacuous: {} records made",
        anchors.len()
    );
}

/// T-T1.10.1 (reclamation keeps what a landing write needs): stage a transaction anchored at
/// group 0 that names group 2, whose write is still in flight, and finish it committed at 10;
/// then finish 16 more anchored at group 0, which keeps 2 records. Expect its record to stay
/// committed through them while theirs are reclaimed, and its write, landing after them, to read
/// as committed: a reclaimed record would read as aborted and lose it.
#[test]
fn t_t1_10_1_a_committed_record_whose_staged_write_is_still_landing_is_kept() {
    let mut cluster = Cluster::new(Limits {
        groups: 4,
        intents_per_group: 4,
        records_per_group: 2,
        in_flight: 2,
    });
    let mut first = cluster.begin(1, 0, 0, 10).unwrap();
    let landing = first.clone();
    assert_eq!(cluster.write(&mut first, 1, 7, 70), Ok(Step::Done));
    assert_eq!(cluster.stage(&first, &[(2, 8)]), Ok(Step::Done));
    assert_eq!(cluster.finish(&first), Ok(Outcome::Committed(10)));
    for id in 2..=17u128 {
        let mut txn = cluster.begin(id, 0, 1, 20).unwrap();
        assert_eq!(cluster.write(&mut txn, 3, 9, 1), Ok(Step::Done));
        assert_eq!(cluster.stage(&txn, &[]), Ok(Step::Done));
        assert_eq!(cluster.finish(&txn), Ok(Outcome::Committed(20)));
    }
    assert_eq!(cluster.record(1, 0), Some(AnchorRecord::Committed(10)));
    assert_eq!(cluster.record(2, 0), None, "non-vacuous: the others went");
    let mut late = landing;
    assert_eq!(cluster.write(&mut late, 2, 8, 80), Ok(Step::Done));
    assert_eq!(cluster.read(2, 8), Ok(Some(80)));
    assert_eq!(cluster.read(1, 7), Ok(Some(70)));
}

fn one_anchor_cluster(records_per_group: usize) -> Cluster {
    Cluster::new(Limits {
        groups: 4,
        intents_per_group: 64,
        records_per_group,
        in_flight: 64,
    })
}

/// T-T1.10.1 (Parallel Commits checks each in-flight write, not each group): write key 11 to
/// group 1, stage with key 12's write to the same group still in flight, and kill the
/// coordinator before it lands. Expect recovery to abort the transaction, neither key to read
/// a value, and key 12's late write refused; the same run with key 12 landing first commits
/// both keys.
#[test]
fn t_t1_10_1_recovery_aborts_when_an_in_flight_write_to_a_written_group_never_landed() {
    let mut cluster = one_anchor_cluster(64);
    let mut txn = cluster.begin(1, 0, 10, 1_000).unwrap();
    assert_eq!(cluster.write(&mut txn, 1, 11, 111), Ok(Step::Done));
    assert_eq!(cluster.stage(&txn, &[(1, 12)]), Ok(Step::Done));
    assert_eq!(cluster.recover_in_flight(), Ok(vec![(1, Outcome::Aborted)]));
    assert_eq!(cluster.read(1, 11), Ok(None));
    assert_eq!(cluster.read(1, 12), Ok(None));
    let mut late = txn.clone();
    assert_eq!(cluster.write(&mut late, 1, 12, 222), Ok(Step::Prevented));
    assert_eq!(cluster.read(1, 12), Ok(None));

    let mut cluster = one_anchor_cluster(64);
    let mut txn = cluster.begin(1, 0, 10, 1_000).unwrap();
    assert_eq!(cluster.write(&mut txn, 1, 11, 111), Ok(Step::Done));
    assert_eq!(cluster.stage(&txn, &[(1, 12)]), Ok(Step::Done));
    let mut landing = txn.clone();
    assert_eq!(cluster.write(&mut landing, 1, 12, 222), Ok(Step::Done));
    assert_eq!(
        cluster.recover_in_flight(),
        Ok(vec![(1, Outcome::Committed(1_000))])
    );
    assert_eq!(cluster.read(1, 11), Ok(Some(111)));
    assert_eq!(cluster.read(1, 12), Ok(Some(222)));
}

/// T-T1.10.1 (an in-flight rewrite of a key the transaction already wrote): write key 11, then
/// stage with a new write to key 11 in flight. Expect recovery to abort while only the first
/// intent is down, so the transaction never commits the value its client replaced.
#[test]
fn t_t1_10_1_recovery_aborts_when_an_in_flight_rewrite_of_a_written_key_never_landed() {
    let mut cluster = one_anchor_cluster(64);
    let mut txn = cluster.begin(1, 0, 10, 1_000).unwrap();
    assert_eq!(cluster.write(&mut txn, 1, 11, 111), Ok(Step::Done));
    assert_eq!(cluster.stage(&txn, &[(1, 11)]), Ok(Step::Done));
    assert_eq!(cluster.recover_in_flight(), Ok(vec![(1, Outcome::Aborted)]));
    assert_eq!(cluster.read(1, 11), Ok(None));
}

/// T-T1.10.1 (one decision per transaction, records reclaimed): stage key 12's write to an
/// already-written group in flight, recover, reclaim the anchor's record behind two more
/// transactions in a table of 2, then let the late write arrive. Expect it refused and the
/// transaction aborted in both keys: never committed in one and presumed aborted in the other.
#[test]
fn t_t1_10_1_a_late_write_after_recovery_and_reclaim_is_refused_and_both_keys_agree() {
    let mut cluster = one_anchor_cluster(2);
    let mut txn = cluster.begin(1, 0, 10, 1_000).unwrap();
    assert_eq!(cluster.write(&mut txn, 1, 11, 111), Ok(Step::Done));
    assert_eq!(cluster.stage(&txn, &[(1, 12)]), Ok(Step::Done));
    assert_eq!(cluster.recover_in_flight(), Ok(vec![(1, Outcome::Aborted)]));
    for id in [2u128, 3] {
        let mut other = cluster.begin(id, 0, 20, 2_000).unwrap();
        let key = 100 + u64::try_from(id).unwrap();
        assert_eq!(cluster.write(&mut other, 3, key, 7), Ok(Step::Done));
        assert_eq!(cluster.stage(&other, &[]), Ok(Step::Done));
        assert_eq!(cluster.finish(&other), Ok(Outcome::Committed(2_000)));
    }
    assert_eq!(cluster.record(1, 0), None, "non-vacuous: the record went");
    let mut late = txn.clone();
    assert_eq!(cluster.write(&mut late, 1, 12, 222), Ok(Step::Prevented));
    assert_eq!(cluster.read(1, 11), Ok(None));
    assert_eq!(cluster.read(1, 12), Ok(None));
}

/// T-T1.10.1 (a record whose in-flight write settles is reclaimed): in a table of 1 record,
/// finish a transaction whose staged write to group 2 lands before it finishes, and read that
/// write. Expect the next `begin` at the same anchor to find room. Then finish one whose write
/// is still landing: expect `begin` refused `Full` until the write lands and is read, and
/// admitted after.
#[test]
fn t_t1_10_1_a_record_is_reclaimed_once_every_staged_write_has_settled() {
    let mut cluster = one_anchor_cluster(1);
    let mut txn = cluster.begin(1, 0, 10, 1_000).unwrap();
    assert_eq!(cluster.write(&mut txn, 1, 11, 111), Ok(Step::Done));
    assert_eq!(cluster.stage(&txn, &[(2, 21)]), Ok(Step::Done));
    let mut landing = txn.clone();
    assert_eq!(cluster.write(&mut landing, 2, 21, 211), Ok(Step::Done));
    assert_eq!(cluster.finish(&txn), Ok(Outcome::Committed(1_000)));
    assert_eq!(cluster.read(2, 21), Ok(Some(211)));
    assert_eq!(cluster.intents_at(1) + cluster.intents_at(2), 0);
    let mut next = cluster.begin(2, 0, 20, 2_000).unwrap();

    assert_eq!(cluster.write(&mut next, 1, 12, 112), Ok(Step::Done));
    assert_eq!(cluster.stage(&next, &[(2, 22)]), Ok(Step::Done));
    let mut landing = next.clone();
    assert_eq!(cluster.finish(&next), Ok(Outcome::Committed(2_000)));
    assert_eq!(
        cluster.begin(3, 0, 30, 3_000).map(|txn| txn.header()),
        Err(AdjudicatorError::Full {
            group: 0,
            what: "anchor records",
            limit: 1
        }),
        "the record stays while its write is in flight"
    );
    assert_eq!(cluster.write(&mut landing, 2, 22, 212), Ok(Step::Done));
    assert_eq!(cluster.read(2, 22), Ok(Some(212)));
    assert_eq!(cluster.read(1, 12), Ok(Some(112)));
    assert!(cluster.begin(3, 0, 30, 3_000).is_ok());
}

struct Client {
    index: u128,
    priority_hlc: u64,
    plan: Vec<(GroupId, Key)>,
    txn: Option<Txn>,
    attempt: u128,
    next: usize,
    restarts: u32,
    done: Option<Outcome>,
}

impl Client {
    fn step(&mut self, cluster: &mut Cluster, tick: u64) {
        if self.txn.is_none() {
            let id = self.index * 1_000 + self.attempt;
            let begun = cluster
                .begin(id, self.plan[0].0, self.priority_hlc, tick)
                .unwrap();
            self.txn = Some(begun);
        }
        let txn = self.txn.as_mut().unwrap();
        let step = if let Some(&(group, key)) = self.plan.get(self.next) {
            let value = u64::try_from(txn.header().txn_id).unwrap();
            cluster.write(txn, group, key, value).unwrap()
        } else {
            cluster.stage(txn, &[]).unwrap()
        };
        match step {
            Step::Done if self.next < self.plan.len() => self.next += 1,
            Step::Done => self.done = Some(cluster.finish(txn).unwrap()),
            Step::Wait { .. } => {}
            Step::Wounded | Step::Prevented => {
                assert_eq!(cluster.abort(txn).unwrap(), Outcome::Aborted);
                self.txn = None;
                self.next = 0;
                self.attempt += 1;
                self.restarts += 1;
            }
        }
    }
}

/// S4.4.2: run a long 5-group transaction, stepping every fourth tick, under 300 short 2-group
/// ones begun one a tick on its keys; expect it to commit with no restart (it is the oldest and
/// wounds whoever holds its keys), every short one to commit too, and each short one's restarts
/// bounded by the older transactions' keys.
#[test]
fn s4_4_2_wound_wait_never_starves_the_oldest_and_every_storm_txn_commits() {
    let mut cluster = Cluster::new(Limits {
        groups: 16,
        intents_per_group: 1_024,
        records_per_group: 4_096,
        in_flight: 1_024,
    });
    let keys: Vec<(GroupId, Key)> = (0..5u64).map(|g| (g, 100 + g)).collect();
    let mut clients = vec![Client {
        index: 1,
        priority_hlc: 0,
        plan: keys.clone(),
        txn: None,
        attempt: 0,
        next: 0,
        restarts: 0,
        done: None,
    }];
    let storm = 300u64;
    let mut tick = 0u64;
    while clients.iter().any(|c| c.done.is_none()) || (clients.len() as u64) <= storm {
        assert!(tick < 100_000, "hang guard: the storm never drained");
        if tick < storm {
            let i = usize::try_from(tick).unwrap();
            clients.push(Client {
                index: 2 + u128::from(tick),
                priority_hlc: tick + 1,
                plan: vec![keys[i % 5], keys[(i + 1) % 5]],
                txn: None,
                attempt: 0,
                next: 0,
                restarts: 0,
                done: None,
            });
        }
        for (n, client) in clients.iter_mut().enumerate() {
            let thinking = n == 0 && !tick.is_multiple_of(4);
            if client.done.is_none() && !thinking {
                client.step(&mut cluster, tick);
            }
        }
        tick += 1;
    }
    let long = &clients[0];
    assert!(matches!(long.done, Some(Outcome::Committed(_))));
    assert_eq!(long.restarts, 0, "the oldest is never wounded");
    for (n, client) in clients.iter().enumerate().skip(1) {
        assert!(
            matches!(client.done, Some(Outcome::Committed(_))),
            "client {n}"
        );
        let older = u32::try_from(n).unwrap();
        assert!(
            client.restarts <= 5 * older,
            "client {n} restarted {} times",
            client.restarts
        );
    }
    let counts = cluster.counts();
    assert!(
        counts.wounds > 0,
        "non-vacuous: the oldest wounded a holder"
    );
    assert!(counts.waits > 0, "non-vacuous: younger ones waited");
}
