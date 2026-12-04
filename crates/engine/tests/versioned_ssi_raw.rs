//! Behavioral tests for Phase 2 Item 2.4 (`docs/CONCURRENCY_DESIGN.md`):
//! PG-exact arena-backed `PostgresSsi` (Ports & Grittner PVLDB 2012) and local micro-batch
//! Aria Rule-2 RAW reordering (`RawBatchValidator`, Lu et al. PVLDB 2020).
//!
//! Covers S2.4.1 (write skew in both engines), S2.4.2 (benign single antidependency in both),
//! S2.4.3 (3-transaction read-only anomaly & DEFERRABLE safe snapshots under `PostgresSsi`),
//! S2.4.4 (budget-driven Row -> LeafPage -> Relation escalation & `CreditLease` integration),
//! S2.4.5 (seeded 500-batch independent Elle serializability check + >= 40% abort reduction vs
//! strict forward OCC on 50/50 read-heavy/hot-writer mixes), plus reclamation, abort cleanup,
//! multi-wave fail-closed pruning, and typed boundary refusals.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::storage::versioned::credit_lease::HierarchicalBudget;
use amphora_engine::storage::versioned::ssi_raw::{
    BatchKey, BatchRange, BatchTxn, DeferrableStatus, PostgresSsi, PredicateGranularity,
    RawBatchConfig, RawBatchValidator, ResolveVerdict, RowTarget, SiReadTable, SsiConfig,
    TxnLifecycle,
};
use amphora_engine::LimboError;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

fn row(tree: u64, page_id: u64, key_hash: u64) -> RowTarget {
    RowTarget {
        tree,
        page_id,
        key_hash,
    }
}

fn bkey(tree: u64, key_hash: u64) -> BatchKey {
    BatchKey { tree, key_hash }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum ElleAnomaly {
    G0,
    G1c,
    GSingle,
    G2,
    StateMismatch,
}

#[derive(Clone, Debug)]
struct ObservedTxn {
    txn_id: u64,
    commit_ts: u64,
    /// `(key, writer_txn_id_seen)` where `None` means initial pre-history state.
    reads: Vec<(u64, Option<u64>)>,
    /// `(key, new_value)` written by this committed transaction.
    writes: Vec<(u64, u64)>,
}

/// Independent cycle classifier and exact serial-execution state oracle over committed
/// transactions ordered by their claimed `commit_ts`.
///
/// Builds ww, wr, and rw edges solely from observed register versions and final write order
/// without consulting any code under test.
fn check_elle_strict_serializable(
    committed: &[ObservedTxn],
    version_orders: &BTreeMap<u64, Vec<u64>>,
) -> BTreeSet<ElleAnomaly> {
    let mut anomalies = BTreeSet::new();
    let n = committed.len();
    if n == 0 {
        return anomalies;
    }

    let mut id_to_idx: BTreeMap<u64, usize> = BTreeMap::new();
    for (idx, tx) in committed.iter().enumerate() {
        id_to_idx.insert(tx.txn_id, idx);
    }

    let mut ww: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); n];
    let mut wr: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); n];
    let mut rw: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); n];

    // 1. ww edges from each key's version order.
    let mut key_pos: BTreeMap<(u64, u64), usize> = BTreeMap::new();
    for (&key, order) in version_orders {
        for (pos, &writer_id) in order.iter().enumerate() {
            key_pos.insert((key, writer_id), pos);
        }
        for pair in order.windows(2) {
            if let (Some(&u), Some(&v)) = (id_to_idx.get(&pair[0]), id_to_idx.get(&pair[1])) {
                if u != v {
                    ww[u].insert(v);
                }
            }
        }
    }

    // 2. wr and rw edges from observed reads.
    for (reader_idx, tx) in committed.iter().enumerate() {
        for &(key, seen_writer) in &tx.reads {
            if let Some(w_id) = seen_writer {
                if let Some(&writer_idx) = id_to_idx.get(&w_id) {
                    if writer_idx != reader_idx {
                        wr[writer_idx].insert(reader_idx);
                    }
                }
            }
            if let Some(order) = version_orders.get(&key) {
                let next_pos = match seen_writer {
                    None => 0,
                    Some(w_id) => key_pos
                        .get(&(key, w_id))
                        .map_or(order.len(), |p| p.saturating_add(1)),
                };
                if let Some(&next_writer_id) = order.get(next_pos) {
                    if let Some(&next_idx) = id_to_idx.get(&next_writer_id) {
                        if next_idx != reader_idx {
                            rw[reader_idx].insert(next_idx);
                        }
                    }
                }
            }
        }
    }

    // 3. Classify cycles in DSG (ww, wr, rw).
    let has_cycle = |kinds: &[&Vec<BTreeSet<usize>>]| -> bool {
        let mut indeg = vec![0usize; n];
        for u in 0..n {
            for k in kinds {
                for &v in &k[u] {
                    indeg[v] += 1;
                }
            }
        }
        let mut q: VecDeque<usize> = (0..n).filter(|&i| indeg[i] == 0).collect();
        let mut visited = 0usize;
        while let Some(u) = q.pop_front() {
            visited += 1;
            for k in kinds {
                for &v in &k[u] {
                    indeg[v] -= 1;
                    if indeg[v] == 0 {
                        q.push_back(v);
                    }
                }
            }
        }
        visited != n
    };

    let reaches = |kinds: &[&Vec<BTreeSet<usize>>], start: usize, target: usize| -> bool {
        let mut seen = vec![false; n];
        let mut q = VecDeque::from([start]);
        seen[start] = true;
        while let Some(u) = q.pop_front() {
            if u == target {
                return true;
            }
            for k in kinds {
                for &v in &k[u] {
                    if !seen[v] {
                        seen[v] = true;
                        q.push_back(v);
                    }
                }
            }
        }
        false
    };

    let all = [&ww, &wr, &rw];
    if has_cycle(&all) {
        let deps = [&ww, &wr];
        if has_cycle(&[&ww]) {
            anomalies.insert(ElleAnomaly::G0);
        }
        for (u, targets) in wr.iter().enumerate() {
            if targets.iter().any(|&v| reaches(&deps, v, u)) {
                anomalies.insert(ElleAnomaly::G1c);
                break;
            }
        }
        for (u, targets) in rw.iter().enumerate() {
            for &v in targets {
                if reaches(&deps, v, u) {
                    anomalies.insert(ElleAnomaly::GSingle);
                } else if reaches(&all, v, u) {
                    anomalies.insert(ElleAnomaly::G2);
                }
            }
        }
    }

    // 4. Independent serial-replay check: sort committed transactions by `(commit_ts, txn_id)`
    //    and replay from empty state, verifying every single read matches the exact latest
    //    preceding writer in that serial order!
    let mut ordered: Vec<&ObservedTxn> = committed.iter().collect();
    ordered.sort_by_key(|t| (t.commit_ts, t.txn_id));
    let mut state: BTreeMap<u64, u64> = BTreeMap::new();
    for tx in ordered {
        for &(key, seen_writer) in &tx.reads {
            if state.get(&key).copied() != seen_writer {
                anomalies.insert(ElleAnomaly::StateMismatch);
            }
        }
        for &(key, _val) in &tx.writes {
            state.insert(key, tx.txn_id);
        }
    }

    anomalies
}

/// Independent strict forward OCC oracle for a single wave:
/// commits `T_i` iff no earlier committed `T_j` (`j < i`) wrote any key in `T_i.write_keys`
/// OR any key/range in `T_i.read_keys` / `T_i.read_ranges`.
fn strict_forward_occ_aborts(batch: &[BatchTxn<'_>]) -> usize {
    let mut committed_writes: BTreeSet<BatchKey> = BTreeSet::new();
    let mut aborts = 0usize;
    for tx in batch {
        let waw = tx.write_keys.iter().any(|k| committed_writes.contains(k));
        let raw_point = tx.read_keys.iter().any(|k| committed_writes.contains(k));
        let raw_range = tx.read_ranges.iter().any(|r| {
            committed_writes
                .iter()
                .any(|w| w.tree == r.tree && r.lo <= w.key_hash && w.key_hash <= r.hi)
        });
        if waw || raw_point || raw_range {
            aborts += 1;
        } else {
            for &w in tx.write_keys {
                committed_writes.insert(w);
            }
        }
    }
    aborts
}

#[test]
fn s2_4_1_write_skew_caught_in_postgres_ssi_all_interleavings() {
    let doc_a = row(1, 10, 101);
    let doc_b = row(1, 10, 102);

    // Interleaving 1: both read both doctors, both write disjoint doctors, then T1 commits, then T2 commits.
    {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();
        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();

        ssi.record_row_read(t1, doc_a).unwrap();
        ssi.record_row_read(t1, doc_b).unwrap();
        ssi.record_row_read(t2, doc_a).unwrap();
        ssi.record_row_read(t2, doc_b).unwrap();

        ssi.record_write(t1, doc_a).unwrap();
        ssi.record_write(t2, doc_b).unwrap();

        let v1 = ssi.commit_txn(t1).unwrap();
        let v2 = ssi.commit_txn(t2).unwrap();
        assert_eq!(v1, ResolveVerdict::CommitAt(1));
        assert_eq!(v2, ResolveVerdict::AbortSerialization);
    }

    // Interleaving 2: T1 reads, writes, and commits BEFORE T2 even reads or writes (both at snap 0).
    {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();
        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();

        ssi.record_row_read(t1, doc_a).unwrap();
        ssi.record_row_read(t1, doc_b).unwrap();
        ssi.record_write(t1, doc_a).unwrap();
        assert_eq!(ssi.commit_txn(t1).unwrap(), ResolveVerdict::CommitAt(1));

        ssi.record_row_read(t2, doc_a).unwrap();
        ssi.record_row_read(t2, doc_b).unwrap();
        ssi.record_write(t2, doc_b).unwrap();
        assert_eq!(
            ssi.commit_txn(t2).unwrap(),
            ResolveVerdict::AbortSerialization
        );
    }

    // Interleaving 3: both read first, T1 writes and commits, THEN T2 writes and attempts commit.
    {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();
        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();

        ssi.record_row_read(t1, doc_a).unwrap();
        ssi.record_row_read(t1, doc_b).unwrap();
        ssi.record_row_read(t2, doc_a).unwrap();
        ssi.record_row_read(t2, doc_b).unwrap();

        ssi.record_write(t1, doc_a).unwrap();
        assert_eq!(ssi.commit_txn(t1).unwrap(), ResolveVerdict::CommitAt(1));

        ssi.record_write(t2, doc_b).unwrap();
        assert_eq!(
            ssi.commit_txn(t2).unwrap(),
            ResolveVerdict::AbortSerialization
        );
    }
}

#[test]
fn s2_4_1_write_skew_caught_in_raw_batch_validator_point_and_range() {
    let doc_a = bkey(1, 101);
    let doc_b = bkey(1, 102);

    // Point-read write skew: exactly 1 commits, 1 aborts with AbortSerialization.
    let mut validator = RawBatchValidator::new(RawBatchConfig::new(64, 1024).unwrap()).unwrap();
    let reads = [doc_a, doc_b];
    let w1 = [doc_a];
    let w2 = [doc_b];
    let batch = [
        BatchTxn {
            txn_id: 1,
            snap_ts: 0,
            read_keys: &reads,
            read_ranges: &[],
            write_keys: &w1,
        },
        BatchTxn {
            txn_id: 2,
            snap_ts: 0,
            read_keys: &reads,
            read_ranges: &[],
            write_keys: &w2,
        },
    ];
    let mut verdicts = Vec::new();
    let stats = validator.validate_wave(&batch, &mut verdicts).unwrap();
    assert_eq!(verdicts.len(), 2);
    assert_eq!(stats.submitted, 2);
    assert_eq!(stats.committed_normal + stats.committed_reordered, 1);
    assert_eq!(stats.aborted, 1);
    assert_eq!(verdicts[0], ResolveVerdict::CommitAt(1));
    assert_eq!(verdicts[1], ResolveVerdict::AbortSerialization);

    // Phantom range-scan write skew: both scan [100, 200] and insert disjoint keys 110 and 120.
    let mut validator_range =
        RawBatchValidator::new(RawBatchConfig::new(64, 1024).unwrap()).unwrap();
    let span = [BatchRange {
        tree: 1,
        lo: 100,
        hi: 200,
    }];
    let rw1 = [bkey(1, 110)];
    let rw2 = [bkey(1, 120)];
    let range_batch = [
        BatchTxn {
            txn_id: 10,
            snap_ts: 0,
            read_keys: &[],
            read_ranges: &span,
            write_keys: &rw1,
        },
        BatchTxn {
            txn_id: 11,
            snap_ts: 0,
            read_keys: &[],
            read_ranges: &span,
            write_keys: &rw2,
        },
    ];
    let range_stats = validator_range
        .validate_wave(&range_batch, &mut verdicts)
        .unwrap();
    assert_eq!(
        range_stats.committed_normal + range_stats.committed_reordered,
        1
    );
    assert_eq!(range_stats.aborted, 1);
    assert_eq!(verdicts[0], ResolveVerdict::CommitAt(1));
    assert_eq!(verdicts[1], ResolveVerdict::AbortSerialization);
}

#[test]
fn s2_4_2_benign_single_antidependency_commits_in_both_modes() {
    let key_a = row(1, 10, 1);
    let key_b = row(1, 10, 2);

    // PostgresSsi: T1 reads A, T2 writes A and commits, T1 writes disjoint B and commits -> BOTH commit!
    {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();
        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();

        ssi.record_row_read(t1, key_a).unwrap();
        ssi.record_write(t2, key_a).unwrap();
        let v2 = ssi.commit_txn(t2).unwrap();
        assert_eq!(v2, ResolveVerdict::CommitAt(1));

        // T1 now has an out_conflict to T2, and T2 has an in_conflict from T1.
        let t1_info = ssi.txn_info(t1).unwrap();
        let t2_info = ssi.txn_info(t2).unwrap();
        assert!(t1_info.out_conflict);
        assert!(!t1_info.in_conflict);
        assert!(t2_info.in_conflict);
        assert!(!t2_info.out_conflict);

        ssi.record_write(t1, key_b).unwrap();
        let v1 = ssi.commit_txn(t1).unwrap();
        assert_eq!(v1, ResolveVerdict::CommitAt(2));
    }

    // RawBatchValidator (T2 first, then T1): T1 has RAW overlap on A with T2, NO WAW, NO WAR ->
    // T1 MUST commit via CommitReorderedBefore with ts(T1) < ts(T2)!
    {
        let mut validator = RawBatchValidator::new(RawBatchConfig::new(64, 1024).unwrap()).unwrap();
        let t2_w = [bkey(1, 1)];
        let t1_r = [bkey(1, 1)];
        let t1_w = [bkey(1, 2)];
        let batch = [
            BatchTxn {
                txn_id: 2,
                snap_ts: 0,
                read_keys: &[],
                read_ranges: &[],
                write_keys: &t2_w,
            },
            BatchTxn {
                txn_id: 1,
                snap_ts: 0,
                read_keys: &t1_r,
                read_ranges: &[],
                write_keys: &t1_w,
            },
        ];
        let mut verdicts = Vec::new();
        let stats = validator.validate_wave(&batch, &mut verdicts).unwrap();
        assert_eq!(stats.aborted, 0);
        assert_eq!(stats.committed_normal, 1);
        assert_eq!(stats.committed_reordered, 1);
        assert_eq!(verdicts[1], ResolveVerdict::CommitReorderedBefore(1));
        assert_eq!(verdicts[0], ResolveVerdict::CommitAt(2));
        assert!(
            verdicts[1].commit_ts().unwrap() < verdicts[0].commit_ts().unwrap(),
            "reordered T1 must serialize strictly before conflicting writer T2"
        );
    }

    // RawBatchValidator (T1 first, then T2): WAR edge T1 -> T2 matches nominal order -> both CommitAt!
    {
        let mut validator = RawBatchValidator::new(RawBatchConfig::new(64, 1024).unwrap()).unwrap();
        let t1_r = [bkey(1, 1)];
        let t1_w = [bkey(1, 2)];
        let t2_w = [bkey(1, 1)];
        let batch = [
            BatchTxn {
                txn_id: 1,
                snap_ts: 0,
                read_keys: &t1_r,
                read_ranges: &[],
                write_keys: &t1_w,
            },
            BatchTxn {
                txn_id: 2,
                snap_ts: 0,
                read_keys: &[],
                read_ranges: &[],
                write_keys: &t2_w,
            },
        ];
        let mut verdicts = Vec::new();
        let stats = validator.validate_wave(&batch, &mut verdicts).unwrap();
        assert_eq!(stats.aborted, 0);
        assert_eq!(verdicts[0], ResolveVerdict::CommitAt(1));
        assert_eq!(verdicts[1], ResolveVerdict::CommitAt(2));
    }
}

#[test]
fn s2_4_3_three_txn_read_only_anomaly_and_safe_snapshot_variants() {
    let x = row(1, 1, 10);
    let y = row(1, 1, 20);

    // Case 1 (PG read-only-anomaly.spec):
    // T1 (snap 0): reads Y, writes Y, commits (seq 1).
    // T2 (snap 0): reads X, reads Y (T2 -rw-> T1), writes X.
    // T3 (READ ONLY, snap 1): sees T1's Y, reads X (T3 -rw-> T2), commits (seq 2).
    // T2 tries to commit -> MUST get AbortSerialization (T1 & T3 committed, T2 aborted)!
    {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();

        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();

        ssi.record_row_read(t1, y).unwrap();
        ssi.record_write(t1, y).unwrap();
        assert_eq!(ssi.commit_txn(t1).unwrap(), ResolveVerdict::CommitAt(1));

        ssi.record_row_read(t2, x).unwrap();
        ssi.record_row_read(t2, y).unwrap();
        ssi.record_write(t2, x).unwrap();

        let t3 = ssi.begin_txn(3, 1, true, false).unwrap();
        let t3_info = ssi.txn_info(t3).unwrap();
        assert!(t3_info.read_only);
        assert!(!t3_info.ro_safe, "T2 is an active concurrent rw-txn");

        ssi.record_row_read(t3, x).unwrap();
        ssi.record_row_read(t3, y).unwrap();
        assert_eq!(ssi.commit_txn(t3).unwrap(), ResolveVerdict::CommitAt(2));

        // T2 is pivot in T3 -rw-> T2 -rw-> T1 (T1 committed first at 1 <= T3.snap 1).
        assert_eq!(
            ssi.commit_txn(t2).unwrap(),
            ResolveVerdict::AbortSerialization
        );
    }

    // Case 2 (PG read-only-anomaly-2.spec + reclamation survival):
    // T1 commits (seq 1). T2 reads Y, writes X, and commits (seq 2) while T3 (RO, snap 1) is open
    // but hasn't read X yet. Now oldest_active_snap == 1, so T1 IS RECLAIMED!
    // Then T3 reads X (T3 -rw-> T2) and attempts to commit -> T3 MUST get AbortSerialization!
    {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();

        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();

        ssi.record_row_read(t1, y).unwrap();
        ssi.record_write(t1, y).unwrap();
        assert_eq!(ssi.commit_txn(t1).unwrap(), ResolveVerdict::CommitAt(1));

        let t3 = ssi.begin_txn(3, 1, true, false).unwrap();

        ssi.record_row_read(t2, x).unwrap();
        ssi.record_row_read(t2, y).unwrap();
        ssi.record_write(t2, x).unwrap();
        assert_eq!(ssi.commit_txn(t2).unwrap(), ResolveVerdict::CommitAt(2));

        // Reclaim T1 (commit_seq 1 <= oldest_active_snap 1) while T3 is still open at snap 1!
        let reclaimed = ssi.reclaim(1);
        assert_eq!(reclaimed, 1, "T1 must reclaim once oldest_active_snap == 1");
        assert!(
            matches!(ssi.txn_info(t1), Err(LimboError::InvalidArgument(_))),
            "reclaimed handle T1 must be rejected via generation check"
        );

        // Now T3 reads X and tries to commit: T2 still remembers its out_conflict at seq 1!
        ssi.record_row_read(t3, x).unwrap();
        ssi.record_row_read(t3, y).unwrap();
        assert_eq!(
            ssi.commit_txn(t3).unwrap(),
            ResolveVerdict::AbortSerialization
        );
    }

    // Case 3 (PG read-only-anomaly-3.spec — READ ONLY DEFERRABLE safe snapshot):
    // T3 starts DEFERRABLE at snap 1 while T2 is active -> Pending { blockers: 1 }.
    // When T2 commits with out_conflict <= 1 -> T3 transitions to UnsafeRetrySnapshot!
    // T3 retries on fresh snap 2 with 0 active rw-txns -> Safe immediately, 0 predicate locks, commits!
    {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();

        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();
        ssi.record_write(t1, y).unwrap();
        assert_eq!(ssi.commit_txn(t1).unwrap(), ResolveVerdict::CommitAt(1));

        let t3 = ssi.begin_txn(3, 1, true, true).unwrap();
        let t3_info = ssi.txn_info(t3).unwrap();
        assert!(t3_info.read_only && t3_info.deferrable);
        assert_eq!(
            ssi.deferrable_status(t3).unwrap(),
            DeferrableStatus::Pending { blockers: 1 }
        );

        ssi.record_row_read(t2, y).unwrap();
        ssi.record_write(t2, x).unwrap();
        assert_eq!(ssi.commit_txn(t2).unwrap(), ResolveVerdict::CommitAt(2));

        assert_eq!(
            ssi.deferrable_status(t3).unwrap(),
            DeferrableStatus::UnsafeRetrySnapshot
        );
        ssi.abort_txn(t3).unwrap();

        // Retry on snap 2 with no concurrent rw-txns -> immediately Safe & 0 SIREAD bytes!
        let t3_retry = ssi.begin_txn(4, 2, true, true).unwrap();
        assert_eq!(
            ssi.deferrable_status(t3_retry).unwrap(),
            DeferrableStatus::Safe
        );
        assert!(ssi.txn_info(t3_retry).unwrap().ro_safe);
        let used_before = ssi.siread_stats().used_bytes;
        ssi.record_row_read(t3_retry, x).unwrap();
        ssi.record_row_read(t3_retry, y).unwrap();
        assert_eq!(
            ssi.siread_stats().used_bytes,
            used_before,
            "safe read-only transaction acquires 0 SIREAD bytes"
        );
        assert_eq!(
            ssi.commit_txn(t3_retry).unwrap(),
            ResolveVerdict::CommitAt(3)
        );
    }

    // Case 4 (Ports & Grittner §3.3 benign RO optimization):
    // T3 (RO) begins at snap 0 (BEFORE T1 commits at seq 1!).
    // Serial order T3 < T2 < T1 is strictly valid -> ALL THREE must commit!
    {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();

        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();
        let t3 = ssi.begin_txn(3, 0, true, false).unwrap();

        ssi.record_write(t1, y).unwrap();
        assert_eq!(ssi.commit_txn(t1).unwrap(), ResolveVerdict::CommitAt(1));

        ssi.record_row_read(t2, y).unwrap();
        ssi.record_write(t2, x).unwrap();
        assert_eq!(ssi.commit_txn(t2).unwrap(), ResolveVerdict::CommitAt(2));

        ssi.record_row_read(t3, x).unwrap();
        ssi.record_row_read(t3, y).unwrap();
        assert_eq!(ssi.commit_txn(t3).unwrap(), ResolveVerdict::CommitAt(3));
    }
}

#[test]
fn s2_4_4_fanout_and_budget_driven_predicate_escalation_preserves_zero_anomalies() {
    let entry_bytes = SiReadTable::lock_entry_bytes();
    assert!(entry_bytes > 0);

    // Part A: Per-page fanout (Row -> LeafPage) and per-relation fanout (LeafPage -> Relation).
    {
        let cfg = SsiConfig::new(entry_bytes * 100, 2, 2, 16, 64 * 1024).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();
        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();

        // 2 rows on leaf 10 -> stays at Row granularity.
        ssi.record_row_read(t1, row(7, 10, 1)).unwrap();
        ssi.record_row_read(t1, row(7, 10, 2)).unwrap();
        let st = ssi.siread_stats();
        assert_eq!(st.row_locks, 2);
        assert_eq!(st.leaf_locks, 0);
        assert_eq!(st.relation_locks, 0);

        // 3rd row on leaf 10 exceeds max_rows_per_leaf (2) -> promotes to LeafPage(7, 10)!
        ssi.record_row_read(t1, row(7, 10, 3)).unwrap();
        let st = ssi.siread_stats();
        assert_eq!(st.row_locks, 0);
        assert_eq!(st.leaf_locks, 1);
        assert_eq!(st.escalations_row_to_leaf, 1);
        assert!(ssi
            .txn_holds_granularity(
                t1,
                PredicateGranularity::LeafPage {
                    tree: 7,
                    page_id: 10
                }
            )
            .unwrap());
        // Conservative coverage: another row on the SAME leaf 10 is already covered with 0 new bytes!
        assert!(ssi.txn_covers_row(t1, row(7, 10, 999)).unwrap());
        let bytes_before = ssi.siread_stats().used_bytes;
        ssi.record_row_read(t1, row(7, 10, 999)).unwrap();
        assert_eq!(ssi.siread_stats().used_bytes, bytes_before);

        // Add leaf 11 (2 leaves total), then leaf 12 (exceeds max_leaves_per_relation = 2) -> Relation(7)!
        ssi.record_leaf_read(t1, 7, 11).unwrap();
        assert_eq!(ssi.siread_stats().leaf_locks, 2);
        ssi.record_leaf_read(t1, 7, 12).unwrap();
        let st = ssi.siread_stats();
        assert_eq!(st.leaf_locks, 0);
        assert_eq!(st.relation_locks, 1);
        assert_eq!(st.escalations_leaf_to_relation, 1);
        assert!(ssi
            .txn_holds_granularity(t1, PredicateGranularity::Relation { tree: 7 })
            .unwrap());
        // Conservative coverage: ANY row on ANY leaf of tree 7 is covered!
        assert!(ssi.txn_covers_row(t1, row(7, 9999, 12345)).unwrap());
    }

    // Part B: Tight SiReadTable byte budget (only 4 lock entries!) under heavy multi-page reads
    // + concurrent write skew -> escalates deterministically, NEVER exceeds budget, NEVER misses skew!
    {
        let tight_budget = entry_bytes * 4;
        // High fanouts so escalation is driven purely by the tight byte budget!
        let cfg = SsiConfig::new(tight_budget, 64, 64, 16, 64 * 1024).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();

        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();

        // T1 reads 40 keys across 8 leaves in tree 1, including doc A (page 1, key 1) and doc B (page 2, key 2).
        for p in 1..=8u64 {
            for k in 1..=5u64 {
                ssi.record_row_read(t1, row(1, p, p * 100 + k)).unwrap();
                let st = ssi.siread_stats();
                assert!(
                    st.used_bytes <= tight_budget,
                    "SiReadTable overshot byte budget: {} > {}",
                    st.used_bytes,
                    tight_budget
                );
            }
        }
        // T2 reads 40 keys across 8 leaves in tree 1 as well.
        for p in 1..=8u64 {
            for k in 1..=5u64 {
                ssi.record_row_read(t2, row(1, p, p * 100 + k)).unwrap();
                let st = ssi.siread_stats();
                assert!(
                    st.used_bytes <= tight_budget,
                    "SiReadTable overshot byte budget: {} > {}",
                    st.used_bytes,
                    tight_budget
                );
            }
        }

        let st = ssi.siread_stats();
        assert!(
            st.escalations_row_to_leaf
                + st.escalations_leaf_to_relation
                + st.escalations_row_to_relation
                > 0,
            "tight byte budget must have triggered escalation"
        );
        assert!(
            st.relation_locks >= 2,
            "both transactions should have escalated to Relation locks under 4-entry budget"
        );
        assert!(ssi.txn_covers_row(t1, row(1, 1, 101)).unwrap());
        assert!(ssi.txn_covers_row(t1, row(1, 2, 202)).unwrap());
        assert!(ssi.txn_covers_row(t2, row(1, 1, 101)).unwrap());
        assert!(ssi.txn_covers_row(t2, row(1, 2, 202)).unwrap());

        // Classic write skew on (page 1, key 101) vs (page 2, key 202) MUST still be caught!
        ssi.record_write(t1, row(1, 1, 101)).unwrap();
        ssi.record_write(t2, row(1, 2, 202)).unwrap();
        assert_eq!(ssi.commit_txn(t1).unwrap(), ResolveVerdict::CommitAt(1));
        assert_eq!(
            ssi.commit_txn(t2).unwrap(),
            ResolveVerdict::AbortSerialization
        );
    }

    // Part C: CreditLease-driven budget escalation + exact zero-leak byte release on reclaim/abort
    // + typed LimboError::MemoryBudget when even 1 Relation lock per distinct tree cannot fit.
    {
        let lease_limit = entry_bytes * 2;
        let budget = HierarchicalBudget::new(lease_limit, 4);
        let mut lease = budget.acquire_lease().unwrap();

        let cfg = SsiConfig::new(entry_bytes * 100, 64, 64, 16, 64 * 1024).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();
        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();

        // Read 10 rows across 5 leaves of tree 1: CreditLease only has room for 2 entries,
        // so escalation must collapse tree 1 down to 1 Relation lock and stay <= lease_limit!
        for p in 1..=5u64 {
            ssi.record_row_read_with_lease(t1, row(1, p, p * 10 + 1), &mut lease)
                .unwrap();
            ssi.record_row_read_with_lease(t1, row(1, p, p * 10 + 2), &mut lease)
                .unwrap();
            assert!(budget.global_used() <= lease_limit);
        }
        assert!(ssi
            .txn_holds_granularity(t1, PredicateGranularity::Relation { tree: 1 })
            .unwrap());

        // Tree 2 takes the 2nd and last slot in lease_limit.
        ssi.record_row_read_with_lease(t1, row(2, 1, 1), &mut lease)
            .unwrap();
        assert_eq!(ssi.lease_charged_bytes(), entry_bytes * 2);

        // Tree 3 cannot fit even after collapsing every (txn, tree) to 1 lock -> typed MemoryBudget!
        let err = ssi.record_row_read_with_lease(t1, row(3, 1, 1), &mut lease);
        assert!(
            matches!(err, Err(LimboError::MemoryBudget(_))),
            "expected typed MemoryBudget refusal when distinct trees exceed budget, got {err:?}"
        );
        // Existing locks on trees 1 and 2 must remain completely intact (never dropped!).
        assert!(ssi.txn_covers_row(t1, row(1, 1, 11)).unwrap());
        assert!(ssi.txn_covers_row(t1, row(2, 1, 1)).unwrap());

        // Commit and reclaim with lease -> 100% of charged bytes returned!
        assert_eq!(
            ssi.commit_txn_with_lease(t1, &mut lease).unwrap(),
            ResolveVerdict::CommitAt(1)
        );
        assert_eq!(ssi.reclaim_with_lease(1, &mut lease), 1);
        assert_eq!(ssi.lease_charged_bytes(), 0);
        assert_eq!(ssi.siread_stats().used_bytes, 0);
        drop(lease);
        assert_eq!(budget.global_used(), 0);
    }
}

#[test]
fn s2_4_5_elle_oracle_non_vacuity_catches_snapshot_isolation_g2() {
    // Non-vacuity mutant: an unvalidated Snapshot Isolation write-skew history MUST be caught
    // with Anomaly::G2 and StateMismatch by our independent Elle oracle!
    let committed = vec![
        ObservedTxn {
            txn_id: 1,
            commit_ts: 1,
            reads: vec![(10, None), (20, None)],
            writes: vec![(10, 1)],
        },
        ObservedTxn {
            txn_id: 2,
            commit_ts: 2,
            reads: vec![(10, None), (20, None)],
            writes: vec![(20, 2)],
        },
    ];
    let mut orders = BTreeMap::new();
    orders.insert(10, vec![1]);
    orders.insert(20, vec![2]);
    let anomalies = check_elle_strict_serializable(&committed, &orders);
    assert!(
        anomalies.contains(&ElleAnomaly::G2),
        "non-vacuity check failed: Elle oracle missed G2 write skew: {anomalies:?}"
    );
}

#[test]
fn s2_4_5_randomized_elle_500_batches_zero_cycles_and_abort_reduction() {
    let mut rng = ChaCha8Rng::seed_from_u64(0x2450_5512_A21A_0500);

    // Part A: 500 seeded concurrent micro-batches with high write-skew contention
    // (small keyspace of 6 keys, 8-16 txns/batch, mixed RMW / write-skew / read-heavy / range).
    // Verify 0 Elle anomalies (G0, G1c, GSingle, G2, StateMismatch) across ALL 500 batches!
    let mut total_txns_a = 0usize;
    let mut total_committed_a = 0usize;
    let mut total_reordered_a = 0usize;

    let mut validator = RawBatchValidator::new(RawBatchConfig::new(64, 4096).unwrap()).unwrap();
    let mut db_latest_writer: BTreeMap<u64, u64> = BTreeMap::new();
    let mut version_orders: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let mut all_committed: Vec<ObservedTxn> = Vec::new();
    let mut next_txn_id = 1u64;
    let mut verdicts = Vec::new();

    for wave in 0..500usize {
        let wave_snap = validator.current_ts();
        let batch_len = rng.random_range(6..=14usize);

        let mut read_vecs: Vec<Vec<BatchKey>> = Vec::with_capacity(batch_len);
        let mut range_vecs: Vec<Vec<BatchRange>> = Vec::with_capacity(batch_len);
        let mut write_vecs: Vec<Vec<BatchKey>> = Vec::with_capacity(batch_len);
        let mut obs_reads: Vec<Vec<(u64, Option<u64>)>> = Vec::with_capacity(batch_len);
        let mut txn_ids: Vec<u64> = Vec::with_capacity(batch_len);

        for _ in 0..batch_len {
            let tid = next_txn_id;
            next_txn_id += 1;
            txn_ids.push(tid);

            let num_reads = rng.random_range(1..=4usize);
            let num_writes = rng.random_range(0..=2usize);

            let mut rk = Vec::with_capacity(num_reads);
            let mut or = Vec::with_capacity(num_reads);
            for _ in 0..num_reads {
                let k = rng.random_range(0..8u64);
                rk.push(bkey(1, k));
                or.push((k, db_latest_writer.get(&k).copied()));
            }
            let mut rr = Vec::new();
            if wave % 5 == 0 && rng.random_bool(0.25) {
                let lo = rng.random_range(0..6u64);
                let hi = lo + 2;
                rr.push(BatchRange { tree: 1, lo, hi });
                for k in lo..=hi {
                    or.push((k, db_latest_writer.get(&k).copied()));
                }
            }
            let mut wk = Vec::with_capacity(num_writes);
            for _ in 0..num_writes {
                let k = rng.random_range(0..8u64);
                wk.push(bkey(1, k));
            }
            read_vecs.push(rk);
            range_vecs.push(rr);
            write_vecs.push(wk);
            obs_reads.push(or);
        }

        let batch: Vec<BatchTxn<'_>> = (0..batch_len)
            .map(|i| BatchTxn {
                txn_id: txn_ids[i],
                snap_ts: wave_snap,
                read_keys: &read_vecs[i],
                read_ranges: &range_vecs[i],
                write_keys: &write_vecs[i],
            })
            .collect();

        let stats = validator.validate_wave(&batch, &mut verdicts).unwrap();
        assert_eq!(verdicts.len(), batch_len);
        total_txns_a += batch_len;
        total_committed_a += stats.committed_normal + stats.committed_reordered;
        total_reordered_a += stats.committed_reordered;

        // Apply committed transactions in their exact returned topological timestamp order!
        let mut wave_commits: Vec<(u64, usize)> = verdicts
            .iter()
            .enumerate()
            .filter_map(|(i, v)| v.commit_ts().map(|ts| (ts, i)))
            .collect();
        wave_commits.sort_by_key(|&(ts, _)| ts);

        // Verify strictly unique, strictly increasing timestamps within wave!
        for pair in wave_commits.windows(2) {
            assert!(
                pair[0].0 < pair[1].0,
                "wave {wave}: duplicate or non-monotonic commit ts"
            );
        }

        for (ts, idx) in wave_commits {
            let tid = txn_ids[idx];
            // Deduplicate write keys per txn for version order (a txn writes each key once logically).
            let mut uniq_writes: BTreeSet<u64> = BTreeSet::new();
            let mut writes_vec = Vec::new();
            for wk in &write_vecs[idx] {
                if uniq_writes.insert(wk.key_hash) {
                    writes_vec.push((wk.key_hash, tid));
                    db_latest_writer.insert(wk.key_hash, tid);
                    version_orders.entry(wk.key_hash).or_default().push(tid);
                }
            }
            all_committed.push(ObservedTxn {
                txn_id: tid,
                commit_ts: ts,
                reads: obs_reads[idx].clone(),
                writes: writes_vec,
            });
        }

        // Check every 50 waves + final full 500-wave history so any violation pinpoints its exact wave!
        if (wave + 1) % 50 == 0 {
            let anomalies = check_elle_strict_serializable(&all_committed, &version_orders);
            assert!(
                anomalies.is_empty(),
                "Elle anomalies detected at wave {}: {:?}",
                wave + 1,
                anomalies
            );
            validator.prune_history(validator.current_ts());
        }
    }

    assert!(total_txns_a >= 3000);
    assert!(total_committed_a > 0);
    assert!(
        total_reordered_a > 0,
        "reordering path must actually fire across 500 randomized batches"
    );

    // Part B: 50/50 read-heavy / hot-writer mix over 500 concurrent batches ->
    // Measure abort reduction vs independent strict forward OCC oracle (bar: >= 40% reduction!)
    // AND verify 0 Elle anomalies on this mix too!
    let mut rng_mix = ChaCha8Rng::seed_from_u64(0x5050_BEEF_CAFE_0500);
    let mut mix_validator = RawBatchValidator::new(RawBatchConfig::new(64, 4096).unwrap()).unwrap();
    let mut raw_aborts_total = 0usize;
    let mut occ_aborts_total = 0usize;
    let mut mix_reordered_total = 0usize;
    let mut mix_db_writer: BTreeMap<u64, u64> = BTreeMap::new();
    let mut mix_orders: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let mut mix_committed: Vec<ObservedTxn> = Vec::new();
    let mut mix_tid = 1u64;

    for wave in 0..500usize {
        let wave_snap = mix_validator.current_ts();
        let batch_len = 24usize;
        let mut read_vecs: Vec<Vec<BatchKey>> = Vec::with_capacity(batch_len);
        let mut write_vecs: Vec<Vec<BatchKey>> = Vec::with_capacity(batch_len);
        let mut obs_reads: Vec<Vec<(u64, Option<u64>)>> = Vec::with_capacity(batch_len);
        let mut tids: Vec<u64> = Vec::with_capacity(batch_len);

        // 50% hot-key writers (updating one of 8 hot keys 0..8),
        // 50% read-heavy transactions (reading 4 hot keys from 0..8 and writing a disjoint cold key!).
        // Shuffled deterministically per batch!
        let mut roles: Vec<bool> = (0..batch_len).map(|i| i < batch_len / 2).collect();
        for i in (1..batch_len).rev() {
            let j = rng_mix.random_range(0..=i);
            roles.swap(i, j);
        }

        for (slot, &is_hot_writer) in roles.iter().enumerate() {
            let tid = mix_tid;
            mix_tid += 1;
            tids.push(tid);

            if is_hot_writer {
                // Hot writer updates one of 8 hot keys (reads nothing or same key, writes hot key).
                let hot_k = rng_mix.random_range(0..8u64);
                read_vecs.push(vec![]);
                obs_reads.push(vec![]);
                write_vecs.push(vec![bkey(1, hot_k)]);
            } else {
                // Read-heavy txn reads 4 hot keys and writes 1 disjoint cold key unique to this txn.
                let mut rk = Vec::with_capacity(4);
                let mut or = Vec::with_capacity(4);
                for _ in 0..4 {
                    let hot_k = rng_mix.random_range(0..8u64);
                    rk.push(bkey(1, hot_k));
                    or.push((hot_k, mix_db_writer.get(&hot_k).copied()));
                }
                let cold_k = 10_000 + (wave as u64) * 100 + (slot as u64);
                read_vecs.push(rk);
                obs_reads.push(or);
                write_vecs.push(vec![bkey(1, cold_k)]);
            }
        }

        let batch: Vec<BatchTxn<'_>> = (0..batch_len)
            .map(|i| BatchTxn {
                txn_id: tids[i],
                snap_ts: wave_snap,
                read_keys: &read_vecs[i],
                read_ranges: &[],
                write_keys: &write_vecs[i],
            })
            .collect();

        occ_aborts_total += strict_forward_occ_aborts(&batch);
        let stats = mix_validator.validate_wave(&batch, &mut verdicts).unwrap();
        raw_aborts_total += stats.aborted;
        mix_reordered_total += stats.committed_reordered;

        let mut wave_commits: Vec<(u64, usize)> = verdicts
            .iter()
            .enumerate()
            .filter_map(|(i, v)| v.commit_ts().map(|ts| (ts, i)))
            .collect();
        wave_commits.sort_by_key(|&(ts, _)| ts);
        for (ts, idx) in wave_commits {
            let tid = tids[idx];
            let mut writes_vec = Vec::new();
            for wk in &write_vecs[idx] {
                writes_vec.push((wk.key_hash, tid));
                mix_db_writer.insert(wk.key_hash, tid);
                mix_orders.entry(wk.key_hash).or_default().push(tid);
            }
            mix_committed.push(ObservedTxn {
                txn_id: tid,
                commit_ts: ts,
                reads: obs_reads[idx].clone(),
                writes: writes_vec,
            });
        }
        mix_validator.prune_history(mix_validator.current_ts());
    }

    let mix_anomalies = check_elle_strict_serializable(&mix_committed, &mix_orders);
    assert!(
        mix_anomalies.is_empty(),
        "50/50 mix produced Elle anomalies: {mix_anomalies:?}"
    );
    assert!(
        occ_aborts_total > 0,
        "OCC baseline must have nonzero aborts"
    );
    assert!(
        mix_reordered_total > 0,
        "RAW reordering must commit reordered transactions"
    );
    // Abort reduction: (occ - raw) / occ >= 0.40  <=>  (occ - raw) * 100 >= occ * 40
    assert!(
        raw_aborts_total < occ_aborts_total,
        "RAW aborts ({raw_aborts_total}) must be strictly less than OCC ({occ_aborts_total})"
    );
    let saved = occ_aborts_total - raw_aborts_total;
    assert!(
        saved * 100 >= occ_aborts_total * 40,
        "expected >= 40% abort reduction vs strict OCC, got raw={raw_aborts_total}, occ={occ_aborts_total} (saved={saved}/{occ_aborts_total})"
    );
}

#[test]
fn postgres_ssi_randomized_elle_zero_anomalies_normal_and_tight_budget() {
    for (seed, tight) in [(0x5510_1111_u64, false), (0x5510_2222_u64, true)] {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let entry = SiReadTable::lock_entry_bytes();
        let cfg = if tight {
            SsiConfig::new(entry * 8, 2, 2, 32, 128 * 1024).unwrap()
        } else {
            SsiConfig::pg_default(256 * 1024, 32).unwrap()
        };
        let mut ssi = PostgresSsi::new(cfg).unwrap();

        let mut db_versions: BTreeMap<u64, Vec<(u64, u64)>> = BTreeMap::new();
        let mut version_orders: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
        let mut committed_log: Vec<ObservedTxn> = Vec::new();
        let mut next_tid = 1u64;

        // Run 120 overlapping waves of 6 concurrent transactions with random interleaved ops & commit order.
        for _round in 0..120usize {
            let group_size = 6usize;
            let mut active = Vec::with_capacity(group_size);
            for _ in 0..group_size {
                let tid = next_tid;
                next_tid += 1;
                let snap = ssi.current_commit_seq();
                let ro = rng.random_bool(0.25);
                let h = ssi.begin_txn(tid, snap, ro, false).unwrap();
                active.push((
                    tid,
                    snap,
                    ro,
                    h,
                    Vec::<(u64, Option<u64>)>::new(),
                    Vec::<u64>::new(),
                ));
            }

            // Interleave 24 random reads/writes across the 6 open transactions.
            for _step in 0..24usize {
                let pick = rng.random_range(0..active.len());
                let (_tid, snap, ro, h, ref mut reads, ref mut writes) = active[pick];
                let key = rng.random_range(0..6u64);
                let target = row(1, key / 2, key);
                if ro || rng.random_bool(0.6) {
                    if ssi.record_row_read(h, target).is_ok() {
                        // Read latest committed version with commit_seq <= snap (unless already written by self).
                        if !writes.contains(&key) {
                            let seen = db_versions.get(&key).and_then(|hist| {
                                hist.iter()
                                    .rev()
                                    .find(|&&(cseq, _)| cseq <= snap)
                                    .map(|&(_, wtid)| wtid)
                            });
                            reads.push((key, seen));
                        }
                    }
                } else {
                    ssi.record_write(h, target).unwrap();
                    if !writes.contains(&key) {
                        writes.push(key);
                    }
                }
            }

            // Shuffle commit order.
            for i in (1..active.len()).rev() {
                let j = rng.random_range(0..=i);
                active.swap(i, j);
            }

            for (tid, _snap, _ro, h, reads, writes) in active {
                if let ResolveVerdict::CommitAt(cseq) = ssi.commit_txn(h).unwrap() {
                    let mut w_obs = Vec::with_capacity(writes.len());
                    for k in writes {
                        db_versions.entry(k).or_default().push((cseq, tid));
                        version_orders.entry(k).or_default().push(tid);
                        w_obs.push((k, tid));
                    }
                    committed_log.push(ObservedTxn {
                        txn_id: tid,
                        commit_ts: cseq,
                        reads,
                        writes: w_obs,
                    });
                }
            }

            // All transactions in this round finished -> reclaim everything cleanly!
            let seq = ssi.current_commit_seq();
            ssi.reclaim(seq);
            assert_eq!(ssi.tracked_count(), 0);
            assert_eq!(ssi.siread_stats().used_bytes, 0);
        }

        // Verify 0 Elle DSG cycles (G0, G1c, GSingle, G2) under PostgresSsi!
        // Note: SSI serial order can differ from commit_ts order (that's the point of SSI —
        // T1 reading A before T2 writes A commits after T2, serializing T1 < T2!), so check
        // DSG acyclicity (G0, G1c, GSingle, G2) directly!
        let mut anomalies = check_elle_strict_serializable(&committed_log, &version_orders);
        anomalies.remove(&ElleAnomaly::StateMismatch);
        assert!(
            anomalies.is_empty(),
            "PostgresSsi (tight={tight}) produced Elle cycle anomalies: {anomalies:?}"
        );
        assert!(committed_log.len() > 100);
    }
}

#[test]
fn three_way_write_skew_cycle_caught_in_both_engines() {
    let a = row(1, 1, 1);
    let b = row(1, 1, 2);
    let c = row(1, 1, 3);

    // Test all 6 commit orders of T1(r A, w B), T2(r B, w C), T3(r C, w A) in PostgresSsi!
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    for order in orders {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();
        let hs = [
            ssi.begin_txn(1, 0, false, false).unwrap(),
            ssi.begin_txn(2, 0, false, false).unwrap(),
            ssi.begin_txn(3, 0, false, false).unwrap(),
        ];
        ssi.record_row_read(hs[0], a).unwrap();
        ssi.record_row_read(hs[1], b).unwrap();
        ssi.record_row_read(hs[2], c).unwrap();
        ssi.record_write(hs[0], b).unwrap();
        ssi.record_write(hs[1], c).unwrap();
        ssi.record_write(hs[2], a).unwrap();

        let mut committed = 0usize;
        let mut aborted = 0usize;
        for idx in order {
            match ssi.commit_txn(hs[idx]).unwrap() {
                ResolveVerdict::CommitAt(_) => committed += 1,
                ResolveVerdict::AbortSerialization => aborted += 1,
                ResolveVerdict::CommitReorderedBefore(_) => {
                    panic!("PostgresSsi never returns CommitReorderedBefore")
                }
            }
        }
        assert_eq!(
            (committed, aborted),
            (2, 1),
            "3-way cycle order {order:?} must commit 2 and abort 1"
        );
    }

    // Same 3-way cycle in RawBatchValidator across all 6 batch permutations!
    let specs = [
        (1u64, [bkey(1, 1)], [bkey(1, 2)]),
        (2u64, [bkey(1, 2)], [bkey(1, 3)]),
        (3u64, [bkey(1, 3)], [bkey(1, 1)]),
    ];
    for perm in orders {
        let mut val = RawBatchValidator::new(RawBatchConfig::new(16, 256).unwrap()).unwrap();
        let batch: Vec<BatchTxn<'_>> = perm
            .iter()
            .map(|&i| BatchTxn {
                txn_id: specs[i].0,
                snap_ts: 0,
                read_keys: &specs[i].1,
                read_ranges: &[],
                write_keys: &specs[i].2,
            })
            .collect();
        let mut verdicts = Vec::new();
        let stats = val.validate_wave(&batch, &mut verdicts).unwrap();
        assert_eq!(
            (
                stats.committed_normal + stats.committed_reordered,
                stats.aborted
            ),
            (2, 1),
            "RawBatchValidator 3-cycle perm {perm:?} must commit 2 and abort 1"
        );
    }
}

#[test]
fn raw_batch_reverse_chain_assigns_exact_topological_timestamps() {
    // T0 writes A; T1 reads A, writes B; T2 reads B, writes C; T3 reads C, writes D.
    // Unique valid serial order is T3 < T2 < T1 < T0!
    let mut val = RawBatchValidator::new(RawBatchConfig::new(16, 256).unwrap()).unwrap();
    let ka = [bkey(1, 1)];
    let kb = [bkey(1, 2)];
    let kc = [bkey(1, 3)];
    let kd = [bkey(1, 4)];
    let batch = [
        BatchTxn {
            txn_id: 10,
            snap_ts: 0,
            read_keys: &[],
            read_ranges: &[],
            write_keys: &ka,
        },
        BatchTxn {
            txn_id: 11,
            snap_ts: 0,
            read_keys: &ka,
            read_ranges: &[],
            write_keys: &kb,
        },
        BatchTxn {
            txn_id: 12,
            snap_ts: 0,
            read_keys: &kb,
            read_ranges: &[],
            write_keys: &kc,
        },
        BatchTxn {
            txn_id: 13,
            snap_ts: 0,
            read_keys: &kc,
            read_ranges: &[],
            write_keys: &kd,
        },
    ];
    let mut verdicts = Vec::new();
    let stats = val.validate_wave(&batch, &mut verdicts).unwrap();
    assert_eq!(stats.aborted, 0);
    assert_eq!(stats.committed_reordered, 3);
    assert_eq!(stats.committed_normal, 1);

    assert_eq!(verdicts[3], ResolveVerdict::CommitReorderedBefore(1));
    assert_eq!(verdicts[2], ResolveVerdict::CommitReorderedBefore(2));
    assert_eq!(verdicts[1], ResolveVerdict::CommitReorderedBefore(3));
    assert_eq!(verdicts[0], ResolveVerdict::CommitAt(4));
}

#[test]
fn abort_cleanup_and_slot_reclamation_reuse_fixed_arena() {
    let cfg = SsiConfig::pg_default(64 * 1024, 4).unwrap();
    let mut ssi = PostgresSsi::new(cfg).unwrap();

    // T1 and T2 form a write skew, then T1 aborts -> T2 must now commit cleanly!
    let a = row(1, 1, 1);
    let b = row(1, 1, 2);
    let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
    let t2 = ssi.begin_txn(2, 0, false, false).unwrap();
    ssi.record_row_read(t1, a).unwrap();
    ssi.record_row_read(t1, b).unwrap();
    ssi.record_row_read(t2, a).unwrap();
    ssi.record_row_read(t2, b).unwrap();
    ssi.record_write(t1, a).unwrap();
    ssi.record_write(t2, b).unwrap();

    ssi.abort_txn(t1).unwrap();
    assert!(matches!(
        ssi.txn_info(t1),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(ssi.commit_txn(t2).unwrap(), ResolveVerdict::CommitAt(1));
    assert_eq!(ssi.reclaim(1), 1);
    assert_eq!(ssi.tracked_count(), 0);
    assert_eq!(ssi.siread_stats().used_bytes, 0);

    // Reuse the 4-slot arena across 50 sequential commit+reclaim cycles without hitting Busy!
    for i in 0..50u64 {
        let snap = ssi.current_commit_seq();
        let h = ssi.begin_txn(100 + i, snap, false, false).unwrap();
        ssi.record_row_read(h, row(1, 1, i)).unwrap();
        ssi.record_write(h, row(1, 1, i + 1)).unwrap();
        let v = ssi.commit_txn(h).unwrap();
        let cseq = v.commit_ts().expect("sequential txn must commit");
        assert_eq!(
            ssi.txn_info(h).unwrap().lifecycle,
            TxnLifecycle::Committed { commit_seq: cseq }
        );
        assert_eq!(ssi.reclaim(cseq), 1);
        assert_eq!(ssi.tracked_count(), 0);
        assert_eq!(ssi.siread_stats().used_bytes, 0);
    }
}

#[test]
fn typed_boundary_refusals_and_fail_closed_history_pruning() {
    // Zero config bounds must fail at the boundary with InvalidArgument.
    assert!(matches!(
        SsiConfig::new(1024, 0, 2, 4, 1024),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        SsiConfig::new(1024, 2, 0, 4, 1024),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        SsiConfig::new(1024, 2, 2, 0, 1024),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        RawBatchConfig::new(0, 16),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        RawBatchConfig::new(16, 0),
        Err(LimboError::InvalidArgument(_))
    ));

    // max_txns exhaustion returns typed Busy; write by read-only txn returns typed ReadOnly.
    let cfg = SsiConfig::pg_default(64 * 1024, 2).unwrap();
    let mut ssi = PostgresSsi::new(cfg).unwrap();
    let h1 = ssi.begin_txn(1, 0, true, false).unwrap();
    assert!(matches!(
        ssi.record_write(h1, row(1, 1, 1)),
        Err(LimboError::ReadOnly)
    ));
    let _h2 = ssi.begin_txn(2, 0, false, false).unwrap();
    assert!(matches!(
        ssi.begin_txn(3, 0, false, false),
        Err(LimboError::Busy)
    ));

    // RawBatchValidator: oversize wave returns typed InvalidArgument;
    // pruned history fails closed for stale writers (never silently drops a conflict!).
    let mut val = RawBatchValidator::new(RawBatchConfig::new(2, 2).unwrap()).unwrap();
    let k1 = [bkey(1, 1)];
    let k2 = [bkey(1, 2)];
    let k3 = [bkey(1, 3)];
    let oversize = [
        BatchTxn {
            txn_id: 1,
            snap_ts: 0,
            read_keys: &[],
            read_ranges: &[],
            write_keys: &k1,
        },
        BatchTxn {
            txn_id: 2,
            snap_ts: 0,
            read_keys: &[],
            read_ranges: &[],
            write_keys: &k2,
        },
        BatchTxn {
            txn_id: 3,
            snap_ts: 0,
            read_keys: &[],
            read_ranges: &[],
            write_keys: &k3,
        },
    ];
    let mut verdicts = Vec::new();
    assert!(matches!(
        val.validate_wave(&oversize, &mut verdicts),
        Err(LimboError::InvalidArgument(_))
    ));

    // Commit wave 1 (writes k1 at ts 1) and wave 2 (writes k2 at ts 2), then prune through ts 1.
    let w1 = [BatchTxn {
        txn_id: 1,
        snap_ts: 0,
        read_keys: &[],
        read_ranges: &[],
        write_keys: &k1,
    }];
    val.validate_wave(&w1, &mut verdicts).unwrap();
    assert_eq!(verdicts[0], ResolveVerdict::CommitAt(1));
    let w2 = [BatchTxn {
        txn_id: 2,
        snap_ts: 1,
        read_keys: &[],
        read_ranges: &[],
        write_keys: &k2,
    }];
    val.validate_wave(&w2, &mut verdicts).unwrap();
    assert_eq!(verdicts[0], ResolveVerdict::CommitAt(2));

    assert_eq!(val.prune_history(1), 1);
    assert_eq!(val.pruned_up_to(), 1);

    // A stale writer at snap_ts = 0 (< pruned_up_to = 1) must fail closed with AbortSerialization!
    let stale_writer = [BatchTxn {
        txn_id: 3,
        snap_ts: 0,
        read_keys: &k1,
        read_ranges: &[],
        write_keys: &k3,
    }];
    val.validate_wave(&stale_writer, &mut verdicts).unwrap();
    assert_eq!(verdicts[0], ResolveVerdict::AbortSerialization);
}

#[test]
fn delayed_ro_begin_leaf_and_relation_phantoms_and_mixed_snap_wave() {
    let x = row(1, 5, 10);
    let y = row(1, 5, 20);

    // 1. Delayed RO begin (snap 1) registered AFTER T2 already committed at seq 2 with out_conflict 1:
    //    must start Unsafe, detect T3 -> T2 -> T1, and return AbortSerialization (never falsely ro_safe!).
    {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();
        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();
        ssi.record_write(t1, y).unwrap();
        assert_eq!(ssi.commit_txn(t1).unwrap(), ResolveVerdict::CommitAt(1));
        ssi.record_row_read(t2, y).unwrap();
        ssi.record_write(t2, x).unwrap();
        assert_eq!(ssi.commit_txn(t2).unwrap(), ResolveVerdict::CommitAt(2));

        let t3 = ssi.begin_txn(3, 1, true, true).unwrap();
        assert_eq!(
            ssi.deferrable_status(t3).unwrap(),
            DeferrableStatus::UnsafeRetrySnapshot
        );
        assert!(!ssi.txn_info(t3).unwrap().ro_safe);
        ssi.record_row_read(t3, x).unwrap();
        assert_eq!(
            ssi.commit_txn(t3).unwrap(),
            ResolveVerdict::AbortSerialization
        );
    }

    // 2. LeafPage and Relation predicate scans catch phantom write skew on unseen keys!
    {
        let cfg = SsiConfig::pg_default(64 * 1024, 16).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();
        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();
        let t2 = ssi.begin_txn(2, 0, false, false).unwrap();

        // T1 scans leaf (tree 2, page 7) and inserts key 100 on leaf 8.
        // T2 scans relation (tree 2) and inserts phantom key 55 on leaf 7.
        ssi.record_leaf_read(t1, 2, 7).unwrap();
        ssi.record_relation_read(t2, 2).unwrap();
        ssi.record_write(t1, row(2, 8, 100)).unwrap();
        ssi.record_write(t2, row(2, 7, 55)).unwrap();

        assert_eq!(ssi.commit_txn(t1).unwrap(), ResolveVerdict::CommitAt(1));
        assert_eq!(
            ssi.commit_txn(t2).unwrap(),
            ResolveVerdict::AbortSerialization
        );
    }

    // 3. Single-entry budget in-place Row -> LeafPage -> Relation escalation with 0 refusals on tree 1!
    {
        let entry = SiReadTable::lock_entry_bytes();
        let cfg = SsiConfig::new(entry, 64, 64, 8, 64 * 1024).unwrap();
        let mut ssi = PostgresSsi::new(cfg).unwrap();
        let t1 = ssi.begin_txn(1, 0, false, false).unwrap();

        ssi.record_row_read(t1, row(1, 1, 1)).unwrap();
        assert_eq!(ssi.siread_stats().row_locks, 1);

        // 2nd row on same leaf escalates in-place to LeafPage(1, 1) within 1-entry budget!
        ssi.record_row_read(t1, row(1, 1, 2)).unwrap();
        assert_eq!(ssi.siread_stats().leaf_locks, 1);
        assert_eq!(ssi.siread_stats().used_bytes, entry);

        // 2nd leaf on same tree escalates in-place to Relation(1) within 1-entry budget!
        ssi.record_row_read(t1, row(1, 2, 3)).unwrap();
        assert_eq!(ssi.siread_stats().relation_locks, 1);
        assert_eq!(ssi.siread_stats().used_bytes, entry);

        // Distinct tree 2 cannot fit in 1-entry budget -> typed MemoryBudget, tree 1 preserved!
        assert!(matches!(
            ssi.record_row_read(t1, row(2, 1, 1)),
            Err(LimboError::MemoryBudget(_))
        ));
        assert!(ssi
            .txn_holds_granularity(t1, PredicateGranularity::Relation { tree: 1 })
            .unwrap());
    }

    // 4. RawBatchValidator mixed snap_ts wave: stale RO reorders to snap_ts, stale writer aborts,
    //    fresh writer commits cleanly!
    {
        let mut val = RawBatchValidator::new(RawBatchConfig::new(16, 256).unwrap()).unwrap();
        let ka = [bkey(1, 1)];
        let kb = [bkey(1, 2)];
        let kc = [bkey(1, 3)];
        let mut verdicts = Vec::new();

        // Wave 1 writes key A at ts 1.
        let w1 = [BatchTxn {
            txn_id: 1,
            snap_ts: 0,
            read_keys: &[],
            read_ranges: &[],
            write_keys: &ka,
        }];
        val.validate_wave(&w1, &mut verdicts).unwrap();
        assert_eq!(verdicts[0], ResolveVerdict::CommitAt(1));

        // Wave 2: stale RO (snap 0, reads A) + stale writer (snap 0, reads A, writes B)
        //       + fresh writer (snap 1, reads A, writes C).
        let w2 = [
            BatchTxn {
                txn_id: 2,
                snap_ts: 0,
                read_keys: &ka,
                read_ranges: &[],
                write_keys: &[],
            },
            BatchTxn {
                txn_id: 3,
                snap_ts: 0,
                read_keys: &ka,
                read_ranges: &[],
                write_keys: &kb,
            },
            BatchTxn {
                txn_id: 4,
                snap_ts: 1,
                read_keys: &ka,
                read_ranges: &[],
                write_keys: &kc,
            },
        ];
        val.validate_wave(&w2, &mut verdicts).unwrap();
        assert_eq!(verdicts[0], ResolveVerdict::CommitReorderedBefore(0));
        assert_eq!(verdicts[1], ResolveVerdict::AbortSerialization);
        assert_eq!(verdicts[2], ResolveVerdict::CommitAt(2));
    }
}
