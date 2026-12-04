//! Behavioral verification suite for Part 2 Phase 7 Item 7.1 (`docs/CONCURRENCY_DESIGN_PT2.md`):
//! `MV3C` Statement-Level Partial Rollback & Zero-Allocation Transaction Repair
//! (`storage::versioned::mv3c_repair`).
//!
//! Covers:
//! - S7.1.1: 10-statement prefix preservation + suffix repair (`>= 70%` fewer re-executed
//!   statements than full restart, strict serial equivalence, `0` heap allocations on repair).
//! - S7.1.2 (a): Cross-statement dataflow dependency pullback (direct, transitive chains, and
//!   interleaved non-adjacent fixed-point closure).
//! - S7.1.2 (b): Write-read / range-phantom / blind-write snapshot-mixing pullback preventing
//!   write-skew (`G2-item`) and phantom anomalies (`G2`).
//! - S7.1.3: Externalized output guard (`AbortReason::ExternalizedOutput`).
//! - Deadline-derived retry budget with zero picked max-retry constants.
//! - Range/predicate witnesses, watermark escalations, `IntervalArena` composition, and fail-closed
//!   boundary guards.
//! - `CreditLease` / `HierarchicalBudget` atomicity on refusal and zero-leak `Drop`.
//! - 1,200-seed randomized concurrent multi-statement serializability oracle (`0` anomalies).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::storage::versioned::credit_lease::HierarchicalBudget;
use amphora_engine::storage::versioned::mv3c_repair::{
    key_in_bounds, spans_overlap, AbortReason, CommittedWrite, ConflictWitness, KeyRangeOrPoint,
    PartialRollbackPlan, RepairPlan, RepairTracker, SnapshotConflictCheck, StmtCheckpoint,
    StmtDepEdge, StmtReadEntry, StmtReadSpan, REPAIR_BUDGET_TAG,
};
use amphora_engine::storage::versioned::resolver::{
    IntervalArena, ReadPoint, ResolveRequest, ResolverShard, ShardBudgetConfig, WriteKey,
};
use amphora_engine::storage::versioned::txn_arena::{
    BufferedLookup, HeaderMetadata, TxnArena, WriteKind, HEADER_META_TREE,
};
use amphora_engine::storage::versioned::txn_policy::ValidationMode;
use amphora_engine::LimboError;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;

/// Thread-local counting allocator to verify `0` heap allocations on repair even under parallel
/// test execution (`--test-threads=4`).
struct CountingAlloc;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOC_COUNT: Cell<u64> = const { Cell::new(0) };
}

// SAFETY: Every allocation call delegates directly to `System`; thread-local counters are
// const-initialized `Cell`s without destructors so accessing them never allocates.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOC_COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: Same contract as `System::alloc`.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOC_COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: Same contract as `System::alloc_zeroed`.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let _ = COUNTING.try_with(|on| {
            if on.get() {
                let _ = ALLOC_COUNT.try_with(|n| n.set(n.get() + 1));
            }
        });
        // SAFETY: Same contract as `System::realloc`.
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` came from `System` with `layout`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

fn allocations_in<R>(work: impl FnOnce() -> R) -> (R, u64) {
    ALLOC_COUNT.with(|n| n.set(0));
    COUNTING.with(|on| on.set(true));
    let out = work();
    COUNTING.with(|on| on.set(false));
    (out, ALLOC_COUNT.with(Cell::get))
}

type VersionHistory = Vec<(u64, Option<Vec<u8>>)>;
type TreeVersions = BTreeMap<Vec<u8>, VersionHistory>;
type KvOp = (u64, Vec<u8>, Option<Vec<u8>>);
type SnapshotMap = BTreeMap<(u64, Vec<u8>), Vec<u8>>;

/// Deterministic multi-version KV store used as an independent reference database for MV3C tests.
#[derive(Clone, Default)]
struct MvKvStore {
    /// `tree -> (key -> Vec<(commit_ts, Option<value>)>)` in ascending `commit_ts` order.
    /// Nested map lets `get_at` borrow `&[u8]` with 0 heap allocations during allocator proofs.
    versions: BTreeMap<u64, TreeVersions>,
    /// Flat commit log `(tree, key, commit_ts)` in commit order.
    commit_log: Vec<(u64, Vec<u8>, u64)>,
    head_ts: u64,
}

impl MvKvStore {
    fn new() -> Self {
        Self::default()
    }

    fn head_ts(&self) -> u64 {
        self.head_ts
    }

    fn get_at(&self, tree: u64, key: &[u8], snap_ts: u64) -> Option<&[u8]> {
        let hist = self.versions.get(&tree)?.get(key)?;
        for (ts, val) in hist.iter().rev() {
            if *ts <= snap_ts {
                return val.as_deref();
            }
        }
        None
    }

    fn get_u64_at(&self, tree: u64, key: &[u8], snap_ts: u64) -> u64 {
        self.get_at(tree, key, snap_ts)
            .and_then(|v| <[u8; 8]>::try_from(v).ok())
            .map_or(0, u64::from_le_bytes)
    }

    fn get_ryow_u64(&self, arena: &TxnArena<'_>, tree: u64, key: &[u8], snap_ts: u64) -> u64 {
        match arena.get(tree, key) {
            Some(BufferedLookup::Put(bytes)) => {
                <[u8; 8]>::try_from(bytes).map_or(0, u64::from_le_bytes)
            }
            Some(BufferedLookup::Remove) => 0,
            None => self.get_u64_at(tree, key, snap_ts),
        }
    }

    fn scan_sum_ryow(
        &self,
        arena: &TxnArena<'_>,
        tree: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        snap_ts: u64,
    ) -> u64 {
        let mut merged: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
        if let Some(tree_map) = self.versions.get(&tree) {
            for (k, hist) in tree_map {
                if !key_in_bounds(k.as_slice(), start, end) {
                    continue;
                }
                for (ts, val) in hist.iter().rev() {
                    if *ts <= snap_ts {
                        if let Some(bytes) = val {
                            let v =
                                <[u8; 8]>::try_from(bytes.as_slice()).map_or(0, u64::from_le_bytes);
                            merged.insert(k.clone(), v);
                        }
                        break;
                    }
                }
            }
        }
        for w in arena.writes() {
            if w.tree() != tree {
                continue;
            }
            let Some(k) = arena.write_key(w) else {
                continue;
            };
            if !key_in_bounds(k, start, end) {
                continue;
            }
            match w.kind() {
                WriteKind::Put => {
                    let v = arena
                        .write_value(w)
                        .and_then(|b| <[u8; 8]>::try_from(b).ok())
                        .map_or(0, u64::from_le_bytes);
                    merged.insert(k.to_vec(), v);
                }
                WriteKind::Remove => {
                    merged.remove(k);
                }
                WriteKind::HeaderUpdate => {}
            }
        }
        merged.values().copied().fold(0u64, u64::wrapping_add)
    }

    fn commit_ops(&mut self, ops: &[KvOp]) -> u64 {
        self.head_ts += 1;
        let ts = self.head_ts;
        for (tree, key, val) in ops {
            self.versions
                .entry(*tree)
                .or_default()
                .entry(key.clone())
                .or_default()
                .push((ts, val.clone()));
            self.commit_log.push((*tree, key.clone(), ts));
        }
        ts
    }

    fn commit_arena(&mut self, arena: &TxnArena<'_>) -> u64 {
        let mut ops = Vec::with_capacity(arena.writes().len());
        for w in arena.writes() {
            let key = arena.write_key(w).unwrap().to_vec();
            match w.kind() {
                WriteKind::Put => {
                    let val = arena.write_value(w).unwrap().to_vec();
                    ops.push((w.tree(), key, Some(val)));
                }
                WriteKind::Remove => ops.push((w.tree(), key, None)),
                WriteKind::HeaderUpdate => {}
            }
        }
        self.commit_ops(&ops)
    }

    fn snapshot_map(&self, snap_ts: u64) -> SnapshotMap {
        let mut out = BTreeMap::new();
        for (&t, tree_map) in &self.versions {
            for (k, hist) in tree_map {
                for (ts, val) in hist.iter().rev() {
                    if *ts <= snap_ts {
                        if let Some(v) = val {
                            out.insert((t, k.clone()), v.clone());
                        }
                        break;
                    }
                }
            }
        }
        out
    }

    fn window_vec(&self) -> Vec<CommittedWrite<'_>> {
        self.commit_log
            .iter()
            .map(|(tree, key, commit_ts)| CommittedWrite {
                tree: *tree,
                key: key.as_slice(),
                commit_ts: *commit_ts,
            })
            .collect()
    }
}

/// S7.1.1 (10-stmt prefix preservation + suffix repair + 0 repair allocations):
/// Runs a 10-statement atomic batch where stmts 0..8 insert cold rows and stmts 8..9 read/update
/// a contended hot key; injects a concurrent conflict on stmt 8; proves stmts 0..8 execute ONCE
/// (`>= 70%` fewer re-executed statements than full restart), stmts 8..9 re-execute cleanly on the
/// fresh snapshot, final KV state & outputs match an independent strict-serial execution, and
/// repair performs `0` heap allocations (measured via `CountingAlloc`).
#[test]
fn s7_1_1_ten_stmt_prefix_preservation_suffix_repair_and_zero_repair_allocs() {
    let budget = HierarchicalBudget::new(4 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);

    let tree = 1u64;
    let hot_key = b"hot_counter";
    let receipt_key = b"receipt";
    let cold_keys: [[u8; 6]; 8] = [
        *b"cold_0", *b"cold_1", *b"cold_2", *b"cold_3", *b"cold_4", *b"cold_5", *b"cold_6",
        *b"cold_7",
    ];

    let mut store = MvKvStore::new();
    let snap_old =
        store.commit_ops(&[(tree, hot_key.to_vec(), Some(100u64.to_le_bytes().to_vec()))]);

    let run_stmt = |stmt_idx: u16,
                    snap_ts: u64,
                    store: &MvKvStore,
                    arena: &mut TxnArena<'_>,
                    tracker: &mut RepairTracker<'_>,
                    credit: &mut _,
                    outputs: &mut Vec<u64>,
                    exec_counts: &mut [u32; 10]| {
        let got_idx = tracker
            .begin_stmt(credit, arena, outputs.len() as u32)
            .expect("begin_stmt");
        assert_eq!(got_idx, stmt_idx);
        exec_counts[usize::from(stmt_idx)] += 1;
        if stmt_idx < 8 {
            let k = &cold_keys[usize::from(stmt_idx)];
            let val = u64::from(stmt_idx) + 1;
            tracker
                .record_read_point(credit, tree, k)
                .expect("record cold read");
            arena
                .put(credit, tree, k, &val.to_le_bytes())
                .expect("put cold");
            outputs.push(val);
        } else if stmt_idx == 8 {
            tracker
                .record_read_point(credit, tree, hot_key)
                .expect("record hot read");
            let cur = store.get_ryow_u64(arena, tree, hot_key, snap_ts);
            let next = cur + 10;
            arena
                .put(credit, tree, hot_key, &next.to_le_bytes())
                .expect("put hot");
            outputs.push(next);
        } else {
            let cur_hot = store.get_ryow_u64(arena, tree, hot_key, snap_ts);
            let receipt = cur_hot * 2;
            tracker
                .record_read_point(credit, tree, receipt_key)
                .expect("record receipt read");
            arena
                .put(credit, tree, receipt_key, &receipt.to_le_bytes())
                .expect("put receipt");
            outputs.push(receipt);
        }
    };

    // Pass 1 (cold arena): execute all 10 statements at snap_old.
    let mut outputs: Vec<u64> = Vec::with_capacity(16);
    let mut exec_counts = [0u32; 10];
    tracker
        .begin_txn(&mut credit, snap_old, 10_000_000)
        .expect("begin_txn");
    for s in 0..10u16 {
        run_stmt(
            s,
            snap_old,
            &store,
            &mut arena,
            &mut tracker,
            &mut credit,
            &mut outputs,
            &mut exec_counts,
        );
    }
    assert_eq!(exec_counts, [1; 10]);
    assert_eq!(outputs.len(), 10);

    // Concurrent transaction updates `hot_counter` from 100 -> 150.
    let snap_new =
        store.commit_ops(&[(tree, hot_key.to_vec(), Some(150u64.to_le_bytes().to_vec()))]);
    let window = store.window_vec();
    let witness = ConflictWitness::point(tree, hot_key);

    // Verify earliest_conflicting_stmt + plan_repair + apply_repair perform 0 heap allocations.
    let (plan, plan_and_apply_allocs) = allocations_in(|| {
        let earliest = tracker.earliest_conflicting_stmt(Some(&arena), &witness);
        assert_eq!(earliest, Some(8));
        let p = tracker.plan_repair(&arena, &witness, &window.as_slice(), snap_new, 50_000);
        if let RepairPlan::PartialRollback(ref rb) = p {
            tracker
                .apply_repair(&mut arena, rb, 50_000)
                .expect("apply_repair");
        }
        p
    });
    assert_eq!(
        plan_and_apply_allocs, 0,
        "plan_repair + apply_repair must perform 0 heap allocations"
    );
    let rb = match plan {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback at stmt 8, got {other:?}"),
    };
    assert_eq!(rb.from_stmt(), 8);
    assert_eq!(rb.truncate_outputs_to(), 8);
    assert_eq!(rb.checked_from_ts(), snap_old);
    assert_eq!(rb.checked_to_ts(), snap_new);
    assert_eq!(tracker.effective_snap_ts(), Some(snap_new));
    let from_stmt = rb.from_stmt();
    outputs.truncate(rb.truncate_outputs_to() as usize);

    // Re-execute ONLY statements 8..10 on snap_new.
    for s in from_stmt..10u16 {
        run_stmt(
            s,
            rb.checked_to_ts(),
            &store,
            &mut arena,
            &mut tracker,
            &mut credit,
            &mut outputs,
            &mut exec_counts,
        );
    }

    // Second concurrent conflict on `hot_counter` (150 -> 200) inside the SAME warmed batch:
    // proves BOTH repair AND full suffix re-execution perform 0 heap allocations!
    let snap_new2 =
        store.commit_ops(&[(tree, hot_key.to_vec(), Some(200u64.to_le_bytes().to_vec()))]);
    let window2 = store.window_vec();
    let (plan2, full_repair_and_reexec_allocs) = allocations_in(|| {
        let p = tracker.plan_repair(&arena, &witness, &window2.as_slice(), snap_new2, 100_000);
        if let RepairPlan::PartialRollback(ref rb2) = p {
            tracker
                .apply_repair(&mut arena, rb2, 100_000)
                .expect("apply_repair round 2");
            outputs.truncate(rb2.truncate_outputs_to() as usize);
            for s in rb2.from_stmt()..10u16 {
                run_stmt(
                    s,
                    rb2.checked_to_ts(),
                    &store,
                    &mut arena,
                    &mut tracker,
                    &mut credit,
                    &mut outputs,
                    &mut exec_counts,
                );
            }
        }
        p
    });
    assert_eq!(
        full_repair_and_reexec_allocs, 0,
        "steady-state repair + suffix re-execution must perform 0 heap allocations"
    );
    let rb2 = match plan2 {
        RepairPlan::PartialRollback(rb2) => rb2,
        other => panic!("expected PartialRollback round 2, got {other:?}"),
    };
    assert_eq!(rb2.from_stmt(), 8);
    assert_eq!(rb2.truncate_outputs_to(), 8);
    assert_eq!(rb2.checked_from_ts(), snap_new);
    assert_eq!(rb2.checked_to_ts(), snap_new2);

    // Validate clean against snap_new2 and commit.
    assert_eq!(
        tracker.validate_against(&arena, &window2.as_slice(), snap_new2),
        None
    );
    let commit_ts = store.commit_arena(&arena);

    // Stmts 0..8 executed ONCE; stmts 8..10 executed 3 times (initial + 2 repairs).
    // Full restart would have re-executed 10 statements per conflict (20 re-executions);
    // MV3C re-executed only 2 statements per conflict (4 re-executions -> 80% reduction >= 70%!).
    for (s, &count) in exec_counts.iter().enumerate().take(8) {
        assert_eq!(count, 1, "prefix stmt {s} must execute exactly once");
    }
    assert_eq!(exec_counts[8], 3);
    assert_eq!(exec_counts[9], 3);
    let re_executed = exec_counts.iter().map(|&c| c - 1).sum::<u32>();
    let full_restart_re_execs = 20u32;
    assert!(
        re_executed * 100 <= full_restart_re_execs * 30,
        "expected >= 70% reduction in re-executed statements: got {re_executed} vs {full_restart_re_execs}"
    );

    // Independent strict-serial oracle: execute the same 10-stmt batch from scratch after snap_new2.
    let mut oracle_state = store.snapshot_map(snap_new2);
    let mut oracle_outputs = Vec::new();
    for s in 0..8u64 {
        let val = s + 1;
        oracle_state.insert(
            (tree, cold_keys[s as usize].to_vec()),
            val.to_le_bytes().to_vec(),
        );
        oracle_outputs.push(val);
    }
    let oracle_hot = u64::from_le_bytes(
        oracle_state
            .get(&(tree, hot_key.to_vec()))
            .unwrap()
            .as_slice()
            .try_into()
            .unwrap(),
    ) + 10;
    oracle_state.insert((tree, hot_key.to_vec()), oracle_hot.to_le_bytes().to_vec());
    oracle_outputs.push(oracle_hot);
    let oracle_receipt = oracle_hot * 2;
    oracle_state.insert(
        (tree, receipt_key.to_vec()),
        oracle_receipt.to_le_bytes().to_vec(),
    );
    oracle_outputs.push(oracle_receipt);

    assert_eq!(store.snapshot_map(commit_ts), oracle_state);
    assert_eq!(outputs, oracle_outputs);
    assert_eq!(tracker.repair_attempts(), 2);

    // Also verify zero-allocation steady-state reset + next transaction reuse!
    tracker.reset(&mut credit);
    arena.reset(&mut credit);
    let (_, next_txn_allocs) = allocations_in(|| {
        tracker
            .begin_txn(&mut credit, commit_ts, 10_000_000)
            .expect("begin_txn next");
        outputs.clear();
        let mut counts2 = [0u32; 10];
        for s in 0..10u16 {
            run_stmt(
                s,
                commit_ts,
                &store,
                &mut arena,
                &mut tracker,
                &mut credit,
                &mut outputs,
                &mut counts2,
            );
        }
    });
    assert_eq!(
        next_txn_allocs, 0,
        "steady-state reset + next transaction must perform 0 heap allocations"
    );
}

/// S7.1.2 (a): Cross-statement dataflow dependency tracking (direct, transitive, and interleaved
/// fixed-point closure with zero recursion).
#[test]
fn s7_1_2a_cross_stmt_data_dependency_pulls_back_to_earliest_producer() {
    let budget = HierarchicalBudget::new(2 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);
    let tree = 2u64;

    // Case 1: Stmt 0 reads X into a variable consumed by stmt 4; conflict hits X.
    // Must resolve to stmt 0 -> FullAbort { reason: ConflictAtFirstStmt }.
    tracker.begin_txn(&mut credit, 10, 5_000_000).unwrap();
    for s in 0..6u16 {
        tracker
            .begin_stmt(&mut credit, &arena, u32::from(s))
            .unwrap();
        if s == 0 {
            tracker.record_read_point(&mut credit, tree, b"X").unwrap();
        } else if s == 4 {
            tracker.record_dependency(&mut credit, 0, 4).unwrap();
            tracker.record_read_point(&mut credit, tree, b"Y").unwrap();
            arena.put(&mut credit, tree, b"out4", b"v").unwrap();
        } else {
            arena
                .put(&mut credit, tree, &[b'k', s as u8], b"cold")
                .unwrap();
        }
    }
    let witness_x = ConflictWitness::point(tree, b"X");
    assert_eq!(
        tracker.earliest_conflicting_stmt(Some(&arena), &witness_x),
        Some(0)
    );
    let w_x = [CommittedWrite {
        tree,
        key: b"X",
        commit_ts: 11,
    }];
    assert_eq!(
        tracker.plan_repair(&arena, &witness_x, &w_x.as_slice(), 11, 100),
        RepairPlan::FullAbort {
            reason: AbortReason::ConflictAtFirstStmt,
        }
    );

    // Case 2: Conflict hits Y (read ONLY by stmt 4), but stmt 4 depends on stmt 0!
    // Must ALSO pull back to 0 so stmt 4 is never re-executed without re-running its producer.
    let witness_y = ConflictWitness::point(tree, b"Y");
    assert_eq!(
        tracker.earliest_conflicting_stmt(Some(&arena), &witness_y),
        Some(0)
    );
    let w_y = [CommittedWrite {
        tree,
        key: b"Y",
        commit_ts: 11,
    }];
    assert_eq!(
        tracker.plan_repair(&arena, &witness_y, &w_y.as_slice(), 11, 100),
        RepairPlan::FullAbort {
            reason: AbortReason::ConflictAtFirstStmt,
        }
    );

    // Case 3: Interleaved non-adjacent edges `0 -> 2` and `1 -> 4`, conflict hits independent stmt 3!
    // Rolling back `3..5` rolls back `4` -> pulls target to `1` -> pulls in `2` -> pulls target to `0`.
    tracker.reset(&mut credit);
    arena.reset(&mut credit);
    tracker.begin_txn(&mut credit, 20, 5_000_000).unwrap();
    for s in 0..5u16 {
        tracker
            .begin_stmt(&mut credit, &arena, u32::from(s))
            .unwrap();
        tracker
            .record_read_point(&mut credit, tree, &[b'r', s as u8])
            .unwrap();
    }
    // Record edges in reverse / out-of-order to also test non-monotonic dependency recording.
    tracker.record_dependency(&mut credit, 1, 4).unwrap();
    tracker.record_dependency(&mut credit, 0, 2).unwrap();
    let witness_r3 = ConflictWitness::point(tree, b"r\x03");
    assert_eq!(
        tracker.earliest_conflicting_stmt(Some(&arena), &witness_r3),
        Some(0)
    );

    // Case 4: Prefix-contained dependency `0 -> 1` and suffix dependency `6 -> 8`, conflict at stmt 7.
    // Rolling back `7..10` includes `8`, pulling target to `6` while preserving `0..6`!
    // Also tests out-of-order edge `(0, 1)` recorded AFTER stmt 6 survives truncation to stmt 6.
    tracker.reset(&mut credit);
    arena.reset(&mut credit);
    tracker.begin_txn(&mut credit, 30, 5_000_000).unwrap();
    for s in 0..10u16 {
        tracker
            .begin_stmt(&mut credit, &arena, u32::from(s))
            .unwrap();
        tracker
            .record_read_point(&mut credit, tree, &[b'k', s as u8])
            .unwrap();
        arena
            .put(&mut credit, tree, &[b'w', s as u8], b"v")
            .unwrap();
    }
    tracker.record_dependency(&mut credit, 6, 8).unwrap();
    tracker.record_dependency(&mut credit, 0, 1).unwrap();
    let witness_k7 = ConflictWitness::point(tree, b"k\x07");
    let w_k7 = [CommittedWrite {
        tree,
        key: b"k\x07",
        commit_ts: 31,
    }];
    assert_eq!(
        tracker.earliest_conflicting_stmt(Some(&arena), &witness_k7),
        Some(6)
    );
    let plan = tracker.plan_repair(&arena, &witness_k7, &w_k7.as_slice(), 31, 100);
    let rb = match plan {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback at stmt 6, got {other:?}"),
    };
    assert_eq!(rb.from_stmt(), 6);
    assert_eq!(rb.truncate_outputs_to(), 6);
    assert_eq!(rb.checked_from_ts(), 30);
    assert_eq!(rb.checked_to_ts(), 31);
    tracker.apply_repair(&mut arena, &rb, 100).unwrap();
    assert_eq!(
        tracker.dep_edges(),
        &[StmtDepEdge {
            producer: 0,
            consumer: 1
        }],
        "prefix edge (0, 1) must survive suffix truncation even when recorded out of order"
    );

    // Boundary validation: self-edge and backward edge must be refused with InvalidArgument.
    assert!(matches!(
        tracker.record_dependency(&mut credit, 2, 2),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        tracker.record_dependency(&mut credit, 4, 2),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(matches!(
        tracker.record_dependency(&mut credit, 0, 99),
        Err(LimboError::InvalidArgument(_))
    ));
}

/// S7.1.2 (b): Write-read snapshot-mixing safety, write-skew (`G2-item`) prevention, phantom
/// range-read pullback, and blind-write WW conflict pullback.
#[test]
fn s7_1_2b_snapshot_mixing_safety_and_write_skew_prevention() {
    let budget = HierarchicalBudget::new(2 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);
    let tree = 3u64;

    // Part 1 (Brief S7.1.2b): Stmt 0 writes cold A, stmt 1 reads Y, stmt 8 conflicts on Z.
    // Concurrently Y ALSO changed between snap_old=10 and snap_new=12.
    // Witness names ONLY Z -> snapshot-validity pullback must pull repair back to stmt 1!
    tracker.begin_txn(&mut credit, 10, 5_000_000).unwrap();
    for s in 0..10u16 {
        tracker
            .begin_stmt(&mut credit, &arena, u32::from(s))
            .unwrap();
        match s {
            0 => arena.put(&mut credit, tree, b"A", b"cold").unwrap(),
            1 => tracker.record_read_point(&mut credit, tree, b"Y").unwrap(),
            8 => tracker.record_read_point(&mut credit, tree, b"Z").unwrap(),
            _ => arena
                .put(&mut credit, tree, &[b'c', s as u8], b"v")
                .unwrap(),
        }
    }
    let concurrent = [
        CommittedWrite {
            tree,
            key: b"Y",
            commit_ts: 11,
        },
        CommittedWrite {
            tree,
            key: b"Z",
            commit_ts: 12,
        },
    ];
    let witness_z = ConflictWitness::point(tree, b"Z");
    assert_eq!(
        tracker.earliest_conflicting_stmt(Some(&arena), &witness_z),
        Some(8)
    );
    let plan = tracker.plan_repair(&arena, &witness_z, &concurrent.as_slice(), 12, 100);
    let rb = match plan {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback at stmt 1, got {other:?}"),
    };
    assert_eq!(rb.from_stmt(), 1);
    assert_eq!(rb.truncate_outputs_to(), 1);

    // Part 2: Classic write-skew (G2-item) invariant `X + Y >= 1`.
    let mut store = MvKvStore::new();
    let snap_old = store.commit_ops(&[
        (tree, b"X".to_vec(), Some(1u64.to_le_bytes().to_vec())),
        (tree, b"Y".to_vec(), Some(1u64.to_le_bytes().to_vec())),
        (tree, b"Z".to_vec(), Some(10u64.to_le_bytes().to_vec())),
    ]);
    tracker.reset(&mut credit);
    arena.reset(&mut credit);
    tracker.begin_txn(&mut credit, snap_old, 5_000_000).unwrap();

    let mut x_val = 0u64;
    let mut y_val = 0u64;
    let exec_write_skew_stmt = |s: u16,
                                snap: u64,
                                store: &MvKvStore,
                                arena: &mut TxnArena<'_>,
                                tracker: &mut RepairTracker<'_>,
                                credit: &mut _,
                                x_val: &mut u64,
                                y_val: &mut u64| {
        tracker.begin_stmt(credit, arena, u32::from(s)).unwrap();
        match s {
            0 => arena
                .put(credit, tree, b"cold", &7u64.to_le_bytes())
                .unwrap(),
            1 => {
                tracker.record_read_point(credit, tree, b"X").unwrap();
                *x_val = store.get_ryow_u64(arena, tree, b"X", snap);
            }
            2 => {
                tracker.record_read_point(credit, tree, b"Y").unwrap();
                *y_val = store.get_ryow_u64(arena, tree, b"Y", snap);
            }
            3 => {
                tracker.record_dependency(credit, 1, 3).unwrap();
                tracker.record_dependency(credit, 2, 3).unwrap();
                if *x_val + *y_val >= 2 {
                    arena.put(credit, tree, b"Y", &0u64.to_le_bytes()).unwrap();
                }
            }
            4 => {
                tracker.record_read_point(credit, tree, b"Z").unwrap();
                let z = store.get_ryow_u64(arena, tree, b"Z", snap);
                arena
                    .put(credit, tree, b"Z", &(z + 1).to_le_bytes())
                    .unwrap();
            }
            _ => unreachable!(),
        }
    };
    for s in 0..5u16 {
        exec_write_skew_stmt(
            s,
            snap_old,
            &store,
            &mut arena,
            &mut tracker,
            &mut credit,
            &mut x_val,
            &mut y_val,
        );
    }
    // Concurrent T2 drains X -> 0 and bumps Z -> 99.
    let snap_new = store.commit_ops(&[
        (tree, b"X".to_vec(), Some(0u64.to_le_bytes().to_vec())),
        (tree, b"Z".to_vec(), Some(99u64.to_le_bytes().to_vec())),
    ]);
    let window = store.window_vec();
    let plan = tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"Z"),
        &window.as_slice(),
        snap_new,
        100,
    );
    let rb = match plan {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback at stmt 1, got {other:?}"),
    };
    assert_eq!(rb.from_stmt(), 1);
    tracker.apply_repair(&mut arena, &rb, 100).unwrap();
    for s in 1..5u16 {
        exec_write_skew_stmt(
            s,
            rb.checked_to_ts(),
            &store,
            &mut arena,
            &mut tracker,
            &mut credit,
            &mut x_val,
            &mut y_val,
        );
    }
    let commit_ts = store.commit_arena(&arena);
    let final_x = store.get_u64_at(tree, b"X", commit_ts);
    let final_y = store.get_u64_at(tree, b"Y", commit_ts);
    let final_z = store.get_u64_at(tree, b"Z", commit_ts);
    assert_eq!(final_x, 0);
    assert_eq!(
        final_y, 1,
        "write-skew prevented: Y must remain 1 because X became 0"
    );
    assert!(final_x + final_y >= 1);
    assert_eq!(final_z, 100);
    assert_eq!(store.get_u64_at(tree, b"cold", commit_ts), 7);

    // Part 3: Phantom range-read pullback!
    // Stmt 0 writes cold, stmt 1 scans [b"a", b"z"], stmt 5 conflicts on b"hot".
    // Concurrent insert of b"m" inside [b"a", b"z"] must pull repair back from 5 -> 1!
    tracker.reset(&mut credit);
    arena.reset(&mut credit);
    tracker.begin_txn(&mut credit, 50, 5_000_000).unwrap();
    for s in 0..6u16 {
        tracker
            .begin_stmt(&mut credit, &arena, u32::from(s))
            .unwrap();
        match s {
            0 => arena.put(&mut credit, tree, b"00_cold", b"ok").unwrap(),
            1 => tracker
                .record_read_span(
                    &mut credit,
                    tree,
                    Bound::Included(b"a".as_slice()),
                    Bound::Included(b"z".as_slice()),
                )
                .unwrap(),
            5 => tracker
                .record_read_point(&mut credit, tree, b"hot")
                .unwrap(),
            _ => {}
        }
    }
    let phantom_writes = [
        CommittedWrite {
            tree,
            key: b"m",
            commit_ts: 51,
        },
        CommittedWrite {
            tree,
            key: b"hot",
            commit_ts: 52,
        },
    ];
    let phantom_plan = tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"hot"),
        &phantom_writes.as_slice(),
        52,
        100,
    );
    match phantom_plan {
        RepairPlan::PartialRollback(rb) => assert_eq!(rb.from_stmt(), 1),
        other => panic!("expected PartialRollback at stmt 1, got {other:?}"),
    }

    // Part 4: Blind-write WW conflict pullback!
    // Stmt 0 writes cold, stmt 2 blind-writes W (no read!), stmt 5 conflicts on hot.
    // Concurrent txn modifies W and hot -> must pull back from 5 -> 2 (no silent lost update!).
    tracker.reset(&mut credit);
    arena.reset(&mut credit);
    tracker.begin_txn(&mut credit, 60, 5_000_000).unwrap();
    for s in 0..6u16 {
        tracker
            .begin_stmt(&mut credit, &arena, u32::from(s))
            .unwrap();
        match s {
            0 => arena.put(&mut credit, tree, b"cold", b"1").unwrap(),
            2 => arena.put(&mut credit, tree, b"W", b"mine").unwrap(),
            5 => tracker
                .record_read_point(&mut credit, tree, b"hot")
                .unwrap(),
            _ => {}
        }
    }
    let ww_writes = [
        CommittedWrite {
            tree,
            key: b"W",
            commit_ts: 61,
        },
        CommittedWrite {
            tree,
            key: b"hot",
            commit_ts: 62,
        },
    ];
    let ww_plan = tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"hot"),
        &ww_writes.as_slice(),
        62,
        100,
    );
    match ww_plan {
        RepairPlan::PartialRollback(rb) => assert_eq!(rb.from_stmt(), 2),
        other => panic!("expected PartialRollback at stmt 2, got {other:?}"),
    }
}

/// S7.1.3 (Externalized output guard):
/// Verifies partial repair is strictly disabled whenever client rows were already flushed to the
/// socket (`externalized_outputs > 0`), whether flushed before or during the conflicting suffix,
/// while buffered (unflushed) outputs truncate cleanly.
#[test]
fn s7_1_3_externalized_output_guard_forces_full_abort() {
    let budget = HierarchicalBudget::new(2 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);
    let tree = 4u64;

    // Case 1 (Brief S7.1.3): Stmt 0 flushes client DataRows (`externalized_outputs > 0`),
    // conflict hits stmt 5 -> must return FullAbort { reason: ExternalizedOutput }.
    tracker.begin_txn(&mut credit, 10, 5_000_000).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
    arena.put(&mut credit, tree, b"k0", b"v0").unwrap();
    tracker.mark_outputs_externalized(3).unwrap();
    assert_eq!(tracker.externalized_outputs(), 3);

    for s in 1..6u16 {
        tracker
            .begin_stmt(&mut credit, &arena, u32::from(s) * 2)
            .unwrap();
        if s == 5 {
            tracker
                .record_read_point(&mut credit, tree, b"hot")
                .unwrap();
        }
    }
    assert_eq!(tracker.checkpoints()[5].externalized_outputs, 3);
    let w_hot = [CommittedWrite {
        tree,
        key: b"hot",
        commit_ts: 11,
    }];
    let plan = tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"hot"),
        &w_hot.as_slice(),
        11,
        100,
    );
    assert_eq!(
        plan,
        RepairPlan::FullAbort {
            reason: AbortReason::ExternalizedOutput,
        }
    );

    // Case 2: Rows flushed DURING stmt 5 itself (not before stmt 5) -> still ExternalizedOutput!
    tracker.reset(&mut credit);
    arena.reset(&mut credit);
    tracker.begin_txn(&mut credit, 20, 5_000_000).unwrap();
    for s in 0..6u16 {
        tracker
            .begin_stmt(&mut credit, &arena, u32::from(s))
            .unwrap();
        if s == 5 {
            tracker
                .record_read_point(&mut credit, tree, b"hot")
                .unwrap();
            tracker.mark_outputs_externalized(1).unwrap();
        }
    }
    assert_eq!(tracker.checkpoints()[5].externalized_outputs, 0);
    assert_eq!(tracker.externalized_outputs(), 1);
    let w_hot2 = [CommittedWrite {
        tree,
        key: b"hot",
        commit_ts: 21,
    }];
    assert_eq!(
        tracker.plan_repair(
            &arena,
            &ConflictWitness::point(tree, b"hot"),
            &w_hot2.as_slice(),
            21,
            100,
        ),
        RepairPlan::FullAbort {
            reason: AbortReason::ExternalizedOutput,
        }
    );

    // Case 3: Buffered (unflushed) outputs with externalized_outputs == 0 allow partial rollback
    // and report the exact `truncate_outputs_to` offset; externalizing before apply refuses it.
    tracker.reset(&mut credit);
    arena.reset(&mut credit);
    tracker.begin_txn(&mut credit, 30, 5_000_000).unwrap();
    let buffered_offsets = [0u32, 2, 5, 9, 14, 20];
    for (s, &out_len) in buffered_offsets.iter().enumerate() {
        tracker.begin_stmt(&mut credit, &arena, out_len).unwrap();
        if s == 4 {
            tracker
                .record_read_point(&mut credit, tree, b"hot")
                .unwrap();
        }
    }
    let w_hot3 = [CommittedWrite {
        tree,
        key: b"hot",
        commit_ts: 31,
    }];
    let rb = match tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"hot"),
        &w_hot3.as_slice(),
        31,
        100,
    ) {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback at stmt 4, got {other:?}"),
    };
    assert_eq!(rb.from_stmt(), 4);
    assert_eq!(rb.truncate_outputs_to(), 14);
    tracker.mark_outputs_externalized(1).unwrap();
    assert!(matches!(
        tracker.apply_repair(&mut arena, &rb, 100),
        Err(LimboError::TxError(_))
    ));
}

/// Deadline-derived retry budget: verifies zero picked max-retry constants (bounded strictly by
/// caller-supplied finite `deadline_budget_ns`) and deterministic monotonic virtual-clock behavior.
#[test]
fn deadline_derived_retry_budget_bounds_repairs_with_zero_picked_constants() {
    let budget = HierarchicalBudget::new(2 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);
    let tree = 5u64;

    // 1. Zero deadline budget immediately returns BudgetExhausted.
    tracker.begin_txn(&mut credit, 10, 0).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker
        .record_read_point(&mut credit, tree, b"hot")
        .unwrap();
    let w = [CommittedWrite {
        tree,
        key: b"hot",
        commit_ts: 11,
    }];
    assert_eq!(
        tracker.plan_repair(
            &arena,
            &ConflictWitness::point(tree, b"hot"),
            &w.as_slice(),
            11,
            0
        ),
        RepairPlan::FullAbort {
            reason: AbortReason::BudgetExhausted,
        }
    );

    // 2. Large budget (`10_000 ns`, `100 ns` per repair) allows 99 consecutive partial rollbacks
    // without hitting any hardcoded retry count (e.g., 3/5/8/16/32), then aborts cleanly at 10_000.
    tracker.reset(&mut credit);
    arena.reset(&mut credit);
    tracker.begin_txn(&mut credit, 100, 10_000).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
    arena.put(&mut credit, tree, b"cold", b"1").unwrap();
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker
        .record_read_point(&mut credit, tree, b"hot")
        .unwrap();
    arena.put(&mut credit, tree, b"hot", b"0").unwrap();

    let mut snap = 100u64;
    let mut clock_ns = 0u64;
    let mut succeeded = 0u32;
    loop {
        snap += 1;
        clock_ns += 100;
        let cw = [CommittedWrite {
            tree,
            key: b"hot",
            commit_ts: snap,
        }];
        let plan = tracker.plan_repair(
            &arena,
            &ConflictWitness::point(tree, b"hot"),
            &cw.as_slice(),
            snap,
            clock_ns,
        );
        match plan {
            RepairPlan::PartialRollback(rb) => {
                assert_eq!(rb.from_stmt(), 1);
                tracker.apply_repair(&mut arena, &rb, clock_ns).unwrap();
                tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
                tracker
                    .record_read_point(&mut credit, tree, b"hot")
                    .unwrap();
                arena
                    .put(&mut credit, tree, b"hot", &snap.to_le_bytes())
                    .unwrap();
                succeeded += 1;
            }
            RepairPlan::FullAbort {
                reason: AbortReason::BudgetExhausted,
            } => break,
            other => panic!("unexpected plan at clock_ns={clock_ns}: {other:?}"),
        }
    }
    assert_eq!(
        succeeded, 99,
        "expected exact deadline-derived count (99 * 100 < 10_000)"
    );
    assert_eq!(tracker.repair_attempts(), 99);
    assert_eq!(tracker.elapsed_repair_ns(), 9900);

    // 3. Single cumulative monotonic clock enforces exact boundary (`300 < 500`, `500 >= 500`).
    tracker.reset(&mut credit);
    arena.reset(&mut credit);
    tracker.begin_txn(&mut credit, 200, 500).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker
        .record_read_point(&mut credit, tree, b"hot")
        .unwrap();
    let cw2 = [CommittedWrite {
        tree,
        key: b"hot",
        commit_ts: 201,
    }];
    let rb = match tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"hot"),
        &cw2.as_slice(),
        201,
        300,
    ) {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback at 300ns, got {other:?}"),
    };
    assert_eq!(rb.from_stmt(), 1);
    tracker.apply_repair(&mut arena, &rb, 300).unwrap();
    assert_eq!(tracker.elapsed_repair_ns(), 300);
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker
        .record_read_point(&mut credit, tree, b"hot")
        .unwrap();
    assert_eq!(
        tracker.plan_repair(
            &arena,
            &ConflictWitness::point(tree, b"hot"),
            &cw2.as_slice(),
            202,
            500,
        ),
        RepairPlan::FullAbort {
            reason: AbortReason::BudgetExhausted,
        }
    );
}

/// Range/predicate witnesses, interval boundary edge cases, watermark escalation, `IntervalArena`
/// integration, and fail-closed boundary guards.
#[test]
fn range_predicate_and_escalation_witnesses_and_interval_math() {
    // Interval boundary math across Included/Excluded/Unbounded/empty spans.
    assert!(key_in_bounds(b"", Bound::Unbounded, Bound::Unbounded));
    assert!(!key_in_bounds(b"", Bound::Unbounded, Bound::Excluded(b"")));
    assert!(key_in_bounds(
        b"",
        Bound::Included(b""),
        Bound::Included(b"")
    ));
    assert!(!key_in_bounds(
        b"a",
        Bound::Included(b"a"),
        Bound::Excluded(b"a")
    ));
    assert!(!key_in_bounds(
        b"a",
        Bound::Excluded(b"a"),
        Bound::Included(b"b")
    ));
    assert!(key_in_bounds(
        b"b",
        Bound::Excluded(b"a"),
        Bound::Included(b"b")
    ));

    assert!(spans_overlap(
        Bound::Included(b"a"),
        Bound::Included(b"m"),
        Bound::Included(b"m"),
        Bound::Included(b"z"),
    ));
    assert!(!spans_overlap(
        Bound::Included(b"a"),
        Bound::Excluded(b"m"),
        Bound::Included(b"m"),
        Bound::Included(b"z"),
    ));
    assert!(!spans_overlap(
        Bound::Included(b"a"),
        Bound::Included(b"m"),
        Bound::Excluded(b"m"),
        Bound::Included(b"z"),
    ));
    assert!(!spans_overlap(
        Bound::Included(b"z"),
        Bound::Included(b"a"),
        Bound::Unbounded,
        Bound::Unbounded,
    ));
    assert!(!spans_overlap(
        Bound::Unbounded,
        Bound::Excluded(b""),
        Bound::Unbounded,
        Bound::Unbounded,
    ));
    assert!(spans_overlap(
        Bound::Excluded(b"c"),
        Bound::Unbounded,
        Bound::Unbounded,
        Bound::Excluded(b"e"),
    ));

    let budget = HierarchicalBudget::new(2 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let arena = TxnArena::new(&budget);
    let mut foreign_arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);
    let tree_a = 10u64;
    let tree_b = 11u64;

    // Empty / idle tracker returns NoCheckpoints.
    assert_eq!(
        tracker.plan_repair(
            &arena,
            &ConflictWitness::point(tree_a, b"x"),
            &([] as [CommittedWrite<'_>; 0]).as_slice(),
            10,
            0,
        ),
        RepairPlan::FullAbort {
            reason: AbortReason::NoCheckpoints,
        }
    );

    tracker.begin_txn(&mut credit, 10, 5_000_000).unwrap();
    // Stmt 0: touches tree_a [a..c]
    tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
    tracker
        .record_read_span(
            &mut credit,
            tree_a,
            Bound::Included(b"a".as_slice()),
            Bound::Included(b"c".as_slice()),
        )
        .unwrap();
    // Stmt 1: touches tree_b point "m"
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker
        .record_read_point(&mut credit, tree_b, b"m")
        .unwrap();
    // Stmt 2: touches tree_a span [k..p)
    tracker.begin_stmt(&mut credit, &arena, 2).unwrap();
    tracker
        .record_read_span(
            &mut credit,
            tree_a,
            Bound::Included(b"k".as_slice()),
            Bound::Excluded(b"p".as_slice()),
        )
        .unwrap();

    // Range witness on tree_a [n..z] overlaps stmt 2 only (not stmt 0 [a..c], not stmt 1 tree_b).
    let w_range = ConflictWitness::range(
        tree_a,
        Bound::Included(b"n".as_slice()),
        Bound::Included(b"z".as_slice()),
    );
    assert_eq!(
        tracker.earliest_conflicting_stmt(Some(&arena), &w_range),
        Some(2)
    );

    // WholeTree witness on tree_b hits stmt 1 (not stmt 0 on tree_a!).
    let w_tree_b = ConflictWitness::whole_tree(tree_b);
    assert_eq!(
        tracker.earliest_conflicting_stmt(Some(&arena), &w_tree_b),
        Some(1)
    );

    // AllTrees witness hits earliest tracked statement (stmt 0).
    let w_all = ConflictWitness::all_trees();
    assert_eq!(
        tracker.earliest_conflicting_stmt(Some(&arena), &w_all),
        Some(0)
    );

    // Unattributed witness (unknown key on untouched tree 99) fails closed.
    let empty_w: [CommittedWrite<'_>; 0] = [];
    assert_eq!(
        tracker.plan_repair(
            &arena,
            &ConflictWitness::point(99, b"ghost"),
            &empty_w.as_slice(),
            11,
            0,
        ),
        RepairPlan::FullAbort {
            reason: AbortReason::UnattributedConflict,
        }
    );

    // Non-monotonic snap_new < effective_snap_ts fails closed.
    assert_eq!(
        tracker.plan_repair(&arena, &w_range, &empty_w.as_slice(), 9, 0),
        RepairPlan::FullAbort {
            reason: AbortReason::NonMonotonicSnapshot,
        }
    );

    // Foreign arena rejected atomically on apply_repair without mutating tracker!
    let valid_plan = tracker.plan_repair(&arena, &w_range, &empty_w.as_slice(), 11, 0);
    let valid_rb = match valid_plan {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback at stmt 2, got {other:?}"),
    };
    assert_eq!(valid_rb.from_stmt(), 2);
    assert!(matches!(
        tracker.apply_repair(&mut foreign_arena, &valid_rb, 0),
        Err(LimboError::TxError(_))
    ));
    assert_eq!(
        tracker.checkpoints().len(),
        3,
        "failed apply_repair must not mutate tracker"
    );
    assert_eq!(tracker.effective_snap_ts(), Some(10));

    // Composition with `resolver::IntervalArena` via `SnapshotConflictCheck` (empty arena = clean).
    let interval_arena = IntervalArena::new(64, 4096, 2, 16).unwrap();
    assert!(!interval_arena.point_modified_after(tree_a, b"k", 10, 11));
    assert!(!interval_arena.span_modified_after(
        tree_a,
        Bound::Included(b"k"),
        Bound::Excluded(b"p"),
        10,
        11,
    ));
    match tracker.plan_repair(&arena, &w_range, &interval_arena, 11, 0) {
        RepairPlan::PartialRollback(rb) => assert_eq!(rb.from_stmt(), 2),
        other => panic!("expected PartialRollback at stmt 2, got {other:?}"),
    }

    // Verify ResolverShard integration pattern: ResolverShard rejects after concurrent write,
    // and ConflictWitness routes cleanly to RepairTracker.
    let mut shard =
        ResolverShard::new(ShardBudgetConfig::from_byte_budget(64 * 1024, 4).unwrap()).unwrap();
    let w_key = WriteKey {
        tree: tree_a,
        key: b"n",
    };
    let req_other = ResolveRequest {
        txn_id: 1,
        snap_ts: 10,
        validation: ValidationMode::ResolverRange,
        read_points: &[],
        read_spans: &[],
        write_keys: &[w_key],
    };
    let _ = shard.resolve_one(&req_other, 11);
    let rp_n = ReadPoint {
        tree: tree_a,
        key: b"n",
    };
    let req_check = ResolveRequest {
        txn_id: 2,
        snap_ts: 10,
        validation: ValidationMode::ResolverRange,
        read_points: &[rp_n],
        read_spans: &[],
        write_keys: &[],
    };
    assert_eq!(
        shard.resolve_one(&req_check, 12),
        amphora_engine::storage::versioned::resolver::ResolveVerdict::AbortSerialization
    );
}

/// Strict `CreditLease` / `HierarchicalBudget` refusal atomicity, EWMA contraction, and zero-leak
/// `Drop` (`CLAUDE.md §2 & §3`).
#[test]
fn credit_lease_budget_refusal_atomic_and_zero_leak_on_drop() {
    // Tiny budget that fits a few checkpoints/reads then refuses cleanly with MemoryBudget.
    let limit = 2 * KIB;
    let budget = HierarchicalBudget::new(limit, 2);
    {
        let mut credit = budget.acquire_lease().expect("acquire lease");
        let arena = TxnArena::new(&budget);
        let mut tracker = RepairTracker::new(&budget);
        assert_eq!(REPAIR_BUDGET_TAG, "mv3c_repair");
        assert_eq!(tracker.charged_bytes(), 0);
        assert_eq!(tracker.capacity_bytes(), 0);

        tracker.begin_txn(&mut credit, 1, 1_000_000).unwrap();
        tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
        let mut refused = false;
        for i in 0u32..500 {
            let key = [b'x'; 32];
            let prev_rp = tracker.read_points().len();
            let prev_charged = tracker.charged_bytes();
            match tracker.record_read_point(&mut credit, u64::from(i), &key) {
                Ok(()) => {
                    assert_eq!(tracker.charged_bytes(), tracker.capacity_bytes());
                }
                Err(LimboError::MemoryBudget(_)) => {
                    assert_eq!(
                        tracker.read_points().len(),
                        prev_rp,
                        "MemoryBudget refusal must leave read_points untouched"
                    );
                    assert_eq!(
                        tracker.charged_bytes(),
                        prev_charged,
                        "MemoryBudget refusal must leave charged_bytes exact"
                    );
                    refused = true;
                    break;
                }
                Err(other) => panic!("expected MemoryBudget, got {other:?}"),
            }
        }
        assert!(
            refused,
            "tight 2 KiB budget must trigger MemoryBudget refusal"
        );
        assert!(budget.global_used() <= limit);

        // Explicitly release memory and verify 0 charged bytes.
        tracker.release_memory(&mut credit);
        assert_eq!(tracker.charged_bytes(), 0);
        assert_eq!(tracker.capacity_bytes(), 0);

        // Allocate again and verify Drop returns 100% of charged bytes to HierarchicalBudget.
        tracker.begin_txn(&mut credit, 2, 1_000_000).unwrap();
        tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
        tracker.record_read_point(&mut credit, 1, b"hello").unwrap();
        assert!(tracker.charged_bytes() > 0);
    }
    assert_eq!(
        budget.global_used(),
        0,
        "Dropping RepairTracker + CreditLease must return 100% of charged bytes"
    );
}

/// Layout / API surface sanity check matching the brief's exact public fields.
#[test]
fn public_checkpoint_and_read_descriptor_fields_and_compactness() {
    let budget = HierarchicalBudget::new(MIB, 2);
    let mut credit = budget.acquire_lease().unwrap();
    let arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);

    tracker.begin_txn(&mut credit, 5, 1_000_000).unwrap();
    let idx = tracker.begin_stmt(&mut credit, &arena, 7).unwrap();
    assert_eq!(idx, 0);
    tracker.record_read_point(&mut credit, 1, b"abc").unwrap();
    tracker
        .record_read_span(&mut credit, 1, Bound::Included(b"a"), Bound::Excluded(b"z"))
        .unwrap();

    let cp: StmtCheckpoint = tracker.checkpoints()[0];
    assert_eq!(cp.stmt_idx, 0);
    assert_eq!(cp.mark.writes_len(), 0);
    assert_eq!(cp.read_points_start, 0);
    assert_eq!(cp.read_spans_start, 0);
    assert_eq!(cp.outputs_len, 7);
    assert_eq!(cp.externalized_outputs, 0);
    assert_eq!(cp.dep_mask_offset, 0);

    let rp: StmtReadEntry = tracker.read_points()[0];
    assert_eq!(rp.tree, 1);
    assert_eq!(rp.stmt_idx, 0);
    assert_eq!(tracker.resolve_read_point(rp), Some(b"abc".as_slice()));

    let rs: StmtReadSpan = tracker.read_spans()[0];
    assert_eq!(rs.tree, 1);
    assert_eq!(rs.stmt_idx, 0);
    assert_eq!(
        tracker.resolve_span_bound(rs.start),
        Some(Bound::Included(b"a".as_slice()))
    );
    assert_eq!(
        tracker.resolve_span_bound(rs.end),
        Some(Bound::Excluded(b"z".as_slice()))
    );
    assert!(std::mem::size_of::<StmtReadEntry>() <= 24);
    assert!(std::mem::size_of::<StmtDepEdge>() <= 4);

    // Ensure KeyRangeOrPoint variants are constructible and comparable.
    let p = KeyRangeOrPoint::Point(b"k");
    assert_eq!(ConflictWitness::point(1, b"k").key, p);
}

#[derive(Clone, Debug)]
enum SimStmt {
    /// Reads key `(tree, read_k)` (plus optional ephemeral var from `dep_producer`), writes
    /// `(tree, write_k) = read_val + dep_val + delta`, emits output.
    ReadAndWrite {
        tree: u64,
        read_k: u8,
        write_k: u8,
        delta: u64,
        dep_producer: Option<u16>,
    },
    /// Scans range `(tree, lo..=hi)` (sum), adds optional ephemeral var from `dep_producer`,
    /// writes `(tree, write_k) = sum + dep_val + 1`, emits output.
    RangeSumWrite {
        tree: u64,
        lo: u8,
        hi: u8,
        write_k: u8,
        dep_producer: Option<u16>,
    },
    /// Blind write `(tree, write_k) = val`, emits `val` as output.
    BlindPut { tree: u64, write_k: u8, val: u64 },
    /// Blind remove `(tree, write_k)`, emits `0` as output.
    BlindRemove { tree: u64, write_k: u8 },
    /// Conditional write-skew style check: reads `k1`, `k2`; if `v1 + v2 >= threshold`, sets `k2 = 0`.
    ConditionalGuard {
        tree: u64,
        k1: u8,
        k2: u8,
        threshold: u64,
    },
}

fn sim_key(k: u8) -> [u8; 2] {
    [b'k', k]
}

/// Executes a full `SimStmt` program serially on a plain `BTreeMap` (independent reference oracle).
fn execute_serial_oracle(base: &SnapshotMap, program: &[SimStmt]) -> (SnapshotMap, Vec<u64>) {
    let mut state = base.clone();
    let mut vars: Vec<u64> = Vec::with_capacity(program.len());
    let mut outputs: Vec<u64> = Vec::with_capacity(program.len());

    let read_u64 = |st: &SnapshotMap, tree: u64, k: u8| -> u64 {
        st.get(&(tree, sim_key(k).to_vec()))
            .and_then(|v| <[u8; 8]>::try_from(v.as_slice()).ok())
            .map_or(0, u64::from_le_bytes)
    };

    for stmt in program {
        match *stmt {
            SimStmt::ReadAndWrite {
                tree,
                read_k,
                write_k,
                delta,
                dep_producer,
            } => {
                let rv = read_u64(&state, tree, read_k);
                let dv = dep_producer.map_or(0, |p| vars[usize::from(p)]);
                let out = rv.wrapping_add(dv).wrapping_add(delta);
                state.insert(
                    (tree, sim_key(write_k).to_vec()),
                    out.to_le_bytes().to_vec(),
                );
                vars.push(out);
                outputs.push(out);
            }
            SimStmt::RangeSumWrite {
                tree,
                lo,
                hi,
                write_k,
                dep_producer,
            } => {
                let lo_k = sim_key(lo);
                let hi_k = sim_key(hi);
                let mut sum = 0u64;
                for ((t, k), v) in &state {
                    if *t == tree
                        && k.as_slice() >= lo_k.as_slice()
                        && k.as_slice() <= hi_k.as_slice()
                    {
                        let n = <[u8; 8]>::try_from(v.as_slice()).map_or(0, u64::from_le_bytes);
                        sum = sum.wrapping_add(n);
                    }
                }
                let dv = dep_producer.map_or(0, |p| vars[usize::from(p)]);
                let out = sum.wrapping_add(dv).wrapping_add(1);
                state.insert(
                    (tree, sim_key(write_k).to_vec()),
                    out.to_le_bytes().to_vec(),
                );
                vars.push(out);
                outputs.push(out);
            }
            SimStmt::BlindPut { tree, write_k, val } => {
                state.insert(
                    (tree, sim_key(write_k).to_vec()),
                    val.to_le_bytes().to_vec(),
                );
                vars.push(val);
                outputs.push(val);
            }
            SimStmt::BlindRemove { tree, write_k } => {
                state.remove(&(tree, sim_key(write_k).to_vec()));
                vars.push(0);
                outputs.push(0);
            }
            SimStmt::ConditionalGuard {
                tree,
                k1,
                k2,
                threshold,
            } => {
                let v1 = read_u64(&state, tree, k1);
                let v2 = read_u64(&state, tree, k2);
                let fired = if v1.wrapping_add(v2) >= threshold {
                    state.insert((tree, sim_key(k2).to_vec()), 0u64.to_le_bytes().to_vec());
                    1u64
                } else {
                    0u64
                };
                vars.push(fired);
                outputs.push(fired);
            }
        }
    }
    (state, outputs)
}

/// Randomized serializability oracle across 1,200 seeded concurrent multi-statement schedules.
///
/// Proves:
/// 1. Every committed transaction (including multi-round partial repairs!) produces final KV state
///    and client outputs 100% bit-identical to executing the entire batch serially right before
///    `commit_ts` (`0` Elle/serializability anomalies).
/// 2. Bounded deadline-derived retry termination on every seed.
/// 3. Non-vacuous exercise of partial rollbacks, repaired commits, snapshot-mixing pullbacks,
///    dependency pullbacks, budget aborts, and externalized-output aborts.
#[test]
fn randomized_serializability_oracle_1200_seeded_schedules() {
    let budget = HierarchicalBudget::new(8 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);

    let mut total_partial_rollbacks = 0u64;
    let mut total_repaired_commits = 0u64;
    let mut total_snapshot_pullbacks = 0u64;
    let mut total_dep_pullbacks = 0u64;
    let mut total_budget_aborts = 0u64;
    let mut total_externalized_aborts = 0u64;
    let mut total_first_stmt_aborts = 0u64;
    let mut total_clean_commits = 0u64;

    const SEEDS: u64 = 1200;
    for seed in 0..SEEDS {
        let mut rng = ChaCha8Rng::seed_from_u64(0x5EED_7100_0000_0000 ^ seed);
        let mut store = MvKvStore::new();

        // Populate initial database state across 2 trees, keys 0..24.
        let mut init_ops = Vec::new();
        for tree in 1u64..=2 {
            for k in 0u8..24 {
                if rng.random_bool(0.75) {
                    let v = rng.random_range(1u64..=50);
                    init_ops.push((tree, sim_key(k).to_vec(), Some(v.to_le_bytes().to_vec())));
                }
            }
        }
        let snap_0 = store.commit_ops(&init_ops);

        // Generate a random 4..=12 statement batch with mixed reads, range scans, blind writes,
        // deletes, conditional write-skew guards, and occasional ephemeral dataflow edges.
        let stmt_count = rng.random_range(4u16..=12);
        let mut program = Vec::with_capacity(usize::from(stmt_count));
        for s in 0..stmt_count {
            let tree = rng.random_range(1u64..=2);
            let dep_producer = if s > 0 && rng.random_bool(0.22) {
                Some(rng.random_range(0..s))
            } else {
                None
            };
            let kind = rng.random_range(0u8..10);
            let stmt = match kind {
                0..=4 => {
                    // Skew later statements toward hot keys (18..24) and prefix toward cold (0..18).
                    let (rk, wk) = if s >= stmt_count / 2 && rng.random_bool(0.65) {
                        (rng.random_range(18u8..24), rng.random_range(18u8..24))
                    } else {
                        (rng.random_range(0u8..18), rng.random_range(0u8..18))
                    };
                    SimStmt::ReadAndWrite {
                        tree,
                        read_k: rk,
                        write_k: wk,
                        delta: rng.random_range(1u64..=9),
                        dep_producer,
                    }
                }
                5..=6 => {
                    let a = rng.random_range(0u8..20);
                    let b = a.saturating_add(rng.random_range(0u8..=4)).min(23);
                    SimStmt::RangeSumWrite {
                        tree,
                        lo: a,
                        hi: b,
                        write_k: rng.random_range(0u8..24),
                        dep_producer,
                    }
                }
                7 => SimStmt::BlindPut {
                    tree,
                    write_k: rng.random_range(0u8..24),
                    val: rng.random_range(1u64..=99),
                },
                8 => SimStmt::BlindRemove {
                    tree,
                    write_k: rng.random_range(0u8..24),
                },
                _ => SimStmt::ConditionalGuard {
                    tree,
                    k1: rng.random_range(0u8..24),
                    k2: rng.random_range(0u8..24),
                    threshold: rng.random_range(5u64..=60),
                },
            };
            program.push(stmt);
        }

        // Occasionally mark a statement as flushing externalized client output.
        let externalize_at: Option<u16> = if rng.random_bool(0.04) {
            Some(rng.random_range(0..stmt_count))
        } else {
            None
        };

        // Deadline budget derived from seed (varying tight and generous budgets).
        let deadline_ns = if rng.random_bool(0.10) {
            rng.random_range(100u64..=350)
        } else {
            rng.random_range(600u64..=3000)
        };

        arena.reset(&mut credit);
        tracker.reset(&mut credit);
        tracker.begin_txn(&mut credit, snap_0, deadline_ns).unwrap();

        let mut vars: Vec<u64> = Vec::with_capacity(usize::from(stmt_count));
        let mut outputs: Vec<u64> = Vec::with_capacity(usize::from(stmt_count));
        let mut cur_snap = snap_0;
        let mut start_stmt = 0u16;
        let mut clock_ns = 0u64;
        let mut repairs_this_txn = 0u32;

        let committed_ts: Option<u64> = loop {
            for s in start_stmt..stmt_count {
                let got = tracker
                    .begin_stmt(&mut credit, &arena, outputs.len() as u32)
                    .unwrap();
                assert_eq!(got, s);

                match program[usize::from(s)] {
                    SimStmt::ReadAndWrite {
                        tree,
                        read_k,
                        write_k,
                        delta,
                        dep_producer,
                    } => {
                        if let Some(p) = dep_producer {
                            tracker.record_dependency(&mut credit, p, s).unwrap();
                        }
                        let rk = sim_key(read_k);
                        tracker.record_read_point(&mut credit, tree, &rk).unwrap();
                        let rv = store.get_ryow_u64(&arena, tree, &rk, cur_snap);
                        let dv = dep_producer.map_or(0, |p| vars[usize::from(p)]);
                        let out = rv.wrapping_add(dv).wrapping_add(delta);
                        arena
                            .put(&mut credit, tree, &sim_key(write_k), &out.to_le_bytes())
                            .unwrap();
                        vars.push(out);
                        outputs.push(out);
                    }
                    SimStmt::RangeSumWrite {
                        tree,
                        lo,
                        hi,
                        write_k,
                        dep_producer,
                    } => {
                        if let Some(p) = dep_producer {
                            tracker.record_dependency(&mut credit, p, s).unwrap();
                        }
                        let lo_k = sim_key(lo);
                        let hi_k = sim_key(hi);
                        tracker
                            .record_read_span(
                                &mut credit,
                                tree,
                                Bound::Included(lo_k.as_slice()),
                                Bound::Included(hi_k.as_slice()),
                            )
                            .unwrap();
                        let sum = store.scan_sum_ryow(
                            &arena,
                            tree,
                            Bound::Included(lo_k.as_slice()),
                            Bound::Included(hi_k.as_slice()),
                            cur_snap,
                        );
                        let dv = dep_producer.map_or(0, |p| vars[usize::from(p)]);
                        let out = sum.wrapping_add(dv).wrapping_add(1);
                        arena
                            .put(&mut credit, tree, &sim_key(write_k), &out.to_le_bytes())
                            .unwrap();
                        vars.push(out);
                        outputs.push(out);
                    }
                    SimStmt::BlindPut { tree, write_k, val } => {
                        arena
                            .put(&mut credit, tree, &sim_key(write_k), &val.to_le_bytes())
                            .unwrap();
                        vars.push(val);
                        outputs.push(val);
                    }
                    SimStmt::BlindRemove { tree, write_k } => {
                        arena.remove(&mut credit, tree, &sim_key(write_k)).unwrap();
                        vars.push(0);
                        outputs.push(0);
                    }
                    SimStmt::ConditionalGuard {
                        tree,
                        k1,
                        k2,
                        threshold,
                    } => {
                        let sk1 = sim_key(k1);
                        let sk2 = sim_key(k2);
                        tracker.record_read_point(&mut credit, tree, &sk1).unwrap();
                        tracker.record_read_point(&mut credit, tree, &sk2).unwrap();
                        let v1 = store.get_ryow_u64(&arena, tree, &sk1, cur_snap);
                        let v2 = store.get_ryow_u64(&arena, tree, &sk2, cur_snap);
                        let fired = if v1.wrapping_add(v2) >= threshold {
                            arena
                                .put(&mut credit, tree, &sk2, &0u64.to_le_bytes())
                                .unwrap();
                            1u64
                        } else {
                            0u64
                        };
                        vars.push(fired);
                        outputs.push(fired);
                    }
                }
                if externalize_at == Some(s) {
                    tracker.mark_outputs_externalized(1).unwrap();
                }
                clock_ns += 25;
            }

            // Inject concurrent committing transactions (higher contention on attempt 0, tapering
            // so repairs frequently succeed AND multi-round conflicts still occur).
            let inject_prob = if repairs_this_txn == 0 {
                0.85
            } else if repairs_this_txn == 1 {
                0.45
            } else {
                0.25
            };
            if rng.random_bool(inject_prob) {
                let num_concurrent = rng.random_range(1usize..=3);
                for _ in 0..num_concurrent {
                    let c_tree = rng.random_range(1u64..=2);
                    // Mix hot-suffix conflicts (18..24) with occasional prefix-key conflicts (0..18).
                    let c_key = if rng.random_bool(0.75) {
                        rng.random_range(18u8..24)
                    } else {
                        rng.random_range(0u8..18)
                    };
                    let val = if rng.random_bool(0.85) {
                        Some(rng.random_range(1u64..=100).to_le_bytes().to_vec())
                    } else {
                        None
                    };
                    let _ = store.commit_ops(&[(c_tree, sim_key(c_key).to_vec(), val)]);
                }
            }

            let head_ts = store.head_ts();
            let window = store.window_vec();
            let conflict = tracker.validate_against(&arena, &window.as_slice(), head_ts);
            let Some(witness) = conflict else {
                let commit_ts = store.commit_arena(&arena);
                if repairs_this_txn > 0 {
                    total_repaired_commits += 1;
                } else {
                    total_clean_commits += 1;
                }
                break Some(commit_ts);
            };

            // Measure direct vs dependency vs snapshot pullback telemetry (non-vacuity).
            let direct_with_deps = tracker.earliest_conflicting_stmt(Some(&arena), &witness);
            let plan = tracker.plan_repair(&arena, &witness, &window.as_slice(), head_ts, clock_ns);
            match plan {
                RepairPlan::PartialRollback(rb) => {
                    let from_stmt = rb.from_stmt();
                    let truncate_outputs_to = rb.truncate_outputs_to();
                    if let Some(d) = direct_with_deps {
                        if from_stmt < d {
                            total_snapshot_pullbacks += 1;
                        }
                    }
                    // Check if any dependency edge pulled `from_stmt` earlier than direct witness.
                    if tracker
                        .dep_edges()
                        .iter()
                        .any(|e| e.producer == from_stmt && e.consumer > from_stmt)
                    {
                        total_dep_pullbacks += 1;
                    }
                    tracker.apply_repair(&mut arena, &rb, clock_ns).unwrap();
                    outputs.truncate(truncate_outputs_to as usize);
                    vars.truncate(usize::from(from_stmt));
                    cur_snap = rb.checked_to_ts();
                    start_stmt = from_stmt;
                    repairs_this_txn += 1;
                    total_partial_rollbacks += 1;
                }
                RepairPlan::FullAbort { reason } => {
                    match reason {
                        AbortReason::BudgetExhausted => total_budget_aborts += 1,
                        AbortReason::ExternalizedOutput => total_externalized_aborts += 1,
                        AbortReason::ConflictAtFirstStmt => {
                            total_first_stmt_aborts += 1;
                            if tracker
                                .dep_edges()
                                .iter()
                                .any(|e| e.producer == 0 && e.consumer > 0)
                            {
                                total_dep_pullbacks += 1;
                            }
                            if let Some(d) = direct_with_deps {
                                if d > 0 {
                                    total_snapshot_pullbacks += 1;
                                }
                            }
                        }
                        other => panic!("unexpected abort reason on seed {seed}: {other:?}"),
                    }
                    break None;
                }
            }
        };

        // Strict serializability oracle check for EVERY committed transaction!
        if let Some(commit_ts) = committed_ts {
            let pre_commit_state = store.snapshot_map(commit_ts - 1);
            let (expected_state, expected_outputs) =
                execute_serial_oracle(&pre_commit_state, &program);
            let actual_state = store.snapshot_map(commit_ts);
            assert_eq!(
                actual_state, expected_state,
                "SERIALIZABILITY ANOMALY (state mismatch) on seed {seed} after {repairs_this_txn} repairs!"
            );
            assert_eq!(
                outputs, expected_outputs,
                "SERIALIZABILITY ANOMALY (output mismatch) on seed {seed} after {repairs_this_txn} repairs!"
            );
        }
    }

    // Non-vacuity assertions across the 1,200 seeded schedules.
    assert!(
        total_partial_rollbacks >= 200,
        "non-vacuity: expected >= 200 partial rollbacks, got {total_partial_rollbacks}"
    );
    assert!(
        total_repaired_commits >= 150,
        "non-vacuity: expected >= 150 repaired commits, got {total_repaired_commits}"
    );
    assert!(
        total_snapshot_pullbacks >= 25,
        "non-vacuity: expected >= 25 snapshot-mixing pullbacks, got {total_snapshot_pullbacks}"
    );
    assert!(
        total_dep_pullbacks >= 25,
        "non-vacuity: expected >= 25 cross-stmt dependency pullbacks, got {total_dep_pullbacks}"
    );
    assert!(
        total_budget_aborts >= 10,
        "non-vacuity: expected >= 10 deadline budget aborts, got {total_budget_aborts}"
    );
    assert!(
        total_externalized_aborts >= 10,
        "non-vacuity: expected >= 10 externalized-output aborts, got {total_externalized_aborts}"
    );
    assert!(total_first_stmt_aborts > 0);
    assert!(total_clean_commits > 0);
}

/// RYOW overwrite unwinding across partial rollback + concurrent DDL (`HEADER_META_TREE`) pullback.
#[test]
fn ryow_overwrite_unwind_and_header_metadata_conflict_repair() {
    let budget = HierarchicalBudget::new(2 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);
    let tree = 7u64;

    tracker.begin_txn(&mut credit, 10, 5_000_000).unwrap();
    // Stmt 0: header update + write shared = v1.
    tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
    arena
        .put_header(&mut credit, HeaderMetadata::new(1, 0, 0, 16384))
        .unwrap();
    arena.put(&mut credit, tree, b"shared", b"v1").unwrap();
    // Stmt 1: overwrite shared = v2.
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    arena.put(&mut credit, tree, b"shared", b"v2").unwrap();
    // Stmt 2: overwrite shared = v3 and read hot key.
    tracker.begin_stmt(&mut credit, &arena, 2).unwrap();
    tracker
        .record_read_point(&mut credit, tree, b"hot")
        .unwrap();
    arena.put(&mut credit, tree, b"shared", b"v3").unwrap();
    assert_eq!(arena.get(tree, b"shared"), Some(BufferedLookup::Put(b"v3")));

    // Partial rollback to stmt 2 must unwind "v3" back to stmt 1's "v2" and preserve stmt 0 header.
    let w_hot = [CommittedWrite {
        tree,
        key: b"hot",
        commit_ts: 11,
    }];
    let plan = tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"hot"),
        &w_hot.as_slice(),
        11,
        100,
    );
    let rb = match plan {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback at stmt 2, got {other:?}"),
    };
    assert_eq!(rb.from_stmt(), 2);
    tracker.apply_repair(&mut arena, &rb, 100).unwrap();
    assert_eq!(arena.get(tree, b"shared"), Some(BufferedLookup::Put(b"v2")));
    assert_eq!(
        arena.latest_header().unwrap().map(|h| h.schema_cookie),
        Some(1)
    );

    // Re-execute stmt 2, then inject concurrent DDL on HEADER_META_TREE alongside conflict on hot.
    tracker.begin_stmt(&mut credit, &arena, 2).unwrap();
    tracker
        .record_read_point(&mut credit, tree, b"hot")
        .unwrap();
    let w_ddl_and_hot = [
        CommittedWrite {
            tree: HEADER_META_TREE,
            key: b"",
            commit_ts: 12,
        },
        CommittedWrite {
            tree,
            key: b"hot",
            commit_ts: 13,
        },
    ];
    let ddl_plan = tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"hot"),
        &w_ddl_and_hot.as_slice(),
        13,
        200,
    );
    assert_eq!(
        ddl_plan,
        RepairPlan::FullAbort {
            reason: AbortReason::ConflictAtFirstStmt,
        },
        "concurrent DDL on HEADER_META_TREE must pull repair back to stmt 0"
    );
}

/// Owned `'static` `RepairTracker::new_shared` + CLRS §17.4 EWMA contraction after an outlier burst.
#[test]
fn shared_tracker_ewma_contraction_after_burst() {
    let budget = Arc::new(HierarchicalBudget::new(4 * MIB, 4));
    {
        let mut credit = budget.acquire_lease().expect("acquire lease");
        let arena = TxnArena::new_shared(Arc::clone(&budget));
        let mut tracker = RepairTracker::new_shared(Arc::clone(&budget));

        // Burst transaction: 40 statements, 400 reads.
        tracker.begin_txn(&mut credit, 1, 5_000_000).unwrap();
        for s in 0..40u16 {
            tracker
                .begin_stmt(&mut credit, &arena, u32::from(s))
                .unwrap();
            for r in 0..10u16 {
                let key = [b'b', (s & 0xFF) as u8, (r & 0xFF) as u8, b'z'];
                tracker.record_read_point(&mut credit, 1, &key).unwrap();
            }
        }
        let peak_cap = tracker.capacity_bytes();
        assert!(peak_cap > 8 * KIB);
        assert_eq!(tracker.charged_bytes(), peak_cap);

        // Steady-state small transactions (1 stmt, 1 read): EWMA decays and contracts capacity.
        for ts in 2u64..=40 {
            tracker.reset(&mut credit);
            tracker.begin_txn(&mut credit, ts, 5_000_000).unwrap();
            tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
            tracker.record_read_point(&mut credit, 1, b"sm").unwrap();
        }
        tracker.reset(&mut credit);
        assert!(
            tracker.capacity_bytes() < peak_cap,
            "EWMA contraction must shrink idle burst capacity: peak={peak_cap}, now={}",
            tracker.capacity_bytes()
        );
        assert_eq!(tracker.charged_bytes(), tracker.capacity_bytes());
    }
    assert_eq!(budget.global_used(), 0);
}

/// Regression (P2-7.1 review blocker): a concurrent commit touching a kept-prefix read key `X`
/// between `plan_repair(h1)` and `apply_repair(&rb)` can never be skipped because `apply_repair`
/// installs the plan's sealed `checked_to_ts()` (`h1`), so commit-time validation at `h2` always
/// scans `(h1, h2]` and catches the stale prefix read (`0` anomalies).
#[test]
fn p2_commit_between_plan_and_apply_installs_validated_snapshot_and_catches_prefix_conflict() {
    let budget = HierarchicalBudget::new(8 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);
    let tree = 1u64;

    tracker.begin_txn(&mut credit, 10, 5_000_000).unwrap();

    // Stmt 0: reads X at snapshot 10, writes A.
    tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
    tracker.record_read_point(&mut credit, tree, b"X").unwrap();
    arena
        .put(&mut credit, tree, b"A", &2u64.to_le_bytes())
        .unwrap();

    // Stmt 1: reads Z at snapshot 10, writes B.
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker.record_read_point(&mut credit, tree, b"Z").unwrap();
    arena
        .put(&mut credit, tree, b"B", &6u64.to_le_bytes())
        .unwrap();
    let expected_mark = tracker.checkpoints()[1].mark;

    // Concurrent T1 commits Z at ts 11; plan validates prefix stmt 0 over (10, 11].
    let window_h1 = [CommittedWrite {
        tree,
        key: b"Z",
        commit_ts: 11,
    }];
    let witness_h1 = tracker
        .validate_against(&arena, &window_h1.as_slice(), 11)
        .expect("Z conflict at head 11");
    let plan = tracker.plan_repair(&arena, &witness_h1, &window_h1.as_slice(), 11, 0);
    let rb: PartialRollbackPlan = match plan {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback at stmt 1, got {other:?}"),
    };
    assert_eq!(rb.from_stmt(), 1);
    assert_eq!(rb.rollback_mark(), expected_mark);
    assert_eq!(rb.truncate_outputs_to(), 1);
    assert_eq!(rb.checked_from_ts(), 10);
    assert_eq!(rb.checked_to_ts(), 11);

    // Concurrent T2 commits X at ts 12 BEFORE apply_repair runs.
    let window_h2 = [
        CommittedWrite {
            tree,
            key: b"Z",
            commit_ts: 11,
        },
        CommittedWrite {
            tree,
            key: b"X",
            commit_ts: 12,
        },
    ];

    // Applying installs strictly `rb.checked_to_ts()` (11), NEVER unvalidated head 12.
    let (apply_res, apply_allocs) = allocations_in(|| tracker.apply_repair(&mut arena, &rb, 0));
    apply_res.expect("apply_repair installs validated snapshot 11");
    assert_eq!(
        apply_allocs, 0,
        "apply_repair must perform 0 heap allocations"
    );
    assert_eq!(tracker.effective_snap_ts(), Some(11));

    // Re-execute stmt 1 and validate at head 12: `(11, 12]` MUST catch T2's commit on X!
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker.record_read_point(&mut credit, tree, b"Z").unwrap();
    arena
        .put(&mut credit, tree, b"B", &101u64.to_le_bytes())
        .unwrap();
    let commit_check = tracker.validate_against(&arena, &window_h2.as_slice(), 12);
    let witness_x = commit_check.expect(
        "validation over (11, 12] must catch T2's concurrent commit on kept-prefix read key X",
    );
    assert_eq!(witness_x, ConflictWitness::point(tree, b"X"));

    // Re-planning at head 12 catches stmt 0's invalidated read of X -> FullAbort.
    assert_eq!(
        tracker.plan_repair(&arena, &witness_x, &window_h2.as_slice(), 12, 100),
        RepairPlan::FullAbort {
            reason: AbortReason::ConflictAtFirstStmt,
        }
    );
}

/// Regression (P2-7.1 review blocker): sealed `PartialRollbackPlan` values from prior transactions,
/// prior repair epochs (both advancing and same-snapshot), mutated tracker states, idle trackers,
/// or foreign `RepairTracker` instances are all refused atomically with typed `LimboError::TxError`.
#[test]
fn p2_stale_plans_rejected_across_txn_repair_epoch_mutation_and_foreign_tracker() {
    let budget = HierarchicalBudget::new(4 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);
    let tree = 9u64;

    let setup_two_stmts =
        |credit: &mut _, arena: &mut TxnArena<'_>, tracker: &mut RepairTracker<'_>, snap: u64| {
            arena.reset(credit);
            tracker.reset(credit);
            tracker.begin_txn(credit, snap, 5_000_000).unwrap();
            tracker.begin_stmt(credit, arena, 0).unwrap();
            tracker.record_read_point(credit, tree, b"X").unwrap();
            arena.put(credit, tree, b"A", b"1").unwrap();
            tracker.begin_stmt(credit, arena, 1).unwrap();
            tracker.record_read_point(credit, tree, b"Z").unwrap();
            arena.put(credit, tree, b"B", b"2").unwrap();
        };

    // 1. Plan from a prior repair epoch (snapshot advanced 10 -> 11) is rejected on replay.
    setup_two_stmts(&mut credit, &mut arena, &mut tracker, 10);
    let w_z11 = [CommittedWrite {
        tree,
        key: b"Z",
        commit_ts: 11,
    }];
    let plan_10_to_11 = match tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"Z"),
        &w_z11.as_slice(),
        11,
        10,
    ) {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback, got {other:?}"),
    };
    tracker
        .apply_repair(&mut arena, &plan_10_to_11, 10)
        .unwrap();
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker.record_read_point(&mut credit, tree, b"Z").unwrap();
    assert!(matches!(
        tracker.apply_repair(&mut arena, &plan_10_to_11, 20),
        Err(LimboError::TxError(_))
    ));
    assert_eq!(tracker.effective_snap_ts(), Some(11));
    assert_eq!(tracker.checkpoints().len(), 2);

    // 2. Plan from a prior repair epoch with UNCHANGED snapshot (10 -> 10) is ALSO rejected!
    setup_two_stmts(&mut credit, &mut arena, &mut tracker, 10);
    let empty_w: [CommittedWrite<'_>; 0] = [];
    let plan_10_to_10 = match tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"Z"),
        &empty_w.as_slice(),
        10,
        10,
    ) {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback, got {other:?}"),
    };
    tracker
        .apply_repair(&mut arena, &plan_10_to_10, 10)
        .unwrap();
    assert_eq!(tracker.effective_snap_ts(), Some(10));
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker.record_read_point(&mut credit, tree, b"Z").unwrap();
    assert!(matches!(
        tracker.apply_repair(&mut arena, &plan_10_to_10, 20),
        Err(LimboError::TxError(_))
    ));
    assert_eq!(tracker.checkpoints().len(), 2);

    // 3. Intervening mutation (new dependency edge, new stmt, or new read) invalidates plan!
    setup_two_stmts(&mut credit, &mut arena, &mut tracker, 10);
    tracker.begin_stmt(&mut credit, &arena, 2).unwrap();
    tracker.record_read_point(&mut credit, tree, b"W").unwrap();
    let plan_stmt2 = match tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"W"),
        &empty_w.as_slice(),
        11,
        10,
    ) {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback at stmt 2, got {other:?}"),
    };
    assert_eq!(plan_stmt2.from_stmt(), 2);
    // Adding dependency (0 -> 2) after planning changes pullback closure; apply must refuse!
    tracker.record_dependency(&mut credit, 0, 2).unwrap();
    assert!(matches!(
        tracker.apply_repair(&mut arena, &plan_stmt2, 10),
        Err(LimboError::TxError(_))
    ));
    assert_eq!(tracker.effective_snap_ts(), Some(10));
    assert_eq!(tracker.checkpoints().len(), 3);

    // 4. Plan from a prior transaction is rejected after reset + begin_txn (same snap_ts = 10)
    //    AND rejected while idle AND rejected after direct begin_txn without reset!
    setup_two_stmts(&mut credit, &mut arena, &mut tracker, 10);
    let plan_txn1 = match tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"Z"),
        &w_z11.as_slice(),
        11,
        10,
    ) {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback, got {other:?}"),
    };
    tracker.reset(&mut credit);
    assert!(matches!(
        tracker.apply_repair(&mut arena, &plan_txn1, 10),
        Err(LimboError::TxError(_))
    ));
    // Re-begin a brand-new txn with identical snap_ts=10 and identical checkpoint layout.
    tracker.begin_txn(&mut credit, 10, 5_000_000).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
    tracker.record_read_point(&mut credit, tree, b"X").unwrap();
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker.record_read_point(&mut credit, tree, b"Z").unwrap();
    assert!(matches!(
        tracker.apply_repair(&mut arena, &plan_txn1, 10),
        Err(LimboError::TxError(_))
    ));
    assert_eq!(tracker.effective_snap_ts(), Some(10));

    // Plan taken in txn2 then overwritten by direct begin_txn (without explicit reset).
    let plan_txn2 = match tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"Z"),
        &w_z11.as_slice(),
        11,
        10,
    ) {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback, got {other:?}"),
    };
    tracker.begin_txn(&mut credit, 10, 5_000_000).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    assert!(matches!(
        tracker.apply_repair(&mut arena, &plan_txn2, 10),
        Err(LimboError::TxError(_))
    ));

    // 5. Plan from a foreign RepairTracker sharing the SAME arena and identical checkpoints!
    let mut tracker_a = RepairTracker::new(&budget);
    let mut tracker_b = RepairTracker::new(&budget);
    arena.reset(&mut credit);
    tracker_a.begin_txn(&mut credit, 10, 5_000_000).unwrap();
    tracker_b.begin_txn(&mut credit, 10, 5_000_000).unwrap();
    tracker_a.begin_stmt(&mut credit, &arena, 0).unwrap();
    tracker_b.begin_stmt(&mut credit, &arena, 0).unwrap();
    tracker_a
        .record_read_point(&mut credit, tree, b"X")
        .unwrap();
    tracker_b
        .record_read_point(&mut credit, tree, b"X")
        .unwrap();
    tracker_a.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker_b.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker_a
        .record_read_point(&mut credit, tree, b"Z")
        .unwrap();
    tracker_b
        .record_read_point(&mut credit, tree, b"Z")
        .unwrap();
    let foreign_plan = match tracker_a.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"Z"),
        &w_z11.as_slice(),
        11,
        10,
    ) {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected PartialRollback on tracker_a, got {other:?}"),
    };
    assert!(matches!(
        tracker_b.apply_repair(&mut arena, &foreign_plan, 10),
        Err(LimboError::TxError(_))
    ));
    assert_eq!(tracker_b.effective_snap_ts(), Some(10));
    assert_eq!(tracker_b.checkpoints().len(), 2);
}

/// Regression (P2-7.1 review P4): non-finite deadline (`u64::MAX`) is refused at `begin_txn`,
/// stalled/non-advancing elapsed clocks (including repeated `0`) cannot spin unboundedly, and
/// backwards clocks fail closed atomically.
#[test]
fn p4_non_finite_deadline_and_stalled_clock_bound_repairs() {
    let budget = HierarchicalBudget::new(2 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);
    let tree = 12u64;

    // 1. Non-finite u64::MAX budget refused cleanly on idle tracker.
    assert!(matches!(
        tracker.begin_txn(&mut credit, 10, u64::MAX),
        Err(LimboError::InvalidArgument(_))
    ));
    assert!(!tracker.is_active());

    // Refusing u64::MAX while active leaves the active transaction completely untouched.
    tracker.begin_txn(&mut credit, 10, 10_000).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 0).unwrap();
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker
        .record_read_point(&mut credit, tree, b"hot")
        .unwrap();
    assert!(matches!(
        tracker.begin_txn(&mut credit, 20, u64::MAX),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(tracker.effective_snap_ts(), Some(10));
    assert_eq!(tracker.deadline_budget_ns(), Some(10_000));
    assert_eq!(tracker.checkpoints().len(), 2);

    // 2. Stalled `elapsed_ns = 0` on repeated repairs cannot spin past 1 attempt.
    let w1 = [CommittedWrite {
        tree,
        key: b"hot",
        commit_ts: 11,
    }];
    let rb0 = match tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"hot"),
        &w1.as_slice(),
        11,
        0,
    ) {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected first repair at elapsed=0 to succeed, got {other:?}"),
    };
    tracker.apply_repair(&mut arena, &rb0, 0).unwrap();
    assert_eq!(tracker.repair_attempts(), 1);
    assert_eq!(tracker.elapsed_repair_ns(), 0);

    // Re-execute stmt 1 and retry with stalled elapsed_ns = 0 -> immediate BudgetExhausted!
    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker
        .record_read_point(&mut credit, tree, b"hot")
        .unwrap();
    let w2 = [CommittedWrite {
        tree,
        key: b"hot",
        commit_ts: 12,
    }];
    assert_eq!(
        tracker.plan_repair(
            &arena,
            &ConflictWitness::point(tree, b"hot"),
            &w2.as_slice(),
            12,
            0,
        ),
        RepairPlan::FullAbort {
            reason: AbortReason::BudgetExhausted,
        }
    );

    // 3. Advancing clock (elapsed_ns = 500 > 0) succeeds, then stalled 500 or backwards 400 fails.
    let rb1 = match tracker.plan_repair(
        &arena,
        &ConflictWitness::point(tree, b"hot"),
        &w2.as_slice(),
        12,
        500,
    ) {
        RepairPlan::PartialRollback(rb) => rb,
        other => panic!("expected repair with advancing elapsed=500, got {other:?}"),
    };
    // Backwards elapsed between plan (500) and apply (450) rejected atomically!
    assert!(matches!(
        tracker.apply_repair(&mut arena, &rb1, 450),
        Err(LimboError::InvalidArgument(_))
    ));
    assert_eq!(tracker.effective_snap_ts(), Some(11));
    // Deadline expiry between plan (500) and apply (10_000) rejected atomically!
    assert!(matches!(
        tracker.apply_repair(&mut arena, &rb1, 10_000),
        Err(LimboError::TxError(_))
    ));
    assert_eq!(tracker.effective_snap_ts(), Some(11));
    // Valid advancing apply (600 > 500, < 10_000) succeeds and records 600.
    tracker.apply_repair(&mut arena, &rb1, 600).unwrap();
    assert_eq!(tracker.elapsed_repair_ns(), 600);
    assert_eq!(tracker.repair_attempts(), 2);

    tracker.begin_stmt(&mut credit, &arena, 1).unwrap();
    tracker
        .record_read_point(&mut credit, tree, b"hot")
        .unwrap();
    let w3 = [CommittedWrite {
        tree,
        key: b"hot",
        commit_ts: 13,
    }];
    // Stalled (600) and backwards (599) clocks both abort cleanly with BudgetExhausted.
    assert_eq!(
        tracker.plan_repair(
            &arena,
            &ConflictWitness::point(tree, b"hot"),
            &w3.as_slice(),
            13,
            600,
        ),
        RepairPlan::FullAbort {
            reason: AbortReason::BudgetExhausted,
        }
    );
    assert_eq!(
        tracker.plan_repair(
            &arena,
            &ConflictWitness::point(tree, b"hot"),
            &w3.as_slice(),
            13,
            599,
        ),
        RepairPlan::FullAbort {
            reason: AbortReason::BudgetExhausted,
        }
    );
}

/// Randomized serializability oracle (P2-7.1 review regression): injects concurrent commits —
/// including kept-prefix read/write keys — strictly BETWEEN `plan_repair(h1)` and
/// `apply_repair(&rb)` across 800 seeded schedules. Proves `apply_repair` installs `h1`,
/// commit-time validation over `(h1, h2]` catches every prefix invalidation, and every committed
/// transaction is 100% bit-identical to an independent strict-serial execution (`0` anomalies).
#[test]
fn randomized_serializability_oracle_concurrent_commits_between_plan_and_apply() {
    let budget = HierarchicalBudget::new(8 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);
    let mut tracker = RepairTracker::new(&budget);

    let mut total_mid_plan_apply_commits = 0u64;
    let mut total_mid_plan_prefix_caught = 0u64;
    let mut total_repaired_commits = 0u64;
    let mut total_aborts = 0u64;

    const SEEDS: u64 = 800;
    for seed in 0..SEEDS {
        let mut rng = ChaCha8Rng::seed_from_u64(0xB1AD_7100_0000_0000 ^ seed);
        let mut store = MvKvStore::new();

        let mut init_ops = Vec::new();
        for tree in 1u64..=2 {
            for k in 0u8..24 {
                if rng.random_bool(0.8) {
                    let v = rng.random_range(1u64..=50);
                    init_ops.push((tree, sim_key(k).to_vec(), Some(v.to_le_bytes().to_vec())));
                }
            }
        }
        let snap_0 = store.commit_ops(&init_ops);

        let stmt_count = rng.random_range(4u16..=10);
        let mut program = Vec::with_capacity(usize::from(stmt_count));
        for s in 0..stmt_count {
            let tree = rng.random_range(1u64..=2);
            let dep_producer = if s > 0 && rng.random_bool(0.20) {
                Some(rng.random_range(0..s))
            } else {
                None
            };
            let kind = rng.random_range(0u8..10);
            let stmt = match kind {
                0..=4 => {
                    let (rk, wk) = if s >= stmt_count / 2 && rng.random_bool(0.70) {
                        (rng.random_range(18u8..24), rng.random_range(18u8..24))
                    } else {
                        (rng.random_range(0u8..18), rng.random_range(0u8..18))
                    };
                    SimStmt::ReadAndWrite {
                        tree,
                        read_k: rk,
                        write_k: wk,
                        delta: rng.random_range(1u64..=9),
                        dep_producer,
                    }
                }
                5..=6 => {
                    let a = rng.random_range(0u8..20);
                    let b = a.saturating_add(rng.random_range(0u8..=4)).min(23);
                    SimStmt::RangeSumWrite {
                        tree,
                        lo: a,
                        hi: b,
                        write_k: rng.random_range(0u8..24),
                        dep_producer,
                    }
                }
                7 => SimStmt::BlindPut {
                    tree,
                    write_k: rng.random_range(0u8..24),
                    val: rng.random_range(1u64..=99),
                },
                8 => SimStmt::BlindRemove {
                    tree,
                    write_k: rng.random_range(0u8..24),
                },
                _ => SimStmt::ConditionalGuard {
                    tree,
                    k1: rng.random_range(0u8..24),
                    k2: rng.random_range(0u8..24),
                    threshold: rng.random_range(5u64..=60),
                },
            };
            program.push(stmt);
        }

        let deadline_ns = rng.random_range(1000u64..=4000);
        arena.reset(&mut credit);
        tracker.reset(&mut credit);
        tracker.begin_txn(&mut credit, snap_0, deadline_ns).unwrap();

        let mut vars: Vec<u64> = Vec::with_capacity(usize::from(stmt_count));
        let mut outputs: Vec<u64> = Vec::with_capacity(usize::from(stmt_count));
        let mut cur_snap = snap_0;
        let mut start_stmt = 0u16;
        let mut clock_ns = 0u64;
        let mut repairs_this_txn = 0u32;
        let mut pending_mid_prefix_from_stmt: Option<u16> = None;

        let committed_ts: Option<u64> = loop {
            for s in start_stmt..stmt_count {
                let got = tracker
                    .begin_stmt(&mut credit, &arena, outputs.len() as u32)
                    .unwrap();
                assert_eq!(got, s);

                match program[usize::from(s)] {
                    SimStmt::ReadAndWrite {
                        tree,
                        read_k,
                        write_k,
                        delta,
                        dep_producer,
                    } => {
                        if let Some(p) = dep_producer {
                            tracker.record_dependency(&mut credit, p, s).unwrap();
                        }
                        let rk = sim_key(read_k);
                        tracker.record_read_point(&mut credit, tree, &rk).unwrap();
                        let rv = store.get_ryow_u64(&arena, tree, &rk, cur_snap);
                        let dv = dep_producer.map_or(0, |p| vars[usize::from(p)]);
                        let out = rv.wrapping_add(dv).wrapping_add(delta);
                        arena
                            .put(&mut credit, tree, &sim_key(write_k), &out.to_le_bytes())
                            .unwrap();
                        vars.push(out);
                        outputs.push(out);
                    }
                    SimStmt::RangeSumWrite {
                        tree,
                        lo,
                        hi,
                        write_k,
                        dep_producer,
                    } => {
                        if let Some(p) = dep_producer {
                            tracker.record_dependency(&mut credit, p, s).unwrap();
                        }
                        let lo_k = sim_key(lo);
                        let hi_k = sim_key(hi);
                        tracker
                            .record_read_span(
                                &mut credit,
                                tree,
                                Bound::Included(lo_k.as_slice()),
                                Bound::Included(hi_k.as_slice()),
                            )
                            .unwrap();
                        let sum = store.scan_sum_ryow(
                            &arena,
                            tree,
                            Bound::Included(lo_k.as_slice()),
                            Bound::Included(hi_k.as_slice()),
                            cur_snap,
                        );
                        let dv = dep_producer.map_or(0, |p| vars[usize::from(p)]);
                        let out = sum.wrapping_add(dv).wrapping_add(1);
                        arena
                            .put(&mut credit, tree, &sim_key(write_k), &out.to_le_bytes())
                            .unwrap();
                        vars.push(out);
                        outputs.push(out);
                    }
                    SimStmt::BlindPut { tree, write_k, val } => {
                        arena
                            .put(&mut credit, tree, &sim_key(write_k), &val.to_le_bytes())
                            .unwrap();
                        vars.push(val);
                        outputs.push(val);
                    }
                    SimStmt::BlindRemove { tree, write_k } => {
                        arena.remove(&mut credit, tree, &sim_key(write_k)).unwrap();
                        vars.push(0);
                        outputs.push(0);
                    }
                    SimStmt::ConditionalGuard {
                        tree,
                        k1,
                        k2,
                        threshold,
                    } => {
                        let sk1 = sim_key(k1);
                        let sk2 = sim_key(k2);
                        tracker.record_read_point(&mut credit, tree, &sk1).unwrap();
                        tracker.record_read_point(&mut credit, tree, &sk2).unwrap();
                        let v1 = store.get_ryow_u64(&arena, tree, &sk1, cur_snap);
                        let v2 = store.get_ryow_u64(&arena, tree, &sk2, cur_snap);
                        let fired = if v1.wrapping_add(v2) >= threshold {
                            arena
                                .put(&mut credit, tree, &sk2, &0u64.to_le_bytes())
                                .unwrap();
                            1u64
                        } else {
                            0u64
                        };
                        vars.push(fired);
                        outputs.push(fired);
                    }
                }
                clock_ns += 25;
            }

            // Inject an initial concurrent commit on attempt 0 to trigger partial rollback.
            if repairs_this_txn == 0 {
                let c_tree = rng.random_range(1u64..=2);
                let c_key = rng.random_range(18u8..24);
                let val = Some(rng.random_range(1u64..=100).to_le_bytes().to_vec());
                let _ = store.commit_ops(&[(c_tree, sim_key(c_key).to_vec(), val)]);
            }

            let h1 = store.head_ts();
            let window_h1 = store.window_vec();
            let conflict = tracker.validate_against(&arena, &window_h1.as_slice(), h1);
            let Some(witness) = conflict else {
                assert!(
                    pending_mid_prefix_from_stmt.is_none(),
                    "seed {seed}: kept-prefix key modified in (h1, h2] must NEVER validate clean"
                );
                let commit_ts = store.commit_arena(&arena);
                if repairs_this_txn > 0 {
                    total_repaired_commits += 1;
                }
                break Some(commit_ts);
            };
            if let Some(prev_from) = pending_mid_prefix_from_stmt.take() {
                if tracker
                    .earliest_conflicting_stmt(Some(&arena), &witness)
                    .is_some_and(|stmt| stmt < prev_from)
                {
                    total_mid_plan_prefix_caught += 1;
                }
            }

            let plan = tracker.plan_repair(&arena, &witness, &window_h1.as_slice(), h1, clock_ns);
            match plan {
                RepairPlan::PartialRollback(rb) => {
                    assert_eq!(rb.checked_to_ts(), h1);

                    // Inject a concurrent commit strictly BETWEEN `plan_repair(h1)` and
                    // `apply_repair(&rb)`! On half of the rounds, target an actual kept-prefix
                    // read key to stress-test the exact `(h1, h2]` window closed by P2.
                    if rng.random_bool(0.75) {
                        let prefix_hit = if rng.random_bool(0.55) {
                            tracker
                                .read_points()
                                .iter()
                                .find(|rp| rp.stmt_idx < rb.from_stmt())
                                .and_then(|rp| {
                                    tracker
                                        .resolve_read_point(*rp)
                                        .map(|k| (rp.tree, k.to_vec()))
                                })
                        } else {
                            None
                        };
                        let targeted_prefix = prefix_hit.is_some();
                        let (mid_tree, mid_key) = prefix_hit.unwrap_or_else(|| {
                            (
                                rng.random_range(1u64..=2),
                                sim_key(rng.random_range(0u8..24)).to_vec(),
                            )
                        });
                        let mid_val = Some(rng.random_range(1u64..=100).to_le_bytes().to_vec());
                        let h2 = store.commit_ops(&[(mid_tree, mid_key, mid_val)]);
                        assert!(h2 > h1);
                        total_mid_plan_apply_commits += 1;
                        if targeted_prefix {
                            pending_mid_prefix_from_stmt = Some(rb.from_stmt());
                        }
                    }

                    // Apply sealed plan: MUST install `h1` (never `h2`), preserving `(h1, h2]`
                    // validation on the next `validate_against`.
                    tracker.apply_repair(&mut arena, &rb, clock_ns).unwrap();
                    assert_eq!(tracker.effective_snap_ts(), Some(h1));
                    outputs.truncate(rb.truncate_outputs_to() as usize);
                    vars.truncate(usize::from(rb.from_stmt()));
                    cur_snap = rb.checked_to_ts();
                    start_stmt = rb.from_stmt();
                    repairs_this_txn += 1;
                }
                RepairPlan::FullAbort { .. } => {
                    total_aborts += 1;
                    break None;
                }
            }
        };

        if let Some(commit_ts) = committed_ts {
            let pre_commit_state = store.snapshot_map(commit_ts - 1);
            let (expected_state, expected_outputs) =
                execute_serial_oracle(&pre_commit_state, &program);
            let actual_state = store.snapshot_map(commit_ts);
            assert_eq!(
                actual_state, expected_state,
                "SERIALIZABILITY ANOMALY (state mismatch) with mid-plan commit on seed {seed}"
            );
            assert_eq!(
                outputs, expected_outputs,
                "SERIALIZABILITY ANOMALY (output mismatch) with mid-plan commit on seed {seed}"
            );
        }
    }

    assert!(
        total_mid_plan_apply_commits >= 100,
        "non-vacuity: expected >= 100 mid-plan/apply commits, got {total_mid_plan_apply_commits}"
    );
    assert!(
        total_mid_plan_prefix_caught >= 25,
        "non-vacuity: expected >= 25 mid-plan prefix conflicts caught, got {total_mid_plan_prefix_caught}"
    );
    assert!(
        total_repaired_commits >= 50,
        "non-vacuity: expected >= 50 repaired commits, got {total_repaired_commits}"
    );
    assert!(total_aborts > 0);
}
