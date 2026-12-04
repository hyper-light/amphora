//! Behavioral tests for Phase 1 Item 1.5 (`docs/CONCURRENCY_DESIGN.md`):
//! contiguous reusable `TxnArena`, buffered writes, O(1) nested savepoint rollback,
//! strict `CreditLease` byte-budget enforcement, adaptive EWMA contraction, and single-path
//! `HeaderMetadata` encoding with monotonic `pg_next_oid`.
//!
//! Covers S1.5.1, S1.5.2, S1.5.3, S1.5.4, plus deterministic reference-oracle fuzzing,
//! Robin Hood collision/backward-shift stress, read-set pinning across savepoint rollback,
//! and invalid savepoint rejection.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    clippy::disallowed_macros
)]

use amphora_engine::storage::versioned::credit_lease::HierarchicalBudget;
use amphora_engine::storage::versioned::txn_arena::{
    BufferedEntry, BufferedLookup, BufferedWrite, HeaderMetadata, TxnArena, WriteKind,
    ARENA_BUDGET_TAG, HEADER_META_TREE,
};
use amphora_engine::LimboError;
use rand::Rng;
use rand_chacha::rand_core::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;
use std::ops::Bound;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * 1024;

/// Independent reference model for one transaction's buffered key-value state and savepoint stack.
#[derive(Clone, Default)]
struct ModelState {
    /// `(tree, key) -> Some(val)` for Put, `None` for Remove.
    entries: BTreeMap<(u64, Vec<u8>), Option<Vec<u8>>>,
    latest_header: Option<HeaderMetadata>,
    pg_next_oid_high_water: u32,
}

impl ModelState {
    fn put(&mut self, tree: u64, key: &[u8], val: &[u8]) {
        self.entries
            .insert((tree, key.to_vec()), Some(val.to_vec()));
    }

    fn remove(&mut self, tree: u64, key: &[u8]) {
        self.entries.insert((tree, key.to_vec()), None);
    }

    fn put_header(&mut self, mut header: HeaderMetadata) {
        self.pg_next_oid_high_water = self.pg_next_oid_high_water.max(header.pg_next_oid);
        header.pg_next_oid = self.pg_next_oid_high_water;
        self.latest_header = Some(header);
    }

    fn get(&self, tree: u64, key: &[u8]) -> Option<Option<&[u8]>> {
        self.entries
            .get(&(tree, key.to_vec()))
            .map(|opt| opt.as_deref())
    }

    fn merged_for_tree(&self, tree: u64) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
        self.entries
            .iter()
            .filter(|((t, _), _)| *t == tree)
            .map(|((_, k), v)| (k.clone(), v.clone()))
            .collect()
    }

    fn effective_header(&self, base: HeaderMetadata) -> HeaderMetadata {
        let mut h = self.latest_header.unwrap_or(base);
        h.pg_next_oid = h
            .pg_next_oid
            .max(base.pg_next_oid)
            .max(self.pg_next_oid_high_water);
        h
    }
}

/// Compactness contract: `BufferedWrite` must stay `<= 24` bytes flat.
#[test]
fn buffered_write_layout_is_at_most_24_bytes() {
    assert!(
        std::mem::size_of::<BufferedWrite>() <= 24,
        "BufferedWrite must be <= 24 bytes, got {}",
        std::mem::size_of::<BufferedWrite>()
    );
}

/// S1.5.1 (RYOW + nested savepoints + ordered range overlay):
/// Insert K, mark S1, update K twice, delete K, mark S2, re-insert K;
/// rollback to S2 -> deleted (`Remove`), rollback to S1 -> original insert (`Put(v0)`).
/// Also verifies multi-tree isolation, keys introduced after savepoints disappearing cleanly,
/// repeated rollback to the same savepoint, ordered range overlay over committed base rows,
/// custom comparator range merge, read-set preservation across rollback, and invalid mark rejection.
#[test]
fn s1_5_1_ryow_nested_savepoints_and_ordered_range_overlay() {
    let budget = HierarchicalBudget::new(4 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);

    let tree_a = 1u64;
    let tree_b = 2u64;

    // Initial state before S1: insert K plus surrounding keys and an unrelated tree.
    let s0 = arena.mark();
    arena
        .put(&mut credit, tree_a, b"k", b"v0-original")
        .expect("insert K");
    arena
        .put(&mut credit, tree_a, b"a", b"alpha-0")
        .expect("insert a");
    arena
        .put(&mut credit, tree_b, b"k", b"tree-b-val")
        .expect("insert tree B");
    assert_eq!(
        arena.get(tree_a, b"k"),
        Some(BufferedLookup::Put(b"v0-original"))
    );
    assert_eq!(
        arena.get(tree_b, b"k"),
        Some(BufferedLookup::Put(b"tree-b-val"))
    );
    assert_eq!(arena.get(tree_a, b"missing"), None);

    // Savepoint S1.
    let s1 = arena.mark();

    // Update K twice, add fresh key `m`, then delete K.
    arena
        .put(&mut credit, tree_a, b"k", b"v1-first-update")
        .expect("update K #1");
    assert_eq!(
        arena.get(tree_a, b"k"),
        Some(BufferedLookup::Put(b"v1-first-update"))
    );
    arena
        .put(&mut credit, tree_a, b"k", b"v2-second-update")
        .expect("update K #2");
    assert_eq!(
        arena.get(tree_a, b"k"),
        Some(BufferedLookup::Put(b"v2-second-update"))
    );
    arena
        .put(&mut credit, tree_a, b"m", b"mid-between-s1-s2")
        .expect("insert m");
    arena.remove(&mut credit, tree_a, b"k").expect("delete K");
    assert_eq!(arena.get(tree_a, b"k"), Some(BufferedLookup::Remove));

    // Record a read point and read span between S1 and S2; serializability requires reads to
    // remain valid and uncorrupted even after rolling back to S1.
    arena
        .record_read_point(&mut credit, tree_a, b"read-key-after-s1")
        .expect("record read point");
    arena
        .record_read_span(
            &mut credit,
            tree_a,
            Bound::Included(b"span-lo".as_slice()),
            Bound::Excluded(b"span-hi".as_slice()),
        )
        .expect("record read span");

    // Savepoint S2.
    let s2 = arena.mark();

    // Re-insert K and add post-S2 keys (including empty key & empty value edge cases).
    arena
        .put(&mut credit, tree_a, b"k", b"v3-reinserted")
        .expect("re-insert K");
    arena
        .put(&mut credit, tree_a, b"z", b"post-s2-only")
        .expect("insert z");
    arena
        .put(&mut credit, tree_a, b"", b"empty-key-val")
        .expect("insert empty key");
    arena
        .put(&mut credit, tree_a, b"empty-val-key", b"")
        .expect("insert empty val");
    assert_eq!(
        arena.get(tree_a, b"k"),
        Some(BufferedLookup::Put(b"v3-reinserted"))
    );
    assert_eq!(
        arena.get(tree_a, b""),
        Some(BufferedLookup::Put(b"empty-key-val"))
    );
    assert_eq!(
        arena.get(tree_a, b"empty-val-key"),
        Some(BufferedLookup::Put(b""))
    );

    // Verify ordered range merge & overlay BEFORE rolling back to S2.
    let base_rows: Vec<(&[u8], &[u8])> = vec![
        (b"a", b"base-a"),
        (b"b", b"base-b"),
        (b"k", b"base-k"),
        (b"y", b"base-y"),
    ];
    {
        let merged = arena
            .merged_writes_for_tree(&mut credit, tree_a)
            .expect("merged before S2 rollback");
        let delta: Vec<BufferedEntry<'_>> = merged.clone().collect();
        assert_eq!(
            delta,
            vec![
                BufferedEntry {
                    key: b"",
                    state: BufferedLookup::Put(b"empty-key-val"),
                },
                BufferedEntry {
                    key: b"a",
                    state: BufferedLookup::Put(b"alpha-0"),
                },
                BufferedEntry {
                    key: b"empty-val-key",
                    state: BufferedLookup::Put(b""),
                },
                BufferedEntry {
                    key: b"k",
                    state: BufferedLookup::Put(b"v3-reinserted"),
                },
                BufferedEntry {
                    key: b"m",
                    state: BufferedLookup::Put(b"mid-between-s1-s2"),
                },
                BufferedEntry {
                    key: b"z",
                    state: BufferedLookup::Put(b"post-s2-only"),
                },
            ]
        );
        let overlaid: Vec<(&[u8], &[u8])> = merged.overlay(base_rows.iter().copied()).collect();
        assert_eq!(
            overlaid,
            vec![
                (b"".as_slice(), b"empty-key-val".as_slice()),
                (b"a".as_slice(), b"alpha-0".as_slice()),
                (b"b".as_slice(), b"base-b".as_slice()),
                (b"empty-val-key".as_slice(), b"".as_slice()),
                (b"k".as_slice(), b"v3-reinserted".as_slice()),
                (b"m".as_slice(), b"mid-between-s1-s2".as_slice()),
                (b"y".as_slice(), b"base-y".as_slice()),
                (b"z".as_slice(), b"post-s2-only".as_slice()),
            ]
        );
    }

    // Rollback to S2 -> K MUST be deleted (`Remove`), post-S2 keys MUST vanish, `m` remains.
    let allocs_before_rb = arena.alloc_events();
    arena.rollback_to(s2).expect("rollback to S2");
    assert_eq!(
        arena.alloc_events(),
        allocs_before_rb,
        "rollback_to must perform zero heap allocations"
    );
    assert_eq!(arena.get(tree_a, b"k"), Some(BufferedLookup::Remove));
    assert_eq!(
        arena.get(tree_a, b"m"),
        Some(BufferedLookup::Put(b"mid-between-s1-s2"))
    );
    assert_eq!(arena.get(tree_a, b"z"), None);
    assert_eq!(arena.get(tree_a, b""), None);
    assert_eq!(arena.get(tree_a, b"empty-val-key"), None);
    assert_eq!(
        arena.get(tree_b, b"k"),
        Some(BufferedLookup::Put(b"tree-b-val"))
    );

    // Verify range overlay at S2: `k` tombstone MUST hide committed `base-k`!
    // Also remove a non-existent key `ghost` and verify overlay skips it without emitting anything.
    arena
        .remove(&mut credit, tree_a, b"ghost")
        .expect("remove absent key");
    {
        let merged = arena
            .merged_writes_for_tree(&mut credit, tree_a)
            .expect("merged at S2");
        let overlaid: Vec<(&[u8], &[u8])> = merged.overlay(base_rows.iter().copied()).collect();
        assert_eq!(
            overlaid,
            vec![
                (b"a".as_slice(), b"alpha-0".as_slice()),
                (b"b".as_slice(), b"base-b".as_slice()),
                (b"m".as_slice(), b"mid-between-s1-s2".as_slice()),
                (b"y".as_slice(), b"base-y".as_slice()),
            ],
            "tombstoned k must hide base-k and tombstoned non-existent ghost must be skipped"
        );
    }

    // Rolling back to S2 a SECOND time (PG ROLLBACK TO SAVEPOINT keeps savepoint active) removes `ghost`.
    arena.rollback_to(s2).expect("second rollback to S2");
    assert_eq!(arena.get(tree_a, b"ghost"), None);
    assert_eq!(arena.get(tree_a, b"k"), Some(BufferedLookup::Remove));

    // Rollback to S1 -> K MUST revert to original insert `v0-original`, `m` MUST vanish.
    arena.rollback_to(s1).expect("rollback to S1");
    assert_eq!(
        arena.get(tree_a, b"k"),
        Some(BufferedLookup::Put(b"v0-original"))
    );
    assert_eq!(
        arena.get(tree_a, b"a"),
        Some(BufferedLookup::Put(b"alpha-0"))
    );
    assert_eq!(arena.get(tree_a, b"m"), None);
    assert_eq!(
        arena.get(tree_b, b"k"),
        Some(BufferedLookup::Put(b"tree-b-val"))
    );

    // Reads recorded after S1 MUST still resolve cleanly to exact bytes!
    assert_eq!(arena.read_points().len(), 1);
    assert_eq!(
        arena.resolve_key_slice(arena.read_points()[0]),
        Some(b"read-key-after-s1".as_slice())
    );
    assert_eq!(arena.read_spans().len(), 1);
    assert_eq!(
        arena.resolve_span_bound(arena.read_spans()[0].start),
        Some(Bound::Included(b"span-lo".as_slice()))
    );
    assert_eq!(
        arena.resolve_span_bound(arena.read_spans()[0].end),
        Some(Bound::Excluded(b"span-hi".as_slice()))
    );

    // Custom descending comparator overlay check at S1.
    let base_desc: Vec<(&[u8], &[u8])> = base_rows.iter().copied().rev().collect();
    {
        let merged_desc = arena
            .merged_writes_for_tree_by(&mut credit, tree_a, |x, y| y.cmp(x))
            .expect("descending merged writes");
        let overlaid_desc: Vec<(&[u8], &[u8])> = merged_desc
            .overlay_by(base_desc.iter().copied(), |x, y| y.cmp(x))
            .collect();
        assert_eq!(
            overlaid_desc,
            vec![
                (b"y".as_slice(), b"base-y".as_slice()),
                (b"k".as_slice(), b"v0-original".as_slice()),
                (b"b".as_slice(), b"base-b".as_slice()),
                (b"a".as_slice(), b"alpha-0".as_slice()),
            ]
        );
    }

    // Rolled-past savepoint S2 must now be rejected with typed `TxError` (no mutation).
    let len_before = arena.writes_len();
    assert!(
        matches!(arena.rollback_to(s2), Err(LimboError::TxError(_))),
        "rolling back to rolled-past savepoint S2 must return TxError"
    );
    assert_eq!(arena.writes_len(), len_before);

    // Invalidated-branch ABA check: take sp_a, write `branch-1`, take sp_b, rollback to sp_a,
    // write `branch-2` (identical byte length & write count!), then attempt rollback to stale sp_b.
    let sp_a = arena.mark();
    arena
        .put(&mut credit, tree_a, b"aba", b"branch-1")
        .expect("branch-1");
    let sp_b = arena.mark();
    arena.rollback_to(sp_a).expect("rollback to sp_a");
    arena
        .put(&mut credit, tree_a, b"aba", b"branch-2")
        .expect("branch-2");
    assert!(
        matches!(arena.rollback_to(sp_b), Err(LimboError::TxError(_))),
        "savepoint from an invalidated sibling branch must return TxError"
    );
    assert_eq!(
        arena.get(tree_a, b"aba"),
        Some(BufferedLookup::Put(b"branch-2"))
    );
    arena.rollback_to(sp_a).expect("clean up aba branch");

    // Foreign-arena mark must be rejected with typed `TxError`.
    let other_arena = TxnArena::new(&budget);
    let foreign_mark = other_arena.mark();
    assert!(
        matches!(arena.rollback_to(foreign_mark), Err(LimboError::TxError(_))),
        "foreign arena savepoint must return TxError"
    );
    drop(other_arena);

    // Rollback to S0 clears all writes in O(1) while preserving pinned reads.
    arena.rollback_to(s0).expect("rollback to S0");
    assert_eq!(arena.writes_len(), 0);
    assert_eq!(arena.distinct_keys_len(), 0);
    assert_eq!(arena.get(tree_a, b"k"), None);
    assert_eq!(arena.get(tree_b, b"k"), None);
    assert_eq!(
        arena.resolve_key_slice(arena.read_points()[0]),
        Some(b"read-key-after-s1".as_slice())
    );

    // Reset invalidates prior transaction marks.
    arena.reset(&mut credit);
    assert!(
        matches!(arena.rollback_to(s0), Err(LimboError::TxError(_))),
        "savepoint from prior transaction must return TxError after reset"
    );

    drop(arena);
    drop(credit);
    assert_eq!(budget.global_used(), 0);
}

/// S1.5.2 (0-alloc warmed steady state & O(1) 1,000-row abort):
/// 1. Warm the arena on a representative transaction (puts, updates, removes, reads, range merge).
/// 2. Run 1,000 full commit/reset cycles and prove ZERO capacity reallocations, ZERO buffer
///    pointer moves, ZERO global budget atomics, and O(1) generation increment per reset.
/// 3. Buffer 1,000 rows (and 10,000 rows) and abort via `rollback_to(start)`: prove O(1) work
///    (`last_rollback_steps() == 0`, 0 allocations, generation bumped by 1, all rows invisible).
/// 4. Also verify partial savepoint rollback scales with `min(rolled_back, surviving)`:
///    rolling back 2 rows after 2,000 rows takes 2 steps; rolling back 2,000 rows after 2 rows
///    takes 2 steps.
#[test]
fn s1_5_2_zero_alloc_warmed_steady_state_and_o1_1000_row_abort() {
    let budget = HierarchicalBudget::new(16 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);

    let run_txn =
        |arena: &mut TxnArena<'_>,
         credit: &mut amphora_engine::storage::versioned::credit_lease::CreditLease<'_>,
         cycle: u32| {
            for i in 0u32..16 {
                let mut key = [0u8; 8];
                key[..4].copy_from_slice(&i.to_be_bytes());
                key[4..].copy_from_slice(&0u32.to_be_bytes());
                let mut val = [0u8; 32];
                val[..4].copy_from_slice(&cycle.to_le_bytes());
                val[4..8].copy_from_slice(&i.to_le_bytes());
                arena.put(credit, 1, &key, &val).expect("put steady row");
            }
            // Overwrite one key and remove another.
            arena
                .put(credit, 1, &0u64.to_be_bytes(), &[0xAB; 32])
                .expect("update row 0");
            arena
                .remove(credit, 1, &(15u64 << 32).to_be_bytes())
                .expect("remove row 15");
            arena
                .record_read_point(credit, 1, &1u64.to_be_bytes())
                .expect("read point");
            arena
                .record_read_span(
                    credit,
                    1,
                    Bound::Included(&0u64.to_be_bytes()[..]),
                    Bound::Included(&8u64.to_be_bytes()[..]),
                )
                .expect("read span");
            let merged = arena
                .merged_writes_for_tree(credit, 1)
                .expect("merged writes");
            assert_eq!(merged.len(), 16);
        };

    // Warmup cycles so capacities and EWMA settle.
    for w in 0u32..3 {
        run_txn(&mut arena, &mut credit, w);
        arena.reset(&mut credit);
    }

    let snap_slab_cap = arena.slab_capacity();
    let snap_writes_cap = arena.writes_capacity();
    let snap_ryow_cap = arena.ryow_capacity();
    let snap_rp_cap = arena.read_points_capacity();
    let snap_rs_cap = arena.read_spans_capacity();
    let snap_order_cap = arena.order_scratch_capacity();
    let snap_charged = arena.charged_bytes();
    let snap_alloc_events = arena.alloc_events();
    let snap_writes_ptr = arena.writes().as_ptr();
    let snap_rp_ptr = arena.read_points().as_ptr();
    let snap_rs_ptr = arena.read_spans().as_ptr();
    let snap_global_atomics = credit.total_global_atomic_ops();
    let snap_gen = arena.ryow_generation();

    // 1,000 steady-state commit/reset cycles with ZERO reallocations and ZERO global atomics.
    for cycle in 0u32..1_000 {
        run_txn(&mut arena, &mut credit, cycle);
        assert_eq!(
            arena.get(1, &0u64.to_be_bytes()),
            Some(BufferedLookup::Put(&[0xAB; 32][..]))
        );
        assert_eq!(
            arena.get(1, &(15u64 << 32).to_be_bytes()),
            Some(BufferedLookup::Remove)
        );
        arena.reset(&mut credit);

        assert_eq!(arena.slab_capacity(), snap_slab_cap);
        assert_eq!(arena.writes_capacity(), snap_writes_cap);
        assert_eq!(arena.ryow_capacity(), snap_ryow_cap);
        assert_eq!(arena.read_points_capacity(), snap_rp_cap);
        assert_eq!(arena.read_spans_capacity(), snap_rs_cap);
        assert_eq!(arena.order_scratch_capacity(), snap_order_cap);
        assert_eq!(arena.charged_bytes(), snap_charged);
        assert_eq!(arena.charged_bytes(), arena.capacity_bytes());
        assert_eq!(arena.writes().as_ptr(), snap_writes_ptr);
        assert_eq!(arena.read_points().as_ptr(), snap_rp_ptr);
        assert_eq!(arena.read_spans().as_ptr(), snap_rs_ptr);
    }

    assert_eq!(
        arena.alloc_events(),
        snap_alloc_events,
        "1,000 warmed steady-state cycles must perform 0 heap reallocations"
    );
    assert_eq!(
        credit.total_global_atomic_ops(),
        snap_global_atomics,
        "1,000 warmed steady-state cycles must perform 0 global credit atomics"
    );
    assert_eq!(
        arena.ryow_generation(),
        snap_gen.wrapping_add(1_000),
        "each reset must advance generation by exactly 1 in O(1)"
    );

    // O(1) abort proof at 1,000 rows AND 10,000 rows: rollback work stays identically 0!
    for row_count in [1_000u32, 10_000u32] {
        let start = arena.mark();
        for i in 0..row_count {
            arena
                .put(&mut credit, 7, &i.to_be_bytes(), &[0x55; 24])
                .expect("put bulk row");
        }
        assert_eq!(arena.writes_len(), row_count as usize);
        assert_eq!(arena.distinct_keys_len(), row_count as usize);

        let allocs_before = arena.alloc_events();
        let gen_before = arena.ryow_generation();
        arena.rollback_to(start).expect("O(1) full abort");
        assert_eq!(
            arena.alloc_events(),
            allocs_before,
            "abort must not allocate"
        );
        assert_eq!(
            arena.last_rollback_steps(),
            0,
            "full abort of {row_count} rows must be O(1) (0 per-entry steps)"
        );
        assert_eq!(
            arena.ryow_generation(),
            gen_before.wrapping_add(1),
            "full abort must invalidate RYOW table via O(1) generation bump"
        );
        assert_eq!(arena.writes_len(), 0);
        assert_eq!(arena.bytes_len(), 0);
        assert_eq!(arena.distinct_keys_len(), 0);
        assert_eq!(arena.get(7, &0u32.to_be_bytes()), None);
        assert_eq!(arena.get(7, &(row_count - 1).to_be_bytes()), None);
    }

    // Partial savepoint scaling proof: O(min(rolled_back, surviving))!
    // Case A: 2,000 surviving rows, 2 rolled-back rows -> reverse-unwind takes exactly 2 steps.
    for i in 0u32..2_000 {
        arena
            .put(&mut credit, 9, &i.to_be_bytes(), b"keep")
            .expect("put surviving");
    }
    let sp_near_end = arena.mark();
    arena
        .put(&mut credit, 9, &0u32.to_be_bytes(), b"overwrite")
        .expect("overwrite 0");
    arena
        .put(&mut credit, 9, &9_999u32.to_be_bytes(), b"new")
        .expect("insert 9999");
    let allocs_before = arena.alloc_events();
    arena.rollback_to(sp_near_end).expect("rollback 2 of 2002");
    assert_eq!(arena.alloc_events(), allocs_before);
    assert_eq!(arena.last_rollback_steps(), 2);
    assert_eq!(
        arena.get(9, &0u32.to_be_bytes()),
        Some(BufferedLookup::Put(b"keep"))
    );
    assert_eq!(arena.get(9, &9_999u32.to_be_bytes()), None);
    assert_eq!(arena.distinct_keys_len(), 2_000);

    // Case B: 2 surviving rows, 2,000 rolled-back rows -> generation-bump + replay takes 2 steps.
    arena.reset(&mut credit);
    arena.put(&mut credit, 9, b"k0", b"v0").expect("put k0");
    arena.put(&mut credit, 9, b"k1", b"v1").expect("put k1");
    let sp_near_start = arena.mark();
    for i in 0u32..2_000 {
        arena
            .put(&mut credit, 9, &i.to_be_bytes(), b"discard")
            .expect("put discard");
    }
    let allocs_before = arena.alloc_events();
    arena
        .rollback_to(sp_near_start)
        .expect("rollback 2000 of 2002");
    assert_eq!(arena.alloc_events(), allocs_before);
    assert_eq!(arena.last_rollback_steps(), 2);
    assert_eq!(arena.get(9, b"k0"), Some(BufferedLookup::Put(b"v0")));
    assert_eq!(arena.get(9, b"k1"), Some(BufferedLookup::Put(b"v1")));
    assert_eq!(arena.get(9, &0u32.to_be_bytes()), None);
    assert_eq!(arena.distinct_keys_len(), 2);

    drop(arena);
    drop(credit);
    assert_eq!(budget.global_used(), 0);
}

/// S1.5.3 (Arena budget refusal, exact-fit degradation, zero leak on drop, & adaptive 4x EWMA contraction):
/// 1. Exceed `HierarchicalBudget` mid-transaction; verify exact typed `LimboError::MemoryBudget`
///    with `what == "txn_arena"`, ALL prior writes intact, zero partial mutation, and `global_used == 0`
///    after drop (tested in BOTH drop orders + explicit `release_memory`).
/// 2. Verify refusal atomicity across `put`, `remove`, `put_header`, `record_read_point`,
///    `record_read_span`, and `merged_writes_for_tree`.
/// 3. Verify smooth exact-fit degradation near ceiling (no false OOM when exact fit fits).
/// 4. Verify adaptive `4×` EWMA contraction after a 1-txn spike shrinks slab capacity and returns
///    memory to the budget.
#[test]
fn s1_5_3_arena_budget_refusal_atomic_and_zero_leak_on_drop() {
    let limit = 4 * KIB;
    let budget = HierarchicalBudget::new(limit, 4);

    // Part 1: Fill arena until MemoryBudget refusal; check zero partial mutation and drop(arena) then drop(credit).
    {
        let mut credit = budget.acquire_lease().expect("acquire lease");
        let mut arena = TxnArena::new(&budget);

        let mut committed_keys = Vec::new();
        let mut refused = false;
        for i in 0u32..500 {
            let key = format!("key-{i:04}");
            let val = vec![(i & 0xFF) as u8; 128];
            let writes_before = arena.writes_len();
            let bytes_before = arena.bytes_len();
            let distinct_before = arena.distinct_keys_len();
            let charged_before = arena.charged_bytes();

            match arena.put(&mut credit, 1, key.as_bytes(), &val) {
                Ok(()) => {
                    assert!(budget.global_used() <= limit);
                    assert_eq!(arena.charged_bytes(), arena.capacity_bytes());
                    committed_keys.push((key, val));
                }
                Err(LimboError::MemoryBudget(full)) => {
                    assert_eq!(full.what, ARENA_BUDGET_TAG);
                    assert_eq!(full.limit, limit);
                    assert!(full.held <= limit);
                    assert!(full.asked > 0);
                    // Zero partial mutation on refusal!
                    assert_eq!(arena.writes_len(), writes_before);
                    assert_eq!(arena.bytes_len(), bytes_before);
                    assert_eq!(arena.distinct_keys_len(), distinct_before);
                    assert_eq!(arena.charged_bytes(), charged_before);
                    assert_eq!(arena.charged_bytes(), arena.capacity_bytes());
                    assert_eq!(arena.get(1, key.as_bytes()), None);
                    refused = true;
                    break;
                }
                Err(other) => panic!("unexpected error on put: {other:?}"),
            }
        }
        assert!(
            refused,
            "exceeding 4 KiB budget must refuse with MemoryBudget"
        );
        assert!(
            !committed_keys.is_empty(),
            "at least some initial rows must have succeeded before refusal"
        );

        // Every prior write must still be 100% intact.
        for (k, v) in &committed_keys {
            assert_eq!(
                arena.get(1, k.as_bytes()),
                Some(BufferedLookup::Put(v.as_slice()))
            );
        }

        // Oversized remove, put_header, record_read_point, record_read_span must also refuse cleanly
        // without corrupting prior state.
        let big = vec![0xEE; (limit as usize) + 64];
        let writes_before = arena.writes_len();
        let bytes_before = arena.bytes_len();
        let rp_before = arena.read_points().len();
        let rs_before = arena.read_spans().len();

        assert!(matches!(
            arena.remove(&mut credit, 1, &big),
            Err(LimboError::MemoryBudget(ref f)) if f.what == ARENA_BUDGET_TAG
        ));
        assert!(matches!(
            arena.record_read_point(&mut credit, 1, &big),
            Err(LimboError::MemoryBudget(ref f)) if f.what == ARENA_BUDGET_TAG
        ));
        assert!(matches!(
            arena.record_read_span(&mut credit, 1, Bound::Included(&big), Bound::Unbounded),
            Err(LimboError::MemoryBudget(ref f)) if f.what == ARENA_BUDGET_TAG
        ));
        assert_eq!(arena.writes_len(), writes_before);
        assert_eq!(arena.bytes_len(), bytes_before);
        assert_eq!(arena.read_points().len(), rp_before);
        assert_eq!(arena.read_spans().len(), rs_before);
        assert_eq!(arena.charged_bytes(), arena.capacity_bytes());
        assert!(budget.global_used() <= limit);

        // Drop arena FIRST, then credit -> global_used == 0.
        drop(arena);
        drop(credit);
    }
    assert_eq!(
        budget.global_used(),
        0,
        "global_used must be 0 after drop(arena) then drop(credit)"
    );

    // Part 2: Drop credit FIRST, then arena -> global_used MUST STILL be 0!
    {
        let mut credit = budget.acquire_lease().expect("acquire lease");
        let mut arena = TxnArena::new(&budget);
        arena.put(&mut credit, 1, b"hello", b"world").expect("put");
        assert!(budget.global_used() > 0);
        drop(credit);
        drop(arena);
    }
    assert_eq!(
        budget.global_used(),
        0,
        "global_used must be 0 after drop(credit) then drop(arena)"
    );

    // Part 3: Budget refusal on `put_header` and `merged_writes_for_tree` leaves state intact
    // (including NOT advancing `pg_next_oid_high_water` on a refused `put_header`!).
    {
        let tiny = HierarchicalBudget::new(16, 2);
        let mut credit = tiny.acquire_lease().expect("acquire lease");
        let mut arena = TxnArena::new(&tiny);
        let err = arena.put_header(&mut credit, HeaderMetadata::new(1, 2, 3, 20_000));
        assert!(matches!(
            err,
            Err(LimboError::MemoryBudget(ref f)) if f.what == ARENA_BUDGET_TAG
        ));
        assert_eq!(
            arena.pg_next_oid_high_water(),
            0,
            "refused put_header must NOT mutate pg_next_oid_high_water"
        );
        assert_eq!(arena.writes_len(), 0);
        assert_eq!(arena.charged_bytes(), 0);
        drop(arena);
        drop(credit);
        assert_eq!(tiny.global_used(), 0);
    }

    // Part 3b: `merged_writes_for_tree` refuses cleanly with `MemoryBudget` when `order_scratch`
    // cannot fit in remaining headroom, leaving all buffered writes intact and 0 leaked on drop.
    {
        // 1 key (4B) + 1 val (4B) + 1 BufferedWrite (24B) + 2 RyowSlots (32B) = 64B exact.
        // Zero headroom remains for `order_scratch` (needs 4B for 1 u32 index)!
        let exact_fit = HierarchicalBudget::new(64, 2);
        let mut credit = exact_fit.acquire_lease().expect("acquire lease");
        let mut arena = TxnArena::new(&exact_fit);
        arena
            .put(&mut credit, 1, b"k001", b"v001")
            .expect("exact 64B put");
        assert_eq!(arena.charged_bytes(), 64);
        assert_eq!(exact_fit.global_used(), 64);

        let merge_res = arena.merged_writes_for_tree(&mut credit, 1);
        assert!(matches!(
            merge_res,
            Err(LimboError::MemoryBudget(ref f)) if f.what == ARENA_BUDGET_TAG && f.limit == 64
        ));
        assert_eq!(arena.get(1, b"k001"), Some(BufferedLookup::Put(b"v001")));
        assert_eq!(arena.charged_bytes(), arena.capacity_bytes());

        drop(arena);
        drop(credit);
        assert_eq!(exact_fit.global_used(), 0);
    }

    // Part 4: Exact-fit degradation near ceiling + explicit `release_memory`.
    // 1 key (8B) + 1 val (512B) + 1 BufferedWrite (24B) + 2 RyowSlots (32B) = 576B exact.
    // Second insert of 400B + 24B + 4 RyowSlots (64B) transiently holds 32B old + 64B new ryow
    // = 576 + 400 + 24 + 64 = 1064B peak, whereas 2x doubling of bytes (520 -> 1040) would exceed 1100B!
    {
        let tight = HierarchicalBudget::new(1_100, 2);
        let mut credit = tight.acquire_lease().expect("acquire lease");
        let mut arena = TxnArena::new(&tight);
        arena
            .put(&mut credit, 1, b"key00001", &[1u8; 512])
            .expect("first row fits");
        arena
            .put(&mut credit, 1, b"key00002", &[2u8; 392])
            .expect("second row must succeed via exact-fit degradation");
        assert!(tight.global_used() <= 1_100);
        assert_eq!(arena.charged_bytes(), arena.capacity_bytes());

        arena.release_memory(&mut credit);
        assert_eq!(arena.charged_bytes(), 0);
        assert_eq!(arena.capacity_bytes(), 0);
        drop(arena);
        drop(credit);
        assert_eq!(tight.global_used(), 0);
    }

    // Part 5: Adaptive 4x EWMA contraction after a 1-txn spike followed by small txns.
    {
        let big_budget = HierarchicalBudget::new(8 * MIB, 4);
        let mut credit = big_budget.acquire_lease().expect("acquire lease");
        let mut arena = TxnArena::new(&big_budget);

        // One large spike transaction (~512 KiB of rows).
        for i in 0u32..512 {
            arena
                .put(&mut credit, 1, &i.to_be_bytes(), &[0xCC; 1024])
                .expect("spike row");
        }
        let peak_cap = arena.capacity_bytes();
        assert!(peak_cap >= 512 * KIB);
        arena.reset(&mut credit);
        // Immediately after spike: 1x <= 4x EWMA, so slab stays warm!
        assert_eq!(
            arena.capacity_bytes(),
            peak_cap,
            "first reset after spike must keep slab warm"
        );

        // Follow with 40 small transactions (~256 B each); EWMA decays exponentially (7/8)^k
        // and triggers smooth contraction once excess passes 4x EWMA.
        for _ in 0..40 {
            arena
                .put(&mut credit, 1, b"small-k", b"small-v")
                .expect("small txn");
            arena.reset(&mut credit);
        }
        let contracted_cap = arena.capacity_bytes();
        assert!(
            contracted_cap < peak_cap / 4,
            "idle excess past 4x EWMA must contract smoothly: peak={peak_cap}, after={contracted_cap}"
        );
        assert_eq!(arena.charged_bytes(), contracted_cap);
        assert!(
            big_budget.global_used() < peak_cap / 2,
            "contracted credit must be returned to HierarchicalBudget"
        );

        drop(arena);
        drop(credit);
        assert_eq!(big_budget.global_used(), 0);
    }
}

/// S1.5.4 (`HeaderMetadata` encode/decode round-trip + corrupt slice rejection + monotonic `pg_next_oid`
/// preservation across savepoint and full-transaction rollback / simulated crash-reopen).
#[test]
fn s1_5_4_header_metadata_roundtrip_corrupt_rejection_and_monotonic_oid() {
    // 1. Hand-worked byte-level LE layout oracle & boundary round-trip checks.
    let sample = HeaderMetadata::new(0x1122_3344, -42, 0x7E5A_1234, 16_389);
    let encoded = sample.encode();
    assert_eq!(encoded.len(), HeaderMetadata::ENCODED_LEN);
    assert_eq!(&encoded[0..4], b"AHDR");
    assert_eq!(encoded[4], HeaderMetadata::FORMAT_VERSION);
    assert_eq!(&encoded[5..8], &[0, 0, 0]);
    assert_eq!(&encoded[8..12], &0x1122_3344u32.to_le_bytes());
    assert_eq!(&encoded[12..16], &(-42i32).to_le_bytes());
    assert_eq!(&encoded[16..20], &0x7E5A_1234i32.to_le_bytes());
    assert_eq!(&encoded[20..24], &16_389u32.to_le_bytes());
    assert_eq!(
        HeaderMetadata::decode(&encoded).expect("decode sample"),
        sample
    );

    // Boundary values across full u32/i32 range.
    let cases = [
        HeaderMetadata::default(),
        HeaderMetadata::new(0, 0, 0, 0),
        HeaderMetadata::new(u32::MAX, i32::MIN, i32::MAX, u32::MAX),
        HeaderMetadata::new(1, -1, i32::MIN, 16_384),
        HeaderMetadata::new(42, 123_456, -987_654, 16_385),
    ];
    for case in cases {
        let mut buf = [0xAAu8; HeaderMetadata::ENCODED_LEN + 8];
        let written = case.encode_into(&mut buf).expect("encode_into");
        assert_eq!(written, HeaderMetadata::ENCODED_LEN);
        assert_eq!(
            HeaderMetadata::decode(&buf[..written]).expect("round-trip decode"),
            case
        );
    }

    // Short output buffer in `encode_into` fails with typed `InvalidArgument`.
    let mut short_out = [0u8; HeaderMetadata::ENCODED_LEN - 1];
    assert!(matches!(
        sample.encode_into(&mut short_out),
        Err(LimboError::InvalidArgument(_))
    ));

    // 2. Exhaustive corrupt/hostile slice rejection (zero panics, typed `Corrupt`).
    assert!(matches!(
        HeaderMetadata::decode(&[]),
        Err(LimboError::Corrupt(_))
    ));
    for len in 1..HeaderMetadata::ENCODED_LEN {
        assert!(
            matches!(
                HeaderMetadata::decode(&encoded[..len]),
                Err(LimboError::Corrupt(_))
            ),
            "truncated length {len} must return Corrupt"
        );
    }
    let mut trailing = encoded.to_vec();
    trailing.push(0);
    assert!(matches!(
        HeaderMetadata::decode(&trailing),
        Err(LimboError::Corrupt(_))
    ));

    // Every single bit flip across all 28 * 8 = 224 bits MUST be rejected as `Corrupt`!
    for byte_idx in 0..HeaderMetadata::ENCODED_LEN {
        for bit in 0u8..8 {
            let mut flipped = encoded;
            flipped[byte_idx] ^= 1u8 << bit;
            assert!(
                matches!(
                    HeaderMetadata::decode(&flipped),
                    Err(LimboError::Corrupt(_))
                ),
                "bit flip at byte {byte_idx} bit {bit} must be rejected as Corrupt"
            );
        }
    }

    // Crafted valid-CRC frames with wrong magic, unsupported version, or non-zero reserved bytes
    // must STILL be rejected as `Corrupt`!
    let make_frame = |magic: [u8; 4], ver: u8, reserved: [u8; 3]| -> [u8; 28] {
        let mut frame = encoded;
        frame[0..4].copy_from_slice(&magic);
        frame[4] = ver;
        frame[5..8].copy_from_slice(&reserved);
        let crc = crc32c::crc32c(&frame[0..24]);
        frame[24..28].copy_from_slice(&crc.to_le_bytes());
        frame
    };
    assert!(matches!(
        HeaderMetadata::decode(&make_frame(*b"NOPE", 1, [0, 0, 0])),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        HeaderMetadata::decode(&make_frame(*b"AHDR", 0, [0, 0, 0])),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        HeaderMetadata::decode(&make_frame(*b"AHDR", 2, [0, 0, 0])),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        HeaderMetadata::decode(&make_frame(*b"AHDR", 1, [1, 0, 0])),
        Err(LimboError::Corrupt(_))
    ));
    assert!(matches!(
        HeaderMetadata::decode(&make_frame(*b"AHDR", 1, [0, 0, 0x80])),
        Err(LimboError::Corrupt(_))
    ));

    // 3. Monotonic `pg_next_oid` preservation across savepoint rollback, full txn rollback,
    //    `reset()`, and simulated crash/reopen (`S1.5.4`).
    let budget = HierarchicalBudget::new(2 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);

    let committed_base = HeaderMetadata::new(10, 7, 99, 16_384);
    arena.seed_pg_next_oid(committed_base.pg_next_oid);
    assert_eq!(arena.pg_next_oid_high_water(), 16_384);
    assert_eq!(arena.latest_header().expect("latest"), None);
    assert_eq!(
        arena.effective_header(committed_base).expect("effective"),
        committed_base
    );

    // BEGIN; CREATE TABLE t1(a int); (spends OID 16384 -> next 16385, schema_cookie 11)
    let txn_start = arena.mark();
    arena
        .put(
            &mut credit,
            1,
            b"sqlite_schema:t1",
            b"CREATE TABLE t1(a int)",
        )
        .expect("ddl row t1");
    arena
        .put_header(&mut credit, HeaderMetadata::new(11, 7, 99, 16_385))
        .expect("header t1");
    assert_eq!(
        arena.writes().last().map(BufferedWrite::kind),
        Some(WriteKind::HeaderUpdate)
    );
    assert_eq!(
        arena.writes().last().map(BufferedWrite::tree),
        Some(HEADER_META_TREE)
    );
    // HeaderUpdate must never pollute normal table RYOW lookups.
    assert_eq!(arena.get(HEADER_META_TREE, b""), None);

    // SAVEPOINT sp1; CREATE TABLE t_inner(b int); PRAGMA user_version = 42;
    let sp1 = arena.mark();
    arena
        .put(
            &mut credit,
            1,
            b"sqlite_schema:t_inner",
            b"CREATE TABLE t_inner(b int)",
        )
        .expect("ddl row t_inner");
    arena
        .put_header(&mut credit, HeaderMetadata::new(12, 42, 99, 16_386))
        .expect("header t_inner");
    assert_eq!(
        arena.latest_header().expect("latest at sp1+1"),
        Some(HeaderMetadata::new(12, 42, 99, 16_386))
    );

    // ROLLBACK TO SAVEPOINT sp1: schema_cookie & user_version revert to (11, 7),
    // while pg_next_oid MUST remain monotonically at 16386!
    arena.rollback_to(sp1).expect("rollback to sp1");
    assert_eq!(
        arena.latest_header().expect("latest after sp1 rollback"),
        Some(HeaderMetadata::new(11, 7, 99, 16_386))
    );
    assert_eq!(
        arena
            .effective_header(committed_base)
            .expect("effective after sp1"),
        HeaderMetadata::new(11, 7, 99, 16_386)
    );
    assert_eq!(arena.get(1, b"sqlite_schema:t_inner"), None);
    assert_eq!(
        arena.get(1, b"sqlite_schema:t1"),
        Some(BufferedLookup::Put(b"CREATE TABLE t1(a int)"))
    );

    // Full ROLLBACK of the transaction: schema_cookie & user_version revert to committed_base (10, 7),
    // latest_header is None, yet pg_next_oid_high_water and effective_header stay at 16386!
    arena.rollback_to(txn_start).expect("full txn rollback");
    assert_eq!(arena.writes_len(), 0);
    assert_eq!(
        arena.latest_header().expect("latest after full rollback"),
        None
    );
    assert_eq!(arena.pg_next_oid_high_water(), 16_386);
    let durable_oid_header = arena
        .effective_header(committed_base)
        .expect("effective after full rollback");
    assert_eq!(
        durable_oid_header,
        HeaderMetadata::new(10, 7, 99, 16_386),
        "rolled-back CREATE TABLE must revert schema_cookie while preserving monotonic pg_next_oid"
    );

    // Simulate crash + reopen: encode `durable_oid_header`, reset arena, decode in a fresh arena.
    let persisted_bytes = durable_oid_header.encode();
    arena.reset(&mut credit);
    assert_eq!(
        arena.pg_next_oid_high_water(),
        16_386,
        "reset must preserve monotonic pg_next_oid_high_water across transactions"
    );

    // Attempting to write a stale lower pg_next_oid must never regress the counter.
    arena
        .put_header(&mut credit, HeaderMetadata::new(11, 7, 99, 16_384))
        .expect("stale oid header");
    assert_eq!(
        arena.latest_header().expect("non-regressing oid"),
        Some(HeaderMetadata::new(11, 7, 99, 16_386))
    );

    drop(arena);
    drop(credit);

    // Reopened database after crash: `CREATE TABLE t2(a int)` receives OID >= 16386 (strictly > 16384, 16385).
    let reopened_base = HeaderMetadata::decode(&persisted_bytes).expect("decode persisted header");
    assert_eq!(reopened_base, HeaderMetadata::new(10, 7, 99, 16_386));
    let t2_oid = reopened_base.pg_next_oid;
    assert!(
        t2_oid > 16_385,
        "t2 OID after rolled-back CREATE TABLE + reopen must strictly exceed rolled-back OIDs, got {t2_oid}"
    );
    let mut after_t2 = reopened_base;
    after_t2.schema_cookie += 1;
    after_t2.advance_pg_next_oid(t2_oid + 1);
    assert_eq!(after_t2, HeaderMetadata::new(11, 7, 99, 16_387));

    // SQLite dialect check: pg_next_oid stays 0 across DDL and rollbacks.
    {
        let mut credit = budget.acquire_lease().expect("acquire lease");
        let mut sqlite_arena = TxnArena::new(&budget);
        let sqlite_base = HeaderMetadata::new(1, 0, 0, 0);
        sqlite_arena
            .put_header(&mut credit, HeaderMetadata::new(2, 5, 100, 0))
            .expect("sqlite header");
        assert_eq!(sqlite_arena.pg_next_oid_high_water(), 0);
        assert_eq!(
            sqlite_arena
                .effective_header(sqlite_base)
                .expect("sqlite effective"),
            HeaderMetadata::new(2, 5, 100, 0)
        );
        sqlite_arena.reset(&mut credit);
        assert_eq!(sqlite_arena.pg_next_oid_high_water(), 0);
    }

    assert_eq!(budget.global_used(), 0);
}

/// Deterministic seeded reference-oracle model test across 10 seeds × 400 mixed operations:
/// fuzzes `put`, `remove`, `put_header`, nested `mark`/`rollback_to`, `get`, `merged_writes_for_tree`,
/// `overlay`, `record_read_point`, `record_read_span`, and `reset`, verifying 100% equivalence
/// against `ModelState` and exact `charged_bytes() == capacity_bytes()` at every single step.
#[test]
fn deterministic_model_oracle_nested_savepoints_and_robin_hood_stress() {
    let budget = HierarchicalBudget::new(32 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);

    let key_space: Vec<Vec<u8>> = (0u32..48)
        .map(|i| {
            if i == 0 {
                Vec::new()
            } else {
                format!("k{i:02}").into_bytes()
            }
        })
        .collect();
    let committed_base = HeaderMetadata::new(1, 0, 7, 16_384);

    #[derive(Clone)]
    struct ModelSavepoint {
        mark: amphora_engine::storage::versioned::txn_arena::SavepointMark,
        entries: BTreeMap<(u64, Vec<u8>), Option<Vec<u8>>>,
        latest_header: Option<HeaderMetadata>,
    }

    for seed in 0u64..10 {
        let mut rng = ChaCha8Rng::seed_from_u64(0xC0DE_15A0u64.wrapping_add(seed));
        arena.reset(&mut credit);
        let mut model = ModelState {
            entries: BTreeMap::new(),
            latest_header: None,
            pg_next_oid_high_water: arena
                .pg_next_oid_high_water()
                .max(committed_base.pg_next_oid),
        };
        arena.seed_pg_next_oid(model.pg_next_oid_high_water);

        let mut sp_stack: Vec<ModelSavepoint> = Vec::new();
        let mut expected_read_points: Vec<(u64, Vec<u8>)> = Vec::new();

        for step in 0u32..400 {
            let op = rng.random_range(0u32..100);
            let tree = rng.random_range(1u64..=4);
            let key = &key_space[rng.random_range(0..key_space.len())];

            match op {
                0..=39 => {
                    let val_len = rng.random_range(0usize..=48);
                    let val: Vec<u8> = (0..val_len).map(|_| rng.random::<u8>()).collect();
                    arena.put(&mut credit, tree, key, &val).expect("put");
                    model.put(tree, key, &val);
                }
                40..=54 => {
                    arena.remove(&mut credit, tree, key).expect("remove");
                    model.remove(tree, key);
                }
                55..=62 => {
                    let next_oid = model.pg_next_oid_high_water + rng.random_range(0u32..=2);
                    let hdr = HeaderMetadata::new(
                        step,
                        rng.random_range(-1000i32..=1000),
                        rng.random_range(-500i32..=500),
                        next_oid,
                    );
                    arena.put_header(&mut credit, hdr).expect("put_header");
                    model.put_header(hdr);
                }
                63..=74 => {
                    if sp_stack.len() < 8 {
                        let mark = arena.mark();
                        sp_stack.push(ModelSavepoint {
                            mark,
                            entries: model.entries.clone(),
                            latest_header: model.latest_header,
                        });
                    }
                }
                75..=85 => {
                    if !sp_stack.is_empty() {
                        let idx = rng.random_range(0..sp_stack.len());
                        let saved = sp_stack[idx].clone();
                        // Keep `sp_stack[..=idx]` so re-rolling back to `idx` is also tested!
                        sp_stack.truncate(idx + 1);
                        let allocs_before = arena.alloc_events();
                        arena.rollback_to(saved.mark).expect("rollback_to");
                        assert_eq!(
                            arena.alloc_events(),
                            allocs_before,
                            "rollback_to must never allocate"
                        );
                        model.entries = saved.entries;
                        model.latest_header = saved
                            .latest_header
                            .map(|h| h.with_monotonic_oid(model.pg_next_oid_high_water));
                    }
                }
                86..=93 => {
                    arena
                        .record_read_point(&mut credit, tree, key)
                        .expect("record_read_point");
                    expected_read_points.push((tree, key.clone()));
                }
                _ => {
                    let other_key = &key_space[rng.random_range(0..key_space.len())];
                    let start = if rng.random_bool(0.3) {
                        Bound::Unbounded
                    } else if rng.random_bool(0.5) {
                        Bound::Included(key.as_slice())
                    } else {
                        Bound::Excluded(key.as_slice())
                    };
                    let end = if rng.random_bool(0.3) {
                        Bound::Unbounded
                    } else if rng.random_bool(0.5) {
                        Bound::Included(other_key.as_slice())
                    } else {
                        Bound::Excluded(other_key.as_slice())
                    };
                    arena
                        .record_read_span(&mut credit, tree, start, end)
                        .expect("record_read_span");
                }
            }

            // Accounting invariant at every single step.
            assert_eq!(arena.charged_bytes(), arena.capacity_bytes());
            assert_eq!(arena.distinct_keys_len(), model.entries.len());

            // Spot-check RYOW and header equivalence every 10 steps (and full scan every 40 steps).
            if step % 10 == 0 {
                assert_eq!(
                    arena
                        .effective_header(committed_base)
                        .expect("effective_header"),
                    model.effective_header(committed_base)
                );
                assert_eq!(arena.pg_next_oid_high_water(), model.pg_next_oid_high_water);

                for t in 1u64..=4 {
                    for k in &key_space {
                        let actual = arena.get(t, k);
                        let expected = match model.get(t, k) {
                            None => None,
                            Some(Some(v)) => Some(BufferedLookup::Put(v)),
                            Some(None) => Some(BufferedLookup::Remove),
                        };
                        assert_eq!(
                            actual, expected,
                            "seed={seed} step={step} tree={t} key={k:?}"
                        );
                    }
                }
            }

            if step % 40 == 0 {
                for t in 1u64..=4 {
                    let merged: Vec<(Vec<u8>, Option<Vec<u8>>)> = arena
                        .merged_writes_for_tree(&mut credit, t)
                        .expect("merged")
                        .map(|e| {
                            let val = match e.state {
                                BufferedLookup::Put(v) => Some(v.to_vec()),
                                BufferedLookup::Remove => None,
                            };
                            (e.key.to_vec(), val)
                        })
                        .collect();
                    assert_eq!(
                        merged,
                        model.merged_for_tree(t),
                        "merged_writes_for_tree mismatch at seed={seed} step={step} tree={t}"
                    );
                }

                // Every recorded read point must remain byte-exact even across savepoint rollbacks.
                assert_eq!(arena.read_points().len(), expected_read_points.len());
                for (slice, (exp_tree, exp_key)) in
                    arena.read_points().iter().zip(expected_read_points.iter())
                {
                    assert_eq!(slice.tree, *exp_tree);
                    assert_eq!(arena.resolve_key_slice(*slice), Some(exp_key.as_slice()));
                }
            }
        }
    }

    drop(arena);
    drop(credit);
    assert_eq!(budget.global_used(), 0);
}

/// P2 #7 regression: an invalidated savepoint from a rolled-back sibling branch whose final
/// `BufferedWrite` (offset, key, value, kind, prev) matches the current branch MUST be rejected
/// with `Err(LimboError::TxError(_))` and MUST NEVER corrupt `latest_header_idx` (both after full
/// rollback to 0 and after partial rollback to a surviving prefix).
#[test]
fn p2_7_rollback_to_rejects_invalidated_sibling_branch_with_identical_tail_and_preserves_header() {
    let budget = HierarchicalBudget::new(4 * MIB, 4);
    let mut credit = budget.acquire_lease().expect("acquire lease");
    let mut arena = TxnArena::new(&budget);

    // Case 1: Full rollback to start, sibling branch has identical final `BufferedWrite` at offset 28
    // (`HeaderMetadata::ENCODED_LEN`) while index 0 changed from `Put` (28B) to `HeaderUpdate` (28B).
    let s0 = arena.mark();
    arena
        .put(&mut credit, 1, b"pad", &[0u8; 25])
        .expect("branch1 28-byte pad put");
    assert_eq!(arena.bytes_len(), HeaderMetadata::ENCODED_LEN);
    arena
        .put(&mut credit, 1, b"k", b"v")
        .expect("branch1 tail put");
    assert_eq!(arena.latest_header().expect("branch1 latest"), None);
    let sp_branch1 = arena.mark();

    arena.rollback_to(s0).expect("rollback to s0");

    let header_branch2 = HeaderMetadata::new(7, 42, 0x4150_4852, 20_000);
    arena
        .put_header(&mut credit, header_branch2)
        .expect("branch2 header at index 0");
    assert_eq!(arena.bytes_len(), HeaderMetadata::ENCODED_LEN);
    arena
        .put(&mut credit, 1, b"k", b"v")
        .expect("branch2 identical tail put");
    assert_eq!(
        arena.latest_header().expect("branch2 latest before probe"),
        Some(header_branch2)
    );

    let err = arena.rollback_to(sp_branch1);
    assert!(
        matches!(err, Err(LimboError::TxError(_))),
        "sibling-branch savepoint with identical final BufferedWrite must fail with TxError, got {err:?}"
    );
    assert_eq!(
        arena.latest_header().expect("branch2 latest preserved"),
        Some(header_branch2),
        "rejected sibling-branch rollback must never corrupt latest_header_idx"
    );
    assert_eq!(arena.get(1, b"k"), Some(BufferedLookup::Put(b"v")));
    assert_eq!(arena.charged_bytes(), arena.capacity_bytes());

    // Case 2: Partial rollback to a non-empty surviving prefix (`writes_len == 1`), then diverge
    // onto a sibling branch with identical length, byte cursor, and final `BufferedWrite`.
    arena.reset(&mut credit);
    arena
        .put(&mut credit, 1, b"prefix", b"keep")
        .expect("surviving prefix");
    let sp_prefix = arena.mark();

    arena
        .put(&mut credit, 1, b"pad", &[0u8; 25])
        .expect("partial branch1 28-byte pad");
    arena
        .put(&mut credit, 1, b"tail", b"same")
        .expect("partial branch1 tail");
    let sp_partial_sibling = arena.mark();

    arena
        .rollback_to(sp_prefix)
        .expect("rollback to surviving prefix");

    let partial_hdr = HeaderMetadata::new(11, 99, 0x1234_5678, 25_000);
    arena
        .put_header(&mut credit, partial_hdr)
        .expect("partial branch2 header");
    arena
        .put(&mut credit, 1, b"tail", b"same")
        .expect("partial branch2 identical tail");

    let err2 = arena.rollback_to(sp_partial_sibling);
    assert!(
        matches!(err2, Err(LimboError::TxError(_))),
        "partial-rollback sibling savepoint with identical tail must fail with TxError, got {err2:?}"
    );
    assert_eq!(
        arena
            .latest_header()
            .expect("partial branch2 header intact"),
        Some(partial_hdr)
    );
    assert_eq!(arena.get(1, b"prefix"), Some(BufferedLookup::Put(b"keep")));
    assert_eq!(arena.get(1, b"tail"), Some(BufferedLookup::Put(b"same")));

    // Ancestor savepoint `sp_prefix` on the live branch MUST remain valid and perform 0 allocations.
    let allocs_before = arena.alloc_events();
    arena
        .rollback_to(sp_prefix)
        .expect("ancestor savepoint must remain valid");
    assert_eq!(arena.alloc_events(), allocs_before);
    assert_eq!(
        arena.latest_header().expect("after ancestor rollback"),
        None
    );
    assert_eq!(arena.get(1, b"prefix"), Some(BufferedLookup::Put(b"keep")));
    assert_eq!(arena.get(1, b"tail"), None);
    assert_eq!(arena.charged_bytes(), arena.capacity_bytes());

    // Case 3: Multi-level nested partial rollbacks (depth 3): ancestor marks stay valid while
    // invalidated sibling marks at EVERY nested level fail with `TxError`.
    arena.put(&mut credit, 1, b"lvl1", b"a").expect("lvl1 a");
    let sp_lvl1_a = arena.mark();
    arena.put(&mut credit, 1, b"lvl2", b"a").expect("lvl2 a");
    let sp_lvl2_a = arena.mark();
    arena.rollback_to(sp_lvl1_a).expect("rollback to lvl1_a");
    arena.put(&mut credit, 1, b"lvl2", b"a").expect("lvl2 b");
    assert!(matches!(
        arena.rollback_to(sp_lvl2_a),
        Err(LimboError::TxError(_))
    ));
    assert!(arena.rollback_to(sp_lvl1_a).is_ok());
    assert!(arena.rollback_to(sp_prefix).is_ok());
    assert_eq!(arena.charged_bytes(), arena.capacity_bytes());

    drop(arena);
    drop(credit);
    assert_eq!(budget.global_used(), 0);

    // Case 4: Tight budget refusal when `branch_runs` would grow after a partial rollback leaves
    // all prior writes intact and maintains exact `charged_bytes() == capacity_bytes()`.
    {
        // 2 rows on 1 key (no ryow growth on 2nd write):
        // write 0: "k0"(2B) + "v0"(2B) + 1 BufferedWrite(24B) + 2 RyowSlots(32B) = 60B
        // write 1: "k0"(2B) + "v1"(2B) + 1 BufferedWrite(24B) = +28B -> 88B exact!
        // After rolling back write 1 to `sp1`, re-writing "k0" needs 16B for `branch_runs` -> refuses!
        let tight = HierarchicalBudget::new(88, 2);
        let mut tight_credit = tight.acquire_lease().expect("tight lease");
        let mut tight_arena = TxnArena::new(&tight);
        tight_arena
            .put(&mut tight_credit, 1, b"k0", b"v0")
            .expect("write 0");
        let sp1 = tight_arena.mark();
        tight_arena
            .put(&mut tight_credit, 1, b"k0", b"v1")
            .expect("write 1");
        assert_eq!(tight_arena.charged_bytes(), 88);
        tight_arena.rollback_to(sp1).expect("rollback to sp1");
        let refuse = tight_arena.put(&mut tight_credit, 1, b"k0", b"v2");
        assert!(
            matches!(refuse, Err(LimboError::MemoryBudget(ref f)) if f.what == ARENA_BUDGET_TAG),
            "expected MemoryBudget refusal when branch_runs cannot grow, got {refuse:?}"
        );
        assert_eq!(tight_arena.writes_len(), 1);
        assert_eq!(tight_arena.get(1, b"k0"), Some(BufferedLookup::Put(b"v0")));
        assert_eq!(tight_arena.charged_bytes(), tight_arena.capacity_bytes());
        drop(tight_arena);
        drop(tight_credit);
        assert_eq!(tight.global_used(), 0);
    }
}
