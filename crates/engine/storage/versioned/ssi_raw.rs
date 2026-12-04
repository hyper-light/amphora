//! PG-exact arena-backed SSI (`PostgresSsi`) and local micro-batch Aria Rule-2 RAW reordering
//! (`RawBatchValidator`) (`docs/CONCURRENCY_DESIGN.md`, Phase 2 Item 2.4).
//!
//! - [`PostgresSsi`] implements PostgreSQL 19.0's three-granularity `SIREAD` predicate-lock table
//!   (`Row -> LeafPage -> Relation`, Ports & Grittner PVLDB 2012 §4.3) inside flat indexed arenas
//!   with O(1) slot reclamation past `oldest_active_snap`, exact dangerous-structure detection
//!   (`T1 -rw-> T2 -rw-> T3` with `T3` committed first, including the 3-transaction read-only
//!   anomaly), and event-driven `READ ONLY DEFERRABLE` safe-snapshot tracking.
//! - [`RawBatchValidator`] adapts Aria's Rule 2 deterministic RAW reordering (Lu et al., PVLDB
//!   2020 §3.2) locally inside a single resolver micro-batch wave without a global execution
//!   epoch barrier, assigning strictly serializable topological commit timestamps in O(n) time.

use super::credit_lease::CreditLease;
use super::page::PAGE_SIZE;
use crate::error::LimboError;
use crate::Result;
use rustc_hash::{FxHashMap, FxHashSet};
use std::mem::size_of;

/// Sentinel index for an empty intrusive arena link.
const NONE_IDX: u32 = u32::MAX;

/// PostgreSQL 19.0 `guc_tables.c` `DEFAULT_MAX_PRED_LOCKS_PER_PAGE` (Ports & Grittner PVLDB 2012 §4.3).
const PG_DEFAULT_MAX_PRED_LOCKS_PER_PAGE: usize = 2;

/// PostgreSQL 19.0 `guc_tables.c` `max_pred_locks_per_relation = -2` divisor (half of per-txn lock share).
const PG_DEFAULT_RELATION_SHARE_DIVISOR: u64 = 2;

/// Verdict produced when resolving a transaction for serializable commit.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ResolveVerdict {
    /// Normal commit at the assigned monotonic commit timestamp.
    CommitAt(u64),
    /// Validated by logically reordering ahead of a concurrent conflicting writer in the same wave
    /// (Aria Rule 2, Lu et al. PVLDB 2020) without introducing a WAW conflict or rw-cycle.
    CommitReorderedBefore(u64),
    /// Refused to preserve strict serializability (SQLSTATE `40001` / `SerializationFailure`).
    AbortSerialization,
}

impl ResolveVerdict {
    /// Returns the assigned commit timestamp if this verdict commits.
    #[inline]
    pub const fn commit_ts(self) -> Option<u64> {
        match self {
            Self::CommitAt(ts) | Self::CommitReorderedBefore(ts) => Some(ts),
            Self::AbortSerialization => None,
        }
    }

    /// Returns `true` when this verdict commits the transaction.
    #[inline]
    pub const fn is_committed(self) -> bool {
        self.commit_ts().is_some()
    }
}

/// Three-granularity predicate lock key matching PostgreSQL 19.0 (`predicate.c`).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum PredicateGranularity {
    /// Single-row (tuple) predicate lock identified by tree and 64-bit key hash.
    Row { tree: u64, key_hash: u64 },
    /// B-link leaf-page predicate lock covering every key resident on `(tree, page_id)`.
    LeafPage { tree: u64, page_id: u64 },
    /// Whole-relation (tree) predicate lock covering every key in `tree`.
    Relation { tree: u64 },
}

impl PredicateGranularity {
    #[inline]
    const fn tree(self) -> u64 {
        match self {
            Self::Row { tree, .. } | Self::LeafPage { tree, .. } | Self::Relation { tree } => tree,
        }
    }
}

/// Concrete row address carrying its row, leaf-page, and relation coordinates.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct RowTarget {
    pub tree: u64,
    pub page_id: u64,
    pub key_hash: u64,
}

/// Generational handle referencing a transaction slot inside [`PostgresSsi`].
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct SsiTxnHandle {
    slot: u32,
    generation: u32,
}

/// Explicit transaction lifecycle state inside [`PostgresSsi`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TxnLifecycle {
    Active,
    Committed { commit_seq: u64 },
}

/// Event-driven safe-snapshot status for `READ ONLY DEFERRABLE` transactions.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum DeferrableStatus {
    Safe,
    Pending { blockers: u32 },
    UnsafeRetrySnapshot,
}

/// Explicit read-only safe-snapshot state machine (`Ports & Grittner PVLDB 2012 §3.3`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ReadOnlyMode {
    ReadWrite,
    ReadOnly {
        deferrable: bool,
        safety: ReadOnlySafety,
    },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ReadOnlySafety {
    Safe,
    Pending { remaining_blockers: u32 },
    Unsafe,
}

/// Publicly inspectable metadata snapshot for a transaction tracked by [`PostgresSsi`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SsiTxnInfo {
    pub txn_id: u64,
    pub snap_seq: u64,
    pub lifecycle: TxnLifecycle,
    pub read_only: bool,
    pub deferrable: bool,
    pub in_conflict: bool,
    pub out_conflict: bool,
    pub has_writes: bool,
    pub doomed: bool,
    pub ro_safe: bool,
}

/// Configuration bounds for [`PostgresSsi`].
///
/// Every bound is caller-configured or derived from cited PostgreSQL 19.0 specification
/// parameters, `size_of` accounting, and [`PAGE_SIZE`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SsiConfig {
    pub siread_byte_budget: u64,
    pub max_rows_per_leaf: usize,
    pub max_leaves_per_relation: usize,
    pub max_txns: usize,
    pub write_byte_budget: u64,
}

impl SsiConfig {
    /// Validates and constructs an explicit [`SsiConfig`].
    pub fn new(
        siread_byte_budget: u64,
        max_rows_per_leaf: usize,
        max_leaves_per_relation: usize,
        max_txns: usize,
        write_byte_budget: u64,
    ) -> Result<Self> {
        if max_rows_per_leaf == 0 || max_leaves_per_relation == 0 || max_txns == 0 {
            return Err(LimboError::InvalidArgument(
                "ssi config bounds must be non-zero".into(),
            ));
        }
        if u32::try_from(max_txns).is_err() || max_txns == usize::try_from(NONE_IDX).unwrap_or(0) {
            return Err(LimboError::IntegerOverflow);
        }
        Ok(Self {
            siread_byte_budget,
            max_rows_per_leaf,
            max_leaves_per_relation,
            max_txns,
            write_byte_budget,
        })
    }

    /// Derives PostgreSQL 19.0 default escalation fanouts from `siread_byte_budget` and `max_txns`.
    pub fn pg_default(siread_byte_budget: u64, max_txns: usize) -> Result<Self> {
        if max_txns == 0 {
            return Err(LimboError::InvalidArgument(
                "ssi max_txns must be non-zero".into(),
            ));
        }
        let entry = SiReadTable::lock_entry_bytes().max(1);
        let max_txns_u64 = u64::try_from(max_txns).map_err(|_| LimboError::IntegerOverflow)?;
        let per_txn_share = siread_byte_budget
            .checked_div(entry)
            .unwrap_or(0)
            .checked_div(max_txns_u64)
            .unwrap_or(0);
        let max_leaves = usize::try_from(
            per_txn_share
                .checked_div(PG_DEFAULT_RELATION_SHARE_DIVISOR)
                .unwrap_or(0),
        )
        .unwrap_or(usize::MAX)
        .max(1);
        let page_u64 = u64::try_from(PAGE_SIZE).map_err(|_| LimboError::IntegerOverflow)?;
        let write_budget = max_txns_u64.saturating_mul(page_u64);
        Self::new(
            siread_byte_budget,
            PG_DEFAULT_MAX_PRED_LOCKS_PER_PAGE,
            max_leaves,
            max_txns,
            write_budget,
        )
    }
}

/// Telemetry counters for [`SiReadTable`].
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct SiReadStats {
    pub live_entries: usize,
    pub row_locks: usize,
    pub leaf_locks: usize,
    pub relation_locks: usize,
    pub used_bytes: u64,
    pub byte_budget: u64,
    pub escalations_row_to_leaf: u64,
    pub escalations_leaf_to_relation: u64,
    pub escalations_row_to_relation: u64,
}

#[derive(Clone, Copy, Debug)]
struct SiReadEntry {
    txn_slot: u32,
    granularity: PredicateGranularity,
    page_id: u64,
    txn_prev: u32,
    txn_next: u32,
    bucket_prev: u32,
    bucket_next: u32,
}

#[derive(Clone, Copy, Debug)]
enum SiReadSlot {
    Vacant { next_free: u32 },
    Occupied(SiReadEntry),
}

/// Arena-backed three-granularity predicate-lock table with automatic budget-driven escalation.
#[derive(Debug)]
pub struct SiReadTable {
    entries: Vec<SiReadSlot>,
    free_head: u32,
    txn_heads: Vec<u32>,
    by_granularity: FxHashMap<PredicateGranularity, u32>,
    txn_locks: FxHashMap<(u32, PredicateGranularity), u32>,
    leaf_row_counts: FxHashMap<(u32, u64, u64), usize>,
    tree_leaf_counts: FxHashMap<(u32, u64), usize>,
    tree_total_counts: FxHashMap<(u32, u64), usize>,
    max_rows_per_leaf: usize,
    max_leaves_per_relation: usize,
    byte_budget: u64,
    used_bytes: u64,
    lease_charged_bytes: u64,
    live_entries: usize,
    row_locks: usize,
    leaf_locks: usize,
    relation_locks: usize,
    escalations_row_to_leaf: u64,
    escalations_leaf_to_relation: u64,
    escalations_row_to_relation: u64,
}

impl SiReadTable {
    /// Conservative byte footprint of one [`SiReadTable`] predicate-lock entry across the flat
    /// arena and its hash lookup indices, derived directly from `size_of`.
    pub fn lock_entry_bytes() -> u64 {
        let total = size_of::<SiReadSlot>()
            .saturating_add(size_of::<((u32, PredicateGranularity), u32)>())
            .saturating_add(size_of::<(PredicateGranularity, u32)>());
        u64::try_from(total).unwrap_or(u64::MAX)
    }

    fn new(config: SsiConfig) -> Self {
        Self {
            entries: Vec::new(),
            free_head: NONE_IDX,
            txn_heads: vec![NONE_IDX; config.max_txns],
            by_granularity: FxHashMap::default(),
            txn_locks: FxHashMap::default(),
            leaf_row_counts: FxHashMap::default(),
            tree_leaf_counts: FxHashMap::default(),
            tree_total_counts: FxHashMap::default(),
            max_rows_per_leaf: config.max_rows_per_leaf,
            max_leaves_per_relation: config.max_leaves_per_relation,
            byte_budget: config.siread_byte_budget,
            used_bytes: 0,
            lease_charged_bytes: 0,
            live_entries: 0,
            row_locks: 0,
            leaf_locks: 0,
            relation_locks: 0,
            escalations_row_to_leaf: 0,
            escalations_leaf_to_relation: 0,
            escalations_row_to_relation: 0,
        }
    }

    /// Snapshot of current lock counts, byte usage, budget ceiling, and escalation counters.
    pub fn stats(&self) -> SiReadStats {
        SiReadStats {
            live_entries: self.live_entries,
            row_locks: self.row_locks,
            leaf_locks: self.leaf_locks,
            relation_locks: self.relation_locks,
            used_bytes: self.used_bytes,
            byte_budget: self.byte_budget,
            escalations_row_to_leaf: self.escalations_row_to_leaf,
            escalations_leaf_to_relation: self.escalations_leaf_to_relation,
            escalations_row_to_relation: self.escalations_row_to_relation,
        }
    }

    /// Current bytes held by live predicate locks in this table.
    pub fn used_bytes(&self) -> u64 {
        self.used_bytes
    }

    /// Hard byte ceiling configured on this table.
    pub fn byte_budget(&self) -> u64 {
        self.byte_budget
    }

    /// Returns `true` if `txn_slot` holds the exact predicate lock `granularity`.
    pub fn holds(&self, txn_slot: u32, granularity: PredicateGranularity) -> bool {
        self.txn_locks.contains_key(&(txn_slot, granularity))
    }

    /// Returns `true` if `txn_slot` holds any lock covering `target` (`Row`, `LeafPage`, or `Relation`).
    pub fn covers_row(&self, txn_slot: u32, target: RowTarget) -> bool {
        self.holds(
            txn_slot,
            PredicateGranularity::Relation { tree: target.tree },
        ) || self.holds(
            txn_slot,
            PredicateGranularity::LeafPage {
                tree: target.tree,
                page_id: target.page_id,
            },
        ) || self.holds(
            txn_slot,
            PredicateGranularity::Row {
                tree: target.tree,
                key_hash: target.key_hash,
            },
        )
    }

    fn budget_full(&self, asked: u64) -> LimboError {
        LimboError::MemoryBudget(Box::new(crate::BudgetFull {
            what: "ssi siread table",
            asked,
            held: self.used_bytes,
            limit: self.byte_budget,
        }))
    }

    fn try_charge_one(&mut self, lease: Option<&mut CreditLease<'_>>) -> Result<()> {
        let entry_bytes = Self::lock_entry_bytes();
        let next_used = self
            .used_bytes
            .checked_add(entry_bytes)
            .ok_or(LimboError::IntegerOverflow)?;
        if next_used > self.byte_budget {
            return Err(self.budget_full(entry_bytes));
        }
        if let Some(lease) = lease {
            lease.reserve("ssi siread table", entry_bytes)?;
            self.lease_charged_bytes = self.lease_charged_bytes.saturating_add(entry_bytes);
        }
        self.used_bytes = next_used;
        Ok(())
    }

    fn release_charge(&mut self, count: usize, lease: Option<&mut CreditLease<'_>>) {
        if count == 0 {
            return;
        }
        let count_u64 = u64::try_from(count).unwrap_or(u64::MAX);
        let bytes = count_u64.saturating_mul(Self::lock_entry_bytes());
        self.used_bytes = self.used_bytes.saturating_sub(bytes);
        if let Some(lease) = lease {
            let return_bytes = bytes.min(self.lease_charged_bytes);
            self.lease_charged_bytes = self.lease_charged_bytes.saturating_sub(return_bytes);
            lease.release(return_bytes);
        }
    }

    fn alloc_slot(&mut self, entry: SiReadEntry) -> Result<u32> {
        if self.free_head != NONE_IDX {
            let idx = self.free_head;
            let idx_usize = usize::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
            let slot = self.entries.get_mut(idx_usize).ok_or_else(|| {
                LimboError::InternalError("siread free slot out of bounds".into())
            })?;
            let next_free = match *slot {
                SiReadSlot::Vacant { next_free } => next_free,
                SiReadSlot::Occupied(_) => {
                    return Err(LimboError::InternalError(
                        "siread free list pointed at occupied slot".into(),
                    ));
                }
            };
            self.free_head = next_free;
            *slot = SiReadSlot::Occupied(entry);
            return Ok(idx);
        }
        let next_idx =
            u32::try_from(self.entries.len()).map_err(|_| LimboError::IntegerOverflow)?;
        if next_idx == NONE_IDX {
            return Err(LimboError::IntegerOverflow);
        }
        self.entries.push(SiReadSlot::Occupied(entry));
        Ok(next_idx)
    }

    fn insert_entry_raw(
        &mut self,
        txn_slot: u32,
        granularity: PredicateGranularity,
        page_id: u64,
    ) -> Result<()> {
        let txn_usize = usize::try_from(txn_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let old_txn_head = *self
            .txn_heads
            .get(txn_usize)
            .ok_or_else(|| LimboError::InternalError("siread txn slot out of bounds".into()))?;
        let old_bucket_head = self
            .by_granularity
            .get(&granularity)
            .copied()
            .unwrap_or(NONE_IDX);

        let idx = self.alloc_slot(SiReadEntry {
            txn_slot,
            granularity,
            page_id,
            txn_prev: NONE_IDX,
            txn_next: old_txn_head,
            bucket_prev: NONE_IDX,
            bucket_next: old_bucket_head,
        })?;

        if old_txn_head != NONE_IDX {
            let head_usize =
                usize::try_from(old_txn_head).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(SiReadSlot::Occupied(head_entry)) = self.entries.get_mut(head_usize) {
                head_entry.txn_prev = idx;
            }
        }
        if let Some(head_slot) = self.txn_heads.get_mut(txn_usize) {
            *head_slot = idx;
        }

        if old_bucket_head != NONE_IDX {
            let head_usize =
                usize::try_from(old_bucket_head).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(SiReadSlot::Occupied(head_entry)) = self.entries.get_mut(head_usize) {
                head_entry.bucket_prev = idx;
            }
        }
        self.by_granularity.insert(granularity, idx);
        self.txn_locks.insert((txn_slot, granularity), idx);

        self.live_entries = self.live_entries.saturating_add(1);
        let tree = granularity.tree();
        *self.tree_total_counts.entry((txn_slot, tree)).or_insert(0) = self
            .tree_total_counts
            .get(&(txn_slot, tree))
            .copied()
            .unwrap_or(0)
            .saturating_add(1);

        match granularity {
            PredicateGranularity::Row { tree, .. } => {
                self.row_locks = self.row_locks.saturating_add(1);
                let c = self
                    .leaf_row_counts
                    .get(&(txn_slot, tree, page_id))
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(1);
                self.leaf_row_counts.insert((txn_slot, tree, page_id), c);
            }
            PredicateGranularity::LeafPage { tree, .. } => {
                self.leaf_locks = self.leaf_locks.saturating_add(1);
                let c = self
                    .tree_leaf_counts
                    .get(&(txn_slot, tree))
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(1);
                self.tree_leaf_counts.insert((txn_slot, tree), c);
            }
            PredicateGranularity::Relation { .. } => {
                self.relation_locks = self.relation_locks.saturating_add(1);
            }
        }
        Ok(())
    }

    fn unlink_and_free_slot(&mut self, idx: u32) -> Result<SiReadEntry> {
        let idx_usize = usize::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
        let entry = match self.entries.get(idx_usize).copied() {
            Some(SiReadSlot::Occupied(e)) => e,
            _ => {
                return Err(LimboError::InternalError(
                    "attempted to free vacant siread slot".into(),
                ));
            }
        };

        if entry.txn_prev != NONE_IDX {
            let prev_u =
                usize::try_from(entry.txn_prev).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(SiReadSlot::Occupied(prev)) = self.entries.get_mut(prev_u) {
                prev.txn_next = entry.txn_next;
            }
        } else {
            let txn_u = usize::try_from(entry.txn_slot).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(head) = self.txn_heads.get_mut(txn_u) {
                *head = entry.txn_next;
            }
        }
        if entry.txn_next != NONE_IDX {
            let next_u =
                usize::try_from(entry.txn_next).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(SiReadSlot::Occupied(next)) = self.entries.get_mut(next_u) {
                next.txn_prev = entry.txn_prev;
            }
        }

        if entry.bucket_prev != NONE_IDX {
            let prev_u =
                usize::try_from(entry.bucket_prev).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(SiReadSlot::Occupied(prev)) = self.entries.get_mut(prev_u) {
                prev.bucket_next = entry.bucket_next;
            }
        } else if entry.bucket_next == NONE_IDX {
            self.by_granularity.remove(&entry.granularity);
        } else {
            self.by_granularity
                .insert(entry.granularity, entry.bucket_next);
        }
        if entry.bucket_next != NONE_IDX {
            let next_u =
                usize::try_from(entry.bucket_next).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(SiReadSlot::Occupied(next)) = self.entries.get_mut(next_u) {
                next.bucket_prev = entry.bucket_prev;
            }
        }

        self.txn_locks.remove(&(entry.txn_slot, entry.granularity));
        self.live_entries = self.live_entries.saturating_sub(1);

        let tree = entry.granularity.tree();
        if let Some(cur) = self.tree_total_counts.get(&(entry.txn_slot, tree)).copied() {
            if cur <= 1 {
                self.tree_total_counts.remove(&(entry.txn_slot, tree));
            } else {
                self.tree_total_counts
                    .insert((entry.txn_slot, tree), cur.saturating_sub(1));
            }
        }

        match entry.granularity {
            PredicateGranularity::Row { tree, .. } => {
                self.row_locks = self.row_locks.saturating_sub(1);
                if let Some(cur) = self
                    .leaf_row_counts
                    .get(&(entry.txn_slot, tree, entry.page_id))
                    .copied()
                {
                    if cur <= 1 {
                        self.leaf_row_counts
                            .remove(&(entry.txn_slot, tree, entry.page_id));
                    } else {
                        self.leaf_row_counts
                            .insert((entry.txn_slot, tree, entry.page_id), cur.saturating_sub(1));
                    }
                }
            }
            PredicateGranularity::LeafPage { tree, .. } => {
                self.leaf_locks = self.leaf_locks.saturating_sub(1);
                if let Some(cur) = self.tree_leaf_counts.get(&(entry.txn_slot, tree)).copied() {
                    if cur <= 1 {
                        self.tree_leaf_counts.remove(&(entry.txn_slot, tree));
                    } else {
                        self.tree_leaf_counts
                            .insert((entry.txn_slot, tree), cur.saturating_sub(1));
                    }
                }
            }
            PredicateGranularity::Relation { .. } => {
                self.relation_locks = self.relation_locks.saturating_sub(1);
            }
        }

        if let Some(slot) = self.entries.get_mut(idx_usize) {
            *slot = SiReadSlot::Vacant {
                next_free: self.free_head,
            };
            self.free_head = idx;
        }
        Ok(entry)
    }

    /// Removes all `Row` locks held by `txn_slot` on `(tree, page_id)` without adjusting byte charge.
    fn remove_rows_on_leaf_raw(&mut self, txn_slot: u32, tree: u64, page_id: u64) -> Result<usize> {
        let txn_u = usize::try_from(txn_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let mut cur = self.txn_heads.get(txn_u).copied().unwrap_or(NONE_IDX);
        let limit = self.entries.len();
        let mut removed = 0usize;
        for _ in 0..=limit {
            if cur == NONE_IDX {
                break;
            }
            let cur_u = usize::try_from(cur).map_err(|_| LimboError::IntegerOverflow)?;
            let Some(SiReadSlot::Occupied(entry)) = self.entries.get(cur_u).copied() else {
                break;
            };
            let next = entry.txn_next;
            if matches!(entry.granularity, PredicateGranularity::Row { tree: t, .. } if t == tree)
                && entry.page_id == page_id
            {
                let _ = self.unlink_and_free_slot(cur)?;
                removed = removed.saturating_add(1);
            }
            cur = next;
        }
        Ok(removed)
    }

    /// Removes all locks held by `txn_slot` on `tree` without adjusting byte charge.
    /// Returns `(total_removed, had_leaf_lock)`.
    fn remove_all_on_tree_raw(&mut self, txn_slot: u32, tree: u64) -> Result<(usize, bool)> {
        let txn_u = usize::try_from(txn_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let mut cur = self.txn_heads.get(txn_u).copied().unwrap_or(NONE_IDX);
        let limit = self.entries.len();
        let mut removed = 0usize;
        let mut had_leaf = false;
        for _ in 0..=limit {
            if cur == NONE_IDX {
                break;
            }
            let cur_u = usize::try_from(cur).map_err(|_| LimboError::IntegerOverflow)?;
            let Some(SiReadSlot::Occupied(entry)) = self.entries.get(cur_u).copied() else {
                break;
            };
            let next = entry.txn_next;
            if entry.granularity.tree() == tree {
                if matches!(entry.granularity, PredicateGranularity::LeafPage { .. }) {
                    had_leaf = true;
                }
                let _ = self.unlink_and_free_slot(cur)?;
                removed = removed.saturating_add(1);
            }
            cur = next;
        }
        Ok((removed, had_leaf))
    }

    /// Promotes all `Row` locks of `(txn_slot, tree, page_id)` into one `LeafPage` lock in place.
    /// Precondition: `txn_slot` holds `>= 1` `Row` lock on `(tree, page_id)` and does not hold
    /// `LeafPage` or `Relation` on it. Net byte change is `<= 0` (infallible w.r.t. budget).
    fn promote_leaf_in_place(
        &mut self,
        txn_slot: u32,
        tree: u64,
        page_id: u64,
        mut lease: Option<&mut CreditLease<'_>>,
    ) -> Result<usize> {
        let removed = self.remove_rows_on_leaf_raw(txn_slot, tree, page_id)?;
        if removed == 0 {
            return Ok(0);
        }
        self.escalations_row_to_leaf = self.escalations_row_to_leaf.saturating_add(1);
        let cur_leaves = self
            .tree_leaf_counts
            .get(&(txn_slot, tree))
            .copied()
            .unwrap_or(0);
        if cur_leaves >= self.max_leaves_per_relation {
            let (other_removed, _) = self.remove_all_on_tree_raw(txn_slot, tree)?;
            let total_removed = removed.saturating_add(other_removed);
            self.insert_entry_raw(txn_slot, PredicateGranularity::Relation { tree }, 0)?;
            self.escalations_leaf_to_relation = self.escalations_leaf_to_relation.saturating_add(1);
            let freed_entries = total_removed.saturating_sub(1);
            self.release_charge(freed_entries, lease.as_deref_mut());
            return Ok(freed_entries);
        }
        self.insert_entry_raw(
            txn_slot,
            PredicateGranularity::LeafPage { tree, page_id },
            page_id,
        )?;
        let freed_entries = removed.saturating_sub(1);
        self.release_charge(freed_entries, lease);
        Ok(freed_entries)
    }

    /// Promotes all locks of `(txn_slot, tree)` into one `Relation { tree }` lock in place.
    /// Net byte change is `<= 0` when `txn_slot` already holds `>= 1` lock on `tree`.
    fn promote_relation_in_place(
        &mut self,
        txn_slot: u32,
        tree: u64,
        lease: Option<&mut CreditLease<'_>>,
    ) -> Result<usize> {
        let (removed, had_leaf) = self.remove_all_on_tree_raw(txn_slot, tree)?;
        if removed == 0 {
            return Ok(0);
        }
        self.insert_entry_raw(txn_slot, PredicateGranularity::Relation { tree }, 0)?;
        if had_leaf {
            self.escalations_leaf_to_relation = self.escalations_leaf_to_relation.saturating_add(1);
        } else {
            self.escalations_row_to_relation = self.escalations_row_to_relation.saturating_add(1);
        }
        let freed_entries = removed.saturating_sub(1);
        self.release_charge(freed_entries, lease);
        Ok(freed_entries)
    }

    /// Deterministically escalates multi-entry leaves (`Row -> LeafPage`) then multi-entry trees
    /// (`Row/LeafPage -> Relation`) across the table until at least one entry is freed or every
    /// `(txn, tree)` pair holds at most 1 lock.
    fn escalate_global_one_step(&mut self, lease: Option<&mut CreditLease<'_>>) -> Result<usize> {
        // Phase 1: Pick the `(txn, tree, page_id)` with the largest row count >= 2
        // (deterministic tie-break by smallest tuple).
        let mut best_leaf: Option<((u32, u64, u64), usize)> = None;
        for (&key, &count) in &self.leaf_row_counts {
            if count < 2 {
                continue;
            }
            let replace = match best_leaf {
                None => true,
                Some((best_k, best_c)) => count > best_c || (count == best_c && key < best_k),
            };
            if replace {
                best_leaf = Some((key, count));
            }
        }
        if let Some(((txn_slot, tree, page_id), _)) = best_leaf {
            return self.promote_leaf_in_place(txn_slot, tree, page_id, lease);
        }

        // Phase 2: Pick the `(txn, tree)` with the largest total lock count >= 2
        // (deterministic tie-break by smallest `(txn, tree)`).
        let mut best_tree: Option<((u32, u64), usize)> = None;
        for (&key, &count) in &self.tree_total_counts {
            if count < 2 {
                continue;
            }
            let replace = match best_tree {
                None => true,
                Some((best_k, best_c)) => count > best_c || (count == best_c && key < best_k),
            };
            if replace {
                best_tree = Some((key, count));
            }
        }
        if let Some(((txn_slot, tree), _)) = best_tree {
            return self.promote_relation_in_place(txn_slot, tree, lease);
        }

        Ok(0)
    }

    /// Charges one new entry, running deterministic global escalation if over budget or lease cap.
    fn reserve_one_with_escalation(
        &mut self,
        mut lease: Option<&mut CreditLease<'_>>,
    ) -> Result<()> {
        let bound = self.live_entries.saturating_add(1);
        for _ in 0..=bound {
            match self.try_charge_one(lease.as_deref_mut()) {
                Ok(()) => return Ok(()),
                Err(LimboError::MemoryBudget(full)) => {
                    let freed = self.escalate_global_one_step(lease.as_deref_mut())?;
                    if freed == 0 {
                        return Err(LimboError::MemoryBudget(full));
                    }
                }
                Err(other) => return Err(other),
            }
        }
        Err(self.budget_full(Self::lock_entry_bytes()))
    }

    fn acquire_row(
        &mut self,
        txn_slot: u32,
        target: RowTarget,
        mut lease: Option<&mut CreditLease<'_>>,
    ) -> Result<()> {
        if self.covers_row(txn_slot, target) {
            return Ok(());
        }
        let leaf_rows = self
            .leaf_row_counts
            .get(&(txn_slot, target.tree, target.page_id))
            .copied()
            .unwrap_or(0);
        if leaf_rows >= self.max_rows_per_leaf {
            let _ = self.promote_leaf_in_place(
                txn_slot,
                target.tree,
                target.page_id,
                lease.as_deref_mut(),
            )?;
            return Ok(());
        }
        match self.try_charge_one(lease.as_deref_mut()) {
            Ok(()) => {
                self.insert_entry_raw(
                    txn_slot,
                    PredicateGranularity::Row {
                        tree: target.tree,
                        key_hash: target.key_hash,
                    },
                    target.page_id,
                )?;
                Ok(())
            }
            Err(LimboError::MemoryBudget(_)) => {
                if leaf_rows >= 1 {
                    let _ = self.promote_leaf_in_place(
                        txn_slot,
                        target.tree,
                        target.page_id,
                        lease.as_deref_mut(),
                    )?;
                    return Ok(());
                }
                let tree_locks = self
                    .tree_total_counts
                    .get(&(txn_slot, target.tree))
                    .copied()
                    .unwrap_or(0);
                if tree_locks >= 1 {
                    let _ = self.promote_relation_in_place(
                        txn_slot,
                        target.tree,
                        lease.as_deref_mut(),
                    )?;
                    return Ok(());
                }
                self.reserve_one_with_escalation(lease)?;
                self.insert_entry_raw(
                    txn_slot,
                    PredicateGranularity::Row {
                        tree: target.tree,
                        key_hash: target.key_hash,
                    },
                    target.page_id,
                )?;
                Ok(())
            }
            Err(other) => Err(other),
        }
    }

    fn acquire_leaf(
        &mut self,
        txn_slot: u32,
        tree: u64,
        page_id: u64,
        mut lease: Option<&mut CreditLease<'_>>,
    ) -> Result<()> {
        if self.holds(txn_slot, PredicateGranularity::Relation { tree })
            || self.holds(txn_slot, PredicateGranularity::LeafPage { tree, page_id })
        {
            return Ok(());
        }
        let existing_leaf_rows = self
            .leaf_row_counts
            .get(&(txn_slot, tree, page_id))
            .copied()
            .unwrap_or(0);
        if existing_leaf_rows >= 1 {
            let _ = self.promote_leaf_in_place(txn_slot, tree, page_id, lease)?;
            return Ok(());
        }
        let cur_leaves = self
            .tree_leaf_counts
            .get(&(txn_slot, tree))
            .copied()
            .unwrap_or(0);
        if cur_leaves >= self.max_leaves_per_relation {
            let _ = self.promote_relation_in_place(txn_slot, tree, lease)?;
            return Ok(());
        }
        match self.try_charge_one(lease.as_deref_mut()) {
            Ok(()) => {
                self.insert_entry_raw(
                    txn_slot,
                    PredicateGranularity::LeafPage { tree, page_id },
                    page_id,
                )?;
                Ok(())
            }
            Err(LimboError::MemoryBudget(_)) => {
                let tree_locks = self
                    .tree_total_counts
                    .get(&(txn_slot, tree))
                    .copied()
                    .unwrap_or(0);
                if tree_locks >= 1 {
                    let _ = self.promote_relation_in_place(txn_slot, tree, lease)?;
                    return Ok(());
                }
                self.reserve_one_with_escalation(lease)?;
                self.insert_entry_raw(
                    txn_slot,
                    PredicateGranularity::LeafPage { tree, page_id },
                    page_id,
                )?;
                Ok(())
            }
            Err(other) => Err(other),
        }
    }

    fn acquire_relation(
        &mut self,
        txn_slot: u32,
        tree: u64,
        lease: Option<&mut CreditLease<'_>>,
    ) -> Result<()> {
        if self.holds(txn_slot, PredicateGranularity::Relation { tree }) {
            return Ok(());
        }
        let existing = self
            .tree_total_counts
            .get(&(txn_slot, tree))
            .copied()
            .unwrap_or(0);
        if existing >= 1 {
            let _ = self.promote_relation_in_place(txn_slot, tree, lease)?;
            return Ok(());
        }
        self.reserve_one_with_escalation(lease)?;
        self.insert_entry_raw(txn_slot, PredicateGranularity::Relation { tree }, 0)?;
        Ok(())
    }

    fn release_all_for_txn(
        &mut self,
        txn_slot: u32,
        lease: Option<&mut CreditLease<'_>>,
    ) -> Result<usize> {
        let txn_u = usize::try_from(txn_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let limit = self.entries.len();
        let mut released = 0usize;
        for _ in 0..=limit {
            let head = self.txn_heads.get(txn_u).copied().unwrap_or(NONE_IDX);
            if head == NONE_IDX {
                break;
            }
            let _ = self.unlink_and_free_slot(head)?;
            released = released.saturating_add(1);
        }
        self.release_charge(released, lease);
        Ok(released)
    }

    /// Collects all distinct `txn_slot` holders matching `granularity` into `out`.
    fn collect_bucket_holders(&self, granularity: PredicateGranularity, out: &mut Vec<u32>) {
        let mut cur = self
            .by_granularity
            .get(&granularity)
            .copied()
            .unwrap_or(NONE_IDX);
        let limit = self.entries.len();
        for _ in 0..=limit {
            if cur == NONE_IDX {
                break;
            }
            let Ok(cur_u) = usize::try_from(cur) else {
                break;
            };
            let Some(SiReadSlot::Occupied(entry)) = self.entries.get(cur_u) else {
                break;
            };
            out.push(entry.txn_slot);
            cur = entry.bucket_next;
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct WriteEntry {
    txn_slot: u32,
    target: RowTarget,
    txn_prev: u32,
    txn_next: u32,
    row_prev: u32,
    row_next: u32,
    leaf_prev: u32,
    leaf_next: u32,
    tree_prev: u32,
    tree_next: u32,
}

#[derive(Clone, Copy, Debug)]
enum WriteSlot {
    Vacant { next_free: u32 },
    Occupied(WriteEntry),
}

#[derive(Debug)]
struct WriteArena {
    entries: Vec<WriteSlot>,
    free_head: u32,
    txn_heads: Vec<u32>,
    by_row: FxHashMap<(u64, u64), u32>,
    by_leaf: FxHashMap<(u64, u64), u32>,
    by_tree: FxHashMap<u64, u32>,
    txn_dedup: FxHashSet<(u32, u64, u64, u64)>,
    used_bytes: u64,
    byte_budget: u64,
}

impl WriteArena {
    fn entry_bytes() -> u64 {
        let total = size_of::<WriteSlot>().saturating_add(size_of::<(u32, u64, u64, u64)>());
        u64::try_from(total).unwrap_or(u64::MAX)
    }

    fn new(max_txns: usize, byte_budget: u64) -> Self {
        Self {
            entries: Vec::new(),
            free_head: NONE_IDX,
            txn_heads: vec![NONE_IDX; max_txns],
            by_row: FxHashMap::default(),
            by_leaf: FxHashMap::default(),
            by_tree: FxHashMap::default(),
            txn_dedup: FxHashSet::default(),
            used_bytes: 0,
            byte_budget,
        }
    }

    fn insert(&mut self, txn_slot: u32, target: RowTarget) -> Result<()> {
        let dedup_key = (txn_slot, target.tree, target.page_id, target.key_hash);
        if self.txn_dedup.contains(&dedup_key) {
            return Ok(());
        }
        let cost = Self::entry_bytes();
        let next_used = self
            .used_bytes
            .checked_add(cost)
            .ok_or(LimboError::IntegerOverflow)?;
        if next_used > self.byte_budget {
            return Err(LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                what: "ssi write history",
                asked: cost,
                held: self.used_bytes,
                limit: self.byte_budget,
            })));
        }

        let txn_u = usize::try_from(txn_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let old_txn = *self.txn_heads.get(txn_u).ok_or_else(|| {
            LimboError::InternalError("write arena txn slot out of bounds".into())
        })?;
        let old_row = self
            .by_row
            .get(&(target.tree, target.key_hash))
            .copied()
            .unwrap_or(NONE_IDX);
        let old_leaf = self
            .by_leaf
            .get(&(target.tree, target.page_id))
            .copied()
            .unwrap_or(NONE_IDX);
        let old_tree = self.by_tree.get(&target.tree).copied().unwrap_or(NONE_IDX);

        let entry = WriteEntry {
            txn_slot,
            target,
            txn_prev: NONE_IDX,
            txn_next: old_txn,
            row_prev: NONE_IDX,
            row_next: old_row,
            leaf_prev: NONE_IDX,
            leaf_next: old_leaf,
            tree_prev: NONE_IDX,
            tree_next: old_tree,
        };

        let idx = if self.free_head != NONE_IDX {
            let idx = self.free_head;
            let idx_u = usize::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
            let slot = self
                .entries
                .get_mut(idx_u)
                .ok_or_else(|| LimboError::InternalError("write free slot out of bounds".into()))?;
            let next_free = match *slot {
                WriteSlot::Vacant { next_free } => next_free,
                WriteSlot::Occupied(_) => {
                    return Err(LimboError::InternalError(
                        "write free list pointed at occupied slot".into(),
                    ));
                }
            };
            self.free_head = next_free;
            *slot = WriteSlot::Occupied(entry);
            idx
        } else {
            let idx = u32::try_from(self.entries.len()).map_err(|_| LimboError::IntegerOverflow)?;
            if idx == NONE_IDX {
                return Err(LimboError::IntegerOverflow);
            }
            self.entries.push(WriteSlot::Occupied(entry));
            idx
        };

        if old_txn != NONE_IDX {
            let u = usize::try_from(old_txn).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.txn_prev = idx;
            }
        }
        if let Some(h) = self.txn_heads.get_mut(txn_u) {
            *h = idx;
        }

        if old_row != NONE_IDX {
            let u = usize::try_from(old_row).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.row_prev = idx;
            }
        }
        self.by_row.insert((target.tree, target.key_hash), idx);

        if old_leaf != NONE_IDX {
            let u = usize::try_from(old_leaf).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.leaf_prev = idx;
            }
        }
        self.by_leaf.insert((target.tree, target.page_id), idx);

        if old_tree != NONE_IDX {
            let u = usize::try_from(old_tree).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.tree_prev = idx;
            }
        }
        self.by_tree.insert(target.tree, idx);
        self.txn_dedup.insert(dedup_key);
        self.used_bytes = next_used;
        Ok(())
    }

    fn release_all_for_txn(&mut self, txn_slot: u32) -> Result<()> {
        let txn_u = usize::try_from(txn_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let limit = self.entries.len();
        for _ in 0..=limit {
            let head = self.txn_heads.get(txn_u).copied().unwrap_or(NONE_IDX);
            if head == NONE_IDX {
                break;
            }
            self.unlink_and_free(head)?;
        }
        Ok(())
    }

    fn unlink_and_free(&mut self, idx: u32) -> Result<()> {
        let idx_u = usize::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
        let entry = match self.entries.get(idx_u).copied() {
            Some(WriteSlot::Occupied(e)) => e,
            _ => {
                return Err(LimboError::InternalError(
                    "attempted to free vacant write slot".into(),
                ));
            }
        };

        if entry.txn_prev != NONE_IDX {
            let u = usize::try_from(entry.txn_prev).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.txn_next = entry.txn_next;
            }
        } else {
            let u = usize::try_from(entry.txn_slot).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(h) = self.txn_heads.get_mut(u) {
                *h = entry.txn_next;
            }
        }
        if entry.txn_next != NONE_IDX {
            let u = usize::try_from(entry.txn_next).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.txn_prev = entry.txn_prev;
            }
        }

        let row_key = (entry.target.tree, entry.target.key_hash);
        if entry.row_prev != NONE_IDX {
            let u = usize::try_from(entry.row_prev).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.row_next = entry.row_next;
            }
        } else if entry.row_next == NONE_IDX {
            self.by_row.remove(&row_key);
        } else {
            self.by_row.insert(row_key, entry.row_next);
        }
        if entry.row_next != NONE_IDX {
            let u = usize::try_from(entry.row_next).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.row_prev = entry.row_prev;
            }
        }

        let leaf_key = (entry.target.tree, entry.target.page_id);
        if entry.leaf_prev != NONE_IDX {
            let u = usize::try_from(entry.leaf_prev).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.leaf_next = entry.leaf_next;
            }
        } else if entry.leaf_next == NONE_IDX {
            self.by_leaf.remove(&leaf_key);
        } else {
            self.by_leaf.insert(leaf_key, entry.leaf_next);
        }
        if entry.leaf_next != NONE_IDX {
            let u = usize::try_from(entry.leaf_next).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.leaf_prev = entry.leaf_prev;
            }
        }

        let tree_key = entry.target.tree;
        if entry.tree_prev != NONE_IDX {
            let u = usize::try_from(entry.tree_prev).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.tree_next = entry.tree_next;
            }
        } else if entry.tree_next == NONE_IDX {
            self.by_tree.remove(&tree_key);
        } else {
            self.by_tree.insert(tree_key, entry.tree_next);
        }
        if entry.tree_next != NONE_IDX {
            let u = usize::try_from(entry.tree_next).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(WriteSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.tree_prev = entry.tree_prev;
            }
        }

        self.txn_dedup.remove(&(
            entry.txn_slot,
            entry.target.tree,
            entry.target.page_id,
            entry.target.key_hash,
        ));
        self.used_bytes = self.used_bytes.saturating_sub(Self::entry_bytes());
        if let Some(slot) = self.entries.get_mut(idx_u) {
            *slot = WriteSlot::Vacant {
                next_free: self.free_head,
            };
            self.free_head = idx;
        }
        Ok(())
    }

    fn collect_row_writers(&self, tree: u64, key_hash: u64, out: &mut Vec<u32>) {
        let mut cur = self
            .by_row
            .get(&(tree, key_hash))
            .copied()
            .unwrap_or(NONE_IDX);
        let limit = self.entries.len();
        for _ in 0..=limit {
            if cur == NONE_IDX {
                break;
            }
            let Ok(u) = usize::try_from(cur) else {
                break;
            };
            let Some(WriteSlot::Occupied(e)) = self.entries.get(u) else {
                break;
            };
            out.push(e.txn_slot);
            cur = e.row_next;
        }
    }

    fn collect_leaf_writers(&self, tree: u64, page_id: u64, out: &mut Vec<u32>) {
        let mut cur = self
            .by_leaf
            .get(&(tree, page_id))
            .copied()
            .unwrap_or(NONE_IDX);
        let limit = self.entries.len();
        for _ in 0..=limit {
            if cur == NONE_IDX {
                break;
            }
            let Ok(u) = usize::try_from(cur) else {
                break;
            };
            let Some(WriteSlot::Occupied(e)) = self.entries.get(u) else {
                break;
            };
            out.push(e.txn_slot);
            cur = e.leaf_next;
        }
    }

    fn collect_tree_writers(&self, tree: u64, out: &mut Vec<u32>) {
        let mut cur = self.by_tree.get(&tree).copied().unwrap_or(NONE_IDX);
        let limit = self.entries.len();
        for _ in 0..=limit {
            if cur == NONE_IDX {
                break;
            }
            let Ok(u) = usize::try_from(cur) else {
                break;
            };
            let Some(WriteSlot::Occupied(e)) = self.entries.get(u) else {
                break;
            };
            out.push(e.txn_slot);
            cur = e.tree_next;
        }
    }

    fn collect_txn_writes(&self, txn_slot: u32, out: &mut Vec<(u64, u64)>) {
        let Ok(txn_u) = usize::try_from(txn_slot) else {
            return;
        };
        let mut cur = self.txn_heads.get(txn_u).copied().unwrap_or(NONE_IDX);
        let limit = self.entries.len();
        for _ in 0..=limit {
            if cur == NONE_IDX {
                break;
            }
            let Ok(u) = usize::try_from(cur) else {
                break;
            };
            let Some(WriteSlot::Occupied(e)) = self.entries.get(u) else {
                break;
            };
            out.push((e.target.tree, e.target.key_hash));
            cur = e.txn_next;
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct EdgeEntry {
    reader_slot: u32,
    writer_slot: u32,
    out_prev: u32,
    out_next: u32,
    in_prev: u32,
    in_next: u32,
}

#[derive(Clone, Copy, Debug)]
enum EdgeSlot {
    Vacant { next_free: u32 },
    Occupied(EdgeEntry),
}

#[derive(Debug)]
struct EdgeArena {
    entries: Vec<EdgeSlot>,
    free_head: u32,
    out_heads: Vec<u32>,
    in_heads: Vec<u32>,
    dedup: FxHashSet<(u32, u32)>,
    live_edges: usize,
    max_edges: usize,
}

impl EdgeArena {
    fn new(max_txns: usize) -> Self {
        Self {
            entries: Vec::new(),
            free_head: NONE_IDX,
            out_heads: vec![NONE_IDX; max_txns],
            in_heads: vec![NONE_IDX; max_txns],
            dedup: FxHashSet::default(),
            live_edges: 0,
            max_edges: max_txns.saturating_mul(max_txns),
        }
    }

    fn has_in(&self, txn_slot: u32) -> bool {
        usize::try_from(txn_slot)
            .ok()
            .and_then(|u| self.in_heads.get(u).copied())
            .is_some_and(|h| h != NONE_IDX)
    }

    fn has_out(&self, txn_slot: u32) -> bool {
        usize::try_from(txn_slot)
            .ok()
            .and_then(|u| self.out_heads.get(u).copied())
            .is_some_and(|h| h != NONE_IDX)
    }

    fn insert(&mut self, reader_slot: u32, writer_slot: u32) -> Result<bool> {
        if reader_slot == writer_slot || self.dedup.contains(&(reader_slot, writer_slot)) {
            return Ok(false);
        }
        if self.live_edges >= self.max_edges {
            let cap = u64::try_from(self.max_edges).unwrap_or(u64::MAX);
            return Err(LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                what: "ssi rw conflict edges",
                asked: 1,
                held: cap,
                limit: cap,
            })));
        }
        let r_u = usize::try_from(reader_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let w_u = usize::try_from(writer_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let old_out = *self
            .out_heads
            .get(r_u)
            .ok_or_else(|| LimboError::InternalError("edge reader slot out of bounds".into()))?;
        let old_in = *self
            .in_heads
            .get(w_u)
            .ok_or_else(|| LimboError::InternalError("edge writer slot out of bounds".into()))?;

        let entry = EdgeEntry {
            reader_slot,
            writer_slot,
            out_prev: NONE_IDX,
            out_next: old_out,
            in_prev: NONE_IDX,
            in_next: old_in,
        };

        let idx = if self.free_head != NONE_IDX {
            let idx = self.free_head;
            let idx_u = usize::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
            let slot = self
                .entries
                .get_mut(idx_u)
                .ok_or_else(|| LimboError::InternalError("edge free slot out of bounds".into()))?;
            let next_free = match *slot {
                EdgeSlot::Vacant { next_free } => next_free,
                EdgeSlot::Occupied(_) => {
                    return Err(LimboError::InternalError(
                        "edge free list pointed at occupied slot".into(),
                    ));
                }
            };
            self.free_head = next_free;
            *slot = EdgeSlot::Occupied(entry);
            idx
        } else {
            let idx = u32::try_from(self.entries.len()).map_err(|_| LimboError::IntegerOverflow)?;
            if idx == NONE_IDX {
                return Err(LimboError::IntegerOverflow);
            }
            self.entries.push(EdgeSlot::Occupied(entry));
            idx
        };

        if old_out != NONE_IDX {
            let u = usize::try_from(old_out).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(EdgeSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.out_prev = idx;
            }
        }
        if let Some(h) = self.out_heads.get_mut(r_u) {
            *h = idx;
        }

        if old_in != NONE_IDX {
            let u = usize::try_from(old_in).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(EdgeSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.in_prev = idx;
            }
        }
        if let Some(h) = self.in_heads.get_mut(w_u) {
            *h = idx;
        }

        self.dedup.insert((reader_slot, writer_slot));
        self.live_edges = self.live_edges.saturating_add(1);
        Ok(true)
    }

    fn unlink_and_free(&mut self, idx: u32) -> Result<EdgeEntry> {
        let idx_u = usize::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
        let entry = match self.entries.get(idx_u).copied() {
            Some(EdgeSlot::Occupied(e)) => e,
            _ => {
                return Err(LimboError::InternalError(
                    "attempted to free vacant edge slot".into(),
                ));
            }
        };

        if entry.out_prev != NONE_IDX {
            let u = usize::try_from(entry.out_prev).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(EdgeSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.out_next = entry.out_next;
            }
        } else {
            let r_u =
                usize::try_from(entry.reader_slot).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(h) = self.out_heads.get_mut(r_u) {
                *h = entry.out_next;
            }
        }
        if entry.out_next != NONE_IDX {
            let u = usize::try_from(entry.out_next).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(EdgeSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.out_prev = entry.out_prev;
            }
        }

        if entry.in_prev != NONE_IDX {
            let u = usize::try_from(entry.in_prev).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(EdgeSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.in_next = entry.in_next;
            }
        } else {
            let w_u =
                usize::try_from(entry.writer_slot).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(h) = self.in_heads.get_mut(w_u) {
                *h = entry.in_next;
            }
        }
        if entry.in_next != NONE_IDX {
            let u = usize::try_from(entry.in_next).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(EdgeSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.in_prev = entry.in_prev;
            }
        }

        self.dedup.remove(&(entry.reader_slot, entry.writer_slot));
        self.live_edges = self.live_edges.saturating_sub(1);
        if let Some(slot) = self.entries.get_mut(idx_u) {
            *slot = EdgeSlot::Vacant {
                next_free: self.free_head,
            };
            self.free_head = idx;
        }
        Ok(entry)
    }

    fn collect_in_readers(&self, writer_slot: u32, out: &mut Vec<u32>) {
        let Ok(w_u) = usize::try_from(writer_slot) else {
            return;
        };
        let mut cur = self.in_heads.get(w_u).copied().unwrap_or(NONE_IDX);
        let limit = self.entries.len();
        for _ in 0..=limit {
            if cur == NONE_IDX {
                break;
            }
            let Ok(u) = usize::try_from(cur) else {
                break;
            };
            let Some(EdgeSlot::Occupied(e)) = self.entries.get(u) else {
                break;
            };
            out.push(e.reader_slot);
            cur = e.in_next;
        }
    }

    fn collect_out_writers(&self, reader_slot: u32, out: &mut Vec<u32>) {
        let Ok(r_u) = usize::try_from(reader_slot) else {
            return;
        };
        let mut cur = self.out_heads.get(r_u).copied().unwrap_or(NONE_IDX);
        let limit = self.entries.len();
        for _ in 0..=limit {
            if cur == NONE_IDX {
                break;
            }
            let Ok(u) = usize::try_from(cur) else {
                break;
            };
            let Some(EdgeSlot::Occupied(e)) = self.entries.get(u) else {
                break;
            };
            out.push(e.writer_slot);
            cur = e.out_next;
        }
    }

    /// Removes all edges incident to `txn_slot`. Returns partners that had an incoming edge from
    /// `txn_slot` (`out_partners`) and partners that had an outgoing edge into `txn_slot`
    /// (`in_partners`) so callers can preserve summary conflict flags when reclaiming committed txns.
    fn remove_all_for_txn(
        &mut self,
        txn_slot: u32,
        out_partners: &mut Vec<u32>,
        in_partners: &mut Vec<u32>,
    ) -> Result<()> {
        let txn_u = usize::try_from(txn_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let limit = self.entries.len();
        for _ in 0..=limit {
            let head = self.out_heads.get(txn_u).copied().unwrap_or(NONE_IDX);
            if head == NONE_IDX {
                break;
            }
            let e = self.unlink_and_free(head)?;
            out_partners.push(e.writer_slot);
        }
        for _ in 0..=limit {
            let head = self.in_heads.get(txn_u).copied().unwrap_or(NONE_IDX);
            if head == NONE_IDX {
                break;
            }
            let e = self.unlink_and_free(head)?;
            in_partners.push(e.reader_slot);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
struct RoWaiterEntry {
    ro_slot: u32,
    rw_slot: u32,
    ro_prev: u32,
    ro_next: u32,
    rw_prev: u32,
    rw_next: u32,
}

#[derive(Clone, Copy, Debug)]
enum RoWaiterSlot {
    Vacant { next_free: u32 },
    Occupied(RoWaiterEntry),
}

#[derive(Debug)]
struct RoWaiterArena {
    entries: Vec<RoWaiterSlot>,
    free_head: u32,
    ro_heads: Vec<u32>,
    rw_heads: Vec<u32>,
    live_entries: usize,
    max_entries: usize,
}

impl RoWaiterArena {
    fn new(max_txns: usize) -> Self {
        Self {
            entries: Vec::new(),
            free_head: NONE_IDX,
            ro_heads: vec![NONE_IDX; max_txns],
            rw_heads: vec![NONE_IDX; max_txns],
            live_entries: 0,
            max_entries: max_txns.saturating_mul(max_txns),
        }
    }

    fn link(&mut self, ro_slot: u32, rw_slot: u32) -> Result<()> {
        if self.live_entries >= self.max_entries {
            let cap = u64::try_from(self.max_entries).unwrap_or(u64::MAX);
            return Err(LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                what: "ssi deferrable waiters",
                asked: 1,
                held: cap,
                limit: cap,
            })));
        }
        let ro_u = usize::try_from(ro_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let rw_u = usize::try_from(rw_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let old_ro = *self
            .ro_heads
            .get(ro_u)
            .ok_or_else(|| LimboError::InternalError("ro waiter slot out of bounds".into()))?;
        let old_rw = *self
            .rw_heads
            .get(rw_u)
            .ok_or_else(|| LimboError::InternalError("rw blocker slot out of bounds".into()))?;

        let entry = RoWaiterEntry {
            ro_slot,
            rw_slot,
            ro_prev: NONE_IDX,
            ro_next: old_ro,
            rw_prev: NONE_IDX,
            rw_next: old_rw,
        };

        let idx = if self.free_head != NONE_IDX {
            let idx = self.free_head;
            let idx_u = usize::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
            let slot = self.entries.get_mut(idx_u).ok_or_else(|| {
                LimboError::InternalError("ro waiter free slot out of bounds".into())
            })?;
            let next_free = match *slot {
                RoWaiterSlot::Vacant { next_free } => next_free,
                RoWaiterSlot::Occupied(_) => {
                    return Err(LimboError::InternalError(
                        "ro waiter free list pointed at occupied slot".into(),
                    ));
                }
            };
            self.free_head = next_free;
            *slot = RoWaiterSlot::Occupied(entry);
            idx
        } else {
            let idx = u32::try_from(self.entries.len()).map_err(|_| LimboError::IntegerOverflow)?;
            if idx == NONE_IDX {
                return Err(LimboError::IntegerOverflow);
            }
            self.entries.push(RoWaiterSlot::Occupied(entry));
            idx
        };

        if old_ro != NONE_IDX {
            let u = usize::try_from(old_ro).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(RoWaiterSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.ro_prev = idx;
            }
        }
        if let Some(h) = self.ro_heads.get_mut(ro_u) {
            *h = idx;
        }

        if old_rw != NONE_IDX {
            let u = usize::try_from(old_rw).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(RoWaiterSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.rw_prev = idx;
            }
        }
        if let Some(h) = self.rw_heads.get_mut(rw_u) {
            *h = idx;
        }

        self.live_entries = self.live_entries.saturating_add(1);
        Ok(())
    }

    fn unlink_and_free(&mut self, idx: u32) -> Result<RoWaiterEntry> {
        let idx_u = usize::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
        let entry = match self.entries.get(idx_u).copied() {
            Some(RoWaiterSlot::Occupied(e)) => e,
            _ => {
                return Err(LimboError::InternalError(
                    "attempted to free vacant ro waiter slot".into(),
                ));
            }
        };

        if entry.ro_prev != NONE_IDX {
            let u = usize::try_from(entry.ro_prev).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(RoWaiterSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.ro_next = entry.ro_next;
            }
        } else {
            let u = usize::try_from(entry.ro_slot).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(h) = self.ro_heads.get_mut(u) {
                *h = entry.ro_next;
            }
        }
        if entry.ro_next != NONE_IDX {
            let u = usize::try_from(entry.ro_next).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(RoWaiterSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.ro_prev = entry.ro_prev;
            }
        }

        if entry.rw_prev != NONE_IDX {
            let u = usize::try_from(entry.rw_prev).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(RoWaiterSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.rw_next = entry.rw_next;
            }
        } else {
            let u = usize::try_from(entry.rw_slot).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(h) = self.rw_heads.get_mut(u) {
                *h = entry.rw_next;
            }
        }
        if entry.rw_next != NONE_IDX {
            let u = usize::try_from(entry.rw_next).map_err(|_| LimboError::IntegerOverflow)?;
            if let Some(RoWaiterSlot::Occupied(e)) = self.entries.get_mut(u) {
                e.rw_prev = entry.rw_prev;
            }
        }

        self.live_entries = self.live_entries.saturating_sub(1);
        if let Some(slot) = self.entries.get_mut(idx_u) {
            *slot = RoWaiterSlot::Vacant {
                next_free: self.free_head,
            };
            self.free_head = idx;
        }
        Ok(entry)
    }

    fn drain_rw_waiters(&mut self, rw_slot: u32, out_ro_slots: &mut Vec<u32>) -> Result<()> {
        let rw_u = usize::try_from(rw_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let limit = self.entries.len();
        for _ in 0..=limit {
            let head = self.rw_heads.get(rw_u).copied().unwrap_or(NONE_IDX);
            if head == NONE_IDX {
                break;
            }
            let e = self.unlink_and_free(head)?;
            out_ro_slots.push(e.ro_slot);
        }
        Ok(())
    }

    fn clear_ro_waiter(&mut self, ro_slot: u32) -> Result<()> {
        let ro_u = usize::try_from(ro_slot).map_err(|_| LimboError::IntegerOverflow)?;
        let limit = self.entries.len();
        for _ in 0..=limit {
            let head = self.ro_heads.get(ro_u).copied().unwrap_or(NONE_IDX);
            if head == NONE_IDX {
                break;
            }
            let _ = self.unlink_and_free(head)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
struct SsiTxnRecord {
    txn_id: u64,
    snap_seq: u64,
    lifecycle: TxnLifecycle,
    mode: ReadOnlyMode,
    has_writes: bool,
    doomed: bool,
    summary_in_conflict: bool,
    min_committed_out_seq: Option<u64>,
    active_rw_prev: u32,
    active_rw_next: u32,
    commit_prev: u32,
    commit_next: u32,
}

#[derive(Clone, Copy, Debug)]
enum TxnSlotState {
    Vacant { next_free: u32 },
    Occupied(SsiTxnRecord),
}

#[derive(Clone, Copy, Debug)]
struct TxnSlot {
    generation: u32,
    state: TxnSlotState,
}

/// PG-exact arena-backed SSI engine (`Ports & Grittner PVLDB 2012`, PostgreSQL 19.0 `predicate.c`).
///
/// Single-owner sans-IO core: zero `Mutex`, zero `RwLock`, zero `Arc`, zero `VecDeque` scans,
/// O(1) slot allocation and O(1) reclamation past `oldest_active_snap`.
#[derive(Debug)]
pub struct PostgresSsi {
    txns: Vec<TxnSlot>,
    free_head: u32,
    active_rw_head: u32,
    committed_head: u32,
    committed_tail: u32,
    active_count: usize,
    tracked_count: usize,
    next_commit_seq: u64,
    siread: SiReadTable,
    writes: WriteArena,
    edges: EdgeArena,
    ro_waiters: RoWaiterArena,
    scratch_slots: Vec<u32>,
    scratch_slots_aux: Vec<u32>,
    scratch_writes: Vec<(u64, u64)>,
}

impl PostgresSsi {
    /// Creates a new [`PostgresSsi`] engine bounded by `config`.
    pub fn new(config: SsiConfig) -> Result<Self> {
        let max_txns = config.max_txns;
        let mut txns = Vec::with_capacity(max_txns);
        for i in 0..max_txns {
            let next_free = if i.saturating_add(1) < max_txns {
                u32::try_from(i.saturating_add(1)).map_err(|_| LimboError::IntegerOverflow)?
            } else {
                NONE_IDX
            };
            txns.push(TxnSlot {
                generation: 0,
                state: TxnSlotState::Vacant { next_free },
            });
        }
        Ok(Self {
            txns,
            free_head: 0,
            active_rw_head: NONE_IDX,
            committed_head: NONE_IDX,
            committed_tail: NONE_IDX,
            active_count: 0,
            tracked_count: 0,
            next_commit_seq: 1,
            siread: SiReadTable::new(config),
            writes: WriteArena::new(max_txns, config.write_byte_budget),
            edges: EdgeArena::new(max_txns),
            ro_waiters: RoWaiterArena::new(max_txns),
            scratch_slots: Vec::new(),
            scratch_slots_aux: Vec::new(),
            scratch_writes: Vec::new(),
        })
    }

    /// Last assigned commit sequence (`0` before the first commit).
    pub fn current_commit_seq(&self) -> u64 {
        self.next_commit_seq.saturating_sub(1)
    }

    /// Number of currently active (uncommitted) transactions.
    pub fn active_count(&self) -> usize {
        self.active_count
    }

    /// Total tracked transactions (active plus committed transactions awaiting reclamation).
    pub fn tracked_count(&self) -> usize {
        self.tracked_count
    }

    /// Read-only view of the arena-backed [`SiReadTable`].
    pub fn siread_table(&self) -> &SiReadTable {
        &self.siread
    }

    /// Current [`SiReadTable`] telemetry counters.
    pub fn siread_stats(&self) -> SiReadStats {
        self.siread.stats()
    }

    /// Total bytes currently charged by [`SiReadTable`] to external [`CreditLease`]s.
    pub fn lease_charged_bytes(&self) -> u64 {
        self.siread.lease_charged_bytes
    }

    fn resolve_record(&self, handle: SsiTxnHandle) -> Result<&SsiTxnRecord> {
        let idx = usize::try_from(handle.slot).map_err(|_| LimboError::IntegerOverflow)?;
        let slot = self
            .txns
            .get(idx)
            .ok_or_else(|| LimboError::InvalidArgument("ssi handle slot out of bounds".into()))?;
        if slot.generation != handle.generation {
            return Err(LimboError::InvalidArgument(
                "ssi handle references a reclaimed or aborted transaction".into(),
            ));
        }
        match &slot.state {
            TxnSlotState::Occupied(rec) => Ok(rec),
            TxnSlotState::Vacant { .. } => Err(LimboError::InvalidArgument(
                "ssi handle references a vacant slot".into(),
            )),
        }
    }

    fn resolve_active(&self, handle: SsiTxnHandle) -> Result<(u32, SsiTxnRecord)> {
        let rec = *self.resolve_record(handle)?;
        if !matches!(rec.lifecycle, TxnLifecycle::Active) {
            return Err(LimboError::InvalidArgument(
                "ssi transaction is no longer active".into(),
            ));
        }
        Ok((handle.slot, rec))
    }

    fn get_record(&self, slot_idx: u32) -> Option<&SsiTxnRecord> {
        let idx = usize::try_from(slot_idx).ok()?;
        match self.txns.get(idx)? {
            TxnSlot {
                state: TxnSlotState::Occupied(rec),
                ..
            } => Some(rec),
            _ => None,
        }
    }

    fn get_record_mut(&mut self, slot_idx: u32) -> Option<&mut SsiTxnRecord> {
        let idx = usize::try_from(slot_idx).ok()?;
        match self.txns.get_mut(idx)? {
            TxnSlot {
                state: TxnSlotState::Occupied(rec),
                ..
            } => Some(rec),
            _ => None,
        }
    }

    fn link_active_rw(&mut self, slot_idx: u32) -> Result<()> {
        let old_head = self.active_rw_head;
        if let Some(rec) = self.get_record_mut(slot_idx) {
            rec.active_rw_prev = NONE_IDX;
            rec.active_rw_next = old_head;
        }
        if old_head != NONE_IDX {
            if let Some(head_rec) = self.get_record_mut(old_head) {
                head_rec.active_rw_prev = slot_idx;
            }
        }
        self.active_rw_head = slot_idx;
        Ok(())
    }

    fn unlink_active_rw(&mut self, slot_idx: u32) {
        let Some(rec) = self.get_record(slot_idx).copied() else {
            return;
        };
        if !matches!(rec.mode, ReadOnlyMode::ReadWrite) {
            return;
        }
        if rec.active_rw_prev != NONE_IDX {
            if let Some(prev) = self.get_record_mut(rec.active_rw_prev) {
                prev.active_rw_next = rec.active_rw_next;
            }
        } else if self.active_rw_head == slot_idx {
            self.active_rw_head = rec.active_rw_next;
        }
        if rec.active_rw_next != NONE_IDX {
            if let Some(next) = self.get_record_mut(rec.active_rw_next) {
                next.active_rw_prev = rec.active_rw_prev;
            }
        }
        if let Some(me) = self.get_record_mut(slot_idx) {
            me.active_rw_prev = NONE_IDX;
            me.active_rw_next = NONE_IDX;
        }
    }

    fn append_committed_list(&mut self, slot_idx: u32) {
        let old_tail = self.committed_tail;
        if let Some(rec) = self.get_record_mut(slot_idx) {
            rec.commit_prev = old_tail;
            rec.commit_next = NONE_IDX;
        }
        if old_tail != NONE_IDX {
            if let Some(tail_rec) = self.get_record_mut(old_tail) {
                tail_rec.commit_next = slot_idx;
            }
        } else {
            self.committed_head = slot_idx;
        }
        self.committed_tail = slot_idx;
    }

    fn unlink_committed_list(&mut self, slot_idx: u32) {
        let Some(rec) = self.get_record(slot_idx).copied() else {
            return;
        };
        if rec.commit_prev != NONE_IDX {
            if let Some(prev) = self.get_record_mut(rec.commit_prev) {
                prev.commit_next = rec.commit_next;
            }
        } else if self.committed_head == slot_idx {
            self.committed_head = rec.commit_next;
        }
        if rec.commit_next != NONE_IDX {
            if let Some(next) = self.get_record_mut(rec.commit_next) {
                next.commit_prev = rec.commit_prev;
            }
        } else if self.committed_tail == slot_idx {
            self.committed_tail = rec.commit_prev;
        }
    }

    /// Registers a new serializable transaction at snapshot `snap_seq`.
    ///
    /// Returns [`LimboError::Busy`] if all `max_txns` arena slots are currently occupied.
    pub fn begin_txn(
        &mut self,
        txn_id: u64,
        snap_seq: u64,
        read_only: bool,
        deferrable: bool,
    ) -> Result<SsiTxnHandle> {
        if self.free_head == NONE_IDX {
            return Err(LimboError::Busy);
        }
        let slot_idx = self.free_head;
        let idx_u = usize::try_from(slot_idx).map_err(|_| LimboError::IntegerOverflow)?;
        let (next_free, generation) = {
            let slot = self
                .txns
                .get(idx_u)
                .ok_or_else(|| LimboError::InternalError("txn free slot out of bounds".into()))?;
            let next = match slot.state {
                TxnSlotState::Vacant { next_free } => next_free,
                TxnSlotState::Occupied(_) => {
                    return Err(LimboError::InternalError(
                        "txn free list pointed at occupied slot".into(),
                    ));
                }
            };
            (next, slot.generation)
        };

        // Check committed transactions concurrent with `snap_seq` (`commit_seq > snap_seq`): if any
        // already committed with an `out_conflict` at or before `snap_seq`, this read-only
        // snapshot is immediately unsafe (Ports & Grittner PVLDB 2012 §3.3).
        let mut already_unsafe = false;
        if read_only {
            let mut cur = self.committed_tail;
            let limit = self.txns.len();
            for _ in 0..=limit {
                if cur == NONE_IDX {
                    break;
                }
                let Some(rec) = self.get_record(cur) else {
                    break;
                };
                let TxnLifecycle::Committed { commit_seq } = rec.lifecycle else {
                    break;
                };
                if commit_seq <= snap_seq {
                    break;
                }
                if rec.min_committed_out_seq.is_some_and(|s| s <= snap_seq) {
                    already_unsafe = true;
                    break;
                }
                cur = rec.commit_prev;
            }
        }

        // Collect active RW blockers before mutating slot so a waiter budget refusal leaves state untouched.
        // Only active RW txns with `rw.snap_seq < snap_seq` can commit with an `out_conflict <= snap_seq`.
        self.scratch_slots.clear();
        if read_only && !already_unsafe {
            let mut cur = self.active_rw_head;
            let limit = self.txns.len();
            for _ in 0..=limit {
                if cur == NONE_IDX {
                    break;
                }
                let Some((rw_snap, next)) =
                    self.get_record(cur).map(|r| (r.snap_seq, r.active_rw_next))
                else {
                    break;
                };
                if rw_snap < snap_seq {
                    self.scratch_slots.push(cur);
                }
                cur = next;
            }
        }

        let blockers_u32 =
            u32::try_from(self.scratch_slots.len()).map_err(|_| LimboError::IntegerOverflow)?;
        if read_only && !already_unsafe && blockers_u32 > 0 {
            for idx_pos in 0..self.scratch_slots.len() {
                if let Some(&rw_slot) = self.scratch_slots.get(idx_pos) {
                    if let Err(e) = self.ro_waiters.link(slot_idx, rw_slot) {
                        let _ = self.ro_waiters.clear_ro_waiter(slot_idx);
                        return Err(e);
                    }
                }
            }
        }

        let mode = if read_only {
            let safety = if already_unsafe {
                ReadOnlySafety::Unsafe
            } else if blockers_u32 == 0 {
                ReadOnlySafety::Safe
            } else {
                ReadOnlySafety::Pending {
                    remaining_blockers: blockers_u32,
                }
            };
            ReadOnlyMode::ReadOnly { deferrable, safety }
        } else {
            ReadOnlyMode::ReadWrite
        };

        self.free_head = next_free;
        if let Some(slot) = self.txns.get_mut(idx_u) {
            slot.state = TxnSlotState::Occupied(SsiTxnRecord {
                txn_id,
                snap_seq,
                lifecycle: TxnLifecycle::Active,
                mode,
                has_writes: false,
                doomed: false,
                summary_in_conflict: false,
                min_committed_out_seq: None,
                active_rw_prev: NONE_IDX,
                active_rw_next: NONE_IDX,
                commit_prev: NONE_IDX,
                commit_next: NONE_IDX,
            });
        }
        if !read_only {
            self.link_active_rw(slot_idx)?;
        }
        self.active_count = self.active_count.saturating_add(1);
        self.tracked_count = self.tracked_count.saturating_add(1);
        Ok(SsiTxnHandle {
            slot: slot_idx,
            generation,
        })
    }

    /// Returns a read-only metadata snapshot for `handle`.
    pub fn txn_info(&self, handle: SsiTxnHandle) -> Result<SsiTxnInfo> {
        let rec = self.resolve_record(handle)?;
        let (read_only, deferrable, ro_safe) = match rec.mode {
            ReadOnlyMode::ReadWrite => (false, false, false),
            ReadOnlyMode::ReadOnly { deferrable, safety } => {
                (true, deferrable, matches!(safety, ReadOnlySafety::Safe))
            }
        };
        let in_conflict = rec.summary_in_conflict || self.edges.has_in(handle.slot);
        let out_conflict = rec.min_committed_out_seq.is_some() || self.edges.has_out(handle.slot);
        Ok(SsiTxnInfo {
            txn_id: rec.txn_id,
            snap_seq: rec.snap_seq,
            lifecycle: rec.lifecycle,
            read_only,
            deferrable,
            in_conflict,
            out_conflict,
            has_writes: rec.has_writes,
            doomed: rec.doomed,
            ro_safe,
        })
    }

    /// Returns the event-driven safe-snapshot status for a `READ ONLY` transaction.
    pub fn deferrable_status(&self, handle: SsiTxnHandle) -> Result<DeferrableStatus> {
        let rec = self.resolve_record(handle)?;
        match rec.mode {
            ReadOnlyMode::ReadWrite => Err(LimboError::InvalidArgument(
                "deferrable_status requires a read-only transaction".into(),
            )),
            ReadOnlyMode::ReadOnly { safety, .. } => Ok(match safety {
                ReadOnlySafety::Safe => DeferrableStatus::Safe,
                ReadOnlySafety::Pending { remaining_blockers } => DeferrableStatus::Pending {
                    blockers: remaining_blockers,
                },
                ReadOnlySafety::Unsafe => DeferrableStatus::UnsafeRetrySnapshot,
            }),
        }
    }

    /// Returns `true` if `handle` holds any predicate lock covering `target`.
    pub fn txn_covers_row(&self, handle: SsiTxnHandle, target: RowTarget) -> Result<bool> {
        let _ = self.resolve_record(handle)?;
        Ok(self.siread.covers_row(handle.slot, target))
    }

    /// Returns `true` if `handle` holds the exact predicate lock `granularity`.
    pub fn txn_holds_granularity(
        &self,
        handle: SsiTxnHandle,
        granularity: PredicateGranularity,
    ) -> Result<bool> {
        let _ = self.resolve_record(handle)?;
        Ok(self.siread.holds(handle.slot, granularity))
    }

    /// Records a row read (`Row` predicate lock + `CheckForSerializableConflictOut`).
    pub fn record_row_read(&mut self, handle: SsiTxnHandle, target: RowTarget) -> Result<()> {
        self.record_row_read_inner(handle, target, None)
    }

    /// Records a row read charged against `lease`.
    pub fn record_row_read_with_lease(
        &mut self,
        handle: SsiTxnHandle,
        target: RowTarget,
        lease: &mut CreditLease<'_>,
    ) -> Result<()> {
        self.record_row_read_inner(handle, target, Some(lease))
    }

    fn record_row_read_inner(
        &mut self,
        handle: SsiTxnHandle,
        target: RowTarget,
        lease: Option<&mut CreditLease<'_>>,
    ) -> Result<()> {
        let (slot_idx, rec) = self.resolve_active(handle)?;
        if matches!(
            rec.mode,
            ReadOnlyMode::ReadOnly {
                safety: ReadOnlySafety::Safe,
                ..
            }
        ) {
            return Ok(());
        }
        self.siread.acquire_row(slot_idx, target, lease)?;
        self.scratch_slots.clear();
        self.writes
            .collect_row_writers(target.tree, target.key_hash, &mut self.scratch_slots);
        self.record_conflicts_from_scratch(slot_idx, true)
    }

    /// Records a leaf-page scan (`LeafPage` predicate lock + `CheckForSerializableConflictOut`).
    pub fn record_leaf_read(
        &mut self,
        handle: SsiTxnHandle,
        tree: u64,
        page_id: u64,
    ) -> Result<()> {
        self.record_leaf_read_inner(handle, tree, page_id, None)
    }

    /// Records a leaf-page scan charged against `lease`.
    pub fn record_leaf_read_with_lease(
        &mut self,
        handle: SsiTxnHandle,
        tree: u64,
        page_id: u64,
        lease: &mut CreditLease<'_>,
    ) -> Result<()> {
        self.record_leaf_read_inner(handle, tree, page_id, Some(lease))
    }

    fn record_leaf_read_inner(
        &mut self,
        handle: SsiTxnHandle,
        tree: u64,
        page_id: u64,
        lease: Option<&mut CreditLease<'_>>,
    ) -> Result<()> {
        let (slot_idx, rec) = self.resolve_active(handle)?;
        if matches!(
            rec.mode,
            ReadOnlyMode::ReadOnly {
                safety: ReadOnlySafety::Safe,
                ..
            }
        ) {
            return Ok(());
        }
        self.siread.acquire_leaf(slot_idx, tree, page_id, lease)?;
        self.scratch_slots.clear();
        self.writes
            .collect_leaf_writers(tree, page_id, &mut self.scratch_slots);
        self.record_conflicts_from_scratch(slot_idx, true)
    }

    /// Records a full-relation scan (`Relation` predicate lock + `CheckForSerializableConflictOut`).
    pub fn record_relation_read(&mut self, handle: SsiTxnHandle, tree: u64) -> Result<()> {
        self.record_relation_read_inner(handle, tree, None)
    }

    /// Records a full-relation scan charged against `lease`.
    pub fn record_relation_read_with_lease(
        &mut self,
        handle: SsiTxnHandle,
        tree: u64,
        lease: &mut CreditLease<'_>,
    ) -> Result<()> {
        self.record_relation_read_inner(handle, tree, Some(lease))
    }

    fn record_relation_read_inner(
        &mut self,
        handle: SsiTxnHandle,
        tree: u64,
        lease: Option<&mut CreditLease<'_>>,
    ) -> Result<()> {
        let (slot_idx, rec) = self.resolve_active(handle)?;
        if matches!(
            rec.mode,
            ReadOnlyMode::ReadOnly {
                safety: ReadOnlySafety::Safe,
                ..
            }
        ) {
            return Ok(());
        }
        self.siread.acquire_relation(slot_idx, tree, lease)?;
        self.scratch_slots.clear();
        self.writes
            .collect_tree_writers(tree, &mut self.scratch_slots);
        self.record_conflicts_from_scratch(slot_idx, true)
    }

    /// Records a row write (`CheckForSerializableConflictIn` across `Row`, `LeafPage`, `Relation`).
    pub fn record_write(&mut self, handle: SsiTxnHandle, target: RowTarget) -> Result<()> {
        let (slot_idx, rec) = self.resolve_active(handle)?;
        if matches!(rec.mode, ReadOnlyMode::ReadOnly { .. }) {
            return Err(LimboError::ReadOnly);
        }
        self.writes.insert(slot_idx, target)?;
        if let Some(r) = self.get_record_mut(slot_idx) {
            r.has_writes = true;
        }
        self.scratch_slots.clear();
        self.siread.collect_bucket_holders(
            PredicateGranularity::Row {
                tree: target.tree,
                key_hash: target.key_hash,
            },
            &mut self.scratch_slots,
        );
        self.siread.collect_bucket_holders(
            PredicateGranularity::LeafPage {
                tree: target.tree,
                page_id: target.page_id,
            },
            &mut self.scratch_slots,
        );
        self.siread.collect_bucket_holders(
            PredicateGranularity::Relation { tree: target.tree },
            &mut self.scratch_slots,
        );
        self.record_conflicts_from_scratch(slot_idx, false)
    }

    /// Processes `self.scratch_slots` as either writers (when `self_is_reader`) or readers.
    fn record_conflicts_from_scratch(
        &mut self,
        self_slot: u32,
        self_is_reader: bool,
    ) -> Result<()> {
        let len = self.scratch_slots.len();
        for i in 0..len {
            let Some(&other_slot) = self.scratch_slots.get(i) else {
                break;
            };
            if other_slot == self_slot {
                continue;
            }
            let (reader_slot, writer_slot) = if self_is_reader {
                (self_slot, other_slot)
            } else {
                (other_slot, self_slot)
            };
            self.record_rw_edge(reader_slot, writer_slot)?;
        }
        Ok(())
    }

    fn record_rw_edge(&mut self, reader_slot: u32, writer_slot: u32) -> Result<()> {
        let (Some(reader), Some(writer)) = (
            self.get_record(reader_slot).copied(),
            self.get_record(writer_slot).copied(),
        ) else {
            return Ok(());
        };
        // Both transactions must be concurrent: neither committed at or before the other's snapshot.
        let reader_concurrent = match reader.lifecycle {
            TxnLifecycle::Active => true,
            TxnLifecycle::Committed { commit_seq } => commit_seq > writer.snap_seq,
        };
        let writer_concurrent = match writer.lifecycle {
            TxnLifecycle::Active => true,
            TxnLifecycle::Committed { commit_seq } => commit_seq > reader.snap_seq,
        };
        if !reader_concurrent || !writer_concurrent {
            return Ok(());
        }

        let _ = self.edges.insert(reader_slot, writer_slot)?;

        // Maintain exact invariant: `reader.min_committed_out_seq` tracks the minimum `commit_seq`
        // of any concurrent `out` partner that committed strictly BEFORE `reader`.
        if let TxnLifecycle::Committed { commit_seq: w_seq } = writer.lifecycle {
            let writer_committed_before_reader = match reader.lifecycle {
                TxnLifecycle::Active => true,
                TxnLifecycle::Committed { commit_seq: r_seq } => w_seq < r_seq,
            };
            if writer_committed_before_reader {
                if let Some(r_mut) = self.get_record_mut(reader_slot) {
                    r_mut.min_committed_out_seq = Some(
                        r_mut
                            .min_committed_out_seq
                            .map_or(w_seq, |prev| prev.min(w_seq)),
                    );
                }
            }
        }
        Ok(())
    }

    /// Validates and commits `handle`, returning `CommitAt(commit_seq)` or `AbortSerialization`.
    ///
    /// On `AbortSerialization`, the transaction is cleanly aborted and its locks/writes/edges freed.
    pub fn commit_txn(&mut self, handle: SsiTxnHandle) -> Result<ResolveVerdict> {
        self.commit_txn_inner(handle, None)
    }

    /// Validates and commits `handle`, releasing bytes to `lease` on abort or RO-safe promotion.
    pub fn commit_txn_with_lease(
        &mut self,
        handle: SsiTxnHandle,
        lease: &mut CreditLease<'_>,
    ) -> Result<ResolveVerdict> {
        self.commit_txn_inner(handle, Some(lease))
    }

    fn commit_txn_inner(
        &mut self,
        handle: SsiTxnHandle,
        lease: Option<&mut CreditLease<'_>>,
    ) -> Result<ResolveVerdict> {
        let (slot_idx, rec) = self.resolve_active(handle)?;

        if rec.doomed {
            self.abort_slot_inner(slot_idx, lease)?;
            return Ok(ResolveVerdict::AbortSerialization);
        }

        // Fast path for proven-safe read-only transactions: 0 conflict checks required.
        if matches!(
            rec.mode,
            ReadOnlyMode::ReadOnly {
                safety: ReadOnlySafety::Safe,
                ..
            }
        ) {
            return self.finalize_commit(slot_idx, lease);
        }

        // First-Committer-Wins (WAW) check against concurrent committed writers.
        if rec.has_writes && self.has_concurrent_committed_waw(slot_idx, rec.snap_seq) {
            self.abort_slot_inner(slot_idx, lease)?;
            return Ok(ResolveVerdict::AbortSerialization);
        }

        // SSI Dangerous-Structure Check A: `txn` as pivot `T2` in `T1 -rw-> txn -rw-> T3`
        // where `T3` committed first (`out_seq`).
        if let Some(out_seq) = rec.min_committed_out_seq {
            self.scratch_slots.clear();
            self.edges
                .collect_in_readers(slot_idx, &mut self.scratch_slots);
            for i in 0..self.scratch_slots.len() {
                let Some(&t1_slot) = self.scratch_slots.get(i) else {
                    break;
                };
                let Some(t1) = self.get_record(t1_slot).copied() else {
                    continue;
                };
                let dangerous = match t1.lifecycle {
                    TxnLifecycle::Committed { commit_seq: in_seq } => {
                        out_seq <= in_seq && (t1.has_writes || out_seq <= t1.snap_seq)
                    }
                    TxnLifecycle::Active => {
                        // Prefer aborting the committing writer pivot over an already-conflicted
                        // active read-only transaction (Ports & Grittner PVLDB 2012 §3.2).
                        matches!(t1.mode, ReadOnlyMode::ReadOnly { .. }) && out_seq <= t1.snap_seq
                    }
                };
                if dangerous {
                    self.abort_slot_inner(slot_idx, lease)?;
                    return Ok(ResolveVerdict::AbortSerialization);
                }
            }
        }

        // SSI Dangerous-Structure Check B: `txn` as `T1` in `txn -rw-> T2 -rw-> T3`
        // where `T3` committed strictly before `T2`.
        self.scratch_slots.clear();
        self.edges
            .collect_out_writers(slot_idx, &mut self.scratch_slots);
        self.scratch_slots_aux.clear();
        for i in 0..self.scratch_slots.len() {
            let Some(&t2_slot) = self.scratch_slots.get(i) else {
                break;
            };
            let Some(t2) = self.get_record(t2_slot).copied() else {
                continue;
            };
            let Some(out_seq) = t2.min_committed_out_seq else {
                continue;
            };
            if !(rec.has_writes || out_seq <= rec.snap_seq) {
                continue;
            }
            match t2.lifecycle {
                TxnLifecycle::Committed { .. } => {
                    self.abort_slot_inner(slot_idx, lease)?;
                    return Ok(ResolveVerdict::AbortSerialization);
                }
                TxnLifecycle::Active => {
                    // `txn` commits cleanly; mark the still-active pivot `T2` doomed so it cannot
                    // subsequently commit and close the dangerous structure.
                    self.scratch_slots_aux.push(t2_slot);
                }
            }
        }
        for i in 0..self.scratch_slots_aux.len() {
            if let Some(&t2_slot) = self.scratch_slots_aux.get(i) {
                if let Some(t2_mut) = self.get_record_mut(t2_slot) {
                    t2_mut.doomed = true;
                }
            }
        }

        self.finalize_commit(slot_idx, lease)
    }

    fn has_concurrent_committed_waw(&mut self, slot_idx: u32, snap_seq: u64) -> bool {
        self.scratch_writes.clear();
        self.writes
            .collect_txn_writes(slot_idx, &mut self.scratch_writes);
        for i in 0..self.scratch_writes.len() {
            let Some(&(tree, key_hash)) = self.scratch_writes.get(i) else {
                break;
            };
            self.scratch_slots.clear();
            self.writes
                .collect_row_writers(tree, key_hash, &mut self.scratch_slots);
            for j in 0..self.scratch_slots.len() {
                let Some(&other) = self.scratch_slots.get(j) else {
                    break;
                };
                if other == slot_idx {
                    continue;
                }
                if let Some(other_rec) = self.get_record(other) {
                    if let TxnLifecycle::Committed { commit_seq } = other_rec.lifecycle {
                        if commit_seq > snap_seq {
                            return true;
                        }
                    }
                }
            }
        }
        false
    }

    fn finalize_commit(
        &mut self,
        slot_idx: u32,
        lease: Option<&mut CreditLease<'_>>,
    ) -> Result<ResolveVerdict> {
        let commit_seq = self.next_commit_seq;
        self.next_commit_seq = commit_seq
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;

        let rec_before = self
            .get_record(slot_idx)
            .copied()
            .ok_or_else(|| LimboError::InternalError("missing committing ssi txn".into()))?;

        self.unlink_active_rw(slot_idx);
        if matches!(rec_before.mode, ReadOnlyMode::ReadOnly { .. }) {
            self.ro_waiters.clear_ro_waiter(slot_idx)?;
        }

        if let Some(rec) = self.get_record_mut(slot_idx) {
            rec.lifecycle = TxnLifecycle::Committed { commit_seq };
        }
        self.active_count = self.active_count.saturating_sub(1);
        self.append_committed_list(slot_idx);

        // Stamp `min_committed_out_seq` onto every still-active reader with an edge `reader -> self`.
        self.scratch_slots.clear();
        self.edges
            .collect_in_readers(slot_idx, &mut self.scratch_slots);
        for i in 0..self.scratch_slots.len() {
            let Some(&reader_slot) = self.scratch_slots.get(i) else {
                break;
            };
            if let Some(reader) = self.get_record_mut(reader_slot) {
                if matches!(reader.lifecycle, TxnLifecycle::Active) {
                    reader.min_committed_out_seq = Some(
                        reader
                            .min_committed_out_seq
                            .map_or(commit_seq, |prev| prev.min(commit_seq)),
                    );
                }
            }
        }

        // Notify any Pending READ ONLY transactions blocked on this ReadWrite transaction.
        if matches!(rec_before.mode, ReadOnlyMode::ReadWrite) {
            self.notify_ro_waiters_on_rw_finish(slot_idx, rec_before.min_committed_out_seq, lease)?;
        }

        Ok(ResolveVerdict::CommitAt(commit_seq))
    }

    fn notify_ro_waiters_on_rw_finish(
        &mut self,
        rw_slot: u32,
        rw_min_out_seq: Option<u64>,
        mut lease: Option<&mut CreditLease<'_>>,
    ) -> Result<()> {
        self.scratch_slots.clear();
        self.ro_waiters
            .drain_rw_waiters(rw_slot, &mut self.scratch_slots)?;
        for i in 0..self.scratch_slots.len() {
            let Some(&ro_slot) = self.scratch_slots.get(i) else {
                break;
            };
            let became_safe = if let Some(ro) = self.get_record_mut(ro_slot) {
                if !matches!(ro.lifecycle, TxnLifecycle::Active) {
                    false
                } else if let ReadOnlyMode::ReadOnly {
                    deferrable,
                    safety: ReadOnlySafety::Pending { remaining_blockers },
                } = ro.mode
                {
                    if rw_min_out_seq.is_some_and(|s| s <= ro.snap_seq) {
                        ro.mode = ReadOnlyMode::ReadOnly {
                            deferrable,
                            safety: ReadOnlySafety::Unsafe,
                        };
                        false
                    } else {
                        let next_rem = remaining_blockers.saturating_sub(1);
                        if next_rem == 0 {
                            ro.mode = ReadOnlyMode::ReadOnly {
                                deferrable,
                                safety: ReadOnlySafety::Safe,
                            };
                            true
                        } else {
                            ro.mode = ReadOnlyMode::ReadOnly {
                                deferrable,
                                safety: ReadOnlySafety::Pending {
                                    remaining_blockers: next_rem,
                                },
                            };
                            false
                        }
                    }
                } else {
                    false
                }
            } else {
                false
            };
            if became_safe {
                let _ = self
                    .siread
                    .release_all_for_txn(ro_slot, lease.as_deref_mut())?;
            }
        }
        Ok(())
    }

    /// Aborts an active transaction, freeing all of its predicate locks, writes, edges, and slot.
    pub fn abort_txn(&mut self, handle: SsiTxnHandle) -> Result<()> {
        let (slot_idx, _) = self.resolve_active(handle)?;
        self.abort_slot_inner(slot_idx, None)
    }

    /// Aborts an active transaction and releases its [`SiReadTable`] bytes back to `lease`.
    pub fn abort_txn_with_lease(
        &mut self,
        handle: SsiTxnHandle,
        lease: &mut CreditLease<'_>,
    ) -> Result<()> {
        let (slot_idx, _) = self.resolve_active(handle)?;
        self.abort_slot_inner(slot_idx, Some(lease))
    }

    fn abort_slot_inner(
        &mut self,
        slot_idx: u32,
        mut lease: Option<&mut CreditLease<'_>>,
    ) -> Result<()> {
        let rec = self
            .get_record(slot_idx)
            .copied()
            .ok_or_else(|| LimboError::InternalError("missing aborting ssi txn".into()))?;

        self.unlink_active_rw(slot_idx);
        if matches!(rec.mode, ReadOnlyMode::ReadOnly { .. }) {
            self.ro_waiters.clear_ro_waiter(slot_idx)?;
        } else {
            // An aborted RW transaction cannot create a dangerous structure -> notify RO waiters cleanly.
            self.notify_ro_waiters_on_rw_finish(slot_idx, None, lease.as_deref_mut())?;
        }

        let _ = self.siread.release_all_for_txn(slot_idx, lease)?;
        self.writes.release_all_for_txn(slot_idx)?;
        self.scratch_slots.clear();
        self.scratch_slots_aux.clear();
        self.edges.remove_all_for_txn(
            slot_idx,
            &mut self.scratch_slots,
            &mut self.scratch_slots_aux,
        )?;

        self.active_count = self.active_count.saturating_sub(1);
        self.free_txn_slot(slot_idx)?;
        Ok(())
    }

    fn free_txn_slot(&mut self, slot_idx: u32) -> Result<()> {
        let idx_u = usize::try_from(slot_idx).map_err(|_| LimboError::IntegerOverflow)?;
        let slot = self
            .txns
            .get_mut(idx_u)
            .ok_or_else(|| LimboError::InternalError("free txn slot out of bounds".into()))?;
        slot.generation = slot.generation.wrapping_add(1);
        slot.state = TxnSlotState::Vacant {
            next_free: self.free_head,
        };
        self.free_head = slot_idx;
        self.tracked_count = self.tracked_count.saturating_sub(1);
        Ok(())
    }

    /// Reclaims all committed transactions with `commit_seq <= oldest_active_snap` in O(1) per slot.
    pub fn reclaim(&mut self, oldest_active_snap: u64) -> usize {
        self.reclaim_inner(oldest_active_snap, None)
    }

    /// Reclaims all committed transactions with `commit_seq <= oldest_active_snap`, releasing
    /// reclaimed [`SiReadTable`] bytes back to `lease`.
    pub fn reclaim_with_lease(
        &mut self,
        oldest_active_snap: u64,
        lease: &mut CreditLease<'_>,
    ) -> usize {
        self.reclaim_inner(oldest_active_snap, Some(lease))
    }

    fn reclaim_inner(
        &mut self,
        oldest_active_snap: u64,
        mut lease: Option<&mut CreditLease<'_>>,
    ) -> usize {
        let mut reclaimed = 0usize;
        let bound = self.txns.len();
        for _ in 0..=bound {
            let head = self.committed_head;
            if head == NONE_IDX {
                break;
            }
            let Some(rec) = self.get_record(head).copied() else {
                break;
            };
            let TxnLifecycle::Committed { commit_seq } = rec.lifecycle else {
                break;
            };
            if commit_seq > oldest_active_snap {
                // `committed_head..committed_tail` is strictly ordered by ascending `commit_seq`.
                break;
            }
            self.unlink_committed_list(head);
            let _ = self.siread.release_all_for_txn(head, lease.as_deref_mut());
            let _ = self.writes.release_all_for_txn(head);

            self.scratch_slots.clear();
            self.scratch_slots_aux.clear();
            let _ = self.edges.remove_all_for_txn(
                head,
                &mut self.scratch_slots,
                &mut self.scratch_slots_aux,
            );
            // Preserve summary `in_conflict` on any surviving committed partner whose reader was
            // just reclaimed (its `min_committed_out_seq` is already cached directly on the partner).
            for i in 0..self.scratch_slots.len() {
                if let Some(&writer_slot) = self.scratch_slots.get(i) {
                    if let Some(w_rec) = self.get_record_mut(writer_slot) {
                        w_rec.summary_in_conflict = true;
                    }
                }
            }

            if self.free_txn_slot(head).is_ok() {
                reclaimed = reclaimed.saturating_add(1);
            }
        }
        reclaimed
    }
}

/// Key identifier in a local resolver micro-batch wave.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct BatchKey {
    pub tree: u64,
    pub key_hash: u64,
}

/// Inclusive key range scanned in a local resolver micro-batch wave.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct BatchRange {
    pub tree: u64,
    pub lo: u64,
    pub hi: u64,
}

impl BatchRange {
    #[inline]
    const fn covers(self, key: BatchKey) -> bool {
        key.tree == self.tree && self.lo <= key.key_hash && key.key_hash <= self.hi
    }
}

/// One transaction submitted to [`RawBatchValidator`].
#[derive(Clone, Copy, Debug)]
pub struct BatchTxn<'a> {
    pub txn_id: u64,
    pub snap_ts: u64,
    pub read_keys: &'a [BatchKey],
    pub read_ranges: &'a [BatchRange],
    pub write_keys: &'a [BatchKey],
}

/// Configuration bounds for [`RawBatchValidator`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RawBatchConfig {
    pub max_batch_txns: usize,
    pub max_history_writes: usize,
}

impl RawBatchConfig {
    /// Validates and constructs a [`RawBatchConfig`].
    pub fn new(max_batch_txns: usize, max_history_writes: usize) -> Result<Self> {
        if max_batch_txns == 0 || max_history_writes == 0 {
            return Err(LimboError::InvalidArgument(
                "raw batch config bounds must be non-zero".into(),
            ));
        }
        Ok(Self {
            max_batch_txns,
            max_history_writes,
        })
    }
}

/// Per-wave summary metrics returned by [`RawBatchValidator::validate_wave`].
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct WaveStats {
    pub submitted: usize,
    pub committed_normal: usize,
    pub committed_reordered: usize,
    pub aborted: usize,
    pub wave_min_ts: Option<u64>,
    pub wave_max_ts: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum LocalDecision {
    Normal,
    Reordered,
    StaleReadOnly(u64),
    Abort,
}

#[derive(Clone, Copy, Debug)]
struct HistoryEntry {
    commit_ts: u64,
    key: BatchKey,
}

/// Local micro-batch Aria Rule-2 RAW reordering validator (Lu et al., PVLDB 2020 §3.2).
///
/// Validates a concurrent resolver micro-batch in O(batch) with zero global execution epoch
/// barrier, committing transactions with a RAW overlap via [`ResolveVerdict::CommitReorderedBefore`]
/// whenever they have neither a WAW conflict nor an opposing WAR edge. Assigned timestamps form an
/// explicit strict topological order of every committed transaction across waves.
#[derive(Debug)]
pub struct RawBatchValidator {
    config: RawBatchConfig,
    current_ts: u64,
    pruned_up_to: u64,
    prior_writes: FxHashMap<BatchKey, u64>,
    history_ring: Vec<HistoryEntry>,
    ring_head: usize,
    ring_len: usize,
    committed_writes: FxHashSet<BatchKey>,
    committed_reads: FxHashSet<BatchKey>,
    committed_write_list: Vec<BatchKey>,
    committed_read_ranges: Vec<BatchRange>,
    decisions: Vec<LocalDecision>,
}

impl RawBatchValidator {
    /// Constructs a new [`RawBatchValidator`] with pre-bounded scratch and history buffers.
    pub fn new(config: RawBatchConfig) -> Result<Self> {
        Ok(Self {
            config,
            current_ts: 0,
            pruned_up_to: 0,
            prior_writes: FxHashMap::default(),
            history_ring: vec![
                HistoryEntry {
                    commit_ts: 0,
                    key: BatchKey {
                        tree: 0,
                        key_hash: 0,
                    },
                };
                config.max_history_writes
            ],
            ring_head: 0,
            ring_len: 0,
            committed_writes: FxHashSet::default(),
            committed_reads: FxHashSet::default(),
            committed_write_list: Vec::new(),
            committed_read_ranges: Vec::new(),
            decisions: Vec::new(),
        })
    }

    /// Highest commit timestamp assigned across all completed waves (`0` initially).
    pub fn current_ts(&self) -> u64 {
        self.current_ts
    }

    /// Number of prior-wave write history entries currently retained.
    pub fn history_len(&self) -> usize {
        self.ring_len
    }

    /// Highest commit timestamp whose prior-wave write history has been pruned (fail-closed fence).
    pub fn pruned_up_to(&self) -> u64 {
        self.pruned_up_to
    }

    /// Validates one concurrent micro-batch wave, writing one [`ResolveVerdict`] per input
    /// transaction into `verdicts` (reusing its allocation).
    pub fn validate_wave(
        &mut self,
        batch: &[BatchTxn<'_>],
        verdicts: &mut Vec<ResolveVerdict>,
    ) -> Result<WaveStats> {
        if batch.len() > self.config.max_batch_txns {
            return Err(LimboError::InvalidArgument(
                "micro-batch exceeds configured max_batch_txns".into(),
            ));
        }

        verdicts.clear();
        if batch.is_empty() {
            return Ok(WaveStats::default());
        }

        self.committed_writes.clear();
        self.committed_reads.clear();
        self.committed_write_list.clear();
        self.committed_read_ranges.clear();
        self.decisions.clear();
        self.decisions.reserve(batch.len());

        let mut reordered_count = 0usize;
        let mut normal_count = 0usize;
        let mut stale_ro_count = 0usize;
        let mut aborted_count = 0usize;

        for txn in batch {
            // 1. Validate against already-committed prior waves.
            if txn.snap_ts < self.current_ts {
                if txn.write_keys.is_empty() {
                    if txn.snap_ts < self.pruned_up_to || self.has_prior_read_conflict(txn) {
                        self.decisions
                            .push(LocalDecision::StaleReadOnly(txn.snap_ts));
                        stale_ro_count = stale_ro_count.saturating_add(1);
                        continue;
                    }
                } else if txn.snap_ts < self.pruned_up_to
                    || self.has_prior_write_conflict(txn)
                    || self.has_prior_read_conflict(txn)
                {
                    self.decisions.push(LocalDecision::Abort);
                    aborted_count = aborted_count.saturating_add(1);
                    continue;
                }
            }

            // 2. Within-batch WAW check (Aria Rule 1: at most one committed writer per key).
            let has_waw = txn
                .write_keys
                .iter()
                .any(|k| self.committed_writes.contains(k));
            if has_waw {
                self.decisions.push(LocalDecision::Abort);
                aborted_count = aborted_count.saturating_add(1);
                continue;
            }

            // 3. Within-batch RAW check: `T_i -rw-> T_j` for some earlier committed `j < i`.
            let has_raw_point = txn
                .read_keys
                .iter()
                .any(|k| self.committed_writes.contains(k));
            let has_raw_range = !has_raw_point
                && !txn.read_ranges.is_empty()
                && txn
                    .read_ranges
                    .iter()
                    .any(|r| self.committed_write_list.iter().any(|&w| r.covers(w)));
            let has_raw = has_raw_point || has_raw_range;

            // 4. Within-batch WAR check: `T_j -rw-> T_i` for some earlier committed `j < i`.
            let has_war_point = txn
                .write_keys
                .iter()
                .any(|k| self.committed_reads.contains(k));
            let has_war_range = !has_war_point
                && !self.committed_read_ranges.is_empty()
                && txn
                    .write_keys
                    .iter()
                    .any(|&w| self.committed_read_ranges.iter().any(|r| r.covers(w)));
            let has_war = has_war_point || has_war_range;

            // 5. Aria Rule 2: abort iff both RAW and WAR exist (breaks every rw-cycle of length >= 2).
            if has_raw && has_war {
                self.decisions.push(LocalDecision::Abort);
                aborted_count = aborted_count.saturating_add(1);
                continue;
            }

            if has_raw {
                self.decisions.push(LocalDecision::Reordered);
                reordered_count = reordered_count.saturating_add(1);
            } else {
                self.decisions.push(LocalDecision::Normal);
                normal_count = normal_count.saturating_add(1);
            }

            for &rk in txn.read_keys {
                self.committed_reads.insert(rk);
            }
            for &rr in txn.read_ranges {
                self.committed_read_ranges.push(rr);
            }
            for &wk in txn.write_keys {
                if self.committed_writes.insert(wk) {
                    self.committed_write_list.push(wk);
                }
            }
        }

        // 6. Assign exact topological timestamps in O(n):
        //    All `Reordered` txns precede all `Normal` txns; within `Reordered`, descending batch
        //    index satisfies `i > j => T_i -rw-> T_j`; within `Normal`, ascending batch index
        //    satisfies `j < i => T_j -rw-> T_i`.
        let wave_commits = reordered_count.saturating_add(normal_count);
        let wave_start_ts = if wave_commits > 0 {
            self.current_ts
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?
        } else {
            self.current_ts
        };
        let reordered_u64 =
            u64::try_from(reordered_count).map_err(|_| LimboError::IntegerOverflow)?;

        let mut reordered_rank = 0u64;
        let mut normal_rank = 0u64;
        let mut wave_min_ts: Option<u64> = None;
        let mut wave_max_ts: Option<u64> = None;

        verdicts.reserve(batch.len());
        for i in 0..batch.len() {
            let decision = self
                .decisions
                .get(i)
                .copied()
                .unwrap_or(LocalDecision::Abort);
            let verdict = match decision {
                LocalDecision::Reordered => {
                    let offset = reordered_u64
                        .saturating_sub(1)
                        .saturating_sub(reordered_rank);
                    let ts = wave_start_ts
                        .checked_add(offset)
                        .ok_or(LimboError::IntegerOverflow)?;
                    reordered_rank = reordered_rank.saturating_add(1);
                    wave_min_ts = Some(wave_min_ts.map_or(ts, |m| m.min(ts)));
                    wave_max_ts = Some(wave_max_ts.map_or(ts, |m| m.max(ts)));
                    ResolveVerdict::CommitReorderedBefore(ts)
                }
                LocalDecision::Normal => {
                    let offset = reordered_u64
                        .checked_add(normal_rank)
                        .ok_or(LimboError::IntegerOverflow)?;
                    let ts = wave_start_ts
                        .checked_add(offset)
                        .ok_or(LimboError::IntegerOverflow)?;
                    normal_rank = normal_rank.saturating_add(1);
                    wave_min_ts = Some(wave_min_ts.map_or(ts, |m| m.min(ts)));
                    wave_max_ts = Some(wave_max_ts.map_or(ts, |m| m.max(ts)));
                    ResolveVerdict::CommitAt(ts)
                }
                LocalDecision::StaleReadOnly(snap_ts) => {
                    ResolveVerdict::CommitReorderedBefore(snap_ts)
                }
                LocalDecision::Abort => ResolveVerdict::AbortSerialization,
            };
            verdicts.push(verdict);
        }

        if let Some(max_ts) = wave_max_ts {
            self.current_ts = max_ts;
            // Record committed writes in exact ascending commit_ts order so `history_ring` stays
            // monotonically non-decreasing: `Reordered` in reverse batch index, then `Normal` forward.
            for i in (0..batch.len()).rev() {
                if matches!(self.decisions.get(i), Some(LocalDecision::Reordered)) {
                    if let (Some(txn), Some(ts)) =
                        (batch.get(i), verdicts.get(i).and_then(|v| v.commit_ts()))
                    {
                        for &wk in txn.write_keys {
                            self.record_history_write(ts, wk);
                        }
                    }
                }
            }
            for (i, txn) in batch.iter().enumerate() {
                if matches!(self.decisions.get(i), Some(LocalDecision::Normal)) {
                    if let Some(ts) = verdicts.get(i).and_then(|v| v.commit_ts()) {
                        for &wk in txn.write_keys {
                            self.record_history_write(ts, wk);
                        }
                    }
                }
            }
        }

        Ok(WaveStats {
            submitted: batch.len(),
            committed_normal: normal_count,
            committed_reordered: reordered_count.saturating_add(stale_ro_count),
            aborted: aborted_count,
            wave_min_ts,
            wave_max_ts,
        })
    }

    fn has_prior_write_conflict(&self, txn: &BatchTxn<'_>) -> bool {
        txn.write_keys.iter().any(|k| {
            self.prior_writes
                .get(k)
                .is_some_and(|&c_ts| c_ts > txn.snap_ts)
        })
    }

    fn has_prior_read_conflict(&self, txn: &BatchTxn<'_>) -> bool {
        if txn.read_keys.iter().any(|k| {
            self.prior_writes
                .get(k)
                .is_some_and(|&c_ts| c_ts > txn.snap_ts)
        }) {
            return true;
        }
        if !txn.read_ranges.is_empty() {
            for (&wk, &c_ts) in &self.prior_writes {
                if c_ts > txn.snap_ts && txn.read_ranges.iter().any(|r| r.covers(wk)) {
                    return true;
                }
            }
        }
        false
    }

    fn record_history_write(&mut self, commit_ts: u64, key: BatchKey) {
        let cap = self.history_ring.len();
        if cap == 0 {
            self.pruned_up_to = self.pruned_up_to.max(commit_ts);
            return;
        }
        if self.ring_len == cap {
            self.evict_oldest_history_entry();
        }
        let tail = self
            .ring_head
            .saturating_add(self.ring_len)
            .checked_rem(cap)
            .unwrap_or(0);
        if let Some(slot) = self.history_ring.get_mut(tail) {
            *slot = HistoryEntry { commit_ts, key };
        }
        self.ring_len = self.ring_len.saturating_add(1);
        let prev = self.prior_writes.get(&key).copied().unwrap_or(0);
        if commit_ts >= prev {
            self.prior_writes.insert(key, commit_ts);
        }
    }

    fn evict_oldest_history_entry(&mut self) {
        let cap = self.history_ring.len();
        if self.ring_len == 0 || cap == 0 {
            return;
        }
        if let Some(old) = self.history_ring.get(self.ring_head).copied() {
            self.pruned_up_to = self.pruned_up_to.max(old.commit_ts);
            if self.prior_writes.get(&old.key).copied() == Some(old.commit_ts) {
                self.prior_writes.remove(&old.key);
            }
        }
        self.ring_head = self
            .ring_head
            .saturating_add(1)
            .checked_rem(cap)
            .unwrap_or(0);
        self.ring_len = self.ring_len.saturating_sub(1);
    }

    /// Prunes prior-wave write history entries with `commit_ts <= oldest_active_snap` and advances
    /// the fail-closed `pruned_up_to` fence. Returns the count of pruned entries.
    pub fn prune_history(&mut self, oldest_active_snap: u64) -> usize {
        let cap = self.history_ring.len();
        if cap == 0 {
            self.pruned_up_to = self.pruned_up_to.max(oldest_active_snap);
            return 0;
        }
        let mut pruned = 0usize;
        let bound = self.ring_len;
        for _ in 0..bound {
            let Some(head_entry) = self.history_ring.get(self.ring_head).copied() else {
                break;
            };
            if head_entry.commit_ts > oldest_active_snap {
                break;
            }
            self.evict_oldest_history_entry();
            pruned = pruned.saturating_add(1);
        }
        self.pruned_up_to = self.pruned_up_to.max(oldest_active_snap);
        pruned
    }
}
