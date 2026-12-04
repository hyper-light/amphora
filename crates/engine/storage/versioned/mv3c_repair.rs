//! MV3C statement-level partial rollback and zero-allocation transaction repair
//! (`docs/CONCURRENCY_DESIGN_PT2.md`, Phase 7 Item 7.1; Dashti et al., SIGMOD).
//!
//! Composes directly with [`TxnArena`] and [`SavepointMark`] to preserve conflict-free prefix
//! statements `0..c` and re-execute only the invalidated suffix `c..N` on a refreshed snapshot:
//! - Flat contiguous reusable buffers (`checkpoints`, `bytes`, `read_points`, `read_spans`,
//!   `dep_edges`) charged to [`HierarchicalBudget`] via [`CreditLease`] (`0` steady-state and `0`
//!   repair heap allocations; `Drop` returns 100% of charged capacity).
//! - Iterative cross-statement dataflow dependency closure (`0` recursion, `CLAUDE.md §11`).
//! - Write-read, range-phantom, and blind-write snapshot-mixing validation over `(snap_old, snap_new]`
//!   pulling `c` back to the earliest prefix statement invalidated by advancing the snapshot
//!   (guaranteeing strict serializability with `0` anomalies).
//! - Fail-closed externalized output guard (`AbortReason::ExternalizedOutput`) and caller-supplied
//!   deadline-derived retry budget (`AbortReason::BudgetExhausted`, zero picked retry constants).

use super::credit_lease::{CreditLease, HierarchicalBudget};
use super::memory::Source;
use super::resolver::{IntervalArena, ReadPoint, ReadSpan};
use super::txn_arena::{BufferedWrite, SavepointMark, SpanBound, TxnArena};
use crate::error::LimboError;
use crate::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use crate::sync::Arc;
use crate::Result;
use std::fmt;
use std::mem::size_of;
use std::ops::Bound;

fn next_tracker_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, AtomicOrdering::Relaxed)
}

/// Memory budget category tag charged to [`CreditLease::reserve`] on every tracker buffer growth.
pub const REPAIR_BUDGET_TAG: &str = "mv3c_repair";

/// CLRS §17.4 dynamic-table geometric growth multiplier (`2×`).
const GROWTH_MULTIPLIER: usize = 2;
/// CLRS §17.4 dynamic-table contraction high-water multiplier (`4×` learned EWMA).
const CONTRACTION_HIGH_WATER_MULTIPLIER: u64 = 4;
/// CLRS §17.4 dynamic-table contraction target multiplier (`2×` learned EWMA).
const CONTRACTION_TARGET_MULTIPLIER: u64 = 2;
/// RFC 6298 §2.3 (Jacobson/Karels) EWMA smoothing denominator (`α = 1/8`), matching `txn_arena.rs`.
const EWMA_DENOMINATOR: u64 = 8;

/// Per-statement boundary stored in a flat reusable array inside [`RepairTracker`]
/// (zero extra allocations on repair).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StmtCheckpoint {
    pub stmt_idx: u16,
    pub mark: SavepointMark,
    pub read_points_start: u32,
    pub read_spans_start: u32,
    pub outputs_len: u32,
    pub externalized_outputs: u32,
    pub dep_mask_offset: u32,
}

/// Flat per-statement point-read descriptor referencing key bytes inside
/// [`RepairTracker`]'s contiguous byte slab (`24` bytes, zero nested heap pointers).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StmtReadEntry {
    pub tree: u64,
    pub off: u32,
    pub len: u32,
    pub stmt_idx: u16,
}

/// Flat per-statement range/predicate read descriptor referencing bound bytes inside
/// [`RepairTracker`]'s contiguous byte slab.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StmtReadSpan {
    pub tree: u64,
    pub start: SpanBound,
    pub end: SpanBound,
    pub stmt_idx: u16,
}

/// Flat cross-statement dataflow dependency edge (`producer < consumer`), indicating statement
/// `consumer` consumed a value, temp row, or variable produced by statement `producer`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StmtDepEdge {
    pub producer: u16,
    pub consumer: u16,
}

/// Conflicting key point, range/predicate, or watermark escalation witness.
///
/// Borrows key bytes directly from the resolver or caller slab (zero allocations).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyRangeOrPoint<'a> {
    /// Exact key conflict `(tree, key)` from a point read or write-write collision.
    Point(&'a [u8]),
    /// Range/predicate conflict `(tree, start..end)` from a phantom/interval overlap.
    Range {
        start: Bound<&'a [u8]>,
        end: Bound<&'a [u8]>,
    },
    /// Per-tree watermark escalation matching every non-empty read or write on `tree`.
    WholeTree,
    /// Global watermark escalation matching every tracked statement across all trees.
    AllTrees,
}

/// Conflict witness returned by resolver validation on serialization failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConflictWitness<'a> {
    pub tree: u64,
    pub key: KeyRangeOrPoint<'a>,
}

impl<'a> ConflictWitness<'a> {
    /// Constructs a point-key conflict witness on `(tree, key)`.
    #[must_use]
    pub const fn point(tree: u64, key: &'a [u8]) -> Self {
        Self {
            tree,
            key: KeyRangeOrPoint::Point(key),
        }
    }

    /// Constructs a range/predicate conflict witness on `(tree, start..end)`.
    #[must_use]
    pub const fn range(tree: u64, start: Bound<&'a [u8]>, end: Bound<&'a [u8]>) -> Self {
        Self {
            tree,
            key: KeyRangeOrPoint::Range { start, end },
        }
    }

    /// Constructs a per-tree escalated watermark witness on `tree`.
    #[must_use]
    pub const fn whole_tree(tree: u64) -> Self {
        Self {
            tree,
            key: KeyRangeOrPoint::WholeTree,
        }
    }

    /// Constructs a global escalated watermark witness across all trees.
    #[must_use]
    pub const fn all_trees() -> Self {
        Self {
            tree: 0,
            key: KeyRangeOrPoint::AllTrees,
        }
    }
}

/// Explicit reason why MV3C partial repair declined partial rollback and required a full abort.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AbortReason {
    /// Client outputs were already flushed/externalized; repairing past sent rows is forbidden.
    ExternalizedOutput,
    /// The earliest invalidated statement (after conflict, snapshot-validity, and dataflow
    /// pullback) is statement `0`, leaving no valid prefix to preserve.
    ConflictAtFirstStmt,
    /// Elapsed repair time reached `deadline_budget_ns` or failed to advance monotonically.
    BudgetExhausted,
    /// No active transaction or statement checkpoints exist.
    NoCheckpoints,
    /// The conflict witness matched no tracked read or write (fail-closed).
    UnattributedConflict,
    /// The proposed refreshed snapshot precedes the transaction's effective snapshot (fail-closed).
    NonMonotonicSnapshot,
}

/// Opaque, sealed partial-rollback plan produced exclusively by [`RepairTracker::plan_repair`].
///
/// Binds the rollback target (`from_stmt`, `rollback_mark`, `truncate_outputs_to`) to the owning
/// [`RepairTracker`], transaction generation, state epoch, and validated snapshot window
/// `(checked_from_ts, checked_to_ts]`. External callers cannot construct or mutate this type, and
/// [`RepairTracker::apply_repair`] installs strictly `checked_to_ts()`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartialRollbackPlan {
    tracker_id: u64,
    txn_generation: u64,
    state_epoch: u64,
    checked_from_ts: u64,
    checked_to_ts: u64,
    planned_elapsed_ns: u64,
    rollback_mark: SavepointMark,
    truncate_outputs_to: u32,
    from_stmt: u16,
}

impl PartialRollbackPlan {
    /// Earliest invalidated statement index (`> 0`); statements `0..from_stmt()` survive.
    #[inline]
    #[must_use]
    pub const fn from_stmt(&self) -> u16 {
        self.from_stmt
    }

    /// [`TxnArena`] savepoint mark to roll back to before re-executing `from_stmt()..N`.
    #[inline]
    #[must_use]
    pub const fn rollback_mark(&self) -> SavepointMark {
        self.rollback_mark
    }

    /// Unflushed client output buffer length to truncate back to before re-executing `from_stmt()..N`.
    #[inline]
    #[must_use]
    pub const fn truncate_outputs_to(&self) -> u32 {
        self.truncate_outputs_to
    }

    /// Transaction's `effective_snap_ts` at planning time (lower bound of validated window).
    #[inline]
    #[must_use]
    pub const fn checked_from_ts(&self) -> u64 {
        self.checked_from_ts
    }

    /// Refreshed snapshot validated over `(checked_from_ts(), checked_to_ts()]` for the kept
    /// prefix; [`RepairTracker::apply_repair`] installs this exact snapshot.
    #[inline]
    #[must_use]
    pub const fn checked_to_ts(&self) -> u64 {
        self.checked_to_ts
    }
}

/// Explicit decision produced by [`RepairTracker::plan_repair`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RepairPlan {
    /// Truncate buffered writes, reads, dependencies, and unflushed outputs back to
    /// `plan.from_stmt()` and re-execute `from_stmt..N` on `plan.checked_to_ts()` (`0` heap
    /// allocations).
    PartialRollback(PartialRollbackPlan),
    /// Partial repair cannot safely proceed; abort cleanly and return `SerializationFailure`/`40001`.
    FullAbort { reason: AbortReason },
}

/// One committed write `(tree, key, commit_ts)` observed in a snapshot window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommittedWrite<'a> {
    pub tree: u64,
    pub key: &'a [u8],
    pub commit_ts: u64,
}

/// Zero-allocation predicate queried during snapshot-advance validation (`snap_old -> snap_new`)
/// to verify surviving prefix statements `0..c` remain strictly valid at `snap_new`.
///
/// Implementations must be fail-closed: return `true` whenever a committed write in
/// `(snap_old, snap_new]` (or an escalated watermark `> snap_old`) may have modified the queried
/// key or interval.
pub trait SnapshotConflictCheck {
    fn point_modified_after(&self, tree: u64, key: &[u8], snap_old: u64, snap_new: u64) -> bool;

    fn span_modified_after(
        &self,
        tree: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        snap_old: u64,
        snap_new: u64,
    ) -> bool;
}

impl SnapshotConflictCheck for [CommittedWrite<'_>] {
    fn point_modified_after(&self, tree: u64, key: &[u8], snap_old: u64, snap_new: u64) -> bool {
        if snap_new < snap_old {
            return true;
        }
        for w in self {
            if w.commit_ts > snap_old && w.commit_ts <= snap_new && w.tree == tree && w.key == key {
                return true;
            }
        }
        false
    }

    fn span_modified_after(
        &self,
        tree: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        snap_old: u64,
        snap_new: u64,
    ) -> bool {
        if snap_new < snap_old {
            return true;
        }
        if span_is_empty(start, end) {
            return false;
        }
        for w in self {
            if w.commit_ts > snap_old
                && w.commit_ts <= snap_new
                && w.tree == tree
                && key_in_bounds(w.key, start, end)
            {
                return true;
            }
        }
        false
    }
}

impl SnapshotConflictCheck for &[CommittedWrite<'_>] {
    fn point_modified_after(&self, tree: u64, key: &[u8], snap_old: u64, snap_new: u64) -> bool {
        (**self).point_modified_after(tree, key, snap_old, snap_new)
    }

    fn span_modified_after(
        &self,
        tree: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        snap_old: u64,
        snap_new: u64,
    ) -> bool {
        (**self).span_modified_after(tree, start, end, snap_old, snap_new)
    }
}

impl SnapshotConflictCheck for IntervalArena {
    fn point_modified_after(&self, tree: u64, key: &[u8], snap_old: u64, snap_new: u64) -> bool {
        if snap_new < snap_old {
            return true;
        }
        let rp = ReadPoint { tree, key };
        self.any_overlap_after(&[rp], &[], snap_old, None)
    }

    fn span_modified_after(
        &self,
        tree: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        snap_old: u64,
        snap_new: u64,
    ) -> bool {
        if snap_new < snap_old {
            return true;
        }
        if span_is_empty(start, end) {
            return false;
        }
        if self.global_watermark() > snap_old || self.table_watermark(tree) > snap_old {
            return true;
        }
        let (lo, lo_inclusive) = match start {
            Bound::Unbounded => (&[][..], true),
            Bound::Included(b) => (b, true),
            Bound::Excluded(b) => (b, false),
        };
        let (hi, hi_inclusive) = match end {
            Bound::Included(b) => (b, true),
            Bound::Excluded(b) => (b, false),
            Bound::Unbounded => {
                // `IntervalArena` does not expose an unbounded-high scan in Wave 1: fail closed
                // whenever any committed node is live so zero false commits can ever slip through.
                return self.live_nodes() > 0;
            }
        };
        let span = ReadSpan {
            tree,
            lo,
            hi,
            lo_inclusive,
            hi_inclusive,
        };
        self.any_overlap_after(&[], &[span], snap_old, None)
    }
}

#[inline]
fn span_is_empty(start: Bound<&[u8]>, end: Bound<&[u8]>) -> bool {
    match (start, end) {
        (_, Bound::Excluded(&[])) => true,
        (Bound::Included(lo), Bound::Included(hi)) => lo > hi,
        (Bound::Included(lo), Bound::Excluded(hi))
        | (Bound::Excluded(lo), Bound::Included(hi))
        | (Bound::Excluded(lo), Bound::Excluded(hi)) => lo >= hi,
        _ => false,
    }
}

/// Returns `true` iff `key` lies inside the byte-ordered interval `(start, end)`.
#[inline]
#[must_use]
pub fn key_in_bounds(key: &[u8], start: Bound<&[u8]>, end: Bound<&[u8]>) -> bool {
    let above_start = match start {
        Bound::Unbounded => true,
        Bound::Included(lo) => key >= lo,
        Bound::Excluded(lo) => key > lo,
    };
    if !above_start {
        return false;
    }
    match end {
        Bound::Unbounded => true,
        Bound::Included(hi) => key <= hi,
        Bound::Excluded(hi) => key < hi,
    }
}

/// Returns `true` iff two byte-ordered intervals `(a_start, a_end)` and `(b_start, b_end)`
/// have a non-empty intersection.
#[inline]
#[must_use]
pub fn spans_overlap(
    a_start: Bound<&[u8]>,
    a_end: Bound<&[u8]>,
    b_start: Bound<&[u8]>,
    b_end: Bound<&[u8]>,
) -> bool {
    !span_is_empty(a_start, a_end)
        && !span_is_empty(b_start, b_end)
        && !span_is_empty(b_start, a_end)
        && !span_is_empty(a_start, b_end)
}

enum BudgetRef<'a> {
    Borrowed(&'a HierarchicalBudget),
    Shared(Arc<HierarchicalBudget>),
}

impl BudgetRef<'_> {
    #[inline]
    fn as_ref(&self) -> &HierarchicalBudget {
        match self {
            Self::Borrowed(b) => b,
            Self::Shared(b) => b,
        }
    }
}

/// Explicit transaction lifecycle state (`no-implicit-states`): per-transaction snapshot, budget,
/// externalized output count, and retry telemetry exist only while `Active`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TxnPhase {
    Idle,
    Active {
        effective_snap_ts: u64,
        deadline_budget_ns: u64,
        elapsed_repair_ns: u64,
        externalized_outputs: u32,
        repair_attempts: u32,
    },
}

/// Contiguous, budget-bounded, reusable per-worker MV3C statement-level repair tracker.
///
/// Mirrors [`TxnArena`]'s ownership model: zero upfront allocations, strict pre-allocation
/// charging to [`HierarchicalBudget`] via [`CreditLease`], warm capacity retention across
/// transactions with CLRS §17.4 contraction past `4×` RFC 6298 EWMA, and `0` heap allocations
/// during conflict resolution, repair planning, and suffix rollback.
pub struct RepairTracker<'a> {
    budget: BudgetRef<'a>,
    tracker_id: u64,
    txn_generation: u64,
    state_epoch: u64,
    phase: TxnPhase,
    checkpoints: Vec<StmtCheckpoint>,
    bytes: Vec<u8>,
    read_points: Vec<StmtReadEntry>,
    read_spans: Vec<StmtReadSpan>,
    dep_edges: Vec<StmtDepEdge>,
    deps_monotonic: bool,
    charged_bytes: u64,
    ewma_bytes_slab: u64,
    ewma_checkpoints_len: u64,
    ewma_read_points_len: u64,
    ewma_read_spans_len: u64,
    ewma_dep_edges_len: u64,
    alloc_events: u64,
}

impl fmt::Debug for RepairTracker<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RepairTracker")
            .field("txn_generation", &self.txn_generation)
            .field("phase", &self.phase)
            .field("checkpoints_len", &self.checkpoints.len())
            .field("bytes_len", &self.bytes.len())
            .field("read_points_len", &self.read_points.len())
            .field("read_spans_len", &self.read_spans.len())
            .field("dep_edges_len", &self.dep_edges.len())
            .field("charged_bytes", &self.charged_bytes)
            .finish()
    }
}

impl<'a> RepairTracker<'a> {
    /// Creates an empty [`RepairTracker`] bound to `budget` (zero upfront heap allocations).
    #[must_use]
    pub fn new(budget: &'a HierarchicalBudget) -> Self {
        Self::with_budget_ref(BudgetRef::Borrowed(budget))
    }

    fn with_budget_ref(budget: BudgetRef<'a>) -> Self {
        Self {
            budget,
            tracker_id: next_tracker_id(),
            txn_generation: 0,
            state_epoch: 0,
            phase: TxnPhase::Idle,
            checkpoints: Vec::new(),
            bytes: Vec::new(),
            read_points: Vec::new(),
            read_spans: Vec::new(),
            dep_edges: Vec::new(),
            deps_monotonic: true,
            charged_bytes: 0,
            ewma_bytes_slab: 0,
            ewma_checkpoints_len: 0,
            ewma_read_points_len: 0,
            ewma_read_spans_len: 0,
            ewma_dep_edges_len: 0,
            alloc_events: 0,
        }
    }
}

impl RepairTracker<'static> {
    /// Creates an owned `'static` [`RepairTracker`] bound to a shared `Arc<HierarchicalBudget>`.
    #[must_use]
    pub fn new_shared(budget: Arc<HierarchicalBudget>) -> Self {
        Self::with_budget_ref(BudgetRef::Shared(budget))
    }
}

impl RepairTracker<'_> {
    /// Starts tracking a new transaction at snapshot `snap_ts` with a finite caller-supplied
    /// repair time budget `deadline_budget_ns` (derived from transaction/statement timeout; `0`
    /// disables partial repair, while `u64::MAX` is refused as non-finite).
    pub fn begin_txn(
        &mut self,
        credit: &mut CreditLease<'_>,
        snap_ts: u64,
        deadline_budget_ns: u64,
    ) -> Result<()> {
        if deadline_budget_ns == u64::MAX {
            return Err(LimboError::InvalidArgument(
                "mv3c_repair: deadline_budget_ns must be finite (< u64::MAX)".into(),
            ));
        }
        if self.phase != TxnPhase::Idle {
            self.reset(credit);
        }
        self.txn_generation = self.txn_generation.wrapping_add(1);
        self.state_epoch = self.state_epoch.wrapping_add(1);
        self.phase = TxnPhase::Active {
            effective_snap_ts: snap_ts,
            deadline_budget_ns,
            elapsed_repair_ns: 0,
            externalized_outputs: 0,
            repair_attempts: 0,
        };
        Ok(())
    }

    /// Clears per-transaction logical lengths in O(1) while retaining warm buffer capacity.
    ///
    /// Updates RFC 6298 §2.3 EWMA (`α = 1/8`) and smoothly contracts idle capacity down to `2×`
    /// EWMA only when excess sits past `4×` EWMA (CLRS §17.4).
    pub fn reset(&mut self, credit: &mut CreditLease<'_>) {
        let was_active = self.phase != TxnPhase::Idle;
        if was_active {
            let used_bytes = u64::try_from(self.bytes.len()).unwrap_or(u64::MAX);
            let used_cp = u64::try_from(self.checkpoints.len()).unwrap_or(u64::MAX);
            let used_rp = u64::try_from(self.read_points.len()).unwrap_or(u64::MAX);
            let used_rs = u64::try_from(self.read_spans.len()).unwrap_or(u64::MAX);
            let used_dep = u64::try_from(self.dep_edges.len()).unwrap_or(u64::MAX);

            let footprint = used_bytes
                .saturating_add(used_cp.saturating_mul(elem_bytes::<StmtCheckpoint>()))
                .saturating_add(used_rp.saturating_mul(elem_bytes::<StmtReadEntry>()))
                .saturating_add(used_rs.saturating_mul(elem_bytes::<StmtReadSpan>()))
                .saturating_add(used_dep.saturating_mul(elem_bytes::<StmtDepEdge>()));

            update_ewma(&mut self.ewma_bytes_slab, used_bytes);
            update_ewma(&mut self.ewma_checkpoints_len, used_cp);
            update_ewma(&mut self.ewma_read_points_len, used_rp);
            update_ewma(&mut self.ewma_read_spans_len, used_rs);
            update_ewma(&mut self.ewma_dep_edges_len, used_dep);
            credit.record_txn_footprint(footprint);
        }

        self.checkpoints.clear();
        self.bytes.clear();
        self.read_points.clear();
        self.read_spans.clear();
        self.dep_edges.clear();
        self.deps_monotonic = true;
        self.txn_generation = self.txn_generation.wrapping_add(1);
        self.state_epoch = self.state_epoch.wrapping_add(1);
        self.phase = TxnPhase::Idle;

        if was_active {
            self.maybe_contract_all(credit);
        }
    }

    /// Explicitly deallocates every internal buffer and returns 100% of charged bytes to `credit`.
    pub fn release_memory(&mut self, credit: &mut CreditLease<'_>) {
        self.checkpoints = Vec::new();
        self.bytes = Vec::new();
        self.read_points = Vec::new();
        self.read_spans = Vec::new();
        self.dep_edges = Vec::new();
        self.deps_monotonic = true;
        self.txn_generation = self.txn_generation.wrapping_add(1);
        self.state_epoch = self.state_epoch.wrapping_add(1);
        self.phase = TxnPhase::Idle;

        let returned = self.charged_bytes;
        self.charged_bytes = 0;
        if returned > 0 {
            self.alloc_events = self.alloc_events.saturating_add(1);
            credit.release(returned);
        }
    }

    /// Captures a [`StmtCheckpoint`] at the start of the next statement and returns its 0-based
    /// `stmt_idx`.
    ///
    /// Charges any buffer growth to `credit` before mutating state; returns
    /// [`LimboError::MemoryBudget`] with zero partial mutation on refusal.
    pub fn begin_stmt(
        &mut self,
        credit: &mut CreditLease<'_>,
        arena: &TxnArena<'_>,
        outputs_len: u32,
    ) -> Result<u16> {
        let TxnPhase::Active {
            externalized_outputs,
            ..
        } = self.phase
        else {
            return Err(LimboError::TxError(
                "mv3c_repair: begin_txn must be called before begin_stmt".into(),
            ));
        };

        let stmt_idx = u16::try_from(self.checkpoints.len()).map_err(|_| LimboError::TooBig)?;
        let read_points_start =
            u32::try_from(self.read_points.len()).map_err(|_| LimboError::TooBig)?;
        let read_spans_start =
            u32::try_from(self.read_spans.len()).map_err(|_| LimboError::TooBig)?;
        let dep_mask_offset =
            u32::try_from(self.dep_edges.len()).map_err(|_| LimboError::TooBig)?;
        let new_cp_len = self
            .checkpoints
            .len()
            .checked_add(1)
            .ok_or(LimboError::TooBig)?;

        reserve_single_vec(
            &mut self.checkpoints,
            new_cp_len,
            credit,
            &mut self.charged_bytes,
            &mut self.alloc_events,
        )?;

        self.checkpoints.push(StmtCheckpoint {
            stmt_idx,
            mark: arena.mark(),
            read_points_start,
            read_spans_start,
            outputs_len,
            externalized_outputs,
            dep_mask_offset,
        });
        self.state_epoch = self.state_epoch.wrapping_add(1);
        Ok(stmt_idx)
    }

    /// Records a point read `(tree, key)` attributed to the currently active statement.
    pub fn record_read_point(
        &mut self,
        credit: &mut CreditLease<'_>,
        tree: u64,
        key: &[u8],
    ) -> Result<()> {
        let Some(stmt_idx) = self.current_stmt_idx() else {
            return Err(LimboError::TxError(
                "mv3c_repair: no active statement checkpoint for record_read_point".into(),
            ));
        };
        let new_bytes_len = checked_slab_end(self.bytes.len(), key.len(), 0)?;
        let new_rp_len = self
            .read_points
            .len()
            .checked_add(1)
            .ok_or(LimboError::TooBig)?;

        reserve_pair_buffers(
            &mut self.bytes,
            &mut self.read_points,
            new_bytes_len,
            new_rp_len,
            credit,
            &mut self.charged_bytes,
            &mut self.alloc_events,
        )?;

        let off = u32::try_from(self.bytes.len()).map_err(|_| LimboError::TooBig)?;
        let len = u32::try_from(key.len()).map_err(|_| LimboError::TooBig)?;
        self.bytes.extend_from_slice(key);
        self.read_points.push(StmtReadEntry {
            tree,
            off,
            len,
            stmt_idx,
        });
        self.state_epoch = self.state_epoch.wrapping_add(1);
        Ok(())
    }

    /// Records a range/predicate read `(tree, start..end)` attributed to the currently active
    /// statement.
    pub fn record_read_span(
        &mut self,
        credit: &mut CreditLease<'_>,
        tree: u64,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
    ) -> Result<()> {
        let Some(stmt_idx) = self.current_stmt_idx() else {
            return Err(LimboError::TxError(
                "mv3c_repair: no active statement checkpoint for record_read_span".into(),
            ));
        };
        let start_len = bound_bytes(start).map_or(0, <[u8]>::len);
        let end_len = bound_bytes(end).map_or(0, <[u8]>::len);
        let new_bytes_len = checked_slab_end(self.bytes.len(), start_len, end_len)?;
        let new_rs_len = self
            .read_spans
            .len()
            .checked_add(1)
            .ok_or(LimboError::TooBig)?;

        reserve_pair_buffers(
            &mut self.bytes,
            &mut self.read_spans,
            new_bytes_len,
            new_rs_len,
            credit,
            &mut self.charged_bytes,
            &mut self.alloc_events,
        )?;

        let start_bound = self.append_span_bound(start)?;
        let end_bound = self.append_span_bound(end)?;
        self.read_spans.push(StmtReadSpan {
            tree,
            start: start_bound,
            end: end_bound,
            stmt_idx,
        });
        self.state_epoch = self.state_epoch.wrapping_add(1);
        Ok(())
    }

    /// Records a directed cross-statement dataflow dependency `(producer -> consumer)` indicating
    /// `consumer` consumed a value, temp row, or variable produced by earlier statement `producer`.
    ///
    /// Enforces `producer < consumer < checkpoints.len()` at the boundary so dependency graphs are
    /// acyclic by construction (`check-your-boundaries`).
    pub fn record_dependency(
        &mut self,
        credit: &mut CreditLease<'_>,
        producer: u16,
        consumer: u16,
    ) -> Result<()> {
        if self.phase == TxnPhase::Idle {
            return Err(LimboError::TxError(
                "mv3c_repair: begin_txn must be called before record_dependency".into(),
            ));
        }
        let num_stmts = self.checkpoints.len();
        if producer >= consumer || usize::from(consumer) >= num_stmts {
            return Err(LimboError::InvalidArgument(format!(
                "mv3c_repair: invalid dataflow edge ({producer} -> {consumer}) for {num_stmts} statements"
            )));
        }
        let new_dep_len = self
            .dep_edges
            .len()
            .checked_add(1)
            .ok_or(LimboError::TooBig)?;
        reserve_single_vec(
            &mut self.dep_edges,
            new_dep_len,
            credit,
            &mut self.charged_bytes,
            &mut self.alloc_events,
        )?;

        if usize::from(consumer).checked_add(1) != Some(num_stmts) {
            self.deps_monotonic = false;
        }
        self.dep_edges.push(StmtDepEdge { producer, consumer });
        self.state_epoch = self.state_epoch.wrapping_add(1);
        Ok(())
    }

    /// Marks `count` client output rows as already flushed/externalized to the client socket.
    ///
    /// Once `externalized_outputs > 0`, partial repair is strictly disabled for the remainder of
    /// the transaction (`AbortReason::ExternalizedOutput`).
    pub fn mark_outputs_externalized(&mut self, count: u32) -> Result<()> {
        let TxnPhase::Active {
            externalized_outputs,
            ..
        } = &mut self.phase
        else {
            return Err(LimboError::TxError(
                "mv3c_repair: begin_txn must be called before mark_outputs_externalized".into(),
            ));
        };
        if count > 0 {
            *externalized_outputs = externalized_outputs.saturating_add(count);
            self.state_epoch = self.state_epoch.wrapping_add(1);
        }
        Ok(())
    }

    /// Finds the earliest invalidated statement index matching `witness` after iterative
    /// cross-statement dataflow dependency closure (`0` heap allocations, `0` recursion).
    #[must_use]
    pub fn earliest_conflicting_stmt(
        &self,
        arena: Option<&TxnArena<'_>>,
        witness: &ConflictWitness<'_>,
    ) -> Option<u16> {
        let direct = self.earliest_direct_conflict(arena, witness)?;
        Some(self.pull_back_dependencies(direct))
    }

    /// Validates all tracked point reads, range reads, and buffered writes in `arena` against
    /// `window` over `(effective_snap_ts, head_ts]`, returning a zero-allocation conflict witness
    /// on the first conflict (or `None` when clean to commit).
    #[must_use]
    pub fn validate_against<'s, W: SnapshotConflictCheck>(
        &'s self,
        arena: &'s TxnArena<'_>,
        window: &W,
        head_ts: u64,
    ) -> Option<ConflictWitness<'s>> {
        let TxnPhase::Active {
            effective_snap_ts, ..
        } = self.phase
        else {
            return None;
        };
        if head_ts < effective_snap_ts {
            return Some(ConflictWitness::all_trees());
        }
        if head_ts == effective_snap_ts {
            return None;
        }
        for rp in &self.read_points {
            let Some(key) = self.resolve_read_point(*rp) else {
                return Some(ConflictWitness::all_trees());
            };
            if window.point_modified_after(rp.tree, key, effective_snap_ts, head_ts) {
                return Some(ConflictWitness::point(rp.tree, key));
            }
        }
        for rs in &self.read_spans {
            let (Some(start), Some(end)) = (
                self.resolve_span_bound(rs.start),
                self.resolve_span_bound(rs.end),
            ) else {
                return Some(ConflictWitness::all_trees());
            };
            if window.span_modified_after(rs.tree, start, end, effective_snap_ts, head_ts) {
                return Some(ConflictWitness::range(rs.tree, start, end));
            }
        }
        for w in arena.writes() {
            let Some(key) = arena.write_key(w) else {
                return Some(ConflictWitness::all_trees());
            };
            if window.point_modified_after(w.tree(), key, effective_snap_ts, head_ts) {
                return Some(ConflictWitness::point(w.tree(), key));
            }
        }
        None
    }

    /// Computes a strictly serializable [`RepairPlan`] for `witness` when advancing to snapshot
    /// `snap_new` at cumulative elapsed time `elapsed_ns` (`0` heap allocations, `0` recursion).
    ///
    /// Enforces in order:
    /// 1. Active checkpoint presence (`NoCheckpoints`).
    /// 2. Externalized output guard (`ExternalizedOutput`).
    /// 3. Monotonic snapshot advancement (`NonMonotonicSnapshot`).
    /// 4. Direct witness attribution (`UnattributedConflict` fail-closed).
    /// 5. Prefix snapshot-validity pullback over `(effective_snap_ts, snap_new]` across point
    ///    reads, range reads, and buffered writes (`0..c0 -> c1`).
    /// 6. Iterative cross-statement dependency fixed-point pullback (`c1 -> c2`).
    /// 7. Non-empty prefix guard (`c2 == 0 -> ConflictAtFirstStmt`).
    /// 8. Caller-supplied deadline budget guard (`BudgetExhausted`).
    #[must_use]
    pub fn plan_repair<W: SnapshotConflictCheck>(
        &self,
        arena: &TxnArena<'_>,
        witness: &ConflictWitness<'_>,
        window: &W,
        snap_new: u64,
        elapsed_ns: u64,
    ) -> RepairPlan {
        let TxnPhase::Active {
            effective_snap_ts,
            deadline_budget_ns,
            elapsed_repair_ns,
            externalized_outputs,
            repair_attempts,
        } = self.phase
        else {
            return RepairPlan::FullAbort {
                reason: AbortReason::NoCheckpoints,
            };
        };

        if self.checkpoints.is_empty() {
            return RepairPlan::FullAbort {
                reason: AbortReason::NoCheckpoints,
            };
        }
        if externalized_outputs > 0 {
            return RepairPlan::FullAbort {
                reason: AbortReason::ExternalizedOutput,
            };
        }
        if snap_new < effective_snap_ts {
            return RepairPlan::FullAbort {
                reason: AbortReason::NonMonotonicSnapshot,
            };
        }

        let Some(c0) = self.earliest_direct_conflict(Some(arena), witness) else {
            return RepairPlan::FullAbort {
                reason: AbortReason::UnattributedConflict,
            };
        };

        let c1 = if c0 > 0 && snap_new > effective_snap_ts {
            self.pull_back_snapshot_prefix(arena, window, c0, effective_snap_ts, snap_new)
        } else {
            c0
        };

        let c2 = self.pull_back_dependencies(c1);
        if c2 == 0 {
            return RepairPlan::FullAbort {
                reason: AbortReason::ConflictAtFirstStmt,
            };
        }

        if elapsed_ns >= deadline_budget_ns
            || elapsed_ns < elapsed_repair_ns
            || (repair_attempts > 0 && elapsed_ns <= elapsed_repair_ns)
            || repair_attempts == u32::MAX
        {
            return RepairPlan::FullAbort {
                reason: AbortReason::BudgetExhausted,
            };
        }

        let Some(cp) = self.checkpoints.get(usize::from(c2)) else {
            return RepairPlan::FullAbort {
                reason: AbortReason::NoCheckpoints,
            };
        };

        RepairPlan::PartialRollback(PartialRollbackPlan {
            tracker_id: self.tracker_id,
            txn_generation: self.txn_generation,
            state_epoch: self.state_epoch,
            checked_from_ts: effective_snap_ts,
            checked_to_ts: snap_new,
            planned_elapsed_ns: elapsed_ns,
            rollback_mark: cp.mark,
            truncate_outputs_to: cp.outputs_len,
            from_stmt: c2,
        })
    }

    /// Applies a sealed [`PartialRollbackPlan`] in-place to `arena` and `self` with `0` heap
    /// allocations, advancing `effective_snap_ts` strictly to `plan.checked_to_ts()`.
    ///
    /// Rejects plans from another tracker, a prior transaction, a stale tracker state, or a
    /// mismatched snapshot window, and rolls back `arena` before mutating tracker state so any
    /// error leaves `self` untouched.
    pub fn apply_repair(
        &mut self,
        arena: &mut TxnArena<'_>,
        plan: &PartialRollbackPlan,
        elapsed_ns: u64,
    ) -> Result<()> {
        let TxnPhase::Active {
            effective_snap_ts,
            deadline_budget_ns,
            externalized_outputs,
            repair_attempts,
            ..
        } = self.phase
        else {
            return Err(LimboError::TxError(
                "mv3c_repair: no active transaction for apply_repair".into(),
            ));
        };

        if plan.tracker_id != self.tracker_id {
            return Err(LimboError::TxError(
                "mv3c_repair: repair plan belongs to a different RepairTracker".into(),
            ));
        }
        if plan.txn_generation != self.txn_generation {
            return Err(LimboError::TxError(
                "mv3c_repair: repair plan belongs to a previous transaction".into(),
            ));
        }
        if externalized_outputs > 0 {
            return Err(LimboError::TxError(
                "mv3c_repair: cannot partially roll back past externalized outputs".into(),
            ));
        }
        if plan.checked_from_ts != effective_snap_ts {
            return Err(LimboError::TxError(
                "mv3c_repair: repair plan snapshot window does not match active effective snapshot"
                    .into(),
            ));
        }
        if plan.state_epoch != self.state_epoch {
            return Err(LimboError::TxError(
                "mv3c_repair: repair plan is stale for the current tracker state".into(),
            ));
        }
        if elapsed_ns < plan.planned_elapsed_ns {
            return Err(LimboError::InvalidArgument(
                "mv3c_repair: elapsed_ns must be monotonically non-decreasing".into(),
            ));
        }
        if elapsed_ns >= deadline_budget_ns {
            return Err(LimboError::TxError(
                "mv3c_repair: repair deadline budget exhausted".into(),
            ));
        }
        let next_attempts = repair_attempts
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;

        let from_idx = usize::from(plan.from_stmt);
        let Some(cp) = self.checkpoints.get(from_idx).copied() else {
            return Err(LimboError::TxError(
                "mv3c_repair: partial rollback target statement out of range".into(),
            ));
        };

        let rp_start = usize::try_from(cp.read_points_start).map_err(|_| LimboError::TooBig)?;
        let rs_start = usize::try_from(cp.read_spans_start).map_err(|_| LimboError::TooBig)?;
        let dep_off = usize::try_from(cp.dep_mask_offset).map_err(|_| LimboError::TooBig)?;
        if rp_start > self.read_points.len()
            || rs_start > self.read_spans.len()
            || (self.deps_monotonic && dep_off > self.dep_edges.len())
        {
            return Err(LimboError::InternalError(
                "mv3c_repair: checkpoint offset exceeds active tracker buffer length".into(),
            ));
        }
        let bytes_len = self.bytes_len_before(rp_start, rs_start);

        // Mutate arena first so a foreign/stale SavepointMark leaves tracker state untouched.
        arena.rollback_to(plan.rollback_mark)?;

        self.read_points.truncate(rp_start);
        self.read_spans.truncate(rs_start);
        self.bytes.truncate(bytes_len);
        if self.deps_monotonic {
            self.dep_edges.truncate(dep_off);
        } else {
            self.dep_edges.retain(|edge| edge.consumer < plan.from_stmt);
            if self.dep_edges.is_empty() {
                self.deps_monotonic = true;
            }
        }
        self.checkpoints.truncate(from_idx);
        self.state_epoch = self.state_epoch.wrapping_add(1);
        self.phase = TxnPhase::Active {
            effective_snap_ts: plan.checked_to_ts,
            deadline_budget_ns,
            elapsed_repair_ns: elapsed_ns,
            externalized_outputs,
            repair_attempts: next_attempts,
        };
        Ok(())
    }

    /// Returns `true` when a transaction is actively tracked.
    #[inline]
    #[must_use]
    pub const fn is_active(&self) -> bool {
        matches!(self.phase, TxnPhase::Active { .. })
    }

    /// Returns the verified effective snapshot timestamp for the active transaction, if any.
    #[inline]
    #[must_use]
    pub const fn effective_snap_ts(&self) -> Option<u64> {
        match self.phase {
            TxnPhase::Idle => None,
            TxnPhase::Active {
                effective_snap_ts, ..
            } => Some(effective_snap_ts),
        }
    }

    /// Returns the caller-supplied deadline repair budget in nanoseconds for the active txn.
    #[inline]
    #[must_use]
    pub const fn deadline_budget_ns(&self) -> Option<u64> {
        match self.phase {
            TxnPhase::Idle => None,
            TxnPhase::Active {
                deadline_budget_ns, ..
            } => Some(deadline_budget_ns),
        }
    }

    /// Returns accumulated elapsed repair nanoseconds in the active transaction (`0` when idle).
    #[inline]
    #[must_use]
    pub const fn elapsed_repair_ns(&self) -> u64 {
        match self.phase {
            TxnPhase::Idle => 0,
            TxnPhase::Active {
                elapsed_repair_ns, ..
            } => elapsed_repair_ns,
        }
    }

    /// Returns count of externalized client outputs recorded in the active transaction.
    #[inline]
    #[must_use]
    pub const fn externalized_outputs(&self) -> u32 {
        match self.phase {
            TxnPhase::Idle => 0,
            TxnPhase::Active {
                externalized_outputs,
                ..
            } => externalized_outputs,
        }
    }

    /// Returns number of partial rollbacks applied during the active transaction.
    #[inline]
    #[must_use]
    pub const fn repair_attempts(&self) -> u32 {
        match self.phase {
            TxnPhase::Idle => 0,
            TxnPhase::Active {
                repair_attempts, ..
            } => repair_attempts,
        }
    }

    /// Flat slice of active statement checkpoints.
    #[inline]
    #[must_use]
    pub fn checkpoints(&self) -> &[StmtCheckpoint] {
        &self.checkpoints
    }

    /// Flat slice of tracked per-statement point reads.
    #[inline]
    #[must_use]
    pub fn read_points(&self) -> &[StmtReadEntry] {
        &self.read_points
    }

    /// Flat slice of tracked per-statement range reads.
    #[inline]
    #[must_use]
    pub fn read_spans(&self) -> &[StmtReadSpan] {
        &self.read_spans
    }

    /// Flat slice of tracked cross-statement dataflow dependency edges.
    #[inline]
    #[must_use]
    pub fn dep_edges(&self) -> &[StmtDepEdge] {
        &self.dep_edges
    }

    /// Borrows the key slice referenced by `entry` from the contiguous byte slab.
    #[inline]
    #[must_use]
    pub fn resolve_read_point(&self, entry: StmtReadEntry) -> Option<&[u8]> {
        slice_range(&self.bytes, entry.off, entry.len)
    }

    /// Borrows the bound bytes referenced by `bound` from the contiguous byte slab.
    #[inline]
    #[must_use]
    pub fn resolve_span_bound(&self, bound: SpanBound) -> Option<Bound<&[u8]>> {
        match bound {
            SpanBound::Unbounded => Some(Bound::Unbounded),
            SpanBound::Included { off, len } => {
                slice_range(&self.bytes, off, len).map(Bound::Included)
            }
            SpanBound::Excluded { off, len } => {
                slice_range(&self.bytes, off, len).map(Bound::Excluded)
            }
        }
    }

    /// Exact capacity bytes currently charged to the parent [`HierarchicalBudget`].
    #[inline]
    #[must_use]
    pub const fn charged_bytes(&self) -> u64 {
        self.charged_bytes
    }

    /// Exact sum of allocated heap capacity bytes across all internal buffers.
    #[must_use]
    pub fn capacity_bytes(&self) -> u64 {
        vec_cap_bytes(&self.checkpoints)
            .saturating_add(vec_cap_bytes(&self.bytes))
            .saturating_add(vec_cap_bytes(&self.read_points))
            .saturating_add(vec_cap_bytes(&self.read_spans))
            .saturating_add(vec_cap_bytes(&self.dep_edges))
    }

    /// Monotonic count of heap growth or contraction events performed by this tracker.
    #[inline]
    #[must_use]
    pub const fn alloc_events(&self) -> u64 {
        self.alloc_events
    }

    #[inline]
    fn current_stmt_idx(&self) -> Option<u16> {
        if self.phase == TxnPhase::Idle {
            return None;
        }
        self.checkpoints.last().map(|cp| cp.stmt_idx)
    }

    fn earliest_direct_conflict(
        &self,
        arena: Option<&TxnArena<'_>>,
        witness: &ConflictWitness<'_>,
    ) -> Option<u16> {
        let mut earliest: Option<u16> = None;

        for rp in &self.read_points {
            if earliest.is_some_and(|e| rp.stmt_idx >= e) {
                break;
            }
            if self.read_point_matches_witness(*rp, witness) {
                earliest = Some(rp.stmt_idx);
                break;
            }
        }

        for rs in &self.read_spans {
            if earliest.is_some_and(|e| rs.stmt_idx >= e) {
                break;
            }
            if self.read_span_matches_witness(*rs, witness) {
                earliest = Some(rs.stmt_idx);
                break;
            }
        }

        if let Some(a) = arena {
            let all_writes = a.writes();
            let cp_count = self.checkpoints.len();
            for i in 0..cp_count {
                let Some(cp) = self.checkpoints.get(i) else {
                    break;
                };
                if earliest.is_some_and(|e| cp.stmt_idx >= e) {
                    break;
                }
                let w_start = cp.mark.writes_len();
                let w_end = i
                    .checked_add(1)
                    .and_then(|next| self.checkpoints.get(next))
                    .map_or(all_writes.len(), |next_cp| next_cp.mark.writes_len());
                let Some(stmt_writes) = all_writes.get(w_start..w_end) else {
                    // Fail closed if arena writes diverged from checkpoint marks.
                    earliest = Some(cp.stmt_idx);
                    break;
                };
                for w in stmt_writes {
                    if write_matches_witness(a, w, witness) {
                        earliest = Some(cp.stmt_idx);
                        break;
                    }
                }
            }
        }

        earliest
    }

    fn read_point_matches_witness(&self, rp: StmtReadEntry, witness: &ConflictWitness<'_>) -> bool {
        match witness.key {
            KeyRangeOrPoint::AllTrees => true,
            KeyRangeOrPoint::WholeTree => rp.tree == witness.tree,
            KeyRangeOrPoint::Point(k) => {
                rp.tree == witness.tree && self.resolve_read_point(rp).is_none_or(|rk| rk == k)
            }
            KeyRangeOrPoint::Range { start, end } => {
                rp.tree == witness.tree
                    && self
                        .resolve_read_point(rp)
                        .is_none_or(|rk| key_in_bounds(rk, start, end))
            }
        }
    }

    fn read_span_matches_witness(&self, rs: StmtReadSpan, witness: &ConflictWitness<'_>) -> bool {
        let (Some(rs_start), Some(rs_end)) = (
            self.resolve_span_bound(rs.start),
            self.resolve_span_bound(rs.end),
        ) else {
            return true;
        };
        match witness.key {
            KeyRangeOrPoint::AllTrees => !span_is_empty(rs_start, rs_end),
            KeyRangeOrPoint::WholeTree => {
                rs.tree == witness.tree && !span_is_empty(rs_start, rs_end)
            }
            KeyRangeOrPoint::Point(k) => {
                rs.tree == witness.tree && key_in_bounds(k, rs_start, rs_end)
            }
            KeyRangeOrPoint::Range { start, end } => {
                rs.tree == witness.tree && spans_overlap(rs_start, rs_end, start, end)
            }
        }
    }

    /// Scans surviving prefix `0..limit_stmt` against `window` in `(snap_old, snap_new]` to ensure
    /// no prefix point read, range read, or write was invalidated by advancing the snapshot.
    fn pull_back_snapshot_prefix<W: SnapshotConflictCheck>(
        &self,
        arena: &TxnArena<'_>,
        window: &W,
        limit_stmt: u16,
        snap_old: u64,
        snap_new: u64,
    ) -> u16 {
        let mut target = limit_stmt;

        for rp in &self.read_points {
            if rp.stmt_idx >= target {
                break;
            }
            let modified = match self.resolve_read_point(*rp) {
                Some(key) => window.point_modified_after(rp.tree, key, snap_old, snap_new),
                None => true,
            };
            if modified {
                target = rp.stmt_idx;
                break;
            }
        }
        if target == 0 {
            return 0;
        }

        for rs in &self.read_spans {
            if rs.stmt_idx >= target {
                break;
            }
            let modified = match (
                self.resolve_span_bound(rs.start),
                self.resolve_span_bound(rs.end),
            ) {
                (Some(start), Some(end)) => {
                    window.span_modified_after(rs.tree, start, end, snap_old, snap_new)
                }
                _ => true,
            };
            if modified {
                target = rs.stmt_idx;
                break;
            }
        }
        if target == 0 {
            return 0;
        }

        let all_writes = arena.writes();
        let prefix_count = usize::from(target).min(self.checkpoints.len());
        for i in 0..prefix_count {
            let Some(cp) = self.checkpoints.get(i) else {
                break;
            };
            if cp.stmt_idx >= target {
                break;
            }
            let w_start = cp.mark.writes_len();
            let w_end = i
                .checked_add(1)
                .and_then(|next| self.checkpoints.get(next))
                .map_or(all_writes.len(), |next_cp| next_cp.mark.writes_len());
            let Some(stmt_writes) = all_writes.get(w_start..w_end) else {
                return cp.stmt_idx;
            };
            for w in stmt_writes {
                let modified = match arena.write_key(w) {
                    Some(key) => window.point_modified_after(w.tree(), key, snap_old, snap_new),
                    None => true,
                };
                if modified {
                    return cp.stmt_idx;
                }
            }
        }

        target
    }

    /// Computes the exact fixed-point suffix rollback boundary over `dep_edges` iteratively
    /// (`0` recursion, `0` allocations): returns the largest `t <= initial` such that no
    /// statement in `t..N` depends on any producer in `0..t`.
    fn pull_back_dependencies(&self, initial: u16) -> u16 {
        let mut target = initial;
        if self.dep_edges.is_empty() || target == 0 {
            return target;
        }
        let max_passes = self.checkpoints.len();
        for _ in 0..max_passes {
            let mut lowered = false;
            for edge in &self.dep_edges {
                if edge.consumer >= target && edge.producer < target {
                    target = edge.producer;
                    lowered = true;
                }
            }
            if !lowered || target == 0 {
                break;
            }
        }
        target
    }

    fn bytes_len_before(&self, rp_start: usize, rs_start: usize) -> usize {
        let rp_end = rp_start
            .checked_sub(1)
            .and_then(|i| self.read_points.get(i))
            .and_then(|entry| {
                let off = usize::try_from(entry.off).ok()?;
                let len = usize::try_from(entry.len).ok()?;
                off.checked_add(len)
            })
            .unwrap_or(0);

        let mut rs_end = 0usize;
        let mut idx = rs_start;
        while let Some(prev) = idx.checked_sub(1) {
            idx = prev;
            let Some(span) = self.read_spans.get(prev) else {
                break;
            };
            let s_end = span_bound_end(span.start);
            let e_end = span_bound_end(span.end);
            let combined = s_end.max(e_end);
            if combined > 0
                || !matches!(
                    (span.start, span.end),
                    (SpanBound::Unbounded, SpanBound::Unbounded)
                )
            {
                rs_end = combined;
                break;
            }
        }
        rp_end.max(rs_end).min(self.bytes.len())
    }

    fn append_span_bound(&mut self, bound: Bound<&[u8]>) -> Result<SpanBound> {
        match bound {
            Bound::Unbounded => Ok(SpanBound::Unbounded),
            Bound::Included(bytes) => {
                let off = u32::try_from(self.bytes.len()).map_err(|_| LimboError::TooBig)?;
                let len = u32::try_from(bytes.len()).map_err(|_| LimboError::TooBig)?;
                self.bytes.extend_from_slice(bytes);
                Ok(SpanBound::Included { off, len })
            }
            Bound::Excluded(bytes) => {
                let off = u32::try_from(self.bytes.len()).map_err(|_| LimboError::TooBig)?;
                let len = u32::try_from(bytes.len()).map_err(|_| LimboError::TooBig)?;
                self.bytes.extend_from_slice(bytes);
                Ok(SpanBound::Excluded { off, len })
            }
        }
    }

    fn maybe_contract_all(&mut self, credit: &mut CreditLease<'_>) {
        let mut freed_total = 0u64;
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.bytes,
            self.ewma_bytes_slab,
            &mut self.alloc_events,
        ));
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.checkpoints,
            self.ewma_checkpoints_len,
            &mut self.alloc_events,
        ));
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.read_points,
            self.ewma_read_points_len,
            &mut self.alloc_events,
        ));
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.read_spans,
            self.ewma_read_spans_len,
            &mut self.alloc_events,
        ));
        freed_total = freed_total.saturating_add(contract_vec(
            &mut self.dep_edges,
            self.ewma_dep_edges_len,
            &mut self.alloc_events,
        ));

        if freed_total > 0 {
            self.charged_bytes = self.charged_bytes.saturating_sub(freed_total);
            credit.release(freed_total);
        }
    }
}

impl Drop for RepairTracker<'_> {
    fn drop(&mut self) {
        let bytes = self.charged_bytes;
        self.charged_bytes = 0;
        if bytes > 0 {
            self.checkpoints = Vec::new();
            self.bytes = Vec::new();
            self.read_points = Vec::new();
            self.read_spans = Vec::new();
            self.dep_edges = Vec::new();
            self.budget.as_ref().give(bytes);
        }
    }
}

fn write_matches_witness(
    arena: &TxnArena<'_>,
    w: &BufferedWrite,
    witness: &ConflictWitness<'_>,
) -> bool {
    match witness.key {
        KeyRangeOrPoint::AllTrees => true,
        KeyRangeOrPoint::WholeTree => w.tree() == witness.tree,
        KeyRangeOrPoint::Point(k) => {
            w.tree() == witness.tree && arena.write_key(w).is_none_or(|wk| wk == k)
        }
        KeyRangeOrPoint::Range { start, end } => {
            w.tree() == witness.tree
                && arena
                    .write_key(w)
                    .is_none_or(|wk| key_in_bounds(wk, start, end))
        }
    }
}

#[inline]
fn span_bound_end(bound: SpanBound) -> usize {
    match bound {
        SpanBound::Unbounded => 0,
        SpanBound::Included { off, len } | SpanBound::Excluded { off, len } => usize::try_from(off)
            .ok()
            .and_then(|o| usize::try_from(len).ok().and_then(|l| o.checked_add(l)))
            .unwrap_or(0),
    }
}

#[inline]
fn slice_range(bytes: &[u8], off: u32, len: u32) -> Option<&[u8]> {
    let start = usize::try_from(off).ok()?;
    let width = usize::try_from(len).ok()?;
    let end = start.checked_add(width)?;
    bytes.get(start..end)
}

#[inline]
fn bound_bytes(bound: Bound<&[u8]>) -> Option<&[u8]> {
    match bound {
        Bound::Unbounded => None,
        Bound::Included(b) | Bound::Excluded(b) => Some(b),
    }
}

fn checked_slab_end(cur_len: usize, first: usize, second: usize) -> Result<usize> {
    let end = cur_len
        .checked_add(first)
        .and_then(|n| n.checked_add(second))
        .ok_or(LimboError::TooBig)?;
    let _ = u32::try_from(end).map_err(|_| LimboError::TooBig)?;
    Ok(end)
}

#[derive(Clone, Copy)]
enum ReserveGrant {
    Geometric,
    ExactFit,
}

fn reserve_with_exact_fallback(
    credit: &mut CreditLease<'_>,
    total_target: u64,
    total_min: u64,
) -> Result<ReserveGrant> {
    match credit.reserve(REPAIR_BUDGET_TAG, total_target) {
        Ok(()) => Ok(ReserveGrant::Geometric),
        Err(LimboError::MemoryBudget(_)) if total_target > total_min => {
            credit.reserve(REPAIR_BUDGET_TAG, total_min)?;
            Ok(ReserveGrant::ExactFit)
        }
        Err(err) => Err(err),
    }
}

fn reserve_single_vec<T>(
    vec: &mut Vec<T>,
    needed: usize,
    credit: &mut CreditLease<'_>,
    charged_bytes: &mut u64,
    alloc_events: &mut u64,
) -> Result<()> {
    let cur_cap = vec.capacity();
    if needed <= cur_cap {
        return Ok(());
    }
    let target_cap = geometric_target(cur_cap, needed);
    let min_delta = checked_growth_delta::<T>(cur_cap, needed)?;
    let target_delta = checked_growth_delta::<T>(cur_cap, target_cap)?;

    let (grant_cap, reserved) = match reserve_with_exact_fallback(credit, target_delta, min_delta)?
    {
        ReserveGrant::Geometric => (target_cap, target_delta),
        ReserveGrant::ExactFit => (needed, min_delta),
    };

    if let Err(err) = grow_vec_exact(vec, grant_cap, alloc_events) {
        restore_vec_cap(vec, cur_cap);
        let actual = vec_cap_bytes(vec).saturating_sub(cap_bytes_sat::<T>(cur_cap));
        let kept = actual.min(reserved);
        *charged_bytes = charged_bytes.saturating_add(kept);
        credit.release(reserved.saturating_sub(kept));
        return Err(err);
    }

    let actual_delta = vec_cap_bytes(vec).saturating_sub(cap_bytes_sat::<T>(cur_cap));
    if let Err(err) = finalize_reserved_delta(credit, charged_bytes, reserved, actual_delta) {
        restore_vec_cap(vec, cur_cap);
        let remaining = vec_cap_bytes(vec).saturating_sub(cap_bytes_sat::<T>(cur_cap));
        let kept = remaining.min(reserved);
        *charged_bytes = charged_bytes.saturating_add(kept);
        credit.release(reserved.saturating_sub(kept));
        return Err(err);
    }
    Ok(())
}

fn reserve_pair_buffers<T>(
    bytes: &mut Vec<u8>,
    secondary: &mut Vec<T>,
    bytes_needed: usize,
    sec_needed: usize,
    credit: &mut CreditLease<'_>,
    charged_bytes: &mut u64,
    alloc_events: &mut u64,
) -> Result<()> {
    let bytes_cur_cap = bytes.capacity();
    let sec_cur_cap = secondary.capacity();

    let bytes_min_cap = bytes_needed.max(bytes_cur_cap);
    let sec_min_cap = sec_needed.max(sec_cur_cap);
    let bytes_target_cap = geometric_target(bytes_cur_cap, bytes_needed);
    let sec_target_cap = geometric_target(sec_cur_cap, sec_needed);

    let total_min = checked_growth_delta::<u8>(bytes_cur_cap, bytes_min_cap)?
        .checked_add(checked_growth_delta::<T>(sec_cur_cap, sec_min_cap)?)
        .ok_or(LimboError::IntegerOverflow)?;
    if total_min == 0 {
        return Ok(());
    }
    let total_target = checked_growth_delta::<u8>(bytes_cur_cap, bytes_target_cap)?
        .checked_add(checked_growth_delta::<T>(sec_cur_cap, sec_target_cap)?)
        .ok_or(LimboError::IntegerOverflow)?;

    let (grant_bytes_cap, grant_sec_cap, reserved) =
        match reserve_with_exact_fallback(credit, total_target, total_min)? {
            ReserveGrant::Geometric => (bytes_target_cap, sec_target_cap, total_target),
            ReserveGrant::ExactFit => (bytes_min_cap, sec_min_cap, total_min),
        };

    if let Err(err) = grow_vec_exact(bytes, grant_bytes_cap, alloc_events) {
        rollback_pair_growth(
            bytes,
            secondary,
            bytes_cur_cap,
            sec_cur_cap,
            reserved,
            credit,
            charged_bytes,
        );
        return Err(err);
    }
    if let Err(err) = grow_vec_exact(secondary, grant_sec_cap, alloc_events) {
        rollback_pair_growth(
            bytes,
            secondary,
            bytes_cur_cap,
            sec_cur_cap,
            reserved,
            credit,
            charged_bytes,
        );
        return Err(err);
    }

    let actual_delta = vec_cap_bytes(bytes)
        .saturating_sub(cap_bytes_sat::<u8>(bytes_cur_cap))
        .saturating_add(vec_cap_bytes(secondary).saturating_sub(cap_bytes_sat::<T>(sec_cur_cap)));
    if let Err(err) = finalize_reserved_delta(credit, charged_bytes, reserved, actual_delta) {
        rollback_pair_growth(
            bytes,
            secondary,
            bytes_cur_cap,
            sec_cur_cap,
            reserved,
            credit,
            charged_bytes,
        );
        return Err(err);
    }
    Ok(())
}

fn finalize_reserved_delta(
    credit: &mut CreditLease<'_>,
    charged_bytes: &mut u64,
    reserved: u64,
    actual_delta: u64,
) -> Result<()> {
    if actual_delta <= reserved {
        *charged_bytes = charged_bytes.saturating_add(actual_delta);
        let excess = reserved.saturating_sub(actual_delta);
        if excess > 0 {
            credit.release(excess);
        }
        Ok(())
    } else {
        let extra = actual_delta.saturating_sub(reserved);
        credit.reserve(REPAIR_BUDGET_TAG, extra)?;
        *charged_bytes = charged_bytes.saturating_add(actual_delta);
        Ok(())
    }
}

fn restore_vec_cap<T>(vec: &mut Vec<T>, old_cap: usize) {
    if old_cap == 0 && vec.is_empty() {
        *vec = Vec::new();
    } else if vec.capacity() > old_cap {
        vec.shrink_to(old_cap);
    }
}

fn rollback_pair_growth<T>(
    bytes: &mut Vec<u8>,
    secondary: &mut Vec<T>,
    old_bytes_cap: usize,
    old_sec_cap: usize,
    reserved: u64,
    credit: &mut CreditLease<'_>,
    charged_bytes: &mut u64,
) {
    restore_vec_cap(bytes, old_bytes_cap);
    restore_vec_cap(secondary, old_sec_cap);
    let remaining = vec_cap_bytes(bytes)
        .saturating_sub(cap_bytes_sat::<u8>(old_bytes_cap))
        .saturating_add(vec_cap_bytes(secondary).saturating_sub(cap_bytes_sat::<T>(old_sec_cap)));
    let kept = remaining.min(reserved);
    *charged_bytes = charged_bytes.saturating_add(kept);
    credit.release(reserved.saturating_sub(kept));
}

fn geometric_target(cur_cap: usize, needed: usize) -> usize {
    if needed <= cur_cap {
        return cur_cap;
    }
    cur_cap
        .checked_mul(GROWTH_MULTIPLIER)
        .map_or(needed, |doubled| doubled.max(needed))
}

fn grow_vec_exact<T>(vec: &mut Vec<T>, target_cap: usize, alloc_events: &mut u64) -> Result<()> {
    if target_cap <= vec.capacity() {
        return Ok(());
    }
    let additional = target_cap.saturating_sub(vec.len());
    vec.try_reserve_exact(additional)
        .map_err(|_| LimboError::OutOfMemory)?;
    *alloc_events = alloc_events.saturating_add(1);
    Ok(())
}

#[inline]
fn elem_bytes<T>() -> u64 {
    u64::try_from(size_of::<T>()).unwrap_or(u64::MAX)
}

fn checked_array_bytes<T>(count: usize) -> Result<u64> {
    let count_u64 = u64::try_from(count).map_err(|_| LimboError::IntegerOverflow)?;
    count_u64
        .checked_mul(elem_bytes::<T>())
        .ok_or(LimboError::IntegerOverflow)
}

fn checked_growth_delta<T>(cur_cap: usize, new_cap: usize) -> Result<u64> {
    let delta_elems = new_cap.saturating_sub(cur_cap);
    checked_array_bytes::<T>(delta_elems)
}

#[inline]
fn cap_bytes_sat<T>(cap: usize) -> u64 {
    u64::try_from(cap)
        .unwrap_or(u64::MAX)
        .saturating_mul(elem_bytes::<T>())
}

#[inline]
fn vec_cap_bytes<T>(vec: &Vec<T>) -> u64 {
    cap_bytes_sat::<T>(vec.capacity())
}

/// RFC 6298 §2.3 EWMA (`α = 1/8`), seeding directly on first non-zero sample.
fn update_ewma(ewma: &mut u64, sample: u64) {
    if *ewma == 0 {
        *ewma = sample;
        return;
    }
    if sample > *ewma {
        let diff = sample.saturating_sub(*ewma);
        let step = diff
            .saturating_sub(1)
            .checked_div(EWMA_DENOMINATOR)
            .unwrap_or(0)
            .saturating_add(1);
        *ewma = ewma.saturating_add(step);
    } else if sample < *ewma {
        let diff = ewma.saturating_sub(sample);
        let step = diff
            .saturating_sub(1)
            .checked_div(EWMA_DENOMINATOR)
            .unwrap_or(0)
            .saturating_add(1);
        *ewma = ewma.saturating_sub(step);
    }
}

/// Contracts an empty `Vec<T>` down to `2× ewma_len` when `cap > 4× ewma_len` (CLRS §17.4).
fn contract_vec<T>(vec: &mut Vec<T>, ewma_len: u64, alloc_events: &mut u64) -> u64 {
    let cur_cap = vec.capacity();
    if cur_cap == 0 {
        return 0;
    }
    let cur_cap_u64 = u64::try_from(cur_cap).unwrap_or(u64::MAX);
    let high_water = ewma_len.saturating_mul(CONTRACTION_HIGH_WATER_MULTIPLIER);
    if cur_cap_u64 <= high_water {
        return 0;
    }
    let target_u64 = ewma_len.saturating_mul(CONTRACTION_TARGET_MULTIPLIER);
    let target = usize::try_from(target_u64).unwrap_or(cur_cap);
    if target >= cur_cap {
        return 0;
    }
    let old_bytes = vec_cap_bytes(vec);
    if target == 0 {
        *vec = Vec::new();
    } else {
        vec.shrink_to(target);
    }
    let new_bytes = vec_cap_bytes(vec);
    if new_bytes < old_bytes {
        *alloc_events = alloc_events.saturating_add(1);
    }
    old_bytes.saturating_sub(new_bytes)
}
