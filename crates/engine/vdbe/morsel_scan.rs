//! Morsels over a table's own pages (QT.6, the query-speed plan's step 6; G5 step 3): each worker
//! opens its own cursor over a run of the table b-tree's leaf pages, in the statement's one
//! snapshot (every cursor reads through the statement's pager), and runs the pipeline's loop body
//! (`morsel.rs`: the scan's filter and aggregates, or a hash join's probe) over the rows it finds.
//! The partials merge as `morsel.rs`'s do. docs/design/executor.md section 8 states the design.
//!
//! A morsel is a run of leaf pages, so the unit `choose_degree` sizes is a page: the pilot measures
//! a page's cost, and the model picks the workers and the pages per morsel. The leaves are found
//! by reading the table's interior pages level by level (no recursion; a level's pages in key
//! order), keeping each leaf's greatest rowid from its parent's divider. A worker's cursor seeks
//! past the divider below its first leaf and reads until a rowid passes the divider above its last.
//! A hash join's probe with its aggregates (`TableJoinAggregate`) builds its table once, the
//! workers together (`TableBuild`: each scans its own build leaves and scatters its rows' entries
//! by partition, then each partition is filled by one worker), then each worker probes over its
//! own leaves and runs each joined row through the copy of the serial loop's body.

use std::ops::Range;

use super::morsel::{
    civil_bucket_key, execute, execute_at, execute_owned, format_date_bucket, key_part,
    Accumulator, Aggregate, DateBucketSpec, Degree, HashProbe, JitRunCtx, KeyPart, LikeFilter,
    LikeOperand, MachineCosts, MemoryBudget, MorselError, ParallelMode, PartitionedTable,
    Partitioner, Pipeline, Predicate, RunStats, ScanAggregate, Scattered,
};
use super::row_header::{locate_raw_column, RawColumn, RowHeader};
use super::value::CompiledLike;
use crate::storage::btree::{BTreeCursor, CursorTrait};
use crate::storage::pager::{PageRef, Pager};
use crate::storage::sqlite3_ondisk::PageType;
use crate::storage::versioned::blink::Descender;
use crate::storage::versioned::columns_path::versioned_rowid_dividers;
use crate::storage::versioned::cursor::rowid_key;
use crate::storage::versioned::durable::Database as VDatabase;
use crate::storage::versioned::switch::tree_of;
use crate::storage::versioned::version::{
    scan_versioned_rowid_list_raw, scan_versioned_rowid_range_raw, Snapshot,
};
use crate::sync::Arc;
use crate::types::{
    AsValueRef, IOResult, ImmutableRecordRef, KeyInfo, SeekKey, SeekOp, SeekResult, Value,
};
use crate::util::IOExt;
use crate::vdbe::insn::{Insn, MorselOuter};

/// Process-wide monotonic telemetry proving parallel bounded Top-N heaps executed across workers
/// (read as `after - before` in tests).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TopNStats {
    /// Parallel Top-N queries where at least 2 workers ran bounded worker-local max-heaps.
    pub parallel_runs: u64,
    /// Total worker-local bounded Top-N heaps created.
    pub worker_heaps: u64,
    /// Total rows pruned at O(1) peek comparison without cloning or charging memory.
    pub rows_pruned: u64,
    /// Total surviving candidates merged across workers (`<= workers * (limit + offset)`).
    pub candidates_merged: u64,
}

static TOP_N_PARALLEL_RUNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static TOP_N_WORKER_HEAPS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static TOP_N_ROWS_PRUNED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
static TOP_N_CANDIDATES_MERGED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Snapshot of monotonic parallel Top-N heap telemetry.
pub fn top_n_stats() -> TopNStats {
    TopNStats {
        parallel_runs: TOP_N_PARALLEL_RUNS.load(std::sync::atomic::Ordering::Relaxed),
        worker_heaps: TOP_N_WORKER_HEAPS.load(std::sync::atomic::Ordering::Relaxed),
        rows_pruned: TOP_N_ROWS_PRUNED.load(std::sync::atomic::Ordering::Relaxed),
        candidates_merged: TOP_N_CANDIDATES_MERGED.load(std::sync::atomic::Ordering::Relaxed),
    }
}

/// Extracted `ORDER BY` sort keys (with explicit `NullsOrder`) and optional bounded `limit + offset`
/// Top-N capacity for a morsel rows pipeline.
#[derive(Clone, Debug, Default)]
struct OrderSpec {
    keys: Vec<(usize, KeyInfo)>,
    top_n: Option<usize>,
}

fn build_order_spec(
    program: &crate::vdbe::Program,
    body: &crate::vdbe::insn::MorselBody,
    registers: &[(usize, Value)],
    order: &[(usize, bool)],
    explicit_want: Option<usize>,
) -> OrderSpec {
    if order.is_empty() {
        return OrderSpec::default();
    }
    let reg_i64 = |reg: usize| -> Option<i64> {
        registers.iter().find_map(|(at, val)| {
            if *at == reg {
                match val {
                    Value::Numeric(crate::numeric::Numeric::Integer(v)) => Some(*v),
                    _ => None,
                }
            } else {
                None
            }
        })
    };
    let mut keys: Vec<(usize, KeyInfo)> = Vec::new();
    let mut extracted_top_n: Option<usize> = None;
    for (pc, (insn, _)) in program.insns.iter().enumerate() {
        let Insn::MorselAggregate { data } = insn else {
            continue;
        };
        if !data.body.as_deref().is_some_and(|b| b.start == body.start) {
            continue;
        }
        if data.group_order.len() == order.len() {
            for ((col, _), info) in order.iter().zip(data.group_order.iter()) {
                keys.push((*col, *info));
            }
        }
        let mut offset = 0i64;
        let mut limit: Option<i64> = None;
        let start = pc.saturating_add(1);
        let end = start.saturating_add(16).min(program.insns.len());
        if let Some(window) = program.insns.get(start..end) {
            for (next_insn, _) in window {
                match next_insn {
                    Insn::IfPos { reg, .. } => {
                        if let Some(v) = reg_i64(*reg) {
                            offset = v.max(0);
                        }
                    }
                    Insn::DecrJumpZero { reg, .. } => {
                        if let Some(v) = reg_i64(*reg) {
                            if v > 0 {
                                limit = Some(v);
                            }
                        }
                    }
                    Insn::Goto { .. } | Insn::MorselAggregate { .. } => break,
                    _ => {}
                }
            }
        }
        if let Some(lim) = limit {
            extracted_top_n = usize::try_from(lim.saturating_add(offset)).ok();
        }
        break;
    }
    if keys.is_empty() {
        for &(col, desc) in order {
            keys.push((
                col,
                KeyInfo {
                    sort_order: if desc {
                        amphora_engine_parser::ast::SortOrder::Desc
                    } else {
                        amphora_engine_parser::ast::SortOrder::Asc
                    },
                    collation: crate::translate::collate::CollationSeq::Binary,
                    nulls_order: None,
                },
            ));
        }
    }
    OrderSpec {
        keys,
        top_n: explicit_want.or(extracted_top_n),
    }
}

fn compare_row_with_keys(
    keys: &[(usize, KeyInfo)],
    a: &[Value],
    b: &[Value],
) -> std::cmp::Ordering {
    for (at, info) in keys {
        let ord = match (a.get(*at), b.get(*at)) {
            (Some(x), Some(y)) => {
                crate::types::cmp_in_column(&x.as_value_ref(), &y.as_value_ref(), info)
            }
            _ => std::cmp::Ordering::Equal,
        };
        if ord.is_ne() {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

fn row_charge_bytes(out: &[Value]) -> usize {
    out.iter().fold(
        std::mem::size_of::<Value>().saturating_mul(out.len()),
        |sum, value| {
            sum.saturating_add(match value {
                Value::Text(text) => text.as_str().len(),
                Value::Blob(blob) => blob.len(),
                _ => 0,
            })
        },
    )
}

#[derive(Debug)]
struct TopNEntry {
    /// Deterministic tie-breaker matching serial VDBE arrival order (`(phase, primary, secondary)`).
    tie: (usize, usize, usize),
    row: Vec<Value>,
    bytes: usize,
}

fn top_n_cmp(keys: &[(usize, KeyInfo)], a: &TopNEntry, b: &TopNEntry) -> std::cmp::Ordering {
    compare_row_with_keys(keys, &a.row, &b.row).then_with(|| a.tie.cmp(&b.tie))
}

/// Per-worker bounded binary max-heap keeping at most `limit` best rows (`ORDER BY ... LIMIT k
/// [OFFSET m]`), charged to [`MemoryBudget`] with immediate refund on eviction and refusal.
#[derive(Debug, Default)]
pub struct TopNHeap {
    limit: usize,
    entries: Vec<TopNEntry>,
    charged: usize,
    pruned: u64,
    active: bool,
}

impl TopNHeap {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            entries: Vec::new(),
            charged: 0,
            pruned: 0,
            active: true,
        }
    }

    pub fn binary_key(desc: bool) -> KeyInfo {
        KeyInfo {
            sort_order: if desc {
                amphora_engine_parser::ast::SortOrder::Desc
            } else {
                amphora_engine_parser::ast::SortOrder::Asc
            },
            collation: crate::translate::collate::CollationSeq::Binary,
            nulls_order: None,
        }
    }

    pub fn charged(&self) -> usize {
        self.charged
    }

    pub fn refund(self, budget: &MemoryBudget) {
        budget.release(self.charged);
    }

    fn sift_up(&mut self, keys: &[(usize, KeyInfo)], mut idx: usize) {
        while idx > 0 {
            let parent = idx.saturating_sub(1) / 2;
            let swap = match (self.entries.get(idx), self.entries.get(parent)) {
                (Some(child), Some(par)) => {
                    top_n_cmp(keys, child, par) == std::cmp::Ordering::Greater
                }
                _ => false,
            };
            if !swap {
                break;
            }
            self.entries.swap(idx, parent);
            idx = parent;
        }
    }

    fn sift_down(&mut self, keys: &[(usize, KeyInfo)], mut idx: usize) {
        let len = self.entries.len();
        loop {
            let left = idx.saturating_mul(2).saturating_add(1);
            let right = left.saturating_add(1);
            let mut largest = idx;
            if left < len {
                if let (Some(l), Some(cur)) = (self.entries.get(left), self.entries.get(largest)) {
                    if top_n_cmp(keys, l, cur) == std::cmp::Ordering::Greater {
                        largest = left;
                    }
                }
            }
            if right < len {
                if let (Some(r), Some(cur)) = (self.entries.get(right), self.entries.get(largest)) {
                    if top_n_cmp(keys, r, cur) == std::cmp::Ordering::Greater {
                        largest = right;
                    }
                }
            }
            if largest == idx {
                break;
            }
            self.entries.swap(idx, largest);
            idx = largest;
        }
    }

    /// Offers `out` at deterministic position `tie` to this bounded max-heap. When the heap is
    /// full and `out` does not strictly beat the current worst entry, prunes in O(1) with zero
    /// allocations.
    pub fn offer(
        &mut self,
        keys: &[(usize, KeyInfo)],
        out: &[Value],
        tie: (usize, usize, usize),
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        if self.limit == 0 {
            return Ok(());
        }
        if self.entries.len() < self.limit {
            let bytes = std::mem::size_of::<TopNEntry>().saturating_add(row_charge_bytes(out));
            budget.charge(bytes)?;
            let mut row = Vec::new();
            if let Err(err) = self
                .entries
                .try_reserve(1)
                .and_then(|()| row.try_reserve_exact(out.len()))
            {
                budget.release(bytes);
                return Err(err.into());
            }
            row.extend(out.iter().cloned());
            self.entries.push(TopNEntry { tie, row, bytes });
            self.charged = self.charged.saturating_add(bytes);
            let last = self.entries.len().saturating_sub(1);
            self.sift_up(keys, last);
            return Ok(());
        }
        let Some(worst) = self.entries.first() else {
            return Ok(());
        };
        let ord = compare_row_with_keys(keys, out, &worst.row).then_with(|| tie.cmp(&worst.tie));
        if ord != std::cmp::Ordering::Less {
            self.pruned = self.pruned.saturating_add(1);
            return Ok(());
        }
        let old_bytes = worst.bytes;
        let new_bytes = std::mem::size_of::<TopNEntry>().saturating_add(row_charge_bytes(out));
        let extra = new_bytes.saturating_sub(old_bytes);
        if extra > 0 {
            budget.charge(extra)?;
        }
        let mut row = Vec::new();
        if let Err(err) = row.try_reserve_exact(out.len()) {
            if extra > 0 {
                budget.release(extra);
            }
            return Err(err.into());
        }
        row.extend(out.iter().cloned());
        if let Some(root) = self.entries.first_mut() {
            *root = TopNEntry {
                tie,
                row,
                bytes: new_bytes,
            };
        }
        let freed = old_bytes.saturating_sub(new_bytes);
        if freed > 0 {
            budget.release(freed);
        }
        self.charged = self
            .charged
            .saturating_sub(old_bytes)
            .saturating_add(new_bytes);
        self.sift_down(keys, 0);
        Ok(())
    }

    /// Merges multiple worker Top-N heaps into one sorted top-`limit` heap, recording non-vacuous
    /// [`TopNStats`] and refunding evicted candidates immediately to `budget`.
    pub fn merge_all(
        heaps: Vec<TopNHeap>,
        keys: &[(usize, KeyInfo)],
        limit: usize,
        budget: &MemoryBudget,
    ) -> Result<TopNHeap, MorselError> {
        let mut active_heaps = 0u64;
        let mut total_pruned = 0u64;
        let mut total_candidates = 0usize;
        let mut total_charged = 0usize;
        for h in &heaps {
            if h.active {
                active_heaps = active_heaps.saturating_add(1);
            }
            total_pruned = total_pruned.saturating_add(h.pruned);
            total_candidates = total_candidates.saturating_add(h.entries.len());
            total_charged = total_charged.saturating_add(h.charged);
        }
        let mut all = Vec::new();
        if let Err(err) = all.try_reserve_exact(total_candidates) {
            for h in heaps {
                h.refund(budget);
            }
            return Err(err.into());
        }
        for h in heaps {
            all.extend(h.entries);
        }
        all.sort_by(|a, b| top_n_cmp(keys, a, b));
        let mut kept_charged = total_charged;
        if all.len() > limit {
            let mut dropped_bytes = 0usize;
            for evicted in all.drain(limit..) {
                dropped_bytes = dropped_bytes.saturating_add(evicted.bytes);
            }
            budget.release(dropped_bytes);
            kept_charged = kept_charged.saturating_sub(dropped_bytes);
        }
        if active_heaps >= 2 {
            TOP_N_PARALLEL_RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if active_heaps > 0 {
            TOP_N_WORKER_HEAPS.fetch_add(active_heaps, std::sync::atomic::Ordering::Relaxed);
        }
        if total_pruned > 0 {
            TOP_N_ROWS_PRUNED.fetch_add(total_pruned, std::sync::atomic::Ordering::Relaxed);
        }
        let cand_u64 = u64::try_from(total_candidates).unwrap_or(u64::MAX);
        if cand_u64 > 0 {
            TOP_N_CANDIDATES_MERGED.fetch_add(cand_u64, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(TopNHeap {
            limit,
            entries: all,
            charged: kept_charged,
            pruned: total_pruned,
            active: active_heaps > 0,
        })
    }

    pub fn into_sorted_rows(
        mut self,
        keys: &[(usize, KeyInfo)],
    ) -> Result<Vec<Vec<Value>>, MorselError> {
        self.entries.sort_by(|a, b| top_n_cmp(keys, a, b));
        let mut out = Vec::new();
        out.try_reserve_exact(self.entries.len())?;
        for entry in self.entries {
            out.push(entry.row);
        }
        Ok(out)
    }
}

fn storage(error: crate::LimboError) -> MorselError {
    MorselError::Storage(Box::new(error))
}

enum TableBacking {
    Pager {
        pager: Arc<Pager>,
        root: i64,
    },
    Versioned {
        db: Arc<VDatabase>,
        snap: Snapshot,
        tree: u64,
    },
}

/// Per-worker point-seek cursor for [`TableSource::seek_row`].
pub enum TableCursor {
    Pager(Box<BTreeCursor>),
    Versioned(Box<Descender>),
}

/// A table b-tree read in morsels of leaf pages, through either the pager or a versioned MVCC snapshot.
pub struct TableSource {
    backing: TableBacking,
    columns: usize,
    rowid_alias: Option<usize>,
    /// Each column's value in a row written before it was added; empty when every one is NULL.
    defaults: Vec<Value>,
    /// The columns whose INTEGER reads as a REAL ([`TableSource::read_reals`]); empty by default.
    reals: Vec<usize>,
    /// Each leaf's greatest rowid in key order; `None` for the last leaf, which has no bound.
    upper: Vec<Option<i64>>,
    /// The greatest rowid before the first leaf `upper` holds; `None` when that is the table's
    /// first (lane qs6-17: [`TableSource::restrict`]).
    floor: Option<i64>,
    /// Optional sorted rowid slice from a secondary-index seek: when set, morsel ranges slice
    /// directly into `rowid_list` instead of scanning whole table leaves.
    rowid_list: Option<Arc<[i64]>>,
}

/// One page entry of a level of the walk: its number, the greatest rowid under it, and whether it
/// is known to be a leaf.
type LevelPage = (i64, Option<i64>, bool);

impl TableSource {
    /// Finds the leaves of the table b-tree rooted at `root` (a table of `columns` columns, the
    /// rowid standing in for column `rowid_alias` when it is an INTEGER PRIMARY KEY, a short row's
    /// missing columns read as `defaults` has them, NULL past its end).
    pub fn open(
        pager: Arc<Pager>,
        root: i64,
        columns: usize,
        rowid_alias: Option<usize>,
        defaults: Vec<Value>,
    ) -> Result<Self, MorselError> {
        // An uninitialized database has not yet written page 1; treat every table as empty
        // matching `Insn::OpenRead` instead of issuing a short disk read on page 1.
        if !pager.db_initialized() {
            return Ok(TableSource {
                backing: TableBacking::Pager { pager, root },
                columns,
                rowid_alias,
                defaults,
                reals: Vec::new(),
                upper: Vec::new(),
                floor: None,
                rowid_list: None,
            });
        }
        // The bound is the format's: no b-tree has more pages than the database may hold.
        let most_pages =
            usize::try_from(pager.get_max_page_count()).map_err(|_| MorselError::Overflow {
                what: "the database's page count",
            })?;
        let mut level: Vec<LevelPage> = Vec::new();
        level.try_reserve_exact(1)?;
        level.push((root, None, false));
        let mut visited = 1usize;
        // Ends: each pass replaces every interior page with its children, one level deeper; a
        // tree has fewer levels than pages, and `visited` refuses a walk past the page count.
        loop {
            if level.iter().all(|(_, _, leaf)| *leaf) {
                break;
            }
            pager.note_bulk_scan(level.len());
            // SQLite table B-trees are strictly balanced (every leaf sits at identical depth):
            // probing the first unconfirmed page avoids reading all N leaf pages twice when
            // `TableSource::open` has already descended to the leaf level.
            if let Some(&(first_number, _, false)) = level.first() {
                let first_page = read_page(&pager, first_number)?;
                if matches!(
                    first_page.get_contents().page_type().map_err(storage)?,
                    PageType::TableLeaf
                ) {
                    break;
                }
            }
            let mut next: Vec<LevelPage> = Vec::new();
            for (number, upper, leaf) in level {
                if leaf {
                    next.try_reserve(1)?;
                    next.push((number, upper, true));
                    continue;
                }
                let page = read_page(&pager, number)?;
                let contents = page.get_contents();
                match contents.page_type().map_err(storage)? {
                    PageType::TableLeaf => {
                        next.try_reserve(1)?;
                        next.push((number, upper, true));
                    }
                    PageType::TableInterior => {
                        let cells = contents.cell_count();
                        next.try_reserve(cells.saturating_add(1))?;
                        for cell in 0..cells {
                            let child = contents
                                .cell_interior_read_left_child_page(cell)
                                .map_err(storage)?;
                            let divider = contents
                                .cell_table_interior_read_rowid(cell)
                                .map_err(storage)?;
                            next.push((i64::from(child), Some(divider), false));
                        }
                        let right = contents
                            .rightmost_pointer()
                            .map_err(storage)?
                            .ok_or(MorselError::Corrupt("an interior page has no right child"))?;
                        next.push((i64::from(right), upper, false));
                        visited = visited.saturating_add(cells.saturating_add(1));
                        if visited > most_pages {
                            return Err(MorselError::Corrupt(
                                "the walk passed the database's page count",
                            ));
                        }
                    }
                    PageType::IndexInterior | PageType::IndexLeaf => {
                        return Err(MorselError::Corrupt("a table b-tree holds an index page"));
                    }
                }
            }
            level = next;
        }
        let mut upper = Vec::new();
        upper.try_reserve_exact(level.len())?;
        upper.extend(level.into_iter().map(|(_, bound, _)| bound));
        Ok(TableSource {
            backing: TableBacking::Pager { pager, root },
            columns,
            rowid_alias,
            defaults,
            reals: Vec::new(),
            upper,
            floor: None,
            rowid_list: None,
        })
    }

    /// Partitions a versioned B-link table into optimistic, latch-fallback rowid-range morsels pinned to `snap`.
    pub(crate) fn open_versioned(
        db: Arc<VDatabase>,
        snap: Snapshot,
        root: i64,
        columns: usize,
        rowid_alias: Option<usize>,
        defaults: Vec<Value>,
    ) -> Result<Self, MorselError> {
        let tree = tree_of(root).map_err(storage)?;
        // Escrowed trees keep live committed shard deltas outside base B-link leaves; decline
        // cleanly to the serial VDBE cursor which overlays per-row escrow deltas at `snap`.
        if db.v.has_escrow() && db.v.tree_has_escrow(tree) {
            return Err(MorselError::Unsupported {
                kind: "a table with active transactional escrow",
            });
        }
        let upper = versioned_rowid_dividers(&db, &snap, tree).map_err(storage)?;
        Ok(TableSource {
            backing: TableBacking::Versioned { db, snap, tree },
            columns,
            rowid_alias,
            defaults,
            reals: Vec::new(),
            upper,
            floor: None,
            rowid_list: None,
        })
    }

    /// Opens a versioned MVCC table source backed directly by a sorted rowid slice from a
    /// secondary-index equality seek (skipping full-table interior-page divider walks).
    pub(crate) fn open_versioned_rowid_list(
        db: Arc<VDatabase>,
        snap: Snapshot,
        root: i64,
        columns: usize,
        rowid_alias: Option<usize>,
        defaults: Vec<Value>,
        rowids: Arc<[i64]>,
    ) -> Result<Self, MorselError> {
        let tree = tree_of(root).map_err(storage)?;
        if db.v.has_escrow() && db.v.tree_has_escrow(tree) {
            return Err(MorselError::Unsupported {
                kind: "a table with active transactional escrow",
            });
        }
        Ok(TableSource {
            backing: TableBacking::Versioned { db, snap, tree },
            columns,
            rowid_alias,
            defaults,
            reals: Vec::new(),
            upper: Vec::new(),
            floor: None,
            rowid_list: Some(rowids),
        })
    }

    /// Replaces leaf-range scanning with a sorted slice of matching rowids from a secondary index.
    pub fn with_rowid_list(&mut self, rowids: Arc<[i64]>) {
        self.rowid_list = Some(rowids);
    }

    fn populate_row(
        &self,
        rowid: i64,
        values: Vec<Value>,
        row: &mut Vec<Value>,
    ) -> Result<(), MorselError> {
        row.clear();
        row.try_reserve(self.columns)?;
        row.extend(values.into_iter().take(self.columns));
        self.pad(row);
        if let Some(at) = self.rowid_alias {
            let slot = row.get_mut(at).ok_or(MorselError::NoColumn {
                column: at,
                width: self.columns,
            })?;
            *slot = Value::from_i64(rowid);
        }
        self.realify(row);
        Ok(())
    }

    /// Reads an INTEGER in each of `reals`, columns of REAL affinity, as a REAL, as the serial
    /// loop's `RealAffinity` makes it (lane R10: `MorselAggregateData::reals`).
    pub fn read_reals(&mut self, reals: &[usize]) -> Result<(), MorselError> {
        self.reals.clear();
        self.reals.try_reserve_exact(reals.len())?;
        self.reals.extend_from_slice(reals);
        Ok(())
    }

    fn realify(&self, row: &mut [Value]) {
        for at in &self.reals {
            if let Some(slot) = row.get_mut(*at) {
                if let Value::Numeric(crate::numeric::Numeric::Integer(i)) = *slot {
                    *slot = Value::from_f64(i as f64);
                }
            }
        }
    }

    /// Fills a short row out to the table's columns: a column added after the row was written
    /// reads as its default, as the serial loop's Column reads it (NULL when it has none; lane
    /// qs6-17).
    fn pad(&self, row: &mut Vec<Value>) {
        let written = row.len();
        row.resize(self.columns, Value::Null);
        for (slot, default) in row.iter_mut().zip(&self.defaults).skip(written) {
            slot.clone_from(default);
        }
    }

    /// Keeps only the leaves that may hold a rowid from `lower` to `upper` (each inclusive, `None`
    /// unbounded): the first whose greatest rowid reaches `lower`, through the first whose greatest
    /// rowid reaches `upper` (lane qs6-17). The rows past the bounds in those leaves are still
    /// read: the caller's terms decide them.
    pub fn restrict(&mut self, lower: Option<i64>, upper: Option<i64>) {
        // A leaf's bound is `None` only for the last, which holds every rowid past the others'.
        let reaches = |bound: &Option<i64>, rowid: i64| bound.is_none_or(|b| b >= rowid);
        let first = lower.map_or(0, |lower| {
            self.upper.partition_point(|bound| !reaches(bound, lower))
        });
        let end = upper.map_or(self.upper.len(), |upper| {
            self.upper
                .partition_point(|bound| !reaches(bound, upper))
                .saturating_add(1)
                .min(self.upper.len())
        });
        let end = end.max(first);
        if let Some(below) = first.checked_sub(1) {
            self.floor = self.upper.get(below).copied().flatten();
        }
        self.upper.truncate(end);
        self.upper.drain(..first);
    }

    /// How many work units (leaf pages, or sorted rowids when `rowid_list` is set) the table has.
    pub fn leaves(&self) -> usize {
        match &self.rowid_list {
            Some(ids) => ids.len(),
            None => self.upper.len(),
        }
    }

    /// Reads the rows of leaves `leaves` in rowid order with a cursor of its own, handing each
    /// row (its rowid, then its columns) to `each`.
    pub fn scan(
        &self,
        leaves: Range<usize>,
        mut each: impl FnMut(i64, &[Value]) -> Result<(), MorselError>,
    ) -> Result<(), MorselError> {
        self.scan_while(leaves, |rowid, row| each(rowid, row).map(|()| true))
    }

    /// Zero-allocation raw-payload scan over leaves `leaves`, handing `(rowid, raw_record_payload)`
    /// directly to `each` without decoding unreferenced columns; stops once `each` returns `false`.
    pub fn scan_raw_while(
        &self,
        leaves: Range<usize>,
        mut each: impl FnMut(i64, &[u8]) -> Result<bool, MorselError>,
    ) -> Result<(), MorselError> {
        if leaves.start >= leaves.end {
            return Ok(());
        }
        if let Some(ids) = &self.rowid_list {
            let slice = ids.get(leaves).ok_or(MorselError::Overflow {
                what: "a morsel's rowid slice",
            })?;
            return match &self.backing {
                TableBacking::Versioned { db, snap, tree } => {
                    let mut callback_err: Option<MorselError> = None;
                    scan_versioned_rowid_list_raw(db, snap, *tree, slice, |rowid, payload| {
                        match each(rowid, payload) {
                            Ok(cont) => Ok(cont),
                            Err(err) => {
                                callback_err = Some(err);
                                Ok(false)
                            }
                        }
                    })
                    .map_err(storage)?;
                    if let Some(err) = callback_err {
                        return Err(err);
                    }
                    Ok(())
                }
                TableBacking::Pager { .. } => Err(MorselError::Unsupported {
                    kind: "pager rowid-list morsel scan",
                }),
            };
        }
        let lower = match leaves.start.checked_sub(1) {
            None => self.floor,
            Some(below) => Some(self.upper.get(below).copied().flatten().ok_or(
                MorselError::Corrupt("a leaf before the last has no greatest rowid"),
            )?),
        };
        let last = leaves.end.checked_sub(1).ok_or(MorselError::Overflow {
            what: "a morsel's last leaf",
        })?;
        let upper = *self.upper.get(last).ok_or(MorselError::Overflow {
            what: "a morsel's leaves",
        })?;
        match &self.backing {
            TableBacking::Pager { pager, root } => {
                pager.note_bulk_scan(self.upper.len());
                let io = &pager.io;
                let mut cursor = BTreeCursor::new_table(pager.clone(), *root, self.columns);
                let positioned = match lower {
                    None => {
                        io.block(|| cursor.rewind()).map_err(storage)?;
                        true
                    }
                    Some(lower) => {
                        match io
                            .block(|| cursor.seek(SeekKey::TableRowId(lower), SeekOp::GT))
                            .map_err(storage)?
                        {
                            SeekResult::Found => true,
                            SeekResult::NotFound => false,
                            SeekResult::TryAdvance => {
                                io.block(|| cursor.next()).map_err(storage)?;
                                true
                            }
                        }
                    }
                };
                if !positioned {
                    return Ok(());
                }
                let mut payload_buf: Vec<u8> = Vec::new();
                while let Some(rowid) = io.block(|| cursor.rowid()).map_err(storage)? {
                    if upper.is_some_and(|bound| rowid > bound) {
                        break;
                    }
                    payload_buf.clear();
                    let found = io
                        .block(|| {
                            Ok(match cursor.record()? {
                                IOResult::Done(Some(record)) => {
                                    let p = record.get_payload();
                                    payload_buf
                                        .try_reserve(p.len())
                                        .map_err(|_| crate::LimboError::OutOfMemory)?;
                                    payload_buf.extend_from_slice(p);
                                    IOResult::Done(true)
                                }
                                IOResult::Done(None) => IOResult::Done(false),
                                IOResult::IO(wait) => IOResult::IO(wait),
                            })
                        })
                        .map_err(storage)?;
                    if !found {
                        return Err(MorselError::Corrupt("a row has no record"));
                    }
                    if !each(rowid, &payload_buf)? {
                        break;
                    }
                    io.block(|| cursor.next()).map_err(storage)?;
                }
                Ok(())
            }
            TableBacking::Versioned { db, snap, tree } => {
                let mut callback_err: Option<MorselError> = None;
                scan_versioned_rowid_range_raw(db, snap, *tree, lower, upper, |rowid, payload| {
                    match each(rowid, payload) {
                        Ok(cont) => Ok(cont),
                        Err(err) => {
                            callback_err = Some(err);
                            Ok(false)
                        }
                    }
                })
                .map_err(storage)?;
                if let Some(err) = callback_err {
                    return Err(err);
                }
                Ok(())
            }
        }
    }

    /// Reads only columns listed in `needed_cols` of leaves `leaves` directly from raw record
    /// payloads into a reused `Vec<Value>` (other slots stay `Value::Null`), skipping unreferenced
    /// text/blob payloads completely.
    pub fn scan_projected(
        &self,
        leaves: Range<usize>,
        needed_cols: &[usize],
        mut each: impl FnMut(i64, &[Value]) -> Result<(), MorselError>,
    ) -> Result<(), MorselError> {
        let mut row: Vec<Value> = Vec::new();
        row.try_reserve_exact(self.columns)?;
        row.resize(self.columns, Value::Null);
        let mut header = RowHeader::new(self.columns);
        let mut reg = crate::vdbe::Register::Value(Value::Null);
        self.scan_raw_while(leaves, |rowid, payload| {
            header.forget();
            for &col in needed_cols {
                let val =
                    self.decode_col_from_header(&mut header, payload, rowid, col, &mut reg)?;
                let slot = row.get_mut(col).ok_or(MorselError::NoColumn {
                    column: col,
                    width: self.columns,
                })?;
                *slot = val;
            }
            each(rowid, &row)?;
            Ok(true)
        })
    }

    /// Decodes a single column `col` from `payload` using `header`, applying rowid alias, default
    /// padding, and REAL widening identically to [`TableSource::populate_row`].
    #[inline]
    fn decode_col_from_header(
        &self,
        header: &mut RowHeader,
        payload: &[u8],
        rowid: i64,
        col: usize,
        reg: &mut crate::vdbe::Register,
    ) -> Result<Value, MorselError> {
        if self.rowid_alias == Some(col) {
            return Ok(Value::from_i64(rowid));
        }
        let mut val = if header
            .column_into_register(payload, col, reg)
            .map_err(storage)?
        {
            match std::mem::replace(reg, crate::vdbe::Register::Value(Value::Null)) {
                crate::vdbe::Register::Value(v) => v,
                _ => Value::Null,
            }
        } else {
            self.defaults.get(col).cloned().unwrap_or(Value::Null)
        };
        if self.reals.contains(&col) {
            if let Value::Numeric(crate::numeric::Numeric::Integer(i)) = val {
                val = Value::from_f64(i as f64);
            }
        }
        Ok(val)
    }

    /// As [`TableSource::scan`], stopping after the row for which `each` says false.
    pub fn scan_while(
        &self,
        leaves: Range<usize>,
        mut each: impl FnMut(i64, &[Value]) -> Result<bool, MorselError>,
    ) -> Result<(), MorselError> {
        let mut row: Vec<Value> = Vec::new();
        row.try_reserve_exact(self.columns)?;
        self.scan_raw_while(leaves, |rowid, payload| {
            let values = ImmutableRecordRef::from_bin_record(payload)
                .get_values_owned()
                .map_err(storage)?;
            self.populate_row(rowid, values, &mut row)?;
            each(rowid, &row)
        })
    }

    /// A cursor of the caller's own on the table, for [`TableSource::seek_row`] (lane qs6-16).
    pub fn cursor(&self) -> TableCursor {
        match &self.backing {
            TableBacking::Pager { pager, root } => TableCursor::Pager(Box::new(
                BTreeCursor::new_table(pager.clone(), *root, self.columns),
            )),
            TableBacking::Versioned { .. } => TableCursor::Versioned(Box::new(Descender::new())),
        }
    }

    /// Reads the row `rowid` into `row` through `cursor` (one of [`TableSource::cursor`]'s), its
    /// columns as [`TableSource::scan`] gives them; false when the table has no such row.
    pub fn seek_row(
        &self,
        cursor: &mut TableCursor,
        rowid: i64,
        row: &mut Vec<Value>,
    ) -> Result<bool, MorselError> {
        match (&self.backing, cursor) {
            (TableBacking::Pager { pager, .. }, TableCursor::Pager(cursor)) => {
                let io = &pager.io;
                let found = io
                    .block(|| cursor.seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true }))
                    .map_err(storage)?;
                if !matches!(found, SeekResult::Found) {
                    return Ok(false);
                }
                let values = io
                    .block(|| {
                        Ok(match cursor.record()? {
                            IOResult::Done(Some(record)) => {
                                IOResult::Done(Some(record.get_values_owned()?))
                            }
                            IOResult::Done(None) => IOResult::Done(None),
                            IOResult::IO(wait) => IOResult::IO(wait),
                        })
                    })
                    .map_err(storage)?
                    .ok_or(MorselError::Corrupt("a row has no record"))?;
                self.populate_row(rowid, values, row)?;
                Ok(true)
            }
            (TableBacking::Versioned { db, snap, tree }, TableCursor::Versioned(descender)) => {
                let key = rowid_key(rowid);
                let Some(payload) = db.get(descender, snap, *tree, &key).map_err(storage)? else {
                    return Ok(false);
                };
                let values = ImmutableRecordRef::from_bin_record(&payload)
                    .get_values_owned()
                    .map_err(storage)?;
                self.populate_row(rowid, values, row)?;
                Ok(true)
            }
            _ => Err(MorselError::Corrupt(
                "morsel cursor backing does not match table source",
            )),
        }
    }

    /// Every row in rowid order, read on the caller's thread: a hash join's build side.
    pub fn rows(&self) -> Result<Vec<(i64, Vec<Value>)>, MorselError> {
        let mut out = Vec::new();
        self.scan(0..self.leaves(), |rowid, row| {
            out.try_reserve(1)?;
            let mut owned = Vec::new();
            owned.try_reserve_exact(row.len())?;
            owned.extend_from_slice(row);
            out.push((rowid, owned));
            Ok(())
        })?;
        Ok(out)
    }
}

fn read_page(pager: &Pager, number: i64) -> Result<PageRef, MorselError> {
    let (page, completion) = pager
        .io
        .block(|| pager.read_page(number))
        .map_err(storage)?;
    if let Some(completion) = completion {
        pager.io.wait_for_completion(completion).map_err(storage)?;
    }
    Ok(page)
}

/// A rowid's place in rowid order as a row position (the order MIN, MAX and a group's key values
/// break ties by): the sign bit flipped, so every rowid maps in order onto 0..2^64.
fn position(rowid: i64) -> Result<usize, MorselError> {
    let ordered = u64::from_ne_bytes(rowid.to_ne_bytes()) ^ (1u64 << 63);
    usize::try_from(ordered).map_err(|_| MorselError::Overflow {
        what: "a rowid's position",
    })
}

/// Owned counterpart of [`ScanAggregate`] for `'static` pipelines executed on the persistent
/// morsel worker pool.
#[derive(Clone)]
pub struct OwnedScanAggregate {
    pub filter: Vec<Predicate>,
    pub group_by: Vec<usize>,
    pub aggregates: Vec<Aggregate>,
    pub sums: crate::RealSums,
}

impl OwnedScanAggregate {
    pub fn as_shape(&self) -> ScanAggregate<'_> {
        ScanAggregate {
            rows: &[],
            filter: &self.filter,
            group_by: &self.group_by,
            aggregates: &self.aggregates,
            sums: self.sums,
        }
    }
}

fn sums_a_real(shape: &ScanAggregate<'_>, row: &[Value]) -> Result<bool, MorselError> {
    use super::morsel::Aggregate;
    if shape.sums != crate::RealSums::Serial {
        return Ok(false);
    }
    let real = shape.aggregates.iter().any(|aggregate| {
        matches!(aggregate, Aggregate::Sum(at)
            if matches!(row.get(*at), Some(Value::Numeric(crate::numeric::Numeric::Float(_)))))
    });
    if !real {
        return Ok(false);
    }
    for term in shape.filter {
        if !term.holds(row)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A scan with its filter and aggregates over a table's leaves: `shape` names the filter, the
/// grouping and the aggregates (its `rows` are not read).
pub struct TableAggregate<'a> {
    pub table: &'a TableSource,
    pub shape: &'a ScanAggregate<'a>,
    /// Optional row counter incremented once per morsel (matching `JitTableAggregate::ran`).
    pub ran: Option<&'a std::sync::atomic::AtomicU64>,
}

impl Pipeline for TableAggregate<'_> {
    type Partial = super::morsel::AggregatePartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        self.shape.empty()
    }

    fn empty_for(&self, workers: usize, budget: &MemoryBudget) -> Self::Partial {
        self.shape.empty_for_workers(workers, budget)
    }

    fn prepare_worker(&self, partial: &mut Self::Partial, workers: usize, budget: &MemoryBudget) {
        self.shape.configure_partial(partial, workers, budget);
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let needed = self.shape.needed_columns(self.table.columns);
        let mut scanned = 0u64;
        self.table.scan_projected(leaves, &needed, |rowid, row| {
            scanned = scanned.saturating_add(1);
            if sums_a_real(self.shape, row)? {
                return Err(MorselError::Unsupported {
                    kind: "a REAL to sum under RealSums::Serial",
                });
            }
            self.shape.fold(row, position(rowid)?, partial, budget)
        })?;
        if let Some(ran) = self.ran {
            if scanned > 0 {
                ran.fetch_add(scanned, std::sync::atomic::Ordering::Relaxed);
            }
        }
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        self.shape.merge(into, from, budget)
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        partial.refund(budget);
    }

    fn combine_all(
        &self,
        partials: Vec<Self::Partial>,
        workers: usize,
        budget: &MemoryBudget,
    ) -> Result<Self::Partial, MorselError> {
        self.shape.combine_partials(partials, workers, budget)
    }
}

impl TableAggregate<'_> {
    /// The answer as the switch and the measured costs pick the degree.
    pub fn run_mode(
        &self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, RunStats), MorselError> {
        let (partial, stats) = execute(self, mode, costs, budget)?;
        Ok((self.shape.finish_unordered(partial)?, stats))
    }

    /// The answer at a stated degree, its morsels counted in leaf pages.
    pub fn run_at(
        &self,
        degree: Degree,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, RunStats), MorselError> {
        let (partial, stats) = execute_at(self, 0, degree, None, budget)?;
        Ok((self.shape.finish_unordered(partial)?, stats))
    }
}

/// Owned `'static` [`TableAggregate`] executed on the persistent morsel worker pool.
pub struct OwnedTableAggregate {
    pub table: Arc<TableSource>,
    pub shape: OwnedScanAggregate,
    pub ran: std::sync::atomic::AtomicU64,
}

impl Pipeline for OwnedTableAggregate {
    type Partial = super::morsel::AggregatePartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        self.shape.as_shape().empty()
    }

    fn empty_for(&self, workers: usize, budget: &MemoryBudget) -> Self::Partial {
        self.shape.as_shape().empty_for_workers(workers, budget)
    }

    fn prepare_worker(&self, partial: &mut Self::Partial, workers: usize, budget: &MemoryBudget) {
        self.shape
            .as_shape()
            .configure_partial(partial, workers, budget);
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let shape = self.shape.as_shape();
        let needed = shape.needed_columns(self.table.columns);
        let mut scanned = 0u64;
        self.table.scan_projected(leaves, &needed, |rowid, row| {
            scanned = scanned.saturating_add(1);
            if sums_a_real(&shape, row)? {
                return Err(MorselError::Unsupported {
                    kind: "a REAL to sum under RealSums::Serial",
                });
            }
            shape.fold(row, position(rowid)?, partial, budget)
        })?;
        if scanned > 0 {
            self.ran
                .fetch_add(scanned, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        self.shape.as_shape().merge(into, from, budget)
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        partial.refund(budget);
    }

    fn combine_all(
        &self,
        partials: Vec<Self::Partial>,
        workers: usize,
        budget: &MemoryBudget,
    ) -> Result<Self::Partial, MorselError> {
        self.shape
            .as_shape()
            .combine_partials(partials, workers, budget)
    }
}

impl OwnedTableAggregate {
    pub fn run_mode(
        self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, u64, RunStats), MorselError> {
        let pipe = Arc::new(self);
        let (partial, stats) = execute_owned(Arc::clone(&pipe), mode, costs, budget)?;
        let scanned = pipe.ran.load(std::sync::atomic::Ordering::Relaxed);
        let rows = pipe.shape.as_shape().finish_unordered(partial)?;
        Ok((rows, scanned, stats))
    }
}

/// Per-worker partial state for [`JitTableAggregate`]: its partial aggregates and lazily
/// initialized copy-and-patch batch driver (zero shared writes across workers).
pub struct JitMorselPartial {
    aggregate: super::morsel::AggregatePartial,
    driver: Option<Box<super::morsel::JitMorselDriver>>,
}

/// A `'static` scan with its lowered filter/aggregates over a table's leaves executed through
/// the shared copy-and-patch Tier-1 JIT [`super::copy_patch::Executor`] on the persistent morsel
/// worker pool (P2-9.1).
pub struct JitTableAggregate {
    pub table: Arc<TableSource>,
    pub shape: OwnedScanAggregate,
    pub lowered: super::morsel::LoweredScanAggregate,
    pub executor: Arc<super::copy_patch::Executor>,
    pub dialect: super::copy_patch::Dialect,
    pub ran: std::sync::atomic::AtomicU64,
}

impl Pipeline for JitTableAggregate {
    type Partial = JitMorselPartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        JitMorselPartial {
            aggregate: self.shape.as_shape().empty(),
            driver: None,
        }
    }

    fn empty_for(&self, workers: usize, budget: &MemoryBudget) -> Self::Partial {
        JitMorselPartial {
            aggregate: self.shape.as_shape().empty_for_workers(workers, budget),
            driver: None,
        }
    }

    fn prepare_worker(&self, partial: &mut Self::Partial, workers: usize, budget: &MemoryBudget) {
        self.shape
            .as_shape()
            .configure_partial(&mut partial.aggregate, workers, budget);
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let shape = self.shape.as_shape();
        let ctx = JitRunCtx {
            lowered: &self.lowered,
            shape: &shape,
            executor: self.executor.as_ref(),
            dialect: self.dialect,
        };
        let driver = match partial.driver.as_mut() {
            Some(driver) => driver,
            None => {
                let created = Box::new(super::morsel::JitMorselDriver::new(&self.lowered)?);
                partial.driver.insert(created)
            }
        };
        let needed = shape.needed_columns(self.table.columns);
        let mut scanned = 0u64;
        self.table.scan_projected(leaves, &needed, |rowid, row| {
            scanned = scanned.saturating_add(1);
            if sums_a_real(&shape, row)? {
                return Err(MorselError::Unsupported {
                    kind: "a REAL to sum under RealSums::Serial",
                });
            }
            driver.push_row(&ctx, row, position(rowid)?, &mut partial.aggregate, budget)
        })?;
        driver.flush(&ctx, &mut partial.aggregate, budget)?;
        if scanned > 0 {
            self.ran
                .fetch_add(scanned, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        self.shape
            .as_shape()
            .merge(&mut into.aggregate, from.aggregate, budget)
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        partial.aggregate.refund(budget);
    }

    fn combine_all(
        &self,
        partials: Vec<Self::Partial>,
        workers: usize,
        budget: &MemoryBudget,
    ) -> Result<Self::Partial, MorselError> {
        let mut aggs = Vec::new();
        if let Err(err) = aggs.try_reserve_exact(partials.len()) {
            for p in partials {
                p.aggregate.refund(budget);
            }
            return Err(err.into());
        }
        for p in partials {
            aggs.push(p.aggregate);
        }
        let aggregate = self
            .shape
            .as_shape()
            .combine_partials(aggs, workers, budget)?;
        Ok(JitMorselPartial {
            aggregate,
            driver: None,
        })
    }
}

impl JitTableAggregate {
    /// The answer as the switch and the measured costs pick the degree.
    pub fn run_mode(
        self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, u64, RunStats), MorselError> {
        let pipe = Arc::new(self);
        let (partial, stats) = execute_owned(Arc::clone(&pipe), mode, costs, budget)?;
        let scanned = pipe.ran.load(std::sync::atomic::Ordering::Relaxed);
        let rows = pipe.shape.as_shape().finish_unordered(partial.aggregate)?;
        Ok((rows, scanned, stats))
    }
}

/// A one-table scan whose filter, GROUP BY values and aggregate inputs are a copy of the serial
/// loop's body (`MorselBody`, lane qs6-7): each worker runs that range of the statement's program
/// per row, with registers and cursor of its own, and folds the rows it keeps into its partial
/// aggregates. Any expression the serial loop runs runs here, through the VDBE's own opcodes.
pub struct TableBodyAggregate<'a> {
    pub table: &'a TableSource,
    pub body: &'a crate::vdbe::insn::MorselBody,
    pub program: &'a crate::vdbe::Program,
    pub pager: &'a Arc<Pager>,
    /// The statement's non-NULL registers when the hook ran, by register: each worker's start.
    pub registers: &'a [(usize, Value)],
    pub parameters: &'a [Value],
    pub shape: &'a ScanAggregate<'a>,
    /// Counts the rows the copied body ran over.
    pub ran: &'a std::sync::atomic::AtomicU64,
    /// The body's direct reads when the connection's switch takes them (lane qs6-13,
    /// T-QT.6.21): a joined row's outputs copied from it, no code run.
    pub direct: Option<&'a [Option<usize>]>,
    /// The outputs where a REAL sends the statement to the serial loop ([`no_real_outputs`]).
    pub no_real: &'a [usize],
}

/// The outputs of `body` where a REAL sends the statement to the serial loop: its `no_real`,
/// except under [`crate::RealSums::Exact`] (lane G8) and [`crate::RealSums::RowOrder`] (lane G9)
/// the inputs of SUM, AVG and TOTAL, whose sums are then the serial loop's at any worker count.
pub fn no_real_outputs(
    body: &crate::vdbe::insn::MorselBody,
    sums: crate::RealSums,
) -> Result<Vec<usize>, MorselError> {
    use super::morsel::Aggregate;
    let mut kept = Vec::new();
    kept.try_reserve_exact(body.no_real.len())?;
    for at in &body.no_real {
        let summed = matches!(sums, crate::RealSums::Exact | crate::RealSums::RowOrder)
            && body.aggregates.iter().any(|aggregate| {
                matches!(aggregate, Aggregate::Sum(x) | Aggregate::Avg(x) | Aggregate::Total(x) if x == at)
            });
        if !summed {
            kept.push(*at);
        }
    }
    Ok(kept)
}

/// A worker's own state for [`TableBodyAggregate`]: its registers, cursors and program counter,
/// made at its first morsel, and the output row it reuses.
pub struct BodyWorker {
    state: crate::vdbe::ProgramState,
    out: Vec<Value>,
}

/// The partial of [`TableBodyAggregate`]: the aggregates, and the worker that folds into them.
#[derive(Default)]
pub struct BodyPartial {
    aggregate: super::morsel::AggregatePartial,
    worker: Option<Box<BodyWorker>>,
}

impl TableBodyAggregate<'_> {
    fn worker(&self) -> Result<BodyWorker, MorselError> {
        let mut state = crate::vdbe::ProgramState::new(
            self.program.max_registers,
            self.program.cursor_ref.len(),
        );
        for (at, value) in self.registers {
            let register = state
                .registers
                .get_mut(*at)
                .ok_or(MorselError::Corrupt("a register past the program's"))?;
            *register = crate::vdbe::Register::Value(value.clone());
        }
        state.parameters.try_reserve_exact(self.parameters.len())?;
        state.parameters.extend(self.parameters.iter().cloned());
        let mut out = Vec::new();
        out.try_reserve_exact(self.body.out_count)?;
        Ok(BodyWorker { state, out })
    }

    /// Runs the body over one row; true when the row passed, its values then in `worker.out`.
    fn row(&self, worker: &mut BodyWorker, rowid: i64, row: &[Value]) -> Result<bool, MorselError> {
        if let Some(direct) = self.direct {
            // Nothing but reads (lane qs6-13): the values the body's copy would read, every row
            // passing, a REAL where `no_real` names still sending the statement back.
            worker.out.clear();
            for at in direct {
                worker.out.push(match at {
                    Some(at) => {
                        let value = row.get(*at).ok_or(MorselError::NoColumn {
                            column: *at,
                            width: row.len(),
                        })?;
                        match value {
                            Value::Numeric(crate::numeric::Numeric::Integer(i))
                                if self.body.reals.contains(at) =>
                            {
                                Value::from_f64(*i as f64)
                            }
                            _ => value.clone(),
                        }
                    }
                    None => Value::from_i64(rowid),
                });
            }
            self.no_real(worker)?;
            return Ok(true);
        }
        self.load(worker, Some(rowid), row)?;
        self.passes(worker, self.body.start, self.body.keep)
    }

    /// A join's joined row (lane qs6-13): whether it matched and whether it passed. An inner
    /// join's always matched; with `pad_last` (a LEFT join's last link) a padded row did not and
    /// is tested by the WHERE terms alone, any other by the ON terms first.
    fn joined_row(
        &self,
        worker: &mut BodyWorker,
        rowid: i64,
        row: &[Value],
        pad_last: Option<usize>,
        padded: bool,
    ) -> Result<(bool, bool), MorselError> {
        match (pad_last, padded) {
            (None, _) => Ok((true, self.row(worker, rowid, row)?)),
            (Some(_), true) => Ok((false, self.padded_row(worker, Some(rowid), row)?)),
            (Some(_), false) => self.on_row(worker, Some(rowid), row),
        }
    }

    /// An outer join's joined row (lane qs6-12): whether it passed the ON terms (it matched), and
    /// whether it then passed the rest of the body, its values then in `worker.out`.
    fn on_row(
        &self,
        worker: &mut BodyWorker,
        rowid: Option<i64>,
        row: &[Value],
    ) -> Result<(bool, bool), MorselError> {
        self.load(worker, rowid, row)?;
        let on = self.body.on.unwrap_or(self.body.start);
        if !self.run_to(worker, on, self.body.start)? {
            return Ok((false, false));
        }
        Ok((true, self.passes(worker, self.body.start, self.body.keep)?))
    }

    /// A row an outer join pads with NULLs (lane qs6-12): its ON terms are not tested, only the
    /// WHERE terms and the outputs; `rowid` is none when the probe's side is the NULLs.
    fn padded_row(
        &self,
        worker: &mut BodyWorker,
        rowid: Option<i64>,
        row: &[Value],
    ) -> Result<bool, MorselError> {
        self.load(worker, rowid, row)?;
        self.passes(worker, self.body.start, self.body.keep)
    }

    /// Writes a row's columns and its rowid (NULL when there is none) into the body's registers.
    fn load(
        &self,
        worker: &mut BodyWorker,
        rowid: Option<i64>,
        row: &[Value],
    ) -> Result<(), MorselError> {
        use crate::vdbe::Register;
        let state = &mut worker.state;
        for (at, value) in row.iter().enumerate() {
            let reg = self
                .body
                .columns_start
                .checked_add(at)
                .ok_or(MorselError::Overflow {
                    what: "a column's register",
                })?;
            let register = state.registers.get_mut(reg).ok_or(MorselError::Corrupt(
                "the loop body's register is past the program's",
            ))?;
            *register = Register::Value(value.clone());
        }
        // A REAL column's INTEGER loads as a REAL, as the serial loop's `RealAffinity` makes it
        // (audit 3, prototypes 2).
        for at in &self.body.reals {
            let reg = self
                .body
                .columns_start
                .checked_add(*at)
                .ok_or(MorselError::Overflow {
                    what: "a column's register",
                })?;
            if let Some(register) = state.registers.get_mut(reg) {
                crate::vdbe::execute::apply_real_affinity(register);
            }
        }
        *state
            .registers
            .get_mut(self.body.rowid)
            .ok_or(MorselError::Corrupt(
                "the loop body's register is past the program's",
            ))? = Register::Value(rowid.map_or(Value::Null, Value::from_i64));
        Ok(())
    }

    /// Runs the body's code from `from` until it reaches `pass` (true) or `skip` (false), then,
    /// when it passed, reads its outputs into `worker.out`.
    fn passes(
        &self,
        worker: &mut BodyWorker,
        from: crate::vdbe::BranchOffset,
        pass: crate::vdbe::BranchOffset,
    ) -> Result<bool, MorselError> {
        if !self.run_to(worker, from, pass)? {
            return Ok(false);
        }
        self.outputs(worker)?;
        Ok(true)
    }

    /// Runs the body's code from `from` until it reaches `pass` (true) or `skip` (false).
    fn run_to(
        &self,
        worker: &mut BodyWorker,
        from: crate::vdbe::BranchOffset,
        pass: crate::vdbe::BranchOffset,
    ) -> Result<bool, MorselError> {
        use crate::vdbe::execute::InsnFunctionStepResult;
        let state = &mut worker.state;
        let pass = pass.as_offset_int();
        let skip = self.body.skip.as_offset_int();
        state.pc = from.as_offset_int();
        // The body's code jumps forward only (a filter's branches, CASE, a constant call's
        // `Once`), so it reaches `pass` or `skip` within its own length.
        loop {
            if state.pc == pass {
                return Ok(true);
            }
            if state.pc == skip {
                return Ok(false);
            }
            let at = usize::try_from(state.pc).map_err(|_| MorselError::Overflow {
                what: "the program counter",
            })?;
            let (insn, _) = self
                .program
                .insns
                .get(at)
                .ok_or(MorselError::Corrupt("the loop body ran past the program"))?;
            match insn.to_function()(self.program, state, insn, self.pager) {
                Ok(InsnFunctionStepResult::Step) => {}
                Ok(_) => {
                    return Err(MorselError::Body(Box::new(
                        crate::LimboError::InternalError(
                            "the loop body stopped short of its row".into(),
                        ),
                    )))
                }
                Err(error) => return Err(MorselError::Body(error)),
            }
        }
    }

    /// Reads the body's outputs into `worker.out`; a REAL where `no_real` names sends the
    /// statement to the serial loop.
    fn outputs(&self, worker: &mut BodyWorker) -> Result<(), MorselError> {
        use crate::vdbe::Register;
        worker.out.clear();
        let end =
            self.body
                .out_start
                .checked_add(self.body.out_count)
                .ok_or(MorselError::Overflow {
                    what: "the output registers",
                })?;
        let values =
            worker
                .state
                .registers
                .get(self.body.out_start..end)
                .ok_or(MorselError::Corrupt(
                    "the loop body's output is past the program's registers",
                ))?;
        for register in values {
            let Register::Value(value) = register else {
                return Err(MorselError::Corrupt(
                    "the loop body left a non-value output",
                ));
            };
            worker.out.push(value.clone());
        }
        self.no_real(worker)
    }

    /// A REAL where `no_real` names sends the statement to the serial loop.
    fn no_real(&self, worker: &BodyWorker) -> Result<(), MorselError> {
        for at in self.no_real {
            if let Some(Value::Numeric(crate::numeric::Numeric::Float(_))) = worker.out.get(*at) {
                return Err(MorselError::Unsupported { kind: "REAL" });
            }
        }
        Ok(())
    }

    /// The answer as the switch and the measured costs pick the degree.
    pub fn run_mode(
        &self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, RunStats), MorselError> {
        let (partial, stats) = execute(self, mode, costs, budget)?;
        Ok((self.shape.finish_unordered(partial.aggregate)?, stats))
    }
}

impl Pipeline for TableBodyAggregate<'_> {
    type Partial = BodyPartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        BodyPartial {
            aggregate: self.shape.empty(),
            worker: None,
        }
    }

    fn empty_for(&self, workers: usize, budget: &MemoryBudget) -> Self::Partial {
        BodyPartial {
            aggregate: self.shape.empty_for_workers(workers, budget),
            worker: None,
        }
    }

    fn prepare_worker(&self, partial: &mut Self::Partial, workers: usize, budget: &MemoryBudget) {
        self.shape
            .configure_partial(&mut partial.aggregate, workers, budget);
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let BodyPartial { aggregate, worker } = partial;
        let worker = match worker {
            Some(worker) => worker,
            None => worker.insert(Box::new(self.worker()?)),
        };
        let mut ran = 0u64;
        let scanned = self.table.scan(leaves, |rowid, row| {
            ran = ran.saturating_add(1);
            if !self.row(worker, rowid, row)? {
                return Ok(());
            }
            self.shape
                .fold(&worker.out, position(rowid)?, aggregate, budget)
        });
        if scanned.is_ok() {
            self.ran
                .fetch_add(ran, std::sync::atomic::Ordering::Relaxed);
        }
        scanned
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        self.shape
            .merge(&mut into.aggregate, from.aggregate, budget)
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        partial.aggregate.refund(budget);
    }

    fn combine_all(
        &self,
        partials: Vec<Self::Partial>,
        workers: usize,
        budget: &MemoryBudget,
    ) -> Result<Self::Partial, MorselError> {
        let mut aggs = Vec::new();
        if let Err(err) = aggs.try_reserve_exact(partials.len()) {
            for p in partials {
                p.aggregate.refund(budget);
            }
            return Err(err.into());
        }
        for p in partials {
            aggs.push(p.aggregate);
        }
        let aggregate = self.shape.combine_partials(aggs, workers, budget)?;
        Ok(BodyPartial {
            aggregate,
            worker: None,
        })
    }
}

/// A one-table scan's rows through the copy of the serial loop's body (lane qs6-8): each worker
/// runs the body per row as [`TableBodyAggregate`] does and keeps the outputs of the rows that
/// pass; the runs are joined in leaf order, so the rows come out in the serial loop's order. Under
/// an unsorted LIMIT (`want`), no morsel is claimed once that many rows are kept. Under an
/// `ORDER BY ... LIMIT k [OFFSET m]`, each worker maintains a bounded `k + offset` binary max-heap
/// charged to [`MemoryBudget`], merging only the surviving `workers * (k + offset)` candidates.
pub struct TableBodyRows<'a> {
    pub body: &'a TableBodyAggregate<'a>,
    pub want: Option<usize>,
    /// The rows kept so far, by every worker.
    pub kept: std::sync::atomic::AtomicUsize,
    /// The sort keys: each one's place in the output row, and whether it descends.
    pub order: &'a [(usize, bool)],
}

/// The partial of [`TableBodyRows`]: each morsel's rows tagged with its first leaf, an optional
/// per-worker bounded Top-N heap when `ORDER BY ... LIMIT` applies, charged run bytes for exact
/// refund on refusal, and the worker that runs the body.
#[derive(Default)]
pub struct BodyRowsPartial {
    runs: Vec<(usize, Vec<Vec<Value>>)>,
    runs_charged: usize,
    top_n: Option<TopNHeap>,
    worker: Option<Box<BodyWorker>>,
}

impl TableBodyRows<'_> {
    fn order_spec(&self) -> OrderSpec {
        build_order_spec(
            self.body.program,
            self.body.body,
            self.body.registers,
            self.order,
            self.want,
        )
    }

    /// The rows in leaf or `ORDER BY` order, bounded to `k + offset` under Top-N.
    pub fn finish(&self, mut partial: BodyRowsPartial) -> Result<Vec<Vec<Value>>, MorselError> {
        let spec = self.order_spec();
        if let Some(heap) = partial.top_n {
            return heap.into_sorted_rows(&spec.keys);
        }
        partial.runs.sort_by_key(|(first, _)| *first);
        let total = partial
            .runs
            .iter()
            .map(|(_, run)| run.len())
            .fold(0usize, usize::saturating_add);
        let take = if spec.keys.is_empty() {
            self.want.map_or(total, |want| want.min(total))
        } else {
            total
        };
        let mut out = Vec::new();
        out.try_reserve_exact(take)?;
        for (_, run) in partial.runs {
            let room = take.saturating_sub(out.len());
            out.extend(run.into_iter().take(room));
        }
        if !spec.keys.is_empty() {
            out.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
        }
        Ok(out)
    }

    /// The rows as the switch and the measured costs pick the degree.
    pub fn run_mode(
        &self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, RunStats), MorselError> {
        let (partial, stats) = execute(self, mode, costs, budget)?;
        Ok((self.finish(partial)?, stats))
    }

    /// The rows at a stated degree, its morsels counted in leaf pages.
    pub fn run_at(
        &self,
        degree: Degree,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, RunStats), MorselError> {
        let (partial, stats) = execute_at(self, 0, degree, None, budget)?;
        Ok((self.finish(partial)?, stats))
    }
}

impl Pipeline for TableBodyRows<'_> {
    type Partial = BodyRowsPartial;

    fn rows(&self) -> usize {
        self.body.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        BodyRowsPartial::default()
    }

    fn done(&self) -> bool {
        self.order.is_empty()
            && self
                .want
                .is_some_and(|want| self.kept.load(std::sync::atomic::Ordering::Relaxed) >= want)
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let spec = self.order_spec();
        let BodyRowsPartial {
            runs,
            runs_charged,
            top_n,
            worker,
        } = partial;
        let worker = match worker {
            Some(worker) => worker,
            None => worker.insert(Box::new(self.body.worker()?)),
        };
        if let Some(limit) = spec.top_n {
            let heap = top_n.get_or_insert_with(|| TopNHeap::new(limit));
            let mut ran = 0u64;
            let scanned = self.body.table.scan(leaves, |rowid, row| {
                ran = ran.saturating_add(1);
                if !self.body.row(worker, rowid, row)? {
                    return Ok(());
                }
                let tie = (0usize, position(rowid)?, 0usize);
                heap.offer(&spec.keys, &worker.out, tie, budget)
            });
            if scanned.is_ok() {
                self.body
                    .ran
                    .fetch_add(ran, std::sync::atomic::Ordering::Relaxed);
            }
            return scanned;
        }
        let first = leaves.start;
        let mut found: Vec<Vec<Value>> = Vec::new();
        let mut local_charged = 0usize;
        let mut ran = 0u64;
        let scanned = self.body.table.scan_while(leaves, |rowid, row| {
            ran = ran.saturating_add(1);
            if !self.body.row(worker, rowid, row)? {
                return Ok(true);
            }
            found.try_reserve(1)?;
            let (row_owned, bytes) = kept_charged(&worker.out, budget)?;
            local_charged = local_charged.saturating_add(bytes);
            found.push(row_owned);
            self.kept.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(match self.want {
                Some(want) if self.order.is_empty() => found.len() < want,
                _ => true,
            })
        });
        if scanned.is_ok() {
            self.body
                .ran
                .fetch_add(ran, std::sync::atomic::Ordering::Relaxed);
        } else {
            budget.release(local_charged);
        }
        scanned?;
        if !spec.keys.is_empty() {
            found.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
        }
        if let Err(err) = runs.try_reserve(1) {
            budget.release(local_charged);
            return Err(err.into());
        }
        *runs_charged = runs_charged.saturating_add(local_charged);
        runs.push((first, found));
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let spec = self.order_spec();
        if let Some(limit) = spec.top_n {
            let mut heaps = Vec::new();
            if let Some(h) = into.top_n.take() {
                heaps.push(h);
            }
            if let Some(h) = from.top_n {
                heaps.push(h);
            }
            if !heaps.is_empty() {
                into.top_n = Some(TopNHeap::merge_all(heaps, &spec.keys, limit, budget)?);
            }
            return Ok(());
        }
        if let Err(err) = into.runs.try_reserve(from.runs.len()) {
            self.refund(from, budget);
            return Err(err.into());
        }
        into.runs.extend(from.runs);
        into.runs_charged = into.runs_charged.saturating_add(from.runs_charged);
        Ok(())
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        if let Some(heap) = partial.top_n {
            heap.refund(budget);
        }
        budget.release(partial.runs_charged);
    }

    fn combine_all(
        &self,
        partials: Vec<Self::Partial>,
        _workers: usize,
        budget: &MemoryBudget,
    ) -> Result<Self::Partial, MorselError> {
        let spec = self.order_spec();
        if let Some(limit) = spec.top_n {
            let mut heaps = Vec::new();
            if let Err(err) = heaps.try_reserve_exact(partials.len()) {
                for p in partials {
                    self.refund(p, budget);
                }
                return Err(err.into());
            }
            for p in partials {
                budget.release(p.runs_charged);
                if let Some(h) = p.top_n {
                    heaps.push(h);
                }
            }
            let merged = TopNHeap::merge_all(heaps, &spec.keys, limit, budget)?;
            return Ok(BodyRowsPartial {
                runs: Vec::new(),
                runs_charged: 0,
                top_n: Some(merged),
                worker: None,
            });
        }
        let mut out = BodyRowsPartial::default();
        let mut iter = partials.into_iter();
        while let Some(p) = iter.next() {
            if let Err(err) = out.runs.try_reserve(p.runs.len()) {
                self.refund(out, budget);
                self.refund(p, budget);
                for rem in iter {
                    self.refund(rem, budget);
                }
                return Err(err.into());
            }
            out.runs.extend(p.runs);
            out.runs_charged = out.runs_charged.saturating_add(p.runs_charged);
        }
        Ok(out)
    }
}

/// Persistent-pool (`'static`) variant of [`TableBodyRows`] running on [`MorselWorkerPool`] via
/// [`execute_owned`] with zero per-query OS thread spawn/teardown and selective raw column
/// decoding (`MorselBody::used_columns`) directly into worker registers.
pub struct OwnedTableBodyRows {
    pub table: Arc<TableSource>,
    pub body: crate::vdbe::insn::MorselBody,
    pub program: crate::vdbe::Program,
    pub pager: Arc<crate::storage::pager::Pager>,
    pub registers: Vec<(usize, Value)>,
    pub parameters: Vec<Value>,
    pub no_real: Vec<usize>,
    pub want: Option<usize>,
    pub kept: std::sync::atomic::AtomicUsize,
    pub order: Vec<(usize, bool)>,
    pub ran: std::sync::atomic::AtomicU64,
}

impl OwnedTableBodyRows {
    fn as_body_agg(&self) -> TableBodyAggregate<'_> {
        static EMPTY_SHAPE: std::sync::OnceLock<ScanAggregate<'static>> =
            std::sync::OnceLock::new();
        let shape = EMPTY_SHAPE.get_or_init(|| ScanAggregate {
            rows: &[],
            filter: &[],
            group_by: &[],
            aggregates: &[],
            sums: crate::RealSums::Exact,
        });
        TableBodyAggregate {
            table: &self.table,
            body: &self.body,
            program: &self.program,
            pager: &self.pager,
            registers: &self.registers,
            parameters: &self.parameters,
            shape,
            ran: &self.ran,
            direct: None,
            no_real: &self.no_real,
        }
    }

    fn order_spec(&self) -> OrderSpec {
        build_order_spec(
            &self.program,
            &self.body,
            &self.registers,
            &self.order,
            self.want,
        )
    }

    fn row_selective(
        &self,
        body_agg: &TableBodyAggregate<'_>,
        worker: &mut BodyWorker,
        used_cols: &[usize],
        scratch: &mut (RowHeader, crate::vdbe::Register),
        rowid: i64,
        payload: &[u8],
    ) -> Result<bool, MorselError> {
        use crate::vdbe::Register;
        let (header, reg) = scratch;
        header.forget();
        for &col in used_cols {
            let val = self
                .table
                .decode_col_from_header(header, payload, rowid, col, reg)?;
            let target_reg =
                self.body
                    .columns_start
                    .checked_add(col)
                    .ok_or(MorselError::Overflow {
                        what: "a column's register",
                    })?;
            let register =
                worker
                    .state
                    .registers
                    .get_mut(target_reg)
                    .ok_or(MorselError::Corrupt(
                        "the loop body's register is past the program's",
                    ))?;
            *register = Register::Value(val);
            if self.body.reals.contains(&col) {
                crate::vdbe::execute::apply_real_affinity(register);
            }
        }
        *worker
            .state
            .registers
            .get_mut(self.body.rowid)
            .ok_or(MorselError::Corrupt(
                "the loop body's register is past the program's",
            ))? = Register::Value(Value::from_i64(rowid));
        body_agg.passes(worker, self.body.start, self.body.keep)
    }

    pub fn finish(&self, mut partial: BodyRowsPartial) -> Result<Vec<Vec<Value>>, MorselError> {
        let spec = self.order_spec();
        if let Some(heap) = partial.top_n {
            return heap.into_sorted_rows(&spec.keys);
        }
        partial.runs.sort_by_key(|(first, _)| *first);
        let total = partial
            .runs
            .iter()
            .map(|(_, run)| run.len())
            .fold(0usize, usize::saturating_add);
        let take = if spec.keys.is_empty() {
            self.want.map_or(total, |want| want.min(total))
        } else {
            total
        };
        let mut out = Vec::new();
        out.try_reserve_exact(take)?;
        for (_, run) in partial.runs {
            let room = take.saturating_sub(out.len());
            out.extend(run.into_iter().take(room));
        }
        if !spec.keys.is_empty() {
            out.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
        }
        Ok(out)
    }

    pub fn run_mode(
        self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, u64, RunStats), MorselError> {
        let pipe = Arc::new(self);
        let (partial, stats) = execute_owned(Arc::clone(&pipe), mode, costs, budget)?;
        let scanned = pipe.ran.load(std::sync::atomic::Ordering::Relaxed);
        let out = pipe.finish(partial)?;
        Ok((out, scanned, stats))
    }
}

impl Pipeline for OwnedTableBodyRows {
    type Partial = BodyRowsPartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        BodyRowsPartial::default()
    }

    fn done(&self) -> bool {
        self.order.is_empty()
            && self
                .want
                .is_some_and(|want| self.kept.load(std::sync::atomic::Ordering::Relaxed) >= want)
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let body_agg = self.as_body_agg();
        let spec = self.order_spec();
        let BodyRowsPartial {
            runs,
            runs_charged,
            top_n,
            worker,
        } = partial;
        let worker = match worker {
            Some(worker) => worker,
            None => worker.insert(Box::new(body_agg.worker()?)),
        };
        let mut scratch = (
            RowHeader::new(self.table.columns),
            crate::vdbe::Register::Value(Value::Null),
        );
        if let Some(limit) = spec.top_n {
            let heap = top_n.get_or_insert_with(|| TopNHeap::new(limit));
            let mut ran = 0u64;
            let scanned = if let Some(used_cols) = &self.body.used_columns {
                self.table.scan_raw_while(leaves, |rowid, payload| {
                    ran = ran.saturating_add(1);
                    if !self.row_selective(
                        &body_agg,
                        worker,
                        used_cols,
                        &mut scratch,
                        rowid,
                        payload,
                    )? {
                        return Ok(true);
                    }
                    let tie = (0usize, position(rowid)?, 0usize);
                    heap.offer(&spec.keys, &worker.out, tie, budget)?;
                    Ok(true)
                })
            } else {
                self.table.scan(leaves, |rowid, row| {
                    ran = ran.saturating_add(1);
                    if !body_agg.row(worker, rowid, row)? {
                        return Ok(());
                    }
                    let tie = (0usize, position(rowid)?, 0usize);
                    heap.offer(&spec.keys, &worker.out, tie, budget)
                })
            };
            if scanned.is_ok() {
                self.ran
                    .fetch_add(ran, std::sync::atomic::Ordering::Relaxed);
            }
            return scanned;
        }
        let first = leaves.start;
        let mut found: Vec<Vec<Value>> = Vec::new();
        let mut local_charged = 0usize;
        let mut ran = 0u64;
        let scanned = if let Some(used_cols) = &self.body.used_columns {
            self.table.scan_raw_while(leaves, |rowid, payload| {
                ran = ran.saturating_add(1);
                if !self.row_selective(
                    &body_agg,
                    worker,
                    used_cols,
                    &mut scratch,
                    rowid,
                    payload,
                )? {
                    return Ok(true);
                }
                found.try_reserve(1)?;
                let (row_owned, bytes) = kept_charged(&worker.out, budget)?;
                local_charged = local_charged.saturating_add(bytes);
                found.push(row_owned);
                self.kept.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(match self.want {
                    Some(want) if self.order.is_empty() => found.len() < want,
                    _ => true,
                })
            })
        } else {
            self.table.scan_while(leaves, |rowid, row| {
                ran = ran.saturating_add(1);
                if !body_agg.row(worker, rowid, row)? {
                    return Ok(true);
                }
                found.try_reserve(1)?;
                let (row_owned, bytes) = kept_charged(&worker.out, budget)?;
                local_charged = local_charged.saturating_add(bytes);
                found.push(row_owned);
                self.kept.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(match self.want {
                    Some(want) if self.order.is_empty() => found.len() < want,
                    _ => true,
                })
            })
        };
        if scanned.is_ok() {
            self.ran
                .fetch_add(ran, std::sync::atomic::Ordering::Relaxed);
        } else {
            budget.release(local_charged);
        }
        scanned?;
        if !spec.keys.is_empty() {
            found.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
        }
        if let Err(err) = runs.try_reserve(1) {
            budget.release(local_charged);
            return Err(err.into());
        }
        *runs_charged = runs_charged.saturating_add(local_charged);
        runs.push((first, found));
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let spec = self.order_spec();
        if let Some(limit) = spec.top_n {
            let mut heaps = Vec::new();
            if let Some(h) = into.top_n.take() {
                heaps.push(h);
            }
            if let Some(h) = from.top_n {
                heaps.push(h);
            }
            if !heaps.is_empty() {
                into.top_n = Some(TopNHeap::merge_all(heaps, &spec.keys, limit, budget)?);
            }
            return Ok(());
        }
        if let Err(err) = into.runs.try_reserve(from.runs.len()) {
            self.refund(from, budget);
            return Err(err.into());
        }
        into.runs.extend(from.runs);
        into.runs_charged = into.runs_charged.saturating_add(from.runs_charged);
        Ok(())
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        if let Some(heap) = partial.top_n {
            heap.refund(budget);
        }
        budget.release(partial.runs_charged);
    }

    fn combine_all(
        &self,
        partials: Vec<Self::Partial>,
        _workers: usize,
        budget: &MemoryBudget,
    ) -> Result<Self::Partial, MorselError> {
        let spec = self.order_spec();
        if let Some(limit) = spec.top_n {
            let mut heaps = Vec::new();
            if let Err(err) = heaps.try_reserve_exact(partials.len()) {
                for p in partials {
                    self.refund(p, budget);
                }
                return Err(err.into());
            }
            for p in partials {
                budget.release(p.runs_charged);
                if let Some(h) = p.top_n {
                    heaps.push(h);
                }
            }
            let merged = TopNHeap::merge_all(heaps, &spec.keys, limit, budget)?;
            return Ok(BodyRowsPartial {
                runs: Vec::new(),
                runs_charged: 0,
                top_n: Some(merged),
                worker: None,
            });
        }
        let mut out = BodyRowsPartial::default();
        let mut iter = partials.into_iter();
        while let Some(p) = iter.next() {
            if let Err(err) = out.runs.try_reserve(p.runs.len()) {
                self.refund(out, budget);
                self.refund(p, budget);
                for rem in iter {
                    self.refund(rem, budget);
                }
                return Err(err.into());
            }
            out.runs.extend(p.runs);
            out.runs_charged = out.runs_charged.saturating_add(p.runs_charged);
        }
        Ok(out)
    }
}

/// A hash join's probe side read from a table's leaves against a table built once.
pub struct TableProbe<'a> {
    pub table: &'a TableSource,
    pub probe: &'a HashProbe<'a>,
}

/// A worker's matches as (probe rowid, build row), each run tagged with its morsel's first leaf.
pub type TableProbePartial = Vec<(usize, Vec<(i64, usize)>)>;

impl Pipeline for TableProbe<'_> {
    type Partial = TableProbePartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> TableProbePartial {
        Vec::new()
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut TableProbePartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let first = leaves.start;
        let mut found = Vec::new();
        self.table.scan(leaves, |rowid, row| {
            let matches = self.probe.matches(row)?;
            if matches.is_empty() {
                return Ok(());
            }
            budget.charge(std::mem::size_of::<(i64, usize)>().saturating_mul(matches.len()))?;
            found.try_reserve(matches.len())?;
            found.extend(matches.iter().map(|build| (rowid, *build)));
            Ok(())
        })?;
        partial.try_reserve(1)?;
        partial.push((first, found));
        Ok(())
    }

    fn merge(
        &self,
        into: &mut TableProbePartial,
        from: TableProbePartial,
        _budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        into.try_reserve(from.len())?;
        into.extend(from);
        Ok(())
    }
}

impl TableProbe<'_> {
    /// The matches as (probe rowid, build row), in probe-rowid order and each probe row's in build
    /// order, as the serial probe gives them.
    pub fn finish(mut partial: TableProbePartial) -> Result<Vec<(i64, usize)>, MorselError> {
        partial.sort_by_key(|(first, _)| *first);
        let total = partial
            .iter()
            .map(|(_, run)| run.len())
            .fold(0usize, usize::saturating_add);
        let mut out = Vec::new();
        out.try_reserve_exact(total)?;
        for (_, run) in partial {
            out.extend(run);
        }
        Ok(out)
    }

    /// The matches as the switch and the measured costs pick the degree.
    pub fn run_mode(
        &self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<(i64, usize)>, RunStats), MorselError> {
        let (partial, stats) = execute(self, mode, costs, budget)?;
        Ok((Self::finish(partial)?, stats))
    }

    /// The matches at a stated degree, its morsels counted in leaf pages.
    pub fn run_at(
        &self,
        degree: Degree,
        budget: &MemoryBudget,
    ) -> Result<(Vec<(i64, usize)>, RunStats), MorselError> {
        let (partial, stats) = execute_at(self, 0, degree, None, budget)?;
        Ok((Self::finish(partial)?, stats))
    }
}

/// A hash join's build side read from a table's leaves by the workers together (QT.6): each
/// worker keeps the rows of its leaves that pass the filter and whose key holds no NULL, charged
/// to the statement's budget, and scatters their entries by partition; the table is then filled
/// partition by partition ([`Partitioner::fill`]). A refusal is typed: the budget passed
/// ([`MorselError::MemoryBudget`]) sends the statement to its serial loop.
pub struct TableBuild<'a> {
    pub table: &'a TableSource,
    /// Terms over the build table's columns, tested before a row is kept.
    pub filter: &'a [Predicate],
    pub key: &'a [usize],
    pub partitioner: &'a Partitioner,
    /// Keep a row whose key holds a NULL, unscattered (lane qs6-12): an outer join's build row
    /// matches nothing then, and still appears.
    pub keep_unkeyed: bool,
}

/// A worker's run of build rows: its first leaf, the rows it kept, their scattered entries.
pub struct BuildRun {
    first: usize,
    rows: Vec<Vec<Value>>,
    scattered: Scattered,
}

impl Pipeline for TableBuild<'_> {
    type Partial = Vec<BuildRun>;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Vec<BuildRun> {
        Vec::new()
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Vec<BuildRun>,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let first = leaves.start;
        let mut rows: Vec<Vec<Value>> = Vec::new();
        let mut scattered = self.partitioner.empty()?;
        self.table.scan(leaves, |_, row| {
            for term in self.filter {
                if !term.holds(row)? {
                    return Ok(());
                }
            }
            if !self
                .partitioner
                .scatter(row, self.key, rows.len(), &mut scattered, budget)?
                && !self.keep_unkeyed
            {
                return Ok(());
            }
            let bytes = row.iter().fold(
                std::mem::size_of::<Value>().saturating_mul(row.len()),
                |sum, value| {
                    sum.saturating_add(match value {
                        Value::Text(text) => text.as_str().len(),
                        Value::Blob(blob) => blob.len(),
                        _ => 0,
                    })
                },
            );
            budget.charge(bytes)?;
            rows.try_reserve(1)?;
            let mut owned = Vec::new();
            owned.try_reserve_exact(row.len())?;
            owned.extend_from_slice(row);
            rows.push(owned);
            Ok(())
        })?;
        partial.try_reserve(1)?;
        partial.push(BuildRun {
            first,
            rows,
            scattered,
        });
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Vec<BuildRun>,
        from: Vec<BuildRun>,
        _budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        into.try_reserve(from.len())?;
        into.extend(from);
        Ok(())
    }
}

/// What a build did: its scan's run and its fill's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BuildStats {
    pub scan: RunStats,
    pub fill: RunStats,
}

impl TableBuild<'_> {
    /// The kept build rows in rowid order and their table, scanned and filled as the switch and
    /// the measured costs pick the workers.
    pub fn run_mode(
        &self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, PartitionedTable, BuildStats), MorselError> {
        let (runs, scan) = execute(self, mode, costs, budget)?;
        let (rows, table, fill) = self.finish(runs, mode, costs, budget)?;
        Ok((rows, table, BuildStats { scan, fill }))
    }

    /// The same at a stated degree for the scan (the fill runs serially): a test's fixed machine.
    pub fn run_at(
        &self,
        degree: Degree,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, PartitionedTable, BuildStats), MorselError> {
        let (runs, scan) = execute_at(self, 0, degree, None, budget)?;
        let mut costs = MachineCosts::stated(std::num::NonZeroUsize::MIN, 0.0, 0.0);
        let (rows, table, fill) = self.finish(runs, ParallelMode::Off, &mut costs, budget)?;
        Ok((rows, table, BuildStats { scan, fill }))
    }

    /// Puts the runs in leaf order, numbers their rows from there, and fills the table.
    fn finish(
        &self,
        mut runs: Vec<BuildRun>,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, PartitionedTable, RunStats), MorselError> {
        runs.sort_by_key(|run| run.first);
        let total = runs
            .iter()
            .map(|run| run.rows.len())
            .fold(0usize, usize::saturating_add);
        let mut rows = Vec::new();
        rows.try_reserve_exact(total)?;
        let mut offsets = Vec::new();
        offsets.try_reserve_exact(runs.len())?;
        let mut scattered = Vec::new();
        scattered.try_reserve_exact(runs.len())?;
        for run in runs {
            offsets.push(rows.len());
            rows.extend(run.rows);
            scattered.push(run.scattered);
        }
        let (table, stats) = self
            .partitioner
            .fill(scattered, &offsets, mode, costs, budget)?;
        Ok((rows, table, stats))
    }
}

/// Owned `'static` build-side row collector for [`TableJoinDirectAggregate`]: filters raw leaf
/// records before decoding non-filter columns and skips `Partitioner`/`PartitionedTable` work.
pub struct OwnedTableRows {
    pub table: Arc<TableSource>,
    pub filter: Vec<Predicate>,
    pub key: Vec<usize>,
    pub keep_unkeyed: bool,
}

#[derive(Default)]
pub struct RowsRun {
    runs: Vec<(usize, Vec<Vec<Value>>)>,
    charged: usize,
}

impl Pipeline for OwnedTableRows {
    type Partial = RowsRun;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        RowsRun::default()
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let mut filter_cols: Vec<usize> = Vec::new();
        for pred in &self.filter {
            let col = match pred {
                Predicate::Compare { column, .. }
                | Predicate::IsNull { column }
                | Predicate::NotNull { column }
                | Predicate::Truthy { column }
                | Predicate::Parameter { column, .. } => *column,
            };
            if col < self.table.columns {
                filter_cols.push(col);
            }
        }
        filter_cols.sort_unstable();
        filter_cols.dedup();

        let first = leaves.start;
        let mut rows: Vec<Vec<Value>> = Vec::new();
        let mut local_charged = 0usize;
        let mut filter_row: Vec<Value> = Vec::new();
        if !filter_cols.is_empty() {
            filter_row.try_reserve_exact(self.table.columns)?;
            filter_row.resize(self.table.columns, Value::Null);
        }
        let mut header = RowHeader::new(self.table.columns);
        let mut reg = crate::vdbe::Register::Value(Value::Null);

        let res = self.table.scan_raw_while(leaves, |rowid, payload| {
            header.forget();
            if !filter_cols.is_empty() {
                for &col in &filter_cols {
                    let val = self.table.decode_col_from_header(
                        &mut header,
                        payload,
                        rowid,
                        col,
                        &mut reg,
                    )?;
                    let slot = filter_row.get_mut(col).ok_or(MorselError::NoColumn {
                        column: col,
                        width: self.table.columns,
                    })?;
                    *slot = val;
                }
                for term in &self.filter {
                    if !term.holds(&filter_row)? {
                        return Ok(true);
                    }
                }
            }
            let mut full_row = Vec::new();
            full_row.try_reserve_exact(self.table.columns)?;
            for col in 0..self.table.columns {
                let val = if filter_cols.binary_search(&col).is_ok() {
                    filter_row.get(col).cloned().unwrap_or(Value::Null)
                } else {
                    self.table
                        .decode_col_from_header(&mut header, payload, rowid, col, &mut reg)?
                };
                full_row.push(val);
            }
            if !self.keep_unkeyed {
                for &kcol in &self.key {
                    let v = full_row.get(kcol).ok_or(MorselError::NoColumn {
                        column: kcol,
                        width: self.table.columns,
                    })?;
                    if matches!(v, Value::Null) {
                        return Ok(true);
                    }
                }
            }
            let bytes = full_row.iter().fold(
                std::mem::size_of::<Value>().saturating_mul(full_row.len()),
                |sum, value| {
                    sum.saturating_add(match value {
                        Value::Text(text) => text.as_str().len(),
                        Value::Blob(blob) => blob.len(),
                        _ => 0,
                    })
                },
            );
            budget.charge(bytes)?;
            local_charged = local_charged.saturating_add(bytes);
            rows.try_reserve(1)?;
            rows.push(full_row);
            Ok(true)
        });
        if let Err(err) = res {
            budget.release(local_charged);
            return Err(err);
        }
        if let Err(err) = partial.runs.try_reserve(1) {
            budget.release(local_charged);
            return Err(err.into());
        }
        partial.charged = partial.charged.saturating_add(local_charged);
        partial.runs.push((first, rows));
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        if let Err(err) = into.runs.try_reserve(from.runs.len()) {
            self.refund(from, budget);
            return Err(err.into());
        }
        into.runs.extend(from.runs);
        into.charged = into.charged.saturating_add(from.charged);
        Ok(())
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        budget.release(partial.charged);
    }
}

impl OwnedTableRows {
    pub fn run_mode(
        self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<Vec<Vec<Value>>, MorselError> {
        let pipe = Arc::new(self);
        let (mut collected, _) = execute_owned(pipe, mode, costs, budget)?;
        collected.runs.sort_unstable_by_key(|(first, _)| *first);
        let total_rows: usize = collected.runs.iter().map(|(_, r)| r.len()).sum();
        let mut out = Vec::new();
        out.try_reserve_exact(total_rows)?;
        for (_, mut run_rows) in collected.runs {
            out.append(&mut run_rows);
        }
        Ok(out)
    }
}

/// Owned `'static` [`TableBuild`] executed on the persistent morsel worker pool.
pub struct OwnedTableBuild {
    pub table: Arc<TableSource>,
    pub filter: Vec<Predicate>,
    pub key: Vec<usize>,
    pub partitioner: Partitioner,
    pub keep_unkeyed: bool,
}

impl Pipeline for OwnedTableBuild {
    type Partial = Vec<BuildRun>;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Vec<BuildRun> {
        Vec::new()
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Vec<BuildRun>,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        TableBuild {
            table: &self.table,
            filter: &self.filter,
            key: &self.key,
            partitioner: &self.partitioner,
            keep_unkeyed: self.keep_unkeyed,
        }
        .run(leaves, partial, budget)
    }

    fn merge(
        &self,
        into: &mut Vec<BuildRun>,
        from: Vec<BuildRun>,
        _budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        into.try_reserve(from.len())?;
        into.extend(from);
        Ok(())
    }
}

impl OwnedTableBuild {
    pub fn run_mode(
        self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, PartitionedTable, BuildStats), MorselError> {
        let pipe = Arc::new(self);
        let (runs, scan) = execute_owned(Arc::clone(&pipe), mode, costs, budget)?;
        let borrowed = TableBuild {
            table: &pipe.table,
            filter: &pipe.filter,
            key: &pipe.key,
            partitioner: &pipe.partitioner,
            keep_unkeyed: pipe.keep_unkeyed,
        };
        let (rows, table, fill) = borrowed.finish(runs, mode, costs, budget)?;
        Ok((rows, table, BuildStats { scan, fill }))
    }
}

/// One link of a join's chain of hash tables (QT.6, lane qs6-10): the table, keyed by places in
/// the row joined before it (the probe row's columns, then each earlier link's build row's), and
/// the build rows it numbers.
pub struct JoinStage<'a> {
    pub probe: HashProbe<'a>,
    pub rows: Vec<Vec<Value>>,
    /// A link read by a rowid seek per joined row instead of its hash table (lane qs6-16,
    /// `SearchedLinks::Seek`); `probe` and `rows` are then empty. Inner joins only.
    pub seek: Option<SeekLink>,
}

/// A link read by a seek per joined row (lane qs6-16): its table's row whose rowid is the joined
/// row's value at `rowid_at`, a match when its other key pairs are equal as the hash table's keys
/// are (`key_part`: no NULL matches, an integral REAL is its INTEGER) and its own terms hold. A
/// rowid is unique, so a joined row has one match at most.
pub struct SeekLink {
    pub table: TableSource,
    pub rowid_at: usize,
    /// The other key pairs: a place in the joined row and the link's column.
    pub also: Vec<(usize, usize)>,
    pub filter: Vec<Predicate>,
}

/// A worker's cursor and row for each seek link of a chain, by the link's place (lane qs6-16).
pub struct SeekSlot {
    cursor: Option<TableCursor>,
    row: Vec<Value>,
}

/// One empty slot per link of `stages`.
fn seek_slots(stages: &[JoinStage<'_>]) -> Result<Vec<SeekSlot>, MorselError> {
    let mut slots = Vec::new();
    slots.try_reserve_exact(stages.len())?;
    slots.extend(stages.iter().map(|_| SeekSlot {
        cursor: None,
        row: Vec::new(),
    }));
    Ok(slots)
}

const ONE_MATCH: &[usize] = &[0];
const NO_MATCH: &[usize] = &[];

impl SeekLink {
    /// Whether the joined row `joined` has its match, read into `slot.row`.
    fn find(&self, slot: &mut SeekSlot, joined: &[Value]) -> Result<bool, MorselError> {
        let sought = joined.get(self.rowid_at).ok_or(MorselError::NoColumn {
            column: self.rowid_at,
            width: joined.len(),
        })?;
        let KeyPart::Int(rowid) = key_part(sought) else {
            return Ok(false);
        };
        let cursor = slot.cursor.get_or_insert_with(|| self.table.cursor());
        if !self.table.seek_row(cursor, rowid, &mut slot.row)? {
            return Ok(false);
        }
        for (at, column) in &self.also {
            let (Some(a), Some(b)) = (joined.get(*at), slot.row.get(*column)) else {
                return Err(MorselError::NoColumn {
                    column: *column,
                    width: slot.row.len(),
                });
            };
            let a = key_part(a);
            if matches!(a, KeyPart::Null) || a != key_part(b) {
                return Ok(false);
            }
        }
        for term in &self.filter {
            if !term.holds(&slot.row)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// The matches of link `level` (`stage`) for the joined row so far: its hash table's, or its
/// seek's one (lane qs6-16).
fn stage_matches<'s>(
    stage: &'s JoinStage<'_>,
    level: usize,
    joined: &[Value],
    seeks: &mut [SeekSlot],
) -> Result<&'s [usize], MorselError> {
    let Some(link) = &stage.seek else {
        return stage.probe.matches(joined);
    };
    let slot = seeks.get_mut(level).ok_or(MorselError::Overflow {
        what: "a join's seek link",
    })?;
    Ok(if link.find(slot, joined)? {
        ONE_MATCH
    } else {
        NO_MATCH
    })
}

/// A link's place in a probe row's walk through the chain: its matches, the next one to take, and
/// the joined row's length before the link's build row.
type Step<'s> = (&'s [usize], usize, usize);

/// Calls `visit` with each joined row the probe row `row` makes through the chain `stages`, depth
/// first: the first link's matches in build order, each one's matches in the next link, and so on.
/// The walk is an explicit stack as deep as the chain, no recursion; `joined` and `walk` are the
/// worker's, reused from row to row.
fn each_joined<'s>(
    stages: &'s [JoinStage<'_>],
    row: &[Value],
    joined: &mut Vec<Value>,
    (walk, seeks): (&mut Vec<Step<'s>>, &mut [SeekSlot]),
    mut visit: impl FnMut(&[Value]) -> Result<(), MorselError>,
) -> Result<(), MorselError> {
    joined.clear();
    joined.try_reserve(row.len())?;
    joined.extend_from_slice(row);
    walk.clear();
    let Some(first) = stages.first() else {
        return visit(joined);
    };
    walk.try_reserve(stages.len())?;
    walk.push((stage_matches(first, 0, joined, seeks)?, 0, joined.len()));
    while let Some(top) = walk.last_mut() {
        let (matches, next, base) = *top;
        let Some(build) = matches.get(next) else {
            walk.pop();
            continue;
        };
        top.1 = next.saturating_add(1);
        let level = walk.len().saturating_sub(1);
        let stage = stages.get(level).ok_or(MorselError::Overflow {
            what: "a join's link",
        })?;
        // A seek link's one match is the row its slot holds (lane qs6-16).
        let build_row = match &stage.seek {
            None => stage.rows.get(*build).map(Vec::as_slice),
            Some(_) => seeks.get(level).map(|slot| slot.row.as_slice()),
        }
        .ok_or(MorselError::Overflow {
            what: "a match's build row",
        })?;
        joined.truncate(base);
        joined.try_reserve(build_row.len())?;
        joined.extend_from_slice(build_row);
        let deeper = level.saturating_add(1);
        match stages.get(deeper) {
            None => visit(joined)?,
            Some(link) => {
                let found = stage_matches(link, deeper, joined, seeks)?;
                walk.push((found, 0, joined.len()));
            }
        }
    }
    Ok(())
}

/// Calls `visit` with each joined row the probe row `row` makes, as [`each_joined`] does. With
/// `pad_last` (lane qs6-13, a LEFT join among more than two tables: the last link's columns), each
/// joined row of the links before the last is probed in the last link; `visit` says whether a
/// joined row matched (passed the ON terms), and a row of the others that no match passed, or that
/// has none, is visited once more padded with NULLs for the last link's columns (`padded` true).
/// The scratch rows and the walk are the worker's, reused from row to row.
#[allow(clippy::type_complexity)]
fn each_row<'s>(
    stages: &'s [JoinStage<'_>],
    pad_last: Option<usize>,
    row: &[Value],
    (joined, last_row, walk, seeks): (
        &mut Vec<Value>,
        &mut Vec<Value>,
        &mut Vec<Step<'s>>,
        &mut [SeekSlot],
    ),
    mut visit: impl FnMut(&[Value], bool) -> Result<bool, MorselError>,
) -> Result<(), MorselError> {
    let (Some(width), Some((last, before))) = (pad_last, stages.split_last()) else {
        return each_joined(stages, row, joined, (walk, seeks), |joined| {
            visit(joined, false).map(|_| ())
        });
    };
    // The padded last link is a hash link: a seek link is an inner join's only (lane qs6-16).
    if last.seek.is_some() {
        return Err(MorselError::Corrupt("a padded link read by a seek"));
    }
    each_joined(before, row, joined, (walk, seeks), |prefix| {
        let mut matched = false;
        for build in last.probe.matches(prefix)? {
            let build_row = last.rows.get(*build).ok_or(MorselError::Overflow {
                what: "a match's build row",
            })?;
            last_row.clear();
            last_row.try_reserve(prefix.len().saturating_add(build_row.len()))?;
            last_row.extend_from_slice(prefix);
            last_row.extend_from_slice(build_row);
            matched |= visit(last_row, false)?;
        }
        if !matched {
            let padded = prefix.len().saturating_add(width);
            last_row.clear();
            last_row.try_reserve(padded)?;
            last_row.extend_from_slice(prefix);
            last_row.resize(padded, Value::Null);
            visit(last_row, true)?;
        }
        Ok(())
    })
}

/// A join's probe side read from a table's leaves, each joined row (the probe row's columns, then
/// each link's build row's) run through the copy of the serial loop's body (lane qs6-12): its
/// filter terms the hash keys and the tables' own `Predicate`s don't hold, its GROUP BY values and
/// aggregate inputs, any expression the serial loop takes. The rows the body keeps fold into the
/// worker's partial aggregates. The probe through the chain and the body are one loop, run by
/// every worker over its own leaves (QT.6).
pub struct TableJoinAggregate<'a> {
    pub table: &'a TableSource,
    /// Terms over the probe row alone, tested before it is probed.
    pub probe_filter: &'a [Predicate],
    /// The chain of hash tables, one link per build side.
    pub stages: &'a [JoinStage<'a>],
    /// The loop body over a joined row, its columns written from `columns_start` on, and the
    /// grouping and aggregates over its outputs.
    pub body: &'a TableBodyAggregate<'a>,
    /// A LEFT join among more than two tables (lane qs6-13, `MorselOuter::LeftLink`): the last
    /// link's columns, the padded table's.
    pub pad_last: Option<usize>,
}

impl Pipeline for TableJoinAggregate<'_> {
    type Partial = BodyPartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        BodyPartial {
            aggregate: self.body.shape.empty(),
            worker: None,
        }
    }

    fn empty_for(&self, workers: usize, budget: &MemoryBudget) -> Self::Partial {
        BodyPartial {
            aggregate: self.body.shape.empty_for_workers(workers, budget),
            worker: None,
        }
    }

    fn prepare_worker(&self, partial: &mut Self::Partial, workers: usize, budget: &MemoryBudget) {
        self.body
            .shape
            .configure_partial(&mut partial.aggregate, workers, budget);
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let BodyPartial { aggregate, worker } = partial;
        let worker = match worker {
            Some(worker) => worker,
            None => worker.insert(Box::new(self.body.worker()?)),
        };
        let mut joined: Vec<Value> = Vec::new();
        let mut last: Vec<Value> = Vec::new();
        let mut walk = Vec::new();
        let mut seeks = seek_slots(self.stages)?;
        let mut ran = 0u64;
        let scanned = self.table.scan(leaves, |rowid, row| {
            for term in self.probe_filter {
                if !term.holds(row)? {
                    return Ok(());
                }
            }
            // A probe row's joined rows share its place: a value the body's outputs could tie
            // on and still differ in (a REAL beside an INTEGER) sends the statement to the serial
            // loop (`MorselBody::no_real`), so a tie among them is no choice.
            each_row(
                self.stages,
                self.pad_last,
                row,
                (&mut joined, &mut last, &mut walk, seeks.as_mut_slice()),
                |joined, padded| {
                    ran = ran.saturating_add(1);
                    let (matched, passed) =
                        self.body
                            .joined_row(worker, rowid, joined, self.pad_last, padded)?;
                    if passed {
                        self.body
                            .shape
                            .fold(&worker.out, position(rowid)?, aggregate, budget)?;
                    }
                    Ok(matched)
                },
            )
        });
        if scanned.is_ok() {
            self.body
                .ran
                .fetch_add(ran, std::sync::atomic::Ordering::Relaxed);
        }
        scanned
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        self.body
            .shape
            .merge(&mut into.aggregate, from.aggregate, budget)
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        partial.aggregate.refund(budget);
    }

    fn combine_all(
        &self,
        partials: Vec<Self::Partial>,
        workers: usize,
        budget: &MemoryBudget,
    ) -> Result<Self::Partial, MorselError> {
        let mut aggs = Vec::new();
        if let Err(err) = aggs.try_reserve_exact(partials.len()) {
            for p in partials {
                p.aggregate.refund(budget);
            }
            return Err(err.into());
        }
        for p in partials {
            aggs.push(p.aggregate);
        }
        let aggregate = self.body.shape.combine_partials(aggs, workers, budget)?;
        Ok(BodyPartial {
            aggregate,
            worker: None,
        })
    }
}

impl TableJoinAggregate<'_> {
    /// The answer as the switch and the measured costs pick the degree.
    pub fn run_mode(
        &self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, RunStats), MorselError> {
        let (partial, stats) = execute(self, mode, costs, budget)?;
        Ok((self.body.shape.finish_unordered(partial.aggregate)?, stats))
    }
}

/// A hash join's rows, no aggregates (QT.6): each worker probes its own leaves, runs each joined
/// row through the copy of the serial loop's body (lane qs6-12) and keeps the outputs of the rows
/// it passes (the result columns, then the ORDER BY keys); with ORDER BY each worker sorts its
/// morsel's rows, and the runs are merged in leaf order by a stable merge, so rows equal under the
/// ORDER BY keys keep the serial loop's probe order. Without ORDER BY the runs are concatenated in
/// leaf order: probe-row order, each probe row's matches in build order.
pub struct TableJoinRows<'a> {
    pub table: &'a TableSource,
    /// Terms over the probe row alone, tested before it is probed.
    pub probe_filter: &'a [Predicate],
    /// The chain of hash tables, one link per build side.
    pub stages: &'a [JoinStage<'a>],
    /// The loop body over a joined row; its outputs are the output row.
    pub body: &'a TableBodyAggregate<'a>,
    /// As [`TableJoinAggregate::pad_last`].
    pub pad_last: Option<usize>,
    /// The sort keys: each one's place in the output row, and whether it descends.
    pub order: &'a [(usize, bool)],
}

/// A worker's output rows, each run tagged with its morsel's first leaf, optional bounded Top-N
/// heap under `ORDER BY ... LIMIT`, and the worker that runs the body.
#[derive(Default)]
pub struct JoinRowsPartial {
    runs: Vec<(usize, Vec<Vec<Value>>)>,
    runs_charged: usize,
    top_n: Option<TopNHeap>,
    worker: Option<Box<BodyWorker>>,
}

impl TableJoinRows<'_> {
    fn order_spec(&self) -> OrderSpec {
        build_order_spec(
            self.body.program,
            self.body.body,
            self.body.registers,
            self.order,
            None,
        )
    }

    /// The rows in leaf order, sorted when the query asks (or merged from bounded Top-N heaps).
    pub fn finish(&self, mut partial: JoinRowsPartial) -> Result<Vec<Vec<Value>>, MorselError> {
        let spec = self.order_spec();
        if let Some(heap) = partial.top_n {
            return heap.into_sorted_rows(&spec.keys);
        }
        partial.runs.sort_by_key(|(first, _)| *first);
        let total = partial
            .runs
            .iter()
            .map(|(_, run)| run.len())
            .fold(0usize, usize::saturating_add);
        let mut out = Vec::new();
        out.try_reserve_exact(total)?;
        for (_, run) in partial.runs {
            out.extend(run);
        }
        if !spec.keys.is_empty() {
            out.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
        }
        Ok(out)
    }

    /// The rows as the switch and the measured costs pick the degree.
    pub fn run_mode(
        &self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, RunStats), MorselError> {
        let (partial, stats) = execute(self, mode, costs, budget)?;
        Ok((self.finish(partial)?, stats))
    }
}

impl Pipeline for TableJoinRows<'_> {
    type Partial = JoinRowsPartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> JoinRowsPartial {
        JoinRowsPartial::default()
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut JoinRowsPartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let spec = self.order_spec();
        let JoinRowsPartial {
            runs,
            runs_charged,
            top_n,
            worker,
        } = partial;
        let worker = match worker {
            Some(worker) => worker,
            None => worker.insert(Box::new(self.body.worker()?)),
        };
        let first = leaves.start;
        let mut found: Vec<Vec<Value>> = Vec::new();
        let mut local_charged = 0usize;
        let mut joined: Vec<Value> = Vec::new();
        let mut last: Vec<Value> = Vec::new();
        let mut walk = Vec::new();
        let mut seeks = seek_slots(self.stages)?;
        let mut ran = 0u64;
        let mut seq = 0usize;
        let mut heap = spec
            .top_n
            .map(|limit| top_n.take().unwrap_or_else(|| TopNHeap::new(limit)));
        let scanned = self.table.scan(leaves, |rowid, row| {
            for term in self.probe_filter {
                if !term.holds(row)? {
                    return Ok(());
                }
            }
            each_row(
                self.stages,
                self.pad_last,
                row,
                (&mut joined, &mut last, &mut walk, seeks.as_mut_slice()),
                |joined, padded| {
                    ran = ran.saturating_add(1);
                    let (matched, passed) =
                        self.body
                            .joined_row(worker, rowid, joined, self.pad_last, padded)?;
                    if passed {
                        if let Some(h) = heap.as_mut() {
                            let tie = (0usize, first, seq);
                            seq = seq.saturating_add(1);
                            h.offer(&spec.keys, &worker.out, tie, budget)?;
                        } else {
                            found.try_reserve(1)?;
                            let (row_owned, bytes) = kept_charged(&worker.out, budget)?;
                            local_charged = local_charged.saturating_add(bytes);
                            found.push(row_owned);
                        }
                    }
                    Ok(matched)
                },
            )
        });
        if let Some(h) = heap {
            *top_n = Some(h);
        }
        if scanned.is_ok() {
            self.body
                .ran
                .fetch_add(ran, std::sync::atomic::Ordering::Relaxed);
        } else {
            budget.release(local_charged);
        }
        scanned?;
        if spec.top_n.is_some() {
            return Ok(());
        }
        if !spec.keys.is_empty() {
            found.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
        }
        if let Err(err) = runs.try_reserve(1) {
            budget.release(local_charged);
            return Err(err.into());
        }
        *runs_charged = runs_charged.saturating_add(local_charged);
        runs.push((first, found));
        Ok(())
    }

    fn merge(
        &self,
        into: &mut JoinRowsPartial,
        from: JoinRowsPartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let spec = self.order_spec();
        if let Some(limit) = spec.top_n {
            let mut heaps = Vec::new();
            if let Some(h) = into.top_n.take() {
                heaps.push(h);
            }
            if let Some(h) = from.top_n {
                heaps.push(h);
            }
            if !heaps.is_empty() {
                into.top_n = Some(TopNHeap::merge_all(heaps, &spec.keys, limit, budget)?);
            }
            return Ok(());
        }
        if let Err(err) = into.runs.try_reserve(from.runs.len()) {
            self.refund(from, budget);
            return Err(err.into());
        }
        into.runs.extend(from.runs);
        into.runs_charged = into.runs_charged.saturating_add(from.runs_charged);
        Ok(())
    }

    fn refund(&self, partial: JoinRowsPartial, budget: &MemoryBudget) {
        if let Some(heap) = partial.top_n {
            heap.refund(budget);
        }
        budget.release(partial.runs_charged);
    }

    fn combine_all(
        &self,
        partials: Vec<JoinRowsPartial>,
        _workers: usize,
        budget: &MemoryBudget,
    ) -> Result<JoinRowsPartial, MorselError> {
        let spec = self.order_spec();
        if let Some(limit) = spec.top_n {
            let mut heaps = Vec::new();
            if let Err(err) = heaps.try_reserve_exact(partials.len()) {
                for p in partials {
                    self.refund(p, budget);
                }
                return Err(err.into());
            }
            for p in partials {
                budget.release(p.runs_charged);
                if let Some(h) = p.top_n {
                    heaps.push(h);
                }
            }
            let merged = TopNHeap::merge_all(heaps, &spec.keys, limit, budget)?;
            return Ok(JoinRowsPartial {
                runs: Vec::new(),
                runs_charged: 0,
                top_n: Some(merged),
                worker: None,
            });
        }
        let mut out = JoinRowsPartial::default();
        let mut iter = partials.into_iter();
        while let Some(p) = iter.next() {
            if let Err(err) = out.runs.try_reserve(p.runs.len()) {
                self.refund(out, budget);
                self.refund(p, budget);
                for rem in iter {
                    self.refund(rem, budget);
                }
                return Err(err.into());
            }
            out.runs.extend(p.runs);
            out.runs_charged = out.runs_charged.saturating_add(p.runs_charged);
        }
        Ok(out)
    }
}

/// Amphora (QT.6, lane qs6-15): what the outer joins on morsels did, by orientation
/// ([`crate::OuterJoinProbe`]), for the measurements that decide between them: the rows each way
/// of padding padded, the bitmaps' size, and the statements each path ran. Counted per morsel,
/// added once per morsel; a statement's share is the difference across it.
#[derive(Debug, Default)]
pub struct OuterCounters {
    /// Rows padded during the walk: a row of the tables before a link that keeps them that no
    /// match passed (the chain's LEFT and FULL links), or a FULL join's probe row that matched
    /// nothing (two tables).
    pub walk_pads: std::sync::atomic::AtomicU64,
    /// Build rows padded once the bitmaps merged: rows of a table the join keeps that no row
    /// matched.
    pub bitmap_pads: std::sync::atomic::AtomicU64,
    /// The bitmap words the workers sized, a word per 64 build rows per worker per phase: what
    /// marking in a bitmap holds.
    pub bitmap_words: std::sync::atomic::AtomicU64,
    /// Statements whose outer join of two tables probed the table it pads ([`TableOuterJoin`]).
    pub padded_probes: std::sync::atomic::AtomicU64,
    /// Statements run as a chain in the FROM clause's order ([`TableChain`]), a two-table outer
    /// join that probes its kept table among them.
    pub chains: std::sync::atomic::AtomicU64,
    /// The bytes the outer-join statements charged to their memory budgets, summed (lane qs6-16):
    /// the hash tables, the bitmaps and the partials. A budget is charged and never credited back
    /// within its statement, so a statement's charge is all it held at once at most.
    pub charged_bytes: std::sync::atomic::AtomicU64,
    /// The most bytes any one outer-join statement charged (lane qs6-16); a reader may store 0 to
    /// start a fresh maximum.
    pub charged_peak: std::sync::atomic::AtomicU64,
}

impl OuterCounters {
    fn add(counter: &std::sync::atomic::AtomicU64, by: u64) {
        if by > 0 {
            counter.fetch_add(by, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// An outer join of two tables on morsels (lane qs6-12): the probe is the table the join pads with
/// NULLs, its one link the table whose every row appears. Each worker probes its own leaves; a
/// joined row that passes the ON terms (the body from `MorselBody::on`) matched, and its build row
/// is marked in the worker's own bitmap; it then runs the rest of the body (the WHERE terms, the
/// outputs). A FULL join's probe row that matched nothing comes out padded with NULLs for the
/// build's side. Once every probe morsel ran, the bitmaps are merged (`merge`, an OR), and the
/// build rows no worker marked run the body padded with NULLs for the probe's side
/// ([`TableOuterRest`], in morsels of build rows).
pub struct TableOuterJoin<'a> {
    pub table: &'a TableSource,
    /// Terms over the probe row alone, tested before it is probed (a LEFT join's ON terms on it).
    pub probe_filter: &'a [Predicate],
    /// The link: the build table's hash table and rows, every row kept, a NULL key's too.
    pub stage: &'a JoinStage<'a>,
    /// The probe's and the build's widths, the NULLs a padded row takes for each.
    pub probe_columns: usize,
    pub build_columns: usize,
    pub kind: MorselOuter,
    /// The loop body over a joined row, and the grouping and aggregates over its outputs.
    pub body: &'a TableBodyAggregate<'a>,
    /// A join's rows: the sort keys, each one's place in the output row and whether it descends.
    pub order: &'a [(usize, bool)],
    /// What the orientations did (lane qs6-15).
    pub counts: &'a OuterCounters,
}

/// The partial of [`TableOuterJoin`] and [`TableOuterRest`]: the aggregates, or the output rows
/// tagged with their morsel's first leaf or build row; the build rows matched, a bit per row; and
/// the worker that runs the body.
#[derive(Default)]
pub struct OuterPartial {
    aggregate: super::morsel::AggregatePartial,
    runs: Vec<(usize, Vec<Vec<Value>>)>,
    matched: Vec<u64>,
    worker: Option<Box<BodyWorker>>,
}

/// A build row's word and bit in a matched-row bitmap.
fn matched_bit(row: usize) -> Result<(usize, u64), MorselError> {
    let word = row.checked_div(64).ok_or(MorselError::Overflow {
        what: "a matched row's word",
    })?;
    let shift = row
        .checked_rem(64)
        .and_then(|bit| u32::try_from(bit).ok())
        .and_then(|bit| 1u64.checked_shl(bit))
        .ok_or(MorselError::Overflow {
            what: "a matched row's bit",
        })?;
    Ok((word, shift))
}

impl TableOuterJoin<'_> {
    /// Keeps the body's outputs: folded into the aggregates, or as an output row.
    fn keep(
        &self,
        out: &[Value],
        position: usize,
        aggregate: &mut super::morsel::AggregatePartial,
        found: &mut Vec<Vec<Value>>,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        if self.body.body.rows {
            found.try_reserve(1)?;
            found.push(kept(out, budget)?);
            Ok(())
        } else {
            self.body.shape.fold(out, position, aggregate, budget)
        }
    }

    /// Merges what the padded build rows gave into what the probe gave.
    fn merge_into(
        &self,
        into: &mut OuterPartial,
        from: OuterPartial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        self.body
            .shape
            .merge(&mut into.aggregate, from.aggregate, budget)?;
        into.runs.try_reserve(from.runs.len())?;
        into.runs.extend(from.runs);
        Ok(())
    }

    /// The answer: the probe's morsels, then the build rows no probe row matched, as the switch
    /// and the measured costs pick the degree of each.
    pub fn run_mode(
        &self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, RunStats), MorselError> {
        let (mut probed, stats) = execute(self, mode, costs, budget)?;
        let matched = std::mem::take(&mut probed.matched);
        let rest = TableOuterRest {
            join: self,
            matched: &matched,
        };
        let (padded, _) = execute(&rest, mode, costs, budget)?;
        if !self.body.body.rows {
            self.body
                .shape
                .merge(&mut probed.aggregate, padded.aggregate, budget)?;
            return Ok((self.body.shape.finish_unordered(probed.aggregate)?, stats));
        }
        // The probe's rows in leaf order, then the padded build rows in build order.
        let spec = build_order_spec(
            self.body.program,
            self.body.body,
            self.body.registers,
            self.order,
            None,
        );
        probed.runs.sort_by_key(|(first, _)| *first);
        let mut tail = padded.runs;
        tail.sort_by_key(|(first, _)| *first);
        let total = probed
            .runs
            .iter()
            .chain(tail.iter())
            .map(|(_, run)| run.len())
            .fold(0usize, usize::saturating_add);
        let mut out = Vec::new();
        out.try_reserve_exact(total)?;
        for (_, run) in probed.runs.into_iter().chain(tail) {
            out.extend(run);
        }
        if !spec.keys.is_empty() {
            out.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
            if let Some(limit) = spec.top_n {
                out.truncate(limit);
            }
        }
        Ok((out, stats))
    }
}

impl Pipeline for TableOuterJoin<'_> {
    type Partial = OuterPartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        OuterPartial::default()
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let OuterPartial {
            aggregate,
            runs,
            matched,
            worker,
        } = partial;
        let worker = match worker {
            Some(worker) => worker,
            None => worker.insert(Box::new(self.body.worker()?)),
        };
        // The worker's bitmap, a bit per build row, charged to the statement's budget.
        let words = self.stage.rows.len().div_ceil(64);
        if matched.len() < words {
            budget.charge(words.saturating_mul(std::mem::size_of::<u64>()))?;
            matched.try_reserve_exact(words)?;
            matched.resize(words, 0);
            OuterCounters::add(
                &self.counts.bitmap_words,
                u64::try_from(words).unwrap_or(u64::MAX),
            );
        }
        let full = self.kind == MorselOuter::Full;
        let first = leaves.start;
        let mut found: Vec<Vec<Value>> = Vec::new();
        let mut joined: Vec<Value> = Vec::new();
        let mut ran = 0u64;
        let mut pads = 0u64;
        let scanned = self.table.scan(leaves, |rowid, row| {
            for term in self.probe_filter {
                if !term.holds(row)? {
                    return Ok(());
                }
            }
            let mut any = false;
            for build in self.stage.probe.matches(row)? {
                let build_row = self.stage.rows.get(*build).ok_or(MorselError::Overflow {
                    what: "a match's build row",
                })?;
                joined.clear();
                joined.try_reserve(row.len().saturating_add(build_row.len()))?;
                joined.extend_from_slice(row);
                joined.extend_from_slice(build_row);
                ran = ran.saturating_add(1);
                let (hit, passed) = self.body.on_row(worker, Some(rowid), &joined)?;
                if hit {
                    any = true;
                    let (word, bit) = matched_bit(*build)?;
                    let at = matched.get_mut(word).ok_or(MorselError::Overflow {
                        what: "a matched row's word",
                    })?;
                    *at |= bit;
                }
                if passed {
                    self.keep(&worker.out, position(rowid)?, aggregate, &mut found, budget)?;
                }
            }
            // A FULL join's probe row that matched nothing, padded with the build's NULLs.
            if full && !any {
                joined.clear();
                joined.try_reserve(row.len().saturating_add(self.build_columns))?;
                joined.extend_from_slice(row);
                joined.resize(row.len().saturating_add(self.build_columns), Value::Null);
                ran = ran.saturating_add(1);
                pads = pads.saturating_add(1);
                if self.body.padded_row(worker, Some(rowid), &joined)? {
                    self.keep(&worker.out, position(rowid)?, aggregate, &mut found, budget)?;
                }
            }
            Ok(())
        });
        if scanned.is_ok() {
            self.body
                .ran
                .fetch_add(ran, std::sync::atomic::Ordering::Relaxed);
            OuterCounters::add(&self.counts.walk_pads, pads);
        }
        scanned?;
        if !self.order.is_empty() {
            let spec = build_order_spec(
                self.body.program,
                self.body.body,
                self.body.registers,
                self.order,
                None,
            );
            found.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
        }
        runs.try_reserve(1)?;
        runs.push((first, found));
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        mut from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        // The matched-row bitmaps merge by OR: a build row matched when any worker matched it.
        or_marks(&mut into.matched, std::mem::take(&mut from.matched));
        self.merge_into(into, from, budget)
    }
}

/// The build rows of an outer join that no probe row matched (lane qs6-12), in morsels of build
/// rows: each runs the body padded with NULLs for the probe's side, its rowid NULL.
pub struct TableOuterRest<'a> {
    pub join: &'a TableOuterJoin<'a>,
    /// The merged bitmap of the build rows matched.
    pub matched: &'a [u64],
}

impl Pipeline for TableOuterRest<'_> {
    type Partial = OuterPartial;

    fn rows(&self) -> usize {
        self.join.stage.rows.len()
    }

    fn empty(&self) -> Self::Partial {
        OuterPartial::default()
    }

    fn run(
        &self,
        rows: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let OuterPartial {
            aggregate,
            runs,
            worker,
            ..
        } = partial;
        let body = self.join.body;
        let worker = match worker {
            Some(worker) => worker,
            None => worker.insert(Box::new(body.worker()?)),
        };
        let first = rows.start;
        let mut found: Vec<Vec<Value>> = Vec::new();
        let mut joined: Vec<Value> = Vec::new();
        let mut ran = 0u64;
        for at in rows {
            let (word, bit) = matched_bit(at)?;
            if self.matched.get(word).is_some_and(|w| w & bit != 0) {
                continue;
            }
            let build_row = self.join.stage.rows.get(at).ok_or(MorselError::Overflow {
                what: "an unmatched build row",
            })?;
            joined.clear();
            joined.try_reserve(self.join.probe_columns.saturating_add(build_row.len()))?;
            joined.resize(self.join.probe_columns, Value::Null);
            joined.extend_from_slice(build_row);
            ran = ran.saturating_add(1);
            if body.padded_row(worker, None, &joined)? {
                self.join
                    .keep(&worker.out, at, aggregate, &mut found, budget)?;
            }
        }
        body.ran
            .fetch_add(ran, std::sync::atomic::Ordering::Relaxed);
        // Every row this morsel ran was padded after the bitmaps merged.
        OuterCounters::add(&self.join.counts.bitmap_pads, ran);
        if !self.join.order.is_empty() {
            let spec = build_order_spec(
                self.join.body.program,
                self.join.body.body,
                self.join.body.registers,
                self.join.order,
                None,
            );
            found.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
        }
        runs.try_reserve(1)?;
        runs.push((first, found));
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        self.join.merge_into(into, from, budget)
    }
}

/// Joins of three or more tables with a RIGHT or FULL JOIN among them, or with more than one outer
/// join (lane qs6-14, T-QT.6.24 and T-QT.6.25; [`MorselOuter::Chain`]): the probe is the FROM
/// clause's first table and each link the next one in turn. A probe row walks the chain depth
/// first; at each link a match that passes the link's own ON terms goes on to the next link, and
/// a row of the tables before it that no match passed goes on padded with NULLs when the link
/// keeps the left rows. A link that keeps the right rows marks each build row matched in the
/// worker's own bitmap. The walk runs in phases: the probe's leaves first, then for each link
/// that keeps the right rows, in the chain's order, its build rows that no worker marked (the
/// bitmaps merged once every earlier phase ran, so every row that can reach the link has), padded
/// with NULLs for the tables before it, walk the rest of the chain. Every row that reaches the
/// chain's end runs the WHERE terms and the outputs.
pub struct TableChain<'a> {
    pub table: &'a TableSource,
    /// Terms over the probe row alone, tested before it walks (WHERE terms, only when no link
    /// keeps the right rows: those links' padded rows don't pass the probe's test).
    pub probe_filter: &'a [Predicate],
    /// The chain of hash tables, one link per table after the probe.
    pub stages: &'a [JoinStage<'a>],
    /// Each link's keeps and its table's columns, the NULLs a padded row takes for it.
    pub links: &'a [(super::insn::MorselKeeps, usize)],
    /// The probe table's columns.
    pub probe_columns: usize,
    /// The loop body: each link's ON code (`MorselBody::links_on`), then the WHERE terms and
    /// the outputs over the whole joined row.
    pub body: &'a TableBodyAggregate<'a>,
    /// A join's rows: the sort keys, each one's place in the output row and whether it descends.
    pub order: &'a [(usize, bool)],
    /// What the orientations did (lane qs6-15).
    pub counts: &'a OuterCounters,
}

/// A walk's place at one link: the link's matches for the row before it, the next one to take,
/// the joined row's length before the link's columns, and whether any match passed.
type ChainFrame<'s> = (&'s [usize], usize, usize, bool);

/// The partial of a [`TableChain`]'s phase: the aggregates, or the output rows tagged with their
/// morsel's first leaf or build row; per link, the build rows its rows matched, a bit per row
/// (empty for a link that keeps no right rows); and the worker that runs the body.
#[derive(Default)]
pub struct ChainPartial {
    aggregate: super::morsel::AggregatePartial,
    runs: Vec<(usize, Vec<Vec<Value>>)>,
    matched: Vec<Vec<u64>>,
    worker: Option<Box<BodyWorker>>,
}

/// A worker's walk through a [`TableChain`]: its body worker, what it keeps, its marks, the
/// joined row and the walk's frames (reused from row to row), and the joined rows it ran.
struct ChainWalk<'s, 'w> {
    worker: &'w mut BodyWorker,
    aggregate: &'w mut super::morsel::AggregatePartial,
    matched: &'w mut [Vec<u64>],
    found: Vec<Vec<Value>>,
    joined: Vec<Value>,
    frames: Vec<ChainFrame<'s>>,
    ran: u64,
    /// The rows padded during the walk (lane qs6-15).
    pads: u64,
}

impl<'a> TableChain<'a> {
    /// The joined row's width before link `link`: the probe's columns and each earlier link's.
    fn before(&self, link: usize) -> Result<usize, MorselError> {
        self.links
            .iter()
            .take(link)
            .try_fold(self.probe_columns, |sum, (_, columns)| {
                sum.checked_add(*columns)
            })
            .ok_or(MorselError::Overflow {
                what: "a joined row's width",
            })
    }

    /// Whether the joined row passes link `link`'s own ON code (none: it does).
    fn link_on(
        &self,
        worker: &mut BodyWorker,
        link: usize,
        rowid: Option<i64>,
        row: &[Value],
    ) -> Result<bool, MorselError> {
        let Some(Some((from, pass))) = self.body.body.links_on.get(link) else {
            return Ok(true);
        };
        self.body.load(worker, rowid, row)?;
        self.body.run_to(worker, *from, *pass)
    }

    /// The joined row in `walk.joined` (the tables before link `link`) at link `link`: its
    /// matches there pushed for the walk, or, past the last link, the WHERE terms and the outputs
    /// run over it and the outputs kept.
    fn enter(
        &self,
        walk: &mut ChainWalk<'a, '_>,
        link: usize,
        rowid: Option<i64>,
        position: usize,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let Some(stage) = self.stages.get(link) else {
            walk.ran = walk.ran.saturating_add(1);
            self.body.load(walk.worker, rowid, &walk.joined)?;
            if !self
                .body
                .passes(walk.worker, self.body.body.start, self.body.body.keep)?
            {
                return Ok(());
            }
            return if self.body.body.rows {
                walk.found.try_reserve(1)?;
                walk.found.push(kept(&walk.worker.out, budget)?);
                Ok(())
            } else {
                self.body
                    .shape
                    .fold(&walk.worker.out, position, walk.aggregate, budget)
            };
        };
        let matches = stage.probe.matches(&walk.joined)?;
        walk.frames.try_reserve(1)?;
        walk.frames.push((matches, 0, walk.joined.len(), false));
        Ok(())
    }

    /// Walks the joined row in `walk.joined` (the tables before link `from`) through the links
    /// from `from` on, depth first, an explicit stack as deep as the chain (no recursion).
    fn walk(
        &self,
        walk: &mut ChainWalk<'a, '_>,
        from: usize,
        rowid: Option<i64>,
        position: usize,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        walk.frames.clear();
        self.enter(walk, from, rowid, position, budget)?;
        while let Some(&(matches, next, base, any)) = walk.frames.last() {
            let link = from.saturating_add(walk.frames.len().saturating_sub(1));
            let (Some(stage), Some((keeps, columns))) =
                (self.stages.get(link), self.links.get(link))
            else {
                return Err(MorselError::Overflow {
                    what: "a join's link",
                });
            };
            if let Some(build) = matches.get(next) {
                if let Some(top) = walk.frames.last_mut() {
                    top.1 = next.saturating_add(1);
                }
                let build_row = stage.rows.get(*build).ok_or(MorselError::Overflow {
                    what: "a match's build row",
                })?;
                walk.joined.truncate(base);
                walk.joined.try_reserve(build_row.len())?;
                walk.joined.extend_from_slice(build_row);
                if !self.link_on(walk.worker, link, rowid, &walk.joined)? {
                    continue;
                }
                if let Some(top) = walk.frames.last_mut() {
                    top.3 = true;
                }
                if keeps.right {
                    let (word, bit) = matched_bit(*build)?;
                    let at = walk
                        .matched
                        .get_mut(link)
                        .and_then(|marks| marks.get_mut(word))
                        .ok_or(MorselError::Overflow {
                            what: "a matched row's word",
                        })?;
                    *at |= bit;
                }
                self.enter(walk, link.saturating_add(1), rowid, position, budget)?;
            } else if !any && keeps.left {
                // No match passed: the row goes on once, padded with NULLs for this link.
                if let Some(top) = walk.frames.last_mut() {
                    top.3 = true;
                }
                walk.pads = walk.pads.saturating_add(1);
                walk.joined.truncate(base);
                walk.joined
                    .resize(base.saturating_add(*columns), Value::Null);
                self.enter(walk, link.saturating_add(1), rowid, position, budget)?;
            } else {
                walk.frames.pop();
            }
        }
        Ok(())
    }

    /// The answer: the probe's phase, then each link's that keeps the right rows, in the chain's
    /// order, the bitmaps merged between phases, as the switch and the measured costs pick each
    /// phase's degree. A join's rows: each phase's in its morsels' order, phase after phase, then
    /// sorted (stably) when the query asks.
    pub fn run_mode(
        &self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, RunStats), MorselError> {
        let mut matched: Vec<Vec<u64>> = Vec::new();
        let mut aggregate = super::morsel::AggregatePartial::default();
        let mut runs: Vec<(usize, usize, Vec<Vec<Value>>)> = Vec::new();
        let mut stats = None;
        let tails = self
            .links
            .iter()
            .enumerate()
            .filter(|(_, (keeps, _))| keeps.right)
            .map(|(link, _)| Some(link));
        for (phase, from) in std::iter::once(None).chain(tails).enumerate() {
            let (partial, ran) = {
                let pipeline = ChainPhase {
                    chain: self,
                    from,
                    matched: &matched,
                };
                execute(&pipeline, mode, costs, budget)?
            };
            // The probe's phase's run stands for the statement's.
            if stats.is_none() {
                stats = Some(ran);
            }
            let ChainPartial {
                aggregate: more,
                runs: rows,
                matched: marks,
                ..
            } = partial;
            or_link_marks(&mut matched, marks);
            self.body.shape.merge(&mut aggregate, more, budget)?;
            runs.try_reserve(rows.len())?;
            runs.extend(rows.into_iter().map(|(first, run)| (phase, first, run)));
        }
        let stats = stats.unwrap_or_default();
        if !self.body.body.rows {
            return Ok((self.body.shape.finish_unordered(aggregate)?, stats));
        }
        let spec = build_order_spec(
            self.body.program,
            self.body.body,
            self.body.registers,
            self.order,
            None,
        );
        runs.sort_by_key(|(phase, first, _)| (*phase, *first));
        let total = runs
            .iter()
            .map(|(_, _, run)| run.len())
            .fold(0usize, usize::saturating_add);
        let mut out = Vec::new();
        out.try_reserve_exact(total)?;
        for (_, _, run) in runs {
            out.extend(run);
        }
        if !spec.keys.is_empty() {
            out.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
            if let Some(limit) = spec.top_n {
                out.truncate(limit);
            }
        }
        Ok((out, stats))
    }
}

/// ORs one matched-row bitmap into another (lane qs6-15). The longer of the two is kept and the
/// shorter ORed into it, so a merge allocates nothing: the bitmaps held are only the workers' own,
/// each charged to the statement's budget when the worker sized it. (A merge into the run's empty
/// partial used to allocate a copy of the first worker's bitmap that no budget saw.)
fn or_marks(into: &mut Vec<u64>, mut from: Vec<u64>) {
    if into.len() < from.len() {
        std::mem::swap(into, &mut from);
    }
    for (word, other) in into.iter_mut().zip(&from) {
        *word |= *other;
    }
}

/// [`or_marks`] for a chain's bitmaps, one per link (lane qs6-15).
fn or_link_marks(into: &mut Vec<Vec<u64>>, mut from: Vec<Vec<u64>>) {
    if into.len() < from.len() {
        std::mem::swap(into, &mut from);
    }
    for (marks, other) in into.iter_mut().zip(from) {
        or_marks(marks, other);
    }
}

/// One phase of a [`TableChain`] (lane qs6-14): the probe's leaves (`from` none), or the build
/// rows of link `from` that no row of the phases before matched (`matched`, merged), each padded
/// with NULLs for the tables before the link and walked through the links after it.
pub struct ChainPhase<'a> {
    pub chain: &'a TableChain<'a>,
    pub from: Option<usize>,
    pub matched: &'a [Vec<u64>],
}

impl<'a> ChainPhase<'a> {
    /// Walks the build rows `rows` of link `link` that no row of the phases before matched, each
    /// padded with NULLs for the tables before the link, through the links after it.
    fn tails(
        &self,
        walk: &mut ChainWalk<'a, '_>,
        link: usize,
        rows: Range<usize>,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let chain = self.chain;
        let stage = chain.stages.get(link).ok_or(MorselError::Overflow {
            what: "a join's link",
        })?;
        let base = chain.before(link)?;
        let marks = self
            .matched
            .get(link)
            .map(Vec::as_slice)
            .unwrap_or_default();
        // The rows padded once the bitmaps merged (lane qs6-15).
        let mut pads = 0u64;
        for at in rows {
            let (word, bit) = matched_bit(at)?;
            if marks.get(word).is_some_and(|w| w & bit != 0) {
                continue;
            }
            let build_row = stage.rows.get(at).ok_or(MorselError::Overflow {
                what: "an unmatched build row",
            })?;
            walk.joined.clear();
            walk.joined
                .try_reserve(base.saturating_add(build_row.len()))?;
            walk.joined.resize(base, Value::Null);
            walk.joined.extend_from_slice(build_row);
            pads = pads.saturating_add(1);
            chain.walk(walk, link.saturating_add(1), None, at, budget)?;
        }
        OuterCounters::add(&chain.counts.bitmap_pads, pads);
        Ok(())
    }
}

impl Pipeline for ChainPhase<'_> {
    type Partial = ChainPartial;

    fn rows(&self) -> usize {
        match self.from {
            None => self.chain.table.leaves(),
            Some(link) => self
                .chain
                .stages
                .get(link)
                .map_or(0, |stage| stage.rows.len()),
        }
    }

    fn empty(&self) -> Self::Partial {
        ChainPartial::default()
    }

    fn run(
        &self,
        rows: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let chain = self.chain;
        let ChainPartial {
            aggregate,
            runs,
            matched,
            worker,
        } = partial;
        let worker = match worker {
            Some(worker) => worker,
            None => worker.insert(Box::new(chain.body.worker()?)),
        };
        // The worker's bitmaps, a bit per build row of each link that keeps the right rows,
        // charged to the statement's budget.
        if matched.is_empty() {
            matched.try_reserve_exact(chain.links.len())?;
            for ((keeps, _), stage) in chain.links.iter().zip(chain.stages) {
                let words = if keeps.right {
                    stage.rows.len().div_ceil(64)
                } else {
                    0
                };
                budget.charge(words.saturating_mul(std::mem::size_of::<u64>()))?;
                let mut marks = Vec::new();
                marks.try_reserve_exact(words)?;
                marks.resize(words, 0);
                matched.push(marks);
                OuterCounters::add(
                    &chain.counts.bitmap_words,
                    u64::try_from(words).unwrap_or(u64::MAX),
                );
            }
        }
        let first = rows.start;
        let mut walk = ChainWalk {
            worker,
            aggregate,
            matched,
            found: Vec::new(),
            joined: Vec::new(),
            frames: Vec::new(),
            ran: 0,
            pads: 0,
        };
        let walked = match self.from {
            None => chain.table.scan(rows, |rowid, row| {
                for term in chain.probe_filter {
                    if !term.holds(row)? {
                        return Ok(());
                    }
                }
                walk.joined.clear();
                walk.joined.try_reserve(row.len())?;
                walk.joined.extend_from_slice(row);
                chain.walk(&mut walk, 0, Some(rowid), position(rowid)?, budget)
            }),
            Some(link) => self.tails(&mut walk, link, rows, budget),
        };
        let ChainWalk {
            mut found,
            ran,
            pads,
            ..
        } = walk;
        if walked.is_ok() {
            chain
                .body
                .ran
                .fetch_add(ran, std::sync::atomic::Ordering::Relaxed);
            OuterCounters::add(&chain.counts.walk_pads, pads);
        }
        walked?;
        if !chain.order.is_empty() {
            let spec = build_order_spec(
                chain.body.program,
                chain.body.body,
                chain.body.registers,
                chain.order,
                None,
            );
            found.sort_by(|a, b| compare_row_with_keys(&spec.keys, a, b));
        }
        runs.try_reserve(1)?;
        runs.push((first, found));
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        mut from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        or_link_marks(&mut into.matched, std::mem::take(&mut from.matched));
        self.chain
            .body
            .shape
            .merge(&mut into.aggregate, from.aggregate, budget)?;
        into.runs.try_reserve(from.runs.len())?;
        into.runs.extend(from.runs);
        Ok(())
    }
}

/// A copy of an output row the body kept, returning both the owned row and its charged byte count.
fn kept_charged(out: &[Value], budget: &MemoryBudget) -> Result<(Vec<Value>, usize), MorselError> {
    let bytes = row_charge_bytes(out);
    budget.charge(bytes)?;
    let mut row = Vec::new();
    if let Err(err) = row.try_reserve_exact(out.len()) {
        budget.release(bytes);
        return Err(err.into());
    }
    row.extend(out.iter().cloned());
    Ok((row, bytes))
}

/// A copy of an output row the body kept, its values and their text and blob bytes charged to
/// the statement's budget.
fn kept(out: &[Value], budget: &MemoryBudget) -> Result<Vec<Value>, MorselError> {
    kept_charged(out, budget).map(|(row, _)| row)
}

/// Zero-allocation projected aggregate scan with integer `strftime(..., 'unixepoch')` date
/// bucketing on selected `group_by` slots, executed on the persistent morsel worker pool.
pub struct TableDateBucketAggregate {
    pub table: Arc<TableSource>,
    pub shape: OwnedScanAggregate,
    pub date_buckets: Vec<(usize, DateBucketSpec)>,
    pub ran: std::sync::atomic::AtomicU64,
}

impl Pipeline for TableDateBucketAggregate {
    type Partial = super::morsel::AggregatePartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        self.shape.as_shape().empty()
    }

    fn empty_for(&self, workers: usize, budget: &MemoryBudget) -> Self::Partial {
        self.shape.as_shape().empty_for_workers(workers, budget)
    }

    fn prepare_worker(&self, partial: &mut Self::Partial, workers: usize, budget: &MemoryBudget) {
        self.shape
            .as_shape()
            .configure_partial(partial, workers, budget);
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let shape = self.shape.as_shape();
        let needed = shape.needed_columns(self.table.columns);
        let mut row: Vec<Value> = Vec::new();
        row.try_reserve_exact(self.table.columns)?;
        row.resize(self.table.columns, Value::Null);
        let mut header = RowHeader::new(self.table.columns);
        let mut reg = crate::vdbe::Register::Value(Value::Null);
        let mut scanned = 0u64;
        self.table.scan_raw_while(leaves, |rowid, payload| {
            scanned = scanned.saturating_add(1);
            header.forget();
            for &col in &needed {
                let val = self.table.decode_col_from_header(
                    &mut header,
                    payload,
                    rowid,
                    col,
                    &mut reg,
                )?;
                let slot = row.get_mut(col).ok_or(MorselError::NoColumn {
                    column: col,
                    width: self.table.columns,
                })?;
                *slot = val;
            }
            for term in shape.filter {
                if !term.holds(&row)? {
                    return Ok(true);
                }
            }
            // Transform integer timestamp column(s) into compact packed date-bucket integers.
            for &(key_slot, spec) in &self.date_buckets {
                let &col = shape.group_by.get(key_slot).ok_or(MorselError::NoColumn {
                    column: key_slot,
                    width: shape.group_by.len(),
                })?;
                let slot = row.get_mut(col).ok_or(MorselError::NoColumn {
                    column: col,
                    width: self.table.columns,
                })?;
                match *slot {
                    Value::Null => {}
                    Value::Numeric(crate::numeric::Numeric::Integer(v)) => {
                        let secs = v
                            .checked_div(spec.divisor)
                            .ok_or(MorselError::Unsupported {
                                kind: "date bucket division overflow",
                            })?;
                        let bucket = civil_bucket_key(secs, spec.format).ok_or(
                            MorselError::Unsupported {
                                kind: "date bucket outside 0000..9999",
                            },
                        )?;
                        *slot = Value::from_i64(bucket);
                    }
                    _ => {
                        return Err(MorselError::Unsupported {
                            kind: "non-integer timestamp in date bucket",
                        });
                    }
                }
            }
            shape.fold_filtered(&row, position(rowid)?, partial, budget)?;
            Ok(true)
        })?;
        if scanned > 0 {
            self.ran
                .fetch_add(scanned, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        self.shape.as_shape().merge(into, from, budget)
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        partial.refund(budget);
    }

    fn combine_all(
        &self,
        partials: Vec<Self::Partial>,
        workers: usize,
        budget: &MemoryBudget,
    ) -> Result<Self::Partial, MorselError> {
        self.shape
            .as_shape()
            .combine_partials(partials, workers, budget)
    }
}

impl TableDateBucketAggregate {
    pub fn run_mode(
        self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, u64, RunStats), MorselError> {
        let pipe = Arc::new(self);
        let (partial, stats) = execute_owned(Arc::clone(&pipe), mode, costs, budget)?;
        let scanned = pipe.ran.load(std::sync::atomic::Ordering::Relaxed);
        let mut rows = pipe.shape.as_shape().finish_unordered(partial)?;
        for row in &mut rows {
            for &(key_slot, spec) in &pipe.date_buckets {
                if let Some(slot) = row.get_mut(key_slot) {
                    if let Value::Numeric(crate::numeric::Numeric::Integer(bucket)) = *slot {
                        *slot = format_date_bucket(bucket, spec.format)?;
                    }
                }
            }
        }
        Ok((rows, scanned, stats))
    }
}

/// Resolved runtime specification for a single raw-scan `LIKE` filter.
#[derive(Clone, Debug)]
pub enum BoundLikeFilter {
    /// Pattern or escape bound to `NULL`: `WHERE` condition is always false (`NULL`).
    AlwaysFalse,
    Match {
        column: usize,
        pattern: String,
        escape: Option<char>,
        negated: bool,
    },
}

/// Resolves a [`LikeFilter`] against statement parameters once before workers launch.
pub fn bind_like_filter(
    filter: &LikeFilter,
    parameters: &[Value],
    fp_digits: crate::numeric::fp::FpDigits,
) -> Result<BoundLikeFilter, MorselError> {
    let resolve_val = |op: &LikeOperand| -> Value {
        match op {
            LikeOperand::Literal(s) => Value::build_text(s.clone()),
            LikeOperand::Parameter(idx) => idx
                .get()
                .checked_sub(1)
                .and_then(|at| parameters.get(at))
                .cloned()
                .unwrap_or(Value::Null),
        }
    };
    let pat_val = resolve_val(&filter.pattern);
    if matches!(pat_val, Value::Blob(_)) {
        return Err(MorselError::Unsupported {
            kind: "BLOB pattern in parallel LIKE",
        });
    }
    if matches!(pat_val, Value::Null) {
        return Ok(BoundLikeFilter::AlwaysFalse);
    }
    let pattern = match pat_val {
        Value::Text(t) => t.as_str().to_owned(),
        other => match other
            .exec_cast("TEXT", fp_digits)
            .map_err(|_| MorselError::Alloc)?
        {
            Value::Text(t) => t.as_str().to_owned(),
            _ => return Ok(BoundLikeFilter::AlwaysFalse),
        },
    };
    let escape = match &filter.escape {
        None => None,
        Some(esc_op) => {
            let esc_val = resolve_val(esc_op);
            if matches!(esc_val, Value::Blob(_)) {
                return Err(MorselError::Unsupported {
                    kind: "BLOB escape in parallel LIKE",
                });
            }
            if matches!(esc_val, Value::Null) {
                return Ok(BoundLikeFilter::AlwaysFalse);
            }
            let esc_str = match esc_val {
                Value::Text(t) => t.as_str().to_owned(),
                other => match other
                    .exec_cast("TEXT", fp_digits)
                    .map_err(|_| MorselError::Alloc)?
                {
                    Value::Text(t) => t.as_str().to_owned(),
                    _ => return Ok(BoundLikeFilter::AlwaysFalse),
                },
            };
            let mut chars = esc_str.chars();
            let c = chars.next();
            if c.is_none() || chars.next().is_some() {
                // Decline to serial VDBE so SQLite/PG raises its exact ESCAPE constraint error.
                return Err(MorselError::Unsupported {
                    kind: "invalid ESCAPE length",
                });
            }
            c
        }
    };
    // Validate pattern complexity upfront before launching workers.
    let _ = CompiledLike::compile_owned(pattern.clone(), escape)
        .map_err(|err| MorselError::Body(Box::new(err)))?;
    Ok(BoundLikeFilter::Match {
        column: filter.column,
        pattern,
        escape,
        negated: filter.negated,
    })
}

/// Zero-copy parallel raw row scan (`SELECT <cols> FROM t WHERE <filter + LIKE> [ORDER BY ...] [LIMIT N]`),
/// evaluating `LIKE` directly against borrowed leaf record UTF-8 slices on the persistent morsel
/// worker pool with zero per-row heap allocation. Under an unsorted LIMIT (`want`), no new morsel
/// is claimed once `want` rows are kept, and every claimed morsel stops only on its own kept count
/// so the returned prefix in leaf order matches the serial loop deterministically
/// (`docs/design/executor.md:684-692`). Under `ORDER BY ... LIMIT N`, workers maintain bounded
/// per-worker Top-N heaps merged across morsels.
/// Bound top-level JSON integer field equality filter for [`TableRawRows`].
#[derive(Clone, Debug)]
pub struct BoundJsonIntFilter {
    pub column: usize,
    pub key: String,
    /// `None` when bound to SQL NULL (always false for `=`).
    pub target: Option<i64>,
}

/// Resolves a [`crate::vdbe::morsel::JsonIntFilter`] against statement parameters.
/// Returns `MorselError::Unsupported` for non-integer non-null parameters so execution falls back
/// to the serial VDBE JSON evaluation.
pub fn bind_json_int_filter(
    filter: &super::morsel::JsonIntFilter,
    parameters: &[Value],
) -> Result<BoundJsonIntFilter, MorselError> {
    let target = match filter.target {
        super::morsel::JsonIntTarget::Literal(v) => Some(v),
        super::morsel::JsonIntTarget::Parameter(idx) => {
            let val = parameters
                .get(idx.get().saturating_sub(1))
                .unwrap_or(&Value::Null);
            match val {
                Value::Null => None,
                Value::Numeric(crate::numeric::Numeric::Integer(v)) => Some(*v),
                _ => {
                    return Err(MorselError::Unsupported {
                        kind: "non-integer JSON filter parameter",
                    });
                }
            }
        }
    };
    Ok(BoundJsonIntFilter {
        column: filter.column,
        key: filter.key.clone(),
        target,
    })
}

pub struct TableRawRows {
    pub table: Arc<TableSource>,
    pub filter: Vec<Predicate>,
    pub like_filters: Vec<BoundLikeFilter>,
    pub json_int_filters: Vec<BoundJsonIntFilter>,
    pub int_in_filters: Vec<(usize, DirectKeyIndex)>,
    pub columns: Vec<usize>,
    pub want: Option<usize>,
    pub order: Vec<(usize, bool)>,
    pub order_key_info: Vec<crate::types::KeyInfo>,
    pub width: usize,
    pub kept: std::sync::atomic::AtomicUsize,
    pub ran: std::sync::atomic::AtomicU64,
    pub fp_digits: crate::numeric::fp::FpDigits,
}

#[derive(Default)]
pub struct RawRowsPartial {
    runs: Vec<(usize, Vec<Vec<Value>>)>,
    charged: usize,
    top_n: Option<TopNHeap>,
    matchers: Vec<(usize, bool, CompiledLike)>,
}

impl TableRawRows {
    fn sort_keys(&self) -> Vec<(usize, crate::types::KeyInfo)> {
        let mut keys = Vec::with_capacity(self.order.len());
        for (idx, &(col, desc)) in self.order.iter().enumerate() {
            let ki = self
                .order_key_info
                .get(idx)
                .copied()
                .unwrap_or(crate::types::KeyInfo {
                    sort_order: if desc {
                        amphora_engine_parser::ast::SortOrder::Desc
                    } else {
                        amphora_engine_parser::ast::SortOrder::Asc
                    },
                    collation: crate::translate::collate::CollationSeq::Binary,
                    nulls_order: None,
                });
            keys.push((col, ki));
        }
        keys
    }

    pub fn run_mode(
        self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, u64, RunStats), MorselError> {
        if self
            .like_filters
            .iter()
            .any(|f| matches!(f, BoundLikeFilter::AlwaysFalse))
            || self.json_int_filters.iter().any(|f| f.target.is_none())
            || self.int_in_filters.iter().any(|(_, set)| set.is_empty())
        {
            return Ok((Vec::new(), 0, RunStats::default()));
        }
        let want = self.want;
        let width = self.width;
        let full_width = self.columns.len();
        let keys = self.sort_keys();
        let pipe = Arc::new(self);
        let (mut partial, stats) = execute_owned(Arc::clone(&pipe), mode, costs, budget)?;
        let scanned = pipe.ran.load(std::sync::atomic::Ordering::Relaxed);
        let mut out = if let Some(heap) = partial.top_n {
            heap.into_sorted_rows(&keys)?
        } else {
            partial.runs.sort_by_key(|(first, _)| *first);
            let total = partial
                .runs
                .iter()
                .map(|(_, r)| r.len())
                .fold(0usize, usize::saturating_add);
            let take = if keys.is_empty() {
                want.map_or(total, |w| w.min(total))
            } else {
                total
            };
            let mut out = Vec::new();
            out.try_reserve_exact(take)?;
            for (_, run) in partial.runs {
                let room = take.saturating_sub(out.len());
                out.extend(run.into_iter().take(room));
                if out.len() >= take {
                    break;
                }
            }
            if !keys.is_empty() {
                out.sort_by(|a, b| compare_row_with_keys(&keys, a, b));
            }
            out
        };
        if width < full_width {
            for row in &mut out {
                row.truncate(width);
            }
        }
        Ok((out, scanned, stats))
    }

    fn eval_like_raw(
        &self,
        payload: &[u8],
        rowid: i64,
        col: usize,
        negated: bool,
        compiled: &mut CompiledLike,
    ) -> Result<bool, MorselError> {
        let raw = if self.table.rowid_alias == Some(col) {
            let s = rowid.to_string();
            return Ok(compiled.matches_str(&s) ^ negated);
        } else {
            locate_raw_column(payload, col).map_err(storage)?
        };
        match raw {
            RawColumn::Text(bytes) => {
                Ok(compiled.matches_raw_text(bytes).map_err(storage)? ^ negated)
            }
            RawColumn::Null => Ok(false),
            RawColumn::Blob => Ok(negated),
            RawColumn::PastEnd => match self.table.defaults.get(col) {
                None | Some(Value::Null) => Ok(false),
                Some(Value::Blob(_)) => Ok(negated),
                Some(Value::Text(t)) => Ok(compiled.matches_str(t.as_str()) ^ negated),
                Some(other) => match other
                    .exec_cast("TEXT", self.fp_digits)
                    .map_err(|_| MorselError::Alloc)?
                {
                    Value::Text(t) => Ok(compiled.matches_str(t.as_str()) ^ negated),
                    _ => Ok(false),
                },
            },
            RawColumn::Numeric { serial_type, data } => {
                let mut slice = data;
                let mut tmp = crate::vdbe::Register::Value(Value::Null);
                crate::vdbe::decode_serial_type_into_register(serial_type, &mut slice, &mut tmp)
                    .map_err(storage)?;
                match tmp
                    .get_value()
                    .exec_cast("TEXT", self.fp_digits)
                    .map_err(|_| MorselError::Alloc)?
                {
                    Value::Text(t) => Ok(compiled.matches_str(t.as_str()) ^ negated),
                    _ => Ok(false),
                }
            }
        }
    }
}

impl Pipeline for TableRawRows {
    type Partial = RawRowsPartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        RawRowsPartial::default()
    }

    fn done(&self) -> bool {
        self.order.is_empty()
            && self
                .want
                .is_some_and(|w| self.kept.load(std::sync::atomic::Ordering::Relaxed) >= w)
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        if partial.matchers.is_empty() && !self.like_filters.is_empty() {
            partial
                .matchers
                .try_reserve_exact(self.like_filters.len())?;
            for lf in &self.like_filters {
                if let BoundLikeFilter::Match {
                    column,
                    pattern,
                    escape,
                    negated,
                } = lf
                {
                    let compiled = CompiledLike::compile_owned(pattern.clone(), *escape)
                        .map_err(|err| MorselError::Body(Box::new(err)))?;
                    partial.matchers.push((*column, *negated, compiled));
                }
            }
        }
        let mut filter_cols: Vec<usize> = Vec::new();
        for pred in &self.filter {
            let col = match pred {
                Predicate::Compare { column, .. }
                | Predicate::IsNull { column }
                | Predicate::NotNull { column }
                | Predicate::Truthy { column }
                | Predicate::Parameter { column, .. } => *column,
            };
            if col < self.table.columns {
                filter_cols.push(col);
            }
        }
        filter_cols.sort_unstable();
        filter_cols.dedup();

        let keys = self.sort_keys();
        let top_n_limit = if !keys.is_empty() { self.want } else { None };
        let first = leaves.start;
        let mut found: Vec<Vec<Value>> = Vec::new();
        let mut local_charged = 0usize;
        let mut scanned = 0u64;
        let mut filter_row: Vec<Value> = Vec::new();
        if !filter_cols.is_empty() {
            filter_row.try_reserve_exact(self.table.columns)?;
            filter_row.resize(self.table.columns, Value::Null);
        }
        let mut header = RowHeader::new(self.table.columns);
        let mut reg = crate::vdbe::Register::Value(Value::Null);
        let mut out_row: Vec<Value> = Vec::new();
        out_row.try_reserve_exact(self.columns.len())?;
        let mut top_n_heap =
            top_n_limit.map(|lim| partial.top_n.take().unwrap_or_else(|| TopNHeap::new(lim)));

        let res = self.table.scan_raw_while(leaves, |rowid, payload| {
            scanned = scanned.saturating_add(1);
            if !filter_cols.is_empty() {
                header.forget();
                for &col in &filter_cols {
                    let val = self.table.decode_col_from_header(
                        &mut header,
                        payload,
                        rowid,
                        col,
                        &mut reg,
                    )?;
                    let slot = filter_row.get_mut(col).ok_or(MorselError::NoColumn {
                        column: col,
                        width: self.table.columns,
                    })?;
                    *slot = val;
                }
                for term in &self.filter {
                    if !term.holds(&filter_row)? {
                        return Ok(true);
                    }
                }
            }
            for (col, negated, compiled) in &mut partial.matchers {
                if !self.eval_like_raw(payload, rowid, *col, *negated, compiled)? {
                    return Ok(true);
                }
            }
            for (in_col, set) in &self.int_in_filters {
                if filter_cols.is_empty() {
                    header.forget();
                }
                let Some(key) =
                    decode_raw_join_i64(&self.table, &mut header, payload, rowid, *in_col)?
                else {
                    // Check for NULL vs non-integer: NULL never matches IN, non-integer falls back.
                    let raw = header.raw_column(payload, *in_col).map_err(storage)?;
                    if matches!(raw, RawColumn::Null | RawColumn::PastEnd) {
                        return Ok(true);
                    }
                    return Err(MorselError::Unsupported {
                        kind: "non-integer IN probe value",
                    });
                };
                if set.get(key).is_none() {
                    return Ok(true);
                }
            }
            for jf in &self.json_int_filters {
                let Some(target) = jf.target else {
                    return Ok(true);
                };
                match locate_raw_column(payload, jf.column).map_err(storage)? {
                    RawColumn::Null => return Ok(true),
                    RawColumn::Text(bytes) => {
                        match super::morsel::eval_json_top_level_int(bytes, &jf.key) {
                            super::morsel::JsonIntMatch::Int(v) => {
                                if v != target {
                                    return Ok(true);
                                }
                            }
                            super::morsel::JsonIntMatch::AbsentOrNull => return Ok(true),
                            super::morsel::JsonIntMatch::Fallback => {
                                return Err(MorselError::Unsupported {
                                    kind: "JSON filter requires full parser",
                                });
                            }
                        }
                    }
                    _ => {
                        return Err(MorselError::Unsupported {
                            kind: "non-text JSON column requires full parser",
                        });
                    }
                }
            }
            out_row.clear();
            if filter_cols.is_empty() && self.int_in_filters.is_empty() {
                header.forget();
            }
            for &col in &self.columns {
                let val = if self.table.rowid_alias == Some(col) {
                    Value::from_i64(rowid)
                } else {
                    self.table
                        .decode_col_from_header(&mut header, payload, rowid, col, &mut reg)?
                };
                out_row.push(val);
            }
            if let Some(heap) = top_n_heap.as_mut() {
                let tie = (0usize, position(rowid)?, 0usize);
                heap.offer(&keys, &out_row, tie, budget)?;
                return Ok(true);
            }
            found.try_reserve(1)?;
            let (owned, bytes) = kept_charged(&out_row, budget)?;
            local_charged = local_charged.saturating_add(bytes);
            found.push(owned);
            self.kept.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // Claimed morsels stop only on their own kept count so the joined runs in leaf order
            // always form an exact deterministic prefix matching the serial loop
            // (`docs/design/executor.md:684-692`).
            Ok(match self.want {
                Some(w) if self.order.is_empty() => found.len() < w,
                _ => true,
            })
        });
        if let Some(heap) = top_n_heap {
            partial.top_n = Some(heap);
        }
        if res.is_ok() {
            if scanned > 0 {
                self.ran
                    .fetch_add(scanned, std::sync::atomic::Ordering::Relaxed);
            }
        } else {
            budget.release(local_charged);
        }
        res?;
        if top_n_limit.is_some() {
            return Ok(());
        }
        if let Err(err) = partial.runs.try_reserve(1) {
            budget.release(local_charged);
            return Err(err.into());
        }
        partial.charged = partial.charged.saturating_add(local_charged);
        partial.runs.push((first, found));
        Ok(())
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let keys = self.sort_keys();
        if let Some(limit) = if !keys.is_empty() { self.want } else { None } {
            let mut heaps = Vec::new();
            if let Some(h) = into.top_n.take() {
                heaps.push(h);
            }
            if let Some(h) = from.top_n {
                heaps.push(h);
            }
            if !heaps.is_empty() {
                into.top_n = Some(TopNHeap::merge_all(heaps, &keys, limit, budget)?);
            }
            return Ok(());
        }
        if let Err(err) = into.runs.try_reserve(from.runs.len()) {
            self.refund(from, budget);
            return Err(err.into());
        }
        into.runs.extend(from.runs);
        into.charged = into.charged.saturating_add(from.charged);
        Ok(())
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        if let Some(heap) = partial.top_n {
            heap.refund(budget);
        }
        budget.release(partial.charged);
    }
}

/// Direct aggregate input source for [`TableJoinDirectAggregate`].
#[derive(Clone, Copy, Debug)]
pub enum DirectAggSource {
    CountStar,
    /// Aggregate over probe table column (`agg` uses slot 0 over the decoded single-column slice).
    ProbeCol {
        agg: Aggregate,
        probe_col: usize,
        probe_rowid: bool,
        probe_is_real: bool,
    },
    /// Aggregate over build table column (`agg` uses slot 0 over the build row value).
    BuildCol {
        agg: Aggregate,
        build_col: usize,
    },
}

/// Compact unique-integer join index for [`TableJoinDirectAggregate`]: uses a flat L1-resident
/// direct-mapped array when key span fits in L1 data cache (`MachineProfile::current().l1d_bytes`),
/// falling back to `FxHashMap` for wide sparse keys (zero picked constants).
#[derive(Clone)]
pub enum DirectKeyIndex {
    Dense {
        min_key: i64,
        /// `u32::MAX` denotes absent; otherwise `0..build_rows.len()`.
        slots: Vec<u32>,
    },
    Hash(rustc_hash::FxHashMap<i64, u32>),
}

impl DirectKeyIndex {
    #[inline]
    pub fn is_empty(&self) -> bool {
        match self {
            DirectKeyIndex::Dense { slots, .. } => slots.is_empty(),
            DirectKeyIndex::Hash(map) => map.is_empty(),
        }
    }

    #[inline]
    pub fn get(&self, key: i64) -> Option<usize> {
        match self {
            DirectKeyIndex::Dense { min_key, slots } => {
                let offset = usize::try_from(key.checked_sub(*min_key)?).ok()?;
                let slot = *slots.get(offset)?;
                if slot == u32::MAX {
                    None
                } else {
                    usize::try_from(slot).ok()
                }
            }
            DirectKeyIndex::Hash(map) => map.get(&key).and_then(|&s| usize::try_from(s).ok()),
        }
    }

    /// Builds a compact integer membership/slot index `key -> first_idx` from a slice of `i64`
    /// keys (deduplicating duplicates via first-slot-wins; L1-sized dense array or `FxHashMap`).
    pub fn from_i64_keys(keys: &[i64]) -> Result<Self, MorselError> {
        if keys.is_empty() {
            return Ok(DirectKeyIndex::Dense {
                min_key: 0,
                slots: Vec::new(),
            });
        }
        let mut min_key = i64::MAX;
        let mut max_key = i64::MIN;
        for &k in keys {
            if k < min_key {
                min_key = k;
            }
            if k > max_key {
                max_key = k;
            }
        }
        let l1_slots = crate::storage::machine_profile::MachineProfile::current()
            .ok()
            .and_then(|p| p.l1d_bytes)
            .map_or(0, std::num::NonZeroUsize::get)
            .checked_div(std::mem::size_of::<u32>())
            .unwrap_or(0);
        if let Some(span_u64) = max_key.abs_diff(min_key).checked_add(1) {
            if let Ok(span) = usize::try_from(span_u64) {
                if span <= l1_slots {
                    let mut slots = Vec::new();
                    slots.try_reserve_exact(span)?;
                    slots.resize(span, u32::MAX);
                    for (idx, &k) in keys.iter().enumerate() {
                        let off = usize::try_from(k.abs_diff(min_key)).map_err(|_| {
                            MorselError::Overflow {
                                what: "direct key set offset",
                            }
                        })?;
                        let slot = slots.get_mut(off).ok_or(MorselError::Overflow {
                            what: "direct key set dense slot",
                        })?;
                        if *slot == u32::MAX {
                            *slot = u32::try_from(idx).map_err(|_| MorselError::Overflow {
                                what: "direct key set slot index",
                            })?;
                        }
                    }
                    return Ok(DirectKeyIndex::Dense { min_key, slots });
                }
            }
        }
        let mut map: rustc_hash::FxHashMap<i64, u32> = rustc_hash::FxHashMap::default();
        map.try_reserve(keys.len())?;
        for (idx, &k) in keys.iter().enumerate() {
            let idx_u32 = u32::try_from(idx).map_err(|_| MorselError::Overflow {
                what: "direct key set slot index",
            })?;
            map.entry(k).or_insert(idx_u32);
        }
        Ok(DirectKeyIndex::Hash(map))
    }
}

/// Fast zero-allocation parallel inner hash-join + eager per-build-row aggregation for 2-table
/// inner equi-joins where the build table has unique integer join keys and all `GROUP BY` keys come
/// from the build table (e.g., star/FK dimension-fact joins), executed on the persistent morsel
/// worker pool.
pub struct TableJoinDirectAggregate {
    pub table: Arc<TableSource>,
    pub probe_filter: Vec<Predicate>,
    pub probe_key_col: usize,
    pub build_rows: Vec<Vec<Value>>,
    pub build_index: DirectKeyIndex,
    pub group_by_build_cols: Vec<usize>,
    pub agg_sources: Vec<DirectAggSource>,
    pub shape: OwnedScanAggregate,
    pub ran: std::sync::atomic::AtomicU64,
}

type DirectSlot = Option<(usize, smallvec::SmallVec<[Accumulator; 4]>)>;

#[derive(Default)]
pub struct DirectJoinPartial {
    slots: Vec<DirectSlot>,
    charged: usize,
}

/// Extracts an integer join key directly from raw SQLite record bytes (matching `key_part`
/// semantics: integer serial types 1..=6, 8, 9 or integral REAL serial type 7).
#[inline]
fn decode_raw_join_i64(
    table: &TableSource,
    header: &mut RowHeader,
    payload: &[u8],
    rowid: i64,
    col: usize,
) -> Result<Option<i64>, MorselError> {
    if table.rowid_alias == Some(col) {
        return Ok(Some(rowid));
    }
    match header.raw_column(payload, col).map_err(storage)? {
        RawColumn::Numeric { serial_type, data } => match serial_type {
            8 => Ok(Some(0)),
            9 => Ok(Some(1)),
            1 => Ok(data.first().map(|&b| i64::from(b as i8))),
            2 => {
                let b: [u8; 2] = data
                    .try_into()
                    .map_err(|_| MorselError::Corrupt("truncated i16"))?;
                Ok(Some(i64::from(i16::from_be_bytes(b))))
            }
            3 => {
                let [b0, b1, b2]: [u8; 3] = data
                    .try_into()
                    .map_err(|_| MorselError::Corrupt("truncated i24"))?;
                let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
                Ok(Some(i64::from(i32::from_be_bytes([sign, b0, b1, b2]))))
            }
            4 => {
                let b: [u8; 4] = data
                    .try_into()
                    .map_err(|_| MorselError::Corrupt("truncated i32"))?;
                Ok(Some(i64::from(i32::from_be_bytes(b))))
            }
            5 => {
                let [b0, b1, b2, b3, b4, b5]: [u8; 6] = data
                    .try_into()
                    .map_err(|_| MorselError::Corrupt("truncated i48"))?;
                let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
                Ok(Some(i64::from_be_bytes([
                    sign, sign, b0, b1, b2, b3, b4, b5,
                ])))
            }
            6 => {
                let b: [u8; 8] = data
                    .try_into()
                    .map_err(|_| MorselError::Corrupt("truncated i64"))?;
                Ok(Some(i64::from_be_bytes(b)))
            }
            7 => {
                let b: [u8; 8] = data
                    .try_into()
                    .map_err(|_| MorselError::Corrupt("truncated f64"))?;
                let f = f64::from_be_bytes(b);
                match key_part(&Value::from_f64(f)) {
                    KeyPart::Int(i) => Ok(Some(i)),
                    _ => Ok(None),
                }
            }
            _ => Ok(None),
        },
        RawColumn::PastEnd => match table.defaults.get(col) {
            Some(v) => match key_part(v) {
                KeyPart::Int(i) => Ok(Some(i)),
                _ => Ok(None),
            },
            None => Ok(None),
        },
        RawColumn::Null | RawColumn::Text(_) | RawColumn::Blob => Ok(None),
    }
}

impl TableJoinDirectAggregate {
    pub fn run_mode(
        self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<Vec<Value>>, u64, RunStats), MorselError> {
        if self.build_rows.is_empty() {
            let shape = self.shape.as_shape();
            let empty_agg = shape.empty();
            return Ok((shape.finish_unordered(empty_agg)?, 0, RunStats::default()));
        }
        let pipe = Arc::new(self);
        let (partial, stats) = execute_owned(Arc::clone(&pipe), mode, costs, budget)?;
        let matched = pipe.ran.load(std::sync::atomic::Ordering::Relaxed);
        let shape = pipe.shape.as_shape();
        let mut agg_partial = shape.empty();
        let mut key_vals: Vec<Value> = Vec::new();
        key_vals.try_reserve_exact(pipe.group_by_build_cols.len())?;
        for (build_idx, slot) in partial.slots.into_iter().enumerate() {
            let Some((first_row, accs)) = slot else {
                continue;
            };
            let build_row = pipe
                .build_rows
                .get(build_idx)
                .ok_or(MorselError::Overflow {
                    what: "direct join build row index",
                })?;
            key_vals.clear();
            for &col in &pipe.group_by_build_cols {
                let v = build_row.get(col).ok_or(MorselError::NoColumn {
                    column: col,
                    width: build_row.len(),
                })?;
                key_vals.push(v.clone());
            }
            shape.merge_group_accs(
                &key_vals,
                first_row,
                accs.into_vec(),
                &mut agg_partial,
                budget,
            )?;
        }
        budget.release(partial.charged);
        Ok((shape.finish_unordered(agg_partial)?, matched, stats))
    }
}

impl Pipeline for TableJoinDirectAggregate {
    type Partial = DirectJoinPartial;

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) -> Self::Partial {
        DirectJoinPartial::default()
    }

    fn run(
        &self,
        leaves: Range<usize>,
        partial: &mut Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        if partial.slots.is_empty() && !self.build_rows.is_empty() {
            let bytes = std::mem::size_of::<DirectSlot>().saturating_mul(self.build_rows.len());
            budget.charge(bytes)?;
            if let Err(err) = partial.slots.try_reserve_exact(self.build_rows.len()) {
                budget.release(bytes);
                return Err(err.into());
            }
            partial.slots.resize_with(self.build_rows.len(), || None);
            partial.charged = partial.charged.saturating_add(bytes);
        }
        let mut filter_cols: Vec<usize> = Vec::new();
        for pred in &self.probe_filter {
            let col = match pred {
                Predicate::Compare { column, .. }
                | Predicate::IsNull { column }
                | Predicate::NotNull { column }
                | Predicate::Truthy { column }
                | Predicate::Parameter { column, .. } => *column,
            };
            if col < self.table.columns {
                filter_cols.push(col);
            }
        }
        filter_cols.sort_unstable();
        filter_cols.dedup();

        let mut filter_row: Vec<Value> = Vec::new();
        if !filter_cols.is_empty() {
            filter_row.try_reserve_exact(self.table.columns)?;
            filter_row.resize(self.table.columns, Value::Null);
        }
        let mut header = RowHeader::new(self.table.columns);
        let mut reg = crate::vdbe::Register::Value(Value::Null);
        let mut matched = 0u64;

        let res = self.table.scan_raw_while(leaves, |rowid, payload| {
            header.forget();
            if !filter_cols.is_empty() {
                for &col in &filter_cols {
                    let val = self.table.decode_col_from_header(
                        &mut header,
                        payload,
                        rowid,
                        col,
                        &mut reg,
                    )?;
                    let slot = filter_row.get_mut(col).ok_or(MorselError::NoColumn {
                        column: col,
                        width: self.table.columns,
                    })?;
                    *slot = val;
                }
                for term in &self.probe_filter {
                    if !term.holds(&filter_row)? {
                        return Ok(true);
                    }
                }
            }
            let Some(join_key) =
                decode_raw_join_i64(&self.table, &mut header, payload, rowid, self.probe_key_col)?
            else {
                return Ok(true);
            };
            let Some(build_idx) = self.build_index.get(join_key) else {
                return Ok(true);
            };
            matched = matched.saturating_add(1);
            let pos = position(rowid)?;
            let slot = partial
                .slots
                .get_mut(build_idx)
                .ok_or(MorselError::Overflow {
                    what: "direct join slot index",
                })?;
            let (first_row, accs) = match slot {
                Some(entry) => entry,
                None => {
                    let mut created: smallvec::SmallVec<[Accumulator; 4]> =
                        smallvec::SmallVec::new();
                    for agg in &self.shape.aggregates {
                        created.push(Accumulator::new(*agg, self.shape.sums));
                    }
                    slot.insert((pos, created))
                }
            };
            if pos < *first_row {
                *first_row = pos;
            }
            for (acc, src) in accs.iter_mut().zip(self.agg_sources.iter()) {
                match *src {
                    DirectAggSource::CountStar => {
                        acc.step(Aggregate::CountStar, &[], pos, budget)?;
                    }
                    DirectAggSource::ProbeCol {
                        agg,
                        probe_col,
                        probe_rowid,
                        probe_is_real,
                    } => {
                        let val = if probe_rowid {
                            Value::from_i64(rowid)
                        } else {
                            decode_raw_probe_value(
                                &self.table,
                                &mut header,
                                payload,
                                rowid,
                                probe_col,
                                probe_is_real,
                                &mut reg,
                            )?
                        };
                        acc.step(agg, std::slice::from_ref(&val), pos, budget)?;
                    }
                    DirectAggSource::BuildCol { agg, build_col } => {
                        let build_row =
                            self.build_rows
                                .get(build_idx)
                                .ok_or(MorselError::Overflow {
                                    what: "direct join build row",
                                })?;
                        let val = build_row.get(build_col).ok_or(MorselError::NoColumn {
                            column: build_col,
                            width: build_row.len(),
                        })?;
                        acc.step(agg, std::slice::from_ref(val), pos, budget)?;
                    }
                }
            }
            Ok(true)
        });
        if res.is_ok() && matched > 0 {
            self.ran
                .fetch_add(matched, std::sync::atomic::Ordering::Relaxed);
        }
        res
    }

    fn merge(
        &self,
        into: &mut Self::Partial,
        from: Self::Partial,
        budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        if into.slots.is_empty() {
            *into = from;
            return Ok(());
        }
        for (dst, src) in into.slots.iter_mut().zip(from.slots) {
            let Some((src_first, src_accs)) = src else {
                continue;
            };
            match dst {
                None => *dst = Some((src_first, src_accs)),
                Some((dst_first, dst_accs)) => {
                    if src_first < *dst_first {
                        *dst_first = src_first;
                    }
                    for (d, s) in dst_accs.iter_mut().zip(src_accs) {
                        d.merge(s)?;
                    }
                }
            }
        }
        budget.release(from.charged);
        Ok(())
    }

    fn refund(&self, partial: Self::Partial, budget: &MemoryBudget) {
        budget.release(partial.charged);
    }
}

/// Fast zero-allocation decode for raw probe columns (direct integer/f64 decode from record bytes
/// without constructing an intermediate `Register`, falling back to `decode_col_from_header` for
/// text/blob/default columns).
#[inline]
fn decode_raw_probe_value(
    table: &TableSource,
    header: &mut RowHeader,
    payload: &[u8],
    rowid: i64,
    col: usize,
    is_real: bool,
    reg: &mut crate::vdbe::Register,
) -> Result<Value, MorselError> {
    if table.rowid_alias == Some(col) {
        return Ok(if is_real {
            Value::from_f64(rowid as f64)
        } else {
            Value::from_i64(rowid)
        });
    }
    match header.raw_column(payload, col).map_err(storage)? {
        RawColumn::Null => Ok(Value::Null),
        RawColumn::Numeric { serial_type, data } => match serial_type {
            7 => {
                let b: [u8; 8] = data
                    .try_into()
                    .map_err(|_| MorselError::Corrupt("truncated f64"))?;
                Ok(Value::from_f64(f64::from_be_bytes(b)))
            }
            8 => Ok(if is_real {
                Value::from_f64(0.0)
            } else {
                Value::from_i64(0)
            }),
            9 => Ok(if is_real {
                Value::from_f64(1.0)
            } else {
                Value::from_i64(1)
            }),
            1..=6 => {
                let i = match serial_type {
                    1 => {
                        i64::from(*data.first().ok_or(MorselError::Corrupt("truncated i8"))? as i8)
                    }
                    2 => {
                        let b: [u8; 2] = data
                            .try_into()
                            .map_err(|_| MorselError::Corrupt("truncated i16"))?;
                        i64::from(i16::from_be_bytes(b))
                    }
                    3 => {
                        let [b0, b1, b2]: [u8; 3] = data
                            .try_into()
                            .map_err(|_| MorselError::Corrupt("truncated i24"))?;
                        let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
                        i64::from(i32::from_be_bytes([sign, b0, b1, b2]))
                    }
                    4 => {
                        let b: [u8; 4] = data
                            .try_into()
                            .map_err(|_| MorselError::Corrupt("truncated i32"))?;
                        i64::from(i32::from_be_bytes(b))
                    }
                    5 => {
                        let [b0, b1, b2, b3, b4, b5]: [u8; 6] = data
                            .try_into()
                            .map_err(|_| MorselError::Corrupt("truncated i48"))?;
                        let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
                        i64::from_be_bytes([sign, sign, b0, b1, b2, b3, b4, b5])
                    }
                    _ => {
                        let b: [u8; 8] = data
                            .try_into()
                            .map_err(|_| MorselError::Corrupt("truncated i64"))?;
                        i64::from_be_bytes(b)
                    }
                };
                Ok(if is_real {
                    Value::from_f64(i as f64)
                } else {
                    Value::from_i64(i)
                })
            }
            _ => {
                let mut val = table.decode_col_from_header(header, payload, rowid, col, reg)?;
                if is_real {
                    if let Value::Numeric(crate::numeric::Numeric::Integer(i)) = val {
                        val = Value::from_f64(i as f64);
                    }
                }
                Ok(val)
            }
        },
        _ => {
            let mut val = table.decode_col_from_header(header, payload, rowid, col, reg)?;
            if is_real {
                if let Value::Numeric(crate::numeric::Numeric::Integer(i)) = val {
                    val = Value::from_f64(i as f64);
                }
            }
            Ok(val)
        }
    }
}

/// Builds a compact unique-integer join index `key -> build_row_idx` for [`TableJoinDirectAggregate`].
/// Uses a flat L1-resident direct array when key span fits in L1 data cache, else `FxHashMap`.
/// Returns `None` if any build key is non-integer, NULL, or duplicated (caller falls back to
/// general [`TableJoinAggregate`]).
pub fn try_build_direct_key_index(
    build_rows: &[Vec<Value>],
    build_key_col: usize,
) -> Result<Option<DirectKeyIndex>, MorselError> {
    if build_rows.is_empty() {
        return Ok(Some(DirectKeyIndex::Dense {
            min_key: 0,
            slots: Vec::new(),
        }));
    }
    if build_rows.len() >= usize::try_from(u32::MAX).unwrap_or(usize::MAX) {
        return Ok(None);
    }
    let mut keys: Vec<i64> = Vec::new();
    keys.try_reserve_exact(build_rows.len())?;
    let mut min_key = i64::MAX;
    let mut max_key = i64::MIN;
    for row in build_rows {
        let val = row.get(build_key_col).ok_or(MorselError::NoColumn {
            column: build_key_col,
            width: row.len(),
        })?;
        let KeyPart::Int(k) = key_part(val) else {
            return Ok(None);
        };
        if k < min_key {
            min_key = k;
        }
        if k > max_key {
            max_key = k;
        }
        keys.push(k);
    }
    let l1_slots = crate::storage::machine_profile::MachineProfile::current()
        .ok()
        .and_then(|p| p.l1d_bytes)
        .map_or(0, std::num::NonZeroUsize::get)
        .checked_div(std::mem::size_of::<u32>())
        .unwrap_or(0);
    if let Some(span_u64) = max_key.abs_diff(min_key).checked_add(1) {
        if let Ok(span) = usize::try_from(span_u64) {
            if span <= l1_slots {
                let mut slots = Vec::new();
                slots.try_reserve_exact(span)?;
                slots.resize(span, u32::MAX);
                for (idx, k) in keys.iter().enumerate() {
                    let off = usize::try_from(k.abs_diff(min_key)).map_err(|_| {
                        MorselError::Overflow {
                            what: "direct join key offset",
                        }
                    })?;
                    let slot = slots.get_mut(off).ok_or(MorselError::Overflow {
                        what: "direct join dense slot",
                    })?;
                    if *slot != u32::MAX {
                        return Ok(None);
                    }
                    *slot = u32::try_from(idx).map_err(|_| MorselError::Overflow {
                        what: "direct join build row index",
                    })?;
                }
                return Ok(Some(DirectKeyIndex::Dense { min_key, slots }));
            }
        }
    }
    let mut map: rustc_hash::FxHashMap<i64, u32> = rustc_hash::FxHashMap::default();
    map.try_reserve(keys.len())?;
    for (idx, k) in keys.into_iter().enumerate() {
        let idx_u32 = u32::try_from(idx).map_err(|_| MorselError::Overflow {
            what: "direct join build row index",
        })?;
        if map.insert(k, idx_u32).is_some() {
            return Ok(None);
        }
    }
    Ok(Some(DirectKeyIndex::Hash(map)))
}

/// Parallel row-store semi-/anti-join inner-table prober marking each matched outer key slot in a
/// lock-free `AtomicBool` slice (`TableSource` leaf or sorted rowid-list morsels).
pub struct TableSemiProbe {
    pub table: Arc<TableSource>,
    pub inner_key_col: usize,
    pub inner_filter: Vec<Predicate>,
    pub outer_index: DirectKeyIndex,
    pub matched: Vec<std::sync::atomic::AtomicBool>,
    pub matched_count: std::sync::atomic::AtomicUsize,
    /// Optional target count of distinct matched outer keys (`Some(n)` stops early once every
    /// target outer key has matched).
    pub stop_at: Option<usize>,
    pub ran: std::sync::atomic::AtomicU64,
}

impl TableSemiProbe {
    pub fn run_mode(
        self,
        mode: ParallelMode,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> Result<(Vec<bool>, u64, RunStats), MorselError> {
        if self.outer_index.is_empty() || self.matched.is_empty() {
            return Ok((vec![false; self.matched.len()], 0, RunStats::default()));
        }
        let pipe = Arc::new(self);
        let (_, stats) = execute_owned(Arc::clone(&pipe), mode, costs, budget)?;
        let scanned = pipe.ran.load(std::sync::atomic::Ordering::Relaxed);
        let flags: Vec<bool> = pipe
            .matched
            .iter()
            .map(|b| b.load(std::sync::atomic::Ordering::Acquire))
            .collect();
        Ok((flags, scanned, stats))
    }
}

impl Pipeline for TableSemiProbe {
    type Partial = ();

    fn rows(&self) -> usize {
        self.table.leaves()
    }

    fn empty(&self) {}

    fn done(&self) -> bool {
        self.stop_at.is_some_and(|w| {
            self.matched_count
                .load(std::sync::atomic::Ordering::Relaxed)
                >= w
        })
    }

    fn run(
        &self,
        leaves: Range<usize>,
        _partial: &mut Self::Partial,
        _budget: &MemoryBudget,
    ) -> Result<(), MorselError> {
        let mut filter_cols: Vec<usize> = Vec::new();
        for pred in &self.inner_filter {
            let col = match pred {
                Predicate::Compare { column, .. }
                | Predicate::IsNull { column }
                | Predicate::NotNull { column }
                | Predicate::Truthy { column }
                | Predicate::Parameter { column, .. } => *column,
            };
            if col < self.table.columns {
                filter_cols.push(col);
            }
        }
        filter_cols.sort_unstable();
        filter_cols.dedup();
        let mut filter_row: Vec<Value> = Vec::new();
        if !filter_cols.is_empty() {
            filter_row.try_reserve_exact(self.table.columns)?;
            filter_row.resize(self.table.columns, Value::Null);
        }
        let mut header = RowHeader::new(self.table.columns);
        let mut reg = crate::vdbe::Register::Value(Value::Null);
        let mut scanned = 0u64;
        self.table.scan_raw_while(leaves, |rowid, payload| {
            if self.done() {
                return Ok(false);
            }
            scanned = scanned.saturating_add(1);
            header.forget();
            let Some(key) =
                decode_raw_join_i64(&self.table, &mut header, payload, rowid, self.inner_key_col)?
            else {
                return Ok(true);
            };
            let Some(slot) = self.outer_index.get(key) else {
                return Ok(true);
            };
            let Some(flag) = self.matched.get(slot) else {
                return Ok(true);
            };
            if flag.load(std::sync::atomic::Ordering::Relaxed) {
                return Ok(true);
            }
            if !filter_cols.is_empty() {
                for &col in &filter_cols {
                    let val = self.table.decode_col_from_header(
                        &mut header,
                        payload,
                        rowid,
                        col,
                        &mut reg,
                    )?;
                    let rslot = filter_row.get_mut(col).ok_or(MorselError::NoColumn {
                        column: col,
                        width: self.table.columns,
                    })?;
                    *rslot = val;
                }
                for term in &self.inner_filter {
                    if !term.holds(&filter_row)? {
                        return Ok(true);
                    }
                }
            }
            if !flag.swap(true, std::sync::atomic::Ordering::Release) {
                self.matched_count
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(!self.done())
        })?;
        if scanned > 0 {
            self.ran
                .fetch_add(scanned, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(())
    }

    fn merge(&self, _into: &mut (), _from: (), _budget: &MemoryBudget) -> Result<(), MorselError> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "morsel_scan_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "morsel_join_ab.rs"]
mod join_ab;
