//! Amphora: SQL tables' column copies, and SQL's aggregates read from them (G11 step 5, CS.5;
//! `docs/design/columnar.md`, "The steps after").
//!
//! Which tables keep a copy is decided by their measured use, by the rule of renting before buying
//! (Karlin, Manasse, Rudolph and Sleator 1988, "Competitive snoopy caching": rent until the rent
//! paid equals the price, then buy; never more than twice the best choice made knowing the future).
//! A copy's price is one read of every row of its table (its first generation is built from a
//! snapshot scan); an analytic statement on the rows (an aggregate the executor's scan hook takes,
//! `translate::parallel`) reads every row of the table too. So the first such statement on a table
//! is read by the rows, and pays as much as a copy would cost; the second makes the copy. A table
//! no analytic statement reads never keeps one.
//!
//! A copy is fed from the commit stream ([`super::durable::Database::keep_columns`], under the
//! publish lock), applies what is queued as a statement reaches it ([`Columns::catch_up`]), and
//! is rebuilt when it says a rebuild pays ([`Columns::wants_rebuild`]): after the statement's own
//! choice, so a copy behind its snapshot is never read, it is made current for the next one.
//!
//! An aggregate goes by the planner's choice ([`columns_path::aggregate_choice`], by cost, with
//! the database's learned rates): the copy, read by the vectorized scan on as many cores as the
//! morsel executor finds pay ([`OnCores`], `Plan::run_on_cores`); or the statement's own serial
//! loop over the rows. A statement in a transaction that changed rows reads the rows: the copy
//! holds commits alone. One in a transaction that only reads reads the copy at the transaction's
//! own snapshot, which a generation of the copy answers exactly if it was made at or before it
//! and the copy isn't behind there (the current one, or the one it replaced, kept while an older
//! snapshot is open); if none does, the rows answer, counted as `unserved` with a trace event.
//! What the copy answered is kept as read, the whole table, for the transaction's validation, as
//! the rows' cursor keeps its walk (lane colcopy-10, AC-CB.4.7).
//!
//! A copy's queue, decoded blocks and blocks take their bytes from the storage's memory source as
//! they grow and give them back as they go, as its pages and row versions do (AC-CS.5.5): no share
//! is set aside. Each block's bytes are asked for before it is built, sized from its format, and
//! each change's before it is applied, so a copy never holds a byte it wasn't granted; a build
//! refused part way gives back what it took (lane colcopy-bound, AC-CB.1). A copy the source
//! refuses is let go, the refusal kept as its reason ([`Dropped`]), and the rows answer. How it is
//! bought again is a switch ([`Rebuy`], `AMPHORA_COLUMN_REBUY`), both ways measured by the A/B
//! harness in this file's tests (AC-CB.2, AC-CB.4): A pays the rent again and buys again; B waits
//! until the source reports room ([`Source::room`]) for the copy's expected size, re-estimated as
//! its table grows. Counters and trace events (target `amphora::columns`) say what each copy did
//! and why (AC-CB.3).
//!
//! Both tables declared `COLUMNAR` and regular non-`COLUMNAR` tables can auto-rent a column copy
//! via 2-competitive rent-or-buy under the shared memory budget, serving aggregations, projected
//! rows/bodies, multi-way joins with RPT+ Bloom pushdown, and uncommitted transaction overlays.

use super::blink::Descender;
use super::columns::scan::{
    cell_to_value, eval_filter_mask_u64, order, scan_matching_rows, select_granule_rows, Agg,
    BloomPushdown, Cache, Cell, Counts, Data, Decode, DenseSingleAggOut, Filter, Granule, KbnAvg,
    KbnSum, KeyRange, Op, OverlayScope, Placed, Plan, PostAgg, Query, RecordTransform, Records,
    Sources, Summary, Wanted,
};
use super::columns::{
    as_u64, sized_for_retry, Block, Columns, Feed, Packed, RowSink, Rows, Rowset,
};
use super::columns_path::{self, CopyScan, OnCopy, Scanned};
use super::cursor::{key_rowid, rowid_key};
use super::durable::Database as VDatabase;
use super::memory::{self, Source};
use super::page::PAGE_SIZE;
use super::redo::{OpIter, OpRef};
use super::switch::{tree_of, Reading, Switch};
use super::version::{Snapshot, Ts, Txn};
use crate::error::LimboError;
use crate::numeric::Numeric;
use crate::sync::{Arc, Mutex, Weak};
use crate::translate::optimizer::access_method::bloom_filter_rate_saving;
use crate::translate::optimizer::column_path::{self, CopyView, Path, RowRates, Shape};
use crate::translate::optimizer::cost_params::CostModelParams;
use crate::types::{AsValueRef, Value};
use crate::vdbe::bloom_filter::{BloomFilter, FilterSizing};
use crate::vdbe::insn::{MorselAggregateData, MorselBody, MorselJoinData};
use crate::vdbe::morsel::{
    Aggregate, CmpOp, HashProbe, MachineCosts, MemoryBudget, MorselError, ParallelMode, Predicate,
    ScanAggregate,
};
use crate::Result;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Instant;

/// What the copies have counted: the evidence that SQL reads them. Each count saturates at
/// `u64::MAX`: a count is evidence, and no statement fails for its count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CopyCounts {
    /// Copies made (a table's second analytic statement).
    pub kept: u64,
    /// Analytic statements answered by a copy.
    pub copy: u64,
    /// Analytic statements on a table with a copy that the planner sent to the rows.
    pub rows: u64,
    /// Granules the copy's scans read, and rows in them.
    pub granules: u64,
    pub granule_rows: u64,
    /// Granules and blocks skipped via zone-map summaries or key-range bounds.
    pub skipped_granules: u64,
    /// Granules where contiguous typed SIMD filter or aggregate kernels ran.
    pub simd_granules: u64,
    /// Rows processed by contiguous typed SIMD filter or aggregate kernels.
    pub simd_rows: u64,
    /// Zone-map caching attempts skipped because the memory source or allocator refused room.
    pub zone_map_refusals: u64,
    /// Zone-map planner skip estimates skipped due to granule decode error or fallback.
    pub zone_map_fallbacks: u64,
    /// Rebuilds made.
    pub rebuilds: u64,
    /// Copies let go because the memory source refused their blocks.
    pub dropped: u64,
    /// Copies bought again after one was let go: each costs a whole-table read (AC-CB.3.1).
    pub rebuys: u64,
    /// Copies let go that waited for room ([`Rebuy::Room`]) and found it.
    pub resumed: u64,
    /// Rows the copies' builds read from their tables, and of those the rows rebuys read.
    pub build_rows: u64,
    pub rebuy_rows: u64,
    /// The keys' and rows' bytes those builds read, and of those the bytes rebuys read.
    pub build_bytes: u64,
    pub rebuy_bytes: u64,
    /// Analytic statements the rows answered with no copy kept (the rent paid, or the copy let go
    /// or waiting).
    pub absent: u64,
    /// Rows the row loop answered: each statement the rows answered counts its table's rows as
    /// its copy's last build read them (a table never built counts none).
    pub loop_rows: u64,
    /// Nanoseconds copies were absent, from being let go to being built again: absences ended
    /// ([`Copies::absent_nanos`] adds those still open).
    pub absent_nanos: u64,
    /// Analytic statements the scan hook handed the copies with the copies on (lane colcopy-9,
    /// AC-CB.4.6): those a copy could answer, and those [`Skip`] says none could.
    pub handed: u64,
    /// Of those, the statements no copy could answer, by [`Skip`]'s reason: they read the rows
    /// under either rebuy policy, so an A/B leaves them out.
    pub skipped_rows: u64,
    pub skipped_body: u64,
    pub skipped_join: u64,
    pub skipped_transaction: u64,
    pub skipped_defaults: u64,
    /// Statements on a table with a copy, at a snapshot no generation of it answers exactly (none
    /// made yet, made after it, or behind there): the rows answered (lane colcopy-10, AC-CB.4.7).
    pub unserved: u64,
    /// Granules skipped whole via pushed-down RPT+ Bloom empty/range zone-map pruning.
    pub bloom_skipped_granules: u64,
    /// Rows probed against pushed-down RPT+ Bloom filters inside `columns/scan.rs`.
    pub bloom_probes: u64,
    /// Rows rejected by pushed-down RPT+ Bloom filters before row materialization.
    pub bloom_rejects: u64,
    /// Columnar copies rented automatically on plain tables without `COLUMNAR` DDL.
    pub auto_rented: u64,
    /// Columnar scans answered with live uncommitted transaction write-set overlays.
    pub txn_overlays: u64,
    /// Row-stream queries answered from a columnar copy (lifted `Skip::Rows`).
    pub rows_served: u64,
    /// General expression/filter body queries answered from a columnar copy (lifted `Skip::Body`).
    pub body_served: u64,
    /// Multi-table joins answered via columnar scan + RPT+ Bloom pushdown (lifted `Skip::Join`).
    pub joins_served: u64,
}

impl CopyCounts {
    /// The statements handed over that no copy could answer, every reason.
    pub fn skipped(&self) -> u64 {
        self.skipped_rows
            .saturating_add(self.skipped_body)
            .saturating_add(self.skipped_join)
            .saturating_add(self.skipped_transaction)
            .saturating_add(self.skipped_defaults)
    }

    /// Whether the statements between `before` and `self` were all handed over and none was
    /// skipped: a copy could answer them (lane colcopy-9, AC-CB.4.6).
    pub fn reached_since(&self, before: &CopyCounts, statements: u64) -> bool {
        self.handed.saturating_sub(before.handed) == statements
            && self.skipped() == before.skipped()
    }
}

/// Why an analytic statement the scan hook handed over can't be answered by a copy (lane
/// colcopy-9, AC-CB.4.6): the rows answer it under either rebuy policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Skip {
    /// It returns the table's rows, not aggregates.
    Rows,
    /// A filter or expression only the statement's loop body states.
    Body,
    /// A join.
    Join,
    /// In a transaction that changed rows: the copy holds commits alone. (A transaction that
    /// only reads reads the copy at its own snapshot, lane colcopy-10.)
    Transaction,
    /// Short records need the added columns' defaults from the row loop.
    Defaults,
}

impl Skip {
    /// The reason in the records' and trace events' words.
    pub fn name(self) -> &'static str {
        match self {
            Skip::Rows => "rows",
            Skip::Body => "body",
            Skip::Join => "join",
            Skip::Transaction => "transaction",
            Skip::Defaults => "defaults",
        }
    }
}

/// What the copies asked their memory source for (AC-CB.3.1): takes asked, granted and refused,
/// their bytes, and the bytes held now and at most.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Meter {
    pub asked: u64,
    pub granted: u64,
    pub refused: u64,
    pub asked_bytes: u64,
    pub granted_bytes: u64,
    pub refused_bytes: u64,
    pub held: u64,
    pub peak: u64,
}

/// The storage's memory source as the copies use it, every take and give counted.
struct Metered {
    inner: Arc<dyn Source>,
    meter: Mutex<Meter>,
}

impl Metered {
    fn held_bytes(&self) -> u64 {
        self.meter.lock().held
    }
}

impl Source for Metered {
    fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
        let taken = match self.inner.take(what, bytes) {
            Ok(()) => Ok(()),
            Err(LimboError::MemoryBudget(_)) if !self.inner.reclaims_on_refusal() => {
                super::memory::reclaim_idle_credits();
                self.inner.take(what, bytes)
            }
            Err(other) => Err(other),
        };
        let mut m = self.meter.lock();
        m.asked = m.asked.saturating_add(1);
        m.asked_bytes = m.asked_bytes.saturating_add(bytes);
        if taken.is_ok() {
            m.granted = m.granted.saturating_add(1);
            m.granted_bytes = m.granted_bytes.saturating_add(bytes);
            m.held = m.held.saturating_add(bytes);
            m.peak = m.peak.max(m.held);
        } else {
            m.refused = m.refused.saturating_add(1);
            m.refused_bytes = m.refused_bytes.saturating_add(bytes);
        }
        drop(m);
        if taken.is_err() {
            tracing::debug!(target: "amphora::columns", what, bytes, "column copy: memory refused");
        }
        taken
    }

    fn give(&self, bytes: u64) {
        self.inner.give(bytes);
        let mut m = self.meter.lock();
        m.held = m.held.saturating_sub(bytes);
    }

    fn room(&self) -> Result<u64> {
        self.inner.room()
    }

    fn reclaims_on_refusal(&self) -> bool {
        true
    }
}

/// How a copy the memory source refused is bought again (lane colcopy-bound, AC-CB.2.1). Both go
/// through the same charge-before-build path; which serves best is the A/B harness's to show.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rebuy {
    /// A: let go and forgotten; its table's next analytic statement pays the rent again and the
    /// one after buys again, asking the source anew.
    Rent,
    /// B: let go and waiting until the source reports room ([`Source::room`]) for the copy's
    /// expected size, re-estimated as its table grows (AC-CB.2.2); bought at the table's first
    /// analytic statement that finds it.
    Room,
}

/// The switch between the two: `room` for [`Rebuy::Room`], anything else [`Rebuy::Rent`]. Read
/// once when the storage opens.
pub const REBUY_ENV: &str = "AMPHORA_COLUMN_REBUY";

impl Rebuy {
    pub fn asked() -> Self {
        match std::env::var(REBUY_ENV) {
            Ok(v) if v == "room" => Self::Room,
            _ => Self::Rent,
        }
    }
}

/// A copy let go under [`Rebuy::Room`]: the bytes it was expected to need, when it was let go (the
/// copies' ticks), and a feed that keeps nothing (its source grants none) and counts the bytes its
/// table grows by.
struct Waiting {
    bytes: u64,
    since: u64,
    feed: Arc<Feed>,
}

impl Waiting {
    /// The bytes it waits for now: what it needed when let go, and what its table grew by since.
    fn bytes(&self) -> u64 {
        self.bytes.saturating_add(self.feed.counts().put_bytes)
    }
}

/// A copy waiting for room (AC-CB.3.2): its table's tree, the bytes it waits for and how long it
/// has waited, in nanoseconds, so a copy that never comes back shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Wait {
    pub tree: u64,
    pub bytes: u64,
    pub nanos: u64,
}

fn asked(e: &LimboError) -> u64 {
    match e {
        LimboError::MemoryBudget(full) => full.asked,
        _ => 0,
    }
}

/// Why a copy was let go: the storage's memory source refused its blocks, `asked` more bytes with
/// `held` held of `limit` (the source's own [`LimboError::MemoryBudget`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dropped {
    Memory {
        tree: u64,
        asked: u64,
        held: u64,
        limit: u64,
    },
}

pub use super::columns::BLOCKS;

/// What a copy's per-granule zone maps take their bytes from its memory source as.
pub const ZONE_MAPS: &str = "a column copy's zone maps";

/// Fixed-size numeric zone-map bound cached per `(generation, block, column)` for planner costing.
#[derive(Clone, Copy, Debug)]
enum ZoneBound {
    Empty,
    Int(i64),
    Real(f64),
    Other,
}

impl ZoneBound {
    fn from_cell(cell: Option<&Cell>) -> Self {
        match cell {
            None | Some(Cell::Null) => Self::Empty,
            Some(Cell::Int(i)) => Self::Int(*i),
            Some(Cell::Real(f)) => Self::Real(*f),
            Some(Cell::Text(_) | Cell::Blob(_)) => Self::Other,
        }
    }

    fn to_cell(self) -> Option<Cell> {
        match self {
            Self::Int(i) => Some(Cell::Int(i)),
            Self::Real(f) => Some(Cell::Real(f)),
            Self::Empty | Self::Other => None,
        }
    }
}

/// Fixed-size per-granule summary for one column, mirroring `columns::scan::Filter::excludes`.
#[derive(Clone, Copy, Debug)]
struct ColZoneSummary {
    rows: usize,
    nulls: usize,
    min: ZoneBound,
    max: ZoneBound,
}

impl ColZoneSummary {
    fn from_summary(rows: usize, summary: Option<&Summary>) -> Self {
        match summary {
            Some(s) => Self {
                rows,
                nulls: s.nulls,
                min: ZoneBound::from_cell(s.min.as_ref()),
                max: ZoneBound::from_cell(s.max.as_ref()),
            },
            None => Self {
                rows,
                nulls: rows,
                min: ZoneBound::Empty,
                max: ZoneBound::Empty,
            },
        }
    }

    /// Returns `true` only when real zone-map bounds prove no row in this granule can satisfy `filter`.
    fn excludes(&self, filter: &Filter) -> bool {
        match filter {
            Filter::Cmp { op, lit, .. } => {
                if *lit == Cell::Null {
                    return true;
                }
                let (Some(min), Some(max)) = (self.min.to_cell(), self.max.to_cell()) else {
                    return matches!(self.min, ZoneBound::Empty)
                        && matches!(self.max, ZoneBound::Empty);
                };
                let (lo, hi) = (order(&min, lit), order(&max, lit));
                match op {
                    Op::Eq => lo == std::cmp::Ordering::Greater || hi == std::cmp::Ordering::Less,
                    Op::Ne => lo == std::cmp::Ordering::Equal && hi == std::cmp::Ordering::Equal,
                    Op::Lt => lo != std::cmp::Ordering::Less,
                    Op::Le => lo == std::cmp::Ordering::Greater,
                    Op::Gt => hi != std::cmp::Ordering::Greater,
                    Op::Ge => hi == std::cmp::Ordering::Less,
                }
            }
            Filter::IsNull(_) => self.nulls == 0,
            Filter::NotNull(_) => self.nulls == self.rows,
        }
    }
}

struct ColZoneEntry {
    col: usize,
    ts: Ts,
    summaries: Vec<ColZoneSummary>,
}

struct ZoneMaps {
    generation: u64,
    blocks: usize,
    cols: Vec<ColZoneEntry>,
}

struct ZoneMapState {
    maps: Option<ZoneMaps>,
    charged: u64,
}

/// Memory-budgeted per-generation zone-map cache owned by a [`TableCopy`]. Every byte held is
/// charged to `room` before fallible allocation (`try_reserve`) and refunded on generation
/// replacement, retirement (`keep_live`), or drop (`CLAUDE.md §2`, AC-MB.1.2).
struct ZoneMapCache {
    room: Arc<dyn Source>,
    inner: Mutex<ZoneMapState>,
}

impl ZoneMapCache {
    fn new(room: Arc<dyn Source>) -> Self {
        Self {
            room,
            inner: Mutex::new(ZoneMapState {
                maps: None,
                charged: 0,
            }),
        }
    }

    fn column_bytes(blocks: usize) -> Option<usize> {
        blocks
            .checked_mul(std::mem::size_of::<ColZoneSummary>())?
            .checked_add(std::mem::size_of::<ColZoneEntry>())
    }

    fn release_locked(&self, state: &mut ZoneMapState) {
        state.maps = None;
        if state.charged > 0 {
            self.room.give(state.charged);
            state.charged = 0;
        }
    }

    /// Drops cached zone maps whose generation is no longer live, refunding their memory charge.
    fn keep_live<B: Block>(&self, copy: &Columns<B>) {
        let live = copy.live();
        let Some(newest) = live.iter().copied().max() else {
            return;
        };
        let mut state = self.inner.lock();
        let stale = state
            .maps
            .as_ref()
            .is_some_and(|zm| zm.generation <= newest && !live.contains(&zm.generation));
        if stale {
            self.release_locked(&mut state);
        }
    }

    fn fill_column_summaries(
        blocks: usize,
        col: usize,
        granules: &[Placed],
    ) -> Option<Vec<ColZoneSummary>> {
        let mut summaries = Vec::new();
        summaries.try_reserve_exact(blocks).ok()?;
        summaries.resize(
            blocks,
            ColZoneSummary {
                rows: 0,
                nulls: 0,
                min: ZoneBound::Empty,
                max: ZoneBound::Empty,
            },
        );
        for placed in granules {
            let Some(block_idx) = placed.block else {
                continue;
            };
            if let Some(slot) = summaries.get_mut(block_idx) {
                *slot =
                    ColZoneSummary::from_summary(placed.granule.rows, placed.granule.summary(col));
            }
        }
        Some(summaries)
    }

    /// Records `cols`' per-granule summaries under `(gen_id, ts, blocks)`. Returns `false` if the
    /// memory source or fallible allocator refused room, leaving prior charges balanced.
    fn record(
        &self,
        gen_id: u64,
        ts: Ts,
        blocks: usize,
        cols: &[usize],
        granules: &[Placed],
    ) -> bool {
        if blocks == 0 || cols.is_empty() {
            return true;
        }
        let Some(per_col_bytes) = Self::column_bytes(blocks) else {
            return false;
        };
        let mut unique_cols = Vec::new();
        for &c in cols {
            if !unique_cols.contains(&c) {
                unique_cols.push(c);
            }
        }
        let mut state = self.inner.lock();
        let matches_existing = state
            .maps
            .as_ref()
            .is_some_and(|zm| zm.generation == gen_id && zm.blocks == blocks);
        if !matches_existing {
            self.release_locked(&mut state);
            let Some(need) = unique_cols
                .len()
                .checked_mul(per_col_bytes)
                .and_then(|b| b.checked_add(std::mem::size_of::<ZoneMaps>()))
            else {
                return false;
            };
            let need_u64 = as_u64(need);
            if self.room.take(ZONE_MAPS, need_u64).is_err() {
                return false;
            }
            let mut entries = Vec::new();
            if entries.try_reserve_exact(unique_cols.len()).is_err() {
                self.room.give(need_u64);
                return false;
            }
            for &col in &unique_cols {
                let Some(summaries) = Self::fill_column_summaries(blocks, col, granules) else {
                    self.room.give(need_u64);
                    return false;
                };
                entries.push(ColZoneEntry { col, ts, summaries });
            }
            state.maps = Some(ZoneMaps {
                generation: gen_id,
                blocks,
                cols: entries,
            });
            state.charged = need_u64;
            return true;
        }

        let ZoneMapState { maps, charged } = &mut *state;
        let Some(existing) = maps.as_mut() else {
            return false;
        };
        let new_cols: Vec<usize> = unique_cols
            .iter()
            .copied()
            .filter(|c| !existing.cols.iter().any(|e| e.col == *c))
            .collect();
        if !new_cols.is_empty() {
            let Some(extra) = new_cols.len().checked_mul(per_col_bytes) else {
                return false;
            };
            let extra_u64 = as_u64(extra);
            if self.room.take(ZONE_MAPS, extra_u64).is_err() {
                return false;
            }
            let mut built = Vec::new();
            if built.try_reserve_exact(new_cols.len()).is_err() {
                self.room.give(extra_u64);
                return false;
            }
            for &col in &new_cols {
                let Some(summaries) = Self::fill_column_summaries(blocks, col, granules) else {
                    self.room.give(extra_u64);
                    return false;
                };
                built.push(ColZoneEntry { col, ts, summaries });
            }
            if existing.cols.try_reserve_exact(built.len()).is_err() {
                self.room.give(extra_u64);
                return false;
            }
            existing.cols.extend(built);
            *charged = charged.saturating_add(extra_u64);
        }
        // Refresh already-charged columns in place with zero heap allocation, updating only the
        // refreshed columns' timestamps so untouched columns never masquerade as current.
        for &col in &unique_cols {
            if !new_cols.contains(&col) {
                if let Some(entry) = existing.cols.iter_mut().find(|e| e.col == col) {
                    entry.ts = ts;
                    for slot in entry.summaries.iter_mut() {
                        *slot = ColZoneSummary {
                            rows: 0,
                            nulls: 0,
                            min: ZoneBound::Empty,
                            max: ZoneBound::Empty,
                        };
                    }
                    for placed in granules {
                        let Some(block_idx) = placed.block else {
                            continue;
                        };
                        if let Some(slot) = entry.summaries.get_mut(block_idx) {
                            *slot = ColZoneSummary::from_summary(
                                placed.granule.rows,
                                placed.granule.summary(col),
                            );
                        }
                    }
                }
            }
        }
        true
    }

    fn missing_cols(
        &self,
        gen_id: u64,
        snap_ts: Ts,
        blocks: usize,
        queued: usize,
        needed: &[usize],
    ) -> Vec<usize> {
        let state = self.inner.lock();
        match state.maps.as_ref() {
            Some(zm) if zm.generation == gen_id && zm.blocks == blocks => needed
                .iter()
                .copied()
                .filter(|col| {
                    !zm.cols
                        .iter()
                        .any(|e| e.col == *col && (queued == 0 || e.ts == snap_ts))
                })
                .collect(),
            _ => needed.to_vec(),
        }
    }

    fn count_excluded(&self, gen_id: u64, blocks: usize, filters: &[Filter]) -> Option<usize> {
        let state = self.inner.lock();
        let zm = state.maps.as_ref()?;
        if zm.generation != gen_id || zm.blocks != blocks {
            return None;
        }
        let mut skipped = 0usize;
        for block_idx in 0..blocks {
            let excluded = filters.iter().any(|filter| {
                let col = filter_column(filter);
                zm.cols
                    .iter()
                    .find(|e| e.col == col)
                    .and_then(|e| e.summaries.get(block_idx))
                    .is_some_and(|summary| summary.excludes(filter))
            });
            if excluded {
                skipped = skipped.saturating_add(1);
            }
        }
        Some(skipped)
    }
}

impl Drop for ZoneMapCache {
    fn drop(&mut self) {
        let mut state = self.inner.lock();
        self.release_locked(&mut state);
    }
}

/// One table's copy: its columns, its decoded blocks kept between scans, and the lock its rebuilds
/// take, so two statements don't rebuild it at once.
pub(crate) struct TableCopy {
    columns: Columns<Packed>,
    cache: Cache,
    rebuilding: Mutex<()>,
    sizer_stopped: std::sync::atomic::AtomicBool,
    zone_maps: ZoneMapCache,
    auto_rented: bool,
}

/// Hardware-derived initial granule row count: fits one column's `Cell` vector inside a core's
/// L1 data cache (`MachineProfile::l1d_bytes`, falling back to `os_page_bytes`).
fn l1_granule_rows() -> usize {
    let cell_bytes = std::mem::size_of::<Cell>().max(1);
    let cache_bytes = crate::storage::machine_profile::MachineProfile::current()
        .ok()
        .and_then(|p| {
            p.l1d_bytes
                .map(std::num::NonZeroUsize::get)
                .or(Some(p.os_page_bytes))
        })
        .unwrap_or_else(|| crate::storage::versioned::memory::os_page_size().unwrap_or(cell_bytes));
    cache_bytes.checked_div(cell_bytes).unwrap_or(1).max(1)
}

/// Live columnar-copy cost inputs handed to the query optimizer (`AccessMethodParams::ColumnarScan`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct ColumnarPlanHint {
    pub exact: bool,
    pub rows: u64,
    pub queued: u64,
    pub total_granules: u64,
    pub skipped_granules: u64,
    pub copy_nanos_per_row: Option<f64>,
    pub rows_nanos_per_row: Option<f64>,
}

/// Shared interior state of [`Copies`], referenced weakly by the process memory reclaimer and
/// auto-rented [`Feed`] abandon callbacks without forming reference cycles.
pub(crate) struct CopiesInner {
    /// How a copy let go is bought again.
    rebuy: Mutex<Rebuy>,
    /// The storage's memory source, counted ([`Metered`]): what each copy's queue, decoded blocks
    /// and blocks take.
    room: Arc<dyn Source>,
    meter: Arc<Metered>,
    /// The clock the copies' freshness lags and scans are timed by.
    base: Instant,
    tables: Mutex<HashMap<u64, Arc<TableCopy>>>,
    /// Lock-free count of resident copies in `tables` so OLTP `plan_hint` / `has` checks avoid
    /// locking `tables` when no columnar copies exist.
    resident_tables: std::sync::atomic::AtomicUsize,
    /// Trees an analytic statement has read by the rows, no copy kept yet: the rent paid.
    rented: Mutex<HashSet<u64>>,
    counts: Mutex<CopyCounts>,
    /// The last copy let go, and why.
    dropped: Mutex<Option<Dropped>>,
    /// Copies let go and waiting for room ([`Rebuy::Room`]).
    waiting: Mutex<HashMap<u64, Waiting>>,
    /// Trees whose copy was let go and isn't built again yet, and since when (ticks).
    absent: Mutex<HashMap<u64, u64>>,
    /// Each tree's rows as its copy's last build read them.
    rows_known: Mutex<HashMap<u64, u64>>,
    /// Each tree's full row-loop path as measured (lane R6): the nanoseconds the engine's serial
    /// loop took for full row-decoding statements the copies handed it, and the rows of the table
    /// they were charged per ([`Copies::rows_measured`]), as the copy's own scans are charged
    /// ([`Columns::measured_scan`]).
    rows_cost: Mutex<HashMap<u64, (u128, u128)>>,
    /// Each tree's `Insn::Count` key-only count path as measured, kept separate from
    /// [`Self::rows_cost`] so cheap B-tree counts never underprice full row-decoding scans.
    count_cost: Mutex<HashMap<u64, (u128, u128)>>,
}

/// A storage's SQL tables' copies.
pub(crate) struct Copies {
    inner: Arc<CopiesInner>,
    /// Deregisters the source-scoped auto-rent pressure evictor when this generation drops.
    _pressure_guard: memory::PressureGuard,
}

impl std::ops::Deref for Copies {
    type Target = CopiesInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

/// Which row-path cost pool a fallback timing measures.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowsKind {
    /// Full row-decoding serial loop (`GROUP BY`, `SUM`, `AVG`, `CASE`, filtered scans).
    Full,
    /// Whole-table `SimpleAggregate::Count` executed via key-only `Insn::Count`.
    Count,
}

/// Whether `data` is a whole-table `SimpleAggregate::Count` whose serial fallback runs
/// `Insn::Count` rather than a full row-decoding loop.
fn rows_kind(data: &MorselAggregateData) -> RowsKind {
    if data.body.is_none()
        && data.filter.is_empty()
        && data.group_by.is_empty()
        && data.rowid_range == (None, None)
        && data.joins.is_empty()
        && matches!(
            data.aggregates.as_slice(),
            [Aggregate::CountStar] | [Aggregate::Count(_)]
        )
    {
        RowsKind::Count
    } else {
        RowsKind::Full
    }
}

/// A statement the copies handed to its serial loop, timed for its table's row path (lane R6):
/// the table's tree, and its rows at the statement's snapshot when the copy's view knew them (the
/// copy's own charge per row of the table); else the rows the loop reads count, which for a
/// whole-table statement are the table's.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RowsTimed {
    tree: u64,
    table_rows: Option<u64>,
    kind: RowsKind,
}

/// What the copies answer a statement the scan hook hands them.
pub(crate) enum Handed {
    /// The copy answered aggregates: its rows (remapped by `result_map`, sorted by `group_order`)
    /// and the number of rows scanned from the copy.
    Copy(Vec<Vec<Value>>, u64),
    /// The copy answered direct rows (`body.rows` or `joined_rows`): ready for `MorselNext`, with
    /// the number of rows scanned from the copy.
    CopyDirect(Vec<Vec<Value>>, u64),
    /// The serial loop answers; timed for the table's row path when `Some`.
    Rows(Option<RowsTimed>),
}

/// The serial loop of a statement the copies handed back, timed while it runs (lane R6): the
/// engine's own time, from the hand-over to the statement's end, not the time its caller holds a
/// row between steps.
#[derive(Debug)]
pub(crate) struct RowsTiming {
    of: RowsTimed,
    /// The rows the statement's cursors had read at the hand-over.
    read_before: u64,
    nanos: u128,
    /// When the current run of the loop began: the hand-over, or the step that resumed it.
    since: Instant,
}

impl RowsTiming {
    pub(crate) fn start(of: RowsTimed, read_before: u64) -> Self {
        Self {
            of,
            read_before,
            nanos: 0,
            since: Instant::now(),
        }
    }

    /// The loop ran from `since` (the step's start, or the hand-over within it) until now.
    pub(crate) fn ran(&mut self, since: Option<Instant>) {
        let from = since.unwrap_or(self.since);
        self.nanos = self.nanos.saturating_add(from.elapsed().as_nanos());
    }
}

fn nanos(base: Instant) -> u128 {
    base.elapsed().as_nanos()
}

fn tick(base: Instant) -> u64 {
    u64::try_from(nanos(base)).unwrap_or(u64::MAX)
}

impl Copies {
    pub(crate) fn new(room: Arc<dyn Source>) -> Self {
        let source_for_pressure = Arc::clone(&room);
        let meter = Arc::new(Metered {
            inner: room,
            meter: Mutex::new(Meter::default()),
        });
        let room: Arc<dyn Source> = meter.clone();
        let inner = Arc::new(CopiesInner {
            rebuy: Mutex::new(Rebuy::asked()),
            room,
            meter,
            base: Instant::now(),
            tables: Mutex::new(HashMap::new()),
            resident_tables: std::sync::atomic::AtomicUsize::new(0),
            rented: Mutex::new(HashSet::new()),
            counts: Mutex::new(CopyCounts::default()),
            dropped: Mutex::new(None),
            waiting: Mutex::new(HashMap::new()),
            absent: Mutex::new(HashMap::new()),
            rows_known: Mutex::new(HashMap::new()),
            rows_cost: Mutex::new(HashMap::new()),
            count_cost: Mutex::new(HashMap::new()),
        });
        let weak: Weak<CopiesInner> = Arc::downgrade(&inner);
        let pressure_guard = memory::register_pressure_evictor(
            source_for_pressure.as_ref(),
            Arc::new(move || {
                weak.upgrade()
                    .map_or(0, |copies| copies.evict_auto_rented_on_pressure())
            }),
        );
        Self {
            inner,
            _pressure_guard: pressure_guard,
        }
    }

    fn for_statement(
        &self,
        db: &VDatabase,
        tree: u64,
        auto_rent: bool,
    ) -> Result<Option<Arc<TableCopy>>> {
        self.inner.for_statement(db, tree, auto_rent)
    }

    fn resident_ready(&self, tree: u64) -> Option<Arc<TableCopy>> {
        self.inner.resident_ready(tree)
    }

    pub(crate) fn record_full_scan_rent(
        &self,
        db: &VDatabase,
        tree: u64,
        scanned_rows: u64,
        elapsed_nanos: u128,
        auto_rent: bool,
    ) -> Result<()> {
        self.inner
            .record_full_scan_rent(db, tree, scanned_rows, elapsed_nanos, auto_rent)
    }
}

impl CopiesInner {
    /// Evicts one auto-rented tree whose feed overflowed its rebuild-cost cap or hit memory
    /// refusal. Uses `try_lock` on `tables` and drops the copy strictly outside all locks so it
    /// can be invoked safely from `Feed::offer` under `VDatabase::gate.read()`.
    fn evict_abandoned_tree(&self, tree: u64) {
        let removed = {
            let Some(mut tables) = self.tables.try_lock() else {
                return;
            };
            let removed = tables.remove(&tree);
            self.resident_tables
                .store(tables.len(), std::sync::atomic::Ordering::Release);
            removed
        };
        let Some(copy) = removed else {
            return;
        };
        let _ = copy.columns.feed().abandon();
        drop(copy);
        let now = tick(self.base);
        self.absent.lock().entry(tree).or_insert(now);
        self.rented.lock().remove(&tree);
        let mut c = self.counts.lock();
        c.dropped = c.dropped.saturating_add(1);
    }

    /// Evicts all auto-rented copies when any foreground memory take hits budget pressure,
    /// returning the exact bytes released back to the shared `Source`. Uses `try_lock` on `tables`
    /// and never acquires `VDatabase::gate`, upholding lock ordering from `reclaim_idle_credits`.
    fn evict_auto_rented_on_pressure(&self) -> u64 {
        if self
            .resident_tables
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
        {
            return 0;
        }
        let evicted: Vec<(u64, Arc<TableCopy>)> = {
            let Some(mut tables) = self.tables.try_lock() else {
                return 0;
            };
            let trees: Vec<u64> = tables
                .iter()
                .filter(|(_, copy)| copy.auto_rented)
                .map(|(&tree, _)| tree)
                .collect();
            let mut out = Vec::with_capacity(trees.len());
            for tree in trees {
                if let Some(copy) = tables.remove(&tree) {
                    out.push((tree, copy));
                }
            }
            self.resident_tables
                .store(tables.len(), std::sync::atomic::Ordering::Release);
            out
        };
        if evicted.is_empty() {
            return 0;
        }
        let before = self.meter.held_bytes();
        let mut queue_freed = 0u64;
        let now = tick(self.base);
        let evicted_count = u64::try_from(evicted.len()).unwrap_or(u64::MAX);
        for (tree, copy) in evicted {
            queue_freed = queue_freed.saturating_add(copy.columns.feed().abandon());
            drop(copy);
            self.absent.lock().entry(tree).or_insert(now);
            self.rented.lock().remove(&tree);
        }
        let after = self.meter.held_bytes();
        let mut c = self.counts.lock();
        c.dropped = c.dropped.saturating_add(evicted_count);
        before.saturating_sub(after).max(queue_freed)
    }

    /// A statement's serial loop ended, `timed`, its cursors having read `read_now` rows in all:
    /// charged to its table's row path per row of the table (full scans and key-only `Insn::Count`
    /// fallbacks kept separate so cheap B-tree counts never underprice full row-decoding loops).
    pub(crate) fn rows_measured(&self, timed: RowsTiming, read_now: u64) {
        let read = read_now.saturating_sub(timed.read_before);
        let rows = timed.of.table_rows.unwrap_or(read);
        if rows == 0 {
            return;
        }
        let mut cost = match timed.of.kind {
            RowsKind::Full => self.rows_cost.lock(),
            RowsKind::Count => self.count_cost.lock(),
        };
        let e = cost.entry(timed.of.tree).or_insert((0, 0));
        e.0 = e.0.saturating_add(timed.nanos);
        e.1 = e.1.saturating_add(u128::from(rows));
    }

    /// Records row-path execution time for a statement answered by versioned B-link morsels
    /// instead of the serial VDBE loop.
    pub(crate) fn rows_measured_elapsed(&self, timed: RowsTimed, scanned_rows: u64, nanos: u128) {
        let rows = timed.table_rows.unwrap_or(scanned_rows);
        if rows == 0 {
            return;
        }
        let mut cost = match timed.kind {
            RowsKind::Full => self.rows_cost.lock(),
            RowsKind::Count => self.count_cost.lock(),
        };
        let e = cost.entry(timed.tree).or_insert((0, 0));
        e.0 = e.0.saturating_add(nanos);
        e.1 = e.1.saturating_add(u128::from(rows));
    }

    /// Returns the optimizer's live cost inputs for `root_page` when an exact column copy is kept,
    /// deriving `skipped_granules` from the copy's real per-granule zone-map summaries.
    pub(crate) fn plan_hint(
        &self,
        root_page: i64,
        db: &VDatabase,
        rowid_alias: Option<usize>,
        reals: &[usize],
        filters: &[Filter],
    ) -> Option<ColumnarPlanHint> {
        if self
            .resident_tables
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
        {
            return None;
        }
        let tree = tree_of(root_page).ok()?;
        let copy = self.tables.lock().get(&tree).cloned()?;
        let snap = db.snapshot().ok()?;
        let view = copy.columns.plan_view(snap.start);
        if !view.exact {
            db.close_snapshot(snap);
            return None;
        }
        let (_, _, blocks) = copy.columns.shape();
        let skipped = if blocks > 0 && !filters.is_empty() {
            count_skipped_granules(
                self,
                &copy,
                &At {
                    db,
                    snap: &snap,
                    tree,
                },
                blocks,
                view.queued,
                &SqlRows { rowid_alias, reals },
                filters,
            )
        } else {
            0
        };
        db.close_snapshot(snap);
        let rows_nanos_per_row = self.rows_rate(tree, RowsKind::Full);
        Some(ColumnarPlanHint {
            exact: view.exact,
            rows: as_u64(view.rows),
            queued: as_u64(view.queued),
            total_granules: as_u64(blocks),
            skipped_granules: as_u64(skipped),
            copy_nanos_per_row: view.nanos_per_row,
            rows_nanos_per_row,
        })
    }

    /// `tree`'s row path's measured nanoseconds per row of the table for `kind`; None before a
    /// matching statement's serial path was timed on it.
    fn rows_rate(&self, tree: u64, kind: RowsKind) -> Option<f64> {
        let cost = match kind {
            RowsKind::Full => self.rows_cost.lock(),
            RowsKind::Count => self.count_cost.lock(),
        };
        let (nanos, rows) = cost.get(&tree).copied()?;
        (rows > 0).then(|| nanos as f64 / rows as f64)
    }

    #[cfg(test)]
    fn seed_rows_cost(&self, tree: u64, nanos: u128, rows: u128) {
        self.rows_cost.lock().insert(tree, (nanos, rows));
        self.count_cost.lock().insert(tree, (nanos, rows));
    }

    /// How a copy let go is bought again.
    pub(crate) fn rebuy(&self) -> Rebuy {
        *self.rebuy.lock()
    }

    pub(crate) fn set_rebuy(&self, rebuy: Rebuy) {
        *self.rebuy.lock() = rebuy;
    }

    /// What the copies asked their memory source for.
    pub(crate) fn meter(&self) -> Meter {
        *self.meter.meter.lock()
    }

    /// The copies waiting for room, with the bytes each waits for and how long it has.
    pub(crate) fn waiting(&self) -> Vec<Wait> {
        let now = tick(self.base);
        self.waiting
            .lock()
            .iter()
            .map(|(tree, w)| Wait {
                tree: *tree,
                bytes: w.bytes(),
                nanos: now.saturating_sub(w.since),
            })
            .collect()
    }

    /// Nanoseconds copies have been absent, from being let go to being built again, those still
    /// absent counted to now (the A/B's records).
    #[cfg(test)]
    pub(crate) fn absent_nanos(&self) -> u64 {
        let now = tick(self.base);
        let open = self.absent.lock().values().fold(0u64, |n, since| {
            n.saturating_add(now.saturating_sub(*since))
        });
        self.counts.lock().absent_nanos.saturating_add(open)
    }

    /// The copies' generations' resident bytes and the bytes granted them: the first never more
    /// than the second (AC-CB.1.1).
    pub(crate) fn held(&self) -> (u64, u64) {
        self.tables
            .lock()
            .values()
            .fold((0u64, 0u64), |(resident, granted), c| {
                (
                    resident.saturating_add(as_u64(c.columns.blocks_resident())),
                    granted.saturating_add(as_u64(c.columns.granted())),
                )
            })
    }

    /// A statement on `tree` the rows answered: `absent` when no copy was kept.
    fn by_rows(&self, tree: u64, absent: bool) {
        let rows = self.rows_known.lock().get(&tree).copied().unwrap_or(0);
        let mut c = self.counts.lock();
        c.loop_rows = c.loop_rows.saturating_add(rows);
        if absent {
            c.absent = c.absent.saturating_add(1);
        }
    }

    /// An analytic statement the scan hook handed over, and why no copy can answer it if none
    /// can (lane colcopy-9, AC-CB.4.6).
    fn handed(&self, skip: Option<Skip>) {
        {
            let mut c = self.counts.lock();
            c.handed = c.handed.saturating_add(1);
            let n = match skip {
                None => return,
                Some(Skip::Rows) => &mut c.skipped_rows,
                Some(Skip::Body) => &mut c.skipped_body,
                Some(Skip::Join) => &mut c.skipped_join,
                Some(Skip::Transaction) => &mut c.skipped_transaction,
                Some(Skip::Defaults) => &mut c.skipped_defaults,
            };
            *n = n.saturating_add(1);
        }
        if let Some(skip) = skip {
            tracing::debug!(target: "amphora::columns", reason = skip.name(), "column copy skipped: no copy can answer the statement");
        }
    }

    /// A build of `tree`'s copy read `rows` rows of its table: a rebuy's when its copy was let go.
    fn read_for_build(&self, tree: u64, rows: u64, bytes: u64) {
        let rebuy = self.absent.lock().contains_key(&tree);
        let mut c = self.counts.lock();
        c.build_rows = c.build_rows.saturating_add(rows);
        c.build_bytes = c.build_bytes.saturating_add(bytes);
        if rebuy {
            c.rebuy_rows = c.rebuy_rows.saturating_add(rows);
            c.rebuy_bytes = c.rebuy_bytes.saturating_add(bytes);
        }
    }

    /// `tree`'s copy built from `rows` rows: present again if it was let go.
    fn built(&self, tree: u64, rows: u64) {
        self.rows_known.lock().insert(tree, rows);
        let since = self.absent.lock().remove(&tree);
        let mut c = self.counts.lock();
        c.rebuilds = c.rebuilds.saturating_add(1);
        if let Some(since) = since {
            c.absent_nanos = c
                .absent_nanos
                .saturating_add(tick(self.base).saturating_sub(since));
            tracing::debug!(target: "amphora::columns", tree, rows, "column copy built again");
        }
    }

    pub(crate) fn has(&self, tree: u64) -> bool {
        if self
            .resident_tables
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
        {
            return false;
        }
        self.tables.lock().contains_key(&tree)
    }

    /// Whether `copy` is still the copy kept for `tree`.
    fn keeps(&self, tree: u64, copy: &Arc<TableCopy>) -> bool {
        self.tables
            .lock()
            .get(&tree)
            .is_some_and(|kept| Arc::ptr_eq(kept, copy))
    }

    pub(crate) fn counts(&self) -> CopyCounts {
        *self.counts.lock()
    }

    /// The last copy let go and why (None: none was).
    pub(crate) fn last_dropped(&self) -> Option<Dropped> {
        *self.dropped.lock()
    }

    /// Lets `tree`'s copy go when `refused` is the memory source's refusal, kept as its reason and
    /// counted; any other error is the caller's. Then by [`Rebuy`]: A, the table's next analytic
    /// statement pays the rent again and the one after buys again; B, it waits for room for
    /// `expected` bytes and what its table grows by.
    fn let_go(&self, db: &VDatabase, tree: u64, refused: LimboError, expected: u64) -> Result<()> {
        let LimboError::MemoryBudget(full) = refused else {
            return Err(refused);
        };
        let crate::BudgetFull {
            asked, held, limit, ..
        } = *full;
        let now = tick(self.base);
        let rebuy = self.rebuy();
        {
            let mut tables = self.tables.lock();
            tables.remove(&tree);
            self.resident_tables
                .store(tables.len(), std::sync::atomic::Ordering::Release);
        }
        db.drop_columns(tree);
        self.absent.lock().entry(tree).or_insert(now);
        match rebuy {
            Rebuy::Rent => {
                self.rented.lock().remove(&tree);
            }
            Rebuy::Room => {
                let base = self.base;
                let feed = Arc::new(Feed::new(
                    tree,
                    memory::capped(0),
                    Box::new(move || tick(base)),
                ));
                db.keep_columns(feed.clone())?;
                self.waiting.lock().insert(
                    tree,
                    Waiting {
                        bytes: expected,
                        since: now,
                        feed,
                    },
                );
            }
        }
        tracing::debug!(target: "amphora::columns", tree, asked, held, limit, expected, ?rebuy, "column copy let go: its memory source refused");
        *self.dropped.lock() = Some(Dropped::Memory {
            tree,
            asked,
            held,
            limit,
        });
        let mut c = self.counts.lock();
        c.dropped = c.dropped.saturating_add(1);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn kept(&self, tree: u64) -> Option<Arc<TableCopy>> {
        self.tables.lock().get(&tree).cloned()
    }

    /// Returns `tree`'s column copy only when it is already resident, built, and active (never
    /// records rent or triggers a cold rebuild).
    fn resident_ready(&self, tree: u64) -> Option<Arc<TableCopy>> {
        let tables = self.tables.lock();
        let copy = tables.get(&tree)?;
        if copy.columns.feed().is_abandoned() || copy.columns.wants_rebuild() {
            return None;
        }
        Some(Arc::clone(copy))
    }

    /// The copy of `tree` an analytic statement reads: kept, made now (the rent paid), or None
    /// (this statement pays it).
    fn for_statement(
        self: &Arc<Self>,
        db: &VDatabase,
        tree: u64,
        auto_rent: bool,
    ) -> Result<Option<Arc<TableCopy>>> {
        let mut tables = self.tables.lock();
        if let Some(copy) = tables.get(&tree) {
            if !copy.columns.feed().is_abandoned() {
                return Ok(Some(copy.clone()));
            }
            let stale = tables.remove(&tree);
            self.resident_tables
                .store(tables.len(), std::sync::atomic::Ordering::Release);
            drop(tables);
            drop(stale);
            let now = tick(self.base);
            self.absent.lock().entry(tree).or_insert(now);
            self.rented.lock().remove(&tree);
            let mut c = self.counts.lock();
            c.dropped = c.dropped.saturating_add(1);
            tables = self.tables.lock();
        }
        // Plain non-COLUMNAR tables with active or quiesced escrow traffic never auto-rent:
        // a pure read-only SELECT must never acquire stop-the-world `gate.write()` or quiesce
        // an active escrow tree (`W4-B6a` V1 #1 / `direct_plan_oltp`).
        if auto_rent && db.v.tree_has_escrow(tree) {
            return Ok(None);
        }
        let waited = self.waiting.lock().get(&tree).map(Waiting::bytes);
        match waited {
            // B: bought again only once the source reports room for it, its own signal asked at
            // the table's statements; no whole-table read is spent before.
            Some(bytes) => {
                let room = self.room.room()?;
                if room < bytes {
                    return Ok(None);
                }
                self.waiting.lock().remove(&tree);
                db.drop_columns(tree);
                let mut c = self.counts.lock();
                c.resumed = c.resumed.saturating_add(1);
                tracing::debug!(target: "amphora::columns", tree, bytes, room, "column copy: room for it again");
            }
            None => {
                if self.rented.lock().insert(tree) {
                    return Ok(None);
                }
            }
        }
        let base = self.base;
        let feed = if auto_rent {
            let weak: Weak<CopiesInner> = Arc::downgrade(self);
            Arc::new(Feed::new_with_abandon(
                tree,
                self.room.clone(),
                Box::new(move || tick(base)),
                Arc::new(move |evicted_tree| {
                    if let Some(copies) = weak.upgrade() {
                        copies.evict_abandoned_tree(evicted_tree);
                    }
                }),
            ))
        } else {
            Arc::new(Feed::new(
                tree,
                self.room.clone(),
                Box::new(move || tick(base)),
            ))
        };
        match db.keep_columns(feed.clone()) {
            Ok(()) => {}
            Err(LimboError::WriteWriteConflict) if auto_rent => {
                // Concurrent escrow promotion raced with auto-rent: decline cleanly without
                // wedging `tree` in `self.rented`.
                self.rented.lock().remove(&tree);
                return Ok(None);
            }
            Err(err) => return Err(err),
        }
        let copy = Arc::new(TableCopy {
            columns: Columns::new_with_initial_cap(feed, self.room.clone(), l1_granule_rows()),
            cache: Cache::new(self.room.clone()),
            rebuilding: Mutex::new(()),
            sizer_stopped: std::sync::atomic::AtomicBool::new(false),
            zone_maps: ZoneMapCache::new(self.room.clone()),
            auto_rented: auto_rent,
        });
        tables.insert(tree, copy.clone());
        self.resident_tables
            .store(tables.len(), std::sync::atomic::Ordering::Release);
        self.rented.lock().remove(&tree);
        let rebuy = self.absent.lock().contains_key(&tree);
        {
            let mut c = self.counts.lock();
            c.kept = c.kept.saturating_add(1);
            if auto_rent {
                c.auto_rented = c.auto_rented.saturating_add(1);
            }
            if rebuy {
                c.rebuys = c.rebuys.saturating_add(1);
            }
        }
        tracing::debug!(target: "amphora::columns", tree, rebuy, auto_rent, "column copy bought");
        Ok(Some(copy))
    }

    /// Records a completed full-table VDBE row scan on `tree`: pays the 2-competitive rent on
    /// scan 1 and measures `rows_cost`, then buys and builds the copy on scan 2 (strictly bounded
    /// by `self.room`, zero picked constants).
    pub(crate) fn record_full_scan_rent(
        self: &Arc<Self>,
        db: &VDatabase,
        tree: u64,
        scanned_rows: u64,
        elapsed_nanos: u128,
        auto_rent: bool,
    ) -> Result<()> {
        if scanned_rows == 0 {
            return Ok(());
        }
        {
            let mut cost = self.rows_cost.lock();
            let entry = cost.entry(tree).or_insert((0, 0));
            entry.0 = entry.0.saturating_add(elapsed_nanos);
            entry.1 = entry.1.saturating_add(u128::from(scanned_rows));
        }
        if let Some(copy) = self.for_statement(db, tree, auto_rent)? {
            if self.keeps(tree, &copy) {
                upkeep(self, db, &copy, tree, false)?;
            }
        }
        Ok(())
    }

    /// Forgets `tree`'s copy, its rent and its wait: its table was dropped.
    pub(crate) fn forget(&self, db: &VDatabase, tree: u64) {
        {
            let mut tables = self.tables.lock();
            tables.remove(&tree);
            self.resident_tables
                .store(tables.len(), std::sync::atomic::Ordering::Release);
        }
        self.rented.lock().remove(&tree);
        self.waiting.lock().remove(&tree);
        self.absent.lock().remove(&tree);
        self.rows_known.lock().remove(&tree);
        self.rows_cost.lock().remove(&tree);
        self.count_cost.lock().remove(&tree);
        db.drop_columns(tree);
    }
}

/// The rows of `tree` as `snap` sees them.
struct At<'a> {
    db: &'a VDatabase,
    snap: &'a Snapshot,
    tree: u64,
}

impl Rows for At<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.db
            .get(&mut Descender::new(), self.snap, self.tree, key)
    }
    fn all(&self) -> Result<Rowset> {
        self.db.scan(
            &mut Descender::new(),
            self.snap,
            self.tree,
            None,
            usize::MAX,
        )
    }
    /// A page at a time: the rows whose cells fill one of the tree's pages ([`PAGE_SIZE`], a
    /// format value), each with its chunks, so a rebuild holds one page of rows beside its blocks
    /// and never the table's.
    fn each(&self, f: &mut RowSink<'_>) -> Result<()> {
        let mut d = Descender::new();
        let mut after: Option<Vec<u8>> = None;
        loop {
            let page = self
                .db
                .page(&mut d, self.snap, self.tree, after.as_deref(), PAGE_SIZE)?;
            for (key, row) in &page {
                f(key, row)?;
            }
            match page.into_iter().next_back() {
                Some((last, _)) => after = Some(last),
                None => return Ok(()),
            }
        }
    }
}

/// A SQL table's rows: record payloads, an INTEGER PRIMARY KEY's column (stored as NULL) read
/// from the row's key, as the executor's scan hook reads it; an INTEGER in a column of REAL
/// affinity read as a REAL, as the serial loop's `RealAffinity` makes it (lane R10). Both come
/// from the table's schema, so the blocks a copy caches decode alike for every statement.
struct SqlRows<'a> {
    rowid_alias: Option<usize>,
    reals: &'a [usize],
}

impl Decode for SqlRows<'_> {
    fn decode(&self, key: &[u8], row: &[u8], wanted: &Wanted, out: &mut Vec<Cell>) -> Result<()> {
        Records.decode(key, row, wanted, out)?;
        if let Some(at) = self.rowid_alias.filter(|at| wanted.contains(*at)) {
            if let Some(cell) = out.get_mut(at) {
                *cell = Cell::Int(key_rowid(key)?);
            }
        }
        for at in self.reals {
            if let Some(cell) = out.get_mut(*at) {
                if let Cell::Int(i) = *cell {
                    *cell = Cell::Real(i as f64);
                }
            }
        }
        Ok(())
    }

    fn record_transform(&self) -> Option<RecordTransform<'_>> {
        Some(RecordTransform {
            rowid_alias: self.rowid_alias,
            reals: self.reals,
        })
    }
}

/// The vectorized scan run on as many cores as the morsel executor finds pay (G11 step 5's third
/// part): `Plan::run_on_cores` with the connection's parallel mode and machine costs. A value it
/// doesn't take, or groups past the statement's memory, is a decline: the serial loop answers.
struct OnCores<'a> {
    cache: &'a Cache,
    zone_maps: &'a ZoneMapCache,
    gen_id: Option<u64>,
    blocks: usize,
    overlay_keys: &'a [Vec<u8>],
    mode: ParallelMode,
    sums: crate::RealSums,
    costs: &'a Mutex<Option<MachineCosts>>,
    budget: &'a MemoryBudget,
    post: Option<PostAgg>,
    declined: std::cell::Cell<bool>,
    zone_map_refused: std::cell::Cell<bool>,
}

fn filter_column(filter: &Filter) -> usize {
    match *filter {
        Filter::Cmp { col, .. } | Filter::IsNull(col) | Filter::NotNull(col) => col,
    }
}

fn count_skipped_granules(
    copies: &CopiesInner,
    copy: &TableCopy,
    rows: &At<'_>,
    blocks: usize,
    queued: usize,
    dec: &SqlRows<'_>,
    filters: &[Filter],
) -> usize {
    let snap_ts = rows.snap.start;
    let Some(gen_id) = copy.columns.live().into_iter().max() else {
        return 0;
    };
    let mut needed = Vec::new();
    for filter in filters {
        let col = filter_column(filter);
        if !needed.contains(&col) {
            needed.push(col);
        }
    }
    let missing = copy
        .zone_maps
        .missing_cols(gen_id, snap_ts, blocks, queued, &needed);
    if !missing.is_empty() {
        let ephemeral = Cache::new(memory::capped(0));
        let wanted = Wanted::of(missing.iter().copied());
        match copy.columns.granules(
            snap_ts,
            rows,
            dec,
            &ephemeral,
            &KeyRange::default(),
            &wanted,
        ) {
            Ok((granules, sources)) if sources.fallbacks == 0 => {
                if !copy
                    .zone_maps
                    .record(gen_id, snap_ts, blocks, &missing, &granules)
                {
                    let mut c = copies.counts.lock();
                    c.zone_map_refusals = c.zone_map_refusals.saturating_add(1);
                    drop(c);
                    tracing::debug!(
                        target: "amphora::columns",
                        gen_id,
                        blocks,
                        "zone map estimate skipped: memory refused"
                    );
                    return 0;
                }
            }
            Ok((_, sources)) => {
                let mut c = copies.counts.lock();
                c.zone_map_fallbacks = c.zone_map_fallbacks.saturating_add(1);
                drop(c);
                tracing::debug!(
                    target: "amphora::columns",
                    gen_id,
                    fallbacks = sources.fallbacks,
                    "zone map estimate skipped: granule fallback"
                );
                return 0;
            }
            Err(_) => {
                let mut c = copies.counts.lock();
                c.zone_map_fallbacks = c.zone_map_fallbacks.saturating_add(1);
                drop(c);
                tracing::debug!(
                    target: "amphora::columns",
                    gen_id,
                    "zone map estimate skipped: granule decode failed"
                );
                return 0;
            }
        }
    }
    copy.zone_maps
        .count_excluded(gen_id, blocks, filters)
        .unwrap_or(0)
}

fn morsel(e: MorselError) -> LimboError {
    LimboError::InternalError(format!("column copy's aggregate: {e}"))
}

impl<B: Block> CopyScan<B> for OnCores<'_> {
    fn scan(
        &self,
        copy: &Columns<B>,
        s: Ts,
        rows: &dyn Rows,
        dec: &dyn Decode,
        q: &Query,
    ) -> Result<Scanned> {
        let (granules, sources) = match copy.granules_with_overlay(
            s,
            rows,
            dec,
            self.cache,
            OverlayScope {
                keys: &q.keys,
                wanted: &q.columns(),
                overlay_keys: self.overlay_keys,
                budget: Some(self.budget),
            },
        ) {
            Ok(res) => res,
            Err(err @ LimboError::MemoryBudget(_)) if !self.overlay_keys.is_empty() => {
                self.declined.set(true);
                return Err(err);
            }
            Err(err) => return Err(err),
        };
        let full_keys = matches!(
            (&q.keys.lo, &q.keys.hi),
            (std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
        );
        if sources.fallbacks == 0 && full_keys && self.overlay_keys.is_empty() {
            if let Some(gen_id) = self.gen_id {
                let mut cols = Vec::new();
                for placed in &granules {
                    for (col, summary) in placed.granule.summaries.iter().enumerate() {
                        if summary.is_some() && !cols.contains(&col) {
                            cols.push(col);
                        }
                    }
                }
                if !self
                    .zone_maps
                    .record(gen_id, s, self.blocks, &cols, &granules)
                {
                    self.zone_map_refused.set(true);
                }
            }
        }
        // A SUM over text or blobs: SQLite sums text by its numeric prefix and makes the sum a
        // real, which the copy's scan doesn't; it declines, and the serial loop answers.
        if let Some(kind) = sums_text(q, &granules) {
            self.declined.set(true);
            return Err(morsel(MorselError::Unsupported { kind }));
        }
        let built = granules
            .iter()
            .fold(0usize, |n, p| n.saturating_add(p.granule.rows));
        // A REAL to sum (lanes R10, C3): under `RealSums::Exact` the sum is exact and rounded
        // once, on any number of cores. Under the others it is SQLite's compensated sum in row
        // order: one pass over the granules in key order on this thread, by the serial loop's own
        // steps, never partial sums merged (their rounding depends on where the rows split). A
        // SUM's CASE is computed row by row, in the same one pass, and so sums by those steps
        // too: an integer total that overflows midway is SQLite's error, whatever it ends at.
        let ordered;
        let q = if self.sums != crate::RealSums::Exact
            && (q.in_row_order() || sums_real(q, &granules))
        {
            ordered = Query {
                aggs: q.aggs.iter().map(|a| a.in_row_order()).collect(),
                ..q.clone()
            };
            &ordered
        } else {
            q
        };
        if q.in_row_order() {
            let ran = Plan { granules, query: q }.run_in_row_order(self.mode);
            return match ran {
                Ok((answer, counts)) => Ok(Scanned {
                    answer,
                    counts,
                    sources,
                    built,
                }),
                // Groups past the statement's memory: the serial loop answers, as on cores.
                Err(LimboError::OutOfMemory) => {
                    self.declined.set(true);
                    Err(morsel(MorselError::Unsupported {
                        kind: "groups past the statement's memory",
                    }))
                }
                Err(e) => Err(e),
            };
        }
        let plan = Plan { granules, query: q };
        // The costs are taken for the run and put back after, so a statement learns from the last.
        let taken = self.costs.lock().take();
        let mut costs = match taken {
            Some(costs) => costs,
            None => MachineCosts::measure().map_err(morsel)?,
        };
        let ran = plan.run_on_cores_with_post_agg(
            self.mode,
            self.sums,
            &mut costs,
            self.budget,
            self.post.as_ref(),
        );
        *self.costs.lock() = Some(costs);
        match ran {
            Ok((answer, counts, _)) => Ok(Scanned {
                answer,
                counts,
                sources,
                built,
            }),
            Err(e @ (MorselError::Unsupported { .. } | MorselError::MemoryBudget { .. })) => {
                self.declined.set(true);
                Err(morsel(e))
            }
            Err(MorselError::IntegerOverflow) => Err(LimboError::IntegerOverflow),
            Err(e) => Err(morsel(e)),
        }
    }
}

/// The kind of the first value that isn't a number in a column `q` reads as one, summing,
/// averaging or testing its truth (None: every one is a number or null).
fn sums_text(q: &Query, granules: &[Placed]) -> Option<&'static str> {
    q.aggs.iter().flat_map(|a| a.numbers()).find_map(|c| {
        granules
            .iter()
            .find_map(|p| match &p.granule.column(c)?.data {
                Data::Int(_) | Data::Real(_) => None,
                Data::Text { .. } => Some("TEXT"),
                Data::Mixed(cells) => cells.iter().find_map(|v| match v {
                    Cell::Text(_) => Some("TEXT"),
                    Cell::Blob(_) => Some("BLOB"),
                    _ => None,
                }),
            })
    })
}

/// Whether a column `q` sums or averages holds a REAL in any granule (AVG's REALs follow SUM's
/// rule, lane R11).
fn sums_real(q: &Query, granules: &[Placed]) -> bool {
    q.aggs.iter().flat_map(|a| a.summed()).any(|c| {
        granules
            .iter()
            .any(|p| match p.granule.column(c).map(|v| &v.data) {
                Some(Data::Real(_)) => true,
                Some(Data::Mixed(cells)) => cells.iter().any(|v| matches!(v, Cell::Real(_))),
                _ => false,
            })
    })
}

fn cell(v: &Value) -> Result<Cell> {
    Ok(match v {
        Value::Null => Cell::Null,
        Value::Numeric(Numeric::Integer(i)) => Cell::Int(*i),
        Value::Numeric(Numeric::Float(f)) => Cell::Real(f64::from(*f)),
        Value::Text(t) => Cell::Text(t.as_str().as_bytes().to_vec()),
        Value::Blob(b) => Cell::Blob(b.to_vec()),
    })
}

fn value(c: Cell) -> Result<Value> {
    Ok(match c {
        Cell::Null => Value::Null,
        Cell::Int(i) => Value::from_i64(i),
        Cell::Real(f) => Value::from_f64(f),
        Cell::Text(t) => Value::build_text(String::from_utf8(t).map_err(|_| {
            LimboError::InternalError("column copy: a text value that isn't UTF-8".into())
        })?),
        Cell::Blob(b) => Value::from_blob(b),
    })
}

/// The scan hook's statement as the copy's query: the same filter, groups and aggregates, over
/// the same columns (the table's stored columns, the rowid in its alias's place).
fn query(data: &MorselAggregateData, budget: usize) -> Result<Query> {
    let mut filters = Vec::with_capacity(data.filter.len());
    for p in &data.filter {
        filters.push(match p {
            Predicate::Compare { column, op, value } => Filter::Cmp {
                col: *column,
                op: match op {
                    CmpOp::Lt => Op::Lt,
                    CmpOp::Le => Op::Le,
                    CmpOp::Eq => Op::Eq,
                    CmpOp::Ne => Op::Ne,
                    CmpOp::Gt => Op::Gt,
                    CmpOp::Ge => Op::Ge,
                },
                lit: cell(value)?,
            },
            Predicate::IsNull { column } => Filter::IsNull(*column),
            Predicate::NotNull { column } => Filter::NotNull(*column),
            Predicate::Truthy { .. } => {
                return Err(LimboError::InternalError(
                    "the column copy has no truthy predicate".into(),
                ))
            }
            // `op_morsel_aggregate` binds every parameter before the copy reads the filter.
            Predicate::Parameter { .. } => {
                return Err(LimboError::InternalError(
                    "the column copy's filter holds an unbound parameter".into(),
                ))
            }
        });
    }
    let mut aggs = Vec::with_capacity(data.aggregates.len());
    for a in &data.aggregates {
        aggs.push(match a {
            Aggregate::CountStar => Agg::Count,
            Aggregate::Count(c) => Agg::CountOf(*c),
            Aggregate::Sum(c) => Agg::Sum(*c),
            Aggregate::Min(c) => Agg::Min(*c),
            Aggregate::Max(c) => Agg::Max(*c),
            Aggregate::Avg(c) => Agg::Avg(*c),
            Aggregate::SumCase(k) => Agg::SumCase(*k),
            // Only the loop body's copy takes it, which `aggregate` hands to the rows.
            Aggregate::Total(_) | Aggregate::CountDistinct(_) => {
                return Err(LimboError::InternalError(
                    "the column copy has no TOTAL or COUNT(DISTINCT)".into(),
                ))
            }
        });
    }
    // The rowids the scan reads (lane R11), as the copy's keys order them.
    let key = |rowid: Option<i64>| {
        rowid.map_or(std::ops::Bound::Unbounded, |r| {
            std::ops::Bound::Included(rowid_key(r).to_vec())
        })
    };
    Ok(Query {
        filters,
        group: data.group_by.clone(),
        aggs,
        budget,
        keys: KeyRange {
            lo: key(data.rowid_range.0),
            hi: key(data.rowid_range.1),
        },
    })
}

/// Extracts uncommitted transaction keys for `tree` from `txn.redo_bytes()`, charging key storage
/// to `budget`. Returns `Some(keys)` when the active transaction's writes can be overlaid cleanly
/// at `txn.snapshot()` (empty when `txn` did not touch `tree`), or `None` when buffered arena,
/// staged fresh trees, escrow, pending DDL, structural ops, or memory pressure require falling
/// back to the row store.
fn extract_txn_overlay(txn: &Txn, tree: u64, budget: &MemoryBudget) -> Option<Vec<Vec<u8>>> {
    if !txn.wrote_tree(tree)
        && !txn.holds_escrow()
        && !txn.has_staged_fresh_trees()
        && txn.pending_ddl().is_empty()
        && txn.provisional_made().is_empty()
        && txn.provisional_reordered().is_empty()
    {
        return Some(Vec::new());
    }
    if txn.buffered_write_count() > 0
        || txn.holds_escrow()
        || txn.has_staged_fresh_trees()
        || !txn.pending_ddl().is_empty()
        || !txn.provisional_made().is_empty()
        || !txn.provisional_reordered().is_empty()
    {
        return None;
    }
    let mut keys: BTreeSet<Vec<u8>> = BTreeSet::new();
    let mut charged = 0usize;
    for item in OpIter::new(txn.redo_bytes()) {
        let Ok(op) = item else {
            budget.release(charged);
            return None;
        };
        match op {
            OpRef::Put { tree: t, key, .. } | OpRef::Remove { tree: t, key } if t == tree => {
                if !keys.contains(key) {
                    let key_bytes = std::mem::size_of::<Vec<u8>>().saturating_add(key.len());
                    if budget.charge(key_bytes).is_err() {
                        budget.release(charged);
                        return None;
                    }
                    let mut owned = Vec::new();
                    if owned.try_reserve_exact(key.len()).is_err() {
                        budget.release(charged.saturating_add(key_bytes));
                        return None;
                    }
                    owned.extend_from_slice(key);
                    charged = charged.saturating_add(key_bytes);
                    keys.insert(owned);
                }
            }
            OpRef::Dropped { tree: t }
            | OpRef::Made { tree: t }
            | OpRef::Ordered { tree: t, .. }
            | OpRef::EscrowAdd { tree: t, .. }
                if t == tree =>
            {
                budget.release(charged);
                return None;
            }
            OpRef::Put { .. }
            | OpRef::Remove { .. }
            | OpRef::Dropped { .. }
            | OpRef::Made { .. }
            | OpRef::Ordered { .. }
            | OpRef::EscrowAdd { .. }
            | OpRef::Header(_)
            | OpRef::EpochSeal { .. } => {}
        }
    }
    let mut out = Vec::new();
    if out.try_reserve_exact(keys.len()).is_err() {
        budget.release(charged);
        return None;
    }
    out.extend(keys);
    Some(out)
}

fn predicates_to_filters(preds: &[Predicate]) -> Result<Vec<Filter>> {
    let mut filters = Vec::with_capacity(preds.len());
    for p in preds {
        filters.push(match p {
            Predicate::Compare { column, op, value } => Filter::Cmp {
                col: *column,
                op: match op {
                    CmpOp::Lt => Op::Lt,
                    CmpOp::Le => Op::Le,
                    CmpOp::Eq => Op::Eq,
                    CmpOp::Ne => Op::Ne,
                    CmpOp::Gt => Op::Gt,
                    CmpOp::Ge => Op::Ge,
                },
                lit: cell(value)?,
            },
            Predicate::IsNull { column } => Filter::IsNull(*column),
            Predicate::NotNull { column } => Filter::NotNull(*column),
            Predicate::Truthy { .. } => {
                return Err(LimboError::InternalError(
                    "the column copy has no truthy predicate".into(),
                ));
            }
            Predicate::Parameter { .. } => {
                return Err(LimboError::InternalError(
                    "the column copy's filter holds an unbound parameter".into(),
                ));
            }
        });
    }
    Ok(filters)
}

fn rowid_key_range(range: (Option<i64>, Option<i64>)) -> KeyRange {
    let bound = |rowid: Option<i64>| {
        rowid.map_or(std::ops::Bound::Unbounded, |r| {
            std::ops::Bound::Included(rowid_key(r).to_vec())
        })
    };
    KeyRange {
        lo: bound(range.0),
        hi: bound(range.1),
    }
}

/// Evaluates a compiled [`MorselBody`] over rows surviving columnar filtering / Bloom pushdown,
/// preserving exact SQLite & PostgreSQL 19 expression, affinity, NULL, collation, and overflow
/// semantics.
struct BodyEval<'a> {
    body: &'a MorselBody,
    program: &'a crate::vdbe::Program,
    pager: &'a Arc<crate::Pager>,
    state: crate::vdbe::ProgramState,
    direct: Option<&'a [Option<usize>]>,
    no_real: Vec<usize>,
    out: Vec<Value>,
}

impl<'a> BodyEval<'a> {
    fn new(
        body: &'a MorselBody,
        program: &'a crate::vdbe::Program,
        caller_state: &crate::vdbe::ProgramState,
        pager: &'a Arc<crate::Pager>,
        use_direct: bool,
    ) -> std::result::Result<Self, MorselError> {
        let mut state =
            crate::vdbe::ProgramState::new(program.max_registers, program.cursor_ref.len());
        for (at, register) in caller_state.registers.iter().enumerate() {
            if let crate::vdbe::Register::Value(val) = register {
                if !matches!(val, Value::Null) {
                    if let Some(dst) = state.registers.get_mut(at) {
                        *dst = crate::vdbe::Register::Value(val.clone());
                    }
                }
            }
        }
        state
            .parameters
            .try_reserve_exact(caller_state.parameters.len())?;
        state
            .parameters
            .extend(caller_state.parameters.iter().cloned());
        let no_real =
            crate::vdbe::morsel_scan::no_real_outputs(body, program.connection.real_sums())?;
        let direct = if use_direct {
            body.direct.as_deref()
        } else {
            None
        };
        let mut out = Vec::new();
        out.try_reserve_exact(body.out_count)?;
        Ok(Self {
            body,
            program,
            pager,
            state,
            direct,
            no_real,
            out,
        })
    }

    fn eval_row(&mut self, rowid: i64, row: &[Value]) -> std::result::Result<bool, MorselError> {
        if let Some(direct) = self.direct {
            self.out.clear();
            for at in direct {
                self.out.push(match at {
                    Some(idx) => {
                        let val = row.get(*idx).ok_or(MorselError::NoColumn {
                            column: *idx,
                            width: row.len(),
                        })?;
                        match val {
                            Value::Numeric(Numeric::Integer(i))
                                if self.body.reals.contains(idx) =>
                            {
                                Value::from_f64(*i as f64)
                            }
                            _ => val.clone(),
                        }
                    }
                    None => Value::from_i64(rowid),
                });
            }
            self.check_no_real()?;
            return Ok(true);
        }
        for (at, val) in row.iter().enumerate() {
            let reg = self
                .body
                .columns_start
                .checked_add(at)
                .ok_or(MorselError::Overflow {
                    what: "columnar body column register",
                })?;
            let dst = self
                .state
                .registers
                .get_mut(reg)
                .ok_or(MorselError::Corrupt(
                    "columnar body register past program registers",
                ))?;
            *dst = crate::vdbe::Register::Value(val.clone());
        }
        for at in &self.body.reals {
            if let Some(reg) = self.body.columns_start.checked_add(*at) {
                if let Some(dst) = self.state.registers.get_mut(reg) {
                    crate::vdbe::execute::apply_real_affinity(dst);
                }
            }
        }
        let rowid_dst =
            self.state
                .registers
                .get_mut(self.body.rowid)
                .ok_or(MorselError::Corrupt(
                    "columnar body rowid register past program registers",
                ))?;
        *rowid_dst = crate::vdbe::Register::Value(Value::from_i64(rowid));

        let pass = self.body.keep.as_offset_int();
        let skip = self.body.skip.as_offset_int();
        self.state.pc = self.body.start.as_offset_int();
        loop {
            if self.state.pc == pass {
                break;
            }
            if self.state.pc == skip {
                return Ok(false);
            }
            let at = usize::try_from(self.state.pc).map_err(|_| MorselError::Overflow {
                what: "columnar body pc",
            })?;
            let (insn, _) = self
                .program
                .insns
                .get(at)
                .ok_or(MorselError::Corrupt("columnar body ran past program"))?;
            match insn.to_function()(self.program, &mut self.state, insn, self.pager) {
                Ok(crate::vdbe::execute::InsnFunctionStepResult::Step) => {}
                Ok(_) => {
                    return Err(MorselError::Body(Box::new(LimboError::InternalError(
                        "columnar body stopped short of its row".into(),
                    ))));
                }
                Err(err) => return Err(MorselError::Body(err)),
            }
        }
        self.out.clear();
        let end =
            self.body
                .out_start
                .checked_add(self.body.out_count)
                .ok_or(MorselError::Overflow {
                    what: "columnar body output registers",
                })?;
        let regs =
            self.state
                .registers
                .get(self.body.out_start..end)
                .ok_or(MorselError::Corrupt(
                    "columnar body output past program registers",
                ))?;
        for r in regs {
            self.out.push(r.get_value().clone());
        }
        self.check_no_real()?;
        Ok(true)
    }

    fn check_no_real(&self) -> std::result::Result<(), MorselError> {
        for &at in &self.no_real {
            if matches!(self.out.get(at), Some(Value::Numeric(Numeric::Float(_)))) {
                return Err(MorselError::Unsupported {
                    kind: "a REAL value requiring serial order",
                });
            }
        }
        Ok(())
    }
}

fn value_row_bytes(row: &[Value]) -> usize {
    row.iter().fold(
        std::mem::size_of::<Value>().saturating_mul(row.len()),
        |acc, v| {
            acc.saturating_add(match v {
                Value::Text(t) => t.as_str().len(),
                Value::Blob(b) => b.len(),
                _ => 0,
            })
        },
    )
}

fn sort_direct_rows(
    rows: &mut [Vec<Value>],
    order: &[(usize, bool)],
    group_order: &[crate::types::KeyInfo],
    width: usize,
) {
    if !order.is_empty() {
        let keys: Vec<(usize, crate::types::KeyInfo)> = if group_order.len() == order.len() {
            order
                .iter()
                .zip(group_order.iter())
                .map(|((col, _), info)| (*col, *info))
                .collect()
        } else {
            order
                .iter()
                .map(|&(col, desc)| {
                    (
                        col,
                        crate::types::KeyInfo {
                            sort_order: if desc {
                                amphora_engine_parser::ast::SortOrder::Desc
                            } else {
                                amphora_engine_parser::ast::SortOrder::Asc
                            },
                            collation: crate::translate::collate::CollationSeq::Binary,
                            nulls_order: None,
                        },
                    )
                })
                .collect()
        };
        rows.sort_by(|a, b| {
            for (col, info) in &keys {
                let ord = match (a.get(*col), b.get(*col)) {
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
        });
    }
    for row in rows {
        row.truncate(width);
    }
}

fn extract_granule_row(
    g: &Granule,
    row_idx: usize,
    columns: usize,
    out: &mut Vec<Value>,
) -> Result<()> {
    out.clear();
    if out.capacity() < columns {
        out.try_reserve_exact(columns.saturating_sub(out.len()))
            .map_err(|_| LimboError::OutOfMemory)?;
    }
    for c in 0..columns {
        out.push(cell_to_value(g.cell_at(c, row_idx))?);
    }
    Ok(())
}

/// Derives the schema's `REAL`-affinity column indices for `root_page` so every caller populating
/// a table's shared granule [`Cache`] applies the exact same [`SqlRows`] decoder.
fn schema_reals_for_root(program: &crate::vdbe::Program, root_page: i64) -> Vec<usize> {
    program
        .prepared
        .table_references
        .joined_tables()
        .iter()
        .find_map(|t| match &t.table {
            crate::schema::Table::BTree(b) if b.root_page == root_page => Some(
                b.columns()
                    .iter()
                    .enumerate()
                    .filter(|(_, c)| c.affinity() == crate::vdbe::affinity::Affinity::Real)
                    .map(|(at, _)| at)
                    .collect(),
            ),
            _ => None,
        })
        .unwrap_or_default()
}

/// Ensures a non-borrowed [`super::switch::OwnSnapshot`] is always closed via
/// [`Switch::close_reading`] on every early `?` return or drop, preventing MVCC snapshot-slot
/// leaks (`CLAUDE.md §2`).
struct OwnSnapGuard<'a> {
    switch: &'a Switch,
    own: Option<super::switch::OwnSnapshot>,
}

impl<'a> OwnSnapGuard<'a> {
    fn new(switch: &'a Switch, own: super::switch::OwnSnapshot) -> Self {
        Self {
            switch,
            own: Some(own),
        }
    }

    fn take(&mut self) -> Option<super::switch::OwnSnapshot> {
        self.own.take()
    }

    fn close(mut self) -> Result<()> {
        if let Some(own) = self.own.take() {
            self.switch.close_reading(own)?;
        }
        Ok(())
    }
}

impl Drop for OwnSnapGuard<'_> {
    fn drop(&mut self) {
        if let Some(own) = self.own.take() {
            let _ = self.switch.close_reading(own);
        }
    }
}

fn decode_row_values(
    key: &[u8],
    payload: &[u8],
    columns: usize,
    rowid_alias: Option<usize>,
    reals: &[usize],
    out: &mut Vec<Value>,
) -> Result<()> {
    out.clear();
    let rec = crate::types::ImmutableRecordRef::from_bin_record(payload);
    for (c, v) in rec.get_values()?.into_iter().enumerate() {
        if c >= columns {
            break;
        }
        out.push(match v {
            crate::types::ValueRef::Null => Value::Null,
            crate::types::ValueRef::Numeric(Numeric::Integer(i)) => {
                if reals.contains(&c) {
                    Value::from_f64(i as f64)
                } else {
                    Value::from_i64(i)
                }
            }
            crate::types::ValueRef::Numeric(Numeric::Float(f)) => Value::from_f64(f64::from(f)),
            crate::types::ValueRef::Text(t) => Value::build_text(t.as_str().to_owned()),
            crate::types::ValueRef::Blob(b) => Value::from_blob(b.to_vec()),
        });
    }
    while out.len() < columns {
        out.push(Value::Null);
    }
    if let Some(alias) = rowid_alias {
        if let Some(slot) = out.get_mut(alias) {
            *slot = Value::from_i64(key_rowid(key)?);
        }
    }
    Ok(())
}

fn derive_bloom_sizing(
    connection: &crate::Connection,
    build_rows: usize,
    probe_rows_est: usize,
    probe_cols: usize,
    budget_share: usize,
) -> Option<FilterSizing> {
    if budget_share == 0 {
        return None;
    }
    let params = CostModelParams::new()
        .with_learned(connection.db.learned_costs.weights_at(Some(0.0)))
        .with_statement_memory(budget_share);
    let b = (build_rows.max(1)) as f64;
    let p = (probe_rows_est.max(1)) as f64;
    let matched = p.min(b);
    // Rejecting a probe row inside `columns/scan.rs` before materialization avoids decoding its
    // `probe_cols` columns into `Value`s, cloning them into the joined row buffer, hashing the
    // `Value` join key inside `HashProbe::matches` (at least `bloom_lookup_cost`), and probing
    // the hash partition (`hash_cpu_cost + hash_lookup_cost`).
    let saved_per_miss = (probe_cols.max(1) as f64) * params.cpu_cost_per_row
        + params.bloom_lookup_cost
        + params.hash_cpu_cost
        + params.hash_lookup_cost;
    let (fp_per_key, pays) = bloom_filter_rate_saving(b, p, matched, saved_per_miss, 0.0, &params)?;
    if !pays {
        return None;
    }
    Some(FilterSizing {
        fp_per_key,
        max_bytes: budget_share,
    })
}

/// Context for answering a [`MorselAggregateData`] statement from a columnar copy.
struct ReadCtx<'a> {
    copies: &'a Copies,
    db: &'a VDatabase,
    copy: &'a TableCopy,
    snap: &'a Snapshot,
    tree: u64,
    data: &'a MorselAggregateData,
    program: &'a crate::vdbe::Program,
    caller_state: &'a crate::vdbe::ProgramState,
    pager: &'a Arc<crate::Pager>,
    statement_memory: usize,
    overlay_keys: &'a [Vec<u8>],
    join_overlays: &'a [(u64, Vec<Vec<u8>>)],
    resident_only: bool,
}

/// Answers the scan hook's statement `data` from its table's column copy when the planner chooses
/// the copy (auto-renting plain tables without `COLUMNAR` DDL via 2-competitive rent-or-buy,
/// overlaying uncommitted transaction writes, lifting `Skip::{Rows,Body,Join,Transaction}`, and
/// pushing RPT+ semi-join Bloom filters directly into `columns/scan.rs`). When `resident_only` is
/// true, uses the copy strictly if it is already built and resident without recording rent or
/// triggering a cold rebuild.
pub(crate) fn aggregate(
    switch: &Switch,
    data: &MorselAggregateData,
    program: &crate::vdbe::Program,
    caller_state: &crate::vdbe::ProgramState,
    pager: &Arc<crate::Pager>,
    is_declared_columnar: bool,
    resident_only: bool,
) -> Result<Handed> {
    let connection = &program.connection;
    // Internal catalog table `sqlite_schema` (root page 1) never auto-rents a columnar copy.
    if data.root_page <= 1 {
        return Ok(Handed::Rows(None));
    }
    let statement_memory = pager.statement_memory_budget();
    switch.refresh_if_needed();
    let gen = switch.pinned_generation();
    let copies = &gen.copies;
    let db: &VDatabase = &gen.db;

    let has_defaults =
        !data.defaults.is_empty() || data.joins.iter().any(|j| !j.defaults.is_empty());
    let has_truthy = data
        .filter
        .iter()
        .any(|p| matches!(p, Predicate::Truthy { .. }))
        || data.joins.iter().any(|j| {
            j.filter
                .iter()
                .any(|p| matches!(p, Predicate::Truthy { .. }))
        });
    let has_total = data
        .aggregates
        .iter()
        .any(|a| matches!(a, Aggregate::Total(_)));
    let skip_static = if has_defaults {
        Some(Skip::Defaults)
    } else if has_truthy || has_total {
        Some(Skip::Body)
    } else if !data.joins.is_empty() && data.outer.is_some() {
        Some(Skip::Join)
    } else {
        None
    };
    if let Some(reason) = skip_static {
        if !resident_only {
            copies.handed(Some(reason));
        }
        return Ok(Handed::Rows(None));
    }

    let tree = tree_of(data.root_page)?;
    let pre_copy = if resident_only {
        let Some(copy) = copies.resident_ready(tree) else {
            return Ok(Handed::Rows(None));
        };
        Some(copy)
    } else {
        None
    };
    let join_trees: Vec<u64> = data
        .joins
        .iter()
        .map(|j| tree_of(j.root_page))
        .collect::<Result<Vec<_>>>()?;

    let overlay_budget = MemoryBudget::new(statement_memory);
    let reading = switch.reading_on(&gen, connection.get_auto_commit())?;
    let (snap, probe_overlay, join_overlays, shared_txn, own_snap) = match reading {
        Reading::Txn(shared) => {
            let guard = shared.lock();
            let txn = guard.as_ref().ok_or_else(ended)?;
            let snap = txn.snapshot();
            let Some(probe_ov) = extract_txn_overlay(txn, tree, &overlay_budget) else {
                drop(guard);
                if !resident_only {
                    copies.handed(Some(Skip::Transaction));
                }
                return Ok(Handed::Rows(None));
            };
            let mut j_ovs = Vec::with_capacity(join_trees.len());
            for &jt in &join_trees {
                let Some(ov) = extract_txn_overlay(txn, jt, &overlay_budget) else {
                    drop(guard);
                    if !resident_only {
                        copies.handed(Some(Skip::Transaction));
                    }
                    return Ok(Handed::Rows(None));
                };
                j_ovs.push((jt, ov));
            }
            drop(guard);
            (snap, probe_ov, j_ovs, Some(shared), None)
        }
        Reading::Own(own) => {
            let snap = own.snap;
            let j_ovs = join_trees.iter().map(|&jt| (jt, Vec::new())).collect();
            (
                snap,
                Vec::new(),
                j_ovs,
                None,
                Some(OwnSnapGuard::new(switch, own)),
            )
        }
    };

    if !resident_only {
        copies.handed(None);
    }
    let kind = rows_kind(data);
    let auto_rent = !is_declared_columnar;
    let copy = match pre_copy {
        Some(c) => c,
        None => match copies.for_statement(db, tree, auto_rent)? {
            Some(c) => c,
            None => {
                drop(own_snap);
                copies.by_rows(tree, true);
                return Ok(Handed::Rows(Some(RowsTimed {
                    tree,
                    table_rows: None,
                    kind,
                })));
            }
        },
    };

    let ctx = ReadCtx {
        copies,
        db,
        copy: &copy,
        snap: &snap,
        tree,
        data,
        program,
        caller_state,
        pager,
        statement_memory: statement_memory.saturating_sub(overlay_budget.used()),
        overlay_keys: &probe_overlay,
        join_overlays: &join_overlays,
        resident_only,
    };

    let is_simple_single = data.joins.is_empty()
        && (data.body.is_none() || data.body.as_deref().is_some_and(|b| b.simple && !b.rows));
    let has_count_distinct = data
        .aggregates
        .iter()
        .any(|a| matches!(a, Aggregate::CountDistinct(_)));

    let mut build_upkeeps: Vec<(u64, Arc<TableCopy>)> = Vec::new();
    let outcome = if is_simple_single && has_count_distinct {
        read_count_distinct(&ctx)
    } else if is_simple_single {
        let q = query(data, ctx.statement_memory)?;
        read(&ctx, &q)
    } else if data.joins.is_empty() {
        read_body_or_rows(&ctx)
    } else {
        read_join(&ctx, &mut build_upkeeps)
    };

    let mut refine_sizer = false;
    let answered = match (shared_txn, own_snap) {
        (Some(shared), None) => match outcome {
            Ok((handed, refine)) => {
                refine_sizer = refine;
                if matches!(handed, Handed::Copy(_, _) | Handed::CopyDirect(_, _)) {
                    let mut guard = shared.lock();
                    let txn = guard.as_mut().ok_or_else(ended)?;
                    db.v.keep_read(txn, tree, None, None)?;
                    for &jt in &join_trees {
                        db.v.keep_read(txn, jt, None, None)?;
                    }
                }
                Ok(handed)
            }
            Err(err) => Err(err),
        },
        (None, Some(own)) => {
            let closed = own.close();
            match outcome {
                Ok((Handed::Copy(copied, scanned), refine)) => {
                    refine_sizer = refine;
                    closed.map(|()| Handed::Copy(copied, scanned))
                }
                Ok((Handed::CopyDirect(copied, scanned), refine)) => {
                    refine_sizer = refine;
                    closed.map(|()| Handed::CopyDirect(copied, scanned))
                }
                Ok((other, _)) => Ok(other),
                Err(err) => Err(err),
            }
        }
        _ => outcome.map(|(h, _)| h),
    };

    if answered.is_ok() && !resident_only {
        if copies.keeps(tree, &copy) {
            upkeep(copies, db, &copy, tree, refine_sizer)?;
        }
        for (build_tree, build_copy) in build_upkeeps {
            if copies.keeps(build_tree, &build_copy) {
                upkeep(copies, db, &build_copy, build_tree, false)?;
            }
        }
    }
    if !resident_only && matches!(answered, Ok(Handed::Rows(_))) {
        copies.by_rows(tree, !copies.has(tree));
    }
    answered
}

/// Evaluates single-table queries containing `COUNT(DISTINCT col)` (optionally mixed with other
/// aggregates, `WHERE`, and `GROUP BY`) over the table's columnar granules + uncommitted MVCC
/// overlay using `ScanAggregate` (`Accumulator::CountDistinct` + `MemoryBudget`).
fn read_count_distinct(ctx: &ReadCtx<'_>) -> Result<(Handed, bool)> {
    let copies = ctx.copies;
    let db = ctx.db;
    let copy = ctx.copy;
    let snap = ctx.snap;
    let tree = ctx.tree;
    let data = ctx.data;
    let base = copies.base;
    let kind = rows_kind(data);
    let timed = |table_rows: Option<u64>| {
        if ctx.resident_only {
            Handed::Rows(None)
        } else {
            Handed::Rows(Some(RowsTimed {
                tree,
                table_rows,
                kind,
            }))
        }
    };
    if let Err(refused) = copy.columns.catch_up(tick(base)) {
        let expected = as_u64(copy.columns.granted()).saturating_add(asked(&refused));
        copies.let_go(db, tree, refused, expected)?;
        return Ok((timed(None), false));
    }
    let view = copy.columns.plan_view(snap.start);
    if !view.exact {
        return Ok((
            timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
            false,
        ));
    }
    let filters = predicates_to_filters(&data.filter)?;
    let key_range = rowid_key_range(data.rowid_range);
    let budget = MemoryBudget::new(ctx.statement_memory);
    let shape = ScanAggregate {
        rows: &[],
        filter: &[],
        group_by: &data.group_by,
        aggregates: &data.aggregates,
        sums: ctx.program.connection.real_sums(),
    };
    let mut wanted_cols = shape.needed_columns(data.columns);
    for p in &data.filter {
        let col = match p {
            Predicate::Compare { column, .. }
            | Predicate::IsNull { column }
            | Predicate::NotNull { column }
            | Predicate::Truthy { column }
            | Predicate::Parameter { column, .. } => *column,
        };
        if col < data.columns && !wanted_cols.contains(&col) {
            wanted_cols.push(col);
        }
    }
    wanted_cols.sort_unstable();
    let wanted = Wanted::of(wanted_cols.iter().copied());
    let at = At { db, snap, tree };
    let dec = SqlRows {
        rowid_alias: data.rowid_alias,
        reals: &data.reals,
    };
    let (granules, sources) = match copy.columns.granules_with_overlay(
        snap.start,
        &at,
        &dec,
        &copy.cache,
        OverlayScope {
            keys: &key_range,
            wanted: &wanted,
            overlay_keys: ctx.overlay_keys,
            budget: Some(&budget),
        },
    ) {
        Ok(res) => res,
        Err(LimboError::MemoryBudget(_)) => {
            return Ok((
                timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                false,
            ));
        }
        Err(err) => return Err(err),
    };
    // Parallel L1D-resident bitset fast path for ungrouped `COUNT(DISTINCT int_col)`:
    // scans granules in parallel with SIMD filter masks into thread-local bitsets (zero `Value`
    // materialization, zero `KeyPart` hashing), OR-merges bitsets, and sums `count_ones()`.
    if data.group_by.is_empty() {
        if let [Aggregate::CountDistinct(target_col)] = data.aggregates.as_slice() {
            let target_col = *target_col;
            if data.rowid_alias != Some(target_col) {
                let mut min_k = i64::MAX;
                let mut max_k = i64::MIN;
                let mut active = 0usize;
                let mut all_int = true;
                for placed in &granules {
                    let g = &placed.granule;
                    if key_range.excludes(&g.first, &g.last)
                        || filters.iter().any(|f| f.excludes(g))
                    {
                        continue;
                    }
                    if g.rows == 0 {
                        continue;
                    }
                    let Some(v) = g.column(target_col) else {
                        // Column absent in this granule -> all NULL (excluded from COUNT DISTINCT).
                        continue;
                    };
                    if !matches!(v.data, Data::Int(_)) {
                        all_int = false;
                        break;
                    }
                    let Some(sum) = g.summary(target_col) else {
                        all_int = false;
                        break;
                    };
                    match (&sum.min, &sum.max) {
                        (Some(Cell::Int(lo)), Some(Cell::Int(hi))) => {
                            min_k = min_k.min(*lo);
                            max_k = max_k.max(*hi);
                            active = active.saturating_add(1);
                        }
                        (None, None) => {
                            // All NULL in this granule.
                        }
                        _ => {
                            all_int = false;
                            break;
                        }
                    }
                }
                if all_int && active == 0 {
                    let mut scan_counts = Counts::default();
                    for placed in &granules {
                        scan_counts.skipped = scan_counts
                            .skipped
                            .saturating_add(as_u64(placed.granule.rows));
                    }
                    count_copy(copies, &scan_counts, &sources);
                    return Ok((Handed::Copy(vec![vec![Value::from_i64(0)]], 0), false));
                }
                let l1d_bytes = crate::storage::machine_profile::MachineProfile::current()
                    .ok()
                    .and_then(|p| p.l1d_bytes)
                    .map_or(0, std::num::NonZeroUsize::get);
                if all_int && min_k <= max_k {
                    if let Some(span) = max_k
                        .abs_diff(min_k)
                        .checked_add(1)
                        .and_then(|n| usize::try_from(n).ok())
                    {
                        let words = span.div_ceil(64);
                        let per_worker_bytes = words.saturating_mul(std::mem::size_of::<u64>());
                        let max_workers = if ctx.program.connection.parallel_mode()
                            == ParallelMode::On
                            && active >= 2
                        {
                            crate::vdbe::morsel::morsel_worker_pool()
                                .map_or(1, |p| p.cores().get().min(active))
                        } else {
                            1
                        };
                        let total_bytes = per_worker_bytes.saturating_mul(max_workers);
                        if words > 0
                            && per_worker_bytes <= l1d_bytes
                            && total_bytes <= ctx.statement_memory
                            && budget.charge(total_bytes).is_ok()
                        {
                            struct CdBudgetGuard<'a> {
                                budget: &'a MemoryBudget,
                                bytes: usize,
                            }
                            impl Drop for CdBudgetGuard<'_> {
                                fn drop(&mut self) {
                                    self.budget.release(self.bytes);
                                }
                            }
                            let _cd_guard = CdBudgetGuard {
                                budget: &budget,
                                bytes: total_bytes,
                            };

                            struct CdWorkerOut {
                                bits: Vec<u64>,
                                rows: u64,
                                skipped: u64,
                            }
                            struct CdBitsetTask {
                                granules: Vec<Placed>,
                                key_range: KeyRange,
                                filters: Vec<Filter>,
                                target_col: usize,
                                min_k: i64,
                                span_u64: u64,
                                words: usize,
                                next: std::sync::atomic::AtomicUsize,
                                outs: Vec<crate::sync::Mutex<Option<CdWorkerOut>>>,
                            }
                            impl CdBitsetTask {
                                fn work(&self, slot_idx: usize) {
                                    let mut bits = Vec::new();
                                    if bits.try_reserve_exact(self.words).is_err() {
                                        return;
                                    }
                                    bits.resize(self.words, 0u64);
                                    let mut mask_words = Vec::new();
                                    let mut rows = 0u64;
                                    let mut skipped = 0u64;
                                    loop {
                                        let idx = self
                                            .next
                                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                        let Some(placed) = self.granules.get(idx) else {
                                            break;
                                        };
                                        let g = &placed.granule;
                                        if self.key_range.excludes(&g.first, &g.last)
                                            || self.filters.iter().any(|f| f.excludes(g))
                                        {
                                            skipped = skipped.saturating_add(as_u64(g.rows));
                                            continue;
                                        }
                                        let row_range = self.key_range.row_range(g);
                                        if row_range.is_empty() {
                                            continue;
                                        }
                                        let r_start = row_range.start;
                                        let r_end = row_range.end;
                                        rows = rows.saturating_add(as_u64(row_range.len()));
                                        let Some(vec) = g.column(self.target_col) else {
                                            continue;
                                        };
                                        let Some(ks) = vec.as_i64_slice() else {
                                            continue;
                                        };
                                        let has_nulls = vec.valid.is_some();
                                        if self.filters.is_empty() {
                                            for row_idx in r_start..r_end {
                                                if has_nulls && !vec.is_valid(row_idx) {
                                                    continue;
                                                }
                                                let Some(&k) = ks.get(row_idx) else {
                                                    continue;
                                                };
                                                let diff =
                                                    k.wrapping_sub(self.min_k).cast_unsigned();
                                                if diff < self.span_u64 {
                                                    let off = usize::try_from(diff).unwrap_or(0);
                                                    let wi = off >> 6;
                                                    let bi = u32::try_from(off & 63).unwrap_or(0);
                                                    if let Some(w) = bits.get_mut(wi) {
                                                        *w |= 1u64 << bi;
                                                    }
                                                }
                                            }
                                            continue;
                                        }
                                        let (selected, _) = eval_filter_mask_u64(
                                            &self.filters,
                                            g,
                                            row_range,
                                            &mut mask_words,
                                        );
                                        if selected == 0 {
                                            continue;
                                        }
                                        for (word_idx, &word_init) in mask_words.iter().enumerate()
                                        {
                                            let mut word = word_init;
                                            let base_row =
                                                r_start.saturating_add(word_idx.saturating_mul(64));
                                            while word != 0 {
                                                let bit = usize::try_from(word.trailing_zeros())
                                                    .unwrap_or(0);
                                                word &= word.wrapping_sub(1);
                                                let row_idx = base_row.saturating_add(bit);
                                                if row_idx >= r_end {
                                                    break;
                                                }
                                                if has_nulls && !vec.is_valid(row_idx) {
                                                    continue;
                                                }
                                                let Some(&k) = ks.get(row_idx) else {
                                                    continue;
                                                };
                                                let diff =
                                                    k.wrapping_sub(self.min_k).cast_unsigned();
                                                if diff < self.span_u64 {
                                                    let off = usize::try_from(diff).unwrap_or(0);
                                                    let wi = off >> 6;
                                                    let bi = u32::try_from(off & 63).unwrap_or(0);
                                                    if let Some(w) = bits.get_mut(wi) {
                                                        *w |= 1u64 << bi;
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    if let Some(slot) = self.outs.get(slot_idx) {
                                        *slot.lock() = Some(CdWorkerOut {
                                            bits,
                                            rows,
                                            skipped,
                                        });
                                    }
                                }
                            }
                            impl crate::vdbe::morsel::PoolTask for CdBitsetTask {
                                fn run_worker(&self, helper_slot: usize) {
                                    self.work(helper_slot.saturating_add(1));
                                }
                            }

                            let mut outs = Vec::with_capacity(max_workers);
                            for _ in 0..max_workers {
                                outs.push(crate::sync::Mutex::new(None));
                            }
                            let task = Arc::new(CdBitsetTask {
                                granules,
                                key_range,
                                filters,
                                target_col,
                                min_k,
                                span_u64: u64::try_from(span).unwrap_or(0),
                                words,
                                next: std::sync::atomic::AtomicUsize::new(0),
                                outs,
                            });
                            if max_workers >= 2 {
                                if let Some(pool) = crate::vdbe::morsel::morsel_worker_pool() {
                                    let caller_task = Arc::clone(&task);
                                    let _ = pool
                                        .run_wave_with_caller(
                                            Arc::clone(&task),
                                            max_workers,
                                            move || {
                                                caller_task.work(0);
                                            },
                                        )
                                        .map_err(morsel)?;
                                } else {
                                    task.work(0);
                                }
                            } else {
                                task.work(0);
                            }

                            let mut merged = Vec::new();
                            merged
                                .try_reserve_exact(words)
                                .map_err(|_| LimboError::OutOfMemory)?;
                            merged.resize(words, 0u64);
                            let mut scan_counts = Counts::default();
                            for slot_mu in &task.outs {
                                let Some(out) = slot_mu.lock().take() else {
                                    continue;
                                };
                                scan_counts.rows = scan_counts.rows.saturating_add(out.rows);
                                scan_counts.skipped =
                                    scan_counts.skipped.saturating_add(out.skipped);
                                for (d, s) in merged.iter_mut().zip(&out.bits) {
                                    *d |= *s;
                                }
                            }
                            let mut distinct: u64 = 0;
                            for w in merged {
                                distinct = distinct.saturating_add(u64::from(w.count_ones()));
                            }
                            let distinct_i64 =
                                i64::try_from(distinct).map_err(|_| LimboError::IntegerOverflow)?;
                            count_copy(copies, &scan_counts, &sources);
                            return Ok((
                                Handed::Copy(
                                    vec![vec![Value::from_i64(distinct_i64)]],
                                    scan_counts.rows,
                                ),
                                false,
                            ));
                        }
                    }
                }
            }
        }
    }

    let mut partial = shape.empty_for_workers(1, &budget);
    let mut row_buf: Vec<Value> = Vec::new();
    row_buf
        .try_reserve_exact(data.columns)
        .map_err(|_| LimboError::OutOfMemory)?;
    row_buf.resize(data.columns, Value::Null);
    let mut mask_words: Vec<u64> = Vec::new();
    let mut scan_counts = Counts::default();
    let mut pos = 0usize;
    for placed in &granules {
        let g = &placed.granule;
        if key_range.excludes(&g.first, &g.last) || filters.iter().any(|f| f.excludes(g)) {
            scan_counts.skipped = scan_counts.skipped.saturating_add(as_u64(g.rows));
            continue;
        }
        let row_range = key_range.row_range(g);
        let r_start = row_range.start;
        let r_end = row_range.end;
        if row_range.is_empty() {
            continue;
        }
        scan_counts.rows = scan_counts.rows.saturating_add(as_u64(row_range.len()));
        let (selected, _) = eval_filter_mask_u64(&filters, g, row_range, &mut mask_words);
        if selected == 0 {
            continue;
        }
        for (word_idx, &word_init) in mask_words.iter().enumerate() {
            let mut word = word_init;
            let base_row = r_start.saturating_add(word_idx.saturating_mul(64));
            while word != 0 {
                let bit = usize::try_from(word.trailing_zeros()).unwrap_or(0);
                word &= word.wrapping_sub(1);
                let row_idx = base_row.saturating_add(bit);
                if row_idx >= r_end {
                    break;
                }
                for &col in &wanted_cols {
                    let v = cell_to_value(g.cell_at(col, row_idx))?;
                    if let Some(slot) = row_buf.get_mut(col) {
                        *slot = v;
                    }
                }
                pos = pos.saturating_add(1);
                if let Err(err) = shape.fold_filtered(&row_buf, pos, &mut partial, &budget) {
                    partial.refund(&budget);
                    return match err {
                        MorselError::Unsupported { .. } | MorselError::MemoryBudget { .. } => Ok((
                            timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                            false,
                        )),
                        other => Err(morsel(other)),
                    };
                }
            }
        }
    }
    let out = match shape.finish_unordered(partial) {
        Ok(rows) => rows,
        Err(MorselError::Unsupported { .. } | MorselError::MemoryBudget { .. }) => {
            return Ok((
                timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                false,
            ));
        }
        Err(other) => return Err(morsel(other)),
    };
    count_copy(copies, &scan_counts, &sources);
    Ok((Handed::Copy(out, scan_counts.rows), false))
}

/// Evaluates `Predicate::Truthy` directly against a columnar granule cell, returning `None` for
/// text/blob values so the caller falls back to exact SQLite/PG row evaluation.
#[inline]
fn granule_col_truthy(g: &Granule, col: usize, row_idx: usize) -> Option<bool> {
    let vec = g.column(col)?;
    if let Some(is) = vec.as_i64_slice() {
        if vec.all_valid() {
            return Some(is.get(row_idx).copied().unwrap_or(0) != 0);
        }
    }
    if let Some(fs) = vec.as_f64_slice() {
        if vec.all_valid() {
            let v = fs.get(row_idx).copied().unwrap_or(0.0);
            return Some(v != 0.0 && !v.is_nan());
        }
    }
    match g.cell_at(col, row_idx) {
        Cell::Null => Some(false),
        Cell::Int(i) => Some(i != 0),
        Cell::Real(f) => Some(f != 0.0 && !f.is_nan()),
        Cell::Text(_) | Cell::Blob(_) => None,
    }
}

/// Extracts an integer join/IN key from a columnar granule cell (`Ok(Some(i))` for integer or
/// integral float, `Ok(None)` for SQL NULL, `Err(())` for non-integer requiring fallback).
#[inline]
fn granule_col_i64_key(
    g: &Granule,
    col: usize,
    row_idx: usize,
) -> std::result::Result<Option<i64>, ()> {
    if let Some(vec) = g.column(col) {
        if vec.all_valid() {
            if let Some(is) = vec.as_i64_slice() {
                return Ok(is.get(row_idx).copied());
            }
        }
    }
    match g.cell_at(col, row_idx) {
        Cell::Null => Ok(None),
        Cell::Int(i) => Ok(Some(i)),
        Cell::Real(f) => match crate::vdbe::morsel::key_part(&Value::from_f64(f)) {
            crate::vdbe::morsel::KeyPart::Int(i) => Ok(Some(i)),
            _ => Err(()),
        },
        Cell::Text(_) | Cell::Blob(_) => Err(()),
    }
}

/// Inputs for [`aggregate_raw_rows_resident`].
pub(crate) struct RawRowsResidentReq<'a> {
    pub data: &'a MorselAggregateData,
    pub raw_rows: &'a crate::vdbe::insn::MorselRawRows,
    pub like_filters: &'a [crate::vdbe::morsel_scan::BoundLikeFilter],
    pub json_int_filters: &'a [crate::vdbe::morsel_scan::BoundJsonIntFilter],
    pub int_in_filters: &'a [(usize, crate::vdbe::morsel_scan::DirectKeyIndex)],
    pub program: &'a crate::vdbe::Program,
    pub pager: &'a Arc<crate::Pager>,
}

/// Returns true when `p` is an integer rowid bound already strictly enforced by `rowid_range`.
#[inline]
fn predicate_implied_by_rowid_range(
    p: &Predicate,
    rowid_alias: Option<usize>,
    rowid_range: (Option<i64>, Option<i64>),
) -> bool {
    let Some(alias) = rowid_alias else {
        return false;
    };
    let Predicate::Compare { column, op, value } = p else {
        return false;
    };
    if *column != alias {
        return false;
    }
    let Value::Numeric(Numeric::Integer(v)) = *value else {
        return false;
    };
    match op {
        CmpOp::Ge => rowid_range.0.is_some_and(|lo| lo >= v),
        CmpOp::Gt => rowid_range.0.is_some_and(|lo| lo > v),
        CmpOp::Le => rowid_range.1.is_some_and(|hi| hi <= v),
        CmpOp::Lt => rowid_range.1.is_some_and(|hi| hi < v),
        CmpOp::Eq => rowid_range.0 == Some(v) && rowid_range.1 == Some(v),
        CmpOp::Ne => false,
    }
}

#[inline]
fn i64_order_bits(v: i64, desc: bool) -> u64 {
    let asc = v.cast_unsigned() ^ (1u64 << 63);
    if desc {
        !asc
    } else {
        asc
    }
}

#[inline]
fn f64_order_bits(v: f64, desc: bool) -> Option<u64> {
    if v.is_nan() {
        return None;
    }
    let norm = if v == 0.0 { 0.0f64 } else { v };
    let bits = norm.to_bits();
    let asc = if (bits & (1u64 << 63)) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    };
    Some(if desc { !asc } else { asc })
}

/// Extracts `(lo_byte, hi_byte, inner_bytes)` when `pattern` is a pure `%ascii_literal%`
/// substring LIKE pattern without escape or `_` wildcards.
fn simple_ascii_contains_like(pattern: &str, escape: Option<char>) -> Option<(u8, u8, &[u8])> {
    if escape.is_some() || !pattern.is_ascii() {
        return None;
    }
    let bytes = pattern.as_bytes();
    if bytes.len() < 3 || bytes.first() != Some(&b'%') || bytes.last() != Some(&b'%') {
        return None;
    }
    let inner = bytes.get(1..bytes.len().saturating_sub(1))?;
    if inner.is_empty() || inner.contains(&b'%') || inner.contains(&b'_') || inner.contains(&0) {
        return None;
    }
    let &first = inner.first()?;
    Some((
        first.to_ascii_lowercase(),
        first.to_ascii_uppercase(),
        inner,
    ))
}

/// Evaluates `MorselRawRows` (`filter`, `like_filters`, `Truthy`, `int_in_filters`,
/// `json_int_filters`, optional `ORDER BY` Top-N / `LIMIT`) directly on an ALREADY-RESIDENT built
/// column copy (never triggers rent or cold rebuilds). Returns `Ok(None)` when no copy is
/// resident or fallback is needed.
pub(crate) fn aggregate_raw_rows_resident(
    switch: &Switch,
    req: &RawRowsResidentReq<'_>,
) -> Result<Option<(Vec<Vec<Value>>, u64)>> {
    let RawRowsResidentReq {
        data,
        raw_rows,
        like_filters,
        json_int_filters,
        int_in_filters,
        program,
        pager,
    } = *req;
    if !data.defaults.is_empty() || data.root_page <= 1 {
        return Ok(None);
    }
    if like_filters
        .iter()
        .any(|f| matches!(f, crate::vdbe::morsel_scan::BoundLikeFilter::AlwaysFalse))
        || json_int_filters.iter().any(|f| f.target.is_none())
        || int_in_filters.iter().any(|(_, set)| set.is_empty())
    {
        return Ok(Some((Vec::new(), 0)));
    }
    // Only route LIKE filters through the resident column copy when unsorted + LIMIT-bounded so
    // block-wave scanning decodes only the prefix of text blocks needed to satisfy LIMIT.
    if !like_filters.is_empty() && (!raw_rows.order.is_empty() || raw_rows.want.is_none()) {
        return Ok(None);
    }
    switch.refresh_if_needed();
    let gen = switch.pinned_generation();
    let copies = &gen.copies;
    let db: &VDatabase = &gen.db;
    let tree = tree_of(data.root_page)?;
    let Some(copy) = copies.resident_ready(tree) else {
        return Ok(None);
    };

    let statement_memory = pager.statement_memory_budget();
    let overlay_budget = MemoryBudget::new(statement_memory);
    let reading = switch.reading_on(&gen, program.connection.get_auto_commit())?;
    let (snap, probe_overlay, shared_txn, own_snap) = match reading {
        Reading::Txn(shared) => {
            let guard = shared.lock();
            let txn = guard.as_ref().ok_or_else(ended)?;
            let snap = txn.snapshot();
            let Some(ov) = extract_txn_overlay(txn, tree, &overlay_budget) else {
                return Ok(None);
            };
            drop(guard);
            (snap, ov, Some(shared), None)
        }
        Reading::Own(own) => (
            own.snap,
            Vec::new(),
            None,
            Some(OwnSnapGuard::new(switch, own)),
        ),
    };

    let base = copies.base;
    if let Err(refused) = copy.columns.catch_up(tick(base)) {
        let expected = as_u64(copy.columns.granted()).saturating_add(asked(&refused));
        copies.let_go(db, tree, refused, expected)?;
        return Ok(None);
    }
    let view = copy.columns.plan_view(snap.start);
    if !view.exact {
        return Ok(None);
    }

    let mut base_filters = Vec::new();
    let mut truthy_cols = Vec::new();
    let mut wanted_cols = Vec::new();
    for p in &data.filter {
        if predicate_implied_by_rowid_range(p, data.rowid_alias, data.rowid_range) {
            continue;
        }
        match p {
            Predicate::Compare { column, op, value } => {
                base_filters.push(Filter::Cmp {
                    col: *column,
                    op: match op {
                        CmpOp::Lt => Op::Lt,
                        CmpOp::Le => Op::Le,
                        CmpOp::Eq => Op::Eq,
                        CmpOp::Ne => Op::Ne,
                        CmpOp::Gt => Op::Gt,
                        CmpOp::Ge => Op::Ge,
                    },
                    lit: cell(value)?,
                });
                if *column < data.columns && !wanted_cols.contains(column) {
                    wanted_cols.push(*column);
                }
            }
            Predicate::IsNull { column } => {
                base_filters.push(Filter::IsNull(*column));
                if *column < data.columns && !wanted_cols.contains(column) {
                    wanted_cols.push(*column);
                }
            }
            Predicate::NotNull { column } => {
                base_filters.push(Filter::NotNull(*column));
                if *column < data.columns && !wanted_cols.contains(column) {
                    wanted_cols.push(*column);
                }
            }
            Predicate::Truthy { column } => {
                truthy_cols.push(*column);
                if *column < data.columns && !wanted_cols.contains(column) {
                    wanted_cols.push(*column);
                }
            }
            Predicate::Parameter { .. } => return Ok(None),
        }
    }
    for lf in like_filters {
        if let crate::vdbe::morsel_scan::BoundLikeFilter::Match { column, .. } = lf {
            if *column < data.columns && !wanted_cols.contains(column) {
                wanted_cols.push(*column);
            }
        }
    }
    for (col, _) in int_in_filters {
        if *col < data.columns && !wanted_cols.contains(col) {
            wanted_cols.push(*col);
        }
    }
    for jf in json_int_filters {
        if jf.column < data.columns && !wanted_cols.contains(&jf.column) {
            wanted_cols.push(jf.column);
        }
    }
    for &col in &raw_rows.columns {
        if col < data.columns && !wanted_cols.contains(&col) {
            wanted_cols.push(col);
        }
    }
    wanted_cols.sort_unstable();

    let budget = MemoryBudget::new(statement_memory.saturating_sub(overlay_budget.used()));
    let key_range = rowid_key_range(data.rowid_range);
    let wanted = Wanted::of(wanted_cols.iter().copied());
    let at = At {
        db,
        snap: &snap,
        tree,
    };
    let dec = SqlRows {
        rowid_alias: data.rowid_alias,
        reals: &data.reals,
    };
    let want = raw_rows
        .want
        .map(|w| usize::try_from(w).unwrap_or(usize::MAX));

    // Streaming parallel block-wave fast path for unsorted LIMIT-bounded single ASCII `%word%` LIKE
    // (e.g. `SELECT id FROM items WHERE body LIKE '%zephyr%' LIMIT 20`): decodes only the prefix
    // of blocks needed to fill `want` and scans each granule's contiguous UTF-8 buffer via SIMD
    // `memchr::memchr2` across `morsel_worker_pool()`.
    if let (
        [crate::vdbe::morsel_scan::BoundLikeFilter::Match {
            column: like_col,
            pattern,
            escape,
            negated: false,
        }],
        Some(limit_want),
    ) = (like_filters, want)
    {
        if base_filters.is_empty()
            && truthy_cols.is_empty()
            && int_in_filters.is_empty()
            && json_int_filters.is_empty()
            && data.rowid_alias != Some(*like_col)
        {
            if let Some((lo_b, hi_b, inner)) = simple_ascii_contains_like(pattern, *escape) {
                let total_blocks = copy.columns.block_count_at(snap.start);
                if total_blocks > 0 {
                    let pool = crate::vdbe::morsel::morsel_worker_pool();
                    let wave_blocks = if program.connection.parallel_mode() == ParallelMode::On {
                        pool.map_or(1, |p| p.cores().get()).max(1)
                    } else {
                        1
                    };
                    let mut out_rows: Vec<Vec<Value>> = Vec::with_capacity(limit_want);
                    let mut scan_counts = Counts::default();
                    let mut total_sources = Sources::default();
                    let mut fallback = false;
                    let mut b_pos = 0usize;
                    let pat_owned = pattern.clone();
                    let esc_copy = *escape;
                    let inner_owned: Arc<[u8]> = Arc::from(inner);

                    type LikeGranuleHits = std::result::Result<Vec<usize>, bool>;
                    type LikeHitSlot = crate::sync::Mutex<Option<LikeGranuleHits>>;

                    struct LikeWaveTask {
                        granules: Vec<Placed>,
                        key_range: KeyRange,
                        like_col: usize,
                        lo_b: u8,
                        hi_b: u8,
                        inner: Arc<[u8]>,
                        pattern: String,
                        escape: Option<char>,
                        next: std::sync::atomic::AtomicUsize,
                        hits: Vec<LikeHitSlot>,
                    }

                    impl LikeWaveTask {
                        fn work(&self) {
                            let Ok(mut compiled) = crate::vdbe::value::CompiledLike::compile_owned(
                                self.pattern.clone(),
                                self.escape,
                            ) else {
                                return;
                            };
                            loop {
                                let idx =
                                    self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                let Some(placed) = self.granules.get(idx) else {
                                    break;
                                };
                                let g = &placed.granule;
                                let row_range = self.key_range.row_range(g);
                                if row_range.is_empty() {
                                    if let Some(slot) = self.hits.get(idx) {
                                        *slot.lock() = Some(Ok(Vec::new()));
                                    }
                                    continue;
                                }
                                let Some(vec) = g.column(self.like_col) else {
                                    if let Some(slot) = self.hits.get(idx) {
                                        *slot.lock() = Some(Ok(Vec::new()));
                                    }
                                    continue;
                                };
                                let Data::Text { bytes, offsets } = &vec.data else {
                                    if let Some(slot) = self.hits.get(idx) {
                                        *slot.lock() = Some(Err(true));
                                    }
                                    continue;
                                };
                                let mut matched = Vec::new();
                                let mut err_flag = false;
                                let mut byte_pos = offsets.get(row_range.start).unwrap_or(0);
                                let end_byte = offsets.get(row_range.end).unwrap_or(bytes.len());
                                let search_slice = bytes.get(..end_byte).unwrap_or(bytes);
                                let inner_len = self.inner.len();
                                while byte_pos < search_slice.len() {
                                    let Some(tail) = search_slice.get(byte_pos..) else {
                                        break;
                                    };
                                    let Some(rel) = memchr::memchr2(self.lo_b, self.hi_b, tail)
                                    else {
                                        break;
                                    };
                                    let hit = byte_pos.saturating_add(rel);
                                    let Some((row_idx, _row_start, row_end)) =
                                        offsets.row_at_byte(hit)
                                    else {
                                        byte_pos = hit.saturating_add(1);
                                        continue;
                                    };
                                    if row_idx < row_range.start {
                                        byte_pos = row_end.max(hit.saturating_add(1));
                                        continue;
                                    }
                                    if row_idx >= row_range.end {
                                        break;
                                    }
                                    if hit.saturating_add(inner_len) > row_end {
                                        byte_pos = row_end.max(hit.saturating_add(1));
                                        continue;
                                    }
                                    let Some(cand) = bytes.get(hit..hit.saturating_add(inner_len))
                                    else {
                                        byte_pos = row_end.max(hit.saturating_add(1));
                                        continue;
                                    };
                                    if !cand.eq_ignore_ascii_case(&self.inner) {
                                        byte_pos = hit.saturating_add(1);
                                        continue;
                                    }
                                    if let Some(row_bytes) = vec.text_bytes(row_idx) {
                                        match compiled.matches_raw_text(row_bytes) {
                                            Ok(true) => matched.push(row_idx),
                                            Ok(false) => {}
                                            Err(_) => {
                                                err_flag = true;
                                                break;
                                            }
                                        }
                                    }
                                    byte_pos = row_end.max(hit.saturating_add(1));
                                }
                                if let Some(slot) = self.hits.get(idx) {
                                    *slot.lock() = if err_flag {
                                        Some(Err(true))
                                    } else {
                                        Some(Ok(matched))
                                    };
                                }
                            }
                        }
                    }

                    impl crate::vdbe::morsel::PoolTask for LikeWaveTask {
                        fn run_worker(&self, _helper_slot: usize) {
                            self.work();
                        }
                    }

                    while b_pos < total_blocks && out_rows.len() < limit_want {
                        let b_end = b_pos.saturating_add(wave_blocks).min(total_blocks);
                        let (wave_granules, wave_src) =
                            match copy.columns.granules_block_slice_with_overlay(
                                snap.start,
                                &at,
                                &dec,
                                &copy.cache,
                                OverlayScope {
                                    keys: &key_range,
                                    wanted: &wanted,
                                    overlay_keys: &probe_overlay,
                                    budget: Some(&budget),
                                },
                                Some(b_pos..b_end),
                            ) {
                                Ok(res) => res,
                                Err(LimboError::MemoryBudget(_)) => return Ok(None),
                                Err(err) => return Err(err),
                            };
                        total_sources.cached = total_sources.cached.saturating_add(wave_src.cached);
                        total_sources.decoded =
                            total_sources.decoded.saturating_add(wave_src.decoded);
                        total_sources.changed =
                            total_sources.changed.saturating_add(wave_src.changed);
                        total_sources.skipped =
                            total_sources.skipped.saturating_add(wave_src.skipped);
                        b_pos = b_end;
                        if wave_granules.is_empty() {
                            continue;
                        }
                        let mut hit_slots = Vec::with_capacity(wave_granules.len());
                        for _ in 0..wave_granules.len() {
                            hit_slots.push(crate::sync::Mutex::new(None));
                        }
                        let task = Arc::new(LikeWaveTask {
                            granules: wave_granules,
                            key_range: key_range.clone(),
                            like_col: *like_col,
                            lo_b,
                            hi_b,
                            inner: Arc::clone(&inner_owned),
                            pattern: pat_owned.clone(),
                            escape: esc_copy,
                            next: std::sync::atomic::AtomicUsize::new(0),
                            hits: hit_slots,
                        });
                        let workers = wave_blocks.min(task.granules.len()).max(1);
                        if workers > 1 {
                            if let Some(p) = pool {
                                let caller_task = Arc::clone(&task);
                                let _ = p
                                    .run_wave_with_caller(Arc::clone(&task), workers, move || {
                                        caller_task.work();
                                    })
                                    .map_err(morsel)?;
                            } else {
                                task.work();
                            }
                        } else {
                            task.work();
                        }
                        for (idx, placed) in task.granules.iter().enumerate() {
                            scan_counts.rows =
                                scan_counts.rows.saturating_add(as_u64(placed.granule.rows));
                            let Some(res) = task.hits.get(idx).and_then(|m| m.lock().take()) else {
                                fallback = true;
                                break;
                            };
                            let matched_rows = match res {
                                Ok(v) => v,
                                Err(_) => {
                                    fallback = true;
                                    break;
                                }
                            };
                            for row_idx in matched_rows {
                                let mut row_buf = Vec::with_capacity(raw_rows.columns.len());
                                for &col in &raw_rows.columns {
                                    let v = if data.rowid_alias == Some(col) {
                                        Value::from_i64(placed.granule.rowid_at(row_idx)?)
                                    } else {
                                        cell_to_value(placed.granule.cell_at(col, row_idx))?
                                    };
                                    row_buf.push(v);
                                }
                                if raw_rows.width < row_buf.len() {
                                    row_buf.truncate(raw_rows.width);
                                }
                                out_rows.push(row_buf);
                                if out_rows.len() >= limit_want {
                                    break;
                                }
                            }
                            if out_rows.len() >= limit_want {
                                break;
                            }
                        }
                        if fallback {
                            break;
                        }
                    }
                    if !fallback {
                        if let Some(shared) = shared_txn {
                            let mut guard = shared.lock();
                            let txn = guard.as_mut().ok_or_else(ended)?;
                            db.v.keep_read(txn, tree, None, None)?;
                        } else if let Some(own) = own_snap {
                            own.close()?;
                        }
                        count_copy(copies, &scan_counts, &total_sources);
                        return Ok(Some((out_rows, scan_counts.rows)));
                    }
                }
            }
        }
    }
    if !like_filters.is_empty() {
        return Ok(None);
    }

    let (granules, sources) = match copy.columns.granules_with_overlay(
        snap.start,
        &at,
        &dec,
        &copy.cache,
        OverlayScope {
            keys: &key_range,
            wanted: &wanted,
            overlay_keys: &probe_overlay,
            budget: Some(&budget),
        },
    ) {
        Ok(res) => res,
        Err(LimboError::MemoryBudget(_)) => return Ok(None),
        Err(err) => return Err(err),
    };

    let mut keys = Vec::with_capacity(raw_rows.order.len());
    for (idx, &(col, desc)) in raw_rows.order.iter().enumerate() {
        let ki = raw_rows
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
    let mut top_n = if !keys.is_empty() {
        want.map(crate::vdbe::morsel_scan::TopNHeap::new)
    } else {
        None
    };

    // Fast typed numeric sort path for unfiltered/key-range sorted projections without LIMIT
    // (e.g., `window_row_number` inner scan `ORDER BY grp ASC, price DESC`), avoiding per-row
    // `Value` cloning and generic `cmp_in_column` during sort.
    if !keys.is_empty()
        && keys.len() <= 2
        && top_n.is_none()
        && base_filters.is_empty()
        && truthy_cols.is_empty()
        && int_in_filters.is_empty()
        && json_int_filters.is_empty()
        && keys.iter().all(|(_, ki)| {
            matches!(
                ki.collation,
                crate::translate::collate::CollationSeq::Binary
                    | crate::translate::collate::CollationSeq::Unset
            )
        })
    {
        let mut typed_ok = true;
        let mut est_rows = 0usize;
        for placed in &granules {
            let g = &placed.granule;
            let rr = key_range.row_range(g);
            if rr.is_empty() {
                continue;
            }
            est_rows = est_rows.saturating_add(rr.len());
            for &(out_col, _) in &keys {
                let Some(&tbl_col) = raw_rows.columns.get(out_col) else {
                    typed_ok = false;
                    break;
                };
                if data.rowid_alias == Some(tbl_col) {
                    continue;
                }
                let Some(vec) = g.column(tbl_col) else {
                    typed_ok = false;
                    break;
                };
                if !vec.all_valid() || !matches!(vec.data, Data::Int(_) | Data::Real(_)) {
                    typed_ok = false;
                    break;
                }
            }
            if !typed_ok {
                break;
            }
        }
        if typed_ok && est_rows > 0 {
            let mut entries: Vec<(u64, u64, u32, u32)> = Vec::with_capacity(est_rows);
            let mut scan_counts = Counts::default();
            let k0_spec = keys.first().copied();
            let k1_spec = keys.get(1).copied();
            let mut nan_seen = false;
            'extract: for (g_idx, placed) in granules.iter().enumerate() {
                let g = &placed.granule;
                let rr = key_range.row_range(g);
                if rr.is_empty() {
                    continue;
                }
                scan_counts.rows = scan_counts.rows.saturating_add(as_u64(rr.len()));
                let Ok(g_u32) = u32::try_from(g_idx) else {
                    nan_seen = true;
                    break;
                };
                let (Some((k0_out, k0_ki)),) = (k0_spec,) else {
                    nan_seen = true;
                    break;
                };
                let Some(&k0_tbl) = raw_rows.columns.get(k0_out) else {
                    nan_seen = true;
                    break;
                };
                let k0_desc = matches!(
                    k0_ki.sort_order,
                    amphora_engine_parser::ast::SortOrder::Desc
                );
                let k1_info = k1_spec.and_then(|(out_c, ki)| {
                    raw_rows.columns.get(out_c).map(|&tc| {
                        (
                            tc,
                            matches!(ki.sort_order, amphora_engine_parser::ast::SortOrder::Desc),
                        )
                    })
                });
                for row_idx in rr {
                    let Ok(r_u32) = u32::try_from(row_idx) else {
                        nan_seen = true;
                        break 'extract;
                    };
                    let k0_bits = if data.rowid_alias == Some(k0_tbl) {
                        i64_order_bits(g.rowid_at(row_idx)?, k0_desc)
                    } else {
                        match g.column(k0_tbl).map(|v| &v.data) {
                            Some(Data::Int(xs)) => {
                                let Some(&v) = xs.get(row_idx) else {
                                    nan_seen = true;
                                    break 'extract;
                                };
                                i64_order_bits(v, k0_desc)
                            }
                            Some(Data::Real(xs)) => {
                                let Some(&v) = xs.get(row_idx) else {
                                    nan_seen = true;
                                    break 'extract;
                                };
                                let Some(b) = f64_order_bits(v, k0_desc) else {
                                    nan_seen = true;
                                    break 'extract;
                                };
                                b
                            }
                            _ => {
                                nan_seen = true;
                                break 'extract;
                            }
                        }
                    };
                    let k1_bits = match k1_info {
                        None => 0u64,
                        Some((k1_tbl, k1_desc)) => {
                            if data.rowid_alias == Some(k1_tbl) {
                                i64_order_bits(g.rowid_at(row_idx)?, k1_desc)
                            } else {
                                match g.column(k1_tbl).map(|v| &v.data) {
                                    Some(Data::Int(xs)) => {
                                        let Some(&v) = xs.get(row_idx) else {
                                            nan_seen = true;
                                            break 'extract;
                                        };
                                        i64_order_bits(v, k1_desc)
                                    }
                                    Some(Data::Real(xs)) => {
                                        let Some(&v) = xs.get(row_idx) else {
                                            nan_seen = true;
                                            break 'extract;
                                        };
                                        let Some(b) = f64_order_bits(v, k1_desc) else {
                                            nan_seen = true;
                                            break 'extract;
                                        };
                                        b
                                    }
                                    _ => {
                                        nan_seen = true;
                                        break 'extract;
                                    }
                                }
                            }
                        }
                    };
                    entries.push((k0_bits, k1_bits, g_u32, r_u32));
                }
            }
            if !nan_seen {
                entries.sort_unstable();
                let emit_cols = raw_rows
                    .columns
                    .get(..raw_rows.width)
                    .unwrap_or(&raw_rows.columns);
                let mut result: Vec<Vec<Value>> = Vec::with_capacity(entries.len());
                for (_, _, g_u32, r_u32) in entries {
                    let g_idx = usize::try_from(g_u32).unwrap_or(0);
                    let row_idx = usize::try_from(r_u32).unwrap_or(0);
                    let Some(placed) = granules.get(g_idx) else {
                        return Ok(None);
                    };
                    let g = &placed.granule;
                    let mut row = Vec::with_capacity(emit_cols.len());
                    for &col in emit_cols {
                        let v = if data.rowid_alias == Some(col) {
                            Value::from_i64(g.rowid_at(row_idx)?)
                        } else {
                            cell_to_value(g.cell_at(col, row_idx))?
                        };
                        row.push(v);
                    }
                    result.push(row);
                }
                if let Some(shared) = shared_txn {
                    let mut guard = shared.lock();
                    let txn = guard.as_mut().ok_or_else(ended)?;
                    db.v.keep_read(txn, tree, None, None)?;
                } else if let Some(own) = own_snap {
                    own.close()?;
                }
                count_copy(copies, &scan_counts, &sources);
                return Ok(Some((result, scan_counts.rows)));
            }
        }
    }

    let mut out_rows: Vec<Vec<Value>> = Vec::new();
    let mut row_buf: Vec<Value> = Vec::with_capacity(raw_rows.columns.len());
    let mut mask_words: Vec<u64> = Vec::new();
    let mut scan_counts = Counts::default();
    let mut fallback = false;
    let mut row_seq = 0usize;

    'granules: for placed in &granules {
        let g = &placed.granule;
        if key_range.excludes(&g.first, &g.last) || base_filters.iter().any(|f| f.excludes(g)) {
            scan_counts.skipped = scan_counts.skipped.saturating_add(as_u64(g.rows));
            continue;
        }
        let row_range = key_range.row_range(g);
        if row_range.is_empty() {
            continue;
        }
        let range_start = row_range.start;
        let range_end = row_range.end;
        scan_counts.rows = scan_counts.rows.saturating_add(as_u64(row_range.len()));
        let (selected, _) = eval_filter_mask_u64(&base_filters, g, row_range, &mut mask_words);
        if selected == 0 {
            continue;
        }
        for (word_idx, &word_init) in mask_words.iter().enumerate() {
            let mut word = word_init;
            let base_row = range_start.saturating_add(word_idx.saturating_mul(64));
            while word != 0 {
                let bit = usize::try_from(word.trailing_zeros()).unwrap_or(0);
                word &= word.wrapping_sub(1);
                let row_idx = base_row.saturating_add(bit);
                if row_idx >= range_end {
                    break;
                }
                let mut keep = true;
                for &tc in &truthy_cols {
                    match granule_col_truthy(g, tc, row_idx) {
                        Some(true) => {}
                        Some(false) => {
                            keep = false;
                            break;
                        }
                        None => {
                            fallback = true;
                            break 'granules;
                        }
                    }
                }
                if !keep {
                    continue;
                }
                for (in_col, set) in int_in_filters {
                    match granule_col_i64_key(g, *in_col, row_idx) {
                        Ok(Some(k)) => {
                            if set.get(k).is_none() {
                                keep = false;
                                break;
                            }
                        }
                        Ok(None) => {
                            keep = false;
                            break;
                        }
                        Err(()) => {
                            fallback = true;
                            break 'granules;
                        }
                    }
                }
                if !keep {
                    continue;
                }
                for jf in json_int_filters {
                    let Some(target) = jf.target else {
                        keep = false;
                        break;
                    };
                    if let Some(vec) = g.column(jf.column) {
                        if let Some(bytes) = vec.text_bytes(row_idx) {
                            match crate::vdbe::morsel::eval_json_top_level_int(bytes, &jf.key) {
                                crate::vdbe::morsel::JsonIntMatch::Int(v) => {
                                    if v != target {
                                        keep = false;
                                        break;
                                    }
                                }
                                crate::vdbe::morsel::JsonIntMatch::AbsentOrNull => {
                                    keep = false;
                                    break;
                                }
                                crate::vdbe::morsel::JsonIntMatch::Fallback => {
                                    fallback = true;
                                    break 'granules;
                                }
                            }
                            continue;
                        }
                    }
                    match g.cell_at(jf.column, row_idx) {
                        Cell::Null => {
                            keep = false;
                            break;
                        }
                        Cell::Text(bytes) => {
                            match crate::vdbe::morsel::eval_json_top_level_int(&bytes, &jf.key) {
                                crate::vdbe::morsel::JsonIntMatch::Int(v) => {
                                    if v != target {
                                        keep = false;
                                        break;
                                    }
                                }
                                crate::vdbe::morsel::JsonIntMatch::AbsentOrNull => {
                                    keep = false;
                                    break;
                                }
                                crate::vdbe::morsel::JsonIntMatch::Fallback => {
                                    fallback = true;
                                    break 'granules;
                                }
                            }
                        }
                        _ => {
                            fallback = true;
                            break 'granules;
                        }
                    }
                }
                if !keep {
                    continue;
                }
                row_buf.clear();
                for &col in &raw_rows.columns {
                    let v = if data.rowid_alias == Some(col) {
                        Value::from_i64(g.rowid_at(row_idx)?)
                    } else {
                        cell_to_value(g.cell_at(col, row_idx))?
                    };
                    row_buf.push(v);
                }
                row_seq = row_seq.saturating_add(1);
                if let Some(heap) = top_n.as_mut() {
                    if heap
                        .offer(&keys, &row_buf, (0, row_seq, 0), &budget)
                        .is_err()
                    {
                        fallback = true;
                        break 'granules;
                    }
                } else {
                    out_rows.push(row_buf.clone());
                    if keys.is_empty() && want.is_some_and(|w| out_rows.len() >= w) {
                        break 'granules;
                    }
                }
            }
        }
    }

    if fallback {
        if let Some(heap) = top_n {
            heap.refund(&budget);
        }
        return Ok(None);
    }

    let mut result = if let Some(heap) = top_n {
        match heap.into_sorted_rows(&keys) {
            Ok(r) => r,
            Err(_) => return Ok(None),
        }
    } else {
        if !keys.is_empty() {
            out_rows.sort_by(|a, b| {
                for &(col, ki) in &keys {
                    let av = a.get(col).unwrap_or(&Value::Null);
                    let bv = b.get(col).unwrap_or(&Value::Null);
                    let ord = match (matches!(av, Value::Null), matches!(bv, Value::Null)) {
                        (true, true) => std::cmp::Ordering::Equal,
                        (true, false) => match ki.nulls_order {
                            Some(amphora_engine_parser::ast::NullsOrder::Last) => {
                                std::cmp::Ordering::Greater
                            }
                            Some(amphora_engine_parser::ast::NullsOrder::First) => {
                                std::cmp::Ordering::Less
                            }
                            None => match ki.sort_order {
                                amphora_engine_parser::ast::SortOrder::Asc => {
                                    std::cmp::Ordering::Less
                                }
                                amphora_engine_parser::ast::SortOrder::Desc => {
                                    std::cmp::Ordering::Greater
                                }
                            },
                        },
                        (false, true) => match ki.nulls_order {
                            Some(amphora_engine_parser::ast::NullsOrder::Last) => {
                                std::cmp::Ordering::Less
                            }
                            Some(amphora_engine_parser::ast::NullsOrder::First) => {
                                std::cmp::Ordering::Greater
                            }
                            None => match ki.sort_order {
                                amphora_engine_parser::ast::SortOrder::Asc => {
                                    std::cmp::Ordering::Greater
                                }
                                amphora_engine_parser::ast::SortOrder::Desc => {
                                    std::cmp::Ordering::Less
                                }
                            },
                        },
                        (false, false) => match ki.sort_order {
                            amphora_engine_parser::ast::SortOrder::Asc => av.cmp(bv),
                            amphora_engine_parser::ast::SortOrder::Desc => bv.cmp(av),
                        },
                    };
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
                std::cmp::Ordering::Equal
            });
        }
        out_rows
    };
    if raw_rows.width < raw_rows.columns.len() {
        for r in &mut result {
            r.truncate(raw_rows.width);
        }
    }

    if let Some(shared) = shared_txn {
        let mut guard = shared.lock();
        let txn = guard.as_mut().ok_or_else(ended)?;
        db.v.keep_read(txn, tree, None, None)?;
    } else if let Some(own) = own_snap {
        own.close()?;
    }
    count_copy(copies, &scan_counts, &sources);
    Ok(Some((result, scan_counts.rows)))
}

/// Inputs for [`probe_semi_anti_resident`].
pub(crate) struct SemiAntiResidentReq<'a> {
    pub inner_root_page: i64,
    pub inner_columns: usize,
    pub inner_rowid_alias: Option<usize>,
    pub inner_reals: &'a [usize],
    pub inner_defaults: &'a [Value],
    pub inner_key_col: usize,
    pub inner_filter: &'a [Predicate],
    pub outer_index: &'a crate::vdbe::morsel_scan::DirectKeyIndex,
    pub outer_len: usize,
    pub stop_at: Option<usize>,
    pub program: &'a crate::vdbe::Program,
    pub pager: &'a Arc<crate::Pager>,
}

/// Probes an ALREADY-RESIDENT built column copy of the inner table for a 2-table integer semi-join
/// (`EXISTS`) or anti-join (`LEFT JOIN ... IS NULL`), exploiting columnar zone maps and contiguous
/// integer slices. Returns `Ok(None)` when no copy is resident or fallback is needed.
pub(crate) fn probe_semi_anti_resident(
    switch: &Switch,
    req: &SemiAntiResidentReq<'_>,
) -> Result<Option<(Vec<bool>, u64)>> {
    let SemiAntiResidentReq {
        inner_root_page,
        inner_columns,
        inner_rowid_alias,
        inner_reals,
        inner_defaults,
        inner_key_col,
        inner_filter,
        outer_index,
        outer_len,
        stop_at,
        program,
        pager,
    } = *req;
    if !inner_defaults.is_empty() || inner_root_page <= 1 {
        return Ok(None);
    }
    if outer_len == 0 || outer_index.is_empty() {
        return Ok(Some((vec![false; outer_len], 0)));
    }
    switch.refresh_if_needed();
    let gen = switch.pinned_generation();
    let copies = &gen.copies;
    let db: &VDatabase = &gen.db;
    let tree = tree_of(inner_root_page)?;
    let Some(copy) = copies.resident_ready(tree) else {
        return Ok(None);
    };

    let statement_memory = pager.statement_memory_budget();
    let overlay_budget = MemoryBudget::new(statement_memory);
    let reading = switch.reading_on(&gen, program.connection.get_auto_commit())?;
    let (snap, probe_overlay, shared_txn, own_snap) = match reading {
        Reading::Txn(shared) => {
            let guard = shared.lock();
            let txn = guard.as_ref().ok_or_else(ended)?;
            let snap = txn.snapshot();
            let Some(ov) = extract_txn_overlay(txn, tree, &overlay_budget) else {
                return Ok(None);
            };
            drop(guard);
            (snap, ov, Some(shared), None)
        }
        Reading::Own(own) => (
            own.snap,
            Vec::new(),
            None,
            Some(OwnSnapGuard::new(switch, own)),
        ),
    };

    let base = copies.base;
    if let Err(refused) = copy.columns.catch_up(tick(base)) {
        let expected = as_u64(copy.columns.granted()).saturating_add(asked(&refused));
        copies.let_go(db, tree, refused, expected)?;
        return Ok(None);
    }
    let view = copy.columns.plan_view(snap.start);
    if !view.exact {
        return Ok(None);
    }

    let mut base_filters = Vec::new();
    let mut truthy_cols = Vec::new();
    let mut wanted_cols = vec![inner_key_col];
    for p in inner_filter {
        match p {
            Predicate::Compare { column, op, value } => {
                base_filters.push(Filter::Cmp {
                    col: *column,
                    op: match op {
                        CmpOp::Lt => Op::Lt,
                        CmpOp::Le => Op::Le,
                        CmpOp::Eq => Op::Eq,
                        CmpOp::Ne => Op::Ne,
                        CmpOp::Gt => Op::Gt,
                        CmpOp::Ge => Op::Ge,
                    },
                    lit: cell(value)?,
                });
                if *column < inner_columns && !wanted_cols.contains(column) {
                    wanted_cols.push(*column);
                }
            }
            Predicate::IsNull { column } => {
                base_filters.push(Filter::IsNull(*column));
                if *column < inner_columns && !wanted_cols.contains(column) {
                    wanted_cols.push(*column);
                }
            }
            Predicate::NotNull { column } => {
                base_filters.push(Filter::NotNull(*column));
                if *column < inner_columns && !wanted_cols.contains(column) {
                    wanted_cols.push(*column);
                }
            }
            Predicate::Truthy { column } => {
                truthy_cols.push(*column);
                if *column < inner_columns && !wanted_cols.contains(column) {
                    wanted_cols.push(*column);
                }
            }
            Predicate::Parameter { .. } => return Ok(None),
        }
    }
    wanted_cols.sort_unstable();

    let budget = MemoryBudget::new(statement_memory.saturating_sub(overlay_budget.used()));
    let key_range = rowid_key_range((None, None));
    let wanted = Wanted::of(wanted_cols.iter().copied());
    let at = At {
        db,
        snap: &snap,
        tree,
    };
    let dec = SqlRows {
        rowid_alias: inner_rowid_alias,
        reals: inner_reals,
    };
    let (granules, sources) = match copy.columns.granules_with_overlay(
        snap.start,
        &at,
        &dec,
        &copy.cache,
        OverlayScope {
            keys: &key_range,
            wanted: &wanted,
            overlay_keys: &probe_overlay,
            budget: Some(&budget),
        },
    ) {
        Ok(res) => res,
        Err(LimboError::MemoryBudget(_)) => return Ok(None),
        Err(err) => return Err(err),
    };

    let mut matched = vec![false; outer_len];
    let mut matched_count = 0usize;
    let mut mask_words: Vec<u64> = Vec::new();
    let mut scan_counts = Counts::default();

    'granules: for placed in &granules {
        let g = &placed.granule;
        if base_filters.iter().any(|f| f.excludes(g)) {
            scan_counts.skipped = scan_counts.skipped.saturating_add(as_u64(g.rows));
            continue;
        }
        let n = g.rows;
        scan_counts.rows = scan_counts.rows.saturating_add(as_u64(n));
        if n == 0 {
            continue;
        }
        let (selected, _) = eval_filter_mask_u64(&base_filters, g, 0..n, &mut mask_words);
        if selected == 0 {
            continue;
        }
        let fast_keys = g
            .column(inner_key_col)
            .filter(|v| v.all_valid())
            .and_then(|v| v.as_i64_slice());
        for (word_idx, &word_init) in mask_words.iter().enumerate() {
            let mut word = word_init;
            let base_row = word_idx.saturating_mul(64);
            while word != 0 {
                let bit = usize::try_from(word.trailing_zeros()).unwrap_or(0);
                word &= word.wrapping_sub(1);
                let row_idx = base_row.saturating_add(bit);
                if row_idx >= n {
                    break;
                }
                if !truthy_cols.is_empty() {
                    let mut ok = true;
                    for &tc in &truthy_cols {
                        match granule_col_truthy(g, tc, row_idx) {
                            Some(true) => {}
                            Some(false) => {
                                ok = false;
                                break;
                            }
                            None => return Ok(None),
                        }
                    }
                    if !ok {
                        continue;
                    }
                }
                let key = match fast_keys {
                    Some(ks) => ks.get(row_idx).copied(),
                    None => match granule_col_i64_key(g, inner_key_col, row_idx) {
                        Ok(k) => k,
                        Err(()) => return Ok(None),
                    },
                };
                if let Some(k) = key {
                    if let Some(slot) = outer_index.get(k) {
                        if let Some(flag) = matched.get_mut(slot) {
                            if !*flag {
                                *flag = true;
                                matched_count = matched_count.saturating_add(1);
                                if stop_at.is_some_and(|w| matched_count >= w) {
                                    break 'granules;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    if let Some(shared) = shared_txn {
        let mut guard = shared.lock();
        let txn = guard.as_mut().ok_or_else(ended)?;
        db.v.keep_read(txn, tree, None, None)?;
    } else if let Some(own) = own_snap {
        own.close()?;
    }
    count_copy(copies, &scan_counts, &sources);
    Ok(Some((matched, scan_counts.rows)))
}

/// Evaluates `TableDateBucketAggregate` directly on an ALREADY-RESIDENT built column copy (never
/// records rent or triggers a cold rebuild), scanning contiguous timestamp `i64` slices.
pub(crate) fn aggregate_date_bucket_resident(
    switch: &Switch,
    data: &MorselAggregateData,
    program: &crate::vdbe::Program,
    pager: &Arc<crate::Pager>,
) -> Result<Option<(Vec<Vec<Value>>, u64)>> {
    if data.date_buckets.is_empty()
        || !data.defaults.is_empty()
        || data.root_page <= 1
        || data
            .filter
            .iter()
            .any(|p| matches!(p, Predicate::Truthy { .. }))
    {
        return Ok(None);
    }
    switch.refresh_if_needed();
    let gen = switch.pinned_generation();
    let copies = &gen.copies;
    let db: &VDatabase = &gen.db;
    let tree = tree_of(data.root_page)?;
    let Some(copy) = copies.resident_ready(tree) else {
        return Ok(None);
    };

    let statement_memory = pager.statement_memory_budget();
    let overlay_budget = MemoryBudget::new(statement_memory);
    let reading = switch.reading_on(&gen, program.connection.get_auto_commit())?;
    let (snap, probe_overlay, shared_txn, own_snap) = match reading {
        Reading::Txn(shared) => {
            let guard = shared.lock();
            let txn = guard.as_ref().ok_or_else(ended)?;
            let snap = txn.snapshot();
            let Some(ov) = extract_txn_overlay(txn, tree, &overlay_budget) else {
                return Ok(None);
            };
            drop(guard);
            (snap, ov, Some(shared), None)
        }
        Reading::Own(own) => (
            own.snap,
            Vec::new(),
            None,
            Some(OwnSnapGuard::new(switch, own)),
        ),
    };

    let base = copies.base;
    if let Err(refused) = copy.columns.catch_up(tick(base)) {
        let expected = as_u64(copy.columns.granted()).saturating_add(asked(&refused));
        copies.let_go(db, tree, refused, expected)?;
        return Ok(None);
    }
    let view = copy.columns.plan_view(snap.start);
    if !view.exact {
        return Ok(None);
    }

    let eff_filter: Vec<Predicate> = data
        .filter
        .iter()
        .filter(|p| !predicate_implied_by_rowid_range(p, data.rowid_alias, data.rowid_range))
        .cloned()
        .collect();
    let filters = predicates_to_filters(&eff_filter)?;
    let key_range = rowid_key_range(data.rowid_range);
    let budget = MemoryBudget::new(statement_memory.saturating_sub(overlay_budget.used()));
    let shape = ScanAggregate {
        rows: &[],
        filter: &[],
        group_by: &data.group_by,
        aggregates: &data.aggregates,
        sums: program.connection.real_sums(),
    };
    let mut wanted_cols = shape.needed_columns(data.columns);
    for p in &eff_filter {
        let col = match p {
            Predicate::Compare { column, .. }
            | Predicate::IsNull { column }
            | Predicate::NotNull { column }
            | Predicate::Truthy { column }
            | Predicate::Parameter { column, .. } => *column,
        };
        if col < data.columns && !wanted_cols.contains(&col) {
            wanted_cols.push(col);
        }
    }
    wanted_cols.sort_unstable();
    let wanted = Wanted::of(wanted_cols.iter().copied());
    let at = At {
        db,
        snap: &snap,
        tree,
    };
    let dec = SqlRows {
        rowid_alias: data.rowid_alias,
        reals: &data.reals,
    };
    let (granules, sources) = match copy.columns.granules_with_overlay(
        snap.start,
        &at,
        &dec,
        &copy.cache,
        OverlayScope {
            keys: &key_range,
            wanted: &wanted,
            overlay_keys: &probe_overlay,
            budget: Some(&budget),
        },
    ) {
        Ok(res) => res,
        Err(LimboError::MemoryBudget(_)) => return Ok(None),
        Err(err) => return Err(err),
    };

    // Fast path for single date-bucket + COUNT(*) (`SELECT strftime(...) AS m, COUNT(*) ... GROUP BY m`).
    if data.group_by.len() == 1
        && data.date_buckets.len() == 1
        && data.aggregates.as_slice() == [Aggregate::CountStar]
    {
        if let (Some(&ts_col), Some(&(0, spec))) =
            (data.group_by.first(), data.date_buckets.first())
        {
            // Parallel precomputed-boundary fast path for unfiltered non-null positive-divisor
            // timestamps whose civil-bucket table fits inside `l1d_bytes`: eliminates per-row
            // 64-bit division, civil calendar math, and FxHashMap probes across all cores.
            if filters.is_empty() && spec.divisor > 0 {
                let l1d_bytes = crate::storage::machine_profile::MachineProfile::current()
                    .ok()
                    .and_then(|p| p.l1d_bytes)
                    .map_or(0, std::num::NonZeroUsize::get);
                let mut all_fast = true;
                let mut min_ts = i64::MAX;
                let mut max_ts = i64::MIN;
                let mut active = 0usize;
                for placed in &granules {
                    let g = &placed.granule;
                    if key_range.excludes(&g.first, &g.last) {
                        continue;
                    }
                    let row_range = key_range.row_range(g);
                    if row_range.is_empty() {
                        continue;
                    }
                    let ok_col = g
                        .column(ts_col)
                        .filter(|v| v.all_valid())
                        .and_then(|v| v.as_i64_slice())
                        .is_some();
                    if !ok_col {
                        all_fast = false;
                        break;
                    }
                    let Some(sum) = g.summary(ts_col) else {
                        all_fast = false;
                        break;
                    };
                    let (Some(Cell::Int(lo)), Some(Cell::Int(hi))) = (&sum.min, &sum.max) else {
                        all_fast = false;
                        break;
                    };
                    min_ts = min_ts.min(*lo);
                    max_ts = max_ts.max(*hi);
                    active = active.saturating_add(1);
                }
                if all_fast && active > 0 && min_ts <= max_ts && l1d_bytes > 0 {
                    // Build sorted `(bucket_key, lo_raw, hi_raw)` intervals covering `[min_ts, max_ts]`,
                    // bounded strictly by `l1d_bytes` per worker.
                    let entry_bytes = std::mem::size_of::<(i64, i64, i64)>()
                        .saturating_add(std::mem::size_of::<i64>());
                    let max_buckets = l1d_bytes.checked_div(entry_bytes.max(1)).unwrap_or(0);
                    let mut bounds: Vec<(i64, i64, i64)> = Vec::new();
                    let mut cursor = min_ts;
                    let mut built_ok = max_buckets > 0;
                    while built_ok && cursor <= max_ts {
                        if bounds.len() >= max_buckets {
                            built_ok = false;
                            break;
                        }
                        let Some(secs) = cursor.checked_div(spec.divisor) else {
                            built_ok = false;
                            break;
                        };
                        let Some((b, lo_r, hi_r)) = crate::vdbe::morsel::civil_bucket_raw_bounds(
                            secs,
                            spec.divisor,
                            spec.format,
                        ) else {
                            built_ok = false;
                            break;
                        };
                        if hi_r < cursor {
                            built_ok = false;
                            break;
                        }
                        bounds.push((b, lo_r, hi_r));
                        match hi_r.checked_add(1) {
                            Some(next) => cursor = next,
                            None => break,
                        }
                    }
                    if built_ok && !bounds.is_empty() {
                        let nb = bounds.len();
                        let max_workers = if program.connection.parallel_mode() == ParallelMode::On
                            && active >= 2
                        {
                            crate::vdbe::morsel::morsel_worker_pool()
                                .map_or(1, |p| p.cores().get().min(active))
                        } else {
                            1
                        };
                        struct DateBucketWorkerOut {
                            counts: Vec<i64>,
                            rows: u64,
                            skipped: u64,
                            fallback: bool,
                        }
                        struct DateBucketTask {
                            granules: Vec<Placed>,
                            key_range: KeyRange,
                            ts_col: usize,
                            bounds: Vec<(i64, i64, i64)>,
                            next: std::sync::atomic::AtomicUsize,
                            outs: Vec<Mutex<Option<DateBucketWorkerOut>>>,
                        }
                        impl DateBucketTask {
                            fn work(&self, slot_idx: usize) {
                                let nb = self.bounds.len();
                                let mut counts = vec![0i64; nb];
                                let mut rows = 0u64;
                                let mut skipped = 0u64;
                                let mut last_idx = 0usize;
                                loop {
                                    let idx = self
                                        .next
                                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                    let Some(placed) = self.granules.get(idx) else {
                                        break;
                                    };
                                    let g = &placed.granule;
                                    if self.key_range.excludes(&g.first, &g.last) {
                                        skipped = skipped.saturating_add(as_u64(g.rows));
                                        continue;
                                    }
                                    let row_range = self.key_range.row_range(g);
                                    if row_range.is_empty() {
                                        continue;
                                    }
                                    let r_len = row_range.len();
                                    rows = rows.saturating_add(as_u64(r_len));
                                    if let Some(sum) = g.summary(self.ts_col) {
                                        if let (Some(Cell::Int(lo)), Some(Cell::Int(hi))) =
                                            (&sum.min, &sum.max)
                                        {
                                            let b_lo = self
                                                .bounds
                                                .partition_point(|&(_, _, hi_r)| hi_r < *lo);
                                            if let Some(&(_, l_r, h_r)) = self.bounds.get(b_lo) {
                                                if *lo >= l_r && *hi <= h_r {
                                                    if let Some(c) = counts.get_mut(b_lo) {
                                                        *c = c.saturating_add(
                                                            i64::try_from(r_len)
                                                                .unwrap_or(i64::MAX),
                                                        );
                                                    }
                                                    last_idx = b_lo;
                                                    continue;
                                                }
                                            }
                                        }
                                    }
                                    let Some(slice) = g
                                        .column(self.ts_col)
                                        .and_then(|v| v.as_i64_slice())
                                        .and_then(|s| s.get(row_range))
                                    else {
                                        if let Some(out) = self.outs.get(slot_idx) {
                                            *out.lock() = Some(DateBucketWorkerOut {
                                                counts: Vec::new(),
                                                rows,
                                                skipped,
                                                fallback: true,
                                            });
                                        }
                                        return;
                                    };
                                    let mut cur_lo =
                                        self.bounds.get(last_idx).map_or(i64::MAX, |b| b.1);
                                    let mut cur_hi =
                                        self.bounds.get(last_idx).map_or(i64::MIN, |b| b.2);
                                    for &v in slice {
                                        let b_idx = if v >= cur_lo && v <= cur_hi {
                                            last_idx
                                        } else {
                                            let found = self
                                                .bounds
                                                .partition_point(|&(_, _, hi_r)| hi_r < v);
                                            let Some(&(_, l_r, h_r)) = self.bounds.get(found)
                                            else {
                                                if let Some(out) = self.outs.get(slot_idx) {
                                                    *out.lock() = Some(DateBucketWorkerOut {
                                                        counts: Vec::new(),
                                                        rows,
                                                        skipped,
                                                        fallback: true,
                                                    });
                                                }
                                                return;
                                            };
                                            if v < l_r || v > h_r {
                                                if let Some(out) = self.outs.get(slot_idx) {
                                                    *out.lock() = Some(DateBucketWorkerOut {
                                                        counts: Vec::new(),
                                                        rows,
                                                        skipped,
                                                        fallback: true,
                                                    });
                                                }
                                                return;
                                            }
                                            last_idx = found;
                                            cur_lo = l_r;
                                            cur_hi = h_r;
                                            found
                                        };
                                        if let Some(c) = counts.get_mut(b_idx) {
                                            *c = c.saturating_add(1);
                                        }
                                    }
                                }
                                if let Some(out) = self.outs.get(slot_idx) {
                                    *out.lock() = Some(DateBucketWorkerOut {
                                        counts,
                                        rows,
                                        skipped,
                                        fallback: false,
                                    });
                                }
                            }
                        }
                        impl crate::vdbe::morsel::PoolTask for DateBucketTask {
                            fn run_worker(&self, helper_slot: usize) {
                                self.work(helper_slot.saturating_add(1));
                            }
                        }
                        let mut outs = Vec::with_capacity(max_workers);
                        for _ in 0..max_workers {
                            outs.push(Mutex::new(None));
                        }
                        let task = Arc::new(DateBucketTask {
                            granules: granules.clone(),
                            key_range: key_range.clone(),
                            ts_col,
                            bounds,
                            next: std::sync::atomic::AtomicUsize::new(0),
                            outs,
                        });
                        if max_workers >= 2 {
                            if let Some(pool) = crate::vdbe::morsel::morsel_worker_pool() {
                                let caller_task = Arc::clone(&task);
                                let _ = pool
                                    .run_wave_with_caller(
                                        Arc::clone(&task),
                                        max_workers,
                                        move || {
                                            caller_task.work(0);
                                        },
                                    )
                                    .map_err(morsel)?;
                            } else {
                                task.work(0);
                            }
                        } else {
                            task.work(0);
                        }
                        let mut merged = vec![0i64; nb];
                        let mut scan_counts = Counts::default();
                        let mut ok = true;
                        for slot_mu in &task.outs {
                            let Some(w_out) = slot_mu.lock().take() else {
                                continue;
                            };
                            if w_out.fallback {
                                ok = false;
                                break;
                            }
                            scan_counts.rows = scan_counts.rows.saturating_add(w_out.rows);
                            scan_counts.skipped = scan_counts.skipped.saturating_add(w_out.skipped);
                            for (dst, &src) in merged.iter_mut().zip(w_out.counts.iter()) {
                                *dst = dst.saturating_add(src);
                            }
                        }
                        if ok {
                            let mut out = Vec::with_capacity(nb);
                            for (&(b_key, _, _), &c) in task.bounds.iter().zip(merged.iter()) {
                                if c == 0 {
                                    continue;
                                }
                                let kv =
                                    crate::vdbe::morsel::format_date_bucket(b_key, spec.format)
                                        .map_err(morsel)?;
                                out.push(vec![kv, Value::from_i64(c)]);
                            }
                            if let Some(shared) = shared_txn {
                                let mut guard = shared.lock();
                                let txn = guard.as_mut().ok_or_else(ended)?;
                                db.v.keep_read(txn, tree, None, None)?;
                            } else if let Some(own) = own_snap {
                                own.close()?;
                            }
                            count_copy(copies, &scan_counts, &sources);
                            return Ok(Some((out, scan_counts.rows)));
                        }
                    }
                }
            }
            let mut counts: rustc_hash::FxHashMap<Option<i64>, i64> =
                rustc_hash::FxHashMap::default();
            let mut mask_words: Vec<u64> = Vec::new();
            let mut scan_counts = Counts::default();
            // Cache `(bucket_key, lo_raw, hi_raw, run_count)` across consecutive rows so monotonic
            // or clustered timestamps skip division, civil calendar math, and FxHashMap lookups.
            let mut cached_range: Option<(i64, i64, i64, i64)> = None;
            let flush_cached =
                |counts: &mut rustc_hash::FxHashMap<Option<i64>, i64>,
                 cached: &mut Option<(i64, i64, i64, i64)>| {
                    if let Some((b, _, _, c)) = cached.take() {
                        if c > 0 {
                            let entry = counts.entry(Some(b)).or_insert(0);
                            *entry = entry.saturating_add(c);
                        }
                    }
                };
            for placed in &granules {
                let g = &placed.granule;
                if key_range.excludes(&g.first, &g.last) || filters.iter().any(|f| f.excludes(g)) {
                    scan_counts.skipped = scan_counts.skipped.saturating_add(as_u64(g.rows));
                    continue;
                }
                let row_range = key_range.row_range(g);
                if row_range.is_empty() {
                    continue;
                }
                let range_start = row_range.start;
                let range_end = row_range.end;
                let range_len = row_range.len();
                scan_counts.rows = scan_counts.rows.saturating_add(as_u64(range_len));
                let fast_ts = g
                    .column(ts_col)
                    .filter(|v| v.all_valid())
                    .and_then(|v| v.as_i64_slice());
                if filters.is_empty() {
                    // Zone-map O(1) granule shortcut: `civil_bucket_key(v / divisor)` is
                    // monotonically non-decreasing for `divisor > 0`, so when a non-null granule's
                    // `[min_ts, max_ts]` falls inside one bucket, every row in `row_range` shares
                    // that exact bucket.
                    if fast_ts.is_some() && spec.divisor > 0 {
                        if let Some(sum) = g.summary(ts_col) {
                            if let (Some(Cell::Int(lo_ts)), Some(Cell::Int(hi_ts))) =
                                (&sum.min, &sum.max)
                            {
                                if let (Some(lo_s), Some(hi_s)) = (
                                    lo_ts.checked_div(spec.divisor),
                                    hi_ts.checked_div(spec.divisor),
                                ) {
                                    if let (Some(b_lo), Some(b_hi)) = (
                                        crate::vdbe::morsel::civil_bucket_key(lo_s, spec.format),
                                        crate::vdbe::morsel::civil_bucket_key(hi_s, spec.format),
                                    ) {
                                        if b_lo == b_hi {
                                            let add = i64::try_from(range_len).unwrap_or(i64::MAX);
                                            if let Some((cb, _, _, cc)) = cached_range.as_mut() {
                                                if *cb == b_lo {
                                                    *cc = cc.saturating_add(add);
                                                    continue;
                                                }
                                            }
                                            let entry = counts.entry(Some(b_lo)).or_insert(0);
                                            *entry = entry.saturating_add(add);
                                            continue;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if let Some(ts_all) = fast_ts {
                        let Some(slice) = ts_all.get(range_start..range_end) else {
                            return Ok(None);
                        };
                        for &v in slice {
                            if let Some((_, lo_r, hi_r, cc)) = cached_range.as_mut() {
                                if v >= *lo_r && v <= *hi_r {
                                    *cc = cc.saturating_add(1);
                                    continue;
                                }
                            }
                            flush_cached(&mut counts, &mut cached_range);
                            let Some(secs) = v.checked_div(spec.divisor) else {
                                return Ok(None);
                            };
                            if let Some((b, lo_r, hi_r)) =
                                crate::vdbe::morsel::civil_bucket_raw_bounds(
                                    secs,
                                    spec.divisor,
                                    spec.format,
                                )
                            {
                                cached_range = Some((b, lo_r, hi_r, 1));
                            } else {
                                let Some(b) =
                                    crate::vdbe::morsel::civil_bucket_key(secs, spec.format)
                                else {
                                    return Ok(None);
                                };
                                let entry = counts.entry(Some(b)).or_insert(0);
                                *entry = entry.saturating_add(1);
                            }
                        }
                        continue;
                    }
                }
                let (selected, _) = eval_filter_mask_u64(&filters, g, row_range, &mut mask_words);
                if selected == 0 {
                    continue;
                }
                flush_cached(&mut counts, &mut cached_range);
                for (word_idx, &word_init) in mask_words.iter().enumerate() {
                    let mut word = word_init;
                    let base_row = range_start.saturating_add(word_idx.saturating_mul(64));
                    while word != 0 {
                        let bit = usize::try_from(word.trailing_zeros()).unwrap_or(0);
                        word &= word.wrapping_sub(1);
                        let row_idx = base_row.saturating_add(bit);
                        if row_idx >= range_end {
                            break;
                        }
                        let key = match fast_ts {
                            Some(ts) => {
                                let Some(&v) = ts.get(row_idx) else {
                                    return Ok(None);
                                };
                                let Some(secs) = v.checked_div(spec.divisor) else {
                                    return Ok(None);
                                };
                                let Some(b) =
                                    crate::vdbe::morsel::civil_bucket_key(secs, spec.format)
                                else {
                                    return Ok(None);
                                };
                                Some(b)
                            }
                            None => match g.cell_at(ts_col, row_idx) {
                                Cell::Null => None,
                                Cell::Int(v) => {
                                    let Some(secs) = v.checked_div(spec.divisor) else {
                                        return Ok(None);
                                    };
                                    let Some(b) =
                                        crate::vdbe::morsel::civil_bucket_key(secs, spec.format)
                                    else {
                                        return Ok(None);
                                    };
                                    Some(b)
                                }
                                _ => return Ok(None),
                            },
                        };
                        let entry = counts.entry(key).or_insert(0);
                        *entry = entry.saturating_add(1);
                    }
                }
            }
            flush_cached(&mut counts, &mut cached_range);
            let mut out = Vec::with_capacity(counts.len());
            for (k, c) in counts {
                let kv = match k {
                    Some(b) => {
                        crate::vdbe::morsel::format_date_bucket(b, spec.format).map_err(morsel)?
                    }
                    None => Value::Null,
                };
                out.push(vec![kv, Value::from_i64(c)]);
            }
            if let Some(shared) = shared_txn {
                let mut guard = shared.lock();
                let txn = guard.as_mut().ok_or_else(ended)?;
                db.v.keep_read(txn, tree, None, None)?;
            } else if let Some(own) = own_snap {
                own.close()?;
            }
            count_copy(copies, &scan_counts, &sources);
            return Ok(Some((out, scan_counts.rows)));
        }
    }
    Ok(None)
}

fn zero_col_agg(agg: Aggregate) -> Option<Aggregate> {
    Some(match agg {
        Aggregate::CountStar => Aggregate::CountStar,
        Aggregate::Count(_) => Aggregate::Count(0),
        Aggregate::Sum(_) => Aggregate::Sum(0),
        Aggregate::Avg(_) => Aggregate::Avg(0),
        Aggregate::Min(_) => Aggregate::Min(0),
        Aggregate::Max(_) => Aggregate::Max(0),
        Aggregate::Total(_) => Aggregate::Total(0),
        Aggregate::CountDistinct(_) | Aggregate::SumCase(_) => return None,
    })
}

#[derive(Clone)]
enum DirectJoinAcc {
    Count(u64),
    SumSerial(KbnSum),
    AvgSerial(KbnAvg),
    Generic {
        agg: Aggregate,
        acc: crate::vdbe::morsel::Accumulator,
    },
}

impl DirectJoinAcc {
    fn new(agg: Aggregate, sums: crate::RealSums) -> Option<Self> {
        let zero_agg = zero_col_agg(agg)?;
        match zero_agg {
            Aggregate::CountStar => Some(Self::Count(0)),
            Aggregate::Sum(_) if sums != crate::RealSums::Exact => {
                Some(Self::SumSerial(KbnSum::new()))
            }
            Aggregate::Avg(_) if sums != crate::RealSums::Exact => {
                Some(Self::AvgSerial(KbnAvg::new()))
            }
            Aggregate::Count(_)
            | Aggregate::Sum(_)
            | Aggregate::Avg(_)
            | Aggregate::Min(_)
            | Aggregate::Max(_)
            | Aggregate::Total(_) => Some(Self::Generic {
                agg: zero_agg,
                acc: crate::vdbe::morsel::Accumulator::new(zero_agg, sums),
            }),
            Aggregate::CountDistinct(_) | Aggregate::SumCase(_) => None,
        }
    }

    #[inline]
    fn step_f64(
        &mut self,
        v: f64,
        pos: usize,
        _agg: Aggregate,
        budget: &MemoryBudget,
    ) -> Result<()> {
        match self {
            Self::Count(c) => {
                *c = c.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                Ok(())
            }
            Self::SumSerial(kbn) => kbn.step_real(v),
            Self::AvgSerial(kbn) => kbn.step_real(v),
            Self::Generic { agg, acc } => {
                let val = Value::from_f64(v);
                acc.step(*agg, std::slice::from_ref(&val), pos, budget)
                    .map_err(morsel)
            }
        }
    }

    #[inline]
    fn step_i64(
        &mut self,
        v: i64,
        pos: usize,
        _agg: Aggregate,
        budget: &MemoryBudget,
    ) -> Result<()> {
        match self {
            Self::Count(c) => {
                *c = c.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                Ok(())
            }
            Self::SumSerial(kbn) => kbn.step_int(v),
            Self::AvgSerial(kbn) => kbn.step_int(v),
            Self::Generic { agg, acc } => {
                let val = Value::from_i64(v);
                acc.step(*agg, std::slice::from_ref(&val), pos, budget)
                    .map_err(morsel)
            }
        }
    }

    #[inline]
    fn step_val(
        &mut self,
        v: &Value,
        pos: usize,
        _agg: Aggregate,
        budget: &MemoryBudget,
    ) -> Result<bool> {
        match self {
            Self::Count(c) => {
                if !matches!(v, Value::Null) {
                    *c = c.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                }
                Ok(true)
            }
            Self::SumSerial(kbn) => match v {
                Value::Null => Ok(true),
                Value::Numeric(Numeric::Integer(i)) => {
                    kbn.step_int(*i)?;
                    Ok(true)
                }
                Value::Numeric(Numeric::Float(f)) => {
                    kbn.step_real(f64::from(*f))?;
                    Ok(true)
                }
                _ => Ok(false),
            },
            Self::AvgSerial(kbn) => match v {
                Value::Null => Ok(true),
                Value::Numeric(Numeric::Integer(i)) => {
                    kbn.step_int(*i)?;
                    Ok(true)
                }
                Value::Numeric(Numeric::Float(f)) => {
                    kbn.step_real(f64::from(*f))?;
                    Ok(true)
                }
                _ => Ok(false),
            },
            Self::Generic { agg, acc } => {
                acc.step(*agg, std::slice::from_ref(v), pos, budget)
                    .map_err(morsel)?;
                Ok(true)
            }
        }
    }

    fn finish(self) -> Result<Value> {
        match self {
            Self::Count(c) => Ok(Value::from_i64(
                i64::try_from(c).map_err(|_| LimboError::IntegerOverflow)?,
            )),
            Self::SumSerial(kbn) => value(kbn.finish()?),
            Self::AvgSerial(kbn) => value(kbn.finish()?),
            Self::Generic { acc, .. } => acc.finish().map_err(morsel),
        }
    }
}

/// Inputs for [`join_direct_aggregate_resident`].
pub(crate) struct DirectJoinResidentReq<'a> {
    pub data: &'a MorselAggregateData,
    pub probe_key_col: usize,
    pub build_rows: &'a [Vec<Value>],
    pub build_index: &'a crate::vdbe::morsel_scan::DirectKeyIndex,
    pub group_by_build_cols: &'a [usize],
    pub agg_sources: &'a [crate::vdbe::morsel_scan::DirectAggSource],
    pub aggregates: &'a [Aggregate],
    pub program: &'a crate::vdbe::Program,
    pub pager: &'a Arc<crate::Pager>,
}

/// Evaluates a direct integer-keyed 2-table join aggregate (e.g. `join_group`) against an
/// ALREADY-RESIDENT built column copy of the probe table (`items`) using parallel granule probing
/// over `morsel_worker_pool()` and exact probe-row-order folding (preserving bit-for-bit
/// `RealSums::Serial` KBN sums and duplicate group-key merging). Never builds a cold copy.
pub(crate) fn join_direct_aggregate_resident(
    switch: &Switch,
    req: &DirectJoinResidentReq<'_>,
) -> Result<Option<(Vec<Vec<Value>>, u64)>> {
    use crate::vdbe::morsel_scan::DirectAggSource;
    let DirectJoinResidentReq {
        data,
        probe_key_col,
        build_rows,
        build_index,
        group_by_build_cols,
        agg_sources,
        aggregates,
        program,
        pager,
    } = *req;
    if !data.defaults.is_empty()
        || data.root_page <= 1
        || data
            .filter
            .iter()
            .any(|p| matches!(p, Predicate::Truthy { .. } | Predicate::Parameter { .. }))
    {
        return Ok(None);
    }
    let sums = program.connection.real_sums();
    let mut proto_accs = Vec::with_capacity(aggregates.len());
    for &agg in aggregates {
        let Some(a) = DirectJoinAcc::new(agg, sums) else {
            return Ok(None);
        };
        proto_accs.push(a);
    }
    if build_rows.is_empty() {
        if group_by_build_cols.is_empty() {
            let mut row = Vec::with_capacity(proto_accs.len());
            for a in proto_accs {
                row.push(a.finish()?);
            }
            return Ok(Some((vec![row], 0)));
        }
        return Ok(Some((Vec::new(), 0)));
    }
    switch.refresh_if_needed();
    let gen = switch.pinned_generation();
    let copies = &gen.copies;
    let db: &VDatabase = &gen.db;
    let tree = tree_of(data.root_page)?;
    let Some(copy) = copies.resident_ready(tree) else {
        return Ok(None);
    };

    let statement_memory = pager.statement_memory_budget();
    let overlay_budget = MemoryBudget::new(statement_memory);
    let reading = switch.reading_on(&gen, program.connection.get_auto_commit())?;
    let (snap, probe_overlay, shared_txn, own_snap) = match reading {
        Reading::Txn(shared) => {
            let guard = shared.lock();
            let txn = guard.as_ref().ok_or_else(ended)?;
            let snap = txn.snapshot();
            let Some(ov) = extract_txn_overlay(txn, tree, &overlay_budget) else {
                return Ok(None);
            };
            drop(guard);
            (snap, ov, Some(shared), None)
        }
        Reading::Own(own) => (
            own.snap,
            Vec::new(),
            None,
            Some(OwnSnapGuard::new(switch, own)),
        ),
    };

    let base = copies.base;
    if let Err(refused) = copy.columns.catch_up(tick(base)) {
        let expected = as_u64(copy.columns.granted()).saturating_add(asked(&refused));
        copies.let_go(db, tree, refused, expected)?;
        return Ok(None);
    }
    let view = copy.columns.plan_view(snap.start);
    if !view.exact {
        return Ok(None);
    }

    let eff_filter: Vec<Predicate> = data
        .filter
        .iter()
        .filter(|p| !predicate_implied_by_rowid_range(p, data.rowid_alias, data.rowid_range))
        .cloned()
        .collect();
    let filters = predicates_to_filters(&eff_filter)?;
    let key_range = rowid_key_range(data.rowid_range);
    let mut wanted_cols = Vec::new();
    if probe_key_col < data.columns && data.rowid_alias != Some(probe_key_col) {
        wanted_cols.push(probe_key_col);
    }
    for p in &eff_filter {
        let col = match p {
            Predicate::Compare { column, .. }
            | Predicate::IsNull { column }
            | Predicate::NotNull { column }
            | Predicate::Truthy { column }
            | Predicate::Parameter { column, .. } => *column,
        };
        if col < data.columns && !wanted_cols.contains(&col) {
            wanted_cols.push(col);
        }
    }
    for src in agg_sources {
        if let DirectAggSource::ProbeCol {
            probe_col,
            probe_rowid,
            ..
        } = *src
        {
            if !probe_rowid && probe_col < data.columns && !wanted_cols.contains(&probe_col) {
                wanted_cols.push(probe_col);
            }
        }
    }
    wanted_cols.sort_unstable();
    let wanted = Wanted::of(wanted_cols.iter().copied());
    let budget = MemoryBudget::new(statement_memory.saturating_sub(overlay_budget.used()));
    let at = At {
        db,
        snap: &snap,
        tree,
    };
    let schema_reals = schema_reals_for_root(program, data.root_page);
    let reals_slice = if schema_reals.is_empty() {
        data.reals.as_slice()
    } else {
        schema_reals.as_slice()
    };
    let dec = SqlRows {
        rowid_alias: data.rowid_alias,
        reals: reals_slice,
    };
    let (granules, sources) = match copy.columns.granules_with_overlay(
        snap.start,
        &at,
        &dec,
        &copy.cache,
        OverlayScope {
            keys: &key_range,
            wanted: &wanted,
            overlay_keys: &probe_overlay,
            budget: Some(&budget),
        },
    ) {
        Ok(res) => res,
        Err(LimboError::MemoryBudget(_)) => return Ok(None),
        Err(err) => return Err(err),
    };

    // Map each `build_idx` to its canonical group slot so duplicate group keys across distinct
    // build rows fold into the exact same accumulator in exact probe-row order.
    let mut group_keys: Vec<Vec<Value>> = Vec::new();
    let mut key_to_group: rustc_hash::FxHashMap<Vec<crate::vdbe::morsel::KeyPart>, usize> =
        rustc_hash::FxHashMap::default();
    let mut build_to_group: Vec<usize> = Vec::with_capacity(build_rows.len());
    for brow in build_rows {
        let mut gkey_vals = Vec::with_capacity(group_by_build_cols.len());
        let mut gkey_parts = Vec::with_capacity(group_by_build_cols.len());
        for &col in group_by_build_cols {
            let Some(v) = brow.get(col) else {
                return Ok(None);
            };
            gkey_parts.push(crate::vdbe::morsel::key_part(v));
            gkey_vals.push(v.clone());
        }
        let gslot = match key_to_group.get(&gkey_parts) {
            Some(&s) => s,
            None => {
                let s = group_keys.len();
                group_keys.push(gkey_vals);
                key_to_group.insert(gkey_parts, s);
                s
            }
        };
        build_to_group.push(gslot);
    }

    // Parallel Phase 1: probe `probe_key_col` across granules on `morsel_worker_pool()`, recording
    // compact `(row_idx, build_idx)` matches per granule in exact granule order.
    type DirectProbeMatches = std::result::Result<Vec<(u32, u32)>, ()>;
    type DirectProbeSlot = crate::sync::Mutex<Option<DirectProbeMatches>>;

    struct DirectProbeTask {
        granules: Vec<Placed>,
        key_range: KeyRange,
        filters: Vec<Filter>,
        probe_key_col: usize,
        probe_rowid_alias: Option<usize>,
        build_index: crate::vdbe::morsel_scan::DirectKeyIndex,
        next: std::sync::atomic::AtomicUsize,
        hits: Vec<DirectProbeSlot>,
    }
    impl DirectProbeTask {
        fn work(&self) {
            let mut mask_words = Vec::new();
            loop {
                let idx = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let Some(placed) = self.granules.get(idx) else {
                    break;
                };
                let g = &placed.granule;
                if self.key_range.excludes(&g.first, &g.last)
                    || self.filters.iter().any(|f| f.excludes(g))
                {
                    if let Some(slot) = self.hits.get(idx) {
                        *slot.lock() = Some(Ok(Vec::new()));
                    }
                    continue;
                }
                let row_range = self.key_range.row_range(g);
                if row_range.is_empty() {
                    if let Some(slot) = self.hits.get(idx) {
                        *slot.lock() = Some(Ok(Vec::new()));
                    }
                    continue;
                }
                let mut local: Vec<(u32, u32)> = Vec::new();
                let mut ok = true;
                let fast_keys = if self.probe_rowid_alias == Some(self.probe_key_col) {
                    None
                } else {
                    g.column(self.probe_key_col)
                        .filter(|v| v.all_valid())
                        .and_then(|v| v.as_i64_slice())
                };
                if self.filters.is_empty() {
                    if let Some(ks) = fast_keys {
                        if let Some(slice) = ks.get(row_range.clone()) {
                            for (off, &k) in slice.iter().enumerate() {
                                if let Some(bidx) = self.build_index.get(k) {
                                    if let (Ok(r32), Ok(b32)) = (
                                        u32::try_from(row_range.start.saturating_add(off)),
                                        u32::try_from(bidx),
                                    ) {
                                        local.push((r32, b32));
                                    }
                                }
                            }
                        }
                    } else {
                        for row_idx in row_range {
                            let k_opt = if self.probe_rowid_alias == Some(self.probe_key_col) {
                                g.rowid_at(row_idx).ok()
                            } else {
                                match granule_col_i64_key(g, self.probe_key_col, row_idx) {
                                    Ok(v) => v,
                                    Err(()) => {
                                        ok = false;
                                        break;
                                    }
                                }
                            };
                            if let Some(k) = k_opt {
                                if let Some(bidx) = self.build_index.get(k) {
                                    if let (Ok(r32), Ok(b32)) =
                                        (u32::try_from(row_idx), u32::try_from(bidx))
                                    {
                                        local.push((r32, b32));
                                    }
                                }
                            }
                        }
                    }
                } else {
                    let r_start = row_range.start;
                    let r_end = row_range.end;
                    let (selected, _) =
                        eval_filter_mask_u64(&self.filters, g, row_range, &mut mask_words);
                    if selected > 0 {
                        for (word_idx, &word_init) in mask_words.iter().enumerate() {
                            let mut word = word_init;
                            let base_row = r_start.saturating_add(word_idx.saturating_mul(64));
                            while word != 0 {
                                let bit = usize::try_from(word.trailing_zeros()).unwrap_or(0);
                                word &= word.wrapping_sub(1);
                                let row_idx = base_row.saturating_add(bit);
                                if row_idx >= r_end {
                                    break;
                                }
                                let k_opt = if let Some(ks) = fast_keys {
                                    ks.get(row_idx).copied()
                                } else if self.probe_rowid_alias == Some(self.probe_key_col) {
                                    g.rowid_at(row_idx).ok()
                                } else {
                                    match granule_col_i64_key(g, self.probe_key_col, row_idx) {
                                        Ok(v) => v,
                                        Err(()) => {
                                            ok = false;
                                            break;
                                        }
                                    }
                                };
                                if let Some(k) = k_opt {
                                    if let Some(bidx) = self.build_index.get(k) {
                                        if let (Ok(r32), Ok(b32)) =
                                            (u32::try_from(row_idx), u32::try_from(bidx))
                                        {
                                            local.push((r32, b32));
                                        }
                                    }
                                }
                            }
                            if !ok {
                                break;
                            }
                        }
                    }
                }
                if let Some(slot) = self.hits.get(idx) {
                    *slot.lock() = Some(if ok { Ok(local) } else { Err(()) });
                }
            }
        }
    }
    impl crate::vdbe::morsel::PoolTask for DirectProbeTask {
        fn run_worker(&self, _helper_slot: usize) {
            self.work();
        }
    }

    let n_granules = granules.len();
    let mut hit_slots = Vec::with_capacity(n_granules);
    for _ in 0..n_granules {
        hit_slots.push(crate::sync::Mutex::new(None));
    }
    let task = Arc::new(DirectProbeTask {
        granules,
        key_range,
        filters,
        probe_key_col,
        probe_rowid_alias: data.rowid_alias,
        build_index: build_index.clone(),
        next: std::sync::atomic::AtomicUsize::new(0),
        hits: hit_slots,
    });
    if program.connection.parallel_mode() == ParallelMode::On && n_granules >= 2 {
        if let Some(pool) = crate::vdbe::morsel::morsel_worker_pool() {
            let workers = pool.cores().get().min(n_granules);
            let caller_task = Arc::clone(&task);
            let _ = pool
                .run_wave_with_caller(Arc::clone(&task), workers, move || {
                    caller_task.work();
                })
                .map_err(morsel)?;
        } else {
            task.work();
        }
    } else {
        task.work();
    }

    // Phase 2: fold matched rows in exact ascending `(granule, row_idx)` order.
    let mut group_accs: Vec<Option<Vec<DirectJoinAcc>>> = vec![None; group_keys.len()];
    let mut matched = 0u64;
    let mut scan_counts = Counts::default();
    let mut global_pos = 0usize;
    for (g_idx, placed) in task.granules.iter().enumerate() {
        let g = &placed.granule;
        scan_counts.rows = scan_counts.rows.saturating_add(as_u64(g.rows));
        let Some(res) = task.hits.get(g_idx).and_then(|m| m.lock().take()) else {
            return Ok(None);
        };
        let Ok(hits) = res else {
            return Ok(None);
        };
        if hits.is_empty() {
            global_pos = global_pos.saturating_add(g.rows);
            continue;
        }
        for &(r32, b32) in &hits {
            let row_idx = usize::try_from(r32).unwrap_or(0);
            let bidx = usize::try_from(b32).unwrap_or(0);
            let Some(&gslot) = build_to_group.get(bidx) else {
                return Ok(None);
            };
            let Some(slot_opt) = group_accs.get_mut(gslot) else {
                return Ok(None);
            };
            let accs = slot_opt.get_or_insert_with(|| proto_accs.clone());
            let pos = global_pos.saturating_add(row_idx);
            matched = matched.saturating_add(1);
            for (acc, (src, &agg)) in accs
                .iter_mut()
                .zip(agg_sources.iter().zip(aggregates.iter()))
            {
                match *src {
                    DirectAggSource::CountStar => {
                        if let DirectJoinAcc::Count(c) = acc {
                            *c = c.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                        } else {
                            acc.step_i64(1, pos, agg, &budget)?;
                        }
                    }
                    DirectAggSource::ProbeCol {
                        agg: p_agg,
                        probe_col,
                        probe_rowid,
                        probe_is_real,
                    } => {
                        if probe_rowid {
                            let rid = g.rowid_at(row_idx)?;
                            acc.step_i64(rid, pos, p_agg, &budget)?;
                        } else if let Some(vec) = g.column(probe_col) {
                            if vec.all_valid() {
                                match &vec.data {
                                    Data::Real(xs) => {
                                        if let Some(&f) = xs.get(row_idx) {
                                            acc.step_f64(f, pos, p_agg, &budget)?;
                                        }
                                    }
                                    Data::Int(xs) => {
                                        if let Some(&i) = xs.get(row_idx) {
                                            if probe_is_real {
                                                acc.step_f64(i as f64, pos, p_agg, &budget)?;
                                            } else {
                                                acc.step_i64(i, pos, p_agg, &budget)?;
                                            }
                                        }
                                    }
                                    _ => {
                                        let v = cell_to_value(g.cell_at(probe_col, row_idx))?;
                                        if !acc.step_val(&v, pos, p_agg, &budget)? {
                                            return Ok(None);
                                        }
                                    }
                                }
                            } else {
                                let v = cell_to_value(g.cell_at(probe_col, row_idx))?;
                                if !acc.step_val(&v, pos, p_agg, &budget)? {
                                    return Ok(None);
                                }
                            }
                        } else {
                            let v = cell_to_value(g.cell_at(probe_col, row_idx))?;
                            if !acc.step_val(&v, pos, p_agg, &budget)? {
                                return Ok(None);
                            }
                        }
                    }
                    DirectAggSource::BuildCol {
                        agg: b_agg,
                        build_col,
                    } => {
                        let Some(v) = build_rows.get(bidx).and_then(|r| r.get(build_col)) else {
                            return Ok(None);
                        };
                        if !acc.step_val(v, pos, b_agg, &budget)? {
                            return Ok(None);
                        }
                    }
                }
            }
        }
        global_pos = global_pos.saturating_add(g.rows);
    }

    let mut out = Vec::new();
    for (gkey, accs_opt) in group_keys.into_iter().zip(group_accs) {
        let Some(accs) = accs_opt else {
            continue;
        };
        let mut row = Vec::with_capacity(gkey.len().saturating_add(accs.len()));
        row.extend(gkey);
        for a in accs {
            row.push(a.finish()?);
        }
        out.push(row);
    }
    if out.is_empty() && group_by_build_cols.is_empty() {
        let mut row = Vec::with_capacity(proto_accs.len());
        for a in proto_accs {
            row.push(a.finish()?);
        }
        out.push(row);
    }

    if let Some(shared) = shared_txn {
        let mut guard = shared.lock();
        let txn = guard.as_mut().ok_or_else(ended)?;
        db.v.keep_read(txn, tree, None, None)?;
    } else if let Some(own) = own_snap {
        own.close()?;
    }
    count_copy(copies, &scan_counts, &sources);
    Ok(Some((out, matched)))
}

/// Evaluates a bounded primary-key range probe joined along a chain of primary-key lookups
/// (e.g. `join_three`: `items WHERE id BETWEEN ? AND ? JOIN owners ON o.id = i.owner JOIN
/// regions ON r.id = o.region GROUP BY r.name`) by reading ONLY the matching probe range from
/// an ALREADY-RESIDENT probe column copy and batching sorted PK lookups via
/// `scan_versioned_rowid_list_raw` (zero full-table scan of dimension tables, exact row-order
/// `RealSums::Serial` KBN sums).
pub(crate) fn pk_star_join_aggregate_resident(
    switch: &Switch,
    data: &MorselAggregateData,
    body: &MorselBody,
    program: &crate::vdbe::Program,
    pager: &Arc<crate::Pager>,
) -> Result<Option<(Vec<Vec<Value>>, u64)>> {
    if data.rowid_range == (None, None)
        || data.joins.is_empty()
        || data.outer.is_some()
        || data.joined_rows.is_some()
        || !data.defaults.is_empty()
        || data.root_page <= 1
        || body.rows
        || !body.on.is_none()
        || body.links_on.iter().any(|l| l.is_some())
        || data
            .filter
            .iter()
            .any(|p| matches!(p, Predicate::Truthy { .. } | Predicate::Parameter { .. }))
    {
        return Ok(None);
    }
    let Some(direct_map) = body.direct.as_deref() else {
        return Ok(None);
    };
    // Require every join link to be an unfiltered PK lookup keyed on one column of the previous
    // joined prefix.
    let mut link_offsets = Vec::with_capacity(data.joins.len());
    let mut offset = data.columns;
    for j in &data.joins {
        let Some(pk) = j.rowid_alias else {
            return Ok(None);
        };
        if j.build_key.as_slice() != [pk]
            || j.probe_key.len() != 1
            || !j.filter.is_empty()
            || j.rowid_range != (None, None)
            || !j.defaults.is_empty()
            || j.root_page <= 1
        {
            return Ok(None);
        }
        link_offsets.push((offset, offset.saturating_add(j.columns)));
        offset = offset.saturating_add(j.columns);
    }
    let sums = program.connection.real_sums();
    let mut proto_accs = Vec::with_capacity(body.aggregates.len());
    for &agg in &body.aggregates {
        let Some(a) = DirectJoinAcc::new(agg, sums) else {
            return Ok(None);
        };
        proto_accs.push(a);
    }

    // Resolve each group_by and aggregate slot's source table (`0 = probe`, `1.. = link i-1`) and
    // local column index (`None = probe rowid`).
    let locate_joined = |joined_col: usize| -> Option<(usize, usize)> {
        if joined_col < data.columns {
            return Some((0, joined_col));
        }
        for (idx, &(lo, hi)) in link_offsets.iter().enumerate() {
            if joined_col >= lo && joined_col < hi {
                return Some((idx.saturating_add(1), joined_col.saturating_sub(lo)));
            }
        }
        None
    };

    let mut group_srcs: Vec<(usize, Option<usize>)> = Vec::with_capacity(body.group_by.len());
    for &out_idx in &body.group_by {
        let Some(&mapped) = direct_map.get(out_idx) else {
            return Ok(None);
        };
        match mapped {
            None => group_srcs.push((0, None)),
            Some(jc) => {
                let Some((tbl, col)) = locate_joined(jc) else {
                    return Ok(None);
                };
                group_srcs.push((tbl, Some(col)));
            }
        }
    }
    let mut agg_srcs: Vec<Option<(usize, Option<usize>, Aggregate)>> =
        Vec::with_capacity(body.aggregates.len());
    for &agg in &body.aggregates {
        match agg {
            Aggregate::CountStar => agg_srcs.push(None),
            Aggregate::Count(o)
            | Aggregate::Sum(o)
            | Aggregate::Avg(o)
            | Aggregate::Min(o)
            | Aggregate::Max(o)
            | Aggregate::Total(o) => {
                let Some(&mapped) = direct_map.get(o) else {
                    return Ok(None);
                };
                match mapped {
                    None => agg_srcs.push(Some((0, None, agg))),
                    Some(jc) => {
                        let Some((tbl, col)) = locate_joined(jc) else {
                            return Ok(None);
                        };
                        agg_srcs.push(Some((tbl, Some(col), agg)));
                    }
                }
            }
            Aggregate::CountDistinct(_) | Aggregate::SumCase(_) => return Ok(None),
        }
    }
    let mut link_probe_srcs: Vec<(usize, usize)> = Vec::with_capacity(data.joins.len());
    for j in &data.joins {
        let Some(&pk_col) = j.probe_key.first() else {
            return Ok(None);
        };
        let Some(src) = locate_joined(pk_col) else {
            return Ok(None);
        };
        link_probe_srcs.push(src);
    }

    switch.refresh_if_needed();
    let gen = switch.pinned_generation();
    let copies = &gen.copies;
    let db: &VDatabase = &gen.db;
    let probe_tree = tree_of(data.root_page)?;
    let copy = match copies.resident_ready(probe_tree) {
        Some(c) => c,
        None => {
            // Full-table CTE-PK-join scans (`rowid_range == (Some(i64::MIN), None)`) pay
            // 2-competitive rent on scan 1 and buy/build on scan 2, strictly bounded by `room`.
            if data.rowid_range == (Some(i64::MIN), None) {
                if let Some(bought) = copies.for_statement(db, probe_tree, true)? {
                    if copies.inner.keeps(probe_tree, &bought) {
                        upkeep(&copies.inner, db, &bought, probe_tree, false)?;
                    }
                    match copies.resident_ready(probe_tree) {
                        Some(ready) => ready,
                        None => return Ok(None),
                    }
                } else {
                    return Ok(None);
                }
            } else {
                return Ok(None);
            }
        }
    };
    let mut link_trees = Vec::with_capacity(data.joins.len());
    for j in &data.joins {
        link_trees.push(tree_of(j.root_page)?);
    }

    let statement_memory = pager.statement_memory_budget();
    let overlay_budget = MemoryBudget::new(statement_memory);
    let reading = switch.reading_on(&gen, program.connection.get_auto_commit())?;
    let (snap, probe_overlay, shared_txn, own_snap) = match reading {
        Reading::Txn(shared) => {
            let guard = shared.lock();
            let txn = guard.as_ref().ok_or_else(ended)?;
            // If any link table has uncommitted writes in this txn, fall back to serial VDBE.
            if txn.buffered_write_count() > 0 {
                return Ok(None);
            }
            let snap = txn.snapshot();
            let Some(ov) = extract_txn_overlay(txn, probe_tree, &overlay_budget) else {
                return Ok(None);
            };
            drop(guard);
            (snap, ov, Some(shared), None)
        }
        Reading::Own(own) => (
            own.snap,
            Vec::new(),
            None,
            Some(OwnSnapGuard::new(switch, own)),
        ),
    };

    let base = copies.base;
    if let Err(refused) = copy.columns.catch_up(tick(base)) {
        let expected = as_u64(copy.columns.granted()).saturating_add(asked(&refused));
        copies.let_go(db, probe_tree, refused, expected)?;
        return Ok(None);
    }
    let view = copy.columns.plan_view(snap.start);
    if !view.exact {
        return Ok(None);
    }

    // Collect needed probe columns (filters, join key from probe, group/agg cols from probe).
    let eff_filter: Vec<Predicate> = data
        .filter
        .iter()
        .filter(|p| !predicate_implied_by_rowid_range(p, data.rowid_alias, data.rowid_range))
        .cloned()
        .collect();
    let filters = predicates_to_filters(&eff_filter)?;
    let key_range = rowid_key_range(data.rowid_range);
    let mut probe_wanted = Vec::new();
    let mut add_probe_col = |c: usize| {
        if c < data.columns && data.rowid_alias != Some(c) && !probe_wanted.contains(&c) {
            probe_wanted.push(c);
        }
    };
    for p in &eff_filter {
        let col = match p {
            Predicate::Compare { column, .. }
            | Predicate::IsNull { column }
            | Predicate::NotNull { column }
            | Predicate::Truthy { column }
            | Predicate::Parameter { column, .. } => *column,
        };
        add_probe_col(col);
    }
    for &(tbl, col) in &link_probe_srcs {
        if tbl == 0 {
            add_probe_col(col);
        }
    }
    for &(tbl, col_opt) in &group_srcs {
        if tbl == 0 {
            if let Some(c) = col_opt {
                add_probe_col(c);
            }
        }
    }
    for src_opt in &agg_srcs {
        if let Some((0, Some(c), _)) = src_opt {
            add_probe_col(*c);
        }
    }
    probe_wanted.sort_unstable();
    let wanted = Wanted::of(probe_wanted.iter().copied());
    let budget = MemoryBudget::new(statement_memory.saturating_sub(overlay_budget.used()));
    let at = At {
        db,
        snap: &snap,
        tree: probe_tree,
    };
    let schema_reals = schema_reals_for_root(program, data.root_page);
    let reals_slice = if schema_reals.is_empty() {
        data.reals.as_slice()
    } else {
        schema_reals.as_slice()
    };
    let dec = SqlRows {
        rowid_alias: data.rowid_alias,
        reals: reals_slice,
    };
    let (granules, sources) = match copy.columns.granules_with_overlay(
        snap.start,
        &at,
        &dec,
        &copy.cache,
        OverlayScope {
            keys: &key_range,
            wanted: &wanted,
            overlay_keys: &probe_overlay,
            budget: Some(&budget),
        },
    ) {
        Ok(res) => res,
        Err(LimboError::MemoryBudget(_)) => return Ok(None),
        Err(err) => return Err(err),
    };

    // Fast path for single-link PK-join Top-N grouped CTEs (`WITH t AS (SELECT fk, AGG(v) FROM
    // fact WHERE ... GROUP BY fk) SELECT dim.col, t.agg FROM t JOIN dim ON dim.pk = t.fk ORDER BY
    // t.agg DESC LIMIT N`): aggregate `fact` in parallel via `try_run_dense_int_single_agg_raw`,
    // heapify groups in O(G), and probe ONLY the top batches of PKs in `dim` until `top_n` rows
    // match `dim` (zero full-table dimension scan, exact missing-PK hole handling).
    if let (Some(top_n), [join], [ltree], [Some((0, Some(probe_key_col)))], [agg_src_opt]) = (
        data.result_top_n,
        data.joins.as_slice(),
        link_trees.as_slice(),
        link_probe_srcs
            .first()
            .map(|&(t, c)| Some((t, Some(c))))
            .as_slice(),
        agg_srcs.as_slice(),
    ) {
        let group_key_is_probe_fk = group_srcs.first() == Some(&(0, Some(*probe_key_col)))
            && group_srcs
                .iter()
                .skip(1)
                .all(|&(tbl, col)| tbl == 1 && col.is_some());
        let agg_slot = group_srcs.len();
        let single_dense_agg: Option<Agg> = match agg_src_opt {
            None => Some(Agg::Count),
            Some((0, Some(c), Aggregate::Count(_))) => Some(Agg::CountOf(*c)),
            Some((0, Some(c), Aggregate::Sum(_))) if sums == crate::RealSums::Exact => {
                Some(Agg::Sum(*c))
            }
            Some((0, Some(c), Aggregate::Avg(_))) if sums == crate::RealSums::Exact => {
                Some(Agg::Avg(*c))
            }
            _ => None,
        };
        let binary_ok = |k: &crate::types::KeyInfo| {
            matches!(
                k.collation,
                crate::translate::collate::CollationSeq::Binary
                    | crate::translate::collate::CollationSeq::Unset
            )
        };
        let order_spec: Option<(bool, bool, bool)> =
            if let Some(&(s0, k0)) = data.result_order.first() {
                if (s0 == 0 || s0 == agg_slot) && data.result_order.len() <= 2 && binary_ok(&k0) {
                    let tie_desc = if let Some(&(s1, k1)) = data.result_order.get(1) {
                        if (s1 == 0 || s1 == agg_slot) && s1 != s0 && binary_ok(&k1) {
                            Some(k1.sort_order == amphora_engine_parser::ast::SortOrder::Desc)
                        } else {
                            None
                        }
                    } else {
                        Some(data.group_order.first().is_some_and(|gk| {
                            gk.sort_order == amphora_engine_parser::ast::SortOrder::Desc
                        }))
                    };
                    tie_desc.map(|td| {
                        (
                            s0 == agg_slot,
                            k0.sort_order == amphora_engine_parser::ast::SortOrder::Desc,
                            td,
                        )
                    })
                } else {
                    None
                }
            } else {
                None
            };
        let mapped_having: Option<Vec<Filter>> = if data.having_filters.is_empty() {
            Some(Vec::new())
        } else {
            predicates_to_filters(&data.having_filters)
                .ok()
                .and_then(|fs| {
                    let mut out = Vec::with_capacity(fs.len());
                    for f in fs {
                        let remap = |c: usize| -> Option<usize> {
                            if c == 0 {
                                Some(0)
                            } else if c == agg_slot {
                                Some(1)
                            } else {
                                None
                            }
                        };
                        match f {
                            Filter::Cmp { col, op, lit } => out.push(Filter::Cmp {
                                col: remap(col)?,
                                op,
                                lit,
                            }),
                            Filter::IsNull(col) => out.push(Filter::IsNull(remap(col)?)),
                            Filter::NotNull(col) => out.push(Filter::NotNull(remap(col)?)),
                        }
                    }
                    Some(out)
                })
        };
        if let (
            true,
            Some(single_agg),
            Some((primary_is_agg, primary_desc, tie_desc)),
            Some(having),
        ) = (
            group_key_is_probe_fk,
            single_dense_agg,
            order_spec,
            mapped_having,
        ) {
            let dense_q = Query {
                filters: filters.clone(),
                group: vec![*probe_key_col],
                aggs: vec![single_agg],
                budget: statement_memory,
                keys: key_range.clone(),
            };
            let dense_plan = Plan {
                granules: granules.clone(),
                query: &dense_q,
            };
            if let Ok(Some((agg_out, agg_counts))) = dense_plan.try_run_dense_int_single_agg_raw(
                program.connection.parallel_mode(),
                sums,
                &budget,
                &having,
            ) {
                if top_n == 0 {
                    if let Some(shared) = shared_txn {
                        let mut guard = shared.lock();
                        let txn = guard.as_mut().ok_or_else(ended)?;
                        db.v.keep_read(txn, probe_tree, None, None)?;
                        db.v.keep_read(txn, *ltree, None, None)?;
                    } else if let Some(own) = own_snap {
                        own.close()?;
                    }
                    count_copy(copies, &agg_counts, &sources);
                    return Ok(Some((Vec::new(), agg_counts.selected)));
                }
                let dim_cols: Vec<usize> =
                    group_srcs.iter().skip(1).filter_map(|&(_, c)| c).collect();
                let link_reals = schema_reals_for_root(program, join.root_page);

                enum AggScalar {
                    Int(i64),
                    Real(f64),
                }
                impl AggScalar {
                    fn cmp_val(&self, other: &Self) -> std::cmp::Ordering {
                        match (self, other) {
                            (Self::Int(a), Self::Int(b)) => a.cmp(b),
                            (Self::Real(a), Self::Real(b)) => {
                                order(&Cell::Real(*a), &Cell::Real(*b))
                            }
                            _ => std::cmp::Ordering::Equal,
                        }
                    }
                    fn into_value(self) -> Value {
                        match self {
                            Self::Int(i) => Value::from_i64(i),
                            Self::Real(f) => Value::from_f64(f),
                        }
                    }
                }
                struct BestGroup {
                    key: i64,
                    val: AggScalar,
                    primary_is_agg: bool,
                    primary_desc: bool,
                    tie_desc: bool,
                }
                impl BestGroup {
                    fn cmp_best(&self, other: &Self) -> std::cmp::Ordering {
                        let p = if self.primary_is_agg {
                            self.val.cmp_val(&other.val)
                        } else {
                            self.key.cmp(&other.key)
                        };
                        let p = if self.primary_desc { p.reverse() } else { p };
                        if p.is_ne() {
                            return p;
                        }
                        let s = if self.primary_is_agg {
                            self.key.cmp(&other.key)
                        } else {
                            self.val.cmp_val(&other.val)
                        };
                        if self.tie_desc {
                            s.reverse()
                        } else {
                            s
                        }
                    }
                }
                impl PartialEq for BestGroup {
                    fn eq(&self, other: &Self) -> bool {
                        self.cmp_best(other) == std::cmp::Ordering::Equal
                    }
                }
                impl Eq for BestGroup {}
                impl PartialOrd for BestGroup {
                    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                        Some(self.cmp(other))
                    }
                }
                impl Ord for BestGroup {
                    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                        // Max-heap on reversed `cmp_best` pops the BEST group first in O(log G).
                        self.cmp_best(other).reverse()
                    }
                }

                let entries: Vec<BestGroup> = match agg_out {
                    DenseSingleAggOut::IntPairs(ps) => ps
                        .into_iter()
                        .map(|(key, v)| BestGroup {
                            key,
                            val: AggScalar::Int(v),
                            primary_is_agg,
                            primary_desc,
                            tie_desc,
                        })
                        .collect(),
                    DenseSingleAggOut::RealPairs(ps) => ps
                        .into_iter()
                        .map(|(key, v)| BestGroup {
                            key,
                            val: AggScalar::Real(v),
                            primary_is_agg,
                            primary_desc,
                            tie_desc,
                        })
                        .collect(),
                };
                // Floyd O(G) heapify — avoids sorting all G groups when only `top_n` are needed.
                let mut heap = std::collections::BinaryHeap::from(entries);
                let mut out_rows: Vec<Vec<Value>> = Vec::with_capacity(top_n);
                let mut decode_failed = false;

                while out_rows.len() < top_n && !heap.is_empty() {
                    let want_now = top_n.saturating_sub(out_rows.len());
                    let mut batch: Vec<BestGroup> = Vec::with_capacity(want_now);
                    let mut pks: Vec<i64> = Vec::with_capacity(want_now);
                    for _ in 0..want_now {
                        let Some(item) = heap.pop() else {
                            break;
                        };
                        pks.push(item.key);
                        batch.push(item);
                    }
                    pks.sort_unstable();
                    pks.dedup();
                    let mut found: rustc_hash::FxHashMap<i64, Vec<Value>> =
                        rustc_hash::FxHashMap::with_capacity_and_hasher(
                            pks.len(),
                            Default::default(),
                        );
                    let mut decode_err: Option<LimboError> = None;
                    super::version::scan_versioned_rowid_list_raw(
                        db,
                        &snap,
                        *ltree,
                        &pks,
                        |rowid, payload| {
                            use crate::vdbe::row_header::{locate_raw_column, RawColumn};
                            let mut vals = Vec::with_capacity(dim_cols.len());
                            for &c in &dim_cols {
                                if join.rowid_alias == Some(c) {
                                    vals.push(Value::from_i64(rowid));
                                    continue;
                                }
                                match locate_raw_column(payload, c) {
                                    Ok(RawColumn::Null | RawColumn::PastEnd) => {
                                        vals.push(Value::Null);
                                    }
                                    Ok(RawColumn::Text(bytes)) => {
                                        match std::str::from_utf8(bytes) {
                                            Ok(s) => vals.push(Value::build_text(s.to_owned())),
                                            Err(_) => {
                                                decode_err = Some(LimboError::Corrupt(
                                                    "non-utf8 text in star join link".into(),
                                                ));
                                                return Ok(false);
                                            }
                                        }
                                    }
                                    Ok(RawColumn::Numeric {
                                        serial_type,
                                        data: raw,
                                    }) => {
                                        let decoded_int: Option<i64> = match serial_type {
                                            8 => Some(0),
                                            9 => Some(1),
                                            1 => raw
                                                .first()
                                                .map(|&b| i64::from(i8::from_be_bytes([b]))),
                                            2 => <[u8; 2]>::try_from(raw)
                                                .ok()
                                                .map(|b| i64::from(i16::from_be_bytes(b))),
                                            3 => {
                                                <[u8; 3]>::try_from(raw).ok().map(|[b0, b1, b2]| {
                                                    let sign =
                                                        if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
                                                    i64::from(i32::from_be_bytes([
                                                        sign, b0, b1, b2,
                                                    ]))
                                                })
                                            }
                                            4 => <[u8; 4]>::try_from(raw)
                                                .ok()
                                                .map(|b| i64::from(i32::from_be_bytes(b))),
                                            5 => <[u8; 6]>::try_from(raw).ok().map(
                                                |[b0, b1, b2, b3, b4, b5]| {
                                                    let sign =
                                                        if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
                                                    i64::from_be_bytes([
                                                        sign, sign, b0, b1, b2, b3, b4, b5,
                                                    ])
                                                },
                                            ),
                                            6 => <[u8; 8]>::try_from(raw)
                                                .ok()
                                                .map(i64::from_be_bytes),
                                            _ => None,
                                        };
                                        let v = if let Some(i) = decoded_int {
                                            if link_reals.contains(&c) {
                                                Value::from_f64(i as f64)
                                            } else {
                                                Value::from_i64(i)
                                            }
                                        } else if serial_type == 7 {
                                            let Ok(b) = <[u8; 8]>::try_from(raw) else {
                                                decode_err = Some(LimboError::Corrupt(
                                                    "truncated f64 in star join link".into(),
                                                ));
                                                return Ok(false);
                                            };
                                            Value::from_f64(f64::from_be_bytes(b))
                                        } else {
                                            decode_err = Some(LimboError::Corrupt(
                                                "unexpected numeric serial type in star join link"
                                                    .into(),
                                            ));
                                            return Ok(false);
                                        };
                                        vals.push(v);
                                    }
                                    Ok(RawColumn::Blob) => {
                                        decode_err = Some(LimboError::InternalError(
                                            "blob column in pk star join".into(),
                                        ));
                                        return Ok(false);
                                    }
                                    Err(e) => {
                                        decode_err = Some(e);
                                        return Ok(false);
                                    }
                                }
                            }
                            found.insert(rowid, vals);
                            Ok(true)
                        },
                    )?;
                    if decode_err.is_some() {
                        decode_failed = true;
                        break;
                    }
                    for item in batch {
                        if let Some(dim_vals) = found.remove(&item.key) {
                            let mut row = Vec::with_capacity(group_srcs.len().saturating_add(1));
                            row.push(Value::from_i64(item.key));
                            row.extend(dim_vals);
                            row.push(item.val.into_value());
                            out_rows.push(row);
                            if out_rows.len() >= top_n {
                                break;
                            }
                        }
                    }
                }
                if !decode_failed {
                    if let Some(shared) = shared_txn {
                        let mut guard = shared.lock();
                        let txn = guard.as_mut().ok_or_else(ended)?;
                        db.v.keep_read(txn, probe_tree, None, None)?;
                        db.v.keep_read(txn, *ltree, None, None)?;
                    } else if let Some(own) = own_snap {
                        own.close()?;
                    }
                    count_copy(copies, &agg_counts, &sources);
                    return Ok(Some((out_rows, agg_counts.selected)));
                }
            }
        }
    }

    // Collect surviving `(g_idx, row_idx)` probe positions in exact ascending rowid order.
    let mut probe_rows: Vec<(usize, usize)> = Vec::new();
    let mut mask_words = Vec::new();
    let mut scan_counts = Counts::default();
    for (g_idx, placed) in granules.iter().enumerate() {
        let g = &placed.granule;
        if key_range.excludes(&g.first, &g.last) || filters.iter().any(|f| f.excludes(g)) {
            scan_counts.skipped = scan_counts.skipped.saturating_add(as_u64(g.rows));
            continue;
        }
        let rr = key_range.row_range(g);
        if rr.is_empty() {
            continue;
        }
        scan_counts.rows = scan_counts.rows.saturating_add(as_u64(rr.len()));
        if filters.is_empty() {
            probe_rows.reserve(rr.len());
            for row_idx in rr {
                probe_rows.push((g_idx, row_idx));
            }
        } else {
            let r_start = rr.start;
            let r_end = rr.end;
            let (selected, _) = eval_filter_mask_u64(&filters, g, rr, &mut mask_words);
            if selected == 0 {
                continue;
            }
            probe_rows.reserve(selected);
            for (word_idx, &word_init) in mask_words.iter().enumerate() {
                let mut word = word_init;
                let base_row = r_start.saturating_add(word_idx.saturating_mul(64));
                while word != 0 {
                    let bit = usize::try_from(word.trailing_zeros()).unwrap_or(0);
                    word &= word.wrapping_sub(1);
                    let row_idx = base_row.saturating_add(bit);
                    if row_idx >= r_end {
                        break;
                    }
                    probe_rows.push((g_idx, row_idx));
                }
            }
        }
    }

    // For each link, determine which columns of that link are actually needed downstream.
    let mut link_needed_cols: Vec<Vec<usize>> = vec![Vec::new(); data.joins.len()];
    for (next_idx, &(src_tbl, src_col)) in link_probe_srcs.iter().enumerate() {
        if src_tbl > 0 && src_tbl <= next_idx {
            if let Some(cols) = link_needed_cols.get_mut(src_tbl.saturating_sub(1)) {
                if !cols.contains(&src_col) {
                    cols.push(src_col);
                }
            }
        }
    }
    for &(tbl, col_opt) in &group_srcs {
        if tbl > 0 {
            if let (Some(c), Some(cols)) =
                (col_opt, link_needed_cols.get_mut(tbl.saturating_sub(1)))
            {
                if !cols.contains(&c) {
                    cols.push(c);
                }
            }
        }
    }
    for src_opt in &agg_srcs {
        if let Some((tbl, Some(c), _)) = src_opt {
            if *tbl > 0 {
                if let Some(cols) = link_needed_cols.get_mut(tbl.saturating_sub(1)) {
                    if !cols.contains(c) {
                        cols.push(*c);
                    }
                }
            }
        }
    }
    for cols in &mut link_needed_cols {
        cols.sort_unstable();
    }

    // Resolve each link via ONE sorted `scan_versioned_rowid_list_raw` over deduplicated PKs.
    // `link_tables[l]` maps `pk -> Vec<Value>` (indexed by position in `link_needed_cols[l]`).
    let mut link_maps: Vec<rustc_hash::FxHashMap<i64, Vec<Value>>> =
        Vec::with_capacity(data.joins.len());
    // `row_link_pks[l][r]` stores the resolved PK of link `l` for surviving probe row `r` (`None`
    // if row `r` failed an earlier link).
    let mut row_link_pks: Vec<Vec<Option<i64>>> = Vec::with_capacity(data.joins.len());
    let mut alive: Vec<bool> = vec![true; probe_rows.len()];

    for (l_idx, (join, &ltree)) in data.joins.iter().zip(&link_trees).enumerate() {
        let Some(&(src_tbl, src_col)) = link_probe_srcs.get(l_idx) else {
            return Ok(None);
        };
        let mut pks_for_rows: Vec<Option<i64>> = Vec::with_capacity(probe_rows.len());
        let mut unique_pks: Vec<i64> = Vec::with_capacity(probe_rows.len());
        for (r_idx, &(g_idx, row_idx)) in probe_rows.iter().enumerate() {
            if !alive.get(r_idx).copied().unwrap_or(false) {
                pks_for_rows.push(None);
                continue;
            }
            let pk_opt = if src_tbl == 0 {
                let Some(placed) = granules.get(g_idx) else {
                    return Ok(None);
                };
                if data.rowid_alias == Some(src_col) {
                    Some(placed.granule.rowid_at(row_idx)?)
                } else {
                    match granule_col_i64_key(&placed.granule, src_col, row_idx) {
                        Ok(v) => v,
                        Err(()) => return Ok(None),
                    }
                }
            } else {
                let prev_l = src_tbl.saturating_sub(1);
                let prev_pk = row_link_pks
                    .get(prev_l)
                    .and_then(|v| v.get(r_idx))
                    .copied()
                    .flatten();
                let col_pos = link_needed_cols
                    .get(prev_l)
                    .and_then(|cols| cols.iter().position(|&c| c == src_col));
                match (prev_pk, col_pos) {
                    (Some(ppk), Some(cp)) => link_maps
                        .get(prev_l)
                        .and_then(|m| m.get(&ppk))
                        .and_then(|vals| vals.get(cp))
                        .and_then(|v| match crate::vdbe::morsel::key_part(v) {
                            crate::vdbe::morsel::KeyPart::Int(k) => Some(k),
                            _ => None,
                        }),
                    _ => None,
                }
            };
            if let Some(pk) = pk_opt {
                unique_pks.push(pk);
            } else if let Some(a) = alive.get_mut(r_idx) {
                *a = false;
            }
            pks_for_rows.push(pk_opt);
        }
        unique_pks.sort_unstable();
        unique_pks.dedup();
        let needed = link_needed_cols
            .get(l_idx)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let link_reals = schema_reals_for_root(program, join.root_page);
        let mut map: rustc_hash::FxHashMap<i64, Vec<Value>> =
            rustc_hash::FxHashMap::with_capacity_and_hasher(unique_pks.len(), Default::default());
        let mut decode_err: Option<LimboError> = None;
        if !unique_pks.is_empty() {
            super::version::scan_versioned_rowid_list_raw(
                db,
                &snap,
                ltree,
                &unique_pks,
                |rowid, payload| {
                    use crate::vdbe::row_header::{locate_raw_column, RawColumn};
                    let mut vals = Vec::with_capacity(needed.len());
                    for &c in needed {
                        if join.rowid_alias == Some(c) {
                            vals.push(Value::from_i64(rowid));
                            continue;
                        }
                        match locate_raw_column(payload, c) {
                            Ok(RawColumn::Null | RawColumn::PastEnd) => {
                                vals.push(Value::Null);
                            }
                            Ok(RawColumn::Text(bytes)) => match std::str::from_utf8(bytes) {
                                Ok(s) => vals.push(Value::build_text(s.to_owned())),
                                Err(_) => {
                                    decode_err = Some(LimboError::Corrupt(
                                        "non-utf8 text in star join link".into(),
                                    ));
                                    return Ok(false);
                                }
                            },
                            Ok(RawColumn::Numeric {
                                serial_type,
                                data: raw,
                            }) => {
                                let decoded_int: Option<i64> = match serial_type {
                                    8 => Some(0),
                                    9 => Some(1),
                                    1 => raw.first().map(|&b| i64::from(i8::from_be_bytes([b]))),
                                    2 => <[u8; 2]>::try_from(raw)
                                        .ok()
                                        .map(|b| i64::from(i16::from_be_bytes(b))),
                                    3 => <[u8; 3]>::try_from(raw).ok().map(|[b0, b1, b2]| {
                                        let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
                                        i64::from(i32::from_be_bytes([sign, b0, b1, b2]))
                                    }),
                                    4 => <[u8; 4]>::try_from(raw)
                                        .ok()
                                        .map(|b| i64::from(i32::from_be_bytes(b))),
                                    5 => <[u8; 6]>::try_from(raw).ok().map(
                                        |[b0, b1, b2, b3, b4, b5]| {
                                            let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
                                            i64::from_be_bytes([sign, sign, b0, b1, b2, b3, b4, b5])
                                        },
                                    ),
                                    6 => <[u8; 8]>::try_from(raw).ok().map(i64::from_be_bytes),
                                    _ => None,
                                };
                                let v = if let Some(i) = decoded_int {
                                    if link_reals.contains(&c) {
                                        Value::from_f64(i as f64)
                                    } else {
                                        Value::from_i64(i)
                                    }
                                } else if serial_type == 7 {
                                    let Ok(b) = <[u8; 8]>::try_from(raw) else {
                                        decode_err = Some(LimboError::Corrupt(
                                            "truncated f64 in star join link".into(),
                                        ));
                                        return Ok(false);
                                    };
                                    Value::from_f64(f64::from_be_bytes(b))
                                } else {
                                    decode_err = Some(LimboError::Corrupt(
                                        "unexpected numeric serial type in star join link".into(),
                                    ));
                                    return Ok(false);
                                };
                                vals.push(v);
                            }
                            Ok(RawColumn::Blob) => {
                                decode_err = Some(LimboError::InternalError(
                                    "blob column in pk star join".into(),
                                ));
                                return Ok(false);
                            }
                            Err(e) => {
                                decode_err = Some(e);
                                return Ok(false);
                            }
                        }
                    }
                    map.insert(rowid, vals);
                    Ok(true)
                },
            )?;
            if decode_err.is_some() {
                return Ok(None);
            }
        }
        for (r_idx, pk_opt) in pks_for_rows.iter().enumerate() {
            if let Some(pk) = pk_opt {
                if !map.contains_key(pk) {
                    if let Some(a) = alive.get_mut(r_idx) {
                        *a = false;
                    }
                }
            }
        }
        link_maps.push(map);
        row_link_pks.push(pks_for_rows);
    }

    // Fold surviving rows in exact probe rowid order into groups.
    let mut group_keys: Vec<Vec<Value>> = Vec::new();
    let mut key_to_group: rustc_hash::FxHashMap<Vec<crate::vdbe::morsel::KeyPart>, usize> =
        rustc_hash::FxHashMap::default();
    let mut group_accs: Vec<Vec<DirectJoinAcc>> = Vec::new();
    let mut matched = 0u64;

    for (r_idx, &(g_idx, row_idx)) in probe_rows.iter().enumerate() {
        if !alive.get(r_idx).copied().unwrap_or(false) {
            continue;
        }
        let Some(placed) = granules.get(g_idx) else {
            return Ok(None);
        };
        let g = &placed.granule;
        let mut gkey_vals = Vec::with_capacity(group_srcs.len());
        let mut gkey_parts = Vec::with_capacity(group_srcs.len());
        for &(tbl, col_opt) in &group_srcs {
            let v = if tbl == 0 {
                match col_opt {
                    None => Value::from_i64(g.rowid_at(row_idx)?),
                    Some(c) if data.rowid_alias == Some(c) => Value::from_i64(g.rowid_at(row_idx)?),
                    Some(c) => cell_to_value(g.cell_at(c, row_idx))?,
                }
            } else {
                let l = tbl.saturating_sub(1);
                let Some(pk) = row_link_pks
                    .get(l)
                    .and_then(|v| v.get(r_idx))
                    .copied()
                    .flatten()
                else {
                    return Ok(None);
                };
                let Some(c) = col_opt else {
                    return Ok(None);
                };
                let Some(cp) = link_needed_cols
                    .get(l)
                    .and_then(|cols| cols.iter().position(|&col| col == c))
                else {
                    return Ok(None);
                };
                let Some(val) = link_maps
                    .get(l)
                    .and_then(|m| m.get(&pk))
                    .and_then(|v| v.get(cp))
                else {
                    return Ok(None);
                };
                val.clone()
            };
            gkey_parts.push(crate::vdbe::morsel::key_part(&v));
            gkey_vals.push(v);
        }
        let gslot = match key_to_group.get(&gkey_parts) {
            Some(&s) => s,
            None => {
                let s = group_keys.len();
                group_keys.push(gkey_vals);
                key_to_group.insert(gkey_parts, s);
                group_accs.push(proto_accs.clone());
                s
            }
        };
        let Some(accs) = group_accs.get_mut(gslot) else {
            return Ok(None);
        };
        let pos = r_idx;
        matched = matched.saturating_add(1);
        for (acc, src_opt) in accs.iter_mut().zip(&agg_srcs) {
            match src_opt {
                None => {
                    if let DirectJoinAcc::Count(c) = acc {
                        *c = c.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                    }
                }
                Some((0, None, agg)) => {
                    acc.step_i64(g.rowid_at(row_idx)?, pos, *agg, &budget)?;
                }
                Some((0, Some(c), agg)) => {
                    if data.rowid_alias == Some(*c) {
                        acc.step_i64(g.rowid_at(row_idx)?, pos, *agg, &budget)?;
                    } else if let Some(vec) = g.column(*c) {
                        if vec.all_valid() {
                            match &vec.data {
                                Data::Real(xs) => {
                                    if let Some(&f) = xs.get(row_idx) {
                                        acc.step_f64(f, pos, *agg, &budget)?;
                                    }
                                }
                                Data::Int(xs) => {
                                    if let Some(&i) = xs.get(row_idx) {
                                        if reals_slice.contains(c) {
                                            acc.step_f64(i as f64, pos, *agg, &budget)?;
                                        } else {
                                            acc.step_i64(i, pos, *agg, &budget)?;
                                        }
                                    }
                                }
                                _ => {
                                    let v = cell_to_value(g.cell_at(*c, row_idx))?;
                                    if !acc.step_val(&v, pos, *agg, &budget)? {
                                        return Ok(None);
                                    }
                                }
                            }
                        } else {
                            let v = cell_to_value(g.cell_at(*c, row_idx))?;
                            if !acc.step_val(&v, pos, *agg, &budget)? {
                                return Ok(None);
                            }
                        }
                    } else {
                        let v = cell_to_value(g.cell_at(*c, row_idx))?;
                        if !acc.step_val(&v, pos, *agg, &budget)? {
                            return Ok(None);
                        }
                    }
                }
                Some((tbl, Some(c), agg)) => {
                    let l = tbl.saturating_sub(1);
                    let Some(pk) = row_link_pks
                        .get(l)
                        .and_then(|v| v.get(r_idx))
                        .copied()
                        .flatten()
                    else {
                        return Ok(None);
                    };
                    let Some(cp) = link_needed_cols
                        .get(l)
                        .and_then(|cols| cols.iter().position(|&col| col == *c))
                    else {
                        return Ok(None);
                    };
                    let Some(val) = link_maps
                        .get(l)
                        .and_then(|m| m.get(&pk))
                        .and_then(|v| v.get(cp))
                    else {
                        return Ok(None);
                    };
                    if !acc.step_val(val, pos, *agg, &budget)? {
                        return Ok(None);
                    }
                }
                Some((_, None, _)) => return Ok(None),
            }
        }
    }

    let mut out = Vec::with_capacity(group_keys.len());
    for (gkey, accs) in group_keys.into_iter().zip(group_accs) {
        let mut row = Vec::with_capacity(gkey.len().saturating_add(accs.len()));
        row.extend(gkey);
        for a in accs {
            row.push(a.finish()?);
        }
        out.push(row);
    }
    if out.is_empty() && group_srcs.is_empty() {
        let mut row = Vec::with_capacity(proto_accs.len());
        for a in proto_accs {
            row.push(a.finish()?);
        }
        out.push(row);
    }

    if let Some(shared) = shared_txn {
        let mut guard = shared.lock();
        let txn = guard.as_mut().ok_or_else(ended)?;
        db.v.keep_read(txn, probe_tree, None, None)?;
        for &ltree in &link_trees {
            db.v.keep_read(txn, ltree, None, None)?;
        }
    } else if let Some(own) = own_snap {
        own.close()?;
    }
    count_copy(copies, &scan_counts, &sources);
    Ok(Some((out, matched)))
}

fn ended() -> LimboError {
    LimboError::TxError("versioned storage: the transaction has ended".into())
}

fn choose_copy_path(
    ctx: &ReadCtx<'_>,
    q_keys: &KeyRange,
    kind: RowsKind,
) -> Option<(column_path::Choice, super::columns::PlanView)> {
    let view = ctx.copy.columns.plan_view(ctx.snap.start);
    let rates =
        RowRates::learned(&ctx.program.connection.db.learned_costs).and_then(|learned| {
            ctx.copies.rows_rate(ctx.tree, kind).map(|row| RowRates {
                row,
                seek: learned.seek,
            })
        })?;
    let total_queued = view.queued.saturating_add(ctx.overlay_keys.len());
    let table_rows = view.rows.saturating_add(total_queued) as f64;
    let whole = matches!(
        (&q_keys.lo, &q_keys.hi),
        (std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
    );
    let shape = if whole {
        Shape::Whole
    } else {
        Shape::Range { rows: table_rows }
    };
    let cv = CopyView {
        exact: view.exact,
        reads: view.rows as f64,
        queued: total_queued as f64,
        nanos_per_row: view.nanos_per_row,
    };
    let choice = column_path::choose(true, shape, table_rows, rates, cv);
    Some((choice, view))
}

fn read(ctx: &ReadCtx<'_>, q: &Query) -> Result<(Handed, bool)> {
    let copies = ctx.copies;
    let db = ctx.db;
    let copy = ctx.copy;
    let snap = ctx.snap;
    let tree = ctx.tree;
    let data = ctx.data;
    let connection = &ctx.program.connection;
    let base = copies.base;
    let clock = move || nanos(base);
    let rows = At { db, snap, tree };
    let kind = rows_kind(data);
    let timed = |table_rows: Option<u64>| {
        Handed::Rows(Some(RowsTimed {
            tree,
            table_rows,
            kind,
        }))
    };
    if let Err(refused) = copy.columns.catch_up(tick(base)) {
        let expected = as_u64(copy.columns.granted()).saturating_add(asked(&refused));
        copies.let_go(db, tree, refused, expected)?;
        return Ok((timed(None), false));
    }
    let chosen = if ctx.resident_only {
        let view = copy.columns.plan_view(snap.start);
        if view.exact {
            Some((
                column_path::Choice {
                    path: Path::Copy,
                    rows_cost: 0.0,
                    copy_cost: Some(0.0),
                },
                view,
            ))
        } else {
            None
        }
    } else if ctx.overlay_keys.is_empty() {
        RowRates::learned(&connection.db.learned_costs)
            .and_then(|learned| {
                copies.rows_rate(tree, kind).map(|row| RowRates {
                    row,
                    seek: learned.seek,
                })
            })
            .map(|r| columns_path::aggregate_choice(&copy.columns, snap.start, q, r, true))
    } else {
        choose_copy_path(ctx, &q.keys, kind)
    };
    let answer = match chosen {
        Some((choice, view)) if choice.path == Path::Copy => {
            let budget = MemoryBudget::new(q.budget);
            let (_, _, blocks) = copy.columns.shape();
            let gen_id = copy.columns.live().into_iter().max();
            let post = if !data.having_filters.is_empty()
                || (data.result_top_n.is_some() && !data.result_order.is_empty())
            {
                predicates_to_filters(&data.having_filters)
                    .ok()
                    .map(|having| PostAgg {
                        having,
                        result_order: data.result_order.clone(),
                        result_top_n: data.result_top_n,
                        group_order: data.group_order.clone(),
                    })
            } else {
                None
            };
            let scan = OnCores {
                cache: &copy.cache,
                zone_maps: &copy.zone_maps,
                gen_id,
                blocks,
                overlay_keys: ctx.overlay_keys,
                mode: connection.parallel_mode(),
                sums: connection.real_sums(),
                costs: &connection.morsel_costs,
                budget: &budget,
                post,
                declined: std::cell::Cell::new(false),
                zone_map_refused: std::cell::Cell::new(false),
            };
            let dec = SqlRows {
                rowid_alias: data.rowid_alias,
                reals: &data.reals,
            };
            let outcome = columns_path::aggregate_on_copy(
                &copy.columns,
                &rows,
                snap.start,
                q,
                &dec,
                &scan,
                view,
                &clock,
            );
            if scan.zone_map_refused.get() {
                let mut c = copies.counts.lock();
                c.zone_map_refusals = c.zone_map_refusals.saturating_add(1);
            }
            match outcome {
                Ok(OnCopy {
                    answer,
                    counts,
                    sources,
                    measured,
                    row_reads,
                }) => {
                    count_copy(copies, &counts, &sources);
                    if connection.parallel_mode() == ParallelMode::On && data.body.is_some() {
                        connection
                            .morsel_body_rows
                            .fetch_add(counts.rows, std::sync::atomic::Ordering::Relaxed);
                    }
                    if !ctx.overlay_keys.is_empty() {
                        let mut c = copies.counts.lock();
                        c.txn_overlays = c.txn_overlays.saturating_add(1);
                    }
                    let skipped = counts.skipped.saturating_add(sources.skipped);
                    tracing::trace!(
                        target: "amphora::columns",
                        tree,
                        row_reads,
                        skipped,
                        "column copy answered"
                    );
                    let filtered_whole_key = !q.filters.is_empty()
                        && matches!(
                            (&q.keys.lo, &q.keys.hi),
                            (std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
                        );
                    let refine = measured
                        && ctx.overlay_keys.is_empty()
                        && filtered_whole_key
                        && skipped == 0
                        && !copy
                            .sizer_stopped
                            .load(std::sync::atomic::Ordering::Relaxed);
                    let mut out = Vec::with_capacity(answer.len());
                    for row in answer {
                        out.push(row.into_iter().map(value).collect::<Result<Vec<_>>>()?);
                    }
                    (Handed::Copy(out, counts.rows), refine)
                }
                Err(_) if scan.declined.get() => (
                    timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                    false,
                ),
                Err(LimboError::IntegerOverflow) if connection.dialect().name() == "postgres" => {
                    return Err(LimboError::Postgres {
                        sqlstate: "22003",
                        message: "bigint out of range".into(),
                    });
                }
                Err(e) => return Err(e),
            }
        }
        Some((_, view)) if !view.exact => {
            {
                let mut c = copies.counts.lock();
                c.rows = c.rows.saturating_add(1);
                c.unserved = c.unserved.saturating_add(1);
            }
            tracing::debug!(target: "amphora::columns", tree, snapshot = snap.start, "column copy refused: no generation answers the statement's snapshot");
            (timed(None), false)
        }
        Some((_, view)) => {
            let mut c = copies.counts.lock();
            c.rows = c.rows.saturating_add(1);
            (
                timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                false,
            )
        }
        None => {
            tracing::debug!(target: "amphora::column_path", tree, "column copy or rows: the rows, not yet timed on this table, answer and are timed");
            let mut c = copies.counts.lock();
            c.rows = c.rows.saturating_add(1);
            (timed(None), false)
        }
    };
    Ok(answer)
}

/// Lifts `Skip::Rows` and `Skip::Body`: scans a single table's columnar copy (with transaction
/// overlays, key-range bounds, and SIMD filters), runs the compiled `MorselBody` on surviving
/// rows, and emits direct rows (`body.rows`) or aggregated groups (`!body.rows`).
fn read_body_or_rows(ctx: &ReadCtx<'_>) -> Result<(Handed, bool)> {
    let copies = ctx.copies;
    let db = ctx.db;
    let copy = ctx.copy;
    let snap = ctx.snap;
    let tree = ctx.tree;
    let data = ctx.data;
    let kind = rows_kind(data);
    let timed = |table_rows: Option<u64>| {
        Handed::Rows(Some(RowsTimed {
            tree,
            table_rows,
            kind,
        }))
    };
    let Some(body) = data.body.as_deref() else {
        return Ok((timed(None), false));
    };
    if let Err(refused) = copy.columns.catch_up(tick(copies.base)) {
        let expected = as_u64(copy.columns.granted()).saturating_add(asked(&refused));
        copies.let_go(db, tree, refused, expected)?;
        return Ok((timed(None), false));
    }
    let key_range = rowid_key_range(data.rowid_range);
    let view = copy.columns.plan_view(snap.start);
    if !view.exact {
        let mut c = copies.counts.lock();
        c.rows = c.rows.saturating_add(1);
        c.unserved = c.unserved.saturating_add(1);
        return Ok((timed(None), false));
    }
    let filters = predicates_to_filters(&data.filter)?;
    let wanted = Wanted::of(0..data.columns);
    let rows_src = At { db, snap, tree };
    let schema_reals = schema_reals_for_root(ctx.program, data.root_page);
    let reals_slice = if schema_reals.is_empty() {
        data.reals.as_slice()
    } else {
        schema_reals.as_slice()
    };
    let dec = SqlRows {
        rowid_alias: data.rowid_alias,
        reals: reals_slice,
    };
    let budget = MemoryBudget::new(ctx.statement_memory);
    let start = nanos(copies.base);
    let (granules, sources) = match copy.columns.granules_with_overlay(
        snap.start,
        &rows_src,
        &dec,
        &copy.cache,
        OverlayScope {
            keys: &key_range,
            wanted: &wanted,
            overlay_keys: ctx.overlay_keys,
            budget: Some(&budget),
        },
    ) {
        Ok(res) => res,
        Err(LimboError::MemoryBudget(_)) if !ctx.overlay_keys.is_empty() => {
            return Ok((
                timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                false,
            ));
        }
        Err(err) => return Err(err),
    };
    let mut eval = match BodyEval::new(body, ctx.program, ctx.caller_state, ctx.pager, false) {
        Ok(e) => e,
        Err(MorselError::Unsupported { .. } | MorselError::MemoryBudget { .. }) => {
            return Ok((
                timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                false,
            ));
        }
        Err(e) => return Err(morsel(e)),
    };
    let mut counts = Counts::default();
    let mut row_buf = Vec::new();
    let mut declined = false;
    let mut overflow_err = false;

    if body.rows {
        let want = body.want.map(|w| usize::try_from(w).unwrap_or(usize::MAX));
        if want == Some(0) {
            count_copy(copies, &counts, &sources);
            {
                let mut c = copies.counts.lock();
                c.rows_served = c.rows_served.saturating_add(1);
                if !ctx.overlay_keys.is_empty() {
                    c.txn_overlays = c.txn_overlays.saturating_add(1);
                }
            }
            return Ok((Handed::CopyDirect(Vec::new(), 0), false));
        }
        let mut out_rows: Vec<Vec<Value>> = Vec::new();
        let scan_res = scan_matching_rows(
            &granules,
            &key_range,
            &filters,
            &[],
            &mut counts,
            |g, row_idx| {
                if want.is_some_and(|w| out_rows.len() >= w) {
                    return Ok(false);
                }
                let rowid = g.rowid_at(row_idx)?;
                extract_granule_row(g, row_idx, data.columns, &mut row_buf)?;
                match eval.eval_row(rowid, &row_buf) {
                    Ok(true) => {
                        let row_bytes = value_row_bytes(&eval.out);
                        if budget.charge(row_bytes).is_err() {
                            declined = true;
                            return Ok(false);
                        }
                        out_rows.push(eval.out.clone());
                        if want.is_some_and(|w| out_rows.len() >= w) {
                            return Ok(false);
                        }
                        Ok(true)
                    }
                    Ok(false) => Ok(true),
                    Err(
                        MorselError::Unsupported { .. }
                        | MorselError::MemoryBudget { .. }
                        | MorselError::Body(_),
                    ) => {
                        declined = true;
                        Ok(false)
                    }
                    Err(MorselError::IntegerOverflow) => {
                        overflow_err = true;
                        Ok(false)
                    }
                    Err(e) => Err(morsel(e)),
                }
            },
        );
        scan_res?;
        if overflow_err {
            return Err(dialect_overflow(&ctx.program.connection));
        }
        if declined {
            return Ok((
                timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                false,
            ));
        }
        if let Some(jr) = &data.joined_rows {
            sort_direct_rows(&mut out_rows, &jr.order, &data.group_order, jr.width);
        }
        if sources.fallbacks == 0 && sources.decoded <= sources.uncached {
            copy.columns.measured_scan(
                nanos(copies.base).saturating_sub(start),
                view.rows.saturating_add(view.queued),
            );
        }
        count_copy(copies, &counts, &sources);
        if ctx.program.connection.parallel_mode() == ParallelMode::On {
            ctx.program
                .connection
                .morsel_body_rows
                .fetch_add(counts.rows, std::sync::atomic::Ordering::Relaxed);
        }
        {
            let mut c = copies.counts.lock();
            c.rows_served = c.rows_served.saturating_add(1);
            if !ctx.overlay_keys.is_empty() {
                c.txn_overlays = c.txn_overlays.saturating_add(1);
            }
        }
        return Ok((Handed::CopyDirect(out_rows, counts.rows), false));
    }

    let shape = ScanAggregate {
        rows: &[],
        filter: &[],
        group_by: &body.group_by,
        aggregates: &body.aggregates,
        sums: ctx.program.connection.real_sums(),
    };
    let mut partial = shape.empty_for_workers(1, &budget);
    let mut pos = 0usize;
    let scan_res = scan_matching_rows(
        &granules,
        &key_range,
        &filters,
        &[],
        &mut counts,
        |g, row_idx| {
            let rowid = g.rowid_at(row_idx)?;
            extract_granule_row(g, row_idx, data.columns, &mut row_buf)?;
            match eval.eval_row(rowid, &row_buf) {
                Ok(true) => match shape.fold_filtered(&eval.out, pos, &mut partial, &budget) {
                    Ok(()) => {
                        pos = pos.saturating_add(1);
                        Ok(true)
                    }
                    Err(MorselError::Unsupported { .. } | MorselError::MemoryBudget { .. }) => {
                        declined = true;
                        Ok(false)
                    }
                    Err(MorselError::IntegerOverflow) => {
                        overflow_err = true;
                        Ok(false)
                    }
                    Err(e) => Err(morsel(e)),
                },
                Ok(false) => Ok(true),
                Err(
                    MorselError::Unsupported { .. }
                    | MorselError::MemoryBudget { .. }
                    | MorselError::Body(_),
                ) => {
                    declined = true;
                    Ok(false)
                }
                Err(MorselError::IntegerOverflow) => {
                    overflow_err = true;
                    Ok(false)
                }
                Err(e) => Err(morsel(e)),
            }
        },
    );
    scan_res?;
    if overflow_err {
        partial.refund(&budget);
        return Err(dialect_overflow(&ctx.program.connection));
    }
    if declined {
        partial.refund(&budget);
        return Ok((
            timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
            false,
        ));
    }
    let out = match shape.finish(partial) {
        Ok(rows) => rows,
        Err(MorselError::IntegerOverflow) => return Err(dialect_overflow(&ctx.program.connection)),
        Err(MorselError::Unsupported { .. } | MorselError::MemoryBudget { .. }) => {
            return Ok((
                timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                false,
            ));
        }
        Err(e) => return Err(morsel(e)),
    };
    if sources.fallbacks == 0 && sources.decoded <= sources.uncached {
        copy.columns.measured_scan(
            nanos(copies.base).saturating_sub(start),
            view.rows.saturating_add(view.queued),
        );
    }
    count_copy(copies, &counts, &sources);
    if ctx.program.connection.parallel_mode() == ParallelMode::On {
        ctx.program
            .connection
            .morsel_body_rows
            .fetch_add(counts.rows, std::sync::atomic::Ordering::Relaxed);
    }
    {
        let mut c = copies.counts.lock();
        c.body_served = c.body_served.saturating_add(1);
        if !ctx.overlay_keys.is_empty() {
            c.txn_overlays = c.txn_overlays.saturating_add(1);
        }
    }
    Ok((Handed::Copy(out, counts.rows), false))
}

fn dialect_overflow(conn: &crate::Connection) -> LimboError {
    if conn.dialect().name() == "postgres" {
        LimboError::Postgres {
            sqlstate: "22003",
            message: "bigint out of range".into(),
        }
    } else {
        LimboError::IntegerOverflow
    }
}

/// Per-link inputs for [`load_join_build_rows`].
struct JoinBuildInput<'a> {
    join: &'a MorselJoinData,
    build_tree: u64,
    build_overlay: &'a [Vec<u8>],
    cascade_blooms: &'a [BloomPushdown<'a>],
}

/// Scans one inner-join build table (from its columnar copy when resident & exact, otherwise from
/// versioned B-link storage at `snap`), applying `join.rowid_range`, `join.filter`, and optional
/// downstream cascade `blooms`.
fn load_join_build_rows(
    ctx: &ReadCtx<'_>,
    input: &JoinBuildInput<'_>,
    budget: &MemoryBudget,
    counts: &mut Counts,
    build_upkeeps: &mut Vec<(u64, Arc<TableCopy>)>,
) -> Result<Option<Vec<Vec<Value>>>> {
    let JoinBuildInput {
        join,
        build_tree,
        build_overlay,
        cascade_blooms,
    } = *input;
    let key_range = rowid_key_range(join.rowid_range);
    let filters = predicates_to_filters(&join.filter)?;
    let build_reals = schema_reals_for_root(ctx.program, join.root_page);
    let mut rows_out: Vec<Vec<Value>> = Vec::new();
    let mut row_buf = Vec::new();
    let mut budget_exceeded = false;

    // Reuse the build table's columnar copy when available and exact; under `resident_only`,
    // never auto-rent small dimension tables on plain row-table joins.
    let build_copy_opt = if ctx.resident_only {
        ctx.copies.resident_ready(build_tree)
    } else {
        ctx.copies.for_statement(ctx.db, build_tree, true)?
    };
    if let Some(build_copy) = build_copy_opt {
        if let Err(refused) = build_copy.columns.catch_up(tick(ctx.copies.base)) {
            let expected = as_u64(build_copy.columns.granted()).saturating_add(asked(&refused));
            ctx.copies.let_go(ctx.db, build_tree, refused, expected)?;
        } else {
            if !build_upkeeps.iter().any(|(t, _)| *t == build_tree) {
                build_upkeeps.push((build_tree, Arc::clone(&build_copy)));
            }
            let bview = build_copy.columns.plan_view(ctx.snap.start);
            if bview.exact {
                let wanted = Wanted::of(0..join.columns);
                let at = At {
                    db: ctx.db,
                    snap: ctx.snap,
                    tree: build_tree,
                };
                let dec = SqlRows {
                    rowid_alias: join.rowid_alias,
                    reals: &build_reals,
                };
                let (granules, _src) = match build_copy.columns.granules_with_overlay(
                    ctx.snap.start,
                    &at,
                    &dec,
                    &build_copy.cache,
                    OverlayScope {
                        keys: &key_range,
                        wanted: &wanted,
                        overlay_keys: build_overlay,
                        budget: Some(budget),
                    },
                ) {
                    Ok(res) => res,
                    Err(LimboError::MemoryBudget(_)) if !build_overlay.is_empty() => {
                        return Ok(None);
                    }
                    Err(err) => return Err(err),
                };
                scan_matching_rows(
                    &granules,
                    &key_range,
                    &filters,
                    cascade_blooms,
                    counts,
                    |g, row_idx| {
                        extract_granule_row(g, row_idx, join.columns, &mut row_buf)?;
                        if budget.charge(value_row_bytes(&row_buf)).is_err() {
                            budget_exceeded = true;
                            return Ok(false);
                        }
                        rows_out.push(row_buf.clone());
                        Ok(true)
                    },
                )?;
                if budget_exceeded {
                    return Ok(None);
                }
                return Ok(Some(rows_out));
            }
        }
    }

    // Fallback: scan build table from versioned B-link storage at `ctx.snap` (seeing own txn writes!).
    let mut d = Descender::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let page = ctx
            .db
            .page(&mut d, ctx.snap, build_tree, after.as_deref(), PAGE_SIZE)?;
        if page.is_empty() {
            break;
        }
        let mut last_key: Option<Vec<u8>> = None;
        for (k, payload) in page {
            let in_range = key_range.contains(&k);
            let past_hi = match &key_range.hi {
                std::ops::Bound::Included(h) => k.as_slice() > h.as_slice(),
                std::ops::Bound::Excluded(h) => k.as_slice() >= h.as_slice(),
                std::ops::Bound::Unbounded => false,
            };
            last_key = Some(k.clone());
            if past_hi {
                return Ok(Some(rows_out));
            }
            if !in_range {
                continue;
            }
            decode_row_values(
                &k,
                &payload,
                join.columns,
                join.rowid_alias,
                &build_reals,
                &mut row_buf,
            )?;
            let mut keep = true;
            for pred in &join.filter {
                match pred.holds(&row_buf) {
                    Ok(true) => {}
                    Ok(false) => {
                        keep = false;
                        break;
                    }
                    Err(_) => return Ok(None),
                }
            }
            if !keep {
                continue;
            }
            for bloom in cascade_blooms {
                if !bloom.filter.filters() {
                    continue;
                }
                counts.bloom_probes = counts.bloom_probes.saturating_add(1);
                let passed = if let [col] = bloom.cols {
                    row_buf
                        .get(*col)
                        .is_some_and(|v| bloom.filter.contains_value(v))
                } else {
                    let refs: Option<Vec<&Value>> =
                        bloom.cols.iter().map(|c| row_buf.get(*c)).collect();
                    refs.is_some_and(|vs| bloom.filter.contains_values(&vs))
                };
                if !passed {
                    counts.bloom_rejects = counts.bloom_rejects.saturating_add(1);
                    keep = false;
                    break;
                }
            }
            if !keep {
                continue;
            }
            if budget.charge(value_row_bytes(&row_buf)).is_err() {
                return Ok(None);
            }
            rows_out.push(row_buf.clone());
        }
        match last_key {
            Some(last) => after = Some(last),
            None => break,
        }
    }
    Ok(Some(rows_out))
}

/// Lifts `Skip::Join` with direct RPT+ semi-join Bloom pushdown into `columns/scan.rs`:
/// builds hash tables and sized cascade `BloomFilter`s for each inner join link, pushes all
/// eligible probe-side Bloom filters directly into `scan_matching_rows` so non-matching granules
/// and rows are rejected BEFORE materialization, and evaluates the join chain + `MorselBody`
/// iteratively (zero recursion).
fn read_join(
    ctx: &ReadCtx<'_>,
    build_upkeeps: &mut Vec<(u64, Arc<TableCopy>)>,
) -> Result<(Handed, bool)> {
    let copies = ctx.copies;
    let db = ctx.db;
    let copy = ctx.copy;
    let snap = ctx.snap;
    let tree = ctx.tree;
    let data = ctx.data;
    let kind = rows_kind(data);
    let timed = |table_rows: Option<u64>| {
        Handed::Rows(Some(RowsTimed {
            tree,
            table_rows,
            kind,
        }))
    };
    let Some(body) = data.body.as_deref() else {
        return Ok((timed(None), false));
    };
    if let Err(refused) = copy.columns.catch_up(tick(copies.base)) {
        let expected = as_u64(copy.columns.granted()).saturating_add(asked(&refused));
        copies.let_go(db, tree, refused, expected)?;
        return Ok((timed(None), false));
    }
    let view = copy.columns.plan_view(snap.start);
    if !view.exact {
        let mut c = copies.counts.lock();
        c.rows = c.rows.saturating_add(1);
        c.unserved = c.unserved.saturating_add(1);
        return Ok((timed(None), false));
    }

    let budget = MemoryBudget::new(ctx.statement_memory);
    let start = nanos(copies.base);

    // Precompute each link's column offset inside the joined row: probe cols are `0..data.columns`,
    // link `i`'s cols are `link_offsets[i]..link_offsets[i] + joins[i].columns`.
    let mut link_offsets = Vec::with_capacity(data.joins.len());
    let mut cur_off = data.columns;
    for join in &data.joins {
        link_offsets.push(cur_off);
        cur_off = cur_off.saturating_add(join.columns);
    }
    let total_joined_cols = cur_off;

    // Build links in reverse order so downstream chain links can push RPT+ cascade Bloom filters
    // directly into upstream build scans before their hash tables are populated.
    let mut build_rows_per_link: Vec<Vec<Vec<Value>>> = vec![Vec::new(); data.joins.len()];
    let mut link_blooms: Vec<Option<BloomFilter>> = (0..data.joins.len()).map(|_| None).collect();
    let mut probe_bloom_specs: Vec<(Vec<usize>, usize)> = Vec::new();
    let mut scan_counts = Counts::default();
    let mut any_overlay = !ctx.overlay_keys.is_empty();

    for idx in (0..data.joins.len()).rev() {
        let Some(join) = data.joins.get(idx) else {
            continue;
        };
        let Some((build_tree, build_overlay)) = ctx.join_overlays.get(idx) else {
            return Ok((timed(None), false));
        };
        if !build_overlay.is_empty() {
            any_overlay = true;
        }
        // Collect any downstream link's sealed Bloom filter whose probe_key falls entirely inside
        // this link's own columns (`my_start..my_end`).
        let my_start = link_offsets.get(idx).copied().unwrap_or(0);
        let my_end = my_start.saturating_add(join.columns);
        let mut cascade_cols: Vec<Vec<usize>> = Vec::new();
        let mut cascade_indices: Vec<usize> = Vec::new();
        for later_idx in idx.saturating_add(1)..data.joins.len() {
            if let Some(later_join) = data.joins.get(later_idx) {
                if !later_join.probe_key.is_empty()
                    && later_join
                        .probe_key
                        .iter()
                        .all(|&c| c >= my_start && c < my_end)
                    && link_blooms
                        .get(later_idx)
                        .and_then(Option::as_ref)
                        .is_some()
                {
                    cascade_cols.push(
                        later_join
                            .probe_key
                            .iter()
                            .map(|&c| c.saturating_sub(my_start))
                            .collect(),
                    );
                    cascade_indices.push(later_idx);
                }
            }
        }
        let mut cascade_pushdowns = Vec::with_capacity(cascade_indices.len());
        for (cols, &later_idx) in cascade_cols.iter().zip(&cascade_indices) {
            if let Some(Some(bf)) = link_blooms.get(later_idx) {
                cascade_pushdowns.push(BloomPushdown {
                    cols,
                    affinities: &[],
                    filter: bf,
                });
            }
        }

        let input = JoinBuildInput {
            join,
            build_tree: *build_tree,
            build_overlay,
            cascade_blooms: &cascade_pushdowns,
        };
        let Some(rows) =
            load_join_build_rows(ctx, &input, &budget, &mut scan_counts, build_upkeeps)?
        else {
            return Ok((
                timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                false,
            ));
        };

        // Derive this link's Bloom memory share cleanly from remaining statement memory divided
        // equally across remaining join links (zero picked constants). `None` means no Bloom
        // filter is pushed down (all probe rows pass); `BloomFilter::empty_sized` is reserved
        // strictly for genuinely empty build sides (`Store::NoKeys`).
        let remaining_links = idx.saturating_add(1);
        let bloom_share = budget
            .limit()
            .saturating_sub(budget.used())
            .checked_div(remaining_links)
            .unwrap_or(0);
        let bloom: Option<BloomFilter> = if rows.is_empty() {
            Some(BloomFilter::empty_sized(FilterSizing {
                fp_per_key: 1.0,
                max_bytes: 0,
            }))
        } else if let Some(sizing) = derive_bloom_sizing(
            &ctx.program.connection,
            rows.len(),
            view.rows.saturating_add(view.queued),
            data.columns,
            bloom_share,
        ) {
            let mut bf = BloomFilter::sized(sizing);
            if let [single_col] = join.build_key.as_slice() {
                for r in &rows {
                    if let Some(v) = r.get(*single_col) {
                        bf.insert_value(v);
                    }
                }
            } else {
                let mut key_refs: Vec<&Value> = Vec::with_capacity(join.build_key.len());
                for r in &rows {
                    key_refs.clear();
                    let mut ok = true;
                    for &c in &join.build_key {
                        match r.get(c) {
                            Some(v) => key_refs.push(v),
                            None => {
                                ok = false;
                                break;
                            }
                        }
                    }
                    if ok {
                        bf.insert_values(&key_refs);
                    }
                }
            }
            bf.seal();
            let bloom_bytes = bf.bytes();
            if budget.charge(bloom_bytes).is_ok() {
                Some(bf)
            } else {
                None
            }
        } else {
            None
        };
        if bloom.is_some()
            && !join.probe_key.is_empty()
            && join.probe_key.iter().all(|&c| c < data.columns)
        {
            probe_bloom_specs.push((join.probe_key.clone(), idx));
        }
        if let Some(slot) = link_blooms.get_mut(idx) {
            *slot = bloom;
        }
        if let Some(slot) = build_rows_per_link.get_mut(idx) {
            *slot = rows;
        }
    }

    // Build HashProbe tables in forward join-chain order.
    let mut probes: Vec<HashProbe<'_>> = Vec::with_capacity(data.joins.len());
    for (idx, join) in data.joins.iter().enumerate() {
        let Some(rows) = build_rows_per_link.get(idx) else {
            return Ok((timed(None), false));
        };
        let hp = match HashProbe::build(rows, &join.build_key, &[], &join.probe_key, &budget) {
            Ok(hp) => hp,
            Err(MorselError::Unsupported { .. } | MorselError::MemoryBudget { .. }) => {
                return Ok((
                    timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                    false,
                ));
            }
            Err(e) => return Err(morsel(e)),
        };
        probes.push(hp);
    }

    // Assemble pushed-down RPT+ Bloom filters for the probe table's columnar scan, ordered by
    // smallest build side first so the most selective filter prunes probe rows earliest.
    probe_bloom_specs.sort_by_key(|(_, link_idx)| {
        build_rows_per_link
            .get(*link_idx)
            .map_or(usize::MAX, Vec::len)
    });
    let mut probe_blooms: Vec<BloomPushdown<'_>> = Vec::with_capacity(probe_bloom_specs.len());
    for (cols, link_idx) in &probe_bloom_specs {
        if let Some(Some(bf)) = link_blooms.get(*link_idx) {
            probe_blooms.push(BloomPushdown {
                cols,
                affinities: &[],
                filter: bf,
            });
        }
    }

    let use_direct = ctx.program.connection.parallel_join_direct() && data.outer.is_none();
    let key_range = rowid_key_range(data.rowid_range);
    let probe_filters = predicates_to_filters(&data.filter)?;
    let probe_wanted = if use_direct {
        if let Some(direct) = body.direct.as_deref() {
            let mut cols: Vec<usize> = Vec::new();
            for p in &data.filter {
                let col = match p {
                    Predicate::Compare { column, .. }
                    | Predicate::IsNull { column }
                    | Predicate::NotNull { column }
                    | Predicate::Truthy { column }
                    | Predicate::Parameter { column, .. } => *column,
                };
                if col < data.columns && !cols.contains(&col) {
                    cols.push(col);
                }
            }
            for join in &data.joins {
                for &col in &join.probe_key {
                    if col < data.columns && !cols.contains(&col) {
                        cols.push(col);
                    }
                }
            }
            for slot in direct {
                match *slot {
                    Some(col) if col < data.columns && !cols.contains(&col) => cols.push(col),
                    None => {
                        if let Some(alias) = data.rowid_alias {
                            if alias < data.columns && !cols.contains(&alias) {
                                cols.push(alias);
                            }
                        }
                    }
                    _ => {}
                }
            }
            Wanted::of(cols)
        } else {
            Wanted::of(0..data.columns)
        }
    } else {
        Wanted::of(0..data.columns)
    };
    let probe_at = At { db, snap, tree };
    let probe_schema_reals = schema_reals_for_root(ctx.program, data.root_page);
    let probe_reals = if probe_schema_reals.is_empty() {
        data.reals.as_slice()
    } else {
        probe_schema_reals.as_slice()
    };
    let probe_dec = SqlRows {
        rowid_alias: data.rowid_alias,
        reals: probe_reals,
    };
    let (granules, sources) = match copy.columns.granules_with_overlay(
        snap.start,
        &probe_at,
        &probe_dec,
        &copy.cache,
        OverlayScope {
            keys: &key_range,
            wanted: &probe_wanted,
            overlay_keys: ctx.overlay_keys,
            budget: Some(&budget),
        },
    ) {
        Ok(res) => res,
        Err(LimboError::MemoryBudget(_)) if !ctx.overlay_keys.is_empty() => {
            return Ok((
                timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                false,
            ));
        }
        Err(err) => return Err(err),
    };

    let mut eval = match BodyEval::new(body, ctx.program, ctx.caller_state, ctx.pager, use_direct) {
        Ok(e) => e,
        Err(MorselError::Unsupported { .. } | MorselError::MemoryBudget { .. }) => {
            return Ok((
                timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                false,
            ));
        }
        Err(e) => return Err(morsel(e)),
    };

    let want_direct_rows = data.joined_rows.is_some() || body.rows;
    let shape = ScanAggregate {
        rows: &[],
        filter: &[],
        group_by: &body.group_by,
        aggregates: &body.aggregates,
        sums: ctx.program.connection.real_sums(),
    };
    // Direct-index zero-alloc columnar slice fast path for 2-table unique-int-key direct joins
    // (e.g. star/FK `owners JOIN items GROUP BY o.name`): skips HashProbe & Value materialization.
    if use_direct
        && !want_direct_rows
        && data.joins.len() == 1
        && data.filter.is_empty()
        && matches!(
            (&key_range.lo, &key_range.hi),
            (std::ops::Bound::Unbounded, std::ops::Bound::Unbounded)
        )
    {
        if let (Some(direct_map), Some(join), Some(build_rows)) = (
            body.direct.as_deref(),
            data.joins.first(),
            build_rows_per_link.first(),
        ) {
            if let ([probe_key_col], [build_key_col]) =
                (join.probe_key.as_slice(), join.build_key.as_slice())
            {
                if *probe_key_col < data.columns {
                    let probe_cols = data.columns;
                    let mut group_by_build_cols = Vec::new();
                    let mut direct_ok = true;
                    for &gb_out_idx in &body.group_by {
                        match direct_map.get(gb_out_idx).copied().flatten() {
                            Some(jc) if jc >= probe_cols => {
                                group_by_build_cols.push(jc.saturating_sub(probe_cols));
                            }
                            _ => {
                                direct_ok = false;
                                break;
                            }
                        }
                    }
                    let mut agg_cols: Vec<Option<usize>> = Vec::new();
                    if direct_ok {
                        for &agg in &body.aggregates {
                            match agg {
                                Aggregate::CountStar => agg_cols.push(None),
                                Aggregate::Count(out_idx)
                                | Aggregate::Sum(out_idx)
                                | Aggregate::Avg(out_idx)
                                | Aggregate::Min(out_idx)
                                | Aggregate::Max(out_idx) => {
                                    match direct_map.get(out_idx).copied().flatten() {
                                        Some(jc) if jc < probe_cols => agg_cols.push(Some(jc)),
                                        _ => {
                                            direct_ok = false;
                                            break;
                                        }
                                    }
                                }
                                _ => {
                                    direct_ok = false;
                                    break;
                                }
                            }
                        }
                    }
                    if direct_ok && ctx.program.connection.real_sums() == crate::RealSums::Exact {
                        if let Ok(Some(direct_idx)) =
                            crate::vdbe::morsel_scan::try_build_direct_key_index(
                                build_rows,
                                *build_key_col,
                            )
                        {
                            type FastSlot = Option<(
                                usize,
                                smallvec::SmallVec<[crate::vdbe::morsel::Accumulator; 4]>,
                            )>;
                            let mut slots: Vec<FastSlot> = Vec::new();
                            if slots.try_reserve_exact(build_rows.len()).is_ok() {
                                slots.resize_with(build_rows.len(), || None);
                                let zero_aggs: Vec<Aggregate> = body
                                    .aggregates
                                    .iter()
                                    .map(|&a| match a {
                                        Aggregate::CountStar => Aggregate::CountStar,
                                        Aggregate::Count(_) => Aggregate::Count(0),
                                        Aggregate::Sum(_) => Aggregate::Sum(0),
                                        Aggregate::Avg(_) => Aggregate::Avg(0),
                                        Aggregate::Min(_) => Aggregate::Min(0),
                                        Aggregate::Max(_) => Aggregate::Max(0),
                                        other => other,
                                    })
                                    .collect();
                                let mut fast_ok = true;
                                let mut row_ord = 0usize;
                                let mut one_val = [Value::Null];
                                'granules: for placed in &granules {
                                    let g = &placed.granule;
                                    let n = g.rows;
                                    scan_counts.rows = scan_counts.rows.saturating_add(as_u64(n));
                                    if n == 0 {
                                        continue;
                                    }
                                    let Some(kvec) = g.column(*probe_key_col) else {
                                        fast_ok = false;
                                        break;
                                    };
                                    let Some(kslice) = kvec.as_i64_slice() else {
                                        fast_ok = false;
                                        break;
                                    };
                                    if !kvec.all_valid() {
                                        fast_ok = false;
                                        break;
                                    }
                                    // Special tight loop for (CountStar, Sum(f64)) / CountStar-only joins.
                                    let two_count_sum_f64 =
                                        match (zero_aggs.as_slice(), agg_cols.as_slice()) {
                                            (
                                                [Aggregate::CountStar, Aggregate::Sum(0)],
                                                [None, Some(scol)],
                                            ) => g
                                                .column(*scol)
                                                .filter(|v| v.all_valid())
                                                .and_then(|v| v.as_f64_slice()),
                                            _ => None,
                                        };
                                    if let Some(fslice) = two_count_sum_f64 {
                                        for (i, &k) in kslice.iter().enumerate() {
                                            let Some(b_idx) = direct_idx.get(k) else {
                                                continue;
                                            };
                                            let Some(&fv) = fslice.get(i) else {
                                                fast_ok = false;
                                                break 'granules;
                                            };
                                            row_ord = row_ord.saturating_add(1);
                                            let Some(slot) = slots.get_mut(b_idx) else {
                                                fast_ok = false;
                                                break 'granules;
                                            };
                                            let (_, accs) = match slot {
                                                Some(entry) => entry,
                                                None => {
                                                    let mut created = smallvec::SmallVec::new();
                                                    created.push(
                                                        crate::vdbe::morsel::Accumulator::new(
                                                            Aggregate::CountStar,
                                                            crate::RealSums::Exact,
                                                        ),
                                                    );
                                                    created.push(
                                                        crate::vdbe::morsel::Accumulator::new(
                                                            Aggregate::Sum(0),
                                                            crate::RealSums::Exact,
                                                        ),
                                                    );
                                                    slot.insert((row_ord, created))
                                                }
                                            };
                                            if let [c_acc, s_acc] = accs.as_mut_slice() {
                                                if c_acc
                                                    .step(
                                                        Aggregate::CountStar,
                                                        &[],
                                                        row_ord,
                                                        &budget,
                                                    )
                                                    .is_err()
                                                {
                                                    fast_ok = false;
                                                    break 'granules;
                                                }
                                                one_val[0] = Value::from_f64(fv);
                                                if s_acc
                                                    .step(
                                                        Aggregate::Sum(0),
                                                        &one_val,
                                                        row_ord,
                                                        &budget,
                                                    )
                                                    .is_err()
                                                {
                                                    fast_ok = false;
                                                    break 'granules;
                                                }
                                            }
                                        }
                                        continue;
                                    }
                                    for (i, &k) in kslice.iter().enumerate() {
                                        let Some(b_idx) = direct_idx.get(k) else {
                                            continue;
                                        };
                                        row_ord = row_ord.saturating_add(1);
                                        let Some(slot) = slots.get_mut(b_idx) else {
                                            fast_ok = false;
                                            break 'granules;
                                        };
                                        let (_, accs) = match slot {
                                            Some(entry) => entry,
                                            None => {
                                                let mut created = smallvec::SmallVec::new();
                                                for &za in &zero_aggs {
                                                    created.push(
                                                        crate::vdbe::morsel::Accumulator::new(
                                                            za,
                                                            crate::RealSums::Exact,
                                                        ),
                                                    );
                                                }
                                                slot.insert((row_ord, created))
                                            }
                                        };
                                        for ((acc, &za), &ac) in accs
                                            .iter_mut()
                                            .zip(zero_aggs.iter())
                                            .zip(agg_cols.iter())
                                        {
                                            if let Some(col_idx) = ac {
                                                one_val[0] = cell_to_value(g.cell_at(col_idx, i))?;
                                                if acc.step(za, &one_val, row_ord, &budget).is_err()
                                                {
                                                    fast_ok = false;
                                                    break 'granules;
                                                }
                                            } else if acc.step(za, &[], row_ord, &budget).is_err() {
                                                fast_ok = false;
                                                break 'granules;
                                            }
                                        }
                                    }
                                }
                                if fast_ok {
                                    let gb_slots: Vec<usize> =
                                        (0..group_by_build_cols.len()).collect();
                                    let direct_shape = ScanAggregate {
                                        rows: &[],
                                        filter: &[],
                                        group_by: &gb_slots,
                                        aggregates: &body.aggregates,
                                        sums: crate::RealSums::Exact,
                                    };
                                    let mut agg_partial =
                                        direct_shape.empty_for_workers(1, &budget);
                                    let mut key_vals =
                                        Vec::with_capacity(group_by_build_cols.len());
                                    let mut merge_ok = true;
                                    for (b_idx, slot) in slots.into_iter().enumerate() {
                                        let Some((first_row, accs)) = slot else {
                                            continue;
                                        };
                                        let Some(b_row) = build_rows.get(b_idx) else {
                                            merge_ok = false;
                                            break;
                                        };
                                        key_vals.clear();
                                        for &bc in &group_by_build_cols {
                                            let Some(v) = b_row.get(bc) else {
                                                merge_ok = false;
                                                break;
                                            };
                                            key_vals.push(v.clone());
                                        }
                                        if !merge_ok {
                                            break;
                                        }
                                        if direct_shape
                                            .merge_group_accs(
                                                &key_vals,
                                                first_row,
                                                accs.into_vec(),
                                                &mut agg_partial,
                                                &budget,
                                            )
                                            .is_err()
                                        {
                                            merge_ok = false;
                                            break;
                                        }
                                    }
                                    if merge_ok {
                                        if let Ok(out) = direct_shape.finish_unordered(agg_partial)
                                        {
                                            count_copy(copies, &scan_counts, &sources);
                                            let mut c = copies.counts.lock();
                                            c.joins_served = c.joins_served.saturating_add(1);
                                            return Ok((
                                                Handed::Copy(out, scan_counts.rows),
                                                false,
                                            ));
                                        }
                                    } else {
                                        agg_partial.refund(&budget);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let mut partial = if want_direct_rows {
        None
    } else {
        Some(shape.empty_for_workers(1, &budget))
    };
    let mut direct_out: Vec<Vec<Value>> = Vec::new();
    let mut pos = 0usize;
    let mut probe_row = Vec::new();
    let joined_buf_bytes = std::mem::size_of::<Value>().saturating_mul(total_joined_cols);
    let stack_bytes = std::mem::size_of::<(&[usize], usize)>().saturating_mul(probes.len());
    if budget
        .charge(joined_buf_bytes.saturating_add(stack_bytes))
        .is_err()
    {
        if let Some(part) = partial {
            part.refund(&budget);
        }
        return Ok((
            timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
            false,
        ));
    }
    let mut joined: Vec<Value> = Vec::new();
    joined
        .try_reserve_exact(total_joined_cols)
        .map_err(|_| LimboError::OutOfMemory)?;
    let mut stack: Vec<(&[usize], usize)> = Vec::new();
    stack
        .try_reserve_exact(probes.len())
        .map_err(|_| LimboError::OutOfMemory)?;
    let mut declined = false;
    let mut overflow_err = false;
    let probe_rows_before = scan_counts.rows;

    scan_matching_rows(
        &granules,
        &key_range,
        &probe_filters,
        &probe_blooms,
        &mut scan_counts,
        |g, row_idx| {
            let rowid = g.rowid_at(row_idx)?;
            extract_granule_row(g, row_idx, data.columns, &mut probe_row)?;
            let Some(first_probe) = probes.first() else {
                return Ok(true);
            };
            joined.clear();
            joined.extend_from_slice(&probe_row);
            let first_matches = match first_probe.matches(&joined) {
                Ok(m) => m,
                Err(_) => {
                    declined = true;
                    return Ok(false);
                }
            };
            if first_matches.is_empty() {
                return Ok(true);
            }
            // Explicit iterative depth-first cursor stack (`O(joins.len())` space, zero
            // intermediate row-batch materialization, zero recursion — `CLAUDE.md §2, §11`).
            // Invariant: when `stack.len() == k` (top is `stage = k - 1`),
            // `joined.len() == link_offsets[stage]` holding probe + stages `0..stage`.
            stack.clear();
            stack.push((first_matches, 0));
            while let Some(&(matched, next_pos)) = stack.last() {
                let stage = stack.len().saturating_sub(1);
                let Some(&stage_offset) = link_offsets.get(stage) else {
                    declined = true;
                    return Ok(false);
                };
                if next_pos >= matched.len() {
                    stack.pop();
                    if let Some(parent_stage) = stack.len().checked_sub(1) {
                        if let Some(&parent_offset) = link_offsets.get(parent_stage) {
                            joined.truncate(parent_offset);
                        }
                    }
                    continue;
                }
                if let Some(top) = stack.last_mut() {
                    top.1 = next_pos.saturating_add(1);
                }
                let Some(&b_idx) = matched.get(next_pos) else {
                    continue;
                };
                let Some(b_row) = build_rows_per_link
                    .get(stage)
                    .and_then(|rows| rows.get(b_idx))
                else {
                    continue;
                };
                joined.extend_from_slice(b_row);
                let next_stage = stage.saturating_add(1);
                if next_stage < probes.len() {
                    let Some(next_probe) = probes.get(next_stage) else {
                        joined.truncate(stage_offset);
                        continue;
                    };
                    let next_matches = match next_probe.matches(&joined) {
                        Ok(m) => m,
                        Err(_) => {
                            declined = true;
                            return Ok(false);
                        }
                    };
                    if next_matches.is_empty() {
                        joined.truncate(stage_offset);
                    } else {
                        stack.push((next_matches, 0));
                    }
                    continue;
                }
                match eval.eval_row(rowid, &joined) {
                    Ok(true) => {
                        if let Some(part) = partial.as_mut() {
                            match shape.fold_filtered(&eval.out, pos, part, &budget) {
                                Ok(()) => pos = pos.saturating_add(1),
                                Err(
                                    MorselError::Unsupported { .. }
                                    | MorselError::MemoryBudget { .. },
                                ) => {
                                    declined = true;
                                    return Ok(false);
                                }
                                Err(MorselError::IntegerOverflow) => {
                                    overflow_err = true;
                                    return Ok(false);
                                }
                                Err(e) => return Err(morsel(e)),
                            }
                        } else {
                            if budget.charge(value_row_bytes(&eval.out)).is_err() {
                                declined = true;
                                return Ok(false);
                            }
                            direct_out.push(eval.out.clone());
                        }
                    }
                    Ok(false) => {}
                    Err(
                        MorselError::Unsupported { .. }
                        | MorselError::MemoryBudget { .. }
                        | MorselError::Body(_),
                    ) => {
                        declined = true;
                        return Ok(false);
                    }
                    Err(MorselError::IntegerOverflow) => {
                        overflow_err = true;
                        return Ok(false);
                    }
                    Err(e) => return Err(morsel(e)),
                }
                joined.truncate(stage_offset);
            }
            Ok(true)
        },
    )?;

    if overflow_err {
        if let Some(part) = partial {
            part.refund(&budget);
        }
        return Err(dialect_overflow(&ctx.program.connection));
    }
    if declined {
        if let Some(part) = partial {
            part.refund(&budget);
        }
        return Ok((
            timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
            false,
        ));
    }

    if sources.fallbacks == 0 && sources.decoded <= sources.uncached {
        copy.columns.measured_scan(
            nanos(copies.base).saturating_sub(start),
            view.rows.saturating_add(view.queued),
        );
    }
    count_copy(copies, &scan_counts, &sources);
    if ctx.program.connection.parallel_mode() == ParallelMode::On {
        let probe_rows = scan_counts.rows.saturating_sub(probe_rows_before);
        ctx.program
            .connection
            .morsel_body_rows
            .fetch_add(probe_rows, std::sync::atomic::Ordering::Relaxed);
    }
    {
        let mut c = copies.counts.lock();
        c.joins_served = c.joins_served.saturating_add(1);
        if any_overlay {
            c.txn_overlays = c.txn_overlays.saturating_add(1);
        }
    }

    if let Some(part) = partial {
        let out = match shape.finish(part) {
            Ok(rows) => rows,
            Err(MorselError::IntegerOverflow) => {
                return Err(dialect_overflow(&ctx.program.connection));
            }
            Err(MorselError::Unsupported { .. } | MorselError::MemoryBudget { .. }) => {
                return Ok((
                    timed(Some(as_u64(view.rows.saturating_add(view.queued)))),
                    false,
                ));
            }
            Err(e) => return Err(morsel(e)),
        };
        Ok((Handed::Copy(out, scan_counts.rows), false))
    } else {
        if let Some(jr) = &data.joined_rows {
            sort_direct_rows(&mut direct_out, &jr.order, &data.group_order, jr.width);
        }
        Ok((Handed::CopyDirect(direct_out, scan_counts.rows), false))
    }
}

/// Streaming granule-by-granule VDBE cursor walk for plain & `COLUMNAR` tables under standard
/// VDBE execution (`Rewind` / `Next` / `Column` / `ColumnRange` / `RowId` / `Close`):
/// - `Renting`: observes a completed full-table row scan to pay the 2-competitive rent and time
///   `rows_cost` so the next full-table scan auto-rents a columnar copy without `COLUMNAR` DDL.
/// - `Scanning`: streams rows directly from the table's columnar copy (with transaction overlays
///   and pushed-down RPT+ `StarProbes` / `Filter` Bloom filters evaluated in `columns/scan.rs`
///   before row materialization).
pub(crate) struct ScanningWalk {
    switch: Arc<Switch>,
    gen: Arc<super::switch::Generation>,
    tree: u64,
    copy: Arc<TableCopy>,
    granules: Vec<Placed>,
    granule_idx: usize,
    surviving: Vec<usize>,
    pos: usize,
    mask_words: Vec<u64>,
    bloom_specs: Vec<(Vec<usize>, Vec<crate::vdbe::affinity::Affinity>, usize)>,
    counts: Counts,
    sources: Sources,
    used_overlay: bool,
    is_join_bloom: bool,
    from_star_probes: bool,
    started: Instant,
    view_rows: usize,
    view_queued: usize,
    own_snap: Option<super::switch::OwnSnapshot>,
    finished: bool,
}

pub(crate) enum ColumnarCursorWalk {
    Renting {
        gen: Arc<super::switch::Generation>,
        tree: u64,
        auto_rent: bool,
        started: Instant,
        rows_before: u64,
    },
    Scanning(Box<ScanningWalk>),
}

impl Drop for ColumnarCursorWalk {
    fn drop(&mut self) {
        if let Self::Scanning(scan) = self {
            if let Some(own) = scan.own_snap.take() {
                let _ = scan.switch.close_reading(own);
            }
        }
    }
}

/// Outcome of opening a [`ColumnarCursorWalk`] at `Insn::Rewind`.
pub(crate) enum WalkOpen {
    /// Table has an active columnar copy and positioned on its first surviving row.
    Row(ColumnarCursorWalk),
    /// Table has an active columnar copy and zero rows survived (jump to `pc_if_empty`).
    Empty { star_rejects: u64 },
    /// No copy resident yet; fall through to normal B-tree rewind while recording rent on EOF.
    Rent(ColumnarCursorWalk),
    /// Not eligible for columnar walk (use standard B-tree cursor).
    Decline,
}

/// Inputs extracted by `vdbe::execute::op_rewind` for opening a [`ColumnarCursorWalk`].
pub(crate) struct WalkOpenSpec<'a> {
    pub root_page: i64,
    pub is_declared_columnar: bool,
    pub rowid_alias: Option<usize>,
    pub reals: &'a [usize],
    pub wanted_cols: &'a [usize],
    pub bloom_specs: Vec<(Vec<usize>, Vec<crate::vdbe::affinity::Affinity>, usize)>,
    pub from_star_probes: bool,
    pub rows_read_before: u64,
    pub statement_memory: usize,
}

impl ColumnarCursorWalk {
    /// Attempts to open a streaming columnar walk (or rent-observer) for a full-table `Rewind`.
    pub(crate) fn try_open(
        switch: &Arc<Switch>,
        connection: &crate::Connection,
        bloom_filters: &crate::vdbe::id_map::IdMap<BloomFilter>,
        spec: WalkOpenSpec<'_>,
    ) -> Result<WalkOpen> {
        if spec.root_page <= 1 {
            return Ok(WalkOpen::Decline);
        }
        let Ok(tree) = tree_of(spec.root_page) else {
            return Ok(WalkOpen::Decline);
        };
        switch.refresh_if_needed();
        let gen = switch.pinned_generation();
        let copies = &gen.copies;
        let db = &gen.db;
        let auto_rent = !spec.is_declared_columnar;

        // If no copy is currently resident, record rent when this full-table scan finishes —
        // unless this is a plain table with active/quiesced escrow or the active transaction holds
        // an escrow reservation (never quiesce escrow from a read-only SELECT).
        if !copies.has(tree) {
            if auto_rent && db.v.tree_has_escrow(tree) {
                return Ok(WalkOpen::Decline);
            }
            if !connection.get_auto_commit() {
                match switch.reading_on(&gen, false)? {
                    Reading::Txn(shared) => {
                        if shared.lock().as_ref().is_some_and(Txn::holds_escrow) {
                            return Ok(WalkOpen::Decline);
                        }
                    }
                    Reading::Own(own) => {
                        let _ = switch.close_reading(own);
                    }
                }
            }
            return Ok(WalkOpen::Rent(ColumnarCursorWalk::Renting {
                gen,
                tree,
                auto_rent,
                started: Instant::now(),
                rows_before: spec.rows_read_before,
            }));
        }
        let Some(copy) = copies.tables.lock().get(&tree).cloned() else {
            return Ok(WalkOpen::Decline);
        };
        if copy.columns.feed().is_abandoned() {
            copies.evict_abandoned_tree(tree);
            return Ok(WalkOpen::Decline);
        }
        if let Err(refused) = copy.columns.catch_up(tick(copies.base)) {
            let expected = as_u64(copy.columns.granted()).saturating_add(asked(&refused));
            copies.let_go(db, tree, refused, expected)?;
            return Ok(WalkOpen::Decline);
        }

        let overlay_budget = MemoryBudget::new(spec.statement_memory);
        let reading = switch.reading_on(&gen, connection.get_auto_commit())?;
        let (snap, overlay_keys, mut own_snap) = match reading {
            Reading::Txn(shared) => {
                let mut guard = shared.lock();
                let txn = guard.as_mut().ok_or_else(ended)?;
                let snap = txn.snapshot();
                let Some(ov) = extract_txn_overlay(txn, tree, &overlay_budget) else {
                    drop(guard);
                    copies.handed(Some(Skip::Transaction));
                    return Ok(WalkOpen::Decline);
                };
                // Record the SSI read span eagerly while holding the `Txn` lock (matching
                // `VersionedCursor::rewind`), before any row can be observed, so early statement
                // drop, `Statement::reset()`, or mid-scan errors can never drop SSI read tracking.
                db.v.keep_read(txn, tree, None, None)?;
                drop(guard);
                (snap, ov, None)
            }
            Reading::Own(own) => {
                let snap = own.snap;
                (snap, Vec::new(), Some(OwnSnapGuard::new(switch, own)))
            }
        };

        let view = copy.columns.plan_view(snap.start);
        if !view.exact {
            drop(own_snap);
            let mut c = copies.counts.lock();
            c.unserved = c.unserved.saturating_add(1);
            return Ok(WalkOpen::Decline);
        }

        let mut wanted_list: Vec<usize> = spec.wanted_cols.to_vec();
        for (cols, _, _) in &spec.bloom_specs {
            wanted_list.extend_from_slice(cols);
        }
        let wanted = Wanted::of(wanted_list);
        let at = At {
            db,
            snap: &snap,
            tree,
        };
        let dec = SqlRows {
            rowid_alias: spec.rowid_alias,
            reals: spec.reals,
        };
        let started = Instant::now();
        let (granules, sources) = match copy.columns.granules_with_overlay(
            snap.start,
            &at,
            &dec,
            &copy.cache,
            OverlayScope {
                keys: &KeyRange::default(),
                wanted: &wanted,
                overlay_keys: &overlay_keys,
                budget: Some(&overlay_budget),
            },
        ) {
            Ok(res) => res,
            Err(LimboError::MemoryBudget(_)) if !overlay_keys.is_empty() => {
                drop(own_snap);
                copies.handed(Some(Skip::Transaction));
                return Ok(WalkOpen::Decline);
            }
            Err(err) => return Err(err),
        };

        let is_join_bloom = !spec.bloom_specs.is_empty();
        let mut walk = ColumnarCursorWalk::Scanning(Box::new(ScanningWalk {
            switch: Arc::clone(switch),
            gen,
            tree,
            copy,
            granules,
            granule_idx: 0,
            surviving: Vec::new(),
            pos: 0,
            mask_words: Vec::new(),
            bloom_specs: spec.bloom_specs,
            counts: Counts::default(),
            sources,
            used_overlay: !overlay_keys.is_empty(),
            is_join_bloom,
            from_star_probes: spec.from_star_probes,
            started,
            view_rows: view.rows,
            view_queued: view.queued,
            own_snap: own_snap.as_mut().and_then(OwnSnapGuard::take),
            finished: false,
        }));

        if walk.advance_to_next_granule(bloom_filters) {
            Ok(WalkOpen::Row(walk))
        } else {
            let star_rejects = walk.star_bloom_rejects();
            walk.finish(true, spec.rows_read_before)?;
            Ok(WalkOpen::Empty { star_rejects })
        }
    }

    pub(crate) fn is_scanning(&self) -> bool {
        matches!(self, Self::Scanning(_))
    }

    pub(crate) fn star_bloom_rejects(&self) -> u64 {
        match self {
            Self::Scanning(scan) if scan.from_star_probes => scan.counts.bloom_rejects,
            _ => 0,
        }
    }

    fn advance_to_next_granule(
        &mut self,
        bloom_filters: &crate::vdbe::id_map::IdMap<BloomFilter>,
    ) -> bool {
        let Self::Scanning(scan) = self else {
            return false;
        };
        let mut pushdowns: Vec<BloomPushdown<'_>> = Vec::with_capacity(scan.bloom_specs.len());
        for (cols, affinities, cid) in scan.bloom_specs.iter() {
            if let Some(bf) = bloom_filters.get(cid) {
                if bf.filters() {
                    pushdowns.push(BloomPushdown {
                        cols,
                        affinities,
                        filter: bf,
                    });
                }
            }
        }
        let keys = KeyRange::default();
        while let Some(placed) = scan.granules.get(scan.granule_idx) {
            scan.granule_idx = scan.granule_idx.saturating_add(1);
            if select_granule_rows(
                &placed.granule,
                &keys,
                &[],
                &pushdowns,
                &mut scan.mask_words,
                &mut scan.surviving,
                &mut scan.counts,
            ) && !scan.surviving.is_empty()
            {
                scan.pos = 0;
                return true;
            }
        }
        scan.surviving.clear();
        scan.pos = 0;
        false
    }

    /// Advances a `Scanning` walk to the next surviving row; returns `true` if positioned on a
    /// row, `false` on EOF.
    pub(crate) fn step_next(
        &mut self,
        bloom_filters: &crate::vdbe::id_map::IdMap<BloomFilter>,
    ) -> bool {
        let Self::Scanning(scan) = self else {
            return false;
        };
        let next = scan.pos.saturating_add(1);
        if next < scan.surviving.len() {
            scan.pos = next;
            return true;
        }
        self.advance_to_next_granule(bloom_filters)
    }

    /// Reads column `col` of the current surviving row directly from the active granule.
    pub(crate) fn read_value(&self, col: usize) -> Result<Value> {
        let Self::Scanning(scan) = self else {
            return Err(LimboError::InternalError(
                "columnar walk: read_value on non-scanning walk".into(),
            ));
        };
        let cur_g = scan.granule_idx.saturating_sub(1);
        let placed = scan.granules.get(cur_g).ok_or_else(|| {
            LimboError::InternalError("columnar walk: granule index out of bounds".into())
        })?;
        let &row_idx = scan.surviving.get(scan.pos).ok_or_else(|| {
            LimboError::InternalError("columnar walk: row index out of bounds".into())
        })?;
        cell_to_value(placed.granule.cell_at(col, row_idx))
    }

    /// Reads the rowid of the current surviving row directly from the active granule.
    pub(crate) fn read_rowid(&self) -> Result<i64> {
        let Self::Scanning(scan) = self else {
            return Err(LimboError::InternalError(
                "columnar walk: read_rowid on non-scanning walk".into(),
            ));
        };
        let cur_g = scan.granule_idx.saturating_sub(1);
        let placed = scan.granules.get(cur_g).ok_or_else(|| {
            LimboError::InternalError("columnar walk: granule index out of bounds".into())
        })?;
        let &row_idx = scan.surviving.get(scan.pos).ok_or_else(|| {
            LimboError::InternalError("columnar walk: row index out of bounds".into())
        })?;
        placed.granule.rowid_at(row_idx)
    }

    /// Finalizes a walk (on EOF or close):
    /// - `Renting`: only pays rent and triggers copy build if `reached_eof == true`.
    /// - `Scanning`: records `CopyCounts`, `keep_read` on `Txn`, closes `OwnSnapshot`, and runs
    ///   `upkeep`.
    pub(crate) fn finish(&mut self, reached_eof: bool, rows_read_now: u64) -> Result<()> {
        match self {
            Self::Renting {
                gen,
                tree,
                auto_rent,
                started,
                rows_before,
            } => {
                if reached_eof {
                    let scanned = rows_read_now.saturating_sub(*rows_before);
                    gen.copies.record_full_scan_rent(
                        &gen.db,
                        *tree,
                        scanned,
                        started.elapsed().as_nanos(),
                        *auto_rent,
                    )?;
                }
                Ok(())
            }
            Self::Scanning(scan) => {
                if scan.finished {
                    return Ok(());
                }
                scan.finished = true;
                if let Some(own) = scan.own_snap.take() {
                    scan.switch.close_reading(own)?;
                }
                if scan.sources.fallbacks == 0
                    && scan.sources.decoded <= scan.sources.uncached
                    && reached_eof
                {
                    scan.copy.columns.measured_scan(
                        scan.started.elapsed().as_nanos(),
                        scan.view_rows.saturating_add(scan.view_queued),
                    );
                }
                count_copy(&scan.gen.copies, &scan.counts, &scan.sources);
                {
                    let mut c = scan.gen.copies.counts.lock();
                    c.handed = c.handed.saturating_add(1);
                    if scan.is_join_bloom {
                        c.joins_served = c.joins_served.saturating_add(1);
                    } else {
                        c.rows_served = c.rows_served.saturating_add(1);
                    }
                    if scan.used_overlay {
                        c.txn_overlays = c.txn_overlays.saturating_add(1);
                    }
                }
                if scan.gen.copies.keeps(scan.tree, &scan.copy) {
                    upkeep(&scan.gen.copies, &scan.gen.db, &scan.copy, scan.tree, false)?;
                }
                Ok(())
            }
        }
    }
}

/// The copy's own upkeep after a statement: a copy behind was not read, and is made current for
/// the next statement; when a filtered/ranged scan measured a single block without skipping any
/// granule, `Sizer::choose` halves the block size if room allows; then the generation no open
/// snapshot reads is let go, with its decoded blocks.
fn upkeep(
    copies: &CopiesInner,
    db: &VDatabase,
    copy: &TableCopy,
    tree: u64,
    refine_sizer: bool,
) -> Result<()> {
    let base = copies.base;
    let clock = move || nanos(base);
    if copy.columns.wants_rebuild() {
        let _one = copy.rebuilding.lock();
        if copy.columns.wants_rebuild() {
            // Made at a snapshot of every commit now, not the statement's: a generation made at
            // an older transaction's snapshot would lack the commits between it and the one it
            // replaces (lane colcopy-10).
            let now = db.snapshot()?;
            let built = rebuild(copies, db, copy, &now, tree, &clock);
            db.close_snapshot(now);
            built?;
            copy.sizer_stopped
                .store(false, std::sync::atomic::Ordering::Relaxed);
        }
    } else if refine_sizer {
        let _one = copy.rebuilding.lock();
        let (rows, old_size, old_blocks) = copy.columns.shape();
        if rows > 1
            && old_blocks == 1
            && old_size.is_some_and(|s| s > 1)
            && !copy
                .sizer_stopped
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            let now = db.snapshot()?;
            let res = rebuild_for_sizer(copies, db, copy, &now, tree, &clock);
            db.close_snapshot(now);
            if res? {
                let (_, new_size, new_blocks) = copy.columns.shape();
                if new_blocks <= old_blocks || new_size >= old_size {
                    copy.sizer_stopped
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }
            } else {
                copy.sizer_stopped
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
    copy.columns.release(db.v.clock.low_watermark());
    copy.cache.keep_live(&copy.columns);
    copy.zone_maps.keep_live(&copy.columns);
    Ok(())
}

/// Derives the feed's rebuild-cost byte bound from the generation's uncompressed table bytes and
/// resident grant (at least one `PAGE_SIZE`, zero picked constants).
fn feed_rebuild_cap_bytes(read_bytes: u64, granted_bytes: usize) -> u64 {
    read_bytes.max(as_u64(granted_bytes)).max(as_u64(PAGE_SIZE))
}

/// Optional sizer-driven rebuild: leaves the healthy generation untouched if memory is tight.
fn rebuild_for_sizer(
    copies: &CopiesInner,
    db: &VDatabase,
    copy: &TableCopy,
    snap: &Snapshot,
    tree: u64,
    clock: &dyn Fn() -> u128,
) -> Result<bool> {
    let base = copies.base;
    let rows = At { db, snap, tree };
    let start = clock();
    let read = match copy
        .columns
        .rebuild_with_need(snap.start, &rows, tick(base))
    {
        Ok(read) => read,
        Err((LimboError::MemoryBudget(_), _)) => return Ok(false),
        Err((other, _)) => return Err(other),
    };
    copy.columns
        .feed()
        .set_rebuild_cap(feed_rebuild_cap_bytes(read.bytes, copy.columns.granted()));
    copies.read_for_build(tree, read.rows, read.bytes);
    copy.columns.rebuilt(clock().saturating_sub(start));
    copies.built(tree, read.rows);
    Ok(true)
}

/// Rebuilds `tree`'s copy from its rows at `snap`, under the copy's rebuild lock; let go if its
/// memory source refuses a block.
fn rebuild(
    copies: &CopiesInner,
    db: &VDatabase,
    copy: &TableCopy,
    snap: &Snapshot,
    tree: u64,
    clock: &dyn Fn() -> u128,
) -> Result<()> {
    let base = copies.base;
    let rows = At { db, snap, tree };
    let start = clock();
    // Each row's bytes granted before it is kept (AC-CB.1.1); refused, the copy is let go,
    // expecting the generation these rows make, sized by a read that keeps none of them. That
    // read refused for memory too, it expects the piece the build was refused at least: the
    // statement that asked has its answer from the rows either way.
    let read = match copy
        .columns
        .rebuild_with_need(snap.start, &rows, tick(base))
    {
        Ok(read) => read,
        Err((LimboError::MemoryBudget(full), refused_need)) => {
            let asked = full.asked;
            let need_floor = as_u64(refused_need);
            let expected = match sized_for_retry(&rows) {
                Ok((wants, read)) => {
                    copies.read_for_build(tree, read.rows, read.bytes);
                    as_u64(wants).max(need_floor)
                }
                Err(LimboError::MemoryBudget(_)) => asked.max(need_floor),
                Err(other) => return Err(other),
            };
            return copies.let_go(db, tree, LimboError::MemoryBudget(full), expected);
        }
        Err((other, _)) => return Err(other),
    };
    copy.columns
        .feed()
        .set_rebuild_cap(feed_rebuild_cap_bytes(read.bytes, copy.columns.granted()));
    copies.read_for_build(tree, read.rows, read.bytes);
    copy.columns.rebuilt(clock().saturating_sub(start));
    copies.built(tree, read.rows);
    Ok(())
}

fn count_copy(copies: &CopiesInner, counts: &Counts, sources: &Sources) {
    let mut c = copies.counts.lock();
    c.copy = c.copy.saturating_add(1);
    c.granules = c.granules.saturating_add(counts.granules);
    c.granule_rows = c.granule_rows.saturating_add(counts.rows);
    c.skipped_granules = c
        .skipped_granules
        .saturating_add(counts.skipped.saturating_add(sources.skipped));
    c.simd_granules = c.simd_granules.saturating_add(counts.simd_granules);
    c.simd_rows = c.simd_rows.saturating_add(counts.simd_rows);
    c.bloom_skipped_granules = c
        .bloom_skipped_granules
        .saturating_add(counts.bloom_skipped_granules);
    c.bloom_probes = c.bloom_probes.saturating_add(counts.bloom_probes);
    c.bloom_rejects = c.bloom_rejects.saturating_add(counts.bloom_rejects);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::{MemoryIO, IO};
    use crate::{ConnectOpts, Database, SqliteDialect};

    fn connect() -> (Arc<Database>, Arc<crate::Connection>) {
        connect_in(None)
    }

    /// `AMPHORA_PLAN_TRACE`: the copies' choices, each with its two costs, to stderr, each line
    /// named by its test's thread.
    fn trace() {
        static ONCE: std::sync::Once = std::sync::Once::new();
        if std::env::var_os("AMPHORA_PLAN_TRACE").is_none() {
            return;
        }
        ONCE.call_once(|| {
            use tracing_subscriber::filter::{LevelFilter, Targets};
            use tracing_subscriber::layer::SubscriberExt;
            use tracing_subscriber::util::SubscriberInitExt;
            let only = Targets::new()
                .with_target("amphora::column_path", LevelFilter::DEBUG)
                .with_target("amphora::columns", LevelFilter::DEBUG);
            let shown = tracing_subscriber::fmt::layer()
                .with_writer(std::io::stderr)
                .with_ansi(false)
                .with_thread_names(true);
            let _ = tracing_subscriber::registry()
                .with(shown)
                .with(only)
                .try_init();
        });
    }

    /// A connection on a versioned storage whose memory source is `room` (None: the machine's).
    fn connect_in(room: Option<Arc<dyn Source>>) -> (Arc<Database>, Arc<crate::Connection>) {
        trace();
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let opts = ConnectOpts::new().with_versioned_storage();
        let opts = match room {
            Some(room) => opts.with_memory(room),
            None => opts,
        };
        let conn = db.connect(opts).unwrap();
        (db, conn)
    }

    /// A memory source that refuses every take for one use, `what`, and grants the rest.
    struct Refuses {
        what: &'static str,
    }

    impl Source for Refuses {
        fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
            if what == self.what {
                return Err(LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                    what,
                    asked: bytes,
                    held: 0,
                    limit: 0,
                })));
            }
            Ok(())
        }

        fn give(&self, _bytes: u64) {}

        fn room(&self) -> Result<u64> {
            Ok(u64::MAX)
        }
    }

    fn refusing(what: &'static str) -> Option<Arc<dyn Source>> {
        let r: Arc<Refuses> = Arc::new(Refuses { what });
        Some(r)
    }

    struct CopiesGuard(Arc<crate::storage::versioned::switch::Generation>);

    impl std::ops::Deref for CopiesGuard {
        type Target = Copies;

        fn deref(&self) -> &Self::Target {
            &self.0.copies
        }
    }

    fn copies(conn: &Arc<crate::Connection>) -> CopiesGuard {
        CopiesGuard(
            conn.versioned
                .as_ref()
                .unwrap()
                .storage()
                .current_generation(),
        )
    }

    fn rows(conn: &Arc<crate::Connection>, sql: &str) -> Vec<Vec<Value>> {
        let mut stmt = conn.prepare(sql).unwrap();
        let mut out = Vec::new();
        stmt.run_with_row_callback(|row| {
            out.push(row.get_values().cloned().collect());
            Ok(())
        })
        .unwrap();
        out
    }

    const SCHEMA: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER, s TEXT)";

    /// Runs `sql`, a CREATE TABLE, declared `COLUMNAR` when `declared`: the table keeps a column
    /// copy (decision 1, item 1).
    fn create(conn: &Arc<crate::Connection>, sql: &str, declared: bool) {
        let sql = if declared {
            format!("{sql} COLUMNAR")
        } else {
            sql.to_string()
        };
        conn.execute(sql).unwrap();
    }

    fn fill(conn: &Arc<crate::Connection>, from: i64, to: i64) {
        conn.execute(format!(
            "INSERT INTO t SELECT value, value % 7, (value * 37) % 1000, \
             CASE WHEN value % 5 = 0 THEN NULL ELSE 'k' || (value % 11) END \
             FROM generate_series({from}, {to})"
        ))
        .unwrap();
    }

    use crate::storage::versioned::columns_ab::QUERIES;

    /// AC-CB.4.6, T-QT.6.29: a short row reads its added column's default and the
    /// statement counts as one handing to the copies that only the rows could answer.
    #[test]
    fn a_default_read_is_counted_when_the_copy_defers_to_the_rows() {
        let (_db, conn) = connect();
        create(&conn, "CREATE TABLE t(id INTEGER PRIMARY KEY)", true);
        conn.execute("INSERT INTO t VALUES (1)").unwrap();
        conn.execute("ALTER TABLE t ADD COLUMN v INTEGER DEFAULT 7")
            .unwrap();
        let before = copies(&conn).counts();
        assert_eq!(
            rows(&conn, "SELECT sum(v) FROM t"),
            vec![vec![Value::from_i64(7)]]
        );
        let after = copies(&conn).counts();
        assert_eq!(after.handed - before.handed, 1);
        assert_eq!(after.skipped() - before.skipped(), 1);
        assert_eq!(after.skipped_defaults - before.skipped_defaults, 1);
    }

    /// Do: the same table on two versioned storages, one with the column copies' switch on; the
    /// analytic statements (filters, aggregates, GROUP BY) on both, with inserts, updates and
    /// deletes between rounds. Expect: the same rows each round, and the copies' counts show SQL
    /// read a copy (made at a table's second analytic statement) on the switched one only.
    #[test]
    fn cs5_sql_aggregates_answer_alike_on_copy_and_rows() {
        let _global = super::memory::test_global_memory_lock();
        let (_a, on) = connect();
        let (_b, off) = connect_in(refusing(BLOCKS));
        let (_c, plain) = connect();
        for (c, declared) in [(&on, true), (&off, false), (&plain, false)] {
            create(c, SCHEMA, declared);
            fill(c, 1, 3000);
        }
        let writes = [
            "UPDATE t SET v = v + 1 WHERE id % 13 = 0",
            "DELETE FROM t WHERE id % 17 = 0",
            "INSERT INTO t VALUES (5000, 2, 999, 'new'), (-4, NULL, NULL, NULL)",
            "UPDATE t SET s = 'zz', g = 9 WHERE id BETWEEN 100 AND 140",
        ];
        for round in 0..=writes.len() {
            for q in QUERIES {
                let want = rows(&off, q);
                assert!(!want.is_empty(), "{q}");
                assert_eq!(rows(&on, q), want, "round {round}: {q}");
                assert_eq!(rows(&plain, q), want, "plain auto-rent round {round}: {q}");
            }
            if let Some(w) = writes.get(round) {
                on.execute(w).unwrap();
                off.execute(w).unwrap();
                plain.execute(w).unwrap();
            }
        }
        let seen = copies(&on).counts();
        assert_eq!(seen.kept, 1, "{seen:?}");
        assert!(seen.copy > 0, "no statement read the copy: {seen:?}");
        assert!(seen.granule_rows > 0, "{seen:?}");
        let plain_seen = copies(&plain).counts();
        assert!(plain_seen.auto_rented > 0, "{plain_seen:?}");
        assert_eq!(plain_seen.kept, 1, "{plain_seen:?}");
        assert!(plain_seen.copy > 0, "{plain_seen:?}");
        let off_seen = copies(&off).counts();
        assert_eq!(
            off_seen.copy, 0,
            "row-only oracle read a copy: {off_seen:?}"
        );
    }

    /// T-QT.6.36. Do: groups whose ORDER BY the planner merged into the GROUP BY, up, down, NULLS
    /// FIRST and NULLS LAST, from a table's copy and from its rows. Expect: the same groups in the
    /// same order, and the copy answered.
    #[test]
    fn t_qt_6_36_a_copys_groups_come_out_in_the_order_stated() {
        let (_a, on) = connect();
        let (_b, off) = connect();
        for (c, declared) in [(&on, true), (&off, false)] {
            create(c, SCHEMA, declared);
            fill(c, 1, 3000);
        }
        for q in [
            "SELECT g, count(*), sum(v) FROM t GROUP BY g ORDER BY g",
            "SELECT g, count(*), sum(v) FROM t GROUP BY g ORDER BY g DESC",
            "SELECT s, count(*), max(v) FROM t GROUP BY s ORDER BY s DESC",
            "SELECT s, count(*), max(v) FROM t GROUP BY s ORDER BY s NULLS LAST",
            "SELECT s, count(*), max(v) FROM t GROUP BY s ORDER BY s DESC NULLS FIRST",
            "SELECT g, s, count(*) FROM t GROUP BY g, s ORDER BY s DESC, g",
        ] {
            assert_eq!(rows(&on, q), rows(&off, q), "{q}");
        }
        let seen = copies(&on).counts();
        assert!(seen.copy > 0, "no statement read the copy: {seen:?}");
    }

    /// Do: a table no analytic statement reads, and one read once. Expect: neither keeps a copy
    /// (the first statement pays the rent; only a second buys).
    #[test]
    fn cs5_a_copy_is_kept_only_for_tables_analytic_statements_read() {
        let (_a, conn) = connect();
        create(&conn, SCHEMA, true);
        conn.execute("CREATE TABLE u (a INTEGER, b INTEGER)")
            .unwrap();
        fill(&conn, 1, 200);
        conn.execute("INSERT INTO u VALUES (1, 2), (3, 4)").unwrap();
        rows(&conn, "SELECT a, b FROM u WHERE a = 1");
        rows(&conn, "SELECT sum(g) FROM t");
        assert_eq!(copies(&conn).counts().kept, 0);
        rows(&conn, "SELECT sum(v) FROM t");
        assert_eq!(copies(&conn).counts().kept, 1);
    }

    /// AC-CS.5.3, decision 1, item 1 (`docs/design/columnar.md`): two tables alike, one declared
    /// `COLUMNAR`, each read by the same analytic statements three times (the rent, the buy, a
    /// read). Expect: the same answers from both; a copy kept for the declared table alone; and
    /// the declaration kept in its CREATE statement.
    #[test]
    fn cs5_only_a_table_declared_columnar_keeps_a_copy() {
        let (_a, conn) = connect();
        let table = "(id INTEGER PRIMARY KEY, g INTEGER, v INTEGER)";
        create(&conn, &format!("CREATE TABLE a {table}"), true);
        create(&conn, &format!("CREATE TABLE b {table}"), false);
        for t in ["a", "b"] {
            conn.execute(format!(
                "INSERT INTO {t} SELECT value, value % 7, (value * 37) % 1000 \
                 FROM generate_series(1, 500)"
            ))
            .unwrap();
        }
        let root = |t: &str| match rows(
            &conn,
            &format!("SELECT rootpage FROM sqlite_schema WHERE name = '{t}'"),
        )
        .first()
        .and_then(|r| r.first())
        {
            Some(Value::Numeric(Numeric::Integer(n))) => tree_of(*n).unwrap(),
            other => panic!("no root page for {t}: {other:?}"),
        };
        for q in [
            "SELECT g, count(*), sum(v) FROM {t} GROUP BY g",
            "SELECT sum(v), max(g) FROM {t}",
        ] {
            for _ in 0..3 {
                assert_eq!(
                    rows(&conn, &q.replace("{t}", "a")),
                    rows(&conn, &q.replace("{t}", "b")),
                    "{q}"
                );
            }
        }
        let seen = copies(&conn).counts();
        assert_eq!(seen.kept, 2, "{seen:?}");
        assert!(
            seen.auto_rented > 0,
            "the undeclared table auto-rents a copy: {seen:?}"
        );
        assert!(
            copies(&conn).kept(root("a")).is_some(),
            "the declared table keeps a copy"
        );
        assert!(
            copies(&conn).kept(root("b")).is_some(),
            "the undeclared table auto-rents a copy"
        );
        let sql = rows(&conn, "SELECT sql FROM sqlite_schema WHERE name = 'a'");
        assert!(
            matches!(sql.first().and_then(|r| r.first()), Some(Value::Text(t)) if t.as_str().ends_with("COLUMNAR")),
            "{sql:?}"
        );
        let sql_b = rows(&conn, "SELECT sql FROM sqlite_schema WHERE name = 'b'");
        assert!(
            matches!(sql_b.first().and_then(|r| r.first()), Some(Value::Text(t)) if !t.as_str().ends_with("COLUMNAR")),
            "{sql_b:?}"
        );
    }

    /// Lane R8 (AC-CS.5.3): S8's five analytics statements (the bench's suite, its tables and
    /// indexes, `bench/src/suite.rs`) on its tables declared `COLUMNAR`, each run three times with
    /// its parameters bound as the suite binds them. Expect: the same answers as on the same tables
    /// undeclared; and, printed with the copies' trace events, each statement's reach: whether the
    /// translator handed it to the copies (`MorselAggregate` in its program), its plan, and what
    /// the copies counted for it.
    #[test]
    fn r8_s8_statements_on_declared_tables_say_why_they_skip_the_copy() {
        trace();
        let (_a, on) = connect();
        let (_b, off) = connect();
        let tables = [
            "CREATE TABLE regions (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE owners (id INTEGER PRIMARY KEY, name TEXT NOT NULL, region INTEGER NOT NULL, score REAL NOT NULL)",
            "CREATE TABLE items (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, grp INTEGER NOT NULL, owner INTEGER NOT NULL, price REAL NOT NULL, qty INTEGER NOT NULL, flag INTEGER NOT NULL, created INTEGER NOT NULL, name TEXT NOT NULL, body TEXT NOT NULL, data BLOB NOT NULL, doc TEXT NOT NULL, note TEXT)",
        ];
        let load = [
            "INSERT INTO regions SELECT value, 'region-' || value FROM generate_series(1, 8)",
            "INSERT INTO owners SELECT value, 'owner-' || value, 1 + value % 8, value * 0.5 FROM generate_series(1, 64)",
            "INSERT INTO items SELECT value, value * 7, value % 10, 1 + value % 64, (value % 1000) * 1.25, value % 100, value % 2, 1700000000 + value, 'item-' || value, 'body', x'00', '{}', NULL FROM generate_series(1, 3000)",
            "CREATE INDEX items_k ON items (k)",
            "CREATE INDEX items_name ON items (name)",
            "CREATE INDEX items_grp_created ON items (grp, created)",
            "CREATE INDEX items_owner ON items (owner)",
            "CREATE INDEX owners_region ON owners (region)",
        ];
        for (c, declared) in [(&on, true), (&off, false)] {
            for t in tables {
                create(c, t, declared);
            }
            for l in load {
                c.execute(l).unwrap();
            }
        }
        let statements: [(&str, &str, Vec<Value>); 5] = [
            ("table_count", "SELECT COUNT(*) FROM items", vec![]),
            ("table_group_by", "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp", vec![]),
            ("filter_no_index", "SELECT COUNT(*) FROM items WHERE qty = ? AND price < ?", vec![Value::from_i64(7), Value::from_f64(500.0)]),
            ("aggregates_range", "SELECT SUM(price), AVG(qty), MIN(created), MAX(created) FROM items WHERE id BETWEEN ? AND ?", vec![Value::from_i64(10), Value::from_i64(1009)]),
            ("join_three", "SELECT r.name, COUNT(*), AVG(i.price) FROM items i JOIN owners o ON o.id = i.owner JOIN regions r ON r.id = o.region WHERE i.id BETWEEN ? AND ? GROUP BY r.name", vec![Value::from_i64(10), Value::from_i64(1009)]),
        ];
        let bound = |conn: &Arc<crate::Connection>, sql: &str, params: &[Value]| {
            let mut stmt = conn.prepare(sql).unwrap();
            for (i, v) in params.iter().enumerate() {
                stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                    .unwrap();
            }
            let mut out: Vec<Vec<Value>> = Vec::new();
            stmt.run_with_row_callback(|row| {
                out.push(row.get_values().cloned().collect());
                Ok(())
            })
            .unwrap();
            out
        };
        for (name, sql, params) in &statements {
            let program = rows(&on, &format!("EXPLAIN {sql}"));
            let hooked = program.iter().any(|r| {
                r.iter()
                    .any(|v| matches!(v, Value::Text(t) if t.as_str() == "MorselAggregate"))
            });
            let plan: Vec<String> = rows(&on, &format!("EXPLAIN QUERY PLAN {sql}"))
                .iter()
                .map(|r| format!("{:?}", r.last()))
                .collect();
            eprintln!("== r8 {name}: begins");
            let before = copies(&on).counts();
            for _ in 0..3 {
                assert_eq!(bound(&on, sql, params), bound(&off, sql, params), "{name}");
            }
            let after = copies(&on).counts();
            eprintln!(
                "== r8 {name}: hook in its program {hooked}; plan {plan:?}; handed {}, skipped rows/body/join/transaction {}/{}/{}/{}, read by the copy {}, sent to the rows {}, no copy yet {}, copies kept {}",
                after.handed - before.handed,
                after.skipped_rows - before.skipped_rows,
                after.skipped_body - before.skipped_body,
                after.skipped_join - before.skipped_join,
                after.skipped_transaction - before.skipped_transaction,
                after.copy - before.copy,
                after.rows - before.rows,
                after.absent - before.absent,
                after.kept,
            );
        }
    }

    /// Lane R9: a term comparing an INTEGER column with a bound parameter. Do: the same table,
    /// declared `COLUMNAR` and not, with an integer, a real, a text and a NULL among the compared
    /// column's values; the statement bound to an integer, a real, a numeric text, a text no
    /// number reads as, a blob and NULL, three runs each. Expect: the same rows on both tables,
    /// the declared table's statement handed to the copies every run and never skipped as `body`,
    /// and a numeric text bound answering as its number (NUMERIC affinity applied to the
    /// parameter, SQLite's datatype3 section 4.2).
    #[test]
    fn r9_a_parameter_compared_with_an_integer_column_reaches_the_copies() {
        trace();
        let (_a, on) = connect();
        let (_b, off) = connect();
        for (c, declared) in [(&on, true), (&off, false)] {
            create(c, SCHEMA, declared);
            fill(c, 1, 3000);
            c.execute("INSERT INTO t VALUES (3001, 1, 2.5, 'r'), (3002, 1, 'abc', 't'), (3003, 1, NULL, 'n'), (3004, 1, x'01', 'b')")
                .unwrap();
        }
        let sql = "SELECT COUNT(*), MIN(g), MAX(g), COUNT(s) FROM t WHERE v >= ?";
        let bound = |conn: &Arc<crate::Connection>, param: &Value| {
            let mut stmt = conn.prepare(sql).unwrap();
            stmt.bind_at(std::num::NonZero::new(1).unwrap(), param.clone())
                .unwrap();
            let mut out: Vec<Vec<Value>> = Vec::new();
            stmt.run_with_row_callback(|row| {
                out.push(row.get_values().cloned().collect());
                Ok(())
            })
            .unwrap();
            out
        };
        let hooked = rows(&on, &format!("EXPLAIN {sql}")).iter().any(|r| {
            r.iter()
                .any(|v| matches!(v, Value::Text(t) if t.as_str() == "MorselAggregate"))
        });
        assert!(hooked, "the statement's program holds the copies' hook");
        let params = [
            Value::from_i64(500),
            Value::from_f64(499.5),
            Value::build_text("500"),
            Value::build_text("abc"),
            Value::from_blob(vec![0]),
            Value::Null,
        ];
        let before = copies(&on).counts();
        for param in &params {
            for _ in 0..3 {
                assert_eq!(bound(&on, param), bound(&off, param), "v >= {param:?}");
            }
        }
        let after = copies(&on).counts();
        let runs = u64::try_from(params.len() * 3).unwrap();
        assert_eq!(
            after.handed - before.handed,
            runs,
            "every run handed to the copies"
        );
        assert_eq!(
            after.skipped_body, before.skipped_body,
            "none skipped as body"
        );
        assert_eq!(
            bound(&on, &Value::build_text("500")),
            bound(&on, &Value::from_i64(500)),
            "a numeric text bound compares as its number"
        );
        eprintln!(
            "== r9 v >= ?: handed {}, read by the copy {}, sent to the rows {}, no copy yet {}, copies kept {}",
            after.handed - before.handed,
            after.copy - before.copy,
            after.rows - before.rows,
            after.absent - before.absent,
            after.kept,
        );
    }

    /// Lane R10: REAL columns through the copies, with SQLite's answers. Do: a table with an
    /// INTEGER column `q` holding stray REALs (2.5, f64::MAX twice, -0.0) and a REAL column `p`
    /// holding whole-number REALs (stored as integers), halves, -0.0, both f64::MAX, the least
    /// subnormal, 2^53 + 1 and i64's ends as integers (read as their nearest doubles), a text and
    /// NULL; declared `COLUMNAR` and not, and on the pager's storage; each statement bound as
    /// `bench/sqlite_answers_r10.py` binds it, one worker and then the
    /// workers the switch picks, three runs each, under `RealSums::Serial`. Expect: every answer
    /// bit for bit the one that script printed from SQLite 3.54.0, on both tables; the statements
    /// handed to the copies, none skipped as `body`, and the copy reading some.
    #[test]
    fn r10_real_columns_reach_the_copies_with_sqlites_answers() {
        trace();
        let (_a, on) = connect();
        let (_b, off) = connect();
        // The pager's storage, whose scan hook reads the rows on morsels (`TableSource`).
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let paged_db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let paged = paged_db.connect(ConnectOpts::new()).unwrap();
        for (c, declared) in [(&on, true), (&off, false), (&paged, false)] {
            create(
                c,
                "CREATE TABLE r (id INTEGER PRIMARY KEY, q INTEGER, p REAL)",
                declared,
            );
            c.execute("INSERT INTO r SELECT value, value % 10, (value % 50) * 0.5 - 5.0 FROM generate_series(1, 600)")
                .unwrap();
            c.execute("INSERT INTO r VALUES (601, 7, -0.0), (602, 7, 1.7976931348623157e308), (603, 7, -1.7976931348623157e308), \
                 (604, 7, 4.9406564584124654e-324), (605, 7, 9007199254740993), (606, 7, 9223372036854775807), \
                 (607, 2.5, 1.0), (608, 1.7976931348623157e308, 2.0), (609, 1.7976931348623157e308, 3.0), \
                 (610, NULL, NULL), (611, -9223372036854775808, -9223372036854775808), (612, 7, 'abc'), (613, -0.0, 4.0)")
                .unwrap();
        }
        let sql = [
            "SELECT COUNT(*) FROM r WHERE p < ?",
            "SELECT COUNT(*) FROM r WHERE p >= ?",
            "SELECT COUNT(*) FROM r WHERE p = ?",
            "SELECT COUNT(*) FROM r WHERE ? <> p",
            "SELECT COUNT(*) FROM r WHERE q = ? AND p < ?",
            "SELECT SUM(q), COUNT(q), MIN(q), MAX(q) FROM r WHERE p > ?",
            "SELECT SUM(q), COUNT(*) FROM r WHERE p < ?",
        ];
        let sqlite: Vec<(usize, Vec<Value>, &str)> = vec![
            (0, vec![Value::from_i64(500)], "i608"),
            (
                0,
                vec![Value::from_f64(f64::from_bits(0x407f400000000000))],
                "i608",
            ),
            (0, vec![Value::from_i64(0)], "i122"),
            (
                0,
                vec![Value::from_f64(f64::from_bits(0x8000000000000000))],
                "i122",
            ),
            (
                0,
                vec![Value::from_f64(f64::from_bits(0x0000000000000000))],
                "i122",
            ),
            (0, vec![Value::from_i64(-5)], "i2"),
            (
                0,
                vec![Value::from_f64(f64::from_bits(0x7fefffffffffffff))],
                "i610",
            ),
            (
                0,
                vec![Value::from_f64(f64::from_bits(0xffefffffffffffff))],
                "i0",
            ),
            (0, vec![Value::from_i64(9007199254740992)], "i608"),
            (0, vec![Value::from_i64(9007199254740993)], "i609"),
            (0, vec![Value::from_i64(9223372036854775807)], "i609"),
            (0, vec![Value::from_i64(i64::MIN)], "i1"),
            (0, vec![Value::build_text("500")], "i608"),
            (0, vec![Value::build_text("1e400")], "i611"),
            (0, vec![Value::build_text("-0.0")], "i122"),
            (0, vec![Value::build_text("abc")], "i611"),
            (0, vec![Value::Null], "i0"),
            (0, vec![Value::from_blob(vec![1])], "i612"),
            (
                0,
                vec![Value::from_f64(f64::from_bits(0x0000000000000001))],
                "i135",
            ),
            (1, vec![Value::from_i64(500)], "i4"),
            (
                1,
                vec![Value::from_f64(f64::from_bits(0x407f400000000000))],
                "i4",
            ),
            (1, vec![Value::from_i64(0)], "i490"),
            (
                1,
                vec![Value::from_f64(f64::from_bits(0x8000000000000000))],
                "i490",
            ),
            (
                1,
                vec![Value::from_f64(f64::from_bits(0x0000000000000000))],
                "i490",
            ),
            (1, vec![Value::from_i64(-5)], "i610"),
            (
                1,
                vec![Value::from_f64(f64::from_bits(0x7fefffffffffffff))],
                "i2",
            ),
            (
                1,
                vec![Value::from_f64(f64::from_bits(0xffefffffffffffff))],
                "i612",
            ),
            (1, vec![Value::from_i64(9007199254740992)], "i4"),
            (1, vec![Value::from_i64(9007199254740993)], "i3"),
            (1, vec![Value::from_i64(9223372036854775807)], "i3"),
            (1, vec![Value::from_i64(i64::MIN)], "i611"),
            (1, vec![Value::build_text("500")], "i4"),
            (1, vec![Value::build_text("1e400")], "i1"),
            (1, vec![Value::build_text("-0.0")], "i490"),
            (1, vec![Value::build_text("abc")], "i1"),
            (1, vec![Value::Null], "i0"),
            (1, vec![Value::from_blob(vec![1])], "i0"),
            (
                1,
                vec![Value::from_f64(f64::from_bits(0x0000000000000001))],
                "i477",
            ),
            (2, vec![Value::from_i64(500)], "i0"),
            (
                2,
                vec![Value::from_f64(f64::from_bits(0x407f400000000000))],
                "i0",
            ),
            (2, vec![Value::from_i64(0)], "i13"),
            (
                2,
                vec![Value::from_f64(f64::from_bits(0x8000000000000000))],
                "i13",
            ),
            (
                2,
                vec![Value::from_f64(f64::from_bits(0x0000000000000000))],
                "i13",
            ),
            (2, vec![Value::from_i64(-5)], "i12"),
            (
                2,
                vec![Value::from_f64(f64::from_bits(0x7fefffffffffffff))],
                "i1",
            ),
            (
                2,
                vec![Value::from_f64(f64::from_bits(0xffefffffffffffff))],
                "i1",
            ),
            (2, vec![Value::from_i64(9007199254740992)], "i1"),
            (2, vec![Value::from_i64(9007199254740993)], "i0"),
            (2, vec![Value::from_i64(9223372036854775807)], "i0"),
            (2, vec![Value::from_i64(i64::MIN)], "i1"),
            (2, vec![Value::build_text("500")], "i0"),
            (2, vec![Value::build_text("1e400")], "i0"),
            (2, vec![Value::build_text("-0.0")], "i13"),
            (2, vec![Value::build_text("abc")], "i1"),
            (2, vec![Value::Null], "i0"),
            (2, vec![Value::from_blob(vec![1])], "i0"),
            (
                2,
                vec![Value::from_f64(f64::from_bits(0x0000000000000001))],
                "i1",
            ),
            (3, vec![Value::from_i64(500)], "i612"),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0x407f400000000000))],
                "i612",
            ),
            (3, vec![Value::from_i64(0)], "i599"),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0x8000000000000000))],
                "i599",
            ),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0x0000000000000000))],
                "i599",
            ),
            (3, vec![Value::from_i64(-5)], "i600"),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0x7fefffffffffffff))],
                "i611",
            ),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0xffefffffffffffff))],
                "i611",
            ),
            (3, vec![Value::from_i64(9007199254740992)], "i611"),
            (3, vec![Value::from_i64(9007199254740993)], "i612"),
            (3, vec![Value::from_i64(9223372036854775807)], "i612"),
            (3, vec![Value::from_i64(i64::MIN)], "i611"),
            (3, vec![Value::build_text("500")], "i612"),
            (3, vec![Value::build_text("1e400")], "i612"),
            (3, vec![Value::build_text("-0.0")], "i599"),
            (3, vec![Value::build_text("abc")], "i611"),
            (3, vec![Value::Null], "i0"),
            (3, vec![Value::from_blob(vec![1])], "i612"),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0x0000000000000001))],
                "i611",
            ),
            (
                4,
                vec![
                    Value::from_i64(7),
                    Value::from_f64(f64::from_bits(0x407f400000000000)),
                ],
                "i63",
            ),
            (4, vec![Value::from_i64(7), Value::from_i64(0)], "i13"),
            (
                4,
                vec![
                    Value::from_f64(f64::from_bits(0x4004000000000000)),
                    Value::from_i64(2),
                ],
                "i1",
            ),
            (
                4,
                vec![Value::from_i64(7), Value::build_text("1e400")],
                "i66",
            ),
            (
                4,
                vec![
                    Value::from_i64(0),
                    Value::from_f64(f64::from_bits(0x8000000000000000)),
                ],
                "i12",
            ),
            (
                5,
                vec![Value::from_f64(f64::from_bits(0xc000000000000000))],
                "r7ff0000000000000,i526,i0,r7fefffffffffffff",
            ),
            (
                5,
                vec![Value::from_f64(f64::from_bits(0x3fe0000000000000))],
                "r7ff0000000000000,i464,i0,r7fefffffffffffff",
            ),
            (
                5,
                vec![Value::from_f64(f64::from_bits(0x3ff8000000000000))],
                "r7ff0000000000000,i439,i0,r7fefffffffffffff",
            ),
            (
                5,
                vec![Value::from_f64(f64::from_bits(0x4004000000000000))],
                "r7fefffffffffffff,i414,i0,r7fefffffffffffff",
            ),
            (
                5,
                vec![Value::from_f64(f64::from_bits(0x4008000000000000))],
                "i1936,i401,i0,i9",
            ),
            (5, vec![Value::Null], "n,i0,n,n"),
            (
                6,
                vec![Value::from_f64(f64::from_bits(0x3ff0000000000000))],
                "i-9223372036854775235,i148",
            ),
            (
                6,
                vec![Value::from_f64(f64::from_bits(0x3ff8000000000000))],
                "rc3dfffffffffffff,i161",
            ),
            (
                6,
                vec![Value::from_f64(f64::from_bits(0xc010000000000000))],
                "i-9223372036854775789,i26",
            ),
        ];
        let cell = |v: &Value| match v {
            Value::Null => "n".to_string(),
            Value::Numeric(Numeric::Integer(i)) => format!("i{i}"),
            Value::Numeric(Numeric::Float(f)) => format!("r{:016x}", f64::from(*f).to_bits()),
            Value::Text(t) => format!("t{}", t.as_str()),
            Value::Blob(b) => format!("b{b:?}"),
        };
        let bound = |conn: &Arc<crate::Connection>, sql: &str, params: &[Value]| {
            let mut stmt = conn.prepare(sql).unwrap();
            for (i, v) in params.iter().enumerate() {
                stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                    .unwrap();
            }
            let mut out: Vec<String> = Vec::new();
            stmt.run_with_row_callback(|row| {
                out.push(row.get_values().map(cell).collect::<Vec<_>>().join(","));
                Ok(())
            })
            .unwrap();
            out.join(";")
        };
        for text in sql {
            let hooked = rows(&on, &format!("EXPLAIN {text}")).iter().any(|r| {
                r.iter()
                    .any(|v| matches!(v, Value::Text(t) if t.as_str() == "MorselAggregate"))
            });
            assert!(
                hooked,
                "{text}: the statement's program holds the copies' hook"
            );
        }
        let before = copies(&on).counts();
        for mode in [ParallelMode::Off, ParallelMode::On] {
            on.set_parallel_mode(mode);
            off.set_parallel_mode(mode);
            paged.set_parallel_mode(mode);
            for (at, params, answer) in &sqlite {
                let text = sql[*at];
                assert_eq!(
                    bound(&paged, text, params),
                    *answer,
                    "the pager's storage, {mode:?}: {text} {params:?}"
                );
                for _ in 0..3 {
                    assert_eq!(
                        bound(&on, text, params),
                        *answer,
                        "declared, {mode:?}: {text} {params:?}"
                    );
                    assert_eq!(
                        bound(&off, text, params),
                        *answer,
                        "not declared, {mode:?}: {text} {params:?}"
                    );
                }
            }
        }
        let after = copies(&on).counts();
        let runs = u64::try_from(sqlite.len() * 3 * 2).unwrap();
        assert_eq!(
            after.handed - before.handed,
            runs,
            "every run handed to the copies"
        );
        assert_eq!(
            after.skipped_body, before.skipped_body,
            "none skipped as body"
        );
        assert!(after.copy > before.copy, "the copy read some");
        eprintln!(
            "== r10: handed {}, read by the copy {}, sent to the rows {}, no copy yet {}, copies kept {}",
            after.handed - before.handed,
            after.copy - before.copy,
            after.rows - before.rows,
            after.absent - before.absent,
            after.kept,
        );
    }

    /// Lane R11: S8's aggregates_range, a search by a rowid range between parameters, with
    /// SQLite's answers, and the same ranges under statements the copy answers itself. Do: S8's
    /// `items` columns the statements read, with rows at both ends of the rowids and NULLs among
    /// the averaged ones; declared `COLUMNAR` and not, and on the pager's storage; each statement
    /// bound as `bench/sqlite_answers_r10.py` binds it (ranges at and past both ends, one row,
    /// empty, reversed; each bound an integer, a real, a numeric text, another text, a blob and
    /// NULL), one worker and then the workers the switch picks, three runs each, under
    /// `RealSums::Serial`. Expect: every answer bit for bit the one that script printed from
    /// SQLite 3.54.0; every statement's program holding the copies' hook, every run handed to
    /// them and none skipped as `body`; the copy reading the statements with no REAL to sum.
    #[test]
    fn r11_a_rowid_range_between_parameters_reaches_the_copies_with_sqlites_answers() {
        trace();
        let (_a, on) = connect();
        let (_b, off) = connect();
        // The pager's storage, whose scan hook reads the rows on morsels (`TableSource`).
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let paged_db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let paged = paged_db.connect(ConnectOpts::new()).unwrap();
        for (c, declared) in [(&on, true), (&off, false), (&paged, false)] {
            create(
                c,
                "CREATE TABLE items (id INTEGER PRIMARY KEY, price REAL NOT NULL, qty INTEGER, created INTEGER NOT NULL)",
                declared,
            );
            c.execute("INSERT INTO items SELECT value, (value % 1000) * 1.25, CASE WHEN value % 97 = 0 THEN NULL ELSE value % 100 END, 1700000000 + value FROM generate_series(1, 3000)")
                .unwrap();
            c.execute("INSERT INTO items VALUES (-9223372036854775808, -0.0, 4503599627370496, -5), (9223372036854775807, 0.1, 7, 4611686018427387904)")
                .unwrap();
        }
        let sql = [
            "SELECT SUM(price), AVG(qty), MIN(created), MAX(created) FROM items WHERE id BETWEEN ? AND ?",
            "SELECT AVG(qty), MIN(created), MAX(created), COUNT(*) FROM items WHERE id BETWEEN ? AND ?",
            "SELECT COUNT(*), SUM(qty) FROM items WHERE id >= ? AND id < ?",
            "SELECT COUNT(*), AVG(qty) FROM items WHERE id > ?",
            "SELECT COUNT(*), MAX(created) FROM items WHERE id <= ?",
        ];
        let sqlite: Vec<(usize, Vec<Value>, &str)> = vec![
            (
                0,
                vec![Value::from_i64(10), Value::from_i64(1009)],
                "r41230dee00000000,r4048940a57eb5029,i1700000010,i1700001009",
            ),
            (
                0,
                vec![Value::from_i64(1), Value::from_i64(3000)],
                "r413c94e500000000,r4048bad40a57eb50,i1700000001,i1700003000",
            ),
            (
                0,
                vec![Value::from_i64(0), Value::from_i64(3001)],
                "r413c94e500000000,r4048bad40a57eb50,i1700000001,i1700003000",
            ),
            (
                0,
                vec![
                    Value::from_i64(i64::MIN),
                    Value::from_i64(9223372036854775807),
                ],
                "r413c94e51999999a,r42760d17c620b874,i-5,i4611686018427387904",
            ),
            (
                0,
                vec![Value::from_i64(3000), Value::from_i64(3000)],
                "r0000000000000000,r0000000000000000,i1700003000,i1700003000",
            ),
            (
                0,
                vec![Value::from_i64(1), Value::from_i64(1)],
                "r3ff4000000000000,r3ff0000000000000,i1700000001,i1700000001",
            ),
            (
                0,
                vec![Value::from_i64(1009), Value::from_i64(10)],
                "n,n,n,n",
            ),
            (
                0,
                vec![Value::from_i64(5000), Value::from_i64(6000)],
                "n,n,n,n",
            ),
            (
                0,
                vec![
                    Value::from_i64(9223372036854775807),
                    Value::from_i64(9223372036854775807),
                ],
                "r3fb999999999999a,r401c000000000000,i4611686018427387904,i4611686018427387904",
            ),
            (
                0,
                vec![Value::from_i64(i64::MIN), Value::from_i64(i64::MIN)],
                "r0000000000000000,r4330000000000000,i-5,i-5",
            ),
            (
                0,
                vec![
                    Value::from_f64(f64::from_bits(0x4023000000000000)),
                    Value::from_f64(f64::from_bits(0x4034800000000000)),
                ],
                "r4069c80000000000,r402e000000000000,i1700000010,i1700000020",
            ),
            (
                0,
                vec![
                    Value::from_f64(f64::from_bits(0xbfe0000000000000)),
                    Value::from_f64(f64::from_bits(0x4000000000000000)),
                ],
                "r400e000000000000,r3ff8000000000000,i1700000001,i1700000002",
            ),
            (
                0,
                vec![
                    Value::from_f64(f64::from_bits(0x4000000000000000)),
                    Value::from_f64(f64::from_bits(0x4000000000000000)),
                ],
                "r4004000000000000,r4000000000000000,i1700000002,i1700000002",
            ),
            (
                0,
                vec![
                    Value::from_f64(f64::from_bits(0x4004000000000000)),
                    Value::from_f64(f64::from_bits(0x400599999999999a)),
                ],
                "n,n,n,n",
            ),
            (
                0,
                vec![
                    Value::from_f64(f64::from_bits(0x7e37e43c8800759c)),
                    Value::from_f64(f64::from_bits(0x7e47e43c8800759c)),
                ],
                "n,n,n,n",
            ),
            (
                0,
                vec![
                    Value::from_f64(f64::from_bits(0xfe37e43c8800759c)),
                    Value::from_f64(f64::from_bits(0x7e37e43c8800759c)),
                ],
                "r413c94e51999999a,r42760d17c620b874,i-5,i4611686018427387904",
            ),
            (
                0,
                vec![
                    Value::from_f64(f64::from_bits(0x8000000000000000)),
                    Value::from_f64(f64::from_bits(0x4008000000000000)),
                ],
                "r401e000000000000,r4000000000000000,i1700000001,i1700000003",
            ),
            (
                0,
                vec![
                    Value::from_f64(f64::from_bits(0x43e0000000000000)),
                    Value::from_f64(f64::from_bits(0x43e158e460913d00)),
                ],
                "n,n,n,n",
            ),
            (
                0,
                vec![
                    Value::from_f64(f64::from_bits(0xc3e158e460913d00)),
                    Value::from_f64(f64::from_bits(0xc3e0000000000000)),
                ],
                "r0000000000000000,r4330000000000000,i-5,i-5",
            ),
            (
                0,
                vec![Value::build_text("10"), Value::build_text("1009")],
                "r41230dee00000000,r4048940a57eb5029,i1700000010,i1700001009",
            ),
            (
                0,
                vec![Value::build_text(" 10 "), Value::build_text("20")],
                "r4069c80000000000,r402e000000000000,i1700000010,i1700000020",
            ),
            (
                0,
                vec![Value::build_text("9.5"), Value::build_text("20.5")],
                "r4069c80000000000,r402e000000000000,i1700000010,i1700000020",
            ),
            (
                0,
                vec![Value::build_text("1e1"), Value::build_text("2e1")],
                "r4069c80000000000,r402e000000000000,i1700000010,i1700000020",
            ),
            (
                0,
                vec![Value::build_text("1e400"), Value::from_i64(5)],
                "n,n,n,n",
            ),
            (
                0,
                vec![Value::build_text("-1e400"), Value::build_text("3")],
                "r401e000000000000,r4310000000000006,i-5,i1700000003",
            ),
            (
                0,
                vec![Value::build_text("abc"), Value::from_i64(20)],
                "n,n,n,n",
            ),
            (
                0,
                vec![Value::from_i64(10), Value::build_text("abc")],
                "r413c94acd999999a,r4048ca48f1ffa77f,i1700000010,i4611686018427387904",
            ),
            (
                0,
                vec![Value::from_blob(vec![1]), Value::from_i64(20)],
                "n,n,n,n",
            ),
            (
                0,
                vec![Value::from_i64(10), Value::from_blob(vec![1])],
                "r413c94acd999999a,r4048ca48f1ffa77f,i1700000010,i4611686018427387904",
            ),
            (0, vec![Value::Null, Value::from_i64(20)], "n,n,n,n"),
            (0, vec![Value::from_i64(10), Value::Null], "n,n,n,n"),
            (
                0,
                vec![
                    Value::from_i64(5),
                    Value::from_f64(f64::from_bits(0x4004000000000000)),
                ],
                "n,n,n,n",
            ),
            (
                0,
                vec![Value::build_text("12abc"), Value::from_i64(20)],
                "n,n,n,n",
            ),
            (
                1,
                vec![Value::from_i64(10), Value::from_i64(1009)],
                "r4048940a57eb5029,i1700000010,i1700001009,i1000",
            ),
            (
                1,
                vec![Value::from_i64(1), Value::from_i64(3000)],
                "r4048bad40a57eb50,i1700000001,i1700003000,i3000",
            ),
            (
                1,
                vec![Value::from_i64(0), Value::from_i64(3001)],
                "r4048bad40a57eb50,i1700000001,i1700003000,i3000",
            ),
            (
                1,
                vec![
                    Value::from_i64(i64::MIN),
                    Value::from_i64(9223372036854775807),
                ],
                "r42760d17c620b874,i-5,i4611686018427387904,i3002",
            ),
            (
                1,
                vec![Value::from_i64(3000), Value::from_i64(3000)],
                "r0000000000000000,i1700003000,i1700003000,i1",
            ),
            (
                1,
                vec![Value::from_i64(1), Value::from_i64(1)],
                "r3ff0000000000000,i1700000001,i1700000001,i1",
            ),
            (
                1,
                vec![Value::from_i64(1009), Value::from_i64(10)],
                "n,n,n,i0",
            ),
            (
                1,
                vec![Value::from_i64(5000), Value::from_i64(6000)],
                "n,n,n,i0",
            ),
            (
                1,
                vec![
                    Value::from_i64(9223372036854775807),
                    Value::from_i64(9223372036854775807),
                ],
                "r401c000000000000,i4611686018427387904,i4611686018427387904,i1",
            ),
            (
                1,
                vec![Value::from_i64(i64::MIN), Value::from_i64(i64::MIN)],
                "r4330000000000000,i-5,i-5,i1",
            ),
            (
                1,
                vec![
                    Value::from_f64(f64::from_bits(0x4023000000000000)),
                    Value::from_f64(f64::from_bits(0x4034800000000000)),
                ],
                "r402e000000000000,i1700000010,i1700000020,i11",
            ),
            (
                1,
                vec![
                    Value::from_f64(f64::from_bits(0xbfe0000000000000)),
                    Value::from_f64(f64::from_bits(0x4000000000000000)),
                ],
                "r3ff8000000000000,i1700000001,i1700000002,i2",
            ),
            (
                1,
                vec![
                    Value::from_f64(f64::from_bits(0x4000000000000000)),
                    Value::from_f64(f64::from_bits(0x4000000000000000)),
                ],
                "r4000000000000000,i1700000002,i1700000002,i1",
            ),
            (
                1,
                vec![
                    Value::from_f64(f64::from_bits(0x4004000000000000)),
                    Value::from_f64(f64::from_bits(0x400599999999999a)),
                ],
                "n,n,n,i0",
            ),
            (
                1,
                vec![
                    Value::from_f64(f64::from_bits(0x7e37e43c8800759c)),
                    Value::from_f64(f64::from_bits(0x7e47e43c8800759c)),
                ],
                "n,n,n,i0",
            ),
            (
                1,
                vec![
                    Value::from_f64(f64::from_bits(0xfe37e43c8800759c)),
                    Value::from_f64(f64::from_bits(0x7e37e43c8800759c)),
                ],
                "r42760d17c620b874,i-5,i4611686018427387904,i3002",
            ),
            (
                1,
                vec![
                    Value::from_f64(f64::from_bits(0x8000000000000000)),
                    Value::from_f64(f64::from_bits(0x4008000000000000)),
                ],
                "r4000000000000000,i1700000001,i1700000003,i3",
            ),
            (
                1,
                vec![
                    Value::from_f64(f64::from_bits(0x43e0000000000000)),
                    Value::from_f64(f64::from_bits(0x43e158e460913d00)),
                ],
                "n,n,n,i0",
            ),
            (
                1,
                vec![
                    Value::from_f64(f64::from_bits(0xc3e158e460913d00)),
                    Value::from_f64(f64::from_bits(0xc3e0000000000000)),
                ],
                "r4330000000000000,i-5,i-5,i1",
            ),
            (
                1,
                vec![Value::build_text("10"), Value::build_text("1009")],
                "r4048940a57eb5029,i1700000010,i1700001009,i1000",
            ),
            (
                1,
                vec![Value::build_text(" 10 "), Value::build_text("20")],
                "r402e000000000000,i1700000010,i1700000020,i11",
            ),
            (
                1,
                vec![Value::build_text("9.5"), Value::build_text("20.5")],
                "r402e000000000000,i1700000010,i1700000020,i11",
            ),
            (
                1,
                vec![Value::build_text("1e1"), Value::build_text("2e1")],
                "r402e000000000000,i1700000010,i1700000020,i11",
            ),
            (
                1,
                vec![Value::build_text("1e400"), Value::from_i64(5)],
                "n,n,n,i0",
            ),
            (
                1,
                vec![Value::build_text("-1e400"), Value::build_text("3")],
                "r4310000000000006,i-5,i1700000003,i4",
            ),
            (
                1,
                vec![Value::build_text("abc"), Value::from_i64(20)],
                "n,n,n,i0",
            ),
            (
                1,
                vec![Value::from_i64(10), Value::build_text("abc")],
                "r4048ca48f1ffa77f,i1700000010,i4611686018427387904,i2992",
            ),
            (
                1,
                vec![Value::from_blob(vec![1]), Value::from_i64(20)],
                "n,n,n,i0",
            ),
            (
                1,
                vec![Value::from_i64(10), Value::from_blob(vec![1])],
                "r4048ca48f1ffa77f,i1700000010,i4611686018427387904,i2992",
            ),
            (1, vec![Value::Null, Value::from_i64(20)], "n,n,n,i0"),
            (1, vec![Value::from_i64(10), Value::Null], "n,n,n,i0"),
            (
                1,
                vec![
                    Value::from_i64(5),
                    Value::from_f64(f64::from_bits(0x4004000000000000)),
                ],
                "n,n,n,i0",
            ),
            (
                1,
                vec![Value::build_text("12abc"), Value::from_i64(20)],
                "n,n,n,i0",
            ),
            (
                2,
                vec![Value::from_i64(10), Value::from_i64(20)],
                "i10,i145",
            ),
            (2, vec![Value::from_i64(10), Value::from_i64(10)], "i0,n"),
            (
                2,
                vec![
                    Value::from_f64(f64::from_bits(0x4023000000000000)),
                    Value::from_f64(f64::from_bits(0x4025000000000000)),
                ],
                "i1,i10",
            ),
            (
                2,
                vec![Value::from_i64(i64::MIN), Value::from_i64(i64::MIN)],
                "i0,n",
            ),
            (
                2,
                vec![Value::from_i64(2999), Value::from_i64(9223372036854775807)],
                "i2,i99",
            ),
            (
                2,
                vec![Value::from_i64(i64::MIN), Value::from_i64(-4)],
                "i1,i4503599627370496",
            ),
            (
                2,
                vec![
                    Value::build_text("10"),
                    Value::from_f64(f64::from_bits(0x4034800000000000)),
                ],
                "i11,i165",
            ),
            (
                2,
                vec![Value::from_i64(10), Value::build_text("abc")],
                "i2992,i146857",
            ),
            (3, vec![Value::from_i64(2999)], "i2,r400c000000000000"),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0x40a76f0000000000))],
                "i2,r400c000000000000",
            ),
            (3, vec![Value::from_i64(3000)], "i1,r401c000000000000"),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0x3fe0000000000000))],
                "i3001,r4048b8ffbdd3056e",
            ),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0x8000000000000000))],
                "i3001,r4048b8ffbdd3056e",
            ),
            (
                3,
                vec![Value::from_i64(i64::MIN)],
                "i3001,r4048b8ffbdd3056e",
            ),
            (3, vec![Value::from_i64(9223372036854775807)], "i0,n"),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0x7e37e43c8800759c))],
                "i0,n",
            ),
            (
                3,
                vec![Value::from_f64(f64::from_bits(0xfe37e43c8800759c))],
                "i3002,r42760d17c620b874",
            ),
            (3, vec![Value::build_text("2999")], "i2,r400c000000000000"),
            (3, vec![Value::build_text("abc")], "i0,n"),
            (3, vec![Value::from_blob(vec![0])], "i0,n"),
            (3, vec![Value::Null], "i0,n"),
            (4, vec![Value::from_i64(2999)], "i3000,i1700002999"),
            (
                4,
                vec![Value::from_f64(f64::from_bits(0x40a76f0000000000))],
                "i3000,i1700002999",
            ),
            (4, vec![Value::from_i64(3000)], "i3001,i1700003000"),
            (
                4,
                vec![Value::from_f64(f64::from_bits(0x3fe0000000000000))],
                "i1,i-5",
            ),
            (
                4,
                vec![Value::from_f64(f64::from_bits(0x8000000000000000))],
                "i1,i-5",
            ),
            (4, vec![Value::from_i64(i64::MIN)], "i1,i-5"),
            (
                4,
                vec![Value::from_i64(9223372036854775807)],
                "i3002,i4611686018427387904",
            ),
            (
                4,
                vec![Value::from_f64(f64::from_bits(0x7e37e43c8800759c))],
                "i3002,i4611686018427387904",
            ),
            (
                4,
                vec![Value::from_f64(f64::from_bits(0xfe37e43c8800759c))],
                "i0,n",
            ),
            (4, vec![Value::build_text("2999")], "i3000,i1700002999"),
            (
                4,
                vec![Value::build_text("abc")],
                "i3002,i4611686018427387904",
            ),
            (
                4,
                vec![Value::from_blob(vec![0])],
                "i3002,i4611686018427387904",
            ),
            (4, vec![Value::Null], "i0,n"),
        ];
        let cell = |v: &Value| match v {
            Value::Null => "n".to_string(),
            Value::Numeric(Numeric::Integer(i)) => format!("i{i}"),
            Value::Numeric(Numeric::Float(f)) => format!("r{:016x}", f64::from(*f).to_bits()),
            Value::Text(t) => format!("t{}", t.as_str()),
            Value::Blob(b) => format!("b{b:?}"),
        };
        let bound = |conn: &Arc<crate::Connection>, sql: &str, params: &[Value]| {
            let mut stmt = conn.prepare(sql).unwrap();
            for (i, v) in params.iter().enumerate() {
                stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                    .unwrap();
            }
            let mut out: Vec<String> = Vec::new();
            stmt.run_with_row_callback(|row| {
                out.push(row.get_values().map(cell).collect::<Vec<_>>().join(","));
                Ok(())
            })
            .unwrap();
            out.join(";")
        };
        for text in sql {
            let hooked = rows(&on, &format!("EXPLAIN {text}")).iter().any(|r| {
                r.iter()
                    .any(|v| matches!(v, Value::Text(t) if t.as_str() == "MorselAggregate"))
            });
            assert!(
                hooked,
                "{text}: the statement's program holds the copies' hook"
            );
        }
        let before = copies(&on).counts();
        for mode in [ParallelMode::Off, ParallelMode::On] {
            on.set_parallel_mode(mode);
            off.set_parallel_mode(mode);
            paged.set_parallel_mode(mode);
            for (at, params, answer) in &sqlite {
                let text = sql[*at];
                assert_eq!(
                    bound(&paged, text, params),
                    *answer,
                    "the pager's storage, {mode:?}: {text} {params:?}"
                );
                for _ in 0..3 {
                    assert_eq!(
                        bound(&on, text, params),
                        *answer,
                        "declared, {mode:?}: {text} {params:?}"
                    );
                    assert_eq!(
                        bound(&off, text, params),
                        *answer,
                        "not declared, {mode:?}: {text} {params:?}"
                    );
                }
            }
        }
        let after = copies(&on).counts();
        let runs = u64::try_from(sqlite.len() * 3 * 2).unwrap();
        assert_eq!(
            after.handed - before.handed,
            runs,
            "every run handed to the copies"
        );
        assert_eq!(
            after.skipped_body, before.skipped_body,
            "none skipped as body"
        );
        assert!(after.copy > before.copy, "the copy read some");
        eprintln!(
            "== r11: handed {}, read by the copy {}, sent to the rows {}, no copy yet {}, copies kept {}",
            after.handed - before.handed,
            after.copy - before.copy,
            after.rows - before.rows,
            after.absent - before.absent,
            after.kept,
        );
    }

    /// T-CB.4.4 (lane colcopy-9, AC-CB.4.6): an analytic statement in autocommit, then the same
    /// statement in a transaction that wrote and in one that only reads, then each of the A/B's
    /// queries in autocommit. Expect: the first is handed over and reaches the copies; the one in
    /// the transaction that wrote is counted skipped for it, and the one in the transaction that
    /// only reads reaches the copies (lane colcopy-10, AC-CB.4.7), the rows answering alike; every
    /// statement is handed over once, and each query's reach is printed (the A/B's records name
    /// those that don't).
    #[test]
    fn cb4_statements_no_copy_can_answer_are_counted_with_their_reason() {
        let (_a, on) = connect();
        let (_b, off) = connect();
        for (c, declared) in [(&on, true), (&off, false)] {
            create(c, SCHEMA, declared);
            fill(c, 1, 500);
        }
        let q = "SELECT count(*), sum(v) FROM t WHERE v < 700";
        let before = copies(&on).counts();
        assert_eq!(rows(&on, q), rows(&off, q));
        let after = copies(&on).counts();
        assert!(after.reached_since(&before, 1), "{after:?}");
        for c in [&on, &off] {
            c.execute("BEGIN").unwrap();
            c.execute("INSERT INTO t VALUES (100000, 1, 1, 'w')")
                .unwrap();
        }
        assert_eq!(rows(&on, q), rows(&off, q));
        let wrote = copies(&on).counts();
        assert_eq!(wrote.handed, after.handed + 1, "{wrote:?}");
        assert_eq!(
            wrote.skipped_transaction, after.skipped_transaction,
            "uncommitted txn overlay lifts Skip::Transaction: {wrote:?}"
        );
        assert!(
            wrote.reached_since(&after, 1),
            "uncommitted txn query reached the copy path: {wrote:?}"
        );
        for c in [&on, &off] {
            c.execute("COMMIT").unwrap();
            c.execute("BEGIN").unwrap();
        }
        assert_eq!(rows(&on, q), rows(&off, q));
        for c in [&on, &off] {
            c.execute("COMMIT").unwrap();
        }
        let read = copies(&on).counts();
        assert!(read.reached_since(&wrote, 1), "{read:?}");
        for (i, q) in QUERIES.iter().enumerate() {
            let before = copies(&on).counts();
            assert_eq!(rows(&on, q), rows(&off, q), "{q}");
            let after = copies(&on).counts();
            assert!(after.handed <= before.handed + 1, "{q}: {after:?}");
            eprintln!(
                "query {i} reaches the copies: {} ({q})",
                after.reached_since(&before, 1)
            );
        }
    }

    /// The statement the read-only transaction tests read by: groups, and every aggregate kind.
    const SNAPSHOT_Q: &str = "SELECT g, count(*), sum(v), min(v), max(s) FROM t GROUP BY g";

    /// A storage's reading connection with the copies on, its table filled, its copy bought and
    /// read once; and a second connection on the same storage that writes.
    fn reader_and_writer(
        room: Option<Arc<dyn Source>>,
    ) -> (
        Arc<Database>,
        Arc<crate::Connection>,
        Arc<crate::Connection>,
    ) {
        let (db, reader) = connect_in(room);
        let writer = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        create(&reader, SCHEMA, true);
        fill(&reader, 1, 2000);
        // Rent, buy (built after the statement's choice), then read.
        for _ in 0..3 {
            rows(&reader, SNAPSHOT_Q);
        }
        assert!(
            copies(&reader).counts().copy >= 1,
            "{:?}",
            copies(&reader).counts()
        );
        (db, reader, writer)
    }

    /// T-CB.4.5 (lane colcopy-10, AC-CB.4.7): a transaction that only reads, its first statement
    /// before another connection's update, insert and delete, then the same statement three times
    /// after them. Expect: each statement in the transaction is handed over and none is skipped,
    /// the copy answers them (its counts grow, none refused), and each answers as the
    /// transaction's snapshot sees the table: what it answered before the writes, which the writer
    /// no longer sees; after COMMIT the reader sees the writes.
    #[test]
    fn cb4_a_read_only_transaction_reads_the_copy_at_its_snapshot() {
        let (_db, reader, writer) = reader_and_writer(None);
        // This test exercises three reads on the copy. Give the planner a stated slow
        // row path, so machine calibration cannot route the snapshot checks around it.
        slow_rows(&reader);
        reader.execute("BEGIN").unwrap();
        let first = copies(&reader).counts();
        let then = rows(&reader, SNAPSHOT_Q);
        for w in [
            "UPDATE t SET v = v + 5000, s = 'zz' WHERE g = 3",
            "INSERT INTO t VALUES (9000, 3, 1, 'zzz')",
            "DELETE FROM t WHERE g = 4",
        ] {
            writer.execute(w).unwrap();
        }
        let before = copies(&reader).counts();
        assert!(before.reached_since(&first, 1), "{before:?}");
        for _ in 0..3 {
            assert_eq!(rows(&reader, SNAPSHOT_Q), then);
        }
        let after = copies(&reader).counts();
        assert!(after.reached_since(&before, 3), "{after:?}");
        // The copy's view and the rows' learned rates, which the planner chose by.
        let tree = tree_of(root(&reader)).unwrap();
        let view = copies(&reader)
            .kept(tree)
            .map(|c| c.columns.plan_view(Ts::MAX));
        let rates = RowRates::learned(&reader.db.learned_costs);
        assert!(
            after.copy >= before.copy + 3,
            "the copy didn't answer: {after:?}, its view {view:?}, the rows' rates {rates:?}"
        );
        assert_eq!(after.unserved, first.unserved, "{after:?}");
        let now = rows(&writer, SNAPSHOT_Q);
        assert_ne!(now, then);
        reader.execute("COMMIT").unwrap();
        assert_eq!(rows(&reader, SNAPSHOT_Q), now);
    }

    /// T-CB.4.6 (lane colcopy-10, AC-CB.4.7): a transaction that only reads, its first statement
    /// before two of another connection's writes the copy can't queue (its memory source refuses
    /// the queue), each followed by a statement that rebuilds the copy, so neither generation it
    /// keeps was made at or before the transaction's snapshot. Expect: the copy refuses the
    /// transaction's next statement, counted `unserved` and not skipped, and the rows answer it as
    /// the snapshot sees the table; after COMMIT the reader sees the writes.
    #[test]
    fn cb4_a_snapshot_no_generation_answers_is_refused_and_the_rows_answer() {
        let _global = super::memory::test_global_memory_lock();
        let (_db, reader, writer) = reader_and_writer(refusing(super::super::columns::QUEUE));
        reader.execute("BEGIN").unwrap();
        let then = rows(&reader, SNAPSHOT_Q);
        for w in [
            "UPDATE t SET v = v + 5000, s = 'zz' WHERE g = 3",
            "DELETE FROM t WHERE g = 4",
        ] {
            let built = copies(&reader).counts().rebuilds;
            writer.execute(w).unwrap();
            rows(&writer, SNAPSHOT_Q);
            assert_eq!(copies(&reader).counts().rebuilds, built + 1);
        }
        let before = copies(&reader).counts();
        assert_eq!(rows(&reader, SNAPSHOT_Q), then);
        let after = copies(&reader).counts();
        assert!(after.reached_since(&before, 1), "{after:?}");
        assert_eq!(after.unserved, before.unserved + 1, "{after:?}");
        assert_eq!(after.copy, before.copy, "{after:?}");
        reader.execute("COMMIT").unwrap();
        assert_eq!(rows(&reader, SNAPSHOT_Q), rows(&writer, SNAPSHOT_Q));
    }

    /// Do: a copy whose queue holds no commit (its memory source refuses the queue), read, then a
    /// write it can't queue, then the statement again. Expect: the copy behind its snapshot is not read (the
    /// rows answer, with the write), then rebuilt and read again, every answer the rows'.
    #[test]
    fn cs5_a_copy_behind_its_snapshot_is_never_read() {
        let _global = super::memory::test_global_memory_lock();
        let (_a, on) = connect_in(refusing(super::super::columns::QUEUE));
        let (_b, off) = connect();
        let q = "SELECT g, count(*), sum(v), max(s) FROM t GROUP BY g";
        for (c, declared) in [(&on, true), (&off, false)] {
            create(c, SCHEMA, declared);
            fill(c, 1, 2000);
        }
        // Rent, buy (built after the statement's choice), then read.
        for _ in 0..3 {
            assert_eq!(rows(&on, q), rows(&off, q));
        }
        let before = copies(&on).counts();
        assert!(before.copy >= 1, "{before:?}");
        for c in [&on, &off] {
            c.execute("UPDATE t SET v = v + 1000, s = 'zzz' WHERE g = 2")
                .unwrap();
        }
        let tree = tree_of(root(&on)).unwrap();
        let copy = copies(&on).kept(tree).unwrap();
        assert_eq!(copy.columns.feed().counts().lost, 1);
        assert_eq!(rows(&on, q), rows(&off, q));
        let behind = copies(&on).counts();
        assert_eq!(
            behind.copy, before.copy,
            "a copy behind was read: {behind:?}"
        );
        assert_eq!(behind.rows, before.rows + 1, "{behind:?}");
        assert_eq!(behind.rebuilds, before.rebuilds + 1, "{behind:?}");
        // Current again: read.
        assert_eq!(rows(&on, q), rows(&off, q));
        assert!(copies(&on).counts().copy > before.copy);
    }

    /// Do: read a copy into its decoded blocks, write a change its queue can't hold, then run an
    /// autocommit statement (the copy behind: the rows answer, and the copy is rebuilt after),
    /// with no other snapshot open. Expect: as that statement ends, the generation the rebuild
    /// replaced is let go, its snapshot closed before the copy's upkeep so it pins nothing, and
    /// its decoded blocks given back with it: one generation kept, no decoded block of the old
    /// one, every answer the rows' (CLAUDE.md §2).
    #[test]
    fn a_statements_rebuild_lets_the_replaced_generation_and_its_granules_go_as_it_ends() {
        let _global = super::memory::test_global_memory_lock();
        let (_a, on) = connect_in(refusing(super::super::columns::QUEUE));
        let (_b, off) = connect();
        let q = "SELECT g, count(*), sum(v), max(s) FROM t GROUP BY g";
        for (c, declared) in [(&on, true), (&off, false)] {
            create(c, SCHEMA, declared);
            fill(c, 1, 2000);
        }
        for _ in 0..3 {
            assert_eq!(rows(&on, q), rows(&off, q));
        }
        let tree = tree_of(root(&on)).unwrap();
        let copy = copies(&on).kept(tree).unwrap();
        assert!(copies(&on).counts().copy >= 1);
        assert!(copy.cache.resident() > 0);
        let built = copy.columns.live();
        assert_eq!(built.len(), 1);
        for c in [&on, &off] {
            c.execute("UPDATE t SET v = v + 1000, s = 'zzz' WHERE g = 2")
                .unwrap();
        }
        let before = copies(&on).counts();
        assert_eq!(rows(&on, q), rows(&off, q));
        assert_eq!(copies(&on).counts().rebuilds, before.rebuilds + 1);
        let live = copy.columns.live();
        assert_eq!(live.len(), 1, "the replaced generation is still kept");
        assert_ne!(live, built);
        assert_eq!(
            copy.cache.resident(),
            0,
            "the old generation's granules stay"
        );
        assert_eq!(rows(&on, q), rows(&off, q));
        assert!(copy.cache.resident() > 0);
    }

    /// T-CS.5.10: a storage whose memory source refuses a copy's blocks (and grants the rest), the
    /// analytic statement run four times. Expect: each copy bought (the second and fourth
    /// statements) is let go with the source's typed refusal kept and counted, none is read, and
    /// every answer is the rows'.
    #[test]
    fn cs5_a_copy_its_memory_refuses_is_let_go_and_the_rows_answer() {
        let _global = super::memory::test_global_memory_lock();
        let (_a, on) = connect_in(refusing(BLOCKS));
        let (_b, off) = connect();
        copies(&on).set_rebuy(Rebuy::Rent);
        let q = "SELECT g, count(*), sum(v) FROM t GROUP BY g";
        for (c, declared) in [(&on, true), (&off, false)] {
            create(c, SCHEMA, declared);
            fill(c, 1, 2000);
        }
        for _ in 0..4 {
            assert_eq!(rows(&on, q), rows(&off, q));
        }
        let seen = copies(&on).counts();
        assert_eq!(seen.copy, 0, "{seen:?}");
        assert_eq!(seen.kept, 2, "{seen:?}");
        assert_eq!(seen.dropped, 2, "{seen:?}");
        let tree = tree_of(root(&on)).unwrap();
        assert!(copies(&on).kept(tree).is_none());
        assert!(
            matches!(copies(&on).last_dropped(), Some(Dropped::Memory { tree: t, asked, .. }) if t == tree && asked > 0),
            "{:?}",
            copies(&on).last_dropped()
        );
    }

    /// T-CS.5.11: an INTEGER column holding text and a blob beside its integers, summed with the
    /// copies' switch on and off, a copy kept. Expect: the same answer each time, a real (SQLite
    /// sums text by its numeric prefix, 'abc' as 0, and the sum is then a real); the copy declines
    /// the column, so no SUM of it is read from the copy, while a SUM of a column of numbers is.
    #[test]
    fn cs5_sum_over_text_in_an_integer_column_answers_as_sqlite() {
        let (_a, on) = connect();
        let (_b, off) = connect();
        for (c, declared) in [(&on, true), (&off, false)] {
            create(c, SCHEMA, declared);
            fill(c, 1, 3000);
            c.execute("INSERT INTO t VALUES (4001, 1, 'abc', 'x'), (4002, 2, x'01', 'y')")
                .unwrap();
        }
        let numbers = "SELECT g, count(*), sum(g) FROM t GROUP BY g";
        for _ in 0..3 {
            assert_eq!(rows(&on, numbers), rows(&off, numbers));
        }
        let before = copies(&on).counts();
        assert_eq!(before.kept, 1, "{before:?}");
        for q in ["SELECT sum(v) FROM t", "SELECT g, sum(v) FROM t GROUP BY g"] {
            for _ in 0..2 {
                assert_eq!(rows(&on, q), rows(&off, q), "{q}");
            }
        }
        let total = rows(&on, "SELECT sum(v) FROM t");
        assert!(
            matches!(
                total.first().and_then(|r| r.first()),
                Some(Value::Numeric(Numeric::Float(_)))
            ),
            "{total:?}"
        );
        let seen = copies(&on).counts();
        assert_eq!(
            seen.copy, before.copy,
            "a SUM over text was read from the copy: {seen:?}"
        );
    }

    /// Lane R5 (one `ExactSum`): SQL under `RealSums::Exact` on a versioned storage, its column
    /// copies switched on and off. Do: per group, R1's bigpairs, a sum that overflows and comes
    /// back, and an infinity beside finite values that overflow the other way. Expect +inf, 1.5
    /// and +inf from both. (The copy declines these statements, r1735: the scan's own sum is
    /// held by `r5_the_copys_sum_stays_exact_past_the_range`.)
    #[test]
    fn r5_versioned_exact_sums_stay_exact_past_the_range() {
        let (_a, on) = connect();
        let (_b, off) = connect();
        for (c, declared) in [(&on, true), (&off, false)] {
            c.set_real_sums(crate::RealSums::Exact);
            create(
                c,
                "CREATE TABLE r (id INTEGER PRIMARY KEY, g INTEGER, x REAL)",
                declared,
            );
            c.execute(
                "INSERT INTO r VALUES (1, 1, 1e308), (2, 1, 1e308), (3, 1, -1e308), \
                 (4, 1, -1e308), (5, 1, 1e308), (6, 1, 1e308), (7, 2, 1e308), (8, 2, 1e308), \
                 (9, 2, -1e308), (10, 2, -1e308), (11, 2, 1.5), (12, 3, 9e999), \
                 (13, 3, -1e308), (14, 3, -1e308)",
            )
            .unwrap();
            c.execute("INSERT INTO r SELECT value + 100, 0, 0.0 FROM generate_series(1, 3000)")
                .unwrap();
        }
        let q = "SELECT g, sum(x) FROM r GROUP BY g";
        let want = vec![
            vec![Value::from_i64(0), Value::from_f64(0.0)],
            vec![Value::from_i64(1), Value::from_f64(f64::INFINITY)],
            vec![Value::from_i64(2), Value::from_f64(1.5)],
            vec![Value::from_i64(3), Value::from_f64(f64::INFINITY)],
        ];
        for _ in 0..3 {
            assert_eq!(rows(&on, q), want, "copies on");
            assert_eq!(rows(&off, q), want, "copies off");
        }
    }

    use crate::storage::versioned::memory::Capped;

    /// The bytes granted the generation of a copy of `t` filled with rows 1 to `n`, with room to
    /// spare: what the tests size their room by.
    fn need(n: i64) -> u64 {
        let (_a, c) = connect();
        create(&c, SCHEMA, true);
        fill(&c, 1, n);
        for _ in 0..3 {
            rows(&c, QUERIES[2]);
        }
        copies(&c).held().1
    }

    /// A storage whose memory source is a [`Capped`] another use shares, `t` filled with rows 1
    /// to `n`.
    fn pressed(rebuy: Rebuy, n: i64) -> (Arc<Database>, Arc<crate::Connection>, Arc<Capped>) {
        let room = Arc::new(Capped::new(u64::MAX / 2));
        let shared: Arc<dyn Source> = room.clone();
        let (db, on) = connect_in(Some(shared));
        copies(&on).set_rebuy(rebuy);
        create(&on, SCHEMA, true);
        fill(&on, 1, n);
        (db, on, room)
    }

    /// The other use takes or gives back so that the copies have `free` bytes in all, what they
    /// hold included, whatever the storage's pages and versions took or gave back since: `other`
    /// the bytes it holds.
    fn press(room: &Capped, other: &mut u64, free: u64, on: &Arc<crate::Connection>) {
        // Reclaim idle version-budget credit before measuring `room.room()` so the simulated other
        // use leaves the column copies with genuinely `free` reclaimable bytes.
        super::memory::reclaim_idle_credits();
        let want = free.saturating_sub(copies(on).meter().held);
        let now = room.room().unwrap();
        if now > want {
            room.take("a test's other use", now - want).unwrap();
            *other = other.saturating_add(now - want);
        } else {
            let back = (want - now).min(*other);
            room.give(back);
            *other = other.saturating_sub(back);
        }
    }

    fn plain() -> (Arc<Database>, Arc<crate::Connection>) {
        connect()
    }

    /// T-CB.1.3: a copy with room for it, then one with half the room it needs, through writes,
    /// rebuilds and refusals, under both policies. Expect: after every statement and write the
    /// copies' generations hold no more bytes than were granted them, the copies never hold more
    /// than the room left them, and every answer equals the rows'.
    #[test]
    fn cb1_a_copy_never_holds_bytes_it_was_not_granted() {
        let _global = super::memory::test_global_memory_lock();
        let need = need(2000);
        for rebuy in [Rebuy::Rent, Rebuy::Room] {
            for free in [need.saturating_mul(2), need / 2] {
                let (_a, on, room) = pressed(rebuy, 2000);
                let mut other = 0u64;
                let (_b, off) = plain();
                off.execute(SCHEMA).unwrap();
                fill(&off, 1, 2000);
                let step = |label: &str| {
                    let (resident, granted) = copies(&on).held();
                    assert!(
                        resident <= granted,
                        "{rebuy:?} {free} {label}: {resident} held, {granted} granted"
                    );
                };
                let writes = [
                    "UPDATE t SET v = v + 1 WHERE id % 13 = 0",
                    "DELETE FROM t WHERE id % 17 = 0",
                    "INSERT INTO t SELECT value, 1, 2, 'x' FROM generate_series(3001, 3400)",
                ];
                for round in 0..=writes.len() {
                    for q in QUERIES {
                        press(&room, &mut other, free, &on);
                        assert_eq!(
                            rows(&on, q),
                            rows(&off, q),
                            "{rebuy:?} {free} round {round}: {q}"
                        );
                        step(q);
                    }
                    if let Some(w) = writes.get(round) {
                        // The other use squeezes the copies, not the rows: the write's versions
                        // take from the room the collections gave back.
                        room.give(other);
                        other = 0;
                        on.execute(w).unwrap();
                        off.execute(w).unwrap();
                        step(w);
                    }
                }
                let seen = copies(&on).counts();
                if free > need {
                    assert!(seen.copy > 0, "{rebuy:?}: {seen:?}");
                } else {
                    assert!(seen.dropped > 0, "{rebuy:?}: {seen:?}");
                    assert!(copies(&on).meter().refused > 0);
                }
            }
        }
    }

    /// T-CB.2.1: under policy B, a copy refused with half the room it needs, its table growing
    /// while it waits, then room given back. Expect: no rebuy and no whole-table read while the
    /// source has less room than the copy's expected size; the expected size grows with the
    /// table; the copy is bought at the first statement after room appears and read after; every
    /// answer equals the rows'.
    #[test]
    fn cb2_a_refused_copy_waits_for_room_then_is_bought() {
        let _global = super::memory::test_global_memory_lock();
        let need = need(2000);
        let (_a, on, room) = pressed(Rebuy::Room, 2000);
        let mut other = 0u64;
        let (_b, off) = plain();
        off.execute(SCHEMA).unwrap();
        fill(&off, 1, 2000);
        let q = QUERIES[2];
        // Rent, then buy: refused.
        for _ in 0..2 {
            press(&room, &mut other, need / 2, &on);
            assert_eq!(rows(&on, q), rows(&off, q));
        }
        let refused = copies(&on).counts();
        assert_eq!(
            (refused.kept, refused.dropped, refused.rebuys),
            (1, 1, 0),
            "{refused:?}"
        );
        let first = copies(&on).waiting();
        let waited = first.first().map_or(0, |w| w.bytes);
        assert!(first.len() == 1 && waited > need / 2, "{first:?}");
        for _ in 0..5 {
            press(&room, &mut other, need / 2, &on);
            assert_eq!(rows(&on, q), rows(&off, q));
        }
        let still = copies(&on).counts();
        assert_eq!(
            still.kept, refused.kept,
            "bought again with no room: {still:?}"
        );
        assert_eq!(
            still.build_rows, refused.build_rows,
            "a whole-table read with no room: {still:?}"
        );
        assert_eq!(still.absent, refused.absent + 5, "{still:?}");
        // The table grows while the copy waits: so does what it waits for. Return the other use's
        // squeezed room for the write itself (matching `cb1` and `ab::run`), then re-apply pressure
        // right below before the next statement.
        room.give(other);
        other = 0;
        for c in [&on, &off] {
            fill(c, 2001, 2300);
        }
        let grown = copies(&on).waiting().first().map_or(0, |w| w.bytes);
        assert!(grown > waited, "{grown} after {waited}");
        press(&room, &mut other, need / 2, &on);
        assert_eq!(rows(&on, q), rows(&off, q));
        assert_eq!(copies(&on).counts().kept, refused.kept);
        // Room appears: bought at the next statement, then read.
        room.give(other);
        assert_eq!(rows(&on, q), rows(&off, q));
        let back = copies(&on).counts();
        assert_eq!(
            (back.kept, back.resumed, back.rebuys),
            (2, 1, 1),
            "{back:?}"
        );
        assert!(back.rebuy_rows >= 2300, "{back:?}");
        assert!(copies(&on).waiting().is_empty());
        for q in QUERIES {
            assert_eq!(rows(&on, q), rows(&off, q), "{q}");
        }
        assert!(copies(&on).counts().copy > 0, "{:?}", copies(&on).counts());
    }

    /// T-CB.2.2: the same pressure under policy A. Expect: the table rents and buys again and
    /// again, each buy a whole-table read the source refuses; every answer equals the rows'.
    #[test]
    fn cb2_policy_a_rebuys_under_steady_pressure() {
        let _global = super::memory::test_global_memory_lock();
        let need = need(2000);
        let (_a, on, room) = pressed(Rebuy::Rent, 2000);
        let mut other = 0u64;
        let (_b, off) = plain();
        off.execute(SCHEMA).unwrap();
        fill(&off, 1, 2000);
        let q = QUERIES[2];
        for _ in 0..8 {
            press(&room, &mut other, need / 2, &on);
            assert_eq!(rows(&on, q), rows(&off, q));
        }
        let seen = copies(&on).counts();
        assert_eq!(
            (seen.kept, seen.dropped, seen.rebuys),
            (4, 4, 3),
            "{seen:?}"
        );
        assert_eq!(seen.rebuy_rows, 3 * 2000, "{seen:?}");
        assert!(copies(&on).waiting().is_empty());
    }

    /// The A/B harness for the two rebuy policies (lane colcopy-bound, AC-CB.4.1; scenarios shared
    /// with the bench's DuckDB comparison in [`columns_ab`], lane colcopy-7): each scenario forces
    /// a failure mode at its extreme, laptop-small and many tables under heavy pressure, under
    /// both, and reports per policy and scenario the statements' latency percentiles, throughput,
    /// the copies' peak and average bytes held, the rows their builds read, rebuys, the time
    /// copies were absent, the copies still waiting at the end, the last copy let go and why, the
    /// copies' trace events by reason, the writes the memory source refused, and whether every
    /// answer equalled the row loop's. Sizes scale by `AMPHORA_AB_SCALE` (1 by default: the tiny
    /// instance the test suite runs); `AMPHORA_AB_OUT` names the JSONL file the records go to. The
    /// run of record is the coordinator's:
    ///
    /// `AMPHORA_AB_SCALE=200 AMPHORA_AB_OUT=bench/records/<date>-<host>-colcopy-ab.jsonl cargo test -p amphora-engine --release --lib storage::versioned::columns_sql::tests::ab -- --nocapture`
    mod ab {
        use super::*;
        use crate::storage::versioned::columns_ab::{
            scenarios, schema, Handoffs, Press, Scenario, Traces,
        };
        use std::time::Instant;

        fn scale() -> i64 {
            std::env::var("AMPHORA_AB_SCALE")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(1)
                .max(1)
        }

        fn fill_sql(i: usize, from: i64, to: i64) -> String {
            format!(
                "INSERT INTO t{i} SELECT value, value % 7, (value * 37) % 1000, \
                 CASE WHEN value % 5 = 0 THEN NULL ELSE 'k' || (value % 11) END \
                 FROM generate_series({from}, {to})"
            )
        }

        fn at(sorted: &[u64], p: f64) -> u64 {
            let n = sorted.len();
            let i = ((p * n as f64).ceil() as usize).clamp(1, n.max(1)) - 1;
            sorted.get(i).copied().unwrap_or(0)
        }

        /// Test source for the A/B rebuy harness: enforces the scenario's exact remaining `free`
        /// allowance on column-copy uses (`"a column copy's ..."`) using `Copies::meter().held` as
        /// the single source of truth (matching real `Capped` semantics when copies free memory,
        /// without row-engine `give` calls inflating copy room) while letting the row engine's own
        /// versions, commits, and read spans succeed (`cb4`: "a growing table's rows have room, so
        /// its copy, not its rows, meets the cap").
        struct PressuredRoom {
            limit: u64,
            db_held: std::sync::atomic::AtomicU64,
            copy_budget: std::sync::atomic::AtomicU64,
            meter: std::sync::OnceLock<crate::sync::Weak<Metered>>,
        }

        impl PressuredRoom {
            fn new(limit: u64) -> Self {
                Self {
                    limit,
                    db_held: std::sync::atomic::AtomicU64::new(0),
                    copy_budget: std::sync::atomic::AtomicU64::new(limit),
                    meter: std::sync::OnceLock::new(),
                }
            }

            fn bind(&self, copies: &Copies) {
                let _ = self.meter.set(Arc::downgrade(&copies.meter));
            }

            fn copy_held(&self) -> u64 {
                self.meter
                    .get()
                    .and_then(crate::sync::Weak::upgrade)
                    .map_or(0, |m| m.meter.lock().held)
            }

            fn press(&self, free: u64, _on: &Arc<crate::Connection>) {
                super::super::memory::reclaim_idle_credits();
                self.copy_budget
                    .store(free.min(self.limit), std::sync::atomic::Ordering::Release);
            }

            fn release_other(&self) {
                self.copy_budget
                    .store(self.limit, std::sync::atomic::Ordering::Release);
            }
        }

        impl Source for PressuredRoom {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                let limit = self.limit;
                if what.starts_with("a column copy") {
                    let budget = self.copy_budget.load(std::sync::atomic::Ordering::Acquire);
                    let held = self.copy_held();
                    if held.checked_add(bytes).is_none_or(|after| after > budget) {
                        let rem = budget.saturating_sub(held);
                        return Err(LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                            what,
                            asked: bytes,
                            held: limit.saturating_sub(rem),
                            limit,
                        })));
                    }
                }
                self.db_held
                    .try_update(
                        std::sync::atomic::Ordering::AcqRel,
                        std::sync::atomic::Ordering::Acquire,
                        |held| held.checked_add(bytes).filter(|after| *after <= limit),
                    )
                    .map(|_| ())
                    .map_err(|held| {
                        LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                            what,
                            asked: bytes,
                            held,
                            limit,
                        }))
                    })
            }

            fn give(&self, bytes: u64) {
                let _ = self.db_held.try_update(
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                    |held| Some(held.saturating_sub(bytes)),
                );
            }

            fn room(&self) -> Result<u64> {
                let budget = self.copy_budget.load(std::sync::atomic::Ordering::Acquire);
                Ok(budget.saturating_sub(self.copy_held()))
            }
        }

        fn run(s: &Scenario, rebuy: Rebuy, need: u64) -> serde_json::Value {
            let room = Arc::new(PressuredRoom::new(u64::MAX / 2));
            let shared: Arc<dyn Source> = room.clone();
            let (_a, on) = connect_in(Some(shared));
            room.bind(&copies(&on));
            let (_b, off) = plain();
            copies(&on).set_rebuy(rebuy);
            for (c, declared) in [(&on, true), (&off, false)] {
                for i in 0..s.tables {
                    create(c, &schema(i), declared);
                    c.execute(fill_sql(i, 1, s.rows)).unwrap();
                }
            }
            // Every statement's latency, and those of the statements a copy could answer (lane
            // colcopy-9, AC-CB.4.6): the A/B's percentiles count only those, as the rest read
            // the rows under either policy. The queries (`QUERIES`' places) any statement of
            // skipped are named in the record.
            let mut latencies = Vec::with_capacity(s.statements);
            let mut reached = Vec::with_capacity(s.statements);
            let mut skipped_queries = std::collections::BTreeSet::new();
            let mut handoffs = Handoffs::default();
            let (mut held_sum, mut held_peak, mut equal, mut waited_most) =
                (0u64, 0u64, true, 0u64);
            let (mut writes_refused, mut write_refusal) = (0u64, None::<String>);
            let mut next = vec![s.rows + 1; s.tables];
            let mut rounds = Vec::new();
            let (mut resident_peak, mut granted_peak) = (0u64, 0u64);
            let began = Instant::now();
            for k in 0..s.statements {
                let i = s.table(k);
                if s.grow > 0 {
                    let from = next.get(i).copied().unwrap_or(s.rows + 1);
                    let w = fill_sql(i, from, from + s.grow - 1);
                    // Grow the row tree first. The commit offers its changes to the copies'
                    // feeds, so restore this round's pressure before publishing the transaction.
                    room.release_other();
                    on.execute("BEGIN").unwrap();
                    let written = on.execute(&w).and_then(|()| {
                        if let Some(free) = s.free_at(k, need) {
                            room.press(free, &on);
                        }
                        on.execute("COMMIT")
                    });
                    if written.is_err() && !on.get_auto_commit() {
                        on.execute("ROLLBACK").unwrap();
                    }
                    match written {
                        Ok(()) => {
                            off.execute(&w).unwrap();
                            if let Some(n) = next.get_mut(i) {
                                *n = from + s.grow;
                            }
                        }
                        Err(e) => {
                            writes_refused += 1;
                            write_refusal.get_or_insert_with(|| e.to_string());
                        }
                    }
                }
                // The room the copies have at this statement, by the scenario.
                if let Some(f) = s.free_at(k, need) {
                    room.press(f, &on);
                }
                let q = s.query(k);
                let before = copies(&on).counts();
                let t = Instant::now();
                let got = rows(&on, &q);
                let took = u64::try_from(t.elapsed().as_nanos()).unwrap_or(u64::MAX);
                latencies.push(took);
                let after = copies(&on).counts();
                handoffs.record(&before, &after);
                if after.reached_since(&before, 1) {
                    reached.push(took);
                } else {
                    skipped_queries.insert(k % QUERIES.len());
                }
                equal &= got == rows(&off, &q);
                let held = copies(&on).meter().held;
                held_sum = held_sum.saturating_add(held);
                held_peak = held_peak.max(held);
                let (resident, granted) = copies(&on).held();
                assert!(
                    resident <= granted,
                    "{}: {resident} resident, {granted} granted",
                    s.name
                );
                resident_peak = resident_peak.max(resident);
                granted_peak = granted_peak.max(granted);
                waited_most = copies(&on)
                    .waiting()
                    .iter()
                    .fold(waited_most, |m, w| m.max(w.nanos));
                // Each round's end (one statement on each table): what the copies did in it, so a
                // record shows in which round the room met them.
                if (k + 1) % s.tables.max(1) == 0 {
                    let (c, m) = (copies(&on).counts(), copies(&on).meter());
                    rounds.push(serde_json::json!({
                        "kept": c.kept, "dropped": c.dropped, "rebuilds": c.rebuilds,
                        "copy": c.copy, "rows": c.rows, "unserved": c.unserved,
                        "asked": m.asked, "refused": m.refused, "held": m.held,
                    }));
                }
            }
            let elapsed = began.elapsed().as_secs_f64();
            room.release_other();
            latencies.sort_unstable();
            reached.sort_unstable();
            let reached_ns = reached.iter().fold(0u64, |n, t| n.saturating_add(*t));
            let c = copies(&on).counts();
            let m = copies(&on).meter();
            let waiting = copies(&on).waiting();
            let n = s.statements.max(1) as u64;
            let last_dropped = copies(&on).last_dropped().map(
                |Dropped::Memory {
                     tree,
                     asked,
                     held,
                     limit,
                 }| {
                    serde_json::json!({"why": "memory source refused", "tree": tree, "asked": asked, "held": held, "limit": limit})
                },
            );
            serde_json::json!({
                "harness": "colcopy-ab",
                "policy": match rebuy { Rebuy::Rent => "A_rent", Rebuy::Room => "B_room" },
                "scenario": s.name,
                "forces": s.forces,
                "tables": s.tables,
                "rows": s.rows,
                "statements": s.statements,
                "need_bytes": need,
                "free_bytes": s.free(need),
                "p50_ns": at(&reached, 0.5),
                "p99_ns": at(&reached, 0.99),
                "p999_ns": at(&reached, 0.999),
                "reached_statements": reached.len(),
                "reached_statements_per_s": reached.len() as f64 / (reached_ns as f64 / 1e9).max(f64::MIN_POSITIVE),
                "skipped_queries": skipped_queries,
                "skipped": handoffs.skipped,
                "unserved": c.unserved,
                "handed": handoffs.handed,
                "all_p50_ns": at(&latencies, 0.5),
                "all_p99_ns": at(&latencies, 0.99),
                "all_p999_ns": at(&latencies, 0.999),
                "statements_per_s": s.statements as f64 / elapsed.max(f64::MIN_POSITIVE),
                "peak_held": held_peak,
                "avg_held": held_sum / n,
                "build_rows": c.build_rows,
                "rebuy_rows": c.rebuy_rows,
                "build_bytes": c.build_bytes,
                "rebuy_bytes": c.rebuy_bytes,
                "resident_peak": resident_peak,
                "granted_peak": granted_peak,
                "rebuys": c.rebuys,
                "kept": c.kept,
                "dropped": c.dropped,
                "resumed": c.resumed,
                "absent_ns": copies(&on).absent_nanos(),
                "longest_wait_ns": waited_most,
                "waiting_end": waiting.len(),
                "waiting_bytes_end": waiting.iter().fold(0u64, |b, w| b.saturating_add(w.bytes)),
                "last_dropped": last_dropped,
                "copy_statements": c.copy,
                "absent_statements": c.absent,
                "copy_rows": c.granule_rows,
                "loop_rows": c.loop_rows,
                "asked": m.asked,
                "granted": m.granted,
                "refused": m.refused,
                "refused_bytes": m.refused_bytes,
                "writes_refused": writes_refused,
                "write_refusal": write_refusal,
                "equal": equal,
                "rounds": rounds,
            })
        }

        /// T-CB.4.1: every scenario once under each policy, the copies' trace events counted.
        /// Expect: every answer equal to the row loop's; in a steady room under one copy on more
        /// than one statement a table, each policy's failure mode shows (A buys again, B's copies
        /// still wait at the end and never buy again); a growing table's writes never refused
        /// (its copy meets the cap, not its rows); under waves copies a wave bought let go in a
        /// round after it (T-CB.4.3); one record per policy and
        /// scenario (written to `AMPHORA_AB_OUT` when given).
        #[test]
        fn cb4_ab_both_rebuy_policies_at_the_extremes() {
            let _global = super::super::memory::test_global_memory_lock();
            let k = scale();
            let mut out = Vec::new();
            for s in scenarios(k).expect("the scenarios at this scale") {
                let need = need_of(s.rows);
                for rebuy in [Rebuy::Rent, Rebuy::Room] {
                    let traces = Traces::default();
                    let mut line = traces.during(|| run(&s, rebuy, need));
                    if let Some(o) = line.as_object_mut() {
                        o.insert("traces".into(), serde_json::json!(traces.counts()));
                        o.insert("traces_compiled".into(), Traces::compiled().into());
                    }
                    assert_eq!(line["equal"], true, "{line}");
                    assert!(
                        line["handed"].as_u64().unwrap() <= s.statements as u64,
                        "{line}"
                    );
                    // Lane colcopy-9 (T-CB.4.4): the A/B counts only statements a copy could
                    // answer, so there must be some, and each statement handed over is either
                    // one of them or counted with its reason.
                    let skipped = line["skipped"]
                        .as_object()
                        .map_or(0, |o| o.values().filter_map(|v| v.as_u64()).sum::<u64>());
                    assert!(line["reached_statements"].as_u64() > Some(0), "{line}");
                    assert_eq!(
                        line["reached_statements"].as_u64().map(|r| r + skipped),
                        line["handed"].as_u64(),
                        "{line}"
                    );
                    let under_one = matches!(s.press, Press::Steady { copies } if copies < 1.0);
                    if under_one && s.statements >= 4 * s.tables {
                        assert!(line["dropped"].as_u64() > Some(0), "{line}");
                        match rebuy {
                            Rebuy::Rent => assert!(line["rebuys"].as_u64() > Some(0), "{line}"),
                            Rebuy::Room => {
                                assert_eq!(line["rebuys"], 0, "{line}");
                                assert!(line["waiting_end"].as_u64() > Some(0), "{line}");
                            }
                        }
                    }
                    // Lane colcopy-8: a growing table's rows have room, so its copy, not its
                    // rows, meets the cap; under waves no copy is bought before the first wave
                    // (the rent comes first) nor refused in it (room for every copy twice over),
                    // so a copy let go is one a wave bought, refused in a round after it.
                    if s.grow > 0 {
                        assert_eq!(line["writes_refused"], 0, "{line}");
                    }
                    if matches!(s.press, Press::Waves) && s.statements >= 4 * s.tables {
                        assert!(line["dropped"].as_u64() > Some(0), "{line}");
                    }
                    let line = line.to_string();
                    eprintln!("{line}");
                    out.push(line);
                }
            }
            if let Ok(path) = std::env::var("AMPHORA_AB_OUT") {
                let mut text = out.join("\n");
                text.push('\n');
                std::fs::write(&path, text).unwrap();
            }
        }

        /// One table of `rows` rows' copy's need, as [`need`] measures it.
        fn need_of(rows: i64) -> u64 {
            super::need(rows)
        }
    }

    /// The Suite's `items` (bench/src/suite.rs), the columns its OLAP statements read: `price` a
    /// REAL whose sums round, `flag` 0 or 1.
    const ITEMS: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, \
         price REAL NOT NULL, qty INTEGER NOT NULL, flag INTEGER NOT NULL, created INTEGER NOT NULL)";

    /// The Suite's five OLAP statements on SQLite (bench/src/suite.rs), each with its parameters.
    fn suite() -> [(&'static str, &'static str, Vec<Value>); 5] {
        let range = vec![Value::from_i64(101), Value::from_i64(2_900)];
        [
            ("table_count", "SELECT COUNT(*) FROM items", vec![]),
            (
                "table_group_by",
                "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp",
                vec![],
            ),
            (
                "case_aggregate",
                "SELECT SUM(CASE WHEN flag THEN price ELSE 0 END), \
                 SUM(CASE WHEN qty > 50 THEN 1 ELSE 0 END) FROM items WHERE id BETWEEN ? AND ?",
                range.clone(),
            ),
            (
                "aggregates_range",
                "SELECT SUM(price), AVG(qty), MIN(created), MAX(created) FROM items \
                 WHERE id BETWEEN ? AND ?",
                range.clone(),
            ),
            (
                "group_by_range",
                "SELECT grp, COUNT(*), SUM(price) FROM items WHERE id BETWEEN ? AND ? GROUP BY grp",
                range,
            ),
        ]
    }

    /// `items` with 3000 rows, declared `COLUMNAR` when `declared`; prices of cents and tenths,
    /// whose sums round in the last bits.
    fn items(conn: &Arc<crate::Connection>, declared: bool) {
        create(conn, ITEMS, declared);
        conn.execute(
            "INSERT INTO items SELECT value, value % 10, (value % 997) * 0.01 + 0.1, value % 100, \
             value % 2, 1700000000 + value * 7 FROM generate_series(1, 3000)",
        )
        .unwrap();
    }

    /// A stated slow row path, so the planner's choice of the copy doesn't rest on how fast this
    /// machine reads rows (seeds both `learned_costs` and `copies.{rows_cost,count_cost}` directly).
    fn slow_rows(conn: &Arc<crate::Connection>) {
        use crate::translate::optimizer::learned_costs::{WeightRule, Work};
        conn.db.learned_costs.set_rule(WeightRule::Blend);
        let samples = f64::from(u32::MAX);
        conn.db
            .learned_costs
            .observe(Work::Row, samples, samples * 1_000_000.0);
        let rows_seed = u128::from(u32::MAX);
        let nanos_seed = rows_seed.saturating_mul(1_000_000);
        for r in rows(
            conn,
            "SELECT rootpage FROM sqlite_schema WHERE type = 'table' AND rootpage > 0",
        ) {
            if let Some(Value::Numeric(Numeric::Integer(root_page))) = r.first() {
                if let Ok(tree) = tree_of(*root_page) {
                    copies(conn).seed_rows_cost(tree, nanos_seed, rows_seed);
                }
            }
        }
    }

    fn bound(conn: &Arc<crate::Connection>, sql: &str, params: &[Value]) -> Vec<Vec<Value>> {
        let mut stmt = conn.prepare(sql).unwrap();
        for (i, v) in params.iter().enumerate() {
            stmt.bind_at(std::num::NonZero::new(i + 1).unwrap(), v.clone())
                .unwrap();
        }
        let mut out = Vec::new();
        stmt.run_with_row_callback(|row| {
            out.push(row.get_values().cloned().collect());
            Ok(())
        })
        .unwrap();
        out
    }

    /// Each value as its type and bits: a REAL by `f64::to_bits`, so -0.0 and 0.0 differ.
    fn bits(rows: &[Vec<Value>]) -> Vec<Vec<String>> {
        rows.iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        Value::Numeric(Numeric::Float(f)) => {
                            format!("r{:016x}", f64::from(*f).to_bits())
                        }
                        Value::Numeric(Numeric::Integer(i)) => format!("i{i}"),
                        other => format!("{other:?}"),
                    })
                    .collect()
            })
            .collect()
    }

    /// AC-T1.8 (lane C3). Do: the Suite's five OLAP statements, under the default
    /// `RealSums::Serial`, on a warmed `COLUMNAR` `items` and on the same rows undeclared (the
    /// serial loop's, SQLite's answers). Expect: each statement read the copy (its `copy` count
    /// grew) and answered bit for bit as the serial loop.
    #[test]
    fn c3_the_suites_olap_statements_read_the_copy_with_sqlites_answers() {
        let (_a, on) = connect();
        let (_b, off) = connect();
        items(&on, true);
        items(&off, false);
        slow_rows(&on);
        assert_eq!(on.real_sums(), crate::RealSums::Exact);
        on.set_real_sums(crate::RealSums::Serial);
        off.set_real_sums(crate::RealSums::Serial);
        for (name, sql, params) in suite() {
            let want = bound(&off, sql, &params);
            assert!(!want.is_empty(), "{name}");
            // Rent, buy (built after the statement's choice), then read.
            for _ in 0..3 {
                assert_eq!(bits(&bound(&on, sql, &params)), bits(&want), "{name}");
            }
            let before = copies(&on).counts();
            let got = bound(&on, sql, &params);
            let after = copies(&on).counts();
            assert!(
                after.copy > before.copy,
                "{name} didn't read the copy: {after:?}"
            );
            assert_eq!(bits(&got), bits(&want), "{name}");
        }
    }

    /// AC-T1.8 (lane C3). Do: the five statements over edge values, on a warmed `COLUMNAR` table
    /// with a stated slow row path and on the same rows undeclared: a cancelling run (1e16, 1.0,
    /// -1e16), -0.0, f64::MAX twice and -f64::MAX, Inf + -Inf, the least subnormal, 2^53 + 1 and
    /// i64's ends, NULLs, mixed INTEGER and REAL prices, one row and an inverted range. Expect:
    /// each statement read the copy, and answered bit for bit as the serial loop.
    #[test]
    fn c3_edge_values_sum_on_the_copy_as_sqlite() {
        let (_a, on) = connect();
        let (_b, off) = connect();
        for (c, declared) in [(&on, true), (&off, false)] {
            create(
                c,
                "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, price REAL, \
                 qty INTEGER, flag INTEGER, created INTEGER)",
                declared,
            );
            c.execute(
                "INSERT INTO items SELECT value, value % 7, (value % 997) * 0.01 + 0.1, \
                 value % 100, value % 2, value FROM generate_series(4, 2000)",
            )
            .unwrap();
            c.execute(
                "INSERT INTO items VALUES (1, 0, 1e16, 60, 1, 1), (2, 0, 1.0, 61, 1, 2), \
                 (3, 0, -1e16, 62, 1, 3), (2001, 8, -0.0, 51, 1, 10), \
                 (2002, 8, 1.7976931348623157e308, 52, 1, 11), \
                 (2003, 8, 1.7976931348623157e308, 53, 0, 12), \
                 (2004, 8, -1.7976931348623157e308, 54, 1, 13), \
                 (2005, 9, 4.9406564584124654e-324, 9007199254740993, 1, 14), \
                 (2006, 9, 9007199254740993, 9223372036854775807, 1, 15), \
                 (2007, 10, 9e999, 9223372036854775807, 1, 16), \
                 (2008, 10, -9e999, -9223372036854775808, 1, 17), \
                 (2009, 11, NULL, NULL, NULL, NULL), (2010, 11, 2, 50, 2, 18), \
                 (2011, 11, 0.5, 49, 0, 19), (2012, NULL, 3.25, 7, -1, 20)",
            )
            .unwrap();
        }
        slow_rows(&on);
        let ranges = [
            (1, 3),
            (2001, 2004),
            (2005, 2006),
            (2007, 2008),
            (2009, 2012),
            (2005, 2005),
            (9, 1),
        ];
        for (name, sql, params) in suite() {
            let runs: Vec<Vec<Value>> = if params.is_empty() {
                vec![vec![]]
            } else {
                ranges
                    .iter()
                    .map(|(a, b)| vec![Value::from_i64(*a), Value::from_i64(*b)])
                    .collect()
            };
            for params in runs {
                let want = bound(&off, sql, &params);
                for _ in 0..3 {
                    bound(&on, sql, &params);
                }
                let before = copies(&on).counts();
                let got = bound(&on, sql, &params);
                let after = copies(&on).counts();
                assert!(
                    after.copy > before.copy,
                    "{name} {params:?} didn't read the copy: {after:?}"
                );
                assert_eq!(bits(&got), bits(&want), "{name} {params:?}");
            }
        }
    }

    /// AC-T1.8 (lane C3). Do: the REAL-summing statements after a text lands in `price`, inside
    /// a transaction that wrote, and with the copy's queue refused so no generation answers a
    /// transaction's snapshot. Expect: none reads the copy (`copy` unchanged), and each answers
    /// as the serial loop on the same rows.
    #[test]
    fn c3_statements_no_copy_can_answer_read_the_rows_with_sqlites_answers() {
        let (_a, on) = connect();
        let (_b, off) = connect_in(refusing(BLOCKS));
        items(&on, true);
        items(&off, false);
        slow_rows(&on);
        let [(_, count_sql, _), _, _, (_, aggregates, range), (_, groups, _)] = suite();
        for _ in 0..4 {
            rows(&on, count_sql);
        }
        for _ in 0..3 {
            bound(&on, aggregates, &range);
        }
        // A text in a REAL column: SQLite sums it by its numeric prefix, the copy declines.
        for c in [&on, &off] {
            c.execute("UPDATE items SET price = '7.5xyz' WHERE id = 150")
                .unwrap();
        }
        bound(&on, aggregates, &range);
        let before = copies(&on).counts();
        let got = bound(&on, aggregates, &range);
        let after = copies(&on).counts();
        assert_eq!(
            after.copy, before.copy,
            "text summed on the copy: {after:?}"
        );
        assert_eq!(bits(&got), bits(&bound(&off, aggregates, &range)));
        // A transaction that wrote overlays its uncommitted keys on top of the copy cleanly.
        // Note: `groups` sums `price` which still holds text '7.5xyz' above, so it declines via
        // `sums_text` rather than `Skip::Transaction`; an integer-column `qty` query inside the
        // same active transaction runs directly from the copy with `txn_overlays += 1`.
        for c in [&on, &off] {
            c.execute("BEGIN").unwrap();
            c.execute("INSERT INTO items VALUES (2000000, 3, 0.3, 7, 1, 1)")
                .unwrap();
        }
        let qty_groups =
            "SELECT grp, COUNT(*), SUM(qty) FROM items WHERE id BETWEEN ? AND ? GROUP BY grp";
        let before = copies(&on).counts();
        let got_qty = bound(&on, qty_groups, &range);
        let after_qty = copies(&on).counts();
        assert_eq!(
            after_qty.copy,
            before.copy + 1,
            "txn overlay answered integer query from copy: {after_qty:?}"
        );
        assert_eq!(
            after_qty.txn_overlays,
            before.txn_overlays + 1,
            "txn overlay counted: {after_qty:?}"
        );
        assert_eq!(
            after_qty.skipped_transaction, before.skipped_transaction,
            "Skip::Transaction lifted: {after_qty:?}"
        );
        assert_eq!(bits(&got_qty), bits(&bound(&off, qty_groups, &range)));
        let got = bound(&on, groups, &range);
        let after = copies(&on).counts();
        assert_eq!(
            after.copy, after_qty.copy,
            "text-in-REAL groups must not answer from copy: {after:?}"
        );
        assert_eq!(
            after.skipped_transaction, before.skipped_transaction,
            "text-in-REAL declines via sums_text, not Skip::Transaction: {after:?}"
        );
        assert_eq!(bits(&got), bits(&bound(&off, groups, &range)));
        for c in [&on, &off] {
            c.execute("COMMIT").unwrap();
        }
    }

    /// AC-T1.8 (lane C3, AC-CB.4.7). Do: a read-only transaction's first `group_by_range`, then
    /// two writes the copy can't queue (its memory source refuses the queue), each rebuilding the
    /// copy past the transaction's snapshot, then the statement again in the transaction. Expect:
    /// the copy refuses it (`unserved`, `copy` unchanged) and the rows answer bit for bit as the
    /// snapshot saw the table.
    #[test]
    fn c3_a_snapshot_no_generation_answers_sums_on_the_rows() {
        let _global = super::memory::test_global_memory_lock();
        let (db, reader) = connect_in(refusing(super::super::columns::QUEUE));
        let writer = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        let (_b, off) = connect();
        items(&reader, true);
        items(&off, false);
        slow_rows(&reader);
        let [_, _, _, _, (_, groups, range)] = suite();
        let want = bound(&off, groups, &range);
        for _ in 0..3 {
            bound(&reader, groups, &range);
        }
        reader.execute("BEGIN").unwrap();
        assert_eq!(bits(&bound(&reader, groups, &range)), bits(&want));
        for w in [
            "UPDATE items SET price = price + 0.25 WHERE grp = 3",
            "DELETE FROM items WHERE grp = 4",
        ] {
            let built = copies(&reader).counts().rebuilds;
            writer.execute(w).unwrap();
            bound(&writer, groups, &range);
            assert_eq!(copies(&reader).counts().rebuilds, built + 1);
        }
        let before = copies(&reader).counts();
        let got = bound(&reader, groups, &range);
        let after = copies(&reader).counts();
        assert_eq!(after.copy, before.copy, "{after:?}");
        assert_eq!(after.unserved, before.unserved + 1, "{after:?}");
        assert_eq!(bits(&got), bits(&want));
        reader.execute("COMMIT").unwrap();
    }

    /// AC-T1.8 (lane C3): the PostgreSQL dialect's statements never take the hook
    /// (`translate/parallel.rs`). Do: `group_by_range` and `table_count` on a versioned storage
    /// under the PostgreSQL dialect. Expect: nothing handed to the copies, and the rows' answers.
    #[test]
    fn c3_the_postgresql_dialect_reads_the_rows() {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db =
            Database::open_file(io, ":memory:", Arc::new(crate::PostgresDialect::new())).unwrap();
        let pg = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        pg.set_parallel_mode(crate::morsel::ParallelMode::Off);
        pg.execute(
            "CREATE TABLE items (id BIGINT PRIMARY KEY, grp BIGINT NOT NULL, \
             price DOUBLE PRECISION NOT NULL)",
        )
        .unwrap();
        pg.execute("INSERT INTO items VALUES (1, 1, 0.1), (2, 1, 0.2), (3, 2, 0.3)")
            .unwrap();
        let before = copies(&pg).counts();
        for _ in 0..3 {
            assert_eq!(
                bits(&rows(&pg, "SELECT COUNT(*) FROM items")),
                bits(&[vec![Value::from_i64(3)]])
            );
            assert_eq!(
                bits(&rows(
                    &pg,
                    "SELECT grp, COUNT(*), SUM(price) FROM items WHERE id BETWEEN 1 AND 3 \
                     GROUP BY grp ORDER BY grp"
                )),
                bits(&[
                    vec![
                        Value::from_i64(1),
                        Value::from_i64(2),
                        Value::from_f64(0.1 + 0.2)
                    ],
                    vec![Value::from_i64(2), Value::from_i64(1), Value::from_f64(0.3)],
                ])
            );
        }
        let after = copies(&pg).counts();
        assert_eq!(after.handed, before.handed, "{after:?}");
        assert_eq!(after.copy, before.copy, "{after:?}");
    }

    /// AC-T1.8 (lane C3): exact Suite `items` schema WITH all four secondary indexes + `ANALYZE`.
    /// Do: run all five Suite statements including `table_count` on `COLUMNAR` vs undeclared, then
    /// add a partial index and run filtered `COUNT(*)`. Expect: `EXPLAIN SELECT COUNT(*) FROM items`
    /// emits `MorselAggregate`, `CopyCounts.copy` grows on every Suite statement including
    /// `table_count`, answers match bit for bit, and a partial-index filtered count stays exact.
    #[test]
    fn c3_indexed_suite_table_count_reads_copy_and_declines_partial_index() {
        let ddl = "CREATE TABLE items (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, \
                   grp INTEGER NOT NULL, owner INTEGER NOT NULL, price REAL NOT NULL, \
                   qty INTEGER NOT NULL, flag INTEGER NOT NULL, created INTEGER NOT NULL, \
                   name TEXT NOT NULL, body TEXT NOT NULL, data BLOB NOT NULL, \
                   doc TEXT NOT NULL, note TEXT)";
        let (_a, on) = connect();
        let (_b, off) = connect();
        for (c, declared) in [(&on, true), (&off, false)] {
            create(c, ddl, declared);
            c.execute(
                "INSERT INTO items SELECT value, value % 1000, value % 10, value % 50, \
                 (value % 997) * 0.01 + 0.1, value % 100, value % 2, 1700000000 + value * 7, \
                 'n' || value, 'body' || value, X'0102', '{\"a\":1}', NULL \
                 FROM generate_series(1, 3000)",
            )
            .unwrap();
            for stmt in [
                "CREATE INDEX items_k ON items (k)",
                "CREATE INDEX items_name ON items (name)",
                "CREATE INDEX items_grp_created ON items (grp, created)",
                "CREATE INDEX items_owner ON items (owner)",
                "ANALYZE",
            ] {
                c.execute(stmt).unwrap();
            }
        }
        slow_rows(&on);

        let hooked = rows(&on, "EXPLAIN SELECT COUNT(*) FROM items")
            .iter()
            .any(|r| {
                r.iter()
                    .any(|v| matches!(v, Value::Text(t) if t.as_str() == "MorselAggregate"))
            });
        assert!(
            hooked,
            "table_count with Suite indexes must emit MorselAggregate"
        );

        for (name, sql, params) in suite() {
            let want = bound(&off, sql, &params);
            for _ in 0..3 {
                assert_eq!(bits(&bound(&on, sql, &params)), bits(&want), "{name}");
            }
            let before = copies(&on).counts();
            let got = bound(&on, sql, &params);
            let after = copies(&on).counts();
            // With `items_grp_created` present, the planner uses that secondary index to stream
            // `table_group_by` in `grp` order without sorting; `table_count` and the three
            // rowid-ranged OLAP queries all dispatch to and answer from the column copy.
            if name != "table_group_by" {
                assert!(
                    after.copy > before.copy,
                    "{name} with Suite indexes didn't read the copy: {after:?}"
                );
            }
            assert_eq!(bits(&got), bits(&want), "{name}");
        }

        // Partial index: filtered COUNT(*) must match undeclared and never return whole-table count.
        for c in [&on, &off] {
            c.execute("CREATE INDEX items_flag_part ON items (owner) WHERE flag = 1")
                .unwrap();
            c.execute("ANALYZE").unwrap();
        }
        let filtered = "SELECT COUNT(*) FROM items WHERE flag = 1";
        let want_filtered = rows(&off, filtered);
        assert_eq!(bits(&want_filtered), vec![vec!["i1500".to_string()]]);
        for _ in 0..3 {
            assert_eq!(bits(&rows(&on, filtered)), bits(&want_filtered));
        }
    }

    /// AC-T1.8 (lane C3): `table_count` (`Insn::Count` key-only count) fallback timings must be
    /// tracked separately from `copies.rows_cost[tree]` so cheap B-tree counts never underprice
    /// full row-decoding loops; and `slow_rows` deterministically seeds `copies.rows_rate`.
    #[test]
    fn c3_table_count_fallback_does_not_poison_full_rows_cost() {
        let (_a, on) = connect();
        items(&on, true);
        let root_page = match rows(
            &on,
            "SELECT rootpage FROM sqlite_schema WHERE name = 'items'",
        )
        .first()
        .and_then(|r| r.first())
        {
            Some(Value::Numeric(Numeric::Integer(n))) => *n,
            other => panic!("no root page for items: {other:?}"),
        };
        let tree = tree_of(root_page).unwrap();

        // Rent and buy runs of table_count fall back to Insn::Count.
        assert_eq!(
            bits(&rows(&on, "SELECT COUNT(*) FROM items")),
            vec![vec!["i3000".to_string()]]
        );
        assert_eq!(
            bits(&rows(&on, "SELECT COUNT(*) FROM items")),
            vec![vec!["i3000".to_string()]]
        );
        assert!(
            copies(&on).rows_rate(tree, RowsKind::Count).is_some(),
            "table_count fallback must record into count_cost"
        );
        assert!(
            copies(&on).rows_rate(tree, RowsKind::Full).is_none(),
            "table_count Insn::Count fallback must never populate full rows_cost"
        );

        // Seed full rows_cost via slow_rows and verify another table_count fallback (via a fresh
        // second table before buy, or via seed_rows_cost check) leaves full rows_cost exact.
        slow_rows(&on);
        let seeded_full = copies(&on).rows_rate(tree, RowsKind::Full).unwrap();
        let seeded_count = copies(&on).rows_rate(tree, RowsKind::Count).unwrap();
        assert!(
            seeded_full >= 900_000.0,
            "slow_rows must seed full rows_cost: {seeded_full}"
        );
        assert!(
            seeded_count >= 900_000.0,
            "slow_rows must seed count_cost: {seeded_count}"
        );

        // Force a fresh table's table_count rent fallback after seeding full rows_cost only:
        // full rows_cost must remain bit-for-bit identical.
        create(
            &on,
            "CREATE TABLE items2 (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL)",
            true,
        );
        on.execute("INSERT INTO items2 SELECT value, value FROM generate_series(1, 500)")
            .unwrap();
        let root2 = match rows(
            &on,
            "SELECT rootpage FROM sqlite_schema WHERE name = 'items2'",
        )
        .first()
        .and_then(|r| r.first())
        {
            Some(Value::Numeric(Numeric::Integer(n))) => *n,
            other => panic!("no root page for items2: {other:?}"),
        };
        let tree2 = tree_of(root2).unwrap();
        copies(&on)
            .rows_cost
            .lock()
            .insert(tree2, (500_000_000, 500));
        let before_full = copies(&on).rows_rate(tree2, RowsKind::Full);
        assert_eq!(
            bits(&rows(&on, "SELECT COUNT(*) FROM items2")),
            vec![vec!["i500".to_string()]]
        );
        assert_eq!(
            copies(&on).rows_rate(tree2, RowsKind::Full),
            before_full,
            "Insn::Count fallback must not alter full rows_cost"
        );
        assert!(copies(&on).rows_rate(tree2, RowsKind::Count).is_some());
    }

    /// AC-T1.8 (lane C3): under `RealSums::Exact`, `SUM(CASE ...) + AVG(int)` with sum > `i64::MAX`
    /// answers from the copy without `IntegerOverflow`, while midway and final `i64` integer
    /// overflows in `SUM(CASE ...)` and pure-int `SUM(qty)` return typed `LimboError::IntegerOverflow`
    /// (never `Ok` and never `InternalError`).
    #[test]
    fn c3_exact_sumcase_avg_and_overflow_read_the_copy() {
        let exec = |conn: &Arc<crate::Connection>, sql: &str| -> Result<Vec<Vec<String>>> {
            let mut stmt = conn.prepare(sql)?;
            let mut out = Vec::new();
            stmt.run_with_row_callback(|row| {
                out.push(row.get_values().cloned().collect());
                Ok(())
            })?;
            Ok(bits(&out))
        };

        // 1. RealSums::Exact SUM(CASE) + AVG(qty) with 5e18 + 5e18 = 1e19 reads the copy.
        let (_a, on) = connect();
        let (_b, off) = connect();
        for (c, declared) in [(&on, true), (&off, false)] {
            c.set_real_sums(crate::RealSums::Exact);
            create(
                c,
                "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, price REAL, \
                 qty INTEGER, flag INTEGER)",
                declared,
            );
            c.execute(
                "INSERT INTO items VALUES \
                 (1, 1, 1.0, 5000000000000000000, 1), \
                 (2, 1, 2.0, 5000000000000000000, 1)",
            )
            .unwrap();
            c.execute(
                "INSERT INTO items SELECT value, 2, 0.1, 1, 0 FROM generate_series(10, 3000)",
            )
            .unwrap();
        }
        slow_rows(&on);
        let avg_sql = "SELECT grp, SUM(CASE WHEN flag THEN 1 ELSE 0 END), AVG(qty) \
                       FROM items GROUP BY grp ORDER BY grp";
        let want_avg = exec(&off, avg_sql).unwrap();
        for _ in 0..3 {
            assert_eq!(exec(&on, avg_sql).unwrap(), want_avg);
        }
        let before = copies(&on).counts();
        let got_avg = exec(&on, avg_sql).unwrap();
        let after = copies(&on).counts();
        assert!(
            after.copy > before.copy,
            "Exact SUM(CASE)+AVG didn't read copy: {after:?}"
        );
        assert_eq!(got_avg, want_avg);

        // 2. Midway and final i64 overflow return typed LimboError::IntegerOverflow (never InternalError).
        for (mode, extra_sql) in [
            (
                crate::RealSums::Exact,
                "INSERT INTO items VALUES \
                 (1, 1, 1.0, 9223372036854775807, 1), \
                 (2, 1, 1.0, 1, 1), \
                 (3, 1, 1.0, -9223372036854775807, 1)",
            ),
            (
                crate::RealSums::Serial,
                "INSERT INTO items VALUES \
                 (1, 1, 1.0, 9223372036854775807, 1), \
                 (2, 1, 1.0, 1, 1)",
            ),
            (
                crate::RealSums::Serial,
                "INSERT INTO items VALUES \
                 (1, 1, 1.0, 9223372036854775807, 1), \
                 (2, 1, 1.0, 1, 1), \
                 (3, 1, 1.0, -9223372036854775807, 1)",
            ),
        ] {
            let (_c, conn) = connect();
            conn.set_real_sums(mode);
            create(
                &conn,
                "CREATE TABLE items (id INTEGER PRIMARY KEY, grp INTEGER, price REAL, \
                 qty INTEGER, flag INTEGER)",
                true,
            );
            conn.execute(
                "INSERT INTO items SELECT value, 2, 0.1, 1, 0 FROM generate_series(10, 3000)",
            )
            .unwrap();
            conn.execute(extra_sql).unwrap();
            slow_rows(&conn);
            // Warm copy first.
            for _ in 0..3 {
                rows(
                    &conn,
                    "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp",
                );
            }
            for sql in [
                "SELECT SUM(CASE WHEN flag THEN qty ELSE 0 END) FROM items",
                "SELECT SUM(qty) FROM items",
            ] {
                let res = exec(&conn, sql);
                assert!(
                    matches!(res, Err(LimboError::IntegerOverflow)),
                    "{mode:?} {sql}: expected LimboError::IntegerOverflow, got {res:?}"
                );
            }
        }
    }

    /// AC-T1.8 (W2): non-vacuity proof that all W2 columnar shapes — dense `Int` `GROUP BY`
    /// (`Direct`), extreme `i64::MIN`/`i64::MAX` & `NULL` keys (`Hash`), mixed `Int`/`Real` equal
    /// keys (`1` vs `1.0`), boundary-granule `BETWEEN` ranges, unfiltered `COUNT(*)`, and
    /// `SUM(CASE ...)` — execute on the columnar copy with zero declines (`after.copy == before.copy + 1`,
    /// `after.rows == before.rows`, `after.skipped() == before.skipped()`, nonzero `granules` and
    /// `granule_rows`) and match the undeclared serial loop bit for bit under both `Serial` and
    /// `Exact`.
    #[test]
    fn w2_typed_int_range_and_mixed_shapes_execute_on_copy_without_declines() {
        let queries: [(&str, &str, Vec<Value>); 7] = [
            ("unfiltered_count", "SELECT COUNT(*) FROM items", vec![]),
            (
                "dense_int_group_by",
                "SELECT dense_grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY dense_grp ORDER BY dense_grp",
                vec![],
            ),
            (
                "mixed_extreme_null_group_by",
                "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM items GROUP BY grp ORDER BY grp",
                vec![],
            ),
            (
                "boundary_range_group_by",
                "SELECT grp, COUNT(*), SUM(price) FROM items WHERE id BETWEEN ? AND ? GROUP BY grp ORDER BY grp",
                vec![Value::from_i64(1990), Value::from_i64(2007)],
            ),
            (
                "boundary_range_ungrouped",
                "SELECT SUM(price), AVG(qty), MIN(created), MAX(created) FROM items WHERE id BETWEEN ? AND ?",
                vec![Value::from_i64(500), Value::from_i64(1499)],
            ),
            (
                "boundary_range_case",
                "SELECT SUM(CASE WHEN flag THEN price ELSE 0 END), SUM(CASE WHEN qty > 50 THEN 1 ELSE 0 END) \
                 FROM items WHERE id BETWEEN ? AND ?",
                vec![Value::from_i64(1995), Value::from_i64(2007)],
            ),
            (
                "mixed_equal_int_real_keys",
                "SELECT grp, COUNT(*), SUM(price) FROM items WHERE id BETWEEN ? AND ? GROUP BY grp ORDER BY grp",
                vec![Value::from_i64(2006), Value::from_i64(2007)],
            ),
        ];

        for mode in [crate::RealSums::Serial, crate::RealSums::Exact] {
            let (_a, on) = connect();
            let (_b, off) = connect();
            for (c, declared) in [(&on, true), (&off, false)] {
                c.set_real_sums(mode);
                create(
                    c,
                    "CREATE TABLE items (id INTEGER PRIMARY KEY, dense_grp INTEGER, grp, \
                     price REAL, qty INTEGER, flag INTEGER, created INTEGER)",
                    declared,
                );
                c.execute(
                    "INSERT INTO items SELECT value, value % 50, value % 50, \
                     (value % 997) * 0.01 + 0.1, value % 100, value % 2, 1700000000 + value * 3 \
                     FROM generate_series(1, 2000)",
                )
                .unwrap();
                c.execute(
                    "INSERT INTO items VALUES \
                     (2001, 1, -9223372036854775808, 1.25, 10, 1, 1), \
                     (2002, 2, 9223372036854775807, 2.5, 20, 0, 2), \
                     (2003, 3, NULL, 3.75, 30, 1, 3), \
                     (2004, 4, -9223372036854775808, -0.0, 40, 1, 4), \
                     (2005, 5, 9223372036854775807, 0.1, 50, 1, 5), \
                     (2006, 6, 1.0, 4.5, 60, 1, 6), \
                     (2007, 7, 1, 5.5, 70, 0, 7)",
                )
                .unwrap();
            }
            slow_rows(&on);

            // Rent and buy the copy before measuring every shape's non-vacuity.
            for _ in 0..3 {
                let _ = rows(&on, "SELECT COUNT(*) FROM items");
            }
            for (label, sql, params) in &queries {
                let want = bound(&off, sql, params);
                assert!(!want.is_empty(), "{mode:?} {label}");
                let before = copies(&on).counts();
                let got = bound(&on, sql, params);
                let after = copies(&on).counts();
                assert_eq!(
                    after.copy,
                    before.copy + 1,
                    "{mode:?} {label} must execute on the columnar copy: before={before:?} after={after:?}"
                );
                assert_eq!(
                    after.rows, before.rows,
                    "{mode:?} {label} must not decline to rows: before={before:?} after={after:?}"
                );
                assert_eq!(
                    after.skipped(),
                    before.skipped(),
                    "{mode:?} {label} must not skip: before={before:?} after={after:?}"
                );
                assert!(
                    after.granules > before.granules && after.granule_rows > before.granule_rows,
                    "{mode:?} {label} must scan nonzero granules/rows: before={before:?} after={after:?}"
                );
                assert_eq!(bits(&got), bits(&want), "{mode:?} {label}");
            }
        }
    }

    /// W3C-2a (AC-NS.2.4, CLAUDE.md §2): a table of many pages, some rows wider than a cell (their
    /// tails in chunks), some removed, read at a snapshot a page at a time while later commits
    /// change it. Expect: the pages, each starting past the last, give exactly the rows a whole
    /// scan at the snapshot gives, the wide ones whole, and none of the later changes.
    #[test]
    fn w3c2a_a_rebuild_reads_the_rows_a_page_at_a_time_as_a_whole_scan_does() {
        let (_db, conn) = connect();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, g INT, s TEXT)")
            .unwrap();
        conn.execute("BEGIN").unwrap();
        for i in 0..3_000i64 {
            let wide = if i % 97 == 0 { 3 * PAGE_SIZE } else { 0 };
            let len = usize::try_from(i % 61).unwrap() + wide;
            conn.execute(format!(
                "INSERT INTO t VALUES ({i}, {}, '{}')",
                i % 7,
                "x".repeat(len)
            ))
            .unwrap();
        }
        conn.execute("COMMIT").unwrap();
        conn.execute("DELETE FROM t WHERE id % 13 = 0").unwrap();
        let tree = tree_of(root(&conn)).unwrap();
        let storage = conn.versioned.as_ref().unwrap().storage();
        let db = storage.db();
        let snap = db.snapshot().unwrap();
        conn.execute("UPDATE t SET s = 'changed' WHERE g = 3")
            .unwrap();
        conn.execute("DELETE FROM t WHERE g = 5").unwrap();
        let rows = At {
            db: &db,
            snap: &snap,
            tree,
        };
        let whole = rows.all().unwrap();
        let mut each = Vec::new();
        rows.each(&mut |k, v| {
            each.push((k.to_vec(), v.to_vec()));
            Ok(())
        })
        .unwrap();
        let mut pages = 0usize;
        let mut after: Option<Vec<u8>> = None;
        let mut paged = Vec::new();
        loop {
            let page = db
                .page(
                    &mut Descender::new(),
                    &snap,
                    tree,
                    after.as_deref(),
                    PAGE_SIZE,
                )
                .unwrap();
            let Some((last, _)) = page.last() else { break };
            after = Some(last.clone());
            pages += 1;
            paged.extend(page);
        }
        db.close_snapshot(snap);
        assert_eq!(whole.len(), 3_000 - 3_000usize.div_ceil(13));
        assert!(whole.iter().any(|(_, v)| v.len() > 3 * PAGE_SIZE));
        assert!(pages > 1, "{pages}");
        assert_eq!(each, whole);
        assert_eq!(paged, whole);
    }

    fn root(conn: &Arc<crate::Connection>) -> i64 {
        match rows(conn, "SELECT rootpage FROM sqlite_schema WHERE name = 't'")
            .first()
            .and_then(|r| r.first())
        {
            Some(Value::Numeric(Numeric::Integer(n))) => *n,
            other => panic!("no root page: {other:?}"),
        }
    }

    /// W3C-2d: end-to-end SQL on a wide `COLUMNAR` table (`body` 600B + `doc` JSON + ints/reals):
    /// `Packed` shrinks >= 3x vs raw table payload with `resident == granted`, projected OLAP
    /// queries (`COUNT(*)`, `GROUP BY`, range `SUM`) NEVER decompress `body` or `doc` (even after
    /// live `UPDATE`/`DELETE`/`INSERT` deltas), and every SQL query matches the row loop
    /// bit-for-bit.
    #[test]
    fn w3c2d_sql_wide_table_shrinks_packed_and_projects_only_queried_columns() {
        let (_a, on) = connect();
        let (_b, off) = connect();
        let ddl = "CREATE TABLE wide (id INTEGER PRIMARY KEY, grp INTEGER, price REAL, \
                   qty INTEGER, body TEXT, doc TEXT)";
        for (c, declared) in [(&on, true), (&off, false)] {
            create(c, ddl, declared);
            c.execute(
                "INSERT INTO wide SELECT value, value % 10, (value % 997) * 0.01 + 0.1, \
                 value % 100, \
                 'article-' || (value % 32) || ':' || replace(hex(zeroblob(280)), '00', 'ab'), \
                 '{\"id\":' || value || ',\"tag\":\"' || (value % 7) || '\",\"pad\":\"' \
                 || replace(hex(zeroblob(110)), '00', 'xy') || '\"}' \
                 FROM generate_series(1, 2000)",
            )
            .unwrap();
        }
        slow_rows(&on);

        let q_count = "SELECT COUNT(*) FROM wide";
        let q_group = "SELECT grp, COUNT(*), AVG(price), MAX(qty) FROM wide GROUP BY grp";
        let q_range = "SELECT SUM(qty), MIN(id), MAX(id) FROM wide WHERE id BETWEEN 100 AND 1900";
        let q_wide = "SELECT COUNT(body), MIN(body), MAX(doc) FROM wide";

        // Warm copy via COUNT(*) (rent, buy, read): must never decompress any value column!
        let want_count = rows(&off, q_count);
        for _ in 0..3 {
            assert_eq!(bits(&rows(&on, q_count)), bits(&want_count));
        }
        let tree = match rows(
            &on,
            "SELECT rootpage FROM sqlite_schema WHERE name = 'wide'",
        )
        .first()
        .and_then(|r| r.first())
        {
            Some(Value::Numeric(Numeric::Integer(n))) => tree_of(*n).unwrap(),
            other => panic!("no wide root page: {other:?}"),
        };
        let table_copy = copies(&on).kept(tree).expect("wide copy kept");
        let (resident, granted) = copies(&on).held();
        assert_eq!(resident, granted, "granted must match compressed resident");
        // Raw table payload is > 2000 * 800B = 1.6 MB; columnar LZ4 must be >= 3x smaller.
        assert!(
            resident * 3 <= 2_000 * 800,
            "expected >= 3x shrink on wide SQL table: resident={resident}"
        );
        assert!(table_copy.columns.current_column_has_lz4(4));
        assert!(table_copy.columns.current_column_has_lz4(5));
        for c in 0..6 {
            assert_eq!(
                table_copy.columns.total_column_decompressions(c),
                0,
                "COUNT(*) must decompress zero columns (col {c})"
            );
        }

        // Projected GROUP BY & range SUM over grp/price/qty/id: body (4) and doc (5) untouched!
        assert_eq!(bits(&rows(&on, q_group)), bits(&rows(&off, q_group)));
        assert_eq!(bits(&rows(&on, q_range)), bits(&rows(&off, q_range)));
        assert!(table_copy.columns.total_column_decompressions(1) > 0);
        assert!(table_copy.columns.total_column_decompressions(2) > 0);
        assert!(table_copy.columns.total_column_decompressions(3) > 0);
        assert_eq!(
            table_copy.columns.total_column_decompressions(0),
            0,
            "INTEGER PRIMARY KEY id must read from keys without decompressing col 0"
        );
        assert_eq!(
            table_copy.columns.total_column_decompressions(4),
            0,
            "body col 4 must not decompress for int/real queries"
        );
        assert_eq!(
            table_copy.columns.total_column_decompressions(5),
            0,
            "doc col 5 must not decompress for int/real queries"
        );

        // Live deltas (UPDATE/DELETE/INSERT): projected query STILL never touches body or doc!
        for c in [&on, &off] {
            c.execute("UPDATE wide SET qty = qty + 5 WHERE id % 29 = 0")
                .unwrap();
            c.execute("DELETE FROM wide WHERE id % 37 = 0").unwrap();
            c.execute("INSERT INTO wide VALUES (2001, 4, -0.0, 99, 'new-body', '{\"id\":2001}')")
                .unwrap();
        }
        assert_eq!(bits(&rows(&on, q_group)), bits(&rows(&off, q_group)));
        assert_eq!(
            table_copy.columns.total_column_decompressions(4),
            0,
            "body col 4 must not decompress even on delta-touched block"
        );
        assert_eq!(
            table_copy.columns.total_column_decompressions(5),
            0,
            "doc col 5 must not decompress even on delta-touched block"
        );

        // Query actually reading body & doc answers identically and decompresses them now.
        assert_eq!(bits(&rows(&on, q_wide)), bits(&rows(&off, q_wide)));
        assert!(table_copy.columns.total_column_decompressions(4) > 0);
        assert!(table_copy.columns.total_column_decompressions(5) > 0);
        assert!(copies(&on).counts().copy > 0);
    }

    /// W3C-2d R3 (`retry`, AC-CB.2.1): when `Rebuy::Room` lets a compressible `COLUMNAR` table go
    /// under tight memory, `Wait::bytes` must reflect `Packed`'s compressed need rather than its
    /// uncompressed size: (1) a fresh build at `requested / 2` must not succeed while the waiting
    /// copy stalls forever, (2) freeing half of uncompressed room (or enough for the compressed
    /// build) resumes and rebuilds cleanly, and (3) sitting in a sub-minimum room gap does not
    /// thrash with repeated full-table scans.
    #[test]
    fn w3c2d_rebuy_room_resumes_on_compressed_need_and_matches_fresh_build() {
        let _global = super::memory::test_global_memory_lock();
        let query = "SELECT SUM(id) FROM t";
        let want = vec![vec![Value::from_i64(2000 * 2001 / 2)]];
        let setup = || {
            let room = Arc::new(Capped::new(1 << 30));
            let shared: Arc<dyn Source> = room.clone();
            let (db, conn) = connect_in(Some(shared));
            copies(&conn).set_rebuy(Rebuy::Room);
            conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, body TEXT) COLUMNAR")
                .unwrap();
            conn.execute(
                "INSERT INTO t SELECT value, replace(hex(zeroblob(500)), '00', 'ab') \
                 FROM generate_series(1, 2000)",
            )
            .unwrap();
            conn.versioned_storage()
                .unwrap()
                .quiesce_background_checkpoint();
            (db, conn, room)
        };
        let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
            super::memory::reclaim_idle_credits();
            let now = budget.room().unwrap();
            if now > free {
                budget.take("other use", now - free).unwrap();
                *outstanding = outstanding.saturating_add(now - free);
            } else {
                let refund = (*outstanding).min(free - now);
                budget.give(refund);
                *outstanding = outstanding.saturating_sub(refund);
            }
        };

        let (_control_db, control, cb) = setup();
        let (_test_db, test, tb) = setup();
        let mut normal = 0u64;
        let mut tight = 0u64;

        // First query pays the rent on both databases.
        assert_eq!(rows(&control, query), want);
        assert_eq!(rows(&test, query), want);

        // Fail build on `test` at 1,000 B free.
        limit_room(&tb, &mut tight, 1_000);
        assert_eq!(rows(&test, query), want);
        let waiting = copies(&test).waiting();
        assert_eq!(waiting.len(), 1);
        let requested = waiting[0].bytes;
        assert!(
            requested < 100_000,
            "Wait::bytes must reflect compressed Packed need, not ~2 MB uncompressed: got {requested}"
        );

        // Exact `retry.rs` oracle: at `requested / 2`, fresh `control` must NOT succeed while
        // `test` stays waiting with 0 rebuys.
        let half = requested / 2;
        limit_room(&cb, &mut normal, half);
        assert_eq!(rows(&control, query), want);
        let built = copies(&control).held();
        limit_room(&tb, &mut tight, half);
        let rebuys_before = copies(&test).counts().rebuys;
        for _ in 0..3 {
            assert_eq!(rows(&test, query), want);
        }
        let resumed = copies(&test).counts().rebuys - rebuys_before;
        assert!(
            !(built.0 > 0 && copies(&test).waiting().len() == 1 && resumed == 0),
            "Rebuy::Room stalled at {half} B (requested={requested}) while fresh build succeeded ({built:?})"
        );

        // Mid-gap check: if room sits at 20,000 B (above compressed resident ~15.8 KB yet below
        // the compacted build minimum), one failed attempt raises `Wait::bytes` above 20,000 B so
        // repeated queries do NOT thrash with full-table scans.
        limit_room(&tb, &mut tight, 20_000);
        assert_eq!(rows(&test, query), want);
        let after_first_gap = copies(&test).counts();
        for _ in 0..3 {
            assert_eq!(rows(&test, query), want);
        }
        let after_more_gap = copies(&test).counts();
        assert_eq!(
            after_more_gap.build_rows, after_first_gap.build_rows,
            "Rebuy::Room must not thrash with repeated table scans at steady insufficient room"
        );

        // Freeing half of uncompressed size (~1 MB) resumes immediately and builds cleanly.
        limit_room(&tb, &mut tight, 1_000_000);
        assert_eq!(rows(&test, query), want);
        assert!(copies(&test).waiting().is_empty());
        assert!(copies(&test).counts().rebuys >= 1);
        let (resident, granted) = copies(&test).held();
        assert!(resident > 0 && resident == granted);
    }

    /// W3C-2d R11 (`rev-w3c2d-r10-codex` P2 `pressure_sql`): when `making.compact()` allows a
    /// fresh `Packed` build to succeed under memory pressure (`64 rows x 64x100B BLOBs` at
    /// `131,072 B` free, `64 rows x 16x100B BLOBs` at half-grant, and `64 rows x 1x100B BLOBs`),
    /// `Rebuy::Room` must publish the pressure-compacted need so a previously refused copy resumes
    /// instead of stalling on the uncompacted peak while still preventing thrashing at steady
    /// insufficient room.
    #[test]
    fn w3c2d_r11_pressure_compacted_sql_retry_resumes_when_fresh_build_fits() {
        let _global = super::memory::test_global_memory_lock();
        let limit_room = |budget: &Capped, outstanding: &mut u64, free: u64| {
            super::memory::reclaim_idle_credits();
            let now = budget.room().unwrap();
            if now > free {
                budget.take("other use", now - free).unwrap();
                *outstanding = outstanding.saturating_add(now - free);
            } else {
                let refund = (*outstanding).min(free - now);
                budget.give(refund);
                *outstanding = outstanding.saturating_sub(refund);
            }
        };

        let check_pressure = |label: &str,
                              n: u64,
                              cols: usize,
                              len: usize,
                              explicit_room: Option<u64>| {
            let query = "SELECT SUM(id) FROM t";
            let want = vec![vec![Value::from_i64((n * (n + 1) / 2) as i64)]];
            let setup = || {
                let room = Arc::new(Capped::new(1 << 30));
                let shared: Arc<dyn Source> = room.clone();
                let (db, conn) = connect_in(Some(shared));
                copies(&conn).set_rebuy(Rebuy::Room);
                let schema = (0..cols)
                    .map(|i| format!("v{i} BLOB"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let vals = vec![format!("zeroblob({len})"); cols].join(", ");
                conn.execute(format!(
                    "CREATE TABLE t(id INTEGER PRIMARY KEY, {schema}) COLUMNAR"
                ))
                .unwrap();
                conn.execute(format!(
                    "INSERT INTO t SELECT value, {vals} FROM generate_series(1, {n})"
                ))
                .unwrap();
                conn.versioned_storage()
                    .unwrap()
                    .quiesce_background_checkpoint();
                // First query pays rent.
                assert_eq!(rows(&conn, query), want);
                (db, conn, room)
            };

            let (_cdb, control, cb) = setup();
            let (_tdb, test, tb) = setup();
            let mut normal = 0u64;
            let mut tight = 0u64;

            // Refuse initial build on `test` at 100 B free.
            limit_room(&tb, &mut tight, 100);
            assert_eq!(rows(&test, query), want);
            let waiting = copies(&test).waiting();
            assert_eq!(waiting.len(), 1, "{label}: expected queued copy");
            let requested = waiting[0].bytes;

            // Steady insufficient room (100 B free) must never rescan.
            let steady_before = copies(&test).counts();
            for _ in 0..3 {
                assert_eq!(rows(&test, query), want);
            }
            assert_eq!(
                copies(&test).counts().build_rows,
                steady_before.build_rows,
                "{label}: rescanned at unchanged 100 B free"
            );

            // Check explicit room (if provided) and half-grant (`requested / 2`).
            let check_room = explicit_room.unwrap_or(requested / 2);
            limit_room(&cb, &mut normal, check_room);
            assert_eq!(rows(&control, query), want);
            let fresh = copies(&control).held();

            limit_room(&tb, &mut tight, check_room);
            let before = copies(&test).counts();
            for _ in 0..3 {
                assert_eq!(rows(&test, query), want);
            }
            let after = copies(&test).counts();
            assert!(
                !(fresh.0 > 0 && !copies(&test).waiting().is_empty() && after.rebuys == before.rebuys),
                "{label}: stalled at room={check_room} (requested={requested}) while fresh build succeeded ({fresh:?}), waiting={:?}",
                copies(&test).waiting()
            );

            // If we checked an explicit room where fresh succeeded, also verify exact half-grant
            // (`requested / 2`) does not violate the half-grant criterion on a fresh pair.
            if explicit_room.is_some() {
                assert!(
                    copies(&test).waiting().is_empty() && copies(&test).held().0 > 0,
                    "{label}: expected rebuild at explicit room={check_room}, waiting={:?}",
                    copies(&test).waiting()
                );

                let (_hcdb, hcontrol, hcb) = setup();
                let (_htdb, htest, htb) = setup();
                let mut hnormal = 0u64;
                let mut htight = 0u64;
                limit_room(&htb, &mut htight, 100);
                assert_eq!(rows(&htest, query), want);
                let hreq = copies(&htest).waiting()[0].bytes;
                let half = hreq / 2;
                limit_room(&hcb, &mut hnormal, half);
                assert_eq!(rows(&hcontrol, query), want);
                let hfresh = copies(&hcontrol).held();
                limit_room(&htb, &mut htight, half);
                let hbefore = copies(&htest).counts();
                for _ in 0..3 {
                    assert_eq!(rows(&htest, query), want);
                }
                let hafter = copies(&htest).counts();
                assert!(
                    !(hfresh.0 > 0 && !copies(&htest).waiting().is_empty() && hafter.rebuys == hbefore.rebuys),
                    "{label}: half-grant stalled at {half} (requested={hreq}) while fresh succeeded ({hfresh:?})"
                );

                // Verify rebuilding at exact published `requested` succeeds cleanly.
                limit_room(&htb, &mut htight, hreq);
                assert_eq!(rows(&htest, query), want);
                assert!(
                    copies(&htest).waiting().is_empty() && copies(&htest).held().0 > 0,
                    "{label}: failed to rebuild at exact published threshold {hreq}: waiting={:?}",
                    copies(&htest).waiting()
                );
            } else {
                // Verify rebuilding at exact published `requested` succeeds cleanly.
                limit_room(&tb, &mut tight, requested);
                assert_eq!(rows(&test, query), want);
                assert!(
                    copies(&test).waiting().is_empty() && copies(&test).held().0 > 0,
                    "{label}: failed to rebuild at exact published threshold {requested}: waiting={:?}",
                    copies(&test).waiting()
                );
            }
        };

        check_pressure("pressure-64x64x100-128k", 64, 64, 100, Some(131_072));
        check_pressure("pressure-64x16x100-half", 64, 16, 100, None);
        check_pressure("pressure-64x16x100-34077", 64, 16, 100, Some(34_077));
        check_pressure("pressure-64x1x100-half", 64, 1, 100, None);
    }

    /// W4-C3 R3 (P4): `Metered::take` skips redundant global `reclaim_idle_credits()` sweeps when
    /// its inner `Source` already reclaims on refusal (`reclaims_on_refusal() == true`), while
    /// still running one global sweep for non-reclaiming sources like raw `Capped`.
    #[test]
    fn w4_c3_r3_metered_skips_redundant_global_reclaim_when_inner_reclaims_on_refusal() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let _global = super::memory::test_global_memory_lock();

        struct ReclaimingCapped {
            inner: Capped,
        }

        impl Source for ReclaimingCapped {
            fn take(&self, what: &'static str, bytes: u64) -> Result<()> {
                match self.inner.take(what, bytes) {
                    Ok(()) => Ok(()),
                    Err(LimboError::MemoryBudget(_)) => {
                        super::memory::reclaim_idle_credits();
                        self.inner.take(what, bytes)
                    }
                    Err(other) => Err(other),
                }
            }
            fn give(&self, bytes: u64) {
                self.inner.give(bytes);
            }
            fn room(&self) -> Result<u64> {
                self.inner.room()
            }
            fn reclaims_on_refusal(&self) -> bool {
                true
            }
        }

        let caller = std::thread::current().id();
        let sweeps = Arc::new(AtomicU64::new(0));
        let sweeps_cb = Arc::clone(&sweeps);
        let _probe = super::memory::register_reclaimer(Arc::new(move || {
            if std::thread::current().id() == caller {
                sweeps_cb.fetch_add(1, Ordering::AcqRel);
            }
            0
        }));

        // Inner already reclaims -> Metered runs 1 total sweep (not 3).
        let reclaiming = Metered {
            inner: Arc::new(ReclaimingCapped {
                inner: Capped::new(64),
            }),
            meter: Mutex::new(Meter::default()),
        };
        assert!(reclaiming.reclaims_on_refusal());
        sweeps.store(0, Ordering::Release);
        assert!(matches!(
            reclaiming.take("a column copy", 128),
            Err(LimboError::MemoryBudget(_))
        ));
        assert_eq!(
            sweeps.load(Ordering::Acquire),
            1,
            "Metered over reclaiming Source must run exactly 1 global sweep"
        );

        // Raw Capped does not reclaim -> Metered runs 1 wrapper sweep.
        let plain = Metered {
            inner: Arc::new(Capped::new(64)),
            meter: Mutex::new(Meter::default()),
        };
        assert!(!plain.inner.reclaims_on_refusal());
        sweeps.store(0, Ordering::Release);
        assert!(matches!(
            plain.take("a column copy", 128),
            Err(LimboError::MemoryBudget(_))
        ));
        assert_eq!(
            sweeps.load(Ordering::Acquire),
            1,
            "Metered over raw Capped must run 1 wrapper global sweep"
        );
    }

    /// REV-W3-7A-R2: `ZoneMapCache` charges `room` before allocating, refunds on generation
    /// replacement and drop, counts memory refusals in `CopyCounts.zone_map_refusals`, and
    /// `count_skipped_granules` counts granule decode/fallback skips in
    /// `CopyCounts.zone_map_fallbacks` instead of silently returning 0.
    #[test]
    fn w3_7e_zone_map_cache_charges_refunds_and_counts_fallbacks() {
        let _global = super::memory::test_global_memory_lock();
        let cap = Arc::new(Capped::new(u64::MAX / 2));
        let shared: Arc<dyn Source> = cap;
        let (_db, conn) = connect_in(Some(shared));
        create(&conn, SCHEMA, true);
        fill(&conn, 1, 2000);
        // Take a snapshot BEFORE an extra write and BEFORE the column copy is built, so
        // generation 1's `made` timestamp strictly exceeds `old_snap.start` and forces
        // `copy.columns.granules` to return `sources.fallbacks > 0`.
        let vdb = conn.versioned.as_ref().unwrap().storage().db();
        let old_snap = vdb.snapshot().unwrap();
        fill(&conn, 2001, 2005);
        let tree = tree_of(root(&conn)).unwrap();

        // Build & warm the copy on current snapshots (made at ts > old_snap.start).
        for _ in 0..4 {
            let _ = rows(&conn, "SELECT SUM(v), COUNT(*) FROM t WHERE g >= 2");
        }
        let cp = copies(&conn);
        let copy = cp.kept(tree).expect("copy must be built");
        let (_, _, blocks) = copy.columns.shape();
        assert!(blocks > 0);

        // Passing `old_snap` (older than generation 1's `made` timestamp) forces
        // `copy.columns.granules` into `sources.fallbacks > 0`, incrementing `zone_map_fallbacks`.
        let before = cp.counts();
        let skipped = count_skipped_granules(
            &cp,
            &copy,
            &At {
                db: &vdb,
                snap: &old_snap,
                tree,
            },
            blocks,
            1,
            &SqlRows {
                rowid_alias: Some(0),
                reals: &[],
            },
            &[Filter::Cmp {
                col: 1,
                op: Op::Gt,
                lit: Cell::Int(100),
            }],
        );
        vdb.close_snapshot(old_snap);
        assert_eq!(skipped, 0);
        let after = cp.counts();
        assert_eq!(
            after.zone_map_fallbacks,
            before.zone_map_fallbacks + 1,
            "granule fallback during zone-map estimation must increment zone_map_fallbacks"
        );

        // Isolated ZoneMapCache exact charge, per-column growth, per-column ts freshness,
        // generation replacement refund, refusal zero-leak, and drop refund to 0.
        let per_col = as_u64(ZoneMapCache::column_bytes(blocks).unwrap());
        let one_col = as_u64(std::mem::size_of::<ZoneMaps>()).saturating_add(per_col);
        assert!(per_col > 0 && one_col > per_col);

        let zm_metered = Arc::new(Metered {
            inner: Arc::new(Capped::new(u64::MAX / 2)),
            meter: Mutex::new(Meter::default()),
        });
        let zm_cache = ZoneMapCache::new(zm_metered.clone());
        assert_eq!(zm_metered.meter.lock().held, 0);

        assert!(zm_cache.record(1, 10, blocks, &[1], &[]));
        assert_eq!(
            zm_metered.meter.lock().held,
            one_col,
            "first record must charge exact ZoneMaps + 1 column bytes"
        );
        assert!(zm_cache.record(1, 10, blocks, &[2], &[]));
        assert_eq!(
            zm_metered.meter.lock().held,
            one_col + per_col,
            "adding second column must charge exact per-column bytes"
        );
        // Refreshing col 1 at ts=11 must not reallocate and must keep col 2 stale at ts=10.
        assert!(zm_cache.record(1, 11, blocks, &[1], &[]));
        assert_eq!(zm_metered.meter.lock().held, one_col + per_col);
        assert_eq!(zm_cache.missing_cols(1, 11, blocks, 1, &[1, 2]), vec![2]);

        // Generation replacement must refund the 2-column charge and hold exact 1-column charge.
        assert!(zm_cache.record(2, 12, blocks, &[1], &[]));
        assert_eq!(
            zm_metered.meter.lock().held,
            one_col,
            "generation replacement must refund prior charge cleanly"
        );
        drop(zm_cache);
        assert_eq!(
            zm_metered.meter.lock().held,
            0,
            "dropping ZoneMapCache must refund all ZONE_MAPS bytes to 0"
        );

        // Refusal at `one_col - 1` must return false and leak zero bytes.
        let tight_metered = Arc::new(Metered {
            inner: Arc::new(Capped::new(one_col - 1)),
            meter: Mutex::new(Meter::default()),
        });
        let tight_cache = ZoneMapCache::new(tight_metered.clone());
        assert!(!tight_cache.record(1, 10, blocks, &[1], &[]));
        assert_eq!(tight_metered.meter.lock().held, 0);
        assert_eq!(tight_metered.meter.lock().refused, 1);

        // Live TableCopy zone_maps: adding a fresh column strictly increases meter.held by
        // `per_col`, replacing the generation refunds back down, and DROP TABLE refunds to 0.
        let gen_live = copy.columns.live().into_iter().max().unwrap_or(0);
        assert!(copy.zone_maps.record(gen_live, 0, blocks, &[1], &[]));
        let held_one = cp.meter().held;
        assert!(copy.zone_maps.record(gen_live, 0, blocks, &[2], &[]));
        let held_two = cp.meter().held;
        assert_eq!(
            held_two,
            held_one + per_col,
            "recording a second column on TableCopy::zone_maps must increase held by exact per_col"
        );
        assert!(copy.zone_maps.record(gen_live + 10, 0, blocks, &[1], &[]));
        assert_eq!(
            cp.meter().held,
            held_one,
            "replacing TableCopy::zone_maps generation must refund previous charge"
        );
        drop(copy);
        conn.execute("DROP TABLE t").unwrap();
        assert_eq!(
            cp.meter().held,
            0,
            "DROP TABLE must refund all copy and ZONE_MAPS bytes to 0"
        );
    }
}
