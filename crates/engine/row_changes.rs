//! Amphora (docs/design/planner.md, decision (lane pl9); PL.9): each table's rows inserted less rows deleted
//! since ANALYZE last counted it, kept as writes finish, so the planner's row counts follow the table
//! between ANALYZE runs, and a prepared statement plans again once its tables have moved past what
//! its estimates could already tell apart.
//!
//! The write path pays one atomic add per INSERT or DELETE statement, whatever its rows: the
//! statement's own change count, folded in when it finishes. A table's counter is found once, when
//! the statement is planned, so neither path takes a lock or a lookup as it runs.

use crate::stats::TableStat;
use crate::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use crate::sync::{Arc, Mutex};
use crate::util::normalize_ident;
use std::collections::HashMap;

/// Cache-line-isolated signed counter shard (`no-shared-writes`).
#[repr(align(128))]
#[derive(Debug)]
struct CachePaddedI64(AtomicI64);

/// Cache-line-isolated unsigned counter shard (`no-shared-writes`).
#[repr(align(128))]
#[derive(Debug)]
struct CachePaddedU64(AtomicU64);

/// Hardware-derived power-of-two shard count for row-change counters (`no-picked-constants`).
fn shard_count() -> usize {
    std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
        .next_power_of_two()
}

/// Stable per-thread stripe index so concurrent writers update isolated L1-resident cache lines.
#[inline]
fn thread_stripe() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static STRIPE: usize = NEXT.fetch_add(1, Ordering::Relaxed);
    }
    STRIPE.try_with(|&s| s).unwrap_or(0)
}

/// Cache-line-sharded signed per-table row-change counter: writers update only their own thread's
/// isolated stripe with zero cross-core cache-line bouncing, while planners sum across shards on
/// cold reads.
#[derive(Debug)]
pub(crate) struct ShardedCounter {
    shards: Box<[CachePaddedI64]>,
    /// Bitmask of shards written since last reset (`shards.len() <= 64`): steady-state writers
    /// check with a single relaxed load and never bounce this line once their bit is set, while
    /// readers skip unwritten shards instead of scanning every cache-line shard.
    dirty_mask: CachePaddedU64,
}

impl ShardedCounter {
    fn new() -> Self {
        let count = shard_count();
        let shards: Box<[CachePaddedI64]> = (0..count)
            .map(|_| CachePaddedI64(AtomicI64::new(0)))
            .collect();
        Self {
            shards,
            dirty_mask: CachePaddedU64(AtomicU64::new(0)),
        }
    }

    #[inline]
    fn add_on_stripe(&self, stripe: usize, delta: i64) {
        let mask = self.shards.len().saturating_sub(1);
        let idx = stripe & mask;
        if let Some(slot) = self.shards.get(idx).or_else(|| self.shards.first()) {
            // Acquire pairs with [`ShardedCounter::store`]'s release of the zeroed stripe: an add
            // landing after a reset sees the reset's `dirty_mask` and sets its bit again.
            slot.0.fetch_add(delta, Ordering::AcqRel);
            if self.shards.len() <= u64::BITS as usize {
                let bit = 1u64.wrapping_shl(u32::try_from(idx).unwrap_or(0));
                if (self.dirty_mask.0.load(Ordering::Relaxed) & bit) == 0 {
                    self.dirty_mask.0.fetch_or(bit, Ordering::Release);
                }
            }
        }
    }

    /// Exact sum of row changes across all writer stripes.
    #[inline]
    pub(crate) fn load(&self, ordering: Ordering) -> i64 {
        if self.shards.len() <= u64::BITS as usize {
            let mut active = self.dirty_mask.0.load(ordering);
            let mut sum = 0i64;
            while active != 0 {
                let idx = usize::try_from(active.trailing_zeros()).unwrap_or(0);
                active &= active.wrapping_sub(1);
                if let Some(slot) = self.shards.get(idx) {
                    sum = sum.saturating_add(slot.0.load(ordering));
                }
            }
            return sum;
        }
        self.shards
            .iter()
            .fold(0i64, |acc, s| acc.saturating_add(s.0.load(ordering)))
    }

    /// Resets the counter to `val` (used by `ANALYZE` and adaptive replan recalibration) with
    /// `ordering` at least `Release`. The mask goes first: an add racing the reset either lands
    /// before its stripe is zeroed (and is reset away) or after, when it sees this mask and marks
    /// its stripe dirty, so no add survives in a stripe [`ShardedCounter::load`] skips.
    pub(crate) fn store(&self, val: i64, ordering: Ordering) {
        let mask = if val == 0 { 0u64 } else { 1u64 };
        self.dirty_mask.0.store(mask, Ordering::SeqCst);
        if let Some(first) = self.shards.first() {
            first.0.store(val, ordering);
        }
        for slot in self.shards.iter().skip(1) {
            slot.0.store(0, ordering);
        }
    }
}

/// Every table's counter, one per table name a statement planned against or wrote to. Bound: one
/// entry for each table the database's schema has named while it is open (a dropped table's entry
/// stays, a few bytes, until the database closes).
#[derive(Debug)]
pub struct RowChanges {
    tables: Mutex<HashMap<String, Arc<ShardedCounter>>>,
    /// Cache-line-sharded count of finished writes that folded their change count in (T-PL.9.2).
    folds: Box<[CachePaddedU64]>,
}

impl Default for RowChanges {
    fn default() -> Self {
        Self::new()
    }
}

impl RowChanges {
    pub fn new() -> Self {
        let count = shard_count();
        let folds: Box<[CachePaddedU64]> = (0..count)
            .map(|_| CachePaddedU64(AtomicU64::new(0)))
            .collect();
        Self {
            tables: Mutex::new(HashMap::new()),
            folds,
        }
    }

    /// The counter of `table`, made at zero the first time. Keyed by the normalized name, as
    /// ANALYZE's statistics are.
    pub(crate) fn counter(&self, table: &str) -> Arc<ShardedCounter> {
        let table = normalize_ident(table);
        let mut tables = self.tables.lock();
        if let Some(counter) = tables.get(&table) {
            return counter.clone();
        }
        let counter = Arc::new(ShardedCounter::new());
        tables.insert(table, counter.clone());
        counter
    }

    /// Rows inserted less rows deleted in `table` since ANALYZE last counted it.
    pub fn changed_since_analyze(&self, table: &str) -> i64 {
        self.tables
            .lock()
            .get(&normalize_ident(table))
            .map_or(0, |counter| counter.load(Ordering::Acquire))
    }

    /// ANALYZE counted these tables again (their normalized names, as `AnalyzeStats` keys them):
    /// their changes start from zero.
    pub(crate) fn analyzed<'a>(&self, tables: impl Iterator<Item = &'a String>) {
        let known = self.tables.lock();
        for table in tables {
            if let Some(counter) = known.get(table) {
                counter.store(0, Ordering::Release);
            }
        }
    }

    /// How many finished writes have folded their change count in since the database opened.
    pub fn folds(&self) -> u64 {
        self.folds.iter().fold(0u64, |acc, s| {
            acc.saturating_add(s.0.load(Ordering::Relaxed))
        })
    }
}

/// What a finished INSERT or DELETE adds to its table's counter: its change count, with this sign.
#[derive(Debug, Clone)]
pub struct WriteTarget {
    pub(crate) counter: Arc<ShardedCounter>,
    pub(crate) changes: Arc<RowChanges>,
    /// 1 for an INSERT, -1 for a DELETE.
    pub(crate) sign: i64,
}

impl WriteTarget {
    /// The statement finished having changed `rows` rows of its table.
    #[inline]
    pub(crate) fn fold(&self, rows: i64) {
        if rows == 0 {
            return;
        }
        let stripe = thread_stripe();
        self.counter
            .add_on_stripe(stripe, self.sign.saturating_mul(rows));
        let mask = self.changes.folds.len().saturating_sub(1);
        if let Some(slot) = self
            .changes
            .folds
            .get(stripe & mask)
            .or_else(|| self.changes.folds.first())
        {
            slot.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// One table a statement's plan counted: the rows ANALYZE gave it, the changes since that the plan
/// added, and how far the count may move before the plan's estimates could tell it apart.
#[derive(Debug, Clone)]
pub struct PlannedTable {
    pub(crate) table: String,
    pub(crate) counter: Arc<ShardedCounter>,
    pub(crate) analyzed_rows: f64,
    pub(crate) planned_changes: i64,
    pub(crate) error: f64,
}

impl PlannedTable {
    /// The rows the plan was made for.
    pub(crate) fn planned_rows(&self) -> f64 {
        live_rows(self.analyzed_rows, self.planned_changes)
    }

    /// Whether the table has moved past the plan's own error since it was planned.
    pub(crate) fn moved(&self) -> bool {
        let now = live_rows(self.analyzed_rows, self.counter.load(Ordering::Acquire));
        moved_past_error(self.planned_rows(), now, self.error)
    }
}

/// A table's rows now: ANALYZE's count with the changes since, at least one row (the planner's
/// floor for a table it has statistics for).
pub(crate) fn live_rows(analyzed_rows: f64, changes: i64) -> f64 {
    (analyzed_rows + changes as f64).max(1.0)
}

/// The relative standard error of the estimates a table's statistics give, which is how far its row
/// count can move before a plan made on them could tell the move from their own noise:
/// - with a sample of `n` rows (decision 20), a share `p` of the table estimated from it has the
///   standard error `sqrt(p (1 - p) / n)` (the binomial's), which relative to the half the sample
///   resolves best is `1 / sqrt(n)`; a filter on the sample (decision 21) is estimated this way;
/// - with no sample but each column's HyperLogLog sketch, a distinct count's relative standard
///   error is `1.04 / sqrt(m)` for the sketch's `m` registers (Flajolet et al. 2007);
/// - with only `sqlite_stat1`'s counts, every row was counted: `n` is the table's rows.
///
/// Nothing in it is picked: `n` and `m` are the statistics' own sizes, read where they are kept.
pub(crate) fn statistics_error(stat: &TableStat, analyzed_rows: f64) -> f64 {
    if let Some(sample) = stat.sample.as_ref().filter(|s| !s.rows.is_empty()) {
        return (sample.rows.len() as f64).sqrt().recip();
    }
    if !stat.columns.is_empty() {
        return crate::column_stats::relative_standard_error();
    }
    analyzed_rows.max(1.0).sqrt().recip()
}

/// Whether a count gone from `planned` to `now` has moved by more than the relative `error`, in
/// either direction (a table halved moves as far as one doubled).
pub(crate) fn moved_past_error(planned: f64, now: f64, error: f64) -> bool {
    let bound = 1.0 + error;
    now > planned * bound || now * bound < planned
}

#[cfg(test)]
mod tests {
    use super::*;

    /// T-PL.9.1: a count within its estimate's error has not moved; one past it has, either way.
    #[test]
    fn t_pl_9_1_a_count_moves_only_past_its_error() {
        let error = 1.0 / 1024f64.sqrt();
        assert!(!moved_past_error(10_000.0, 10_000.0, error));
        assert!(!moved_past_error(10_000.0, 10_300.0, error));
        assert!(moved_past_error(10_000.0, 10_400.0, error));
        assert!(moved_past_error(10_000.0, 100_000.0, error));
        assert!(!moved_past_error(10_000.0, 9_700.0, error));
        assert!(moved_past_error(10_000.0, 9_600.0, error));
    }

    /// T-PL.9.2: a write folds its rows in with one add, and only a write that changed rows does.
    #[test]
    fn t_pl_9_2_a_write_folds_its_rows_in_once() {
        let changes = Arc::new(RowChanges::new());
        let insert = WriteTarget {
            counter: changes.counter("t"),
            changes: changes.clone(),
            sign: 1,
        };
        let delete = WriteTarget {
            sign: -1,
            ..insert.clone()
        };
        insert.fold(1_000);
        delete.fold(250);
        delete.fold(0);
        assert_eq!(changes.changed_since_analyze("t"), 750);
        assert_eq!(changes.folds(), 2);
        changes.analyzed([String::from("t")].iter());
        assert_eq!(changes.changed_since_analyze("t"), 0);
        assert_eq!(changes.changed_since_analyze("never"), 0);
    }

    #[test]
    fn t_pl_9_2_sharded_counters_sum_exact_across_concurrent_writers() {
        let changes = Arc::new(RowChanges::new());
        let target = WriteTarget {
            counter: changes.counter("events"),
            changes: changes.clone(),
            sign: 1,
        };
        let delete = WriteTarget {
            sign: -1,
            ..target.clone()
        };
        let threads = 8usize;
        let per_thread = 1_000i64;
        std::thread::scope(|scope| {
            for i in 0..threads {
                let wt = if i % 2 == 0 {
                    target.clone()
                } else {
                    delete.clone()
                };
                scope.spawn(move || {
                    for _ in 0..per_thread {
                        wt.fold(if i % 2 == 0 { 3 } else { 1 });
                    }
                });
            }
        });
        assert_eq!(
            changes.changed_since_analyze("events"),
            4 * per_thread * 3 - 4 * per_thread
        );
        assert_eq!(changes.folds(), (threads as u64) * (per_thread as u64));
        changes.analyzed([String::from("events")].iter());
        assert_eq!(changes.changed_since_analyze("events"), 0);
    }
}
