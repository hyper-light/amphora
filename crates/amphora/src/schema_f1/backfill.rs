//! Backfill: filling a `WriteOnly` element's entries for the rows written before every node
//! maintained it (docs/design/DISTRIBUTED.md, item 14.6; Rae et al., PVLDB 2013, §4.3).
//!
//! The scan reads one MVCC snapshot `S`, taken by [`BackfillTarget::close_snapshot`] only after
//! every `DeleteOnly` lease expired: every write that skipped the element committed below `S`
//! (a commit is checked against its lease at its commit timestamp), and every commit after the
//! snapshot is stamped above `S`, so it maintained the element itself. An entry is installed
//! only where the entry held for that primary key is no newer than `S`
//! ([`BackfillTarget::install_unless_newer`], one atomic step), so a foreground delete or update
//! after `S` always wins: backfill never resurrects a deleted row nor rolls back a newer value.
//! Installing the same row twice changes nothing, so a batch rerun after a crash is harmless.

use std::num::NonZeroUsize;

use super::lease::SchemaRefusal;

/// Where a backfill resumes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackfillResume {
    Start,
    /// After this primary key.
    After(u64),
    Done,
}

/// A backfill's durable progress, saved after every batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackfillCursor {
    pub snapshot_hlc: u64,
    pub resume: BackfillResume,
}

impl BackfillCursor {
    #[must_use]
    pub const fn start(snapshot_hlc: u64) -> Self {
        Self {
            snapshot_hlc,
            resume: BackfillResume::Start,
        }
    }

    #[must_use]
    pub const fn is_done(&self) -> bool {
        matches!(self.resume, BackfillResume::Done)
    }
}

/// One row as the snapshot sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotRow {
    pub primary_key: u64,
    /// The value the element is built from (the indexed or checked column).
    pub value: u64,
    /// The commit timestamp of the row version the snapshot sees.
    pub row_hlc: u64,
}

/// Whether a scan left rows behind it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanEnd {
    More,
    Exhausted,
}

/// What installing one row's entry did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallOutcome {
    Installed,
    /// The same row version's entry was already there.
    AlreadyPresent,
    /// A foreground write or delete newer than the snapshot holds the primary key.
    SkippedNewer,
    /// The row breaks the unique index or check constraint being built.
    Violates,
}

/// The table and the element's storage, as backfill needs them.
pub trait BackfillTarget {
    /// Closes the table's timestamps at `at_least_hlc` or later and returns the snapshot `S`:
    /// every commit after this call is stamped above `S`, and every commit stamped at or below
    /// `S` is visible to [`BackfillTarget::scan_visible`] at `S` (in a cluster, the storage's
    /// safe time has reached `S`).
    fn close_snapshot(&mut self, at_least_hlc: u64) -> Result<u64, SchemaRefusal>;

    /// Appends to `out` at most `limit` rows visible at `snapshot_hlc` after `resume`, in
    /// primary-key order, and says whether rows remain past them.
    fn scan_visible(
        &self,
        resume: BackfillResume,
        snapshot_hlc: u64,
        limit: usize,
        out: &mut Vec<SnapshotRow>,
    ) -> Result<ScanEnd, SchemaRefusal>;

    /// In one atomic step: installs `row`'s entry unless the entry held for its primary key was
    /// written after `guard_hlc`.
    fn install_unless_newer(
        &mut self,
        row: SnapshotRow,
        guard_hlc: u64,
    ) -> Result<InstallOutcome, SchemaRefusal>;

    /// Removes every entry the element holds and returns how many there were.
    fn purge(&mut self) -> Result<u64, SchemaRefusal>;
}

/// The foreground's load as the shell measures it before a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForegroundPressure {
    /// Foreground operations waiting for the storage now.
    pub waiting_ops: u64,
    /// Time the storage was idle since the last batch.
    pub idle_ns: u64,
}

/// Closed-loop pacing: backfill runs only on time the foreground left idle and yields whenever
/// a foreground operation waits, so foreground work never queues behind it. A batch is sized from
/// the measured cost of the last one; with no measurement yet it is one row, which measures it.
/// The scratch buffer's capacity bounds a batch's memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackfillPaceBudget {
    row_cost_ns: Option<u64>,
    max_rows: NonZeroUsize,
}

impl BackfillPaceBudget {
    #[must_use]
    pub const fn new(max_rows: NonZeroUsize) -> Self {
        Self {
            row_cost_ns: None,
            max_rows,
        }
    }

    /// Rows the next batch may take.
    #[must_use]
    pub fn rows_for(&self, pressure: ForegroundPressure) -> usize {
        if pressure.waiting_ops > 0 || pressure.idle_ns == 0 {
            return 0;
        }
        let Some(cost) = self.row_cost_ns else {
            return 1;
        };
        let affordable = pressure
            .idle_ns
            .checked_div(cost.max(1))
            .and_then(|rows| usize::try_from(rows).ok())
            .unwrap_or(self.max_rows.get());
        affordable.min(self.max_rows.get())
    }

    /// Records a batch of `rows` that took `elapsed_ns`.
    pub fn observe(&mut self, rows: u64, elapsed_ns: u64) {
        if let Some(cost) = elapsed_ns.checked_div(rows) {
            self.row_cost_ns = Some(cost.max(1));
        }
    }
}

/// What one batch did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchResult {
    /// The foreground needed the time; nothing ran.
    Paused,
    Advanced {
        cursor: BackfillCursor,
        installed: u64,
        already_present: u64,
        skipped_newer: u64,
    },
    /// The row breaks the element's constraint; the change must be reverted.
    Violation { primary_key: u64 },
}

/// One batch: scan from the cursor at its snapshot, install each row unless a newer write holds
/// its key, and return the cursor to save.
pub fn run_batch<T: BackfillTarget + ?Sized>(
    target: &mut T,
    pace: &BackfillPaceBudget,
    pressure: ForegroundPressure,
    scratch: &mut Vec<SnapshotRow>,
    cursor: BackfillCursor,
) -> Result<BatchResult, SchemaRefusal> {
    let rows = pace.rows_for(pressure);
    if rows == 0 {
        return Ok(BatchResult::Paused);
    }
    scratch.clear();
    let end = target.scan_visible(cursor.resume, cursor.snapshot_hlc, rows, scratch)?;
    let (mut installed, mut already_present, mut skipped_newer) = (0u64, 0u64, 0u64);
    let mut last = None;
    for row in scratch.iter() {
        let counter = match target.install_unless_newer(*row, cursor.snapshot_hlc)? {
            InstallOutcome::Installed => &mut installed,
            InstallOutcome::AlreadyPresent => &mut already_present,
            InstallOutcome::SkippedNewer => &mut skipped_newer,
            InstallOutcome::Violates => {
                return Ok(BatchResult::Violation {
                    primary_key: row.primary_key,
                });
            }
        };
        *counter = counter.checked_add(1).ok_or(SchemaRefusal::Overflow)?;
        last = Some(row.primary_key);
    }
    let resume = match (end, last) {
        (ScanEnd::Exhausted, _) => BackfillResume::Done,
        (ScanEnd::More, Some(primary_key)) => BackfillResume::After(primary_key),
        (ScanEnd::More, None) => return Err(SchemaRefusal::BackfillStalled),
    };
    Ok(BatchResult::Advanced {
        cursor: BackfillCursor {
            snapshot_hlc: cursor.snapshot_hlc,
            resume,
        },
        installed,
        already_present,
        skipped_newer,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn budget(max: usize) -> BackfillPaceBudget {
        BackfillPaceBudget::new(NonZeroUsize::new(max).unwrap())
    }

    /// Foreground first: any waiting foreground operation, or no idle time, pauses backfill.
    #[test]
    fn backfill_yields_to_any_waiting_foreground_operation() {
        let mut pace = budget(64);
        pace.observe(10, 1_000);
        let busy = ForegroundPressure {
            waiting_ops: 1,
            idle_ns: 1_000_000,
        };
        assert_eq!(pace.rows_for(busy), 0);
        let no_idle = ForegroundPressure {
            waiting_ops: 0,
            idle_ns: 0,
        };
        assert_eq!(pace.rows_for(no_idle), 0);
    }

    /// The first batch is a one-row probe; later batches fill the idle time at the measured
    /// cost, never past the scratch capacity.
    #[test]
    fn batches_follow_the_measured_row_cost_within_the_buffer() {
        let mut pace = budget(64);
        let idle = ForegroundPressure {
            waiting_ops: 0,
            idle_ns: 5_000,
        };
        assert_eq!(pace.rows_for(idle), 1);
        pace.observe(1, 250);
        assert_eq!(pace.rows_for(idle), 20);
        pace.observe(20, 20);
        assert_eq!(pace.rows_for(idle), 64);
    }
}
