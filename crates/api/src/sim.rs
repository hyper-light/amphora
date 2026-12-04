//! [`SimRecords`] (CP-T1.5): one namespace's Records in memory, kept in Amphora's own layout so it
//! answers as Amphora does (docs/design/records.md, "The simulator"):
//! - every version a commit writes, by (family, key, revision), with its place in the commit's
//!   writes (`__amphora_versions`);
//! - the feed's index over those same versions, by (family, revision, place) (`__amphora_feed`):
//!   the change feed is read from the versions, never kept beside them;
//! - each family's newest change (`__amphora_families`), which `wait` and `changed` answer from;
//! - the snapshot horizon and the feed's, and one compaction's progress, moved by the bounded
//!   compaction steps Amphora takes (docs/design/records-compaction.md).
//!
//! Linearizable: one lock orders every call. Bounded: past [`SimLimits`] a commit is refused
//! `Full` and writes nothing; compaction frees versions. Clones share one store.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap};
use std::ops::Bound;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Instant;

use crate::arrow::{ArrowBatch, ColumnarFixture, ColumnarQueries, validate_query_request};
use crate::branch::{
    BranchDiffCursor, BranchDiffEntry, BranchDiffKind, BranchDiffPage, BranchId, BranchInfo,
    BranchName, BranchStore, Branches, MAX_BRANCH_DEPTH, MergeConflict, MergeOutcome,
    MergeStrategy, check_ttl_ms,
};
use crate::views::{
    ReactiveViewDriver, ReactiveViews, ViewCursor, ViewDeltaBatch, ViewDeltaRow, ViewName,
};
use crate::{
    Change, Changes, CompactionProgress, Cond, Consistency, Page, Records, Refusal, Rev, Row, Scan,
    TX_MAX, Tx, Value, Write, bound, family, invalid, key, limit, transaction,
};

/// What a [`SimRecords`] holds before it refuses a commit `Full`. The caller states both: a test
/// sizes them to what it writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimLimits {
    /// Live rows: keys whose newest version is not a delete (Amphora's `LIVE_MAX`).
    pub rows: usize,
    /// Versions kept, every key's history together. A compaction frees those it drops.
    pub versions: usize,
}

/// Optional explicit resource budgets for [`SimRecords`]'s branching, reactive view, and columnar
/// Arrow simulators (`CLAUDE.md §2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimBudgets {
    /// Maximum concurrent non-main speculative branches.
    pub max_branches: usize,
    /// Aggregate byte budget for all live speculative branch overlays.
    pub branch_overlay_bytes: u64,
    /// Maximum concurrent registered reactive views.
    pub max_views: usize,
    /// Aggregate byte budget for retained reactive view delta logs.
    pub view_delta_bytes: usize,
    /// Aggregate byte budget for seeded columnar Arrow datasets.
    pub columnar_bytes: usize,
}

impl SimBudgets {
    /// Derives default simulator budgets from `limits` and `amphora-api` contract bounds; callers
    /// requiring tighter ceilings construct [`SimBudgets`] explicitly via
    /// [`SimRecords::with_budgets`].
    #[must_use]
    pub fn derived_from(limits: SimLimits) -> Self {
        let versions_u64 = u64::try_from(limits.versions).unwrap_or(u64::MAX);
        let value_max_u64 = u64::try_from(crate::VALUE_MAX).unwrap_or(u64::MAX);
        let request_max_u64 = u64::try_from(crate::REQUEST_MAX).unwrap_or(u64::MAX);
        let branch_overlay_bytes = versions_u64
            .saturating_mul(value_max_u64)
            .max(request_max_u64);
        Self {
            max_branches: limits.rows.max(1),
            branch_overlay_bytes,
            max_views: limits.rows.max(1),
            view_delta_bytes: crate::RESULT_MAX,
            columnar_bytes: crate::RESULT_MAX,
        }
    }
}

/// Records in memory, answering as Amphora's `Namespace` does.
#[derive(Clone)]
pub struct SimRecords {
    inner: Arc<Inner>,
}

struct Inner {
    state: Mutex<State>,
    /// Told at every commit and every compaction step: a waiter checks its family again.
    changed: Condvar,
    /// Told at every reactive view delta publish and every view drop.
    views_changed: Condvar,
}

/// A version's identity: (family, key, revision).
type At = (String, Vec<u8>, Rev);

/// Key identity within branch overlays: `(family, key)`.
type BranchKey = (String, Vec<u8>);

/// Sorted per-key write history on one speculative branch: `(branch_rev, Option<value>)`.
type BranchHistory = Vec<(Rev, Option<Vec<u8>>)>;

struct Version {
    /// Its place among its commit's writes.
    seq: usize,
    /// `None`: a delete.
    value: Option<Vec<u8>>,
}

#[derive(Default)]
enum CompactionCycle {
    #[default]
    Idle,
    Running {
        target: Rev,
        cursor: Option<At>,
        rescan_floor: Option<Rev>,
    },
}

#[derive(Default)]
struct Compaction {
    completed: Rev,
    cycle: CompactionCycle,
}

impl Compaction {
    fn target(&self) -> Option<Rev> {
        match self.cycle {
            CompactionCycle::Idle => None,
            CompactionCycle::Running { target, .. } => Some(target),
        }
    }

    fn active(&self) -> Option<(Rev, Option<At>)> {
        match &self.cycle {
            CompactionCycle::Idle => None,
            CompactionCycle::Running { target, cursor, .. } => Some((*target, cursor.clone())),
        }
    }

    fn set_cursor(&mut self, next: Option<At>) {
        if let CompactionCycle::Running { cursor, .. } = &mut self.cycle {
            *cursor = next;
        }
    }

    fn on_main_child_released(&mut self, fork_rev: Rev, horizon: Rev) {
        if fork_rev == 0 || fork_rev >= horizon {
            return;
        }
        match &mut self.cycle {
            CompactionCycle::Idle => {
                self.completed = self.completed.min(fork_rev);
                self.cycle = CompactionCycle::Running {
                    target: horizon,
                    cursor: None,
                    rescan_floor: None,
                };
            }
            CompactionCycle::Running {
                target,
                cursor,
                rescan_floor,
            } => {
                if fork_rev < *target && cursor.is_some() {
                    *rescan_floor = Some(rescan_floor.map_or(fork_rev, |prev| prev.min(fork_rev)));
                }
            }
        }
    }

    fn ensure_started(&mut self, horizon: Rev) {
        if matches!(self.cycle, CompactionCycle::Idle) && self.completed < horizon {
            self.cycle = CompactionCycle::Running {
                target: horizon,
                cursor: None,
                rescan_floor: None,
            };
        }
    }

    fn finish_sweep(&mut self, horizon: Rev) {
        match self.cycle {
            CompactionCycle::Idle => {}
            CompactionCycle::Running {
                target,
                rescan_floor: Some(floor),
                ..
            } => {
                // Any version retained solely by a released child forked at `F >= floor` is the
                // newest at or before `F`, so it is not obsolete at any cutoff `<= floor`; this
                // sweep already reclaimed every version obsolete at `<= min(target, floor)`.
                self.completed = self.completed.max(target.min(floor));
                self.cycle = CompactionCycle::Running {
                    target: horizon,
                    cursor: None,
                    rescan_floor: None,
                };
            }
            CompactionCycle::Running {
                target,
                rescan_floor: None,
                ..
            } => {
                self.completed = self.completed.max(target);
                if self.completed < horizon {
                    self.cycle = CompactionCycle::Running {
                        target: horizon,
                        cursor: None,
                        rescan_floor: None,
                    };
                } else {
                    self.cycle = CompactionCycle::Idle;
                }
            }
        }
    }
}

type DiffKeyRef<'a> = (&'a str, &'a [u8]);

enum DiffSource<'a> {
    Overlay {
        iter: std::collections::btree_map::Range<'a, BranchKey, BranchHistory>,
        current: Option<DiffKeyRef<'a>>,
    },
    Versions {
        versions: &'a BTreeMap<At, Version>,
        current: Option<DiffKeyRef<'a>>,
    },
}

impl<'a> DiffSource<'a> {
    fn overlay(
        writes: &'a BTreeMap<BranchKey, BranchHistory>,
        after: Option<&BranchDiffCursor>,
    ) -> Self {
        let start = match after {
            Some(c) => Bound::Excluded((c.family.clone(), c.key.clone())),
            None => Bound::Unbounded,
        };
        let mut iter = writes.range((start, Bound::Unbounded));
        let current = iter.next().map(|((f, k), _)| (f.as_str(), k.as_slice()));
        Self::Overlay { iter, current }
    }

    fn versions(versions: &'a BTreeMap<At, Version>, after: Option<&BranchDiffCursor>) -> Self {
        let start = match after {
            Some(c) => Bound::Excluded((c.family.clone(), c.key.clone(), u64::MAX)),
            None => Bound::Unbounded,
        };
        let current = versions
            .range((start, Bound::Unbounded))
            .next()
            .map(|((f, k, _), _)| (f.as_str(), k.as_slice()));
        Self::Versions { versions, current }
    }

    fn current(&self) -> Option<DiffKeyRef<'a>> {
        match self {
            Self::Overlay { current, .. } | Self::Versions { current, .. } => *current,
        }
    }

    fn advance(&mut self) {
        match self {
            Self::Overlay { iter, current } => {
                *current = iter.next().map(|((f, k), _)| (f.as_str(), k.as_slice()));
            }
            Self::Versions { versions, current } => {
                *current = current.and_then(|(fam, key)| {
                    let after = (fam.to_owned(), key.to_vec(), u64::MAX);
                    versions
                        .range((Bound::Excluded(after), Bound::Unbounded))
                        .next()
                        .map(|((f, k, _), _)| (f.as_str(), k.as_slice()))
                });
            }
        }
    }
}

struct SimBranch {
    id: BranchId,
    name: BranchName,
    parent: BranchId,
    depth: u8,
    fork_rev: Rev,
    rev: Rev,
    created_at_ms: u64,
    ttl_ms: Option<u64>,
    /// Sorted write history per `(family, key)` so nested child forks read exact `<= fork_rev`
    /// snapshots without copying base data.
    writes: BTreeMap<BranchKey, BranchHistory>,
    overlay_bytes: u64,
    children: BTreeSet<BranchId>,
}

struct BranchSlot {
    generation: u32,
    branch: Option<SimBranch>,
}

struct BranchTable {
    /// Slot 0 is reserved for `main` (`BranchId::MAIN`).
    slots: Vec<BranchSlot>,
    free_slots: Vec<u32>,
    by_name: BTreeMap<BranchName, BranchId>,
    main_children: BTreeSet<BranchId>,
    live_children: usize,
    total_overlay_bytes: u64,
}

impl BranchTable {
    fn new() -> Self {
        Self {
            slots: vec![BranchSlot {
                generation: 0,
                branch: None,
            }],
            free_slots: Vec::new(),
            by_name: BTreeMap::new(),
            main_children: BTreeSet::new(),
            live_children: 0,
            total_overlay_bytes: 0,
        }
    }

    fn resolve_id(&self, name: &BranchName) -> Result<BranchId, Refusal> {
        if name.is_main() {
            return Ok(BranchId::MAIN);
        }
        self.by_name
            .get(name)
            .copied()
            .ok_or_else(|| invalid("branch", "does not exist"))
    }

    fn get(&self, id: BranchId) -> Result<&SimBranch, Refusal> {
        let idx = usize::try_from(id.slot()).map_err(|_| overflow("branch slot"))?;
        self.slots
            .get(idx)
            .filter(|slot| slot.generation == id.generation())
            .and_then(|slot| slot.branch.as_ref())
            .ok_or_else(|| invalid("branch", "does not exist"))
    }

    fn get_mut(&mut self, id: BranchId) -> Result<&mut SimBranch, Refusal> {
        let idx = usize::try_from(id.slot()).map_err(|_| overflow("branch slot"))?;
        self.slots
            .get_mut(idx)
            .filter(|slot| slot.generation == id.generation())
            .and_then(|slot| slot.branch.as_mut())
            .ok_or_else(|| invalid("branch", "does not exist"))
    }

    fn name_of(&self, id: BranchId) -> Result<BranchName, Refusal> {
        if id == BranchId::MAIN {
            Ok(BranchName::main())
        } else {
            Ok(self.get(id)?.name.clone())
        }
    }
}

struct SimViewEpoch {
    epoch: u64,
    rows: Vec<ViewDeltaRow>,
}

struct SimView {
    name: ViewName,
    generation: u64,
    latest_epoch: u64,
    epochs: Vec<SimViewEpoch>,
    bytes: usize,
}

#[derive(Default)]
struct ViewTable {
    views: BTreeMap<ViewName, SimView>,
    total_delta_bytes: usize,
    next_generation: u64,
}

#[derive(Default)]
struct ArrowTable {
    queries: BTreeMap<String, (ArrowBatch, usize)>,
    total_bytes: usize,
    next_query_id: u64,
}

struct State {
    limits: SimLimits,
    budgets: SimBudgets,
    clock_ms: u64,
    head: Rev,
    /// Snapshots from before it are refused `Compacted`.
    horizon: Rev,
    /// Reads of changes, and waits, from before it are refused `Compacted`.
    feed: Rev,
    live: usize,
    versions: BTreeMap<At, Version>,
    /// The feed's index over `versions`: (family, revision, place) to key.
    by_rev: BTreeMap<(String, Rev, usize), Vec<u8>>,
    newest: BTreeMap<String, Rev>,
    compaction: Compaction,
    branches: BranchTable,
    views: ViewTable,
    arrow: ArrowTable,
}

fn poisoned<T>(_: T) -> Refusal {
    Refusal::Unavailable("the simulator's lock was poisoned by a panic".into())
}

fn overflow(what: &str) -> Refusal {
    invalid(what, "overflow")
}

/// `Timeout` once `until` has passed: a loop over the store's data ends at its caller's deadline.
fn in_time(until: Instant) -> Result<(), Refusal> {
    if Instant::now() >= until {
        Err(Refusal::Timeout)
    } else {
        Ok(())
    }
}

impl State {
    /// The newest version of `key` at or before `at`: its revision and value (`None`: deleted).
    fn version(&self, family: &str, key: &[u8], at: Rev) -> Option<(Rev, Option<&Vec<u8>>)> {
        let low = (family.to_owned(), key.to_vec(), 0);
        let high = (family.to_owned(), key.to_vec(), at);
        self.versions
            .range(low..=high)
            .next_back()
            .map(|((_, _, rev), v)| (*rev, v.value.as_ref()))
    }

    /// The row `key` holds at `at`.
    fn row(&self, family: &str, key: &[u8], at: Rev) -> Option<Row> {
        let (rev, value) = self.version(family, key, at)?;
        value.map(|value| Row {
            key: key.to_vec(),
            value: value.clone(),
            rev,
        })
    }

    fn snapshot(&self, at: Consistency) -> Result<Rev, Refusal> {
        match at {
            Consistency::Linearizable => Ok(self.head),
            Consistency::Snapshot(r) if r > self.head => Err(Refusal::Ahead {
                asked: r,
                head: self.head,
            }),
            Consistency::Snapshot(r) if r < self.horizon => Err(Refusal::Compacted {
                asked: r,
                horizon: self.horizon,
            }),
            Consistency::Snapshot(r) => Ok(r),
        }
    }

    fn changed(&self, family: &str, after: Rev) -> Result<Option<Rev>, Refusal> {
        if after < self.feed {
            return Err(Refusal::Compacted {
                asked: after,
                horizon: self.feed,
            });
        }
        Ok(self.newest.get(family).copied().filter(|r| *r > after))
    }

    fn scan(&self, family: &str, scan: &Scan, until: Instant) -> Result<Page, Refusal> {
        let at = self.snapshot(scan.at)?;
        // A cursor below the prefix is the prefix's first key, as Amphora reads it.
        let (lower, continued) = match &scan.after {
            Some(after) if *after >= scan.prefix => (after.clone(), true),
            _ => (scan.prefix.clone(), false),
        };
        let mut rows = Vec::new();
        let mut last: Option<&Vec<u8>> = None;
        let start = (family.to_owned(), lower.clone(), 0);
        for ((f, k, _), _) in self
            .versions
            .range((Bound::Included(start), Bound::Unbounded))
        {
            if f != family || !k.starts_with(&scan.prefix) {
                break;
            }
            if last == Some(k) || (continued && *k == lower) {
                continue;
            }
            in_time(until)?;
            last = Some(k);
            if let Some(row) = self.row(family, k, at) {
                rows.push(row);
                if rows.len() > scan.limit {
                    break;
                }
            }
        }
        let more = rows.len() > scan.limit;
        rows.truncate(scan.limit);
        Ok(Page { rows, more })
    }

    fn changes(&self, family: &str, after: Rev, limit: usize) -> Result<Changes, Refusal> {
        if after < self.feed {
            return Err(Refusal::Compacted {
                asked: after,
                horizon: self.feed,
            });
        }
        let head = self.head;
        if after >= head {
            return Ok(Changes {
                changes: Vec::new(),
                head,
            });
        }
        let from = (
            family.to_owned(),
            after.checked_add(1).ok_or_else(|| overflow("revision"))?,
            0,
        );
        let mut changes = Vec::new();
        for ((f, rev, _), k) in self.by_rev.range(from..) {
            if f != family || changes.len() > limit {
                break;
            }
            let value = self
                .versions
                .get(&(f.clone(), k.clone(), *rev))
                .ok_or_else(|| {
                    Refusal::Unavailable("the feed names a version that is gone".into())
                })?
                .value
                .clone();
            changes.push(Change {
                rev: *rev,
                key: k.clone(),
                value,
            });
        }
        if changes.len() > limit {
            // A page never ends inside a commit: its last revision is a cursor that loses nothing.
            let next = changes.get(limit).map(|c| c.rev);
            changes.truncate(limit);
            if changes.last().map(|c| c.rev) == next {
                changes.retain(|c| Some(c.rev) != next);
                if changes.is_empty() {
                    return Err(invalid(
                        "change limit",
                        "a transaction does not fit; request up to TX_MAX changes",
                    ));
                }
            }
        }
        Ok(Changes { changes, head })
    }

    fn commit(&mut self, tx: &Tx) -> Result<Rev, Refusal> {
        let head = self.head;
        for c in &tx.conds {
            let (Cond::Absent { family, key } | Cond::At { family, key, .. }) = c;
            let now = self.row(family, key, head).map(|r| r.rev);
            let holds = match c {
                Cond::Absent { .. } => now.is_none(),
                Cond::At { rev, .. } => now == Some(*rev),
            };
            if !holds {
                return Err(Refusal::Conflict {
                    family: family.clone(),
                    key: key.clone(),
                    at: now,
                });
            }
        }
        if tx.writes.is_empty() {
            return Ok(head);
        }
        // A key written twice in one commit keeps its last write, at that write's place.
        let mut last = BTreeMap::new();
        for (seq, w) in tx.writes.iter().enumerate() {
            let (Write::Put { family, key, .. } | Write::Delete { family, key }) = w;
            last.insert((family, key), (seq, w));
        }
        let mut live = self.live;
        for ((family, key), (_, w)) in &last {
            let was = self.row(family, key, head).is_some();
            live = match (was, matches!(w, Write::Put { .. })) {
                (false, true) => live.checked_add(1).ok_or_else(|| overflow("live rows"))?,
                (true, false) => live.checked_sub(1).ok_or_else(|| overflow("live rows"))?,
                _ => live,
            };
        }
        if live > self.limits.rows {
            return Err(Refusal::Full {
                limit: self.limits.rows,
            });
        }
        let versions = self
            .versions
            .len()
            .checked_add(last.len())
            .ok_or_else(|| overflow("versions"))?;
        if versions > self.limits.versions {
            return Err(Refusal::Full {
                limit: self.limits.versions,
            });
        }
        let at = head.checked_add(1).ok_or_else(|| overflow("revision"))?;
        for ((family, key), (seq, w)) in last {
            let value = match w {
                Write::Put { value, .. } => Some(value.clone()),
                Write::Delete { .. } => None,
            };
            self.versions
                .insert((family.clone(), key.clone(), at), Version { seq, value });
            self.by_rev.insert((family.clone(), at, seq), key.clone());
            self.newest.insert(family.clone(), at);
        }
        self.live = live;
        self.head = at;
        Ok(at)
    }

    /// The first version after `cursor` at or before `cutoff`, in (family, key, revision) order,
    /// and whether it is a delete.
    fn next(
        &self,
        cutoff: Rev,
        cursor: Option<&At>,
        until: Instant,
    ) -> Result<Option<(At, bool)>, Refusal> {
        let from = match cursor {
            Some(c) => Bound::Excluded(c.clone()),
            None => Bound::Unbounded,
        };
        for (at, v) in self.versions.range((from, Bound::Unbounded)) {
            if at.2 <= cutoff {
                return Ok(Some((at.clone(), v.value.is_none())));
            }
            in_time(until)?;
        }
        Ok(None)
    }

    /// One bounded compaction step, as Amphora's (crates/amphora/src/database/compaction.rs):
    /// raise the horizons, then visit at most TX_MAX versions at or before the cycle's target,
    /// dropping each one a newer version at or before the target hides, and each delete before it
    /// with nothing older left.
    fn compact_step(&mut self, before: Rev, until: Instant) -> Result<CompactionProgress, Refusal> {
        self.expire_stale_branches()?;
        let head = self.head;
        let horizon = before.min(head).max(self.horizon);
        let feed = self.feed.max(horizon.saturating_sub(1));
        self.horizon = horizon;
        self.feed = feed;
        self.compaction.ensure_started(horizon);
        let mut visited = 0usize;
        let mut deleted = 0usize;
        if let Some((cutoff, mut cursor)) = self.compaction.active() {
            while visited < TX_MAX {
                in_time(until)?;
                let Some((at, tombstone)) = self.next(cutoff, cursor.as_ref(), until)? else {
                    break;
                };
                let (family, key, revision) = &at;
                let latest = self.version(family, key, cutoff).map_or(0, |(r, _)| r);
                let mut obsolete = *revision < latest;
                let mut is_latest_tombstone = false;
                if !obsolete && tombstone && *revision < cutoff {
                    // Revisions start at 1, so a version before this one is at or before r - 1.
                    obsolete = self
                        .version(family, key, revision.saturating_sub(1))
                        .is_none();
                    is_latest_tombstone = obsolete;
                }
                if obsolete && !is_latest_tombstone && !self.branches.main_children.is_empty() {
                    let mut pinned = false;
                    for &child_id in &self.branches.main_children {
                        in_time(until)?;
                        let child = self.branches.get(child_id)?;
                        if *revision <= child.fork_rev
                            && self
                                .version(family, key, child.fork_rev)
                                .is_some_and(|(r, _)| r == *revision)
                        {
                            pinned = true;
                            break;
                        }
                    }
                    if pinned {
                        obsolete = false;
                    }
                }
                if obsolete && let Some(v) = self.versions.remove(&at) {
                    self.by_rev.remove(&(family.clone(), *revision, v.seq));
                    deleted = deleted
                        .checked_add(1)
                        .ok_or_else(|| overflow("deleted count"))?;
                }
                cursor = Some(at);
                visited = visited
                    .checked_add(1)
                    .ok_or_else(|| overflow("visited count"))?;
            }
            if self.next(cutoff, cursor.as_ref(), until)?.is_none() {
                self.compaction.finish_sweep(horizon);
            } else {
                self.compaction.set_cursor(cursor);
            }
        }
        let completed = self.compaction.completed;
        let target = self.compaction.target();
        Ok(CompactionProgress {
            head,
            horizon,
            feed,
            completed,
            target,
            visited,
            deleted,
            more: completed < horizon,
        })
    }

    fn overlay_entry_bytes(family: &str, key: &[u8], value: Option<&[u8]>) -> Result<u64, Refusal> {
        let total = family
            .len()
            .checked_add(key.len())
            .and_then(|n| n.checked_add(value.map_or(0, <[u8]>::len)))
            .ok_or_else(|| overflow("branch overlay bytes"))?;
        u64::try_from(total).map_err(|_| overflow("branch overlay bytes"))
    }

    /// Resolves `(family, key)` as visible on `branch_id` at or before `as_of`, walking ancestors
    /// iteratively (zero runtime recursion, `CLAUDE.md §11`).
    fn branch_row(
        &self,
        branch_id: BranchId,
        family: &str,
        key: &[u8],
        as_of: Rev,
    ) -> Result<Option<Row>, Refusal> {
        let mut cur = branch_id;
        let mut limit_rev = as_of;
        let mut steps = 0usize;
        let max_steps = usize::from(MAX_BRANCH_DEPTH).saturating_add(1);
        let lookup = (family.to_owned(), key.to_vec());
        while cur != BranchId::MAIN {
            if steps >= max_steps {
                return Err(invalid("branch chain", "depth limit exceeded"));
            }
            steps = steps
                .checked_add(1)
                .ok_or_else(|| overflow("branch chain"))?;
            let branch = self.branches.get(cur)?;
            if let Some(history) = branch.writes.get(&lookup) {
                let idx = history.partition_point(|(r, _)| *r <= limit_rev);
                if let Some(prev) = idx.checked_sub(1) {
                    let (v_rev, v_val) = history
                        .get(prev)
                        .ok_or_else(|| invalid("branch history", "missing version"))?;
                    return Ok(v_val.as_ref().map(|value| Row {
                        key: key.to_vec(),
                        value: value.clone(),
                        rev: *v_rev,
                    }));
                }
            }
            limit_rev = branch.fork_rev;
            cur = branch.parent;
        }
        Ok(self.row(family, key, limit_rev.min(self.head)))
    }

    /// Reaps every branch whose `ttl_ms` lease has elapsed (`clock_ms >= created_at_ms + ttl_ms`)
    /// together with its descendants in deepest-first order, reclaiming overlay bytes, slots, and
    /// re-arming compaction if any direct child of `main` expired.
    fn expire_stale_branches(&mut self) -> Result<(), Refusal> {
        if self.branches.live_children == 0 {
            return Ok(());
        }
        let now_ms = self.clock_ms;
        let mut order: Vec<(u8, BranchId)> = Vec::with_capacity(self.branches.live_children);
        for slot in &self.branches.slots {
            if let Some(branch) = &slot.branch {
                order.push((branch.depth, branch.id));
            }
        }
        order.sort_unstable();
        let mut doomed = BTreeSet::new();
        for &(_, id) in &order {
            let branch = self.branches.get(id)?;
            let parent_doomed = branch.parent != BranchId::MAIN && doomed.contains(&branch.parent);
            let expired = branch
                .ttl_ms
                .is_some_and(|ttl| now_ms >= branch.created_at_ms.saturating_add(ttl));
            if parent_doomed || expired {
                doomed.insert(id);
            }
        }
        if doomed.is_empty() {
            return Ok(());
        }
        for &(_, id) in order.iter().rev() {
            if doomed.contains(&id) {
                self.release_leaf_branch(id)?;
            }
        }
        Ok(())
    }

    fn create_branch(
        &mut self,
        name: BranchName,
        parent_name: Option<BranchName>,
        ttl_ms: Option<u64>,
    ) -> Result<BranchInfo, Refusal> {
        self.expire_stale_branches()?;
        if name.is_main() || self.branches.by_name.contains_key(&name) {
            return Err(invalid("branch", "already exists"));
        }
        if self.branches.live_children >= self.budgets.max_branches {
            return Err(Refusal::Full {
                limit: self.budgets.max_branches,
            });
        }
        let parent_id = match parent_name {
            None => BranchId::MAIN,
            Some(ref p) => self.branches.resolve_id(p)?,
        };
        let (parent_depth, fork_rev, resolved_parent_name) = if parent_id == BranchId::MAIN {
            (0u8, self.head, BranchName::main())
        } else {
            let p = self.branches.get(parent_id)?;
            (p.depth, p.rev, p.name.clone())
        };
        let depth = parent_depth
            .checked_add(1)
            .ok_or_else(|| Refusal::TooLarge {
                what: "branch depth".into(),
                size: usize::from(MAX_BRANCH_DEPTH).saturating_add(1),
                limit: usize::from(MAX_BRANCH_DEPTH),
            })?;

        let slot_idx_u32 = match self.branches.free_slots.pop() {
            Some(idx) => idx,
            None => {
                let idx = u32::try_from(self.branches.slots.len())
                    .map_err(|_| overflow("branch slots"))?;
                self.branches.slots.push(BranchSlot {
                    generation: 0,
                    branch: None,
                });
                idx
            }
        };
        let slot_idx = usize::try_from(slot_idx_u32).map_err(|_| overflow("branch slot"))?;
        let generation = self
            .branches
            .slots
            .get(slot_idx)
            .ok_or_else(|| invalid("branch slot", "missing"))?
            .generation;
        let id = BranchId::from_parts(slot_idx_u32, generation);
        let created_at_ms = self.clock_ms;

        let branch = SimBranch {
            id,
            name: name.clone(),
            parent: parent_id,
            depth,
            fork_rev,
            rev: fork_rev,
            created_at_ms,
            ttl_ms,
            writes: BTreeMap::new(),
            overlay_bytes: 0,
            children: BTreeSet::new(),
        };
        let slot = self
            .branches
            .slots
            .get_mut(slot_idx)
            .ok_or_else(|| invalid("branch slot", "missing"))?;
        slot.branch = Some(branch);
        self.branches.by_name.insert(name.clone(), id);
        if parent_id == BranchId::MAIN {
            self.branches.main_children.insert(id);
        } else {
            self.branches.get_mut(parent_id)?.children.insert(id);
        }
        self.branches.live_children = self
            .branches
            .live_children
            .checked_add(1)
            .ok_or_else(|| overflow("live branches"))?;

        Ok(BranchInfo {
            id,
            name,
            parent: Some(resolved_parent_name),
            fork_rev,
            created_at_ms,
            overlay_bytes: 0,
            ttl_ms,
        })
    }

    fn list_branches(&mut self) -> Result<Vec<BranchInfo>, Refusal> {
        self.expire_stale_branches()?;
        let mut out = Vec::with_capacity(self.branches.live_children.saturating_add(1));
        out.push(BranchInfo {
            id: BranchId::MAIN,
            name: BranchName::main(),
            parent: None,
            fork_rev: 0,
            created_at_ms: 0,
            overlay_bytes: 0,
            ttl_ms: None,
        });
        for id in self.branches.by_name.values() {
            let b = self.branches.get(*id)?;
            let parent_name = self.branches.name_of(b.parent)?;
            out.push(BranchInfo {
                id: b.id,
                name: b.name.clone(),
                parent: Some(parent_name),
                fork_rev: b.fork_rev,
                created_at_ms: b.created_at_ms,
                overlay_bytes: b.overlay_bytes,
                ttl_ms: b.ttl_ms,
            });
        }
        Ok(out)
    }

    /// Collects the non-main branches in `branch_id`'s ancestor chain together with the `main`
    /// snapshot revision that chain falls through to.
    fn collect_chain_branches(
        &self,
        branch_id: BranchId,
        chain: &mut BTreeSet<BranchId>,
        until: Instant,
    ) -> Result<Rev, Refusal> {
        let mut cur = branch_id;
        let mut main_rev = self.head;
        let mut steps = 0usize;
        let max_steps = usize::from(MAX_BRANCH_DEPTH).saturating_add(1);
        while cur != BranchId::MAIN {
            in_time(until)?;
            if steps >= max_steps {
                return Err(invalid("branch chain", "depth limit exceeded"));
            }
            steps = steps
                .checked_add(1)
                .ok_or_else(|| overflow("branch chain"))?;
            let b = self.branches.get(cur)?;
            chain.insert(cur);
            if b.parent == BranchId::MAIN {
                main_rev = b.fork_rev.min(self.head);
            }
            cur = b.parent;
        }
        Ok(main_rev)
    }

    fn diff_branch(
        &mut self,
        branch_name: &BranchName,
        against: Option<&BranchName>,
        after: Option<&BranchDiffCursor>,
        max_entries: usize,
        until: Instant,
    ) -> Result<BranchDiffPage, Refusal> {
        self.expire_stale_branches()?;
        self.diff_branch_resolved(branch_name, against, after, max_entries, until)
    }

    fn diff_branch_resolved(
        &self,
        branch_name: &BranchName,
        against: Option<&BranchName>,
        after: Option<&BranchDiffCursor>,
        max_entries: usize,
        until: Instant,
    ) -> Result<BranchDiffPage, Refusal> {
        let branch_id = self.branches.resolve_id(branch_name)?;
        let mut out = Vec::new();
        match against {
            None => {
                if branch_id == BranchId::MAIN {
                    return Ok(BranchDiffPage {
                        entries: out,
                        more: false,
                    });
                }
                let b = self.branches.get(branch_id)?;
                let parent_id = b.parent;
                let fork_rev = b.fork_rev;
                let start = match after {
                    Some(c) => Bound::Excluded((c.family.clone(), c.key.clone())),
                    None => Bound::Unbounded,
                };
                for ((fam, k), history) in b.writes.range((start, Bound::Unbounded)) {
                    in_time(until)?;
                    let branch_val = history.last().and_then(|(_, v)| v.as_deref());
                    let base_val = self
                        .branch_row(parent_id, fam, k, fork_rev)?
                        .map(|r| r.value);
                    let kind = match (base_val.as_deref(), branch_val) {
                        (None, Some(_)) => Some(BranchDiffKind::Added),
                        (Some(_), None) => Some(BranchDiffKind::Removed),
                        (Some(a), Some(b_v)) if a != b_v => Some(BranchDiffKind::Modified),
                        _ => None,
                    };
                    if let Some(kind) = kind {
                        out.push(BranchDiffEntry {
                            family: fam.clone(),
                            key: k.clone(),
                            kind,
                        });
                        if out.len() > max_entries {
                            break;
                        }
                    }
                }
            }
            Some(other_name) => {
                let other_id = self.branches.resolve_id(other_name)?;
                if branch_id == other_id {
                    return Ok(BranchDiffPage {
                        entries: out,
                        more: false,
                    });
                }
                let mut chain_ids = BTreeSet::new();
                let left_main_rev =
                    self.collect_chain_branches(branch_id, &mut chain_ids, until)?;
                let right_main_rev =
                    self.collect_chain_branches(other_id, &mut chain_ids, until)?;
                let mut sources: Vec<DiffSource<'_>> =
                    Vec::with_capacity(chain_ids.len().saturating_add(1));
                for id in chain_ids {
                    let b = self.branches.get(id)?;
                    sources.push(DiffSource::overlay(&b.writes, after));
                }
                if left_main_rev != right_main_rev {
                    sources.push(DiffSource::versions(&self.versions, after));
                }
                let mut heap: BinaryHeap<Reverse<(DiffKeyRef<'_>, usize)>> =
                    BinaryHeap::with_capacity(sources.len());
                for (idx, src) in sources.iter().enumerate() {
                    if let Some(k) = src.current() {
                        heap.push(Reverse((k, idx)));
                    }
                }
                while let Some(Reverse((min_key, src_idx))) = heap.pop() {
                    in_time(until)?;
                    if let Some(src) = sources.get_mut(src_idx) {
                        src.advance();
                        if let Some(next_key) = src.current() {
                            heap.push(Reverse((next_key, src_idx)));
                        }
                    }
                    while heap.peek().is_some_and(|Reverse((k, _))| *k == min_key) {
                        if let Some(Reverse((_, dup_idx))) = heap.pop()
                            && let Some(src) = sources.get_mut(dup_idx)
                        {
                            src.advance();
                            if let Some(next_key) = src.current() {
                                heap.push(Reverse((next_key, dup_idx)));
                            }
                        }
                    }
                    let (fam, k) = min_key;
                    let left = self
                        .branch_row(branch_id, fam, k, u64::MAX)?
                        .map(|r| r.value);
                    let right = self
                        .branch_row(other_id, fam, k, u64::MAX)?
                        .map(|r| r.value);
                    let kind = match (right.as_deref(), left.as_deref()) {
                        (None, Some(_)) => Some(BranchDiffKind::Added),
                        (Some(_), None) => Some(BranchDiffKind::Removed),
                        (Some(a), Some(b_v)) if a != b_v => Some(BranchDiffKind::Modified),
                        _ => None,
                    };
                    if let Some(kind) = kind {
                        out.push(BranchDiffEntry {
                            family: fam.to_owned(),
                            key: k.to_vec(),
                            kind,
                        });
                        if out.len() > max_entries {
                            break;
                        }
                    }
                }
            }
        }
        let more = out.len() > max_entries;
        out.truncate(max_entries);
        Ok(BranchDiffPage { entries: out, more })
    }

    fn max_child_fork_rev(
        &self,
        branch_id: BranchId,
        exclude: Option<BranchId>,
    ) -> Result<Option<Rev>, Refusal> {
        let b = self.branches.get(branch_id)?;
        let mut max_fork: Option<Rev> = None;
        for &cid in &b.children {
            if Some(cid) == exclude {
                continue;
            }
            let child_fork = self.branches.get(cid)?.fork_rev;
            max_fork = Some(max_fork.map_or(child_fork, |cur| cur.max(child_fork)));
        }
        Ok(max_fork)
    }

    /// Reclaims unpinned historical entries from `branch_id.writes` after a direct child is
    /// removed, keeping the newest entry plus any older entry pinned by a remaining child's
    /// `fork_rev`. Updates `branch.overlay_bytes` and `branches.total_overlay_bytes`.
    fn gc_branch_history(&mut self, branch_id: BranchId) -> Result<(), Refusal> {
        if branch_id == BranchId::MAIN {
            return Ok(());
        }
        let child_forks: Vec<Rev> = {
            let b = self.branches.get(branch_id)?;
            let mut forks = Vec::with_capacity(b.children.len());
            for &cid in &b.children {
                forks.push(self.branches.get(cid)?.fork_rev);
            }
            forks
        };
        let b = self.branches.get_mut(branch_id)?;
        let mut freed = 0u64;
        for ((fam, k), hist) in &mut b.writes {
            if hist.len() <= 1 {
                continue;
            }
            let last_idx = hist.len().saturating_sub(1);
            let mut keep_indices = BTreeSet::new();
            keep_indices.insert(last_idx);
            for &fork_rev in &child_forks {
                let idx = hist.partition_point(|(r, _)| *r <= fork_rev);
                if let Some(prev) = idx.checked_sub(1) {
                    keep_indices.insert(prev);
                }
            }
            if keep_indices.len() == hist.len() {
                continue;
            }
            let mut retained = Vec::with_capacity(keep_indices.len());
            for (idx, entry) in hist.drain(..).enumerate() {
                if keep_indices.contains(&idx) {
                    retained.push(entry);
                } else {
                    let bytes = Self::overlay_entry_bytes(fam, k, entry.1.as_deref())?;
                    freed = freed
                        .checked_add(bytes)
                        .ok_or_else(|| overflow("branch overlay bytes"))?;
                }
            }
            *hist = retained;
        }
        if freed > 0 {
            b.overlay_bytes = b
                .overlay_bytes
                .checked_sub(freed)
                .ok_or_else(|| overflow("branch overlay bytes"))?;
            self.branches.total_overlay_bytes = self
                .branches
                .total_overlay_bytes
                .checked_sub(freed)
                .ok_or_else(|| overflow("branch overlay bytes"))?;
        }
        Ok(())
    }

    fn branch_commit(&mut self, branch_name: &BranchName, tx: &Tx) -> Result<(Rev, bool), Refusal> {
        self.expire_stale_branches()?;
        let branch_id = self.branches.resolve_id(branch_name)?;
        if branch_id == BranchId::MAIN {
            let rev = self.commit(tx)?;
            return Ok((rev, true));
        }
        for c in &tx.conds {
            let (Cond::Absent { family: f, key: k }
            | Cond::At {
                family: f, key: k, ..
            }) = c;
            let now = self.branch_row(branch_id, f, k, u64::MAX)?.map(|r| r.rev);
            let holds = match c {
                Cond::Absent { .. } => now.is_none(),
                Cond::At { rev, .. } => now == Some(*rev),
            };
            if !holds {
                return Err(Refusal::Conflict {
                    family: f.clone(),
                    key: k.clone(),
                    at: now,
                });
            }
        }
        if tx.writes.is_empty() {
            return Ok((self.branches.get(branch_id)?.rev, false));
        }
        let mut last: BTreeMap<BranchKey, Option<Vec<u8>>> = BTreeMap::new();
        for w in &tx.writes {
            match w {
                Write::Put {
                    family: f,
                    key: k,
                    value: v,
                } => {
                    last.insert((f.clone(), k.clone()), Some(v.clone()));
                }
                Write::Delete { family: f, key: k } => {
                    last.insert((f.clone(), k.clone()), None);
                }
            }
        }
        let max_child_fork = self.max_child_fork_rev(branch_id, None)?;
        let (release_bytes, add_bytes, next_rev) = {
            let b = self.branches.get(branch_id)?;
            let next_rev = b.rev.checked_add(1).ok_or_else(|| overflow("branch rev"))?;
            let mut release = 0u64;
            let mut add = 0u64;
            for ((f, k), new_val) in &last {
                if let Some((old_rev, old_val)) = b
                    .writes
                    .get(&(f.clone(), k.clone()))
                    .and_then(|hist| hist.last())
                {
                    let pinned_by_child = max_child_fork.is_some_and(|mf| *old_rev <= mf);
                    if !pinned_by_child {
                        let old_bytes = Self::overlay_entry_bytes(f, k, old_val.as_deref())?;
                        release = release
                            .checked_add(old_bytes)
                            .ok_or_else(|| overflow("branch overlay bytes"))?;
                    }
                }
                let new_bytes = Self::overlay_entry_bytes(f, k, new_val.as_deref())?;
                add = add
                    .checked_add(new_bytes)
                    .ok_or_else(|| overflow("branch overlay bytes"))?;
            }
            (release, add, next_rev)
        };
        let next_total = self
            .branches
            .total_overlay_bytes
            .checked_sub(release_bytes)
            .and_then(|n| n.checked_add(add_bytes))
            .ok_or_else(|| overflow("branch overlay bytes"))?;
        if next_total > self.budgets.branch_overlay_bytes {
            return Err(Refusal::Full {
                limit: usize::try_from(self.budgets.branch_overlay_bytes).unwrap_or(usize::MAX),
            });
        }
        let b = self.branches.get_mut(branch_id)?;
        let next_branch_bytes = b
            .overlay_bytes
            .checked_sub(release_bytes)
            .and_then(|n| n.checked_add(add_bytes))
            .ok_or_else(|| overflow("branch overlay bytes"))?;
        for (bk, new_val) in last {
            let hist = b.writes.entry(bk).or_default();
            let replace_tail = hist
                .last()
                .is_some_and(|(old_rev, _)| !max_child_fork.is_some_and(|mf| *old_rev <= mf));
            if replace_tail {
                if let Some(tail) = hist.last_mut() {
                    *tail = (next_rev, new_val);
                }
            } else {
                hist.push((next_rev, new_val));
            }
        }
        b.overlay_bytes = next_branch_bytes;
        b.rev = next_rev;
        self.branches.total_overlay_bytes = next_total;
        Ok((next_rev, false))
    }

    fn release_leaf_branch(&mut self, branch_id: BranchId) -> Result<(), Refusal> {
        let slot_idx = usize::try_from(branch_id.slot()).map_err(|_| overflow("branch slot"))?;
        let branch = {
            let slot = self
                .branches
                .slots
                .get_mut(slot_idx)
                .filter(|s| s.generation == branch_id.generation())
                .ok_or_else(|| invalid("branch", "does not exist"))?;
            let removed = slot
                .branch
                .take()
                .ok_or_else(|| invalid("branch", "does not exist"))?;
            if let Some(next_gen) = slot.generation.checked_add(1) {
                slot.generation = next_gen;
                self.branches.free_slots.push(branch_id.slot());
            }
            removed
        };
        self.branches.by_name.remove(&branch.name);
        if branch.parent == BranchId::MAIN {
            self.branches.main_children.remove(&branch_id);
            self.compaction
                .on_main_child_released(branch.fork_rev, self.horizon);
        } else {
            self.branches
                .get_mut(branch.parent)?
                .children
                .remove(&branch_id);
        }
        self.branches.live_children = self
            .branches
            .live_children
            .checked_sub(1)
            .ok_or_else(|| overflow("live branches"))?;
        self.branches.total_overlay_bytes = self
            .branches
            .total_overlay_bytes
            .checked_sub(branch.overlay_bytes)
            .ok_or_else(|| overflow("branch overlay bytes"))?;
        if branch.parent != BranchId::MAIN {
            self.gc_branch_history(branch.parent)?;
        }
        Ok(())
    }

    fn drop_branch(&mut self, branch_name: &BranchName) -> Result<(), Refusal> {
        if branch_name.is_main() {
            return Err(invalid("branch", "main cannot be dropped"));
        }
        self.expire_stale_branches()?;
        let branch_id = self.branches.resolve_id(branch_name)?;
        if !self.branches.get(branch_id)?.children.is_empty() {
            return Err(invalid("branch", "has live child branches"));
        }
        self.release_leaf_branch(branch_id)
    }

    fn merge_branch(
        &mut self,
        branch_name: &BranchName,
        strategy: MergeStrategy,
    ) -> Result<(MergeOutcome, bool), Refusal> {
        if branch_name.is_main() {
            return Err(invalid("branch", "main has no parent to merge into"));
        }
        self.expire_stale_branches()?;
        let branch_id = self.branches.resolve_id(branch_name)?;
        let (parent_id, fork_rev, branch_overlay_bytes, head_writes) = {
            let b = self.branches.get(branch_id)?;
            if !b.children.is_empty() {
                return Err(invalid("branch", "has live child branches"));
            }
            let mut entries: Vec<(BranchKey, Option<Vec<u8>>)> = Vec::with_capacity(b.writes.len());
            for (bk, hist) in &b.writes {
                let val = hist.last().and_then(|(_, v)| v.clone());
                entries.push((bk.clone(), val));
            }
            (b.parent, b.fork_rev, b.overlay_bytes, entries)
        };

        let mut conflicts = Vec::new();
        let mut conflict_keys = BTreeSet::new();
        for ((fam, k), branch_val) in &head_writes {
            let base_value = self
                .branch_row(parent_id, fam, k, fork_rev)?
                .map(|r| r.value);
            let target_value = self
                .branch_row(parent_id, fam, k, u64::MAX)?
                .map(|r| r.value);
            if base_value != target_value {
                conflicts.push(MergeConflict {
                    family: fam.clone(),
                    key: k.clone(),
                    base_value,
                    branch_value: branch_val.clone(),
                    target_value,
                });
                conflict_keys.insert((fam.clone(), k.clone()));
            }
        }

        if strategy == MergeStrategy::FailOnConflict && !conflicts.is_empty() {
            return Ok((MergeOutcome::Conflicted { conflicts }, false));
        }

        let to_apply: Vec<(BranchKey, Option<Vec<u8>>)> = match strategy {
            MergeStrategy::FailOnConflict | MergeStrategy::PreferBranch => head_writes,
            MergeStrategy::PreferTarget => head_writes
                .into_iter()
                .filter(|(bk, _)| !conflict_keys.contains(bk))
                .collect(),
        };
        let applied = to_apply.len();

        if parent_id == BranchId::MAIN {
            let rev = if applied == 0 {
                self.head
            } else {
                let writes = to_apply
                    .into_iter()
                    .map(|((fam, k), val)| match val {
                        Some(value) => Write::Put {
                            family: fam,
                            key: k,
                            value,
                        },
                        None => Write::Delete {
                            family: fam,
                            key: k,
                        },
                    })
                    .collect();
                let merge_tx = Tx {
                    conds: Vec::new(),
                    writes,
                };
                transaction(&merge_tx)?;
                self.commit(&merge_tx)?
            };
            self.release_leaf_branch(branch_id)?;
            return Ok((MergeOutcome::Merged { rev, applied }, applied > 0));
        }

        let remaining_parent_max_fork = self.max_child_fork_rev(parent_id, Some(branch_id))?;
        let (parent_release, parent_add, next_parent_rev) = {
            let p = self.branches.get(parent_id)?;
            let next_rev = if applied == 0 {
                p.rev
            } else {
                p.rev.checked_add(1).ok_or_else(|| overflow("branch rev"))?
            };
            let mut release = 0u64;
            let mut add = 0u64;
            for ((fam, k), new_val) in &to_apply {
                if let Some((old_rev, old_val)) = p
                    .writes
                    .get(&(fam.clone(), k.clone()))
                    .and_then(|hist| hist.last())
                {
                    let pinned = remaining_parent_max_fork.is_some_and(|mf| *old_rev <= mf);
                    if !pinned {
                        let old_bytes = Self::overlay_entry_bytes(fam, k, old_val.as_deref())?;
                        release = release
                            .checked_add(old_bytes)
                            .ok_or_else(|| overflow("branch overlay bytes"))?;
                    }
                }
                let new_bytes = Self::overlay_entry_bytes(fam, k, new_val.as_deref())?;
                add = add
                    .checked_add(new_bytes)
                    .ok_or_else(|| overflow("branch overlay bytes"))?;
            }
            (release, add, next_rev)
        };
        let net_total = self
            .branches
            .total_overlay_bytes
            .checked_sub(branch_overlay_bytes)
            .and_then(|n| n.checked_sub(parent_release))
            .and_then(|n| n.checked_add(parent_add))
            .ok_or_else(|| overflow("branch overlay bytes"))?;
        if net_total > self.budgets.branch_overlay_bytes {
            return Err(Refusal::Full {
                limit: usize::try_from(self.budgets.branch_overlay_bytes).unwrap_or(usize::MAX),
            });
        }

        // All fallible budget checks passed: detach `branch_id` first (reclaiming its bytes and
        // GC'ing parent history pinned solely by `branch_id`), then apply writes to `parent_id`.
        self.release_leaf_branch(branch_id)?;
        let p = self.branches.get_mut(parent_id)?;
        let next_parent_bytes = p
            .overlay_bytes
            .checked_sub(parent_release)
            .and_then(|n| n.checked_add(parent_add))
            .ok_or_else(|| overflow("branch overlay bytes"))?;
        for (bk, new_val) in to_apply {
            let hist = p.writes.entry(bk).or_default();
            let replace_tail = hist.last().is_some_and(|(old_rev, _)| {
                !remaining_parent_max_fork.is_some_and(|mf| *old_rev <= mf)
            });
            if replace_tail {
                if let Some(tail) = hist.last_mut() {
                    *tail = (next_parent_rev, new_val);
                }
            } else {
                hist.push((next_parent_rev, new_val));
            }
        }
        p.overlay_bytes = next_parent_bytes;
        p.rev = next_parent_rev;
        self.branches.total_overlay_bytes = self
            .branches
            .total_overlay_bytes
            .checked_sub(parent_release)
            .and_then(|n| n.checked_add(parent_add))
            .ok_or_else(|| overflow("branch overlay bytes"))?;
        Ok((
            MergeOutcome::Merged {
                rev: next_parent_rev,
                applied,
            },
            false,
        ))
    }

    fn register_view(&mut self, name: ViewName) -> Result<(), Refusal> {
        if self.views.views.contains_key(&name) {
            return Err(invalid("view", "already exists"));
        }
        if self.views.views.len() >= self.budgets.max_views {
            return Err(Refusal::Full {
                limit: self.budgets.max_views,
            });
        }
        let generation = self
            .views
            .next_generation
            .checked_add(1)
            .ok_or_else(|| overflow("view generation"))?;
        self.views.next_generation = generation;
        self.views.views.insert(
            name.clone(),
            SimView {
                name,
                generation,
                latest_epoch: 0,
                epochs: Vec::new(),
                bytes: 0,
            },
        );
        Ok(())
    }

    fn publish_view_deltas(
        &mut self,
        name: &ViewName,
        rows: Vec<ViewDeltaRow>,
    ) -> Result<(u64, bool), Refusal> {
        let mut batch_bytes = 0usize;
        for row in &rows {
            row.validate()?;
            batch_bytes = batch_bytes
                .checked_add(row.byte_size()?)
                .ok_or_else(|| overflow("view delta bytes"))?;
        }
        if !self.views.views.contains_key(name) {
            return Err(invalid("view", "does not exist"));
        }
        if rows.is_empty() {
            let current = self
                .views
                .views
                .get(name)
                .ok_or_else(|| invalid("view", "does not exist"))?
                .latest_epoch;
            return Ok((current, false));
        }
        let next_total = self
            .views
            .total_delta_bytes
            .checked_add(batch_bytes)
            .ok_or_else(|| overflow("view delta bytes"))?;
        if next_total > self.budgets.view_delta_bytes {
            return Err(Refusal::Full {
                limit: self.budgets.view_delta_bytes,
            });
        }
        let view = self
            .views
            .views
            .get_mut(name)
            .ok_or_else(|| invalid("view", "does not exist"))?;
        let next_epoch = view
            .latest_epoch
            .checked_add(1)
            .ok_or_else(|| overflow("view epoch"))?;
        let next_view_bytes = view
            .bytes
            .checked_add(batch_bytes)
            .ok_or_else(|| overflow("view delta bytes"))?;
        view.epochs.push(SimViewEpoch {
            epoch: next_epoch,
            rows,
        });
        view.latest_epoch = next_epoch;
        view.bytes = next_view_bytes;
        self.views.total_delta_bytes = next_total;
        Ok((next_epoch, true))
    }

    fn drop_view(&mut self, name: &ViewName) -> Result<(), Refusal> {
        let removed = self
            .views
            .views
            .remove(name)
            .ok_or_else(|| invalid("view", "does not exist"))?;
        self.views.total_delta_bytes = self
            .views
            .total_delta_bytes
            .checked_sub(removed.bytes)
            .ok_or_else(|| overflow("view delta bytes"))?;
        Ok(())
    }

    fn read_view_deltas(
        &self,
        name: &ViewName,
        since: ViewCursor,
        max_rows: usize,
    ) -> Result<(Vec<ViewDeltaBatch>, ViewCursor), Refusal> {
        let view = self
            .views
            .views
            .get(name)
            .ok_or_else(|| invalid("view", "does not exist"))?;
        if since != ViewCursor::START && since.generation != view.generation {
            return Err(invalid(
                "view cursor",
                "cursor belongs to a different view generation",
            ));
        }
        if since.epoch > view.latest_epoch {
            return Err(Refusal::Ahead {
                asked: since.epoch,
                head: view.latest_epoch,
            });
        }
        let start_epoch_pos = view.epochs.partition_point(|ep| ep.epoch < since.epoch);
        if since.epoch > 0 {
            let ep = view
                .epochs
                .get(start_epoch_pos)
                .filter(|ep| ep.epoch == since.epoch)
                .ok_or_else(|| Refusal::Compacted {
                    asked: since.epoch,
                    horizon: view.epochs.first().map_or(0, |e| e.epoch),
                })?;
            let ep_len = u64::try_from(ep.rows.len()).map_err(|_| overflow("view epoch rows"))?;
            if since.seq > ep_len {
                return Err(invalid("view cursor", "seq exceeds epoch row count"));
            }
        }

        let mut remaining = max_rows;
        let mut out_bytes = 0usize;
        let mut cursor = ViewCursor {
            generation: view.generation,
            epoch: since.epoch,
            seq: since.seq,
        };
        let mut out = Vec::new();
        let tail = view.epochs.get(start_epoch_pos..).unwrap_or_default();
        'epochs: for ep in tail {
            if remaining == 0 {
                break;
            }
            let start_idx = if ep.epoch == since.epoch {
                usize::try_from(since.seq).map_err(|_| overflow("view cursor seq"))?
            } else {
                0
            };
            if start_idx >= ep.rows.len() {
                continue;
            }
            let header_bytes = view
                .name
                .as_str()
                .len()
                .checked_add(std::mem::size_of::<u64>())
                .ok_or_else(|| overflow("view delta batch"))?;
            let mut batch_rows = Vec::new();
            let mut end_idx = start_idx;
            for row in ep.rows.get(start_idx..).unwrap_or_default() {
                if remaining == 0 {
                    break;
                }
                let row_bytes = row.byte_size()?;
                let overhead = if batch_rows.is_empty() {
                    header_bytes
                } else {
                    0
                };
                let next_bytes = out_bytes
                    .checked_add(overhead)
                    .and_then(|n| n.checked_add(row_bytes))
                    .ok_or_else(|| overflow("view delta bytes"))?;
                if next_bytes > crate::RESULT_MAX && (!out.is_empty() || !batch_rows.is_empty()) {
                    if !batch_rows.is_empty() {
                        out.push(ViewDeltaBatch {
                            view: view.name.as_str().to_owned(),
                            epoch: ep.epoch,
                            rows: batch_rows,
                        });
                        cursor = ViewCursor {
                            generation: view.generation,
                            epoch: ep.epoch,
                            seq: u64::try_from(end_idx).map_err(|_| overflow("view cursor seq"))?,
                        };
                    }
                    break 'epochs;
                }
                batch_rows.push(row.clone());
                out_bytes = next_bytes;
                end_idx = end_idx
                    .checked_add(1)
                    .ok_or_else(|| overflow("view delta slice"))?;
                remaining = remaining
                    .checked_sub(1)
                    .ok_or_else(|| overflow("view delta remaining"))?;
            }
            if !batch_rows.is_empty() {
                out.push(ViewDeltaBatch {
                    view: view.name.as_str().to_owned(),
                    epoch: ep.epoch,
                    rows: batch_rows,
                });
                cursor = ViewCursor {
                    generation: view.generation,
                    epoch: ep.epoch,
                    seq: u64::try_from(end_idx).map_err(|_| overflow("view cursor seq"))?,
                };
            }
        }
        Ok((out, cursor))
    }

    fn register_arrow_query(&mut self, sql: &str, batch: ArrowBatch) -> Result<(), Refusal> {
        if sql.trim().is_empty() {
            return Err(invalid("SQL", "empty"));
        }
        bound("SQL", sql.len(), crate::SQL_MAX)?;
        batch.validate()?;
        let new_bytes = batch.byte_size()?;
        let old_bytes = self.arrow.queries.get(sql).map_or(0, |(_, bytes)| *bytes);
        let next_total = self
            .arrow
            .total_bytes
            .checked_sub(old_bytes)
            .and_then(|n| n.checked_add(new_bytes))
            .ok_or_else(|| overflow("columnar bytes"))?;
        if next_total > self.budgets.columnar_bytes {
            return Err(Refusal::Full {
                limit: self.budgets.columnar_bytes,
            });
        }
        self.arrow
            .queries
            .insert(sql.to_owned(), (batch, new_bytes));
        self.arrow.total_bytes = next_total;
        Ok(())
    }
}

impl SimRecords {
    /// An empty store that holds what `limits` say.
    pub fn new(limits: SimLimits) -> Self {
        Self::with_budgets(limits, SimBudgets::derived_from(limits))
    }

    /// An empty store with explicit [`SimBudgets`] for branches, reactive views, and columnar
    /// Arrow fixtures.
    pub fn with_budgets(limits: SimLimits, budgets: SimBudgets) -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State {
                    limits,
                    budgets,
                    clock_ms: 0,
                    head: 0,
                    horizon: 0,
                    feed: 0,
                    live: 0,
                    versions: BTreeMap::new(),
                    by_rev: BTreeMap::new(),
                    newest: BTreeMap::new(),
                    compaction: Compaction::default(),
                    branches: BranchTable::new(),
                    views: ViewTable::default(),
                    arrow: ArrowTable::default(),
                }),
                changed: Condvar::new(),
                views_changed: Condvar::new(),
            }),
        }
    }

    /// Advances the simulator's deterministic millisecond clock used for [`BranchInfo::created_at_ms`]
    /// and branch `ttl_ms` expiration, immediately reaping any newly expired branches.
    pub fn advance_clock_ms(&self, delta_ms: u64) -> Result<u64, Refusal> {
        let mut st = self.state()?;
        let next = st
            .clock_ms
            .checked_add(delta_ms)
            .ok_or_else(|| overflow("simulator clock"))?;
        st.clock_ms = next;
        st.expire_stale_branches()?;
        Ok(next)
    }

    /// Registers a validated [`ArrowBatch`] to be served by [`ColumnarQueries::query_arrow`] for
    /// `sql`, charged against [`SimBudgets::columnar_bytes`].
    pub fn register_arrow_query(
        &self,
        sql: &str,
        batch: ArrowBatch,
        deadline: Instant,
    ) -> Result<(), Refusal> {
        in_time(deadline)?;
        self.state()?.register_arrow_query(sql, batch)
    }

    fn state(&self) -> Result<MutexGuard<'_, State>, Refusal> {
        self.inner.state.lock().map_err(poisoned)
    }
}

impl Branches for SimRecords {
    fn create_branch(
        &self,
        name: &str,
        parent: Option<&str>,
        ttl_ms: Option<u64>,
        deadline: Instant,
    ) -> Result<BranchInfo, Refusal> {
        in_time(deadline)?;
        let name = BranchName::parse(name)?;
        let parent_name = match parent {
            None => None,
            Some(raw) => Some(BranchName::parse(raw)?),
        };
        check_ttl_ms(ttl_ms)?;
        self.state()?.create_branch(name, parent_name, ttl_ms)
    }

    fn list_branches(&self, deadline: Instant) -> Result<Vec<BranchInfo>, Refusal> {
        in_time(deadline)?;
        self.state()?.list_branches()
    }

    fn diff_branch(
        &self,
        branch: &str,
        against: Option<&str>,
        after: Option<&BranchDiffCursor>,
        max_entries: usize,
        deadline: Instant,
    ) -> Result<BranchDiffPage, Refusal> {
        in_time(deadline)?;
        let branch_name = BranchName::parse(branch)?;
        let against_name = match against {
            None => None,
            Some(raw) => Some(BranchName::parse(raw)?),
        };
        if let Some(cursor) = after {
            cursor.validate()?;
        }
        let max_entries = limit(max_entries)?;
        self.state()?.diff_branch(
            &branch_name,
            against_name.as_ref(),
            after,
            max_entries,
            deadline,
        )
    }

    fn merge_branch(
        &self,
        branch: &str,
        strategy: MergeStrategy,
        deadline: Instant,
    ) -> Result<MergeOutcome, Refusal> {
        in_time(deadline)?;
        let branch_name = BranchName::parse(branch)?;
        let (outcome, main_changed) = self.state()?.merge_branch(&branch_name, strategy)?;
        if main_changed {
            self.inner.changed.notify_all();
        }
        Ok(outcome)
    }

    fn drop_branch(&self, branch: &str, deadline: Instant) -> Result<(), Refusal> {
        in_time(deadline)?;
        let branch_name = BranchName::parse(branch)?;
        self.state()?.drop_branch(&branch_name)
    }
}

impl BranchStore for SimRecords {
    fn branch_get(
        &self,
        branch: &str,
        f: &str,
        k: &[u8],
        deadline: Instant,
    ) -> Result<Option<Row>, Refusal> {
        in_time(deadline)?;
        let branch_name = BranchName::parse(branch)?;
        family(f)?;
        key(k)?;
        let mut st = self.state()?;
        st.expire_stale_branches()?;
        let branch_id = st.branches.resolve_id(&branch_name)?;
        st.branch_row(branch_id, f, k, u64::MAX)
    }

    fn branch_commit(&self, branch: &str, tx: Tx, deadline: Instant) -> Result<Rev, Refusal> {
        in_time(deadline)?;
        let branch_name = BranchName::parse(branch)?;
        transaction(&tx)?;
        let (rev, main_changed) = self.state()?.branch_commit(&branch_name, &tx)?;
        if main_changed {
            self.inner.changed.notify_all();
        }
        Ok(rev)
    }
}

impl ReactiveViews for SimRecords {
    fn list_views(&self, deadline: Instant) -> Result<Vec<String>, Refusal> {
        in_time(deadline)?;
        let st = self.state()?;
        Ok(st
            .views
            .views
            .keys()
            .map(|n| n.as_str().to_owned())
            .collect())
    }

    fn poll_view_deltas(
        &self,
        view: &str,
        since: ViewCursor,
        max_rows: usize,
        deadline: Instant,
    ) -> Result<(Vec<ViewDeltaBatch>, ViewCursor), Refusal> {
        in_time(deadline)?;
        let name = ViewName::parse(view)?;
        since.validate()?;
        let max_rows = limit(max_rows)?;
        self.state()?.read_view_deltas(&name, since, max_rows)
    }

    fn wait_view_deltas(
        &self,
        view: &str,
        mut since: ViewCursor,
        max_rows: usize,
        deadline: Instant,
    ) -> Result<(Vec<ViewDeltaBatch>, ViewCursor), Refusal> {
        let name = ViewName::parse(view)?;
        since.validate()?;
        let max_rows = limit(max_rows)?;
        let mut st = self.state()?;
        loop {
            let (batches, next) = st.read_view_deltas(&name, since, max_rows)?;
            if !batches.is_empty() {
                return Ok((batches, next));
            }
            since = next;
            let left = deadline
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
                .ok_or(Refusal::Timeout)?;
            st = self
                .inner
                .views_changed
                .wait_timeout(st, left)
                .map_err(poisoned)?
                .0;
        }
    }
}

impl ReactiveViewDriver for SimRecords {
    fn register_view(&self, name: &str, deadline: Instant) -> Result<(), Refusal> {
        in_time(deadline)?;
        let name = ViewName::parse(name)?;
        self.state()?.register_view(name)
    }

    fn publish_view_deltas(
        &self,
        view: &str,
        rows: Vec<ViewDeltaRow>,
        deadline: Instant,
    ) -> Result<u64, Refusal> {
        in_time(deadline)?;
        let name = ViewName::parse(view)?;
        let (epoch, emitted) = self.state()?.publish_view_deltas(&name, rows)?;
        if emitted {
            self.inner.views_changed.notify_all();
        }
        Ok(epoch)
    }

    fn drop_view(&self, name: &str, deadline: Instant) -> Result<(), Refusal> {
        in_time(deadline)?;
        let name = ViewName::parse(name)?;
        self.state()?.drop_view(&name)?;
        self.inner.views_changed.notify_all();
        Ok(())
    }
}

impl ColumnarQueries for SimRecords {
    fn query_arrow(
        &self,
        sql: &str,
        params: &[Value],
        max_rows: usize,
        deadline: Instant,
    ) -> Result<ArrowBatch, Refusal> {
        in_time(deadline)?;
        validate_query_request(sql, params, max_rows)?;
        let st = self.state()?;
        let (batch, _) = st
            .arrow
            .queries
            .get(sql)
            .ok_or_else(|| invalid("SQL query", "no registered columnar dataset for query"))?;
        let take = max_rows.min(batch.row_count);
        batch.slice(0, take)
    }
}

impl ColumnarFixture for SimRecords {
    fn prepare_arrow_query(
        &self,
        expected: &ArrowBatch,
        deadline: Instant,
    ) -> Result<(String, Vec<Value>), Refusal> {
        in_time(deadline)?;
        expected.validate()?;
        let mut st = self.state()?;
        let id = st
            .arrow
            .next_query_id
            .checked_add(1)
            .ok_or_else(|| overflow("columnar query id"))?;
        let sql = format!("SELECT * FROM __conformance_arrow_{id}");
        st.register_arrow_query(&sql, expected.clone())?;
        st.arrow.next_query_id = id;
        Ok((sql, Vec::new()))
    }
}

impl Records for SimRecords {
    fn get(
        &self,
        f: &str,
        k: &[u8],
        at: Consistency,
        _until: Instant,
    ) -> Result<Option<Row>, Refusal> {
        family(f)?;
        key(k)?;
        let st = self.state()?;
        let at = st.snapshot(at)?;
        Ok(st.row(f, k, at))
    }

    fn scan(&self, f: &str, mut scan: Scan, until: Instant) -> Result<Page, Refusal> {
        family(f)?;
        scan.limit = limit(scan.limit)?;
        bound("prefix", scan.prefix.len(), crate::KEY_MAX)?;
        if let Some(after) = &scan.after {
            key(after)?;
        }
        self.state()?.scan(f, &scan, until)
    }

    fn commit(&self, tx: Tx, _until: Instant) -> Result<Rev, Refusal> {
        transaction(&tx)?;
        let rev = self.state()?.commit(&tx)?;
        self.inner.changed.notify_all();
        Ok(rev)
    }

    fn changes(&self, f: &str, after: Rev, n: usize, _until: Instant) -> Result<Changes, Refusal> {
        family(f)?;
        let n = limit(n)?;
        self.state()?.changes(f, after, n)
    }

    fn wait(&self, f: &str, after: Rev, until: Instant) -> Result<Rev, Refusal> {
        family(f)?;
        let mut st = self.state()?;
        loop {
            if let Some(rev) = st.changed(f, after)? {
                return Ok(rev);
            }
            let left = until
                .checked_duration_since(Instant::now())
                .filter(|d| !d.is_zero())
                .ok_or(Refusal::Timeout)?;
            st = self
                .inner
                .changed
                .wait_timeout(st, left)
                .map_err(poisoned)?
                .0;
        }
    }

    fn changed(&self, f: &str, after: Rev, _until: Instant) -> Result<Option<Rev>, Refusal> {
        family(f)?;
        self.state()?.changed(f, after)
    }

    fn head(&self, _until: Instant) -> Result<Rev, Refusal> {
        Ok(self.state()?.head)
    }

    fn compact(&self, before: Rev, until: Instant) -> Result<(), Refusal> {
        crate::compact(self, before, until)
    }

    fn compact_step(&self, before: Rev, until: Instant) -> Result<CompactionProgress, Refusal> {
        in_time(until)?;
        let progress = self.state()?.compact_step(before, until)?;
        // Waits from before the feed's new horizon are refused now, not left waiting.
        self.inner.changed.notify_all();
        Ok(progress)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::{cases, run};
    use std::time::Duration;

    /// The tests' bound on a call that never answers (docs/design/local-owner-transport.md, "The
    /// tests' budgets": HANG, measured there).
    const HANG: Duration = Duration::from_secs(120);

    fn until() -> Instant {
        Instant::now() + HANG
    }

    fn put(key: &str, value: &str) -> Write {
        Write::Put {
            family: "f".into(),
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    fn tx(writes: Vec<Write>) -> Tx {
        Tx {
            conds: Vec::new(),
            writes,
        }
    }

    /// The most any case writes: one row past a page (SCAN_MAX + 1, to show a scan's limit served
    /// as SCAN_MAX) or past a transaction (a row, then TX_MAX in one commit).
    fn roomy() -> SimLimits {
        let most = TX_MAX.max(crate::SCAN_MAX).saturating_add(1);
        SimLimits {
            rows: most,
            versions: most,
        }
    }

    /// CP-T1.5 (AC-T1.5.3): the simulator passes the Records suite, every case.
    #[test]
    fn the_simulator_passes_the_records_suite() {
        let report = run(&cases(), || Ok(SimRecords::new(roomy())), HANG);
        assert_eq!(report.passed.len(), cases().len(), "{:?}", report.failed);
    }

    /// CP-T1.5: past its live rows, or its versions, a commit is refused Full and writes nothing;
    /// a compaction frees the versions it drops, and the commit then goes in.
    #[test]
    fn its_rows_and_versions_are_bounded_and_say_so() {
        let r = SimRecords::new(SimLimits {
            rows: 2,
            versions: 4,
        });
        let first = r
            .commit(tx(vec![put("a", "1"), put("b", "1")]), until())
            .unwrap();
        assert_eq!(
            r.commit(tx(vec![put("c", "1")]), until()),
            Err(Refusal::Full { limit: 2 })
        );
        // A delete and a put in one commit stay within the rows.
        r.commit(
            tx(vec![
                Write::Delete {
                    family: "f".into(),
                    key: b"b".to_vec(),
                },
                put("c", "1"),
            ]),
            until(),
        )
        .unwrap();
        // Four versions held: a fifth is refused, and the head stays.
        let head = r.head(until()).unwrap();
        assert_eq!(
            r.commit(tx(vec![put("a", "2")]), until()),
            Err(Refusal::Full { limit: 4 })
        );
        assert_eq!(r.head(until()).unwrap(), head);
        assert_eq!(
            r.get("f", b"a", Consistency::Snapshot(first), until())
                .unwrap()
                .map(|x| x.value),
            Some(b"1".to_vec())
        );
        // Compacted to the head: b's put, hidden by its delete, goes (the delete, at the target,
        // stays).
        r.compact(head, until()).unwrap();
        r.commit(tx(vec![put("a", "2")]), until()).unwrap();
        assert_eq!(
            r.get("f", b"a", Consistency::Linearizable, until())
                .unwrap()
                .map(|x| x.value),
            Some(b"2".to_vec())
        );
    }

    /// CP-T1.5: a compaction steps at most TX_MAX versions at a time, keeps each key's version at
    /// its target and the deletes at it, and its horizons refuse what's before them.
    #[test]
    fn compaction_steps_are_bounded_and_keep_the_target_s_reads() {
        let r = SimRecords::new(SimLimits {
            rows: TX_MAX,
            versions: 3 * TX_MAX,
        });
        let keys: Vec<String> = (0..TX_MAX).map(|i| format!("k{i:04}")).collect();
        r.commit(tx(keys.iter().map(|k| put(k, "1")).collect()), until())
            .unwrap();
        let second = r
            .commit(tx(keys.iter().map(|k| put(k, "2")).collect()), until())
            .unwrap();
        let first = r.compact_step(second, until()).unwrap();
        assert_eq!(
            (first.visited, first.deleted, first.more),
            (TX_MAX, TX_MAX / 2, true)
        );
        assert_eq!(first.horizon, second);
        assert_eq!(first.feed, second - 1);
        let rest = r.compact_step(second, until()).unwrap();
        assert_eq!(
            (rest.visited, rest.deleted, rest.more, rest.completed),
            (TX_MAX, TX_MAX / 2, false, second)
        );
        assert_eq!(
            r.get("f", b"k0000", Consistency::Snapshot(second), until())
                .unwrap()
                .map(|x| x.value),
            Some(b"2".to_vec())
        );
        assert!(matches!(
            r.get("f", b"k0000", Consistency::Snapshot(second - 1), until()),
            Err(Refusal::Compacted { .. })
        ));
        assert_eq!(
            r.changes("f", second - 1, TX_MAX, until())
                .unwrap()
                .changes
                .len(),
            TX_MAX
        );
        assert!(matches!(
            r.changes("f", 0, 10, until()),
            Err(Refusal::Compacted { asked: 0, .. })
        ));
    }

    /// CP-T1.5: a wait left waiting when a compaction moves the feed past it is refused then.
    #[test]
    fn a_wait_overtaken_by_a_compaction_is_refused() {
        let r = SimRecords::new(roomy());
        let other = |v: &str| {
            tx(vec![Write::Put {
                family: "other".into(),
                key: b"x".to_vec(),
                value: v.as_bytes().to_vec(),
            }])
        };
        r.commit(other("1"), until()).unwrap();
        r.commit(other("2"), until()).unwrap();
        let head = r.commit(other("3"), until()).unwrap();
        let waited = std::thread::scope(|s| {
            let waiter = s.spawn(|| r.wait("f", 0, until()));
            r.compact(head, until()).unwrap();
            waiter.join().unwrap()
        });
        assert_eq!(
            waited,
            Err(Refusal::Compacted {
                asked: 0,
                horizon: head - 1
            })
        );
    }

    /// Item 10.1 (`CLAUDE.md §9`): the simulator passes the complete Branches conformance suite,
    /// including `BRANCH-12` via its harness clock hook.
    #[test]
    fn the_simulator_passes_the_branches_suite() {
        let suite = crate::conformance::branches::cases();
        let report =
            crate::conformance::branches::run(&suite, || Ok(SimRecords::new(roomy())), HANG);
        assert_eq!(report.passed.len(), suite.len(), "{:?}", report.failed);

        let clocked = SimRecords::new(roomy());
        crate::conformance::branches::ttl_expiry(
            &clocked,
            |ms| clocked.advance_clock_ms(ms),
            until(),
        )
        .unwrap();
    }

    /// Item 10.1 (`CLAUDE.md §2-§3`): branch count, overlay byte budget, and max depth are
    /// strictly bounded with typed refusals, and drop/merge reclaim 100% of overlay bytes.
    #[test]
    fn branch_budgets_and_depth_are_strictly_enforced() {
        let budgets = SimBudgets {
            max_branches: 2,
            branch_overlay_bytes: 32,
            max_views: 4,
            view_delta_bytes: 1024,
            columnar_bytes: 1024,
        };
        let sim = SimRecords::with_budgets(roomy(), budgets);
        sim.create_branch("b1", None, None, until()).unwrap();
        sim.create_branch("b2", None, None, until()).unwrap();
        assert_eq!(
            sim.create_branch("b3", None, None, until()),
            Err(Refusal::Full { limit: 2 })
        );

        // family "f" (1B) + key "k1" (2B) + value 20B = 23B <= 32B.
        sim.branch_put("b1", "f", b"k1", &[b'x'; 20], until())
            .unwrap();
        // Adding another 23B (total 46B > 32B) must be refused Full with zero partial mutation.
        assert_eq!(
            sim.branch_put("b2", "f", b"k2", &[b'y'; 20], until()),
            Err(Refusal::Full { limit: 32 })
        );
        assert_eq!(sim.branch_get("b2", "f", b"k2", until()).unwrap(), None);

        // Dropping b1 reclaims 100% of its 23B overlay so b2's write now fits!
        sim.drop_branch("b1", until()).unwrap();
        sim.branch_put("b2", "f", b"k2", &[b'y'; 20], until())
            .unwrap();
        assert_eq!(
            sim.branch_get("b2", "f", b"k2", until())
                .unwrap()
                .map(|r| r.value),
            Some(vec![b'y'; 20])
        );

        // Nesting past MAX_BRANCH_DEPTH (255) is refused TooLarge without recursion.
        let deep = SimRecords::with_budgets(
            roomy(),
            SimBudgets {
                max_branches: usize::from(crate::branch::MAX_BRANCH_DEPTH) + 2,
                ..SimBudgets::derived_from(roomy())
            },
        );
        let mut parent: Option<String> = None;
        for d in 1..=usize::from(crate::branch::MAX_BRANCH_DEPTH) {
            let name = format!("d{d}");
            deep.create_branch(&name, parent.as_deref(), None, until())
                .unwrap();
            parent = Some(name);
        }
        assert!(matches!(
            deep.create_branch("too-deep", parent.as_deref(), None, until()),
            Err(Refusal::TooLarge { limit, .. }) if limit == usize::from(crate::branch::MAX_BRANCH_DEPTH)
        ));
    }

    /// Item 10.2 (`CLAUDE.md §9`): the simulator passes the complete ReactiveViews conformance suite.
    #[test]
    fn the_simulator_passes_the_views_suite() {
        let suite = crate::conformance::views::cases();
        let report = crate::conformance::views::run(&suite, || Ok(SimRecords::new(roomy())), HANG);
        assert_eq!(report.passed.len(), suite.len(), "{:?}", report.failed);
    }

    /// Item 10.2 (`CLAUDE.md §2-§3`): reactive view count and delta-log byte budgets refuse
    /// cleanly with `Refusal::Full` and drop_view reclaims bytes.
    #[test]
    fn reactive_view_budgets_refuse_cleanly_and_reclaim_on_drop() {
        let budgets = SimBudgets {
            max_branches: 4,
            branch_overlay_bytes: 1024,
            max_views: 1,
            view_delta_bytes: 64,
            columnar_bytes: 1024,
        };
        let sim = SimRecords::with_budgets(roomy(), budgets);
        sim.register_view("v1", until()).unwrap();
        assert_eq!(
            sim.register_view("v2", until()),
            Err(Refusal::Full { limit: 1 })
        );
        let row = ViewDeltaRow {
            key: b"k".to_vec(),
            values: vec![Value::Blob(vec![0u8; 40])],
            weight: 1,
        };
        sim.publish_view_deltas("v1", vec![row.clone()], until())
            .unwrap();
        assert_eq!(
            sim.publish_view_deltas("v1", vec![row.clone()], until()),
            Err(Refusal::Full { limit: 64 })
        );
        sim.drop_view("v1", until()).unwrap();
        sim.register_view("v2", until()).unwrap();
        sim.publish_view_deltas("v2", vec![row], until()).unwrap();
        let (batches, _) = sim
            .poll_view_deltas("v2", ViewCursor::START, 8, until())
            .unwrap();
        assert_eq!(batches.len(), 1);
    }

    /// Item 12.1 (`CLAUDE.md §9`): ArrowBatch boundary validation and round-trip suite passes.
    #[test]
    fn arrow_batch_passes_the_validation_suite() {
        let suite = crate::conformance::arrow::batch_cases();
        let report = crate::conformance::arrow::run_batch(&suite);
        assert_eq!(report.passed.len(), suite.len(), "{:?}", report.failed);
    }

    /// Item 12.1 (`CLAUDE.md §9`): the simulator passes the ColumnarQueries Arrow suite.
    #[test]
    fn the_simulator_passes_the_arrow_query_suite() {
        let suite = crate::conformance::arrow::query_cases();
        let report =
            crate::conformance::arrow::run_queries(&suite, || Ok(SimRecords::new(roomy())), HANG);
        assert_eq!(report.passed.len(), suite.len(), "{:?}", report.failed);
    }

    /// Item 10.1 (`CLAUDE.md §2`): repeated overwrites bound overlay bytes, nested child drop GCs
    /// pinned parent history, compaction preserves live branch fork snapshots, and clock advances
    /// deterministically.
    #[test]
    fn branch_history_gc_compaction_pinning_and_clock() {
        let sim = SimRecords::new(roomy());
        sim.commit(tx(vec![put("k", "v1")]), until()).unwrap();
        assert_eq!(sim.advance_clock_ms(1_250).unwrap(), 1_250);
        let b1 = sim.create_branch("b1", None, Some(5_000), until()).unwrap();
        assert_eq!(b1.created_at_ms, 1_250);

        // Main moves ahead and compacts; live b1 must still see v1 at its fork_rev.
        sim.commit(tx(vec![put("k", "v2")]), until()).unwrap();
        let head = sim.commit(tx(vec![put("k", "v3")]), until()).unwrap();
        sim.compact(head, until()).unwrap();
        assert_eq!(
            sim.branch_get("b1", "f", b"k", until())
                .unwrap()
                .map(|r| r.value),
            Some(b"v1".to_vec())
        );

        // Overwriting a key repeatedly on leaf b1 keeps overlay_bytes flat at one entry (1+1+10=12B).
        for byte in *b"abc" {
            sim.branch_put("b1", "f", b"x", &[byte; 10], until())
                .unwrap();
        }
        let b1_bytes = |s: &SimRecords| {
            s.list_branches(until())
                .unwrap()
                .into_iter()
                .find(|b| b.name == "b1")
                .unwrap()
                .overlay_bytes
        };
        assert_eq!(b1_bytes(&sim), 12);

        // Forking b2 pins b1's x; overwriting x on b1 charges both entries (24B); dropping b2 GCs
        // the old version back down to 12B.
        sim.create_branch("b2", Some("b1"), None, until()).unwrap();
        sim.branch_put("b1", "f", b"x", &[b'd'; 10], until())
            .unwrap();
        assert_eq!(b1_bytes(&sim), 24);
        assert_eq!(
            sim.branch_get("b2", "f", b"x", until())
                .unwrap()
                .map(|r| r.value),
            Some(vec![b'c'; 10])
        );
        sim.drop_branch("b2", until()).unwrap();
        assert_eq!(b1_bytes(&sim), 12);
    }

    /// Item 12.1 (`CLAUDE.md §2-§3`): columnar fixture budgets refuse cleanly and unknown SQL
    /// queries return typed `Refusal::Invalid`.
    #[test]
    fn columnar_budget_and_unknown_query_refused() {
        let budgets = SimBudgets {
            max_branches: 2,
            branch_overlay_bytes: 1024,
            max_views: 2,
            view_delta_bytes: 1024,
            columnar_bytes: 32,
        };
        let sim = SimRecords::with_budgets(roomy(), budgets);
        let big = crate::conformance::arrow::sample_all_types_batch().unwrap();
        assert_eq!(
            sim.register_arrow_query("SELECT * FROM big", big, until()),
            Err(Refusal::Full { limit: 32 })
        );
        assert!(matches!(
            sim.query_arrow("SELECT 1", &[], 10, until()),
            Err(Refusal::Invalid { .. })
        ));
    }

    /// Boundary types: `BranchId` bit-packing and `BranchName`/`ViewName` conversions round-trip.
    #[test]
    fn branch_id_and_validated_names_round_trip() {
        let id = BranchId::from_parts(0x1234_5678, 0x9abc_def0);
        assert_eq!(id.slot(), 0x1234_5678);
        assert_eq!(id.generation(), 0x9abc_def0);
        assert_eq!(id.as_u64(), 0x1234_5678_9abc_def0);
        assert_eq!(BranchId::MAIN.slot(), 0);
        assert_eq!(BranchId::MAIN.generation(), 0);

        let bn = BranchName::try_from("agent/plan_1.0".to_owned()).unwrap();
        assert_eq!(bn.as_str(), "agent/plan_1.0");
        assert!(BranchName::try_from("bad..name".to_owned()).is_err());

        let vn = ViewName::try_from("ready_tasks.v1".to_owned()).unwrap();
        assert_eq!(vn.as_str(), "ready_tasks.v1");
        assert!(ViewName::try_from("bad/view".to_owned()).is_err());
    }

    /// Merging a branch with > TX_MAX net writes into main is refused `TooLarge` without mutating
    /// main or the branch, keeping `Records::changes` readable.
    #[test]
    fn oversized_branch_merge_refused_and_changes_stay_readable() {
        let sim = SimRecords::new(SimLimits {
            rows: 5_000,
            versions: 5_000,
        });
        let seed = sim.commit(tx(vec![put("seed", "x")]), until()).unwrap();
        sim.create_branch("big", None, None, until()).unwrap();
        for chunk in 0..2 {
            let writes = (0..600)
                .map(|i| put(&format!("k{chunk}-{i:04}"), "v"))
                .collect();
            sim.branch_commit("big", tx(writes), until()).unwrap();
        }
        let err = sim
            .merge_branch("big", MergeStrategy::FailOnConflict, until())
            .unwrap_err();
        assert_eq!(
            err,
            Refusal::TooLarge {
                what: "writes".into(),
                size: 1200,
                limit: TX_MAX,
            }
        );
        assert_eq!(sim.head(until()).unwrap(), seed);
        let feed = sim.changes("f", 0, TX_MAX, until()).unwrap();
        assert_eq!(feed.changes.len(), 1);
        assert_eq!(feed.head, seed);

        // Aggregate REQUEST_MAX bytes (33 x 1 MiB across 2 branch commits) is also refused TooLarge.
        sim.create_branch("heavy", None, None, until()).unwrap();
        let mib = vec![b'z'; crate::VALUE_MAX];
        for batch in [0..17usize, 17..33usize] {
            let writes = batch
                .map(|i| Write::Put {
                    family: "f".into(),
                    key: format!("big-{i:02}").into_bytes(),
                    value: mib.clone(),
                })
                .collect();
            sim.branch_commit("heavy", tx(writes), until()).unwrap();
        }
        let byte_err = sim
            .merge_branch("heavy", MergeStrategy::FailOnConflict, until())
            .unwrap_err();
        assert!(matches!(
            byte_err,
            Refusal::TooLarge { limit, .. } if limit == crate::REQUEST_MAX
        ));
        assert_eq!(sim.head(until()).unwrap(), seed);
    }

    /// Dropping or merging a direct child of `main` re-arms compaction so previously pinned
    /// obsolete versions are reclaimed on subsequent `compact` calls (both tight-limit and
    /// multi-step > TX_MAX sweeps).
    #[test]
    fn releasing_main_child_rearms_compaction_and_reclaims_versions() {
        let sim = SimRecords::new(SimLimits {
            rows: 10,
            versions: 2,
        });
        sim.commit(tx(vec![put("k", "v1")]), until()).unwrap();
        sim.create_branch("b", None, None, until()).unwrap();
        let head = sim.commit(tx(vec![put("k", "v2")]), until()).unwrap();
        sim.compact(head, until()).unwrap();
        sim.drop_branch("b", until()).unwrap();
        sim.compact(head, until()).unwrap();
        let r3 = sim.commit(tx(vec![put("k", "v3")]), until()).unwrap();
        assert_eq!(r3, 3);

        // Multi-step (> TX_MAX) pinned versions must all reclaim through `compact` after drop.
        let wide = SimRecords::new(SimLimits {
            rows: TX_MAX + 50,
            versions: 2 * (TX_MAX + 50),
        });
        let batch1: Vec<Write> = (0..TX_MAX).map(|i| put(&format!("a{i:04}"), "1")).collect();
        let batch2: Vec<Write> = (0..50).map(|i| put(&format!("z{i:04}"), "1")).collect();
        wide.commit(tx(batch1), until()).unwrap();
        wide.commit(tx(batch2), until()).unwrap();
        wide.create_branch("pin", None, None, until()).unwrap();
        let up1: Vec<Write> = (0..TX_MAX).map(|i| put(&format!("a{i:04}"), "2")).collect();
        let up2: Vec<Write> = (0..50).map(|i| put(&format!("z{i:04}"), "2")).collect();
        wide.commit(tx(up1), until()).unwrap();
        let whead = wide.commit(tx(up2), until()).unwrap();
        wide.compact(whead, until()).unwrap();
        // Store is full at 2 * (TX_MAX + 50) versions while `pin` holds the old copies.
        assert!(matches!(
            wide.commit(tx(vec![put("a0000", "3")]), until()),
            Err(Refusal::Full { .. })
        ));
        wide.drop_branch("pin", until()).unwrap();
        wide.compact(whead, until()).unwrap();
        // Now all TX_MAX + 50 old versions are freed, so another full TX_MAX + 50 update fits.
        let up3: Vec<Write> = (0..TX_MAX).map(|i| put(&format!("a{i:04}"), "3")).collect();
        let up4: Vec<Write> = (0..50).map(|i| put(&format!("z{i:04}"), "3")).collect();
        wide.commit(tx(up3), until()).unwrap();
        wide.commit(tx(up4), until()).unwrap();
    }

    /// TTL expiry reaps expired branches and their descendants, reclaims overlay bytes and slots,
    /// refuses operations on expired branches, and re-arms compaction when a main child expires.
    #[test]
    fn ttl_expiry_reclaims_overlay_bytes_slots_and_rearms_compaction() {
        let budgets = SimBudgets {
            max_branches: 2,
            branch_overlay_bytes: 32,
            max_views: 2,
            view_delta_bytes: 1024,
            columnar_bytes: 1024,
        };
        let sim = SimRecords::with_budgets(
            SimLimits {
                rows: 10,
                versions: 2,
            },
            budgets,
        );
        sim.commit(tx(vec![put("k", "v1")]), until()).unwrap();
        sim.create_branch("ephemeral", None, Some(10), until())
            .unwrap();
        sim.create_branch("keeper", None, None, until()).unwrap();
        let head = sim.commit(tx(vec![put("k", "v2")]), until()).unwrap();
        sim.compact(head, until()).unwrap();

        // Fill overlay budget via ephemeral (1+1+20 = 22B <= 32B).
        sim.branch_put("ephemeral", "f", b"x", &[b'a'; 20], until())
            .unwrap();
        assert_eq!(
            sim.branch_put("keeper", "f", b"y", &[b'b'; 20], until()),
            Err(Refusal::Full { limit: 32 })
        );
        // At t=9 (< 10), ephemeral is still alive.
        sim.advance_clock_ms(9).unwrap();
        assert!(
            sim.list_branches(until())
                .unwrap()
                .iter()
                .any(|b| b.name == "ephemeral")
        );
        // At t=10 (>= 10), ephemeral expires: omitted from list, refused Invalid, bytes reclaimed!
        sim.advance_clock_ms(1).unwrap();
        assert!(
            !sim.list_branches(until())
                .unwrap()
                .iter()
                .any(|b| b.name == "ephemeral")
        );
        assert!(matches!(
            sim.branch_get("ephemeral", "f", b"x", until()),
            Err(Refusal::Invalid { .. })
        ));
        assert!(matches!(
            sim.branch_put("ephemeral", "f", b"x", b"z", until()),
            Err(Refusal::Invalid { .. })
        ));
        assert!(matches!(
            sim.merge_branch("ephemeral", MergeStrategy::PreferBranch, until()),
            Err(Refusal::Invalid { .. })
        ));
        // Overlay bytes and branch slot were reclaimed.
        sim.branch_put("keeper", "f", b"y", &[b'b'; 20], until())
            .unwrap();
        // Drop keeper too; compaction was re-armed and reclaims version 1 so v3 commits.
        sim.drop_branch("keeper", until()).unwrap();
        sim.compact(head, until()).unwrap();
        assert_eq!(sim.commit(tx(vec![put("k", "v3")]), until()).unwrap(), 3);
    }

    /// Value-based `FailOnConflict` produces identical outcomes with or without compaction on
    /// `main` for `Some(v) -> None`, `Some(v1) -> Some(v2)`, `None -> Some(v)`, and ABA cycles
    /// (`None -> Some(v) -> None`, `Some(v1) -> Some(v2) -> Some(v1)`), and matches nested parents.
    #[test]
    fn fail_on_conflict_is_independent_of_main_compaction() {
        // Case 1: Some(v1) -> None on main (deleted + compacted) still conflicts.
        let run_delete = |do_compact: bool| -> MergeOutcome {
            let sim = SimRecords::new(roomy());
            sim.commit(tx(vec![put("k", "v1"), put("j", "1")]), until())
                .unwrap();
            sim.create_branch("b", None, None, until()).unwrap();
            sim.commit(
                tx(vec![Write::Delete {
                    family: "f".into(),
                    key: b"k".to_vec(),
                }]),
                until(),
            )
            .unwrap();
            let head = sim.commit(tx(vec![put("j", "2")]), until()).unwrap();
            if do_compact {
                sim.compact(head, until()).unwrap();
            }
            sim.branch_put("b", "f", b"k", b"bv", until()).unwrap();
            sim.merge_branch("b", MergeStrategy::FailOnConflict, until())
                .unwrap()
        };
        let del_no_compact = run_delete(false);
        let del_compact = run_delete(true);
        assert_eq!(del_no_compact, del_compact);
        assert_eq!(
            del_compact,
            MergeOutcome::Conflicted {
                conflicts: vec![MergeConflict {
                    family: "f".into(),
                    key: b"k".to_vec(),
                    base_value: Some(b"v1".to_vec()),
                    branch_value: Some(b"bv".to_vec()),
                    target_value: None,
                }],
            }
        );

        // Case 2: Some(v1) -> Some(v2) on main (updated + compacted) still conflicts.
        let run_update = |do_compact: bool| -> MergeOutcome {
            let sim = SimRecords::new(roomy());
            sim.commit(tx(vec![put("k", "v1")]), until()).unwrap();
            sim.create_branch("b", None, None, until()).unwrap();
            sim.commit(tx(vec![put("k", "mid")]), until()).unwrap();
            let head = sim.commit(tx(vec![put("k", "v2")]), until()).unwrap();
            if do_compact {
                sim.compact(head, until()).unwrap();
            }
            sim.branch_put("b", "f", b"k", b"bv", until()).unwrap();
            sim.merge_branch("b", MergeStrategy::FailOnConflict, until())
                .unwrap()
        };
        let upd_no_compact = run_update(false);
        let upd_compact = run_update(true);
        assert_eq!(upd_no_compact, upd_compact);
        assert_eq!(
            upd_compact,
            MergeOutcome::Conflicted {
                conflicts: vec![MergeConflict {
                    family: "f".into(),
                    key: b"k".to_vec(),
                    base_value: Some(b"v1".to_vec()),
                    branch_value: Some(b"bv".to_vec()),
                    target_value: Some(b"v2".to_vec()),
                }],
            }
        );

        // Case 3: ABA (None -> Some("a") -> None) restores the fork_rev value and merges cleanly
        // identically with or without compaction.
        let run_aba = |do_compact: bool| -> MergeOutcome {
            let sim = SimRecords::new(roomy());
            sim.commit(tx(vec![put("j", "1")]), until()).unwrap();
            sim.create_branch("b", None, None, until()).unwrap();
            sim.commit(tx(vec![put("k", "a")]), until()).unwrap();
            sim.commit(
                tx(vec![Write::Delete {
                    family: "f".into(),
                    key: b"k".to_vec(),
                }]),
                until(),
            )
            .unwrap();
            let head = sim.commit(tx(vec![put("j", "2")]), until()).unwrap();
            if do_compact {
                sim.compact(head, until()).unwrap();
            }
            sim.branch_put("b", "f", b"k", b"bv", until()).unwrap();
            sim.merge_branch("b", MergeStrategy::FailOnConflict, until())
                .unwrap()
        };
        let aba_no_compact = run_aba(false);
        let aba_compact = run_aba(true);
        assert_eq!(aba_no_compact, aba_compact);
        assert!(matches!(
            aba_compact,
            MergeOutcome::Merged { applied: 1, .. }
        ));

        // Case 4: Nested parent branch uses identical value-based conflict semantics.
        let nested = SimRecords::new(roomy());
        nested.commit(tx(vec![put("k", "m0")]), until()).unwrap();
        nested.create_branch("p", None, None, until()).unwrap();
        nested.branch_put("p", "f", b"a", b"v1", until()).unwrap();
        nested.branch_put("p", "f", b"b", b"v1", until()).unwrap();
        nested.create_branch("c", Some("p"), None, until()).unwrap();
        // Parent deletes `a` (Some -> None: conflicts) and ABA-restores `b` (v1 -> v2 -> v1: clean).
        nested.branch_delete("p", "f", b"a", until()).unwrap();
        nested.branch_put("p", "f", b"b", b"v2", until()).unwrap();
        nested.branch_put("p", "f", b"b", b"v1", until()).unwrap();
        nested
            .branch_put("c", "f", b"a", b"child_a", until())
            .unwrap();
        nested
            .branch_put("c", "f", b"b", b"child_b", until())
            .unwrap();
        let nested_out = nested
            .merge_branch("c", MergeStrategy::FailOnConflict, until())
            .unwrap();
        assert_eq!(
            nested_out,
            MergeOutcome::Conflicted {
                conflicts: vec![MergeConflict {
                    family: "f".into(),
                    key: b"a".to_vec(),
                    base_value: Some(b"v1".to_vec()),
                    branch_value: Some(b"child_a".to_vec()),
                    target_value: None,
                }],
            }
        );
    }

    /// A cursor from one view is rejected by another view (distinct monotonic generations),
    /// `ViewCursor::new` refuses invalid generation/seq pairs, and `BranchDiffCursor::new`
    /// validates family/key bounds.
    #[test]
    fn view_cursor_generation_isolates_views_and_diff_cursor_validates() {
        let sim = SimRecords::new(roomy());
        sim.register_view("v1", until()).unwrap();
        sim.register_view("v2", until()).unwrap();
        let (_, c1) = sim
            .poll_view_deltas("v1", ViewCursor::start(), 8, until())
            .unwrap();
        let (_, c2) = sim
            .poll_view_deltas("v2", ViewCursor::start(), 8, until())
            .unwrap();
        assert_ne!(c1.generation, c2.generation);
        assert!(matches!(
            sim.poll_view_deltas("v2", c1, 8, until()),
            Err(Refusal::Invalid { .. })
        ));
        assert!(matches!(
            sim.poll_view_deltas("v1", ViewCursor::new(999, 0, 0).unwrap(), 8, until()),
            Err(Refusal::Invalid { .. })
        ));
        assert!(matches!(
            ViewCursor::new(0, 0, 0),
            Err(Refusal::Invalid { .. })
        ));
        assert!(matches!(
            ViewCursor::new(0, 1, 1),
            Err(Refusal::Invalid { .. })
        ));
        assert!(matches!(
            ViewCursor::new(1, 0, 1),
            Err(Refusal::Invalid { .. })
        ));
        assert!(ViewCursor::new(1, 0, 0).is_ok());

        assert!(BranchDiffCursor::new("good_fam", b"k".to_vec()).is_ok());
        assert!(matches!(
            BranchDiffCursor::new("BAD!", b"k".to_vec()),
            Err(Refusal::Invalid { .. })
        ));
        assert!(matches!(
            BranchDiffCursor::new("good_fam", Vec::new()),
            Err(Refusal::Invalid { .. })
        ));
    }

    /// Compaction finishes reclaiming all obsolete versions even when direct `main` children are
    /// created and dropped between every `compact_step` (both fresh churn at `head` and releasing
    /// pre-existing pinning branches mid-sweep).
    #[test]
    fn compaction_completes_under_branch_churn() {
        let sim = SimRecords::new(SimLimits {
            rows: 10_000,
            versions: 10_000,
        });
        for round in 0..2 {
            for batch in 0..3 {
                let writes = (0..1000)
                    .map(|i| {
                        put(
                            &format!("k{:05}", batch * 1000 + i),
                            if round == 0 { "old" } else { "new" },
                        )
                    })
                    .collect();
                sim.commit(tx(writes), until()).unwrap();
            }
        }
        let head = sim.head(until()).unwrap();
        let mut deleted = 0usize;
        let mut last = None;
        for step in 0..40 {
            let p = sim.compact_step(head, until()).unwrap();
            deleted += p.deleted;
            last = Some((p.completed, p.horizon, p.more));
            let name = format!("t{step}");
            sim.create_branch(&name, None, None, until()).unwrap();
            sim.drop_branch(&name, until()).unwrap();
        }
        assert_eq!(deleted, 3000);
        assert_eq!(last, Some((head, head, false)));

        // Pre-existing pinning branches dropped between steps must never restart the active cursor;
        // once all pinning branches are released, the queued rescan reclaims all 3000 versions.
        let pinned = SimRecords::new(SimLimits {
            rows: 10_000,
            versions: 10_000,
        });
        for batch in 0..3 {
            let writes = (0..1000)
                .map(|i| put(&format!("k{:05}", batch * 1000 + i), "old"))
                .collect();
            pinned.commit(tx(writes), until()).unwrap();
        }
        for i in 0..8 {
            pinned
                .create_branch(&format!("pin-{i}"), None, None, until())
                .unwrap();
        }
        for batch in 0..3 {
            let writes = (0..1000)
                .map(|i| put(&format!("k{:05}", batch * 1000 + i), "new"))
                .collect();
            pinned.commit(tx(writes), until()).unwrap();
        }
        let phead = pinned.head(until()).unwrap();
        let mut pdeleted = 0usize;
        let mut plast = None;
        for step in 0..40 {
            let p = pinned.compact_step(phead, until()).unwrap();
            pdeleted += p.deleted;
            plast = Some((p.completed, p.horizon, p.more));
            if step < 8 {
                pinned.drop_branch(&format!("pin-{step}"), until()).unwrap();
            }
        }
        assert_eq!(pdeleted, 3000);
        assert_eq!(plast, Some((phead, phead, false)));
    }

    /// CP-T1.5: under sustained sliding-window branch churn (where direct `main` children outlive
    /// one sweep and are released mid-sweep while the horizon rises), `completed` advances steadily
    /// instead of freezing at 0, `crate::compact` returns `Ok(())` in bounded steps, and
    /// out-of-order mid-sweep drops advance `completed` to the minimum released `fork_rev`.
    #[test]
    fn compaction_advances_under_sliding_window_branch_churn() {
        use std::collections::VecDeque;

        const WINDOW: usize = 8;

        // Part 1: direct `compact_step` under window-8 sliding-window churn advances `completed`
        // monotonically past an earlier accepted horizon while reclaiming obsolete versions.
        let sim = SimRecords::new(SimLimits {
            rows: 20_000,
            versions: 20_000,
        });
        for batch in 0..3usize {
            let writes = (0..TX_MAX)
                .map(|i| put(&format!("k{:05}", batch * TX_MAX + i), "v"))
                .collect();
            sim.commit(tx(writes), until()).unwrap();
        }
        let mut live: VecDeque<(String, String)> = VecDeque::new();
        for j in 0..WINDOW {
            let val = format!("pre{j}");
            sim.commit(tx(vec![put("hot", &val)]), until()).unwrap();
            let name = format!("pre{j}");
            sim.create_branch(&name, None, None, until()).unwrap();
            live.push_back((name, val));
        }
        let mut accepted_horizon = 0;
        let mut prev_completed = 0;
        let mut advances = 0usize;
        let mut total_deleted = 0usize;
        for i in 0..80usize {
            let val = format!("v{i}");
            let h = sim.commit(tx(vec![put("hot", &val)]), until()).unwrap();
            let name = format!("b{i}");
            sim.create_branch(&name, None, None, until()).unwrap();
            live.push_back((name, val));
            let p = sim.compact_step(h, until()).unwrap();
            assert!(
                p.completed >= prev_completed,
                "completed regressed from {prev_completed} to {} at iter {i}",
                p.completed
            );
            if p.completed > prev_completed {
                advances += 1;
            }
            prev_completed = p.completed;
            total_deleted += p.deleted;
            if i == 10 {
                accepted_horizon = p.horizon;
            }
            while live.len() > WINDOW {
                let (old, _) = live.pop_front().unwrap();
                sim.drop_branch(&old, until()).unwrap();
            }
        }
        assert!(
            prev_completed >= accepted_horizon,
            "completed {prev_completed} failed to reach accepted horizon {accepted_horizon}"
        );
        assert!(advances >= 10, "expected steady progress, got {advances}");
        assert!(
            total_deleted > 0,
            "expected non-vacuous deletion under churn"
        );
        for (name, expected) in &live {
            let got = sim.branch_get(name, "f", b"hot", until()).unwrap().unwrap();
            assert_eq!(got.value, expected.as_bytes());
        }

        // Part 2: `crate::compact(&r, target_rev, deadline)` completes with `Ok(())` in bounded
        // steps under window-8 sliding-window churn + concurrent horizon advancement.
        struct SlidingWindowChurn {
            sim: SimRecords,
            step_cap: usize,
            state: Mutex<(VecDeque<(String, String)>, usize)>,
        }

        impl Records for SlidingWindowChurn {
            fn get(
                &self,
                f: &str,
                k: &[u8],
                at: Consistency,
                u: Instant,
            ) -> Result<Option<Row>, Refusal> {
                self.sim.get(f, k, at, u)
            }
            fn scan(&self, f: &str, s: Scan, u: Instant) -> Result<Page, Refusal> {
                self.sim.scan(f, s, u)
            }
            fn commit(&self, t: Tx, u: Instant) -> Result<Rev, Refusal> {
                self.sim.commit(t, u)
            }
            fn changes(&self, f: &str, a: Rev, l: usize, u: Instant) -> Result<Changes, Refusal> {
                self.sim.changes(f, a, l, u)
            }
            fn wait(&self, f: &str, a: Rev, u: Instant) -> Result<Rev, Refusal> {
                self.sim.wait(f, a, u)
            }
            fn changed(&self, f: &str, a: Rev, u: Instant) -> Result<Option<Rev>, Refusal> {
                self.sim.changed(f, a, u)
            }
            fn head(&self, u: Instant) -> Result<Rev, Refusal> {
                self.sim.head(u)
            }
            fn compact(&self, b: Rev, u: Instant) -> Result<(), Refusal> {
                crate::compact(self, b, u)
            }
            fn compact_step(&self, b: Rev, u: Instant) -> Result<CompactionProgress, Refusal> {
                let p = self.sim.compact_step(b, u)?;
                let mut g = self.state.lock().unwrap();
                if g.1 >= self.step_cap {
                    return Err(Refusal::Timeout);
                }
                let i = g.1;
                g.1 += 1;
                let val = format!("c{i}");
                let h = self.sim.commit(tx(vec![put("hot", &val)]), u)?;
                let name = format!("cb{i}");
                self.sim.create_branch(&name, None, None, u)?;
                g.0.push_back((name, val));
                self.sim.compact_step(h, u)?;
                while g.0.len() > WINDOW {
                    let (old, _) = g.0.pop_front().unwrap();
                    self.sim.drop_branch(&old, u)?;
                }
                Ok(p)
            }
        }

        let sim2 = SimRecords::new(SimLimits {
            rows: 20_000,
            versions: 20_000,
        });
        for batch in 0..3usize {
            let writes = (0..TX_MAX)
                .map(|i| put(&format!("k{:05}", batch * TX_MAX + i), "v"))
                .collect();
            sim2.commit(tx(writes), until()).unwrap();
        }
        let mut live2 = VecDeque::new();
        for j in 0..WINDOW {
            let val = format!("pre{j}");
            sim2.commit(tx(vec![put("hot", &val)]), until()).unwrap();
            let name = format!("pre{j}");
            sim2.create_branch(&name, None, None, until()).unwrap();
            live2.push_back((name, val));
        }
        let target_rev = sim2.head(until()).unwrap();
        let churning = SlidingWindowChurn {
            sim: sim2,
            step_cap: 200,
            state: Mutex::new((live2, 0)),
        };
        let res = crate::compact(&churning, target_rev, until());
        let (remaining, steps) = {
            let g = churning.state.lock().unwrap();
            (g.0.clone(), g.1)
        };
        assert_eq!(res, Ok(()), "compact failed after {steps} steps");
        assert!(
            steps <= 40,
            "expected bounded compact completion, took {steps} steps"
        );
        for (name, expected) in &remaining {
            let got = churning
                .sim
                .branch_get(name, "f", b"hot", until())
                .unwrap()
                .unwrap();
            assert_eq!(got.value, expected.as_bytes());
        }

        // Part 3: out-of-order mid-sweep drops (fork_revs 8, 4, 6) advance `completed` to the
        // minimum released floor (4) while scheduling the rescan that reclaims all 6 old versions.
        let sim3 = SimRecords::new(SimLimits {
            rows: 10_000,
            versions: 10_000,
        });
        for batch in 0..3usize {
            let writes = (0..TX_MAX)
                .map(|i| put(&format!("k{:05}", batch * TX_MAX + i), "v"))
                .collect();
            sim3.commit(tx(writes), until()).unwrap();
        }
        for rev in 4..=10u64 {
            let got = sim3
                .commit(tx(vec![put("hot", &format!("r{rev}"))]), until())
                .unwrap();
            assert_eq!(got, rev);
            if matches!(rev, 4 | 6 | 8) {
                sim3.create_branch(&format!("f{rev}"), None, None, until())
                    .unwrap();
            }
        }
        let p1 = sim3.compact_step(10, until()).unwrap();
        assert_eq!(p1.completed, 0);
        assert_eq!(p1.target, Some(10));
        assert!(p1.more);
        // Step 1 visited "hot" (lexicographically before "k00000"), deleting unpinned r5, r7, r9.
        assert_eq!(p1.deleted, 3);
        // Release mid-sweep out of order: 8, then 4, then 6 -> rescan floor must be 4.
        sim3.drop_branch("f8", until()).unwrap();
        sim3.drop_branch("f4", until()).unwrap();
        sim3.drop_branch("f6", until()).unwrap();
        let mut sweep1_end = None;
        for _ in 0..10 {
            let p = sim3.compact_step(10, until()).unwrap();
            if p.completed > 0 {
                sweep1_end = Some(p);
                break;
            }
        }
        let s1 = sweep1_end.expect("sweep 1 must advance completed to rescan_floor");
        assert_eq!(s1.completed, 4);
        assert_eq!(s1.target, Some(10));
        assert!(s1.more);

        let mut sweep2_deleted = 0usize;
        let mut final_progress = None;
        for _ in 0..10 {
            let p = sim3.compact_step(10, until()).unwrap();
            sweep2_deleted += p.deleted;
            if !p.more {
                final_progress = Some(p);
                break;
            }
        }
        let s2 = final_progress.expect("follow-up rescan must finish");
        assert_eq!(s2.completed, 10);
        assert_eq!(s2.target, None);
        assert!(!s2.more);
        assert_eq!(sweep2_deleted, 3);
    }

    /// An idle direct child of `main` never pins post-fork tombstones on `main`, so continuous
    /// insert+delete churn with compaction never hits `Refusal::Full`.
    #[test]
    fn idle_main_child_never_blocks_main_tombstone_reclamation() {
        let sim = SimRecords::new(SimLimits {
            rows: 64,
            versions: 64,
        });
        sim.commit(tx(vec![put("anchor", "x")]), until()).unwrap();
        sim.create_branch("idle", None, None, until()).unwrap();
        for i in 0..500usize {
            let key = format!("job-{i:04}");
            sim.commit(tx(vec![put(&key, "payload")]), until())
                .unwrap_or_else(|e| panic!("insert #{i} failed with idle branch: {e:?}"));
            let h = sim
                .commit(
                    tx(vec![Write::Delete {
                        family: "f".into(),
                        key: key.into_bytes(),
                    }]),
                    until(),
                )
                .unwrap_or_else(|e| panic!("delete #{i} failed with idle branch: {e:?}"));
            sim.compact(h, until()).unwrap();
        }
        assert_eq!(
            sim.branch_get("idle", "f", b"anchor", until())
                .unwrap()
                .map(|r| r.value),
            Some(b"x".to_vec())
        );
    }

    /// Crafted `ViewCursor` values with `generation == 0` and nonzero `(epoch, seq)` are refused
    /// `Refusal::Invalid` and cannot bypass view-generation isolation across drop+re-register.
    #[test]
    fn crafted_generation_zero_view_cursor_is_refused() {
        let sim = SimRecords::new(roomy());
        let row = |k: &str| ViewDeltaRow {
            key: k.as_bytes().to_vec(),
            values: Vec::new(),
            weight: 1,
        };
        sim.register_view("v", until()).unwrap();
        sim.publish_view_deltas("v", vec![row("old-1")], until())
            .unwrap();
        let (_, c) = sim
            .poll_view_deltas("v", ViewCursor::START, 10, until())
            .unwrap();
        sim.drop_view("v", until()).unwrap();
        sim.register_view("v", until()).unwrap();
        sim.publish_view_deltas("v", vec![row("new-1")], until())
            .unwrap();
        sim.publish_view_deltas("v", vec![row("new-2")], until())
            .unwrap();

        let forged = ViewCursor {
            generation: 0,
            epoch: c.epoch,
            seq: c.seq,
        };
        assert!(matches!(
            sim.poll_view_deltas("v", forged, 10, until()),
            Err(Refusal::Invalid { .. })
        ));
        assert!(matches!(
            sim.wait_view_deltas("v", forged, 10, until()),
            Err(Refusal::Invalid { .. })
        ));
        let forged_epoch = ViewCursor {
            generation: 0,
            epoch: 1,
            seq: 0,
        };
        assert!(matches!(
            sim.poll_view_deltas("v", forged_epoch, 10, until()),
            Err(Refusal::Invalid { .. })
        ));
        let forged_seq = ViewCursor {
            generation: 0,
            epoch: 0,
            seq: 1,
        };
        assert!(matches!(
            sim.poll_view_deltas("v", forged_seq, 10, until()),
            Err(Refusal::Invalid { .. })
        ));
    }

    /// Lazy ordered `diff_branch(..., against: Some(_))` paginates identically to the full diff
    /// across multi-version keys, same-rev siblings, different-rev branches, and nested chains.
    #[test]
    fn diff_branch_against_lazy_pagination_across_chains() {
        let sim = SimRecords::new(SimLimits {
            rows: 5_000,
            versions: 5_000,
        });
        let put_f = |f: &str, k: &str, v: &str| Write::Put {
            family: f.into(),
            key: k.as_bytes().to_vec(),
            value: v.as_bytes().to_vec(),
        };
        let del_f = |f: &str, k: &str| Write::Delete {
            family: f.into(),
            key: k.as_bytes().to_vec(),
        };

        // Seed multi-version keys across three families before forking.
        for round in 0..3 {
            let mut writes = Vec::new();
            for fam in ["a", "b", "c"] {
                for i in 0..5 {
                    writes.push(put_f(fam, &format!("k{i}"), &format!("r{round}")));
                }
            }
            sim.commit(tx(writes), until()).unwrap();
        }
        sim.create_branch("s1", None, None, until()).unwrap();
        sim.create_branch("s2", None, None, until()).unwrap();
        sim.branch_commit(
            "s1",
            tx(vec![
                put_f("a", "k1", "s1"),
                del_f("a", "k2"),
                put_f("b", "only_s1", "1"),
                put_f("c", "k4", "r2"), // net no-op
            ]),
            until(),
        )
        .unwrap();
        sim.branch_commit(
            "s2",
            tx(vec![
                put_f("a", "k1", "s1"), // matches s1 -> no diff
                put_f("a", "k3", "s2"),
                put_f("d", "only_s2", "2"),
            ]),
            until(),
        )
        .unwrap();
        sim.create_branch("nested", Some("s1"), None, until())
            .unwrap();
        sim.branch_commit(
            "nested",
            tx(vec![put_f("a", "k0", "nested"), del_f("c", "k0")]),
            until(),
        )
        .unwrap();
        // Advance main after s1/s2 forked, then fork a later branch `late`.
        sim.commit(
            tx(vec![put_f("b", "k0", "main_new"), put_f("e", "z", "main")]),
            until(),
        )
        .unwrap();
        sim.create_branch("late", None, None, until()).unwrap();
        sim.branch_put("late", "e", b"y", b"late", until()).unwrap();

        for (lhs, rhs) in [
            ("s1", "s2"),
            ("nested", "s2"),
            ("nested", "s1"),
            ("nested", "main"),
            ("s1", "late"),
            ("main", "nested"),
        ] {
            let full = sim
                .diff_branch(lhs, Some(rhs), None, 1000, until())
                .unwrap();
            assert!(!full.more);
            for page_size in [1usize, 2, 3] {
                let mut got = Vec::new();
                let mut cur: Option<BranchDiffCursor> = None;
                loop {
                    let page = sim
                        .diff_branch(lhs, Some(rhs), cur.as_ref(), page_size, until())
                        .unwrap();
                    assert!(page.entries.len() <= page_size);
                    got.extend(page.entries.iter().cloned());
                    match page.next_cursor() {
                        Some(next) => cur = Some(next),
                        None => {
                            assert!(!page.more);
                            break;
                        }
                    }
                }
                assert_eq!(
                    got, full.entries,
                    "mismatch for {lhs} vs {rhs} page_size={page_size}"
                );
            }
        }
    }
}
