//! Copy-on-write speculative branches over one store (`docs/CONCURRENCY_DESIGN_PT2.md` Item 10.1
//! and §13.1 Risk #4).
//!
//! A fork allocates one [`BranchDescriptor`] and an empty [`BranchOverlay`]: no base data is
//! copied. Every branch stores a bounded per-key MVCC version history (`writes` + `history`) so
//! writes on `main` (or any parent branch) stay O(1) in the number of live or spilled children;
//! child reads pull the latest ancestor version at or before each ancestor's `fork_ts` iteratively
//! over a fixed-capacity array (`CLAUDE.md` §11).
//!
//! `main_budget` charges only `main`'s descriptor and live key-value set. All speculative child
//! overlays, child-pinned parent `history` versions, and child-retained `main` tombstones draw
//! from `speculative_budget`. When `main` writes and `speculative_budget` cannot admit newly
//! retained history or tombstones, the oldest-lease speculative branch(es) are evicted rather than
//! stalling `main`. Cold leaf branches spill their overlay and parent fork-time baseline to a
//! [`BranchSpillSink`], unpinning their parent's hot-RAM history immediately (Risk #4 (c)). Parent
//! history versions are indexed by a single watching fork timestamp so dropping or merging a child
//! reclaims unpinned history in O(1) amortized work.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;
use std::ops::Bound;
use std::sync::atomic::{AtomicU64, Ordering};

use twox_hash::XxHash3_128;

use crate::error::{BudgetFull, LimboError};
use crate::storage::versioned::commit_envelope::{
    peek_envelope_payload_len, CommitEnvelope, EnvelopeOp, EnvelopeSlabPool, EnvelopeSlice,
    ENVELOPE_HEADER_BYTES,
};
use crate::storage::versioned::txn_policy::ValidationMode;
use crate::Result;

/// The deepest a branch may sit below `main`: Item 10.1 stores a branch's depth in a `u8`.
pub const MAX_BRANCH_DEPTH: u8 = u8::MAX;

/// A chain holds the branch and every ancestor up to `main`.
const CHAIN_CAP: usize = (MAX_BRANCH_DEPTH as usize).saturating_add(1);

/// Spill frame roles, carried as the frame's leading `Header` op.
const ROLE_WRITE: u32 = 1;
const ROLE_READ: u32 = 2;
const ROLE_READ_RANGE: u32 = 3;
const ROLE_BASE: u32 = 4;

/// Flag bits packed into the `Header::value` of a `ROLE_READ_RANGE` spill frame.
const RANGE_FLAG_START_INCLUSIVE: u64 = 1;
const RANGE_FLAG_END_INCLUSIVE: u64 = 2;
const RANGE_FLAG_HAS_END: u64 = 4;
const RANGE_FLAGS_MASK: u64 =
    RANGE_FLAG_START_INCLUSIVE | RANGE_FLAG_END_INCLUSIVE | RANGE_FLAG_HAS_END;

/// Monotonic identifier generator for [`MemorySpillSink`] instances (`0` is reserved/invalid).
static NEXT_SINK_ID: AtomicU64 = AtomicU64::new(1);

/// Entry in a parent's single-watch-fork GC index: `(next_ts, tree, key, written_ts)`.
type WatchEntry = (u64, u64, Box<[u8]>, u64);

fn corrupt(what: &str) -> LimboError {
    LimboError::Corrupt(format!("branching: {what}"))
}

fn refuse(what: String) -> LimboError {
    LimboError::InvalidArgument(format!("branching: {what}"))
}

fn budget_full(what: &'static str, asked: u64, held: u64, limit: u64) -> LimboError {
    LimboError::MemoryBudget(Box::new(BudgetFull {
        what,
        asked,
        held,
        limit,
    }))
}

fn overflow() -> LimboError {
    LimboError::IntegerOverflow
}

fn entry_bytes<V>(key_len: usize, value_len: usize) -> Result<u64> {
    let total = size_of::<Box<[u8]>>()
        .checked_add(size_of::<V>())
        .and_then(|n| n.checked_add(key_len))
        .and_then(|n| n.checked_add(value_len))
        .ok_or_else(overflow)?;
    u64::try_from(total).map_err(|_| overflow())
}

fn history_key_bytes(key_len: usize) -> Result<u64> {
    let total = size_of::<Box<[u8]>>()
        .checked_add(size_of::<Vec<WriteCell>>())
        .and_then(|n| n.checked_add(key_len))
        .ok_or_else(overflow)?;
    u64::try_from(total).map_err(|_| overflow())
}

fn history_version_bytes(key_len: usize, value_len: usize) -> Result<u64> {
    let total = size_of::<WriteCell>()
        .checked_add(value_len)
        .and_then(|n| n.checked_add(size_of::<WatchEntry>()))
        .and_then(|n| n.checked_add(key_len))
        .ok_or_else(overflow)?;
    u64::try_from(total).map_err(|_| overflow())
}

fn tombstone_index_bytes(key_len: usize) -> Result<u64> {
    entry_bytes::<()>(key_len, 0)
}

fn read_range_bytes(range: &BranchReadRange) -> Result<u64> {
    let end_len = range.end.as_deref().map_or(0, <[u8]>::len);
    let total = size_of::<BranchReadRange>()
        .checked_add(range.start.len())
        .and_then(|n| n.checked_add(end_len))
        .ok_or_else(overflow)?;
    u64::try_from(total).map_err(|_| overflow())
}

fn descriptor_bytes(name_len: usize) -> Result<u64> {
    let total = size_of::<Slot>()
        .checked_add(size_of::<BranchId>())
        .and_then(|n| n.checked_add(name_len))
        .ok_or_else(overflow)?;
    u64::try_from(total).map_err(|_| overflow())
}

fn value_len(value: Option<&[u8]>) -> usize {
    value.map_or(0, <[u8]>::len)
}

/// Keys grouped by tree so lookups borrow the caller's key bytes without allocating.
struct KeyMap<V> {
    trees: BTreeMap<u64, BTreeMap<Box<[u8]>, V>>,
}

impl<V> Default for KeyMap<V> {
    fn default() -> Self {
        Self {
            trees: BTreeMap::new(),
        }
    }
}

impl<V> KeyMap<V> {
    fn is_empty(&self) -> bool {
        self.trees.is_empty()
    }

    fn len(&self) -> usize {
        self.trees
            .values()
            .map(BTreeMap::len)
            .fold(0usize, usize::saturating_add)
    }

    fn get(&self, tree: u64, key: &[u8]) -> Option<&V> {
        self.trees.get(&tree).and_then(|keys| keys.get(key))
    }

    fn get_mut(&mut self, tree: u64, key: &[u8]) -> Option<&mut V> {
        self.trees.get_mut(&tree).and_then(|keys| keys.get_mut(key))
    }

    fn contains(&self, tree: u64, key: &[u8]) -> bool {
        self.get(tree, key).is_some()
    }

    fn insert(&mut self, tree: u64, key: &[u8], value: V) -> Option<V> {
        let keys = self.trees.entry(tree).or_default();
        if let Some(slot) = keys.get_mut(key) {
            return Some(std::mem::replace(slot, value));
        }
        keys.insert(Box::from(key), value)
    }

    fn insert_boxed(&mut self, tree: u64, key: Box<[u8]>, value: V) -> Option<V> {
        self.trees.entry(tree).or_default().insert(key, value)
    }

    fn remove(&mut self, tree: u64, key: &[u8]) -> Option<V> {
        let removed = self
            .trees
            .get_mut(&tree)
            .and_then(|keys| keys.remove(key))?;
        if self.trees.get(&tree).is_some_and(BTreeMap::is_empty) {
            self.trees.remove(&tree);
        }
        Some(removed)
    }

    fn iter(&self) -> impl Iterator<Item = (u64, &[u8], &V)> {
        self.trees
            .iter()
            .flat_map(|(tree, keys)| keys.iter().map(move |(key, v)| (*tree, &**key, v)))
    }
}

struct WriteCell {
    value: Option<Box<[u8]>>,
    written_ts: u64,
}

/// Generational handle to a live branch; a handle to a dropped branch fails closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BranchId {
    slot: u32,
    generation: u32,
}

impl BranchId {
    /// The handle packed as `slot << 32 | generation`, the `txn_id` of the branch's frames.
    #[must_use]
    pub const fn as_u64(self) -> u64 {
        (self.slot as u64).wrapping_shl(32) | self.generation as u64
    }
}

/// Whether a branch is the root `main` or a speculative child of a parent branch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BranchKind {
    Main,
    Child(BranchId),
}

impl BranchKind {
    #[must_use]
    pub const fn is_main(self) -> bool {
        matches!(self, Self::Main)
    }

    #[must_use]
    pub const fn parent_id(self) -> Option<BranchId> {
        match self {
            Self::Main => None,
            Self::Child(parent) => Some(parent),
        }
    }
}

/// Where a branch's payload lives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BranchState {
    /// In memory: readable, writable, mergeable.
    Active,
    /// In a [`BranchSpillSink`] at this reference until [`BranchRegistry::reload`].
    Spilled(SpillRef),
}

/// A branch's identity and lineage: the whole cost of a fork.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BranchDescriptor {
    pub id: BranchId,
    pub name: Box<str>,
    pub kind: BranchKind,
    /// The parent's clock when this branch forked; the parent's later writes are invisible here.
    pub fork_ts: u64,
    pub depth: u8,
    pub overlay_id: u32,
    /// Caller-clock instant at which [`BranchRegistry::expire_stale_branches`] reclaims it.
    pub lease_expires_at: u64,
    pub state: BranchState,
}

impl BranchDescriptor {
    #[must_use]
    pub const fn parent_id(&self) -> Option<BranchId> {
        self.kind.parent_id()
    }
}

/// Validated key interval read on one tree, checked on merge against concurrent parent writes
/// under `ResolverRange` and `PostgresSsi`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BranchReadRange {
    pub tree: u64,
    pub start: Box<[u8]>,
    pub end: Option<Box<[u8]>>,
    pub start_inclusive: bool,
    pub end_inclusive: bool,
}

impl BranchReadRange {
    /// Constructs a validated read interval, refusing inverted bounds (`start > end`).
    /// When `end` is `None` (unbounded upper end), `end_inclusive` is canonicalized to `false`.
    pub fn new(
        tree: u64,
        start: &[u8],
        end: Option<&[u8]>,
        start_inclusive: bool,
        end_inclusive: bool,
    ) -> Result<Self> {
        if let Some(hi) = end {
            if start > hi {
                return Err(refuse("read range start exceeds end".into()));
            }
        }
        let end_inclusive = if end.is_some() { end_inclusive } else { false };
        Ok(Self {
            tree,
            start: Box::from(start),
            end: end.map(Box::from),
            start_inclusive,
            end_inclusive,
        })
    }

    /// Closed interval `[start, end]`.
    pub fn inclusive(tree: u64, start: &[u8], end: &[u8]) -> Result<Self> {
        Self::new(tree, start, Some(end), true, true)
    }

    /// Half-open interval `[start, end)`.
    pub fn half_open(tree: u64, start: &[u8], end: &[u8]) -> Result<Self> {
        Self::new(tree, start, Some(end), true, false)
    }

    /// Lower-bounded interval `[start, +inf)` or `(start, +inf)`.
    #[must_use]
    pub fn from_key(tree: u64, start: &[u8], start_inclusive: bool) -> Self {
        Self {
            tree,
            start: Box::from(start),
            end: None,
            start_inclusive,
            end_inclusive: false,
        }
    }

    /// Returns `true` when the interval can match no key (`[k, k)`, `(k, k]`, or `(k, k)`).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.end
            .as_deref()
            .is_some_and(|hi| &*self.start == hi && !(self.start_inclusive && self.end_inclusive))
    }

    #[must_use]
    pub fn contains(&self, key: &[u8]) -> bool {
        let above_lo = if self.start_inclusive {
            key >= &*self.start
        } else {
            key > &*self.start
        };
        if !above_lo {
            return false;
        }
        match self.end.as_deref() {
            None => true,
            Some(hi) => {
                if self.end_inclusive {
                    key <= hi
                } else {
                    key < hi
                }
            }
        }
    }

    fn bounds(&self) -> (Bound<&[u8]>, Bound<&[u8]>) {
        let lo = if self.start_inclusive {
            Bound::Included(&*self.start)
        } else {
            Bound::Excluded(&*self.start)
        };
        let hi = match self.end.as_deref() {
            None => Bound::Unbounded,
            Some(end) if self.end_inclusive => Bound::Included(end),
            Some(end) => Bound::Excluded(end),
        };
        (lo, hi)
    }
}

/// A branch's latest writes, its pinned older versions kept only for live direct children, and
/// its tracked point reads and read ranges.
#[derive(Default)]
pub struct BranchOverlay {
    writes: KeyMap<WriteCell>,
    history: KeyMap<Vec<WriteCell>>,
    reads: KeyMap<()>,
    read_ranges: BTreeSet<BranchReadRange>,
    /// Own live overlay bytes (on `main`: live `Some` writes; on children: writes + reads + ranges).
    bytes: u64,
    /// Bytes retained solely for direct children (`history` + watcher entries, plus `main` tombstones
    /// and tombstone index). Charged exclusively to `speculative_budget`, never `main_budget` or `cap`.
    pinned_bytes: u64,
}

impl BranchOverlay {
    /// Own live overlay bytes charged against this branch's `cap` (and `main_budget` on `main`).
    #[must_use]
    pub const fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Child-pinned history and `main` tombstone bytes on this branch (charged to `speculative_budget`).
    #[must_use]
    pub const fn pinned_bytes(&self) -> u64 {
        self.pinned_bytes
    }

    /// Number of distinct keys in this branch's latest write map.
    #[must_use]
    pub fn write_count(&self) -> usize {
        self.writes.len()
    }

    /// Total historical versions currently retained for live direct children.
    #[must_use]
    pub fn history_version_count(&self) -> usize {
        self.history
            .iter()
            .map(|(_, _, versions)| versions.len())
            .fold(0usize, usize::saturating_add)
    }

    /// Number of tracked point reads on this branch.
    #[must_use]
    pub fn read_count(&self) -> usize {
        self.reads.len()
    }

    /// Number of tracked read ranges on this branch.
    #[must_use]
    pub fn read_range_count(&self) -> usize {
        self.read_ranges.len()
    }

    /// Resolves this branch's own cell for `(tree, key)` at or before `as_of`.
    fn lookup_cell_at(&self, tree: u64, key: &[u8], as_of: u64) -> Result<Option<&WriteCell>> {
        if let Some(cell) = self.writes.get(tree, key) {
            if cell.written_ts <= as_of {
                return Ok(Some(cell));
            }
            if let Some(versions) = self.history.get(tree, key) {
                let idx = versions.partition_point(|v| v.written_ts <= as_of);
                if let Some(prev) = idx.checked_sub(1) {
                    let old = versions
                        .get(prev)
                        .ok_or_else(|| corrupt("history lookup index out of bounds"))?;
                    return Ok(Some(old));
                }
            }
        }
        Ok(None)
    }

    /// Resolves this branch's own view of `(tree, key)` at or before `as_of`.
    fn lookup_at(&self, tree: u64, key: &[u8], as_of: u64) -> Result<Option<Option<&[u8]>>> {
        Ok(self
            .lookup_cell_at(tree, key, as_of)?
            .map(|cell| cell.value.as_deref()))
    }
}

/// Byte budget tracking `held <= limit`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BranchBudget {
    limit: u64,
    held: u64,
}

impl BranchBudget {
    #[must_use]
    pub const fn limit(&self) -> u64 {
        self.limit
    }

    #[must_use]
    pub const fn held(&self) -> u64 {
        self.held
    }

    /// Bytes held after releasing `release` and taking `asked`, or a refusal naming `what`.
    fn admit(&self, what: &'static str, release: u64, asked: u64) -> Result<u64> {
        let after = self
            .held
            .checked_sub(release)
            .ok_or_else(|| corrupt("budget release exceeds the bytes held"))?
            .checked_add(asked)
            .ok_or_else(overflow)?;
        if after > self.limit {
            return Err(budget_full(what, asked, self.held, self.limit));
        }
        Ok(after)
    }
}

/// What a fork asks for.
#[derive(Clone, Copy, Debug)]
pub struct ForkSpec<'a> {
    pub name: &'a str,
    pub lease_expires_at: u64,
    /// Hard byte ceiling for the branch's descriptor, writes, history, point reads, and ranges.
    pub overlay_budget: u64,
}

/// A key a merge found conflicting with the parent's post-fork writes.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BranchKey {
    pub tree: u64,
    pub key: Box<[u8]>,
}

/// The result of [`BranchRegistry::merge`].
#[derive(Debug, PartialEq, Eq)]
pub enum MergeOutcome {
    /// The branch's writes committed into its parent at `new_parent_ts` as `envelope`, and the
    /// branch is gone. The caller marks `envelope` with `new_parent_ts` once it is logged.
    Committed {
        new_parent_ts: u64,
        envelope: CommitEnvelope,
    },
    /// The parent wrote these keys after the fork; nothing changed on either side.
    Conflicts { colliding_keys: Vec<BranchKey> },
}

/// What [`BranchRegistry::expire_stale_branches`] reclaimed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExpiryReport {
    pub expired: usize,
    pub bytes_released: u64,
    pub spills_reclaimed: usize,
}

/// State-specific payload for a branch: a spilled branch physically holds no overlay in RAM.
enum BranchStorage {
    Active(BranchOverlay),
    Spilled(SpillRef),
}

struct Branch {
    desc: BranchDescriptor,
    storage: BranchStorage,
    children: BTreeSet<BranchId>,
    /// Active direct children grouped by `fork_ts` (drives MVCC history pinning and watcher GC).
    child_forks: BTreeMap<u64, usize>,
    /// Spilled direct children grouped by `fork_ts` (drives `main` tombstone retention).
    spilled_child_forks: BTreeMap<u64, usize>,
    /// Single-watch-fork index over `overlay.history`: maps `watch_ts` (smallest active fork
    /// timestamp in `[v_ts, next_ts)`) to entries ordered by `(next_ts, tree, key, v_ts)`.
    history_watchers: BTreeMap<u64, BTreeSet<WatchEntry>>,
    cap: u64,
    charged: u64,
}

impl Branch {
    fn active_overlay(&self) -> Result<&BranchOverlay> {
        match &self.storage {
            BranchStorage::Active(overlay) => Ok(overlay),
            BranchStorage::Spilled(_) => Err(refuse(format!(
                "branch {} is spilled; reload it first",
                self.desc.name
            ))),
        }
    }

    fn active_overlay_mut(&mut self) -> Result<&mut BranchOverlay> {
        match &mut self.storage {
            BranchStorage::Active(overlay) => Ok(overlay),
            BranchStorage::Spilled(_) => Err(refuse(format!(
                "branch {} is spilled; reload it first",
                self.desc.name
            ))),
        }
    }

    fn spilled_ref(&self) -> Result<SpillRef> {
        match self.storage {
            BranchStorage::Spilled(at) => Ok(at),
            BranchStorage::Active(_) => {
                Err(refuse(format!("branch {} is not spilled", self.desc.name)))
            }
        }
    }

    fn ensure_active(&self) -> Result<()> {
        let _ = self.active_overlay()?;
        Ok(())
    }

    fn ensure_leaf(&self) -> Result<()> {
        if self.children.is_empty() {
            return Ok(());
        }
        Err(refuse(format!(
            "branch {} has live children reading through it",
            self.desc.name
        )))
    }

    fn transition_to_spilled(&mut self, at: SpillRef, new_charged: u64) {
        self.storage = BranchStorage::Spilled(at);
        self.desc.state = BranchState::Spilled(at);
        self.charged = new_charged;
    }

    fn transition_to_active(&mut self, overlay: BranchOverlay, new_charged: u64) {
        self.storage = BranchStorage::Active(overlay);
        self.desc.state = BranchState::Active;
        self.charged = new_charged;
    }

    fn inc_fork(map: &mut BTreeMap<u64, usize>, fork_ts: u64) -> Result<()> {
        let count = map.entry(fork_ts).or_insert(0);
        *count = count.checked_add(1).ok_or_else(overflow)?;
        Ok(())
    }

    fn dec_fork(map: &mut BTreeMap<u64, usize>, fork_ts: u64) -> Result<bool> {
        let Some(count) = map.get_mut(&fork_ts) else {
            return Err(corrupt("child fork_ts missing from parent fork index"));
        };
        let next = count
            .checked_sub(1)
            .ok_or_else(|| corrupt("child fork_ts count underflow"))?;
        if next == 0 {
            map.remove(&fork_ts);
            Ok(true)
        } else {
            *count = next;
            Ok(false)
        }
    }

    fn add_child(&mut self, child: BranchId, fork_ts: u64) -> Result<()> {
        self.children.insert(child);
        Self::inc_fork(&mut self.child_forks, fork_ts)
    }

    /// Removes `child` (forked at `fork_ts`); returns `(removed_last_active, removed_last_spilled)`.
    fn remove_child(
        &mut self,
        child: BranchId,
        fork_ts: u64,
        was_spilled: bool,
    ) -> Result<(bool, bool)> {
        self.children.remove(&child);
        if was_spilled {
            let removed = Self::dec_fork(&mut self.spilled_child_forks, fork_ts)?;
            Ok((false, removed))
        } else {
            let removed = Self::dec_fork(&mut self.child_forks, fork_ts)?;
            Ok((removed, false))
        }
    }

    /// Moves one direct child at `fork_ts` from active to spilled; returns `true` if `fork_ts`
    /// no longer has any active direct children.
    fn mark_child_spilled(&mut self, fork_ts: u64) -> Result<bool> {
        let removed_active = Self::dec_fork(&mut self.child_forks, fork_ts)?;
        Self::inc_fork(&mut self.spilled_child_forks, fork_ts)?;
        Ok(removed_active)
    }

    /// Moves one direct child at `fork_ts` from spilled back to active.
    fn mark_child_reloaded(&mut self, fork_ts: u64) -> Result<()> {
        let _ = Self::dec_fork(&mut self.spilled_child_forks, fork_ts)?;
        Self::inc_fork(&mut self.child_forks, fork_ts)
    }

    fn min_fork_in(map: &BTreeMap<u64, usize>, exclude: Option<u64>) -> Option<u64> {
        let mut iter = map.iter();
        match (iter.next(), exclude) {
            (None, _) => None,
            (Some((&ts, &count)), Some(ex)) if ts == ex && count <= 1 => {
                iter.next().map(|(&next_ts, _)| next_ts)
            }
            (Some((&ts, _)), _) => Some(ts),
        }
    }

    fn min_any_child_fork_ts(&self, exclude_active: Option<u64>) -> Option<u64> {
        let active = Self::min_fork_in(&self.child_forks, exclude_active);
        let spilled = self.spilled_child_forks.keys().next().copied();
        match (active, spilled) {
            (Some(a), Some(s)) => Some(a.min(s)),
            (Some(x), None) | (None, Some(x)) => Some(x),
            (None, None) => None,
        }
    }

    fn min_spilled_child_fork_ts(&self, exclude: Option<u64>) -> Option<u64> {
        Self::min_fork_in(&self.spilled_child_forks, exclude)
    }

    fn max_active_child_fork_ts(&self, exclude: Option<u64>) -> Option<u64> {
        let mut iter = self.child_forks.iter().rev();
        match (iter.next(), exclude) {
            (None, _) => None,
            (Some((&ts, &count)), Some(ex)) if ts == ex && count <= 1 => {
                iter.next().map(|(&prev_ts, _)| prev_ts)
            }
            (Some((&ts, _)), _) => Some(ts),
        }
    }

    fn has_any_children(&self, exclude_active: Option<u64>) -> bool {
        !self.spilled_child_forks.is_empty()
            || self.max_active_child_fork_ts(exclude_active).is_some()
    }

    fn next_active_fork_after(&self, ts: u64) -> Option<u64> {
        self.child_forks
            .range((Bound::Excluded(ts), Bound::Unbounded))
            .next()
            .map(|(&next_ts, _)| next_ts)
    }

    fn first_active_fork_in(&self, lo: u64, hi: u64, exclude: Option<u64>) -> Option<u64> {
        if lo >= hi || self.child_forks.is_empty() {
            return None;
        }
        for (&ts, &count) in self.child_forks.range(lo..hi) {
            match exclude {
                Some(ex) if ts == ex && count <= 1 => continue,
                _ => return Some(ts),
            }
        }
        None
    }

    fn watch_insert(&mut self, watch_ts: u64, next_ts: u64, tree: u64, key: Box<[u8]>, v_ts: u64) {
        self.history_watchers
            .entry(watch_ts)
            .or_default()
            .insert((next_ts, tree, key, v_ts));
    }

    fn watch_remove(&mut self, watch_ts: u64, next_ts: u64, tree: u64, key: &[u8], v_ts: u64) {
        if let Some(bucket) = self.history_watchers.get_mut(&watch_ts) {
            bucket.remove(&(next_ts, tree, Box::from(key), v_ts));
            if bucket.is_empty() {
                self.history_watchers.remove(&watch_ts);
            }
        }
    }

    /// Moves `entries` into `history_watchers[dest_watch]` using small-to-large swap so each
    /// version relocates at most `O(log V)` times over its lifetime (O(1) when `dest` is empty).
    fn watch_merge_into(&mut self, dest_watch: u64, mut entries: BTreeSet<WatchEntry>) {
        if entries.is_empty() {
            return;
        }
        let dest = self.history_watchers.entry(dest_watch).or_default();
        if entries.len() > dest.len() {
            std::mem::swap(dest, &mut entries);
        }
        for entry in entries {
            dest.insert(entry);
        }
    }

    /// Strict per-branch cap check: `charged - release + asked <= cap` always holds.
    fn admit(&self, release: u64, asked: u64) -> Result<u64> {
        let after = self
            .charged
            .checked_sub(release)
            .ok_or_else(|| corrupt("branch release exceeds its charge"))?
            .checked_add(asked)
            .ok_or_else(overflow)?;
        if after > self.cap {
            return Err(budget_full("branch_overlay", asked, self.charged, self.cap));
        }
        Ok(after)
    }
}

struct Slot {
    generation: u32,
    branch: Option<Branch>,
}

/// A branch and its ancestors up to `main`, nearest first.
struct Chain {
    slots: [usize; CHAIN_CAP],
    len: usize,
}

/// Exact decision for mutating one `(tree, key)` cell on a branch.
#[derive(Clone, Copy)]
enum KeyWriteAction {
    NoOp,
    DeleteExistingMain {
        old_was_tombstone: bool,
        old_ts: u64,
    },
    InsertNew {
        record_main_tombstone: bool,
    },
    ReplaceHead {
        old_was_tombstone: bool,
        old_ts: u64,
        record_main_tombstone: bool,
    },
    PinHeadAndReplace {
        old_was_tombstone: bool,
        old_ts: u64,
        create_history_key: bool,
        record_main_tombstone: bool,
    },
}

struct KeyWriteInput {
    id: BranchId,
    tree: u64,
    key: Box<[u8]>,
    value: Option<Box<[u8]>>,
    ts: u64,
}

struct KeyWritePlan {
    action: KeyWriteAction,
    /// Delta to this branch's own live bytes (`main_budget` on `main`, `cap` + `speculative_budget` on child).
    live_release: u64,
    live_add: u64,
    /// Delta to child-pinned retention bytes (always `speculative_budget`, never `main_budget` or `cap`).
    pinned_release: u64,
    pinned_add: u64,
}

struct KeyWritePlanContext {
    is_main: bool,
    has_history: bool,
    max_active_child_fork: Option<u64>,
    min_spilled_child_fork: Option<u64>,
    has_any_children: bool,
}

fn plan_key_write(
    ctx: KeyWritePlanContext,
    key_len: usize,
    head: Option<(u64, Option<usize>)>,
    new_value_len: Option<usize>,
) -> Result<KeyWritePlan> {
    let KeyWritePlanContext {
        is_main,
        has_history,
        max_active_child_fork,
        min_spilled_child_fork,
        has_any_children,
    } = ctx;
    let record_main_tombstone = is_main && new_value_len.is_none() && has_any_children;
    let new_tomb_total = if record_main_tombstone {
        entry_bytes::<WriteCell>(key_len, 0)?
            .checked_add(tombstone_index_bytes(key_len)?)
            .ok_or_else(overflow)?
    } else {
        0
    };

    match head {
        None => {
            if is_main && new_value_len.is_none() && !has_any_children {
                return Ok(KeyWritePlan {
                    action: KeyWriteAction::NoOp,
                    live_release: 0,
                    live_add: 0,
                    pinned_release: 0,
                    pinned_add: 0,
                });
            }
            let (live_add, pinned_add) = if record_main_tombstone {
                (0, new_tomb_total)
            } else {
                (
                    entry_bytes::<WriteCell>(key_len, new_value_len.unwrap_or(0))?,
                    0,
                )
            };
            Ok(KeyWritePlan {
                action: KeyWriteAction::InsertNew {
                    record_main_tombstone,
                },
                live_release: 0,
                live_add,
                pinned_release: 0,
                pinned_add,
            })
        }
        Some((old_ts, old_vlen)) => {
            let old_was_tombstone = is_main && old_vlen.is_none();
            let (live_release, pinned_release) = if old_was_tombstone {
                let tomb = entry_bytes::<WriteCell>(key_len, 0)?
                    .checked_add(tombstone_index_bytes(key_len)?)
                    .ok_or_else(overflow)?;
                (0, tomb)
            } else {
                (entry_bytes::<WriteCell>(key_len, old_vlen.unwrap_or(0))?, 0)
            };

            if is_main && new_value_len.is_none() && !has_any_children {
                return Ok(KeyWritePlan {
                    action: KeyWriteAction::DeleteExistingMain {
                        old_was_tombstone,
                        old_ts,
                    },
                    live_release,
                    live_add: 0,
                    pinned_release,
                    pinned_add: 0,
                });
            }

            let old_needed = max_active_child_fork.is_some_and(|m| old_ts <= m);
            let has_older_spilled = min_spilled_child_fork.is_some_and(|m| m < old_ts);
            let redundant_main_none =
                is_main && old_vlen.is_none() && !has_history && !has_older_spilled;
            let pin_old = old_needed && !redundant_main_none;

            let (live_add, mut pinned_add) = if record_main_tombstone {
                (0, new_tomb_total)
            } else {
                (
                    entry_bytes::<WriteCell>(key_len, new_value_len.unwrap_or(0))?,
                    0,
                )
            };

            if pin_old {
                let create_history_key = !has_history;
                if create_history_key {
                    pinned_add = pinned_add
                        .checked_add(history_key_bytes(key_len)?)
                        .ok_or_else(overflow)?;
                }
                pinned_add = pinned_add
                    .checked_add(history_version_bytes(key_len, old_vlen.unwrap_or(0))?)
                    .ok_or_else(overflow)?;
                Ok(KeyWritePlan {
                    action: KeyWriteAction::PinHeadAndReplace {
                        old_was_tombstone,
                        old_ts,
                        create_history_key,
                        record_main_tombstone,
                    },
                    live_release,
                    live_add,
                    pinned_release,
                    pinned_add,
                })
            } else {
                Ok(KeyWritePlan {
                    action: KeyWriteAction::ReplaceHead {
                        old_was_tombstone,
                        old_ts,
                        record_main_tombstone,
                    },
                    live_release,
                    live_add,
                    pinned_release,
                    pinned_add,
                })
            }
        }
    }
}

struct PlannedFrameWrite<'a> {
    tree: u64,
    key: &'a [u8],
    value: Option<&'a [u8]>,
    plan: KeyWritePlan,
}

struct FrameWritePlan<'a> {
    plans: Vec<PlannedFrameWrite<'a>>,
    live_release: u64,
    live_add: u64,
    pinned_release: u64,
    pinned_add: u64,
}

/// Summary of how much `gc_branch` will free from `speculative_budget` when an excluded active
/// child fork timestamp disappears.
struct GcPlan {
    pinned_bytes_released: u64,
    dropped_history_keys: KeyMap<()>,
    dropped_main_tombstones: KeyMap<()>,
}

/// Sorted `(key, value)` snapshot iterator over one tree as seen from a branch.
pub struct BranchTreeIter<'a> {
    entries: std::vec::IntoIter<(&'a [u8], &'a [u8])>,
}

impl<'a> Iterator for BranchTreeIter<'a> {
    type Item = (&'a [u8], &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        self.entries.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.entries.size_hint()
    }
}

impl ExactSizeIterator for BranchTreeIter<'_> {}

/// Every branch of one store, single-owner: callers serialize through `&mut self`.
///
/// `main_budget` covers only `main`'s descriptor and live key-value set; speculative overlays,
/// child-pinned parent history, and child-retained `main` tombstones draw from
/// `speculative_budget`. If `speculative_budget` fills during a `main` write, oldest-lease
/// speculative branches are evicted so `main` never stalls.
pub struct BranchRegistry {
    slots: Vec<Slot>,
    free: Vec<u32>,
    main_budget: BranchBudget,
    speculative_budget: BranchBudget,
    main_tombstones: BTreeMap<u64, KeyMap<()>>,
    /// Spill references of spilled branches evicted during `main` writes, awaiting sink reclaim.
    evicted_spills: BTreeMap<BranchId, SpillRef>,
    evicted_branches: u64,
    gc_versions_inspected: u64,
    clock: u64,
    main: BranchId,
}

impl BranchRegistry {
    /// Creates a registry holding `main` with separate budgets for `main` and speculative children.
    pub fn new(main_budget_bytes: u64, speculative_budget_bytes: u64) -> Result<Self> {
        let _ = main_budget_bytes
            .checked_add(speculative_budget_bytes)
            .ok_or_else(overflow)?;
        let mut registry = Self {
            slots: Vec::new(),
            free: Vec::new(),
            main_budget: BranchBudget {
                limit: main_budget_bytes,
                held: 0,
            },
            speculative_budget: BranchBudget {
                limit: speculative_budget_bytes,
                held: 0,
            },
            main_tombstones: BTreeMap::new(),
            evicted_spills: BTreeMap::new(),
            evicted_branches: 0,
            gc_versions_inspected: 0,
            clock: 0,
            main: BranchId {
                slot: 0,
                generation: 0,
            },
        };
        let spec = ForkSpec {
            name: "main",
            lease_expires_at: u64::MAX,
            overlay_budget: main_budget_bytes,
        };
        registry.main = registry.install(BranchKind::Main, &spec, 0)?;
        Ok(registry)
    }

    #[must_use]
    pub const fn main(&self) -> BranchId {
        self.main
    }

    #[must_use]
    pub const fn main_budget(&self) -> BranchBudget {
        self.main_budget
    }

    #[must_use]
    pub const fn speculative_budget(&self) -> BranchBudget {
        self.speculative_budget
    }

    /// Total child-pinned history and `main` tombstone bytes across all live branches
    /// (accounted inside `speculative_budget`).
    #[must_use]
    pub fn speculative_pinned_bytes(&self) -> u64 {
        self.slots
            .iter()
            .filter_map(|slot| slot.branch.as_ref())
            .filter_map(|branch| match &branch.storage {
                BranchStorage::Active(overlay) => Some(overlay.pinned_bytes),
                BranchStorage::Spilled(_) => None,
            })
            .fold(0u64, u64::saturating_add)
    }

    /// Total speculative branches evicted to keep `main` writes non-blocking under `speculative_budget`.
    #[must_use]
    pub const fn evicted_branches(&self) -> u64 {
        self.evicted_branches
    }

    /// Total historical versions inspected during history GC (proves O(1) amortized drop/merge).
    #[must_use]
    pub const fn gc_versions_inspected(&self) -> u64 {
        self.gc_versions_inspected
    }

    /// Reclaims all pending evicted spill entries belonging to `sink`.
    pub fn reclaim_evicted_spills(&mut self, sink: &mut dyn BranchSpillSink) -> Result<usize> {
        let target_sink = sink.sink_id();
        let mut candidates = Vec::new();
        for (&id, &at) in &self.evicted_spills {
            if target_sink.is_none_or(|sid| sid == at.sink_id) {
                candidates
                    .try_reserve(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                candidates.push((id, at));
            }
        }
        let mut reclaimed = 0usize;
        for (id, at) in candidates {
            sink.reclaim(at)?;
            self.evicted_spills.remove(&id);
            reclaimed = reclaimed.checked_add(1).ok_or_else(overflow)?;
        }
        Ok(reclaimed)
    }

    /// Combined view across `main_budget` and `speculative_budget`.
    #[must_use]
    pub const fn budget(&self) -> BranchBudget {
        BranchBudget {
            limit: self
                .main_budget
                .limit
                .saturating_add(self.speculative_budget.limit),
            held: self
                .main_budget
                .held
                .saturating_add(self.speculative_budget.held),
        }
    }

    /// Timestamp of the latest commit on any branch.
    #[must_use]
    pub const fn clock(&self) -> u64 {
        self.clock
    }

    #[must_use]
    pub fn live_branches(&self) -> usize {
        self.slots
            .iter()
            .filter(|slot| slot.branch.is_some())
            .count()
    }

    pub fn descriptor(&self, id: BranchId) -> Result<&BranchDescriptor> {
        Ok(&self.branch(id)?.desc)
    }

    /// Bytes charged to `id`: its descriptor plus active own overlay bytes (`<= cap`).
    pub fn charged(&self, id: BranchId) -> Result<u64> {
        Ok(self.branch(id)?.charged)
    }

    /// Active overlay for `id`; fails closed if `id` is spilled.
    pub fn overlay(&self, id: BranchId) -> Result<&BranchOverlay> {
        self.branch(id)?.active_overlay()
    }

    fn budget_for(&self, kind: BranchKind) -> &BranchBudget {
        match kind {
            BranchKind::Main => &self.main_budget,
            BranchKind::Child(_) => &self.speculative_budget,
        }
    }

    fn set_budget_held(&mut self, kind: BranchKind, held: u64) {
        match kind {
            BranchKind::Main => self.main_budget.held = held,
            BranchKind::Child(_) => self.speculative_budget.held = held,
        }
    }

    /// Forks a branch off `parent` at the current clock, copying no base data.
    pub fn fork(&mut self, parent: BranchId, spec: ForkSpec<'_>) -> Result<BranchId> {
        let p = self.branch(parent)?;
        p.ensure_active()?;
        let depth = p.desc.depth.checked_add(1).ok_or_else(|| {
            refuse(format!(
                "branch {} is {MAX_BRANCH_DEPTH} deep, the most a branch may be",
                p.desc.name
            ))
        })?;
        self.install(BranchKind::Child(parent), &spec, depth)
    }

    fn install(&mut self, kind: BranchKind, spec: &ForkSpec<'_>, depth: u8) -> Result<BranchId> {
        let bytes = descriptor_bytes(spec.name.len())?;
        if bytes > spec.overlay_budget {
            return Err(budget_full("branch_overlay", bytes, 0, spec.overlay_budget));
        }
        let held = self.budget_for(kind).admit("branch_descriptor", 0, bytes)?;
        let index = match self.free.last() {
            Some(index) => *index,
            None => {
                let index = u32::try_from(self.slots.len()).map_err(|_| overflow())?;
                self.slots
                    .try_reserve(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                self.free
                    .try_reserve(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                self.slots.push(Slot {
                    generation: 0,
                    branch: None,
                });
                self.free.push(index);
                index
            }
        };
        let fork_ts = self.clock;
        let slot = usize::try_from(index)
            .ok()
            .and_then(|i| self.slots.get_mut(i))
            .ok_or_else(|| corrupt("free slot outside the slot table"))?;
        if slot.branch.is_some() {
            return Err(corrupt("free slot still holds a branch"));
        }
        let id = BranchId {
            slot: index,
            generation: slot.generation,
        };
        slot.branch = Some(Branch {
            desc: BranchDescriptor {
                id,
                name: Box::from(spec.name),
                kind,
                fork_ts,
                depth,
                overlay_id: index,
                lease_expires_at: spec.lease_expires_at,
                state: BranchState::Active,
            },
            storage: BranchStorage::Active(BranchOverlay::default()),
            children: BTreeSet::new(),
            child_forks: BTreeMap::new(),
            spilled_child_forks: BTreeMap::new(),
            history_watchers: BTreeMap::new(),
            cap: spec.overlay_budget,
            charged: bytes,
        });
        self.free.pop();
        if let BranchKind::Child(parent) = kind {
            self.branch_mut(parent)?.add_child(id, fork_ts)?;
        }
        self.set_budget_held(kind, held);
        Ok(id)
    }

    fn live_at(&self, index: usize) -> Result<&Branch> {
        self.slots
            .get(index)
            .and_then(|slot| slot.branch.as_ref())
            .ok_or_else(|| corrupt("ancestor slot is empty"))
    }

    fn branch(&self, id: BranchId) -> Result<&Branch> {
        usize::try_from(id.slot)
            .ok()
            .and_then(|i| self.slots.get(i))
            .filter(|slot| slot.generation == id.generation)
            .and_then(|slot| slot.branch.as_ref())
            .ok_or_else(|| refuse(format!("branch {id:?} is not live")))
    }

    fn branch_mut(&mut self, id: BranchId) -> Result<&mut Branch> {
        usize::try_from(id.slot)
            .ok()
            .and_then(|i| self.slots.get_mut(i))
            .filter(|slot| slot.generation == id.generation)
            .and_then(|slot| slot.branch.as_mut())
            .ok_or_else(|| refuse(format!("branch {id:?} is not live")))
    }

    fn chain(&self, id: BranchId) -> Result<Chain> {
        let mut chain = Chain {
            slots: [0; CHAIN_CAP],
            len: 0,
        };
        let mut at = Some(id);
        while let Some(current) = at {
            let branch = self.branch(current)?;
            let cell = chain
                .slots
                .get_mut(chain.len)
                .ok_or_else(|| corrupt("ancestor chain deeper than MAX_BRANCH_DEPTH"))?;
            *cell = usize::try_from(current.slot).map_err(|_| overflow())?;
            chain.len = chain.len.checked_add(1).ok_or_else(overflow)?;
            at = branch.desc.kind.parent_id();
        }
        Ok(chain)
    }

    /// `id`'s view of `key` without recording a read, pulling ancestor versions at each `fork_ts`.
    pub fn get(&self, id: BranchId, tree: u64, key: &[u8]) -> Result<Option<&[u8]>> {
        let chain = self.chain(id)?;
        let mut as_of = u64::MAX;
        for index in chain.slots.iter().take(chain.len) {
            let branch = self.live_at(*index)?;
            let overlay = branch.active_overlay()?;
            if let Some(found) = overlay.lookup_at(tree, key, as_of)? {
                return Ok(found);
            }
            as_of = branch.desc.fork_ts;
        }
        Ok(None)
    }

    /// `id`'s view of `key`, recorded in its point-read set so a merge can validate it.
    pub fn read(&mut self, id: BranchId, tree: u64, key: &[u8]) -> Result<Option<&[u8]>> {
        let branch = self.branch(id)?;
        let overlay = branch.active_overlay()?;
        if !branch.desc.kind.is_main() && !overlay.reads.contains(tree, key) {
            let bytes = entry_bytes::<()>(key.len(), 0)?;
            let charged = branch.admit(0, bytes)?;
            let held = self.speculative_budget.admit("branch_reads", 0, bytes)?;
            let branch = self.branch_mut(id)?;
            let overlay = branch.active_overlay_mut()?;
            overlay.reads.insert(tree, key, ());
            overlay.bytes = overlay.bytes.checked_add(bytes).ok_or_else(overflow)?;
            branch.charged = charged;
            self.speculative_budget.held = held;
        }
        self.get(id, tree, key)
    }

    /// Records a validated read interval on `id` for phantom validation on merge.
    pub fn record_read_range(&mut self, id: BranchId, range: BranchReadRange) -> Result<()> {
        let range = BranchReadRange::new(
            range.tree,
            &range.start,
            range.end.as_deref(),
            range.start_inclusive,
            range.end_inclusive,
        )?;
        let branch = self.branch(id)?;
        let overlay = branch.active_overlay()?;
        if branch.desc.kind.is_main() || range.is_empty() || overlay.read_ranges.contains(&range) {
            return Ok(());
        }
        let bytes = read_range_bytes(&range)?;
        let charged = branch.admit(0, bytes)?;
        let held = self
            .speculative_budget
            .admit("branch_read_ranges", 0, bytes)?;
        let branch = self.branch_mut(id)?;
        let overlay = branch.active_overlay_mut()?;
        overlay.read_ranges.insert(range);
        overlay.bytes = overlay.bytes.checked_add(bytes).ok_or_else(overflow)?;
        branch.charged = charged;
        self.speculative_budget.held = held;
        Ok(())
    }

    /// Collects all visible `(key, value)` pairs in `tree` falling inside `bounds` for `id`.
    fn visible_in_bounds<'a>(
        &'a self,
        id: BranchId,
        tree: u64,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
    ) -> Result<Vec<(&'a [u8], &'a [u8])>> {
        let chain = self.chain(id)?;
        let mut resolved: BTreeMap<&'a [u8], Option<&'a [u8]>> = BTreeMap::new();
        let mut as_of = u64::MAX;
        for index in chain.slots.iter().take(chain.len) {
            let branch = self.live_at(*index)?;
            let overlay = branch.active_overlay()?;
            if let Some(tree_keys) = overlay.writes.trees.get(&tree) {
                for (key, cell) in tree_keys.range::<[u8], _>(bounds) {
                    let key_slice: &'a [u8] = key;
                    if resolved.contains_key(key_slice) {
                        continue;
                    }
                    if cell.written_ts <= as_of {
                        resolved.insert(key_slice, cell.value.as_deref());
                    } else if let Some(versions) = overlay.history.get(tree, key_slice) {
                        let idx = versions.partition_point(|v| v.written_ts <= as_of);
                        if let Some(prev) = idx.checked_sub(1) {
                            let old = versions
                                .get(prev)
                                .ok_or_else(|| corrupt("history scan index out of bounds"))?;
                            resolved.insert(key_slice, old.value.as_deref());
                        }
                    }
                }
            }
            as_of = branch.desc.fork_ts;
        }
        let live_count = resolved.values().filter(|v| v.is_some()).count();
        let mut out = Vec::new();
        out.try_reserve_exact(live_count)
            .map_err(|_| LimboError::OutOfMemory)?;
        for (k, v) in resolved {
            if let Some(val) = v {
                out.push((k, val));
            }
        }
        Ok(out)
    }

    /// Sorted iterator over every live `(key, value)` pair in `tree` as seen from `id`.
    pub fn iter_tree(&self, id: BranchId, tree: u64) -> Result<BranchTreeIter<'_>> {
        let entries = self.visible_in_bounds(id, tree, (Bound::Unbounded, Bound::Unbounded))?;
        Ok(BranchTreeIter {
            entries: entries.into_iter(),
        })
    }

    /// Scans `range` on `id` and records `range` in `id`'s read-range set for phantom validation.
    pub fn scan_range(&mut self, id: BranchId, range: BranchReadRange) -> Result<Vec<ProllyEntry>> {
        let range = BranchReadRange::new(
            range.tree,
            &range.start,
            range.end.as_deref(),
            range.start_inclusive,
            range.end_inclusive,
        )?;
        let _ = self.chain(id)?;
        if range.is_empty() {
            return Ok(Vec::new());
        }
        self.record_read_range(id, range.clone())?;
        let visible = self.visible_in_bounds(id, range.tree, range.bounds())?;
        let mut out = Vec::new();
        out.try_reserve_exact(visible.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        for (k, v) in visible {
            out.push((Box::from(k), Box::from(v)));
        }
        Ok(out)
    }

    /// Writes `value` under `key` on `id`, returning the commit timestamp.
    pub fn put(&mut self, id: BranchId, tree: u64, key: &[u8], value: &[u8]) -> Result<u64> {
        self.commit_one(id, tree, key, Some(value))
    }

    /// Deletes `key` on `id`, returning the commit timestamp.
    pub fn remove(&mut self, id: BranchId, tree: u64, key: &[u8]) -> Result<u64> {
        self.commit_one(id, tree, key, None)
    }

    fn plan_single_write(
        &self,
        id: BranchId,
        tree: u64,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<KeyWritePlan> {
        let branch = self.branch(id)?;
        let overlay = branch.active_overlay()?;
        let head = overlay
            .writes
            .get(tree, key)
            .map(|c| (c.written_ts, c.value.as_deref().map(<[u8]>::len)));
        let has_history = overlay.history.contains(tree, key);
        plan_key_write(
            KeyWritePlanContext {
                is_main: branch.desc.kind.is_main(),
                has_history,
                max_active_child_fork: branch.max_active_child_fork_ts(None),
                min_spilled_child_fork: branch.min_spilled_child_fork_ts(None),
                has_any_children: branch.has_any_children(None),
            },
            key.len(),
            head,
            value.map(<[u8]>::len),
        )
    }

    /// Evicts the oldest-lease speculative branch `(lease_expires_at, fork_ts, id)` and its
    /// descendants deepest-first so `main` writes never stall on `speculative_budget`.
    fn evict_oldest_speculative_branch(&mut self) -> Result<bool> {
        let mut victim: Option<(u64, u64, BranchId)> = None;
        for slot in &self.slots {
            if let Some(branch) = &slot.branch {
                if !branch.desc.kind.is_main() {
                    let cand = (
                        branch.desc.lease_expires_at,
                        branch.desc.fork_ts,
                        branch.desc.id,
                    );
                    if victim.is_none_or(|cur| cand < cur) {
                        victim = Some(cand);
                    }
                }
            }
        }
        let Some((_, _, root_victim)) = victim else {
            return Ok(false);
        };
        let mut order = Vec::new();
        for slot in &self.slots {
            if let Some(branch) = &slot.branch {
                if !branch.desc.kind.is_main() {
                    order.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                    order.push((branch.desc.depth, branch.desc.id));
                }
            }
        }
        order.sort_unstable();
        let mut doomed = BTreeSet::new();
        doomed.insert(root_victim);
        for (_, id) in &order {
            if doomed.contains(id) {
                continue;
            }
            let orphaned = self
                .branch(*id)?
                .desc
                .kind
                .parent_id()
                .is_some_and(|parent| doomed.contains(&parent));
            if orphaned {
                doomed.insert(*id);
            }
        }
        self.free
            .try_reserve(doomed.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        for (_, id) in order.iter().rev() {
            if !doomed.contains(id) {
                continue;
            }
            if let BranchStorage::Spilled(at) = self.branch(*id)?.storage {
                self.evicted_spills.insert(*id, at);
            }
            let _ = self.release_raw(*id)?;
            self.evicted_branches = self.evicted_branches.saturating_add(1);
        }
        Ok(true)
    }

    fn commit_one(
        &mut self,
        id: BranchId,
        tree: u64,
        key: &[u8],
        value: Option<&[u8]>,
    ) -> Result<u64> {
        let ts = self.clock.checked_add(1).ok_or_else(overflow)?;
        let kind = self.branch(id)?.desc.kind;
        let mut plan = self.plan_single_write(id, tree, key, value)?;

        let (charged, next_main_held, next_spec_held) = if kind.is_main() {
            let mut charged = self.branch(id)?.admit(plan.live_release, plan.live_add)?;
            let mut main_held =
                self.main_budget
                    .admit("branch_overlay", plan.live_release, plan.live_add)?;
            let bound = self.slots.len().saturating_add(1);
            let mut spec_held = None;
            for _ in 0..bound {
                match self.speculative_budget.admit(
                    "branch_retention",
                    plan.pinned_release,
                    plan.pinned_add,
                ) {
                    Ok(held) => {
                        spec_held = Some(held);
                        break;
                    }
                    Err(LimboError::MemoryBudget(full)) => {
                        if !self.evict_oldest_speculative_branch()? {
                            return Err(LimboError::MemoryBudget(full));
                        }
                        plan = self.plan_single_write(id, tree, key, value)?;
                        charged = self.branch(id)?.admit(plan.live_release, plan.live_add)?;
                        main_held = self.main_budget.admit(
                            "branch_overlay",
                            plan.live_release,
                            plan.live_add,
                        )?;
                    }
                    Err(err) => return Err(err),
                }
            }
            let spec_held = spec_held
                .ok_or_else(|| corrupt("speculative eviction loop exhausted without admitting"))?;
            (charged, main_held, spec_held)
        } else {
            let charged = self.branch(id)?.admit(plan.live_release, plan.live_add)?;
            let spec_release = plan
                .live_release
                .checked_add(plan.pinned_release)
                .ok_or_else(overflow)?;
            let spec_add = plan
                .live_add
                .checked_add(plan.pinned_add)
                .ok_or_else(overflow)?;
            let spec_held =
                self.speculative_budget
                    .admit("branch_overlay", spec_release, spec_add)?;
            (charged, self.main_budget.held, spec_held)
        };

        let fresh_history = match plan.action {
            KeyWriteAction::PinHeadAndReplace {
                create_history_key: true,
                ..
            } => {
                let mut versions = Vec::new();
                versions
                    .try_reserve_exact(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                Some(versions)
            }
            KeyWriteAction::PinHeadAndReplace {
                create_history_key: false,
                ..
            } => {
                let overlay = self.branch_mut(id)?.active_overlay_mut()?;
                if let Some(versions) = overlay.history.get_mut(tree, key) {
                    versions
                        .try_reserve(1)
                        .map_err(|_| LimboError::OutOfMemory)?;
                }
                None
            }
            _ => None,
        };

        self.apply_key_write(
            KeyWriteInput {
                id,
                tree,
                key: Box::from(key),
                value: value.map(Box::from),
                ts,
            },
            &plan,
            fresh_history,
        )?;
        self.branch_mut(id)?.charged = charged;
        self.main_budget.held = next_main_held;
        self.speculative_budget.held = next_spec_held;
        self.clock = ts;
        Ok(ts)
    }

    fn record_main_tombstone(&mut self, ts: u64, tree: u64, key: &[u8]) {
        self.main_tombstones
            .entry(ts)
            .or_default()
            .insert(tree, key, ());
    }

    fn remove_main_tombstone(&mut self, ts: u64, tree: u64, key: &[u8]) {
        if let Some(keys) = self.main_tombstones.get_mut(&ts) {
            keys.remove(tree, key);
            if keys.is_empty() {
                self.main_tombstones.remove(&ts);
            }
        }
    }

    fn apply_key_write(
        &mut self,
        input: KeyWriteInput,
        plan: &KeyWritePlan,
        mut fresh_history: Option<Vec<WriteCell>>,
    ) -> Result<()> {
        let KeyWriteInput {
            id,
            tree,
            key,
            value,
            ts,
        } = input;
        match plan.action {
            KeyWriteAction::NoOp => return Ok(()),
            KeyWriteAction::DeleteExistingMain {
                old_was_tombstone,
                old_ts,
            } => {
                if old_was_tombstone {
                    self.remove_main_tombstone(old_ts, tree, &key);
                }
                let overlay = self.branch_mut(id)?.active_overlay_mut()?;
                let _ = overlay.writes.remove(tree, &key);
                overlay.bytes = overlay
                    .bytes
                    .checked_sub(plan.live_release)
                    .ok_or_else(|| corrupt("overlay bytes underflow on delete"))?;
                overlay.pinned_bytes = overlay
                    .pinned_bytes
                    .checked_sub(plan.pinned_release)
                    .ok_or_else(|| corrupt("pinned bytes underflow on delete"))?;
                return Ok(());
            }
            KeyWriteAction::InsertNew {
                record_main_tombstone,
            } => {
                if record_main_tombstone {
                    self.record_main_tombstone(ts, tree, &key);
                }
                let overlay = self.branch_mut(id)?.active_overlay_mut()?;
                overlay.writes.insert_boxed(
                    tree,
                    key,
                    WriteCell {
                        value,
                        written_ts: ts,
                    },
                );
                overlay.bytes = overlay
                    .bytes
                    .checked_add(plan.live_add)
                    .ok_or_else(overflow)?;
                overlay.pinned_bytes = overlay
                    .pinned_bytes
                    .checked_add(plan.pinned_add)
                    .ok_or_else(overflow)?;
                return Ok(());
            }
            KeyWriteAction::ReplaceHead {
                old_was_tombstone,
                old_ts,
                record_main_tombstone,
            } => {
                if old_was_tombstone {
                    self.remove_main_tombstone(old_ts, tree, &key);
                }
                if record_main_tombstone {
                    self.record_main_tombstone(ts, tree, &key);
                }
                let branch = self.branch_mut(id)?;
                let last_v_ts = branch
                    .active_overlay()?
                    .history
                    .get(tree, &key)
                    .and_then(|vs| vs.last())
                    .map(|v| v.written_ts);
                if let Some(v_ts) = last_v_ts {
                    let watch_ts = branch
                        .first_active_fork_in(v_ts, old_ts, None)
                        .ok_or_else(|| corrupt("existing history version lacks watching fork"))?;
                    branch.watch_remove(watch_ts, old_ts, tree, &key, v_ts);
                    branch.watch_insert(watch_ts, ts, tree, key.clone(), v_ts);
                }
                let overlay = branch.active_overlay_mut()?;
                overlay.writes.insert_boxed(
                    tree,
                    key,
                    WriteCell {
                        value,
                        written_ts: ts,
                    },
                );
                overlay.bytes = overlay
                    .bytes
                    .checked_sub(plan.live_release)
                    .and_then(|b| b.checked_add(plan.live_add))
                    .ok_or_else(|| corrupt("overlay bytes out of step on replace"))?;
                overlay.pinned_bytes = overlay
                    .pinned_bytes
                    .checked_sub(plan.pinned_release)
                    .and_then(|b| b.checked_add(plan.pinned_add))
                    .ok_or_else(|| corrupt("pinned bytes out of step on replace"))?;
                return Ok(());
            }
            KeyWriteAction::PinHeadAndReplace {
                old_was_tombstone,
                old_ts,
                create_history_key,
                record_main_tombstone,
            } => {
                if old_was_tombstone {
                    self.remove_main_tombstone(old_ts, tree, &key);
                }
                if record_main_tombstone {
                    self.record_main_tombstone(ts, tree, &key);
                }
                let branch = self.branch_mut(id)?;
                let watch_ts = branch
                    .first_active_fork_in(old_ts, ts, None)
                    .ok_or_else(|| corrupt("pinned version has no watching active child fork"))?;
                let overlay = branch.active_overlay_mut()?;
                let old = overlay
                    .writes
                    .insert(
                        tree,
                        &key,
                        WriteCell {
                            value,
                            written_ts: ts,
                        },
                    )
                    .ok_or_else(|| corrupt("expected existing write cell when pinning history"))?;
                if create_history_key {
                    let mut versions = match fresh_history.take() {
                        Some(v) => v,
                        None => {
                            let mut v = Vec::new();
                            v.try_reserve_exact(1)
                                .map_err(|_| LimboError::OutOfMemory)?;
                            v
                        }
                    };
                    versions.push(old);
                    overlay.history.insert_boxed(tree, key.clone(), versions);
                } else {
                    let versions = overlay
                        .history
                        .get_mut(tree, &key)
                        .ok_or_else(|| corrupt("expected existing history entry when pinning"))?;
                    versions.push(old);
                }
                overlay.bytes = overlay
                    .bytes
                    .checked_sub(plan.live_release)
                    .and_then(|b| b.checked_add(plan.live_add))
                    .ok_or_else(|| corrupt("overlay bytes out of step on pin"))?;
                overlay.pinned_bytes = overlay
                    .pinned_bytes
                    .checked_sub(plan.pinned_release)
                    .and_then(|b| b.checked_add(plan.pinned_add))
                    .ok_or_else(|| corrupt("pinned bytes out of step on pin"))?;
                branch.watch_insert(watch_ts, ts, tree, key, old_ts);
            }
        }
        Ok(())
    }

    /// Computes exact GC savings from `speculative_budget` on `id` if the last active child at
    /// `removed_active_fork_ts` disappears, inspecting only the unpinned watcher prefix in O(1)
    /// amortized work.
    fn plan_gc(&self, id: BranchId, removed_active_fork_ts: u64) -> Result<GcPlan> {
        let branch = self.branch(id)?;
        let overlay = branch.active_overlay()?;
        let is_main = branch.desc.kind.is_main();
        let mut pinned_bytes_released = 0u64;
        let mut dropped_history_keys = KeyMap::default();
        let mut dropped_main_tombstones = KeyMap::default();

        if let Some(bucket) = branch.history_watchers.get(&removed_active_fork_ts) {
            let f_next = branch.next_active_fork_after(removed_active_fork_ts);
            for &(next_ts, tree, ref key, v_ts) in bucket {
                if f_next.is_some_and(|n| next_ts > n) {
                    break;
                }
                let Some(versions) = overlay.history.get(tree, key) else {
                    continue;
                };
                let Ok(idx) = versions.binary_search_by_key(&v_ts, |v| v.written_ts) else {
                    continue;
                };
                let head_ts = overlay
                    .writes
                    .get(tree, key)
                    .ok_or_else(|| corrupt("history key missing from writes"))?
                    .written_ts;
                let actual_next_ts = idx
                    .checked_add(1)
                    .and_then(|n| versions.get(n))
                    .map_or(head_ts, |v| v.written_ts);
                if branch
                    .first_active_fork_in(v_ts, actual_next_ts, Some(removed_active_fork_ts))
                    .is_some()
                {
                    continue;
                }
                let v = versions
                    .get(idx)
                    .ok_or_else(|| corrupt("history index out of bounds"))?;
                pinned_bytes_released = pinned_bytes_released
                    .checked_add(history_version_bytes(
                        key.len(),
                        value_len(v.value.as_deref()),
                    )?)
                    .ok_or_else(overflow)?;
                let mut dropped_count = 1usize;
                if is_main && idx == 0 {
                    let min_spilled = branch.min_spilled_child_fork_ts(None);
                    let mut scan = 1usize;
                    while let Some(next_v) = versions.get(scan) {
                        if next_v.value.is_some()
                            || min_spilled.is_some_and(|m| m < next_v.written_ts)
                        {
                            break;
                        }
                        pinned_bytes_released = pinned_bytes_released
                            .checked_add(history_version_bytes(key.len(), 0)?)
                            .ok_or_else(overflow)?;
                        dropped_count = dropped_count.checked_add(1).ok_or_else(overflow)?;
                        scan = scan.checked_add(1).ok_or_else(overflow)?;
                    }
                }
                if dropped_count >= versions.len() {
                    pinned_bytes_released = pinned_bytes_released
                        .checked_add(history_key_bytes(key.len())?)
                        .ok_or_else(overflow)?;
                    dropped_history_keys.insert(tree, key, ());
                }
            }
        }

        if is_main {
            let min_fork = branch.min_any_child_fork_ts(Some(removed_active_fork_ts));
            for (&ts, keys) in &self.main_tombstones {
                if min_fork.is_some_and(|m| ts > m) {
                    break;
                }
                for (tree, key, ()) in keys.iter() {
                    let still_has_history = overlay.history.contains(tree, key)
                        && !dropped_history_keys.contains(tree, key);
                    if !still_has_history {
                        let cell_bytes = entry_bytes::<WriteCell>(key.len(), 0)?;
                        let idx_bytes = tombstone_index_bytes(key.len())?;
                        pinned_bytes_released = pinned_bytes_released
                            .checked_add(cell_bytes)
                            .and_then(|n| n.checked_add(idx_bytes))
                            .ok_or_else(overflow)?;
                        dropped_main_tombstones.insert(tree, key, ());
                    }
                }
            }
        }

        Ok(GcPlan {
            pinned_bytes_released,
            dropped_history_keys,
            dropped_main_tombstones,
        })
    }

    /// Reclaims unpinned history versions (in O(1) amortized work via `history_watchers`) and
    /// obsolete `main` tombstones, crediting `speculative_budget` and returning bytes freed.
    fn gc_branch(&mut self, id: BranchId, removed_active_fork_ts: Option<u64>) -> Result<u64> {
        let is_main = self.branch(id)?.desc.kind.is_main();
        let mut released = 0u64;
        let mut inspected = 0u64;

        if let Some(removed_ts) = removed_active_fork_ts {
            let branch = self.branch_mut(id)?;
            let f_next = branch.next_active_fork_after(removed_ts);
            if let Some(mut bucket) = branch.history_watchers.remove(&removed_ts) {
                let alive = match f_next.and_then(|n| n.checked_add(1)) {
                    Some(cut) => bucket.split_off(&(cut, 0, Box::new([]), 0)),
                    None => BTreeSet::new(),
                };
                if let Some(dest) = f_next {
                    branch.watch_merge_into(dest, alive);
                }
                for (_, tree, key, v_ts) in bucket {
                    inspected = inspected.saturating_add(1);
                    let (head_ts, remove_idx, actual_next_ts, prev_ts) = {
                        let overlay = branch.active_overlay()?;
                        let Some(versions) = overlay.history.get(tree, &key) else {
                            continue;
                        };
                        let Ok(idx) = versions.binary_search_by_key(&v_ts, |v| v.written_ts) else {
                            continue;
                        };
                        let head_ts = overlay
                            .writes
                            .get(tree, &key)
                            .ok_or_else(|| corrupt("history key missing from writes"))?
                            .written_ts;
                        let actual_next_ts = idx
                            .checked_add(1)
                            .and_then(|n| versions.get(n))
                            .map_or(head_ts, |v| v.written_ts);
                        let prev_ts = idx
                            .checked_sub(1)
                            .and_then(|p| versions.get(p))
                            .map(|p| p.written_ts);
                        (head_ts, idx, actual_next_ts, prev_ts)
                    };
                    if let Some(still_watch) =
                        branch.first_active_fork_in(v_ts, actual_next_ts, None)
                    {
                        branch.watch_insert(still_watch, actual_next_ts, tree, key, v_ts);
                        continue;
                    }
                    if let Some(prev_v_ts) = prev_ts {
                        let prev_watch = branch
                            .first_active_fork_in(prev_v_ts, v_ts, None)
                            .ok_or_else(|| {
                                corrupt("preceding history version lacks watching fork")
                            })?;
                        branch.watch_remove(prev_watch, v_ts, tree, &key, prev_v_ts);
                        branch.watch_insert(
                            prev_watch,
                            actual_next_ts,
                            tree,
                            key.clone(),
                            prev_v_ts,
                        );
                    }
                    let removed = {
                        let overlay = branch.active_overlay_mut()?;
                        let versions = overlay
                            .history
                            .get_mut(tree, &key)
                            .ok_or_else(|| corrupt("history key vanished during gc"))?;
                        versions.remove(remove_idx)
                    };
                    released = released
                        .checked_add(history_version_bytes(
                            key.len(),
                            value_len(removed.value.as_deref()),
                        )?)
                        .ok_or_else(overflow)?;

                    if is_main && remove_idx == 0 {
                        let min_spilled = branch.min_spilled_child_fork_ts(None);
                        loop {
                            let bottom_info = {
                                let overlay = branch.active_overlay()?;
                                let Some(versions) = overlay.history.get(tree, &key) else {
                                    break;
                                };
                                match versions.first() {
                                    Some(v)
                                        if v.value.is_none()
                                            && !min_spilled.is_some_and(|m| m < v.written_ts) =>
                                    {
                                        let next_after =
                                            versions.get(1).map_or(head_ts, |n| n.written_ts);
                                        Some((v.written_ts, next_after))
                                    }
                                    _ => None,
                                }
                            };
                            let Some((bottom_ts, bottom_next_ts)) = bottom_info else {
                                break;
                            };
                            if let Some(bottom_watch) =
                                branch.first_active_fork_in(bottom_ts, bottom_next_ts, None)
                            {
                                branch.watch_remove(
                                    bottom_watch,
                                    bottom_next_ts,
                                    tree,
                                    &key,
                                    bottom_ts,
                                );
                            }
                            let overlay = branch.active_overlay_mut()?;
                            let versions = overlay
                                .history
                                .get_mut(tree, &key)
                                .ok_or_else(|| corrupt("history key vanished during bottom gc"))?;
                            let _ = versions.remove(0);
                            released = released
                                .checked_add(history_version_bytes(key.len(), 0)?)
                                .ok_or_else(overflow)?;
                        }
                    }

                    let now_empty = branch
                        .active_overlay()?
                        .history
                        .get(tree, &key)
                        .is_some_and(Vec::is_empty);
                    if now_empty {
                        let overlay = branch.active_overlay_mut()?;
                        let _ = overlay.history.remove(tree, &key);
                        released = released
                            .checked_add(history_key_bytes(key.len())?)
                            .ok_or_else(overflow)?;
                    }
                }
            }
        }

        if is_main && !self.main_tombstones.is_empty() {
            let min_fork = self.branch(id)?.min_any_child_fork_ts(None);
            let mut reclaim_ts = Vec::new();
            for &ts in self.main_tombstones.keys() {
                if min_fork.is_some_and(|m| ts > m) {
                    break;
                }
                reclaim_ts
                    .try_reserve(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                reclaim_ts.push(ts);
            }
            for ts in reclaim_ts {
                if let Some(keys) = self.main_tombstones.remove(&ts) {
                    let overlay = self.branch_mut(id)?.active_overlay_mut()?;
                    for (tree, key, ()) in keys.iter() {
                        if !overlay.history.contains(tree, key) {
                            let _ = overlay.writes.remove(tree, key);
                            let cell_bytes = entry_bytes::<WriteCell>(key.len(), 0)?;
                            let idx_bytes = tombstone_index_bytes(key.len())?;
                            released = released
                                .checked_add(cell_bytes)
                                .and_then(|n| n.checked_add(idx_bytes))
                                .ok_or_else(overflow)?;
                        }
                    }
                }
            }
        }

        self.gc_versions_inspected = self.gc_versions_inspected.saturating_add(inspected);
        if released > 0 {
            let overlay = self.branch_mut(id)?.active_overlay_mut()?;
            overlay.pinned_bytes = overlay
                .pinned_bytes
                .checked_sub(released)
                .ok_or_else(|| corrupt("gc release exceeds pinned bytes"))?;
            self.speculative_budget.held = self
                .speculative_budget
                .held
                .checked_sub(released)
                .ok_or_else(|| corrupt("gc release exceeds speculative budget held"))?;
        }
        Ok(released)
    }

    fn plan_frame_writes<'a>(
        &self,
        target: BranchId,
        coalesced: &BTreeMap<u64, BTreeMap<&'a [u8], Option<&'a [u8]>>>,
    ) -> Result<FrameWritePlan<'a>> {
        let branch = self.branch(target)?;
        let overlay = branch.active_overlay()?;
        let is_main = branch.desc.kind.is_main();
        let max_active = branch.max_active_child_fork_ts(None);
        let min_spilled = branch.min_spilled_child_fork_ts(None);
        let has_any = branch.has_any_children(None);

        let mut total_live_release = 0u64;
        let mut total_live_add = 0u64;
        let mut total_pinned_release = 0u64;
        let mut total_pinned_add = 0u64;
        let mut plans = Vec::new();
        for (&tree, keys) in coalesced {
            for (&key, &value) in keys {
                let head = overlay
                    .writes
                    .get(tree, key)
                    .map(|c| (c.written_ts, c.value.as_deref().map(<[u8]>::len)));
                let has_history = overlay.history.contains(tree, key);
                let plan = plan_key_write(
                    KeyWritePlanContext {
                        is_main,
                        has_history,
                        max_active_child_fork: max_active,
                        min_spilled_child_fork: min_spilled,
                        has_any_children: has_any,
                    },
                    key.len(),
                    head,
                    value.map(<[u8]>::len),
                )?;
                total_live_release = total_live_release
                    .checked_add(plan.live_release)
                    .ok_or_else(overflow)?;
                total_live_add = total_live_add
                    .checked_add(plan.live_add)
                    .ok_or_else(overflow)?;
                total_pinned_release = total_pinned_release
                    .checked_add(plan.pinned_release)
                    .ok_or_else(overflow)?;
                total_pinned_add = total_pinned_add
                    .checked_add(plan.pinned_add)
                    .ok_or_else(overflow)?;
                plans.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                plans.push(PlannedFrameWrite {
                    tree,
                    key,
                    value,
                    plan,
                });
            }
        }
        Ok(FrameWritePlan {
            plans,
            live_release: total_live_release,
            live_add: total_live_add,
            pinned_release: total_pinned_release,
            pinned_add: total_pinned_add,
        })
    }

    /// Commits every `Put` and `Remove` of `frame` onto `target` atomically at one timestamp,
    /// or refuses before changing anything.
    pub fn apply_frame(&mut self, target: BranchId, frame: &EnvelopeSlice<'_>) -> Result<u64> {
        let mut coalesced: BTreeMap<u64, BTreeMap<&[u8], Option<&[u8]>>> = BTreeMap::new();
        for op in frame.ops() {
            let (tree, key, value) = write_of(op?)?;
            coalesced.entry(tree).or_default().insert(key, value);
        }

        let ts = self.clock.checked_add(1).ok_or_else(overflow)?;
        let kind = self.branch(target)?.desc.kind;
        let mut frame_plan = self.plan_frame_writes(target, &coalesced)?;

        let (charged, next_main_held, next_spec_held) = if kind.is_main() {
            let mut charged = self
                .branch(target)?
                .admit(frame_plan.live_release, frame_plan.live_add)?;
            let mut main_held = self.main_budget.admit(
                "branch_overlay",
                frame_plan.live_release,
                frame_plan.live_add,
            )?;
            let bound = self.slots.len().saturating_add(1);
            let mut spec_held = None;
            for _ in 0..bound {
                match self.speculative_budget.admit(
                    "branch_retention",
                    frame_plan.pinned_release,
                    frame_plan.pinned_add,
                ) {
                    Ok(held) => {
                        spec_held = Some(held);
                        break;
                    }
                    Err(LimboError::MemoryBudget(full)) => {
                        if !self.evict_oldest_speculative_branch()? {
                            return Err(LimboError::MemoryBudget(full));
                        }
                        frame_plan = self.plan_frame_writes(target, &coalesced)?;
                        charged = self
                            .branch(target)?
                            .admit(frame_plan.live_release, frame_plan.live_add)?;
                        main_held = self.main_budget.admit(
                            "branch_overlay",
                            frame_plan.live_release,
                            frame_plan.live_add,
                        )?;
                    }
                    Err(err) => return Err(err),
                }
            }
            let spec_held = spec_held
                .ok_or_else(|| corrupt("speculative eviction loop exhausted without admitting"))?;
            (charged, main_held, spec_held)
        } else {
            let charged = self
                .branch(target)?
                .admit(frame_plan.live_release, frame_plan.live_add)?;
            let spec_rel = frame_plan
                .live_release
                .checked_add(frame_plan.pinned_release)
                .ok_or_else(overflow)?;
            let spec_add = frame_plan
                .live_add
                .checked_add(frame_plan.pinned_add)
                .ok_or_else(overflow)?;
            let spec_held = self
                .speculative_budget
                .admit("branch_overlay", spec_rel, spec_add)?;
            (charged, self.main_budget.held, spec_held)
        };

        let plans = frame_plan.plans;

        // Pre-reserve all existing and fresh history Vecs before mutating state.
        let mut fresh_vecs = Vec::new();
        fresh_vecs
            .try_reserve_exact(plans.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        {
            let overlay = self.branch_mut(target)?.active_overlay_mut()?;
            for item in &plans {
                match item.plan.action {
                    KeyWriteAction::PinHeadAndReplace {
                        create_history_key: true,
                        ..
                    } => {
                        let mut v = Vec::new();
                        v.try_reserve_exact(1)
                            .map_err(|_| LimboError::OutOfMemory)?;
                        fresh_vecs.push(Some(v));
                    }
                    KeyWriteAction::PinHeadAndReplace {
                        create_history_key: false,
                        ..
                    } => {
                        if let Some(versions) = overlay.history.get_mut(item.tree, item.key) {
                            versions
                                .try_reserve(1)
                                .map_err(|_| LimboError::OutOfMemory)?;
                        }
                        fresh_vecs.push(None);
                    }
                    _ => fresh_vecs.push(None),
                }
            }
        }

        for (item, fresh) in plans.into_iter().zip(fresh_vecs) {
            self.apply_key_write(
                KeyWriteInput {
                    id: target,
                    tree: item.tree,
                    key: Box::from(item.key),
                    value: item.value.map(Box::from),
                    ts,
                },
                &item.plan,
                fresh,
            )?;
        }
        self.branch_mut(target)?.charged = charged;
        self.main_budget.held = next_main_held;
        self.speculative_budget.held = next_spec_held;
        self.clock = ts;
        Ok(ts)
    }

    /// Merges `id` into its parent: always checks write-write conflicts across every
    /// [`ValidationMode`], plus point-read and read-range phantom conflicts under
    /// `ResolverRange` and `PostgresSsi`. Validates net budget, clock, and slot release before
    /// encoding into `pool` so refused merges never leak or pin slabs.
    pub fn merge(
        &mut self,
        id: BranchId,
        mode: ValidationMode,
        pool: &mut EnvelopeSlabPool,
    ) -> Result<MergeOutcome> {
        let branch = self.branch(id)?;
        let branch_overlay = branch.active_overlay()?;
        branch.ensure_leaf()?;
        let parent_id = match branch.desc.kind {
            BranchKind::Main => return Err(refuse("main has no parent to merge into".into())),
            BranchKind::Child(parent_id) => parent_id,
        };
        let parent = self.branch(parent_id)?;
        let parent_overlay = parent.active_overlay()?;
        let parent_kind = parent.desc.kind;
        let fork_ts = branch.desc.fork_ts;

        let newer = |tree: u64, key: &[u8]| {
            parent_overlay
                .writes
                .get(tree, key)
                .is_some_and(|cell| cell.written_ts > fork_ts)
        };

        let mut colliding = BTreeSet::new();
        // Write-write conflicts are enforced in every mode so merge never silently clobbers
        // newer parent writes (docs/CONCURRENCY_DESIGN_PT2.md Item 10.1 AC4).
        for (tree, key, _) in branch_overlay.writes.iter() {
            if newer(tree, key) {
                colliding.insert(BranchKey {
                    tree,
                    key: Box::from(key),
                });
            }
        }
        match mode {
            ValidationMode::None | ValidationMode::SnapshotOnly => {}
            ValidationMode::ResolverRange | ValidationMode::PostgresSsi => {
                for (tree, key, ()) in branch_overlay.reads.iter() {
                    if newer(tree, key) {
                        colliding.insert(BranchKey {
                            tree,
                            key: Box::from(key),
                        });
                    }
                }
                for range in &branch_overlay.read_ranges {
                    if let Some(parent_keys) = parent_overlay.writes.trees.get(&range.tree) {
                        for (key, cell) in parent_keys.range::<[u8], _>(range.bounds()) {
                            if cell.written_ts > fork_ts {
                                colliding.insert(BranchKey {
                                    tree: range.tree,
                                    key: key.clone(),
                                });
                            }
                        }
                    }
                }
            }
        }
        if !colliding.is_empty() {
            let mut colliding_keys = Vec::new();
            colliding_keys
                .try_reserve_exact(colliding.len())
                .map_err(|_| LimboError::OutOfMemory)?;
            for k in colliding {
                colliding_keys.push(k);
            }
            return Ok(MergeOutcome::Conflicts { colliding_keys });
        }

        // Pre-validate clock, GC savings, net parent write delta, nested read/range propagation,
        // and slot/history reservations BEFORE calling `pool.encode(...)`.
        let ts = self.clock.checked_add(1).ok_or_else(overflow)?;

        let removes_fork_ts = parent
            .child_forks
            .get(&fork_ts)
            .is_some_and(|&count| count <= 1);
        let gc_plan = if removes_fork_ts {
            self.plan_gc(parent_id, fork_ts)?
        } else {
            GcPlan {
                pinned_bytes_released: 0,
                dropped_history_keys: KeyMap::default(),
                dropped_main_tombstones: KeyMap::default(),
            }
        };
        let remaining_max_active = parent.max_active_child_fork_ts(Some(fork_ts));
        let remaining_min_spilled = parent.min_spilled_child_fork_ts(None);
        let remaining_has_any = parent.has_any_children(Some(fork_ts));

        let mut write_live_release = 0u64;
        let mut write_live_add = 0u64;
        let mut write_pinned_release = 0u64;
        let mut write_pinned_add = 0u64;
        let mut pin_existing_history = Vec::new();
        let mut fresh_history_count = 0usize;
        for (tree, key, cell) in branch_overlay.writes.iter() {
            let head = if gc_plan.dropped_main_tombstones.contains(tree, key) {
                None
            } else {
                parent_overlay
                    .writes
                    .get(tree, key)
                    .map(|c| (c.written_ts, c.value.as_deref().map(<[u8]>::len)))
            };
            let has_history = parent_overlay.history.contains(tree, key)
                && !gc_plan.dropped_history_keys.contains(tree, key);
            let plan = plan_key_write(
                KeyWritePlanContext {
                    is_main: parent_kind.is_main(),
                    has_history,
                    max_active_child_fork: remaining_max_active,
                    min_spilled_child_fork: remaining_min_spilled,
                    has_any_children: remaining_has_any,
                },
                key.len(),
                head,
                cell.value.as_deref().map(<[u8]>::len),
            )?;
            write_live_release = write_live_release
                .checked_add(plan.live_release)
                .ok_or_else(overflow)?;
            write_live_add = write_live_add
                .checked_add(plan.live_add)
                .ok_or_else(overflow)?;
            write_pinned_release = write_pinned_release
                .checked_add(plan.pinned_release)
                .ok_or_else(overflow)?;
            write_pinned_add = write_pinned_add
                .checked_add(plan.pinned_add)
                .ok_or_else(overflow)?;
            match plan.action {
                KeyWriteAction::PinHeadAndReplace {
                    create_history_key: false,
                    ..
                } => {
                    pin_existing_history
                        .try_reserve(1)
                        .map_err(|_| LimboError::OutOfMemory)?;
                    pin_existing_history.push((tree, Box::from(key)));
                }
                KeyWriteAction::PinHeadAndReplace {
                    create_history_key: true,
                    ..
                } => {
                    fresh_history_count =
                        fresh_history_count.checked_add(1).ok_or_else(overflow)?;
                }
                _ => {}
            }
        }

        let mut propagated_read_bytes = 0u64;
        if !parent_kind.is_main() {
            for (tree, key, ()) in branch_overlay.reads.iter() {
                if !parent_overlay.reads.contains(tree, key) {
                    propagated_read_bytes = propagated_read_bytes
                        .checked_add(entry_bytes::<()>(key.len(), 0)?)
                        .ok_or_else(overflow)?;
                }
            }
            for range in &branch_overlay.read_ranges {
                if !parent_overlay.read_ranges.contains(range) {
                    propagated_read_bytes = propagated_read_bytes
                        .checked_add(read_range_bytes(range)?)
                        .ok_or_else(overflow)?;
                }
            }
        }

        let parent_live_release = write_live_release;
        let parent_live_add = write_live_add
            .checked_add(propagated_read_bytes)
            .ok_or_else(overflow)?;
        let next_parent_charged = parent.admit(parent_live_release, parent_live_add)?;

        let branch_charged = branch.charged;
        let (next_main_held, next_spec_held) = match parent_kind {
            BranchKind::Main => {
                let main_held =
                    self.main_budget
                        .admit("branch_merge", parent_live_release, parent_live_add)?;
                let spec_release = branch_charged
                    .checked_add(gc_plan.pinned_bytes_released)
                    .and_then(|n| n.checked_add(write_pinned_release))
                    .ok_or_else(overflow)?;
                let spec_held = self.speculative_budget.admit(
                    "branch_merge",
                    spec_release,
                    write_pinned_add,
                )?;
                (main_held, spec_held)
            }
            BranchKind::Child(_) => {
                let spec_release = branch_charged
                    .checked_add(gc_plan.pinned_bytes_released)
                    .and_then(|n| n.checked_add(parent_live_release))
                    .and_then(|n| n.checked_add(write_pinned_release))
                    .ok_or_else(overflow)?;
                let spec_add = parent_live_add
                    .checked_add(write_pinned_add)
                    .ok_or_else(overflow)?;
                let spec_held =
                    self.speculative_budget
                        .admit("branch_merge", spec_release, spec_add)?;
                (self.main_budget.held, spec_held)
            }
        };

        self.free
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        for (tree, key) in pin_existing_history {
            let parent_overlay = self.branch_mut(parent_id)?.active_overlay_mut()?;
            if let Some(versions) = parent_overlay.history.get_mut(tree, &key) {
                versions
                    .try_reserve(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
            }
        }
        let mut fresh_history_pool = Vec::new();
        fresh_history_pool
            .try_reserve_exact(fresh_history_count)
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..fresh_history_count {
            let mut v = Vec::new();
            v.try_reserve_exact(1)
                .map_err(|_| LimboError::OutOfMemory)?;
            fresh_history_pool.push(v);
        }

        let envelope = {
            let branch_overlay = self.branch(id)?.active_overlay()?;
            let mut ops = Vec::new();
            ops.try_reserve_exact(branch_overlay.writes.len())
                .map_err(|_| LimboError::OutOfMemory)?;
            for (tree, key, cell) in branch_overlay.writes.iter() {
                ops.push(op_of(tree, key, cell.value.as_deref()));
            }
            pool.encode(id.as_u64(), fork_ts, &ops)?
        };

        let (released_branch, _) = self.release_raw(id)?;
        let BranchStorage::Active(child_overlay) = released_branch.storage else {
            return Err(corrupt("active branch turned spilled during merge"));
        };

        for (tree, keys) in child_overlay.writes.trees {
            for (key, cell) in keys {
                let (head, has_history, max_active, min_spilled, has_any) = {
                    let parent = self.branch(parent_id)?;
                    let po = parent.active_overlay()?;
                    (
                        po.writes
                            .get(tree, &key)
                            .map(|c| (c.written_ts, c.value.as_deref().map(<[u8]>::len))),
                        po.history.contains(tree, &key),
                        parent.max_active_child_fork_ts(None),
                        parent.min_spilled_child_fork_ts(None),
                        parent.has_any_children(None),
                    )
                };
                let plan = plan_key_write(
                    KeyWritePlanContext {
                        is_main: parent_kind.is_main(),
                        has_history,
                        max_active_child_fork: max_active,
                        min_spilled_child_fork: min_spilled,
                        has_any_children: has_any,
                    },
                    key.len(),
                    head,
                    cell.value.as_deref().map(<[u8]>::len),
                )?;
                let fresh = match plan.action {
                    KeyWriteAction::PinHeadAndReplace {
                        create_history_key: true,
                        ..
                    } => fresh_history_pool.pop(),
                    _ => None,
                };
                self.apply_key_write(
                    KeyWriteInput {
                        id: parent_id,
                        tree,
                        key,
                        value: cell.value,
                        ts,
                    },
                    &plan,
                    fresh,
                )?;
            }
        }

        if !parent_kind.is_main() {
            let parent_overlay = self.branch_mut(parent_id)?.active_overlay_mut()?;
            for (tree, keys) in child_overlay.reads.trees {
                for (key, ()) in keys {
                    if !parent_overlay.reads.contains(tree, &key) {
                        let added = entry_bytes::<()>(key.len(), 0)?;
                        parent_overlay.reads.insert_boxed(tree, key, ());
                        parent_overlay.bytes = parent_overlay
                            .bytes
                            .checked_add(added)
                            .ok_or_else(overflow)?;
                    }
                }
            }
            for range in child_overlay.read_ranges {
                if !parent_overlay.read_ranges.contains(&range) {
                    let added = read_range_bytes(&range)?;
                    parent_overlay.read_ranges.insert(range);
                    parent_overlay.bytes = parent_overlay
                        .bytes
                        .checked_add(added)
                        .ok_or_else(overflow)?;
                }
            }
        }

        self.branch_mut(parent_id)?.charged = next_parent_charged;
        self.main_budget.held = next_main_held;
        self.speculative_budget.held = next_spec_held;
        self.clock = ts;
        Ok(MergeOutcome::Committed {
            new_parent_ts: ts,
            envelope,
        })
    }

    /// Drops `id`, reclaiming its spill entry in `sink` if spilled (or previously evicted while
    /// spilled) and freeing all speculative bytes (branch charge plus unpinned parent history /
    /// tombstones). Dropping a spilled branch without passing `Some(sink)` fails closed before
    /// mutating state.
    pub fn drop_branch(
        &mut self,
        id: BranchId,
        sink: Option<&mut dyn BranchSpillSink>,
    ) -> Result<u64> {
        if let Some(&at) = self.evicted_spills.get(&id) {
            let sink = sink.ok_or_else(|| {
                refuse(format!(
                    "evicted spilled branch {id:?} requires its spill sink to reclaim storage"
                ))
            })?;
            sink.reclaim(at)?;
            self.evicted_spills.remove(&id);
            return Ok(0);
        }
        let spill = {
            let branch = self.branch(id)?;
            if branch.desc.kind.is_main() {
                return Err(refuse("main cannot be dropped".into()));
            }
            branch.ensure_leaf()?;
            match branch.storage {
                BranchStorage::Active(_) => None,
                BranchStorage::Spilled(at) => Some((at, branch.desc.name.clone())),
            }
        };
        self.free
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        if let Some((at, name)) = spill {
            let sink = sink.ok_or_else(|| {
                refuse(format!(
                    "spilled branch {name} requires its spill sink to drop and reclaim storage"
                ))
            })?;
            sink.reclaim(at)?;
        }
        let (released, gc_released) = self.release_raw(id)?;
        released
            .charged
            .checked_add(gc_released)
            .ok_or_else(overflow)
    }

    fn release_raw(&mut self, id: BranchId) -> Result<(Branch, u64)> {
        self.free
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        let slot = usize::try_from(id.slot)
            .ok()
            .and_then(|i| self.slots.get_mut(i))
            .filter(|slot| slot.generation == id.generation)
            .ok_or_else(|| refuse(format!("branch {id:?} is not live")))?;
        let branch = slot
            .branch
            .take()
            .ok_or_else(|| refuse(format!("branch {id:?} is not live")))?;
        if let Some(next) = slot.generation.checked_add(1) {
            slot.generation = next;
            self.free.push(id.slot);
        }
        let kind = branch.desc.kind;
        let was_spilled = matches!(branch.storage, BranchStorage::Spilled(_));
        let next_held = self
            .budget_for(kind)
            .held
            .checked_sub(branch.charged)
            .ok_or_else(|| corrupt("branch charge exceeds the bytes held"))?;
        self.set_budget_held(kind, next_held);

        let mut gc_released = 0u64;
        if let BranchKind::Child(parent_id) = kind {
            let (removed_active, removed_spilled) =
                self.branch_mut(parent_id)?
                    .remove_child(id, branch.desc.fork_ts, was_spilled)?;
            if removed_active || removed_spilled {
                let removed_active_ts = if removed_active {
                    Some(branch.desc.fork_ts)
                } else {
                    None
                };
                gc_released = self.gc_branch(parent_id, removed_active_ts)?;
            }
        }
        Ok((branch, gc_released))
    }

    /// Extends `id`'s lease to `lease_expires_at`.
    pub fn renew_lease(&mut self, id: BranchId, lease_expires_at: u64) -> Result<()> {
        let branch = self.branch_mut(id)?;
        if branch.desc.kind.is_main() {
            return Err(refuse("main holds no lease".into()));
        }
        branch.desc.lease_expires_at = lease_expires_at;
        Ok(())
    }

    /// Drops every branch whose lease ended at or before `now` together with its descendants.
    /// If any expiring branch is spilled and `sink` is `None` or belongs to a different sink,
    /// fails closed before dropping any branch.
    pub fn expire_stale_branches(
        &mut self,
        now: u64,
        mut sink: Option<&mut dyn BranchSpillSink>,
    ) -> Result<ExpiryReport> {
        let mut order = Vec::new();
        for slot in &self.slots {
            if let Some(branch) = &slot.branch {
                if !branch.desc.kind.is_main() {
                    order.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
                    order.push((branch.desc.depth, branch.desc.id));
                }
            }
        }
        order.sort_unstable();
        let mut doomed = BTreeSet::new();
        for (_, id) in &order {
            let branch = self.branch(*id)?;
            let orphaned = branch
                .desc
                .kind
                .parent_id()
                .is_some_and(|parent| doomed.contains(&parent));
            if orphaned || branch.desc.lease_expires_at <= now {
                doomed.insert(*id);
            }
        }
        for id in &doomed {
            if let BranchStorage::Spilled(at) = self.branch(*id)?.storage {
                match sink.as_deref() {
                    None => {
                        return Err(refuse(
                            "expiring spilled branches require their spill sink for reclamation"
                                .into(),
                        ));
                    }
                    Some(s) => {
                        if s.sink_id().is_some_and(|sid| sid != at.sink_id) {
                            return Err(corrupt(
                                "cannot reclaim spill reference belonging to a different sink",
                            ));
                        }
                    }
                }
            }
        }
        self.free
            .try_reserve(doomed.len())
            .map_err(|_| LimboError::OutOfMemory)?;

        let mut report = ExpiryReport::default();
        for (_, id) in order.iter().rev() {
            if !doomed.contains(id) {
                continue;
            }
            let spill = match self.branch(*id)?.storage {
                BranchStorage::Active(_) => None,
                BranchStorage::Spilled(at) => Some(at),
            };
            if let Some(at) = spill {
                let s = sink
                    .as_deref_mut()
                    .ok_or_else(|| refuse("expiring spilled branch missing spill sink".into()))?;
                s.reclaim(at)?;
                report.spills_reclaimed = report
                    .spills_reclaimed
                    .checked_add(1)
                    .ok_or_else(overflow)?;
            }
            let (released, gc_released) = self.release_raw(*id)?;
            report.expired = report.expired.checked_add(1).ok_or_else(overflow)?;
            report.bytes_released = report
                .bytes_released
                .checked_add(released.charged)
                .and_then(|n| n.checked_add(gc_released))
                .ok_or_else(overflow)?;
        }
        if let Some(s) = sink {
            if !self.evicted_spills.is_empty() {
                let extra = self.reclaim_evicted_spills(s)?;
                report.spills_reclaimed = report
                    .spills_reclaimed
                    .checked_add(extra)
                    .ok_or_else(overflow)?;
            }
        }
        Ok(report)
    }

    /// Moves `id`'s active overlay and its parent's fork-time baseline snapshot into `sink`,
    /// unpins `id` from its parent's hot-RAM history immediately (Risk #4 (c)), and returns total
    /// speculative RAM bytes freed (overlay plus any newly unpinned parent history).
    pub fn spill(
        &mut self,
        id: BranchId,
        journal: &mut BranchJournal,
        sink: &mut dyn BranchSpillSink,
    ) -> Result<u64> {
        let (parent_id, fork_ts) = {
            let branch = self.branch(id)?;
            let BranchKind::Child(parent_id) = branch.desc.kind else {
                return Err(refuse("main cannot be spilled".into()));
            };
            let _ = branch.active_overlay()?;
            branch.ensure_leaf()?;
            (parent_id, branch.desc.fork_ts)
        };
        let mut payload = Vec::new();
        {
            let overlay = self.branch(id)?.active_overlay()?;
            for (tree, key, cell) in overlay.writes.iter() {
                let ops = [role(ROLE_WRITE, 0), op_of(tree, key, cell.value.as_deref())];
                journal.encode_into(id, cell.written_ts, &ops, &mut payload)?;
            }
            for (tree, key, ()) in overlay.reads.iter() {
                let ops = [role(ROLE_READ, 0), EnvelopeOp::Remove { tree, key }];
                journal.encode_into(id, 0, &ops, &mut payload)?;
            }
            for range in &overlay.read_ranges {
                let mut flags = 0u64;
                if range.start_inclusive {
                    flags |= RANGE_FLAG_START_INCLUSIVE;
                }
                if range.end_inclusive {
                    flags |= RANGE_FLAG_END_INCLUSIVE;
                }
                let bound_op = match range.end.as_deref() {
                    Some(end) => {
                        flags |= RANGE_FLAG_HAS_END;
                        EnvelopeOp::Put {
                            tree: range.tree,
                            key: &range.start,
                            value: end,
                        }
                    }
                    None => EnvelopeOp::Remove {
                        tree: range.tree,
                        key: &range.start,
                    },
                };
                let ops = [role(ROLE_READ_RANGE, flags), bound_op];
                journal.encode_into(id, 0, &ops, &mut payload)?;
            }
        }
        {
            let parent = self.branch(parent_id)?;
            let parent_overlay = parent.active_overlay()?;
            let parent_is_main = parent.desc.kind.is_main();
            let min_any_fork = parent.min_any_child_fork_ts(None);
            for (tree, key, _) in parent_overlay.writes.iter() {
                let Some(cell) = parent_overlay.lookup_cell_at(tree, key, fork_ts)? else {
                    continue;
                };
                if parent_is_main && cell.value.is_none() {
                    let has_older_hist = parent_overlay
                        .history
                        .get(tree, key)
                        .and_then(|vs| vs.first())
                        .is_some_and(|v| v.written_ts < cell.written_ts);
                    let has_older_sibling = min_any_fork.is_some_and(|m| m < cell.written_ts);
                    if !has_older_hist && !has_older_sibling {
                        continue;
                    }
                }
                let ops = [role(ROLE_BASE, 0), op_of(tree, key, cell.value.as_deref())];
                journal.encode_into(id, cell.written_ts, &ops, &mut payload)?;
            }
        }
        let at = sink.append(&payload)?;
        let (overlay_released, next_charged, next_held) = {
            let branch = self.branch(id)?;
            let released = branch.active_overlay()?.bytes;
            let next_charged = branch
                .charged
                .checked_sub(released)
                .ok_or_else(|| corrupt("overlay bytes exceed the branch charge"))?;
            let next_held = self
                .speculative_budget
                .held
                .checked_sub(released)
                .ok_or_else(|| corrupt("overlay bytes exceed speculative budget held"))?;
            (released, next_charged, next_held)
        };
        self.branch_mut(id)?.transition_to_spilled(at, next_charged);
        self.speculative_budget.held = next_held;

        let removed_active = self.branch_mut(parent_id)?.mark_child_spilled(fork_ts)?;
        let gc_released = if removed_active {
            self.gc_branch(parent_id, Some(fork_ts))?
        } else {
            0
        };
        overlay_released
            .checked_add(gc_released)
            .ok_or_else(overflow)
    }

    /// Reads and validates `id`'s spilled overlay and parent baseline back from `sink`, enforcing
    /// `id`'s `cap`, `speculative_budget`, frame `txn_id`, role/op validity, and key uniqueness.
    /// On success, restores any parent history versions overwritten while `id` was spilled and
    /// reclaims `at` in `sink`. On any refusal or corruption, leaves branch, parent, budgets, and
    /// sink unchanged.
    pub fn reload(&mut self, id: BranchId, sink: &mut dyn BranchSpillSink) -> Result<()> {
        let (at, fork_ts, expected_txn_id, parent_id) = {
            let branch = self.branch(id)?;
            let at = branch.spilled_ref()?;
            let BranchKind::Child(parent_id) = branch.desc.kind else {
                return Err(corrupt("main cannot be spilled"));
            };
            (at, branch.desc.fork_ts, id.as_u64(), parent_id)
        };

        let (overlay, base_entries) = {
            let bytes = sink.read(at)?;
            let recovered = recover_frames(bytes)?;
            if recovered.valid_len != bytes.len() {
                return Err(corrupt("spilled branch payload is torn"));
            }
            let mut overlay = BranchOverlay::default();
            let mut base_seen = KeyMap::<()>::default();
            let mut base_entries = Vec::new();
            for frame in &recovered.frames {
                if frame.txn_id() != expected_txn_id {
                    return Err(corrupt("spill frame txn_id does not match branch"));
                }
                let mut ops = frame.ops();
                let (field, header_value) = match ops.next() {
                    Some(Ok(EnvelopeOp::Header { field, value })) => (field, value),
                    _ => return Err(corrupt("spill frame lacks its role header")),
                };
                let entry_op = ops
                    .next()
                    .ok_or_else(|| corrupt("spill frame lacks its entry"))??;
                if ops.next().is_some() {
                    return Err(corrupt("spill frame holds more than one entry"));
                }
                let added = match field {
                    ROLE_WRITE => {
                        if header_value != 0 {
                            return Err(corrupt("write spill frame has nonzero role value"));
                        }
                        let written_ts = frame.snap_ts();
                        if written_ts == 0 || written_ts <= fork_ts || written_ts > self.clock {
                            return Err(corrupt("write spill frame has invalid written_ts"));
                        }
                        let (tree, key, value) = write_of(entry_op)?;
                        if overlay.writes.contains(tree, key) {
                            return Err(corrupt("duplicate write key in spill payload"));
                        }
                        overlay.writes.insert(
                            tree,
                            key,
                            WriteCell {
                                value: value.map(Box::from),
                                written_ts,
                            },
                        );
                        entry_bytes::<WriteCell>(key.len(), value_len(value))?
                    }
                    ROLE_READ => {
                        if header_value != 0 {
                            return Err(corrupt("read spill frame has nonzero role value"));
                        }
                        if frame.snap_ts() != 0 {
                            return Err(corrupt("read spill frame has nonzero snap_ts"));
                        }
                        let EnvelopeOp::Remove { tree, key } = entry_op else {
                            return Err(corrupt("read spill frame must encode a Remove op"));
                        };
                        if overlay.reads.contains(tree, key) {
                            return Err(corrupt("duplicate read key in spill payload"));
                        }
                        overlay.reads.insert(tree, key, ());
                        entry_bytes::<()>(key.len(), 0)?
                    }
                    ROLE_READ_RANGE => {
                        if frame.snap_ts() != 0 {
                            return Err(corrupt("read-range spill frame has nonzero snap_ts"));
                        }
                        if header_value & !RANGE_FLAGS_MASK != 0 {
                            return Err(corrupt("read-range spill frame has unknown flag bits"));
                        }
                        let start_inclusive = header_value & RANGE_FLAG_START_INCLUSIVE != 0;
                        let end_inclusive = header_value & RANGE_FLAG_END_INCLUSIVE != 0;
                        let has_end = header_value & RANGE_FLAG_HAS_END != 0;
                        if !has_end && end_inclusive {
                            return Err(corrupt(
                                "unbounded read-range spill frame cannot set end_inclusive",
                            ));
                        }
                        let (tree, start, end) = match (has_end, entry_op) {
                            (true, EnvelopeOp::Put { tree, key, value }) => {
                                (tree, key, Some(value))
                            }
                            (false, EnvelopeOp::Remove { tree, key }) => (tree, key, None),
                            _ => {
                                return Err(corrupt(
                                    "read-range spill op kind disagrees with HAS_END flag",
                                ));
                            }
                        };
                        let range =
                            BranchReadRange::new(tree, start, end, start_inclusive, end_inclusive)
                                .map_err(|_| corrupt("inverted read range in spill payload"))?;
                        if range.is_empty() {
                            return Err(corrupt("empty read range in spill payload"));
                        }
                        if overlay.read_ranges.contains(&range) {
                            return Err(corrupt("duplicate read range in spill payload"));
                        }
                        let added = read_range_bytes(&range)?;
                        overlay.read_ranges.insert(range);
                        added
                    }
                    ROLE_BASE => {
                        if header_value != 0 {
                            return Err(corrupt("base spill frame has nonzero role value"));
                        }
                        let base_ts = frame.snap_ts();
                        if base_ts == 0 || base_ts > fork_ts {
                            return Err(corrupt("base spill frame has invalid written_ts"));
                        }
                        let (tree, key, value) = write_of(entry_op)?;
                        if base_seen.contains(tree, key) {
                            return Err(corrupt("duplicate base key in spill payload"));
                        }
                        base_seen.insert(tree, key, ());
                        base_entries
                            .try_reserve(1)
                            .map_err(|_| LimboError::OutOfMemory)?;
                        base_entries.push((tree, Box::from(key), base_ts, value.map(Box::from)));
                        0
                    }
                    _ => return Err(corrupt("spill frame has an unknown role")),
                };
                overlay.bytes = overlay.bytes.checked_add(added).ok_or_else(overflow)?;
            }
            (overlay, base_entries)
        };

        enum RestoreAction {
            RewatchExisting {
                tree: u64,
                key: Box<[u8]>,
                base_ts: u64,
            },
            InsertIntoExisting {
                tree: u64,
                key: Box<[u8]>,
                base_ts: u64,
                base_val: Option<Box<[u8]>>,
            },
            CreateHistory {
                tree: u64,
                key: Box<[u8]>,
                base_ts: u64,
                base_val: Option<Box<[u8]>>,
                fresh_vec: Vec<WriteCell>,
            },
        }

        let mut restore_actions = Vec::new();
        let mut restore_pinned_bytes = 0u64;
        {
            let parent = self.branch(parent_id)?;
            let parent_overlay = parent.active_overlay()?;
            let parent_is_main = parent.desc.kind.is_main();
            let remaining_min_spilled = parent.min_spilled_child_fork_ts(Some(fork_ts));
            for (tree, key, base_ts, base_val) in base_entries {
                let Some(head) = parent_overlay.writes.get(tree, &key) else {
                    if parent_is_main && base_val.is_none() {
                        continue;
                    }
                    return Err(corrupt("spilled base key missing from parent writes"));
                };
                if head.written_ts <= fork_ts {
                    if head.written_ts != base_ts || head.value != base_val {
                        return Err(corrupt("spilled base entry disagrees with parent head"));
                    }
                    continue;
                }
                let keep_bottom_none = remaining_min_spilled.is_some_and(|m| m < base_ts);
                match parent_overlay.history.get(tree, &key) {
                    Some(versions) => match versions
                        .binary_search_by_key(&base_ts, |v| v.written_ts)
                    {
                        Ok(idx) => {
                            if !versions.get(idx).is_some_and(|v| v.value == base_val) {
                                return Err(corrupt(
                                    "spilled base entry disagrees with parent history",
                                ));
                            }
                            restore_actions
                                .try_reserve(1)
                                .map_err(|_| LimboError::OutOfMemory)?;
                            restore_actions.push(RestoreAction::RewatchExisting {
                                tree,
                                key,
                                base_ts,
                            });
                        }
                        Err(idx) => {
                            if parent_is_main && base_val.is_none() && idx == 0 && !keep_bottom_none
                            {
                                continue;
                            }
                            restore_pinned_bytes = restore_pinned_bytes
                                .checked_add(history_version_bytes(
                                    key.len(),
                                    value_len(base_val.as_deref()),
                                )?)
                                .ok_or_else(overflow)?;
                            restore_actions
                                .try_reserve(1)
                                .map_err(|_| LimboError::OutOfMemory)?;
                            restore_actions.push(RestoreAction::InsertIntoExisting {
                                tree,
                                key,
                                base_ts,
                                base_val,
                            });
                        }
                    },
                    None => {
                        if parent_is_main && base_val.is_none() && !keep_bottom_none {
                            continue;
                        }
                        let key_bytes = history_key_bytes(key.len())?;
                        let ver_bytes =
                            history_version_bytes(key.len(), value_len(base_val.as_deref()))?;
                        restore_pinned_bytes = restore_pinned_bytes
                            .checked_add(key_bytes)
                            .and_then(|n| n.checked_add(ver_bytes))
                            .ok_or_else(overflow)?;
                        let mut fresh_vec = Vec::new();
                        fresh_vec
                            .try_reserve_exact(1)
                            .map_err(|_| LimboError::OutOfMemory)?;
                        restore_actions
                            .try_reserve(1)
                            .map_err(|_| LimboError::OutOfMemory)?;
                        restore_actions.push(RestoreAction::CreateHistory {
                            tree,
                            key,
                            base_ts,
                            base_val,
                            fresh_vec,
                        });
                    }
                }
            }
        }

        let charged = self.branch(id)?.admit(0, overlay.bytes)?;
        let total_spec_add = overlay
            .bytes
            .checked_add(restore_pinned_bytes)
            .ok_or_else(overflow)?;
        let held = self
            .speculative_budget
            .admit("branch_reload", 0, total_spec_add)?;

        // Pre-reserve existing parent history Vec growth before reclaiming from sink.
        {
            let parent_overlay = self.branch_mut(parent_id)?.active_overlay_mut()?;
            for action in &restore_actions {
                if let RestoreAction::InsertIntoExisting { tree, key, .. } = action {
                    if let Some(versions) = parent_overlay.history.get_mut(*tree, key) {
                        versions
                            .try_reserve(1)
                            .map_err(|_| LimboError::OutOfMemory)?;
                    }
                }
            }
        }

        sink.reclaim(at)?;

        {
            let parent = self.branch_mut(parent_id)?;
            for action in restore_actions {
                match action {
                    RestoreAction::RewatchExisting { tree, key, base_ts } => {
                        let next_ts = {
                            let po = parent.active_overlay()?;
                            let head_ts = po
                                .writes
                                .get(tree, &key)
                                .ok_or_else(|| corrupt("parent key vanished during reload"))?
                                .written_ts;
                            let versions = po
                                .history
                                .get(tree, &key)
                                .ok_or_else(|| corrupt("parent history vanished during reload"))?;
                            let Ok(idx) = versions.binary_search_by_key(&base_ts, |v| v.written_ts)
                            else {
                                return Err(corrupt("history version vanished during reload"));
                            };
                            idx.checked_add(1)
                                .and_then(|n| versions.get(n))
                                .map_or(head_ts, |v| v.written_ts)
                        };
                        if let Some(old_watch) = parent.first_active_fork_in(base_ts, next_ts, None)
                        {
                            if fork_ts < old_watch {
                                parent.watch_remove(old_watch, next_ts, tree, &key, base_ts);
                                parent.watch_insert(fork_ts, next_ts, tree, key, base_ts);
                            }
                        }
                    }
                    RestoreAction::InsertIntoExisting {
                        tree,
                        key,
                        base_ts,
                        base_val,
                    } => {
                        let (idx, next_ts, prev_ts) = {
                            let po = parent.active_overlay()?;
                            let head_ts = po
                                .writes
                                .get(tree, &key)
                                .ok_or_else(|| corrupt("parent key vanished during reload"))?
                                .written_ts;
                            let versions = po
                                .history
                                .get(tree, &key)
                                .ok_or_else(|| corrupt("parent history vanished during reload"))?;
                            let Err(idx) =
                                versions.binary_search_by_key(&base_ts, |v| v.written_ts)
                            else {
                                return Err(corrupt(
                                    "unexpected duplicate history version during reload",
                                ));
                            };
                            let next_ts = versions.get(idx).map_or(head_ts, |v| v.written_ts);
                            let prev_ts = idx
                                .checked_sub(1)
                                .and_then(|p| versions.get(p))
                                .map(|p| p.written_ts);
                            (idx, next_ts, prev_ts)
                        };
                        if let Some(prev_v_ts) = prev_ts {
                            if let Some(pw) = parent.first_active_fork_in(prev_v_ts, next_ts, None)
                            {
                                parent.watch_remove(pw, next_ts, tree, &key, prev_v_ts);
                                parent.watch_insert(pw, base_ts, tree, key.clone(), prev_v_ts);
                            }
                        }
                        {
                            let po = parent.active_overlay_mut()?;
                            let versions = po
                                .history
                                .get_mut(tree, &key)
                                .ok_or_else(|| corrupt("parent history vanished during reload"))?;
                            versions.insert(
                                idx,
                                WriteCell {
                                    value: base_val,
                                    written_ts: base_ts,
                                },
                            );
                        }
                        let new_watch = match parent.first_active_fork_in(base_ts, next_ts, None) {
                            Some(w) => w.min(fork_ts),
                            None => fork_ts,
                        };
                        parent.watch_insert(new_watch, next_ts, tree, key, base_ts);
                    }
                    RestoreAction::CreateHistory {
                        tree,
                        key,
                        base_ts,
                        base_val,
                        mut fresh_vec,
                    } => {
                        let head_ts = parent
                            .active_overlay()?
                            .writes
                            .get(tree, &key)
                            .ok_or_else(|| corrupt("parent key vanished during reload"))?
                            .written_ts;
                        fresh_vec.push(WriteCell {
                            value: base_val,
                            written_ts: base_ts,
                        });
                        parent.active_overlay_mut()?.history.insert_boxed(
                            tree,
                            key.clone(),
                            fresh_vec,
                        );
                        let new_watch = match parent.first_active_fork_in(base_ts, head_ts, None) {
                            Some(w) => w.min(fork_ts),
                            None => fork_ts,
                        };
                        parent.watch_insert(new_watch, head_ts, tree, key, base_ts);
                    }
                }
            }
            if restore_pinned_bytes > 0 {
                let po = parent.active_overlay_mut()?;
                po.pinned_bytes = po
                    .pinned_bytes
                    .checked_add(restore_pinned_bytes)
                    .ok_or_else(overflow)?;
            }
            parent.mark_child_reloaded(fork_ts)?;
        }

        let branch = self.branch_mut(id)?;
        branch.transition_to_active(overlay, charged);
        self.speculative_budget.held = held;
        Ok(())
    }
}

fn role(field: u32, value: u64) -> EnvelopeOp<'static> {
    EnvelopeOp::Header { field, value }
}

fn op_of<'a>(tree: u64, key: &'a [u8], value: Option<&'a [u8]>) -> EnvelopeOp<'a> {
    match value {
        Some(value) => EnvelopeOp::Put { tree, key, value },
        None => EnvelopeOp::Remove { tree, key },
    }
}

type FrameWrite<'a> = (u64, &'a [u8], Option<&'a [u8]>);

fn write_of(op: EnvelopeOp<'_>) -> Result<FrameWrite<'_>> {
    match op {
        EnvelopeOp::Put { tree, key, value } => Ok((tree, key, Some(value))),
        EnvelopeOp::Remove { tree, key } => Ok((tree, key, None)),
        EnvelopeOp::Header { .. } | EnvelopeOp::EscrowAdd { .. } => {
            Err(corrupt("a branch frame holds an op that isn't a write"))
        }
    }
}

/// Where a spilled payload or journal frame sits in a [`BranchSpillSink`], tagged with its
/// owning sink's unique identifier so cross-sink mismatches fail closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpillRef {
    pub sink_id: u64,
    pub offset: u64,
    pub len: u64,
}

/// The graveyard a cold branch spills to and a journal appends to.
pub trait BranchSpillSink {
    /// Stores `bytes` whole, or refuses having stored none of them.
    fn append(&mut self, bytes: &[u8]) -> Result<SpillRef>;
    /// The bytes stored at `at`.
    fn read(&self, at: SpillRef) -> Result<&[u8]>;
    /// Reclaims the space stored at `at` once the spilled branch is reloaded, dropped, or expired.
    fn reclaim(&mut self, at: SpillRef) -> Result<()>;
    /// Optional unique identifier of this sink instance for cross-sink ownership validation.
    fn sink_id(&self) -> Option<u64> {
        None
    }
}

/// A [`BranchSpillSink`] in memory, bounded by `limit_bytes`: the simulator beside a disk sink.
pub struct MemorySpillSink {
    sink_id: u64,
    entries: BTreeMap<u64, Box<[u8]>>,
    next_offset: u64,
    used: u64,
    limit: u64,
}

impl MemorySpillSink {
    #[must_use]
    pub fn new(limit_bytes: u64) -> Self {
        let sink_id = NEXT_SINK_ID.fetch_add(1, Ordering::Relaxed);
        Self {
            sink_id,
            entries: BTreeMap::new(),
            next_offset: 0,
            used: 0,
            limit: limit_bytes,
        }
    }

    #[must_use]
    pub const fn sink_id(&self) -> u64 {
        self.sink_id
    }

    #[must_use]
    pub const fn used_bytes(&self) -> u64 {
        self.used
    }

    #[must_use]
    pub const fn limit_bytes(&self) -> u64 {
        self.limit
    }

    #[must_use]
    pub fn live_entries(&self) -> usize {
        self.entries.len()
    }

    /// Concatenates all currently stored entries in append order.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        let total = usize::try_from(self.used).map_err(|_| overflow())?;
        let mut out = Vec::new();
        out.try_reserve_exact(total)
            .map_err(|_| LimboError::OutOfMemory)?;
        for slice in self.entries.values() {
            out.extend_from_slice(slice);
        }
        Ok(out)
    }
}

impl BranchSpillSink for MemorySpillSink {
    fn sink_id(&self) -> Option<u64> {
        Some(self.sink_id)
    }

    fn append(&mut self, bytes: &[u8]) -> Result<SpillRef> {
        let len = u64::try_from(bytes.len()).map_err(|_| overflow())?;
        let next_used = self.used.checked_add(len).ok_or_else(overflow)?;
        if next_used > self.limit {
            return Err(budget_full("branch_spill_sink", len, self.used, self.limit));
        }
        let offset = self.next_offset;
        let advance = len.max(1);
        let next_offset = offset.checked_add(advance).ok_or_else(overflow)?;
        let mut copy = Vec::new();
        copy.try_reserve_exact(bytes.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        copy.extend_from_slice(bytes);
        self.entries.insert(offset, copy.into_boxed_slice());
        self.used = next_used;
        self.next_offset = next_offset;
        Ok(SpillRef {
            sink_id: self.sink_id,
            offset,
            len,
        })
    }

    fn read(&self, at: SpillRef) -> Result<&[u8]> {
        if at.sink_id != self.sink_id {
            return Err(corrupt("spill reference belongs to a different sink"));
        }
        let slice = self
            .entries
            .get(&at.offset)
            .ok_or_else(|| corrupt("spill reference outside or reclaimed from the sink"))?;
        let actual = u64::try_from(slice.len()).map_err(|_| overflow())?;
        if actual != at.len {
            return Err(corrupt(
                "spill reference length disagrees with stored entry",
            ));
        }
        Ok(slice)
    }

    fn reclaim(&mut self, at: SpillRef) -> Result<()> {
        if at.sink_id != self.sink_id {
            return Err(corrupt(
                "cannot reclaim spill reference belonging to a different sink",
            ));
        }
        let stored_len = self
            .entries
            .get(&at.offset)
            .ok_or_else(|| corrupt("cannot reclaim unknown or already-reclaimed spill ref"))?
            .len();
        let actual = u64::try_from(stored_len).map_err(|_| overflow())?;
        if actual != at.len {
            return Err(corrupt("reclaim spill reference length mismatch"));
        }
        let next_used = self
            .used
            .checked_sub(at.len)
            .ok_or_else(|| corrupt("spill sink used bytes underflow on reclaim"))?;
        self.entries.remove(&at.offset);
        self.used = next_used;
        Ok(())
    }
}

/// Encodes branch frames once through an [`EnvelopeSlabPool`], recycling its slab after each.
pub struct BranchJournal {
    pool: EnvelopeSlabPool,
}

impl BranchJournal {
    /// The largest frame it writes is `pool`'s slab.
    #[must_use]
    pub const fn new(pool: EnvelopeSlabPool) -> Self {
        Self { pool }
    }

    /// Appends one checksummed frame of `ops`, stamped `branch` and `ts`, to `sink`.
    pub fn append(
        &mut self,
        branch: BranchId,
        ts: u64,
        ops: &[EnvelopeOp<'_>],
        sink: &mut dyn BranchSpillSink,
    ) -> Result<SpillRef> {
        let mut frame = Vec::new();
        self.encode_into(branch, ts, ops, &mut frame)?;
        sink.append(&frame)
    }

    fn encode_into(
        &mut self,
        branch: BranchId,
        ts: u64,
        ops: &[EnvelopeOp<'_>],
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let envelope = self.pool.encode(branch.as_u64(), ts, ops)?;
        let copied = match self.pool.bytes(envelope.slice_ref) {
            Some(bytes) => out
                .try_reserve(bytes.len())
                .map(|()| out.extend_from_slice(bytes))
                .map_err(|_| LimboError::OutOfMemory),
            None => Err(corrupt("an encoded frame left its slab")),
        };
        self.pool.mark_commit_ts(envelope, ts)?;
        self.pool.reclaim_through(u64::MAX);
        copied
    }
}

/// The frames of a log up to its first torn or corrupt one.
pub struct RecoveredFrames<'a> {
    pub frames: Vec<EnvelopeSlice<'a>>,
    /// Bytes of `frames`; a log longer than this ends in a torn tail to truncate.
    pub valid_len: usize,
}

/// Decodes `bytes` frame by frame, stopping cleanly at `valid_len` on the first torn,
/// length-overflowing, or checksum-failing frame.
pub fn recover_frames(bytes: &[u8]) -> Result<RecoveredFrames<'_>> {
    let mut frames = Vec::new();
    let mut at = 0usize;
    while let Some(rest) = bytes.get(at..).filter(|rest| !rest.is_empty()) {
        let Some(payload_len_raw) = peek_envelope_payload_len(rest) else {
            break;
        };
        let Ok(payload_len) = usize::try_from(payload_len_raw) else {
            break;
        };
        let Some(total) = ENVELOPE_HEADER_BYTES.checked_add(payload_len) else {
            break;
        };
        let Some(frame) = rest.get(..total) else {
            break;
        };
        let Ok(slice) = EnvelopeSlice::decode(frame) else {
            break;
        };
        frames.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
        frames.push(slice);
        at = at.checked_add(total).ok_or_else(overflow)?;
    }
    Ok(RecoveredFrames {
        frames,
        valid_len: at,
    })
}

/// XXH3-128 digest of a prolly chunk or entry.
pub type ProllyDigest = u128;

/// One `(key, value)` entry of a [`ProllyTree`].
pub type ProllyEntry = (Box<[u8]>, Box<[u8]>);

/// How a [`ProllyTree`] cuts chunks: after any child whose digest's low bits under `mask` are
/// all zero (pure content-defined chunking with zero phase-shift cascade).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProllyConfig {
    mask: u128,
}

impl ProllyConfig {
    /// Chunks average `expected_fanout` children: a power of two of at least two.
    pub fn new(expected_fanout: u64) -> Result<Self> {
        if expected_fanout < 2 || !expected_fanout.is_power_of_two() {
            return Err(refuse(format!(
                "prolly fanout {expected_fanout} is not a power of two of at least 2"
            )));
        }
        let mask = expected_fanout.checked_sub(1).ok_or_else(overflow)?;
        Ok(Self {
            mask: u128::from(mask),
        })
    }
}

#[derive(Clone, Copy, Debug)]
struct ProllyNode {
    digest: ProllyDigest,
    start: usize,
    end: usize,
}

/// History-independent Merkle tree over sorted `(key, value)` entries using pure content-defined
/// chunk boundaries.
pub struct ProllyTree {
    entries: Vec<ProllyEntry>,
    levels: Vec<Vec<ProllyNode>>,
    root: ProllyDigest,
}

impl ProllyTree {
    /// Builds the tree of `entries`, refusing a key given twice.
    pub fn build(mut entries: Vec<ProllyEntry>, config: ProllyConfig) -> Result<Self> {
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for pair in entries.windows(2) {
            if let [a, b] = pair {
                if a.0 == b.0 {
                    return Err(refuse("prolly entries repeat a key".into()));
                }
            }
        }
        let mut digests = Vec::new();
        digests
            .try_reserve_exact(entries.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        for (key, value) in &entries {
            digests.push(entry_digest(key, value)?);
        }
        let mut levels = Vec::new();
        let mut current = Some(chunk_level(&digests, 0, config)?);
        let mut root = None;
        for level_idx in 0..usize::BITS {
            let Some(level) = current.take() else {
                break;
            };
            let mut next = Vec::new();
            next.try_reserve_exact(level.len())
                .map_err(|_| LimboError::OutOfMemory)?;
            for node in &level {
                next.push(node.digest);
            }
            let done = level.len() <= 1;
            levels.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
            levels.push(level);
            if done {
                root = next.first().copied();
                break;
            }
            let next_level_idx = level_idx.checked_add(1).ok_or_else(overflow)?;
            current = Some(chunk_level(&next, next_level_idx, config)?);
        }
        let root = match root {
            Some(root) => root,
            None => {
                let remaining = current
                    .ok_or_else(|| corrupt("prolly levels exhausted without root or remainder"))?;
                let mut hasher = XxHash3_128::new();
                hasher.write(&usize::BITS.to_le_bytes());
                for node in &remaining {
                    hasher.write(&node.digest.to_le_bytes());
                }
                let final_digest = hasher.finish_128();
                let mut top = Vec::new();
                top.try_reserve_exact(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                top.push(ProllyNode {
                    digest: final_digest,
                    start: 0,
                    end: remaining.len(),
                });
                levels.try_reserve(2).map_err(|_| LimboError::OutOfMemory)?;
                levels.push(remaining);
                levels.push(top);
                final_digest
            }
        };
        Ok(Self {
            entries,
            levels,
            root,
        })
    }

    /// Builds a [`ProllyTree`] directly from `id`'s live snapshot of `tree`.
    pub fn from_branch(
        registry: &BranchRegistry,
        id: BranchId,
        tree: u64,
        config: ProllyConfig,
    ) -> Result<Self> {
        let iter = registry.iter_tree(id, tree)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(iter.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        for (k, v) in iter {
            entries.push((Box::from(k), Box::from(v)));
        }
        Self::build(entries, config)
    }

    #[must_use]
    pub const fn root(&self) -> ProllyDigest {
        self.root
    }

    /// Levels from the leaf chunks up to the root, both included.
    #[must_use]
    pub fn height(&self) -> usize {
        self.levels.len()
    }

    /// Chunks across every level.
    #[must_use]
    pub fn chunk_count(&self) -> usize {
        self.levels
            .iter()
            .map(Vec::len)
            .fold(0usize, usize::saturating_add)
    }

    fn node(&self, level: usize, index: usize) -> Result<ProllyNode> {
        self.levels
            .get(level)
            .and_then(|nodes| nodes.get(index))
            .copied()
            .ok_or_else(|| corrupt("prolly node outside its level"))
    }

    fn top(&self) -> Result<usize> {
        self.levels
            .len()
            .checked_sub(1)
            .ok_or_else(|| corrupt("prolly tree has no levels"))
    }
}

fn entry_digest(key: &[u8], value: &[u8]) -> Result<ProllyDigest> {
    let mut hasher = XxHash3_128::new();
    let key_len = u64::try_from(key.len()).map_err(|_| overflow())?;
    hasher.write(&key_len.to_le_bytes());
    hasher.write(key);
    hasher.write(value);
    Ok(hasher.finish_128())
}

fn chunk_level(
    children: &[ProllyDigest],
    level_idx: u32,
    config: ProllyConfig,
) -> Result<Vec<ProllyNode>> {
    let mut nodes = Vec::new();
    if children.is_empty() {
        nodes
            .try_reserve_exact(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        nodes.push(ProllyNode {
            digest: XxHash3_128::oneshot(&[]),
            start: 0,
            end: 0,
        });
        return Ok(nodes);
    }
    let level_tag = level_idx.to_le_bytes();
    let mut start = 0usize;
    let mut hasher = XxHash3_128::new();
    hasher.write(&level_tag);
    for (index, digest) in children.iter().enumerate() {
        hasher.write(&digest.to_le_bytes());
        let end = index.checked_add(1).ok_or_else(overflow)?;
        let cut = digest & config.mask == 0;
        if cut || end == children.len() {
            nodes.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
            nodes.push(ProllyNode {
                digest: hasher.finish_128(),
                start,
                end,
            });
            hasher = XxHash3_128::new();
            hasher.write(&level_tag);
            start = end;
        }
    }
    Ok(nodes)
}

/// The keys two prolly trees disagree on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProllyDiff {
    pub keys: Vec<Box<[u8]>>,
    /// Chunks the walk opened; chunks with matching digests on both sides are skipped unopened.
    pub visited_chunks: usize,
}

/// Walks both trees level by level from their roots, dropping every chunk whose digest the other
/// side's frontier also holds, and compares entries only under the chunks left at the leaves.
pub fn prolly_diff(a: &ProllyTree, b: &ProllyTree) -> Result<ProllyDiff> {
    if a.root == b.root {
        return Ok(ProllyDiff {
            keys: Vec::new(),
            visited_chunks: 0,
        });
    }
    let mut level_a = a.top()?;
    let mut level_b = b.top()?;
    let mut frontier_a = Vec::new();
    frontier_a
        .try_reserve_exact(1)
        .map_err(|_| LimboError::OutOfMemory)?;
    frontier_a.push(0usize);
    let mut frontier_b = Vec::new();
    frontier_b
        .try_reserve_exact(1)
        .map_err(|_| LimboError::OutOfMemory)?;
    frontier_b.push(0usize);
    let mut visited = 0usize;
    loop {
        if level_a == level_b {
            prune_shared(a, level_a, &mut frontier_a, b, &mut frontier_b)?;
            if level_a == 0 {
                break;
            }
        }
        let expand_a = level_a >= level_b;
        let expand_b = level_b >= level_a;
        if expand_a {
            visited = visited.checked_add(frontier_a.len()).ok_or_else(overflow)?;
            frontier_a = expand(a, level_a, &frontier_a)?;
            level_a = level_a.checked_sub(1).ok_or_else(overflow)?;
        }
        if expand_b {
            visited = visited.checked_add(frontier_b.len()).ok_or_else(overflow)?;
            frontier_b = expand(b, level_b, &frontier_b)?;
            level_b = level_b.checked_sub(1).ok_or_else(overflow)?;
        }
    }
    visited = visited
        .checked_add(frontier_a.len())
        .and_then(|n| n.checked_add(frontier_b.len()))
        .ok_or_else(overflow)?;
    let left = leaf_entries(a, &frontier_a)?;
    let right = leaf_entries(b, &frontier_b)?;
    let mut keys = Vec::new();
    let mut left = left.into_iter().peekable();
    let mut right = right.into_iter().peekable();
    loop {
        let differs = match (left.peek(), right.peek()) {
            (None, None) => break,
            (Some((key, _)), None) => {
                let key = *key;
                left.next();
                Some(key)
            }
            (None, Some((key, _))) => {
                let key = *key;
                right.next();
                Some(key)
            }
            (Some((lk, lv)), Some((rk, rv))) => match lk.cmp(rk) {
                std::cmp::Ordering::Less => {
                    let key = *lk;
                    left.next();
                    Some(key)
                }
                std::cmp::Ordering::Greater => {
                    let key = *rk;
                    right.next();
                    Some(key)
                }
                std::cmp::Ordering::Equal => {
                    let key = *lk;
                    let same = lv == rv;
                    left.next();
                    right.next();
                    if same {
                        None
                    } else {
                        Some(key)
                    }
                }
            },
        };
        if let Some(key) = differs {
            keys.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
            keys.push(Box::from(key));
        }
    }
    Ok(ProllyDiff {
        keys,
        visited_chunks: visited,
    })
}

fn prune_shared(
    a: &ProllyTree,
    level: usize,
    frontier_a: &mut Vec<usize>,
    b: &ProllyTree,
    frontier_b: &mut Vec<usize>,
) -> Result<()> {
    let mut in_a = BTreeSet::new();
    for index in frontier_a.iter() {
        in_a.insert(a.node(level, *index)?.digest);
    }
    let mut in_b = BTreeSet::new();
    for index in frontier_b.iter() {
        in_b.insert(b.node(level, *index)?.digest);
    }
    let mut kept_a = Vec::new();
    kept_a
        .try_reserve(frontier_a.len())
        .map_err(|_| LimboError::OutOfMemory)?;
    for index in frontier_a.iter() {
        if !in_b.contains(&a.node(level, *index)?.digest) {
            kept_a.push(*index);
        }
    }
    let mut kept_b = Vec::new();
    kept_b
        .try_reserve(frontier_b.len())
        .map_err(|_| LimboError::OutOfMemory)?;
    for index in frontier_b.iter() {
        if !in_a.contains(&b.node(level, *index)?.digest) {
            kept_b.push(*index);
        }
    }
    *frontier_a = kept_a;
    *frontier_b = kept_b;
    Ok(())
}

fn expand(tree: &ProllyTree, level: usize, frontier: &[usize]) -> Result<Vec<usize>> {
    let mut children = Vec::new();
    for index in frontier {
        let node = tree.node(level, *index)?;
        children
            .try_reserve(node.end.saturating_sub(node.start))
            .map_err(|_| LimboError::OutOfMemory)?;
        children.extend(node.start..node.end);
    }
    Ok(children)
}

fn leaf_entries<'t>(tree: &'t ProllyTree, frontier: &[usize]) -> Result<Vec<(&'t [u8], &'t [u8])>> {
    let mut out = Vec::new();
    for index in frontier {
        let node = tree.node(0, *index)?;
        let entries = tree
            .entries
            .get(node.start..node.end)
            .ok_or_else(|| corrupt("prolly leaf outside its entries"))?;
        out.try_reserve(entries.len())
            .map_err(|_| LimboError::OutOfMemory)?;
        out.extend(entries.iter().map(|(k, v)| (&**k, &**v)));
    }
    Ok(out)
}
