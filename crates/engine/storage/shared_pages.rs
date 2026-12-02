//! Amphora: the pages a database's connections share (Amphora's `docs/design/store.md`, decision 20).
//!
//! Each connection keeps a page cache of its own; a page it misses there is looked up here before
//! it is read from the file. What is kept is a page's image as committed, under the version it is
//! (a frame of the log, in the log's generation, or the database file's), so whichever connection
//! read it in first, every connection whose snapshot sees that version reads the same bytes: no
//! read, no checksum. A lookup on the default plain page path takes a count on the image itself
//! ([`SharedPages::take_count`], decision 42), once, as the page enters a connection's cache, its
//! later pins that connection's own; one on today's path (`AMPHORA_PAGE_PATH=today`) copies the
//! image out under its shard's read lock ([`SharedPages::copy_into`]), so readers of the same pages
//! proceed together and none holds a count on a buffer every other reads (decision 29).
//! The images never change: a frame's is committed (a writer shares
//! only frames committed before its transaction began, so no frame of a write in progress is ever
//! here; decision 27), and a file version is dropped before the database file's page is written
//! or the file cut. A connection that writes a shared buffer copies it first (`Pager::add_dirty`).
//!
//! Bounded twice, kept by CLOCK in shards by page number, each shard a slice of each bound: by
//! images, at most the pages it was made for, and by bytes (Amphora's MB.1), at most those pages at
//! [`PAGE_UNIT`] bytes each, or less where the pool follows a limit that has fallen
//! ([`SharedPages::following`]). An image counts its own bytes, so a database of 64 KiB pages
//! keeps a sixteenth of the images one of 4 KiB pages does, and pages charged to the budget
//! ([`SharedPages::charge`], the lock-free front's frames among them) count at [`PAGE_UNIT`] each.
//! An image added to a full shard evicts the first image the hand finds not read since it last
//! passed, until the new one fits. One pool can serve many databases, a budget for them all: each
//! file that joins it gets a number of its own, part of its pages' keys, so no two files' pages
//! meet, and a file's pages leave with it when its database closes.

use crate::io::Buffer;
use crate::storage::buffer_pool::BufferPool;
use crate::storage::optimistic_pages::{Frames, SharedPageReads};
use crate::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
use crate::sync::{Arc, Mutex, RwLock, Weak};
use rustc_hash::{FxHashMap, FxHashSet};
use std::cell::Cell;
use std::num::NonZeroUsize;
use std::sync::OnceLock;

/// Shards: a lock each, so readers of different pages seldom meet.
const SHARDS: usize = 64;
const SHARDS_U64: u64 = 64;
/// A following pool reads its limit again when its count of inserts asked is a multiple of
/// `SHARDS`: once for every image each shard may take.
const FOLLOW_MASK: usize = SHARDS - 1;
/// Half of the 32-bit WAL checkpoint-sequence space (RFC 1982 §3.2): generation `old` precedes
/// `newer` when `0 < newer.wrapping_sub(old) < HALF_GENERATION`.
const HALF_GENERATION: u32 = 0x8000_0000;
/// The bytes of the page a pool's budget is counted in, its pages and its charges: the engine's
/// default page size (SQLite's, <https://sqlite.org/pragma.html#pragma_page_size>).
pub const PAGE_UNIT: usize = BufferPool::DEFAULT_PAGE_SIZE;

/// Returns whether WAL generation `old` strictly precedes `newer` in 32-bit serial number
/// arithmetic (RFC 1982 §3.2).
#[inline]
pub(crate) fn generation_is_older(old: u32, newer: u32) -> bool {
    let diff = newer.wrapping_sub(old);
    diff != 0 && diff < HALF_GENERATION
}

/// Returns whether WAL version `old` strictly precedes `newer` using RFC 1982 generation order.
#[inline]
fn frame_is_older(old: (u32, u64), newer: (u32, u64)) -> bool {
    if old.0 == newer.0 {
        old.1 < newer.1
    } else {
        generation_is_older(old.0, newer.0)
    }
}

/// Thread-local index into [`SharedPages::counts`], assigned once per thread so lookups write
/// no shared counter line.
fn count_stripe_index() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static INDEX: Cell<Option<usize>> = const { Cell::new(None) };
    }
    INDEX.with(|slot| match slot.get() {
        Some(idx) => idx,
        None => {
            let idx = NEXT.fetch_add(1, Ordering::Relaxed);
            slot.set(Some(idx));
            idx
        }
    })
}

/// Where a pool that follows the memory it is drawn from reads the bytes it may keep now
/// ([`SharedPages::following`]; Amphora's `AC-MB.1.1`: the limit read again, never kept from when
/// the pool was made).
pub type ByteLimit = std::sync::Arc<dyn Fn() -> usize + Send + Sync>;

/// Which version of a page an image is.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Version {
    /// The image a frame of the log holds. Frames number from 1 again in each segment of the log
    /// and each generation of it (decision 45), so the generation (its header's `checkpoint_seq`)
    /// is part of the version.
    Frame { generation: u32, frame: u64 },
    /// The database file's.
    File,
}

/// A page of one database file and the version of it an image is.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Key {
    /// The file it is a page of: the number the pool gave the file ([`SharedPages::join`]).
    pub file: u64,
    pub page: u64,
    pub version: Version,
}

/// Access hint for [`SharedPages::admit_and_insert_with_budget`] (PostgreSQL `BAS_BULKREAD` scan
/// resistance, `src/backend/storage/buffer/freelist.c`): distinguishes point/index/working-set
/// reads from a single read transaction that has already missed past its own cache capacity.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub enum ReadHint {
    /// Normal page miss: eligible for `A1in` trial admission, `B1`/`B2` ghost promotion, and
    /// adaptive working-set CLOCK eviction above `ws_cap`.
    #[default]
    Normal,
    /// Bulk sequential scan miss (read transaction missed past its own cache capacity): hits still
    /// serve from the pool, while misses stay inside the `A1in` trial window without touching
    /// `B1`/`B2` ghosts, `ws_cap`, `file_ghost_limits`/`ghost_limit`, or promoted working-set
    /// pages.
    Scan,
}

/// Lifecycle states of a cached page entry (no impossible `(visited, on_trial)` pairs):
/// - `ENTRY_ON_TRIAL`: kept on a normal first miss, not yet read since insertion; leaves a `B1`
///   ghost when evicted cold from `trial`.
/// - `ENTRY_PROMOTED_COLD`: proven reused (or inserted directly), not read since the CLOCK hand
///   last passed; eligible for hard CLOCK replacement (`victim`, unconditionally) and working-set
///   CLOCK aging (`working_set_clock_slot`, evicting into `B2` only when `Arc::strong_count == 1`).
/// - `ENTRY_PROMOTED_HOT`: read since insertion (or ghost-promoted) and since the CLOCK hand last
///   passed; CLOCK cools it to `ENTRY_PROMOTED_COLD` (never back to trial).
/// - `ENTRY_ON_SCAN_TRIAL`: kept on a bulk-scan miss (`ReadHint::Scan`), not yet read since
///   insertion; leaves no ghost when evicted cold from `trial`.
const ENTRY_ON_TRIAL: u8 = 0;
const ENTRY_PROMOTED_COLD: u8 = 1;
const ENTRY_PROMOTED_HOT: u8 = 2;
const ENTRY_ON_SCAN_TRIAL: u8 = 3;

#[derive(Clone, Copy, PartialEq, Eq)]
enum EntryPlacement {
    Trial,
    ScanTrial,
    PromotedCold,
    PromotedHot,
}

/// An image kept, its lifecycle state, and its key's place in its shard's ring.
struct Entry {
    buffer: Arc<Buffer>,
    /// Encodes `ENTRY_ON_TRIAL` / `ENTRY_PROMOTED_COLD` / `ENTRY_PROMOTED_HOT` /
    /// `ENTRY_ON_SCAN_TRIAL`. Updated under the shard's read lock only when not already
    /// `ENTRY_PROMOTED_HOT`, so hot pages are not dirtied on repeated reads.
    state: AtomicU8,
    at: usize,
}

impl Entry {
    #[inline]
    fn new(buffer: Arc<Buffer>, at: usize, placement: EntryPlacement) -> Self {
        let state = match placement {
            EntryPlacement::Trial => ENTRY_ON_TRIAL,
            EntryPlacement::ScanTrial => ENTRY_ON_SCAN_TRIAL,
            EntryPlacement::PromotedCold => ENTRY_PROMOTED_COLD,
            EntryPlacement::PromotedHot => ENTRY_PROMOTED_HOT,
        };
        Self {
            buffer,
            state: AtomicU8::new(state),
            at,
        }
    }

    /// Promotes or refreshes an entry on hit (`* -> ENTRY_PROMOTED_HOT`).
    #[inline]
    fn mark_hit(&self) {
        if self.state.load(Ordering::Relaxed) != ENTRY_PROMOTED_HOT {
            self.state.store(ENTRY_PROMOTED_HOT, Ordering::Relaxed);
        }
    }

    #[inline]
    fn is_on_trial(&self) -> bool {
        matches!(
            self.state.load(Ordering::Relaxed),
            ENTRY_ON_TRIAL | ENTRY_ON_SCAN_TRIAL
        )
    }

    #[inline]
    fn leaves_ghost_on_trial_evict(&self) -> bool {
        self.state.load(Ordering::Relaxed) == ENTRY_ON_TRIAL
    }

    /// Gives a hot entry a CLOCK second chance (`PromotedHot` -> `PromotedCold`), never demoting
    /// it back to trial. Returns `true` if spared, `false` if eligible for eviction.
    #[inline]
    fn clock_second_chance(&self) -> bool {
        if self.state.load(Ordering::Relaxed) == ENTRY_PROMOTED_HOT {
            self.state.store(ENTRY_PROMOTED_COLD, Ordering::Relaxed);
            true
        } else {
            false
        }
    }
}

/// Slot in [`IndexedFifo::nodes`] storing a live key and its doubly-linked FIFO neighbors (`prev`
/// toward oldest/`head`, `next` toward newest/`tail`).
#[derive(Clone, Copy, Debug)]
struct FifoNode<K> {
    key: K,
    prev: Option<usize>,
    next: Option<usize>,
}

/// Doubly-linked FIFO indexed by key with O(1) push-back, pop-front, lookup, and exact arbitrary
/// removal, zero duplicates, and index-linked slots.
struct IndexedFifo<K> {
    index: FxHashMap<K, usize>,
    nodes: Vec<Option<FifoNode<K>>>,
    free_slots: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl<K> Default for IndexedFifo<K> {
    fn default() -> Self {
        Self {
            index: FxHashMap::default(),
            nodes: Vec::new(),
            free_slots: Vec::new(),
            head: None,
            tail: None,
        }
    }
}

struct IndexedFifoIter<'a, K> {
    nodes: &'a [Option<FifoNode<K>>],
    cursor: Option<usize>,
    remaining: usize,
}

impl<'a, K> Iterator for IndexedFifoIter<'a, K> {
    type Item = &'a K;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        let idx = self.cursor?;
        let node = self.nodes.get(idx)?.as_ref()?;
        self.cursor = node.next;
        self.remaining = self.remaining.saturating_sub(1);
        Some(&node.key)
    }
}

impl<K: Copy + Eq + std::hash::Hash> IndexedFifo<K> {
    #[inline]
    fn len(&self) -> usize {
        self.index.len()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    fn iter(&self) -> IndexedFifoIter<'_, K> {
        IndexedFifoIter {
            nodes: &self.nodes,
            cursor: self.head,
            remaining: self.index.len(),
        }
    }

    fn clear(&mut self) {
        self.index.clear();
        self.nodes.clear();
        self.free_slots.clear();
        self.head = None;
        self.tail = None;
    }

    fn clear_and_shrink(&mut self) {
        self.clear();
        self.index.shrink_to_fit();
        self.nodes.shrink_to_fit();
        self.free_slots.shrink_to_fit();
    }

    fn unlink(&mut self, idx: usize) -> Option<K> {
        let node = self.nodes.get_mut(idx)?.take()?;
        match node.prev {
            Some(prev_idx) => {
                if let Some(Some(prev_node)) = self.nodes.get_mut(prev_idx) {
                    prev_node.next = node.next;
                }
            }
            None => {
                self.head = node.next;
            }
        }
        match node.next {
            Some(next_idx) => {
                if let Some(Some(next_node)) = self.nodes.get_mut(next_idx) {
                    next_node.prev = node.prev;
                }
            }
            None => {
                self.tail = node.prev;
            }
        }
        self.free_slots.push(idx);
        Some(node.key)
    }

    fn remove(&mut self, key: &K) -> bool {
        let Some(idx) = self.index.remove(key) else {
            return false;
        };
        let _ = self.unlink(idx);
        if self.index.is_empty() {
            self.clear();
        }
        true
    }

    fn pop_front(&mut self) -> Option<K> {
        let head = self.head?;
        let key = self.unlink(head)?;
        self.index.remove(&key);
        if self.index.is_empty() {
            self.clear();
        }
        Some(key)
    }

    /// Appends `key` at `tail`, removing any existing copy first so duplicates are impossible.
    fn push_back_unique(&mut self, key: K) {
        if let Some(existing) = self.index.remove(&key) {
            let _ = self.unlink(existing);
        }
        let old_tail = self.tail;
        let node = FifoNode {
            key,
            prev: old_tail,
            next: None,
        };
        let idx = match self.free_slots.pop() {
            Some(slot) => {
                if let Some(place) = self.nodes.get_mut(slot) {
                    *place = Some(node);
                    slot
                } else {
                    let slot = self.nodes.len();
                    self.nodes.push(Some(node));
                    slot
                }
            }
            None => {
                let slot = self.nodes.len();
                self.nodes.push(Some(node));
                slot
            }
        };
        match old_tail {
            Some(prev_idx) => {
                if let Some(Some(prev_node)) = self.nodes.get_mut(prev_idx) {
                    prev_node.next = Some(idx);
                }
            }
            None => {
                self.head = Some(idx);
            }
        }
        self.tail = Some(idx);
        self.index.insert(key, idx);
    }

    fn trim_to(&mut self, bound: usize) {
        if bound == 0 {
            self.clear();
            return;
        }
        let excess = self.index.len().saturating_sub(bound);
        for _ in 0..excess {
            if self.pop_front().is_none() {
                break;
            }
        }
    }

    fn remove_where(&mut self, mut predicate: impl FnMut(K) -> bool) {
        let mut cursor = self.head;
        let budget = self.index.len();
        for _ in 0..budget {
            let Some(idx) = cursor else {
                break;
            };
            let Some(node) = self.nodes.get(idx).and_then(|slot| *slot) else {
                break;
            };
            cursor = node.next;
            if predicate(node.key) {
                self.index.remove(&node.key);
                let _ = self.unlink(idx);
            }
        }
        if self.index.is_empty() {
            self.clear_and_shrink();
        }
    }

    fn compact_to_fit(&mut self) {
        if self.index.is_empty() {
            self.clear_and_shrink();
            return;
        }
        if !self.free_slots.is_empty() {
            let live: Vec<K> = self.iter().copied().collect();
            self.clear_and_shrink();
            for key in live {
                self.push_back_unique(key);
            }
        }
        self.index.shrink_to_fit();
        self.nodes.shrink_to_fit();
        self.free_slots.shrink_to_fit();
    }

    /// Compacts when empty with retained capacity or when live entries drop strictly below `1/4`
    /// of allocated capacity across `nodes`, `index`, or `free_slots` (Cormen, Leiserson, Rivest
    /// & Stein, §17.4 dynamic tables: O(1) amortized cost without thrashing).
    fn compact_if_sparse(&mut self) {
        if self.index.is_empty() {
            if self.index.capacity() > 0
                || self.nodes.capacity() > 0
                || self.free_slots.capacity() > 0
            {
                self.clear_and_shrink();
            }
            return;
        }
        let threshold = self.index.len().saturating_mul(4);
        if threshold < self.nodes.capacity()
            || threshold < self.index.capacity()
            || threshold < self.free_slots.capacity()
        {
            self.compact_to_fit();
        }
    }

    #[cfg(test)]
    fn assert_invariants(&self) {
        assert_eq!(
            self.index.len() + self.free_slots.len(),
            self.nodes.len(),
            "IndexedFifo live + free slots must equal nodes.len()"
        );
        let mut seen_free = FxHashSet::default();
        for &slot in &self.free_slots {
            assert!(
                seen_free.insert(slot),
                "duplicate free slot {slot} in IndexedFifo"
            );
            assert!(
                self.nodes.get(slot).is_some_and(Option::is_none),
                "free slot {slot} is not None"
            );
        }
        if self.index.is_empty() {
            assert!(self.head.is_none(), "empty IndexedFifo has head");
            assert!(self.tail.is_none(), "empty IndexedFifo has tail");
            return;
        }
        let mut cursor = self.head;
        let mut prev = None;
        let mut visited = FxHashSet::default();
        while let Some(idx) = cursor {
            assert!(visited.insert(idx), "cycle at slot {idx} in IndexedFifo");
            let node = self
                .nodes
                .get(idx)
                .and_then(|slot| *slot)
                .expect("live chain points to empty or out-of-bounds slot");
            assert_eq!(node.prev, prev, "broken prev link at slot {idx}");
            assert_eq!(
                self.index.get(&node.key),
                Some(&idx),
                "index disagrees with node slot {idx}"
            );
            prev = Some(idx);
            cursor = node.next;
        }
        assert_eq!(prev, self.tail, "tail does not match end of chain");
        assert_eq!(
            visited.len(),
            self.index.len(),
            "chain length does not match index.len()"
        );
    }
}

/// Cached WAL `(generation, frame)` version(s) currently resident in `Shard::map` for a single
/// `(file, page)`. Holds one version inline on the common path with zero heap allocation and
/// promotes to a boxed hash set for expected amortized O(1) insertion and removal when multiple
/// snapshot versions coexist concurrently (`remove` may call `shrink_to_fit()` and rehash
/// survivors when occupancy crosses the 1/4 contraction threshold).
enum PageFrames {
    One((u32, u64)),
    Many(Box<FxHashSet<(u32, u64)>>),
}

impl PageFrames {
    fn insert(&mut self, version: (u32, u64)) {
        match self {
            Self::One(existing) => {
                if *existing != version {
                    let mut set = FxHashSet::default();
                    set.insert(*existing);
                    set.insert(version);
                    *self = Self::Many(Box::new(set));
                }
            }
            Self::Many(set) => {
                set.insert(version);
            }
        }
    }

    /// Removes `version` and returns `true` when no versions remain.
    fn remove(&mut self, version: (u32, u64)) -> bool {
        match self {
            Self::One(existing) => *existing == version,
            Self::Many(set) => {
                set.remove(&version);
                if set.is_empty() {
                    true
                } else {
                    if set.len() == 1 {
                        if let Some(&only) = set.iter().next() {
                            *self = Self::One(only);
                        }
                    } else if set.len().saturating_mul(4) < set.capacity() {
                        set.shrink_to_fit();
                    }
                    false
                }
            }
        }
    }

    fn collect_older(&self, newer: (u32, u64), out: &mut Vec<(u32, u64)>) {
        match self {
            Self::One(v) => {
                if frame_is_older(*v, newer) {
                    out.push(*v);
                }
            }
            Self::Many(set) => {
                for &v in set.iter() {
                    if frame_is_older(v, newer) {
                        out.push(v);
                    }
                }
            }
        }
    }

    fn collect_where(&self, matches: impl Fn((u32, u64)) -> bool, out: &mut Vec<(u32, u64)>) {
        match self {
            Self::One(v) => {
                if matches(*v) {
                    out.push(*v);
                }
            }
            Self::Many(set) => {
                for &v in set.iter() {
                    if matches(v) {
                        out.push(v);
                    }
                }
            }
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        match self {
            Self::One(_) => 1,
            Self::Many(set) => set.len(),
        }
    }
}

#[derive(Default)]
struct Shard {
    /// Each image under its key, found by one lookup.
    map: FxHashMap<Key, Entry>,
    /// Cached `Version::Frame` versions currently in `map`, indexed by `(file, page)` so commit
    /// supersession and generation purges remove dead WAL frames without scanning `Version::File`
    /// entries. Every `(generation, frame)` listed here corresponds 1-to-1 with a `Version::Frame`
    /// key present in `map`.
    latest_frame: FxHashMap<(u64, u64), PageFrames>,
    /// The keys in the order the hand passes them; `None` where an image was dropped.
    ring: Vec<Option<Key>>,
    /// The `None` slots of `ring`, each once, taken before the ring grows or the hand evicts:
    /// `map.len() + free_slots.len() == ring.len()`.
    free_slots: Vec<usize>,
    /// Bytes of the images in `map`, each its buffer's length.
    bytes: usize,
    hand: usize,
    added: u64,
    /// `B1` (`A1out` + superseded-frame ghosts): pages evicted cold from `trial`, refused on a
    /// full shard, or superseded by a newer committed WAL frame (`supersede_frame`), by
    /// `(file, page)` alone, disjoint from `evicted_ghosts` under the joint ARC bound
    /// `|B1| + |B2| <= ghost_bound_for(effective_limit)`.
    ghosts: IndexedFifo<(u64, u64)>,
    /// `B2`: pages previously promoted and evicted by working-set CLOCK aging (never trial or
    /// `supersede_frame` evictions), by `(file, page)` alone, disjoint from `ghosts` under the
    /// joint ARC bound `|B1| + |B2| <= ghost_bound_for(effective_limit)`. Hits here grow `ws_cap`;
    /// unhit tail expirations shrink `ws_cap`.
    evicted_ghosts: IndexedFifo<(u64, u64)>,
    /// Images kept on a first miss, oldest first (2Q's `A1in`, Johnson & Shasha, VLDB 1994): one
    /// read again by then has proven its reuse (`Entry::mark_hit`) and stays; one not is put out,
    /// leaving its `B1` ghost, once the reader's window of first misses has passed it
    /// ([`SharedPages::admit_and_insert`]). Every key here is resident in `map`.
    trial: IndexedFifo<Key>,
    /// Self-tuning promoted working-set target in pages for this shard (starts at `0`; effective
    /// floor is `ws_cap.max(trial_limit)`). Grows on `B2` hits as
    /// `max(ws_cap, trial_limit, promoted_est) + 1` capped at `shard_effective_limit()`, and
    /// shrinks by 1 on unhit `B2` tail expiry.
    ws_cap: usize,
    /// Per-file desired per-shard ghost windows (`ghost_window.div_ceil(SHARDS)`) from
    /// `ReadHint::Normal` misses (`no-shared-writes`: isolated per participating file so a small
    /// neighbor database never shrinks a larger database's ghost history).
    file_ghost_limits: FxHashMap<u64, usize>,
    /// Cached `max` across `file_ghost_limits.values()` (`0` when empty), recomputed only when a
    /// file's window changes or leaves via `forget_all`.
    ghost_limit: usize,
}

/// Outcome of advancing one CLOCK slot during working-set aging or eviction.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WorkingSetStep {
    Skipped,
    Cooled,
    Evicted,
}

impl Shard {
    /// Whether an image of `need` bytes fits under `limit` pages and `most` bytes without
    /// evicting anything.
    #[inline]
    fn has_room(&self, need: usize, limit: usize, most: usize) -> bool {
        self.map.len() < limit
            && self
                .bytes
                .checked_add(need)
                .is_some_and(|after| after <= most)
    }

    /// Drains at most `max_steps` oldest trial entries past `most`, removing any entry still on
    /// trial. Leaves a `B1` ghost only when both `allow_ghosts` and the evicted entry's placement
    /// allow ghost recording (`ENTRY_ON_TRIAL`). Promoted entries leave `trial` without being
    /// evicted from `map`. Returns `(popped, promoted_popped)`.
    fn drain_trial_excess(
        &mut self,
        most: usize,
        max_steps: usize,
        allow_ghosts: bool,
        ghost_bound: usize,
    ) -> (usize, usize) {
        let steps = self.trial.len().saturating_sub(most).min(max_steps);
        let mut popped = 0usize;
        let mut promoted_popped = 0usize;
        for _ in 0..steps {
            let Some(oldest) = self.trial.pop_front() else {
                break;
            };
            popped = popped.saturating_add(1);
            let (cold, leave_ghost) = match self.map.get(&oldest) {
                Some(entry) if entry.is_on_trial() => {
                    (true, allow_ghosts && entry.leaves_ghost_on_trial_evict())
                }
                Some(entry) => {
                    // Graduate into the promoted set as `PromotedHot` (matching `B1`/`B2`
                    // promotion) so a prior `victim` sweep cannot cause immediate self-eviction.
                    entry.mark_hit();
                    promoted_popped = promoted_popped.saturating_add(1);
                    (false, false)
                }
                None => (false, false),
            };
            if cold && SharedPages::remove(self, &oldest) && leave_ghost {
                self.leave_ghost((oldest.file, oldest.page), ghost_bound);
            }
        }
        (popped, promoted_popped)
    }

    /// Total ghosts currently remembered across `B1` and `B2`.
    #[inline]
    fn ghost_total(&self) -> usize {
        self.ghosts.len().saturating_add(self.evicted_ghosts.len())
    }

    /// Records `file`'s per-shard ghost window without touching any other file's window, updating
    /// cached `ghost_limit` only when `file`'s value changes.
    fn record_file_ghost_limit(&mut self, file: u64, per_shard_ghosts: usize) {
        let prev = self.file_ghost_limits.insert(file, per_shard_ghosts);
        if prev == Some(per_shard_ghosts) {
            return;
        }
        if per_shard_ghosts >= self.ghost_limit {
            self.ghost_limit = per_shard_ghosts;
        } else if prev == Some(self.ghost_limit) {
            self.ghost_limit = self.file_ghost_limits.values().copied().max().unwrap_or(0);
        }
    }

    /// Removes `file`'s ghost window entry (called when `file` leaves via `forget_all`),
    /// recomputing cached `ghost_limit` and contracting `file_ghost_limits` if empty or sparse.
    fn remove_file_ghost_limit(&mut self, file: u64) {
        let removed = self.file_ghost_limits.remove(&file);
        if removed == Some(self.ghost_limit) {
            self.ghost_limit = self.file_ghost_limits.values().copied().max().unwrap_or(0);
        }
        self.shrink_file_ghost_limits_if_sparse();
    }

    fn shrink_file_ghost_limits_if_sparse(&mut self) {
        if self.file_ghost_limits.is_empty() {
            if self.file_ghost_limits.capacity() > 0 {
                self.file_ghost_limits.shrink_to_fit();
            }
        } else if self.file_ghost_limits.len().saturating_mul(4) < self.file_ghost_limits.capacity()
        {
            self.file_ghost_limits.shrink_to_fit();
        }
    }

    /// Unclamped joint ghost target for `B1 + B2`: at least what the shard keeps resident, holds
    /// on trial, or tracks via `ghost_limit` (2Q `A1out`), and at least one.
    #[cfg(test)]
    fn ghost_bound(&self) -> usize {
        self.map
            .len()
            .max(self.trial.len())
            .max(self.ghost_limit)
            .max(1)
    }

    /// Joint ARC ghost bound (`|B1| + |B2| <= ghost_bound_for(effective_limit)`), clamped to the
    /// shard's live byte-derived page ceiling (`0` when `effective_limit == 0`).
    #[inline]
    fn ghost_bound_for(&self, effective_limit: usize) -> usize {
        if effective_limit == 0 {
            0
        } else {
            self.map
                .len()
                .max(self.trial.len())
                .max(self.ghost_limit)
                .min(effective_limit)
                .max(1)
        }
    }

    /// Remembers `page` as a `B1` ghost while keeping `B1` and `B2` disjoint and enforcing the
    /// joint ARC bound `|B1| + |B2| <= bound`. Evicts oldest `B1` first; only if `B1` is empty
    /// does it evict oldest unhit `B2` (decrementing `ws_cap` by 1).
    fn leave_ghost(&mut self, page: (u64, u64), bound: usize) {
        self.evicted_ghosts.remove(&page);
        if bound == 0 {
            self.ghosts.clear_and_shrink();
            self.evicted_ghosts.clear_and_shrink();
            return;
        }
        self.ghosts.remove(&page);
        let excess = self.ghost_total().saturating_sub(bound.saturating_sub(1));
        for _ in 0..excess {
            if self.ghosts.pop_front().is_none() {
                if self.evicted_ghosts.pop_front().is_some() {
                    self.ws_cap = self.ws_cap.saturating_sub(1);
                } else {
                    break;
                }
            }
        }
        self.ghosts.push_back_unique(page);
    }

    /// Remembers `page` as a `B2` working-set-evicted ghost while keeping `B1` and `B2` disjoint
    /// and enforcing the joint ARC bound `|B1| + |B2| <= bound`. Prefers evicting oldest `B1`
    /// first to preserve working-set eviction proof over stale single-miss ghosts; only when `B1`
    /// is empty does it evict oldest unhit `B2` and return `true`.
    fn leave_evicted_ghost(&mut self, page: (u64, u64), bound: usize) -> bool {
        self.ghosts.remove(&page);
        if bound == 0 {
            self.ghosts.clear_and_shrink();
            self.evicted_ghosts.clear_and_shrink();
            return false;
        }
        self.evicted_ghosts.remove(&page);
        let excess = self.ghost_total().saturating_sub(bound.saturating_sub(1));
        let mut expired_b2 = false;
        for _ in 0..excess {
            if self.ghosts.pop_front().is_none() {
                if self.evicted_ghosts.pop_front().is_some() {
                    expired_b2 = true;
                } else {
                    break;
                }
            }
        }
        self.evicted_ghosts.push_back_unique(page);
        expired_b2
    }

    /// Trims `B1` and `B2` ghosts to the joint ARC bound
    /// `|B1| + |B2| <= ghost_bound_for(effective_limit)` (dropping oldest `B1` first, then `B2`)
    /// and compacts sparse backing storage immediately.
    #[inline]
    fn trim_ghosts(&mut self, effective_limit: usize) {
        let bound = self.ghost_bound_for(effective_limit);
        if bound == 0 {
            self.ghosts.clear_and_shrink();
            self.evicted_ghosts.clear_and_shrink();
            return;
        }
        let excess = self.ghost_total().saturating_sub(bound);
        for _ in 0..excess {
            if self.ghosts.pop_front().is_none() && self.evicted_ghosts.pop_front().is_none() {
                break;
            }
        }
        self.ghosts.compact_if_sparse();
        self.evicted_ghosts.compact_if_sparse();
    }

    /// Whether an image of `page` is kept at any version.
    fn keeps_page(&self, page: (u64, u64)) -> bool {
        self.latest_frame.contains_key(&page)
            || self.map.contains_key(&Key {
                file: page.0,
                page: page.1,
                version: Version::File,
            })
    }

    /// Allocates a ring slot and inserts `key` -> `buffer` into `self` (caller must have checked
    /// `key` is absent and enforced `limit`/`most` bounds). Returns `true` when inserted.
    fn insert_entry(
        &mut self,
        key: Key,
        buffer: Arc<Buffer>,
        per_shard: usize,
        placement: EntryPlacement,
    ) -> bool {
        let need = buffer.len();
        let at = match self.free_slots.pop() {
            Some(at) => at,
            None if self.ring.len() < per_shard => {
                self.ring.push(None);
                let Some(at) = self.ring.len().checked_sub(1) else {
                    return false;
                };
                at
            }
            None => return false,
        };
        let Some(place) = self.ring.get_mut(at) else {
            self.free_slots.push(at);
            return false;
        };
        *place = Some(key);
        self.bytes = self.bytes.saturating_add(need);
        self.map.insert(key, Entry::new(buffer, at, placement));
        if let Version::Frame { generation, frame } = key.version {
            self.latest_frame
                .entry((key.file, key.page))
                .and_modify(|frames| frames.insert((generation, frame)))
                .or_insert(PageFrames::One((generation, frame)));
        }
        self.added = self.added.wrapping_add(1);
        true
    }

    /// Resets empty shard storage and compacts sparse rings/maps when live entries fall strictly
    /// below `1/4` of `ring.len()` (Cormen §17.4 dynamic table contraction: O(1) amortized).
    fn compact_sparse(&mut self) {
        if self.map.is_empty() {
            self.ring.clear();
            self.free_slots.clear();
            self.hand = 0;
            if self.map.capacity() > 0 {
                self.map.shrink_to_fit();
            }
            if self.latest_frame.capacity() > 0 {
                self.latest_frame.shrink_to_fit();
            }
            if self.ring.capacity() > 0 {
                self.ring.shrink_to_fit();
            }
            if self.free_slots.capacity() > 0 {
                self.free_slots.shrink_to_fit();
            }
            if self.trial.is_empty() {
                self.trial.clear_and_shrink();
            }
            self.ghosts.compact_if_sparse();
            self.evicted_ghosts.compact_if_sparse();
            if self.ghosts.is_empty() && self.evicted_ghosts.is_empty() {
                self.ws_cap = 0;
                self.file_ghost_limits.clear();
                self.file_ghost_limits.shrink_to_fit();
                self.ghost_limit = 0;
            } else {
                self.shrink_file_ghost_limits_if_sparse();
            }
            return;
        }
        if self.map.len().saturating_mul(4) < self.ring.len() {
            let mut new_hand = 0usize;
            let mut write = 0usize;
            for read in 0..self.ring.len() {
                if read == self.hand {
                    new_hand = write;
                }
                if let Some(Some(key)) = self.ring.get(read).copied() {
                    if let Some(entry) = self.map.get_mut(&key) {
                        entry.at = write;
                        if let Some(slot) = self.ring.get_mut(write) {
                            *slot = Some(key);
                        }
                        write = write.saturating_add(1);
                    }
                }
            }
            self.ring.truncate(write);
            self.ring.shrink_to_fit();
            self.free_slots.clear();
            self.free_slots.shrink_to_fit();
            self.hand = if new_hand < write { new_hand } else { 0 };
            self.map.shrink_to_fit();
            self.latest_frame.shrink_to_fit();
            self.trial.compact_to_fit();
            self.ghosts.compact_to_fit();
            self.evicted_ghosts.compact_to_fit();
            self.shrink_file_ghost_limits_if_sparse();
        } else {
            if self.latest_frame.is_empty() && self.latest_frame.capacity() > 0 {
                self.latest_frame.shrink_to_fit();
            }
            self.trial.compact_if_sparse();
            self.ghosts.compact_if_sparse();
            self.evicted_ghosts.compact_if_sparse();
            self.shrink_file_ghost_limits_if_sparse();
        }
    }
}

/// A shard alone on its 128-byte cache-line boundary (Apple Silicon 128-byte L1/L2 cache lines and
/// x86_64 adjacent-line prefetcher pairs, matching `optimistic_pages::Frame` and crossbeam's
/// `CachePadded`; AUDIT 2.3). Lookup counters live in [`CountStripe`] so reader lookups never
/// dirty a shard lock's cache line.
#[derive(Default)]
#[repr(align(128))]
struct ShardCell {
    shard: RwLock<Shard>,
}

/// Per-thread lookup counters isolated on their own 128-byte cache-line boundary (Apple Silicon
/// 128-byte L1/L2 cache lines and x86_64 adjacent-line prefetcher pairs, matching
/// `optimistic_pages::Frame` and crossbeam's `CachePadded`), sized dynamically from
/// `std::thread::available_parallelism()`.
#[derive(Default)]
#[repr(align(128))]
struct CountStripe {
    hits: AtomicU64,
    misses: AtomicU64,
}

/// Lookups that found an image, lookups that didn't, and images added: for tests and meters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub hits: u64,
    pub misses: u64,
    pub added: u64,
}

/// The pages a database's connections share.
pub struct SharedPages {
    shards: Box<[ShardCell]>,
    /// Per-thread lookup counters striped across cache lines to eliminate false sharing.
    counts: Box<[CountStripe]>,
    /// Bitmask for indexing `counts` (`counts.len() - 1`, power of two).
    count_mask: usize,
    /// Pages each shard keeps at most.
    per_shard: usize,
    /// Bytes of images the pool was made to keep at most: its pages at [`PAGE_UNIT`] each.
    budget_bytes: usize,
    /// Bytes of images, the charges' among them, it keeps at most now: `budget_bytes`, or less
    /// where the limit followed last said less. Stored only under `Follow::storing`.
    limit_bytes: AtomicUsize,
    /// Where a following pool reads its bytes again ([`SharedPages::following`]); None for a pool
    /// of a fixed size.
    follow: Option<Follow>,
    /// Inserts asked of a following pool: every `SHARDS`th reads `limit` again.
    asked: AtomicUsize,
    /// The number the next file to join gets.
    files: AtomicU64,
    /// Pages charged to this pool's budget by memory kept outside it ([`SharedPages::charge`]).
    charged: AtomicUsize,
    /// G3 step 6 (prototype F, `SharedPageReads::Optimistic`): frames read without a lock, in
    /// front of the shards (`optimistic_pages.rs`), made after the first image found
    /// (`make_front`); None in it when they couldn't be made or charged. Unset under `Locked`.
    front: Option<OnceLock<Option<Frames>>>,
}

/// The limit a following pool reads again, and the lock its readings are stored under: a reading
/// is taken again holding `storing` before it is stored, so readings are stored in the order they
/// were taken and an older one never replaces a newer.
struct Follow {
    limit: ByteLimit,
    storing: Mutex<()>,
}

/// Pages charged to a pool's budget while it is held ([`SharedPages::charge`]), given back when
/// it drops.
pub struct Charge {
    pool: Arc<SharedPages>,
    pages: usize,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.pool.charged.fetch_sub(self.pages, Ordering::AcqRel);
    }
}

impl SharedPages {
    /// Shares at most `pages` pages, and at most their bytes at [`PAGE_UNIT`] each (at least one
    /// page a shard).
    pub fn new(pages: usize) -> Self {
        Self::with_reads(pages, SharedPageReads::process_default())
    }

    /// `new`, its lookups taken as `reads` says.
    pub fn with_reads(pages: usize, reads: SharedPageReads) -> Self {
        let per_shard = pages.checked_div(SHARDS).unwrap_or(0).max(1);
        let budget_bytes = per_shard.saturating_mul(SHARDS).saturating_mul(PAGE_UNIT);
        let stripes = std::thread::available_parallelism()
            .map(NonZeroUsize::get)
            .unwrap_or(1)
            .checked_next_power_of_two()
            .unwrap_or(1);
        let count_mask = stripes.saturating_sub(1);
        Self {
            shards: (0..SHARDS).map(|_| ShardCell::default()).collect(),
            counts: (0..stripes).map(|_| CountStripe::default()).collect(),
            count_mask,
            per_shard,
            budget_bytes,
            limit_bytes: AtomicUsize::new(budget_bytes),
            follow: None,
            asked: AtomicUsize::new(0),
            files: AtomicU64::new(0),
            charged: AtomicUsize::new(0),
            front: (reads == SharedPageReads::Optimistic).then(OnceLock::new),
        }
    }

    /// `with_reads`, keeping no more bytes of images than `limit` says, read when made, again
    /// every `SHARDS`th insert and before each charge, and never more than `pages` at
    /// [`PAGE_UNIT`] each. A fall evicts from every shard down to its slice of the new bytes
    /// before the insert or charge that read it.
    pub fn following(pages: usize, reads: SharedPageReads, limit: ByteLimit) -> Self {
        let mut pool = Self::with_reads(pages, reads);
        pool.limit_bytes = AtomicUsize::new(limit().min(pool.budget_bytes));
        pool.follow = Some(Follow {
            limit,
            storing: Mutex::new(()),
        });
        pool
    }

    /// Records a shard lookup hit or miss on the calling thread's isolated [`CountStripe`].
    #[inline]
    fn record_lookup(&self, hit: bool) {
        let idx = count_stripe_index() & self.count_mask;
        if let Some(stripe) = self.counts.get(idx) {
            let counter = if hit { &stripe.hits } else { &stripe.misses };
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Bytes of images it keeps at most now, the charges' among them.
    pub fn byte_limit(&self) -> usize {
        self.limit_bytes.load(Ordering::Acquire)
    }

    /// Bytes of the images its shards keep now (the lock-free front's frames are charged).
    pub fn bytes(&self) -> usize {
        self.shards
            .iter()
            .map(|cell| cell.shard.read().bytes)
            .fold(0usize, usize::saturating_add)
    }

    /// A following pool's limit read again, every `SHARDS`th insert asked. Called holding no
    /// shard.
    fn follow_limit(&self) {
        if self.follow.is_some() && self.asked.fetch_add(1, Ordering::Relaxed) & FOLLOW_MASK == 0 {
            self.refresh_limit();
        }
    }

    /// A following pool's limit read now: when it has changed, read again under
    /// `Follow::storing` and stored, so a reading taken before the one stored never replaces it;
    /// when that has fallen, every shard shrinks to its slice of the new bytes. Called holding no
    /// shard.
    fn refresh_limit(&self) {
        let Some(follow) = self.follow.as_ref() else {
            return;
        };
        if (follow.limit)().min(self.budget_bytes) == self.byte_limit() {
            return;
        }
        let (now, before) = {
            let _storing = follow.storing.lock();
            let now = (follow.limit)().min(self.budget_bytes);
            (now, self.limit_bytes.swap(now, Ordering::AcqRel))
        };
        if now < before {
            self.shrink_shards();
        }
    }

    /// Evicts by CLOCK from every shard down to its live page and byte slices, read under the
    /// shard's write lock (so an insert waiting on the lock never admits under a slice from before
    /// a fall or a charge), and trims/compacts `trial`, `B1`, and `B2` immediately to the lowered
    /// live bounds. Every shard is locked unconditionally. Called holding no shard.
    fn shrink_shards(&self) {
        for cell in &self.shards {
            let mut shard = cell.shard.write();
            let (effective_limit, most) = (self.shard_effective_limit(), self.shard_byte_limit());
            Self::evict_to(&mut shard, 0, most);
            for _ in 0..shard.map.len() {
                if shard.map.len() <= effective_limit {
                    break;
                }
                if !Self::victim(&mut shard) {
                    break;
                }
            }
            shard.ws_cap = shard.ws_cap.min(effective_limit);
            shard.trial.trim_to(effective_limit);
            shard.trial.compact_to_fit();
            shard.trim_ghosts(effective_limit);
            shard.ghosts.compact_to_fit();
            shard.evicted_ghosts.compact_to_fit();
            shard.compact_sparse();
        }
    }

    /// The frames read without a lock, made for images of `page_bytes` with the first image found
    /// (`make_front`). None under `Locked`, for another size, or when they couldn't be made. Called
    /// holding no shard: making them shrinks every shard.
    fn front(&self, page_bytes: usize) -> Option<&Frames> {
        self.front
            .as_ref()?
            .get_or_init(|| self.make_front(page_bytes))
            .as_ref()
            .filter(|f| f.page_bytes() == page_bytes)
    }

    /// Frames for images of `page_bytes`: a frame a shard at least, and beyond that the front is to
    /// a shard what a shard is to the pool, a `SHARDS`th of a shard's slice of the bytes the pool
    /// keeps now; never more than a shard's slice. So its frames, made at once, are a fixed share
    /// of the live byte limit however large the machine (32 GiB of images make 8 MiB of frames,
    /// not a shard's 512 MiB). Made before their pages are charged at [`PAGE_UNIT`] a page (a size
    /// the frames can't hold charges nothing), then every shard shrunk to what is left. None when
    /// no frame fits a shard's slice or the charge is refused.
    fn make_front(&self, page_bytes: usize) -> Option<Frames> {
        self.refresh_limit();
        let slice = self.byte_limit().checked_div(SHARDS)?;
        let most = slice.checked_div(page_bytes)?;
        let count = slice
            .checked_div(SHARDS)?
            .checked_div(page_bytes)?
            .max(SHARDS)
            .min(most);
        if count == 0 {
            return None;
        }
        let frames = Frames::new(count, page_bytes, SHARDS)?;
        self.take_charge(count.checked_mul(page_bytes)?.div_ceil(PAGE_UNIT))?;
        self.shrink_shards();
        Some(frames)
    }

    /// The frames, if made.
    pub(crate) fn front_made(&self) -> Option<&Frames> {
        self.front.as_ref()?.get()?.as_ref()
    }

    /// Charges `pages` to this pool's budget, for memory kept beside it (Amphora's
    /// `docs/design/replication.md`, "A replica's local readers bounded by derivation": a reader's
    /// own cache): the limit read again, then the pool keeps that many fewer while the charge is
    /// held, every shard shrunk to its slice before this returns. None, charging nothing, when the
    /// charges held and `pages` would leave less than a page a shard of the byte limit.
    pub fn charge(self: &Arc<Self>, pages: usize) -> Option<Charge> {
        self.refresh_limit();
        self.take_charge(pages)?;
        self.shrink_shards();
        Some(Charge {
            pool: Arc::clone(self),
            pages,
        })
    }

    /// Adds `pages` to the charges, if they then fit [`SharedPages::chargeable`].
    #[allow(deprecated)] // `fetch_update`: shuttle's atomics (`--cfg shuttle`) have no `try_update`
    fn take_charge(&self, pages: usize) -> Option<()> {
        self.charged
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |charged| {
                charged
                    .checked_add(pages)
                    .filter(|after| *after <= self.chargeable())
            })
            .ok()
            .map(drop)
    }

    /// Pages the charges may hold together: the byte limit's pages at [`PAGE_UNIT`] each, never
    /// past the pages the pool was made for, less a page a shard.
    fn chargeable(&self) -> usize {
        self.byte_limit()
            .checked_div(PAGE_UNIT)
            .unwrap_or(0)
            .min(self.capacity())
            .saturating_sub(SHARDS)
    }

    /// Pages charged to this pool's budget now.
    pub fn charged(&self) -> usize {
        self.charged.load(Ordering::Acquire)
    }

    /// A number for one more database file reading through these pages, its keys' `file`: every
    /// file that joins gets its own.
    pub fn join(&self) -> u64 {
        self.files.fetch_add(1, Ordering::Relaxed)
    }

    /// Amphora (AUDIT 2.3): the shard of `file`'s `page`: its page number moved on by its file's
    /// number. By the page alone, page 1 of every database (each schema root) and every low page all
    /// files share fell on the same shards' locks; moved by the file's number (`join` hands them out
    /// in turn) the first pages of 64 files fall on 64 shards, while one file's run of pages still
    /// fills every shard evenly, as a hash wouldn't.
    fn shard(&self, file: u64, page: u64) -> Option<&ShardCell> {
        let at = page.wrapping_add(file).checked_rem(SHARDS_U64).unwrap_or(0);
        let idx = usize::try_from(at).ok()?;
        self.shards.get(idx)
    }

    /// Copies the image of `key` into `dest`, if one is kept and is `dest`'s size: whether it was.
    pub fn copy_into(&self, key: &Key, dest: &mut [u8]) -> bool {
        if self.front_made().is_some_and(|front| front.read(key, dest)) {
            return true;
        }
        let Some(cell) = self.shard(key.file, key.page) else {
            return false;
        };
        let found = {
            let shard = cell.shard.read();
            match shard.map.get(key) {
                Some(entry) if entry.buffer.len() == dest.len() => {
                    entry.mark_hit();
                    dest.copy_from_slice(entry.buffer.as_slice());
                    // Offered under the shard's lock, while the pool keeps it (a forget clears
                    // the frame after taking the lock).
                    if let Some(front) = self.front_made() {
                        front.offer(key, entry.buffer.as_slice());
                    }
                    true
                }
                _ => false,
            }
        };
        self.record_lookup(found);
        if found && self.front_made().is_none() {
            self.make_front_offering(cell, key, dest.len());
        }
        found
    }

    /// Makes the front for images of `page_bytes` holding no shard, then offers it `key`'s image
    /// if its shard, `cell`, keeps it still (making the front may have shrunk the shard).
    fn make_front_offering(&self, cell: &ShardCell, key: &Key, page_bytes: usize) {
        let Some(front) = self.front(page_bytes) else {
            return;
        };
        let shard = cell.shard.read();
        if let Some(entry) = shard.map.get(key) {
            front.offer(key, entry.buffer.as_slice());
        }
    }

    /// Amphora (G3 step 3, decision 42): the image of `key` itself, if one is kept, with a count
    /// on it: the plain page path's lookup, taken once as a page enters a connection's cache, its
    /// later pins that connection's own (PostgreSQL's private refcounts). The image never changes
    /// while counted: a writer copies a shared buffer before it writes (`Pager::add_dirty`).
    pub fn take_count(&self, key: &Key) -> Option<Arc<Buffer>> {
        let cell = self.shard(key.file, key.page)?;
        let found = {
            let shard = cell.shard.read();
            shard.map.get(key).map(|entry| {
                entry.mark_hit();
                entry.buffer.clone()
            })
        };
        self.record_lookup(found.is_some());
        found
    }

    /// Advances `shard.hand` by one ring slot for working-set CLOCK aging/eviction.
    ///
    /// Skips empty slots, trial slots, and live Decision-42 holders (`Arc::strong_count > 1`,
    /// checked before `clock_second_chance` so pinned buffers are never cooled or evicted by
    /// working-set aging; hard pool capacity/byte-limit replacement in [`Self::victim`] and trial
    /// FIFO eviction in [`Shard::drain_trial_excess`] enforce hard bounds unconditionally). Cools
    /// `PromotedHot -> PromotedCold` and evicts an unreferenced `PromotedCold` entry into `B2`
    /// (`evicted_ghosts`), shrinking `ws_cap` by 1 if an older unhit `B2` entry expired.
    fn working_set_clock_slot(shard: &mut Shard, ghost_bound: usize) -> WorkingSetStep {
        let len = shard.ring.len();
        if len == 0 {
            return WorkingSetStep::Skipped;
        }
        let at = if shard.hand < len { shard.hand } else { 0 };
        shard.hand = match at.checked_add(1) {
            Some(next) if next < len => next,
            _ => 0,
        };
        let Some(Some(key)) = shard.ring.get(at).copied() else {
            return WorkingSetStep::Skipped;
        };
        let evict = match shard.map.get(&key) {
            Some(entry) if entry.is_on_trial() => return WorkingSetStep::Skipped,
            Some(entry) if Arc::strong_count(&entry.buffer) > 1 => return WorkingSetStep::Skipped,
            Some(entry) => !entry.clock_second_chance(),
            None => return WorkingSetStep::Skipped,
        };
        if !evict {
            return WorkingSetStep::Cooled;
        }
        if Self::remove(shard, &key) {
            if shard.leave_evicted_ghost((key.file, key.page), ghost_bound) {
                shard.ws_cap = shard.ws_cap.saturating_sub(1);
            }
            return WorkingSetStep::Evicted;
        }
        WorkingSetStep::Skipped
    }

    /// Advances `shard.hand` by strictly one ring slot (O(1)) for passive working-set aging.
    #[inline]
    fn working_set_age_step(shard: &mut Shard, ghost_bound: usize) {
        let _ = Self::working_set_clock_slot(shard, ghost_bound);
    }

    /// Sweeps `shard.hand` up to two revolutions (O(1) amortized) to evict one unreferenced
    /// promoted entry into `B2` (`evicted_ghosts`). Returns early after one full revolution if
    /// every promoted slot is pinned (`Arc::strong_count > 1`).
    fn working_set_evict_one(shard: &mut Shard, ghost_bound: usize) -> bool {
        let len = shard.ring.len();
        if len == 0 {
            return false;
        }
        let mut saw_evictable = false;
        for step in 0..len.saturating_mul(2) {
            if step == len && !saw_evictable {
                return false;
            }
            match Self::working_set_clock_slot(shard, ghost_bound) {
                WorkingSetStep::Skipped => {}
                WorkingSetStep::Cooled => saw_evictable = true,
                WorkingSetStep::Evicted => return true,
            }
        }
        false
    }

    /// Amphora (W3E-2): atomically decides whether to admit `buffer` as `key` (read on a miss by a
    /// connection using a `window`-page trial budget) and inserts it under one shard write lock.
    /// Returns `true` iff `buffer` itself was retained by the pool (so the caller should mark its
    /// page `shared`).
    pub fn admit_and_insert(&self, key: Key, buffer: Arc<Buffer>, window: usize) -> bool {
        self.admit_and_insert_with_budget(key, buffer, window, 0, ReadHint::Normal)
    }

    /// Amphora (W3E-2, W3E-3b): [`Self::admit_and_insert`] with an explicit [`ReadHint`] and no
    /// expanded `A1out` ghost window (`ghost_window = 0`).
    pub fn admit_and_insert_with_hint(
        &self,
        key: Key,
        buffer: Arc<Buffer>,
        window: usize,
        hint: ReadHint,
    ) -> bool {
        self.admit_and_insert_with_budget(key, buffer, window, 0, hint)
    }

    /// Amphora (W3E-2, W3E-3b, Fix-B R2/R3): [`Self::admit_and_insert`] with explicit 2Q `A1in`
    /// (`window`), metadata-only `A1out` (`ghost_window`), and [`ReadHint`].
    ///
    /// A key already present refreshes the existing entry and returns `false`. Under
    /// [`ReadHint::Normal`], each file records its own per-shard ghost window in
    /// `file_ghost_limits` (cached `ghost_limit = max`), so a smaller neighbor DB never clamps a
    /// larger DB's history under the joint ARC bound `|B1| + |B2| <= ghost_bound_for(effective_limit)`.
    /// A hit in `B2` (`evicted_ghosts`) proves `ws_cap` was undersized, sets
    /// `ws_cap = max(ws_cap, trial_limit, promoted_est) + 1` (capped at `shard_effective_limit()`),
    /// and inserts off trial as `PromotedHot` without working-set eviction; a hit in `B1`
    /// (`ghosts`) or an already-resident multi-version page promotes off trial after enforcing
    /// `ws_cap.max(trial_limit)` via working-set CLOCK eviction into `B2`; a first miss enters
    /// `trial` bounded by `window`'s shard slice and runs one O(1) CLOCK aging step when
    /// off-trial promoted entries exceed `ws_cap.max(trial_limit)` (Johnson & Shasha 2Q, VLDB
    /// 1994; Megiddo & Modha ARC, FAST 2003; Bansal & Modha CAR, FAST 2004). Under
    /// [`ReadHint::Scan`], misses stay strictly inside `trial` without touching `B1`/`B2`,
    /// `ws_cap`, `file_ghost_limits`/`ghost_limit`, or promoted working-set pages (PostgreSQL
    /// `BAS_BULKREAD`).
    pub fn admit_and_insert_with_budget(
        &self,
        key: Key,
        buffer: Arc<Buffer>,
        window: usize,
        ghost_window: usize,
        hint: ReadHint,
    ) -> bool {
        // A miss refused here inserts nothing, so it reads a following pool's limit as an insert
        // does: a full pool refusing misses still sees its limit fall (AC-MB.1.1).
        self.follow_limit();
        let Some(cell) = self.shard(key.file, key.page) else {
            return false;
        };
        let need = buffer.len();
        let page = (key.file, key.page);
        let mut shard = cell.shard.write();
        if let Some(entry) = shard.map.get(&key) {
            entry.mark_hit();
            shard.ghosts.remove(&page);
            shard.evicted_ghosts.remove(&page);
            return false;
        }
        let (limit, most) = (self.shard_effective_limit(), self.shard_byte_limit());
        if limit == 0 {
            shard.ws_cap = 0;
            shard.trim_ghosts(0);
            shard.compact_sparse();
            return false;
        }
        shard.ws_cap = shard.ws_cap.min(limit);
        if need > most {
            shard.trim_ghosts(limit);
            shard.compact_sparse();
            return false;
        }
        // On trial at most what the shard may keep: a key past that would hold no image.
        let trial_limit = window.div_ceil(SHARDS).max(1).min(limit);
        if hint == ReadHint::Normal {
            if ghost_window > 0 {
                shard.record_file_ghost_limit(key.file, ghost_window.div_ceil(SHARDS));
            }
            let ghost_bound = shard.ghost_bound_for(limit);
            let keeps = shard.keeps_page(page);
            if !keeps && shard.evicted_ghosts.remove(&page) {
                shard.ghosts.remove(&page);
                let promoted_est = shard.map.len().saturating_sub(shard.trial.len());
                shard.ws_cap = shard
                    .ws_cap
                    .max(trial_limit)
                    .max(promoted_est)
                    .saturating_add(1)
                    .min(limit);
                if !Self::evict_to(&mut shard, need, most) {
                    shard.trim_ghosts(limit);
                    shard.compact_sparse();
                    return false;
                }
                if shard.map.len() >= limit
                    && (!Self::victim(&mut shard) || shard.map.len() >= limit)
                {
                    shard.trim_ghosts(limit);
                    shard.compact_sparse();
                    return false;
                }
                let kept =
                    shard.insert_entry(key, buffer, self.per_shard, EntryPlacement::PromotedHot);
                shard.trim_ghosts(limit);
                shard.compact_sparse();
                return kept;
            }
            if shard.ghosts.remove(&page) || keeps {
                shard.evicted_ghosts.remove(&page);
                let ws_target = shard.ws_cap.max(trial_limit).min(limit);
                if shard.map.len().saturating_sub(shard.trial.len()) >= ws_target {
                    let _ = Self::working_set_evict_one(&mut shard, ghost_bound);
                    let ws_target = shard.ws_cap.max(trial_limit).min(limit);
                    if shard.map.len().saturating_sub(shard.trial.len()) >= ws_target {
                        let _ = Self::working_set_evict_one(&mut shard, ghost_bound);
                    }
                }
                if !Self::evict_to(&mut shard, need, most) {
                    shard.trim_ghosts(limit);
                    shard.compact_sparse();
                    return false;
                }
                if shard.map.len() >= limit
                    && (!Self::victim(&mut shard) || shard.map.len() >= limit)
                {
                    shard.trim_ghosts(limit);
                    shard.compact_sparse();
                    return false;
                }
                let kept =
                    shard.insert_entry(key, buffer, self.per_shard, EntryPlacement::PromotedHot);
                shard.trim_ghosts(limit);
                shard.compact_sparse();
                return kept;
            }
        }
        let allow_ghosts = hint == ReadHint::Normal;
        let ghost_bound = shard.ghost_bound_for(limit);
        // 1 replacement + at most 1 contraction step: minimal integer step that strictly shrinks
        // an oversized trial window while keeping lock hold time O(1) per miss.
        let mut trial_steps: usize = 2;
        let mut promoted_popped: usize = 0;
        if !shard.has_room(need, limit, most) && shard.trial.len() > trial_limit {
            let (popped, graduated) =
                shard.drain_trial_excess(trial_limit, trial_steps, allow_ghosts, ghost_bound);
            trial_steps = trial_steps.saturating_sub(popped);
            promoted_popped = promoted_popped.saturating_add(graduated);
        }
        if !shard.has_room(need, limit, most) {
            if allow_ghosts {
                shard.leave_ghost(page, ghost_bound);
            }
            shard.trim_ghosts(limit);
            shard.compact_sparse();
            return false;
        }
        let placement = if hint == ReadHint::Scan {
            EntryPlacement::ScanTrial
        } else {
            EntryPlacement::Trial
        };
        if !shard.insert_entry(key, buffer, self.per_shard, placement) {
            shard.trim_ghosts(limit);
            shard.compact_sparse();
            return false;
        }
        shard.trial.push_back_unique(key);
        let (_, graduated) =
            shard.drain_trial_excess(trial_limit, trial_steps, allow_ghosts, ghost_bound);
        promoted_popped = promoted_popped.saturating_add(graduated);
        if hint == ReadHint::Normal {
            if promoted_popped > 0 {
                for _ in 0..promoted_popped {
                    let ws_target = shard.ws_cap.max(trial_limit).min(limit);
                    if shard.map.len().saturating_sub(shard.trial.len()) <= ws_target {
                        break;
                    }
                    if !Self::working_set_evict_one(&mut shard, ghost_bound) {
                        break;
                    }
                }
            } else {
                let ws_target = shard.ws_cap.max(trial_limit).min(limit);
                if shard.map.len().saturating_sub(shard.trial.len()) > ws_target {
                    Self::working_set_age_step(&mut shard, ghost_bound);
                }
            }
        }
        shard.trim_ghosts(limit);
        shard.compact_sparse();
        true
    }

    /// The image of `key`, if one is kept, as a buffer of its own (`copy_into`'s lookup).
    #[cfg(test)]
    pub fn get(&self, key: &Key) -> Option<Arc<Buffer>> {
        let mut image = vec![0u8; 4096];
        self.copy_into(key, &mut image)
            .then(|| Arc::new(Buffer::new(image)))
    }

    /// What a shard keeps while pages are charged: its slice of the bound less its slice of the
    /// charge, never under one (a charge leaves a page a shard; `charge`).
    fn shard_limit(&self) -> usize {
        self.per_shard
            .saturating_sub(self.charged().div_ceil(SHARDS))
            .max(1)
    }

    /// The bytes a shard keeps: its slice of what the pool keeps now less the charges, each
    /// charged page [`PAGE_UNIT`] bytes.
    fn shard_byte_limit(&self) -> usize {
        self.byte_limit()
            .saturating_sub(self.charged().saturating_mul(PAGE_UNIT))
            .checked_div(SHARDS)
            .unwrap_or(0)
    }

    /// Live per-shard page ceiling: static `shard_limit()` capped by whole [`PAGE_UNIT`] pages
    /// fitting in the live `shard_byte_limit()` (`0` when less than one [`PAGE_UNIT`] per shard
    /// remains).
    #[inline]
    fn shard_effective_limit(&self) -> usize {
        self.shard_limit()
            .min(self.shard_byte_limit().checked_div(PAGE_UNIT).unwrap_or(0))
    }

    /// Evicts by CLOCK from `shard` until an image of `need` bytes fits under `most` beside what
    /// it keeps, evicting at most every image it keeps: whether it fits.
    fn evict_to(shard: &mut Shard, need: usize, most: usize) -> bool {
        let fits = |shard: &Shard| {
            shard
                .bytes
                .checked_add(need)
                .is_some_and(|after| after <= most)
        };
        for _ in 0..shard.map.len() {
            if fits(shard) {
                return true;
            }
            if !Self::victim(shard) {
                break;
            }
        }
        fits(shard)
    }

    /// Keeps `buffer` as the image of `key`, evicting by CLOCK until it fits its shard's slice of
    /// the pages and of the bytes. An image already kept under `key` stays (both are the same
    /// committed bytes); one larger than its shard's byte slice is not kept.
    pub fn insert(&self, key: Key, buffer: Arc<Buffer>) {
        self.follow_limit();
        let Some(cell) = self.shard(key.file, key.page) else {
            return;
        };
        let need = buffer.len();
        let page = (key.file, key.page);
        let mut shard = cell.shard.write();
        if let Some(entry) = shard.map.get(&key) {
            entry.mark_hit();
            shard.ghosts.remove(&page);
            shard.evicted_ghosts.remove(&page);
            return;
        }
        let (limit, most) = (self.shard_effective_limit(), self.shard_byte_limit());
        if limit == 0 {
            shard.ws_cap = 0;
            shard.trim_ghosts(0);
            shard.compact_sparse();
            return;
        }
        shard.ws_cap = shard.ws_cap.min(limit);
        if need > most || !Self::evict_to(&mut shard, need, most) {
            shard.trim_ghosts(limit);
            shard.compact_sparse();
            return;
        }
        if shard.map.len() >= limit && (!Self::victim(&mut shard) || shard.map.len() >= limit) {
            shard.trim_ghosts(limit);
            shard.compact_sparse();
            return;
        }
        if shard.insert_entry(key, buffer, self.per_shard, EntryPlacement::PromotedCold) {
            shard.ghosts.remove(&page);
            shard.evicted_ghosts.remove(&page);
        }
        shard.trim_ghosts(limit);
        shard.compact_sparse();
    }

    /// Evicts by CLOCK the first image the hand meets not read since it last passed, its slot kept
    /// for the next image (two turns at most; empty slots passed): whether one was evicted.
    fn victim(shard: &mut Shard) -> bool {
        let len = shard.ring.len();
        for _ in 0..len.saturating_mul(2) {
            let at = shard.hand;
            shard.hand = match at.checked_add(1) {
                Some(next) if next < len => next,
                _ => 0,
            };
            let key = match shard.ring.get(at) {
                Some(Some(key)) => *key,
                Some(None) => continue,
                None => return false,
            };
            match shard.map.get(&key) {
                Some(entry) if entry.clock_second_chance() => {}
                _ => {
                    Self::remove(shard, &key);
                    return true;
                }
            }
        }
        false
    }

    /// Evicts every cached version of `(file, page)` strictly superseded by committed WAL version
    /// `(generation, frame)` — older WAL frames (by RFC 1982 generation order and frame number)
    /// and the database-file version — and clears any matching entries from the optimistic front.
    /// Snapshot-safe unconditionally because `SharedPages` is a pure read-through cache and WAL
    /// read-marks pin superseded versions on disk for any active older snapshot.
    pub fn supersede_frame(&self, file: u64, page: u64, generation: u32, frame: u64) {
        let _ = self.supersede_frame_inner(file, page, generation, frame, None);
    }

    /// Evicts every cached version of `(file, page)` strictly superseded by committed WAL version
    /// `(generation, frame)` and, when at least one resident non-scan entry was superseded and
    /// fits live shard limits without eviction, inserts `buffer` in place under the same shard
    /// write lock (zero cold-page insertion per Decision 27; zero net cache growth).
    ///
    /// Returns `true` iff `buffer` itself was retained by the pool (so the caller must mark its
    /// page `shared` and tag `(generation, frame)`).
    pub fn supersede_and_refresh_frame(
        &self,
        file: u64,
        page: u64,
        generation: u32,
        frame: u64,
        buffer: &Arc<Buffer>,
    ) -> bool {
        self.supersede_frame_inner(file, page, generation, frame, Some(buffer))
    }

    fn supersede_frame_inner(
        &self,
        file: u64,
        page: u64,
        generation: u32,
        frame: u64,
        refresh: Option<&Arc<Buffer>>,
    ) -> bool {
        let Some(cell) = self.shard(file, page) else {
            return false;
        };
        let target = (generation, frame);
        let mut evicted_frames: Vec<(u32, u64)> = Vec::new();
        let file_key = Key {
            file,
            page,
            version: Version::File,
        };
        let mut shard = cell.shard.write();
        if shard.map.is_empty() {
            shard.compact_sparse();
            return false;
        }
        if let Some(frames) = shard.latest_frame.get(&(file, page)) {
            frames.collect_older(target, &mut evicted_frames);
        }
        let mut superseded = false;
        let mut was_promoted = false;
        let mut was_normal_trial = false;
        for &(old_gen, old_frame) in &evicted_frames {
            let old_key = Key {
                file,
                page,
                version: Version::Frame {
                    generation: old_gen,
                    frame: old_frame,
                },
            };
            if let Some(entry) = shard.map.get(&old_key) {
                if !entry.is_on_trial() {
                    was_promoted = true;
                } else if entry.leaves_ghost_on_trial_evict() {
                    was_normal_trial = true;
                }
            }
            if Self::remove(&mut shard, &old_key) {
                superseded = true;
                if let Some(front) = self.front_made() {
                    front.forget(&old_key);
                }
            }
        }
        if let Some(entry) = shard.map.get(&file_key) {
            if !entry.is_on_trial() {
                was_promoted = true;
            } else if entry.leaves_ghost_on_trial_evict() {
                was_normal_trial = true;
            }
        }
        if Self::remove(&mut shard, &file_key) {
            superseded = true;
            if let Some(front) = self.front_made() {
                front.forget(&file_key);
            }
        }
        let (limit, most) = (self.shard_effective_limit(), self.shard_byte_limit());
        if let Some(buffer) = refresh {
            let new_key = Key {
                file,
                page,
                version: Version::Frame { generation, frame },
            };
            if let Some(entry) = shard.map.get(&new_key) {
                entry.mark_hit();
                shard.ghosts.remove(&(file, page));
                shard.evicted_ghosts.remove(&(file, page));
                shard.ws_cap = shard.ws_cap.min(limit);
                shard.trim_ghosts(limit);
                shard.compact_sparse();
                return false;
            }
            if !superseded {
                shard.compact_sparse();
                return false;
            }
            shard.ws_cap = shard.ws_cap.min(limit);
            if !was_promoted && !was_normal_trial {
                shard.trim_ghosts(limit);
                shard.compact_sparse();
                return false;
            }
            if !buffer.is_empty() && limit > 0 && shard.has_room(buffer.len(), limit, most) {
                let placement = if was_promoted {
                    EntryPlacement::PromotedHot
                } else {
                    EntryPlacement::Trial
                };
                if shard.insert_entry(new_key, Arc::clone(buffer), self.per_shard, placement) {
                    if placement == EntryPlacement::Trial {
                        shard.trial.push_back_unique(new_key);
                    }
                    shard.ghosts.remove(&(file, page));
                    shard.evicted_ghosts.remove(&(file, page));
                    if let Some(front) = self.front_made() {
                        front.offer(&new_key, buffer.as_slice());
                    }
                    shard.trim_ghosts(limit);
                    shard.compact_sparse();
                    return true;
                }
            }
        } else if !superseded {
            shard.compact_sparse();
            return false;
        } else {
            shard.ws_cap = shard.ws_cap.min(limit);
        }
        // A page whose kept image a newer version replaced was in use: leave a `B1` ghost (never
        // `B2`) so its new version re-admits on its first miss (`admit_and_insert`).
        let bound = shard.ghost_bound_for(limit);
        shard.leave_ghost((file, page), bound);
        shard.trim_ghosts(limit);
        shard.compact_sparse();
        false
    }

    /// Drops every cached WAL frame of `file` at or below `max_frame` in `generation` (plus any
    /// frame from a strictly older generation): called once a checkpoint publishes backfill so
    /// frames now served as [`Version::File`] do not remain pinned beside file images.
    pub fn forget_frames_upto(&self, file: u64, generation: u32, max_frame: u64) {
        let mut gone: Vec<Key> = Vec::new();
        let mut versions: Vec<(u32, u64)> = Vec::new();
        for cell in &self.shards {
            let mut shard = cell.shard.write();
            gone.clear();
            for (&(f_id, page), frames) in &shard.latest_frame {
                if f_id != file {
                    continue;
                }
                versions.clear();
                frames.collect_where(
                    |(g, fr)| {
                        (g == generation && fr <= max_frame) || generation_is_older(g, generation)
                    },
                    &mut versions,
                );
                for &(g, fr) in &versions {
                    gone.push(Key {
                        file,
                        page,
                        version: Version::Frame {
                            generation: g,
                            frame: fr,
                        },
                    });
                }
            }
            for key in &gone {
                Self::remove(&mut shard, key);
            }
            if !gone.is_empty() {
                shard.trim_ghosts(self.shard_effective_limit());
            }
            shard.compact_sparse();
        }
        if let Some(front) = self.front_made() {
            front.forget_where(|key| {
                key.file == file
                    && matches!(
                        key.version,
                        Version::Frame {
                            generation: g,
                            frame: fr,
                        } if (g == generation && fr <= max_frame)
                            || generation_is_older(g, generation)
                    )
            });
        }
    }

    /// Drops every cached WAL frame of `file` whose generation strictly precedes `keep_from`
    /// under RFC 1982 serial number arithmetic (`HALF_GENERATION = 0x8000_0000`).
    pub fn forget_older_generations(&self, file: u64, keep_from: u32) {
        let mut gone: Vec<Key> = Vec::new();
        let mut versions: Vec<(u32, u64)> = Vec::new();
        for cell in &self.shards {
            let mut shard = cell.shard.write();
            gone.clear();
            for (&(f_id, page), frames) in &shard.latest_frame {
                if f_id != file {
                    continue;
                }
                versions.clear();
                frames.collect_where(|(g, _)| generation_is_older(g, keep_from), &mut versions);
                for &(g, fr) in &versions {
                    gone.push(Key {
                        file,
                        page,
                        version: Version::Frame {
                            generation: g,
                            frame: fr,
                        },
                    });
                }
            }
            for key in &gone {
                Self::remove(&mut shard, key);
            }
            if !gone.is_empty() {
                shard.trim_ghosts(self.shard_effective_limit());
            }
            shard.compact_sparse();
        }
        if let Some(front) = self.front_made() {
            front.forget_where(|key| {
                key.file == file
                    && matches!(
                        key.version,
                        Version::Frame { generation, .. } if generation_is_older(generation, keep_from)
                    )
            });
        }
    }

    /// Drops `key`'s cached image (and any matching entry in the optimistic front), if kept.
    pub fn forget_key(&self, key: &Key) {
        if let Some(cell) = self.shard(key.file, key.page) {
            let mut shard = cell.shard.write();
            if Self::remove(&mut shard, key) {
                shard.trim_ghosts(self.shard_effective_limit());
            }
            if let Some(front) = self.front_made() {
                front.forget(key);
            }
            shard.compact_sparse();
        }
    }

    /// Drops `file`'s database file version of `page`: done before the file's page is written.
    pub fn forget_file_page(&self, file: u64, page: u64) {
        self.forget_key(&Key {
            file,
            page,
            version: Version::File,
        });
    }

    /// Drops `key`'s image from `shard`, if kept: its bytes from the shard's count, its frame
    /// tracking entry, its trial entry, and its ring slot emptied and kept for the next image
    /// (`Shard::free_slots`).
    fn remove(shard: &mut Shard, key: &Key) -> bool {
        let Some(entry) = shard.map.remove(key) else {
            return false;
        };
        shard.bytes = shard.bytes.saturating_sub(entry.buffer.len());
        shard.trial.remove(key);
        if let Version::Frame { generation, frame } = key.version {
            let empty = shard
                .latest_frame
                .get_mut(&(key.file, key.page))
                .is_some_and(|frames| frames.remove((generation, frame)));
            if empty {
                shard.latest_frame.remove(&(key.file, key.page));
            }
        }
        if shard
            .ring
            .get_mut(entry.at)
            .and_then(Option::take)
            .is_some()
        {
            shard.free_slots.push(entry.at);
        }
        true
    }

    /// Drops every database file version of `file`'s pages and clears `file`'s ghosts: done before
    /// the file is cut. Keeps `file`'s `file_ghost_limits` entry while the file remains open.
    pub fn forget_file(&self, file: u64) {
        self.forget_where(file, false, |key| {
            key.file == file && key.version == Version::File
        });
    }

    /// Drops every image of `file`'s pages, at every version, plus its trial keys, ghosts, and
    /// `file_ghost_limits` entry: done when the file leaves the pool (its database closed) or is
    /// externally restored, so a pool that outlives its databases keeps none of theirs.
    pub fn forget_all(&self, file: u64) {
        self.forget_where(file, true, |key| key.file == file);
    }

    /// Drops every image whose key `matches`, clears `file`'s ghosts (and removes `file` from
    /// `file_ghost_limits` when `drop_file_ghost_limit` is set), and trims remaining ghosts to the
    /// shard's updated live bound, locking every shard unconditionally.
    fn forget_where(&self, file: u64, drop_file_ghost_limit: bool, matches: impl Fn(&Key) -> bool) {
        for cell in &self.shards {
            let mut shard = cell.shard.write();
            let gone: Vec<Key> = shard
                .map
                .keys()
                .filter(|key| matches(key))
                .copied()
                .collect();
            for key in gone {
                Self::remove(&mut shard, &key);
            }
            if shard.trial.is_empty() {
                shard.trial.clear_and_shrink();
            }
            shard.ghosts.remove_where(|(f_id, _)| f_id == file);
            shard.evicted_ghosts.remove_where(|(f_id, _)| f_id == file);
            if drop_file_ghost_limit {
                shard.remove_file_ghost_limit(file);
            }
            if shard.map.is_empty() && shard.ghosts.is_empty() && shard.evicted_ghosts.is_empty() {
                shard.ws_cap = 0;
                shard.file_ghost_limits.clear();
                shard.file_ghost_limits.shrink_to_fit();
                shard.ghost_limit = 0;
            }
            shard.trim_ghosts(self.shard_effective_limit());
            if shard.ghosts.is_empty() {
                shard.ghosts.clear_and_shrink();
            }
            if shard.evicted_ghosts.is_empty() {
                shard.evicted_ghosts.clear_and_shrink();
            }
            shard.compact_sparse();
        }
        if let Some(front) = self.front_made() {
            front.forget_where(&matches);
        }
    }

    /// Pages it keeps at most.
    pub fn capacity(&self) -> usize {
        self.per_shard.saturating_mul(SHARDS)
    }

    /// Live page capacity for images of `page_bytes` bytes, derived from the pool's current byte
    /// limit and capped by [`Self::capacity`].
    pub fn page_budget(&self, page_bytes: usize) -> usize {
        self.byte_limit()
            .checked_div(page_bytes)
            .unwrap_or(0)
            .min(self.capacity())
    }

    /// Images kept now.
    pub fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|cell| cell.shard.read().map.len())
            .fold(0usize, usize::saturating_add)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Lookups and additions so far, summed across counter stripes and shards.
    pub fn counts(&self) -> Counts {
        let front_hits = self.front_made().map_or(0, Frames::hits);
        let (hits, misses) =
            self.counts
                .iter()
                .fold((front_hits, 0u64), |(hits, misses), stripe| {
                    (
                        hits.wrapping_add(stripe.hits.load(Ordering::Relaxed)),
                        misses.wrapping_add(stripe.misses.load(Ordering::Relaxed)),
                    )
                });
        let added = self
            .shards
            .iter()
            .fold(0u64, |sum, cell| sum.wrapping_add(cell.shard.read().added));
        Counts {
            hits,
            misses,
            added,
        }
    }
}

/// One database file's place in a pool of shared pages: the pool, and the file's number in it.
/// Every key the file's pages take is made here, so none lacks the file's number. Its handles share
/// one membership: when the last goes (the database closed), the file's pages leave the pool.
#[derive(Clone)]
pub struct SharedFile {
    member: Arc<Member>,
}

/// Non-owning handle to a [`SharedFile`] for WAL generation purges: avoids holding `Member` alive
/// between purges.
#[derive(Clone)]
pub(crate) struct WeakSharedFile {
    member: Weak<Member>,
}

impl WeakSharedFile {
    pub(crate) fn upgrade(&self) -> Option<SharedFile> {
        self.member.upgrade().map(|member| SharedFile { member })
    }
}

/// A file's place in a pool, held while any handle on it is.
struct Member {
    pages: Arc<SharedPages>,
    file: u64,
}

impl Drop for Member {
    fn drop(&mut self) {
        self.pages.forget_all(self.file);
    }
}

impl SharedFile {
    /// Joins `pages` as a file of its own.
    pub fn join(pages: Arc<SharedPages>) -> Self {
        let file = pages.join();
        Self {
            member: Arc::new(Member { pages, file }),
        }
    }

    pub(crate) fn downgrade(&self) -> WeakSharedFile {
        WeakSharedFile {
            member: Arc::downgrade(&self.member),
        }
    }

    /// The pool.
    pub fn pages(&self) -> &Arc<SharedPages> {
        &self.member.pages
    }

    /// The key of this file's `page` at `version`.
    pub fn key(&self, page: u64, version: Version) -> Key {
        Key {
            file: self.member.file,
            page,
            version,
        }
    }

    /// Evicts cached versions of `page` superseded by committed WAL version `(generation, frame)`.
    pub fn supersede_frame(&self, page: u64, generation: u32, frame: u64) {
        self.member
            .pages
            .supersede_frame(self.member.file, page, generation, frame);
    }

    /// Evicts cached versions of `page` superseded by committed WAL version `(generation, frame)`
    /// and refreshes `buffer` in place when an older non-scan image was resident.
    pub fn supersede_and_refresh_frame(
        &self,
        page: u64,
        generation: u32,
        frame: u64,
        buffer: &Arc<Buffer>,
    ) -> bool {
        self.member.pages.supersede_and_refresh_frame(
            self.member.file,
            page,
            generation,
            frame,
            buffer,
        )
    }

    /// Drops cached WAL frames of this file backfilled up to `max_frame` in `generation`.
    pub fn forget_frames_upto(&self, generation: u32, max_frame: u64) {
        self.member
            .pages
            .forget_frames_upto(self.member.file, generation, max_frame);
    }

    /// Drops cached WAL frames of this file from generations strictly older than `keep_from`.
    pub fn forget_older_generations(&self, keep_from: u32) {
        self.member
            .pages
            .forget_older_generations(self.member.file, keep_from);
    }

    /// Drops this file's database file version of `page`.
    pub fn forget_page(&self, page: u64) {
        self.member.pages.forget_file_page(self.member.file, page);
    }

    /// Drops every database file version of this file's pages.
    pub fn forget_file(&self) {
        self.member.pages.forget_file(self.member.file);
    }

    /// Drops every image of this file's pages, at every version: done when the database's files
    /// are replaced under it (`Database::reload_wal_after_external_restore`), whose pages and log
    /// frames may take the keys of images kept from before.
    pub fn forget_all(&self) {
        self.member.pages.forget_all(self.member.file);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn buffer(byte: u8) -> Arc<Buffer> {
        Arc::new(Buffer::new(vec![byte; 4096]))
    }

    fn file(page: u64) -> Key {
        Key {
            file: 0,
            page,
            version: Version::File,
        }
    }

    fn frame(page: u64, generation: u32, frame: u64) -> Key {
        Key {
            file: 0,
            page,
            version: Version::Frame { generation, frame },
        }
    }

    /// Do: keep a page's file image and two frame images. Expect: each found under its own
    /// version only, the same buffer as kept, and a frame of another generation not found.
    #[test]
    fn each_version_is_found_under_its_own_key() {
        let shared = SharedPages::new(1024);
        shared.insert(file(7), buffer(1));
        shared.insert(frame(7, 1, 10), buffer(2));
        shared.insert(frame(7, 1, 12), buffer(3));
        assert_eq!(shared.get(&file(7)).unwrap().as_slice()[0], 1);
        assert_eq!(shared.get(&frame(7, 1, 10)).unwrap().as_slice()[0], 2);
        assert_eq!(shared.get(&frame(7, 1, 12)).unwrap().as_slice()[0], 3);
        assert!(
            shared.get(&frame(7, 2, 10)).is_none(),
            "another generation's frame 10"
        );
        assert!(shared.get(&file(8)).is_none());
        assert_eq!(
            shared.counts(),
            Counts {
                hits: 3,
                misses: 2,
                added: 3
            }
        );
    }

    /// Do: forget a page's file version, then every file version. Expect: frame images stay.
    #[test]
    fn a_file_write_forgets_the_file_version_alone() {
        let shared = SharedPages::new(1024);
        for page in 1..=5 {
            shared.insert(file(page), buffer(1));
            shared.insert(frame(page, 1, page), buffer(2));
        }
        shared.forget_file_page(0, 3);
        assert!(shared.get(&file(3)).is_none());
        assert!(shared.get(&file(4)).is_some());
        assert!(shared.get(&frame(3, 1, 3)).is_some());
        shared.forget_file(0);
        assert!((1..=5).all(|page| shared.get(&file(page)).is_none()));
        assert!((1..=5).all(|page| shared.get(&frame(page, 1, page)).is_some()));
    }

    /// Do: add twice the bound's pages, reading a few of the first ones as they go. Expect: never
    /// more than the bound kept, and the pages read again kept over those read once.
    #[test]
    fn past_its_bound_it_evicts_by_clock() {
        let bound = SHARDS * 4;
        let shared = SharedPages::new(bound);
        let hot: Vec<u64> = (0..SHARDS as u64).collect();
        for page in 0..(bound as u64 * 2) {
            shared.insert(file(page), buffer(0));
            for &h in &hot {
                let _ = shared.get(&file(h));
            }
        }
        assert!(shared.len() <= bound, "{} kept", shared.len());
        assert!(
            hot.iter().all(|&h| shared.get(&file(h)).is_some()),
            "the pages read again stay"
        );
    }

    /// Do: two files join one pool and keep the same page at the same versions; forget one
    /// file's page, then its whole file. Expect: each finds its own image alone, and forgetting
    /// one file's versions leaves the other's (decision 20: one budget for many databases).
    #[test]
    fn files_sharing_a_pool_keep_their_pages_apart() {
        let pool = Arc::new(SharedPages::new(1024));
        let a = SharedFile::join(pool.clone());
        let b = SharedFile::join(pool.clone());
        assert_ne!(a.key(7, Version::File), b.key(7, Version::File));
        for (shared, byte) in [(&a, 1), (&b, 2)] {
            pool.insert(shared.key(7, Version::File), buffer(byte));
            let at = Version::Frame {
                generation: 1,
                frame: 3,
            };
            pool.insert(shared.key(7, at), buffer(byte + 10));
        }
        assert_eq!(pool.get(&a.key(7, Version::File)).unwrap().as_slice()[0], 1);
        assert_eq!(pool.get(&b.key(7, Version::File)).unwrap().as_slice()[0], 2);
        a.forget_page(7);
        assert!(pool.get(&a.key(7, Version::File)).is_none());
        assert!(pool.get(&b.key(7, Version::File)).is_some());
        pool.insert(a.key(8, Version::File), buffer(3));
        a.forget_file();
        assert!(pool.get(&a.key(8, Version::File)).is_none());
        assert!(pool.get(&b.key(7, Version::File)).is_some());
        let frame = Version::Frame {
            generation: 1,
            frame: 3,
        };
        assert_eq!(pool.get(&a.key(7, frame)).unwrap().as_slice()[0], 11);
        assert_eq!(pool.get(&b.key(7, frame)).unwrap().as_slice()[0], 12);
    }

    /// Do: keep an image, look it up into a buffer of its size and into a smaller one. Expect: the
    /// first gets the image's bytes and counts a hit, with no new holder of the pool's buffer; the
    /// second gets nothing and counts a miss (decision 29: a lookup copies the image out).
    #[test]
    fn a_lookup_copies_the_image_out_and_holds_nothing() {
        let pool = SharedPages::new(1024);
        let kept = buffer(7);
        pool.insert(file(3), kept.clone());
        let holders = Arc::strong_count(&kept);
        let mut dest = vec![0u8; 4096];
        assert!(pool.copy_into(&file(3), &mut dest));
        assert!(dest.iter().all(|&b| b == 7));
        assert_eq!(Arc::strong_count(&kept), holders);
        let mut small = vec![0u8; 512];
        assert!(!pool.copy_into(&file(3), &mut small));
        assert_eq!(
            pool.counts(),
            Counts {
                hits: 1,
                misses: 1,
                added: 1
            }
        );
    }

    /// Do: two files join one pool and keep pages at both versions; drop one of the first file's
    /// two handles, then the other. Expect: its pages stay while a handle is left and all go with
    /// the last, the second file's untouched (decision 26: a process's pool outlives its databases
    /// and keeps none of a closed one's pages).
    #[test]
    fn a_file_that_leaves_the_pool_takes_its_pages_with_it() {
        let pool = Arc::new(SharedPages::new(1024));
        let a = SharedFile::join(pool.clone());
        let b = SharedFile::join(pool.clone());
        let at = Version::Frame {
            generation: 2,
            frame: 9,
        };
        for page in 1..=20 {
            pool.insert(a.key(page, Version::File), buffer(1));
            pool.insert(a.key(page, at), buffer(2));
            pool.insert(b.key(page, Version::File), buffer(3));
        }
        let (a_key, a_frame, b_key) = (
            a.key(5, Version::File),
            a.key(5, at),
            b.key(5, Version::File),
        );
        let other_handle = a.clone();
        drop(a);
        assert!(pool.get(&a_key).is_some(), "a handle is left");
        drop(other_handle);
        assert!(pool.get(&a_key).is_none());
        assert!(pool.get(&a_frame).is_none());
        assert_eq!(pool.len(), 20, "the second file's pages alone");
        assert_eq!(pool.get(&b_key).unwrap().as_slice()[0], 3);
        drop(b);
        assert!(pool.is_empty());
    }

    /// Amphora's replication.md, "A replica's local readers bounded by derivation" (AC-T1.10.L2):
    /// what is charged to a pool's budget it doesn't keep. Do: a pool of 256 pages (4 a shard)
    /// charged 128, then 256 pages inserted; a charge past what is left asked; the rest charged,
    /// and 256 more inserted; the charges given back and 256 more inserted. Expect: at most 128
    /// kept while 128 are charged; a charge leaving less than a page a shard refused, charging
    /// nothing; a page a shard kept at the most charge; 256 kept once it is given back.
    /// AUDIT 2.3: page 1 of 64 databases sharing a pool falls on 64 shards, not one, and one
    /// file's run of 64 pages still falls on every shard once.
    #[test]
    fn audit_2_3_first_pages_of_files_fall_on_their_own_shards() {
        let pool = SharedPages::new(256);
        let mut distinct: Vec<*const ShardCell> = (0..SHARDS_U64)
            .map(|file| std::ptr::from_ref(pool.shard(file, 1).unwrap()))
            .collect();
        distinct.sort_unstable();
        distinct.dedup();
        assert_eq!(distinct.len(), SHARDS);
        let mut run: Vec<*const ShardCell> = (1..=SHARDS_U64)
            .map(|page| std::ptr::from_ref(pool.shard(7, page).unwrap()))
            .collect();
        run.sort_unstable();
        run.dedup();
        assert_eq!(run.len(), SHARDS);
    }

    #[test]
    fn a_charge_shrinks_what_the_pool_keeps() {
        let pool = Arc::new(SharedPages::new(256));
        let charge = pool.charge(128).unwrap();
        for page in 1..=256 {
            pool.insert(file(page), buffer(1));
        }
        assert!(pool.len() <= 128, "{} kept beside 128 charged", pool.len());
        assert!(pool.charge(65).is_none());
        assert_eq!(pool.charged(), 128);
        let rest = pool.charge(64).unwrap();
        assert_eq!(pool.charged(), 192);
        for page in 1001..=1256 {
            pool.insert(file(page), buffer(3));
        }
        assert!(pool.len() <= 64, "{} kept at the most charge", pool.len());
        drop((charge, rest));
        assert_eq!(pool.charged(), 0);
        for page in 257..=512 {
            pool.insert(file(page), buffer(2));
        }
        assert_eq!(pool.len(), 256);
    }

    const KIB: usize = 1024;
    const MIB: usize = 1024 * KIB;

    fn image(bytes: usize, byte: u8) -> Arc<Buffer> {
        Arc::new(Buffer::new(vec![byte; bytes]))
    }

    /// Every shard's count of bytes is its images' bytes and within its byte slice, its ring's
    /// slots are its images' and its free list's (each free slot empty), no more than its live
    /// share of the pages, every image sits in the ring slot it names, `latest_frame` matches
    /// cached `Version::Frame` keys 1-to-1, `trial` holds only resident unique keys within
    /// `map.len()`, `ghost_limit` equals `max(file_ghost_limits)`, and disjoint `B1`/`B2` stay
    /// within the joint ARC bound `ghost_bound_for(effective_limit)`.
    fn assert_shard_invariants(pool: &SharedPages) {
        let effective_limit = pool.shard_effective_limit();
        let most = pool.shard_byte_limit();
        for cell in &pool.shards {
            let shard = cell.shard.read();
            let bytes: usize = shard.map.values().map(|entry| entry.buffer.len()).sum();
            assert_eq!(shard.bytes, bytes, "a shard's count of its bytes");
            assert!(shard.bytes <= most, "{} bytes over {most}", shard.bytes);
            assert!(
                shard.map.len() <= effective_limit,
                "{} images over shard_effective_limit {effective_limit}",
                shard.map.len()
            );
            assert_eq!(shard.map.len() + shard.free_slots.len(), shard.ring.len());
            assert!(shard.ring.len() <= pool.per_shard);
            if shard.map.is_empty() {
                assert!(shard.ring.is_empty(), "empty shard must clear ring");
                assert!(
                    shard.free_slots.is_empty(),
                    "empty shard must clear free_slots"
                );
                assert_eq!(shard.hand, 0, "empty shard must reset CLOCK hand");
                assert!(shard.trial.is_empty(), "empty shard must have empty trial");
            }
            let mut frame_keys = 0usize;
            for (key, entry) in &shard.map {
                assert_eq!(shard.ring.get(entry.at), Some(&Some(*key)));
                if let Version::Frame { .. } = key.version {
                    frame_keys += 1;
                }
            }
            for frames in shard.latest_frame.values() {
                if let PageFrames::Many(set) = frames {
                    assert!(
                        set.len() >= 2,
                        "PageFrames::Many must demote to One when fewer than 2 versions remain"
                    );
                }
            }
            let tracked_frames: usize = shard.latest_frame.values().map(PageFrames::len).sum();
            assert_eq!(
                tracked_frames, frame_keys,
                "latest_frame tracking must match cached Version::Frame keys 1-to-1"
            );
            for at in &shard.free_slots {
                assert_eq!(shard.ring.get(*at), Some(&None), "a free slot holds no key");
            }
            shard.trial.assert_invariants();
            assert!(
                shard.trial.len() <= shard.map.len(),
                "trial ({}) exceeds resident map ({})",
                shard.trial.len(),
                shard.map.len()
            );
            for key in shard.trial.iter() {
                assert!(
                    shard.map.contains_key(key),
                    "trial key {key:?} is not resident in shard.map"
                );
            }
            shard.ghosts.assert_invariants();
            shard.evicted_ghosts.assert_invariants();
            assert!(
                shard.ws_cap <= effective_limit,
                "ws_cap ({}) exceeds shard_effective_limit ({effective_limit})",
                shard.ws_cap
            );
            let expected_ghost_limit = shard.file_ghost_limits.values().copied().max().unwrap_or(0);
            assert_eq!(
                shard.ghost_limit, expected_ghost_limit,
                "ghost_limit ({}) disagrees with file_ghost_limits max ({expected_ghost_limit})",
                shard.ghost_limit
            );
            let ghost_bound = shard.ghost_bound_for(effective_limit);
            let ghost_total = shard.ghosts.len() + shard.evicted_ghosts.len();
            assert!(
                ghost_total <= ghost_bound,
                "joint ghosts |B1|+|B2| ({ghost_total} = {} + {}) exceeds ghost_bound ({ghost_bound})",
                shard.ghosts.len(),
                shard.evicted_ghosts.len()
            );
            if effective_limit == 0 {
                assert_eq!(
                    ghost_total, 0,
                    "effective_limit == 0 must leave zero ghosts, found {ghost_total}"
                );
            }
            let b1: FxHashSet<(u64, u64)> = shard.ghosts.iter().copied().collect();
            for page in shard.evicted_ghosts.iter() {
                assert!(
                    !b1.contains(page),
                    "B1 (ghosts) and B2 (evicted_ghosts) must remain disjoint: duplicate {page:?}"
                );
            }
            if shard.map.is_empty() && shard.ghosts.is_empty() && shard.evicted_ghosts.is_empty() {
                assert_eq!(shard.ws_cap, 0, "empty shard must reset ws_cap");
                assert_eq!(shard.ghost_limit, 0, "empty shard must reset ghost_limit");
                assert!(
                    shard.file_ghost_limits.is_empty(),
                    "empty shard must clear file_ghost_limits"
                );
            }
        }
    }

    /// The bytes of the images `keys` name that the pool keeps, each found at its own length.
    fn resident_bytes(pool: &SharedPages, keys: &[(Key, usize)]) -> usize {
        keys.iter()
            .filter_map(|(key, bytes)| pool.take_count(key).map(|b| (b.len(), *bytes)))
            .map(|(found, made)| {
                assert_eq!(found, made, "an image keeps its own length");
                found
            })
            .sum()
    }

    /// MB.1 (`AC-MB.1.2`, store.md decision 26): a pool sized for a 64 MiB modeled process limit
    /// (4,096 pages, a quarter) shared by a database of 4 KiB pages and one of 64 KiB pages. Do:
    /// read 1,200 of the 64 KiB database's pages and 2,400 of the 4 KiB one's through it, in
    /// turn. Expect: at most 16 MiB of images kept (by count, 1,102 64 KiB images, 72,220,672
    /// bytes, were kept before), the pool's own count equal to what lookups find, and both
    /// databases' pages among them.
    #[test]
    fn mb_1_mixed_page_sizes_stay_within_the_byte_budget() {
        let pool = Arc::new(SharedPages::with_reads(4096, SharedPageReads::Locked));
        let small = SharedFile::join(pool.clone());
        let large = SharedFile::join(pool.clone());
        let mut keys = Vec::new();
        for page in 1..=2400u64 {
            if page <= 1200 {
                let key = large.key(page, Version::File);
                pool.insert(key, image(64 * KIB, 2));
                keys.push((key, 64 * KIB));
            }
            let key = small.key(page, Version::File);
            pool.insert(key, image(4 * KIB, 1));
            keys.push((key, 4 * KIB));
            assert!(pool.bytes() <= 16 * MIB, "{} bytes kept", pool.bytes());
        }
        assert_eq!(pool.byte_limit(), 16 * MIB);
        assert_shard_invariants(&pool);
        let kept = resident_bytes(&pool, &keys);
        assert_eq!(kept, pool.bytes());
        assert!(kept <= 16 * MIB, "{kept} bytes kept");
        assert!(kept > 8 * MIB, "the budget is used, {kept} bytes kept");
        let large_kept = keys
            .iter()
            .filter(|(key, bytes)| *bytes == 64 * KIB && pool.take_count(key).is_some())
            .count();
        assert!(
            large_kept > 0 && large_kept < 256,
            "{large_kept} 64 KiB images kept"
        );
    }

    /// MB.1: a charge's bytes come out of what the shards keep and go back when it drops. Do: fill
    /// a 16 MiB pool with 64 KiB images, charge 2,048 pages (8 MiB), insert 64 KiB images again,
    /// then drop the charge and insert again. Expect: at most 16 MiB kept, then at most 8 MiB
    /// beside the charge, then more than 8 MiB once it is given back.
    #[test]
    fn mb_1_a_charge_takes_its_bytes_and_gives_them_back() {
        let pool = Arc::new(SharedPages::with_reads(4096, SharedPageReads::Locked));
        let f = SharedFile::join(pool.clone());
        let fill = |from: u64| {
            for page in from..from + 1024 {
                pool.insert(f.key(page, Version::File), image(64 * KIB, 3));
            }
        };
        fill(0);
        assert!(pool.bytes() <= 16 * MIB && pool.bytes() > 8 * MIB);
        let charge = pool.charge(2048).unwrap();
        assert_eq!(pool.charged(), 2048);
        fill(1024);
        assert!(
            pool.bytes() <= 8 * MIB,
            "{} bytes beside 8 MiB charged",
            pool.bytes()
        );
        assert_shard_invariants(&pool);
        drop(charge);
        assert_eq!(pool.charged(), 0);
        fill(2048);
        assert!(
            pool.bytes() > 8 * MIB && pool.bytes() <= 16 * MIB,
            "{} bytes once given back",
            pool.bytes()
        );
        assert_shard_invariants(&pool);
    }

    /// MB.1 (`AC-MB.1.1`: the limit read again, a fall followed): a pool following a limit of
    /// 16 MiB, then 1 MiB, then 1 GiB. Do: fill it with 4 KiB and 64 KiB images, lower the limit,
    /// insert a shard's turn of images, then insert 64 KiB images past the new slice; raise the
    /// limit past the pool's pages and fill again. Expect: at most 16 MiB, then at most 1 MiB with
    /// no 64 KiB image kept (a 16 KiB slice a shard holds none), then the pool's 16 MiB, no more.
    #[test]
    fn mb_1_a_fallen_limit_shrinks_the_pool_and_a_risen_one_restores_it() {
        let said = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(16 * MIB));
        let reads = said.clone();
        let pool = Arc::new(SharedPages::following(
            4096,
            SharedPageReads::Locked,
            std::sync::Arc::new(move || reads.load(std::sync::atomic::Ordering::SeqCst)),
        ));
        let f = SharedFile::join(pool.clone());
        let insert = |from: u64, bytes: usize, count: u64| {
            for page in from..from + count {
                pool.insert(f.key(page, Version::File), image(bytes, 4));
            }
            from + count
        };
        let next = insert(0, 64 * KIB, 512);
        let next = insert(next, 4 * KIB, 512);
        assert!(pool.bytes() <= 16 * MIB && pool.bytes() > MIB);
        said.store(MIB, std::sync::atomic::Ordering::SeqCst);
        let before = insert(next, 4 * KIB, SHARDS as u64);
        assert_eq!(pool.byte_limit(), MIB);
        assert!(pool.bytes() <= MIB, "{} bytes after the fall", pool.bytes());
        assert_shard_invariants(&pool);
        let next = insert(before, 64 * KIB, 256);
        assert!(pool.bytes() <= MIB, "{} bytes", pool.bytes());
        assert!((before..next).all(|page| pool.take_count(&f.key(page, Version::File)).is_none()));
        said.store(1 << 30, std::sync::atomic::Ordering::SeqCst);
        insert(next, 64 * KIB, 1024);
        assert_eq!(pool.byte_limit(), 16 * MIB, "never past the pool's pages");
        assert!(pool.bytes() > MIB && pool.bytes() <= 16 * MIB);
        assert_shard_invariants(&pool);
    }

    /// A pool of `pages` following a fixed `limit` of bytes, its lookups taken as `reads` says.
    fn fixed_limit(pages: usize, reads: SharedPageReads, limit: usize) -> Arc<SharedPages> {
        Arc::new(SharedPages::following(
            pages,
            reads,
            std::sync::Arc::new(move || limit),
        ))
    }

    /// Bytes the shards keep and the charges hold together.
    fn held(pool: &SharedPages) -> usize {
        pool.bytes() + pool.charged() * PAGE_UNIT
    }

    /// MB.1 (`AC-MB.1.1`; store.md, "the shards, the front and the charges together never hold
    /// more than the pool's byte limit"). Do: in a pool of 4,096 pages following a 1 MiB limit
    /// (a 4 MiB process's quarter), fill the shards, charge a reader's 2,000 pages, then 192 and
    /// one more. Expect: 2,000 refused; 192 (1 MiB's 256 pages less a page a shard) taken and the
    /// shards shrunk at once, before any insert, to what is left; one more refused.
    #[test]
    fn mb_1_a_charge_never_takes_past_the_byte_limit_and_shrinks_the_shards_at_once() {
        let pool = fixed_limit(4096, SharedPageReads::Locked, MIB);
        let f = SharedFile::join(pool.clone());
        for page in 0..512 {
            pool.insert(f.key(page, Version::File), image(4 * KIB, 1));
        }
        assert_eq!(pool.bytes(), MIB);
        assert!(pool.charge(2000).is_none());
        assert_eq!(pool.charged(), 0);
        let charge = pool.charge(192).unwrap();
        assert_eq!(pool.charged(), 192);
        assert!(held(&pool) <= MIB, "{} bytes held", held(&pool));
        assert_eq!(pool.bytes(), 64 * 4 * KIB, "a page a shard left");
        assert!(pool.charge(1).is_none());
        assert_shard_invariants(&pool);
        drop(charge);
        assert_eq!(pool.charged(), 0);
    }

    /// MB.1 and G3 step 6 (`T-G3.6.2`). Do: in pools under `Optimistic`, look up an image so the
    /// front is made: 64 KiB under a 4 MiB limit, 32 KiB and 4 KiB once a limit has fallen
    /// (4 GiB's quarter to 16 MiB's), then fill the shards. Expect: the front a shard's slice (one
    /// 64 KiB frame, 16 pages; one 32 KiB frame, 8 pages; sixteen 4 KiB frames, 16 pages), the
    /// first lookup whole, and the shards and the front within the byte limit after it.
    #[test]
    fn mb_1_the_front_takes_a_shard_slice_of_the_live_byte_limit() {
        for (pages, before, after, page_bytes, charged) in [
            (4096, 4 * MIB, 4 * MIB, 64 * KIB, 16),
            (16_384, 16 * MIB, 2 * MIB, 32 * KIB, 8),
            (262_144, 1 << 30, 4 * MIB, 4 * KIB, 16),
        ] {
            let said = std::sync::Arc::new(AtomicUsize::new(before));
            let reads = said.clone();
            let pool = Arc::new(SharedPages::following(
                pages,
                SharedPageReads::Optimistic,
                std::sync::Arc::new(move || reads.load(Ordering::SeqCst)),
            ));
            let f = SharedFile::join(pool.clone());
            said.store(after, Ordering::SeqCst);
            let key = f.key(1, Version::File);
            pool.insert(key, image(page_bytes, 7));
            let mut dest = vec![0u8; page_bytes];
            assert!(pool.copy_into(&key, &mut dest));
            assert_eq!(dest, vec![7u8; page_bytes]);
            assert_eq!(pool.byte_limit(), after);
            assert_eq!(pool.charged(), charged, "{page_bytes} B pages");
            for page in 2..=512 {
                pool.insert(f.key(page, Version::File), image(4 * KIB, 1));
            }
            assert!(
                held(&pool) <= after,
                "{} bytes held of {after}",
                held(&pool)
            );
            assert_shard_invariants(&pool);
        }
    }

    /// G3 step 6, bounded (rev-c1 P1: 512 MiB of frames made in one lookup on a 128 GiB machine).
    /// Do: in a pool of 8,388,608 pages following 32 GiB (a 128 GiB machine's quarter) under
    /// `Optimistic`, look up a 4 KiB image; in another, a 64 KiB image. Expect: the front a
    /// shard's slice of a shard's slice, 8 MiB, whatever the page size: 2,048 frames of 4 KiB, or
    /// 128 of 64 KiB, each charged as 2,048 pages, never a shard's 512 MiB; the second lookup
    /// found without a lock.
    #[test]
    fn g3_s6_the_front_of_a_large_pool_is_a_shard_of_a_shard() {
        for page_bytes in [4 * KIB, 64 * KIB] {
            let pool = fixed_limit(8_388_608, SharedPageReads::Optimistic, 32 << 30);
            let f = SharedFile::join(pool.clone());
            let key = f.key(1, Version::File);
            pool.insert(key, image(page_bytes, 9));
            let mut dest = vec![0u8; page_bytes];
            assert!(pool.copy_into(&key, &mut dest));
            assert_eq!(pool.charged(), 2048, "{page_bytes} B pages");
            assert_eq!(pool.charged() * PAGE_UNIT, 8 * MIB);
            assert!(pool.copy_into(&key, &mut dest));
            assert_eq!(pool.front_made().map(Frames::hits), Some(1));
        }
    }

    /// rev-c1 P3. Do: under `Optimistic`, keep and look up a 12-byte image (not a whole number of
    /// words). Expect: found, no front made and nothing charged.
    #[test]
    fn g3_s6_an_image_the_frames_cannot_hold_charges_nothing() {
        let pool = SharedPages::with_reads(256, SharedPageReads::Optimistic);
        pool.insert(file(1), Arc::new(Buffer::new(vec![1u8; 12])));
        let mut dest = vec![0u8; 12];
        assert!(pool.copy_into(&file(1), &mut dest));
        assert!(pool.front_made().is_none());
        assert_eq!(pool.charged(), 0);
    }

    /// MB.1 (`AC-MB.1.1`; rev-c1 P2, a stale reading stored over a newer one). Do: an insert reads
    /// the 16 MiB limit and is held inside the read; the limit falls to 1 MiB and a shard's turn
    /// of inserts reads it; the held insert goes on; then 64 KiB images are inserted. Expect: the
    /// limit 1 MiB after the fall, still 1 MiB once the held insert has gone on, and at most 1 MiB
    /// kept.
    #[test]
    fn mb_1_a_reading_taken_before_a_fall_never_replaces_it() {
        let live = std::sync::Arc::new(AtomicUsize::new(16 * MIB));
        let counted = AtomicUsize::new(0);
        let entered = std::sync::Arc::new(std::sync::Barrier::new(2));
        let release = std::sync::Arc::new(std::sync::Barrier::new(2));
        let (said, held_in, held_until) = (live.clone(), entered.clone(), release.clone());
        let pool = Arc::new(SharedPages::following(
            4096,
            SharedPageReads::Locked,
            std::sync::Arc::new(move || {
                let call = counted.fetch_add(1, Ordering::SeqCst);
                let bytes = said.load(Ordering::SeqCst);
                if call == 1 {
                    held_in.wait();
                    held_until.wait();
                }
                bytes
            }),
        ));
        let f = SharedFile::join(pool.clone());
        let held_insert = {
            let (pool, f) = (pool.clone(), f.clone());
            std::thread::spawn(move || pool.insert(f.key(1, Version::File), image(64 * KIB, 1)))
        };
        entered.wait();
        live.store(MIB, Ordering::SeqCst);
        for page in 2..=65 {
            pool.insert(f.key(page, Version::File), image(4 * KIB, 2));
        }
        assert_eq!(pool.byte_limit(), MIB, "the fall read");
        release.wait();
        held_insert.join().unwrap();
        assert_eq!(
            pool.byte_limit(),
            MIB,
            "the held reading stored over the fall"
        );
        for page in 100..160 {
            pool.insert(f.key(page, Version::File), image(64 * KIB, 3));
        }
        assert!(pool.bytes() <= MIB, "{} bytes kept", pool.bytes());
        assert_shard_invariants(&pool);
    }

    /// MB.1 (rev-c1 P2, a slice read before a shard's lock). Do: 8 threads insert 64 KiB images
    /// into a pool following 16 MiB while the limit falls to 1 MiB, each until it has inserted
    /// 2,000 after seeing the fall. Expect: the limit 1 MiB and at most 1 MiB kept.
    #[test]
    fn mb_1_inserts_racing_a_fall_keep_within_the_fallen_limit() {
        let live = std::sync::Arc::new(AtomicUsize::new(16 * MIB));
        let said = live.clone();
        let pool = Arc::new(SharedPages::following(
            4096,
            SharedPageReads::Locked,
            std::sync::Arc::new(move || said.load(Ordering::SeqCst)),
        ));
        let f = SharedFile::join(pool.clone());
        let start = std::sync::Arc::new(std::sync::Barrier::new(9));
        let inserters: Vec<_> = (0..8u64)
            .map(|thread| {
                let (pool, f, start, live) = (pool.clone(), f.clone(), start.clone(), live.clone());
                std::thread::spawn(move || {
                    start.wait();
                    let (mut page, mut after_fall) = (thread << 32, 0);
                    while after_fall < 2000 {
                        let fallen = live.load(Ordering::SeqCst) == MIB;
                        pool.insert(f.key(page, Version::File), image(64 * KIB, 2));
                        page += 1;
                        after_fall += u32::from(fallen);
                    }
                })
            })
            .collect();
        start.wait();
        live.store(MIB, Ordering::SeqCst);
        for inserter in inserters {
            inserter.join().unwrap();
        }
        assert_eq!(pool.byte_limit(), MIB);
        assert!(pool.bytes() <= MIB, "{} bytes kept", pool.bytes());
        assert_shard_invariants(&pool);
    }

    #[test]
    fn w3e_count_stripes_are_cache_line_isolated_and_sum_across_threads() {
        assert_eq!(std::mem::align_of::<ShardCell>(), 128);
        assert_eq!(std::mem::align_of::<CountStripe>(), 128);

        let pool = Arc::new(SharedPages::with_reads(1024, SharedPageReads::Locked));
        let expected_stripes = std::thread::available_parallelism()
            .map(NonZeroUsize::get)
            .unwrap_or(1)
            .checked_next_power_of_two()
            .unwrap_or(1);
        assert_eq!(pool.counts.len(), expected_stripes);
        assert_eq!(pool.count_mask, expected_stripes - 1);

        let f = SharedFile::join(pool.clone());
        let hit_key = f.key(1, Version::File);
        let miss_key = f.key(2, Version::File);
        pool.insert(hit_key, buffer(42));

        let threads = 16u64;
        let iters = 250u64;
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let pool = pool.clone();
                std::thread::spawn(move || {
                    for _ in 0..iters {
                        assert!(pool.take_count(&hit_key).is_some());
                        assert!(pool.take_count(&miss_key).is_none());
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        let counts = pool.counts();
        assert_eq!(counts.hits, threads * iters);
        assert_eq!(counts.misses, threads * iters);
        assert_eq!(counts.added, 1);
    }

    #[test]
    fn w3e_rfc1982_generation_wraparound_and_old_generation_purge() {
        assert!(generation_is_older(u32::MAX - 1, u32::MAX));
        assert!(generation_is_older(u32::MAX, 0));
        assert!(generation_is_older(u32::MAX, 10));
        assert!(!generation_is_older(10, u32::MAX));
        assert!(!generation_is_older(0, 0));
        // Exact RFC 1982 antipode (0x8000_0000) is undefined and must never falsely evict.
        assert!(!generation_is_older(0, HALF_GENERATION));
        assert!(!generation_is_older(HALF_GENERATION, 0));
        assert!(generation_is_older(0, HALF_GENERATION - 1));
        assert!(!generation_is_older(0, HALF_GENERATION + 1));

        let pool = Arc::new(SharedPages::with_reads(1024, SharedPageReads::Optimistic));
        let f = SharedFile::join(pool.clone());
        let k_old_1 = f.key(
            7,
            Version::Frame {
                generation: u32::MAX - 1,
                frame: 5,
            },
        );
        let k_old_2 = f.key(
            7,
            Version::Frame {
                generation: u32::MAX,
                frame: 6,
            },
        );
        let k_live_0 = f.key(
            7,
            Version::Frame {
                generation: 0,
                frame: 1,
            },
        );
        let k_live_1 = f.key(
            7,
            Version::Frame {
                generation: 1,
                frame: 2,
            },
        );
        let k_file = f.key(7, Version::File);

        for (k, b) in [
            (k_old_1, 1u8),
            (k_old_2, 2),
            (k_live_0, 3),
            (k_live_1, 4),
            (k_file, 5),
        ] {
            pool.insert(k, buffer(b));
            let mut dest = vec![0u8; 4096];
            assert!(pool.copy_into(&k, &mut dest));
            assert_eq!(dest[0], b);
        }

        // Purge everything strictly older than generation 0 (wraps across u32::MAX).
        f.forget_older_generations(0);
        assert!(pool.get(&k_old_1).is_none());
        assert!(pool.get(&k_old_2).is_none());
        assert_eq!(pool.get(&k_live_0).unwrap().as_slice()[0], 3);
        assert_eq!(pool.get(&k_live_1).unwrap().as_slice()[0], 4);
        assert_eq!(pool.get(&k_file).unwrap().as_slice()[0], 5);
        assert_eq!(pool.len(), 3);
        assert_eq!(pool.bytes(), 3 * 4096);
        assert_shard_invariants(&pool);

        // Advance past generation 1: only Version::File remains.
        f.forget_older_generations(2);
        assert!(pool.get(&k_live_0).is_none());
        assert!(pool.get(&k_live_1).is_none());
        assert_eq!(pool.get(&k_file).unwrap().as_slice()[0], 5);
        assert_eq!(pool.len(), 1);
        assert_eq!(pool.bytes(), 4096);
        assert_shard_invariants(&pool);
    }

    #[test]
    fn w3e_supersede_frame_reclaims_bytes_slots_and_optimistic_front() {
        let pool = Arc::new(SharedPages::with_reads(1024, SharedPageReads::Optimistic));
        let f = SharedFile::join(pool.clone());
        let file_key = f.key(11, Version::File);
        pool.insert(file_key, buffer(1));
        let mut dest = vec![0u8; 4096];
        assert!(pool.copy_into(&file_key, &mut dest));

        for frame_no in 1..=200u64 {
            let key = f.key(
                11,
                Version::Frame {
                    generation: 3,
                    frame: frame_no,
                },
            );
            f.supersede_frame(11, 3, frame_no);
            pool.insert(key, buffer((frame_no % 251) as u8));
            assert!(pool.copy_into(&key, &mut dest));
            assert_eq!(pool.len(), 1);
            assert_eq!(pool.bytes(), 4096);
        }
        // Old file version and all superseded frames are gone from both shards and optimistic front.
        assert!(!pool.copy_into(&file_key, &mut dest));
        assert!(!pool.copy_into(
            &f.key(
                11,
                Version::Frame {
                    generation: 3,
                    frame: 1
                }
            ),
            &mut dest
        ));
        assert!(pool.copy_into(
            &f.key(
                11,
                Version::Frame {
                    generation: 3,
                    frame: 200
                }
            ),
            &mut dest
        ));
        assert_shard_invariants(&pool);
    }

    #[test]
    fn w3e_forget_frames_upto_and_file_drop_leave_zero_leaked_bytes() {
        let pool = Arc::new(SharedPages::with_reads(1024, SharedPageReads::Optimistic));
        let f = SharedFile::join(pool.clone());
        let b1 = buffer(10);
        let b2 = buffer(20);
        let w1 = Arc::downgrade(&b1);
        let w2 = Arc::downgrade(&b2);
        let k1 = f.key(
            3,
            Version::Frame {
                generation: 5,
                frame: 10,
            },
        );
        let k2 = f.key(
            4,
            Version::Frame {
                generation: 5,
                frame: 25,
            },
        );
        pool.insert(k1, b1);
        pool.insert(k2, b2);
        assert_eq!(pool.bytes(), 2 * 4096);

        // Backfill up to frame 15 drops k1 (frame 10) while retaining k2 (frame 25).
        f.forget_frames_upto(5, 15);
        assert!(w1.upgrade().is_none(), "backfilled frame buffer must drop");
        assert!(w2.upgrade().is_some(), "unbackfilled frame must remain");
        assert_eq!(pool.len(), 1);
        assert_eq!(pool.bytes(), 4096);
        assert_shard_invariants(&pool);

        // Dropping the SharedFile cleans every remaining byte, ring, trial key, and ghost.
        drop(f);
        assert!(w2.upgrade().is_none());
        assert_eq!(pool.len(), 0);
        assert_eq!(pool.bytes(), 0);
        assert_eq!(
            pool.shards
                .iter()
                .filter(|cell| !cell.shard.read().map.is_empty())
                .count(),
            0
        );
        assert_eq!(ghosts(&pool), 0);
        assert_shard_invariants(&pool);
    }

    /// A miss as the pager takes one by a reader whose own cache keeps as many pages as the pool:
    /// kept only where the pool admits it.
    fn miss(pool: &SharedPages, key: Key, byte: u8) -> bool {
        miss_by(pool, key, byte, pool.capacity())
    }

    /// A miss by a reader whose own cache keeps `window` pages.
    fn miss_by(pool: &SharedPages, key: Key, byte: u8, window: usize) -> bool {
        pool.admit_and_insert(key, buffer(byte), window)
    }

    /// W3E-2 (AC-MB.1.2, CLAUDE.md §2): a full shard keeps a page on its second miss, not its
    /// first, and while it has room keeps a page on its first (decision 42). Do: in a pool of a
    /// page a shard, miss page 9, then page 73 (its shard's) once, then again. Expect: page 9 kept
    /// on its first miss; page 73's first miss keeps nothing and evicts nothing, 9 still found;
    /// its second keeps it, in 9's place, found with its bytes.
    #[test]
    fn w3e2_a_full_shard_keeps_a_page_on_its_second_miss_not_its_first() {
        let pool = SharedPages::new(SHARDS);
        let (first, other) = (9, 9 + SHARDS as u64);
        miss(&pool, file(first), 1);
        assert_eq!(pool.len(), 1, "a shard with room keeps a first miss");
        miss(&pool, file(other), 2);
        assert_eq!(pool.len(), 1, "a full shard's first miss keeps no image");
        assert_eq!(pool.bytes(), 4096);
        assert!(pool.take_count(&file(other)).is_none());
        assert_eq!(
            pool.take_count(&file(first))
                .expect("not evicted")
                .as_slice()[0],
            1
        );
        miss(&pool, file(other), 2);
        let image = pool
            .take_count(&file(other))
            .expect("kept on its second miss");
        assert_eq!(image.as_slice(), vec![2u8; 4096].as_slice());
        assert_eq!(pool.len(), 1);
        assert_eq!(pool.bytes(), 4096);
        assert_shard_invariants(&pool);
    }

    /// W3E-2 (AC-MB.1.2, CLAUDE.md §2): a scan read once, or twice over more pages a shard than
    /// it keeps, displaces nothing from a full pool. Do: fill a pool of four pages a shard with a
    /// hot set; miss ten times as many cold pages once each, as a full scan reads them; then scan
    /// them all again. Expect: the pool keeps the hot set alone after each scan, every hot page
    /// found with its bytes, no cold page kept, its bytes the hot set's.
    #[test]
    fn w3e2_a_cold_scan_of_a_full_pool_keeps_and_evicts_nothing() {
        let pool = SharedPages::new(SHARDS * 4);
        let hot: Vec<u64> = (0..SHARDS as u64 * 4).collect();
        for &page in &hot {
            miss(&pool, file(page), 1);
        }
        assert_eq!(pool.len(), hot.len(), "the hot set fills the pool");
        let cold = (SHARDS as u64 * 4)..(SHARDS as u64 * 44);
        for _ in 0..2 {
            for page in cold.clone() {
                miss(&pool, file(page), 2);
            }
            assert_eq!(pool.len(), hot.len(), "the scan kept no cold page");
            assert_eq!(pool.bytes(), hot.len() * 4096);
        }
        for &page in &hot {
            let image = pool.take_count(&file(page)).expect("a hot page stays");
            assert_eq!(image.as_slice()[0], 1);
        }
        assert!(cold
            .into_iter()
            .all(|page| pool.take_count(&file(page)).is_none()));
        assert_shard_invariants(&pool);
    }

    /// Ghosts every shard remembers.
    fn ghosts(pool: &SharedPages) -> usize {
        pool.shards
            .iter()
            .map(|cell| cell.shard.read().ghosts.len())
            .sum()
    }

    /// W3E-2 (AC-MB.1.2, CLAUDE.md §2): a pool far from its bound keeps a reader's window of a
    /// scan, not the scan, and every page read again. Do: in a 1 GiB pool, miss 64 pages once and
    /// read each twice (a hot set); then, as a reader whose own cache keeps 64 pages, scan 10,000
    /// pages read once, five times over. Expect: after every scan the pool keeps at most twice the
    /// hot set, remembers no more ghosts than it keeps images, and serves all 64 hot pages with
    /// their bytes.
    #[test]
    fn w3e2_scans_of_a_large_pool_keep_a_window_and_the_hot_set() {
        let pool = SharedPages::new((1 << 30) / 4096);
        let hot: Vec<u64> = (0..64).collect();
        for &page in &hot {
            miss_by(&pool, file(page), 1, hot.len());
            for _ in 0..2 {
                assert!(pool.take_count(&file(page)).is_some(), "hot page {page}");
            }
        }
        let scan = 64..10_064u64;
        for pass in 0..5 {
            for page in scan.clone() {
                miss_by(&pool, file(page), 2, hot.len());
            }
            assert!(
                pool.len() <= 2 * hot.len(),
                "pass {pass}: the pool keeps {} images",
                pool.len()
            );
            assert!(
                ghosts(&pool) <= pool.len(),
                "pass {pass}: {} ghosts beside {} images",
                ghosts(&pool),
                pool.len()
            );
            assert_shard_invariants(&pool);
        }
        let before = pool.counts().hits;
        for &page in &hot {
            let image = pool.take_count(&file(page)).expect("a hot page stays");
            assert_eq!(image.as_slice(), vec![1u8; 4096].as_slice());
        }
        assert_eq!(pool.counts().hits - before, hot.len() as u64);
    }

    /// W3E-2 (decision 42, AC-MB.1.2): a page on trial read again before its window passes stays,
    /// and a reader's window of first misses is kept whole. Do: as a reader whose cache keeps 128
    /// pages (two a shard), miss pages 0..128 once; read page 5 again; miss 128 more. Expect: all
    /// of the first 128 found after they were missed; after the next 128, page 5 kept, the rest of
    /// the first 128 put out, the pool's images at most the window and page 5.
    #[test]
    fn w3e2_a_page_read_again_on_trial_stays_and_the_window_is_kept_whole() {
        let pool = SharedPages::new((1 << 30) / 4096);
        let window = 2 * SHARDS;
        let first = 0..window as u64;
        for page in first.clone() {
            miss_by(&pool, file(page), 1, window);
        }
        assert_eq!(pool.len(), window, "the reader's window is kept whole");
        assert!(pool.take_count(&file(5)).is_some());
        for page in window as u64..2 * window as u64 {
            miss_by(&pool, file(page), 2, window);
        }
        assert!(pool.take_count(&file(5)).is_some(), "read again, it stays");
        assert!(first
            .filter(|page| *page != 5)
            .all(|page| pool.take_count(&file(page)).is_none()));
        assert_eq!(pool.len(), window + 1);
        assert_shard_invariants(&pool);
    }

    /// W3E-2 (AC-MB.1.2, ARC's ghost hit): a page put out on trial and missed again is kept off
    /// trial, so a scan after it never puts it out. Do: as a reader whose cache keeps 64 pages
    /// (one a shard), miss page 0, then page 64 of its shard; miss page 0 again; scan 10,000
    /// pages once, page 0 not read meanwhile. Expect: page 64's miss puts page 0 out; its second
    /// miss keeps it; after a scan of 10,000 more pages of its shard it is found with its second
    /// image's bytes.
    #[test]
    fn w3e2_a_ghost_hit_is_kept_off_trial_through_a_scan() {
        let pool = SharedPages::new((1 << 30) / 4096);
        let window = SHARDS;
        miss_by(&pool, file(0), 1, window);
        miss_by(&pool, file(SHARDS as u64), 2, window);
        assert!(pool.take_count(&file(0)).is_none(), "put out on trial");
        miss_by(&pool, file(0), 3, window);
        for page in 2..10_002u64 {
            miss_by(&pool, file(page * SHARDS as u64), 4, window);
        }
        let image = pool.take_count(&file(0)).expect("a ghost hit stays");
        assert_eq!(image.as_slice(), vec![3u8; 4096].as_slice());
        assert_shard_invariants(&pool);
    }

    /// W3E-2 R3 (P1 #2, CLAUDE.md §2): invalidation and supersession must never skip a shard whose
    /// first insert holds the shard write lock before any non-empty bitmap bit is published.
    #[test]
    fn w3e2_forget_and_supersede_never_skip_newly_inserted_empty_shard() {
        for kind in 0..6u8 {
            let pool = Arc::new(SharedPages::with_reads(1024, SharedPageReads::Locked));
            let f = SharedFile::join(pool.clone());
            let page = 7u64;
            let key = match kind {
                0 | 3 | 4 | 5 => f.key(
                    page,
                    Version::Frame {
                        generation: 1,
                        frame: 5,
                    },
                ),
                _ => f.key(page, Version::File),
            };
            let cell = pool.shard(key.file, key.page).unwrap();
            let ready = std::sync::Arc::new(std::sync::Barrier::new(2));
            let (f_bg, ready_bg) = (f.clone(), ready.clone());
            let handle = std::thread::spawn(move || {
                ready_bg.wait();
                match kind {
                    0 => f_bg.supersede_frame(page, 1, 6),
                    1 => f_bg.forget_page(page),
                    2 => f_bg.forget_file(),
                    3 => f_bg.forget_all(),
                    4 => f_bg.forget_frames_upto(1, 5),
                    _ => f_bg.forget_older_generations(2),
                }
            });
            {
                // Hold the shard write lock and insert into `shard.map` on a previously empty
                // shard; every invalidator must block on the shard write lock instead of skipping.
                let mut shard = cell.shard.write();
                shard.ring.push(Some(key));
                shard.bytes = 4096;
                shard
                    .map
                    .insert(key, Entry::new(buffer(9), 0, EntryPlacement::PromotedCold));
                if let Version::Frame { generation, frame } = key.version {
                    shard
                        .latest_frame
                        .insert((key.file, key.page), PageFrames::One((generation, frame)));
                }
                ready.wait();
                for _ in 0..128 {
                    std::thread::yield_now();
                }
            }
            handle.join().unwrap();
            assert!(
                pool.take_count(&key).is_none(),
                "invalidator kind {kind} skipped newly inserted entry on previously empty shard"
            );
            assert_shard_invariants(&pool);
        }
    }

    /// W3E-2 R3 (P2 #3, AC-MB.1.2): repeated rewrites of a hot page must never leave stale FIFO
    /// duplicates that later pop and destroy the page's own live ghost on a full shard.
    #[test]
    fn w3e2_repeated_hot_page_rewrites_never_evict_own_live_ghost() {
        let pool = Arc::new(SharedPages::with_reads(SHARDS * 2, SharedPageReads::Locked));
        let f = SharedFile::join(pool.clone());
        let hot_page = 0u64;
        let peer_page = SHARDS as u64;
        let filler_page = SHARDS as u64 * 2;
        let cold_page = SHARDS as u64 * 3;
        let window = pool.capacity();

        // Fill shard 0 with hot peer_page + hot_page@frame 1.
        miss_by(&pool, f.key(peer_page, Version::File), 1, window);
        assert!(pool.take_count(&f.key(peer_page, Version::File)).is_some());
        let h1 = f.key(
            hot_page,
            Version::Frame {
                generation: 1,
                frame: 1,
            },
        );
        miss_by(&pool, h1, 2, window);
        assert_eq!(pool.len(), 2);

        // Rewrite 1: supersede_frame leaves ghost(hot_page), miss re-admits hot_page@frame 2.
        f.supersede_frame(hot_page, 1, 2);
        let h2 = f.key(
            hot_page,
            Version::Frame {
                generation: 1,
                frame: 2,
            },
        );
        miss_by(&pool, h2, 3, window);
        assert!(pool.take_count(&h2).is_some());

        // Rewrite 2: supersede_frame removes h2 and leaves LIVE ghost(hot_page).
        f.supersede_frame(hot_page, 1, 3);
        // Filler occupies the freed slot so shard 0 is full (len == 2, ghost_bound == 2).
        miss_by(&pool, f.key(filler_page, Version::File), 4, window);
        assert_eq!(pool.len(), 2);

        // One cold miss on the full shard leaves ghost(cold_page). With exact ghost removal,
        // shard 0 has room for both ghost(hot_page) and ghost(cold_page) (2 <= bound 2).
        miss_by(&pool, f.key(cold_page, Version::File), 5, window);

        // Now hot_page@frame 3 misses on the full shard: its LIVE ghost must still be present
        // and re-admit it!
        let h3 = f.key(
            hot_page,
            Version::Frame {
                generation: 1,
                frame: 3,
            },
        );
        miss_by(&pool, h3, 6, window);
        assert!(
            pool.take_count(&h3).is_some(),
            "hot page lost its live ghost to a stale FIFO duplicate"
        );
        assert_shard_invariants(&pool);
    }

    /// W3E-2 R3 (P2 #4, P4 #2, AC-MB.1.1, AC-MB.1.2): `forget_all` clears that file's trial keys
    /// and ghosts so external restore / DB close leaks nothing; `forget_frames_upto` and
    /// `forget_older_generations` clean dead frame keys from trial; `shrink_shards` trims trial
    /// and ghosts to the lowered bounds.
    #[test]
    fn w3e2_forget_all_and_shrink_shards_clear_and_trim_trial_and_ghosts() {
        let said = std::sync::Arc::new(AtomicUsize::new(16 * MIB));
        let reads = said.clone();
        let pool = Arc::new(SharedPages::following(
            4096,
            SharedPageReads::Locked,
            std::sync::Arc::new(move || reads.load(Ordering::SeqCst)),
        ));
        let a = SharedFile::join(pool.clone());
        let b = SharedFile::join(pool.clone());

        // Put trial pages and ghosts for file `a` across shards, plus a page for `b`.
        let window = SHARDS * 2;
        for p in 0..(SHARDS as u64 * 4) {
            miss_by(&pool, a.key(p, Version::File), 1, window);
        }
        miss_by(&pool, b.key(1, Version::File), 2, window);

        // `forget_all` on `a` must remove every `a` entry from map, trial, and ghosts.
        a.forget_all();
        for cell in &pool.shards {
            let shard = cell.shard.read();
            assert!(
                shard.trial.iter().all(|k| k.file != a.member.file),
                "forget_all left file `a` keys in shard.trial"
            );
            assert!(
                shard.ghosts.iter().all(|&(file, _)| file != a.member.file),
                "forget_all left file `a` entries in shard.ghosts"
            );
        }
        drop(a);
        drop(b);
        for cell in &pool.shards {
            let shard = cell.shard.read();
            assert!(shard.map.is_empty());
            assert!(
                shard.trial.is_empty(),
                "trial not empty after last file dropped"
            );
            assert!(
                shard.ghosts.is_empty(),
                "ghosts not empty after last file dropped"
            );
        }

        // Fill with 32 trial pages and ghosts per shard, then shrink the pool limit sharply.
        let c = SharedFile::join(pool.clone());
        let big_window = SHARDS * 32;
        for p in 0..(SHARDS as u64 * 64) {
            miss_by(&pool, c.key(p, Version::File), 3, big_window);
        }
        said.store(MIB, Ordering::SeqCst);
        let charge = pool.charge(192).unwrap();
        let limit = pool.shard_limit();
        for cell in &pool.shards {
            let shard = cell.shard.read();
            assert!(
                shard.trial.len() <= limit,
                "shrink_shards left {} trial entries over shard_limit {limit}",
                shard.trial.len()
            );
            assert!(
                shard.ghosts.len() <= shard.ghost_bound(),
                "shrink_shards left {} ghosts over ghost_bound {}",
                shard.ghosts.len(),
                shard.ghost_bound()
            );
        }
        drop(charge);
        assert_shard_invariants(&pool);

        // Verify `forget_file`, `forget_frames_upto`, and `forget_older_generations` clean
        // removed keys from `trial` and file ghosts, and duplicate `admit_and_insert` returns
        // `false` without duplicating `trial`.
        said.store(16 * MIB, Ordering::SeqCst);
        let d = SharedFile::join(pool.clone());
        let dup_key = d.key(10, Version::File);
        assert!(miss_by(&pool, dup_key, 4, big_window));
        assert!(
            !miss_by(&pool, dup_key, 4, big_window),
            "already-present key must not share second buffer or duplicate trial"
        );
        let frame_old_gen = d.key(
            11,
            Version::Frame {
                generation: 1,
                frame: 2,
            },
        );
        let frame_backfilled = d.key(
            12,
            Version::Frame {
                generation: 2,
                frame: 5,
            },
        );
        let frame_live = d.key(
            13,
            Version::Frame {
                generation: 2,
                frame: 9,
            },
        );
        assert!(miss_by(&pool, frame_old_gen, 5, big_window));
        assert!(miss_by(&pool, frame_backfilled, 6, big_window));
        assert!(miss_by(&pool, frame_live, 7, big_window));

        d.forget_older_generations(2);
        assert!(pool.take_count(&frame_old_gen).is_none());
        assert_shard_invariants(&pool);

        d.forget_frames_upto(2, 5);
        assert!(pool.take_count(&frame_backfilled).is_none());
        assert!(pool.take_count(&frame_live).is_some());
        assert_shard_invariants(&pool);

        d.forget_file();
        assert!(pool.take_count(&dup_key).is_none());
        assert!(pool.take_count(&frame_live).is_some());
        for cell in &pool.shards {
            let shard = cell.shard.read();
            assert!(
                shard.ghosts.iter().all(|&(file, _)| file != d.member.file),
                "forget_file left file `d` ghosts behind"
            );
        }
        assert_shard_invariants(&pool);
        drop(d);
        drop(c);
        assert_shard_invariants(&pool);
    }

    /// W3E-2 R3 (P3 #1): a CLOCK sweep clearing `visited = false` must never demote a proven-reused
    /// page that is still sitting in `shard.trial`.
    #[test]
    fn w3e2_clock_sweep_never_demotes_promoted_trial_page() {
        let pool = SharedPages::with_reads(SHARDS * 4, SharedPageReads::Locked);
        let s0 = |k: u64| file(k * SHARDS as u64);
        let big_window = SHARDS * 4;

        // Miss p0 on trial, then hit it once to prove reuse!
        miss_by(&pool, s0(0), 10, big_window);
        assert!(pool.take_count(&s0(0)).is_some(), "p0 promoted by read hit");
        // Fill the remaining 3 slots of shard 0 with cold trial pages p1, p2, p3.
        miss_by(&pool, s0(1), 11, big_window);
        miss_by(&pool, s0(2), 12, big_window);
        miss_by(&pool, s0(3), 13, big_window);

        // Insert p4 directly so CLOCK sweeps past p0 (clearing p0.visited = false) and evicts p1.
        pool.insert(s0(4), buffer(14));
        // Free one slot so a cold first miss enters trial with a small window (1 per shard) and
        // pops p0 from the front of trial.
        pool.forget_file_page(0, 3 * SHARDS as u64);
        miss_by(&pool, s0(6), 16, SHARDS);

        assert!(
            pool.take_count(&s0(0)).is_some(),
            "CLOCK sweep demoted proven-reused trial page p0"
        );
        assert_shard_invariants(&pool);
    }

    /// W3E-2 R3 (P3 #2): a single small-cache miss must not wipe out a large-cache reader's entire
    /// trial window in one O(N) burst, while repeated small-cache misses converge smoothly.
    #[test]
    fn w3e2_small_cache_miss_never_wipes_large_cache_trial_window() {
        let pool = SharedPages::with_reads((1 << 30) / 4096, SharedPageReads::Locked);
        let s0 = |k: u64| file(k * SHARDS as u64);

        // Large-cache reader (16 pages/shard) puts 16 cold pages on trial in shard 0.
        for k in 0..16u64 {
            miss_by(&pool, s0(k), 1, SHARDS * 16);
        }
        assert_eq!(pool.len(), 16);

        // One single miss from a small-cache reader (1 page/shard) must NOT wipe all 16 pages!
        miss_by(&pool, s0(100), 2, SHARDS);
        assert!(
            pool.len() >= 14,
            "single small-cache miss wiped large-cache trial window down to {} pages",
            pool.len()
        );

        // Continued scanning by the small-cache reader converges smoothly to its window.
        for k in 101..140u64 {
            miss_by(&pool, s0(k), 2, SHARDS);
        }
        assert!(
            pool.len() <= 2,
            "small-cache scan failed to converge trial window: {} pages left",
            pool.len()
        );
        assert_shard_invariants(&pool);
    }

    /// W3E-2 R3 (P3 #3 / f812eda57): a full following pool refusing first misses still observes a
    /// fallen byte limit and shrinks.
    #[test]
    fn w3e2_refused_admit_reads_following_pool_limit() {
        let said = std::sync::Arc::new(AtomicUsize::new(16 * MIB));
        let reads = said.clone();
        let pool = Arc::new(SharedPages::following(
            4096,
            SharedPageReads::Locked,
            std::sync::Arc::new(move || reads.load(Ordering::SeqCst)),
        ));
        let f = SharedFile::join(pool.clone());
        for p in 0..4096u64 {
            pool.insert(f.key(p, Version::File), image(4 * KIB, 1));
        }
        assert_eq!(pool.byte_limit(), 16 * MIB);
        assert_eq!(pool.bytes(), 16 * MIB);

        said.store(MIB, Ordering::SeqCst);
        for p in 4096..(4096 + SHARDS as u64) {
            miss_by(&pool, f.key(p, Version::File), 2, pool.capacity());
        }
        assert_eq!(pool.byte_limit(), MIB);
        assert!(pool.bytes() <= MIB, "{} bytes after fall", pool.bytes());
        assert_shard_invariants(&pool);
    }

    /// W3E-2 R5 (AC-MB.1.2, CLAUDE.md §2): a full shard filled with cold trial pages from a
    /// large-window reader must still contract smoothly to a smaller reader's trial window without
    /// evicting hot (promoted or directly inserted) pages, while preserving ghost-only refusal
    /// when `trial.len() <= trial_limit`.
    #[test]
    fn w3e2_full_shard_trial_contracts_to_smaller_reader_window_without_evicting_hot_pages() {
        let s0 = |index: u64| file(index * SHARDS as u64);
        let large_window: usize = 1024;
        let small_window: usize = 200;
        let small_trial = small_window.div_ceil(SHARDS);
        assert_eq!(small_trial, 4);

        // Part A: exact contraction parity between per_shard=17 (headroom) and per_shard=16 (full).
        for per_shard in [17usize, 16] {
            let pool = SharedPages::with_reads(per_shard * SHARDS, SharedPageReads::Locked);
            for i in 0..16u64 {
                assert!(
                    miss_by(&pool, s0(i), 1, large_window),
                    "per_shard={per_shard}: initial trial page {i} must admit"
                );
            }
            assert_eq!(pool.len(), 16);

            // Smoothness: a single small-reader miss must not wipe the large reader's trial window.
            let mut admissions = usize::from(miss_by(&pool, s0(16), 2, small_window));
            assert!(
                pool.len() >= 14,
                "per_shard={per_shard}: first small-reader miss wiped trial down to {}",
                pool.len()
            );

            for i in 17..272u64 {
                admissions += usize::from(miss_by(&pool, s0(i), 2, small_window));
            }
            assert_eq!(
                admissions, 256,
                "per_shard={per_shard}: small-reader misses should rotate smoothly once trial contracts"
            );
            assert!(
                pool.len() <= small_trial,
                "per_shard={per_shard}: cold trial stayed at {} instead of converging <= {small_trial}",
                pool.len()
            );
            assert_eq!(pool.bytes(), pool.len() * 4096);
            assert_shard_invariants(&pool);
        }

        // Part B: boundary excess == 1 (`per_shard = 16`, `trial_limit = 15`).
        {
            let pool = SharedPages::with_reads(16 * SHARDS, SharedPageReads::Locked);
            for i in 0..16u64 {
                assert!(miss_by(&pool, s0(i), 1, large_window));
            }
            for i in 16..48u64 {
                assert!(miss_by(&pool, s0(i), 2, 15 * SHARDS));
            }
            assert_eq!(pool.len(), 15, "trial_limit=15 must converge to 15");
            assert_shard_invariants(&pool);
        }

        // Part C1: full shard with 4 promoted hot pages at the head of `trial` + 12 cold trial
        // pages contracts cold trial without ever evicting the 4 hot pages.
        {
            let pool = SharedPages::with_reads(16 * SHARDS, SharedPageReads::Locked);
            for i in 0..16u64 {
                assert!(miss_by(&pool, s0(i), (i + 1) as u8, large_window));
            }
            for i in 0..4u64 {
                assert!(pool.take_count(&s0(i)).is_some());
            }
            for i in 16..272u64 {
                let _ = miss_by(&pool, s0(i), 99, small_window);
            }
            for i in 0..4u64 {
                let buf = pool
                    .take_count(&s0(i))
                    .expect("promoted hot page must never be evicted by cold first misses");
                assert_eq!(buf.as_slice()[0], (i + 1) as u8);
            }
            assert!(
                pool.len() <= 4 + small_trial,
                "4 hot pages + small trial should stay <= {}, got {}",
                4 + small_trial,
                pool.len()
            );
            assert_shard_invariants(&pool);
        }

        // Part C2: full shard of 16 hot pages (both promoted-from-trial and directly inserted)
        // refuses every cold first miss and evicts zero hot pages.
        for direct_insert in [false, true] {
            let pool = SharedPages::with_reads(16 * SHARDS, SharedPageReads::Locked);
            for i in 0..16u64 {
                if direct_insert {
                    pool.insert(s0(i), buffer((i + 10) as u8));
                } else {
                    assert!(miss_by(&pool, s0(i), (i + 10) as u8, large_window));
                    assert!(pool.take_count(&s0(i)).is_some());
                }
            }
            let mut admissions = 0usize;
            for i in 16..272u64 {
                admissions += usize::from(miss_by(&pool, s0(i), 77, small_window));
            }
            assert_eq!(
                admissions, 0,
                "direct_insert={direct_insert}: cold first misses must not admit into an all-hot full shard"
            );
            assert_eq!(pool.len(), 16);
            for i in 0..16u64 {
                let buf = pool
                    .take_count(&s0(i))
                    .expect("all-hot full shard must retain every hot page");
                assert_eq!(buf.as_slice()[0], (i + 10) as u8);
            }
            assert_shard_invariants(&pool);
        }

        // Part D: full shard where `trial.len() == trial_limit == limit` still refuses a first
        // miss and admits only on its second miss (Decision 42 ghost-only refusal).
        {
            let pool = SharedPages::with_reads(16 * SHARDS, SharedPageReads::Locked);
            for i in 0..16u64 {
                assert!(miss_by(&pool, s0(i), 1, large_window));
            }
            assert!(
                !miss_by(&pool, s0(16), 2, large_window),
                "first miss at trial_limit == limit must be refused and leave a ghost"
            );
            assert!(pool.take_count(&s0(16)).is_none());
            assert!(
                miss_by(&pool, s0(16), 2, large_window),
                "second miss hits the ghost and must be admitted"
            );
            assert_eq!(pool.take_count(&s0(16)).unwrap().as_slice()[0], 2);
            assert_shard_invariants(&pool);
        }
    }

    /// W3E-3b (AC-MB.1.2, Cormen §17.4): cold drifted pages promoted during an earlier burst and
    /// then unreferenced for two full CLOCK revolutions (with `Arc::strong_count == 1`) are
    /// passively evicted without reaching the pool's hard byte cap, and the shard's ring, free
    /// list, and hash maps compact below peak capacity.
    #[test]
    fn w3e3b_passive_clock_aging_evicts_cold_drifted_pages_and_compacts_shard_maps() {
        let pool = SharedPages::with_reads((1 << 30) / 4096, SharedPageReads::Locked);
        let s0 = |index: u64| file(index * SHARDS as u64);
        let window = 200usize;
        let trial_limit = window.div_ceil(SHARDS);
        assert_eq!(trial_limit, 4);

        // Burst 1: promote 64 pages on shard 0, all initially hot (`ENTRY_PROMOTED_HOT`) and
        // unreferenced outside `SharedPages` (`Arc::strong_count == 1`).
        for i in 0..64u64 {
            pool.insert(s0(i), buffer((i % 251 + 1) as u8));
            assert!(pool.take_count(&s0(i)).is_some());
        }
        assert_eq!(pool.len(), 64);

        let shard_cell = pool.shard(0, 0).unwrap();
        let (peak_ring_len, peak_ring_cap, peak_map_cap) = {
            let shard = shard_cell.shard.read();
            (
                shard.ring.len(),
                shard.ring.capacity(),
                shard.map.capacity(),
            )
        };
        assert_eq!(peak_ring_len, 64);

        // Drive three full CLOCK revolutions of new normal misses on shard 0 without touching the
        // earlier burst `0..64`: revolution 1 cools HOT -> COLD, revolution 2 evicts COLD entries
        // with `strong_count == 1` down to `trial_limit`, and Cormen §17.4 compacts the shard.
        for i in 1000..1260u64 {
            let _ = miss_by(&pool, s0(i), 99, window);
        }

        let surviving_burst = (0..64u64)
            .filter(|&i| pool.take_count(&s0(i)).is_some())
            .count();
        assert!(
            surviving_burst <= trial_limit,
            "passive CLOCK aging left {surviving_burst} of 64 cold drifted pages (expected <= {trial_limit})"
        );
        assert!(
            pool.len() <= trial_limit * 2,
            "pool retained {} pages after drift (expected <= {})",
            pool.len(),
            trial_limit * 2
        );
        {
            let shard = shard_cell.shard.read();
            assert!(
                shard.ring.len() < peak_ring_len,
                "ring.len() did not compact: {} vs peak {peak_ring_len}",
                shard.ring.len()
            );
            assert!(
                shard.ring.capacity() < peak_ring_cap,
                "ring.capacity() did not shrink: {} vs peak {peak_ring_cap}",
                shard.ring.capacity()
            );
            assert!(
                shard.map.capacity() < peak_map_cap,
                "map.capacity() did not shrink: {} vs peak {peak_map_cap}",
                shard.map.capacity()
            );
        }
        assert_shard_invariants(&pool);
    }

    /// W3E-3b (Decision 42): a promoted page whose `Arc<Buffer>` is still held by a live
    /// connection (`Arc::strong_count > 1`) is preserved through passive CLOCK revolutions, while
    /// unreferenced drifted peers are evicted; once the live holder drops its reference, a later
    /// revolution evicts it cleanly.
    #[test]
    fn w3e3b_decision42_live_holder_preserved_by_passive_aging_and_evicted_after_release() {
        let pool = SharedPages::with_reads((1 << 30) / 4096, SharedPageReads::Locked);
        let s0 = |index: u64| file(index * SHARDS as u64);
        let window = 200usize;
        let trial_limit = window.div_ceil(SHARDS);

        for i in 0..48u64 {
            pool.insert(s0(i), buffer((i + 1) as u8));
            assert!(pool.take_count(&s0(i)).is_some());
        }
        // Hold live references to 8 pages (`Arc::strong_count == 2`), exceeding `trial_limit`
        // so preservation depends strictly on the live `strong_count > 1` guard.
        let held: Vec<(u64, Arc<Buffer>)> = (0..8u64)
            .map(|i| (i, pool.take_count(&s0(i)).expect("held page resident")))
            .collect();
        for (_, buf) in &held {
            assert_eq!(Arc::strong_count(buf), 2);
        }

        for i in 2000..2260u64 {
            let _ = miss_by(&pool, s0(i), 77, window);
        }
        for &(i, ref buf) in &held {
            let got = pool
                .take_count(&s0(i))
                .expect("live-held Decision 42 buffer must stay preserved during passive aging");
            assert!(Arc::ptr_eq(&got, buf));
            assert_eq!(got.as_slice()[0], (i + 1) as u8);
        }
        let unreferenced_left = (8..48u64)
            .filter(|&i| pool.take_count(&s0(i)).is_some())
            .count();
        assert_eq!(
            unreferenced_left, 0,
            "all unreferenced drifted pages past held set should be passively evicted, left {unreferenced_left}"
        );

        // Release all live holders (`strong_count -> 1`) and run two more revolutions: now passive
        // CLOCK aging reclaims them down to `trial_limit`.
        drop(held);
        for i in 3000..3120u64 {
            let _ = miss_by(&pool, s0(i), 88, window);
        }
        let held_remaining = (0..8u64)
            .filter(|&i| pool.take_count(&s0(i)).is_some())
            .count();
        assert!(
            held_remaining <= trial_limit,
            "released pages should be passively evicted down to <= {trial_limit}, left {held_remaining}"
        );
        assert_shard_invariants(&pool);
    }

    /// W3E-3b (PostgreSQL `BAS_BULKREAD` principle): `ReadHint::Scan` misses never promote from
    /// `ghosts`, never pollute `ghosts` on trial eviction, and never age promoted hot pages,
    /// while concurrent hits on a live trial entry still promote genuine reuse.
    #[test]
    fn w3e3b_scan_hint_never_promotes_from_ghosts_or_ages_promoted_pages() {
        let pool = SharedPages::with_reads((1 << 30) / 4096, SharedPageReads::Locked);
        let s0 = |index: u64| file(index * SHARDS as u64);
        let window = 200usize;
        let trial_limit = window.div_ceil(SHARDS);
        assert_eq!(trial_limit, 4);

        // Pre-populate 32 hot promoted pages on shard 0 so `ghost_bound == 32` (large enough to
        // ghost an entire 24-page scan if ghosts were written).
        for i in 0..32u64 {
            pool.insert(s0(i), buffer((i + 1) as u8));
            assert!(pool.take_count(&s0(i)).is_some());
        }
        // Also seed a ghost for cold page `100` to prove `ReadHint::Scan` does not promote it.
        let _ = miss_by(&pool, s0(100), 10, window);
        for i in 101..105u64 {
            let _ = miss_by(&pool, s0(i), 11, window);
        }
        assert!(pool.take_count(&s0(100)).is_none(), "100 evicted to ghost");

        // Run 20 passes of a 24-page sequential scan (`100..124`) with `ReadHint::Scan`.
        for _ in 0..20 {
            for i in 100..124u64 {
                let _ = pool.admit_and_insert_with_hint(s0(i), buffer(55), window, ReadHint::Scan);
            }
        }
        // Zero scan pages promoted: only the 32 hot pages + <= `trial_limit` scan trial pages remain.
        assert!(
            pool.len() <= 32 + trial_limit,
            "ReadHint::Scan promoted cold pages: pool.len() = {} (expected <= {})",
            pool.len(),
            32 + trial_limit
        );
        // Every one of the 32 promoted hot pages survived 480 scan misses untouched.
        for i in 0..32u64 {
            let got = pool
                .take_count(&s0(i))
                .expect("ReadHint::Scan must never passively evict promoted hot pages");
            assert_eq!(got.as_slice()[0], (i + 1) as u8);
        }

        // Concurrent reuse: a hit (`take_count`) while a scan page is live in `trial` still promotes it.
        let live_scan_page = s0(123);
        assert!(pool.take_count(&live_scan_page).is_some());
        for i in 200..220u64 {
            let _ = pool.admit_and_insert_with_hint(s0(i), buffer(66), window, ReadHint::Scan);
        }
        assert!(
            pool.take_count(&live_scan_page).is_some(),
            "concurrent hit on live scan-trial page must still promote it"
        );
        assert_shard_invariants(&pool);
    }

    /// W3E-3b R2 (`no-implicit-states`): concurrent hits via `take_count` and `copy_into` on a
    /// live trial entry (both `ReadHint::Normal` and `ReadHint::Scan`) promote it cleanly so it
    /// survives subsequent `drain_trial_excess`, while unhit trial peers evict as expected.
    #[test]
    fn w3e3b_r2_concurrent_trial_hits_promote_normal_and_scan_entries_through_trial_drain() {
        let s0 = |i: u64| file(i * SHARDS as u64);

        for use_copy in [false, true] {
            for hint in [ReadHint::Normal, ReadHint::Scan] {
                for hit in [false, true] {
                    let pool = Arc::new(SharedPages::with_reads(64 * 16, SharedPageReads::Locked));
                    assert!(pool.admit_and_insert_with_hint(s0(1), buffer(1), SHARDS, hint));
                    if hit {
                        let threads = 8usize;
                        let barrier = Arc::new(std::sync::Barrier::new(threads));
                        std::thread::scope(|scope| {
                            for _ in 0..threads {
                                let pool = Arc::clone(&pool);
                                let barrier = Arc::clone(&barrier);
                                scope.spawn(move || {
                                    barrier.wait();
                                    if use_copy {
                                        let mut out = vec![0u8; 4096];
                                        assert!(pool.copy_into(&s0(1), &mut out));
                                        assert_eq!(out[0], 1);
                                    } else {
                                        assert_eq!(
                                            pool.take_count(&s0(1)).unwrap().as_slice()[0],
                                            1
                                        );
                                    }
                                });
                            }
                        });
                    }
                    // Drive 8 fresh cold misses on shard 0 past `trial_limit == 1`: promoted `s0(1)`
                    // must survive `drain_trial_excess`, while unhit `s0(1)` must be evicted.
                    for i in 2..10u64 {
                        assert!(pool.admit_and_insert_with_hint(
                            s0(i),
                            buffer(i as u8),
                            SHARDS,
                            hint
                        ));
                    }
                    assert_eq!(
                        pool.take_count(&s0(1)).is_some(),
                        hit,
                        "use_copy={use_copy} hint={hint:?} hit={hit}: trial promotion residency mismatch"
                    );
                    if hit {
                        assert_eq!(pool.take_count(&s0(1)).unwrap().as_slice()[0], 1);
                        pool.forget_key(&s0(1));
                        assert!(pool.take_count(&s0(1)).is_none());
                    }
                    assert_shard_invariants(&pool);
                }
            }
        }
    }

    /// W3E-3b R2 (P3 #2 — `versions`, `data-structures-first`): `PageFrames` keeps a zero-alloc
    /// inline `One` variant (`<= 24` bytes) and an indexed `Many` set for expected amortized O(1)
    /// multi-version insertion/removal under passive CLOCK eviction, demoting back to `One` when
    /// one version remains and contracting sparse capacity per Cormen §17.4.
    #[test]
    fn w3e3b_r2_page_frames_indexed_multi_version_removal_demotion_and_contraction() {
        assert!(
            std::mem::size_of::<PageFrames>() <= 24,
            "PageFrames grew past 24 bytes: {}",
            std::mem::size_of::<PageFrames>()
        );

        let mut frames = PageFrames::One((1, 1));
        // Duplicate insert keeps inline `One`.
        frames.insert((1, 1));
        assert!(matches!(frames, PageFrames::One((1, 1))));
        // Distinct version promotes to indexed `Many`.
        for i in 2..=128u64 {
            frames.insert((1, i));
        }
        let peak_cap = match &frames {
            PageFrames::Many(set) => set.capacity(),
            PageFrames::One(_) => panic!("expected PageFrames::Many"),
        };
        assert_eq!(frames.len(), 128);
        // Removing versions shrinks sparse capacity once live entries drop below 1/4 of capacity.
        for i in 1..=120u64 {
            assert!(!frames.remove((1, i)));
        }
        let shrunk_cap = match &frames {
            PageFrames::Many(set) => set.capacity(),
            PageFrames::One(_) => panic!("expected PageFrames::Many with 8 versions"),
        };
        assert!(
            shrunk_cap < peak_cap,
            "PageFrames::Many capacity did not contract: {shrunk_cap} vs peak {peak_cap}"
        );
        // Removing down to 1 version demotes back to inline `One`.
        for i in 121..=127u64 {
            assert!(!frames.remove((1, i)));
        }
        assert!(matches!(frames, PageFrames::One((1, 128))));
        assert!(frames.remove((1, 128)));

        // End-to-end passive CLOCK eviction across 8, 32, and 128 WAL versions of one page.
        for versions in [8u64, 32, 128] {
            let pool =
                SharedPages::with_reads(SHARDS * (versions as usize + 2), SharedPageReads::Locked);
            let frame_key = |i: u64| Key {
                file: 0,
                page: SHARDS as u64,
                version: Version::Frame {
                    generation: 1,
                    frame: i + 1,
                },
            };
            for i in 0..versions {
                pool.insert(frame_key(i), buffer(i as u8));
            }
            assert_eq!(pool.len(), versions as usize);
            for i in 0..versions / 2 {
                let new_key = Key {
                    file: 0,
                    page: (2 + i) * SHARDS as u64,
                    version: Version::File,
                };
                assert!(pool.admit_and_insert(new_key, buffer(0), SHARDS));
                assert!(
                    pool.take_count(&frame_key(i)).is_none(),
                    "versions={versions}: frame {} was not evicted",
                    i + 1
                );
            }
            assert_eq!(
                pool.take_count(&frame_key(versions / 2))
                    .unwrap()
                    .as_slice()[0],
                (versions / 2) as u8
            );
            assert_shard_invariants(&pool);
        }
    }

    /// Fix-B R2 (AC-MB.1.2, 2Q A1in/A1out + CAR/CLOCK-Pro self-tuning `ws_cap`): simulates a
    /// `k0_b10`-style append-only drifting working set (`W = 32` active pages/shard sliding across
    /// 8 disjoint phases = `16,384` total pages) with small `l1_cap = 200` trial and metadata-only
    /// `ghost_window = total_pages`. Verifies that (a) active hit rate on the final phases stays
    /// `>= 90%`, (b) `pool.len()` stays tightly bounded near `W` (`<= 2 * W * SHARDS`) instead of
    /// accumulating all `8 * W` historical pages, and (c) all shard invariants hold.
    #[test]
    fn fix_b_r2_drifting_append_only_working_set_evicts_cold_history_and_bounds_pool() {
        let pool = SharedPages::with_reads((1 << 30) / 4096, SharedPageReads::Locked);
        let phases = 8usize;
        let w_per_shard = 32usize;
        let phase_pages = w_per_shard * SHARDS;
        let total_pages = phases * phase_pages;
        let l1_cap = 200usize;
        let ghost_window = total_pages;

        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        let next_u64 = |state: &mut u64| -> u64 {
            *state ^= *state << 13;
            *state ^= *state >> 7;
            *state ^= *state << 17;
            *state
        };

        let mut final_phases_hits = 0usize;
        let mut final_phases_lookups = 0usize;

        for phase in 0..phases {
            let base = (phase * phase_pages + 1) as u64;
            let mut order: Vec<usize> = (0..phase_pages).collect();
            for pass in 0..5usize {
                for i in (1..order.len()).rev() {
                    let j = (next_u64(&mut rng) as usize) % (i + 1);
                    order.swap(i, j);
                }
                for &offset in &order {
                    let page_no = base + offset as u64;
                    let key = file(page_no);
                    let expected = ((page_no % 251) + 1) as u8;
                    let hit = if let Some(buf) = pool.take_count(&key) {
                        assert_eq!(buf.as_slice()[0], expected);
                        true
                    } else {
                        let _ = pool.admit_and_insert_with_budget(
                            key,
                            buffer(expected),
                            l1_cap,
                            ghost_window,
                            ReadHint::Normal,
                        );
                        false
                    };
                    if phase >= phases - 2 && pass >= 3 {
                        final_phases_lookups += 1;
                        if hit {
                            final_phases_hits += 1;
                        }
                    }
                }
            }
            assert!(
                pool.len() <= 2 * phase_pages,
                "phase {phase}: drifting working set leaked cold history: pool.len()={} > 2*W={}",
                pool.len(),
                2 * phase_pages
            );
            assert_shard_invariants(&pool);
        }

        let hit_pct = (final_phases_hits * 100) / final_phases_lookups;
        assert!(
            hit_pct >= 90,
            "final phases active hit rate collapsed to {hit_pct}% ({final_phases_hits}/{final_phases_lookups})"
        );
        let phase0_survivors = (1..=(phase_pages as u64))
            .filter(|&p| pool.take_count(&file(p)).is_some())
            .count();
        assert_eq!(
            phase0_survivors, 0,
            "cold Phase-0 history must be fully evicted by Phase {}, found {phase0_survivors} survivors",
            phases - 1
        );
        // Simulate concurrent readers hitting every newly appended frontier page while still in
        // `trial` (100% trial-graduation path): pool residency must remain tightly bounded near W.
        let frontier_start = (total_pages + 1) as u64;
        for offset in 0..(total_pages as u64) {
            let key = file(frontier_start + offset);
            let byte = ((offset % 251) + 1) as u8;
            let _ = pool.admit_and_insert_with_budget(
                key,
                buffer(byte),
                l1_cap,
                ghost_window,
                ReadHint::Normal,
            );
            assert_eq!(
                pool.take_count(&key)
                    .expect("newly inserted frontier trial page must hit immediately")
                    .as_slice()[0],
                byte
            );
        }
        assert!(
            pool.len() <= 2 * phase_pages,
            "trial-graduated frontier stream leaked cold history: pool.len()={} > 2*W={}",
            pool.len(),
            2 * phase_pages
        );
        assert_shard_invariants(&pool);
    }

    /// Fix-B R2 (AC-MB.1.2, CAR/CLOCK-Pro self-tuning `ws_cap`): growing `ws_cap` on shard 0 to
    /// `>= 32` via `B2` (`evicted_ghosts`) hits and then driving a smaller phase with unhit `B2`
    /// tail expirations must strictly decrease `ws_cap` and contract `pool.len()`.
    #[test]
    fn fix_b_r2_b2_unhit_expiry_shrinks_ws_cap_after_working_set_shrinks() {
        let pool = SharedPages::with_reads((1 << 30) / 4096, SharedPageReads::Locked);
        let s0 = |index: u64| file(index * SHARDS as u64);
        let window = 200usize;
        let ghost_window = 64 * SHARDS;

        // Phase 1: warm a 40-page working set on shard 0 across 4 passes so `B2` hits grow
        // `ws_cap` to `>= 32` and all 40 pages stay resident.
        for _ in 0..4 {
            for i in 0..40u64 {
                let key = s0(i);
                let byte = ((i % 251) + 1) as u8;
                if let Some(buf) = pool.take_count(&key) {
                    assert_eq!(buf.as_slice()[0], byte);
                } else {
                    let _ = pool.admit_and_insert_with_budget(
                        key,
                        buffer(byte),
                        window,
                        ghost_window,
                        ReadHint::Normal,
                    );
                }
            }
        }

        let shard_cell = pool.shard(0, 0).unwrap();
        let peak_ws_cap = shard_cell.shard.read().ws_cap;
        let peak_len = pool.len();
        assert!(
            peak_ws_cap >= 32,
            "expected B2 hits to grow ws_cap >= 32 on shard 0, got {peak_ws_cap}"
        );
        assert_eq!(peak_len, 40);
        assert_shard_invariants(&pool);

        // Phase 2: drive smaller 8-page phases on shard 0 without revisiting Phase-1 pages so
        // evicted old pages fill `B2` and expire unhit from its tail, shrinking `ws_cap` and
        // contracting `pool.len()`.
        for phase in 0..24u64 {
            let start = 100 + phase * 8;
            for _ in 0..2 {
                for i in start..(start + 8) {
                    let key = s0(i);
                    let byte = ((i % 251) + 1) as u8;
                    if let Some(buf) = pool.take_count(&key) {
                        assert_eq!(buf.as_slice()[0], byte);
                    } else {
                        let _ = pool.admit_and_insert_with_budget(
                            key,
                            buffer(byte),
                            window,
                            ghost_window,
                            ReadHint::Normal,
                        );
                    }
                }
            }
        }

        let shrunk_ws_cap = shard_cell.shard.read().ws_cap;
        let shrunk_len = pool.len();
        assert!(
            shrunk_ws_cap < peak_ws_cap,
            "unhit B2 tail expiry did not shrink ws_cap: {shrunk_ws_cap} vs peak {peak_ws_cap}"
        );
        assert!(
            shrunk_len < peak_len,
            "pool.len() did not contract after ws_cap shrank: {shrunk_len} vs peak {peak_len}"
        );
        assert_shard_invariants(&pool);
    }

    /// Fix-B R3 (P2 — cross-file `ghost_limit` isolation, `no-shared-writes`): a small neighbor DB
    /// committing and missing on a shared shard must never overwrite a larger DB's per-shard ghost
    /// window or collapse its working-set hit rate, while `forget_all` removes the leaving file's
    /// window so `ghost_limit` returns to the surviving DB's window.
    #[test]
    fn fix_b_r3_small_db_neighbor_never_clobbers_large_db_ghost_history() {
        let l1_cap = 200usize;
        let large_ghost_window = 64 * SHARDS;
        let small_ghost_window = 200usize;
        let expected_large_limit = large_ghost_window.div_ceil(SHARDS);
        let expected_small_limit = small_ghost_window.div_ceil(SHARDS);
        let (a_file, b_file, b_page) = (0u64, 54u64, 10u64);
        assert_eq!(a_file % SHARDS_U64, (b_file + b_page) % SHARDS_U64);

        for every in [1u64, 4, 8, 16] {
            let pool = SharedPages::with_reads((1 << 30) / 4096, SharedPageReads::Locked);
            let mut b_frame = 0u64;
            let (mut hits, mut lookups, mut accesses) = (0usize, 0usize, 0u64);
            for pass in 0..8usize {
                for i in 0..40u64 {
                    let key = Key {
                        file: a_file,
                        page: i * SHARDS_U64,
                        version: Version::File,
                    };
                    let byte = ((i % 251) + 1) as u8;
                    let hit = if let Some(buf) = pool.take_count(&key) {
                        assert_eq!(buf.as_slice()[0], byte);
                        true
                    } else {
                        let _ = pool.admit_and_insert_with_budget(
                            key,
                            buffer(byte),
                            l1_cap,
                            large_ghost_window,
                            ReadHint::Normal,
                        );
                        false
                    };
                    if pass == 7 {
                        lookups += 1;
                        hits += usize::from(hit);
                    }
                    accesses += 1;
                    if accesses % every == 0 {
                        b_frame += 1;
                        pool.supersede_frame(b_file, b_page, 1, b_frame);
                        let bk = Key {
                            file: b_file,
                            page: b_page,
                            version: Version::Frame {
                                generation: 1,
                                frame: b_frame,
                            },
                        };
                        if pool.take_count(&bk).is_none() {
                            let _ = pool.admit_and_insert_with_budget(
                                bk,
                                buffer(7),
                                l1_cap,
                                small_ghost_window,
                                ReadHint::Normal,
                            );
                        }
                    }
                }
            }
            assert_eq!(
                hits, lookups,
                "every={every}: small neighbor DB clobbered large DB working set ({hits}/{lookups})"
            );
            let cell = pool.shard(a_file, 0).unwrap();
            assert_eq!(
                cell.shard.read().ghost_limit,
                expected_large_limit,
                "every={every}: small neighbor DB overwrote shard ghost_limit"
            );
            assert_shard_invariants(&pool);

            // `forget_file` drops only `Version::File` pages while keeping `file`'s window entry
            // when the file stays open (e.g. still holding a WAL frame in the shard).
            let a_frame = Key {
                file: a_file,
                page: 0,
                version: Version::Frame {
                    generation: 1,
                    frame: 1,
                },
            };
            pool.insert(a_frame, buffer(3));
            pool.forget_file(a_file);
            assert_eq!(
                cell.shard.read().ghost_limit,
                expected_large_limit,
                "every={every}: forget_file must retain open file's ghost window"
            );
            assert!(cell.shard.read().file_ghost_limits.contains_key(&a_file));
            assert_shard_invariants(&pool);

            // File A shrinking its own window (e.g. after VACUUM) lowers only File A's entry
            // without disturbing File B's entry.
            let vacuum_window = 16 * SHARDS;
            let _ = pool.admit_and_insert_with_budget(
                Key {
                    file: a_file,
                    page: 99 * SHARDS_U64,
                    version: Version::File,
                },
                buffer(5),
                l1_cap,
                vacuum_window,
                ReadHint::Normal,
            );
            assert_eq!(
                cell.shard.read().ghost_limit,
                vacuum_window.div_ceil(SHARDS),
                "every={every}: self-shrink (VACUUM) must lower File A's window cleanly"
            );
            assert_eq!(
                cell.shard.read().file_ghost_limits.get(&b_file).copied(),
                Some(expected_small_limit)
            );
            assert_shard_invariants(&pool);

            // When the large DB leaves via `forget_all`, shard 0 removes its entry so
            // `ghost_limit` drops back to the surviving small DB's window.
            pool.forget_all(a_file);
            {
                let s = cell.shard.read();
                assert!(
                    !s.file_ghost_limits.contains_key(&a_file),
                    "every={every}: forget_all(large) must remove leaving file from file_ghost_limits"
                );
                assert_eq!(
                    s.ghost_limit, expected_small_limit,
                    "every={every}: forget_all(large) did not restore small DB's ghost_limit"
                );
            }
            assert_shard_invariants(&pool);

            // Once the small DB also leaves, shard 0 resets completely.
            pool.forget_all(b_file);
            assert_eq!(cell.shard.read().ghost_limit, 0);
            assert!(cell.shard.read().file_ghost_limits.is_empty());
            assert_shard_invariants(&pool);
        }
    }

    /// Fix-B R3 (P2 — `shrink_shards` live byte-limit contraction + P4 joint ARC `|B1|+|B2| <= c`):
    /// shrinking a `SharedPages::following` pool from 50,048 pages down to 64 pages via `charge(0)`
    /// must immediately trim `|B1| + |B2| <= 64` and compact `B1`/`B2` `IndexedFifo` backing
    /// capacities without waiting for additional misses.
    #[test]
    fn fix_b_r3_following_pool_shrink_trims_and_compacts_ghost_metadata_to_live_byte_limit() {
        const SPAN: usize = 50_048;
        let published = std::sync::Arc::new(AtomicUsize::new(SPAN * PAGE_UNIT));
        let live = published.clone();
        let pool = Arc::new(SharedPages::following(
            SPAN,
            SharedPageReads::Locked,
            std::sync::Arc::new(move || live.load(Ordering::SeqCst)),
        ));
        let f = pool.join();

        // Warm 50,048 pages (`782`/shard) so `B1` fills to ~778 ghosts per shard.
        for p in 1..=(SPAN as u64) {
            let key = Key {
                file: f,
                page: p,
                version: Version::File,
            };
            let _ = pool.admit_and_insert_with_budget(
                key,
                buffer((p % 251) as u8),
                200,
                SPAN,
                ReadHint::Normal,
            );
        }
        // Also populate `B2` on shard 0 by promoting a batch via `B1` hits and letting working-set
        // CLOCK evict them into `B2`, proving BOTH `B1` and `B2` respect the joint bound and
        // compact on shrink.
        for k in 0..32u64 {
            let p = 64 * (k + 1) - f;
            let key = Key {
                file: f,
                page: p,
                version: Version::File,
            };
            let _ = pool.admit_and_insert_with_budget(key, buffer(9), 200, SPAN, ReadHint::Normal);
        }
        assert_shard_invariants(&pool);

        let peak_total_ghosts: usize = pool
            .shards
            .iter()
            .map(|c| {
                let s = c.shard.read();
                s.ghosts.len() + s.evicted_ghosts.len()
            })
            .sum();
        let peak_b1_nodes_cap: usize = pool
            .shards
            .iter()
            .map(|c| c.shard.read().ghosts.nodes.capacity())
            .sum();
        let peak_b1_index_cap: usize = pool
            .shards
            .iter()
            .map(|c| c.shard.read().ghosts.index.capacity())
            .sum();
        let s0_peak_b2_nodes_cap = pool
            .shard(f, 64 - f)
            .unwrap()
            .shard
            .read()
            .evicted_ghosts
            .nodes
            .capacity();
        assert!(
            peak_total_ghosts > 40_000,
            "precondition: expected > 40,000 ghosts before shrink, got {peak_total_ghosts}"
        );
        assert!(
            s0_peak_b2_nodes_cap >= 16,
            "precondition: expected shard 0 B2 nodes.capacity() >= 16 before shrink, got {s0_peak_b2_nodes_cap}"
        );

        // Drop the live byte limit from ~200 MiB down to 256 KiB (64 pages = 1 page/shard).
        published.store(64 * PAGE_UNIT, Ordering::SeqCst);
        drop(pool.charge(0).expect("charge(0) refreshes followed limit"));

        assert_eq!(pool.byte_limit(), 64 * PAGE_UNIT);
        assert!(pool.len() <= 64, "resident pages {} > 64", pool.len());

        let mut after_total_ghosts = 0usize;
        let mut after_b1_nodes_cap = 0usize;
        let mut after_b1_index_cap = 0usize;
        for (idx, cell) in pool.shards.iter().enumerate() {
            let s = cell.shard.read();
            let shard_ghosts = s.ghosts.len() + s.evicted_ghosts.len();
            assert!(
                shard_ghosts <= 1,
                "shard {idx} retained {shard_ghosts} ghosts (B1={}, B2={}) after shrink to 1 page/shard",
                s.ghosts.len(),
                s.evicted_ghosts.len()
            );
            assert!(
                s.ghosts.nodes.capacity() <= 4 && s.ghosts.index.capacity() <= 8,
                "shard {idx} B1 backing capacity did not compact: nodes_cap={}, index_cap={}",
                s.ghosts.nodes.capacity(),
                s.ghosts.index.capacity()
            );
            assert!(
                s.evicted_ghosts.nodes.capacity() <= 4 && s.evicted_ghosts.index.capacity() <= 8,
                "shard {idx} B2 backing capacity did not compact: nodes_cap={}, index_cap={}",
                s.evicted_ghosts.nodes.capacity(),
                s.evicted_ghosts.index.capacity()
            );
            after_total_ghosts += shard_ghosts;
            after_b1_nodes_cap += s.ghosts.nodes.capacity();
            after_b1_index_cap += s.ghosts.index.capacity();
        }
        assert!(
            after_total_ghosts <= 64,
            "total ghosts {after_total_ghosts} > 64"
        );
        assert!(
            after_b1_nodes_cap * 100 < peak_b1_nodes_cap,
            "B1 nodes capacity barely shrank: {after_b1_nodes_cap} vs peak {peak_b1_nodes_cap}"
        );
        assert!(
            after_b1_index_cap * 100 < peak_b1_index_cap,
            "B1 index capacity barely shrank: {after_b1_index_cap} vs peak {peak_b1_index_cap}"
        );
        assert_shard_invariants(&pool);

        // Dropping all the way to 0 bytes must empty resident pages and ghosts completely.
        published.store(0, Ordering::SeqCst);
        drop(pool.charge(0).expect("charge(0) refreshes limit to 0"));
        assert_eq!(pool.byte_limit(), 0);
        assert_eq!(pool.len(), 0);
        for cell in &pool.shards {
            let s = cell.shard.read();
            assert_eq!(s.ghosts.len() + s.evicted_ghosts.len(), 0);
            assert_eq!(s.ghosts.nodes.capacity(), 0);
            assert_eq!(s.ghosts.index.capacity(), 0);
            assert_eq!(s.evicted_ghosts.nodes.capacity(), 0);
            assert_eq!(s.evicted_ghosts.index.capacity(), 0);
        }
        assert_shard_invariants(&pool);

        // Verify the joint ARC bound `|B1| + |B2| <= bound` directly under combined B1/B2 churn:
        // `leave_evicted_ghost` evicts stale `B1` before `B2`, and `leave_ghost` evicts `B2`
        // (shrinking `ws_cap`) only once `B1` is empty.
        let mut shard = Shard {
            ws_cap: 3,
            ..Shard::default()
        };
        for p in 1..=4u64 {
            shard.leave_ghost((0, p), 4);
        }
        assert_eq!(shard.ghosts.len(), 4);
        assert_eq!(shard.evicted_ghosts.len(), 0);
        // Pushing 3 B2 entries under bound=4 must evict oldest B1 first (expired_b2 == false).
        for p in 10..=12u64 {
            assert!(
                !shard.leave_evicted_ghost((0, p), 4),
                "B2 insertion must evict B1 before expiring B2"
            );
            assert!(shard.ghosts.len() + shard.evicted_ghosts.len() <= 4);
        }
        assert_eq!(shard.ghosts.len(), 1);
        assert_eq!(shard.evicted_ghosts.len(), 3);
        // Next B2 evicts the last B1 entry (still expired_b2 == false); the one after expires B2.
        assert!(!shard.leave_evicted_ghost((0, 13), 4));
        assert_eq!(shard.ghosts.len(), 0);
        assert_eq!(shard.evicted_ghosts.len(), 4);
        assert!(shard.leave_evicted_ghost((0, 14), 4));
        assert_eq!(shard.evicted_ghosts.len(), 4);
        // Now B1 is empty and |B2| == 4: inserting a B1 ghost pops oldest unhit B2 and shrinks ws_cap.
        shard.leave_ghost((0, 20), 4);
        assert_eq!(shard.ghosts.len(), 1);
        assert_eq!(shard.evicted_ghosts.len(), 3);
        assert_eq!(shard.ws_cap, 2);
    }

    /// Fix-C: superseding an already-resident promoted page replaces it in place (`+0` entries,
    /// `+0` bytes, same ring slot, old key evicted from shard & optimistic front, new buffer
    /// immediately returned by `take_count` and `copy_into`, `latest_frame` exact, `B1`/`B2` clear).
    #[test]
    fn fix_c_supersede_and_refresh_replaces_resident_promoted_page_in_place() {
        for reads in [SharedPageReads::Locked, SharedPageReads::Optimistic] {
            let pool = Arc::new(SharedPages::with_reads(SHARDS * 4, reads));
            let f = SharedFile::join(Arc::clone(&pool));
            let page = 7u64;

            // Admit `Version::File` and hit it so it becomes `PromotedHot` (and primes the
            // optimistic front when enabled).
            let file_key = f.key(page, Version::File);
            assert!(pool.admit_and_insert_with_budget(
                file_key,
                buffer(1),
                SHARDS * 2,
                SHARDS * 4,
                ReadHint::Normal,
            ));
            let mut dst = vec![0u8; 4096];
            assert!(pool.copy_into(&file_key, &mut dst));
            assert_eq!(dst[0], 1);

            let (ring_before, free_before) = {
                let s = pool.shard(f.member.file, page).unwrap().shard.read();
                (s.ring.len(), s.free_slots.len())
            };
            let len_before = pool.len();
            let bytes_before = pool.bytes();

            // Replace `Version::File` with `Frame(1, 5)` in place.
            let buf_v2 = buffer(2);
            assert!(
                f.supersede_and_refresh_frame(page, 1, 5, &buf_v2),
                "resident promoted Version::File must refresh in place (reads={reads:?})"
            );
            assert_eq!(pool.len(), len_before);
            assert_eq!(pool.bytes(), bytes_before);
            assert!(pool.take_count(&file_key).is_none());
            assert!(!pool.copy_into(&file_key, &mut dst));

            let k_v2 = f.key(
                page,
                Version::Frame {
                    generation: 1,
                    frame: 5,
                },
            );
            let got_v2 = pool
                .take_count(&k_v2)
                .expect("refreshed Frame(1, 5) must hit immediately");
            assert!(Arc::ptr_eq(&got_v2, &buf_v2));
            assert!(pool.copy_into(&k_v2, &mut dst));
            assert_eq!(dst[0], 2);
            {
                let s = pool.shard(f.member.file, page).unwrap().shard.read();
                assert_eq!(s.ring.len(), ring_before);
                assert_eq!(s.free_slots.len(), free_before);
                assert!(!s.map.get(&k_v2).unwrap().is_on_trial());
                assert!(s.trial.is_empty());
                assert!(s.ghosts.is_empty());
                assert!(s.evicted_ghosts.is_empty());
                assert!(matches!(
                    s.latest_frame.get(&(f.member.file, page)),
                    Some(PageFrames::One((1, 5)))
                ));
            }
            assert_shard_invariants(&pool);

            // Replace `Frame(1, 5)` -> `Frame(1, 9)` -> `Frame(2, 1)` across generation advance.
            let buf_v3 = buffer(3);
            assert!(f.supersede_and_refresh_frame(page, 1, 9, &buf_v3));
            assert!(pool.take_count(&k_v2).is_none());
            let k_v3 = f.key(
                page,
                Version::Frame {
                    generation: 1,
                    frame: 9,
                },
            );
            assert!(Arc::ptr_eq(&pool.take_count(&k_v3).unwrap(), &buf_v3));

            let buf_v4 = buffer(4);
            assert!(f.supersede_and_refresh_frame(page, 2, 1, &buf_v4));
            assert!(pool.take_count(&k_v3).is_none());
            let k_v4 = f.key(
                page,
                Version::Frame {
                    generation: 2,
                    frame: 1,
                },
            );
            assert!(Arc::ptr_eq(&pool.take_count(&k_v4).unwrap(), &buf_v4));
            assert_eq!(pool.len(), len_before);
            assert_eq!(pool.bytes(), bytes_before);

            // Duplicate refresh of an already-resident key returns `false` and keeps it intact.
            assert!(!f.supersede_and_refresh_frame(page, 2, 1, &buffer(99)));
            assert!(Arc::ptr_eq(&pool.take_count(&k_v4).unwrap(), &buf_v4));
            assert_shard_invariants(&pool);

            // Multi-version supersede: insert an older trial frame + file version alongside,
            // then supersede all of them with a newer frame (net entry count shrinks back to 1).
            pool.insert(f.key(page, Version::File), buffer(10));
            pool.insert(
                f.key(
                    page,
                    Version::Frame {
                        generation: 2,
                        frame: 3,
                    },
                ),
                buffer(11),
            );
            let buf_v5 = buffer(5);
            assert!(f.supersede_and_refresh_frame(page, 2, 8, &buf_v5));
            assert_eq!(pool.len(), 1);
            assert_eq!(pool.bytes(), 4096);
            let k_v5 = f.key(
                page,
                Version::Frame {
                    generation: 2,
                    frame: 8,
                },
            );
            assert!(Arc::ptr_eq(&pool.take_count(&k_v5).unwrap(), &buf_v5));
            assert_shard_invariants(&pool);
        }
    }

    /// Fix-C (Decision 27 & Scan resistance): non-resident cold pages (even if ghosted) and
    /// unhit `ScanTrial` pages are never admitted or refreshed by `supersede_and_refresh_frame`.
    #[test]
    fn fix_c_supersede_and_refresh_skips_cold_non_resident_and_scan_trial_pages() {
        let pool = Arc::new(SharedPages::new(SHARDS * 4));
        let f = SharedFile::join(Arc::clone(&pool));

        // Cold non-resident page: does nothing, returns false, zero entries, zero ghosts.
        assert!(!f.supersede_and_refresh_frame(42, 1, 10, &buffer(1)));
        assert_eq!(pool.len(), 0);
        assert_eq!(pool.bytes(), 0);
        assert!(pool
            .take_count(&f.key(
                42,
                Version::Frame {
                    generation: 1,
                    frame: 10
                }
            ))
            .is_none());
        {
            let s = pool.shard(f.member.file, 42).unwrap().shard.read();
            assert!(s.ghosts.is_empty());
            assert!(s.evicted_ghosts.is_empty());
        }
        assert_shard_invariants(&pool);

        // Even if a page has a `B1` ghost from a prior eviction, a non-resident page is NOT
        // admitted on commit (strictly in-place replacement of currently resident pages only).
        {
            let mut s = pool.shard(f.member.file, 42).unwrap().shard.write();
            s.leave_ghost((f.member.file, 42), 4);
        }
        assert!(!f.supersede_and_refresh_frame(42, 1, 11, &buffer(2)));
        assert_eq!(pool.len(), 0);
        assert_shard_invariants(&pool);

        // Unhit `ReadHint::Scan` (`ENTRY_ON_SCAN_TRIAL`) entry: evicted, NOT refreshed, NO ghost.
        let scan_page = 99u64;
        let k_scan_old = f.key(
            scan_page,
            Version::Frame {
                generation: 1,
                frame: 1,
            },
        );
        assert!(pool.admit_and_insert_with_budget(
            k_scan_old,
            buffer(3),
            SHARDS * 2,
            0,
            ReadHint::Scan,
        ));
        assert_eq!(pool.len(), 1);
        assert!(!f.supersede_and_refresh_frame(scan_page, 1, 2, &buffer(4)));
        assert_eq!(pool.len(), 0);
        assert_eq!(pool.bytes(), 0);
        assert!(pool.take_count(&k_scan_old).is_none());
        assert!(pool
            .take_count(&f.key(
                scan_page,
                Version::Frame {
                    generation: 1,
                    frame: 2
                }
            ))
            .is_none());
        {
            let s = pool.shard(f.member.file, scan_page).unwrap().shard.read();
            assert!(
                s.ghosts.is_empty() && s.evicted_ghosts.is_empty(),
                "ScanTrial supersede must leave zero ghosts"
            );
        }
        assert_shard_invariants(&pool);

        // Contrast: once a `ScanTrial` page IS hit (proven reused -> `PromotedHot`), commit
        // refreshes it in place.
        assert!(pool.admit_and_insert_with_budget(
            k_scan_old,
            buffer(5),
            SHARDS * 2,
            0,
            ReadHint::Scan,
        ));
        assert!(pool.take_count(&k_scan_old).is_some());
        let buf_promoted = buffer(6);
        assert!(f.supersede_and_refresh_frame(scan_page, 1, 3, &buf_promoted));
        assert_eq!(pool.len(), 1);
        let k_scan_new = f.key(
            scan_page,
            Version::Frame {
                generation: 1,
                frame: 3,
            },
        );
        assert!(Arc::ptr_eq(
            &pool.take_count(&k_scan_new).unwrap(),
            &buf_promoted
        ));
        assert_shard_invariants(&pool);
    }

    /// Fix-C: replacing an unhit normal `Trial` entry preserves `trial ⊆ map` and `Trial`
    /// placement, and shrunk byte/page limits (`effective_limit == 0` or `!has_room`) safely fall
    /// back to eviction without leaking entries, bytes, or ghosts.
    #[test]
    fn fix_c_supersede_and_refresh_preserves_trial_invariant_and_shrunk_pool_bounds() {
        let published =
            std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(SHARDS * 4 * PAGE_UNIT));
        let limit_fn: ByteLimit = {
            let published = std::sync::Arc::clone(&published);
            std::sync::Arc::new(move || published.load(Ordering::SeqCst))
        };
        let pool = Arc::new(SharedPages::following(
            SHARDS * 4,
            SharedPageReads::Locked,
            limit_fn,
        ));
        let f = SharedFile::join(Arc::clone(&pool));

        // 1. Normal unhit `Trial` entry replaced in place keeps `trial ⊆ map` and `Trial` state.
        let p_trial = 5u64;
        let k1 = f.key(
            p_trial,
            Version::Frame {
                generation: 1,
                frame: 1,
            },
        );
        assert!(pool.admit_and_insert_with_budget(
            k1,
            buffer(1),
            SHARDS * 2,
            SHARDS * 4,
            ReadHint::Normal,
        ));
        let buf2 = buffer(2);
        assert!(f.supersede_and_refresh_frame(p_trial, 1, 2, &buf2));
        let k2 = f.key(
            p_trial,
            Version::Frame {
                generation: 1,
                frame: 2,
            },
        );
        {
            let s = pool.shard(f.member.file, p_trial).unwrap().shard.read();
            let entry = s.map.get(&k2).expect("refreshed trial key present");
            assert!(entry.is_on_trial());
            assert!(entry.leaves_ghost_on_trial_evict());
            assert_eq!(s.trial.len(), 1);
            assert_eq!(s.trial.iter().copied().collect::<Vec<_>>(), vec![k2]);
        }
        assert_shard_invariants(&pool);

        // 2. Oversized buffer exceeding shard byte limit (`most`) falls back to evict + B1 ghost.
        let oversized = Arc::new(Buffer::new(vec![7u8; PAGE_UNIT * 8]));
        assert!(!f.supersede_and_refresh_frame(p_trial, 1, 3, &oversized));
        assert_eq!(pool.len(), 0);
        assert_eq!(pool.bytes(), 0);
        {
            let s = pool.shard(f.member.file, p_trial).unwrap().shard.read();
            assert!(s.trial.is_empty());
            assert_eq!(
                s.ghosts.iter().copied().collect::<Vec<_>>(),
                vec![(f.member.file, p_trial)]
            );
        }
        assert_shard_invariants(&pool);

        // 3. Shrunk pool with `effective_limit == 0` on the same shard (which still holds
        // `p_trial`'s ghost from step 2): evicts old entry, refuses refresh, trims all ghosts on
        // the shard to zero, resets `ws_cap`, and leaks zero bytes.
        let p_shrink = p_trial + SHARDS as u64;
        let k_s1 = f.key(
            p_shrink,
            Version::Frame {
                generation: 1,
                frame: 1,
            },
        );
        pool.insert(k_s1, buffer(10));
        assert_eq!(pool.len(), 1);
        // Directly lower `limit_bytes` to 0 (simulating a concurrent limit drop before
        // `shrink_shards` reaches this shard).
        published.store(0, Ordering::SeqCst);
        pool.limit_bytes.store(0, Ordering::Release);
        assert!(!f.supersede_and_refresh_frame(p_shrink, 1, 2, &buffer(11)));
        assert_eq!(pool.len(), 0);
        assert_eq!(pool.bytes(), 0);
        {
            let s = pool.shard(f.member.file, p_shrink).unwrap().shard.read();
            assert!(s.ghosts.is_empty());
            assert!(s.evicted_ghosts.is_empty());
            assert_eq!(s.ws_cap, 0);
        }
        assert_shard_invariants(&pool);

        // 4. Nonzero shrunk limit (`limit = 1` page/shard) while 3 pages are resident on the same
        // shard: removing 1 leaves 2 >= limit, so `!has_room` -> refuses refresh, evicts old,
        // leaves B1 ghost, zero leak.
        published.store(SHARDS * 4 * PAGE_UNIT, Ordering::SeqCst);
        pool.limit_bytes
            .store(SHARDS * 4 * PAGE_UNIT, Ordering::Release);
        let p0 = 3u64;
        let p1 = p0 + SHARDS as u64;
        let p2 = p0 + 2 * SHARDS as u64;
        for p in [p0, p1, p2] {
            pool.insert(
                f.key(
                    p,
                    Version::Frame {
                        generation: 1,
                        frame: 1,
                    },
                ),
                buffer(20),
            );
        }
        assert_eq!(pool.len(), 3);
        published.store(SHARDS * PAGE_UNIT, Ordering::SeqCst);
        pool.limit_bytes
            .store(SHARDS * PAGE_UNIT, Ordering::Release);
        assert!(!f.supersede_and_refresh_frame(p0, 1, 2, &buffer(21)));
        assert_eq!(pool.len(), 2);
        assert!(pool
            .take_count(&f.key(
                p0,
                Version::Frame {
                    generation: 1,
                    frame: 1
                }
            ))
            .is_none());
        assert!(pool
            .take_count(&f.key(
                p0,
                Version::Frame {
                    generation: 1,
                    frame: 2
                }
            ))
            .is_none());
        {
            let s = pool.shard(f.member.file, p0).unwrap().shard.read();
            assert_eq!(s.ghosts.len(), 1);
            assert_eq!(
                s.ghosts.iter().copied().collect::<Vec<_>>(),
                vec![(f.member.file, p0)]
            );
        }
        // Now complete `shrink_shards` to bring the shard back under the lowered limit and check
        // all shard invariants hold cleanly.
        pool.shrink_shards();
        assert!(pool.len() <= 1);
        assert_shard_invariants(&pool);
    }
}
