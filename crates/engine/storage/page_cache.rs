use crate::sync::atomic::{AtomicU8, Ordering};
use crate::sync::Arc;
use rustc_hash::{FxHashMap as HashMap, FxHashSet};
use tracing::trace;

use crate::{
    storage::{btree::PinGuard, sqlite3_ondisk::DatabaseHeader},
    turso_assert, Buffer,
};

use super::pager::{Page, PageRef};

#[cfg(not(target_family = "wasm"))]
pub(crate) const DEFAULT_PAGE_CACHE_SIZE_IN_PAGES: usize = 2000;
#[cfg(target_family = "wasm")]
pub(crate) const DEFAULT_PAGE_CACHE_SIZE_IN_PAGES: usize = 100000;

/// Minimum safe cache size in pages.
/// This accounts for:
/// - Btree cursor stack (up to BTCURSOR_MAX_DEPTH = 20 pages)
/// - Balance operations (MAX_SIBLING_PAGES_TO_BALANCE = 5 new pages)
/// - State machine pages (freelist operations, header refs, etc.)
/// - Some buffer for concurrent operations
pub const MINIMUM_PAGE_CACHE_SIZE_IN_PAGES: usize = 200;

/// The spill threshold as a fraction of capacity.
const DEFAULT_SPILL_THRESHOLD_PERCENT: usize = 90;

#[derive(Debug, Copy, Eq, Hash, PartialEq, Clone)]
#[repr(transparent)]
pub struct PageCacheKey(usize);

const CLEAR: u8 = 0;
const REF_MAX: u8 = 3;

/// Index into `PageCache::entries`, or [`SlotIdx::NONE`] when absent.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
#[repr(transparent)]
struct SlotIdx(usize);

impl SlotIdx {
    const NONE: Self = Self(usize::MAX);

    #[inline]
    const fn is_null(self) -> bool {
        self.0 == Self::NONE.0
    }

    #[inline]
    const fn is_some(self) -> bool {
        self.0 != Self::NONE.0
    }

    #[inline]
    const fn index(self) -> usize {
        self.0
    }
}

/// An occupied entry in `PageCache`'s contiguous SIEVE slab.
struct CacheEntry {
    key: PageCacheKey,
    page: PageRef,
    /// Reference counter (SIEVE/GClock): starts at zero, bumped on access under the shared lock,
    /// decremented during eviction sweeps under the exclusive lock; only pages at 0 are evicted.
    ref_bit: AtomicU8,
    prev: SlotIdx,
    next: SlotIdx,
}

impl CacheEntry {
    /// Counts an access, up to `REF_MAX`. A load and a store, not a
    /// read-modify-write: hits that race each other may count once, which a
    /// recency hint allows, and no hit waits or retries.
    #[inline]
    fn bump_ref(&self) {
        let old = self.ref_bit.load(Ordering::Relaxed);
        if old < REF_MAX {
            self.ref_bit
                .store(old.saturating_add(1).min(REF_MAX), Ordering::Relaxed);
        }
    }

    /// Takes one access off the count, down to zero. Returns the old value.
    /// Called by the eviction sweep, under the cache's exclusive lock.
    #[inline]
    fn decrement_ref(&self) -> u8 {
        let old = self.ref_bit.load(Ordering::Relaxed);
        self.ref_bit.store(old.saturating_sub(1), Ordering::Relaxed);
        old
    }

    #[inline]
    fn ref_count(&self) -> u8 {
        self.ref_bit.load(Ordering::Relaxed)
    }
}

/// Explicit state of a slot in `PageCache::entries`.
enum CacheSlot {
    Occupied(CacheEntry),
    Vacant { next_free: SlotIdx },
}

/// Result returned when attempting to spill dirty pages from the cache.
#[derive(Debug)]
pub enum SpillResult {
    /// No spilling was needed (cache is below threshold)
    NotNeeded,
    /// Spilling is needed but disabled
    Disabled,
    /// Successfully collected dirty pages to spill
    PagesToSpill(Vec<PinGuard>),
    /// Cache is at capacity with only unevictable pages
    CacheFull,
}

/// PageCache implements a variation of the SIEVE algorithm backed by a contiguous indexed slab
/// (`entries`) storing a circular doubly-linked ring of occupied slots and a free list of vacant
/// slots. Each entry keeps a `ref_bit` to track recent accesses: set to `CLEAR` on insertion,
/// bumped on access, and decremented during eviction scans.
///
/// `clock_hand` points at the oldest unexamined slot in the circular ring. Sweep order follows
/// `next`; new pages are linked immediately before `clock_hand` (`prev` of `clock_hand`) so the
/// sweep examines them last (decision 19).
#[cfg_attr(feature = "aristo-instr", derive(aristo::instrument::Inspect))]
pub struct PageCache {
    /// Capacity in pages
    capacity: usize,
    /// Map of Key -> slab slot index in `entries`
    map: HashMap<PageCacheKey, SlotIdx>,
    /// Contiguous indexed slab of SIEVE ring entries and free-list slots (grows lazily).
    entries: Vec<CacheSlot>,
    /// Clock hand cursor for SIEVE eviction (`SlotIdx::NONE` when empty).
    clock_hand: SlotIdx,
    /// Head of intrusive singly-linked free list of `CacheSlot::Vacant` slots.
    free_head: SlotIdx,
    /// Threshold number of pages at which we start spilling dirty pages.
    #[cfg_attr(feature = "aristo-instr", inspect)]
    spill_threshold: usize,
    spill_enabled: bool,
    /// Conservative estimation of pages that are evictable based on dirty/spilled state.
    #[cfg_attr(feature = "aristo-instr", inspect)]
    evictable_count: usize,
    /// Amphora (G3 step 3, `docs/design/store.md` decision 42): the plain page the last eviction
    /// left with no other holder, with its buffer, for the next miss to read into (`pcache1`
    /// recycles the page a fetch evicts, `pcache1FetchStage2`). At most one: the page an eviction
    /// frees, taken by the read that follows it.
    spare: Option<PageRef>,
    /// Amphora: spare pages taken or recycled in place by misses so far.
    recycled: u64,
    /// Amphora (W3E): clean cached pages loaded from WAL frames, bounded by `map.len()`.
    /// Lets snapshot advance and idle-reader reclamation evict superseded/backfilled WAL-frame
    /// `Arc<Buffer>` references in O(|wal_frames|) without scanning hot `Version::File` pages.
    wal_frames: FxHashSet<PageCacheKey>,
}

crate::assert::assert_send_sync!(PageCache);

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum CacheError {
    #[error("{0}")]
    InternalError(String),
    #[error("page {pgno} is locked")]
    Locked { pgno: usize },
    #[error("page {pgno} is dirty")]
    Dirty { pgno: usize },
    #[error("page {pgno} is pinned")]
    Pinned { pgno: usize },
    #[error("Page cache is full")]
    Full,
    #[error("key already exists")]
    KeyExists,
    /// Amphora (QT.6): the key holds another copy of the page, which a reader that also missed
    /// read and inserted first (two morsel workers loading one page at once).
    /// [`PageCache::insert_or_get`] hands that copy back.
    #[error("the page is cached as another copy")]
    KeyHeld,
}

/// What a lookup under the cache's shared lock found (`PageCache::get_shared`).
pub enum SharedLookup {
    Hit(PageRef),
    Miss,
    /// The page is in the cache but neither loaded nor being read: an aborted
    /// read left it, and `get`, under the exclusive lock, deletes it.
    NeedsExclusive,
}

#[derive(Debug, PartialEq)]
pub enum CacheResizeResult {
    Done,
    PendingEvictions,
}

impl PageCacheKey {
    pub fn new(pgno: usize) -> Self {
        Self(pgno)
    }
}

impl PageCache {
    #[cfg(not(target_family = "wasm"))]
    pub fn new(capacity: usize) -> Self {
        Self::new_with_spill(capacity, true)
    }
    #[cfg(target_family = "wasm")]
    pub fn new(capacity: usize) -> Self {
        Self::new_with_spill(capacity, false)
    }

    /// Create a new PageCache with explicit spill control.
    fn new_with_spill(capacity: usize, spill_enabled: bool) -> Self {
        let spill_threshold = capacity
            .saturating_mul(DEFAULT_SPILL_THRESHOLD_PERCENT)
            .checked_div(100)
            .unwrap_or(0);
        Self {
            capacity,
            map: HashMap::default(),
            entries: Vec::new(),
            clock_hand: SlotIdx::NONE,
            free_head: SlotIdx::NONE,
            spill_threshold: spill_threshold.max(1),
            spill_enabled,
            evictable_count: 0,
            spare: None,
            recycled: 0,
            wal_frames: FxHashSet::default(),
        }
    }

    /// Amphora (decision 42): the page the last eviction left spare, for a miss to read into.
    pub fn take_spare(&mut self) -> Option<PageRef> {
        let spare = self.spare.take();
        if spare.is_some() {
            self.recycled = self.recycled.saturating_add(1);
        }
        spare
    }

    /// Amphora (decision 42): spare pages misses have taken or recycled in place.
    pub fn recycled(&self) -> u64 {
        self.recycled
    }

    #[inline]
    fn entry(&self, idx: SlotIdx) -> Option<&CacheEntry> {
        match self.entries.get(idx.index()) {
            Some(CacheSlot::Occupied(entry)) => Some(entry),
            _ => None,
        }
    }

    #[inline]
    fn entry_mut(&mut self, idx: SlotIdx) -> Option<&mut CacheEntry> {
        match self.entries.get_mut(idx.index()) {
            Some(CacheSlot::Occupied(entry)) => Some(entry),
            _ => None,
        }
    }

    fn alloc_slot(&mut self, key: PageCacheKey, page: PageRef) -> SlotIdx {
        if self.free_head.is_some() {
            let free = self.free_head;
            if let Some(slot) = self.entries.get_mut(free.index()) {
                if let CacheSlot::Vacant { next_free } = *slot {
                    self.free_head = next_free;
                    *slot = CacheSlot::Occupied(CacheEntry {
                        key,
                        page,
                        ref_bit: AtomicU8::new(CLEAR),
                        prev: free,
                        next: free,
                    });
                    return free;
                }
            }
        }
        let idx = SlotIdx(self.entries.len());
        self.entries.push(CacheSlot::Occupied(CacheEntry {
            key,
            page,
            ref_bit: AtomicU8::new(CLEAR),
            prev: idx,
            next: idx,
        }));
        idx
    }

    fn free_slot(&mut self, idx: SlotIdx) -> Option<CacheEntry> {
        let slot = self.entries.get_mut(idx.index())?;
        let old = std::mem::replace(
            slot,
            CacheSlot::Vacant {
                next_free: self.free_head,
            },
        );
        match old {
            CacheSlot::Occupied(entry) => {
                self.free_head = idx;
                Some(entry)
            }
            CacheSlot::Vacant { next_free } => {
                *slot = CacheSlot::Vacant { next_free };
                None
            }
        }
    }

    /// Advances the clock hand to the next entry in the circular ring.
    #[inline]
    fn advance_clock_hand(&mut self) {
        if self.clock_hand.is_null() {
            return;
        }
        self.clock_hand = self
            .entry(self.clock_hand)
            .map_or(SlotIdx::NONE, |entry| entry.next);
    }

    /// Detaches occupied slot `idx` from the circular ring and advances `clock_hand` if it
    /// pointed at `idx`. Leaves `entries[idx]` occupied for the caller to free or reuse.
    fn unlink(&mut self, idx: SlotIdx) {
        let Some((prev, next)) = self.entry(idx).map(|entry| (entry.prev, entry.next)) else {
            return;
        };
        if prev == idx || next == idx {
            if self.clock_hand == idx {
                self.clock_hand = SlotIdx::NONE;
            }
            return;
        }
        if self.clock_hand == idx {
            self.clock_hand = next;
        }
        if let Some(prev_entry) = self.entry_mut(prev) {
            prev_entry.next = next;
        }
        if let Some(next_entry) = self.entry_mut(next) {
            next_entry.prev = prev;
        }
    }

    /// Links detached occupied slot `idx` immediately before `clock_hand` (decision 19) so the
    /// SIEVE sweep reaches it last, or initializes `clock_hand` when the ring is empty.
    fn link_before_hand(&mut self, idx: SlotIdx) {
        if self.clock_hand.is_null() {
            if let Some(entry) = self.entry_mut(idx) {
                entry.prev = idx;
                entry.next = idx;
            }
            self.clock_hand = idx;
            return;
        }
        let hand = self.clock_hand;
        let Some(hand_prev) = self.entry(hand).map(|entry| entry.prev) else {
            return;
        };
        if let Some(entry) = self.entry_mut(idx) {
            entry.prev = hand_prev;
            entry.next = hand;
        }
        if let Some(prev_entry) = self.entry_mut(hand_prev) {
            prev_entry.next = idx;
        }
        if let Some(hand_entry) = self.entry_mut(hand) {
            hand_entry.prev = idx;
        }
    }

    /// Compacts all live ring entries densely into `0..self.len()` starting at `clock_hand`,
    /// preserving exact SIEVE order and `ref_bit` values while dropping vacant slots.
    fn compact_slab(&mut self) {
        if self.map.is_empty() {
            self.entries.clear();
            self.entries.shrink_to_fit();
            self.clock_hand = SlotIdx::NONE;
            self.free_head = SlotIdx::NONE;
            return;
        }
        let expected = self.map.len();
        let mut compacted: Vec<CacheSlot> = Vec::with_capacity(expected);
        let mut cur = self.clock_hand;
        while compacted.len() < expected && cur.is_some() {
            let Some(slot) = self.entries.get_mut(cur.index()) else {
                break;
            };
            let taken = std::mem::replace(
                slot,
                CacheSlot::Vacant {
                    next_free: SlotIdx::NONE,
                },
            );
            let CacheSlot::Occupied(entry) = taken else {
                break;
            };
            cur = entry.next;
            compacted.push(CacheSlot::Occupied(entry));
        }
        let actual = compacted.len();
        for (pos, slot) in compacted.iter_mut().enumerate() {
            if let CacheSlot::Occupied(entry) = slot {
                let prev = if pos == 0 {
                    actual.saturating_sub(1)
                } else {
                    pos.saturating_sub(1)
                };
                let next_pos = pos.saturating_add(1);
                let next = if next_pos >= actual { 0 } else { next_pos };
                entry.prev = SlotIdx(prev);
                entry.next = SlotIdx(next);
                self.map.insert(entry.key, SlotIdx(pos));
            }
        }
        self.entries = compacted;
        self.clock_hand = if actual == 0 {
            SlotIdx::NONE
        } else {
            SlotIdx(0)
        };
        self.free_head = SlotIdx::NONE;
    }

    /// Reclaims excess slab slots once temporary `force_insert_page` overflow has drained back
    /// within `self.capacity`. Steady-state caches never cross `self.capacity`.
    #[inline]
    fn maybe_compact_overflow(&mut self) {
        if self.entries.len() > self.capacity && self.len() <= self.capacity {
            self.compact_slab();
            if self.entries.capacity() > self.capacity {
                self.entries.shrink_to(self.capacity);
            }
            if self.map.capacity() > self.capacity {
                self.map.shrink_to(self.capacity);
            }
            if self.wal_frames.capacity() > self.capacity {
                self.wal_frames.shrink_to(self.capacity);
            }
        }
    }

    pub fn contains_key(&self, key: &PageCacheKey) -> bool {
        self.map.contains_key(key)
    }

    #[inline]
    pub fn insert(&mut self, key: PageCacheKey, value: PageRef) -> Result<(), CacheError> {
        self._insert(key, value, false, false)
    }

    /// Amphora (QT.6): inserts `value` under `key`, or, when another copy of the page holds the
    /// key already (a reader that missed too read it and inserted first), leaves that copy and
    /// returns it, so every reader of the page shares one frame. One call under the cache's
    /// exclusive lock, so no reader sees the key change between its miss and its insert. `force`
    /// admits the page over capacity, as [`PageCache::force_insert_page`] does.
    pub fn insert_or_get(
        &mut self,
        key: PageCacheKey,
        value: PageRef,
        force: bool,
    ) -> Result<Option<PageRef>, CacheError> {
        let inserted = if force {
            self.force_insert_page(key, value)
        } else {
            self.insert(key, value)
        };
        match inserted {
            Ok(()) | Err(CacheError::KeyExists) => Ok(None),
            Err(CacheError::KeyHeld) => {
                let idx = *self
                    .map
                    .get(&key)
                    .ok_or_else(|| CacheError::InternalError("a held key has no entry".into()))?;
                let entry = self.entry(idx).ok_or_else(|| {
                    CacheError::InternalError("a held key has a vacant slot".into())
                })?;
                Ok(Some(entry.page.clone()))
            }
            Err(error) => Err(error),
        }
    }

    /// Amphora (R4, decision 42): inserts a shared L2-hit buffer on the plain page path under
    /// one exclusive lock. When the cache is full, detaches one victim slot in place and reuses
    /// both its slab slot and its `Arc<Page>` via [`Page::recycle_shared`] with zero heap
    /// allocations. When `key` already exists (QT.6 race), bumps its ref count and returns the
    /// resident `PageRef`. On [`CacheError::Full`], returns `buffer` intact to the caller.
    pub fn insert_shared_plain(
        &mut self,
        key: PageCacheKey,
        page_idx: usize,
        mut buffer: Arc<Buffer>,
        wal_version: Option<(u32, u64)>,
    ) -> std::result::Result<PageRef, (CacheError, Arc<Buffer>)> {
        trace!("insert_shared_plain(key={:?})", key);

        if let Some(&idx) = self.map.get(&key) {
            let needs_evict = match self.entry(idx) {
                Some(entry) => !entry.page.is_loaded() && !entry.page.is_locked(),
                None => {
                    return Err((
                        CacheError::InternalError("map points to vacant slot".into()),
                        buffer,
                    ));
                }
            };
            if needs_evict {
                if let Err(err) = self._delete(key, true) {
                    return Err((err, buffer));
                }
            } else {
                let Some(entry) = self.entry(idx) else {
                    return Err((
                        CacheError::InternalError("map points to vacant slot".into()),
                        buffer,
                    ));
                };
                entry.bump_ref();
                return Ok(entry.page.clone());
            }
        }

        let reused_slot = match self.make_room_for_reusing(1, false) {
            Ok(slot) => slot,
            Err(err) => return Err((err, buffer)),
        };

        let tracks_wal = wal_version.is_some_and(|(_, frame)| frame != 0);

        let (idx, result) = if let Some(victim_idx) = reused_slot {
            let Some(entry) = self.entry_mut(victim_idx) else {
                return Err((
                    CacheError::InternalError("evicted slot is vacant".into()),
                    buffer,
                ));
            };
            let recycled_in_place = if entry.page.is_plain() {
                match Page::recycle_shared(&mut entry.page, page_idx, buffer, wal_version) {
                    Ok(()) => true,
                    Err(returned_buf) => {
                        entry.page =
                            Arc::new(Page::new_plain_shared(page_idx, returned_buf, wal_version));
                        false
                    }
                }
            } else {
                entry.page.clear_loaded();
                let _ = entry.page.get().take_buffer();
                entry.page = Arc::new(Page::new_plain_shared(page_idx, buffer, wal_version));
                false
            };
            entry.key = key;
            *entry.ref_bit.get_mut() = CLEAR;
            entry.prev = victim_idx;
            entry.next = victim_idx;
            let result = entry.page.clone();
            if recycled_in_place {
                self.recycled = self.recycled.saturating_add(1);
            }
            (victim_idx, result)
        } else {
            let page = if let Some(mut spare_page) = self.spare.take() {
                match Page::recycle_shared(&mut spare_page, page_idx, buffer, wal_version) {
                    Ok(()) => {
                        self.recycled = self.recycled.saturating_add(1);
                        spare_page
                    }
                    Err(returned_buf) => {
                        buffer = returned_buf;
                        Arc::new(Page::new_plain_shared(page_idx, buffer, wal_version))
                    }
                }
            } else {
                Arc::new(Page::new_plain_shared(page_idx, buffer, wal_version))
            };
            let result = page.clone();
            let idx = self.alloc_slot(key, page);
            (idx, result)
        };

        self.link_before_hand(idx);
        self.map.insert(key, idx);

        if page_idx != DatabaseHeader::PAGE_ID {
            self.evictable_count = self.evictable_count.saturating_add(1);
        }
        if tracks_wal {
            self.wal_frames.insert(key);
        }
        self.maybe_compact_overflow();

        Ok(result)
    }

    #[inline]
    fn upsert_page(&mut self, key: PageCacheKey, value: PageRef) -> Result<(), CacheError> {
        self._insert(key, value, true, false)
    }

    /// Insert or replace a page, exceeding the cache capacity if eviction
    /// cannot make room.
    ///
    /// Savepoint rollback uses this while restoring subjournaled before-images:
    /// rollback must restore every page it journaled even when the cache is full
    /// of dirty pages that cannot be evicted yet. Normal cache insertions still
    /// enforce capacity and will drain the temporary excess as pages become
    /// spillable or clean.
    pub fn force_upsert_page(
        &mut self,
        key: PageCacheKey,
        value: PageRef,
    ) -> Result<(), CacheError> {
        match self.upsert_page(key, value.clone()) {
            Err(CacheError::Full) => self._insert(key, value, true, true),
            result => result,
        }
    }

    /// Insert a page, exceeding the cache capacity if eviction cannot make
    /// room.
    ///
    /// The capacity is a soft limit, as in SQLite: when a normal insert
    /// fails with [`CacheError::Full`] every resident page is unevictable
    /// (pinned, held by a cursor, or dirty and unspillable), so refusing the
    /// insert cannot reclaim any memory — the page and its buffer are
    /// already allocated — it can only fail the statement. Admit the page
    /// over capacity instead; subsequent inserts drain the excess back under
    /// capacity as pages become evictable again.
    pub fn force_insert_page(
        &mut self,
        key: PageCacheKey,
        value: PageRef,
    ) -> Result<(), CacheError> {
        match self.insert(key, value.clone()) {
            Err(CacheError::Full) => self._insert(key, value, false, true),
            result => result,
        }
    }

    fn _insert(
        &mut self,
        key: PageCacheKey,
        value: PageRef,
        update_in_place: bool,
        bypass_capacity: bool,
    ) -> Result<(), CacheError> {
        trace!("insert(key={:?})", key);

        if let Some(&idx) = self.map.get(&key) {
            let needs_evict = match self.entry(idx) {
                Some(entry) => !entry.page.is_loaded() && !entry.page.is_locked(),
                None => {
                    return Err(CacheError::InternalError(
                        "map points to vacant slot".into(),
                    ));
                }
            };
            if needs_evict {
                // evict, then continue with fresh insert
                self._delete(key, true)?;
            } else {
                let Some(entry) = self.entry_mut(idx) else {
                    return Err(CacheError::InternalError(
                        "map points to vacant slot".into(),
                    ));
                };
                entry.bump_ref();
                if update_in_place {
                    let old_evictable = Self::counted_as_evictable(&entry.page);
                    let new_evictable = Self::counted_as_evictable(&value);
                    let tracks_wal = value.has_shared_wal_version() && !value.is_dirty();
                    entry.page = value;
                    if old_evictable && !new_evictable {
                        self.evictable_count = self.evictable_count.saturating_sub(1);
                    } else if !old_evictable && new_evictable {
                        self.evictable_count = self.evictable_count.saturating_add(1);
                    }
                    if tracks_wal {
                        self.wal_frames.insert(key);
                    } else {
                        self.wal_frames.remove(&key);
                    }
                    return Ok(());
                }
                // Amphora (QT.6): a typed refusal, not a panic: the first copy stays.
                if !Arc::ptr_eq(&entry.page, &value) {
                    return Err(CacheError::KeyHeld);
                }
                return Err(CacheError::KeyExists);
            }
        }

        // Key doesn't exist, proceed with new entry (reusing evicted slab slot when full).
        let reused_slot = self.make_room_for_reusing(1, bypass_capacity)?;

        let is_evictable = Self::counted_as_evictable(&value);
        let tracks_wal = value.has_shared_wal_version() && !value.is_dirty();

        let idx = if let Some(victim_idx) = reused_slot {
            let Some(entry) = self.entry_mut(victim_idx) else {
                return Err(CacheError::InternalError("evicted slot is vacant".into()));
            };
            let old_page = std::mem::replace(&mut entry.page, value);
            entry.key = key;
            *entry.ref_bit.get_mut() = CLEAR;
            entry.prev = victim_idx;
            entry.next = victim_idx;

            old_page.clear_loaded();
            // Amphora (decision 42): a plain page no one else holds keeps its buffer, to be
            // the next miss's (`take_spare`); a shared page's buffer is the pool's.
            let spare = old_page.is_plain() && !old_page.is_shared();
            if spare {
                self.spare = Some(old_page);
            } else {
                let _ = old_page.get().take_buffer();
            }
            victim_idx
        } else {
            self.alloc_slot(key, value)
        };

        // Amphora (decision 19, lane Q2): link immediately before `clock_hand` so the sweep
        // examines this entry after every page already cached.
        self.link_before_hand(idx);
        self.map.insert(key, idx);

        if is_evictable {
            self.evictable_count = self.evictable_count.saturating_add(1);
        }
        if tracks_wal {
            self.wal_frames.insert(key);
        }
        self.maybe_compact_overflow();

        Ok(())
    }

    fn _delete(&mut self, key: PageCacheKey, clean_page: bool) -> Result<(), CacheError> {
        let Some(&idx) = self.map.get(&key) else {
            return Ok(());
        };

        let Some(entry) = self.entry(idx) else {
            self.map.remove(&key);
            self.wal_frames.remove(&key);
            return Ok(());
        };
        let page = &entry.page;

        if page.is_locked() {
            return Err(CacheError::Locked {
                pgno: page.get().id(),
            });
        }
        if page.is_dirty() {
            return Err(CacheError::Dirty {
                pgno: page.get().id(),
            });
        }
        if page.is_pinned() {
            return Err(CacheError::Pinned {
                pgno: page.get().id(),
            });
        }

        let was_evictable = Self::counted_as_evictable(page);

        if clean_page {
            page.clear_loaded();
            let _ = page.get().take_buffer();
        }

        self.map.remove(&key);
        self.wal_frames.remove(&key);
        self.unlink(idx);
        let _ = self.free_slot(idx);

        if was_evictable {
            self.evictable_count = self.evictable_count.saturating_sub(1);
        }
        if self.map.is_empty() {
            self.entries.clear();
            self.free_head = SlotIdx::NONE;
            if self.entries.capacity() > self.capacity {
                self.entries.shrink_to(self.capacity);
            }
        } else {
            self.maybe_compact_overflow();
        }

        Ok(())
    }

    #[inline]
    /// Deletes a page from the cache
    pub fn delete(&mut self, key: PageCacheKey) -> Result<(), CacheError> {
        trace!("cache_delete(key={:?})", key);
        self._delete(key, true)
    }

    /// Test-only: evict every clean, unpinned page, exactly as sustained cache
    /// pressure through `evict_one` eventually would (buffer taken, page unloaded),
    /// but deterministically and without the clock's second-chance heuristics.
    #[cfg(test)]
    pub fn test_evict_all_unpinned_clean(&mut self) {
        let keys: Vec<PageCacheKey> = self.map.keys().copied().collect();
        for key in keys {
            let _ = self._delete(key, true);
        }
    }

    #[inline]
    pub fn get(&mut self, key: &PageCacheKey) -> crate::Result<Option<PageRef>> {
        let Some(&idx) = self.map.get(key) else {
            return Ok(None);
        };
        let Some(entry) = self.entry(idx) else {
            return Ok(None);
        };
        let page = entry.page.clone();

        // Because we can abort a read_page completion, this means a page can be in the cache but be unloaded and unlocked.
        // However, if we do not evict that page from the page cache, we will return an unloaded page later which will trigger
        // assertions later on. This is worsened by the fact that page cache is not per `Statement`, so you can abort a completion
        // in one Statement, and trigger some error in the next one if we don't evict the page here.
        if !page.is_loaded() && !page.is_locked() {
            self.delete(*key)?;
            return Ok(None);
        }

        entry.bump_ref();
        Ok(Some(page))
    }

    /// A lookup under the cache's shared lock: a hit takes no exclusive lock,
    /// so lookups by many readers at once (a B-tree descent's three or four
    /// pages each) don't serialize on the cache (docs/design/executor.md,
    /// decision 7; QT.3).
    #[inline]
    pub fn get_shared(&self, key: &PageCacheKey) -> SharedLookup {
        let Some(&idx) = self.map.get(key) else {
            return SharedLookup::Miss;
        };
        let Some(entry) = self.entry(idx) else {
            return SharedLookup::NeedsExclusive;
        };
        // `get` deletes such a page, which takes the exclusive lock.
        if !entry.page.is_loaded() && !entry.page.is_locked() {
            return SharedLookup::NeedsExclusive;
        }
        entry.bump_ref();
        SharedLookup::Hit(entry.page.clone())
    }

    #[inline]
    pub fn peek(&mut self, key: &PageCacheKey, touch: bool) -> Option<PageRef> {
        let &idx = self.map.get(key)?;
        let entry = self.entry(idx)?;
        if touch {
            entry.bump_ref();
        }
        Some(entry.page.clone())
    }

    /// Resizes the cache to a new capacity.
    /// If shrinking, attempts to evict pages. if growing, increases capacity.
    pub fn resize(&mut self, new_cap: usize) -> CacheResizeResult {
        if new_cap == self.capacity {
            return CacheResizeResult::Done;
        }
        // Evict entries one by one until we're at new capacity
        while new_cap < self.len() {
            if self.evict_one().is_err() {
                return CacheResizeResult::PendingEvictions;
            }
        }
        self.capacity = new_cap;
        self.spill_threshold = new_cap
            .saturating_mul(DEFAULT_SPILL_THRESHOLD_PERCENT)
            .checked_div(100)
            .unwrap_or(0)
            .max(1);
        if self.entries.len() > new_cap {
            self.compact_slab();
        }
        if self.entries.capacity() > new_cap {
            self.entries.shrink_to(new_cap);
        }
        if self.map.capacity() > new_cap {
            self.map.shrink_to(new_cap);
        }
        if self.wal_frames.capacity() > new_cap {
            self.wal_frames.shrink_to(new_cap);
        }
        CacheResizeResult::Done
    }

    /// Returns true if the cache is at or above the spill threshold and spilling is enabled.
    /// This indicates that dirty pages should be flushed to make room for new pages.
    #[inline]
    pub fn needs_spill(&mut self) -> bool {
        let len = self.len();

        if len < self.spill_threshold || !self.spill_enabled {
            return false;
        }

        let needed_evictable = len.saturating_sub(self.spill_threshold);

        // Fast path: use tracked evictable_count to avoid O(n) scan:
        // evictable_count is a conservative upper bound on evictable pages,
        // Empty slots also count as available room since make_room_for uses them first.
        // Calculate if we have enough room (evictable + empty slots) and won't need to spill.
        let empty_slots = self.capacity.saturating_sub(len);
        let available_room = self.evictable_count.saturating_add(empty_slots);
        if available_room >= needed_evictable {
            return false;
        }

        // Slow path: do the full count since our estimate suggests we might need to spill.
        // The actual count may be lower than evictable_count due to locked/pinned pages.
        // Amphora: the count is kept. A commit cleans its pages in the WAL
        // (`finalize_committed_pages`), which doesn't tell the cache, so the tracked count only
        // falls between counts: without this, once enough commits had gone by, every page
        // brought in counted the whole cache again (5% of Amphora's writer's time).
        let evictable = self.count_evictable_pages();
        self.evictable_count = evictable;
        evictable < needed_evictable
    }

    #[inline]
    /// Count pages that can be evicted without spilling.
    ///
    /// Verification-only: `expose_pub` raises this to a public
    /// `inspect_count_evictable_pages()` so the aretta-books harness can read
    /// the O(n) ground-truth evictable count (aretta-books accessor A-05).
    /// NEVER use in production.
    #[cfg_attr(
        feature = "aristo-instr",
        aristo::instrument::expose_pub(as = "inspect_count_evictable_pages")
    )]
    fn count_evictable_pages(&self) -> usize {
        self.map
            .values()
            .filter(|&&idx| self.entry(idx).is_some_and(|e| Self::evictable(&e.page)))
            .count()
    }

    /// Check if spilling is enabled for this cache.
    #[inline]
    pub fn is_spill_enabled(&self) -> bool {
        self.spill_enabled
    }

    /// Enable or disable spilling for this cache.
    pub fn set_spill_enabled(&mut self, enabled: bool) {
        self.spill_enabled = enabled;
    }

    #[inline]
    fn spillable(page: &PageRef) -> bool {
        page.is_dirty()
            && !page.is_spilled()
            && !page.is_locked()
            && !page.is_pinned()
            && Arc::strong_count(page) == 1
            && page.get().id().ne(&DatabaseHeader::PAGE_ID)
            && page.get().overflow_cells.is_empty()
    }

    #[inline]
    /// Check if a page should be counted as evictable for tracking purposes.
    /// This is a conservative check that ignores locked/pinned/strong_count state
    /// since those are typically short-lived. We track based on dirty/spilled state.
    fn counted_as_evictable(page: &PageRef) -> bool {
        // Page 1 is never evictable
        if page.get().id() == DatabaseHeader::PAGE_ID {
            return false;
        }
        // A page is evictable if it's clean OR spilled
        !page.is_dirty() || page.is_spilled()
    }

    /// Notify the cache that a page has become dirty.
    /// This should be called when a page transitions from clean/spilled to dirty.
    /// The page must already be in the cache.
    pub fn notify_page_dirty(&mut self, key: PageCacheKey) {
        self.wal_frames.remove(&key);
        if let Some(entry) = self.map.get(&key).and_then(|&idx| self.entry(idx)) {
            if entry.page.get().id() != DatabaseHeader::PAGE_ID {
                self.evictable_count = self.evictable_count.saturating_sub(1);
            }
        }
    }

    /// Notify the cache that a page has been spilled.
    /// This should be called when a page transitions from dirty to spilled.
    /// The page must already be in the cache.
    pub fn notify_page_spilled(&mut self, key: PageCacheKey) {
        if let Some(entry) = self.map.get(&key).and_then(|&idx| self.entry(idx)) {
            if entry.page.get().id() != DatabaseHeader::PAGE_ID {
                self.evictable_count = self.evictable_count.saturating_add(1);
            }
        }
    }

    /// Get the current evictable page count (for diagnostics/testing).
    #[cfg(test)]
    fn evictable_count(&self) -> usize {
        self.evictable_count
    }

    /// Collect dirty pages that can be spilled to make room in the cache.
    /// Pages that are locked or pinned are skipped.
    fn collect_spillable_pages(&self, max_pages: usize) -> Vec<PinGuard> {
        if !self.spill_enabled || max_pages == 0 {
            return Vec::new();
        }
        const EST_SPILL: usize = 128;
        let mut spillable: Vec<PinGuard> = Vec::with_capacity(EST_SPILL);

        for &idx in self.map.values() {
            if let Some(entry) = self.entry(idx) {
                let page = &entry.page;
                if Self::spillable(page) {
                    spillable.push(PinGuard::new(page.clone()));
                }
                if spillable.len() >= max_pages {
                    break;
                }
            }
        }
        spillable.sort_by_key(|pg| pg.get().id());
        spillable
    }

    /// Check if the cache needs spilling and return appropriate result.
    /// This is the main entry point for the spilling check during insertion.
    pub fn check_spill(&mut self, max_pages: usize) -> SpillResult {
        if !self.needs_spill() {
            return SpillResult::NotNeeded;
        }

        let pages = self.collect_spillable_pages(max_pages);
        if pages.is_empty() {
            SpillResult::CacheFull
        } else {
            SpillResult::PagesToSpill(pages)
        }
    }

    /// Ensures at least `n` free slots are available.
    ///
    /// Verification-only: the `aristo-instr` `expose_pub` raises this to a public
    /// `inspect_make_room_for()` so the aretta-books page-cache conformance harness
    /// can drive the real SIEVE eviction sweep directly (aretta-books accessor A-29).
    /// NEVER use in production.
    #[cfg(feature = "aristo-instr")]
    #[aristo::instrument::expose_pub(as = "inspect_make_room_for")]
    fn make_room_for(&mut self, n: usize, bypass_capacity: bool) -> Result<(), CacheError> {
        if bypass_capacity {
            return Ok(());
        }
        if n > self.capacity {
            return Err(CacheError::Full);
        }

        let target_len = self.capacity.saturating_sub(n);
        while self.len() > target_len {
            self.evict_one()?;
        }
        Ok(())
    }

    /// Ensures room for `n` new entries, draining any over-capacity excess via full evictions
    /// and detaching the final victim slot in place (when eviction is required) so the caller
    /// can reuse the slab slot and its `Arc<Page>` without freeing or reallocating.
    fn make_room_for_reusing(
        &mut self,
        n: usize,
        bypass_capacity: bool,
    ) -> Result<Option<SlotIdx>, CacheError> {
        if bypass_capacity {
            return Ok(None);
        }
        if n > self.capacity {
            return Err(CacheError::Full);
        }

        let target_len = self.capacity.saturating_sub(n);
        if self.len() <= target_len {
            return Ok(None);
        }
        let last_before_target = target_len.saturating_add(1);
        while self.len() > last_before_target {
            self.evict_one()?;
        }
        self.evict_victim_slot().map(Some)
    }

    #[inline]
    fn evictable(page: &PageRef) -> bool {
        (!page.is_dirty() || page.is_spilled())
            && !page.is_locked()
            && !page.is_pinned()
            && page.get().id().ne(&DatabaseHeader::PAGE_ID)
            && Arc::strong_count(page) == 1
    }

    /// Sweeps from `clock_hand` using SIEVE, detaching one evictable victim from `map`,
    /// `wal_frames`, the circular ring, and `evictable_count`, and returning its still-occupied
    /// slab index for either in-place reuse or slot release.
    fn evict_victim_slot(&mut self) -> Result<SlotIdx, CacheError> {
        if self.len() == 0 {
            return Err(CacheError::InternalError(
                "Cannot evict from empty cache".into(),
            ));
        }

        let mut examined = 0usize;
        let max_examinations = self
            .len()
            .saturating_mul(usize::from(REF_MAX).saturating_add(1));

        while examined < max_examinations {
            turso_assert!(
                self.clock_hand.is_some(),
                "page_cache: clock hand is null during eviction",
                { "entries": self.len() }
            );

            let idx = self.clock_hand;
            let Some(entry) = self.entry(idx) else {
                return Err(CacheError::InternalError(
                    "page_cache: clock hand points to vacant slot".into(),
                ));
            };
            let key = entry.key;
            let evictable = Self::evictable(&entry.page);
            let ref_count = entry.ref_count();

            if evictable && ref_count == CLEAR {
                turso_assert!(
                    Self::counted_as_evictable(&entry.page),
                    "mismatched evictable count state"
                );
                self.unlink(idx);
                self.map.remove(&key);
                self.wal_frames.remove(&key);
                self.evictable_count = self.evictable_count.saturating_sub(1);
                return Ok(idx);
            } else if evictable {
                entry.decrement_ref();
                self.advance_clock_hand();
                examined = examined.saturating_add(1);
            } else {
                self.advance_clock_hand();
                examined = examined.saturating_add(1);
            }
        }

        Err(CacheError::Full)
    }

    /// Evicts a single page using the SIEVE algorithm and returns its slot to the free list.
    fn evict_one(&mut self) -> Result<(), CacheError> {
        let idx = self.evict_victim_slot()?;
        if let Some(entry) = self.free_slot(idx) {
            let page = entry.page;
            page.clear_loaded();
            // Amphora (decision 42): a plain page no one else holds keeps its buffer, to be
            // the next miss's (`take_spare`); a shared page's buffer is the pool's.
            let spare = page.is_plain() && !page.is_shared();
            if spare {
                self.spare = Some(page);
            } else {
                let _ = page.get().take_buffer();
            }
        }
        if self.map.is_empty() {
            self.entries.clear();
            self.free_head = SlotIdx::NONE;
            if self.entries.capacity() > self.capacity {
                self.entries.shrink_to(self.capacity);
            }
        } else {
            self.maybe_compact_overflow();
        }
        Ok(())
    }

    pub fn clear(&mut self, clear_dirty: bool) -> Result<(), CacheError> {
        for &idx in self.map.values() {
            if let Some(entry) = self.entry(idx) {
                if entry.page.is_dirty() && !clear_dirty {
                    return Err(CacheError::Dirty {
                        pgno: entry.page.get().id(),
                    });
                }
            }
        }

        for &idx in self.map.values() {
            if let Some(entry) = self.entry(idx) {
                entry.page.clear_loaded();
                let _ = entry.page.get().take_buffer();
            }
        }

        self.map.clear();
        self.map.shrink_to_fit();
        self.wal_frames.clear();
        self.wal_frames.shrink_to_fit();
        self.entries.clear();
        self.entries.shrink_to_fit();
        self.clock_hand = SlotIdx::NONE;
        self.free_head = SlotIdx::NONE;
        self.evictable_count = 0;
        self.spare = None;
        Ok(())
    }

    /// Amphora (W3E): whether this cache currently tracks any clean pages loaded from WAL frames.
    #[inline]
    pub fn has_wal_frames(&self) -> bool {
        !self.wal_frames.is_empty()
    }

    /// Amphora (W3E): whether a cached clean page can be dropped safely right now (no active
    /// cursor, pin, I/O lock, or dirty state). Reading `&entry.page` directly from the slab
    /// adds no temporary strong reference, so `strong_count == 1` means unreferenced outside
    /// this cache.
    #[inline]
    fn clean_unheld(page: &PageRef) -> bool {
        !page.is_dirty() && !page.is_locked() && !page.is_pinned() && Arc::strong_count(page) == 1
    }

    /// Amphora (W3E): evicts clean, unheld WAL-frame pages matching `should_evict(pgno, gen, frame)`
    /// in O(|wal_frames|), dropping superseded/backfilled WAL-frame `Arc<Buffer>` references while
    /// retaining hot clean `Version::File` and live working pages.
    pub fn evict_wal_frames_where(
        &mut self,
        mut should_evict: impl FnMut(usize, u32, u64) -> bool,
    ) -> usize {
        if self.wal_frames.is_empty() {
            return 0;
        }
        let mut stale_tracking: Vec<PageCacheKey> = Vec::new();
        let mut to_evict: Vec<PageCacheKey> = Vec::new();
        for &key in &self.wal_frames {
            let Some(entry) = self.map.get(&key).and_then(|&idx| self.entry(idx)) else {
                stale_tracking.push(key);
                continue;
            };
            let page = &entry.page;
            let Some((generation, frame)) = page.shared_wal_version() else {
                stale_tracking.push(key);
                continue;
            };
            if Self::clean_unheld(page) && should_evict(page.get().id(), generation, frame) {
                to_evict.push(key);
            }
        }
        for key in stale_tracking {
            self.wal_frames.remove(&key);
        }
        let mut evicted = 0usize;
        for key in to_evict {
            if self._delete(key, true).is_ok() {
                evicted = evicted.saturating_add(1);
            }
        }
        evicted
    }

    /// Amphora (W3E): evicts clean, unheld `is_shared()` pages whose `Arc<Buffer>` is no longer
    /// held by `SharedPages` (`Arc::strong_count(buffer) == 1`), freeing orphaned buffers pinned
    /// by idle readers while retaining hot pages still resident in `SharedPages`.
    pub fn evict_orphaned_shared_pages(&mut self) -> usize {
        let mut to_evict: Vec<PageCacheKey> = Vec::new();
        for (&key, &idx) in &self.map {
            let Some(entry) = self.entry(idx) else {
                continue;
            };
            let page = &entry.page;
            if !page.is_shared() || !Self::clean_unheld(page) {
                continue;
            }
            if page
                .get()
                .buffer()
                .is_some_and(|buf| Arc::strong_count(buf) == 1)
            {
                to_evict.push(key);
            }
        }
        let mut evicted = 0usize;
        for key in to_evict {
            if self._delete(key, true).is_ok() {
                evicted = evicted.saturating_add(1);
            }
        }
        evicted
    }

    /// Removes all pages from the cache with pgno greater than max_page_num
    pub fn truncate(&mut self, max_page_num: usize) -> Result<(), CacheError> {
        for key in self
            .map
            .keys()
            .filter(|k| k.0 > max_page_num)
            .copied()
            .collect::<Vec<_>>()
        {
            self.delete(key)?;
        }
        Ok(())
    }

    /// Removes clean cached pages that were read from WAL frames newer than a
    /// rollback target. Dirty pages are preserved because they may contain
    /// restored transaction-local state that still needs to be committed or
    /// rolled back by an outer savepoint.
    pub fn delete_clean_pages_after_wal_frame(&mut self, max_frame: u64) -> Result<(), CacheError> {
        for key in self
            .map
            .iter()
            .filter_map(|(key, &idx)| {
                let entry = self.entry(idx)?;
                let page = &entry.page;
                if !page.is_dirty() && page.has_wal_tag() {
                    let (frame, _) = page.wal_tag_pair();
                    if frame > max_frame {
                        return Some(*key);
                    }
                }
                None
            })
            .collect::<Vec<_>>()
        {
            self.delete(key)?;
        }
        Ok(())
    }

    #[cfg(test)]
    fn print(&self) {
        use crate::sync::atomic::Ordering;

        tracing::debug!("page_cache_len={}", self.map.len());

        if self.clock_hand.is_null() {
            return;
        }
        let mut cur = self.clock_hand;
        for i in 0..self.map.len() {
            let Some(entry) = self.entry(cur) else {
                break;
            };
            let page = &entry.page;
            tracing::debug!(
                "slot={}, page={:?}, flags={}, pin_count={}, ref_bit={:?}",
                i,
                entry.key,
                page.get().flags.load(Ordering::SeqCst),
                page.get().pin_count.load(Ordering::SeqCst),
                entry.ref_count(),
            );
            cur = entry.next;
            if cur == self.clock_hand {
                break;
            }
        }
    }

    #[cfg(test)]
    pub fn keys(&mut self) -> Vec<PageCacheKey> {
        self.map.keys().copied().collect()
    }

    // The `aristo-instr` feature widens this module to `pub`
    // (see core/storage/mod.rs), which promotes `len` to true public API and
    // trips `clippy::len_without_is_empty`. The cache has no `is_empty`
    // caller, so allow the lint rather than grow an unused method.
    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Amphora: the pages it holds before a page added to it makes it spill dirty pages into the
    /// log (Amphora's `docs/design/store.md`, decision 23).
    pub fn spill_threshold(&self) -> usize {
        self.spill_threshold
    }

    #[cfg(test)]
    fn slab_len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    fn slab_capacity(&self) -> usize {
        self.entries.capacity()
    }

    #[cfg(test)]
    fn verify_cache_integrity(&self) {
        use rustc_hash::FxHashSet as HashSet;

        let map_len = self.map.len();
        let mut seen_keys = HashSet::default();
        let mut seen_occupied = HashSet::default();

        if self.clock_hand.is_some() {
            assert!(map_len > 0, "clock hand set but map is empty");
            let mut cur = self.clock_hand;
            for _ in 0..map_len {
                assert!(
                    seen_occupied.insert(cur),
                    "cycle or duplicate slot in SIEVE ring"
                );
                let entry = self.entry(cur).expect("SIEVE ring slot must be occupied");
                assert!(
                    seen_keys.insert(entry.key),
                    "duplicate key {:?} in SIEVE ring",
                    entry.key
                );
                assert_eq!(
                    self.map.get(&entry.key),
                    Some(&cur),
                    "map slot mismatch for {:?}",
                    entry.key
                );
                let prev_entry = self.entry(entry.prev).expect("prev slot must be occupied");
                assert_eq!(prev_entry.next, cur, "broken prev->next link");
                let next_entry = self.entry(entry.next).expect("next slot must be occupied");
                assert_eq!(next_entry.prev, cur, "broken next->prev link");
                cur = entry.next;
            }
            assert_eq!(
                cur, self.clock_hand,
                "SIEVE ring did not close back to clock_hand after map_len steps"
            );
        } else {
            assert_eq!(map_len, 0, "clock hand null but map not empty");
        }

        assert_eq!(map_len, seen_keys.len(), "map and ring key count mismatch");

        for (&key, &idx) in &self.map {
            assert!(seen_keys.contains(&key), "map key not in ring");
            assert!(seen_occupied.contains(&idx), "map slot not in ring");
        }
        for &key in &self.wal_frames {
            assert!(
                self.map.contains_key(&key),
                "wal_frames key not present in map"
            );
        }

        // Verify free list visits every vacant slot exactly once with no cycles.
        let mut seen_vacant = HashSet::default();
        let mut free = self.free_head;
        while free.is_some() {
            assert!(seen_vacant.insert(free), "cycle in free list");
            assert!(
                !seen_occupied.contains(&free),
                "slot in both ring and free list"
            );
            match self.entries.get(free.index()) {
                Some(CacheSlot::Vacant { next_free }) => free = *next_free,
                _ => panic!("free list points to non-vacant or OOB slot {free:?}"),
            }
        }
        assert_eq!(
            seen_occupied.len() + seen_vacant.len(),
            self.entries.len(),
            "orphaned slots in slab"
        );
    }

    /// Non-panicking twin of `verify_cache_integrity`: returns whether
    /// every cache invariant holds instead of asserting. Used by the
    /// aretta-books differential-testing harness, which needs a boolean it
    /// can compare against the model rather than a panic. Exposed publicly
    /// through `expose_pub` as `inspect_cache_integrity_ok` (aretta-books
    /// accessor A-04). NEVER use in production.
    #[cfg(feature = "aristo-instr")]
    #[aristo::instrument::expose_pub(as = "inspect_cache_integrity_ok")]
    fn cache_integrity_ok(&self) -> bool {
        use rustc_hash::FxHashSet as HashSet;

        let map_len = self.map.len();
        let mut seen_keys = HashSet::default();
        let mut seen_occupied = HashSet::default();

        if self.clock_hand.is_some() {
            if map_len == 0 {
                return false;
            }
            let mut cur = self.clock_hand;
            for _ in 0..map_len {
                if !seen_occupied.insert(cur) {
                    return false;
                }
                let Some(entry) = self.entry(cur) else {
                    return false;
                };
                if !seen_keys.insert(entry.key) {
                    return false;
                }
                if self.map.get(&entry.key) != Some(&cur) {
                    return false;
                }
                let Some(prev_entry) = self.entry(entry.prev) else {
                    return false;
                };
                if prev_entry.next != cur {
                    return false;
                }
                let Some(next_entry) = self.entry(entry.next) else {
                    return false;
                };
                if next_entry.prev != cur {
                    return false;
                }
                cur = entry.next;
            }
            if cur != self.clock_hand {
                return false;
            }
        } else if map_len != 0 {
            return false;
        }

        if map_len != seen_keys.len() {
            return false;
        }
        for (&key, &idx) in &self.map {
            if !seen_keys.contains(&key) || !seen_occupied.contains(&idx) {
                return false;
            }
        }
        for &key in &self.wal_frames {
            if !self.map.contains_key(&key) {
                return false;
            }
        }

        let mut seen_vacant = HashSet::default();
        let mut free = self.free_head;
        while free.is_some() {
            if !seen_vacant.insert(free) || seen_occupied.contains(&free) {
                return false;
            }
            match self.entries.get(free.index()) {
                Some(CacheSlot::Vacant { next_free }) => free = *next_free,
                _ => return false,
            }
        }
        seen_occupied.len().saturating_add(seen_vacant.len()) == self.entries.len()
    }

    #[cfg(test)]
    fn ref_of(&self, key: &PageCacheKey) -> Option<u8> {
        self.map
            .get(key)
            .and_then(|&idx| self.entry(idx))
            .map(CacheEntry::ref_count)
    }
}

impl Default for PageCache {
    fn default() -> Self {
        PageCache::new(DEFAULT_PAGE_CACHE_SIZE_IN_PAGES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::page_cache::CacheError;
    use crate::storage::pager::{Page, PageRef};
    use crate::sync::Arc;
    use rand_chacha::{
        rand_core::{RngCore, SeedableRng},
        ChaCha8Rng,
    };

    fn create_key(id: usize) -> PageCacheKey {
        PageCacheKey::new(id)
    }

    pub fn page_with_content(page_id: usize) -> PageRef {
        let page = Arc::new(Page::new(page_id as i64));
        {
            let inner = page.get();
            inner.set_buffer(Arc::new(crate::Buffer::new_temporary(4096)));
        }
        page.set_loaded();
        page
    }

    fn insert_page(cache: &mut PageCache, id: usize) -> PageCacheKey {
        let key = create_key(id);
        let page = page_with_content(id);
        cache
            .insert(key, page)
            .unwrap_or_else(|e| panic!("Failed to insert page {id}: {e:?}"));
        key
    }

    #[test]
    fn test_delete_only_element() {
        let mut cache = PageCache::default();
        let key1 = insert_page(&mut cache, 1);
        cache.verify_cache_integrity();
        assert_eq!(cache.len(), 1);

        assert!(cache.delete(key1).is_ok());

        assert_eq!(
            cache.len(),
            0,
            "Length should be 0 after deleting only element"
        );
        assert!(
            !cache.contains_key(&key1),
            "Cache should not contain key after delete"
        );
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_detach_tail() {
        let mut cache = PageCache::default();
        let key1 = insert_page(&mut cache, 1); // tail
        let _key2 = insert_page(&mut cache, 2); // middle
        let _key3 = insert_page(&mut cache, 3); // head
        cache.verify_cache_integrity();
        assert_eq!(cache.len(), 3);

        // Delete tail
        assert!(cache.delete(key1).is_ok());
        assert_eq!(cache.len(), 2, "Length should be 2 after deleting tail");
        assert!(
            !cache.contains_key(&key1),
            "Cache should not contain deleted tail key"
        );
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_insert_existing_key_updates_in_place() {
        let mut cache = PageCache::default();
        let key1 = create_key(1);
        let page1_v1 = page_with_content(1);
        let page1_v2 = page1_v1.clone(); // Same Arc instance

        assert!(cache.insert(key1, page1_v1).is_ok());
        assert_eq!(cache.len(), 1);

        // Inserting same page instance should return KeyExists error
        let result = cache.insert(key1, page1_v2);
        assert_eq!(result, Err(CacheError::KeyExists));
        assert_eq!(cache.len(), 1);

        // Verify the page is still accessible
        assert!(cache.get(&key1).unwrap().is_some());
        cache.verify_cache_integrity();
    }

    /// Amphora (QT.6): a second copy of a cached page is refused, typed, and `insert_or_get`
    /// hands back the first copy (two morsel workers that both missed the page).
    #[test]
    fn test_insert_different_page_same_key_keeps_the_first() {
        let mut cache = PageCache::default();
        let key1 = create_key(1);
        let page1_v1 = page_with_content(1);
        let page1_v2 = page_with_content(1); // Different Arc instance

        assert!(cache.insert(key1, page1_v1.clone()).is_ok());
        assert_eq!(cache.len(), 1);
        cache.verify_cache_integrity();

        assert_eq!(
            cache.insert(key1, page1_v2.clone()),
            Err(CacheError::KeyHeld)
        );
        let resident = cache.insert_or_get(key1, page1_v2, false).unwrap().unwrap();
        assert!(Arc::ptr_eq(&resident, &page1_v1));
        assert!(cache
            .insert_or_get(key1, page1_v1, false)
            .unwrap()
            .is_none());
        assert_eq!(cache.len(), 1);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_delete_nonexistent_key() {
        let mut cache = PageCache::default();
        let key_nonexist = create_key(99);

        // Deleting non-existent key should be a no-op (returns Ok)
        assert!(cache.delete(key_nonexist).is_ok());
        assert_eq!(cache.len(), 0);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_page_cache_evict() {
        // Note: page 1 is DatabaseHeader and is never evictable, so use page ids >= 2
        let mut cache = PageCache::new_with_spill(1, true);
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);

        // With capacity=1, inserting key3 should evict key2
        assert_eq!(cache.get(&key3).unwrap().unwrap().get().id(), 3);
        assert!(
            cache.get(&key2).unwrap().is_none(),
            "key2 should be evicted"
        );

        // key3 should still be accessible
        assert_eq!(cache.get(&key3).unwrap().unwrap().get().id(), 3);
        assert!(
            cache.get(&key2).unwrap().is_none(),
            "capacity=1 should have evicted the older page"
        );
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_sieve_touch_non_tail_does_not_affect_immediate_eviction() {
        // SIEVE algorithm: touching a non-tail page marks it but doesn't move it.
        // The tail (if unmarked) will still be the first eviction candidate.
        // Note: page 1 is DatabaseHeader and is never evictable, so use page ids >= 2

        // Insert 2,3,4 -> order [4,3,2] with tail=2
        let mut cache = PageCache::new_with_spill(3, true);
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);
        let key4 = insert_page(&mut cache, 4);

        // Touch key3 (middle) to mark it with reference bit
        assert!(cache.get(&key3).unwrap().is_some());

        // Insert 5: SIEVE examines tail (key2, unmarked) -> evict key2
        let key5 = insert_page(&mut cache, 5);

        assert!(
            cache.get(&key3).unwrap().is_some(),
            "marked non-tail (key3) should remain"
        );
        assert!(cache.get(&key4).unwrap().is_some(), "key4 should remain");
        assert!(
            cache.get(&key5).unwrap().is_some(),
            "key5 was just inserted"
        );
        assert!(
            cache.get(&key2).unwrap().is_none(),
            "unmarked tail (key2) should be evicted first"
        );
        cache.verify_cache_integrity();
    }

    #[test]
    fn clock_second_chance_decrements_tail_then_evicts_next() {
        let mut cache = PageCache::new_with_spill(3, true);
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);
        assert_eq!(cache.len(), 3);
        assert!(cache.get(&key1).unwrap().is_some());
        let key4 = insert_page(&mut cache, 4);
        assert!(cache.get(&key1).unwrap().is_some(), "key1 should survive");
        assert!(cache.get(&key3).unwrap().is_some(), "key3 remains");
        assert!(cache.get(&key4).unwrap().is_some(), "key4 inserted");
        // SIEVE evicts the oldest unvisited page: key2, cached before key3 (decision 19).
        assert!(
            cache.get(&key2).unwrap().is_none(),
            "key2 (next after tail, the oldest unvisited) evicted"
        );
        assert_eq!(cache.len(), 3);
        cache.verify_cache_integrity();
    }

    /// Do: fill a cache of 100 pages with pages read once (a workload before), then read a working
    /// set of 40 pages round after round, each page looked up again only after the 39 others (as
    /// queries that each touch a few pages of a larger set do). Expect: the working set settles in
    /// the cache after its first round, every later read a hit, the pages from before evicted
    /// oldest first, as SIEVE evicts (Amphora's docs/design/store.md, decision 19).
    #[test]
    fn a_new_working_set_settles_in_a_full_cache() {
        let mut cache = PageCache::new_with_spill(100, true);
        for id in 2..102 {
            insert_page(&mut cache, id);
        }
        let mut misses_after_the_first_round = 0;
        for round in 0..10 {
            for id in 1000..1040 {
                if cache.get(&create_key(id)).unwrap().is_none() {
                    if round > 0 {
                        misses_after_the_first_round += 1;
                    }
                    insert_page(&mut cache, id);
                }
            }
        }
        assert_eq!(misses_after_the_first_round, 0);
        assert!(
            cache.get(&create_key(2)).unwrap().is_none(),
            "the oldest page went first"
        );
        cache.verify_cache_integrity();
    }

    /// Lane Q2 (decision 19): do 20,000 point lookups through one index of a table larger than a
    /// 200-page cache, then count the table's rows four times, through an index the cache holds.
    /// Expect: every count answers the row count, and the counts after the first read no page from
    /// the file (S8's `table_count` after `point_secondary` read its index's 607 pages every time).
    #[test]
    fn q2_counts_after_point_lookups_read_no_page_from_the_file() {
        use crate::{ConnectOpts, Database, DatabaseOpts, OpenFlags, SqliteDialect, Value};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("q2.db");
        let io = Arc::new(crate::io::PlatformIO::new().unwrap());
        let db = Database::open_file_with_flags(
            io,
            path.to_str().unwrap(),
            OpenFlags::default(),
            DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let rows: i64 = 20_000;
        let writer = db.connect(ConnectOpts::new()).unwrap();
        writer
            .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, owner INTEGER NOT NULL, body TEXT NOT NULL)")
            .unwrap();
        writer.execute("BEGIN").unwrap();
        let body = "x".repeat(200);
        for id in 0..rows {
            let (k, owner) = ((id * 7919) % rows, id % 97);
            writer
                .execute(format!(
                    "INSERT INTO items VALUES ({id}, {k}, {owner}, '{body}')"
                ))
                .unwrap();
        }
        writer.execute("COMMIT").unwrap();
        writer.execute("CREATE INDEX items_k ON items (k)").unwrap();
        writer
            .execute("CREATE INDEX items_owner ON items (owner)")
            .unwrap();
        writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();

        let reader = db.connect(ConnectOpts::new()).unwrap();
        reader.execute("PRAGMA cache_size = 200").unwrap();
        let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
        for _ in 0..20_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let k = i64::try_from(x % u64::try_from(rows).unwrap()).unwrap();
            let found = reader
                .prepare(format!("SELECT body FROM items WHERE k = {k}"))
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(found.len(), 1, "k = {k}");
        }
        let pager = reader.get_pager();
        let mut reads = Vec::new();
        for _ in 0..4 {
            let before = pager.page_file_reads();
            let counted = reader
                .prepare("SELECT COUNT(*) FROM items")
                .unwrap()
                .run_collect_rows()
                .unwrap();
            assert_eq!(counted, vec![vec![Value::from_i64(rows)]]);
            reads.push(pager.page_file_reads().saturating_sub(before));
        }
        let (first, later) = reads.split_first().unwrap();
        assert!(*first > 0, "the first count read its pages: {reads:?}");
        assert_eq!(later, [0, 0, 0], "file reads per count: {reads:?}");
    }

    #[test]
    fn test_delete_locked_page() {
        let mut cache = PageCache::default();
        let key = insert_page(&mut cache, 1);
        let page = cache.get(&key).unwrap().unwrap();
        page.set_locked();

        assert_eq!(cache.delete(key), Err(CacheError::Locked { pgno: 1 }));
        assert_eq!(cache.len(), 1, "Locked page should not be deleted");
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_delete_dirty_page() {
        let mut cache = PageCache::default();
        let key = insert_page(&mut cache, 1);
        let page = cache.get(&key).unwrap().unwrap();
        page.set_dirty();

        assert_eq!(cache.delete(key), Err(CacheError::Dirty { pgno: 1 }));
        assert_eq!(cache.len(), 1, "Dirty page should not be deleted");
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_delete_pinned_page() {
        let mut cache = PageCache::default();
        let key = insert_page(&mut cache, 1);
        let page = cache.get(&key).unwrap().unwrap();
        page.pin();

        assert_eq!(cache.delete(key), Err(CacheError::Pinned { pgno: 1 }));
        assert_eq!(cache.len(), 1, "Pinned page should not be deleted");
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_make_room_for_with_dirty_pages() {
        let mut cache = PageCache::new_with_spill(2, true);
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);

        // Make both pages dirty (unevictable)
        cache.get(&key1).unwrap().unwrap().set_dirty();
        cache.get(&key2).unwrap().unwrap().set_dirty();

        // Try to insert a third page, should fail because can't evict dirty pages
        let key3 = create_key(3);
        let page3 = page_with_content(3);
        let result = cache.insert(key3, page3);

        assert_eq!(result, Err(CacheError::Full));
        assert_eq!(cache.len(), 2);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_force_insert_allows_temporary_over_capacity_cache() {
        let mut cache = PageCache::new_with_spill(2, true);
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);

        // Make both pages dirty (unevictable): a normal insert must fail.
        for key in [key1, key2] {
            cache.notify_page_dirty(key);
            cache.peek(&key, false).unwrap().set_dirty();
        }
        let key3 = create_key(3);
        assert_eq!(
            cache.insert(key3, page_with_content(3)),
            Err(CacheError::Full)
        );

        // The capacity is a soft limit: a forced insert must succeed.
        cache.force_insert_page(key3, page_with_content(3)).unwrap();
        assert_eq!(cache.len(), 3);
        assert!(cache.contains_key(&key3));
        cache.verify_cache_integrity();

        // Once pages become evictable again, the next normal insert drains
        // the excess back under capacity.
        for key in [key1, key2] {
            cache.notify_page_spilled(key);
            cache.peek(&key, false).unwrap().set_spilled();
        }
        let key4 = create_key(4);
        cache.insert(key4, page_with_content(4)).unwrap();

        assert_eq!(cache.len(), 2);
        assert!(cache.contains_key(&key4));
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_force_upsert_allows_temporary_over_capacity_cache() {
        let mut cache = PageCache::new_with_spill(2, true);
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);

        for key in [key2, key3] {
            cache.notify_page_dirty(key);
            cache.peek(&key, false).unwrap().set_dirty();
        }

        let key4 = create_key(4);
        let page4 = page_with_content(4);
        page4.set_dirty();
        cache.force_upsert_page(key4, page4).unwrap();

        assert_eq!(cache.len(), 3);
        assert!(cache.contains_key(&key4));
        cache.verify_cache_integrity();

        for key in [key2, key3] {
            cache.notify_page_spilled(key);
            cache.peek(&key, false).unwrap().set_spilled();
        }

        let key5 = create_key(5);
        cache.insert(key5, page_with_content(5)).unwrap();

        assert_eq!(cache.len(), 2);
        assert!(cache.contains_key(&key4));
        assert!(cache.contains_key(&key5));
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_page_cache_insert_and_get() {
        let mut cache = PageCache::default();
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);

        assert_eq!(cache.get(&key1).unwrap().unwrap().get().id(), 1);
        assert_eq!(cache.get(&key2).unwrap().unwrap().get().id(), 2);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_page_cache_over_capacity() {
        // Test SIEVE eviction when exceeding capacity
        // Note: page 1 is DatabaseHeader and is never evictable, so use page ids >= 2
        let mut cache = PageCache::new_with_spill(2, true);
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);

        // Insert 4: tail (key2, unmarked) should be evicted
        let key4 = insert_page(&mut cache, 4);

        assert_eq!(cache.len(), 2);
        assert!(cache.get(&key3).unwrap().is_some(), "key3 should remain");
        assert!(cache.get(&key4).unwrap().is_some(), "key4 just inserted");
        assert!(
            cache.get(&key2).unwrap().is_none(),
            "key2 (oldest, unmarked) should be evicted"
        );
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_page_cache_delete() {
        let mut cache = PageCache::default();
        let key1 = insert_page(&mut cache, 1);

        assert!(cache.delete(key1).is_ok());
        assert!(cache.get(&key1).unwrap().is_none());
        assert_eq!(cache.len(), 0);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_page_cache_clear() {
        let mut cache = PageCache::default();
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);

        assert!(cache.clear(false).is_ok());
        assert!(cache.get(&key1).unwrap().is_none());
        assert!(cache.get(&key2).unwrap().is_none());
        assert_eq!(cache.len(), 0);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_resize_smaller_success() {
        let mut cache = PageCache::default();
        for i in 1..=5 {
            let _ = insert_page(&mut cache, i);
        }
        assert_eq!(cache.len(), 5);

        let result = cache.resize(3);
        assert_eq!(result, CacheResizeResult::Done);
        assert_eq!(cache.len(), 3);
        assert_eq!(cache.capacity(), 3);

        // Should still be able to insert after resize
        assert!(cache.insert(create_key(6), page_with_content(6)).is_ok());
        assert_eq!(cache.len(), 3); // One was evicted to make room
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_detach_with_multiple_pages() {
        let mut cache = PageCache::default();
        let _key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);
        let _key3 = insert_page(&mut cache, 3);

        // Delete middle element (key2)
        assert!(cache.delete(key2).is_ok());

        // Verify structure after deletion
        assert_eq!(cache.len(), 2);
        assert!(!cache.contains_key(&key2));

        cache.verify_cache_integrity();
    }

    #[test]
    fn test_delete_multiple_elements() {
        let mut cache = PageCache::default();
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);
        cache.verify_cache_integrity();
        assert_eq!(cache.len(), 3);

        // Delete head (key3)
        assert!(cache.delete(key3).is_ok());
        assert_eq!(cache.len(), 2, "Length should be 2 after deleting head");
        assert!(
            !cache.contains_key(&key3),
            "Cache should not contain deleted head key"
        );
        cache.verify_cache_integrity();

        // Delete tail (key1)
        assert!(cache.delete(key1).is_ok());
        assert_eq!(cache.len(), 1, "Length should be 1 after deleting two");
        cache.verify_cache_integrity();

        // Delete last element (key2)
        assert!(cache.delete(key2).is_ok());
        assert_eq!(cache.len(), 0, "Length should be 0 after deleting all");
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_resize_larger() {
        let mut cache = PageCache::new_with_spill(2, true);
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);
        assert_eq!(cache.len(), 2);

        let result = cache.resize(5);
        assert_eq!(result, CacheResizeResult::Done);
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.capacity(), 5);

        // Existing pages should still be accessible
        assert!(cache.get(&key1).is_ok_and(|p| p.is_some()));
        assert!(cache.get(&key2).is_ok_and(|p| p.is_some()));

        // Now we should be able to add 3 more without eviction
        for i in 3..=5 {
            let _ = insert_page(&mut cache, i);
        }
        assert_eq!(cache.len(), 5);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_resize_same_capacity() {
        let mut cache = PageCache::new_with_spill(3, true);
        for i in 1..=3 {
            let _ = insert_page(&mut cache, i);
        }

        let result = cache.resize(3);
        assert_eq!(result, CacheResizeResult::Done);
        assert_eq!(cache.len(), 3);
        assert_eq!(cache.capacity(), 3);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_truncate_page_cache() {
        let mut cache = PageCache::new_with_spill(10, true);
        let _ = insert_page(&mut cache, 1);
        let _ = insert_page(&mut cache, 4);
        let _ = insert_page(&mut cache, 8);
        let _ = insert_page(&mut cache, 10);

        // Truncate to keep only pages <= 4
        cache.truncate(4).unwrap();

        assert!(cache.contains_key(&PageCacheKey(1)));
        assert!(cache.contains_key(&PageCacheKey(4)));
        assert!(!cache.contains_key(&PageCacheKey(8)));
        assert!(!cache.contains_key(&PageCacheKey(10)));
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.capacity(), 10);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_truncate_page_cache_remove_all() {
        let mut cache = PageCache::new_with_spill(10, true);
        let _ = insert_page(&mut cache, 8);
        let _ = insert_page(&mut cache, 10);

        // Truncate to 4 (removes all pages since they're > 4)
        cache.truncate(4).unwrap();

        assert!(!cache.contains_key(&PageCacheKey(8)));
        assert!(!cache.contains_key(&PageCacheKey(10)));
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.capacity(), 10);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_page_cache_fuzz() {
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        tracing::info!("fuzz test seed: {}", seed);

        let max_pages = 10;
        let mut cache = PageCache::new_with_spill(10, true);
        let mut reference_map = HashMap::default();

        for _ in 0..10000 {
            cache.print();

            match rng.next_u64() % 2 {
                0 => {
                    // Insert operation
                    let id_page = rng.next_u64() % max_pages;
                    let key = PageCacheKey::new(id_page as usize);
                    #[allow(clippy::arc_with_non_send_sync)]
                    let page = Arc::new(Page::new(id_page as i64));

                    if cache.peek(&key, false).is_some() {
                        continue; // Skip duplicate page ids
                    }

                    tracing::debug!("inserting page {:?}", key);
                    match cache.insert(key, page.clone()) {
                        Err(CacheError::Full) => {} // Expected, ignore
                        Err(err) => {
                            panic!("Cache insertion failed unexpectedly: {err:?}");
                        }
                        Ok(_) => {
                            reference_map.insert(key, page);
                            // Clean up reference_map if cache evicted something
                            if cache.len() < reference_map.len() {
                                reference_map.retain(|k, _| cache.contains_key(k));
                            }
                        }
                    }
                    assert!(cache.len() <= 10, "Cache size exceeded capacity");
                }
                1 => {
                    // Delete operation
                    let random = rng.next_u64() % 2 == 0;
                    let key = if random || reference_map.is_empty() {
                        let id_page: u64 = rng.next_u64() % max_pages;
                        PageCacheKey::new(id_page as usize)
                    } else {
                        let i = rng.next_u64() as usize % reference_map.len();
                        *reference_map.keys().nth(i).unwrap()
                    };

                    tracing::debug!("removing page {:?}", key);
                    reference_map.remove(&key);
                    assert!(cache.delete(key).is_ok());
                }
                _ => unreachable!(),
            }

            cache.verify_cache_integrity();

            // Verify all pages in reference_map are in cache
            for (key, page) in &reference_map {
                let cached_page = cache.peek(key, false).expect("Page should be in cache");
                assert_eq!(cached_page.get().id(), key.0);
                assert_eq!(page.get().id(), key.0);
            }
        }
    }

    #[test]
    fn test_peek_without_touch() {
        // Test that peek with touch=false doesn't mark pages
        // Note: page 1 is DatabaseHeader and is never evictable, so use page ids >= 2
        let mut cache = PageCache::new_with_spill(2, true);
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);

        // Peek key2 without touching (no ref bit set)
        assert!(cache.peek(&key2, false).is_some());

        // Insert 4: should evict unmarked tail (key2)
        let key4 = insert_page(&mut cache, 4);

        assert!(cache.get(&key3).unwrap().is_some(), "key3 should remain");
        assert!(
            cache.get(&key4).unwrap().is_some(),
            "key4 was just inserted"
        );
        assert!(
            cache.get(&key2).unwrap().is_none(),
            "key2 should be evicted since peek(false) didn't mark it"
        );
        assert_eq!(cache.len(), 2);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_peek_with_touch() {
        // Test that peek with touch=true marks pages for SIEVE
        let mut cache = PageCache::new_with_spill(2, true);
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);

        // Peek key1 WITH touching (sets ref bit)
        assert!(cache.peek(&key1, true).is_some());

        // Insert 3: key1 is marked, so it gets second chance
        // key2 becomes new tail and gets evicted
        let key3 = insert_page(&mut cache, 3);

        assert!(
            cache.get(&key1).unwrap().is_some(),
            "key1 should survive (was marked)"
        );
        assert!(
            cache.get(&key3).unwrap().is_some(),
            "key3 was just inserted"
        );
        assert!(
            cache.get(&key2).unwrap().is_none(),
            "key2 should be evicted after key1's second chance"
        );
        assert_eq!(cache.len(), 2);
        cache.verify_cache_integrity();
    }

    #[test]
    #[ignore = "long running test, remove ignore to verify memory stability"]
    fn test_clear_memory_stability() {
        let initial_memory = memory_stats::memory_stats().unwrap().physical_mem;

        for _ in 0..100000 {
            let mut cache = PageCache::new(1000);

            for i in 0..1000 {
                let key = create_key(i);
                let page = page_with_content(i);
                cache.insert(key, page).unwrap();
            }

            cache.clear(false).unwrap();
            drop(cache);
        }

        let final_memory = memory_stats::memory_stats().unwrap().physical_mem;
        let growth = final_memory.saturating_sub(initial_memory);

        println!("Memory growth: {growth} bytes");
        assert!(
            growth < 10_000_000,
            "Memory grew by {growth} bytes over test cycles (limit: 10MB)",
        );
    }

    #[test]
    fn clock_drains_hot_page_within_single_sweep_when_others_are_unevictable() {
        // Note: page 1 is DatabaseHeader and is never evictable, so use page ids >= 2
        // capacity 3: [4(head), 3, 2(tail)]
        let mut c = PageCache::new_with_spill(3, true);
        let k2 = insert_page(&mut c, 2);
        let k3 = insert_page(&mut c, 3);
        let k4 = insert_page(&mut c, 4);

        // Make k2 hot: bump to Max
        for _ in 0..3 {
            assert!(c.get(&k2).unwrap().is_some());
        }
        assert!(matches!(c.ref_of(&k2), Some(REF_MAX)));

        // Make other pages unevictable; clock must keep revisiting k2.
        c.get(&k3).unwrap().unwrap().set_dirty();
        c.get(&k4).unwrap().unwrap().set_dirty();

        // Insert 5 -> sweep rotates as needed, draining k2 and evicting it.
        let k5 = insert_page(&mut c, 5);

        assert!(
            c.get(&k2).unwrap().is_none(),
            "k2 should be evicted after its credit drains"
        );
        assert!(c.get(&k3).unwrap().is_some(), "k3 is dirty (unevictable)");
        assert!(c.get(&k4).unwrap().is_some(), "k4 is dirty (unevictable)");
        assert!(c.get(&k5).unwrap().is_some(), "k5 just inserted");
        c.verify_cache_integrity();
    }

    #[test]
    fn gclock_hot_survives_scan_pages() {
        let mut c = PageCache::new_with_spill(4, true);
        let _k1 = insert_page(&mut c, 1);
        let k2 = insert_page(&mut c, 2);
        let _k3 = insert_page(&mut c, 3);
        let _k4 = insert_page(&mut c, 4);

        // Make k2 truly hot: three real touches
        for _ in 0..3 {
            assert!(c.get(&k2).unwrap().is_some());
        }
        assert!(matches!(c.ref_of(&k2), Some(REF_MAX)));

        // Now simulate a scan inserting new pages 5..10 (one-hit wonders).
        for id in 5..=10 {
            let _ = insert_page(&mut c, id);
        }

        // Hot k2 should still be present; most single-hit scan pages should churn.
        assert!(
            c.get(&k2).unwrap().is_some(),
            "hot page should survive scan"
        );
        // The earliest single-hit page should be gone.
        assert!(c.get(&create_key(5)).unwrap().is_none());
        c.verify_cache_integrity();
    }

    #[test]
    fn hand_stays_valid_after_deleting_only_element() {
        let mut c = PageCache::new_with_spill(2, true);
        let k = insert_page(&mut c, 1);
        assert!(c.delete(k).is_ok());
        // Inserting again should not panic and should succeed
        let _ = insert_page(&mut c, 2);
        c.verify_cache_integrity();
    }

    #[test]
    fn hand_is_reset_after_clear_and_resize() {
        let mut c = PageCache::new_with_spill(3, true);
        for i in 1..=3 {
            let _ = insert_page(&mut c, i);
        }
        c.clear(false).unwrap();
        // No elements; insert should not rely on stale hand
        let _ = insert_page(&mut c, 10);

        // Resize from 1 -> 4 and back should not OOB the hand
        assert_eq!(c.resize(4), CacheResizeResult::Done);
        assert_eq!(c.resize(1), CacheResizeResult::Done);
        let _ = insert_page(&mut c, 11);
        c.verify_cache_integrity();
    }

    #[test]
    fn resize_preserves_ref_and_recency() {
        let mut c = PageCache::new_with_spill(4, true);
        let _k1 = insert_page(&mut c, 1);
        let k2 = insert_page(&mut c, 2);
        let _k3 = insert_page(&mut c, 3);
        let _k4 = insert_page(&mut c, 4);
        // Make k2 hot.
        for _ in 0..3 {
            assert!(c.get(&k2).unwrap().is_some());
        }
        let _r_before = c.ref_of(&k2);

        // Shrink to 3 (one page will be evicted during repack/next insert)
        assert_eq!(c.resize(3), CacheResizeResult::Done);
        assert!(matches!(c.ref_of(&k2), _r_before));

        // Force an eviction; hot k2 should survive more passes.
        let _ = insert_page(&mut c, 5);
        assert!(c.get(&k2).unwrap().is_some());
        c.verify_cache_integrity();
    }

    #[test]
    fn test_sieve_second_chance_preserves_marked_page() {
        let mut cache = PageCache::new_with_spill(3, true);
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);

        // Mark key1 for second chance
        assert!(cache.get(&key1).unwrap().is_some());

        let key4 = insert_page(&mut cache, 4);
        // CLOCK sweep from hand:
        // - key1 marked (and page 1, never evicted) -> continue
        // - key2, the oldest unmarked -> evict: SIEVE never evicts the newest first (decision 19)
        assert!(
            cache.get(&key1).unwrap().is_some(),
            "key1 had ref bit set, got second chance"
        );
        assert!(
            cache.get(&key2).unwrap().is_none(),
            "key2 (the oldest unmarked) should be evicted"
        );
        assert!(cache.get(&key4).unwrap().is_some(), "key4 just inserted");
        assert!(
            cache.get(&key3).unwrap().is_some(),
            "key3 (newer) should remain"
        );
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_clock_sweep_wraps_around() {
        // Test that clock hand properly wraps around the circular list
        let mut cache = PageCache::new_with_spill(3, true);
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);

        // Mark all pages
        assert!(cache.get(&key1).unwrap().is_some());
        assert!(cache.get(&key2).unwrap().is_some());
        assert!(cache.get(&key3).unwrap().is_some());

        // Insert 4: hand will sweep full circle, decrementing all refs
        // then sweep again and evict first unmarked page
        let key4 = insert_page(&mut cache, 4);

        // One page was evicted after full sweep
        assert_eq!(cache.len(), 3);
        assert!(cache.get(&key4).unwrap().is_some());

        // Verify exactly one of the original pages was evicted
        let survivors = [key1, key2, key3]
            .iter()
            .filter(|k| cache.get(k).unwrap().is_some())
            .count();
        assert_eq!(survivors, 2, "Should have 2 survivors from original 3");
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_circular_list_single_element() {
        let mut cache = PageCache::new_with_spill(3, true);
        let key1 = insert_page(&mut cache, 1);

        // Single element exists
        assert_eq!(cache.len(), 1);
        assert!(cache.contains_key(&key1));

        // Delete single element
        assert!(cache.delete(key1).is_ok());
        assert!(cache.clock_hand.is_null());

        // Insert after empty should work
        let key2 = insert_page(&mut cache, 2);
        assert_eq!(cache.len(), 1);
        assert!(cache.contains_key(&key2));
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_hand_advances_on_eviction() {
        // Note: page 1 is DatabaseHeader and is never evictable, so use page ids >= 2
        let mut cache = PageCache::new_with_spill(2, true);
        let _key2 = insert_page(&mut cache, 2);
        let _key3 = insert_page(&mut cache, 3);

        // Note initial hand position
        let initial_hand = cache.clock_hand;

        // Force eviction
        let _key4 = insert_page(&mut cache, 4);

        // Hand should exist (not null)
        let new_hand = cache.clock_hand;
        assert!(!new_hand.is_null());
        // Hand moved during sweep (exact position depends on eviction)
        assert!(initial_hand.is_null() || new_hand != initial_hand || cache.len() < 2);
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_multi_level_ref_counting() {
        let mut cache = PageCache::new_with_spill(2, true);
        let key1 = insert_page(&mut cache, 1);
        let _key2 = insert_page(&mut cache, 2);

        // Bump key1 to MAX (3 accesses)
        for _ in 0..3 {
            assert!(cache.get(&key1).unwrap().is_some());
        }
        assert_eq!(cache.ref_of(&key1), Some(REF_MAX));

        // Insert multiple new pages - key1 should survive longer
        for i in 3..6 {
            let _ = insert_page(&mut cache, i);
        }

        // key1 might still be there due to high ref count
        // (depends on exact sweep pattern, but it got multiple chances)
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_resize_maintains_circular_structure() {
        let mut cache = PageCache::new_with_spill(5, true);
        for i in 1..=4 {
            let _ = insert_page(&mut cache, i);
        }

        // Resize smaller
        assert_eq!(cache.resize(2), CacheResizeResult::Done);
        assert_eq!(cache.len(), 2);

        // Verify structure via integrity check
        cache.verify_cache_integrity();
    }

    #[test]
    fn test_link_after_correctness() {
        let mut cache = PageCache::new_with_spill(4, true);
        let key1 = insert_page(&mut cache, 1);
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);

        // Verify all keys are in cache
        assert!(cache.contains_key(&key1));
        assert!(cache.contains_key(&key2));
        assert!(cache.contains_key(&key3));
        assert_eq!(cache.len(), 3);

        cache.verify_cache_integrity();
    }

    #[test]
    fn test_evictable_count_tracking() {
        // Test that evictable_count is tracked correctly for fast-path spill check
        // Note: page 1 is DatabaseHeader and is never evictable
        let mut cache = PageCache::new_with_spill(10, true);

        // Insert clean pages (all evictable except page 1)
        let key1 = insert_page(&mut cache, 1); // page 1 is never evictable
        let key2 = insert_page(&mut cache, 2);
        let key3 = insert_page(&mut cache, 3);

        // Page 1 is not counted, pages 2 and 3 are evictable
        assert_eq!(cache.evictable_count(), 2);

        // Make page 2 dirty - it becomes non-evictable
        cache.notify_page_dirty(key2);
        assert_eq!(cache.evictable_count(), 1);

        // Make page 2 spilled - it becomes evictable again
        cache.notify_page_spilled(key2);
        assert_eq!(cache.evictable_count(), 2);

        // Delete page 3 - evictable count decreases
        assert!(cache.delete(key3).is_ok());
        assert_eq!(cache.evictable_count(), 1);

        // Delete page 1 (which wasn't counted) - no change
        assert!(cache.delete(key1).is_ok());
        assert_eq!(cache.evictable_count(), 1);

        // Clear cache
        assert!(cache.clear(true).is_ok());
        assert_eq!(cache.evictable_count(), 0);

        cache.verify_cache_integrity();
    }

    #[test]
    fn test_needs_spill_fast_path() {
        // Test that needs_spill uses the fast path when we have enough evictable pages
        // Capacity 10, threshold 90% = 9, so when len > 9 we need some evictable pages
        let mut cache = PageCache::new_with_spill(10, true);

        // Insert 10 clean pages (all evictable except page 1)
        for i in 1..=10 {
            let _ = insert_page(&mut cache, i);
        }

        // len=10, threshold=9, needed_evictable = 10-9 = 1
        // evictable_count = 9 (pages 2-10, page 1 not counted)
        // Fast path: 9 >= 1, so no spill needed
        assert!(!cache.needs_spill());
        assert_eq!(cache.evictable_count(), 9);

        // Make all pages dirty
        for i in 2..=10 {
            let key = create_key(i);
            cache.notify_page_dirty(key);
            cache.peek(&key, false).unwrap().set_dirty();
        }

        // Now evictable_count = 0 and pages are actually dirty
        // needed_evictable = 1, but we have 0 evictable pages
        assert_eq!(cache.evictable_count(), 0);
        // needs_spill should return true because we need 1 evictable page but have 0
        assert!(cache.needs_spill());

        // Mark pages as spilled
        for i in 2..=10 {
            let key = create_key(i);
            cache.notify_page_spilled(key);
            cache.peek(&key, false).unwrap().set_spilled();
        }

        // Now evictable_count = 9 and pages are spilled (evictable)
        assert_eq!(cache.evictable_count(), 9);
        // Fast path: 9 >= 1, so no spill needed
        assert!(!cache.needs_spill());

        cache.verify_cache_integrity();
    }

    #[test]
    fn w3e_evict_wal_frames_and_orphaned_shared_drops_dead_buffers_preserving_live_pages() {
        let mut cache = PageCache::new(32);

        let shared_live_buf = Arc::new(crate::Buffer::new_temporary(4096));
        let live_file_page = Arc::new(Page::new_plain(10));
        live_file_page.get().set_buffer(shared_live_buf.clone());
        live_file_page.set_loaded();
        live_file_page.set_shared();
        cache.insert(create_key(10), live_file_page).unwrap();

        let orphaned_buf = Arc::new(crate::Buffer::new_temporary(4096));
        let orphaned_weak = Arc::downgrade(&orphaned_buf);
        let orphaned_page = Arc::new(Page::new_plain(11));
        orphaned_page.get().set_buffer(orphaned_buf);
        orphaned_page.set_loaded();
        orphaned_page.set_shared();
        cache.insert(create_key(11), orphaned_page).unwrap();

        let wal_old_buf = Arc::new(crate::Buffer::new_temporary(4096));
        let wal_old_weak = Arc::downgrade(&wal_old_buf);
        let wal_old_page = Arc::new(Page::new_plain(12));
        wal_old_page.get().set_buffer(wal_old_buf);
        wal_old_page.set_loaded();
        wal_old_page.set_shared();
        wal_old_page.set_shared_wal_version(1, 5);
        cache.insert(create_key(12), wal_old_page).unwrap();

        let wal_live_buf = Arc::new(crate::Buffer::new_temporary(4096));
        let wal_live_weak = Arc::downgrade(&wal_live_buf);
        let wal_live_page = Arc::new(Page::new_plain(13));
        wal_live_page.get().set_buffer(wal_live_buf);
        wal_live_page.set_loaded();
        wal_live_page.set_shared();
        wal_live_page.set_shared_wal_version(1, 20);
        cache.insert(create_key(13), wal_live_page).unwrap();

        let pinned_wal_buf = Arc::new(crate::Buffer::new_temporary(4096));
        let pinned_wal_page = Arc::new(Page::new_plain(14));
        pinned_wal_page.get().set_buffer(pinned_wal_buf);
        pinned_wal_page.set_loaded();
        pinned_wal_page.set_shared();
        pinned_wal_page.set_shared_wal_version(1, 5);
        pinned_wal_page.pin();
        cache
            .insert(create_key(14), pinned_wal_page.clone())
            .unwrap();

        assert!(cache.has_wal_frames());
        let evicted_wal = cache.evict_wal_frames_where(|_, gen, frame| gen == 1 && frame <= 10);
        assert_eq!(evicted_wal, 1);
        assert!(
            wal_old_weak.upgrade().is_none(),
            "superseded WAL frame Arc<Buffer> must drop to strong_count == 0"
        );
        assert!(wal_live_weak.upgrade().is_some());
        assert!(cache.contains_key(&create_key(10)));
        assert!(cache.contains_key(&create_key(13)));
        assert!(cache.contains_key(&create_key(14)));

        let evicted_orphans = cache.evict_orphaned_shared_pages();
        assert_eq!(evicted_orphans, 2); // page 11 (orphaned file) + page 13 (sole-holder shared buf)
        assert!(orphaned_weak.upgrade().is_none());
        assert!(wal_live_weak.upgrade().is_none());
        // Hot Version::File still shared with SharedPages (strong_count >= 2) stays resident.
        assert!(cache.contains_key(&create_key(10)));
        assert!(cache.contains_key(&create_key(14)));
        assert_eq!(Arc::strong_count(&shared_live_buf), 2);
        pinned_wal_page.unpin();
        cache.verify_cache_integrity();
    }

    #[test]
    fn r4_insert_shared_plain_recycles_slot_and_page_arc_in_place() {
        use crate::storage::pager::Logged;

        let mut cache = PageCache::new_with_spill(2, true);

        let buf2 = Arc::new(crate::Buffer::new_temporary(4096));
        let buf2_weak = Arc::downgrade(&buf2);
        let page2 = cache
            .insert_shared_plain(create_key(2), 2, buf2, Some((3, 42)))
            .unwrap();
        // Stamp auxiliary PageInner fields that must never leak across in-place reuse.
        page2.set_wal_tag(77, 5);
        page2.set_logged(Logged {
            generation: 3,
            frame: 42,
            depth: 2,
            chain: 512,
        });
        let old_ptr2 = Arc::as_ptr(&page2);
        drop(page2);

        let buf3 = Arc::new(crate::Buffer::new_temporary(4096));
        let page3 = cache
            .insert_shared_plain(create_key(3), 3, buf3, None)
            .unwrap();
        let old_ptr3 = Arc::as_ptr(&page3);
        drop(page3);

        assert_eq!(cache.len(), 2);
        assert_eq!(cache.slab_len(), 2);
        assert_eq!(cache.recycled(), 0);
        assert!(cache.has_wal_frames());
        cache.verify_cache_integrity();

        // Full cache: inserting page 4 must evict page 2 and recycle both its slab slot and
        // its `Arc<Page>` in place, clearing every stale PageInner field and `wal_frames`.
        let raw4 = crate::Buffer::new_temporary(4096);
        raw4.as_mut_slice()[0] = 0x5A;
        let buf4 = Arc::new(raw4);
        let buf4_probe = buf4.clone();
        let page4 = cache
            .insert_shared_plain(create_key(4), 4, buf4, None)
            .unwrap();

        assert_eq!(Arc::as_ptr(&page4), old_ptr2);
        assert_eq!(cache.recycled(), 1);
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.slab_len(), 2);
        assert!(buf2_weak.upgrade().is_none(), "evicted buffer must drop");
        assert!(!cache.contains_key(&create_key(2)));
        assert!(!cache.has_wal_frames());
        assert_eq!(page4.get().id(), 4);
        assert_eq!(page4.get().offset(), 0);
        assert!(page4.is_plain());
        assert!(page4.is_loaded());
        assert!(page4.is_shared());
        assert!(!page4.is_dirty());
        assert!(!page4.is_locked());
        assert!(!page4.is_pinned());
        assert!(!page4.is_spilled());
        assert_eq!(page4.shared_wal_version(), None);
        assert!(!page4.has_wal_tag());
        assert!(page4.logged().is_none());
        assert!(page4.get().overflow_cells.is_empty());
        assert!(page4.get().log_base.is_none());
        assert!(page4.get().publish.is_none());
        assert_eq!(page4.get().as_ptr()[0], 0x5A);
        assert!(page4
            .get()
            .buffer()
            .is_some_and(|b| Arc::ptr_eq(b, &buf4_probe)));
        drop(page4);
        cache.verify_cache_integrity();

        // Next insert evicts page 3, recycles page 3's `Arc<Page>`, and tracks WAL version.
        let buf5 = Arc::new(crate::Buffer::new_temporary(4096));
        let page5 = cache
            .insert_shared_plain(create_key(5), 5, buf5, Some((7, 99)))
            .unwrap();
        assert_eq!(Arc::as_ptr(&page5), old_ptr3);
        assert_eq!(cache.recycled(), 2);
        assert_eq!(page5.shared_wal_version(), Some((7, 99)));
        assert!(cache.has_wal_frames());
        drop(page5);
        assert_eq!(
            cache.evict_wal_frames_where(|pgno, g, f| pgno == 5 && g == 7 && f == 99),
            1
        );
        assert!(!cache.has_wal_frames());
        cache.verify_cache_integrity();

        // Page 1 header offset and non-evictable accounting through `insert_shared_plain`.
        let buf1 = Arc::new(crate::Buffer::new_temporary(4096));
        let page1 = cache
            .insert_shared_plain(create_key(1), 1, buf1, None)
            .unwrap();
        assert_eq!(page1.get().id(), 1);
        assert_eq!(page1.get().offset(), DatabaseHeader::SIZE);
        assert_eq!(cache.evictable_count(), 1);
        drop(page1);
        cache.verify_cache_integrity();

        // Non-plain victim in a full cache is replaced (not recycled) while reusing the slab slot,
        // and when cache has room a saved `self.spare` plain page IS recycled in place.
        let mut mixed = PageCache::new_with_spill(1, true);
        let non_plain_buf = Arc::new(crate::Buffer::new_temporary(4096));
        let non_plain_buf_weak = Arc::downgrade(&non_plain_buf);
        let non_plain = Arc::new(Page::new(10));
        non_plain.get().set_buffer(non_plain_buf);
        non_plain.set_loaded();
        let non_plain_ptr = Arc::as_ptr(&non_plain);
        mixed.insert(create_key(10), non_plain).unwrap();

        let shared_buf = Arc::new(crate::Buffer::new_temporary(4096));
        let replaced = mixed
            .insert_shared_plain(create_key(11), 11, shared_buf, None)
            .unwrap();
        assert_ne!(Arc::as_ptr(&replaced), non_plain_ptr);
        assert_eq!(mixed.recycled(), 0);
        assert_eq!(mixed.slab_len(), 1);
        assert!(non_plain_buf_weak.upgrade().is_none());
        drop(replaced);
        mixed.verify_cache_integrity();

        // Cache-has-room branch recycles `self.spare` produced by evicting a non-shared plain page.
        let mut spare_cache = PageCache::new_with_spill(1, true);
        let plain_disk = Arc::new(Page::new_plain(20));
        plain_disk
            .get()
            .set_buffer(Arc::new(crate::Buffer::new_temporary(4096)));
        plain_disk.set_loaded();
        let spare_ptr = Arc::as_ptr(&plain_disk);
        spare_cache.insert(create_key(20), plain_disk).unwrap();
        // Resize to 0 evicts page 20 into `self.spare`, then grow to 2 so cache has room.
        assert_eq!(spare_cache.resize(0), CacheResizeResult::Done);
        assert_eq!(spare_cache.resize(2), CacheResizeResult::Done);
        let buf21 = Arc::new(crate::Buffer::new_temporary(4096));
        let page21 = spare_cache
            .insert_shared_plain(create_key(21), 21, buf21, None)
            .unwrap();
        assert_eq!(Arc::as_ptr(&page21), spare_ptr);
        assert_eq!(spare_cache.recycled(), 1);
        drop(page21);
        spare_cache.verify_cache_integrity();
    }

    #[test]
    fn r4_insert_shared_plain_dedups_existing_and_returns_buffer_on_full() {
        let mut cache = PageCache::new_with_spill(2, true);

        let buf2 = Arc::new(crate::Buffer::new_temporary(4096));
        let first = cache
            .insert_shared_plain(create_key(2), 2, buf2, None)
            .unwrap();
        assert_eq!(cache.ref_of(&create_key(2)), Some(CLEAR));

        // QT.6 race: inserting an already-resident key returns the existing PageRef, bumps ref,
        // and drops the caller's duplicate buffer without allocating.
        let dup_buf = Arc::new(crate::Buffer::new_temporary(4096));
        let dup_weak = Arc::downgrade(&dup_buf);
        let deduped = cache
            .insert_shared_plain(create_key(2), 2, dup_buf, Some((9, 9)))
            .unwrap();
        assert!(Arc::ptr_eq(&deduped, &first));
        assert!(dup_weak.upgrade().is_none());
        assert_eq!(cache.ref_of(&create_key(2)), Some(1));
        assert!(!cache.has_wal_frames());
        drop(deduped);

        // An unloaded, unlocked (aborted) entry is evicted and replaced cleanly.
        first.clear_loaded();
        drop(first);
        let fresh_buf = Arc::new(crate::Buffer::new_temporary(4096));
        let fresh_probe = fresh_buf.clone();
        let replaced = cache
            .insert_shared_plain(create_key(2), 2, fresh_buf, Some((2, 11)))
            .unwrap();
        assert!(replaced.is_loaded());
        assert!(replaced.is_shared());
        assert_eq!(replaced.shared_wal_version(), Some((2, 11)));
        assert!(replaced
            .get()
            .buffer()
            .is_some_and(|b| Arc::ptr_eq(b, &fresh_probe)));
        assert!(cache.has_wal_frames());

        // Fill cache with two unevictable pages (page 2 held by `replaced`, page 3 dirty).
        let page3 = page_with_content(3);
        page3.set_dirty();
        cache.insert(create_key(3), page3).unwrap();
        cache.verify_cache_integrity();

        // CacheError::Full must return the caller's exact `Arc<Buffer>` intact.
        let raw_caller = crate::Buffer::new_temporary(4096);
        raw_caller.as_mut_slice()[0] = 0xAB;
        let caller_buf = Arc::new(raw_caller);
        let expected_ptr = Arc::as_ptr(&caller_buf);
        let err = cache
            .insert_shared_plain(create_key(99), 99, caller_buf, Some((1, 5)))
            .unwrap_err();
        assert_eq!(err.0, CacheError::Full);
        assert_eq!(Arc::as_ptr(&err.1), expected_ptr);
        assert_eq!(err.1.as_slice()[0], 0xAB);
        assert_eq!(cache.len(), 2);
        assert!(!cache.contains_key(&create_key(99)));
        drop(replaced);
        cache.verify_cache_integrity();
    }

    #[test]
    fn r4_slab_lazy_growth_and_resize_shrink_reclaim_slots() {
        // Lazy growth: huge configured capacity allocates zero slab slots upfront.
        let mut cache = PageCache::new_with_spill(10_000, true);
        assert_eq!(cache.slab_len(), 0);
        assert_eq!(cache.slab_capacity(), 0);

        for id in 2..12 {
            let _ = insert_page(&mut cache, id);
        }
        assert_eq!(cache.len(), 10);
        assert_eq!(cache.slab_len(), 10);
        assert!(
            cache.slab_capacity() < 10_000,
            "lazy slab grew unexpectedly to {}",
            cache.slab_capacity()
        );
        cache.verify_cache_integrity();

        // Resize shrink compacts occupied entries and shrinks slab capacity down to new_cap.
        assert_eq!(cache.resize(4), CacheResizeResult::Done);
        assert_eq!(cache.len(), 4);
        assert_eq!(cache.capacity(), 4);
        assert_eq!(cache.slab_len(), 4);
        assert!(
            cache.slab_capacity() <= 4,
            "resize shrink retained slab capacity {}",
            cache.slab_capacity()
        );
        cache.verify_cache_integrity();

        // Temporary `force_insert_page` overflow grows slab past capacity, then drains and
        // reclaims trailing slots back down to `capacity` once pages become evictable again.
        let existing_keys = cache.keys();
        for key in &existing_keys {
            cache.notify_page_dirty(*key);
            cache.peek(key, false).unwrap().set_dirty();
        }
        for id in 50..56 {
            let p = page_with_content(id);
            p.set_dirty();
            cache.force_insert_page(create_key(id), p).unwrap();
        }
        assert_eq!(cache.len(), 10);
        assert_eq!(cache.slab_len(), 10);
        cache.verify_cache_integrity();

        let all_keys = cache.keys();
        for key in &all_keys {
            cache.notify_page_spilled(*key);
            cache.peek(key, false).unwrap().set_spilled();
        }
        let _ = insert_page(&mut cache, 100);
        assert_eq!(cache.len(), 4);
        assert_eq!(cache.slab_len(), 4);
        assert!(
            cache.slab_capacity() <= 4,
            "overflow drain retained slab capacity {}",
            cache.slab_capacity()
        );
        cache.verify_cache_integrity();

        // `clear()` frees the entire slab buffer.
        assert!(cache.clear(true).is_ok());
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.slab_len(), 0);
        assert_eq!(cache.slab_capacity(), 0);
        cache.verify_cache_integrity();
    }
}

#[cfg(all(shuttle, test))]
mod shuttle_tests {
    use super::tests::page_with_content;
    use super::*;
    use crate::sync::RwLock;
    use crate::thread;

    const CAPACITY: usize = 4;

    fn cache_with(pages: &[usize]) -> Arc<RwLock<PageCache>> {
        let mut cache = PageCache::new(CAPACITY);
        for &id in pages {
            cache
                .insert(PageCacheKey::new(id), page_with_content(id))
                .unwrap();
        }
        Arc::new(RwLock::new(cache))
    }

    /// Do: three readers hit the same pages at once under the cache's shared lock, in every
    /// interleaving shuttle tries. Expect: each hit returns the page its key names, and each
    /// page hit at least once counts at least one access and at most `REF_MAX`: racing hits may
    /// count as one, none counts as none (T-QT.3.3).
    #[test]
    fn shuttle_hits_under_the_shared_lock_count_each_page() {
        shuttle::check_random(
            || {
                let cache = cache_with(&[2, 3, 4]);
                let readers: Vec<_> = (0..3)
                    .map(|reader| {
                        let cache = cache.clone();
                        thread::spawn(move || {
                            for id in [2, 3, 4, 2 + reader % 3] {
                                let looked = cache.read().get_shared(&PageCacheKey::new(id));
                                match looked {
                                    SharedLookup::Hit(page) => assert_eq!(page.get().id(), id),
                                    _ => panic!("page {id} is in the cache"),
                                }
                            }
                        })
                    })
                    .collect();
                for reader in readers {
                    reader.join().unwrap();
                }
                let cache = cache.read();
                for id in [2, 3, 4] {
                    let count = cache.ref_of(&PageCacheKey::new(id)).unwrap();
                    assert!((1..=REF_MAX).contains(&count), "page {id} counted {count}");
                }
            },
            2_000,
        );
    }

    /// Do: two readers hit pages under the shared lock while a writer inserts pages past the
    /// capacity, which sweeps and evicts, and one reader holds page 2 the whole time, as a
    /// cursor's stack holds its pages. Expect: page 2 is never evicted (still in the cache and
    /// loaded at the end), every hit returns the page its key names, and the cache's lists stay
    /// consistent (T-QT.3.3).
    #[test]
    fn shuttle_a_held_page_survives_evictions_beside_shared_hits() {
        shuttle::check_random(
            || {
                let cache = cache_with(&[2, 3, 4]);
                let held = match cache.read().get_shared(&PageCacheKey::new(2)) {
                    SharedLookup::Hit(page) => page,
                    _ => panic!("page 2 is in the cache"),
                };
                let writer = {
                    let cache = cache.clone();
                    thread::spawn(move || {
                        for id in 10..16 {
                            let mut cache = cache.write();
                            match cache.insert(PageCacheKey::new(id), page_with_content(id)) {
                                Ok(()) | Err(CacheError::Full) => {}
                                Err(e) => panic!("insert {id}: {e:?}"),
                            }
                        }
                    })
                };
                let readers: Vec<_> = (0..2)
                    .map(|_| {
                        let cache = cache.clone();
                        thread::spawn(move || {
                            for id in [2, 3, 10, 11, 4, 12] {
                                let looked = cache.read().get_shared(&PageCacheKey::new(id));
                                match looked {
                                    SharedLookup::Hit(page) => assert_eq!(page.get().id(), id),
                                    SharedLookup::Miss => assert_ne!(id, 2, "a held page left"),
                                    SharedLookup::NeedsExclusive => {
                                        panic!("page {id}: every page here is loaded")
                                    }
                                }
                            }
                        })
                    })
                    .collect();
                writer.join().unwrap();
                for reader in readers {
                    reader.join().unwrap();
                }
                let cache = cache.read();
                assert!(
                    cache.contains_key(&PageCacheKey::new(2)),
                    "held page evicted"
                );
                assert!(held.is_loaded(), "held page's buffer taken");
                cache.verify_cache_integrity();
            },
            2_000,
        );
    }
}
